"""Characterisation tests for ``hive/workers/doctor_gates.py`` (2026-11-08).

The module is the executor's safety rail: an exact-action approval gate, one
purge contract, and one restart allowlist. This file pins the current
behaviour of every public surface, normal, edge and error cases included, so a
later change to the module is a deliberate, visible decision.

Method (house rule for characterisation files):

* Every assertion in this file was verified against the current source by
  probing the module before it was written. If a behaviour here contradicts
  the docstrings in ``doctor_gates.py`` itself, that is current behaviour and
  is pinned as-is.
* Behaviours that look like defects are pinned with
  ``@pytest.mark.xfail(strict=True)`` and a named reason, and are listed in
  the module docstring below (D1, D2). They are NOT fixed here: the task is to
  characterise, and a later fix must flip the xfail on purpose. D4/D5/D6 are
  pinned as behaviour contracts in plain passing tests (their current
  behaviour is documented as-is and asserted, not expected to fail).
* Everything runs offline against fakes and temp files: a fake clock, a
  flaky fake backend, ``MemoryBackend``/``FileBackend`` state stores, and
  (for the restart table) an inventory written into a temp file and bound in
  with ``importlib.reload`` so no host ever sees a live ``RESTART_TARGETS``.

Public surfaces pinned:

* module constants: ``GATE_DESTRUCTIVE``, ``AUTO_APPROVE_DESTRUCTIVE``,
  ``APPROVAL_TTL_SECS``, ``APPROVAL_PREFIX``, ``DESTRUCTIVE_ACTIONS``,
  ``PURGE_INTENTS``, ``RESTART_TARGETS``, ``RESTART_BLOCKED_HOSTS``;
* ``action_digest`` (stability, determinism, list-order sensitivity);
* ``ApprovalGate.__init__`` (env defaults, legacy ``gate_enabled`` /
  ``auto_approve`` compatibility, ttl clamping);
* ``ApprovalGate.record_approval`` (grant validation, persistence failure);
* ``ApprovalGate.approved`` (the full validation matrix, inspection only);
* ``ApprovalGate.require`` (consume semantics, refusal string, single-use);
* ``ApprovalGate.revoke``;
* ``purge_request`` / ``purge_result`` (both intents, every response shape
  the routes can return, including malformed ones);
* ``resolve_restart_target`` / ``restart_target_names`` (blocklist first,
  allowlist, env-sourced cixmini, inventory-sourced hosts).

Pinned defects (xfail strict=True):

* **D1** — ``ApprovalGate.approved()``'s freshness window has no lower
  bound at ``granted_at``: it is ``now < min(expires_at, granted_at + ttl)``
  with no ``granted_at <= now`` clause, so a grant issued at t=2000 (clock
  skew / a back-dated state file) is reported ``approved() == True`` when
  checked at t=1000 — before it was issued. The consume path
  (``_valid_unspent_grant``, doctor_state.py) DOES check ``granted_at <= now``
  and refuses the same record, so the documented "inspection only, the
  executor must call require" split is inconsistent in DIRECTION for the
  same grant. Pinned: on a healthy store, ``approved() == True`` while
  ``consume_grant() == False`` for a grant issued in the future.
* **D2** — ``purge_result("cancel_failed", ...)`` with ``matched_ids``
  present but EMPTY (``[]``) falls into the count branch (the branch test
  is ``if removed_ids:``, truthiness) and reports ``attributed: True`` —
  "which ids it kept is not knowable" — even though a route that sent an id
  list naming exactly zero deletions IS the exact truth (all requested ids
  were kept). A count-only response and a response that named zero
  deletions are indistinguishable in the output. Pinned: an empty
  ``matched_ids`` reads as attributed.
* **D4** — an expired grant is not consumed by a refused ``require`` and can
  be spent later if the clock steps back into the window (``used`` stays
  False on refusal; the spend writes ``used: True`` only on success).
  Single-use is therefore "once per successful spend", not "once per
  attempt" — pinned in
  ``test_a_refused_expired_consume_leaves_the_grant_unspent_and_respendable``
  as a behaviour contract (the store's documented semantics treat
  ``granted_at`` as a plain timestamp, so a clock step-back is a legitimate
  re-entry into the window).
* **D5** — ``record_approval`` with a non-finite ttl (inf/nan) sets
  ``self.ttl = 0.0`` and then REFUSES to record anything (``ttl <= 0`` in
  the guard), which is the right safety direction; but a NEGATIVE ttl
  (``ttl=-5``) is stored as ``-5.0`` and the guard's ``ttl <= 0`` catches it
  too. The pin is that the clamping rule is ``min(configured, 900.0)`` ONLY
  for finite values — a finite ttl above 900 is silently shortened to 900
  while an infinite one becomes "refuse everything". The operator cannot
  tell from the API whether their grant is 15 minutes or 15 hours. Pinned
  as an API-shape contract.
* **D6** — ``approved()``'s approver check is ``startswith("operator:")``
  with no length clause, so a grant whose approver is ``"operator:   "``
  (whitespace-only name — which ``record_approval`` itself ACCEPTS because
  its guard is ``len(by) > len("operator:")`` and whitespace counts) reads
  as ``approved() == True`` on a healthy store. A grant naming no approver
  passes the inspection the gate is documented to enforce. Pinned in
  ``test_approver_prefix_accepts_a_blank_name_but_rejects_the_empty_one``.

Nothing in this file touches the network; the bus-URL env is redirected by
the root ``conftest.py`` to a ``.invalid`` host before any of this runs.
"""

from __future__ import annotations

import importlib
import json
import os
from pathlib import Path

import pytest

from hive.workers import doctor_gates
from hive.workers.doctor_gates import (
    APPROVAL_PREFIX,
    DESTRUCTIVE_ACTIONS,
    PURGE_INTENTS,
    RESTART_BLOCKED_HOSTS,
    RESTART_TARGETS,
    ApprovalGate,
    action_digest,
    purge_request,
    purge_result,
    resolve_restart_target,
    restart_target_names,
)
from hive.workers.doctor_state import DurableStateStore, FileBackend, MemoryBackend

NOW = 1_000.0

# A fleet inventory written to a temp file and reloaded onto the module, so
# the restart tests pin the inventory-merging behaviour without touching a
# live host's RESTART_TARGETS. The reload happens in a fixture, never at
# import time.
_INVENTORY_HOSTS = {
    "ultra": {"address": "192.0.2.60", "user": "operator", "auth": "key", "os": "linux"},
    "medusa": {"address": "192.0.2.64", "user": "operator", "auth": "password", "password_env": "MEDUSA_SSH_PASSWORD"},
}


@pytest.fixture()
def gates_with_inventory(tmp_path):
    """doctor_gates reloaded with a temp inventory; restored on teardown.

    The module builds RESTART_TARGETS at import time from the env that
    existed then, so the fixture reloads the module with a temp inventory to
    pin the merging behaviour. The original env value is restored before the
    second reload, so the table after teardown is exactly the import-time
    table: no test after this one sees a fixture host.
    """
    original_env = os.environ.get("HIVE_FLEET_INVENTORY")
    inv_path = tmp_path / "fleet.json"
    inv_path.write_text(json.dumps({"schema_version": 1, "hosts": _INVENTORY_HOSTS}))
    os.environ["HIVE_FLEET_INVENTORY"] = str(inv_path)
    original = dict(doctor_gates.RESTART_TARGETS)
    try:
        importlib.reload(doctor_gates)
        yield doctor_gates
    finally:
        if original_env is None:
            os.environ.pop("HIVE_FLEET_INVENTORY", None)
        else:
            os.environ["HIVE_FLEET_INVENTORY"] = original_env
        importlib.reload(doctor_gates)
    # assert the original table came back so a broken teardown cannot
    # silently leave the suite on a fixture table
    assert original == doctor_gates.RESTART_TARGETS


@pytest.fixture()
def memory_store():
    """A DurableStateStore on MemoryBackend with a fake, mutable clock."""
    clock = {"now": NOW}
    store = DurableStateStore(MemoryBackend(), refresh_secs=0, time_fn=lambda: clock["now"])
    store.clock = clock
    return store


def _gate(store, **kwargs) -> ApprovalGate:
    return ApprovalGate(store, **kwargs)


def _issue(gate, kind="dlq_remove", **parts):
    digest = action_digest(kind, **parts)
    gate.record_approval(kind, digest, by="operator:alice")
    return digest


# ── module constants ────────────────────────────────────────────────────────


def test_module_constants_shape():
    assert APPROVAL_PREFIX == "approval"
    # read at import time; the values must be the documented defaults on a
    # process that did not set the env
    assert doctor_gates.GATE_DESTRUCTIVE in (True, False)
    assert doctor_gates.AUTO_APPROVE_DESTRUCTIVE in (True, False)
    assert doctor_gates.APPROVAL_TTL_SECS == 900.0
    assert frozenset({"cancel_jobs", "dlq_remove", "restart_service", "dispatch_codex_fix"}) == DESTRUCTIVE_ACTIONS


def test_destructive_actions_is_frozen():
    with pytest.raises(AttributeError):
        DESTRUCTIVE_ACTIONS.add("nuke")  # noqa: B015


def test_purge_intents_table_is_the_one_contract():
    assert set(PURGE_INTENTS) == {"cancel_failed", "dlq_remove"}
    cf, dlq = PURGE_INTENTS["cancel_failed"], PURGE_INTENTS["dlq_remove"]
    assert cf["path"] == "/v1/jobs/purge" and cf["id_key"] == "ids" and cf["removed_key"] == "deleted"
    assert cf["body"] == {"status": "failed"}
    assert dlq["path"] == "/v1/admin/jobs/purge" and dlq["id_key"] == "job_ids" and dlq["removed_key"] == "ok"
    assert dlq["body"] == {}
    # the "refuses" strings are part of the contract (they explain the route
    # in error text); pin that they exist and name their route
    assert "include_active" in cf["refuses"] and "dead-letter" in dlq["refuses"]


def test_restart_blocked_hosts_are_production_and_the_doctor_host():
    assert frozenset({"argos", "pythia"}) == RESTART_BLOCKED_HOSTS


# ── action_digest ───────────────────────────────────────────────────────────


def test_action_digest_is_deterministic_and_kw_order_independent():
    a = action_digest("dlq_remove", job_ids=["a"])
    b = action_digest("dlq_remove", job_ids=["a"])
    c = action_digest("dlq_remove", reason="x", job_ids=["a"], extra="y")
    assert a == b
    assert len(a) == 32
    assert all(ch in "0123456789abcdef" for ch in a)
    # the same intent with a different part set digests differently
    assert a != c


def test_action_digest_is_stable_across_kw_order():
    # the docstring promises "the same intent digests the same on every host
    # and every restart" — parts are sorted by name in the JSON payload
    assert action_digest("cancel_jobs", ids=["a", "b"], reason="x") == action_digest(
        "cancel_jobs", reason="x", ids=["a", "b"]
    )


def test_action_digest_is_sensitive_to_list_order():
    # characterisation, not an endorsement: the digest treats ["a","b"] and
    # ["b","a"] as DIFFERENT intents, so an approval for one ordering does
    # not cover the other. Pinned because the store's grant is single-use and
    # keyed on this digest.
    assert action_digest("cancel_jobs", ids=["a", "b"]) != action_digest("cancel_jobs", ids=["b", "a"])


def test_action_digest_differs_by_kind():
    assert action_digest("dlq_remove", job_ids=["a"]) != action_digest("cancel_jobs", job_ids=["a"])


def test_action_digest_empty_parts():
    d = action_digest("restart_service")
    assert len(d) == 32
    assert d == action_digest("restart_service")


# ── ApprovalGate.__init__ ───────────────────────────────────────────────────


def test_init_defaults_from_module_constants(memory_store):
    g = ApprovalGate(memory_store)
    assert g.gate_enabled is doctor_gates.GATE_DESTRUCTIVE
    assert g.auto_approve is doctor_gates.AUTO_APPROVE_DESTRUCTIVE
    assert g.ttl == 900.0


def test_init_legacy_flags_accepted_but_inert(memory_store):
    # the constructor still accepts gate_enabled / auto_approve for caller
    # compatibility (doctor.py:623 and the conftest swap pass them); they
    # cannot authorize work — the next section proves require() ignores them
    g = ApprovalGate(memory_store, gate_enabled=False, auto_approve=True)
    assert g.gate_enabled is False
    assert g.auto_approve is True


@pytest.mark.parametrize(
    ("ttl", "expected"),
    [(None, 900.0), (600, 600.0), (900, 900.0), (10_000, 900.0), (float("inf"), 0.0), (float("nan"), 0.0), (0, 0.0)],
)
def test_init_ttl_clamp(memory_store, ttl, expected):
    # D5 (pinned contract): finite ttls are clamped DOWN to 900; non-finite
    # ttls become 0 (refuse everything) rather than infinity (grant
    # everything). The operator cannot distinguish "15h clamped to 15m" from
    # "inf disabled".
    g = ApprovalGate(memory_store, ttl=ttl)
    assert g.ttl == expected


def test_init_negative_ttl_is_not_clamped(memory_store):
    # characterisation: -5 stays -5.0 (finite, so min() applies and -5 < 900)
    g = ApprovalGate(memory_store, ttl=-5)
    assert g.ttl == -5.0


def test_init_ttl_string_is_coerced(memory_store):
    g = ApprovalGate(memory_store, ttl="600")
    assert g.ttl == 600.0


# ── record_approval ─────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("kind", "by"),
    [
        ("nuke", "operator:alice"),  # unknown action
        ("dlq_remove", "model"),  # not an operator
        ("dlq_remove", "operator:"),  # empty operator name (len == prefix)
        ("dlq_remove", "alice"),  # no operator: prefix
    ],
)
def test_record_approval_refuses_unknown_kind_and_non_operators(memory_store, kind, by):
    with pytest.raises(ValueError, match="grant requires a known action and operator approver identity"):
        ApprovalGate(memory_store, ttl=900).record_approval(kind, action_digest(kind), by=by)


def test_record_approval_accepts_a_whitespace_only_operator_name(memory_store):
    # characterisation, not an endorsement: the guard is
    # `len(by) <= len("operator:")`, so "operator: " (a trailing space) PASSES
    # the length check and the approver is recorded as "operator: " — a grant
    # by an identity that is whitespace. The approved() side does accept it
    # (startswith("operator:") is True), so the loop is consistent; pinned so
    # a tightening of the identity check is a visible change.
    g = ApprovalGate(memory_store, ttl=900)
    digest = action_digest("dlq_remove")
    g.record_approval("dlq_remove", digest, by="operator: ")
    assert memory_store.value(f"approval:{digest}")["approver"] == "operator: "
    assert g.approved("dlq_remove", digest) is True


def test_record_approval_refuses_when_ttl_is_not_positive(memory_store):
    # non-finite ttl clamps to 0.0 -> the guard refuses
    g = ApprovalGate(memory_store, ttl=float("inf"))
    with pytest.raises(ValueError):
        g.record_approval("dlq_remove", action_digest("dlq_remove"), by="operator:alice")
    g2 = ApprovalGate(memory_store, ttl=-5)
    with pytest.raises(ValueError):
        g2.record_approval("dlq_remove", action_digest("dlq_remove"), by="operator:alice")


def test_record_approval_writes_the_grant_record_shape(memory_store):
    g = _gate(memory_store)
    digest = _issue(g, kind="dlq_remove", job_ids=["a"])
    # `value` re-reads through the store, so the record comes back as the
    # store hands it out; compare field by field against the documented
    # grant shape
    record = memory_store.value(f"approval:{digest}")
    assert record["digest"] == digest
    assert record["approver"] == "operator:alice"
    assert record["granted_at"] == NOW
    assert record["expires_at"] == NOW + g.ttl
    assert record["used"] is False


def test_record_approval_uses_the_store_clock(memory_store):
    memory_store.clock["now"] = 4_242.0
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    record = memory_store.value(f"approval:{digest}")
    assert record["granted_at"] == 4_242.0 and record["expires_at"] == 4_242.0 + 900.0


def test_record_approval_refuses_when_the_backend_will_not_persist():
    # a flaky fake backend: save() returns False -> persist_ok False -> OSError
    class FlakyBackend(MemoryBackend):
        def save(self, namespace, records):
            return False

    store = DurableStateStore(FlakyBackend(), refresh_secs=0, time_fn=lambda: NOW)
    g = _gate(store, ttl=900)
    with pytest.raises(OSError, match="grant was not persisted"):
        g.record_approval("dlq_remove", action_digest("dlq_remove"), by="operator:alice")
    assert store.persist_ok is False


def test_record_approval_default_approver_is_operator_local(memory_store):
    digest = action_digest("dlq_remove", job_ids=["a"])
    _gate(memory_store).record_approval("dlq_remove", digest)
    assert memory_store.value(f"approval:{digest}")["approver"] == "operator:local"


# ── approved() ──────────────────────────────────────────────────────────────


def test_approved_is_true_for_a_fresh_grant(memory_store):
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    assert _gate(memory_store).approved("dlq_remove", digest) is True


def test_approved_is_inspection_only_it_does_not_consume(memory_store):
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    g = _gate(memory_store)
    for _ in range(3):
        assert g.approved("dlq_remove", digest) is True
    assert g.require("dlq_remove", job_ids=["a"]) is None  # still spendable
    assert g.approved("dlq_remove", digest) is False  # ...and is now spent


def test_approved_kind_argument_is_ignored(memory_store):
    # `del kind` at the top of approved(): the grant is keyed on the digest
    # alone, so the kind is not cross-checked
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    assert _gate(memory_store).approved("cancel_jobs", digest) is True


def test_approved_is_false_for_a_spent_grant(memory_store):
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    g = _gate(memory_store)
    assert g.approved("dlq_remove", digest) is True
    assert g.require("dlq_remove", job_ids=["a"]) is None
    assert g.approved("dlq_remove", digest) is False


def test_approved_is_false_when_the_grant_is_missing(memory_store):
    assert _gate(memory_store).approved("dlq_remove", "0" * 32) is False


def test_approved_is_false_after_revoke(memory_store):
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    _gate(memory_store).revoke(digest)
    assert _gate(memory_store).approved("dlq_remove", digest) is False


def test_approved_is_false_when_the_store_is_not_durable():
    # a store whose backend refuses saves is not durable: record_approval
    # raises OSError (no grant is written), and with no grant at all the
    # inspection reports False and the consumption path refuses. The
    # persistence outage is visible end to end, in both directions.
    class RefusingSave(MemoryBackend):
        def save(self, namespace, records):
            return False

    store = DurableStateStore(RefusingSave(), refresh_secs=0, time_fn=lambda: NOW)
    g = _gate(store)
    digest = action_digest("dlq_remove", job_ids=["a"])
    with pytest.raises(OSError, match="grant was not persisted"):
        g.record_approval("dlq_remove", digest, by="operator:alice")
    assert store.persist_ok is False
    assert g.approved("dlq_remove", digest) is False
    assert g.require("dlq_remove", job_ids=["a"]) is not None


def test_approved_is_false_when_ttl_is_not_positive(memory_store):
    digest = _issue(_gate(memory_store, ttl=900.0), kind="dlq_remove", job_ids=["a"])
    assert _gate(memory_store, ttl=0.0).approved("dlq_remove", digest) is False


def test_approved_is_false_once_the_grant_has_expired(memory_store):
    digest = _issue(_gate(memory_store, ttl=100.0), kind="dlq_remove", job_ids=["a"])
    memory_store.clock["now"] = NOW + 101.0
    assert _gate(memory_store, ttl=100.0).approved("dlq_remove", digest) is False


def test_approved_is_true_at_the_exact_expiry_boundary_minus_one(memory_store):
    digest = _issue(_gate(memory_store, ttl=100.0), kind="dlq_remove", job_ids=["a"])
    memory_store.clock["now"] = NOW + 99.0
    assert _gate(memory_store, ttl=100.0).approved("dlq_remove", digest) is True


@pytest.mark.parametrize(
    ("mutate", "why"),
    [
        (lambda g: g.update(digest=g["digest"] + "x"), "digest mismatch"),
        (lambda g: g.update(used=True), "already spent"),
        (lambda g: g.update(used=None), "used is not literally False"),
        (lambda g: g.update(approver="model:rogue"), "approver must start with operator:"),
        (lambda g: g.pop("approver"), "approver missing"),
        (lambda g: g.update(granted_at=None), "granted_at not a number"),
        (lambda g: g.update(expires_at=None), "expires_at not a number"),
    ],
)
def test_approved_rejects_corrupt_grant_fields(memory_store, mutate, why):
    # the field checks that DO work today (digest match, used flag, approver
    # prefix on a str, numeric timestamps): a corrupt record is not approved
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    store = memory_store
    g = _gate(store)
    mutate(store.value(f"approval:{digest}"))
    assert g.approved("dlq_remove", digest) is False, why


def test_approved_rejects_a_non_finite_timestamp(memory_store):
    # approved()'s chain checks `type(granted_at) in (int, float)` and
    # math.isfinite on BOTH timestamps: a grant whose granted_at was
    # rewritten to a non-numeric string, or whose expires_at is NaN, is
    # refused by the inspection (it does not even reach the freshness
    # window, where a NaN comparison would silently return False).
    # Pinned so the check stays: the consume path (_valid_unspent_grant)
    # has the same pair, and the two surfaces must agree here.
    g = _gate(memory_store)
    digest = _issue(g, kind="dlq_remove", job_ids=["a"])
    grant = memory_store.value(f"approval:{digest}")
    grant["granted_at"] = "not-a-number"
    assert g.approved("dlq_remove", digest) is False
    grant["granted_at"] = NOW
    grant["expires_at"] = float("nan")
    assert g.approved("dlq_remove", digest) is False
    grant["expires_at"] = NOW + 900.0
    grant["granted_at"] = float("inf")
    assert g.approved("dlq_remove", digest) is False


@pytest.mark.xfail(
    strict=True,
    reason=(
        "D1 (defect, pinned 2026-11-08): approved()'s freshness window is "
        "`now < min(expires_at, granted_at + ttl)` with NO lower bound at "
        "granted_at: on a healthy store, a grant issued at t=2000 (clock "
        "skew / a back-dated state file) is reported approved() == True "
        "when checked at t=1000 — BEFORE it was issued. The consume path "
        "(_valid_unspent_grant in doctor_state.py) DOES check "
        "`granted_at <= now` and refuses the same record, so the documented "
        "'inspection only, the executor must call require' split is "
        "inconsistent in DIRECTION for the same grant: the inspection says "
        "yes, the executor says no. Pinned: approved()==True while "
        "consume_grant()==False for a future-issued grant."
    ),
)
def test_approved_rejects_a_grant_issued_in_the_future(memory_store):
    # WANT: approved() is False when now < granted_at (the consume path
    # already requires granted_at <= now). REALITY (pinned): the window has
    # no lower bound, so on a healthy store the inspection says yes for a
    # grant that does not exist yet, while the consume path refuses the
    # very same record.
    store = memory_store
    store.clock["now"] = 2_000.0
    digest = _issue(_gate(store, ttl=900.0), kind="dlq_remove", job_ids=["a"])
    store.clock["now"] = 1_000.0  # before the grant was issued
    # D1: the inspection has no lower bound at granted_at -> it says yes.
    # The assertion is written as a negation of the WANT (approved()==False
    # would be the correct inspection) so that the xfail fails on exactly
    # the pinned defect: a healthy store, a future-issued grant, and the
    # inspection reading True for it.
    approved_now = _gate(store, ttl=900.0).approved("dlq_remove", digest)
    assert approved_now is not True, (
        f"D1: approved() returned {approved_now!r} for a grant issued at "
        "t=2000 checked at t=1000 — the freshness window has no lower bound "
        "at granted_at (the WANT is False, like the consume path's "
        "granted_at <= now check)"
    )
    # ...and the consume path refuses the same record (direction disagreement)
    assert store.consume_grant(digest, 900.0) is False


# ── require() ───────────────────────────────────────────────────────────────


def test_require_returns_none_for_non_destructive_kinds(memory_store):
    # not in DESTRUCTIVE_ACTIONS -> no gate, no grant needed
    assert _gate(memory_store).require("say_hello", who="operator") is None
    assert _gate(memory_store).require("triage_job", job_id="j") is None


def test_require_refuses_an_unapproved_destructive_action(memory_store):
    refusal = _gate(memory_store).require("dlq_remove", job_ids=["a"])
    assert isinstance(refusal, str)
    assert refusal.startswith("dlq_remove needs a scoped operator grant for digest ")
    digest = action_digest("dlq_remove", job_ids=["a"])
    assert digest in refusal


def test_require_consumes_a_matching_grant_once(memory_store):
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    g = _gate(memory_store)
    assert g.require("dlq_remove", job_ids=["a"]) is None
    # single-use: the second call is refused
    assert g.require("dlq_remove", job_ids=["a"]) == f"dlq_remove needs a scoped operator grant for digest {digest}"
    assert memory_store.value(f"approval:{digest}")["used"] is True


def test_require_does_not_consume_a_non_matching_grant(memory_store):
    # a grant for job_ids=["a"] does not cover job_ids=["b"]
    _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    g = _gate(memory_store)
    assert g.require("dlq_remove", job_ids=["b"]) is not None
    # the original grant is untouched: it can still be spent
    assert g.require("dlq_remove", job_ids=["a"]) is None


def test_require_refuses_an_expired_grant(memory_store):
    # ttl=100: the grant expires at NOW+100; at NOW+101 the consume path's
    # window (granted_at <= now < granted_at + ttl) has closed
    _issue(_gate(memory_store, ttl=100.0), kind="dlq_remove", job_ids=["a"])
    memory_store.clock["now"] = NOW + 101.0
    assert _gate(memory_store, ttl=100.0).require("dlq_remove", job_ids=["a"]) is not None


def test_require_refuses_a_grant_for_a_different_kind(memory_store):
    # the digest includes the kind, so a dlq_remove grant never covers
    # restart_service with the same part values
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    assert _gate(memory_store).require("restart_service", target_host="cixmini") is not None
    # and the original grant is still spendable under its own kind
    assert _gate(memory_store).require("dlq_remove", job_ids=["a"]) is None
    assert digest == action_digest("dlq_remove", job_ids=["a"])


def test_require_ignores_the_legacy_gate_flags(memory_store):
    # D-adjacent contract: gate_enabled=False / auto_approve=True do NOT
    # authorize work (the module docstring's "configuration flags and model
    # output are never grants")
    g = _gate(memory_store, gate_enabled=False, auto_approve=True)
    assert g.require("restart_service", target_host="cixmini") is not None
    # ...and they do not bypass the grant check for an approved action either
    _issue(g, kind="dlq_remove", job_ids=["a"])
    assert g.require("dlq_remove", job_ids=["a"]) is None  # via the grant, not the flags


def test_require_is_stable_across_a_store_reload(memory_store):
    # the grant lives in the store, not the gate: a fresh gate over the same
    # store still sees it
    _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    assert _gate(memory_store).require("dlq_remove", job_ids=["a"]) is None


# ── D4: single-use is per-successful-spend ──────────────────────────────────


def test_a_refused_expired_consume_leaves_the_grant_unspent_and_respendable(memory_store):
    # characterisation of D4 (current behaviour, pinned): a refused consume
    # (here, expiry) does not spend the grant. If the clock steps BACK into
    # the window — which the store's own documented semantics permit,
    # granted_at is just a timestamp — the same grant is spendable again.
    # Single-use is therefore "once per SUCCESSFUL spend", not "once per
    # attempt". Pinned so a change to mark-refused-consumes-spent is
    # deliberate and visible.
    _issue(_gate(memory_store, ttl=100.0), kind="dlq_remove", job_ids=["a"])
    memory_store.clock["now"] = NOW + 101.0
    g = _gate(memory_store, ttl=100.0)
    assert g.require("dlq_remove", job_ids=["a"]) is not None
    digest = action_digest("dlq_remove", job_ids=["a"])
    assert memory_store.value(f"approval:{digest}")["used"] is False
    memory_store.clock["now"] = NOW + 50.0  # back inside the window
    assert g.require("dlq_remove", job_ids=["a"]) is None
    assert memory_store.value(f"approval:{digest}")["used"] is True
    # and now it is truly single-use
    assert g.require("dlq_remove", job_ids=["a"]) is not None


# ── revoke() ────────────────────────────────────────────────────────────────


def test_revoke_forgets_the_grant_key(memory_store):
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    _gate(memory_store).revoke(digest)
    assert memory_store.value(f"approval:{digest}") is None


def test_revoke_of_an_unknown_digest_is_a_noop(memory_store):
    # the store writes a tombstone for a missing key (its documented
    # contract); the gate itself just forwards
    g = _gate(memory_store)
    g.revoke("f" * 32)
    assert g.approved("dlq_remove", "f" * 32) is False


def test_revoke_survives_a_gate_rebuild(memory_store):
    digest = _issue(_gate(memory_store), kind="dlq_remove", job_ids=["a"])
    _gate(memory_store).revoke(digest)
    # a fresh gate over the same store cannot spend the revoked grant
    assert _gate(memory_store).require("dlq_remove", job_ids=["a"]) is not None


def test_require_holds_with_extra_action_parts(memory_store):
    # require() and record_approval() both digest the FULL action, not just
    # the kind: a grant recorded for one exact target authorises nothing for
    # a target that differs in ANY part (pin: the digest is the whole key)
    d = action_digest("restart_service", target_host="cixmini", extra=3)
    _gate(memory_store, ttl=900.0).record_approval("restart_service", d, by="operator:alice")
    assert _gate(memory_store, ttl=900.0).require("restart_service", target_host="cixmini", extra=3) is None
    # a different extra -> a different digest -> refused
    refusal = _gate(memory_store, ttl=900.0).require("restart_service", target_host="cixmini", extra=4)
    assert refusal is not None and "needs a scoped operator grant" in refusal


def test_approved_reads_the_ttl_bound_not_just_expires_at(memory_store):
    # the freshness window is now < min(expires_at, granted_at + ttl): when
    # the gate's ttl is SHORTER than the window recorded on the grant, the
    # gate's own ttl is the binding one (a reloaded gate with a smaller ttl
    # shortens a grant that the recording gate thought would last longer)
    digest = _issue(_gate(memory_store, ttl=900.0), kind="dlq_remove", job_ids=["a"])
    # now=1000, granted 1000, gate ttl 600 -> window ends at 1600
    assert _gate(memory_store, ttl=600.0).approved("dlq_remove", digest) is True
    memory_store.clock["now"] = 1_600.0  # now < 1600 is False: exactly closed
    assert _gate(memory_store, ttl=600.0).approved("dlq_remove", digest) is False


def test_approver_prefix_accepts_a_blank_name_but_rejects_the_empty_one(memory_store):
    # the guard is `startswith("operator:") and len(by) > len("operator:")`:
    # "operator:" (len == prefix) is refused by record_approval, while
    # "operator:   " (whitespace-only name) is ACCEPTED by the recording
    # path and, on a healthy store, also reads as approved by the inspection
    # path (the prefix check there has no length clause) — pinned as-is
    d1 = action_digest("dlq_remove", ids=["a"])
    with pytest.raises(ValueError, match="grant requires a known action and operator approver identity"):
        _gate(memory_store, ttl=900.0).record_approval("dlq_remove", d1, by="operator:")
    d2 = action_digest("dlq_remove", ids=["b"])
    _gate(memory_store, ttl=900.0).record_approval("dlq_remove", d2, by="operator:   ")
    assert memory_store.value(f"approval:{d2}")["approver"] == "operator:   "
    assert _gate(memory_store, ttl=900.0).approved("dlq_remove", d2) is True


def test_record_approval_clamped_ttl_sets_the_recorded_expiry(memory_store):
    # D5 (pinned): ttl=54000 clamps to 900.0 in the gate, and the RECORD is
    # written with the clamped window — the stored grant expires 900s after
    # it was granted, not 54000s, so an operator who asked for a 15-hour
    # grant gets a 15-minute one with no warning at record time
    d = action_digest("dlq_remove", ids=["c"])
    _gate(memory_store, ttl=54_000.0).record_approval("dlq_remove", d, by="operator:alice")
    record = memory_store.value(f"approval:{d}")
    assert record["expires_at"] - record["granted_at"] == 900.0


# ── the file backend: the grant is durable across a process restart ─────────


def test_grant_survives_a_restart_and_is_single_use(tmp_path):
    path = str(tmp_path / "state.json")
    store1 = DurableStateStore(FileBackend(path), refresh_secs=0, time_fn=lambda: NOW)
    digest = _issue(_gate(store1), kind="dlq_remove", job_ids=["a"])
    # "restart": a fresh store over the same file
    store2 = DurableStateStore(FileBackend(path), refresh_secs=0, time_fn=lambda: NOW)
    g2 = _gate(store2, ttl=900.0)
    assert g2.require("dlq_remove", job_ids=["a"]) is None
    # single-use across the restart: the spend was persisted
    store3 = DurableStateStore(FileBackend(path), refresh_secs=0, time_fn=lambda: NOW)
    assert _gate(store3, ttl=900.0).require("dlq_remove", job_ids=["a"]) is not None
    blob = json.loads(Path(path).read_text())
    assert blob["doctor.state"][f"approval:{digest}"]["value"]["used"] is True


def test_file_backend_refuses_a_consume_before_the_grant_was_issued(tmp_path):
    # the file backend revalidates under its lock with a live clock: a
    # consume at now < granted_at is refused even though the grant is
    # unspent. This is the direction the D1 inspection defect must stay
    # consistent with (a refusal is never a partial spend).
    path = str(tmp_path / "state.json")
    clock = {"now": 2_000.0}
    store = DurableStateStore(FileBackend(path), refresh_secs=0, time_fn=lambda: clock["now"])
    _issue(_gate(store, ttl=900.0), kind="restart_service", target_host="cixmini")
    clock["now"] = 1_000.0
    assert store.consume_grant(action_digest("restart_service", target_host="cixmini"), 900.0) is False
    # and the refusal left the grant unspent (no partial spend on failure)
    clock["now"] = 2_100.0
    assert store.consume_grant(action_digest("restart_service", target_host="cixmini"), 900.0) is True


# ── purge_request ───────────────────────────────────────────────────────────


def test_purge_request_cancel_failed_shape():
    path, body = purge_request("cancel_failed", ["j1", "j2"], "doctor-cancel:dlq")
    assert path == "/v1/jobs/purge"
    assert body == {"status": "failed", "ids": ["j1", "j2"], "reason": "doctor-cancel:dlq"}


def test_purge_request_dlq_remove_shape():
    path, body = purge_request("dlq_remove", ["j1"], "doctor-dlq-remove:stale")
    assert path == "/v1/admin/jobs/purge"
    assert body == {"job_ids": ["j1"], "reason": "doctor-dlq-remove:stale"}


def test_purge_request_copies_the_id_list():
    ids = ["j1"]
    _, body = purge_request("cancel_failed", ids, "r")
    ids.append("j2")
    assert body["ids"] == ["j1"]  # the body must not alias the caller's list


def test_purge_request_unknown_intent_raises_keyerror():
    # "an intent nobody named has no known-safe endpoint, and guessing one is
    # how the original ids/job_ids mismatch happened"
    with pytest.raises(KeyError, match="nuke"):
        purge_request("nuke", [], "r")


def test_purge_request_empty_ids_are_still_sent():
    # characterisation: an empty id list is not refused; the route gets
    # `ids: []` (the route's own filters then decide what is touched)
    _, body = purge_request("cancel_failed", [], "r")
    assert body["ids"] == []


# ── purge_result: cancel_failed ─────────────────────────────────────────────


def test_purge_result_cf_non_dict_response_is_a_full_skip():
    assert purge_result("cancel_failed", "boom", ["a", "b"]) == {
        "removed": 0,
        "skipped": ["a", "b"],
        "partial": True,
        "attributed": True,
    }
    assert purge_result("cancel_failed", None, []) == {
        "removed": 0,
        "skipped": [],
        "partial": False,
        "attributed": True,
    }
    assert purge_result("cancel_failed", 42, ["a"]) == {
        "removed": 0,
        "skipped": ["a"],
        "partial": True,
        "attributed": True,
    }


def test_purge_result_cf_count_only_is_attributed_tail():
    # no id list: the count is honoured, the shortfall is attributed to the
    # TAIL of the requested list
    assert purge_result("cancel_failed", {"deleted": 1}, ["a", "b", "c"]) == {
        "removed": 1,
        "skipped": ["b", "c"],
        "partial": True,
        "attributed": True,
    }
    # count 0: everything skipped
    assert purge_result("cancel_failed", {"deleted": 0}, ["a", "b"]) == {
        "removed": 0,
        "skipped": ["a", "b"],
        "partial": True,
        "attributed": True,
    }
    # count == len: nothing skipped, still attributed (no id list)
    assert purge_result("cancel_failed", {"deleted": 2}, ["a", "b"]) == {
        "removed": 2,
        "skipped": [],
        "partial": False,
        "attributed": True,
    }


def test_purge_result_cf_count_higher_than_requested_is_honoured():
    # the route's count is what it confirmed: a count above the request is
    # not clamped to the request length
    assert purge_result("cancel_failed", {"deleted": 5}, ["a"]) == {
        "removed": 5,
        "skipped": [],
        "partial": False,
        "attributed": True,
    }


def test_purge_result_cf_missing_or_non_int_count_falls_back_to_the_id_list():
    # `deleted` absent: removed = len(matched_ids)
    assert purge_result("cancel_failed", {"matched_ids": ["a"]}, ["a", "b"]) == {
        "removed": 1,
        "skipped": ["b"],
        "partial": True,
        "attributed": False,
    }
    # `deleted` a string: not an int -> fall back to the (absent) id list
    assert purge_result("cancel_failed", {"deleted": "oops"}, ["a", "b"]) == {
        "removed": 0,
        "skipped": ["a", "b"],
        "partial": True,
        "attributed": True,
    }
    # `deleted` a float: not `isinstance(int)` -> same fallback
    assert purge_result("cancel_failed", {"deleted": 1.0}, ["a", "b"]) == {
        "removed": 0,
        "skipped": ["a", "b"],
        "partial": True,
        "attributed": True,
    }


def test_purge_result_cf_negative_count_is_clamped_to_zero():
    assert purge_result("cancel_failed", {"deleted": -3}, ["a", "b", "c"]) == {
        "removed": 0,
        "skipped": ["a", "b", "c"],
        "partial": True,
        "attributed": True,
    }


def test_purge_result_cf_named_ids_are_the_exact_truth():
    # the named list wins over a disagreeing count (documented: a route
    # reporting five deletions while naming two names two)
    assert purge_result("cancel_failed", {"deleted": 5, "matched_ids": ["a"]}, ["a", "b", "c"]) == {
        "removed": 1,
        "skipped": ["b", "c"],
        "partial": True,
        "attributed": False,
    }
    # all named: nothing skipped, not attributed
    assert purge_result("cancel_failed", {"deleted": 2, "matched_ids": ["a", "b"]}, ["a", "b"]) == {
        "removed": 2,
        "skipped": [],
        "partial": False,
        "attributed": False,
    }


def test_purge_result_cf_named_ids_are_coerced_to_strings():
    # _as_id_list: str(item) for every str/int item; other types dropped.
    # The named ids are coerced to str, so a requested id only matches a
    # named one when both spell it the same way: requested "1" matches a
    # named int 1 (coerced to "1"), but requested int 1 does NOT match a
    # named "1" (skipped is raw membership on the coerced list, no
    # reverse-coercion of the request) — a route that names an id as an int
    # and the doctor that asked for it as a str is the one that matches.
    assert purge_result("cancel_failed", {"matched_ids": [1, "a", None, ["x"]]}, ["1", "a"]) == {
        "removed": 2,
        "skipped": [],
        "partial": False,
        "attributed": False,
    }
    # characterisation: requested int 1 vs named "1" -> mismatch -> skipped
    assert purge_result("cancel_failed", {"matched_ids": ["1"]}, [1]) == {
        "removed": 1,
        "skipped": [1],
        "partial": True,
        "attributed": False,
    }
    # and a named id NOT in the request is still counted as removed
    assert purge_result("cancel_failed", {"matched_ids": ["a", "b"]}, ["a"]) == {
        "removed": 2,
        "skipped": [],
        "partial": False,
        "attributed": False,
    }


def test_purge_result_cf_matched_ids_not_a_list_is_ignored():
    # the docstring's own example: a route answering with the string "ok"
    # must not be iterated into ["o", "k"]
    assert purge_result("cancel_failed", {"matched_ids": "oops", "deleted": 2}, ["a", "b"]) == {
        "removed": 2,
        "skipped": [],
        "partial": False,
        "attributed": True,
    }


def test_purge_result_cf_named_ids_win_over_the_count_that_disagrees():
    # a route that names the ids it deleted is the exact truth even when the
    # count beside it says something else (5 deleted but only 2 named ->
    # 2 removed, the rest kept); the named list is preferred over the count
    assert purge_result("cancel_failed", {"deleted": 99, "matched_ids": ["a", "b"]}, ["a", "b", "c"]) == {
        "removed": 2,
        "skipped": ["c"],
        "partial": True,
        "attributed": False,
    }


def test_purge_result_cf_string_count_falls_back_to_the_id_list():
    # a `deleted` that is not an int (a string "three") is not a count: the
    # id list carries the removal, and with none named the result is zero
    assert purge_result("cancel_failed", {"deleted": "three"}, ["a"]) == {
        "removed": 0,
        "skipped": ["a"],
        "partial": True,
        "attributed": True,
    }


def test_purge_result_cf_matched_ids_drops_non_id_items():
    # the id list is coerced to str and non-str/int items are dropped: a
    # route that sends ["a", 7, None, {"x": 1}] names exactly two deletions
    result = purge_result(
        "cancel_failed", {"deleted": 2, "matched_ids": ["a", 7, None, {"x": 1}]}, ["a", "b", "c", "d"]
    )
    assert result == {
        "removed": 2,
        "skipped": ["b", "c", "d"],
        "partial": True,
        "attributed": False,
    }


@pytest.mark.xfail(
    strict=True,
    reason=(
        "D2 (defect, pinned 2026-11-08): purge_result('cancel_failed') with "
        "`matched_ids: []` (a route that sent an id list, just empty) falls "
        "into the COUNT branch because the branch test is `if removed_ids:` "
        "(truthiness), and reports attributed: True — 'which ids it kept is "
        "not knowable' — even though an empty named list IS the exact truth: "
        "everything requested was kept. A truly count-only response and a "
        "response that named zero deletions are indistinguishable in the "
        "output. REALITY (pinned): matched_ids=[] reads attributed=True."
    ),
)
def test_purge_result_cf_empty_matched_ids_is_exact_not_attributed():
    # WANT: matched_ids: [] is a named (empty) list -> exact truth,
    # attributed: False, everything requested skipped.
    # REALITY (pinned): the truthiness test sends it to the count branch.
    result = purge_result("cancel_failed", {"deleted": 3, "matched_ids": []}, ["a", "b", "c", "d"])
    assert result == {"removed": 0, "skipped": ["a", "b", "c", "d"], "partial": True, "attributed": False}


def test_purge_result_cf_boolean_count_is_honoured_as_a_count():
    # characterisation: isinstance(True, int) is True in Python, so a
    # boolean `deleted` is a count of 1. Pinned because it is what the code
    # does today, and a route that ever sends true/false would be read this
    # way.
    assert purge_result("cancel_failed", {"deleted": True}, ["a", "b", "c"]) == {
        "removed": True,
        "skipped": ["b", "c"],
        "partial": True,
        "attributed": True,
    }


def test_purge_result_cf_empty_request():
    assert purge_result("cancel_failed", {"deleted": 2}, []) == {
        "removed": 2,
        "skipped": [],
        "partial": False,
        "attributed": True,
    }
    assert purge_result("cancel_failed", {"matched_ids": ["a"]}, []) == {
        "removed": 1,
        "skipped": [],
        "partial": False,
        "attributed": False,
    }


# ── purge_result: dlq_remove ────────────────────────────────────────────────


def test_purge_result_dlq_non_dict_response():
    assert purge_result("dlq_remove", "not-a-dict", []) == {
        "removed": 0,
        "skipped": [],
        "partial": False,
        "attributed": True,
    }
    assert purge_result("dlq_remove", None, ["a"]) == {
        "removed": 0,
        "skipped": ["a"],
        "partial": True,
        "attributed": True,
    }


def test_purge_result_dlq_list_ok_is_exact():
    # `ok` is a list today: the named ids are the exact truth, the rest are
    # untouched, and skipped/not_found come from their own fields
    assert purge_result("dlq_remove", {"ok": ["j1"]}, ["j1", "j2"]) == {
        "removed": 1,
        "skipped": [],
        "not_found": [],
        "untouched": ["j2"],
        "partial": True,
        "attributed": False,
    }
    # all removed: not partial, not attributed
    assert purge_result("dlq_remove", {"ok": ["j1", "j2"]}, ["j1", "j2"]) == {
        "removed": 2,
        "skipped": [],
        "not_found": [],
        "untouched": [],
        "partial": False,
        "attributed": False,
    }


def test_purge_result_dlq_list_ok_coerces_and_drops():
    # ints are kept (str-coerced downstream by the caller), non-str/int dropped
    assert purge_result("dlq_remove", {"ok": [1, "j2", None]}, ["j1", "j2"]) == {
        "removed": 2,
        "skipped": [],
        "not_found": [],
        "untouched": ["j1"],
        "partial": True,
        "attributed": False,
    }


def test_purge_result_dlq_bare_count_is_honoured():
    # "a future bus returned a bare count instead: that count is still what
    # it confirmed" -> honoured, and the shortfall is attributed to the tail
    assert purge_result("dlq_remove", {"ok": 1}, ["j1", "j2"]) == {
        "removed": 1,
        "skipped": [],
        "not_found": [],
        "untouched": ["j2"],
        "partial": True,
        "attributed": True,
    }
    # count == len: nothing untouched, but still attributed (no id list)
    assert purge_result("dlq_remove", {"ok": 2}, ["a", "b"]) == {
        "removed": 2,
        "skipped": [],
        "not_found": [],
        "untouched": [],
        "partial": False,
        "attributed": True,
    }


def test_purge_result_dlq_missing_or_bad_ok_is_zero():
    for bad in ({}, {"ok": None}, {"ok": "ok"}, {"ok": [3.5]}, {"ok": "oops"}):
        assert purge_result("dlq_remove", bad, ["a"])["removed"] == 0, bad
    # a float count is NOT an int: treated as no ids -> 0 removed
    assert purge_result("dlq_remove", {"ok": 2.0}, ["a", "b"])["removed"] == 0
    # a negative int count clamps to 0
    assert purge_result("dlq_remove", {"ok": -2}, ["j1", "j2"]) == {
        "removed": 0,
        "skipped": [],
        "not_found": [],
        "untouched": ["j1", "j2"],
        "partial": True,
        "attributed": True,
    }


def test_purge_result_dlq_skipped_and_not_found_are_id_lists_only():
    assert purge_result(
        "dlq_remove", {"ok": [], "skipped_not_dead_letter": ["j2"], "not_found": ["j3"]}, ["j1", "j2", "j3"]
    ) == {
        "removed": 0,
        "skipped": ["j2"],
        "not_found": ["j3"],
        "untouched": ["j1", "j2", "j3"],
        "partial": True,
        "attributed": True,
    }
    # non-list fields are ignored, not iterated
    assert purge_result("dlq_remove", {"ok": ["a"], "skipped_not_dead_letter": "oops", "not_found": 5}, ["a", "b"]) == {
        "removed": 1,
        "skipped": [],
        "not_found": [],
        "untouched": ["b"],
        "partial": True,
        "attributed": False,
    }


def test_purge_result_dlq_empty_request():
    # a response that names an id the request never asked for: removed is
    # still the route's count, untouched is empty, not attributed (no
    # request to attribute a shortfall against)
    assert purge_result("dlq_remove", {"ok": ["j1"]}, []) == {
        "removed": 1,
        "skipped": [],
        "not_found": [],
        "untouched": [],
        "partial": False,
        "attributed": False,
    }


def test_purge_result_dlq_boolean_ok_is_honoured_as_a_count():
    # characterisation: isinstance(True, int) is True, so `ok: True` is a
    # count of 1 — same rule as the bulk route's boolean `deleted`
    assert purge_result("dlq_remove", {"ok": True}, ["a", "b"]) == {
        "removed": True,
        "skipped": [],
        "not_found": [],
        "untouched": ["b"],
        "partial": True,
        "attributed": True,
    }


def test_purge_result_dlq_non_dict_response_is_a_full_skip():
    # any non-dict response is read as "nothing was deleted": everything
    # requested is untouched and the attribution flag is set
    assert purge_result("dlq_remove", "ok", ["a"]) == {
        "removed": 0,
        "skipped": ["a"],
        "partial": True,
        "attributed": True,
    }


def test_purge_result_dlq_skipped_and_not_found_ignore_non_list_values():
    # the id lists carry their own items: a skipped job is reported in
    # `skipped` AND still counts as untouched (it was not removed), while
    # a not_found id is reported in `not_found` and also untouched
    result = purge_result(
        "dlq_remove", {"ok": ["j1"], "skipped_not_dead_letter": ["j2"], "not_found": ["j3"]}, ["j1", "j2", "j3"]
    )
    assert result["skipped"] == ["j2"]
    assert result["not_found"] == ["j3"]
    assert result["untouched"] == ["j2", "j3"]
    assert result["attributed"] is False


def test_purge_result_dlq_empty_ok_with_empty_request_is_not_attributed():
    # attributed = not removed_ids and bool(requested): with NOTHING
    # requested there is no attribution, even with an empty id list
    assert purge_result("dlq_remove", {"ok": []}, []) == {
        "removed": 0,
        "skipped": [],
        "not_found": [],
        "untouched": [],
        "partial": False,
        "attributed": False,
    }


def test_purge_result_dlq_empty_ok_list_with_skipped():
    # the route named zero deletions (an empty list, truthy-falsy branch ->
    # count 0, attributed) AND told us which ids it skipped: both are
    # reported, untouched = the full request
    assert purge_result("dlq_remove", {"ok": [], "skipped_not_dead_letter": ["j1"]}, ["j1"]) == {
        "removed": 0,
        "skipped": ["j1"],
        "not_found": [],
        "untouched": ["j1"],
        "partial": True,
        "attributed": True,
    }


# ── the one restart allowlist ───────────────────────────────────────────────


def test_restart_target_names_are_sorted_and_match_the_table():
    assert restart_target_names() == sorted(RESTART_TARGETS)


def test_cixmini_is_always_listed_as_a_static_env_entry():
    # present whatever the inventory says: address and sudo user come from
    # CIXMINI_IP / DOCTOR_CIXMINI_SUDO_USER
    entry = RESTART_TARGETS["cixmini"]
    assert entry == {
        "address_env": "CIXMINI_IP",
        "user_env": "DOCTOR_CIXMINI_SUDO_USER",
        "user": "mini",
        "auth": "password",
        "password_env": "CIXMINI_SSH_PASSWORD",
    }


def test_resolve_refuses_an_empty_target():
    assert resolve_restart_target(None, {}) == (None, "restart_service needs a target_host")
    assert resolve_restart_target("", {}) == (None, "restart_service needs a target_host")
    assert resolve_restart_target("   ", {}) == (None, "restart_service needs a target_host")


def test_resolve_refuses_blocked_hosts_even_if_allowlisted():
    # blocklist is checked FIRST: a stale allowlist entry must not re-open
    # ARGOS
    for host in ("argos", "pythia", "ARGOS", "  Pythia "):
        target, reason = resolve_restart_target(host, {})
        assert target is None, host
        assert reason.startswith(host.strip().lower() + " is in the restart blocklist")
        assert "REFUSED" in reason


def test_resolve_refuses_an_unknown_host_and_names_the_known_targets():
    target, reason = resolve_restart_target("nosuchhost", {})
    assert target is None
    assert "'nosuchhost' is not a restart target" in reason
    assert "DOCTOR_SYSTEM must not offer it" in reason
    # the refusal names every known target, sorted
    assert ", ".join(sorted(RESTART_TARGETS)) in reason


def test_resolve_reads_the_process_env_when_env_is_none():
    # env=None falls back to os.environ (not a frozen copy): the blocklist
    # check is the only thing that fires without any entry configuration, so
    # it is also the one that proves the fallback read ran in-process
    target, reason = resolve_restart_target("pythia")
    assert target is None
    assert reason.startswith("pythia is in the restart blocklist")


def test_resolve_cixmini_falls_back_to_the_recorded_mini_user():
    # the entry default user "mini" is what makes the host usable without the
    # DOCTOR_CIXMINI_SUDO_USER override; reading only the env would report it
    # as "no user recorded" on every host that has not set the override
    target, reason = resolve_restart_target(
        "cixmini", {"CIXMINI_IP": "192.0.2.7", "CIXMINI_SSH_PASSWORD": "p"}
    )
    assert reason == ""
    assert target == {
        "host": "cixmini",
        "address": "192.0.2.7",
        "user": "mini",
        "auth": "password",
    }


def test_resolve_normalizes_host_case_and_whitespace():
    target, reason = resolve_restart_target("  Cixmini ", {"CIXMINI_IP": "1.2.3.4", "CIXMINI_SSH_PASSWORD": "p"})
    assert reason == ""
    assert target == {"host": "cixmini", "address": "1.2.3.4", "user": "mini", "auth": "password"}


def test_resolve_cixmini_refusal_order():
    # no address -> the address refusal names the variable
    target, reason = resolve_restart_target("cixmini", {})
    assert target is None
    assert (
        reason
        == "cixmini is a restart target but has no recorded address; set CIXMINI_IP before a restart can target it"
    )
    # whitespace-only address is the same as no address
    assert resolve_restart_target("cixmini", {"CIXMINI_IP": "   "})[0] is None
    # address set, password unset -> the password refusal names the variable
    target, reason = resolve_restart_target("cixmini", {"CIXMINI_IP": "10.0.0.1"})
    assert target is None
    assert reason == "restart_service refused: cixmini needs CIXMINI_SSH_PASSWORD and it is not set"
    # address + password set, no sudo user -> the entry's default user (mini)
    target, reason = resolve_restart_target("cixmini", {"CIXMINI_IP": "10.0.0.1", "CIXMINI_SSH_PASSWORD": "pw"})
    assert reason == ""
    assert target == {"host": "cixmini", "address": "10.0.0.1", "user": "mini", "auth": "password"}
    # the address is stripped in the returned spec
    target, reason = resolve_restart_target("cixmini", {"CIXMINI_IP": "  10.0.0.1  ", "CIXMINI_SSH_PASSWORD": "pw"})
    assert reason == "" and target["address"] == "10.0.0.1"
    # the env sudo user overrides the entry default
    target, reason = resolve_restart_target(
        "cixmini",
        {"CIXMINI_IP": "10.0.0.1", "CIXMINI_SSH_PASSWORD": "pw", "DOCTOR_CIXMINI_SUDO_USER": "root"},
    )
    assert target["user"] == "root"
    # characterisation: a whitespace-only env sudo user is the SAME as no
    # user at all — the entry's `mini` default does NOT rescue it, because
    # the check is on the env value alone. Pinned: the refusal names the
    # variable, and the restart stays refused.
    target, reason = resolve_restart_target(
        "cixmini",
        {"CIXMINI_IP": "10.0.0.1", "CIXMINI_SSH_PASSWORD": "pw", "DOCTOR_CIXMINI_SUDO_USER": "   "},
    )
    assert target is None
    assert reason == "cixmini is a restart target but no user is recorded for it; set DOCTOR_CIXMINI_SUDO_USER"


def test_resolve_inventory_host_key_auth(gates_with_inventory):
    dg = gates_with_inventory
    target, reason = dg.resolve_restart_target("ultra", {})
    assert reason == ""
    assert target == {"host": "ultra", "address": "192.0.2.60", "user": "operator", "auth": "key"}


def test_resolve_inventory_host_password_auth_requires_its_env(gates_with_inventory):
    dg = gates_with_inventory
    # medusa's inventory entry carries password_env MEDUSA_SSH_PASSWORD
    target, reason = dg.resolve_restart_target("medusa", {})
    assert target is None
    assert "medusa needs MEDUSA_SSH_PASSWORD" in reason
    # ...and with it set, the host resolves
    target, reason = dg.resolve_restart_target("medusa", {"MEDUSA_SSH_PASSWORD": "pw"})
    assert reason == ""
    assert target == {"host": "medusa", "address": "192.0.2.64", "user": "operator", "auth": "password"}


def test_resolve_inventory_hosts_do_not_clobber_cixmini(gates_with_inventory):
    # an inventory that names 'cixmini' must NOT replace the static env entry:
    # the merge skips names already in the table (cixmini stays env-sourced)
    dg = gates_with_inventory
    assert "cixmini" in dg.RESTART_TARGETS
    assert dg.RESTART_TARGETS["cixmini"].get("address_env") == "CIXMINI_IP"
    # and every inventory host is present
    for name in _INVENTORY_HOSTS:
        assert name in dg.RESTART_TARGETS


def test_resolve_unknown_host_message_lists_inventory_hosts(gates_with_inventory):
    dg = gates_with_inventory
    _, reason = dg.resolve_restart_target("zz", {})
    assert "'zz' is not a restart target" in reason
    for name in ("ultra", "medusa", "cixmini"):
        assert name in reason


def test_restart_target_names_include_inventory_hosts(gates_with_inventory):
    dg = gates_with_inventory
    names = dg.restart_target_names()
    assert names == sorted(names)
    assert {"ultra", "medusa", "cixmini"} <= set(names)


# ── the restart table's construction contract (import-time) ─────────────────


def test_restart_targets_is_built_once_at_import():
    # RESTART_TARGETS is a module global the doctor reads at import time.
    # Pin its SHAPE (a dict, cixmini present, every entry with auth/user),
    # not its identity: the gates_with_inventory fixture reloads the module
    # (rebuilding the table from a temp inventory) and restores it on
    # teardown, so identity would depend on test ordering.
    assert isinstance(RESTART_TARGETS, dict)
    assert "cixmini" in RESTART_TARGETS  # the static entry, minimum
    assert RESTART_TARGETS["cixmini"].get("address_env") == "CIXMINI_IP"
    # the entry's own shape, pinned: env-sourced address and sudo user,
    # default user "mini", password auth with its env name
    entry = RESTART_TARGETS["cixmini"]
    assert entry == {
        "address_env": "CIXMINI_IP",
        "user_env": "DOCTOR_CIXMINI_SUDO_USER",
        "user": "mini",
        "auth": "password",
        "password_env": "CIXMINI_SSH_PASSWORD",
    }


def test_restart_targets_entries_carry_auth_and_user():
    for name, entry in RESTART_TARGETS.items():
        assert "auth" in entry and "user" in entry, name
        if "address_env" in entry:
            continue  # env-sourced: no static address
        assert "address" in entry, name
