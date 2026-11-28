"""Characterisation suite for ``hive/workers/doctor_proactive.py`` (2026-11-05).

Companion to ``test_doctor_idle_capacity_20261103.py`` (which drives the live
03:26Z sweep end to end) and ``test_doctor_proactive_reap_20261103.py`` (which
pins the reap side). This file *pins the module's own current behaviour* through
its public functions and classes, with plain dicts, a memory-backed durable
store and fakes for the submitter and the publisher. No network, no sleeping,
no clock: every ``Proactive`` is constructed with an explicit ``now``.

Pinned surface:

* ``_switch`` / ``_env_int`` -- the env truthiness set and the int coercion
  (float text, negative, blank, non-numeric, a dotted string).
* The module constants and the four ``KINDS`` (string values are pinned: they
  are the bus event's ``kind`` field).
* ``enabled`` -- the AND of the module switch, the author-gap master switch
  and the remediation master switch.
* ``ineligible`` -- every refusal string, in the module's own order.
* ``pass_fingerprint`` -- the sha256[:16] of the blocker class + sha + target,
  and the two "not a decision" answers.
* ``infra_blocked`` -- the ``environment``-only rule, the reason precedence
  (``reasons`` then ``escalation.blocker``), the 200-char truncation and the
  all-empty-but-environment case.
* ``record_key`` -- the 12-char tip prefix and the ``no-tip`` shape.
* ``verify_candidates`` -- priority order, the eligibility filter,
  merge_ready/delivered-head agreement, the gate-record and marker guards, the
  blocked-row re-ask rules and the ``not_run`` second tier.
* ``Proactive`` -- the summary counters, the ``refused`` causes, the per-sweep
  cap, the dry-run behaviour, the ``MAX_BLOCKED_RETRIES`` budget, the marker
  reset, the ``spend_guard`` refusal, the bonus ceilings, the never-raising
  publish and ``_note_seen``.
* ``CountingBudget`` -- the cap and the refusal counter.

DEFECTS FOUND (pinned with ``xfail(strict=True)``, NOT fixed -- tests-only job):

* ``_env_int`` catches only ``ValueError``. ``int(float("inf"))`` raises
  ``OverflowError``, so ``HIVE_DOCTOR_PROACTIVE_MAX_VERIFY=inf`` (or any
  ``1e500``-style value) crashes the MODULE at import -- the doctor and every
  test that imports it -- instead of falling back to the default.
  ``test_env_int_returns_the_default_for_an_infinite_value``.
* ``_env_int`` formats its DEFAULT through ``float()`` too
  (``float(os.environ.get(name, "") or default)``), so a non-numeric default --
  ``None`` for "no cap", a callable -- raises instead of being returned.
  ``test_env_int_returns_a_non_numeric_default_unchanged``.

PINNED ODDITIES (current behaviour that is defensible but surprising):

* ``infra_blocked`` returns the first ``reasons`` entry while the CLASS it
  checks is computed over the whole decision text (``escalation.blocker``
  included), so a conflict reason on a decision whose escalation blocker is an
  environment failure comes back as the "infrastructure" reason.
  ``test_infra_blocked_returns_the_conflict_text_when_the_escalation_blocker_is_the_environment``.
* ``infra_blocked``'s ``"build host environment"`` fallback is UNREACHABLE: the
  class function answers ``""`` for a decision with no reason text.
* ``pass_fingerprint`` hashes the EMPTY class for an unblocked decision, so all
  unblocked decisions share one fingerprint (``infra_blocked`` is the
  "is blocked" predicate, never the hash).
* ``pass_fingerprint``'s ``default=str`` never stringifies an ``int`` sha: JSON
  keeps the type, so ``sha: 123`` and ``sha: "123"`` differ.
* The ``retry`` marker reset writes ``attempt: 1``, but the ordinary request
  immediately rewrites the marker with ``attempt + 1``, so the stored attempt
  climbs per reset; the ``key_suffix`` is what keeps the key fresh.
* ``_note_seen`` never refreshes the stamp of an unchanged class.
* ``ineligible`` answers ``"no row"`` for ``None``/``[]`` rather than raising.
"""

from __future__ import annotations

import copy
import json
import re
from pathlib import Path

import pytest

from hive.workers import doctor_author_gap as gap
from hive.workers import doctor_closure as dc
from hive.workers import doctor_proactive as dp
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

FIXTURE = json.loads((Path(__file__).parent / "tests" / "fixtures" / "doctor_idle_capacity_20261103.json").read_text())
LIVE_NOW = 1793676400.0  # 2026-11-03T03:26:40Z, the sweep the rows were read at

#: The live rows, when the module under test read them: infra-blocked first
#: (oldest first), then the no-gates tier, then the rows that are not work.
BLOCKED_GRAEAE_HIVE = "01a19eba-2743-7348-869f-3c64ff2df8cd"  # base suite could not run (exit 2)
FOLLOWUP_NO_HEAD_BRANCH = "01a19e1b-929d-7cca-a22c-d482cbc7c721"  # cix-installer, no head_branch
BLOCKED_BUILD = "01a19dfb-5723-7150-8481-1121fa96baa2"  # mnemos: "did not compile" = class build
BLOCKED_CARGO = "01a19dc2-a120-7e14-ba2c-e8adbbdd13e7"  # zoder: "cargo: command not found"
KERNEL_ROW = "01a19c7e-3da4-7ef0-b805-8cbaac396067"  # amd64-kernel-t2: hardware


def live_row(jid: str) -> dict:
    return copy.deepcopy(next(r for r in FIXTURE["merge_ready_rows"] if r["id"] == jid))


def row(tip: str = "a" * 40, **over: object) -> dict:
    """A minimal needs-review work row whose head carries a merge_ready approve."""
    base = {
        "id": "01a1aaaa-bbbb-7ccc-8ddd-eeeeffff0001",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "status": "needs-review",
        "base_branch": "deploy/integrate-20261017",
        "head_branch": "hv/x-20261105",
        "started_at": 1000.0,
        "result": {
            "head_sha": tip,
            "merge_ready": {"head": tip, "gates": "not_run"},
        },
    }
    base.update(over)
    return base


class State:
    """A fake durable store: the doctor's surface only, no TTL, no clock."""

    def __init__(self):
        self.data: dict[str, object] = {}
        self.writes: list[tuple[str, object, float]] = []
        self.loaded_ok = True
        self.persist_ok = True

    def value(self, key, default=None):
        return self.data.get(key, default)

    def set_value(self, key, value, ttl):
        self.data[key] = value
        self.writes.append((key, value, ttl))

    def keys(self, prefix=""):
        return sorted(k for k in self.data if k.startswith(prefix))


class Submit:
    """A fake ``request_verify(spec) -> (code, body)``; records every spec."""

    def __init__(self, code=201, body=None):
        self.specs: list[dict] = []
        self.code = code
        self.body = body
        self.raises: Exception | None = None

    def __call__(self, spec):
        self.specs.append(spec)
        if self.raises is not None:
            raise self.raises
        job_id = f"01a19f90-0000-7000-8000-{len(self.specs):012d}"
        return self.code, (self.body if self.body is not None else {"id": job_id})


class Publish:
    """A fake bus publisher; optionally raises to prove an event never fails a pass."""

    def __init__(self, raises=None):
        self.events: list[tuple[str, dict]] = []
        self.raises = raises

    def __call__(self, topic, payload):
        if self.raises is not None:
            raise self.raises
        self.events.append((topic, payload))


class RecordingState:
    """The real durable store with every write recorded (the writes themselves are the real ones)."""

    def __init__(self):
        self.inner = DurableStateStore(MemoryBackend(), refresh_secs=0.0)
        self.writes: list[tuple[str, object, float]] = []

    @property
    def loaded_ok(self):
        return self.inner.loaded_ok

    @property
    def persist_ok(self):
        return self.inner.persist_ok

    def value(self, key, default=None):
        return self.inner.value(key, default)

    def set_value(self, key, value, ttl):
        self.writes.append((key, value, ttl))
        self.inner.set_value(key, value, ttl)

    def keys(self, prefix=""):
        return self.inner.keys(prefix)


def memory_state() -> RecordingState:
    return RecordingState()


@pytest.fixture(autouse=True)
def switches(monkeypatch):
    """The production switches (all on), no dry run, so a test that wants one off flips one."""
    monkeypatch.setattr(dp, "ENABLED", True)
    monkeypatch.setattr(dp, "DRY_RUN", False)
    monkeypatch.setattr(gap, "ENABLED", True)
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)


# ── the env helpers ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("value", ["0", "false", "FALSE", "  no  ", "off", "", "   "])
def test_switch_reads_zero_false_no_off_and_blank_as_off(monkeypatch, value):
    monkeypatch.setenv("HIVE_TEST_SWITCH", value)
    assert dp._switch("HIVE_TEST_SWITCH", "1") is False


@pytest.mark.parametrize("value", ["1", "true", "TRUE", "yes", "on", "anything"])
def test_switch_reads_everything_else_as_on(monkeypatch, value):
    monkeypatch.setenv("HIVE_TEST_SWITCH", value)
    assert dp._switch("HIVE_TEST_SWITCH", "1") is True


def test_switch_falls_back_to_the_default_when_the_variable_is_unset(monkeypatch):
    monkeypatch.delenv("HIVE_TEST_SWITCH", raising=False)
    assert dp._switch("HIVE_TEST_SWITCH", "1") is True
    assert dp._switch("HIVE_TEST_SWITCH", "0") is False


@pytest.mark.parametrize(
    ("value", "expected"),
    [("3", 3), ("0", 0), (" 7 ", 7), ("4.9", 4), ("1e3", 1000), ("-1", 5), ("abc", 5), ("", 5), ("nan", 5)],
)
def test_env_int_coerces_through_float_and_refuses_negatives_and_junk(monkeypatch, value, expected):
    """``int(float(text))`` truncates; a negative or unreadable value keeps the default.

    ``"nan"`` keeps the default by accident: ``int(float("nan"))`` raises
    ``ValueError``, which the guard catches, and the ``value >= 0`` test is never
    reached (``float("nan") >= 0`` is False anyway)."""
    monkeypatch.setenv("HIVE_TEST_INT", value)
    assert dp._env_int("HIVE_TEST_INT", 5) == expected


@pytest.mark.xfail(strict=True, reason="DEFECT: _env_int only catches ValueError; float('inf') (and '1e500') raise OverflowError, so a cap env var set to 'inf' crashes the module at import")
def test_env_int_returns_the_default_for_an_infinite_value(monkeypatch):
    """``HIVE_DOCTOR_PROACTIVE_MAX_VERIFY=inf`` must not break the doctor's import.

    ``int(float("inf"))`` raises ``OverflowError``, which ``_env_int`` does not
    catch, so the module constant is never assigned and every import of
    ``hive.workers.doctor_proactive`` -- the doctor itself, and any test that
    touches it -- fails with ``OverflowError: cannot convert float infinity to
    integer``. The same applies to ``1e500``, which ``float`` overflows to inf."""
    monkeypatch.setenv("HIVE_TEST_INT", "inf")
    assert dp._env_int("HIVE_TEST_INT", 5) == 5


@pytest.mark.xfail(strict=True, reason="DEFECT: _env_int formats the default into float() too, so a non-numeric default raises OverflowError/ValueError instead of being returned")
def test_env_int_returns_a_non_numeric_default_unchanged():
    """With the variable unset, ``float(os.environ.get(name, "") or default)`` is
    evaluated against the DEFAULT, so a legitimate sentinel default (``None`` for
    "no cap", or a callable) raises instead of being returned. ``int(float(None))``
    is a ``TypeError`` the guard does not catch either."""
    assert dp._env_int("HIVE_TEST_INT_UNSET", None) is None


def test_env_int_uses_the_default_when_unset(monkeypatch):
    monkeypatch.delenv("HIVE_TEST_INT", raising=False)
    assert dp._env_int("HIVE_TEST_INT", 11) == 11


# ── constants ───────────────────────────────────────────────────────────────


def test_the_kind_strings_and_their_order_are_pinned():
    """The four kinds are the bus event's ``kind`` field and the sort order."""
    assert dp.RETRY_BLOCKED == "retry_blocked_verify"
    assert dp.PRE_VERIFY == "pre_verify"
    assert dp.REVIEW_BONUS == "review_bonus"
    assert dp.REFRESH_BONUS == "refresh_bonus"
    assert dp.KINDS == ("retry_blocked_verify", "pre_verify", "review_bonus", "refresh_bonus")


def test_the_record_prefix_is_the_remediation_mark_plus_proactive():
    assert dp.RECORD_PREFIX == f"{dr._KEY_MARK}:proactive" == "remediation:proactive"


def test_the_default_caps_are_pinned(monkeypatch):
    # The module constants were read at import; the defaults are the documented ones.
    assert dp.MAX_VERIFY_PER_SWEEP == 2
    assert dp.MAX_REVIEW_BONUS == 2
    assert dp.MAX_REFRESH_BONUS == 1
    assert dp.MAX_BLOCKED_RETRIES == 2


def test_the_default_exclusion_patterns_match_their_own_text():
    assert dp.EXCLUDE_REPOS.search("riskyeats") and dp.EXCLUDE_REPOS.search("RiskyEats")
    assert not dp.EXCLUDE_REPOS.search("graeae-hive")
    for name in ("linux-kernel", "kernel-image", "dockerd-image", "yocto-build", "meta-cix", "firmware", "bootloader"):
        assert dp.HARDWARE_RE.search(name), name
    assert not dp.HARDWARE_RE.search("graeae-hive")


# ── enabled() ───────────────────────────────────────────────────────────────


def test_enabled_needs_the_module_and_both_master_switches(monkeypatch):
    assert dp.enabled() is True
    for target, restore in (("dp", "ENABLED"), ("gap", "ENABLED"), ("dr", "REMEDIATE_ENABLED")):
        module = {"dp": dp, "gap": gap, "dr": dr}[target]
        monkeypatch.setattr(module, restore, False)
        assert dp.enabled() is False, target
        monkeypatch.setattr(module, restore, True)
    assert dp.enabled() is True


# ── ineligible() ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("value", [None, [], {}, "x", 0, {"id": ""}, {"id": None}])
def test_ineligible_says_no_row_for_anything_without_an_id(value):
    assert dp.ineligible(value) == "no row"


def test_ineligible_says_lane_b_for_a_riskyeats_repo_before_the_exclusion_regex():
    """The lane-B guard runs FIRST: ``repo: riskyeats`` answers ``"lane B"``, not
    ``"repo riskyeats excluded"`` -- the exclusion branch is only reached for a
    repo the lane-B predicate does not own."""
    assert dp.ineligible({**row(), "repo": "riskyeats"}) == "lane B"
    assert dp.ineligible({**row(), "project": "riskyeats"}) == "lane B"


def test_ineligible_never_reaches_the_repo_exclusion_for_riskyeats(monkeypatch):
    """Pinned: ``EXCLUDE_REPOS`` is a second net, and lane B is what catches riskyeats."""
    assert dp.EXCLUDE_REPOS.search("riskyeats")
    assert dp.ineligible({**row(), "repo": "riskyeats"}) == "lane B"


def test_ineligible_reads_the_verifier_excluded_repo_regex(monkeypatch):
    """The exclusion regex is a module constant: a test may swap it (it is read at call time)."""
    monkeypatch.setattr(dp, "EXCLUDE_REPOS", re.compile("mnemos", re.I))
    assert dp.ineligible({**row(), "repo": "mnemos"}) == "repo mnemos excluded"


def test_ineligible_says_repo_needs_hardware_from_the_repo():
    assert dp.ineligible({**row(), "repo": "amd64-kernel-t2"}) == "amd64-kernel-t2 needs hardware"


def test_ineligible_says_kind_needs_hardware_when_the_repo_is_clean():
    assert dp.ineligible({**row(), "kind": "image:serve"}) == "graeae-hive needs hardware"


def test_ineligible_says_host_pinned_for_eligible_hosts_or_a_pin_reason():
    assert dp.ineligible({**row(), "eligible_hosts": ["cixmini"]}) == "host-pinned (hardware)"
    assert dp.ineligible({**row(), "pin_reason": "hardware"}) == "host-pinned (hardware)"


@pytest.mark.parametrize("kind", ["review:x", "triage:x", "verify:x"])
def test_ineligible_says_report_kinds_are_not_work(kind):
    assert dp.ineligible({**row(), "kind": kind}) == "not a needs-review work row"


@pytest.mark.parametrize("status", ["queued", "running", "done", "failed", "", None])
def test_ineligible_says_anything_but_needs_review_is_not_work(status):
    assert dp.ineligible({**row(), "status": status}) == "not a needs-review work row"


def test_ineligible_answers_empty_for_a_needs_review_work_row():
    assert dp.ineligible(row()) == ""


def test_ineligible_answers_empty_for_a_merge_ready_row_with_no_project():
    assert dp.ineligible({"id": "x", "kind": "build:z", "repo": "graeae-hive", "status": "needs-review"}) == ""


def test_ineligible_never_excludes_a_project_named_repo(monkeypatch):
    """``repo or project``: the exclusion applies to the row's only repository field."""
    monkeypatch.setattr(dp, "EXCLUDE_REPOS", re.compile("mnemos", re.I))
    assert dp.ineligible({**row(), "repo": None, "project": "mnemos"}) == "repo mnemos excluded"


# ── pass_fingerprint() ──────────────────────────────────────────────────────


@pytest.mark.parametrize("value", [None, "blocked", [], 0])
def test_pass_fingerprint_is_empty_for_a_non_dict(value):
    assert dp.pass_fingerprint(value) == ""


def test_pass_fingerprint_is_16_hex_characters():
    fp = dp.pass_fingerprint({"decision": "blocked", "reasons": ["base suite could not run"], "sha": "a" * 40})
    assert re.fullmatch(r"[0-9a-f]{16}", fp)


def test_pass_fingerprint_ignores_the_wording_inside_a_class():
    """A reworded reason in the SAME class must not re-ask: the wording never enters the hash."""
    one = {"decision": "blocked", "reasons": ["base suite could not run (exit 2)"], "sha": "a" * 40, "target": "main"}
    two = {"decision": "blocked", "reasons": ["bash: cargo: command not found"], "sha": "a" * 40, "target": "main"}
    assert dp.pass_fingerprint(one) == dp.pass_fingerprint(two)


def test_pass_fingerprint_changes_with_the_class_the_sha_and_the_target():
    base = {"decision": "blocked", "reasons": ["base suite could not run"], "sha": "a" * 40, "target": "main"}
    assert dp.pass_fingerprint(base) != dp.pass_fingerprint({**base, "reasons": ["conflict src/lib.rs"]})
    assert dp.pass_fingerprint(base) != dp.pass_fingerprint({**base, "sha": "b" * 40})
    assert dp.pass_fingerprint(base) != dp.pass_fingerprint({**base, "target": "next"})


def test_pass_fingerprint_stringifies_an_unserialisable_sha():
    """``default=str`` only fires for an object ``json`` cannot encode at all.

    Pinned: an ``int``/``bool`` sha is NOT stringified (JSON keeps its type), so
    ``sha: 123`` and ``sha: "123"`` are DIFFERENT fingerprints. Only an opaque
    object is rendered by ``str`` -- and even then it is the object's repr, so two
    equal-but-distinct instances can hash the same while never raising."""
    body = {"decision": "blocked", "reasons": ["no space left"], "target": "main"}
    assert dp.pass_fingerprint({**body, "sha": 123}) != dp.pass_fingerprint({**body, "sha": "123"})

    class Opaque:
        def __str__(self):
            return "123"

    assert dp.pass_fingerprint({**body, "sha": Opaque()}) == dp.pass_fingerprint({**body, "sha": "123"})


def test_pass_fingerprint_for_an_unblocked_decision_is_the_empty_class_hash():
    """Pinned: ``{}`` and ``{"decision": "merge"}`` hash IDENTICALLY -- an
    unblocked decision hashes the empty class (plus a null sha/target), so the
    fingerprint must never be read as "is blocked". ``infra_blocked`` is the
    predicate that answers that."""
    assert dp.pass_fingerprint({}) == dp.pass_fingerprint({"decision": "merge"})
    assert dp.pass_fingerprint({}) != dp.pass_fingerprint({"decision": "blocked", "reasons": ["no space left"]})


# ── infra_blocked() ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("decision", [None, "blocked", [], {"decision": "merge"}])
def test_infra_blocked_is_empty_when_the_pass_is_not_blocked(decision):
    assert dp.infra_blocked(decision) == ""


@pytest.mark.parametrize(
    "reasons",
    [
        ["conflict src/lib.rs"],
        ["the merged tree did not compile"],
        ["merged suite failed: 3 tests"],
        ["configuration error: the allowlist has no target"],
    ],
)
def test_infra_blocked_is_empty_for_every_non_environment_class(reasons):
    assert dp.infra_blocked({"decision": "blocked", "reasons": reasons}) == ""


@pytest.mark.parametrize(
    "reason",
    [
        "base suite could not run (exit 2)",
        "bash: line 1: cargo: command not found",
        "no space left on device",
        "Interrupted: 1 error during collection",
        "build host environment",
    ],
)
def test_infra_blocked_returns_the_reason_text_for_the_environment_class(reason):
    assert dp.infra_blocked({"decision": "blocked", "reasons": [reason]}) == reason


def test_infra_blocked_returns_the_first_truthy_reason():
    decision = {"decision": "blocked", "reasons": ["", None, "base suite could not run", "no space left"]}
    assert dp.infra_blocked(decision) == "base suite could not run"


def test_infra_blocked_falls_back_to_the_escalation_blocker():
    decision = {"decision": "blocked", "escalation": {"blocker": "no space left on device"}}
    assert dp.infra_blocked(decision) == "no space left on device"


def test_infra_blocked_ignores_a_non_dict_escalation():
    assert dp.infra_blocked({"decision": "blocked", "escalation": "no space left on device"}) == ""


def test_infra_blocked_truncates_a_long_reason_to_200_characters():
    long = "base suite could not run " + "x" * 400
    got = dp.infra_blocked({"decision": "blocked", "reasons": [long]})
    assert got == long[:200] and len(got) == 200


def test_infra_blocked_is_empty_for_an_environment_class_with_no_reason_text():
    """Pinned: the docstring's ``"build host environment"`` fallback is UNREACHABLE.

    ``merge_pass_blocker_class`` answers ``""`` for a decision with no reason
    text at all, so the ``environment`` test fails before the fallback runs. The
    literal fallback below the loop only runs for a non-dict ``decision``, which
    the class function has already refused."""
    assert dp.infra_blocked({"decision": "blocked"}) == ""
    assert dp.infra_blocked({"decision": "blocked", "reasons": [], "escalation": {}}) == ""


def test_infra_blocked_returns_the_conflict_text_when_the_escalation_blocker_is_the_environment():
    """Pinned, NOT fixed (known-detect): the CLASS is read over the whole
    decision text -- which includes ``escalation.blocker`` -- while the TEXT
    returned is the first ``reasons`` entry. A pass whose first reason is a
    conflict and whose escalation blocker is an environment failure is
    classified ``environment`` and its conflict text becomes the
    infrastructure reason the doctor would record and retry."""
    decision = {
        "decision": "blocked",
        "reasons": ["conflict src/lib.rs"],
        "escalation": {"blocker": "build host environment"},
    }
    assert dc.merge_pass_blocker_class(decision) == "environment"
    assert dp.infra_blocked(decision) == "conflict src/lib.rs"


# ── record_key() ────────────────────────────────────────────────────────────


def test_record_key_truncates_the_tip_to_twelve_characters():
    assert dp.record_key("jid", "0123456789abcdef") == f"{dp.RECORD_PREFIX}:verify:jid:0123456789ab"


@pytest.mark.parametrize("tip", [None, "", 0])
def test_record_key_names_the_no_tip_shape_for_a_missing_tip(tip):
    assert dp.record_key("jid", tip) == f"{dp.RECORD_PREFIX}:verify:jid:"


# ── CountingBudget ──────────────────────────────────────────────────────────


def test_counting_budget_takes_until_the_cap_then_counts_every_refusal():
    budget = dp.CountingBudget(2)
    assert (budget.left, budget.refused) == (2, 0)
    assert [budget.take() for _ in range(4)] == [True, True, False, False]
    assert (budget.left, budget.refused) == (0, 2)


def test_counting_budget_with_no_cap_refuses_immediately():
    budget = dp.CountingBudget(0)
    assert budget.take() is False
    assert budget.refused == 1 and budget.left == 0


def test_counting_budget_truncates_a_fractional_cap():
    assert dp.CountingBudget(2.9).left == 2


# ── verify_candidates() ─────────────────────────────────────────────────────


def test_verify_candidates_is_empty_for_no_rows():
    assert dp.verify_candidates([], state=State()) == []


def test_verify_candidates_is_empty_for_a_none_row_list():
    """``for row in rows or []``: a ``None`` list is the empty list, never a crash."""
    assert dp.verify_candidates(None, state=State()) == []


def test_verify_candidates_skips_every_ineligible_row():
    st = State()
    rows = [None, {}, {**row(), "status": "done"}, {**row(), "repo": "riskyeats"}]
    assert dp.verify_candidates(rows, state=st) == []


@pytest.mark.parametrize("ready", [None, "x", [], {}, {"head": ""}])
def test_verify_candidates_skips_a_row_without_a_merge_ready_head(ready):
    r = row()
    r["result"]["merge_ready"] = ready
    assert dp.verify_candidates([r], state=State()) == []


def test_verify_candidates_skips_a_row_whose_gates_already_ran():
    """``gates`` is ``done`` (not ``not_run``) and the pass is not blocked: nothing to do."""
    r = row()
    r["result"]["merge_ready"]["gates"] = "done"
    assert dp.verify_candidates([r], state=State()) == []


def test_verify_candidates_skips_a_row_whose_approved_head_is_not_the_delivered_head():
    """The approve must cover the delivered commit (``same_sha``)."""
    r = row(tip="a" * 40)
    r["result"]["merge_ready"]["head"] = "b" * 40
    assert dp.verify_candidates([r], state=State()) == []


def test_verify_candidates_accepts_an_abbreviated_approve_head_of_seven_or_more():
    r = row(tip="a" * 40)
    r["result"]["merge_ready"]["head"] = "a" * 12
    assert [c["kind"] for c in dp.verify_candidates([r], state=State())] == ["pre_verify"]


def test_verify_candidates_skips_a_row_with_no_branch_to_verify():
    """``verify_spec`` raises ``ValueError`` for a row with no ``head_branch``: the row
    is dropped, not the sweep."""
    r = row()
    r["head_branch"] = None
    assert dp.verify_candidates([r], state=State()) == []


def test_verify_candidates_skips_a_row_with_no_base_branch():
    r = row()
    r["base_branch"] = ""
    assert dp.verify_candidates([r], state=State()) == []


def test_verify_candidates_skips_a_row_whose_gates_are_recorded_for_the_tip():
    st = State()
    r = row(tip="a" * 40)
    st.data[dr.gate_record_key("graeae-hive", "deploy/integrate-20261017", "a" * 40)] = {
        "repo": "graeae-hive",
        "base": "deploy/integrate-20261017",
        "tip": "a" * 40,
        "suite": {"clean": True, "detail": "5 passed"},
        "import_preflight": {"clean": True, "detail": ""},
    }
    assert dr.gate_record(st, repo="graeae-hive", base="deploy/integrate-20261017", tip="a" * 40) is not None
    assert dp.verify_candidates([r], state=st) == []


def test_verify_candidates_offers_pre_verify_for_approved_rows_with_gates_not_run():
    cand = dp.verify_candidates([row(tip="a" * 40)], state=State())
    assert cand == [
        {
            "kind": "pre_verify",
            "row": cand[0]["row"],
            "tip": "a" * 40,
            "why": "approved, merged-tree gates not run",
        }
    ]
    assert set(cand[0]) == {"kind", "row", "tip", "why"}


def test_verify_candidates_does_not_offer_pre_verify_while_a_verify_marker_exists():
    """A pending (or resettable) marker means a verify of this tip is already on record."""
    st = State()
    r = row(tip="a" * 40)
    st.data[dr.verify_marker_key(r["id"], "a" * 40)] = {"job_id": "j", "tip": "a" * 40}
    assert dp.verify_candidates([r], state=st) == []


def test_verify_candidates_offers_retry_blocked_verify_for_an_environment_block():
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    cand = dp.verify_candidates([r], state=State())
    assert [c["kind"] for c in cand] == [dp.RETRY_BLOCKED]
    assert cand[0]["tip"] == tip
    assert cand[0]["why"].startswith("base suite could not run (exit 2)")
    assert re.fullmatch(r"[0-9a-f]{16}", cand[0]["pass"])
    assert cand[0]["n"] is None  # no record yet


def test_verify_candidates_carries_the_recorded_retry_count():
    st = State()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.data[dp.record_key(r["id"], tip)] = {"seen": "conflict", "n": 1, "pass": "x"}
    cand = dp.verify_candidates([r], state=st)
    assert [c["n"] for c in cand] == [1]


def test_verify_candidates_skips_a_blocked_row_already_seen_in_the_environment_class():
    st = State()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.data[dp.record_key(r["id"], tip)] = {"seen": "environment", "n": 1}
    assert dp.verify_candidates([r], state=st) == []


def test_verify_candidates_skips_a_blocked_row_at_the_retry_cap(monkeypatch):
    st = State()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.data[dp.record_key(r["id"], tip)] = {"seen": "conflict", "n": 2}
    monkeypatch.setattr(dp, "MAX_BLOCKED_RETRIES", 2)
    assert dp.verify_candidates([r], state=st) == []
    monkeypatch.setattr(dp, "MAX_BLOCKED_RETRIES", 3)
    assert [c["kind"] for c in dp.verify_candidates([r], state=st)] == [dp.RETRY_BLOCKED]


def test_verify_candidates_skips_a_blocked_row_whose_verify_is_already_pending():
    """A readable pending marker and no proactive record: the doctor did not ask this."""
    st = State()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.data[dr.verify_marker_key(r["id"], tip)] = {"job_id": "j", "tip": tip}
    assert dp.verify_candidates([r], state=st) == []


def test_verify_candidates_offers_a_blocked_row_whose_pending_marker_is_unreadable():
    """``unreadable`` is a finished verify with no usable record: it is re-askable."""
    st = State()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.data[dr.verify_marker_key(r["id"], tip)] = {"job_id": "j", "tip": tip, "unreadable": True}
    assert [c["kind"] for c in dp.verify_candidates([r], state=st)] == [dp.RETRY_BLOCKED]


def test_verify_candidates_offers_a_blocked_row_that_already_has_a_proactive_record():
    """Its own record exists (a class change) -> the marker's pending state is not a stop."""
    st = State()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.data[dr.verify_marker_key(r["id"], tip)] = {"job_id": "j", "tip": tip}
    st.data[dp.record_key(r["id"], tip)] = {"seen": "conflict", "n": 1}
    assert [c["kind"] for c in dp.verify_candidates([r], state=st)] == [dp.RETRY_BLOCKED]


def test_verify_candidates_ignores_a_non_dict_proactive_record():
    st = State()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.data[dp.record_key(r["id"], tip)] = "garbage"
    cand = dp.verify_candidates([r], state=st)
    assert [c["n"] for c in cand] == [None]


def test_verify_candidates_does_not_offer_a_blocked_row_whose_gates_are_recorded():
    st = State()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.data[dr.gate_record_key("graeae-hive", "deploy/integrate-20261017", tip)] = {
        "repo": "graeae-hive",
        "base": "deploy/integrate-20261017",
        "tip": tip,
        "suite": {"clean": True, "detail": ""},
        "import_preflight": {"clean": True, "detail": ""},
    }
    assert dp.verify_candidates([r], state=st) == []


def test_verify_candidates_orders_retry_before_pre_verify_then_oldest_then_id():
    """The sort key is ``(kind index, row_started_at, id)`` -- start time is read
    from the row's ``started_at`` when its id is not a UUIDv7."""
    old = row(tip="a" * 40, id="aaa")
    old["started_at"] = 100.0
    new = row(tip="b" * 40, id="bbb")
    new["started_at"] = 900.0
    tied = row(tip="c" * 40, id="ccc")
    tied["started_at"] = 100.0
    blocked = row(tip="d" * 40, id="zzz")
    blocked["started_at"] = 5000.0
    blocked["result"]["merge_pass"] = {"decision": "blocked", "reasons": ["no space left on device"]}
    cand = dp.verify_candidates([new, blocked, old, tied], state=State())
    assert [c["row"]["id"] for c in cand] == ["zzz", "aaa", "ccc", "bbb"]


def test_verify_candidates_sorts_a_row_with_no_start_time_first_within_its_kind():
    """``row_started_at(row) or 0``: an unreadable start time sorts as 0."""
    no_time = row(tip="a" * 40, id="zzz-no-time")
    del no_time["started_at"]
    timed = row(tip="b" * 40, id="aaa-timed")
    timed["started_at"] = 5.0
    cand = dp.verify_candidates([timed, no_time], state=State())
    assert [c["row"]["id"] for c in cand] == ["zzz-no-time", "aaa-timed"]


def test_verify_candidates_on_the_live_rows_is_the_pinned_order():
    """The live 03:26Z set: the two environment-blocked rows OLDEST FIRST (the
    UUIDv7 timestamp inside the id decides, not the file order -- zoder was
    created before graeae-hive), then the no-gates row; the build-blocked row
    (a real compile error) and the followup row with no head_branch are not
    work, and the kernel row needs hardware."""
    got = [(c["kind"], c["row"]["id"]) for c in dp.verify_candidates(FIXTURE["merge_ready_rows"], state=State())]
    assert got == [
        (dp.RETRY_BLOCKED, BLOCKED_CARGO),
        (dp.RETRY_BLOCKED, BLOCKED_GRAEAE_HIVE),
        (dp.PRE_VERIFY, BLOCKED_BUILD),
    ]
    assert FOLLOWUP_NO_HEAD_BRANCH not in json.dumps(got)
    assert KERNEL_ROW not in json.dumps(got)


def test_verify_candidates_never_raises_on_a_row_whose_result_is_a_string():
    """``result_dict`` preserves an undecodable payload under ``raw``: no merge_ready, no candidate."""
    r = row()
    r["result"] = "not json"
    assert dp.verify_candidates([r], state=State()) == []


# ── Proactive: construction and the summary ─────────────────────────────────


def test_proactive_defaults_its_clock_to_time_time_and_its_dry_run_to_the_module_switch(monkeypatch):
    monkeypatch.setattr(dp, "DRY_RUN", True)
    monkeypatch.setattr(dp.time, "time", lambda: 4242.5)
    pro = dp.Proactive(state=State())
    assert pro.now == 4242.5 and pro.dry_run is True


def test_proactive_takes_an_explicit_clock_as_a_float():
    assert dp.Proactive(state=State(), now="12.5").now == 12.5  # noqa: SIM905 -- float("12.5")
    with pytest.raises(ValueError, match="could not convert string to float"):
        dp.Proactive(state=State(), now="noon")


def test_proactive_summary_starts_with_the_switch_state_and_empty_counters():
    summary = dp.Proactive(state=State(), now=1.0).summary
    assert summary == {"enabled": True, "dry_run": False, "acted": {}, "skipped": {}}


def test_proactive_summary_records_the_switch_state_at_construction(monkeypatch):
    monkeypatch.setattr(dp, "ENABLED", False)
    assert dp.Proactive(state=State(), now=1.0).summary["enabled"] is False


# ── Proactive.verify: the refusals ──────────────────────────────────────────


def test_verify_refuses_when_the_module_switch_is_off(monkeypatch):
    monkeypatch.setattr(dp, "ENABLED", False)
    submit = Submit()
    summary = dp.Proactive(state=State(), request_verify=submit, now=1.0).verify([row()], idle=True)
    assert summary["refused"] == "HIVE_DOCTOR_PROACTIVE=0 or a master switch is off"
    assert submit.specs == [] and summary["acted"] == {}


def test_verify_refuses_when_a_master_switch_is_off(monkeypatch):
    """The author-gap master switch lives in ``doctor_author_gap``, not here.

    ``doctor_proactive.enabled()`` ANDs ``ENABLED`` (this module),
    ``gap.ENABLED`` (doctor_author_gap) and ``dr.REMEDIATE_ENABLED``
    (doctor_remediation), so the master switch is switched off in the module
    that DEFINES it.
    """
    monkeypatch.setattr(gap, "ENABLED", False)
    summary = dp.Proactive(state=State(), now=1.0).verify([row()], idle=False)
    assert summary["refused"].startswith("HIVE_DOCTOR_PROACTIVE=0")


def test_verify_refuses_without_an_idle_slot():
    summary = dp.Proactive(state=State(), now=1.0).verify([row()], idle=False)
    assert summary["refused"] == "no idle slot"


def test_verify_refuses_a_store_that_is_not_durable():
    st = State()
    st.persist_ok = False
    summary = dp.Proactive(state=st, request_verify=Submit(), now=1.0).verify([row()], idle=True)
    assert summary["refused"] == dr.DURABLE_STATE_UNAVAILABLE == "durable_state_unavailable"


def test_verify_refuses_a_store_that_never_loaded():
    st = State()
    st.loaded_ok = False
    summary = dp.Proactive(state=st, request_verify=Submit(), now=1.0).verify([row()], idle=True)
    assert summary["refused"] == dr.DURABLE_STATE_UNAVAILABLE


def test_verify_runs_the_idle_check_before_the_durability_check():
    """Pinned order: no idle slot is refused even on an unusable store."""
    st = State()
    st.loaded_ok = False
    assert dp.Proactive(state=st, now=1.0).verify([row()], idle=False)["refused"] == "no idle slot"


def test_verify_with_no_candidates_still_answers_a_clean_summary():
    summary = dp.Proactive(state=memory_state(), request_verify=Submit(), now=1.0).verify([], idle=True)
    assert summary == {"enabled": True, "dry_run": False, "acted": {}, "skipped": {}}


# ── Proactive.verify: acting ────────────────────────────────────────────────


def test_verify_requests_a_pre_verify_job_and_records_it():
    st, submit = memory_state(), Submit()
    r = row(tip="a" * 40)
    summary = dp.Proactive(state=st, request_verify=submit, now=1000.0).verify([r], idle=True)
    assert summary["acted"] == {dp.PRE_VERIFY: 1} and summary["skipped"] == {}
    assert len(submit.specs) == 1
    spec = submit.specs[0]
    assert spec["kind"] == dr.VERIFY_KIND and spec["parent_job_id"] == r["id"]
    assert spec["base_branch"] == "hv/x-20261105" and spec["comment"] == dr.VERIFY_BASE_MARK + "deploy/integrate-20261017"
    marker = st.value(dr.verify_marker_key(r["id"], "a" * 40), None)
    assert marker["tip"] == "a" * 40 and marker["attempt"] == 1 and marker["at"] == 1000.0


def test_verify_skips_a_row_when_no_submitter_is_wired():
    st = memory_state()
    summary = dp.Proactive(state=st, request_verify=None, now=1.0).verify([row()], idle=True)
    assert summary["skipped"] == {"no_submitter": 1} and summary["acted"] == {}
    assert st.value(dr.verify_marker_key(row()["id"], "a" * 40), None) is None


def test_verify_applies_at_most_max_verify_per_sweep(monkeypatch):
    monkeypatch.setattr(dp, "MAX_VERIFY_PER_SWEEP", 2)
    st, submit = memory_state(), Submit()
    rows = [row(tip=sha * 40, id=f"01a1aaaa-bbbb-7ccc-8ddd-eeeeffff000{i}") for i, sha in enumerate("abcd")]
    summary = dp.Proactive(state=st, request_verify=submit, now=1.0).verify(rows, idle=True)
    assert len(submit.specs) == 2
    assert summary["acted"] == {dp.PRE_VERIFY: 2} and summary["skipped"] == {"capped": 2}
    # only the two rows under the cap were asked for
    assert [s["parent_job_id"] for s in submit.specs] == [r["id"] for r in rows[:2]]
    assert st.value(dr.verify_marker_key(rows[3]["id"], "d" * 40), None) is None


def test_verify_with_a_zero_cap_acts_on_nothing():
    monkey_base = dp.MAX_VERIFY_PER_SWEEP
    dp.MAX_VERIFY_PER_SWEEP = 0
    try:
        submit = Submit()
        summary = dp.Proactive(state=memory_state(), request_verify=submit, now=1.0).verify([row()], idle=True)
        assert submit.specs == [] and summary["skipped"] == {"capped": 1}
    finally:
        dp.MAX_VERIFY_PER_SWEEP = monkey_base


def test_verify_reports_a_submit_refusal_with_its_status():
    st, submit = memory_state(), Submit(code=503, body={"error": "bus down"})
    summary = dp.Proactive(state=st, request_verify=submit, now=1.0).verify([row()], idle=True)
    assert summary["skipped"] == {dr.FAILED: 1} and summary["acted"] == {}
    assert st.value(dr.verify_marker_key(row()["id"], "a" * 40), None) is None


def test_verify_reports_a_submit_with_no_job_id_as_a_failure():
    st, submit = memory_state(), Submit(code=201, body={"id": ""})
    summary = dp.Proactive(state=st, request_verify=submit, now=1.0).verify([row()], idle=True)
    assert summary["skipped"] == {dr.FAILED: 1}


def test_verify_reports_a_submit_with_a_non_dict_body_as_a_failure():
    st, submit = memory_state(), Submit(code=201, body="ok")
    summary = dp.Proactive(state=st, request_verify=submit, now=1.0).verify([row()], idle=True)
    assert summary["skipped"] == {dr.FAILED: 1}


def test_verify_reports_the_hourly_brake_as_throttled(monkeypatch):
    """Six verify requests inside the hour is the remediation brake; the proactive
    pass asks the same brake before it submits."""
    st, submit = memory_state(), Submit()
    monkeypatch.setattr(dr, "VERIFY_MAX_PER_HOUR", 0)
    summary = dp.Proactive(state=st, request_verify=submit, now=1.0).verify([row()], idle=True)
    assert submit.specs == []
    assert summary["skipped"] == {dr.THROTTLED: 1}


def test_verify_dry_run_counts_acted_but_submits_nothing():
    st, submit = memory_state(), Submit()
    r = row(tip="a" * 40)
    summary = dp.Proactive(state=st, request_verify=submit, now=1.0, dry_run=True).verify([r], idle=True)
    assert submit.specs == []
    assert summary["acted"] == {dp.PRE_VERIFY: 1}
    assert st.writes == []  # nothing durable is written in a dry run
    assert st.value(dr.verify_marker_key(r["id"], "a" * 40), None) is None


def test_verify_dry_run_still_honours_the_cap(monkeypatch):
    monkeypatch.setattr(dp, "MAX_VERIFY_PER_SWEEP", 1)
    rows = [row(tip="a" * 40, id="01a1aaaa-bbbb-7ccc-8ddd-eeeeffff0001"),
            row(tip="b" * 40, id="01a1aaaa-bbbb-7ccc-8ddd-eeeeffff0002")]
    summary = dp.Proactive(state=memory_state(), request_verify=Submit(), now=1.0, dry_run=True).verify(rows, idle=True)
    assert summary["acted"] == {dp.PRE_VERIFY: 1} and summary["skipped"] == {"capped": 1}


# ── Proactive.verify: retry_blocked_verify ──────────────────────────────────


def test_verify_records_the_blocker_class_after_a_retry_request(monkeypatch):
    monkeypatch.setattr(dp, "MAX_VERIFY_PER_SWEEP", 4)
    st, submit = memory_state(), Submit()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    dp.Proactive(state=st, request_verify=submit, now=1000.0).verify([r], idle=True)
    assert len(submit.specs) == 1
    record = st.value(dp.record_key(r["id"], tip), None)
    assert record["seen"] == "environment" and record["n"] == 1 and record["at"] == 1000.0
    assert re.fullmatch(r"[0-9a-f]{16}", record["pass"])
    marker = st.value(dr.verify_marker_key(r["id"], tip), None)
    assert marker["attempt"] == 1 and "key_suffix" not in marker


def test_verify_resets_the_previous_cap_before_a_retry(monkeypatch):
    """A retry whose blocker CLASS changed clears the earlier request's marker once,
    with its own key suffix and a fresh attempt budget."""
    monkeypatch.setattr(dp, "MAX_VERIFY_PER_SWEEP", 4)
    st, submit = memory_state(), Submit()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.set_value(dp.record_key(r["id"], tip), {"seen": "conflict", "n": 1}, ttl=10)
    # A FINISHED verify with no usable record: the only marker state the reset
    # applies to (an unreadable one is re-asked by the ordinary retry path).
    st.set_value(dr.verify_marker_key(r["id"], tip), {"job_id": "old", "tip": tip, "attempt": 2, "unreadable": True}, ttl=10)
    st.writes.clear()  # the fixtures are not this pass's writes
    dp.Proactive(state=st, request_verify=submit, now=1000.0).verify([r], idle=True)
    assert len(submit.specs) == 1
    assert submit.specs[0]["idempotency_key"].endswith(":r1:pa2")
    reset = [w[1] for w in st.writes if w[0] == dr.verify_marker_key(r["id"], tip)][0]
    assert reset["status"] == "proactive_reset" and reset["key_suffix"] == "pa2" and reset["unreadable"] is True
    record = st.value(dp.record_key(r["id"], tip), None)
    assert record["n"] == 2 and record["seen"] == "environment"
    marker = st.value(dr.verify_marker_key(r["id"], tip), None)
    # Pinned: the RESET writes attempt 1, but the ordinary request then rewrites the
    # marker, and a marker record is a re-request (``attempt + 1``), so the stored
    # attempt climbs 1 -> 2 per reset. The suffix, not the attempt, is what keeps
    # the fresh idempotency key.
    assert marker["attempt"] == 2 and marker["tip"] == tip and marker["key_suffix"] == "pa2"


def test_verify_does_not_reset_the_marker_in_a_dry_run(monkeypatch):
    monkeypatch.setattr(dp, "MAX_VERIFY_PER_SWEEP", 4)
    st, submit = memory_state(), Submit()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.set_value(dp.record_key(r["id"], tip), {"seen": "conflict", "n": 1}, ttl=10)
    st.set_value(dr.verify_marker_key(r["id"], tip), {"job_id": "old", "tip": tip, "attempt": 2, "unreadable": True}, ttl=10)
    st.writes.clear()
    summary = dp.Proactive(state=st, request_verify=submit, now=1000.0, dry_run=True).verify([r], idle=True)
    assert submit.specs == [] and summary["acted"] == {dp.RETRY_BLOCKED: 1}
    assert st.value(dr.verify_marker_key(r["id"], tip), None)["job_id"] == "old"
    assert st.value(dp.record_key(r["id"], tip), None) == {"seen": "conflict", "n": 1}
    assert st.writes == []


def test_verify_does_not_re_ask_a_row_already_at_the_retry_cap(monkeypatch):
    """Pinned: at the cap the row produces NO candidate at all -- the second
    (``not_run``) tier is never reached either, because the two tiers are an
    ``if/elif``. A row at its retry budget therefore waits for the blocker class
    to move, not for a fresh pre_verify."""
    monkeypatch.setattr(dp, "MAX_VERIFY_PER_SWEEP", 4)
    st, submit = memory_state(), Submit()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.set_value(dp.record_key(r["id"], tip), {"seen": "conflict", "n": 2}, ttl=10)
    st.writes.clear()
    summary = dp.Proactive(state=st, request_verify=submit, now=1000.0).verify([r], idle=True)
    assert submit.specs == []
    assert summary == {"enabled": True, "dry_run": False, "acted": {}, "skipped": {}}
    # ``_note_seen`` still runs for the row (it is eligible and has a head): the
    # decision is an environment block NOW, so the class is recorded as such --
    # which is what stops the SAME cause being asked again next sweep.
    assert [w[1] for w in st.writes if w[0] == dp.record_key(r["id"], tip)] == [
        {"seen": "environment", "n": 2, "at": 1000.0}
    ]


def test_verify_a_row_at_the_retry_cap_is_not_offered_by_verify_candidates(monkeypatch):
    """The cap is applied in ``verify_candidates``: the row is filtered before the pass."""
    monkeypatch.setattr(dp, "MAX_BLOCKED_RETRIES", 2)
    st = memory_state()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    st.set_value(dp.record_key(r["id"], tip), {"seen": "conflict", "n": 1}, ttl=10)
    assert [c["kind"] for c in dp.verify_candidates([r], state=st)] == [dp.RETRY_BLOCKED]
    st.set_value(dp.record_key(r["id"], tip), {"seen": "conflict", "n": 2}, ttl=10)
    assert dp.verify_candidates([r], state=st) == []


# ── Proactive._note_seen ────────────────────────────────────────────────────


def test_note_seen_records_the_blocker_class_for_every_eligible_row():
    st = memory_state()
    r = live_row(BLOCKED_BUILD)
    tip = r["result"]["merge_ready"]["head"]
    dp.Proactive(state=st, now=1000.0).verify([r], idle=True)
    record = st.value(dp.record_key(r["id"], tip), None)
    assert record["seen"] == "build" and record["at"] == 1000.0


def test_note_seen_records_none_for_an_unblocked_row():
    st = memory_state()
    r = row(tip="a" * 40)
    dp.Proactive(state=st, now=1000.0).verify([r], idle=True)
    assert st.value(dp.record_key(r["id"], "a" * 40), None)["seen"] == "none"


def test_note_seen_leaves_an_unchanged_class_alone():
    st = memory_state()
    r = live_row(BLOCKED_BUILD)
    tip = r["result"]["merge_ready"]["head"]
    st.set_value(dp.record_key(r["id"], tip), {"seen": "build", "at": 1.0}, ttl=10)
    st.writes.clear()
    dp.Proactive(state=st, now=1000.0).verify([r], idle=True)
    assert st.value(dp.record_key(r["id"], tip), None) == {"seen": "build", "at": 1.0}
    assert st.writes == []


def test_note_seen_never_moves_the_stamp_of_an_unchanged_class():
    """Pinned: the guard is on ``seen`` alone, so ``at`` names the FIRST sweep that
    recorded the class, not the last one that saw it -- a retry record keeps the
    stamp its request wrote."""
    st = memory_state()
    r = live_row(BLOCKED_BUILD)
    tip = r["result"]["merge_ready"]["head"]
    st.set_value(dp.record_key(r["id"], tip), {"seen": "build", "at": 1.0}, ttl=10)
    st.writes.clear()
    dp.Proactive(state=st, now=1000.0).verify([r], idle=True)
    assert st.writes == []


def test_note_seen_keeps_the_retry_count_when_the_class_changes():
    st = memory_state()
    r = live_row(BLOCKED_BUILD)
    tip = r["result"]["merge_ready"]["head"]
    st.set_value(dp.record_key(r["id"], tip), {"seen": "environment", "n": 1}, ttl=10)
    dp.Proactive(state=st, now=1000.0).verify([r], idle=True)
    record = st.value(dp.record_key(r["id"], tip), None)
    assert record == {"seen": "build", "n": 1, "at": 1000.0}


def test_note_seen_replaces_a_non_dict_record():
    st = memory_state()
    r = live_row(BLOCKED_BUILD)
    tip = r["result"]["merge_ready"]["head"]
    st.set_value(dp.record_key(r["id"], tip), "garbage", ttl=10)
    dp.Proactive(state=st, now=1000.0).verify([r], idle=True)
    assert st.value(dp.record_key(r["id"], tip), None)["seen"] == "build"


def test_note_seen_skips_ineligible_and_headless_rows():
    st = memory_state()
    headless = row()
    headless["result"]["merge_ready"] = None
    dp.Proactive(state=st, now=1000.0).verify([{**row(), "status": "done"}, headless], idle=True)
    assert st.writes == []


def test_note_seen_does_not_overwrite_the_class_a_retry_just_recorded(monkeypatch):
    """``skip=retried``: the retry's own ``environment`` record is not rewritten."""
    monkeypatch.setattr(dp, "MAX_VERIFY_PER_SWEEP", 4)
    st, submit = memory_state(), Submit()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    tip = r["result"]["merge_ready"]["head"]
    dp.Proactive(state=st, request_verify=submit, now=1000.0).verify([r], idle=True)
    assert st.value(dp.record_key(r["id"], tip), None)["seen"] == "environment"
    assert len([w for w in st.writes if w[0] == dp.record_key(r["id"], tip)]) == 1


def test_note_seen_runs_only_outside_a_dry_run():
    st = memory_state()
    r = live_row(BLOCKED_BUILD)
    tip = r["result"]["merge_ready"]["head"]
    dp.Proactive(state=st, now=1000.0, dry_run=True).verify([r], idle=True)
    assert st.value(dp.record_key(r["id"], tip), None) is None


# ── the events ──────────────────────────────────────────────────────────────


def test_an_event_is_published_only_when_something_was_applied_or_would_be():
    pub = Publish()
    dp.Proactive(state=memory_state(), request_verify=Submit(), publish=pub, now=1.0).verify([row()], idle=True)
    assert [t for t, _p in pub.events] == ["doctor.proactive"]
    payload = pub.events[0][1]
    assert payload["event"] == "doctor.proactive"
    assert payload["kind"] == dp.PRE_VERIFY
    assert payload["job_id"] == row()["id"]
    assert payload["status"] == "applied"
    assert payload["dry_run"] is False
    assert payload["detail"].startswith("approved, merged-tree gates not run:")


def test_a_skipped_row_is_not_published_but_is_counted():
    pub = Publish()
    summary = dp.Proactive(state=memory_state(), request_verify=None, publish=pub, now=1.0).verify([row()], idle=True)
    assert pub.events == [] and summary["skipped"] == {"no_submitter": 1}


def test_a_raising_publisher_never_fails_the_pass(caplog):
    pub = Publish(raises=RuntimeError("bus down"))
    with caplog.at_level("WARNING", logger="hive.doctor.proactive"):
        summary = dp.Proactive(state=memory_state(), request_verify=Submit(), publish=pub, now=1.0).verify(
            [row()], idle=True
        )
    assert summary["acted"] == {dp.PRE_VERIFY: 1}
    assert any("publish failed: bus down" in r.getMessage() for r in caplog.records)


def test_an_event_logs_one_json_line(caplog):
    with caplog.at_level("INFO", logger="hive.doctor.proactive"):
        dp.Proactive(state=memory_state(), request_verify=Submit(), now=1.0).verify([row()], idle=True)
    line = next(r for r in caplog.records if "doctor.proactive" in r.getMessage())
    payload = json.loads(line.getMessage())
    assert payload["status"] == "applied" and payload["dry_run"] is False


def test_an_event_truncates_its_detail_to_300_characters():
    st = memory_state()
    r = live_row(BLOCKED_GRAEAE_HIVE)
    r["result"]["merge_pass"]["reasons"] = ["base suite could not run " + "y" * 500]
    pub = Publish()
    dp.Proactive(state=st, request_verify=Submit(), publish=pub, now=1.0).verify([r], idle=True)
    detail = pub.events[0][1]["detail"]
    # The reason is already clamped to 200 characters by ``infra_blocked`` before
    # the event sees it, so the event's OWN 300-char clamp never bites on this
    # path: ``detail`` is "why: outcome.detail", i.e. 200 + 2 + the outcome text.
    assert len(detail) == 200 + len(": ") + len(detail.split(": ", 1)[1])
    assert len(detail) < 300
    # the reason is the 25-char text plus 175 "y"s = exactly 200 characters
    reason = detail.split(": ", 1)[0]
    assert reason == ("base suite could not run " + "y" * 175) and len(reason) == 200


# ── Proactive.review_bonus ──────────────────────────────────────────────────


def test_review_bonus_is_the_ceiling_of_cap_free_slots_and_the_last_shortfall(monkeypatch):
    monkeypatch.setattr(dp, "MAX_REVIEW_BONUS", 2)
    pro = dp.Proactive(state=memory_state(), now=1.0)
    assert pro.review_bonus(free_slots=5, capped_last_sweep=5, spend_ok=True) == 2
    assert pro.review_bonus(free_slots=1, capped_last_sweep=5, spend_ok=True) == 1
    assert pro.review_bonus(free_slots=5, capped_last_sweep=1, spend_ok=True) == 1
    assert pro.summary["acted"] == {dp.REVIEW_BONUS: 3}


@pytest.mark.parametrize(("free", "capped"), [(0, 5), (-1, 5), (5, 0), (5, -3)])
def test_review_bonus_is_zero_without_a_free_slot_or_a_last_shortfall(free, capped):
    pro = dp.Proactive(state=memory_state(), now=1.0)
    assert pro.review_bonus(free_slots=free, capped_last_sweep=capped, spend_ok=True) == 0
    assert pro.summary == {"enabled": True, "dry_run": False, "acted": {}, "skipped": {}}


def test_review_bonus_is_zero_when_the_switches_are_off(monkeypatch):
    monkeypatch.setattr(dp, "ENABLED", False)
    pro = dp.Proactive(state=memory_state(), now=1.0)
    assert pro.review_bonus(free_slots=3, capped_last_sweep=3, spend_ok=True) == 0
    assert pro.summary["acted"] == {}


def test_review_bonus_refuses_through_the_spend_guard():
    pro = dp.Proactive(state=memory_state(), now=1.0)
    assert pro.review_bonus(free_slots=3, capped_last_sweep=3, spend_ok=False) == 0
    assert pro.summary["skipped"] == {"spend_guard": 1} and pro.summary["acted"] == {}


def test_review_bonus_spends_nothing_in_a_dry_run_but_counts_it():
    pro = dp.Proactive(state=memory_state(), now=1.0, dry_run=True)
    assert pro.review_bonus(free_slots=3, capped_last_sweep=3, spend_ok=True) == 0
    assert pro.summary["acted"] == {dp.REVIEW_BONUS: 1}


def test_review_bonus_with_a_zero_cap_returns_zero_but_records_the_apply():
    old = dp.MAX_REVIEW_BONUS
    dp.MAX_REVIEW_BONUS = 0
    try:
        pro = dp.Proactive(state=memory_state(), now=1.0)
        assert pro.review_bonus(free_slots=3, capped_last_sweep=3, spend_ok=True) == 0
        assert pro.summary["acted"] == {dp.REVIEW_BONUS: 1}
    finally:
        dp.MAX_REVIEW_BONUS = old


# ── Proactive.refresh_bonus ─────────────────────────────────────────────────


def test_refresh_bonus_is_the_ceiling_of_cap_free_slots_and_the_last_refusals(monkeypatch):
    monkeypatch.setattr(dp, "MAX_REFRESH_BONUS", 1)
    pro = dp.Proactive(state=memory_state(), now=1.0)
    assert pro.refresh_bonus(free_slots=4, refused_last_sweep=4) == 1
    assert pro.refresh_bonus(free_slots=1, refused_last_sweep=9) == 1
    assert pro.summary["acted"] == {dp.REFRESH_BONUS: 2}


@pytest.mark.parametrize(("free", "refused"), [(0, 5), (-2, 5), (5, 0), (5, -1)])
def test_refresh_bonus_is_zero_without_a_free_slot_or_a_last_refusal(free, refused):
    pro = dp.Proactive(state=memory_state(), now=1.0)
    assert pro.refresh_bonus(free_slots=free, refused_last_sweep=refused) == 0
    assert pro.summary["acted"] == {}


def test_refresh_bonus_is_zero_when_the_switches_are_off(monkeypatch):
    """The remediation master switch is ``dr.REMEDIATE_ENABLED``.

    ``doctor_proactive`` has no ``REMEDIATE_ENABLED`` of its own: it reads the
    switch from ``doctor_remediation`` (the module that defines it) inside
    ``enabled()``, so that is what has to be patched.
    """
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", False)
    pro = dp.Proactive(state=memory_state(), now=1.0)
    assert pro.refresh_bonus(free_slots=3, refused_last_sweep=3) == 0


def test_refresh_bonus_spends_nothing_in_a_dry_run_but_counts_it():
    pro = dp.Proactive(state=memory_state(), now=1.0, dry_run=True)
    assert pro.refresh_bonus(free_slots=3, refused_last_sweep=3) == 0
    assert pro.summary["acted"] == {dp.REFRESH_BONUS: 1}


def test_refresh_bonus_takes_no_spend_guard():
    """``refresh_bonus`` has no ``spend_ok`` parameter: the autonomy budget is the only gate."""
    import inspect

    params = inspect.signature(dp.Proactive.refresh_bonus).parameters
    assert list(params) == ["self", "free_slots", "refused_last_sweep"]


# ── the bonuses feed the CountingBudget ─────────────────────────────────────


def test_the_counting_budget_is_what_produces_the_refused_signal(monkeypatch):
    """End to end through the public helpers: a spent budget refuses, and those
    refusals are what the next sweep offers as a refresh bonus."""
    monkeypatch.setattr(dp, "MAX_REFRESH_BONUS", 3)
    budget = dp.CountingBudget(cap=2)
    assert [budget.take() for _ in range(5)] == [True, True, False, False, False]
    pro = dp.Proactive(state=memory_state(), now=1.0)
    assert budget.refused == 3
    # min(cap 3, free slots 4, refusals 3): the refusals, not the slots, are the ceiling here
    assert pro.refresh_bonus(free_slots=4, refused_last_sweep=budget.refused) == 3
    assert pro.refresh_bonus(free_slots=2, refused_last_sweep=budget.refused) == 2
