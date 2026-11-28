"""Characterisation tests for ``hive/workers/doctor_idle.py`` (2026-11-05).

The module is the CHURN guard and the WHY behind an idle doctor.  It is pure,
stdlib-only, and ``doctor.py`` owns the process-wide instances
(``EVAL_SKIP`` / ``UTILIZATION``) — which is also a hazard: the module reads
its four env knobs (``HIVE_DOCTOR_EVAL_SKIP``,
``HIVE_DOCTOR_EVAL_SKIP_TTL_SEC``, ``HIVE_DOCTOR_EVAL_SKIP_TIMER_FLOOR_SEC``,
``HIVE_DOCTOR_UTIL_WINDOW_SEC``) into module constants at IMPORT time, so the
defaults are pinned against the values the module actually holds, never
against the env at test time.

This file pins the CURRENT behaviour of the public surface:

* :func:`row_fingerprint` — the digest every skip decision keys on: every
  field but the volatile timestamps, the merge-pass DECISION in / its
  timestamp out, the ``doctor_next.since`` out, the ``extra`` revision in,
  stable across equal dicts, 24 hex chars.
* :func:`live_timer` — the earliest ``next_attempt_at`` the row carries, and
  exactly which holders and value shapes count.
* :func:`repo_epochs` — the per-repo (id, status, head) digest: which field
  names name the repo, which result keys name the head, sibling-row moves,
  and the 16-hex shape.
* :class:`EvalSkip` — lookup/remember/forget/take_counts across enabled,
  disabled, missing id, TTL expiry, fingerprint change, live timers
  (future, already due, at the floor, and the bool/zero/None shapes),
  non-cacheable outcomes, the 20000-entry prune, and per-half counting.
* :func:`idle_reasons` — the category rules for review and fix halves,
  priority ordering, and ``nothing_eligible`` padding.
* :class:`Utilization` — window sliding, snapshot shape, eval aggregation,
  idle tallies, and the exact ``line()`` string.

Every test is deterministic and offline: fake clocks (an import of this
module takes no network) and plain dicts; no tmp dirs are needed because the
module touches no filesystem.  It does not import ``hive.workers.doctor``
(that import is the slow part of the suite) — the process-wide wiring of
``EVAL_SKIP`` / ``UTILIZATION`` into the sweeps is covered by
``test_doctor_idle_capacity_20261103.py``.

A BOOL is never a timer:

* :func:`live_timer` excludes ``True``/``False`` exactly like ``None``, ``0``,
  a negative and a string: a timer is a positive number of epoch seconds, and
  the sweep machinery writes ``None`` for "no timer". The older KNOWN-DETECT
  note here claimed a ``True`` timer was carried as ``1.0``; the code excludes
  bools entirely (which is the sane reading), so the characterisation now pins
  that rather than an ``xfail``.
"""

from __future__ import annotations

import copy
import json

import pytest

from hive.workers import doctor_idle as di

T0 = 1_793_676_400.0  # an arbitrary fixed "now" (2026-11-03T03:26:40Z, the idle-measurement sweep)


class Clock:
    def __init__(self, t: float = T0):
        self.t = float(t)

    def __call__(self) -> float:
        return self.t


class Out:
    """A remediation outcome: ``status`` (and friends) is all EvalSkip reads."""

    def __init__(self, status="no_change", cause="", detail="", reason="", attempts=0):
        self.status = status
        self.cause = cause
        self.detail = detail
        self.reason = reason
        self.attempts = attempts

    def as_log(self):
        return json.dumps({"status": self.status})


def row(**over):
    base = {
        "id": "row-1",
        "status": "failed",
        "repo": "graeae-hive",
        "result": {
            "head_sha": "f" * 40,
            "merge_pass": {"at": T0, "decision": "ready", "sha": "e" * 40, "target": "deploy/x"},
            "doctor_next": {"reason": "strong_review_truncated", "owner": "doctor", "since": T0 - 60},
            "review_state": {
                "strong_review": {"state": "truncated", "next_attempt_at": None},
            },
        },
        "last_update_at": T0,
        "claim_lease_expires_at": T0 + 120,
    }
    base.update(over)
    return base


def skip_at(t: float = T0, **kw):
    kw.setdefault("clock", Clock(t))
    kw.setdefault("ttl", 300.0)
    kw.setdefault("enabled", True)
    kw.setdefault("timer_floor", 30.0)
    return di.EvalSkip(**kw), kw["clock"]


# ── module defaults (env knobs read at import) ──────────────────────────────


def test_module_defaults_match_the_documented_operating_point():
    # doctor.py builds the process-wide instances with these defaults; the
    # characterisation pins them so an env file that drifts at import time is
    # noticed here, not in the 3 a.m. stats line.
    assert di.SKIP_ENABLED is True
    assert di.SKIP_TTL_SEC == 300.0
    assert di.SKIP_TIMER_FLOOR_SEC == 30.0
    assert di.UTIL_WINDOW_SEC == 900.0
    assert frozenset({"no_change"}) == di.EvalSkip.CACHEABLE
    assert di.COOLDOWN == "cooldown"
    assert di.WAIT_MERGE_PASS == "waiting_on_merge_pass"
    assert di.WAIT_AUTHOR == "waiting_on_author"
    assert di.WAIT_OPERATOR == "waiting_on_operator"
    assert di.NO_FIXER == "no_fixer"
    assert di.NOTHING == "nothing_eligible"


# ── row_fingerprint ─────────────────────────────────────────────────────────


def test_fingerprint_is_24_hex_and_stable_for_equal_dicts():
    fp = di.row_fingerprint(row())
    assert len(fp) == 24
    int(fp, 16)  # hex
    assert fp == di.row_fingerprint(copy.deepcopy(row()))


@pytest.mark.parametrize(
    "mutate",
    [
        lambda r: r.__setitem__("status", "done"),  # a status move
        lambda r: r.__setitem__("repo", "fleet-ops"),
        lambda r: r["result"].__setitem__("head_sha", "a" * 40),  # a new head
        lambda r: r["result"].__setitem__("retry_count", 4),  # a new field an eval reads
        lambda r: r["result"]["review_state"]["strong_review"].__setitem__("state", "reviewed"),
        lambda r: r["result"]["merge_pass"].__setitem__("decision", "blocked"),  # the DECISION
        lambda r: r["result"]["merge_pass"].__setitem__("reasons", ["conflict a.py"]),
        lambda r: r["result"]["merge_pass"].__setitem__("sha", "1" * 40),
        lambda r: r["result"]["merge_pass"].__setitem__("target", "deploy/y"),
        lambda r: r["result"]["doctor_next"].__setitem__("reason", "stale_base"),
        lambda r: r["result"]["doctor_next"].__setitem__("owner", "author"),
        lambda r: r["result"]["review_state"]["strong_review"].__setitem__("next_attempt_at", T0 + 300),
    ],
)
def test_fingerprint_changes_when_the_row_changes(mutate):
    a = row()
    b = row()
    mutate(b)
    assert di.row_fingerprint(a) != di.row_fingerprint(b)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda r: r.__setitem__("last_update_at", T0 + 7),  # the doctor's PATCH stamp
        lambda r: r.__setitem__("claim_lease_expires_at", T0 + 999),  # a lease renewal
        lambda r: r["result"]["merge_pass"].__setitem__("at", T0 + 123),  # the pass's timestamp
        lambda r: r["result"]["doctor_next"].__setitem__("since", T0 + 5),  # the next stamp
    ],
)
def test_fingerprint_ignores_only_the_volatile_timestamps(mutate):
    a = row()
    b = row()
    mutate(b)
    assert di.row_fingerprint(a) == di.row_fingerprint(b)


def test_fingerprint_ignores_the_result_key_it_rebuilds_from_the_result_dict():
    # ``result`` is in _VOLATILE_ROW: only the REBUILT (volatility-stripped)
    # result participates.  Mutating the stored value's "volatile" parts in
    # place leaves the digest alone.
    a, b = row(), copy.deepcopy(row())
    b["result"]["merge_pass"]["at"] = T0 + 555
    b["result"]["doctor_next"]["since"] = T0 + 555
    assert di.row_fingerprint(a) == di.row_fingerprint(b)


def test_fingerprint_includes_the_extra_revision_and_key_order_is_irrelevant():
    r1 = row()
    assert di.row_fingerprint(r1, extra="rev-1") != di.row_fingerprint(r1, extra="rev-2")
    assert di.row_fingerprint(r1, extra="") == di.row_fingerprint(r1)  # the default
    r3 = {k: r1[k] for k in sorted(r1)}
    r3["result"] = {k: r1["result"][k] for k in sorted(r1["result"])}
    assert di.row_fingerprint(r1) == di.row_fingerprint(r3)  # sort_keys=True


def test_fingerprint_is_total_over_non_json_values():
    # default=str keeps row_fingerprint from raising on values json cannot
    # serialise (the digest is total over any row the bus may hand back).
    class Weird:
        def __str__(self):
            return "weird-1"

    r = row(result={"head_sha": "f" * 40, "weird": Weird()})
    fp = di.row_fingerprint(r)
    assert len(fp) == 24
    r2 = row(result={"head_sha": "f" * 40, "weird": Weird()})
    assert di.row_fingerprint(r2) == fp  # and stable across equivalent rows


def test_result_string_result_is_parsed_or_kept_raw():
    good = json.dumps({"head_sha": "f" * 40})
    assert di._result({"result": good}) == {"head_sha": "f" * 40}
    assert di._result({"result": "{not json"}) == {"_raw": "{not json"}
    assert di._result({"result": None}) == {}
    assert di._result({}) == {}
    assert di._result({"result": [1, 2]}) == {}  # a non-dict result counts as empty


# ── live_timer ──────────────────────────────────────────────────────────────


def test_live_timer_is_the_earliest_next_attempt_across_its_holders():
    r = row()
    r["result"]["doctor_next"] = {"reason": "x", "next_attempt_at": T0 + 100}
    r["result"]["review_state"]["strong_review"] = {"next_attempt_at": T0 + 40}
    assert di.live_timer(r) == T0 + 40
    r["result"]["review_state"] = {"strong_review": {"next_attempt_at": T0 + 10}}
    assert di.live_timer(r) == T0 + 10


def test_live_timer_is_none_without_a_positive_numeric_timer():
    assert di.live_timer(row()) is None  # next_attempt_at: None
    for value in (0, -5, "1793676700", None, {}):
        r = row()
        r["result"]["review_state"]["strong_review"]["next_attempt_at"] = value
        assert di.live_timer(r) is None, value
    # a holder that is not a dict is skipped
    r = row(result={"review_state": "not-a-dict", "doctor_next": "not-a-dict"})
    assert di.live_timer(r) is None
    # review_state may be missing while a top-level review_state holder exists
    r = row(result={"strong_review": {"next_attempt_at": T0 + 5}})
    assert di.live_timer(r) is None  # only the DOCUMENTED holders are read


def test_a_bool_is_never_a_timer():
    """``True``/``False``/``None``/``0``/a string all mean "no timer".

    The sweep machinery writes ``None`` for "no timer"; a bool reaching this
    reader is either a legacy write or a mistake, and reading it as a timer
    would make ``True`` (``> 0`` numerically) look long since due. Excluded
    uniformly, so the row's cache decision does not depend on which of the five
    non-timer shapes it carries.
    """
    for value in (False, True, None, 0, -1, "10"):
        r = row()
        r["result"]["review_state"]["strong_review"]["next_attempt_at"] = value
        assert di.live_timer(r) is None, value
    # ...and a real number still is one
    r = row()
    r["result"]["review_state"]["strong_review"]["next_attempt_at"] = 1.5
    assert di.live_timer(r) == 1.5


# ── repo_epochs ─────────────────────────────────────────────────────────────


def _epoch_row(repo, jid, status, head=""):
    return {"id": jid, "repo": repo, "status": status, "result": {"head_sha": head}}


def test_repo_epochs_is_a_16_hex_digest_per_repo():
    epochs = di.repo_epochs([_epoch_row("a", "1", "failed"), _epoch_row("b", "2", "done")])
    assert set(epochs) == {"a", "b"}
    for v in epochs.values():
        assert len(v) == 16
        int(v, 16)
    assert epochs["a"] != epochs["b"]


def test_repo_epochs_moves_when_any_sibling_row_of_the_repo_moves():
    rows = [_epoch_row("a", "1", "failed", "f" * 40), _epoch_row("a", "2", "failed", "e" * 40)]
    before = di.repo_epochs(rows)
    rows[1]["status"] = "done"  # a sibling merged
    assert di.repo_epochs(rows)["a"] != before["a"]
    before = di.repo_epochs(rows)
    rows[0]["result"]["head_sha"] = "1" * 40  # a sibling re-delivered
    assert di.repo_epochs(rows)["a"] != before["a"]


def test_repo_epochs_falls_back_to_project_and_keeps_head_shape():
    e1 = di.repo_epochs([{"id": "1", "project": "p", "status": "failed", "result": {}}])
    e2 = di.repo_epochs([{"id": "1", "repo": "p", "status": "failed", "result": {}}])
    assert e1["p"] == e2["p"]  # repo or project
    assert di.repo_epochs([{"id": "1", "repo": "p", "status": "f", "result": {"remote_sha": "r" * 40}}])
    # the head digest does NOT pin which key it came from: head_sha and
    # remote_sha are just two spellings of "the delivered head"
    assert di.repo_epochs([{"id": "1", "repo": "p", "status": "f", "result": {"head_sha": "h" * 40}}]) == (
        di.repo_epochs([{"id": "1", "repo": "p", "status": "f", "result": {"remote_sha": "h" * 40}}])
    )


def test_repo_epochs_skips_non_dicts_and_groups_rows_without_a_repo_under_the_empty_string():
    assert di.repo_epochs([None, 5, "x", 3.5]) == {}
    assert di.repo_epochs([]) == {}
    assert list(di.repo_epochs([{"id": "1", "status": "failed", "result": {}}])) == [""]
    assert di.repo_epochs([{"id": 7, "repo": None, "status": 2, "result": 3}])[""]


# ── EvalSkip ────────────────────────────────────────────────────────────────


def test_lookup_returns_none_until_remembered_and_counts_evaluated():
    skip, _clock = skip_at()
    assert skip.lookup("remediate", row()) is None
    assert skip.take_counts() == {"remediate": {"evaluated": 1, "skipped": 0}}


def test_remember_and_lookup_roundtrip_is_keyed_on_the_fingerprint():
    skip, _clock = skip_at()
    r = row()
    assert skip.remember("remediate", r, Out()) is True
    assert skip.lookup("remediate", copy.deepcopy(r)).status == "no_change"
    moved = copy.deepcopy(r)
    moved["status"] = "done"
    assert skip.lookup("remediate", moved) is None  # the fingerprint moved
    # a MISS deletes the entry (it might be stale); the same unchanged row is
    # only remembered again after its next evaluation (the CHURN contract)
    assert skip.lookup("remediate", copy.deepcopy(r)) is None
    skip.remember("remediate", r, Out())
    assert skip.lookup("remediate", copy.deepcopy(r)).status == "no_change"


def test_lookup_is_scoped_to_the_half():
    skip, _clock = skip_at()
    skip.remember("remediate", row(), Out())
    assert skip.lookup("closure", row()) is None


def test_extra_revision_participates_in_the_fingerprint():
    skip, _clock = skip_at()
    r = row()
    skip.remember("remediate", r, Out(), extra="rev-1")
    assert skip.lookup("remediate", r, extra="rev-1") is not None
    assert skip.lookup("remediate", r, extra="rev-2") is None
    assert skip.lookup("remediate", r) is None


def test_ttl_expiry_forces_a_re_evaluation():
    skip, clock = skip_at()
    r = row()
    skip.remember("remediate", r, Out())
    clock.t += 299.9
    assert skip.lookup("remediate", r) is not None  # still inside the TTL
    clock.t += 0.2  # 300.1 s: expired
    assert skip.lookup("remediate", r) is None


def test_enabled_false_never_caches():
    skip = di.EvalSkip(enabled=False, clock=Clock())
    r = row()
    assert skip.remember("remediate", r, Out()) is False
    assert skip.lookup("remediate", r) is None
    assert skip.take_counts()["remediate"] == {"evaluated": 1, "skipped": 0}


def test_a_row_without_an_id_is_never_cached():
    skip, _clock = skip_at()
    r = row(id=None)
    assert skip.remember("remediate", r, Out()) is False
    assert skip.lookup("remediate", r) is None
    skip2, _c2 = skip_at()
    skip2.remember("remediate", row(id="x"), Out())
    assert skip2.lookup("remediate", row(id=None)) is None  # "" never matches "x"


@pytest.mark.parametrize(
    "outcome,status_word,remembered",
    [
        (Out("applied"), "applied", False),
        (Out("skipped"), "skipped", False),
        (Out("escalated"), "escalated", False),
        (Out("deferred"), "deferred", False),
        (Out("failed"), "failed", False),
        (Out("would_apply"), "would_apply", False),
        (Out(None), None, False),
        ({"status": "no_change"}, "no_change", True),  # a dict outcome with a cacheable status
        ({"status": "applied"}, "applied", False),
        (object(), None, False),  # an outcome without a status at all
    ],
)
def test_only_no_change_is_ever_remembered(outcome, status_word, remembered):
    skip, _clock = skip_at()
    r = row()
    assert skip.remember("remediate", r, outcome) is remembered
    if not remembered:
        assert skip.lookup("remediate", r) is None
    if not remembered:
        # a non-cacheable outcome also evicts a previous no_change for the row
        skip.remember("remediate", r, Out())
        assert skip.lookup("remediate", r) is not None
        assert skip.remember("remediate", r, outcome) is False
        assert skip.lookup("remediate", r) is None
    elif isinstance(outcome, dict):
        # a dict outcome is stored as-is, not wrapped
        assert skip.lookup("remediate", r) == {"status": "no_change"}
        assert skip.remember("remediate", r, Out()) is True  # an Out overwrites the dict
        assert skip.lookup("remediate", r) is not None


def test_a_live_future_timer_shortens_the_entry_to_max_timer_floor():
    skip, clock = skip_at()
    r = row()
    r["result"]["review_state"]["strong_review"]["next_attempt_at"] = T0 + 60
    skip.remember("remediate", r, Out())
    clock.t = T0 + 59
    assert skip.lookup("remediate", r) is not None
    clock.t = T0 + 60  # the timer came due: not skipped for less than the floor
    assert skip.lookup("remediate", r) is None


def test_a_live_timer_earlier_than_the_floor_is_clamped_to_the_floor():
    skip, clock = skip_at()
    r = row()
    r["result"]["review_state"]["strong_review"]["next_attempt_at"] = T0 + 5  # < 30 s floor
    skip.remember("remediate", r, Out())
    clock.t = T0 + 29
    assert skip.lookup("remediate", r) is not None  # held to now+floor=30 s
    clock.t = T0 + 30.1
    assert skip.lookup("remediate", r) is None


def test_an_already_due_timer_is_never_remembered():
    skip, clock = skip_at()
    for due in (T0 - 1, T0):  # in the past, and exactly now (not > now)
        r = row()
        r["result"]["review_state"]["strong_review"]["next_attempt_at"] = due
        assert skip.remember("remediate", r, Out()) is False
        assert skip.lookup("remediate", r) is None
        clock.t = T0  # keep "now" fixed


def test_forget_drops_the_row_from_every_half():
    skip, _clock = skip_at()
    r = row(id="x")
    skip.remember("remediate", r, Out())
    skip.remember("closure", r, Out())
    skip.forget("x")
    assert skip.lookup("remediate", r) is None
    assert skip.lookup("closure", r) is None
    skip.forget("nobody")  # idempotent


def test_counts_are_per_half_and_take_counts_resets():
    skip, _clock = skip_at()
    r = row()
    skip.lookup("a", r)  # miss -> evaluated
    skip.remember("b", r, Out())
    skip.lookup("b", r)  # hit -> skipped (remember() is not counted)
    skip.lookup("b", copy.deepcopy(r))  # hit again (same fingerprint) -> skipped
    assert skip.take_counts() == {"a": {"evaluated": 1, "skipped": 0}, "b": {"evaluated": 0, "skipped": 2}}
    assert skip.take_counts() == {}
    skip.lookup("a", r)
    assert skip.take_counts() == {"a": {"evaluated": 1, "skipped": 0}}


def test_the_entry_table_prunes_to_20000_keeping_only_unexpired_entries():
    clock = Clock(T0)
    skip = di.EvalSkip(clock=clock, ttl=300.0, enabled=True, timer_floor=30.0)
    # 19,999 filler entries + the two sentinels below make 20,001 (over the
    # cap) AFTER the remember() below, which triggers the prune.  The fillers
    # expire 10 s in the FUTURE: unexpired, but not the unexpired sentinel.
    for i in range(19999):
        skip._entries[("h", f"r{i}")] = ("fp", T0 + 10, Out())
    skip._entries[("h", "new")] = ("fp", T0 + 400, Out())  # over the cap, but unexpired
    skip._entries[("h", "old")] = ("fp", T0 - 1, Out())  # over the cap and expired
    # a remember() that pushes the size over the cap prunes to unexpired entries
    clock.t = T0
    skip.remember("h", row(id="new2"), Out())
    assert ("h", "r0") in skip._entries  # unexpired filler survived
    assert ("h", "r19998") in skip._entries
    assert ("h", "new") in skip._entries  # unexpired sentinel survived
    assert ("h", "old") not in skip._entries  # the expired sentinel was pruned
    assert ("h", "new2") in skip._entries  # the entry just written
    assert len(skip._entries) == 20001  # prune-to-unexpired, not a hard cap of 20000
    # ...and once the fillers themselves expire, the next prune drops them
    clock.t = T0 + 100
    skip.remember("h", row(id="new3"), Out())
    assert len(skip._entries) == 3  # new, new2, new3


# ── idle_reasons ────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "nxt,fix,expected",
    [
        ({"reason": "strong_review_backoff", "owner": "doctor"}, False, "cooldown"),
        ({"reason": "strong_review_cooldown", "owner": "doctor"}, False, "cooldown"),
        ({"reason": "strong_review_truncated", "owner": "doctor"}, False, "cooldown"),
        ({"reason": "strong_review_failed", "owner": "doctor"}, False, "cooldown"),
        ({"reason": "strong_review_waiting", "owner": "doctor"}, False, "cooldown"),
        ({"reason": "all_reviewers_unavailable", "owner": "doctor"}, False, "cooldown"),
        ({"reason": "would_direct_review", "owner": "doctor"}, False, "cooldown"),
        ({"reason": "grind_grace", "owner": "doctor"}, True, "cooldown"),
        ({"reason": "dispatch_capped", "owner": "doctor"}, True, "cooldown"),
        # the review-set reasons are NOT fix cooldowns (and vice versa)
        ({"reason": "grind_grace", "owner": "doctor"}, False, None),
        ({"reason": "dispatch_capped", "owner": "doctor"}, False, None),
        ({"reason": "strong_review_backoff", "owner": "doctor"}, True, None),
        ({"reason": "no_fixer_available", "owner": "doctor"}, True, "no_fixer"),
        ({"reason": "no_fixer_available", "owner": "doctor"}, False, None),
        ({"reason": "strong_review_backoff", "owner": "merge_pass"}, False, "cooldown"),  # reason wins over owner
        ({"reason": "no_fixer_available", "owner": "author"}, True, "no_fixer"),  # no_fixer wins over owner
        ({"reason": "merge_ready", "owner": "merge_pass"}, False, "waiting_on_merge_pass"),
        ({"reason": "merge_ready", "owner": "author"}, False, "waiting_on_author"),
        ({"reason": "stale_base", "owner": "operator"}, False, "waiting_on_operator"),
        ({"reason": "stale_base", "owner": "orchestrator"}, False, "waiting_on_operator"),
        ({"reason": "stale_base", "owner": "doctor"}, False, None),  # an unrecognised owner
        ({"reason": "", "owner": ""}, False, None),
        (None, False, None),
        ("a plain string", False, None),
        ({}, False, None),
    ],
)
def test_category_rules(nxt, fix, expected):
    assert di._category(nxt, fix=fix) == expected


def test_idle_reasons_are_in_priority_order_and_padded_with_nothing_eligible():
    nexts = [
        {"reason": "no_fixer_available", "owner": "doctor"},  # fix half only
        {"reason": "strong_review_truncated", "owner": "doctor"},
        {"reason": "merge_ready", "owner": "merge_pass"},
        {"reason": "stale_base", "owner": "author"},
        {"reason": "stale_base", "owner": "operator"},
        {"reason": "stale_base", "owner": "operator"},
        {"reason": "stale_base", "owner": "nobody"},  # no category: never fills a slot
    ]
    # review half: the fix-only reason is invisible, everything else in _ORDER
    assert di.idle_reasons(nexts, 6) == [
        "cooldown",
        "waiting_on_merge_pass",
        "waiting_on_author",
        "waiting_on_operator",
        "waiting_on_operator",
        "nothing_eligible",
    ]
    # fix half: the review cooldown is invisible, no_fixer speaks
    assert di.idle_reasons(nexts, 4, fix=True) == [
        "no_fixer",
        "waiting_on_merge_pass",
        "waiting_on_author",
        "waiting_on_operator",
    ]
    assert di.idle_reasons([], 2) == ["nothing_eligible", "nothing_eligible"]
    assert di.idle_reasons(None, 0) == []  # no free slots, no rows
    assert di.idle_reasons([], 0) == []
    # more waiting rows than free slots: only `free` reasons come out
    assert di.idle_reasons(nexts, 1) == ["cooldown"]


def test_idle_reasons_cannot_exceed_the_number_of_free_slots():
    assert len(di.idle_reasons([{"reason": "stale_base", "owner": "author"}] * 10, 3)) == 3
    assert di.idle_reasons([{"reason": "stale_base", "owner": "author"}] * 10, -1) == []  # negative free


# ── Utilization ─────────────────────────────────────────────────────────────


def test_snapshot_with_no_data_is_a_zero_shape():
    util = di.Utilization(clock=Clock(T0), window=900.0)
    snap = util.snapshot()
    assert snap == {
        "window_sec": 900,
        "samples": 0,
        "reviews": {"avg": 0.0, "max": 0, "now": 0},
        "fixes": {"avg": 0.0, "max": 0, "now": 0},
        "evals": {"evaluated": 0, "skipped": 0, "acted": 0},
        "idle": {"review": {}, "fix": {}},
    }


def test_snapshot_aggregates_samples_evals_and_idle_tallies():
    clock = Clock(T0)
    util = di.Utilization(clock=clock, window=900.0)
    for busy in (1, 1, 2, 0):
        util.sample(reviews=busy, reviews_max=3, fixes=2, fixes_max=4)
        clock.t += 45
    util.note_evals(evaluated=20, skipped=60, acted=2)
    util.note_idle([{"reason": "merge_ready", "owner": "merge_pass"}], free_reviews=3, free_fixes=2)
    snap = util.snapshot()
    assert snap["window_sec"] == 900
    assert snap["samples"] == 4
    assert snap["reviews"] == {"avg": 1.0, "max": 3, "now": 0}
    assert snap["fixes"] == {"avg": 2.0, "max": 4, "now": 2}
    assert snap["evals"] == {"evaluated": 20, "skipped": 60, "acted": 2}
    assert snap["idle"]["review"] == {"waiting_on_merge_pass": 1, "nothing_eligible": 2}
    assert snap["idle"]["fix"] == {"waiting_on_merge_pass": 1, "nothing_eligible": 1}


def test_the_window_slides_samples_and_evals_out_together():
    clock = Clock(T0)
    util = di.Utilization(clock=clock, window=60.0)
    util.sample(reviews=1, reviews_max=2, fixes=0, fixes_max=1)
    util.note_evals(evaluated=5, skipped=1, acted=0)
    clock.t += 30
    util.sample(reviews=0, reviews_max=2, fixes=1, fixes_max=1)
    assert util.snapshot()["samples"] == 2
    assert util.snapshot()["evals"]["evaluated"] == 5
    clock.t += 31  # 61 s after the first samples: just outside the window
    snap = util.snapshot()
    assert snap["samples"] == 1
    assert snap["reviews"]["now"] == 0
    assert snap["evals"] == {"evaluated": 0, "skipped": 0, "acted": 0}
    # note_evals alone also trims; note_idle replaces the idle dict
    util.note_idle([], free_reviews=1, free_fixes=0)
    assert util.snapshot()["idle"] == {"review": {"nothing_eligible": 1}, "fix": {}}


def test_sample_coerces_to_int_and_uses_the_injected_now():
    clock = Clock(T0)
    util = di.Utilization(clock=clock, window=60.0)
    util.sample(reviews=1.7, reviews_max=3, fixes=0.4, fixes_max=2, now=T0 + 5)
    snap = util.snapshot()
    assert snap["reviews"] == {"avg": 1.0, "max": 3, "now": 1}  # int(1.7) == 1
    assert snap["fixes"]["now"] == 0  # int(0.4) == 0
    util.note_evals(evaluated=2.9, skipped=0.9, acted=0.1, now=T0 + 10)
    assert util.snapshot()["evals"] == {"evaluated": 2, "skipped": 0, "acted": 0}


def test_note_idle_computes_review_and_fix_reasons_from_the_same_nexts():
    util = di.Utilization(clock=Clock(T0), window=900.0)
    nexts = [
        {"reason": "grind_grace", "owner": "doctor"},  # fix cooldown
        {"reason": "strong_review_backoff", "owner": "doctor"},  # review cooldown
    ]
    util.note_idle(nexts, free_reviews=2, free_fixes=2)
    snap = util.snapshot()
    assert snap["idle"]["review"] == {"cooldown": 1, "nothing_eligible": 1}
    assert snap["idle"]["fix"] == {"cooldown": 1, "nothing_eligible": 1}


def test_line_is_the_exact_stats_string():
    clock = Clock(T0)
    util = di.Utilization(clock=clock, window=900.0)
    for busy in (1, 1, 2, 0):
        util.sample(reviews=busy, reviews_max=3, fixes=2, fixes_max=4)
        clock.t += 45
    util.note_evals(evaluated=20, skipped=60, acted=2)
    util.note_idle([{"reason": "merge_ready", "owner": "merge_pass"}], free_reviews=3, free_fixes=2)
    assert util.line() == (
        "util_15m reviews=1.0/3 fixes=2.0/4 evals evaluated=20 skipped=60 acted=2 "
        "idle_review=[waiting_on_merge_pass:1,nothing_eligible:2] idle_fix=[waiting_on_merge_pass:1,nothing_eligible:1]"
    )
    # an empty window says "-" for the idle halves
    util2 = di.Utilization(clock=Clock(T0), window=3600.0)
    assert (
        util2.line()
        == "util_60m reviews=0.0/0 fixes=0.0/0 evals evaluated=0 skipped=0 acted=0 idle_review=[-] idle_fix=[-]"
    )


def test_tally_counts_reasons():
    assert di._tally(["a", "b", "a"]) == {"a": 2, "b": 1}
    assert di._tally([]) == {}
