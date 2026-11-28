"""The author loop's stale ``failure_reason`` label no longer hides an ask (fix 2, 2026-11-14 triage).

Live 2026-11-14 03:10Z: 91 of 164 chain rows carried ``failure_reason == "reviewer_unavailable"``, the AUTHOR
loop's bookkeeping label from an earlier attempt, on a row that had since been delivered (bus status
``needs-review`` or ``done``, a head recorded). :func:`hive.cp.remedy_tick.defer_transient_asks` read it as a
reviewer outage that clears on its own, so every ask about such a row became
``transient_retry:reviewer_unavailable`` / ``wait`` and nobody was ever asked. Deferred asks, by distinct job:
verification_exhausted 34, supervisor_no_doctor_next 50, unknown 20, repo_not_configured:ask 2,
target_mismatch:ask 2, no_exact_target:ask 1, merge_train:refresh_cap 1.

``HIVE_CP_STALE_LABEL_ASKS=off`` (the default) keeps today's behaviour exactly; ``on`` surfaces those asks, at
most ``HIVE_CP_STALE_LABEL_ASKS_PER_TICK`` newly per tick, because the first tick meets the whole backlog.
"""

from __future__ import annotations

import pytest

from hive.cp import class_remedy as cr
from hive.cp import remedy_tick

NOW = 1_800_000_000.0
LABEL = "reviewer_unavailable"
EXTENDED = [
    "verification_exhausted",
    "supervisor_no_doctor_next",
    "unknown",
    "repo_not_configured:ask",
    "target_mismatch:ask",
    "no_exact_target:ask",
    "merge_train:refresh_cap",
]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in (
        cr.TRANSIENT_ENV,
        cr.BACKOFF_ENV,
        cr.MODE_ENV,
        remedy_tick.STALE_LABEL_ENV,
        remedy_tick.STALE_LABEL_PER_TICK_ENV,
        remedy_tick.STALE_LABEL_WINDOW_ENV,
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(remedy_tick, "_SURFACED", {})


@pytest.fixture
def on(monkeypatch):
    monkeypatch.setenv(remedy_tick.STALE_LABEL_ENV, "on")


def _ask(job_id, rule="supervisor_no_doctor_next", **inputs):
    entry = {
        "job_id": job_id,
        "rule": rule,
        "action": "ask_human",
        "tier": "needs_approval",
        "outcome": {"human": "operator", "question": "q"},
    }
    if inputs:
        entry["inputs"] = inputs
    return entry


def _delivered(job_id, *, status="needs-review", label=LABEL, **extra):
    """A chain row as the lifecycle holds it: delivered, with the author loop's old label (live 01a1cc7a...)."""
    row = {
        "job_id": job_id,
        "state": "awaiting_review",
        "status": status,
        "triage_class": None,
        "failure_reason": label,
        "head_sha": "a" * 40,
        "entered_at": NOW - 50_000,
    }
    row.update(extra)
    return row


def _defer(asks, rows, **kw):
    return remedy_tick.defer_transient_asks(asks, rows, now=NOW, **kw)


# ---------------------------------------------------------------------------------------------
# the switch is off by default: today's behaviour, unchanged
# ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize("status", ["needs-review", "done"])
def test_off_by_default_the_stale_label_still_defers_the_ask(status):
    row = _delivered("d1", status=status)
    out, deferred = _defer([_ask("d1")], [row])
    assert deferred == 1
    assert out[0]["rule"] == "transient_retry:reviewer_unavailable"
    assert out[0]["action"] == "wait"


@pytest.mark.parametrize("value", ["off", "", "0", "maybe"])
def test_anything_but_on_is_off(monkeypatch, value):
    monkeypatch.setenv(remedy_tick.STALE_LABEL_ENV, value)
    assert remedy_tick.stale_label_asks() is False
    out, deferred = _defer([_ask("d1")], [_delivered("d1")])
    assert deferred == 1 and out[0]["action"] == "wait"


@pytest.mark.parametrize("value", ["on", "ON", "1", "true"])
def test_the_switch_reads_on(monkeypatch, value):
    monkeypatch.setenv(remedy_tick.STALE_LABEL_ENV, value)
    assert remedy_tick.stale_label_asks() is True


@pytest.mark.parametrize("rule", EXTENDED)
def test_off_the_extended_rules_are_still_deferrable(rule):
    out, deferred = _defer([_ask("d1", rule)], [_delivered("d1")])
    assert deferred == 1 and out[0]["action"] == "wait"


# ---------------------------------------------------------------------------------------------
# on: the stale label is not a live failure
# ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize("status", ["needs-review", "done"])
@pytest.mark.parametrize("rule", EXTENDED)
def test_on_a_delivered_row_with_the_stale_label_is_asked(on, status, rule):
    asks = [_ask("d1", rule)]
    out, deferred = _defer(asks, [_delivered("d1", status=status)])
    assert deferred == 0
    assert out == asks


def test_on_a_stale_label_alone_surfaces_a_rule_outside_the_extended_list(on):
    """The preferred fix: the label is not read, whatever the rule (the extended list is only the safety net)."""
    asks = [_ask("d1", "some_other_question")]
    out, deferred = _defer(asks, [_delivered("d1")])
    assert deferred == 0 and out == asks


def test_on_the_stale_label_in_the_entrys_own_inputs_is_not_read_either(on):
    asks = [_ask("d1", "some_other_question", failure_reason=LABEL)]
    out, deferred = _defer(asks, [_delivered("d1", failure_reason=None)])
    assert deferred == 0 and out == asks


@pytest.mark.parametrize(
    "rule",
    [*EXTENDED, "verification_exhausted:3 rounds", "supervisor_no_doctor_next:3f2a", "merge_train:refresh_cap:7"],
)
def test_on_the_extended_rules_are_never_deferred_even_for_a_live_reviewer_outage(on, rule):
    row = {"job_id": "x1", "state": "awaiting_review", "status": "needs-review", "final_verdict": LABEL}
    out, deferred = _defer([_ask("x1", rule)], [row])
    assert deferred == 0 and out[0]["action"] == "ask_human"
    off = _defer([_ask("x1", rule)], [row], environ={})  # the same ask with the switch off waits
    assert off[1] == 1


def test_on_a_stale_label_does_not_hide_the_class_a_live_fact_names(on):
    row = _delivered("c1", final_verdict="review_busy", entered_at=NOW - 60)
    out, deferred = _defer([_ask("c1", "some_other_question")], [row])
    assert deferred == 1 and out[0]["rule"] == "transient_retry:review_busy"


@pytest.mark.parametrize("status", ["needs-review", "done"])
def test_on_both_delivered_statuses_surface_a_rule_outside_the_list(on, status):
    out, deferred = _defer([_ask("s1", "some_other_question")], [_delivered("s1", status=status)])
    assert deferred == 0 and out[0]["action"] == "ask_human"


def test_on_a_real_reviewer_outage_still_defers_the_other_questions(on):
    """A final verdict of the reviewer loop on a delivered row, and a rule outside the safety net: still a wait."""
    row = {
        "job_id": "r1",
        "state": "awaiting_review",
        "status": "needs-review",
        "head_sha": "a" * 40,
        "final_verdict": LABEL,
        "entered_at": NOW - 100,
    }
    out, deferred = _defer([_ask("r1", "some_other_question")], [row])
    assert deferred == 1 and out[0]["rule"] == "transient_retry:reviewer_unavailable"
    triage = {**row, "final_verdict": None, "triage_class": "review_busy"}
    out, deferred = _defer([_ask("r1", "some_other_question")], [triage])
    assert deferred == 1 and out[0]["rule"] == "transient_retry:review_busy"


def test_on_a_failed_rows_own_transient_reason_still_defers(on):
    row = {"job_id": "f1", "state": "closed", "status": "failed", "failure_reason": "review_busy", "head_sha": "a" * 40}
    out, deferred = _defer([_ask("f1", "some_other_question")], [row])
    assert deferred == 1 and out[0]["rule"] == "transient_retry:review_busy"


def test_on_a_fresh_label_with_nothing_delivered_is_current_and_defers(on):
    row = {
        "job_id": "n1",
        "state": "awaiting_review",
        "status": "needs-review",
        "failure_reason": LABEL,
        "entered_at": NOW - 600,
    }
    out, deferred = _defer([_ask("n1", "some_other_question")], [row])
    assert deferred == 1 and out[0]["rule"] == "transient_retry:reviewer_unavailable"


def test_on_a_delivered_row_is_stale_however_recently_it_entered_its_state(on):
    row = _delivered("n0", entered_at=NOW - 30)
    out, deferred = _defer([_ask("n0", "some_other_question")], [row])
    assert deferred == 0 and out[0]["action"] == "ask_human"
    row = {**_delivered("n9", entered_at=NOW - 30), "head_sha": None, "delivered_remote_verified": True}
    out, deferred = _defer([_ask("n9", "some_other_question")], [row])
    assert deferred == 0


def test_on_the_same_label_past_the_window_is_stale(on, monkeypatch):
    row = {
        "job_id": "n2",
        "state": "awaiting_review",
        "status": "needs-review",
        "failure_reason": LABEL,
        "entered_at": NOW - 7200,
    }
    out, deferred = _defer([_ask("n2", "some_other_question")], [row])
    assert deferred == 0 and out[0]["action"] == "ask_human"
    monkeypatch.setenv(remedy_tick.STALE_LABEL_WINDOW_ENV, "10800")
    out, deferred = _defer([_ask("n2", "some_other_question")], [row])
    assert deferred == 1


def test_on_a_label_with_no_failure_time_is_stale(on):
    row = {"job_id": "n3", "state": "awaiting_review", "status": "needs-review", "failure_reason": LABEL}
    out, deferred = _defer([_ask("n3", "some_other_question")], [row])
    assert deferred == 0


def test_on_the_exempt_classes_and_the_orphan_class_rule_are_unchanged(on):
    asks = [_ask("d1", rule) for rule in ("review_overreach", "clobbered_branch", "needs_review_stuck")]
    out, deferred = _defer(asks, [_delivered("d1")])
    assert deferred == 0 and out == asks
    orphan = _ask("d2", "orphan_failure:reviewer_unavailable:needs_human")
    out, deferred = _defer([orphan], [_delivered("d2")])
    assert deferred == 1 and out[0]["action"] == "wait"


def test_on_actions_other_than_ask_pass_untouched(on):
    waits = [{"job_id": "d1", "rule": "x", "action": "wait", "tier": "automatic", "outcome": {}}]
    out, deferred = _defer(waits + [_ask("d1")], [_delivered("d1")])
    assert out[0] is waits[0] and deferred == 0


# ---------------------------------------------------------------------------------------------
# the burst: a per-tick cap on newly surfaced asks, and the dedupe
# ---------------------------------------------------------------------------------------------


def _backlog(n, rule="supervisor_no_doctor_next"):
    rows = [_delivered(f"b{i:03d}") for i in range(n)]
    return [_ask(r["job_id"], rule) for r in rows], rows


def test_on_the_first_tick_surfaces_at_most_the_cap_and_defers_the_rest(on, monkeypatch):
    monkeypatch.setenv(remedy_tick.STALE_LABEL_PER_TICK_ENV, "4")
    asks, rows = _backlog(10)
    out, deferred = _defer(asks, rows)
    assert [e["action"] for e in out].count("ask_human") == 4
    assert deferred == 6
    held = [e for e in out if e["action"] == "wait"]
    assert all(e["outcome"]["stale_label_throttled"] is True for e in held)
    assert all(e["rule"] == "transient_retry:reviewer_unavailable" for e in held)


def test_on_later_ticks_let_the_next_ones_through_and_never_recount_the_first(on, monkeypatch):
    monkeypatch.setenv(remedy_tick.STALE_LABEL_PER_TICK_ENV, "4")
    asks, rows = _backlog(10)
    seen = set()
    for _ in range(4):
        out, _ = _defer(asks, rows)
        seen |= {e["job_id"] for e in out if e["action"] == "ask_human"}
    assert seen == {a["job_id"] for a in asks}


def test_on_an_ask_surfaced_once_is_not_counted_again(on, monkeypatch):
    monkeypatch.setenv(remedy_tick.STALE_LABEL_PER_TICK_ENV, "1")
    asks, rows = _backlog(2)
    out, _ = _defer(asks, rows)
    assert [e["action"] for e in out] == ["ask_human", "wait"]
    out, _ = _defer(asks, rows)  # the first stays asked, the second takes this tick's one place
    assert [e["action"] for e in out] == ["ask_human", "ask_human"]


def test_on_the_same_job_and_rule_class_twice_in_one_tick_takes_one_place(on, monkeypatch):
    monkeypatch.setenv(remedy_tick.STALE_LABEL_PER_TICK_ENV, "1")
    asks, rows = _backlog(2)
    out, deferred = _defer([asks[0], asks[0], asks[1]], rows)
    assert [e["action"] for e in out] == ["ask_human", "ask_human", "wait"]
    assert deferred == 1


def test_a_cap_of_zero_surfaces_nothing(on, monkeypatch):
    monkeypatch.setenv(remedy_tick.STALE_LABEL_PER_TICK_ENV, "0")
    asks, rows = _backlog(3)
    out, deferred = _defer(asks, rows)
    assert deferred == 3 and all(e["action"] == "wait" for e in out)


def test_the_surfaced_memory_is_bounded(on, monkeypatch):
    monkeypatch.setattr(remedy_tick, "_SURFACED_MAX", 3)
    monkeypatch.setenv(remedy_tick.STALE_LABEL_PER_TICK_ENV, "100")
    asks, rows = _backlog(10)
    _defer(asks, rows)
    assert len(remedy_tick._SURFACED) == 3


def test_transient_retry_off_still_asks_everything(on, monkeypatch):
    monkeypatch.setenv(cr.TRANSIENT_ENV, "off")
    asks, rows = _backlog(3)
    out, deferred = _defer(asks, rows)
    assert deferred == 0 and out == asks
