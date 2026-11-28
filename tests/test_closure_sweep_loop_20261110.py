"""The strong-approval close as a control-plane loop (operator 2026-11-10 06:07Z).

``hive.workers.doctor.run_closure_sweep`` ran nowhere once zc-doctor was
retired (INBOX 2026-11-10, "nothing runs doctor.py"): needs-review rows with
a strong approve of their delivered head never closed, and the merge train
refused them forever. This pins the move into a ``hive-cp-runner`` loop
(``hive/cp/closure_sweep.py``):

* the STRONG-APPROVAL CLOSE: a strong approve of the exact delivered head
  writes ``review_state`` (``approved_mergeable``), ``merge_ready`` and
  ``doctor_next`` in ONE guarded write -- the thing that drains the hive today;
* a strong request-changes records the withdrawal and never closes;
* with no verdict on the head the loop submits ONE capped strong review per
  sweep (``HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP``, default 3) through the same
  builder the doctor used (its own ``strong-review`` idempotency family);
* every state write is compare-and-set on the six fields a closure decision is
  made from (``review_state``, ``head_sha``, ``commits``, ``merge_ready``,
  ``doctor_next``, ``remote_verified``): a row that moved since the listing is
  never overwritten;
* never advances on a truncated children listing (a hidden pending review is a
  duplicate review); the review queue's own row stands down
  (``review_queue_owns``), one reviewer at a time (``review_in_flight``);
* kill switches: ``HIVE_CP_CLOSURE_SWEEP=off`` silences the sweep,
  ``HIVE_CP_CLOSURE_SWEEP=dry_run`` refuses every live action;
* the shared core (``hive.workers.doctor_closure.closure_one``) stays the
  single implementation; its answers are characterised here next to the loop.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import closure_sweep
from hive.workers import doctor_closure as dc

TIP = "a" * 40
OLD = "b" * 40
#: above ``doctor_closure.plausible_since``'s 1e9 floor so ``since`` persists
NOW = 1_762_000_000.0


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """No ambient kill switch or review policy may leak into a test."""
    monkeypatch.delenv("HIVE_CP_CLOSURE_SWEEP", raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP", raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")


def _row(jid="w1", *, tip=TIP, status="needs-review", author="gpt-oss-20b", review_state=None, **result_extra):
    result = {
        "head_sha": tip,
        "remote_verified": True,
        "commits": [{"sha": tip}],
        "models": {"author": author},
    }
    if review_state is not None:
        result["review_state"] = review_state
    result.update(result_extra)
    return {
        "id": jid,
        "kind": "build:widget",
        "status": status,
        "repo": "graeae-hive",
        "head_branch": f"hv/{jid}",
        "base_branch": "main",
        "result": result,
    }


def _child(jid="c1", *, parent="w1", verdict="approve", head=TIP, model="muse-spark-1.3", status="done", ended_at=900.0):
    return {
        "id": jid,
        "kind": "review:build:widget-20261110",
        "status": status,
        "parent_job_id": parent,
        "claimed_model": model,
        "ended_at": ended_at,
        "result": {"verdict": {"verdict": verdict, "head": head, "model": model}},
    }


def _pick_muse(_row):
    return [{"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"}]


class _FakeConn:
    """Answers the already-decided query with pre-loaded (job_id, rule, outcome) rows."""

    def __init__(self, decided=()):
        self.decided = list(decided)
        self.queries = []

    async def execute(self, sql, params=()):
        self.queries.append((sql, tuple(params)))
        rows = [(jid, rule, outcome, {}) for (jid, rule, outcome) in self.decided]
        wanted = {p for p in params if isinstance(p, str)}

        class _Cursor:
            def fetchall(self_inner):
                return [r for r in rows if not wanted or r[0] in wanted]

        return _Cursor()


def _decide(jobs, *, conn=None, get=None, pick=None, now=NOW):
    conn = conn if conn is not None else _FakeConn()
    entries, reason = asyncio.run(closure_sweep.decide(conn, jobs, now=now, get=get, pick=pick))
    return (entries, reason), conn


def _by_rule(entries):
    out = {}
    for entry in entries:
        out.setdefault(entry["rule"], []).append(entry)
    return out


def _per_job(entries):
    # First entry wins: the loop's own decision entries come first and the
    # annotate pass (row 16's tail) appends its label-only entries after them,
    # so a row's decision is what this helper answers.
    out = {}
    for e in entries:
        if e.get("job_id") and e["job_id"] not in out:
            out[e["job_id"]] = e
    return out


def _summary(entries):
    return _by_rule(entries)["closure_sweep:summary"][0]["outcome"]


GUARDED = ("review_state", "head_sha", "commits", "merge_ready", "doctor_next", "remote_verified")


# ---------------------------------------------------------------------------
# Registration: the loop exists in the runner, the heartbeat and the API.
# ---------------------------------------------------------------------------


def test_the_loop_is_a_known_loop_with_a_decider_and_handlers():
    from hive.cp import live_registry, loops, runner

    assert closure_sweep.LOOP in loops.KNOWN_LOOPS
    assert runner.DECIDERS.get(closure_sweep.LOOP) is closure_sweep.decide
    for action in ("submit_strong_review", "record_closure_state"):
        assert live_registry.handler_for(closure_sweep.LOOP, action) is not None, action


# ---------------------------------------------------------------------------
# The strong-approval close: what drains the hive today.
# ---------------------------------------------------------------------------


def test_a_strong_approve_of_the_exact_head_records_the_close():
    (entries, reason), _ = _decide([_row(), _child()], pick=_pick_muse)
    assert reason is None
    act = _per_job(entries)["w1"]
    assert act["action"] == "record_closure_state"
    assert act["inputs"]["reason"] == "strong_approved"
    updates = act["inputs"]["updates"]
    state = updates["review_state"]
    assert state["state"] == "approved_mergeable"
    assert state["reviewed_sha"] == TIP
    assert state["reviewer_model"] == "muse-spark-1.3"
    ready = updates["merge_ready"]
    assert ready["head"] == TIP and ready["target"] == "main"
    assert ready["reviewers"] == ["muse-spark-1.3"]
    nxt = updates["doctor_next"]
    assert nxt["reason"] == "merge_ready" and nxt["owner"] == "merge_pass"
    assert act["inputs"]["expected"]["head_sha"] == TIP


def test_an_approve_of_an_older_head_never_closes():
    (entries, _), _ = _decide([_row(), _child(head=OLD)], pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["action"] == "submit_strong_review"
    assert act["inputs"]["reason"] == "strong_review_requested"
    assert act["inputs"]["route"]["model_id"] == "muse-spark-1.3"
    assert act["inputs"]["attempt"] == 1
    # the handler owns the write (the review job id does not exist yet)
    assert "updates" not in act["inputs"]


def test_a_strong_request_changes_records_the_withdrawal():
    (entries, _), _ = _decide([_row(), _child(verdict="request_changes")], pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["action"] == "record_closure_state"
    assert act["inputs"]["reason"] == "strong_request_changes"
    updates = act["inputs"]["updates"]
    assert updates["review_state"][dc.STRONG_REVIEW_KEY]["state"] == dc.SR_REQUEST_CHANGES
    assert "merge_ready" not in updates
    assert updates["doctor_next"]["reason"] == "request_changes"


# ---------------------------------------------------------------------------
# The capped dispatch: one strong review per row, never more than the cap.
# ---------------------------------------------------------------------------


def test_no_verdict_submits_one_capped_strong_review(monkeypatch):
    monkeypatch.setenv("HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP", "2")
    rows = [_row("w1"), _row("w2"), _row("w3"), _row("w4")]
    (entries, _), _ = _decide(rows, pick=_pick_muse)
    acts = _per_job(entries)
    submitted = [j for j, e in acts.items() if e["action"] == "submit_strong_review"]
    assert submitted == ["w1", "w2"]
    assert acts["w3"]["inputs"]["reason"] == "strong_review_capped"
    assert acts["w4"]["inputs"]["reason"] == "strong_review_capped"
    summary = _summary(entries)
    assert summary["submitted"] == 2 and summary["capped"] == 2
    assert summary["unexplained"] == []


def test_the_cap_is_the_doctors_own_env(monkeypatch):
    monkeypatch.delenv("HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP", raising=False)
    assert closure_sweep.submission_cap() == 3
    monkeypatch.setenv("HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP", "5")
    assert closure_sweep.submission_cap() == 5


# ---------------------------------------------------------------------------
# Never advance on evidence that is not all there.
# ---------------------------------------------------------------------------


def test_a_truncated_children_listing_never_advances():
    def get(path):
        if "parent_job_id" in path:
            return {"jobs": [_child(status="running")], "total": 5}
        return {"jobs": [], "total": 0}

    (entries, _), _ = _decide([_row()], get=get, pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["action"] == "decided"
    assert "truncated" in act["outcome"]["reason"]
    assert _summary(entries)["errors"] >= 1


def test_a_children_listing_that_answers_nothing_never_advances():
    # ``bus_get`` answers ``None`` for a 404. "No children" and "the read
    # failed" are different answers: only the first may advance a row.
    def get(path):
        return None

    (entries, _), _ = _decide([_row()], get=get, pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["action"] == "decided"
    assert "children listing" in act["outcome"]["reason"]
    assert _summary(entries)["errors"] >= 1


def test_a_row_without_a_delivered_head_is_explained():
    row = _row()
    row["result"] = {k: v for k, v in row["result"].items() if k not in ("head_sha", "commits")}
    (entries, _), _ = _decide([row], pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["action"] == "decided"
    assert "not a closure candidate" in act["outcome"]["reason"]


def test_the_review_queues_row_stands_down():
    state = {"state": "awaiting_review", "attempt": 0, "max_attempts": 3, "author": "gpt-oss-20b"}
    (entries, _), _ = _decide([_row(review_state=state)], pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["inputs"]["reason"] == "review_queue_owns"
    assert act["inputs"]["updates"]["doctor_next"]["reason"] == "review_queue"


def test_an_in_flight_review_child_never_duplicates():
    sr = {
        "state": dc.SR_REQUESTED,
        "job_id": "c9",
        "head": TIP,
        "model": "muse-spark-1.3",
        "family": "meta",
        "requested_at": NOW - 100.0,
        "attempt": 1,
        "max_attempts": 6,
    }
    rows = [_row(review_state={dc.STRONG_REVIEW_KEY: sr}), _child("c9", status="running")]
    (entries, _), _ = _decide(rows, pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["inputs"]["reason"] == "awaiting_strong_review"
    assert act["inputs"]["updates"]["doctor_next"]["reason"] == "awaiting_strong_review"


def test_a_not_pushed_row_is_explained_not_pushed():
    (entries, _), _ = _decide([_row(remote_verified=False)], pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["inputs"]["reason"] == "not_pushed"


def test_lane_b_rows_are_never_acted_on():
    row = _row()
    row["repo"] = "riskyeats"
    row["project"] = "riskyeats"
    (entries, _), _ = _decide([row], pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["action"] == "decided"
    assert act["rule"] == "closure_sweep:lane_b"


# ---------------------------------------------------------------------------
# The sweep's accounting: every row leaves acted or explained.
# ---------------------------------------------------------------------------


def test_every_row_leaves_the_sweep_acted_or_explained():
    rows = [
        _row("w1"),
        _child(parent="w9"),
        _row("w2"),
        {"kind": "build:widget", "status": "needs-review", "result": {}},
    ]
    (entries, _), _ = _decide(rows, pick=_pick_muse)
    summary = _summary(entries)
    assert summary["unexplained"] == []
    assert summary["acted_or_explained"] == summary["scanned"] == 3
    assert summary["by_outcome"]["strong_review_requested"] == 2


def test_an_id_less_row_is_a_malformed_explanation():
    (entries, _), _ = _decide([{"kind": "build:widget", "status": "needs-review", "result": {}}], pick=_pick_muse)
    entry = _by_rule(entries)["closure_sweep:malformed"][0]
    assert entry["action"] == "decided"


def test_a_row_already_decided_live_is_explained_not_redecided():
    conn = _FakeConn(decided=[("w1", "closure", {"executed": True})])
    (entries, _), _ = _decide([_row()], conn=conn, pick=_pick_muse)
    act = _per_job(entries)["w1"]
    assert act["rule"] == "closure_sweep:already_decided"
    assert act["action"] == "decided"
    assert _summary(entries)["already_decided"] == 1


def test_a_dry_run_record_is_not_a_decision():
    """A dry-run observation must never hide a row from a later live sweep."""
    conn = _FakeConn(decided=[("w1", "closure", {"executed": False, "dry_run": True})])
    (entries, _), _ = _decide([_row(), _child()], conn=conn, pick=_pick_muse)
    assert _per_job(entries)["w1"]["action"] == "record_closure_state"


# ---------------------------------------------------------------------------
# Kill switches.
# ---------------------------------------------------------------------------


def test_off_kill_switch_makes_the_sweep_silent(monkeypatch):
    monkeypatch.setenv("HIVE_CP_CLOSURE_SWEEP", "off")
    (entries, reason), _ = _decide([_row()], pick=_pick_muse)
    assert entries == []
    assert "off" in (reason or "")


def test_dry_run_kill_switch_refuses_every_live_action(monkeypatch):
    from hive.cp import live_registry

    monkeypatch.setenv("HIVE_CP_CLOSURE_SWEEP", "dry_run")
    handler = live_registry.handler_for(closure_sweep.LOOP, "record_closure_state")
    with pytest.raises(live_registry.Refused):
        handler(None, {"job_id": "w1", "rule": "closure", "action": "record_closure_state"}, {"job_id": "w1"})
    # the sweep still decides (a dry run reports), it only refuses to act
    (entries, reason), _ = _decide([_row(), _child()], pick=_pick_muse)
    assert reason is None
    assert any(e["action"] == "record_closure_state" for e in entries)


def test_without_the_env_switch_the_mode_is_the_loops_own(monkeypatch):
    from hive.cp import live_registry

    monkeypatch.delenv("HIVE_CP_CLOSURE_SWEEP", raising=False)
    assert closure_sweep.forced_mode() is None
    handler = live_registry.handler_for(closure_sweep.LOOP, "record_closure_state")
    calls = []

    class _Client:
        def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
            calls.append((job_ids, status, fields))
            return {"ok": list(job_ids)}

    entry = {
        "job_id": "w1",
        "rule": "closure",
        "action": "record_closure_state",
        "inputs": {
            "updates": {"doctor_next": {"reason": "merge_ready", "action": "x", "owner": "merge_pass"}},
            "expected": {k: None for k in GUARDED},
        },
    }
    out = handler(_Client(), entry, _row())
    assert out == {"ok": ["w1"]}
    assert calls[0][0] == ["w1"]


# ---------------------------------------------------------------------------
# Live execution: the guarded write and the submit re-run.
# ---------------------------------------------------------------------------


def test_the_state_write_is_compare_and_set_on_the_guarded_fields():
    from hive.cp import live_registry

    calls = []

    class _Client:
        def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
            calls.append((job_ids, status, reason, fields, expected, expected_status))
            return {"ok": list(job_ids)}

    updates = {"doctor_next": {"reason": "merge_ready", "action": "x", "owner": "merge_pass"}}
    expected = {"review_state": None, "head_sha": TIP, "commits": [{"sha": TIP}], "merge_ready": None, "doctor_next": None, "remote_verified": True}
    entry = {
        "job_id": "w1",
        "rule": "closure",
        "action": "record_closure_state",
        "tier": "automatic",
        "inputs": {"updates": updates, "expected": expected},
    }
    handler = live_registry.handler_for(closure_sweep.LOOP, "record_closure_state")
    handler(_Client(), entry, _row())
    job_ids, status, _reason, fields, seen, expected_status = calls[0]
    assert job_ids == ["w1"] and status == "needs-review"
    assert fields == updates
    assert seen == expected
    assert expected_status == "needs-review"
    assert set(seen) == set(GUARDED)


# ---------------------------------------------------------------------------
# Review round 1 (deepseek-flash, 2026-11-10): the submit path's two guards.
# ---------------------------------------------------------------------------


def test_the_submit_path_refuses_an_empty_updates_like_its_sibling(monkeypatch):
    """Both handlers hold one contract: an empty updates mapping is never written.

    The medium's reachable-empty premise is disproved -- updates_for writes
    review_state whenever new_state is not None and the handler requires a
    Mapping -- but the submit path lacked the sibling's ``no_updates`` guard,
    and one contract for the pair is the point (review 2026-11-10).
    """
    from hive.cp import live_registry

    monkeypatch.setattr(closure_sweep, "updates_for", lambda *a, **k: {})
    monkeypatch.setattr(closure_sweep, "_strong_submit", lambda *a, **k: "new-child-1")

    class _Client:
        bus_job_rows = []

        def list_jobs(self, path):
            return {"jobs": [], "total": 0}

        def reclassify(self, *a, **k):
            raise AssertionError("an empty updates mapping must never be written")

    entry = {
        "job_id": "w1",
        "rule": "closure",
        "action": "submit_strong_review",
        "tier": "automatic",
        "inputs": {
            "route": {"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"},
            "attempt": 1,
            "expected": {k: None for k in GUARDED},
        },
    }
    handler = live_registry.handler_for(closure_sweep.LOOP, "submit_strong_review")
    with pytest.raises(live_registry.Refused, match="no_updates"):
        handler(_Client(), entry, _row())


def test_a_row_that_moved_attempts_refuses_before_any_dispatch(monkeypatch):
    """The entry records the dispatch's attempt (its idempotency family): a re-run
    that derives ANOTHER one must refuse before submitting (review 2026-11-10)."""
    from hive.cp import live_registry

    submitted = []
    monkeypatch.setattr(
        closure_sweep, "_strong_submit", lambda row, route, attempt, **kw: submitted.append(attempt) or "new-child-1"
    )

    class _Client:
        bus_job_rows = []

        def list_jobs(self, path):
            return {"jobs": [], "total": 0}

        def reclassify(self, *a, **k):
            raise AssertionError("a moved attempt must never be written")

    entry = {
        "job_id": "w1",
        "rule": "closure",
        "action": "submit_strong_review",
        "tier": "automatic",
        "inputs": {
            "route": {"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"},
            "attempt": 2,
            "expected": {k: None for k in GUARDED},
        },
    }
    handler = live_registry.handler_for(closure_sweep.LOOP, "submit_strong_review")
    with pytest.raises(live_registry.Refused, match="attempt_moved"):
        handler(_Client(), entry, _row())
    assert submitted == []


def test_the_submit_handler_reruns_the_core_and_records_the_state(monkeypatch):
    from hive.cp import live_registry

    submitted = []
    monkeypatch.setattr(
        closure_sweep,
        "_strong_submit",
        lambda row, route, attempt, **kw: submitted.append((route["model_id"], attempt)) or "new-child-1",
    )
    calls = []

    class _Client:
        bus_job_rows = []

        def list_jobs(self, path):
            return {"jobs": [], "total": 0}

        def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
            calls.append(fields)
            return {"ok": list(job_ids)}

    entry = {
        "job_id": "w1",
        "rule": "closure",
        "action": "submit_strong_review",
        "tier": "automatic",
        "inputs": {
            "route": {"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"},
            "attempt": 1,
            "expected": {k: None for k in GUARDED},
        },
    }
    handler = live_registry.handler_for(closure_sweep.LOOP, "submit_strong_review")
    handler(_Client(), entry, _row())
    assert submitted == [("muse-spark-1.3", 1)]
    fields = calls[0]
    assert fields["review_state"][dc.STRONG_REVIEW_KEY]["job_id"] == "new-child-1"
    assert fields["doctor_next"]["reason"] == "awaiting_strong_review"


def test_the_submit_handler_refuses_when_the_row_moved_past_the_decision(monkeypatch):
    from hive.cp import live_registry

    monkeypatch.setattr(
        closure_sweep, "_strong_submit", lambda *a, **k: pytest.fail("a moved row must never submit")
    )
    entry = {
        "job_id": "w1",
        "rule": "closure",
        "action": "submit_strong_review",
        "inputs": {"route": {"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"}, "attempt": 1},
    }
    handler = live_registry.handler_for(closure_sweep.LOOP, "submit_strong_review")

    class _SawApprove:
        bus_job_rows = [_child()]

        def list_jobs(self, path):
            return {"jobs": [_child()], "total": 1}

        def reclassify(self, *args, **kwargs):
            raise AssertionError("nothing must be written")

    # the review approved at the head between decide and act: never a duplicate
    with pytest.raises(live_registry.Refused):
        handler(_SawApprove(), entry, _row())
    with pytest.raises(live_registry.Refused):
        handler(_Client(), entry, _row(status="done"))


def _submit_entry():
    return {
        "job_id": "w1",
        "rule": "closure",
        "action": "submit_strong_review",
        "inputs": {"route": {"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"}, "attempt": 1},
    }


def test_the_submit_handler_refuses_over_a_child_the_window_never_showed(monkeypatch):
    # The tick's snapshot is GET /v1/jobs?limit=500: a review child older than
    # the window is invisible there. Deciding on the window would read "no
    # review yet" over an approve of the head and submit a duplicate review.
    from hive.cp import live_registry

    monkeypatch.setattr(
        closure_sweep, "_strong_submit", lambda *a, **k: pytest.fail("an unseen approve is a moved row: never submit")
    )

    class _WindowMissedIt:
        bus_job_rows = []

        def list_jobs(self, path):
            assert "parent_job_id=w1" in path
            return {"jobs": [_child()], "total": 1}

        def reclassify(self, *args, **kwargs):
            raise AssertionError("nothing must be written")

    handler = live_registry.handler_for(closure_sweep.LOOP, "submit_strong_review")
    with pytest.raises(live_registry.Refused):
        handler(_WindowMissedIt(), _submit_entry(), _row())


def test_the_submit_handler_refuses_a_truncated_children_listing(monkeypatch):
    # A listing that hid a row can hide a review: never advance on it.
    from hive.cp import live_registry

    monkeypatch.setattr(
        closure_sweep, "_strong_submit", lambda *a, **k: pytest.fail("never advance on a truncated listing")
    )

    class _Truncated:
        bus_job_rows = []

        def list_jobs(self, path):
            return {"jobs": [_child()], "total": 2}

        def reclassify(self, *args, **kwargs):
            raise AssertionError("nothing must be written")

    handler = live_registry.handler_for(closure_sweep.LOOP, "submit_strong_review")
    with pytest.raises(live_registry.Refused):
        handler(_Truncated(), _submit_entry(), _row())


def test_the_submit_handler_refuses_when_the_children_read_fails(monkeypatch):
    from hive.cp import bus_client, live_registry

    monkeypatch.setattr(closure_sweep, "_strong_submit", lambda *a, **k: pytest.fail("never submit blind"))

    class _Broken:
        bus_job_rows = []

        def list_jobs(self, path):
            raise bus_client.BusCallError("HTTP 500 /v1/jobs", status=500)

        def reclassify(self, *args, **kwargs):
            raise AssertionError("nothing must be written")

    handler = live_registry.handler_for(closure_sweep.LOOP, "submit_strong_review")
    with pytest.raises(live_registry.Refused):
        handler(_Broken(), _submit_entry(), _row())


def test_the_handlers_refuse_a_write_without_the_cas_guard(monkeypatch):
    # ``expected`` is the compare-and-set snapshot a write is made from. An
    # entry without it must refuse: an empty CAS guard overwrites a row that
    # moved (a verdict landed) while the entry was queued.
    from hive.cp import live_registry

    monkeypatch.setattr(
        closure_sweep, "_strong_submit", lambda *a, **k: pytest.fail("no submit before its CAS guard is known")
    )

    class _NoWrite:
        def list_jobs(self, path):
            return {"jobs": [], "total": 0}

        def reclassify(self, *args, **kwargs):
            raise AssertionError("an unguarded write must never go out")

    entries = [
        {
            "job_id": "w1",
            "rule": "closure",
            "action": "record_closure_state",
            "inputs": {"updates": {"review_state": {"state": "approved_mergeable"}}},
        },
        {
            "job_id": "w1",
            "rule": "closure",
            "action": "submit_strong_review",
            "inputs": {"route": {"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"}, "attempt": 1},
        },
    ]
    for entry in entries:
        handler = live_registry.handler_for(closure_sweep.LOOP, entry["action"])
        with pytest.raises(live_registry.Refused):
            handler(_NoWrite(), entry, _row())


class _Client:
    bus_job_rows = []

    def list_jobs(self, path):
        return {"jobs": [], "total": 0}

    def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
        return {"ok": list(job_ids)}


def test_the_handlers_refuse_a_lane_b_row():
    from hive.cp import live_registry

    row = _row()
    row["repo"] = "riskyeats"
    entry = {
        "job_id": "w1",
        "rule": "closure",
        "action": "record_closure_state",
        "inputs": {"updates": {"doctor_next": {"reason": "x", "action": "y", "owner": "doctor"}}},
    }
    for action in ("record_closure_state", "submit_strong_review"):
        handler = live_registry.handler_for(closure_sweep.LOOP, action)
        with pytest.raises(live_registry.Refused):
            handler(_Client(), {**entry, "action": action}, row)


# ---------------------------------------------------------------------------
# The default pick reads the roster; the shared core is characterised beside it.
# ---------------------------------------------------------------------------


def test_the_default_pick_reads_the_roster_cross_family(monkeypatch):
    from hive import review_queue

    roster = [
        {"id": "muse", "model_id": "muse-spark-1.3", "family": "meta", "provider_id": "p", "location": "l", "concurrency": 1, "cost_class": "c"},
        {"id": "local", "model_id": "gpt-oss-20b", "family": "openai", "provider_id": "p", "location": "l", "concurrency": 1, "cost_class": "c"},
    ]
    monkeypatch.setattr(review_queue, "load_roster", lambda path=None: list(roster))
    (entries, _), _ = _decide([_row()], pick=None)
    act = _per_job(entries)["w1"]
    assert act["action"] == "submit_strong_review"
    assert act["inputs"]["route"]["model_id"] == "muse-spark-1.3"


def test_doctor_closure_core_answers_the_characterised_semantics():
    def _never(*_args, **_kwargs):
        raise AssertionError("a dry run must never submit")

    outcome, state = dc.closure_one(
        _row(), children=[_child()], pick=_pick_muse, submit=_never, now=NOW, dry_run=True, direct=None
    )
    assert outcome == "strong_approved"
    assert state["state"] == "approved_mergeable"

    outcome, state = dc.closure_one(
        _row(), children=[], pick=_pick_muse, submit=_never, now=NOW, dry_run=True, direct=None
    )
    assert outcome == "would_submit_strong_review" and state is None

    outcome, state = dc.closure_one(
        _row(), children=[_child(verdict="request_changes")], pick=_pick_muse, submit=_never, now=NOW, dry_run=True, direct=None
    )
    assert outcome == "strong_request_changes"
    assert state[dc.STRONG_REVIEW_KEY]["state"] == dc.SR_REQUEST_CHANGES
