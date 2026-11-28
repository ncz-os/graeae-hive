"""The doctor port of 2026-11-11: S6 ref parity and the orphan-failure stage (retirement rows 8 and 9).

S6: a review child that pushed onto an AUTHOR branch whose name merely contains
``review/`` is overreach (the doctor read the pushed ref with ``startswith``;
the loop's substring match skipped it), and the head a push left is the
verified remote sha first (the doctor's ``_child_head``).

Row 9: the doctor's ``sweep_orphan_failures`` classified every parentless
failed row with ``loop_outcome`` and requeued, held, parked or skipped it. The
disposition engine parked every failed row as ``terminal`` and nothing
executed; :mod:`hive.cp.orphan_failures` maps each class to an executed remedy
(``resubmit_orphan_failure``, inert until allow-listed) or a named leave.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import live_registry, orphan_failures, reviewer, runner
from hive.workers import loop_outcome

NOW = 1_794_400_000.0
ROW_HEAD = "1" * 40
CHILD_HEAD = "2" * 40


# ---------------------------------------------------------------------------
# S6 parity
# ---------------------------------------------------------------------------


def _s6_row(branch="hv/x"):
    return {"job_id": "p1", "head_branch": branch, "head_sha": ROW_HEAD}


def _s6_child(**result):
    base = {"pushed": True, "head_sha": CHILD_HEAD, "files_changed": ["src/app.py"], "commits": [CHILD_HEAD]}
    base.update(result)
    return {"id": "c1", "kind": "review:build:zeroclaw", "parent_job_id": "p1", "result": base}


def test_a_push_to_an_author_branch_containing_review_is_still_overreach():
    row = _s6_row(branch="hv/review/x")
    child = _s6_child(remote_ref="refs/heads/hv/review/x")
    decision = reviewer.review_overreach_decision(row, [child])
    assert decision is not None and decision["rule"] == reviewer.RULE_REVIEW_OVERREACH


@pytest.mark.parametrize("ref", ["refs/heads/review/hv/x-c1", "review/hv/x-c1"])
def test_a_push_to_the_childs_own_review_ref_is_not_overreach(ref):
    assert reviewer.review_overreach_decision(_s6_row(), [_s6_child(remote_ref=ref)]) is None


def test_an_author_branch_named_review_is_not_mistaken_for_the_childs_ref():
    """The ref must start with ``review/`` AND not be the author's own branch."""
    row = _s6_row(branch="review/topic")
    decision = reviewer.review_overreach_decision(row, [_s6_child(remote_ref="refs/heads/review/topic")])
    assert decision is not None


def test_the_author_branch_is_normalised_like_the_pushed_ref():
    """Review 2026-11-11 (muse): a ``refs/heads/`` author branch compares like the pushed ref."""
    row = _s6_row(branch="refs/heads/review/topic")
    decision = reviewer.review_overreach_decision(row, [_s6_child(remote_ref="refs/heads/review/topic")])
    assert decision is not None


def test_the_verified_remote_sha_is_the_head_the_push_left():
    # the local head_sha equals the delivered head, but the VERIFIED remote moved: overreach
    child = _s6_child(head_sha=ROW_HEAD, remote_sha=CHILD_HEAD, remote_verified=True)
    decision = reviewer.review_overreach_decision(_s6_row(), [child])
    assert decision is not None and decision["inputs"]["pushed_head"] == CHILD_HEAD
    # unverified, the recorded head_sha is read first (unchanged)
    child = _s6_child(head_sha=ROW_HEAD, remote_sha=CHILD_HEAD)
    assert reviewer.review_overreach_decision(_s6_row(), [child]) is None


def test_verdict_artifacts_only_and_read_only_children_stay_quiet():
    artifact = _s6_child(files_changed=[".hive/review/REVIEW_VERDICT_c1.json"])
    assert reviewer.review_overreach_decision(_s6_row(), [artifact]) is None
    assert reviewer.review_overreach_decision(_s6_row(), [_s6_child(read_only=True)]) is None


# ---------------------------------------------------------------------------
# Row 9: the orphan-failure table
# ---------------------------------------------------------------------------


def _failed(teardown=None, **extra):
    result = {"error": "loop ended"}
    if teardown:
        result["loop_result"] = {"teardown": {"reason": teardown}}
    job = {
        "id": "f1",
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "head_branch": "hv/f",
        "retry_count": 0,
        "max_retries": 2,
        "ended_at": NOW - 7200,
        "claimed_by": "urn:agent:zeroclaw:hydra:s1",
        "result": result,
    }
    job.update(extra)
    return job


@pytest.mark.parametrize("teardown", ["author_failed", "timeout", "crash"])
def test_requeue_classes_resubmit_off_the_failed_host(teardown):
    decision = orphan_failures.orphan_failure_decision(_failed(teardown), now=NOW)
    assert decision["action"] == orphan_failures.ACT_RESUBMIT
    assert decision["rule"] == f"orphan_failure:{teardown}"
    assert decision["tier"] == "automatic"
    assert decision["failed_hosts"] == ["hydra"]


def test_killed_and_clone_failed_resubmit():
    killed = _failed(result={"exit_code": 143, "error": "killed by signal"})
    assert orphan_failures.orphan_failure_decision(killed, now=NOW)["action"] == orphan_failures.ACT_RESUBMIT
    clone = _failed(result={"failure_reason": "clone_failed: connection reset"})
    decision = orphan_failures.orphan_failure_decision(clone, now=NOW)
    assert decision["rule"] == "orphan_failure:clone_failed"
    assert decision["action"] == orphan_failures.ACT_RESUBMIT


def test_the_retry_cap_asks_the_human():
    """2026-11-11: a spent budget is a question with the reason, never a silent park."""
    decision = orphan_failures.orphan_failure_decision(_failed("author_failed", retry_count=2), now=NOW)
    assert decision["action"] == "ask_human"
    assert decision["tier"] == "needs_approval"
    assert decision["rule"] == "orphan_failure:author_failed:needs_human"
    assert "retry budget spent (2/2" in decision["reason"]
    assert decision["question"].startswith("f1: ")


def test_local_only_commits_are_never_requeued():
    job = _failed(result={"exit_code": 143, "finalizer": {"status": "committed_local_stopped", "pushed": False}})
    decision = orphan_failures.orphan_failure_decision(job, now=NOW)
    assert decision["action"] == "ask_human"  # a rescue is a person's act (2026-11-11: asked, not parked)
    assert decision["evidence"]["local_commits_only"] is True
    assert "preserved workspace" in decision["reason"]


def test_reviewer_unavailable_holds_then_resubmits():
    fresh = _failed("reviewer_unavailable", ended_at=NOW - 60)
    held = orphan_failures.orphan_failure_decision(fresh, now=NOW)
    assert held["action"] == "wait" and held["rule"] == "orphan_failure:reviewer_unavailable:hold"
    assert held["evidence"]["retry_at"] == pytest.approx(NOW - 60 + loop_outcome.requeue_backoff_sec(0))
    later = orphan_failures.orphan_failure_decision(_failed("reviewer_unavailable"), now=NOW)
    assert later["action"] == orphan_failures.ACT_RESUBMIT


@pytest.mark.parametrize(
    ("teardown", "cls", "action", "suffix"),
    [
        # 2026-11-11: a class a retry cannot fix is a question (the ladder is spent), a close (an empty
        # delivery: nothing to keep) or, for approved work, the merge train's leave -- never a bare park
        ("exhausted", "exhausted_request_changes", "ask_human", "needs_human"),
        ("nothing_to_commit", "nothing_to_commit", "close_with_evidence", "close"),
        ("approved", "approved_unmerged", "wait", "leave"),
    ],
)
def test_the_classes_a_retry_cannot_fix_are_named(teardown, cls, action, suffix):
    decision = orphan_failures.orphan_failure_decision(_failed(teardown), now=NOW)
    assert decision["action"] == action
    assert decision["rule"] == f"orphan_failure:{cls}:{suffix}"


def test_an_unclassified_failure_is_a_named_leave_not_a_blind_resubmit():
    decision = orphan_failures.orphan_failure_decision(_failed(result={"error": "something odd"}), now=NOW)
    assert decision["rule"] == "orphan_failure:unknown:leave"
    assert decision["action"] == "wait"
    assert "something odd" in decision["reason"]


@pytest.mark.parametrize(
    "extra",
    [
        {"status": "cancelled"},
        {"status": "needs-review"},
        {"repo": "riskyeats"},
        {"repo": "git@host:owner/calliope.git"},
        {"lane_b_excluded": True},
    ],
)
def test_outside_the_population_there_is_no_decision(extra):
    assert orphan_failures.orphan_failure_decision(_failed("author_failed", **extra), now=NOW) is None


def test_a_child_of_a_fix_round_is_in_the_population():
    """2026-11-11: 23 of the 64 backlog rows were children (parent_job_id) nothing owned."""
    decision = orphan_failures.orphan_failure_decision(_failed("author_failed", parent_job_id="p0"), now=NOW)
    assert decision["action"] == orphan_failures.ACT_RESUBMIT
    assert decision["evidence"]["parent_job_id"] == "p0"


def test_a_report_row_is_decided_only_while_its_parent_is_open():
    child = _failed("author_failed", kind="review:build:zeroclaw", parent_job_id="p0")
    assert orphan_failures.orphan_failure_decision(child, now=NOW) is None  # the parent is not in the listing
    assert orphan_failures.orphan_failure_decision(child, now=NOW, parent={"id": "p0", "status": "cancelled"}) is None
    open_parent = {"id": "p0", "status": "needs-review"}
    decision = orphan_failures.orphan_failure_decision(child, now=NOW, parent=open_parent)
    assert decision["action"] == orphan_failures.ACT_RESUBMIT
    spent = orphan_failures.orphan_failure_decision({**child, "retry_count": 2}, now=NOW, parent=open_parent)
    assert spent["action"] == "close_with_evidence"
    assert spent["evidence"]["close_reason"] == orphan_failures.CLOSE_REASON_REPORT


def test_owner_protected_rows_are_left_alone(monkeypatch):
    monkeypatch.setenv("DLQ_PROTECT_PROJECTS", "owner-x")
    assert orphan_failures.orphan_failure_decision(_failed("author_failed", project="owner-x"), now=NOW) is None


# ---------------------------------------------------------------------------
# Row 9: the handler
# ---------------------------------------------------------------------------


class RequeueClient:
    def __init__(self):
        self.calls = []

    def requeue(self, job_id, reason, **kwargs):
        self.calls.append((job_id, reason, kwargs))
        return {"ok": [job_id]}


def _entry(**outcome):
    return {
        "job_id": "f1",
        "rule": "orphan_failure:author_failed",
        "action": orphan_failures.ACT_RESUBMIT,
        "inputs": {"repo": "graeae-hive", "status": "failed"},
        "outcome": {"failed_hosts": ["hydra"], **outcome},
    }


def test_the_handler_requeues_never_on_the_failed_host_and_sends_no_override():
    client = RequeueClient()
    out = orphan_failures.resubmit_orphan_failure(client, _entry(), {"job_id": "f1", "status": "failed"})
    assert out == {"ok": ["f1"]}
    job_id, _reason, kwargs = client.calls[0]
    assert job_id == "f1"
    assert kwargs == {"failed_hosts": ["hydra"]}  # no override_max_retries: the bus keeps the budget


@pytest.mark.parametrize(
    ("row", "refusal"),
    [
        ({"job_id": "f1", "status": "queued"}, "not_failed:queued"),
        ({"job_id": "f1", "status": "failed", "lane_b_excluded": True}, "lane_b_excluded"),
        ({"job_id": "f1", "status": "failed", "repo": "etlantis"}, "lane_b_excluded"),
    ],
)
def test_the_handler_refuses(row, refusal):
    client = RequeueClient()
    with pytest.raises(live_registry.Refused) as exc:
        orphan_failures.resubmit_orphan_failure(client, _entry(), row)
    assert str(exc.value) == refusal
    assert client.calls == []


def test_the_kill_switch_refuses(monkeypatch):
    monkeypatch.setenv(orphan_failures.ENV, "0")
    with pytest.raises(live_registry.Refused):
        orphan_failures.resubmit_orphan_failure(RequeueClient(), _entry(), {"job_id": "f1", "status": "failed"})


def test_the_handler_is_registered_but_not_on_the_live_list():
    assert live_registry.handler_for("disposition", orphan_failures.ACT_RESUBMIT) is not None
    from hive.cp import bus_client

    assert not bus_client.loop_allows(orphan_failures.ACT_RESUBMIT, {}, loop="disposition")


# ---------------------------------------------------------------------------
# Row 9: the disposition tick
# ---------------------------------------------------------------------------


def _life(job_id="f1", **extra):
    row = {
        "job_id": job_id,
        "state": "closed",
        "status": "failed",
        "repo": "graeae-hive",
        "kind": "build:zeroclaw",
        "head_branch": "hv/f",
        # the flattened failure text the lifecycle keeps: evidence enough that
        # the v2 table's R5 ("no evidence at all") does not own the row
        "output_tail": "zoder: the loop stopped before it resolved the task",
    }
    row.update(extra)
    return row


def test_a_row_the_v2_table_owns_is_not_reclassified(tmp_path):
    """R5 (no evidence) matches first: the orphan stage never overrides a v2 decision."""
    decisions = _by_job(_tick(tmp_path, [_life(output_tail="")], [_failed("author_failed")]))
    assert decisions["f1"]["rule"] == "R5"


def _tick(tmp_path, rows, jobs, *, bus=True):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            reads = runner.BusReads(jobs, default_host_caps_file=False) if bus else None
            decisions, _reason = await runner.decide_disposition(conn, rows, now=NOW, bus=reads)
            return decisions

    return asyncio.run(scenario())


def _by_job(decisions):
    return {d["job_id"]: d for d in decisions}


def test_the_tick_turns_a_terminal_failure_into_an_orphan_resubmit(tmp_path):
    decisions = _by_job(_tick(tmp_path, [_life()], [_failed("author_failed")]))
    entry = decisions["f1"]
    assert entry["action"] == orphan_failures.ACT_RESUBMIT
    assert entry["rule"] == "orphan_failure:author_failed"
    assert entry["outcome"]["failed_hosts"] == ["hydra"]
    assert entry["outcome"]["engine_reason"] == "terminal"


def test_the_tick_closes_an_empty_delivery_with_evidence(tmp_path):
    decisions = _by_job(_tick(tmp_path, [_life()], [_failed("nothing_to_commit")]))
    assert decisions["f1"]["rule"] == "orphan_failure:nothing_to_commit:close"
    assert decisions["f1"]["action"] == "close_with_evidence"
    assert decisions["f1"]["outcome"]["evidence"]["close_reason"] == "failed_row_nothing_to_commit"


def test_without_the_bus_row_the_engine_park_stands(tmp_path):
    decisions = _by_job(_tick(tmp_path, [_life()], [], bus=True))
    assert decisions["f1"]["rule"] == "terminal"
    decisions = _by_job(_tick(tmp_path, [_life()], [], bus=False))
    assert decisions["f1"]["rule"] == "terminal"


def test_the_per_tick_resubmit_cap(tmp_path, monkeypatch):
    monkeypatch.setenv(orphan_failures.PER_TICK_ENV, "1")
    # two failed rows of one branch: the superseded-attempt stage would close the older (pinned on its own)
    monkeypatch.setenv(runner.FAILED_SUPERSEDE_ENV, "0")
    rows = [_life("f1"), _life("f2")]
    jobs = [_failed("author_failed"), _failed("author_failed", id="f2")]
    decisions = _by_job(_tick(tmp_path, rows, jobs))
    actions = sorted(d["action"] for d in decisions.values())
    assert actions.count(orphan_failures.ACT_RESUBMIT) == 1
    # the other row keeps the engine's park this tick
    assert "terminal" in {d["rule"] for d in decisions.values()}


def test_the_kill_switch_restores_the_park(tmp_path, monkeypatch):
    monkeypatch.setenv(orphan_failures.ENV, "0")
    decisions = _by_job(_tick(tmp_path, [_life()], [_failed("author_failed")]))
    assert decisions["f1"]["rule"] == "terminal"


def test_lane_b_rows_keep_the_engine_answer(tmp_path):
    decisions = _by_job(_tick(tmp_path, [_life(repo="riskyeats")], [_failed("author_failed", repo="riskyeats")]))
    assert decisions["f1"]["action"] == "wait"
    assert not decisions["f1"]["rule"].startswith("orphan_failure:")


def test_a_failed_row_the_requeue_rule_refused_for_its_status_is_classified(tmp_path):
    """route_unproductive on a FAILED row answered ``not requeued (not_stuck:failed)``: a wait nothing
    ever revisited. The doctor's sweep classified exactly these rows; the stage does too."""
    row = _life(author_changed_nothing=True, author_elapsed_s=2400.0)
    decisions = _by_job(_tick(tmp_path, [row], [_failed("timeout")]))
    entry = decisions["f1"]
    assert entry["outcome"]["engine_reason"].endswith("(not_stuck:failed)")
    assert entry["rule"] == "orphan_failure:timeout"
    assert entry["action"] == orphan_failures.ACT_RESUBMIT
