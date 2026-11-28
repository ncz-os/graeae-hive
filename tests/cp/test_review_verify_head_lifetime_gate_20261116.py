from __future__ import annotations

from hive import review_queue
from hive.core import doctor_core
import hive.cp.runner  # noqa: F401
from hive.cp import live_verifier, verify_ledger


HEAD = "a" * 40
NOW = 2_000_000_000.0


def _review(status, *, lane="zoder", ended=NOW - 100, verdict=None):
    return {
        "id": f"r-{status}-{lane}-{ended}", "kind": "review:build:zeroclaw", "status": status,
        "repo": "repo", "head_branch": "feature", "review_head_sha": HEAD, "review_lane": lane,
        "ended_at": ended, "result": verdict or {},
    }


def test_review_gate_adopts_same_lane_across_sources_and_allows_quorum_lane():
    child = _review("running")
    assert review_queue.review_children_gate([child], "repo", "feature", HEAD, "zoder", NOW) == {
        "decision": "adopt", "child_id": child["id"]
    }
    assert review_queue.review_children_gate([child], "repo", "feature", HEAD, "codex", NOW) == {"decision": "submit"}


def test_offered_child_is_still_live_for_the_cross_source_gate():
    child = _review("offered")
    decision = review_queue.review_children_gate([child], "repo", "feature", HEAD, "zoder", NOW)
    assert decision == {"decision": "adopt", "child_id": child["id"]}


def test_strong_review_prefix_uses_the_shared_cross_source_gate():
    child = _review("running")
    child["parent_job_id"] = "other-source-job"
    job = {"id": "source-job", "repo": "repo", "kind": "build:zeroclaw"}
    result = doctor_core.review_queue_submit(
        job, {}, [{"id": "route", "model_id": "model-x"}], now=NOW, key_prefix="strong-review",
        refusal=lambda _job: "", author_branch=lambda _job, _result: "feature",
        head_of=lambda _job, _result: HEAD, submit=lambda _spec: (_ for _ in ()).throw(AssertionError("submitted")),
        children_by_key=lambda *_args: [], children_for_head=lambda _job: [child],
    )
    assert result[0] == child["id"]
    assert result[1]["review_gate"]["decision"] == "adopt"


def test_review_gate_exhausts_and_backs_off_but_resets_for_new_head(monkeypatch):
    monkeypatch.setattr(review_queue, "REVIEW_HEAD_LIFETIME_CAP", 4)
    failed = [_review("failed", ended=NOW - 1_000 + i) for i in range(4)]
    assert review_queue.review_children_gate(failed, "repo", "feature", HEAD, "zoder", NOW)["decision"] == "review_head_exhausted"
    three = failed[:3]
    gate = review_queue.review_children_gate(three, "repo", "feature", HEAD, "zoder", NOW)
    assert gate["decision"] == "review_head_backoff"
    assert review_queue.review_children_gate(three, "repo", "feature", HEAD, "zoder", NOW + 10_000) == {"decision": "submit"}
    assert review_queue.review_children_gate(three, "repo", "feature", "b" * 40, "zoder", NOW) == {"decision": "submit"}
    assert review_queue.review_children_gate([], "repo", "feature", HEAD, "codex", NOW) == {"decision": "submit"}


def test_structured_accepted_verdict_stops_same_head_reviews():
    approved = {"reviewers": [{"model": "model-x", "verdict": "approve"}], "head_sha": HEAD}
    child = _review("done", verdict=approved)
    assert review_queue.review_children_gate([child], "repo", "feature", HEAD, "zoder", NOW)["decision"] == "accepted"


def test_verification_head_day_cap_does_not_count_children_across_target_tips(monkeypatch, tmp_path):
    path = tmp_path / "verification.json"
    path.write_text('{"repos":{"repo":{"kind":"python"}}}')
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))
    monkeypatch.setattr(live_verifier, "VERIFY_HEAD_PER_DAY", 3)
    class Bus:
        hosts_ok = True
        bus_job_rows = []
        def host_rows(self, *, now=0):
            return [{"host": "hydra"}]
    row = {"job_id": "j", "state": "merge_ready", "repo": "repo", "head_branch": "feature",
           "target_branch": "main", "delivered_head": HEAD, "head_sha": HEAD, "target_sha": "c" * 40,
           "kind": "build:zeroclaw"}
    Bus.bus_job_rows = [
        {"kind": "verify:build:zeroclaw", "repo": "repo", "head_branch": "feature", "review_head_sha": HEAD,
         "target_sha": str(i) * 40, "started_at": NOW - 1000 - i * 1000}
        for i in range(2)
    ]
    decisions, _ = live_verifier.decide_verifier([row], now=NOW, bus=Bus(), ledger=verify_ledger.Ledger(entries=[], now=NOW))
    assert decisions[0]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION
    Bus.bus_job_rows.append({**Bus.bus_job_rows[0], "started_at": NOW - 500})
    decisions, _ = live_verifier.decide_verifier([row], now=NOW, bus=Bus(), ledger=verify_ledger.Ledger(entries=[], now=NOW))
    assert decisions[0]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION
