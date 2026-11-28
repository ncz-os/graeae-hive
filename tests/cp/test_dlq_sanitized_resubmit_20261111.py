"""Row 31 (2026-11-11): an ``invalid_head_branch`` dead letter is resubmitted ONCE with the sanitized head.

The doctor's decline table answered this decline with one resubmit on a head
branch git accepts and every stale identity / verdict field of the dead row
absent from the fresh JobCreate; the control plane's dead-letter rule removed
the row instead. The first block pins the doctor's decision on a realistic dead
letter (the shape the bus held on 2026-10-27, anonymised); the rest pins the
loop decision, the ``dlq_sweep`` wiring and the handler.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import disposition, dlq_resubmit, dlq_sweep, live_registry
from hive.workers import doctor_decline_paths as decline_paths

JOB_ID = "01a1dead-0001-7cc4-8000-000000000001"
BAD_BRANCH = "-feat/Bad Branch"
SANITIZED = "build-zeroclaw-feat-bad-branch"
REASON = f"invalid_head_branch: refname '{BAD_BRANCH}' is not a valid branch name"


def _dead_letter(**extra):
    row = {
        "id": JOB_ID,
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "description": "Add the per-loop budget to the runner tick.",
        "head_branch": BAD_BRANCH,
        "base_branch": "deploy/integrate-20261017",
        "status": "dead-letter",
        "retry_count": 2,
        "max_retries": 2,
        "priority": 10,
        "max_cost_tier": "C",
        "eligible_kinds": ["zeroclaw"],
        "claimed_by": "urn:agent:zeroclaw:worker1:s1",
        "failure_reason": "declined",
        "target_workspace": "/srv/ws/old",
        "result": {"worker_error": REASON, "last_decline_reason": REASON, "commits": []},
    }
    row.update(extra)
    return row


def _child(status="queued", **extra):
    child = {
        "id": "01a1dead-0002",
        "parent_job_id": JOB_ID,
        "idempotency_key": dlq_resubmit.resubmit_key(JOB_ID),
        "status": status,
        "head_branch": SANITIZED,
    }
    child.update(extra)
    return child


# ---------------------------------------------------------------------------
# The doctor's decision (characterisation)
# ---------------------------------------------------------------------------


def test_the_doctor_resubmits_an_invalid_head_once_with_the_sanitized_branch():
    job = _dead_letter()
    reason = decline_paths._reason(job)
    assert reason == REASON
    verdict = decline_paths.classify_decline_reason(reason, job)
    assert verdict.action == "resubmit"
    assert verdict.resubmit_fields == {"head_branch": SANITIZED}
    assert decline_paths.sanitize_head_branch("build:zeroclaw", BAD_BRANCH) == SANITIZED


def test_the_doctors_sanitized_fields_drop_the_dead_rows_identity_and_keep_max_retries():
    job = _dead_letter()
    fields = decline_paths.resubmit_fields_for(job, decline_paths.classify_decline_reason(REASON, job))
    assert fields["head_branch"] == SANITIZED
    dropped = {k for k, v in fields.items() if v is None}
    assert dropped == {"id", "claimed_by", "status", "failure_reason", "retry_count", "target_workspace", "result"}
    assert "max_retries" not in fields  # the submitter's policy is kept


# ---------------------------------------------------------------------------
# The loop decision
# ---------------------------------------------------------------------------


def test_no_sanitized_child_means_one_resubmit():
    decided = dlq_resubmit.decision(_dead_letter(), children=[])
    assert decided["action"] == dlq_resubmit.ACT_RESUBMIT_SANITIZED
    assert decided["rule"] == dlq_resubmit.RULE_SANITIZED_RESUBMIT
    assert decided["evidence"]["sanitized"] == {"head_branch": SANITIZED}
    assert "result" in decided["evidence"]["dropped"] and "claimed_by" in decided["evidence"]["dropped"]
    assert decided["evidence"]["resubmit_key"] == f"cp-dlq-resubmit:{JOB_ID}"


def test_unknown_children_still_answer_the_resubmit_and_the_handler_enforces_once():
    assert dlq_resubmit.decision(_dead_letter(), children=None)["action"] == dlq_resubmit.ACT_RESUBMIT_SANITIZED


@pytest.mark.parametrize("status", sorted(dlq_resubmit.DECLINED_STATUSES))
def test_a_sanitized_child_that_declined_again_removes_the_original(status):
    decided = dlq_resubmit.decision(_dead_letter(), children=[_child(status)])
    assert decided["action"] == disposition.ACT_REMOVE_DEAD_LETTER
    assert decided["evidence"]["resubmitted_as"] == "01a1dead-0002"
    assert "declined again" in decided["reason"]


@pytest.mark.parametrize("status", ["queued", "claimed", "running", "needs-review", "done"])
def test_a_live_or_delivered_sanitized_child_means_wait(status):
    decided = dlq_resubmit.decision(_dead_letter(), children=[_child(status)])
    assert decided["action"] == "wait"
    assert decided["evidence"]["resubmitted_status"] == status


def test_a_child_without_the_resubmit_key_is_not_the_sanitized_resubmit():
    other = _child("failed", idempotency_key="something-else")
    assert dlq_resubmit.decision(_dead_letter(), children=[other])["action"] == dlq_resubmit.ACT_RESUBMIT_SANITIZED


def test_the_disposition_dead_letter_rule_no_longer_removes_an_invalid_head():
    decided = disposition.dead_letter_decision(_dead_letter())
    assert decided.action == dlq_resubmit.ACT_RESUBMIT_SANITIZED
    assert decided.evidence["unschedulable"] == "invalid_head_branch"
    with_child = disposition.dead_letter_decision(_dead_letter(), children=[_child("dead-letter")])
    assert with_child.action == disposition.ACT_REMOVE_DEAD_LETTER


def test_the_other_unschedulable_declines_are_still_removed():
    # the engine reads the row's own text fields (a lifecycle row joins them into failure_text)
    row = _dead_letter(result={"commits": []}, last_decline_reason="no_repo_mapping: nothing")
    assert disposition.dead_letter_decision(row).action == disposition.ACT_REMOVE_DEAD_LETTER
    assert dlq_resubmit.decision(row, children=[]) is None


def test_a_lifecycle_shaped_row_is_decided_from_its_failure_text():
    row = {
        "job_id": JOB_ID,
        "status": "dead-letter",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "head_branch": BAD_BRANCH,
        "failure_text": f"worker declined: {REASON}",
    }
    assert dlq_resubmit.decline_reason(row).startswith("invalid_head_branch")
    assert dlq_resubmit.decision(row)["action"] == dlq_resubmit.ACT_RESUBMIT_SANITIZED
    assert disposition.dead_letter_decision(row).action == dlq_resubmit.ACT_RESUBMIT_SANITIZED


@pytest.mark.parametrize("repo", ["riskyeats", "owner/etlantis.git", "git@host:owner/calliope.git"])
def test_lane_b_is_never_decided(repo):
    assert dlq_resubmit.decision(_dead_letter(repo=repo), children=[]) is None
    assert disposition.dead_letter_decision(_dead_letter(repo=repo)) is None


def test_an_owner_protected_row_is_never_decided(monkeypatch):
    monkeypatch.setattr(disposition, "dlq_protected", lambda row: "owner:test")
    assert dlq_resubmit.decision(_dead_letter(), children=[]) is None


class _FakeConn:
    """The sweep's already-decided probe: nothing decided yet."""

    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self):
                return []

        return _Cursor()


def test_the_dlq_sweep_decides_the_sanitized_resubmit_before_its_remove_classifier():
    job = _dead_letter()
    # the classifier alone still says remove (its table is the doctor's verbatim copy) ...
    assert dlq_sweep.classify(job)[0] == "remove"

    def get(path):
        if "parent_job_id=" in path:
            return {"jobs": []}
        return {"jobs": [job]}

    entries, skipped = asyncio.run(dlq_sweep.decide(_FakeConn(), [], now=1.0, get=get))
    assert skipped is None
    acted = [e for e in entries if e.get("job_id") == JOB_ID]
    assert [e["action"] for e in acted] == [dlq_resubmit.ACT_RESUBMIT_SANITIZED]
    assert acted[0]["inputs"]["evidence"]["sanitized"] == {"head_branch": SANITIZED}
    # the outcome payload keeps the sanitized evidence too (the effect carries
    # it: the fork's Resubmit has no evidence slot, so the sweep-local subclass does)
    assert acted[0]["outcome"]["evidence"]["sanitized"] == {"head_branch": SANITIZED}

    def get_with_child(path):
        if "parent_job_id=" in path:
            return {"jobs": [_child("dead-letter")]}
        return {"jobs": [job]}

    entries, _ = asyncio.run(dlq_sweep.decide(_FakeConn(), [], now=1.0, get=get_with_child))
    acted = [e for e in entries if e.get("job_id") == JOB_ID]
    assert [e["action"] for e in acted] == [disposition.ACT_REMOVE_DEAD_LETTER]


# ---------------------------------------------------------------------------
# The handler
# ---------------------------------------------------------------------------


class Client:
    actor_urn = "urn:agent:control-plane:cp:test"

    def __init__(self, job, children=()):
        self.job, self.children, self.submitted = job, list(children), []

    def list_jobs(self, path):
        if path.startswith(f"/v1/jobs/{self.job['id']}"):
            return self.job
        if "parent_job_id=" in path:
            return {"jobs": self.children}
        return {"jobs": []}

    def submit_job(self, spec):
        self.submitted.append(dict(spec))
        return {"id": "01a1dead-0002", "ok": True}


def _entry():
    return {
        "job_id": JOB_ID,
        "rule": dlq_resubmit.RULE_SANITIZED_RESUBMIT,
        "action": dlq_resubmit.ACT_RESUBMIT_SANITIZED,
    }


def _life(**extra):
    row = {"job_id": JOB_ID, "status": "dead-letter", "repo": "graeae-hive", "kind": "build:zeroclaw"}
    row.update(extra)
    return row


def test_the_handler_submits_the_work_on_the_sanitized_branch_without_the_dead_rows_identity():
    client = Client(_dead_letter())
    response = dlq_resubmit.resubmit_sanitized_dead_letter(client, _entry(), _life())
    assert response["ok"] is True
    (body,) = client.submitted
    assert body["head_branch"] == SANITIZED
    assert body["parent_job_id"] == JOB_ID
    assert body["idempotency_key"] == f"cp-dlq-resubmit:{JOB_ID}"
    assert body["kind"] == "build:zeroclaw" and body["eligible_kinds"] == ["zeroclaw"] and body["max_retries"] == 2
    assert body["description"].startswith("Add the per-loop budget")
    assert body["submitter_urn"] == Client.actor_urn
    for stale in ("id", "claimed_by", "status", "failure_reason", "retry_count", "target_workspace", "result"):
        assert stale not in body


def test_the_handler_refuses_a_second_generation_whatever_the_childs_state():
    for status in ("queued", "running", "dead-letter", "done"):
        client = Client(_dead_letter(), children=[_child(status)])
        with pytest.raises(live_registry.Refused, match="already_resubmitted"):
            dlq_resubmit.resubmit_sanitized_dead_letter(client, _entry(), _life())
        assert client.submitted == []


def test_the_handler_refuses_without_a_children_listing():
    class NoListing(Client):
        def list_jobs(self, path):
            if "parent_job_id=" in path:
                raise RuntimeError("bus down")
            return super().list_jobs(path)

    client = NoListing(_dead_letter())
    with pytest.raises(live_registry.Refused, match="no_children_listing"):
        dlq_resubmit.resubmit_sanitized_dead_letter(client, _entry(), _life())
    assert client.submitted == []


@pytest.mark.parametrize(
    ("job", "row", "refusal"),
    [
        (_dead_letter(repo="riskyeats"), _life(repo="riskyeats"), "lane_b_excluded"),
        (_dead_letter(repo="riskyeats"), _life(), "lane_b_excluded"),
        (_dead_letter(status="failed"), _life(status="failed"), "not_dead_letter"),
        (_dead_letter(status="failed"), _life(), "not_dead_letter"),
        (_dead_letter(result={"last_decline_reason": "no_repo_mapping: x"}), _life(), "not_an_invalid_head_branch"),
    ],
)
def test_the_handler_refuses(job, row, refusal):
    client = Client(job)
    with pytest.raises(live_registry.Refused, match=refusal):
        dlq_resubmit.resubmit_sanitized_dead_letter(client, _entry(), row)
    assert client.submitted == []


def test_the_handler_refuses_a_row_the_bus_no_longer_has():
    class Gone(Client):
        def list_jobs(self, path):
            if path.startswith("/v1/jobs/0"):
                return None
            return super().list_jobs(path)

    with pytest.raises(live_registry.Refused, match="no_bus_row"):
        dlq_resubmit.resubmit_sanitized_dead_letter(Gone(_dead_letter()), _entry(), _life())


def test_the_handler_is_registered_for_both_loops_and_on_no_live_list_by_default(monkeypatch):
    from hive.cp import bus_client

    for loop in ("disposition", "dlq_sweep"):
        assert live_registry.handler_for(loop, dlq_resubmit.ACT_RESUBMIT_SANITIZED) is not None
        monkeypatch.delenv(f"HIVE_CP_LIVE_ACTIONS_{loop.upper()}", raising=False)
        assert dlq_resubmit.ACT_RESUBMIT_SANITIZED not in bus_client.live_actions(loop=loop)
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS", raising=False)
    assert dlq_resubmit.ACT_RESUBMIT_SANITIZED not in bus_client.live_actions()
