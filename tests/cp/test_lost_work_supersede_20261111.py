"""Row 23, the supersede half (2026-11-11): a never-pushed head whose task a newer row landed is closed.

The doctor's ``doctor_autonomy._not_pushed`` did two things with a row whose
commits never reached the git host: when a NEWER row of the same task had
delivered and its head was proven in the merge target it CANCELLED the row with
the evidence (``autonomy_supersede``), and only otherwise did it open the
lost-work continuation (the redo, live since 11-11 as ``redo_same_branch``).
The first block pins the doctor's decision; the rest pins the loop's: the fact
(``newer_row_landed`` on a not-pushed row of ANY lane, from a landed newer row
that itself delivered commits), the decision
(``unpushed_head_decision`` -> ``close_with_evidence`` with ``lost_work``), the
tick, and the handler.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive.cp import disposition, live_registry, runner
from hive.workers import doctor_autonomy as da

NOW = 1_794_500_000.0
LOST = "a" * 40
LANDED = "b" * 40
REMOTE = "c" * 40


# ---------------------------------------------------------------------------
# The doctor (characterisation)
# ---------------------------------------------------------------------------


def _doctor_row(**extra):
    row = {
        "id": "01a1lost-0001",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "status": "needs-review",
        "head_branch": "hv/gh-budget-gate-20261101",
        "base_branch": "deploy/integrate-20261017",
        "started_at": NOW - 7200,
        "result": {
            "head_sha": LOST,
            "commits": [LOST],
            "remote_sha": REMOTE,
            "remote_verified": False,
            "finalizer": {"status": "committed_local_stopped"},
            "workspace_preserved": "/srv/hive-workspaces/01a1lost-0001",
        },
    }
    row.update(extra)
    return row


def _doctor_newer(status="needs-review", **extra):
    row = {
        "id": "01a1lost-0002",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "status": status,
        "head_branch": "hv/gh-budget-gate-r2-20261105",
        "base_branch": "deploy/integrate-20261017",
        "started_at": NOW - 3600,
        "result": {"head_sha": LANDED, "commits": [LANDED], "remote_verified": True, "pushed": True},
    }
    row.update(extra)
    return row


class _State:
    def value(self, key, default=None):
        return default


def test_the_doctor_reads_a_newer_row_of_the_same_task_as_a_sibling():
    row, newer = _doctor_row(), _doctor_newer()
    older = _doctor_newer(id="01a1lost-0000", started_at=NOW - 9000)
    report = _doctor_newer(id="01a1lost-0003", kind="review:build:zeroclaw")
    lane_b = _doctor_newer(id="01a1lost-0004", project="riskyeats")
    siblings = da.newer_siblings(row, [row, newer, older, report, lane_b])
    assert [s["id"] for s in siblings] == ["01a1lost-0002"]
    assert da.task_slug(row["head_branch"]) == da.task_slug(newer["head_branch"]) == "hv/gh-budget-gate"


def _not_pushed(monkeypatch, *, merged, rows):
    monkeypatch.setattr(da, "merged_sibling", lambda repo, row, siblings: merged)
    return da._not_pushed(
        _doctor_row(),
        {"jobs": []},
        state=_State(),
        mirror=lambda row: "/mirror/graeae-hive",
        all_rows=lambda: rows,
        job_lookup=lambda jid: None,
        submit=lambda spec: (500, {}),
        cancel=lambda *a: (500, {}),
        budget=da.Budget(3),
        now=NOW,
        dry_run=True,
    )


def test_the_doctor_supersedes_a_not_pushed_row_once_a_newer_row_landed(monkeypatch):
    merged = {
        "sibling": "01a1lost-0002",
        "sibling_head": LANDED,
        "sibling_branch": "hv/gh-budget-gate-r2-20261105",
        "target": "deploy/integrate-20261017",
        "target_sha": "d" * 40,
    }
    out = _not_pushed(monkeypatch, merged=merged, rows=[_doctor_row(), _doctor_newer("done")])
    assert out["closure"] == "would_supersede"
    assert "never pushed" in json.dumps(out["next"]) and "01a1lost-0002" in json.dumps(out["next"])


def test_the_doctor_waits_for_a_live_newer_row_and_otherwise_opens_the_redo(monkeypatch):
    waiting = _not_pushed(monkeypatch, merged=None, rows=[_doctor_row(), _doctor_newer("running")])
    assert waiting["closure"] == da.NOT_PUSHED and "redoing the task" in json.dumps(waiting["next"])
    redo = _not_pushed(monkeypatch, merged=None, rows=[_doctor_row()])
    assert redo["closure"] == f"would_open_{da.NOT_PUSHED}"


# ---------------------------------------------------------------------------
# The loop: the fact
# ---------------------------------------------------------------------------


def _life(job_id, **extra):
    row = {
        "job_id": job_id,
        "state": "awaiting_review",
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "head_branch": "hv/gh-budget-gate",
        "target_branch": "deploy/integrate-20261017",
        "entered_at": NOW - 7200,
        "head_sha": LOST,
        "has_commits": True,
        "pushed": False,
        "output_tail": "finalizer: committed_local_stopped",
    }
    row.update(extra)
    return row


def _newer(**extra):
    fields = {
        "head_branch": "hv/gh-budget-gate-r1",
        "head_sha": LANDED,
        "state": "merged",
        "status": "done",
        "entered_at": NOW - 3600,
        "pushed": True,
    }
    fields.update(extra)
    return _life("n1", **fields)


def _prepared(rows, **kw):
    return {r["job_id"]: r for r in asyncio.run(runner.with_superseded(rows, **kw))}


def test_a_not_pushed_row_of_a_normal_lane_carries_the_landed_newer_row():
    check = lambda sha, target: sha == LANDED  # noqa: E731 - the injected ancestry fact
    rows = _prepared([_life("lost"), _newer()], ancestor_check=check)
    lost = rows["lost"]
    assert lost["head_merged_into_target"] is False
    assert lost["newer_row_landed"] is True and lost["lost_work_landed"] is True
    assert lost["superseded_by_landed_job"] == "n1" and lost["superseded_by_sha"] == LANDED
    assert "newer_row_landed" not in rows["n1"]


def test_a_kernel_lane_lost_row_still_needs_a_delivered_sibling_for_the_lost_work_close():
    """Review 2026-11-11: a series row is not exempt. The series rule may name an undelivered landed row
    (the operator's 2026-11-07 order) but the lost-work close is decided only on a delivered one."""
    from types import SimpleNamespace

    lanes = {"amd64-kernel-t2": SimpleNamespace(repo_class="kernel")}  # with_superseded reads only repo_class
    check = lambda sha, target: sha == LANDED  # noqa: E731
    base = {"repo": "amd64-kernel-t2", "target_branch": "main"}
    rows = _prepared([_life("lost", **base), _newer(has_commits=False, **base)], ancestor_check=check, lanes=lanes)
    lost = rows["lost"]
    assert lost["newer_row_landed"] is True and "lost_work_landed" not in lost
    assert disposition.unpushed_head_decision(lost) is None  # never redone; the engine's series rule closes it
    rows = _prepared([_life("lost", **base), _newer(**base)], ancestor_check=check, lanes=lanes)
    assert rows["lost"]["lost_work_landed"] is True
    assert disposition.unpushed_head_decision(rows["lost"])["rule"] == disposition.RULE_UNPUSHED_SUPERSEDED


@pytest.mark.parametrize(
    "newer_override",
    [
        {"has_commits": False},  # the newer row delivered nothing: its "merged" head is its base
        {"head_merged_into_target": None},  # unknown ancestry never supersedes
        {"head_branch": "hv/other-task"},  # another task
        {"target_branch": "release/x"},  # another target
    ],
)
def test_the_landed_row_must_have_delivered_the_same_series_to_the_same_target(newer_override):
    merged = newer_override.pop("head_merged_into_target", True)
    check = (lambda sha, target: sha == LANDED) if merged else None
    rows = _prepared([_life("lost"), _newer(**newer_override)], ancestor_check=check)
    assert "newer_row_landed" not in rows["lost"] and "lost_work_landed" not in rows["lost"]


def test_a_pushed_row_of_a_normal_lane_keeps_the_2026_11_04_rule():
    """Only the kernel/image lanes read a landed newer row for a PUSHED head (operator 2026-11-07)."""
    check = lambda sha, target: sha == LANDED  # noqa: E731
    rows = _prepared([_life("pushed", pushed=True), _newer()], ancestor_check=check)
    assert "newer_row_landed" not in rows["pushed"]
    rows = _prepared([_life("unknown", pushed=None), _newer()], ancestor_check=check)
    assert "newer_row_landed" not in rows["unknown"]


# ---------------------------------------------------------------------------
# The loop: the decision
# ---------------------------------------------------------------------------


def _decided(**extra):
    row = _life(
        "lost", newer_row_landed=True, lost_work_landed=True, superseded_by_landed_job="n1", superseded_by_sha=LANDED
    )
    row.update(extra)
    return disposition.unpushed_head_decision(row)


def test_a_landed_newer_row_closes_the_lost_work_with_evidence():
    decided = _decided()
    assert decided["action"] == disposition.Action.CLOSE_WITH_EVIDENCE.value
    assert decided["rule"] == disposition.RULE_UNPUSHED_SUPERSEDED
    assert decided["evidence"] == {
        "lost_work": True,
        "superseded_by_landed_job": "n1",
        "superseded_by_sha": LANDED,
        "repo_class": "normal",
        "unpushed_head": LOST,
        "head_branch": "hv/gh-budget-gate",
    }
    assert "never pushed" in decided["reason"]


def test_a_landed_fact_without_its_proof_is_neither_closed_nor_redone():
    assert _decided(superseded_by_sha=None) is None
    assert _decided(superseded_by_landed_job="") is None
    assert _decided(lost_work_landed=None) is None  # a landed row that did not deliver: the series rule's


def test_the_redo_stands_when_nothing_landed():
    redo = disposition.unpushed_head_decision(_life("lost"))
    assert redo is not None and redo["action"] == disposition.ACT_REDO_SAME_BRANCH


@pytest.mark.parametrize("repo", ["riskyeats", "owner/etlantis.git", "git@host:owner/calliope.git"])
def test_lane_b_is_never_closed(repo):
    assert _decided(repo=repo) is None


def test_a_report_or_a_settled_row_is_never_closed():
    assert _decided(kind="review:build:zeroclaw") is None
    assert _decided(status="cancelled") is None


def test_the_tick_records_the_close_with_its_evidence(tmp_path):
    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = [_life("lost"), _newer()]
            decisions, _ = await runner.decide_disposition(
                conn, rows, now=NOW, ancestor_check=lambda sha, target: sha == LANDED
            )
            return {d["job_id"]: d for d in decisions}

    decisions = asyncio.run(scenario())
    entry = decisions["lost"]
    assert entry["action"] == "close_with_evidence" and entry["rule"] == disposition.RULE_UNPUSHED_SUPERSEDED
    assert entry["outcome"]["evidence"]["lost_work"] is True
    assert entry["outcome"]["evidence"]["superseded_by_landed_job"] == "n1"
    assert entry["tier"] == "automatic"


# ---------------------------------------------------------------------------
# The handler
# ---------------------------------------------------------------------------


class Client:
    def __init__(self):
        self.calls = []

    def reclassify(self, ids, status, reason, fields=None):
        self.calls.append((list(ids), status, reason, fields or {}))
        return {"ok": list(ids)}


def _entry(**evidence):
    proof = {
        "lost_work": True,
        "superseded_by_landed_job": "n1",
        "superseded_by_sha": LANDED,
        "repo_class": "normal",
        "unpushed_head": LOST,
        "head_branch": "hv/gh-budget-gate",
    }
    proof.update(evidence)
    return {
        "job_id": "lost",
        "rule": disposition.RULE_UNPUSHED_SUPERSEDED,
        "action": "close_with_evidence",
        "outcome": {"evidence": proof},
    }


def test_the_handler_cancels_the_lost_row_with_the_landed_row_as_evidence():
    client = Client()
    live_registry.close_with_evidence(client, _entry(), _life("lost"))
    ((ids, status, reason, fields),) = client.calls
    assert ids == ["lost"] and status == "cancelled"
    assert reason.startswith(f"superseded by n1@{LANDED[:12]}")
    assert fields["closure_evidence"]["superseded_by"] == "n1"
    assert fields["closure_evidence"]["lost_work"] is True
    assert fields["closure_evidence"]["head_sha"] == LOST
    assert fields["closure_evidence"]["by"] == "disposition/close_with_evidence/lost_work"
    assert fields["failure_reason"].startswith("superseded by n1")


@pytest.mark.parametrize(
    ("entry", "row", "refusal"),
    [
        (_entry(), _life("lost", pushed=True), "head_was_pushed"),
        (_entry(), _life("lost", pushed=None), "head_was_pushed"),
        (_entry(superseded_by_sha=""), _life("lost"), "no_supersede_proof"),
        (_entry(lost_work=False), _life("lost"), "no_supersede_proof"),  # a normal lane needs the pushed=false proof
    ],
)
def test_the_handler_refuses_without_the_proof(entry, row, refusal):
    client = Client()
    with pytest.raises(live_registry.Refused, match=refusal):
        live_registry.close_with_evidence(client, entry, row)
    assert client.calls == []


def test_the_handler_refuses_lane_b():
    client = Client()
    with pytest.raises(live_registry.Refused, match="lane_b_excluded"):
        live_registry.close_with_evidence(client, _entry(), _life("lost", repo="riskyeats"))
    assert client.calls == []
