"""Autonomous forge (2026-11-06): a non-author approve on an applied lane is the approval, and finished
verifications fill the suite cache the merge gate reads (it refused every merge with suite_unknown).

Since 2026-11-07 (lane merge policy) the standing approval belongs to ``merge_policy = auto`` lanes only and
needs the review and the verification at the exact head, so these rows carry those facts on an auto lane.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3

import pytest

from hive.cp import merge_lanes, runner
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0
HEAD = "e" * 40
#: an approve and a passing verification, both at the delivered head
AT_HEAD = {
    "base_branch": "main",
    "author_model": "qwen38",
    "review_model": "deepseek-flash",
    "structured_approve": True,
    "review_child_status": "done",
    "delivered_head": HEAD,
    "head_sha": HEAD,
    "head_branch": "feature",
    "verdict_head": HEAD,
    "review_verdict": "approve",
    "verified_head": HEAD,
    "tests_base": {"passed": 10, "failed": 1},
    "tests_head": {"passed": 11, "failed": 1},
}


@pytest.fixture(autouse=True)
def _declared_suites(tmp_path, monkeypatch):
    """These synthetic repos have suites: the standing check now reads the suite table like the verifier does."""
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    import json as _json

    path = tmp_path / "verification-kinds.json"
    path.write_text(
        _json.dumps({"repos": {name: {"kind": "python", "justification": "test"} for name in ("demo", "riskyeats")}})
    )
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))


def _auto_lane(conn, repo: str, *, apply: bool = True) -> None:
    lane = merge_lanes.Lane(repo, "main", ("main",), apply=apply, merge_policy="auto")
    merge_lanes.sync_lanes(conn, {repo: lane}, mode="live", allow_policy_auto=[repo])


def _prepare(path: str, *, repo: str = "demo", apply: bool = True, verdict: str = "approve") -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        _auto_lane(conn, repo, apply=apply)
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
            "VALUES ('j1', 'merge_ready', ?, 'main', ?, ?)",
            (NOW, json.dumps({"final_verdict": verdict, **AT_HEAD}), NOW),
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        conn.execute("INSERT INTO lifecycle_repo VALUES ('j1', ?, ?)", (repo, NOW))
        conn.commit()
    finally:
        conn.close()


def _decide(path: str):
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_merge_lanes(conn, rows, now=NOW)

    return asyncio.run(work())[0]


def test_a_non_author_approve_on_an_applied_lane_is_the_approval(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path)
    d = _decide(path)[0]
    assert d["tier"] == "automatic"
    assert d["inputs"]["approved_by"] == runner.AUTO_APPROVER
    assert d["inputs"]["apply"] is True and d["inputs"]["review_approved"] is True


def test_the_authors_own_final_verdict_does_not_override_a_merge_ready_state(tmp_path):
    """The parent's final_verdict is the author loop's verdict (usually reviewer_unavailable); merge_ready is the
    reviewed state and is authoritative (live 2026-11-06: two merge_ready rows were refused no_approval)."""
    path = str(tmp_path / "cp.db")
    _prepare(path, verdict="reviewer_unavailable")
    d = _decide(path)[0]
    assert d["inputs"]["review_approved"] is True and d["inputs"]["approved_by"] == runner.AUTO_APPROVER


def test_an_explicit_rejection_on_the_parent_no_longer_blocks_the_approver(tmp_path):
    """SUPERSEDED 2026-11-11 (orchestrator 05:30Z): this test used to pin that the parent's
    ``final_verdict`` reject words block the standing approval.  ``final_verdict`` is the AUTHOR
    loop's stale bookkeeping ("reviewer_unavailable" on most delivered rows) and never vetoes the
    review child's approve at the exact delivered head -- that veto WAS the ``not_review_approved``
    contradiction the merge-ready drain names.  The REVIEW child's verdict decides; a reject word
    there still refuses (test_lane_merge_policy_20261107.py) and the veto's replacement lives in
    test_merge_ready_drain_20261111.py."""
    for word in ("request_changes", "Request Changes", "blocked", "rejected"):
        path = str(tmp_path / f"cp-{word}.db")
        _prepare(path, verdict=word)
        d = _decide(path)[0]
        assert d["inputs"]["approved_by"] == runner.AUTO_APPROVER, word
        assert d["inputs"]["review_approved"] is True, word


def test_an_unapplied_lane_still_needs_a_human(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, apply=False)
    d = _decide(path)[0]
    assert d["tier"] == "needs_approval" and d["inputs"]["approved_by"] is None


def test_the_kill_switch_turns_the_policy_off(tmp_path, monkeypatch):
    monkeypatch.setenv(runner.AUTO_APPROVE_ENV, "0")
    path = str(tmp_path / "cp.db")
    _prepare(path)
    d = _decide(path)[0]
    assert d["inputs"]["approved_by"] is None, "the kill switch removes the approver"


def test_lane_b_is_never_auto_approved(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, repo="riskyeats")
    d = _decide(path)[0]
    assert d["inputs"]["approved_by"] is None


def test_suite_verdict_is_not_worse_than_base():
    base = {"passed": 100, "failed": 10}
    assert runner.suite_verdict(base, {"passed": 120, "failed": 10}) == []
    assert runner.suite_verdict(base, {"passed": 120, "failed": 9}) == []
    assert runner.suite_verdict(base, {"passed": 120, "failed": 12}) == ["regression:+2"]
    assert runner.suite_verdict(base, {"passed": 0, "failed": 0}) is None, "a suite that ran nothing proves nothing"
    assert runner.suite_verdict(None, {"passed": 1, "failed": 0}) is None
    assert runner.suite_verdict(base, {"failed": 0}) is None


def test_finished_verifications_fill_the_cache_the_merge_gate_reads(tmp_path):
    ok = {"head_sha": "a" * 40, "tests_base": {"passed": 5, "failed": 1}, "tests_head": {"passed": 6, "failed": 1}}
    red = {"head_sha": "b" * 40, "tests_base": {"passed": 5, "failed": 1}, "tests_head": {"passed": 6, "failed": 3}}
    rows = [
        {"id": "v1", "kind": "verify:build:zeroclaw", "status": "done", "repo": "demo", "result": ok},
        {"id": "v2", "kind": "verify:build:zeroclaw", "status": "done", "repo": "demo", "result": red},
        {"id": "v3", "kind": "verify:build:zeroclaw", "status": "failed", "repo": "demo", "result": ok},
        {"id": "v4", "kind": "build:zeroclaw", "status": "done", "repo": "demo", "result": ok},
        {
            "id": "v5",
            "kind": "verify:build:zeroclaw",
            "status": "done",
            "repo": "demo",
            "result": {"head_sha": "c" * 40},
        },
    ]

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            report = await runner.record_suite_cache(conn, rows, now=NOW)
            await conn.commit()
            async with await conn.execute("SELECT tip_sha, failures_json FROM base_suite_cache ORDER BY tip_sha") as c:
                return report, await c.fetchall()

    report, stored = asyncio.run(work())
    assert report == {"written": 2, "skipped": 1}
    assert [(sha[0], json.loads(f)) for sha, f in stored] == [("a", []), ("b", ["regression:+2"])]


def _prepare_without_verdict(path: str) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        _auto_lane(conn, "demo")
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
            "VALUES ('j1', 'merge_ready', ?, 'main', ?, ?)",
            (NOW, json.dumps(AT_HEAD), NOW),
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        conn.execute("INSERT INTO lifecycle_repo VALUES ('j1', 'demo', ?)", (NOW,))
        conn.commit()
    finally:
        conn.close()


def test_child_approval_suffices_without_an_author_verdict(tmp_path):
    """merge_ready is derived only from an exact-head non-author approve (the review child), which carries no
    `final_verdict` fact on the parent: the first live merge decisions were refused no_approval for that reason."""
    path = str(tmp_path / "cp.db")
    _prepare_without_verdict(path)
    d = _decide(path)[0]
    assert d["inputs"]["review_approved"] is True
    assert d["inputs"]["approved_by"] == runner.AUTO_APPROVER
