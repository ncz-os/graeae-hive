"""INBOX 15:00Z cause: the review loop must judge at ONE head -- the judged head.

Every head comparison in the review pipeline read the row's own stale
``result.head_sha`` while the branch had moved: ``child_review_facts`` recorded
it as ``delivered_head`` (and a second, duplicate call clobbered the tip
refresh), ``child_review_marker``, ``dispatch_needs_review`` (the
``re_review_head`` pin) and ``reconcile_review_parent`` all compared against
it.  So an approval of the branch tip read as ``stale_approval``, the
re-review was pinned at the old head for ever, its verdict could never cover
the head the gate judged, and the row burned its 24-review cap (the 11 stuck
rows, 2026-11-09).

The fix threads the judged head (``hive.cp.heads``: the facts' delivered head,
the branch tip when the branch moved) through the whole loop:

* F1  ``backfill_lifecycle`` refreshes ``delivered_head`` for every delivered
  row (``done`` AND ``needs-review``) and no later call clobbers it;
* F5  ``child_review_marker`` compares at the same head;
* F2  ``stale_review_reason`` / ``rereview_dispatched_for_head`` /
  ``dispatch_needs_review`` judge and pin at the judged head;
* F4  ``reconcile_review_parent`` completes an approval that covers it.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import tempfile
import time
import unittest
from pathlib import Path

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.domain import review_dispatch
from hive.cp import runner
from hive.cp.merge_lanes import Lane
from hive.persistence.sqlite import SqliteHiveRepository
from tests.cp.test_live_verifier_20261105 import NOW, _child, _row

#: what the row delivered: the stale ``result.head_sha``
STALE = "c" * 40
#: the branch tip the head moved to -- the head the merge lands (the judged head)
TIP = "b" * 40
#: an older approval: the stale ``review_evidence`` the rows carry
OLDER = "d" * 40
#: the commit a read-only review leaves on its own ``review/`` ref
VERDICT_COMMIT = "e" * 40


def _review_child_result(*, head=TIP, base=TIP, verdict="approve"):
    """A finished review of ``head`` (the plain worker shape)."""
    return {
        "reviewer": {"verdict": verdict, "model": "gpt-oss-20b"},
        "head_sha": head,
        "base_sha": base,
        "remote_verified": True,
        "remote_sha": head,
    }


# ── F1 + F5: the facts and the marker judge at the branch tip ───────────────


def test_backfill_judges_a_needs_review_row_at_the_branch_tip(tmp_path, monkeypatch):
    """A moved ``needs-review`` row is facted (and judged) at the tip.

    The tip-refresh ran for ``done`` rows in merge-bound states only (and its
    write was clobbered by a duplicate ``child_review_facts`` call), so a moved
    row kept the stale ``delivered_head``: its approval of the tip read as
    ``stale_approval`` and the gate held it for ever.
    """

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

            async def _load_lanes(_c):
                return {"graeae-hive": Lane(name="graeae-hive", target="main", targets=("main",))}

            monkeypatch.setattr(runner, "_load_lanes", _load_lanes)
            monkeypatch.setattr(
                runner,
                "_delivered_unmerged_sync",
                lambda checks, _now: {key: (True, TIP) for key in checks},
            )
            row = _row(
                status="needs-review",
                kind="build:zeroclaw",
                head_sha=STALE,
                result={"head_sha": STALE, "base_sha": "d" * 40, "commits": [{"sha": "e" * 40}]},
            )
            children = [
                # the review of the moved tip: read-only, its own commit is the
                # verdict artifact on its review/ ref, base IS the tip
                _child(
                    id="r1",
                    kind="review:build:zeroclaw",
                    status="done",
                    started_at=5.0,
                    result={
                        "reviewer": {"verdict": "approve", "model": "gpt-oss-20b"},
                        "head_sha": VERDICT_COMMIT,
                        "base_sha": TIP,
                        "remote_ref": "review/hv/x-r1",
                        "remote_verified": True,
                        "remote_sha": VERDICT_COMMIT,
                        "files_changed": ["review-verdict-r1.json"],
                    },
                ),
            ]
            await runner.backfill_lifecycle(conn, [row, *children], now=NOW)
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return next(r for r in rows if r["job_id"] == "j1")

    facts = asyncio.run(work())
    # F1: the delivered head is the tip the merge will land
    assert facts.get("delivered_head") == TIP
    # the verdict is artifact-aware: the reviewed head IS the tip
    assert facts.get("verdict_head") == TIP
    # F5: approved at the judged head -> the merge train may take it, and the
    # approval is never mislabelled stale_approval
    assert facts.get("state") == "merge_ready"


def test_the_marker_compares_at_the_judged_head():
    parent = {"result": {"head_sha": STALE}}
    child = {"status": "done", "result": _review_child_result(head=TIP, base=TIP)}
    # the stale result head: the verdict covers TIP, so this comparison is the
    # loop's own mislabel (it earned nothing and the row read stale_approval)
    assert runner.child_review_marker(parent, child) is None
    # F5: judged at the head the row is judged at
    assert runner.child_review_marker(parent, child, delivered=TIP) == "approved_mergeable"


# ── F2: staleness and the re-review pin judge at the judged head ────────────


def test_the_stale_reason_judges_at_the_judged_head():
    result = {
        "head_sha": STALE,
        "review_evidence": {"review_job_id": "c1", "verdict": "approve", "reviewed_head": TIP, "head_matches": True},
    }
    # judged at the stale result head: an approval of the tip reads "older head"
    assert review_dispatch.stale_review_reason(result) is not None
    # F2: the row is judged at the tip the evidence names -- nothing is stale
    assert review_dispatch.stale_review_reason(result, judged_head=TIP) is None


class DispatchJudgedHeadTests(unittest.IsolatedAsyncioTestCase):
    """F2: the re-review is pinned at the judged head, not the result head."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "dispatch.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(self, job_id: str = "job-1", *, result: dict | None = None) -> str:
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:submitter",
                    "build:zeroclaw",
                    "needs-review",
                    time.time(),
                    "qwen38",
                    "graeae-hive",
                    json.dumps(result) if result is not None else None,
                ),
            )
            await tx.commit()
        return job_id

    async def test_the_re_review_is_pinned_at_the_judged_head(self):
        await self._job(
            result={
                "head_sha": STALE,
                "commits": [STALE],
                "review_evidence": {
                    "review_job_id": "old-1",
                    "verdict": "approve",
                    "reviewed_head": OLDER,
                    "head_matches": False,
                },
            }
        )
        async with self.repo.connection() as tx:
            child_id = await review_dispatch.dispatch_needs_review(
                tx, self.repo, "job-1", now=time.time(), judged_head=TIP
            )
            await tx.commit()
        self.assertTrue(child_id)
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=100)
        parent = next(row for row in rows if row["id"] == "job-1")
        result = parent["result"]
        result = json.loads(result) if isinstance(result, str) else dict(result or {})
        # the durable half of "one re-review per (row, head)" names the judged head
        self.assertEqual(result.get("re_review_head"), TIP)
        child = next(row for row in rows if row["id"] == child_id)
        self.assertIn(f"at HEAD {TIP}", str(child.get("description") or ""))


# ── F4: the fold completes an approval that covers the judged head ──────────


class ReconcileJudgedHeadTests(unittest.IsolatedAsyncioTestCase):
    """F4: the fold compares the verdict against the judged head."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "reconcile.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _parent(self):
        result = {
            "head_sha": STALE,
            "commits": [STALE],
            "files_changed": ["x.py"],
            "worktree_clean": True,
            "auto_review_job_id": "child-1",
        }
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("parent-1", "urn:s", "build:zeroclaw", "needs-review", time.time(), "qwen38", "mnemos",
                 json.dumps(result)),
            )
            await tx.commit()

    async def _child(self, **result_extra):
        result = _review_child_result(head=TIP, base=TIP)
        result.update(result_extra)
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                ("child-1", "urn:doctor", "parent-1", "review:build:zeroclaw", "done", time.time() - 60,
                 json.dumps(result)),
            )
            await tx.commit()

    async def _reconcile(self, *, judged_head: str | None):
        async with self.repo.connection() as tx:
            await review_dispatch.reconcile_review_parent(
                tx, self.repo, "child-1", now=time.time(), judged_head=judged_head
            )
            await tx.commit()
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=100)
        parent = next(row for row in rows if row["id"] == "parent-1")
        result = parent["result"]
        return parent, json.loads(result) if isinstance(result, str) else dict(result or {})

    async def test_an_approval_of_the_judged_head_completes_the_row(self):
        await self._parent()
        await self._child()
        parent, result = await self._reconcile(judged_head=TIP)
        self.assertEqual(parent["status"], "done")
        self.assertTrue(result["review_evidence"]["head_matches"])

    async def test_an_artifact_approval_of_the_judged_head_completes_the_row(self):
        await self._parent()
        await self._child(
            head_sha=VERDICT_COMMIT,
            base_sha=TIP,
            remote_sha=VERDICT_COMMIT,
            remote_ref="review/hv/x-c1",
            files_changed=["review-verdict-c1.json"],
        )
        parent, result = await self._reconcile(judged_head=TIP)
        self.assertEqual(parent["status"], "done")
        evidence = result["review_evidence"]
        self.assertTrue(evidence.get("verdict_artifact_push"))
        # the approved commit is the child's artifact; the code it covers is the tip
        self.assertEqual(evidence.get("reviewed_head"), TIP)
        self.assertEqual(evidence.get("approved_sha"), VERDICT_COMMIT)

    async def test_without_a_pin_the_fold_reads_the_judged_head_from_the_facts(self):
        """The default path: the CP facts' delivered head is the judged head."""
        import hive.cp.store as cp_store
        from hive.cp import runner as cp_runner

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        cp_db = str(Path(tmp.name) / "cp.db")
        async with cp_runner.sqlite_connection(cp_db) as conn:
            await cp_runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO lifecycle (job_id, state, entered_at, inputs_json) VALUES (?, ?, ?, ?)",
                ("parent-1", "awaiting_review", 1.0, json.dumps({"delivered_head": TIP, "head_sha": STALE})),
            )
            await conn.commit()

        @contextlib.asynccontextmanager
        async def _fake_cp_connection(environ=None):
            async with cp_runner.sqlite_connection(cp_db) as conn:
                yield conn

        original = cp_store.cp_connection
        cp_store.cp_connection = _fake_cp_connection
        self.addCleanup(lambda: setattr(cp_store, "cp_connection", original))
        await self._parent()
        await self._child()
        parent, result = await self._reconcile(judged_head=None)
        self.assertEqual(parent["status"], "done")
        self.assertTrue(result["review_evidence"]["head_matches"])
