"""Candidate 2, the proof: the bus records what makes an advance checkable.

The parent-side evidence said only "the review job advanced the branch". The two
facts that decide whether the advanced head may be adopted live on the CHILD --
the base it built on and the commit it actually pushed -- and the doctor cannot
see them from the parent. They are recorded on the parent now:

* ``advanced_from`` -- the child's base; a fast-forward means this IS the
  delivered head;
* ``child_pushed_head`` -- the commit the review job pushed (``remote_sha`` when
  the push was remote-verified).
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive.bus.domain import review_dispatch
from hive.persistence.sqlite import SqliteHiveRepository

DELIVERED = "a" * 40
REVIEWED = "b" * 40


class AdvanceEvidenceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "advance.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _parent(self, *, head=DELIVERED, child="child-1", result_extra=None):
        result = {"head_sha": head, "commits": [head], "auto_review_job_id": child}
        result.update(result_extra or {})
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                ("parent-1", "urn:s", "build:zeroclaw", "needs-review", time.time(), "qwen38", "mnemos",
                 json.dumps(result)),
            )
            await tx.commit()

    async def _child(self, *, base=DELIVERED, head=REVIEWED, verdict="approve", remote=True):
        result = {
            "reviewer": {"verdict": verdict, "model": "gpt-oss-20b"},
            "head_sha": head,
            "base_sha": base,
            "remote_verified": remote,
            "remote_sha": head if remote else None,
        }
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                ("child-1", "urn:doctor", "parent-1", "review:build:zeroclaw", "done", time.time() - 60,
                 json.dumps(result)),
            )
            await tx.commit()

    async def _reconcile(self):
        async with self.repo.connection() as tx:
            await review_dispatch.reconcile_review_parent(tx, self.repo, "child-1", now=time.time())
            await tx.commit()
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, limit=100)
        parent = next(row for row in rows if row["id"] == "parent-1")
        result = parent["result"]
        return json.loads(result) if isinstance(result, str) else result

    async def test_an_advanced_branch_records_the_base_and_the_push(self):
        await self._parent()
        await self._child()

        evidence = (await self._reconcile())["review_evidence"]

        self.assertTrue(evidence["child_advanced_branch"])
        self.assertEqual(evidence["advanced_from"], DELIVERED, "the child built ON the delivered head")
        self.assertEqual(evidence["child_pushed_head"], REVIEWED, "the commit the review job pushed")
        self.assertEqual(evidence["approved_unmerged_tip"], REVIEWED)

    async def test_a_verdict_on_the_delivered_head_records_no_advance_facts(self):
        await self._parent()
        await self._child(base=REVIEWED, head=DELIVERED)
        # the verdict names the delivered head: not an advance at all
        async with self.repo.connection() as tx:
            await tx.execute("UPDATE jobs SET result=? WHERE id='child-1'", (json.dumps({
                "reviewer": {"verdict": "approve", "model": "gpt-oss-20b"},
                "head_sha": DELIVERED,
                "base_sha": REVIEWED,
            }),))
            await tx.commit()

        evidence = (await self._reconcile())["review_evidence"]

        self.assertNotIn("advanced_from", evidence)
        self.assertNotIn("child_advanced_branch", evidence)


# ---- the decision reads the recorded facts ---------------------------------


def test_the_recorded_facts_carry_the_push_but_never_infer_the_ancestry():
    """The base is evidence: only git proves the reviewed head descends from it."""
    from hive.workers import doctor_advance

    row = {
        "id": "parent-1",
        "result": {
            "head_sha": DELIVERED,
            "review_evidence": {
                "verdict": "approve",
                "delivered_head": DELIVERED,
                "reviewed_head": REVIEWED,
                "approved_unmerged_tip": REVIEWED,
                "child_advanced_branch": True,
                "advanced_from": DELIVERED,
                "child_pushed_head": REVIEWED,
            },
        },
    }
    facts = doctor_advance.facts_from_row(row)
    assert facts is not None
    assert facts.descendant is None, "a recorded base never proves the ancestry"
    assert facts.pushed_head == REVIEWED, "the bus did record what the child pushed"
    action, reason = doctor_advance.decide(facts)
    assert action == doctor_advance.ASK_HUMAN
    assert "branch" in reason, "the branch tip is the first unproven fact"
    # and with the branch + push known, the ancestry is the fact that decides it
    proven = doctor_advance.AdvanceFacts(
        delivered=facts.delivered,
        reviewed=facts.reviewed,
        approval_head=facts.approval_head,
        branch_tip=REVIEWED,
        pushed_head=REVIEWED,
        descendant=None,
        changed_files=("tests/test_x.py",),
    )
    assert doctor_advance.decide(proven)[0] == doctor_advance.ASK_HUMAN
    assert "prove" in doctor_advance.decide(proven)[1]
