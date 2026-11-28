"""The strong review of a weak-approved fix-round row (orchestrator 2026-11-11 10:06Z).

25 merge_ready rows carry only a below-the-tier-floor approve (the 2026-11-11
05:30Z drain's ``needs_strong_review`` class: 14 cerberus-reviewer/Glimmer,
3 Gemma, 2 Muse, 2 Nemotron, 1 qwen38, 3 deepseek same-family).  dep116 lets a
strong approve (non-author, at-or-above-floor, exact head) merge them, but no
strong review could be created:

* ``POST /v1/admin/jobs/review`` answered 409 ``review_exists`` (per-head
  idempotency): the marker's weak review child "stood" as the row's review
  because the advisory screen could not see the reviewer model -- the evidence
  dict predates the model fields, while the row's own ``result.reviewer``
  records it -- so ``stale_review_reason`` was None and the marker refused a
  second review of the head;
* ``doctor._closure_submit`` (its own ``strong-review`` idempotency family)
  was refused by ``review_queue.review_chain_refusal`` = ``review_chain_too_dee
  p``: these rows are fix rounds (a work row under a review child) and the
  depth guard counted EVERY hop, so the chain was "too deep" at fix round 2.

Both fixes are pinned here:

* the advisory screen reads the reviewer model the row itself records
  (``result.reviewer.model`` / ``result.models.reviewers``), so a below-floor
  approve is ADVISORY wherever the evidence dict is silent and the strong
  review is submitted (keyed by the delivered head, the doctor's own key);
* the chain walk counts only CHAIN hops -- a review-kind row, or a "work" row
  that carries no delivery of its own: no commits and no changed files, no
  recorded head, or only its parent's recorded head re-labelled (the
  2026-11-01 mislabelled shapes) -- while a genuine delivered work row is the
  anchor at any fix-round depth.

Named pins (the item's tests): the 11-01 incident chain is still refused; a
3-round fix chain gets its strong review.  Plus: a strong approve keeps the
one-review-per-head lock, and the 11-01 kind-agnostic depth pin (delivery-less
rows and shared-head copies) is unchanged.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from fastapi import HTTPException

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")
os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive import review_queue as rq
from hive.bus.domain import review_dispatch
from hive.bus.routers import admin as admin_router
from hive.persistence.sqlite import SqliteHiveRepository
from queue_logic import dedup_key

ACTOR = "urn:agent:opencode:operator:1"
ROUTE = "cerberus-reviewer"  # roster id (gpt-oss-20b, openai: not the author's family)
AUTHOR_MODEL = "qwen38"  # alibaba: the row's author

HEAD = "a" * 40  # what the row delivered
FIXTURE = Path(__file__).parents[1] / "fixtures" / "doctor_review_chain_rows.json"

# gpt-oss-20b scores 0.5: below every tier review floor (light .55, standard
# .64, heavy .80).  deepseek-flash scores 0.864: at-or-above every floor.
WEAK_MODEL = "gpt-oss-20b"
STRONG_MODEL = "deepseek-flash"

# The strength snapshot the policy reads (HIVE_MODEL_STRENGTH): unscored models
# are never advisory, so the submit tests pin the three scores the item names.
STRENGTH = {
    "schema_version": 1,
    "aliases": {},
    "models": {
        WEAK_MODEL: {"score": 0.5},
        STRONG_MODEL: {"score": 0.864},
        AUTHOR_MODEL: {"score": 0.763},
    },
}


def _sha(seed: str) -> str:
    """A distinct 40-hex head per row id (each delivered work row has its own)."""
    return hashlib.sha1(seed.encode()).hexdigest()


def _fixture_row(name: str) -> dict:
    return json.loads(FIXTURE.read_text())[name]


def _lookup(rows):
    table = {r["id"]: r for r in rows}
    return lambda jid: table.get(jid)


def _work(jid: str, parent: str | None = None, *, commits=("c1",), files=(), head: str | None = None) -> dict:
    """A WORK row that carries its own delivery (distinct head per row); with
    neither commits nor files it is a 'work' label that delivered nothing of
    its own (the 2026-11-01 mislabelled shape)."""
    return {
        "id": jid,
        "kind": "build:test",
        "parent_job_id": parent,
        "result": {"commits": list(commits), "files_changed": list(files), "head_sha": head or _sha(jid)},
    }


def _review(jid: str, parent: str | None = None, *, head: str | None = None) -> dict:
    """A review child: it records the reviewed head but delivers nothing."""
    result: dict = {"commits": [], "files_changed": []}
    if head is not None:
        result["head_sha"] = head
    return {"id": jid, "kind": "review:build:test", "parent_job_id": parent, "result": result}


# ── the chain rule (review_queue.review_chain_refusal) ──────────────────────


class ChainRuleTests(unittest.TestCase):
    def test_the_11_01_incident_chain_is_still_refused(self):
        """A review-kind row is never reviewed again, at either depth of the
        live incident chain (rows are the 2026-11-01 fixture's own shapes)."""
        rows = [_fixture_row("work_root"), _fixture_row("review_child"), _fixture_row("review_grandchild")]
        lookup = _lookup(rows)
        self.assertEqual(rq.review_chain_refusal(_fixture_row("review_child"), lookup), rq.REFUSE_REVIEW_OF_REVIEW)
        self.assertEqual(rq.review_chain_refusal(_fixture_row("review_grandchild"), lookup), rq.REFUSE_REVIEW_OF_REVIEW)

    def test_a_three_round_fix_chain_gets_its_strong_review(self):
        """A genuine work row is reviewed at ANY fix-round depth: the delivered
        work rows anchor the chain and only the review hops between them
        count (orchestrator 2026-11-11 10:06Z: the 25 stuck merge_ready rows
        are fix rounds)."""
        chain = [
            _work("w0"),
            _review("r1", "w0", head=_sha("w0")),
            _work("w1", "r1"),
            _review("r2", "w1", head=_sha("w1")),
            _work("w2", "r2"),
            _review("r3", "w2", head=_sha("w2")),
            _work("w3", "r3"),
        ]
        lookup = _lookup(chain)
        self.assertEqual(rq.review_chain_refusal(chain[-1], lookup), "", "3-round fix chain gets its strong review")
        deep = list(chain)
        deep += [
            _review("r4", "w3", head=_sha("w3")),
            _work("w4", "r4"),
            _review("r5", "w4", head=_sha("w4")),
            _work("w5", "r5"),
        ]
        self.assertEqual(rq.review_chain_refusal(deep[-1], _lookup(deep)), "", "any fix-round depth, not just three")

    def test_a_mislabelled_review_chain_is_still_depth_capped(self):
        """The 11-01 runaway shape: "work" rows that carry no delivery of
        their own stacked under a delivered work row.  They are chain hops,
        not anchors, so the runaway cannot restart: the review of the 1st
        mislabelled row lands one hop under the anchor (allowed); the 2nd and
        3rd are refused."""
        root = _work("w0")
        m1 = _work("m1", "w0", commits=(), files=())
        m2 = _work("m2", "m1", commits=(), files=())
        m3 = _work("m3", "m2", commits=(), files=())
        lookup = _lookup([root, m1, m2, m3])
        self.assertEqual(rq.review_chain_refusal(m1, lookup), "")
        self.assertEqual(rq.review_chain_refusal(m2, lookup), rq.REFUSE_CHAIN_TOO_DEEP)
        self.assertEqual(rq.review_chain_refusal(m3, lookup), rq.REFUSE_CHAIN_TOO_DEEP)

    def test_a_shared_head_copy_is_a_hop_not_an_anchor(self):
        """The 2026-11-01 incident's other shape (the root-suite depth pin):
        "work" rows that copy their parent's recorded head -- the same
        delivery re-labelled, never an anchor of their own.  The copy is one
        hop under the anchor (allowed); two copies are refused."""
        root = _work("w0", head=_sha("shared"))
        copy1 = _work("c1", "w0", head=_sha("shared"))
        copy2 = _work("c2", "c1", head=_sha("shared"))
        lookup = _lookup([root, copy1, copy2])
        self.assertEqual(rq.review_chain_refusal(copy1, lookup), "")
        self.assertEqual(rq.review_chain_refusal(copy2, lookup), rq.REFUSE_CHAIN_TOO_DEEP)

    def test_a_delivery_less_chain_keeps_the_old_depth_pin(self):
        """The 11-01 pin is unchanged for rows without delivery facts (the
        kinds say work, nothing proves it): hop 2 is allowed, hop 3 refused."""
        root = {"id": "w", "kind": "build:x", "parent_job_id": None}
        hop1 = {"id": "h1", "kind": "fix:x", "parent_job_id": "w"}
        hop2 = {"id": "h2", "kind": "fix:y", "parent_job_id": "h1"}
        lookup = _lookup([root, hop1, hop2])
        self.assertEqual(rq.MAX_REVIEW_CHAIN_HOPS, 2)
        self.assertEqual(rq.review_chain_refusal(root, lookup), "")
        self.assertEqual(rq.review_chain_refusal(hop1, lookup), "")
        self.assertEqual(rq.review_chain_refusal(hop2, lookup), rq.REFUSE_CHAIN_TOO_DEEP)

    def test_a_purged_parent_is_still_the_root(self):
        self.assertEqual(
            rq.review_chain_refusal({"id": "a", "kind": "fix:x", "parent_job_id": "gone"}, _lookup([])), ""
        )

    def test_the_chain_sweep_gate_agrees_with_the_rule(self):
        """The doctor's own submit gate (``_review_child_refusal``) must let
        the strong-review closure through for the fix-round row and refuse the
        incident rows -- the exact pair the item names."""
        from hive.workers import doctor

        chain = [
            _work("w0"),
            _review("r1", "w0", head=_sha("w0")),
            _work("w1", "r1"),
            _review("r2", "w1", head=_sha("w1")),
            _work("w2", "r2"),
            _review("r3", "w2", head=_sha("w2")),
            _work("w3", "r3"),
        ]
        lookup = _lookup(chain)
        with mock.patch.object(doctor, "_chain_job", lookup):
            self.assertEqual(doctor._review_child_refusal(chain[-1]), "", "the 3-round fix row passes the submit gate")
            self.assertTrue(
                doctor._review_child_refusal(_fixture_row("review_child")).startswith("review_of_review"),
                "the 11-01 review row is still refused",
            )


# ── the submit path (admin_submit_review / dispatch_needs_review) ───────────


class WeakApproveSubmitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        strength_path = Path(self.temp.name) / "model-strength.json"
        strength_path.write_text(json.dumps(STRENGTH))
        self._prev_strength = os.environ.get("HIVE_MODEL_STRENGTH")
        os.environ["HIVE_MODEL_STRENGTH"] = str(strength_path)

        def _restore():
            if self._prev_strength is None:
                os.environ.pop("HIVE_MODEL_STRENGTH", None)
            else:
                os.environ["HIVE_MODEL_STRENGTH"] = self._prev_strength

        self.addCleanup(_restore)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "review.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _job(self, job_id: str = "job-1", *, result: dict | None = None) -> str:
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:submitter",
                    "fix:test",
                    "needs-review",
                    time.time(),
                    AUTHOR_MODEL,
                    "graeae-hive",
                    json.dumps(result) if result is not None else None,
                ),
            )
            await tx.commit()
        return job_id

    async def _child(
        self, job_id: str = "job-1", *, status: str = "done", age_s: float = 7200.0, model: str = WEAK_MODEL
    ):
        """The review child whose approve is the row's only one: done, and well
        outside the review_exists window."""
        child_id = f"child-{job_id}"
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, claimed_model) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (child_id, "urn:doctor", job_id, "review:fix:test", status, time.time() - age_s, model),
            )
            await tx.commit()
        return child_id

    async def _submit(self, job_id: str = "job-1"):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id=job_id, reviewer_route=ROUTE, reason="strong review"),
                actor=ACTOR,
            )

    async def _children(self, job_id: str = "job-1") -> list[dict]:
        async with self.repo.connection() as tx:
            _total, rows = await self.repo.list_jobs(tx, parent_job_id=job_id, limit=50)
        return rows

    @staticmethod
    def _result(*, model: str, files=()) -> dict:
        """The live shape (2026-11-11): the evidence dict carries no model (it
        predates the model fields) and the row's own reviewer record does."""
        return {
            "head_sha": HEAD,
            "auto_review_job_id": "child-job-1",
            "review_evidence": {
                "review_job_id": "child-job-1",
                "reviewed_head": HEAD,
                "head_matches": True,
                "verdict": {"verdict": "approve", "head": HEAD},
            },
            "reviewer": {"model": model},
            "models": {"author": AUTHOR_MODEL, "reviewers": [model]},
            "files_changed": list(files),
        }

    async def test_a_weak_only_approve_row_gets_its_strong_review(self):
        """The defect: the row's only approve is below the heavy floor (12
        files -> heavy, floor .80; gpt-oss-20b scores .5) yet the submit was
        refused 409 review_exists because the marker stood on an approve the
        advisory screen could not see.  The strong review must be created."""
        await self._job(result=self._result(model=WEAK_MODEL, files=[f"f{i}" for i in range(12)]))
        await self._child()

        out = await self._submit()

        children = await self._children()
        self.assertEqual(len(children), 2, "the weak child is kept, the strong re-review is added")
        new = next(child for child in children if child["id"] != "child-job-1")
        self.assertEqual(out["review_job_id"], new["id"])

    async def test_the_strong_review_is_keyed_by_the_delivered_head(self):
        """The new child is the doctor's own (row, head) re-review key: the two
        dispatch paths cannot create two strong reviews for one head."""
        await self._job(result=self._result(model=WEAK_MODEL, files=[f"f{i}" for i in range(12)]))
        await self._child()

        out = await self._submit()

        async with self.repo.connection() as tx:
            cursor = await tx.execute("SELECT dedup_hash FROM jobs WHERE id=?", (out["review_job_id"],))
            (dedup_hash,) = await cursor.fetchone()
        self.assertEqual(dedup_hash, dedup_key(idempotency_key=f"needs-review-followup:job-1:{HEAD[:12]}"))

    async def test_a_strong_approve_row_keeps_one_review_per_head(self):
        """The other arm: an approve at-or-above the floor from a non-author
        family IS the row's review -- it must still lock the head (the 11-07
        one-re-review-per-(row, head) guarantee)."""
        await self._job(result=self._result(model=STRONG_MODEL))
        await self._child(model=STRONG_MODEL)

        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual(ctx.exception.status_code, 409)
        self.assertEqual(ctx.exception.detail, "review_exists")
        self.assertEqual(len(await self._children()), 1)

    async def test_the_advisory_screen_reads_the_review_childs_model(self):
        """Direct pin of the detector both dispatch paths share: model-less
        evidence + the review child's model (``reviewer_model``) decides the strength arm."""
        result = self._result(model=WEAK_MODEL, files=[f"f{i}" for i in range(12)])
        self.assertIsNotNone(review_dispatch.stale_review_reason(result, judged_head=HEAD, reviewer_model=WEAK_MODEL))
        strong = self._result(model=STRONG_MODEL)
        self.assertIsNone(review_dispatch.stale_review_reason(strong, judged_head=HEAD, reviewer_model=STRONG_MODEL))

    async def test_the_rows_own_reviewer_record_never_speaks_for_the_review_child(self):
        """Live 2026-11-11: the row's result.reviewer is the AUTHOR loop's reviewer (38 of 40 rows named a
        different model than the review child). A strong author-loop reviewer must not hide a weak review."""
        await self._job(result=self._result(model=STRONG_MODEL, files=[f"f{i}" for i in range(12)]))
        await self._child(model=WEAK_MODEL)

        out = await self._submit()

        self.assertEqual(len(await self._children()), 2, "the weak review child still owes the strong review")
        self.assertTrue(out["review_job_id"])


if __name__ == "__main__":
    unittest.main()
