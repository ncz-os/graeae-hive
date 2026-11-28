"""The engine gate's expected head against the head the control plane judges a row at (lane B round 5, 2026-11-14).

Lane B rolled stage 1 back after six ``stale_head`` refusals on 2026-11-14 ~08:40Z. Every envelope head in them was the
CURRENT ARGONAS tip of the row's branch; the gate expected another head. The bus reads its expected head from the control
plane's facts (``review_dispatch.judged_head_of_row``: ``hive.cp.heads.judged_head`` of ``lifecycle.inputs_json``), and the
backfill rewrote those facts on every tick: the branch tip when the ancestry check had answered, the row's FIRST push on
the ticks where the per-tick check budget left it unknown (the reviewer's own decision log shows ``delivered_head``
flipping tip -> first push -> tip). A review that finished on a "first push" tick was refused though the control plane judged
the same row at the tip a tick earlier and a tick later.

These tests run the real path: ``runner.backfill_lifecycle`` writes the facts (with a programmable port answer per tick),
the bus reads them from the same store, and ``review_dispatch.reconcile_review_parent`` screens a signed review against
them. The shas are the live ones.
"""

from __future__ import annotations

import contextlib
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))
os.environ.setdefault("HIVE_BACKEND", "sqlite")

import engine_acceptance_fixtures as fx  # noqa: E402

import agent_bus  # noqa: E402
import hive.cp.store as cp_store  # noqa: E402
from hive import review_verdict  # noqa: E402
from hive.bus.domain import review_dispatch  # noqa: E402
from hive.cp import heads, runner  # noqa: E402
from hive.cp.merge_lanes import Lane  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

CHECK = review_verdict.GATE_CHECK_FIELD
MODEL = "cerberus-reviewer"
T0 = 1_794_645_000.0  # ~08:30Z on 2026-11-14

#: (parent id, repo, branch, first push (the row's own result head), branch tip (the envelope head))
FP1 = (
    "01a1ca38-74e7",
    "graeae-hive",
    "hv/mimo-claim-probe-20261108",
    "669754a8751fc24babe60b59fd387843b56150c1",
    "1a7fa5cf67f83602df6d77aac3f05a5907932a5b",
)
FP2 = (
    "01a1cbb0-0885",
    "graeae-hive",
    "freebuff/FB902-20261107",
    "29e42813becb041a8fe3332db68232e6c5a537c4",
    "5b3d5ebbccc1fcbe44a4c239c66b7d53fae65991",
)
FP3 = (
    "01a1c0ca-8949",
    "graeae-hive",
    "hv/bl-ct-doctor-proactive-20261107",
    "323e628e20a8d0c21200219dec9ac6f9344c65d5",
    "e171c7a24920f7780626e871fedb1e6cfd13fcde",
)
ROW_C = (
    "01a1c61d-c56d",
    "graeae-hive",
    "hv/bl-ct-live-status-20261107",
    "daaa599eab17f205de1563357913a460b9982dbe",
    "7ecef0057db9d1b19626b241f39df5c9bfe1435a",
)
ZEROCLAW = (
    "01a1b84d-9776",
    "zeroclaw",
    "hv/bl-zc-02-20261107",
    "d7bdd1f2f87d8ed06412849e26c283d989d57daf",
    "2e8cb45d56c2cfad1053a36b8af68533583b63cd",
)
OLD = "a" * 40  # an older head some signed review was minted for


class HeadsBase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        base = Path(self.tmp.name)
        self.repo = SqliteHiveRepository(str(base / "bus.db"))
        await self.repo.init(agent_bus.SCHEMA)
        self.cp_db = str(base / "cp.db")
        async with runner.sqlite_connection(self.cp_db) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
        keys = base / "keys"
        keys.mkdir()
        (keys / f"{fx.HOST}.key").write_bytes(fx.TEST_KEY)
        (keys / f"{fx.HOST}.key").chmod(0o600)
        env = mock.patch.dict(
            os.environ,
            {
                "HIVE_ENGINE_GATE": "enforce",
                "HIVE_ENGINE_KEYS_DIR": str(keys),
                "HIVE_ENGINE_GATE_STATS": str(base / "gate.json"),
            },
        )
        env.start()
        self.addCleanup(env.stop)
        db_path = self.cp_db

        @contextlib.asynccontextmanager
        async def _cp_connection(environ=None, **_kw):
            async with runner.sqlite_connection(db_path) as conn:
                yield conn

        original = cp_store.cp_connection
        cp_store.cp_connection = _cp_connection
        self.addCleanup(lambda: setattr(cp_store, "cp_connection", original))
        #: the port's answer per tick, ``{(repo, branch, target): (unmerged, tip)}``; a missing key is UNKNOWN
        self.port: dict = {}

        async def _lanes(_conn):
            return {name: Lane(name=name, target="main", targets=("main",)) for name in ("graeae-hive", "zeroclaw")}

        for patcher in (
            mock.patch.object(runner, "_load_lanes", _lanes),
            mock.patch.object(
                runner,
                "_delivered_unmerged_sync",
                lambda checks, _now: {k: self.port[k] for k in checks if k in self.port},
            ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    # ---- the control plane -------------------------------------------------------------------------------------

    def bus_row(self, fixture, *, extra_rows=()):
        pid, repo, branch, first, _tip = fixture
        return {
            "id": pid,
            "job_id": pid,
            "status": "needs-review",
            "kind": "build:zeroclaw",
            "repo": repo,
            "head_branch": branch,
            "base_branch": "main",
            "started_at": 100.0,
            "result": {"head_sha": first, "remote_sha": first, "commits": [first]},
        }

    async def tick(self, fixture, now, *, answer, rows=None):
        """One CP backfill tick over the row; ``answer`` is the port's reply (``None`` = unknown)."""
        _pid, repo, branch, _first, tip = fixture
        key = (repo, branch, "main")
        self.port.clear()
        if answer is not None:
            self.port[key] = answer
        async with runner.sqlite_connection(self.cp_db) as conn:
            counts = await runner.backfill_lifecycle(
                conn, rows if rows is not None else [self.bus_row(fixture)], now=now
            )
            await conn.commit()
        return counts

    async def facts(self, fixture):
        async with runner.sqlite_connection(self.cp_db) as conn:
            rows = await runner.lifecycle_rows(conn)
        return next(r for r in rows if r["job_id"] == fixture[0])

    # ---- the bus ----------------------------------------------------------------------------------------------

    async def insert_review(
        self,
        fixture,
        *,
        envelope_head,
        claimed_at,
        claim_head=None,
        signed=True,
        model=MODEL,
        claimed_by="urn:agent:zeroclaw:ultra:abc",
        parent_extra=None,
        claim_model=None,
        envelope_job_id=None,
        envelope_repo=None,
        child_repo=None,
        claim_verdict="approve",
    ):
        pid, repo, branch, first, _tip = fixture
        child_id = f"child-{pid}"
        parent_result = {
            "head_sha": first,
            "commits": [first],
            "files_changed": ["x.py"],
            "worktree_clean": True,
            "auto_review_job_id": child_id,
            **(parent_extra or {}),
        }
        result = {
            "reviewer": {"verdict": claim_verdict, "model": claim_model or model},
            "head_sha": claim_head or envelope_head,
            "base_sha": claim_head or envelope_head,
            "remote_verified": True,
            "remote_sha": claim_head or envelope_head,
            "loop_result": {"teardown": {"final_verdict": "approve"}},
            "review_direct": True,
        }
        if signed:
            result["review_envelope"] = fx.mint_review_envelope(
                head=envelope_head,
                model=model,
                job_id=envelope_job_id or child_id,
                repo=envelope_repo or fx.REPO,
            )
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, head_branch, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    pid,
                    "urn:s",
                    "build:zeroclaw",
                    "needs-review",
                    100.0,
                    "qwen38",
                    repo,
                    branch,
                    json.dumps(parent_result),
                ),
            )
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, claimed_at, claimed_by, result,"
                " repo) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    child_id,
                    "urn:s",
                    pid,
                    "review:build:zeroclaw",
                    "done",
                    claimed_at - 5,
                    claimed_at,
                    claimed_by,
                    json.dumps(result),
                    child_repo,
                ),
            )
            await tx.commit()
        return child_id

    async def reconcile(self, child_id):
        async with self.repo.connection() as tx:
            await review_dispatch.reconcile_review_parent(tx, self.repo, child_id, now=time.time())
            await tx.commit()
        return await self.rows(child_id)

    async def rows(self, child_id):
        async with self.repo.connection() as tx:
            _total, jobs = await self.repo.list_jobs(tx, limit=100)
        by_id = {j["id"]: j for j in jobs}

        def res(job):
            raw = job["result"]
            return json.loads(raw) if isinstance(raw, str) else dict(raw or {})

        child = by_id[child_id]
        parent = by_id[child["parent_job_id"]]
        return {"parent": parent, "parent_result": res(parent), "child": child, "child_result": res(child)}

    async def persisted_check(self, child_id):
        out = await self.rows(child_id)
        return out["child_result"].get(CHECK) or out["parent_result"].get(CHECK) or {}

    def cp_view(self, rows):
        """What the control plane reads back from the child row the bus left (the quorum / marker / facts)."""
        from hive.cp import runner as r

        parent = {**rows["parent"], "result": rows["parent_result"]}
        child = {**rows["child"], "result": rows["child_result"]}
        facts = r.child_review_facts(parent, child)
        return {
            "marker": r.child_review_marker(parent, child, delivered=getattr(self, "judged", None)),
            "models": r.approve_models_at_head(parent, [child], head=getattr(self, "judged", None) or ""),
            "verdict_head": facts.get("verdict_head"),
        }


# ---------------------------------------------------------------------------------------------------------------------


class FlappingFactsTests(HeadsBase):
    """The live pattern: the control plane judged the tip, then a tick with an unknown check, then the review finished."""

    async def _flap(self, fixture):
        _pid, _repo, _branch, _first, tip = fixture
        await self.tick(fixture, T0, answer=(True, tip))  # tick 1: the ancestry check answered: judged at the tip
        await self.tick(fixture, T0 + 120, answer=None)  # tick 2: per-tick budget spent: UNKNOWN
        return await self.facts(fixture)

    async def test_the_three_false_positives_are_accepted(self):
        for fixture in (FP1, FP2, FP3):
            with self.subTest(parent=fixture[0]):
                tip = fixture[4]
                facts = await self._flap(fixture)
                # the facts keep the tip through the unknown tick (before the fix they fell back to the first push)
                self.assertEqual((heads.judged_head(facts), facts["head_sha"], facts["judged_tip"]), (tip, tip, tip))
                self.assertEqual(facts["tip_state"], "carried")
                # the review claimed its clone AFTER tick 1 and BEFORE tick 2: the facts are fresher than the claim
                child = await self.insert_review(fixture, envelope_head=tip, claimed_at=T0 + 60)
                rows = await self.reconcile(child)
                check = rows["child_result"][CHECK]
                self.assertEqual((check["valid"], check["class"], check["enforced"]), (True, "ok", True))
                self.assertEqual(check["expected_head"], tip)
                self.assertEqual(rows["parent"]["status"], "done")  # the approve at the judged head completes the row

    async def test_a_head_that_is_neither_the_judged_one_nor_the_tip_is_refused(self):
        tip = FP1[4]
        await self._flap(FP1)
        child = await self.insert_review(
            FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=tip
        )  # facts fresher than the clone
        check = (await self.reconcile(child))["child_result"][CHECK]
        # an old signed head under an unsigned claim of the judged head: the replay the gate exists to refuse
        self.assertEqual((check["class"], check["enforced"], check["valid"]), ("stale_head", True, False))

    async def test_the_carry_is_dropped_by_a_definite_answer(self):
        await self._flap(FP1)
        await self.tick(FP1, T0 + 240, answer=(False, ""))  # merged: the branch is in the target
        facts = await self.facts(FP1)
        self.assertNotIn("judged_tip", facts)
        self.assertEqual(heads.judged_head(facts), FP1[3])

    async def test_the_carry_needs_a_previous_tip(self):
        await self.tick(FP1, T0, answer=None)  # never known
        facts = await self.facts(FP1)
        self.assertEqual((heads.judged_head(facts), facts["tip_state"]), (FP1[3], "unknown"))
        self.assertNotIn("judged_tip", facts)

    async def test_a_previous_tip_that_is_not_a_commit_id_is_never_carried(self):
        await self.tick(FP1, T0, answer=None)
        async with runner.sqlite_connection(self.cp_db) as conn:
            cursor = await conn.execute("SELECT inputs_json FROM lifecycle WHERE job_id=?", (FP1[0],))
            facts = json.loads((await cursor.fetchone())[0])
            facts["judged_tip"] = "not-a-commit"
            await conn.execute("UPDATE lifecycle SET inputs_json=? WHERE job_id=?", (json.dumps(facts), FP1[0]))
            await conn.commit()
        await self.tick(FP1, T0 + 120, answer=None)
        facts = await self.facts(FP1)
        self.assertEqual((heads.judged_head(facts), facts["tip_state"]), (FP1[3], "unknown"))
        self.assertNotIn("judged_tip", facts)

    async def test_only_the_newest_row_of_the_branch_carries_the_tip(self):
        tip = FP1[4]
        await self.tick(FP1, T0, answer=(True, tip))
        newer = {**self.bus_row(FP1), "id": "zzz-newer", "job_id": "zzz-newer"}
        await self.tick(FP1, T0 + 120, answer=None, rows=[self.bus_row(FP1), newer])
        facts = await self.facts(FP1)  # not the newest done row any more: it is judged at its own head again
        self.assertNotIn("judged_tip", facts)
        self.assertEqual(heads.judged_head(facts), FP1[3])


class RefusedWhenTheControlPlaneJudgesAnotherHeadTests(HeadsBase):
    """Lane B's two "true" mismatches: the control plane never established the tip, and its facts are fresher than the review."""

    async def test_row_c_is_refused_when_the_facts_never_saw_the_tip(self):
        pid, _repo, _branch, first, tip = ROW_C
        await self.tick(ROW_C, T0, answer=None)
        await self.tick(ROW_C, T0 + 120, answer=None)
        facts = await self.facts(ROW_C)
        self.assertEqual(heads.judged_head(facts), first)  # judged at daaa599e
        child = await self.insert_review(ROW_C, envelope_head=tip, claimed_at=T0 + 60)  # envelope 7ecef005
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"], check["valid"]), ("stale_head", True, False))
        self.assertEqual((check["envelope_head"], check["expected_head"]), (tip, first))
        self.assertEqual(rows["parent"]["status"], "needs-review")
        self.assertEqual(rows["parent_result"]["review_evidence"]["reason"], review_dispatch.STALE_ENGINE_REVIEW)

    async def test_the_zeroclaw_parent_is_refused_when_it_is_judged_at_its_own_head(self):
        pid, _repo, _branch, first, tip = ZEROCLAW
        # the row is no longer the newest of its branch (a newer sibling carries the tip): judged at d7bdd1f2
        newer = {**self.bus_row(ZEROCLAW), "id": "01a1c999-newer", "job_id": "01a1c999-newer", "status": "done"}
        for now in (T0, T0 + 120):
            await self.tick(ZEROCLAW, now, answer=(True, tip), rows=[self.bus_row(ZEROCLAW), newer])
        facts = await self.facts(ZEROCLAW)
        self.assertEqual(heads.judged_head(facts), first)
        child = await self.insert_review(ZEROCLAW, envelope_head=tip, claimed_at=T0 + 60)  # envelope 2e8cb45d
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"], check["valid"]), ("stale_head", True, False))
        self.assertEqual((check["envelope_head"], check["expected_head"]), (tip, first))
        self.assertEqual(rows["parent"]["status"], "needs-review")

    async def test_the_same_envelope_is_accepted_once_the_facts_judge_the_tip(self):
        pid, _repo, _branch, first, tip = ZEROCLAW
        await self.tick(ZEROCLAW, T0, answer=(True, tip))  # the row IS the newest: judged at the tip
        child = await self.insert_review(ZEROCLAW, envelope_head=tip, claimed_at=T0 + 60)
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["valid"], check["enforced"]), (True, True))


class StaleExpectedHeadWindowTests(HeadsBase):
    """A review that arrives before the control plane's facts caught up with the branch is not refused for good."""

    async def test_a_review_inside_the_window_is_pending_not_refused_and_is_judged_after_the_refresh(self):
        pid, _repo, _branch, first, tip = FP1
        await self.tick(FP1, T0, answer=None)  # the facts judge the first push; they were written at T0
        child = await self.insert_review(FP1, envelope_head=tip, claimed_at=T0 + 30)  # the review cloned AFTER that
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        # not refused: pending on a facts source older than the clone
        self.assertEqual((check["class"], check["pending"], check["enforced"]), ("stale_head", True, False))
        self.assertEqual(check["exempt"], "head_source_older")
        self.assertIs(review_verdict.gate_refusal(rows["child_result"]), None)
        # the bus never completes the row from this review: the verdict head is the SIGNED head (the tip), the row is
        # judged at the first push, so the existing approved-but-different-head path holds it for a person
        self.assertEqual(rows["parent"]["status"], "needs-review")
        evidence = rows["parent_result"]["review_evidence"]
        self.assertEqual(evidence["reviewed_head"], tip)
        self.assertEqual(evidence["delivered_head"], first)
        self.assertIsNot(evidence.get("head_matches"), True)
        # the control plane, before its refresh: judged at the first push, the signed head names the tip: not counted
        self.judged = first
        view = self.cp_view(rows)
        self.assertEqual((view["marker"], view["models"], view["verdict_head"]), (None, [], tip))
        # the next tick sees the tip: the SAME child now counts, at its signed head (re-evaluated after the refresh)
        await self.tick(FP1, T0 + 120, answer=(True, tip))
        self.judged = tip
        view = self.cp_view(rows)
        self.assertEqual((view["marker"], view["models"]), ("approved_mergeable", [MODEL]))

    async def test_a_replayed_old_envelope_inside_the_window_never_counts_or_completes(self):
        pid, _repo, _branch, first, tip = FP1
        await self.tick(FP1, T0, answer=None)
        # a signed review of an OLD head under an unsigned claim of the judged head
        child = await self.insert_review(FP1, envelope_head=OLD, claimed_at=T0 + 30, claim_head=first)
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["pending"], check["envelope_head"]), (True, OLD))
        self.assertEqual(
            rows["parent"]["status"], "needs-review"
        )  # the unsigned claim of ``first`` did NOT complete it
        await self.tick(FP1, T0 + 120, answer=(True, tip))
        for judged in (first, tip):
            self.judged = judged
            view = self.cp_view(rows)
            self.assertEqual((view["marker"], view["models"]), (None, []), judged)

    async def test_the_window_never_applies_to_the_unsigned_or_family_classes(self):
        await self.tick(FP1, T0, answer=None)
        unsigned = await self.insert_review(FP1, envelope_head=FP1[4], claimed_at=T0 + 30, signed=False)
        check = (await self.reconcile(unsigned))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("no_envelope", True))
        self.assertNotIn("pending", check)

    async def test_the_window_never_applies_to_a_bad_signature_or_a_family_refusal(self):
        await self.tick(FP2, T0, answer=None)
        tip = FP2[4]
        author = await self.insert_review(
            FP2, envelope_head=FP2[3], claimed_at=T0 + 30, model="qwen38", parent_extra={"author_model": "qwen38"}
        )
        check = (await self.reconcile(author))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("family", True))
        # a bad signature on a tip head is a bad signature, not a pending stale review
        await self.tick(FP3, T0, answer=None)
        forged = await self.insert_review(FP3, envelope_head=FP3[4], claimed_at=T0 + 30)
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT result FROM jobs WHERE id=?", (forged,)) as cur:
                raw = json.loads((await cur.fetchone())[0])
            raw["review_envelope"]["sections"]["verdict"]["model"] = "other-model"  # tampered after signing
            await tx.execute("UPDATE jobs SET result=? WHERE id=?", (json.dumps(raw), forged))
            await tx.commit()
        check = (await self.reconcile(forged))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("bad_signature", True))
        self.assertIsNotNone(tip)

    async def test_facts_fresher_than_the_clone_refuse_exactly_as_before(self):
        pid, _repo, _branch, first, tip = FP1
        await self.tick(FP1, T0, answer=None)
        child = await self.insert_review(
            FP1, envelope_head=tip, claimed_at=T0 - 30
        )  # cloned BEFORE the facts were written
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"], check["valid"]), ("stale_head", True, False))
        self.assertNotIn("pending", check)

    async def test_no_facts_keeps_the_default_a_stale_review_is_refused(self):
        pid, repo, branch, first, tip = FP1
        child = await self.insert_review(FP1, envelope_head=tip, claimed_at=T0 + 30)  # nothing was ever backfilled
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("stale_head", True))

    async def test_the_tip_read_time_decides_when_the_facts_carry_one(self):
        pid, _repo, _branch, first, tip = FP1
        await self.tick(FP1, T0, answer=(True, tip))  # facts at T0 judge the tip, read at T0
        facts = await self.facts(FP1)
        self.assertEqual(facts["tip_checked_at"], T0)
        # an unknown tick at T0+600 refreshes updated_at but the tip knowledge is still the one from T0
        await self.tick(FP1, T0 + 600, answer=None)
        self.assertEqual((await self.facts(FP1))["tip_checked_at"], T0)
        self.assertTrue(
            review_dispatch.head_source_older_than({"tip_checked_at": T0, "updated_at": T0 + 600}, T0 + 300)
        )
        self.assertFalse(review_dispatch.head_source_older_than({"tip_checked_at": T0, "updated_at": T0 + 600}, T0 - 1))
        self.assertFalse(review_dispatch.head_source_older_than({}, T0))
        self.assertFalse(review_dispatch.head_source_older_than({"updated_at": T0}, None))
        self.assertFalse(review_dispatch.head_source_older_than({"updated_at": T0}, 0))

    async def test_off_and_dry_run_never_read_the_facts_for_the_window(self):
        for mode, fixture in (("off", FP1), ("dry_run", FP2)):
            with self.subTest(mode=mode):
                await self.tick(fixture, T0, answer=None)
                child = await self.insert_review(fixture, envelope_head=fixture[4], claimed_at=T0 + 30)
                probe = mock.AsyncMock(side_effect=AssertionError("the window read the facts"))
                with (
                    mock.patch.dict(os.environ, {"HIVE_ENGINE_GATE": mode}),
                    mock.patch.object(review_dispatch, "judged_facts_of_row", probe),
                ):
                    rows = await self.reconcile(child)
                probe.assert_not_called()
                self.assertNotIn("pending", rows["child_result"].get(CHECK, {}))


class PendingNeedsEveryOtherCheckTests(HeadsBase):
    """Round 6: a stale head is decided LAST. Binding, version, model and family are evaluated as if the head matched."""

    async def _window(self, fixture=FP1):
        await self.tick(fixture, T0, answer=None)  # facts written at T0; the review below claims its clone after that

    async def test_an_envelope_minted_for_another_job_is_refused_even_in_the_window(self):
        await self._window()
        control = await self.insert_review(FP1, envelope_head=FP1[3], claimed_at=T0 + 30, envelope_job_id="another-job")
        check = (await self.reconcile(control))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("binding", True))  # the control: a matching head
        self.assertNotIn("pending", check)

    async def test_probe_1_another_job_and_repo_at_the_tip_is_refused_and_never_counts(self):
        await self._window()
        child = await self.insert_review(
            FP1,
            envelope_head=FP1[4],
            claimed_at=T0 + 30,
            envelope_job_id="another-job",
            envelope_repo="riskyeats",
            child_repo="graeae-hive",
        )
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"], check["valid"]), ("binding", True, False))
        self.assertNotIn("pending", check)
        await self.tick(FP1, T0 + 120, answer=(True, FP1[4]))  # the CP refreshes to the tip
        self.judged = FP1[4]
        view = self.cp_view(rows)
        self.assertEqual((view["marker"], view["models"]), (None, []))

    async def test_a_repo_mismatch_is_refused_in_the_window(self):
        await self._window()
        child = await self.insert_review(
            FP1, envelope_head=FP1[4], claimed_at=T0 + 30, envelope_repo="riskyeats", child_repo="graeae-hive"
        )
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("binding", True))

    async def test_probe_2_an_author_family_model_is_refused_in_the_window_whatever_the_claim(self):
        await self._window()
        child = await self.insert_review(
            FP1,
            envelope_head=FP1[4],
            claimed_at=T0 + 30,
            model="qwen38",
            claim_model="deepseek-flash",
            parent_extra={"author_model": "qwen38"},
        )
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"], check["family_checked"]), ("family", True, True))
        await self.tick(FP1, T0 + 120, answer=(True, FP1[4]))
        self.judged = FP1[4]
        view = self.cp_view(rows)
        self.assertEqual((view["marker"], view["models"]), (None, []))

    async def test_probe_3_a_signed_review_naming_no_model_is_refused_in_the_window(self):
        await self._window()
        child = await self.insert_review(
            FP1, envelope_head=FP1[4], claimed_at=T0 + 30, model="", claim_model="deepseek-flash"
        )
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("no_model", True))

    async def test_an_engine_version_below_the_floor_is_refused_in_the_window(self):
        await self._window()
        child = await self.insert_review(FP1, envelope_head=FP1[4], claimed_at=T0 + 30)
        with mock.patch.dict(os.environ, {"HIVE_ENGINE_MIN_VERSION": "99.0.0"}):
            check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("engine_version", True))

    async def test_a_verdict_contradiction_is_refused_in_the_window(self):
        await self._window()
        child = await self.insert_review(FP1, envelope_head=FP1[4], claimed_at=T0 + 30, claim_verdict="request_changes")
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("verdict_disagreement", True))

    async def test_a_pending_check_carries_the_signed_model_and_the_cp_counts_that_one(self):
        await self._window()
        child = await self.insert_review(
            FP1, envelope_head=FP1[4], claimed_at=T0 + 30, model=MODEL, claim_model="deepseek-flash"
        )
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["class"], check["pending"], check["model"]), ("stale_head", True, MODEL))
        self.assertEqual(review_verdict.gate_signed_model(rows["child_result"], {"HIVE_ENGINE_GATE": "enforce"}), MODEL)
        await self.tick(FP1, T0 + 120, answer=(True, FP1[4]))
        self.judged = FP1[4]
        view = self.cp_view(rows)
        self.assertEqual((view["marker"], view["models"]), ("approved_mergeable", [MODEL]))  # not deepseek-flash

    async def test_a_stale_head_that_also_fails_another_check_is_refused_with_that_class(self):
        # facts fresher than the clone: no window at all; the family refusal still wins over the stale head
        await self.tick(FP1, T0, answer=None)
        child = await self.insert_review(
            FP1, envelope_head=FP1[4], claimed_at=T0 - 5, model="qwen38", parent_extra={"author_model": "qwen38"}
        )
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("family", True))
        self.assertIs(check.get("stale_head_also"), True)
        self.assertNotIn("pending", check)


class CarryCapTests(HeadsBase):
    """Round 6: the sticky tip has an expiry; a row past it is held, surfaced and never judged at the old tip."""

    async def test_the_carry_holds_up_to_the_cap_and_surfaces_its_age(self):
        tip = ZEROCLAW[4]
        await self.tick(ZEROCLAW, T0, answer=(True, tip))
        for step in (120, 600, 1200, 1800):  # unknown ticks, the last exactly at the cap
            counts = await self.tick(ZEROCLAW, T0 + step, answer=None)
            facts = await self.facts(ZEROCLAW)
            self.assertEqual((heads.judged_head(facts), facts["tip_state"]), (tip, "carried"), step)
            self.assertEqual(facts["tip_carry_age_s"], float(step))
            self.assertEqual(facts["tip_checked_at"], T0)
            self.assertEqual(counts.get("tip_carried"), 1)
        self.assertNotIn("tip_carry_expired", facts)

    async def test_past_the_cap_the_row_drops_to_its_own_head_and_is_surfaced(self):
        tip = ZEROCLAW[4]
        await self.tick(ZEROCLAW, T0, answer=(True, tip))
        counts = await self.tick(ZEROCLAW, T0 + 1801, answer=None)
        facts = await self.facts(ZEROCLAW)
        self.assertEqual((heads.judged_head(facts), facts["tip_state"]), (ZEROCLAW[3], "unknown"))
        self.assertIs(facts.get("tip_carry_expired"), True)
        self.assertNotIn("judged_tip", facts)
        self.assertEqual((counts.get("tip_carry_expired"), counts.get("tip_carried")), (1, None))
        # nothing is carried afterwards: the held row stays at its own head until the check answers
        await self.tick(ZEROCLAW, T0 + 1900, answer=None)
        facts = await self.facts(ZEROCLAW)
        self.assertEqual((heads.judged_head(facts), facts["tip_state"]), (ZEROCLAW[3], "unknown"))
        self.assertNotIn("tip_carry_expired", facts)
        await self.tick(ZEROCLAW, T0 + 2000, answer=(True, tip))  # the check answers: judged at the tip again
        self.assertEqual(heads.judged_head(await self.facts(ZEROCLAW)), tip)

    async def test_a_carry_with_no_read_time_is_not_trusted(self):
        tip = ZEROCLAW[4]
        await self.tick(ZEROCLAW, T0, answer=(True, tip))
        async with runner.sqlite_connection(self.cp_db) as conn:
            cursor = await conn.execute("SELECT inputs_json FROM lifecycle WHERE job_id=?", (ZEROCLAW[0],))
            facts = json.loads((await cursor.fetchone())[0])
            facts.pop("tip_checked_at")
            await conn.execute("UPDATE lifecycle SET inputs_json=? WHERE job_id=?", (json.dumps(facts), ZEROCLAW[0]))
            await conn.commit()
        await self.tick(ZEROCLAW, T0 + 60, answer=None)
        facts = await self.facts(ZEROCLAW)
        self.assertEqual((heads.judged_head(facts), facts["tip_state"]), (ZEROCLAW[3], "unknown"))

    async def test_the_zeroclaw_carry_case_ends_in_an_accepted_review(self):
        # the newest (only) row of the branch: judged at the tip, the check unknown for N ticks inside the cap, then answered
        pid, _repo, _branch, first, tip = ZEROCLAW
        await self.tick(ZEROCLAW, T0, answer=(True, tip))
        for step in (120, 240, 360, 480):
            await self.tick(ZEROCLAW, T0 + step, answer=None)
        facts = await self.facts(ZEROCLAW)
        self.assertEqual((heads.judged_head(facts), facts["tip_state"]), (tip, "carried"))
        child = await self.insert_review(
            ZEROCLAW, envelope_head=tip, claimed_at=T0 + 300
        )  # facts fresher than the clone
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["valid"], check["enforced"], check["expected_head"]), (True, True, tip))
        await self.tick(ZEROCLAW, T0 + 600, answer=(True, tip))
        self.assertEqual((await self.facts(ZEROCLAW))["tip_state"], "applied")

    async def test_a_force_push_inside_the_carry_is_never_judged_at_the_old_tip(self):
        pid, _repo, _branch, first, tip = ZEROCLAW
        new_tip = "9" * 40  # the branch was force-pushed; the check cannot answer
        await self.tick(ZEROCLAW, T0, answer=(True, tip))
        await self.tick(ZEROCLAW, T0 + 600, answer=None)
        child = await self.insert_review(ZEROCLAW, envelope_head=new_tip, claimed_at=T0 + 700)
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["pending"], check["class"], check["envelope_head"]), (True, "stale_head", new_tip))
        # the CP judges the carried old tip: the review of the NEW tip never counts at it
        self.judged = tip
        self.assertEqual(self.cp_view(rows)["models"], [])
        # past the cap the old tip is gone and the row is held at its own head: still nothing counts
        await self.tick(ZEROCLAW, T0 + 2000, answer=None)
        facts = await self.facts(ZEROCLAW)
        self.assertEqual(heads.judged_head(facts), first)
        for judged in (tip, first):
            self.judged = judged
            self.assertEqual(self.cp_view(rows)["models"], [], judged)
        # the row can be judged at the new tip once the check answers with it
        await self.tick(ZEROCLAW, T0 + 2100, answer=(True, new_tip))
        self.judged = new_tip
        self.assertEqual(self.cp_view(rows)["models"], [MODEL])


class PendingChildDispatchTests(HeadsBase):
    """Round 6: a pending child is the row's review in waiting: no re-ask inside the window, typed evidence past it."""

    async def _pending(self):
        await self.tick(FP1, T0, answer=None)
        child = await self.insert_review(FP1, envelope_head=FP1[4], claimed_at=T0 + 30)
        rows = await self.reconcile(child)
        self.assertTrue(rows["child_result"][CHECK]["pending"])
        return child, rows["child_result"][CHECK]["checked_at"]

    async def _dispatch(self, now):
        async with self.repo.connection() as tx:
            out = await review_dispatch.dispatch_needs_review(tx, self.repo, FP1[0], now=now, judged_head=FP1[3])
            await tx.commit()
        return out

    async def _children(self):
        async with self.repo.connection() as tx:
            _total, jobs = await self.repo.list_jobs(tx, parent_job_id=FP1[0], limit=100)
        return jobs

    async def test_no_re_ask_while_a_pending_child_is_inside_the_window(self):
        child, checked = await self._pending()
        out = await self._dispatch(checked + 60)
        self.assertEqual(out, child)  # the pending child IS the review in waiting
        self.assertEqual(len(await self._children()), 1)
        parent = (await self.rows(child))["parent_result"]
        self.assertNotIn("review_gate_pending_stale", parent)

    async def test_past_the_window_the_row_is_stamped_with_typed_evidence_and_asked_again(self):
        child, checked = await self._pending()
        out = await self._dispatch(checked + review_dispatch.PENDING_WINDOW_S + 60)
        self.assertTrue(out)
        self.assertNotEqual(out, child)
        self.assertEqual(len(await self._children()), 2)
        evidence = (await self.rows(child))["parent_result"]["review_gate_pending_stale"]
        self.assertEqual((evidence["child"], evidence["signed_head"], evidence["judged_head"]), (child, FP1[4], FP1[3]))
        self.assertEqual(evidence["reason"], review_dispatch.GATE_PENDING_STALE_REASON)

    async def test_the_evidence_is_recorded_even_when_the_dispatch_then_asks_nothing(self):
        child, checked = await self._pending()
        with mock.patch.object(review_dispatch, "MAX_REVIEWS_PER_ROW", 1):
            out = await self._dispatch(checked + review_dispatch.PENDING_WINDOW_S + 60)
        self.assertIsNone(out)  # the row cap: no new child
        self.assertEqual(len(await self._children()), 1)
        evidence = (await self.rows(child))["parent_result"]["review_gate_pending_stale"]
        self.assertEqual(evidence["child"], child)

    async def test_only_a_done_child_with_a_bus_pending_check_is_pending(self):
        child, checked = await self._pending()
        row = (await self.rows(child))["child"]
        for status in ("cancelled", "running", "needs-review", "failed"):
            self.assertEqual(
                review_dispatch.pending_gate_children([{**row, "status": status}], checked + 1),
                {"live": [], "stale": []},
                status,
            )
        result = review_dispatch._result(row["result"])
        for name, patch in (
            ("class", {"class": "binding"}),
            ("enforced", {"enforced": True}),
            ("unsigned", {"signed": False}),
            ("not pending", {"pending": False}),
        ):
            forged = {**row, "result": {**result, CHECK: {**result[CHECK], **patch}}}
            self.assertEqual(
                review_dispatch.pending_gate_children([forged], checked + 1), {"live": [], "stale": []}, name
            )

    async def test_the_admin_review_path_answers_review_exists_for_a_live_pending_child(self):
        from fastapi import HTTPException

        from hive.bus.routers import admin as admin_router

        child, checked = await self._pending()
        request = agent_bus.ReviewRequest(job_id=FP1[0], reviewer_route=MODEL, reason="head_match")
        with (
            mock.patch.object(admin_router, "hive_repo", lambda: self.repo),
            mock.patch.object(admin_router.time, "time", lambda: checked + 60),
        ):
            with self.assertRaises(HTTPException) as caught:
                await admin_router.admin_submit_review(request, actor="urn:agent:opencode:operator:1")
        self.assertEqual((caught.exception.status_code, caught.exception.detail), (409, "review_exists"))

    async def test_pending_children_are_only_read_by_an_enforcing_bus(self):
        child, checked = await self._pending()
        rows = await self.rows(child)
        with mock.patch.dict(os.environ, {"HIVE_ENGINE_GATE": "dry_run"}):
            self.assertEqual(
                review_dispatch.pending_gate_children([rows["child"]], checked + 1), {"live": [], "stale": []}
            )
        live = review_dispatch.pending_gate_children([rows["child"]], checked + 1)
        self.assertEqual([c["id"] for c in live["live"]], [child])
        self.assertEqual(
            review_dispatch.pending_gate_children([rows["child"]], checked + 99999)["stale"][0]["id"], child
        )


class StageOneStaleAlsoTests(HeadsBase):
    """Round 7: with ``HIVE_ENGINE_GATE_ENFORCE_CLASSES=stale_head`` a stale review that fails another check is still refused."""

    async def asyncSetUp(self):
        await super().asyncSetUp()
        env = mock.patch.dict(os.environ, {"HIVE_ENGINE_GATE_ENFORCE_CLASSES": "stale_head"})
        env.start()
        self.addCleanup(env.stop)
        await self.tick(FP1, T0, answer=None)  # judged at the first push; facts fresher than the clones below

    async def refused_not_counted(self, child, expect_class):
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"], check["valid"]), (expect_class, True, False), check)
        self.assertIs(check.get("stale_head_also"), True)
        self.assertEqual(
            rows["parent"]["status"], "needs-review", "the unsigned claim of the judged head completed the row"
        )
        # nothing is read from the refused check, and the control plane counts nothing at either head
        self.assertEqual(review_verdict.gate_signed_head(rows["child_result"], {"HIVE_ENGINE_GATE": "enforce"}), "")
        self.assertEqual(review_verdict.gate_signed_model(rows["child_result"], {"HIVE_ENGINE_GATE": "enforce"}), "")
        for judged in (FP1[3], FP1[4], OLD):
            self.judged = judged
            view = self.cp_view(rows)
            self.assertEqual((view["marker"], view["models"]), (None, []), judged)
        return rows

    async def test_s1a_an_old_envelope_minted_for_another_job_is_refused(self):
        child = await self.insert_review(
            FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3], envelope_job_id="another-job"
        )
        await self.refused_not_counted(child, "binding")

    async def test_s1b_the_control_is_a_plain_stale_head(self):
        child = await self.insert_review(FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3])
        rows = await self.reconcile(child)
        check = rows["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("stale_head", True))
        self.assertNotIn("stale_head_also", check)
        self.assertEqual(rows["parent"]["status"], "needs-review")

    async def test_s1c_an_old_envelope_of_the_author_family_is_refused(self):
        child = await self.insert_review(
            FP1,
            envelope_head=OLD,
            claimed_at=T0 - 5,
            claim_head=FP1[3],
            model="qwen38",
            claim_model="deepseek-flash",
            parent_extra={"author_model": "qwen38"},
        )
        await self.refused_not_counted(child, "family")

    async def test_s1d_an_old_envelope_naming_no_model_is_refused(self):
        child = await self.insert_review(
            FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3], model="", claim_model="deepseek-flash"
        )
        await self.refused_not_counted(child, "no_model")

    async def test_an_old_envelope_contradicting_the_reported_verdict_is_refused(self):
        child = await self.insert_review(
            FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3], claim_verdict="request_changes"
        )
        await self.refused_not_counted(child, "verdict_disagreement")

    async def test_an_old_envelope_below_the_engine_version_floor_is_refused(self):
        child = await self.insert_review(FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3])
        with mock.patch.dict(os.environ, {"HIVE_ENGINE_MIN_VERSION": "99.0.0"}):
            await self.refused_not_counted(child, "engine_version")

    async def test_an_old_envelope_with_a_bad_signature_is_refused(self):
        child = await self.insert_review(FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3])
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT result FROM jobs WHERE id=?", (child,)) as cur:
                raw = json.loads((await cur.fetchone())[0])
            raw["review_envelope"]["sections"]["verdict"]["model"] = "other-model"  # tampered after signing
            await tx.execute("UPDATE jobs SET result=? WHERE id=?", (json.dumps(raw), child))
            await tx.commit()
        await self.refused_not_counted(child, "bad_signature")

    async def test_the_other_classes_stay_out_of_scope_when_the_head_matches(self):
        # no overreach: the same faults at the judged head are not stale, so a stale_head-only stage 1 leaves them alone
        for kwargs, expect in (({"envelope_job_id": "another-job"}, "binding"), ({"model": ""}, "no_model")):
            child = await self.insert_review(FP1, envelope_head=FP1[3], claimed_at=T0 - 5, **kwargs)
            check = (await self.reconcile(child))["child_result"][CHECK]
            self.assertEqual((check["class"], check["enforced"]), (expect, False), kwargs)
            self.assertNotIn("stale_head_also", check)
            async with self.repo.connection() as tx:  # a fresh parent for the next iteration
                await tx.execute("DELETE FROM jobs WHERE id IN (?, ?)", (child, FP1[0]))
                await tx.commit()

    async def test_an_old_envelope_with_no_signature_at_all_is_not_stale(self):
        child = await self.insert_review(FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3], signed=False)
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("no_envelope", False))
        self.assertNotIn("stale_head_also", check)

    async def test_a_stale_also_review_is_enforced_only_when_stale_head_is_in_the_classes(self):
        with mock.patch.dict(os.environ, {"HIVE_ENGINE_GATE_ENFORCE_CLASSES": "family"}):
            child = await self.insert_review(
                FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3], envelope_job_id="another-job"
            )
            check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("binding", False))
        self.assertIs(check["stale_head_also"], True)  # it is recorded, just not in this scope

    async def test_a_bad_signature_at_the_judged_head_is_not_stale(self):
        child = await self.insert_review(FP1, envelope_head=FP1[3], claimed_at=T0 - 5)
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT result FROM jobs WHERE id=?", (child,)) as cur:
                raw = json.loads((await cur.fetchone())[0])
            raw["review_envelope"]["sections"]["verdict"]["model"] = "other-model"
            await tx.execute("UPDATE jobs SET result=? WHERE id=?", (json.dumps(raw), child))
            await tx.commit()
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("bad_signature", False))
        self.assertNotIn("stale_head_also", check)

    async def test_a_forged_envelope_with_no_real_head_is_not_called_stale(self):
        child = await self.insert_review(FP1, envelope_head="zz-not-a-sha", claimed_at=T0 - 5, claim_head=FP1[3])
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT result FROM jobs WHERE id=?", (child,)) as cur:
                raw = json.loads((await cur.fetchone())[0])
            raw["review_envelope"]["sections"]["verdict"]["model"] = "other-model"
            await tx.execute("UPDATE jobs SET result=? WHERE id=?", (json.dumps(raw), child))
            await tx.commit()
        check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("bad_signature", False))
        self.assertNotIn("stale_head_also", check)

    async def test_full_enforce_refuses_the_same_reviews_under_their_own_class(self):
        with mock.patch.dict(os.environ, {"HIVE_ENGINE_GATE_ENFORCE_CLASSES": ""}):
            child = await self.insert_review(
                FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3], envelope_job_id="another-job"
            )
            check = (await self.reconcile(child))["child_result"][CHECK]
        self.assertEqual((check["class"], check["enforced"]), ("binding", True))

    async def test_the_tally_and_the_decision_log_count_the_stale_ones_together(self):
        child = await self.insert_review(
            FP1, envelope_head=OLD, claimed_at=T0 - 5, claim_head=FP1[3], envelope_job_id="another-job"
        )
        await self.reconcile(child)
        stats = json.loads((Path(self.tmp.name) / "gate.json").read_text())
        self.assertEqual((stats["stale_also"], stats["refused"]), (1, 1))
        line = json.loads((Path(self.tmp.name) / "gate-decisions.jsonl").read_text().splitlines()[-1])
        self.assertEqual((line["class"], line["stale_head_also"]), ("binding", True))


class GateReportStaleAlsoTests(unittest.TestCase):
    def test_a_stale_head_scope_counts_stale_reviews_filed_under_other_classes(self):
        from hive.engine import gate_report

        rows = [
            {"class": "stale_head", "kind": "zeroclaw", "host": "ultra", "lane": "direct", "n": 3},
            {
                "class": "binding",
                "kind": "zeroclaw",
                "host": "ultra",
                "lane": "direct",
                "n": 2,
                "stale_head_also": True,
            },
            {"class": "family", "kind": "zeroclaw", "host": "ultra", "lane": "direct", "n": 4, "stale_head_also": True},
            {"class": "binding", "kind": "zeroclaw", "host": "ultra", "lane": "direct", "n": 5},
            {"class": "ok", "kind": "zeroclaw", "host": "ultra", "lane": "direct", "n": 10},
        ]
        stage1 = gate_report.project(rows, classes="stale_head")
        self.assertEqual(
            (stage1["refused"], stage1["stale"], stage1["excess"]), (9, 9, 0)
        )  # 3 + 2 + 4, none of the plain 5
        everything = gate_report.project(rows)
        self.assertEqual((everything["refused"], everything["stale"], everything["excess"]), (14, 9, 5))
        only_binding = gate_report.project(rows, classes="binding")
        self.assertEqual(
            only_binding["refused"], 7
        )  # the plain 5 and the 2 filed under binding; family is out of scope


class CarryEdgeTests(HeadsBase):
    async def test_a_tip_read_in_the_future_is_never_carried(self):
        tip = ZEROCLAW[4]
        await self.tick(ZEROCLAW, T0, answer=(True, tip))
        async with runner.sqlite_connection(self.cp_db) as conn:
            cursor = await conn.execute("SELECT inputs_json FROM lifecycle WHERE job_id=?", (ZEROCLAW[0],))
            facts = json.loads((await cursor.fetchone())[0])
            facts["tip_checked_at"] = T0 + 600  # a clock that ran ahead
            await conn.execute("UPDATE lifecycle SET inputs_json=? WHERE job_id=?", (json.dumps(facts), ZEROCLAW[0]))
            await conn.commit()
        await self.tick(ZEROCLAW, T0 + 60, answer=None)
        facts = await self.facts(ZEROCLAW)
        self.assertEqual((heads.judged_head(facts), facts["tip_state"]), (ZEROCLAW[3], "unknown"))

    async def test_the_backfill_summary_counts_unknown_carried_and_expired_rows(self):
        tip = ZEROCLAW[4]
        await self.tick(ZEROCLAW, T0, answer=(True, tip))
        counts = await self.tick(ZEROCLAW, T0 + 60, answer=None)
        self.assertEqual(
            (counts.get("tip_unknown"), counts.get("tip_carried"), counts.get("tip_carry_expired")), (1, 1, None)
        )
        counts = await self.tick(ZEROCLAW, T0 + 1900, answer=None)
        self.assertEqual(
            (counts.get("tip_unknown"), counts.get("tip_carried"), counts.get("tip_carry_expired")), (1, None, 1)
        )


class SignedHeadReaderTests(unittest.TestCase):
    def test_a_pending_check_needs_the_stale_head_class_unsigned_not_enforced(self):
        env = {"HIVE_ENGINE_GATE": "enforce"}
        base = {
            "mode": "enforce",
            "class": "stale_head",
            "signed": True,
            "pending": True,
            "enforced": False,
            "valid": False,
            "envelope_head": "1" * 40,
            "model": "glm-5.3",
        }
        self.assertEqual(review_verdict.gate_signed_model({CHECK: base}, env), "glm-5.3")
        self.assertEqual(review_verdict.gate_signed_head({CHECK: base}, env), "1" * 40)
        self.assertIsNotNone(review_verdict.gate_pending({CHECK: base}, env))
        for patch in (
            {"class": "binding"},
            {"class": "family"},
            {"enforced": True},
            {"signed": False},
            {"pending": False},
        ):
            check = {**base, **patch}
            self.assertEqual(review_verdict.gate_signed_model({CHECK: check}, env), "", patch)
            self.assertIsNone(review_verdict.gate_pending({CHECK: check}, env), patch)
        self.assertIsNone(review_verdict.gate_pending({CHECK: base}, {"HIVE_ENGINE_GATE": "dry_run"}))

    def test_the_signed_head_is_read_only_from_a_bus_written_valid_or_pending_check(self):
        base = {"mode": "enforce", "class": "ok", "signed": True, "envelope_head": "1" * 40}
        env = {"HIVE_ENGINE_GATE": "enforce"}
        read = lambda check, **kw: review_verdict.gate_signed_head({CHECK: check}, env, **kw)  # noqa: E731
        self.assertEqual(read({**base, "enforced": True, "valid": True}), "1" * 40)
        self.assertEqual(
            read({**base, "class": "stale_head", "enforced": False, "valid": False, "pending": True}), "1" * 40
        )
        self.assertEqual(
            read({**base, "enforced": False, "valid": False}), ""
        )  # a tally-only refusal: the claim stands
        self.assertEqual(read({**base, "enforced": True, "valid": False}), "")  # refused: dropped elsewhere
        self.assertEqual(read({**base, "signed": False, "enforced": True, "valid": True}), "")
        self.assertEqual(
            read({"enforced": True, "valid": True, "signed": True, "envelope_head": "1" * 40}), ""
        )  # not bus-shaped
        self.assertEqual(read({**base, "enforced": True, "valid": True}, rows=({"repo": "ncz-os/riskyeats"},)), "")
        self.assertEqual(
            review_verdict.gate_signed_head({CHECK: {**base, "enforced": True, "valid": True}}, {}), ""
        )  # not enforcing


if __name__ == "__main__":
    unittest.main()
