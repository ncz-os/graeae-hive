"""Three control-plane defects from the 2026-11-11 drain (PYTHIA prod d4ec8f7d).

1. **row_moved** -- ``closure_sweep``'s guarded ``record_closure_state`` writes were refused ``row_moved`` by the
   hundred per tick. Live cp.db: 976 of 976 refusals in 6 h carried an ALL-NULL compare-and-set snapshot while the
   bus row held ``head_sha``/``commits``/``review_state``. Cause: the sweep's queue overlaid the tick's lifecycle
   rows (no ``result`` at all) on the needs-review listing's bus rows, so ``expected`` was built from nothing. The
   listing copy now wins and a lifecycle copy is never written; the CAS itself is unchanged.
2. **superseded done rows** -- the superseded settle only saw needs-review rows, so a ``done`` row the lifecycle held
   in merge_ready at a head its branch moved past (a newer open row delivering the tip) stayed there for ever. The
   same proofs plus "the tip is not in the target" close it ``done -> cancelled``, the one reclassify the bus takes
   for a done row (``expected_status: done`` + the superseded evidence). Inert until allow-listed.
3. **verified_once facts** -- the verifier answered ``verified_once`` from the verify ledger (a sibling row's child
   measured this head at this target) while the row's facts came only from its own children, so the merge gate
   said ``not_verified_at_head`` for ever. The backfill takes the ledger's reusable measurement (same lookup, same
   TTL/target rule); the ledger now keeps the counts.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus  # noqa: E402
from hive.bus.routers import admin as admin_router  # noqa: E402
from hive.cp import (  # noqa: E402
    approvals,
    bus_client,
    closure_sweep,
    live_mergetrain,
    live_registry,
    runner,
    verify_ledger,  # noqa: E402
)
from hive.cp.live_registry import Refused  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

OLD = "a" * 40
TIP = "b" * 40
BASE = "c" * 40
NOW = 1_794_400_000.0
ACTOR = "urn:agent:opencode:operator:1"
OLD_ID = "01a1abd0-c644-713a-8d9f-b8a06191f602"
NEW_ID = "01a1ca42-73f5-7000-8000-000000000001"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.setattr(closure_sweep, "_TIP_PROOFS", {})
    monkeypatch.delenv("HIVE_CP_CLOSURE_SWEEP", raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP", raising=False)
    monkeypatch.delenv("HIVE_CP_CLOSURE_ANNOTATE", raising=False)
    monkeypatch.delenv("HIVE_VERIFY_ONCE", raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")


class _FakeConn:
    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self_inner):
                return []

        return _Cursor()


def _bus_row(jid, *, head, status="needs-review", branch="hv/topic", repo="graeae-hive", **result):
    body = {"head_sha": head, "base_sha": BASE, "remote_verified": True, "commits": [head], **result}
    return {
        "id": jid,
        "kind": "build:zeroclaw",
        "status": status,
        "repo": repo,
        "head_branch": branch,
        "base_branch": "main",
        "started_at": NOW - 600,
        "result": body,
    }


def _lifecycle_row(jid, *, head, status="done", state="merge_ready", branch="hv/topic", repo="graeae-hive", **extra):
    """The shape ``runner.lifecycle_rows`` hands a decide: lifecycle columns + facts, and NO ``result``."""
    row = {
        "job_id": jid,
        "state": state,
        "status": status,
        "repo": repo,
        "kind": "build:zeroclaw",
        "head_branch": branch,
        "target_branch": "main",
        "head_sha": head,
    }
    row.update(extra)
    return row


# ---------------------------------------------------------------------------
# 1. row_moved: the CAS snapshot is the bus row's, never a lifecycle copy's.
# ---------------------------------------------------------------------------


def _listing_get(listing):
    def get(path):
        if "parent_job_id" in path:
            return {"jobs": [], "total": 0}
        return {"jobs": [dict(r) for r in listing], "total": len(listing)}

    return get


class TestRowMovedSnapshot:
    def _decide(self, rows, listing):
        return asyncio.run(
            closure_sweep.decide(_FakeConn(), rows, now=NOW, get=_listing_get(listing), pick=lambda _r: [])
        )[0]

    def test_the_listing_copy_wins_over_the_lifecycle_copy(self):
        bus = _bus_row(NEW_ID, head=TIP, review_state={"state": "awaiting_review", "head_sha": TIP})
        lifecycle = _lifecycle_row(NEW_ID, head=TIP, status="needs-review", state="awaiting_review")
        entries = self._decide([lifecycle], [bus])
        writes = [e for e in entries if e.get("action") == closure_sweep.ACT_RECORD_CLOSURE_STATE]
        assert writes, entries
        for write in writes:
            expected = write["inputs"]["expected"]
            # the snapshot IS the bus row's result: this is what the bus compares the write against
            assert expected["head_sha"] == TIP
            assert expected["commits"] == [TIP]
            assert expected["review_state"] == {"state": "awaiting_review", "head_sha": TIP}
            assert expected["remote_verified"] is True
            assert any(v is not None for v in expected.values())

    def test_a_lifecycle_copy_alone_is_explained_never_written(self):
        lifecycle = _lifecycle_row(NEW_ID, head=TIP, status="needs-review", state="awaiting_review")
        entries = self._decide([lifecycle], [])
        mine = [e for e in entries if e.get("job_id") == NEW_ID]
        assert [e["action"] for e in mine] == [closure_sweep.ACTION_EXPLAINED]
        assert "no bus copy" in mine[0]["outcome"]["reason"]
        summary = [e for e in entries if e.get("rule") == closure_sweep.RULE_SUMMARY][0]
        assert summary["outcome"]["no_bus_copy"] == 1

    def test_a_bus_row_with_a_null_result_is_still_a_bus_copy(self):
        bus = _bus_row(NEW_ID, head=TIP)
        bus["result"] = None
        entries = self._decide([], [bus])
        assert not [e for e in entries if "no bus copy" in str(e.get("outcome", {}).get("reason", ""))]

    def test_a_real_concurrent_change_is_still_refused(self):
        """The CAS is not weakened: a bus that saw the row move answers skipped_conflict -> row_moved."""
        bus = _bus_row(NEW_ID, head=TIP)
        entries = self._decide([], [bus])
        write = next(e for e in entries if e.get("action") == closure_sweep.ACT_RECORD_CLOSURE_STATE)
        sent = {}

        class _Client:
            def reclassify(self, ids, status, reason, *, fields=None, expected=None, expected_status=None):
                sent.update(expected=expected, expected_status=expected_status)
                return {"ok": [], "skipped_conflict": list(ids)}

        with pytest.raises(Refused) as exc:
            closure_sweep.record_closure_state(_Client(), write, {"job_id": NEW_ID, "status": "needs-review"})
        assert str(exc.value) == "row_moved"
        assert sent["expected"]["head_sha"] == TIP and sent["expected_status"] == "needs-review"

    def test_live_evidence_shape_all_null_snapshot_is_gone(self):
        """The live 14:39Z entry: a mnemos needs-review row (head 18eae2de..) recorded expected={...: None}."""
        head = "18eae2de36074b2d8a2fa17b6e2a5293bb99842a"
        bus = _bus_row(
            "01a1c7e4-6a61-75a5-8991-aa2dc9eb14b7",
            head=head,
            repo="mnemos",
            review_state={"state": "awaiting_review", "author": "qwen38"},
        )
        lifecycle = _lifecycle_row(bus["id"], head=head, status="needs-review", state="in_review", repo="mnemos")
        entries = self._decide([lifecycle], [bus])
        for entry in entries:
            expected = (entry.get("inputs") or {}).get("expected")
            if entry.get("job_id") == bus["id"] and expected is not None:
                assert expected["head_sha"] == head


# ---------------------------------------------------------------------------
# 2. superseded DONE rows.
# ---------------------------------------------------------------------------


class _Port:
    """``run_git``: the branch tip; head-in-tip; tip-in-target."""

    def __init__(self, tip=TIP, head_in_tip=0, tip_in_target=1, fail=False):
        self.tip, self.head_in_tip, self.tip_in_target, self.fail = tip, head_in_tip, tip_in_target, fail
        self.calls = []

    def run_git(self, repo, *args):
        self.calls.append((repo, *args))
        if self.fail:
            raise OSError("no route to host")
        if args[0] == "rev-parse":
            return (0, self.tip + "\n", "") if self.tip else (1, "", "")
        if args[0] == "merge-base":
            if str(args[-1]).startswith("refs/heads/"):
                return self.tip_in_target, "", ""
            return self.head_in_tip, "", ""
        return 1, "", ""


def _done_decide(rows, port, listing=()):
    proof = closure_sweep.git_proof_via(port) if port is not None else None
    get = _listing_get(list(listing))
    entries, _ = asyncio.run(
        closure_sweep.decide(_FakeConn(), rows, now=NOW, get=get, pick=lambda _r: [], git_proof=proof)
    )
    return entries


def _done_closes(entries):
    return [e for e in entries if e.get("action") == closure_sweep.ACT_CLOSE_SUPERSEDED_DONE]


def _done_records(entries, jid=OLD_ID):
    return [e for e in entries if e.get("rule") == closure_sweep.RULE_SUPERSEDED_DONE and e.get("job_id") == jid]


def _done_pair(owner_status="needs-review", **old):
    """The live shape: an older done row in merge_ready, a newer open row (bus listing) delivering the tip."""
    stuck = _lifecycle_row(OLD_ID, head=OLD, **old)
    owner_bus = _bus_row(NEW_ID, head=TIP, status=owner_status)
    owner_lc = _lifecycle_row(NEW_ID, head=TIP, status=owner_status, state="awaiting_review")
    return [stuck, owner_lc], [owner_bus] if owner_status == "needs-review" else []


class TestSupersededDoneCloses:
    def test_a_done_row_closes_with_both_proofs(self):
        rows, listing = _done_pair()
        port = _Port()
        closes = _done_closes(_done_decide(rows, port, listing))
        assert [e["job_id"] for e in closes] == [OLD_ID]
        evidence = closes[0]["outcome"]["evidence"]
        assert evidence["git_proven"] == closure_sweep.PROVEN_HEAD_IN_TIP
        assert evidence["tip_proven"] == closure_sweep.PROVEN_TIP_UNMERGED
        assert evidence["branch_tip"] == TIP and evidence["head_sha"] == OLD
        assert evidence["superseded_by"] == NEW_ID and evidence["target_branch"] == "main"
        assert ("graeae-hive", "merge-base", "--is-ancestor", OLD, TIP) in port.calls
        assert ("graeae-hive", "merge-base", "--is-ancestor", TIP, "refs/heads/main") in port.calls
        assert closes[0]["inputs"]["status"] == "done"

    def test_a_done_owner_supersedes_too(self):
        rows, listing = _done_pair(owner_status="done")
        assert [e["job_id"] for e in _done_closes(_done_decide(rows, _Port(), listing))] == [OLD_ID]

    @pytest.mark.parametrize("state", sorted(closure_sweep.DONE_DELIVERED_STATES))
    def test_every_delivered_phase_is_a_candidate(self, state):
        rows, listing = _done_pair(state=state)
        assert [e["job_id"] for e in _done_closes(_done_decide(rows, _Port(), listing))] == [OLD_ID]

    def test_the_owner_is_never_closed(self):
        rows, listing = _done_pair()
        assert all(e["job_id"] != NEW_ID for e in _done_closes(_done_decide(rows, _Port(), listing)))


class TestSupersededDoneNeverClosesUnproven:
    def test_a_tip_already_in_the_target_is_merged_not_superseded(self):
        rows, listing = _done_pair()
        entries = _done_decide(rows, _Port(tip_in_target=0), listing)
        assert _done_closes(entries) == []
        assert "already in the target" in _done_records(entries)[0]["outcome"]["reason"]

    def test_an_unknown_target_answer_is_a_record(self):
        rows, listing = _done_pair()
        entries = _done_decide(rows, _Port(tip_in_target=128), listing)
        assert _done_closes(entries) == []
        assert "target proof unavailable" in _done_records(entries)[0]["outcome"]["reason"]

    def test_a_refuted_branch_proof_is_a_record(self):
        rows, listing = _done_pair()
        entries = _done_decide(rows, _Port(head_in_tip=1), listing)
        assert _done_closes(entries) == []
        assert "refuted" in _done_records(entries)[0]["outcome"]["reason"]

    def test_unreachable_git_is_a_record(self):
        rows, listing = _done_pair()
        entries = _done_decide(rows, _Port(fail=True), listing)
        assert _done_closes(entries) == []
        assert _done_records(entries)

    def test_no_port_is_a_record(self):
        rows, listing = _done_pair()
        entries = _done_decide(rows, None, listing)
        assert _done_closes(entries) == []

    def test_the_live_shape_with_a_failed_newer_row_is_no_owner(self):
        """Live 01a1abd0: the tip was pushed by a FAILED newer row. A failed row carries nothing: no close."""
        stuck = _lifecycle_row(OLD_ID, head=OLD)
        failed = _lifecycle_row(NEW_ID, head=TIP, status="failed", state="closed")
        entries = _done_decide([stuck, failed], _Port())
        assert _done_closes(entries) == [] and _done_records(entries) == []

    @pytest.mark.parametrize("state", ["merged", "closed", "lane_b_hold", "queued", "authoring"])
    def test_a_done_row_outside_the_delivered_phases_is_no_candidate(self, state):
        rows, listing = _done_pair(state=state)
        entries = _done_decide(rows, _Port(), listing)
        assert _done_closes(entries) == [] and _done_records(entries) == []

    def test_lane_b_is_never_a_candidate(self):
        stuck = _lifecycle_row(OLD_ID, head=OLD, repo="riskyeats")
        owner = _lifecycle_row(NEW_ID, head=TIP, status="needs-review", state="awaiting_review", repo="riskyeats")
        entries = _done_decide([stuck, owner], _Port())
        assert _done_closes(entries) == [] and _done_records(entries) == []

    def test_a_lane_b_excluded_fact_is_never_a_candidate(self):
        rows, listing = _done_pair(lane_b_excluded=True)
        assert _done_closes(_done_decide(rows, _Port(), listing)) == []

    def test_an_older_owner_is_no_owner(self):
        stuck = _lifecycle_row(NEW_ID, head=OLD)
        older = _lifecycle_row(OLD_ID, head=TIP, status="needs-review", state="awaiting_review")
        assert _done_closes(_done_decide([stuck, older], _Port())) == []

    def test_proofs_share_the_tick_budget(self, monkeypatch):
        monkeypatch.setattr(closure_sweep, "SUPERSEDED_PROOFS_PER_TICK", 0)
        rows, listing = _done_pair()
        port = _Port()
        assert _done_closes(_done_decide(rows, port, listing)) == []
        assert port.calls == []


class TestSupersededDoneHandler:
    def _entry(self):
        rows, listing = _done_pair()
        return _done_closes(_done_decide(rows, _Port(), listing))[0]

    class _Client:
        def __init__(self, response=None):
            self.calls, self.response = [], response

        def reclassify(self, ids, status, reason, *, fields=None, expected=None, expected_status=None):
            self.calls.append(
                {"ids": list(ids), "status": status, "fields": dict(fields or {}), "expected_status": expected_status}
            )
            return self.response if self.response is not None else {"ok": list(ids)}

    def test_cancels_a_done_row_with_the_evidence(self):
        client = self._Client()
        closure_sweep.close_superseded_done_on_branch(client, self._entry(), {"job_id": OLD_ID, "status": "done"})
        (call,) = client.calls
        assert call["ids"] == [OLD_ID] and call["status"] == "cancelled" and call["expected_status"] == "done"
        assert call["fields"]["failure_reason"] == "superseded"
        assert call["fields"]["superseded_by_job"] == NEW_ID
        proof = call["fields"]["closure_evidence"]
        assert proof["reason"] == "superseded_on_branch" and proof["git_proven"] == closure_sweep.PROVEN_HEAD_IN_TIP
        assert proof["branch_tip"] == TIP and proof["head_sha"] == OLD and proof["was_status"] == "done"

    def test_refuses_a_row_that_is_not_done(self):
        client = self._Client()
        with pytest.raises(Refused):
            closure_sweep.close_superseded_done_on_branch(
                client, self._entry(), {"job_id": OLD_ID, "status": "needs-review"}
            )
        assert client.calls == []

    @pytest.mark.parametrize("drop", ["git_proven", "superseded_by", "branch_tip", "tip_proven", "target_branch"])
    def test_refuses_a_forged_entry(self, drop):
        entry = self._entry()
        entry["outcome"]["evidence"].pop(drop)
        client = self._Client()
        with pytest.raises(Refused):
            closure_sweep.close_superseded_done_on_branch(client, entry, {"job_id": OLD_ID, "status": "done"})
        assert client.calls == []

    def test_refuses_lane_b(self):
        client = self._Client()
        with pytest.raises(Refused):
            closure_sweep.close_superseded_done_on_branch(
                client, self._entry(), {"job_id": OLD_ID, "status": "done", "repo": "riskyeats"}
            )
        assert client.calls == []

    def test_the_kill_switch_refuses(self, monkeypatch):
        monkeypatch.setenv("HIVE_CP_CLOSURE_SWEEP", "dry_run")
        client = self._Client()
        with pytest.raises(Refused):
            closure_sweep.close_superseded_done_on_branch(client, self._entry(), {"job_id": OLD_ID, "status": "done"})
        assert client.calls == []

    @pytest.mark.parametrize("key", ["skipped_done", "skipped_conflict", "not_found"])
    def test_a_bus_that_wrote_nothing_is_a_refusal(self, key):
        client = self._Client(response={"ok": [], key: [OLD_ID]})
        with pytest.raises(Refused):
            closure_sweep.close_superseded_done_on_branch(client, self._entry(), {"job_id": OLD_ID, "status": "done"})

    def test_registered_and_inert_until_allow_listed(self):
        assert (
            live_registry.handler_for(closure_sweep.LOOP, closure_sweep.ACT_CLOSE_SUPERSEDED_DONE)
            is closure_sweep.close_superseded_done_on_branch
        )
        prod = {
            "HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP": "record_closure_state,submit_strong_review,"
            "close_empty_diff_parent,close_superseded_on_branch"
        }
        assert not bus_client.loop_allows(closure_sweep.ACT_CLOSE_SUPERSEDED_DONE, prod, loop=closure_sweep.LOOP)
        enabled = {
            "HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP": prod["HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP"]
            + ",close_superseded_done_on_branch"
        }
        assert bus_client.loop_allows(closure_sweep.ACT_CLOSE_SUPERSEDED_DONE, enabled, loop=closure_sweep.LOOP)


class BusSupersededDoneTests(unittest.IsolatedAsyncioTestCase):
    """The bus takes ``done -> cancelled`` only for the proven superseded close; every other done move is skipped."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "done.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            for jid, st in (("job-done", "done"), ("job-nr", "needs-review")):
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, ended_at, repo, result) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        jid,
                        "urn:s",
                        "build:zeroclaw",
                        st,
                        time.time(),
                        123.0,
                        "graeae-hive",
                        json.dumps({"head_sha": OLD}),
                    ),
                )
            await tx.commit()

    def _proof(self, **over):
        proof = {
            "reason": "superseded_on_branch",
            "git_proven": "head is ancestor of branch tip",
            "head_sha": OLD,
            "branch_tip": TIP,
            "superseded_by": NEW_ID,
        }
        proof.update(over)
        return proof

    async def _reclassify(self, ids, *, status="cancelled", proof=None, expected_status="done"):
        fields = {"closure_evidence": proof, "failure_reason": "superseded"} if proof is not None else None
        req = agent_bus.ReclassifyRequest(
            job_ids=ids, status=status, reason="superseded", fields=fields, expected_status=expected_status
        )
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_reclassify_jobs(req, actor=ACTOR)

    async def _row(self, jid):
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status, result, ended_at FROM jobs WHERE id=?", (jid,)) as cur:
                return await cur.fetchone()

    async def test_the_proven_close_cancels_a_done_row(self):
        out = await self._reclassify(["job-done"], proof=self._proof())
        self.assertEqual(out["ok"], ["job-done"])
        status, raw, ended = await self._row("job-done")
        self.assertEqual(status, "cancelled")
        result = json.loads(raw)
        self.assertEqual(result["failure_reason"], "superseded")
        self.assertEqual(result["closure_evidence"]["superseded_by"], NEW_ID)
        self.assertEqual(result["head_sha"], OLD, "a field repair merges, it never replaces the result")
        self.assertEqual(ended, 123.0, "the done row keeps its ended_at")

    async def test_without_expected_status_a_done_row_is_skipped(self):
        out = await self._reclassify(["job-done"], proof=self._proof(), expected_status=None)
        self.assertEqual(out["skipped_done"], ["job-done"])
        self.assertEqual((await self._row("job-done"))[0], "done")

    async def test_without_the_proof_a_done_row_is_skipped(self):
        out = await self._reclassify(["job-done"])
        self.assertEqual(out["skipped_done"], ["job-done"])
        self.assertEqual((await self._row("job-done"))[0], "done")

    async def test_a_partial_proof_is_skipped(self):
        for over in ({"git_proven": "refuted"}, {"superseded_by": ""}, {"branch_tip": ""}, {"reason": "empty_diff"}):
            out = await self._reclassify(["job-done"], proof=self._proof(**over))
            self.assertEqual(out["skipped_done"], ["job-done"], over)
        self.assertEqual((await self._row("job-done"))[0], "done")

    async def test_a_done_row_is_never_requeued_or_reopened(self):
        for status in ("needs-review", "queued"):
            out = await self._reclassify(["job-done"], status=status, proof=self._proof())
            self.assertEqual(out["skipped_done"], ["job-done"], status)
        self.assertEqual((await self._row("job-done"))[0], "done")

    async def test_a_row_that_is_not_done_is_a_conflict(self):
        out = await self._reclassify(["job-nr"], proof=self._proof())
        self.assertEqual(out["skipped_conflict"], ["job-nr"])
        self.assertEqual((await self._row("job-nr"))[0], "needs-review")


# ---------------------------------------------------------------------------
# 3. verified_once: the row's facts take the ledger's reusable measurement.
# ---------------------------------------------------------------------------

HEAD = "a214e82018" + "1" * 30
TARGET = "fab1070b2b" + "2" * 30
OTHER_TARGET = "3032dcf6b8" + "3" * 30
ROW_ID = "01a1c740-2318-7000-8000-000000000001"
SIBLING_PARENT = "01a1c691-de1c-7fc6-894a-c0668f168236"
CHILD_ID = "01a1ca56-0b0b-7c9e-bba4-f1c0c9506966"


class _MergePort:
    def __init__(self, target_tip=TARGET, branch_tip=HEAD):
        self.target_tip, self.branch_tip = target_tip, branch_tip

    def current(self, repo, ref):
        return self.target_tip if ref == "main" else self.branch_tip

    def is_ancestor(self, repo, ancestor, descendant):
        return False


def _work_row():
    return {
        "id": ROW_ID,
        "status": "done",
        "kind": "build:zeroclaw",
        "repo": "fleet-ops",
        "head_branch": "hv/topic",
        "base_branch": "main",
        "started_at": NOW - 90_000,
        "result": {"head_sha": HEAD, "remote_sha": HEAD, "commits": [HEAD]},
    }


def _sibling_child(*, base=TARGET, finished=NOW - 3_000, counts=True):
    body = {"via": "hive_worker", "verify": True, "repo": "fleet-ops", "head_sha": HEAD, "base_sha": base}
    if counts:
        body.update(
            tests_base={"passed": 10, "failed": 3, "failures": ["t1", "t2", "t3"]},
            tests_head={"passed": 10, "failed": 3, "failures": ["t1", "t2", "t3"]},
        )
    body["verified_at"] = finished
    return {
        "id": CHILD_ID,
        "parent_job_id": SIBLING_PARENT,  # a SIBLING row's child, not this row's
        "kind": "verify:build:zeroclaw",
        "status": "done",
        "repo": "fleet-ops",
        "description": f"[verify] read-only verification of {HEAD[:12]}. ... exact delivered commit {HEAD}",
        "started_at": finished - 600,
        "ended_at": finished,
        "claimed_by": "urn:agent:zeroclaw:hydra:x",
        "result": body,
    }


async def _tick(db_path, *, ledger_jobs, jobs, now=NOW, port=None):
    """record the ledger first (the tick's new order), then the backfill; return this row's lifecycle facts."""
    runner._UNMERGED_CACHE.clear()
    runner._TARGET_TIPS.clear()
    live_mergetrain.set_port(port or _MergePort())
    try:
        async with runner.sqlite_connection(str(db_path)) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT OR IGNORE INTO merge_lanes (name, target, targets_json, apply) "
                "VALUES ('fleet-ops','main','[\"main\"]',1)"
            )
            await conn.commit()
            if ledger_jobs:
                await verify_ledger.record_children(conn, ledger_jobs, now=now)
            await runner.backfill_lifecycle(conn, jobs, now=now)
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return {str(r["job_id"]): r for r in rows}[ROW_ID]
    finally:
        live_mergetrain.set_port(None)


def _gate(row):
    return approvals.standing_refusal(
        policy="auto",
        apply=True,
        review_ok=True,
        head=row.get("delivered_head") or row.get("head_sha"),
        verdict_head=None,
        review_verdict="approve",
        verified_head=row.get("verified_head"),
        tests_base=row.get("tests_base"),
        tests_head=row.get("tests_head"),
        lane_b=False,
        env={"HIVE_CP_LANE_AUTO": "1", "HIVE_CP_AUTO_APPROVE": "1"},
    )


class TestVerifiedOnceFacts:
    def test_a_siblings_measurement_becomes_the_rows_facts(self, tmp_path):
        """Live 01a1c740 (verified_once from 01a1ca56, a child of 01a1c691): the gate said not_verified_at_head."""
        child = _sibling_child()
        row = asyncio.run(_tick(tmp_path / "cp.db", ledger_jobs=[child], jobs=[_work_row()]))
        assert row["verified_head"] == HEAD
        assert row["verified_base"] == TARGET
        assert row["tests_base"] == {"passed": 10, "failed": 3}
        assert row["tests_head"] == {"passed": 10, "failed": 3}
        assert row["verification_reused_child"] == CHILD_ID
        assert _gate(row) != "not_verified_at_head"

    def test_the_gate_still_refuses_a_reused_regression(self, tmp_path):
        child = _sibling_child()
        child["result"]["tests_head"] = {"passed": 9, "failed": 4}
        row = asyncio.run(_tick(tmp_path / "cp.db", ledger_jobs=[child], jobs=[_work_row()]))
        assert row["verified_head"] == HEAD
        assert _gate(row) == "verification_not_passed"

    def test_the_same_tick_listing_is_reused(self, tmp_path):
        """The ledger is recorded before the backfill: the sibling child in this listing counts this tick."""
        child = _sibling_child()
        row = asyncio.run(_tick(tmp_path / "cp.db", ledger_jobs=[child], jobs=[_work_row(), child]))
        assert row["verified_head"] == HEAD

    def test_another_target_is_not_reused(self, tmp_path):
        child = _sibling_child(base=OTHER_TARGET)
        row = asyncio.run(_tick(tmp_path / "cp.db", ledger_jobs=[child], jobs=[_work_row()]))
        assert not row.get("verified_head")
        assert _gate(row) == "not_verified_at_head"

    def test_an_expired_measurement_is_not_reused(self, tmp_path):
        child = _sibling_child(finished=NOW - verify_ledger.REUSE_TTL_S - 60)
        row = asyncio.run(_tick(tmp_path / "cp.db", ledger_jobs=[child], jobs=[_work_row()]))
        assert not row.get("verified_head")

    def test_the_kill_switch_reads_no_ledger(self, tmp_path, monkeypatch):
        monkeypatch.setenv("HIVE_VERIFY_ONCE", "0")
        row = asyncio.run(_tick(tmp_path / "cp.db", ledger_jobs=[_sibling_child()], jobs=[_work_row()]))
        assert not row.get("verified_head")

    def test_a_measurement_without_counts_is_no_fact(self, tmp_path):
        """An entry recorded before the counts were kept: verified_head is never set without them."""
        db = tmp_path / "cp.db"
        asyncio.run(_tick(db, ledger_jobs=[_sibling_child()], jobs=[_work_row()]))
        con = sqlite3.connect(db)
        con.execute("UPDATE verify_ledger SET tests_base = NULL, tests_head = NULL")
        con.execute("DELETE FROM lifecycle")
        con.commit()
        con.close()
        row = asyncio.run(_tick(db, ledger_jobs=[], jobs=[_work_row()]))
        assert not row.get("verified_head")

    def test_the_rows_own_measurement_is_kept(self, tmp_path):
        own = _sibling_child()
        own["id"] = "01a1ca56-0b0b-7c9e-bba4-00000000beef"
        own["parent_job_id"] = ROW_ID
        own["result"]["tests_head"] = {"passed": 11, "failed": 3, "failures": ["t1", "t2", "t3"]}
        row = asyncio.run(_tick(tmp_path / "cp.db", ledger_jobs=[_sibling_child()], jobs=[_work_row(), own]))
        assert row["tests_head"]["passed"] == 11, "the row's own child speaks first"
        assert "verification_reused_child" not in row

    def test_the_verifier_and_the_facts_agree(self, tmp_path):
        """One rule: when the verifier answers verified_once for the row, the gate sees the same measurement."""
        from hive.cp import live_verifier

        db = tmp_path / "cp.db"
        row = asyncio.run(_tick(db, ledger_jobs=[_sibling_child()], jobs=[_work_row()]))

        async def _ledger():
            async with runner.sqlite_connection(str(db)) as conn:
                return await verify_ledger.load(conn, now=NOW)

        ledger = asyncio.run(_ledger())
        rule, facts = live_verifier._ledger_gate(
            ledger, row, repo="fleet-ops", head=HEAD, target=row.get("target_sha") or "", now=NOW
        )
        assert rule == live_verifier.RULE_VERIFIED_ONCE and facts["reused_child"] == row["verification_reused_child"]


class TestLedgerCountsColumns:
    def test_an_old_table_gains_the_columns(self, tmp_path):
        db = tmp_path / "old.db"
        con = sqlite3.connect(db)
        old_ddl = verify_ledger.DDL.replace(",\n  tests_base TEXT,\n  tests_head TEXT\n", "\n")
        assert "tests_base" not in old_ddl
        con.executescript(old_ddl)
        con.commit()
        con.close()

        async def _run():
            async with runner.sqlite_connection(str(db)) as conn:
                await runner.ensure_schema(conn)
                await verify_ledger.record_children(conn, [_sibling_child()], now=NOW)
                await conn.commit()
                ledger = await verify_ledger.load(conn, now=NOW)
                return ledger.measured("fleet-ops", HEAD, TARGET)

        measured = asyncio.run(_run())
        assert measured is not None and measured.tests_head == {"passed": 10, "failed": 3}
        con = sqlite3.connect(db)
        cols = {r[1] for r in con.execute("PRAGMA table_info(verify_ledger)")}
        con.close()
        assert {"tests_base", "tests_head"} <= cols

    def test_ensure_columns_is_idempotent(self, tmp_path):
        async def _run():
            async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
                await runner.ensure_schema(conn)
                await runner.ensure_schema(conn)
                await verify_ledger.ensure_schema(conn)

        asyncio.run(_run())

    def test_only_the_counts_are_kept(self):
        stored = verify_ledger._counts({"passed": 5, "failed": 2, "failures": ["x"] * 500})
        assert json.loads(stored) == {"passed": 5, "failed": 2}
        assert verify_ledger._counts({"passed": "n/a"}) is None
        assert verify_ledger._counts(None) is None

    def test_stored_counts_are_validated_on_load(self):
        """Review r1 (Muse): a stored value that is not the two counts is no fact, never a malformed dict."""
        assert verify_ledger._load_counts('{"passed": 5, "failed": 2}') == {"passed": 5, "failed": 2}
        for raw in ('{"foo": "bar"}', '{"passed": "x", "failed": 1}', '{"passed": 1}', "[1, 2]", "not json", "", None):
            assert verify_ledger._load_counts(raw) is None, raw

    def test_ensure_columns_without_the_table_is_a_no_op(self, tmp_path):
        """Review r1 (Muse) claimed an empty PRAGMA hides a needed ALTER: it only means the table is missing
        (an EMPTY table still lists its columns), and an ALTER there would raise."""

        async def _run(create):
            async with runner.sqlite_connection(str(tmp_path / f"{create}.db")) as conn:
                if create:
                    await verify_ledger.ensure_schema(conn)
                await verify_ledger.ensure_columns(conn)
                cursor = await conn.execute("PRAGMA table_info(verify_ledger)")
                return {str(r[1]) for r in await verify_ledger._fetchall(cursor)}

        assert asyncio.run(_run(False)) == set()
        assert {"tests_base", "tests_head"} <= asyncio.run(_run(True))
