# ruff: noqa: F811  (the shared fixtures are imported by name and used as arguments)
"""The second Opus review of the supersession pass (REVISE on v2 @ f7ec7de9): three mediums and the lows.

M1 peers are compared at THEIR OWN delivered head (the superseding sibling and the branch-tip owner, not only the row
being closed); M2 a review child is cancelled only after the bus confirms its parent's supersession close; M3 an undo
sticks (a marker both the pass and the bus honour) and only a supersession close can be undone. LOW: the bus ties
``superseded_by_job`` to the proof's superseding row, the merge-active reason is constant, and the children of a
closing row are read per row, not from the tick's window.

Real throwaway git repositories (the fixtures of ``test_supersede_20261113``) and a real sqlite bus.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
from test_supersede_20261113 import (  # noqa: F401  (the fixtures are used by name)
    HOUR,
    NOW,
    Fx,
    LocalPort,
    _clean,
    _ctx,
    _FakeConn,
    _row,
    _superseded_pair,
    _template,
    fx,
    on,
)

from hive.cp import closure_sweep, supersede
from hive.cp.live_registry import Refused

os.environ.setdefault("HIVE_BACKEND", "sqlite")


# ---------------------------------------------------------------------------
# M1 -- a peer is compared at ITS OWN delivered head
# ---------------------------------------------------------------------------


class TestM1PeersAtTheirOwnHead:
    def _old(self, fx):
        fx.branch("hv/old", fx.base)
        old = fx.commit({"a.txt": "2\n"}, "old")
        fx.push("hv/old")
        return old

    def test_a_force_pushed_sibling_does_not_close_the_row_it_now_happens_to_contain(self, fx):
        old = self._old(fx)
        # 'new' delivered UNRELATED work ...
        fx.branch("hv/new", fx.base)
        own = fx.commit({"z.txt": "unrelated work\n"}, "new's own work")
        fx.push("hv/new")
        # ... then the branch was force-pushed onto a commit that contains 'old'
        fx.branch("hv/new", old)
        tip = fx.commit({"b.txt": "2\n"}, "somebody else's work on a reused branch")
        fx.push("hv/new")
        rows = [
            _row("old", head=old, branch="hv/old", delivered=NOW - 10 * HOUR),
            _row("new", head=tip, branch="hv/new", age=HOUR, delivered=NOW - HOUR, own_head_sha=own),
        ]
        decisions, summary = supersede.decide(rows, _ctx(fx))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE] == []
        parked = {d.job_id: d.rule for d in decisions}
        assert parked == {"new": supersede.RULE_HEAD_MISMATCH}
        assert summary["closed"] == 0

    def test_a_sibling_whose_own_head_is_inside_its_judged_head_supersedes_at_its_own_head(self, fx):
        old = self._old(fx)
        fx.branch("hv/new", old)
        own = fx.commit({"b.txt": "2\n"}, "new's own work")
        tip = fx.commit({"z.txt": "a later refresh\n"}, "a later commit on the branch")
        fx.push("hv/new")
        rows = [
            _row("old", head=old, branch="hv/old", delivered=NOW - 10 * HOUR),
            _row("new", head=tip, branch="hv/new", age=HOUR, delivered=NOW - HOUR, own_head_sha=own),
        ]
        [close], _ = supersede.decide(rows, _ctx(fx))
        assert close.job_id == "old" and close.effect.evidence["sibling_head"] == own

    def test_a_peer_with_no_recorded_own_head_supersedes_nothing(self, fx):
        old = self._old(fx)
        fx.branch("hv/new", old)
        new = fx.commit({"b.txt": "2\n"}, "new")
        fx.push("hv/new")
        peer = _row("new", head=new, branch="hv/new", age=HOUR, delivered=NOW - HOUR)
        del peer["own_head_sha"]
        decisions, _ = supersede.decide(
            [_row("old", head=old, branch="hv/old", delivered=NOW - 10 * HOUR), peer], _ctx(fx)
        )
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE] == []

    def test_a_branch_tip_owner_must_own_that_tip_as_its_own_delivery(self, fx):
        fx.branch("hv/m", fx.base)
        head = fx.commit({"a.txt": "2\n"}, "m1")
        tip = fx.commit({"b.txt": "2\n"}, "m2")
        fx.push("hv/m")
        elsewhere = fx.commit({"z.txt": "another commit\n"}, "the owner's real delivery")
        fx.branch("hv/other", elsewhere)
        fx.push("hv/other")
        row = _row("a", head=head, branch="hv/m")
        # the owner is judged at the live tip but its own delivery was a different commit
        impostor = _row("b", head=tip, branch="hv/m", age=HOUR, own_head_sha=elsewhere)
        decisions, _ = supersede.decide([row, impostor], _ctx(fx))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE and d.job_id == "a"] == []
        owner = _row("b", head=tip, branch="hv/m", age=HOUR)
        closes = [d for d in supersede.decide([row, owner], _ctx(fx))[0] if d.action == supersede.ACT_CLOSE]
        assert [d.effect.evidence["kind"] for d in closes] == ["on_branch_tip"]


# ---------------------------------------------------------------------------
# M2 -- review children are cancelled only after the parent's close is confirmed
# ---------------------------------------------------------------------------

REASON = "superseded:already_in_target"


class _Bus:
    """A fake bus holding job rows: ``list_jobs`` reads them, ``reclassify`` moves them."""

    actor_urn = "urn:agent:test:operator:1"

    def __init__(self, **jobs):
        self.jobs = jobs
        self.calls = []

    def list_jobs(self, path):
        jid = path.rsplit("/", 1)[-1]
        if jid not in self.jobs:
            raise RuntimeError("404")
        return {"job": self.jobs[jid]}

    def reclassify(self, ids, status, reason, *, fields=None, expected_status=None):
        self.calls.append(
            {"ids": list(ids), "status": status, "reason": reason, "fields": fields, "es": expected_status}
        )
        for jid in ids:
            self.jobs.setdefault(jid, {})["status"] = status
        return {"ok": list(ids)}


def _parent(status="done", reason=None, **extra):
    result = (
        {
            "closure_evidence": {"reason": reason, "by": "closure_sweep/close_superseded_by_proof"},
            "failure_reason": "superseded",
        }
        if reason
        else {}
    )
    return {"id": "dup", "status": status, "result": result, **extra}


def _child_entry(kind="already_in_target"):
    return {
        "job_id": "k2",
        "rule": f"superseded:{kind}",
        "action": supersede.ACT_CANCEL_CHILD,
        "inputs": {"kind": "review:build:x", "repo": "proj", "status": "running", "parent_job_id": "dup"},
    }


class TestM2ChildCancelFollowsTheParent:
    def test_a_child_is_left_alone_while_its_parent_is_still_in_the_chain(self, on):
        for parent in (_parent("done"), _parent("needs-review"), _parent("cancelled", reason="empty_diff")):
            bus = _Bus(dup=parent, k2={"status": "running"})
            with pytest.raises(Refused):
                closure_sweep.cancel_superseded_review_child(bus, _child_entry(), {"job_id": "k2", "repo": "proj"})
            assert bus.calls == []

    def test_a_child_is_cancelled_once_the_parent_close_is_confirmed(self, on):
        bus = _Bus(dup=_parent("cancelled", reason=REASON), k2={"status": "running"})
        closure_sweep.cancel_superseded_review_child(bus, _child_entry(), {"job_id": "k2", "repo": "proj"})
        [call] = bus.calls
        assert call["ids"] == ["k2"] and call["es"] == "running" and call["reason"] == REASON

    def test_the_parents_reason_must_be_this_decisions_reason(self, on):
        bus = _Bus(dup=_parent("cancelled", reason="superseded:newer_sibling"), k2={})
        with pytest.raises(Refused):
            closure_sweep.cancel_superseded_review_child(bus, _child_entry(), {"job_id": "k2"})
        assert bus.calls == []

    def test_an_unreadable_parent_is_a_refusal(self, on):
        bus = _Bus(k2={})
        with pytest.raises(Refused):
            closure_sweep.cancel_superseded_review_child(bus, _child_entry(), {"job_id": "k2"})
        with pytest.raises(Refused):
            closure_sweep.cancel_superseded_review_child(SimpleNamespace(), _child_entry(), {"job_id": "k2"})

    def test_a_decision_naming_no_parent_is_refused(self, on):
        entry = _child_entry()
        del entry["inputs"]["parent_job_id"]
        with pytest.raises(Refused):
            closure_sweep.cancel_superseded_review_child(_Bus(), entry, {"job_id": "k2"})

    @pytest.mark.parametrize("why", ["target_moved", "lane_b", "row_moved"])
    def test_each_refused_close_leaves_the_child_alone(self, fx, on, monkeypatch, why):
        from hive.cp import live_mergetrain

        head = _superseded_pair(fx)
        kids = {"dup": [{"job_id": "k2", "kind": "review:build:x", "status": "running", "repo": "proj"}]}
        decisions, _ = supersede.decide([_row("dup", head=head)], _ctx(fx, children=kids))
        close, cancel = decisions
        tip = close.effect.evidence["target_tip"]
        moved = "f" * 40 if why == "target_moved" else tip
        monkeypatch.setattr(live_mergetrain, "get_port", lambda: SimpleNamespace(current=lambda repo, target: moved))
        bus = _Bus(dup=_parent("done", repo="proj"), k2={"status": "running"})
        if why == "row_moved":
            bus.reclassify = lambda ids, status, reason, **kw: {"skipped_conflict": list(ids)}
        row = {"job_id": "dup", "repo": "riskyeats-v2" if why == "lane_b" else "proj", "status": "done"}
        with pytest.raises(Refused):
            closure_sweep.close_superseded_by_proof(bus, close.as_entry(), row)
        # the executor still runs the next entry, the child's cancel: the parent is not closed, so it refuses
        with pytest.raises(Refused):
            closure_sweep.cancel_superseded_review_child(bus, cancel.as_entry(), {"job_id": "k2", "repo": "proj"})
        assert bus.calls == [] and bus.jobs["k2"]["status"] == "running"

    def test_a_close_the_per_tick_cap_held_back_emits_no_child_cancels(self, fx):
        head = _superseded_pair(fx)
        kids = {
            f"dup{i}": [{"job_id": f"k{i}", "kind": "review:x", "status": "running", "repo": "proj"}] for i in range(2)
        }
        rows = [_row(f"dup{i}", head=head, age=(4 - i) * HOUR) for i in range(2)]
        decisions, summary = supersede.decide(rows, _ctx(fx, children=kids, max_per_tick=1))
        assert [d.job_id for d in decisions] == ["dup0", "k0"] and summary["capped"] == 1

    def test_the_close_handler_itself_cancels_nothing(self, fx, on, monkeypatch):
        from hive.cp import live_mergetrain

        head = _superseded_pair(fx)
        kids = {"dup": [{"job_id": "k2", "kind": "review:x", "status": "running", "repo": "proj"}]}
        [close, _cancel], _ = supersede.decide([_row("dup", head=head)], _ctx(fx, children=kids))
        monkeypatch.setattr(
            live_mergetrain,
            "get_port",
            lambda: SimpleNamespace(current=lambda repo, target: close.effect.evidence["target_tip"]),
        )
        bus = _Bus(dup=_parent("done"), k2={"status": "running"})
        closure_sweep.close_superseded_by_proof(
            bus, close.as_entry(), {"job_id": "dup", "repo": "proj", "status": "done"}
        )
        assert [c["ids"] for c in bus.calls] == [["dup"]]

    def test_the_next_tick_cancels_the_children_of_a_parent_already_closed(self, fx):
        # the parent is gone from the review chain (closed); its running review child is found from the closes the
        # control plane recorded as executed
        kids = {"dup": [{"job_id": "k2", "kind": "review:x", "status": "running", "repo": "proj"}]}
        ctx = dataclasses.replace(_ctx(fx, children=kids), closed_by_supersession={"dup": "already_in_target"})
        decisions, summary = supersede.decide([], ctx)
        [cancel] = decisions
        assert cancel.action == supersede.ACT_CANCEL_CHILD and cancel.job_id == "k2"
        assert cancel.rule == REASON and cancel.inputs["parent_job_id"] == "dup"
        assert summary["children_cancelled"] == 1
        # a dry run closed nothing, so there is nothing to follow up
        dry = dataclasses.replace(ctx, cfg=dataclasses.replace(ctx.cfg, mode="dry_run"))
        assert supersede.decide([], dry)[0] == []

    def test_the_sweep_reads_the_executed_closes_from_the_decision_table(self, fx, on, monkeypatch):
        from hive.cp import runner

        async def no_lifecycle(conn):
            return []

        monkeypatch.setattr(runner, "lifecycle_rows", no_lifecycle)

        class Conn:
            async def execute(self, sql, params=()):
                rows = []
                if "FROM decisions" in sql and supersede.ACT_CLOSE in params:
                    outcome = json.dumps({"executed": True})
                    rows = [("dup", "closure_sweep:superseded:already_in_target", outcome)]

                class Cursor:
                    def fetchall(self_inner):
                        return rows

                return Cursor()

        def get(path):
            if "parent_job_id=dup" in path:
                return {"jobs": [{"id": "k2", "kind": "review:x", "status": "running", "repo": "proj"}], "total": 1}
            return {"jobs": []}

        proof = closure_sweep.git_proof_via(fx.port)
        entries, _ = asyncio.run(closure_sweep.decide(Conn(), [], now=NOW, git_proof=proof, get=get))
        cancels = [e for e in entries if e.get("action") == supersede.ACT_CANCEL_CHILD]
        assert [e["job_id"] for e in cancels] == ["k2"] and cancels[0]["rule"] == REASON

    def test_the_audit_lists_the_children_that_were_open_at_decision_time(self, fx):
        head = _superseded_pair(fx)
        kids = {
            "dup": [
                {"job_id": "k1", "kind": "review:x", "status": "queued", "repo": "proj"},
                {"job_id": "k3", "kind": "review:x", "status": "done", "repo": "proj"},
            ]
        }
        [close, _cancel], _ = supersede.decide([_row("dup", head=head)], _ctx(fx, children=kids))
        assert [c["job_id"] for c in close.effect.evidence["review_children"]] == ["k1"]


# ---------------------------------------------------------------------------
# LOW (c) -- the children of a closing row come from the per-row read
# ---------------------------------------------------------------------------


class TestLowCChildrenReadPerRow:
    def _sweep(self, fx, rows, get):
        proof = closure_sweep.git_proof_via(fx.port)
        entries, _ = asyncio.run(closure_sweep.decide(_FakeConn(), rows, now=NOW, git_proof=proof, get=get))
        return entries

    def test_children_outside_the_tick_window_are_listed_and_recorded(self, fx, on):
        head = _superseded_pair(fx)

        def get(path):
            if "parent_job_id=dup" in path:
                return {"jobs": [{"id": "old-kid", "kind": "review:x", "status": "queued", "repo": "proj"}], "total": 1}
            return {"jobs": []}

        entries = self._sweep(fx, [_row("dup", head=head)], get)
        [close] = [e for e in entries if e.get("action") == supersede.ACT_CLOSE]
        assert [c["job_id"] for c in close["outcome"]["evidence"]["review_children"]] == ["old-kid"]
        assert [e["job_id"] for e in entries if e.get("action") == supersede.ACT_CANCEL_CHILD] == ["old-kid"]

    def test_an_untrusted_children_listing_parks_the_row_instead_of_closing_it(self, fx, on):
        head = _superseded_pair(fx)

        def get(path):
            if "parent_job_id=dup" in path:
                return {"jobs": [], "total": 5}  # truncated: never advance
            return {"jobs": []}

        entries = self._sweep(fx, [_row("dup", head=head)], get)
        assert not [e for e in entries if e.get("action") == supersede.ACT_CLOSE]
        [parked] = [e for e in entries if e.get("job_id") == "dup"]
        assert parked["rule"] == supersede.RULE_UNAVAILABLE and "children" in parked["outcome"]["reason"]

    def test_a_failing_children_read_parks_the_row(self, fx, on):
        head = _superseded_pair(fx)

        def get(path):
            if "parent_job_id=dup" in path:
                raise RuntimeError("bus down")
            return {"jobs": []}

        entries = self._sweep(fx, [_row("dup", head=head)], get)
        assert not [e for e in entries if e.get("action") == supersede.ACT_CLOSE]


# ---------------------------------------------------------------------------
# LOW (b) -- the merge-active reason is constant
# ---------------------------------------------------------------------------


def test_the_merge_active_decision_has_one_identity_for_the_whole_window(fx):
    head = _superseded_pair(fx)
    row = _row("dup", head=head, state="merge_ready")
    first, _ = supersede.decide([row], dataclasses.replace(_ctx(fx), merge_activity={"dup": NOW - 60}))
    later_ctx = dataclasses.replace(_ctx(fx), now=NOW + 300, merge_activity={"dup": NOW - 60})
    later_row = {**row, "entered_at": row["entered_at"]}
    second, _ = supersede.decide([later_row], later_ctx)
    assert first[0].inputs == second[0].inputs and first[0].effect.reason == second[0].effect.reason
    assert first[0].effect.evidence["elapsed_s"] == 60 and second[0].effect.evidence["elapsed_s"] == 360


# ---------------------------------------------------------------------------
# M3 -- an undo sticks
# ---------------------------------------------------------------------------


class TestM3UndoSticks:
    def test_an_undone_row_is_not_proved_and_closed_again_from_the_cache(self, fx):
        head = _superseded_pair(fx)
        rows = [_row("dup", head=head)]
        [close], _ = supersede.decide(rows, _ctx(fx))  # the close that is then undone; its verdict is cached
        assert close.action == supersede.ACT_CLOSE
        undone = [_row("dup", head=head, undone_at=NOW - 60, undone_head=head)]
        decisions, summary = supersede.decide(undone, _ctx(fx))
        assert [d.action for d in decisions] == ["decided"] and decisions[0].rule == supersede.RULE_UNDONE
        assert summary["undone"] == 1 and summary["closed"] == 0

    def test_a_row_whose_own_head_changed_since_the_undo_may_be_superseded_again(self, fx):
        head = _superseded_pair(fx)
        other = "e" * 40
        stale_marker = _row("dup", head=head, undone_at=NOW - 60, undone_head=other)
        [close], _ = supersede.decide([stale_marker], _ctx(fx))
        assert close.action == supersede.ACT_CLOSE

    def test_the_backfill_exposes_the_marker_from_the_rows_closure_evidence(self, tmp_path, monkeypatch):
        from test_judged_head_review_20261109 import NOW as BUS_NOW
        from test_judged_head_review_20261109 import STALE, TIP
        from test_judged_head_review_20261109 import _row as bus_row

        from hive.cp import runner
        from hive.cp.merge_lanes import Lane

        async def work():
            async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
                await runner.ensure_schema(conn)
                await conn.commit()

                async def _load_lanes(_c):
                    return {"graeae-hive": Lane(name="graeae-hive", target="main", targets=("main",))}

                monkeypatch.setattr(runner, "_load_lanes", _load_lanes)
                monkeypatch.setattr(
                    runner, "_delivered_unmerged_sync", lambda checks, _now: {k: (True, TIP) for k in checks}
                )
                row = bus_row(
                    status="needs-review",
                    kind="build:zeroclaw",
                    head_sha=STALE,
                    result={
                        "head_sha": STALE,
                        "base_sha": "d" * 40,
                        "closure_evidence": {"reason": REASON, "undone_at": 123.0, "undone_head": STALE},
                    },
                )
                await runner.backfill_lifecycle(conn, [row], now=BUS_NOW)
                await conn.commit()
                return next(r for r in await runner.lifecycle_rows(conn) if r["job_id"] == "j1")

        facts = asyncio.run(work())
        assert facts["undone_at"] == 123.0 and facts["undone_head"] == STALE


class TestUndoScript:
    def _module(self):
        scripts = Path(__file__).resolve().parents[2] / "scripts"
        if str(scripts) not in sys.path:
            sys.path.insert(0, str(scripts))
        import supersede_undo

        return supersede_undo

    def _job(self, **over):
        evidence = {
            "reason": REASON,
            "git_proven": supersede.PROVEN,
            "by": "closure_sweep/close_superseded_by_proof",
            "was_status": "done",
            "head_sha": "a" * 40,
            "review_children": [{"job_id": "k1", "status": "queued"}, {"job_id": "k2", "status": "running"}],
        }
        evidence.update(over.pop("evidence", {}))
        job = {
            "id": "row",
            "status": "cancelled",
            "result": {"closure_evidence": evidence, "failure_reason": "superseded"},
        }
        job.update(over)
        return job

    def test_a_row_cancelled_later_for_another_reason_is_refused_though_its_evidence_is_stale(self):
        undo = self._module()
        job = self._job()
        job["result"]["failure_reason"] = "operator_cancelled"
        with pytest.raises(SystemExit):
            undo.plan(job)
        job = self._job(evidence={"by": "somebody_else"})
        with pytest.raises(SystemExit):
            undo.plan(job)

    def test_an_already_undone_row_is_refused(self):
        undo = self._module()
        with pytest.raises(SystemExit):
            undo.plan(self._job(evidence={"undone_at": 1.0}))

    def test_apply_guards_the_reopen_and_writes_the_marker(self):
        undo = self._module()
        calls = []
        job = self._job()

        class Client:
            actor_urn = "urn:agent:test:operator:1"

            def list_jobs(self, path):
                if path.endswith("/k1"):
                    return {
                        "id": "k1",
                        "status": "cancelled",
                        "result": {"failure_reason": "superseded:already_in_target"},
                    }
                if path.endswith("/k2"):
                    return {"id": "k2", "status": "running"}  # the cancel never landed
                return job

            def reclassify_raw(self, body):
                calls.append(body)
                return {"ok": body["job_ids"]}

        out = undo.run(Client(), "row", apply=True)
        reopen = calls[0]
        assert reopen["job_ids"] == ["row"] and reopen["status"] == "needs-review"
        assert reopen["expected_status"] == "cancelled"
        marker = reopen["fields"]["closure_evidence"]
        assert marker["undone_head"] == "a" * 40 and marker["undone_by"] == Client.actor_urn and marker["undone_at"]
        assert marker["reason"] == REASON, "the audit record is kept"
        assert [c["job_ids"] for c in calls[1:]] == [["k1"]], "only a child that is cancelled now is re-queued"
        assert [c["job_id"] for c in out["skipped_children"]] == ["k2"]


# ---------------------------------------------------------------------------
# the bus: M1 (peer heads), M3 (undo marker), LOW (a) (superseded_by_job)
# ---------------------------------------------------------------------------

import agent_bus  # noqa: E402
from hive.bus.routers import admin as admin_router  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

ACTOR = "urn:agent:opencode:operator:1"
HEAD = "a" * 40
TIPSHA = "b" * 40
SIBHEAD = "c" * 40
OTHERHEAD = "d" * 40


class BusV3Tests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "bus.db"))
        await self.repo.init(agent_bus.SCHEMA)
        async with self.repo.connection() as tx:
            await self._job(tx, "row", "done", result={"head_sha": HEAD})
            await self._job(
                tx,
                "undone",
                "done",
                result={"head_sha": HEAD, "closure_evidence": {"undone_at": 5.0, "undone_head": HEAD}},
            )
            await self._job(
                tx,
                "moved",
                "done",
                result={"head_sha": OTHERHEAD, "closure_evidence": {"undone_at": 5.0, "undone_head": HEAD}},
            )
            await self._job(tx, "sib", "done", result={"head_sha": SIBHEAD})
            await self._job(tx, "sib-other-repo", "done", repo="mnemos", result={"head_sha": SIBHEAD})
            await self._job(tx, "sib-lane", "done", repo="riskyeats-v2", result={"head_sha": SIBHEAD})
            await self._job(tx, "dep", "queued", depends_on=["row"])
            await tx.commit()

    async def _job(self, tx, jid, status, *, result=None, depends_on=None, repo="graeae-hive"):
        await tx.execute(
            "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, ended_at, repo, head_branch, result, depends_on) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                jid,
                "urn:s",
                "build:zeroclaw",
                status,
                time.time(),
                123.0,
                repo,
                "hv/x",
                json.dumps(result) if result is not None else None,
                json.dumps(depends_on) if depends_on else None,
            ),
        )

    def _proof(self, kind="newer_sibling", **over):
        proof = {"reason": f"superseded:{kind}", "git_proven": supersede.PROVEN, "kind": kind, "head_sha": HEAD}
        proof.update(
            {
                "already_in_target": {"target_tip": TIPSHA},
                "newer_sibling": {"superseded_by": "sib", "sibling_head": SIBHEAD},
                "on_branch_tip": {"superseded_by": "sib", "branch_tip": SIBHEAD},
            }[kind]
        )
        proof.update(over)
        return proof

    async def _close(self, jid, proof, *, job_field="__same__"):
        fields = {"closure_evidence": proof, "failure_reason": "superseded"}
        owner = proof.get("superseded_by")
        if job_field == "__same__":
            job_field = owner
        if job_field:
            fields["superseded_by_job"] = job_field
        req = agent_bus.ReclassifyRequest(
            job_ids=[jid], status="cancelled", reason="superseded", fields=fields, expected_status="done"
        )
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_reclassify_jobs(req, actor=ACTOR)

    async def _status(self, jid):
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT status, depends_on FROM jobs WHERE id=?", (jid,)) as cur:
                return await cur.fetchone()

    # -- M1 ---------------------------------------------------------------

    async def test_the_sibling_head_must_be_the_superseding_rows_own_recorded_head(self):
        out = await self._close("row", self._proof("newer_sibling", sibling_head=OTHERHEAD))
        self.assertEqual(out["skipped_done"], ["row"])
        out = await self._close("row", self._proof("newer_sibling"))
        self.assertEqual(out["ok"], ["row"])

    async def test_the_branch_tip_of_an_owner_close_must_be_the_owners_own_head(self):
        out = await self._close("row", self._proof("on_branch_tip", branch_tip=OTHERHEAD))
        self.assertEqual(out["skipped_done"], ["row"])
        out = await self._close("row", self._proof("on_branch_tip"))
        self.assertEqual(out["ok"], ["row"])

    # -- LOW (a) ----------------------------------------------------------

    async def test_superseded_by_job_must_name_the_proofs_superseding_row(self):
        out = await self._close("row", self._proof("newer_sibling"), job_field="dead")
        self.assertEqual(out["skipped_done"], ["row"])
        out = await self._close("row", self._proof("newer_sibling"), job_field=None)
        self.assertEqual(out["skipped_done"], ["row"], "no replacement named: dependents would be cancelled")
        self.assertEqual((await self._status("dep"))[0], "queued")
        self.assertEqual((await self._status("row"))[0], "done")

    async def test_the_superseding_row_must_be_in_the_same_repo_and_not_lane_b(self):
        for other, sibling_head in (("sib-other-repo", SIBHEAD), ("sib-lane", SIBHEAD)):
            out = await self._close("row", self._proof("newer_sibling", superseded_by=other, sibling_head=sibling_head))
            self.assertEqual(out["skipped_done"], ["row"], other)
        self.assertEqual((await self._status("row"))[0], "done")

    # -- M3 ---------------------------------------------------------------

    async def test_an_undone_row_is_not_superseded_again_at_the_same_head(self):
        out = await self._close("undone", self._proof("already_in_target"))
        self.assertEqual(out["skipped_done"], ["undone"])
        self.assertEqual((await self._status("undone"))[0], "done")

    async def test_an_undone_row_whose_head_changed_may_be_superseded_again(self):
        out = await self._close("moved", self._proof("already_in_target", head_sha=OTHERHEAD))
        self.assertEqual(out["ok"], ["moved"])


# ---------------------------------------------------------------------------
# production wiring: the runner wraps the git_proof seam for tick replay (decision_inputs)
# ---------------------------------------------------------------------------


def test_the_recording_wrapper_keeps_the_git_port_the_supersession_pass_reads():
    """2026-11-13: with decision-input recording on, the runner hands the sweep a recording WRAPPER of git_proof; the
    wrapper hid ``.port`` so ``getattr(git_proof, "port", None)`` was None and the whole supersession pass was silently
    skipped in production (no decision, no summary key, for two deploys)."""
    from hive.cp import closure_sweep, decision_inputs

    class Port:
        def run_git(self, *a):
            return 0, "", ""

    port = Port()
    proof = closure_sweep.git_proof_via(port)
    wrapped = decision_inputs.recorded_call(decision_inputs.SOURCE_GIT_PROOF, proof)
    assert wrapped is not proof
    assert getattr(wrapped, "port", None) is port
    assert getattr(wrapped, "__wrapped__", None) is proof


def test_the_pass_runs_through_the_recording_wrapper(fx, on, monkeypatch):
    from hive.cp import decision_inputs, runner

    head = _superseded_pair(fx)
    lifecycle = [_row("dup", head=head)]
    raw = [
        {
            "id": "dup",
            "status": "done",
            "kind": "build:zeroclaw",
            "repo": "proj",
            "head_branch": "hv/dup",
            "head_sha": head,
            "base_branch": "main",
        }
    ]

    async def fake_lifecycle_rows(conn):
        return [dict(r) for r in lifecycle]

    monkeypatch.setattr(runner, "lifecycle_rows", fake_lifecycle_rows)
    proof = decision_inputs.recorded_call(decision_inputs.SOURCE_GIT_PROOF, closure_sweep.git_proof_via(fx.port))
    entries, _ = asyncio.run(closure_sweep.decide(_FakeConn(), raw, now=NOW, git_proof=proof))
    closes = [e for e in entries if e.get("action") == supersede.ACT_CLOSE]
    assert [e["job_id"] for e in closes] == ["dup"]
