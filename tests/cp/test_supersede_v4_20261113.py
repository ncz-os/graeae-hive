# ruff: noqa: F811  (the shared fixtures are imported by name and used as arguments)
"""The first live tick of the supersession pass (dry_run, 2026-11-13) and lane B's v3 review.

The one proposed close of that tick was wrong: job 01a1cde3 (mnemos, done, awaiting_review) has ``base_branch ==
head_branch``, so its "target" is its own branch and ``merged_via_tip`` -- the head is an ancestor of the branch tip
== the target tip -- is trivially true of ANY row whose own branch advanced. Pinned here from that exact shape:

* a target that is the row's own branch, a target that is not a merge lane's target, and a target ref that does not
  exist are each classified with a CONSTANT reason and never closed, refreshed or proved against;
* a row whose own later commits advanced its branch is never closed by ``on_branch_tip``; a second row that owns the
  tip as ITS OWN delivery still closes it;
* the lane-B v3 list: the 24 h follow-up loop cannot starve, a row without ``own_head_sha`` still gets its age limits,
  the parent check requires the close handler's own evidence, the undo re-queues only what its close cancelled, and
  the backfill's probe reaches every phase row that lacks ``own_head_sha`` quickly.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
from pathlib import Path

import pytest
from test_supersede_20261113 import (  # noqa: F401  (the fixtures are used by name)
    HOUR,
    NOW,
    _clean,
    _ctx,
    _pick,
    _row,
    _superseded_pair,
    _template,
    fx,
    on,
)
from test_supersede_v3_20261113 import _Bus, _child_entry, _parent

from hive.cp import closure_sweep, ghost_rows, supersede
from hive.cp.live_registry import Refused

REASON = "superseded:already_in_target"


# ---------------------------------------------------------------------------
# rule 1 -- a target that is the row's own branch
# ---------------------------------------------------------------------------


def _job_01a1cde3(fx):
    """The exact shape: base == head == the branch; the head ``dd`` is an ancestor of the branch tip ``ef``."""
    fx.branch("hv/bk-mn-18", fx.base)
    dd = fx.commit({"a.txt": "2\n"}, "dd: the row's delivery")
    ef = fx.commit({"z.txt": "a later fix round\n"}, "ef: its own fix-round commit")
    fx.push("hv/bk-mn-18")
    return dd, ef


class TestSelfTarget:
    def test_the_exact_job_shape_is_parked_not_closed_as_merged_via_tip(self, fx):
        dd, ef = _job_01a1cde3(fx)
        row = _row(
            "01a1cde3", head=ef, branch="hv/bk-mn-18", own_head_sha=dd, age=20 * HOUR, target_branch="hv/bk-mn-18"
        )
        # even when the lane (wrongly) lists the branch as a target
        ctx = _ctx(fx, lane_targets={"proj": ("main", "hv/bk-mn-18")})
        decisions, summary = supersede.decide([row], ctx)
        [parked] = decisions
        assert parked.action == "decided" and parked.rule == supersede.RULE_SELF_TARGET
        assert summary["self_target"] == 1 and summary["closed"] == 0 and summary["rederived"] == 0

    def test_the_old_code_path_would_have_closed_it(self, fx):
        # the proof itself IS trivially true here: this is what the park guards against
        dd, ef = _job_01a1cde3(fx)
        proof = supersede.prove_branch_tip(fx.git(), fx.REPO, dd, "hv/bk-mn-18", ef, [], row=_row("x", head=dd))
        assert proof["kind"] == supersede.KIND_MERGED_VIA_TIP

    def test_the_reason_is_constant_across_rows(self, fx):
        dd, ef = _job_01a1cde3(fx)
        rows = [
            _row(
                f"r{i}", head=ef, branch="hv/bk-mn-18", own_head_sha=dd, target_branch="hv/bk-mn-18", age=(5 + i) * HOUR
            )
            for i in range(2)
        ]
        decisions, _ = supersede.decide(rows, _ctx(fx))
        assert len({d.effect.reason for d in decisions}) == 1 and len({d.rule for d in decisions}) == 1

    def test_it_asks_git_nothing(self, fx):
        dd, ef = _job_01a1cde3(fx)
        row = _row("r", head=ef, branch="hv/bk-mn-18", own_head_sha=dd, target_branch="hv/bk-mn-18")
        fx.port.calls.clear()
        supersede.decide([row], _ctx(fx))
        assert fx.port.calls == []


class TestTargetNotALane:
    def test_a_target_no_lane_merges_into_is_parked_with_a_constant_reason(self, fx):
        fx.branch("release/x", fx.base)
        fx.push("release/x")
        head = _superseded_pair(fx)
        row = _row("r", head=head, target_branch="release/x", age=20 * HOUR)
        decisions, summary = supersede.decide([row], _ctx(fx))
        parked = decisions[0]  # its age limits still follow (v5): a re-derivation, no close
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE] == []
        assert parked.rule == supersede.RULE_TARGET_NOT_LANE and parked.effect.reason == (
            "the row's target is not a merge lane's target"
        )
        assert summary["target_not_lane"] == 1 and summary["closed"] == 0 and summary["base_stale"] == 0

    def test_a_lane_pattern_matches_a_glob_target(self, fx):
        head = _superseded_pair(fx)
        fx.branch("hv/ncz-rc4", fx.sha("main"))
        fx.push("hv/ncz-rc4")
        row = _row("r", head=head, target_branch="hv/ncz-rc4")
        decisions, _ = supersede.decide([row], _ctx(fx, lane_targets={"proj": ("hv/ncz-*",)}))
        assert [d.action for d in decisions] == [supersede.ACT_CLOSE]

    def test_no_lanes_known_parks_every_row_the_safe_way_for_a_broken_wiring_to_fail(self, fx):
        head = _superseded_pair(fx)
        decisions, summary = supersede.decide([_row("r", head=head)], _ctx(fx, lane_targets={}))
        assert [d.rule for d in decisions] == [supersede.RULE_TARGET_NOT_LANE] and summary["closed"] == 0

    def test_the_sweep_reads_the_lanes_from_the_runner(self, fx, on, monkeypatch):
        from hive.cp import runner

        head = _superseded_pair(fx)

        async def no_lanes(_conn):
            return {}

        monkeypatch.setattr(runner, "_load_lanes_recorded", no_lanes)
        from test_supersede_20261113 import _sweep

        entries = _sweep([_row("dup", head=head)], fx.port)
        assert not [e for e in entries if e.get("action") == supersede.ACT_CLOSE]
        rules = [e["rule"] for e in entries if e.get("job_id") == "dup"]
        assert rules[0] == supersede.RULE_TARGET_NOT_LANE and supersede.ACT_CLOSE not in rules


class TestStaleTarget:
    def test_a_target_ref_that_does_not_exist_is_classified_never_closed_or_refreshed(self, fx):
        head = _superseded_pair(fx)
        row = _row("r", head=head, target_branch="hv/ncz-rc4-integration-20261107", age=20 * HOUR)
        decisions, summary = supersede.decide(
            [row], _ctx(fx, lane_targets={"proj": ("main", "hv/ncz-rc4-integration-20261107")})
        )
        [parked] = decisions
        assert parked.rule == supersede.RULE_STALE_TARGET
        assert parked.effect.reason == "the target branch does not exist in the repository"
        assert parked.effect.evidence["repo"] == "proj"
        assert parked.effect.evidence["target_ref"] == "refs/heads/hv/ncz-rc4-integration-20261107"
        assert summary["stale_target"] == 1 and summary["unavailable"] == 0
        assert summary["closed"] == 0 and summary["base_stale"] == 0 and summary["rederived"] == 0

    def test_it_is_a_stale_target_even_when_the_lane_does_not_list_it(self, fx):
        head = _superseded_pair(fx)
        row = _row("r", head=head, target_branch="hv/gone")
        [parked], summary = supersede.decide([row], _ctx(fx))
        assert parked.rule == supersede.RULE_STALE_TARGET and summary["target_not_lane"] == 0

    def test_the_count_reaches_the_sweep_summary(self, fx, on):
        from test_supersede_20261113 import _sweep

        head = _superseded_pair(fx)
        entries = _sweep([_row("r", head=head, target_branch="hv/gone")], fx.port)
        summary = next(e for e in entries if e["rule"] == closure_sweep.RULE_SUMMARY)
        assert summary["outcome"]["supersede"]["stale_target"] == 1


# ---------------------------------------------------------------------------
# rule 2 -- on_branch_tip needs ANOTHER row that owns the tip as its own delivery
# ---------------------------------------------------------------------------


class TestOnBranchTipNeedsAnotherOwner:
    def _branch(self, fx):
        fx.branch("hv/m", fx.base)
        m1 = fx.commit({"a.txt": "2\n"}, "m1: the row's delivery")
        m2 = fx.commit({"b.txt": "2\n"}, "m2: its own later commit")
        fx.push("hv/m")
        return m1, m2

    def test_a_row_whose_own_later_commits_advanced_the_branch_is_never_closed_by_them(self, fx):
        m1, m2 = self._branch(fx)
        # the newest row on its branch is judged at the live tip m2; its own delivery was m1; no other row
        row = _row("only", head=m2, branch="hv/m", own_head_sha=m1, age=20 * HOUR)
        decisions, _ = supersede.decide([row], _ctx(fx))
        assert [d for d in decisions if d.action == supersede.ACT_CLOSE] == []

    def test_a_second_row_that_owns_the_tip_as_its_own_delivery_still_supersedes(self, fx):
        m1, m2 = self._branch(fx)
        first = _row("first", head=m1, branch="hv/m", age=20 * HOUR)
        second = _row("second", head=m2, branch="hv/m", age=HOUR, delivered=NOW - HOUR)
        closes = [d for d in supersede.decide([first, second], _ctx(fx))[0] if d.action == supersede.ACT_CLOSE]
        assert [(d.job_id, d.effect.evidence["kind"], d.effect.evidence["superseded_by"]) for d in closes] == [
            ("first", "on_branch_tip", "second")
        ]


# ---------------------------------------------------------------------------
# lane B's v3 list
# ---------------------------------------------------------------------------


class TestFollowUpCannotStarve:
    def _ctx(self, fx, parents, kids_of, reads):
        def children_of(parent):
            reads.append(parent)
            return kids_of(parent)

        ctx = _ctx(fx)
        return dataclasses.replace(ctx, closed_by_supersession=parents, children_of=children_of)

    def test_parents_with_no_open_children_are_dropped_so_the_walk_reaches_the_ones_behind(self, fx):
        parents = {f"p{i:02d}": "already_in_target" for i in range(30)}  # newest first
        open_kid = [{"job_id": "kid", "kind": "review:x", "status": "running", "repo": "proj"}]
        reads: list[str] = []
        ctx = self._ctx(fx, parents, lambda p: open_kid if p == "p27" else [], reads)
        first, _ = supersede.decide([], ctx)
        assert first == [] and len(reads) == supersede.MAX_CHILD_FOLLOWUPS  # the first 25 had nothing open
        reads.clear()
        second, summary = supersede.decide([], ctx)
        assert [d.job_id for d in second] == ["kid"] and summary["children_cancelled"] == 1
        assert reads == ["p25", "p26", "p27", "p28", "p29"], "the dropped parents are not read again"

    def test_a_parent_that_still_has_an_open_child_is_read_again_next_tick(self, fx):
        parents = {"p": "already_in_target"}
        kids = [{"job_id": "kid", "kind": "review:x", "status": "running", "repo": "proj"}]
        reads: list[str] = []
        ctx = self._ctx(fx, parents, lambda p: kids, reads)
        for _ in range(2):
            decisions, _ = supersede.decide([], ctx)
            assert [d.job_id for d in decisions] == ["kid"]
        assert reads == ["p", "p"]

    def test_an_unreadable_listing_is_asked_again_not_dropped(self, fx):
        reads: list[str] = []
        ctx = self._ctx(fx, {"p": "already_in_target"}, lambda p: None, reads)
        supersede.decide([], ctx)
        supersede.decide([], ctx)
        assert reads == ["p", "p"]

    def test_the_parents_are_read_newest_close_first(self):
        class Conn:
            sql = ""

            async def execute(self, sql, params=()):
                Conn.sql = sql

                class Cursor:
                    def fetchall(self_inner):
                        return [
                            ("new", "closure_sweep:superseded:already_in_target", json.dumps({"executed": True})),
                            ("old", "closure_sweep:superseded:newer_sibling", json.dumps({"executed": True})),
                            ("new", "closure_sweep:superseded:newer_sibling", json.dumps({"executed": True})),
                        ]

                return Cursor()

        found = asyncio.run(closure_sweep._closed_by_supersession(Conn(), now=NOW))
        assert "ORDER BY created_at DESC" in Conn.sql
        assert list(found) == ["new", "old"] and found["new"] == "already_in_target"

    def test_a_parent_back_in_the_chain_is_not_followed_up(self, fx):
        head = _superseded_pair(fx)
        kids = [{"job_id": "kid", "kind": "review:x", "status": "running", "repo": "proj"}]
        reads: list[str] = []
        ctx = self._ctx(fx, {"dup": "already_in_target"}, lambda p: kids, reads)
        # the undo put 'dup' back in the review chain (and it is not superseded again: it carries the marker)
        row = _row("dup", head=head, undone_at=NOW - 60, undone_head=head)
        decisions, _ = supersede.decide([row], ctx)
        assert [d.rule for d in decisions] == [supersede.RULE_UNDONE] and reads == []


class TestAgeLimitsWithoutAnOwnHead:
    """v5 (lane B): an action must name the row's OWN head, so a row without one is classified, never acted on."""

    def _row(self, fx, age):
        fx.branch("hv/real", fx.base)
        head = fx.commit({"z.txt": "unique\n"}, "real work")
        fx.push("hv/real")
        row = _row("old", head=head, branch="hv/real", age=age)
        del row["own_head_sha"]
        return row

    def test_a_row_waiting_for_its_review_is_parked_not_acted_on(self, fx):
        decisions, summary = supersede.decide([self._row(fx, 2.5 * HOUR)], _ctx(fx, pick=lambda r: _pick(r)))
        assert [(d.rule, d.action) for d in decisions] == [(supersede.RULE_HEAD_MISMATCH, "decided")]
        assert summary["review_escalated"] == 0 and summary["closed"] == 0

    def test_a_stale_unreviewed_row_is_not_re_derived_at_a_head_that_may_be_another_jobs(self, fx):
        decisions, summary = supersede.decide([self._row(fx, 7 * HOUR)], _ctx(fx))
        assert [d.action for d in decisions] == ["decided"] and summary["rederived"] == 0

    def test_nothing_is_proved_or_closed_without_the_head(self, fx):
        head = _superseded_pair(fx)
        row = _row("dup", head=head, age=3 * HOUR)
        del row["own_head_sha"]
        decisions, summary = supersede.decide([row], _ctx(fx))
        assert [d.action for d in decisions] == ["decided"] and summary["proofs"] == 0

    def test_a_merge_ready_row_is_still_classified(self, fx):
        row = self._row(fx, 2 * HOUR)
        row["state"] = "merge_ready"
        decisions, summary = supersede.decide([row], _ctx(fx))
        assert supersede.RULE_MERGE_BLOCKED in [d.rule for d in decisions] and summary["merge_blocked"]


class TestParentCheckIsStrict:
    def test_the_parents_failure_reason_must_be_superseded(self, on):
        parent = _parent("cancelled", reason=REASON)
        parent["result"]["failure_reason"] = "operator_cancelled"
        with pytest.raises(Refused):
            closure_sweep.cancel_superseded_review_child(_Bus(dup=parent, k2={}), _child_entry(), {"job_id": "k2"})

    def test_the_evidence_must_be_the_close_handlers_own(self, on):
        parent = _parent("cancelled", reason=REASON)
        parent["result"]["closure_evidence"]["by"] = "somebody_else"
        with pytest.raises(Refused):
            closure_sweep.cancel_superseded_review_child(_Bus(dup=parent, k2={}), _child_entry(), {"job_id": "k2"})

    def test_an_undone_parent_is_not_confirmed_closed(self, on):
        parent = _parent("cancelled", reason=REASON)
        parent["result"]["closure_evidence"]["undone_at"] = 5.0
        bus = _Bus(dup=parent, k2={"status": "running"})
        with pytest.raises(Refused):
            closure_sweep.cancel_superseded_review_child(bus, _child_entry(), {"job_id": "k2", "repo": "proj"})
        assert bus.calls == []

    def test_a_confirmed_parent_still_lets_the_child_go(self, on):
        bus = _Bus(dup=_parent("cancelled", reason=REASON), k2={"status": "running"})
        closure_sweep.cancel_superseded_review_child(bus, _child_entry(), {"job_id": "k2", "repo": "proj"})
        assert [c["ids"] for c in bus.calls] == [["k2"]]


class TestUndoRequeuesOnlyWhatItsCloseCancelled:
    def _undo(self):
        import sys

        scripts = Path(__file__).resolve().parents[2] / "scripts"
        if str(scripts) not in sys.path:
            sys.path.insert(0, str(scripts))
        import supersede_undo

        return supersede_undo

    def _job(self):
        evidence = {
            "reason": REASON,
            "git_proven": supersede.PROVEN,
            "by": supersede.CLOSE_BY,
            "was_status": "done",
            "head_sha": "a" * 40,
            "review_children": [{"job_id": "k1", "status": "queued"}, {"job_id": "k2", "status": "running"}],
        }
        return {
            "id": "row",
            "status": "cancelled",
            "result": {"closure_evidence": evidence, "failure_reason": "superseded"},
        }

    def _client(self, calls, *, reopen_ok=True, kids=None):
        job = self._job()
        kids = kids or {
            "k1": {"status": "cancelled", "result": {"failure_reason": "superseded:already_in_target"}},
            "k2": {"status": "cancelled", "result": {"failure_reason": "operator cancelled it"}},
        }

        class Client:
            actor_urn = "urn:agent:test:operator:1"

            def list_jobs(self, path):
                jid = path.rsplit("/", 1)[-1]
                return job if jid == "row" else {"id": jid, **kids[jid]}

            def reclassify_raw(self, body):
                calls.append(body)
                return {"ok": body["job_ids"] if reopen_ok or body["job_ids"] != ["row"] else []}

        return Client()

    def test_a_reopen_the_bus_did_not_confirm_touches_nothing_else(self):
        undo, calls = self._undo(), []
        out = undo.run(self._client(calls, reopen_ok=False), "row", apply=True)
        assert [c["job_ids"] for c in calls] == [["row"]] and out["stopped"] == "reopen_not_confirmed"

    def test_a_child_cancelled_for_another_reason_is_not_brought_back(self):
        undo, calls = self._undo(), []
        out = undo.run(self._client(calls), "row", apply=True)
        assert [c["job_ids"] for c in calls] == [["row"], ["k1"]]
        assert [c["job_id"] for c in out["skipped_children"]] == ["k2"]


# ---------------------------------------------------------------------------
# (f) the backfill reaches every phase row that lacks own_head_sha
# ---------------------------------------------------------------------------


def _stored(jid, state="awaiting_review", facts=None, entered_at=1.0):
    return {"job_id": jid, "state": state, "entered_at": entered_at, "facts": json.dumps(facts or {})}


class TestOwnHeadCoverage:
    def test_the_probe_states_are_the_supersession_phases(self):
        assert ghost_rows.OWN_HEAD_STATES == supersede.PHASES

    def test_rows_lacking_the_fact_come_first_in_their_own_quota(self):
        stored = [_stored(f"h{i}", facts={"own_head_sha": "a" * 40}, entered_at=i) for i in range(40)]
        stored += [_stored(f"m{i}", entered_at=100 + i) for i in range(60)]
        picked = ghost_rows.absent_candidates(stored, [], limit=25, head_limit=100, now=NOW)
        assert picked[:60] == [f"m{i}" for i in range(60)] and len(picked) == 85
        assert not set(picked[60:]) & {f"m{i}" for i in range(60)}

    def test_without_a_head_quota_nothing_changes(self):
        stored = [_stored(f"m{i}", entered_at=i) for i in range(60)]
        assert len(ghost_rows.absent_candidates(stored, [], limit=25)) == 25

    def test_other_phases_and_rows_already_probed_recently_are_not_in_the_quota(self):
        stored = [_stored("closed-ish", state="queued"), _stored("recent"), _stored("old")]
        picked = ghost_rows.absent_candidates(
            stored, [], limit=0, head_limit=10, now=NOW, probed={"recent": NOW - 60, "old": NOW - 7200}
        )
        assert picked == ["old"]

    def test_one_pass_refreshes_every_headless_row_and_the_backfill_writes_the_head(self, tmp_path, monkeypatch):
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
                # sixty stored rows, none carrying the fact, none in the listing
                rows = [
                    bus_row(
                        id=f"j{i}",
                        job_id=f"j{i}",
                        status="needs-review",
                        kind="build:zeroclaw",
                        head_branch=f"hv/b{i}",
                        head_sha=STALE,
                        result={"head_sha": STALE, "base_sha": "d" * 40},
                    )
                    for i in range(60)
                ]
                await runner.backfill_lifecycle(conn, rows, now=BUS_NOW)
                await conn.execute("UPDATE lifecycle SET inputs_json = '{}'")
                await conn.commit()
                by_id = {r["id"]: r for r in rows}

                def probe(job_id):
                    return 200, by_id[job_id]

                report, fetched = await ghost_rows.reconcile_absent_rows(
                    conn, [{"id": "unrelated"}], now=BUS_NOW, probe=probe, probed={}
                )
                await runner.backfill_lifecycle(
                    conn, [{"id": "unrelated", "status": "queued", "kind": "x"}, *fetched], now=BUS_NOW
                )
                await conn.commit()
                return report, [r for r in await runner.lifecycle_rows(conn) if r["job_id"].startswith("j")]

        report, lifecycle = asyncio.run(work())
        assert report["refreshed"] == 60, "beyond the 25-a-pass general limit"
        assert all(r.get("own_head_sha") == STALE for r in lifecycle) and len(lifecycle) == 60
