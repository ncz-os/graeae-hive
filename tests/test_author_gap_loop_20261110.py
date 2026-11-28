"""Loop pins for :mod:`hive.cp.author_gap` (port 5, retirement row 17).

Tests first: the wiring characterisation (the doctor's factory, moved), the
decide's entry/explanation shapes (each plan family one pin), the summary's
``unexplained == []`` proof, and the live handler's guards (durable store, kill
switch, lane B, the entry cap replayed fail closed, the re-decide that never
trusts the entry). The live-board replay runs the captured 2026-11-02 board
(``tests/fixtures/author_gap_live_20261102.json`` -- the evidence the module
was written for) through the loop: every row must leave exactly one entry and
the same decision twice.

The core (``doctor_author_gap.plan``/``Runner``) is NOT under test here -- it
is the doctor's own shared implementation. Only the loop integration is.

Async tests use ``unittest.IsolatedAsyncioTestCase`` (the repo's pattern; no
pytest-asyncio required).
"""

from __future__ import annotations

import json
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from hive.cp import author_gap as ag
from hive.cp import live_registry, matrix

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "author_gap_live_20261102.json"
SHA_A = "a" * 40
SHA_B = "b" * 40
NOW = 1_762_000_000.0


class FakeState:
    """The durable kv the Runner keeps its ledger and valve in."""

    def __init__(self, *, loaded_ok: bool = True, persist_ok: bool = True) -> None:
        self.data: dict[str, Any] = {}
        self.loaded_ok = loaded_ok
        self.persist_ok = persist_ok

    def value(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set_value(self, key: str, value: Any, ttl: float | None = None) -> None:
        self.data[key] = value


class Env:
    """The doctor's collaborators replaced by recorders."""

    def __init__(self) -> None:
        self.state = FakeState()
        self.kids: dict[str, list[dict]] = {}
        self.reviews: dict[str, list[dict]] = {}
        self.descends: dict[str, dict[str, bool]] = {}
        self.jobs: dict[str, dict] = {}
        self.grind: set[str] = set()
        self.routing: dict[str, Any] = {"minimax": "usable", "deepseek_peak": False, "codex": False}
        self.submitted: list[dict] = []
        self.patched: list[tuple[str, dict]] = []
        self.cancelled: list[tuple[str, dict, str, dict]] = []
        self.reclassified: list[tuple[str, str, str]] = []
        self.grind_specs = 0

    def patches(self) -> list[tuple[Any, str, Any]]:
        """(module, attribute, replacement) triples for the doctor's wiring seam."""
        from hive.core import doctor_core
        from hive.workers import doctor_remediation as dr
        from hive.workers import doctor_review

        real_read_review = dr.read_review

        def read_review(row, child, tip=None):
            if "_reading" in child:
                return child["_reading"]
            return real_read_review(row, child, tip=tip)

        def grind_spec(*args, **kwargs):
            self.grind_specs += 1
            return {
                "parent_job_id": "01parent-0000",
                "head_branch": "hv/fix-target",
                "base_branch": "main",
                "preferred_models": ["qwen38"],
                "kind": "fix",
                "description": "fix it",
            }

        return [
            (doctor_core, "STATE", self.state),
            (doctor_core, "needs_review_child_jobs", lambda row: list(self.kids.get(str(row.get("id") or ""), []))),
            (doctor_core, "needs_review_child_review_jobs", lambda row: list(self.reviews.get(str(row.get("id") or ""), []))),
            (doctor_review, "virtual_children", lambda row: []),
            (
                doctor_core,
                "author_gap_descends",
                lambda row, old, new: (self.descends.get(str(row.get("id") or "")) or {}).get(new),
            ),
            (doctor_core, "author_gap_routing", lambda: dict(self.routing)),
            (doctor_core, "chain_job", lambda jid: self.jobs.get(str(jid or ""))),
            (
                doctor_core,
                "patch_row_result",
                lambda row, updates: (self.patched.append((str(row.get("id")), dict(updates))), True)[1],
            ),
            (
                doctor_core,
                "submit_job_spec",
                lambda spec: (self.submitted.append(dict(spec)), (200, {"id": f"new{len(self.submitted)}"}))[1],
            ),
            (
                doctor_core,
                "remediate_cancel_with_fields",
                lambda jid, fields, reason, expected: (
                    self.cancelled.append((jid, dict(fields), reason, dict(expected))),
                    (200, {}),
                )[1],
            ),
            (
                doctor_core,
                "remediate_reclassify",
                lambda jid, status, reason, override, override_reason: (
                    self.reclassified.append((jid, status, reason)),
                    (200, {"ok": [jid]}),
                )[1],
            ),
            (dr, "_marked_within", lambda state_, key, ttl, now_: any(jid in str(key) for jid in self.grind)),
            (dr, "read_review", read_review),
            (dr, "grind_spec", grind_spec),
        ]


class EnvBase(unittest.IsolatedAsyncioTestCase):
    """Every test runs with the doctor's wiring seam recorded in ``self.env``."""

    def setUp(self) -> None:
        super().setUp()
        self.env = Env()
        for target, attr, repl in self.env.patches():
            patcher = mock.patch.object(target, attr, repl)
            patcher.start()
            self.addCleanup(patcher.stop)

    def patch_env(self, name: str, value: str | None) -> None:
        patcher = mock.patch.dict("os.environ", {name: value})
        patcher.start()
        self.addCleanup(patcher.stop)


def work_row(jid: str = "01aaaaaaaaaa-0000", **over: Any) -> dict:
    row = {
        "id": jid,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "head_branch": "hv/topic",
        "base_branch": "main",
        "repo": "mnemos",
        "project": "mnemos",
        "result": {
            "head_sha": SHA_A,
            "commits": [{"sha": SHA_A}],
            "remote_sha": SHA_A,
            "remote_verified": True,
            "pushed": True,
            "branch": "hv/topic",
            "repo": "mnemos",
        },
    }
    row.update(over)
    return row


def verify_row(jid: str = "01bbbbbbbbbb-0000", **over: Any) -> dict:
    row = {
        "id": jid,
        "kind": "verify:build:zeroclaw",
        "status": "needs-review",
        "parent_job_id": "01aaaaaaaaaa-0000",
        "repo": "mnemos",
        "project": "mnemos",
        "result": {"summary": "no suite known", "tip": SHA_A, "repo": "mnemos"},
    }
    row.update(over)
    return row


def fix_child(cid: str = "01cccccccccc-0000", **over: Any) -> dict:
    from hive.workers import doctor_remediation as dr

    child = {
        "id": cid,
        "kind": dr.FIX,
        "status": "done",
        "parent_job_id": "01aaaaaaaaaa-0000",
        "head_branch": "hv/topic",  # fixes commit on the row's own branch
        "result": {
            "head_sha": SHA_B,
            "commits": [{"sha": SHA_B}],
            "remote_sha": SHA_B,
            "remote_verified": True,
            "pushed": True,
        },
    }
    child.update(over)
    return child


def review_child(cid: str = "01dddddddddd-0000", **over: Any) -> dict:
    child = {
        "id": cid,
        "kind": "review:build:zeroclaw",
        "status": "needs-review",
        "claimed_model": "deepseek-chat",
        "parent_job_id": "01aaaaaaaaaa-0000",
        "result": {},
    }
    child.update(over)
    return child


def request_changes_reading() -> dict:
    return {
        "verdict": "request_changes",
        "ended_at": NOW - 7200.0,
        "blocking": [{"path": "x.py", "line": 1}],
        "head": SHA_A,
    }


def entries_for(entries: list[dict], *, action: str | None = None, rule: str | None = None) -> list[dict]:
    out = []
    for entry in entries:
        if action is not None and entry.get("action") != action:
            continue
        if rule is not None and entry.get("rule") != rule:
            continue
        out.append(entry)
    return out


# ---------------------------------------------------------------------------
# The wiring (the doctor's factory, moved).
# ---------------------------------------------------------------------------


class WiringTests(EnvBase):
    def test_wire_builds_the_doctors_runner_with_the_doctors_collaborators(self):
        from hive.core import doctor_core

        runner = ag.wire(now=NOW)
        assert runner is not None
        assert runner.state is doctor_core.STATE
        assert runner.now == NOW
        assert runner.submit is doctor_core.submit_job_spec
        assert runner.patch_result is doctor_core.patch_row_result
        assert runner.cancel is doctor_core.remediate_cancel_with_fields
        assert runner.reclassify is doctor_core.remediate_reclassify
        assert runner.job_lookup is doctor_core.chain_job
        # the doctors mirror probe first, the control planes merge port when the
        # mirror cannot answer (2026-11-11: the runner has no HIVE_GIT_BASE)
        assert runner.descends is ag._descends
        seen = []
        doctor_core.author_gap_descends = lambda row, old, new: seen.append((old, new)) or True
        assert runner.descends({"repo": "r"}, "a", "b") is True and seen == [("a", "b")]

    def test_the_doctors_factory_passes_the_doctors_own_seam_set(self):
        from hive.workers import doctor
        from hive.workers import doctor_author_gap as gap

        captured = {}

        class Runner:
            def __init__(self, **kwargs):
                captured.update(kwargs)

            def release_finished(self):
                return None

        with mock.patch.object(gap, "Runner", Runner), mock.patch.object(gap, "ENABLED", True):
            doctor._author_gap_runner(dry_run=True, now=NOW)
        assert captured["state"] is doctor.STATE
        assert captured["submit"] is doctor.submit_job_spec
        assert captured["patch_result"] is doctor._patch_row_result
        assert captured["cancel"] is doctor._remediate_cancel_with_fields
        assert captured["reclassify"] is doctor._remediate_reclassify
        assert captured["job_lookup"] is doctor._chain_job
        assert captured["descends"] is doctor._author_gap_descends
        assert captured["routing"] is doctor._author_gap_routing

    def test_wire_releases_the_valve_at_construction_like_the_doctor_factory(self):
        from hive.workers import doctor_author_gap as gap

        self.env.state.data[gap.OPEN_KEY] = {
            "01dead000000": {"row": "01aaaaaaaaaa-0000", "at": 1.0},
            "01live0000000": {"row": "01aaaaaaaaaa-0000", "at": time.time()},
        }
        self.env.jobs["01live0000000"] = {"id": "01live0000000", "status": "running"}
        runner = ag.wire(now=time.time())
        kept = runner.open_fixes()
        assert "01dead000000" not in kept
        assert "01live0000000" in kept

    def test_wire_is_none_when_the_core_switch_is_off(self):
        from hive.workers import doctor_author_gap as gap

        with mock.patch.object(gap, "ENABLED", False):
            assert ag.wire(now=1.0) is None


# ---------------------------------------------------------------------------
# The decide: one entry per row, every other row explained.
# ---------------------------------------------------------------------------


class DecideTests(EnvBase):
    async def test_off_silences_the_decide(self):
        self.patch_env(ag.MODE_ENV, "off")
        entries, reason = await ag.decide(None, [work_row()], now=NOW)
        assert entries == []
        assert reason and "off" in reason

    async def test_a_non_durable_store_refuses_the_plan(self):
        self.env.state.loaded_ok = False
        entries, reason = await ag.decide(None, [work_row()], now=NOW)
        assert entries == []
        assert reason and "durable" in reason

    async def test_malformed_and_lane_b_rows_are_explained(self):
        # calliope is lane B to the live gate (exclusion_reason) but NOT to the
        # core's own candidate filter: exactly the rows the lane-b rule covers
        lane = work_row("01eeeeeeeeee-0000", repo="calliope", project="calliope")
        entries, reason = await ag.decide(None, [{"kind": "build:zeroclaw", "status": "needs-review"}, lane], now=1.0)
        assert reason is None
        rules = {e["rule"] for e in entries if e["action"] == ag.ACTION_EXPLAINED and e.get("job_id")}
        assert ag.RULE_LANE_B in rules
        malformed = [e for e in entries if e["rule"] == ag.RULE_MALFORMED]
        assert malformed and malformed[0]["job_id"] is None

    async def test_an_adoptable_fix_makes_an_adopt_entry(self):
        row = work_row()
        child = fix_child()
        self.env.kids[row["id"]] = [child]
        self.env.descends[row["id"]] = {SHA_B: True}
        entries, reason = await ag.decide(None, [row], now=NOW)
        assert reason is None
        acts = entries_for(entries, action=ag.ACT_ADOPT)
        assert len(acts) == 1
        entry = acts[0]
        assert entry["rule"] == ag.RULE_AUTHOR_GAP
        assert entry["inputs"]["plan"]["adopt"]["child"] == child["id"]
        assert entry["inputs"]["plan"]["adopt"]["to"] == SHA_B
        assert entry["inputs"]["allow_submit"] is False

    async def test_an_unproven_descent_is_never_adopted(self):
        row = work_row()
        self.env.kids[row["id"]] = [fix_child()]
        self.env.descends[row["id"]] = {SHA_B: None}  # unknown ancestry: never adopted
        entries, _ = await ag.decide(None, [row], now=NOW)
        assert entries_for(entries, action=ag.ACT_ADOPT) == []
        assert any(e["rule"] == ag.RULE_WAIT for e in entries if e.get("job_id"))

    async def test_a_superseded_marker_makes_a_supersede_entry(self):
        row = work_row()
        row["result"]["superseded_by"] = {"job": "01target00000-0000", "reason": "replaced"}
        self.env.jobs["01target00000-0000"] = {
            "id": "01target00000-0000",
            "status": "done",
            "head_branch": "hv/topic",
            "repo": "mnemos",
            "result": {"repo": "mnemos"},
        }
        entries, _ = await ag.decide(None, [row], now=1.0)
        acts = entries_for(entries, action=ag.ACT_SUPERSEDE)
        assert len(acts) == 1
        assert acts[0]["inputs"]["plan"]["evidence"]["superseded_by"] == "01target00000-0000"

    async def test_an_invalid_marker_is_explained_not_acted(self):
        row = work_row()
        row["result"]["superseded_by"] = {"job": "01missing0000-0000"}
        self.env.jobs.clear()  # the bus does not hold the named row
        entries, _ = await ag.decide(None, [row], now=1.0)
        assert entries_for(entries, action=ag.ACT_SUPERSEDE) == []
        waits = entries_for(entries, rule=ag.RULE_WAIT)
        assert waits and "marker invalid" in waits[0]["inputs"]["reason"]

    async def test_a_finished_verify_row_settles(self):
        from hive.core import verification

        with mock.patch.object(verification, "kind_for", lambda repo: ("pytest", "has a suite")):
            row = verify_row()
            self.env.jobs[row["parent_job_id"]] = work_row()
            entries, _ = await ag.decide(None, [row], now=1.0)
        acts = entries_for(entries, action=ag.ACT_SETTLE_VERIFY)
        assert len(acts) == 1
        plan = acts[0]["inputs"]["plan"]
        assert plan["reset_tip"] == SHA_A
        assert plan["parent"] == row["parent_job_id"]

    async def test_a_verify_answer_that_is_not_classified_waits(self):
        from hive.core import verification

        with mock.patch.object(verification, "kind_for", lambda repo: ("pytest", "has a suite")):
            row = verify_row()
            row["result"]["summary"] = "3 failed"
            self.env.jobs[row["parent_job_id"]] = work_row()
            entries, _ = await ag.decide(None, [row], now=1.0)
        assert entries_for(entries, action=ag.ACT_SETTLE_VERIFY) == []
        assert any(e["rule"] == ag.RULE_WAIT for e in entries if e.get("job_id"))

    async def test_a_request_changes_row_dispatches_one_fix_with_the_cap(self):
        row = work_row()
        self.env.reviews[row["id"]] = [review_child(_reading=request_changes_reading())]
        entries, _ = await ag.decide(None, [row], now=NOW)
        acts = entries_for(entries, action=ag.ACT_DISPATCH)
        assert len(acts) == 1
        entry = acts[0]
        assert entry["rule"] == ag.RULE_AUTHOR_GAP
        assert entry["inputs"]["allow_submit"] is True
        assert entry["inputs"]["plan"]["spec"]["head_branch"] == "hv/fix-target"
        assert entry["inputs"]["plan"]["spec"]["idempotency_key"].startswith("doctor-authorgap:")

    async def test_the_submit_cap_accounts_across_the_sweep(self):
        """One free valve slot: the second dispatch plan is capped fail-closed."""
        from hive.workers import doctor_author_gap as gap

        self.env.state.data[gap.OPEN_KEY] = {
            f"01open{n:03d}0000-0000": {"row": "01other-0000", "at": NOW} for n in range(gap.max_open() - 1)
        }
        row_a = work_row("01aaaaaaaaaa-0000")
        row_b = work_row("01aaaaaaaabb-0000")
        self.env.reviews[row_a["id"]] = [review_child("01dddd000001-0000", _reading=request_changes_reading())]
        self.env.reviews[row_b["id"]] = [review_child("01dddd000002-0000", _reading=request_changes_reading())]
        entries, _ = await ag.decide(None, [row_a, row_b], now=NOW)
        acts = entries_for(entries, action=ag.ACT_DISPATCH)
        assert [e["inputs"]["allow_submit"] for e in acts] == [True, False]

    async def test_standings_and_nothing_to_do_are_explained_not_acted(self):
        row = work_row()
        child = fix_child(status="running")
        self.env.kids[row["id"]] = [child]
        self.env.descends[row["id"]] = {SHA_B: True}
        # the request-changes the fix is working on (the post context)
        self.env.reviews[row["id"]] = [review_child(_reading=request_changes_reading())]
        entries, _ = await ag.decide(None, [row], now=NOW)
        assert entries_for(entries, action=ag.ACT_ADOPT) == []
        waits = entries_for(entries, rule=ag.RULE_WAIT)
        assert waits and "fix_in_flight" in waits[0]["inputs"]["reason"]
        idle = work_row("01ffffffffaa-0000")
        entries2, _ = await ag.decide(None, [idle], now=NOW)
        waits2 = entries_for(entries2, rule=ag.RULE_WAIT)
        assert waits2 and "no author-gap action" in waits2[0]["inputs"]["reason"]

    async def test_the_summary_proves_unexplained_is_empty(self):
        rows = [work_row(), work_row("01ababababab-0000"), verify_row()]
        entries, _ = await ag.decide(None, rows, now=1.0)
        summary = entries[-1]
        assert summary["rule"] == ag.RULE_SUMMARY
        assert summary["outcome"]["unexplained"] == []
        assert summary["outcome"]["scanned"] == 3
        assert summary["inputs"]["scanned"] == 3

    async def test_the_listing_merges_with_the_window_window_wins(self):
        window = work_row("01aaaaaaaaaa-0000", description="from-window")
        listing = [work_row("01aaaaaaaaaa-0000", description="from-listing"), work_row("01c0ffee0000-0000")]
        seen: list[str] = []

        def get(path):
            seen.append(path)
            return {"jobs": listing}

        entries, _ = await ag.decide(None, [window], now=1.0, get=get)
        assert seen == [ag.LISTING_PATH]
        summary = entries[-1]
        assert summary["outcome"]["scanned"] == 2


# ---------------------------------------------------------------------------
# The live handlers: guarded on their own, re-deciding, fail closed.
# ---------------------------------------------------------------------------


class HandlerTests(EnvBase):
    async def _decide_one(self, row: dict) -> dict:
        entries, reason = await ag.decide(None, [row], now=NOW)
        assert reason is None
        acts = [e for e in entries if e.get("job_id") == row["id"] and e["action"] in ag.EXECUTABLE]
        assert acts, f"no action entry for {row['id']}: {[e.get('rule') for e in entries]}"
        return dict(acts[0])

    def test_the_handler_refuses_when_the_store_is_not_durable(self):
        entry = {"job_id": "01aaaaaaaaaa-0000", "inputs": {"allow_submit": True}}
        self.env.state.loaded_ok = False
        with self.assertRaisesRegex(live_registry.Refused, "durable"):
            ag._apply(None, entry, work_row())

    def test_the_kill_switch_refuses_live_actions(self):
        self.patch_env(ag.MODE_ENV, "dry_run")
        with self.assertRaisesRegex(live_registry.Refused, "kill_switch"):
            ag._handler_for(ag.ACT_ADOPT)(None, {"job_id": "x"}, work_row())

    def test_the_handler_refuses_lane_b_and_non_candidates(self):
        lane = work_row(repo="riskyeats", project="riskyeats")
        with self.assertRaises(live_registry.Refused):
            ag._require_row({"job_id": lane["id"]}, lane)
        gone = work_row("01deadbeef00-0000", status="done")
        with self.assertRaisesRegex(live_registry.Refused, "not_a_candidate"):
            ag._require_row({"job_id": gone["id"]}, gone)

    async def test_the_handler_replays_the_cap_fail_closed(self):
        row = work_row()
        self.env.reviews[row["id"]] = [review_child(_reading=request_changes_reading())]
        entry = await self._decide_one(row)
        entry["inputs"]["allow_submit"] = False  # the plan showed no submit
        with self.assertRaisesRegex(live_registry.Refused, "capped"):
            ag._apply(None, entry, row)
        assert self.env.submitted == []

    async def test_the_handler_redecides_and_adopts(self):
        row = work_row()
        child = fix_child()
        self.env.kids[row["id"]] = [child]
        self.env.descends[row["id"]] = {SHA_B: True}
        entry = await self._decide_one(row)
        outcome = ag._apply(None, entry, row)
        assert outcome["executed"] is True
        assert outcome["action"] == ag.ACT_ADOPT
        assert self.env.patched and self.env.patched[0][1]["head_sha"] == SHA_B
        assert self.env.submitted == []

    async def test_the_handler_redecides_and_dispatches(self):
        row = work_row()
        self.env.reviews[row["id"]] = [review_child(_reading=request_changes_reading())]
        entry = await self._decide_one(row)
        outcome = ag._apply(None, entry, row)
        assert outcome["executed"] is True
        assert outcome["action"] == ag.ACT_DISPATCH
        assert len(self.env.submitted) == 1
        assert self.env.submitted[0]["idempotency_key"].startswith("doctor-authorgap:")

    async def test_the_handler_never_trusts_the_entry_decision(self):
        row = work_row()
        child = fix_child()
        self.env.kids[row["id"]] = [child]
        self.env.descends[row["id"]] = {SHA_B: True}
        entry = await self._decide_one(row)
        assert entry["action"] == ag.ACT_ADOPT
        # the row moved: the fix was adopted already, the head matches now
        moved = {**row, "result": {**row["result"], "head_sha": SHA_B}}
        outcome = ag._apply(None, entry, moved)
        assert outcome["executed"] is False
        assert outcome["action"] not in ag.EXECUTABLE
        assert self.env.patched == []

    async def test_the_handler_settles_a_verify_row_once(self):
        from hive.core import verification

        with mock.patch.object(verification, "kind_for", lambda repo: ("pytest", "has a suite")):
            row = verify_row()
            self.env.jobs[row["parent_job_id"]] = work_row()
            entry = await self._decide_one(row)
            outcome = ag._apply(None, entry, row)
            assert outcome["executed"] is True
            assert self.env.reclassified and self.env.reclassified[0][1] == "cancelled"
            flag = [k for k in self.env.state.data if "verify_reset" in k]
            assert flag  # the parent's verify marker reset, once per (parent, tip)
            ag._apply(None, entry, row)
        assert len([k for k in self.env.state.data if "verify_reset" in k]) == 1  # never a second reset

    async def test_the_supersede_handler_cancels_with_evidence(self):
        row = work_row()
        row["result"]["superseded_by"] = {"job": "01target00000-0000", "reason": "replaced"}
        self.env.jobs["01target00000-0000"] = {
            "id": "01target00000-0000",
            "status": "done",
            "head_branch": "hv/topic",
            "repo": "mnemos",
            "result": {"repo": "mnemos"},
        }
        entry = await self._decide_one(row)
        outcome = ag._apply(None, entry, row)
        assert outcome["executed"] is True
        assert outcome["settled"] is True
        assert self.env.cancelled and self.env.cancelled[0][0] == row["id"]
        assert self.env.cancelled[0][1]["superseded_evidence"]["superseded_by"] == "01target00000-0000"


# ---------------------------------------------------------------------------
# The matrix and the constants the entries name.
# ---------------------------------------------------------------------------


class MatrixTests(EnvBase):
    def test_the_matrix_rows_name_what_the_loop_emits(self):
        from hive.workers import doctor_author_gap as gap

        assert (ag.ACT_ADOPT, ag.ACT_SUPERSEDE, ag.ACT_SETTLE_VERIFY, ag.ACT_DISPATCH) == (
            gap.ADOPT,
            gap.SUPERSEDE,
            gap.SETTLE_VERIFY,
            gap.DISPATCH,
        )
        for action in ag.EXECUTABLE:
            key = matrix.decision_key(ag.LOOP, ag.RULE_AUTHOR_GAP, action, "automatic")
            row = matrix.BY_KEY.get(key)
            assert row is not None, f"{key} has no matrix row"
            assert row["rule_class"] == matrix.rule_class(ag.RULE_AUTHOR_GAP)
        explained_key = matrix.decision_key(ag.LOOP, ag.RULE_SUMMARY, ag.ACTION_EXPLAINED, "automatic")
        assert explained_key in matrix.BY_KEY, f"{explained_key} has no matrix row"
        for rule in (ag.RULE_MALFORMED, ag.RULE_LANE_B, ag.RULE_ERROR, ag.RULE_WAIT):
            key = matrix.decision_key(ag.LOOP, rule, ag.ACTION_EXPLAINED, "automatic")
            assert matrix.BY_KEY.get(key) is not None, f"{key} has no matrix row"
            assert matrix.BY_KEY[key]["rule_class"] == matrix.rule_class(rule)

    def test_the_handlers_are_registered_for_every_executable_action(self):
        assert live_registry.has_handlers(ag.LOOP)
        for action in ag.EXECUTABLE:
            assert live_registry.handler_for(ag.LOOP, action) is not None, f"no handler registered for {action}"


# ---------------------------------------------------------------------------
# The live-board replay (the evidence the module was written for).
# ---------------------------------------------------------------------------


class BoardReplayTests(EnvBase):
    def setUp(self) -> None:
        super().setUp()
        data = json.loads(FIXTURE_PATH.read_text())
        for row in data["rows"]:
            self.env.jobs[row["id"]] = row
        for jid, kids in data["children"].items():
            self.env.kids[jid] = [dict(k) for k in kids]
            for kid in kids:
                self.env.jobs[str(kid.get("id"))] = kid
                if str(kid.get("kind") or "").startswith("review"):
                    self.env.reviews.setdefault(jid, []).append(dict(kid))
        for jid, heads in data["descends"].items():
            self.env.descends[jid] = dict(heads)
        self.env.grind = set(data.get("grind_gave_up") or ())
        self.env.routing = dict(data.get("routing") or {})
        self.board = data
        self.board_now = float(data["captured_at"])
        self.board_rows = [dict(r) for r in data["rows"]]

    async def test_the_live_board_replays_through_the_decide(self):
        entries, reason = await ag.decide(None, self.board_rows, now=self.board_now)
        assert reason is None
        by_id = {e["job_id"]: e for e in entries if e.get("job_id")}
        assert set(by_id) == {r["id"] for r in self.board_rows}  # every scanned row leaves exactly one entry
        summary = entries[-1]
        assert summary["outcome"]["unexplained"] == []
        actions = {e["action"] for e in entries if e.get("job_id")}
        assert actions <= {*ag.EXECUTABLE, ag.ACTION_EXPLAINED}
        # the board the module was written for: five delivered fixes nobody had
        # adopted, request-changes rows whose grind had stopped
        assert ag.ACT_ADOPT in actions

    async def test_the_live_board_replays_deterministically(self):
        first, _ = await ag.decide(None, self.board_rows, now=self.board_now)
        second, _ = await ag.decide(None, self.board_rows, now=self.board_now)
        assert [e["action"] for e in first] == [e["action"] for e in second]
        assert [e["job_id"] for e in first] == [e["job_id"] for e in second]


# ── review round 1 (deepseek-flash, 2026-11-10) ───────────────────────────────


class Round1ReviewTests(EnvBase):
    async def _entry(self, row: dict) -> dict:
        entries, reason = await ag.decide(None, [row], now=NOW)
        assert reason is None
        acts = [e for e in entries if e.get("job_id") == row["id"] and e["action"] in ag.EXECUTABLE]
        assert acts
        return dict(acts[0])

    async def test_a_moved_row_never_settles_under_another_actions_authority(self):
        """The entry action holds the authority (handler, matrix row, rule).

        A row that moved between decide and execute must not settle under a
        DIFFERENT executable action (review 2026-11-10, high): refused
        fail-closed, and the next tick re-emits a fresh entry for it.
        """
        row = work_row()
        self.env.reviews[row["id"]] = [review_child(_reading=request_changes_reading())]
        entry = await self._entry(row)
        assert entry["action"] == ag.ACT_DISPATCH
        entry["inputs"]["allow_submit"] = True
        # the row moved after the decision: the review is gone, the fix is adoptable now
        self.env.reviews[row["id"]] = []
        self.env.kids[row["id"]] = [fix_child()]
        self.env.descends[row["id"]] = {SHA_B: True}
        with self.assertRaisesRegex(live_registry.Refused, "row_moved"):
            ag._apply(None, entry, row)
        assert self.env.submitted == []
        assert self.env.patched == []

    async def test_a_capped_dispatch_is_not_counted_as_acted(self):
        """The summary counts what the sweep WILL do; a capped dispatch executes nothing."""
        from hive.workers import doctor_author_gap as gap

        self.env.state.data[gap.OPEN_KEY] = {
            f"01open{n:03d}0000-0000": {"row": "01other-0000", "at": NOW} for n in range(gap.max_open() - 1)
        }
        row_a = work_row("01aaaaaaaaaa-0000")
        row_b = work_row("01aaaaaaaabb-0000")
        self.env.reviews[row_a["id"]] = [review_child("01dddd000001-0000", _reading=request_changes_reading())]
        self.env.reviews[row_b["id"]] = [review_child("01dddd000002-0000", _reading=request_changes_reading())]
        entries, _ = await ag.decide(None, [row_a, row_b], now=NOW)
        summary = entries[-1]
        assert summary["rule"] == ag.RULE_SUMMARY
        # one free slot: the second dispatch is capped and executes nothing
        assert summary["outcome"]["acted"] == 1
        assert summary["outcome"]["explained"] == 1
