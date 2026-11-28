"""Loop pins for :mod:`hive.cp.triage` (port 6, retirement row 35).

Tests first: the wiring characterisation (the doctor's job-loop collaborators,
moved), the candidate predicate (what the bus dispatches to the doctor), the
decide's entry/explanation shapes (the read-only pre-plan, the execute cap,
the summary's ``unexplained == []`` proof), and the live handler's guards
(durable store, kill switch, lane B, the cap replayed fail closed, the status
step the doctor's loop owned, the re-run that never trusts the entry).

The core (``doctor_core.process_triage_job`` -- the decline table, the v2 rules,
the known-signature map, the unknown-signature policy, the bounded LLM
question with its quote gate) is NOT under test here: it is the doctor's own
shared cascade. Only the loop integration is. The model stage is live-only
(the decide must stay read-only) -- that contract is pinned too.

Async tests use ``unittest.IsolatedAsyncioTestCase`` (the repo's pattern; no
pytest-asyncio required).
"""

from __future__ import annotations

import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from hive.cp import live_registry, matrix
from hive.cp import triage as ag

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "author_gap_live_20261102.json"


class FakeState:
    """The durable kv every guard on this path is a record in."""

    def __init__(self, *, loaded_ok: bool = True, persist_ok: bool = True) -> None:
        self.data: dict[str, Any] = {}
        self.loaded_ok = loaded_ok
        self.persist_ok = persist_ok

    def value(self, key: str, default: Any = None) -> Any:
        return self.data.get(key, default)

    def set_value(self, key: str, value: Any, ttl: float | None = None) -> None:
        self.data[key] = value


class Env:
    """The doctor's job-loop collaborators replaced by recorders."""

    def __init__(self) -> None:
        self.state = FakeState()
        self.results: list[dict] = []
        self.processed: list[str] = []
        self.patched: list[tuple[str, str, dict | None]] = []
        self.published: list[tuple[str, dict]] = []
        self.protected_ids: set[str] = set()
        self.loop_history: dict[str, list[float]] = {}
        self.default_result = {
            "exit_code": 0,
            "stdout": "action=no_action; conf=1.00; reason=settled",
            "action": {"action_type": "no_action"},
            "base_kind": "build:zeroclaw",
        }

    def process(self, job: dict) -> dict:
        self.processed.append(str(job.get("id") or ""))
        return dict(self.results.pop(0)) if self.results else dict(self.default_result)

    def patches(self) -> list[tuple[Any, str, Any]]:
        from hive.core import doctor_core
        from hive.workers import doctor

        return [
            (doctor, "STATE", self.state),
            (doctor, "process_triage_job", self.process),
            (
                doctor,
                "patch_job",
                lambda job_id, status, result=None: self.patched.append((str(job_id), str(status), result)),
            ),
            (doctor, "broadcast_doctor_message", lambda topic, payload: self.published.append((str(topic), dict(payload)))),
            (doctor, "dlq_protected", lambda job: str(job.get("id") or "") in self.protected_ids),
            (doctor, "loop_attempts", lambda job_id, window=None, at=None: list(self.loop_history.get(str(job_id), []))),
            # pins follow their home (piece 7c-ii-b): triage resolves its
            # lazy seams from doctor_core, not the doctor main module.
            (doctor_core, "STATE", self.state),
            (doctor_core, "process_triage_job", self.process),
            (
                doctor_core,
                "patch_job",
                lambda job_id, status, result=None: self.patched.append((str(job_id), str(status), result)),
            ),
            (doctor_core, "broadcast_message", lambda topic, payload: self.published.append((str(topic), dict(payload)))),
            (doctor_core, "dlq_protected", lambda job: str(job.get("id") or "") in self.protected_ids),
            (doctor_core, "loop_attempts", lambda job_id, window=None, at=None: list(self.loop_history.get(str(job_id), []))),
        ]


class EnvBase(unittest.IsolatedAsyncioTestCase):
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


def triage_row(jid: str = "01aaaaaaaaaa-0000", **over: Any) -> dict:
    row = {
        "id": jid,
        "kind": "triage:build:zeroclaw",
        "status": "queued",
        "description": "3 fails on build:zeroclaw",
        "repo": "mnemos",
        "project": "mnemos",
        "result": {},
    }
    row.update(over)
    return row


def doctor_eligible_row(jid: str = "01bbbbbbbbbb-0000", **over: Any) -> dict:
    row = {
        "id": jid,
        "kind": "build:zeroclaw",
        "status": "queued",
        "eligible_kinds": ["doctor"],
        "description": "1 fail",
        "repo": "mnemos",
        "project": "mnemos",
        "result": {},
    }
    row.update(over)
    return row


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
# The wiring and the candidate predicate.
# ---------------------------------------------------------------------------


class WiringTests(EnvBase):
    def test_wire_names_the_doctors_job_loop_callables(self):
        from hive.core import doctor_core  # the seams' home (piece 7c-ii-b)

        kw = ag.wire(now=1.0)
        assert kw["process"] is doctor_core.process_triage_job
        assert kw["patch"] is doctor_core.patch_job
        assert kw["publish"] is doctor_core.broadcast_message
        assert kw["protected"] is doctor_core.dlq_protected
        assert kw["loop_history"] is doctor_core.loop_attempts
        assert kw["state"] is doctor_core.STATE

    def test_candidate_matches_what_the_bus_dispatches_to_the_doctor(self):
        assert ag.candidate(triage_row()) is True
        assert ag.candidate(triage_row(kind="doctor:execute")) is True
        assert ag.candidate(triage_row(kind="build:zeroclaw", status="running")) is False  # no doctor in kinds
        assert ag.candidate(doctor_eligible_row()) is True
        assert ag.candidate(doctor_eligible_row(status="failed")) is False  # already settled
        assert ag.candidate(triage_row(status="done")) is False
        assert ag.candidate(triage_row(kind="review:build:zeroclaw")) is False


# ---------------------------------------------------------------------------
# The decide: one entry per job, every other row explained.
# ---------------------------------------------------------------------------


class DecideTests(EnvBase):
    async def test_off_silences_the_decide(self):
        self.patch_env(ag.MODE_ENV, "off")
        entries, reason = await ag.decide(None, [triage_row()], now=1_762_000_000.0)
        assert entries == []
        assert reason and "off" in reason

    async def test_a_non_durable_store_refuses_the_plan(self):
        self.env.state.loaded_ok = False
        entries, reason = await ag.decide(None, [triage_row()], now=1_762_000_000.0)
        assert entries == []
        assert reason and "durable" in reason

    async def test_malformed_and_lane_b_rows_are_explained(self):
        lane = triage_row("01eeeeeeeeee-0000", repo="calliope", project="calliope")
        entries, reason = await ag.decide(None, [{"kind": "triage:x", "status": "queued"}, lane], now=1.0)
        assert reason is None
        malformed = [e for e in entries if e["rule"] == ag.RULE_MALFORMED]
        assert malformed and malformed[0]["job_id"] is None
        lane_entries = [e for e in entries if e["rule"] == ag.RULE_LANE_B]
        assert lane_entries and lane_entries[0]["job_id"] == lane["id"]

    async def test_one_entry_per_candidate_with_the_read_only_pre_plan(self):
        row = triage_row()
        self.env.loop_history[row["id"]] = [1.0, 2.0]
        entries, reason = await ag.decide(None, [row], now=1_762_000_000.0)
        assert reason is None
        acts = entries_for(entries, action=ag.ACT_PROCESS_TRIAGE)
        assert len(acts) == 1
        entry = acts[0]
        assert entry["rule"] == ag.RULE_TRIAGE
        plan = entry["inputs"]["plan"]
        assert plan["base_kind"] == "build:zeroclaw"
        assert plan["failure_count"] == 3
        assert plan["loop_attempts"] == 2
        assert plan["would_escalate"] is False
        assert entry["inputs"]["allow_execute"] is True

    async def test_the_loop_detect_counter_rides_the_plan(self):
        row = triage_row()
        self.env.loop_history[row["id"]] = [1.0, 2.0, 3.0, 4.0, 5.0]
        entries, _ = await ag.decide(None, [row], now=1_762_000_000.0)
        plan = entries_for(entries, action=ag.ACT_PROCESS_TRIAGE)[0]["inputs"]["plan"]
        assert plan["would_escalate"] is True
        assert plan["loop_attempts"] == 5

    async def test_a_protected_row_is_marked_protected(self):
        row = triage_row()
        self.env.protected_ids.add(row["id"])
        entries, _ = await ag.decide(None, [row], now=1_762_000_000.0)
        plan = entries_for(entries, action=ag.ACT_PROCESS_TRIAGE)[0]["inputs"]["plan"]
        assert plan["protected"] is True
        assert plan["would_escalate"] is True

    async def test_the_execute_cap_accounts_across_the_sweep(self):
        rows = [triage_row(f"01aaaaaa{n:04d}-0000") for n in range(3)]
        with mock.patch.object(ag, "MAX_PER_SWEEP", 2):
            entries, _ = await ag.decide(None, rows, now=1_762_000_000.0)
        acts = entries_for(entries, action=ag.ACT_PROCESS_TRIAGE)
        assert [e["inputs"]["allow_execute"] for e in acts] == [True, True, False]

    async def test_the_model_stage_never_runs_in_the_decide(self):
        # the cascade decides AND acts inside; a decide that called it would
        # double the cost and break the read-only contract
        entries, _ = await ag.decide(None, [triage_row(), doctor_eligible_row()], now=1_762_000_000.0)
        assert self.env.processed == []
        assert len(entries_for(entries, action=ag.ACT_PROCESS_TRIAGE)) == 2

    async def test_the_summary_proves_unexplained_is_empty(self):
        rows = [triage_row(), triage_row("01ababababab-0000"), {"kind": "triage:x", "status": "queued"}]
        entries, _ = await ag.decide(None, rows, now=1.0)
        summary = entries[-1]
        assert summary["rule"] == ag.RULE_SUMMARY
        assert summary["outcome"]["unexplained"] == []
        assert summary["outcome"]["scanned"] == 3
        assert summary["inputs"]["scanned"] == 3

    async def test_the_listing_merges_with_the_window_window_wins(self):
        window = triage_row("01aaaaaaaaaa-0000", description="from-window")
        listing = [triage_row("01aaaaaaaaaa-0000", description="from-listing"), triage_row("01c0ffee0000-0000")]
        seen: list[str] = []

        def get(path):
            seen.append(path)
            return {"jobs": listing}

        entries, _ = await ag.decide(None, [window], now=1.0, get=get)
        assert seen == [ag.LISTING_PATH]
        assert entries[-1]["outcome"]["scanned"] == 2


# ---------------------------------------------------------------------------
# The live handler: guarded on its own, the status step, fail closed.
# ---------------------------------------------------------------------------


class HandlerTests(EnvBase):
    async def _decide_one(self, row: dict) -> dict:
        entries, reason = await ag.decide(None, [row], now=1_762_000_000.0)
        assert reason is None
        acts = entries_for(entries, action=ag.ACT_PROCESS_TRIAGE)
        assert acts, f"no action entry: {[e.get('rule') for e in entries]}"
        return dict(acts[0])

    def test_the_handler_refuses_when_the_store_is_not_durable(self):
        entry = {"job_id": "01aaaaaaaaaa-0000", "inputs": {"allow_execute": True}}
        self.env.state.loaded_ok = False
        with self.assertRaisesRegex(live_registry.Refused, "durable"):
            ag.process_triage(None, entry, triage_row())

    def test_the_kill_switch_refuses_live_actions(self):
        self.patch_env(ag.MODE_ENV, "dry_run")
        with self.assertRaisesRegex(live_registry.Refused, "kill_switch"):
            ag.process_triage(None, {"job_id": "x"}, triage_row())

    def test_the_handler_refuses_lane_b_and_non_candidates(self):
        lane = triage_row(repo="calliope", project="calliope")
        with self.assertRaises(live_registry.Refused):
            ag._require_row({"job_id": lane["id"]}, lane)
        gone = triage_row("01deadbeef00-0000", status="done")
        with self.assertRaisesRegex(live_registry.Refused, "not_a_candidate"):
            ag._require_row({"job_id": gone["id"]}, gone)

    async def test_the_cap_replays_fail_closed(self):
        row = triage_row()
        entry = await self._decide_one(row)
        entry["inputs"]["allow_execute"] = False  # the plan showed no execute slot
        with self.assertRaisesRegex(live_registry.Refused, "capped"):
            ag.process_triage(None, entry, row)
        assert self.env.processed == []

    async def test_released_rows_are_left_alone(self):
        row = triage_row()
        entry = await self._decide_one(row)
        self.env.results.append(
            {"exit_code": 0, "stdout": "action=release_to_queue; requeued 3 jobs", "action": {"action_type": "release_to_queue"}, "released_to_queue": True}
        )
        outcome = ag.process_triage(None, entry, row)
        assert outcome["executed"] is True
        assert outcome["status"] == "released"
        assert self.env.patched == []  # the action already requeued it
        assert self.env.processed == [row["id"]]

    async def test_the_status_step_patches_like_the_doctors_loop(self):
        row = triage_row()
        entry = await self._decide_one(row)
        self.env.results.append({**self.env.default_result, "needs_review": True})
        outcome = ag.process_triage(None, entry, row)
        assert outcome["status"] == "needs-review"
        assert self.env.patched and self.env.patched[-1][1] == "needs-review"
        self.env.results.append({**self.env.default_result, "exit_code": 1, "stdout": "REFUSED: invalid"})
        entry2 = await self._decide_one(triage_row("01ababababab-0000"))
        outcome2 = ag.process_triage(None, entry2, triage_row("01ababababab-0000"))
        assert outcome2["status"] == "failed"
        assert self.env.patched[-1][1] == "failed"
        self.env.results.append({**self.env.default_result, "exit_code": 0})
        entry3 = await self._decide_one(triage_row("01cdcdcdcdcd-0000"))
        outcome3 = ag.process_triage(None, entry3, triage_row("01cdcdcdcdcd-0000"))
        assert outcome3["status"] == "done"
        assert self.env.patched[-1][1] == "done"

    async def test_the_handler_re_runs_the_cascade_and_returns_what_happened(self):
        row = triage_row()
        self.env.loop_history[row["id"]] = [1.0, 2.0, 3.0, 4.0, 5.0]  # the plan says would_escalate
        entry = await self._decide_one(row)
        assert entry["inputs"]["plan"]["would_escalate"] is True
        # the cascade classifies the CURRENT row differently: a clean release
        self.env.results.append(
            {"exit_code": 0, "stdout": "action=release_to_queue", "action": {"action_type": "release_to_queue"}, "released_to_queue": True}
        )
        outcome = ag.process_triage(None, entry, row)
        assert outcome["action_type"] == "release_to_queue"  # never the entry's pre-plan
        assert outcome["status"] == "released"
        assert outcome["pre_plan"]["would_escalate"] is True  # the plan rides the outcome

    async def test_the_completion_event_is_published(self):
        row = triage_row()
        entry = await self._decide_one(row)
        ag.process_triage(None, entry, row)
        topics = [t for t, _ in self.env.published]
        assert "doctor.triage" in topics
        complete = [p for t, p in self.env.published if t == "doctor.triage" and p.get("stage") == "complete"]
        assert complete and complete[0]["job_id"] == row["id"]


class RunTests(EnvBase):
    def test_run_refuses_without_the_durable_store(self):
        self.env.state.persist_ok = False
        with self.assertRaisesRegex(RuntimeError, "durable"):
            ag.run(triage_row())

    async def test_run_settles_through_the_guards(self):
        row = triage_row()
        outcome = ag.run(row)
        assert outcome["executed"] is True
        assert self.env.processed == [row["id"]]
        assert self.env.patched and self.env.patched[-1][1] == "done"


# ---------------------------------------------------------------------------
# The matrix and the registration.
# ---------------------------------------------------------------------------


class MatrixTests(EnvBase):
    def test_the_matrix_rows_name_what_the_loop_emits(self):
        key = matrix.decision_key(ag.LOOP, ag.RULE_TRIAGE, ag.ACT_PROCESS_TRIAGE, "automatic")
        row = matrix.BY_KEY.get(key)
        assert row is not None, f"{key} has no matrix row"
        assert row["rule_class"] == matrix.rule_class(ag.RULE_TRIAGE)
        explained_key = matrix.decision_key(ag.LOOP, ag.RULE_SUMMARY, ag.ACTION_EXPLAINED, "automatic")
        assert explained_key in matrix.BY_KEY, f"{explained_key} has no matrix row"
        for rule in (ag.RULE_MALFORMED, ag.RULE_LANE_B, ag.RULE_ERROR, ag.RULE_WAIT):
            key = matrix.decision_key(ag.LOOP, rule, ag.ACTION_EXPLAINED, "automatic")
            assert matrix.BY_KEY.get(key) is not None, f"{key} has no matrix row"
            assert matrix.BY_KEY[key]["rule_class"] == matrix.rule_class(rule)

    def test_the_handler_is_registered(self):
        assert live_registry.has_handlers(ag.LOOP)
        assert live_registry.handler_for(ag.LOOP, ag.ACT_PROCESS_TRIAGE) is not None


# ── review round 1 (deepseek-flash, 2026-11-10) ───────────────────────────────


class Round1ReviewTests(EnvBase):
    def test_a_bad_max_per_sweep_env_cannot_kill_the_import(self):
        """The runner imports this module unconditionally: a bad env value must not take the CP down."""
        import os
        import subprocess
        import sys
        from pathlib import Path

        env = {**os.environ, "HIVE_CP_TRIAGE_MAX_PER_SWEEP": "ten"}
        out = subprocess.run(
            [sys.executable, "-c", "from hive.cp import triage; print(triage.MAX_PER_SWEEP)"],
            env=env,
            capture_output=True,
            text=True,
            cwd=str(Path(__file__).resolve().parents[1]),
        )
        assert out.returncode == 0, out.stderr
        assert out.stdout.strip() == "10"

    def test_the_sort_key_keeps_missing_timestamps_first_and_never_mixed_types(self):
        assert ag._oldest_first_key({"id": "b"})[0] == 0.0
        assert ag._oldest_first_key({"id": "a", "ended_at": "1794325641.5"})[0] == 1794325641.5
        assert ag._oldest_first_key({"id": "c", "ended_at": 12.0})[0] == 12.0
        assert ag._oldest_first_key({"id": "d", "ended_at": "2026-11-10T00:00:00Z"})[0] == float("inf")

    async def test_mixed_timestamp_shapes_sort_without_raising(self):
        """The listing mixes ISO strings and epochs: the sweep must not die on the comparison."""
        rows = [
            triage_row("01cccccccccc-0000", ended_at=100.0),
            triage_row("01dddddddddd-0000", ended_at="2026-11-10T00:00:00Z"),
        ]
        entries, _ = await ag.decide(None, rows, now=1_762_000_000.0)
        assert entries
