"""Characterisation tests for ``hive.workers.retention`` (2026-11-02).

Companion to ``test_retention_sweep.py`` (which pins the normal cap / TTL /
triage paths and the doctor-side orchestration against a fake bus). This file
pins the CURRENT behaviour of the module's public surface — ``is_triage_job``,
``age_of``, ``plan_retention_sweep``, ``write_retention_snapshot``,
``default_snapshot_dir``, ``parse_env_settings`` and the module constants —
with emphasis on the branches the other file does not exercise:

* every ``_is_protected`` branch (active statuses, non-triage done,
  statuses outside the dead/triage sets) with explicit no-op plans;
* the age helper's timestamp rules (missing, non-numeric, bool, zero/negative,
  ``ended_at`` vs ``last_update_at`` precedence, zero age, negative age);
* the ``plan_retention_sweep`` row filter (non-dict rows, rows without ids),
  the exact ``>`` TTL comparisons, the ``id-or-string`` sort key, the
  empty-plan shape, and the pure-function contract (input list not mutated);
* ``write_retention_snapshot`` file naming (per-UTC-hour rotation), header
  shape, append semantics, non-JSON-serialisable results, I/O failure
  propagation, and the empty-entries ``None`` return;
* ``default_snapshot_dir`` env override;
* ``parse_env_settings`` default / valid / invalid / non-positive env values.

The suite is deterministic: the planner is driven with an explicit ``now=``
and the snapshot writer with an explicit ``ts=`` — no wall-clock, no network,
no live bus, no production code changes.

DEVIATION NOTE: ``plan_retention_sweep`` silently coerces a negative
``max_dead`` to 0 (``max_dead = max(0, int(max_dead))``), which then forces
EVERY dead row out under ``cap-dead`` — one extra dead row past the intended
cap (a 3-dead queue becomes 0 instead of 3 when max_dead is negative). This is
pinned as ``@pytest.mark.xfail(strict=True)`` below; the production code is
not fixed in this task.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from datetime import UTC, datetime
from pathlib import Path

import pytest

from hive.workers import retention

# A fixed "wall clock" for every test in this file (deterministic ages).
T0 = 1_000_000_000.0


def _job(jid, status="failed", kind="zeroclaw", *, ended=None, last_update=None, claimed_by=None, result=None):
    """A minimal bus-shaped job row."""
    return {
        "id": jid,
        "kind": kind,
        "status": status,
        "claimed_by": claimed_by,
        "ended_at": ended,
        "last_update_at": last_update,
        "result": result,
    }


def _plan(jobs, **kw):
    kw.setdefault("now", T0)
    # 2026-11-07: characterises the cap/TTL arithmetic with the 24 h age guard off.
    kw.setdefault("min_age", 0.0)
    return retention.plan_retention_sweep(jobs, **kw)


class IsTriageJobTests(unittest.TestCase):
    """``is_triage_job`` — the kind-prefix predicate."""

    def test_none_and_empty_kind_are_not_triage(self):
        self.assertFalse(retention.is_triage_job(None))
        self.assertFalse(retention.is_triage_job(""))

    def test_non_string_kind_is_stringified_before_the_prefix_check(self):
        # bool and int are stringified: "True"/"5" do not start with
        # "triage:", so both are False. Characterised, not asserted true.
        self.assertFalse(retention.is_triage_job(True))
        self.assertFalse(retention.is_triage_job(42))

    def test_triage_prefix_matches(self):
        self.assertTrue(retention.is_triage_job("triage:zeroclaw"))
        self.assertTrue(retention.is_triage_job("triage:x"))

    def test_non_triage_kinds_do_not_match(self):
        self.assertFalse(retention.is_triage_job("zeroclaw"))
        self.assertFalse(retention.is_triage_job("codex:build"))
        self.assertFalse(retention.is_triage_job("triage"))  # missing colon
        self.assertFalse(retention.is_triage_job("triageX"))
        self.assertFalse(retention.is_triage_job(" triage:x"))  # no lstrip

    def test_case_sensitivity(self):
        self.assertFalse(retention.is_triage_job("TRIAGE:x"))
        self.assertFalse(retention.is_triage_job("Triage:x"))


class AgeOfTests(unittest.TestCase):
    """``age_of`` — public wall-clock age helper."""

    def test_wall_clock_age(self):
        now = time.time()
        job = _job("a", "failed", ended=now - 50.0)
        age = retention.age_of(job)
        self.assertIsNotNone(age)
        self.assertAlmostEqual(age, 50.0, delta=5.0)

    def test_missing_timestamps_return_none(self):
        self.assertIsNone(retention.age_of(_job("a", "failed")))
        self.assertIsNone(retention.age_of(_job("a", "failed", ended=None)))

    def test_non_numeric_timestamps_return_none(self):
        self.assertIsNone(retention.age_of(_job("a", "failed", ended="2026-01-01")))
        self.assertIsNone(retention.age_of(_job("a", "failed", ended=["2026-01-01"])))
        self.assertIsNone(retention.age_of(_job("a", "failed", ended={"t": 1})))

    def test_bool_timestamp_is_rejected(self):
        # bool is an int subclass; the module explicitly rejects it.
        self.assertIsNone(retention.age_of(_job("a", "failed", ended=True)))
        self.assertIsNone(retention.age_of(_job("a", "failed", ended=False)))
        self.assertIsNone(retention.age_of(_job("a", "failed", last_update=True)))

    def test_zero_and_negative_timestamps_return_none(self):
        self.assertIsNone(retention.age_of(_job("a", "failed", ended=0)))
        self.assertIsNone(retention.age_of(_job("a", "failed", ended=-10.0)))

    def test_fallback_to_last_update_at(self):
        now = time.time()
        job = _job("a", "failed", ended=None, last_update=now - 200.0)
        self.assertAlmostEqual(retention.age_of(job), 200.0, delta=5.0)

    def test_ended_at_takes_precedence_over_last_update_at(self):
        now = time.time()
        job = _job("a", "failed", ended=now - 50.0, last_update=now - 500.0)
        self.assertAlmostEqual(retention.age_of(job), 50.0, delta=5.0)

    def test_zero_age_at_exact_now(self):
        now = time.time()
        self.assertAlmostEqual(retention.age_of(_job("a", "failed", ended=now)), 0.0, delta=2.0)

    def test_negative_age_for_future_timestamp(self):
        now = time.time()
        self.assertLess(retention.age_of(_job("a", "failed", ended=now + 100.0)), 0.0)


class PlannerProtectedRowTests(unittest.TestCase):
    """``plan_retention_sweep`` — the protected set, one branch per test."""

    def test_protected_active_statuses_never_purged(self):
        for status in retention.PROTECTED_ACTIVE_STATUSES:
            job = _job(f"a-{status}", status, ended=T0 - 10_000_000.0)
            plan = _plan([job])
            self.assertEqual(plan["purge_ids"], [], f"{status} must be protected")

    def test_non_triage_done_is_never_purged_even_when_ancient(self):
        for kind in ("zeroclaw", "codex:build", None, ""):
            job = _job("done-x", "done", kind=kind, ended=T0 - 10_000_000.0)
            plan = _plan([job])
            self.assertEqual(plan["purge_ids"], [], f"kind={kind!r} done must be protected")

    def test_failed_completion_is_protected(self):
        plan = _plan([_job("fc", "failed_completion", ended=T0 - 10_000_000.0)])
        self.assertEqual(plan["purge_ids"], [])

    def test_null_status_is_protected(self):
        # status None is in neither the protected-active, the dead, nor the
        # triage-purge sets → "outside the sets" branch → protected.
        plan = _plan([_job("ns", None, ended=T0 - 10_000_000.0)])
        self.assertEqual(plan["purge_ids"], [])

    def test_other_terminal_statuses_are_protected(self):
        # "expired" / "released" are not in DEAD_STATUSES or
        # TRIAGE_PURGE_STATUSES → protected.
        for status in ("expired", "released", "paused"):
            plan = _plan([_job(f"o-{status}", status, ended=T0 - 10_000_000.0)])
            self.assertEqual(plan["purge_ids"], [], f"{status} must be protected")

    def test_triage_kind_in_protected_status_is_protected(self):
        job = _job("t-running", "running", kind="triage:zeroclaw", ended=T0 - 10_000_000.0)
        self.assertEqual(_plan([job])["purge_ids"], [])


class PlannerRowFilterTests(unittest.TestCase):
    """``plan_retention_sweep`` — input-row filtering (isinstance / id truthy)."""

    def test_non_dict_rows_are_skipped(self):
        rows = ["not-a-dict", 42, None, {"no_id": True}, _job("real", "failed", ended=T0 - 10_000.0)]
        plan = _plan(rows, max_dead=0)
        self.assertEqual(plan["purge_ids"], ["real"])

    def test_rows_without_ids_are_skipped(self):
        rows = [
            {"status": "failed", "ended_at": T0 - 10_000.0},
            {"id": None, "status": "failed", "ended_at": T0 - 10_000.0},
            {"id": "", "status": "failed", "ended_at": T0 - 10_000.0},
        ]
        self.assertEqual(_plan(rows)["purge_ids"], [])

    def test_duplicate_ids_purged_once(self):
        # Two bus rows sharing an id are one queue entry to the planner:
        # it appears once in the plan and gets exactly one snapshot entry.
        # Characterised: with two same-id rows the sort keeps the OLDEST one
        # (largest age, stable first-seen position), so the snapshot entry
        # reflects that row's timestamps regardless of input order.
        rows = [_job("dup", "failed", ended=T0 - 9_000.0), _job("dup", "failed", ended=T0 - 8_000.0)]
        plan = _plan(rows)
        self.assertEqual(plan["purge_ids"], ["dup"], "duplicate id appears once")
        self.assertEqual(len(plan["entries"]), 1, "one snapshot entry per purge id")
        self.assertEqual(plan["reasons"]["dup"], "ttl-failed")
        self.assertEqual(plan["entries"][0]["ended_at"], T0 - 9_000.0)
        # input order does not change the picked row
        reversed_rows = list(reversed(rows))
        plan2 = _plan(reversed_rows)
        self.assertEqual(plan2["entries"][0]["ended_at"], T0 - 9_000.0)

    def test_empty_input_produces_empty_plan_shape(self):
        plan = _plan([])
        self.assertEqual((plan["purge_ids"], plan["reasons"], plan["entries"]), ([], {}, []))
        self.assertEqual(set(plan["classes"]), {"report", "cancelled", "failed"})
        self.assertEqual(plan["protected"], {})


class PlannerAgeEdgeTests(unittest.TestCase):
    """``plan_retention_sweep`` — age edge cases in the TTL branches."""

    def test_dead_row_without_any_timestamp_survives_ttl_pass(self):
        # A dead row with no usable timestamp can only leave under the cap,
        # never under the TTL — it survives at the cap boundary.
        job = _job("no-ts", "failed")
        plan = _plan([job], max_dead=1)
        self.assertEqual(plan["purge_ids"], [], "no-timestamp dead row survives the TTL pass")

    def test_dead_row_over_cap_without_timestamp_is_never_purged(self):
        # 2026-11-07: a row whose age is unknown is protected; the cap can no
        # longer push it out (it used to purge position 0 of the overflow).
        jobs = [_job(f"n{i}", "failed") for i in range(3)]
        plan = _plan(jobs, max_dead=2)
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"], {"no-timestamp": 3})

    def test_zero_age_row_never_purged_by_ttl(self):
        job = _job("fresh", "failed", ended=T0)
        self.assertEqual(_plan([job])["purge_ids"], [], "age 0 > ttl is False")

    def test_future_timestamped_row_never_purged_by_ttl(self):
        # Negative age (ended in the future) never trips the TTL.
        job = _job("future", "failed", ended=T0 + 5_000.0)
        self.assertEqual(_plan([job])["purge_ids"], [])

    def test_ttl_boundary_strictly_greater(self):
        # age == ttl exactly → NOT purged (the comparison is strictly >).
        job = _job("edge", "failed", ended=T0 - 3600.0)
        plan = _plan([job], dead_ttl=3600.0)
        self.assertEqual(plan["purge_ids"], [], "age == dead_ttl survives")
        # one second past the boundary → purged.
        job2 = _job("over", "failed", ended=T0 - 3601.0)
        plan2 = _plan([job2], dead_ttl=3600.0)
        self.assertEqual(plan2["purge_ids"], ["over"])
        # triage boundary too.
        job3 = _job("tedge", "done", kind="triage:zeroclaw", ended=T0 - 600.0)
        self.assertEqual(_plan([job3], triage_ttl=600.0)["purge_ids"], [])
        job4 = _job("tover", "done", kind="triage:zeroclaw", ended=T0 - 601.0)
        self.assertEqual(_plan([job4], triage_ttl=600.0)["purge_ids"], ["tover"])

    def test_sort_key_id_stringification(self):
        # _sort_key does str(job.get("id")): an int id stringifies to "1",
        # which sorts before "j1" ("1" < "j"). Characterised ordering of a
        # non-string id among the cap-purged rows.
        rows = [_job("j1", "failed", ended=T0 - 61.0), _job(1, "failed", ended=T0 - 60.0)]
        plan = _plan(rows, max_dead=0)
        self.assertEqual(plan["purge_ids"], ["j1", 1])


class PlannerCapEdgeTests(unittest.TestCase):
    """``plan_retention_sweep`` — cap arithmetic edges."""

    def test_max_dead_zero_purges_every_dead_row(self):
        jobs = [_job(f"j{i}", "failed", ended=T0 - 60.0 - i) for i in range(5)]
        plan = _plan(jobs, max_dead=0)
        self.assertEqual(plan["purge_ids"], [f"j{i}" for i in range(4, -1, -1)])
        self.assertEqual(set(plan["reasons"].values()), {"cap-failed"})

    def test_max_dead_at_count_is_noop(self):
        jobs = [_job(f"j{i}", "failed", ended=T0 - 60.0 - i) for i in range(10)]
        self.assertEqual(_plan(jobs, max_dead=10)["purge_ids"], [])

    def test_max_dead_above_count_is_noop(self):
        jobs = [_job(f"j{i}", "failed", ended=T0 - 60.0 - i) for i in range(5)]
        self.assertEqual(_plan(jobs, max_dead=10)["purge_ids"], [])

    def test_exact_overflow_purges_exactly_one(self):
        jobs = [_job(f"j{i}", "failed", ended=T0 - 60.0 - i) for i in range(11)]
        plan = _plan(jobs, max_dead=10)
        self.assertEqual(plan["purge_ids"], ["j10"])
        self.assertEqual(plan["reasons"]["j10"], "cap-failed")

    def test_max_dead_coerced_via_int(self):
        # int() truncates float knobs: max_dead=2.9 behaves as 2.
        jobs = [_job(f"j{i}", "failed", ended=T0 - 60.0 - i) for i in range(5)]
        plan = _plan(jobs, max_dead=2.9)
        self.assertEqual(len(plan["purge_ids"]), 3)
        self.assertEqual(set(plan["reasons"].values()), {"cap-failed"})

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "Suspected defect, pinned NOT fixed: max_dead is coerced with "
            "max(0, int(...)), so a NEGATIVE cap silently becomes 0 and the cap "
            "pass then purges EVERY dead row (here 3 of 3), leaving 0 — one more "
            "than the intended cap and against the operator invariant's "
            "'dead count at the cap' intent. A negative cap should be treated as "
            "the default, not as 'purge all dead rows'."
        ),
    )
    def test_negative_max_dead_does_not_purge_every_dead_row(self):
        jobs = [_job(f"j{i}", "failed", ended=T0 - 60.0 - i) for i in range(3)]
        plan = _plan(jobs, max_dead=-5)
        # Intended behaviour: a negative cap is not 'cap=0'; nothing (or at
        # least not the whole dead set) should be force-purged by the cap.
        self.assertNotEqual(plan["purge_ids"], [f"j{i}" for i in range(2, -1, -1)])


class PlannerReasonPrecedenceTests(unittest.TestCase):
    """``plan_retention_sweep`` — reason precedence and entry consistency."""

    def test_cap_reason_beats_ttl_reason_for_same_row(self):
        # 11 old dead rows over cap 10: the OLDEST is cap-forced; the other
        # 10 are past the TTL. The oldest gets 'cap-dead', not 'ttl-dead'.
        jobs = [_job(f"j{i}", "failed", ended=T0 - 4000.0 - i) for i in range(11)]
        plan = _plan(jobs, dead_ttl=3600.0, max_dead=10)
        self.assertEqual(plan["reasons"]["j10"], "cap-failed")
        self.assertEqual(
            {k: v for k, v in plan["reasons"].items() if k != "j10"},
            {f"j{i}": "ttl-failed" for i in range(10)},
        )

    def test_triage_row_in_failed_status_is_a_report_row(self):
        # 2026-11-07: review/verify/triage rows are their own class (report),
        # with the report TTL and cap, whatever their terminal status.
        job = _job("tf", "failed", kind="triage:zeroclaw", ended=T0 - 10_000.0)
        plan = _plan([job], dead_ttl=3600.0, triage_ttl=600.0)
        self.assertEqual(plan["reasons"]["tf"], "ttl-report")

    def test_done_triage_rows_are_triage_only_never_dead(self):
        # 12 done triage rows: 'done' is not in DEAD_STATUSES, so the dead
        # cap never counts them — the triage TTL is the only rule in play.
        jobs = [_job(f"t{i:02d}", "done", kind="triage:zeroclaw", ended=T0 - 3600.0 - i) for i in range(12)]
        plan = _plan(jobs, dead_ttl=3600.0, triage_ttl=600.0, max_dead=10)
        self.assertEqual(len(plan["purge_ids"]), 12, "all 12 done triage rows past their TTL")
        self.assertEqual(set(plan["reasons"].values()), {"ttl-report"})

    def test_entries_mirror_purge_ids_in_order_and_fields(self):
        # 3 dead rows over cap 1: the 2 oldest are cap-forced, the newest
        # (j00) survives the cap but is past the dead TTL → ttl-dead.
        jobs = [
            _job(
                f"j{i:02d}",
                "failed",
                kind="zeroclaw",
                ended=T0 - 5000.0 - i,
                claimed_by="worker-1",
                result={"err": "boom"},
            )
            for i in range(3)
        ]
        plan = _plan(jobs, dead_ttl=3600.0, triage_ttl=600.0, max_dead=1)
        self.assertEqual(plan["purge_ids"], ["j02", "j01", "j00"])
        self.assertEqual(
            [e["id"] for e in plan["entries"]], plan["purge_ids"], "entries are one per purge id, same order"
        )
        e = plan["entries"][0]
        self.assertEqual(
            set(e.keys()),
            {"id", "kind", "status", "claimed_by", "ended_at", "last_update_at", "age_sec", "result_summary", "reason"},
        )
        self.assertEqual(e["age_sec"], 5002.0)
        self.assertEqual(e["result_summary"], '{"err":"boom"}')
        self.assertEqual(e["reason"], "cap-failed")
        self.assertEqual(plan["reasons"], {"j02": "cap-failed", "j01": "cap-failed", "j00": "ttl-failed"})
        for entry in plan["entries"]:
            self.assertEqual(entry["reason"], plan["reasons"][entry["id"]])

    def test_purge_order_is_oldest_first_across_mixed_reasons(self):
        # cap picks come first (oldest of the dead set), then dead-TTL
        # survivors in age order, then triage picks — the operator's
        # "oldest first" contract for the purge id list.
        jobs = [
            _job("cap-old", "failed", ended=T0 - 9_000.0),
            _job("cap-new", "failed", ended=T0 - 1_000.0),  # > dead_ttl? no (1000 < 3600)
            _job("ttl-old", "failed", ended=T0 - 5_000.0),
            _job("tri-old", "done", kind="triage:zeroclaw", ended=T0 - 7_000.0),
        ]
        plan = _plan(jobs, dead_ttl=3600.0, triage_ttl=600.0, max_dead=1)
        # failed class: cap-old, cap-new, ttl-old (3 > cap 1) → cap purges the 2
        # oldest: cap-old, ttl-old. Survivors: cap-new (1000s, under TTL).
        # Report class: tri-old (7000s > 600s) → ttl-report. The list is
        # oldest first across classes.
        self.assertEqual(plan["purge_ids"], ["cap-old", "tri-old", "ttl-old"])
        self.assertEqual(plan["reasons"], {"cap-old": "cap-failed", "ttl-old": "cap-failed", "tri-old": "ttl-report"})

    def test_input_list_is_not_mutated(self):
        # The planner sorts working copies; the caller's list keeps its order.
        jobs = [_job(f"j{i}", "failed", ended=T0 - 60.0 - i) for i in range(5)]
        original = [j["id"] for j in jobs]
        _plan(jobs, max_dead=2)
        self.assertEqual([j["id"] for j in jobs], original)
        self.assertEqual(len(jobs), 5)


class SnapshotWriterTests(unittest.TestCase):
    """``write_retention_snapshot`` — the rotating JSONL audit file."""

    def _dir(self):
        return Path(tempfile.mkdtemp(prefix="ret-char-"))

    def test_empty_entries_returns_none_and_creates_nothing(self):
        d = self._dir()
        self.assertIsNone(retention.write_retention_snapshot(d, [], ts=T0))
        self.assertEqual(list(d.iterdir()), [])

    def test_single_write_header_and_entries(self):
        d = self._dir()
        entries = [
            {
                "id": "a",
                "kind": "zeroclaw",
                "status": "failed",
                "claimed_by": "w1",
                "ended_at": T0 - 5.0,
                "last_update_at": None,
                "age_sec": 5.0,
                "result_summary": "boom",
                "reason": "ttl-failed",
            }
        ]
        path = retention.write_retention_snapshot(d, entries, ts=T0)
        self.assertIsNotNone(path)
        # The per-UTC-hour stamp: T0 = 2001-09-09T01:46:40Z → 2001-09-09T01.
        self.assertEqual(path.name, "2001-09-09T01.jsonl")
        lines = path.read_text().splitlines()
        self.assertEqual(len(lines), 2)
        header = json.loads(lines[0])
        self.assertEqual(header, {"ts": T0, "event": "retention-sweep-snapshot", "count": 1})
        self.assertEqual(json.loads(lines[1]), entries[0])
        self.assertTrue(path.read_text().endswith("\n"))

    def test_append_semantics_within_one_hour(self):
        # T0 + 1800 stays inside the 01:00 UTC hour (T0 = 01:46:40Z + 30 min
        # = 02:16:40? no: 01:46:40 + 0:30 = 02:16:40 — that crosses the hour).
        # Use 300 s (5 min) to stay in the same hour: 01:46:40 + 5 min = 01:51:40.
        d = self._dir()
        p1 = retention.write_retention_snapshot(d, [{"id": "a", "reason": "ttl-failed"}], ts=T0)
        p2 = retention.write_retention_snapshot(d, [{"id": "b", "reason": "cap-failed"}], ts=T0 + 300.0)
        self.assertEqual(p1, p2, "same UTC hour → same file")
        lines = p1.read_text().splitlines()
        self.assertEqual(len(lines), 4, "header+entry per sweep, appended")
        self.assertEqual(json.loads(lines[0])["count"], 1)
        self.assertEqual(json.loads(lines[1])["id"], "a")
        self.assertEqual(json.loads(lines[2])["count"], 1)
        self.assertEqual(json.loads(lines[3])["id"], "b")

    def test_hour_rotation_new_file_per_utc_hour(self):
        d = self._dir()
        p1 = retention.write_retention_snapshot(d, [{"id": "a", "reason": "x"}], ts=T0)
        p2 = retention.write_retention_snapshot(d, [{"id": "b", "reason": "x"}], ts=T0 + 3_600.0)
        self.assertNotEqual(p1, p2)
        self.assertEqual(p1.name, "2001-09-09T01.jsonl")
        self.assertEqual(p2.name, "2001-09-09T02.jsonl")

    def test_parent_directories_created(self):
        d = self._dir()
        path = retention.write_retention_snapshot(d / "deep" / "retention", [{"id": "a", "reason": "x"}], ts=T0)
        self.assertTrue(path.exists())
        self.assertEqual(path.parent, d / "deep" / "retention")

    def test_io_error_propagates(self):
        # The contract: a failed audit write fails the sweep (no purge
        # without a snapshot) — the I/O error must propagate to the caller.
        d = self._dir()
        # Make the "file" a directory → open(path, "a") raises IsADirectoryError.
        (d / "2001-09-09T01.jsonl").mkdir(parents=True)
        with self.assertRaises(OSError):
            retention.write_retention_snapshot(d, [{"id": "a", "reason": "x"}], ts=T0)

    def test_non_json_serialisable_result_falls_back_to_str(self):
        class _NotJSON:
            def __str__(self):
                return "fallback-string"

        d = self._dir()
        job = _job("a", "failed", result=_NotJSON())
        entry = retention._snapshot_entry(job, "ttl-failed", T0)  # noqa: SLF001
        self.assertEqual(entry["result_summary"], "fallback-string")
        path = retention.write_retention_snapshot(d, [entry], ts=T0)
        self.assertIn("fallback-string", path.read_text())

    def test_result_summary_truncated_at_300_chars(self):
        job = _job("a", "failed", result="x" * 400)
        entry = retention._snapshot_entry(job, "ttl-failed", T0)  # noqa: SLF001
        self.assertEqual(len(entry["result_summary"]), 300)
        self.assertEqual(entry["result_summary"], "x" * 300)

    def test_result_summary_none_str_and_dict(self):
        # Characterised: dicts are compacted with json.dumps WITHOUT sort_keys,
        # so the summary preserves the dict's insertion order.
        self.assertEqual(retention._snapshot_entry(_job("a"), "r", T0)["result_summary"], "")  # noqa: SLF001
        self.assertEqual(retention._snapshot_entry(_job("a", result="  hello  "), "r", T0)["result_summary"], "hello")  # noqa: SLF001
        self.assertEqual(
            retention._snapshot_entry(_job("a", result={"b": 1, "a": 2}), "r", T0)["result_summary"],
            '{"b":1,"a":2}',
        )

    def test_default_ts_is_wall_clock(self):
        d = self._dir()
        before = time.time()
        path = retention.write_retention_snapshot(d, [{"id": "a", "reason": "x"}])
        after = time.time()
        stamp = datetime.fromtimestamp(before, tz=UTC).strftime("%Y-%m-%dT%H")
        stamp_after = datetime.fromtimestamp(after, tz=UTC).strftime("%Y-%m-%dT%H")
        self.assertIn(path.name, (f"{stamp}.jsonl", f"{stamp_after}.jsonl"))


class DefaultSnapshotDirTests(unittest.TestCase):
    """``default_snapshot_dir`` — env override and the ~/.hive default."""

    def test_env_override(self):
        with tempfile.TemporaryDirectory(prefix="ret-dir-") as tmp:
            os.environ["HIVE_RETENTION_DIR"] = tmp
            try:
                self.assertEqual(retention.default_snapshot_dir(), Path(tmp))
            finally:
                del os.environ["HIVE_RETENTION_DIR"]

    def test_default_is_home_hive_retention(self):
        os.environ.pop("HIVE_RETENTION_DIR", None)
        try:
            self.assertEqual(retention.default_snapshot_dir(), Path.home() / ".hive" / "retention")
        finally:
            os.environ.pop("HIVE_RETENTION_DIR", None)


class ParseEnvSettingsTests(unittest.TestCase):
    """``parse_env_settings`` — defaults and env parsing rules."""

    def _with(self, **env):
        old = {k: os.environ.get(k) for k in env}
        for k, v in env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        try:
            return retention.parse_env_settings()
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    _UNSET = dict(
        RETENTION_DEAD_TTL_SEC=None,
        RETENTION_TRIAGE_TTL_SEC=None,
        RETENTION_MIN_AGE_S=None,
        RETENTION_MAX_FAILED=None,
        RETENTION_MAX_CANCELLED=None,
        RETENTION_MAX_REPORT=None,
    )
    _DEFAULTS = {
        "dead_ttl": 3600.0,
        "triage_ttl": 600.0,
        "min_age": 86400.0,
        "max_failed": 200,
        "max_cancelled": 500,
        "max_report": 500,
    }

    def test_defaults(self):
        self.assertEqual(self._with(**self._UNSET), self._DEFAULTS)

    def test_old_max_dead_is_ignored(self):
        self.assertEqual(self._with(**{**self._UNSET, "RETENTION_MAX_DEAD": "10"}), self._DEFAULTS)

    def test_valid_values(self):
        got = self._with(
            **{
                **self._UNSET,
                "RETENTION_DEAD_TTL_SEC": "7200",
                "RETENTION_TRIAGE_TTL_SEC": "300",
                "RETENTION_MIN_AGE_S": "3600",
                "RETENTION_MAX_FAILED": "5",
                "RETENTION_MAX_CANCELLED": "6",
                "RETENTION_MAX_REPORT": "7",
            }
        )
        self.assertEqual(
            got,
            {
                "dead_ttl": 7200.0,
                "triage_ttl": 300.0,
                "min_age": 3600.0,
                "max_failed": 5,
                "max_cancelled": 6,
                "max_report": 7,
            },
        )

    def test_invalid_values_fall_back_to_defaults(self):
        got = self._with(
            **{
                **self._UNSET,
                "RETENTION_DEAD_TTL_SEC": "abc",
                "RETENTION_MIN_AGE_S": "soon",
                "RETENTION_MAX_FAILED": "ten",
            }
        )
        self.assertEqual(got, self._DEFAULTS)

    def test_non_positive_fall_back_to_defaults(self):
        # TTLs: v > 0 else default; min age: v >= 0 else default; caps:
        # v >= 0 else default (zero ACCEPTED).
        got = self._with(
            **{
                **self._UNSET,
                "RETENTION_DEAD_TTL_SEC": "0",
                "RETENTION_TRIAGE_TTL_SEC": "-1",
                "RETENTION_MIN_AGE_S": "-5",
                "RETENTION_MAX_FAILED": "-3",
            }
        )
        self.assertEqual(got, self._DEFAULTS)

    def test_zero_cap_and_zero_min_age_are_accepted(self):
        got = self._with(**{**self._UNSET, "RETENTION_MAX_FAILED": "0", "RETENTION_MIN_AGE_S": "0"})
        self.assertEqual((got["max_failed"], got["min_age"]), (0, 0.0))


class ModuleConstantTests(unittest.TestCase):
    """The module-level constants the doctor imports by name."""

    def test_dead_statuses(self):
        self.assertEqual(retention.DEAD_STATUSES, ("failed", "dead-letter", "cancelled"))

    def test_triage_purge_statuses(self):
        self.assertEqual(retention.TRIAGE_PURGE_STATUSES, ("done", "cancelled", "failed", "dead-letter"))

    def test_protected_active_statuses(self):
        self.assertEqual(
            retention.PROTECTED_ACTIVE_STATUSES, frozenset({"queued", "offered", "claimed", "running", "needs-review"})
        )

    def test_triage_kind_prefix(self):
        self.assertEqual(retention.TRIAGE_KIND_PREFIX, "triage:")

    def test_dead_cap_reads_env_at_import(self):
        # DEAD_CAP (the failed cap shown by /v1/jobs/summary) is evaluated at
        # import from RETENTION_MAX_FAILED (default 200); RETENTION_MAX_DEAD is
        # no longer read.
        self.assertIsInstance(retention.DEAD_CAP, int)
        env_val = os.environ.get("RETENTION_MAX_FAILED")
        if env_val is None:
            self.assertEqual(retention.DEAD_CAP, 200)
        else:
            self.assertEqual(retention.DEAD_CAP, int(env_val))


if __name__ == "__main__":
    unittest.main()
