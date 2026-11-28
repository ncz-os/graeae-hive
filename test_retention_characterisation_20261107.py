"""Characterisation tests for ``hive.workers.retention`` (2026-11-07).

Companion to ``test_retention_characterisation_20261102.py`` (public surface:
age helper, protected-status no-ops, row filter, TTL boundaries, cap
arithmetic, snapshot writer, env knobs) and to ``test_retention_safety_20261107.py``
(incident protections + doctor-side orchestration). This file pins the
CURRENT behaviour of the branches those two files leave untested:

* ``is_lane_b_job`` — the project-name fallback (whole-token, lower-cased,
  ``/``-stripped, ``.git``-suffixed), the repo/branch helpers, and the
  never-True-on-missing-fields rule;
* ``purge_class`` — the full status/kind matrix, including dead-letter
  triage rows (listed in ``TRIAGE_PURGE_STATUSES`` for the summary, but the
  planner never purges them);
* ``open_references`` — JSON-string ``depends_on`` (valid and corrupt),
  dict deps, falsy entries, int entries, ``parent_job_id`` stringification,
  and the finished-status skip (dead-letter rows are "finished" here);
* ``protection_reason`` — the label precedence order (dead-letter beats
  active beats status beats lane-b beats open-reference beats
  no-timestamp beats min-age);
* ``plan_retention_sweep`` — dedupe-by-id rules (keep-oldest, no-timestamp
  comparison, equal-age first-seen), the ``max_dead`` alias, negative
  ``min_age`` clamping, ``min_age`` clamping the effective TTL, the
  cap-pass skipping ineligible (protected) rows, ``over_cap_after`` when
  the cap cannot be reached, per-class stats shape, and the
  id-stringified sort tie-break;
* ``open_jobs`` — non-dict entries silently ignored, finished rows not
  counted as open, open rows inside ``jobs`` counted;
* ``write_retention_snapshot`` — hour-boundary rotation and the JSON
  encoding of bool/list results;
* ``parse_env_settings`` / ``_env_cap`` — blank and whitespace handling.

The suite is deterministic: the planner is driven with an explicit ``now=``
and the snapshot writer with an explicit ``ts=`` — no wall clock, no
network, no live bus, no production code changes.

DEVIATION NOTE: the dedupe step keys rows by ``str(id)`` (retention.py
"keep the OLDEST" duplicate-id handling). A bus row with integer id ``1``
and one with string id ``"1"`` therefore COLLIDE into a single row: one
queue entry is silently dropped (its timestamp/result vanish from the
plan) and the class total undercounts. Pinned as ``@pytest.mark.xfail
(strict=True)`` below; the production code is not fixed in this task.
"""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

import pytest

from hive.workers import retention

# A fixed "wall clock" for every test in this file (deterministic ages).
T0 = 1_000_000_000.0


def _job(jid, status="failed", kind="zeroclaw", *, ended=None, last_update=None, **extra):
    """A minimal bus-shaped job row."""
    row = {
        "id": jid,
        "kind": kind,
        "status": status,
        "claimed_by": None,
        "ended_at": ended,
        "last_update_at": last_update,
        "result": None,
    }
    row.update(extra)
    return row


def _plan(jobs, **kw):
    kw.setdefault("now", T0)
    # 2026-11-07: characterise the cap/TTL arithmetic with the 24 h age
    # guard off unless a test opts in (mirrors the 20261102 file).
    kw.setdefault("min_age", 0.0)
    return retention.plan_retention_sweep(jobs, **kw)


class IsLaneBJobTests(unittest.TestCase):
    """``is_lane_b_job`` — repo/branch via the control-plane helper plus the
    module's own ``project`` fallback."""

    def test_repo_token_matches_lane_b_repos(self):
        for name in ("riskyeats", "etlantis", "calliope"):
            self.assertTrue(retention.is_lane_b_job({"repo": name}))

    def test_repo_token_strips_url_and_git_suffix(self):
        self.assertTrue(retention.is_lane_b_job({"repo": "ssh://host/git/etlantis.git"}))
        self.assertTrue(retention.is_lane_b_job({"repo": "EtlanTIS"}))  # lower-cased by the helper

    def test_head_branch_prefix_matches_lane_b(self):
        # Characterised: the helper's branch rule is a bare startswith check,
        # so "hv/riskyeats" (a branch on the hive repo whose NAME contains a
        # lane-B token) is treated as lane B by the helper. The exclusion
        # floor's whole-token rule does not reach head_branch here — only
        # repo/project/description go through it.
        self.assertTrue(retention.is_lane_b_job({"head_branch": "riskyeats/share-card"}))
        self.assertTrue(retention.is_lane_b_job({"head_branch": "hv/riskyeats"}))
        self.assertFalse(retention.is_lane_b_job({"head_branch": "hv/main"}))

    def test_project_fallback_is_whole_token(self):
        # The module's own check: strip, lower, keep the last "/" segment,
        # drop ".git" — then exact membership in LANE_B_REPOS.
        self.assertTrue(retention.is_lane_b_job({"project": "etlantis"}))
        self.assertTrue(retention.is_lane_b_job({"project": "/opt/repos/calliope"}))
        self.assertTrue(retention.is_lane_b_job({"project": "git/riskyeats.git"}))
        self.assertTrue(retention.is_lane_b_job({"project": "  Calliope.GIT "}))
        self.assertFalse(retention.is_lane_b_job({"project": "etlantis-fork"}))
        self.assertFalse(retention.is_lane_b_job({"project": "my-riskyeats"}))

    def test_missing_fields_are_not_lane_b(self):
        self.assertFalse(retention.is_lane_b_job({}))
        self.assertFalse(retention.is_lane_b_job({"project": None, "repo": None}))
        self.assertFalse(retention.is_lane_b_job({"repo": "graeae-hive"}))
        self.assertFalse(retention.is_lane_b_job({"project": "graeae-hive"}))

    def test_project_alone_reaches_the_floor_via_lane_b_helper(self):
        # lane_b() itself reads repo OR project, so a bare lane-B project is
        # True even before the module's own fallback runs.
        self.assertTrue(retention.is_lane_b_job({"project": "etlantis"}))
        self.assertTrue(retention.is_lane_b_job({"lane_b_excluded": True}))


class PurgeClassMatrixTests(unittest.TestCase):
    """``purge_class`` — the full status/kind matrix."""

    def test_done_is_report_only_for_triage(self):
        self.assertEqual(retention.purge_class({"status": "done", "kind": "triage:x"}), "report")
        self.assertIsNone(retention.purge_class({"status": "done", "kind": "review:x"}))
        self.assertIsNone(retention.purge_class({"status": "done", "kind": "zeroclaw"}))
        self.assertIsNone(retention.purge_class({"status": "done", "kind": None}))

    def test_failed_and_cancelled_report_kinds_are_report(self):
        for status in ("failed", "cancelled"):
            for kind in ("review:x", "verify:x", "triage:x"):
                self.assertEqual(retention.purge_class({"status": status, "kind": kind}), "report", f"{status}/{kind}")

    def test_failed_and_cancelled_other_kinds_are_their_own_class(self):
        self.assertEqual(retention.purge_class({"status": "failed", "kind": "zeroclaw"}), "failed")
        self.assertEqual(retention.purge_class({"status": "cancelled", "kind": "zeroclaw"}), "cancelled")
        self.assertEqual(retention.purge_class({"status": "cancelled", "kind": None}), "cancelled")
        self.assertEqual(retention.purge_class({"status": "failed", "kind": ""}), "failed")

    def test_statuses_outside_the_matrix_are_never_purged(self):
        # NOTE: done/triage:* is the ONE exception (see the done test above).
        for status in ("dead-letter", "queued", "offered", "claimed", "running", "needs-review",
                       "failed_completion", "expired", None):
            for kind in ("triage:x", "review:x", "zeroclaw", None):
                self.assertIsNone(retention.purge_class({"status": status, "kind": kind}), f"{status}/{kind}")


class OpenReferencesTests(unittest.TestCase):
    """``open_references`` — which ids an OPEN row still points at."""

    def test_open_row_lists_its_dependencies_and_parent(self):
        refs = retention.open_references(
            [{"id": "w", "status": "queued", "depends_on": ["a", "b"], "parent_job_id": "p"}]
        )
        self.assertEqual(refs, {"a", "b", "p"})

    def test_finished_rows_never_protect(self):
        # Every FINISHED_STATUSES member, including dead-letter and
        # failed_completion, is skipped even when it names refs.
        for status in sorted(retention.FINISHED_STATUSES):
            self.assertEqual(
                retention.open_references([{"id": "w", "status": status, "depends_on": ["x"], "parent_job_id": "y"}]),
                set(),
                status,
            )

    def test_open_statuses_do_protect(self):
        for status in ("queued", "offered", "claimed", "running", "needs-review", "expired", None):
            self.assertEqual(
                retention.open_references([{"id": "w", "status": status, "parent_job_id": "y"}]),
                {"y"},
                status,
            )

    def test_depends_on_json_string_is_parsed(self):
        refs = retention.open_references([{"id": "w", "status": "queued", "depends_on": '["a", "b"]'}])
        self.assertEqual(refs, {"a", "b"})

    def test_corrupt_depends_on_json_is_ignored(self):
        # A bad JSON string is treated as no deps (not an error).
        self.assertEqual(retention.open_references([{"id": "w", "status": "queued", "depends_on": "not-json"}]), set())

    def test_non_list_depends_on_is_ignored(self):
        # A dict parses as JSON but is not a list → no refs. A plain string
        # is not JSON-parsed at all.
        self.assertEqual(retention.open_references([{"id": "w", "status": "queued", "depends_on": {"a": 1}}]), set())
        self.assertEqual(retention.open_references([{"id": "w", "status": "queued", "depends_on": "a,b"}]), set())

    def test_falsy_dep_entries_are_skipped_and_others_stringified(self):
        refs = retention.open_references([{"id": "w", "status": "queued", "depends_on": ["a", "", None, 0, 7]}])
        self.assertEqual(refs, {"a", "7"})

    def test_parent_job_id_is_stringified(self):
        self.assertEqual(retention.open_references([{"id": "w", "status": "running", "parent_job_id": 123}]), {"123"})
        self.assertEqual(retention.open_references([{"id": "w", "status": "running", "parent_job_id": 0}]), set())

    def test_non_dict_entries_are_ignored(self):
        self.assertEqual(retention.open_references(["junk", 42, None]), set())


class ProtectionReasonPrecedenceTests(unittest.TestCase):
    """``protection_reason`` — label precedence (order only changes the label)."""

    def _reason(self, job, **kw):
        kw.setdefault("now", T0)
        kw.setdefault("min_age", 0.0)
        return retention.protection_reason(job, **kw)

    def test_dead_letter_label_beats_everything(self):
        # dead-letter + lane B + referenced + young + no timestamp → still "dead-letter".
        job = _job("x", "dead-letter", repo="riskyeats", ended=None)
        self.assertEqual(self._reason(job, referenced={"x"}), "dead-letter")

    def test_active_label_beats_status_and_lane_b(self):
        job = _job("x", "running", repo="riskyeats", ended=None)
        self.assertEqual(self._reason(job, referenced={"x"}), "active")

    def test_status_label_for_unpurgeable_statuses(self):
        for status, kind in (("done", "zeroclaw"), ("done", "review:x"), ("failed_completion", "triage:x"), (None, None)):
            job = _job("x", status, kind=kind, ended=T0 - 99_999.0)
            self.assertEqual(self._reason(job, referenced={"x"}), "status", f"{status}/{kind}")

    def test_lane_b_label_beats_reference_and_age(self):
        job = _job("x", "failed", repo="riskyeats", ended=T0 - 1.0)
        self.assertEqual(self._reason(job, referenced={"x"}, min_age=86_400.0), "lane-b")

    def test_open_reference_label_beats_age(self):
        job = _job("x", "failed", ended=T0 - 1.0)
        self.assertEqual(self._reason(job, referenced={"x"}, min_age=86_400.0), "open-reference")

    def test_no_timestamp_label_beats_min_age(self):
        job = _job("x", "failed", ended=None)
        self.assertEqual(self._reason(job, min_age=86_400.0), "no-timestamp")

    def test_min_age_label_and_eligibility(self):
        young = _job("x", "failed", ended=T0 - 10.0)
        self.assertEqual(self._reason(young, min_age=86_400.0), "min-age")
        # age == min_age exactly → eligible (the guard is strictly <)
        exact = _job("x", "failed", ended=T0 - 86_400.0)
        self.assertIsNone(self._reason(exact, min_age=86_400.0))
        # a future timestamp (negative age) is also "min-age", not eligible
        future = _job("x", "failed", ended=T0 + 10.0)
        self.assertEqual(self._reason(future, min_age=86_400.0), "min-age")

    def test_none_means_eligible(self):
        job = _job("x", "failed", ended=T0 - 86_401.0)
        self.assertIsNone(self._reason(job, min_age=86_400.0))


class PlannerDedupeTests(unittest.TestCase):
    """``plan_retention_sweep`` — the duplicate-id "keep the OLDEST" rule."""

    def test_older_duplicate_wins_regardless_of_order(self):
        rows = [_job("d", "failed", ended=T0 - 50.0), _job("d", "failed", ended=T0 - 500.0)]
        plan = _plan(rows, max_failed=0)
        self.assertEqual(plan["purge_ids"], ["d"])
        self.assertEqual(plan["entries"][0]["ended_at"], T0 - 500.0)
        self.assertEqual(plan["entries"][0]["age_sec"], 500.0)
        plan2 = _plan(list(reversed(rows)), max_failed=0)
        self.assertEqual(plan2["entries"][0]["ended_at"], T0 - 500.0)

    def test_newer_duplicate_replaces_older_when_seen_second(self):
        # a_new > a_prev → the second row takes over (it is older... note the
        # rule keeps the LARGER age: the OLDER row). Characterised: first seen
        # at age 50, second at age 500 → the second (age 500) is kept.
        rows = [_job("d", "failed", ended=T0 - 50.0, result="first"), _job("d", "failed", ended=T0 - 500.0, result="second")]
        plan = _plan(rows, max_failed=0)
        self.assertEqual(plan["entries"][0]["result_summary"], "second")

    def test_duplicate_without_timestamp_does_not_replace_templated_row(self):
        # a_new is None → the existing (timestamped) row is kept.
        rows = [_job("d", "failed", ended=T0 - 50.0), _job("d", "failed", ended=None)]
        plan = _plan(rows, max_failed=0)
        self.assertEqual(plan["entries"][0]["ended_at"], T0 - 50.0)

    def test_equal_age_keeps_first_seen_row(self):
        rows = [_job("d", "failed", ended=T0 - 50.0, result="first"), _job("d", "failed", ended=T0 - 50.0, result="second")]
        plan = _plan(rows, max_failed=0)
        self.assertEqual(plan["entries"][0]["result_summary"], "first")

    def test_single_duplicate_row_after_many(self):
        # Three same-id rows: only the oldest survives the dedupe.
        rows = [
            _job("d", "failed", ended=T0 - 10.0),
            _job("d", "failed", ended=T0 - 300.0),
            _job("d", "failed", ended=T0 - 200.0),
        ]
        plan = _plan(rows, max_failed=0)
        self.assertEqual(plan["purge_ids"], ["d"])
        self.assertEqual(plan["classes"]["failed"]["total"], 1)
        self.assertEqual(plan["entries"][0]["age_sec"], 300.0)

    @pytest.mark.xfail(
        strict=True,
        reason=(
            "Suspected defect, pinned NOT fixed: the dedupe step keys rows by "
            "str(id), so an integer id 1 and a string id \"1\" (plausible bus "
            "schema drift between producers) COLLIDE into one row. One real "
            "queue entry is silently dropped — its timestamp/result vanish "
            "from the plan and the class total undercounts (2 rows → total 1). "
            "Two distinct queue entries must both appear in the plan."
        ),
    )
    def test_int_and_str_id_do_not_collide(self):
        rows = [_job(1, "failed", ended=T0 - 100.0), _job("1", "failed", ended=T0 - 200.0)]
        plan = _plan(rows, max_failed=0)
        # Intended behaviour: two distinct rows, both eligible, both purged.
        self.assertEqual(len(plan["purge_ids"]), 2)
        self.assertEqual(plan["classes"]["failed"]["total"], 2)


class PlannerReferenceProtectionTests(unittest.TestCase):
    """``plan_retention_sweep`` — ``open_references`` feeding the cap/TTL passes."""

    def test_open_row_inside_jobs_protects(self):
        rows = [_job("dep", "failed", ended=T0 - 99_999.0), _job("waiter", "queued", depends_on=["dep"])]
        plan = _plan(rows, max_failed=0)
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"], {"open-reference": 1, "active": 1})

    def test_open_jobs_list_extends_protection(self):
        rows = [_job("dep", "failed", ended=T0 - 99_999.0)]
        plan = _plan(rows, max_failed=0, open_jobs=[_job("waiter", "queued", depends_on=["dep"])])
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"], {"open-reference": 1})

    def test_open_jobs_non_dict_entries_ignored(self):
        rows = [_job("free", "failed", ended=T0 - 99_999.0)]
        plan = _plan(rows, max_failed=0, open_jobs=[None, "junk", 42, {"no": "id"}])
        self.assertEqual(plan["purge_ids"], ["free"])

    def test_finished_rows_in_open_jobs_do_not_protect(self):
        rows = [_job("dep", "failed", ended=T0 - 99_999.0)]
        plan = _plan(rows, max_failed=0, open_jobs=[_job("w", "done", depends_on=["dep"])])
        self.assertEqual(plan["purge_ids"], ["dep"])

    def test_open_child_protects_its_parent_via_parent_job_id(self):
        rows = [_job("parent", "cancelled", ended=T0 - 99_999.0)]
        plan = _plan(rows, max_cancelled=0, open_jobs=[_job("child", "running", parent_job_id="parent")])
        # Characterised: protection_reason returns the FIRST matching label,
        # so a cancelled parent (never-purge status) is labelled "status" even
        # though an open child points at it — the reference does not add a
        # second protected row, and the parent is not purged.
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"], {"open-reference": 1})

    def test_string_json_depends_from_open_row_protects(self):
        rows = [_job("dep", "failed", ended=T0 - 99_999.0)]
        plan = _plan(rows, max_failed=0, open_jobs=[_job("w", "queued", depends_on='["dep"]')])
        self.assertEqual(plan["purge_ids"], [])

    def test_corrupt_string_depends_does_not_protect(self):
        rows = [_job("dep", "failed", ended=T0 - 99_999.0)]
        plan = _plan(rows, max_failed=0, open_jobs=[_job("w", "queued", depends_on="corrupt")])
        self.assertEqual(plan["purge_ids"], ["dep"])

    def test_int_parent_protects_matching_string_id(self):
        # parent_job_id 123 stringifies to "123" and protects the row whose id
        # is the string "123" (same str() coercion both sides).
        rows = [_job("123", "failed", ended=T0 - 99_999.0)]
        plan = _plan(rows, max_failed=0, open_jobs=[_job("c", "running", parent_job_id=123)])
        self.assertEqual(plan["purge_ids"], [])


class PlannerCapAndTtlInteractionTests(unittest.TestCase):
    """``plan_retention_sweep`` — cap pass skipping ineligible rows, TTL
    clamped by min_age, per-class stats."""

    def test_cap_pass_skips_protected_rows_and_picks_oldest_eligible(self):
        # 5 rows (1 old + 4 no-timestamp) at cap 4: the 4 no-timestamp rows
        # are never eligible; the cap cannot reduce the class below 4, so
        # only the oldest ELIGIBLE row is purged.
        rows = [_job("old", "failed", ended=T0 - 99_999.0)] + [_job(f"f{i}", "failed") for i in range(4)]
        plan = _plan(rows, max_failed=4)
        self.assertEqual(plan["purge_ids"], ["old"])
        self.assertEqual(plan["reasons"], {"old": "cap-failed"})

    def test_cap_stays_exceeded_when_no_eligible_rows(self):
        # 4 no-timestamp rows at cap 2: nothing can be purged; the class
        # reports its exceeded state instead of hiding it.
        rows = [_job(f"f{i}", "failed") for i in range(4)]
        plan = _plan(rows, max_failed=2)
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"], {"no-timestamp": 4})
        self.assertEqual(
            plan["classes"]["failed"],
            {"total": 4, "eligible": 0, "cap": 2, "ttl": 3600.0, "purge": 0, "over_cap_after": 2},
        )

    def test_classes_stats_shape_per_class(self):
        rows = [
            _job("r", "failed", kind="review:x", ended=T0 - 99_999.0),
            _job("c", "cancelled", ended=T0 - 99_999.0),
            _job("f", "failed", ended=T0 - 99_999.0),
        ]
        plan = _plan(rows, max_report=0, max_cancelled=0, max_failed=0, dead_ttl=600.0, triage_ttl=300.0)
        self.assertEqual(set(plan["classes"]), {"report", "cancelled", "failed"})
        for klass, expected_ttl in (("report", 300.0), ("cancelled", 600.0), ("failed", 600.0)):
            stats = plan["classes"][klass]
            self.assertEqual(
                set(stats), {"total", "eligible", "cap", "ttl", "purge", "over_cap_after"}, klass
            )
            self.assertEqual(stats["ttl"], expected_ttl, klass)
            self.assertEqual(stats["total"], 1, klass)
            self.assertEqual(stats["purge"], 1, klass)
            self.assertEqual(stats["over_cap_after"], 0, klass)

    def test_max_dead_alias_overrides_max_failed(self):
        rows = [_job(f"j{i}", "failed", ended=T0 - 60.0 - i) for i in range(5)]
        plan = _plan(rows, max_failed=500, max_dead=1)
        self.assertEqual(len(plan["purge_ids"]), 4)
        self.assertEqual(set(plan["reasons"].values()), {"cap-failed"})

    def test_negative_min_age_clamps_to_zero(self):
        # Characterised: min_age is clamped to max(0, ...) — a negative min_age
        # behaves like 0 (a 1 s-old row IS eligible), but it does NOT make the
        # row purgable on its own: the cap must force it out.
        plan = _plan([_job("n", "failed", ended=T0 - 1.0)], min_age=-100.0, dead_ttl=3600.0)
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["classes"]["failed"]["eligible"], 1)
        plan2 = _plan([_job("n", "failed", ended=T0 - 1.0)], min_age=-100.0, dead_ttl=3600.0, max_failed=0)
        self.assertEqual(plan2["purge_ids"], ["n"])
        self.assertEqual(plan2["protected"], {})

    def test_min_age_clamps_effective_ttl(self):
        # age 3000 s beats the 600 s TTL but is under the 24 h min age: no
        # purge. The class records the CLAMPED ttl (max(ttl, min_age)).
        plan = _plan([_job("y", "failed", ended=T0 - 3000.0)], min_age=86_400.0, dead_ttl=600.0)
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"], {"min-age": 1})
        self.assertEqual(plan["classes"]["failed"]["ttl"], 86_400.0)

    def test_future_timestamp_row_labeled_min_age_never_eligible(self):
        # Characterised: a future timestamp (negative age) fails the
        # `age < min_age` guard (negative < 0.0 is True), so protection_reason
        # labels it "min-age" and the row is NEVER eligible — the cap cannot
        # push it out either. It survives with the class over its cap.
        plan = _plan([_job("fut", "failed", ended=T0 + 500.0)], max_failed=0)
        self.assertEqual(plan["purge_ids"], [])
        self.assertEqual(plan["protected"], {"min-age": 1})
        self.assertEqual(plan["classes"]["failed"]["over_cap_after"], 1)
        # A PAST timestamp (age > 0) has no such guard: the cap CAN force it
        # out even when it is younger than the TTL.
        plan2 = _plan([_job("young", "failed", ended=T0 - 10.0)], max_failed=0)
        self.assertEqual(plan2["purge_ids"], ["young"])
        self.assertEqual(plan2["reasons"]["young"], "cap-failed")

    def test_purge_ids_and_entries_oldest_first_tie_break_by_id(self):
        # Equal ages → sorted by str(id): "aa" before "zz".
        rows = [_job("zz", "failed", ended=T0 - 100.0), _job("aa", "failed", ended=T0 - 100.0)]
        plan = _plan(rows, max_failed=0)
        self.assertEqual(plan["purge_ids"], ["aa", "zz"])

    def test_reasons_rebuilt_in_entry_order(self):
        # Two rows past TTL with different ages: the reasons dict is keyed in
        # the final (oldest-first) entry order.
        rows = [_job("new", "failed", ended=T0 - 4000.0), _job("old", "failed", ended=T0 - 9000.0)]
        plan = _plan(rows, dead_ttl=3600.0)
        self.assertEqual(list(plan["reasons"].keys()), ["old", "new"])
        self.assertEqual(plan["reasons"], {"old": "ttl-failed", "new": "ttl-failed"})

    def test_last_update_at_fallback_age_in_planner(self):
        plan = _plan([_job("u", "failed", ended=None, last_update=T0 - 9999.0)], dead_ttl=3600.0)
        self.assertEqual(plan["purge_ids"], ["u"])
        self.assertEqual(plan["entries"][0]["age_sec"], 9999.0)
        self.assertEqual(plan["entries"][0]["ended_at"], None)
        # The snapshot entry carries the row's raw timestamps: ended_at None,
        # last_update_at the value the age was computed from.
        self.assertEqual(plan["entries"][0]["last_update_at"], T0 - 9999.0)

    def test_ended_at_zero_falls_back_to_last_update_at(self):
        # ended_at = 0 is falsy → the planner uses last_update_at.
        plan = _plan([_job("z", "failed", ended=0, last_update=T0 - 9999.0)], dead_ttl=3600.0)
        self.assertEqual(plan["purge_ids"], ["z"])


class SnapshotEncodingTests(unittest.TestCase):
    """``write_retention_snapshot`` — JSON encoding edges and rotation."""

    def _dir(self):
        return Path(tempfile.mkdtemp(prefix="ret-char-1107-"))

    def test_hour_boundary_rotation(self):
        # T0 = 2001-09-09T01:46:40Z; +1540 s = 02:00:40Z → next UTC hour.
        d = self._dir()
        p1 = retention.write_retention_snapshot(d, [{"id": "a", "reason": "x"}], ts=T0)
        p2 = retention.write_retention_snapshot(d, [{"id": "b", "reason": "x"}], ts=T0 + 1540.0)
        self.assertEqual(p1.name, "2001-09-09T01.jsonl")
        self.assertEqual(p2.name, "2001-09-09T02.jsonl")
        self.assertNotEqual(p1, p2)

    def test_same_hour_same_file_with_counts(self):
        d = self._dir()
        p1 = retention.write_retention_snapshot(d, [{"id": "a", "reason": "x"}], ts=T0)
        p2 = retention.write_retention_snapshot(d, [{"id": "b", "reason": "x"}, {"id": "c", "reason": "x"}], ts=T0 + 60.0)
        self.assertEqual(p1, p2)
        lines = p1.read_text().splitlines()
        self.assertEqual(len(lines), 5)  # 1 + (header+entry) + (header+2 entries)
        self.assertEqual(json.loads(lines[2])["count"], 2)

    def test_bool_and_list_results_round_trip_json(self):
        # json.dumps(True) → "true": bool and list results survive the
        # snapshot round trip as JSON, not Python repr.
        d = self._dir()
        entries = [
            {"id": "b", "reason": "x", "result_summary": "true"},
            {"id": "l", "reason": "x", "result_summary": "[1,2]"},
        ]
        # Sanity: _snapshot_entry really produces those summaries.
        self.assertEqual(retention._snapshot_entry(_job("b", result=True), "x", T0)["result_summary"], "true")  # noqa: SLF001
        self.assertEqual(retention._snapshot_entry(_job("l", result=[1, 2]), "x", T0)["result_summary"], "[1,2]")  # noqa: SLF001
        path = retention.write_retention_snapshot(d, entries, ts=T0)
        self.assertIn('"result_summary":"true"', path.read_text())
        self.assertIn('"result_summary":"[1,2]"', path.read_text())


class ParseEnvSettingsWhitespaceTests(unittest.TestCase):
    """``parse_env_settings`` — blank/whitespace env handling the 20261102 file
    leaves untested."""

    def _with(self, **env):
        keys = ("RETENTION_DEAD_TTL_SEC", "RETENTION_TRIAGE_TTL_SEC", "RETENTION_MIN_AGE_S",
                "RETENTION_MAX_FAILED", "RETENTION_MAX_CANCELLED", "RETENTION_MAX_REPORT")
        old = {k: os.environ.get(k) for k in keys}
        for k in keys:
            os.environ.pop(k, None)
        for k, v in env.items():
            os.environ[k] = v
        try:
            return retention.parse_env_settings()
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    def test_blank_values_fall_back_to_defaults(self):
        # A blank float (" ") raises ValueError → default. A blank cap is
        # treated as unset → default (never an error).
        got = self._with(**{
            "RETENTION_DEAD_TTL_SEC": "  ",
            "RETENTION_MIN_AGE_S": "",
            "RETENTION_MAX_FAILED": "   ",
            "RETENTION_MAX_CANCELLED": " ",
            "RETENTION_MAX_REPORT": "",
        })
        self.assertEqual(
            got,
            {"dead_ttl": 3600.0, "triage_ttl": 600.0, "min_age": 86_400.0, "max_failed": 200,
             "max_cancelled": 500, "max_report": 500},
        )

    def test_whitespace_padded_values_are_accepted(self):
        got = self._with(**{"RETENTION_MAX_FAILED": " 42 ", "RETENTION_MIN_AGE_S": " 300 "})
        self.assertEqual((got["max_failed"], got["min_age"]), (42, 300.0))

    def test_zero_min_age_accepted_negative_rejected(self):
        self.assertEqual(self._with(**{"RETENTION_MIN_AGE_S": "0"})["min_age"], 0.0)
        self.assertEqual(self._with(**{"RETENTION_MIN_AGE_S": "-1"})["min_age"], 86_400.0)

    def test_negative_zero_min_age_is_accepted(self):
        # Characterised: the accept rule is `v > 0 or (allow_zero and v == 0)`;
        # float("-0.0") == 0 is True, so a negative ZERO passes the "allow
        # zero" hole and -0.0 is returned as-is. A genuinely negative value is
        # rejected.
        self.assertEqual(self._with(**{"RETENTION_MIN_AGE_S": "-0.0"})["min_age"], -0.0)


class DeadCapConstantTests(unittest.TestCase):
    """``DEAD_CAP`` — evaluated ONCE at import, not re-read."""

    def test_dead_cap_is_int(self):
        self.assertIsInstance(retention.DEAD_CAP, int)
        self.assertNotIsInstance(retention.DEAD_CAP, bool)

    def test_dead_cap_reflects_env_at_import_time_only(self):
        # Characterised: DEAD_CAP is bound at import. A test-time env change
        # does NOT move it (parse_env_settings re-reads; the constant does not).
        env_val = os.environ.get("RETENTION_MAX_FAILED")
        os.environ["RETENTION_MAX_FAILED"] = "7"
        try:
            if env_val is None:
                self.assertEqual(retention.DEAD_CAP, 200, "module constant keeps the import-time value")
            else:
                self.assertEqual(retention.DEAD_CAP, int(env_val))
            # ...while parse_env_settings sees the fresh value.
            self.assertEqual(retention.parse_env_settings()["max_failed"], 7)
        finally:
            if env_val is None:
                os.environ.pop("RETENTION_MAX_FAILED", None)
            else:
                os.environ["RETENTION_MAX_FAILED"] = env_val


if __name__ == "__main__":
    unittest.main()
