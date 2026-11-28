"""An empty-diff review closes as nothing-to-review; it is never reviewer_unavailable.

Live 2026-11-10 02:30Z: every failed cerberus-reviewer job since 02:20Z (7 rows,
e.g. 01a1c38e-a5db) reviewed a freebuff branch whose diff vs base was EMPTY:
zoder said "review incomplete: no review chunks were generated" (substance
Empty) and the row was recorded ``reviewer_unavailable`` -- which the doctor's
S1 detector turns into an awaiting_review retry and the loop outcome requeues,
for ever (~0.6 min zoder runs per pass).

Operator 2026-11-10: "before dispatching a review, if head is already in the
base (or the diff is empty) close the review as nothing-to-review/merged with
evidence instead of running zoder, and never classify it reviewer_unavailable
(it triggers retries)."
"""

from __future__ import annotations

import os
import unittest

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

from hive.review_queue import EMPTY_DIFF_MARKERS, empty_diff_close_reason, legacy_review_failure
from hive.workers import doctor_scenarios as sc
from hive.workers import loop_outcome

NO_EVENTS = lambda _jid: None  # noqa: E731

MARKER = "review incomplete: no review chunks were generated"
BARE_MARKER = "no review chunks were generated"


def _row(jid="job-1", reason=None, tail="", kind="build:zeroclaw", **res_extra):
    result = {"tail": tail}
    if reason:
        result["loop_result"] = {"teardown": {"reason": reason}}
    result.update(res_extra)
    return {"id": jid, "kind": kind, "result": result, "parent_job_id": None, "eligible_kinds": ["zeroclaw"]}


class ClassifyEmptyDiffTests(unittest.TestCase):
    """``loop_outcome.classify``: the empty marker beats the reviewer_unavailable teardown."""

    def test_marker_in_the_tail_beats_the_reviewer_unavailable_teardown(self):
        row = _row(reason="reviewer_unavailable", tail=f'"review_error": "{MARKER}"')
        self.assertEqual(loop_outcome.classify(row, NO_EVENTS), loop_outcome.EMPTY_DIFF)

    def test_marker_in_the_error_beats_the_reviewer_unavailable_teardown(self):
        row = _row(reason="reviewer_unavailable", error=BARE_MARKER)
        self.assertEqual(loop_outcome.classify(row, NO_EVENTS), loop_outcome.EMPTY_DIFF)

    def test_no_commits_on_top_of_base_beats_the_reviewer_unavailable_teardown(self):
        row = _row(reason="reviewer_unavailable", error="no commits on top of base f97422a3; exit code 20")
        self.assertEqual(loop_outcome.classify(row, NO_EVENTS), loop_outcome.EMPTY_DIFF)

    def test_marker_beats_an_events_teardown_of_reviewer_unavailable(self):
        row = _row(tail=MARKER)
        events = lambda _j: [{"phase": "teardown", "reason": "reviewer_unavailable"}]  # noqa: E731
        self.assertEqual(loop_outcome.classify(row, events), loop_outcome.EMPTY_DIFF)

    def test_a_plain_reviewer_unavailable_still_classifies_reviewer_unavailable(self):
        row = _row(reason="reviewer_unavailable", tail="all healthy endpoints failed; busy")
        self.assertEqual(loop_outcome.classify(row, NO_EVENTS), loop_outcome.REVIEWER_UNAVAILABLE)

    def test_the_other_teardown_reasons_still_map_to_their_classes(self):
        cases = {
            "approved": loop_outcome.APPROVED_UNMERGED,
            "author_failed": loop_outcome.AUTHOR_FAILED,
            "timeout": loop_outcome.TIMEOUT,
            "crash": loop_outcome.CRASH,
            "exhausted": loop_outcome.EXHAUSTED,
            "nothing_to_commit": loop_outcome.NOTHING_TO_COMMIT,
        }
        for reason, want in cases.items():
            self.assertEqual(loop_outcome.classify(_row(reason=reason), NO_EVENTS), want, reason)


class S1NeverOnEmptyDiffTests(unittest.TestCase):
    """``detect_reviewer_unavailable`` must not write ``failure_reason`` on an empty diff."""

    def _row(self, error):
        return {
            "id": "r1",
            "kind": "review:build:zeroclaw",
            "status": "failed",
            "result": {
                "failure_reason": "reviewer_unavailable",
                "error": error,
                "loop_result": {"teardown": {"reason": "reviewer_unavailable"}},
            },
        }

    def test_s1_writes_nothing_on_the_empty_marker(self):
        self.assertIsNone(sc.detect_reviewer_unavailable(self._row(MARKER), [], {}, {}))

    def test_s1_writes_nothing_on_no_commits_on_top_of_base(self):
        self.assertIsNone(sc.detect_reviewer_unavailable(self._row("no commits on top of base f97422a3"), [], {}, {}))

    def test_s1_still_fires_on_a_plain_outage(self):
        decision = sc.detect_reviewer_unavailable(self._row("all healthy endpoints failed"), [], {}, {})
        self.assertIsNotNone(decision)
        self.assertEqual(decision.field_fix.get("failure_reason"), "reviewer_unavailable")


class LegacyFailureKindTests(unittest.TestCase):
    """``legacy_review_failure``: the empty marker is not a busy route."""

    def test_the_full_empty_marker_is_not_a_busy_route(self):
        self.assertEqual(legacy_review_failure({"error": MARKER}), "empty_diff")

    def test_the_bare_empty_marker_is_not_a_busy_route(self):
        self.assertEqual(legacy_review_failure({"error": BARE_MARKER}), "empty_diff")

    def test_no_commits_on_top_of_base_is_not_a_busy_route(self):
        self.assertEqual(legacy_review_failure({"error": "no commits on top of base deadbeef"}), "empty_diff")

    def test_the_bare_busy_signature_is_still_review_busy(self):
        self.assertEqual(legacy_review_failure({"error": "no review chunks, endpoint busy"}), "review_busy")

    def test_reviewer_unavailable_text_still_maps_reviewer_unavailable(self):
        self.assertEqual(legacy_review_failure({"failure_reason": "reviewer_unavailable"}), "reviewer_unavailable")


class EmptyDiffCloseReasonTests(unittest.TestCase):
    """``empty_diff_close_reason``: the one definition of "there is no review to run"."""

    def test_the_empty_delivery_closes_as_nothing_to_review(self):
        job = {
            "id": "j",
            "kind": "build:zeroclaw",
            "head_branch": "freebuff/FB1",
            "result": {"commits": [], "files_changed": [], "head_sha": "a" * 40, "base_sha": "a" * 40},
        }
        reason, evidence = empty_diff_close_reason(job)
        self.assertEqual(reason, "nothing_to_review")
        self.assertEqual(evidence["head_sha"], "a" * 40)
        self.assertEqual(evidence["head_branch"], "freebuff/FB1")

    def test_the_marker_closes_as_nothing_to_review(self):
        job = {"id": "j", "kind": "build:zeroclaw", "result": {"error": MARKER, "head_sha": "b" * 40}}
        reason, _evidence = empty_diff_close_reason(job)
        self.assertEqual(reason, "nothing_to_review")

    def test_recorded_empty_lists_close_even_when_one_sha_is_missing(self):
        job = {"id": "j", "kind": "build:zeroclaw", "result": {"commits": [], "files_changed": []}}
        reason, _evidence = empty_diff_close_reason(job)
        self.assertEqual(reason, "nothing_to_review")

    def test_the_merged_fact_closes_as_merged_into_target(self):
        job = {"id": "j", "kind": "build:zeroclaw", "result": {"head_merged_into_target": True, "head_sha": "c" * 40}}
        reason, evidence = empty_diff_close_reason(job)
        self.assertEqual(reason, "merged_into_target")
        self.assertEqual(evidence["reason"], "merged_into_target")

    def test_a_delivered_reviewed_row_is_not_closed(self):
        job = {
            "id": "j",
            "kind": "build:zeroclaw",
            "result": {
                "commits": [{"sha": "d" * 40}],
                "files_changed": ["x.py"],
                "head_sha": "e" * 40,
                "base_sha": "f" * 40,
                "review_evidence": {"reviewers": [{"model": "m", "verdict": "approve"}], "head_sha": "e" * 40},
            },
        }
        self.assertIsNone(empty_diff_close_reason(job))

    def test_the_too_large_diff_is_a_different_defect_and_stays_open(self):
        job = {
            "id": "j",
            "kind": "build:zeroclaw",
            "result": {
                "error": "review incomplete: review diff is 549673 bytes, above the 400000-byte limit",
                "head_sha": "1" * 40,
                "commits": [{"sha": "1" * 40}],
                "files_changed": ["x.py"],
            },
        }
        self.assertIsNone(empty_diff_close_reason(job))

    def test_the_marker_tuple_covers_both_operator_cases(self):
        joined = " ".join(EMPTY_DIFF_MARKERS)
        self.assertIn("no review chunks were generated", joined)
        self.assertIn("no commits on top of base", joined)


if __name__ == "__main__":
    unittest.main()
