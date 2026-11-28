"""The real bus reconcile under the staged engine gate (lane A, 2026-11-14).

Runs the in-process bus (the harness of ``test_review_reconcile_shape_20261029.py``) with ``HIVE_ENGINE_GATE`` set:

* a stale signed review is typed evidence that owes a re-review, not "no usable verdict", and never replaces evidence
  that already covers the judged head;
* dry_run changes nothing (the row still completes from the unsigned claim; the check is recorded);
* an unlisted source is tally-only under ``HIVE_ENGINE_GATE_ENFORCE_SOURCES``; a listed one fails closed.
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))
os.environ.setdefault("HIVE_BACKEND", "sqlite")

import engine_acceptance_fixtures as fx  # noqa: E402

from hive.bus.domain.review_dispatch import NO_USABLE_VERDICT, STALE_ENGINE_REVIEW, stale_review_reason  # noqa: E402
from test_review_reconcile_shape_20261029 import (  # noqa: E402
    DELIVERED,
    OTHER,
    ReviewReconcileShapeBase,
    worker_review_result,
)


class EngineGateReconcileTests(ReviewReconcileShapeBase):
    def setUp(self):
        super().setUp()
        keys = Path(tempfile.mkdtemp(dir=self._td.name))
        key_file = keys / f"{fx.HOST}.key"
        key_file.write_bytes(fx.TEST_KEY)
        key_file.chmod(0o600)
        self.gate_env = {
            "HIVE_ENGINE_KEYS_DIR": str(keys),
            "HIVE_ENGINE_GATE_STATS": str(Path(self._td.name) / "gate.json"),
        }

    def gate(self, mode, **extra):
        patcher = mock.patch.dict(os.environ, {**self.gate_env, "HIVE_ENGINE_GATE": mode, **extra})
        patcher.start()
        self.addCleanup(patcher.stop)

    def signed_result(self, *, head, claimed=DELIVERED, child=None):
        result = worker_review_result(verdict="approve", head=claimed, base=claimed)
        result["review_envelope"] = fx.mint_review_envelope(
            head=head, model="cerberus-reviewer", job_id=child or fx.JOB_ID
        )
        return result

    def test_a_stale_signed_review_is_typed_evidence_that_owes_a_re_review(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, self.signed_result(head=OTHER, child=child))
        row = self._get(parent)
        self.assertEqual(row["status"], "needs-review", row["result"])
        evidence = row["result"]["review_evidence"]
        self.assertEqual(evidence["reason"], STALE_ENGINE_REVIEW)
        self.assertNotEqual(evidence["reason"], NO_USABLE_VERDICT)
        self.assertIs(evidence["stale_head"], True)
        self.assertIsNone(evidence["verdict"])
        self.assertEqual(evidence["reviewed_head"], OTHER)
        self.assertEqual(evidence["delivered_head"], DELIVERED)
        check = row["result"]["review_envelope_check"]
        self.assertEqual((check["class"], check["stale"], check["enforced"]), ("stale_head", True, True))
        # the existing stale-review path reads it as "owes a review of the judged head"
        self.assertIn("older head", stale_review_reason(row["result"]) or "")

    def test_a_stale_review_never_replaces_evidence_that_covers_the_judged_head(self):
        covering = {
            "review_job_id": "earlier",
            "verdict": {"verdict": "approve", "head": DELIVERED},
            "head_matches": True,
            "reason": "approved exact delivered HEAD",
        }
        self.gate("enforce")
        parent = self.parent_in_review(extra={"review_evidence": covering})
        child = self.manual_child(parent)
        self.complete_child(child, self.signed_result(head=OTHER, child=child))
        row = self._get(parent)
        evidence = row["result"]["review_evidence"]
        self.assertEqual({k: evidence[k] for k in covering}, covering)
        self.assertNotIn("stale_head", evidence)

    def test_dry_run_changes_nothing_and_records_the_stale_check(self):
        self.gate("dry_run")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, self.signed_result(head=OTHER, child=child))
        row = self._get(parent)
        self.assertEqual(row["status"], "done", row["result"])  # the unsigned claim still completes the row today
        self.assertEqual(row["result"]["review_envelope_check"]["class"], "stale_head")
        self.assertFalse(row["result"]["review_envelope_check"]["enforced"])

    def test_an_unlisted_source_is_tally_only_and_a_listed_one_fails_closed(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCE_SOURCES="zeroclaw:hydra/direct")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, worker_review_result(verdict="approve"))  # unsigned, claimed by zeroclaw:e2e (loop)
        row = self._get(parent)
        self.assertEqual(row["status"], "done", row["result"])
        check = row["result"]["review_envelope_check"]
        self.assertEqual(check["exempt"], "unsigned_source_exempt")
        self.assertEqual(check["source"], "zeroclaw:e2e/loop")

    def test_a_listed_source_without_an_envelope_is_refused(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCE_SOURCES="zeroclaw:e2e/loop")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, worker_review_result(verdict="approve"))
        row = self._get(parent)
        self.assertEqual(row["status"], "needs-review", row["result"])
        self.assertEqual(row["result"]["review_evidence"]["reason"], NO_USABLE_VERDICT)
        self.assertEqual(row["result"]["review_envelope_check"]["class"], "no_envelope")
