"""Lane B's REVISE of the enforce rollout (2026-11-14): the gate must bind the merge quorum, not only the parent.

Every test here runs the real wiring: the in-process bus reconcile (the harness of ``test_review_reconcile_shape_20261029``)
writes the child's own gate check; the control plane's readers (``hive.cp.runner``), the doctor's outcome reader and the
review write-back then read the child rows back from the bus. Helpers are tested only where a wiring test cannot reach
(the pure cap arithmetic, the tally lock, the mode parse).
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock

import pytest
from fastapi import HTTPException

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))
os.environ.setdefault("HIVE_BACKEND", "sqlite")

import engine_acceptance_fixtures as fx  # noqa: E402

import agent_bus  # noqa: E402
from hive import review_verdict  # noqa: E402
from hive.bus.deps import emit_event, hive_repo  # noqa: E402
from hive.bus.domain import review_dispatch as rd  # noqa: E402
from hive.bus.routers import admin as admin_router  # noqa: E402
from hive.core import doctor_core, paid_review  # noqa: E402
from hive.cp import review_writeback as rw  # noqa: E402
from hive.cp import runner  # noqa: E402
from hive.engine import bus_gate  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402
from test_review_reconcile_shape_20261029 import (  # noqa: E402
    DELIVERED,
    OTHER,
    ReviewReconcileShapeBase,
    worker_review_result,
)

MODEL = "cerberus-reviewer"
CHECK = review_verdict.GATE_CHECK_FIELD
REFUSED = {CHECK: {"mode": "enforce", "enforced": True, "valid": False, "class": "no_envelope"}}


def _run(coro):
    return asyncio.run(coro)


HEAD_A = "a" * 40
HEAD_B = "b" * 40


class GateWiringBase(ReviewReconcileShapeBase):
    def setUp(self):
        super().setUp()
        keys = Path(tempfile.mkdtemp(dir=self._td.name))
        key_file = keys / f"{fx.HOST}.key"
        key_file.write_bytes(fx.TEST_KEY)
        key_file.chmod(0o600)
        self.stats = str(Path(self._td.name) / "gate.json")
        self.gate_env = {"HIVE_ENGINE_KEYS_DIR": str(keys), "HIVE_ENGINE_GATE_STATS": self.stats}

    def gate(self, mode, **extra):
        patcher = mock.patch.dict(os.environ, {**self.gate_env, "HIVE_ENGINE_GATE": mode, **extra})
        patcher.start()
        self.addCleanup(patcher.stop)

    def result(self, child=None, *, head=None, model=MODEL, claimed=DELIVERED, repo=fx.REPO, claim_model=None):
        """An approve the worker reports at ``claimed``; signed (envelope at ``head``) when ``head`` is given."""
        out = worker_review_result(verdict="approve", head=claimed, base=claimed)
        if claim_model:
            out["reviewer"]["model"] = claim_model
            out["reviewer"]["models"] = [claim_model]
            evidence = out["review_evidence"]
            for entry in (*evidence["reviewers"], evidence["first"]):
                entry["model"] = claim_model
        if head is not None:
            out["review_envelope"] = fx.mint_review_envelope(head=head, model=model, job_id=child, repo=repo)
        return out

    def finish(self, parent, kind, **kw):
        """Complete a review child of ``parent`` the way a worker would; returns the child id."""
        child = self.auto_child(parent) if kind == "auto" else self.manual_child(parent)
        self.complete_child(child, self.result(child, **kw))
        return child

    def counts(self, parent, child):
        """What the control plane's quorum, marker and facts say about ``child`` (read back from the bus)."""
        prow, crow = self._get(parent), self._get(child)
        facts = runner.child_review_facts(prow, crow)
        return {
            "marker": runner.child_review_marker(prow, crow),
            "models": runner.approve_models_at_head(prow, [crow], head=DELIVERED),
            "verdict": facts.get("review_verdict"),
            "model": facts.get("review_model"),
            "head": facts.get("verdict_head"),
        }

    def assert_counted(self, parent, child, model=MODEL):
        got = self.counts(parent, child)
        self.assertEqual(got["marker"], "approved_mergeable", got)
        self.assertEqual(got["models"], [model], got)
        self.assertEqual((got["verdict"], got["model"]), ("approve", model), got)

    def assert_dropped(self, parent, child):
        got = self.counts(parent, child)
        self.assertEqual(got, {"marker": None, "models": [], "verdict": None, "model": None, "head": None}, got)

    def check_of(self, child):
        return (self._get(child)["result"] or {}).get(CHECK)

    def dispatch(self, parent, **kw):
        async def _do():
            async with hive_repo().connection() as tx:
                out = await rd.dispatch_needs_review(
                    tx, hive_repo(), parent, now=time.time(), emit_event=emit_event, **kw
                )
                await tx.commit()
                return out

        return _run(_do())


# ---------------------------------------------------------------------------------------------------------------------
# HIGH: the refusal binds the merge quorum, the lifecycle marker and the facts
# ---------------------------------------------------------------------------------------------------------------------


class RejectedCreditCompletionTests(GateWiringBase):
    """A done PATCH commits an unusable credit verdict without approving its parent."""

    credit = paid_review.BY_PIN["openai-credit-o3"]

    def check_completion(
        self,
        expected_class,
        *,
        judged=DELIVERED,
        signed_head=DELIVERED,
        granted=True,
        coauthors=(),
        alter_envelope=None,
        reported=True,
        reason=rd.NO_USABLE_VERDICT,
        counts=False,
    ):
        self.gate("off", HIVE_PAID_REVIEW_ADMISSION="0")
        parent = self.parent_in_review(head=judged, extra={"models": {"author": "qwen38", "authors": list(coauthors)}})
        self._sql("UPDATE jobs SET claimed_model=? WHERE id=?", ("qwen38", parent))
        child = self.auto_child(parent)
        self._claim(child)
        self._sql(
            "UPDATE jobs SET claimed_provider=?, claimed_model=?, required_capabilities=? WHERE id=?",
            (
                self.credit.provider,
                self.credit.model,
                json.dumps(["hard:" + self.credit.capability] if granted else []),
                child,
            ),
        )
        result = self.result(child, head=signed_head, model=self.credit.model, claim_model=self.credit.model)
        if alter_envelope is not None:
            alter_envelope(result["review_envelope"])
        if not reported:
            result = {**worker_review_result(verdict=None), "review_envelope": result["review_envelope"]}

        self.complete_child(child, result, claim=False)
        crow, prow = self._get(child), self._get(parent)
        self.assertEqual(crow["status"], "done")
        self.assertEqual(crow["result"][CHECK]["class"], expected_class)
        if counts:
            self.assertEqual(prow["status"], "done")
            self.assert_counted(parent, child, model=self.credit.model)
            return
        self.assertEqual(prow["status"], "needs-review")
        evidence = prow["result"]["review_evidence"]
        self.assertEqual(evidence["review_job_id"], child)
        self.assertIsNone(evidence["verdict"])
        self.assertEqual(evidence["reason"], reason)
        self.assertIsNone(runner.child_review_marker(prow, crow, delivered=judged))
        self.assertEqual(runner.approve_models_at_head(prow, [crow], head=judged), [])
        self.assertEqual(runner.reject_models_at_head(prow, [crow], head=judged), [])

    def test_missing_bounded_proof(self):
        self.check_completion("credit_review_ineligible", granted=False)

    def test_wrong_signed_head(self):
        self.check_completion("stale_head", signed_head=OTHER, reason=rd.STALE_ENGINE_REVIEW)

    def test_signed_prefix_does_not_cover_full_judged_head(self):
        self.check_completion("credit_review_ineligible", judged=DELIVERED + "a" * 24)

    def test_credit_reviewer_is_a_coauthor(self):
        self.check_completion("credit_review_ineligible", coauthors=[self.credit.model])

    def test_engine_refuses_unsigned_credit(self):
        self.check_completion("no_envelope", signed_head=None)

    def test_engine_refuses_invalid_signature(self):
        self.check_completion("bad_signature", alter_envelope=lambda env: env["review_result"].update(hmac="0" * 64))

    def test_engine_refuses_non_ascii_signature(self):
        self.check_completion("bad_signature", alter_envelope=lambda env: env["review_result"].update(hmac="é"))

    def test_engine_refuses_malformed_schema_and_outcome(self):
        for field, value in (("schema_version", []), ("outcome", {"code": []})):
            with self.subTest(field=field):
                self.check_completion("bad_shape", alter_envelope=lambda env, f=field, v=value: env.update({f: v}))

    def test_engine_refuses_a_signed_malformed_verdict_section_with_no_report(self):
        def malformed_section(env):
            env["sections"]["verdict"] = ["approve"]
            fx.resign(env)

        self.check_completion("no_model", alter_envelope=malformed_section, reported=False)

    def test_valid_signature_without_a_reported_verdict(self):
        self.check_completion("ok", reported=False)

    def test_independent_signed_credit_counts_at_the_exact_head(self):
        self.check_completion("ok", counts=True)


class EnforceBindsTheQuorumTests(GateWiringBase):
    def test_an_unsigned_child_is_recorded_refused_and_never_reaches_the_quorum(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        check = self.check_of(child)
        self.assertEqual((check["enforced"], check["valid"], check["class"]), (True, False, "no_envelope"))
        self.assertEqual(check["mode"], "enforce")
        self.assert_dropped(parent, child)
        # the parent records the same check (it always did)
        self.assertEqual(self._get(parent)["result"][CHECK]["class"], "no_envelope")

    def test_a_signed_envelope_for_an_older_head_with_an_unsigned_claim_of_the_delivered_head_is_dropped(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto", head=OTHER, claimed=DELIVERED)
        self.assertEqual(self.check_of(child)["class"], "stale_head")
        self.assert_dropped(parent, child)

    def test_an_envelope_model_of_the_author_family_is_dropped_whatever_reviewer_model_claims(self):
        self.gate("enforce")
        parent = self.parent_in_review(extra={"author_model": "qwen38"})
        # the signed model is the author's family; the unsigned result names another reviewer
        child = self.finish(parent, "auto", head=DELIVERED, model="qwen38", claim_model="deepseek-flash")
        self.assertEqual(self.check_of(child)["class"], "family")
        self.assert_dropped(parent, child)

    def test_a_valid_signed_review_counts_and_the_signed_model_wins_over_the_claimed_one(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto", head=DELIVERED, model=MODEL, claim_model="deepseek-flash")
        check = self.check_of(child)
        self.assertEqual((check["enforced"], check["valid"], check["model"]), (True, True, MODEL))
        # one signed review cannot fill a second seat under a model name the worker made up
        self.assert_counted(parent, child, model=MODEL)

    def test_a_forged_or_partial_check_is_not_a_refusal(self):
        self.gate("enforce")
        for check in (
            {"enforced": True},
            {"enforced": True, "valid": None},
            {"enforced": True, "valid": 0},
            {"valid": False},
        ):
            self.assertIsNone(review_verdict.gate_refusal({CHECK: check}), check)
        self.assertIsNone(review_verdict.gate_refusal({CHECK: "refused"}))
        self.assertIsNone(review_verdict.gate_refusal(None))
        self.assertEqual(
            review_verdict.gate_signed_model({CHECK: {"enforced": True, "valid": True, "model": "(failed)"}}), ""
        )
        self.assertEqual(
            review_verdict.gate_signed_model({CHECK: {"enforced": False, "valid": True, "model": MODEL}}), ""
        )
        # a model named by a check that is not in the shape the bus writes is nobody's: no mode, no class
        for shape in ({"enforced": True, "valid": True}, {"enforced": True, "valid": True, "class": "ok"}):
            self.assertEqual(review_verdict.gate_signed_model({CHECK: {**shape, "model": "glm-5.3"}}), "", shape)
        bus = {"mode": "enforce", "enforced": True, "valid": True, "class": "ok", "model": "glm-5.3"}
        self.assertEqual(review_verdict.gate_signed_model({CHECK: bus}), "glm-5.3")
        # ...and on a lane-B row nothing is ever verified
        self.assertEqual(review_verdict.gate_signed_model({CHECK: bus}, rows=({"repo": "ncz-os/riskyeats"},)), "")
        self.assertEqual(review_verdict.gate_signed_model({CHECK: bus}, rows=({"repo": "graeae-hive"},)), "glm-5.3")

    def test_a_refused_review_is_no_finished_review_for_the_strong_changes_block(self):
        self.gate("enforce")
        crow = {"status": "done", "result": {"reviewers": [{"model": MODEL, "verdict": "request_changes"}], **REFUSED}}
        self.assertFalse(runner._finished_review(crow))
        crow["result"] = {k: v for k, v in crow["result"].items() if k != CHECK}
        self.assertTrue(runner._finished_review(crow))

    def test_the_record_survives_a_repeated_done_patch(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.repatch_child_done(child, self.result(child))
        self.assertEqual(self.check_of(child)["class"], "no_envelope")
        self.assert_dropped(parent, child)

    def test_off_and_dry_run_write_nothing_on_the_child_and_the_quorum_is_unchanged(self):
        for mode in ("off", "dry_run"):
            with self.subTest(mode=mode):
                parent = self.parent_in_review()
                with mock.patch.dict(os.environ, {**self.gate_env, "HIVE_ENGINE_GATE": mode}):
                    child = self.finish(parent, "auto")
                self.assertNotIn(CHECK, self._get(child)["result"] or {})
                self.assert_counted(parent, child)

    def test_a_staged_enforce_only_refuses_inside_its_scope(self):
        # a listed class only: the unsigned child is tally-only (class_not_enforced) and still counts; a stale one does not
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCE_CLASSES="stale_head")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.assertEqual(self.check_of(child)["enforced"], False)
        self.assert_counted(parent, child)
        parent2 = self.parent_in_review()
        stale = self.finish(parent2, "auto", head=OTHER)
        self.assertEqual(self.check_of(stale)["enforced"], True)
        self.assert_dropped(parent2, stale)

    def test_an_unlisted_source_is_exempt_and_still_counts(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCE_SOURCES="zeroclaw:hydra/direct")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.assertEqual(self.check_of(child)["exempt"], "unsigned_source_exempt")
        self.assert_counted(parent, child)

    def test_a_listed_host_cannot_leave_the_scope_by_reporting_another_lane(self):
        # worker_review_result carries loop_result, i.e. it reports the ``loop`` lane; the claimant is zeroclaw:e2e
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCE_SOURCES="zeroclaw:e2e/direct")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        check = self.check_of(child)
        self.assertEqual((check["lane"], check["enforced"]), ("loop", True))
        self.assert_dropped(parent, child)

    def test_the_rollback_seam_reads_the_recorded_refusals_as_if_the_gate_never_enforced(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.assert_dropped(parent, child)
        with mock.patch.dict(os.environ, {"HIVE_ENGINE_GATE_RECORDED": "ignore"}):
            self.assert_counted(parent, child)

    def test_the_speaking_child_is_never_a_refused_one_when_a_clean_one_exists(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        good_first = self.finish(parent, "manual", head=DELIVERED)
        refused_later = self.finish(parent, "manual")
        rows = [self._get(parent), self._get(good_first), self._get(refused_later)]
        # drop the parent's own marker so the newest-done rule decides
        rows[0]["result"] = {k: v for k, v in rows[0]["result"].items() if k != "auto_review_job_id"}
        speaking = runner.review_children(rows)[parent]
        self.assertEqual(speaking["id"], good_first)

    def test_finished_marker_stands_refuses_a_gate_refused_child(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        refused = self.finish(parent, "auto")
        crow = self._get(refused)
        self.assertFalse(rd.finished_marker_stands("done", crow["result"], judged_head=DELIVERED))
        control = dict(crow["result"])
        control.pop(CHECK)
        self.assertTrue(rd.finished_marker_stands("done", control, judged_head=DELIVERED))


# ---------------------------------------------------------------------------------------------------------------------
# MEDIUM: the doctor's and the control plane's write-backs
# ---------------------------------------------------------------------------------------------------------------------

HEAD = "d3d61ca0e34d45bc19c77cfa36bb5f961124b2e9"
PARENT = "01a1cb18-9cc2-71b5-83f0-4f774794779a"
CHILD = "01a1cc94-60eb-7cca-912c-ac347ad503e9"
NOW = 1_794_433_000.0


def _wb_parent() -> dict:
    return {
        "id": PARENT,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/x-20261107",
        "claimed_model": "qwen38",
        "updated_at": NOW - 7200.0,
        "result": {
            "head_sha": HEAD,
            "remote_sha": HEAD,
            "remote_verified": True,
            "pushed": True,
            "models": {"author": "qwen38"},
            "review_state": {
                "state": "awaiting_review",
                "author": "qwen38",
                "author_family": "alibaba",
                "tried": [],
                "attempt": 1,
                "max_attempts": 3,
                "next_attempt_at": None,
                "review_job_id": CHILD,
                "review_route": "deepseek-direct",
                "review_model": "deepseek-flash",
                "updated_at": NOW - 8000.0,
            },
        },
    }


def _wb_child(**extra) -> dict:
    result = {"reviewers": [{"model": "deepseek-flash", "verdict": "approve"}], "head_sha": HEAD}
    result.update(extra)
    return {
        "id": CHILD,
        "kind": "review:build:zeroclaw",
        "status": "done",
        "parent_job_id": PARENT,
        "preferred_models": ["deepseek-flash"],
        "claimed_model": "deepseek-flash",
        "result": result,
    }


EXEMPT = {CHECK: {"mode": "enforce", "enforced": False, "valid": False, "class": "no_envelope", "exempt": "x"}}


class WriteBacksAreGatedTests(GateWiringBase):
    def setUp(self):
        super().setUp()
        self.gate("enforce")  # the readers honour recorded checks only while they enforce themselves

    def test_the_doctor_reads_a_refused_child_as_a_reviewer_failure(self):
        control = doctor_core._review_child_outcome(_wb_child(), head_sha=HEAD)
        self.assertEqual(control["kind"], "approve")
        refused = doctor_core._review_child_outcome(_wb_child(**REFUSED), head_sha=HEAD)
        self.assertEqual(refused, {"kind": "reviewer_failure", "failure": "engine_gate_refused", "reviewers": []})
        # a tally-only refusal (not enforced) is a review like any other
        self.assertEqual(doctor_core._review_child_outcome(_wb_child(**EXEMPT), head_sha=HEAD)["kind"], "approve")

    def test_the_cp_write_back_never_records_a_refused_child_as_an_approve(self):
        entry = rw.decide(_wb_parent(), [_wb_child()], now=NOW)
        self.assertTrue(entry["rule"].endswith(":approved"), entry["rule"])
        self.assertEqual(entry["inputs"]["verdict"]["reviewers"][0]["verdict"], "approve")
        entry = rw.decide(_wb_parent(), [_wb_child(**REFUSED)], now=NOW)
        self.assertFalse(entry["rule"].endswith(":approved"), entry["rule"])
        self.assertIsNone(entry["inputs"]["verdict"])
        state = entry["inputs"]["review_state"]
        self.assertNotIn("approved", state)
        self.assertEqual(state["last_failure"], "engine_gate_refused")

    def test_the_doctor_patch_path_sees_the_same_outcome(self):
        # the doctor's own advance reads the child through ``doctor._review_child_outcome`` (a forwarding wrapper)
        from hive.workers import doctor

        self.assertEqual(
            doctor._review_child_outcome(_wb_child(**REFUSED), head_sha=HEAD)["failure"], "engine_gate_refused"
        )


# ---------------------------------------------------------------------------------------------------------------------
# MEDIUM: lane B is never gated; the envelope must be minted for THIS job and repo
# ---------------------------------------------------------------------------------------------------------------------


class LaneBAndBindingTests(GateWiringBase):
    def test_a_lane_b_row_is_never_gated_in_any_mode(self):
        for repo in ("riskyeats", "ncz-os/etlantis-core", "calliope_engine"):
            with self.subTest(repo=repo):
                self.gate("enforce")
                parent = self.parent_in_review()
                self._sql("UPDATE jobs SET repo=? WHERE id=?", (repo, parent))
                child = self.finish(parent, "auto")
                self.assertNotIn(CHECK, self._get(child)["result"] or {})
                self.assertNotIn(CHECK, self._get(parent)["result"] or {})
        self.assertFalse(Path(self.stats).exists(), "nothing was tallied for a lane-B row")

    def test_a_lane_b_project_is_enough_but_a_branch_or_description_is_not(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        self._sql("UPDATE jobs SET project=? WHERE id=?", ("riskyeats-staging", parent))
        child = self.finish(parent, "auto")
        self.assertNotIn(CHECK, self._get(child)["result"] or {})
        # a graeae-hive row that mentions a lane-B repo in its branch or its text is still gated (fail-open otherwise)
        parent2 = self.parent_in_review()
        self._sql(
            "UPDATE jobs SET repo=?, head_branch=?, description=? WHERE id=?",
            ("graeae-hive", "hv/riskyeats-v2-fix", "port the calliope renderer contract test", parent2),
        )
        child2 = self.finish(parent2, "auto")
        self.assertEqual(self.check_of(child2)["class"], "no_envelope")

    def test_look_alike_repos_stay_gated_and_the_env_cannot_switch_a_protected_repo_off(self):
        for repo in ("myriskyeats", "risky-eats", "etl-antis", "graeae-hive"):
            with self.subTest(repo=repo):
                self.gate("enforce")
                parent = self.parent_in_review()
                self._sql("UPDATE jobs SET repo=? WHERE id=?", (repo, parent))
                child = self.finish(parent, "auto")
                self.assertEqual(self.check_of(child)["class"], "no_envelope", repo)
        # HIVE_CP_LIVE_EXCLUDE_REPOS only adds tokens; one that names graeae-hive (or a word of it) is ignored by the gate
        self.gate("enforce", HIVE_CP_LIVE_EXCLUDE_REPOS="graeae-hive,graeae,mnemos,zoder,fleet-ops")
        parent = self.parent_in_review()
        self._sql("UPDATE jobs SET repo=? WHERE id=?", ("graeae-hive", parent))
        child = self.finish(parent, "auto")
        self.assertEqual(self.check_of(child)["class"], "no_envelope")
        # ...while a real extra token still exempts its own repo
        self.gate("enforce", HIVE_CP_LIVE_EXCLUDE_REPOS="newlaneb")
        parent = self.parent_in_review()
        self._sql("UPDATE jobs SET repo=? WHERE id=?", ("ncz-os/newlaneb", parent))
        child = self.finish(parent, "auto")
        self.assertNotIn(CHECK, self._get(child)["result"] or {})

    def test_a_check_a_worker_reports_on_a_lane_b_row_never_reaches_the_parent(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        self._sql("UPDATE jobs SET repo=? WHERE id=?", ("riskyeats", parent))
        child = self.auto_child(parent)
        forged = self.result(child)
        forged[CHECK] = {"mode": "enforce", "enforced": True, "valid": False, "class": "no_envelope"}
        self.complete_child(child, forged)
        self.assertNotIn(CHECK, self._get(parent)["result"] or {})
        self.assertFalse(Path(self.stats).exists())

    def test_an_envelope_minted_for_another_job_is_refused_even_when_its_head_matches(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto", head=DELIVERED)
        self.assertEqual(self.check_of(child)["valid"], True)
        parent2 = self.parent_in_review()
        child2 = self.auto_child(parent2)
        other_job = self.result(child, head=DELIVERED)  # minted for the FIRST child
        self.complete_child(child2, other_job)
        check = self.check_of(child2)
        self.assertEqual((check["valid"], check["class"]), (False, "binding"))
        self.assertIn("job_id", check["reason"])
        self.assert_dropped(parent2, child2)

    def test_an_envelope_minted_for_another_repo_is_refused(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        self._sql(
            "UPDATE jobs SET repo=? WHERE id IN (SELECT id FROM jobs WHERE id=? OR parent_job_id=?)",
            (fx.REPO, parent, parent),
        )
        child = self.auto_child(parent)
        self.complete_child(child, self.result(child, head=DELIVERED, repo="some-other-repo"))
        check = self.check_of(child)
        self.assertEqual((check["valid"], check["class"]), (False, "binding"))
        self.assertIn("repo", check["reason"])
        parent2 = self.parent_in_review()
        self._sql(
            "UPDATE jobs SET repo=? WHERE id IN (SELECT id FROM jobs WHERE id=? OR parent_job_id=?)",
            (fx.REPO, parent2, parent2),
        )
        child2 = self.auto_child(parent2)
        self.complete_child(child2, self.result(child2, head=DELIVERED, repo=fx.REPO))
        self.assertTrue(self.check_of(child2)["valid"])


# ---------------------------------------------------------------------------------------------------------------------
# the LOW pins: dry_run stays untyped, the mode parse is exact
# ---------------------------------------------------------------------------------------------------------------------


class PinsTests(GateWiringBase):
    def _no_verdict_stale_result(self, child):
        # no named reviewer model: child_verdict() is None, and a signed envelope names another head
        return {
            "reviewer": {"verdict": "approve"},
            "head_sha": DELIVERED,
            "review_envelope": fx.mint_review_envelope(head=OTHER, model=MODEL, job_id=child),
        }

    def test_dry_run_with_no_usable_verdict_and_a_stale_envelope_stays_no_usable_verdict(self):
        self.gate("dry_run")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, self._no_verdict_stale_result(child))
        row = self._get(parent)
        check = row["result"][CHECK]
        self.assertEqual((check["class"], check["stale"], check["enforced"]), ("stale_head", True, False))
        self.assertEqual(row["result"]["review_evidence"]["reason"], rd.NO_USABLE_VERDICT)
        self.assertNotIn("stale_head", row["result"]["review_evidence"])

    def test_enforce_with_no_usable_verdict_and_a_stale_envelope_is_typed_stale(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, self._no_verdict_stale_result(child))
        evidence = self._get(parent)["result"]["review_evidence"]
        self.assertEqual(evidence["reason"], rd.STALE_ENGINE_REVIEW)
        self.assertIs(evidence["stale_head"], True)

    def test_the_mode_parse_is_exact(self):
        for value in ("enforced", "enf", "enforce1", "dry-run", "dryrun", "on", "true", "1", ""):
            self.assertEqual(bus_gate.mode({"HIVE_ENGINE_GATE": value}), "off", value)
        for value, want in (("enforce", "enforce"), (" ENFORCE ", "enforce"), ("Dry_Run", "dry_run"), ("off", "off")):
            self.assertEqual(bus_gate.mode({"HIVE_ENGINE_GATE": value}), want, value)
        self.assertEqual(bus_gate.mode({}), "off")


# ---------------------------------------------------------------------------------------------------------------------
# HIGH (re-review): the gate check, the done status and the parent's evidence commit together
# ---------------------------------------------------------------------------------------------------------------------


class AtomicityTests(GateWiringBase):
    def _done_patch(self, child, result):
        self._claim(child)
        return self._request(
            "PATCH",
            f"/v1/jobs/{child}",
            {"status": "done", "claimed_by": self.worker, "result": result},
            actor=self.worker,
        )

    def _fail_child_write(self, child):
        """``patch_job_status`` answers 0 for the write that records the gate check on ``child`` (a lost race)."""
        repo = hive_repo()
        original = repo.patch_job_status

        async def spy(tx, job_id, *, sets, **kw):
            if job_id == child and CHECK in str(sets.get("result") or ""):
                return 0
            return await original(tx, job_id, sets=sets, **kw)

        patcher = mock.patch.object(repo, "patch_job_status", spy)
        patcher.start()
        return patcher

    def test_a_child_write_that_fails_rolls_the_done_status_back_and_nothing_counts(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        patcher = self._fail_child_write(child)
        with self.assertRaises(RuntimeError):
            self._done_patch(child, self.result(child))
        patcher.stop()
        row = self._get(child)
        self.assertNotEqual(row["status"], "done", "the done status must not outlive a failed gate record")
        self.assertNotIn(CHECK, row["result"] or {})
        self.assertEqual(self.counts(parent, child)["models"], [])  # nothing of the unsigned approve was stored
        # the retry goes through and the child is refused, as if the first attempt never happened
        code, _ = self._request(
            "PATCH",
            f"/v1/jobs/{child}",
            {"status": "done", "claimed_by": self.worker, "result": self.result(child)},
            actor=self.worker,
        )
        self.assertEqual(code, 200)
        self.assertEqual(self.check_of(child)["class"], "no_envelope")
        self.assert_dropped(parent, child)

    def test_a_retried_transition_is_tallied_once(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        patcher = self._fail_child_write(child)
        with self.assertRaises(RuntimeError):
            self._done_patch(child, self.result(child))
        patcher.stop()
        self.assertFalse(Path(self.stats).exists(), "a rolled-back screen tallies nothing")
        self.repatch_child_done(child, self.result(child))
        stats = json.loads(Path(self.stats).read_text())
        self.assertEqual((stats["seen"], stats["refused"]), (1, 1))
        lines = Path(self.stats).with_name("gate-decisions.jsonl").read_text().strip().splitlines()
        self.assertEqual(len(lines), 1)

    def test_the_reconcile_runs_before_anything_commits_the_done_status(self):
        # the stats / cache helpers commit the caller's transaction: spy on every commit and on the gate record
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        order: list[str] = []
        original = rd._record_gate_check_on_child

        async def record(*a, **kw):
            order.append("record")
            return await original(*a, **kw)

        repo = hive_repo()
        stats_original = repo.upsert_worker_kind_stats

        async def stats_spy(tx, **fields):
            order.append("stats-commit")
            return await stats_original(tx, **fields)

        with (
            mock.patch.object(rd, "_record_gate_check_on_child", record),
            mock.patch.object(repo, "upsert_worker_kind_stats", stats_spy),
        ):
            self.complete_child(child, self.result(child))
        self.assertIn("record", order)
        self.assertIn("stats-commit", order)
        self.assertLess(order.index("record"), order.index("stats-commit"), order)

    def test_the_admin_report_attach_path_screens_and_tallies_after_its_commit(self):
        # a needs-review review child the parent never read is completed by the orchestrator (report_attach): the same reconcile
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self._claim(child)
        code, data = self._request(
            "PATCH",
            f"/v1/jobs/{child}",
            {"status": "needs-review", "claimed_by": self.worker, "result": self.result(child)},
            actor=self.worker,
        )
        self.assertEqual(code, 200, data)
        self.assertFalse(Path(self.stats).exists())
        code, data = self._request(
            "POST",
            "/v1/admin/jobs/reclassify",
            {
                "job_ids": [child],
                "status": "done",
                "reason": "report_attach",
                "fields": {"closure_evidence": {"reason": "report_attach"}},
            },
            actor=self.submitter,
        )
        self.assertEqual((code, (data or {}).get("ok")), (200, [child]), data)
        self.assertEqual(self.check_of(child)["class"], "no_envelope")
        self.assertEqual(json.loads(Path(self.stats).read_text())["seen"], 1)
        self.assert_dropped(parent, child)

    def test_the_tally_is_deferred_to_after_the_commit(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        deferred: list = []
        self._sql("UPDATE jobs SET status='done', result=? WHERE id=?", (json.dumps(self.result(child)), child))

        async def go():
            async with hive_repo().connection() as tx:
                await rd.reconcile_review_parent(
                    tx, hive_repo(), child, now=time.time(), emit_event=emit_event, after_commit=deferred
                )
                self.assertFalse(Path(self.stats).exists(), "nothing is written while the transaction is open")
                await tx.commit()

        _run(go())
        self.assertEqual(len(deferred), 2)
        for write in deferred:
            write()
        self.assertEqual(json.loads(Path(self.stats).read_text())["seen"], 1)


# ---------------------------------------------------------------------------------------------------------------------
# HIGH / MEDIUM (re-review): a child that was never screened does not count after the enforce cutover
# ---------------------------------------------------------------------------------------------------------------------


class CutoverTests(GateWiringBase):
    def test_a_child_that_ended_unscreened_after_the_cutover_never_counts(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE="1")
        parent = self.parent_in_review()
        child = self.manual_child(parent)
        # the shape of a cancelled report_consumed child: ended, an unsigned approve, never reconciled (no check)
        self._sql("UPDATE jobs SET status='cancelled', ended_at=? WHERE id=?", (time.time(), child))
        self._sql("UPDATE jobs SET result=? WHERE id=?", (json.dumps(self.result(child)), child))
        self.assert_dropped(parent, child)

    def test_without_a_cutover_the_unscreened_child_counts_as_before(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.manual_child(parent)
        self._sql("UPDATE jobs SET status='cancelled', ended_at=? WHERE id=?", (time.time(), child))
        self._sql("UPDATE jobs SET result=? WHERE id=?", (json.dumps(self.result(child)), child))
        self.assertEqual(self.counts(parent, child)["models"], [MODEL])

    def test_a_child_that_ended_before_the_cutover_keeps_counting(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE=str(time.time() - 500))
        parent = self.parent_in_review()
        child = self.manual_child(parent)
        self._sql("UPDATE jobs SET status='done', ended_at=? WHERE id=?", (time.time() - 1000, child))
        self._sql("UPDATE jobs SET result=? WHERE id=?", (json.dumps(self.result(child)), child))
        self.assert_counted(parent, child)

    def test_a_check_that_vanished_from_a_refused_child_does_not_resurrect_it(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE="1")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.assert_dropped(parent, child)
        # any writer that replaces the result without the field
        self._sql("UPDATE jobs SET result=? WHERE id=?", (json.dumps(self.result(child)), child))
        self.assertNotIn(CHECK, self._get(child)["result"])
        self.assert_dropped(parent, child)

    def test_a_tally_only_check_counts_after_the_cutover(self):
        self.gate(
            "enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE="1", HIVE_ENGINE_GATE_ENFORCE_SOURCES="zeroclaw:hydra/direct"
        )
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.assertEqual(self.check_of(child)["exempt"], "unsigned_source_exempt")
        self.assert_counted(parent, child)

    def test_a_lane_b_row_is_never_dropped_for_having_no_check(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE="1")
        parent = self.parent_in_review()
        self._sql("UPDATE jobs SET repo=? WHERE id=?", ("riskyeats", parent))
        child = self.finish(parent, "auto")
        self.assertNotIn(CHECK, self._get(child)["result"] or {})
        self.assert_counted(parent, child)

    def test_a_reader_that_does_not_enforce_reads_nothing_recorded(self):
        # the worker can write the field itself; only an enforcing reader honours it (and the bus overwrites it there)
        forged = {CHECK: {"mode": "enforce", "enforced": True, "valid": True, "model": "glm-5.3"}}
        refused = {CHECK: {"mode": "enforce", "enforced": True, "valid": False}}
        for mode in ("off", "dry_run"):
            with mock.patch.dict(os.environ, {"HIVE_ENGINE_GATE": mode, "HIVE_ENGINE_GATE_ENFORCED_SINCE": "1"}):
                self.assertEqual(review_verdict.gate_signed_model(forged), "", mode)
                self.assertIsNone(review_verdict.gate_refusal(refused), mode)
                crow = {"status": "done", "ended_at": time.time(), "result": {"reviewers": []}}
                self.assertFalse(review_verdict.gate_drops_child(crow), mode)

    def test_under_enforce_the_bus_overwrites_a_check_a_worker_put_there(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        forged = self.result(child)
        forged[CHECK] = {"mode": "enforce", "enforced": True, "valid": True, "model": "glm-5.3"}
        self.complete_child(child, forged)
        check = self.check_of(child)
        self.assertEqual((check["valid"], check["class"]), (False, "no_envelope"))
        self.assertEqual(review_verdict.gate_signed_model(self._get(child)["result"]), "")
        self.assert_dropped(parent, child)

    def test_the_doctor_reads_an_unscreened_child_as_a_failure(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE="1")
        child = _wb_child()
        child.update(status="done", ended_at=time.time())
        self.assertEqual(doctor_core._review_child_outcome(child, head_sha=HEAD)["failure"], "engine_gate_refused")
        child["result"] = {**child["result"], **EXEMPT}  # screened (tally-only): a review like any other
        self.assertEqual(doctor_core._review_child_outcome(child, head_sha=HEAD)["kind"], "approve")

    def test_an_ended_child_with_no_clock_is_unscreened_never_pre_cutover(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE="1")
        crow = {"status": "done", "result": {"reviewers": []}}
        self.assertTrue(review_verdict.gate_drops_child(crow))
        crow["ended_at"] = 0.5  # a real clock before the cutover
        crow["started_at"] = 0.4
        self.assertFalse(review_verdict.gate_drops_child({**crow, "ended_at": 0.5}))
        # a child that has not ended is not a screened done child either (HIGH B): it is dropped like any other status
        self.assertTrue(review_verdict.gate_drops_child({"status": "running", "result": {}}))

    def test_the_cutover_parse_fails_closed(self):
        parse = review_verdict.gate_enforced_since
        future_iso = datetime.fromtimestamp(time.time() + 7200, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        for bad in (
            "inf",
            "Infinity",
            "-inf",
            "nan",
            "-1",
            "0",
            "1763000000000",  # a millisecond epoch
            str(time.time() + 7200),
            future_iso,
            "garbage",
            "2026-13-45",
        ):
            self.assertEqual(parse({"HIVE_ENGINE_GATE_ENFORCED_SINCE": bad}), 0.0, bad)
        near = time.time() + 120  # inside the five minute skew
        self.assertEqual(parse({"HIVE_ENGINE_GATE_ENFORCED_SINCE": str(near)}), near)

    def test_the_cutover_parse(self):
        parse = review_verdict.gate_enforced_since
        self.assertIsNone(parse({}))
        self.assertIsNone(parse({"HIVE_ENGINE_GATE_ENFORCED_SINCE": "  "}))
        self.assertEqual(parse({"HIVE_ENGINE_GATE_ENFORCED_SINCE": "1794000000"}), 1794000000.0)
        self.assertEqual(parse({"HIVE_ENGINE_GATE_ENFORCED_SINCE": "2026-01-15T01:00:00Z"}), 1768438800.0)
        self.assertEqual(
            parse({"HIVE_ENGINE_GATE_ENFORCED_SINCE": "2026-01-15T01:00:00"}), 1768438800.0
        )  # no zone: UTC
        self.assertEqual(parse({"HIVE_ENGINE_GATE_ENFORCED_SINCE": "tomorrow-ish"}), 0.0)  # a typo drops, never keeps

    def test_the_recorded_switch_reverts_only_on_its_documented_words(self):
        for value in ("ignore", "ignored", "off", "OFF", "no", "false", "0", " ignore "):
            env = {"HIVE_ENGINE_GATE": "enforce", "HIVE_ENGINE_GATE_RECORDED": value}
            self.assertFalse(review_verdict.gate_recorded_honored(env), value)
        for value in ("", "honor", "on", "yes", "ignorex", "nope"):
            env = {"HIVE_ENGINE_GATE": "enforce", "HIVE_ENGINE_GATE_RECORDED": value}
            self.assertTrue(review_verdict.gate_recorded_honored(env), value)
        self.assertFalse(review_verdict.gate_recorded_honored({"HIVE_ENGINE_GATE": "dry_run"}))


# ---------------------------------------------------------------------------------------------------------------------
# round 4: a worker-written check never screens a child; only a done child with a bus-written check counts
# ---------------------------------------------------------------------------------------------------------------------

SINCE = "1"
FORGED_CHECKS = {
    "b3-valid-not-enforced": {"enforced": False, "valid": True},
    "b4-empty": {},
    "b5-valid-model": {"enforced": True, "valid": True, "model": "glm-5.3"},
    "full-shape-but-no-class": {"mode": "enforce", "enforced": True, "valid": True, "model": "glm-5.3"},
    "bus-shape-minus-mode": {"enforced": False, "valid": True, "class": "ok"},
    "bus-shaped-forgery": {"mode": "enforce", "enforced": True, "valid": True, "class": "ok", "model": "glm-5.3"},
}


class WorkerCheckTests(GateWiringBase):
    def _child_row(self, parent, status, check=None, *, claim_model="qwen38", ended=True):
        """A review child of ``parent`` stored raw in ``status``: an approve at the delivered head, plus ``check``."""
        child = self.manual_child(parent)
        result = self.result(child, claim_model=claim_model)
        if check is not None:
            result[CHECK] = check
        self._sql(
            "UPDATE jobs SET status=?, result=?, ended_at=?, started_at=? WHERE id=?",
            (status, json.dumps(result), time.time() if ended else None, time.time(), child),
        )
        return child

    def test_a_worker_written_check_on_a_child_that_never_reached_done_screens_nothing(self):
        for name, check in FORGED_CHECKS.items():
            for status in ("needs-review", "cancelled", "running", "failed_completion", "failed"):
                with self.subTest(check=name, status=status):
                    self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE)
                    parent = self.parent_in_review()
                    child = self._child_row(parent, status, check)
                    self.assertEqual(self.counts(parent, child)["models"], [], (name, status))
                    self.assert_dropped(parent, child)

    def test_a_done_child_counts_only_with_a_check_in_the_shape_the_bus_writes(self):
        # (a forgery in the bus's exact shape cannot arrive through a PATCH: the bus strips it, see the strip test below)
        for name, check in FORGED_CHECKS.items():
            if name == "bus-shaped-forgery":
                continue
            with self.subTest(check=name):
                self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE)
                parent = self.parent_in_review()
                child = self._child_row(parent, "done", check)
                self.assert_dropped(parent, child)
        # the check the bus writes counts (a real screened review: exempt source, tally only)
        self.gate(
            "enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE, HIVE_ENGINE_GATE_ENFORCE_SOURCES="zeroclaw:hydra/direct"
        )
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.assert_counted(parent, child)

    def test_a_forged_model_never_fills_a_seat_or_dodges_the_author_family(self):
        # B5: a needs-review child claims qwen38 and carries a forged valid check naming glm-5.3
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE)
        parent = self.parent_in_review(extra={"author_model": "qwen38"})
        child = self._child_row(parent, "needs-review", FORGED_CHECKS["bus-shaped-forgery"])
        self.assertEqual(
            review_verdict.gate_signed_model(self._get(child)["result"]), "glm-5.3"
        )  # the field alone says so...
        self.assertEqual(self.counts(parent, child)["models"], [])  # ...and still nothing counts

    def test_a_forged_model_on_a_lane_b_row_names_nothing(self):
        # nothing screens a lane-B row, so a bus-shaped check on its child is a worker's: the claimed model stands
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE)
        parent = self.parent_in_review()
        self._sql("UPDATE jobs SET repo=? WHERE id=?", ("ncz-os/riskyeats", parent))
        child = self._child_row(parent, "done", FORGED_CHECKS["bus-shaped-forgery"])
        self.assertEqual(self.counts(parent, child)["model"], "qwen38")

    def test_the_bus_strips_the_check_from_every_worker_patch(self):
        for mode in ("off", "dry_run", "enforce"):
            for status in ("needs-review", "done"):
                with self.subTest(mode=mode, status=status):
                    self.gate(mode)
                    parent = self.parent_in_review()
                    child = self.auto_child(parent)
                    self._claim(child)
                    body = {
                        **self.result(child),
                        CHECK: {"mode": "enforce", "enforced": True, "valid": True, "class": "ok"},
                    }
                    code, data = self._request(
                        "PATCH",
                        f"/v1/jobs/{child}",
                        {"status": status, "claimed_by": self.worker, "result": body},
                        actor=self.worker,
                    )
                    self.assertEqual(code, 200, data)
                    stored = self._get(child)["result"] or {}
                    forged = stored.get(CHECK)
                    # under enforce a done child carries the BUS's check (a refusal), never the worker's valid one
                    if mode == "enforce" and status == "done":
                        self.assertEqual((forged or {}).get("valid"), False)
                    else:
                        self.assertNotIn(CHECK, stored)

    def test_the_status_is_normalised_before_it_is_judged(self):
        # C3: the store only holds the canonical spellings, but a reader must not trust that
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE)
        base = {
            "ended_at": time.time(),
            "result": {"reviewers": [{"model": MODEL, "verdict": "approve"}], "head_sha": HEAD},
        }
        bus = {"mode": "enforce", "enforced": False, "valid": False, "class": "no_envelope"}
        for status in ("CANCELLED", " Running", "FAILED_COMPLETION", "Needs-Review", "weird"):
            self.assertTrue(review_verdict.gate_drops_child({**base, "status": status}), status)
        for status in ("done", "DONE", " Done "):
            row = {**base, "status": status, "result": {**base["result"], CHECK: bus}}
            self.assertFalse(review_verdict.gate_drops_child(row), status)

    def test_a_running_child_with_an_approve_never_counts(self):
        # B7
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE)
        parent = self.parent_in_review()
        child = self._child_row(parent, "running", None, ended=False)
        self.assertEqual(self.counts(parent, child)["models"], [])

    def test_stage_1_classes_leave_unscreened_children_counting_but_refusals_still_bind(self):
        env = {"HIVE_ENGINE_GATE_ENFORCE_CLASSES": "stale_head", "HIVE_ENGINE_GATE_ENFORCED_SINCE": SINCE}
        self.gate("enforce", **env)
        parent = self.parent_in_review()
        child = self._child_row(parent, "cancelled", None)
        self.assertEqual(
            self.counts(parent, child)["models"], ["qwen38"]
        )  # a consumed report still counts at stage 1 (documented)
        parent2 = self.parent_in_review()
        stale = self.finish(parent2, "auto", head=OTHER)
        self.assertEqual(self.check_of(stale)["class"], "stale_head")
        self.assert_dropped(parent2, stale)

    def test_the_fail_closed_read_applies_when_the_enforced_classes_reach_the_unsigned_ones(self):
        for classes in ("", "*", "no_envelope", "stale_head,no_envelope", "stale_head,not_a_class"):
            with self.subTest(classes=classes):
                self.gate("enforce", HIVE_ENGINE_GATE_ENFORCE_CLASSES=classes, HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE)
                parent = self.parent_in_review()
                child = self._child_row(parent, "cancelled", None)
                self.assert_dropped(parent, child)
        for classes in ("stale_head", "stale_head,verdict_disagreement", "family"):
            with self.subTest(classes=classes):
                self.gate("enforce", HIVE_ENGINE_GATE_ENFORCE_CLASSES=classes, HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE)
                self.assertFalse(review_verdict.gate_failclosed_applies())

    def test_enforce_with_no_cutover_is_flagged_on_the_check_not_silent(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.assertIs(self.check_of(child).get("cutover_unset"), True)
        line = json.loads(Path(self.stats).with_name("gate-decisions.jsonl").read_text().splitlines()[-1])
        self.assertIs(line.get("cutover_unset"), True)

    def test_no_cutover_flag_once_it_is_set(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE=SINCE)
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.assertNotIn("cutover_unset", self.check_of(child))

    def test_no_cutover_flag_for_a_stale_head_only_stage_1(self):
        # the fail-closed read does not apply there, so an unset cutover is not a gap to flag
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCE_CLASSES="stale_head")
        parent = self.parent_in_review()
        child = self.finish(parent, "auto")
        self.assertNotIn("cutover_unset", self.check_of(child))

    def test_a_reader_warns_once_when_it_enforces_with_no_cutover(self):
        import logging

        self.gate("enforce")
        review_verdict._cutover_warned = False
        records: list = []

        class Catch(logging.Handler):
            def emit(self, record):
                records.append(record.getMessage())

        handler = Catch()
        logger = logging.getLogger("hive.review_verdict")
        logger.addHandler(handler)
        self.addCleanup(logger.removeHandler, handler)
        crow = {"status": "done", "ended_at": time.time(), "result": {"reviewers": []}}
        self.assertFalse(review_verdict.gate_drops_child(crow))  # no cutover: the fail-closed read is off
        self.assertFalse(review_verdict.gate_drops_child(crow))
        self.assertEqual(len([m for m in records if "ENFORCED_SINCE" in m]), 1)

    def test_the_ended_clock_is_ended_at_then_last_update_at_then_started_at(self):
        self.gate("enforce", HIVE_ENGINE_GATE_ENFORCED_SINCE="100")
        base = {"status": "done", "result": {"reviewers": []}}
        # ended_at (50) wins over a later last_update_at and started_at: it predates the cutover, so it counts
        self.assertFalse(
            review_verdict.gate_drops_child({**base, "ended_at": 50, "last_update_at": 200, "started_at": 300})
        )
        # no ended_at: last_update_at (50) wins over started_at (300)
        self.assertFalse(review_verdict.gate_drops_child({**base, "last_update_at": 50, "started_at": 300}))
        # only started_at: 300 is after the cutover
        self.assertTrue(review_verdict.gate_drops_child({**base, "started_at": 300}))
        # the reverse order would read ended_at 500 as the clock: after the cutover
        self.assertTrue(
            review_verdict.gate_drops_child({**base, "ended_at": 500, "last_update_at": 50, "started_at": 50})
        )


# ---------------------------------------------------------------------------------------------------------------------
# the gate's lane-B predicate (repo / project path segments only)
# ---------------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "repo,hit",
    [
        ("riskyeats", True),
        ("RiskyEats", True),
        ("riskyeats-staging", True),
        ("ncz-os/riskyeats", True),
        ("ncz-os/RiskyEats.git", True),
        ("etlantis_core", True),
        ("calliope.git", True),
        ("myriskyeats", False),
        ("risky-eats", False),
        ("etl-antis", False),
        ("graeae-hive", False),
        ("ncz-os/graeae-hive", False),
        ("", False),
    ],
)
def test_the_gate_lane_b_predicate_matches_repo_segments(repo, hit):
    from hive.core import lane_b

    assert lane_b.gate_hit({"repo": repo}, {}) is hit
    assert lane_b.gate_hit({"project": repo}, {}) is hit


def test_the_gate_lane_b_predicate_never_reads_the_branch_or_the_description():
    from hive.core import lane_b

    row = {
        "repo": "graeae-hive",
        "head_branch": "riskyeats-x",
        "description": "calliope-port the renderer contract test",
        "title": "riskyeats",
    }
    assert lane_b.gate_hit(row, {}) is False
    assert lane_b.hit(row, {}) is True  # the wide predicate (refusals) still reads them
    assert lane_b.gate_hit(None, {}) is False


def test_the_env_cannot_switch_a_protected_repo_off_but_can_add_a_lane_b_repo():
    from hive.core import lane_b

    env = {"HIVE_CP_LIVE_EXCLUDE_REPOS": "graeae-hive, graeae,mnemos,zoder,fleet-ops, newlaneb"}
    for repo in ("graeae-hive", "mnemos", "zoder", "fleet-ops", "ncz-os/graeae-hive-extra"):
        assert lane_b.gate_hit({"repo": repo}, env) is False, repo
    assert lane_b.gate_hit({"repo": "newlaneb"}, env) is True
    assert "graeae" not in lane_b.gate_tokens(env) and "newlaneb" in lane_b.gate_tokens(env)


# ---------------------------------------------------------------------------------------------------------------------
# MEDIUM: refused children and the review caps (the decision is in docs/control-plane/ENGINE-GATE-ENFORCE-ROLLOUT.md)
# ---------------------------------------------------------------------------------------------------------------------


def _kid(head, *, refused=False, status="done", kind="review:build:zeroclaw", i=0):
    result = {CHECK: {"mode": "enforce", "enforced": True, "valid": False, "class": "no_envelope"}} if refused else {}
    return {
        "id": f"k{i}",
        "kind": kind,
        "status": status,
        "description": f"READ-ONLY review at HEAD {head} against base main",
        "result": result,
    }


@pytest.fixture
def enforcing(monkeypatch):
    monkeypatch.setenv("HIVE_ENGINE_GATE", "enforce")


@pytest.mark.usefixtures("enforcing")
class TestCapArithmetic:
    def test_refused_children_do_not_count_toward_the_head_or_row_caps(self):
        kids = [_kid(HEAD_A, refused=True, i=i) for i in range(3)] + [_kid(HEAD_A, i=10 + i) for i in range(11)]
        # 14 reviews of the head, 3 of them refused: 11 counted < 12, 3 refused < 4
        assert rd.review_cap_reached(kids, HEAD_A) == ""
        assert rd.review_cap_reached(kids + [_kid(HEAD_A, i=99)], HEAD_A) == "head"

    def test_the_old_bound_would_have_stopped_this_row(self):
        kids = [_kid(HEAD_A, refused=True, i=i) for i in range(3)] + [_kid(HEAD_A, i=10 + i) for i in range(10)]
        assert len(rd.reviews_for_head(kids, HEAD_A)) >= rd.MAX_REVIEWS_PER_HEAD  # counted as before: capped
        assert rd.review_cap_reached(kids, HEAD_A) == ""  # now: only the 10 real ones count

    def test_refused_children_have_their_own_per_head_cap(self):
        kids = [_kid(HEAD_A, refused=True, i=i) for i in range(rd.MAX_REFUSED_PER_HEAD)]
        assert rd.review_cap_reached(kids, HEAD_A) == "refused_head"
        assert rd.review_cap_reached(kids, HEAD_B) == ""  # another head starts clean
        assert rd.review_cap_reached(kids[:-1], HEAD_A) == ""

    def test_refused_children_have_a_row_backstop(self):
        kids = [_kid(chr(97 + i % 20) * 40, refused=True, i=i) for i in range(rd.MAX_REFUSED_PER_ROW)]
        assert rd.review_cap_reached(kids, HEAD_A) == "refused_row"

    def test_with_nothing_refused_it_is_the_old_pair_of_checks(self):
        assert rd.review_cap_reached([_kid(HEAD_A, i=i) for i in range(rd.MAX_REVIEWS_PER_HEAD)], HEAD_A) == "head"
        assert rd.review_cap_reached([_kid(HEAD_B, i=i) for i in range(rd.MAX_REVIEWS_PER_ROW)], HEAD_A) == "row"
        assert rd.review_cap_reached([_kid(HEAD_A, i=0)], HEAD_A) == ""

    def test_a_not_enforced_or_valid_check_is_not_a_refusal(self):
        for check in (
            {"mode": "enforce", "enforced": False, "valid": False},
            {"mode": "enforce", "enforced": True, "valid": True},
            {"mode": "dry_run", "enforced": False, "valid": False},
            {"enforced": "yes", "valid": False},
        ):
            kid = _kid(HEAD_A)
            kid["result"] = {CHECK: check}
            assert rd.gate_refused_check(kid) is None, check

    def test_the_summary_names_classes_sources_and_whether_to_prefer_signing(self):
        kid = _kid(HEAD_A, refused=True)
        kid["result"][CHECK].update(source="claude-code:studio/seat")
        summary = rd.gate_refusal_summary([kid, _kid(HEAD_A, i=2)], HEAD_A)
        assert summary["count"] == 1 and summary["classes"] == ["no_envelope"]
        assert summary["sources"] == ["claude-code:studio/seat"] and summary["prefer_signing"] is True
        assert summary["hosts"] == ["studio"]
        stale = _kid(HEAD_A, refused=True)
        stale["result"][CHECK]["class"] = "stale_head"
        assert rd.gate_refusal_summary([stale], HEAD_A)["prefer_signing"] is False


class RefusedCapWiringTests(GateWiringBase):
    def _refuse_n(self, parent, n):
        """Finish ``n`` unsigned (so refused) children of ``parent``; the first is the dispatch's own."""
        kids = []
        for i in range(n):
            child = self.finish(parent, "auto" if i == 0 else "manual")
            kids.append(child)
        return kids

    def test_a_re_ask_after_a_refusal_says_so_and_drops_the_seat_label(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        self._refuse_n(parent, 1)
        new = self.dispatch(parent, required_capabilities=["hard:review-seat:agy", "code"])
        self.assertTrue(new)
        row = self._sql("SELECT description, required_capabilities FROM jobs WHERE id=?", (new,))[0]
        self.assertIn("refused by the engine gate", row[0])
        self.assertIn("no_envelope", row[0])
        self.assertIn("refused on: e2e", row[0])
        self.assertEqual(json.loads(row[1]), ["code"])
        evidence = self._get(parent)["result"]["review_gate_refusals"]
        self.assertEqual(
            (evidence["count"], evidence["classes"], evidence["prefer_signing"]), (1, ["no_envelope"], True)
        )

    def test_without_a_refusal_the_re_ask_is_the_old_one(self):
        self.gate("off")
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(
            child, {"reviewer": {"verdict": "approve"}, "head_sha": DELIVERED}
        )  # no named model: no verdict
        new = self.dispatch(parent, required_capabilities=["hard:review-seat:agy"])
        self.assertTrue(new)
        row = self._sql("SELECT description, required_capabilities FROM jobs WHERE id=?", (new,))[0]
        self.assertNotIn("engine gate", row[0])
        self.assertEqual(json.loads(row[1]), ["hard:review-seat:agy"])
        self.assertNotIn("review_gate_refusals", self._get(parent)["result"])
        self.assertTrue(child)

    def test_at_the_refused_cap_the_dispatch_stops_and_records_typed_evidence(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        self._refuse_n(parent, rd.MAX_REFUSED_PER_HEAD)
        self.assertIsNone(self.dispatch(parent))
        result = self._get(parent)["result"]
        evidence = result["review_gate_refused"]
        self.assertEqual(
            (evidence["cap"], evidence["count"], evidence["head"]), ("refused_head", rd.MAX_REFUSED_PER_HEAD, DELIVERED)
        )
        self.assertEqual(evidence["classes"], ["no_envelope"])
        self.assertEqual(result["doctor_reason"], rd.GATE_REFUSED_CAP_REASON)
        # idempotent: a second dispatch writes nothing new and creates no child
        before = self._sql("SELECT COUNT(*) FROM jobs WHERE parent_job_id=?", (parent,))[0][0]
        self.assertIsNone(self.dispatch(parent))
        self.assertEqual(self._sql("SELECT COUNT(*) FROM jobs WHERE parent_job_id=?", (parent,))[0][0], before)

    def test_one_below_the_refused_cap_still_asks(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        self._refuse_n(parent, rd.MAX_REFUSED_PER_HEAD - 1)
        self.assertTrue(self.dispatch(parent))
        self.assertNotIn("review_gate_refused", self._get(parent)["result"])

    def test_refused_children_do_not_drain_the_per_head_cap(self):
        self.gate("enforce")
        parent = self.parent_in_review()
        self._refuse_n(parent, 3)
        # with a per-head cap of 3 the three refused reviews used to end the asking; now none of them counts
        with mock.patch.object(rd, "MAX_REVIEWS_PER_HEAD", 3):
            self.assertTrue(self.dispatch(parent))


class AdminRefusedCapTests(unittest.IsolatedAsyncioTestCase):
    """The admin ``/review`` path counts like the dispatch: refused children do not drain the row, and have own caps."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "cap.db"))
        await self.repo.init(agent_bus.SCHEMA)
        env = mock.patch.dict(os.environ, {"HIVE_ENGINE_GATE": "enforce"})
        env.start()
        self.addCleanup(env.stop)
        await self._insert(
            "job-1", "needs-review", kind="build:zeroclaw", result={"head_sha": HEAD_A, "commits": [{"sha": HEAD_A}]}
        )
        self.n = 0

    async def _insert(self, jid, status, *, parent=None, kind, result=None, age_s=0.0, description=None):
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, status, started_at, claimed_model, repo,"
                " result, dedup_hash, description) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    jid,
                    "urn:s",
                    parent,
                    kind,
                    status,
                    time.time() - age_s,
                    "qwen38",
                    "graeae-hive",
                    json.dumps(result) if result is not None else None,
                    f"k-{jid}",
                    description,
                ),
            )
            await tx.commit()

    async def _children(self, n, *, refused):
        for _ in range(n):
            self.n += 1
            await self._insert(
                f"c-{self.n}",
                "done",
                parent="job-1",
                kind="review:build:zeroclaw",
                age_s=9000 + self.n,
                result={CHECK: {"mode": "enforce", "enforced": True, "valid": False, "class": "no_envelope"}}
                if refused
                else {},
                description=f"READ-ONLY review. Review branch x at HEAD {HEAD_A} against base main.",
            )

    async def _submit(self):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_submit_review(
                agent_bus.ReviewRequest(job_id="job-1", reviewer_route=MODEL, reason="head_match"),
                actor="urn:agent:opencode:operator:1",
            )

    async def test_below_the_refused_cap_the_row_is_still_asked(self):
        await self._children(rd.MAX_REFUSED_PER_HEAD - 1, refused=True)
        self.assertTrue((await self._submit())["ok"])

    async def test_at_the_refused_cap_the_answer_is_review_exists(self):
        await self._children(rd.MAX_REFUSED_PER_HEAD, refused=True)
        with self.assertRaises(HTTPException) as ctx:
            await self._submit()
        self.assertEqual((ctx.exception.status_code, ctx.exception.detail), (409, "review_exists"))

    async def test_refused_children_do_not_count_toward_the_per_head_cap(self):
        await self._children(3, refused=True)
        await self._children(5, refused=False)
        with (
            mock.patch.object(rd, "MAX_REVIEWS_PER_HEAD", 6),
            mock.patch.object(admin_router, "MAX_REVIEWS_PER_HEAD", 6),
        ):
            self.assertTrue((await self._submit())["ok"])  # 8 reviews of the head, 5 of them counted

    async def test_unrefused_children_still_hit_the_per_head_cap(self):
        await self._children(5, refused=False)
        with (
            mock.patch.object(rd, "MAX_REVIEWS_PER_HEAD", 5),
            mock.patch.object(admin_router, "MAX_REVIEWS_PER_HEAD", 5),
            self.assertRaises(HTTPException) as ctx,
        ):
            await self._submit()
        self.assertEqual(ctx.exception.detail, "review_exists")


# ---------------------------------------------------------------------------------------------------------------------
# LOW: the tally is race-free
# ---------------------------------------------------------------------------------------------------------------------


def test_concurrent_tallies_lose_no_counts(tmp_path):
    stats = tmp_path / "gate.json"
    answer = {"signed": True, "valid": True, "class": "ok", "source": "zeroclaw:hydra/direct"}

    def work():
        for _ in range(30):
            bus_gate.record(dict(answer), stats_path=stats)

    threads = [threading.Thread(target=work) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    data = json.loads(stats.read_text())
    assert data["seen"] == 240 and data["valid"] == 240 and data["by_class"]["ok"] == 240
    assert data["by_source"]["zeroclaw:hydra/direct"]["ok"] == 240


def test_the_gate_check_carries_family_checked(tmp_path):
    child = fx.child_result(fx.mint_review_envelope(head=fx.HEAD, model=fx.FAMILY_MODELS["deepseek"]))
    kw = {"keys": fx.KEYS, "delivered_head": fx.HEAD}
    unknown_author = bus_gate.check(child, **kw)
    assert unknown_author["valid"] and unknown_author["family_checked"] is False and unknown_author["family_ok"] is None
    known = bus_gate.check(child, author_family="meta", family_of=fx.bus_family_of, **kw)
    assert known["valid"] and known["family_checked"] is True and known["family_ok"] is True


@pytest.mark.parametrize("token", ["ncz-os", "gitlab.com", "https:", "ssh:", "git", "gitlab"])
@pytest.mark.parametrize(
    "repo",
    [
        "ncz-os/graeae-hive",
        "gitlab.com/ncz-os/graeae-hive",
        "https://gitlab.com/ncz-os/graeae-hive.git",
        "git@gitlab.com:ncz-os/graeae-hive.git",
        "ssh://jasonperlow@192.168.207.101/mnt/datapool/git/graeae-hive.git",
    ],
)
def test_an_org_or_host_token_in_the_env_never_exempts_a_graeae_hive_path(token, repo):
    from hive.core import lane_b

    env = {"HIVE_CP_LIVE_EXCLUDE_REPOS": token}
    assert lane_b.gate_hit({"repo": repo}, env) is False
    assert lane_b.gate_hit({"project": repo}, env) is False


@pytest.mark.parametrize(
    "repo",
    [
        "https://gitlab.com/ncz-os/riskyeats.git",
        "git@gitlab.com:ncz-os/riskyeats.git",
        "git@gitlab.com:riskyeats.git",
        "ssh://host/srv/git/Etlantis-core.git",
        "ncz-os/calliope",
    ],
)
def test_url_forms_of_a_lane_b_repo_still_match_on_the_last_segment(repo):
    from hive.core import lane_b

    assert lane_b.gate_hit({"repo": repo}, {}) is True
