"""The delivery gate at the bus door: submit, PATCH done, review done (off / warn / enforce)."""

from __future__ import annotations

import os
import tempfile
import unittest
import uuid
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")
os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")
os.environ.setdefault("HIVE_BUS_ADMIN_TOKEN", "test-admin-token")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive import delivery_record as dr  # noqa: E402
from hive.bus import deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.bus.domain import delivery_gate as gate  # noqa: E402

HEAD = "a" * 40
BASE = "b" * 40
HEAD_BRANCH = "hv/topic-20261125"
SNAPSHOT = "hv/topic-start-20261125"


def family(model: str) -> str:
    return {"qwen38": "alibaba", "deepseek-flash": "deepseek"}.get(model, f"model:{model}")


def legacy_result(**over) -> dict:
    """What a worker that predates the contract already sends for a delivery."""
    out = {
        "head_sha": HEAD,
        "base_sha": BASE,
        "commits": [HEAD],
        "files_changed": ["hive/x.py"],
        "worktree_clean": True,
        "pushed": True,
        "remote_verified": True,
        "remote_sha": HEAD,
        "attribution": {"status": "clean"},
        "models": {"author": "qwen38"},
    }
    out.update(over)
    return out


def typed_record(**over) -> dict:
    record = dr.build(
        repo="graeae-hive",
        base_branch=SNAPSHOT,
        head_branch=HEAD_BRANCH,
        evidence=legacy_result(),
        author_model="qwen38",
        family_of=family,
        attribution={"status": "clean"},
        tests={"status": "passed", "commands": ["pytest -q"], "summary": "ok"},
    )
    record.update(over)
    return record


JOB = {"repo": "graeae-hive", "head_branch": HEAD_BRANCH, "base_branch": SNAPSHOT, "claimed_model": "qwen38"}


class ModeTests(unittest.TestCase):
    def test_default_is_warn_and_the_words_are_fixed(self):
        self.assertEqual(gate.mode({}), gate.WARN)
        self.assertEqual(gate.mode({gate.MODE_ENV: "enforce"}), gate.ENFORCE)
        self.assertEqual(gate.mode({gate.MODE_ENV: "OFF"}), gate.OFF)
        self.assertEqual(gate.mode({gate.MODE_ENV: "nonsense"}), gate.WARN)


class SettleDeliveryTests(unittest.TestCase):
    ENFORCE = {gate.MODE_ENV: "enforce"}

    def settle(self, result, status="done", env=None, job=None):
        return gate.settle_delivery(
            status=status, job=job or JOB, result=result, env=self.ENFORCE if env is None else env, family_of=family
        )

    def test_a_valid_typed_record_is_done(self):
        out = self.settle({**legacy_result(), "delivery_record": typed_record()})
        self.assertEqual((out.status, out.code, out.refused), ("done", None, False))
        self.assertEqual(out.result[gate.CHECK_KEY], {"code": None, "errors": [], "mode": "enforce"})

    def test_an_older_workers_result_is_normalized_into_the_typed_record(self):
        out = self.settle(legacy_result())
        self.assertEqual((out.status, out.code), ("done", None))
        record = out.result["delivery_record"]
        self.assertEqual(record["source"], dr.SOURCE_LEGACY)
        self.assertEqual((record["delivered_head"], record["base_branch"]), (HEAD, SNAPSHOT))
        self.assertEqual(dr.validate(record), [])

    def test_done_without_a_derivable_record_is_refused_with_one_code(self):
        out = self.settle(legacy_result(base_sha=None))
        self.assertEqual((out.status, out.code, out.refused), ("needs-review", dr.RECORD_INVALID, True))
        self.assertEqual(out.result["failure_reason"], dr.RECORD_INVALID)
        self.assertIn("base_sha", out.result[gate.CHECK_KEY]["errors"])
        empty = self.settle({"exit_code": 0})
        self.assertEqual((empty.status, empty.code), ("needs-review", dr.RECORD_MISSING))

    def test_a_record_for_another_branch_or_head_is_invalid(self):
        out = self.settle({**legacy_result(), "delivery_record": typed_record(head_branch="hv/other-20261125")})
        self.assertEqual(out.code, dr.RECORD_INVALID)
        self.assertIn("head_branch_mismatch", out.result[gate.CHECK_KEY]["errors"])
        out = self.settle({**legacy_result(head_sha="c" * 40), "delivery_record": typed_record()})
        self.assertIn("delivered_head_mismatch", out.result[gate.CHECK_KEY]["errors"])

    def test_usage_is_carried_and_zero_cost_stays_unknown(self):
        out = gate.settle_delivery(
            status="done",
            job=JOB,
            result={**legacy_result(), "cost_usd": 0.0, "cost_unknown": True},
            env=self.ENFORCE,
            family_of=family,
            usage={"tokens_in": 1500, "tokens_out": 200},
        )
        record = out.result["delivery_record"]
        self.assertEqual((record["tokens_in"], record["tokens_out"]), (1500, 200))
        self.assertIsNone(record["cost_usd"])
        self.assertIsNone(record["cost_estimated"])
        self.assertEqual(record["claimed_model"], "qwen38")
        priced = self.settle({**legacy_result(), "cost_usd": 0.04})
        self.assertEqual(
            (priced.result["delivery_record"]["cost_usd"], priced.result["delivery_record"]["cost_estimated"]),
            (0.04, False),
        )

    def test_needs_review_is_annotated_never_moved(self):
        out = self.settle(legacy_result(base_sha=None), status="needs-review")
        self.assertEqual((out.status, out.code, out.refused), ("needs-review", dr.RECORD_INVALID, False))
        self.assertNotIn("failure_reason", out.result)

    def test_a_needs_review_write_without_delivery_evidence_is_left_alone(self):
        note = {"merge_pass": {"decision": "waiting"}}
        out = self.settle(note, status="needs-review")
        self.assertIs(out.result, note)
        self.assertIsNone(out.code)

    def test_warn_reports_the_outcome_and_changes_nothing(self):
        bad = legacy_result(base_sha=None)
        before = dict(bad)
        out = self.settle(bad, env={})
        self.assertEqual((out.status, out.code, out.refused), ("done", dr.RECORD_INVALID, False))
        self.assertIn("base_sha", out.errors)
        self.assertIs(out.result, bad)
        self.assertEqual(bad, before)
        # A result enforce would normalize is not normalized in warn either.
        good = legacy_result()
        out = self.settle(good, env={})
        self.assertIs(out.result, good)
        self.assertNotIn("delivery_record", good)
        self.assertNotIn(gate.CHECK_KEY, good)
        self.assertIsNone(out.code)

    def test_off_touches_nothing(self):
        result = legacy_result(base_sha=None)
        out = self.settle(result, env={gate.MODE_ENV: "off"})
        self.assertIs(out.result, result)
        self.assertEqual(out.status, "done")

    def test_other_statuses_are_not_judged(self):
        result = {"error": "boom"}
        self.assertIs(self.settle(result, status="failed").result, result)


class AuthorIdentityTests(unittest.TestCase):
    """The record's declared author is checked against the bus row and the bus's family table."""

    ENFORCE = {gate.MODE_ENV: "enforce"}

    def settle(self, result, row_model="qwen38", env=None, table=family):
        job = {**JOB, "claimed_model": row_model}
        return gate.settle_delivery(
            status="done", job=job, result=result, env=self.ENFORCE if env is None else env, family_of=table
        )

    def typed(self, **over):
        return {**legacy_result(), "delivery_record": typed_record(**over)}

    def test_a_matching_author_passes(self):
        out = self.settle(self.typed())
        self.assertEqual((out.status, out.code), ("done", None))

    def test_a_declared_family_that_is_not_the_tables_is_refused(self):
        out = self.settle(self.typed(author_family="deepseek"))  # qwen38 is alibaba in the table
        self.assertEqual((out.status, out.code, out.refused), ("needs-review", dr.RECORD_INVALID, True))
        self.assertIn("author_family_mismatch", out.errors)

    def test_a_declared_model_of_another_family_than_the_rows_is_refused(self):
        # The row says a deepseek model ran the job; the record says qwen38 wrote it.
        out = self.settle(self.typed(), row_model="deepseek-flash")
        self.assertEqual((out.status, out.code), ("needs-review", dr.RECORD_INVALID))
        self.assertEqual(out.errors, ["claimed_model_mismatch"])
        # ...and declaring the other family outright, to dodge the reviewer-family ban, is caught twice over.
        out = self.settle(self.typed(claimed_model="deepseek-flash", author_family="alibaba"))
        self.assertEqual(set(out.errors), {"author_family_mismatch", "claimed_model_mismatch"})

    def test_same_family_different_model_is_the_same_author_family(self):
        table = {"qwen38": "alibaba", "qwen4-max-preview": "alibaba"}.get
        out = self.settle(self.typed(), row_model="qwen4-max-preview", table=lambda m: table(m, f"model:{m}"))
        self.assertEqual((out.status, out.code), ("done", None))

    def test_a_row_that_names_no_model_cannot_verify_the_declaration(self):
        for row_model in (None, "", "auto", "unknown"):
            out = self.settle(self.typed(), row_model=row_model)
            self.assertEqual((out.status, out.code), ("needs-review", dr.RECORD_INVALID), row_model)
            self.assertEqual(out.errors, ["claimed_model_unverified"])

    def test_a_row_model_the_table_does_not_know_is_its_own_family(self):
        out = self.settle(self.typed(), row_model="some-new-model")
        self.assertEqual(out.errors, ["claimed_model_mismatch"])
        both = self.settle({**legacy_result(models={"author": "some-new-model"})}, row_model="some-new-model")
        self.assertEqual((both.status, both.code), ("done", None))  # unknown, but the row and the result agree

    def test_no_family_table_verifies_nothing(self):
        def broken(_model):
            raise OSError("table unreadable")

        with mock.patch.object(gate, "_family_of", return_value=None):
            out = gate.settle_delivery(status="done", job=JOB, result=self.typed(), env=self.ENFORCE)
        self.assertEqual(out.errors, ["claimed_model_unverified"])
        out = self.settle(self.typed(), table=broken)
        self.assertIn("claimed_model_unverified", out.errors)

    def test_a_result_from_an_older_worker_is_checked_the_same_way(self):
        ok = self.settle(legacy_result())
        self.assertEqual((ok.status, ok.code), ("done", None))
        lied = self.settle(legacy_result(models={"author": "deepseek-flash"}))  # the row says qwen38
        self.assertEqual((lied.status, lied.code), ("needs-review", dr.RECORD_INVALID))
        self.assertEqual(lied.errors, ["claimed_model_mismatch"])
        self.assertNotIn("delivery_record", lied.result)

    def test_warn_logs_the_mismatch_and_changes_nothing(self):
        result = self.typed(author_family="deepseek")
        out = self.settle(result, env={})
        self.assertEqual((out.status, out.code, out.refused), ("done", dr.RECORD_INVALID, False))
        self.assertIn("author_family_mismatch", out.errors)
        self.assertIs(out.result, result)


class WarnCostTests(unittest.TestCase):
    def test_warn_judges_a_legacy_result_on_a_bounded_file_sample(self):
        many = [f"dir/f{i:05d}.py" for i in range(5000)]
        result = legacy_result(files_changed=many)
        seen = {}
        real = dr.from_legacy

        def spy(row, **kwargs):
            seen["files"] = len(row["result"]["files_changed"])
            return real(row, **kwargs)

        with mock.patch.object(dr, "from_legacy", side_effect=spy):
            out = gate.settle_delivery(status="done", job=JOB, result=result, env={}, family_of=family)
        self.assertEqual(seen["files"], gate.WARN_FILES_SAMPLE)
        self.assertIsNone(out.code)
        self.assertIs(out.result, result)
        self.assertEqual(len(result["files_changed"]), 5000)  # the caller's list is untouched
        with mock.patch.object(dr, "from_legacy", side_effect=spy):
            gate.settle_delivery(
                status="done", job=JOB, result=result, env={gate.MODE_ENV: "enforce"}, family_of=family
            )
        self.assertEqual(seen["files"], 5000)  # enforce records the real list


class WarnOverCapTests(unittest.TestCase):
    def test_warn_reports_an_over_cap_file_list_from_its_raw_length(self):
        over = [f"d/f{i:06d}.py" for i in range(dr.MAX_LISTED_FILES + 7)]
        out = gate.settle_delivery(
            status="done", job=JOB, result=legacy_result(files_changed=over), env={}, family_of=family
        )
        self.assertEqual(len(out.notes), 1)
        self.assertIn("files_changed over cap", out.notes[0])
        self.assertIn(str(dr.MAX_LISTED_FILES + 7), out.notes[0])
        self.assertIsNone(out.code)  # not a refusal: enforce reads the first MAX_LISTED_FILES and marks it truncated
        enforced = gate.settle_delivery(
            status="done",
            job=JOB,
            result=legacy_result(files_changed=over),
            env={gate.MODE_ENV: "enforce"},
            family_of=family,
        )
        self.assertEqual((enforced.status, enforced.code), ("done", None))
        self.assertTrue(enforced.result["delivery_record"]["files"]["truncated"])

    def test_a_large_list_under_the_cap_is_sampled_silently(self):
        big = [f"d/f{i:05d}.py" for i in range(gate.WARN_FILES_SAMPLE * 10)]
        out = gate.settle_delivery(
            status="done", job=JOB, result=legacy_result(files_changed=big), env={}, family_of=family
        )
        self.assertEqual((out.notes, out.code), ([], None))


class SettleReviewTests(unittest.TestCase):
    ENFORCE = {gate.MODE_ENV: "enforce"}
    JOB = {"repo": "graeae-hive", "head_branch": HEAD_BRANCH, "parent_job_id": "01a2"}

    def settle(self, result, env=None, job=None):
        return gate.settle_review(
            status="done",
            job=job or self.JOB,
            result=result,
            env=self.ENFORCE if env is None else env,
            family_of=family,
        )

    def test_the_verdict_head_is_written_in_one_place(self):
        result = {
            "review_evidence": {"head_sha": HEAD, "reviewers": [{"model": "deepseek-flash", "verdict": "approve"}]}
        }
        out = self.settle(result)
        self.assertEqual((out.status, out.code), ("done", None))
        self.assertEqual(out.result["verdict_head"], HEAD)
        record = out.result["review_record"]
        self.assertEqual(
            (record["verdict_head"], record["review_verdict"], record["parent_job_id"]), (HEAD, "approve", "01a2")
        )
        self.assertEqual(record["reviewers"], [{"model": "deepseek-flash", "family": "deepseek", "verdict": "approve"}])

    def test_a_review_that_names_no_commit_is_refused(self):
        out = self.settle({"review_evidence": {"reviewers": [{"model": "deepseek-flash", "verdict": "approve"}]}})
        self.assertEqual((out.status, out.code, out.refused), ("failed", dr.VERDICT_HEAD_MISSING, True))
        self.assertEqual(out.result["failure_reason"], dr.VERDICT_HEAD_MISSING)
        self.assertNotIn("verdict_head", out.result)

    def test_warn_reports_it_and_changes_nothing(self):
        result = {"verdict": {"verdict": "approve"}}
        out = self.settle(result, env={})
        self.assertEqual((out.status, out.code, out.refused), ("done", dr.VERDICT_HEAD_MISSING, False))
        self.assertIs(out.result, result)
        self.assertEqual(result, {"verdict": {"verdict": "approve"}})
        named = {
            "review_evidence": {"head_sha": HEAD, "reviewers": [{"model": "deepseek-flash", "verdict": "approve"}]}
        }
        out = self.settle(named, env={})
        self.assertIs(out.result, named)
        self.assertNotIn("verdict_head", named)

    def test_a_review_with_no_repo_is_not_a_code_review(self):
        result = {"verdict": {"verdict": "approve"}}
        self.assertIs(self.settle(result, job={"repo": None, "head_branch": None}).result, result)


class SubmitCheckTests(unittest.TestCase):
    def check(self, env=None, **over):
        kwargs = dict(
            kind="build:zeroclaw",
            repo="graeae-hive",
            head_branch=HEAD_BRANCH,
            base_branch=SNAPSHOT,
            base_state="exists",
            parent_job_id=None,
            delivers=True,
            env={gate.MODE_ENV: "enforce"} if env is None else env,
        )
        kwargs.update(over)
        return gate.submit_check(**kwargs)

    def test_refusals_carry_the_code_first(self):
        self.assertIsNone(self.check().refusal)
        self.assertEqual(self.check(base_branch="main").refusal[0], 422)
        self.assertTrue(self.check(base_branch="main").refusal[1].startswith(dr.BASE_PROTECTED + ":"))
        self.assertTrue(self.check(base_branch="ARGONAS", base_state="missing").refusal[1].startswith(dr.BASE_MISSING))
        self.assertTrue(self.check(base_branch=None).refusal[1].startswith(dr.BASE_REQUIRED))

    def test_origin_not_answering_is_the_only_retryable_refusal(self):
        self.assertEqual(self.check(base_state="probe_unavailable").refusal[0], 503)
        self.assertEqual(self.check(base_state=None).refusal[0], 422)

    def test_warn_returns_notes_for_the_log_only(self):
        out = self.check(env={}, base_branch="main")
        self.assertIsNone(out.refusal)
        self.assertTrue(out.notes[0].startswith(f"{dr.BASE_PROTECTED}:"))

    def test_every_review_kind_names_its_parent(self):
        for repo, head in (("graeae-hive", HEAD_BRANCH), (None, None), ("graeae-hive", None)):
            out = self.check(kind="review:brief", repo=repo, head_branch=head, delivers=False)
            self.assertTrue(out.refusal[1].startswith(dr.REVIEW_PARENT_REQUIRED), (repo, head))
            ok = self.check(kind="review:brief", repo=repo, head_branch=head, delivers=False, parent_job_id="01a2")
            self.assertIsNone(ok.refusal)

    def test_the_allowance_is_per_kind(self):
        env = {gate.MODE_ENV: "enforce", gate.ALLOW_ENV: "build:merge"}
        self.assertIsNone(self.check(env=env, kind="build:merge", base_branch="main").refusal)
        self.assertIsNotNone(self.check(env=env, kind="build:zeroclaw", base_branch="main").refusal)


class _BusCase(unittest.IsolatedAsyncioTestCase):
    MODE = "enforce"
    BASE_STATE = "exists"

    async def asyncSetUp(self):
        self._td = tempfile.TemporaryDirectory()
        env = mock.patch.dict(
            os.environ,
            {"AGENT_BUS_DB": os.path.join(self._td.name, "gate.db"), gate.MODE_ENV: self.MODE},
        )
        env.start()
        self.addCleanup(env.stop)
        repository = mock.patch.object(deps, "_HIVE_REPO", None)
        repository.start()
        self.addCleanup(repository.stop)
        await hive_repo().init()
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")
        self.admission = {
            "ok": True,
            "reason": None,
            "detail": None,
            "state": "head_creatable_from_base",
            "url": "ssh://u@h/p/graeae-hive.git",
            "branch_created_from": SNAPSHOT,
            "warnings": [],
            "head_state": "missing",
            "base_state": self.BASE_STATE,
        }
        patches = [
            mock.patch("hive.bus.routers.jobs.branch_admission", side_effect=lambda **_: dict(self.admission)),
            mock.patch("hive.bus.domain.branch_admission.probe_remote_branch", side_effect=lambda *_: self.BASE_STATE),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.submitter = await self._register("opencode", "studio")
        self.worker = await self._register("zeroclaw", "studio")

    async def asyncTearDown(self):
        await self.client.aclose()
        self._td.cleanup()

    async def _register(self, kind: str, host: str) -> str:
        body = {
            "kind": kind,
            "host": host,
            "runtime": "opencode" if kind == "opencode" else "zeroclaw",
            "status": "online",
            "capabilities": ["code"],
            "cost_tier": "B",
            "auth_method": "api",
        }
        r = await self.client.post("/v1/agents/register", json=body)
        self.assertEqual(r.status_code, 200, r.text)
        return r.json()["urn"]

    async def _post(self, **extra):
        body = {
            "kind": "code-edit",
            "description": f"d-{uuid.uuid4()}",
            "submitter_urn": self.submitter,
            "site": "internal",
            "repo": "graeae-hive",
            "head_branch": HEAD_BRANCH,
            "base_branch": SNAPSHOT,
            **extra,
        }
        return await self.client.post("/v1/jobs", json=body)

    async def _claimed(self, **extra) -> str:
        r = await self._post(**extra)
        self.assertEqual(r.status_code, 200, r.text)
        jid = r.json()["id"]
        r = await self.client.post(f"/v1/jobs/{jid}/claim", params={"by": self.worker})
        self.assertEqual(r.status_code, 200, r.text)
        return jid

    async def _finish(self, jid: str, result: dict, status: str = "done", model: str | None = "qwen38"):
        body = {"status": status, "claimed_by": self.worker, "result": result}
        if model:
            body["claimed_model"] = model
        return await self.client.patch(f"/v1/jobs/{jid}", json=body)

    async def _row(self, jid: str) -> dict:
        return (await self.client.get(f"/v1/jobs/{jid}")).json()


class EnforcedSubmitTests(_BusCase):
    async def test_a_snapshot_base_on_origin_is_accepted(self):
        r = await self._post()
        self.assertEqual(r.status_code, 200, r.text)
        self.assertFalse([w for w in r.json().get("warnings") or [] if w.startswith("delivery_gate:")])

    async def test_main_and_deploy_lines_are_refused_as_a_base(self):
        for base in ("main", "deploy/integrate-20261017", "rollout/hive-worker-line-20261101"):
            r = await self._post(base_branch=base)
            self.assertEqual(r.status_code, 422, r.text)
            self.assertIn(dr.BASE_PROTECTED, r.text)

    async def test_a_base_that_is_not_a_branch_of_the_repo_is_refused(self):
        self.admission["base_state"] = "missing"
        r = await self._post(base_branch="ARGONAS")
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn(dr.BASE_MISSING, r.text)

    async def test_a_work_job_without_a_base_is_refused(self):
        self.admission["base_state"] = "missing"
        r = await self._post(base_branch=None)
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn(dr.BASE_REQUIRED, r.text)

    async def test_an_unreachable_origin_is_retryable_and_queues_nothing(self):
        self.admission["base_state"] = "probe_unavailable"
        r = await self._post()
        self.assertEqual(r.status_code, 503, r.text)
        self.assertEqual(r.headers.get("Retry-After"), "60")

    async def test_an_allowed_kind_may_use_a_protected_base(self):
        with mock.patch.dict(os.environ, {gate.ALLOW_ENV: "code-merge@graeae-hive"}):
            r = await self._post(kind="code-merge", base_branch="main")
            self.assertEqual(r.status_code, 200, r.text)
            r = await self._post(kind="code-edit", base_branch="main")
            self.assertEqual(r.status_code, 422, r.text)


class EnforcedBaseProbeTests(_BusCase):
    """A work job with no head_branch: admission probes nothing, the gate asks origin for the base."""

    async def asyncSetUp(self):
        await super().asyncSetUp()
        resolver = mock.patch(
            "hive.bus.domain.branch_admission.resolve_remote_url", return_value="ssh://u@h/p/graeae-hive.git"
        )
        resolver.start()
        self.addCleanup(resolver.stop)

    async def test_an_existing_base_is_accepted(self):
        r = await self._post(head_branch=None)
        self.assertEqual(r.status_code, 200, r.text)

    async def test_a_missing_base_is_refused(self):
        self.BASE_STATE = "missing"
        r = await self._post(head_branch=None, base_branch="ARGONAS")
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn(dr.BASE_MISSING, r.text)

    async def test_a_probe_that_does_not_come_back_is_retryable_not_a_stalled_submit(self):
        import time as _time

        def slow(*_):
            _time.sleep(0.6)
            return "exists"

        with (
            mock.patch("hive.bus.domain.branch_admission.probe_remote_branch", side_effect=slow),
            mock.patch("hive.bus.domain.branch_admission.PROBE_TIMEOUT", -0.9),
        ):
            started = _time.monotonic()
            r = await self._post(head_branch=None)
            waited = _time.monotonic() - started
        self.assertEqual(r.status_code, 503, r.text)
        self.assertIn(dr.BASE_UNVERIFIED, r.text)
        self.assertLess(waited, 0.5)

    async def test_an_unresolvable_repo_is_not_probed(self):
        with mock.patch("hive.bus.domain.branch_admission.resolve_remote_url", return_value=None):
            self.assertIsNone(await gate.probe_base("no-such-repo", SNAPSHOT))


class WarnSubmitTests(_BusCase):
    MODE = "warn"

    async def test_the_response_is_the_same_as_with_the_gate_off_and_the_problem_is_logged(self):
        with self.assertLogs("hive.bus.jobs", level="INFO") as logs:
            r = await self._post(base_branch="main", description="same brief")
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(any("delivery_gate warn submit" in line and dr.BASE_PROTECTED in line for line in logs.output))
        warned = {k: v for k, v in r.json().items() if k not in ("id", "created_at")}
        with mock.patch.dict(os.environ, {gate.MODE_ENV: "off"}):
            off = await self._post(base_branch="main", description="same brief", idempotency_key="off-run")
        self.assertEqual(off.status_code, 200, off.text)
        self.assertEqual(warned, {k: v for k, v in off.json().items() if k not in ("id", "created_at")})

    async def test_warn_never_probes_origin_itself(self):
        with mock.patch("hive.bus.domain.delivery_gate.probe_base", side_effect=AssertionError("probed")):
            r = await self._post(head_branch=None)
        self.assertEqual(r.status_code, 200, r.text)


class OffSubmitTests(_BusCase):
    MODE = "off"

    async def test_nothing_is_checked(self):
        r = await self._post(base_branch="main")
        self.assertEqual(r.status_code, 200, r.text)
        self.assertFalse([w for w in r.json().get("warnings") or [] if w.startswith("delivery_gate:")])


class EnforcedDoneTests(_BusCase):
    async def test_done_with_a_typed_record_is_done(self):
        jid = await self._claimed()
        r = await self._finish(jid, {**legacy_result(), "delivery_record": typed_record()})
        self.assertEqual(r.status_code, 200, r.text)
        row = await self._row(jid)
        self.assertEqual(row["status"], "done")
        self.assertIsNone(row["result"][gate.CHECK_KEY]["code"])

    async def test_an_older_workers_done_is_normalized_at_the_door(self):
        jid = await self._claimed()
        r = await self._finish(jid, legacy_result())
        self.assertEqual(r.status_code, 200, r.text)
        row = await self._row(jid)
        self.assertEqual(row["status"], "done")
        self.assertEqual(row["result"]["delivery_record"]["source"], dr.SOURCE_LEGACY)
        self.assertEqual(row["result"]["delivery_record"]["head_branch"], HEAD_BRANCH)

    async def test_done_without_a_valid_record_is_refused(self):
        jid = await self._claimed()
        r = await self._finish(jid, legacy_result(base_sha=None))
        self.assertEqual(r.status_code, 409, r.text)
        self.assertEqual(r.json(), {"ok": False, "status": "needs-review", "reason": dr.RECORD_INVALID})
        row = await self._row(jid)
        self.assertEqual(row["status"], "needs-review")
        self.assertEqual(row["result"]["failure_reason"], dr.RECORD_INVALID)

    async def test_a_record_naming_another_branch_is_refused(self):
        jid = await self._claimed()
        r = await self._finish(
            jid, {**legacy_result(), "delivery_record": typed_record(head_branch="hv/someone-else-20261125")}
        )
        self.assertEqual(r.status_code, 409, r.text)
        self.assertEqual((await self._row(jid))["status"], "needs-review")

    async def test_a_needs_review_delivery_still_gets_its_record(self):
        jid = await self._claimed()
        result = {**legacy_result(), "failure_reason": "reviewer_unavailable"}
        r = await self._finish(jid, result, status="needs-review")
        self.assertEqual(r.status_code, 200, r.text)
        row = await self._row(jid)
        self.assertEqual(row["status"], "needs-review")
        self.assertEqual(row["result"]["delivery_record"]["delivered_head"], HEAD)
        self.assertEqual(row["result"]["failure_reason"], "reviewer_unavailable")


class WarnDoneTests(_BusCase):
    MODE = "warn"

    async def test_the_stored_row_is_the_same_as_with_the_gate_off_and_the_outcome_is_logged(self):
        jid = await self._claimed()
        with self.assertLogs("hive.bus.jobs", level="INFO") as logs:
            r = await self._finish(jid, legacy_result(base_sha=None))
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(
            any("delivery_gate warn" in line and jid in line and dr.RECORD_INVALID in line for line in logs.output)
        )
        warned = await self._row(jid)
        self.assertEqual(warned["status"], "done")
        with mock.patch.dict(os.environ, {gate.MODE_ENV: "off"}):
            other = await self._claimed(description="gate off")
            r = await self._finish(other, legacy_result(base_sha=None))
            self.assertEqual(r.status_code, 200, r.text)
            off = await self._row(other)
        self.assertEqual(warned["result"], off["result"])
        self.assertNotIn(gate.CHECK_KEY, warned["result"])
        self.assertNotIn("delivery_record", warned["result"])

    async def test_a_good_result_is_not_normalized_in_warn(self):
        jid = await self._claimed()
        r = await self._finish(jid, legacy_result())
        self.assertEqual(r.status_code, 200, r.text)
        row = await self._row(jid)
        self.assertNotIn("delivery_record", row["result"])
        self.assertNotIn(gate.CHECK_KEY, row["result"])


class EnforcedReviewTests(_BusCase):
    async def asyncSetUp(self):
        # The review-intent ledger resolves heads against a real origin; these tests are about the result gate.
        intents = mock.patch.dict(os.environ, {"HIVE_REVIEW_INTENTS": "0"})
        intents.start()
        self.addCleanup(intents.stop)
        await super().asyncSetUp()

    async def _review(self) -> str:
        self.admission.update(state="head_present", head_state="exists", branch_created_from=None)
        return await self._claimed(kind="review:build:zeroclaw", parent_job_id="01a2-parent", base_branch=SNAPSHOT)

    async def test_a_review_names_its_commit_in_one_field(self):
        jid = await self._review()
        result = {
            "verdict": {"verdict": "approve"},
            "deliverable": "REVIEW_VERDICT.json",
            "review_evidence": {"head_sha": HEAD, "reviewers": [{"model": "deepseek-flash", "verdict": "approve"}]},
        }
        r = await self._finish(jid, result)
        self.assertEqual(r.status_code, 200, r.text)
        row = await self._row(jid)
        self.assertEqual(row["status"], "done")
        self.assertEqual(row["result"]["verdict_head"], HEAD)
        self.assertEqual(row["result"]["review_record"]["verdict_head"], HEAD)
        self.assertEqual(row["result"]["review_record"]["review_model"], "deepseek-flash")

    async def test_a_review_without_a_reviewed_commit_is_not_done(self):
        jid = await self._review()
        result = {
            "verdict": {"verdict": "approve"},
            "deliverable": "REVIEW_VERDICT.json",
            "review_evidence": {"reviewers": [{"model": "deepseek-flash", "verdict": "approve"}]},
        }
        r = await self._finish(jid, result)
        self.assertEqual(r.status_code, 409, r.text)
        self.assertEqual(r.json()["reason"], dr.VERDICT_HEAD_MISSING)
        row = await self._row(jid)
        self.assertNotEqual(row["status"], "done")
        self.assertEqual(row["result"]["failure_reason"], dr.VERDICT_HEAD_MISSING)

    async def test_a_code_review_must_name_its_parent(self):
        self.admission.update(state="head_present", head_state="exists", branch_created_from=None)
        r = await self._post(kind="review:build:zeroclaw")
        self.assertEqual(r.status_code, 422, r.text)
        self.assertIn(dr.REVIEW_PARENT_REQUIRED, r.text)


class HostileInputTests(_BusCase):
    """Worker- and submitter-supplied values never raise and never forge a line."""

    async def _done_with(self, cost):
        jid = await self._claimed(description=f"hostile {cost!r:.20}")
        r = await self._finish(jid, {**legacy_result(), "cost_usd": cost, "tokens_in": cost})
        return jid, r

    async def test_an_oversized_cost_does_not_break_a_done_patch_in_enforce(self):
        for cost in (10**400, -(10**400), "1e999", [1], {"a": 1}):
            jid, r = await self._done_with(cost)
            self.assertEqual(r.status_code, 200, r.text)
            record = (await self._row(jid))["result"]["delivery_record"]
            self.assertIsNone(record["cost_usd"])
            self.assertIsNone(record["tokens_in"])

    async def test_a_forged_repo_name_is_one_bounded_line_in_the_refusal(self):
        self.admission["base_state"] = "missing"
        r = await self._post(repo="graeae-hive", base_branch="ARGONAS")
        self.assertEqual(r.status_code, 422, r.text)
        out = gate.submit_check(
            kind="code-edit",
            repo="graeae-hive\n2026-11-25 ERROR forged\r\x1b[0m" + "x" * 900,
            head_branch=HEAD_BRANCH,
            base_branch=SNAPSHOT,
            base_state="missing",
            parent_job_id=None,
            delivers=True,
            env={gate.MODE_ENV: "enforce"},
        )
        detail = out.refusal[1]
        self.assertTrue(detail.startswith(dr.BASE_MISSING + ":"))
        self.assertNotIn("\n", detail)
        self.assertNotIn("\r", detail)
        self.assertNotIn("\x1b", detail)
        self.assertLess(len(detail), 500)


class HostileInputWarnTests(_BusCase):
    MODE = "warn"

    async def test_an_oversized_cost_does_not_break_a_done_patch_in_warn(self):
        for cost in (10**400, float("1e308") * 10, "x"):
            jid = await self._claimed(description=f"hostile warn {str(cost)[:12]}")
            body = {"status": "done", "claimed_by": self.worker, "result": {**legacy_result(), "tokens_in": 5}}
            body["result"]["cost_usd"] = cost if cost == cost and cost not in (float("inf"),) else 10**400
            r = await self.client.patch(f"/v1/jobs/{jid}", json=body)
            self.assertEqual(r.status_code, 200, r.text)
            self.assertEqual((await self._row(jid))["status"], "done")

    async def test_the_warn_log_line_cannot_be_forged_by_a_kind_or_repo(self):
        notes = gate.submit_check(
            kind="code-edit",
            repo="r\nFORGED",
            head_branch=HEAD_BRANCH,
            base_branch="main",
            base_state="exists",
            parent_job_id=None,
            delivers=True,
            env={},
        ).notes
        self.assertTrue(notes and all("\n" not in note for note in notes))


class ProbeFaultTests(_BusCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        resolver = mock.patch(
            "hive.bus.domain.branch_admission.resolve_remote_url", return_value="ssh://u@h/p/graeae-hive.git"
        )
        resolver.start()
        self.addCleanup(resolver.stop)

    async def test_a_probe_that_raises_anything_is_a_refusal_never_a_500(self):
        for fault in (RuntimeError("bug in the probe"), ValueError("bad ref"), KeyError("x")):
            with mock.patch("hive.bus.domain.branch_admission.probe_remote_branch", side_effect=fault):
                r = await self._post(head_branch=None, description=f"fault {type(fault).__name__}")
            self.assertEqual(r.status_code, 422, r.text)
            self.assertIn(dr.BASE_UNVERIFIED, r.text)
            self.assertIn("probe_error", r.text)

    async def test_origin_not_answering_is_still_the_retryable_case(self):
        with mock.patch("hive.bus.domain.branch_admission.probe_remote_branch", side_effect=OSError("no route")):
            r = await self._post(head_branch=None)
        self.assertEqual(r.status_code, 503, r.text)


class AuthorIdentityBusTests(_BusCase):
    async def test_a_done_whose_record_names_another_family_is_refused(self):
        jid = await self._claimed()
        r = await self._finish(jid, {**legacy_result(), "delivery_record": typed_record()}, model="deepseek-flash")
        self.assertEqual(r.status_code, 409, r.text)
        row = await self._row(jid)
        self.assertEqual(row["status"], "needs-review")
        self.assertIn("claimed_model_mismatch", row["result"][gate.CHECK_KEY]["errors"])

    async def test_a_done_with_no_model_on_the_row_is_refused_as_unverified(self):
        jid = await self._claimed()
        r = await self._finish(jid, {**legacy_result(), "delivery_record": typed_record()}, model=None)
        self.assertEqual(r.status_code, 409, r.text)
        row = await self._row(jid)
        self.assertEqual(row["status"], "needs-review")
        self.assertIn("claimed_model_unverified", row["result"][gate.CHECK_KEY]["errors"])


NOT_OBJECTS = [None, [], ["head_sha"], "done", "", 7, 0, True, 1.5]


class NoResultTests(unittest.TestCase):
    """A finished row whose result is absent or not an object: a refusal, never an exception."""

    def test_enforce_refuses_a_done_delivery_with_one_code(self):
        for result in NOT_OBJECTS:
            out = gate.settle_delivery(
                status="done", job=JOB, result=result, env={gate.MODE_ENV: "enforce"}, family_of=family
            )
            self.assertEqual((out.status, out.code, out.refused), ("needs-review", dr.RECORD_MISSING, True), result)
            self.assertEqual(out.errors, ["no_result"])
            self.assertEqual(out.result["failure_reason"], dr.RECORD_MISSING)
            self.assertEqual(out.result[gate.CHECK_KEY]["code"], dr.RECORD_MISSING)

    def test_warn_reports_it_and_passes_the_value_through(self):
        for result in NOT_OBJECTS:
            out = gate.settle_delivery(status="done", job=JOB, result=result, env={}, family_of=family)
            self.assertEqual((out.status, out.code, out.refused), ("done", dr.RECORD_MISSING, False), result)
            self.assertIs(out.result, result)

    def test_a_needs_review_write_with_no_result_is_left_alone(self):
        for mode_env in ({}, {gate.MODE_ENV: "enforce"}):
            for result in NOT_OBJECTS:
                out = gate.settle_delivery(
                    status="needs-review", job=JOB, result=result, env=mode_env, family_of=family
                )
                self.assertEqual((out.status, out.code, out.refused), ("needs-review", None, False))
                self.assertIs(out.result, result)

    def test_a_review_with_no_result_is_refused_the_same_way(self):
        job = {"repo": "graeae-hive", "head_branch": HEAD_BRANCH, "parent_job_id": "01a2"}
        for result in NOT_OBJECTS:
            enforced = gate.settle_review(
                status="done", job=job, result=result, env={gate.MODE_ENV: "enforce"}, family_of=family
            )
            self.assertEqual((enforced.status, enforced.code), ("failed", dr.VERDICT_HEAD_MISSING), result)
            self.assertEqual(enforced.result["failure_reason"], dr.VERDICT_HEAD_MISSING)
            warned = gate.settle_review(status="done", job=job, result=result, env={}, family_of=family)
            self.assertEqual((warned.status, warned.code, warned.refused), ("done", dr.VERDICT_HEAD_MISSING, False))
            self.assertIs(warned.result, result)

    def test_off_never_looks(self):
        for result in NOT_OBJECTS:
            out = gate.settle_delivery(status="done", job=JOB, result=result, env={gate.MODE_ENV: "off"})
            self.assertIs(out.result, result)
            self.assertIsNone(out.code)


class NoResultBusTests(_BusCase):
    """The same, through the PATCH route: never a 500."""

    async def _patch(self, jid, **body):
        return await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker, **body})

    async def test_enforce_done_with_no_result_is_a_409_record_missing(self):
        for extra in ({}, {"result": None}):
            jid = await self._claimed(description=f"no result {sorted(extra)}")
            r = await self._patch(jid, **extra)
            self.assertEqual(r.status_code, 409, r.text)
            self.assertEqual(r.json(), {"ok": False, "status": "needs-review", "reason": dr.RECORD_MISSING})
            row = await self._row(jid)
            self.assertEqual(row["status"], "needs-review")
            self.assertEqual(row["result"]["failure_reason"], dr.RECORD_MISSING)

    async def test_a_result_that_is_not_an_object_is_refused_by_the_schema_not_a_500(self):
        for bad in ([], ["x"], "done", 7, True):
            jid = await self._claimed(description=f"bad result {bad!r}")
            r = await self._patch(jid, result=bad)
            self.assertEqual(r.status_code, 422, r.text)
            self.assertEqual((await self._row(jid))["status"], "claimed")


class NoResultWarnBusTests(_BusCase):
    MODE = "warn"

    async def _done_row(self, description, **extra):
        jid = await self._claimed(description=description)
        r = await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker, **extra})
        return jid, r, await self._row(jid)

    async def test_warn_answers_exactly_as_with_the_gate_off_and_logs_it(self):
        for extra in ({}, {"result": None}):
            with self.assertLogs("hive.bus.jobs", level="INFO") as logs:
                jid, warned, warned_row = await self._done_row(f"warn {sorted(extra)}", **extra)
            self.assertLess(warned.status_code, 500, warned.text)
            self.assertTrue(
                any("delivery_gate warn" in line and jid in line and dr.RECORD_MISSING in line for line in logs.output)
            )
            with mock.patch.dict(os.environ, {gate.MODE_ENV: "off"}):
                _jid, off, off_row = await self._done_row(f"off {sorted(extra)}", **extra)
            self.assertEqual(warned.status_code, off.status_code)
            self.assertEqual(warned.json(), off.json())
            self.assertEqual((warned_row["status"], warned_row["result"]), (off_row["status"], off_row["result"]))

    async def test_a_result_that_is_not_an_object_is_a_422_in_warn_too(self):
        for bad in ([], "done", 7):
            _jid, r, row = await self._done_row(f"warn bad {bad!r}", result=bad)
            self.assertEqual(r.status_code, 422, r.text)
            self.assertEqual(row["status"], "claimed")


class StatusOnlyCloseTests(_BusCase):
    """What is judged is the result the row will hold: the request's, else the stored one."""

    async def _stored(self, result: dict, description: str) -> str:
        """A claimed row whose model is stamped and whose result is stored (as needs-review)."""
        jid = await self._claimed(description=description)
        r = await self.client.patch(
            f"/v1/jobs/{jid}", json={"status": "running", "claimed_by": self.worker, "claimed_model": "qwen38"}
        )
        self.assertEqual(r.status_code, 200, r.text)
        r = await self._finish(jid, {**result, "failure_reason": "reviewer_unavailable"}, status="needs-review")
        self.assertEqual(r.status_code, 200, r.text)
        return jid

    async def _close(self, jid: str, **extra):
        return await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker, **extra})

    async def test_a_status_only_done_on_a_row_with_a_valid_stored_result_is_accepted(self):
        jid = await self._stored(legacy_result(), "stored valid")
        before = (await self._row(jid))["result"]
        self.assertEqual(before["delivery_record"]["delivered_head"], HEAD)
        r = await self._close(jid)
        self.assertEqual(r.status_code, 200, r.text)
        row = await self._row(jid)
        self.assertEqual(row["status"], "done")
        # Every stored key is exactly as it was (the bus's own pricing adds its cost_estimate on done).
        self.assertEqual({k: v for k, v in row["result"].items() if k != "cost_estimate"}, before)
        self.assertEqual(row["result"]["delivery_record"], before["delivery_record"])

    async def test_a_status_only_done_on_a_row_with_no_stored_result_is_record_missing(self):
        jid = await self._claimed(description="nothing stored")
        r = await self._close(jid)
        self.assertEqual(r.status_code, 409, r.text)
        self.assertEqual(r.json(), {"ok": False, "status": "needs-review", "reason": dr.RECORD_MISSING})
        self.assertEqual((await self._row(jid))["status"], "needs-review")

    async def test_a_status_only_done_on_a_row_whose_stored_result_is_invalid_is_refused_and_keeps_it(self):
        jid = await self._stored(legacy_result(base_sha=None), "stored invalid")
        r = await self._close(jid)
        self.assertEqual(r.status_code, 409, r.text)
        self.assertEqual(r.json()["reason"], dr.RECORD_INVALID)
        row = await self._row(jid)
        self.assertEqual(row["status"], "needs-review")
        self.assertEqual(row["result"]["head_sha"], HEAD)  # the stored evidence is still there, plus the reason
        self.assertEqual(row["result"]["failure_reason"], dr.RECORD_INVALID)

    async def test_a_result_in_the_request_replaces_the_stored_one_and_is_the_one_judged(self):
        good_stored = await self._stored(legacy_result(), "stored valid, request invalid")
        r = await self._close(good_stored, result=legacy_result(base_sha=None))
        self.assertEqual(r.status_code, 409, r.text)  # the request wins: its result is invalid
        self.assertEqual(r.json()["reason"], dr.RECORD_INVALID)
        bad_stored = await self._stored(legacy_result(base_sha=None), "stored invalid, request valid")
        r = await self._close(bad_stored, result=legacy_result())
        self.assertEqual(r.status_code, 200, r.text)  # the request wins: its result is valid
        row = await self._row(bad_stored)
        self.assertEqual(row["status"], "done")
        self.assertEqual(row["result"]["delivery_record"]["base_sha"], BASE)
        self.assertIsNone(row["result"].get("failure_reason"))


class StatusOnlyCloseUsageTests(_BusCase):
    """A status-only close reports no usage: the stored record's own counts are what stand."""

    async def _stored(self, description: str, **patch) -> str:
        jid = await self._claimed(description=description)
        r = await self.client.patch(
            f"/v1/jobs/{jid}", json={"status": "running", "claimed_by": self.worker, "claimed_model": "qwen38"}
        )
        self.assertEqual(r.status_code, 200, r.text)
        body = {
            "status": "needs-review",
            "claimed_by": self.worker,
            "result": {**legacy_result(), "failure_reason": "reviewer_unavailable"},
            **patch,
        }
        r = await self.client.patch(f"/v1/jobs/{jid}", json=body)
        self.assertEqual(r.status_code, 200, r.text)
        return jid

    async def test_a_status_only_done_keeps_the_stored_records_token_counts(self):
        jid = await self._stored("stored with counts", tokens_in=9000, tokens_out=800)
        stored = (await self._row(jid))["result"]["delivery_record"]
        self.assertEqual((stored["tokens_in"], stored["tokens_out"]), (9000, 800))
        r = await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker})
        self.assertEqual(r.status_code, 200, r.text)
        row = await self._row(jid)
        self.assertEqual(row["status"], "done")
        record = row["result"]["delivery_record"]
        self.assertEqual((record["tokens_in"], record["tokens_out"]), (9000, 800))
        self.assertEqual(record, stored)

    async def test_usage_sent_with_a_result_wins_over_what_the_result_says(self):
        jid = await self._stored("request usage wins")
        body = {
            "status": "done",
            "claimed_by": self.worker,
            "claimed_model": "qwen38",
            "result": {**legacy_result(), "tokens_in": 111, "tokens_out": 22},
            "tokens_in": 7000,
            "tokens_out": 600,
        }
        r = await self.client.patch(f"/v1/jobs/{jid}", json=body)
        self.assertEqual(r.status_code, 200, r.text)
        record = (await self._row(jid))["result"]["delivery_record"]
        self.assertEqual((record["tokens_in"], record["tokens_out"]), (7000, 600))


class StoredUsageTests(unittest.TestCase):
    ENFORCE = {gate.MODE_ENV: "enforce"}

    def test_a_stored_record_with_counts_is_valid_whatever_the_request_reports(self):
        stored = {**legacy_result(), "delivery_record": typed_record(tokens_in=9000, tokens_out=800)}
        for usage in (None, {}, {"tokens_in": None, "tokens_out": None}):
            out = gate.settle_delivery(
                status="done", job=JOB, result=stored, env=self.ENFORCE, family_of=family, usage=usage
            )
            self.assertEqual((out.status, out.code, out.refused), ("done", None, False), usage)
            record = out.result["delivery_record"]
            self.assertEqual((record["tokens_in"], record["tokens_out"]), (9000, 800))

    def test_reported_counts_win_and_garbage_is_ignored(self):
        stored = {**legacy_result(), "delivery_record": typed_record(tokens_in=9000, tokens_out=800)}
        out = gate.settle_delivery(
            status="done", job=JOB, result=stored, env=self.ENFORCE, family_of=family, usage={"tokens_in": 12}
        )
        record = out.result["delivery_record"]
        self.assertEqual((record["tokens_in"], record["tokens_out"]), (12, 800))
        out = gate.settle_delivery(
            status="done",
            job=JOB,
            result=stored,
            env=self.ENFORCE,
            family_of=family,
            usage={"tokens_in": 10**400, "tokens_out": "many"},
        )
        record = out.result["delivery_record"]
        self.assertEqual((out.code, record["tokens_in"], record["tokens_out"]), (None, 9000, 800))

    def test_stored_result_decodes_objects_only(self):
        self.assertEqual(gate.stored_result('{"a": 1}'), {"a": 1})
        self.assertEqual(gate.stored_result({"a": 1}), {"a": 1})
        for nothing in (None, "", "{}", {}, "[]", "[1]", '"x"', "7", "not json", 7, [], b""):
            self.assertIsNone(gate.stored_result(nothing), nothing)


class StatusOnlyCloseWarnTests(_BusCase):
    MODE = "warn"

    async def test_warn_is_silent_for_a_valid_stored_result_and_answers_as_with_the_gate_off(self):
        async def run(description):
            jid = await self._claimed(description=description)
            await self.client.patch(
                f"/v1/jobs/{jid}", json={"status": "running", "claimed_by": self.worker, "claimed_model": "qwen38"}
            )
            await self._finish(
                jid, {**legacy_result(), "failure_reason": "reviewer_unavailable"}, status="needs-review"
            )
            r = await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker})
            return r, await self._row(jid)

        with self.assertNoLogs("hive.bus.jobs", level="INFO"):
            warned, warned_row = await run("warn close")
        with mock.patch.dict(os.environ, {gate.MODE_ENV: "off"}):
            off, off_row = await run("off close")
        self.assertEqual((warned.status_code, warned.json()), (off.status_code, off.json()))
        self.assertEqual((warned_row["status"], warned_row["result"]), (off_row["status"], off_row["result"]))


class ReviewNoResultBusTests(_BusCase):
    async def asyncSetUp(self):
        intents = mock.patch.dict(os.environ, {"HIVE_REVIEW_INTENTS": "0"})
        intents.start()
        self.addCleanup(intents.stop)
        await super().asyncSetUp()
        self.admission.update(state="head_present", head_state="exists", branch_created_from=None)

    async def test_a_review_done_with_no_result_is_verdict_head_missing_through_the_route(self):
        for extra in ({}, {"result": None}):
            jid = await self._claimed(
                kind="review:build:zeroclaw", parent_job_id="01a2-parent", description=f"review {sorted(extra)}"
            )
            r = await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker, **extra})
            self.assertEqual(r.status_code, 409, r.text)
            self.assertEqual(r.json()["reason"], dr.VERDICT_HEAD_MISSING)
            row = await self._row(jid)
            self.assertNotEqual(row["status"], "done")
            self.assertEqual(row["result"]["failure_reason"], dr.VERDICT_HEAD_MISSING)


class WarnOverCapBusTests(_BusCase):
    """Its own bus case: set up and torn down by the framework, so every patch is undone."""

    MODE = "warn"

    async def test_the_note_reaches_the_log(self):
        jid = await self._claimed()
        over = [f"d/f{i:06d}.py" for i in range(dr.MAX_LISTED_FILES + 1)]
        with self.assertLogs("hive.bus.jobs", level="INFO") as logs:
            r = await self._finish(jid, legacy_result(files_changed=over))
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(any("files_changed over cap" in line and jid in line for line in logs.output))


class NoLeakTests(unittest.TestCase):
    """This module's bus cases patch the origin probe; none of it may outlive them."""

    def test_zz_the_probe_and_the_admission_function_are_the_real_ones(self):
        from hive.bus.domain import branch_admission as ba
        from hive.bus.routers import jobs as jobs_router

        self.assertNotIsInstance(ba.probe_remote_branch, mock.Mock)
        self.assertNotIsInstance(ba.resolve_remote_url, mock.Mock)
        self.assertNotIsInstance(jobs_router.branch_admission, mock.Mock)
        self.assertEqual(ba.probe_remote_branch.__module__, ba.__name__)


class StoredDecodeTests(_BusCase):
    """The gate decodes a stored result only for a result-less done of a kind that needs a record."""

    MODE = "warn"

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.decodes = []
        real = gate.stored_result

        def spy(raw):
            self.decodes.append(raw)
            return real(raw)

        patcher = mock.patch.object(gate, "stored_result", side_effect=spy)
        patcher.start()
        self.addCleanup(patcher.stop)

    async def test_warn_does_not_decode_for_a_kind_that_needs_no_record(self):
        # A kind with no repo delivers no commit: no record is asked of it.
        jid = await self._claimed(kind="research:topic", repo=None, head_branch=None, base_branch=None)
        with self.assertNoLogs("hive.bus.jobs", level="INFO"):
            await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker})
        self.assertEqual(self.decodes, [])

    async def test_warn_does_not_decode_when_the_request_carries_the_result_or_is_not_a_done(self):
        jid = await self._claimed(description="with result")
        await self._finish(jid, legacy_result())
        other = await self._claimed(description="needs-review, no result")
        await self.client.patch(f"/v1/jobs/{other}", json={"status": "needs-review", "claimed_by": self.worker})
        running = await self._claimed(description="running")
        await self.client.patch(f"/v1/jobs/{running}", json={"status": "running", "claimed_by": self.worker})
        self.assertEqual(self.decodes, [])

    async def test_warn_decodes_once_and_still_logs_for_a_result_less_done_that_needs_a_record(self):
        jid = await self._claimed(description="needs a record")
        with self.assertLogs("hive.bus.jobs", level="INFO") as logs:
            await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker})
        self.assertEqual(len(self.decodes), 1)
        self.assertTrue(
            any("delivery_gate warn" in line and jid in line and dr.RECORD_MISSING in line for line in logs.output)
        )


class ReviewStatusOnlyCloseTests(_BusCase):
    async def asyncSetUp(self):
        intents = mock.patch.dict(os.environ, {"HIVE_REVIEW_INTENTS": "0"})
        intents.start()
        self.addCleanup(intents.stop)
        await super().asyncSetUp()
        self.admission.update(state="head_present", head_state="exists", branch_created_from=None)

    async def _stored_review(self, result: dict, description: str) -> str:
        jid = await self._claimed(kind="review:build:zeroclaw", parent_job_id="01a2-parent", description=description)
        r = await self.client.patch(
            f"/v1/jobs/{jid}", json={"status": "needs-review", "claimed_by": self.worker, "result": result}
        )
        self.assertEqual(r.status_code, 200, r.text)
        return jid

    async def test_a_status_only_review_close_succeeds_when_the_row_holds_a_valid_verdict(self):
        verdict = {
            "verdict": {"verdict": "approve"},
            "deliverable": "REVIEW_VERDICT.json",
            "review_evidence": {"head_sha": HEAD, "reviewers": [{"model": "deepseek-flash", "verdict": "approve"}]},
        }
        jid = await self._stored_review(verdict, "stored verdict")
        before = (await self._row(jid))["result"]
        r = await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker})
        self.assertEqual(r.status_code, 200, r.text)
        row = await self._row(jid)
        self.assertEqual(row["status"], "done")
        self.assertEqual(row["result"]["review_evidence"], before["review_evidence"])
        self.assertIsNone(row["result"].get("failure_reason"))

    async def test_a_status_only_review_close_is_refused_when_the_stored_verdict_names_no_commit(self):
        headless = {
            "verdict": {"verdict": "approve"},
            "deliverable": "REVIEW_VERDICT.json",
            "review_evidence": {"reviewers": [{"model": "deepseek-flash", "verdict": "approve"}]},
        }
        jid = await self._stored_review(headless, "stored headless verdict")
        r = await self.client.patch(f"/v1/jobs/{jid}", json={"status": "done", "claimed_by": self.worker})
        self.assertEqual(r.status_code, 409, r.text)
        self.assertEqual(r.json()["reason"], dr.VERDICT_HEAD_MISSING)
        row = await self._row(jid)
        self.assertNotEqual(row["status"], "done")
        # the stored verdict is kept, and the reason is added
        self.assertEqual(row["result"]["review_evidence"]["reviewers"], headless["review_evidence"]["reviewers"])


class UsageFillTests(unittest.TestCase):
    """Which usage figure lands on the record: request, then the record's own, then the result's."""

    ENFORCE = {gate.MODE_ENV: "enforce"}

    def settle(self, result, usage=None, env=None):
        return gate.settle_delivery(
            status="done",
            job=JOB,
            result=result,
            env=self.ENFORCE if env is None else env,
            family_of=family,
            usage=usage,
        )

    def test_a_record_that_lacks_counts_is_filled_from_the_result(self):
        record = typed_record()
        self.assertIsNone(record["tokens_in"])
        out = self.settle({**legacy_result(), "tokens_in": 4321, "tokens_out": 210, "delivery_record": record})
        self.assertEqual((out.status, out.code), ("done", None))
        filled = out.result["delivery_record"]
        self.assertEqual((filled["tokens_in"], filled["tokens_out"]), (4321, 210))
        self.assertIsNone(record["tokens_in"])  # the caller's record object is not mutated

    def test_a_record_that_has_counts_keeps_them_over_different_ones_in_the_result(self):
        record = typed_record(tokens_in=9000, tokens_out=800)
        out = self.settle({**legacy_result(), "tokens_in": 4321, "tokens_out": 210, "delivery_record": record})
        kept = out.result["delivery_record"]
        self.assertEqual((out.code, kept["tokens_in"], kept["tokens_out"]), (None, 9000, 800))

    def test_the_request_wins_over_both(self):
        record = typed_record(tokens_in=9000, tokens_out=800)
        out = self.settle(
            {**legacy_result(), "tokens_in": 4321, "tokens_out": 210, "delivery_record": record},
            usage={"tokens_in": 55, "tokens_out": 5},
        )
        won = out.result["delivery_record"]
        self.assertEqual((won["tokens_in"], won["tokens_out"]), (55, 5))

    def test_a_known_cost_in_the_result_fills_a_record_without_one(self):
        out = self.settle({**legacy_result(), "cost_usd": 0.31, "delivery_record": typed_record()})
        filled = out.result["delivery_record"]
        self.assertEqual((filled["cost_usd"], filled["cost_estimated"]), (0.31, False))
        self.assertEqual(out.code, None)

    def test_warn_persists_nothing_of_the_usage_merge(self):
        """warn returns before the merge: the result that would be stored is the caller's, byte for byte."""
        import json as _json

        for result, usage in (
            ({**legacy_result(), "tokens_in": 4321, "tokens_out": 210, "delivery_record": typed_record()}, None),
            ({**legacy_result(), "tokens_in": 4321, "delivery_record": typed_record()}, {"tokens_in": 55}),
            ({**legacy_result(), "tokens_in": 4321, "cost_usd": 0.5}, {"tokens_in": 55, "tokens_out": 6}),
        ):
            before = _json.dumps(result, sort_keys=True)
            with mock.patch.object(dr, "with_usage", side_effect=AssertionError("usage merge ran in warn")):
                out = self.settle(result, usage=usage, env={})
            self.assertIs(out.result, result)
            self.assertEqual(_json.dumps(out.result, sort_keys=True), before)
            self.assertIsNone(out.code)


class UsageFillWarnBusTests(_BusCase):
    MODE = "warn"

    async def test_the_row_stored_in_warn_is_the_same_with_and_without_the_usage_merge(self):
        async def stored(description):
            jid = await self._claimed(description=description)
            body = {**legacy_result(), "tokens_in": 4321, "tokens_out": 210, "delivery_record": typed_record()}
            r = await self.client.patch(
                f"/v1/jobs/{jid}",
                json={
                    "status": "done",
                    "claimed_by": self.worker,
                    "claimed_model": "qwen38",
                    "result": body,
                    "tokens_in": 55,
                    "tokens_out": 5,
                },
            )
            self.assertEqual(r.status_code, 200, r.text)
            return (await self._row(jid))["result"]

        with_merge_code = await stored("warn, merge code present")
        with mock.patch.object(dr, "with_usage", side_effect=AssertionError("usage merge ran in warn")):
            without = await stored("warn, merge code unreachable")
        with mock.patch.dict(os.environ, {gate.MODE_ENV: "off"}):
            off = await stored("gate off")
        self.assertEqual(with_merge_code, without)
        self.assertEqual(with_merge_code, off)
        self.assertIsNone(with_merge_code["delivery_record"]["tokens_in"])  # the worker's record, untouched


class UsageFieldsShapeTests(unittest.TestCase):
    def test_a_usage_parser_that_omits_a_key_never_breaks_a_done(self):
        """The gate reads the parsed request usage with .get: a parser answer missing a key is no usage."""
        stored = {**legacy_result(), "delivery_record": typed_record(tokens_in=9000, tokens_out=800)}
        reported = {"tokens_in": 1, "tokens_out": 2}
        real = dr.usage_fields
        for partial in ({}, {"tokens_in": 12}, {"cost_usd": None}, None, "not a dict"):

            def parser(source, partial=partial):
                # only the gate's own parse of the request usage is stubbed
                return partial if source is reported else real(source)

            with mock.patch.object(dr, "usage_fields", side_effect=parser):
                out = gate.settle_delivery(
                    status="done",
                    job=JOB,
                    result=stored,
                    env={gate.MODE_ENV: "enforce"},
                    family_of=family,
                    usage=reported,
                )
            self.assertEqual((out.status, out.refused), ("done", False), partial)
            record = out.result["delivery_record"]
            self.assertEqual(record["tokens_out"], 800)
            self.assertEqual(record["tokens_in"], 12 if partial == {"tokens_in": 12} else 9000)
