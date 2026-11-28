"""Codex _worker() registers its served ladder so bus pins are honoured (2026-11-21).

Live incident: jobs submitted as build:codex with preferred_models
["gpt-6.2-sol"] or ["gpt-6.1-terra"] ran on gpt-6-luna while the bus warned
'preferred_model_not_served ... the _worker() ladder picks the model'. The
Codex _worker() is configured to dispatch on all three ladder rungs, but it
registered only its single host default, so the bus admitted the pin as
unserved and the claim path resolved to the default.

What this locks in:

* ``registered_models()`` lists the ladder (luna, terra, sol, legacy sol)
  plus the host default, and NEVER the authorization-gated Astra rungs;
* the bus submit path sees those rungs as served by the _worker(), so each of
  the three pins is admitted with no warning (unit level, against the pure
  admission module);
* the _worker() claim path records the model that actually ran in
  ``claimed_model`` (via ``_claim_provenance``) and in the result's
  ``models.author`` -- even for a run that never reaches delivery review.
"""

import importlib.util
import os
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

os.environ.setdefault("WORKER_KIND", "codex")

_DEPLOY = Path(__file__).resolve().parent.parent / "deploy"
LUNA = "gpt-6-luna"
TERRA = "gpt-6.1-terra"
SOL = "gpt-6.2-sol"
ASTRA = "gpt-6.2-astra"


def _import_worker():
    """Load deploy/hive_worker.py with the same import stubs the other codex
    _worker() tests use, so the real _worker() code is exercised."""
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    budget.from_text = lambda _text: None
    budget.message_line = lambda _text: ""
    budget.iso_utc = lambda _ts: ""
    budget.summary = lambda _detected: ""
    budget.reset_at = lambda _period, now=None: None
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    sys.modules.setdefault("hive_budget", budget)
    sys.modules.setdefault("provenance", provenance)
    stubs = {
        "codex_delivery": {
            "fleet_git_env": lambda _url, env=None: dict(env or {}),
            "argonas_login_check": lambda *a, **k: (True, ""),
            "exclude_build_output": lambda *a, **k: None,
            "deliver_codex_edits": lambda *a, **k: {"status": "skipped"},
        },
        "llm_roles": {
            "is_role_id": lambda _n: False,
            "backing_model": lambda _n: None,
            "family": lambda _n: "",
        },
        "push_policy": {
            "argonas_url_for_slug": lambda slug: f"ssh://test/{slug}.git",
            "ARGONAS_USER": "test",
            "ARGONAS_HOST": "test",
            "ARGONAS_GIT_ROOT": "/",
            "resolve_private_clone_url": lambda url: url,
            "push_refusal_reason": lambda _u: "",
            "is_url_equivalent": lambda _a, _b: True,
            "redact_remote_url": lambda url: url,
            "is_https_remote": lambda _u: False,
            "is_public_forge_url": lambda _u: False,
            "canonical_argonas_url": lambda url: url,
            "non_private_remotes": lambda *a, **k: [],
        },
        "review_evidence": {
            "zeroclaw_problem": lambda *a, **k: "",
            "payload_from_text": lambda *a, **k: None,
            "build_evidence": lambda *a, **k: {},
            "models_record": lambda author, _ev: {"author": author, "reviewers": []},
            "unverified_reason": lambda *a, **k: "",
            "family_of": lambda _m: "",
        },
        "review_queue": {
            "load_roster": lambda: {},
            "review_verdict_ref": lambda _h, _j: "",
            "review_verdict_paths": lambda _h, _j: [],
            "pick_reviewers": lambda *a, **k: [],
            "has_structured_verdict": lambda *a, **k: False,
            "make_review_state": lambda *a, **k: {},
            "awaiting_review_status": lambda *a, **k: "",
            "backoff_seconds": lambda *_a: 0,
        },
        "review_record": {"apply": lambda *a, **k: None},
    }
    for name, members in stubs.items():
        module = types.ModuleType("hive." + name)
        for key, value in members.items():
            setattr(module, key, value)
        sys.modules.setdefault("hive." + name, module)
    module = sys.modules.get("hive_worker")
    if module is None:
        spec = importlib.util.spec_from_file_location("hive_worker", _DEPLOY / "hive_worker.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules["hive_worker"] = module
        spec.loader.exec_module(module)
    return module


def _worker():
    """Import (once) the shipped _worker(); used lazily so the stubs are present
    only during the import, and never leak into the suite-wide fixtures."""
    global _WORKER
    if _WORKER is None:
        _WORKER = _import_worker()
    return _WORKER


_WORKER = None


class RegistrationTests(unittest.TestCase):
    """The _worker() advertises every ladder rung it can dispatch on."""

    def test_registration_lists_the_three_ladder_rungs_plus_default(self):
        reg = _worker().registered_models()
        self.assertEqual(reg["model"], _worker().CODEX_MODEL)
        for rung in (LUNA, TERRA, SOL):
            self.assertIn(rung, reg["models"], f"{rung} must be registered as served")

    def test_astra_is_never_registered_as_served(self):
        reg = _worker().registered_models()
        for name in (ASTRA, "gpt-6-astra"):
            self.assertNotIn(name, reg["models"])
        self.assertNotIn(ASTRA, reg["model"])

    def test_host_default_always_included_even_when_not_a_ladder_rung(self):
        with mock.patch.object(_worker(), "CODEX_MODEL", "gpt-9-custom"):
            reg = _worker().registered_models()
        self.assertEqual(reg["model"], "gpt-9-custom")
        self.assertIn("gpt-9-custom", reg["models"])
        for rung in (LUNA, TERRA, SOL):
            self.assertIn(rung, reg["models"])


class ResolveCodexModelTests(unittest.TestCase):
    """The worker's per-job resolver honours pins, refuses astra without
    authorization, and falls back to the ladder default only when no
    preference is given (task requirements 2, 3 and 4).

    ``resolve_codex_model`` is the single source of truth for which model a
    build:codex job runs on; testing it directly proves the claim path and
    the result record stay consistent with the resolved rung.
    """

    def _resolve(self, job):
        return _worker().resolve_codex_model(job)

    def test_each_ladder_pin_is_honoured(self):
        for rung in (LUNA, TERRA, SOL):
            self.assertEqual(
                self._resolve({"preferred_models": [rung]}),
                rung,
                f"{rung} must run exactly as named",
            )

    def test_no_preference_gives_the_ladder_default(self):
        w = _worker()
        self.assertEqual(self._resolve({}), w.CODEX_MODEL)
        # A non-gpt-* preference is ignored: the resolver still falls back.
        self.assertEqual(self._resolve({"preferred_models": ["claude-opus"]}), w.CODEX_MODEL)

    def test_astra_is_never_the_ladder_default(self):
        w = _worker()
        self.assertNotEqual(w.CODEX_MODEL, ASTRA)
        # Even with no preference, astra can never be selected.
        self.assertNotEqual(self._resolve({}), ASTRA)

    def test_astra_refused_without_authorization(self):
        with self.assertRaises(_worker().CodexModelError):
            self._resolve({"preferred_models": [ASTRA]})

    def test_astra_allowed_with_explicit_authorization(self):
        self.assertEqual(
            self._resolve(
                {"preferred_models": [ASTRA], "codex_model_authorization": ASTRA}
            ),
            ASTRA,
        )

    def test_legacy_astra_refused_without_authorization(self):
        legacy = "gpt-6-astra"
        with self.assertRaises(_worker().CodexModelError):
            self._resolve({"preferred_models": [legacy]})

    def test_legacy_astra_allowed_with_authorization(self):
        legacy = "gpt-6-astra"
        self.assertEqual(
            self._resolve(
                {"preferred_models": [legacy], "codex_model_authorization": legacy}
            ),
            legacy,
        )

    def test_unknown_gpt_model_rejected_not_substituted(self):
        with self.assertRaises(_worker().CodexModelError):
            self._resolve({"preferred_models": ["gpt-6.0-unknown"]})

    def test_first_gpt_pref_in_ranked_list_wins(self):
        # preferred_models is ranked: the first gpt-* entry is the pin.
        self.assertEqual(
            self._resolve({"preferred_models": ["claude-opus", TERRA, LUNA]}),
            TERRA,
        )


class BusAdmissionUnitTests(unittest.TestCase):
    """The pure bus admission module must see the ladder as served.

    This is the direct check for the observed bus warning: when a codex
    _worker() is registered with its full ladder, submitting a job pinned to
    terra or sol produces NO 'preferred_model_not_served' warning.
    """

    def setUp(self):
        from hive.bus.domain import model_admission

        self.mod = model_admission

    def _agent(self, models):
        """Shape of the registration the bus reads back: host default plus list."""
        return {"model": models[0] if models else "", "provider": "local", "models": list(models)}

    def test_each_ladder_pin_is_served_and_warns_nothing(self):
        agents = [self._agent([LUNA, TERRA, SOL, "gpt-6-sol"])]
        served = self.mod.served_model_names(agents)
        for pin in (LUNA, TERRA, SOL):
            self.assertIn(pin, served, f"{pin} must be in the served set")
            warnings = self.mod.admission_warnings([pin], served)
            self.assertEqual(
                warnings,
                [],
                f"submitting {pin} with a codex _worker() registered must warn nothing, got {warnings}",
            )

    def test_legacy_sol_pin_also_served(self):
        agents = [self._agent([LUNA, TERRA, SOL, "gpt-6-sol"])]
        served = self.mod.served_model_names(agents)
        self.assertIn("gpt-6-sol", served)
        self.assertEqual(self.mod.admission_warnings(["gpt-6-sol"], served), [])

    def test_unregistered_pin_still_warns(self):
        served = self.mod.served_model_names([])
        warnings = self.mod.admission_warnings([TERRA], served)
        self.assertTrue(any("preferred_model_not_served" in w for w in warnings))

    def test_non_listed_models_field_still_counts_single_model(self):
        # Backward compatibility: workers that send no list keep working.
        agents = [{"model": "qwen38", "provider": "local"}]
        served = self.mod.served_model_names(agents)
        self.assertIn("qwen38", served)
        self.assertEqual(self.mod.admission_warnings(["qwen38"], served), [])


class ClaimProvenanceTests(unittest.TestCase):
    """The claim path records the model that ran, not the registration default."""

    def test_claim_provenance_carries_the_resolved_codex_model(self):
        _worker()._current_job_id = "test-job"
        _worker()._current_provenance.update(
            {
                "model": SOL,
                "provider": "codex",
                "cost_tier": None,
                "runtime": "codex",
                "provenance_source": "ladder_pin",
            }
        )
        try:
            provenance = _worker()._claim_provenance("test-job")
        finally:
            _worker()._current_job_id = None
            _worker()._current_provenance.clear()
        self.assertEqual(provenance["claimed_model"], SOL)
        self.assertEqual(provenance["claimed_provider"], "codex")
        self.assertEqual(provenance["claimed_runtime"], "codex")
        self.assertEqual(provenance["claimed_provenance_source"], "ladder_pin")

    def test_other_job_id_never_carries_this_jobs_model(self):
        _worker()._current_job_id = "test-job"
        _worker()._current_provenance.update({"model": SOL, "provider": "codex"})
        try:
            self.assertEqual(_worker()._claim_provenance("another-job"), {})
        finally:
            _worker()._current_job_id = None
            _worker()._current_provenance.clear()

    def test_patch_job_body_carries_no_worker_internal_source(self):
        """Every renewal/terminal PATCH (claimed/running/done/failed) sends only
        the JobUpdate-serializable provenance fields; claimed_provenance_source
        is worker-internal and must not ride the body (the bus would drop it)."""
        worker = _worker()
        worker._current_job_id = "test-job"
        worker._current_provenance.update(
            {
                "model": SOL,
                "provider": "codex",
                "cost_tier": None,
                "runtime": "codex",
                "provenance_source": "ladder_pin",
            }
        )
        seen = {}

        def fake_http(method, path, body=None, timeout=15):
            seen["method"] = method
            seen["path"] = path
            seen["body"] = body
            return 200, {}

        try:
            with mock.patch.object(worker, "_http", side_effect=fake_http):
                for status in ("claimed", "running", "done", "needs-review", "failed"):
                    seen.clear()
                    worker.patch_job("test-job", status, {"ok": True})
                    self.assertEqual(seen["path"], "/v1/jobs/test-job")
                    body = seen["body"]
                    self.assertEqual(body["claimed_model"], SOL)
                    self.assertEqual(body["claimed_provider"], "codex")
                    self.assertEqual(body["claimed_runtime"], "codex")
                    self.assertNotIn("claimed_provenance_source", body)
        finally:
            worker._current_job_id = None
            worker._current_provenance.clear()


class JobRunClaimTests(unittest.TestCase):
    """Drive the real job path and inspect the claimed_model/result recording."""

    JOB_ID = "01a1bbbb-cccc-4ddd-8eee-0123456789ab"

    def setUp(self):
        import tempfile

        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        remote = tmp / "remote.git"
        repo = tmp / "repo"
        import subprocess

        subprocess.run(["git", "init", "--bare", "--initial-branch=main", str(remote)], check=True, capture_output=True)
        subprocess.run(["git", "clone", str(remote), str(repo)], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "Test"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True, capture_output=True)
        (repo / "base.txt").write_text("base\n")
        subprocess.run(["git", "-C", str(repo), "add", "base.txt"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "base"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "push", "origin", "main"], check=True, capture_output=True)
        self.remote = remote
        self.patch_bodies = []
        self.http_bodies = []
        self.argv_seen = []

    def tearDown(self):
        self._tmp.cleanup()
        _worker().WORKER_KIND = os.environ.get("WORKER_KIND", "").strip().lower()

    def drive(self, job):
        import subprocess

        class _Proc:
            returncode = 1
            stdout = "codex: fake run\n"

            def communicate(self, timeout=None):
                return self.stdout, ""

        def _fake_popen(args, **_kwargs):
            self.argv_seen.append(list(args))
            proc = _Proc()
            proc.args = list(args)
            return proc

        captured = {"http": [], "patch": []}
        real_http = getattr(_worker(), "_http")

        def _http(method, path, body=None, timeout=15):
            if method == "PATCH" and path and path.startswith("/v1/jobs/") and isinstance(body, dict):
                captured["http"].append(dict(body))
            return 200, {}

        def _codex_invocation(workdir, model, description=""):
            return ["codex", *_worker().codex_exec_args(workdir, model=model)]

        with mock.patch.multiple(
            _worker(),
            WORKER_KIND="codex",
            WORKSPACE_ROOT=self._tmp.name,
            _force_workspace_origin=lambda *a, **k: None,
            private_remote_failure=lambda *a, **k: None,
            resolve_repo_url=lambda _job: str(self.remote),
            snapshot_protected_repos=lambda **_k: {},
            _find_driver=lambda _name: "/usr/bin/codex",
            _run_clone=lambda *_a, **_k: None,
            configure_git_identity=lambda *_a, **_k: None,
            _job_check_output=lambda *_a, **_k: "fake-head-sha",
            _probe_remote_branch=lambda *_a, **_k: "present",
            install_attribution_hook=lambda *a, **k: None,
            enforce_attribution=lambda *a, **k: {"status": "clean"},
            finalize_uncommitted_work=lambda *a, **k: {"status": "skipped"},
            codex_invocation=_codex_invocation,
            patch_job=lambda jid, status, result: captured["patch"].append((jid, status, result)),
            _http=_http,
            subprocess=_Shim(_fake_popen, subprocess),
        ):
            _worker().run_job({"id": self.JOB_ID, "kind": "fix", "description": "do it", "head_branch": "main", **job})
        claimed = [b for b in captured["http"] if b.get("status") == "claimed"]
        result_patch = captured["patch"][-1][2] if captured["patch"] else {}
        return claimed, result_patch


class _Shim:
    def __init__(self, popen, real):
        self.Popen = popen
        for name in ("run", "check_output", "SubprocessError", "TimeoutExpired", "CalledProcessError", "STDOUT", "PIPE", "DEVNULL"):
            setattr(self, name, getattr(real, name))


if __name__ == "__main__":
    unittest.main()


# ── The claim path records the pinned model, not the registration default ──


def _assert_models_equal(a, b):
    return unittest.TestCase().assertEqual(a, b)


def test_claimed_model_records_the_pin_not_the_default():
    runner = JobRunClaimTests()
    runner.setUp()
    try:
        claimed, result = runner.drive({"preferred_models": [TERRA]})
        tc = unittest.TestCase()
        tc.assertEqual(len(claimed), 1, "the claim PATCH must be sent")
        tc.assertEqual(claimed[0]["claimed_model"], TERRA)
        tc.assertNotEqual(claimed[0].get("claimed_model"), LUNA)
        tc.assertEqual((result.get("models") or {}).get("author"), TERRA)
    finally:
        runner.tearDown()


def test_claimed_model_records_sol():
    runner = JobRunClaimTests()
    runner.setUp()
    try:
        claimed, result = runner.drive({"preferred_models": [SOL]})
        tc = unittest.TestCase()
        tc.assertEqual(claimed[0]["claimed_model"], SOL)
        tc.assertEqual((result.get("models") or {}).get("author"), SOL)
    finally:
        runner.tearDown()


def test_claimed_model_records_host_default_when_unnamed():
    runner = JobRunClaimTests()
    runner.setUp()
    try:
        with mock.patch.object(_worker(), "CODEX_MODEL", LUNA):
            claimed, result = runner.drive({})
        tc = unittest.TestCase()
        tc.assertEqual(claimed[0]["claimed_model"], LUNA)
        tc.assertEqual((result.get("models") or {}).get("author"), LUNA)
    finally:
        runner.tearDown()


def test_result_models_present_even_without_delivery_review():
    """The result always carries the run model (requirement 4).

    The fake driver never delivers, so there is no delivery/review payload;
    the result still names the model via models.author.
    """
    runner = JobRunClaimTests()
    runner.setUp()
    try:
        _claimed, result = runner.drive({"preferred_models": [SOL]})
        tc = unittest.TestCase()
        tc.assertIn("models", result, "the result must record the model that ran")
        tc.assertEqual(result["models"]["author"], SOL)
    finally:
        runner.tearDown()
