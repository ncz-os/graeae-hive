"""One Codex worker runs whichever gpt model the job names (2026-11-01).

Operator 2026-11-01: "Codex should be able to run 6.1 Luna, Terra, sol as
dispatched." A Codex worker used to be pinned to its ``CODEX_MODEL`` and any
job naming a different ``gpt-*`` model died with ``codex_model_mismatch`` (the
gpt-6-sol job failed: wanted=gpt-6-sol host=gpt-6-luna).

The per-job resolver keeps the loud-failure guarantee while letting the three
ladder rungs run on ONE worker:

* the job's first ``gpt-*`` entry in ``preferred_models`` is the model asked
  for (``openai/`` prefix stripped, case-insensitive);
* ``gpt-6-luna`` / ``gpt-6.1-terra`` / ``gpt-6.2-sol`` are the allowed set;
* ``gpt-6.2-astra`` only when the job carries
  ``codex_model_authorization == "gpt-6.2-astra"``;
* any other ``gpt-*`` name fails loudly with ``unknown_codex_model`` -- never
  a silent substitution, never a fallback to the host default;
* a job naming no ``gpt-*`` model uses ``CODEX_MODEL`` exactly as before.
"""

import importlib
import importlib.util
import os
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

# setdefault, never assignment: this module is imported before other test
# modules that pin their own WORKER_KIND, and overwriting the process env
# made their jobs run on a codex worker (cross-module leakage, 2026-11-01).
os.environ.setdefault("WORKER_KIND", "codex")

# The worker under test is the one this repository SHIPS (deploy/hive_worker.py).
# It is loaded as `hive_worker` so Path(worker.__file__) resolves against the
# deploy directory, exactly as the deployed copy does.
_DEPLOY = Path(__file__).resolve().parent.parent / "deploy"


def _import_worker():
    """Import deploy/hive_worker.py as ``hive_worker``.

    Only the two deployed sidecars this checkout does not ship (hive_budget,
    provenance) are stubbed, and only for the import. Everything these tests
    exercise -- the resolver, the argv builder, the job path, the heartbeat --
    is the repository's own code.
    """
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
    # Two sidecars this tree does not carry are stubbed for the import only:
    # the codex DELIVERY half is not under test here (its own module,
    # tests/test_codex_worker_delivery.py, owns it) and is never invoked by
    # these tests; the worker only needs the modules to exist.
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


worker = _import_worker()

# The stubs above are for THIS module's import of the worker. Other test modules
# (and the suite-wide doctor fixture) import the real sidecars, so they are never
# left in sys.modules once this module has been collected.
for _name in (
    "hive_budget",
    "provenance",
    "hive.codex_delivery",
    "hive.llm_roles",
    "hive.push_policy",
    "hive.review_evidence",
    "hive.review_queue",
    "hive.review_record",
):
    if sys.modules.get(_name) is not None and getattr(sys.modules[_name], "__file__", None) is None:
        sys.modules.pop(_name, None)

LUNA = "gpt-6-luna"
TERRA = "gpt-6.1-terra"
SOL = "gpt-6.2-sol"
ASTRA = "gpt-6.2-astra"


class AllowedSetTests(unittest.TestCase):
    def test_allowed_set_is_the_three_ladder_rungs(self):
        self.assertEqual(tuple(worker.CODEX_ALLOWED_MODELS), (LUNA, TERRA, SOL, "gpt-6-sol"))

    def test_authorization_model_is_astra(self):
        self.assertEqual(worker.CODEX_AUTHORIZATION_MODEL, ASTRA)

    def test_default_model_is_still_gpt6_luna(self):
        self.assertEqual(worker.CODEX_MODEL, os.environ.get("CODEX_MODEL", LUNA))


class ResolverTests(unittest.TestCase):
    def resolve(self, job):
        return worker.resolve_codex_model(job)

    def test_each_allowed_model_is_resolved(self):
        for model in (LUNA, TERRA, SOL):
            with self.subTest(model=model):
                self.assertEqual(self.resolve({"preferred_models": [model]}), model)

    def test_unnamed_job_uses_host_default(self):
        with mock.patch.object(worker, "CODEX_MODEL", TERRA):
            self.assertEqual(self.resolve({}), TERRA)
            self.assertEqual(self.resolve({"preferred_models": []}), TERRA)
            self.assertEqual(self.resolve({"preferred_models": None}), TERRA)

    def test_job_naming_only_non_gpt_models_uses_host_default(self):
        with mock.patch.object(worker, "CODEX_MODEL", LUNA):
            for models in (
                ["deepseek-flash"],
                ["qwen38", "nvidia/nemotron-3-ultra-550b-a55b"],
                "deepseek-flash",
            ):
                with self.subTest(models=models):
                    self.assertEqual(self.resolve({"preferred_models": models}), LUNA)

    def test_first_gpt_entry_wins_mixed_list_order(self):
        job = {"preferred_models": ["deepseek-flash", "qwen38", SOL, TERRA]}
        self.assertEqual(self.resolve(job), SOL)
        # Order matters the other way too.
        job = {"preferred_models": ["qwen38", TERRA, SOL, LUNA]}
        self.assertEqual(self.resolve(job), TERRA)

    def test_uppercase_and_prefix_forms(self):
        for raw in ("GPT-6.2-SOL", "openai/gpt-6.2-sol", "OpenAI/GPT-6.1-Terra"):
            with self.subTest(raw=raw):
                want = TERRA if "terra" in raw.lower() else SOL
                self.assertEqual(self.resolve({"preferred_models": [raw]}), want)

    def test_whitespace_is_tolerated(self):
        self.assertEqual(self.resolve({"preferred_models": ["  openai/GPT-6.2-SOL  "]}), SOL)

    def test_astra_refused_without_authorization(self):
        with self.assertRaises(worker.CodexModelError) as ctx:
            self.resolve({"preferred_models": [ASTRA]})
        self.assertEqual(ctx.exception.error, "unknown_codex_model")
        self.assertEqual(ctx.exception.model, ASTRA)

    def test_astra_allowed_with_matching_authorization(self):
        job = {"preferred_models": [ASTRA], "codex_model_authorization": ASTRA}
        self.assertEqual(self.resolve(job), ASTRA)

    def test_astra_authorization_is_case_and_prefix_insensitive(self):
        job = {
            "preferred_models": ["openai/GPT-6.2-ASTRA"],
            "codex_model_authorization": "GPT-6.2-ASTRA",
        }
        self.assertEqual(self.resolve(job), ASTRA)

    def test_astra_authorization_for_another_model_does_not_unlock_it(self):
        job = {"preferred_models": [ASTRA], "codex_model_authorization": SOL}
        with self.assertRaises(worker.CodexModelError):
            self.resolve(job)

    def test_unknown_gpt_model_fails_loudly(self):
        for name in ("gpt-6-pulsar", "gpt-5.3-codex-spark", "gpt-4o"):
            with self.subTest(name=name):
                with self.assertRaises(worker.CodexModelError) as ctx:
                    self.resolve({"preferred_models": ["deepseek-flash", name]})
                self.assertEqual(ctx.exception.error, "unknown_codex_model")
                self.assertEqual(ctx.exception.model, name)

    def test_unknown_model_never_falls_back_to_host_default(self):
        with (
            mock.patch.object(worker, "CODEX_MODEL", LUNA),
            self.assertRaises(worker.CodexModelError),
        ):
            self.resolve({"preferred_models": ["gpt-6-pulsar", LUNA]})

    def test_bad_preferred_models_shape_is_the_default(self):
        with mock.patch.object(worker, "CODEX_MODEL", LUNA):
            for models in (42, {"a": 1}, [None, 7]):
                with self.subTest(models=models):
                    self.assertEqual(self.resolve({"preferred_models": models}), LUNA)


class ExecArgsTests(unittest.TestCase):
    def test_model_flag_carries_the_resolved_model(self):
        args = worker.codex_exec_args("/ws/job", model=SOL)
        self.assertEqual(args[args.index("-m") + 1], SOL)

    def test_model_flag_defaults_to_host_model(self):
        args = worker.codex_exec_args("/ws/job")
        self.assertEqual(args[args.index("-m") + 1], worker.CODEX_MODEL)


FAKE_CODEX = """\
#!{python}
import json, os, sys
with open(os.environ["FAKE_CODEX_RECORD"], "w", encoding="utf-8") as fh:
    json.dump(sys.argv[1:], fh)
print("fake codex ran")
sys.exit(0)
"""


class InvocationTests(unittest.TestCase):
    """The resolved model reaches the exact argv the worker hands to Popen.

    The worker builds the command with its own codex_invocation and
    codex_exec_args; nothing about the model plumbing is stubbed here and no
    driver process is started.
    """

    def invocation(self, job):
        return worker.codex_invocation("/ws/job", worker.resolve_codex_model(job), description="do the thing")

    def test_model_flag_reaches_the_argument_vector(self):
        for job, want in (
            ({"preferred_models": ["deepseek-flash", TERRA]}, TERRA),
            ({"preferred_models": ["qwen38", SOL]}, SOL),
            ({}, worker.CODEX_MODEL),
            (
                {"preferred_models": [ASTRA], "codex_model_authorization": ASTRA},
                ASTRA,
            ),
        ):
            with self.subTest(job=job):
                argv = self.invocation(job)
                self.assertIn("-m", argv)
                self.assertEqual(argv[argv.index("-m") + 1], want)

    def test_no_gpt_model_keeps_host_default_in_argc(self):
        with mock.patch.object(worker, "CODEX_MODEL", LUNA):
            argv = self.invocation({"preferred_models": ["deepseek-flash"]})
        self.assertEqual(argv[argv.index("-m") + 1], LUNA)

    def test_model_is_pinned_by_keyword_not_the_sandbox_slot(self):
        # codex_exec_args(workdir, sandbox) is positional: a model passed
        # positionally would land in the sandbox slot. The keyword call keeps
        # the sandbox on host policy and only the -m value per job.
        with mock.patch.object(worker, "CODEX_MODEL", LUNA):
            argv = self.invocation({"preferred_models": [SOL]})
        self.assertEqual(argv[argv.index("--sandbox") + 1], worker.resolve_codex_sandbox())
        self.assertEqual(argv[argv.index("-m") + 1], SOL)

    def test_codex_invocation_binds_the_model_to_the_model_parameter(self):
        # Assert the CALL FORM, not just the resulting argv: codex_invocation
        # must hand codex_exec_args the model as the ``model`` parameter and
        # must not pass a second positional (which is ``sandbox``). A spy sees
        # exactly how the arguments were bound.
        seen = {}

        def spy(workdir, *args, **kwargs):
            seen["args"] = args
            seen["kwargs"] = kwargs
            return ["exec", "-m", kwargs.get("model", "")]

        with mock.patch.object(worker, "codex_exec_args", side_effect=spy):
            worker.codex_invocation("/ws/job", SOL, description="do the thing")
        # No positional argument may follow workdir: the sandbox slot stays on
        # host policy rather than receiving the model.
        self.assertEqual(seen["args"], ())
        self.assertEqual(seen["kwargs"].get("model"), SOL)


def _run(*args):
    import subprocess

    return subprocess.run(list(args), check=True, capture_output=True, text=True)


def _git(repo, *args, check=True):
    import subprocess

    return subprocess.run(["git", "-C", str(repo), *args], check=check, capture_output=True, text=True)


JOB_ID = "01a1aaaa-bbbb-4ccc-8ddd-0123456789ab"


class _SubprocessShim:
    """subprocess with Popen replaced; everything else is the real module.

    The worker spawns the driver through Popen, so replacing `run` alone let
    the real codex process start.
    """

    def __init__(self, popen, real):
        self.Popen = popen
        for name in (
            "run",
            "check_output",
            "SubprocessError",
            "TimeoutExpired",
            "CalledProcessError",
            "STDOUT",
            "PIPE",
            "DEVNULL",
        ):
            setattr(self, name, getattr(real, name))


class JobRunTests(unittest.TestCase):
    """Drive the real job path: what runs, what the row records."""

    def setUp(self):
        import tempfile

        self.kind = "codex"
        self._tmp = tempfile.TemporaryDirectory()
        tmp = Path(self._tmp.name)
        self.tmp = tmp
        remote = tmp / "remote.git"
        repo = tmp / "repo"
        _run("git", "init", "--bare", "--initial-branch=main", str(remote))
        _run("git", "clone", str(remote), str(repo))
        _git(repo, "config", "user.name", "Test")
        _git(repo, "config", "user.email", "test@example.com")
        (repo / "base.txt").write_text("base\n")
        _git(repo, "add", "base.txt")
        _git(repo, "commit", "-m", "base")
        _git(repo, "push", "origin", "main")
        self.remote = remote
        self.argv_seen = []
        self.patches = []

    def tearDown(self):
        self._tmp.cleanup()
        # mock.patch.multiple restores in LIFO order and worker.WORKER_KIND is
        # re-read by other modules' fixtures; restore it explicitly so this
        # module can never leave a codex worker behind (2026-11-01).
        worker.WORKER_KIND = os.environ.get("WORKER_KIND", "").strip().lower()

    def drive(self, job, **kwargs):
        """Run _run_job_inner for ``job``; returns (status, result, argv).

        With ``real_invocation=True`` the worker's OWN codex_invocation (and so
        codex_exec_args) builds the argv -- nothing about the model plumbing is
        stubbed.
        """
        import subprocess

        class _Proc:
            returncode = kwargs.get("exit_code", 1)
            stdout = "codex: fake run\n"

            def communicate(self, timeout=None):
                return self.stdout, ""

        argv_seen = self.argv_seen

        def _fake_popen(args, **_kwargs):
            # The argv is the invocation the worker would spawn; the real
            # subprocess is never started (the run is recorded only).
            argv_seen.append(list(args))
            return _Proc()

        def _codex_invocation(workdir, model, description=""):
            return ["codex", *worker.codex_exec_args(workdir, model=model)]

        with mock.patch.multiple(
            worker,
            WORKER_KIND=self.kind,
            WORKSPACE_ROOT=str(self.tmp),
            _force_workspace_origin=lambda *a, **k: None,
            private_remote_failure=lambda *a, **k: None,
            resolve_repo_url=lambda _job: str(self.remote),
            snapshot_protected_repos=lambda **_k: {},
            _find_driver=lambda _name: "/usr/bin/codex",
            **({} if kwargs.get("real_invocation") else {"codex_invocation": _codex_invocation}),
            _probe_remote_branch=lambda *_a, **_k: "present",
            install_attribution_hook=lambda *a, **k: None,
            enforce_attribution=lambda *a, **k: {"status": "clean"},
            finalize_uncommitted_work=lambda *a, **k: {"status": "skipped"},
            patch_job=lambda jid, status, result: self.patches.append((jid, status, result)),
            _http=lambda method, path, body=None, timeout=15: (200, {}),
            subprocess=_SubprocessShim(_fake_popen, subprocess),
        ):
            worker._run_job_inner(
                {
                    "id": JOB_ID,
                    "kind": "fix",
                    "description": "do the thing",
                    "head_branch": "main",
                    **job,
                }
            )
        self.assertEqual(len(self.patches), 1, self.patches)
        _jid, status, result = self.patches[0]
        argv = self.argv_seen[-1] if self.argv_seen else []
        return status, result, argv

    def invocation(self, argv):
        """The argv the worker handed to the driver process."""
        return list(argv or ())

    def test_sol_job_runs_sol_and_records_it(self):
        status, result, argv = self.drive({"preferred_models": ["gpt-6.2-sol"]})
        self.assertEqual(status, "failed")  # the fake driver commits nothing
        cmd = self.invocation(argv)
        self.assertEqual(cmd[cmd.index("-m") + 1], SOL)
        self.assertEqual((result.get("models") or {}).get("author"), SOL)

    def test_sol_job_argv_is_built_by_the_worker_itself(self):
        """No codex_invocation stub: the real -m <model> reaches Popen."""
        _status, result, argv = self.drive({"preferred_models": ["openai/GPT-6.2-SOL"]}, real_invocation=True)
        self.assertEqual(argv[argv.index("-m") + 1], SOL)
        self.assertEqual(argv[0], "/usr/bin/codex")
        self.assertEqual((result.get("models") or {}).get("author"), SOL)

    def test_terra_job_runs_terra(self):
        _status, result, argv = self.drive({"preferred_models": ["deepseek-flash", "gpt-6.1-terra"]})
        cmd = self.invocation(argv)
        self.assertEqual(cmd[cmd.index("-m") + 1], TERRA)
        self.assertEqual((result.get("models") or {}).get("author"), TERRA)

    def test_unnamed_job_runs_and_records_host_default(self):
        with mock.patch.object(worker, "CODEX_MODEL", LUNA):
            _status, result, argv = self.drive({"preferred_models": ["deepseek-flash"]})
        cmd = self.invocation(argv)
        self.assertEqual(cmd[cmd.index("-m") + 1], LUNA)
        self.assertEqual((result.get("models") or {}).get("author"), LUNA)

    def test_unknown_model_fails_loudly_without_running(self):
        status, result, _argv = self.drive({"preferred_models": ["gpt-6-pulsar"]})
        self.assertEqual(status, "failed")
        self.assertEqual(result.get("error"), "unknown_codex_model")
        self.assertEqual(result.get("wanted_model"), "gpt-6-pulsar")
        self.assertEqual(self.argv_seen, [])

    def test_astra_without_authorization_fails_loudly(self):
        status, result, _argv = self.drive({"preferred_models": [ASTRA]})
        self.assertEqual(status, "failed")
        self.assertEqual(result.get("error"), "unknown_codex_model")
        self.assertIn("codex_model_authorization", str(result.get("error_detail")))
        self.assertEqual(self.argv_seen, [])

    def test_astra_with_authorization_runs(self):
        _status, result, argv = self.drive({"preferred_models": [ASTRA], "codex_model_authorization": ASTRA})
        cmd = self.invocation(argv)
        self.assertEqual(cmd[cmd.index("-m") + 1], ASTRA)
        self.assertEqual((result.get("models") or {}).get("author"), ASTRA)

    def test_refused_delivery_forwards_its_specific_failure_reason(self):
        # Regression (finding 5): _run_job_inner used to hardcode
        # failure_reason="codex_delivery_failed" on the not-delivered path,
        # overwriting the delivery's OWN specific reason (push_failed,
        # review_not_approved) before record_stranded_delivery ran, so neither
        # the row nor the stranded record named the real cause. A clean-exit
        # driver whose worker-owned delivery was refused must carry the
        # delivery's reason. FAILS on BASE (row said codex_delivery_failed).
        refused = {
            "delivered": False,
            "failure_reason": "review_not_approved",
            "error": "codex delivery not approved: review request_changes",
            "branch": "hv/task",
            "commit": {"status": "committed", "committed": True},
            "review": {"status": "ok", "verdict": "request_changes", "findings": [{"severity": "high"}]},
            "push": {"status": "push_failed", "pushed": False},
        }
        # Controlled completion evidence: a task branch, no new commits beyond the
        # baseline, clean tree, nothing remote-verified -- so the loop mapping is
        # needs-review (exit 0) and no integrity/attribution guard overrides the
        # delivery's own failure reason.
        evidence = {
            "base_sha": "b" * 40,
            "head_sha": "b" * 40,
            "workdir": str(self.tmp / "repo"),
            "commits": [],
            "files_changed": [],
            "worktree_clean": True,
            "tracked_worktree_clean": True,
            "untracked_files": [],
            "remote_verified": False,
            "branch": "hv/task",
        }
        with mock.patch.object(worker.codex_delivery, "deliver_codex_edits", return_value=refused), mock.patch.object(
            worker, "_on_task_branch", lambda *a, **k: (True, "hv/task")
        ), mock.patch.object(worker, "completion_evidence", lambda *a, **k: dict(evidence)):
            status, result, _argv = self.drive({"preferred_models": [LUNA]}, exit_code=0)
        self.assertEqual(status, "needs-review")
        self.assertEqual(result.get("failure_reason"), "review_not_approved")
        self.assertEqual((result.get("stranded_delivery") or {}).get("reason"), "review_not_approved")


class HeartbeatTests(unittest.TestCase):
    def test_current_model_rides_the_heartbeat(self):
        sent = []

        def _http(method, path, body=None, timeout=15):
            sent.append((method, path, body))
            return 200, {}

        sleeps = []

        def _sleep(secs):
            sleeps.append(secs)
            if len(sleeps) > 1:
                worker._running = False

        with mock.patch.multiple(
            worker,
            _http=_http,
            time=mock.MagicMock(
                sleep=_sleep,
                time=__import__("time").time,
                strftime=__import__("time").strftime,
            ),
            _urn="urn:agent:test",
            _current_job_id=JOB_ID,
            HEARTBEAT_INTERVAL=0,
            _claim_renewal_blocked_id=None,
        ):
            worker._set_current_model(SOL)
            worker._running = True
            worker.heartbeat_loop()
        heartbeats = [b for (m, p, b) in sent if p == "/v1/agents/heartbeat"]
        self.assertTrue(heartbeats, sent)
        self.assertEqual(heartbeats[0]["metadata"]["current_model"], SOL)

    def test_current_model_is_none_between_jobs(self):
        worker._set_current_model(None)
        self.assertIsNone(worker.current_model())


class DocsTests(unittest.TestCase):
    def test_doc_exists_and_names_the_allowed_set(self):
        doc = Path(worker.__file__).resolve().parent.parent / "docs" / "codex-per-job-model-20261101.md"
        self.assertTrue(doc.is_file(), doc)
        text = doc.read_text(encoding="utf-8")
        for needle in (LUNA, TERRA, SOL, ASTRA, "unknown_codex_model"):
            self.assertIn(needle, text)

    def test_worker_header_no_longer_claims_mismatch_failure(self):
        source = Path(worker.__file__).resolve().read_text(encoding="utf-8")
        header = source.split('"""', 2)[1]
        self.assertIn("per-job", header.lower())
        self.assertNotIn("fails with codex_model_mismatch", header)


if __name__ == "__main__":
    unittest.main()


def test_legacy_dispatch_and_version_specific_astra_grants():
    legacy_sol = "gpt-6-sol"
    legacy_astra = "gpt-6-astra"
    assert worker.resolve_codex_model({"preferred_models": [legacy_sol]}) == legacy_sol
    for model, other in ((ASTRA, legacy_astra), (legacy_astra, ASTRA)):
        job = {"preferred_models": [model], "codex_model_authorization": model}
        assert worker.resolve_codex_model(job) == model
        job["codex_model_authorization"] = other
        with unittest.TestCase().assertRaises(worker.CodexModelError):
            worker.resolve_codex_model(job)
