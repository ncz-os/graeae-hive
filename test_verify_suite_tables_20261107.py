"""The worker's verify table and the reference verifier must name the same repos.

``hive/workers/hive_verifier.SUITES`` is the reference table (the cp verifier and
the doctor's gates read it), and it states the invariant in its own comment:
*"The two tables must name the same suite."* The deployed worker keeps a third
copy -- ``_VERIFY_SUITES`` in ``deploy/hive_worker.py`` -- and that copy is the
one that actually answers a ``verify:`` job on every host.

Live 2026-11-07: two ``verify:`` children failed ``no_verify_suite``, one of them
for ``ncz-screensavers`` -- the repo the reference table had added on 2026-11-03
*after exactly this failure* (01a19873) -- because the worker's table was never
extended. The failure is invisible to the reference table's own tests, so this
pins the two together:

* a repo the reference verifies with a runner the worker has (python, rust) is a
  repo the worker can verify;
* the worker invents no repo the reference does not know;
* the argv it runs matches the reference's suite kind;
* the one remaining gap (a shell suite, which the worker has no runner for) is
  named explicitly, so adding another cannot slip through.
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent
WORKER_PATH = ROOT / "deploy" / "hive_worker.py"

#: How the worker runs each reference suite kind.
WORKER_RUNNER_MARKERS = {"python": "pytest", "rust": "cargo", "rust-check": "cargo", "shell": "bash"}

#: Repos the reference verifies with a suite the worker has no runner for.
#: Empty since cycle 180 gave the worker the reference's shell suite
#: (build/test-*.sh); a NEW kind in the reference still trips the gap test.
KNOWN_UNRUNNABLE: set[str] = set()


@pytest.fixture(scope="module")
def worker():
    """The worker in THIS checkout, loaded with the deployed-sidecar stubs.

    Same shape as ``test_terra_worker_delivery``: the sidecars ship with the
    host deployment, so the imports are stubbed; only the tables are read here.
    """
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    originals = {name: sys.modules.get(name) for name in ("hive_budget", "provenance")}
    sys.modules["hive_budget"] = budget
    sys.modules["provenance"] = provenance
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda *a, **kw: {}
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
        originals["hive." + name] = sys.modules.get("hive." + name)
        sys.modules["hive." + name] = module
    spec = importlib.util.spec_from_file_location("hive_worker_verify_table", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def _reference():
    from hive.workers import hive_verifier

    return dict(hive_verifier.SUITES)


def test_the_fixture_loads_the_worker_in_this_checkout(worker):
    assert Path(worker.__file__).resolve() == WORKER_PATH.resolve()


def test_every_reference_suite_the_worker_can_run_is_in_its_table(worker):
    missing = sorted(
        repo for repo, kind in _reference().items() if kind in WORKER_RUNNER_MARKERS and repo not in worker._VERIFY_SUITES
    )
    assert missing == [], f"the worker cannot verify {missing}: its table was never extended"


def test_the_worker_table_names_no_repo_the_reference_does_not(worker):
    # graeaehive is the worker's alias for the hyphenated repo, not a new one.
    invented = sorted(set(worker._VERIFY_SUITES) - set(_reference()) - {"graeaehive"})
    assert invented == [], f"the worker verifies repos the reference does not name: {invented}"


def test_the_runs_the_worker_defines_match_the_reference_kind(worker):
    reference = _reference()
    for repo, runs in sorted(worker._VERIFY_SUITES.items()):
        if repo == "graeaehive":
            continue
        assert runs, f"{repo}: an empty suite list is a failed verify, not a suite"
        marker = WORKER_RUNNER_MARKERS.get(reference.get(repo, ""))
        assert marker is not None, f"{repo}: the reference names no suite the worker can run"
        for _label, argv in runs:
            assert marker in argv, f"{repo}: the worker runs {argv} for a {reference[repo]} suite"


def test_every_reference_suite_kind_has_a_worker_runner(worker):
    """Every kind the reference names is runnable here; a gap must be explicit."""
    unrun = {repo for repo, kind in _reference().items() if kind not in WORKER_RUNNER_MARKERS}
    assert unrun == KNOWN_UNRUNNABLE, (
        "the reference gained a suite kind the worker cannot run "
        f"({sorted(unrun - KNOWN_UNRUNNABLE)}); extend the worker and this list together"
    )
    assert not (unrun & set(worker._VERIFY_SUITES)), "a repo with no worker runner must not claim one"


def test_ncz_screensavers_runs_the_tests_directory(worker):
    """The repo whose verify jobs failed live 2026-11-07, and its real layout."""
    runs = worker._VERIFY_SUITES["ncz-screensavers"]
    assert len(runs) == 1
    label, argv = runs[0]
    assert label == "tests"
    assert argv[-1] == "tests", argv
    assert "pytest" in argv, argv


@pytest.mark.parametrize(
    ("repo", "kind", "runner"),
    [
        ("tokenomics", "python", "pytest"),
        ("mnemos-bridge-core", "python", "pytest"),
        ("mnemos-bridge-claude-connector", "python", "pytest"),
        ("mnemos-bridge-openai", "python", "pytest"),
        ("mcp-stdio-rs", "rust", "cargo"),
        ("mnemosctl", "rust", "cargo"),
    ],
)
def test_new_repos_have_compatible_reference_and_worker_suites(worker, repo, kind, runner):
    from hive.workers import hive_verifier

    assert hive_verifier.SUITES[repo] == kind
    suites = worker._VERIFY_SUITES[repo]
    assert suites
    assert all(runner in argv for _label, argv in suites)


# ---- zeroclaw (2026-11-15): the repo that had NO suite, so 16 rows waited for a verification nothing could produce ----


class _Run:
    def __init__(self, rc):
        self.returncode = rc
        self.stdout = ""
        self.stderr = ""


def _cargo_runner(results, calls):
    """A fake subprocess.run: ``results`` maps the cargo subcommand ('check' / 'fmt') to a return code or exception."""

    def run(cmd, **_kw):
        calls.append(list(cmd))
        outcome = results[cmd[1]]
        if isinstance(outcome, BaseException):
            raise outcome
        return _Run(outcome)

    return run


def test_zeroclaw_is_declared_in_the_reference_and_in_the_worker_table(worker):
    assert _reference()["zeroclaw"] == "rust-check"
    runs = worker._VERIFY_SUITES["zeroclaw"]
    assert runs == [("check", ["cargo", "@cargo_check"])]


def test_zeroclaw_suite_runs_the_exact_check_and_fmt_and_counts_one_pass_per_step(worker, tmp_path):
    calls: list = []
    out = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": 0, "fmt": 0}, calls))
    assert calls == [
        ["cargo", "check", "--all-targets"],
        ["cargo", "fmt", "--all", "--", "--check"],
    ], "the gate is the exact-head cargo check --all-targets plus fmt --check, not a no-op or a lint-only run"
    assert out["passed"] == 2 and out["failed"] == 0
    assert out["suites"]["check"] == {"passed": 2, "failed": 0}


def test_a_failing_zeroclaw_check_is_counted_as_a_failure_so_the_merge_gate_blocks_it(worker, tmp_path):
    from hive.cp import approvals, runner

    base = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": 0, "fmt": 0}, []))
    head = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": 101, "fmt": 0}, []))
    assert head["passed"] == 1 and head["failed"] == 1
    base_counts = {"passed": base["passed"], "failed": base["failed"]}
    head_counts = {"passed": head["passed"], "failed": head["failed"]}
    assert runner.suite_verdict(base_counts, head_counts) == ["regression:+1"]
    assert approvals.suite_not_worse(base_counts, head_counts) is False
    # and through the standing gate: a verified head whose check fails is verification_not_passed, never merged
    refusal = approvals.standing_refusal(
        policy="auto", apply=True, review_ok=True, head="a" * 40, verdict_head="a" * 40, review_verdict="approve",
        verified_head="a" * 40, tests_base=base_counts, tests_head=head_counts, lane_b=False, approvals_meet=True,
        env={approvals.LANE_AUTO_ENV: "1", approvals.AUTO_APPROVE_ENV: "1"},
    )
    assert refusal == "verification_not_passed"
    # the same head with a passing check is not refused by the suite
    good = {"passed": 2, "failed": 0}
    assert approvals.standing_refusal(
        policy="auto", apply=True, review_ok=True, head="a" * 40, verdict_head="a" * 40, review_verdict="approve",
        verified_head="a" * 40, tests_base=base_counts, tests_head=good, lane_b=False, approvals_meet=True,
        env={approvals.LANE_AUTO_ENV: "1", approvals.AUTO_APPROVE_ENV: "1"},
    ) is None


def test_a_base_whose_fmt_is_already_red_is_not_made_worse_by_a_head_red_the_same_way(worker, tmp_path):
    """fmt drift keeps the base-relative comparison: the same rustfmt diff on both sides is no regression."""
    from hive.cp import approvals, runner

    red = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": 0, "fmt": 1}, []))
    same = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": 0, "fmt": 1}, []))
    assert "hard_failed" not in red and "hard_failed" not in same
    assert runner.suite_verdict(red, same) == []
    assert approvals.suite_not_worse(red, same) is True


def test_a_head_that_does_not_compile_is_refused_even_when_the_base_does_not_compile_either(worker, tmp_path):
    """Lane B's gate: `cargo check --all-targets` must pass on the candidate tree. A base that already fails to
    compile does not make a head that fails to compile mergeable; it is a distinct state that needs a person."""
    from hive.cp import approvals, runner

    red_base = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": 101, "fmt": 0}, []))
    red_head = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": 101, "fmt": 0}, []))
    assert red_base["failed"] == red_head["failed"] == 1, "the COUNTS are equal: the old comparison would pass"
    assert red_head["hard_failed"] == ["check"]
    assert runner.suite_verdict(red_base, red_head) == ["hard_failure:check"]
    assert approvals.suite_not_worse(red_base, red_head) is False
    env = {approvals.LANE_AUTO_ENV: "1", approvals.AUTO_APPROVE_ENV: "1"}
    refusal = approvals.standing_refusal(
        policy="auto", apply=True, review_ok=True, head="a" * 40, verdict_head="a" * 40, review_verdict="approve",
        verified_head="a" * 40, tests_base=red_base, tests_head=red_head, lane_b=False, approvals_meet=True, env=env,
    )
    assert refusal == "verification_not_passed", "base red + head red on check must refuse, not merge"
    # and a head whose check passes after a red base is not refused by the hard rule
    good = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": 0, "fmt": 0}, []))
    assert "hard_failed" not in good and runner.suite_verdict(red_base, good) == []


def test_zeroclaw_without_cargo_or_after_a_hang_is_unmeasured_never_a_pass(worker, tmp_path):
    import subprocess

    no_cargo = worker._verify_run_suites(
        str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": FileNotFoundError("cargo")}, [])
    )
    assert "unmeasured" in no_cargo and "could not start" in no_cargo["unmeasured"]
    hung = worker._verify_run_suites(
        str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], _cargo_runner({"check": subprocess.TimeoutExpired("cargo", 1)}, [])
    )
    assert "unmeasured" in hung and "timed out" in hung["unmeasured"]


# ---- the HOST cannot build it is not the HEAD failing to compile (live 2026-11-15: PROTEUS/TYPHON/MINOS/CIXMINI lack gobject-2.0) ----

_GOBJECT_ERROR = (
    "error: failed to run custom build command for `gobject-sys v0.20.4`\n"
    "  --- stderr\n"
    "  pkg-config exited with status code 1\n"
    "  The system library `gobject-2.0` required by crate `gobject-sys` was not found.\n"
    "  The file `gobject-2.0.pc` needs to be installed and the PKG_CONFIG_PATH environment variable must contain "
    "its parent directory.\n"
)


@pytest.mark.parametrize(
    "text",
    [
        _GOBJECT_ERROR,
        "Package glib-2.0 was not found in the pkg-config search path.",
        "Package 'openssl', required by 'virtual:world', not found\nNo package 'openssl' found",
        "Could not run `PKG_CONFIG_ALLOW_SYSTEM_CFLAGS=1 pkg-config --libs --cflags alsa`",
        "  fatal error: gtk/gtk.h: No such file or directory",
        "/usr/bin/ld: cannot find -lasound: No such file or directory",
        "rust-lld: error: unable to find library -lssl",
    ],
)
def test_a_missing_system_dependency_is_recognised_as_the_hosts_problem(worker, text):
    assert worker._build_env_problem(text)


@pytest.mark.parametrize(
    "text",
    [
        "error[E0308]: mismatched types\n  --> src/lib.rs:10:5",
        "error: could not compile `zeroclaw-core` (lib) due to 3 previous errors",
        "error[E0432]: unresolved import `crate::missing`",
        "warning: unused variable: `x`",
        "",
    ],
)
def test_a_real_compile_error_is_not_mistaken_for_a_host_problem(worker, text):
    assert worker._build_env_problem(text) == ""


def test_a_host_that_cannot_build_measures_nothing_and_releases_the_job(worker, tmp_path):
    calls: list = []

    def runner(cmd, **_kw):
        calls.append(list(cmd))
        run = _Run(101)
        run.stderr = _GOBJECT_ERROR
        return run

    out = worker._verify_run_suites(str(tmp_path), worker._VERIFY_SUITES["zeroclaw"], runner)
    assert "missing_build_dependency" in out and "gobject-2.0" in out["missing_build_dependency"]
    assert "passed" not in out and "failed" not in out and "hard_failed" not in out, "no counts: it is not a result"
    assert [c[1] for c in calls] == ["check"], "fmt is not run once the host is known unable to build"
    import inspect

    source = inspect.getsource(worker._run_verify_job)
    assert source.index("missing_build_dependency") < source.index('"unmeasured" in measured'), (
        "the release must come before the unmeasured failure"
    )
    assert "release_job(job_id" in source


def test_the_reference_verifier_reports_a_host_problem_as_infrastructure_not_a_red_suite(worker, tmp_path, monkeypatch):
    import time

    from hive.workers import hive_verifier

    # the two pattern lists are kept in step
    assert {p.pattern for p in worker._BUILD_ENV_PATTERNS} == {p.pattern for p in hive_verifier._BUILD_ENV_PATTERNS}
    monkeypatch.setattr(hive_verifier, "_run", lambda cmd, **kw: types.SimpleNamespace(returncode=101, stdout=_GOBJECT_ERROR))
    with pytest.raises(hive_verifier.InfraError):
        hive_verifier.run_rust_check_suite("zeroclaw", tmp_path, cache=tmp_path, deadline=time.monotonic() + 60)
    # a genuine compile error is a red suite, not infrastructure
    monkeypatch.setattr(
        hive_verifier, "_run", lambda cmd, **kw: types.SimpleNamespace(returncode=101, stdout="error[E0308]: mismatched types")
    )
    rc, summary, _log = hive_verifier.run_rust_check_suite("zeroclaw", tmp_path, cache=tmp_path, deadline=time.monotonic() + 60)
    assert rc == 1 and "failed" in summary
