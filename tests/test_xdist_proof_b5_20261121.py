"""B5 xdist proof: per-repo parallel-suite entries in ``_VERIFY_SUITES``.

The proof (``docs/verification/xdist-proof.md``) ran every suite on a clean
``main`` checkout, serially and with the worker's own xdist setting
(``-n 4 --dist loadfile``), three times each, comparing the SETS of failing
tests (not counts). Only fleet-ops came back deterministic (133/133 in all
six runs, all failing sets empty). Mnemos collects 0 tests on ``main``
(empty tree) and graeae-hive either aborts collection under xdist
(``tests``: ``os.getpid()``-derived param in
``tests/test_worker_gate_load_20261107.py``) or gains parallel-only SQLite
persistence failures (``root``).

This pins the decision in code: fleet-ops gets an explicit parallel suite
entry; mnemos and graeae-hive must keep exactly their serial entries. If a
repo is later re-proven, its entry is added -- never flipped on by default.
"""
import importlib.util
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def worker(monkeypatch):
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    originals = {n: sys.modules.get(n) for n in ("hive_budget", "provenance")}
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
    spec = importlib.util.spec_from_file_location("hive_worker_xdist_proof", ROOT / "deploy/hive_worker.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, original in originals.items():
        if original is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = original


def test_fleet_ops_has_the_proven_parallel_suite_entry(worker):
    """The one repo measured deterministic in parallel keeps an explicit entry.

    The argv is the proof's measured command: the worker's pytest root plus the
    zeroclaw tests dir, plus ``-n 4 --dist loadfile`` (the worker's own parallel
    setting on any host with >= 8 CPUs, capped at 4).
    """
    suites = {name: argv for name, argv in worker._VERIFY_SUITES["fleet-ops"]}
    assert "zeroclaw" in suites, "the original serial suite must stay"
    assert "zeroclaw_parallel" in suites, "the proven parallel entry is missing"
    argv = suites["zeroclaw_parallel"]
    expected_tail = ["gitops/zeroclaw/tests", "-n", "4", "--dist", "loadfile"]
    assert argv[-len(expected_tail):] == expected_tail, argv
    # the parallel entry must run the same tree the serial entry runs
    assert argv[: worker._PYTEST_ROOT.__len__()] == worker._PYTEST_ROOT


def test_unproven_repos_stay_serial(worker):
    """Mnemos and graeae-hive must not gain parallel entries.

    Mnemos ``main`` is an empty tree (0 tests collected -- nothing proven).
    Graeae-hive aborts xdist collection (``tests``) or gains parallel-only
    SQLite failures (``root``). Enabling them here would violate the proof
    rule: never enable parallelism where it was not measured deterministic.
    """
    mnemos = {name: argv for name, argv in worker._VERIFY_SUITES["mnemos"]}
    assert list(mnemos) == ["tests"], mnemos
    assert "-n" not in mnemos["tests"] and "loadfile" not in mnemos["tests"]

    hive = {name: argv for name, argv in worker._VERIFY_SUITES["graeae-hive"]}
    assert list(hive) == ["tests", "root"], hive
    for argv in hive.values():
        assert "-n" not in argv, f"graeae-hive suite gained parallel flags: {argv}"
        assert "--dist" not in argv, f"graeae-hive suite gained parallel flags: {argv}"


def test_worker_xdist_option_still_applies_to_serial_suites(worker, monkeypatch):
    """The worker's global xdist setting (what the proof measured) is intact.

    ``_verify_pytest_options`` adds ``-n min(4, cpus//2) --dist loadfile`` when
    xdist is importable. With 4 CPUs that is ``-n 2``; the proof used the
    same mechanism with a 20-CPU host (``-n 4``).
    """
    monkeypatch.setattr(worker, "_cpu_count", lambda: 4)
    monkeypatch.setattr(
        worker.importlib.util, "find_spec", lambda name: object() if name == "xdist" else None
    )
    with_x = worker._verify_pytest_options(["python3", "-m", "pytest", "tests"])
    assert with_x[with_x.index("-n") + 1] == "2"
    assert with_x[with_x.index("--dist") + 1] == "loadfile"
    monkeypatch.setattr(worker.importlib.util, "find_spec", lambda name: None)
    assert worker._verify_pytest_options(["pytest", "tests"]) == ["pytest", "tests"]
