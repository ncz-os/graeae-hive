"""A repo's verify suite can run under a provisioned interpreter instead of the host's system ``python3``.

Production 2026-11-14: the hosts run ``deploy/hive_worker.py``'s suite table, which calls the bare system
``python3`` and installs nothing.  mnemos needs Python >= 3.13 and ``authlib``, ``pyrage``, ``llama_cpp``, ``aiosqlite``,
``sqlite_vec``, ``zstandard``, ``nats`` ...; each host has a different subset (tydeus 3.12, achilles 3.14, argos misses
authlib/pyrage/llama_cpp/nats/sqlite_vec ...), so the SAME mnemos tree failed 12 to 222 tests depending on the host
and the 35-45 % "regression" rate was mostly which host drew the child.  ``HIVE_WORKER_VERIFY_PYTHON_<REPO>`` names
the interpreter (a venv built for the repo's CI extras) the suite runs under; unset, nothing changes.

The base-run cache is keyed by the suite table's fingerprint, so a base measured under the system python is never
compared with a head measured under the venv.
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
WORKER_PATH = ROOT / "deploy" / "hive_worker.py"


@pytest.fixture(scope="module")
def worker():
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
            module.resolve_private_clone_url = lambda *a, **kw: None
        originals["hive." + name] = sys.modules.get("hive." + name)
        sys.modules["hive." + name] = module
    spec = importlib.util.spec_from_file_location("hive_worker_verify_python", WORKER_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    yield module
    for name, module in originals.items():
        if module is None:
            sys.modules.pop(name, None)
        else:
            sys.modules[name] = module


def test_nothing_changes_when_unset(worker, monkeypatch):
    monkeypatch.delenv("HIVE_WORKER_VERIFY_PYTHON_MNEMOS", raising=False)
    assert worker._verify_suites("mnemos") == worker._VERIFY_SUITES["mnemos"]
    assert worker._suites_fingerprint() == worker.SUITES_FINGERPRINT


def test_the_env_name_rule(worker):
    name = worker._verify_python_env_name
    assert name("mnemos") == "HIVE_WORKER_VERIFY_PYTHON_MNEMOS"
    assert name("graeae-hive") == "HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE"
    assert name("graeaehive") == "HIVE_WORKER_VERIFY_PYTHON_GRAEAEHIVE", "the alias has its own name"
    assert name("ncz.screensavers") == "HIVE_WORKER_VERIFY_PYTHON_NCZ_SCREENSAVERS"
    assert name("") == "HIVE_WORKER_VERIFY_PYTHON_"


def test_the_named_interpreter_replaces_python3(worker, monkeypatch):
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_MNEMOS", "/home/x/.cache/hive-verify/venv-mnemos/bin/python")
    ((name, argv),) = worker._verify_suites("mnemos")
    assert name == "tests"
    assert argv[0] == "/home/x/.cache/hive-verify/venv-mnemos/bin/python"
    assert argv[1:] == worker._VERIFY_SUITES["mnemos"][0][1][1:], "the rest of the command is untouched"
    assert worker._VERIFY_SUITES["mnemos"][0][1][0] == "python3", "the table itself is never mutated"


def test_only_python3_is_replaced_and_only_for_that_repo(worker, monkeypatch):
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_MNEMOS", "/venv/bin/python")
    assert worker._verify_suites("zoder") == worker._VERIFY_SUITES["zoder"], "cargo stays cargo"
    assert worker._verify_suites("graeae-hive") == worker._VERIFY_SUITES["graeae-hive"]
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_ZODER", "/venv/bin/python")
    assert worker._verify_suites("zoder") == worker._VERIFY_SUITES["zoder"], "cargo is not python3"


def test_graeae_hive_uses_underscores_and_the_alias_does_not_inherit(worker, monkeypatch):
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE", "/venv2/bin/python")
    suites = worker._verify_suites("graeae-hive")
    assert [argv[0] for _name, argv in suites] == ["/venv2/bin/python", "/venv2/bin/python"]
    assert worker._verify_suites("graeaehive") == worker._VERIFY_SUITES["graeaehive"], "no inheritance"
    monkeypatch.delenv("HIVE_WORKER_VERIFY_PYTHON_GRAEAE_HIVE")
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_GRAEAEHIVE", "/venv3/bin/python")
    assert worker._verify_suites("graeae-hive") == worker._VERIFY_SUITES["graeae-hive"]
    assert worker._verify_suites("graeaehive")[0][1][0] == "/venv3/bin/python"


def test_the_shipped_table_has_no_env_name_collision(worker):
    assert worker._verify_python_env_collisions(worker._VERIFY_SUITES) == {}


def test_a_collision_is_detected_and_neither_repo_takes_the_override(worker, monkeypatch):
    table = {"a.b": [("t", ["python3", "x"])], "a-b": [("t", ["python3", "y"])], "c": [("t", ["python3", "z"])]}
    assert worker._verify_python_env_collisions(table) == {"HIVE_WORKER_VERIFY_PYTHON_A_B": ["a-b", "a.b"]}
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_A_B", "/venv/bin/python")
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_C", "/venv/bin/python")
    assert worker._verify_suites("a.b", table) == table["a.b"], "ambiguous: the system python3, never the wrong venv"
    assert worker._verify_suites("a-b", table) == table["a-b"]
    assert worker._verify_suites("c", table)[0][1][0] == "/venv/bin/python"


def test_a_blank_or_relative_override_is_ignored(worker, monkeypatch):
    for value in ("", "   ", "python3.13", "bin/python"):
        monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_MNEMOS", value)
        assert worker._verify_suites("mnemos") == worker._VERIFY_SUITES["mnemos"], repr(value)


def test_the_fingerprint_follows_the_interpreter(worker, monkeypatch):
    monkeypatch.delenv("HIVE_WORKER_VERIFY_PYTHON_MNEMOS", raising=False)
    plain = worker._suites_fingerprint()
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_MNEMOS", "/venv/bin/python")
    named = worker._suites_fingerprint()
    assert named != plain, "a base cached under the system python must not be reused"
    monkeypatch.setenv("HIVE_WORKER_VERIFY_PYTHON_MNEMOS", "/other/bin/python")
    assert worker._suites_fingerprint() not in (plain, named)


def test_an_unknown_repo_has_no_suite(worker):
    assert not worker._verify_suites("no-such-repo")
