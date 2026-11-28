"""J8: check the HIVE_* registry against static and known non-literal reads.

The registry lives in ``hive/core/env_registry.py`` and is seeded from the
static scan of ``scripts/audit_env_usage.py`` (over ``hive/`` and ``deploy/``).
The scanner catches literal reads only. A hand-maintained regression list also
covers representative mapping, ``env.get``, and dynamic-family reads that the
scanner cannot discover.

It also checks the ``unknown_hive_env`` helper and the startup-warning wiring
in the bus app and the cp runner.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "audit_env_usage.py"


def _load_audit():
    spec = importlib.util.spec_from_file_location("audit_env_usage", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


audit_mod = _load_audit()

NONLITERAL_REGISTRY_NAMES = {
    "HIVE_DECISION_ESCALATION_S", "HIVE_DECISION_HUMAN",
    "HIVE_DECISION_JUDGE_EXCLUDE_FAMILIES", "HIVE_DECISION_JUDGE_MODELS",
    "HIVE_DECISION_LLM", "HIVE_DECISION_LLM_PER_HOUR", "HIVE_DECISION_LLM_PER_TICK",
    "HIVE_DECISION_LOGIC", "HIVE_DECISION_MAX_RETRIES", "HIVE_DECISION_PENDING_MAX_S",
    "HIVE_DECISION_PER_HOUR", "HIVE_DECISION_PER_TICK", "HIVE_DECISION_REASK_S",
    "HIVE_DECISION_RETRY_REASK_S", "HIVE_DECISION_TICK_BUDGET_S",
    "HIVE_DOCTOR_ELASTIC", "HIVE_DOCTOR_ELASTIC_FIX_CEIL", "HIVE_DOCTOR_ELASTIC_FIX_PER",
    "HIVE_DOCTOR_ELASTIC_REVIEW_CEIL", "HIVE_DOCTOR_ELASTIC_REVIEW_PER",
    "HIVE_DOCTOR_ELASTIC_ROUTE_CEIL", "HIVE_DOCTOR_ELASTIC_ROUTE_PER",
    "HIVE_DOCTOR_ELASTIC_SUBMIT_CEIL", "HIVE_DOCTOR_ELASTIC_SUBMIT_PER",
    "HIVE_CP_ESCALATION_MAX_PER_HOUR", "HIVE_CP_ESCALATION_MAX_PER_REPO",
    "HIVE_CP_ESCALATION_MAX_PER_TICK", "HIVE_CP_ESCALATION_QUESTIONS_PER_HOUR",
    "HIVE_CP_ESCALATION_QUESTIONS_PER_TICK", "HIVE_FINALIZER_MAX_FILES",
    "HIVE_GIT_AUTHOR_NAME", "HIVE_PROVIDER_DENYLIST", "HIVE_ENGINE_RUNTIME",
    "HIVE_CP_LIVE_ACTIONS_",
}


def _repo_hive_env_reads() -> set[str]:
    """Every HIVE_* name the scanner finds in hive/ or deploy/."""
    reads = audit_mod.collect_reads(ROOT)
    return {name for name in reads if name.startswith("HIVE_")}


def test_registry_covers_every_hive_read_in_code():
    """A code read of a HIVE_ name missing from the registry fails the suite.

    "Covered" uses the same runtime semantics as :func:`unknown_hive_env`:
    a read is registered when :func:`matches_registry` accepts it, or when the
    read is itself a registered family-prefix row (e.g. ``HIVE_SLOTS_``), which
    the scan can find as a literal even though it is a prefix, not a child.
    Without that, the two drift directions disagree about what "covered" means
    and a concrete family child literal (``HIVE_WORKER_VERIFY_PYTHON_DIR``)
    would be reported as missing from a registry that deliberately covers it
    with one prefix row.
    """
    from hive.core.env_registry import registry_names, matches_registry

    registered = registry_names()
    scanned = _repo_hive_env_reads()
    missing = sorted(n for n in scanned if n not in registered and not matches_registry(n))
    assert not missing, (
        f"HIVE_* names read in hive/ or deploy/ but missing from "
        f"hive/core/env_registry.py: {missing}. Add them to REGISTRY."
    )


def test_registry_reverse_coverage_every_entry_is_read():
    """Reverse direction: no registry entry is stale or lost.

    The forward drift test above checks code -> registry. This checks
    registry -> code, so a stale or lost entry fails here instead of going
    unnoticed. Every entry must be either

    * a literal read the scanner finds in ``hive/`` or ``deploy/`` — true for
      every concrete name (``HIVE_URL``, the four concrete
      ``HIVE_REVIEW_FLOOR_*`` defaults that ``hive/review_policy.py`` reads
      with exact literals, ...) and for each dynamic family's own prefix
      literal (``HIVE_SLOTS_``, ``HIVE_REVIEW_FLOOR_``,
      ``HIVE_WORKER_REVIEW_DEADLINE_``, ``HIVE_WORKER_VERIFY_PYTHON_``,
      ``HIVE_CP_LIVE_ACTIONS_``); or
    * a dynamic-read family (a name ending in ``_``, excluding the bare
      ``HIVE_``) that covers at least one scanned literal built from it — for
      example ``HIVE_REVIEW_FLOOR_`` covers the concrete
      ``HIVE_REVIEW_FLOOR_CRITICAL_SECOND`` read in the code; or
    * an explicitly pinned non-literal read in ``NONLITERAL_REGISTRY_NAMES``
      (a name the scanner cannot see because it is built through a mapping or
      ``env.get``). Every pinned name must still be a registered row, so the
      exemption list cannot rot into a no-op.

    The bare ``HIVE_`` entry is the decision-inputs log prefix, not a variable
    family: it is covered by the exact-name scan (it is read as a literal in
    ``hive/cp/decision_inputs.py``) and is an exact name, never a family prefix,
    for ``matches_registry``.
    """
    from hive.core.env_registry import REGISTRY, registry_names

    registered = registry_names()
    rotted = sorted(NONLITERAL_REGISTRY_NAMES - registered)
    assert not rotted, (
        f"NONLITERAL_REGISTRY_NAMES pins names that are no longer in "
        f"REGISTRY: {rotted}. Remove them from the exemption list."
    )
    scanned = _repo_hive_env_reads()
    stale = []
    for name, *_ in REGISTRY:
        if name in NONLITERAL_REGISTRY_NAMES:
            continue
        if name in scanned:
            continue
        if name.endswith("_") and name != "HIVE_":
            family = [n for n in scanned if n.startswith(name) and n != name]
            if family:
                continue
        stale.append(name)
    assert not stale, (
        f"HIVE_* names registered in hive/core/env_registry.py but read "
        f"nowhere in hive/ or deploy/: {stale}. Remove them from REGISTRY."
    )


def test_registry_covers_known_nonliteral_environment_reads():
    """Guard environment names that the literal audit scanner cannot find."""
    from hive.core.env_registry import unknown_hive_env

    known = {
        "HIVE_DECISION_LLM", "HIVE_DECISION_PER_TICK",
        "HIVE_DECISION_LLM_PER_TICK", "HIVE_DECISION_JUDGE_MODELS",
        "HIVE_DOCTOR_ELASTIC", "HIVE_CP_ESCALATION_MAX_PER_TICK",
        "HIVE_CP_ESCALATION_QUESTIONS_PER_HOUR", "HIVE_PROVIDER_DENYLIST",
        "HIVE_FINALIZER_MAX_FILES", "HIVE_GIT_AUTHOR_NAME", "HIVE_ENGINE_RUNTIME",
        "HIVE_CP_LIVE_ACTIONS_REVIEWER", "HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN",
    }
    assert unknown_hive_env(dict.fromkeys(known)) == []


def test_registry_entries_have_the_declarative_shape():
    """Every entry is (name, default, owner_module, purpose, deprecated)."""
    from hive.core.env_registry import REGISTRY

    assert REGISTRY, "the registry must not be empty"
    seen = set()
    for entry in REGISTRY:
        assert len(entry) == 5, f"entry has {len(entry)} fields, want 5: {entry}"
        name, default, owner_module, purpose, deprecated = entry
        assert name.startswith("HIVE_"), f"not a HIVE_* name: {name}"
        assert isinstance(default, str), f"bad default for {name}: {default!r}"
        assert isinstance(owner_module, str) and owner_module, f"bad owner_module for {name}"
        assert isinstance(purpose, str), f"bad purpose for {name}"
        assert isinstance(deprecated, bool), f"bad deprecated flag for {name}"
        assert name not in seen, f"duplicate entry for {name}"
        seen.add(name)


def test_unknown_hive_env_returns_only_unregistered_names():
    """The helper reports present-but-unregistered HIVE_* names, sorted."""
    from hive.core.env_registry import unknown_hive_env

    env = {"HIVE_URL": "http://bus:5005", "HIVE_TYPO_VAR": "1", "PATH": "/bin", "HIVE_DOCTOR_REMEDIATE": "1"}
    result = unknown_hive_env(env)
    assert result == ["HIVE_TYPO_VAR"]
    assert unknown_hive_env({}) == []
    assert unknown_hive_env({"HIVE_URL": "x"}) == []


def test_unknown_hive_env_treats_family_prefixes_as_registered():
    """Variables the code reads through a dynamic prefix are not unknown.

    ``HIVE_SLOTS_ANTHROPIC`` is read as ``"HIVE_SLOTS_" + provider.upper()`` in
    ``hive/core/provider_slots.py``; ``HIVE_REVIEW_FLOOR_HEAVY_TOP`` through
    ``hive/review_policy.py``; ``HIVE_WORKER_REVIEW_DEADLINE_AGENT`` and
    ``HIVE_WORKER_VERIFY_PYTHON_MNEMOS`` through ``deploy/hive_worker.py``.
    All must be silent. The bare ``HIVE_`` entry is a generic family prefix,
    not a family of its own: ``HIVE_TYPO`` (no longer tail) is still unknown.
    """
    from hive.core.env_registry import unknown_hive_env

    env = {
        "HIVE_SLOTS_ANTHROPIC": "4",
        "HIVE_REVIEW_FLOOR_HEAVY_TOP": "0.8",
        "HIVE_WORKER_REVIEW_DEADLINE_AGENT": "300",
        "HIVE_WORKER_VERIFY_PYTHON_MNEMOS": "/opt/venv/bin/python3",
        "HIVE_TYPO": "1",
        "HIVE_URL": "http://bus:5005",
    }
    assert unknown_hive_env(env) == ["HIVE_TYPO"]


def test_matches_registry_exact_names_and_concrete_families():
    from hive.core.env_registry import matches_registry, registry_prefixes

    assert matches_registry("HIVE_URL")
    assert matches_registry("HIVE_SLOTS_ANTHROPIC")
    assert matches_registry("HIVE_REVIEW_FLOOR_HEAVY_TOP")
    assert not matches_registry("HIVE_TYPO")
    assert not matches_registry("HIVE_")
    assert not matches_registry("HIVE_SLOTS_")
    assert registry_prefixes() == {
        "HIVE_SLOTS_",
        "HIVE_REVIEW_FLOOR_",
        "HIVE_WORKER_REVIEW_DEADLINE_",
        "HIVE_WORKER_VERIFY_PYTHON_",
        "HIVE_CP_LIVE_ACTIONS_",
    }


def test_unknown_hive_env_reports_bare_prefix_names():
    from hive.core.env_registry import unknown_hive_env

    assert unknown_hive_env({"HIVE_": "1", "HIVE_SLOTS_": "4"}) == ["HIVE_", "HIVE_SLOTS_"]


def test_bus_startup_warning_is_logged_and_never_fatal(monkeypatch):
    """The bus lifespan logs the unknown names once and still starts."""
    import asyncio
    import logging

    import hive.bus.app as bus_app

    monkeypatch.setenv("HIVE_TYPO_STARTUP_VAR", "1")

    class Repo:
        async def init(self):
            pass

        async def close(self):
            pass

    async def no_capacity(_repo):
        return 0

    monkeypatch.setattr(bus_app, "hive_repo", lambda: Repo())
    monkeypatch.setattr(bus_app, "runs_reaper", lambda: False)
    monkeypatch.setattr(bus_app, "load_capacity_ledger", no_capacity)

    records = []

    class Capture(logging.Handler):
        def emit(self, record):
            records.append(record.getMessage())

    handler = Capture(level=logging.WARNING)
    bus_app.log.addHandler(handler)
    try:
        async def run():
            async with bus_app.lifespan(bus_app.app):
                pass

        asyncio.run(run())
    finally:
        bus_app.log.removeHandler(handler)

    assert sum("unknown HIVE_ env:" in r and "HIVE_TYPO_STARTUP_VAR" in r for r in records) == 1


def test_runner_startup_warning_is_logged_and_never_fatal(monkeypatch):
    """The cp runner's main entry point warns from the real environment.

    ``main`` installs SIGTERM/SIGINT handlers, which permanently replaces the
    process's signal handlers (and raises off the main thread), so they are
    stubbed here: this test pins the startup *warning*, not signal handling.
    The ``tick`` and connection factory are stubbed too, so the one-shot loop
    does no I/O and the report shape it consumes is exactly what it reads.
    """
    import logging

    import hive.cp.runner as cp_runner

    monkeypatch.setenv("HIVE_TYPO_RUNNER_VAR", "1")

    monkeypatch.setattr(cp_runner, "configure_logging", lambda: None)
    monkeypatch.setattr(cp_runner, "_log_doctor_state", lambda: None)
    monkeypatch.setattr(cp_runner.signal, "signal", lambda *_a, **_k: None)
    monkeypatch.setattr(cp_runner, "_connection_factory", lambda _db: object())
    monkeypatch.setattr(
        cp_runner,
        "tick",
        lambda **_kwargs: {"tick_at": 0, "decisions": 0, "backfill": {}, "loops": {}},
    )

    records = []

    class Capture(logging.Handler):
        def emit(self, record):
            records.append(record.getMessage())

    handler = Capture(level=logging.WARNING)
    cp_runner.LOGGER.addHandler(handler)
    try:
        assert cp_runner.main(["--once", "--bus-url", "http://localhost"]) == 0
    finally:
        cp_runner.LOGGER.removeHandler(handler)

    assert sum("unknown HIVE_ env:" in r and "HIVE_TYPO_RUNNER_VAR" in r for r in records) == 1


def test_registry_seeded_with_doctor_names():
    """Sanity check: the doctor variables are in the registry too."""
    from hive.core.env_registry import registry_names

    registered = registry_names()
    for name in ("HIVE_DOCTOR_REMEDIATE", "HIVE_DOCTOR_TICK_MIN_SEC", "HIVE_URL"):
        assert name in registered, f"{name} missing from the seed"
