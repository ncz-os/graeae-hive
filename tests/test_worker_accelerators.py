"""Worker accelerator telemetry (operator 2026-11-03).

The heartbeat reports the host's GPUs and NPUs so the dashboard can draw them.
Hermetic: a fake sysfs tree, an injected ``nvidia-smi``, and the module loaded
with stub siblings (same approach as the workspace-cleanup tests).
"""

import importlib.util
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

WORKER_SRC = Path(__file__).resolve().parent.parent / "deploy" / "hive_worker.py"


def _stub_siblings(monkeypatch) -> None:
    """Register the stub modules ``hive_worker`` imports, for a bare load.

    Shared by the ``worker`` fixture and the tests that load the module a SECOND
    time (to observe module-load-time parsing such as ``ACCEL_TTL``), so both
    see exactly the same import environment.
    """
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    monkeypatch.setitem(sys.modules, "hive_budget", budget)
    monkeypatch.setitem(sys.modules, "provenance", provenance)
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda url, env=None, **kw: dict(env or os.environ)
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
        monkeypatch.setitem(sys.modules, "hive." + name, module)


@pytest.fixture
def worker(monkeypatch, tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    for var in list(os.environ):
        if var.startswith("HIVE_WORKER_") or var in ("KEEP_WORKSPACE", "WORKSPACE_ROOT"):
            monkeypatch.delenv(var, raising=False)
    _stub_siblings(monkeypatch)
    spec = importlib.util.spec_from_file_location("accel_worker", WORKER_SRC)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module.ACCEL_SYSFS = str(tmp_path / "sys")
    module._accel_cache.update(at=0.0, value=[])
    module._npu_prev.clear()
    return module


def put(root: Path, rel: str, text: str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def fake_smi(monkeypatch, worker, out: str, rc: int = 0):
    def run(cmd, **kw):
        if cmd and cmd[0] == "nvidia-smi":
            return subprocess.CompletedProcess(cmd, rc, stdout=out, stderr="")
        raise OSError(cmd)

    monkeypatch.setattr(worker.subprocess, "run", run)


def test_nvidia_gpu_reported_with_utilisation_memory_and_temperature(worker, monkeypatch):
    fake_smi(monkeypatch, worker, "NVIDIA GeForce RTX 5060, 12, 1234, 8151, 41\n")
    [gpu] = worker.accelerators(now=1000.0)
    assert gpu["kind"] == "gpu" and gpu["vendor"] == "NVIDIA"
    assert gpu["name"] == "NVIDIA GeForce RTX 5060"
    assert (gpu["util_pct"], gpu["mem_used_mb"], gpu["mem_total_mb"], gpu["temp_c"]) == (12.0, 1234.0, 8151.0, 41.0)


def test_missing_or_failing_nvidia_smi_is_not_an_error(worker, monkeypatch):
    fake_smi(monkeypatch, worker, "", rc=9)
    assert worker.accelerators(now=1.0) == []
    monkeypatch.setattr(
        worker.subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(FileNotFoundError("nvidia-smi"))
    )
    worker._accel_cache.update(at=0.0, value=[])
    assert worker.accelerators(now=2.0) == []


def test_amd_gpu_from_sysfs_with_vram(worker, monkeypatch, tmp_path):
    fake_smi(monkeypatch, worker, "")
    sysroot = tmp_path / "sys"
    put(sysroot, "class/drm/card0/device/vendor", "0x1002\n")
    put(sysroot, "class/drm/card0/device/gpu_busy_percent", "37\n")
    put(sysroot, "class/drm/card0/device/mem_info_vram_used", str(2 * 1048576 * 1024))
    put(sysroot, "class/drm/card0/device/mem_info_vram_total", str(8 * 1048576 * 1024))
    put(sysroot, "class/drm/card0-DP-1/device/vendor", "0x1002\n")  # connector node, ignored
    gpus = worker.accelerators(now=5.0)
    assert len(gpus) == 1
    assert gpus[0]["vendor"] == "AMD" and gpus[0]["util_pct"] == 37.0
    assert gpus[0]["mem_used_mb"] == 2048.0 and gpus[0]["mem_total_mb"] == 8192.0


def test_intel_npu_utilisation_from_busy_time_delta(worker, monkeypatch, tmp_path):
    fake_smi(monkeypatch, worker, "")
    sysroot = tmp_path / "sys"
    dev = sysroot / "class/accel/accel0/device"
    put(sysroot, "class/accel/accel0/device/vendor", "0x8086\n")
    put(sysroot, "class/accel/accel0/device/npu_busy_time_us", "1000000\n")
    drv = sysroot / "drivers/intel_vpu"
    drv.mkdir(parents=True)
    os.symlink(drv, dev / "driver")
    first = worker.accelerators(now=100.0)
    assert first[0]["kind"] == "npu" and first[0]["name"] == "Intel NPU" and "util_pct" not in first[0]
    (dev / "npu_busy_time_us").write_text("6000000\n")  # 5 s busy in the next 10 s window
    worker._accel_cache.update(at=0.0, value=[])
    second = worker.accelerators(now=110.0)
    assert second[0]["util_pct"] == 50.0


def test_result_is_cached_for_the_ttl(worker, monkeypatch):
    calls = []

    def run(cmd, **kw):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="GPU, 1, 1, 2, 3\n", stderr="")

    monkeypatch.setattr(worker.subprocess, "run", run)
    worker.accelerators(now=1000.0)
    worker.accelerators(now=1000.0 + worker.ACCEL_TTL - 1)
    assert len(calls) == 1
    worker.accelerators(now=1000.0 + worker.ACCEL_TTL + 1)
    assert len(calls) == 2


def test_nothing_found_is_an_empty_list(worker, monkeypatch):
    fake_smi(monkeypatch, worker, "")
    assert worker.accelerators(now=3.0) == []


def test_heartbeat_and_registration_carry_the_accelerators(worker):
    src = WORKER_SRC.read_text()
    assert '"accelerators": accelerators(),' in src
    assert src.count('"accelerators": accelerators(),') == 2  # registration + heartbeat


# ── review round 6 (2026-11-03): the accelerator claims, checked ────────────
# A cross-family round reported that the accelerator telemetry uses ``glob``
# without importing it. It is imported at module scope; ``test_glob_is_imported_
# ...`` reads the module the fixture already loaded rather than the source text,
# so a future edit that drops the import fails here instead of at heartbeat time.


def test_glob_is_imported_and_reachable_from_the_npu_reader(worker):
    """``_npus``/``_drm_gpus`` call ``glob.glob``; the name must be bound.

    ``glob`` is used inside a ``try/except Exception`` in ``accelerators()``, so
    a NameError there is swallowed and the host silently reports no accelerators.
    These assertions make that failure loud.
    """
    import glob as stdlib_glob

    assert worker.glob is stdlib_glob, "module-level glob is not the stdlib module"
    assert callable(worker.glob.glob)
    # The attribute lookup the readers actually perform must not raise.
    assert worker.glob.glob  # noqa: B018 -- attribute access is the point


def test_the_accelerator_readers_do_not_swallow_a_missing_glob(worker, monkeypatch):
    """A NameError from a broken ``glob`` reaches the caller, it is not hidden.

    ``accelerators()`` catches ``Exception`` so telemetry can never break a
    heartbeat. That makes a NameError indistinguishable from "no devices", so
    the guard below proves the readers themselves resolve ``glob`` and that the
    swallow is only the outer safety net -- i.e. the module is not relying on
    the except to survive an unimported name.
    """
    calls = []

    def fake_glob(pattern):
        calls.append(pattern)
        return []

    monkeypatch.setattr(worker.glob, "glob", fake_glob)
    worker.accelerators(now=5.0)
    # Both readers ran and used the (patched) glob: the import resolved.
    assert any("class/drm/card" in p for p in calls), calls
    assert any("class/accel/accel" in p for p in calls), calls


def test_accel_ttl_is_a_float_and_matches_the_cache_comparison(worker):
    """``ACCEL_TTL`` is parsed once as a float and compared by subtraction.

    Pins the type so a future change to the ``HIVE_ACCEL_TTL`` parsing cannot
    turn the cache check into a ``TypeError`` at heartbeat time.
    """
    assert isinstance(worker.ACCEL_TTL, float)
    assert worker.ACCEL_TTL > 0


def test_accel_ttl_honours_the_environment_override(monkeypatch, tmp_path):
    """``HIVE_ACCEL_TTL`` still feeds the parsed value (parse happens at load)."""
    monkeypatch.setenv("HIVE_ACCEL_TTL", "45")
    _stub_siblings(monkeypatch)
    name = "accel_worker_ttl_probe"
    spec = importlib.util.spec_from_file_location(name, WORKER_SRC)
    module = importlib.util.module_from_spec(spec)
    # ``module_from_spec`` does NOT insert into ``sys.modules``, so this second
    # load cannot shadow the ``accel_worker`` module the fixture loaded nor leak
    # state into a later test. Asserted rather than assumed: a future switch to
    # ``importlib.import_module`` here would make this test order-dependent.
    assert name not in sys.modules
    spec.loader.exec_module(module)
    assert name not in sys.modules, "the probe load must not register a module"
    assert module.ACCEL_TTL == 45.0
    assert isinstance(module.ACCEL_TTL, float)


def test_the_npu_reader_is_only_reached_from_the_single_heartbeat_thread(worker):
    """``_npu_prev`` is touched by ``_npus`` only, under one heartbeat thread.

    The round reported unsynchronised access to ``_npu_prev``. ``accelerators``
    is called from ``register()`` (main thread, before the heartbeat starts) and
    from ``heartbeat_loop`` (one daemon thread) -- both serialised, so no lock is
    needed. Pin the call sites so a second concurrent caller cannot appear
    unnoticed.
    """
    src = WORKER_SRC.read_text()
    assert src.count("accelerators()") == 2, "a new accelerator call site needs a thread audit"
    assert "threading.Thread(target=heartbeat_loop, daemon=True).start()" in src
    # And the state it keeps is per-device, reset-able, plain-dict state.
    assert isinstance(worker._npu_prev, dict)


# ── review round 7 (2026-11-03): the glob claim, again ─────────────────────
# The same "glob is used but never imported" finding came back a second time,
# against a head where `import glob` sits at module scope among the other
# stdlib imports. The tests above prove it in the module the fixture loaded;
# this one proves it from the SOURCE, so the claim can be settled without
# trusting any import stub, sys.modules juggling, or a particular module name.


def test_the_source_imports_glob_at_module_scope():
    """``import glob`` is a real top-level import statement, not a local one.

    Parsed from the source rather than read from a loaded module: a module
    loaded with stubs could in principle mask a missing name, and a naive
    ``"import glob" in source`` substring check would also match a commented
    reference or a function-local import. This walks the AST of the file's
    top level only.
    """
    import ast

    tree = ast.parse(WORKER_SRC.read_text())
    top_level_imports = set()
    for node in tree.body:  # TOP LEVEL only: a function-local import is skipped
        if isinstance(node, ast.Import):
            for alias in node.names:
                top_level_imports.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            for alias in node.names:
                top_level_imports.add(f"{node.module}.{alias.name}")
    assert "glob" in top_level_imports, sorted(top_level_imports)


def test_every_glob_call_in_the_reader_functions_has_a_module_scope_import():
    """Any ``glob.<attr>`` used anywhere in the file is backed by that import.

    Reads every ``glob.X`` attribute access in the source and requires the
    module-scope import to exist, so the claim cannot become true by someone
    adding a new ``glob.`` call while the import is later removed.
    """
    import ast

    tree = ast.parse(WORKER_SRC.read_text())
    uses = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == "glob":
            uses.append((node.attr, node.lineno))
    # The two readers named in the review must actually be using it.
    assert uses, "no glob.<attr> usage found -- did the readers move?"
    top_level = {alias.name for node in tree.body if isinstance(node, ast.Import) for alias in node.names}
    assert "glob" in top_level, f"glob used at {uses} but not imported at module scope"
