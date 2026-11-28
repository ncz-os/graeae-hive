#!/usr/bin/env python3
"""Characterisation tests for ``hive/workers/watcher.py`` (2026-11-07).

This module is the fleet system-watcher daemon: it registers a host as
``kind=system`` with static hardware specs + dynamic load, heartbeats the load,
and derives a ``target_workers`` fan-out count. It is deliberately
dependency-free (urllib + stdlib) so the standalone ``system_watcher.py`` copy
can be diffed against it; the GPU/NPU runtime parsing is already characterised
in ``test_watcher_apu_gtt.py`` and ``test_watcher_npu.py``. This file pins the
REST of the module's public surface:

  * ``_http`` transport behaviour (no HIVE_URL, HTTPError body parse, network
    errors, header shape) — with the socket layer faked, no real network.
  * ``_signal`` shutdown flag.
  * ``_find_bin`` PATH / extra-dir / not-found lookup.
  * ``_parse_rocm_json`` malformed-payload tolerance (valid samples live in
    ``test_watcher_apu_gtt.py``).
  * ``_collect_amd_gpus`` rocm-smi arg vector, stdout fallback and
    not-a-dict JSON handling.
  * ``static_specs`` base fields, /proc parsing, [N/A] NVIDIA rows and
    ``has_buildx`` gating (with the host's /proc and binaries faked).
  * ``capabilities_from_specs`` (pure) and the known-gap case below.
  * ``_target_workers`` shared-fanout vs inline-fallback divergence.
  * ``register`` / ``heartbeat`` request shapes and the register-failure exit.

Everything runs against temp dirs and fakes; no network, no GPU hardware.
"""

from __future__ import annotations

import importlib.util
import json
import os
import platform
import sys
import types
import urllib.error
import urllib.request
from pathlib import Path

import pytest


def _make_subprocess_stub(*, return_obj=None, raise_exc=None):
    """A fake ``subprocess.run`` that either returns ``return_obj`` or raises."""

    def fake_run(cmd, **kw):
        if raise_exc is not None:
            raise raise_exc
        return return_obj

    return fake_run


def _make_http_error(url: str, code: int, reason: str, body: bytes) -> urllib.error.HTTPError:
    """An HTTPError with a readable body (the constructor's fp arg)."""
    import io

    return urllib.error.HTTPError(url, code, reason, {}, io.BytesIO(body))


SRC = Path(__file__).resolve().parent / "hive" / "workers" / "watcher.py"


def _load_watcher():
    """Load the hive worker watcher as a standalone module (no ``hive`` package).

    The module registers SIGTERM/SIGINT handlers at import, which raises
    ValueError outside the main thread — pytest runs tests off the main thread
    on some platforms, so the signal module is stubbed before exec.
    """
    spec = importlib.util.spec_from_file_location("watcher_char_20261107", SRC)
    module = importlib.util.module_from_spec(spec)
    _real_signal = sys.modules.get("signal")
    sys.modules["signal"] = types.SimpleNamespace(signal=lambda *a, **k: None, SIGTERM=15, SIGINT=2)
    try:
        spec.loader.exec_module(module)
    finally:
        if _real_signal is not None:
            sys.modules["signal"] = _real_signal
    return module


@pytest.fixture(scope="module")
def w():
    return _load_watcher()


@pytest.fixture(autouse=True)
def _hive_modules_restored():
    """Several tests here pop every ``hive*`` module (and plant a fake ``hive`` package) to prove the watcher's
    standalone fallbacks. Put the process's own modules back afterwards: left popped, every later import built a
    SECOND copy of each ``hive`` module, so a later test patched one copy while the code under test ran the other
    (2026-11-12: the tick-twice and sweep-replay tests failed only after this file in a full run)."""
    saved = {name: mod for name, mod in sys.modules.items() if name == "hive" or name.startswith("hive.")}
    yield
    for name in [n for n in sys.modules if n == "hive" or n.startswith("hive.")]:
        if name not in saved:
            sys.modules.pop(name, None)
    sys.modules.update(saved)


def _reset(w):
    """Clear module-level mutable state that tests must not leak between cases."""
    w._npu_prev.clear()
    w._STATIC_SPECS.clear()
    w._running = True


# --- _http ------------------------------------------------------------------


class _FakeResponse:
    """Minimal stand-in for urllib.request.urlopen's context-managed response."""

    def __init__(self, status: int, body: bytes):
        self.status = status
        self._body = body

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _install_http(monkeypatch, w, resp=None, raise_exc=None):
    """Fake urllib.request.urlopen in the loaded module's namespace.

    Returns a list capturing one dict per call: url, method, body, headers.
    ``resp`` is a _FakeResponse (or None for an empty-body response);
    ``raise_exc`` is raised instead (urllib.error.HTTPError or other).
    """
    calls: list[dict] = []

    def fake_urlopen(req, timeout=None):
        calls.append(
            {
                "url": req.full_url,
                "method": req.get_method(),
                "body": req.data,
                "headers": {k.lower(): v for k, v in req.header_items()},
            }
        )
        if raise_exc is not None:
            raise raise_exc
        return resp if resp is not None else _FakeResponse(200, b"")

    monkeypatch.setattr(w.urllib.request, "urlopen", fake_urlopen)
    return calls


def test_http_no_url_returns_zero(w, monkeypatch):
    """No HIVE_URL: bus calls are skipped, returning (0, None) with no socket use."""
    monkeypatch.setattr(w, "HIVE_URL", "")
    calls = _install_http(monkeypatch, w)  # must never be reached
    assert w._http("GET", "/v1/hosts") == (0, None)
    assert calls == []


def test_http_success_parses_json(w, monkeypatch):
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    monkeypatch.setattr(w, "HIVE_BUS_TOKEN", "")
    body = b'{"urn": "urn:agent:abc"}'
    calls = _install_http(monkeypatch, w, resp=_FakeResponse(200, body))
    code, data = w._http("POST", "/v1/agents/register", {"kind": "system"})
    assert code == 200
    assert data == {"urn": "urn:agent:abc"}
    assert len(calls) == 1
    assert calls[0]["url"] == "http://bus:9000/v1/agents/register"
    assert calls[0]["method"] == "POST"
    assert json.loads(calls[0]["body"]) == {"kind": "system"}
    assert calls[0]["headers"]["content-type"] == "application/json"
    assert "authorization" not in calls[0]["headers"]


def test_http_sends_bearer_token_when_configured(w, monkeypatch):
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    monkeypatch.setattr(w, "HIVE_BUS_TOKEN", "secret-token")
    calls = _install_http(monkeypatch, w, resp=_FakeResponse(200, b"null"))
    assert w._http("GET", "/v1/hosts")[0] == 200
    assert calls[0]["headers"]["authorization"] == "Bearer secret-token"


def test_http_empty_body_returns_none_data(w, monkeypatch):
    """An empty 200 body must yield (200, None), not a parse error."""
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    _install_http(monkeypatch, w, resp=_FakeResponse(200, b""))
    assert w._http("GET", "/v1/hosts") == (200, None)


def test_http_error_parses_json_body(w, monkeypatch):
    """HTTPError with a JSON body: code is surfaced and the body is parsed."""
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    err = _make_http_error("http://bus:9000/x", 429, "Too Many Requests", b'{"err": "backoff"}')
    _install_http(monkeypatch, w, raise_exc=err)
    assert w._http("POST", "/x", {"a": 1}) == (429, {"err": "backoff"})


def test_http_error_non_json_body_returns_none(w, monkeypatch):
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    err = _make_http_error("http://bus:9000/x", 500, "Internal Server Error", b"<html>nope</html>")
    _install_http(monkeypatch, w, raise_exc=err)
    assert w._http("GET", "/x") == (500, None)


def test_http_network_error_returns_zero(w, monkeypatch):
    """A transport-level failure (connection refused, timeout) must not raise."""
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    err = ConnectionRefusedError("no bus")
    _install_http(monkeypatch, w, raise_exc=err)
    assert w._http("GET", "/x") == (0, None)


# --- _signal ----------------------------------------------------------------


def test_signal_flips_running_flag(w, capsys):
    _reset(w)
    w._signal(15, None)
    assert w._running is False
    assert "shutting down" in capsys.readouterr().out


def test_signal_sigint_also_flips_flag(w):
    """SIGINT and SIGTERM share one handler: any signum flips the flag."""
    _reset(w)
    w._signal(2, None)
    assert w._running is False


# --- _find_bin ----------------------------------------------------------------


def test_find_bin_prefers_path(w, monkeypatch, tmp_path):
    monkeypatch.setattr(w.shutil, "which", lambda name: f"/usr/local/bin/{name}")
    assert w._find_bin("rocm-smi", [str(tmp_path)]) == "/usr/local/bin/rocm-smi"


def test_find_bin_falls_back_to_extra_dirs(w, monkeypatch, tmp_path):
    monkeypatch.setattr(w.shutil, "which", lambda name: None)
    cand = tmp_path / "rocm-smi"
    cand.write_text("#!/bin/sh\n")
    assert w._find_bin("rocm-smi", [str(tmp_path)]) == str(cand)
    assert w._find_bin("rocm-smi", [str(tmp_path / "nope"), str(tmp_path)]) == str(cand)
    assert w._find_bin("rocm-smi") is None
    assert w._find_bin("rocm-smi", None) is None


# --- _parse_rocm_json (malformed payloads) ------------------------------------


def test_parse_rocm_json_skips_non_dict_values(w):
    """Top-level keys whose value is not a dict are skipped, not crashed on."""
    assert w._parse_rocm_json({"garbage": "not-a-dict"}) == []
    result = w._parse_rocm_json({"garbage": "x", "card0": {"GPU use (%)": "10", "Card SKU": "S"}})
    assert len(result) == 1
    assert result[0]["name"] == "S"


def test_parse_rocm_json_unparseable_fields_default(w):
    """Non-numeric fields degrade to None/0 instead of raising.

    Pinned quirks: power "w" (non-numeric, no "W" suffix) degrades to None —
    the `replace("W", "")` turns it into "w" which fails float(), so the
    except branch sets power=None (the `or 0` only kicks in for empty strings).
    Temp "hot" also degrades to None.
    """
    [g] = w._parse_rocm_json(
        {
            "card0": {
                "Card series": "SERIES-ONLY",  # no Card SKU
                "GPU use (%)": "n/a",  # -> util None
                "VRAM Total Memory (B)": "junk",  # -> 0
                "GTT Total Memory (B)": "",  # -> 0
                "Temperature (Edge) (C)": "hot",  # -> temp None
                "Average Graphics Package Power (W)": "w",  # -> power None (quirk)
            },
        }
    )
    assert g["name"] == "SERIES-ONLY"
    assert g["util_pct"] is None
    assert g["vram_total_mib"] == 0
    assert g["gtt_total_mib"] == 0
    assert g["temp_c"] is None
    assert g["power_w"] is None  # non-numeric power degrades to None
    assert g["unified_memory"] is False  # vram_total 0 -> not an APU


def test_parse_rocm_json_accepts_float_byte_counts(w):
    """rocm-smi can emit float byte counts; int(float(...)) must handle them."""
    [g] = w._parse_rocm_json(
        {
            "card0": {
                "Card SKU": "F",
                "VRAM Total Memory (B)": "1073741824.0",
                "VRAM Total Used Memory (B)": "536870912.0",
            },
        }
    )
    assert g["vram_total_mib"] == 1024
    assert g["vram_used_mib"] == 512


# --- _collect_amd_gpus ---------------------------------------------------------


def test_collect_amd_gpus_rocm_arg_vector(w, monkeypatch, tmp_path):
    """The runtime probe must pass the full vram+gtt meminfo arg set."""
    seen: list[list[str]] = []

    def fake_run(cmd, **kw):
        seen.append(list(cmd))

        class R:
            stdout = json.dumps({"card0": {"Card SKU": "C0", "GPU use (%)": "0"}})
            returncode = 0

        return R()

    monkeypatch.setattr(w.subprocess, "run", fake_run)
    result = w._collect_amd_gpus("/fake/rocm-smi")
    assert seen and seen[0][0] == "/fake/rocm-smi"
    # meminfo must cover BOTH vram and gtt — the APU fix.
    assert "--showmeminfo" in seen[0] and "vram" in seen[0] and "gtt" in seen[0]
    assert "--json" in seen[0]
    assert result[0]["name"] == "C0"


def test_collect_amd_gpus_not_a_dict_json_falls_back_to_sysfs(w, monkeypatch, tmp_path):
    """rocm-smi emitting a JSON list (not a dict) must fall through to sysfs."""
    monkeypatch.setattr(w.subprocess, "run", lambda cmd, **kw: types.SimpleNamespace(stdout="[]", returncode=0))
    monkeypatch.setattr(w, "_apu_mem_from_sysfs", lambda sysfs_root="/sys": [{"vendor": "amd", "name": "from-sysfs"}])
    assert w._collect_amd_gpus("/fake/rocm-smi") == [{"vendor": "amd", "name": "from-sysfs"}]


def test_collect_amd_gpus_no_bin_uses_sysfs(w, monkeypatch):
    monkeypatch.setattr(w, "_apu_mem_from_sysfs", lambda sysfs_root="/sys": [])
    assert w._collect_amd_gpus(None) == []


def test_collect_amd_gpus_rocm_failure_falls_back_to_sysfs(w, monkeypatch, tmp_path):
    """rocm-smi that times out or crashes falls back to amdgpu sysfs."""
    monkeypatch.setattr(w.subprocess, "run", lambda cmd, **kw: (_ for _ in ()).throw(TimeoutError("boom")))
    monkeypatch.setattr(
        w, "_apu_mem_from_sysfs", lambda sysfs_root="/sys": [{"vendor": "amd", "name": "sysfs-fallback"}]
    )
    assert w._collect_amd_gpus("/fake/rocm-smi") == [{"vendor": "amd", "name": "sysfs-fallback"}]


# --- _apu_mem_from_sysfs ---------------------------------------------------------


def _make_sysfs_card(
    root: Path,
    name: str,
    *,
    vram_total: str | None = "1073741824",
    vram_used: str | None = "536870912",
    gtt_total: str | None = None,
    gtt_used: str | None = None,
    busy: str | None = None,
) -> Path:
    dev = root / "class" / "drm" / name / "device"
    dev.mkdir(parents=True)
    if vram_total is not None:
        (dev / "mem_info_vram_total").write_text(vram_total)
    if vram_used is not None:
        (dev / "mem_info_vram_used").write_text(vram_used)
    if gtt_total is not None:
        (dev / "mem_info_gtt_total").write_text(gtt_total)
    if gtt_used is not None:
        (dev / "mem_info_gtt_used").write_text(gtt_used)
    if busy is not None:
        (dev / "gpu_busy_percent").write_text(busy)
    return dev


def test_apu_sysfs_card_parsing(w, tmp_path):
    """A card with VRAM+GTT files is parsed; name comes from the drm dir."""
    _make_sysfs_card(
        tmp_path,
        "card2",
        vram_total="536870912",
        vram_used="96931840",
        gtt_total="16104345600",
        gtt_used="2716844032",
        busy="42.0",
    )
    [g] = w._apu_mem_from_sysfs(str(tmp_path))
    assert g["name"] == "card2"
    assert g["util_pct"] == 42.0
    assert g["unified_memory"] is True  # 512 MiB < 2 GiB threshold
    assert g["mem_used_mib"] == (96931840 + 2716844032) // (1024 * 1024)
    assert g["mem_total_mib"] == (536870912 + 16104345600) // (1024 * 1024)
    assert g["temp_c"] is None and g["power_w"] is None


def test_apu_sysfs_card_missing_gtt_and_busy(w, tmp_path):
    """GTT/busy files are optional: missing ones contribute 0/None."""
    _make_sysfs_card(tmp_path, "card0", vram_total="8589934592", vram_used="0")
    [g] = w._apu_mem_from_sysfs(str(tmp_path))
    assert g["gtt_used_mib"] == 0 and g["gtt_total_mib"] == 0
    assert g["util_pct"] is None
    assert g["unified_memory"] is False  # 8 GiB >= 2 GiB -> discrete


def test_apu_sysfs_skips_non_amdgpu_cards(w, tmp_path):
    """Cards without mem_info_vram_total (e.g. i915) are silently skipped."""
    dev = tmp_path / "class" / "drm" / "card0" / "device"
    dev.mkdir(parents=True)
    (dev / "mem_info_gtt_total").write_text("999")  # gtt without vram
    assert w._apu_mem_from_sysfs(str(tmp_path)) == []


def test_apu_sysfs_empty_root(w, tmp_path):
    (tmp_path / "class").mkdir()
    assert w._apu_mem_from_sysfs(str(tmp_path)) == []


# --- static_specs ----------------------------------------------------------------


def test_static_specs_base_fields(w, monkeypatch):
    _reset(w)
    monkeypatch.setattr(w, "AGENT_HOST", "testhost")
    monkeypatch.setattr(w.socket, "getfqdn", lambda: "testhost.fqdn")
    monkeypatch.setattr(w.platform, "system", lambda: "Linux")
    monkeypatch.setattr(w.platform, "release", lambda: "6.6-test")
    monkeypatch.setattr(w.platform, "machine", lambda: "x86_64")
    # No GPU/NPU discovery: all binary lookups and lspci fail.
    monkeypatch.setattr(w.shutil, "which", lambda name: None)
    monkeypatch.setattr(w.subprocess, "run", _make_subprocess_stub(raise_exc=FileNotFoundError()))
    specs = w.static_specs()
    assert specs["hostname"] == "testhost"
    assert specs["fqdn"] == "testhost.fqdn"
    assert specs["os"] == "Linux"
    assert specs["kernel"] == "6.6-test"
    assert specs["arch"] == "x86_64"
    assert specs["python"] == sys.version.split()[0]
    assert specs["cpu_count"] == os.cpu_count()
    # GPU discovery all failed -> empty list, no lspci rows.
    assert specs["gpus"] == []
    assert specs["has_docker"] is False
    assert specs["has_podman"] is False
    # has_buildx is gated on docker being present, so no `docker buildx` subprocess.
    assert specs["has_buildx"] is False
    assert specs["has_gitlab_runner"] is False
    assert "has_npu" not in specs  # lspci failed -> the key is never set


def test_static_specs_proc_parsing(w, monkeypatch, tmp_path):
    """/proc/cpuinfo + /proc/meminfo parsing, faked through temp files."""
    _reset(w)
    cpuinfo = tmp_path / "cpuinfo"
    cpuinfo.write_text("processor\t: 0\nmodel name\t: Test CPU (16)  \nprocessor\t: 1\nmodel name\t: Test CPU (16)\n")
    meminfo = tmp_path / "meminfo"
    meminfo.write_text("MemTotal:       65536000 kB\nMemFree:        1000000 kB\n")
    monkeypatch.setattr(w, "AGENT_HOST", "t")
    monkeypatch.setattr(w.socket, "getfqdn", lambda: "t")
    monkeypatch.setattr(w.platform, "system", lambda: "Linux")
    monkeypatch.setattr(w.platform, "release", lambda: "r")
    monkeypatch.setattr(w.platform, "machine", lambda: "x86_64")
    monkeypatch.setattr(w.shutil, "which", lambda name: None)
    monkeypatch.setattr(w.subprocess, "run", _make_subprocess_stub(raise_exc=FileNotFoundError()))

    import builtins

    real_open = builtins.open

    def fake_open(path, *a, **k):
        if str(path) == "/proc/cpuinfo":
            return real_open(cpuinfo, *a, **k)
        if str(path) == "/proc/meminfo":
            return real_open(meminfo, *a, **k)
        if str(path) in ("/srv", "/var") or str(path) == "/":
            raise FileNotFoundError(str(path))
        return real_open(path, *a, **k)

    monkeypatch.setattr(builtins, "open", fake_open)
    monkeypatch.setattr(
        w.os,
        "path",
        types.SimpleNamespace(
            exists=lambda p: p == "/",
            join=os.path.join,
            basename=os.path.basename,
            readlink=os.readlink,
            isdir=os.path.isdir,
        ),
    )
    specs = w.static_specs()
    assert specs["cpu_model"] == "Test CPU (16)"  # group(1).strip() trims
    assert specs["cpu_threads"] == 2
    assert specs["ram_kb"] == 65536000
    assert specs["ram_gb"] == 62.5


def test_static_specs_nvidia_na_rows(w, monkeypatch, tmp_path):
    """[N/A] probe GPUs must not abort the loop (int('[N/A]') guard)."""
    _reset(w)
    nv = tmp_path / "nvidia-smi"
    nv.write_text("#!/bin/sh\n")
    nv.chmod(0o755)

    def fake_run(cmd, **kw):
        if cmd and cmd[0] == str(nv):
            return types.SimpleNamespace(
                stdout=("NVIDIA RTX 4090,24564,550.54\n[N/A],[N/A],[N/A]\nSecond GPU,8192,550.54\n"), returncode=0
            )
        raise FileNotFoundError(cmd[0] if cmd else "cmd")

    def fake_which(name):
        if name == "nvidia-smi":
            return str(nv)
        return None

    monkeypatch.setattr(w, "AGENT_HOST", "t")
    monkeypatch.setattr(w.socket, "getfqdn", lambda: "t")
    monkeypatch.setattr(w.platform, "system", lambda: "Linux")
    monkeypatch.setattr(w.platform, "release", lambda: "r")
    monkeypatch.setattr(w.platform, "machine", lambda: "x86_64")
    monkeypatch.setattr(w.shutil, "which", fake_which)
    monkeypatch.setattr(w.subprocess, "run", fake_run)

    import builtins

    real_open = builtins.open

    def fake_open(path, *a, **k):
        if str(path) in ("/proc/cpuinfo", "/proc/meminfo"):
            raise FileNotFoundError(str(path))
        return real_open(path, *a, **k)

    monkeypatch.setattr(builtins, "open", fake_open)
    specs = w.static_specs()
    gpus = specs["gpus"]
    # [N/A] rows are dropped (name in the N/A set); good rows keep their vram.
    assert [g["name"] for g in gpus] == ["NVIDIA RTX 4090", "Second GPU"]
    assert gpus[0]["vram_mib"] == 24564 and gpus[0]["driver"] == "550.54"
    assert gpus[1]["vram_mib"] == 8192
    assert all(g["vendor"] == "nvidia" for g in gpus)


# --- capabilities_from_specs -------------------------------------------------------


def test_capabilities_base_and_docker(w):
    _reset(w)
    caps = w.capabilities_from_specs({"has_docker": True})
    assert caps == ["system", "host", "docker"]


def test_capabilities_podman_buildx_ci(w):
    _reset(w)
    caps = w.capabilities_from_specs({"has_podman": True, "has_buildx": True, "has_gitlab_runner": True})
    assert "podman" in caps
    assert {"build", "buildx", "multi-arch-build"} <= set(caps)
    assert "ci-runner" in caps


def test_capabilities_gpu_vendors(w):
    _reset(w)
    assert "nvidia-gpu" in w.capabilities_from_specs({"gpus": [{"vendor": "nvidia"}]})
    assert "cuda" in w.capabilities_from_specs({"gpus": [{"vendor": "nvidia"}]})
    assert {"amd-gpu", "rocm", "vulkan-compute"} <= set(w.capabilities_from_specs({"gpus": [{"vendor": "amd"}]}))
    assert "intel-igpu" in w.capabilities_from_specs({"gpus": [{"vendor": "intel"}]})
    assert {"apple-gpu", "metal", "mlx"} <= set(w.capabilities_from_specs({"gpus": [{"vendor": "apple"}]}))
    assert "gpu" not in w.capabilities_from_specs({"gpus": [{"vendor": "unknown"}]})


def test_capabilities_npu_flag_only(w):
    """The lspci flag path: has_npu from `lspci` matching IPU/NPU/Neural/XDNA."""
    _reset(w)
    caps = w.capabilities_from_specs({"has_npu": True})
    assert {"npu", "xdna"} <= set(caps)


@pytest.mark.xfail(strict=True, reason="defect: capabilities_from_specs ignores specs['npus']")
def test_capabilities_npus_list_tagged(w):
    """KNOWN DEFECT (pinned, not fixed): ``capabilities_from_specs`` ignores
    ``specs["npus"]`` entirely. The standalone ``system_watcher.py``
    (lines ~667-669) tags ``intel-npu``/``openvino``/``amd-npu`` from that
    list; this copy has no equivalent branch, so a host whose NPU is only
    discovered via ``/sys/class/accel`` never advertises an NPU-flavoured
    capability. xfail(strict=True) pins the gap: if the branch is ever added,
    this test XPASSES (strict) and the suite fails, forcing the standalone
    parity update.
    """
    _reset(w)
    caps = w.capabilities_from_specs({"npus": [{"vendor": "intel", "driver": "intel_vpu"}]})
    assert "intel-npu" in caps and "openvino" in caps


def test_capabilities_gpu_npu_kind_skipped(w):
    """gpus[] entries with kind=npu are skipped (NPU caps come from the flag)."""
    _reset(w)
    caps = w.capabilities_from_specs({"gpus": [{"vendor": "amd", "kind": "npu"}]})
    assert "amd-gpu" not in caps and "rocm" not in caps


def test_capabilities_ram_cpu_tiering(w):
    _reset(w)
    assert "ram-32g+" not in w.capabilities_from_specs({"ram_gb": 31.9})
    assert "ram-64g+" not in w.capabilities_from_specs({"ram_gb": 32})
    assert "ram-128g+" not in w.capabilities_from_specs({"ram_gb": 64})
    assert w.capabilities_from_specs({"ram_gb": 128}) == ["system", "host", "ram-32g+", "ram-64g+", "ram-128g+"]
    assert "cpu-16t+" not in w.capabilities_from_specs({"cpu_count": 15})
    assert "cpu-32t+" not in w.capabilities_from_specs({"cpu_count": 16})
    assert w.capabilities_from_specs({"cpu_count": 32}) == ["system", "host", "cpu-16t+", "cpu-32t+"]


def test_capabilities_macos_arm64(w):
    _reset(w)
    assert "macos" in w.capabilities_from_specs({"os": "Darwin"})
    assert "arm64" in w.capabilities_from_specs({"arch": "arm64"})
    assert "arm64" in w.capabilities_from_specs({"arch": "aarch64"})
    assert "arm64" not in w.capabilities_from_specs({"arch": "x86_64"})


def test_capabilities_missing_keys_default_safe(w):
    _reset(w)
    assert w.capabilities_from_specs({}) == ["system", "host"]


def test_capabilities_none_ram_crashes(w):
    """KNOWN DEFECT (characterised, not fixed): ``ram_gb=None`` crashes
    ``capabilities_from_specs`` with ``TypeError: '>=' not supported between
    instances of 'NoneType' and 'int'`` (line ~676). The guard
    ``specs.get("ram_gb", 0) >= 32`` only handles a MISSING key, not an
    explicit ``None`` value. A specs dict that carries ``"ram_gb": None``
    (e.g. from a host whose /proc/meminfo read failed and the key was set to
    None) would crash the whole register() call. Pinned with a bare
    pytest.raises so a future fix (treating None as 0) is caught.
    """
    _reset(w)
    with pytest.raises(TypeError, match=">="):
        w.capabilities_from_specs({"gpus": None, "ram_gb": None})


# --- _target_workers ------------------------------------------------------------------


def test_target_workers_uses_shared_fanout_policy(w, monkeypatch):
    """With hive.workers.fanout importable, the shared policy decides."""
    _reset(w)
    # The hive package is not installed in a standalone test run; inject the
    # real policy module under a fake dotted path so the import succeeds.
    fanout = importlib.util.spec_from_file_location(
        "hive.workers.fanout", str(Path(__file__).resolve().parent / "hive" / "workers" / "fanout.py")
    )
    fanout_mod = importlib.util.module_from_spec(fanout)
    hive_pkg = types.ModuleType("hive")
    workers_pkg = types.ModuleType("hive.workers")
    sys.modules["hive"] = hive_pkg
    sys.modules["hive.workers"] = workers_pkg
    sys.modules["hive.workers.fanout"] = fanout_mod
    try:
        fanout.loader.exec_module(fanout_mod)
        # 8 cores / 16 GB, idle, 1 GPU -> shared policy: min(4, 8) + 1 = 5
        assert w._target_workers({"cpu_count": 8, "ram_gb": 16.0, "gpus": ["g"]}, {"load_1min": 0.5}) == 5
        # Same shape, heavy load (load/cpu = 8/8 = 1.0 >= 0.9) -> shed 2 -> 3
        assert w._target_workers({"cpu_count": 8, "ram_gb": 16.0, "gpus": ["g"]}, {"load_1min": 8.0}) == 3
    finally:
        for name in ("hive", "hive.workers", "hive.workers.fanout"):
            sys.modules.pop(name, None)


def test_target_workers_inline_fallback_pins_divergence(w, monkeypatch):
    """The inline fallback (hive.workers.fanout not importable) pins the
    capacity/shed/clamp arithmetic.

    Pinned behaviour: the inline branch computes ``base = min(by_cpu, by_ram)
    + gpus`` with NO pre-cap, then sheds under load, then clamps to 1 at the
    end. The shared policy (hive.workers.fanout.desired_worker_count) caps
    ``base + gpus`` at 16 BEFORE shedding. The two diverge only when
    (a) the pre-cap would lower base below 16 AND
    (b) shedding would lower base below the pre-capped value.

    On the 64-core/256-GB/10-GPU shape the pre-cap is 16, so at high load
    both policies land at the same value (14). The divergence is pinned on a
    shape where the pre-cap is 10 (6 cores / 20 GB / 10 GPUs): at high load
    the shared policy caps to 10 then sheds 2 -> 8, while the inline branch
    computes min(3, 10) + 10 = 13, sheds 2 -> 11, clamps -> 11.
    """
    _reset(w)
    # Ensure fanout is not importable in this module's namespace.
    for name in list(sys.modules):
        if name.startswith("hive"):
            sys.modules.pop(name, None)
    assert w._target_workers({"cpu_count": 4, "ram_gb": 8, "gpus": []}, {}) == 2
    # load/cpu 0.75 -> shed 1: min(2,4) - 1 = 1
    assert w._target_workers({"cpu_count": 4, "ram_gb": 8}, {"load_1min": 3.0}) == 1
    # load/cpu 0.9 -> shed 2: max(1, min(2 - 2, 16)) = 1 (never below 1)
    assert w._target_workers({"cpu_count": 4, "ram_gb": 8}, {"load_1min": 3.6}) == 1
    # gpus add capacity, final clamp caps at 16 (idle: both policies agree).
    assert w._target_workers({"cpu_count": 64, "ram_gb": 256, "gpus": list(range(10))}, {}) == 16
    # At high load both policies agree on this shape (pre-cap 16, shed 2 -> 14).
    assert w._target_workers({"cpu_count": 64, "ram_gb": 256, "gpus": list(range(10))}, {"load_1min": 57.6}) == 14
    # Divergence pin: pre-cap is 10 (6 cores -> by_cpu=3, 20 GB -> by_ram=10,
    # +10 GPUs = 13, capped to 10 by shared policy). At load/cpu = 6/6 = 1.0
    # (>= 0.9), shared policy: cap to 10, shed 2 -> 8. Inline: min(3,10)+10=13,
    # shed 2 -> 11, clamp -> 11. Pinned to the inline value.
    assert w._target_workers({"cpu_count": 6, "ram_gb": 20, "gpus": list(range(10))}, {"load_1min": 6.0}) == 11


# --- register / heartbeat --------------------------------------------------------------


def test_register_success_shape(w, monkeypatch, capsys):
    _reset(w)
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    monkeypatch.setattr(w, "CLAIM_JOBS", False)
    monkeypatch.setattr(w, "static_specs", lambda: {"cpu_count": 8, "ram_gb": 16, "gpus": []})
    monkeypatch.setattr(w, "dynamic_load", lambda: {"load_1min": 1.0})
    # _target_workers with no fanout importable: inline fallback min(4, 8) = 4.
    for name in list(sys.modules):
        if name.startswith("hive"):
            sys.modules.pop(name, None)
    body = {"urn": "urn:agent:xyz"}
    calls = _install_http(monkeypatch, w, resp=_FakeResponse(200, json.dumps(body).encode()))
    w.register()
    assert w._urn == "urn:agent:xyz"
    assert "registered urn=urn:agent:xyz" in capsys.readouterr().out
    assert len(calls) == 1
    assert calls[0]["url"] == "http://bus:9000/v1/agents/register"
    sent = json.loads(calls[0]["body"])
    assert sent["kind"] == "system"
    assert sent["runtime"] == "system"
    assert sent["host"] == w.AGENT_HOST
    assert sent["pid"] == os.getpid()
    assert sent["model"] == "n/a" and sent["provider"] == "local"
    assert sent["autonomy_level"] == "interactive"
    assert sent["capabilities"] == ["system", "host"]
    assert sent["version"] == platform.platform()
    meta = sent["metadata"]
    assert meta["daemon"] == "system_watcher.py"
    assert meta["specs"] == {"cpu_count": 8, "ram_gb": 16, "gpus": []}
    assert meta["load"] == {"load_1min": 1.0}
    assert meta["target_workers"] == 4
    # register caches specs for the heartbeat target calc.
    assert w._STATIC_SPECS == {"cpu_count": 8, "ram_gb": 16, "gpus": []}


def test_register_claim_jobs_1_sets_autonomous(w, monkeypatch):
    _reset(w)
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    monkeypatch.setattr(w, "CLAIM_JOBS", True)
    monkeypatch.setattr(w, "static_specs", lambda: {})
    monkeypatch.setattr(w, "dynamic_load", lambda: {})
    for name in list(sys.modules):
        if name.startswith("hive"):
            sys.modules.pop(name, None)
    calls = _install_http(monkeypatch, w, resp=_FakeResponse(200, b'{"urn": "u2"}'))
    w.register()
    assert json.loads(calls[0]["body"])["autonomy_level"] == "autonomous"
    assert w._urn == "u2"


def test_register_replaces_cached_specs(w, monkeypatch):
    """A second register() must clear and repopulate _STATIC_SPECS."""
    _reset(w)
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    monkeypatch.setattr(w, "CLAIM_JOBS", False)
    w._STATIC_SPECS["stale"] = True
    monkeypatch.setattr(w, "static_specs", lambda: {"cpu_count": 2, "ram_gb": 4})
    monkeypatch.setattr(w, "dynamic_load", lambda: {})
    for name in list(sys.modules):
        if name.startswith("hive"):
            sys.modules.pop(name, None)
    _install_http(monkeypatch, w, resp=_FakeResponse(200, b'{"urn": "u3"}'))
    w.register()
    assert w._STATIC_SPECS == {"cpu_count": 2, "ram_gb": 4}
    assert "stale" not in w._STATIC_SPECS


def test_register_failure_exits_one(w, monkeypatch, capsys):
    """A non-200 register (including the HIVE_URL-unset code==0 path) exits 1.

    Note: _urn is a module-global that register() only ASSIGNS on success —
    it is never reset on failure, so a prior successful register's urn leaks
    into the failed one. Pinned: the global keeps its previous value.
    """
    _reset(w)
    w._urn = "urn:agent:previous"  # simulate a prior successful register
    monkeypatch.setattr(w, "HIVE_URL", "")  # _http returns (0, None)
    monkeypatch.setattr(w, "static_specs", lambda: {})
    monkeypatch.setattr(w, "dynamic_load", lambda: {})
    with pytest.raises(SystemExit) as exc:
        w.register()
    assert exc.value.code == 1
    out = capsys.readouterr().out
    assert "register failed code=0" in out
    # Pinned: _urn is NOT cleared on failure (leaks the prior value).
    assert w._urn == "urn:agent:previous"


def test_heartbeat_posts_load_and_target(w, monkeypatch):
    """heartbeat() POSTs load + capacity target using the cached specs."""
    _reset(w)
    monkeypatch.setattr(w, "HIVE_URL", "http://bus:9000")
    w._urn = "urn:agent:h1"
    w._STATIC_SPECS.clear()
    w._STATIC_SPECS.update({"cpu_count": 8, "ram_gb": 16, "gpus": []})
    load = {"load_1min": 2.0}
    monkeypatch.setattr(w, "dynamic_load", lambda: load)
    for name in list(sys.modules):
        if name.startswith("hive"):
            sys.modules.pop(name, None)
    calls = _install_http(monkeypatch, w, resp=_FakeResponse(200, b"null"))
    w.heartbeat()
    assert len(calls) == 1
    assert calls[0]["url"] == "http://bus:9000/v1/agents/heartbeat"
    assert calls[0]["method"] == "POST"
    sent = json.loads(calls[0]["body"])
    assert sent["urn"] == "urn:agent:h1"
    assert sent["metadata"]["load"] == load
    # 8 cores / 16 GB / no GPU / idle -> inline fallback min(4, 8) = 4.
    assert sent["metadata"]["target_workers"] == 4
