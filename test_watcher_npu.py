"""System watcher reports NPUs (operator 2026-11-03) so the GPU Status and Fleet Hosts panels show them."""

import importlib.util
import os
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parent / "system_watcher.py"
JS = (Path(__file__).resolve().parent / "static" / "dashboard.js").read_text()


@pytest.fixture
def watcher():
    spec = importlib.util.spec_from_file_location("system_watcher_npu", SRC)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module._npu_prev.clear()
    return module


#: ``system_watcher.py`` at the repo root and ``hive/workers/watcher.py`` carry
#: the SAME ``_collect_npus`` guard. A fix applied to only one copy is a real
#: regression risk, so the delta arithmetic below is exercised against BOTH.
WATCHER_SRCS = [
    Path(__file__).resolve().parent / "system_watcher.py",
    Path(__file__).resolve().parent / "hive" / "workers" / "watcher.py",
]


@pytest.fixture(params=WATCHER_SRCS, ids=["system_watcher", "hive_workers_watcher"])
def any_watcher(request):
    spec = importlib.util.spec_from_file_location("watcher_under_test", request.param)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module._npu_prev.clear()
    return module


def make_npu(root: Path, vendor: str, driver: str, busy: str | None = None) -> Path:
    dev = root / "class/accel/accel0/device"
    dev.mkdir(parents=True)
    (dev / "vendor").write_text(vendor + "\n")
    if busy is not None:
        (dev / "npu_busy_time_us").write_text(busy + "\n")
    drv = root / "drivers" / driver
    drv.mkdir(parents=True)
    os.symlink(drv, dev / "driver")
    return dev


def test_intel_npu_identified_from_sysfs(watcher, tmp_path):
    make_npu(tmp_path, "0x8086", "intel_vpu")
    [n] = watcher._collect_npus(str(tmp_path), now=1.0)
    assert (n["vendor"], n["name"], n["driver"], n["card_id"]) == ("intel", "Intel NPU", "intel_vpu", "accel0")
    assert "util_pct" not in n


def test_amd_xdna_identified(watcher, tmp_path):
    make_npu(tmp_path, "0x1022", "amdxdna")
    [n] = watcher._collect_npus(str(tmp_path), now=1.0)
    assert (n["vendor"], n["name"]) == ("amd", "AMD XDNA NPU")


def test_utilisation_from_busy_time_delta(watcher, tmp_path):
    dev = make_npu(tmp_path, "0x8086", "intel_vpu", busy="2000000")
    watcher._collect_npus(str(tmp_path), now=100.0)
    (dev / "npu_busy_time_us").write_text("4500000\n")  # 2.5 s busy over 10 s
    [n] = watcher._collect_npus(str(tmp_path), now=110.0)
    assert n["util_pct"] == 25.0


def test_same_timestamp_samples_do_not_divide_by_zero(any_watcher, tmp_path):
    """Two samples at the SAME `now` are a skipped delta, never a ZeroDivisionError.

    Review round 5/6 flagged `(now - prev[0])` as a possible division by zero.
    The guard is `now > prev[0]`, and for IEEE-754 doubles `a > b` implies
    `a - b != 0`, so the denominator cannot be zero when the branch is taken.
    Pinned by execution so a future refactor to `>=` (or an early-return that
    reports 0% instead of skipping) is caught: the second sample must simply
    carry no `util_pct`, the same shape as the first.
    """
    dev = make_npu(tmp_path, "0x8086", "intel_vpu", busy="2000000")
    [first] = any_watcher._collect_npus(str(tmp_path), now=100.0)
    assert "util_pct" not in first
    (dev / "npu_busy_time_us").write_text("4500000\n")
    [again] = any_watcher._collect_npus(str(tmp_path), now=100.0)  # identical timestamp
    assert "util_pct" not in again, again
    # The same-timestamp call still STORES its sample (4.5 s at t=100), so the
    # next real delta is measured from there, not from the first reading:
    # (7.0 - 4.5) s over 10 s = 25%. Skipping the delta must not skip the
    # sample, or a burst of same-timestamp polls would silently move the
    # baseline backwards and over-report the next interval.
    (dev / "npu_busy_time_us").write_text("7000000\n")
    [later] = any_watcher._collect_npus(str(tmp_path), now=110.0)
    assert later["util_pct"] == 25.0


def test_busy_counter_wrap_or_reset_reads_zero_not_a_huge_utilisation(any_watcher, tmp_path):
    """A counter that wraps/resets yields a NEGATIVE delta, clamped to 0.0.

    `npu_busy_time_us` is a free-running device counter; a driver reset or a
    wrap makes `cur < prev`. The clamp (`max(0.0, ...)`) is what keeps that from
    being reported as a nonsensical utilisation, so it is a load-bearing
    expression, not belt-and-braces. Fail-safe direction: a wrapped counter
    under-reports (0%), never invents load that would steer the fleet away.
    """
    dev = make_npu(tmp_path, "0x8086", "intel_vpu", busy="5000000000")
    any_watcher._collect_npus(str(tmp_path), now=100.0)
    (dev / "npu_busy_time_us").write_text("0\n")  # reset / wrapped
    [wrapped] = any_watcher._collect_npus(str(tmp_path), now=110.0)
    assert wrapped["util_pct"] == 0.0, wrapped
    # A genuine delta after the reset is measured from the reset sample.
    (dev / "npu_busy_time_us").write_text("2000000\n")
    [after] = any_watcher._collect_npus(str(tmp_path), now=120.0)
    assert after["util_pct"] == 20.0


def test_implausibly_fast_busy_counter_clamps_to_100(any_watcher, tmp_path):
    """Busy time growing FASTER than wall clock clamps to 100%, never thousands.

    This is the upper half of the same expression the wrap test pins the lower
    half of. A driver reset can leave the counter at a large value while the
    stored sample is tiny (or the clock can step backwards and shrink the
    interval), so the raw ratio can exceed 1 by orders of magnitude: 5 s of busy
    time over a 10 ms interval is 50000%. ``min(100.0, ...)`` is what keeps a
    utilisation percentage meaning a percentage; without it the dashboard and
    the fleet host card would print meaningless five-digit load.
    """
    dev = make_npu(tmp_path, "0x8086", "intel_vpu", busy="0")
    any_watcher._collect_npus(str(tmp_path), now=100.0)
    # 5 s of busy time over a 10 ms interval: physically impossible, 50000% raw.
    (dev / "npu_busy_time_us").write_text("5000000\n")
    [fast] = any_watcher._collect_npus(str(tmp_path), now=100.01)
    assert fast["util_pct"] == 100.0, fast


def test_no_accel_class_is_an_empty_list(watcher, tmp_path):
    assert watcher._collect_npus(str(tmp_path), now=1.0) == []


def test_capabilities_tag_intel_and_amd_npus(watcher):
    caps = watcher.capabilities_from_specs({"npus": [{"vendor": "intel"}], "has_npu": True})
    assert {"npu", "intel-npu", "openvino"} <= set(caps)
    caps = watcher.capabilities_from_specs({"npus": [{"vendor": "amd"}], "has_npu": True})
    assert {"npu", "amd-npu", "xdna"} <= set(caps)


def test_npu_in_gpus_list_does_not_get_gpu_capability_tags(watcher):
    caps = watcher.capabilities_from_specs(
        {"gpus": [{"vendor": "intel", "kind": "npu"}], "npus": [{"vendor": "intel"}], "has_npu": True}
    )
    assert "intel-npu" in caps and "intel-igpu" not in caps and "gpu" not in caps


def test_dashboard_gpu_status_and_fleet_hosts_include_npus():
    assert "g.kind==='npu'" in JS
    assert "(g.isNpu?'NPU ':'')" in JS
    assert "g.kind==='npu'?(g.name||'NPU')" in JS
