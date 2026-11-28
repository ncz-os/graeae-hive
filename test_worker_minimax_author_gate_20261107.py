"""Worker authoring gate: no MiniMax author while the Token Plan budget says so (operator 2026-11-07).

The ladder's flash / minimax rungs and explicit MiniMax pins are substituted
(DeepSeek off-peak, MiMo or the local coder in DeepSeek's peak window) when
``minimax_budget.verdict`` says ``authoring: False``. Reviews never pass
through ``escalation_agent`` and are untouched.
"""

from __future__ import annotations

import calendar
import json
import time

from test_time_units_20261031 import _worker


def _gm(y, m, d, h):
    return time.gmtime(calendar.timegm((y, m, d, h, 0, 0, 0, 0, 0)))


SAT = _gm(2026, 11, 7, 15)  # weekend: DeepSeek off-peak
WED_PEAK = _gm(2026, 11, 11, 7)


def _setup(monkeypatch, tmp_path, remains):
    worker = _worker(monkeypatch)
    monkeypatch.setenv("HIVE_WORKER_STATE_DIR", str(tmp_path))
    monkeypatch.setattr(worker, "cooldown_active", lambda now=None: None)
    monkeypatch.setattr(worker, "_fetch_minimax_remains", lambda: remains)
    monkeypatch.setitem(worker._mimo_cache, "budget", None)
    monkeypatch.setattr(worker, "ZODER_AGENT", "coder")
    return worker


def test_flash_preference_goes_to_deepseek_when_weekly_is_tight(monkeypatch, tmp_path):
    reset = calendar.timegm((2026, 11, 13, 0, 2, 0, 0, 0, 0))
    worker = _setup(monkeypatch, tmp_path, {"interval": 80.0, "weekly": 19.0, "weekly_reset": float(reset)})
    job = {"id": "j1", "preferred_models": ["MiniMax-M3.1-Flash"]}
    assert worker.escalation_agent(job, now_utc=SAT) == "deepseek"
    # the sample was recorded in the host-local history the budget reads
    lines = (tmp_path / "minimax-usage.jsonl").read_text().splitlines()
    assert json.loads(lines[-1])["weekly_remaining_pct"] == 19.0


def test_explicit_minimax_pin_is_substituted_in_peak(monkeypatch, tmp_path):
    reset = calendar.timegm((2026, 11, 13, 0, 2, 0, 0, 0, 0))
    worker = _setup(monkeypatch, tmp_path, {"interval": 80.0, "weekly": 19.0, "weekly_reset": float(reset)})
    monkeypatch.setattr(worker, "mimo_alternate_available", lambda: True)
    job = {"id": "j2", "required_capabilities": ["route:minimax"]}
    assert worker.escalation_agent(job, now_utc=WED_PEAK) == worker.MIMO_AGENT


def test_healthy_budget_keeps_minimax_flash(monkeypatch, tmp_path):
    reset = calendar.timegm((2026, 11, 13, 0, 2, 0, 0, 0, 0))
    worker = _setup(monkeypatch, tmp_path, {"interval": 90.0, "weekly": 90.0, "weekly_reset": float(reset)})
    job = {"id": "j3", "preferred_models": ["MiniMax-M3.1-Flash"]}
    assert worker.escalation_agent(job, now_utc=SAT) == "minimax_flash"


def test_unknown_quota_keeps_the_old_behaviour(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path, None)
    job = {"id": "j4", "preferred_models": ["MiniMax-M3.1-Flash"]}
    assert worker.escalation_agent(job, now_utc=SAT) == "minimax_flash"


def test_gate_can_be_switched_off(monkeypatch, tmp_path):
    reset = calendar.timegm((2026, 11, 13, 0, 2, 0, 0, 0, 0))
    worker = _setup(monkeypatch, tmp_path, {"interval": 80.0, "weekly": 19.0, "weekly_reset": float(reset)})
    monkeypatch.setenv("HIVE_MINIMAX_AUTHOR_GATE", "0")
    job = {"id": "j5", "preferred_models": ["MiniMax-M3.1-Flash"]}
    assert worker.escalation_agent(job, now_utc=SAT) == "minimax_flash"


def test_non_minimax_rungs_never_read_the_quota(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path, None)
    monkeypatch.setattr(worker, "_fetch_minimax_remains", lambda: (_ for _ in ()).throw(AssertionError("read")))
    assert worker.escalation_agent({"id": "j6", "preferred_models": ["deepseek-flash"]}, now_utc=SAT) == "deepseek"
    assert worker.escalation_agent({"id": "j7"}, now_utc=SAT) == "coder"


def test_refresh_jobs_no_longer_prefer_minimax():
    from hive.cp import live_mergetrain

    spec = live_mergetrain.refresh_spec(repo="r", branch="b", target="t", target_tip="a" * 40, job_id="j")
    assert spec["preferred_models"] == ["deepseek-flash"]


def test_interval_reading_survives_a_missing_weekly_figure(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path, None)
    monkeypatch.setattr(
        worker, "_fetch_minimax_remains", lambda: {"interval": 12.0, "weekly": None, "weekly_reset": None}
    )
    assert worker._fetch_minimax_interval_pct() == 12.0
    # no weekly figure: no budget verdict, so the gate keeps the old behaviour
    assert worker.minimax_author_hold() == ""
    assert (
        worker.escalation_agent({"id": "j8", "preferred_models": ["MiniMax-M3.1-Flash"]}, now_utc=SAT)
        == "minimax_flash"
    )


def test_corrupt_history_file_never_raises(monkeypatch, tmp_path):
    reset = calendar.timegm((2026, 11, 13, 0, 2, 0, 0, 0, 0))
    worker = _setup(monkeypatch, tmp_path, {"interval": 80.0, "weekly": 19.0, "weekly_reset": float(reset)})
    (tmp_path / "minimax-usage.jsonl").write_bytes(b"\xff\xfe\x00garbage\n{not json\n")
    assert worker.escalation_agent({"id": "j9", "preferred_models": ["MiniMax-M3.1-Flash"]}, now_utc=SAT) == "deepseek"
