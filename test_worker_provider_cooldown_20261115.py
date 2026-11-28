"""Worker provider cooldown covers Muse, not only MiniMax (live 2026-11-15 19:13Z).

28 fix-round authors started in one second on the Muse contributor route. 14 died in ~30 s with "The selected model
provider rate-limited the request", were classed no_commits_author (a spent round), and the retry went to the same rung
because the cooldown and the ladder skip were MiniMax-only.
"""

from __future__ import annotations

import calendar
import json
import time

from test_time_units_20261031 import _worker

MUSE = "muse-spark-1.3-contributor"
LIMIT_TEXT = "The selected model provider rate-limited the request. Wait, review quota, or choose another provider."
SAT = time.gmtime(1794682800)  # Saturday: DeepSeek off-peak


def _record(model: str, error: str) -> str:
    """zoder's final loop line: the author is per ITERATION, there is no top-level model."""
    entry = {"author_model": model, "author_outcome": "failed", "author_error": error, "blocking_findings": 0}
    return json.dumps({"final_verdict": "reviewer_unavailable", "resolved": False, "iterations": [entry]})


def _setup(monkeypatch, tmp_path):
    worker = _worker(monkeypatch)
    monkeypatch.setenv("HIVE_WORKER_STATE_DIR", str(tmp_path))
    monkeypatch.setattr(worker, "cooldown_active", lambda now=None: None)
    monkeypatch.setattr(worker, "minimax_author_hold", lambda now=None: "")
    monkeypatch.setattr(worker, "ZODER_AGENT", "coder")
    monkeypatch.setattr(worker, "ZODER_LADDER", ["coder", "muse_contrib", "deepseek"])
    return worker


def test_a_muse_rate_limit_is_detected(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    assert worker.provider_limit(_record(MUSE, LIMIT_TEXT)) == ("muse", MUSE)


def test_a_muse_run_that_failed_for_another_reason_is_not_a_limit(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    assert worker.provider_limit(_record(MUSE, "the author produced no diff")) is None


def test_minimax_is_still_detected_as_minimax(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    flat = json.dumps({"model": "MiniMax-M3", "error": "Token Plan usage limit reached (2056)"})
    assert worker.provider_limit(flat) == ("minimax", "MiniMax-M3")


def test_another_models_rate_limit_is_not_muse(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    assert worker.provider_limit(_record("deepseek-flash", LIMIT_TEXT)) is None


def test_the_launched_muse_alias_with_a_rate_limit_line_is_detected(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    assert worker.provider_limit("", "muse_contrib", LIMIT_TEXT) == ("muse", "Muse")


def test_the_report_is_provider_rate_limited_with_a_short_hold(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    fields = worker.report_provider_cooldown("j1", MUSE, "failed", {}, now=1000.0, provider="muse")
    assert fields["failure_reason"] == "provider_rate_limited"
    assert "Muse rungs are held off for ~5 min" in fields["error"]
    marker = worker.read_cooldown("muse", now=1001.0)
    assert marker is not None and marker["expires_at"] - marker["created_at"] == worker.MUSE_COOLDOWN_SECS
    assert worker.read_cooldown("minimax", now=1001.0) is None  # the other provider is not touched


def test_the_muse_rung_is_skipped_while_muse_is_cooled(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    job = {"id": "j2", "retry_count": 1}  # coder, then muse_contrib
    assert worker.escalation_agent(job, now_utc=SAT) == "muse_contrib"
    worker.write_cooldown(MUSE, reason="test", provider="muse", ttl_secs=300.0, now=calendar.timegm(SAT))
    assert worker.escalation_agent(job, now_utc=SAT) != "muse_contrib"
    assert worker.escalation_agent(job, now_utc=SAT) == "deepseek"  # off-peak substitute


def test_an_explicit_muse_pin_is_skipped_while_cooled(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    worker.write_cooldown(MUSE, reason="test", provider="muse", ttl_secs=300.0, now=calendar.timegm(SAT))
    job = {"id": "j3", "required_capabilities": ["route:muse_contrib"]}
    assert worker.escalation_agent(job, now_utc=SAT) != "muse_contrib"


def test_other_rungs_are_not_held_by_a_muse_cooldown(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    worker.write_cooldown(MUSE, reason="test", provider="muse", ttl_secs=300.0, now=calendar.timegm(SAT))
    assert worker.escalation_agent({"id": "j4", "retry_count": 0}, now_utc=SAT) == "coder"
    assert worker.escalation_agent({"id": "j5", "retry_count": 2}, now_utc=SAT) == "deepseek"


def test_the_muse_rung_comes_back_when_the_hold_lapses(monkeypatch, tmp_path):
    worker = _setup(monkeypatch, tmp_path)
    sat = calendar.timegm(SAT)
    worker.write_cooldown(MUSE, reason="test", provider="muse", ttl_secs=300.0, now=sat - 400)
    assert worker.escalation_agent({"id": "j6", "retry_count": 1}, now_utc=SAT) == "muse_contrib"
