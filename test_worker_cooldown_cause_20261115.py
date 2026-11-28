"""Cause-keyed provider health in the worker (2026-11-15, token-waste order).

Usage ledger 11-09..11-15: arcee glm-5.3 failed 443 of 443 calls (HTTP 402), deepseek-v4-pro 19 of 19, muse_contrib 770 of
964. A failed attempt's CAUSE decides what happens next: a short rate limit is waited out on the same provider, a broken
route is skipped until a probe passes, and an author turn that changed nothing is the author's failure, not the reviewer's.
"""

from __future__ import annotations

import calendar
import time

from test_worker_provider_cooldown_20261115 import MUSE, SAT, _setup

NOW = float(calendar.timegm(SAT))


def test_the_cause_of_a_failure_is_classified(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    cases = {
        "The selected model provider rate-limited the request": "rate_limit",
        "HTTP 429 too many requests": "rate_limit",
        "Token Plan usage limit reached (2056)": "rate_limit",
        "This request exceeds the selected model's context window": "window",
        "HTTP 402 insufficient_credits": "auth",
        "invalid api key": "auth",
        "HTTP 503 service unavailable": "server",
        "upstream overloaded": "server",
        "request timeout: no response in 120s": "transport",
        "connection reset by peer": "transport",
        "no commits on top of base abc": "other",
        "": "other",
        None: "other",
    }
    for text, cause in cases.items():
        assert w.classify_error_cause(text) == cause, text


def test_route_provider_maps_agents_and_model_ids(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    assert w.route_provider("muse_contrib") == "muse"
    assert w.route_provider(MUSE) == "muse"
    assert w.route_provider("minimax_flash") == "minimax"
    assert w.route_provider("MiniMax-M3") == "minimax"
    assert w.route_provider("mimo_flash") == "mimo"
    assert w.route_provider("deepseek") == "deepseek"
    assert w.route_provider("zai-org/glm-5.3") == "arcee"
    assert w.route_provider("coder") is None
    assert w.route_provider("") is None


# --- bounded wait on the same provider -------------------------------------------------------------------------


def test_a_short_rate_limit_hold_is_waited_out_on_the_same_provider(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    slept = []
    monkeypatch.setattr(w, "_cooldown_sleep", slept.append)
    w.write_cooldown(MUSE, reason="t", provider="muse", ttl_secs=30.0, now=NOW)
    job = {"id": "w1", "retry_count": 1}  # coder, then muse_contrib
    assert w.escalation_agent(job, now_utc=SAT) == "muse_contrib"  # stayed on Muse, did not climb to deepseek
    assert slept == [30.0]


def test_a_long_hold_is_substituted_not_waited(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    slept = []
    monkeypatch.setattr(w, "_cooldown_sleep", slept.append)
    w.write_cooldown(MUSE, reason="t", provider="muse", ttl_secs=300.0, now=NOW)
    assert w.escalation_agent({"id": "w2", "retry_count": 1}, now_utc=SAT) == "deepseek"
    assert slept == []
    # MiniMax's quota window is an hour: never waited
    marker = {"expires_at": NOW + 3600, "cause": "rate_limit"}
    assert w.await_cooldown(marker, now=NOW) is False and slept == []


def test_only_a_rate_limit_cause_waits(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    slept = []
    monkeypatch.setattr(w, "_cooldown_sleep", slept.append)
    for cause in ("window", "server", "transport", "auth", "other"):
        assert w.await_cooldown({"expires_at": NOW + 20, "cause": cause}, now=NOW) is False, cause
    assert slept == []
    assert w.await_cooldown({"expires_at": NOW + 20}, now=NOW) is True  # a marker with no cause is a rate limit
    assert slept == [20.0]
    assert w.await_cooldown(None, now=NOW) is False
    assert w.await_cooldown({"expires_at": NOW - 5, "cause": "rate_limit"}, now=NOW) is False


def test_the_cooldown_marker_records_the_cause(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    w.report_provider_cooldown("j1", MUSE, "failed", {}, now=NOW, provider="muse")
    assert w.read_cooldown("muse", now=NOW + 1)["cause"] == "rate_limit"


# --- dead routes -----------------------------------------------------------------------------------------------


def _fail(w, provider, n, cause="auth", start=NOW):
    for i in range(n):
        w.record_route_outcome(provider, False, cause, now=start + i)


def test_six_straight_infra_failures_make_a_route_dead(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    _fail(w, "arcee", 5)
    assert w.route_dead("arcee", now=NOW + 10) is None  # not enough evidence
    _fail(w, "arcee", 1, start=NOW + 5)
    dead = w.route_dead("arcee", now=NOW + 10)
    assert dead and dead["failures"] == 6 and dead["causes"] == ["auth"]


def test_a_success_or_the_jobs_own_failure_breaks_the_streak(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    _fail(w, "muse", 5)
    w.record_route_outcome("muse", True, now=NOW + 6)
    _fail(w, "muse", 5, start=NOW + 7)
    assert w.route_dead("muse", now=NOW + 20) is None
    _fail(w, "mimo", 5, cause="server")
    w.record_route_outcome("mimo", False, "other", now=NOW + 6)  # no diff: the job's fault, not the route's
    w.record_route_outcome("mimo", False, "server", now=NOW + 7)
    assert w.route_dead("mimo", now=NOW + 20) is None


def test_rate_limits_and_window_errors_do_not_kill_a_route(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    _fail(w, "muse", 8, cause="rate_limit")
    _fail(w, "minimax", 8, cause="window")
    assert w.route_dead("muse", now=NOW + 20) is None
    assert w.route_dead("minimax", now=NOW + 20) is None


def test_a_dead_route_is_probed_again_after_the_ttl(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    _fail(w, "arcee", 6)
    assert w.route_dead("arcee", now=NOW + 60)
    assert w.route_dead("arcee", now=NOW + 5 + w.DEAD_TTL_SECS) is None  # half-open: one probe is allowed
    w.record_route_outcome("arcee", False, "auth", now=NOW + 5 + w.DEAD_TTL_SECS)  # the probe failed too
    assert w.route_dead("arcee", now=NOW + 10 + w.DEAD_TTL_SECS)  # dead again for another TTL
    w.record_route_outcome("arcee", True, now=NOW + 20 + w.DEAD_TTL_SECS)  # a later probe passed
    assert w.route_dead("arcee", now=NOW + 21 + w.DEAD_TTL_SECS) is None


def test_the_escalation_skips_a_dead_rung(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setattr(w, "mimo_alternate_available", lambda: False)
    _fail(w, "muse", 6, cause="server", start=NOW - 100)
    job = {"id": "d1", "retry_count": 1}  # would be muse_contrib
    assert w.escalation_agent(job, now_utc=SAT) == "deepseek"  # off-peak substitute
    peak_epoch = calendar.timegm((2026, 11, 16, 7, 0, 0))  # Monday 07:00 UTC, DeepSeek 2x
    _fail(w, "muse", 6, cause="server", start=peak_epoch - 100)
    assert (
        w.escalation_agent(job, now_utc=time.gmtime(peak_epoch)) == "coder"
    )  # never spend peak DeepSeek on a substitute
    assert w.escalation_agent({"id": "d2", "retry_count": 0}, now_utc=SAT) == "coder"  # untouched rung


def test_a_dead_substitute_is_not_chosen(monkeypatch, tmp_path):
    w = _setup(monkeypatch, tmp_path)
    monkeypatch.setattr(w, "mimo_alternate_available", lambda: False)
    _fail(w, "muse", 6, cause="server", start=NOW - 100)
    _fail(w, "deepseek", 6, cause="transport", start=NOW - 100)
    assert w.escalation_agent({"id": "d3", "retry_count": 1}, now_utc=SAT) == "coder"
