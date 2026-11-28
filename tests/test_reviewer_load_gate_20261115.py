"""The claim loop holds heavy work while every configured local reviewer engine is saturated (2026-11-15)."""

from __future__ import annotations

import json

from hive.workers import reviewer_load_gate as gate

LLAMA = "http://llama:8080"
VLLM = "http://vllm:8006"
ENV = {gate.ENDPOINTS_ENV: f"cerberus=llama:{LLAMA},tydeus=vllm:{VLLM}"}


def _fetcher(slots_busy=(True,), waiting=0):
    def fetch(url, timeout):
        if url.endswith("/slots"):
            return json.dumps([{"id": i, "is_processing": b} for i, b in enumerate(slots_busy)])
        return f'vllm:num_requests_waiting{{engine="0",model_name="m"}} {waiting}\n'

    return fetch


def setup_function(_):
    gate._cache.clear()


def test_off_when_unset_or_malformed():
    assert gate.reviewer_hold({}) == ""
    assert gate.reviewer_hold({gate.ENDPOINTS_ENV: "nonsense,x=bad:url,=llama:u"}) == ""
    assert gate.parse_endpoints("a=llama:http://h:1/, b=vllm:http://h:2") == [
        ("a", "llama", "http://h:1"),
        ("b", "vllm", "http://h:2"),
    ]


def test_held_only_when_every_engine_is_saturated():
    assert gate.reviewer_hold(ENV, now=1.0, fetch=_fetcher((True, True), waiting=9)).startswith(
        "reviewer engines saturated"
    )
    gate._cache.clear()
    assert gate.reviewer_hold(ENV, now=1.0, fetch=_fetcher((True, False), waiting=9)) == ""  # a free llama slot
    gate._cache.clear()
    assert gate.reviewer_hold(ENV, now=1.0, fetch=_fetcher((True, True), waiting=2)) == ""  # vllm queue short


def test_unreadable_engine_fails_open():
    def boom(url, timeout):
        raise OSError("down")

    assert gate.reviewer_hold(ENV, now=1.0, fetch=boom) == ""
    assert gate.llama_saturated("junk") is False and gate.llama_saturated([]) is False
    assert gate.vllm_saturated("", 8) is False


def test_probe_is_cached_for_the_window():
    calls = []

    def fetch(url, timeout):
        calls.append(url)
        return _fetcher((True,), waiting=9)(url, timeout)

    gate.reviewer_hold(ENV, now=100.0, fetch=fetch)
    gate.reviewer_hold(ENV, now=100.0 + gate.CACHE_SECS - 1, fetch=fetch)
    assert len(calls) == 2  # one probe per engine, not per call
    gate.reviewer_hold(ENV, now=100.0 + gate.CACHE_SECS + 1, fetch=fetch)
    assert len(calls) == 4


def test_vllm_threshold_is_tunable():
    env = {gate.ENDPOINTS_ENV: f"t=vllm:{VLLM}", gate.VLLM_WAITING_ENV: "3"}
    assert gate.reviewer_hold(env, now=1.0, fetch=_fetcher(waiting=3)) != ""
    gate._cache.clear()
    assert gate.reviewer_hold(env, now=1.0, fetch=_fetcher(waiting=2)) == ""


def test_whitespace_around_the_kind_does_not_turn_the_gate_off():
    assert gate.parse_endpoints("a = llama : http://h:1 , b=vllm: http://h:2/") == [
        ("a", "llama", "http://h:1"),
        ("b", "vllm", "http://h:2"),
    ]
