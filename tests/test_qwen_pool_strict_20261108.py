"""Which claims take a qwen38 GPU slot, and the engine-measured gate (operator 2026-11-08).

Ported 2026-11-09 onto the role-slot registry (the dep-0375 merge): the same
assertions as the scheduler-era version of this file, now against
``hive.cp.gpu_slots`` -- the registry's pool role replaces the QWEN_POOL_*
constants, and the ``HIVE_QWEN_ENGINE_*`` gate env names/defaults are the
deployed contract, unchanged. The names and scenario matrix are kept so
``test_local_reviewer_pins_still_load_the_shared_engine`` stays findable.
"""

import asyncio

from hive.core import role_slots
from hive.cp import gpu_slots

#: The shared qwen38 GPU pool as a registry fact (the historical numbers:
#: 10 authoring / 13 total over a 16-slot engine with 3 reserved).
QWEN = role_slots.RoleSlot(
    name="author.local-gpu",
    capabilities=frozenset({"author"}),
    cost_class="local",
    spill_rank=10,
    hard_cap_reason="gpu_slots",
    models=("qwen38",),
    providers=("custom.coder", "local", "tydeus-coder"),
    metadata={"pool_default": True, "pool_author_ceiling": 10, "pool_hard_ceiling": 13, "pool_reserve": 3},
)
CAPS = gpu_slots.role_caps(QWEN)


def test_unpinned_and_qwen_pinned_work_takes_a_slot_whatever_its_kind():
    for kind in ("review:build:zeroclaw", "verify:build:zeroclaw", "build:zeroclaw"):
        # kind is deliberately not an input (the reserve split lives in pool_allows);
        # the loop keeps the original scenario matrix.
        assert gpu_slots.claim_takes_slot("qwen38", None, QWEN)
        assert gpu_slots.claim_takes_slot("qwen38", ["qwen38"], QWEN)
        assert kind


def test_work_pinned_to_another_route_takes_no_slot_reviews_included():
    for model in ("mimo-v2.6-flash", "deepseek-flash", "muse-spark-1.3-contributor", "gpt-oss-20b"):
        for kind in ("build:zeroclaw", "review:build:zeroclaw", "verify:build:zeroclaw"):
            assert not gpu_slots.claim_takes_slot("qwen38", [model], QWEN)
            assert kind


def test_local_reviewer_pins_still_load_the_shared_engine():
    """A review pinned to cerberus-reviewer/tydeus-reviewer is driven by the qwen38 coder agent (claimed_runtime
    zoder:coder): 9 such claims were under 5 minutes old with the engine gate closed (2026-11-08)."""
    for model in ("cerberus-reviewer", "tydeus-reviewer"):
        for kind in ("build:zeroclaw", "review:build:zeroclaw", "verify:build:zeroclaw"):
            assert gpu_slots.claim_takes_slot("qwen38", [model], QWEN)
            assert kind


def test_a_non_qwen_worker_never_takes_a_slot():
    assert not gpu_slots.claim_takes_slot("deepseek-flash", ["qwen38"], QWEN)


def test_leases_of_gpu_work_never_exceed_the_hard_max():
    occupancy = 0
    for kind in ["review:build:zeroclaw"] * 20 + ["build:zeroclaw"] * 20:
        if gpu_slots.claim_takes_slot("qwen38", None, QWEN) and gpu_slots.pool_allows(kind, occupancy, CAPS):
            occupancy += 1
    assert occupancy == 13  # the historical QWEN_POOL_HARD_MAX
    assert occupancy == CAPS.hard_ceiling


def _gate(monkeypatch, load, limit="18", url="http://engine.example/metrics"):
    gpu_slots._ENGINE_CACHE.update({"at": 0.0, "load": None})
    monkeypatch.setattr(gpu_slots, "_engine_load_blocking", lambda u, timeout=1.5: load)
    monkeypatch.setenv(gpu_slots.ENGINE_METRICS_ENV, url)
    monkeypatch.setenv(gpu_slots.ENGINE_MAX_QUEUE_ENV, limit)
    return asyncio.run(gpu_slots.engine_has_room(now=1000.0))


def test_the_engine_gate_closes_when_running_plus_waiting_reach_the_limit(monkeypatch):
    assert _gate(monkeypatch, (16.0, 2.0)) is False
    assert _gate(monkeypatch, (16.0, 27.0)) is False
    assert _gate(monkeypatch, (10.0, 0.0)) is True


def test_the_engine_gate_fails_open(monkeypatch):
    assert _gate(monkeypatch, None) is True  # unreadable metrics
    gpu_slots._ENGINE_CACHE.update({"at": 0.0, "load": None})
    monkeypatch.delenv(gpu_slots.ENGINE_METRICS_ENV, raising=False)
    monkeypatch.delenv(gpu_slots.METRICS_ENV, raising=False)
    assert asyncio.run(gpu_slots.engine_has_room(now=1.0)) is True  # not configured


def test_the_metrics_parser_reads_vllm_text(monkeypatch):
    text = 'vllm:num_requests_running{engine="0",model_name="m"} 16.0\nvllm:num_requests_waiting{engine="0",model_name="m"} 3.0\n'

    class _R:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return text.encode()

    import urllib.request as rq

    monkeypatch.setattr(rq, "urlopen", lambda url, timeout=1.5: _R())
    assert gpu_slots._engine_load_blocking("http://x/metrics") == (16.0, 3.0)
