"""Authoritative capacity targets are allow-listed (INBOX item 22).

A live pool loop used to mark every host's `set_target_workers` authoritative,
so the reconciler would apply a target nobody asked it to touch. Now only a
host in `HIVE_CP_POOL_LIVE_HOSTS` is authoritative; unset means none, and
`dry_run` never is. The safety rails of the policy itself (clamp, one step,
holds) are pinned by the capacity tests already.
"""

from __future__ import annotations

from hive.cp import pool

NOW = 1_800_000_000.0
HOST = "hydra"


def _record(host: str = HOST) -> pool.HostRecord:
    return pool.HostRecord(host, 8, 32.0, last_heartbeat=NOW)


def _numbers():
    return {"load1": 0.1, "mem_available_gb": 28.0, "queue_pressure": 8, "overrides": {}}


def _decisions(mode: str, host: str = HOST):
    manager = pool.PoolManager(pool.PoolConfig(mode=mode))
    # the host is currently told to run one worker; a queue is waiting
    manager._host(host).capacity_target = 1
    manager._host(host).capacity_decided_at = NOW - pool.CAPACITY_DWELL_S - 1
    return manager._capacity_decisions(_record(host), [], {host: _numbers()}, now=NOW)


def test_dry_run_is_never_authoritative(monkeypatch):
    monkeypatch.setenv(pool.POOL_LIVE_HOSTS_ENV, HOST)
    decisions = _decisions("dry_run")
    assert decisions and decisions[0].outcome["authoritative"] is False


def test_live_without_the_allow_list_is_not_authoritative(monkeypatch):
    monkeypatch.delenv(pool.POOL_LIVE_HOSTS_ENV, raising=False)
    decisions = _decisions("live")
    assert decisions and decisions[0].outcome["authoritative"] is False


def test_live_with_the_host_listed_is_authoritative(monkeypatch):
    monkeypatch.setenv(pool.POOL_LIVE_HOSTS_ENV, f"other,{HOST}")
    decisions = _decisions("live")
    assert decisions and decisions[0].outcome["authoritative"] is True


def test_a_host_missing_from_the_list_is_not_authoritative(monkeypatch):
    monkeypatch.setenv(pool.POOL_LIVE_HOSTS_ENV, "other")
    decisions = _decisions("live")
    assert decisions and decisions[0].outcome["authoritative"] is False


def test_the_live_host_list_is_parsed_case_insensitively():
    assert pool.pool_live_hosts({pool.POOL_LIVE_HOSTS_ENV: " HYDRA , other "}) == frozenset({"hydra", "other"})
    assert pool.pool_live_hosts({}) == frozenset()


def test_pythia_and_cyclops_are_held_out_of_the_worker_set():
    for host in ("pythia", "cyclops"):
        target, reason, _inputs = pool.capacity_target(
            _record(host),
            load1=0.1,
            mem_available_gb=28.0,
            queue_pressure=8,
            overrides={},
            current_target=2,
            now=NOW,
        )
        assert reason == "hold:controller", (host, reason)
        # a controller runs no workers: the policy returns 0, never a target
        assert target == 0


def test_a_max_workers_zero_host_is_never_grown():
    target, reason, _inputs = pool.capacity_target(
        _record(),
        load1=0.1,
        mem_available_gb=28.0,
        queue_pressure=8,
        overrides={"max_workers": 0},
        current_target=2,
        now=NOW,
    )
    # max_workers 0 is stricter than a hold: the host is forced to 0 and can
    # never grow, so a drained host does not keep running work
    assert target == 0
    assert reason
