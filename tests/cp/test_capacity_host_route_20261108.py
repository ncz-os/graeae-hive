"""GET /v1/cp/capacity/<host>: the per-host payload the reconciler consumes (INBOX 22).

The fleet-ops reconciler (gitops/zeroclaw/hive_workers_count.py ``--from-bus``)
fetches ``GET <bus>/v1/cp/capacity/<host>`` and reads EXACTLY
``{host, target_workers, current_workers, authoritative, reason, updated_at,
ttl_s}``: ``authoritative`` must be the JSON true (its check is
``is not True`` -> fall back), ``updated_at`` must be an ISO-8601 STRING (its
``_iso_epoch`` reads strings only; an epoch float is "unusable"), and
``ttl_s`` a positive int. The list endpoint's row shape
(``target``/``current``/``decided_at``) is NOT that contract, so the per-host
route translates it. These tests replay the consumer's own parsing so the two
sides cannot drift apart silently again.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import sqlite3

import pytest
from fastapi import HTTPException

from hive.bus.routers import cp_capacity
from hive.cp import runner
from hive.cp.lifecycle import DDL

#: The exact key set the reconciler's payload docstring names.
CONTRACT_KEYS = {
    "host",
    "target_workers",
    "current_workers",
    "authoritative",
    "reason",
    "updated_at",
    "ttl_s",
}


def _iso_epoch(value) -> float | None:
    """A copy of the reconciler's ``_iso_epoch``: ISO strings only, never raises."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        stamp = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=datetime.UTC)
    return stamp.timestamp()


def _store(path: str, *, ledger=(), decisions=()) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute(runner.POOL_LEDGER_DDL)
        for host, target, decided_at in ledger:
            conn.execute(
                "INSERT INTO pool_host_ledger (host, capacity_target, capacity_decided_at, updated_at) "
                "VALUES (?, ?, ?, ?)",
                (host, target, decided_at, decided_at),
            )
        for job_id, action, outcome, created_at in decisions:
            conn.execute(
                "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
                "VALUES (?, ?, 'pool_manager', 'capacity_target', ?, 'automatic', 'dry_run', '{}', ?, ?)",
                (f"d-{(outcome or {}).get('host')}-{created_at}", job_id, action, json.dumps(outcome), created_at),
            )
        conn.commit()
    finally:
        conn.close()


_PATH = [""]


def _call(monkeypatch):
    from contextlib import asynccontextmanager

    import aiosqlite

    path = _PATH[0]

    @asynccontextmanager
    async def _cp():
        conn = await aiosqlite.connect(path)
        try:
            yield conn
        finally:
            await conn.close()

    monkeypatch.setattr(cp_capacity, "cp_connection", _cp)


def _payload(monkeypatch, tmp_path, *, host="hydra", lookup=None, ledger=(), decisions=()):
    path = str(tmp_path / "cp.db")
    _PATH[0] = path
    _store(path, ledger=ledger, decisions=decisions)
    _call(monkeypatch)
    return asyncio.run(cp_capacity.get_cp_capacity_host(lookup or host))


def test_the_payload_carries_exactly_the_reconcilers_keys(tmp_path, monkeypatch):
    payload = _payload(
        monkeypatch,
        tmp_path,
        ledger=[("hydra", 4, 100.0)],
        decisions=[
            (
                "j1",
                "set_target_workers",
                {
                    "host": "hydra",
                    "target": 4,
                    "current": 2,
                    "reason": "grow:queue",
                    "mode": "live",
                    "authoritative": True,
                },
                100.0,
            )
        ],
    )
    assert set(payload) == CONTRACT_KEYS
    assert payload["host"] == "hydra"
    assert payload["target_workers"] == 4 and isinstance(payload["target_workers"], int)
    assert payload["current_workers"] == 2
    assert payload["authoritative"] is True
    assert payload["reason"] == "grow:queue"


def test_updated_at_is_an_iso_string_the_reconciler_can_parse(tmp_path, monkeypatch):
    # The consumer's _iso_epoch reads strings only: an epoch float means
    # "unusable updated_at" and the host silently falls back to its local
    # formula -- so the route must speak ISO-8601.
    payload = _payload(
        monkeypatch,
        tmp_path,
        ledger=[("hydra", 4, 100.0)],
        decisions=[
            (
                "j1",
                "set_target_workers",
                {"host": "hydra", "target": 4, "current": 2, "reason": "grow:queue", "authoritative": True},
                100.0,
            )
        ],
    )
    assert isinstance(payload["updated_at"], str)
    assert _iso_epoch(payload["updated_at"]) == pytest.approx(100.0)
    assert _iso_epoch(100.0) is None, "a bare epoch float must NOT parse -- the contract is a string"


def test_ttl_s_is_the_positive_int_the_reconciler_freshness_check_reads(tmp_path, monkeypatch):
    payload = _payload(
        monkeypatch,
        tmp_path,
        ledger=[("hydra", 4, 100.0)],
        decisions=[
            (
                "j1",
                "set_target_workers",
                {"host": "hydra", "target": 4, "reason": "grow:queue", "authoritative": True},
                100.0,
            )
        ],
    )
    assert isinstance(payload["ttl_s"], int) and not isinstance(payload["ttl_s"], bool)
    assert payload["ttl_s"] >= 1
    assert payload["ttl_s"] == 900, "the CP refresh cycle the reconciler's default names"


def test_an_unknown_host_is_not_found(tmp_path, monkeypatch):
    path = str(tmp_path / "cp.db")
    _PATH[0] = path
    _store(path, ledger=[("hydra", 4, 100.0)], decisions=[])
    _call(monkeypatch)
    with pytest.raises(HTTPException) as exc:
        asyncio.run(cp_capacity.get_cp_capacity_host("cerberus"))
    assert exc.value.status_code == 404


def test_the_host_match_ignores_case(tmp_path, monkeypatch):
    # AGENT_HOST on the worker can differ in case from the ledger's canonical
    # name; the reconciler must not silently fall back over a case difference.
    payload = _payload(
        monkeypatch,
        tmp_path,
        lookup="HYDRA",
        ledger=[("hydra", 3, 100.0)],
        decisions=[
            (
                "j1",
                "set_target_workers",
                {"host": "hydra", "target": 3, "reason": "grow:queue", "authoritative": True},
                100.0,
            )
        ],
    )
    assert payload["host"] == "hydra"
    assert payload["target_workers"] == 3


def test_a_non_authoritative_decision_stays_false(tmp_path, monkeypatch):
    # authoritative is the decision's own flag (item 22a's allow-list): the
    # reconciler falls back on anything but JSON true, so False must survive.
    payload = _payload(
        monkeypatch,
        tmp_path,
        ledger=[("hydra", 4, 100.0)],
        decisions=[
            (
                "j1",
                "set_target_workers",
                {"host": "hydra", "target": 4, "reason": "grow:queue", "authoritative": False},
                100.0,
            )
        ],
    )
    assert payload["authoritative"] is False
    assert _iso_epoch(payload["updated_at"]) is not None


def test_a_host_with_no_decision_still_answers_the_contract(tmp_path, monkeypatch):
    payload = _payload(
        monkeypatch,
        tmp_path,
        ledger=[("hydra", 2, 100.0)],
        decisions=[],
    )
    assert set(payload) == CONTRACT_KEYS
    assert payload["authoritative"] is False
    assert payload["target_workers"] == 2
