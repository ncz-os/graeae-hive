"""``POST /v1/stats/api-usage/ingest`` on a locked store (2026-11-11).

Live: the runner's tick holds the control-plane store's write lock while the
shippers post their usage batches; the route let ``sqlite3.OperationalError:
database is locked`` escape as a 500 traceback several times an hour. A lock
is contention, not a fault: the answer is 503 with ``Retry-After`` so the
shipper keeps its offset and posts the same batch again. Any other
operational error (an I/O error, a missing table) is still a fault and still
surfaces as one.
"""

from __future__ import annotations

import asyncio
import sqlite3
from contextlib import asynccontextmanager

import pytest
from fastapi import HTTPException

from hive.bus.routers import api_usage as route
from hive.cp import api_usage, store

PAYLOAD = {"host": "h1", "ledger_id": "l1", "offset_from": 0, "offset_to": 1, "buckets": []}


def _failing_store(monkeypatch, exc: BaseException):
    @asynccontextmanager
    async def connection():
        yield object()

    async def ingest(tx, payload):
        raise exc

    monkeypatch.setattr(route, "cp_connection", connection)
    monkeypatch.setattr(api_usage, "ingest", ingest)


def test_a_locked_store_answers_503_with_retry_after(monkeypatch):
    _failing_store(monkeypatch, sqlite3.OperationalError("database is locked"))
    with pytest.raises(HTTPException) as caught:
        asyncio.run(route.ingest_usage(PAYLOAD, actor="urn:agent:test"))
    assert caught.value.status_code == 503
    assert caught.value.headers["Retry-After"] == str(store.BUSY_RETRY_AFTER_S)
    assert "busy" in str(caught.value.detail).lower()


def test_a_lock_met_while_opening_the_store_is_the_same_503(monkeypatch):
    """``cp_connection`` applies the schema on open; that write can meet the lock too."""

    @asynccontextmanager
    async def connection():
        raise sqlite3.OperationalError("database is locked")
        yield  # pragma: no cover - the generator shape asynccontextmanager needs

    monkeypatch.setattr(route, "cp_connection", connection)
    with pytest.raises(HTTPException) as caught:
        asyncio.run(route.ingest_usage(PAYLOAD, actor="urn:agent:test"))
    assert caught.value.status_code == 503


def test_other_operational_errors_are_still_faults(monkeypatch):
    _failing_store(monkeypatch, sqlite3.OperationalError("disk I/O error"))
    with pytest.raises(sqlite3.OperationalError):
        asyncio.run(route.ingest_usage(PAYLOAD, actor="urn:agent:test"))


def test_a_malformed_batch_is_still_422(monkeypatch):
    _failing_store(monkeypatch, api_usage.UsageError("host: '' is not a valid name"))
    with pytest.raises(HTTPException) as caught:
        asyncio.run(route.ingest_usage(PAYLOAD, actor="urn:agent:test"))
    assert caught.value.status_code == 422
