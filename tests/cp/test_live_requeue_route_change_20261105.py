"""A live requeue must change the MODEL ROUTE, not only the host (2026-11-05, INBOX 19).

The first live disposition actions (jobs ``01a1aa33-032e`` and
``01a1ab57-2ca4``) were re-claimed on ``qwen38`` within minutes. The decider
had already said what to avoid -- a ``route_unproductive`` decision carries
``outcome.evidence = {avoid_models: ["qwen38"], route_change: true}`` -- but the
executor sent only ``failed_hosts`` to ``POST /v1/admin/jobs/requeue``, the
request model had no field for a model, and the bus never saw the name. The
worker then read the unchanged ``preferred_models`` and picked the same rung.

This file pins the chain end to end:

1. the bus: ``RequeueRequest.avoid_models`` removes those names from the job's
   ``preferred_models`` (case-insensitive); a list emptied that way is left
   UNSET so any route may take the job; absent or empty is exactly today's
   behaviour, and an unknown job answers exactly as it does today;
2. the HTTP client: ``avoid_models`` reaches the request body only when it is
   non-empty, so every existing caller sends a byte-identical request;
3. the executor: ``avoid_models`` comes from the decision's evidence and only
   when ``route_change`` is true (and the ``HIVE_CP_LIVE_ROUTE_CHANGE`` flag,
   default OFF, is on); a decision without a route change sends nothing.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

sys.path.insert(0, str(Path(__file__).parent))
from test_live_executor_r3_20261105 import ACTOR, _tick, _unproductive_row  # noqa: E402
from test_live_executor_r3_20261105 import FakeBusClient as _R3FakeBusClient
from test_runner import FakeBus, _set_mode  # noqa: E402
from test_runner import db as _runner_db

import agent_bus  # noqa: E402
from hive.bus.routers import admin as admin_router  # noqa: E402
from hive.cp import bus_client, live_executor, live_registry  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

# ── 1. the bus: the requested models are removed from preferred_models ─────


class RequeueRouteChangeTests(unittest.IsolatedAsyncioTestCase):
    """The bus: a route change on the requeue itself (2026-11-05, INBOX 19)."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.repo = SqliteHiveRepository(str(Path(self.temp.name) / "route.db"))
        await self.repo.init(agent_bus.SCHEMA)

    async def _insert_job(self, job_id: str, preferred_models, *, claimed_model=None) -> None:
        async with self.repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, retry_count, max_retries, "
                "preferred_models, claimed_model) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    job_id,
                    "urn:submitter",
                    "fix:test",
                    "needs-review",
                    1.0,
                    1,
                    3,
                    json.dumps(preferred_models) if preferred_models is not None else None,
                    claimed_model,
                ),
            )
            await tx.commit()

    async def _row(self, job_id: str) -> dict:
        async with self.repo.connection() as tx:
            async with tx.execute(
                "SELECT status, preferred_models, claimed_model FROM jobs WHERE id=?", (job_id,)
            ) as cur:
                status, preferred, claimed = await cur.fetchone()
        return {"status": status, "preferred_models": preferred, "claimed_model": claimed}

    async def _requeue(self, job_id: str, **request):
        with mock.patch.object(admin_router, "hive_repo", lambda: self.repo):
            return await admin_router.admin_requeue_jobs(
                agent_bus.RequeueRequest(job_ids=[job_id], **request), actor=ACTOR
            )

    async def test_avoid_models_removes_the_names_from_preferred_models(self):
        """The headline red: ``qwen38`` must not survive the requeue."""
        await self._insert_job("job-route", ["qwen38", "deepseek-flash"])
        result = await self._requeue("job-route", avoid_models=["qwen38"])
        assert result["ok"] == ["job-route"], result
        row = await self._row("job-route")
        assert row["status"] == "queued"
        assert json.loads(row["preferred_models"]) == ["deepseek-flash"], row["preferred_models"]

    async def test_the_match_is_case_insensitive_and_keeps_the_order(self):
        await self._insert_job("job-case", ["Qwen38", "deepseek-flash", "minimax-m3"])
        await self._requeue("job-case", avoid_models=["qwen38"])
        row = await self._row("job-case")
        assert json.loads(row["preferred_models"]) == ["deepseek-flash", "minimax-m3"]

    async def test_avoiding_every_model_leaves_preferred_models_unset(self):
        """An emptied list must open the job to ANY route, not pin an empty ladder."""
        await self._insert_job("job-open", ["qwen38"])
        await self._requeue("job-open", avoid_models=["qwen38"])
        row = await self._row("job-open")
        assert row["status"] == "queued"
        assert row["preferred_models"] is None, row["preferred_models"]

    async def test_the_route_change_is_recorded_in_the_reason_and_an_event(self):
        await self._insert_job("job-note", ["qwen38", "deepseek-flash"])
        await self._requeue("job-note", reason="route_unproductive", avoid_models=["qwen38"])
        async with self.repo.connection() as tx:
            async with tx.execute("SELECT payload FROM events WHERE kind = 'job.requeue_route_change'") as cur:
                rows = [tuple(r) for r in await cur.fetchall()]
        assert rows, "a route change must be visible on the event stream"
        payload = json.loads(rows[0][0])
        assert payload["preferred_models_before"] == ["qwen38", "deepseek-flash"]
        assert payload["preferred_models_after"] == ["deepseek-flash"]
        async with self.repo.connection() as tx:
            async with tx.execute(
                "SELECT reason FROM job_result_history WHERE job_id = 'job-note' ORDER BY archived_at DESC"
            ) as cur:
                history = [r[0] for r in await cur.fetchall()]
        if history:
            assert history[0].startswith("route_unproductive")
            assert "avoid_models" in history[0] and "qwen38" in history[0], history[0]

    async def test_the_route_change_survives_the_requeue_reset(self):
        """The reset writes ``claimed_*``/``status``; it must not write back a route.

        A requeue resets the row (``status=queued``, the claim fields NULL); the
        avoided model must be gone from ``preferred_models`` AFTER that reset
        lands, or the next claim re-routes the job to the model that changed
        nothing (INBOX 19).
        """
        await self._insert_job("job-reset", ["qwen38", "deepseek-flash"], claimed_model="qwen38")
        result = await self._requeue("job-reset", avoid_models=["qwen38"])
        assert result["ok"] == ["job-reset"]
        row = await self._row("job-reset")
        assert row["status"] == "queued"
        assert row["claimed_model"] is None
        assert json.loads(row["preferred_models"]) == ["deepseek-flash"]

    async def test_no_avoid_models_leaves_the_row_exactly_as_today(self):
        await self._insert_job("job-same", ["qwen38", "deepseek-flash"])
        result = await self._requeue("job-same")
        assert result["ok"] == ["job-same"]
        row = await self._row("job-same")
        assert row["status"] == "queued"
        assert json.loads(row["preferred_models"]) == ["qwen38", "deepseek-flash"]

    async def test_an_empty_avoid_list_is_exactly_today_behaviour(self):
        await self._insert_job("job-empty", ["qwen38", "deepseek-flash"])
        await self._requeue("job-empty", avoid_models=[])
        row = await self._row("job-empty")
        assert json.loads(row["preferred_models"]) == ["qwen38", "deepseek-flash"]

    async def test_avoid_models_on_an_unknown_job_is_the_usual_not_found(self):
        result = await self._requeue("job-absent", avoid_models=["qwen38"])
        assert result["not_found"] == ["job-absent"]
        assert result["ok"] == []

    async def test_a_job_without_preferred_models_is_unaffected(self):
        await self._insert_job("job-none", None)
        result = await self._requeue("job-none", avoid_models=["qwen38"])
        assert result["ok"] == ["job-none"]
        row = await self._row("job-none")
        assert row["status"] == "queued"
        assert row["preferred_models"] is None

    async def test_avoiding_a_model_the_job_never_listed_changes_nothing(self):
        await self._insert_job("job-other", ["deepseek-flash"])
        await self._requeue("job-other", avoid_models=["qwen38"])
        row = await self._row("job-other")
        assert json.loads(row["preferred_models"]) == ["deepseek-flash"]


def test_the_request_model_defaults_avoid_models_to_empty():
    assert agent_bus.RequeueRequest(job_ids=["j1"]).avoid_models == []


# ── 2. the HTTP client sends the field only when it is non-empty ───────────


class _Resp:
    def __init__(self, body=b"{}"):
        self._body = body

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _http_client(seen):
    def opener(request, timeout):
        seen.append(request)
        return _Resp(b'{"ok": ["j1"]}')

    return bus_client.HttpBusClient("http://bus.example:5005", "urn:agent:cp:test", opener=opener)


def test_http_requeue_sends_avoid_models_when_given():
    seen = []
    _http_client(seen).requeue("j1", "route_unproductive", failed_hosts=("h1",), avoid_models=("qwen38",))
    assert json.loads(seen[0].data) == {
        "job_ids": ["j1"],
        "reason": "route_unproductive",
        "avoid_models": ["qwen38"],
    }


def test_http_requeue_omits_avoid_models_when_without_a_route_change():
    seen = []
    _http_client(seen).requeue("j1", "host daemon fault", failed_hosts=("h1",))
    assert json.loads(seen[0].data) == {"job_ids": ["j1"], "reason": "host daemon fault"}
    seen.clear()
    _http_client(seen).requeue("j1", "host daemon fault", avoid_models=())
    assert "avoid_models" not in json.loads(seen[0].data)


# ── 3. the executor passes the decision's route change through ─────────────


@pytest.fixture
def db(tmp_path):
    """The runner's own control-plane database fixture, bound into this module.

    ``tests/cp`` has no ``__init__.py``, so a module cannot see another
    module's fixture by importing it; the DATABASE is the runner's (same DDL,
    same lanes on the same ``tmp_path``).
    """
    return _runner_db.__wrapped__(tmp_path)


class _RoutingFakeBusClient(_R3FakeBusClient):
    """The r3 fake, widened to the new port keyword."""

    def requeue(self, job_id: str, reason: str, *, failed_hosts=(), avoid_models=()) -> dict:
        self.calls.append(
            {"job_id": job_id, "reason": reason, "failed_hosts": list(failed_hosts), "avoid_models": list(avoid_models)}
        )
        return {"ok": [job_id]}


def test_the_route_change_flag_defaults_off():
    """The new behaviour is behind a flag and the flag is OFF when unset/blank/junk."""
    assert live_executor.route_change_enabled({}) is False
    assert live_executor.route_change_enabled({live_executor.ROUTE_CHANGE_ENV: ""}) is False
    assert live_executor.route_change_enabled({live_executor.ROUTE_CHANGE_ENV: "maybe"}) is False
    for on in ("1", "true", "YES", " on "):
        assert live_executor.route_change_enabled({live_executor.ROUTE_CHANGE_ENV: on}) is True


def test_a_live_requeue_without_the_flag_sends_no_avoid_models(db, monkeypatch):
    """Default OFF: a live tick behaves exactly as it did before the route change."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.delenv(live_executor.ROUTE_CHANGE_ENV, raising=False)
    _set_mode(db, "disposition", "live", budget=10)
    client = _RoutingFakeBusClient()
    with FakeBus([_unproductive_row("rt0")]) as bus:
        report = _tick(db, bus.url, client)
    assert report["loops"]["disposition"]["live_executed"] == 1, report
    assert client.calls and client.calls[0]["job_id"] == "rt0", client.calls
    assert client.calls[0]["avoid_models"] == [], client.calls


def test_a_live_requeue_passes_the_avoided_models(db, monkeypatch):
    """The red: the row's model was recorded as avoid_models but never sent."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setenv(live_executor.ROUTE_CHANGE_ENV, "1")
    _set_mode(db, "disposition", "live", budget=10)
    client = _RoutingFakeBusClient()
    with FakeBus([_unproductive_row("rt1")]) as bus:
        report = _tick(db, bus.url, client)
    assert report["loops"]["disposition"]["live_executed"] == 1, report
    assert client.calls and client.calls[0]["job_id"] == "rt1", client.calls
    assert client.calls[0]["avoid_models"] == ["qwen38"], client.calls


def test_a_live_requeue_without_a_route_change_sends_no_avoid_models(db, monkeypatch):
    """``worker_daemon_fault`` has no route to change: the body stays as today."""
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, ACTOR)
    monkeypatch.setenv(live_executor.ROUTE_CHANGE_ENV, "1")
    _set_mode(db, "disposition", "live", budget=10)
    client = _RoutingFakeBusClient()
    row = {
        "id": "df1",
        "repo": "graeae-hive",
        "base_branch": "main",
        "status": "needs-review",
        "head_branch": "hv/df1",
        "head_sha": "abc123",
        "claimed_model": "qwen38",
        "claimed_host": "h1",
        "result": {
            "error": "session 1 cancel not confirmed after 2 attempt(s) "
            "(daemon did not acknowledge session/cancel within 4.9s)\n"
            '{"total_cost_usd": 0}',
        },
    }
    with FakeBus([row]) as bus:
        report = _tick(db, bus.url, client)
    assert report["loops"]["disposition"]["live_executed"] == 1, report
    assert client.calls and client.calls[0]["avoid_models"] == [], client.calls


def test_the_handler_reads_avoid_models_from_the_evidence_only():
    """A route_change with an empty list sends nothing; a list without one neither."""
    assert live_registry.avoid_models({"job_id": "x"}) == []
    assert (
        live_registry.avoid_models(
            {"outcome": {"evidence": {"avoid_models": ["qwen38"], "route_change": True}}}, enabled=False
        )
        == []
    )
    assert live_registry.avoid_models({"outcome": {"evidence": {"avoid_models": ["qwen38"]}}}) == []
    assert (
        live_registry.avoid_models({"outcome": {"evidence": {"avoid_models": ["qwen38"], "route_change": False}}}) == []
    )
    assert live_registry.avoid_models(
        {"outcome": {"evidence": {"avoid_models": ["qwen38"], "route_change": True}}}
    ) == ["qwen38"]
    assert live_registry.avoid_models({"outcome": {"evidence": {"route_change": True}}}) == []


def test_the_disposition_handler_sends_the_route_change_to_the_bus(monkeypatch):
    """The handler itself (called directly) must carry the evidence's list."""
    monkeypatch.setenv(live_executor.ROUTE_CHANGE_ENV, "1")
    entry = {
        "job_id": "rt2",
        "rule": "route_unproductive",
        "action": "requeue_elsewhere",
        "outcome": {"evidence": {"avoid_models": ["qwen38"], "route_change": True}},
    }
    client = _RoutingFakeBusClient()
    handler = live_registry.handler_for("disposition", "requeue_elsewhere")
    asyncio.run(handler(client, entry, {"claimed_host": "h1"}))
    assert client.calls == [
        {
            "job_id": "rt2",
            "reason": "route_unproductive",
            "failed_hosts": ["h1"],
            "avoid_models": ["qwen38"],
        }
    ]
    # and default OFF sends the request the handler always sent
    monkeypatch.delenv(live_executor.ROUTE_CHANGE_ENV, raising=False)
    client.calls.clear()
    asyncio.run(handler(client, entry, {"claimed_host": "h1"}))
    assert client.calls[0]["avoid_models"] == []
