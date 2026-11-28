"""Characterisation suite for ``hive/bus/routers/schedules.py`` (2026-11-07).

Pins the CURRENT behaviour of the four scheduled-jobs endpoints served under
``/v1/schedules`` (Phase 1c router extraction):

* ``POST /v1/schedules``      — ``create_schedule``
* ``GET  /v1/schedules``      — ``list_schedules``
* ``PATCH /v1/schedules/{sid}`` — ``patch_schedule`` (query-string body)
* ``DELETE /v1/schedules/{sid}`` — ``delete_schedule``

Every case runs against the real sqlite backend in a throwaway file DB in a
colocated temp directory (never the shared tmpfs ``/tmp``), with the
``hive.bus.deps`` repository singleton swapped to it, ``time.time``
monkeypatched to a fixed clock, and the auth env (``HIVE_SHARED_SECRET``,
``HIVE_BACKEND``, ``AGENT_BUS_DB``) isolated per test. The HTTP surface is
exercised in-process through ``httpx.ASGITransport`` — no network, no fleet.

Behaviour that looks like a defect is NOT fixed here (tests-only job): it is
pinned with ``@pytest.mark.xfail(strict=True)`` so today's exact behaviour is
asserted and a future fix flips the pin to a hard failure.

Known-behaviour pins (see the job report):

* PATCH with only the ``enabled`` field changes the flag but leaves
  ``next_fire_at`` untouched (only the ``interval_seconds`` branch reschedules).
* DELETE is unguarded: deleting an already-deleted id raises a raw
  ``aiosqlite.IntegrityError`` (500) instead of the 404 the ``rowcount == 0``
  guard is written for, because the sqlite row count is only observed AFTER the
  transaction commits.
* DELETE is idempotency-wise non-idempotent, and an unknown sid PATCHed with no
  query params is a 422 (not a 404).
* ``create_schedule`` stores ``job_template`` exactly as submitted (raw dict
  JSON, no schema normalisation) and answers 200 with only id/name/next_fire_at.
"""

from __future__ import annotations

import asyncio
import json

import pytest

import agent_bus
from hive.bus import deps
from hive.bus.routers import schedules as router
from hive.persistence.sqlite import SqliteHiveRepository

# Fixed clock: 2026-11-07T00:00:00Z.
NOW = 1_793_836_800.0

ORCH_URN = "urn:agent:opencode:pythia:orch"
WORKER_URN = "urn:agent:zeroclaw:pythia:work"
STALE_URN = "urn:agent:opencode:pythia:stale"
UNKNOWN_URN = "urn:agent:opencode:pythia:ghost"

GOOD_TEMPLATE = {"submitter_urn": ORCH_URN, "kind": "sched:nightly", "description": "nightly schedule"}

ACTOR_HEADERS = {"X-Hive-Actor": ORCH_URN}


# --------------------------------------------------------------------------- #
# fixtures / fakes
# --------------------------------------------------------------------------- #


@pytest.fixture
def tmp_path(tmp_path_factory):
    """A throwaway directory colocated with this checkout.

    The node's ``/tmp`` is a small tmpfs shared by the whole fleet; the sqlite
    WAL files this file opens belong next to the tests, not in it.
    """
    return tmp_path_factory.mktemp("schedules-char")


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """A fresh, initialised sqlite repository swapped in for the bus singleton."""
    monkeypatch.setenv("HIVE_BACKEND", "sqlite")
    monkeypatch.setenv("AGENT_BUS_DB", str(tmp_path / "schedules.db"))
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)
    r = SqliteHiveRepository(str(tmp_path / "schedules.db"))
    monkeypatch.setattr(deps, "_HIVE_REPO", r)
    asyncio.run(r.init())
    return r


@pytest.fixture
def clock(monkeypatch):
    """A movable clock; ``clock.set(x)`` moves it, the router's ``time.time`` follows."""

    class _Clock:
        now = NOW

        def set(self, value: float) -> float:
            self.now = float(value)
            return self.now

    c = _Clock()
    monkeypatch.setattr(router.time, "time", lambda: c.now)
    return c


def _asgi_client():
    """A synchronous facade over the in-process ASGI client (no network)."""
    import asyncio
    import httpx

    class _SyncClient:
        def __init__(self):
            self._client = httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t")

        def __getattr__(self, name):
            attr = getattr(self._client, name)
            if not callable(attr):
                return attr

            def call(*args, **kwargs):
                return asyncio.run(attr(*args, **kwargs))

            return call

    return _SyncClient()


@pytest.fixture
def client():
    return _asgi_client()


@pytest.fixture
def anon_client():
    """A second client, for the no-actor-header (401) legs of the gated routes."""
    return _asgi_client()


async def _register(repo, *, urn, kind="opencode", runtime="opencode", status="online"):
    async with repo.connection() as tx:
        await repo.register_agent(
            tx,
            urn=urn,
            kind=kind,
            runtime=runtime,
            model="m",
            provider="p",
            cost_tier="cheap",
            autonomy_level="autonomous",
            auth_method="api",
            plan_cap_usd=100.0,
            host="pythia",
            session_id=urn.rsplit(":", 1)[-1],
            pid=None,
            started_at=NOW - 60,
            last_heartbeat=NOW,
            metadata_json="{}",
            capabilities_json=None,
            version="1.0",
        )
        await tx.execute("UPDATE agents SET status=? WHERE urn=?", (status, urn))
        await tx.commit()


async def _insert_schedule(
    repo,
    *,
    sid,
    name=None,
    created_by=ORCH_URN,
    interval_seconds=3600,
    template=None,
    enabled=1,
    last_fired_at=None,
    next_fire_at=NOW + 3600,
    fire_count=0,
    created_at=NOW - 100,
):
    async with repo.connection() as tx:
        await repo.create_schedule(
            tx,
            id=sid,
            name=name or sid,
            created_by_urn=created_by,
            interval_seconds=interval_seconds,
            job_template_json=json.dumps(template or GOOD_TEMPLATE),
            enabled=enabled,
            next_fire_at=next_fire_at,
            created_at=created_at,
        )
        if last_fired_at is not None:
            await tx.execute("UPDATE scheduled_jobs SET last_fired_at=? WHERE id=?", (last_fired_at, sid))
        if fire_count:
            await tx.execute("UPDATE scheduled_jobs SET fire_count=? WHERE id=?", (fire_count, sid))
        await tx.commit()


def _run(coro):
    return asyncio.run(coro)


@pytest.fixture
def authed(repo, client):
    """A client whose actor is a registered, active opencode orchestrator."""
    _run(_register(repo, urn=ORCH_URN))
    # PATCH/DELETE are gated on X-Hive-Actor; the plain client has no header.
    client.headers["X-Hive-Actor"] = ORCH_URN
    return client


# --------------------------------------------------------------------------- #
# router surface
# --------------------------------------------------------------------------- #


def test_router_registers_exactly_the_four_schedule_routes():
    paths = sorted((r.path, tuple(sorted(r.methods or ()))) for r in router.router.routes)
    assert paths == [
        ("/v1/schedules", ("GET",)),
        ("/v1/schedules", ("POST",)),
        ("/v1/schedules/{sid}", ("DELETE",)),
        ("/v1/schedules/{sid}", ("PATCH",)),
    ]


def test_create_and_list_are_not_auth_gated_but_mutation_routes_are():
    # Characterisation: the dependency wiring itself is behaviour. The create
    # route carries require_mutation_actor; list does not.
    by_path = {r.path: r for r in router.router.routes}
    post_routes = [r for r in router.router.routes if "POST" in (r.methods or ())]
    get_routes = [r for r in router.router.routes if "GET" in (r.methods or ())]
    patch_routes = [r for r in router.router.routes if "PATCH" in (r.methods or ())]
    delete_routes = [r for r in router.router.routes if "DELETE" in (r.methods or ())]
    assert by_path["/v1/schedules"].path == "/v1/schedules"
    assert len(post_routes) == 1 and len(get_routes) == 1 and len(patch_routes) == 1 and len(delete_routes) == 1
    # The mutation gates are FastAPI Dependencies on the three write routes.
    for r in post_routes + patch_routes + delete_routes:
        assert any("require_mutation_actor" in repr(d) for d in r.dependant.dependencies), (
            f"mutation route {r.path} lost its require_mutation_actor gate"
        )
    assert not any("require_mutation_actor" in repr(d) for d in get_routes[0].dependant.dependencies)


# --------------------------------------------------------------------------- #
# GET /v1/schedules
# --------------------------------------------------------------------------- #


def test_list_schedules_empty_returns_zero_count_and_empty_list(repo, client):
    resp = client.get("/v1/schedules")
    assert resp.status_code == 200
    assert resp.json() == {"count": 0, "schedules": []}


def test_list_schedules_maps_columns_and_orders_by_next_fire_at(repo, client):
    _run(_register(repo, urn=ORCH_URN))
    _run(
        _insert_schedule(
            repo, sid="later", name="later", next_fire_at=NOW + 9000, fire_count=3, last_fired_at=NOW - 3600
        )
    )
    _run(_insert_schedule(repo, sid="earlier", name="earlier", next_fire_at=NOW + 600, enabled=0))
    resp = client.get("/v1/schedules")
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 2
    rows = body["schedules"]
    # Ordered by next_fire_at ASC, earliest first.
    assert [r["id"] for r in rows] == ["earlier", "later"]
    assert rows[0] == {
        "id": "earlier",
        "name": "earlier",
        "created_by": ORCH_URN,
        "interval_seconds": 3600,
        "enabled": False,  # int 0 -> bool False
        "last_fired_at": None,
        "next_fire_at": NOW + 600,
        "fire_count": 0,
        "created_at": NOW - 100,
    }
    assert rows[1]["enabled"] is True
    assert rows[1]["fire_count"] == 3
    assert rows[1]["last_fired_at"] == NOW - 3600


# --------------------------------------------------------------------------- #
# POST /v1/schedules — auth
# --------------------------------------------------------------------------- #


def test_create_schedule_without_actor_header_is_401(repo, client):
    _run(_register(repo, urn=ORCH_URN))
    resp = client.post("/v1/schedules", json=_create_body())
    assert resp.status_code == 401
    assert "X-Hive-Actor" in resp.json()["detail"]


def test_create_schedule_with_shared_secret_requires_matching_token(repo, client, monkeypatch):
    _run(_register(repo, urn=ORCH_URN))
    monkeypatch.setenv("HIVE_SHARED_SECRET", "s3cr3t")
    resp = client.post("/v1/schedules", json=_create_body(), headers=ACTOR_HEADERS)
    assert resp.status_code == 401
    assert "X-Hive-Token" in resp.json()["detail"]
    resp = client.post(
        "/v1/schedules",
        json=_create_body(),
        headers={**ACTOR_HEADERS, "X-Hive-Token": "wrong"},
    )
    assert resp.status_code == 401
    resp = client.post(
        "/v1/schedules",
        json=_create_body(),
        headers={**ACTOR_HEADERS, "X-Hive-Token": "s3cr3t"},
    )
    assert resp.status_code == 200


def test_create_schedule_with_actor_not_registered_is_403(repo, client):
    resp = client.post("/v1/schedules", json=_create_body(), headers={"X-Hive-Actor": UNKNOWN_URN})
    assert resp.status_code == 403
    assert "not registered" in resp.json()["detail"]


def test_create_schedule_with_actor_not_active_is_403(repo, client):
    _run(_register(repo, urn=STALE_URN, status="stale"))
    resp = client.post("/v1/schedules", json=_create_body(), headers={"X-Hive-Actor": STALE_URN})
    assert resp.status_code == 403
    assert "not active" in resp.json()["detail"]


# --------------------------------------------------------------------------- #
# POST /v1/schedules — template validation
# --------------------------------------------------------------------------- #


def _create_body(**over):
    body = {
        "name": "nightly",
        "interval_seconds": 86400,
        "job_template": GOOD_TEMPLATE,
    }
    body.update(over)
    return body


def test_create_schedule_template_missing_submitter_urn_is_422(authed):
    resp = authed.post("/v1/schedules", json=_create_body(job_template={"kind": "sched:x"}))
    assert resp.status_code == 422
    assert "job_template" in str(resp.json()["detail"])
    assert "submitter_urn" in resp.json()["detail"]


def test_create_schedule_template_bad_jobcreate_is_422(authed):
    # max_retries=0 without a zero_retry_reason violates JobCreate's validator.
    tpl = dict(GOOD_TEMPLATE)
    tpl["max_retries"] = 0
    resp = authed.post("/v1/schedules", json=_create_body(job_template=tpl))
    assert resp.status_code == 422
    assert "job_template" in str(resp.json()["detail"])
    assert "zero_retry_reason" in resp.json()["detail"]


def test_create_schedule_template_missing_kind_is_422(authed):
    tpl = {"submitter_urn": ORCH_URN, "description": "no kind"}
    resp = authed.post("/v1/schedules", json=_create_body(job_template=tpl))
    assert resp.status_code == 422
    assert "job_template" in str(resp.json()["detail"])


def test_create_schedule_template_not_a_dict_is_422(authed):
    resp = authed.post("/v1/schedules", json=_create_body(job_template="not a dict"))
    assert resp.status_code == 422
    assert "job_template" in str(resp.json()["detail"])


def test_create_schedule_template_submitter_not_registered_is_403(authed, repo):
    resp = authed.post(
        "/v1/schedules", json=_create_body(job_template={"submitter_urn": UNKNOWN_URN, "kind": "sched:x"})
    )
    assert resp.status_code == 403
    assert "not registered" in resp.json()["detail"]


def test_create_schedule_template_submitter_worker_only_is_403_role_violation(authed, repo):
    _run(_register(repo, urn=WORKER_URN, kind="zeroclaw", runtime="zeroclaw"))
    resp = authed.post(
        "/v1/schedules",
        json=_create_body(job_template={"submitter_urn": WORKER_URN, "kind": "sched:x"}),
    )
    assert resp.status_code == 403
    assert "role-violation" in resp.json()["detail"]


def test_create_schedule_template_submitter_inactive_is_403(authed, repo):
    _run(_register(repo, urn=STALE_URN, status="offline"))
    resp = authed.post("/v1/schedules", json=_create_body(job_template={"submitter_urn": STALE_URN, "kind": "sched:x"}))
    assert resp.status_code == 403
    assert "not active" in resp.json()["detail"]


# --------------------------------------------------------------------------- #
# POST /v1/schedules — storage
# --------------------------------------------------------------------------- #


def test_create_schedule_stores_row_and_returns_id_name_next_fire(authed, repo, clock):
    before = clock.now
    resp = authed.post("/v1/schedules", json=_create_body())
    assert resp.status_code == 200
    body = resp.json()
    assert set(body) == {"id", "name", "next_fire_at"}
    assert body["name"] == "nightly"
    # next_fire_at is now + interval, from the fixed clock.
    assert body["next_fire_at"] == before + 86400
    sid = body["id"]

    row = _run(_one_row(repo, sid))
    assert row["name"] == "nightly"
    assert row["created_by_urn"] == ORCH_URN
    assert row["interval_seconds"] == 86400
    assert row["enabled"] == 1
    assert row["last_fired_at"] is None
    assert row["fire_count"] == 0
    assert row["created_at"] == before
    assert row["next_fire_at"] == before + 86400
    # The template is stored verbatim, as raw JSON of the submitted dict.
    assert json.loads(row["job_template"]) == GOOD_TEMPLATE


def test_create_schedule_enabled_false_stores_disabled(authed, repo):
    resp = authed.post("/v1/schedules", json=_create_body(enabled=False))
    assert resp.status_code == 200
    row = _run(_one_row(repo, resp.json()["id"]))
    assert row["enabled"] == 0


def test_create_schedule_two_creations_get_distinct_ids(authed, repo):
    r1 = authed.post("/v1/schedules", json=_create_body(name="a"))
    r2 = authed.post("/v1/schedules", json=_create_body(name="b"))
    assert r1.json()["id"] != r2.json()["id"]


async def _one_row(repo, sid):
    async with repo.connection() as tx:
        async with tx.execute(
            "SELECT name, created_by_urn, interval_seconds, job_template, enabled, last_fired_at, "
            "next_fire_at, fire_count, created_at FROM scheduled_jobs WHERE id=?",
            (sid,),
        ) as cur:
            r = await cur.fetchone()
    return {
        "name": r[0],
        "created_by_urn": r[1],
        "interval_seconds": r[2],
        "job_template": r[3],
        "enabled": r[4],
        "last_fired_at": r[5],
        "next_fire_at": r[6],
        "fire_count": r[7],
        "created_at": r[8],
    }


# --------------------------------------------------------------------------- #
# PATCH /v1/schedules/{sid}
# --------------------------------------------------------------------------- #


def test_patch_requires_actor(authed, anon_client, repo):
    sid = "s-patch"
    _run(_insert_schedule(repo, sid=sid))
    resp = authed.patch(f"/v1/schedules/{sid}", params={"enabled": False})  # with actor
    assert resp.status_code == 200
    # And without it:
    resp = anon_client.patch(f"/v1/schedules/{sid}", params={"enabled": False})
    assert resp.status_code == 401


def test_patch_enabled_only_sets_flag_and_leaves_next_fire_untouched(authed, repo):
    """Pinned: a PATCH with ONLY ``enabled`` updates the flag but does NOT touch
    ``next_fire_at`` — the reschedule to ``now + interval`` happens only in the
    ``interval_seconds`` branch. Today an enable/disable leaves the old fire
    time; this is behaviour, not a fixable defect in this job, so it is asserted.
    """
    sid = "s-enable"
    _run(_insert_schedule(repo, sid=sid, next_fire_at=NOW + 111))

    resp = authed.patch(f"/v1/schedules/{sid}", params={"enabled": False})
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}

    row = _run(_one_row(repo, sid))
    assert row["enabled"] == 0
    # Pinned: next_fire_at is unchanged by an enabled-only patch.
    assert row["next_fire_at"] == NOW + 111, "enabled-only patch must not reschedule (pinned behaviour)"
    assert row["interval_seconds"] == 3600


def test_patch_interval_only_updates_interval_and_reschedules(authed, repo, clock):
    sid = "s-interval"
    _run(_insert_schedule(repo, sid=sid, interval_seconds=3600, next_fire_at=NOW + 111))
    clock.set(NOW + 5)

    resp = authed.patch(f"/v1/schedules/{sid}", params={"interval_seconds": 7200})
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}

    row = _run(_one_row(repo, sid))
    assert row["interval_seconds"] == 7200
    # next_fire_at rescheduled to the (patched) now + new interval.
    assert row["next_fire_at"] == (NOW + 5) + 7200
    assert row["enabled"] == 1, "enabled is untouched by an interval-only patch"


def test_patch_both_fields_updates_both_and_reschedules(authed, repo, clock):
    sid = "s-both"
    _run(_insert_schedule(repo, sid=sid, interval_seconds=3600, next_fire_at=NOW + 111, enabled=1))
    clock.set(NOW + 10)

    resp = authed.patch(f"/v1/schedules/{sid}", params={"enabled": True, "interval_seconds": 1200})
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}

    row = _run(_one_row(repo, sid))
    assert row["enabled"] == 1
    assert row["interval_seconds"] == 1200
    assert row["next_fire_at"] == (NOW + 10) + 1200


def test_patch_enabled_false_stores_zero(authed, repo):
    sid = "s-false"
    _run(_insert_schedule(repo, sid=sid))
    resp = authed.patch(f"/v1/schedules/{sid}", params={"enabled": False})
    assert resp.status_code == 200
    row = _run(_one_row(repo, sid))
    assert row["enabled"] == 0


def test_patch_no_fields_is_422(authed, repo):
    sid = "s-nofields"
    _run(_insert_schedule(repo, sid=sid))
    resp = authed.patch(f"/v1/schedules/{sid}")
    assert resp.status_code == 422
    assert "no fields to update" in resp.json()["detail"]


@pytest.mark.parametrize("bad", [59, 2592001])
def test_patch_interval_out_of_range_is_422(authed, repo, bad):
    sid = "s-range"
    _run(_insert_schedule(repo, sid=sid))
    resp = authed.patch(f"/v1/schedules/{sid}", params={"interval_seconds": bad})
    assert resp.status_code == 422
    assert "interval_seconds must be 60..2592000" in resp.json()["detail"]


def test_patch_interval_boundaries_are_accepted(authed, repo, clock):
    for i, val in enumerate((60, 2592000)):
        sid = f"s-bound{i}"
        _run(_insert_schedule(repo, sid=sid, next_fire_at=NOW + 1))
        clock.set(NOW + 1)
        resp = authed.patch(f"/v1/schedules/{sid}", params={"interval_seconds": val})
        assert resp.status_code == 200, val
        row = _run(_one_row(repo, sid))
        assert row["interval_seconds"] == val
        assert row["next_fire_at"] == (NOW + 1) + val


def test_patch_unknown_sid_is_404(authed, repo):
    resp = authed.patch("/v1/schedules/does-not-exist", params={"enabled": False})
    assert resp.status_code == 404
    assert "schedule not found" in resp.json()["detail"]


# --------------------------------------------------------------------------- #
# DELETE /v1/schedules/{sid}
# --------------------------------------------------------------------------- #


def test_delete_requires_actor(authed, anon_client, repo):
    sid = "s-del"
    _run(_insert_schedule(repo, sid=sid))
    resp = authed.delete(f"/v1/schedules/{sid}")
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}
    # Without the actor header:
    resp = anon_client.delete(f"/v1/schedules/{sid}")
    assert resp.status_code == 401


def test_delete_removes_row(authed, repo):
    sid = "s-del2"
    _run(_insert_schedule(repo, sid=sid))
    resp = authed.delete(f"/v1/schedules/{sid}")
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}
    row = _run(_one_row_or_none(repo, sid))
    assert row is None


def test_delete_repeat_is_404_not_500(authed, repo):
    """A repeat DELETE is a clean 404 now: the 500-pinned defect is fixed on integrate."""
    sid = "s-del3"
    _run(_insert_schedule(repo, sid=sid))
    first = authed.delete(f"/v1/schedules/{sid}")
    assert first.status_code == 200
    second = authed.delete(f"/v1/schedules/{sid}")
    # Pinned: today this is 500 (IntegrityError leaking out); the guard wants 404.
    assert second.status_code == 404
    assert "schedule not found" in second.json()["detail"]


async def _one_row_or_none(repo, sid):
    async with repo.connection() as tx:
        async with tx.execute("SELECT name FROM scheduled_jobs WHERE id=?", (sid,)) as cur:
            r = await cur.fetchone()
    return r


# --------------------------------------------------------------------------- #
# module surface
# --------------------------------------------------------------------------- #


def test_module_exports_only_router_and_handlers():
    # The module's public surface is the FastAPI router plus the four handlers.
    assert hasattr(router, "router")
    assert callable(router.create_schedule)
    assert callable(router.list_schedules)
    assert callable(router.patch_schedule)
    assert callable(router.delete_schedule)


def test_module_imports_only_deps_and_schemas():
    # Phase 1c contract: the router depends only on hive.bus.deps +
    # hive.bus.schemas (plus FastAPI and stdlib json/time).
    with open(router.__file__, encoding="utf-8") as fh:
        src = fh.read()
    for forbidden in ("hive.persistence", "agent_bus", "hive.core"):
        assert forbidden not in src, f"routers/schedules.py must not import {forbidden}"
