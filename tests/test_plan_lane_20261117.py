"""Plan lane: real SQLite transactions, router coverage, and portable Oracle SQL."""

import asyncio
import json
import os
import time
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from hive.bus import plan_lane as lane
from hive.core import model_registry
from hive.persistence.sqlite import SqliteHiveRepository

ALIBABA = "alibaba-plan/qwen4-max"
MIMO = "xiaomi/mimo-v2.6-flash"


@pytest.fixture
def env(monkeypatch, tmp_path):
    # These tests exercise slot and holder accounting, independent of the
    # separately covered wall-clock-sensitive provider stop policy.
    monkeypatch.setattr(model_registry, "off_until_active", lambda *names, **kwargs: None)
    monkeypatch.setenv("HIVE_PLAN_LANE_LEGACY_HOSTS", "1")
    monkeypatch.setenv("HIVE_PLAN_LANE_HOST", "cerberus")
    monkeypatch.setenv("HIVE_PLAN_LANE_HOSTS", "cerberus,proteus,hydra")
    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", "3")
    monkeypatch.setenv("HIVE_SLOTS_MIMO_PLAN", "2")
    monkeypatch.setenv("HIVE_PLAN_LANE_FAILOVER_MIN", "10")
    monkeypatch.setenv("HIVE_PLAN_LANE_FILE", str(tmp_path / "holder"))
    return tmp_path


@pytest.fixture
def ledger_env(env, monkeypatch):
    monkeypatch.delenv("HIVE_PLAN_LANE_LEGACY_HOSTS")
    return env


async def setup(path, models):
    repo = SqliteHiveRepository(str(path / "bus.db"))
    await repo.init()
    async with repo.connection() as tx:
        for host in ("cerberus", "proteus", "hydra", "worker-extra"):
            await tx.execute(
                "INSERT INTO agents (urn,kind,host,session_id,started_at,last_heartbeat,status,runtime,model,cost_tier) VALUES (?,?,?,?,?,?,'online','zeroclaw','generic','B')",
                (urn(host), "zeroclaw", host, host, time.time(), time.time()),
            )
        for i, model in enumerate(models):
            await tx.execute(
                "INSERT INTO jobs (id,submitter_urn,kind,status,started_at,preferred_models) VALUES (?,?,'test:lane','queued',?,?)",
                (str(i), "submitter", time.time(), json.dumps([model]) if model else None),
            )
        await tx.commit()
    return repo


def urn(host):
    return f"urn:hive:zeroclaw:{host}:test"


async def claim(repo, job, host="cerberus"):
    async with repo.connection() as tx:
        rc = await repo.claim_job(
            tx,
            job_id=str(job),
            agent_urn=urn(host),
            now=time.time(),
            lease_expires_at=time.time() + 900,
            runtime="zeroclaw",
            model="generic",
            provider="worker",
            cost_tier="B",
        )
        await tx.commit()
        return rc


@pytest.mark.parametrize(
    "model,expected",
    [
        (ALIBABA, True),
        (MIMO, True),
        ("mimo-future", True),
        ("deepseek-v4-flash", False),
        ("deepseek-direct/deepseek-v4-flash", False),
        ("alibaba-plan/deepseek-v4", False),
        ("gpt-4o", False),
        ("", False),
    ],
)
def test_detection(model, expected):
    assert lane.is_plan(model) is expected


def test_first_resolved_preference():
    assert lane.preferred_model(["unknown", MIMO, ALIBABA]) == MIMO
    assert lane.preferred_model(["deepseek-v4-flash", ALIBABA]) == "deepseek-direct/deepseek-v4-flash"
    assert lane.preferred_model(["deepseek-unknown-unregistered", ALIBABA]) == ALIBABA
    assert lane.preferred_model(["", "  ALIBABA-PLAN/QWEN4-MAX  "]) == ALIBABA
    assert lane.preferred_model([]) is None


@pytest.mark.parametrize(
    "preferences,expected",
    [
        (["unknown-alias", ALIBABA], ALIBABA),
        (["deepseek-v4-flash", ALIBABA], "deepseek-v4-flash"),
        (["unknown-alias"], None),
        (["mimo-future"], "mimo-future"),
        ([MIMO], MIMO),
        ([], None),
    ],
)
def test_preferred_model_registry_unavailable(monkeypatch, preferences, expected):
    def unavailable():
        raise RuntimeError("registry unavailable")

    monkeypatch.setattr(lane, "registry", unavailable)
    assert lane.preferred_model(preferences) == expected


@pytest.mark.parametrize("raw,expected", [("0", 1), ("-9", 1), ("1", 1), ("3", 3), ("4", 4), ("8", 8), ("bad", 6)])
def test_alibaba_cap_override(env, monkeypatch, raw, expected):
    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", raw)
    assert lane.settings()[2] == expected


def test_holder_only_and_non_plan_unaffected(env):
    async def run():
        repo = await setup(env, [ALIBABA, None, "deepseek-v4-flash", ALIBABA])
        assert await claim(repo, 0, "proteus") == 0
        assert await claim(repo, 0, "cerberus") == 1
        assert await claim(repo, 1, "hydra") == 1
        assert await claim(repo, 2, "proteus") == 1
        async with repo.connection() as tx:
            await tx.execute("UPDATE agents SET metadata=? WHERE host='cerberus'", (json.dumps({"draining": True}),))
            await lane.refresh(repo, tx, time.time())
            await tx.commit()
        assert await claim(repo, 3, "cerberus") == 0

    asyncio.run(run())


def test_independent_caps_and_release_free_slots(env):
    async def run():
        repo = await setup(env, [ALIBABA] * 4 + [MIMO] * 3)
        assert [await claim(repo, i) for i in range(7)] == [1, 1, 1, 0, 1, 1, 0]
        assert (await lane.status(repo))["in_flight"] == 3
        assert (await lane.status(repo, provider="mimo-plan"))["in_flight"] == 2
        async with repo.connection() as tx:
            await tx.execute("UPDATE jobs SET status='done' WHERE id='0'")
            await tx.execute("UPDATE jobs SET status='cancelled' WHERE id='4'")
            await tx.commit()
        assert await claim(repo, 3) == 1
        assert await claim(repo, 6) == 1

    asyncio.run(run())


def test_concurrent_dequeues_never_exceed_cap(env):
    async def run():
        repo = await setup(env, [ALIBABA, MIMO] * 6)
        results = await asyncio.gather(*(claim(repo, i) for i in range(12)))
        assert sum(results[::2]) == 3
        assert sum(results[1::2]) == 2
        assert (await lane.status(repo))["in_flight"] == 3

    asyncio.run(run())


def agents(now, bad=None, **meta):
    return [
        dict(
            host=h,
            kind="zeroclaw",
            status="offline" if h == bad else "online",
            last_heartbeat=now,
            metadata=meta if h == "cerberus" else {},
        )
        for h in ("cerberus", "proteus", "hydra")
    ]


@pytest.mark.parametrize("mode", ["offline", "drained"])
def test_failover_delay_and_hysteresis(env, mode):
    def fleet(now):
        result = agents(now, bad="cerberus" if mode == "offline" else None, draining=mode == "drained")
        if mode == "stale":
            result[0]["last_heartbeat"] = 0
        return result

    state, move = lane.evolve(None, fleet(1000), 1000)
    assert move is None
    state, move = lane.evolve(state, fleet(1599), 1599)
    assert state["host"] == "cerberus"
    state, move = lane.evolve(state, fleet(1600), 1600)
    assert move == dict({"from": "cerberus", "to": "proteus"}, reason="holder unavailable or drained", at=1600)
    state, _ = lane.evolve(state, agents(1601), 1601)
    state, _ = lane.evolve(state, agents(2200), 2200)
    assert state["host"] == "proteus"
    state, move = lane.evolve(state, agents(2201), 2201)
    assert state["host"] == "cerberus"
    assert move["reason"] == "preferred host healthy"


def test_build_busy_failover_candidate_skipped(env):
    fleet = agents(1000, bad="cerberus")
    fleet[1]["metadata"] = {"build_busy": "compile"}
    state, _ = lane.evolve(None, fleet, 1000)
    for a in fleet:
        a["last_heartbeat"] = 1600
    state, _ = lane.evolve(state, fleet, 1600)
    assert state["host"] == "hydra"


def test_persisted_lease_and_move_audit(env):
    async def run():
        repo = await setup(env, [])
        async with repo.connection() as tx:
            await tx.execute("UPDATE agents SET status='offline' WHERE host='cerberus'")
            await lane.refresh(repo, tx, time.time())
            await tx.commit()
        repo = SqliteHiveRepository(str(env / "bus.db"))
        async with repo.connection() as tx:
            now = time.time() + 601
            await tx.execute("UPDATE agents SET last_heartbeat=? WHERE host!='cerberus'", (now,))
            state = await lane.refresh(repo, tx, now)
            await tx.commit()
            async with tx.execute("SELECT payload FROM events WHERE kind='plan-lane.moved'") as cur:
                rows = await cur.fetchall()
            assert len(rows) == 1
            assert json.loads(rows[0][0])["to"] == "proteus"
            assert state["moved_from"] == "cerberus"
        assert (await lane.status(repo))["host"] == "proteus"

    asyncio.run(run())


def test_disabled_is_noop_and_empty_host_preserved(env, monkeypatch):
    monkeypatch.setenv("HIVE_PLAN_LANE_HOST", "")

    async def run():
        repo = await setup(env, [ALIBABA] * 5)
        repo.plan_lane_lock = AsyncMock(side_effect=AssertionError("disabled touched store"))
        await lane.tick(repo)
        assert all([await claim(repo, i, "hydra") for i in range(5)])
        assert (await lane.status(repo))["host"] == ""
        assert not (env / "holder").exists()

    asyncio.run(run())


def test_configured_default(env, monkeypatch):
    monkeypatch.delenv("HIVE_PLAN_LANE_HOST")
    assert lane.settings()[0] == "cerberus"
    monkeypatch.setenv("HIVE_PLAN_LANE_HOSTS", "proteus,hydra")
    assert lane.settings()[1] == ["proteus", "hydra", "cerberus"]


def test_lane_error_blocks_plan_only(env):
    async def run():
        repo = await setup(env, [ALIBABA, None])
        repo.plan_lane_lock = AsyncMock(side_effect=RuntimeError("store unavailable"))
        assert await claim(repo, 0) == 0
        assert await claim(repo, 1, "hydra") == 1

    asyncio.run(run())


def test_atomic_file_only_on_change(env):
    real_replace = os.replace
    with patch.object(lane.os, "replace", wraps=real_replace) as replace:
        lane.atomic_holder_file("cerberus")
        stamp = (env / "holder").stat().st_mtime_ns
        lane.atomic_holder_file("cerberus")
        assert replace.call_count == 1
        assert (env / "holder").stat().st_mtime_ns == stamp
        lane.atomic_holder_file("proteus")
        assert replace.call_count == 2
    assert (env / "holder").read_text() == "proteus\n"
    assert sorted(p.name for p in env.iterdir()) == ["holder"]


def test_file_replace_failure_preserves_holder_and_propagates(env):
    lane.atomic_holder_file("cerberus")
    with patch.object(lane.os, "replace", side_effect=OSError("disk")):
        with pytest.raises(OSError, match="disk"):
            lane.atomic_holder_file("proteus")
    assert (env / "holder").read_text() == "cerberus\n"
    assert len(list(env.iterdir())) == 1


def test_endpoint_shape_capabilities_and_real_dequeue(env, monkeypatch):
    import agent_bus
    from hive.bus import deps

    async def run():
        repo = await setup(env, [ALIBABA, None])
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            response = await client.get("/v1/plan-lane")
            assert response.status_code == 200
            assert set(response.json()) == {
                "host",
                "since",
                "failover_list",
                "max",
                "in_flight",
                "holders",
                "moved_from",
                "reason",
                "updated_at",
            }
            response = await client.post("/v1/jobs/0/claim", params={"by": urn("proteus")})
            assert response.status_code == 409, response.text
            response = await client.post("/v1/jobs/next", params={"agent_urn": urn("cerberus")})
            assert response.status_code == 200, response.text
            assert response.json()["id"] == "0"
            listing = (await client.get("/v1/agents")).json()["agents"]
            for agent in listing:
                assert ("plan-lane" in agent["capabilities"]) == (agent["host"] == "cerberus")
            assert (env / "holder").read_text() == "cerberus\n"

    asyncio.run(run())


def test_oracle_mutex_and_translation():
    from hive.persistence.oracle import OracleHiveRepository, _translate_sql

    class Cursor:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            pass

        async def fetchone(self):
            return (1,)

    class Tx:
        def execute(self, sql):
            assert sql == "SELECT id FROM plan_lane_lease WHERE id=1 FOR UPDATE"
            return Cursor()

    asyncio.run(OracleHiveRepository.plan_lane_lock(None, Tx()))
    sql, args = _translate_sql("UPDATE plan_lane_lease SET state_json=? WHERE id=1", ("{}",))
    assert "plan_lane_lease" in sql
    assert "?" not in sql
    assert args


def test_foreign_dequeue_skips_plan_but_claims_ordinary(env, monkeypatch):
    import agent_bus
    from hive.bus import deps

    async def run():
        repo = await setup(env, [ALIBABA, None])
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            response = await client.post("/v1/jobs/next", params={"agent_urn": urn("proteus")})
            assert response.status_code == 200, response.text
            assert response.json()["id"] == "1"
            response = await client.post("/v1/jobs/next", params={"agent_urn": urn("proteus")})
            assert response.status_code == 204, response.text
        async with repo.connection() as tx:
            async with tx.execute("SELECT status FROM jobs WHERE id='0'") as cur:
                assert (await cur.fetchone())[0] == "queued"

    asyncio.run(run())


def test_concurrent_http_dequeues_obey_both_provider_caps(ledger_env, monkeypatch):
    import agent_bus
    from hive.bus import deps

    async def run():
        repo = await setup(ledger_env, [ALIBABA, MIMO] * 4)
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            responses = await asyncio.gather(
                *(
                    client.post("/v1/jobs/next", params={"agent_urn": urn(host)})
                    for host in ("cerberus", "proteus", "hydra", "worker-extra") * 2
                )
            )
            assert all(r.status_code in (200, 204) for r in responses), [r.text for r in responses]
            assert sum(r.status_code == 200 for r in responses) == 5
            assert {r.headers["X-Hive-Claim-Result"] for r in responses if r.status_code == 204} == {
                "all_rungs_full",
            }
            assert (await lane.status(repo))["in_flight"] == 3

    asyncio.run(run())


def test_no_preference_unaffected_even_on_plan_agent(env):
    async def run():
        repo = await setup(env, [None])
        async with repo.connection() as tx:
            allowed, model = await lane.admit(repo, tx, "0", urn("hydra"), ALIBABA, "alibaba-plan", time.time())
            assert allowed
            assert model == ALIBABA

    asyncio.run(run())


def test_registry_error_preserves_ordinary_jobs_and_plan_pins(env, monkeypatch):
    def broken():
        raise OSError("registry unavailable")

    monkeypatch.setattr(lane, "registry", broken)

    async def run():
        repo = await setup(env, [ALIBABA, "ordinary-model"])
        assert await claim(repo, 0, "hydra") == 0
        assert await claim(repo, 1, "hydra") == 1

    asyncio.run(run())


def test_hysteresis_resets_when_preferred_flaps(env):
    state, _ = lane.evolve(None, agents(1000, bad="cerberus"), 1000)
    state, _ = lane.evolve(state, agents(1600, bad="cerberus"), 1600)
    state, _ = lane.evolve(state, agents(1700), 1700)
    state, _ = lane.evolve(state, agents(2200, bad="cerberus"), 2200)
    state, _ = lane.evolve(state, agents(2300), 2300)
    state, move = lane.evolve(state, agents(2800), 2800)
    assert state["host"] == "proteus"
    assert move is None
    state, _ = lane.evolve(state, agents(2900), 2900)
    assert state["host"] == "cerberus"


def test_old_heartbeat_counts_elapsed_time_before_first_observation(env):
    fleet = agents(2000)
    fleet[0]["last_heartbeat"] = 1000
    state, move = lane.evolve(None, fleet, 2000)
    assert state["host"] == "proteus"
    assert move["from"] == "cerberus"


def test_existing_running_claimed_routes_count_toward_own_cap(env):
    async def run():
        repo = await setup(env, [None, None, None, ALIBABA])
        async with repo.connection() as tx:
            for i, model in enumerate([ALIBABA, ALIBABA, "qwen4-max"]):
                await tx.execute(
                    "UPDATE jobs SET status='running', claimed_model=?, claimed_provider=? WHERE id=?",
                    (model, "alibaba-plan" if i == 2 else "worker", str(i)),
                )
            await tx.commit()
        assert await claim(repo, 3) == 0
        assert (await lane.status(repo))["in_flight"] == 3

    asyncio.run(run())


def test_status_does_not_write_lease_or_file(env):
    async def run():
        repo = await setup(env, [])
        assert (await lane.status(repo))["host"] == "cerberus"
        async with repo.connection() as tx:
            assert await repo.plan_lane_read(tx) is None
        assert not (env / "holder").exists()

    asyncio.run(run())


def test_oracle_schema_creates_and_seeds_persisted_singleton():
    from hive.persistence import oracle

    calls = []

    async def execute(raw, sql, *args):
        calls.append(sql)
        return []

    with patch.object(oracle, "_raw_execute", execute):
        asyncio.run(oracle.OracleHiveRepository._ensure_plan_lane(None, object()))
    assert any("CREATE TABLE plan_lane_lease" in sql for sql in calls)
    assert any("MERGE INTO plan_lane_lease" in sql for sql in calls)


def test_publication_failure_holds_only_plan_jobs(env, monkeypatch):
    import agent_bus
    from hive.bus import deps

    def broken(host):
        raise OSError("publication failed")

    monkeypatch.setattr(lane, "atomic_holder_file", broken)

    async def run():
        repo = await setup(env, [ALIBABA, None])
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            response = await client.post("/v1/jobs/next", params={"agent_urn": urn("cerberus")})
            assert response.status_code == 200, response.text
            assert response.json()["id"] == "1"
            response = await client.post("/v1/jobs/0/claim", params={"by": urn("cerberus")})
            assert response.status_code == 409

    asyncio.run(run())


@pytest.mark.parametrize("reverse", [False, True])
def test_stale_draining_worker_cannot_mask_a_healthy_host(env, reverse):
    fleet = agents(1000)
    fleet.append(
        dict(host="cerberus", kind="zeroclaw", status="offline", last_heartbeat=1, metadata={"draining": True})
    )
    if reverse:
        fleet.reverse()
    state, _ = lane.evolve(None, fleet, 1000)
    assert state["unhealthy_since"] is None


def test_deepseek_first_stays_direct_during_registry_failure(env, monkeypatch):
    def broken():
        raise OSError("registry")

    monkeypatch.setattr(lane, "registry", broken)
    assert lane.plan_model(["deepseek-v4-flash", ALIBABA]) is None
    assert lane.plan_model(["gpt-4o", ALIBABA]) == ALIBABA


@pytest.mark.parametrize("legacy", [True, False])
def test_repository_dequeue_obeys_shared_cap(env, monkeypatch, legacy):
    from types import SimpleNamespace

    async def run():
        repo = await setup(env, [ALIBABA] * 4)
        if legacy:
            async with repo.connection() as tx:
                await tx.execute("UPDATE agents SET model=?, provider=?", (ALIBABA, "alibaba-plan"))
                await tx.commit()
        else:
            monkeypatch.delenv("HIVE_PLAN_LANE_LEGACY_HOSTS")

        async def take(host):
            async with repo.connection() as tx:
                return await repo.claim_next_job(
                    tx,
                    agent_urn=urn(host),
                    now=time.time(),
                    active_statuses={"online", "idle"},
                    claim_lease_seconds=60,
                    host_denylist=set(),
                    match_capabilities=lambda *args: SimpleNamespace(eligible=True),
                    kind_aliases=lambda kind, runtime: {kind},
                    json_list=lambda v: json.loads(v) if v else [],
                    cost_tiers=["A", "B", "C"],
                    throttle_headroom=0.9,
                )

        if legacy:
            assert await take("proteus") is None
            assert [bool(await take("cerberus")) for _ in range(4)] == [True, True, True, False]
        else:
            claimed = await take("worker-extra")
            assert claimed["claimed_resources"]["provider"] == "alibaba-plan"
            assert [bool(await take("proteus")) for _ in range(3)] == [True, True, False]

    asyncio.run(run())


def test_failed_failover_holder_does_not_bypass_preferred_hysteresis(env):
    state, _ = lane.evolve(None, agents(1000, bad="cerberus"), 1000)
    state, _ = lane.evolve(state, agents(1600, bad="cerberus"), 1600)
    assert state["host"] == "proteus"
    fleet = agents(1601, bad="cerberus")
    fleet[1]["status"] = fleet[2]["status"] = "offline"
    state, _ = lane.evolve(state, fleet, 1601)
    fleet = agents(2201, bad="proteus")
    fleet[2]["status"] = "offline"
    state, move = lane.evolve(state, fleet, 2201)
    assert state["host"] == "proteus"
    assert move is None
    fleet = agents(2801, bad="proteus")
    fleet[2]["status"] = "offline"
    state, move = lane.evolve(state, fleet, 2801)
    assert state["host"] == "cerberus"
    assert move["reason"] == "preferred host healthy"


@pytest.mark.parametrize("terminal", ["done", "failed", "cancelled", "needs-review"])
def test_slot_lifecycle_and_plan_lane(ledger_env, monkeypatch, terminal):
    import agent_bus
    from hive.bus import deps

    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", "1")
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)

    async def run():
        repo = await setup(ledger_env, [ALIBABA, MIMO])
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            actor = urn("worker-extra")
            headers = {"X-Hive-Actor": actor}
            data = dict(provider="alibaba-plan", holder="loop", holder_kind="lieutenant", host="test", ttl_s=30)
            assert (await client.post("/v1/slots/acquire", json=data)).status_code == 401
            response = await client.post("/v1/slots/acquire", json=data, headers=headers)
            assert response.status_code == 200, response.text
            lease = response.json()
            assert set(lease) == {"lease_id", "expires_at"}
            lease_path = f"/v1/slots/{lease['lease_id']}"
            renewed = await client.post(lease_path + "/renew", json={"ttl_s": 60}, headers=headers)
            assert renewed.json()["expires_at"] > lease["expires_at"]
            full = await client.post("/v1/jobs/0/claim", params={"by": actor})
            assert full.status_code == 409
            assert full.headers["X-Hive-Claim-Result"] == "all_rungs_full"
            slots = (await client.get("/v1/slots")).json()["providers"]
            assert slots["alibaba-plan"]["held"] == (await client.get("/v1/plan-lane")).json()["in_flight"] == 1
            assert set(slots["alibaba-plan"]["holders"][0]) == {"holder", "kind", "host", "job_id", "age", "expires_in"}
            async with repo.connection() as tx:
                await tx.execute(
                    "UPDATE provider_slot_leases SET expires_at=? WHERE id=?", (time.time() - 1, lease["lease_id"])
                )
                await tx.commit()
            assert (await client.post(lease_path + "/renew", json={"ttl_s": 60}, headers=headers)).status_code == 404
            for i in range(2):
                assert (await client.post(f"/v1/jobs/{i}/claim", params={"by": actor})).status_code == 200
            monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", "tests/fixtures/provider-manifest-min.toml")
            availability = await client.get("/v1/route/availability", params={"host": "worker-extra"})
            assert availability.status_code == 200, availability.text
            providers = availability.json()["providers"]
            mimo = providers["mimo-plan"]
            assert (mimo["capacity"], mimo["in_flight"]) == (2, 1)
            assert mimo["reason"] not in {"grant_missing", "plan_lease_unavailable", "plan_lease_other_host"}
            for i, provider in [(0, "alibaba-plan"), (1, "mimo-plan")]:
                async with repo.connection() as tx:
                    await tx.execute("UPDATE jobs SET claim_lease_expires_at=? WHERE id=?", (time.time() + 30, str(i)))
                    await tx.commit()
                resp = await client.patch(f"/v1/jobs/{i}", json={"status": "running", "claimed_by": actor})
                assert resp.status_code == 200, resp.text
                summary = (await client.get(f"/v1/slots/{provider}")).json()
                assert (
                    summary["held"]
                    == (await client.get("/v1/plan-lane", params={"provider": provider})).json()["in_flight"]
                    == 1
                )
                assert summary["holders"][0]["expires_in"] > 30
                resp = await client.patch(
                    f"/v1/jobs/{i}", json={"status": terminal, "claimed_by": actor, "reason": "test"}
                )
                assert resp.status_code == 200, resp.text
                assert (await client.get(f"/v1/slots/{provider}")).json()["held"] == 0
                async with repo.connection() as tx:
                    async with tx.execute(
                        "SELECT released_at FROM provider_slot_leases WHERE provider=? AND holder=?",
                        (provider, str(i)),
                    ) as cur:
                        assert (await cur.fetchone())[0] is not None
            reacquire = await client.post("/v1/slots/acquire", json=data, headers=headers)
            assert reacquire.status_code == 200
            assert reacquire.json()["lease_id"] != lease["lease_id"]
            path = f"/v1/slots/{reacquire.json()['lease_id']}/release"
            for _ in range(2):
                assert (await client.post(path, headers=headers)).status_code == 200
            assert (await client.get("/v1/slots/alibaba-plan")).json()["free"] == 1

    asyncio.run(run())


def test_minimax_claim_uses_provider_cap_without_plan_host(env, monkeypatch):
    import agent_bus
    from hive.bus import deps

    monkeypatch.setenv("HIVE_SLOTS_MINIMAX", "1")

    async def run():
        repo = await setup(env, [None, None])
        preferred, hosts, _, _ = lane.settings()
        host = next(host for host in hosts if host != preferred)
        actor = urn(host)
        async with repo.connection() as tx:
            await tx.execute("UPDATE agents SET model='minimax-m3', provider='minimax' WHERE urn=?", (actor,))
            await tx.commit()
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            assert (await client.post("/v1/jobs/0/claim", params={"by": actor})).status_code == 200
            assert (await client.post("/v1/jobs/1/claim", params={"by": actor})).status_code == 409
            async with repo.connection() as tx:
                await tx.execute("UPDATE jobs SET claim_lease_expires_at=? WHERE id='0'", (time.time() - 1,))
                await tx.commit()
            assert (await client.post("/v1/jobs/1/claim", params={"by": actor})).status_code == 200
            response = await client.patch("/v1/jobs/0", json={"status": "running", "claimed_by": actor})
            assert response.status_code == 409
            response = await client.patch("/v1/jobs/1", json={"status": "queued", "claimed_by": actor})
            assert response.status_code == 200, response.text
            assert (await client.get("/v1/slots/minimax")).json()["held"] == 0

    asyncio.run(run())


def test_claim_bound_to_mimo_then_reports_local_route(env, monkeypatch):
    import agent_bus
    from hive.bus import deps

    async def run():
        repo = await setup(env, [MIMO])
        actor = urn(lane.settings()[0])
        now = time.time()
        async with repo.connection() as tx:
            assert (
                await repo.claim_job(
                    tx,
                    job_id="0",
                    agent_urn=actor,
                    now=now,
                    lease_expires_at=now + 900,
                    runtime="zeroclaw",
                    model=MIMO,
                    provider="mimo-plan",
                    cost_tier="B",
                )
                == 1
            )
            await tx.commit()
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            assert (await client.get("/v1/slots/mimo-plan")).json()["held"] == 1
            response = await client.patch(
                "/v1/jobs/0",
                json={
                    "status": "running",
                    "claimed_by": actor,
                    "claimed_model": "qwen38",
                    "claimed_provider": "custom.coder",
                },
            )
            assert response.status_code == 200, response.text
            assert (await client.get("/v1/slots/mimo-plan")).json()["held"] == 0

    asyncio.run(run())


def test_claim_and_external_acquire_share_one_provider_mutex(env, monkeypatch):
    import agent_bus
    from hive.bus import deps

    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", "1")
    monkeypatch.delenv("HIVE_SHARED_SECRET", raising=False)

    async def run():
        repo = await setup(env, [ALIBABA])
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        actor = urn(lane.settings()[0])
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            claim_response, acquire_response = await asyncio.gather(
                client.post("/v1/jobs/0/claim", params={"by": actor}),
                client.post(
                    "/v1/slots/acquire",
                    headers={"X-Hive-Actor": actor},
                    json={
                        "provider": "alibaba-plan",
                        "holder": "loop",
                        "holder_kind": "lieutenant",
                        "host": "test",
                        "ttl_s": 30,
                    },
                ),
            )
            assert sorted([claim_response.status_code, acquire_response.status_code]) == [200, 409]
            assert (await client.get("/v1/slots/alibaba-plan")).json()["held"] == 1

    asyncio.run(run())


@pytest.mark.parametrize("full", [False, True])
def test_plan_dequeue_when_minimax_is_saturated(ledger_env, monkeypatch, full):
    import agent_bus
    from hive import scheduler
    from hive.bus import deps

    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", "1")

    async def run():
        repo = await setup(ledger_env, [ALIBABA, ALIBABA])
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        actor = urn("worker-extra")
        if full:
            assert await claim(repo, 1, "proteus") == 1
        async with repo.connection() as tx:
            await tx.execute(
                "UPDATE agents SET model=?, provider=? WHERE urn=?",
                (scheduler.MINIMAX_MODEL, scheduler.MINIMAX_PROVIDER, actor),
            )
            await tx.execute(
                "INSERT INTO jobs (id,submitter_urn,kind,status,started_at,claimed_by,claimed_model,"
                "claimed_provider,claim_lease_expires_at) VALUES ('busy','submitter','test:lane','running',?,?,?,?,?)",
                (time.time(), actor, scheduler.MINIMAX_MODEL, scheduler.MINIMAX_PROVIDER, time.time() + 300),
            )
            await tx.commit()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            response = await client.post("/v1/jobs/next", params={"agent_urn": actor})
            if full:
                assert response.status_code == 204
                assert response.headers["X-Hive-Claim-Result"] == "all_rungs_full"
            else:
                assert response.status_code == 200, response.text
                assert response.json()["claimed_resources"]["provider"] == "alibaba-plan"
        async with repo.connection() as tx:
            async with tx.execute("SELECT COUNT(*) FROM events WHERE kind='minimax.pool.denied'") as cur:
                assert (await cur.fetchone())[0] == 0
            async with tx.execute("SELECT status FROM jobs WHERE id='0'") as cur:
                assert (await cur.fetchone())[0] == ("queued" if full else "claimed")

    asyncio.run(run())


def test_ledger_status_and_legacy_env_noop(ledger_env, monkeypatch, caplog):
    import agent_bus
    from hive.bus import deps

    lane.log_ignored_host.cache_clear()
    caplog.set_level("INFO", logger=lane.__name__)

    async def run():
        repo = await setup(ledger_env, [ALIBABA])
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        repo.plan_lane_read = AsyncMock(side_effect=AssertionError("legacy lease read"))
        repo.plan_lane_lock = AsyncMock(side_effect=AssertionError("legacy lease lock"))

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            status = (await client.get("/v1/plan-lane")).json()
            assert status == dict(
                host=None,
                since=None,
                failover_list=[],
                max=3,
                in_flight=0,
                holders=[],
                moved_from=None,
                reason=None,
                updated_at=None,
            )
            actor = urn("worker-extra")
            assert (await client.post("/v1/jobs/0/claim", params={"by": actor})).status_code == 200
            status = (await client.get("/v1/plan-lane")).json()
            assert status["host"] is None
            assert status["in_flight"] == 1
            assert [(row["holder"], row["host"]) for row in status["holders"]] == [("0", "worker-extra")]
            agents = (await client.get("/v1/agents")).json()["agents"]
            assert all("plan-lane" not in (row["capabilities"] or []) for row in agents)
        assert not (ledger_env / "holder").exists()

    asyncio.run(run())
    assert caplog.text.count("HIVE_PLAN_LANE_HOST is ignored") == 1


def test_status_accepts_occupancy_without_holder_details(ledger_env, monkeypatch):
    async def run():
        repo = await setup(ledger_env, [])
        monkeypatch.setattr(lane, "summaries", AsyncMock(return_value={"alibaba-plan": {"cap": 4, "held": 0}}))
        status = await lane.status(repo, include_health=True)
        assert status["holders"] == []
        assert status["provider_slots"] == {"alibaba-plan": {"cap": 4, "held": 0}}

    asyncio.run(run())


def test_expired_job_holder_is_reclaimed(ledger_env, monkeypatch):
    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", "1")

    async def run():
        repo = await setup(ledger_env, [ALIBABA, ALIBABA])
        assert await claim(repo, 0, "worker-extra") == 1
        assert await claim(repo, 1, "proteus") == 0
        async with repo.connection() as tx:
            await tx.execute("UPDATE jobs SET claim_lease_expires_at=? WHERE id='0'", (time.time() - 1,))
            await tx.commit()
        assert (await lane.status(repo))["in_flight"] == 0
        assert await claim(repo, 1, "proteus") == 1
        assert [row["holder"] for row in (await lane.status(repo))["holders"]] == ["1"]

    asyncio.run(run())


def test_dequeue_continues_after_a_full_plan_provider(ledger_env, monkeypatch):
    import agent_bus
    from hive.bus import deps

    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", "1")

    async def run():
        repo = await setup(ledger_env, [ALIBABA, ALIBABA, None])
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        assert await claim(repo, 0) == 1
        async with repo.connection() as tx:
            await tx.execute("UPDATE jobs SET priority=100 WHERE id='1'")
            await tx.commit()

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            response = await client.post("/v1/jobs/next", params={"agent_urn": urn("worker-extra")})
            assert response.status_code == 200, response.text
            assert response.json()["id"] == "2"

        async with repo.connection() as tx:
            async with tx.execute("SELECT status, retry_count FROM jobs WHERE id='1'") as cur:
                assert tuple(await cur.fetchone()) == ("queued", 0)

    asyncio.run(run())


def test_alibaba_fleet_race_expiry_and_cooling(ledger_env, monkeypatch):
    from hive.bus import provider_slots

    now = 1_800_000_000.0
    monkeypatch.setattr(provider_slots, "time", type("Clock", (), {"time": staticmethod(lambda: now)}))
    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", "4")
    monkeypatch.setenv("HIVE_ALIBABA_PLAN_COOLDOWN_SECONDS", "300")

    async def run():
        nonlocal now
        repo = await setup(ledger_env, [])

        async def acquire(index):
            async with repo.connection() as tx:
                ok, result = await provider_slots.acquire(
                    repo,
                    tx,
                    provider="alibaba-plan",
                    holder=f"worker-{index}",
                    holder_kind="lieutenant",
                    host=f"host-{index % 8}",
                    ttl_s=30,
                    job_id=None,
                    actor=f"actor-{index}",
                )
                await tx.commit()
                return (index, result["lease_id"]) if ok else None

        async def race(indices):
            start = asyncio.Event()

            async def compete(index):
                await start.wait()
                return await acquire(index)

            tasks = [asyncio.create_task(compete(index)) for index in indices]
            start.set()
            return [result for result in await asyncio.gather(*tasks) if result]

        async def status(held, cooling=False):
            async with repo.connection() as tx:
                slot = (await provider_slots.summaries(tx))["alibaba-plan"]
                assert slot["in_flight"] == slot["held"] == held
                assert slot["cap"] == slot["max_in_flight_last_hour"] == 4
                assert slot["cooling"] is cooling
                assert len({row["holder"] for row in slot["holders"]}) == held

        async def release(index, lease_id):
            async with repo.connection() as tx:
                for _ in range(2):
                    result = await provider_slots.change(repo, tx, lease_id, f"actor-{index}")
                    assert result["released"]
                await tx.commit()

        first = await race(range(40))
        assert len(first) == 4
        await status(4)
        assert await acquire(first[0][0]) is None
        assert await race(range(40, 48)) == []  # unreleased holders still count

        await release(*first[0])
        replacement = await race(range(48, 60))
        assert len(replacement) == 1
        await status(4)

        now += 31  # crash the remaining holders, advancing the clock without sleeps
        await status(0)
        second = await race(range(60, 100))
        assert len(second) == 4
        index, lease_id = second[0]
        async with repo.connection() as tx:
            cooldown = await provider_slots.cool(repo, tx, lease_id, f"actor-{index}")
            await tx.commit()
        assert cooldown["cooling_until"] == now + 300

        await release(index, lease_id)
        await status(3, cooling=True)
        assert await race(range(100, 108)) == []
        now += 299
        await status(0, cooling=True)
        assert await race(range(108, 116)) == []
        now += 1
        assert len(await race(range(116, 148))) == 4
        await status(4)
        now += 3601
        async with repo.connection() as tx:
            slot = (await provider_slots.summaries(tx))["alibaba-plan"]
            assert slot["in_flight"] == slot["max_in_flight_last_hour"] == 0

    asyncio.run(run())


@pytest.mark.parametrize("provenance_only", [False, True])
def test_alibaba_claim_handoff_uses_one_slot_and_releases_before_job_ends(ledger_env, monkeypatch, provenance_only):
    import agent_bus
    from hive.bus import deps

    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", "1")

    async def run():
        repo = await setup(ledger_env, [ALIBABA, ALIBABA])
        monkeypatch.setattr(deps, "_HIVE_REPO", repo)
        actor = urn("worker-extra")
        headers = {"X-Hive-Actor": actor}
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:
            assert (await client.post("/v1/jobs/0/claim", params={"by": actor})).status_code == 200
            if provenance_only:
                async with repo.connection() as tx:
                    await tx.execute("DELETE FROM provider_slot_leases WHERE actor IS NULL AND holder='0'")
                    await tx.commit()
                assert (await client.get("/v1/slots/alibaba-plan")).json()["in_flight"] == 1
            payload = dict(
                provider="alibaba-plan",
                holder="launch",
                holder_kind="hive_job",
                host="worker-extra",
                job_id="0",
                ttl_s=60,
            )
            lease = await client.post("/v1/slots/acquire", json=payload, headers=headers)
            assert lease.status_code == 200, lease.text
            url = f"/v1/slots/{lease.json()['lease_id']}"
            assert (await client.post("/v1/slots/acquire", json=payload, headers=headers)).status_code == 409
            slots = (await client.get("/v1/slots/alibaba-plan")).json()
            assert slots["in_flight"] == 1 and slots["holders"][0]["holder"] == "launch"
            assert slots["holders"][0]["job_id"] == "0"
            assert (await client.post(url + "/cool", headers=headers)).status_code == 200
            assert (await client.post(url + "/release", headers=headers)).status_code == 200
            slots = (await client.get("/v1/slots/alibaba-plan")).json()
            assert slots["in_flight"] == 0 and slots["cooling"]
            assert (await client.post("/v1/jobs/1/claim", params={"by": actor})).status_code == 409
            assert (await client.get("/v1/jobs/0")).json()["status"] == "claimed"

    asyncio.run(run())


def test_alibaba_reservation_drop_preserves_colliding_tool_lease(ledger_env, monkeypatch):
    from hive.bus import provider_slots

    monkeypatch.setenv("HIVE_PLAN_LANE_MAX", "2")

    async def run():
        repo = await setup(ledger_env, [None])
        assert await claim(repo, 0)
        async with repo.connection() as tx:
            ok, lease = await provider_slots.acquire(
                repo,
                tx,
                provider="alibaba-plan",
                holder="0",
                holder_kind="tool",
                host="test",
                ttl_s=60,
                job_id=None,
                actor="tool-actor",
            )
            assert ok
            # Represent a legacy claim whose reservation comes from provenance.
            await tx.execute("UPDATE jobs SET claimed_model=? WHERE id='0'", (ALIBABA,))
            assert not await provider_slots.end_job_reservation(
                tx,
                "alibaba-plan",
                "0",
                urn("cerberus"),
                time.time(),
            )
            renewed = await provider_slots.change(repo, tx, lease["lease_id"], "tool-actor", ttl_s=60)
            assert renewed["lease_id"] == lease["lease_id"]
            ok, result = await provider_slots.acquire(
                repo,
                tx,
                provider="alibaba-plan",
                holder="another",
                holder_kind="tool",
                host="test",
                ttl_s=60,
                job_id=None,
                actor="tool-actor",
            )
            assert not ok and result["held"] == 2

    asyncio.run(run())


@pytest.mark.parametrize(
    "stored_host, allowed_host", [("WoRkEr-ExTrA", "worker-extra"), (None, "cerberus"), ("", "cerberus")]
)
def test_legacy_slot_host_normalizes_and_falls_back(env, stored_host, allowed_host):
    from hive.bus import provider_slots

    async def run():
        repo = await setup(env, [])
        async with repo.connection() as tx:
            await repo.plan_lane_save(tx, {"host": stored_host})
            for host, expected in [(allowed_host, True), ("other", False)]:
                ok, _ = await provider_slots.acquire(
                    repo,
                    tx,
                    provider="alibaba-plan",
                    holder=host,
                    holder_kind="tool",
                    host=host,
                    ttl_s=60,
                    job_id=None,
                    actor=urn(host),
                )
                assert ok is expected

    asyncio.run(run())


def test_released_mimo_lease_still_counts_live_claim(ledger_env, monkeypatch):
    monkeypatch.setenv("HIVE_SLOTS_MIMO_PLAN", "1")

    async def run():
        repo = await setup(ledger_env, [MIMO, MIMO])
        assert await claim(repo, 0) == 1
        async with repo.connection() as tx:
            await tx.execute(
                "UPDATE provider_slot_leases SET released_at=? WHERE provider='mimo-plan' AND holder='0'",
                (time.time(),),
            )
            await tx.commit()
        slots = await lane.status(repo, provider="mimo-plan")
        assert slots["in_flight"] == 1
        assert slots["holders"][0]["holder"] == "0"
        assert await claim(repo, 1) == 0

    asyncio.run(run())


def test_duplicate_released_alibaba_leases_count_mimo_claim_once(ledger_env, monkeypatch):
    from hive.bus import provider_slots

    monkeypatch.setenv("HIVE_SLOTS_MIMO_PLAN", "1")

    async def run():
        repo = await setup(ledger_env, [MIMO])
        assert await claim(repo, 0) == 1
        async with repo.connection() as tx:
            # Shadow the constrained table to simulate duplicate historical rows.
            await tx.execute("CREATE TEMP TABLE provider_slot_leases AS SELECT * FROM main.provider_slot_leases")
            for lease_id in ("released-one", "released-two"):
                await tx.execute(
                    "INSERT INTO provider_slot_leases "
                    "(id, provider, holder, holder_kind, acquired_at, released_at) "
                    "SELECT ?, 'alibaba-plan', id, 'hive_job', claimed_at, ? FROM jobs WHERE id='0'",
                    (lease_id, time.time()),
                )
            holders = await provider_slots.live_holders(tx, time.time())
            assert [holder["holder"] for holder in holders["mimo-plan"]] == ["0"]

    asyncio.run(run())
