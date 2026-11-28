"""Local engines share the provider slot ledger with the hosted plans."""

import asyncio
import json
import time
import tomllib

import httpx
import pytest

import agent_bus
from hive.bus import deps
from hive.bus import provider_slots
from hive.core import provider_slots as slot_config

CODING = ("qwen38", "custom.coder")
REVIEW = ("cerberus-reviewer", "cerberus-reviewer")


def _registry_slot(name):
    """One ``[[role_slot]]`` row from the model registry, by name."""
    import tomllib
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "hive" / "core" / "model-registry.toml"
    assert path.is_file(), f"model registry missing at {path}"
    with path.open("rb") as handle:
        rows = tomllib.load(handle).get("role_slot") or []
    matches = [row for row in rows if row.get("name") == name]
    assert matches, f"no [[role_slot]] named {name!r} in the model registry"
    return matches[0]


def _roster_route(name):
    """One reviewer-roster route row, by route id."""
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "hive" / "core" / "reviewer-roster.json"
    assert path.is_file(), f"reviewer roster missing at {path}"
    routes = json.loads(path.read_text()).get("routes") or []
    matches = [row for row in routes if row.get("id") == name]
    assert matches, f"no reviewer roster route named {name!r}"
    return matches[0]


def test_local_slots_are_in_the_ledger_with_fleet_caps():
    caps = slot_config.DEFAULT_CAPS
    assert {"tydeus-coder", "cerberus-reviewer"} <= set(caps)
    pool = _registry_slot("author.local-gpu")
    assert caps["tydeus-coder"] == pool["pool_hard_ceiling"] == 26
    assert caps["cerberus-reviewer"] == _roster_route("cerberus-reviewer")["concurrency"] == 8
    # Routing rows exist for both, and only those two local engines are capped.
    assert {"tydeus-coder", "cerberus-reviewer"} <= set(slot_config.SLOT_ROUTES)
    assert "arete-27b" not in caps and "tydeus-reviewer" not in caps


def test_local_claim_routing():
    assert slot_config.claim_provider("local/qwen38", None) == "tydeus-coder"
    assert slot_config.claim_provider(*CODING) == "tydeus-coder"
    assert slot_config.claim_provider("route:local/qwen38", "tydeus") == "tydeus-coder"
    assert slot_config.claim_provider(*REVIEW) == "cerberus-reviewer"
    assert slot_config.claim_provider("local/cerberus-reviewer", "local") == "cerberus-reviewer"
    roster = _roster_route("cerberus-reviewer")
    for alias in (roster["model_id"], "cerberus-narrator"):
        assert slot_config.claim_provider(alias, "cerberus") == "cerberus-reviewer"
    assert "cerberus-narrator" in roster["roles"]
    # Hosted plan routing is unchanged.
    assert slot_config.claim_provider("xiaomi/mimo-v2.6-flash", "mimo-plan") == "mimo-plan"
    assert slot_config.claim_provider("alibaba-plan/qwen4-max", None) == "alibaba-plan"
    assert slot_config.claim_provider("deepseek-direct/deepseek-v4-flash", None) is None


@pytest.mark.parametrize("model", [
    "qwen4-max", "qwen4-max-preview", "qwen3.8-max", "qwen3.8-flash",
    "glm-5.3", "glm-5.2", "qwen3.7-max", "qwen3.7-plus", "qwen3.6-flash",
])
def test_alibaba_plan_models_route_to_plan_slot(model):
    assert slot_config.claim_provider(model, None) is None
    for alias in (
        "alibaba", "alibaba_plan", "custom.alibaba_plan_qwen4_max",
        "custom.alibaba_plan_qwen4_max_preview", "custom.alibaba_plan_qwen3_8_max",
        "custom.alibaba_plan_qwen3_8_flash", "custom.alibaba_plan_glm_5_3",
    ):
        assert slot_config.claim_provider(model, alias) == "alibaba-plan"


@pytest.mark.parametrize(("model", "provider", "expected"), [
    ("qwen38", "custom.coder", "tydeus-coder"),
    ("cerberus-reviewer", "cerberus", "cerberus-reviewer"),
    ("xiaomi/mimo-v2.6-flash", None, "mimo-plan"),
    ("minimax/MiniMax-M2.5", None, "minimax"),
    ("qwen4-max", "tydeus", None),
    ("qwen4-max", "cerberus", None),
    ("MiniMax-M2.5", "minimax", "minimax"),
    ("xiaomi/mimo-v2.6-flash", None, "mimo-plan"),
])
def test_alibaba_plan_routes_do_not_collide_with_other_slots(model, provider, expected):
    assert slot_config.claim_provider(model, provider) == expected


@pytest.mark.parametrize(("model", "provider", "expected"), [
    ("qwen38", None, None),
    ("qwen38", "deepseek", None),
    ("qwen38", "minimax", "minimax"),
    ("coder", None, None),
    ("coder", "tydeus-coder", None),
    ("local/qwen38", "deepseek", None),
    ("local/qwen38", "minimax", "minimax"),
    ("local/qwen38", "cerberus", None),
    ("local/whatever", "x", None),
    ("local/whatever", "tydeus", None),
    ("local/unknown", "cerberus", None),
    ("gemma4-31b", None, None),
    ("gemma4-31b", "eih", None),
    ("gemma4-31b", "cerberus-reviewer", None),
    ("local/gemma4-31b", "cerberus", None),
    ("route:local/gemma4-31b", "tydeus", None),
    ("cerberus-gemma", "cerberus", None),
    ("amd-tokenlab/Qwen3.8-27B", "amd-tokenlab", None),
    ("fireworks/muse-glimmer-30b", "fireworks", None),
    ("remote/qwen38", "tydeus", None),
])
def test_local_slot_requires_matching_provider_and_model(model, provider, expected):
    assert slot_config.claim_provider(model, provider) == expected


@pytest.mark.parametrize(("model", "provider"), [
    ("tydeus-reviewer", "tydeus"),
    ("gpt-oss-20b", "cerberus"),
])
def test_uncapped_local_pair_precedes_namespace_matching(model, provider):
    assert (slot_config.canonical(provider), model) in slot_config.UNCAPPED_LOCAL
    for prefix in ("", "local/", "remote/"):
        assert slot_config.claim_provider(prefix + model, provider) is None
    assert slot_config.claim_provider("minimax/" + model, provider) is None
    assert slot_config.claim_provider(model, "minimax") == "minimax"


@pytest.mark.parametrize("provider", [None, ""])
@pytest.mark.parametrize(("model", "account"), [
    ("minimax/gpt-oss-20b", "minimax"),
    ("alibaba-plan/gpt-oss-20b", "alibaba-plan"),
    ("mimo-plan/tydeus-reviewer", "mimo-plan"),
])
def test_hosted_namespace_keeps_cap_without_provider(model, account, provider):
    assert slot_config.claim_provider(model, provider) == account


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_route_selector_skips_the_coder_at_cap(backend, monkeypatch):
    """The production selector receives occupancy from real job claims."""
    from hive.core import minimax_budget
    from hive.core.provider_manifest import DEFAULT_PATH, Manifest, manifest_selector
    from hive.cp.routes import Route

    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_SLOTS_TYDEUS_CODER", "2")

    monkeypatch.setattr(minimax_budget, "read_log_verdict", lambda **kwargs: None)
    # Exercise selector wiring independently of cross-file price validation.
    raw = DEFAULT_PATH.read_bytes()
    manifest = Manifest(tomllib.loads(raw.decode()), raw)
    routes = [Route(id="coder", model="qwen38", family="alibaba", provider="tydeus-coder")]

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        now = time.time()
        jobs = [backend.uid() for _ in range(2)]
        async with repo.connection() as tx:
            for job in jobs:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES (?,?,?,'queued',?)",
                    (job, actor, "test:route", now),
                )
            await tx.commit()

        async def ledger():
            """The full capped ledger: {provider: {"cap": n, "held": n}}."""
            async with repo.connection() as tx:
                holders = await provider_slots.live_holders(tx, time.time())
            return {
                name: {"cap": cap, "held": len(holders[name])}
                for name, cap in slot_config.caps().items()
            }

        def select(snapshot):
            stamp = time.time()
            selector = manifest_selector(
                manifest, lane="coding", now=stamp, routes=routes, jobs=(), host=None,
                state={"expires_at": stamp + 60, "provider_slots": snapshot}, ledger=None,
            )
            return selector, selector.select("S2", "coding", now=stamp)

        snapshot = await ledger()
        assert snapshot["tydeus-coder"]["held"] == 0
        _, picked = select(snapshot)
        assert [r["provider"] for r in picked] == ["tydeus-coder"]

        # Fill the coder to its cap through the claim path.
        for job in jobs:
            async with repo.connection() as tx:
                assert await repo.claim_job(
                    tx, job_id=job, agent_urn=actor, now=now, lease_expires_at=now + 900,
                    runtime="zeroclaw", model="qwen38", provider="custom.coder", cost_tier="local",
                ) == 1
                await tx.commit()

        snapshot = await ledger()
        assert snapshot["tydeus-coder"] == {"cap": 2, "held": 2}
        # At the cap the selector refuses the coder outright.
        selector, picked = select(snapshot)
        assert "tydeus-coder" not in [r["provider"] for r in picked]
        assert ("tydeus-coder", "provider_at_cap") in {
            (row["provider"], row["reason"]) for row in selector.skipped
        }

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
def test_claim_up_to_cap_and_over_cap_refused(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_SLOTS_TYDEUS_CODER", "2")

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        now = time.time()
        jobs = [backend.uid() for _ in range(3)]
        async with repo.connection() as tx:
            for job in jobs:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES (?,?,?,'queued',?)",
                    (job, actor, "test:route", now),
                )
            await tx.commit()

        async def claim(job):
            # The caller owns the commit (the router commits the claim tx).
            async with repo.connection() as tx:
                rows = await repo.claim_job(
                    tx, job_id=job, agent_urn=actor, now=now, lease_expires_at=now + 900,
                    runtime="zeroclaw", model="qwen38", provider="custom.coder", cost_tier="local",
                )
                await tx.commit()
                return rows

        async def ledger():
            """The full capped ledger: {provider: {"cap": n, "held": n}}."""
            async with repo.connection() as tx:
                holders = await provider_slots.live_holders(tx, time.time())
            return {
                name: {"cap": cap, "held": len(holders[name])}
                for name, cap in slot_config.caps().items()
            }

        async def held():
            """Slots held on tydeus-coder, from the same ledger the router gates on."""
            return (await ledger())["tydeus-coder"]["held"]

        assert await claim(jobs[0]) == 1
        assert await claim(jobs[1]) == 1
        assert await held() == 2
        # Over the cap: the claim is refused, so the caller climbs to the next rung.
        assert await claim(jobs[2]) == 0
        assert await held() == 2

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
@pytest.mark.parametrize(("slot", "route"), [("tydeus-coder", CODING), ("cerberus-reviewer", REVIEW)])
def test_concurrent_claims_stop_at_slot_cap(backend, monkeypatch, slot, route):
    monkeypatch.setenv("HIVE_SLOTS_" + slot.upper().replace("-", "_"), "3")

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        now = time.time()
        jobs = [backend.uid() for _ in range(12)]
        async with repo.connection() as tx:
            for job in jobs:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES (?,?,?,'queued',?)",
                    (job, actor, "test:route", now),
                )
            await tx.commit()

        async def claim(job):
            async with repo.connection() as tx:
                result = await repo.claim_job(
                    tx, job_id=job, agent_urn=actor, now=now, lease_expires_at=now + 900,
                    runtime="zeroclaw", model=route[0], provider=route[1], cost_tier="local",
                )
                await tx.commit()
                return result

        assert sorted(await asyncio.gather(*(claim(job) for job in jobs))) == [0] * 9 + [1] * 3
        async with repo.connection() as tx:
            holders = await provider_slots.live_holders(tx, now)
        assert len(holders[slot]) == 3

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_tydeus_pool_limits_authoring_and_admits_review_and_verify(backend, monkeypatch):
    from hive.core import role_slots
    from hive.cp import gpu_slots

    monkeypatch.delenv("HIVE_SLOTS_TYDEUS_CODER", raising=False)
    role = next(role for role in role_slots.load_default() if role.name == "author.local-gpu")
    pool = gpu_slots.role_caps(role)
    assert (pool.author_ceiling, pool.hard_ceiling, pool.reserve) == (22, 26, 3)

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        now = time.time()

        async def claim(kind):
            async with repo.connection() as tx:
                job = backend.uid()
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES (?,?,?,'queued',?)",
                    (job, actor, kind, now),
                )
                # Exercise the atomic pool limit that dequeue passes into claim_job.
                reserve = kind.startswith(pool.reserve_kinds)
                result = await repo.claim_job(
                    tx, job_id=job, agent_urn=actor, now=now, lease_expires_at=now + 900,
                    runtime="zeroclaw", model=CODING[0], provider=CODING[1], cost_tier="local",
                    pool_cap=pool.hard_ceiling if reserve else pool.author_ceiling, pool_models=[CODING[0]],
                )
                await tx.commit()
                return result

        for _ in range(22):
            assert await claim("build:test") == 1
        assert not gpu_slots.pool_allows("build:test", 22, pool)
        assert await claim("build:test") == 0
        for occupancy in range(22, 26):
            kind = "review:test" if occupancy % 2 == 0 else "verify:test"
            assert gpu_slots.pool_allows(kind, occupancy, pool)
            assert await claim(kind) == 1
        assert await claim("review:test") == await claim("verify:test") == 0
        async with repo.connection() as tx:
            holders = await provider_slots.live_holders(tx, now)
        assert len(holders["tydeus-coder"]) == 26

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
def test_over_cap_escalates_to_next_ladder_rung(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_SLOTS_TYDEUS_CODER", "1")
    monkeypatch.setenv("HIVE_SLOTS_MIMO_PLAN", "1")

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        now = time.time()
        jobs = [backend.uid() for _ in range(2)]
        async with repo.connection() as tx:
            for job in jobs:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES (?,?,?,'queued',?)",
                    (job, actor, "test:route", now),
                )
            await tx.commit()
        # The ladder hands the first job the local engine, the second the API rung.
        ladder = [CODING, ("xiaomi/mimo-v2.6-flash", "mimo-plan")]
        claimed = []
        for job in jobs:
            for model, provider in ladder:
                async with repo.connection() as tx:
                    rows = await repo.claim_job(
                        tx, job_id=job, agent_urn=actor, now=now, lease_expires_at=now + 900,
                        runtime="zeroclaw", model=model, provider=provider, cost_tier="standard",
                    )
                    await tx.commit()
                if rows:
                    claimed.append((model, provider))
                    break
        assert claimed == [CODING, ladder[1]]

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
@pytest.mark.parametrize("terminal", ["done", "failed", "cancelled"])
def test_local_lease_released_on_every_terminal_path(backend, monkeypatch, terminal):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        job = backend.uid()
        now = time.time()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_at, claimed_by, "
                "claim_lease_expires_at, claimed_model, claimed_provider) VALUES (?,?,?,'claimed',?,?,?,?,?,?)",
                (job, actor, "test:route", now, now, actor, now + 900, *REVIEW),
            )
            await provider_slots.record_job_claim(tx, "cerberus-reviewer", job, actor, now, now + 900)
            await tx.commit()
        async def lease_row():
            async with repo.connection() as tx:
                async with tx.execute(
                    "SELECT provider, released_at FROM provider_slot_leases WHERE holder=? AND actor IS NULL",
                    (job,),
                ) as cur:
                    return await cur.fetchall()

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as client:
            async def held():
                return (await client.get("/v1/slots/cerberus-reviewer")).json()["held"]

            assert await held() == 1
            # The lease exists and is live before the terminal transition.
            assert [(row[0], row[1] is None) for row in await lease_row()] == [("cerberus-reviewer", True)]
            response = await client.patch(
                f"/v1/jobs/{job}", json={"status": terminal, "claimed_by": actor, "reason": "test completion"}
            )
            assert response.status_code == 200, response.text
            assert await held() == 0
            # The layer that released it is the lease itself: the row is stamped
            # released, not merely absent from the live holder snapshot.
            assert [(row[0], row[1] is not None) for row in await lease_row()] == [("cerberus-reviewer", True)]

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres", "mysql", "oracle", "db2"], indirect=True)
def test_route_change_moves_the_local_lease(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        job = backend.uid()
        now = time.time()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_at, claimed_by, "
                "claim_lease_expires_at, claimed_model, claimed_provider) VALUES (?,?,?,'running',?,?,?,?,?,?)",
                (job, actor, "test:route", now, now, actor, now + 900, "qwen38", "custom.coder"),
            )
            await provider_slots.record_job_claim(tx, "tydeus-coder", job, actor, now, now + 900)
            await tx.commit()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as client:
            async def summary(name):
                return (await client.get(f"/v1/slots/{name}")).json()["held"]

            async def move(model, provider):
                response = await client.patch(f"/v1/jobs/{job}", json={
                    "status": "running", "claimed_by": actor,
                    "claimed_model": model, "claimed_provider": provider,
                })
                assert response.status_code == 200, response.text

            assert (await summary("tydeus-coder"), await summary("cerberus-reviewer")) == (1, 0)
            await move(*REVIEW)
            assert (await summary("tydeus-coder"), await summary("cerberus-reviewer")) == (0, 1)
            await move("xiaomi/mimo-v2.6-flash", "mimo-plan")
            summaries = (await client.get("/v1/slots")).json()["providers"]
            assert (summaries["tydeus-coder"]["held"], summaries["cerberus-reviewer"]["held"]) == (0, 0)
            assert summaries["mimo-plan"]["held"] == 1

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_providers_without_a_cap_are_unaffected(backend, monkeypatch):
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        now = time.time()
        jobs = [backend.uid() for _ in range(3)]
        async with repo.connection() as tx:
            for job in jobs:
                await tx.execute(
                    "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES (?,?,?,'queued',?)",
                    (job, actor, "test:route", now),
                )
            await tx.commit()
        # The uncapped TYDEUS reviewer route never gates, however many claims run.
        for job in jobs:
            async with repo.connection() as tx:
                rows = await repo.claim_job(
                    tx, job_id=job, agent_urn=actor, now=now, lease_expires_at=now + 900,
                    runtime="zeroclaw", model="tydeus-reviewer", provider="local", cost_tier="standard",
                )
                await tx.commit()
                assert rows == 1
        async with repo.connection() as tx:
            holders = await provider_slots.live_holders(tx, time.time())
        # live_holders pre-seeds one key per capped provider, so asserting on
        # the key set alone would prove nothing. What the requirement asks is
        # that an uncapped route consumes NO slot anywhere in the capped ledger:
        # no capped provider holds any of these claims, and the ledger is
        # globally empty.
        assert set(holders) == set(slot_config.caps())
        held = {name: {row["holder"] for row in rows} for name, rows in holders.items()}
        assert all(not (held[name] & set(jobs)) for name in held), held
        assert sum(len(rows) for rows in held.values()) == 0, held
        # An uncapped route consumes no slot by writing no lease at all, so the
        # claims must be live on the job rows and absent from the lease table.
        # Without this the test would also pass if every claim had silently
        # failed, which is what a gate on the uncapped route would look like.
        async with repo.connection() as tx:
            async with tx.execute(
                "SELECT id, status FROM jobs WHERE id IN (%s)" % ",".join("?" for _ in jobs),
                tuple(jobs),
            ) as cur:
                assert dict(await cur.fetchall()) == {job: "claimed" for job in jobs}
            async with tx.execute(
                "SELECT holder FROM provider_slot_leases WHERE holder IN (%s)" % ",".join("?" for _ in jobs),
                tuple(jobs),
            ) as cur:
                assert await cur.fetchall() == []

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
def test_slots_endpoint_lists_the_local_ledgers(backend, monkeypatch):
    """``GET /v1/slots`` reports the local ledgers and reflects live claims."""
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)

    async def run():
        repo = backend.repo
        actor = "urn:hive:zeroclaw:test:" + backend.uid()
        now = time.time()
        job = backend.uid()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES (?,?,?,'queued',?)",
                (job, actor, "test:route", now),
            )
            await tx.commit()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test") as client:
            caps = slot_config.caps()
            # A fresh database: every ledger is empty and free == cap.
            providers = (await client.get("/v1/slots")).json()["providers"]
            for name in ("tydeus-coder", "cerberus-reviewer"):
                assert providers[name]["cap"] == caps[name]
                assert providers[name]["held"] == 0
                assert providers[name]["free"] == caps[name]
                assert providers[name]["holders"] == []

            # One real claim: it must show up on the ledger it consumes and
            # nowhere else, so the "held == 0" above is a state, not a fluke.
            async with repo.connection() as tx:
                assert await repo.claim_job(
                    tx, job_id=job, agent_urn=actor, now=now, lease_expires_at=now + 900,
                    runtime="zeroclaw", model=REVIEW[0], provider=REVIEW[1], cost_tier="local",
                ) == 1
                await tx.commit()
            providers = (await client.get("/v1/slots")).json()["providers"]
            reviewer = providers["cerberus-reviewer"]
            assert (reviewer["held"], reviewer["free"]) == (1, caps["cerberus-reviewer"] - 1)
            assert [row["holder"] for row in reviewer["holders"]] == [job]
            assert providers["tydeus-coder"]["held"] == 0

    backend.run(run())


@pytest.mark.parametrize(
    ("model", "provider", "slot"),
    [
        ("cerberus-reviewer", "custom.reviewer", "cerberus-reviewer"),
        ("muse-glimmer-30b", "local", "cerberus-reviewer"),
        ("cerberus-reviewer", "cerberus", "cerberus-reviewer"),
        ("qwen38", "local", "tydeus-coder"),
        ("qwen38", "custom.coder", "tydeus-coder"),
        ("gemma4-31b", "custom.reviewer", None),
        ("gemma4-31b", "local", None),
        ("qwen38", "deepseek", None),
        ("unlisted-model", "local", None),
    ],
)
def test_claims_count_under_their_zoder_profile_names(model, provider, slot):
    """A claim names its route by zoder profile (custom.reviewer, local), not the ledger account."""
    from hive.core.provider_slots import claim_provider

    assert claim_provider(model, provider) == slot
