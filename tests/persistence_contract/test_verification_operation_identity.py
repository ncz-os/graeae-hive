"""Verification generations survive CP restart and the bus keeps one active check per head."""

import asyncio
import io
import json
import time
import urllib.error

import aiosqlite
import httpx
import pytest

import agent_bus
from hive.bus import deps
from hive.cp import bus_client, effect_journal, live_registry, live_verifier, operation_context

ACTOR = "urn:agent:claude-code:fixture:verification"
HEAD, FIRST, SECOND = "a" * 40, "b" * 40, "c" * 40


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("race", [False, True], ids=["changed-after-terminal", "changed-while-active"])
def test_verify_target_change_retry_and_response_loss(backend, tmp_path, monkeypatch, race):
    monkeypatch.setenv("HIVE_CP_OPERATIONS_APPLY", "1")
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: ACTOR)
    path = tmp_path / "cp.sqlite"

    async def scenario():
        now = time.time()
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO agents (urn,kind,host,session_id,runtime,started_at,last_heartbeat,status,cost_tier) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                (ACTOR, "claude-code", "fixture", "fixture", "claude-code", now, now, "online", "A"),
            )
            await tx.execute(
                "INSERT INTO agents (urn,kind,host,session_id,runtime,started_at,last_heartbeat,status,cost_tier) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                (
                    "urn:agent:zeroclaw:fixture:check",
                    "zeroclaw",
                    "fixture",
                    "check",
                    "zeroclaw",
                    now,
                    now,
                    "online",
                    "A",
                ),
            )
            await tx.execute(
                "INSERT INTO jobs (id,kind,submitter_urn,status,started_at,repo,head_branch) VALUES (?,?,?,?,?,?,?)",
                ("parent", "build:fixture", ACTOR, "needs-review", now, "fixture", "feature"),
            )
            await tx.commit()
        loop = asyncio.get_running_loop()
        drop_response = False
        submissions = []

        async def send(request):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app)) as http:
                if request.get_method() == "GET":
                    return await http.get(request.full_url)
                body = json.loads(request.data)
                if body.get("path") == "/v1/jobs":
                    submissions.append(body["body"])
                return await http.post(request.full_url, json=body)

        def opener(request, timeout):
            nonlocal drop_response
            result = asyncio.run_coroutine_threadsafe(send(request), loop).result(timeout=10)
            if result.status_code != 200:
                raise urllib.error.HTTPError(
                    request.full_url, result.status_code, "fixture", {}, io.BytesIO(result.content)
                )
            if drop_response and request.get_method() != "GET":
                drop_response = False
                raise OSError("reply lost after bus commit")
            return io.BytesIO(result.content)

        cp = bus_client.HttpBusClient("http://fixture", ACTOR, opener=opener, bus_job_rows=[])

        async def submit(base, attempt=0, predecessor=None, policy="v1"):
            row = {
                "job_id": "parent",
                "repo": "fixture",
                "head_branch": "feature",
                "base_branch": "main",
                "delivered_head": HEAD,
                "target_sha": base,
                "verification_target_branch": "main",
            }
            once = {"policy": policy, "attempt": attempt, "avoid_hosts": []}
            if predecessor:
                once["previous_child_id"] = predecessor
            entry = {
                "job_id": "parent",
                "action": "submit_verification",
                "inputs": {
                    "repo": "fixture",
                    "base_branch": "main",
                    "head_sha": HEAD,
                    "target_sha": base,
                    "verify_once": once,
                    "build_hosts": ["fixture"],
                },
            }

            async def dispatch():
                async with (
                    aiosqlite.connect(path) as conn,
                    operation_context.dispatch(conn, cp, "verifier", entry, row),
                ):
                    return await live_verifier.submit_verification(cp, entry, row)

            return await asyncio.to_thread(lambda: asyncio.run(dispatch()))

        async def terminate(child):
            async with repo.connection() as tx:
                await tx.execute("UPDATE jobs SET status='failed', ended_at=? WHERE id=?", (now, child))
                await tx.commit()

        drop_response = True
        with pytest.raises(bus_client.BusCallError, match="reply lost after bus commit"):
            await submit(FIRST)
        # The next daemon opens a fresh SQLite connection, retrieves the real remote receipt, and replays the same ID.
        async with aiosqlite.connect(path) as restarted:
            assert await effect_journal.reconcile_bus(restarted, cp) == {"queried": 1, "recovered": 1}
        first = (await submit(FIRST))["id"]
        if race:
            # An active check at FIRST cannot permanently satisfy SECOND's operation.
            with pytest.raises(live_registry.Refused, match="verification_open"):
                await submit(SECOND)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app)) as direct:
                # The ordinary endpoint still coalesces by head, across targets.
                result = await direct.post("http://fixture/v1/jobs", json=submissions[-1])
                assert result.status_code == 200
                assert result.json()["coalesced"] and result.json()["id"] == first
            with pytest.raises(live_registry.Refused, match="verification_open"):
                await submit(FIRST, policy="v2")
            async with repo.connection() as tx, tx.execute("SELECT count(*) FROM job_requeue_receipts") as cur:
                assert (await cur.fetchone())[0] == 1
        await terminate(first)
        second = (await submit(SECOND))["id"]
        assert second != first
        assert (await submit(SECOND))["id"] == second
        await terminate(second)
        # Replay against the bus without a reconciliation pass. Its committed operation
        # receipt must win before the child is considered for ordinary active dedup.
        drop_response = True
        with pytest.raises(bus_client.BusCallError, match="reply lost after bus commit"):
            await submit(SECOND, 1, second)
        third = (await submit(SECOND, 1, second))["id"]
        assert third not in {first, second}
        assert (await submit(SECOND, 1, second))["id"] == third
        await terminate(third)
        # After reuse expires, attempt zero can safely start again with a new terminal witness.
        fourth = (await submit(SECOND, 0, third))["id"]
        assert fourth not in {first, second, third}
        async with repo.connection() as tx:
            async with tx.execute("SELECT id,description FROM jobs WHERE parent_job_id='parent'") as cur:
                jobs = dict(await cur.fetchall())
        assert set(jobs) == {first, second, third, fourth}
        assert f"VERIFY_COMMITS_V1 {HEAD} {FIRST}" in jobs[first]
        assert all(f"VERIFY_COMMITS_V1 {HEAD} {SECOND}" in jobs[jid] for jid in (second, third, fourth))

    backend.run(scenario())


def test_pinned_legacy_attempt_and_unrelated_decisions():
    client = bus_client.HttpBusClient("http://fixture", ACTOR)

    def identity(action="submit_verification", target=FIRST, **facts):
        entry = {"job_id": "p", "action": action, "inputs": {"head_sha": HEAD, "target_sha": target}}
        with operation_context.bind(None, client, "verifier", entry, facts):
            return operation_context.current.get().identity

    assert identity(verification_head=HEAD, verification_attempts=0) == identity()
    assert identity(verification_head=HEAD[:12], verification_attempts=1) != identity()
    assert identity(verification_head=SECOND, verification_attempts=1) == identity()
    assert identity(target="") == identity(target="", verification_head=HEAD, verification_attempts=1)
    assert identity(action="wait", target=FIRST) == identity(action="wait", target=SECOND)
