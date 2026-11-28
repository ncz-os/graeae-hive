"""Managed event consumers against a disposable native PostgreSQL schema."""

import asyncio
import json
import os
import shutil
import socket
from importlib.metadata import version
from pathlib import Path

import httpx
import pytest
import uvicorn
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from hive.bus import deps
from hive.bus.domain import event_publication
from hive.bus.routers import events, events_v2, system

ROOT = Path(__file__).resolve().parents[2]
MIGRATION = ROOT / "migrations/2026-11-27-postgres-event-stream-v2.sql"
pytestmark = pytest.mark.parametrize("backend", ["postgres"], indirect=True)


async def install(repo):
    async with repo.connection() as tx:
        await tx._conn.execute("SET hive.pg_event_stream_v2 = '1'")
        await tx._conn.execute(MIGRATION.read_text())


def test_mcp_poll_migrates_numeric_checkpoint_then_resumes_late_commit(backend, monkeypatch):
    pytest.importorskip("mcp")
    if version("mcp").split(".", 1)[0] != "2":
        pytest.skip("MCP bridge requires the repository's pinned mcp>=2,<3 runtime")
    from hive.bus.app import app
    from hive.mcp import bridge, surface

    repo = backend.repo
    monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "1")
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    registry = surface.bus_registry()
    assert all(tool.path != "/v2/events" for tool in registry.values())
    assert "hive_v2_events_log" in registry
    monkeypatch.setattr(bridge, "HIVE_URL", "http://fixture")

    async def run():
        await install(repo)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app)) as client:
            monkeypatch.setattr(bridge, "client", client)
            # The read-side event tool does not confer authority to execute CP operations.
            refused = await bridge.handle_call_tool(
                "hive_cp_operations_apply",
                {"path": "/v1/jobs/purge", "body": {}},
                actor="urn:agent:zeroclaw:fixture:worker",
            )
            assert refused.is_error and json.loads(refused.content[0].text)["error"] == "orchestrator_only"

            async def get(args):
                outcome = await bridge.handle_call_tool("hive_v2_events_log", args)
                assert not outcome.is_error, outcome.content
                return json.loads(outcome.content[0].text)

            async with repo.connection() as slow, repo.connection() as fast:
                await slow.execute("INSERT INTO events (ts,kind,payload) VALUES (1,'slow','{}')")
                await deps.emit_event(fast, "fast", {})
                first = await get({"legacy_since_id": 2, "limit": 1})
                assert [row["event_id"] for row in first["events"]] == [2]
                assert first["migration"] == {"legacy_since_id": "2", "replay_from": first["earliest_cursor"]}
                await slow.commit()
            second = await get({"after": first["cursor"], "limit": 1})
            assert [row["event_id"] for row in second["events"]] == [1]
            assert not (await get({"after": second["cursor"]}))["events"]
            refused = await client.get(
                "http://fixture/v2/events/log", params={"after": second["cursor"], "legacy_since_id": 2}
            )
            assert refused.status_code == 400

    backend.run(run())


def test_real_dashboard_cutover_reload_and_rollback_without_cursor_loss(backend, monkeypatch):
    playwright = pytest.importorskip("playwright.async_api")
    repo = backend.repo
    monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "0")
    monkeypatch.setenv("HIVE_DASHBOARD_PATH", str(ROOT / "dashboard.html"))
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    app = FastAPI()
    app.include_router(system.router)
    app.include_router(events.router)
    app.include_router(events_v2.router)
    app.mount("/static", StaticFiles(directory=ROOT / "static"))

    @app.api_route("/v1/{unused:path}", methods=["GET", "POST"])
    async def other_dashboard_panels(unused: str):
        return {"urn": "urn:hive:fixture:dashboard"} if unused == "agents/register" else {}

    async def run():
        async with playwright.async_playwright() as pw:
            choices = (
                os.getenv("HIVE_TEST_CHROMIUM"),
                pw.chromium.executable_path,
                shutil.which("chromium"),
                shutil.which("google-chrome"),
                "/Applications/Chromium.app/Contents/MacOS/Chromium",
            )
            executable = next((p for p in choices if p and Path(p).is_file()), None)
            if not executable:
                pytest.skip("no Chromium installed for browser/PG integration")
            await install(repo)
            browser = await pw.chromium.launch(executable_path=executable)
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                sock.listen()
                server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="error", access_log=False))
                serving = asyncio.create_task(server.serve(sockets=[sock]))
                try:
                    async with asyncio.timeout(45):
                        while not server.started:
                            await asyncio.sleep(0.01)
                        page = await browser.new_page()
                        base = f"http://127.0.0.1:{sock.getsockname()[1]}"
                        requests = []
                        page.on("request", lambda r: requests.append(r.url.removeprefix(base)))
                        await page.goto(base, wait_until="domcontentloaded")
                        while not deps.EVENT_QUEUE:
                            await asyncio.sleep(0.02)
                        async with repo.connection() as slow, repo.connection() as fast:
                            await slow.execute("INSERT INTO events (ts,kind,payload) VALUES (1,'late-commit','{}')")
                            await deps.emit_event(fast, "legacy-delivered", {})
                            await page.wait_for_function("sessionStorage.getItem('hive-event-cursor') === '2'")
                            monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "1")
                            await page.reload(wait_until="domcontentloaded")
                            await page.wait_for_function("sessionStorage.getItem('hive-event-cursor')?.endsWith('.1')")
                            assert any("legacy_since_id=2" in path for path in requests)
                            await slow.commit()
                        await page.locator("#events .ek", has_text="late-commit").wait_for(state="attached")
                        assert await page.locator("#events .ek", has_text="late-commit").count() == 1
                        saved = await page.evaluate("sessionStorage.getItem('hive-event-cursor')")
                        assert saved.endswith(".2")
                        requests.clear()
                        monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "0")
                        await page.reload(wait_until="domcontentloaded")
                        await page.get_by_text("Its checkpoint is saved", exact=False).wait_for(state="attached")
                        assert await page.evaluate("sessionStorage.getItem('hive-event-cursor')") == saved
                        async with repo.connection() as tx:
                            await deps.emit_event(tx, "during-rollback", {})
                        monkeypatch.setenv("HIVE_PG_EVENT_STREAM_V2", "1")
                        await page.locator("#events .ek", has_text="during-rollback").wait_for(state="attached")
                        assert not any(path.split("?")[0] == "/v1/events" for path in requests)
                        assert await page.locator("#events .ek", has_text="legacy-delivered").count() == 0
                        assert await page.evaluate("sessionStorage.getItem('hive-event-cursor')") == saved[:-1] + "3"
                        await page.goto("about:blank")
                        async with repo.connection() as tx:
                            await deps.emit_event(tx, "missed-expired", {})
                            await event_publication.publish_batch(tx)
                            await tx.execute("UPDATE hive_event_journal_v2 SET published_at=1")
                            await event_publication.publish_batch(tx, cutoff=2)
                            await tx.commit()
                            await deps.emit_event(tx, "retained-after-gap", {})
                        await page.goto(base, wait_until="domcontentloaded")
                        await page.get_by_text("Event history changed or expired", exact=False).wait_for(
                            state="attached"
                        )
                        await page.locator("#events .ek", has_text="retained-after-gap").wait_for(state="attached")
                        assert await page.locator("#events .ek", has_text="missed-expired").count() == 0
                        await page.evaluate("sessionStorage.setItem('hive-event-cursor','v2.damaged')")
                        await page.reload(wait_until="domcontentloaded")
                        await page.get_by_text("Saved event checkpoint is invalid", exact=False).wait_for(
                            state="attached"
                        )
                        await page.locator("#events .ek", has_text="retained-after-gap").wait_for(state="attached")
                        assert await page.evaluate("sessionStorage.getItem('hive-event-cursor')") == saved[:-1] + "5"
                finally:
                    await browser.close()
                    server.should_exit = True
                    await asyncio.wait_for(serving, 10)

    backend.run(run())
