"""Questions are durable, deduplicated, precise and resolve when the loop moves on."""

import asyncio
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI

from hive.bus.routers import cp_decisions
from hive.cp import runner


def test_questions_endpoint_tracks_latest_loop_decision(tmp_path, monkeypatch):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            for stamp, job, action, human in [
                (1, "resolved", "ask_human", "Repair build route?"),
                (2, "resolved", "wait", None),
                (3, "pending", "ask_human", "Abandon pending at head abc after three failed builds?"),
            ]:
                await runner._insert_decision(
                    conn,
                    job_id=job,
                    loop="verifier",
                    rule="r",
                    action=action,
                    tier="automatic",
                    mode="dry_run",
                    inputs={},
                    outcome={"human": human},
                    timestamp=stamp,
                )
            await conn.commit()

            @asynccontextmanager
            async def connection(**_):
                yield conn

            monkeypatch.setattr(cp_decisions, "cp_connection", connection)
            app = FastAPI()
            app.include_router(cp_decisions.router)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
                response = await client.get("/v1/cp/questions")
                assert response.status_code == 200
                questions = response.json()["questions"]
                assert len(questions) == 1
                assert questions[0]["job_id"] == "pending"
                assert questions[0]["question"].startswith("Abandon pending")
                assert questions[0]["owner"] == "verifier"
                assert questions[0]["created_at"] == 3

    asyncio.run(work())
