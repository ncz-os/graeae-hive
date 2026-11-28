"""``POST /v1/cp/replay``: run stored or inline rows through the disposition
engine and report what it would decide. Read-only: it reads ``jobs`` and
``lifecycle`` for the ids it is given and never writes a lifecycle or
decisions row (:mod:`hive.cp.replay`).

The path needs BOTH stores: ``jobs`` is a bus table read through
``hive_repo()`` and ``lifecycle`` is a control-plane table read through
:func:`hive.cp.store.cp_connection`. The two connections are never held at
once (on the reference backend they are the same file, where an open write
transaction on one connection would block the other); the inline cases need
neither and touch no database.
"""

from __future__ import annotations

import time
from typing import Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

from hive.bus.deps import hive_repo, require_orchestrator_actor
from hive.cp import replay
from hive.cp.lifecycle import _review_marker
from hive.cp.store import cp_connection

router = APIRouter()

MAX_ROWS = 500


class ReplayRow(BaseModel):
    id: str
    status: str = "needs-review"
    review_state: str | None = None
    state: str | None = None
    triage_class: str = "unknown"
    age_min: float = 0.0
    facts: dict[str, Any] = Field(default_factory=dict)
    expected: dict[str, Any] | None = None
    logjam: int | None = None
    note: str | None = None


class ReplayRequest(BaseModel):
    rows: list[ReplayRow] = Field(default_factory=list)
    job_ids: list[str] = Field(default_factory=list)
    now: float | None = None


async def _bus_jobs(job_ids: list[str]) -> dict[str, tuple[Any, ...]]:
    """``jobs`` rows for ``job_ids`` (404 on the first unknown id), bus connection only."""
    jobs: dict[str, tuple[Any, ...]] = {}
    async with hive_repo().connection() as db:
        for job_id in job_ids:
            cur = await db.execute(
                "SELECT id, status, result, started_at, claimed_at FROM jobs WHERE id = ?", (job_id,)
            )
            job = await cur.fetchone()
            if job is None:
                raise HTTPException(status_code=404, detail=f"unknown job id: {job_id}")
            jobs[job_id] = tuple(job)
    return jobs


async def _lifecycle_rows(job_ids: list[str]) -> dict[str, tuple[Any, ...]]:
    """``lifecycle`` rows for ``job_ids``, control-plane connection only."""
    rows: dict[str, tuple[Any, ...]] = {}
    if not job_ids:
        return rows
    async with cp_connection() as tx:
        for job_id in job_ids:
            cur = await tx.execute("SELECT state, triage_class, entered_at FROM lifecycle WHERE job_id = ?", (job_id,))
            life = await cur.fetchone()
            if life is not None:
                rows[job_id] = tuple(life)
    return rows


async def _stored_cases(job_ids: list[str], now: float) -> list[dict[str, Any]]:
    jobs = await _bus_jobs(job_ids)
    lives = await _lifecycle_rows(job_ids)
    cases: list[dict[str, Any]] = []
    for job_id in job_ids:
        job_id_, status, result, started_at, claimed_at = jobs[job_id]
        case: dict[str, Any] = {
            "id": job_id_,
            "status": status,
            "review_state": _review_marker({"result": result}),
            "triage_class": "unknown",
        }
        entered = claimed_at or started_at
        life = lives.get(job_id)
        if life is not None:
            state, triage_class, entered_at = life
            case["state"] = state
            case["triage_class"] = triage_class or "unknown"
            entered = entered_at or entered
        case["age_min"] = max(0.0, (now - float(entered)) / 60.0) if entered is not None else 0.0
        cases.append(case)
    return cases


@router.post("/v1/cp/replay", dependencies=[Depends(require_orchestrator_actor)])
async def cp_replay(body: ReplayRequest):
    """Replay rows through the disposition engine; reports actions, never applies them.

    ``rows`` are inline cases (status, review_state, triage_class, age_min,
    facts, optional expected); ``job_ids`` are read from the bus. Unknown
    vocabulary is 400, an unknown job id 404. No lifecycle or decisions row
    is written."""
    if len(body.rows) + len(body.job_ids) > MAX_ROWS:
        raise HTTPException(status_code=422, detail=f"at most {MAX_ROWS} rows per replay")
    now = time.time() if body.now is None else float(body.now)
    cases: list[dict[str, Any]] = [row.model_dump(exclude_none=True) for row in body.rows]
    cases.extend(await _stored_cases(body.job_ids, now))
    try:
        return replay.replay_cases(cases)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
