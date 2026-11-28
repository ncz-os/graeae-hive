"""A job filed upstream leaves the queue (INBOX 26, part 1).

``POST /v1/admin/jobs/upstream`` records the PR/MR on the job (bus result) and
in the control plane's store, and moves its lifecycle row to
``submitted_upstream``: the triage view stops counting it. The poller that
brings it back on rework is a later part of item 26; this endpoint never
contacts GitHub or GitLab.
"""

from __future__ import annotations

import json
import time

from fastapi import APIRouter, Depends, HTTPException

from hive.bus.deps import emit_event, hive_repo, require_orchestrator_actor
from hive.bus.schemas import UpstreamRequest
from hive.cp import upstream
from hive.cp.store import cp_connection

router = APIRouter()


@router.post("/v1/admin/jobs/upstream")
async def record_upstream(req: UpstreamRequest, actor: str = Depends(require_orchestrator_actor)):
    """Record the upstream PR and take the row out of the triage queue."""
    job_id = str(req.job_id or "").strip()
    url = str(req.url or "").strip()
    if not job_id or not url:
        raise HTTPException(400, "job_id and url are required")
    if not (url.startswith("http://") or url.startswith("https://")):
        raise HTTPException(400, "url must be http(s)")
    now = time.time()
    async with hive_repo().connection() as tx:
        async with tx.execute("SELECT status FROM jobs WHERE id=?", (job_id,)) as cur:
            row = await cur.fetchone()
        if not row:
            raise HTTPException(404, "not_found")
    # ORDER MATTERS. The control-plane write is the one that stops the doctor
    # acting on the row (its lifecycle state); the bus result is the dashboard's
    # copy of the PR. Do the state first: a crash between the two leaves the row
    # filed upstream with the URL missing from the dashboard (recoverable by
    # re-posting this idempotent endpoint), never the reverse -- a row the
    # doctor still sweeps after a human filed it upstream.
    async with cp_connection() as conn:
        await upstream.ensure_schema(conn)
        pr = await upstream.mark_submitted(
            conn,
            job_id=job_id,
            url=url,
            repo=str(req.repo or ""),
            number=req.number,
            state=str(req.state or "open"),
            now=now,
        )
        await conn.commit()
    async with hive_repo().connection() as tx:
        async with tx.execute("SELECT result FROM jobs WHERE id=?", (job_id,)) as cur:
            current = await cur.fetchone()
        try:
            result = json.loads(current[0]) if current and isinstance(current[0], str) and current[0] else {}
        except (TypeError, ValueError):
            result = {}
        if not isinstance(result, dict):
            result = {}
        result["upstream_pr"] = {
            "url": url,
            "repo": str(req.repo or ""),
            "number": req.number,
            "state": str(req.state or "open"),
            "recorded_at": now,
            "recorded_by": actor,
        }
        updated = await hive_repo().patch_job_status(tx, job_id, sets={"result": json.dumps(result)})
        if not updated:
            raise HTTPException(409, "not_recorded")
        await emit_event(tx, "job.upstream", {"id": job_id, "url": url, "actor": actor}, commit=False)
        await tx.commit()
    return {"ok": True, **pr, "actor": actor, "state": upstream.SUBMITTED_UPSTREAM}


@router.post("/v1/admin/upstream/external")
async def record_external_upstream(req: UpstreamRequest, actor: str = Depends(require_orchestrator_actor)):
    """Record a PR/MR that was filed outside the Hive (2026-11-11: the operator's open GitHub PRs).

    No bus job carries it, so ``job_id`` is ignored and the row is keyed ``external:<repo>#<number>`` (or the URL):
    the upstream panel and the poller track it like any filed row; nothing is queued and nothing contacts a forge.
    """
    url = str(req.url or "").strip()
    if not (url.startswith("http://") or url.startswith("https://")):
        raise HTTPException(400, "url must be http(s)")
    repo = str(req.repo or "").strip()
    key = f"external:{repo}#{req.number}" if repo and req.number is not None else f"external:{url}"
    async with cp_connection() as conn:
        await upstream.ensure_schema(conn)
        pr = await upstream.mark_submitted(
            conn, job_id=key, url=url, repo=repo, number=req.number, state=str(req.state or "open"), now=time.time()
        )
        await conn.commit()
    return {"ok": True, **pr, "actor": actor, "external": True}


@router.get("/v1/cp/upstream")
async def list_upstream():
    """The Upstream PRs panel's feed (INBOX 26 part 1): every filed PR still on
    the panel, shaped for reading — url, repo, number, state, the PR's opened
    date, last-checked, rework count and days open, oldest open PR first.

    A read: no table, no rows; no writes, no GitHub/GitLab calls. Terminal rows
    leave the panel seven days after they went terminal; an open PR never does.
    """
    async with cp_connection() as conn:
        rows = await upstream.all_rows(conn)
    kept = upstream.panel_rows(rows, now=time.time())
    return {"v": 1, "count": len(kept), "rows": kept}
