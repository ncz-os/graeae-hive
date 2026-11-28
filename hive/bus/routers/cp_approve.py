"""A recorded human approval for the live merge train (INBOX 25).

``POST /v1/admin/cp/approve`` writes one row into the control plane's own store
(``cp.db``): who approved which job, when it expires, and why. The merge
decider reads it and lowers ``needs_approval`` to ``automatic`` while it is
live -- the executor still refuses a non-automatic tier, so this endpoint is
the only way a merge can ever run.
"""

from __future__ import annotations

import time

from fastapi import APIRouter, Depends, HTTPException

from hive.bus.deps import require_orchestrator_actor
from hive.bus.schemas import ApproveRequest
from hive.cp import approvals
from hive.cp.store import cp_connection

router = APIRouter()


@router.post("/v1/admin/cp/approve")
async def approve_merge(req: ApproveRequest, actor: str = Depends(require_orchestrator_actor)):
    """Record an approval; the next merge_train tick may act on it for its TTL."""
    job_id = str(req.job_id or "").strip()
    approved_by = str(req.approved_by or "").strip()
    if not job_id or not approved_by:
        raise HTTPException(400, "job_id and approved_by are required")
    if float(req.ttl_s) <= 0:
        raise HTTPException(400, "ttl_s must be positive")
    now = time.time()
    async with cp_connection() as conn:
        await approvals.ensure_schema(conn)
        row = await approvals.record(
            conn, job_id=job_id, approved_by=approved_by, now=now, ttl_s=float(req.ttl_s), reason=req.reason
        )
        await conn.commit()
    return {"ok": True, **row, "actor": actor, "reason": req.reason}
