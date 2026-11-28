"""Versioned, authenticated dispatch for recoverable control-plane database effects."""

from __future__ import annotations

import re
from urllib.parse import unquote

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from hive.bus import deps, operation_receipts, schemas
from hive.bus.routers import admin, agents, cp_console, jobs, messages
from hive.core import verify_pins
from hive.core.operations import digest, operation_key

router = APIRouter()


class ObservedJob(BaseModel):
    model_config = ConfigDict(extra="forbid")
    job_id: str = Field(min_length=1)
    status: str | None = None
    retry_count: int | None = Field(default=None, strict=True, ge=0)
    repo: str | None = None
    base_branch: str | None = None
    head_branch: str | None = None
    head_sha: str | None = None
    result_hash: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class BusOperation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    decision: str = Field(pattern=r"^[0-9a-f]{64}$")
    step: str = Field(min_length=1, max_length=200)
    path: str
    body: dict
    observed: list[ObservedJob] = Field(default_factory=list, max_length=500)


# Each handler receives the same validated model and actor as its ordinary route.
# This is intentionally a closed set of database actions, never an arbitrary URL.
HANDLERS = {
    "/v1/jobs": (schemas.JobCreate, jobs.create_job, False),
    "/v1/messages": (schemas.MessagePublish, messages.publish_message, False),
    "/v1/admin/jobs/review": (schemas.ReviewRequest, admin.admin_submit_review, True),
    "/v1/admin/jobs/review-at-head": (schemas.ReviewAtHeadRequest, admin.admin_submit_review_at_head, True),
    "/v1/admin/jobs/review-bounded": (schemas.BoundedReviewRequest, admin.admin_bounded_review, True),
    "/v1/admin/jobs/review-reroute": (schemas.ReviewRerouteRequest, admin.admin_reroute_review, True),
    "/v1/admin/jobs/offer": (schemas.OfferRequest, admin.admin_offer_job, True),
    "/v1/admin/jobs/reclassify": (schemas.ReclassifyRequest, admin.admin_reclassify_jobs, True),
    "/v1/admin/jobs/requeue": (schemas.RequeueRequest, admin.admin_requeue_jobs, True),
    "/v1/admin/jobs/purge": (schemas.PurgeRequest, admin.admin_purge_jobs, False),
    "/v1/jobs/purge": (schemas.JobPurgeRequest, admin.purge_jobs, False),
    "/v1/admin/cp/pins/convert": (cp_console.PinConvertRequest, cp_console.convert_pins, True),
}


@router.post("/v1/cp/operations/apply")
async def apply_operation(
    req: BusOperation,
    actor: str = Depends(deps.require_orchestrator_actor),
    authorization: str | None = Header(default=None),
):
    """Apply one named bus action, or recover its original response after an interrupted reply."""
    maintenance = re.fullmatch(r"/v1/admin/hosts/([a-zA-Z0-9._%-]+)/maintenance", req.path)
    patch = re.fullmatch(r"PATCH /v1/jobs/([a-zA-Z0-9._-]+)", req.path)
    if patch:
        if (
            len(req.observed) != 1
            or req.observed[0].job_id != patch[1]
            or ("result" in req.body and req.observed[0].result_hash is None)
        ):
            raise HTTPException(422, "missing_observed_patch_revision")
        model, handler, needs_actor = schemas.JobUpdate, jobs.update_job, False
    elif maintenance:
        if not deps.is_admin_tier(authorization):
            raise HTTPException(403, "admin_tier_required")
        model, handler, needs_actor = schemas.HostMaintenance, agents.request_host_maintenance, True
    elif req.path in HANDLERS:
        model, handler, needs_actor = HANDLERS[req.path]
    else:
        raise HTTPException(422, "unsupported_operation_path")
    try:
        payload = model.model_validate(req.body)
    except ValidationError as exc:
        raise HTTPException(422, "invalid_operation_body") from exc
    if (
        req.path in {"/v1/jobs", "/v1/messages"}
        and (req.body.get("submitter_urn") or req.body.get("from_urn")) != actor
    ):
        raise HTTPException(403, "operation_actor_mismatch")
    if req.path == "/v1/jobs/purge" and (not payload.ids or payload.include_active):
        raise HTTPException(422, "explicit_terminal_purge_required")
    if req.path == "/v1/admin/cp/pins/convert" and (not payload.job_ids or len(payload.job_ids) != 1):
        raise HTTPException(422, "single_pin_required")
    if req.path == "/v1/admin/jobs/requeue":
        complete = {job.job_id for job in req.observed if job.status and job.retry_count is not None}
        if set(payload.job_ids) != complete:
            raise HTTPException(422, "missing_requeue_generation")
    guard = [job.model_dump(exclude_none=True) for job in req.observed]
    key = operation_key(actor, req.decision, req.step)
    signature = digest([req.path, req.body, guard])
    op = operation_receipts.Operation(deps.hive_repo(), key, signature, guard)
    prior = await op.receipt()
    if prior is not None:
        return prior
    token = operation_receipts.current.set(op)
    try:
        async with op.stack:
            # Admission probes for job submission run outside the writer transaction.
            if not patch and req.path not in {
                "/v1/jobs", "/v1/admin/jobs/review", "/v1/admin/jobs/review-at-head",
                "/v1/admin/jobs/review-bounded", "/v1/admin/jobs/review-reroute"
            }:
                await op.begin()
            if maintenance:
                answer = await handler(unquote(maintenance[1]), payload, actor, authorization)
            elif patch:
                answer = await handler(patch[1], payload)
            elif needs_actor:
                answer = await handler(payload, actor)
            else:
                answer = await handler(payload)
            if req.path == "/v1/jobs" and answer.get("coalesced") and payload.kind.lower().startswith("verify:"):
                # Active dedup proves only repo/head, not the target, suite policy or retry
                # generation. Only the original operation may commit a receipt for that child.
                try:
                    pinned = verify_pins.parse(payload.description or "")
                except ValueError as exc:
                    raise HTTPException(422, "invalid_verify_pin") from exc
                if pinned:
                    raise HTTPException(409, "duplicate")
            # End the binding before executing the real commit and after-commit hooks.
            operation_receipts.current.reset(token)
            token = None
            await op.finish(answer)
            return answer
    except operation_receipts.Completed as done:
        return done.response
    finally:
        if token is not None:
            operation_receipts.current.reset(token)


class ReceiptLookup(BaseModel):
    operations: list[BusOperation] = Field(min_length=1, max_length=16)


@router.post("/v1/cp/operations/receipts")
async def lookup_receipts(
    req: ReceiptLookup,
    actor: str = Depends(deps.require_orchestrator_actor),
    authorization: str | None = Header(default=None),
):
    """Read committed responses for this actor's exact request; an absent receipt never dispatches an action."""
    receipts = {}
    for item in req.operations:
        if item.path.startswith("/v1/admin/hosts/") and not deps.is_admin_tier(authorization):
            raise HTTPException(403, "admin_tier_required")
        guard = [job.model_dump(exclude_none=True) for job in item.observed]
        key = operation_key(actor, item.decision, item.step)
        receipt = await operation_receipts.Operation(
            deps.hive_repo(), key, digest([item.path, item.body, guard]), guard
        ).receipt()
        if receipt is not None:
            receipts[key] = receipt
    return {"receipts": receipts}
