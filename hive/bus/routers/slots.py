"""Subscription slot ledger endpoints."""

import os
import time
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, StringConstraints

from hive.bus import budget, provider_slots
from hive.bus.deps import hive_repo, require_mutation_actor
from hive.core.provider_slots import canonical, caps

router = APIRouter(prefix="/v1/slots")
Actor = Annotated[str, Depends(require_mutation_actor)]
TTL = Annotated[float, Field(gt=0, le=86400)]
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)]


class Acquire(BaseModel):
    provider: Name
    holder: Name
    holder_kind: Literal["hive_job", "lieutenant", "session", "tool"]
    host: Name
    ttl_s: TTL
    job_id: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=64)] | None = None


class Renew(BaseModel):
    ttl_s: TTL


class Outcome(BaseModel):
    provider: Name
    job_id: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=64)]
    outcome: Literal["clean", "negative", "hard_stop"]
    reset_at: float | None = None


def known_provider(provider):
    name = canonical(provider)
    if name not in caps():
        raise HTTPException(404, "Unknown slot provider")
    return name


@router.get("")
async def list_slots():
    """Read occupancy for every capped provider."""
    async with hive_repo().connection() as tx:
        return {"providers": await provider_slots.summaries(tx)}


@router.get("/{provider}")
async def get_slots(provider: str):
    """Read occupancy for one capped provider."""
    name = known_provider(provider)
    async with hive_repo().connection() as tx:
        return (await provider_slots.summaries(tx))[name]


@router.post("/acquire", responses={409: {"description": "Provider slot unavailable"}})
async def acquire_slot(req: Acquire, actor: Actor):
    """Acquire a slot. Alibaba rejects a holder that already has an active lease."""
    name = known_provider(req.provider)
    repo = hive_repo()
    async with repo.connection() as tx:
        ok, result = await provider_slots.acquire(
            repo, tx, provider=name, actor=actor, **req.model_dump(exclude={"provider"})
        )
        await tx.commit()
    return JSONResponse(result, status_code=200 if ok else 409)


@router.post("/outcomes")
async def report_outcome(req: Outcome, actor: Actor):
    """Record one idempotent per-job provider completion outcome."""
    name = known_provider(req.provider)
    repo = hive_repo()
    async with repo.connection() as tx:
        result = await provider_slots.report_outcome(
            repo, tx, provider=name, job_id=req.job_id, outcome=req.outcome, reset_at=req.reset_at,
        )
        await tx.commit()
    return result


@router.post("/{lease_id}/renew")
async def renew_slot(lease_id: str, req: Renew, actor: Actor):
    """Extend an active lease owned by this actor."""
    repo = hive_repo()
    async with repo.connection() as tx:
        result = await provider_slots.change(repo, tx, lease_id, actor, ttl_s=req.ttl_s)
        await tx.commit()
    if result is None:
        raise HTTPException(404, "No active slot lease for this actor")
    return result


@router.post("/{lease_id}/release")
async def release_slot(lease_id: str, actor: Actor):
    """Release a lease owned by this actor."""
    repo = hive_repo()
    async with repo.connection() as tx:
        result = await provider_slots.change(repo, tx, lease_id, actor)
        await tx.commit()
    if result is None:
        raise HTTPException(404, "Unknown slot lease for this actor")
    return result


@router.post("/{lease_id}/cool")
async def cool_slot(lease_id: str, actor: Actor):
    """Report a provider quota response while holding an Alibaba plan lease."""
    repo = hive_repo()
    async with repo.connection() as tx:
        result = await provider_slots.cool(repo, tx, lease_id, actor)
        await tx.commit()
    if result is None:
        raise HTTPException(404, "No active Alibaba plan lease for this actor")
    return result


@router.post("/jobs/{job_id}/drop-alibaba-reservation")
async def drop_alibaba_reservation(job_id: str, actor: Actor):
    """Drop the Alibaba claim reservation before executing a different route."""
    repo = hive_repo()
    async with repo.connection() as tx:
        await repo.lock_provider_slots(tx)
        result = await provider_slots.end_job_reservation(
            tx, "alibaba-plan", job_id, actor, time.time()
        )
        await tx.commit()
    if not result:
        raise HTTPException(409, "No active job claim for this actor")
    return {"released": True}


class BudgetRequest(BaseModel):
    attempt_id: Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,64}$")]
    job_id: Annotated[str, StringConstraints(min_length=1, max_length=64)]
    provider: Name
    model: Name
    max_input_tokens: Annotated[int, Field(strict=True, gt=0, le=2**31 - 1)]
    max_output_tokens: Annotated[int, Field(strict=True, gt=0, le=2**31 - 1)]


class BillableUsage(BaseModel):
    input_tokens: Annotated[int, Field(strict=True, ge=0, le=2**31 - 1)] | None = None
    output_tokens: Annotated[int, Field(strict=True, ge=0, le=2**31 - 1)] | None = None


async def budget_transaction(actor, handler, *args):
    # In development the normal actor header may be asserted without a secret.
    # A funded call requires the authenticated mode of the existing bus.
    if not os.environ.get("HIVE_SHARED_SECRET"):
        return JSONResponse(budget.PARK, status_code=409)
    repo = hive_repo()
    async with repo.connection() as tx:
        from hive.bus.budget_alerts import commit_status

        result = await handler(repo, tx, actor, *args)
        await commit_status(repo, tx, time.time())
    return JSONResponse(result, status_code=409 if result == budget.PARK else 200)


@router.post("/budget/reserve")
async def reserve_budget(req: BudgetRequest, actor: Actor):
    return await budget_transaction(actor, budget.reserve, req)


@router.post("/budget/{attempt_id}/start")
async def start_budget(attempt_id: str, actor: Actor):
    return await budget_transaction(actor, budget.change, attempt_id, "start")


@router.post("/budget/{attempt_id}/settle")
async def settle_budget(attempt_id: str, req: BillableUsage, actor: Actor):
    return await budget_transaction(actor, budget.change, attempt_id, "settle", req)


@router.post("/budget/{attempt_id}/release")
async def release_budget(attempt_id: str, actor: Actor):
    return await budget_transaction(actor, budget.change, attempt_id, "release")
