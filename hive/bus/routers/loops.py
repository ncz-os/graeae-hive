"""HTTP controls for the opt-in control loops."""

from typing import Literal

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, Field

from hive.bus.deps import is_admin_tier, require_orchestrator_actor
from hive.cp.lifecycle_view import read_lanes
from hive.cp.loops import set_loop_control
from hive.cp.store import cp_connection

router = APIRouter()


class LoopUpdate(BaseModel):
    mode: Literal["off", "dry_run", "live"]
    actions_per_hour: int | None = Field(default=None, ge=0)
    #: the client's own name for who asked (the dashboard sends its urn); the authenticated actor is recorded too
    actor: str | None = Field(default=None, max_length=200)
    reason: str | None = Field(default=None, max_length=200)
    #: merge_train only: the lane whose apply flag must allow ``live``
    lane: str | None = Field(default=None, max_length=200)


async def _refusal(db, loop: str, update: LoopUpdate) -> str | None:
    """Why the loop refuses this mode (409), or ``None``.

    ``merge_train`` refuses ``live`` while its lane has ``apply: false`` (the
    named ``lane``, else every lane): a live train with no applying lane would
    report live and merge nothing.
    """
    if loop != "merge_train" or update.mode != "live":
        return None
    lanes = await read_lanes(db)
    if update.lane:
        lane = lanes.get(update.lane)
        if lane is None:
            return f"merge lane {update.lane!r} is not configured"
        return None if lane.apply else f"merge lane {update.lane!r} has apply: false"
    if not any(lane.apply for lane in lanes.values()):
        return "no merge lane has apply: true"
    return None


@router.put("/v1/cp/loops/{loop}")
async def put_loop_control(
    loop: str,
    update: LoopUpdate,
    actor: str = Depends(require_orchestrator_actor),
    authorization: str | None = Header(default=None),
):
    """Set a loop mode and per-hour action budget.

    Body ``{"mode", "actions_per_hour"?, "actor"?, "reason"?, "lane"?}``: 200
    with the updated loop record; 403 without admin tier; 404 unknown loop; 409
    when the loop refuses the mode (``merge_train`` ``live`` while its lane has
    ``apply: false``); 422 bad mode or budget.

    ``loop_control`` and ``decisions`` are control-plane tables, so the write
    goes through :func:`hive.cp.store.cp_connection` (the bus database on
    sqlite, the dedicated control-plane file on every other backend).
    """
    if not is_admin_tier(authorization):
        raise HTTPException(status_code=403, detail="loop control requires admin tier")
    async with cp_connection() as db:
        refused = await _refusal(db, loop, update)
        if refused is not None:
            raise HTTPException(status_code=409, detail=f"{loop} refuses live: {refused}")
        try:
            return await set_loop_control(
                db,
                loop,
                update.mode,
                update.actions_per_hour,
                actor=actor,
                reason=(update.reason or "").strip() or None,
                requested_by=(update.actor or "").strip() or None,
            )
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=f"unknown loop: {loop}") from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
