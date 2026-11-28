"""Control-plane operator console data, answers, alerts and pin conversion (2026-11-07).

* ``GET /v1/cp/alerts`` (HCP-08): the alerts the runner tick recorded
  (:mod:`hive.cp.alerts`), plus a silent-loop check derived on read so a
  runner that stopped ticking is still reported. ``include_cleared=true``
  adds the cleared ones.
* ``POST /v1/cp/questions/{question_id}/answer`` (HCP-14): record a person's
  answer to one open question and release the row (:mod:`hive.cp.answers`).
  Orchestrator actors only (``X-Hive-Actor``, like ``/v1/admin/cp/approve``).
* ``GET /v1/cp/console`` and ``/v1/cp/console/{questions,hosts,routes}``
  (HCP-16): the data behind the questions, hosts and routes panels. Data only:
  the UI is a later change. Read-only and anonymous like every other listing.
* ``POST /v1/admin/cp/pins/convert`` (HCP-12): the ``eligible_hosts`` ->
  ``requirements`` conversion (:func:`hive.cp.placer_bus.apply_pin_conversion`),
  a dry-run report unless ``apply`` is true. Orchestrator actors only.
"""

from __future__ import annotations

import time
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

from hive.bus.deps import hive_repo, require_orchestrator_actor
from hive.cp import alerts as cp_alerts
from hive.cp import answers as cp_answers
from hive.cp.store import cp_connection

router = APIRouter()

SCHEMA_VERSION = 1


class AnswerRequest(BaseModel):
    """A person's answer to one control-plane question."""

    answer: str = Field(min_length=1, max_length=4000)
    #: retry | abandon | keep | note | merge_ready_hint (default note: the answer is recorded, nothing is done)
    decision: str = "note"


class PinConvertRequest(BaseModel):
    apply: bool = False
    limit: int | None = Field(default=None, ge=1, le=5000)
    job_ids: list[str] | None = None


async def _store_present(conn) -> bool:
    cursor = await conn.execute("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'decisions'")
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    return bool(rows)


@router.get("/v1/cp/alerts")
async def list_cp_alerts(include_cleared: bool = False):
    now = time.time()
    try:
        async with cp_connection() as conn:
            body = await cp_alerts.feed(conn, now=now, include_cleared=include_cleared)
    except RuntimeError as exc:  # no control-plane store configured on this backend
        return {"v": SCHEMA_VERSION, "store_present": False, "alerts": [], "count": 0, "error": str(exc)}
    return {"v": SCHEMA_VERSION, "now": now, **body}


@router.post("/v1/cp/questions/{question_id}/answer")
async def answer_cp_question(question_id: str, req: AnswerRequest, actor: str = Depends(require_orchestrator_actor)):
    now = time.time()
    async with cp_connection() as conn:
        try:
            out = await cp_answers.answer(
                conn, question_id, text=req.answer, decision=req.decision, actor=actor, now=now
            )
        except cp_answers.AnswerError as exc:
            raise HTTPException(exc.status, exc.detail) from exc
        await conn.commit()
    return {"v": SCHEMA_VERSION, **out, "actor": actor}


async def questions_panel(now: float) -> dict[str, Any]:
    async with cp_connection() as conn:
        if not await _store_present(conn):
            return {"store_present": False, "questions": [], "count": 0}
        questions = await cp_alerts.open_questions(conn)
        starts = await cp_alerts.first_asked(conn, [(q["loop"], q["job_id"]) for q in questions])
        notified = await cp_alerts.last_notified(conn)
    items = []
    for q in questions:
        since = starts.get((q["loop"], q["job_id"]), q["created_at"])
        last, count = notified.get((q["loop"], q["job_id"]), (None, 0))
        items.append(
            {
                "id": q["id"],
                "job_id": q["job_id"],
                "loop": q["loop"],
                "rule": q["rule"],
                "state": "escalated"
                if q["escalated"]
                else ("pending" if q["action"] == "decision_pending" else "open"),
                "question": q["question"],
                "human": q["human"] or None,
                "deadline_at": q["deadline_at"],
                "default_action": q["default_action"],
                "open_since": since,
                "age_s": max(now - float(since or now), 0.0),
                "renotified": count,
                "last_notified_at": last,
                "answer_url": f"/v1/cp/questions/{q['id']}/answer",
            }
        )
    items.sort(key=lambda item: -item["age_s"])
    return {
        "store_present": True,
        "questions": items,
        "count": len(items),
        "by_loop": _count_by(items, "loop"),
        "by_state": _count_by(items, "state"),
    }


def _count_by(items: list[dict[str, Any]], key: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for item in items:
        name = str(item.get(key) or "")
        out[name] = out.get(name, 0) + 1
    return dict(sorted(out.items()))


async def hosts_panel() -> dict[str, Any]:
    from hive.bus.routers.cp_hosts import list_cp_hosts

    body = await list_cp_hosts(refresh=False, include_stale=True)
    hosts = body.get("hosts") if isinstance(body, dict) else None
    rows = hosts if isinstance(hosts, list) else []
    return {
        "hosts": rows,
        "count": len(rows),
        "by_state": _count_by([h for h in rows if isinstance(h, dict)], "state"),
        "source": "/v1/cp/hosts",
    }


async def routes_panel(now: float) -> dict[str, Any]:
    from hive.bus.routers.cp_routes import build_routes

    body = await build_routes(now)
    routes = body.get("routes") if isinstance(body, dict) else None
    rows = [r for r in (routes if isinstance(routes, list) else []) if isinstance(r, dict)]
    return {
        "routes": rows,
        "count": len(rows),
        "saturated": sum(1 for r in rows if r.get("saturated")),
        "burned": sum(1 for r in rows if r.get("burned")),
        "source": "/v1/cp/routes",
    }


async def _panel(build) -> dict[str, Any]:
    """One panel; a panel that cannot be built says why instead of failing the console."""
    try:
        return await build()
    except Exception as exc:  # noqa: BLE001 - one broken panel never hides the others
        return {"error": f"{type(exc).__name__}: {exc}"}


@router.get("/v1/cp/console/questions")
async def console_questions():
    now = time.time()
    return {"v": SCHEMA_VERSION, "now": now, **await _panel(lambda: questions_panel(now))}


@router.get("/v1/cp/console/hosts")
async def console_hosts():
    return {"v": SCHEMA_VERSION, "now": time.time(), **await _panel(hosts_panel)}


@router.get("/v1/cp/console/routes")
async def console_routes():
    now = time.time()
    return {"v": SCHEMA_VERSION, "now": now, **await _panel(lambda: routes_panel(now))}


@router.get("/v1/cp/console")
async def console(alert_limit: int = Query(default=50, ge=0, le=500)):
    now = time.time()
    alerts_body = await _panel(lambda: list_cp_alerts())
    if isinstance(alerts_body.get("alerts"), list):
        alerts_body["alerts"] = alerts_body["alerts"][:alert_limit]
    return {
        "v": SCHEMA_VERSION,
        "now": now,
        "questions": await _panel(lambda: questions_panel(now)),
        "hosts": await _panel(hosts_panel),
        "routes": await _panel(lambda: routes_panel(now)),
        "alerts": alerts_body,
    }


@router.post("/v1/admin/cp/pins/convert")
async def convert_pins(req: PinConvertRequest, actor: str = Depends(require_orchestrator_actor)):
    from hive.cp import placer_bus

    async with hive_repo().connection() as db:
        report = await placer_bus.apply_pin_conversion(db, apply=req.apply, job_ids=req.job_ids, limit=req.limit)
        if req.apply:
            await db.commit()
    return {"v": SCHEMA_VERSION, "actor": actor, **report}
