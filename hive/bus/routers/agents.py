"""Agent endpoints (Phase 1c router extraction).

Served under /v1/agents + /v1/hosts. Depends on hive.bus.deps (DB + shared
consts/helpers) and hive.bus.schemas — not on the agent_bus monolith.
"""

from __future__ import annotations

import hmac
import json
import os
import re
import time
import uuid

from fastapi import APIRouter, Depends, Header, HTTPException

from hive import scheduler as sched
from hive.bus.domain import elastic_slots
from hive.bus.domain import provider_families
from hive.bus.deps import (
    AUTH_METHODS,
    AUTONOMY_LEVELS,
    DEFAULT_PLAN_CAPS,
    HEARTBEAT_STALE_AFTER,
    HOST_DENYLIST,
    VALID_AGENT_STATUSES,
    connect_db,
    emit_event,
    hive_repo,
    is_admin_tier,
    make_urn,
    require_orchestrator_actor,
)
from hive.bus.domain.eligibility import RUNTIME_KIND_MAP, THROTTLE_HEADROOM
from hive.bus.schemas import AgentDeregister, AgentHeartbeat, AgentRegister, HostMaintenance
from hive.core.live_status import bound_heartbeat_metadata
from hive.core.models import cost_tier_for

router = APIRouter()

#: A client clock more than this far ahead of the server clock is rejected
#: (2026-11-09 phantom-agent order: "reject register/heartbeat whose
#: last_heartbeat/timestamp is more than a few minutes in the future; server
#: stamps time, ignores client time"). The five urn:agent:zeroclaw:contract:*
#: phantoms carried a fixed 2027 test-fixture NOW and never went stale.
CLIENT_CLOCK_SKEW_SEC = 300.0

#: Metadata keys that carry a client clock. A value absurdly in the future is
#: rejected the same way as a top-level timestamp field.
_CLIENT_CLOCK_KEYS = (
    "last_heartbeat",
    "lastheartbeat",
    "started_at",
    "registered_at",
    "updated_at",
    "timestamp",
    "ts",
    "heartbeat",
)


def _future_client_clocks(now: float, *values: object) -> list[str]:
    """Names of supplied client clocks that are more than the skew ahead of now."""
    bad: list[str] = []
    horizon = now + CLIENT_CLOCK_SKEW_SEC
    for name, value in values:
        if value is None:
            continue
        if isinstance(value, (int, float)) and not isinstance(value, bool) and float(value) > horizon:
            bad.append(name)
    return bad


def _reject_future_client_clocks(now: float, meta: dict | None = None, **fields: object | None) -> None:
    """422 when any supplied client clock is far in the future (server stamps)."""
    named: list[tuple[str, object]] = [(k, v) for k, v in fields.items()]
    if isinstance(meta, dict):
        for key in _CLIENT_CLOCK_KEYS:
            if key in meta:
                named.append((f"metadata.{key}", meta[key]))
    bad = _future_client_clocks(now, *named)
    if bad:
        raise HTTPException(
            422,
            f"client clock(s) {bad} more than {CLIENT_CLOCK_SKEW_SEC:.0f}s in the future: "
            "the server stamps time and rejects absurd client clocks",
        )


@router.post("/v1/agents/register")
async def register(req: AgentRegister):
    # #5 FIX (review 2026-05-23): reject minimally-incomplete registrations with 422 so
    # callers see the error instead of getting a null URN that bricks their session.
    _reject_future_client_clocks(time.time(), req.metadata, last_heartbeat=req.last_heartbeat)
    if (req.host or "").lower().strip() in HOST_DENYLIST:
        raise HTTPException(403, f"host {req.host!r} is in HIVE_HOST_DENYLIST")
    if not req.host or not req.host.strip():
        raise HTTPException(422, "host is required (e.g., 'studio' or hostname -s)")
    runtime = (req.runtime or "unknown").lower()
    kind = (req.kind or runtime).lower()
    if runtime == "unknown" and not req.kind:
        raise HTTPException(
            422,
            "must provide runtime (claude-code/opencode/codex/...) OR explicit kind. "
            "Defaulting to 'unknown' was masking session-bricking misregistrations.",
        )
    # If kind was provided but runtime omitted/unknown, default runtime to the
    # kind when the kind matches a known runtime identifier. Previously a
    # kind-only registration left runtime='unknown', which cascaded into
    # provider='unknown' + cost_tier='C', so default-A jobs never dequeued
    # AND the WORKER_ONLY_RUNTIMES role check stopped applying (unknown is
    # in ORCHESTRATOR_RUNTIMES). README, test/smoke.sh
    # all register kind-only. Fix: lift kind to runtime when safe.
    if runtime == "unknown" and req.kind:
        if kind in RUNTIME_KIND_MAP:
            runtime = kind
        else:
            # kind is not a recognised runtime alias — keep runtime='unknown'
            # but make the registration fail loud so callers fix it.
            raise HTTPException(
                422,
                f"kind={kind!r} provided without runtime; cannot infer "
                f"runtime. Provide an explicit runtime from "
                f"{sorted(RUNTIME_KIND_MAP.keys())}.",
            )
    allowed = RUNTIME_KIND_MAP.get(runtime, {runtime, "unknown"})
    if runtime != "unknown" and kind not in allowed and kind != runtime:
        raise HTTPException(
            status_code=422,
            detail=(
                f"identity-mismatch: runtime={runtime!r} cannot register as kind={kind!r}. "
                f"Allowed kinds for this runtime: {sorted(allowed)}. "
                f"Set kind to one of those (or omit it) — fixes opencode-misregistering-as-claude per advisory."
            ),
        )
    autonomy = (req.autonomy_level or "unknown").lower()
    if autonomy not in AUTONOMY_LEVELS:
        raise HTTPException(
            422,
            f"autonomy_level must be one of {sorted(AUTONOMY_LEVELS)}, got {autonomy!r}",
        )
    auth_method = (req.auth_method or "unknown").lower()
    if auth_method not in AUTH_METHODS:
        raise HTTPException(
            422,
            f"auth_method must be one of {sorted(AUTH_METHODS)}, got {auth_method!r}",
        )
    plan_cap_usd = req.plan_cap_usd if req.plan_cap_usd is not None else DEFAULT_PLAN_CAPS.get(auth_method, 50.0)
    provider = (req.provider or "unknown").lower()
    model = (req.model or "unknown").lower()
    # ATTRIBUTION AT REGISTRATION (2026-11-21): registered Codex workers report
    # family 'codex' (the tool) and claude-code agents report 'claude-code'
    # (the tool), never 'local' / 'google' / mis-labelled values. API routes
    # keep their own families ('openai' for GPT API spend, 'anthropic' for
    # Claude API credit).
    provider = provider_families.registration_provider(runtime, kind, provider)
    # EIH ban (operator 2026-06-18, reaffirmed 2026-10-17): the hive must never
    # advertise an EIH or closed-frontier authoring label. Legacy workers may
    # still register with an "eih"/"gpt-5.5" model string; the EIH gpt-5.5 route
    # no longer exists, and closed frontier models are forbidden on EIH, so
    # normalize any such label to the real served upstream (MiniMax) and drop the
    # openai provider so the registry reflects reality.
    if "gpt-5.5" in model or "eih" in model:
        model = sched.MINIMAX_MODEL
        if provider == "openai":
            provider = "minimax"
    tier = cost_tier_for(provider)
    # User directive 2026-05-26: allow opencode + codex to claim work at ALL
    # tiers (A/B/C) regardless of provider. They are flexible multi-provider
    # agentic CLIs and the tier-ceiling is a routing aid, not a real cost gate
    # for them.
    if kind in {"opencode", "codex", "doctor", "zeroclaw"}:
        tier = "A"
    session_id = str(uuid.uuid4())
    urn = make_urn(kind, req.host, session_id)
    now = time.time()
    # REGISTRATION DEDUP (2026-06-15): a stable per-worker-instance identity lets a
    # worker restart REPLACE its prior agents row instead of minting an endless
    # stream of uuid4 URNs (10,930 rows / 10,882 offline observed 2026-06-08 — the
    # root of dashboard duplicate-registration/inflation). The instance id is
    # carried in the metadata JSON (no schema change / no DDL on the live Oracle DB)
    # under the reserved key "_instance", so the dedup key is (host, kind, instance).
    #
    # Backward-compat invariant: dedup engages ONLY when req.instance is present.
    # claude/codex/system/mnemos and old workers send no instance -> the historical
    # "always a fresh URN" behavior is preserved untouched. This block can therefore
    # never break an existing agent kind.
    #
    # Concurrency note: the bus is a single-process asyncio app and a worker
    # registers exactly once per (re)start, so a self-collision (two simultaneous
    # registers for the SAME (host,kind,instance)) is not a real workload. We
    # deliberately do NOT add a DB unique key — that is DDL on the live Oracle prod
    # DB, which is out of scope for this change. The dedup is therefore best-effort:
    # in the pathological double-register race the worst case is one residual
    # duplicate row, which the existing agent-purge reaper still collects. This
    # trades a vanishingly-rare extra row for guaranteed bus availability (a register
    # is never blocked or serialized), which is the correct safety posture for the
    # most critical fleet component.
    instance = req.instance
    effective_metadata = (
        dict(bound_heartbeat_metadata(req.metadata)) if isinstance(req.metadata, dict) else ({} if instance else None)
    )
    if instance:
        effective_metadata["_instance"] = instance
    # Multi-model registration (codex worker ladder): the worker advertises
    # every model it is configured to dispatch on (its registration ``models``
    # list). The agents table has one ``model`` column (the host default), so
    # the full list rides in the metadata JSON — no DDL, and the same shape
    # other metadata readers ignore. The bus submit path reads it back for
    # served-model admission, so a pinned terra/sol job is not told
    # 'preferred_model_not_served' while that worker is online.
    advertised_models = req.models if isinstance(req.models, list) else []
    if advertised_models:
        # Materialize the metadata dict even when neither ``metadata`` nor
        # ``instance`` was supplied — otherwise ``effective_metadata`` is None
        # and the ladder is silently dropped (the 2026-11-21 registration bug).
        if not isinstance(effective_metadata, dict):
            effective_metadata = {}
        effective_metadata["_models"] = [str(m) for m in advertised_models if isinstance(m, str)]
    # Storage via the HiveMindRepository ABC on one transaction (EPIMONE shape):
    # insert-then-dedup is atomic, so an observer sees {old} or {new}, never
    # {empty} and never {old,new} post-commit.
    async with hive_repo().connection() as tx:
        await hive_repo().register_agent(
            tx,
            urn=urn,
            kind=kind,
            runtime=runtime,
            model=model,
            provider=provider,
            cost_tier=tier,
            autonomy_level=autonomy,
            auth_method=auth_method,
            plan_cap_usd=plan_cap_usd,
            subscription_pools_json=json.dumps(req.subscription_pools or []),
            host=req.host,
            session_id=session_id,
            pid=req.pid,
            capabilities_json=json.dumps(req.capabilities) if req.capabilities else None,
            version=req.version,
            started_at=now,
            last_heartbeat=now,
            metadata_json=json.dumps(effective_metadata) if effective_metadata else None,
        )
        if instance:
            try:
                await hive_repo().dedup_agent_instance(tx, host=req.host, kind=kind, instance=instance, keep_urn=urn)
            except Exception as _dedup_exc:
                # Dedup is best-effort: a failure never fails a register. The new
                # row is already inserted; worst case a stale duplicate lingers.
                print(
                    f"register dedup skipped for host={req.host} kind={kind} instance={instance!r}: {_dedup_exc!r}",
                    flush=True,
                )
        await emit_event(
            tx,
            "agent.online",
            {
                "urn": urn,
                "kind": kind,
                "runtime": runtime,
                "model": model,
                "provider": provider,
                "cost_tier": tier,
                "host": req.host,
                "autonomy_level": autonomy,
                "subscription_pools": req.subscription_pools or [],
            },
        )
        await tx.commit()
    return {
        "urn": urn,
        "session_id": session_id,
        "registered_at": now,
        "kind": kind,
        "runtime": runtime,
        "model": model,
        "provider": provider,
        "cost_tier": tier,
        "autonomy_level": autonomy,
        "auth_method": auth_method,
        "plan_cap_usd": plan_cap_usd,
        "subscription_pools": req.subscription_pools or [],
    }


@router.post("/v1/agents/heartbeat")
async def heartbeat(req: AgentHeartbeat):
    now = time.time()
    _reject_future_client_clocks(now, req.metadata, ts=req.ts, last_heartbeat=req.last_heartbeat)
    status = (req.status or "online").lower()
    if status not in VALID_AGENT_STATUSES:
        raise HTTPException(
            422,
            f"agent status must be one of {sorted(VALID_AGENT_STATUSES)}, got {status!r}",
        )
    # Storage via the HiveMindRepository ABC: metadata merge happens in the
    # storage layer; the caller owns the transaction + its commit (EPIMONE shape).
    async with hive_repo().connection() as tx:
        rowcount = await hive_repo().heartbeat_agent(
            tx,
            urn=req.urn,
            ts=now,
            status=status,
            # Live-status keys (doctor_activity / merge_pass_status) are cleaned and capped at 8 KB.
            metadata_patch=bound_heartbeat_metadata(req.metadata) if req.metadata is not None else None,
        )
        if rowcount:
            await tx.commit()
    if rowcount == 0:
        # 409 (not 404): the worker must (re)register. hive_worker.py's main loop
        # re-registers on 409, so a worker whose URN the bus dropped self-heals
        # instead of hammering 404s forever (2026-10-16: hydra zombie worker).
        raise HTTPException(409, f"agent not registered: {req.urn}")
    from hive.bus import plan_lane

    await plan_lane.tick(hive_repo())
    out: dict = {"ack": True, "ts": now}
    directives = await _maintenance_directives(req.urn)
    if directives:
        out["directives"] = directives
    return out


# ── host maintenance requests (operator 2026-11-03) ─────────────────────────
#
# "reap those disks and the doctor should know how to reap and proactively do
# it". The doctor cannot reach a worker host's disk; the bus is the only thing
# both talk to. A request is a timestamp stored in each of the host's worker
# agents' metadata (no schema change) and handed back on that agent's next
# heartbeat as ``directives``; the worker acts on a timestamp it has not
# honoured yet (edge-triggered: a request is honoured once, and removing the
# drain file it wrote resumes the host even though the timestamp stays).
# Old workers ignore the extra key. A heartbeat merge that read the metadata
# before the request was written can drop it; the doctor re-asks after its
# per-host interval when the worker never reports it honoured.

#: Agent kinds that run ``hive_worker.py`` (the only ones that honour a request).
MAINTENANCE_KINDS = ("zeroclaw", "codex")
MAINTENANCE_KEYS = ("reap_requested_at", "drain_requested_at", "drain_reason")
#: Only agents that heartbeated this recently are live (Codex luna round: a
#: stale "online" row must not take a request a later resume would act on).
MAINTENANCE_FRESH_SEC = 300.0
_HOST_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{0,62}$")


async def _maintenance_directives(urn: str) -> dict:
    """Read the agent's legacy timestamps and the host's timed drain."""
    try:
        async with connect_db() as db, db.execute(
            "SELECT a.metadata, d.deadline FROM agents a LEFT JOIN host_drains d "
            "ON d.host=LOWER(a.host) AND a.kind IN ('zeroclaw','codex') WHERE a.urn=?", (urn,)
        ) as cur:
            row = await cur.fetchone()
    except Exception:  # noqa: BLE001 -- a directive read never fails a heartbeat
        return {}
    if row is None:
        return {}
    try:
        meta = json.loads(row[0]) if row[0] else {}
    except (TypeError, ValueError):
        meta = {}
    if not isinstance(meta, dict):
        meta = {}
    directives = {k: meta[k] for k in MAINTENANCE_KEYS if meta.get(k) not in (None, "")}
    if row[1] is not None:
        directives["drain_deadline"] = float(row[1])
    return directives


@router.get("/v1/admin/hosts/{host}/maintenance")
async def host_maintenance_status(
    host: str,
    actor: str = Depends(require_orchestrator_actor),
    authorization: str | None = Header(default=None),
):
    if not is_admin_tier(authorization):
        raise HTTPException(403, "host maintenance needs the admin tier")
    host_key = host.strip().lower()
    async with connect_db() as db:
        async with db.execute("SELECT deadline FROM host_drains WHERE host=?", (host_key,)) as cur:
            row = await cur.fetchone()
        async with db.execute(
            "SELECT j.id FROM jobs j JOIN agents a ON a.urn=j.claimed_by "
            "WHERE LOWER(a.host)=? AND a.kind IN ('zeroclaw','codex') "
            "AND j.status IN ('offered','claimed','running')",
            (host_key,),
        ) as cur:
            active = [claim[0] async for claim in cur]
    return {"host": host_key, "drain_deadline": float(row[0]) if row else None, "active_jobs": active}


@router.post("/v1/admin/hosts/{host}/maintenance")
async def request_host_maintenance(
    host: str,
    req: HostMaintenance,
    actor: str = Depends(require_orchestrator_actor),
    authorization: str | None = Header(default=None),
):
    """Ask one host's Hive workers to reap scratch and/or drain (doctor or orchestrator).

    Needs a registered, active ``X-Hive-Actor`` and the admin tier (no admin
    token configured = nobody is admin tier). Timed drains are stored per host
    across worker restarts. Legacy timestamp requests require live workers."""
    # ``is_admin_tier`` fails closed when no admin token is configured (deps.py);
    # the gate here used to open in that case (audit 2026-11-11, M15).
    if not is_admin_tier(authorization):
        raise HTTPException(403, "host maintenance needs the admin tier")
    host_key = (host or "").strip().lower()
    if not _HOST_RE.match(host_key):
        raise HTTPException(422, f"invalid host {host!r}")
    if req.resume and (req.drain or req.reap or req.deadline_minutes is not None):
        raise HTTPException(422, "resume must be requested on its own")
    if req.deadline_minutes is not None and (not req.drain or req.reap):
        raise HTTPException(422, "deadline_minutes requires a drain-only request")
    if not (req.reap or req.drain or req.resume):
        raise HTTPException(422, "nothing requested: set reap, drain or resume")
    now = time.time()
    if req.resume or req.deadline_minutes is not None:
        deadline = None if req.resume else now + 60 * req.deadline_minutes
        async with connect_db() as db:
            if req.resume:
                await db.execute("DELETE FROM host_drains WHERE host=?", (host_key,))
            else:
                cur = await db.execute("UPDATE host_drains SET deadline=? WHERE host=?", (deadline, host_key))
                if cur.rowcount == 0:
                    await db.execute("INSERT INTO host_drains (host, deadline) VALUES (?,?)", (host_key, deadline))
            payload = {"host": host_key, "drain_deadline": deadline, "actor": actor, "reason": (req.reason or "")[:200]}
            await emit_event(
                db, "host.maintenance_resumed" if req.resume else "host.maintenance_requested",
                payload, commit=False,
            )
            await db.commit()
        return payload
    patch: dict = {}
    if req.reap:
        patch["reap_requested_at"] = now
    if req.drain:
        patch["drain_requested_at"] = now
        patch["drain_reason"] = (req.reason or "drain requested").strip()[:200]
    patch["maintenance_requested_by"] = actor
    kinds = ",".join("?" for _ in MAINTENANCE_KINDS)
    updated: list[str] = []
    async with connect_db() as db:
        async with db.execute(
            f"SELECT urn, metadata, last_heartbeat FROM agents WHERE LOWER(host)=? AND kind IN ({kinds}) "
            "AND status != 'offline' AND last_heartbeat >= ?",
            (host_key, *MAINTENANCE_KINDS, now - MAINTENANCE_FRESH_SEC),
        ) as cur:
            rows = [tuple(r) async for r in cur]
        for urn, raw, last_hb in rows:
            for _attempt in range(3):
                try:
                    meta = json.loads(raw) if raw else {}
                except Exception:  # noqa: BLE001
                    meta = {}
                if not isinstance(meta, dict):
                    meta = {}
                meta.update(patch)
                # Compare-and-set on the heartbeat we read: a heartbeat that
                # merged in between is re-read, never overwritten.
                cur = await db.execute(
                    "UPDATE agents SET metadata=? WHERE urn=? AND last_heartbeat=?",
                    (json.dumps(meta, default=str), urn, last_hb),
                )
                if (getattr(cur, "rowcount", 0) or 0) == 1:
                    updated.append(urn)
                    break
                async with db.execute("SELECT metadata, last_heartbeat FROM agents WHERE urn=?", (urn,)) as again:
                    fresh = await again.fetchone()
                if not fresh:
                    break
                raw, last_hb = fresh
        if updated:
            await emit_event(
                db,
                "host.maintenance_requested",
                {"host": host_key, "agents": updated, "reason": (req.reason or "")[:200], "actor": actor, **patch},
                commit=False,
            )
        await db.commit()
    if not updated:
        raise HTTPException(404, f"no live Hive worker agent on host {host_key!r}")
    return {"host": host_key, "agents": updated, **patch}


def _authorize_deregister(urn: str, actor: str | None, authorization: str | None, token: str | None) -> None:
    """Admin tier, or the agent itself (X-Hive-Actor == urn). Else 401/403."""
    if is_admin_tier(authorization):
        return
    actor = (actor or "").strip()
    if not actor:
        raise HTTPException(401, "X-Hive-Actor header (or the admin token) is required to deregister")
    if actor != urn:
        raise HTTPException(403, "only the admin tier or the agent itself may deregister an agent")
    # Same shared-secret layer as every other mutating route; the agent may be
    # offline already (a repeat call), so it is NOT required to be 'active'.
    secret = os.environ.get("HIVE_SHARED_SECRET")
    if secret and (not token or not hmac.compare_digest(str(token), str(secret))):
        raise HTTPException(401, "missing or incorrect X-Hive-Token")


@router.post("/v1/agents/{urn_path:path}/deregister")
async def deregister_agent(
    urn_path: str,
    req: AgentDeregister | None = None,
    x_hive_actor: str | None = Header(default=None, alias="X-Hive-Actor"),
    x_hive_token: str | None = Header(default=None, alias="X-Hive-Token"),
    authorization: str | None = Header(default=None),
):
    """Take an agent offline with a recorded reason. Idempotent.

    Allowed for the admin tier or the agent itself. The record lives in the
    agent's metadata under ``deregistered`` (no schema change). Repeating the
    call on an agent already offline WITH that record returns the same record
    and writes nothing: no second event, no second job release."""
    _authorize_deregister(urn_path, x_hive_actor, authorization, x_hive_token)
    reason = ((req.reason if req else None) or "").strip() or "deregistered"
    repo = hive_repo()
    async with repo.connection() as tx:
        for _attempt in range(3):
            async with tx.execute(
                "SELECT status, last_heartbeat, metadata FROM agents WHERE urn=?", (urn_path,)
            ) as cur:
                row = await cur.fetchone()
            if not row:
                raise HTTPException(404, f"agent not found: {urn_path}")
            status, last_hb, raw_meta = row
            try:
                meta = json.loads(raw_meta) if raw_meta else {}
            except Exception:
                meta = {}
            if not isinstance(meta, dict):
                meta = {}
            prior = meta.get("deregistered")
            if status == "offline" and isinstance(prior, dict):
                return {"ok": True, "urn": urn_path, "status": "offline", **prior}
            record = {
                "reason": reason,
                "deregistered_at": time.time(),
                "deregistered_by": "admin" if is_admin_tier(authorization) else urn_path,
            }
            meta["deregistered"] = record
            # Compare-and-set on the state we read, so two racing calls cannot
            # both win (and both emit): the loser re-reads and returns the record.
            cur = await tx.execute(
                "UPDATE agents SET status='offline', metadata=? WHERE urn=? AND status=? AND last_heartbeat=?",
                (json.dumps(meta, default=str), urn_path, status, last_hb),
            )
            if (getattr(cur, "rowcount", 0) or 0) != 1:
                continue
            released = await repo.release_unstarted_jobs_for_agent(tx, urn_path)
            for job_id in released:
                await emit_event(
                    tx,
                    "job.unclaimed",
                    {"id": job_id, "prior_claimer": urn_path, "reason": "agent_deregistered"},
                    commit=False,
                )
            await emit_event(
                tx,
                "agent.offline",
                {"urn": urn_path, "reason": "deregistered", "detail": reason},
            )
            return {"ok": True, "urn": urn_path, "status": "offline", **record}
    raise HTTPException(409, f"agent {urn_path} changed concurrently; retry")


@router.get("/v1/agents")
async def list_agents(
    status: str | None = None,
    kind: str | None = None,
    host: str | None = None,
    runtime: str | None = None,
    pid: int | None = None,
    cost_tier: str | None = None,
    include_offline: bool = False,
):
    if status and status not in VALID_AGENT_STATUSES:
        raise HTTPException(
            422,
            f"status must be one of {sorted(VALID_AGENT_STATUSES)}, got {status!r}",
        )
    # Storage via the HiveMindRepository ABC on a transaction (EPIMONE shape).
    async with hive_repo().connection() as tx:
        rows = await hive_repo().list_agents(
            tx,
            status=status,
            kind=kind,
            host=host,
            runtime=runtime,
            pid=pid,
            cost_tier=cost_tier,
            include_offline=include_offline,
        )
    from hive.bus import plan_lane

    # The synthetic capability represents ownership of the legacy host lease.
    if plan_lane.legacy_hosts_enabled() and plan_lane.settings()[0]:
        try:
            holder = (await plan_lane.status(hive_repo()))["host"]
        except Exception:
            holder = None
        for row in rows:
            caps = [c for c in (row.get("capabilities") or []) if c != "plan-lane"]
            if row.get("host", "").lower() == holder and (row.get("kind") == "zeroclaw" or row.get("runtime") == "zeroclaw"):
                caps.append("plan-lane")
            row["capabilities"] = caps
    for r in rows:
        # build display name: kind@host[pid] cwd:cwd_basename — distinguishes multiple sessions on same host
        meta = r.get("metadata") or {}
        cwd = meta.get("cwd") if isinstance(meta, dict) else None
        cwd_short = cwd.split("/")[-1] if cwd else None
        display = f"{r.get('kind')}@{r.get('host')}"
        if r.get("pid") is not None:
            display += f"[pid={r.get('pid')}]"
        if cwd_short:
            display += f" cwd={cwd_short}"
        r["display"] = display
        # READ-TIME FAMILY (2026-11-21): never rewrite the stored provider
        # column; expose the mapped family so old 'local' / 'google' rows still
        # read as codex / claude-code tool work on the dashboard.
        r["family"] = provider_families.agent_family_from_agent(
            r.get("kind"), r.get("runtime"), r.get("provider"), r.get("model")
        )
        phys = provider_families.metadata_host(r)
        if phys:
            r["physical_host"] = phys
    body: dict = {"count": len(rows), "agents": rows}
    # list_agents returns newest heartbeat first. Each reporter measures its whole host.
    now = time.time()
    _by_host: dict[str, list] = {}
    for r in rows:
        heartbeat = r.get("last_heartbeat")
        if r.get("status") not in {"online", "idle"} or not isinstance(heartbeat, (int, float)):
            continue
        if 0 <= now - heartbeat <= HEARTBEAT_STALE_AFTER and elastic_slots.slots_from_metadata(r.get("metadata")):
            _by_host.setdefault(str(r.get("host") or ""), []).append(r.get("metadata"))
    if _by_host:
        body["slots_by_host"] = {h: elastic_slots.aggregate_host_slots(m) for h, m in sorted(_by_host.items())}
    return body


def dashboard_offline_window() -> float:
    try:
        value = float(os.environ.get("HIVE_DASH_HIDE_OFFLINE_AFTER_S", "21600"))
        return value if 0 <= value < float("inf") else 21600
    except ValueError:
        return 21600


def bounded_plugins(meta: dict) -> dict:
    """Pass at most 16 JSON plugin envelopes, each with at most 64 KB of data."""
    if not isinstance(meta, dict):
        return {}
    plugins = meta.get("plugins")
    if not isinstance(plugins, dict):
        return {}
    out = {}
    for name, entry in list(plugins.items())[:16]:
        if not isinstance(entry, dict) or len(name) > 80:
            continue
        try:
            if len(json.dumps(entry, allow_nan=False).encode()) <= 65536:
                out[name] = entry
        except (ValueError, TypeError):
            continue
    return out


@router.get("/v1/agents/stats")
async def agent_stats():
    counts = {status: 0 for status in VALID_AGENT_STATUSES}
    async with (
        connect_db() as db,
        db.execute(
            "SELECT status, COUNT(*) FROM agents WHERE status='online' OR last_heartbeat >= ? GROUP BY status",
            (time.time() - dashboard_offline_window(),),
        ) as cur,
    ):
        async for status, count in cur:
            counts[status] = count
    total = sum(counts.values())
    return {
        "online": counts.get("online", 0),
        "stale": counts.get("stale", 0),
        "offline": counts.get("offline", 0),
        "total": total,
    }


@router.get("/v1/hosts")
async def list_hosts(include_stale: bool = False):
    """Aggregate view of all system-watcher agents: specs + current load.

    Returns one entry per host (latest system agent wins if multiple).
    Agents that last heartbeated > 60s ago are flagged as stale unless
    include_stale=true, in which case all are returned.
    Used by workers to make resource-aware routing decisions.

    Also the single source of truth for host ADDRESSES: `ip` is the routable
    LAN address a peer SSHes to, `addresses` lists every reachable IPv4, and
    `network` carries the raw block (ipv6, all_addresses). The system watcher
    reports these, so an agent can refresh its own infrastructure notes from
    this response instead of sweeping the segment and guessing.
    """
    cutoff = time.time() - 60  # 60s stale threshold
    sql = (
        "SELECT urn, host, status, last_heartbeat, capabilities, metadata, subscription_pools "
        "FROM agents WHERE kind='system'"
    )
    if not include_stale:
        sql += " AND last_heartbeat >= ?"
        args: list = [cutoff]
    else:
        args = []
    sql += " ORDER BY last_heartbeat DESC"
    seen_hosts: dict[str, dict] = {}
    async with connect_db() as db, db.execute(sql, args) as cur:
        async for r in cur:
            h = r[1]
            if h in seen_hosts:
                continue  # already have a newer entry for this host
            meta = json.loads(r[5]) if r[5] else {}
            if not isinstance(meta, dict):
                meta = {}
            plugins = bounded_plugins(meta)
            specs = meta.get("specs")
            specs = specs if isinstance(specs, dict) else {}
            load = meta.get("load")
            load = load if isinstance(load, dict) else {}
            age_s = time.time() - (r[3] or 0)
            # Addresses arrive in specs at registration and are refreshed in load on
            # every heartbeat; prefer load so a DHCP change is picked up promptly.
            # An empty heartbeat network must not blank out the registration-time
            # addresses; load wins when it contains either primary_ip or addresses.
            net = load.get("network")
            if not isinstance(net, dict) or not (net.get("primary_ip") or net.get("addresses")):
                net = specs.get("network")
            net = net if isinstance(net, dict) else {}
            seen_hosts[h] = {
                "ip": net.get("primary_ip"),
                "addresses": net.get("addresses") or [],
                "network": net,
                "host": h,
                "urn": r[0],
                "status": r[2],
                "last_heartbeat": r[3],
                "age_s": round(age_s, 1),
                "stale": age_s > 60,
                "capabilities": json.loads(r[4]) if r[4] else [],
                "subscription_pools": json.loads(r[6]) if len(r) > 6 and r[6] else [],
                # static specs (from registration)
                "cpu_model": specs.get("cpu_model"),
                "cpu_threads": specs.get("cpu_threads") or specs.get("cpu_count"),
                "ram_gb": specs.get("ram_gb"),
                "os": specs.get("os"),
                "kernel": specs.get("kernel"),
                "distro": specs.get("distro"),
                "arch": specs.get("arch"),
                "gpus": specs.get("gpus", []),
                "has_docker": specs.get("has_docker"),
                "has_podman": specs.get("has_podman"),
                "has_npu": specs.get("has_npu", False),
                # dynamic load (updated each heartbeat)
                "load_1min": load.get("load_1min"),
                "load_5min": load.get("load_5min"),
                "ram_used_pct": load.get("ram_used_pct"),
                "srv_free_gb": load.get("srv_free_gb"),
                "uptime_sec": load.get("uptime_sec"),
                # Multi-volume + cpu utilization (added 2026-05-26)
                "volumes": load.get("volumes") or [],
                "cpu_used_pct": load.get("cpu_used_pct"),
                "gpus_runtime": load.get("gpus_runtime") or [],
            }
            if plugins:
                seen_hosts[h]["metadata"] = {"plugins": plugins}
                if plugins.get("storage", {}).get("ok") is True and "storage" not in seen_hosts[h]["capabilities"]:
                    seen_hosts[h]["capabilities"].append("storage")
    hosts = sorted(seen_hosts.values(), key=lambda x: x["host"])
    body: dict = {"count": len(hosts), "generated_at": time.time(), "hosts": hosts}
    body["hide_offline_after_s"] = dashboard_offline_window()
    if include_stale:
        async with hive_repo().connection() as tx:
            roster = await hive_repo().list_agents(tx, include_offline=True)
        # Only identity and age are needed to reveal offline agents. No arbitrary
        # agent metadata (argv, environment, etc.) is copied into this feed.
        body["offline_agents"] = [
            {k: a.get(k) for k in ("urn", "host", "kind", "model", "status", "last_heartbeat")}
            for a in roster if a.get("status") in {"offline", "stale"}
        ]
    if host_pools_enabled():
        # DSH-11: the agent pools per host, so the dashboard needs no /v1/agents fetch of its own
        async with hive_repo().connection() as tx:
            online = await hive_repo().list_agents(tx, status="online")
        body.update(attach_pools(hosts, online))
    return body


#: worker instances listed per pool (the dashboard matches them against running claims)
POOL_INSTANCES_MAX = 64


def host_pools_enabled() -> bool:
    """``HIVE_HOSTS_POOLS=0`` leaves the agent pools out of ``GET /v1/hosts``."""
    return (os.environ.get("HIVE_HOSTS_POOLS") or "1").strip().lower() not in {"0", "false", "off", "no"}


def _agent_host(agent: dict) -> str:
    """The host an agent runs on: the urn's host part (``urn:agent:<kind>:<host>:...``), else its ``host``."""
    parts = str(agent.get("urn") or "").split(":")
    return (parts[3] if len(parts) > 3 else "") or str(agent.get("host") or "")


def attach_pools(hosts: list[dict], agents: list[dict]) -> dict:
    """Group the online non-system agents into pools per host (kind, model, cost tier) and attach them.

    Each watcher host gets ``pools`` (``[]`` when none); a pool on a host with
    no system watcher goes to the top-level ``agent_pools`` (with its
    ``host``). A pool is ``{"kind", "model", "tier", "count", "instances"}``;
    ``instances`` lists the worker (``zeroclaw``) urns with their
    ``build_busy`` / ``disk_full`` gates, at most ``POOL_INSTANCES_MAX``.
    """
    by_key = {str(h.get("host") or "").strip().lower(): h for h in hosts}
    for h in hosts:
        h["pools"] = []
    other: list[dict] = []
    index: dict[tuple[str, str, str, str], dict] = {}
    online = 0
    for agent in agents or []:
        if not isinstance(agent, dict) or agent.get("kind") == "system":
            continue
        online += 1
        host = _agent_host(agent)
        hkey = host.strip().lower() or "?"
        kind, model, tier = (
            str(agent.get("kind") or "?"),
            str(agent.get("model") or ""),
            str(agent.get("cost_tier") or ""),
        )
        key = (hkey, kind, model, tier)
        pool = index.get(key)
        if pool is None:
            pool = index[key] = {"kind": kind, "model": model, "tier": tier, "count": 0, "instances": []}
            if hkey in by_key:
                by_key[hkey]["pools"].append(pool)
            else:
                other.append({"host": host or "?", **pool})
                index[key] = pool = other[-1]
        pool["count"] += 1
        if kind == "zeroclaw" and len(pool["instances"]) < POOL_INSTANCES_MAX:
            meta = agent.get("metadata") if isinstance(agent.get("metadata"), dict) else {}
            pool["instances"].append(
                {
                    "urn": agent.get("urn"),
                    "build_busy": meta.get("build_busy") if isinstance(meta.get("build_busy"), str) else "",
                    "disk_full": meta.get("disk_full") if isinstance(meta.get("disk_full"), str) else "",
                }
            )
    return {"agents_online": online, "agent_pools": other}


@router.get("/v1/agents/{urn_path:path}/throttle")
async def agent_throttle(urn_path: str):
    """Inspect an agent's plan-cap throttle state."""
    async with (
        connect_db() as db,
        db.execute(
            "SELECT urn, kind, runtime, auth_method, plan_cap_usd, plan_period_used_usd FROM agents WHERE urn=?",
            (urn_path,),
        ) as cur,
    ):
        row = await cur.fetchone()
    if not row:
        raise HTTPException(404, f"agent not found: {urn_path}")
    used = row[5] or 0
    cap = row[4] or 0
    pct = (100 * used / cap) if cap else 0
    return {
        "urn": row[0],
        "kind": row[1],
        "runtime": row[2],
        "auth_method": row[3],
        "plan_cap_usd": cap,
        "plan_period_used_usd": round(used, 4),
        "plan_period_pct": round(pct, 1),
        "throttled": row[3] == "subscription" and pct >= 85.0,
        "headroom_pct": THROTTLE_HEADROOM * 100,
    }


@router.post("/v1/agents/{urn_path:path}/plan-reset")
async def reset_plan_period(
    urn_path: str,
    actor: str = Depends(require_orchestrator_actor),
    authorization: str | None = Header(default=None),
):
    """Operator zeros the MTD usage — call monthly on billing rollover.

    Orchestrator actor plus the admin tier: until 2026-11-11 (audit M14) anyone
    who could reach the bus could zero any agent's spend meter."""
    if not is_admin_tier(authorization):
        raise HTTPException(403, "plan-reset needs the admin tier")
    async with connect_db() as db:
        cur = await db.execute("UPDATE agents SET plan_period_used_usd = 0 WHERE urn=?", (urn_path,))
        await db.commit()
    if cur.rowcount == 0:
        raise HTTPException(404, f"agent not found: {urn_path}")
    return {"ok": True, "urn": urn_path, "reset_at": time.time()}


@router.get("/v1/agents/whoami")
async def whoami(host: str, pid: int):
    """Help a session find ITS OWN urn by (host, pid) — most recent online registration wins.
    Useful when a session forgets its urn after restart and needs to re-discover its identity."""
    async with connect_db() as db:
        async with db.execute(
            "SELECT urn, kind, runtime, model, provider, cost_tier, autonomy_level, started_at "
            "FROM agents WHERE host=? AND pid=? AND status='online' "
            "ORDER BY started_at DESC LIMIT 1",
            (host, pid),
        ) as cur:
            r = await cur.fetchone()
    if not r:
        raise HTTPException(404, f"no online agent matches host={host} pid={pid}")
    return {
        "urn": r[0],
        "kind": r[1],
        "runtime": r[2],
        "model": r[3],
        "provider": r[4],
        "cost_tier": r[5],
        "autonomy_level": r[6],
        "started_at": r[7],
    }
