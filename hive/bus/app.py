"""
GRAEAE Hive Mind — fleet-wide MCP-compatible agent coordination + triage queue.

Brand: GRAEAE Hive Mind (extension of GRAEAE consensus engine — sister to mnemos memory)
Identity: urn:agent:<kind>:<host>:<session_uuid>   (kinds: claude, opencode, codex, zeroclaw, openclaw, hermes, human, ic-engine, mnemos, ...)
Backend: SQLite WAL (Phase 1) — PG migration documented for Phase 2 when >50 agents OR LISTEN/NOTIFY needed
Pub/sub: SSE (Phase 1) — NATS migration Phase 2 when >20 concurrent OR >100 msg/s
Triage queue: /v1/jobs/next dequeues highest-priority eligible work; no central scheduler — agents self-claim.
"""

from __future__ import annotations

# Install the process-wide JSON decoder before importing the bus modules that consume it.
# ruff: noqa: E402
import hive
from hive import _fastjson as _fastjson

_fastjson.install()  # orjson-first json.loads (HIVE_FASTJSON=0 disables)

import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager, suppress
from typing import Any

from fastapi import FastAPI

from hive.bus.deps import (
    DEP_PURGED_STATUS,
    HEARTBEAT_STALE_AFTER,
    _cascade_delete_jobs,
    connect_db,
    emit_event,
    hive_repo,
    job_statuses,
    release_dependencies,
    verify_purged_jobs,
)
from hive.bus.event_relay import relay_task  # noqa: E402
from hive.bus.multiproc import is_multiprocess, runs_reaper  # noqa: E402


async def _cancel_stale_jobs(db, repo, *, cutoff: float, now: float) -> int:
    """Cancel observed stale queued jobs and release their dependencies atomically."""
    candidates = await repo.stale_cancel_candidates(db, cutoff=cutoff)
    cancelled = 0
    for candidate in candidates:
        if await repo.cancel_stale_candidate(db, candidate, ended_at=now):
            job_id = candidate[0]
            await release_dependencies(db, job_id, "cancelled", emit_event=emit_event)
            await emit_event(db, "job.cancelled", {"id": job_id, "reason": "stale_>7d"}, commit=False)
            cancelled += 1
    if candidates:
        await db.commit()
    return cancelled


# Capacity ledger (Phase 5) moved to hive.bus.domain.capacity_ledger (Phase 1c).
from hive.bus.domain.capacity_ledger import flush_capacity_ledger, load_capacity_ledger
from hive.bus.domain.reaper import select_orphan_claims, watchdog_decision
from hive.bus.routers import events, events_v2, operations
from hive.bus.routers.admin import (
    BLOCK_REASON_HEADER,  # noqa: E402
    admin_requeue_jobs,  # noqa: F401 (re-export for tests)
)
from hive.bus.routers.admin import router as _admin_router

# Compat re-exports — symbols moved into routers during Phase 1c, kept on the
# agent_bus facade for tests + external callers that still import from here.
from hive.bus.routers.agents import heartbeat, list_agents, register  # noqa: F401 (re-export)
from hive.bus.routers.agents import router as _agents_router
from hive.bus.routers.api_usage import router as _api_usage_router
from hive.bus.routers.cp_approve import router as _cp_approve_router
from hive.bus.routers.cp_capacity import router as _cp_capacity_router
from hive.bus.routers.cp_console import router as _cp_console_router  # noqa: E402
from hive.bus.routers.cp_decisions import router as _cp_decisions_router  # noqa: E402
from hive.bus.routers.cp_fabric import router as _cp_fabric_router  # noqa: E402
from hive.bus.routers.cp_hosts import router as _cp_hosts_router  # noqa: E402
from hive.bus.routers.cp_lifecycle import router as _cp_lifecycle_router  # noqa: E402
from hive.bus.routers.cp_overview import router as _cp_overview_router  # noqa: E402
from hive.bus.routers.cp_replay import router as _cp_replay_router
from hive.bus.routers.cp_routes import router as _cp_routes_router
from hive.bus.routers.jobs import (  # noqa: F401 (re-export)
    auto_retry_job,
    claim_job,
    create_job,
    get_job,
    list_jobs,
    update_job,  # noqa: F401 (re-export)
    zcgate_release,
)
from hive.bus.routers.jobs import router as _jobs_router
from hive.bus.routers.live_status import router as _live_status_router
from hive.bus.routers.loops import router as _loops_router
from hive.bus.routers.mcp import mcp_rpc  # noqa: F401 (re-export)
from hive.bus.routers.mcp import router as _mcp_router
from hive.bus.routers.messages import list_messages, publish_message  # noqa: F401 (re-export)
from hive.bus.routers.messages import router as _messages_router
from hive.bus.routers.mnemos_servers import router as _mnemos_servers_router  # noqa: E402
from hive.bus.routers.providers import router as _providers_router
from hive.bus.routers.repos import router as _repos_router
from hive.bus.routers.route_manifest import refresh_publication as _refresh_route_manifest  # noqa: E402
from hive.bus.routers.route_manifest import router as _route_manifest_router
from hive.bus.routers.schedules import router as _schedules_router
from hive.bus.routers.slots import router as _slots_router
from hive.bus.routers.spend import router as _spend_router
from hive.bus.routers.stats import router as _stats_router
from hive.bus.routers.system import dashboard, health  # noqa: F401 (re-export)
from hive.bus.routers.system import router as _system_router
from hive.bus.routers.upstream import router as _upstream_router  # noqa: E402
from hive.bus.routers.work_items import router as _work_items_router  # noqa: E402
from hive.bus.schemas import (
    ApproveRequest,  # noqa: F401 (re-export for tests)
    JobCreate,
    JobPurgeRequest,  # noqa: F401 (re-export for tests)
    OfferRequest,  # noqa: F401 (re-export for tests)
    PurgeRequest,  # noqa: F401 (re-export for tests)
    ReclassifyRequest,  # noqa: F401 (re-export for tests)
    RequeueRequest,  # noqa: F401 (re-export for tests)
    ReviewRequest,  # noqa: F401 (re-export for tests)
    UpstreamRequest,  # noqa: F401 (re-export for tests)
)

# Re-exported for back-compat: mcp_bridge consumers + tests read these off agent_bus.
from hive.core.config import DEFAULT_RETAIN_DONE_JOBS_DAYS, DEFAULT_RETAIN_TEST_JOBS_DAYS
from hive.core.job_bounds import wall_limits
from hive.core.roles import ORCHESTRATOR_RUNTIMES, WORKER_ONLY_RUNTIMES  # noqa: F401
from hive.persistence.sqlite import DDL as SCHEMA  # noqa: F401 (re-export: sqlite DDL lives in the backend)

log = logging.getLogger("hive.bus.app")

HIVE_BACKEND = os.environ.get("HIVE_BACKEND", "sqlite").lower()
HEARTBEAT_REAP_INTERVAL = 30.0
#: A reaper older than this multiple of the pass interval without completing
#: a pass counts as stalled on /health (NG2-HV-005). Env-tunable.
REAPER_STALL_MULTIPLE = 5.0
#: Consecutive step failures after which /health reports the reaper stalled
#: (NG2-HV-005). Env-tunable via HIVE_REAPER_MAX_CONSECUTIVE_FAILURES.
HEARTBEAT_OFFLINE_AFTER = 300.0
# Hard-delete agents that have been offline this long. Every worker restart
# registers a NEW session URN, so without this the agents table grows without
# bound (10,930 rows / 10,882 offline observed 2026-06-08) and poisons the
# dashboard worker panel + per-worker stats. 6h keeps a generous recent-history
# window while reaping long-dead session rows.
AGENT_PURGE_AFTER = float(os.environ.get("HIVE_AGENT_PURGE_AFTER", "21600"))
EVENTS_RETAIN_HOURS = 168  # 7 days
# Bus messages are retained on the same 7-day window as events unless
# HIVE_MESSAGES_RETAIN_HOURS says otherwise.
MESSAGES_RETAIN_HOURS = float(os.environ.get("HIVE_MESSAGES_RETAIN_HOURS", "168"))
# hive_cache rows older than this are never served again (the cache lookup
# passes cutoff=now-CACHE_TTL_SECONDS), so the reaper deletes them. Env
# overrideable via HIVE_CACHE_RETAIN_SECONDS; defaults to the 24h serve TTL.
CACHE_RETAIN_SECONDS = float(os.environ.get("HIVE_CACHE_RETAIN_SECONDS", str(24 * 3600)))
# Job retention sweep (housekeeping — the dashboard fills with test/duplicate
# jobs fast). Conservative defaults; both windows env-overridable.
#  - Terminal jobs (done/failed/failed_completion/cancelled/dead-letter) older
#    than RETAIN_DONE_JOBS_DAYS are auto-deleted.
#  - Obvious test/e2e jobs (description matches TEST_JOB_DESC_PATTERNS) terminal
#    AND older than RETAIN_TEST_JOBS_DAYS are deleted sooner.
# Active jobs (queued/offered/claimed/running/needs-review) are NEVER swept.
RETAIN_DONE_JOBS_DAYS = float(os.environ.get("RETAIN_DONE_JOBS_DAYS", str(DEFAULT_RETAIN_DONE_JOBS_DAYS)))
RETAIN_TEST_JOBS_DAYS = float(os.environ.get("RETAIN_TEST_JOBS_DAYS", str(DEFAULT_RETAIN_TEST_JOBS_DAYS)))
# Statuses considered terminal & sweepable. needs-review is intentionally
# EXCLUDED (it is a human-attention queue, not finished work).
SWEEPABLE_STATUSES = ("done", "failed", "failed_completion", "cancelled", "dead-letter")
# Active/in-flight statuses that delete endpoints + the sweep refuse to touch
# (without explicit force/include_active) so an in-flight worker is never orphaned.
# ACTIVE_JOB_STATUSES moved to hive.bus.deps (imported above).
# Substrings (case-insensitive) that mark a job description as obvious test junk.
TEST_JOB_DESC_PATTERNS = (
    "e2e",
    "testdispatch",
    "append a one-line",
    "dated comment",
    "xfam",
    "validate native",
    "hive functional",
    "hive deploy e2e",
)
SSE_PING_INTERVAL = 15.0
# EVENT_QUEUE now lives in hive.bus.deps (imported above).
MAX_EVENT_SUBSCRIBERS = int(os.environ.get("AGENT_BUS_MAX_EVENT_SUBSCRIBERS", "100"))


# Legacy raw-SQL→Oracle translation shim (BackendCursor / OracleConnection /
# _translate_sql / _rewrite_* / _TABLE_MAP / _parse_oracle_url) REMOVED
# (Phase 1d): superseded by the HiveMindRepository ABC + the persistence
# factory. All storage ops go through repo methods on the resolved backend.

# ---------- schema ----------


# ---------- models ----------

# Runtime → eligible kinds map (Kimi-K2.6 advisory 2026-05-23).
# AUTONOMY_LEVELS / AUTH_METHODS / DEFAULT_PLAN_CAPS / VALID_AGENT_STATUSES
# moved to hive.bus.deps (imported above).
# ACTIVE_AGENT_STATUSES moved to hive.bus.deps (imported above).

# ROLE SPLIT (user directive 2026-05-23): opencode + codex + hermes +
# claw-family + ic-engine + unknown = WORKERS (claim-only). Cannot submit jobs.
# Orchestrators include a distinct Codex role. Ordinary Codex workers stay claim-only.
# WORKER_ONLY_RUNTIMES / ORCHESTRATOR_RUNTIMES now live in hive.core.roles
# (single source of truth, shared with mcp_bridge.py). Imported above.


# (Removed 2026-10-15): the bus-side host-quarantine constant/probe. The only
# host it ever guarded was the NVIDIA-LAN Spark (spark-0c53, out-claiming
# zeroclaw jobs); Spark is unsupported going forward — the fleet is local-LAN
# only. Live host exclusion is the systemd `HIVE_HOST_DENYLIST` env, not this.


# 2026-10-02 (operator): hold sentinels are DEPRECATED. They existed to park jobs
# behind the zeroclaw pre-submission gate, which is no longer enforced. Treat
# these as unrestricted so their jobs are schedulable by capable workers.
# ``rescue-superseded-hold`` is deliberately NOT in this set: those jobs are
# superseded and must be cancelled rather than run.

# WORKSPACE AFFINITY — automatic required_capabilities injection + claim guard.
# Workspace-scoped jobs must only be offered to workers that explicitly
# advertise the matching workspace capability. This protects both newly
# submitted jobs and older queued rows that were created before the mapping.


# COST-TIER MAP (per ~/.claude/rules/llm-usage-policy-2026-05-22.md):
#   A = FREE   — local + NGC NIM (try first, token-miser)
#   B = CHEAP  — Groq Dev tier, xAI, DeepSeek direct, Together cheap, Gemini-Flash, OpenAI-mini
#   C = RESERVE — Anthropic Opus/Sonnet, OpenAI GPT-5.5/Pro, Gemini Pro, Together DeepSeek-Pro
#                 (Together DeepSeek-V4-Pro = anti-pattern — use DeepSeek direct instead)
# PROVIDER_COST_TIER / COST_TIERS now live in hive.core.models (imported above).
# VALID_JOB_STATUSES / TERMINAL_JOB_STATUSES moved to hive.bus.deps (imported above).
# `released` was terminal here but is NOT in the jobs.status CHECK constraint and
# is produced by no transition, so PATCH status=released passed validation then
# died in the DB as a raw IntegrityError (500, not 4xx). An unreachable
# terminal state is worse than no such state.
# Skip releases (host_declines_kind/released_by_host/no_workspace_for_kind) are
# legitimate "not me" routing signals. They must not burn the decline dead-letter
# threshold; real execution failures use the failed/retry path.
# job consts (MAX_DECLINE_REQUEUES/DECLINE_REASON_PREFIXES/STATUS_TRANSITIONS/CLAIM_LEASE_SECONDS) moved to hive.bus.domain.jobs (imported above).


#: Eligibility is evaluated in Python (job_agent_eligible), so the candidate
#: query cannot know which rows THIS agent can take. A single fixed window
#: therefore starves any agent whose work sits behind rows it is ineligible
#: for: it gets 204 forever while claimable work sits queued. Scan deeper,
#: bounded on both sides so a huge queue cannot turn a claim into a scan.
# CLAIM_SCAN_WINDOW moved to hive.bus.deps (imported above).
# Hosts the bus refuses to offer jobs to — typically because their workers
# have a broken config (e.g. enc2 secret-key mismatch) and would fail any
# claim immediately. User directive 2026-05-26: pegasus (.79) is flooding
# the failed queue with 241/243 recent fails — denylist it until config-fix.
# Format: lowercase short hostname. Updated via env or admin endpoint.
# HOST_DENYLIST moved to hive.bus.deps (imported above).

# Phase 2 provider-as-capability gate. When ON, an executor job (build / agent
# coding kind) can only be claimed by a host advertising >=1 live llm-* cap, so a
# host whose only LLM provider is dead self-excludes (no host denylist needed).
# Default OFF until workers advertise llm-* fleet-wide (flip after Phase 4).


# cost_tier_for moved to hive.core.models (imported above).


# json_list moved to hive.bus.domain.jobs (imported above).


# field_was_set moved to hive.bus.domain.jobs (imported above).


# valid_completion_proof moved to hive.bus.domain.jobs (imported above).


# job result helpers + result-cache moved to hive.bus.domain.jobs (Phase 1c).


# ---------- lifecycle ----------

CLAIM_STALE_AFTER = 1800.0  # claim → still 'claimed'/'running' without update >30min ⇒ orphan
# REVIEW #2 fix: kind-specific overrides. Orchestration jobs that fan out
# + collect can legitimately run 60+ minutes without a PATCH while
# sub-jobs execute. Reaper also measures against last_update_at (any PATCH
# touches it) instead of just claimed_at — so a steady stream of progress
# patches keeps the orphan reaper at bay.
CLAIM_STALE_AFTER_BY_KIND = {
    "orchestration": 3600.0,
    "investigation": 3600.0,
    "benchmark": 3600.0,
    "migration": 7200.0,  # multi-host db / fleet migrations need wide window
}

# Absolute, UN-REFRESHABLE claim ceiling (operator 2026-06-20). The lease +
# last_update_at staleness checks are BOTH refreshed by any PATCH, so a worker
# stuck re-attempting+failing the SAME job kept them fresh and a 51h 'running'
# job never reaped (019ed7a4-7e33). This cap measures wall-clock since the FIRST
# claim (claimed_at — never touched by PATCH), so a genuinely-stuck claim is
# reaped no matter how often its claimant pokes it.
CLAIM_HARD_MAX_AGE = float(os.environ.get("HIVE_CLAIM_HARD_MAX_AGE", "14400"))  # 4h
CLAIM_HARD_MAX_AGE_BY_KIND = {
    "migration": 21600.0,  # 6h — multi-host fleet migrations may legitimately run long
}


def agent_offline_after() -> float:
    """Seconds without a heartbeat after which the reaper marks an agent offline.

    ``HEARTBEAT_OFFLINE_AFTER`` (300s) unless ``HIVE_AGENT_STALE_SECONDS`` names
    a SHORTER window. Unset, blank, non-numeric or non-positive values leave the
    behaviour exactly as before; a value above 300 cannot relax the existing
    rule. Read at call time so a restart is not needed to see the setting."""
    raw = (os.environ.get("HIVE_AGENT_STALE_SECONDS") or "").strip()
    if not raw:
        return HEARTBEAT_OFFLINE_AFTER
    try:
        seconds = float(raw)
    except ValueError:
        print(f"HIVE_AGENT_STALE_SECONDS={raw!r} is not a number; ignored", flush=True)
        return HEARTBEAT_OFFLINE_AFTER
    if not seconds > 0:
        print(f"HIVE_AGENT_STALE_SECONDS={raw!r} must be positive; ignored", flush=True)
        return HEARTBEAT_OFFLINE_AFTER
    return min(seconds, HEARTBEAT_OFFLINE_AFTER)


#: Server-clock live window (2026-11-09 phantom-agent order): a heartbeat older
#: than 10 minutes is stale "regardless of value", and one ahead of the server
#: clock beyond this tolerance is absurd (a fixed test-fixture NOW) and is stale
#: the moment it lands -- it never ages into the ordinary cutoffs below.
HEARTBEAT_LIVE_WINDOW_SEC = 600.0
HEARTBEAT_FUTURE_TOLERANCE_SEC = 300.0


async def reap_agent_heartbeats(db, now_ts: float) -> None:
    # 1. Heartbeat reaper: online/idle -> stale after 90s, offline after 5m
    # (sooner when HIVE_AGENT_STALE_SECONDS is set; see agent_offline_after).
    stale_cutoff = now_ts - HEARTBEAT_STALE_AFTER
    offline_cutoff = now_ts - agent_offline_after()
    repo = hive_repo()
    stale = await repo.select_stale_agent_urns(db, stale_cutoff=stale_cutoff, offline_cutoff=offline_cutoff)
    if stale:
        await repo.mark_agents_stale(db, stale)
        await db.commit()
        for urn in stale:
            await emit_event(db, "agent.stale", {"urn": urn, "reason": "heartbeat_stale"})

    # 1a. STALE BY SERVER CLOCK (2026-11-09 phantom-agent order): any agent whose
    # heartbeat age exceeds the 10-minute live window is stale regardless of the
    # stamp's value, and a stamp in the future (outside the tolerance) is stale
    # immediately -- the 2027 test-fixture clock of the urn:agent:zeroclaw:
    # contract:* phantoms counted as live zeroclaw slots for days because every
    # cutoff comparison above is "< cutoff" and a future value never ages.
    skewed = await repo.select_clock_skew_agent_urns(
        db,
        live_after=now_ts - HEARTBEAT_LIVE_WINDOW_SEC,
        future_after=now_ts + HEARTBEAT_FUTURE_TOLERANCE_SEC,
    )
    if skewed:
        await repo.mark_agents_stale(db, skewed)
        await db.commit()
        for urn in skewed:
            await emit_event(db, "agent.stale", {"urn": urn, "reason": "server_clock_window"})

    dead = await repo.select_dead_agent_urns(db, offline_cutoff=offline_cutoff)
    if dead:
        for urn in dead:
            # A MISSED HEARTBEAT IS NOT PROOF OF AN ABANDONED JOB.
            # release_unstarted_jobs_for_agent releases only work that
            # has not STARTED (offered/claimed) — no result can be lost.
            # In-flight reclaim is step 2's job (staleness measured
            # against COALESCE(last_update_at, claimed_at)).
            assigned_jobs = await repo.release_unstarted_jobs_for_agent(db, urn)
            await repo.mark_agent_offline(db, urn)
            for job_id in assigned_jobs:
                await emit_event(
                    db,
                    "job.unclaimed",
                    {
                        "id": job_id,
                        "prior_claimer": urn,
                        "reason": "agent_offline_heartbeat_timeout",
                    },
                )
        await db.commit()
        for urn in dead:
            await emit_event(
                db,
                "agent.offline",
                {"urn": urn, "reason": "heartbeat_timeout"},
            )


#: Consecutive ``create_job`` failures after which a schedule is disabled
#: instead of failing on every pass (audit 2026-11-11, M1).
SCHEDULE_DISABLE_AFTER = int(os.environ.get("HIVE_SCHEDULE_DISABLE_AFTER", "3") or 3)
#: Per-process count of consecutive failures per schedule id (reset by a success).
_schedule_failures: dict[str, int] = {}


def reaper_stall_after_s() -> float:
    """Seconds without a completed pass after which the reaper is stalled."""
    try:
        raw = float(os.environ.get("HIVE_REAPER_STALL_AFTER_S") or REAPER_STALL_MULTIPLE * HEARTBEAT_REAP_INTERVAL)
    except (TypeError, ValueError):
        raw = REAPER_STALL_MULTIPLE * HEARTBEAT_REAP_INTERVAL
    return raw if raw > 0 else REAPER_STALL_MULTIPLE * HEARTBEAT_REAP_INTERVAL


def reaper_max_consecutive_failures() -> int:
    """Failing passes of one step after which the reaper is stalled."""
    try:
        raw = int(os.environ.get("HIVE_REAPER_MAX_CONSECUTIVE_FAILURES") or 5)
    except (TypeError, ValueError):
        raw = 5
    return raw if raw > 0 else 5


def init_reaper_status() -> dict[str, Any]:
    """Blank per-step reaper outcome record (NG2-HV-005).

    ``last_pass_ts`` marks the last COMPLETED pass; each step records its
    last success timestamp, last error text and consecutive-failure streak.
    Lives on ``app.state.reaper_status``; /health reads it.

    Seeded with the boot time so a primary that has not finished its first
    pass yet is not reported stalled: the stall check measures the age of the
    last completed pass, and a fresh boot is younger than any stall window."""
    now = time.time()
    return {
        "last_pass_ts": now,
        "steps": {
            name: {"last_ok_ts": None, "last_error": None, "consecutive_failures": 0} for name, _ in REAPER_STEPS
        },
    }


def record_reaper_outcome(status: dict[str, Any] | None, outcome: dict[str, bool], errors: dict[str, str]) -> None:
    """Fold one completed pass into ``status`` in place (NG2-HV-005)."""
    if status is None:
        return
    now = time.time()
    status["last_pass_ts"] = now
    steps = status.setdefault("steps", {})
    for name, ok in outcome.items():
        entry = steps.setdefault(name, {"last_ok_ts": None, "last_error": None, "consecutive_failures": 0})
        if ok:
            entry["last_ok_ts"] = now
            entry["last_error"] = None
            entry["consecutive_failures"] = 0
        else:
            entry["last_error"] = errors.get(name)
            entry["consecutive_failures"] = int(entry.get("consecutive_failures") or 0) + 1


async def _reaper_step(db, name: str, fn, *args, errors: dict[str, str] | None = None, **kwargs) -> bool:
    """Run one reaper step on its own: a raising step is logged, its uncommitted
    writes rolled back, and the pass goes on to the next step (audit
    2026-11-11, M2: one try/except around the whole pass skipped orphan
    recovery, schedules, the stale cancel and retention after any failure).

    The error text is recorded into the pass-local ``errors`` mapping when
    given (NG2-HV-005); the module-global mirror exists only for backwards
    compatibility with direct ``_reaper_step`` callers in tests."""
    try:
        await fn(db, *args, **kwargs)
        return True
    except Exception as e:  # noqa: BLE001 - every step is isolated by design
        log.exception("reaper step %s failed", name)
        text = f"{type(e).__name__}: {e}"[:300]
        if errors is not None:
            errors[name] = text
        _LAST_STEP_ERRORS[name] = text
        with suppress(Exception):
            await db.rollback()
        return False


#: Error text of the current pass, keyed by step. Populated by
#: :func:`_reaper_step`, consumed by :func:`reaper_pass` into the
#: ``app.state.reaper_status`` record (NG2-HV-005).
_LAST_STEP_ERRORS: dict[str, str] = {}


async def _step_agents(db, repo) -> None:
    now_ts = time.time()
    await reap_agent_heartbeats(db, now_ts)
    # AGENT PURGE: hard-delete agents offline beyond AGENT_PURGE_AFTER.
    # Each worker restart registers a fresh session URN; without this the
    # agents table grows unbounded (10,930 rows / 10,882 offline observed
    # 2026-06-08) and poisons the dashboard worker panel. Done as a single
    # SET-BASED delete that re-checks every safety condition AT DELETE TIME
    # (status, heartbeat age, no in-flight claim) so an agent that heartbeats
    # or claims work between a select and a delete cannot be removed — there
    # is no select/delete window. Claim recovery (the next step) runs after, so
    # the NOT EXISTS guard is the authoritative protection for actively-claimed
    # URNs, not ordering.
    purged = await repo.purge_offline_agents(db, cutoff=now_ts - AGENT_PURGE_AFTER)
    if purged:
        await db.commit()
        log.info("agent purge: removed %d agents offline > %.0fs", purged, AGENT_PURGE_AFTER)


async def _step_orphans(db, repo) -> None:
    # ORPHAN CLAIM RECOVERY — jobs claimed by dead/stale workers go back to queue.
    # REVIEW #2 fix: measure staleness against COALESCE(last_update_at, claimed_at)
    # so steady PATCH progress keeps reaper at bay. Kind-specific cutoffs let
    # orchestration / investigation / migration jobs run longer than default 30min.
    now_ts = time.time()
    candidates = await repo.select_orphan_claim_candidates(
        db, now=now_ts, hard_cutoff=now_ts - CLAIM_HARD_MAX_AGE, default_cutoff=now_ts - CLAIM_STALE_AFTER
    )
    # Apply kind-specific override: keep job if its kind has a longer TTL
    # AND its latest progress timestamp is within that window.
    orphans = select_orphan_claims(
        [candidate[:6] for candidate in candidates],
        now=now_ts,
        stale_after=CLAIM_STALE_AFTER,
        hard_max_age=CLAIM_HARD_MAX_AGE,
        stale_by_kind=CLAIM_STALE_AFTER_BY_KIND,
        hard_by_kind=CLAIM_HARD_MAX_AGE_BY_KIND,
    )
    orphan_ids = {job_id for job_id, _ in orphans}
    limits = wall_limits()
    released = False
    for candidate in candidates:
        job_id, _, claimer = candidate[:3]
        reason, progressing = watchdog_decision(candidate, now=now_ts, limits=limits)
        if reason is None and (progressing or job_id not in orphan_ids):
            continue
        snapshot = (*candidate, reason) if reason else candidate
        if not await repo.requeue_orphan_job(db, snapshot):
            continue
        released = True
        await emit_event(
            db,
            "job.unclaimed",
            {"id": job_id, "prior_claimer": claimer, "reason": reason or "worker_offline_or_stale_claim"},
            commit=False,
        )
    if released:
        await db.commit()


async def _fire_schedule(db, repo, row, *, now_ts: float) -> bool:
    """Fire one due schedule. The clock is advanced and COMMITTED before the job
    is created, so a ``create_job`` that raises cannot re-fire on every pass
    (audit 2026-11-11, M1); ``SCHEDULE_DISABLE_AFTER`` consecutive failures
    disable the schedule and emit ``schedule.disabled``."""
    sched_id, sname, sub_urn, interval, tpl_json, fcount = row
    next_at = now_ts + float(interval)
    await repo.mark_schedule_fired(db, sched_id=sched_id, now=now_ts, next_at=next_at)
    await db.commit()
    try:
        tpl = json.loads(tpl_json)
        tpl["submitter_urn"] = sub_urn
        # synth a JobCreate + go through the cache+role machinery
        await create_job(JobCreate(**tpl))  # type: ignore
    except Exception as se:  # noqa: BLE001 - the schedule's failure is recorded, never the pass's
        failures = _schedule_failures.get(sched_id, 0) + 1
        _schedule_failures[sched_id] = failures
        log.exception("schedule %s (%s) failed to create its job (%d consecutive)", sched_id, sname, failures)
        payload = {"schedule_id": sched_id, "name": sname, "failures": failures, "error": str(se)[:300]}
        if failures >= SCHEDULE_DISABLE_AFTER:
            await repo.set_schedule_enabled(db, sched_id=sched_id, enabled=False)
            _schedule_failures.pop(sched_id, None)
            await emit_event(db, "schedule.disabled", payload, commit=False)
        else:
            await emit_event(db, "schedule.failed", payload, commit=False)
        await db.commit()
        return False
    _schedule_failures.pop(sched_id, None)
    await emit_event(
        db,
        "schedule.fired",
        {"schedule_id": sched_id, "name": sname, "fire_count": fcount + 1, "next_at": next_at},
    )
    return True


async def _step_schedules(db, repo) -> None:
    now_ts = time.time()
    for row in await repo.select_due_schedules(db, now=now_ts):
        await _fire_schedule(db, repo, row, now_ts=now_ts)


async def _step_stale_cancel(db, repo) -> None:
    # Auto-cancel stale jobs (queued > 7 days untouched)
    await _cancel_stale_jobs(db, repo, cutoff=time.time() - 7 * 24 * 3600, now=time.time())


async def _step_events(db, repo) -> None:
    from hive.bus.domain import event_publication

    cutoff = time.time() - EVENTS_RETAIN_HOURS * 3600
    await repo.purge_events_before(db, cutoff=cutoff)
    await db.commit()
    await event_publication.maintain_journal(db, repo, cutoff)


async def _step_messages(db, repo) -> None:
    removed = await repo.purge_messages_before(db, cutoff=time.time() - MESSAGES_RETAIN_HOURS * 3600)
    await db.commit()
    if removed:
        log.info("message retention: removed %d messages older than %.0fh", removed, MESSAGES_RETAIN_HOURS)


async def _step_cache(db, repo) -> None:
    removed = await repo.purge_expired_cache(db, cutoff=time.time() - CACHE_RETAIN_SECONDS)
    await db.commit()
    if removed:
        log.info("cache retention: removed %d hive_cache rows older than %.0fs", removed, CACHE_RETAIN_SECONDS)


async def _retention_candidates(db, repo, *, now: float) -> list[str]:
    test_ids = await repo.select_sweepable_test_job_ids(
        db,
        statuses=list(SWEEPABLE_STATUSES),
        patterns=TEST_JOB_DESC_PATTERNS,
        cutoff=now - RETAIN_TEST_JOBS_DAYS * 86400,
    )
    terminal_ids = await repo.select_sweepable_terminal_job_ids(
        db, statuses=list(SWEEPABLE_STATUSES), cutoff=now - RETAIN_DONE_JOBS_DAYS * 86400
    )
    return list(dict.fromkeys(test_ids + terminal_ids))


async def _step_retention(db, repo) -> None:
    now = time.time()
    sweep_ids = await _retention_candidates(db, repo, now=now)
    # allow_active defaults False: the cascade re-checks status at
    # delete time, so a job that somehow flipped back to active
    # between SELECT and DELETE is left alone (atomic guard).
    before = await job_statuses(db, sweep_ids)
    swept = await _cascade_delete_jobs(db, sweep_ids)
    # DEPENDENCY RELEASE (incident 2026-10-27): rows deleted by the retention
    # sweep are gone, so their queued/offered dependents would be blocked
    # forever. Released in the SAME transaction as the deletes.
    for jid in swept:
        await release_dependencies(db, jid, before.get(jid) or DEP_PURGED_STATUS, emit_event=emit_event)

    # Use the same cutoffs even if a job ages into the window during the sweep.
    remaining = await _retention_candidates(db, repo, now=now)
    if remaining:
        raise RuntimeError(f"job retention invariant: {len(remaining)} expired terminal jobs remain")
    await verify_purged_jobs(db, swept)
    await db.commit()
    if swept:
        log.info(
            "job retention sweep: removed %d terminal jobs (test<%sd / done<%sd)",
            len(swept), RETAIN_TEST_JOBS_DAYS, RETAIN_DONE_JOBS_DAYS,
        )
    else:
        log.debug("job retention sweep: removed 0 terminal jobs")


async def _step_ledger(db, repo) -> None:
    # Persist the capacity ledger (Phase 5) — idempotent keyed SET-upsert
    # so a restart/replay converges instead of double-counting.
    await flush_capacity_ledger(repo)


#: The reaper pass, in order. Each step runs under :func:`_reaper_step`.
REAPER_STEPS: tuple[tuple[str, Any], ...] = (
    ("agents", _step_agents),
    ("orphans", _step_orphans),
    ("schedules", _step_schedules),
    ("stale_cancel", _step_stale_cancel),
    ("events", _step_events),
    ("messages", _step_messages),
    ("cache", _step_cache),
    ("retention", _step_retention),
    ("ledger", _step_ledger),
)


async def reaper_pass(db, repo, status: dict[str, Any] | None = None) -> dict[str, bool]:
    """One pass over every reaper step; ``{step: ran_without_error}``.

    When ``status`` is given (the live ``app.state.reaper_status`` record),
    the pass outcome is folded into it: per-step ``last_ok_ts`` /
    ``last_error`` / ``consecutive_failures`` plus ``last_pass_ts``
    (NG2-HV-005). ``status=None`` (tests) keeps the old behaviour."""
    errors: dict[str, str] = {}
    outcome: dict[str, bool] = {}
    for name, fn in REAPER_STEPS:
        outcome[name] = await _reaper_step(db, name, fn, repo, errors=errors)
    record_reaper_outcome(status, outcome, errors)
    return outcome


async def reaper_task(app: FastAPI):
    while True:
        await asyncio.sleep(HEARTBEAT_REAP_INTERVAL)
        try:
            async with connect_db() as db:
                await reaper_pass(db, hive_repo(), status=getattr(app.state, "reaper_status", None))
        except Exception:  # noqa: BLE001 - the loop must survive a connection failure
            log.exception("reaper pass failed")
        try:
            await _refresh_route_manifest(hive_repo())
        except Exception:
            log.exception("route manifest publication refresh failed")


def warn_unknown_hive_env() -> None:
    """One startup warning naming ``HIVE_*`` variables the registry does not know.

    The bus reads many environment variables (see ``docs/ENVIRONMENT.md`` and
    ``hive/core/env_registry.py``). If an operator sets one the code never
    reads — usually a typo or a leftover from an old version — the registry
    does not contain it, and this logs a single line so it is noticed, not
    silently ignored. Never fatal: startup proceeds either way.
    """
    from hive.core import env_registry

    unknown = env_registry.unknown_hive_env()
    if unknown:
        log.warning("unknown HIVE_ env: %s (not in hive/core/env_registry.py)", ", ".join(unknown))


@asynccontextmanager
async def lifespan(app: FastAPI):
    warn_unknown_hive_env()
    repo = hive_repo()
    # Every backend owns its DDL/migration: sqlite converges via its SCHEMA +
    # additive migrations (SqliteHiveRepository.init); Oracle + Db2 converge via
    # their repository init(). No per-backend branching in the bus.
    await repo.init()
    if runs_reaper():
        await _refresh_route_manifest(repo)
    # Hydrate the per-service capacity ledger from persisted state (Phase 5).
    # Best-effort: never fatal (a repo without the capacity surface, or a fresh DB).
    try:
        loaded = await load_capacity_ledger(repo)
        if loaded:
            print(f"capacity ledger: hydrated {loaded} service(s)", flush=True)
    except Exception as ce:  # noqa: BLE001
        print(f"capacity ledger hydrate skipped: {ce}", flush=True)
    # A read worker must not run the reaper: N processes reaping would fire
    # every scheduled job N times and make N sweeps race the same rows (see
    # docs/MULTIPROCESS.md). Single process: runs_reaper() is always True, so
    # the deployed behaviour is unchanged.
    task = asyncio.create_task(reaper_task(app)) if runs_reaper() else None
    from hive.bus.domain import review_intent

    preflight = (
        asyncio.create_task(review_intent.probes(repo))
        if runs_reaper() and review_intent.enabled() and getattr(repo, "review_intents_supported", False)
        else None
    )
    app.state.reaper_task = task
    app.state.reaper_status = init_reaper_status() if runs_reaper() else None
    # Cross-process SSE fan-out. Inert (never started) unless HIVE_BUS_WORKERS>1:
    # hive.bus.event_relay tails the durable events table by id so an event
    # published by one process reaches subscribers on every process. The poll
    # interval is a quarter second and each pass is one indexed range read, so
    # the read side pays almost nothing for it.
    relay = None
    if is_multiprocess():
        relay = asyncio.create_task(relay_task())
    app.state.event_relay_task = relay
    try:
        yield
    finally:
        for pending in (task, relay, preflight):
            if pending is None:
                continue
            pending.cancel()
            with suppress(asyncio.CancelledError):
                await pending
        await repo.close()


app = FastAPI(title="GRAEAE Hive Mind", version=hive.__version__, lifespan=lifespan)
# Large JSON listings (triage ~2 MB, jobs ~4 MB) compress well; the dashboard reconnects fetch them whole.
from starlette.middleware.gzip import GZipMiddleware  # noqa: E402

app.add_middleware(GZipMiddleware, minimum_size=1024)

# A review refusal keeps its ``not_reviewable`` detail for every client; when the router named a
# block reason (X-Review-Block-Reason), copy it into a top-level ``reason`` body field so new
# clients can tell an unfixable base from a review that already exists (punchlist J1/J13). Every
# other error answers exactly as the framework default does.
from starlette.exceptions import HTTPException as StarletteHTTPException  # noqa: E402
from starlette.responses import JSONResponse  # noqa: E402


@app.exception_handler(StarletteHTTPException)
async def _http_exception_handler(request, exc):
    headers = dict(getattr(exc, "headers", None) or {})
    content = {"detail": exc.detail}
    reason = str(headers.get(BLOCK_REASON_HEADER) or "").strip()
    if reason:
        content["reason"] = reason
    return JSONResponse(status_code=exc.status_code, content=content, headers=headers or None)

app.include_router(_repos_router)
app.include_router(_stats_router)
app.include_router(_slots_router)
app.include_router(_route_manifest_router)
app.include_router(_spend_router)
app.include_router(_providers_router)
app.include_router(_api_usage_router)
app.include_router(events.router)
app.include_router(events_v2.router)
app.include_router(operations.router)
app.include_router(_system_router)
app.include_router(_mcp_router)
app.include_router(_messages_router)
app.include_router(_agents_router)
app.include_router(_cp_hosts_router)
app.include_router(_admin_router)
app.include_router(_jobs_router)
app.include_router(_schedules_router)
app.include_router(_live_status_router)
app.include_router(_loops_router)
app.include_router(_cp_replay_router)
app.include_router(_cp_routes_router)
app.include_router(_cp_capacity_router)
app.include_router(_cp_approve_router)
app.include_router(_cp_console_router)
app.include_router(_cp_decisions_router)
app.include_router(_cp_lifecycle_router)
app.include_router(_cp_overview_router)
app.include_router(_cp_fabric_router)
app.include_router(_work_items_router)
app.include_router(_upstream_router)
app.include_router(_mnemos_servers_router)


# ---------- endpoints ----------


# /health + / (dashboard) moved to hive.bus.routers.system (Phase 1c).

# /v1/agents + /v1/hosts routes moved to hive.bus.routers.agents (Phase 1c).


# GRAEAE permanent logjam-fix workspace resolution + _is_dedup_violation moved
# to hive.bus.domain.{workspace,jobs} (imported above).


# POST /v1/jobs (create_job) moved to hive.bus.routers.jobs (Phase 1c).


# POST /v1/jobs/next (dequeue_next_job) moved to hive.bus.routers.jobs (Phase 1c).


# PATCH /v1/jobs/{id} (update_job) moved to hive.bus.routers.jobs (Phase 1c).


# /v1/jobs/{job_id}/auto-retry moved to hive.bus.routers.jobs (Phase 1c).


# /v1/admin/jobs/* + DELETE /v1/jobs/{id} + /v1/jobs/purge moved to hive.bus.routers.admin (Phase 1c).


# /v1/schedules routes moved to hive.bus.routers.schedules (Phase 1c).


# /v1/stats/* routes moved to hive.bus.routers.stats (Phase 1c).


# The bus's KNEMON cost router (/v1/knemon/*) was removed 2026-10-26: zoder
# picks models, and the router had no live traffic.

# /v1/jobs/metrics moved to hive.bus.routers.jobs (Phase 1c).


# /v1/jobs/{job_id}/claim moved to hive.bus.routers.jobs (Phase 1c).


# /v1/jobs (list) + /v1/jobs/{id} (get) moved to hive.bus.routers.jobs (Phase 1c).


# /v1/messages routes moved to hive.bus.routers.messages (Phase 1c).


# /v1/events + /v1/events/log moved to hive.bus.routers.events (Phase 1c).


# POST /mcp shim moved to hive.bus.routers.mcp (Phase 1c).

# ===== zerocode-gate: pre-submission gate preview + release (patch) =====
# /v1/jobs/{id}/preview moved to hive.bus.routers.jobs (Phase 1c).


# /v1/jobs/{job_id}/release moved to hive.bus.routers.jobs (Phase 1c).


# ===== end zerocode-gate patch =====


# ===== zerocode-gate static mount =====
try:
    import os as _zcos

    from fastapi.staticfiles import StaticFiles as _ZCStatic

    _zcdir = "/srv/agent-bus/static"
    _zcos.makedirs(_zcdir, exist_ok=True)
    app.mount("/static", _ZCStatic(directory=_zcdir), name="zcstatic")
except Exception as _zce:
    print("zcgate static mount failed:", _zce, flush=True)
# ===== end zerocode-gate static mount =====
