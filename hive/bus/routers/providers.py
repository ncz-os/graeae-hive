"""Provider-family visibility endpoints (operator 2026-11-21).

* ``GET /v1/stats/providers`` — read-only summary per family and per model
  over 24 h and 7 d: jobs by status, in-flight, tokens in/out and cost where
  known (``null`` when unknown, never ``0`` for unknown).
* ``GET /v1/stats/provider-facts`` — the plan-facts store (read-only).
* ``POST /v1/stats/provider-facts`` — record/update a plan fact; requires the
  orchestrator capability (same guard as the other admin endpoints).

History is never rewritten: the summary applies the read-time mapping
(:mod:`hive.bus.domain.provider_families`) so old Codex rows (runtime
``codex``, provider ``local``) and old claude-code rows are attributed to
their tool families.
"""

from __future__ import annotations

import sqlite3
import time
from typing import Any

from fastapi import APIRouter, Depends, HTTPException

from hive.bus.deps import hive_repo, require_orchestrator_actor
from hive.bus.domain import plan_facts, provider_families

router = APIRouter()

#: The plan-facts table is additive (like the spend tables): created on the
#: first read or record with the portable spelling every backend's adapter accepts.
_PLAN_FACTS_DDL = (
    "CREATE TABLE IF NOT EXISTS hive_plan_facts ("
    "provider_family VARCHAR(32) NOT NULL, "
    "metric VARCHAR(64) NOT NULL, "
    "value DOUBLE PRECISION NOT NULL, "
    "unit VARCHAR(32) NOT NULL, "
    "as_of DOUBLE PRECISION NOT NULL, "
    "expires_at DOUBLE PRECISION, "
    "source_note VARCHAR(4096), "
    "recorded_at DOUBLE PRECISION NOT NULL, "
    "PRIMARY KEY (provider_family, metric)"
    ")"
)

#: Families that can appear in the summary, including the catch-all ``other``.
_FAMILY_KEYS = tuple(provider_families.FAMILIES)

#: The SQL expressions built by :func:`family_expression` contain only literal
#: column names and string constants. This assertion is evaluated every time
#: the expression is composed (cheap) and proves the text is static — it is
#: interpolated into the query as a compiled literal, never from user input.
_STATIC_LITERAL_MARKERS = (
    "LOWER(COALESCE(j.claimed_runtime, ''))",
    "LOWER(COALESCE(j.claimed_provider, ''))",
    "LIKE 'codex%'",
    "LIKE 'claude-code%'",
    "LIKE 'claude-cli%'",
    "LOWER(COALESCE(j.claimed_model, '')) LIKE 'gemini%'",
    "IN ('google','gemini','gemini-flash','gemini-pro') THEN 'google'",
)


async def _ensure_table(tx) -> None:
    await tx.execute(_PLAN_FACTS_DDL)


def family_expression() -> str:
    """SQL expression for the read-time family of a ``jobs`` row.

    Mirrors :mod:`hive.bus.domain.provider_families` exactly:
    the claimed_runtime reveals Codex / Claude Code tool launches (even when
    the claimed_provider column holds the ``local`` placeholder); historical
    rows that carry only the ``google`` registration mis-label (the provider
    stored for claude-code agents in 2026-11-21) are mapped onto ``claude-code``;
    and the remaining provider names are mapped onto the canonical families.

    The returned CASE expression is **pure SQL literal text** (hardcoded
    column names and constants, verified by :data:`_STATIC_LITERAL_MARKERS`);
    it is safe to interpolate into the query string because no part of it is
    derived from user input.
    """
    runtime = "LOWER(COALESCE(j.claimed_runtime, ''))"
    provider = "LOWER(COALESCE(j.claimed_provider, ''))"
    model = "LOWER(COALESCE(j.claimed_model, ''))"
    expr = f"""CASE
        WHEN {model} LIKE 'gemini%' THEN 'google'
        WHEN {runtime} LIKE 'codex%' THEN 'codex'
        WHEN {runtime} LIKE 'claude-code%' OR {runtime} LIKE 'claude-cli%' THEN 'claude-code'
        WHEN {provider} IN ('codex','openai','claude-code','anthropic') THEN {provider}
        WHEN {provider} IN ('alibaba','alibaba-plan') THEN 'alibaba'
        WHEN {provider} IN ('minimax','minimax-flash','mimo') THEN 'minimax'
        WHEN {provider} IN ('deepseek','deepseek-direct') THEN 'deepseek'
        WHEN {provider} IN ('meta','muse','meta-muse-contrib','meta-muse-ember','meta-muse-wonder') THEN 'meta'
        WHEN {provider} = 'local' THEN 'local'
        WHEN {provider} IN ('google','gemini','gemini-flash','gemini-pro') THEN 'google'
        ELSE 'other'
    END"""
    for marker in _STATIC_LITERAL_MARKERS:
        assert marker in expr, f"family_expression lost static literal: {marker}"
    return expr


@router.get("/v1/stats/providers")
async def provider_summary():
    """Per-family and per-model job summary over 24 h and 7 d.

    Unknown token and cost totals are ``null`` (never ``0``): a missing column
    is summed over the rows that have it and reported ``None`` when none do.
    """
    now = time.time()
    h24, h7 = now - 86400, now - 7 * 86400
    family = family_expression()
    model_expr = "COALESCE(j.claimed_model, 'unknown')"
    status_case = """CASE j.status
        WHEN 'running' THEN 'running'
        WHEN 'claimed' THEN 'claimed'
        WHEN 'queued' THEN 'queued'
        WHEN 'offered' THEN 'offered'
        WHEN 'done' THEN 'done'
        WHEN 'failed' THEN 'failed'
        WHEN 'needs-review' THEN 'needs-review'
        WHEN 'dead-letter' THEN 'dead-letter'
        ELSE COALESCE(j.status, 'unknown')
    END"""
    token_sum = """SUM(CASE WHEN j.tokens_in IS NOT NULL OR j.tokens_out IS NOT NULL THEN 1 ELSE 0 END)"""
    in_sum = "SUM(CASE WHEN j.tokens_in IS NOT NULL THEN j.tokens_in ELSE 0 END)"
    out_sum = "SUM(CASE WHEN j.tokens_out IS NOT NULL THEN j.tokens_out ELSE 0 END)"
    in_known = f"SUM(CASE WHEN j.tokens_in IS NOT NULL THEN 1 ELSE 0 END)"
    out_known = f"SUM(CASE WHEN j.tokens_out IS NOT NULL THEN 1 ELSE 0 END)"
    cost_sum = "SUM(CASE WHEN j.estimated_cost_usd IS NOT NULL THEN j.estimated_cost_usd ELSE 0 END)"
    cost_known = "SUM(CASE WHEN j.estimated_cost_usd IS NOT NULL THEN 1 ELSE 0 END)"

    async def query(window: str, where: str, params: tuple) -> list[dict]:
        sql = f"""
            SELECT {family} AS family, {model_expr} AS model, {status_case} AS status,
                   COUNT(*) AS jobs,
                   SUM(CASE WHEN j.status IN ('claimed','running') THEN 1 ELSE 0 END) AS in_flight,
                   {in_sum} AS tokens_in, {out_sum} AS tokens_out,
                   {in_known} AS tokens_in_known, {out_known} AS tokens_out_known,
                   {cost_sum} AS cost_usd, {cost_known} AS cost_known
            FROM jobs j
            WHERE {where}
            GROUP BY {family}, {model_expr}, {status_case}
        """
        async with hive_repo().connection() as tx:
            async with tx.execute(sql, params) as cur:
                rows = await cur.fetchall()
        out = []
        for row in rows:
            (fam, model, status, jobs, in_flight, tin, tout, tin_k, tout_k, cost, cost_k) = row
            out.append(
                {
                    "window": window,
                    "family": fam or "other",
                    "model": model,
                    "status": status,
                    "jobs": int(jobs),
                    "in_flight": int(in_flight),
                    "tokens_in": int(tin) if tin_k else None,
                    "tokens_out": int(tout) if tout_k else None,
                    "cost_usd": round(float(cost), 8) if cost_k else None,
                }
            )
        return out

    rows = await query("24h", "j.started_at >= ? AND j.started_at <= ?", (h24, now))
    rows += await query("7d", "j.started_at >= ? AND j.started_at <= ?", (h7, now))

    def _empty_bucket(window: str) -> dict[str, Any]:
        return {
            "window": window,
            "jobs": 0,
            "in_flight": 0,
            "jobs_by_status": {},
            "models": {},
            "tokens_in": None,
            "tokens_out": None,
            "cost_usd": None,
        }

    # Pre-populate every canonical family for BOTH windows so the shape is
    # complete and uniform (including ``other``); rows for other families are
    # added dynamically below.
    families: dict[str, dict[str, Any]] = {}
    for fam in _FAMILY_KEYS:
        families[f"{fam}|24h"] = _empty_bucket("24h")
        families[f"{fam}|7d"] = _empty_bucket("7d")
    for r in rows:
        fam = r["family"]
        window = r["window"]
        bucket = families.get(f"{fam}|{window}") or families.setdefault(
            f"{fam}|{window}", _empty_bucket(window)
        )
        bucket["jobs"] += r["jobs"]
        bucket["in_flight"] += r["in_flight"]
        bucket["jobs_by_status"][r["status"]] = bucket["jobs_by_status"].get(r["status"], 0) + r["jobs"]
        model_bucket = bucket["models"].setdefault(
            r["model"],
            {"jobs": 0, "in_flight": 0, "jobs_by_status": {}, "tokens_in": None, "tokens_out": None, "cost_usd": None},
        )
        model_bucket["jobs"] += r["jobs"]
        model_bucket["in_flight"] += r["in_flight"]
        model_bucket["jobs_by_status"][r["status"]] = (
            model_bucket["jobs_by_status"].get(r["status"], 0) + r["jobs"]
        )
        if r["tokens_in"] is not None or r["tokens_out"] is not None:
            bucket["tokens_in"] = (bucket["tokens_in"] or 0) + (r["tokens_in"] or 0)
            bucket["tokens_out"] = (bucket["tokens_out"] or 0) + (r["tokens_out"] or 0)
            model_bucket["tokens_in"] = (model_bucket["tokens_in"] or 0) + (r["tokens_in"] or 0)
            model_bucket["tokens_out"] = (model_bucket["tokens_out"] or 0) + (r["tokens_out"] or 0)
        if r["cost_usd"] is not None:
            bucket["cost_usd"] = round((bucket["cost_usd"] or 0.0) + r["cost_usd"], 8)
            model_bucket["cost_usd"] = round((model_bucket["cost_usd"] or 0.0) + r["cost_usd"], 8)

    # Unflatten: families[fam]["24h" | "7d"] = bucket.
    out: dict[str, dict[str, Any]] = {}
    for key, bucket in families.items():
        fam, _ = key.split("|", 1)
        out.setdefault(fam, {})[bucket["window"]] = bucket

    return {"generated_at": now, "windows": ["24h", "7d"], "families": out}


@router.get("/v1/stats/provider-facts")
async def provider_facts_read():
    """Read the plan-facts store (operator-recorded quotas and credit balances)."""
    repo = hive_repo()
    now = time.time()
    try:
        async with repo.connection() as tx:
            await _ensure_table(tx)
            await tx.commit()
            async with tx.execute(
                "SELECT provider_family, metric, value, unit, as_of, expires_at, source_note, recorded_at "
                "FROM hive_plan_facts ORDER BY provider_family, metric"
            ) as cur:
                rows = await cur.fetchall()
    except sqlite3.OperationalError as exc:
        # Only the expected missing-table case yields an empty store on a bus
        # that never recorded anything. Every other failure (permission,
        # corruption, connection) must surface — never masked.
        if "no such table" not in str(exc).lower():
            raise
        rows = []
    flags = []
    for row in rows:
        flags.append(
            {
                "provider_family": row[0],
                "metric": row[1],
                "value": float(row[2]),
                "unit": row[3],
                "as_of": float(row[4]),
                "expires_at": float(row[5]) if row[5] is not None else None,
                "source_note": row[6],
                "recorded_at": float(row[7]) if row[7] is not None else None,
            }
        )
    return {
        "generated_at": now,
        "stale_after_seconds": plan_facts.STALE_AFTER_SECONDS,
        "facts": plan_facts.with_stale(flags, now),
    }


@router.post("/v1/stats/provider-facts")
async def provider_facts_record(
    body: dict,
    actor: str = Depends(require_orchestrator_actor),
):
    """Record one plan fact. Requires the orchestrator capability."""
    row = plan_facts.parse_row(body)
    if row is None:
        raise HTTPException(
            422,
            "invalid plan fact: provider_family, metric and a finite numeric value are required; "
            "unit, as_of (epoch) and source_note are expected",
        )
    now = time.time()
    repo = hive_repo()
    async with repo.connection() as tx:
        await _ensure_table(tx)
        await tx.execute(
            "INSERT INTO hive_plan_facts "
            "(provider_family, metric, value, unit, as_of, expires_at, source_note, recorded_at) "
            "VALUES (?,?,?,?,?,?,?,?) "
            "ON CONFLICT(provider_family, metric) DO UPDATE SET "
            "value=excluded.value, unit=excluded.unit, as_of=excluded.as_of, "
            "expires_at=excluded.expires_at, source_note=excluded.source_note, recorded_at=excluded.recorded_at",
            (
                row["provider_family"],
                row["metric"],
                row["value"],
                row["unit"],
                row["as_of"],
                row["expires_at"],
                row["source_note"],
                now,
            ),
        )
        await tx.commit()
    return {
        "recorded": True,
        "actor": actor,
        "fact": {**row, "recorded_at": now, "stale": False},
    }
