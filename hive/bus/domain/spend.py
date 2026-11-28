"""Provider spend windows and registry-priced attribution from individual calls."""

from __future__ import annotations

import hashlib
import json
import math
import re
from dataclasses import dataclass

from hive.core.job_pricing import (
    LOCAL_REFS,
    MAX_JOB_TOKENS,
    PLAN_REFS,
    PROVIDER_REFS,
    JobCost,
    _lookup_model,
    estimate_job_cost,
)
from hive.tools.spend_collect import DAY, DEEPSEEK_UNAVAILABLE_REPORT, PROVIDERS, day_start, month_start, reported_state

POLL_TOLERANCE = 1800
CALL_LOOKBACK = 40 * DAY
CODEX_REFS = {"codex", "codex-oauth", "codex-cli", "codex-worker", "openai", "gpt", "chatgpt"}
NAME = re.compile(r"[A-Za-z0-9._:/@+\-]{1,128}")
TOKEN_LINE = re.compile(
    r"(?im)^[ \t]*(?:tokens used[ \t]*\r?\n[ \t]*([0-9][0-9,]*)|([0-9][0-9,]*) tokens used)[ \t]*\r?$"
)


def codex_tokens(output: str) -> int | None:
    matches = list(TOKEN_LINE.finditer(output))
    if not matches:
        return None
    raw = (matches[-1][1] or matches[-1][2]).replace(",", "")
    if len(raw) > len(str(MAX_JOB_TOKENS)):
        return None
    token_count = int(raw)
    return token_count if token_count <= MAX_JOB_TOKENS else None


def price_call(provider, model, tokens_in, tokens_out, cached, total=None, *, codex_credits=False, auth_method=None):
    ref = provider.removeprefix("custom.").removeprefix("zoder.")
    alias = ref.replace("_", "-")
    if alias.startswith("minimax"):
        return "minimax", "plan", 0.0
    if alias.startswith(("mimo", "xiaomi")):
        return "mimo", "plan", 0.0
    if alias.startswith("alibaba-plan"):
        return "alibaba", "plan", 0.0
    if ref in CODEX_REFS or alias.startswith(("codex-", "openai-")):
        if codex_credits and total is not None:
            entry = _lookup_model("openai", model, wildcard=False)
            # The higher tariff bounds an attribution when Codex prints only a total.
            amount = None if entry is None else total * max(entry.price_in, entry.price_out) / 1e6
            return "openai", "metered", amount
        if total is None and (alias == "openai-api" or (ref.startswith("openai") and auth_method == "api")):
            entry = _lookup_model("openai", model, wildcard=True)
            if entry is None:
                return "openai", "metered", None
            cache_rate = entry.price_cached_in if entry.price_cached_in is not None else entry.price_in
            amount = ((tokens_in - cached) * entry.price_in + cached * cache_rate + tokens_out * entry.price_out) / 1e6
            return "openai", "metered", amount
        return "openai", "plan", 0.0
    refs = PROVIDER_REFS.get(ref, (ref,))
    entry = _lookup_model(ref, model, wildcard=not provider.startswith(("custom.", "zoder.")))
    canonical = entry.provider if entry else (refs[0] if refs else ref)
    if ref in LOCAL_REFS or alias in {"tydeus", "cerberus"} or canonical == "local":
        return "local", "local", 0.0
    if canonical in {"minimax", "xiaomi", "alibaba-plan"}:
        return {"xiaomi": "mimo", "alibaba-plan": "alibaba"}.get(canonical, canonical), "plan", 0.0
    if ref in PLAN_REFS:
        return "other", "plan", 0.0
    canonical = {"deepseek-direct": "deepseek", "meta": "muse"}.get(canonical, canonical)
    if canonical == "anthropic" and auth_method == "subscription":
        return canonical, "plan", 0.0
    estimate = estimate_job_cost(provider, model, tokens_in, tokens_out, {"cache_hit_tokens": cached})
    return canonical if canonical in PROVIDERS else "other", "metered", estimate.usd


def balance_window(rows, cutoff, now):
    previous = None
    decreases = []
    top_ups = 0
    covered_from = None
    has_gap = False
    for stamp, amount in rows:
        if stamp < cutoff:
            previous = (stamp, amount)
            continue
        if previous is not None:
            before, balance = previous
            # The interval straddling the cutoff is included only when the
            # baseline is close enough to the requested boundary.
            if before >= cutoff - POLL_TOLERANCE:
                covered_from = before if covered_from is None else covered_from
                has_gap |= stamp - before > POLL_TOLERANCE
                decreases.append(max(0.0, balance - amount))
                top_ups += amount > balance
        previous = (stamp, amount)
    if not decreases:
        return {"usd": None, "coverage": "unknown", "top_ups": None}
    complete = (
        covered_from is not None
        and covered_from <= cutoff
        and previous[0] >= now - POLL_TOLERANCE
        and not has_gap
    )
    return {
        "usd": round(math.fsum(decreases), 8),
        "coverage": "observed" if complete else "partial",
        "top_ups": top_ups,
    }


def report_window(rows, cutoff, now, *, calendar_month=False):
    if not rows:
        return {"usd": None, "coverage": "unknown"}
    latest, report = rows[-1]
    boundary = day_start(cutoff)
    if latest < cutoff:
        return {"usd": None, "coverage": "unknown"}
    amount = math.fsum(value for day, value in report.items() if day >= boundary)
    if not calendar_month and cutoff != boundary:
        anchors = [(stamp, old) for stamp, old in rows if cutoff - POLL_TOLERANCE <= stamp <= cutoff]
        if not anchors:
            return {"usd": None, "coverage": "unknown"}
        amount -= anchors[-1][1].get(boundary, 0)
    # Provider posting delays and subsequent revisions can shift spend between polls.
    return {"usd": round(amount, 8), "coverage": "reported" if latest >= now - POLL_TOLERANCE else "partial"}


def cutoffs(now):
    return {"24h": now - DAY, "7d": now - 7 * DAY, "mtd": month_start(now)}


async def rows(tx, sql, params=()):
    async with tx.execute(sql, params) as cur:
        return await cur.fetchall()


def _decode_report(row):
    stamp, report = row
    return float(stamp), {int(day): value for day, value in json.loads(report).items()}


async def provider_totals(tx, now):
    result = {}
    boundaries = cutoffs(now)
    for provider in PROVIDERS:
        latest = await rows(
            tx,
            "SELECT sampled_at, state, daily_report FROM hive_spend_snapshots WHERE provider=? AND sampled_at<=? "
            "ORDER BY sampled_at DESC LIMIT 1",
            (provider, now),
        )
        sampled_at, state, report = latest[0] if latest else (None, "unknown", None)
        state = reported_state(provider, state, report)
        sampled_at = float(sampled_at) if sampled_at is not None else None
        if state == "ok" and sampled_at < now - POLL_TOLERANCE:
            state = "stale"
        successes = await rows(
            tx,
            "SELECT sampled_at, daily_report FROM hive_spend_snapshots WHERE provider=? AND sampled_at<=? "
            "AND (state='ok' OR (provider='deepseek' AND state='available')) "
            "AND (provider!='deepseek' OR daily_report IS NULL OR daily_report!=?) ORDER BY sampled_at DESC LIMIT 1",
            (provider, now, DEEPSEEK_UNAVAILABLE_REPORT),
        )
        last_success_at = float(successes[0][0]) if successes else None
        if provider == "deepseek":
            balances = [
                (float(ts), float(amount))
                for ts, amount in await rows(
                    tx,
                    "SELECT sampled_at, balance_usd FROM hive_spend_snapshots WHERE provider=? "
                    "AND state IN ('ok','available','unavailable') AND balance_usd IS NOT NULL "
                    "AND sampled_at>=? AND sampled_at<=? ORDER BY sampled_at",
                    (provider, min(boundaries.values()) - POLL_TOLERANCE, now),
                )
            ]
            windows = {key: balance_window(balances, cutoff, now) for key, cutoff in boundaries.items()}
        else:
            reports = []
            if successes:
                reports.append(_decode_report(successes[0]))
                for key in ("24h", "7d"):
                    cutoff = boundaries[key]
                    anchor = await rows(
                        tx,
                        "SELECT sampled_at, daily_report FROM hive_spend_snapshots WHERE provider=? AND state='ok' "
                        "AND sampled_at>=? AND sampled_at<=? ORDER BY sampled_at DESC LIMIT 1",
                        (provider, cutoff - POLL_TOLERANCE, cutoff),
                    )
                    if anchor and anchor[0][0] != successes[0][0]:
                        reports.append(_decode_report(anchor[0]))
                reports.sort()
            windows = {
                key: report_window(reports, cutoff, now, calendar_month=key == "mtd")
                for key, cutoff in boundaries.items()
            }
        result[provider] = {
            "state": state,
            "sampled_at": sampled_at,
            "last_success_at": last_success_at,
            "method": {"deepseek": "balance_delta", "muse": "unavailable"}.get(provider, "daily_cost_report"),
            "windows": windows,
        }
    return result


@dataclass(frozen=True)
class Call:
    event_id: str
    observed_at: float
    provider: str
    model: str
    tokens_in: int
    tokens_out: int
    cached: int
    tokens_total: int | None
    job_id: str | None
    auth_method: str | None


def validate_call(raw, now) -> Call | None:
    calls = raw.get("calls")
    if type(calls) is not int or calls != 1:
        return None
    event_id, provider, model = (raw.get(field) for field in ("event_id", "provider", "model"))
    if not isinstance(event_id, str) or not re.fullmatch(r"[a-f0-9]{64}", event_id):
        raise ValueError("event_id must be a SHA-256 identifier")
    if any(not isinstance(value, str) or not NAME.fullmatch(value) for value in (provider, model)):
        raise ValueError("invalid provider or model")
    stamp = raw.get("observed_at")
    if type(stamp) not in (float, int) or not now - CALL_LOOKBACK <= stamp <= now + 60:
        raise ValueError("call timestamp outside the ingestion window")
    tokens_in, tokens_out, cached, total = (
        raw.get("tokens_in", 0),
        raw.get("tokens_out", 0),
        raw.get("cache_hit_tokens", 0),
        raw.get("tokens_total"),
    )
    counts = (tokens_in, tokens_out, cached) if total is None else (tokens_in, tokens_out, cached, total)
    if any(type(n) is not int or not 0 <= n <= MAX_JOB_TOKENS for n in counts) or cached > tokens_in:
        raise ValueError("invalid per-call token counts")
    provider, model = provider.lower(), model.lower()
    if total is not None and (provider != "codex" or tokens_in or tokens_out):
        raise ValueError("total-only tokens require Codex exec output")
    job_id = raw.get("job_id")
    if job_id is not None and (not isinstance(job_id, str) or len(job_id) > 64 or not NAME.fullmatch(job_id)):
        raise ValueError("invalid job identifier")
    auth = raw.get("auth_method")
    return Call(
        event_id,
        stamp,
        provider,
        model,
        tokens_in,
        tokens_out,
        cached,
        total,
        job_id,
        auth if auth in ("api", "subscription") else None,
    )


def codex_event_id(host, job_id, started):
    return hashlib.sha256(f"codex:{host}:{job_id}:{float(started)}".encode()).hexdigest()


async def _linked_job(tx, host, job_id, stamp):
    if job_id is None:
        return None
    found = await rows(tx, "SELECT claimed_by, claimed_at, ended_at FROM jobs WHERE id=?", (job_id,))
    if not found:
        return None
    claimant, started, ended = found[0]
    parts = str(claimant or "").split(":")
    if len(parts) < 5 or parts[:2] != ["urn", "agent"] or parts[3].lower() != host:
        return None
    if started is None or stamp < float(started) - 60 or (ended is not None and stamp > float(ended) + 60):
        return None
    return float(started)


async def sync_job_estimate(tx, job_id):
    """Update the job projection from its verified links, under the job row lock."""
    count, priced, amount, split, tokens_in, tokens_out = (
        await rows(
            tx,
            "SELECT COUNT(*), COUNT(estimated_usd), SUM(estimated_usd), COUNT(tokens_in), SUM(tokens_in), SUM(tokens_out) "
            "FROM hive_spend_calls WHERE job_id=?",
            (job_id,),
        )
    )[0]
    if not count:
        return
    # The full supported job token columns are signed 32-bit on several backends.
    usd = round(float(amount), 8) if count == priced else None
    await tx.execute(
        "UPDATE jobs SET estimated_cost_usd=?, tokens_in=?, tokens_out=? WHERE id=?",
        (
            usd,
            int(tokens_in) if count == split and tokens_in < 2**31 else None,
            int(tokens_out) if count == split and tokens_out < 2**31 else None,
            job_id,
        ),
    )
    return JobCost(usd, "per_call")


async def ingest(tx, host, calls, now):
    if not isinstance(host, str) or not NAME.fullmatch(host) or ":" in host:
        raise ValueError("invalid ledger host")
    if not isinstance(calls, list) or len(calls) > 500 or any(not isinstance(row, dict) for row in calls):
        raise ValueError("expected up to 500 call objects")
    host = host.lower()
    validated = [call for row in calls if (call := validate_call(row, now)) is not None]
    # Acquire job locks in a consistent (sorted) order. ``sync_job_estimate`` runs
    # an UPDATE against each linked job, so an explicit SELECT here holds the row
    # under the connection's isolation level (REPEATABLE READ on InnoDB, SERIALIZABLE
    # elsewhere) and guarantees a stable ordering between this ingest and the
    # terminal PATCH -- which also takes the row lock in the same order. SQLite is
    # globally serialised, so ordering is trivially consistent there.
    job_ids = sorted({call.job_id for call in validated if call.job_id is not None})
    for job_id in job_ids:
        await rows(tx, "SELECT id FROM jobs WHERE id=?", (job_id,))

    linked = set()
    inserted = 0
    for call in validated:
        event_id = call.event_id
        started = await _linked_job(tx, host, call.job_id, call.observed_at)
        job_id = call.job_id if started is not None else None
        credits = False
        if call.tokens_total is not None:
            # Claim identity is needed both for billing and to deduplicate against
            # the worker's result. A replaced claim cannot be reconstructed here.
            if job_id is None:
                continue
            # The terminal PATCH and a shipped stdout file refer to the same
            # Codex run. Within one claim there is one exec token footer.
            event_id = codex_event_id(host, job_id, started)
            credits = bool(
                await rows(
                    tx,
                    "SELECT job_id FROM hive_spend_codex_auth WHERE job_id=? AND model=? AND authorized_at<=?",
                    (job_id, call.model.removeprefix("openai/"), started),
                )
            )
        if await rows(tx, "SELECT event_id FROM hive_spend_calls WHERE event_id=?", (event_id,)):
            continue
        canonical, billing, amount = price_call(
            call.provider,
            call.model,
            call.tokens_in,
            call.tokens_out,
            call.cached,
            call.tokens_total,
            codex_credits=credits,
            auth_method=call.auth_method,
        )
        await tx.execute(
            "INSERT INTO hive_spend_calls (event_id, observed_at, provider, billing, host, job_id, tokens_in, "
            "tokens_out, tokens_total, estimated_usd) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                event_id,
                call.observed_at,
                canonical,
                billing,
                host,
                job_id,
                call.tokens_in if call.tokens_total is None else None,
                call.tokens_out if call.tokens_total is None else None,
                call.tokens_total if call.tokens_total is not None else call.tokens_in + call.tokens_out,
                amount,
            ),
        )
        if job_id is not None:
            linked.add(job_id)
        inserted += 1
    for job_id in sorted(linked):
        await sync_job_estimate(tx, job_id)
    return {"inserted": inserted, "ignored": len(calls) - inserted, "linked_jobs": len(linked)}


async def capture_codex_result(tx, *, job_id, claimant, model, result, now):
    parts = str(claimant or "").split(":")
    if len(parts) < 5 or parts[:3] != ["urn", "agent", "codex"] or result.get("driver") != "codex":
        return
    tail = result.get("tail")
    if not isinstance(tail, str) or not isinstance(model, str) or not NAME.fullmatch(model):
        return
    tokens = codex_tokens(tail[-128 * 1024 :])
    if tokens is None:
        return
    host = parts[3].lower()
    if not NAME.fullmatch(host) or len(job_id) > 64 or not NAME.fullmatch(job_id):
        return
    # The claim-start stamp is the canonical Codex event identity, shared with
    # the worker's result/shipped ledger. Resolve it from the recorded claim
    # and supply it here -- do not invent a deterministic placeholder (such as
    # a ":result" suffix): ``ingest`` links the call against the claim and uses
    # this exact id, so the ledger and the worker file never diverge.
    started = await _linked_job(tx, host, job_id, now)
    if started is None:
        return
    await ingest(
        tx,
        host,
        [
            {
                "event_id": codex_event_id(host, job_id, started),
                "observed_at": now,
                "calls": 1,
                "provider": "codex",
                "model": model,
                "tokens_total": tokens,
                "job_id": job_id,
            }
        ],
        now,
    )


async def usage_windows(tx, now):
    windows = {}
    for key, cutoff in cutoffs(now).items():
        grouped = await rows(
            tx,
            "SELECT provider, billing, COUNT(*), SUM(tokens_in), SUM(tokens_out), SUM(tokens_total), "
            "COUNT(job_id), COUNT(CASE WHEN job_id IS NOT NULL THEN estimated_usd END), "
            "SUM(CASE WHEN job_id IS NOT NULL THEN estimated_usd END) FROM hive_spend_calls "
            "WHERE observed_at >= ? AND observed_at <= ? GROUP BY provider, billing",
            (cutoff, now),
        )
        windows[key] = {
            (provider, billing): {
                "calls": int(count),
                "tokens_in": int(tin) if tin is not None else None,
                "tokens_out": int(tout) if tout is not None else None,
                "tokens_total": int(total),
                "linked_calls": int(linked),
                "unpriced_linked_calls": int(linked - priced),
                "attributed_usd": round(float(usd), 8) if usd is not None else None,
            }
            for provider, billing, count, tin, tout, total, linked, priced, usd in grouped
        }
    return windows
