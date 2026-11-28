"""Atomic dollar admission for bounded, directly billed calls by claimed Hive jobs."""

import heapq
import json
import time
from datetime import UTC, datetime, timedelta
from decimal import ROUND_CEILING, Decimal, InvalidOperation
from urllib.parse import urlsplit

from hive.bus.domain.jobs import json_list
from hive.bus.provider_slots import job_host
from hive.core import paid_review
from hive.core.provider_manifest import load_manifest
from hive.tools.spend_collect import DEEPSEEK_AVAILABLE, DEEPSEEK_BALANCE_TTL, month_start
from hive.workers.doctor_models import deepseek_peak

PARK = {"state": "parked", "reason": "awaiting budget reservation"}
MICRO = 1_000_000
# Physical metered providers. Subscription transports have separate endpoints.
ACCOUNTS = {
    "api.deepseek.com": "deepseek-direct",
    "api.anthropic.com": "anthropic-credit",
    "api.openai.com": "openai-api-credit",
    "api.xiaomimimo.com": "mimo-direct",
    "api.meta.ai": "meta-muse-api",
}
REQUIRED = {
    "deepseek-direct": set(),
    "anthropic-credit": {"credit"},
    "openai-api-credit": {"credit"},
    "mimo-direct": {"credit"},
    "meta-muse-api": {"week"},
}


async def one(tx, sql, params):
    async with tx.execute(sql, params) as cursor:
        return await cursor.fetchone()


def window(now, period):
    day = datetime.fromtimestamp(now, UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    if period == "week":
        start = day - timedelta(days=day.weekday())
        end = start + timedelta(days=7)
    elif period == "month":
        start = datetime.fromtimestamp(month_start(now), UTC)
        end = (start + timedelta(days=32)).replace(day=1)
    else:
        start, end = day, day + timedelta(days=1)
    return int(start.timestamp()), int(end.timestamp())


def price_route(manifest, provider, model):
    if not manifest or provider not in manifest.providers:
        return None
    config = manifest.providers[provider]
    url = urlsplit(config["endpoint"])
    account = ACCOUNTS.get(url.hostname)
    if (
        not account
        or config["endpoint"].rstrip("/") != f"https://{url.hostname}/v1"
        or config["billing"] != "metered"
        or not config["concurrency_cap"]
    ):
        return None
    ident, row = manifest.resolve(model, provider)
    if not ident or manifest.providers[row["provider"]]["endpoint"] != config["endpoint"]:
        return None
    input_rate = Decimal(str(row.get("price_in") or 0))
    output_rate = Decimal(str(row.get("price_out") or 0))
    maximum = max(input_rate, output_rate)
    if maximum == 0:
        return None
    return account, input_rate or maximum, output_rate or maximum


def current_route(actor, provider, model):
    try:
        manifest = load_manifest()
        if manifest and manifest.allowed(job_host(actor), model, provider):
            return price_route(manifest, provider, model)
        return None
    except (ValueError, OSError):
        return None


def charge(inputs, outputs, prices):
    # Registry dollars per million tokens are microdollars per token.
    return int((inputs * prices[0] + outputs * prices[1]).to_integral_value(rounding=ROUND_CEILING))


# These accounts draw on existing credit and do not consume the weekly
# new-money envelope. Unknown metered accounts count conservatively.
FLEET_COUNTED = frozenset({"deepseek-direct", "mimo-direct", "meta-muse-api"})
FLEET_EXCLUDED = ("anthropic-credit", "openai-api-credit", "alibaba-plan", "minimax-plan", "muse-code-plan", "eih")
COUNTED_SQL = "account NOT IN (" + ",".join("?" for _ in FLEET_EXCLUDED) + ")"
WEEKLY_CEILING = 200 * MICRO


def checked_deepseek_availability(state, report):
    if state == DEEPSEEK_AVAILABLE:
        return True  # The previous collector checked availability before writing this state.
    if state != "ok" or not report:
        return False
    try:
        proof = json.loads(report)
    except (TypeError, ValueError):
        return False
    return isinstance(proof, dict) and proof.get("is_available") is True


async def cash_reading(tx, now):
    sample = await one(
        tx,
        "SELECT sampled_at,state,balance_usd,daily_report FROM hive_spend_snapshots "
        "WHERE provider=? ORDER BY sampled_at DESC LIMIT 1",
        ("deepseek",),
    )
    if (
        not sample
        or not 0 <= now - sample[0] < DEEPSEEK_BALANCE_TTL
        or not checked_deepseek_availability(sample[1], sample[3])
    ):
        return None
    try:
        balance = Decimal(str(sample[2]))
        if not balance.is_finite() or balance < 0:
            return None
    except InvalidOperation:
        return None
    (pending,) = await one(
        tx,
        "SELECT COALESCE(SUM(amount_micro),0) FROM hive_budget_calls "
        "WHERE account=? AND ((state='held' AND expires_at>?) "
        "OR state IN ('started','uncertain') OR ended_at>=?)",
        ("deepseek-direct", now, sample[0]),
    )
    return int(balance * MICRO), int(pending), sample[0]


async def observed_external(tx, since, now):
    # Top-ups cannot erase a previous debit. Match observed drops only with
    # calls that could have billed during that specific sample interval.
    async with tx.execute(
        "SELECT sampled_at,balance_usd FROM hive_spend_snapshots "
        "WHERE provider=? AND state IN ('ok',?,?) AND sampled_at>=? AND sampled_at<=? "
        "AND balance_usd>=0 ORDER BY sampled_at",
        ("deepseek", DEEPSEEK_AVAILABLE, "unavailable", since, now),
    ) as cursor:
        samples = [(row[0], int(Decimal(str(row[1])) * MICRO)) for row in await cursor.fetchall()]
    coverage = {
        "samples": len(samples),
        "from_at": samples[0][0] if samples else None,
        "through_at": samples[-1][0] if samples else None,
    }
    drops = [
        (begin, end, before - after)
        for (begin, before), (end, after) in zip(samples, samples[1:], strict=False)
        if before > after
    ]
    if not drops:
        return 0, coverage
    async with tx.execute(
        "SELECT dispatched_at,ended_at,amount_micro FROM hive_budget_calls "
        "WHERE account='deepseek-direct' AND dispatched_at<=? "
        "AND (ended_at IS NULL OR ended_at>=?) ORDER BY dispatched_at",
        (drops[-1][1], drops[0][0]),
    ) as cur:
        calls = iter(await cur.fetchall())
    call = next(calls, None)
    expiring = []
    external = 0
    for begin, end, debit in drops:
        while call is not None and call[0] <= end:
            if call[2] > 0:
                heapq.heappush(expiring, (call[1] if call[1] is not None else now, int(call[2])))
            call = next(calls, None)
        while debit and expiring:
            until, amount = heapq.heappop(expiring)
            if until < begin:
                continue
            matched = min(amount, debit)
            debit -= matched
            if amount > matched:
                heapq.heappush(expiring, (until, amount - matched))
        external += debit
    return external, coverage


async def fleet_week(tx, now):
    start, end = window(now, "week")
    policy = await one(
        tx,
        "SELECT cap_micro,external_micro,external_as_of FROM hive_budget_limits "
        "WHERE account='fleet' AND period='week' AND begins_at=? AND ends_at=?",
        (start, end),
    )
    held, uncertain, settled = await one(
        tx,
        "SELECT COALESCE(SUM(CASE WHEN state IN ('held','started') AND expires_at>? THEN amount_micro ELSE 0 END),0),"
        "COALESCE(SUM(CASE WHEN state='uncertain' OR (state='started' AND expires_at<=?) THEN amount_micro ELSE 0 END),0),"
        "COALESCE(SUM(CASE WHEN state='settled' THEN amount_micro ELSE 0 END),0) "
        "FROM hive_budget_calls WHERE created_at>=? AND created_at<? AND " + COUNTED_SQL,
        (now, now, start, end, *FLEET_EXCLUDED),
    )
    funded = bool(policy and policy[0] >= 0 and policy[1] >= 0 and policy[2] is not None and start <= policy[2] <= now)
    manual = int(policy[1]) if funded else 0
    anchor = policy[2] if funded else start
    observed, coverage = await observed_external(tx, anchor, now)
    external = manual + observed
    held, uncertain = int(held), int(uncertain)
    tracked = int(settled) + uncertain
    total = external + tracked + held
    state = (
        "red"
        if total >= WEEKLY_CEILING
        else "amber"
        if total * 10 >= WEEKLY_CEILING * 7
        else "ok"
        if funded
        else "unknown"
    )
    return {
        "state": state,
        "ceiling_micro": WEEKLY_CEILING,
        "spent_micro": external + tracked,
        "held_micro": held,
        "external_micro": external,
        "operator_external_micro": manual,
        "observed_external_micro": observed,
        "uncertain_micro": uncertain,
        "cash_observation_coverage": coverage,
        "external_as_of": anchor if funded else None,
        "counted_total_micro": total,
        "remaining_micro": min(int(policy[0]) - tracked - held, WEEKLY_CEILING - total) if funded else None,
        "week_start": start,
        "week_end": end,
    }


async def account_limits(tx, account, now):
    async with tx.execute(
        "SELECT period,begins_at,ends_at,cap_micro FROM hive_budget_limits "
        "WHERE account=? AND begins_at<=? AND ends_at>?",
        (account, now, now),
    ) as cursor:
        limits = await cursor.fetchall()
    supported = REQUIRED[account] | ({"day_soft"} if account == "anthropic-credit" else set())
    limits = [tuple(row) for row in limits if row[0] in supported]
    if account == "anthropic-credit" and not any(row[0] == "day_soft" for row in limits):
        limits.append(("day_soft", *window(now, "day_soft"), 20 * MICRO))
    return limits


async def account_used(tx, account, start, end, now):
    (used,) = await one(
        tx,
        "SELECT COALESCE(SUM(amount_micro),0) FROM hive_budget_calls "
        "WHERE account=? AND created_at>=? AND created_at<? AND (state!='held' OR expires_at>?)",
        (account, start, end, now),
    )
    return int(used)


async def available(tx, account, now, extra, *, held_at=None):
    expires, warnings = now + 120, []
    if account not in FLEET_EXCLUDED:
        fleet = await fleet_week(tx, now)
        if fleet["remaining_micro"] is None or extra > fleet["remaining_micro"]:
            return None
        expires = min(expires, fleet["week_end"])
        if (fleet["counted_total_micro"] + extra) * 10 >= WEEKLY_CEILING * 7:
            warnings.append("fleet weekly budget at 70%")
    seen = set()
    for period, start, end, cap in await account_limits(tx, account, now):
        if period in seen or cap < 0 or (held_at is not None and start > held_at):
            return None
        seen.add(period)
        if period in ("week", "day_soft") and (start, end) != window(now, period):
            return None
        used = await account_used(tx, account, start, end, now)
        if used + extra > cap:
            if period != "day_soft":
                return None
            warnings.append("daily soft budget exceeded")
        if account == "anthropic-credit" and period == "credit" and cap - used - extra <= 50 * MICRO:
            warnings.append("Anthropic credit at or below $60")
        expires = min(expires, end)
    if not REQUIRED[account] <= seen:
        return None
    if account == "deepseek-direct":
        reading = await cash_reading(tx, now)
        if not reading or reading[0] - reading[1] < extra:
            return None
        expires = min(expires, reading[2] + DEEPSEEK_BALANCE_TTL)
    return expires, warnings


async def weekly_status(tx, now):
    result = await fleet_week(tx, now)
    providers = {}
    for account, required in REQUIRED.items():
        remaining = expires = None
        state = "unfunded"
        detail = {"counted": account not in FLEET_EXCLUDED}
        if account == "deepseek-direct":
            reading = await cash_reading(tx, now)
            if reading:
                remaining = reading[0] - reading[1]
                detail.update(balance_micro=reading[0], sampled_at=reading[2])
                expires = reading[2] + DEEPSEEK_BALANCE_TTL
            else:
                state = "balance unavailable"
        else:
            for period, start, end, cap in await account_limits(tx, account, now):
                if period in required:
                    amount = cap - await account_used(tx, account, start, end, now)
                    remaining = amount if remaining is None else min(remaining, amount)
                    expires = end if expires is None else min(expires, end)
            if remaining is None:
                past = await one(
                    tx, "SELECT MAX(ends_at) FROM hive_budget_limits WHERE account=? AND ends_at<=?", (account, now)
                )
                if past and past[0]:
                    state, expires = "expired", past[0]
        if remaining is not None:
            state = "over cap" if remaining < 0 else "exhausted" if remaining == 0 else "available"
        providers[account] = {
            **detail,
            "remaining_micro": remaining,
            "expires_at": expires,
            "state": state,
            "over_cap": remaining is not None and remaining < 0,
        }
    parked = 0
    async with tx.execute("SELECT result,preferred_models FROM jobs WHERE status='queued' AND result IS NOT NULL") as cur:
        for raw, preferred in await cur.fetchall():
            try:
                data = json.loads(raw)
            except (ValueError, TypeError):
                continue
            if not isinstance(data, dict):
                continue
            if "parked_review_route" in data:
                current_pin = next((pin.strip().lower() for pin in json_list(preferred) if pin.strip()), "")
                if data["parked_review_route"] != current_pin:
                    continue  # the stored release reason predates a reroute
            if any(
                data.get(key) in ("awaiting budget reservation", "infra_release:awaiting budget reservation")
                for key in ("worker_error", "last_release_reason", "note")
            ):
                parked += 1
    return {**result, "providers": providers, "parked_jobs": parked}


async def expire(tx, now):
    await tx.execute(
        "UPDATE hive_budget_calls SET state='released',amount_micro=0,ended_at=? WHERE state='held' AND expires_at<=?",
        (now, now),
    )
    await tx.execute(
        "UPDATE hive_budget_calls SET state='uncertain',ended_at=? WHERE state='started' AND expires_at<=?", (now, now)
    )


async def credit_parent(tx, parent_id):
    row = await one(tx, "SELECT kind,repo,claimed_model,result,status FROM jobs WHERE id=?", (parent_id,))
    if not row or row[4] not in ("done", "needs-review"):
        return None
    try:
        result = json.loads(row[3] or "{}")
    except (ValueError, TypeError):
        return None
    if not isinstance(result, dict):
        return None
    return {"kind": row[0], "repo": row[1], "claimed_model": row[2], "result": result}


async def claim(tx, job, actor, now):
    row = await one(
        tx,
        "SELECT claimed_at,claim_lease_expires_at,claimed_provider,claimed_model,required_capabilities,parent_job_id,preferred_models "
        "FROM jobs WHERE id=? AND claimed_by=? AND status IN ('claimed','running') "
        "AND parent_job_id IS NOT NULL AND kind LIKE 'review:%' AND claim_lease_expires_at>?",
        (job, actor, now),
    )
    contract = paid_review.BY_CLAIM.get(tuple(row[2:4])) if row else None
    if not contract or set(json_list(row[4])).intersection(paid_review.HARD_CAPS) != {"hard:" + contract.capability}:
        return None
    if contract.provider != "deepseek-direct":
        parent = await credit_parent(tx, row[5])
        if (
            not parent
            or not paid_review.eligible_parent(contract, parent)
            or parent["result"].get("auto_review_job_id") != job
            or json_list(row[6]) != [contract.model]
        ):
            return None
    return row[:4]


async def reserve(repo, tx, actor, req, *, clock=time.time):
    await repo.lock_provider_slots(tx)
    now = clock()
    await expire(tx, now)
    job = await claim(tx, req.job_id, actor, now)
    if not job or job[0] is None or tuple(job[2:]) != (req.provider, req.model):
        return PARK
    route = current_route(actor, req.provider, req.model)
    if not route:
        return PARK
    account, input_price, output_price = route
    # Direct DeepSeek advertises the off-peak rate. A hold covers a peak crossing.
    peak = 2 if account == "deepseek-direct" else 1
    amount = charge(req.max_input_tokens, req.max_output_tokens, [input_price * peak, output_price * peak])
    args = (req.job_id, actor, job[0], req.provider, req.model, req.max_input_tokens, req.max_output_tokens)
    existing = await one(
        tx,
        "SELECT state,job_id,actor,claim_stamp,provider,model,in_bound,out_bound "
        "FROM hive_budget_calls WHERE attempt_id=?",
        (req.attempt_id,),
    )
    if existing:
        if existing[0] == "held" and tuple(existing[1:]) == args:
            return {"state": "held", "attempt_id": req.attempt_id}
        return PARK
    # A fresh attempt id after a lost reply does not authorize a second provider
    # send for this single-call job. An explicitly released pre-send hold may retry.
    if await one(
        tx,
        "SELECT attempt_id FROM hive_budget_calls WHERE job_id=? AND state IN ('held','started','uncertain','settled')",
        (req.job_id,),
    ):
        return PARK
    # Each credit transport is a single signed reviewer seat. Claim and
    # dispatch may race on different workers; admission under this lock is final.
    if account in paid_review.CREDIT_PROVIDERS and await one(
        tx,
        "SELECT attempt_id FROM hive_budget_calls WHERE account=? AND state IN ('held','started')",
        (account,),
    ):
        return PARK
    # Only explicitly bounded children can reach this endpoint. Keep their funding
    # contract across a rollout or rollback; ordinary reviews never enter it.
    funds = await available(tx, account, now, amount)
    if not funds or funds[0] <= now:
        return PARK
    await tx.execute(
        "INSERT INTO hive_budget_calls (attempt_id,job_id,actor,claim_stamp,provider,model,in_bound,out_bound,"
        "account,in_price,out_price,amount_micro,state,created_at,expires_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'held',?,?)",
        (req.attempt_id, *args, account, str(input_price), str(output_price), amount, now, min(funds[0], job[1])),
    )
    return {"state": "held", "attempt_id": req.attempt_id, "reserved_micro": amount, "warnings": funds[1]}


async def settle_usage(tx, attempt, account, p_in, p_out, dispatched, now, inputs, outputs, receipt=None):
    multiplier = 1
    if account == "deepseek-direct" and (
        dispatched is None or not 0 <= now - dispatched < 3600 or deepseek_peak(dispatched) or deepseek_peak(now)
    ):
        multiplier = 2
    amount = charge(inputs, outputs, [Decimal(p_in) * multiplier, Decimal(p_out) * multiplier])
    await tx.execute(
        "UPDATE hive_budget_calls SET state='settled',amount_micro=?,ended_at=?,used_in=?,"
        "used_out=?,receipt_sha256=? WHERE attempt_id=?",
        (amount, now, inputs, outputs, receipt, attempt),
    )
    return {"state": "settled", "charged_micro": amount}


async def change(repo, tx, actor, attempt, action, usage=None, *, clock=time.time):
    await repo.lock_provider_slots(tx)
    now = clock()
    await expire(tx, now)
    row = await one(
        tx,
        "SELECT state,job_id,claim_stamp,provider,model,account,in_price,out_price,amount_micro,dispatched_at,created_at "
        "FROM hive_budget_calls WHERE attempt_id=? AND actor=?",
        (attempt, actor),
    )
    if not row:
        return PARK
    state, job_id, stamp, provider, model, account, p_in, p_out, amount, dispatched, created = row
    if action == "start" and state == "held":
        job = await claim(tx, job_id, actor, now)
        if not job or job[0] != stamp or tuple(job[2:]) != (provider, model):
            return PARK
        if current_route(actor, provider, model) != (account, Decimal(p_in), Decimal(p_out)):
            return PARK
        funds = await available(tx, account, now, 0, held_at=created)
        if not funds or funds[0] <= now:
            return PARK
        await tx.execute(
            "UPDATE hive_budget_calls SET state='started',dispatched_at=? WHERE attempt_id=?", (now, attempt)
        )
        return {"state": "started", "attempt_id": attempt}
    if action == "release" and state in ("held", "released"):
        state, amount = "released", 0
    elif action == "settle" and state == "settled":
        return {"state": state, "charged_micro": amount}
    elif action == "settle" and state in ("started", "uncertain"):
        if usage and usage.input_tokens is not None and usage.output_tokens is not None:
            return await settle_usage(
                tx, attempt, account, p_in, p_out, dispatched, now, usage.input_tokens, usage.output_tokens
            )
        else:
            # A sent call may have been billed. Retain its maximum until the
            # holder supplies measured usage, including a confirmed zero.
            state = "uncertain"
    else:
        return PARK
    await tx.execute(
        "UPDATE hive_budget_calls SET state=?,amount_micro=?,ended_at=? WHERE attempt_id=?",
        (state, amount, now, attempt),
    )
    return {"state": state, "charged_micro": amount}
