"""Transaction-scoped admission and live occupancy for subscription accounts."""

import math
import os
import time
import uuid

from hive.core.provider_slots import FAMILIES, caps, ceilings, claim_provider, seeds


def _verify_exclusion() -> str:
    """With elastic slots on, a verify job runs a suite and never calls the worker model, so it holds no provider
    slot (2026-11-24: 14 of 26 tydeus-coder slots were verify jobs and every general worker lost every verify claim)."""
    from hive.bus.domain import elastic_slots

    return " AND LOWER(LTRIM(j.kind)) NOT LIKE 'verify%'" if elastic_slots.elastic_enabled() else ""


async def live_holders(tx, now):
    # One statement gives status and admission a consistent snapshot. Active
    # claims from before the migration participate via their stored provenance.
    # An Alibaba hand-off retires only the claim's Alibaba reservation.
    async with tx.execute(
        "SELECT provider, holder, holder_kind, host, job_id, acquired_at, expires_at, CAST(NULL AS VARCHAR(255)), 0 "
        "FROM provider_slot_leases WHERE actor IS NOT NULL AND released_at IS NULL AND expires_at>? "
        "UNION ALL "
        "SELECT CASE WHEN s.id IS NULL THEN j.claimed_provider ELSE s.provider END, j.id, "
        "CASE WHEN s.id IS NULL THEN 'legacy' ELSE 'hive_job' END, COALESCE(s.host, j.claimed_by), j.id, "
        "COALESCE(j.claimed_at, j.started_at), j.claim_lease_expires_at, j.claimed_model, "
        "CASE WHEN EXISTS (SELECT 1 FROM provider_slot_leases r WHERE r.provider='alibaba-plan' "
        "AND r.holder=j.id AND r.actor IS NULL AND r.acquired_at=j.claimed_at "
        "AND r.released_at IS NOT NULL) THEN 1 ELSE 0 END "
        "FROM jobs j LEFT JOIN provider_slot_leases s ON s.holder=j.id AND s.actor IS NULL "
        "AND s.acquired_at=j.claimed_at AND s.released_at IS NULL "
        "WHERE j.status IN ('claimed','running') "
        "AND (j.claim_lease_expires_at>? OR j.claim_lease_expires_at IS NULL)" + _verify_exclusion(),
        (now, now),
    ) as cur:
        rows = await cur.fetchall()
    result = {provider: [] for provider in caps()}
    for provider, holder, kind, host, job_id, acquired, expires, model, alibaba_handoff in rows:
        if kind == "legacy":
            provider = claim_provider(model, provider)
            if alibaba_handoff and provider == "alibaba-plan":
                continue
            kind = "hive_job"
            host = job_host(host)
        if provider in result:
            result[provider].append(
                dict(
                    holder=holder,
                    kind=kind,
                    host=host,
                    job_id=job_id,
                    age=max(0, now - float(acquired or now)),
                    expires_in=None if expires is None else max(0, float(expires) - now),
                )
            )
    return result


def job_host(agent_urn):
    parts = (agent_urn or "").split(":")
    return parts[3].lower() if len(parts) > 3 and parts[3] else "unknown"


async def activity(tx, provider, now):
    async with tx.execute(
        "SELECT MAX(CASE WHEN observed_at>=? THEN in_flight ELSE 0 END), MAX(cooling_until) FROM provider_slot_activity "
        "WHERE provider=? AND (observed_at>=? OR cooling_until>?)",
        (now - 3600, provider, now - 3600, now),
    ) as cur:
        peak, cooling_until = await cur.fetchone()
    async with tx.execute(
        "SELECT cooling_until FROM provider_slot_learning WHERE provider=?", (provider,)
    ) as cur:
        learning = await cur.fetchone()
    return int(peak or 0), max(float(cooling_until or 0), float(learning[0] or 0) if learning else 0)


async def learned(tx, provider, now):
    """Load persistent AIMD state, inserting the configured seed on first use."""
    seed = seeds()[provider]
    ceiling = ceilings()[provider]
    async with tx.execute(
        "SELECT learned_cap, clean_streak, cooling_until FROM provider_slot_learning WHERE provider=?", (provider,)
    ) as cur:
        state = await cur.fetchone()
    if state is None:
        await tx.execute(
            "INSERT INTO provider_slot_learning (provider, learned_cap, clean_streak, cooling_until) VALUES (?,?,0,0)",
            (provider, seed),
        )
        state = (seed, 0, 0)
    value, streak, until = state
    return min(int(value), ceiling), int(streak), float(until or 0)


async def effective_cap(tx, provider, now=None):
    value, _streak, _until = await learned(tx, provider, now or time.time())
    return min(caps()[provider], value)


async def report_outcome(repo, tx, *, provider, job_id, outcome, reset_at=None):
    await repo.lock_provider_slots(tx)
    now = time.time()
    async with tx.execute("SELECT provider, outcome FROM provider_slot_reports WHERE job_id=?", (job_id,)) as cur:
        existing = await cur.fetchone()
    duplicate = existing is not None
    if existing is None:
        await tx.execute(
            "INSERT INTO provider_slot_reports (job_id, provider, outcome, reported_at) VALUES (?,?,?,?)",
            (job_id, provider, outcome, now),
        )
    if existing and (existing[0] != provider or existing[1] != outcome):
        return {"accepted": False, "duplicate": True}
    value, streak, until = await learned(tx, provider, now)
    if duplicate:
        return {"accepted": True, "duplicate": True, "learned_cap": value}
    if outcome == "negative":
        value = max(1, value // 2)
        streak = 0
        try:
            default_cooldown = min(3600, max(1, int(os.getenv("HIVE_PROVIDER_SLOT_COOLDOWN_SECONDS", "300"))))
        except ValueError:
            default_cooldown = 300
        # A later negative must not shorten or clear a longer stored deadline.
        requested_until = float(reset_at) if reset_at is not None else 0.0
        until = max(until, now + default_cooldown, requested_until)
    elif outcome == "clean":
        if now >= until:
            streak += 1
            try:
                threshold = max(1, int(os.getenv("HIVE_PROVIDER_SLOT_CLEAN_COMPLETIONS", "5")))
            except ValueError:
                threshold = 5
            if streak >= threshold:
                value = min(ceilings()[provider], value + 1)
                streak = 0
    else:
        streak = 0
    await tx.execute(
        "UPDATE provider_slot_learning SET learned_cap=?, clean_streak=?, cooling_until=? WHERE provider=?",
        (value, streak, until, provider),
    )
    return {"accepted": True, "duplicate": False, "learned_cap": value,
            "cooling_until": until if until > now else None}


async def observe(tx, provider, now, count, cooling_until=0):
    await tx.execute(
        "DELETE FROM provider_slot_activity WHERE provider=? AND observed_at<? AND cooling_until<=?",
        (provider, now - 3600, now),
    )
    await tx.execute(
        "INSERT INTO provider_slot_activity (provider, observed_at, in_flight, cooling_until) VALUES (?,?,?,?)",
        (provider, now, count, cooling_until),
    )


async def summaries(tx):
    now = time.time()
    holders = await live_holders(tx, now)
    result = {}
    for provider, cap in caps().items():
        learned_cap, clean_streak, learned_cooling = await learned(tx, provider, now)
        effective = min(cap, learned_cap)
        count = len(holders[provider])
        peak, until = await activity(tx, provider, now)
        until = max(until, learned_cooling)
        result[provider] = dict(
            provider=provider, family=FAMILIES.get(provider), cap=effective, configured_cap=cap, learned_cap=learned_cap,
            clean_streak=clean_streak, ceiling=ceilings()[provider], held=count, in_flight=count,
            free=max(0, effective - count), holders=holders[provider],
            cooling=until > now, cooling_until=until if until > now else None,
            max_in_flight_last_hour=max(count, peak),
        )
    return result


async def cool(repo, tx, lease_id, actor):
    await repo.lock_provider_slots(tx)
    now = time.time()
    async with tx.execute(
        "SELECT provider FROM provider_slot_leases WHERE id=? AND actor=? "
        "AND released_at IS NULL AND expires_at>?", (lease_id, actor, now),
    ) as cur:
        row = await cur.fetchone()
    if not row or row[0] != "alibaba-plan":
        return None
    try:
        seconds = max(1, int(os.getenv("HIVE_ALIBABA_PLAN_COOLDOWN_SECONDS", "300")))
    except ValueError:
        seconds = 300
    until = now + seconds
    await observe(tx, row[0], now, len((await live_holders(tx, now))[row[0]]), until)
    return dict(cooling_until=until)


async def end_job_reservation(tx, provider, job_id, actor, now):
    """Retire the claim reservation while retaining its provenance marker."""
    async with tx.execute(
        "SELECT claimed_at, claim_lease_expires_at FROM jobs WHERE id=? AND claimed_by=? "
        "AND status IN ('claimed','running')", (job_id, actor),
    ) as cur:
        claim = await cur.fetchone()
    if not claim or claim[0] is None or (claim[1] is not None and float(claim[1]) <= now):
        return False
    previous = await find(tx, "provider=? AND holder=? AND actor IS NULL", (provider, job_id))
    if not previous and await find(tx, "provider=? AND holder=? AND actor IS NOT NULL", (provider, job_id)):
        # The unique provider/holder key is occupied by an independent lease.
        return False
    if not previous or previous[5] != claim[0]:
        await save(
            tx, provider=provider, holder=job_id, kind="hive_job", host=job_host(actor),
            job_id=job_id, now=claim[0], expires=claim[1] or now, actor=None, previous=previous,
        )
    await tx.execute(
        "UPDATE provider_slot_leases SET released_at=? WHERE provider=? AND holder=? "
        "AND actor IS NULL AND released_at IS NULL AND acquired_at=?",
        (now, provider, job_id, claim[0]),
    )
    return True


async def find(tx, where, args):
    async with tx.execute(
        "SELECT id, actor, expires_at, released_at, provider, acquired_at FROM provider_slot_leases WHERE " + where, args
    ) as cur:
        return await cur.fetchone()


async def save(tx, *, provider, holder, kind, host, job_id, now, expires, actor, previous):
    lease_id = str(uuid.uuid4())
    values = (lease_id, kind, host, job_id, now, expires, now, actor, provider, holder)
    if previous:
        await tx.execute(
            "UPDATE provider_slot_leases SET id=?, holder_kind=?, host=?, job_id=?, acquired_at=?, "
            "expires_at=?, renewed_at=?, actor=?, released_at=NULL WHERE provider=? AND holder=?",
            values,
        )
    else:
        await tx.execute(
            "INSERT INTO provider_slot_leases "
            "(id, holder_kind, host, job_id, acquired_at, expires_at, renewed_at, actor, provider, holder) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)",
            values,
        )
    return lease_id


async def acquire(repo, tx, *, provider, holder, holder_kind, host, ttl_s, job_id, actor):
    await repo.lock_provider_slots(tx)
    now = time.time()
    expires = now + ttl_s
    cap = await effective_cap(tx, provider, now)
    _, until = await activity(tx, provider, now)
    if provider == "alibaba-plan" and os.getenv("HIVE_PLAN_LANE_LEGACY_HOSTS") == "1":
        from hive.bus import plan_lane

        configured_host = plan_lane.settings()[0]
        state = await repo.plan_lane_read(tx) or {}
        actor_host = job_host(actor)
        if actor_host != (state.get("host") or configured_host).lower():
            return False, dict(provider=provider, cap=cap, held=len((await live_holders(tx, now))[provider]),
                               retry_after_s=1)
    if (
        provider == "alibaba-plan" and job_id and holder_kind == "hive_job"
        and (holder == job_id or not await end_job_reservation(tx, provider, job_id, actor, now))
    ):
        return False, dict(provider=provider, cap=cap, held=len((await live_holders(tx, now))[provider]),
                           retry_after_s=1)
    previous = await find(tx, "provider=? AND holder=?", (provider, holder))
    if (provider != "alibaba-plan" and previous and previous[1] == actor
            and previous[3] is None and float(previous[2]) > now):
        await tx.execute(
            "UPDATE provider_slot_leases SET expires_at=?, renewed_at=? WHERE id=?",
            (expires, now, previous[0]),
        )
        return True, dict(lease_id=previous[0], expires_at=expires)
    holders = (await live_holders(tx, now))[provider]
    if until > now:
        return False, dict(provider=provider, cap=cap, held=len(holders), cooling=True,
                           retry_after_s=max(1, math.ceil(until - now)))
    matching = [row for row in holders if row["holder"] == holder]
    if matching or len(holders) >= cap or (previous and previous[1] is None):
        # If the cap was lowered, enough leases must end to leave one free.
        expiries = sorted(row["expires_in"] for row in holders if row["expires_in"] is not None)
        needed = max(0, len(holders) - cap)
        wait = expiries[needed] if needed < len(expiries) else 1
        if matching:
            wait = max(wait, matching[0]["expires_in"] or 1)
        return False, dict(provider=provider, cap=cap, held=len(holders), retry_after_s=max(1, math.ceil(wait)))
    lease_id = await save(
        tx,
        provider=provider,
        holder=holder,
        kind=holder_kind,
        host=host,
        job_id=job_id,
        now=now,
        expires=expires,
        actor=actor,
        previous=previous,
    )
    await observe(tx, provider, now, len(holders) + 1)
    return True, dict(lease_id=lease_id, expires_at=expires)


async def change(repo, tx, lease_id, actor, *, ttl_s=None):
    await repo.lock_provider_slots(tx)
    now = time.time()
    row = await find(tx, "id=? AND actor=?", (lease_id, actor))
    if row is None:
        return None
    if ttl_s is None:
        if row[3] is None:
            if row[2] > now:
                await observe(tx, row[4], now, len((await live_holders(tx, now))[row[4]]))
            await tx.execute("UPDATE provider_slot_leases SET released_at=? WHERE id=?", (now, lease_id))
        return dict(lease_id=lease_id, released=True)
    if row[3] is not None or float(row[2]) <= now:
        return None
    expires = now + ttl_s
    await observe(tx, row[4], now, len((await live_holders(tx, now))[row[4]]))
    await tx.execute("UPDATE provider_slot_leases SET expires_at=?, renewed_at=? WHERE id=?", (expires, now, lease_id))
    return dict(lease_id=lease_id, expires_at=expires)


async def job_slot_available(repo, tx, provider, job_id):
    await repo.lock_provider_slots(tx)
    now = time.time()
    _, until = await activity(tx, provider, now)
    if until > now:
        return False
    holders = (await live_holders(tx, now))[provider]
    return len(holders) < await effective_cap(tx, provider, now) and all(row["holder"] != job_id for row in holders)


async def record_job_claim(tx, provider, job_id, agent_urn, now, expires):
    await tx.execute(
        "UPDATE provider_slot_leases SET released_at=? WHERE holder=? AND actor IS NULL AND released_at IS NULL",
        (now, job_id),
    )
    previous = await find(tx, "provider=? AND holder=?", (provider, job_id))
    await save(
        tx,
        provider=provider,
        holder=job_id,
        kind="hive_job",
        host=job_host(agent_urn),
        job_id=job_id,
        now=now,
        expires=expires,
        actor=None,
        previous=previous,
    )

    await observe(tx, provider, now, len((await live_holders(tx, now))[provider]))


async def reconcile_job_route(repo, tx, job_id, model, provider, now):
    """Move a claim without admission; caller holds the provider-slot lock."""
    async with tx.execute(
        "SELECT claimed_by, COALESCE(claimed_at, started_at, ?), claim_lease_expires_at FROM jobs WHERE id=?",
        (now, job_id),
    ) as cur:
        job = await cur.fetchone()
    async with tx.execute(
        "SELECT provider FROM provider_slot_leases WHERE holder=? AND actor IS NULL AND released_at IS NULL",
        (job_id,),
    ) as cur:
        leases = await cur.fetchall()
    account = claim_provider(model, provider)
    if len(leases) == 1 and leases[0][0] == account and account in caps():
        return
    if not leases and not account:
        return
    await tx.execute(
        "UPDATE provider_slot_leases SET released_at=? WHERE holder=? AND actor IS NULL AND released_at IS NULL",
        (now, job_id),
    )
    if account and job:
        previous = await find(tx, "provider=? AND holder=?", (account, job_id))
        await save(tx, provider=account, holder=job_id, kind="hive_job", host=job_host(job[0]),
                   job_id=job_id, now=job[1], expires=job[2], actor=None, previous=previous)


async def can_renew_job(repo, tx, job_id, model, provider):
    """Serialize capped renewals against admission once a lease may expire."""
    if not claim_provider(model, provider):
        async with tx.execute(
            "SELECT s.id FROM jobs j JOIN provider_slot_leases s ON s.holder=j.id "
            "AND s.acquired_at=j.claimed_at AND s.actor IS NULL AND s.released_at IS NULL WHERE j.id=?",
            (job_id,),
        ) as cur:
            if await cur.fetchone() is None:
                return True
    await repo.lock_provider_slots(tx)
    async with tx.execute("SELECT claim_lease_expires_at FROM jobs WHERE id=?", (job_id,)) as cur:
        row = await cur.fetchone()
    return row is not None and (row[0] is None or float(row[0]) > time.time())


async def sync_job_patch(tx, job_id, now, *, expires=None):
    # Status projections also follow bulk requeues, deletes and expiry directly,
    # so capacity is released even when the transition bypasses the jobs PATCH.
    if expires is None:
        await tx.execute(
            "UPDATE provider_slot_leases SET released_at=? WHERE holder=? AND actor IS NULL AND released_at IS NULL",
            (now, job_id),
        )
    else:
        await tx.execute(
            "UPDATE provider_slot_leases SET expires_at=?, renewed_at=? "
            "WHERE holder=? AND actor IS NULL AND released_at IS NULL",
            (expires, now, job_id),
        )
