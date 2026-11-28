"""Serialize admission of review children for an immutable delivery on the bus.

HIVE_REVIEW_REPROBE_MAX_PER_TICK defaults to 8. Set it to 0 to pause
background probes and retries while allowing initial synchronous preflight.
HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK defaults to 2 within that total.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import subprocess
import time

from hive.cp.heads import judged_head
from hive.review_queue import _result_dict
from hive.review_verdict import child_verdict

INFRA_FAILURES = {"reviewer_unavailable", "review_ttl_expired"}
VERDICTS = {"approve", "request_changes", "request-changes", "comment", "blocked"}
EXHAUSTED = "review_unavailable_exhausted"
GATE_STATES = {
    "pending",
    "facts_unavailable",
    "facts_unavailable_exhausted",
    "branch_missing",
    "base_missing",
    "needs_rebase",
    "head_moved",
    "head_unresolved",
    "too_large",
    "empty_diff",
    "invalid_ref",
    "protected_head",
    "invalid_base",
    "invalid_review_config",
    "base_mismatch",
}
NO_GATE = object()
KEY = "project=? AND repo=? AND head_branch=? AND head_sha=?"


def failure_reason(payload):
    result = _result_dict(payload)
    if (child_verdict(result) or {}).get("verdict") in VERDICTS:
        return None
    closure = _result_dict(result.get("closure_evidence"))
    reasons = (
        result.get("failure_reason"),
        result.get("close_reason"),
        _result_dict(result.get("close_reason")).get("reason"),
        closure.get("close_reason"),
    )
    return next((reason for reason in reasons if isinstance(reason, str) and reason in INFRA_FAILURES), None)


async def remember_failure(tx, child_id, attempt, payload, *, observed_at=None):
    reason = failure_reason(payload)
    if supported(tx) and enabled() and reason:
        await tx.execute(
            "INSERT INTO review_intent_failures(child_id,attempt,reason,observed_at) VALUES(?,?,?,?) "
            "ON CONFLICT(child_id,attempt) DO NOTHING",
            (child_id, attempt, reason, observed_at or time.time()),
        )


async def infrastructure_failures(tx, key):
    children = "SELECT child_id FROM review_intent_children WHERE " + KEY
    async with tx.execute(
        "SELECT id,COALESCE(retry_count,0)+1,result,ended_at FROM jobs WHERE id IN (" + children + ") "
        "AND LOWER(kind) LIKE 'review:%' "
        "AND status IN ('done','failed','dead-letter','needs-review') "
        "UNION ALL SELECT h.job_id,h.attempt,h.payload,h.archived_at FROM job_result_history h "
        "JOIN jobs j ON j.id=h.job_id WHERE h.job_id IN (" + children + ") AND LOWER(j.kind) LIKE 'review:%' "
        "AND j.status<>'cancelled' AND h.prior_status IN ('done','failed','dead-letter','needs-review')",
        (*key, *key),
    ) as cursor:
        payloads = await cursor.fetchall()
    for child, attempt, payload, observed_at in payloads:
        await remember_failure(tx, child, attempt, payload, observed_at=observed_at)
    now = time.time()
    # Legacy ledger entries had no timestamp.
    await tx.execute("UPDATE review_intent_failures SET observed_at=? WHERE observed_at=0 AND child_id IN (" + children + ")", (now, *key))
    async with tx.execute(
        "SELECT COUNT(CASE WHEN f.reason<>'review_ttl_expired' THEN 1 END) + "
        "COALESCE(MAX(CASE WHEN f.reason='review_ttl_expired' THEN 1 ELSE 0 END),0) "
        "FROM review_intent_failures f JOIN jobs j ON j.id=f.child_id WHERE f.child_id IN (" + children + ") "
        "AND LOWER(j.kind) LIKE 'review:%' AND j.status<>'cancelled' AND f.observed_at>=? "
        "AND f.reason IN ('reviewer_unavailable','review_ttl_expired') "
        "AND NOT EXISTS (SELECT 1 FROM job_result_history h WHERE h.job_id=f.child_id "
        "AND h.attempt=f.attempt AND h.prior_status='cancelled') "
        "AND NOT EXISTS (SELECT 1 FROM review_intent_children v WHERE v.child_id=f.child_id AND v.verdict_json IS NOT NULL)",
        (*key, now - infra_window()),
    ) as cursor:
        return (await cursor.fetchone())[0]


def infra_window():
    try:
        return max(1, int(os.environ.get("HIVE_REVIEW_INFRA_WINDOW_S", "21600")))
    except ValueError:
        return 21600


def budget():
    try:
        return max(1, int(os.environ.get("HIVE_REVIEW_INFRA_RETRY_MAX", "3")))
    except ValueError:
        return 3


# Fact-dependent terminal gates: the underlying facts (base branch pushed, head
# branch pushed, lane roster, mirror availability, and the lane-target
# configuration that admits a base) can change after the gate closed, so they
# re-probe on a slow budgeted cadence instead of stranding the parent forever.
# invalid_base is here too: review_preflight accepts a base against the lane
# targets/aliases read from merge_lanes at run time, so a refusal recorded under
# an older configuration must be re-measured and can open. Other terminals
# (invalid_ref, protected_head, empty_diff, ...) depend only on names and are
# stable. probe_after semantics: 0 = legacy row never scheduled (due now,
# bootstrap once), >0 = next scheduled re-probe (slowed past the attempt budget),
# and hourly after the budget runs out.
REF_GATE_STATES = ("base_missing", "branch_missing", "head_moved")
NAME_GATE_STATES = {"invalid_ref"}
GATE_REPROBE_STATES = (*REF_GATE_STATES, "facts_unavailable_exhausted", "invalid_base")
FORCED_REPROBE_INTERVAL = 10
DEFAULT_REPROBE_MAX_PER_TICK = 8
DEFAULT_LEGACY_CATCHUP_MAX_PER_TICK = 2
MAX_PROBES_PER_TICK = 2**31 - 1


def _tick_limit(name, default):
    raw = os.environ.get(name, "")
    if not re.fullmatch(r"0|[1-9][0-9]{0,9}", raw):
        return default
    value = int(raw)
    return value if value <= MAX_PROBES_PER_TICK else default


def _reprobe_tick_limit():
    return _tick_limit("HIVE_REVIEW_REPROBE_MAX_PER_TICK", DEFAULT_REPROBE_MAX_PER_TICK)


def _reprobe_interval():
    try:
        return max(60, int(os.environ.get("HIVE_REVIEW_GATE_REPROBE_S", "900")))
    except ValueError:
        return 900


def _reprobe_max():
    try:
        return max(1, int(os.environ.get("HIVE_REVIEW_GATE_REPROBE_MAX", "96")))
    except ValueError:
        return 96


def _due_condition(now):
    states = ",".join("?" for _ in GATE_REPROBE_STATES)
    return (
        "(gate_state IN ('pending','facts_unavailable') AND probe_after<=?) "
        f"OR (gate_state IN ({states}) AND ((probe_after>=0 AND probe_after<=?) OR probe_after=-1))",
        (now, *GATE_REPROBE_STATES, now),
    )


def enabled():
    return os.environ.get("HIVE_REVIEW_INTENTS", "1").lower() not in {"0", "false", "off", "no"}


def identity(project, repo, branch, head):
    if not enabled() or not repo or not branch or not re.fullmatch(r"[0-9a-fA-F]{40}", str(head or "")):
        return None
    return (project or repo, repo, branch, head.lower())


def supported(tx):
    return getattr(getattr(tx, "_repo", None), "review_intents_supported", False)


def stranded_delivery(result):
    return (
        _result_dict(result.get("finalizer")).get("status") == "skipped_codex_delivery"
        and _result_dict(result.get("codex_delivery")).get("delivered") is False
    )


async def delivery_head(project, repo, branch, result, recorded=None):
    from hive.bus.domain.review_preflight import branch_tip

    if not enabled() or not repo or not branch:
        return None
    if not stranded_delivery(result):
        key = identity(project, repo, branch, recorded or judged_head(result))
        if key:
            return key[3]
    return await asyncio.to_thread(branch_tip, repo, branch)


async def request_identity(tx, req):
    """Use an explicit full pin, a matching delivery, or the catalogued Git tip."""
    project = req.project
    branch, pin = requested_delivery(req.kind, req.repo, req.head_branch, req.base_branch, req.description)
    head = req.review_head_sha or pin
    result = {}
    if req.parent_job_id and (not identity(project, req.repo, branch, head) or not project):
        async with tx.execute(
            "SELECT project,repo,head_branch,result FROM jobs WHERE id=?", (req.parent_job_id,)
        ) as cursor:
            parent = await cursor.fetchone()
        if parent and parent[1] == req.repo and parent[2] == branch:
            project = project or parent[0]
            result = _result_dict(parent[3])
    key = identity(project, req.repo, branch, head)
    if key:
        return key
    if not supported(tx) or not req.kind.lower().startswith("review:"):
        return identity(project, req.repo, branch, head or judged_head(result))
    resolved = await delivery_head(project, req.repo, branch, result)
    if head and (not resolved or not resolved.startswith(head.lower())):
        return None
    return identity(project, req.repo, branch, resolved)


async def review_base(tx, parent_id, repo, branch, base):
    """Follow same-branch authoring rounds to the original comparison base."""
    if not branch or base != branch:
        return base
    seen = set()
    while parent_id and parent_id not in seen:
        seen.add(parent_id)
        async with tx.execute(
            "SELECT kind,repo,head_branch,base_branch,parent_job_id FROM jobs WHERE id=?", (parent_id,)
        ) as cursor:
            row = await cursor.fetchone()
        if not row or tuple(row[1:3]) != (repo, branch) or not str(row[0] or "").lower().startswith(("build:", "fix:")):
            break
        if row[3] != branch:
            return row[3]
        parent_id = row[4]
    return base


def requested_pin(kind, description):
    if kind.lower().startswith("verify:"):
        from hive.cp.verify_ledger import requested_head

        return requested_head({"description": description})
    match = re.search(r"\bat HEAD ([0-9a-f]{4,64})\b", description or "", re.I)
    return match.group(1).lower() if match else ""


def requested_delivery(kind, repo, branch, base, description):
    # Doctor verify jobs clone the delivery through base_branch. Their actual
    # source branch and pinned commit are in the machine-readable first line.
    if kind.lower().startswith("verify:") and not branch and (description or "").startswith("VERIFY_SPEC "):
        spec = _result_dict(description.splitlines()[0].removeprefix("VERIFY_SPEC "))
        if spec.get("repo") == repo and spec.get("head_branch") == base:
            return base, str(spec.get("tip") or "").lower()
    return branch, requested_pin(kind, description)


async def insert_child(tx, key, child_id):
    # SQLite and PostgreSQL are the intent-enabled backends.
    async with tx.execute(
        "INSERT INTO review_intent_children(child_id,project,repo,head_branch,head_sha) VALUES(?,?,?,?,?) "
        "ON CONFLICT(child_id) DO NOTHING",
        (child_id, *key),
    ) as cursor:
        return cursor.rowcount == 1


async def lock_intent(tx, key):
    # Acquiring the write lock precedes both adoption and selection. Another
    # creator cannot observe a partially adopted intent on either backend.
    async with tx.execute(
        "INSERT INTO review_intents(project,repo,head_branch,head_sha) VALUES(?,?,?,?) "
        "ON CONFLICT(project,repo,head_branch,head_sha) DO NOTHING",
        key,
    ) as cursor:
        inserted = cursor.rowcount == 1
    if not inserted:
        await tx.execute(
            "UPDATE review_intents SET child_id=CASE WHEN EXISTS ("
            "SELECT 1 FROM jobs j WHERE j.id=review_intents.child_id "
            "AND j.status IN ('queued','offered','claimed','running')) THEN child_id ELSE COALESCE(("
            "SELECT j.id FROM review_intent_children c JOIN jobs j ON j.id=c.child_id "
            "WHERE c.project=? AND c.repo=? AND c.head_branch=? AND c.head_sha=? "
            "AND LOWER(j.kind) LIKE 'review:%' AND j.status IN ('queued','offered','claimed','running') "
            "ORDER BY j.started_at,j.id LIMIT 1),child_id) END WHERE " + KEY,
            (*key, *key),
        )
        return
    project, repo, branch, head = key
    async with tx.execute(
        "SELECT id,description,kind,head_branch,base_branch,status FROM jobs WHERE repo=? AND "
        "(head_branch=? OR (head_branch IS NULL AND base_branch=? AND LOWER(kind) LIKE 'verify:%')) "
        "AND COALESCE(NULLIF(project,''),repo)=? AND (LOWER(kind) LIKE 'review:%' OR LOWER(kind) LIKE 'verify:%') "
        "ORDER BY started_at,id",
        (repo, branch, branch, project),
    ) as cursor:
        rows = await cursor.fetchall()
    reviews = []
    first_live = None
    for job_id, description, kind, stored_branch, base, status in rows:
        source, pin = requested_delivery(kind, repo, stored_branch, base, description)
        if source != branch or pin != head:
            continue
        if await insert_child(tx, key, job_id) and kind.lower().startswith("review:"):
            reviews.append(job_id)
            if first_live is None and status in {"queued", "offered", "claimed", "running"}:
                first_live = job_id
    if reviews:
        await tx.execute(
            "UPDATE review_intents SET child_id=?,reviews_created=? WHERE " + KEY,
            (first_live or reviews[-1], len(reviews), *key),
        )


async def reserve(tx, key, child_id, *, requeue=False, verification=False, base=NO_GATE, source_missing_at=None):
    """Reserve a child or return the live sibling ID or terminal disposition."""
    if key is None or not supported(tx):
        return None
    await lock_intent(tx, key)
    async with tx.execute(
        "SELECT j.id FROM review_intent_children i JOIN jobs j ON j.id=i.child_id "
        "WHERE i.project=? AND i.repo=? AND i.head_branch=? AND i.head_sha=? "
        "AND LOWER(j.kind) LIKE ? AND j.status IN ('queued','offered','claimed','running')",
        (*key, "verify:%" if verification else "review:%"),
    ) as cursor:
        live = await cursor.fetchone()
    if live:
        return live[0]
    # An older unpinned child could already be reviewing this head. Wait for
    # it to settle without attributing its verdict or failures to this commit.
    async with tx.execute(
        "SELECT j.id,j.kind,j.description,j.result,j.head_branch,j.base_branch FROM jobs j "
        "LEFT JOIN review_intent_children c ON c.child_id=j.id WHERE j.repo=? "
        "AND (j.head_branch=? OR (j.head_branch IS NULL AND j.base_branch=? AND LOWER(j.kind) LIKE 'verify:%')) "
        "AND COALESCE(NULLIF(j.project,''),j.repo)=? AND c.child_id IS NULL "
        "AND LOWER(j.kind) LIKE ? AND j.status IN ('queued','offered','claimed','running')",
        (key[1], key[2], key[2], key[0], "verify:%" if verification else "review:%"),
    ) as cursor:
        legacy = await cursor.fetchall()
    for job_id, kind, description, result, branch, base_branch in legacy:
        source, pin = requested_delivery(kind, key[1], branch, base_branch, description)
        if source == key[2] and (pin or judged_head(_result_dict(result)).lower()) == key[3]:
            return job_id
    if not verification and await infrastructure_failures(tx, key) >= budget():
        await tx.execute("UPDATE review_intents SET terminal_reason=? WHERE " + KEY, (EXHAUSTED, *key))
        return EXHAUSTED
    if not verification:
        await tx.execute("UPDATE review_intents SET terminal_reason=NULL WHERE " + KEY + " AND terminal_reason=?", (*key, EXHAUSTED))
    if not verification and base is not NO_GATE:
        refusal = await request_gate(tx, key, base, source_missing_at=source_missing_at)
        if refusal:
            return refusal
    if requeue:
        return None
    if not await insert_child(tx, key, child_id) or verification:
        return None
    await tx.execute(
        "UPDATE review_intents SET terminal_reason=NULL, child_id=?, reviews_created=reviews_created+1 WHERE " + KEY,
        (child_id, *key),
    )
    return None


async def stats(tx):
    async with tx.execute(
        "SELECT COALESCE(i.terminal_reason, NULLIF(i.gate_state,'ready'),CASE WHEN c.verdict_json IS NOT NULL THEN 'reviewed' ELSE j.status END,'waiting'), i.reviews_created, COUNT(*) FROM review_intents i "
        "LEFT JOIN jobs j ON j.id=i.child_id LEFT JOIN review_intent_children c ON c.child_id=i.child_id "
        "GROUP BY i.terminal_reason,i.gate_state,CASE WHEN c.verdict_json IS NOT NULL THEN 'reviewed' ELSE j.status END,i.reviews_created"
    ) as cursor:
        rows = await cursor.fetchall()
    states = {}
    distribution = {}
    for state, count, intents in rows:
        states[state] = states.get(state, 0) + intents
        distribution[count] = distribution.get(count, 0) + intents
    return {"by_state": states, "reviews_created_distribution": distribution}


async def child_identity(tx, child_id):
    if not enabled() or not supported(tx):
        return None
    async with tx.execute(
        "SELECT c.project,c.repo,c.head_branch,c.head_sha,j.kind,j.description,j.project,j.repo,j.head_branch,"
        "j.base_branch FROM jobs j LEFT JOIN review_intent_children c ON j.id=c.child_id WHERE j.id=? "
        "AND (LOWER(j.kind) LIKE 'review:%' OR LOWER(j.kind) LIKE 'verify:%')",
        (child_id,),
    ) as cursor:
        row = await cursor.fetchone()
    if not row:
        return None
    source, pin = requested_delivery(row[4], row[7], row[8], row[9], row[5])
    key = tuple(row[:4]) if row[3] else identity(row[6], row[7], source, pin)
    return key, row[4], row[7], source, row[9]


async def observe_failure(tx, child_id, attempt, payload):
    child = await child_identity(tx, child_id)
    if not child or not child[0]:
        return
    key = child[0]
    verdict = child_verdict(_result_dict(payload)) or {}
    if child[1].lower().startswith("review:") and verdict.get("verdict") in VERDICTS:
        await tx.execute(
            "UPDATE review_intent_children SET verdict_json=? WHERE child_id=? AND head_sha=?",
            (json.dumps(verdict, sort_keys=True), child_id, key[3]),
        )
        await tx.execute("UPDATE review_intents SET terminal_reason=NULL WHERE " + KEY, key)
        return
    if not failure_reason(payload) or not child[1].lower().startswith("review:"):
        return
    await lock_intent(tx, key)
    await remember_failure(tx, child_id, attempt, payload)
    if await infrastructure_failures(tx, key) < budget():
        return
    await tx.execute("UPDATE review_intents SET terminal_reason=? WHERE " + KEY, (EXHAUSTED, *key))
    evidence = await disposition(tx, key, EXHAUSTED)
    async with tx.execute(
        "SELECT parent_id FROM review_intent_parents WHERE " + KEY + " UNION SELECT parent_job_id FROM jobs WHERE id=?",
        (*key, child_id),
    ) as cursor:
        parents = await cursor.fetchall()
    for (parent_id,) in parents:
        await record_parent(tx, key, parent_id, evidence)


async def requeue_refusal(tx, child_id):
    child = await child_identity(tx, child_id)
    if not child:
        return None
    key, kind, repo, branch, base = child
    if key is None and repo and branch:
        return "head_unresolved"
    refusal = await reserve(tx, key, child_id, requeue=True, verification=kind.lower().startswith("verify:"), base=base)
    if refusal in GATE_STATES or refusal == EXHAUSTED:
        async with tx.execute("SELECT parent_job_id FROM jobs WHERE id=?", (child_id,)) as cursor:
            parent = await cursor.fetchone()
        if parent:
            await record_parent(tx, key, parent[0], await disposition(tx, key, refusal))
    return refusal


async def bind_parent(tx, key, parent_id, *, resume=False):
    if key and parent_id and supported(tx):
        await tx.execute(
            "INSERT INTO review_intent_parents(parent_id,project,repo,head_branch,head_sha,resume_dispatch) "
            "VALUES(?,?,?,?,?,?) ON CONFLICT(parent_id,project,repo,head_branch,head_sha) DO UPDATE SET "
            "resume_dispatch=CASE WHEN excluded.resume_dispatch=1 THEN 1 ELSE review_intent_parents.resume_dispatch END",
            (parent_id, *key, int(resume)),
        )


async def record_parent(tx, key, parent_id, evidence):
    if not parent_id:
        return
    async with tx.execute("SELECT status,result,repo,head_branch FROM jobs WHERE id=?", (parent_id,)) as cursor:
        parent = await cursor.fetchone()
    if not parent or parent[2:] != tuple(key[1:3]):
        return
    result = _result_dict(parent[1])
    parent_head = result.get("delivered_head") or result.get("head_sha")
    if parent_head != key[3] or result.get("review_intent") == evidence:
        return
    await tx._repo.patch_job_result_cas(
        tx,
        parent_id,
        sets={"result": json.dumps({**result, "review_intent": evidence})},
        expected_status=parent[0],
        expected_result=parent[1],
    )


async def disposition(tx, key, reason):
    async with tx.execute("SELECT gate_evidence FROM review_intents WHERE " + KEY, key) as cursor:
        row = await cursor.fetchone()
    evidence = _result_dict(row[0]) if row else {}
    if reason in NAME_GATE_STATES or reason == "invalid_base":
        from hive.bus.domain.review_preflight import ACCEPTED_BASES

        evidence = {**evidence, "accepted_bases": ACCEPTED_BASES}
    if reason == EXHAUSTED:
        evidence = {"budget": budget(), "infra_failures": await infrastructure_failures(tx, key)}
    return {**evidence, "reason": reason, "head_sha": key[3]}


def _preflight_enabled():
    return os.environ.get("HIVE_REVIEW_PREFLIGHT", "1").lower() not in {"0", "false", "off", "no"}


async def request_gate(tx, key, base, *, source_missing_at=None):
    if not _preflight_enabled():
        return None
    base = base or None
    await tx.execute(
        "UPDATE review_intents SET gate_state='pending', gate_base=? WHERE " + KEY + " AND gate_state IS NULL",
        (base, *key),
    )
    async with tx.execute("SELECT gate_state,gate_base,gate_evidence FROM review_intents WHERE " + KEY, key) as cursor:
        state, recorded_base, raw_evidence = await cursor.fetchone()
    evidence = _result_dict(raw_evidence)
    if state == "invalid_base" and "accepted_bases" not in evidence:
        from hive.bus.domain.review_preflight import is_stage_base

        # Reopen a refusal recorded before the stage base patterns expanded.
        if is_stage_base(recorded_base):
            state = "pending"
            await tx.execute(
                "UPDATE review_intents SET gate_state='pending',gate_evidence=NULL,probe_after=0 WHERE " + KEY,
                key,
            )
    if base != recorded_base:
        default = evidence.get("default_branch")
        if (base is None or recorded_base is None) and default is None and state in {"pending", "facts_unavailable"}:
            return state
        if not default or (base or default) != (recorded_base or default):
            throttle = (
                json.dumps({"forced_probe_at": evidence["forced_probe_at"]})
                if "forced_probe_at" in evidence else None
            )
            await tx.execute(
                "UPDATE review_intents SET gate_state='pending',gate_base=?,gate_evidence=?,probe_after=0 WHERE " + KEY,
                (base, throttle, *key),
            )
            return "pending"
    if state == "ready" and source_missing_at is not None:
        measured_at = evidence.get("probe_started_at")
        if not (type(measured_at) in (float, int) and measured_at > source_missing_at):
            # Legacy ready records have no timestamp. A report arriving during a Git probe
            # also requires a new observation, so compare the probe's start, not its finish.
            await tx.execute(
                "UPDATE review_intents SET gate_state='pending',gate_evidence=NULL,probe_after=0 WHERE " + KEY,
                key,
            )
            return "pending"
    return None if state == "ready" else state


async def prepare(repo, key, base):
    """Resolve a synchronous submission before it opens its child-insert transaction."""
    if key is None or not getattr(repo, "review_intents_supported", False):
        return
    async with repo.connection() as tx:
        await lock_intent(tx, key)
        state = await request_gate(tx, key, base)
        await tx.commit()
    if state in {"pending", "facts_unavailable"}:
        await probe(repo, key, initial=state == "pending")
    elif state in REF_GATE_STATES:
        await refresh_ref_gate(repo, key)


async def refresh_ref_gate(repo, key):
    from hive.bus.domain.review_preflight import branch_tip

    async with repo.connection() as tx:
        async with tx.execute(
            "SELECT gate_state,gate_base,gate_evidence,probe_after FROM review_intents WHERE " + KEY, key
        ) as cursor:
            row = await cursor.fetchone()
    if not row or row[0] not in REF_GATE_STATES:
        return
    state, base, raw_evidence, probe_after = row
    evidence = _result_dict(raw_evidence)
    now = time.time()
    if now < evidence.get("forced_probe_at", float("-inf")) + FORCED_REPROBE_INTERVAL:
        return
    if probe_after == evidence.get("probe_lease") and probe_after > now:
        return
    repo_name, branch = key[1:3]
    tip = await asyncio.to_thread(branch_tip, repo_name, branch)
    changed = tip and tip != evidence.get("observed_head")
    if not changed and state == "base_missing":
        base_branch = evidence.get("base_branch") or base or evidence.get("default_branch")
        changed = await asyncio.to_thread(branch_tip, repo_name, base_branch)
    if changed:
        # Claim against the snapshot checked above. A scheduled or concurrent
        # probe that acquired the row in the meantime changes probe_after.
        await probe(repo, key, forced=(state, base, probe_after, raw_evidence))


async def probe(repo, key, *, initial=False, forced=None):
    """Lease one probe. Git runs outside all database transactions."""
    from hive.bus.domain.review_preflight import ACCEPTED_BASES, measure

    now = time.time()
    lease = now + 300
    if forced is not None:
        condition = (
            "gate_state=? AND COALESCE(gate_base,'')=COALESCE(?,'') AND probe_after=? "
            "AND COALESCE(gate_evidence,'')=COALESCE(?,'')"
        )
        condition_params = forced
    elif _reprobe_tick_limit():
        condition, condition_params = _due_condition(now)
    elif initial:
        condition, condition_params = "gate_state='pending' AND probe_after<=?", (now,)
    else:
        return
    async with repo.connection() as tx:
        async with tx.execute(
            "UPDATE review_intents SET probe_after=? WHERE "
            + KEY
            + " AND ("
            + condition
            + ")",
            (lease, *key, *condition_params),
        ) as cursor:
            acquired = cursor.rowcount == 1
        if not acquired:
            return
        async with tx.execute(
            "SELECT gate_base,gate_evidence,gate_state FROM review_intents WHERE " + KEY, key
        ) as cursor:
            base, previous_evidence, state = await cursor.fetchone()
        previous = _result_dict(previous_evidence)
        if forced is not None:
            previous["forced_probe_at"] = now
        if state in (*REF_GATE_STATES, "invalid_base"):
            await tx.execute(
                "UPDATE review_intents SET gate_evidence=? WHERE " + KEY,
                (json.dumps({**previous, "probe_lease": lease}), *key),
            )
        async with tx.execute(
            "SELECT target,targets_json,aliases_json FROM merge_lanes WHERE name=? OR repo=?",
            (key[1], key[1]),
        ) as cursor:
            lanes = await cursor.fetchall()
        await tx.commit()
    try:
        if not lanes:
            from hive.cp.lifecycle_view import read_lanes
            from hive.cp.store import cp_connection

            async with cp_connection() as conn:
                roster = await read_lanes(conn)
            lanes = [
                (lane.target, json.dumps(lane.targets), json.dumps(lane.aliases))
                for lane in roster.values()
                if key[1] in {lane.repo, lane.name}
            ]
        evidence = await asyncio.to_thread(measure, key[1], key[2], key[3], base, lanes)
    except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
        evidence = {"state": "facts_unavailable", "probe_error": type(exc).__name__}
    evidence = {"head_sha": key[3], "base_branch": base, **evidence, "probe_started_at": now}
    if "forced_probe_at" in previous:
        evidence["forced_probe_at"] = previous["forced_probe_at"]
    if evidence["state"] == "facts_unavailable":
        attempts = previous.get("probe_attempts", 0) + 1
        retry_budget = budget()
        evidence.update(probe_attempts=attempts, budget=retry_budget)
        if attempts >= retry_budget:
            evidence["state"] = "facts_unavailable_exhausted"
    retry = evidence["state"] == "facts_unavailable"
    if evidence["state"] in GATE_REPROBE_STATES:
        attempts = previous.get("reprobe_attempts", 0) + 1
        evidence["reprobe_attempts"] = attempts
        next_probe = time.time() + (3600 if attempts >= _reprobe_max() else _reprobe_interval())
    elif evidence["state"] in NAME_GATE_STATES:
        evidence["accepted_bases"] = ACCEPTED_BASES
        next_probe = -1
    else:
        if retry and "reprobe_attempts" in previous:
            evidence["reprobe_attempts"] = previous["reprobe_attempts"]
        next_probe = time.time() + 60 if retry else 0
    async with repo.connection() as tx:
        async with tx.execute(
            "UPDATE review_intents SET gate_state=?,gate_evidence=?,probe_after=? WHERE " + KEY
            + " AND probe_after=? AND COALESCE(gate_base,'')=COALESCE(?,'')",
            (evidence["state"], json.dumps(evidence), next_probe, *key, lease, base),
        ) as cursor:
            if cursor.rowcount != 1:
                return
        if evidence["state"] != "ready":
            async with tx.execute("SELECT parent_id FROM review_intent_parents WHERE " + KEY, key) as cursor:
                parents = await cursor.fetchall()
            for (parent_id,) in parents:
                await record_parent(tx, key, parent_id, {**evidence, "reason": evidence["state"]})
        await tx.commit()


async def resume_dispatches(repo):
    from hive.bus.deps import emit_event
    from hive.bus.domain.review_dispatch import (
        dispatch_needs_review,
        judged_head_of_row,
        legacy_review_dispatch_enabled,
        read_verdict_reuse_inputs,
        run_after_commit,
    )

    if not legacy_review_dispatch_enabled():
        return
    if _reprobe_tick_limit() and _preflight_enabled():
        states = ",".join("?" for _ in REF_GATE_STATES)
        async with repo.connection() as tx:
            async with tx.execute(
                "SELECT i.project,i.repo,i.head_branch,i.head_sha FROM review_intents i "
                f"WHERE i.gate_state IN ({states}) AND EXISTS (SELECT 1 FROM review_intent_parents p "
                "WHERE p.resume_dispatch=1 AND p.project=i.project AND p.repo=i.repo "
                "AND p.head_branch=i.head_branch AND p.head_sha=i.head_sha) "
                "ORDER BY i.probe_after,i.project,i.repo,i.head_branch,i.head_sha LIMIT 32",
                REF_GATE_STATES,
            ) as cursor:
                waiting = await cursor.fetchall()
        for key in waiting:
            await refresh_ref_gate(repo, tuple(key))
    async with repo.connection() as tx:
        async with tx.execute(
            "SELECT p.parent_id,p.project,p.repo,p.head_branch,p.head_sha FROM review_intent_parents p "
            "JOIN review_intents i USING(project,repo,head_branch,head_sha) "
            "WHERE p.resume_dispatch=1 AND i.gate_state='ready' LIMIT 32"
        ) as cursor:
            parents = await cursor.fetchall()
    for parent_id, *key in parents:
        judged = await judged_head_of_row(parent_id)
        reuse_inputs = await read_verdict_reuse_inputs(repo, parent_id)
        reuse_writes = []
        async with repo.connection() as tx:
            async with tx.execute(
                "UPDATE review_intent_parents SET resume_dispatch=0 WHERE parent_id=? AND "
                + KEY
                + " AND resume_dispatch=1",
                (parent_id, *key),
            ) as cursor:
                owned = cursor.rowcount == 1
            if owned:
                # Re-read the current delivery through the original policy path.
                # A moved head creates its own pending intent.
                await dispatch_needs_review(
                    tx,
                    repo,
                    parent_id,
                    now=time.time(),
                    emit_event=emit_event,
                    judged_head=judged or None,
                    reuse_inputs=reuse_inputs,
                    after_commit=reuse_writes,
                )
            await tx.commit()
        await run_after_commit(reuse_writes)


async def due_keys(repo, now):
    limit = _reprobe_tick_limit()
    if not limit:
        return []
    legacy_limit = _tick_limit("HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK", DEFAULT_LEGACY_CATCHUP_MAX_PER_TICK)
    condition, params = _due_condition(now)
    legacy = "probe_after<=0 AND gate_state NOT IN ('pending','facts_unavailable')"
    select = "SELECT project,repo,head_branch,head_sha FROM review_intents WHERE (" + condition + ")"
    order = "probe_after,project,repo,head_branch,head_sha"
    async with repo.connection() as tx:
        # The Oracle and Db2 adapters translate a literal LIMIT to FETCH FIRST.
        async with tx.execute(
            select + " AND NOT (" + legacy + ") "
            "ORDER BY CASE WHEN gate_state IN ('pending','facts_unavailable') THEN 0 ELSE 1 END,"
            + order + f" LIMIT {limit}",
            params,
        ) as cursor:
            keys = [tuple(key) for key in await cursor.fetchall()]
        catchup = min(legacy_limit, limit - len(keys))
        if catchup:
            async with tx.execute(select + " AND " + legacy + " ORDER BY " + order + f" LIMIT {catchup}", params) as cursor:
                keys.extend(tuple(key) for key in await cursor.fetchall())
    return keys


async def probes(repo):
    while enabled():
        try:
            for key in await due_keys(repo, time.time()):
                await probe(repo, key)
            await resume_dispatches(repo)
        except Exception:
            logging.getLogger(__name__).exception("review preflight poll failed")
        await asyncio.sleep(2)
