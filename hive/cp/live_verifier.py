"""Live verifier: submit a read-only build of a delivered head (INBOX override item 2).

The verifier loop had no decider ("verification needs a build host"), so no
delivered row was ever verified and `merge_ready` had nothing standing behind
it. This module is both halves: the pure decision and the handler.

A decision is `submit_verification` (automatic) for a delivered row whose head
has no verification yet, with the build spec in the entry so the handler only
has to refuse and submit. `wait` rows are observations: verified at the head,
a verification already open, or no build host to run it.

The job is a READ-ONLY build (`verify:build:zeroclaw`, which routes to the
linux-compile hosts): run the repo suite on the base and on the delivered head,
report pass/fail counts, change nothing. It is a child of the row
(`parent_job_id`), and the backfill reads its result back into the facts
(`verified_head`, `tests_base`, `tests_head`, `verification_open`) -- the same
shape the review verdicts use.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from hive.core import verify_pins
from hive.cp import bus_client, heads, live_registry, verify_ledger
from hive.job_priority import VERIFICATION_JOB_PRIORITY

LOOP = "verifier"
ACT_SUBMIT_VERIFICATION = "submit_verification"

#: Lifecycle states whose row has a delivery worth verifying.
DELIVERED_STATES = frozenset({"needs-review", "awaiting_review", "review_changes_requested", "merge_ready"})

TIER_AUTOMATIC = "automatic"
RULE_UNVERIFIED = "verification_unsubmitted"
RULE_VERIFIED = "verified_at_head"
RULE_OPEN = "verification_open"
RULE_NO_HOSTS = "no_build_hosts"
RULE_NOT_APPLICABLE = "verify_not_applicable"
RULE_VERIFIED_ELSEWHERE = "verified_at_head_elsewhere"
RULE_OPEN_ELSEWHERE = "verification_open_elsewhere"
#: verify-once (hive.cp.verify_ledger, 2026-11-07): the key's measurement is reused, a child of the key is
#: running, a non-infrastructure failure is final for the key, the rolling-hour submission cap is reached.
RULE_VERIFIED_ONCE = "verified_once"
RULE_OPEN_LEDGER = "verification_open_ledger"
RULE_FAILED_FINAL = "verification_failed_final"
RULE_HOURLY_CAP = "verify_hourly_cap"
RULE_HEAD_DAILY_CAP = "verification_rate_limited"
VERIFY_HEAD_PER_DAY = max(1, int(os.environ.get("HIVE_VERIFY_HEAD_PER_DAY", "3")))
RULE_HEAD_MOVED = "verification_head_moved"
#: W2 drain (2026-11-15): a merge_ready row the merge gate refuses for a NON-verification reason (the review is not at
#: the head, the approve is advisory) is not re-measured when the target moves. One live head was measured fifteen
#: times in 10.4 h (once per target tip, the lane lands ~2 merges an hour) while the gate said ``review_not_at_head``
#: the whole time: every run took a worker slot for about an hour and decided nothing. The owner is named in the
#: outcome (the reviewer re-reviews the head); the first measurement of a head is never held.
RULE_NOT_MERGEABLE = "verify_not_mergeable"
#: Rows that deliver no commits: a review, a verification or a triage note is never itself verified.
NOT_DELIVERY_KINDS = ("review:", "verify:", "triage:")
#: Explicit extra no-suite repos (an operator override). The real answer comes from the suite table the worker
#: uses (``hive.core.verification`` -> ``hive/workers/hive_verifier.SUITES``): a repo with no suite can only
#: answer ``no_verify_suite``, so no build is submitted and the row is marked not applicable with the reason.
NO_SUITE_ENV = "HIVE_CP_NO_SUITE_REPOS"


def no_suite_repos(env=None) -> frozenset[str]:
    import os

    raw = (env if env is not None else os.environ).get(NO_SUITE_ENV)
    names = tuple(part.strip() for part in (raw or "").split(","))
    return frozenset(name for name in names if name)


def suite_gap(repo: str, env=None) -> str:
    """Why a verification of ``repo`` cannot measure anything ("" = a suite exists).

    Reads the same declaration the worker and the doctor use: ``hive/core/verification.json`` (kind ``none``
    carries its justification) and ``hive/workers/hive_verifier.SUITES`` (python/rust/shell). An unknown repo
    has no suite either, so it is reported instead of submitting a job that can only fail.
    """
    if not repo:
        return "no repository named"
    if repo in no_suite_repos(env):
        return "listed in " + NO_SUITE_ENV
    try:
        from hive.core import verification

        table = verification.load()
    except (ImportError, OSError, ValueError):  # an unreadable table must not stop verification everywhere
        return ""
    if not table:
        # No declaration file on this control plane at all: fail open rather than call every repo suiteless.
        return ""
    kind, why = verification.kind_for(repo, table=table)
    if kind == "none":
        return why or "verification kind none"
    if not kind:
        return "no verification suite is declared for this repo"
    return ""


RULE_NO_DELIVERY = "nothing_delivered"

#: The marker the backfill recognises in a child's description.
VERIFY_MARKER = "[verify]"

#: A report-type kind: the worker runs the suite and delivers no commits. A plain `build:zeroclaw` job
#: must deliver commits, so every read-only verification failed with "no commits on top of base"
#: (exit 60) on 2026-11-06. The old doctor used this same kind for its verification builds.
VERIFY_KIND = "verify:build:zeroclaw"


def _text(value: Any) -> str:
    return str(value or "").strip()


def delivered_head(row: Mapping[str, Any]) -> str:
    """The head a row delivered, read the way the reviewer reads it (``delivered_head`` first).

    Astra 2026-11-07: the verifier preferred ``head_sha`` and the reviewer ``delivered_head``, so the two loops
    could verify and review different commits of one row. The one implementation is
    :func:`hive.cp.heads.judged_head`; this name stays for the callers that read it here.
    """
    return heads.judged_head(row)


def head_key(row: Mapping[str, Any], head: str) -> tuple[str, str, str]:
    """What a verification is a fact about: the repo, the target it was verified against, the FULL head.

    A short prefix and no target let a pass on one target stand for another (Astra 2026-11-07).
    """
    target = _text(row.get("verification_target_branch") or row.get("target_branch") or row.get("base_branch"))
    return (_text(row.get("repo")), target, _text(head).lower())


def _evidence_target(row: Mapping[str, Any]) -> str:
    target = _text(row.get("target_sha"))
    return target if row.get("verification_target_branch") and verify_pins.full_commit(target) else ""


def _row_verified(row: Mapping[str, Any], head: str) -> bool:
    target = _evidence_target(row)
    if target:
        return verify_pins.full_commit(head) and row.get("verified_head") == head and row.get("verified_base") == target
    return _same(row.get("verified_head"), head)


def _short(value: str) -> str:
    return _text(value).lower()[:12]


def _same(left: Any, right: Any) -> bool:
    a, b = _text(left).lower(), _text(right).lower()
    if not a or not b:
        return False
    return a == b or a.startswith(b) or b.startswith(a)


MAX_ATTEMPTS = 3
BACKOFF_SECONDS = 300


def retry_gate(row: Mapping[str, Any], head: str, now: float) -> tuple[str, float | None]:
    if not _same(row.get("verification_head"), head):
        return "", None
    attempts = int(row.get("verification_attempts") or 0)
    if attempts >= MAX_ATTEMPTS:
        return "verification_exhausted", None
    if row.get("verification_failed") and attempts:
        finished = float(row.get("verification_finished_at") or 0)
        retry_at = finished + BACKOFF_SECONDS * 2 ** (attempts - 1)
        if now < retry_at:
            return "verification_backoff", retry_at
    return "", None


def verification_spec(row: Mapping[str, Any], *, head: str, base: str, repo: str, target_sha: str = "") -> dict[str, Any]:
    """The read-only build job: suite on the base and on the delivered head."""
    job_id = _text(row.get("job_id") or row.get("id"))
    attempts = int(row.get("verification_attempts") or 0) if _same(row.get("verification_head"), head) else 0
    retry_suffix = f":retry:{attempts}" if attempts else ""
    try:
        pin_line = "\n" + verify_pins.line(head, target_sha) if target_sha else ""
    except ValueError as exc:
        raise live_registry.Refused("invalid_verify_pin") from exc
    return {
        "kind": VERIFY_KIND,
        "description": (
            f"{VERIFY_MARKER} read-only verification of {head[:12]}. Run the repository suite on "
            f"the base ({base or 'the row base'}) and again on the exact delivered commit {head} "
            "in a detached checkout (resolve and verify this full SHA before running tests), "
            "change nothing, and report pass/fail counts for both as JSON "
            "(tests_base, tests_head, head_sha). Do not modify the branch, do not push." + pin_line
        ),
        "repo": repo or None,
        "head_branch": _text(row.get("head_branch")) or None,
        "review_head_sha": head,
        "base_branch": base or None,
        "parent_job_id": job_id,
        "priority": VERIFICATION_JOB_PRIORITY,
        "max_cost_tier": "B",
        "idempotency_key": f"verify:{job_id}:{_short(head)}{retry_suffix}",
    }


def _ledger_gate(
    ledger: verify_ledger.Ledger, row: Mapping[str, Any], *, repo: str, head: str, target: str, now: float
) -> tuple[str, dict[str, Any]]:
    """The verify-once answer for one row: ``(rule, outcome)`` to wait on, or ``("", facts)`` to submit with.

    The ledger speaks only once it holds an attempt at this head; until then (a fresh deploy, the old children
    already purged) the row facts keep their old meaning, so no head is re-verified just because the ledger
    is new.
    """
    if not ledger.knows(repo, head):
        if _row_verified(row, head) and not (
            target and _text(row.get("verified_base")) and not _same(row.get("verified_base"), target)
        ):
            return RULE_VERIFIED, {}
        return "", {"attempt": 0, "avoid_hosts": []}
    head_faults = [entry for entry in ledger.failures(repo, head)
                   if entry.failure_reason in verify_ledger.HEAD_FAULT_REASONS]
    legacy_hard_failure = ledger.hard_failure(repo, head)
    if head_faults or legacy_hard_failure:
        last = head_faults[-1] if head_faults else legacy_hard_failure
        reason = last.failure_reason or "tests_failed"
        return RULE_FAILED_FINAL, {
            "failed_child": last.child_id,
            "failure_reason": reason,
            "human": f"Verification of {head[:12]} failed {reason} (child {last.child_id}); "
            "fix the cause or abandon this head?",
        }
    measured = ledger.measured(repo, head, target)
    if measured is not None:
        return RULE_VERIFIED_ONCE, {"reused_child": measured.child_id, "measured_target": measured.target_sha}
    running = ledger.open(repo, head)
    if running is not None:
        return RULE_OPEN_LEDGER, {"open_child": running.child_id}
    moved = ledger.moved(repo, head)
    if moved is not None:
        # the branch moved past this head; the tip was measured, and the row is judged at it once the backfill
        # reads the tip again
        return RULE_HEAD_MOVED, {"measured_child": moved.child_id, "measured_head": moved.head_sha}
    failures = ledger.failures(repo, head, target)
    final = [entry for entry in failures if not entry.infra]
    if final:
        last = final[-1]
        return RULE_FAILED_FINAL, {
            "failed_child": last.child_id,
            "failure_reason": last.failure_reason,
            "human": f"Verification of {head[:12]} failed {last.failure_reason} (child {last.child_id}); "
            "retrying the same key cannot change that. Fix the cause or abandon this head?",
        }
    lifetime = ledger.infra_failures(repo, head)
    if len(lifetime) >= verify_ledger.MAX_INFRA_LIFETIME:
        # every infrastructure failure of the head, at any target: a fault that persists across target moves ends here
        return "verification_exhausted", {
            "human": f"Verification of {head[:12]} failed {len(lifetime)} times for infrastructure reasons over its "
            f"lifetime ({', '.join(sorted({e.failure_reason for e in lifetime}))}). "
            "Repair the build route or abandon this head?"
        }
    infra = [entry for entry in failures if entry.infra]
    if len(infra) >= verify_ledger.MAX_INFRA_ATTEMPTS:
        return "verification_exhausted", {
            "human": f"Verification of {head[:12]} failed {len(infra)} times for infrastructure reasons "
            f"({', '.join(sorted({e.failure_reason for e in infra}))}). Repair the build route or abandon this head? "
            "(If the target has moved but nothing has been measured at the new tip yet, another row's verification "
            "there releases it; a target that returns to a tip seen before the failures does not.)"
        }
    if infra:
        # Legacy ledger rows may lack a finish timestamp. Anchor to the stored
        # submission instead of this tick, otherwise the deadline moves forever.
        retry_at = (infra[-1].finished_at or infra[-1].submitted_at) + verify_ledger.BACKOFF_S * 2 ** (len(infra) - 1)
        if now < retry_at:
            return "verification_backoff", {"retry_at": retry_at}
    return "", {"attempt": len(infra), "avoid_hosts": ledger.infra_hosts(repo, head)}


#: who clears each non-verification merge refusal (named in the decision so nobody reads it as the verifier's)
_BLOCKED_OWNERS = {
    "review_not_at_head": "reviewer (re-review the delivered head)",
    "not_review_approved": "reviewer (no approving review at this head)",
    "advisory_approve_needs_strong_review": "reviewer (a strong-tier review of the head)",
}


def _merge_blocked_hold(
    ledger: verify_ledger.Ledger | None,
    merge_blocked: Callable[[Mapping[str, Any]], str] | None,
    row: Mapping[str, Any],
    *,
    repo: str,
    head: str,
) -> tuple[str, dict[str, Any]]:
    """``(RULE_NOT_MERGEABLE, facts)`` for a measured ``merge_ready`` row the gate refuses for its review, else ``("", {})``."""
    if ledger is None or merge_blocked is None or _text(row.get("state")) != "merge_ready":
        return "", {}
    if ledger.measured(repo, head) is None:
        return "", {}
    why = merge_blocked(row)
    if not why:
        return "", {}
    return RULE_NOT_MERGEABLE, {"merge_refusal": why, "owner": _BLOCKED_OWNERS.get(why, "reviewer")}


def _remeasure_rank(ledger: verify_ledger.Ledger, row: Mapping[str, Any]) -> int:
    """0 for a head the ledger never measured, 1 for one that only waits for its next target tip."""
    repo, head = _text(row.get("repo")), delivered_head(row)
    if not repo or not head:
        return 0
    return 1 if ledger.measured(repo, head) is not None else 0


def decide_verifier(
    rows: Iterable[Mapping[str, Any]],
    *,
    now: float = 0.0,
    bus: Any = None,
    ledger: verify_ledger.Ledger | None = None,
    policy: Any = None,
    inherited: Mapping[tuple[str, str], str] | None = None,
    merge_blocked: Callable[[Mapping[str, Any]], str] | None = None,
    checking_ids: set[str] | None = None,
) -> tuple[list[dict[str, Any]], str | None]:
    """One decision per delivered row: submit a verification, or say why not.

    ``ledger`` (the verify-once memory, :mod:`hive.cp.verify_ledger`) is consulted when given; ``None`` -- the
    ``HIVE_VERIFY_ONCE=0`` kill switch -- is exactly the old per-row behaviour. ``policy`` (a
    :class:`hive.cp.verify_policy.VerifyPolicy`) narrows WHICH heads are verified: approval first, a
    per-branch debounce, inheritance from a verified head (``inherited`` maps ``(repo, head[:12])`` to the
    source sha) and in-flight caps. ``None`` or a disabled policy keeps verify-every-head.

    ``merge_blocked(row)`` (the runner passes the merge gate's own non-verification refusals) names why a
    ``merge_ready`` row cannot merge whatever a verification says (``review_not_at_head``,
    ``not_review_approved``, ``advisory_approve_needs_strong_review``); such a row is not RE-measured when the
    target moves (:data:`RULE_NOT_MERGEABLE`). Rows never measured are still measured, and first measurements go
    before re-measurements within a tick.
    """
    context = None
    if policy is not None and getattr(policy, "enabled", False):
        from hive.cp import verify_policy

        context = verify_policy.Context(policy, list(rows), now=now)
    hosts: list[str] = []
    if bus is not None and getattr(bus, "hosts_ok", False):
        try:
            hosts = sorted({str(row.get("host") or row.get("name") or "") for row in bus.host_rows(now=now)} - {""})
        except Exception:  # noqa: BLE001 - an unreadable host list is no hosts
            hosts = []
    # A head verified (or being verified) on one row is verified for every row that delivered it: on
    # 2026-11-06 one branch carried 48 verify children because each sibling row re-ran the same head.
    # Seeded from EVERY input row before the kind filter: a passing verification or an open one is a
    # fact about the head, whatever the kind or state of the row that carries it -- a verify child
    # row that reports its own head back (verified_head, verification_open) still rules, so a
    # sibling build row delivering that head waits instead of submitting a duplicate build.
    verified: set[tuple[str, str, str, str]] = set()
    in_flight: set[tuple[str, str, str]] = set()
    for row in rows:
        seen_key = head_key(row, delivered_head(row))
        if _row_verified(row, delivered_head(row)):
            verified.add((*seen_key, _evidence_target(row)))
        elif row.get("verification_open") is True:
            in_flight.add(seen_key)
    # Rows that deliver nothing get no decision, exactly like rows outside DELIVERED_STATES below:
    # the loop records one decision per delivered row, not per input row.
    rows = [row for row in rows if not _text(row.get("kind")).startswith(NOT_DELIVERY_KINDS)]
    out: list[dict[str, Any]] = []
    cap = verify_ledger.hourly_cap()
    submitted_hour = ledger.submitted_since(now - 3600.0) if ledger is not None else 0
    bus_rows = getattr(bus, "bus_job_rows", None) if bus is not None else None
    head_submissions: dict[tuple[str, str, str, str], list[float]] = {}
    bus_open: set[tuple[str, str]] = set()
    for child in bus_rows or ():
        if not isinstance(child, Mapping) or not _text(child.get("kind")).startswith("verify:build:"):
            continue
        status = _text(child.get("status")).lower()
        child_head = _text(child.get("review_head_sha") or child.get("head_sha")) or verify_ledger.child_head(child)
        child_key = (_text(child.get("repo")), _text(child.get("head_branch")), child_head)
        if status in verify_ledger.OPEN_STATUSES and child_key[0] and child_key[2]:
            bus_open.add((child_key[0], child_key[2]))
        if status not in ("done", "failed"):
            continue
        observed = verify_ledger._observe(child)
        if not observed or (observed["status"] != "measured" and observed["infra"]):
            continue
        try:
            stamp = float(child.get("submitted_at") or child.get("started_at") or child.get("created_at") or 0)
        except (TypeError, ValueError):
            continue
        if not stamp or stamp < now - 86400.0:
            continue
        key = (_text(child.get("repo")), _text(child.get("head_branch")), child_head, observed["target_sha"])
        if all(key):
            head_submissions.setdefault(key, []).append(stamp)
    if context is not None:
        rows = context.order(rows)
    if ledger is not None:
        # first measurements before re-measurements (stable: merge_ready / settled-longest order is kept inside each
        # group): a head already measured once at an older tip must not take the slot of one never measured
        rows = sorted(rows, key=lambda r: _remeasure_rank(ledger, r))
    for row in rows:
        if checking_ids is not None:
            if row.get("job_id") not in checking_ids or row.get("state") != "checking":
                continue
        elif _text(row.get("state")) not in DELIVERED_STATES:
            continue
        job_id = row.get("job_id")
        head = delivered_head(row)
        repo = _text(row.get("repo"))
        base = _text(row.get("verification_target_branch") or row.get("target_branch") or row.get("base_branch"))
        inputs: dict[str, Any] = {
            "repo": repo or None,
            "base_branch": base or None,
            "head_sha": head or None,
            "build_hosts": hosts,
        }
        if row.get("verification_target_branch") and row.get("target_sha"):
            inputs["target_sha"] = row["target_sha"]
        if not head or not repo:
            out.append(
                {
                    "job_id": job_id,
                    "rule": RULE_NO_DELIVERY,
                    "action": "wait",
                    "tier": TIER_AUTOMATIC,
                    "inputs": inputs,
                    "outcome": {},
                }
            )
            continue
        gap = suite_gap(repo)
        if gap:
            out.append(
                {
                    "job_id": job_id,
                    "rule": RULE_NOT_APPLICABLE,
                    "action": "wait",
                    "tier": TIER_AUTOMATIC,
                    "inputs": inputs,
                    "outcome": {"verified_not_applicable": True, "reason": gap},
                }
            )
            continue
        submit_facts: dict[str, Any] = {}
        if ledger is not None:
            target = _text(row.get("target_sha"))
            inputs["target_sha"] = target or None
            rule, facts = _ledger_gate(ledger, row, repo=repo, head=head, target=target, now=now)
            if not rule:
                held, held_facts = _merge_blocked_hold(ledger, merge_blocked, row, repo=repo, head=head)
                if held:  # keep the gate's own submit facts (attempt, avoid_hosts) when nothing holds the row
                    rule, facts = held, held_facts
            if rule:
                out.append(
                    {
                        "job_id": job_id,
                        "rule": rule,
                        "action": "ask_human" if rule in (RULE_FAILED_FINAL, "verification_exhausted") else "wait",
                        "tier": TIER_AUTOMATIC,
                        "inputs": inputs,
                        "outcome": facts,
                    }
                )
                continue
            submit_facts = facts
        elif _row_verified(row, head):
            out.append(
                {
                    "job_id": job_id,
                    "rule": RULE_VERIFIED,
                    "action": "wait",
                    "tier": TIER_AUTOMATIC,
                    "inputs": inputs,
                    "outcome": {},
                }
            )
            continue
        if row.get("verification_open") is True:
            out.append(
                {
                    "job_id": job_id,
                    "rule": RULE_OPEN,
                    "action": "wait",
                    "tier": TIER_AUTOMATIC,
                    "inputs": inputs,
                    "outcome": {},
                }
            )
            continue
        key = head_key(row, head)
        # under verify-once a head the ledger knows was judged against its key above: a sibling's row fact (which
        # names no target sha) must not hide a new target tip; an in-flight build this tick still holds
        sibling_verified = (*key, _evidence_target(row)) in verified and (ledger is None or not ledger.knows(repo, head))
        head_open = (any(k[0] == repo and _same(k[2], head) for k in in_flight)
                     or any(r == repo and _same(h, head) for r, h in bus_open))
        if sibling_verified or head_open:
            out.append(
                {
                    "job_id": job_id,
                    "rule": RULE_VERIFIED_ELSEWHERE if sibling_verified else RULE_OPEN_ELSEWHERE,
                    "action": "wait",
                    "tier": TIER_AUTOMATIC,
                    "inputs": inputs,
                    "outcome": {},
                }
            )
            continue
        if context is not None:
            inputs["verify_policy"] = context.counters(row)
            policy_key = (repo, _short(head))
            source = (inherited or {}).get(policy_key) if getattr(context.policy, "inherit", False) else None
            if source and not _evidence_target(row):
                verified.add((*key, ""))
                out.append(
                    {
                        "job_id": job_id,
                        "rule": verify_policy.RULE_INHERITED,
                        "action": "wait",
                        "tier": TIER_AUTOMATIC,
                        "inputs": inputs,
                        "outcome": {"inherited_from": source},
                    }
                )
                continue
        # Under verify-once the ledger speaks for every head it knows: the row's own children (counted cumulatively at
        # this head, never reset) would exhaust a head the ledger has released, and three measured children would
        # exhaust it once the target moves (fourth review 2026-11-13).  A head the ledger has never seen (deploy
        # day) still has only the row's children to go on, so it keeps this gate; ``HIVE_VERIFY_ONCE=0`` too.
        ledger_speaks = ledger is not None and ledger.knows(repo, head)
        reason, retry_at = ("", None) if ledger_speaks else retry_gate(row, head, now)
        if reason:
            exhausted = reason == "verification_exhausted"
            out.append(
                {
                    "job_id": job_id,
                    "rule": reason,
                    "action": "ask_human" if exhausted else "wait",
                    "tier": TIER_AUTOMATIC,
                    "inputs": inputs,
                    "outcome": {
                        "retry_at": retry_at,
                        "human": f"Verification for {job_id} at {head} exhausted {MAX_ATTEMPTS} builds. Repair the build route or abandon this head?"
                        if exhausted
                        else None,
                    },
                }
            )
            continue
        if context is not None:
            rule, retry_at = context.gate(row)
            if rule:
                out.append(
                    {
                        "job_id": job_id,
                        "rule": rule,
                        "action": "wait",
                        "tier": TIER_AUTOMATIC,
                        "inputs": inputs,
                        "outcome": {"retry_at": retry_at} if retry_at is not None else {},
                    }
                )
                continue
        if not hosts:
            out.append(
                {
                    "job_id": job_id,
                    "rule": RULE_NO_HOSTS,
                    "action": "wait",
                    "tier": TIER_AUTOMATIC,
                    "inputs": inputs,
                    "outcome": {},
                }
            )
            continue
        rate_key = (repo, _text(row.get("head_branch")), head, _text(row.get("target_sha")))
        recent = sorted(
            stamp
            for (child_repo, child_branch, child_head, child_target), stamps in head_submissions.items()
            if (child_repo, child_branch) == rate_key[:2] and _same(child_head, head)
            and _same(child_target, rate_key[3])
            for stamp in stamps
        )
        if len(recent) >= VERIFY_HEAD_PER_DAY:
            out.append({"job_id": job_id, "rule": RULE_HEAD_DAILY_CAP, "action": "wait", "tier": TIER_AUTOMATIC,
                        "inputs": inputs, "outcome": {"retry_at": recent[0] + 86400.0}})
            continue
        # Mark the head in-flight before the decision is recorded: a sibling row in the same tick
        # that delivers this head then waits instead of submitting its own duplicate build.
        # cap 0 (the default) is unbounded: only an explicit
        # HIVE_VERIFY_SUBMITS_PER_HOUR stopgap holds a submission.
        if ledger is not None and cap > 0 and submitted_hour >= cap:
            out.append(
                {
                    "job_id": job_id,
                    "rule": RULE_HOURLY_CAP,
                    "action": "wait",
                    "tier": TIER_AUTOMATIC,
                    "inputs": inputs,
                    "outcome": {"cap": cap, "submitted_last_hour": submitted_hour},
                }
            )
            continue
        if ledger is not None:
            submitted_hour += 1
            inputs["verify_once"] = {
                "policy": ledger.policy,
                "attempt": int(submit_facts.get("attempt") or 0),
                "avoid_hosts": list(submit_facts.get("avoid_hosts") or []),
            }
            if target := _evidence_target(row):
                previous = ledger.previous_terminal(repo, head, target)
                if previous:
                    inputs["verify_once"]["previous_child_id"] = previous.child_id
        in_flight.add(key)
        head_submissions.setdefault(rate_key, []).append(now)
        if context is not None:
            context.submitted(row)
        out.append(
            {
                "job_id": job_id,
                "rule": RULE_UNVERIFIED,
                "action": ACT_SUBMIT_VERIFICATION,
                "tier": TIER_AUTOMATIC,
                "inputs": inputs,
                "outcome": {},
            }
        )
    return out, None


async def submit_verification(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Submit the read-only build for a delivered head, or refuse without a call."""
    from hive.cp import live_mergetrain, merge_queue
    if live_mergetrain.tiered_enabled() and (entry.get("inputs") or {}).get("post_merge"):
        inputs = entry["inputs"]
        if bus_client.exclusion_reason(inputs):
            raise live_registry.Refused(bus_client.LANE_B_REASON)
        return await merge_queue.post_merge(client, inputs["repo"], inputs["base_branch"], now=time.time())
    job_id = _text(entry.get("job_id"))
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if isinstance(row, Mapping) and row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    repo = _text(inputs.get("repo"))
    head = _text(inputs.get("head_sha"))
    base = _text(inputs.get("base_branch"))
    hosts = [str(host) for host in (inputs.get("build_hosts") or []) if str(host or "").strip()]
    if bus_client.exclusion_reason({"repo": repo}) or bus_client.exclusion_reason(row or {}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if not head or not repo:
        raise live_registry.Refused("nothing_delivered")
    once_mode = isinstance(inputs.get("verify_once"), Mapping)
    if not once_mode and _row_verified(row, head):
        # under verify-once the decision already weighed the row facts against the target (a new target tip
        # is a new key); the open check below still holds for both
        raise live_registry.Refused("verified_at_head")
    if row.get("verification_open") is True:
        raise live_registry.Refused("verification_open")
    reason, _ = retry_gate(row, head, time.time()) if not once_mode else ("", None)
    if reason:
        raise live_registry.Refused(reason)
    if not hosts:
        raise live_registry.Refused("no_build_hosts")
    target = _text(inputs.get("target_sha"))
    if target and row.get("verification_target_branch") and (
        _text(row["verification_target_branch"]) != base or _text(row.get("target_sha")) != target
    ):
        raise live_registry.Refused("verification_target_changed")
    spec = verification_spec(row, head=head, base=base, repo=repo, target_sha=target)
    # Verification runs a test suite under a small agent; it must not occupy a local GPU slot (operator 2026-11-08:
    # hosts idle while 45 verifies waited for the GPU pool). HIVE_VERIFY_PREFERRED_MODELS (comma list) pins them to a
    # cheap API route; unset = no pin (public default).
    pinned = [m.strip() for m in os.environ.get("HIVE_VERIFY_PREFERRED_MODELS", "").split(",") if m.strip()]
    if pinned and not spec.get("preferred_models"):
        spec["preferred_models"] = pinned
    once = inputs.get("verify_once") if isinstance(inputs.get("verify_once"), Mapping) else None
    # The bus's active-only dedup index serializes this head even when two
    # verifier processes submit from stale snapshots or against different tips.
    spec["idempotency_key"] = verify_ledger.idempotency_key(repo, head, "", "", 0)
    if once is not None:
        avoid = {str(h) for h in (once.get("avoid_hosts") or []) if str(h or "").strip()}
        elsewhere = [host for host in hosts if host not in avoid]
        if avoid and elsewhere and len(elsewhere) < len(hosts):
            # retry an infrastructure failure on another host; a pin with its reason (rules: hive-host-pins)
            spec["eligible_hosts"] = elsewhere
            spec["pin_reason"] = f"verify retry: avoid {', '.join(sorted(avoid))} (infrastructure failure)"
    # POST /v1/jobs requires the submitter (422 "submitter_urn missing" on the first live
    # tick, 2026-11-06) and a build: job needs eligible_kinds=["zeroclaw"].
    spec["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
    spec["eligible_kinds"] = ["zeroclaw"]
    try:
        response = client.submit_job(spec)
    except bus_client.BusCallError as exc:
        detail = str(getattr(exc, "detail", "") or "")
        if detail in ("duplicate",) or "dedup" in str(exc).lower():
            raise live_registry.Refused("verification_open") from exc
        raise
    return response if isinstance(response, Mapping) else {"result": response}


live_registry.register(LOOP, ACT_SUBMIT_VERIFICATION, submit_verification)


def checking_reverification(entry, row):
    """The authorized disposition exception: an exact delivered head with no open child."""
    inputs = entry.get("inputs") or {}
    head = delivered_head(row)
    return bool(
        entry.get("action") == ACT_SUBMIT_VERIFICATION
        and str(entry.get("rule") or "").startswith("checking:")
        and row.get("state") == "checking" and inputs.get("state") == "checking"
        and head and inputs.get("head_sha") == head
        and inputs.get("repo") == row.get("repo")
        and row.get("verification_open") is not True
        and row.get("verification_in_flight") is not True
        and row.get("verification_child_status") not in {"queued", "offered", "claimed", "running"}
    )


async def submit_checking_verification(client, entry, row):
    if not checking_reverification(entry, row):
        raise live_registry.Refused("checking_verification_not_ready")
    return await submit_verification(client, entry, row)
