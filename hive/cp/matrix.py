"""The decision-key registry (INBOX 30, part 2/3).

Every distinct decision the control plane records has a KEY -- a normalised
`(loop, rule_class, action, tier)` -- and the set of keys ever seen must survive
the decisions log being pruned. This module is the normaliser and the durable
table:

* ``decision_key()`` strips the volatile part of a rule text: the ``:detail``
  segments (a host, a model, a job id, a count), digits, uuids and shas. Two
  runs of the same rule that differ only in a host or a number are ONE key --
  the thing the matrix maps;
* ``decision_keys`` is one row per key: first/last seen, the count, the matrix
  row that explains it (NULL until the matrix has one) and the ``unmapped``
  flag the coverage check reports.

The recorder upserts a row on every decision it writes (``_insert_decision``),
so pruning `decisions` -- which this table is NOT subject to -- cannot lose the
fact that a key was ever seen.
"""

from __future__ import annotations

import re
import time
from collections.abc import Mapping
from typing import Any

#: The table. `matrix_row` stays NULL until a matrix row names this key.
DDL = """
CREATE TABLE IF NOT EXISTS decision_keys (
  key TEXT PRIMARY KEY,
  loop TEXT,
  rule_class TEXT,
  action TEXT,
  tier TEXT,
  first_seen REAL,
  last_seen REAL,
  count INTEGER NOT NULL DEFAULT 0,
  matrix_row TEXT,
  unmapped INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS decision_keys_unmapped ON decision_keys (unmapped);
"""

_NON_WORD = re.compile(r"[^a-z0-9]+")
#: A full uuid or a truncated job id (``01a1a945-7580-bd34``): every group
#: after the 8-hex head is optional, because a rule often names a short id.
_UUID = re.compile(r"\b[0-9a-f]{8}(?:-[0-9a-f]{2,}){1,4}\b")
_SHA = re.compile(r"\b[0-9a-f]{7,40}\b")
_DIGITS = re.compile(r"\d+")


def rule_class(rule: Any) -> str:
    """The stable class of a rule text: its first ``:`` segment, normalised.

    ``placed:hydra`` and ``placed:cerberus`` are the same class; ``terminal`` is
    its own; ``hot_spot:17 min`` and ``hot_spot:18 min`` collapse together. The
    detail segments are the matrix's ``rationale`` examples, not its rows.
    """
    head = str(rule or "").strip().split(":", 1)[0].lower()
    head = _UUID.sub("", head)
    head = _SHA.sub("", head)
    head = _DIGITS.sub("", head)
    return _NON_WORD.sub("_", head).strip("_") or "unknown"


def decision_key(loop: Any, rule: Any, action: Any, tier: Any) -> str:
    """The normalised key: ``<loop>:<rule_class>:<action>:<tier>``."""
    parts = [
        _NON_WORD.sub("_", str(loop or "").strip().lower()).strip("_") or "unknown",
        rule_class(rule),
        _NON_WORD.sub("_", str(action or "").strip().lower()).strip("_") or "none",
        _NON_WORD.sub("_", str(tier or "").strip().lower()).strip("_") or "unknown",
    ]
    return ":".join(parts)


async def ensure_schema(db: Any) -> None:
    for statement in DDL.split(";"):
        if statement.strip():
            await db.execute(statement)


async def record_key(
    db: Any,
    *,
    loop: Any,
    rule: Any,
    action: Any,
    tier: Any,
    now: float | None = None,
) -> str:
    """Upsert one key (count +1, last_seen) and return it.

    Called by the recorder for every decision it writes. ``matrix_row`` and
    ``unmapped`` are re-evaluated on every write too: a key first seen before
    the matrix named it is a gap only until the code learns the rule, and then
    it is not -- without this a rule added to ``ROWS`` could never clear its own
    past (review 2026-11-06). A row mapped by hand (``map_key``) keeps its name
    and stays mapped.
    """
    stamp = time.time() if now is None else float(now)
    key = decision_key(loop, rule, action, tier)
    known = row_for(key)
    await ensure_schema(db)
    await db.execute(
        "INSERT INTO decision_keys (key, loop, rule_class, action, tier, first_seen, last_seen, count, "
        "matrix_row, unmapped) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?) "
        "ON CONFLICT(key) DO UPDATE SET count = decision_keys.count + 1, last_seen = excluded.last_seen, "
        "matrix_row = COALESCE(decision_keys.matrix_row, excluded.matrix_row), "
        "unmapped = CASE WHEN COALESCE(decision_keys.matrix_row, excluded.matrix_row) IS NULL THEN 1 ELSE 0 END",
        (
            key,
            str(loop or ""),
            rule_class(rule),
            str(action or ""),
            str(tier or ""),
            stamp,
            stamp,
            key if known else None,
            0 if known else 1,
        ),
    )
    return key


async def rows(db: Any) -> list[dict[str, Any]]:
    """Every known key, unmapped first, then by count."""
    try:
        await ensure_schema(db)
        cursor = await db.execute(
            "SELECT key, loop, rule_class, action, tier, first_seen, last_seen, count, matrix_row, unmapped "
            "FROM decision_keys ORDER BY unmapped DESC, count DESC, key"
        )
        fetched = [tuple(row) for row in await cursor.fetchall()]
    except Exception:  # noqa: BLE001 - no table, no keys
        return []
    names = (
        "key",
        "loop",
        "rule_class",
        "action",
        "tier",
        "first_seen",
        "last_seen",
        "count",
        "matrix_row",
        "unmapped",
    )
    out = [dict(zip(names, row, strict=True)) for row in fetched]
    for row in out:
        row["unmapped"] = bool(row.get("unmapped"))
    return out


async def gaps(db: Any) -> list[str]:
    """The keys with no matrix row (the coverage check's input)."""
    return [str(row["key"]) for row in await rows(db) if row.get("unmapped")]


async def map_key(db: Any, key: str, *, matrix_row: str) -> bool:
    """Point a key at its matrix row and clear ``unmapped``; True when it moved."""
    await ensure_schema(db)
    cursor = await db.execute(
        "UPDATE decision_keys SET matrix_row = ?, unmapped = 0 WHERE key = ?",
        (str(matrix_row), str(key)),
    )
    await db.commit() if hasattr(db, "commit") else None
    return bool(getattr(cursor, "rowcount", 0))


#: ``(key, loop, rule_class, action, tier, owner, timeout, rationale, doc_anchor)``
ROWS: tuple[dict[str, Any], ...] = (
    # ── disposition ─────────────────────────────────────────────────────
    {
        "key": "disposition:terminal:wait:automatic",
        "loop": "disposition",
        "rule_class": "terminal",
        "action": "wait",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "the run is over and nothing in the rules applies: the row is parked, not acted on",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:lane_b_owner:wait:automatic",
        "loop": "disposition",
        "rule_class": "lane_b_owner",
        "action": "wait",
        "tier": "automatic",
        "owner": "operator (lane B)",
        "timeout": "",
        "rationale": "the owner's lane: no automation may act on the row",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:route_unproductive:wait:automatic",
        "loop": "disposition",
        "rule_class": "route_unproductive",
        "action": "wait",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "the author changed nothing in its run: the route is the problem, not the host",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:freebuff_lineage:ask_human:needs_approval",
        "loop": "disposition",
        "rule_class": "freebuff_lineage",
        "action": "ask_human",
        "tier": "needs_approval",
        "owner": "operator",
        "timeout": "",
        "rationale": "freebuff attribution cannot be repaired automatically: a person decides",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:delivered_with_cleanup_noise_the_review_flow_owns_this_row:wait:automatic",
        "loop": "disposition",
        "rule_class": "delivered_with_cleanup_noise_the_review_flow_owns_this_row",
        "action": "wait",
        "tier": "automatic",
        "owner": "reviewer",
        "timeout": "",
        "rationale": "delivered with cleanup noise: the review flow owns the row",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    # ── checking (2026-11-09): delivered work whose verification child is the
    # only open child (state from the lifecycle derivation, 2026-11-06). ──────
    {
        "key": "disposition:checking:wait:automatic",
        "loop": "disposition",
        "rule_class": "checking",
        "action": "wait",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "90 min (checking)",
        "rationale": "a live build holds the row inside its gate, or a gate refuses the requeue and names itself",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:checking:close_with_evidence:automatic",
        "loop": "disposition",
        "rule_class": "checking",
        "action": "close_with_evidence",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "the head is proven merged into the lane target: nothing is lost, the row closes with the proof",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:checking:requeue_elsewhere:automatic",
        "loop": "disposition",
        "rule_class": "checking",
        "action": "requeue_elsewhere",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "90 min (checking)",
        "rationale": "the verification child is stuck past its gate and delivery is not proven: re-offer the row elsewhere",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:checking:submit_verification:automatic",
        "loop": "disposition",
        "rule_class": "checking",
        "action": "submit_verification",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "a stale checking listing (or a stuck build on a proven delivery): re-verify the delivered head",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    # ── reviewer ────────────────────────────────────────────────────────
    {
        "key": "reviewer:head_match:submit_review:automatic",
        "loop": "reviewer",
        "rule_class": "head_match",
        "action": "submit_review",
        "tier": "automatic",
        "owner": "reviewer",
        "timeout": "180 min (awaiting_review)",
        "rationale": "the delivered head has no verdict: pick a cross-family route and submit the review",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "reviewer:review_not_eligible:wait:automatic",
        "loop": "reviewer",
        "rule_class": "review_not_eligible",
        "action": "wait",
        "tier": "automatic",
        "owner": "reviewer",
        "timeout": "",
        "rationale": "the review dispatch will refuse a new child for this row (a review/triage child, lane B, an empty delivery, a row that moved on, or evidence covering the head): one observation, no route pick",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "reviewer:review_base_is_head:close_fix_round_child:automatic",
        "loop": "reviewer",
        "rule_class": "review_base_is_head",
        "action": "close_fix_round_child",
        "tier": "automatic",
        "owner": "reviewer",
        "timeout": "",
        "rationale": "a delivered fix-round child (base_branch == head_branch) is its parent's branch tip, not a row to review: cancelled as superseded by the parent with the worker-verified tip as proof, so the parent is the branch's one open row again; inert until close_fix_round_child is on HIVE_CP_LIVE_ACTIONS_REVIEWER",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "reviewer:review_queue_writeback:write_back_review_state:automatic",
        "loop": "reviewer",
        "rule_class": "review_queue_writeback",
        "action": "write_back_review_state",
        "tier": "automatic",
        "owner": "reviewer",
        "timeout": "",
        "rationale": "a review child finished or died: the parent's review_state records it (approved / request_changes / tried + backoff / re-arm / owner-wait park), the doctor's process_awaiting_review_row write-back (DOCTOR-RETIREMENT row 5); inert until write_back_review_state is on HIVE_CP_LIVE_ACTIONS_REVIEWER",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "reviewer:review_convergence:merge_with_follow_up_issue:automatic",
        "loop": "reviewer",
        "rule_class": "review_convergence",
        "action": "merge_with_follow_up_issue",
        "tier": "automatic",
        "owner": "reviewer",
        "timeout": "",
        "rationale": "the review cap is reached with only low/medium findings open: file one follow-up job per finding (the merge itself stays the merge train's); inert until merge_with_follow_up_issue is on HIVE_CP_LIVE_ACTIONS_REVIEWER",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "reviewer:needs_review_stuck:ask_human:needs_approval",
        "loop": "reviewer",
        "rule_class": "needs_review_stuck",
        "action": "ask_human",
        "tier": "needs_approval",
        "owner": "operator",
        "timeout": "30 min untouched after the attempts are spent",
        "rationale": "the review queue has given up on the row (attempts spent, nothing in flight) and nobody touched it: one question with the doctor's blocker text, the doctor.needs_review_stuck message as a cp question (DOCTOR-RETIREMENT row 3)",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    # ── placer ──────────────────────────────────────────────────────────
    {
        "key": "placer:placed:offer:automatic",
        "loop": "placer",
        "rule_class": "placed",
        "action": "offer",
        "tier": "automatic",
        "owner": "placer",
        "timeout": "",
        "rationale": "the scheduler picked a host for a queued job: prefer it for the claim",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "placer:claimed_host_unavailable:requeue_elsewhere:automatic",
        "loop": "placer",
        "rule_class": "claimed_host_unavailable",
        "action": "requeue_elsewhere",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "the claiming host is gone: the job should be re-offered on another host",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    # ── the doctor's unclaimable-queued sweep (DOCTOR-RETIREMENT row 10, 2026-11-11) ──
    {
        "key": "placer:host_pin_unsatisfiable:convert_pin_to_requirement:automatic",
        "loop": "placer",
        "rule_class": "host_pin_unsatisfiable",
        "action": "convert_pin_to_requirement",
        "tier": "automatic",
        "owner": "placer",
        "timeout": "15 min queued (the doctor's STALE_QUEUE_SEC)",
        "rationale": "a stale queued row is pinned to eligible_hosts none of which runs a worker: the bus converts the pin to the requirement the hosts imply (apply_pin_conversion) so a capable host can claim it; never a reasoned pin, a placer offer or lane B; inert until convert_pin_to_requirement is on HIVE_CP_LIVE_ACTIONS_PLACER",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "disposition:host_pin_unsatisfiable:convert_pin_to_requirement:automatic",
        "loop": "disposition",
        "rule_class": "host_pin_unsatisfiable",
        "action": "convert_pin_to_requirement",
        "tier": "automatic",
        "owner": "placer",
        "timeout": "",
        "rationale": "the engine's own answer to Triage.PIN_UNSATISFIABLE (owner placer): the same handler as the placer's row, executable through the disposition allow-list",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    # ── pool manager ────────────────────────────────────────────────────
    {
        "key": "pool_manager:slot_target:set_slot_target:automatic",
        "loop": "pool_manager",
        "rule_class": "slot_target",
        "action": "set_slot_target",
        "tier": "automatic",
        "owner": "pool_manager",
        "timeout": "",
        "rationale": "the host's slot target changed (hard zeros: controller, build, lost heartbeat, draining, full disk; then disk / RAM / load shedding): the set_slot_target executor writes it to pool_host_ledger.slot_target, which GET /v1/cp/capacity serves to the fleet (DOCTOR-RETIREMENT row 25); inert until set_slot_target is on HIVE_CP_LIVE_ACTIONS_POOL_MANAGER",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    # ── the doctor's disk pass (DOCTOR-RETIREMENT row 24, 2026-11-11) ───
    {
        "key": "pool_manager:disk_pressure:request_reap:automatic",
        "loop": "pool_manager",
        "rule_class": "disk_pressure",
        "action": "request_reap",
        "tier": "automatic",
        "owner": "pool_manager",
        "timeout": "",
        "rationale": "a managed worker host is above the reap threshold and its workers have not reaped recently: ask them to reap through the bus host-maintenance route (the doctor's disk pass); inert until request_reap is on HIVE_CP_LIVE_ACTIONS_POOL_MANAGER",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "pool_manager:disk_pressure_escalated:drain_host:automatic",
        "loop": "pool_manager",
        "rule_class": "disk_pressure_escalated",
        "action": "drain_host",
        "tier": "automatic",
        "owner": "pool_manager",
        "timeout": "",
        "rationale": "the worker reports its reap ineffective, or the host is still above the hard line after its reap attempts: drain it (the worker writes its drain marker); inert until drain_host is on HIVE_CP_LIVE_ACTIONS_POOL_MANAGER",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "pool_manager:disk_pressure_escalated:ask_human:needs_approval",
        "loop": "pool_manager",
        "rule_class": "disk_pressure_escalated",
        "action": "ask_human",
        "tier": "needs_approval",
        "owner": "operator",
        "timeout": "6 h (one question per host per escalation window)",
        "rationale": "the doctor's needs_human disk decision: a person frees space by hand, approves deleting the largest kept items, or leaves the host drained",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "pool_manager:disk_pressure_recovered:wait:automatic",
        "loop": "pool_manager",
        "rule_class": "disk_pressure_recovered",
        "action": "wait",
        "tier": "automatic",
        "owner": "pool_manager",
        "timeout": "",
        "rationale": "a host with an open reap episode is back under the threshold: the observation closes the episode (the doctor forgot its per-host record)",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    # ── verifier / deployer (no decider yet) ────────────────────────────
    {
        "key": "verifier:not_implemented:not_implemented:automatic",
        "loop": "verifier",
        "rule_class": "not_implemented",
        "action": "not_implemented",
        "tier": "automatic",
        "owner": "verifier",
        "timeout": "",
        "rationale": "legacy observation: the verifier loop had no decider (superseded by submit_verification)",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "verifier:verification_unsubmitted:submit_verification:automatic",
        "loop": "verifier",
        "rule_class": "verification_unsubmitted",
        "action": "submit_verification",
        "tier": "automatic",
        "owner": "verifier",
        "timeout": "",
        "rationale": "a delivered head has no verification: submit the read-only build",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "deployer:not_implemented:not_implemented:automatic",
        "loop": "deployer",
        "rule_class": "not_implemented",
        "action": "not_implemented",
        "tier": "automatic",
        "owner": "deployer",
        "timeout": "",
        "rationale": "legacy observation: the deployer loop has no decider",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    # ── merge train ─────────────────────────────────────────────────────
    {
        "key": "merge_train:repo_not_configured:ask_human:needs_approval",
        "loop": "merge_train",
        "rule_class": "repo_not_configured",
        "action": "ask_human",
        "tier": "needs_approval",
        "owner": "operator",
        "timeout": "",
        "rationale": "the repository has no merge lane: a person must say where it merges",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "merge_train:unknown_history:ask_human:needs_approval",
        "loop": "merge_train",
        "rule_class": "unknown_history",
        "action": "ask_human",
        "tier": "needs_approval",
        "owner": "operator",
        "timeout": "",
        "rationale": "the git history cannot be read: a person decides the merge",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    # ── sweep loops (the doctor's sweeps, ported 2026-11-10) ───────────
    {
        "key": "merge_train:stale_base_foreign_history:ask_human:needs_approval",
        "loop": "merge_train",
        "rule_class": "stale_base_foreign_history",
        "action": "ask_human",
        "tier": "needs_approval",
        "owner": "operator",
        "timeout": "24 h (stale_base)",
        "rationale": "the branch cannot merge and carries more foreign commits than HIVE_DOCTOR_STALE_BASE_MAX_FOREIGN: a same-branch refresh cannot drop another line's history and the train never force-pushes, so the owner rebases by hand, cancels, or allows a legacy -rN rebase (the doctor's stale_base_foreign_history, DOCTOR-RETIREMENT row 22)",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "closure_sweep:closure:record_closure_state:automatic",
        "loop": "closure_sweep",
        "rule_class": "closure",
        "action": "record_closure_state",
        "tier": "automatic",
        "owner": "closure_sweep",
        "timeout": "",
        "rationale": "the strong-approval close writes the row's review state (compare-and-set on the decision basis)",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "closure_sweep:closure:submit_strong_review:automatic",
        "loop": "closure_sweep",
        "rule_class": "closure",
        "action": "submit_strong_review",
        "tier": "automatic",
        "owner": "closure_sweep",
        "timeout": "",
        "rationale": "the delivered head has no verdict: submit the capped strong review through the doctor's builder",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "closure_sweep:closure_sweep:decided:automatic",
        "loop": "closure_sweep",
        "rule_class": "closure_sweep",
        "action": "decided",
        "tier": "automatic",
        "owner": "closure_sweep",
        "timeout": "",
        "rationale": "the sweep's own accounting: summary, malformed, already-decided, lane-B and wait explanations",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "dlq_sweep:dead_letter_remediation:resubmit_dead_letter:automatic",
        "loop": "dlq_sweep",
        "rule_class": "dead_letter_remediation",
        "action": "resubmit_dead_letter",
        "tier": "automatic",
        "owner": "dlq_sweep",
        "timeout": "",
        "rationale": "a dead letter whose cause passed is re-offered to the queue",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "dlq_sweep:dead_letter_remediation:remove_dead_letter:automatic",
        "loop": "dlq_sweep",
        "rule_class": "dead_letter_remediation",
        "action": "remove_dead_letter",
        "tier": "automatic",
        "owner": "dlq_sweep",
        "timeout": "",
        "rationale": "a dead letter that can never be delivered is removed from the queue",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "dlq_sweep:dead_letter_remediation:dlq_needs_review:automatic",
        "loop": "dlq_sweep",
        "rule_class": "dead_letter_remediation",
        "action": "dlq_needs_review",
        "tier": "automatic",
        "owner": "dlq_sweep",
        "timeout": "",
        "rationale": "a dead letter the sweep cannot classify is left for an operator's eyes",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "dlq_sweep:protection_violation:remediate_protection_violation:automatic",
        "loop": "dlq_sweep",
        "rule_class": "protection_violation",
        "action": "remediate_protection_violation",
        "tier": "automatic",
        "owner": "dlq_sweep",
        "timeout": "",
        "rationale": "a protected job was removed: the recorded remediation runs (held until one real decision is reported)",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "dlq_sweep:dlq_sweep:decided:automatic",
        "loop": "dlq_sweep",
        "rule_class": "dlq_sweep",
        "action": "decided",
        "tier": "automatic",
        "owner": "dlq_sweep",
        "timeout": "",
        "rationale": "the sweep's own accounting: summary, malformed, protected, already-decided and error explanations",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "continuation_sweep:continuation:apply_continuation:automatic",
        "loop": "continuation_sweep",
        "rule_class": "continuation",
        "action": "apply_continuation",
        "tier": "automatic",
        "owner": "continuation_sweep",
        "timeout": "",
        "rationale": "a completed fix round: settle it (integrity, objective gates, GREEN recorded approved_mergeable, verify requested)",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "continuation_sweep:continuation_sweep:decided:automatic",
        "loop": "continuation_sweep",
        "rule_class": "continuation_sweep",
        "action": "decided",
        "tier": "automatic",
        "owner": "continuation_sweep",
        "timeout": "",
        "rationale": "the loop's own accounting: summary, malformed, already-decided, wait and error explanations",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    # ── the failed-row stage (retirement row 9; the 2026-11-11 backlog) ──
    {
        "key": "disposition:orphan_failure:resubmit_orphan_failure:automatic",
        "loop": "disposition",
        "rule_class": "orphan_failure",
        "action": "resubmit_orphan_failure",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "a failed row whose class is a route, host or tooling fault (author_failed, provider_failed, provider_credits_exhausted, daemon_fault, timeout, crash, killed_by_signal, clone/transport, suite_unmeasurable, loop_unresolved, review_push_failed): requeued under the auto cap and the submitter's budget, never on the host (or the model route) that failed it",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:orphan_failure:wait:automatic",
        "loop": "disposition",
        "rule_class": "orphan_failure",
        "action": "wait",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "a named hold (reviewer_unavailable inside its backoff) or leave (approved work the merge train owns; delivery_integrity_check_failed, which the redo, superseded and R3 stages own; an unclassified failure, with the recorded text)",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:orphan_failure:relabel_delivered:automatic",
        "loop": "disposition",
        "rule_class": "orphan_failure",
        "action": "relabel_delivered",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "false_integrity_failure: a delivery_integrity_check_failed row whose only finding is an empty finalizer beside real evidence commits (exit 0) AND whose head branch tip on the remote IS the evidence commit, descending from the base (merge port): reclassified to needs-review as delivered (delivered=true, head_sha, failure_reason cleared, closure_evidence relabelled_from/proof) by one compare-and-set, for the reviewer loop; the port unable to answer keeps the R3 park",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:orphan_failure:close_with_evidence:automatic",
        "loop": "disposition",
        "rule_class": "orphan_failure",
        "action": "close_with_evidence",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "an empty delivery (empty_diff / nothing_to_commit: nothing to keep, nothing a retry would change), a dead report whose owner loop re-submits for the parent, or a superseded attempt (orphan_failure:superseded: an open row owns the branch, a newer failed attempt of the same parent carries the question, or the parent is cancelled): cancelled with the evidence, the branch kept",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    {
        "key": "disposition:orphan_failure:ask_human:needs_approval",
        "loop": "disposition",
        "rule_class": "orphan_failure",
        "action": "ask_human",
        "tier": "needs_approval",
        "owner": "operator",
        "timeout": "",
        "rationale": "the retry budget is spent, the class needs a person (attribution trailer with the exact commits, review overreach, finalizer error, push rejected, review diff over the limit, author ladder exhausted, local-only commits): a question the decision logic escalates to the named human with a deadline, never a silent park",
        "doc_anchor": "docs/control-plane/DISPOSITION.md",
    },
    # ── doctor_v2 R1-R10 as disposition rules (retirement row 29) ────────
    # rule_class strips digits: every rule id R1..R10 is class "r"; the entries
    # keep the verbatim ids (docs/doctor_v2_rules.toml is the one source).
    {
        "key": "disposition:r:requeue_elsewhere:automatic",
        "loop": "disposition",
        "rule_class": "r",
        "action": "requeue_elsewhere",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "R2/R4/R6/R8 (doctor_v2_rules.toml): a deterministic release_to_queue decision -- provider transport, one-shot exception, zoder infra, host fault; released with the failed host excluded",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "disposition:r:wait:automatic",
        "loop": "disposition",
        "rule_class": "r",
        "action": "wait",
        "tier": "automatic",
        "owner": "disposition",
        "timeout": "",
        "rationale": "R1/R3/R5/R7/R9/R10 and the retry-cap upgrade: a deterministic escalation -- bad brief, delivery evidence, no evidence, failing tests, spend cap, confabulated completion; parked for the human retry (the v2 action rides the evidence)",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "author_gap:author_gap:adopt_fix_head:automatic",
        "loop": "author_gap",
        "rule_class": "author_gap",
        "action": "adopt_fix_head",
        "tier": "automatic",
        "owner": "doctor",
        "timeout": "",
        "rationale": "a delivered, pushed fix descends from the row's head (git-proven): the row now delivers it (compare-and-set) and is re-reviewed on the new head",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "author_gap:author_gap:superseded_by_marker:automatic",
        "loop": "author_gap",
        "rule_class": "author_gap",
        "action": "superseded_by_marker",
        "tier": "automatic",
        "owner": "doctor",
        "timeout": "",
        "rationale": "the orchestrator's superseded_by marker names a real row of the repo: cancel this one with the evidence (never a silent drop)",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "author_gap:author_gap:settle_verify:automatic",
        "loop": "author_gap",
        "rule_class": "author_gap",
        "action": "settle_verify",
        "tier": "automatic",
        "owner": "doctor",
        "timeout": "",
        "rationale": "a finished verify row the doctor asked for is classified (not applicable / suite added / base incomplete): settle it, keep the record, ask once more when the answer moved",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "author_gap:author_gap:dispatch_fix:automatic",
        "loop": "author_gap",
        "rule_class": "author_gap",
        "action": "dispatch_fix",
        "tier": "automatic",
        "owner": "doctor",
        "timeout": "",
        "rationale": "a verified strong request for changes the grind has not cleared: one in-place doctor fix per (row, head, attempt) up the ladder, behind the valve and the daily cap",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "author_gap:author_gap:decided:automatic",
        "loop": "author_gap",
        "rule_class": "author_gap",
        "action": "decided",
        "tier": "automatic",
        "owner": "author_gap",
        "timeout": "",
        "rationale": "the loop's observations (lane B, invalid marker, standing decisions, nothing to do): recorded as the reason, never acted on",
        "doc_anchor": "docs/control-plane/DOCTOR-RETIREMENT.md",
    },
    {
        "key": "triage:triage:process_triage:automatic",
        "loop": "triage",
        "rule_class": "triage",
        "action": "process_triage",
        "tier": "automatic",
        "owner": "triage",
        "timeout": "",
        "rationale": "the doctor's job loop settles one triage/doctor-eligible job: the shared cascade classifies it and the loop patches its status",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
    {
        "key": "triage:triage:decided:automatic",
        "loop": "triage",
        "rule_class": "triage",
        "action": "decided",
        "tier": "automatic",
        "owner": "triage",
        "timeout": "",
        "rationale": "observation: a row the settle explains (lane-B, malformed, error, wait) -- never a live call",
        "doc_anchor": "docs/control-plane/RUNNER.md",
    },
)

#: key -> row, for the registry's coverage lookup.
BY_KEY: dict[str, dict[str, Any]] = {row["key"]: row for row in ROWS}


def row_for(key: str) -> dict[str, Any] | None:
    """The matrix row for a normalised key, or ``None`` (a gap)."""
    return BY_KEY.get(str(key or "").strip())


def render() -> str:
    """``docs/control-plane/DECISION-MATRIX.md`` from ROWS (generated, never edited)."""
    lines = [
        "# Decision matrix",
        "",
        "Generated by `scripts/gen_decision_matrix.py` from `hive/cp/matrix.py::ROWS`.",
        "Do not edit: the test `tests/cp/test_decision_matrix_20261105.py` fails when this",
        "file and the code disagree. A decision key the registry has seen but this table",
        "does not name is a GAP, surfaced by the control-plane tick.",
        "",
        "| key | loop | rule class | action | tier | owner | timeout | rationale | doc |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for row in ROWS:
        cells = [
            str(row[name])
            for name in ("key", "loop", "rule_class", "action", "tier", "owner", "timeout", "rationale", "doc_anchor")
        ]
        lines.append("| " + " | ".join(cell.replace("|", "\\|") for cell in cells) + " |")
    return "\n".join(lines) + "\n"


def summary(rows: list[Mapping[str, Any]]) -> dict[str, Any]:
    """The dashboard's 'Decision matrix gaps' panel: count + the keys."""
    unmapped = [str(row.get("key")) for row in rows if row.get("unmapped")]
    return {"known": len(rows), "unmapped": len(unmapped), "keys": unmapped}
