"""``doctor_v2`` R1–R10 as disposition rules (retirement row 29; operator 06:07Z).

MIGRATION.md deletes ``docs/doctor_v2_rules.toml`` only when "R1–R10 become
disposition rules with the same ids". This module is that port: the doctor's
deterministic failure table runs as a rule stage of the disposition walk --
same ids (``R1``..``R10``), same file (the TOML stays the ONE source of rule
definitions until the delete phase), same first-match order, same per-signature
retry-cap upgrade -- decided from a row's failure evidence with no model call
anywhere in it.

What the doctor did, and what this preserves:

* ``doctor_v2.collect_evidence`` builds the bounded evidence snapshot (the
  same normalised signature, the same evidence keys, the same bs_audit line);
* ``doctor_v2.decide_rules`` is the first-match table with its retry guard
  (``release_to_queue`` at the per-signature cap becomes an escalation);
* the rule ids and their notes are read from the same TOML the doctor reads
  (``docs/doctor_v2_rules.toml``): one source, byte-identical rules.

What maps onto the loop's vocabulary (the only translation, made once and
pinned by test): the v2 actions become the disposition actions that execute or
record them -- ``release_to_queue`` -> ``requeue_elsewhere`` (the bus requeue;
MIGRATION phase 4's own acceptance metric is "same-host retry after host fault
= 0", so the loop's release never re-offers the failed host even where a rule
said ``retry_scope = same_host`` -- the doctor's ``apply_release`` ignored
``retry_scope`` entirely, so no doctor behaviour is lost) and ``escalate`` ->
``wait`` (the park). On the rows this stage classifies -- the engine's parked
failures, the only rows it touches -- the doctor's escalation and the loop's
park are one outcome: a human decides and nothing is retried blindly. The
operator's pinned contract is that "a failed row waits for the human retry",
and ``ask_human`` on a dead row would not wait: the decision logic's
``job_closed`` rule decides a dead job's question at once (decision_logic
rule 3), so the row would stop waiting the moment it was escalated. The park
keeps the wait; the table's rule id, reason and evidence ride the decision as
the classification (``evidence.v2_action`` keeps the doctor's own verb). The v2
action, retry scope, max_retries and note travel in the evidence so the
decision audits without re-deriving the row.

Where it sits in the walk: one of the disposition tick's rule stages (the
dead-letter / protection / unpushed-head / clobbered stages' sibling), for
failure rows only, lane-B and owner-lane rows never, bounded by
``HIVE_CP_V2_RULES_PER_TICK`` like every stage. The deterministic table is
first-match and runs on the engine's parked failures (its ``terminal`` wait
default) only -- every operator-tuned engine rule keeps its rows, and a row no
rule matches keeps the engine's own decision.

Row shapes: a direct caller passes the bus row (``result`` and all). The tick's
rows are ``runner.lifecycle_rows`` reconstructions -- the failure text lives in
the flattened ``output_tail`` fact, the failure reason in the copied
``failure_reason`` fact, and whether the run recorded commits in ``has_commits``
-- and :func:`_evidence_job` rebuilds those facts into the fields the doctor's
evidence reader already reads, so the same table matches the same text on
either path.
"""

from __future__ import annotations

import os
import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from hive.core import doctor_core
from hive.cp import disposition, sweep_kit
from hive.workers import doctor_v2

LOOP = "disposition"
#: The doctor's own rule file: the SAME table the cascade runs, until the
#: migration's delete phase moves the rules here for good.
RULES_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.dirname(__file__))), "docs", "doctor_v2_rules.toml"
)

#: The v2 action vocabulary -> the disposition actions that execute or record
#: them. The doctor's executor (``apply_release`` -> ``_release_job``) ignored
#: ``retry_scope``, and the loop's release hardens same-host retries away per
#: MIGRATION phase 4 ("same-host retry after host fault = 0"). ``escalate`` ->
#: the park (see the module docstring: on a parked failure the escalation and
#: the wait are one outcome, and the operator's contract is the wait). An
#: unknown v2 action is fail-safe: a question, so a human sees it.
ACTION_MAP = {
    "release_to_queue": disposition.Action.REQUEUE_ELSEWHERE.value,
    "escalate": disposition.Action.WAIT.value,
}
#: The tier each mapped action decides: a park or an execution is automatic;
#: only a question (the unknown-action fail-safe) needs approval.
ACTION_TIER = {
    disposition.Action.REQUEUE_ELSEWHERE.value: "automatic",
    disposition.Action.WAIT.value: "automatic",
}
_UNKNOWN_ACTION = disposition.Action.ASK_HUMAN.value
#: The rows the table classifies -- the population the doctor fed it
#: (``fetch_failed_jobs_for_kind`` = ``GET /v1/jobs?status=failed``), plus the
#: delivered-run failure status the walk treats as failure-class.
STATUSES = frozenset({"failed", "failed_completion"})

_TAG_SUFFIX = re.compile(r"\s*\[.*?\]\s*$")

_rules_cache: dict[str, list[dict[str, Any]]] = {}


def load_rules(path: str | None = None) -> list[dict[str, Any]]:
    """The ordered R1–R10 table from the doctor's TOML (cached per path)."""
    key = str(path or RULES_PATH)
    if key not in _rules_cache:
        _rules_cache[key] = doctor_v2.load_rules(key)
    return _rules_cache[key]


def tier_for(action: str) -> str:
    """The tier this rule action decides (an unknown action is not automatic)."""
    return ACTION_TIER.get(str(action), disposition.Tier.APPROVAL.value)


def emittable_pairs(rules: Sequence[Mapping[str, Any]] | None = None) -> tuple[tuple[str, str], ...]:
    """Every ``(rule, action)`` key the family can emit, the cap upgrade included."""
    pairs: list[tuple[str, str]] = []
    for rule in load_rules() if rules is None else rules:
        rid = str(rule.get("id") or "")
        v2_action = str(rule.get("action") or "")
        action = ACTION_MAP.get(v2_action, _UNKNOWN_ACTION)
        pairs.append((rid, action))
        if v2_action == "release_to_queue":
            # decide_rules upgrades a release to an escalation at the retry cap
            pairs.append((rid, ACTION_MAP["escalate"]))
    return tuple(pairs)


#: Resolved at import (the doctor loads its rules at import too). A missing
#: or unreadable rule file is not a dead loop (review 2026-11-10): the pairs
#: stay empty and the table classifies nothing until the file is back.
try:
    EMITTABLE = emittable_pairs()
except Exception:  # noqa: BLE001 - the import must survive its doc file
    EMITTABLE = ()


def _base_kind(row: Mapping[str, Any]) -> str:
    """The row's kind minus any ``[tag]`` suffix -- the doctor's failed-list key."""
    return _TAG_SUFFIX.sub("", str(row.get("kind") or "")).strip()


def _evidence_job(row: Mapping[str, Any]) -> dict[str, Any]:
    """The row as ``doctor_v2`` evidence sees it (bus rows pass through).

    A direct caller passes the bus row (``result`` and all). The tick's rows
    are ``runner.lifecycle_rows`` reconstructions: ``result`` is gone, the
    failure text is the flattened ``output_tail`` fact (the result's error and
    tail plus the teardown's error/detail), the failure reason is the copied
    ``failure_reason`` fact, and whether the run recorded commits is the
    ``has_commits`` fact. This rebuilds exactly those facts into the fields the
    doctor's evidence reader already reads (``job["error"]``, the job-level
    ``failure_reason``, and the result's ``commits``/``output`` for bs_audit),
    so one table matches one text on either path.
    """
    job = dict(row)
    result = job.get("result")
    if isinstance(result, (Mapping, str)):
        return job
    tail = str(job.get("output_tail") or "").strip()
    if tail and not str(job.get("error") or ""):
        job["error"] = tail
    if row.get("has_commits") is True:
        # bs_audit's "recorded commits" answer (the lifecycle's ``has_commits``).
        # The recorded output rides BESIDE the commits (review 2026-11-10: a
        # confabulated summary in the tail must not vanish behind them).
        job["result"] = {"commits": ["<recorded>"]}
        if tail:
            job["result"]["output"] = tail
    elif tail:
        # the recorded output bs_audit classifies (the doctor had ``summary``;
        # the tick has the flattened failure text).
        job["result"] = {"output": tail}
    return job


def prior_actions_from(rows: Iterable[Mapping[str, Any]], row: Mapping[str, Any]) -> tuple[dict[str, Any], ...]:
    """Recorded failure signatures of this row's kind -- the doctor's failed-list prior.

    The doctor fed ``decide_rules`` every failed result of the base kind that
    carried a ``signature`` (the target's own included); this reads the same
    recorded signatures from the rows the tick already has (a top-level
    ``signature`` fact counts too -- the lifecycle copy carries the stamp a
    previous release wrote on ``result``). The doctor's SECOND prior source,
    its durable per-signature resubmit counter, is :func:`durable_resubmits`.
    """
    base = _base_kind(row)
    prior: list[dict[str, Any]] = []
    for other in rows:
        if _base_kind(other) != base:
            continue
        result = other.get("result")
        result = result if isinstance(result, Mapping) else {}
        signature = result.get("signature") or other.get("signature")
        if isinstance(signature, str) and signature:
            prior.append({"signature": signature, "action": result.get("action")})
    return tuple(prior)


def durable_resubmits(base_kind: str, signature: str) -> int:
    """The doctor's own durable per-signature resubmit count (read-only).

    ``doctor_core.record_signature_resubmit`` stamps one entry per EXECUTED
    release (``process_triage_job`` stamps when a release really requeued, and
    the triage loop runs that cascade live), over a 30-day window; this reads
    the same counter with the doctor's own reader, so the loop's retry cap is
    the doctor's retry cap -- one source, one TTL, fed by whichever path
    released.
    """
    return len(doctor_core.signature_resubmits(base_kind, signature))


def record_release_stamp(entry: Mapping[str, Any]) -> bool:
    """Stamp the doctor's durable resubmit counter after an EXECUTED release.

    ``process_triage_job`` stamps when its own release requeues (L5070); the
    loop's shared ``requeue_elsewhere`` handler stamps here when the entry
    carries the v2 family's evidence -- so whichever path released feeds one
    guard, and the per-signature retry cap trips on the loop path too. The
    handler only runs live, so a dry-run observation never stamps, exactly as
    the doctor stamped only real resubmits. An entry without the v2 evidence
    (no ``v2_action``/``signature``) never stamps. The tick path appends the
    evidence at the ENTRY's top level (``runner``'s shape); the ``outcome``
    fallback serves a caller that nested it there -- both shapes are read on
    purpose (review 2026-11-10).
    """
    evidence = entry.get("evidence")
    if not isinstance(evidence, Mapping):
        outcome = entry.get("outcome")
        evidence = outcome.get("evidence") if isinstance(outcome, Mapping) else None
    if not isinstance(evidence, Mapping):
        return False
    if str(evidence.get("v2_action") or "") != "release_to_queue":
        return False
    signature = evidence.get("signature")
    if not isinstance(signature, str) or not signature:
        return False
    base = _base_kind({"kind": evidence.get("kind")})
    if not base:
        return False
    doctor_core.record_signature_resubmit(base, signature)
    return True


def v2_rule_decision(
    row: Mapping[str, Any],
    *,
    rules: Sequence[Mapping[str, Any]] | None = None,
    prior_actions: Sequence[Mapping[str, Any]] = (),
    retry_cap: int | None = None,
    resubmit_stamps: Any = None,
) -> dict[str, Any] | None:
    """``{"rule", "action", "reason", "evidence"}`` for a failure row, or None.

    The R1–R10 table over the row's bounded evidence, first match wins, with
    the doctor's per-signature retry guard (a release at the cap becomes an
    escalation under the SAME rule id). ``rule`` is the rule's own id -- R1..R10
    exactly as the TOML names them. ``action`` is the mapped disposition action
    (see :data:`ACTION_MAP`); the v2 action, retry scope, max_retries and note
    travel in ``evidence`` so the decision audits without the row.

    ``None`` is every row the rule family never touches: not a failure row,
    lane B (never ours), or an owner-lane row (:func:`disposition.dlq_protected`
    -- reported only, never remediated). A row no rule matches also answers
    ``None``: the engine's own ladders decide it.
    """
    status = str(row.get("status") or "")
    if status not in STATUSES:
        return None
    if disposition._lane_b_row(row) or row.get("lane_b_excluded") is True:
        return None
    if disposition.dlq_protected(row):
        return None
    # the doctor's own two-source prior (_doctor_v2_decision): the failed
    # results carrying a signature, then one synthetic prior per durable
    # resubmit stamp of this signature -- collected twice, because the stamps
    # are keyed by the signature the first collect computes.
    stamps = durable_resubmits if resubmit_stamps is None else resubmit_stamps
    snapshot = doctor_v2.collect_evidence(_evidence_job(row), prior_actions=prior_actions)
    counted = max(0, int(stamps(_base_kind(row), snapshot.signature)))
    if counted:
        prior_actions = tuple(prior_actions) + (
            {"signature": snapshot.signature, "action": "release_to_queue"},
        ) * counted
        snapshot = doctor_v2.collect_evidence(_evidence_job(row), prior_actions=prior_actions)
    decision = doctor_v2.decide_rules(
        snapshot,
        list(load_rules() if rules is None else rules),
        retry_cap=retry_cap,
    )
    if decision is None:
        return None
    action = ACTION_MAP.get(decision.action, _UNKNOWN_ACTION)
    return {
        "rule": decision.rule_id,
        "action": action,
        "reason": decision.reason,
        "evidence": {
            "rule_id": decision.rule_id,
            "v2_action": decision.action,
            "retry_scope": decision.retry_scope,
            "max_retries": decision.max_retries,
            "signature": decision.signature,
            "evidence_quote": decision.evidence_quote or doctor_v2.evidence_lines(snapshot),
            "note": next(
                (str(r.get("note") or "") for r in load_rules() if str(r.get("id") or "") == decision.rule_id),
                "",
            ),
            "status": status,
            "kind": row.get("kind") or None,
            "repo": row.get("repo") or None,
        },
    }



def decision_for(
    row: Mapping[str, Any],
    *,
    rules: Sequence[Mapping[str, Any]] | None = None,
    prior_actions: Sequence[Mapping[str, Any]] = (),
    retry_cap: int | None = None,
    resubmit_stamps: Any = None,
) -> sweep_kit.Decision | None:
    """A kit :class:`~hive.cp.sweep_kit.Decision` for a failure row, or None.

    :func:`v2_rule_decision` classifies the row exactly as always (the pinned
    twin: same table, same retry guard, same evidence); this maps its answer
    onto the sweep kit's typed effects so the answer IS the entry
    (``Decision.as_entry``) and the runner no longer hand-builds one:
    ``requeue_elsewhere`` -> :class:`~hive.cp.sweep_kit.Requeue` (the release
    back on the bus, its reason on the effect), the escalation's ``wait`` ->
    :class:`~hive.cp.sweep_kit.Park` carrying the entry's old outcome payload
    (``{"v2_rule", "v2_action"}``) verbatim as the evidence that justified it,
    and the unknown-action fail-safe -> :class:`~hive.cp.sweep_kit.Escalate`
    (a question, so a human sees it). The inputs and the
    ``(job_id, rule, action)`` identity are byte-stable, and the top-level
    ``evidence`` the requeue stamp and the protection guard read rides the
    entry unchanged. ``None`` answers are every row the rule family never
    touches (see the twin).
    """
    v2 = v2_rule_decision(
        row,
        rules=rules,
        prior_actions=prior_actions,
        retry_cap=retry_cap,
        resubmit_stamps=resubmit_stamps,
    )
    if v2 is None:
        return None
    action = str(v2["action"])
    reason = str(v2["reason"])
    ev = dict(v2["evidence"])
    if action == disposition.Action.REQUEUE_ELSEWHERE.value:
        effect: sweep_kit.Effect = sweep_kit.Requeue(action=action, reason=reason)
    elif action == disposition.Action.WAIT.value:
        effect = sweep_kit.Park(
            action=action,
            reason=reason,
            evidence={"v2_rule": v2["rule"], "v2_action": ev["v2_action"]},
        )
    else:
        # the fail-safe: ACTION_MAP answered the unknown v2 verb with ASK_HUMAN
        # (the raw verb stays in evidence.v2_action) -- a question, so a human
        # sees it. The constant is named so the effect can never carry a raw
        # v2 verb as its execution name.
        effect = sweep_kit.Escalate(action=disposition.Action.ASK_HUMAN.value, question=reason)
    return sweep_kit.Decision(
        loop=LOOP,
        rule=v2["rule"],
        action=effect.action,
        row=dict(row),
        inputs={
            "repo": row.get("repo") or None,
            "status": row.get("status") or None,
            "reason": reason,
            "evidence": ev,
        },
        effect=effect,
        evidence=ev,
    )
