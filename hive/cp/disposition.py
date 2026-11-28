"""Disposition engine: every stuck row ends in an automatic action or a
named human question with an owner, a deadline and a reason.

This replaces "classification that does not drive action" (logjam 10) and
the needs-review rows that sit forever after reruns are exhausted (logjam 4).

The engine is a *total* function over :class:`RowFacts`: tests enumerate the
whole fact space and assert there is no input for which it returns nothing,
and that every row older than its state's timeout either gets an automatic
action or a question addressed to a named owner.

Design rules encoded here:

* Each lifecycle state has exactly one owning loop and a timeout. A row that
  exceeds the timeout escalates (owner question) unless an automatic remedy
  exists. ``Disposition.escalate_at`` is always populated.
* Automatic remedies are tiered (``Tier``): AUTO runs unattended; APPROVAL
  requires an operator click; NEVER is never automatic (flipping a lane
  to apply mode, reimage/reboot, key placement, force-push to the primary
  forge, spending past caps, LLM supervisor live).
* Empty deliveries: rerun once on a *different* model family, then a
  different host; after that close with evidence or re-plan by splitting.
* Fix exhausted: re-plan with a different family once; then split the task
  when the diff is large; then a precise human question naming the row, the
  attempts and the last failure.
* Stale approval / verdict-only descendant: re-prove descent; if the delta is
  non-code, carry the verdict; otherwise ask for a delta review (not a full
  re-review).
* Superseded work (2026-11-04): a row whose head is already in its target, or
  whose branch root has a newer terminal row, is CLOSE_WITH_EVIDENCE. It is
  never put back through the rework ladder that produced the
  ``request_changes -> r1 -> r1-r1`` chains. Decided only from facts the runner
  supplies; with no fact the rule is inert.
* Worker/daemon faults (2026-11-04, narrowed 2026-11-05): a result that says
  the author never ran (``no review chunks were generated``, a cancel the zoder
  daemon never acknowledged, or a daemon that refused the session with
  ``session_limit``) is REQUEUE_ELSEWHERE, never an author failure -- but only
  when the row's OWN text carries no author outcome (a ``finalizer=`` verdict,
  a delivery statement, a review verdict, a rejected push) and the run spent
  ZERO. zoder prints the cancel line as routine cleanup, so without both proofs
  delivered rows were requeued as daemon faults (operator, live 2026-11-05).
  A claiming host with two such faults in an hour is reported as a
  ``quarantine_candidate`` in the decision; the rule changes no host.
* Freebuff lineage (2026-11-05): a failed or needs-review row on a
  ``freebuff/`` branch whose result says ``ai_attribution_trailer`` carries
  commits by a non-configured identity that came in with the branch. No rerun
  can fix that, so it is a question to the ``extraction`` owner (land via
  extraction onto a fresh branch off the target, or abandon), never a requeue.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from hive.cp import bus_client, sweep_kit

#: The owner's lane, however the repo is written (``owner/repo``, ``repo.git``,
#: a git URL). One definition, so the two doctor-port rules and the live floor
#: can never disagree about which repositories are excluded.
LANE_B_REPOS = frozenset({"riskyeats", "etlantis", "calliope"})


def _repo_name(value: Any) -> str:
    """The repository name out of a repo field, in any of its written forms.

    ``owner/repo``, ``owner/repo.git``, a plain ``repo``, or a git URL
    (``ssh://host/owner/repo.git``, ``git@host:owner/repo``, ``https://host/owner/repo``)
    all answer the last path segment without the ``.git`` suffix. Empty when
    the field is empty; never raises.
    """
    text = str(value or "").strip()
    if not text:
        return ""
    if "://" in text:
        text = text.split("://", 1)[1]
    if "@" in text and ":" in text and "/" not in text.split("@", 1)[0]:
        text = text.split(":", 1)[1]  # git@host:owner/repo
    return text.rsplit("/", 1)[-1].removesuffix(".git").lower()


def _lane_b_row(row: Mapping[str, Any]) -> bool:
    """Whether no automatic rule may touch this row: the flag, or the repo name."""
    if row.get("lane_b_excluded") is True:
        return True
    if bus_client.exclusion_reason(row or {}) != "":
        return True
    return _repo_name(row.get("repo")) in LANE_B_REPOS


#: Dead-letter remediation (2026-11-07, doctor retirement item 11). The doctor's
#: ``handle_dead_letter_queue`` classified a dead-letter row and resubmitted or
#: removed it; the lifecycle maps dead-letter to ``closed``, so the disposition
#: engine handles these rows before that state filter.
RULE_DEAD_LETTER = "dead_letter_remediation"
ACT_RESUBMIT_DEAD_LETTER = "resubmit_dead_letter"
ACT_REMOVE_DEAD_LETTER = "remove_dead_letter"
ACT_DLQ_NEEDS_REVIEW = "dlq_needs_review"
#: The status the needs-review retag writes (``live_registry.mark_dead_letter_needs_review``
#: re-tags to its ``DLQ_NEEDS_REVIEW_STATUS``; the decision's ``WriteFields``
#: updates carry the same value). The literal lives here because live_registry
#: imports this module, never the other way around.
DLQ_RETAG_STATUS = "failed"
#: Permanently unschedulable declines -> remove (the row can never run anywhere).
DLQ_UNSCHEDULABLE_PREFIXES = (
    "no_workspace_for_kind",
    "no_workspace_for_repo",
    "no_repo_mapping",
    "malformed_job_id",
    "invalid_head_branch",
    "invalid_base_branch",
    "branch_not_found",
)
#: Transient / infrastructure failures -> resubmit while the submitter's retry budget allows it.
DLQ_TRANSIENT_RE = re.compile(
    r"timed?\s*out|timeout|rate.?limit|\b429\b|too many requests|"
    r"oom|out of memory|killed|signal\s*9|\b137\b|"
    r"connection (reset|refused|aborted)|broken pipe|"
    r"temporar|unavailable|\b50[0-9]\b|bad gateway|gateway time",
    re.IGNORECASE,
)
#: The free-text keys a dead-letter row leaves its failure in. The same list the
#: doctor's ``classify_dead_letter`` joined, so a row it removed is a row this
#: rule removes.
DLQ_TEXT_KEYS = ("failure_text", "last_decline_reason", "error", "failure_reason", "note", "stderr", "stdout", "raw")


def _retry_budget(row: Mapping[str, Any]) -> tuple[int, int] | None:
    """``(max_retries, retry_count)`` when the row's budget is readable, else None.

    ``None`` means UNREADABLE, never "no budget left": a missing, non-numeric or
    boolean field is not a refusal, and reading a missing ``max_retries`` as a
    zero budget would silently stop every doctor-path resubmit (review
    2026-11-08). Only a readable, non-positive maximum is a spent budget. A
    missing ``retry_count`` beside a readable maximum is zero attempts, which is
    the only reading that does not invent a spend.
    """
    maximum, count = row.get("max_retries"), row.get("retry_count")
    if isinstance(maximum, bool) or isinstance(count, bool) or maximum is None:
        return None
    try:
        maximum = int(maximum)
        count = 0 if count is None else int(count)
    except (TypeError, ValueError):
        return None
    return max(maximum, 0), max(count, 0)


def _retry_budget_left(row: Mapping[str, Any]) -> bool:
    """Whether the submitter allowed another attempt (an unreadable budget is not a refusal)."""
    budget = _retry_budget(row)
    if budget is None:
        return True
    maximum, count = budget
    return maximum > 0 and count < maximum


def dlq_protected(row: Mapping[str, Any]) -> str:
    """Why a dead-letter row belongs to an owner who handles it: their reason, or ``""``.

    The doctor's ``dlq_protected``: a kind under an owner's prefix
    (``DLQ_PROTECT_KIND_PREFIXES``) or a project an owner named
    (``DLQ_PROTECT_PROJECTS``). Such a row is REPORTED and never remediated, so
    the rule answers ``None`` for it -- neither resubmit nor remove.
    """
    kind = str(row.get("kind") or "")
    prefixes = [p.strip() for p in os.environ.get("DLQ_PROTECT_KIND_PREFIXES", "").split(",") if p.strip()]
    protected_kind = next((p for p in prefixes if kind.startswith(p)), "")
    if protected_kind:
        return f"owner_kind:{protected_kind}"
    projects = {p.strip() for p in os.environ.get("DLQ_PROTECT_PROJECTS", "").split(",") if p.strip()}
    project = str(row.get("project") or "")
    if project and project in projects:
        return f"owner_project:{project}"
    return ""


def _budget_evidence(budget: tuple[int, int] | None) -> dict[str, Any] | None:
    """A retry budget as evidence (``{"max_retries", "retry_count"}``), or None when unreadable."""
    if budget is None:
        return None
    return {"max_retries": budget[0], "retry_count": budget[1]}


def dead_letter_decision(row: Mapping[str, Any], children: Any = None) -> sweep_kit.Decision | None:
    """A kit :class:`~hive.cp.sweep_kit.Decision` for a dead-letter row, or None.

    The doctor's ``classify_dead_letter`` as a control-plane rule (2026-11-08):

    * a permanently unschedulable decline -> ``remove_dead_letter`` (the row can
      never run anywhere), except ``invalid_head_branch``, which the doctor's
      decline table resubmits once with a sanitized head (row 31,
      :mod:`hive.cp.dlq_resubmit`) and removes only when that resubmit declined;
    * a transient/infrastructure failure -> ``resubmit_dead_letter`` while the
      submitter's retry budget still allows an attempt, else
      ``dlq_needs_review`` (re-tag the row for a human: it must never be re-run
      on the submitter's behalf);
    * anything else -> ``dlq_needs_review`` ("unclassified"): the doctor
      re-tagged it rather than guessing, and so does this rule.

    ``None`` is the one row the rule never touches: the owner's lane, or a row
    an owner asked to be REPORTED only (:func:`dlq_protected`). The typed
    effect is the mapping the dead-letter sweep's migration landed with
    (``Resubmit`` / ``Close`` / ``WriteFields``); ``inputs`` carry the reason
    and the evidence it was read from, including which text matched, so the
    decision can be audited without the row. The answer IS the entry
    (``Decision.as_entry``) -- the runner no longer hand-builds one.
    """
    if str(row.get("status") or "") != "dead-letter":
        return None
    if _lane_b_row(row):
        return None
    if dlq_protected(row):
        return None
    text = " ".join(str(row.get(key) or "") for key in DLQ_TEXT_KEYS)
    lowered = text.lower()
    evidence: dict[str, Any] = {
        "status": "dead-letter",
        "repo": row.get("repo") or None,
        "kind": row.get("kind") or None,
        "project": row.get("project") or None,
        "text": text[:400],
    }

    def _decision(
        reason: str, effect: sweep_kit.Effect, ev: dict[str, Any], *, rule: str = RULE_DEAD_LETTER
    ) -> sweep_kit.Decision:
        return sweep_kit.Decision(
            loop="disposition",
            rule=rule,
            action=effect.action,
            row=row,
            inputs={
                "repo": row.get("repo") or None,
                "status": "dead-letter",
                "reason": reason,
                "evidence": ev,
            },
            effect=effect,
            evidence=ev,
        )

    # Row 31 (2026-11-11): an ``invalid_head_branch`` decline is resubmitted ONCE with the sanitized head
    # (the doctor's decline table, ``hive.cp.dlq_resubmit``); the row is removed only after that resubmit
    # declined again. Read before the prefix table because the reason may sit under ``result`` on a bus
    # row and in ``failure_text`` on a lifecycle row. ``children`` are the row's bus children when known.
    # The table answers a dict; its three verbs map onto the kit effects below (merge 2026-11-12).
    from hive.cp import dlq_resubmit  # local: it imports this module

    sanitized = dlq_resubmit.decision(row, children)
    if sanitized is not None:
        reason = str(sanitized.get("reason") or "")
        ev = {**evidence, "unschedulable": "invalid_head_branch", **(sanitized.get("evidence") or {})}
        action = str(sanitized.get("action") or "")
        if action == ACT_REMOVE_DEAD_LETTER:
            effect: sweep_kit.Effect = sweep_kit.Close(
                action=action,
                evidence={"reason": reason, "dead_letter_reason": reason},
            )
        elif action == Action.WAIT.value:
            effect = sweep_kit.Park(action=action, reason=reason, evidence=ev)
        else:  # dlq_resubmit.ACT_RESUBMIT_SANITIZED: the once-only sanitized-head resubmit
            effect = sweep_kit.Resubmit(action=action, reason=reason)
        return _decision(reason, effect, ev, rule=str(sanitized.get("rule") or RULE_DEAD_LETTER))
    for prefix in DLQ_UNSCHEDULABLE_PREFIXES:
        if prefix in lowered:
            reason = f"unschedulable:{prefix}"
            return _decision(
                reason,
                sweep_kit.Close(
                    action=ACT_REMOVE_DEAD_LETTER,
                    evidence={"reason": reason, "dead_letter_reason": reason},
                ),
                {**evidence, "unschedulable": prefix},
            )
    transient = DLQ_TRANSIENT_RE.search(text)
    if transient is not None:
        budget = _retry_budget(row)
        ev = {
            **evidence,
            "transient": transient.group(0).lower(),
            "retry_budget": _budget_evidence(budget),
        }
        if _retry_budget_left(row):
            return _decision(
                "transient-infra-failure",
                sweep_kit.Resubmit(action=ACT_RESUBMIT_DEAD_LETTER, reason="transient-infra-failure"),
                ev,
            )
        # The budget is spent (or the row is its last attempt): resubmitting
        # would override the submitter's own limit, so the row is re-tagged for
        # a human instead.
        exhausted = (
            f"retry-budget-exhausted ({budget[1]}/{budget[0]})"
            if budget is not None
            else "retry-budget-exhausted (unreadable)"
        )
        return _decision(
            exhausted,
            sweep_kit.WriteFields(
                action=ACT_DLQ_NEEDS_REVIEW,
                updates={"status": DLQ_RETAG_STATUS, "reason": exhausted, "dead_letter_reason": exhausted},
            ),
            ev,
        )
    return _decision(
        "unclassified",
        sweep_kit.WriteFields(
            action=ACT_DLQ_NEEDS_REVIEW,
            updates={"status": DLQ_RETAG_STATUS, "reason": "unclassified", "dead_letter_reason": "unclassified"},
        ),
        {**evidence, "transient": None, "unschedulable": None},
    )


#: A worker that modified another session's checkout fails the attempt with
#: this reason; the attempt delivered nothing. The doctor's deterministic
#: protection-violation path (no model in it): purge the empty failed row and
#: re-dispatch the same work, never to the offending host.
RULE_PROTECTION_VIOLATION = "protection_violation"
ACT_REMEDIATE_PROTECTION = "remediate_protection_violation"
PROTECTION_FAILURE_REASON = "protection_violation"
#: The doctor's marker sentence; the path it names is the evidence, bounded the
#: same way the doctor bounded it (``\S+``).
PROTECTION_ERROR_RE = re.compile(r"driver modified another session's checkout:\s*(\S+)")
#: How many times an original job id may be re-dispatched (the doctor's
#: ``VIOLATION_MAX_RETRIES``); one is the default, so a violation cannot chain.
PROTECTION_MAX_RETRIES_DEFAULT = 1
#: The bus statuses a protection violation is remediated on: the attempt is over
#: and it delivered nothing. A live (queued/claimed/running) row is never purged.
PROTECTION_STATUSES = frozenset({"failed", "failed_completion", "dead-letter"})
#: The fields whose text the violation marker is read from, on the row and under
#: its ``result`` -- the doctor read exactly these.
PROTECTION_ERROR_FIELDS = ("error", "failure_text", "failure_reason", "note", "stderr", "stdout")


def protection_max_retries(env: Mapping[str, str] | None = None) -> int:
    """``HIVE_CP_PROTECTION_MAX_RETRIES``: the re-dispatch cap per original job (>= 1)."""
    raw = str((os.environ if env is None else env).get("HIVE_CP_PROTECTION_MAX_RETRIES") or "").strip()
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return PROTECTION_MAX_RETRIES_DEFAULT
    return value if value >= 1 else PROTECTION_MAX_RETRIES_DEFAULT


def _protection_texts(row: Mapping[str, Any]) -> list[str]:
    """Every text field the violation marker may appear in (the row's, then its result's)."""
    result = row.get("result") if isinstance(row.get("result"), Mapping) else {}
    texts = [str(row.get(key) or "") for key in PROTECTION_ERROR_FIELDS]
    texts.extend(str(result.get(key) or "") for key in PROTECTION_ERROR_FIELDS)
    texts.append(str(row.get("failure_text") or ""))
    return [text for text in texts if text]


def is_protection_violation(row: Mapping[str, Any]) -> bool:
    """Whether the row's run failed because it touched another session's checkout.

    Two proofs, the doctor's own (``doctor.is_protection_violation``):

    * a ``failure_reason`` that IS the token, on the row or under ``result``
      (an exact, case-insensitive match -- not a substring: a row whose text
      merely mentions a ``protection_violation`` policy is not a violation);
    * the doctor's marker sentence (``driver modified another session's
      checkout: <path>``) anywhere in the row's error text, which only the
      violation path ever writes.
    """
    result = row.get("result") if isinstance(row.get("result"), Mapping) else {}
    for value in (row.get("failure_reason"), result.get("failure_reason")):
        if str(value or "").strip().lower() == PROTECTION_FAILURE_REASON:
            return True
    return any(PROTECTION_ERROR_RE.search(text) for text in _protection_texts(row))


def protection_offending_path(row: Mapping[str, Any]) -> str:
    """The checkout path named in ``driver modified another session's checkout: <path>``, or ``""``."""
    for text in _protection_texts(row):
        match = PROTECTION_ERROR_RE.search(text)
        if match:
            return match.group(1)
    return ""


def protection_offending_host(row: Mapping[str, Any]) -> str:
    """The host the violation is attributed to: the claim urn's host, or ``""`` (unknown).

    Only ``urn:agent:<kind>:<host>:<session>`` (or a row that already carries
    ``claimed_host``) names a host. An unparseable claim is NOT a guess: the
    handler refuses to re-dispatch without one, exactly as the doctor did.
    """
    host = str(row.get("claimed_host") or "").strip().lower()
    if host:
        return host
    for urn in (row.get("claimed_by"), row.get("claimed_agent"), row.get("submitter_urn")):
        urn = str(urn or "")
        if not urn:
            continue
        match = re.search(r"urn:agent:[^:]+:([^:/]+)", urn)
        if match:
            return match.group(1).lower()
    return ""


def protection_violation_decision(row: Mapping[str, Any]) -> sweep_kit.Decision | None:
    """A kit :class:`~hive.cp.sweep_kit.Decision` for a protection violation, or None.

    ``None`` (no decision, no action) when:

    * the row is not a protection violation at all;
    * the row is not a finished, empty attempt (``PROTECTION_STATUSES``): a live
      row is never purged;
    * the row carries commits: the commits are real work somebody must look at,
      so nothing here purges or re-dispatches it;
    * the row belongs to the owner's lane.

    Otherwise ``remediate_protection_violation`` (a typed ``Requeue``) with the
    offending host and path as evidence. The host may be empty in the evidence:
    the handler then purges and refuses to re-dispatch rather than guess a
    machine. ``original_job_id`` rides the evidence here (the runner used to
    splice it in when it hand-built the entry; the answer IS the entry now).
    """
    if not is_protection_violation(row):
        return None
    if str(row.get("status") or "") not in PROTECTION_STATUSES:
        return None
    result = row.get("result") if isinstance(row.get("result"), Mapping) else {}
    if row.get("has_commits") is True or bool(result.get("commits")):
        return None
    if _lane_b_row(row):
        return None
    host = protection_offending_host(row)
    path = protection_offending_path(row)
    reason = (
        f"protection_violation on {host or 'an unknown host'}"
        + (f" (checkout {path})" if path else "")
        + "; purge the empty row and re-dispatch elsewhere"
    )
    evidence: dict[str, Any] = {
        "failure_reason": PROTECTION_FAILURE_REASON,
        "offending_host": host or None,
        "offending_path": path or None,
        "max_retries": protection_max_retries(),
        "original_job_id": str(row.get("job_id") or ""),
    }
    return sweep_kit.Decision(
        loop="disposition",
        rule=RULE_PROTECTION_VIOLATION,
        action=ACT_REMEDIATE_PROTECTION,
        row=row,
        inputs={
            "repo": row.get("repo") or None,
            "status": row.get("status") or None,
            "reason": reason,
            "evidence": evidence,
        },
        effect=sweep_kit.Requeue(action=ACT_REMEDIATE_PROTECTION, reason=reason),
        evidence=evidence,
    )


#: S7 (2026-11-07): the run recorded commits but explicitly did not push them.
#: The doctor's lost-work continuation; the branch is at its base, so a redo on
#: the same branch is safe and never rewrites work.
RULE_UNPUSHED_HEAD = "unpushed_head"
ACT_REDO_SAME_BRANCH = "redo_same_branch"
#: Row 23 (2026-11-11), the doctor's lost-work supersede (``doctor_autonomy._not_pushed`` ->
#: ``_supersede``): a never-pushed head whose task a NEWER row delivered and landed is closed with
#: that row as evidence instead of being redone.
RULE_UNPUSHED_SUPERSEDED = "unpushed_head_superseded"
#: Shared with ``live_continuations.redo_spec``: the only durable marker the bus row carries for a redo job.
REDO_DESCRIPTION_PREFIX = "REDO on the same branch"
#: The bus statuses an unpushed run can be redone from (an empty status is the
#: lifecycle reconstruction that did not copy it: the handler re-reads the row).
UNPUSHED_STATUSES = frozenset({"failed", "failed_completion", "needs-review"})


def unpushed_head_decision(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """``{"action", "rule", "reason"}`` for a row whose commits were never pushed, or None.

    Only an EXPLICIT ``pushed: false`` is proof (an absent field means the runner
    never recorded the push, not that it failed). Lane B is never touched.

    Whether a redo was ALREADY attempted is not decided here: the job's
    description text is rewritable, so it cannot carry the single-retry limit
    (review 2026-11-08). The cap is enforced where the child's structured
    identity is visible -- ``hive.cp.live_continuations.redo_same_branch``
    counts the (job, head) redo children from the tick's own ``GET /v1/jobs``
    snapshot and refuses once one exists.
    """
    if row.get("pushed") is not False or row.get("has_commits") is not True:
        return None
    # The doctor's population (2026-11-11 port): a WORK row that ended without
    # its push -- failed, or delivered to needs-review. A review/verify/triage
    # report is never redone as a build, and a cancelled or done row is over.
    if str(row.get("kind") or "").startswith(("review:", "verify:", "triage:")):
        return None
    status = str(row.get("status") or "").strip()
    if status and status not in UNPUSHED_STATUSES:
        return None
    # The lane-B list is matched on the repo NAME too, however the field is
    # written (a path, a plain name, or a git URL): a row that names the
    # excluded repo as a URL must be excluded exactly like one that names it
    # plainly.
    if _lane_b_row(row):
        return None
    # The doctor redid lost work only when nothing newer carried it
    # (doctor_autonomy._not_pushed): a head already in the target is superseded
    # work (the engine's superseded rule closes it); a newer row of the same
    # series that DELIVERED and landed supersedes it too, and that close is
    # this rule's own (row 23: the doctor's ``_supersede``); a newer row of
    # the same branch that is still open is redoing it. A newer row that is
    # itself closed carries nothing.
    if row.get("head_merged_into_target") is True:
        return None
    if row.get("newer_row_landed") is True:
        # a landed newer row: never redone; closed here only with the delivered proof
        # (``lost_work_landed``), else left to the engine's kernel/image series rule
        return lost_work_superseded(row)
    newer = str(row.get("newer_row_state") or "").strip()
    if newer and newer != State.CLOSED.value:
        return None
    branch = str(row.get("head_branch") or "").strip()
    if not branch:
        return None
    if re.search(r"-r\d+$", branch):
        return None  # a legacy sibling is never redone; the handler would refuse it anyway
    return {
        "action": ACT_REDO_SAME_BRANCH,
        "rule": RULE_UNPUSHED_HEAD,
        "reason": "commits recorded but pushed=false; redo on the same branch",
    }


def lost_work_superseded(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """The close of a never-pushed head whose task a newer row landed, or None without the full proof.

    The runner's ``lost_work_landed`` fact says the landed row DELIVERED
    (``with_superseded``, ``newer_landed_sibling(delivered_only=True)``, the
    doctor's ``merged_sibling`` guard: an empty rerun's head is its base and is
    trivially "merged"), and ``superseded_by_landed_job`` / ``superseded_by_sha``
    name it. Without all three there is no proof, and a row without proof is
    neither closed nor redone (superseded work is never redone, the doctor's
    own order; a kernel/image row with an undelivered landed sibling is the
    engine's series rule). The evidence is what
    ``live_registry.close_with_evidence`` cancels the row with.
    """
    if row.get("lost_work_landed") is not True:
        return None
    landed_job = str(row.get("superseded_by_landed_job") or "").strip()
    landed_sha = str(row.get("superseded_by_sha") or "").strip()
    if not landed_job or not landed_sha:
        return None
    head = str(row.get("head_sha") or "").strip()
    return {
        "action": Action.CLOSE_WITH_EVIDENCE.value,
        "rule": RULE_UNPUSHED_SUPERSEDED,
        "reason": (
            f"commits recorded but never pushed (head {head[:12] or 'unknown'}); the newer row {landed_job} of the "
            f"same series delivered and landed at {landed_sha[:12]}: superseded, nothing the fleet holds is lost"
        ),
        "evidence": {
            "lost_work": True,
            "superseded_by_landed_job": landed_job,
            "superseded_by_sha": landed_sha,
            "repo_class": str(row.get("repo_class") or "normal"),
            "unpushed_head": head,
            "head_branch": str(row.get("head_branch") or ""),
        },
    }


class State(StrEnum):
    """Lifecycle states of a job/branch. One owner loop and timeout each."""

    QUEUED = "queued"
    PLACING = "placing"
    AUTHORING = "authoring"
    VERIFYING = "verifying"
    AWAITING_REVIEW = "awaiting_review"
    STALE_APPROVAL = "stale_approval"
    BLOCKED_INFRA = "blocked_infra"
    STALE_BASE = "stale_base"
    EMPTY_DELIVERY_WIP = "empty_delivery_wip"
    LANE_B_HOLD = "lane_b_hold"
    REVIEW_CHANGES = "review_changes_requested"
    CHECKING = "checking"
    IN_REVIEW = "in_review"
    MERGE_READY = "merge_ready"
    MERGING = "merging"
    MERGED = "merged"
    DEPLOYING = "deploying"
    DEPLOYED = "deployed"
    NEEDS_HUMAN = "needs_human"
    CLOSED = "closed"


class Loop(StrEnum):
    PLACER = "placer"
    WORKER = "worker"
    VERIFIER = "verifier"
    REVIEWER = "reviewer"
    MERGE_TRAIN = "merge_train"
    DEPLOYER = "deployer"
    DISPOSITION = "disposition"
    LANE_B = "lane_b"
    HUMAN = "human"


# state -> (owner loop, timeout minutes before the disposition engine acts)
OWNERSHIP: dict[State, tuple[Loop, float]] = {
    State.QUEUED: (Loop.PLACER, 30),
    State.PLACING: (Loop.PLACER, 15),
    State.AUTHORING: (Loop.WORKER, 120),
    State.VERIFYING: (Loop.VERIFIER, 90),
    State.AWAITING_REVIEW: (Loop.REVIEWER, 180),
    # INBOX 41: the states the triage table already knew. An approval for an
    # older head is a re-review, not a first review; a blocked review waits on
    # its environment, not on a verdict; a branch that no longer merges waits on
    # a rebase; an empty delivery is the disposition's WIP work; and lane B is
    # never ours.
    State.STALE_APPROVAL: (Loop.REVIEWER, 120),
    State.BLOCKED_INFRA: (Loop.REVIEWER, 180),
    State.STALE_BASE: (Loop.HUMAN, 24 * 60),
    State.EMPTY_DELIVERY_WIP: (Loop.DISPOSITION, 120),
    State.LANE_B_HOLD: (Loop.LANE_B, 24 * 60),
    State.REVIEW_CHANGES: (Loop.WORKER, 120),
    # a running child (2026-11-06): the build's own 90 min gate, the review's 180
    State.CHECKING: (Loop.VERIFIER, 90),
    State.IN_REVIEW: (Loop.REVIEWER, 180),
    State.MERGE_READY: (Loop.MERGE_TRAIN, 60),
    State.MERGING: (Loop.MERGE_TRAIN, 90),
    State.MERGED: (Loop.DEPLOYER, 240),
    State.DEPLOYING: (Loop.DEPLOYER, 30),
    State.DEPLOYED: (Loop.DISPOSITION, 0),
    State.NEEDS_HUMAN: (Loop.HUMAN, 24 * 60),
    State.CLOSED: (Loop.DISPOSITION, 0),
}


class Tier(StrEnum):
    AUTO = "automatic"
    APPROVAL = "needs_approval"
    NEVER = "never_automatic"


class Action(StrEnum):
    WAIT = "wait"
    PLACE_ELSEWHERE = "place_on_other_host"
    RELAX_PIN = "convert_pin_to_requirement"
    RERUN_OTHER_FAMILY = "rerun_with_other_model_family"
    RERUN_OTHER_HOST = "rerun_on_other_host"
    SPLIT_TASK = "split_task"
    CLOSE_WITH_EVIDENCE = "close_with_evidence"
    SUBMIT_REVIEW = "submit_review"
    DELTA_REVIEW = "submit_delta_review"
    #: re-verify a delivered head (2026-11-09): the same action the verifier
    #: loop's decider names; inert here until the orchestrator allow-lists it.
    SUBMIT_VERIFICATION = "submit_verification"
    CARRY_VERDICT = "carry_verdict_to_descendant"
    ACCEPT_LOW_FINDINGS = "merge_with_follow_up_issue"
    REBASE = "rebase_onto_target"
    RETARGET = "retarget_to_configured_branch"
    MERGE = "merge"
    DEPLOY = "deploy"
    ROLLBACK = "rollback"
    MARK_SUPERSEDED = "mark_superseded"
    REQUEUE_ELSEWHERE = "requeue_elsewhere"
    ASK_HUMAN = "ask_human"


# the 28 triage classes the production triage view emits (brief, logjam 10)
class Triage(StrEnum):
    ACTIONABLE = "actionable"
    SUPERSEDED = "superseded"
    STALE = "stale"
    EMPTY_DELIVERY = "empty_delivery"
    FIX_EXHAUSTED = "fix_exhausted"
    STALE_BASE = "stale_base"
    REVIEWER_UNAVAILABLE = "reviewer_unavailable"
    AWAITING_REVIEW = "awaiting_review"
    APPROVED_UNMERGED = "approved_unmerged"
    APPROVAL_NOT_PROVEN = "approval_not_proven"
    STALE_APPROVAL = "stale_approval"
    HEAD_MISMATCH = "review_head_mismatch"
    WEAK_APPROVAL = "weak_approval_no_quorum"
    TARGET_MISMATCH = "target_mismatch"
    REPO_NOT_CONFIGURED = "repo_not_configured"
    PROTECTED = "protected"
    DLQ_PROTECTED = "dlq_protected"
    BUDGET_SPENT = "budget_spent"
    CLONE_FAILED = "clone_failed"
    BRANCH_NOT_FOUND = "branch_not_found"
    DELIVERY_INTEGRITY = "delivery_integrity_check_failed"
    EVIDENCE_MISSING = "completion_evidence_missing"
    ATTRIBUTION_VIOLATION = "attribution_violation"
    NO_REPO_MAPPING = "no_repo_mapping"
    PIN_UNSATISFIABLE = "host_pin_unsatisfiable"
    LOOP_TIMEOUT = "loop_timeout"
    LOOP_CRASH = "loop_crash"
    # 30/31: the two classes that recur every few hours in production and were
    # both read as "the author failed, ask it again" (2026-11-04).
    SUPERSEDED_BY_MERGED = "superseded_by_merged"
    WORKER_DAEMON_FAULT = "worker_daemon_fault"
    # 32/33 (2026-11-05): a DELIVERED run whose only complaint is zoder's
    # session-cleanup chatter, and a run that burned half an hour and changed
    # nothing at all (the route, not the author).
    DELIVERED_WITH_CLEANUP_NOISE = "delivered_with_cleanup_noise"
    ROUTE_UNPRODUCTIVE = "route_unproductive"
    UNKNOWN = "unknown"


@dataclass
class RowFacts:
    job_id: str
    state: State
    triage: Triage
    age_min: float  # time in the current state
    attempts: int = 0  # author runs so far
    families_tried: frozenset[str] = frozenset()
    hosts_tried: frozenset[str] = frozenset()
    has_commits: bool = False
    #: a live review child exists: the parent waits, whatever its age (operator 2026-11-08)
    review_in_flight: bool = False
    #: a live verification child exists: the row derives state ``checking`` and
    #: waits on the build inside its gate, like the review child above
    #: (operator 2026-11-09, 00:30Z).
    verification_in_flight: bool = False
    #: that child's id and newest status, carried as the decision's evidence.
    verification_child: str | None = None
    verification_child_status: str | None = None
    diff_lines: int = 0
    review_rounds: int = 0
    worst_open_severity: str | None = None  # low|medium|high|None
    rebase_clean: bool | None = None
    delta_is_code: bool = True
    repo_class: str = "normal"  # normal|kernel|image
    budget_left: bool = True
    other_family_available: bool = True
    other_host_available: bool = True
    submitter: str = "operator"
    repo_owner: str = "operator"
    # ---- superseded work (2026-11-04) ----------------------------------
    #: fact from the runner's ``ancestor_check``: the row's head sha is an
    #: ancestor of the lane target. ``None`` means unknown (no check wired),
    #: and unknown never closes a branch.
    head_merged_into_target: bool | None = None
    #: row 14 (2026-11-11): the merge port proved that merging the head into the
    #: target leaves the target's tree unchanged -- a rebase or squash merge
    #: landed the content under other shas (the doctor's obsolete delivery).
    #: ``None`` is unknown and never closes anything.
    content_landed: bool | None = None
    #: the state of a *newer* row on the same ``head_branch`` root, when one
    #: exists (the runner resolves the root ``hv/x`` -> ``hv/x-r1`` -> ...).
    newer_row_state: State | None = None
    #: that newer row's id, carried as evidence.
    superseded_by_job: str | None = None
    #: kernel/image series (2026-11-07): a NEWER row of the same repo, branch
    #: root and target whose branch is PROVEN merged into the target. ``None``
    #: is unknown and never closes anything; only read for
    #: :data:`SUPERSEDE_BY_NEWER_CLASSES`.
    newer_row_landed: bool | None = None
    #: that landed row's id and head sha, carried as evidence.
    superseded_by_landed_job: str | None = None
    superseded_by_sha: str | None = None
    # ---- worker/daemon faults (2026-11-04) -----------------------------
    #: the host that claimed the run (the placer's ``failed_hosts`` key).
    claimed_host: str | None = None
    #: what the runner parsed out of the result (:func:`daemon_fault_evidence`).
    daemon_fault_evidence: dict | None = None
    #: worker/daemon faults the runner counted on ``claimed_host`` in the last
    #: hour, this row included.
    host_faults_1h: int = 0
    # ---- lineage (2026-11-05) -------------------------------------------
    #: the row's branch, as the bus names it.
    head_branch: str | None = None
    #: the text the failed/needs-review result left behind (runner
    #: ``failure_text``); the attribution-trailer marker is read from it.
    failure_text: str | None = None
    # ---- delivered / productive run facts (2026-11-05) ------------------
    #: the run's own wall clock (``result.elapsed_s``); None when unrecorded.
    author_elapsed_s: float | None = None
    #: the run committed AND changed nothing (``commits`` and ``files_changed``
    #: both empty). None means the row does not say, which is not "nothing".
    author_changed_nothing: bool | None = None
    #: the branch was pushed and its remote SHA verified with commits on it.
    delivered_remote_verified: bool | None = None
    #: the loop's own last verdict (``loop_result.teardown.final_verdict``).
    final_verdict: str | None = None
    #: the run's own output tail (``result.tail`` + ``result.error``): what the
    #: cleanup-noise rule reads, which is NOT ``failure_text`` (that one is a
    #: narrow, structured contract and never includes the raw tail).
    output_tail: str | None = None
    #: the model the run actually used (the bus row's ``claimed_model``).
    claimed_model: str | None = None
    #: the bus status itself (``failed``/``needs-review``/``cancelled``/...).
    #: The two delivered/unproductive rules need it: a cancelled or deployed row
    #: is over, and no rule of theirs may re-open it.
    bus_status: str | None = None
    #: the row's repository (the lifecycle row's ``repo``, from the bus row). The
    #: owner's lane is identified by it (2026-11-05, item 15).
    repo: str | None = None
    #: the runner's verdict that this row belongs to the owner's lane, computed at
    #: backfill from the BUS row (repo, head branch, project, description prefix)
    #: and therefore available even when the lifecycle row's ``repo`` is empty.
    #: ``None`` means unknown.
    lane_b_excluded: bool | None = None


#: The owner's lane (operator 2026-11-05, item 15): NO automatic rule may act on
#: these repositories, whatever the loop's mode is. The live-mode floor
#: (``HIVE_CP_LIVE_EXCLUDE_REPOS``) only stops the action at the last step; a
#: dry run still advertised ``requeue_elsewhere`` on lane-B rows
#: (``01a1a87c-8e6c``, repo riskyeats, and the etlantis/calliope rows), which is
#: wrong on its own: the engine must not propose it. The set itself is defined
#: once, beside the doctor-port rules that read it first.
#: The ONLY bus statuses a ``requeue_elsewhere`` rule may act on: the row is
#: claimed (in flight) or waiting for review. ``queued``, ``failed``,
#: ``cancelled`` and a missing status are not "stuck" -- acting on them moved
#: rows that were about to run anyway (``01a1a974-0f2a`` queued) or that a person
#: had already closed (the four cancelled rows in item 15's evidence).
REQUEUE_STATUSES = frozenset({"claimed", "needs-review"})


def _repo_key(repo: Any) -> str:
    """A repository name reduced to its last path segment, lower-cased."""
    text = str(repo or "").strip().lower()
    return text.rsplit("/", 1)[-1].removesuffix(".git") if text else ""


#: What :func:`lane_b_owner` answers when the row is the owner's lane but its
#: repository cannot be named (the fact says so, the ``repo`` column is empty).
#: A named value, not an ad-hoc string: callers use the answer for the decision's
#: reason, and "" is reserved for "not the owner's lane".
LANE_B_UNKNOWN = "owner-lane"


def lane_b_owner(f: RowFacts) -> str:
    """The owner's lane this row belongs to; ``""`` when it is not the owner's.

    Answers a repository name from ``LANE_B_REPOS``, or :data:`LANE_B_UNKNOWN`
    when the runner's fact says the row belongs to the owner's lane but its
    repository cannot be named. Two sources, and the fact wins: the runner's
    ``lane_b_excluded`` is computed from the bus row itself (repo, then head
    branch, project and the description prefix), so it still answers when the
    lifecycle row's ``repo`` column is empty -- which it is for a row first seen
    before the hint existed, exactly where a repo-only gate would leak.
    """
    key = _repo_key(f.repo)
    if key in LANE_B_REPOS:
        return key
    if f.lane_b_excluded is True:
        return key or LANE_B_UNKNOWN
    return ""


def requeue_block_reason(f: RowFacts) -> str:
    """Why a requeue rule must not act on this row ('' when it may).

    Two gates, both operator rules (2026-11-05, item 15): the owner's lane is
    never acted on, and only a row that is actually stuck (claimed or
    needs-review) is re-offered. A missing status is not proof of stuck.
    """
    if lane_b_owner(f):
        return f"lane_b_owner:{lane_b_owner(f)}"
    status = str(f.bus_status or "").strip()
    if status not in REQUEUE_STATUSES:
        return f"not_stuck:{status or 'unknown'}"
    return ""


#: An author run that burned this much wall clock and changed NOTHING is a
#: route problem, not an author problem (operator 2026-11-05, item 9: seven
#: backlog rows ran ~75 min on the saturated qwen38 route and delivered
#: ``files_changed: []`` with ``finalizer nothing_to_commit`` at cost 0).
UNPRODUCTIVE_MIN_ELAPSED_S = 1800.0
#: The rule name recorded on that decision (the reason string's prefix).
ROUTE_UNPRODUCTIVE_REASON = "route_unproductive"

#: zoder's exit-path cleanup chatter (its own bug, job 01a1aa0e-bf1f): the
#: daemon keeps its session, the driver exits 20/50, and the lines it prints are
#: about the SESSION -- never about the author's work. ``left shared ...
#: daemon`` and the generic "loop ended unresolved" summary come from the same
#: exit path, which fires even after the finalizer committed and pushed.
CLEANUP_NOISE_RE = re.compile(
    r"cancel not confirmed"
    r"|daemon did not acknowledge session/cancel"
    r"|cancelled agent session"
    r"|session was abandoned"
    r"|treated as best-effort cleanup"
    r"|left shared .{0,120}daemon"
    r"|^zoder: error: loop ended unresolved after \d+ iteration\(s\)$",
    re.IGNORECASE,
)


def cleanup_noise_only(text: Any) -> bool:
    """True when every non-blank line of ``text`` is session-cleanup chatter.

    Fail closed: an empty text is not proof (no output is not no failure) and a
    single unrecognised line answers False.
    """
    lines = [line.strip() for line in str(text or "").splitlines() if line.strip()]
    if not lines:
        return False
    return all(CLEANUP_NOISE_RE.search(line) for line in lines)


#: The loop verdicts that are NOT a rejection. A missing or unrecognised verdict
#: is not on this list: an absent verdict is missing proof (review 2026-11-05,
#: high), and this rule exists to stop re-running delivered work, never to
#: excuse work the loop rejected.
CLEAN_LOOP_VERDICTS = frozenset({"approve", "approved", "comment", "resolved"})


#: The bus statuses a delivered-run or unproductive-run rule may act on: the
#: run is over because it failed, or its delivery is waiting for review.
#: Anything else (cancelled, done, deployed) is somebody's finished decision.
DELIVERED_RULE_STATUSES = frozenset({"failed", "failed_completion", "needs-review"})
#: a worker holds (or is about to hold) the row: no close is ever proposed for it (2026-11-12, prod
#: 9ff44e2d: 15 ``close_with_evidence`` decisions on claimed/running rows, refused by the bus as
#: ``skipped_in_flight``); the row is closed once it settles, by the same proof
IN_FLIGHT_STATUSES = frozenset({"queued", "offered", "claimed", "running"})

#: lifecycle states those rules must never touch either, whatever the status
#: text says.
_NOT_OURS_STATES = frozenset({State.MERGED, State.DEPLOYED})


def is_cleanup_noise_delivery(*, delivered_remote_verified: Any, final_verdict: Any, output_text: Any) -> bool:
    """The one predicate: a DELIVERED run whose only complaint is cleanup chatter."""
    if delivered_remote_verified is not True:
        return False
    verdict = str(final_verdict or "").strip().lower().replace("-", "_")
    if verdict not in CLEAN_LOOP_VERDICTS:
        return False
    return cleanup_noise_only(output_text)


def is_route_unproductive(*, author_changed_nothing: Any, author_elapsed_s: Any) -> bool:
    """The one predicate: half an hour of wall clock and nothing changed."""
    if author_changed_nothing is not True:
        return False
    elapsed = author_elapsed_s
    if isinstance(elapsed, bool) or not isinstance(elapsed, (int, float)):
        return False
    return float(elapsed) >= UNPRODUCTIVE_MIN_ELAPSED_S


def cleanup_noise_evidence(f: RowFacts) -> dict:
    """The facts that make a row a DELIVERED run with cleanup noise, or ``{}``.

    All of it, and absence of proof answers ``{}``: the branch was pushed and
    remote-verified, the loop did not reject the work (a ``request_changes`` row
    pushed too -- 01a1a969-4224 -- and is a real failure), and the recorded text
    is nothing but the session cleanup.
    """
    if f.state in _NOT_OURS_STATES:
        return {}
    if str(f.bus_status or "").strip() not in DELIVERED_RULE_STATUSES:
        return {}
    if not is_cleanup_noise_delivery(
        delivered_remote_verified=f.delivered_remote_verified,
        final_verdict=f.final_verdict,
        output_text=f.output_tail,
    ):
        return {}
    verdict = str(f.final_verdict or "").strip().lower().replace("-", "_")
    return {
        "delivered": True,
        "final_verdict": verdict or None,
        "noise": "session_cleanup",
    }


def unproductive_shape(f: RowFacts) -> dict:
    """The run-LOOKS-unproductive facts, before any gate (``{}`` when it does not).

    The author ran for at least :data:`UNPRODUCTIVE_MIN_ELAPSED_S` and changed
    nothing at all. ``None`` (unrecorded) is never "nothing": both facts must be
    present. Split from :func:`unproductive_evidence` so the decision can still
    SAY why a row with this shape was not re-offered (item 15).
    """
    if not is_route_unproductive(
        author_changed_nothing=f.author_changed_nothing,
        author_elapsed_s=f.author_elapsed_s,
    ):
        return {}
    return {
        "elapsed_s": float(f.author_elapsed_s),
        "changed_nothing": True,
        # the route is what this counts against (pool_manager's saturation
        # input); the author's attempt budget is not spent by a re-offer.
        "claimed_model": f.claimed_model or "",
        "avoid_models": [f.claimed_model] if f.claimed_model else [],
        "route_change": bool(f.claimed_model),
        "author_attempt_spent": False,
    }


def unproductive_evidence(f: RowFacts) -> dict:
    """The shape AND the gates: a row the engine may actually re-offer.

    Item 15 (2026-11-05): only a row that is actually stuck -- claimed or
    needs-review -- is re-offered. A failed/queued/cancelled row is not, and that
    supersedes the wider status set the cycle-4 rule shipped with.
    """
    if f.state in _NOT_OURS_STATES:
        return {}
    if str(f.bus_status or "").strip() not in REQUEUE_STATUSES:
        return {}
    return unproductive_shape(f)


#: ``HIVE_DAEMON_FAULT_QUARANTINE_THRESHOLD``: a host with this many
#: worker/daemon faults in an hour is reported as a quarantine candidate. A
#: report only: the disposition engine never changes a host (that is the pool
#: manager's job). Unset, blank or unparsable keeps 2.
QUARANTINE_THRESHOLD_ENV = "HIVE_DAEMON_FAULT_QUARANTINE_THRESHOLD"
QUARANTINE_FAULT_THRESHOLD = 2
#: the window the counter covers.
QUARANTINE_WINDOW_S = 3600.0

#: states that mean "the branch's work is already in the target".
TERMINAL_STATES = frozenset({State.MERGED, State.DEPLOYED, State.CLOSED})
#: lane classes whose open rows a newer LANDED row of the same series supersedes
#: (operator 2026-11-07: "when we have kernels and images that supersede old
#: rows, we should delete them"). Normal lanes keep the head-merged proof only.
SUPERSEDE_BY_NEWER_CLASSES = frozenset({"kernel", "image"})

#: zoder's loop says this when its reviewer pass produced nothing to review.
_NO_REVIEW_CHUNKS = "no review chunks were generated"
#: the author/daemon cancel that was never acknowledged (exit 20/50); the same
#: pattern the doctor's remediation path uses.
_CANCEL_UNCONFIRMED_RE = re.compile(
    r"cancel not confirmed.{0,200}daemon did not acknowledge", re.IGNORECASE | re.DOTALL
)
#: The author's OWN outcome, printed by the worker's finalizer or the review
#: gate. zoder emits the ``cancel not confirmed`` line as routine best-effort
#: CLEANUP on almost every session it abandons, so the line alone proves
#: nothing: when one of these is in the same text the run DID reach the author
#: and the failure is its own (live 2026-11-05: four needs-review rows with
#: delivered work -- fb65 ``finalizer=too_many_files``, FB138
#: ``finalizer=committed_pushed``, two riskyeats
#: ``finalizer=committed_local_stopped`` -- were all requeued as daemon faults
#: because their cleanup line matched).
_AUTHOR_OUTCOME_RE = re.compile(
    r"\bfinalizer=|no commits on top of base|review did not approve|push rejected"
    r"|worktree still has uncommitted",
    re.IGNORECASE,
)
#: the daemon refused to open a session for the run (seen as ``last recorded
#: reason: session_limit: daemon sessions ...``): the author never started.
_SESSION_LIMIT = "session_limit: daemon sessio"
#: the worker's own binary is missing (2026-11-05, job 01a1aa7a-7351: a pool
#: host claimed an authoring job and died ``exit 127 zeroclaw binary not found``).
#: No binary means nothing ran and nothing was spent, whatever the row says.
_BINARY_MISSING_RE = re.compile(r"binary not found|no (?:trusted )?[a-z0-9_-]+ binary", re.IGNORECASE)

#: the result marker for commits authored by a non-configured identity that
#: the worker could not strip.
ATTRIBUTION_TRAILER_MARKER = "ai_attribution_trailer"
#: branches whose history is imported from elsewhere; a trailer on one is a
#: lineage problem no rerun on the same branch can fix.
FREEBUFF_BRANCH_PREFIX = "freebuff/"
#: the rule name the runner records for that question.
FREEBUFF_LINEAGE_RULE = "freebuff_lineage"
#: the states the rule reads: failed rows (``closed``) and the needs-review
#: family. Merged/deployed work is never reopened by it.
_LINEAGE_STATES = frozenset(
    {State.CLOSED, State.AWAITING_REVIEW, State.REVIEW_CHANGES, State.MERGE_READY, State.NEEDS_HUMAN}
)


@dataclass
class Disposition:
    job_id: str
    owner: Loop
    action: Action
    tier: Tier
    waiting_for: str
    escalate_at_min: float  # minutes from the row entering its state
    reason: str
    question: str | None = None  # present iff action == ASK_HUMAN
    human: str | None = None
    evidence: dict = field(default_factory=dict)


MAX_ATTEMPTS = 3
MAX_REVIEW_ROUNDS = 2
SPLIT_DIFF_LINES = 400


def _ask(f: RowFacts, who: str, q: str, waiting: str = "human decision") -> Disposition:
    owner, timeout = OWNERSHIP[f.state]
    return Disposition(
        f.job_id,
        Loop.HUMAN,
        Action.ASK_HUMAN,
        Tier.APPROVAL,
        waiting,
        escalate_at_min=timeout,
        reason=f.triage.value,
        question=q,
        human=who,
        evidence={"attempts": f.attempts, "families": sorted(f.families_tried), "hosts": sorted(f.hosts_tried)},
    )


def _auto(f: RowFacts, owner: Loop, action: Action, waiting: str, reason: str, tier: Tier = Tier.AUTO) -> Disposition:
    _, timeout = OWNERSHIP[f.state]
    return Disposition(f.job_id, owner, action, tier, waiting, escalate_at_min=timeout, reason=reason)


def quarantine_threshold(env: Mapping[str, str] | None = None) -> int:
    """The hour-window fault count that makes a host a quarantine candidate."""
    env = os.environ if env is None else env
    try:
        value = int(str(env.get(QUARANTINE_THRESHOLD_ENV) or "").strip())
    except (TypeError, ValueError):
        return QUARANTINE_FAULT_THRESHOLD
    return value if value >= 1 else QUARANTINE_FAULT_THRESHOLD


def daemon_fault_evidence(result_text: str | None, *, total_cost: float | None = None) -> dict | None:
    """The worker/daemon-fault evidence in a failed run's result text, else ``None``.

    Three shapes are a *worker* fault and never the author's:

    * the zoder cancel was never acknowledged (``cancel not confirmed ...
      daemon did not acknowledge session/cancel``) -- the session never ended,
      so the author cannot have run;
    * the daemon refused the session (``session_limit: daemon sessions ...``
      as the last recorded reason) -- the host was full, nothing started; and
    * ``no review chunks were generated`` -- the author produced nothing and
      the loop had nothing to review.

    Two proofs are required on top of the shape, both operator rules
    (2026-11-05, live rows 01a1a950-2372 / 01a1a8eb-5645 / 01a1a882-9863 /
    01a1a882-9ace):

    * the text must NOT name the author's own outcome
      (:data:`_AUTHOR_OUTCOME_RE`: a ``finalizer=`` verdict, a delivery
      statement, a review verdict, a rejected push). zoder prints the cancel
      line as routine cleanup, so a run that delivered would otherwise read as
      a daemon that never started; and
    * ``total_cost`` must be proven ZERO. Unknown (``None``) proves nothing and
      a non-zero spend means the author ran: both answer ``None``, which keeps
      the row an author failure instead of buying it a free re-offer.

    The returned dict is JSON-shaped so it can go straight into a decision
    record.
    """
    text = result_text if isinstance(result_text, str) else ""
    if not text.strip():
        return None
    if _AUTHOR_OUTCOME_RE.search(text):
        return None
    if _BINARY_MISSING_RE.search(text):
        # The worker could not start its driver at all: the author never ran, so
        # no spend can exist to prove. Reported as its own kind so the decision
        # (and the host it names) says which fault it was.
        cost = _known_cost(total_cost)
        evidence = {"kind": "worker_binary_missing"}
        if cost is not None:
            evidence["total_cost"] = cost
        return evidence
    cost = _known_cost(total_cost)
    if cost is None or cost > 0:
        return None
    if _CANCEL_UNCONFIRMED_RE.search(text):
        return {"kind": "cancel_not_acknowledged", "total_cost": cost}
    if _SESSION_LIMIT in text.lower():
        return {"kind": "session_limit", "total_cost": cost}
    if _NO_REVIEW_CHUNKS in text.lower():
        return {"kind": "no_review_chunks", "total_cost": cost}
    return None


def _known_cost(total_cost: float | None) -> float | None:
    """``total_cost`` as a float we can trust, else ``None`` (unknown)."""
    if isinstance(total_cost, (int, float)) and not isinstance(total_cost, bool):
        value = float(total_cost)
        # NaN/"+inf" mean "not a number we can trust" -> unknown, not zero
        return value if value == value and value not in (float("inf"),) else None
    return None


def freebuff_lineage_evidence(f: RowFacts) -> dict:
    """The facts that make a row a freebuff lineage problem, or ``{}``.

    Both must hold: the result says ``ai_attribution_trailer`` (commits by a
    non-configured identity the worker could not strip) and the branch starts
    with ``freebuff/``. The commits came in with the branch, so no rerun on it
    can produce a clean history: the only answers are to land the work via
    extraction onto a fresh branch off the target, or to abandon it.
    """
    branch = str(f.head_branch or "")
    text = str(f.failure_text or "").lower()
    if f.state not in _LINEAGE_STATES or not branch.startswith(FREEBUFF_BRANCH_PREFIX):
        return {}
    if ATTRIBUTION_TRAILER_MARKER not in text:
        return {}
    return {"head_branch": branch, "marker": ATTRIBUTION_TRAILER_MARKER}


def superseded_evidence(f: RowFacts) -> dict:
    """The facts that make a row superseded, or ``{}`` when it is not.

    ONLY ``head_merged_into_target`` proves it, and it must be *proven* true:
    unknown (``None``, the default with no ``ancestor_check`` wired) never
    closes a branch. A newer sibling row on the same branch is NOT proof: its
    state ``closed`` also means cancelled or failed, and ``merged`` is derived
    from a finished run, not from a merge into the lane target (the 2026-11-04
    dry-run soak showed the rule closing kernel rows that still held real
    unmerged work). The sibling is recorded as context once the head is proven.

    One exception, by operator order (2026-11-07): on a kernel or image lane
    (:data:`SUPERSEDE_BY_NEWER_CLASSES`) a NEWER row of the same repo, branch
    root and target whose branch is itself PROVEN merged (``newer_row_landed``)
    supersedes this row; the evidence names that row and its sha.
    """
    evidence: dict = {}
    if f.head_merged_into_target is True:
        evidence["head_merged_into_target"] = True
        if f.newer_row_state in TERMINAL_STATES:
            evidence["newer_row_state"] = f.newer_row_state.value
            if f.superseded_by_job:
                evidence["superseded_by_job"] = f.superseded_by_job
    elif f.content_landed is True:
        # Row 14 (2026-11-11): the doctor's ``classify_obsolete`` superseded verdict -- merging the head
        # into the target adds nothing, so the target already carries the work under other shas.
        evidence["content_landed"] = True
        evidence["merge_proof"] = "merge_tree_unchanged"
    elif (
        f.repo_class in SUPERSEDE_BY_NEWER_CLASSES
        and f.newer_row_landed is True
        and f.superseded_by_landed_job
        and f.superseded_by_sha
    ):
        # Kernel/image series (2026-11-07): the newer row's branch is proven in
        # the target, so this older build of the same series is obsolete.
        evidence["superseded_by_landed_job"] = f.superseded_by_landed_job
        evidence["superseded_by_sha"] = f.superseded_by_sha
        evidence["repo_class"] = f.repo_class
    return evidence


def decide(f: RowFacts) -> Disposition:
    """Total function: always returns a Disposition."""
    owner, timeout = OWNERSHIP[f.state]
    t = f.triage

    # ---- lineage: a question, never a rerun (2026-11-05) ------------------
    lineage = freebuff_lineage_evidence(f)
    if lineage:
        # before the terminal check: a failed freebuff row is ``closed`` and
        # would otherwise sit as "terminal" with the trailer unanswered.
        disposition = _ask(
            f,
            "extraction",
            f"{f.job_id}: commits on {lineage['head_branch']} carry an attribution trailer the worker "
            "could not strip; land via extraction onto a fresh branch off the target, or abandon?",
            waiting="extraction decision",
        )
        disposition.reason = FREEBUFF_LINEAGE_RULE
        disposition.evidence.update(lineage)
        return disposition

    # ---- delivered runs, and runs that produced nothing (2026-11-05) -----
    # Both sit BEFORE the terminal check: a failed row derives state ``closed``
    # and would otherwise answer "terminal, wait" with the real question
    # unanswered.
    # ---- the owner's lane is never acted on (2026-11-05, item 15) --------
    owner_lane = lane_b_owner(f)
    if owner_lane:
        # Before every automatic rule below: the engine must not even PROPOSE an
        # action on lane-B work, in any loop mode. A question is not an action,
        # so the lineage question above is deliberately left alone.
        return _auto(
            f,
            Loop.DISPOSITION,
            Action.WAIT,
            "nothing",
            f"lane_b_owner: {owner_lane} is the owner's lane; no automatic action",
        )

    cleanup = cleanup_noise_evidence(f)
    if cleanup:
        # The run delivered (pushed, remote-verified) and the only complaint is
        # zoder's session cleanup. Never a failure and never a daemon fault:
        # follow the review flow (operator 2026-11-05, item 10).
        if f.state in (State.AWAITING_REVIEW, State.REVIEW_CHANGES, State.MERGE_READY):
            disposition = _auto(
                f,
                Loop.REVIEWER,
                Action.WAIT,
                "review verdict",
                "delivered_with_cleanup_noise; the review flow owns this row",
            )
        else:
            disposition = _auto(
                f,
                Loop.REVIEWER,
                Action.SUBMIT_REVIEW,
                "reviewer",
                "delivered_with_cleanup_noise: the run delivered; review it instead of re-running the author",
            )
        disposition.evidence.update(cleanup)
        return disposition

    unproductive = unproductive_evidence(f)
    if unproductive:
        blocked = requeue_block_reason(f)
        if blocked:
            return _auto(
                f,
                Loop.DISPOSITION,
                Action.WAIT,
                "nothing",
                f"{ROUTE_UNPRODUCTIVE_REASON}: not requeued ({blocked})",
            )
        # Half an hour of wall clock and not one changed file: the ROUTE was
        # unproductive. Re-offer on a different one, at no cost to the author.
        disposition = _auto(
            f,
            Loop.WORKER,
            Action.REQUEUE_ELSEWHERE,
            "a worker slot on a different model route",
            f"{ROUTE_UNPRODUCTIVE_REASON}: the author changed nothing in "
            f"{int(unproductive['elapsed_s'] // 60)} min; re-offer on another route",
        )
        disposition.evidence.update(unproductive)
        return disposition
    if f.state not in _NOT_OURS_STATES and unproductive_shape(f):
        # This row LOOKS unproductive but a gate stopped the re-offer. Say which
        # one instead of leaving an operator to guess why nothing happened. A
        # merged/deployed row is left to its own (terminal/deploy) branch above.
        blocked = requeue_block_reason(f) or "state"
        return _auto(
            f,
            Loop.DISPOSITION,
            Action.WAIT,
            "nothing",
            f"{ROUTE_UNPRODUCTIVE_REASON}: not requeued ({blocked})",
        )

    # ---- in flight: never closed under a worker (2026-11-12) ---------------
    if t is Triage.SUPERSEDED_BY_MERGED and str(f.bus_status or "").strip() in IN_FLIGHT_STATUSES:
        # a requeued row whose earlier head is in its target (or whose series landed) is superseded work,
        # but a worker holds it now: the bus refuses the close (``skipped_in_flight``) and so does the
        # decider. The proof is kept on the record; the close is decided once the row settles.
        disposition = _auto(
            f,
            Loop.DISPOSITION,
            Action.WAIT,
            "nothing",
            "superseded: in_flight; the row is queued or held by a worker, closed once it settles",
        )
        disposition.evidence = {"in_flight": str(f.bus_status).strip(), **superseded_evidence(f)}
        return disposition

    # ---- terminal-ish states --------------------------------------------
    if (
        f.state is State.CLOSED
        and t is Triage.SUPERSEDED_BY_MERGED
        and str(f.bus_status or "") in DELIVERED_RULE_STATUSES
    ):
        # 2026-11-11: a FAILED row (delivery_integrity_check_failed above all) whose head is proven in its
        # target, or whose series landed in a newer row, is superseded work: closed with the proof instead
        # of parked as "terminal" for ever. Only a proven fact closes it (superseded_evidence).
        proof = superseded_evidence(f)
        if proof:
            disposition = _auto(
                f,
                Loop.DISPOSITION,
                Action.CLOSE_WITH_EVIDENCE,
                "nothing",
                "superseded: the failed row's work is in its target",
            )
            disposition.evidence = proof
            return disposition
    if f.state in (State.DEPLOYED, State.CLOSED):
        return _auto(f, Loop.DISPOSITION, Action.WAIT, "nothing", "terminal")
    if f.state is State.MERGED:
        # merged work still has to deploy: the superseded rule must never
        # close the row that proves it (2026-11-04).
        return _auto(f, Loop.DEPLOYER, Action.DEPLOY, "deploy window", "merged on primary; deploy pending")
    if t is Triage.SUPERSEDED:
        return _auto(f, Loop.DISPOSITION, Action.MARK_SUPERSEDED, "nothing", "a later row of the same kind is done")
    if t is Triage.SUPERSEDED_BY_MERGED:
        # 2026-11-04: a branch already in its target (or replaced by a newer
        # terminal row on the same root) is closed with the proof, never sent
        # through another review round: that is what built the rework chains.
        proof = superseded_evidence(f)
        if proof:
            if "superseded_by_landed_job" in proof:
                reason = (
                    f"superseded by {proof['superseded_by_landed_job']}@{str(proof['superseded_by_sha'])[:12]}: "
                    f"a newer {proof['repo_class']} row of the same series landed"
                )
            else:
                if "head_merged_into_target" in proof:
                    why = "head is already merged into the lane target"
                elif "content_landed" in proof:
                    why = "the branch's content is already in the lane target under other shas (rebased or squashed)"
                else:
                    why = f"a newer row on the same branch is {proof.get('newer_row_state')}"
                reason = f"superseded: {why}; no work is lost"
            disposition = _auto(f, Loop.DISPOSITION, Action.CLOSE_WITH_EVIDENCE, "nothing", reason)
            disposition.evidence = proof
            return disposition
        # No fact to decide on: fall through to the row's ordinary rule (inert).
        # The superseded triage describes what the *doctor* looked for, not what
        # the row is; with no evidence the row is read as an ordinary actionable
        # one. This is load-bearing: the generic tail answers ACTIONABLE (and
        # UNKNOWN) with "wait, then ask with evidence", while any other triage
        # falls through to the "unhandled combination" question. NEEDS_HUMAN is
        # left alone so it takes the plain operator question.
        t = Triage.ACTIONABLE if f.state is not State.NEEDS_HUMAN else t

    # ---- hard limits: never automatic -------------------------------------
    if t is Triage.PROTECTED or t is Triage.DLQ_PROTECTED:
        return _ask(f, f.repo_owner, f"{f.job_id}: protected row ({t.value}); release, close, or keep protected?")
    if t is Triage.ATTRIBUTION_VIOLATION:
        return _ask(
            f,
            f.repo_owner,
            f"{f.job_id}: commits carry AI attribution that the scrub hook could not strip; rewrite branch or close?",
        )
    if t is Triage.BUDGET_SPENT:
        return _ask(
            f,
            "operator",
            f"{f.job_id}: spend cap reached ({sorted(f.families_tried)}); raise cap for this row or close?",
        )

    # ---- placement class ----------------------------------------------
    if t is Triage.PIN_UNSATISFIABLE:
        return _auto(
            f,
            Loop.PLACER,
            Action.RELAX_PIN,
            "a host matching the derived requirement",
            "legacy eligible_hosts pin names no live host; derive requirement from kind and re-offer",
        )
    if t is Triage.NO_REPO_MAPPING:
        return _ask(f, f.submitter, f"{f.job_id}: repo is not in the registry; add mapping or close?")
    if f.state in (State.QUEUED, State.PLACING):
        if f.age_min > timeout:
            if f.other_host_available:
                return _auto(
                    f, Loop.PLACER, Action.PLACE_ELSEWHERE, "free slot on a capable host", "queued past timeout"
                )
            return _ask(
                f,
                "operator",
                f"{f.job_id}: no host satisfies its requirement after {int(f.age_min)} min; add capacity or relax requirement?",
            )
        return _auto(f, Loop.PLACER, Action.WAIT, "capable host with headroom", "within placement timeout")

    # ---- worker/daemon faults (not an author failure) -------------------
    if t is Triage.WORKER_DAEMON_FAULT:
        # 2026-11-04: the author never ran (cancel never acknowledged) or ran
        # nothing and spent nothing. Re-offer on another host at once and do
        # not spend the author's attempt budget on a worker fault.
        blocked = requeue_block_reason(f)
        if blocked:
            # 2026-11-05 (item 15): a row that is not stuck, or that belongs to
            # the owner's lane, is never re-offered -- the four cancelled rows
            # the live canary caught were exactly this.
            return _auto(
                f,
                Loop.DISPOSITION,
                Action.WAIT,
                "nothing",
                f"worker/daemon fault (not an author failure); not requeued ({blocked})",
            )
        host = str(f.claimed_host or "")
        faults = int(f.host_faults_1h or 0)
        disposition = _auto(
            f,
            Loop.WORKER,
            Action.REQUEUE_ELSEWHERE,
            "a worker slot on a host the row has not failed on",
            "worker/daemon fault (not an author failure); re-offer elsewhere",
        )
        disposition.evidence = {
            "kind": (f.daemon_fault_evidence or {}).get("kind", "unknown"),
            "claimed_host": host,
            "host_faults_1h": faults,
            # the placer's ``failed_hosts`` semantics: never re-offer to the
            # host whose daemon faulted this run.
            "failed_hosts": [host] if host else [],
        }
        if f.daemon_fault_evidence and "total_cost" in f.daemon_fault_evidence:
            disposition.evidence["total_cost"] = f.daemon_fault_evidence["total_cost"]
        if host and faults >= quarantine_threshold():
            # decision only: the pool manager owns host state.
            disposition.evidence["quarantine_candidate"] = True
        return disposition

    # ---- authoring failures -------------------------------------------
    if t in (Triage.CLONE_FAILED, Triage.BRANCH_NOT_FOUND):
        if f.attempts < 2 and f.other_host_available:
            return _auto(
                f,
                Loop.WORKER,
                Action.RERUN_OTHER_HOST,
                "worker slot",
                "transport-class clone failure, retry elsewhere once",
            )
        return _ask(
            f,
            f.submitter,
            f"{f.job_id}: branch/clone target unavailable after {f.attempts} attempts; fix the brief or close?",
        )
    if t in (Triage.LOOP_TIMEOUT, Triage.LOOP_CRASH):
        if f.attempts < MAX_ATTEMPTS and f.other_host_available:
            return _auto(
                f,
                Loop.WORKER,
                Action.RERUN_OTHER_HOST,
                "worker slot",
                f"{t.value}; attempt {f.attempts + 1} on another host",
            )
        return _ask(f, "operator", f"{f.job_id}: {t.value} on {len(f.hosts_tried)} hosts; split task or close?")
    if t is Triage.EMPTY_DELIVERY:
        if f.attempts < 2 and f.other_family_available:
            return _auto(
                f,
                Loop.WORKER,
                Action.RERUN_OTHER_FAMILY,
                "worker slot on a different model family",
                "empty delivery; author produced no commits",
            )
        if f.attempts < MAX_ATTEMPTS and f.other_host_available:
            return _auto(
                f, Loop.WORKER, Action.RERUN_OTHER_HOST, "worker slot", "empty delivery twice; try another host"
            )
        return _auto(
            f,
            Loop.DISPOSITION,
            Action.CLOSE_WITH_EVIDENCE,
            "nothing",
            f"empty delivery after {f.attempts} attempts across {len(f.families_tried)} families; no work lost",
        )
    if t is Triage.FIX_EXHAUSTED:
        if f.other_family_available and len(f.families_tried) < 2:
            return _auto(
                f,
                Loop.WORKER,
                Action.RERUN_OTHER_FAMILY,
                "worker slot on a different model family",
                "author ladder exhausted; re-plan with another family",
            )
        if f.diff_lines > SPLIT_DIFF_LINES:
            return _auto(
                f,
                Loop.WORKER,
                Action.SPLIT_TASK,
                "planner",
                f"diff {f.diff_lines} lines > {SPLIT_DIFF_LINES}; split into smaller jobs",
            )
        return _ask(
            f,
            f.submitter,
            f"{f.job_id}: {f.attempts} author attempts in {len(f.families_tried)} families failed; last failure attached. Re-plan, split by hand, or close?",
        )
    if t in (Triage.DELIVERY_INTEGRITY, Triage.EVIDENCE_MISSING):
        if f.has_commits:
            return _auto(
                f,
                Loop.VERIFIER,
                Action.SUBMIT_REVIEW,
                "reviewer",
                "commits exist; verify delivery and review instead of trusting the worker's evidence",
            )
        return _auto(
            f, Loop.DISPOSITION, Action.CLOSE_WITH_EVIDENCE, "nothing", "no commits and no evidence; nothing to keep"
        )

    # ---- review class ---------------------------------------------------
    if t is Triage.REVIEWER_UNAVAILABLE:
        if f.age_min > timeout:
            return _ask(
                f,
                "operator",
                f"{f.job_id}: no non-author reviewer family available for {int(f.age_min)} min (credits/quota); enable a route or accept local-only review for this repo?",
            )
        return _auto(
            f,
            Loop.REVIEWER,
            Action.WAIT,
            "a non-author reviewer route with capacity",
            "reviewer routes saturated or out of credit",
        )
    if t is Triage.AWAITING_REVIEW:
        if f.review_in_flight:
            return _auto(f, Loop.REVIEWER, Action.WAIT, "review verdict", "a live review child already holds it")
        if f.age_min > timeout:
            return _auto(
                f,
                Loop.REVIEWER,
                Action.SUBMIT_REVIEW,
                "reviewer",
                "review overdue; resubmit on the next eligible route",
            )
        return _auto(f, Loop.REVIEWER, Action.WAIT, "review verdict", "within review timeout")
    if t is Triage.WEAK_APPROVAL:
        if f.age_min > timeout:
            return _auto(
                f, Loop.REVIEWER, Action.SUBMIT_REVIEW, "strong reviewer", "weak approval only; strong reviewer overdue"
            )
        return _auto(
            f, Loop.REVIEWER, Action.WAIT, "strong reviewer verdict for quorum", "one local approval, quorum not met"
        )
    if f.state is State.AUTHORING and f.age_min > timeout:
        if f.attempts < MAX_ATTEMPTS and f.other_host_available:
            return _auto(
                f,
                Loop.WORKER,
                Action.RERUN_OTHER_HOST,
                "worker slot",
                "author run exceeded its timeout; lease reclaimed, re-offer elsewhere",
            )
        return _ask(
            f, "operator", f"{f.job_id}: author run exceeded {int(timeout)} min {f.attempts} times; split or close?"
        )
    if f.state is State.VERIFYING and f.age_min > timeout:
        return _ask(f, "operator", f"{f.job_id}: verification exceeded {int(timeout)} min; build host hung?")
    if t in (Triage.HEAD_MISMATCH, Triage.STALE_APPROVAL, Triage.APPROVAL_NOT_PROVEN):
        if not f.delta_is_code:
            return _auto(
                f, Loop.REVIEWER, Action.CARRY_VERDICT, "descent proof", "verdict-only descendant; delta is non-code"
            )
        return _auto(
            f, Loop.REVIEWER, Action.DELTA_REVIEW, "reviewer", "head moved after verdict; review only the delta"
        )
    if f.state is State.REVIEW_CHANGES:
        if f.review_rounds >= MAX_REVIEW_ROUNDS:
            if f.worst_open_severity in (None, "low", "medium"):
                return _auto(
                    f,
                    Loop.MERGE_TRAIN,
                    Action.ACCEPT_LOW_FINDINGS,
                    "merge lane",
                    "review cap reached; remaining findings <= medium",
                )
            return _ask(
                f,
                f.repo_owner,
                f"{f.job_id}: {f.review_rounds} rounds, {f.worst_open_severity} finding still open; merge anyway, split, or close?",
            )
        if f.age_min > timeout:
            if f.other_family_available:
                return _auto(
                    f,
                    Loop.WORKER,
                    Action.RERUN_OTHER_FAMILY,
                    "worker slot on a different model family",
                    "fix round overdue; re-author with another family",
                )
            return _auto(
                f, Loop.WORKER, Action.RERUN_OTHER_HOST, "worker slot", "fix round overdue; re-author elsewhere"
            )
        return _auto(
            f,
            Loop.WORKER,
            Action.WAIT,
            "fix round on the same branch",
            f"round {f.review_rounds + 1} of {MAX_REVIEW_ROUNDS}",
        )

    # ---- merge class ----------------------------------------------------
    if t is Triage.STALE_BASE:
        if f.rebase_clean is not False:
            return _auto(
                f,
                Loop.MERGE_TRAIN,
                Action.REBASE,
                "merge lane",
                "target moved; rebase existing commits, keep verdict if clean",
            )
        return _ask(f, f.submitter, f"{f.job_id}: rebase onto the new target conflicts; resolve by hand or redo?")
    if t is Triage.TARGET_MISMATCH:
        return _auto(
            f, Loop.MERGE_TRAIN, Action.RETARGET, "merge lane", "base branch is not the configured target; retarget"
        )
    if t is Triage.REPO_NOT_CONFIGURED:
        return _ask(f, f.repo_owner, f"{f.job_id}: repo has no merge target in merge-pass.toml; configure or close?")
    if t is Triage.APPROVED_UNMERGED or f.state is State.MERGE_READY:
        # Every class merges alike (operator 2026-11-07: kernel/image lanes no
        # longer need an approval click); the lane's ``apply`` flag gates it.
        return _auto(f, Loop.MERGE_TRAIN, Action.MERGE, "merge lane", "approved and green")
    if f.state is State.MERGING:
        if f.age_min > timeout:
            return _ask(
                f,
                "operator",
                f"{f.job_id}: verification batch running {int(f.age_min)} min (> {int(timeout)}); build host hung? kill batch or wait?",
            )
        return _auto(f, Loop.MERGE_TRAIN, Action.WAIT, "verification batch", "in a merge batch")
    if f.state is State.DEPLOYING:
        if f.age_min > timeout:
            return _auto(f, Loop.DEPLOYER, Action.ROLLBACK, "health check", "deploy exceeded its window; roll back")
        return _auto(f, Loop.DEPLOYER, Action.WAIT, "health check", "deploying")

    # ---- generic / unknown ------------------------------------------------
    if t is Triage.STALE:
        return _auto(f, Loop.DISPOSITION, Action.CLOSE_WITH_EVIDENCE, "nothing", "old row, no branch, nothing to keep")
    # ---- checking (operator 2026-11-09, 00:30Z) ----------------------------
    # A delivered run whose only open child is its verification: the state is
    # derived from that child (lifecycle 2026-11-06), and this engine had no
    # rule for it, so every aged row escalated as "no matching rule" (ten live
    # rows once zc-doctor, which used to settle them, was retired). The
    # outcomes are the order's three -- close with the merged-head proof,
    # re-verify the delivered head, or requeue a row whose delivery is not
    # proven -- and a live build is waited on inside its gate exactly like
    # ``review_in_flight``. A delivered author is never re-offered: that is the
    # rework chain this engine exists to stop.
    if f.state is State.CHECKING:
        if f.head_merged_into_target is True:
            disposition = _auto(
                f,
                Loop.DISPOSITION,
                Action.CLOSE_WITH_EVIDENCE,
                "nothing",
                "checking: the head is already merged into the lane target",
            )
            disposition.evidence = {"head_merged_into_target": True}
            return disposition
        if f.verification_in_flight and f.age_min <= timeout:
            return _auto(
                f,
                Loop.VERIFIER,
                Action.WAIT,
                "the running build to report",
                "checking: a live verification child already holds it",
            )
        if f.verification_in_flight and f.delivered_remote_verified is not True:
            # past the gate the build is stuck AND the delivery is not proven:
            # re-offer the row elsewhere, unless a gate refuses it (the one
            # legitimate wait for an aged row names that gate).
            blocked = requeue_block_reason(f)
            if blocked:
                return _auto(
                    f,
                    Loop.DISPOSITION,
                    Action.WAIT,
                    "nothing",
                    f"checking: not requeued ({blocked})",
                )
            disposition = _auto(
                f,
                Loop.DISPOSITION,
                Action.REQUEUE_ELSEWHERE,
                "a worker slot on another host",
                "checking: the verification child is stuck and delivery is not proven; re-offer elsewhere",
            )
            disposition.evidence = {
                "verification_child": f.verification_child,
                "verification_child_status": f.verification_child_status,
            }
            return disposition
        # The runner applies the verifier's ledger/policy gates and fills its
        # inputs. Execution is authorized only with no open child for this head;
        # a stuck child still belongs to the existing TTL/placement recovery.
        disposition = _auto(
            f,
            Loop.DISPOSITION,
            Action.SUBMIT_VERIFICATION,
            "verifier",
            "checking: re-verify the delivered head",
        )
        if f.verification_child:
            disposition.evidence = {"stuck_verification_child": f.verification_child}
        return disposition
    if f.state is State.NEEDS_HUMAN:
        return _ask(f, "operator", f"{f.job_id}: awaiting your decision for {int(f.age_min)} min")
    if t is Triage.UNKNOWN or t is Triage.ACTIONABLE:
        if f.age_min <= timeout:
            return _auto(f, owner, Action.WAIT, "owning loop", "within timeout")
        return _ask(
            f,
            "operator",
            f"{f.job_id}: state {f.state.value} for {int(f.age_min)} min with no matching rule ({t.value}); evidence attached",
        )
    # any (state, triage) pair not handled above
    return _ask(f, "operator", f"{f.job_id}: unhandled combination state={f.state.value} triage={t.value}")


#: S18 (2026-11-07): a resubmit force-moved the author's branch to the base,
#: wiping the commits; the result still names the head that was lost.
RULE_CLOBBERED_BRANCH = "clobbered_branch"


def clobbered_branch_decision(row: Mapping[str, Any]) -> dict[str, Any] | None:
    """One question when the branch tip equals the target and a result head was lost."""
    if row.get("has_commits") is not True:
        return None
    branch_head = str(row.get("branch_head") or "").strip().lower()
    target = str(row.get("target_sha") or "").strip().lower()
    result_head = str(row.get("head_sha") or "").strip().lower()
    if not branch_head or not target or branch_head != target:
        return None
    if not result_head or result_head == branch_head:
        return None
    if _lane_b_row(row):
        return None
    return {
        "rule": RULE_CLOBBERED_BRANCH,
        "action": "ask_human",
        "tier": "needs_approval",
        "reason": "branch was reset to the target while the delivered head still exists",
        "question": (
            f"{row.get('head_branch') or 'the branch'} equals the target at {branch_head[:7]}; the delivered "
            f"head {result_head[:7]} is gone from the branch. Restore the branch at the result head and confirm "
            "the diff (never force-push new work)."
        ),
    }
