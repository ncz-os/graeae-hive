# ruff: noqa: UP042  (the double mirrors the prototype's str+Enum classes)
"""Tiny test double for ``hive.cp.disposition`` (built by another session).

It mirrors the prototype's enum names and ``RowFacts`` / ``Disposition``
shapes for the four branches the merge-lane retarget decision consults:
TARGET_MISMATCH, REPO_NOT_CONFIGURED, STALE_BASE with an unclean rebase, and
the merge_ready merge rule. Everything else answers with a bare WAIT so a
test that strays outside those branches fails loudly.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class State(str, Enum):
    MERGE_READY = "merge_ready"


class Loop(str, Enum):
    MERGE_TRAIN = "merge_train"
    DISPOSITION = "disposition"
    HUMAN = "human"


class Tier(str, Enum):
    AUTO = "automatic"
    APPROVAL = "needs_approval"
    NEVER = "never_automatic"


class Action(str, Enum):
    WAIT = "wait"
    REBASE = "rebase_onto_target"
    RETARGET = "retarget_to_configured_branch"
    MERGE = "merge"
    ASK_HUMAN = "ask_human"


class Triage(str, Enum):
    APPROVED_UNMERGED = "approved_unmerged"
    STALE_BASE = "stale_base"
    TARGET_MISMATCH = "target_mismatch"
    REPO_NOT_CONFIGURED = "repo_not_configured"


OWNERSHIP = {State.MERGE_READY: (Loop.MERGE_TRAIN, 60)}


@dataclass
class RowFacts:
    job_id: str
    state: State
    triage: Triage
    age_min: float
    attempts: int = 0
    families_tried: frozenset[str] = frozenset()
    hosts_tried: frozenset[str] = frozenset()
    rebase_clean: bool | None = None
    repo_class: str = "normal"
    submitter: str = "operator"
    repo_owner: str = "operator"


@dataclass
class Disposition:
    job_id: str
    owner: Loop
    action: Action
    tier: Tier
    waiting_for: str
    escalate_at_min: float
    reason: str
    question: str | None = None
    human: str | None = None
    evidence: dict = field(default_factory=dict)


def _ask(f: RowFacts, who: str, q: str) -> Disposition:
    _, timeout = OWNERSHIP[f.state]
    return Disposition(
        f.job_id,
        Loop.HUMAN,
        Action.ASK_HUMAN,
        Tier.APPROVAL,
        "human decision",
        timeout,
        reason=f.triage.value,
        question=q,
        human=who,
    )


def decide(f: RowFacts) -> Disposition:
    _, timeout = OWNERSHIP[f.state]
    if f.triage is Triage.STALE_BASE:
        if f.rebase_clean is not False:
            return Disposition(
                f.job_id,
                Loop.MERGE_TRAIN,
                Action.REBASE,
                Tier.AUTO,
                "merge lane",
                timeout,
                "target moved; rebase existing commits, keep verdict if clean",
            )
        return _ask(f, f.submitter, f"{f.job_id}: rebase onto the new target conflicts; resolve by hand or redo?")
    if f.triage is Triage.TARGET_MISMATCH:
        return Disposition(
            f.job_id,
            Loop.MERGE_TRAIN,
            Action.RETARGET,
            Tier.AUTO,
            "merge lane",
            timeout,
            "base branch is not the configured target; retarget",
        )
    if f.triage is Triage.REPO_NOT_CONFIGURED:
        return _ask(f, f.repo_owner, f"{f.job_id}: repo has no merge target in merge-pass.toml; configure or close?")
    if f.triage is Triage.APPROVED_UNMERGED or f.state is State.MERGE_READY:
        return Disposition(
            f.job_id, Loop.MERGE_TRAIN, Action.MERGE, Tier.AUTO, "merge lane", timeout, "approved and green"
        )
    return Disposition(f.job_id, Loop.DISPOSITION, Action.WAIT, Tier.AUTO, "nothing", timeout, "double: unhandled")
