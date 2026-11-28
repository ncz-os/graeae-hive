"""May the doctor adopt a head the review job advanced to? (INBOX candidate 2)

The bus records a review-and-fix loop's outcome as ``child_advanced_branch``: the
child's base was the delivered head, its verdict approves the commit it pushed,
so the branch is one fast-forward away from merge_ready -- and a person has to
confirm it. The old reason said only "a human or the owner must confirm the
branch tip"; nine live rows wait on that sentence.

This module is the proposal: a PURE decision (no git, no HTTP) over the facts
that decide the question, so the doctor can say exactly which condition holds.
Adoption is still a human step; nothing here flips a head.

All five conditions must hold for ``ADOPT``:

1. the approval names the advanced tip (the verdict's head IS the reviewed head);
2. the author branch tip IS the reviewed head;
3. the reviewed head is a DESCENDANT of the delivered head (a fast-forward);
4. the review job itself pushed the reviewed head (its ``remote_sha``);
5. the delta between the two heads is test-only, or only paths its own findings
   named -- a read-only review that changes product code is not adoptable on the
   strength of its own approve.

Anything the row cannot prove is ``ASK_HUMAN`` naming the unproven fact.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from hive import review_verdict

ADOPT = "adopt"
ASK_HUMAN = "ask_human"

#: A delta path that is a test file (the repo's own convention, bounded).
_TEST_SUFFIX = "_test.py"
_TEST_PREFIX = "test_"


def _is_test_path(path: str) -> bool:
    text = str(path or "").strip().replace("\\", "/")
    if not text:
        return False
    base = text.rsplit("/", 1)[-1]
    parts = text.split("/")
    return base.startswith(_TEST_PREFIX) or base.endswith(_TEST_SUFFIX) or ("tests" in parts or "test" in parts)


def _is_doc_path(path: str) -> bool:
    text = str(path or "").strip().lower()
    return text.endswith((".md", ".rst", ".txt", ".adoc"))


@dataclass(frozen=True)
class AdvanceFacts:
    """What the row, its evidence and a git read can say about an advance."""

    delivered: str
    reviewed: str
    approval_head: str
    branch_tip: str = ""
    pushed_head: str = ""
    descendant: bool | None = None
    changed_files: tuple[str, ...] | None = None
    finding_paths: tuple[str, ...] = ()


def _short(sha: str) -> str:
    return str(sha or "")[:12]


def _same(left: str, right: str) -> bool:
    return bool(left) and bool(right) and review_verdict.same_sha(left, right)


def decide(facts: AdvanceFacts) -> tuple[str, str]:
    """``(ADOPT | ASK_HUMAN, one sentence naming the fact that decides it)``."""
    delivered, reviewed = str(facts.delivered or ""), str(facts.reviewed or "")
    if not delivered or not reviewed:
        return ASK_HUMAN, "the evidence names no delivered and reviewed head to compare"
    if _same(reviewed, delivered):
        return ASK_HUMAN, f"the approval already covers the delivered head {_short(delivered)}"
    if not _same(facts.approval_head, reviewed):
        if _same(facts.approval_head, delivered):
            return (
                ASK_HUMAN,
                f"the approval covers the delivered head {_short(delivered)}, not the advanced tip {_short(reviewed)}",
            )
        return (
            ASK_HUMAN,
            f"the approval does not name the advanced tip {_short(reviewed)} "
            f"(it approves {_short(facts.approval_head) or 'nothing'})",
        )
    if not _same(facts.branch_tip, reviewed):
        return (
            ASK_HUMAN,
            f"the author branch is not at the reviewed head {_short(reviewed)} "
            f"(it is at {_short(facts.branch_tip) or 'unknown'})",
        )
    if not _same(facts.pushed_head, reviewed):
        return (
            ASK_HUMAN,
            f"the review job did not push the reviewed head {_short(reviewed)} "
            f"(it pushed {_short(facts.pushed_head) or 'nothing'})",
        )
    if facts.descendant is None:
        return (
            ASK_HUMAN,
            f"could not prove {_short(reviewed)} descends from the delivered head {_short(delivered)}",
        )
    if facts.descendant is False:
        return (
            ASK_HUMAN,
            f"{_short(reviewed)} is not a descendant of the delivered head {_short(delivered)} (not a fast-forward)",
        )
    if facts.changed_files is None:
        return ASK_HUMAN, f"could not read the delta {_short(delivered)}..{_short(reviewed)}"
    changed = [str(path).strip() for path in facts.changed_files if str(path or "").strip()]
    if not changed:
        # two different heads with an EMPTY file delta is an incomplete or inconsistent read, never proof of a
        # test/doc-only fast-forward (Muse review, two independent passes)
        return (
            ASK_HUMAN,
            f"the delta {_short(delivered)}..{_short(reviewed)} lists no changed file although the heads differ",
        )
    findings = {str(path).strip() for path in facts.finding_paths if str(path or "").strip()}
    outside = [path for path in changed if not _is_test_path(path) and not _is_doc_path(path) and path not in findings]
    if outside:
        shown = ", ".join(outside[:3]) + ("..." if len(outside) > 3 else "")
        return (
            ASK_HUMAN,
            f"the review job changed code outside its findings ({shown}); "
            "a read-only review may not be adopted on its own approve",
        )
    kind = "test/doc-only" if all(_is_test_path(p) or _is_doc_path(p) for p in changed) else "finding-scoped"
    return (
        ADOPT,
        f"the review job advanced the branch to {_short(reviewed)} by a {kind} delta "
        f"({len(changed)} file(s)) with an approve of that tip",
    )


def facts_from_row(
    row: Any,
    *,
    branch_tip: str = "",
    pushed_head: str = "",
    descendant: bool | None = None,
    changed_files: tuple[str, ...] | None = None,
) -> AdvanceFacts | None:
    """The advance facts a bus row carries, or ``None`` when it did not advance.

    Nothing is guessed: descendant/delta stay ``None`` (unproven) unless the
    caller read them from a mirror checkout, and the branch tip stays empty
    unless the caller looked it up.
    """
    if not isinstance(row, dict):
        return None
    raw = row.get("result")
    if isinstance(raw, str):
        try:
            result = json.loads(raw)
        except (TypeError, ValueError):
            result = {}
    else:
        result = raw if isinstance(raw, dict) else {}
    evidence = result.get("review_evidence")
    if not isinstance(evidence, dict) or evidence.get("child_advanced_branch") is not True:
        return None
    delivered = str(evidence.get("delivered_head") or review_verdict.delivered_head(row, result) or "").strip()
    reviewed = str(evidence.get("reviewed_head") or evidence.get("approved_unmerged_tip") or "").strip()
    heads = review_verdict.reviewed_heads(result)
    approval_head = str(
        evidence.get("reviewed_head") or (heads[0] if heads else "") or evidence.get("approved_unmerged_tip") or ""
    ).strip()
    # The bus records these at reconcile time (candidate 2, 2026-11-06): the base
    # the child built on and the commit the review job pushed. The base is
    # EVIDENCE, not proof: a child that rewrote history can push a head that does
    # not descend from the base it names, so ``descendant`` is only ever set from
    # a git ancestry read (``_advance_facts``); without one it stays unproven and
    # the decision asks a person.
    pushed = str(evidence.get("child_pushed_head") or pushed_head or "").strip()
    return AdvanceFacts(
        delivered=delivered,
        reviewed=reviewed,
        approval_head=approval_head,
        branch_tip=str(branch_tip or ""),
        pushed_head=pushed,
        descendant=descendant,
        changed_files=changed_files,
        finding_paths=tuple(
            str(item.get("file") or item.get("path") or "").strip()
            for item in (result.get("findings") or [])
            if isinstance(item, dict)
        ),
    )
