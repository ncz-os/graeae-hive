"""Adopting a reviewed head the review child advanced (brief item 2).

The case: an approval names a head X, the row delivered Y, and X is Y plus the
review child's own commits. Today the doctor either fast-forwards the branch
and re-reviews, or asks a person. The brief allows a third answer -- ADOPT X --
when every one of these holds, and asks only otherwise:

1. **X descends from Y** (a fast-forward, not a divergent rewrite);
2. **the approval is for X** (the reviewed head is X, not an older one);
3. **the author branch's tip IS X** (the work a merge would take is exactly
   what was reviewed -- nothing unreviewed is on the branch);
4. **X changed only benign lines**: the diff Y..X is test files only, or every
   file it touches is one its own findings named (the fix the reviewer asked
   for, not new work).

This module is the DECISION only. It never pushes, merges or approves: the
caller injects the three facts it cannot read from a row (ancestry, the branch
tip, the changed files), and a "no" is always a reason, never silence. The
self-review gate is untouched: without an approval for X, adoption is not even
considered.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field

ADOPT = "adopt"
ASK = "ask"

TEST_SUFFIXES = ("_test.py", "test_.py", ".test.ts", ".test.tsx", ".spec.ts", ".spec.tsx", "_test.go")
TEST_DIRS = ("tests/", "test/", "__tests__/", "spec/")

#: The reasons an adoption is refused (each names the gate that stopped it).
NO_APPROVAL = "no_approval_for_the_reviewed_head"
NOT_DESCENDANT = "reviewed_head_is_not_a_descendant"
BRANCH_MOVED = "author_branch_tip_is_not_the_reviewed_head"
NEW_WORK = "reviewed_head_carries_work_no_finding_named"
UNPROVEN = "the_difference_could_not_be_read"


@dataclass
class Adoption:
    """The answer: ``adopt`` with evidence, or ``ask`` with the gate that stopped it."""

    decision: str
    reason: str
    reviewed: str = ""
    delivered: str = ""
    files: list[str] = field(default_factory=list)
    named: list[str] = field(default_factory=list)

    @property
    def adopt(self) -> bool:
        return self.decision == ADOPT

    def as_dict(self) -> dict:
        return {
            "decision": self.decision,
            "reason": self.reason,
            "reviewed": self.reviewed,
            "delivered": self.delivered,
            "files": list(self.files),
            "named": list(self.named),
        }


def _short(value: str, keep: int = 12) -> str:
    return str(value or "").strip().lower()[:keep]


def _same(left: str, right: str) -> bool:
    a, b = str(left or "").strip().lower(), str(right or "").strip().lower()
    if not a or not b:
        return False
    return a == b or a.startswith(b) or b.startswith(a)


def is_test_file(path: str) -> bool:
    """A file the suite owns: its directory, its basename prefix or its suffix."""
    name = str(path or "").strip().lstrip("./").lower()
    if not name:
        return False
    if name.startswith(TEST_DIRS) or "/tests/" in name or "/test/" in name:
        return True
    base = name.rsplit("/", 1)[-1]
    if base.startswith("test_"):
        return True
    return base.endswith(TEST_SUFFIXES)


def findings_files(entries: Iterable[Mapping]) -> list[str]:
    """Every file the review's own findings named (``file``/``path``/``file_path``)."""
    out: list[str] = []
    for entry in entries or ():
        if not isinstance(entry, Mapping):
            continue
        for key in ("file", "path", "file_path", "filename"):
            value = str(entry.get(key) or "").strip()
            if value:
                out.append(value.lstrip("./"))
                break
    seen: list[str] = []
    for name in out:
        if name not in seen:
            seen.append(name)
    return seen


def only_benign_changes(files: Iterable[str], named: Iterable[str]) -> tuple[bool, list[str]]:
    """Whether the diff is test-only or entirely covered by the findings.

    Returns ``(ok, offending)``: the files that are neither a test nor a file a
    finding named. A diff with NO files is not benign -- an empty difference is
    a different verdict (exact head), and treating it as adoptable would let a
    silent rebuild through.
    """
    changed = [str(name or "").strip().lstrip("./") for name in files or () if str(name or "").strip()]
    known = {str(name or "").strip().lstrip("./") for name in named or ()}
    if not changed:
        return False, []
    offending = [name for name in changed if not is_test_file(name) and name not in known]
    return (not offending), offending


def adopt_reviewed_head(
    *,
    reviewed: str,
    delivered: str,
    approved_head: str,
    branch_tip: str,
    repo: str | None = None,
    files: Iterable[str] | None = None,
    findings: Iterable[Mapping] = (),
    ancestor: Callable[[str, str, str], bool] | None = None,
    changed: Callable[[str, str, str], list[str] | None] | None = None,
) -> Adoption:
    """Decide whether the reviewed head may be adopted (gates 1-4 above).

    ``ancestor(repo, ancestor, descendant)`` and ``changed(repo, older, newer)``
    are injected; the defaults are :mod:`hive.workers.doctor_head_match`'s own
    hardened git plumbing, imported lazily so this module stays cheap.
    """
    reviewed_s, delivered_s = str(reviewed or "").strip().lower(), str(delivered or "").strip().lower()
    base = {"reviewed": reviewed_s, "delivered": delivered_s}
    # gate 2 first: without an approval for X there is no question to ask
    if not _same(approved_head, reviewed_s):
        return Adoption(ASK, NO_APPROVAL, **base)
    if not reviewed_s or not delivered_s or _same(reviewed_s, delivered_s):
        # an exact head is the existing path, not this one
        return Adoption(ASK, NOT_DESCENDANT, **base)
    if ancestor is None or changed is None:
        from hive.workers import doctor_head_match as hm

        if ancestor is None:
            def ancestor(r, a, d):  # noqa: E306 - the hardened probe is the default
                return hm.is_ancestor_or_same(r, a, d) if r else False

        if changed is None:
            def changed(r, a, d):  # noqa: E306
                return hm.changed_files(r, a, d) if r else None

    if not ancestor(repo or "", delivered_s, reviewed_s):
        return Adoption(ASK, NOT_DESCENDANT, **base)
    if not _same(branch_tip, reviewed_s):
        return Adoption(ASK, BRANCH_MOVED, **base)
    diff = list(files) if files is not None else changed(repo or "", delivered_s, reviewed_s)
    if diff is None:
        return Adoption(ASK, UNPROVEN, **base)
    named = findings_files(findings)
    ok, offending = only_benign_changes(diff, named)
    out = Adoption(ADOPT, "", **base)
    out.files = [str(name).lstrip("./") for name in diff]
    out.named = named
    if ok:
        return out
    out.decision = ASK
    if not diff:
        out.reason = UNPROVEN
    elif offending:
        out.reason = f"{NEW_WORK}:{','.join(offending[:3])}"
    else:
        out.reason = NEW_WORK
    return out
