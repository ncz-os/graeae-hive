"""The merged-rebase proof of the doctor's obsolete-delivery settle (retirement row 14, 2026-11-11).

``doctor_remediation.classify_obsolete`` settled a delivered row whose branch
was never merged as such but whose CONTENT the target already carries -- a
rebase, a squash merge, a re-split of the same commits -- with one hard guard
(``_merge_adds_nothing``): merging the head into the target leaves the target's
tree unchanged (``git merge-tree --write-tree``). Reachability never sees this,
so such rows stayed open for ever.

The control plane answers the same question on the merge port, with the two
commands the repository host's forced shell allows: ``merge-tree --write-tree
--no-messages <target> <head>`` for the merged tree, and ``diff --quiet <tree>
<target>`` for "unchanged" (the doctor compared against ``<target>^{tree}``,
a revision form the port does not accept). Fail closed everywhere: a conflict
is content the target lacks (``False``), an unreadable answer is unknown
(``None``) and unknown never closes anything.

The fact (``content_landed``) rides the lifecycle row the way
``head_merged_into_target`` does (``hive.cp.runner.with_superseded``); the
disposition engine reads it as ``superseded_by_merged`` and the
``close_with_evidence`` handler cancels the row as ``obsolete_delivery:superseded``
with the proof, the doctor's own wording. A merged (ancestor) head keeps its
2026-11-06 ``done`` close; this proof applies only to a head the target does NOT
contain.
"""

from __future__ import annotations

import re
from typing import Any

#: the doctor's settle rule and outcome words, kept on the row's closure evidence
SETTLE_RULE = "settle_obsolete_delivery"
OUTCOME_SUPERSEDED = "superseded"
CLOSE_REASON = f"obsolete_delivery:{OUTCOME_SUPERSEDED}"
MERGE_PROOF = "merge_tree_unchanged"
_OBJECT = re.compile(r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")


def merged_tree(code: int, out: str) -> str:
    """The tree ``merge-tree --write-tree`` printed on a CLEAN merge (exit 0), else ``""``.

    Only a first line that is exactly an object name counts: a leading message (an older git, an unknown
    revision) reads as no tree. Exit 1 is a conflict and is not read here.
    """
    if code != 0:
        return ""
    first = (out or "").strip().splitlines()[0].strip().lower() if (out or "").strip() else ""
    return first if _OBJECT.match(first) else ""


def content_landed(port: Any, repo: str, target_sha: str, head_sha: str) -> bool | None:
    """Whether merging ``head_sha`` into ``target_sha`` leaves the target's tree unchanged.

    ``True``: the target already carries every byte the head would bring (the doctor's superseded verdict).
    ``False``: the merge conflicts or changes the tree (real work, not in the target). ``None``: the port
    cannot say (no ``run_git``, a transport failure, an unreadable answer), and unknown settles nothing.
    """
    run = getattr(port, "run_git", None)
    if not callable(run) or not target_sha or not head_sha or target_sha == head_sha:
        return None
    try:
        code, out, _err = run(repo, "merge-tree", "--write-tree", "--no-messages", target_sha, head_sha)
    except Exception:  # noqa: BLE001 - a transport failure is an unknown fact
        return None
    if code == 1:
        return False  # a conflict: the head carries content the target lacks
    tree = merged_tree(code, out)
    if not tree:
        return None
    try:
        code, _out, _err = run(repo, "diff", "--quiet", tree, target_sha)
    except Exception:  # noqa: BLE001
        return None
    if code == 0:
        return True
    if code == 1:
        return False
    return None


def closure_evidence(row: Any, evidence: Any, *, by: str) -> dict[str, Any]:
    """The proof saved on the cancelled row (the doctor's ``obsolete_evidence`` shape, settled by the loop)."""
    return {
        "settled_by": by,
        "rule": SETTLE_RULE,
        "outcome": OUTCOME_SUPERSEDED,
        "merge_proof": MERGE_PROOF,
        "target": str(row.get("target_branch") or ""),
        "head_sha": str(row.get("head_sha") or ""),
        "head_branch": str(row.get("head_branch") or ""),
        "reason": CLOSE_REASON,
        "superseded_by_content": evidence.get("content_landed") is True,
    }
