"""Doctor autonomy round 2 (operator 2026-11-02): the rows round 1 still left for a human.

Measured on the live board after round 1 (``doctor_next`` on every row):

* **stale base** -- a review can never pass when the head cannot be merged
  into its target (``git merge-tree`` conflicts) or carries another line's
  history (gh-codex-per-job-model: 213 commits ahead, 194 not in the target;
  zf-d8-cooldown: a conflict in ``crates/zoder-core/src/lib.rs``). No review is
  submitted for such a head; ONE rebase continuation of the same task is
  opened (cap :data:`CONTINUATION_MAX`), ``doctor_next = {owner: author,
  reason: stale_base}``.
* **not pushed** -- the head lives only in a worker workspace. A newer row of
  the same task whose delivery is merged supersedes it (cancel with
  evidence); else ONE lost-work continuation is opened (same cap); else the
  operator owns it, with the workspace path.
* a row whose doctor continuation has DELIVERED (pushed, non-empty) is
  superseded by it and cancelled with the evidence: the work now lives on
  the continuation's row.
* :class:`SweepWatchdog` -- a stuck or silent sweep posts ONE alert to
  ``orchestrator.coordination`` (and one recovery).

Every decision is pure given its callables; ``doctor.py`` wires the bus, the
read-only git mirror and the durable store. Lane-B rows are never touched,
``HIVE_DOCTOR_REMEDIATE=0`` stops every write, a dry run writes nothing, and
every write re-reads the row (cancel = result compare-and-set on the proven
delivery; submit = a deterministic ``idempotency_key``).
"""

from __future__ import annotations

import logging
import os
import re
import sys
import threading
import time
from collections.abc import Callable
from typing import Any

from hive.workers import doctor_head_match as hm
from hive.workers import doctor_remediation as dr

log = logging.getLogger("hive.doctor.autonomy")


def _env_int(name: str, default: int) -> int:
    try:
        value = int(float(os.environ.get(name, "") or default))
    except ValueError:
        return default
    return value if value >= 0 else default


#: A head this many commits behind its target is stale even without a conflict.
STALE_MAX_BEHIND = _env_int("HIVE_DOCTOR_STALE_BASE_MAX_BEHIND", 200)
#: Commits ahead of the target that are neither this row's delivery nor in the
#: target (patch-id): above this the branch carries another line's history.
STALE_MAX_FOREIGN = _env_int("HIVE_DOCTOR_STALE_BASE_MAX_FOREIGN", 20)
#: Continuations (rebase or lost-work) one row may get before the operator owns it.
CONTINUATION_MAX = _env_int("HIVE_DOCTOR_AUTONOMY_CONTINUATION_MAX", 2)
#: Writes (continuations opened + rows cancelled) one sweep may make.
MAX_PER_SWEEP = _env_int("HIVE_DOCTOR_AUTONOMY_MAX_PER_SWEEP", 3)

STALE_BASE = "stale_base"
NOT_PUSHED = "not_pushed"
RECORD_PREFIX = f"{dr._KEY_MARK}:autonomy"
EVIDENCE_KEY = "superseded_evidence"

_IN_FLIGHT = frozenset({"queued", "offered", "claimed", "running", "queued_rescue"})
_DATE_SUFFIX_RE = re.compile(r"-\d{8}$")
_ROUND_SUFFIX_RE = re.compile(r"-(r\d+|rebase)$")


# ── Pure helpers ────────────────────────────────────────────────────────────


def task_slug(branch: Any) -> str:
    """``hv/gh-doctor-workdir-exec-r2-20261031`` -> ``hv/gh-doctor-workdir-exec`` ('' when none)."""
    slug = _DATE_SUFFIX_RE.sub("", str(branch or "").strip())
    while True:
        shorter = _ROUND_SUFFIX_RE.sub("", slug)
        shorter = _DATE_SUFFIX_RE.sub("", shorter)
        if shorter == slug:
            break
        slug = shorter
    return slug if "/" in slug and len(slug.split("/", 1)[1]) >= 3 else ""


def merge_target(row: dict[str, Any]) -> str:
    """Where the row's work lands: its base when that is a real line, else the integration target."""
    base = str(row.get("base_branch") or "").strip()
    if base and dr._valid_branch(base) and not dr.is_work_branch(base):
        return base
    return dr.integration_target(row)


def row_started_at(row: dict[str, Any]) -> float:
    from hive.workers import doctor_closure

    return float(doctor_closure.row_started_at(row) or 0.0)


def _is_work_row(row: dict[str, Any]) -> bool:
    return isinstance(row, dict) and not dr._is_report_kind(row) and not dr.is_verify_kind(row)


def _short(sha: str) -> str:
    return str(sha or "")[:12]


# ── Stale base ──────────────────────────────────────────────────────────────


def stale_base(repo: str, row: dict[str, Any]) -> dict[str, Any] | None:
    """Whether the delivered head can be merged into its target, from git (None = unknown).

    ``{stale, target, target_sha, head, behind, foreign, conflicts, why}``.
    Fail closed: a target or head the mirror does not hold, or a git question
    that fails, is None -- never "stale"."""
    target = merge_target(row)
    head = dr.delivered_head(row)
    if not target or not hm.is_full_sha(head) or not hm.has_commit(repo, head):
        return None
    target_sha = dr._branch_sha(repo, target)
    if not target_sha:
        return None
    ok, out = dr._git_ok(repo, "rev-list", "--count", f"{head}..{target_sha}")
    if not ok or not out.strip().isdigit():
        return None
    behind = int(out.strip())
    marks = dr._cherry_marks(repo, target_sha, head)
    if marks is None:
        return None
    delivered = dr.delivered_commits(row)
    foreign = [
        sha
        for sha, mark in marks.items()
        if mark == "+" and not any(sha.startswith(d) or d.startswith(sha) for d in delivered)
    ]
    code, merged = hm._git(repo, "merge-tree", "--write-tree", "--name-only", "--no-messages", target_sha, head)
    if code not in (0, 1):
        return None
    lines = [ln.strip() for ln in merged.splitlines() if ln.strip()]
    if not lines or not hm.is_full_sha(lines[0]):
        return None
    conflicts = sorted(set(lines[1:])) if code == 1 else []
    hunks = conflict_hunks(repo, lines[0], conflicts) if conflicts else {}
    why = []
    if conflicts:
        why.append(f"merge conflict with {target} in {', '.join(conflicts[:3])}")
    if behind > STALE_MAX_BEHIND:
        why.append(f"{behind} commits behind {target}")
    if len(foreign) > STALE_MAX_FOREIGN:
        why.append(f"{len(foreign)} commits ahead that are neither this task's nor in {target}")
    return {
        "stale": bool(why),
        "target": target,
        "target_sha": target_sha,
        "head": head,
        "behind": behind,
        "foreign": len(foreign),
        "conflicts": conflicts[:10],
        "conflict_hunks": hunks,
        "why": "; ".join(why),
    }


#: Bytes of conflict text one rebase brief carries (per hunk, per file, in all).
HUNK_MAX_BYTES, FILE_MAX_BYTES, HUNKS_MAX_BYTES = 1500, 3000, 6000


def conflict_hunks(repo: str, tree: str, files: list[str]) -> dict[str, str]:
    """The conflicted regions (``<<<<<<<`` .. ``>>>>>>>``) of the merge-tree result, bounded.

    Part C (operator 2026-11-02): the rebase continuation's brief names WHAT
    conflicts, not only where, so the fixer resolves those hunks instead of
    rediscovering them. Unreadable is empty (the brief still names the files)."""
    out: dict[str, str] = {}
    total = 0
    for path in files[:3]:
        code, text = hm._git(repo, "cat-file", "-p", f"{tree}:{path}")
        if code != 0:
            continue
        found, cur, inside = [], [], False
        for line in text.splitlines(keepends=True):
            if line.startswith("<<<<<<<"):
                inside, cur = True, [line]
                continue
            if inside:
                cur.append(line)
                if line.startswith(">>>>>>>"):
                    inside = False
                    found.append("".join(cur)[:HUNK_MAX_BYTES])
        body = "".join(found)[:FILE_MAX_BYTES]
        if not body or total + len(body) > HUNKS_MAX_BYTES:
            continue
        out[path] = body
        total += len(body)
    return out


# ── Siblings ────────────────────────────────────────────────────────────────


def newer_siblings(
    row: dict[str, Any], rows: list[dict[str, Any]], *, include_stacked: bool = True
) -> list[dict[str, Any]]:
    """Newer WORK rows of the same task (same repo, same task slug), newest first.

    ``include_stacked=False`` drops rows stacked ON this row (their base is
    this row's head branch): they build on this work, they do not redo it."""
    slug = task_slug(row.get("head_branch"))
    if not slug:
        return []
    started = row_started_at(row)
    out = []
    for other in rows or []:
        if not _is_work_row(other) or str(other.get("id") or "") == str(row.get("id") or ""):
            continue
        if dr.row_repo(other) != dr.row_repo(row) or dr.is_lane_b_owned(other):
            continue
        if task_slug(other.get("head_branch")) != slug or row_started_at(other) <= started:
            continue
        if (
            not include_stacked
            and str(other.get("base_branch") or "").strip() == str(row.get("head_branch") or "").strip()
        ):
            # Stacked ON this row (live: gh-triage-scenarios-r2 is based on the
            # r1 branch): it builds on this work, it does not redo it. Counting
            # it deadlocked the pair (r1 waited on r2, r2 on r1).
            continue
        out.append(other)
    return sorted(out, key=row_started_at, reverse=True)


def merged_sibling(repo: str, row: dict[str, Any], siblings: list[dict[str, Any]]) -> dict[str, Any] | None:
    """A newer row of the same task whose delivered head is in the target (git-proven), or None.

    The sibling must have DELIVERED (commits, head off this row's own base):
    an empty rerun's head is its base and trivially "merged"."""
    target = merge_target(row)
    target_sha = dr._branch_sha(repo, target) if target else ""
    if not target_sha:
        return None
    own_base = str(dr.result_dict(row).get("base_sha") or "").strip().lower()
    for other in siblings:
        head = dr.delivered_head(other)
        if not hm.is_full_sha(head) or not dr.delivered_commits(other) or dr.is_empty_delivery(other):
            continue
        if not hm.has_commit(repo, head) or not hm.is_ancestor_or_same(repo, head, target_sha):
            continue
        if hm.is_full_sha(own_base) and hm.has_commit(repo, own_base) and hm.is_ancestor_or_same(repo, head, own_base):
            continue  # the sibling delivered nothing past where this row started
        return {
            "sibling": str(other.get("id") or ""),
            "sibling_head": head,
            "sibling_branch": str(other.get("head_branch") or ""),
            "target": target,
            "target_sha": target_sha,
        }
    return None


# ── Continuations ───────────────────────────────────────────────────────────


def record_key(job_id: str) -> str:
    return f"{RECORD_PREFIX}:continuations:{job_id}"


def continuation_record(state: Any, job_id: str) -> dict[str, Any]:
    raw = state.value(record_key(job_id), None) if hasattr(state, "value") else None
    if not isinstance(raw, dict) or not isinstance(raw.get("jobs"), list):
        return {"jobs": []}
    return {**raw, "jobs": [j for j in raw["jobs"] if isinstance(j, dict) and j.get("id")]}


def child_delivered(child: dict[str, Any] | None) -> bool:
    """A continuation that delivered real, pushed work (the original is then superseded)."""
    if not isinstance(child, dict) or str(child.get("status") or "") not in ("needs-review", "done"):
        return False
    from hive.workers import doctor_closure

    if dr.is_empty_delivery(child) or doctor_closure.not_pushed(child):
        return False
    return bool(dr.delivered_commits(child)) and hm.is_full_sha(dr.delivered_head(child))


def _original_task(row: dict[str, Any]) -> str:
    return str(row.get("description") or "").strip()


def rebase_brief(row: dict[str, Any], check: dict[str, Any], *, head: str) -> str:
    if head == str(row.get("head_branch") or "").strip():
        return refresh_brief(row, check, head=head)
    commits = dr.delivered_commits(row)
    return "\n".join(
        [
            f"Rebase continuation of work job {row.get('id')} ({row.get('kind') or 'work'}) in {dr.row_repo(row)}.",
            f"This job's HEAD BRANCH is {head} and its BASE is {check['target']} (cut from {_short(check['target_sha'])}); "
            "they replace the HEAD BRANCH and BASE the original task names below.",
            f"The delivered branch {row.get('head_branch')} (tip {check['head']}) cannot be merged into "
            f"{check['target']}: {check['why']}.",
            f"Re-apply ONLY this task's commits onto {head}: git fetch origin {row.get('head_branch')} and cherry-pick "
            f"{', '.join(_short(c) for c in commits) or 'the task commits'} in order, resolving conflicts in favour of "
            f"the current {check['target']} code while keeping the task's intent. Never bring in other work from that "
            "branch's history. Run the tests the task names, then push the head branch. If the target already "
            "contains everything the task asks for, commit nothing and say so in your report.",
            *_hunk_lines(check),
            "",
            "Original task, verbatim:",
            _original_task(row),
        ]
    )


def refresh_brief(row: dict[str, Any], check: dict[str, Any], *, head: str) -> str:
    """HCP-03: the stale branch is refreshed IN PLACE (a merge of the target), never on a sibling."""
    target = check["target"]
    return "\n".join(
        [
            f"Refresh of work job {row.get('id')} ({row.get('kind') or 'work'}) in {dr.row_repo(row)}, in place.",
            f"This job's HEAD BRANCH is {head} (the delivered branch itself, tip {check['head']}) and its BASE is "
            f"{target} (at {_short(check['target_sha'])}); they replace the HEAD BRANCH and BASE the original task "
            "names below.",
            f"The branch cannot be merged into {target}: {check['why']}.",
            f"Check {head} out, run git fetch origin {target} and git merge origin/{target}, resolving conflicts in "
            f"favour of the current {target} code while keeping the task's intent. Never force-push and never "
            "rewrite the branch's history: the new head is a fast-forward of the old one. Run the tests the task "
            "names, then push the head branch. If the target already contains everything the task asks for, "
            "commit nothing and say so in your report.",
            *_hunk_lines(check),
            "",
            "Original task, verbatim:",
            _original_task(row),
        ]
    )


def _hunk_lines(check: dict[str, Any]) -> list[str]:
    hunks = check.get("conflict_hunks") or {}
    if not hunks:
        return []
    lines = ["", f"Conflicts git merge-tree reports against {check['target']} (resolve exactly these):"]
    for path, text in hunks.items():
        lines += [f"--- {path}", text.rstrip("\n")]
    return lines


def lost_work_brief(row: dict[str, Any], *, head: str, base: str) -> str:
    res = dr.result_dict(row)
    fin = res.get("finalizer") if isinstance(res.get("finalizer"), dict) else {}
    remote = str(res.get("remote_sha") or "").strip()
    return "\n".join(
        [
            f"Lost-work continuation of work job {row.get('id')} ({row.get('kind') or 'work'}) in {dr.row_repo(row)}.",
            f"This job's HEAD BRANCH is {head} and its BASE is {base}; they replace the HEAD BRANCH and BASE the "
            "original task names below.",
            f"The previous run committed {len(dr.delivered_commits(row))} commit(s) ending at "
            f"{dr.delivered_head(row)} but its worker stopped before pushing (finalizer "
            f"{fin.get('status') or 'unknown'}{': ' + str(fin.get('error')) if fin.get('error') else ''}); the git host "
            f"holds the branch only up to {_short(remote) or 'its base'}. Those unpushed commits are lost to the fleet.",
            f"Redo what is missing of the task below on {head}, commit, and push the head branch.",
            "",
            "Original task, verbatim:",
            _original_task(row),
        ]
    )


def continuation_spec(row: dict[str, Any], *, why: str, round_no: int, head: str, base: str, brief: str) -> dict:
    """The new job: same task on ``head`` (the row's own branch by default, HCP-03; a legacy
    ``<head>-rN`` sibling only with ``HIVE_DOCTOR_SIBLING_BRANCHES=1``), the row as its parent."""
    root, _own = dr.continuation_lineage(row)
    tip = dr.delivered_head(row)
    preferred = [str(m) for m in row.get("preferred_models") or [] if m] or (
        [str(row["claimed_model"])] if row.get("claimed_model") else []
    )
    return {
        "kind": row.get("kind"),
        "description": brief,
        "repo": row.get("repo"),
        "project": row.get("project"),
        "head_branch": head,
        "base_branch": base,
        "eligible_kinds": list(row.get("eligible_kinds") or []),
        "preferred_models": preferred,
        "max_cost_tier": row.get("max_cost_tier"),
        "priority": row.get("priority") or 0,
        "parent_job_id": str(row.get("id") or ""),
        # Deterministic: a submit retried after a timeout returns the same job.
        "idempotency_key": f"{dr.CONTINUATION_KEY_PREFIX}:{root}:r{int(round_no)}:{_short(tip) or 'nohead'}:{why}",
    }


# ── The per-row decision ────────────────────────────────────────────────────


class Budget:
    """Writes left in this sweep (continuations + cancels)."""

    def __init__(self, cap: int):
        self.left = int(cap)

    def take(self) -> bool:
        if self.left <= 0:
            return False
        self.left -= 1
        return True


def _next(reason: str, action: str, owner: str) -> dict[str, str]:
    return {"reason": reason, "action": action, "owner": owner}


def decide(
    row: dict[str, Any],
    *,
    state: Any,
    mirror: Callable[[dict[str, Any]], str | None],
    all_rows: Callable[[], list[dict[str, Any]]],
    job_lookup: Callable[[str], dict | None],
    submit: Callable[[dict], tuple[int, Any]],
    cancel: Callable[[str, dict, str, dict], tuple[int, Any]],
    open_heads: set[str],
    budget: Budget,
    now: float,
    dry_run: bool,
) -> dict[str, Any] | None:
    """What round 2 does with ONE needs-review work row; None = not its business.

    Returns ``{"closure": outcome, "next": doctor_next or None, "settled": bool}``.
    ``closure`` replaces the strong-review outcome for the row (no review is
    submitted); ``settled`` means the row was cancelled this sweep."""
    from hive.workers import doctor_closure

    if (
        not _is_work_row(row)
        or str(row.get("status") or "") != "needs-review"
        or dr.is_lane_b_owned(row)
        or dr.is_empty_delivery(row)
        or not dr.delivered_head(row)
    ):
        return None
    jid = str(row.get("id") or "")
    record = continuation_record(state, jid)
    jobs = record["jobs"]
    if jobs:
        last = jobs[-1]
        try:
            child = job_lookup(str(last["id"]))
        except Exception as exc:  # noqa: BLE001 -- unreadable is "still open", never "failed"
            log.warning("autonomy: continuation %s unreadable: %s", str(last["id"])[:12], exc)
            return {"closure": "continuation_open", "next": _open_next(record, last, "unreadable"), "settled": False}
        if child_delivered(child):
            return _supersede(
                row,
                {
                    "continuation": str(last["id"]),
                    "continuation_head": dr.delivered_head(child),
                    "continuation_branch": str(child.get("head_branch") or ""),
                    "why": record.get("why"),
                },
                f"superseded: doctor continuation {last['id']} delivered {_short(dr.delivered_head(child))} on "
                f"{child.get('head_branch')}",
                state=state,
                job_lookup=job_lookup,
                cancel=cancel,
                budget=budget,
                now=now,
                dry_run=dry_run,
            )
        status = str((child or {}).get("status") or "")
        if child is not None and (status in _IN_FLIGHT or status == "needs-review"):
            return {"closure": "continuation_open", "next": _open_next(record, last, status), "settled": False}
        # failed / cancelled / purged / delivered nothing: the next round, if the cap allows.
    if doctor_closure.not_pushed(row):
        return _not_pushed(
            row,
            record,
            state=state,
            mirror=mirror,
            all_rows=all_rows,
            job_lookup=job_lookup,
            submit=submit,
            cancel=cancel,
            budget=budget,
            now=now,
            dry_run=dry_run,
        )
    repo = mirror(row)
    if not repo:
        return None
    try:
        check = stale_base(repo, row)
    except Exception as exc:  # noqa: BLE001 -- unknown is never "stale"
        log.warning("autonomy: stale-base check failed for %s: %s", jid[:12], exc)
        return None
    if not check or not check["stale"]:
        return None
    base = str(row.get("base_branch") or "").strip()
    if dr.is_work_branch(base) and base in open_heads:
        # Stacked on another open row: that row is rebased (and merged) first.
        return {
            "closure": STALE_BASE,
            "next": _next(
                STALE_BASE,
                f"{check['why']}; stacked on open branch {base}, which is rebased first",
                doctor_closure.OWNER_DOCTOR,
            ),
            "settled": False,
        }
    try:
        rows = all_rows()
    except Exception as exc:  # noqa: BLE001 -- no sibling listing: open nothing
        log.warning("autonomy: sibling listing failed: %s", exc)
        return None
    live = [
        s
        for s in newer_siblings(row, rows, include_stacked=False)
        if str(s.get("status") or "") in _IN_FLIGHT | {"needs-review"}
    ]
    if live:
        sib = live[0]
        return {
            "closure": STALE_BASE,
            "next": _next(
                STALE_BASE,
                f"{check['why']}; newer row {sib.get('id')} ({sib.get('status')}) on "
                f"{sib.get('head_branch')} is redoing the task",
                doctor_closure.OWNER_AUTHOR,
            ),
            "settled": False,
        }
    if not dr.sibling_branches_enabled() and int(check.get("foreign") or 0) > STALE_MAX_FOREIGN:
        # HCP-03: a refresh in place is a merge of the target into the branch.
        # A merge cannot drop another line's commits from the branch's history
        # and the doctor never force-pushes, so only a person can untangle it.
        return {
            "closure": "stale_base_foreign_history",
            "next": _next(
                STALE_BASE,
                f"{check['why']}; a same-branch refresh cannot drop another line's history from "
                f"{row.get('head_branch')} (no force-push); operator rebases it by hand, cancels it, or sets "
                f"{dr.SIBLING_BRANCHES_ENV}=1 for a legacy -rN rebase",
                doctor_closure.OWNER_OPERATOR,
            ),
            "settled": False,
        }
    return _open(
        row,
        record,
        STALE_BASE,
        check["why"],
        base=check["target"],
        brief=lambda head: rebase_brief(row, check, head=head),
        evidence=check,
        state=state,
        submit=submit,
        budget=budget,
        now=now,
        dry_run=dry_run,
    )


def _open_next(record: dict[str, Any], last: dict[str, Any], status: str) -> dict[str, str]:
    from hive.workers import doctor_closure

    n = len(record["jobs"])
    return _next(
        str(record.get("why") or "continuation"),
        f"continuation {last['id']} ({status or 'submitted'}) on {last.get('branch')} ({n}/{CONTINUATION_MAX}); "
        "this row is cancelled once it delivers",
        doctor_closure.OWNER_AUTHOR,
    )


def _not_pushed(row, record, *, state, mirror, all_rows, job_lookup, submit, cancel, budget, now, dry_run):
    from hive.workers import doctor_closure

    res = dr.result_dict(row)
    repo = mirror(row)
    if not repo:
        return None  # no git proof of what superseded it: decide nothing
    try:
        siblings = newer_siblings(row, all_rows())
        sibling = merged_sibling(repo, row, siblings)
    except Exception as exc:  # noqa: BLE001 -- unproven: decide nothing this sweep
        log.warning("autonomy: sibling check failed for %s: %s", str(row.get("id"))[:12], exc)
        return None
    if sibling:
        return _supersede(
            row,
            sibling,
            f"superseded: newer row {sibling['sibling']} of the same task delivered "
            f"{_short(sibling['sibling_head'])}, merged into {sibling['target']} at {_short(sibling['target_sha'])}; "
            f"this row's head {_short(dr.delivered_head(row))} was never pushed",
            state=state,
            job_lookup=job_lookup,
            cancel=cancel,
            budget=budget,
            now=now,
            dry_run=dry_run,
        )
    live = [
        x
        for x in newer_siblings(row, siblings, include_stacked=False)
        if str(x.get("status") or "") in _IN_FLIGHT | {"needs-review"}
    ]
    if live:
        return {
            "closure": NOT_PUSHED,
            "next": _next(
                NOT_PUSHED,
                f"head {_short(dr.delivered_head(row))} never pushed; newer row {live[0].get('id')} "
                f"({live[0].get('status')}) on {live[0].get('head_branch')} is redoing the task",
                doctor_closure.OWNER_AUTHOR,
            ),
            "settled": False,
        }
    held = dr.preserved_held_ref(row)
    if held:
        # ORDER D1: the blocked delivery already pushed refs/hive-held/<job-id>,
        # so the commits are NOT lost: no lost-work continuation (it would redo
        # finished work and could meet the same delivery gate). The operator
        # adopts the ref or reruns the author.
        return {
            "closure": NOT_PUSHED,
            "next": _next(
                NOT_PUSHED,
                f"head {_short(dr.delivered_head(row))} is preserved on ARGONAS at {held}; "
                "the review findings are in the job result; adopt the held ref or rerun "
                "the author, no workspace rescue needed",
                doctor_closure.OWNER_OPERATOR,
            ),
            "settled": False,
        }
    head_branch = str(row.get("head_branch") or "").strip()
    base = head_branch if head_branch and dr._branch_sha(repo, head_branch) else str(row.get("base_branch") or "")
    if not base:
        return None
    fin = res.get("finalizer") if isinstance(res.get("finalizer"), dict) else {}
    why = f"head {_short(dr.delivered_head(row))} never reached the git host ({fin.get('status') or 'remote_verified false'})"
    out = _open(
        row,
        record,
        NOT_PUSHED,
        why,
        base=base,
        brief=lambda head: lost_work_brief(row, head=head, base=base),
        evidence={"why": why},
        state=state,
        submit=submit,
        budget=budget,
        now=now,
        dry_run=dry_run,
    )
    if out and out["closure"] == "continuation_exhausted":
        where = str(res.get("workspace_preserved") or "unknown workspace")
        host = str(res.get("host") or res.get("worker_host") or "") or "host not recorded"
        out["next"] = _next(
            NOT_PUSHED,
            f"{why}; {len(record['jobs'])} lost-work continuation(s) failed; rescue {host}:{where} or rerun",
            doctor_closure.OWNER_OPERATOR,
        )
    return out


def _open(row, record, why_kind, why, *, base, brief, evidence, state, submit, budget, now, dry_run):
    from hive.workers import doctor_closure

    jid = str(row.get("id") or "")
    jobs = record["jobs"]
    if len(jobs) >= CONTINUATION_MAX:
        return {
            "closure": "continuation_exhausted",
            "next": _next(
                why_kind,
                f"{why}; {len(jobs)} continuation(s) did not deliver; operator decides",
                doctor_closure.OWNER_OPERATOR,
            ),
            "settled": False,
        }
    round_no = len(jobs) + 1
    head = dr.continuation_branch(row, round_no)
    if not head:
        # No branch to continue from: a submit could only be refused (422) on
        # every sweep. The row needs a person to name the branch or cancel it.
        return {
            "closure": f"no_branch_{why_kind}",
            "next": _next(
                why_kind,
                f"{why}; the row names no delivered branch to continue from (no head_branch, no remote_ref); "
                "operator rebases it by hand or cancels it",
                doctor_closure.OWNER_OPERATOR,
            ),
            "settled": False,
        }
    spec = continuation_spec(row, why=why_kind, round_no=round_no, head=head, base=base, brief=brief(head))
    pending = _next(
        why_kind,
        f"{why}; the doctor opens continuation {round_no}/{CONTINUATION_MAX} on {head}",
        doctor_closure.OWNER_DOCTOR,
    )
    if dry_run or not dr.REMEDIATE_ENABLED:
        return {"closure": f"would_open_{why_kind}", "next": pending, "settled": False, "spec": spec}
    if dr.continuations_last_hour(state, now) >= dr.CONTINUE_MAX_PER_HOUR or not budget.take():
        return {"closure": f"deferred_{why_kind}", "next": pending, "settled": False}
    if not dr.state_durable(state):
        return {"closure": dr.DURABLE_STATE_UNAVAILABLE, "next": pending, "settled": False}
    dr._reserve_hourly(state, now)
    code, resp = submit(spec)
    new_id = resp.get("id") if isinstance(resp, dict) else None
    if code not in (200, 201) or not new_id:
        log.warning("autonomy: continuation submit for %s failed http=%s", jid[:12], code)
        return {"closure": f"submit_failed_{why_kind}", "next": pending, "settled": False}
    entry = {"id": str(new_id), "branch": head, "base": base, "at": now, "head": dr.delivered_head(row)}
    state.set_value(record_key(jid), {"why": why_kind, "detail": why, "jobs": [*jobs, entry]}, ttl=dr.MARK_TTL_SEC)
    root, _own = dr.continuation_lineage(row, state)
    state.set_value(dr._lineage_key(str(new_id)), {"root": root, "round": round_no}, ttl=dr.MARK_TTL_SEC)
    log.info("autonomy: %s continuation %s for %s on %s: %s", why_kind, str(new_id)[:12], jid[:12], head, why)
    return {
        "closure": f"opened_{why_kind}",
        "next": _open_next({"why": why_kind, "jobs": [*jobs, entry]}, entry, "queued"),
        "settled": False,
        "evidence": evidence,
    }


def _supersede(row, evidence, reason, *, state, job_lookup, cancel, budget, now, dry_run):
    from hive.workers import doctor_closure

    jid = str(row.get("id") or "")
    pending = _next("superseded", reason, doctor_closure.OWNER_DOCTOR)
    if dry_run or not dr.REMEDIATE_ENABLED:
        return {"closure": "would_supersede", "next": pending, "settled": False}
    if not budget.take():
        return {"closure": "deferred_supersede", "next": pending, "settled": False}
    try:
        current = job_lookup(jid)
    except Exception:  # noqa: BLE001 -- unreadable is not "unchanged"
        current = None
    res = dr.result_dict(row)
    if (
        not isinstance(current, dict)
        or str(current.get("status") or "") != "needs-review"
        or dr.delivered_head(current) != dr.delivered_head(row)
        or dr.result_dict(current).get("commits") != res.get("commits")
    ):
        return {"closure": "row_changed", "next": None, "settled": False}
    fields = {EVIDENCE_KEY: {"settled_by": "doctor", "rule": "autonomy_supersede", **evidence, "at": now}}
    expected = {"head_sha": res.get("head_sha"), "commits": res.get("commits"), "review_state": res.get("review_state")}
    code, resp = cancel(jid, fields, reason, expected)
    if code not in (200, 201, 204) or dr._refusal(resp, jid):
        return {"closure": "supersede_refused", "next": pending, "settled": False}
    log.info("autonomy: cancelled %s: %s", jid[:12], reason)
    return {"closure": "superseded", "next": None, "settled": True}


# ── Self-watchdog ───────────────────────────────────────────────────────────

#: A sweep running longer than this is stuck.
SWEEP_MAX_SEC = float(_env_int("HIVE_DOCTOR_SWEEP_MAX_SEC", 900))
#: No finished sweep for this long (and none running) is a silent doctor.
SWEEP_SILENT_SEC = float(_env_int("HIVE_DOCTOR_SWEEP_SILENT_SEC", 300))
#: How often the watchdog thread looks.
WATCHDOG_INTERVAL_SEC = float(_env_int("HIVE_DOCTOR_WATCHDOG_INTERVAL_SEC", 30))
#: The bus heartbeat topic (at most one message per this many seconds).
HEARTBEAT_TOPIC = "doctor.heartbeat"
HEARTBEAT_EVERY_SEC = float(_env_int("HIVE_DOCTOR_HEARTBEAT_TOPIC_SEC", 300))


class SweepWatchdog:
    """Detects a stuck or silent sweep and alerts ONCE per incident (plus one recovery).

    The sweep thread calls :meth:`begin`/:meth:`end`; a daemon thread calls
    :meth:`check`. A dead process is systemd/podman's to restart (see
    docs/DOCTOR_REMEDIATION.md); this covers a live process whose loop hangs."""

    def __init__(self, *, started: float | None = None, silent_sec: float | None = None):
        self._lock = threading.Lock()
        self.silent_sec = SWEEP_SILENT_SEC if silent_sec is None else float(silent_sec)
        self.started = time.time() if started is None else float(started)
        self.running_since: float | None = None
        self.running_name = ""
        self.running_thread: int | None = None
        self.last_end: float | None = None
        self.last_seconds: float | None = None
        self.alerted: str = ""
        self.last_heartbeat = 0.0

    def begin(self, name: str, now: float | None = None) -> None:
        with self._lock:
            self.running_since = time.time() if now is None else float(now)
            self.running_name = name
            self.running_thread = threading.get_ident()

    def end(self, now: float | None = None) -> None:
        with self._lock:
            stamp = time.time() if now is None else float(now)
            if self.running_since is not None:
                self.last_seconds = round(stamp - self.running_since, 1)
            self.running_since = None
            self.running_thread = None
            self.last_end = stamp

    def _where(self) -> str:
        """The innermost frame of the stuck sweep's thread (file:line function)."""
        frame = sys._current_frames().get(self.running_thread or -1)
        if frame is None:
            return ""
        return f"{os.path.basename(frame.f_code.co_filename)}:{frame.f_lineno} {frame.f_code.co_name}"

    def check(self, publish: Callable[[str, dict], None], now: float | None = None) -> str | None:
        """Publish one alert when a sweep is stuck or the doctor went silent; one recovery after."""
        stamp = time.time() if now is None else float(now)
        with self._lock:
            problem, detail = "", {}
            if self.running_since is not None and stamp - self.running_since > SWEEP_MAX_SEC:
                problem = "sweep_stuck"
                detail = {
                    "sweep": self.running_name,
                    "running_sec": round(stamp - self.running_since, 1),
                    "where": self._where(),
                }
            elif self.running_since is None and stamp - (self.last_end or self.started) > self.silent_sec:
                problem = "sweep_silent"
                detail = {"since_last_sweep_sec": round(stamp - (self.last_end or self.started), 1)}
            if problem and problem == self.alerted:
                return None
            if not problem and not self.alerted:
                return None
            cleared, self.alerted = self.alerted, problem
        payload = {
            "source": "doctor",
            "kind": "doctor_watchdog",
            "max_sweep_sec": SWEEP_MAX_SEC,
            "silent_sec": self.silent_sec,
            **detail,
        }
        if problem:
            publish("orchestrator.coordination", {**payload, "state": "alarm", "problem": problem})
            return problem
        publish("orchestrator.coordination", {**payload, "state": "recovered", "cleared": cleared})
        return "recovered"

    def heartbeat(self, publish: Callable[[str, dict], None], stats: str, now: float | None = None) -> bool:
        """At most one ``doctor.heartbeat`` message per :data:`HEARTBEAT_EVERY_SEC`."""
        stamp = time.time() if now is None else float(now)
        if stamp - self.last_heartbeat < HEARTBEAT_EVERY_SEC:
            return False
        self.last_heartbeat = stamp
        publish(HEARTBEAT_TOPIC, {"source": "doctor", "at": stamp, "last_sweep_sec": self.last_seconds, "stats": stats})
        return True

    def run_forever(self, publish: Callable[[str, dict], None], stop: Callable[[], bool]) -> None:
        while not stop():
            try:
                self.check(publish)
            except Exception as exc:  # noqa: BLE001 -- the watchdog never dies on a bus error
                log.warning("watchdog check failed: %s", exc)
            time.sleep(WATCHDOG_INTERVAL_SEC)
