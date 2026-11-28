"""Live same-branch continuations (2026-11-07, doctor retirement item 13).

The doctor's S7 "author commits never pushed" recovery has no loop. The
disposition rule (``hive.cp.disposition.unpushed_head_decision``) decides the
row; this handler submits a fresh job on the SAME branch so a worker can redo
the work there. It never creates a sibling branch and never rewrites history.

One redo per (job, head). The proof is STRUCTURED, not the job's description
text: the decision carries ``redo_head`` in its inputs (``hive.cp.runner``)
and the handler counts the job's existing redo children by their
``parent_job_id`` plus the ``cp-redo:<job>:<head>`` idempotency key (review
2026-11-08: a description substring is rewritable by anything that can touch
the job row, so it could not carry the single-retry limit). A client that can
read neither the children nor a jobs snapshot refuses rather than guess.

The lost head is NOT on the git host (2026-11-11, doctor port, live row
``01a1b7c4``: ``finalizer: committed_local_stopped``, the commit 9f4ec6f7 only
in ``/home/ncz/hive-workspaces/...`` while the remote branch stayed at
b2afd4b2). The redo therefore names the lost head as the state it redoes (the
idempotency key) and pins the job to the REMOTE tip the run recorded, never to
the lost head: a worker told to "verify the branch is still at" a commit the
git host never had could only stop. The brief carries the original task
verbatim (the doctor's ``lost_work_brief``), because the redo is a fresh job
whose worker has nothing else to work from.

Reads (in order): the client's own ``list_jobs`` seam (``GET
/v1/jobs?parent_job_id=`` for the children, ``GET /v1/jobs/<id>`` for the
original task), then the tick's ``bus_job_rows`` snapshot when the client
carries one (a list of job rows, or ``{"jobs": [...]}``). The production
client (:class:`hive.cp.bus_client.HttpBusClient`) has the seam and no
snapshot; before this, the handler read only the snapshot and so refused every
live redo with ``no_jobs_snapshot``.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping, Sequence
from typing import Any

from hive.cp import bus_client, live_registry, reviewer

LOOP = "disposition"
ACT_REDO_SAME_BRANCH = "redo_same_branch"
REDO_ENV = "HIVE_CP_LIVE_REDO"
REDO_CHILD_PREFIX = "cp-redo:"
#: how much of the original task the redo brief carries (the bus caps descriptions anyway)
ORIGINAL_TASK_MAX = 6000
#: a job on the same repo and branch in one of these is already working it: no redo next to it
LIVE_SIBLING_STATUSES = frozenset({"queued", "offered", "claimed", "running"})
_REPORT_KIND_PREFIXES = ("review:", "verify:", "triage:")
_SHA40 = re.compile(r"^[0-9a-f]{40}$")


def redo_enabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(REDO_ENV, "1")).strip() != "0"


def redo_key(job_id: str, head: str) -> str:
    """The bus idempotency key of one (job, head) redo.

    The head is the state the redo redoes, so a branch that moves and later
    returns to the same head is the SAME state (one key, the bus coalesces a
    duplicate submission), while a different head is a different state and a
    different key. The key is the children's identity too, so the cap check
    and the submission can never disagree on what a redo of this state is.
    """
    return f"{REDO_CHILD_PREFIX}{job_id}:{head}"


def _job_list(job_rows: Any) -> list[Mapping[str, Any]] | None:
    """The job rows of a snapshot or listing: a list, or a mapping with ``jobs``; None when unreadable."""
    if isinstance(job_rows, Mapping):
        job_rows = job_rows.get("jobs")
    if isinstance(job_rows, (list, tuple)):
        return [job for job in job_rows if isinstance(job, Mapping)]
    return None


def redo_attempts(job_rows: Mapping[str, Any] | Sequence | None, job_id: str, head: str) -> int | None:
    """How many redo children of this (job, head) the listing names.

    ``job_rows`` is a list of job rows or a ``{"jobs": [...]}`` listing (the
    tick's snapshot is a list; a ``GET /v1/jobs`` answer is the mapping).
    ``None`` when there is nothing to count from: the caller must refuse
    rather than submit into the unknown.
    """
    jobs = _job_list(job_rows)
    if jobs is None:
        return None
    wanted = redo_key(job_id, head)
    count = 0
    for job in jobs:
        if str(job.get("parent_job_id") or "") != str(job_id):
            continue
        if str(job.get("idempotency_key") or "") != wanted:
            continue
        count += 1
    return count


def _list(client: Any, path: str) -> list[Mapping[str, Any]] | None:
    """``client.list_jobs(path)`` as job rows, or None when the client has no seam or the read failed."""
    reader = getattr(client, "list_jobs", None)
    if not callable(reader):
        return None
    try:
        return _job_list(reader(path))
    except Exception:  # noqa: BLE001 - an unread listing is "unknown", and unknown refuses
        return None


def _snapshot(client: Any) -> list[Mapping[str, Any]] | None:
    return _job_list(getattr(client, "bus_job_rows", None))


def redo_children(client: Any, job_id: str) -> list[Mapping[str, Any]] | None:
    """The job's children: the ``parent_job_id`` listing first, the tick's snapshot second."""
    listed = _list(client, f"/v1/jobs?parent_job_id={job_id}&limit=200")
    if listed is not None:
        return listed
    return _snapshot(client)


def original_job(client: Any, job_id: str) -> Mapping[str, Any] | None:
    """The original bus row (its task text and the remote tip the run recorded), or None."""
    reader = getattr(client, "list_jobs", None)
    if callable(reader):
        try:
            payload = reader(f"/v1/jobs/{job_id}")
        except Exception:  # noqa: BLE001 - fall back to the snapshot
            payload = None
        if isinstance(payload, Mapping):
            job = payload.get("job") if isinstance(payload.get("job"), Mapping) else payload
            if str(job.get("id") or "") == str(job_id):
                return job
    for job in _snapshot(client) or ():
        if str(job.get("id") or "") == str(job_id):
            return job
    return None


def _result(job: Mapping[str, Any] | None) -> Mapping[str, Any]:
    value = (job or {}).get("result")
    return value if isinstance(value, Mapping) else {}


def remote_tip(job: Mapping[str, Any] | None, lost_head: str) -> str:
    """The branch tip the git host held when the run stopped (``result.remote_sha``), or ``""``.

    Only a full sha that is not the lost head itself: a remote that already
    holds the head is not lost work.
    """
    sha = str(_result(job).get("remote_sha") or "").strip().lower()
    if not _SHA40.match(sha) or sha == str(lost_head or "").strip().lower():
        return ""
    return sha


def live_sibling(jobs: Sequence[Mapping[str, Any]] | None, job_id: str, repo: str, branch: str) -> str:
    """The id of ANOTHER live work job on the same repo and branch (the doctor's "a newer row is redoing it")."""
    for job in jobs or ():
        if str(job.get("id") or "") == str(job_id):
            continue
        if str(job.get("kind") or "").startswith(_REPORT_KIND_PREFIXES):
            continue
        if str(job.get("status") or "") not in LIVE_SIBLING_STATUSES:
            continue
        if str(job.get("head_branch") or "").strip() != branch:
            continue
        if bus_client._repo_token(job.get("repo")) != bus_client._repo_token(repo):
            continue
        return str(job.get("id") or "")
    return ""


def redo_spec(
    entry: Mapping[str, Any], row: Mapping[str, Any], original: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """The same-branch redo job for a row whose commits were never pushed.

    The lost head (the decision's ``redo_head``) is the state being redone and
    the redo's identity; without it there is no state to key the single retry
    on, so such a row is refused, not submitted. ``original`` is the original
    bus row: its task text is carried verbatim (a redo with no task cannot redo
    anything, so a row whose task cannot be read is refused) and its recorded
    ``remote_sha`` is the tip the redo starts from.
    """
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    job_id = str(entry.get("job_id") or row.get("job_id") or "").strip()
    # The decision's own job id is the identity of its child; fall back to the
    # row's only when it is a non-empty string (a numeric row id would break
    # the child lookup's string compare).
    if not job_id and isinstance(row.get("job_id"), str) and str(row.get("job_id")).strip():
        job_id = str(row.get("job_id")).strip()
    repo = str(row.get("repo") or inputs.get("repo") or "").strip()
    branch = str(row.get("head_branch") or inputs.get("head_branch") or "").strip()
    # The decision's structured input is the source of truth; the row's head
    # only fills a gap. Two different heads mean the decision and the row
    # disagree about which state is being redone -- refuse.
    head = str(inputs.get("redo_head") or row.get("head_sha") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    if not repo:
        raise live_registry.Refused("no_repo")
    if not branch:
        raise live_registry.Refused("no_head_branch")
    if not head:
        raise live_registry.Refused("no_head_sha")
    row_head = str(row.get("head_sha") or "").strip()
    if row_head and row_head != head:
        raise live_registry.Refused("head_mismatch")
    if reviewer.is_sibling_branch(branch):
        raise live_registry.Refused("sibling_branch")
    kind = str(row.get("kind") or (original or {}).get("kind") or "build:zeroclaw")
    if kind.startswith(_REPORT_KIND_PREFIXES):
        raise live_registry.Refused("not_a_work_job")
    task = str((original or {}).get("description") or row.get("description") or "").strip()
    if not task:
        raise live_registry.Refused("no_original_task")
    if len(task) > ORIGINAL_TASK_MAX:
        task = task[:ORIGINAL_TASK_MAX] + "\n[... truncated ...]"
    tip = remote_tip(original, head)
    base = str(row.get("base_branch") or (original or {}).get("base_branch") or "").strip()
    held = f"commit {tip}" if tip else (f"its base {base}" if base else "its base")
    description = (
        f"REDO on the same branch {branch}: the previous run (job {job_id}) committed up to {head} but its "
        f"worker stopped before pushing, so the git host holds {branch} only up to {held}. Those commits are "
        "lost to the fleet. Check out this branch as the git host has it, redo what is missing of the task "
        "below on it, commit and push the branch. Do not create a new branch and do not rewrite its history.\n\n"
        "Original task, verbatim:\n" + task
    )
    spec: dict[str, Any] = {
        "kind": kind,
        "description": description,
        "repo": repo,
        "project": row.get("project") or (original or {}).get("project"),
        "head_branch": branch,
        "parent_job_id": job_id,
        "eligible_kinds": ["zeroclaw"],
        "max_retries": 2,
        "max_cost_tier": "C",
        "priority": row.get("priority") or 0,
        "idempotency_key": redo_key(job_id, head),
    }
    if tip:
        # the remote state the redo starts from: the only head the git host has
        spec["head_sha"] = tip
    if base:
        spec["base_branch"] = base
    return spec


async def redo_same_branch(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Submit the same-branch redo, or refuse safely."""
    if not redo_enabled():
        raise live_registry.Refused("redo_disabled")
    if isinstance(row, Mapping) and row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if bus_client.exclusion_reason(row or {}) or bus_client.exclusion_reason({"repo": (row or {}).get("repo")}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    job_id = str(entry.get("job_id") or (row or {}).get("job_id") or "").strip()
    # One same-branch retry, never a chain -- proven by the child's own
    # structured identity, not by a description the job row could be edited to
    # lose. Nothing to count from: the redo is not attempted.
    children = redo_children(client, job_id) if job_id else None
    if children is None:
        raise live_registry.Refused("no_jobs_snapshot")
    original = original_job(client, job_id)
    if original is not None and bus_client.exclusion_reason(original):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    spec = redo_spec(entry, row, original)
    attempts = redo_attempts(children, str(spec["parent_job_id"]), _key_head(spec))
    if attempts >= 1:
        raise live_registry.Refused("redo_already_attempted")
    # A live job already working this branch is the doctor's "newer row is
    # redoing the task": wait for it rather than race it on the same ref.
    sibling = live_sibling(_snapshot(client), str(spec["parent_job_id"]), str(spec["repo"]), str(spec["head_branch"]))
    if sibling:
        raise live_registry.Refused(f"live_job_on_branch:{sibling}")
    spec["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
    # ``HiveClient.submit_job`` is synchronous; only the disposition tick is async.
    response = client.submit_job(spec)
    return response if isinstance(response, Mapping) else {"result": response}


def _key_head(spec: Mapping[str, Any]) -> str:
    """The lost head a spec redoes, read back from its idempotency key (one source for the cap)."""
    key = str(spec.get("idempotency_key") or "")
    prefix = f"{REDO_CHILD_PREFIX}{spec.get('parent_job_id')}:"
    return key[len(prefix) :] if key.startswith(prefix) else ""


live_registry.register(LOOP, ACT_REDO_SAME_BRANCH, redo_same_branch)
