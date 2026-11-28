"""Terminal-job retention sweep (pure core) for the hive doctor.

History: the 2026-10-27 rule kept at most ``RETENTION_MAX_DEAD`` (10) rows in
``failed``/``dead-letter``/``cancelled`` and HARD-DELETED the oldest beyond that
at any age. On 2026-11-07 that purged 216 rows in a few hours, including a lane
B dead-letter row 40 minutes old (``01a1b72a-cc6e``) that its owner then
reported as vanished. The rule below replaces it (operator brief 2026-11-07).

Design: a PURE decision function (``plan_retention_sweep``) that takes already-
fetched job rows and returns a purge plan (ordered id list + per-id reason),
plus thin helpers (snapshot writer, status-age extraction). The periodic caller
lives in ``hive.workers.doctor``: it fetches rows through the bus HTTP API,
re-reads each candidate immediately before deleting, then issues
``POST /v1/jobs/purge`` with an EXPLICIT id list (never an unfiltered purge).

NEVER purged (protected, whatever the caps say):

* ``dead-letter`` rows: owned by the dead-letter handler and its operator-grant
  gate (``/v1/admin/jobs/purge`` is that handler's own removal path).
* lane B rows (repo/project/head branch of riskyeats, etlantis, calliope, or
  what the live exclusion floor names): :func:`hive.cp.review_timers.lane_b`.
* rows younger than ``min_age`` (``RETENTION_MIN_AGE_S``, default 24 h), and
  rows with no usable timestamp (their age is unknown).
* rows another OPEN row still points at: an unfinished dependent lists it in
  ``depends_on``, or an open child names it as ``parent_job_id``.
* active statuses (``queued``/``offered``/``claimed``/``running``/
  ``needs-review``), non-triage ``done`` rows (proof of work),
  ``failed_completion`` and any status outside the purge classes.

Purge classes, each with its own cap (oldest eligible rows first):

* ``report``    -- ``review:*`` / ``verify:*`` / ``triage:*`` rows in
  ``failed``/``cancelled``, and ``triage:*`` rows in ``done``
  (``RETENTION_MAX_REPORT``, default 500; TTL ``RETENTION_TRIAGE_TTL_SEC``).
* ``cancelled`` -- other ``cancelled`` rows (``RETENTION_MAX_CANCELLED``,
  default 500; TTL ``RETENTION_DEAD_TTL_SEC``).
* ``failed``    -- other ``failed`` rows (``RETENTION_MAX_FAILED``, default
  200; TTL ``RETENTION_DEAD_TTL_SEC``).

A class over its cap purges its oldest ELIGIBLE rows until the class count is
at the cap or no eligible row is left (a protected row is never pushed out, so
the cap can stay exceeded; the sweep reports that instead). A TTL never fires
before ``min_age`` either: the effective TTL is ``max(ttl, min_age)``.

Audit: BEFORE any deletion, the doctor appends a JSONL snapshot of every row it
is about to remove (id, kind, status, claimed_by, ended_at, result summary) to
``~/.hive/retention/<utc>.jsonl`` (rotating by UTC hour) so the audit trail
survives the row deletion. A snapshot write failure aborts the sweep: no purge
without a snapshot. ``RETENTION_DRY_RUN=1`` plans and reports only.
"""

from __future__ import annotations

import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

#: Terminal "dead" statuses (reporting: the summary's dead block counts these).
DEAD_STATUSES: tuple[str, ...] = ("failed", "dead-letter", "cancelled")

#: Terminal statuses purgeable for ``triage:*`` work-order rows (dead-letter is
#: listed for the summary's triage count; the planner never purges dead-letter).
TRIAGE_PURGE_STATUSES: tuple[str, ...] = ("done", "cancelled", "failed", "dead-letter")

#: Statuses that are NEVER purged — in-flight work (the protected active set).
PROTECTED_ACTIVE_STATUSES: frozenset[str] = frozenset(("queued", "offered", "claimed", "running", "needs-review"))

#: Statuses whose rows are finished: a row in any OTHER status is "open" and
#: protects the rows it depends on or descends from.
FINISHED_STATUSES: frozenset[str] = frozenset(("done", "failed", "failed_completion", "cancelled", "dead-letter"))

#: Owned by the dead-letter handler and its operator-grant gate: never swept.
DEAD_LETTER_STATUS = "dead-letter"

#: Kind prefix that marks a work-order (triage) row.
TRIAGE_KIND_PREFIX = "triage:"

#: Kind prefixes of report rows (review/verify children and triage orders).
REPORT_KIND_PREFIXES: tuple[str, ...] = ("review:", "verify:", "triage:")

#: Purge classes, in planning order.
CLASS_REPORT = "report"
CLASS_CANCELLED = "cancelled"
CLASS_FAILED = "failed"
CLASSES: tuple[str, ...] = (CLASS_REPORT, CLASS_CANCELLED, CLASS_FAILED)

#: Defaults (seconds / rows).
DEFAULT_MIN_AGE_S = 86400.0
DEFAULT_MAX_FAILED = 200
DEFAULT_MAX_CANCELLED = 500
DEFAULT_MAX_REPORT = 500


def _env_cap(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value >= 0 else default


#: The failed-row cap, shared with GET /v1/jobs/summary (``dead.cap``). The old
#: ``RETENTION_MAX_DEAD`` (10) is deliberately NOT read any more: a unit file
#: that still sets it must not shrink the new cap back to 10.
DEAD_CAP = _env_cap("RETENTION_MAX_FAILED", DEFAULT_MAX_FAILED)


def is_triage_job(kind: str | None) -> bool:
    """True when the job kind is a triage work order (``triage:*``)."""
    return bool(kind) and str(kind).startswith(TRIAGE_KIND_PREFIX)


def _age_at(job: dict[str, Any], now: float) -> float | None:
    """Age of a row at ``now``: seconds since ``ended_at`` (fallback
    ``last_update_at``). Returns None when no usable timestamp exists — such a
    row can only leave the queue under the invariant cap, never under TTL."""
    ts = job.get("ended_at")
    if not ts:
        ts = job.get("last_update_at")
    if not isinstance(ts, (int, float)) or isinstance(ts, bool) or ts <= 0:
        return None
    return now - float(ts)


def age_of(job: dict[str, Any]) -> float | None:
    """Public age helper (wall-clock now)."""
    return _age_at(job, time.time())


def _result_summary(job: dict[str, Any], limit: int = 300) -> str:
    """Compact summary of a job's result payload for the retention snapshot.
    Tolerates str/dict/None and JSON-encoded strings."""
    result = job.get("result")
    if result is None:
        return ""
    if isinstance(result, str):
        text = result
    else:
        try:
            text = json.dumps(result, separators=(",", ":"))
        except (TypeError, ValueError):
            text = str(result)
    text = text.strip()
    return text[:limit] if len(text) > limit else text


def _snapshot_entry(job: dict[str, Any], reason: str, now: float) -> dict[str, Any]:
    return {
        "id": job.get("id"),
        "kind": job.get("kind"),
        "status": job.get("status"),
        "claimed_by": job.get("claimed_by"),
        "ended_at": job.get("ended_at"),
        "last_update_at": job.get("last_update_at"),
        "age_sec": _age_at(job, now),
        "result_summary": _result_summary(job),
        "reason": reason,
    }


def is_report_job(kind: str | None) -> bool:
    """True for review/verify/triage report rows."""
    return bool(kind) and str(kind).startswith(REPORT_KIND_PREFIXES)


def is_lane_b_job(job: dict[str, Any]) -> bool:
    """The owner's lane (riskyeats / etlantis / calliope): never swept.

    Uses the control plane's existing helper (repo, head branch, the live
    exclusion floor) and also checks ``project``, which that helper only reads
    when ``repo`` is empty. Imported lazily: the bus imports this module for
    the summary route and must not pay for the control-plane import there.
    """
    from hive.cp import review_timers

    if review_timers.lane_b(job):
        return True
    project = str(job.get("project") or "").strip().lower().rsplit("/", 1)[-1].removesuffix(".git")
    return project in review_timers.LANE_B_REPOS


def purge_class(job: dict[str, Any]) -> str | None:
    """The purge class of a row by status/kind, or None when its status is never purged."""
    status = job.get("status")
    kind = job.get("kind")
    if status == "done":
        return CLASS_REPORT if is_triage_job(kind) else None
    if status not in ("failed", "cancelled"):
        return None
    if is_report_job(kind):
        return CLASS_REPORT
    return CLASS_CANCELLED if status == "cancelled" else CLASS_FAILED


def open_references(jobs: list[dict[str, Any]]) -> set[str]:
    """Ids that an OPEN row still points at (``depends_on`` or ``parent_job_id``)."""
    refs: set[str] = set()
    for job in jobs:
        if not isinstance(job, dict) or job.get("status") in FINISHED_STATUSES:
            continue
        deps = job.get("depends_on")
        if isinstance(deps, str):
            try:
                deps = json.loads(deps)
            except (TypeError, ValueError):
                deps = None
        if isinstance(deps, list):
            refs.update(str(d) for d in deps if d)
        parent = job.get("parent_job_id")
        if parent:
            refs.add(str(parent))
    return refs


def protection_reason(
    job: dict[str, Any], *, now: float, min_age: float, referenced: set[str] | frozenset[str] = frozenset()
) -> str | None:
    """Why this row must never be purged, or None when it is eligible.

    Order matters only for the reported label; any reason protects."""
    status = job.get("status")
    if status == DEAD_LETTER_STATUS:
        return "dead-letter"
    if status in PROTECTED_ACTIVE_STATUSES:
        return "active"
    if purge_class(job) is None:
        return "status"
    if is_lane_b_job(job):
        return "lane-b"
    if str(job.get("id") or "") in referenced:
        return "open-reference"
    age = _age_at(job, now)
    if age is None:
        return "no-timestamp"
    if age < min_age:
        return "min-age"
    return None


def plan_retention_sweep(
    jobs: list[dict[str, Any]],
    *,
    dead_ttl: float = 3600.0,
    triage_ttl: float = 600.0,
    max_dead: int | None = None,
    max_failed: int = DEFAULT_MAX_FAILED,
    max_cancelled: int = DEFAULT_MAX_CANCELLED,
    max_report: int = DEFAULT_MAX_REPORT,
    min_age: float = DEFAULT_MIN_AGE_S,
    open_jobs: list[dict[str, Any]] | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """Pure sweep planner. Given job rows (as returned by the bus listing),
    return the purge plan:

    {
      "purge_ids": [id, ...]    # explicit list for /v1/jobs/purge, oldest first per class
      "reasons":   {id: "ttl-<class>" | "cap-<class>" | "cap-dead"}
      "entries":   [snapshot row, ...]   # one per purge id, same order
      "classes":   {class: {"total", "eligible", "cap", "purge", "over_cap_after"}}
      "protected": {reason: count}
    }

    ``open_jobs`` are the open rows (any status outside
    :data:`FINISHED_STATUSES`) whose ``depends_on``/``parent_job_id`` protect
    the rows they name; open rows inside ``jobs`` count as well. ``max_dead``
    is the old single cap: it is an alias of ``max_failed`` (for backward
    compatibility with existing callers) AND enforces the HARD dead-pool
    invariant — the total ``failed`` + ``cancelled`` rows must end up at most
    ``max_dead``. If the pool is still over the cap after the per-class picks,
    the oldest dead rows (any dead status) are added with reason ``cap-dead``
    until the pool is exactly at the cap. ``dead-letter`` rows are protected
    (dead-letter-handler owned) and never enter the pool. Omit ``max_dead``
    (and ``max_failed``) to keep only the per-class defaults.

    Rules, per class: (1) CAP: when the class holds more than its cap, the
    oldest ELIGIBLE rows are purged (``cap-<class>``) until the class count is
    at the cap; (2) TTL: eligible survivors older than ``max(ttl, min_age)``
    are purged (``ttl-<class>``). A protected row (see
    :func:`protection_reason`) is never picked. Idempotent: a second pass over
    the survivors is a no-op.
    """
    if now is None:
        now = time.time()
    # max_dead is both the failed-class cap (legacy alias) and the hard
    # dead-pool cap (failed + cancelled together), enforced below.
    if max_dead is not None:
        max_failed = max_dead
    min_age = max(0.0, float(min_age))
    caps = {
        CLASS_REPORT: max(0, int(max_report)),
        CLASS_CANCELLED: max(0, int(max_cancelled)),
        CLASS_FAILED: max(0, int(max_failed)),
    }
    ttls = {
        CLASS_REPORT: max(float(triage_ttl), min_age),
        CLASS_CANCELLED: max(float(dead_ttl), min_age),
        CLASS_FAILED: max(float(dead_ttl), min_age),
    }
    rows: list[dict[str, Any]] = []
    by_id: dict[str, int] = {}
    for j in jobs:
        if not isinstance(j, dict) or not j.get("id"):
            continue
        key = str(j["id"])
        if key in by_id:
            # Two bus rows sharing an id are one queue entry: keep the OLDEST.
            prev = rows[by_id[key]]
            a_new, a_prev = _age_at(j, now), _age_at(prev, now)
            if a_new is not None and (a_prev is None or a_new > a_prev):
                rows[by_id[key]] = j
            continue
        by_id[key] = len(rows)
        rows.append(j)
    referenced = open_references(rows + [j for j in (open_jobs or []) if isinstance(j, dict)])

    members: dict[str, list[dict[str, Any]]] = {c: [] for c in CLASSES}
    eligible: dict[str, list[dict[str, Any]]] = {c: [] for c in CLASSES}
    protected: dict[str, int] = {}
    for job in rows:
        klass = purge_class(job)
        if klass is not None:
            members[klass].append(job)
        why = protection_reason(job, now=now, min_age=min_age, referenced=referenced)
        if why is not None:
            protected[why] = protected.get(why, 0) + 1
            continue
        eligible[klass].append(job)

    # Oldest (LARGEST age) first; every eligible row has a timestamp.
    def _sort_key(job: dict[str, Any]) -> tuple:
        age = _age_at(job, now)
        return (-(age if age is not None else 0.0), str(job.get("id") or ""))

    reasons: dict[str, str] = {}
    entries: list[dict[str, Any]] = []
    classes: dict[str, dict[str, Any]] = {}

    def _pick(job: dict[str, Any], reason: str) -> None:
        if job["id"] in reasons:
            return
        reasons[job["id"]] = reason
        entries.append(_snapshot_entry(job, reason, now))

    for klass in CLASSES:
        cands = sorted(eligible[klass], key=_sort_key)
        total = len(members[klass])
        over = max(0, total - caps[klass])
        for job in cands[:over]:
            _pick(job, f"cap-{klass}")
        for job in cands[over:]:
            a = _age_at(job, now)
            if a is not None and a > ttls[klass]:
                _pick(job, f"ttl-{klass}")
        picked = sum(1 for j in cands if j["id"] in reasons)
        classes[klass] = {
            "total": total,
            "eligible": len(cands),
            "cap": caps[klass],
            "ttl": ttls[klass],
            "purge": picked,
            "over_cap_after": max(0, total - picked - caps[klass]),
        }

    # Hard dead-pool invariant (2026-10-27): when max_dead is given, the total
    # failed + cancelled rows must end up at most max_dead. dead-letter rows
    # are protected and never enter the pool. If the pool is still over the
    # cap after the per-class picks, the oldest dead rows are added oldest-first.
    if max_dead is not None:
        pool_cap = max(0, int(max_dead))
        # Pool accounting by unique job id. Rows are deduplicated at the top of
        # the planner and each row lands in exactly one class bucket, so the
        # two class sets are disjoint, but sets keep the math safe regardless.
        pool_failed_ids = {j["id"] for j in members[CLASS_FAILED]}
        pool_cancelled_ids = {j["id"] for j in members[CLASS_CANCELLED]}
        pool_ids = pool_failed_ids | pool_cancelled_ids
        pool_purged_ids = pool_ids & reasons.keys()
        pool_remaining = len(pool_ids - pool_purged_ids)
        over_pool = max(0, pool_remaining - pool_cap)
        if over_pool > 0:
            pool_sorted = sorted(
                (j for j in (members[CLASS_FAILED] + members[CLASS_CANCELLED]) if j["id"] not in reasons),
                key=_sort_key,
            )
            for job in pool_sorted[:over_pool]:
                _pick(job, "cap-dead")

    # Final reporting: recompute every class's purge count and remaining
    # over-cap from the completed ``reasons`` map (includes per-class, TTL and
    # pool-cap picks) so ``classes`` is consistent with the actual purge list.
    for klass in CLASSES:
        picked = sum(1 for j in eligible[klass] if j["id"] in reasons)
        classes[klass]["purge"] = picked
        classes[klass]["over_cap_after"] = max(0, len(members[klass]) - picked - caps[klass])

    # One explicit purge list, oldest first across every class.
    entries.sort(key=lambda e: (-(e["age_sec"] if e.get("age_sec") is not None else 0.0), str(e.get("id") or "")))
    reasons = {e["id"]: reasons[e["id"]] for e in entries}
    return {
        "purge_ids": list(reasons.keys()),
        "reasons": reasons,
        "entries": entries,
        "classes": classes,
        "protected": protected,
    }


def write_retention_snapshot(
    directory: str | Path,
    entries: list[dict[str, Any]],
    *,
    ts: float | None = None,
) -> Path | None:
    """Append a JSONL snapshot of the rows about to be purged. One file per
    UTC hour (``<utc>.jsonl``, e.g. ``2026-10-27T03.jsonl``) — a rotating local
    audit file that survives the row deletion. Returns the file path, or None
    when there is nothing to record. Raises on I/O errors so a failed audit
    write fails the sweep (no purge without a snapshot)."""
    if not entries:
        return None
    ts = ts if ts is not None else time.time()
    stamp = datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%dT%H")
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{stamp}.jsonl"
    header = {"ts": ts, "event": "retention-sweep-snapshot", "count": len(entries)}
    lines = [json.dumps(header, separators=(",", ":"))]
    lines.extend(json.dumps(e, separators=(",", ":")) for e in entries)
    with open(path, "a", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return path


def default_snapshot_dir() -> Path:
    """``~/.hive/retention`` — the rotating local audit directory
    (override with ``HIVE_RETENTION_DIR`` for tests/alternate deployments)."""
    return Path(os.environ.get("HIVE_RETENTION_DIR", str(Path.home() / ".hive" / "retention")))


def parse_env_settings() -> dict[str, float]:
    """Read the retention knobs from the environment (env-only, no baked-in
    secrets). Defaults: dead TTL 3600 s, triage TTL 600 s, min age 24 h, caps
    failed 200 / cancelled 500 / report 500. ``RETENTION_MAX_DEAD`` is no
    longer read (see :data:`DEAD_CAP`)."""

    def _f(name: str, default: float, *, allow_zero: bool = False) -> float:
        raw = os.environ.get(name)
        if raw is None:
            return default
        try:
            v = float(raw)
        except ValueError:
            return default
        if v > 0 or (allow_zero and v == 0):
            return v
        return default

    return {
        "dead_ttl": _f("RETENTION_DEAD_TTL_SEC", 3600.0),
        "triage_ttl": _f("RETENTION_TRIAGE_TTL_SEC", 600.0),
        "min_age": _f("RETENTION_MIN_AGE_S", DEFAULT_MIN_AGE_S, allow_zero=True),
        "max_failed": _env_cap("RETENTION_MAX_FAILED", DEFAULT_MAX_FAILED),
        "max_cancelled": _env_cap("RETENTION_MAX_CANCELLED", DEFAULT_MAX_CANCELLED),
        "max_report": _env_cap("RETENTION_MAX_REPORT", DEFAULT_MAX_REPORT),
    }
