"""Rows submitted upstream: the PR record and the state (INBOX item 26).

A job that was filed as an upstream PR/MR is DONE as far as the queue is
concerned: it leaves the triage queue until upstream asks for rework. The
record of that PR lives in the control plane's own store (``cp.db``) beside the
lifecycle, and this module is the storage half:

* ``upstream_prs`` -- one row per job: the PR url, repo, number, the last
  upstream state, the poller's ETag/backoff bookkeeping and the last activity
  it saw (so the same comment never triggers two reworks).
* ``mark_submitted`` -- write the row and move the lifecycle row to
  ``submitted_upstream``, the state the triage view stops counting.

The poller (a later part of item 26) is the only writer of the poll columns.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Iterable, Mapping
from typing import Any

#: The lifecycle state that means "filed upstream, nothing to do here".
SUBMITTED_UPSTREAM = "submitted_upstream"

#: The upstream states the poller records (task 26, part 2).
STATES = frozenset({"open", "approved", "changes_requested", "merged", "closed", "conflict", "ci_failing"})

DDL = """
CREATE TABLE IF NOT EXISTS upstream_prs (
  job_id TEXT PRIMARY KEY,
  url TEXT NOT NULL,
  repo TEXT,
  number INTEGER,
  state TEXT,
  opened_at REAL,
  etag TEXT,
  last_checked REAL,
  last_activity_id TEXT,
  rework_count INTEGER NOT NULL DEFAULT 0,
  updated_at REAL
);
CREATE INDEX IF NOT EXISTS upstream_prs_state ON upstream_prs (state);
"""

_COLUMNS = (
    "job_id",
    "url",
    "repo",
    "number",
    "state",
    "opened_at",
    "etag",
    "last_checked",
    "last_activity_id",
    "rework_count",
    "updated_at",
    "action",
    "action_reason",
    "activity_at",
    "response_job_id",
    "recommended_action",
    "reply_draft",
    "why",
    "response_ref",
    "responded_at",
)

#: Columns added after the first DDL, each an idempotent ``ALTER TABLE`` in :func:`ensure_schema`.
_LATER_COLUMNS = (
    ("opened_at", "REAL"),
    ("action", "TEXT"),
    ("action_reason", "TEXT"),
    ("activity_at", "REAL"),
    # the newest finished response job's answer (2026-11-12): what the model
    # recommends, the reply it drafted, and where it wrote when it wrote a file
    ("response_job_id", "TEXT"),
    ("recommended_action", "TEXT"),
    ("reply_draft", "TEXT"),
    ("why", "TEXT"),
    ("response_ref", "TEXT"),
    ("responded_at", "REAL"),
)

#: What the operator has to do about a PR (2026-11-11): answer the maintainer, close it, ping a stale
#: one, or nothing yet. Decided by the poller from upstream state alone; no model involved.
ACTIONS = ("respond", "close", "ping", "wait", "done")


async def ensure_schema(conn: Any) -> None:
    for statement in DDL.split(";"):
        if statement.strip():
            await conn.execute(statement)
    for column, kind in _LATER_COLUMNS:
        with contextlib.suppress(Exception):
            # Idempotent migration: the DDL above already created the table, so the
            # only expected failure is the duplicate-column re-run. Any other store
            # error stays silent here because every reader in this module degrades
            # to the documented "no table, no rows" contract (see get/all_rows).
            await conn.execute(f"ALTER TABLE upstream_prs ADD COLUMN {column} {kind}")


def iso_epoch(value: Any) -> float | None:
    """``"2026-11-04T12:00:00Z"`` -> epoch seconds; unparsable input is ``None``."""
    import datetime

    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.timestamp()


async def mark_submitted(
    conn: Any,
    *,
    job_id: str,
    url: str,
    repo: str = "",
    number: int | None = None,
    state: str = "open",
    now: float,
) -> dict[str, Any]:
    """Upsert the PR row and move the lifecycle row to ``submitted_upstream``.

    The lifecycle update is best effort: a job the control plane has never seen
    still gets its PR recorded, and the backfill will pick the state up.
    """
    await ensure_schema(conn)
    chosen = str(state or "open").strip().lower()
    if chosen not in STATES:
        chosen = "open"
    await conn.execute(
        "INSERT INTO upstream_prs (job_id, url, repo, number, state, updated_at) VALUES (?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(job_id) DO UPDATE SET url=excluded.url, repo=excluded.repo, number=excluded.number, "
        "state=excluded.state, updated_at=excluded.updated_at",
        (str(job_id), str(url), str(repo or ""), int(number) if number is not None else None, chosen, float(now)),
    )
    with contextlib.suppress(Exception):
        # a store without the lifecycle table still records the PR
        await conn.execute(
            "UPDATE lifecycle SET state=?, updated_at=? WHERE job_id=? AND state != ?",
            (SUBMITTED_UPSTREAM, float(now), str(job_id), SUBMITTED_UPSTREAM),
        )
    return {"job_id": str(job_id), "url": str(url), "repo": str(repo or ""), "number": number, "state": chosen}


async def get(conn: Any, job_id: str) -> dict[str, Any] | None:
    """One PR row, or ``None`` (an absent table is "never submitted")."""
    try:
        await ensure_schema(conn)
        async with await conn.execute(
            f"SELECT {', '.join(_COLUMNS)} FROM upstream_prs WHERE job_id = ?", (str(job_id),)
        ) as cur:
            row = await cur.fetchone()
    except Exception:  # noqa: BLE001 - no table, no PR
        return None
    if row is None:
        return None
    return dict(zip(_COLUMNS, tuple(row), strict=True))


async def all_rows(conn: Any) -> list[dict[str, Any]]:
    """Every PR row (the panel's read), newest first."""
    try:
        await ensure_schema(conn)
        async with await conn.execute(f"SELECT {', '.join(_COLUMNS)} FROM upstream_prs") as cur:
            rows = [tuple(row) for row in await cur.fetchall()]
    except Exception:  # noqa: BLE001 - no table, no rows
        return []
    out = [dict(zip(_COLUMNS, row, strict=True)) for row in rows]
    out.sort(key=lambda r: float(r.get("updated_at") or 0.0), reverse=True)
    return out


def as_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, default=str)


async def update_poll(
    conn: Any,
    *,
    job_id: str,
    state: str | None = None,
    etag: str | None = None,
    activity_state: str | None = None,
    last_checked: float | None = None,
    rework: bool = False,
    opened_at: float | None = None,
    action: str | None = None,
    action_reason: str | None = None,
    activity_at: float | None = None,
) -> None:
    """Persist what one poll learned about a PR (never overwrites with None).

    ``rework`` increments ``rework_count``: the panel's "how many times did
    upstream send this back" without a second table. ``opened_at`` is the PR's
    own created date: immutable, so the first write wins (``COALESCE``).
    """
    await ensure_schema(conn)
    sets: list[str] = []
    args: list[Any] = []
    for column, value in (
        ("state", state),
        ("etag", etag),
        ("last_activity_id", activity_state),
        ("last_checked", last_checked),
        ("action", action),
        ("action_reason", action_reason),
        ("activity_at", activity_at),
    ):
        if value is not None:
            sets.append(f"{column}=?")
            args.append(value)
    if opened_at is not None:
        sets.append("opened_at=COALESCE(opened_at, ?)")
        args.append(float(opened_at))
    if rework:
        sets.append("rework_count=rework_count+1")
    if not sets:
        return
    sets.append("updated_at=?")
    args.append(float(last_checked if last_checked is not None else 0.0))
    args.append(str(job_id))
    await conn.execute(f"UPDATE upstream_prs SET {', '.join(sets)} WHERE job_id=?", tuple(args))


async def update_response(
    conn: Any,
    *,
    job_id: str,
    response_job_id: str,
    recommended_action: str | None = None,
    reply_draft: str | None = None,
    why: str | None = None,
    response_ref: str | None = None,
    now: float,
) -> None:
    """Record the newest finished response job's answer on the PR row (2026-11-12).

    Written as a unit: a newer job replaces every answer column, including with
    NULL, so a job that wrote a file instead of answering does not inherit the
    previous job's draft. ``updated_at`` is left alone: it is the poll stamp
    the panel's seven-day drop reads.
    """
    await ensure_schema(conn)
    await conn.execute(
        "UPDATE upstream_prs SET response_job_id=?, recommended_action=?, reply_draft=?, why=?, response_ref=?, "
        "responded_at=? WHERE job_id=?",
        (
            str(response_job_id),
            recommended_action or None,
            reply_draft or None,
            why or None,
            response_ref or None,
            float(now),
            str(job_id),
        ),
    )


async def mark_done(conn: Any, *, job_id: str, state: str, now: float) -> None:
    """Record a terminal upstream state (merged/closed); the panel keeps it 7 days."""
    await ensure_schema(conn)
    await conn.execute(
        "UPDATE upstream_prs SET state=?, updated_at=? WHERE job_id=?",
        (str(state), float(now), str(job_id)),
    )


def panel_rows(rows: Iterable[Mapping[str, Any]], *, now: float) -> list[dict[str, Any]]:
    """The Upstream PRs panel's rows (INBOX 26 part 1): what the operator reads.

    Terminal rows (merged/closed) leave the panel seven days after they went
    terminal (:func:`drop_after`); an open PR never leaves. ``days_open``
    counts whole days from the PR's opened date, falling back to the record's
    own stamp when the poller has not seen a ``created_at`` yet. Poll
    bookkeeping (etag, last_activity_id) is not panel data.
    """
    out: list[dict[str, Any]] = []
    for row in rows or ():
        if drop_after(row.get("state"), now=now, updated_at=row.get("updated_at")):
            continue
        opened = row.get("opened_at")
        basis = opened if opened is not None else row.get("updated_at")
        days = None if basis is None else max(0, int((float(now) - float(basis)) // 86400.0))
        out.append(
            {
                "job_id": row.get("job_id"),
                "url": row.get("url"),
                "repo": row.get("repo"),
                "number": row.get("number"),
                "state": row.get("state"),
                "opened_at": opened,
                "last_checked": row.get("last_checked"),
                "rework_count": int(row.get("rework_count") or 0),
                "days_open": days,
                "action": row.get("action"),
                "action_reason": row.get("action_reason"),
                "activity_at": row.get("activity_at"),
                # the newest finished response job's answer (2026-11-12): the
                # recommended reply the operator posts, or where the model wrote it
                "response_job_id": row.get("response_job_id"),
                "recommended_action": row.get("recommended_action"),
                "reply_draft": row.get("reply_draft"),
                "why": row.get("why"),
                "response_ref": row.get("response_ref"),
                "responded_at": row.get("responded_at"),
            }
        )
    out.sort(key=lambda r: (-(r["days_open"] if r["days_open"] is not None else -1), str(r.get("job_id") or "")))
    return out


def drop_after(state: Any, *, now: float, updated_at: Any, drop_after_s: float = 7 * 86400.0) -> bool:
    """Whether a terminal PR row may leave the panel (merged/closed 7 days ago)."""
    if str(state or "") not in ("merged", "closed"):
        return False
    try:
        return float(now) - float(updated_at or 0.0) > float(drop_after_s)
    except (TypeError, ValueError):
        return False
