"""Shared wall-time policy for Hive workers and the bus watchdog."""

import os

DEFAULT_WALL_SECONDS = {
    "BUILD": 3600,
    "REVIEW": 7200,
    "VERIFY": 1800,
    "REBASE_MERGE": 2700,
    "CODEX": 3600,
    "DEFAULT": 7200,
}
BOUNDS_PROTOCOL = "job_bounds_v1"
PROGRESS_WINDOW = 120
# Give the worker time to terminate its process group and report disposition.
SETTLEMENT_GRACE = 60


def wall_limits():
    limits = {}
    for name, default in DEFAULT_WALL_SECONDS.items():
        try:
            value = int(os.environ.get(f"HIVE_JOB_WALL_{name}_SECONDS", default))
        except ValueError:
            value = default
        limits[name] = value if value > 0 else default
    return limits


def wall_seconds(kind, runtime, limits=None):
    limits = wall_limits() if limits is None else limits
    base = str(kind or "").lower().split(":", 1)[0]
    if base in {"rebase", "merge", "rebase-merge", "rebase/merge", "merge-conflict", "conflict-resolution"}:
        return limits["REBASE_MERGE"]
    if base in {"build", "review", "verify", "codex"}:
        return limits[base.upper()]
    return limits["CODEX" if runtime == "codex" else "DEFAULT"]


def fresh_progress(meta, *, job_id, claimed_at, updated_at, lease, heartbeat, now):
    progress = meta.get("job_progress")
    if not isinstance(progress, dict) or (progress.get("id"), progress.get("claimed_at")) != (job_id, claimed_at):
        return False
    age = progress.get("age_seconds")
    return (
        type(age) in (int, float)
        and 0 <= age <= PROGRESS_WINDOW
        and heartbeat is not None
        and 0 <= now - heartbeat
        and age + now - heartbeat <= PROGRESS_WINDOW
        and updated_at is not None
        and claimed_at < updated_at
        and 0 <= now - updated_at <= PROGRESS_WINDOW
        and lease is not None
        and lease > now
    )
