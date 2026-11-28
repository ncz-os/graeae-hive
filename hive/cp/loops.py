"""Opt-in control-loop settings, hourly budget, heartbeat and dry-run decision recording."""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping
from functools import wraps
from typing import Any

from hive.cp import matrix

MODES = frozenset({"off", "dry_run", "live"})
#: Loops from docs/control-plane/ARCHITECTURE.md; PUT on anything else is a 404.
KNOWN_LOOPS = (
    "placer",
    "pool_manager",
    "verifier",
    "reviewer",
    "merge_train",
    "deployer",
    "disposition",
    # the whole-queue dead-letter sweep (operator 2026-11-10 01:30Z:
    # hive/cp/dlq_sweep.py; start dry_run, flip live after the first report)
    "dlq_sweep",
    # the strong-approval close (operator 2026-11-10 06:07Z: port every
    # doctor-only function; hive/cp/closure_sweep.py; start dry_run)
    "closure_sweep",
    # the fix-round settle grind (operator 2026-11-10 06:07Z: rows 15/17
    # of the retirement order; hive/cp/continuation_sweep.py; start dry_run)
    "continuation_sweep",
    "author_gap",
    # the triage settle (operator 2026-11-10 06:07Z: hive/cp/triage.py; the
    # doctor's job-loop cascade behind a loop; start dry_run)
    "triage",
    # the bus job-row retention planner (DOCTOR-RETIREMENT row 19: the doctor's
    # cap/snapshot/invariant sweep; hive/cp/bus_retention.py; start dry_run)
    "bus_retention",
    # the escalation ladder (operator 2026-11-14: an SLA breach triggers the next automatic remedy and only
    # then one typed question; hive/cp/escalation.py; start dry_run)
    "escalation",
)
WINDOW_SECONDS = 3600


def _dumps(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), default=str)


async def _insert_decision(
    db,
    *,
    job_id: str | None,
    loop: str,
    rule: str,
    action: str,
    tier: str,
    mode: str,
    inputs: Mapping[str, Any] | None,
    outcome: Mapping[str, Any],
    timestamp: float,
) -> str:
    decision_id = str(uuid.uuid4())
    # the durable key (INBOX 30): the decisions log is pruned, the FACT that a
    # decision key was ever seen is not -- the matrix's coverage check reads it
    await matrix.record_key(db, loop=loop, rule=rule, action=action, tier=tier, now=timestamp)
    await db.execute(
        "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, "
        "inputs_json, outcome_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            decision_id,
            job_id,
            loop,
            rule,
            action,
            tier,
            mode,
            _dumps(dict(inputs or {})),
            _dumps(dict(outcome)),
            timestamp,
        ),
    )
    return decision_id


async def _begin_transaction(db) -> None:
    """``BEGIN IMMEDIATE`` unless the CALLER already holds a transaction.

    A tick is one transaction: the deciders write their ledgers on the tick's
    connection before the loop's decisions are recorded. A second BEGIN there
    raised ``cannot start a transaction within a transaction`` and killed the
    whole tick -- every loop, for as long as the mode stayed live (INBOX 34,
    live 2026-11-05). Joining the caller's transaction is also the correct
    atomicity: the decider's write and the decision commit together.
    """
    if not getattr(db, "in_transaction", False):
        await db.execute("BEGIN IMMEDIATE")


async def _begin_tick(db, loop: str, timestamp: float):
    """Open a write transaction and return (mode, budget, used, window_start) for the loop.

    A loop with no row is created OFF. The counter is zeroed when the hour window
    has elapsed (or the clock went backwards), so the budget resets on the hour
    boundary, measured from when the window started (mode change or first tick).
    """
    await _begin_transaction(db)
    await db.execute(
        "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, "
        "heartbeat_at, updated_at) VALUES (?, 'off', 0, 0, ?, ?) ON CONFLICT(loop) DO NOTHING",
        (loop, timestamp, timestamp),
    )
    # START heartbeat: a tick that takes longer than HEARTBEAT_STALE_AFTER must not
    # look stale before its first decision is recorded.
    await db.execute(
        "UPDATE loop_control SET heartbeat_at = ?, updated_at = ? WHERE loop = ?",
        (timestamp, timestamp, loop),
    )
    cursor = await db.execute(
        "SELECT mode, actions_per_hour, actions_in_window, window_started_at FROM loop_control WHERE loop = ?",
        (loop,),
    )
    mode, budget, used, window_start = await cursor.fetchone()
    if window_start is None or timestamp - window_start >= WINDOW_SECONDS or timestamp < window_start:
        used, window_start = 0, timestamp
    return mode, budget, used, window_start


async def _heartbeat(db, loop: str, used: int, window_start: float, timestamp: float) -> None:
    await db.execute(
        "UPDATE loop_control SET actions_in_window = ?, window_started_at = ?, heartbeat_at = ?, "
        "updated_at = ? WHERE loop = ?",
        (used, window_start, timestamp, timestamp, loop),
    )


async def _touch_heartbeat(db, loop: str, timestamp: float) -> None:
    """Refresh only ``heartbeat_at``/``updated_at``: a long tick's progress is visible without resetting its budget."""
    await db.execute(
        "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, heartbeat_at, updated_at) "
        "VALUES (?, 'off', 0, 0, ?, ?) ON CONFLICT(loop) DO UPDATE SET "
        "heartbeat_at = excluded.heartbeat_at, updated_at = excluded.updated_at",
        (loop, timestamp, timestamp),
    )


async def _touch_heartbeats(db, loops: Iterable[str], timestamp: float) -> None:
    for loop in loops:
        await _touch_heartbeat(db, loop, timestamp)


def dry_run_action(
    action: Callable[..., Awaitable[Any]],
) -> Callable[..., Awaitable[dict[str, Any]]]:
    """Wrap a loop action so the loop mode and hourly budget gate it.

    Each tick reads the mode afresh, so ``off`` stops the loop on its next tick.
    ``off`` and ``dry_run`` never invoke the action (dry_run records a ``would_run``
    decision). ``live`` invokes it within the per-hour budget.

    Failure contract (live only; the other modes never call the action): the
    action's partial writes are rolled back, then a ``failed`` decision carrying
    the error, the heartbeat and the budget spend are committed in a fresh
    transaction, and the exception is re-raised so the caller's supervisor sees
    it. A failed attempt counts against the hourly budget, which bounds retry
    storms. The decision/heartbeat/budget rows are therefore always written
    together or not at all.
    """

    @wraps(action)
    async def wrapped(
        db,
        *,
        loop: str,
        rule: str,
        job_id: str | None = None,
        inputs: Mapping[str, Any] | None = None,
        now: float | None = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        timestamp = time.time() if now is None else now
        error: BaseException | None = None
        try:
            # Serialise budget checks with accounting so concurrent ticks cannot
            # spend the same remaining slot twice.
            mode, budget, used, window_start = await _begin_tick(db, loop, timestamp)
            if mode == "off":
                outcome: dict[str, Any] = {"performed": False, "reason": "off"}
                action_name = "skipped"
            elif mode == "dry_run":
                outcome = {"performed": False, "reason": "dry_run"}
                action_name = "would_run"
            elif budget == 0 or used >= budget:
                outcome = {"performed": False, "reason": "budget_exhausted"}
                action_name = "skipped"
            else:
                used += 1
                try:
                    result = await action(db, **kwargs)
                except Exception as exc:  # noqa: BLE001 - re-raised after the record is committed
                    error = exc
                    outcome = {"performed": False, "error": f"{type(exc).__name__}: {exc}"}
                    action_name = "failed"
                else:
                    outcome = {"performed": True, "result": result}
                    action_name = "performed"
            if error is not None:
                # Discard the action's partial writes (and our own open transaction),
                # then record the attempt atomically.
                await db.rollback()
                mode, budget, used, window_start = await _begin_tick(db, loop, timestamp)
                used += 1
            await _heartbeat(db, loop, used, window_start, timestamp)
            decision_id = await _insert_decision(
                db,
                job_id=job_id,
                loop=loop,
                rule=rule,
                action=action_name,
                tier="automatic",
                mode=mode,
                inputs=inputs,
                outcome=outcome,
                timestamp=timestamp,
            )
            await db.commit()
        except BaseException:
            await db.rollback()
            raise
        if error is not None:
            raise error
        return {"id": decision_id, "mode": mode, **outcome}

    return wrapped


async def set_loop_control(
    db,
    loop: str,
    mode: str,
    actions_per_hour: int | None = None,
    *,
    actor: str,
    now: float | None = None,
    reason: str | None = None,
    requested_by: str | None = None,
) -> dict[str, Any]:
    """Set a loop's mode (and optionally its hourly budget) and log the change.

    ``reason`` (free text) and ``requested_by`` (the client's own name for the
    person, e.g. the dashboard urn) are recorded on the ``set_mode`` decision
    beside the authenticated ``actor``.

    Raises ``KeyError`` for an unknown loop and ``ValueError`` for a bad mode or
    budget. The row update and the ``set_mode`` decision commit together.
    """
    if loop not in KNOWN_LOOPS:
        raise KeyError(loop)
    if mode not in MODES:
        raise ValueError("mode must be off, dry_run, or live")
    if actions_per_hour is not None and actions_per_hour < 0:
        raise ValueError("actions_per_hour must be >= 0")
    timestamp = time.time() if now is None else now
    try:
        await _begin_transaction(db)
        cursor = await db.execute("SELECT mode, actions_per_hour FROM loop_control WHERE loop = ?", (loop,))
        row = await cursor.fetchone()
        previous = row[0] if row else "off"
        budget = actions_per_hour if actions_per_hour is not None else (row[1] if row else 0)
        await db.execute(
            "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, "
            "window_started_at, heartbeat_at, updated_at, changed_by, changed_at) "
            "VALUES (?, ?, ?, 0, ?, NULL, ?, ?, ?) "
            "ON CONFLICT(loop) DO UPDATE SET mode = excluded.mode, "
            "actions_per_hour = excluded.actions_per_hour, "
            "actions_in_window = CASE WHEN loop_control.mode != excluded.mode "
            "THEN 0 ELSE loop_control.actions_in_window END, "
            "window_started_at = CASE WHEN loop_control.mode != excluded.mode "
            "THEN excluded.window_started_at ELSE loop_control.window_started_at END, "
            "updated_at = excluded.updated_at, changed_by = excluded.changed_by, "
            "changed_at = excluded.changed_at",
            (loop, mode, budget, timestamp, timestamp, actor, timestamp),
        )
        await _insert_decision(
            db,
            job_id=None,
            loop=loop,
            rule="set_mode",
            action="set_mode",
            tier="approval",
            mode=mode,
            inputs={
                "actor": actor,
                "from": previous,
                "to": mode,
                "actions_per_hour": budget,
                **({"reason": reason} if reason else {}),
                **({"requested_by": requested_by} if requested_by and requested_by != actor else {}),
            },
            outcome={"performed": True},
            timestamp=timestamp,
        )
        await db.commit()
    except BaseException:
        await db.rollback()
        raise
    return {
        "loop": loop,
        "mode": mode,
        "actions_per_hour": budget,
        "previous_mode": previous,
        "changed_by": actor,
        "changed_at": timestamp,
        "reason": reason or None,
    }
