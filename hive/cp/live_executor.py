"""The live executor (2026-11-05; one executor, a registry per loop).

``hive/cp/bus_client.py`` holds every switch a live loop needs -- the actor
URN, the per-loop allow-listed actions, the cooldown, the lane-B exclusion --
and :class:`hive.cp.bus_client.HttpBusClient` performs the call. This module is
the step between them: it decides which of a loop's decisions may run live,
runs them within the loop's hourly budget, and says (as a decision row) what
happened.

One executor serves every loop. :func:`execute` takes the loop name, looks the
action's handler up in :mod:`hive.cp.live_registry` (no handler is a refusal,
``action_not_executable``) and scopes its cooldown, failure and refusal reads to
that loop, so two live loops keep independent windows. A loop with no
registered handler keeps today's behaviour: the runner builds no bus client for
it, a ``live`` mode is logged as ``live not enabled`` and the tick records
dry-run observations. No loop mode or default is changed here.

The policy, in the order it is applied to one entry (all of it from
:mod:`hive.cp.bus_client`, so it is configured in one place):

1. the entry's ``tier`` is ``automatic`` -- an approval-tier decision is never
   taken unattended;
2. its ``action`` is in the loop's allow-list
   (:func:`hive.cp.bus_client.live_actions`, ``HIVE_CP_LIVE_ACTIONS_<LOOP>``)
   and :mod:`hive.cp.live_registry` has a handler for it;
3. it carries no ``mode_override`` and no ``lane_b_excluded`` flag -- the
   decider already refused it;
4. :func:`hive.cp.bus_client.exclusion_reason` on the lifecycle row is ``""``
   -- lane B is never acted on, whatever the engine proposed;
5. the job has no decision THIS executor executed live inside
   :func:`hive.cp.bus_client.live_cooldown_s`, and no call of ours FAILED for
   it inside its failure cooldown: :func:`fail_cooldown_s` after one failure,
   doubled for every CONSECUTIVE failure since the job's last executed action,
   up to :func:`fail_backoff_doublings` doublings (2026-11-12; 600 s, 1200 s,
   2400 s ... 10.7 h by default). An endpoint that refuses a row is not
   hammered again on the next tick, and a row that fails every time stops
   spending a budget unit every ten minutes;
6. the loop's ``actions_per_hour`` budget still has a unit for it. A unit is
   spent when a call is ATTEMPTED: the request went out, so the bus may have
   acted on it, and a retry storm is bounded the same way a success is.

A handler may also refuse its own entry by raising
:class:`hive.cp.live_registry.Refused` (a row that already has a live review, a
job that is no longer offerable): that is a refusal exactly like a gate --
recorded with ``live_refused`` and costing nothing -- not a failed call.

A performed action records ``mode='live'`` with ``{executed: true, response:
...}``; an attempted call that raised (a ``BusCallError`` or any other
exception) records ``mode='dry_run'`` with ``{executed: false, error: ...}``.
One failure never stops the tick or the other rows: every entry is attempted
on its own and the loop keeps going.

**A bus answer that did not move the row is a failed call** (2026-11-12). The
admin endpoints answer ``{ok: [...], not_found: [...], skipped_*: [...]}``; a
handler whose job is not under ``ok`` raises
:class:`hive.cp.live_registry.NotMoved`, and this executor records it like any
other failure -- ``executed: false`` with the bus's ``response`` and the
``not_moved`` bucket -- never as ``executed: true``. Live 2026-11-12 01:07Z:
every disposition tick "closed" ~24 rows the bus answered ``not_found`` for,
recorded them executed, and spent the whole action budget on them (26 of 26)
while the live failed rows' dispositions never got a slot. A ``not_found`` is
also proof the job is gone from the bus (``GET /v1/jobs/<id>`` answers 404), so
the lifecycle row is settled as a ghost right there
(:func:`hive.cp.ghost_rows.settle_gone_row`, ``closure_reason =
job_gone_from_bus``) and the disposition population never decides it again.

**Only an ATTEMPTED call is recorded here** (rework r3, 2026-11-05). Every
other entry -- a ``wait`` observation, an entry this executor refused, an entry
a tier or the lane-B guard rules out -- is handed to
:func:`hive.cp.runner.record_decisions`, the recorder a dry-run tick uses, so
the two paths share one dedup (an entry is new only when its
``(job_id, rule, action)`` was not in the latest recorded run) and one
per-tick cap. Recording everything here made the live path write one row per
observation per tick: 400+ ``wait`` rows a minute on production, where the
dry-run path writes them once. The executor is handed that recorder rather
than importing it, so this module keeps one direction of dependency (the
runner owns the tick) and a test can watch the hand-over.
"""

from __future__ import annotations

import contextlib
import inspect
import json
import logging
import os
from collections.abc import Mapping, Sequence
from typing import Any

from hive.cp import bus_client, ghost_rows, live_registry
from hive.cp.loops import _heartbeat, _insert_decision

LOGGER = logging.getLogger("hive.cp.live_executor")

#: The loop this module was built for, and the default for ``loop=``. Every
#: loop may now have an executor: what decides that is a handler in
#: :mod:`hive.cp.live_registry`, not this constant (2026-11-05, INBOX 20).
LOOP = "disposition"

#: the decision tier a live action requires.
AUTOMATIC = "automatic"

#: The decider's own "do nothing" action. An entry that answers ``wait`` is an
#: OBSERVATION -- no gate stopped an action, because ``wait`` was never one. The
#: disposition loop emits one per lifecycle row per tick (~1470 on production),
#: so counting them as ``live_refused`` buried the two real refusals of a merge
#: train tick in 1470.
OBSERVATION_ACTIONS = frozenset({"wait", "", "decided", "decision_pending"})


def is_observation(entry: Mapping[str, Any], reason: str, *, loop: str = LOOP) -> bool:
    """Whether ``reason`` is just "the allow-list does not carry a no-op action".

    The no-op actions are :data:`OBSERVATION_ACTIONS` plus the shared
    classification in :mod:`hive.cp.action_coverage` (2026-11-11): the
    documented non-actions (``withhold``, ``observe``, ``ask_human`` ...) and the
    ``(loop, action)`` pairs applied in the tick itself (the pool manager's
    capacity target, quarantine and advisory figures). Counting those as
    ``action_not_allowed`` refusals buried the real refusals of a tick.
    """
    from hive.cp import action_coverage  # local: action_coverage imports the registry

    action = str(entry.get("action") or "")
    if action not in OBSERVATION_ACTIONS and not action_coverage.is_observation(loop, action):
        return False
    # A question (``ask_human`` / ``decision_pending``) is never executable, so the tier gate on one is not a
    # gate on an action either (2026-11-12: 20 S6 questions a tick were itemised ``tier:needs_approval`` and
    # buried the tick's real refusals). An ACTION at the wrong tier is still a refusal worth itemising.
    return reason.startswith(("action_not_allowed:", "action_not_executable:", "tier:"))


#: how a refused entry (or a failed call) says why in its outcome. One key, so
#: the row is honest about the gate that stopped it instead of looking exactly
#: like a decision taken before the loop was ever turned on.
REFUSAL_KEY = "live_refused"

#: how long a job whose call FAILED is left alone before it may be attempted
#: again (``HIVE_CP_LIVE_FAIL_COOLDOWN_S``). A refused endpoint is not retried
#: on the next tick for every eligible row; the bus gets minutes to recover.
FAIL_COOLDOWN_ENV = "HIVE_CP_LIVE_FAIL_COOLDOWN_S"
DEFAULT_FAIL_COOLDOWN_S = 600.0

#: how many times the failure cooldown doubles for consecutive failures of one
#: job (``HIVE_CP_LIVE_FAIL_BACKOFF_DOUBLINGS``, 2026-11-12). The n-th
#: consecutive failure waits ``fail_cooldown_s * 2 ** min(n - 1, doublings)``:
#: six doublings cap the wait at 64x the base (10.7 h on the default 600 s).
#: ``0`` keeps the flat cooldown this module had before.
FAIL_BACKOFF_ENV = "HIVE_CP_LIVE_FAIL_BACKOFF_DOUBLINGS"
DEFAULT_FAIL_BACKOFF_DOUBLINGS = 6

#: how far back the once-an-hour window for an unchangeable refusal reads.
#: The loop's own budget window (``hive.cp.loops.WINDOW_SECONDS``).
REFUSAL_WINDOW_S = 3600.0

#: Whether a live requeue carries the decision's ``avoid_models`` (a ROUTE
#: CHANGE, 2026-11-05 INBOX 19). Off by default: unset keeps the request a live
#: handler always sent, so turning this on is the only way a production
#: re-offer stops being claimable on the model that just changed nothing. The
#: bus accepts the field either way, so the flag is a one-variable rollback.
ROUTE_CHANGE_ENV = "HIVE_CP_LIVE_ROUTE_CHANGE"
_TRUTHY = frozenset({"1", "true", "yes", "on"})

#: a refusal whose reason cannot change on its own, so recording it every tick
#: is noise: the row is still in cooldown (or already called this tick, or out
#: of budget) until a clock or the operator moves. ``budget_exhausted`` is
#: included on purpose: inside one hour window it is the same fact every tick,
#: and the window reset is a clock too.
STATEFUL_REFUSALS = frozenset({"cooldown", "already_called", "budget_exhausted", "fail_cooldown"}) | (
    frozenset({"not_reviewable:already_covered", "not_reviewable:rereview_running"})
)

#: The sticky review refusals (punchlist J1/J13, 2026-11-24): the row's evidence already covers
#: the judged head, or the re-review of that head is still running -- the bus answers the same
#: 409 every time. A job carrying one inside the refusal window is NOT re-submitted; the
#: recorded refusal itself is the cooldown, so the loop stops asking every tick (20 live rows).
STICKY_REVIEW_REASONS = frozenset({"not_reviewable:already_covered", "not_reviewable:rereview_running"})

#: Kept for the tests and readers that named it: the executable actions moved to
#: the per-loop registry (:mod:`hive.cp.live_registry`), which is what the
#: executor consults. The allow-list is still :func:`bus_client.live_actions`.
ACTIONS: dict[str, str] = {"requeue_elsewhere": "requeue"}

#: ``runner.record_decisions``, by default. The runner passes its own function
#: in (see :func:`execute`); the module default is resolved lazily, on the
#: call, so the runner can import this module without a cycle.
_DEFAULT_RECORDER: Any = None


def is_live(mode: Any, actor: Any) -> bool:
    """Whether a tick may act live: the loop is ``live`` AND an actor URN is set.

    A missing or blank URN is not a degraded live mode, it is the dry run: no
    bus client is built and no HTTP call is made at all.
    """
    return str(mode or "").strip() == "live" and bool(str(actor or "").strip())


def route_change_enabled(environ: Mapping[str, str] | None = None) -> bool:
    """Whether a live requeue may change the route: ``HIVE_CP_LIVE_ROUTE_CHANGE``.

    Unset, blank or anything that is not 1/true/yes/on keeps today's behaviour
    (host only), so the flag defaults OFF.
    """
    env = os.environ if environ is None else environ
    return str(env.get(ROUTE_CHANGE_ENV) or "").strip().lower() in _TRUTHY


def fail_cooldown_s(environ: Mapping[str, str] | None = None) -> float:
    """``HIVE_CP_LIVE_FAIL_COOLDOWN_S`` as seconds; unset, blank or unusable keeps 600."""
    env = os.environ if environ is None else environ
    try:
        value = float(str(env.get(FAIL_COOLDOWN_ENV) or "").strip())
    except (TypeError, ValueError):
        return DEFAULT_FAIL_COOLDOWN_S
    return value if value >= 0 else DEFAULT_FAIL_COOLDOWN_S


def fail_backoff_doublings(environ: Mapping[str, str] | None = None) -> int:
    """``HIVE_CP_LIVE_FAIL_BACKOFF_DOUBLINGS`` as a count; unset, blank, negative or unusable keeps 6."""
    env = os.environ if environ is None else environ
    try:
        value = int(str(env.get(FAIL_BACKOFF_ENV) or "").strip())
    except (TypeError, ValueError):
        return DEFAULT_FAIL_BACKOFF_DOUBLINGS
    return value if value >= 0 else DEFAULT_FAIL_BACKOFF_DOUBLINGS


def fail_cooldown_for(consecutive: int, *, cooldown_s: float, doublings: int) -> float:
    """How long a job waits after its ``consecutive``-th failure in a row: the base, doubled per failure, capped."""
    if consecutive <= 0:
        return 0.0
    return float(cooldown_s) * (2 ** min(int(consecutive) - 1, max(int(doublings), 0)))


def _flag(entry: Mapping[str, Any], *names: str) -> bool:
    """True when the decision (or its outcome) carries any of these refusal flags."""
    outcome = entry.get("outcome")
    outcome = outcome if isinstance(outcome, Mapping) else {}
    return any(bool(entry.get(name) or outcome.get(name)) for name in names)


def blocking_reason(
    entry: Mapping[str, Any],
    *,
    loop: str = LOOP,
    calls: set[str],
    executed: set[str],
    budget: int | None,
    used: int,
    row: Mapping[str, Any] | None,
    failed: set[str] | None = None,
    sticky_blocks: Mapping[str, str] | None = None,
) -> str:
    """Why this entry may NOT run live, or ``""`` when it may.

    ``calls`` is the set of job ids this tick has already called for (one call
    per job per tick), ``executed`` the job ids in cooldown, ``failed`` the job
    ids whose last call failed inside the failure cooldown, ``used`` the
    actions already spent in the current hour window. The gate order is pinned
    by the tests: tier, allow-list, flags, lane B, ``cooldown``,
    ``fail_cooldown``, ``already_called``, ``budget_exhausted``.
    ``sticky_blocks`` (reviewer loop) maps a job id to the sticky review refusal
    recorded inside the window: the bus already said why it will not review the
    row, so it is not re-submitted (punchlist J1/J13).
    """
    if str(entry.get("tier") or "") != AUTOMATIC:
        return f"tier:{entry.get('tier') or 'unknown'}"
    action = str(entry.get("action") or "")
    allowed = bus_client.live_actions(loop=loop)
    if loop == "disposition" and action == "submit_verification":
        from hive.cp.live_verifier import checking_reverification

        if checking_reverification(entry, row or {}):
            allowed = allowed | {action}
    if action not in allowed:
        return f"action_not_allowed:{action or 'none'}"
    if live_registry.handler_for(loop, action) is None:
        return f"action_not_executable:{action}"
    # An OPERATOR allow-list that names other actions is a restriction, not
    # permission: a handler registered later must not start acting live because
    # it exists (doctor-port review 2026-11-08 -- "registered but not allowed"
    # is not covered). Only a fully EMPTY allow-list means "no restriction",
    # which is the pre-existing behaviour of an unconfigured loop.
    if allowed and action not in allowed:
        return f"action_not_allowed:{action or 'none'}"
    if _flag(entry, "mode_override", bus_client.LANE_B_REASON, "lane_b_excluded"):
        return "mode_override"
    if bus_client.exclusion_reason(row or {}) != "":
        return bus_client.LANE_B_REASON
    job_id = str(entry.get("job_id") or "")
    if not job_id:
        return "no_job_id"
    if job_id in executed:
        return "cooldown"
    if failed and job_id in failed:
        return "fail_cooldown"
    if job_id in calls:
        return "already_called"
    # a budget of None/0 is "nothing may run", never "unlimited": a loop row is
    # created with 0 and an operator raises it deliberately.
    if int(budget or 0) - int(used or 0) <= 0:
        return "budget_exhausted"
    if sticky_blocks and action == "submit_review" and job_id in sticky_blocks:
        # the bus already refused this head for a reason that cannot change inside the window
        # (already covered / re-review running): do not re-submit (punchlist J1/J13)
        return str(sticky_blocks[job_id])
    return ""


async def _fetch(conn, sql: str, params: Sequence[Any]) -> list[Any]:
    """``execute`` + ``fetchall`` + await, for a connection that may be async or not."""
    rows = (await conn.execute(sql, params)).fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    return list(rows or [])


async def cooldown_jobs(
    conn,
    *,
    now: float,
    cooldown_s: float,
    loop: str = LOOP,
    verification_receipts: dict | None = None,
    refresh_receipts: dict | None = None,
) -> set[str]:
    """The job ids this executor EXECUTED live inside the cooldown window.

    Only ``mode='live'`` rows count: a dry-run record (including the
    ``executed: false`` row a failed call leaves) is an observation and must
    never silence the next tick's attempt. A row whose outcome does not say
    ``executed: true`` is not proof an action ran, so it does not count either.
    """
    since = float(now) - max(float(cooldown_s or 0.0), 0.0)
    rows = await _fetch(
        conn,
        "SELECT job_id, action, outcome_json, created_at FROM decisions WHERE loop = ? AND mode = 'live' AND created_at >= ?",
        (loop, since),
    )
    out: set[str] = set()
    for job_id, action, outcome_json, at in rows:
        try:
            outcome = json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            continue
        if isinstance(outcome, Mapping) and outcome.get("executed") is True:
            job = str(job_id)
            response = outcome.get("response")
            if job in out:
                # Multiple actions cannot prove an exclusive submission-only cooldown.
                if verification_receipts is not None:
                    verification_receipts.pop(job, None)
                if refresh_receipts is not None:
                    refresh_receipts.pop(job, None)
            elif action == "merge" and isinstance(response, Mapping):
                if verification_receipts is not None and response.get("merged_tree_verification_submitted") is True:
                    verification_receipts[job] = {**response, "submitted_at": at}
                if refresh_receipts is not None and response.get("refresh_submitted") is True:
                    refresh_receipts[job] = response
            out.add(job)
    if refresh_receipts:
        # A lost acknowledgment may hide a landing even after failure backoff expires.
        # Limit the evidence check to possible donors within the success cooldown window.
        uncertain = await _fetch(
            conn,
            """SELECT DISTINCT job_id FROM decisions
               WHERE job_id IN (SELECT value FROM json_each(?)) AND loop = ? AND created_at >= ?
                 AND CASE WHEN NOT json_valid(outcome_json) THEN 1
                          WHEN mode = 'live' THEN json_type(outcome_json, '$.executed') IS NOT 'true'
                          WHEN mode = 'dry_run' THEN json_type(outcome_json, '$.error') IS NOT NULL
                          ELSE 0 END""",
            (json.dumps(list(refresh_receipts)), loop, since),
        )
        for (job_id,) in uncertain:
            refresh_receipts.pop(str(job_id), None)
    return out


def _acknowledged_refresh(entry, row, response) -> bool:
    """A refresh child exists and the merge handler reported no target movement."""
    if (
        not isinstance(response, Mapping)
        or response.get("ok") is not True
        or response.get("refresh_submitted") is not True
    ):
        return False
    if any(
        response.get(key)
        for key in (
            "sha",
            "target_sha_after",
            "merged_tree_verification_submitted",
            "merge_commit",
            "merged_via_batch",
            "already_merged",
            "merged_settled",
        )
    ):
        return False
    outcome = entry.get("outcome")
    if not isinstance(outcome, Mapping):
        return False
    expected = {
        "job_id": entry.get("job_id"),
        "repo": row.get("repo"),
        "branch": row.get("head_branch"),
        "target": outcome.get("target"),
    }
    child = response.get("id")
    return (
        isinstance(child, str)
        and bool(child.strip())
        and child != expected["job_id"]
        and entry["inputs"].get("repo") == expected["repo"]
        and all(isinstance(value, str) and value and response.get(key) == value for key, value in expected.items())
    )


async def failed_jobs(conn, *, now: float, cooldown_s: float, loop: str = LOOP, doublings: int = 0) -> set[str]:
    """The job ids whose live call FAILED inside their failure cooldown.

    Read from the same ``decisions`` table the executor writes: the row an
    attempted call that raised leaves behind is ``mode='dry_run'`` with
    ``outcome.executed`` false -- the same shape a *refused* entry has, so the
    ``live_refused`` key is what tells them apart. A refused entry (lane B, a
    tier, a cooldown) was never attempted and must not start this clock.

    The cooldown backs off (2026-11-12): a job's n-th consecutive failure --
    counted since its last EXECUTED live action, which resets the streak --
    waits :func:`fail_cooldown_for` (``cooldown_s`` doubled per failure, capped
    at ``doublings`` doublings). ``doublings=0`` is the flat window of before.
    """
    base = max(float(cooldown_s or 0.0), 0.0)
    steps = max(int(doublings or 0), 0)
    since = float(now) - base * (2**steps)
    rows = await _fetch(
        conn,
        "SELECT job_id, mode, outcome_json, created_at FROM decisions WHERE loop = ? AND created_at >= ? "
        "ORDER BY created_at",
        (loop, since),
    )
    streak: dict[str, int] = {}
    last_failed: dict[str, float] = {}
    for job_id, mode, outcome_json, created_at in rows:
        try:
            outcome = json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            continue
        if not isinstance(outcome, Mapping):
            continue
        key = str(job_id)
        if mode == "live" and outcome.get("executed") is True:
            streak.pop(key, None)  # an executed action ends the failure streak
            last_failed.pop(key, None)
            continue
        error = outcome.get("error")
        if mode == "dry_run" and outcome.get("executed") is False and error and not outcome.get(REFUSAL_KEY):
            streak[key] = streak.get(key, 0) + 1
            try:
                stamp = float(created_at or 0.0)
            except (TypeError, ValueError):
                stamp = float(now)
            last_failed[key] = max(last_failed.get(key, 0.0), stamp)
    out: set[str] = set()
    for key, count in streak.items():
        if float(now) - last_failed[key] <= fail_cooldown_for(count, cooldown_s=base, doublings=steps):
            out.add(key)
    return out


async def _stateful_reasons(conn, *, now: float, loop: str = LOOP) -> set[tuple[str, str, str, str]]:
    """The stateful refusals already recorded in the current hour window.

    A refusal that cannot change on its own -- a cooldown, one call per job per
    tick, an exhausted budget -- is recorded at most once per
    ``(job_id, rule, action, reason)`` per hour, so a job parked in cooldown
    for half an hour is one row, not thirty.
    """
    since = float(now) - REFUSAL_WINDOW_S
    rows = await _fetch(
        conn,
        "SELECT job_id, rule, action, outcome_json FROM decisions WHERE loop = ? AND created_at >= ?",
        (loop, since),
    )
    out: set[tuple[str, str, str, str]] = set()
    for job_id, rule, action, outcome_json in rows:
        try:
            outcome = json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            continue
        reason = outcome.get(REFUSAL_KEY) if isinstance(outcome, Mapping) else None
        if reason in STATEFUL_REFUSALS:
            out.add((str(job_id), str(rule), str(action), str(reason)))
    return out


def refusal_already_recorded(entry: Mapping[str, Any], reason: str, recorded: set[tuple[str, str, str, str]]) -> bool:
    """Whether this refusal is one the hour window already has a row for."""
    if reason not in STATEFUL_REFUSALS:
        return False
    key = (
        str(entry.get("job_id") or ""),
        str(entry.get("rule") or ""),
        str(entry.get("action") or ""),
        str(reason),
    )
    return key in recorded


async def sticky_review_blocks(conn, *, now: float, loop: str = LOOP) -> dict[str, str]:
    """job_id -> the sticky review refusal recorded inside the window (punchlist J1/J13).

    Reads the same decision rows the once-an-hour dedupe reads: a ``submit_review`` the bus
    refused with ``not_reviewable:already_covered`` or ``not_reviewable:rereview_running``
    cannot change on its own inside the window, so the next ticks must not re-submit it.
    Only the reviewer loop asks; every other loop gets an empty map.
    """
    if loop != "reviewer":
        return {}
    since = float(now) - REFUSAL_WINDOW_S
    rows = await _fetch(
        conn,
        "SELECT job_id, outcome_json FROM decisions WHERE loop = ? AND action = 'submit_review' AND created_at >= ?",
        (loop, since),
    )
    out: dict[str, str] = {}
    for job_id, outcome_json in rows:
        try:
            outcome = json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            continue
        reason = outcome.get(REFUSAL_KEY) if isinstance(outcome, Mapping) else None
        if reason in STICKY_REVIEW_REASONS:
            out[str(job_id)] = str(reason)
    return out


def _default_recorder():
    """``runner.record_decisions``: the dry-run recorder, resolved on first use."""
    global _DEFAULT_RECORDER
    if _DEFAULT_RECORDER is None:
        from hive.cp import runner

        _DEFAULT_RECORDER = runner.record_decisions
    return _DEFAULT_RECORDER


async def release_write_lock(conn) -> None:
    """Commit what the tick has written so far, so no bus call runs while the store is locked (HCP-17).

    Everything written before a handler call is bookkeeping this tick is free to commit early (the
    ``loop_control`` seed row, a best-effort record of a failed entry); the budget is still written once, at
    the end. A failed commit defers this action. Roll back the bookkeeping before
    the next entry uses the connection.
    """
    if not getattr(conn, "in_transaction", True):
        return
    try:
        await conn.commit()
    except Exception as exc:  # noqa: BLE001 - store failures cannot authorize dispatch
        LOGGER.warning("could not release the store write lock before a live call: %s: %s", type(exc).__name__, exc)
        with contextlib.suppress(Exception):
            await conn.rollback()
        raise live_registry.Refused("store_write_lock_release_failed") from exc


async def _delegate(
    conn,
    recorder,
    deferred: list[dict[str, Any]],
    *,
    loop: str = LOOP,
    now: float,
    budget: int | None,
    used: int,
    window_start: float,
) -> dict[str, Any]:
    """Hand the non-attempted entries to the dry-run recorder; never abort for them.

    The tick's own budget state is passed in, so the recorder reuses the
    transaction this tick already opened instead of opening a second one.

    ``budget_exhausted`` is OR-ed with the executor's own finding that the
    per-tick cap dropped entries (:func:`execute`): the recorder applies
    ``MAX_DECISIONS_PER_TICK`` before it counts ``new_decisions``, so a capped
    tick reports "everything fitted" on its own. A truncation a log reader
    cannot see is the silent drop this executor exists to avoid.
    """
    if not deferred:
        return {"recorded": 0, "new_decisions": 0, "budget_exhausted": False}
    try:
        return dict(
            await recorder(conn, loop, deferred, now=now, budget=budget, used=used, window_start=window_start) or {}
        )
    except Exception as exc:  # noqa: BLE001 - an observation never stops the tick
        # The recorder commits its own rows. If it raised, it may have left a
        # transaction open on the connection; roll it back so the heartbeat
        # below (and the next loop) start from a clean one.
        with contextlib.suppress(Exception):
            await conn.rollback()
        LOGGER.warning("recording %d disposition observations failed: %s: %s", len(deferred), type(exc).__name__, exc)
        return {"recorded": 0, "new_decisions": 0, "budget_exhausted": False, "error": f"{type(exc).__name__}: {exc}"}


async def execute(
    conn,
    entries: Sequence[Mapping[str, Any]],
    *,
    loop: str = LOOP,
    client: Any,
    rows: Mapping[str, Mapping[str, Any]] | None = None,
    budget: int | None,
    used: int,
    window_start: float,
    now: float,
    cooldown_s: float,
    record_decisions: Any = None,
    fail_cooldown_s_value: float | None = None,
    fail_backoff_doublings_value: int | None = None,
) -> dict[str, Any]:
    """Run the entries that may run live; record them; return the summary.

    ``entries`` are the disposition decider's decisions for this tick. This
    executor records the ones it ATTEMPTED (executed or failed) and passes the
    rest -- observations, refusals whose reason is unchanged this hour, entries
    a gate rules out -- to ``record_decisions``, the same recorder a dry-run
    tick uses, so the dedup and the per-tick cap are shared. ``rows`` maps a
    job id to its lifecycle row for the lane-B check.

    The budget is written once, at the end, by the same ``_heartbeat`` the
    dry-run recorder uses, so the hour counts ATTEMPTED actions: an executed
    call and a failed call each spend a unit (the request went out, and a
    retry storm must be bounded the same way), while a refused or observation
    entry spends nothing and never crowds the next legitimate action out.

    ``record_decisions`` is injected by the runner; the default is
    :func:`hive.cp.runner.record_decisions`, resolved lazily. Everything else
    is read from the caller -- including ``fail_cooldown_s_value``, which the
    runner fills from :func:`fail_cooldown_s` -- so one tick has one clock.
    ``fail_backoff_doublings_value`` (default :func:`fail_backoff_doublings`)
    is how often that cooldown doubles for a job that keeps failing.

    ``live_ghosts`` in the summary counts the failed calls whose ``not_found``
    answer settled the lifecycle row as a ghost this tick.
    """
    recorder = record_decisions if record_decisions is not None else _default_recorder()
    fail_window = fail_cooldown_s() if fail_cooldown_s_value is None else float(fail_cooldown_s_value)
    steps = fail_backoff_doublings() if fail_backoff_doublings_value is None else int(fail_backoff_doublings_value)
    receipts = {} if loop == "merge_train" else None
    refresh_receipts = {} if loop == "merge_train" else None
    executed = await cooldown_jobs(
        conn, now=now, cooldown_s=cooldown_s, loop=loop,
        verification_receipts=receipts, refresh_receipts=refresh_receipts,
    )
    children = {}
    snapshot = getattr(client, "bus_job_rows", None)
    if receipts and isinstance(snapshot, list):
        expected_children = {receipt.get("id") for receipt in receipts.values() if isinstance(receipt.get("id"), str)}
        children = {
            child["id"]: child
            for child in snapshot
            if isinstance(child, Mapping) and isinstance(child.get("id"), str) and child["id"] in expected_children
        }
    failed = (
        await failed_jobs(conn, now=now, cooldown_s=fail_window, loop=loop, doublings=steps)
        if fail_window > 0
        else set()
    )
    recorded_refusals = await _stateful_reasons(conn, now=now, loop=loop)
    sticky_blocks = await sticky_review_blocks(conn, now=now, loop=loop)
    calls: set[str] = set()
    deferred: list[dict[str, Any]] = []
    out: dict[str, Any] = {
        "live_executed": 0,
        "live_failed": 0,
        "live_ghosts": 0,
        "live_refused": 0,
        "live_refusals": {},
        "live_skipped": 0,
    }
    released_lanes: dict[tuple[str, str, str], int] = {}
    for entry in entries:
        # One entry's failure must never stop the tick or the rows after it, so
        # the whole per-entry body is guarded -- not just the client call. A
        # store that rejects a row, a malformed decision or a bad ``rows`` value
        # is logged and the loop moves on (the entry stays an observation).
        try:
            # A refused standing merge did not consume its reserved lane slot.
            inputs = entry.get("inputs") or {}
            outcome = entry.get("outcome")
            target = outcome.get("target") if isinstance(outcome, Mapping) else None
            lane = (
                str(inputs.get("lane") or inputs.get("repo") or ""),
                str(inputs.get("repo") or ""),
                str(target or inputs.get("base_branch") or ""),
            )
            candidate = entry.get("_lane_candidate") if loop == "merge_train" else None
            if (candidate and entry.get("action") == "wait"
                    and entry.get("rule") == "merge_train:lane_merge_cap" and released_lanes.get(lane, 0)):
                entry = {
                    **entry, "rule": candidate["rule"], "action": "merge", "outcome": candidate["outcome"],
                    "inputs": {**inputs, "lane_merges_1h": inputs["lane_merges_1h"] - 1},
                }
                released_lanes[lane] -= 1
            row = (rows or {}).get(str(entry.get("job_id") or "")) or {}
            cooldown = executed
            job = str(entry.get("job_id") or "")
            if receipts and job in receipts and entry.get("action") == "merge":
                from hive.cp import live_mergetrain

                receipt = receipts[job]
                child = children.get(receipt.get("id")) if isinstance(receipt.get("id"), str) else None
                if live_mergetrain.completed_candidate(entry, row, receipt, child, now):
                    # The only earlier action started a separate job. Its exact result permits
                    # a landing-only attempt; all the other executor gates still run below.
                    entry = {**entry, "_verified_candidate": receipt}
                    cooldown = executed - {job}
            reason = blocking_reason(
                entry,
                loop=loop,
                calls=calls,
                executed=cooldown,
                failed=failed,
                budget=budget,
                used=used,
                row=row,
                sticky_blocks=sticky_blocks,
            )
            reserved = (
                loop == "merge_train" and entry.get("action") == "merge" and inputs.get("standing_approval") is True
            )
            if reason:
                if (
                    reserved
                    and reason == "cooldown"
                    and job not in failed
                    and job not in calls
                    and refresh_receipts
                    and _acknowledged_refresh(entry, row, refresh_receipts.get(job))
                ):
                    # A duplicate observation cannot return the same reservation twice.
                    del refresh_receipts[job]
                    released_lanes[lane] = released_lanes.get(lane, 0) + 1
                if is_observation(entry, reason, loop=loop):
                    out["live_skipped"] += 1
                else:
                    out["live_refused"] += 1
                    # every GATE is itemised: "live_refused: 1" with an empty map
                    # could not say WHY (INBOX 31/36); an observation is not a
                    # gate, so it is counted (live_skipped) and never itemised --
                    # 1470 `action_not_allowed:wait` entries would be the noise
                    # item 36 removed. Only the per-hour DEDUP below stays
                    # limited to the stateful reasons.
                    out["live_refusals"][reason] = out["live_refusals"].get(reason, 0) + 1
                if refusal_already_recorded(entry, reason, recorded_refusals):
                    continue
                if reason in STATEFUL_REFUSALS:
                    recorded_refusals.add(
                        (
                            str(entry.get("job_id") or ""),
                            str(entry.get("rule") or ""),
                            str(entry.get("action") or ""),
                            str(reason),
                        )
                    )
                deferred.append({**dict(entry), "outcome": {**dict(entry.get("outcome") or {}), REFUSAL_KEY: reason}})
                continue
            job_id = str(entry.get("job_id") or "")
            calls.add(job_id)
            handler = live_registry.handler_for(loop, str(entry.get("action") or ""))
            # HCP-17: never wait on the bus inside a write transaction. The tick opened one with
            # ``BEGIN IMMEDIATE`` (``_begin_tick``) and the HTTP admin client waits up to 15 s, so the first call
            # of every live tick used to hold the store's write lock for that long.
            try:
                await release_write_lock(conn)
                from hive.cp.operation_context import dispatch

                async with dispatch(conn, client, loop, entry, row):
                    response = handler(client, entry, row)
                    if inspect.isawaitable(response):
                        response = await response
            except live_registry.Refused as refusal:
                # The handler refused its own entry (INBOX 21): the action never
                # went out, so this is a gate refusal -- no unit spent, no
                # failure cooldown -- and the decision row says why.
                reason = str(refusal) or "refused"
                if reserved:
                    released_lanes[lane] = released_lanes.get(lane, 0) + 1
                out["live_refused"] += 1
                out["live_refusals"][reason] = out["live_refusals"].get(reason, 0) + 1
                deferred.append({**dict(entry), "outcome": {**dict(entry.get("outcome") or {}), REFUSAL_KEY: reason}})
                continue
            except Exception as exc:  # noqa: BLE001 - one failed call never stops the tick
                outcome: dict[str, Any] = {"executed": False, "error": f"{type(exc).__name__}: {exc}"}
                used = int(used or 0) + 1  # the request went out: the unit is spent
                failed.add(job_id)  # and the job starts a failure cooldown
                out["live_failed"] += 1
                LOGGER.warning("live %s for %s failed: %s", entry.get("action"), job_id, outcome["error"])
                if isinstance(exc, live_registry.NotMoved):
                    # the bus answered and said the row was not moved: the answer is the evidence
                    response = exc.response
                    outcome["response"] = response if isinstance(response, Mapping) else {"result": response}
                    outcome["not_moved"] = exc.bucket
                    if exc.bucket == live_registry.NOT_FOUND:
                        outcome["ghost_settled"] = await _settle_ghost(conn, entry, loop=loop, now=now)
                        out["live_ghosts"] += int(outcome["ghost_settled"])
                await _record(conn, entry, loop=loop, mode="dry_run", outcome=outcome, now=now)
                await conn.commit()  # an attempt on record before anything else can roll it back
            else:
                outcome = {
                    "executed": True,
                    "response": response if isinstance(response, Mapping) else {"result": response},
                }
                used = int(used or 0) + 1  # an attempt spends the hour's unit
                out["live_executed"] += 1
                LOGGER.info("live %s for %s: %s", entry.get("action"), job_id, _brief(response))
                await _record(conn, entry, loop=loop, mode="live", outcome=outcome, now=now)
                # the bus has acted: commit the record NOW. The recorder for the
                # observations below rolls the shared connection back when it
                # raises, and a lost live row means no cooldown next tick, so
                # the same job would be requeued twice (review r2, verified).
                await conn.commit()
                # A confirmed branch refresh spent the loop's action budget, but no hourly landing.
                if reserved and _acknowledged_refresh(entry, row, response):
                    released_lanes[lane] = released_lanes.get(lane, 0) + 1
        except Exception as exc:  # noqa: BLE001 - one failed entry never stops the tick
            out["live_failed"] += 1
            LOGGER.warning(
                "live entry %r failed before it could be recorded: %s: %s",
                entry.get("job_id") if isinstance(entry, Mapping) else entry,
                type(exc).__name__,
                exc,
            )
            with contextlib.suppress(Exception):
                # best effort: a failed entry that never reached the table still
                # shows up as not-executed, unless the store itself is gone
                await _record(
                    conn,
                    entry,
                    loop=loop,
                    mode="dry_run",
                    outcome={"executed": False, "error": f"{type(exc).__name__}: {exc}"},
                    now=now,
                )
    observed = await _delegate(
        conn, recorder, deferred, loop=loop, now=now, budget=budget, used=used, window_start=window_start
    )
    # ``_heartbeat`` is what the recorder normally leaves behind; when it was
    # handed this tick's state it does not heartbeat alone, so the budget the
    # tick actually spent is written here, where both halves are known.
    await _heartbeat(conn, loop, used, window_start, now)
    out["actions_in_window"] = used
    out["recorded"] = out["live_executed"] + out["live_failed"] + int(observed.get("recorded") or 0)
    out["new_decisions"] = int(observed.get("new_decisions") or 0)
    # The recorder's verdict, not only the budget's: when the per-tick cap
    # (``runner.MAX_DECISIONS_PER_TICK``) dropped entries this tick, the
    # observations it could not write are as much "not everything fitted" as an
    # exhausted hour, and a log reader must not see a silent truncation. The
    # cap is applied before the recorder counts ``new_decisions``, so it reports
    # the drop under its own ``capped`` key -- NOT inferred from ``recorded <
    # len(deferred)``, which is equally true of an ordinary dedup tick and of a
    # recorder that raised, and would then cry "budget exhausted" every quiet
    # minute.
    #
    # The two causes stay separately readable, which is the whole reason to
    # carry both:
    #   ``capped``            the per-tick cap truncated this tick's entries;
    #   ``budget_exhausted``  NOT everything fitted -- the hour's action budget
    #                         ran out OR the cap truncated. It is the single
    #                         "a drop happened, do not miss it" flag the
    #                         dashboard and the log summary read, so a capped
    #                         tick sets it by design. An operator who needs to
    #                         tell the two apart reads ``capped``: true means
    #                         the tick was truncated, false means the hour.
    out["capped"] = bool(observed.get("capped"))
    out["budget_exhausted"] = bool(observed.get("budget_exhausted")) or out["capped"]
    return out


async def _settle_ghost(conn, entry: Mapping[str, Any], *, loop: str, now: float) -> bool:
    """Settle the entry's lifecycle row as a ghost after a ``not_found`` answer; never fails the record.

    The bus has no row with this id (the same fact the sweep's 404 proves), so
    :func:`hive.cp.ghost_rows.settle_gone_row` closes the lifecycle row once with
    the sweep's marker and the disposition population skips it from the next
    tick. A store error here is logged and the failed call is still recorded:
    the failure cooldown then keeps the row off the bus until the next attempt
    settles it.
    """
    job_id = str(entry.get("job_id") or "")
    evidence = {
        "loop": loop,
        "action": str(entry.get("action") or ""),
        "rule": str(entry.get("rule") or ""),
    }
    try:
        settled = await ghost_rows.settle_gone_row(conn, job_id, now=now, evidence=evidence)
    except Exception as exc:  # noqa: BLE001 - the failed call must still be recorded
        LOGGER.warning("ghost settle for %s failed: %s: %s", job_id, type(exc).__name__, exc)
        return False
    if settled:
        LOGGER.info(
            "lifecycle %s settled as a ghost: the bus has no row for it (%s/%s)", job_id, loop, evidence["action"]
        )
    return bool(settled)


def _brief(response: Any) -> str:
    """One log line per action: the bus answer, bounded."""
    payload = response if isinstance(response, Mapping) else {"result": response}
    try:
        text = json.dumps(payload, sort_keys=True)
    except (TypeError, ValueError):
        text = str(response)
    return text[:200]


async def _record(
    conn,
    entry: Mapping[str, Any],
    *,
    loop: str = LOOP,
    mode: str,
    outcome: Mapping[str, Any],
    now: float,
) -> None:
    """Record one ATTEMPTED disposition decision: ``live`` or an attempted failure.

    Only entries whose call went out reach this (see :func:`execute`); the
    decider's own outcome (evidence, the lane-B reason, ...) is kept, the
    executor's ``executed``/``response``/``error`` is layered on top, and
    ``dry_run`` is derived from the mode so nothing downstream can mistake a
    failed action for one that ran.
    """
    merged = {"dry_run": mode != "live", **dict(entry.get("outcome") or {}), **dict(outcome)}
    # The decision's evidence is the audit trail of a live action: it says WHAT
    # the action was read from (the transient marker, the offending host). It is
    # recorded with the row so a reviewer never has to re-derive it -- and never
    # re-derived it from a row that has since changed (doctor port, 2026-11-08).
    evidence = entry.get("evidence")
    if isinstance(evidence, Mapping) and evidence:
        merged["evidence"] = dict(evidence)
    await _insert_decision(
        conn,
        job_id=entry.get("job_id"),
        loop=loop,
        rule=str(entry.get("rule") or ""),
        action=str(entry.get("action") or ""),
        tier=str(entry.get("tier") or AUTOMATIC),
        mode=mode,
        inputs=entry.get("inputs") or {},
        outcome=merged,
        timestamp=now,
    )
