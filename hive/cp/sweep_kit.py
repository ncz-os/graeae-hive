"""The row-settling sweeps' shared vocabulary (LOOP-ARCHITECTURE-20261110 step 3).

Composable helpers, not a base class. What every row-settling sweep shares is
the vocabulary: one :class:`Decision` schema for the rows a pure ``decide``
answers, typed :class:`Effect` objects (WHAT to do, as data), an
:class:`Executor` protocol (HOW it is carried out), the candidate scan with
per-tick capping and paging, the per-loop action budget with backpressure, the
lane-B refusal, and the persistence tail with its dry_run/live split.

Every rule for acting lives here or in the executor's gates. Effects are never
dispatched from the deciding code: live, the Executor carries them out and the
record of what ran is durable before the next effect runs; dry_run, the effect
is recorded as an observation and nothing is called. The equivalence test for
the sweep migrations that follow is the decision log's replay
(:mod:`hive.cp.decision_log`): the same candidate rows must reproduce the same
per-row effects, exactly.
"""

from __future__ import annotations

import contextlib
import inspect
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, fields
from typing import Any, Protocol, runtime_checkable


# ---------------------------------------------------------------------------
# WHAT: typed effects. Data only -- an Effect never does anything.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Effect:
    """What to do about a row, as data. The doing is the Executor's.

    ``action`` is the execution name a live handler is registered under and
    ``tier`` the approval tier the recorder stores; a sweep overrides either
    where today's vocabulary differs (the dead-letter sweep's
    ``resubmit_dead_letter`` is :class:`Resubmit` with that action).
    """

    KIND = "effect"
    action: str = ""
    tier: str = "automatic"

    @property
    def kind(self) -> str:
        return type(self).KIND

    def as_outcome(self) -> dict[str, Any]:
        """The payload as the recorder stores it (empty values omitted)."""
        out: dict[str, Any] = {"effect": self.kind}
        for spec in fields(self):
            if spec.name in ("action", "tier"):
                continue
            value = getattr(self, spec.name)
            if value not in (None, "", (), [], {}):
                out[spec.name] = value
        return out


@dataclass(frozen=True)
class SubmitReview(Effect):
    """Ask the reviewer fleet for a review of (head, base) on ``route``."""

    KIND = "submit_review"
    action: str = "submit_review"
    route: str = ""
    head: str = ""
    base: str = ""


@dataclass(frozen=True)
class Requeue(Effect):
    """Put a job back on the bus somewhere else."""

    KIND = "requeue"
    action: str = "requeue_elsewhere"
    reason: str = ""
    failed_hosts: tuple[str, ...] = ()
    avoid_models: tuple[str, ...] = ()
    override_max_retries: int | None = None
    override_reason: str = ""


@dataclass(frozen=True)
class Park(Effect):
    """Leave the row where it is, with a reason (an observation, never an action).

    ``evidence`` carries the audit extras an observation names (the review
    child that found nothing, the owner a marker names): recorded beside the
    reason, never guessed at later. Empty evidence is omitted from the
    outcome, so an observation that names nothing records nothing extra.
    """

    KIND = "park"
    action: str = "wait"
    reason: str = ""
    evidence: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Close(Effect):
    """Settle the row, carrying the evidence that justifies it."""

    KIND = "close"
    action: str = "close_with_evidence"
    evidence: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class WriteFields(Effect):
    """CAS-write lifecycle fields: ``updates`` land only where ``expected`` matches."""

    KIND = "write_fields"
    action: str = "write_fields"
    updates: Mapping[str, Any] = field(default_factory=dict)
    expected: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Resubmit(Effect):
    """Put a dead-lettered row back on the bus."""

    KIND = "resubmit"
    action: str = "resubmit"
    reason: str = ""


@dataclass(frozen=True)
class Escalate(Effect):
    """Ask a human."""

    KIND = "escalate"
    action: str = "ask_human"
    tier: str = "needs_approval"
    question: str = ""


# ---------------------------------------------------------------------------
# One decision schema for every row a sweep answers.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Decision:
    """The rows a sweep answers, one schema for every loop.

    ``row`` is the candidate the decide answered (the decision log snapshots
    it beside the entry), ``inputs`` the evidence that justified the choice and
    ``effect`` the typed payload (WHAT). The Executor receives this whole
    object. ``action`` is the entry's action and must match
    ``effect.action``: one execution name per decision.
    """

    loop: str
    rule: str
    action: str
    row: Mapping[str, Any] = field(default_factory=dict)
    inputs: Mapping[str, Any] = field(default_factory=dict)
    effect: Effect = field(default_factory=Effect)
    evidence: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.action != self.effect.action:
            raise ValueError(f"action {self.action!r} != effect.action {self.effect.action!r}")

    @property
    def job_id(self) -> str:
        return str(self.row.get("job_id") or self.row.get("id") or "")

    def as_entry(self) -> dict[str, Any]:
        """The entry every recorder knows (``runner.record_decisions``' shape).

        ``evidence`` is the decision's own audit read (the protection handler
        reads it at the entry's top level); it rides the entry only when the
        decision carries one, so entries that name nothing gain no key.
        """
        entry: dict[str, Any] = {
            "job_id": self.job_id or None,
            "rule": self.rule,
            "action": self.action,
            "tier": self.effect.tier,
            "inputs": dict(self.inputs),
            "outcome": self.effect.as_outcome(),
        }
        if self.evidence:
            entry["evidence"] = dict(self.evidence)
        return entry


def explained_entry(
    job_id: str | None, rule: str, reason: str, *, loop: str, action: str = "decided", **evidence: Any
) -> dict[str, Any]:
    """One parked observation's entry -- the explained rows' single shape.

    Every sweep settles rows it will not act on with the same record: the row,
    the rule that named it, the reason, and whatever audit extras the rule
    learned (``Park.evidence``). This is that record's one constructor
    (22:26Z item 5 -- the per-sweep ``_explained_entry`` copies are gone).
    """
    return Decision(
        loop=loop,
        rule=rule,
        action=action,
        row={"job_id": job_id},
        inputs={"reason": reason},
        effect=Park(action=action, reason=reason, evidence=dict(evidence)),
    ).as_entry()


# ---------------------------------------------------------------------------
# The candidate scan and the per-loop action budget.
# ---------------------------------------------------------------------------


def candidates(
    rows: Iterable[Mapping[str, Any]] | None,
    predicate: Callable[[Mapping[str, Any]], bool] | None = None,
    *,
    cap: int | None = None,
    page: int = 0,
) -> list[Mapping[str, Any]]:
    """The candidate scan: matching rows, capped per tick, paged across ticks.

    ``cap`` is the sweep's per-tick maximum (``None`` reads the whole queue,
    today's dead-letter sweep; ``0`` acts on nothing). ``page`` walks a
    backlog across ticks so the first rows cannot win every tick while the
    tail starves.
    """
    matched = [row for row in rows or () if predicate is None or predicate(row)]
    if cap is None:
        return matched
    cap = max(int(cap), 0)
    start = max(int(page), 0) * cap
    return matched[start : start + cap]


@dataclass(frozen=True)
class Budget:
    """A per-loop action budget with backpressure: stop this tick, resume next.

    Observations pass free -- the budget is for actions. A decision the window
    cannot pay for is not dropped and not guessed at: it waits for the next
    window, and the report says so, exactly as ``record_decisions`` reports a
    capped tick (``budget_exhausted``).
    """

    loop: str
    per_hour: int
    used: int = 0

    @property
    def remaining(self) -> int:
        return max(int(self.per_hour) - int(self.used), 0)

    def admit(self, decisions: Sequence[Decision]) -> tuple[list[Decision], bool]:
        """``(admitted, backpressure)`` -- actions stop at the window's end."""
        # imported on use: the runner imports the sweeps this kit serves
        from hive.cp.runner import is_action

        admitted: list[Decision] = []
        remaining = self.remaining
        pressure = False
        for decision in decisions:
            if is_action(decision.action):
                if remaining <= 0:
                    pressure = True
                    continue
                remaining -= 1
            admitted.append(decision)
        return admitted, pressure


# ---------------------------------------------------------------------------
# The lane-B refusal -- one definition, executor and handler both call it.
# ---------------------------------------------------------------------------


def guard_lane_b(row: Any, inputs: Mapping[str, Any] | None = None) -> str:
    """The lane-B refusal: ``LANE_B_REASON`` when no live action may run, else ``""``.

    One definition. The owner's repositories (and anything the environment
    adds) are excluded whatever the configuration says -- ``bus_client``'s
    whole-token read of repo, branch, project and delivery preamble -- plus
    the refusal flags a decision can carry in its inputs. Row and decision
    cannot disagree: both answer ``LANE_B_REASON``.
    """
    from hive.cp import bus_client

    if isinstance(inputs, Mapping):
        if any(inputs.get(name) for name in ("mode_override", bus_client.LANE_B_REASON, "lane_b_excluded")):
            return bus_client.LANE_B_REASON
    return bus_client.exclusion_reason(row if isinstance(row, Mapping) else {})


# ---------------------------------------------------------------------------
# HOW: the Executor protocol and the bus path today.
# ---------------------------------------------------------------------------


@runtime_checkable
class Executor(Protocol):
    """HOW an effect is carried out. The deciding never calls the bus."""

    async def execute(self, decision: Decision) -> Mapping[str, Any]:
        """Carry the effect out and answer with the outcome to record."""
        ...  # pragma: no cover - protocol


class BusExecutor:
    """The bus path today: each effect runs its registered ``(loop, action)`` handler.

    The handler contract is ``hive/cp/live_registry.py``'s --
    ``(client, entry, row) -> outcome``, sync or awaitable. The handlers ARE
    the bus API and the guarded reclassify/submit_job calls the doctor
    builders assemble. A handler that refuses its own entry raises
    ``live_registry.Refused`` (the action never went out); :func:`record`
    catches it. An ``EngineExecutor`` later sends the effect to the review,
    verify and merge engines and records their signed envelope as the outcome
    instead.
    """

    def __init__(self, client: Any, handlers: Mapping[tuple[str, str], Callable[..., Any]]) -> None:
        self.client = client
        self.handlers = dict(handlers or {})

    async def execute(self, decision: Decision) -> dict[str, Any]:
        handler = self.handlers.get((decision.loop, decision.action))
        if handler is None:
            raise LookupError(f"no handler for {decision.loop}/{decision.action}")
        out = handler(self.client, decision.as_entry(), decision.row)
        if inspect.isawaitable(out):
            out = await out
        return dict(out or {})


# ---------------------------------------------------------------------------
# Persistence and the dry_run/live split.
# ---------------------------------------------------------------------------


async def _executed_keys(conn, loop: str, since: float) -> set[tuple[Any, ...]]:
    """The decision keys this loop EXECUTED inside the window.

    Only ``mode='live'`` rows count (``live_executor``'s cooldown rule): a
    failed call leaves an ``executed: false`` observation and the next tick
    retries it, while an answer that went out is never repeated.
    """
    from hive.cp import runner

    cursor = await conn.execute(
        "SELECT job_id, rule, action, inputs_json FROM decisions "
        "WHERE loop = ? AND created_at >= ? AND mode = 'live'",
        (loop, float(since)),
    )
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    return {runner._decision_key(row[0], row[1], row[2], row[3]) for row in rows or ()}


async def _record_attempt(conn, entry: Mapping[str, Any], *, loop: str, mode: str, outcome: Mapping[str, Any], now: float) -> None:
    """Record one ATTEMPTED decision and make it durable before the next runs.

    The decider's own outcome (the effect payload, the evidence) is kept and
    the executor's ``executed``/``response``/``error`` is layered on top;
    ``dry_run`` is derived from the mode so nothing downstream can mistake a
    failed action for one that ran. The commit is part of the rule: the bus
    has acted, so a later rollback or crash must never lose this row -- it is
    the next tick's cooldown.
    """
    from hive.cp import loops

    merged = {"dry_run": mode != "live", **dict(entry.get("outcome") or {}), **dict(outcome or {})}
    await loops._insert_decision(
        conn,
        job_id=entry.get("job_id"),
        loop=loop,
        rule=str(entry.get("rule") or ""),
        action=str(entry.get("action") or ""),
        tier=str(entry.get("tier") or "automatic"),
        mode=mode,
        inputs=entry.get("inputs") or {},
        outcome=merged,
        timestamp=now,
    )
    await conn.commit()


async def record(
    conn: Any,
    decisions: Sequence[Decision],
    *,
    now: float,
    executor: Executor | None = None,
    dry_run: bool = True,
    budget: int | None = None,
    used: int | None = None,
) -> dict[str, Any]:
    """Persistence and the dry_run/live split: dry_run records, live executes.

    dry_run: every effect is recorded as an observation through the dry-run
    recorder (``runner.record_decisions``) and nothing is called. live: an
    ATTEMPT is made only for an action the window can pay for -- a lane-B row
    is refused before any call, an observation (``wait`` and friends) is
    recorded and never executed, an answer standing in the window is never
    re-executed, and a failed call is retried next tick -- and what ran
    (executed or failed) is recorded and committed BEFORE the next effect
    runs (``live_executor``'s rule: the bus has acted, the record is durable
    now). An executed call and a failed call each spend a unit; a refused or
    observation entry spends nothing and never crowds the next legitimate
    action out.

    Observations and refusals go through the dry-run recorder, so dedupe and
    the per-tick cap cannot drift between the two paths; its failure never
    aborts. One record call is one loop's decisions: a death loses
    bookkeeping, never the record of an action the bus already took. An OFF
    loop executes nothing and records everything, even when the caller asks
    live.
    """
    # imported on use: the runner imports the sweeps this kit serves
    from hive.cp import live_registry, loops, runner
    from hive.cp.live_executor import REFUSAL_KEY, release_write_lock

    rows = list(decisions or ())
    if not rows:
        return {
            "mode": "dry_run",
            "recorded": 0,
            "executed": 0,
            "failed": 0,
            "refused": 0,
            "capped": False,
            "budget_exhausted": False,
            "actions_in_window": 0,
        }
    loop = rows[0].loop
    if any(decision.loop != loop for decision in rows):
        raise ValueError("one record call is one loop's decisions")
    live = bool(executor is not None and not dry_run)
    window_start: float | None = None
    remaining = 0
    recent: set[tuple[Any, ...]] = set()
    if live:
        mode, budget, used, window_start = await loops._begin_tick(conn, loop, now)
        live = mode == "live"
        remaining = max(int(budget or 0) - int(used or 0), 0)
        if live:
            recent = await _executed_keys(conn, loop, float(now) - runner.DECISION_DEDUP_WINDOW_S)
    attempts = 0
    deferred: list[dict[str, Any]] = []
    executed = failed = refused = 0
    capped = budget_dropped = 0
    for decision in rows:
        entry = decision.as_entry()
        try:
            reason = guard_lane_b(decision.row, decision.inputs)
            if reason:
                entry["mode_override"] = reason  # a refusal is an observation, never an action
                refused += 1
                deferred.append(entry)
                continue
            if not live:
                deferred.append(entry)
                continue
            if not runner.is_action(decision.action):
                deferred.append(entry)  # an observation is recorded, never executed
                continue
            # the durable key: an answer standing in the window is never re-executed
            key = runner._decision_key(decision.job_id or None, decision.rule, decision.action, decision.inputs)
            if key in recent:
                continue
            if len(deferred) + attempts >= runner.MAX_DECISIONS_PER_TICK:
                capped += 1  # the per-tick cap: the rest wait for the next tick
                continue
            if remaining <= 0:
                budget_dropped += 1  # backpressure: the rest wait for the next window
                continue
            recent.add(key)
            # HCP-17: never wait on the bus inside a write transaction
            try:
                await release_write_lock(conn)
                from hive.cp.operation_context import dispatch

                async with dispatch(conn, getattr(executor, "client", None), loop, entry, decision.row):
                    outcome = dict(await executor.execute(decision) or {})
                outcome.setdefault("executed", True)
            except live_registry.Refused as refusal:
                # the handler refused its own entry (the action never went out):
                # no unit spent, no failure cooldown, and the row says why
                reason = str(refusal) or "refused"
                refused += 1
                deferred.append({**entry, "outcome": {**(entry.get("outcome") or {}), REFUSAL_KEY: reason}})
                continue
            except Exception as exc:  # noqa: BLE001 - one failed call never stops the batch
                remaining -= 1  # the request went out: the unit is spent
                attempts += 1
                failed += 1
                await _record_attempt(
                    conn,
                    entry,
                    loop=loop,
                    mode="dry_run",
                    outcome={"executed": False, "error": f"{type(exc).__name__}: {exc}"},
                    now=now,
                )
                continue
            remaining -= 1
            attempts += 1
            executed += 1
            await _record_attempt(conn, entry, loop=loop, mode="live", outcome=outcome, now=now)
        except Exception as exc:  # noqa: BLE001 - one failed entry never stops the tick
            failed += 1
            with contextlib.suppress(Exception):
                # best effort: a failed entry that never reached the table still
                # shows up as not-executed, unless the store itself is gone
                await _record_attempt(
                    conn,
                    entry,
                    loop=loop,
                    mode="dry_run",
                    outcome={"executed": False, "error": f"{type(exc).__name__}: {exc}"},
                    now=now,
                )
    observed: dict[str, Any] = {}
    if deferred:
        try:
            observed = dict(
                await runner.record_decisions(
                    conn,
                    loop,
                    deferred,
                    now=now,
                    budget=budget,
                    used=(int(used or 0) + attempts) if live else used,
                    window_start=window_start if live else None,
                )
                or {}
            )
        except Exception as exc:  # noqa: BLE001 - an observation never stops the tick
            with contextlib.suppress(Exception):
                await conn.rollback()
            observed = {"error": f"{type(exc).__name__}: {exc}"}
    if live:
        # the hour counts ATTEMPTED actions: the final word on the window is
        # this heartbeat, so a refused or observation entry spends nothing and
        # never crowds the next legitimate action out
        await loops._heartbeat(
            conn,
            loop,
            int(used or 0) + attempts,
            window_start if window_start is not None else now,
            now,
        )
    await conn.commit()
    return {
        "mode": "live" if live else observed.get("mode", "dry_run"),
        "recorded": executed + failed + int(observed.get("recorded") or 0),
        "new_decisions": int(observed.get("new_decisions") or 0),
        # ``capped``: the per-tick cap dropped entries; ``budget_exhausted`` is
        # the single "a drop happened, do not miss it" flag (the cap sets it
        # too), exactly as live_executor.execute reports a truncation
        "capped": bool(observed.get("capped")) or capped > 0,
        "budget_exhausted": bool(observed.get("budget_exhausted")) or capped > 0 or budget_dropped > 0,
        "actions_in_window": (int(used or 0) + attempts) if live else int(observed.get("actions_in_window") or 0),
        "executed": executed,
        "failed": failed,
        "refused": refused,
    }
