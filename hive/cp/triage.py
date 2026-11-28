"""The triage settle as a control-plane loop (operator 2026-11-10 06:07Z).

Port 6 of ``docs/control-plane/DOCTOR-RETIREMENT.md``'s order: row 35 of the
inventory -- ``process_triage_job`` / ``execute_sop_decision`` / the LLM
residue triage. The doctor's job loop claimed a triage (or doctor-eligible)
job, ran its decision cascade and patched the job's terminal status; nothing
in the loop path did any of that, so a triage job the doctor never claimed --
and every classification the cascade owns (the decline table, the v2 rules,
the known-signature map, the unknown-signature policy, and the ONE bounded
LLM question at the bottom) -- ran nowhere.

The decision core is NOT reimplemented here: every job is settled by
:func:`hive.workers.doctor.process_triage_job` (the doctor's own shared
cascade, single source of the outcomes and the job's writes -- the same
sharing :mod:`hive.cp.continuation_sweep` gives
``doctor_remediation.continue_one``), and ``execute_sop_decision`` is that
cascade's own ``doctor:execute`` branch. What this module adds is the runner
integration the doctor's job loop used to do:

* :func:`wire` -- the doctor's job-loop collaborators (the cascade itself, the
  status PATCH, the ``doctor.triage`` event, the read-only pre-plan facts);
* :func:`decisions_for` -- the pure kit-shaped decide: one
  :class:`sweep_kit.Decision` per candidate job carrying the read-only
  pre-plan (base kind, failure count, the loop-detect counter, the DLQ
  protection read) and this sweep's execute cap, every other row explained
  instead, and the accounting the summary entry proves with the
  ``unexplained == []`` read (22:26Z item 4, sweep 4 -- the sweep is ON
  ``hive/cp/sweep_kit.py``);
* :func:`decide` -- the I/O wrapper around it: the queued listing read, the
  collaborator wiring and the pre-plan build the :class:`Facts` whose answers
  :func:`decisions_for` decides from. The cascade's model stage is
  deliberately NOT run here: a decide that called the model would double the
  cost and the decide must stay read-only;
* :func:`process_triage` -- the live handler: the cascade runs live on the
  row's CURRENT shape (never trusted from the entry's pre-plan), then the
  job-loop's own status step patches the job exactly as the doctor's loop
  patched it (released rows are left alone -- the action already requeued
  them; everything else lands done/failed/needs-review).

Safety rules pinned here, the same two the other ports hold:

* **lane B is double-guarded** -- the handler refuses lane-B rows on its own
  entry, no matter who calls it;
* **the kill switch only restricts** -- ``HIVE_CP_TRIAGE=off`` silences the
  loop (the decide answers with a reason and no entries), ``dry_run`` refuses
  every live action, ``live`` is a passthrough.

Bounded like the doctor's loop was: the doctor processed ONE job per
iteration, so this loop carries a per-sweep execute cap
(``HIVE_CP_TRIAGE_MAX_PER_SWEEP``, default 10) that rides the entry and is
replayed fail closed -- an entry without execute authority runs nothing. The
cascade's own bounds (the loop-detect counter, the per-signature retry
ceiling, the bounded LLM question with its quote gate) stay inside the core
exactly as they were.
"""

from __future__ import annotations

import functools
import logging
import os
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from hive.cp import bus_client, live_registry, sweep_kit

LOGGER = logging.getLogger("hive.cp.triage")

LOOP = "triage"
MODE_ENV = "HIVE_CP_TRIAGE"
#: The candidates the bus would dispatch to the doctor: triage wrappers and
#: doctor-eligible failures; the tick's newest-500 window cannot carry the
#: queued ones that aged out of it.
LISTING_PATH = "/v1/jobs?status=queued&limit=1000"

RULE_TRIAGE = "triage"
#: This loop's observation rules; their action is a NON-action the recorder
#: always keeps (:data:`ACTION_EXPLAINED`), never a live call.
RULE_SUMMARY = "triage:summary"
RULE_MALFORMED = "triage:malformed"
RULE_LANE_B = "triage:lane_b"
RULE_ERROR = "triage:error"
RULE_WAIT = "triage:wait"
ACTION_EXPLAINED = "decided"

ACT_PROCESS_TRIAGE = "process_triage"


def _env_int(name: str, default: int) -> int:
    """One safe parse (review 2026-11-10): a bad env value must not kill the import.

    The runner imports this module unconditionally, so an int() at import time
    is a control-plane outage, not a triage-only one.
    """
    try:
        value = int(str(os.environ.get(name) or "").strip())
    except (TypeError, ValueError):
        return default
    return value if value >= 1 else default


def _oldest_first_key(row: Mapping[str, Any]) -> tuple[float, str]:
    """(when, id) with ONE numeric type: the listing mixes ISO strings and epochs.

    Missing timestamps keep the old shape's ``0`` answer (they sort first); a
    timestamp this cannot parse sorts last instead of crashing the sweep.
    """
    value = row.get("ended_at") or row.get("last_update_at") or row.get("started_at") or 0
    try:
        return (float(value), str(row.get("id") or ""))
    except (TypeError, ValueError):
        return (float("inf"), str(row.get("id") or ""))


#: How many jobs one sweep may settle (the doctor's loop ran ONE job per
#: iteration; the tick sees a whole window). Rides the entry, fail closed.
MAX_PER_SWEEP = _env_int("HIVE_CP_TRIAGE_MAX_PER_SWEEP", 10)

_FAIL_COUNT = re.compile(r"(\d+)\s+fail", re.IGNORECASE)


def forced_mode(environ: Mapping[str, str] | None = None) -> str | None:
    """The env-forced mode (``off``/``dry_run``/``live``) or ``None``.

    The env switch may only RESTRICT: ``off`` silences the loop, ``dry_run``
    refuses every live action, ``live`` is a passthrough -- the loop's own
    ``loop_control`` mode stays the authority on what runs.
    """
    env = os.environ if environ is None else environ
    raw = str(env.get(MODE_ENV) or "").strip().lower()
    return raw if raw in {"off", "dry_run", "live"} else None


def candidate(row: Mapping[str, Any]) -> bool:
    """A job the doctor's job loop would have claimed and settled.

    The bus dispatches on the agent's kinds: an explicit ``triage:<base>``
    wrapper, a ``doctor:execute`` decision envelope, or any job whose
    ``eligible_kinds`` lists ``doctor`` ("ALL FAILS ARE DOCTOR ELIGIBLE").
    Only unprocessed jobs count: a released/done/failed/needs-review row is
    already settled and the next decide answers for the CURRENT row.
    """
    kind = str(row.get("kind") or "")
    status = str(row.get("status") or "")
    if status not in ("queued", "running"):
        return False
    if kind.startswith("triage:") or kind == "doctor:execute":
        return True
    return "doctor" in [str(k) for k in (row.get("eligible_kinds") or [])]


def wire(*, now: float | None = None) -> dict[str, Any]:
    """The doctor's job-loop collaborators (moved, never changed).

    Every callable is the doctor's own: a job this loop settles is processed
    byte-identically to one the doctor's loop processed, cascade and
    idempotency counters included. ``state`` needs the durable store;
    :func:`run` and the handler refuse without it before this is called.
    """
    from hive.core import doctor_core

    return {
        "process": doctor_core.process_triage_job,
        "patch": doctor_core.patch_job,
        "publish": doctor_core.broadcast_message,
        "protected": doctor_core.dlq_protected,
        "loop_history": doctor_core.loop_attempts,
        "state": doctor_core.STATE,
        "now": now,
    }


def _job_id(row: Mapping[str, Any]) -> str:
    # A tick-window / lifecycle-shaped row carries job_id, a bus listing row carries id: without the fallback every
    # window row read as "no id" and the loop recorded ~19k triage:malformed parks per tick and settled nothing.
    return str(row.get("id") or row.get("job_id") or "").strip()


def _preplan(row: Mapping[str, Any], kw: Mapping[str, Any], *, now: float) -> dict[str, Any]:
    """The read-only facts a review reads before the cascade runs (no writes).

    The cascade's later stages (the known-signature dispatches, the
    unknown-signature policy, the bounded LLM question) decide AND act inside
    the core; they are live-only by design, so the plan names only what is
    readable without side effects: the base kind, the failure count the
    description carries, the loop-detect counter (durable), and whether the
    DLQ guard protects the row.
    """
    from hive.core import doctor_core

    kind = str(row.get("kind") or "")
    desc = str(row.get("description") or "") or ""
    base_kind = kind[len("triage:") :] if kind.startswith("triage:") else doctor_core.strip_kind_tag(kind)
    match = _FAIL_COUNT.search(desc)
    try:
        history = list(kw["loop_history"](_job_id(row), at=float(now)) or ())
    except Exception as exc:  # noqa: BLE001 -- an unreadable counter is "no history"
        LOGGER.warning("triage: loop history unreadable for %s: %s", _job_id(row)[:12], exc)
        history = []
    try:
        protected = bool(kw["protected"](dict(row)))
    except Exception as exc:  # noqa: BLE001 -- an unreadable guard is "not protected"
        LOGGER.warning("triage: dlq guard unreadable for %s: %s", _job_id(row)[:12], exc)
        protected = False
    return {
        "base_kind": base_kind,
        "failure_count": int(match.group(1)) if match else 0,
        "loop_attempts": len(history),
        "would_escalate": protected or len(history) >= int(getattr(doctor_core, "LOOP_ESCALATE_THRESHOLD", 3)),
        "protected": protected,
    }


@dataclass(frozen=True)
class Facts:
    """The per-row facts a decision needs that deciding cannot learn alone.

    ``preplan(row)`` answers the read-only pre-plan exactly as the sweep's
    per-row read does. With its answers fixed, the decision per row is a pure
    function of the rows -- exactly what the decision-log replay reproduces
    (22:26Z item 4, sweep 4).
    """

    preplan: Callable[[Mapping[str, Any]], Mapping[str, Any]]
    now: float = 0.0
    cap: int = 0


def _park_decision(job_id: str | None, rule: str, reason: str, **evidence: Any) -> sweep_kit.Decision:
    """An explanation: the row is left where it is, with the reason (``Park``)."""
    effect = sweep_kit.Park(action=ACTION_EXPLAINED, reason=reason, evidence=dict(evidence))
    return sweep_kit.Decision(
        loop=LOOP,
        rule=rule,
        action=effect.action,
        row={"job_id": job_id},
        inputs={"reason": reason},
        effect=effect,
    )


def _apply_decision(
    job: Mapping[str, Any], *, plan: Mapping[str, Any], allow_execute: bool
) -> sweep_kit.Decision:
    """One settle request: the read-only pre-plan rides the entry a review reads.

    ``allow_execute`` is the cap the plan was made under (this sweep's
    ``MAX_PER_SWEEP``): the handler replays it, so a row whose plan showed no
    execute slot is never settled -- the bound is PER PLAN, and a retried entry
    replays its own recorded boolean (review 2026-11-10: the docstring claimed
    a cross-entry bound the boolean cannot give). An entry that carries no cap
    runs nothing (fail closed). The typed effect is the WHAT of this row's
    answer -- ``Close``: the settle request, carrying the pre-plan's facts as
    the evidence that justifies it (the entry's old outcome payload,
    preserved) -- never the doing.
    """
    effect = sweep_kit.Close(
        action=ACT_PROCESS_TRIAGE,
        evidence={
            "base_kind": plan.get("base_kind"),
            "failure_count": plan.get("failure_count"),
            "loop_attempts": plan.get("loop_attempts"),
            "would_escalate": plan.get("would_escalate"),
        },
    )
    return sweep_kit.Decision(
        loop=LOOP,
        rule=RULE_TRIAGE,
        action=effect.action,
        row=dict(job),
        inputs={"plan": dict(plan), "allow_execute": bool(allow_execute)},
        effect=effect,
    )


def _candidates(rows: Sequence[Mapping[str, Any]], listing: Sequence[Mapping[str, Any]]) -> list[dict]:
    """The settle's queue: the queued listing merged with the tick's window.

    The window alone cannot carry an old stuck triage row (the whole point is
    the job the doctor never claimed), and the listing alone misses rows the
    tick has fresher. Window rows win a duplicate id.
    """
    merged: dict[str, dict] = {}
    noid: list[dict] = []
    for source in (rows, listing):
        for row in source or ():
            if not isinstance(row, Mapping):
                continue
            jid = _job_id(row)
            if not jid:
                noid.append(dict(row))
            elif jid not in merged:
                merged[jid] = dict(row)
    queue = [*noid, *(r for r in merged.values() if candidate(r))]
    queue.sort(key=_oldest_first_key)
    return queue


def decisions_for(
    queue: Sequence[Mapping[str, Any]],
    facts: Facts,
) -> tuple[list[sweep_kit.Decision], dict[str, Any]]:
    """The kit-shaped decide: one typed :class:`sweep_kit.Decision` per row.

    Pure (22:26Z item 4 -- the sweep is ON ``hive/cp/sweep_kit.py``): the seam
    a row's answer needs (the read-only pre-plan) is injected in ``facts``;
    with its answers fixed the decision set is a deterministic function of the
    rows -- exactly what the decision-log replay reproduces. The typed effect
    is the WHAT -- ``Close`` for the settle request (the pre-plan's facts,
    carried as the evidence that justifies it), ``Park`` for every
    explanation -- never the doing. The entries' ``inputs`` keep their exact
    identity (the live handler reads them and the recorder dedupes on them).
    """
    summary: dict[str, Any] = {
        "scanned": len(queue),
        "acted": 0,
        "explained": 0,
        "malformed": 0,
        "errors": 0,
    }
    decisions: list[sweep_kit.Decision] = []
    used = 0
    handled: set[str] = set()
    left: set[str] = set()

    for row in queue:
        jid = _job_id(row)
        if not jid:
            summary["malformed"] += 1
            summary["explained"] += 1
            decisions.append(_park_decision(None, RULE_MALFORMED, "candidate row has no id"))
            continue
        if jid in handled:
            continue
        handled.add(jid)
        if bus_client.exclusion_reason(row):
            # the handler refuses these; say so here instead of recording an
            # entry that can only be refused (closure's rule)
            summary["explained"] += 1
            left.add(jid)
            decisions.append(_park_decision(jid, RULE_LANE_B, "lane-B row: the lane-B session owns it"))
            continue
        try:
            plan = facts.preplan(row)
        except Exception as exc:  # noqa: BLE001 - one row must not stop the sweep
            summary["errors"] += 1
            summary["explained"] += 1
            left.add(jid)
            decisions.append(
                _park_decision(jid, RULE_ERROR, f"pre-plan raised {type(exc).__name__}", error=str(exc)[:300])
            )
            LOGGER.warning("triage: pre-plan %s raised %s: %s", jid[:12], type(exc).__name__, exc)
            continue
        left.add(jid)
        allow_execute = used < facts.cap
        if allow_execute:
            used += 1
            summary["acted"] += 1
        else:
            # the summary counts what the sweep WILL do (author_gap, review
            # 2026-11-10): a capped entry executes nothing (the handler refuses
            # it), so it is explained, not acted
            summary["explained"] += 1
        decisions.append(_apply_decision(row, plan=plan, allow_execute=allow_execute))

    summary["unexplained"] = sorted(j for j in handled if j and j not in left)
    return decisions, summary


async def decide(
    conn: Any,
    rows: Sequence[Mapping[str, Any]],
    *,
    now: float,
    get: Any = None,
    **_kwargs: Any,
) -> tuple[list[dict], str | None]:
    """One whole-backlog settle: ``(entries, skip_reason)``.

    Every scanned row leaves as a ``process_triage`` entry (its read-only
    pre-plan attached) or an explanation entry, and the summary entry carries
    the accounting and the ``unexplained == []`` proof. The caller (the runner
    tick) records the entries -- dry-run as observations, live through this
    loop's registered handler -- so this function never writes to the bus and
    never runs the cascade: the model stage is live-only. This is the I/O
    wrapper: the listing read, the collaborator wiring and the pre-plan build
    the :class:`Facts` whose answers :func:`decisions_for` decides from
    (22:26Z item 4, sweep 4).

    ``get(path)`` answers a bus GET (``None`` for a 404, an exception for a
    failed read): the queued listing the tick's newest-500 window cannot
    carry. Without it (tests) the queue is exactly what ``rows`` holds.
    """
    forced = forced_mode()
    if forced == "off":
        return [], f"kill switch {MODE_ENV}=off: the {LOOP} loop is silent"
    from hive.core import doctor_core

    if not doctor_core.STATE.loaded_ok or not doctor_core.STATE.persist_ok:
        # Every guard on this path is a durable record; without the store the
        # plan itself is not trustworthy (dry run or not).
        return [], "triage refused: durable state unavailable" + doctor_core.state_cause()

    listing: list[dict] = []
    listing_error = ""
    if get is not None:
        try:
            payload = get(LISTING_PATH)
            if isinstance(payload, Mapping):
                listing = [dict(r) for r in payload.get("jobs") or () if isinstance(r, Mapping)]
            elif payload is not None:
                listing_error = f"{LISTING_PATH} did not answer a {{'jobs': [...]}} object"
        except Exception as exc:  # noqa: BLE001 - a failed read costs only the listing
            listing_error = f"{type(exc).__name__}: {exc}"
            LOGGER.warning("triage: queued listing failed: %s", listing_error)

    kw = wire(now=float(now))
    queue = _candidates(rows, listing)

    def preplan(row: Mapping[str, Any]) -> Mapping[str, Any]:
        return _preplan(row, kw, now=float(now))

    facts = Facts(preplan=preplan, now=float(now), cap=MAX_PER_SWEEP)
    decisions, summary = decisions_for(queue, facts)
    entries = [d.as_entry() for d in decisions]
    if listing_error:
        summary["listing_error"] = listing_error
    # The rollup's counts are in INPUTS as well as the outcome: a loop-level
    # decision's identity is (rule, action, inputs), so a changed count must
    # record a new observation instead of being deduped away.
    counts = {key: summary[key] for key in ("scanned", "acted", "explained", "malformed", "errors")}
    entries.append(
        {
            "job_id": None,
            "rule": RULE_SUMMARY,
            "action": ACTION_EXPLAINED,
            "tier": "automatic",
            "inputs": {"kill_switch": forced, "cap": facts.cap, **counts},
            "outcome": {
                "kill_switch": forced,
                "cap": facts.cap,
                **summary,
            },
        }
    )
    return entries, None


# ---------------------------------------------------------------------------
# Live execution: one job's settle, behind the kill switch and the guards.
# ---------------------------------------------------------------------------


def _guarded(handler: Any) -> Any:
    """Wrap a live handler so the env kill switch can refuse it."""

    @functools.wraps(handler)
    def wrapper(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
        forced = forced_mode()
        if forced is not None and forced != "live":
            raise live_registry.Refused(f"kill_switch:{forced}")
        return handler(client, entry, row)

    return wrapper


def _require_row(entry: Mapping[str, Any], row: Mapping[str, Any]) -> str:
    """The row a handler may settle, or a refusal (a handler is safe on its own)."""
    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    row = row if isinstance(row, Mapping) else {}
    if row.get("lane_b_excluded") is True or bus_client.exclusion_reason(row):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if not candidate(row):
        # already settled, not a triage/doctor-eligible row, or no longer
        # unprocessed: the settle is moot and the next decide answers for the
        # CURRENT row.
        raise live_registry.Refused("not_a_candidate")
    return job_id


@_guarded
def process_triage(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """Settle this job live: the shared cascade, then the job-loop's status step.

    ``doctor.process_triage_job`` is re-run on the row's CURRENT shape (never
    trusted from the entry's pre-plan): a row that moved since the decision is
    classified differently, which is exactly right -- the outcome this returns
    is the settle that HAPPENED. The cap the plan was made under rides the
    entry (``allow_execute``) and is replayed verbatim: an entry without
    execute authority runs nothing (fail closed). The durable store is checked
    here too: this handler RELEASES jobs back to the queue, and every guard on
    it is a durable record -- the same refusal :func:`decide` enforces. The
    status PATCH is the doctor's job loop's own contract: a released row is
    left alone (the action already requeued it), everything else lands
    done/failed/needs-review exactly as the doctor patched it.
    """
    from hive.core import doctor_core

    if not doctor_core.STATE.loaded_ok or not doctor_core.STATE.persist_ok:
        raise live_registry.Refused("durable_state_unavailable")
    # the runner's ``row`` is the tick's lifecycle row (no bus fields): the
    # cascade runs on the bus's CURRENT row for the entry's job id
    row = live_registry.bus_row_for(entry, row, doctor_core.chain_job)
    job_id = _require_row(entry, row)
    inputs = entry.get("inputs") if isinstance(entry, Mapping) else None
    inputs = inputs if isinstance(inputs, Mapping) else {}
    if not bool(inputs.get("allow_execute", False)):
        # fail closed: the entry's plan showed no execute slot for this sweep
        raise live_registry.Refused("capped")
    kw = wire()
    result = kw["process"](row)
    result = result if isinstance(result, Mapping) else {}
    if result.get("released_to_queue"):
        status = "released"  # the action patched it to queued; never overwrite
    elif result.get("needs_review"):
        status = "needs-review"
        kw["patch"](job_id, status, dict(result))
    else:
        status = "done" if result.get("exit_code", 1) == 0 else "failed"
        kw["patch"](job_id, status, dict(result))
    try:
        kw["publish"](
            "doctor.triage",
            {
                "job_id": job_id,
                "kind": str(row.get("kind") or ""),
                "stage": "complete",
                "status": status,
                "action_type": (result.get("action") or {}).get("action_type"),
                "summary": str(result.get("stdout") or "")[:240],
            },
        )
    except Exception as exc:  # noqa: BLE001 -- a lost event is only a lost notice
        LOGGER.warning("triage: publish failed for %s: %s", job_id[:12], exc)
    return {
        "executed": True,
        "status": status,
        "exit_code": result.get("exit_code"),
        "action_type": (result.get("action") or {}).get("action_type"),
        "stdout": str(result.get("stdout") or "")[:300],
        "pre_plan": dict(inputs.get("plan") or {}),
    }


def run(job: Mapping[str, Any], *, now: float | None = None) -> dict:
    """One job's settle through the loop's own guards (the doctor's loop step).

    Thin seam over :func:`process_triage` with an entry the caller does not
    have to build. Refused, before any read, when the durable store is not
    durable: this pass RELEASES jobs, and every guard on it is a durable
    record.
    """
    from hive.core import doctor_core

    if not doctor_core.STATE.loaded_ok or not doctor_core.STATE.persist_ok:
        raise RuntimeError("triage refused: durable state unavailable" + doctor_core.state_cause())
    entry = {"job_id": _job_id(job), "inputs": {"allow_execute": True}}
    return process_triage(None, entry, job)


live_registry.register(LOOP, ACT_PROCESS_TRIAGE, process_triage)
