"""The continuation settle as a control-plane loop (operator 2026-11-10 06:07Z).

Port 4 of ``docs/control-plane/DOCTOR-RETIREMENT.md``'s order: rows 15 and 17
of the inventory -- ``run_continuation_sweep`` (the fix-round SETTLE grind) --
wired ``doctor_remediation.continuation_sweep``, and once zc-doctor was retired
nothing ran it. Fix rounds were still STARTED (the reviewer's
``fix_round_same_branch`` executor is live) and then sat forever: the round's
integrity was never checked against its base, the objective gates were never
read, a GREEN was never recorded ``approved_mergeable``, a stuck round never
escalated, and a ``verify:build:zeroclaw`` job was never requested for the
round's exact tip. This module runs that grind as the runner loop
``continuation_sweep``.

The decision core is NOT reimplemented here: every row is settled by
:func:`hive.workers.doctor_remediation.continue_one` (the doctor's own shared
implementation, single source of the outcomes and the row's writes) and the
whole-row sweep semantics live in
:func:`hive.workers.doctor_remediation.continuation_sweep`, which
:func:`run` still delegates to verbatim. What this module adds is the runner
integration the doctor tick used to do:

* :func:`wire` -- the doctor's collaborator wiring (the row's review children,
  the fix-commit integrity read, the objective gates, the ``verify`` builder,
  the GREEN ``approved_mergeable`` record, the escalation, the per-row head
  probe), moved out of ``doctor.run_continuation_sweep``;
* :func:`decide` -- one ``apply_continuation`` entry per candidate row carrying
  the dry-run plan (what live would submit, mark or escalate), the rows whose
  last answer is still current explained instead, and the summary entry with
  the ``unexplained == []`` proof;
* :func:`apply_continuation` -- the live handler: the row is re-decided by the
  shared core with the REAL writers behind the executor's gates (tier,
  allow-list, lane B, cooldown, budget) plus this loop's own kill switch, and
  the no-change answer is remembered on the skip cache exactly as the sweep
  remembers it.

Safety rules pinned here, the same two the closure port holds:

* **lane B is double-guarded** -- the executor refuses lane-B rows before any
  handler runs, and the handler refuses them again on its own entry: a handler
  is safe no matter who calls it;
* **the kill switch only restricts** -- ``HIVE_CP_CONTINUATION_SWEEP=off``
  silences the loop (the decide answers with a reason and no entries),
  ``dry_run`` refuses every live action, ``live`` is a passthrough.

The writes ride the doctor's own builders (:func:`wire` names them): one job
submission per continuation through ``doctor_core.submit_job_spec``, the
escalation through ``doctor_core.remediate_escalate``, the GREEN record
through ``doctor_core.record_green_mergeable`` -- the same callables the
doctor's sweep called, so a continuation submitted here is byte-identical to one the doctor
submitted, idempotency family included.
"""

from __future__ import annotations

import functools
import logging
import os
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from hive.core import doctor_core
from hive.cp import bus_client, live_registry, sweep_kit

LOGGER = logging.getLogger("hive.cp.continuation_sweep")

LOOP = "continuation_sweep"
MODE_ENV = "HIVE_CP_CONTINUATION_SWEEP"
#: The candidates: needs-review WORK rows the doctor may continue (the shared
#: core's own :func:`doctor_remediation._continuation_candidate`).
LISTING_PATH = "/v1/jobs?status=needs-review&limit=1000"

RULE_CONTINUE = "continuation"
#: This loop's observation rules; their action is a NON-action the recorder
#: always keeps (:data:`ACTION_EXPLAINED`), never a live call.
RULE_SUMMARY = "continuation_sweep:summary"
RULE_MALFORMED = "continuation_sweep:malformed"
RULE_ALREADY_DECIDED = "continuation_sweep:already_decided"
RULE_LANE_B = "continuation_sweep:lane_b"
RULE_ERROR = "continuation_sweep:error"
RULE_WAIT = "continuation_sweep:wait"
ACTION_EXPLAINED = "decided"

ACT_APPLY_CONTINUATION = "apply_continuation"

#: The plan fields a submit spec carries into the entry (the sweep's own
#: ``would_submit`` projection); anything absent stays out of the plan.
PLAN_KEYS = ("parent_job_id", "head_branch", "base_branch", "preferred_models")

#: The one answer the skip cache may keep (``EvalSkip.CACHEABLE``): a row whose
#: settle said "nothing to do" and whose inputs did not change.
NO_CHANGE = "no_change"


def _oldest_first_key(row: Mapping[str, Any]) -> tuple[float, str]:
    """(when, id) with ONE numeric type: the listing mixes ISO strings and epochs.

    Missing timestamps keep the old shape's ``0`` answer (they sort first); a
    timestamp this cannot parse sorts last instead of crashing the sweep
    (review 2026-11-10).
    """
    value = row.get("ended_at") or row.get("last_update_at") or row.get("started_at") or 0
    try:
        return (float(value), str(row.get("id") or ""))
    except (TypeError, ValueError):
        return (float("inf"), str(row.get("id") or ""))


def forced_mode(environ: Mapping[str, str] | None = None) -> str | None:
    """The env-forced mode (``off``/``dry_run``/``live``) or ``None``.

    The env switch may only RESTRICT: ``off`` silences the loop, ``dry_run``
    refuses every live action, ``live`` is a passthrough -- the loop's own
    ``loop_control`` mode stays the authority on what runs.
    """
    env = os.environ if environ is None else environ
    raw = str(env.get(MODE_ENV) or "").strip().lower()
    return raw if raw in {"off", "dry_run", "live"} else None


def wire(
    *,
    roster: list[dict] | None = None,
    now: float | None = None,
    seams: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """The collaborators for one settle (moved, never changed).

    Every callable is the doctor's own: the sweep this dictionary feeds behaves
    exactly as ``doctor.run_continuation_sweep`` behaved when the doctor tick
    ran it. ``seams`` IS the doctor's set (its wrappers, resolved at call time --
    every ``doctor.*`` monkeypatch seam survives); the default is the shared
    core's identity-stable set (``doctor_core.*``, pin-able). ``state``/``gates``
    need the durable store; :func:`run` refuses without it before this is called.
    """
    from hive.workers import doctor_remediation as dr
    from hive.workers import doctor_review

    if seams is None:

        def children(row: Mapping[str, Any]) -> list:
            # Doctor-owned reviews are recorded ON the row; the grind reads them
            # as review children like any Hive review job.
            return [*doctor_core.needs_review_child_review_jobs(row), *doctor_review.virtual_children(row)]

        seams = {
            "state": doctor_core.live_state(),
            "children": children,
            "head_probe_for_row": doctor_core.verify_head_probe_for,
            "submit": doctor_core.submit_job_spec,
            "escalate": doctor_core.remediate_escalate,
            "head_is_verdict_only": doctor_core.continuation_verdict_only,
            "job_lookup": doctor_core.chain_job,
            "add_followup": doctor_core.submit_job_spec,
            "integrity": doctor_core.integrity_on_mirror,
            "request_verify": doctor_core.submit_job_spec,
            "mark_mergeable": doctor_core.record_green_mergeable,
            "skip": doctor_core.live_eval_skip(),
            "skip_extra": doctor_core.children_revision,
        }
    return {
        "state": seams["state"],
        "children": seams["children"],
        # A stale verify tip is re-pointed at the branch's current tip ONLY
        # when git proves the descent (the read-only mirror); else it is
        # re-reviewed.
        "head_probe_for_row": seams["head_probe_for_row"],
        "submit": seams["submit"],
        "escalate": seams["escalate"],
        "roster": roster,
        "now": now,
        "head_is_verdict_only": seams["head_is_verdict_only"],
        # The parent-chain read for a row whose lineage record and key are lost.
        "job_lookup": seams["job_lookup"],
        # A NON-BLOCKING finding becomes its own row (operator 2026-11-01).
        "add_followup": seams["add_followup"],
        # A fix commit that deletes or weakens tests fails its round (never
        # merged) and escalates once.
        "integrity": seams["integrity"],
        # The objective gates: durable records written only from the result of
        # a verify:build:zeroclaw job requested for the exact tip.
        "gates": dr.GateProvider(seams["state"], job_lookup=seams["job_lookup"], now=now),
        "request_verify": seams["request_verify"],
        # GREEN is RECORDED (approved_mergeable); only the merge pass merges.
        "mark_mergeable": seams["mark_mergeable"],
        # An unchanged row whose children did not move keeps its last answer.
        "skip": seams["skip"],
        "skip_extra": seams["skip_extra"],
    }


def run(
    rows: list[dict],
    *,
    roster: list[dict] | None = None,
    dry_run: bool = False,
    now: float | None = None,
    seams: Mapping[str, Any] | None = None,
) -> dict:
    """One whole-sweep settle, the doctor's own loop with the doctor's wiring.

    Thin seam over :func:`hive.workers.doctor_remediation.continuation_sweep`
    (single source of the sweep semantics); ``seams`` is the doctor's own
    collaborator set (see :func:`wire`). Refused, before any read, when the
    durable store is not durable: this pass CREATES jobs, and every guard on it
    is a durable record.
    """
    from hive.workers import doctor_remediation as dr

    kw = wire(roster=roster, now=now, seams=seams)
    state = kw["state"]
    if not state.loaded_ok or not state.persist_ok:
        raise RuntimeError("continuation refused: durable state unavailable" + doctor_core.state_cause(state))
    return dr.continuation_sweep(rows, dry_run=bool(dry_run), **kw)


# ---------------------------------------------------------------------------
# The loop: decide (dry-run plan per row) + one live handler per row.
# ---------------------------------------------------------------------------


def _job_id(row: Mapping[str, Any]) -> str:
    return str(row.get("id") or "").strip()


def _plan_of(spec: Any) -> dict[str, Any]:
    """The submit spec's plan fields, present ones only (``{}`` when no submit)."""
    if not isinstance(spec, Mapping):
        return {}
    return {key: spec.get(key) for key in PLAN_KEYS if spec.get(key) is not None}


@dataclass(frozen=True)
class Facts:
    """The per-row facts a decision needs that deciding cannot learn alone.

    ``settle(row, ...)`` answers the shared core's dry-run
    ``(outcome, spec)`` exactly as the sweep's per-row run does,
    ``cached(row)`` is the skip cache's last answer for a row that did not
    move, and ``head_probe(row)`` the descent check for a stale verify tip.
    With these answers fixed, the decision per row is a pure function of the
    rows -- exactly what the decision-log replay reproduces (22:26Z item 4,
    sweep 3).
    """

    settle: Callable[..., tuple[Any, Any]]
    cached: Callable[[Mapping[str, Any]], Any]
    head_probe: Callable[[Mapping[str, Any]], Any] | None = None
    now: float = 0.0
    cap: int = 0
    verify_cap: int = 0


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
    job: Mapping[str, Any], *, outcome: Any, spec: Any, allow_submit: bool, allow_verify: bool
) -> sweep_kit.Decision:
    """One settle request: the dry-run plan rides the entry a review reads.

    ``allow_submit``/``allow_verify`` are the caps the plan was made under
    (the sweep's ``CONTINUATION_MAX_PER_SWEEP`` / ``VERIFY_MAX_PER_SWEEP``):
    the handler replays them so live can never submit more than the plan
    showed, whatever the entry queue's shape. The typed effect is the WHAT
    of this row's answer -- ``Close``: the fix-round settle, carrying the
    dry-run outcome as the evidence that justifies it (the entry's old
    outcome payload, preserved) -- never the doing.
    """
    status = str(getattr(outcome, "status", "") or "")
    cause = str(getattr(outcome, "cause", "") or "")
    detail = str(getattr(outcome, "detail", "") or "")[:300]
    plan = _plan_of(spec) or None
    effect = sweep_kit.Close(
        action=ACT_APPLY_CONTINUATION,
        evidence={"cause": cause, "status": status, "detail": detail},
    )
    return sweep_kit.Decision(
        loop=LOOP,
        rule=RULE_CONTINUE,
        action=effect.action,
        row=dict(job),
        inputs={
            "cause": cause,
            "status": status,
            "plan": plan,
            "allow_submit": bool(allow_submit),
            "allow_verify": bool(allow_verify),
        },
        effect=effect,
    )


def _candidates(rows: Sequence[Mapping[str, Any]], listing: Sequence[Mapping[str, Any]]) -> list[dict]:
    """The settle's queue: the needs-review listing merged with the tick's window.

    The window alone cannot carry an old row (the grind's whole point is OLD
    completed rounds), and the listing alone misses rows the tick has fresher.
    Window rows win a duplicate id.
    """
    from hive.workers import doctor_remediation as dr

    merged: dict[str, dict] = {}
    for source in (rows, listing):
        for row in source or ():
            if not isinstance(row, Mapping):
                continue
            jid = _job_id(row)
            if jid and jid not in merged:
                merged[jid] = dict(row)
    queue = [r for r in merged.values() if dr._continuation_candidate(r)]
    queue.sort(key=_oldest_first_key)
    return queue


def decisions_for(
    queue: Sequence[Mapping[str, Any]],
    facts: Facts,
) -> tuple[list[sweep_kit.Decision], dict[str, Any]]:
    """The kit-shaped decide: one typed :class:`sweep_kit.Decision` per row.

    Pure (22:26Z item 4 -- the sweep is ON ``hive/cp/sweep_kit.py``): the
    seams a row's answer needs (the skip cache's last answer, the descent
    probe, the shared core's dry-run settle) are injected in ``facts``; with
    their answers fixed the decision set is a deterministic function of the
    rows -- exactly what the decision-log replay reproduces. The typed effect
    is the WHAT -- ``Close`` for the fix-round settle (the dry-run outcome,
    carried as the evidence that justifies it), ``Park`` for every
    explanation -- never the doing. The entries' ``inputs`` keep their exact
    identity (the live handler reads them and the recorder dedupes on them).
    """
    summary: dict[str, Any] = {
        "scanned": len(queue),
        "acted": 0,
        "explained": 0,
        "already_decided": 0,
        "malformed": 0,
        "errors": 0,
        "by_status": {},
    }
    decisions: list[sweep_kit.Decision] = []
    used = 0
    verify_used = 0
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
            # the executor and the handler refuse these; say so here instead
            # of recording an entry that can only be refused (closure's rule)
            summary["explained"] += 1
            left.add(jid)
            decisions.append(_park_decision(jid, RULE_LANE_B, "lane-B row: the lane-B session owns it"))
            continue
        probe = None
        if facts.head_probe is not None:
            try:
                probe = facts.head_probe(row) or None
            except Exception as exc:  # noqa: BLE001 -- an unreadable probe is "not proven"
                LOGGER.warning("continuation: no head probe for %s: %s", jid[:12], exc)
        cached = facts.cached(row)
        if cached is not None:
            summary["already_decided"] += 1
            summary["explained"] += 1
            left.add(jid)
            decisions.append(
                _park_decision(
                    jid,
                    RULE_ALREADY_DECIDED,
                    "unchanged row keeps its last answer",
                    status=str(getattr(cached, "status", "") or ""),
                )
            )
            continue
        try:
            allow_submit = used < facts.cap
            allow_verify = verify_used < facts.verify_cap
            outcome, spec = facts.settle(row, allow_submit=allow_submit, allow_verify=allow_verify, head_probe=probe)
        except Exception as exc:  # noqa: BLE001 - one row must not stop the sweep
            summary["errors"] += 1
            summary["explained"] += 1
            left.add(jid)
            decisions.append(
                _park_decision(jid, RULE_ERROR, f"continue_one raised {type(exc).__name__}", error=str(exc)[:300])
            )
            LOGGER.warning("continuation_sweep: continue_one %s raised %s: %s", jid[:12], type(exc).__name__, exc)
            continue
        status = str(getattr(outcome, "status", "") or "")
        summary["by_status"][status] = summary["by_status"].get(status, 0) + 1
        left.add(jid)
        if status == NO_CHANGE:
            summary["explained"] += 1
            decisions.append(_park_decision(jid, RULE_WAIT, "nothing to settle", status=status))
            continue
        summary["acted"] += 1
        # the sweep's own cap accounting, so the plan matches what live allows:
        # a grant is a SLOT -- the entry that records one consumes one (review
        # 2026-11-10: outcomes outside APPLIED/DRY_WOULD_APPLY/FAILED left the
        # slot free while the entry still carried allow_submit=True, and live
        # could settle more than the cap). A verify-cause entry spends the
        # verify slot it recorded; every other entry spends the submit slot.
        if getattr(outcome, "cause", None) == "verify":
            if allow_verify:
                verify_used += 1
        elif allow_submit:
            used += 1
        decisions.append(
            _apply_decision(row, outcome=outcome, spec=spec, allow_submit=allow_submit, allow_verify=allow_verify)
        )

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

    Every scanned row leaves as an ``apply_continuation`` entry (its dry-run
    plan attached) or an explanation entry, and the summary entry carries the
    accounting and the ``unexplained == []`` proof. The caller (the runner tick)
    records the entries -- dry-run as observations, live through this loop's
    registered handler -- so this function never writes to the bus and never
    runs a settle live: ``continue_one`` sees ``dry_run=True`` throughout.
    This is the I/O wrapper: the listing read, the collaborator wiring and the
    skip-cache lookup build the :class:`Facts` whose answers
    :func:`decisions_for` decides from (22:26Z item 4, sweep 3).

    ``get(path)`` answers a bus GET (``None`` for a 404, an exception for a
    failed read): the needs-review listing the tick's newest-500 window cannot
    carry. Without it (tests) the queue is exactly what ``rows`` holds.
    """
    forced = forced_mode()
    if forced == "off":
        return [], f"kill switch {MODE_ENV}=off: the {LOOP} loop is silent"
    from hive.workers import doctor_remediation as dr

    state = doctor_core.live_state()
    if not state.loaded_ok or not state.persist_ok:
        # Every guard on this path is a durable record; without the store the
        # plan itself is not trustworthy (dry run or not).
        return [], "continuation refused: durable state unavailable" + doctor_core.state_cause(state)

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
            LOGGER.warning("continuation_sweep: needs-review listing failed: %s", listing_error)

    queue = _candidates(rows, listing)
    kw = wire(roster=None, now=float(now))
    skip = kw["skip"]

    def settle(row: Mapping[str, Any], **per_row: Any) -> tuple[Any, Any]:
        # the shared core's dry-run -- never a live write (the handler re-runs it)
        return dr.continue_one(
            row,
            state=kw["state"],
            children=kw["children"],
            submit=kw["submit"],
            escalate=kw["escalate"],
            roster=kw["roster"],
            now=float(now),
            dry_run=True,
            head_is_verdict_only=kw["head_is_verdict_only"],
            job_lookup=kw["job_lookup"],
            gates=kw["gates"],
            integrity=kw["integrity"],
            add_followup=kw["add_followup"],
            request_verify=kw["request_verify"],
            mark_mergeable=kw["mark_mergeable"],
            **per_row,
        )

    def cached(row: Mapping[str, Any]) -> Any:
        if skip is None:
            return None
        extra = dr._skip_extra(kw["skip_extra"], row)
        return skip.lookup("continuation", row, extra=extra, now=float(now))

    def head_probe(row: Mapping[str, Any]) -> Any:
        if kw.get("head_probe_for_row") is None:
            return None
        return kw["head_probe_for_row"](row)

    facts = Facts(
        settle=settle,
        cached=cached,
        head_probe=head_probe,
        now=float(now),
        cap=dr.CONTINUATION_MAX_PER_SWEEP,
        verify_cap=dr.VERIFY_MAX_PER_SWEEP,
    )
    decisions, summary = decisions_for(queue, facts)
    entries = [d.as_entry() for d in decisions]
    if listing_error:
        summary["listing_error"] = listing_error
    # The rollup's counts are in INPUTS as well as the outcome: a loop-level
    # decision's identity is (rule, action, inputs), so a changed count must
    # record a new observation instead of being deduped away.
    counts = {key: summary[key] for key in ("scanned", "acted", "explained", "already_decided", "malformed", "errors")}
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
# Live execution: one row's settle, behind the kill switch and the executor's
# gates (tier, allow-list, lane B, cooldown, budget).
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
    from hive.workers import doctor_remediation as dr

    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    row = row if isinstance(row, Mapping) else {}
    if row.get("lane_b_excluded") is True or bus_client.exclusion_reason(row):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if not dr._continuation_candidate(dict(row)):
        # No longer needs-review, a review/triage/verify row, or no head: the
        # settle is moot and the next decide answers for the CURRENT row.
        raise live_registry.Refused("not_a_candidate")
    return job_id


@_guarded
def apply_continuation(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """Settle this row live: the shared core with the REAL writers, one row.

    ``continue_one`` is re-run (never trusted from the decide's dry-run plan):
    a row that moved since the decision answers something else and settles
    differently, which is exactly right -- the outcome this returns is the
    settle that HAPPENED. The caps the plan was made under ride the entry
    (``allow_submit``/``allow_verify``) and are replayed verbatim, so live can
    never submit more than the dry-run plan showed; an entry that carries no
    caps submits nothing (fail closed). The durable store is checked here too:
    this handler CREATES jobs, and every guard on it is a durable record --
    the same refusal :func:`run` enforces. The no-change answer is remembered
    on the skip cache exactly as the sweep remembers it, so the next decide
    explains the row instead of asking again. ``client`` is the executor's bus
    client; the writes ride the doctor's own builders from :func:`wire`, so
    the executor's gates (and this handler's own guards) are the only ones
    that matter.
    """
    from hive.workers import doctor_remediation as dr

    state = doctor_core.live_state()
    if not state.loaded_ok or not state.persist_ok:
        raise live_registry.Refused("durable_state_unavailable")
    # the runner's ``row`` is the tick's lifecycle row (no bus fields): the
    # settle is made on the bus's CURRENT row for the entry's job id
    row = live_registry.bus_row_for(entry, row, doctor_core.chain_job)
    job_id = _require_row(entry, row)
    stamp = time.time()
    inputs = entry.get("inputs") if isinstance(entry, Mapping) else None
    inputs = inputs if isinstance(inputs, Mapping) else {}
    allow_submit = bool(inputs.get("allow_submit", False))
    allow_verify = bool(inputs.get("allow_verify", False))
    kw = wire(roster=None, now=stamp)
    probe = None
    if kw.get("head_probe_for_row") is not None:
        try:
            probe = kw["head_probe_for_row"](row) or None
        except Exception as exc:  # noqa: BLE001 -- an unreadable probe is "not proven"
            LOGGER.warning("continuation: no head probe for %s: %s", job_id[:12], exc)
    skip = kw["skip"]
    extra = dr._skip_extra(kw["skip_extra"], row) if skip is not None else ""
    outcome, spec = dr.continue_one(
        row,
        state=kw["state"],
        children=kw["children"],
        submit=kw["submit"],
        escalate=kw["escalate"],
        roster=kw["roster"],
        now=stamp,
        dry_run=False,
        allow_submit=allow_submit,
        head_is_verdict_only=kw["head_is_verdict_only"],
        job_lookup=kw["job_lookup"],
        gates=kw["gates"],
        integrity=kw["integrity"],
        add_followup=kw["add_followup"],
        request_verify=kw["request_verify"],
        mark_mergeable=kw["mark_mergeable"],
        allow_verify=allow_verify,
        head_probe=probe,
    )
    if skip is not None and spec is None:
        # the sweep's own remember (the cache decides what is cacheable)
        try:
            skip.remember("continuation", row, outcome, extra=extra, now=stamp)
        except Exception as exc:  # noqa: BLE001 -- a lost cache is only a lost optimization
            LOGGER.warning("continuation: skip remember failed for %s: %s", job_id[:12], exc)
    status = str(getattr(outcome, "status", "") or "")
    out = {
        # a FAILED outcome (the submit was rejected) and a REFUSED one (the core
        # wrote nothing) are not an execution; the record said "executed: True"
        # for every status until 2026-11-11
        "executed": status not in (dr.FAILED, dr.REFUSED),
        "status": status,
        "cause": str(getattr(outcome, "cause", "") or ""),
        "detail": str(getattr(outcome, "detail", "") or "")[:300],
        "plan": _plan_of(spec),
    }
    error = str(getattr(outcome, "error", "") or getattr(outcome, "reason", "") or "")
    if not out["executed"] and error:
        out["error"] = error[:300]
    return out


live_registry.register(LOOP, ACT_APPLY_CONTINUATION, apply_continuation)
