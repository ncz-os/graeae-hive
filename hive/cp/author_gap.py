"""The author-gap settle as a control-plane loop (operator 2026-11-10 06:07Z).

Port 5 of ``docs/control-plane/DOCTOR-RETIREMENT.md``'s order: row 17 of the
inventory -- ``doctor_author_gap.Runner`` (``pre``/``_adopt``/``_dispatch``/
``_supersede``/``_settle_verify``), the doctor's own author of last resort:
"no row waits on an author that does not exist" (operator 2026-11-02). The
runner only ever ran inside the doctor's batch closure sweep (its ``pre``/
``post``/``age`` seam in ``doctor_closure.closure_sweep``), and the LOOP path
-- ``closure_one``, what the ``closure_sweep`` loop runs -- carries no such
seam (``closure_one``'s signature has no ``author_gap``): a delivered fix was
never adopted, a doctor fix never dispatched, a superseded marker never
applied, a finished verify row never settled, on any row the loops own.

The decision core is NOT reimplemented here: every row is settled by
:func:`hive.workers.doctor_author_gap.plan` + :meth:`Runner._execute` (the
doctor's own shared implementation -- one deterministic decision per row from
data only, then the bus writes through the doctor's own callables). What this
module adds is the runner integration the doctor tick used to do:

* :func:`wire` -- the doctor's factory (moved from
  ``doctor._author_gap_runner``): the Runner built with a seam set's own
  collaborators (the doctor's wrappers via ``seams=``; the shared core's
  identity-stable functions by default) (the row's children, review children, git descent probe,
  compare-and-set PATCH, submit/cancel/reclassify, routing facts, the
  grind-gave-up mark), the valve released at construction exactly as the
  doctor's factory released it;
* :func:`decide` -- one ``author_gap`` action entry per candidate row carrying
  the dry-run decision (what live would adopt, dispatch, supersede or settle)
  and the caps the plan was made under, every other row explained instead
  (lane B, the marker-invalid ask, the standing decisions, nothing to do),
  and the summary entry with the ``unexplained == []`` proof;
  :func:`decisions_for` is the pure decide over the injected :class:`Facts`
  (the runner seam's dry-run and the valve/daily headroom), ``decide`` the
  I/O wrapper that builds them (22:26Z item 4, sweep 5);
* the live handlers -- one per executable action (``adopt_fix_head``,
  ``superseded_by_marker``, ``settle_verify``, ``dispatch_fix``): the row is
  RE-DECIDED from its current facts and executed through the Runner, so a row
  that moved since the decision settles differently, which is exactly right.
  The cap the plan was made under rides the entry and is replayed verbatim: a
  ``dispatch_fix`` entry without ``allow_submit`` submits nothing (fail
  closed), and the Runner's own valve/daily caps re-check live on top.

Safety rules pinned here, the same two the closure and continuation ports
hold:

* **lane B is double-guarded** -- the Runner refuses lane-B rows before any
  handler runs (``plan`` answers "lane B"), and the handler refuses them again
  on its own entry: a handler is safe no matter who calls it;
* **the kill switch only restricts** -- ``HIVE_CP_AUTHOR_GAP=off`` silences
  the loop (the decide answers with a reason and no entries), ``dry_run``
  refuses every live action, ``live`` is a passthrough. The core's own
  switches (``HIVE_DOCTOR_AUTHOR_GAP*``) keep working underneath and may
  still turn any single action off.

The words the post-context plan keys on (``strong_request_changes``,
``too_large``) are read from the row's own strong-review state by
:func:`_closure_word` -- the same two readers ``closure_one``'s outcome words
come from -- so the loop's decision for a row equals the batch seam's decision
for that row. The standing decisions (fix in flight, grind grace, capped, no
fixer, exhausted, split required) are recorded as explanations here; stamping
them as ``doctor_next`` is the closure batch's annotation tail (retirement
row 16), never this loop.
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

LOGGER = logging.getLogger("hive.cp.author_gap")

LOOP = "author_gap"
MODE_ENV = "HIVE_CP_AUTHOR_GAP"
#: The candidates (``Runner.candidate``): needs-review WORK rows and finished
#: verify rows; the tick's newest-500 window cannot carry the old ones.
LISTING_PATH = "/v1/jobs?status=needs-review&limit=1000"

RULE_AUTHOR_GAP = "author_gap"
#: This loop's observation rules; their action is a NON-action the recorder
#: always keeps (:data:`ACTION_EXPLAINED`), never a live call.
RULE_SUMMARY = "author_gap:summary"
RULE_MALFORMED = "author_gap:malformed"
RULE_LANE_B = "author_gap:lane_b"
RULE_ERROR = "author_gap:error"
RULE_WAIT = "author_gap:wait"
ACTION_EXPLAINED = "decided"

#: The core's own executable actions (``doctor_author_gap.ADOPT`` and
#: siblings) -- literals here to keep this module import-light; the loop pin
#: test asserts they still name the core's constants.
ACT_ADOPT = "adopt_fix_head"
ACT_SUPERSEDE = "superseded_by_marker"
ACT_SETTLE_VERIFY = "settle_verify"
ACT_DISPATCH = "dispatch_fix"
EXECUTABLE = (ACT_ADOPT, ACT_SUPERSEDE, ACT_SETTLE_VERIFY, ACT_DISPATCH)

#: The spec fields a dispatch plan carries into the entry (the fix job's own
#: identity); anything absent stays out of the plan.
SPEC_KEYS = ("parent_job_id", "head_branch", "base_branch", "preferred_models", "idempotency_key", "kind")
#: The adoption/marker/settle plan fields carried into the entry.
PLAN_KEYS = ("adopt", "model", "rung", "attempt", "reset_tip", "parent")
EVIDENCE_KEYS = ("rule", "superseded_by", "superseded_by_status", "superseded_by_branch")


def forced_mode(environ: Mapping[str, str] | None = None) -> str | None:
    """The env-forced mode (``off``/``dry_run``/``live``) or ``None``.

    The env switch may only RESTRICT: ``off`` silences the loop, ``dry_run``
    refuses every live action, ``live`` is a passthrough -- the loop's own
    ``loop_control`` mode stays the authority on what runs.
    """
    env = os.environ if environ is None else environ
    raw = str(env.get(MODE_ENV) or "").strip().lower()
    return raw if raw in {"off", "dry_run", "live"} else None


#: Proven ``(repo, old, new)`` ancestries from the merge port (an ancestry never
#: changes once proven; only a True answer is cached).
_PORT_DESCENT: dict[tuple[str, str, str], bool] = {}
_PORT_DESCENT_MAX = 4096


def _port_descends(row: Mapping[str, Any], old: str, new: str) -> bool | None:
    """``old`` is an ancestor of ``new`` per the control plane's own ARGONAS port; None = unknown.

    The doctor's probe reads a local mirror under ``HIVE_GIT_BASE``, which the
    control-plane runner never had: every descent came back unknown, so no
    delivered fix was ever adopted (2026-11-11: FB905 01a1c4ac and FB947
    01a1c80e each had a pushed fix child whose head descends from the row's,
    proven on ARGONAS by hand, and the loop answered "no author-gap action").
    The merge port is the one the merge train and the closure sweep already
    prove ancestry with; a transport failure is unknown, never "descends".
    """
    repo = str(row.get("repo") or row.get("project") or "").strip()
    old, new = str(old or "").strip(), str(new or "").strip()
    if not repo or not old or not new:
        return None
    key = (repo, old, new)
    if key in _PORT_DESCENT:
        return _PORT_DESCENT[key]
    try:
        from hive.cp import live_mergetrain

        answer = bool(live_mergetrain.get_port().is_ancestor(repo, old, new))
    except Exception as exc:  # noqa: BLE001 - unreachable git is unknown, never "descends"
        LOGGER.warning("author_gap: ancestry %s..%s on %s unknown: %s", old[:12], new[:12], repo, exc)
        return None
    if answer:
        if len(_PORT_DESCENT) >= _PORT_DESCENT_MAX:
            _PORT_DESCENT.clear()
        _PORT_DESCENT[key] = True
    return answer


def _descends(row: Mapping[str, Any], old: str, new: str) -> bool | None:
    """The doctor's mirror probe when it can answer, else the merge port's proof."""
    answer = doctor_core.author_gap_descends(dict(row), old, new)
    if answer is not None:
        return answer
    return _port_descends(row, old, new)


def wire(*, now: float | None = None, dry_run: bool = False, seams: Mapping[str, Any] | None = None) -> Any:
    """The doctor's author-gap factory (moved, never changed).

    Returns the :class:`doctor_author_gap.Runner` the doctor's tick built in
    ``doctor._author_gap_runner`` -- the collaborators default
    to the shared core's own (what the doctor's wrappers delegate to, so a
    decision this loop executes is byte-identical to one the doctor executed,
    idempotency family included); the doctor's tick passes its own
    wrapper-bound set -- or ``None`` when the core's own master
    switch (``HIVE_DOCTOR_AUTHOR_GAP``) is off. The valve release at
    construction is the doctor factory's own; with ``dry_run=True`` it writes
    nothing (the decide path is read-only).
    """
    from hive.workers import doctor_author_gap as gap
    from hive.workers import doctor_remediation as dr
    from hive.workers import doctor_review

    if not gap.ENABLED:
        return None
    if seams is None:
        # The shared core's own collaborators -- what the doctor's wrappers
        # delegate to, identity-stable so a caller can pin them.
        seams = {
            "state": doctor_core.live_state(),
            "children": doctor_core.needs_review_child_jobs,
            "reviews": lambda row: [
                *doctor_core.needs_review_child_review_jobs(row),
                *doctor_review.virtual_children(row),
            ],
            "descends": _descends,
            "job_lookup": doctor_core.chain_job,
            "patch_result": doctor_core.patch_row_result,
            "submit": doctor_core.submit_job_spec,
            "cancel": doctor_core.remediate_cancel_with_fields,
            "reclassify": doctor_core.remediate_reclassify,
            "routing": doctor_core.author_gap_routing,
            "grind_gave_up": lambda row: dr._marked_within(
                doctor_core.live_state(),
                dr.continuation_escalation_key(str(row.get("id") or "")),
                dr.ESCALATE_TTL_SEC,
                time.time(),
            ),
        }
    runner = gap.Runner(
        state=seams["state"],
        children=seams["children"],
        reviews=seams["reviews"],
        descends=seams["descends"],
        job_lookup=seams["job_lookup"],
        patch_result=seams["patch_result"],
        submit=seams["submit"],
        cancel=seams["cancel"],
        reclassify=seams["reclassify"],
        routing=seams["routing"],
        grind_gave_up=seams["grind_gave_up"],
        now=now,
        dry_run=dry_run,
    )
    try:
        runner.release_finished()
    except Exception as exc:  # noqa: BLE001 -- a stale slot only delays a dispatch
        LOGGER.warning("author_gap: valve release failed: %s", exc)
    return runner


def _closure_word(row: Mapping[str, Any], reviews: list[dict]) -> str:
    """The closure verdict the post-context plan keys on, read from the row.

    ``plan`` gates its request-changes family on ``closure ==
    "strong_request_changes"`` and its split family on ``"too_large"`` -- the
    two words ``doctor_closure.closure_one``'s outcome produced in the batch
    seam. Both come from the same two readers used here: the row's CURRENT
    strong-review record (``too_large_is_current``) and a verified strong
    objection with findings located on the head (``verified_objection``). The
    two paths therefore answer identically for every row: a blocking objection
    without located findings is "strong_request_changes" in the batch and ""
    here, and the plan family then answers NONE either way (its own
    verified-objection check refuses it).
    """
    from hive.workers import doctor_author_gap as gap
    from hive.workers import doctor_closure

    sr = doctor_closure.review_state_of(row).get(doctor_closure.STRONG_REVIEW_KEY) or {}
    if doctor_closure.too_large_is_current(sr):
        return "too_large"
    if gap.verified_objection(row, reviews) is not None:
        return "strong_request_changes"
    return ""


def _decide_row(runner: Any, row: Mapping[str, Any], *, now: float) -> tuple[dict, str]:
    """One row's decision: the pre family first, then the post family.

    Mirrors the batch seam's order exactly (``pre`` before the closure
    decision, ``post`` after): a marker, an adoptable fix or a finished verify
    row is settled WITHOUT any closure verdict; a row with nothing in that
    family is asked again against its closure verdict (``_closure_word``),
    where the request-changes/too_large plans live. Verify rows never reach
    the post family (``post`` skips them, same here).
    """
    from hive.workers import doctor_author_gap as gap

    facts = runner.facts(row, closure="", nxt=None)
    decision = gap.plan(row, facts, now=now)
    if decision.get("action") in (*EXECUTABLE, gap.MARKER_INVALID):
        return decision, ""
    kind = str(row.get("kind") or "")
    if kind.startswith("verify:"):
        return decision, ""
    word = _closure_word(row, list(runner.reviews(row) or []))
    if not word:
        return decision, ""
    return gap.plan(row, runner.facts(row, closure=word, nxt=None), now=now), word


def _job_id(row: Mapping[str, Any]) -> str:
    return str(row.get("id") or "").strip()


def _park_decision(job_id: str | None, rule: str, reason: str, **evidence: Any) -> sweep_kit.Decision:
    """An explanation: the row is left where it is, with the reason (``Park``).

    The audit extras ride ``Park.evidence`` (the outcome's ``evidence`` key),
    the inputs and the ``(job_id, rule, action)`` identity unchanged.
    """
    effect = sweep_kit.Park(action=ACTION_EXPLAINED, reason=reason, evidence=dict(evidence))
    return sweep_kit.Decision(
        loop=LOOP,
        rule=rule,
        action=effect.action,
        row={"job_id": job_id},
        inputs={"reason": reason},
        effect=effect,
    )


def _explained_entry(job_id: str | None, rule: str, reason: str, **evidence: Any) -> dict:
    """One parked observation's entry (22:26Z item 5's shape, kept pinned).

    ``test_sweep_kit_copies_20261111`` names this function: the entry is
    exactly the one :func:`_park_decision` builds, so this module constructs
    a parked observation in one place.
    """
    return _park_decision(job_id, rule, reason, **evidence).as_entry()


def _plan_projection(decision: Mapping[str, Any]) -> dict:
    """The decision fields a review reads; present ones only (``{}`` = nothing)."""
    out: dict[str, Any] = {}
    for key in PLAN_KEYS:
        if decision.get(key) is not None:
            out[key] = decision[key]
    spec = decision.get("spec")
    if isinstance(spec, Mapping):
        out["spec"] = {key: spec.get(key) for key in SPEC_KEYS if spec.get(key) is not None}
    evidence = decision.get("evidence")
    if isinstance(evidence, Mapping):
        out["evidence"] = {key: evidence.get(key) for key in EVIDENCE_KEYS if evidence.get(key) is not None}
    return out


def _apply_decision(job: Mapping[str, Any], *, decision: Mapping[str, Any], allow_submit: bool) -> sweep_kit.Decision:
    """One settle request: the dry-run decision rides the entry a review reads.

    ``allow_submit`` is the cap the plan was made under (the valve/daily
    headroom left in this sweep): the handler replays it so live can never
    submit more than the plan showed, whatever the entry queue's shape. An
    entry that carries no cap submits nothing (fail closed). The typed effect
    is the WHAT of this row's answer -- ``Close`` for the row settles (the
    adopted fix head, the superseded marker, the settled verify row),
    carrying the entry's old outcome payload as the evidence that justifies
    them, and ``Resubmit`` for the doctor's fix dispatch (the row's work back
    on the bus; its reason rides the effect) -- never the doing.
    """
    action = str(decision.get("action") or "")
    reason = str(decision.get("reason") or "")
    owner = str(decision.get("owner") or "")
    detail = str(decision.get("detail") or "")[:300]
    if action == ACT_DISPATCH:
        effect = sweep_kit.Resubmit(action=action, reason=reason)
    else:
        effect = sweep_kit.Close(
            action=action,
            evidence={"reason": reason, "action": action, "owner": owner, "detail": detail},
        )
    return sweep_kit.Decision(
        loop=LOOP,
        rule=RULE_AUTHOR_GAP,
        action=effect.action,
        row=dict(job),
        inputs={
            "reason": reason,
            "owner": owner,
            "detail": detail,
            "plan": _plan_projection(decision),
            "allow_submit": bool(allow_submit),
        },
        effect=effect,
    )


def _candidates(rows: Sequence[Mapping[str, Any]], listing: Sequence[Mapping[str, Any]]) -> list[dict]:
    """The settle's queue: the needs-review listing merged with the tick's window.

    The window alone cannot carry an old row (the whole point is OLD waiting
    rows), and the listing alone misses rows the tick has fresher. Window rows
    win a duplicate id.
    """
    from hive.workers import doctor_author_gap as gap

    merged: dict[str, dict] = {}
    noid: list[dict] = []
    for source in (rows, listing):
        for row in source or ():
            if not isinstance(row, Mapping):
                continue
            jid = _job_id(row)
            if not jid and row.get("job_id"):
                # the tick's lifecycle rows are keyed ``job_id`` and carry none of the
                # bus fields a plan reads (status, kind, result): not a candidate, and
                # not malformed either (2026-11-11: 14955 of 15090 scanned rows per
                # sweep were recorded "candidate row has no id" for this reason)
                continue
            if not jid:
                # kept: the decide flags it malformed instead of dropping it
                noid.append(dict(row))
            elif jid not in merged:
                merged[jid] = dict(row)
    queue = [*noid, *(r for r in merged.values() if gap.Runner.candidate(r))]
    queue.sort(
        key=lambda r: (r.get("ended_at") or r.get("last_update_at") or r.get("started_at") or 0, str(r.get("id")))
    )
    return queue


@dataclass(frozen=True)
class Facts:
    """The per-row facts a decision needs that deciding cannot learn alone.

    ``decide_row(row)`` answers the runner seam's dry-run ``(decision, word)``
    exactly as :func:`_decide_row` runs it, and ``open_room``/``day_room``
    are the valve/daily headroom the plan was made under. With these answers
    fixed, the decision per row is a pure function of the rows -- exactly what
    the decision-log replay reproduces (22:26Z item 4, sweep 5).
    """

    decide_row: Callable[[Mapping[str, Any]], tuple[Mapping[str, Any], str]]
    now: float = 0.0
    open_room: int = 0
    day_room: int = 0


def decisions_for(
    queue: Sequence[Mapping[str, Any]],
    facts: Facts,
) -> tuple[list[sweep_kit.Decision], dict[str, Any]]:
    """The kit-shaped decide: one typed :class:`sweep_kit.Decision` per row.

    Pure (22:26Z item 4 -- the sweep is ON ``hive/cp/sweep_kit.py``): the seam
    a row's answer needs (the runner's dry-run) is injected in ``facts``; with
    its answers fixed the decision set is a deterministic function of the
    rows -- exactly what the decision-log replay reproduces. The typed effect
    is the WHAT -- ``Close`` for the row settles (the entry's old outcome
    payload as the evidence that justifies them), ``Resubmit`` for the
    doctor's fix dispatch (the row's work back on the bus), ``Park`` for
    every explanation -- never the doing. The entries' ``inputs`` keep their
    exact identity (the live handler reads them and the recorder dedupes on
    them).
    """
    from hive.workers import doctor_author_gap as gap

    summary: dict[str, Any] = {
        "scanned": len(queue),
        "acted": 0,
        "explained": 0,
        "malformed": 0,
        "errors": 0,
        "by_action": {},
    }
    decisions: list[sweep_kit.Decision] = []
    submitted = 0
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
        try:
            decision, _word = facts.decide_row(row)
        except Exception as exc:  # noqa: BLE001 - one row must not stop the sweep
            summary["errors"] += 1
            summary["explained"] += 1
            left.add(jid)
            decisions.append(_park_decision(jid, RULE_ERROR, f"plan raised {type(exc).__name__}", error=str(exc)[:300]))
            LOGGER.warning("author_gap: plan %s raised %s: %s", jid[:12], type(exc).__name__, exc)
            continue
        action = str(decision.get("action") or "")
        summary["by_action"][action or "none"] = summary["by_action"].get(action or "none", 0) + 1
        left.add(jid)
        if action in EXECUTABLE:
            allow_submit = False
            if action == ACT_DISPATCH:
                # only a dispatch plan carries submit authority (fail closed)
                allow_submit = submitted < facts.open_room and submitted < facts.day_room
                if allow_submit:
                    submitted += 1
            if action == ACT_DISPATCH and not allow_submit:
                # the summary counts what the sweep WILL do (review 2026-11-10):
                # a capped dispatch executes nothing, so it is not "acted"
                summary["explained"] += 1
            else:
                summary["acted"] += 1
            decisions.append(_apply_decision(row, decision=decision, allow_submit=allow_submit))
            continue
        summary["explained"] += 1
        if action == gap.MARKER_INVALID:
            decisions.append(
                _park_decision(
                    jid, RULE_WAIT, f"superseded marker invalid: {decision.get('detail')}", owner=decision.get("owner")
                )
            )
        elif action:
            decisions.append(
                _park_decision(
                    jid,
                    RULE_WAIT,
                    f"noted: {action}: {decision.get('detail')}",
                    owner=decision.get("owner"),
                )
            )
        else:
            decisions.append(_park_decision(jid, RULE_WAIT, f"no author-gap action: {decision.get('detail')}"))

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

    Every scanned row leaves as an ``author_gap`` action entry (its dry-run
    decision and the sweep's remaining submit headroom attached) or an
    explanation entry, and the summary entry carries the accounting and the
    ``unexplained == []`` proof. The caller (the runner tick) records the
    entries -- dry-run as observations, live through this loop's registered
    handlers -- so this function never writes to the bus and never runs a
    settle live: the Runner is built ``dry_run=True`` throughout (its valve
    release is then read-only too). This is the I/O wrapper: the listing
    read, the collaborator wiring and the valve accounting build the
    :class:`Facts` whose answers :func:`decisions_for` decides from
    (22:26Z item 4, sweep 5).

    ``get(path)`` answers a bus GET (``None`` for a 404, an exception for a
    failed read): the needs-review listing the tick's newest-500 window cannot
    carry. Without it (tests) the queue is exactly what ``rows`` holds.
    """
    forced = forced_mode()
    if forced == "off":
        return [], f"kill switch {MODE_ENV}=off: the {LOOP} loop is silent"
    from hive.workers import doctor_author_gap as gap

    state = doctor_core.live_state()
    if not state.loaded_ok or not state.persist_ok:
        # Every guard on this path is a durable record; without the store the
        # plan itself is not trustworthy (dry run or not).
        return [], "author_gap refused: durable state unavailable" + doctor_core.state_cause(state)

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
            LOGGER.warning("author_gap: needs-review listing failed: %s", listing_error)

    runner = wire(now=float(now), dry_run=True)
    if runner is None:
        return [], "author_gap disabled: HIVE_DOCTOR_AUTHOR_GAP=0"

    queue = _candidates(rows, listing)
    valve = runner.valve()
    # The sweep's own cap accounting: every DISPATCH the plan shows takes one
    # valve slot and one daily slot out of what the next rows may plan.
    open_room = max(0, gap.max_open() - int(valve.get("open") or 0))
    day_room = max(0, gap.DAILY_MAX - int(valve.get("today") or 0))

    def decide_row(row: Mapping[str, Any]) -> tuple[Mapping[str, Any], str]:
        return _decide_row(runner, row, now=float(now))

    facts = Facts(decide_row=decide_row, now=float(now), open_room=open_room, day_room=day_room)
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
            "inputs": {"kill_switch": forced, "open_room": open_room, "day_room": day_room, **counts},
            "outcome": {
                "kill_switch": forced,
                "open_room": open_room,
                "day_room": day_room,
                **summary,
            },
        }
    )
    return entries, None


# ---------------------------------------------------------------------------
# Live execution: one row's settle, behind the kill switch and the Runner's
# own gates (the per-action switches, the valve, the daily cap, lane B).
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
    from hive.workers import doctor_author_gap as gap

    job_id = str(entry.get("job_id") or "").strip()
    if not job_id:
        raise live_registry.Refused("no_job_id")
    row = row if isinstance(row, Mapping) else {}
    if row.get("lane_b_excluded") is True or bus_client.exclusion_reason(row):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if not gap.Runner.candidate(dict(row)):
        # No longer needs-review (or a finished verify row), a report row, or
        # no branch/parent to settle: the settle is moot and the next decide
        # answers for the CURRENT row.
        raise live_registry.Refused("not_a_candidate")
    return job_id


def _apply(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
    """Settle this row live: RE-DECIDED from its current facts, one row.

    The decision is re-made (never trusted from the entry's dry-run plan): a
    row that moved since the decision answers something else and settles
    differently, which is exactly right -- the outcome this returns is the
    settle that HAPPENED. The cap the plan was made under rides the entry
    (``allow_submit``) and is replayed verbatim: a dispatch the plan did not
    show submits nothing (fail closed), and the Runner's own valve/daily caps
    re-check live on top. The durable store is checked here too: this handler
    CREATES jobs, and every guard on it is a durable record -- the same
    refusal :func:`decide` enforces. ``client`` is the executor's bus client;
    the writes ride the doctor's own builders from :func:`wire`, so the
    Runner's gates (and this handler's own guards) are the only ones that
    matter.
    """
    from hive.workers import doctor_author_gap as gap

    state = doctor_core.live_state()
    if not state.loaded_ok or not state.persist_ok:
        raise live_registry.Refused("durable_state_unavailable")
    # the runner's ``row`` is the tick's lifecycle row (no bus fields): the
    # decision is made on the bus's CURRENT row for the entry's job id
    row = live_registry.bus_row_for(entry, row, doctor_core.chain_job)
    _require_row(entry, row)
    stamp = time.time()
    inputs = entry.get("inputs") if isinstance(entry, Mapping) else None
    inputs = inputs if isinstance(inputs, Mapping) else {}
    allow_submit = bool(inputs.get("allow_submit", False))
    runner = wire(now=stamp)
    if runner is None:
        raise live_registry.Refused("disabled")
    decision, word = _decide_row(runner, row, now=stamp)
    action = str(decision.get("action") or "")
    entry_action = str(entry.get("action") or "")
    if entry_action and action != entry_action and action in EXECUTABLE:
        # The entry's action holds the authority (its handler, its matrix row, its
        # rule): a row that moved between decide and execute must not settle under
        # ANOTHER executable action (review 2026-11-10, high) -- refused fail-closed,
        # and the next tick re-emits a fresh entry under its own authority.
        raise live_registry.Refused("row_moved")
    if action == ACT_DISPATCH and not allow_submit:
        # fail closed: the entry's plan showed no submit for this sweep
        raise live_registry.Refused("capped")
    result = runner._execute(row, decision)
    return {
        "executed": action in EXECUTABLE and result is not None,
        "action": action or gap.NONE,
        "closure": word,
        "detail": str(decision.get("detail") or "")[:300],
        "settled": bool(isinstance(result, Mapping) and result.get("settled")),
        "plan": _plan_projection(decision),
    }


def _handler_for(action: str) -> Any:
    """This loop's live handler for one executable action (they share the core)."""

    def handler(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Any:
        return _apply(client, entry, row)

    handler.__name__ = f"apply_{action}"
    return _guarded(handler)


for _action in EXECUTABLE:
    live_registry.register(LOOP, _action, _handler_for(_action))
