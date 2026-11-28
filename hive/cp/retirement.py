"""Read-only legacy-doctor retirement gate. This module never stops a service.

Supply the old doctor's *actual* actionable rows from a complete report-only
sweep and the new loop decisions from the same snapshot. Do not substitute all
backlog rows, or just rows the new loops already know how to handle.

Coverage is counted from what a loop may actually DO, not from what its registry
merely holds (ADR-D-HCP7 §2.3, operator 2026-11-08). A handler that is
registered but that the loop's allow-list refuses is never executed (the
executor answers ``action_not_allowed``), so it proves nothing about parity: the
decision it would perform is a GAP. An action counts as covered only when

* the row is not lane B and carries no mode override and no refusal/error (as before);
* the action is one the loop may act on: ``ask_human`` (a recorded question, never
  executed) or an executable action that is BOTH registered in
  :mod:`hive.cp.live_registry` AND in the loop's allow-list
  (``HIVE_CP_LIVE_ACTIONS_<LOOP>``; the disposition loop also reads the
  un-suffixed ``HIVE_CP_LIVE_ACTIONS``, exactly as the executor does).

The allow-list is read through :mod:`hive.cp.bus_client`, so the gate and the
executor cannot disagree about what a live loop is allowed to run.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from hive.cp import bus_client, live_registry


def decision_row(entry: Mapping[str, Any]) -> str:
    """The ROW a decision was made for, which is not always its ``job_id``.

    A restart decision is keyed on ``restart:<host>:<service>`` (the approval
    row and the executor's cooldown both bind to that key) and names its row in
    ``inputs.row_id``; a deploy decision carries the approval key. Coverage is
    per ROW, so both the parity report and the question dedup must read the row
    id, not the key -- otherwise a restart decision covers no row at all.
    """
    inputs = entry.get("inputs")
    row_id = inputs.get("row_id") if isinstance(inputs, Mapping) else None
    stamp = str(row_id or "").strip()
    return stamp or str(entry.get("job_id") or "")


def covered_reason(
    entry: Mapping[str, Any],
    *,
    env: Mapping[str, str] | None = None,
    allowed: frozenset[str] | None = None,
) -> str:
    """Why this decision covers its row, or ``""`` when it does not (the row is a gap).

    The two reasons a decision covers a row: it is a question (``ask_human``
    with a question text), or it is an executable action that is BOTH registered
    in the registry AND enabled by that loop's allow-list. A registered handler
    the allow-list refuses is never executed, so it proves nothing. The entry's
    own ``allowed`` (when a caller supplies one) overrides the env read -- one
    place, so a snapshot can be replayed without the operator's env.
    """
    action = str(entry.get("action") or "")
    loop = str(entry.get("loop") or "")
    outcome = entry.get("outcome") if isinstance(entry.get("outcome"), Mapping) else {}
    if action == "ask_human":
        return "question" if bool(outcome.get("question")) else ""
    if live_registry.handler_for(loop, action) is None:
        return ""
    permitted = action in allowed if allowed is not None else bus_client.loop_allows(action, env, loop=loop)
    if not permitted:
        return ""
    return "executable"


def parity_report(
    *,
    candidates: Iterable[Mapping[str, Any]],
    decisions: Iterable[Mapping[str, Any]],
    generated_at: float,
    now: float,
    complete: bool,
    enabled: bool = False,
    max_age_s: float = 120,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    expected = {
        str(row.get("id") or row.get("job_id") or "")
        for row in candidates
        if not row.get("lane_b_excluded") and not bus_client.exclusion_reason(row)
    }
    # A handler's EXISTENCE is not coverage (doctor-port review, 2026-11-08): an
    # operator allow-list that does not carry the action (or a loop with no list
    # at all) leaves it inert, so the legacy row is still only the doctor's. The
    # entry's own ``allowed``, when a caller supplies it, overrides the read --
    # one place, so a snapshot can be replayed without the operator's env.
    allowed_by_loop = {
        str(entry.get("loop") or ""): (
            None
            if entry.get("allowed") is None
            else frozenset(str(a).strip() for a in entry.get("allowed") or () if str(a).strip())
        )
        for entry in decisions
    }
    covered = set()
    not_allowed: dict[str, int] = {}
    for entry in decisions:  # a registered handler counts ONLY if the loop's allow-list names it
        action = str(entry.get("action") or "")
        outcome = entry.get("outcome") or {}
        if not isinstance(outcome, Mapping) or outcome.get("live_refused") or outcome.get("error"):
            continue
        if entry.get("mode_override") or entry.get("tier") == "never_automatic":
            continue
        reason = covered_reason(entry, env=env, allowed=allowed_by_loop.get(str(entry.get("loop") or "")))
        if reason:
            covered.add(decision_row(entry))
        elif live_registry.handler_for(str(entry.get("loop") or ""), action) is not None:
            # registered but refused by the loop's allow-list: a handler nobody may
            # run proves nothing, and counting it is the coverage gap this fixes.
            key = f"{entry.get('loop') or '?'}:{action}"
            not_allowed[key] = not_allowed.get(key, 0) + 1
    gaps = sorted(expected - covered)
    fresh = 0 <= now - generated_at <= max_age_s
    return {
        "old_doctor_candidates": len(expected),
        "old_doctor_only": gaps,
        "registered_not_allowed": dict(sorted(not_allowed.items())),
        "complete": bool(complete),
        "fresh": fresh,
        "retirement_allowed": bool(enabled and complete and fresh and not gaps and "" not in expected),
    }
