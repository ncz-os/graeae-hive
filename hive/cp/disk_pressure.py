"""Worker disk pressure: the doctor's disk pass as pool-manager decisions with an executor (row 24).

The legacy doctor (``hive/workers/doctor_disk.py``, ``run_disk_pass``) read
every worker heartbeat's disk and reaper facts, asked a managed host above
``HIVE_DOCTOR_REAP_PCT`` for a reap through the bus's host-maintenance route
(the worker honours it between jobs), and when a reap was ineffective or the
host stayed above ``HIVE_DOCTOR_REAP_HARD_PCT`` after its attempts it drained
the host and filed one ``needs_human`` decision. The pool manager had the
drain and quarantine as decisions only.

This module keeps the doctor's reading of the fleet by import -- the per-host
view is :func:`hive.workers.doctor_disk.host_view`, the thresholds and the
escalation rule are ``doctor_disk``'s own -- and splits the pass the way every
control-plane loop is split:

* :func:`decide` is pure: ``(view, history, now) -> entries``, one
  ``request_reap`` per hot managed host (at most ``MAX_PER_SWEEP`` a tick,
  hottest first), ``drain_host`` plus an ``ask_human`` question when the
  doctor would have escalated, and a ``wait`` observation
  (``disk_pressure_recovered``) when a host with an open episode is back under
  the threshold;
* the per-host episode the doctor kept in its durable store (attempts, last
  request, escalation) is read from the executor's own records in the
  ``decisions`` table (:func:`history`): an executed ``request_reap`` is an
  attempt, the newest ``disk_pressure_recovered`` observation closes the
  episode, an executed ``drain_host`` or a recorded question is the
  escalation;
* :func:`request_reap` and :func:`drain_host` are the live handlers
  (``POST /v1/admin/hosts/{host}/maintenance``), registered for the
  ``pool_manager`` loop. They are executable, not permitted: inert until the
  action is on ``HIVE_CP_LIVE_ACTIONS_POOL_MANAGER``; the executor's per-host
  cooldown (``HIVE_CP_LIVE_COOLDOWN_S``, 1800 s by default, the doctor's
  request interval) and hourly budget apply on top.

Host-scoped entries carry ``job_id`` ``host:<name>`` so the executor's gates
(which key on the job id) work per host. ``HIVE_CP_DISK_PRESSURE=0`` turns
the stage off. Lane B has no host, but the handlers still refuse a row the
lane-B rule names, like every other handler.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping
from typing import Any

from hive.cp import bus_client, live_registry
from hive.workers import doctor_disk

LOOP = "pool_manager"
ACT_REAP = "request_reap"
ACT_DRAIN = "drain_host"
ACT_ASK = "ask_human"
ACT_WAIT = "wait"
RULE_PRESSURE = "disk_pressure"
RULE_ESCALATED = "disk_pressure_escalated"
RULE_RECOVERED = "disk_pressure_recovered"
ENV = "HIVE_CP_DISK_PRESSURE"
HOST_KEY_PREFIX = "host:"
#: the doctor's three options, verbatim (its ``decision_request`` payload)
ESCALATION_OPTIONS = (
    "free space by hand, then remove ~/.config/hive-worker/drain",
    "approve deleting the largest kept items",
    "leave the host drained",
)
_HISTORY_SQL = (
    "SELECT job_id, rule, action, mode, outcome_json, created_at FROM decisions "
    "WHERE loop = ? AND job_id LIKE ? AND created_at >= ? ORDER BY created_at"
)
#: how far back the episode ledger is read; the doctor's own marker TTL bounds it the same way
HISTORY_WINDOW_S = 7 * 86400.0


def enabled(env: Mapping[str, str] | None = None) -> bool:
    source = os.environ if env is None else env
    return str(source.get(ENV, "1")).strip().lower() not in {"0", "off", "false", "no"}


def host_key(host: str) -> str:
    return f"{HOST_KEY_PREFIX}{str(host or '').strip().lower()}"


def host_of_key(key: str) -> str:
    text = str(key or "")
    return text[len(HOST_KEY_PREFIX) :] if text.startswith(HOST_KEY_PREFIX) else ""


def _num(value: Any) -> float | None:
    return doctor_disk._num(value)


# ---------------------------------------------------------------------------
# the episode ledger: the executor's own records
# ---------------------------------------------------------------------------


def history_from_records(rows: Iterable[tuple], *, now: float) -> dict[str, dict[str, Any]]:
    """Per host ``{attempts, last_request_at, escalated_at}`` from decision rows.

    ``rows`` are ``(job_id, rule, action, mode, outcome_json, created_at)`` in
    time order. An attempt is an EXECUTED ``request_reap`` (``mode='live'``,
    ``outcome.executed`` true -- the same proof the executor's cooldown reads);
    a ``disk_pressure_recovered`` observation closes the episode, so attempts
    before it do not count (the doctor forgot its record when the host dropped
    under the threshold). The escalation is an executed ``drain_host`` or a
    recorded question on the escalation rule.
    """
    del now
    out: dict[str, dict[str, Any]] = {}
    for job_id, rule, action, mode, outcome_json, created_at in rows:
        host = host_of_key(job_id)
        if not host:
            continue
        rec = out.setdefault(host, {"attempts": 0, "last_request_at": None, "escalated_at": None})
        try:
            outcome = json.loads(outcome_json or "{}")
        except (TypeError, ValueError):
            outcome = {}
        executed = str(mode or "") == "live" and isinstance(outcome, Mapping) and outcome.get("executed") is True
        stamp = _num(created_at)
        if str(rule or "") == RULE_RECOVERED and str(action or "") == ACT_WAIT:
            # The doctor forgot only its per-host RECORD here (``state.forget(record_key(host))``); the
            # escalation marker is a separate key with its own TTL that recovery never cleared
            # (``_escalate`` reads ``escalate_key`` for ESCALATE_TTL_SEC). So ``escalated_at`` is kept: a
            # host that recovers and runs hot again inside the TTL is not drained and asked about twice.
            rec["attempts"] = 0
            rec["last_request_at"] = None
            continue
        if str(action or "") == ACT_REAP and executed:
            rec["attempts"] += 1
            rec["last_request_at"] = stamp
        elif str(rule or "") == RULE_ESCALATED and (str(action or "") == ACT_ASK or (action == ACT_DRAIN and executed)):
            rec["escalated_at"] = stamp
    return out


async def history(conn: Any, *, now: float) -> dict[str, dict[str, Any]]:
    """The episode ledger from the store (an absent table is an empty ledger)."""
    try:
        cursor = await conn.execute(_HISTORY_SQL, (LOOP, f"{HOST_KEY_PREFIX}%", float(now) - HISTORY_WINDOW_S))
        rows = cursor.fetchall()
        if hasattr(rows, "__await__"):
            rows = await rows
    except Exception:  # noqa: BLE001 - no table, no episode
        return {}
    return history_from_records([tuple(row) for row in rows or []], now=now)


# ---------------------------------------------------------------------------
# the decision
# ---------------------------------------------------------------------------


def _doctor_record(rec: Mapping[str, Any]) -> dict[str, Any]:
    """The doctor's per-host record shape, so its escalation rule can be reused as is."""
    last = rec.get("last_request_at")
    return {"attempts": int(rec.get("attempts") or 0), "last_request": last, "last_request_local": last}


def _entry(host: str, rule: str, action: str, tier: str, inputs: dict[str, Any], outcome: dict[str, Any]) -> dict:
    return {
        "job_id": host_key(host),
        "rule": rule,
        "action": action,
        "tier": tier,
        "inputs": {"host": host, **inputs},
        "outcome": outcome,
    }


def _inputs(info: Mapping[str, Any], rec: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "disk_pct": info.get("disk_pct"),
        "source": info.get("source"),
        "threshold_pct": doctor_disk.REAP_PCT,
        "hard_pct": doctor_disk.HARD_PCT,
        "attempts": int(rec.get("attempts") or 0),
        "last_request_at": rec.get("last_request_at"),
        "reaper_last_run": info.get("reaper_last_run"),
        "reap_request_honored": info.get("reap_request_honored"),
        "reap_ineffective": bool(info.get("reap_ineffective")),
        "build_busy": info.get("build_busy") or "",
        "draining": bool(info.get("draining")),
        "workers": info.get("workers"),
    }


def _evidence(info: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "top_consumers": list(info.get("top_consumers") or [])[:5],
        "reaper_freed_bytes": info.get("reaper_freed_bytes"),
        "disk_pct_before": info.get("disk_pct_before"),
        "disk_pct_after": info.get("disk_pct_after"),
    }


def decide(
    view: Mapping[str, Mapping[str, Any]],
    history: Mapping[str, Mapping[str, Any]],
    *,
    now: float,
    max_per_tick: int | None = None,
    env: Mapping[str, str] | None = None,
) -> list[dict[str, Any]]:
    """The doctor's ``DiskPass.run`` as entries, hottest host first; pure."""
    if not enabled(env):
        return []
    cap = doctor_disk.MAX_PER_SWEEP if max_per_tick is None else max(0, int(max_per_tick))
    pass_rules = doctor_disk.DiskPass(state=None, request=None, now=now, dry_run=True)
    out: list[dict[str, Any]] = []
    used = 0
    for info in sorted(view.values(), key=lambda i: (-(i.get("disk_pct") or 0.0), str(i.get("host")))):
        host = str(info.get("host") or "")
        if not host:
            continue
        pct = _num(info.get("disk_pct"))
        rec = dict(history.get(host) or {})
        if pct is None or pct <= doctor_disk.REAP_PCT:
            if rec.get("attempts") or rec.get("last_request_at"):
                out.append(
                    _entry(
                        host,
                        RULE_RECOVERED,
                        ACT_WAIT,
                        "automatic",
                        _inputs(info, rec),
                        {
                            "reason": f"disk {pct if pct is not None else 'unknown'}% is under {doctor_disk.REAP_PCT:.0f}%: the episode is over"
                        },
                    )
                )
            continue
        if not info.get("managed"):
            continue  # excluded host or no live worker: report-only, as the doctor had it
        why = pass_rules._escalation_reason(dict(info), _doctor_record(rec))  # noqa: SLF001 - the doctor's rule, reused
        if why:
            escalated = _num(rec.get("escalated_at"))
            if escalated is not None and now - escalated < doctor_disk.ESCALATE_TTL_SEC:
                continue
            inputs = _inputs(info, rec)
            drain = "already draining" if info.get("draining") else "drain requested"
            if not info.get("draining"):
                out.append(
                    _entry(
                        host,
                        RULE_ESCALATED,
                        ACT_DRAIN,
                        "automatic",
                        {**inputs, "why": why},
                        {"evidence": _evidence(info)},
                    )
                )
            question = (
                f"{host}: {why}; {drain}. Free space by hand or approve deleting the largest kept items, "
                "then remove the drain marker."
            )
            out.append(
                _entry(
                    host,
                    RULE_ESCALATED,
                    ACT_ASK,
                    "needs_approval",
                    {**inputs, "why": why},
                    {
                        "question": question[:400],
                        "human": "operator",
                        "options": list(ESCALATION_OPTIONS),
                        "drain": drain,
                        "evidence": _evidence(info),
                    },
                )
            )
            continue
        if int(rec.get("attempts") or 0) >= doctor_disk.MAX_ATTEMPTS:
            continue  # attempts spent under the hard line: the doctor waited
        last_run = _num(info.get("reaper_last_run"))
        if last_run is not None and now - last_run < doctor_disk.RECENT_SEC:
            continue  # the worker reaped on its own just now
        last_req = _num(rec.get("last_request_at"))
        if last_req is not None and now - last_req < doctor_disk.REQUEST_EVERY_SEC:
            continue  # asked recently
        if info.get("build_busy"):
            continue  # a build or pipeline holds the host; the worker would not reap
        if used >= cap:
            break
        used += 1
        reason = f"disk {pct:.1f}% used on {host} (threshold {doctor_disk.REAP_PCT:.0f}%)"
        out.append(
            _entry(
                host,
                RULE_PRESSURE,
                ACT_REAP,
                "automatic",
                _inputs(info, rec),
                {"reason": reason, "attempt": int(rec.get("attempts") or 0) + 1, "evidence": _evidence(info)},
            )
        )
    return out


async def tick_entries(conn: Any, bus: Any, *, now: float) -> list[dict[str, Any]]:
    """The disk decisions for one pool-manager tick: the tick's agent listing in, entries out."""
    if not enabled():
        return []
    reader = getattr(bus, "agents", None)
    agents = reader() if callable(reader) else []
    if not agents:
        return []
    view = doctor_disk.host_view(list(agents), now=now)
    return decide(view, await history(conn, now=now), now=now)


# ---------------------------------------------------------------------------
# the handlers
# ---------------------------------------------------------------------------


def _guard(entry: Mapping[str, Any], row: Mapping[str, Any]) -> tuple[str, Mapping[str, Any]]:
    if not enabled():
        raise live_registry.Refused("disk_pressure_disabled")
    row = row if isinstance(row, Mapping) else {}
    if row.get("lane_b_excluded") or bus_client.exclusion_reason(row):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    inputs = entry.get("inputs") if isinstance(entry.get("inputs"), Mapping) else {}
    host = str(inputs.get("host") or host_of_key(str(entry.get("job_id") or "")) or "").strip().lower()
    if not host:
        raise live_registry.Refused("no_host")
    if host in doctor_disk.EXCLUDE_HOSTS:
        raise live_registry.Refused("excluded_host")
    pct = _num(inputs.get("disk_pct"))
    if pct is None or pct <= doctor_disk.REAP_PCT:
        raise live_registry.Refused("below_threshold")
    return host, inputs


def request_reap(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Ask one host's workers to reap scratch (the worker runs the reaper between jobs)."""
    host, inputs = _guard(entry, row)
    pct = _num(inputs.get("disk_pct")) or 0.0
    reason = f"control plane: disk {pct:.1f}% used on {host} (threshold {doctor_disk.REAP_PCT:.0f}%)"
    return client.request_host_maintenance(host, reap=True, reason=reason[:200])


def drain_host(client: Any, entry: Mapping[str, Any], row: Mapping[str, Any]) -> Mapping[str, Any]:
    """Drain one host whose disk the reaper could not free (the worker writes its drain marker)."""
    host, inputs = _guard(entry, row)
    if inputs.get("draining"):
        raise live_registry.Refused("already_draining")
    why = str(inputs.get("why") or f"disk {_num(inputs.get('disk_pct')) or 0.0:.1f}% could not be reaped")
    return client.request_host_maintenance(host, drain=True, reason=f"control plane: {why}"[:200])


live_registry.register(LOOP, ACT_REAP, request_reap)
live_registry.register(LOOP, ACT_DRAIN, drain_host)
