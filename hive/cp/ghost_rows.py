"""Lifecycle rows whose job is outside the bus listing (2026-11-07).

The runner's backfill only upserts the rows the bus listing returns. The listing
is a newest-first window (``limit`` <= 1000) and the bus holds more jobs than
that, so two kinds of row froze in their phase (live 2026-11-06, 268 open rows,
196 absent from a 1000-row listing):

* **ghosts** -- the bus purged the job (``GET /v1/jobs/<id>`` answers 404): 44
  rows, among them 19 of mnemos' 19 ``queued`` rows and the mnemos lane's 17 h
  "blocker";
* **out-of-window rows** -- the job still exists (152 rows, mostly ``done`` work
  in ``awaiting_review``), but the row is never refreshed, so a review verdict
  that finished never lands on it (46 such rows had a finished review child in
  the listing).

One bounded pass per tick answers both from ``GET /v1/jobs/<id>``: a 404 closes
the row (terminal phase ``closed``, ``closure_reason = job_gone_from_bus`` and
the evidence in ``inputs_json``; the row is never deleted), a 200 hands the job
back to the backfill so the row refreshes. Absence from the listing alone is
never proof. Any other answer (5xx, 401/403, a transport error, a timeout) ends
the pass with nothing closed, so a bus outage closes nothing.

The sweep never probes a TERMINAL row (``closed`` is history), so a closed row
whose bus job retention purged later is never marked a ghost by it -- and the
disposition rules still decide on it (live 2026-11-12: ~24 closed rows were
"closed" again every tick; the admin API answered ``not_found`` for each). The
second way a row is settled is therefore the live call's own answer:
:func:`settle_gone_row` closes the row once with the SAME marker
(``closure_reason = job_gone_from_bus``, evidence ``source = admin_not_found``),
so the disposition population skips it from the next tick on. One marker, two
sources; both keep the row and its facts.
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Mapping
from typing import Any

GONE_REASON = "job_gone_from_bus"
#: ``closure_evidence.source`` of a row settled from a live admin call's ``not_found`` (the sweep's own
#: evidence carries ``http_status: 404`` instead)
ADMIN_NOT_FOUND = "admin_not_found"
#: phases a frozen row can sit in; merged/deployed/closed are left as history
TERMINAL_STATES = frozenset({"merged", "deployed", "closed"})
#: by-id reads one pass makes at most
PROBES_PER_PASS = 25
#: Rows in the supersession pass's phases (``hive.cp.supersede.PHASES``; a test pins the two equal) that carry no
#: ``own_head_sha`` yet. The backfill writes that fact only for the rows it sees, and an out-of-window row is seen
#: only through this probe, 25 a pass: after a deploy the pass was blind to the tail for hours (36 of 182 rows on
#: the first tick). These rows are probed first, in their own quota, and not again for an hour (a bus row that
#: records no head would otherwise be re-read every tick).
OWN_HEAD_STATES = frozenset(
    {"awaiting_review", "review_changes_requested", "stale_approval", "merge_ready", "stale_base"}
)
OWN_HEAD_PROBES_PER_PASS = 100
OWN_HEAD_REPROBE_S = 3600.0
#: wall-clock seconds one pass may spend on by-id reads (each is up to ``PROBE_TIMEOUT_S`` long; the quotas allow 125)
PROBE_BUDGET_ENV = "HIVE_CP_GHOST_PROBE_BUDGET_S"
DEFAULT_PROBE_BUDGET_S = 30.0
#: a read that overruns is a transport error (ends the pass), never a 404
PROBE_TIMEOUT_S = 5.0

#: probe outcomes
GONE = "gone"
PRESENT = "present"
UNREADABLE = "unreadable"

#: job id -> when this process last read it by id (rotates the candidates; a restart only resets the order)
LAST_PROBED: dict[str, float] = {}

Probe = Callable[[str], tuple[int | None, Mapping[str, Any] | None]]


def probe_outcome(status: int | None) -> str:
    """``gone`` only for HTTP 404; ``present`` for 2xx; anything else is ``unreadable``."""
    if status == 404:
        return GONE
    if status is not None and 200 <= status < 300:
        return PRESENT
    return UNREADABLE


def _num(value: Any, default: float) -> float:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else default


def absent_candidates(
    stored: Iterable[Mapping[str, Any]],
    jobs: Iterable[Mapping[str, Any]],
    *,
    limit: int = PROBES_PER_PASS,
    probed: Mapping[str, float] | None = None,
    head_limit: int = 0,
    now: float = 0.0,
) -> list[str]:
    """Non-terminal stored rows absent from the listing, at most ``limit``, best first.

    ``head_limit`` adds a SEPARATE quota of rows in :data:`OWN_HEAD_STATES` whose facts lack ``own_head_sha`` (and
    that were not read within :data:`OWN_HEAD_REPROBE_S`): they come first and do not use up ``limit``.

    A row whose review child IS in the listing comes first (its verdict lands once
    the row refreshes), then the least recently read, then the oldest phase entry.
    """
    probed = probed or {}
    listed: set[str] = set()
    parents: set[str] = set()
    for job in jobs:
        listed.add(str(job.get("id") or job.get("job_id") or ""))
        if str(job.get("kind") or "").startswith("review:") and job.get("parent_job_id"):
            parents.add(str(job["parent_job_id"]))
    picked = []
    headless = []
    for row in stored:
        job_id = str(row.get("job_id") or "")
        if not job_id or job_id in listed or str(row.get("state") or "") in TERMINAL_STATES:
            continue
        entry = (job_id not in parents, _num(probed.get(job_id), -1.0), _num(row.get("entered_at"), 0.0), job_id)
        if (
            head_limit > 0
            and str(row.get("state") or "") in OWN_HEAD_STATES
            and "own_head_sha" not in _facts(row.get("facts"))
            and now - _num(probed.get(job_id), float("-inf")) >= OWN_HEAD_REPROBE_S
        ):
            headless.append(entry)
            continue
        picked.append(entry)
    headless.sort()
    picked.sort()
    first = [entry[-1] for entry in headless[: max(0, int(head_limit))]]
    return first + [entry[-1] for entry in picked[: max(0, int(limit))]]


def gone_facts(
    facts: Mapping[str, Any], *, previous_state: str, now: float, evidence: Mapping[str, Any]
) -> dict[str, Any]:
    """The row's facts plus the ghost marker and the evidence it was settled on (nothing removed)."""
    out = dict(facts)
    out["closure_reason"] = GONE_REASON
    # the marker fields come last: a caller's evidence never overrides what the row was and when it was read
    out["closure_evidence"] = {**dict(evidence), "previous_state": previous_state, "probed_at": now}
    return out


def closure_facts(facts: Mapping[str, Any], *, previous_state: str, now: float, listed: int) -> dict[str, Any]:
    """The sweep's closure: the facts plus the 404 evidence (nothing removed)."""
    return gone_facts(
        facts, previous_state=previous_state, now=now, evidence={"http_status": 404, "absent_from_listing_of": listed}
    )


def http_probe(base_url: str, *, timeout: float = PROBE_TIMEOUT_S) -> Probe:
    """``GET {base_url}/v1/jobs/<id>`` -> ``(status, job)``; ``(None, None)`` on a transport error. GET only."""

    def probe(job_id: str) -> tuple[int | None, Mapping[str, Any] | None]:
        url = f"{base_url.rstrip('/')}/v1/jobs/{urllib.parse.quote(job_id, safe='')}"
        request = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - http(s), GET only
                status = int(response.status)
                body = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return int(exc.code), None
        except Exception:  # noqa: BLE001 - timeout / refused / DNS / bad JSON: unreadable, never "gone"
            return None, None
        return status, body if isinstance(body, Mapping) else None

    return probe


def _facts(raw: Any) -> dict[str, Any]:
    try:
        value = json.loads(raw) if raw else {}
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


async def _close_gone(conn, job_id: str, *, state: str, facts: Mapping[str, Any], now: float) -> int:
    """Close one row as a ghost (terminal ``closed``, owner disposition): the rows written (0 or 1).

    The guard on ``state`` keeps a transition that landed between the caller's read and this write from being
    overwritten; the guard missing is reported as 0, never as a close. A driver that does not report a row
    count (``rowcount`` absent or -1) is read as 1: the statement ran and nothing says it missed.
    """
    cursor = await conn.execute(
        "UPDATE lifecycle SET state = 'closed', owner = 'disposition', waiting_for = 'nothing', entered_at = ?, "
        "deadline_at = ?, escalate_at = NULL, inputs_json = ?, updated_at = ? WHERE job_id = ? AND state = ?",
        (now, now, json.dumps(facts, sort_keys=True), now, job_id, state),
    )
    count = getattr(cursor, "rowcount", -1)
    return int(count) if isinstance(count, int) and count >= 0 else 1


async def settle_gone_row(conn, job_id: str, *, now: float, evidence: Mapping[str, Any] | None = None) -> bool:
    """Settle one row whose job the bus's admin API answered ``not_found`` for: the ghost marker, once.

    ``not_found`` from ``/v1/admin/jobs/*`` means no row with that id in the bus's ``jobs`` table -- the same
    fact a by-id 404 proves -- so the row gets the sweep's marker (``closure_reason = job_gone_from_bus``) and
    the disposition population skips it from then on. ``evidence`` names the call that learned it (loop,
    action, rule); ``source = admin_not_found`` tells it from the sweep's 404. Returns True when THIS call
    settled the row; False for a row already settled, an unknown job id or a blank one. The caller commits.
    """
    job_id = str(job_id or "").strip()
    if not job_id:
        return False
    cursor = await conn.execute("SELECT state, inputs_json FROM lifecycle WHERE job_id = ?", (job_id,))
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    rows = list(rows or [])
    if not rows:
        return False
    state, raw = str(rows[0][0] or ""), rows[0][1]
    current = _facts(raw)
    if current.get("closure_reason") == GONE_REASON:
        return False
    facts = gone_facts(
        current, previous_state=state, now=now, evidence={**dict(evidence or {}), "source": ADMIN_NOT_FOUND}
    )
    if await _close_gone(conn, job_id, state=state, facts=facts, now=now) == 0:
        return False  # the row moved between the read and the write: that transition stands, nothing settled
    LAST_PROBED.pop(job_id, None)
    return True


async def reconcile_absent_rows(
    conn,
    jobs: list[Mapping[str, Any]],
    *,
    now: float,
    probe: Probe,
    limit: int = PROBES_PER_PASS,
    to_thread: Callable[..., Any] | None = None,
    probed: dict[str, float] | None = None,
    budget_s: float | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """One bounded pass: close the absent rows the bus answers 404 for, return the ones it still has.

    ``jobs`` is the listing this tick read; an empty listing is not a readable
    snapshot and the pass does nothing. The returned jobs go to the backfill with
    the listing. The caller commits.
    """
    probed = LAST_PROBED if probed is None else probed
    report: dict[str, Any] = {"probed": 0, "closed": 0, "refreshed": 0, "stopped": None, "closed_ids": []}
    fetched: list[dict[str, Any]] = []
    if not jobs:
        report["stopped"] = "empty_listing"
        return report, fetched
    cursor = await conn.execute("SELECT job_id, state, entered_at, inputs_json FROM lifecycle")
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    stored = {
        str(r[0]): {"job_id": str(r[0]), "state": str(r[1] or ""), "entered_at": r[2], "facts": r[3]}
        for r in rows or []
    }
    for stale in [key for key in probed if stored.get(key, {}).get("state", "closed") in TERMINAL_STATES]:
        probed.pop(stale, None)  # keep the rotation memory to rows that can still be read
    # every read first, then every write: no write transaction is held open across a bus call
    gone: list[str] = []
    if budget_s is None:
        try:
            budget_s = float(os.environ.get(PROBE_BUDGET_ENV) or DEFAULT_PROBE_BUDGET_S)
        except ValueError:
            budget_s = DEFAULT_PROBE_BUDGET_S
    started = clock()
    for job_id in absent_candidates(
        stored.values(), jobs, limit=limit, probed=probed, head_limit=OWN_HEAD_PROBES_PER_PASS, now=now
    ):
        if clock() - started >= budget_s:
            # a slow bus costs this pass its tail, never the tick its cadence; what was read is kept
            report["stopped"] = "time_budget"
            break
        status, body = await to_thread(probe, job_id) if to_thread is not None else probe(job_id)
        report["probed"] += 1
        probed[job_id] = now
        outcome = probe_outcome(status)
        if outcome == UNREADABLE:
            # the bus is not answering cleanly: close nothing this pass, not even an earlier 404
            report["stopped"] = f"probe_unreadable:{status}"
            gone = []
            break
        if outcome == GONE:
            gone.append(job_id)
        elif body is not None and str(body.get("id") or "") == job_id:
            fetched.append(dict(body))
            report["refreshed"] += 1
    for job_id in gone:
        row = stored[job_id]
        facts = closure_facts(_facts(row["facts"]), previous_state=row["state"], now=now, listed=len(jobs))
        if await _close_gone(conn, job_id, state=row["state"], facts=facts, now=now) == 0:
            continue  # the row moved since this pass read it: not closed, read again next pass
        probed.pop(job_id, None)
        report["closed"] += 1
        report["closed_ids"].append(job_id)
    return report, fetched
