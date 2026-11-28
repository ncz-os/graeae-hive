"""Bus-side glue for the placer (WORK-BREAKDOWN ranks 12 and 14).

``hive.cp.placer`` is pure; this module reads and writes the SQLite bus:

* ``prepare_claim`` runs inside the ``/v1/jobs/next`` transaction. It loads
  the asking host's capabilities and every candidate's ``requirements`` /
  ``failed_hosts`` / ``eligible_hosts``, and decides per candidate whether
  THIS host may take it (``host_decision``) and why the job is or is not
  placeable fleet-wide (``Scheduler._candidates`` over all known hosts).
  In ``dry_run`` the claim loop ignores the answer and only the record is
  kept; in ``live`` a refused candidate is skipped, so a job that failed on a
  host is re-offered to a different capable host.
* ``record_outcome`` runs inside the ``PATCH /v1/jobs/{id}`` transaction and
  appends the host to the job's ``failed_hosts`` (live) or records that it
  would (dry_run); host faults bump the host's backoff ledger.
* ``apply_pin_conversion`` is the rank 14 converter: dry-run report by
  default, writes ``requirements`` only when ``apply=True``. It clears
  ``eligible_hosts`` only where that is safe (HCP-12, 2026-11-07): the claim
  path (``hive/bus/domain/eligibility.py``) filters on ``eligible_hosts`` and
  never reads ``requirements``, so a pin whose requirement is NOT empty keeps
  its pin beside the new requirement; only a pin to interchangeable hosts (an
  empty requirement, for a kind that derives none, over a known fleet of at
  least ``HIVE_CP_PIN_CONVERT_MIN_HOSTS`` hosts) is removed. Lane-B rows are
  never touched. ``POST /v1/admin/cp/pins/convert`` calls it.

Every write is skipped when ``HIVE_LOOP_PLACER_MODE`` is ``off`` (the
default), and the new job columns are nullable, so a bus with the flag off
behaves exactly as before.

Two stores. ``jobs`` (``requirements``, ``failed_hosts``, ``placement_reason``,
``status``) and ``agents`` are bus tables, read and written through the
caller's bus connection -- the claim transaction. ``host_caps`` and
``decisions`` are control-plane tables, reached through
:func:`hive.cp.store.cp_connection`. On the reference backend that store *is*
the bus database, so one connection serves both and passing the bus ``db`` in
as the control-plane connection is correct. On a translated backend (oracle
live) it is the control-plane file: then the bus connection is never used for
them. The dual-connection rule is in :func:`cp_scope`: both are never held at
once -- the bus read/write finishes first, then the control-plane connection
opens (on sqlite both are the same file, where an open write transaction on
one would block the other).

A control-plane store failure never blocks a claim. Reading ``host_caps``
fails => every host falls back to the compatibility default row and the claim
is allowed; writing a decision fails => the write is dropped and the bus-side
``placement_reason`` still lands. The degraded verdict is recorded once
(``action='would_refuse'``, ``reason='degraded:cp_store_unavailable'``) so an
operator can see it in ``GET /v1/cp/decisions``, and the reason text carries
``degraded:cp_store_unavailable``.

``HIVE_LOOP_PLACER_MODE`` is still the only switch: ``off`` returns before
the first await and touches neither store.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sqlite3
import time
import uuid
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any

from hive.core import role_slots
from hive.cp import gpu_slots
from hive.cp import host_caps as _hc
from hive.cp.lifecycle import DDL as _LIFECYCLE_DDL
from hive.cp.placer import (
    BACKOFF_SCHEDULE_S,
    Decision,
    HostState,
    Job,
    Reason,
    Scheduler,
    derivation_rows,
    derive_requirement,
    host_decision,
    pin_conversion_report,
    placer_mode,
    requirement_to_json,
)
from hive.cp.store import cp_connection as _store_cp_connection
from hive.cp.store import uses_file_store as _uses_file_store

LOOP = "placer"
TIER = "automatic"
_CHUNK = 400

#: Outcome reason recorded when the control-plane store could not answer and
#: the placer degraded to "allow" (never block a claim on the side store).
DEGRADED = "degraded:cp_store_unavailable"


def _file_store() -> bool:
    """True when the control-plane tables live outside the bus connection."""
    return _uses_file_store()


def _bus_writer(bus_db: Any) -> Any:
    """``async (text, job_id)`` writing ``jobs.placement_reason`` on a bus
    connection.

    The caller owns the connection: on the reference backend it is the claim
    transaction, still open when ``finish_bus`` runs (one connection, the
    store IS the bus database); on the file store the caller has committed and
    released that transaction, so it hands ``finish_bus`` a fresh bus
    connection. ``jobs`` is a bus table either way -- this never touches the
    control-plane store.

    It deliberately does NOT commit: the connection belongs to the caller,
    whose claim transaction must stay atomic (the router commits once, after
    the claim and the reason writes together). Committing here would split
    that transaction in two.
    """

    async def write(text: str, job_id: str) -> None:
        await bus_db.execute(
            "UPDATE jobs SET placement_reason=? WHERE id=? AND status IN ('queued', 'offered', 'claimed')",
            (text, job_id),
        )

    return write


def _unique_ids(ids: Sequence[str]) -> list[str]:
    """Candidate ids, de-duplicated, order kept (one row per id is written)."""
    return list(dict.fromkeys(str(job_id) for job_id in ids))


@asynccontextmanager
async def cp_scope(bus_db: Any) -> AsyncIterator[Any]:
    """The connection the control-plane tables live on.

    Called only after the caller's bus read/write has finished, so the two are
    never held at once. On the reference backend the control plane is served
    from the bus database itself: the caller's ``bus_db`` is the store (that is
    today's behaviour, one connection for everything). On every other backend
    (:func:`hive.cp.store.uses_file_store`) the store is its own file and
    ``bus_db`` is never used for it.

    ``bus_db=None`` is allowed when the caller has no connection to lend (the
    claim transaction has already committed and closed): the reference backend
    then opens a fresh bus connection, which is the same database. It never
    yields ``None`` -- the control-plane writes need a live connection.
    """
    if not _uses_file_store():
        if bus_db is not None:
            yield bus_db
            return
        from hive.bus.deps import connect_db  # local import: avoids a cycle via hive.bus

        async with connect_db() as conn:
            yield conn
        return
    async with _store_cp_connection() as conn:
        yield conn


def _json_list(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return []
    return [str(x) for x in raw] if isinstance(raw, list) else []


def host_from_urn(urn: str | None) -> str:
    parts = (urn or "").split(":")
    return parts[3].lower() if len(parts) > 3 else ""


async def ensure_schema(db: Any) -> None:
    """``host_caps`` plus the lifecycle ``decisions`` table (both additive).

    Both are control-plane tables: call it on a :func:`cp_scope` connection,
    never on the bus transaction of a translated backend.
    """
    await _hc.ensure_schema(db)
    for statement in _hc.ddl_statements(_LIFECYCLE_DDL):
        await db.execute(statement)


async def record_decision(
    db: Any,
    *,
    job_id: str | None,
    rule: str,
    action: str,
    mode: str,
    inputs: Mapping[str, Any],
    outcome: Mapping[str, Any],
    now: float,
) -> str:
    decision_id = uuid.uuid4().hex
    await db.execute(
        "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (decision_id, job_id, LOOP, rule, action, TIER, mode, json.dumps(dict(inputs)), json.dumps(dict(outcome)), now),
    )
    return decision_id


# ------------------------------------------------------------- claim path
async def _load_job_rows(db: Any, ids: Sequence[str]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    base_cols = (
        "id",
        "kind",
        "repo",
        "project",
        "priority",
        "started_at",
        "requirements",
        "failed_hosts",
        "eligible_hosts",
        "placement_reason",
    )
    # ``preferred_models`` is the pool route fact (PRIORITY 0, 2026-11-08). An
    # older/characterisation schema may not carry it: fall back to the base
    # columns and treat the route as unknown (no cap applied for that row).
    try:
        rows, cols = await _select_rows(db, base_cols + ("preferred_models",), ids)
    except sqlite3.OperationalError:  # a missing optional column must not block a claim
        rows, cols = await _select_rows(db, base_cols, ids)
    has_preferred = "preferred_models" in cols
    for raw in rows:
        row = dict(zip(cols, raw, strict=True))
        if not has_preferred:
            # An older schema cannot answer the route: never read that as "unpinned",
            # which would count every job against the GPU pool cap.
            row["preferred_models"] = ["__unknown__"]
        out[row["id"]] = row
    return out


async def _select_rows(db: Any, cols: Sequence[str], ids: Sequence[str]) -> tuple[list[Any], Sequence[str]]:
    rows: list[Any] = []
    for start in range(0, len(ids), _CHUNK):
        chunk = list(ids[start : start + _CHUNK])
        marks = ", ".join("?" for _ in chunk)
        async with await db.execute(f"SELECT {', '.join(cols)} FROM jobs WHERE id IN ({marks})", chunk) as cur:
            rows.extend(await cur.fetchall())
    return rows, cols


def _job_from_row(row: Mapping[str, Any]) -> Job:
    pins = _json_list(row.get("eligible_hosts"))
    pins = [p for p in pins if p != "*"]
    return Job(
        id=str(row["id"]),
        tenant=str(row.get("repo") or row.get("project") or "default"),
        priority=int(row.get("priority") or 0),
        requirement=derive_requirement(row.get("kind"), row.get("requirements")),
        submitted_at=float(row.get("started_at") or 0.0),
        failed_hosts={h.lower() for h in _json_list(row.get("failed_hosts"))},
        eligible_hosts={p.lower() for p in pins} if pins else None,
    )


def _fleet_reason(job: Job, hosts: Iterable[HostState], now: float) -> Decision:
    scheduler = Scheduler(list(hosts))
    candidates, reason, detail = scheduler._candidates(job, now)
    if candidates:
        return Decision(job.id, None, Reason.PLACED, ",".join(sorted(h.caps.host for h in candidates)))
    return Decision(job.id, None, reason, detail)


class ClaimPlacement:
    """Per-request placer verdicts for one ``/v1/jobs/next`` call."""

    def __init__(
        self,
        *,
        mode: str,
        agent_host: str,
        now: float,
        degraded: str | None = None,
        write_bus: Any = None,
        route_model: str | None = None,
    ) -> None:
        self.mode = mode
        self.agent_host = agent_host
        self.now = now
        #: The claiming worker's registered route model: the pool role a claim
        #: lands on is the worker's, not the first role in spill order.
        self.route_model = route_model
        #: Why the verdicts were not evaluated (``DEGRADED``), or ``None``.
        self.degraded = degraded
        #: ``async (text, job_id)`` writing ``jobs.placement_reason`` on the bus;
        #: set by :func:`prepare_claim`, used only on the degraded path.
        self.write_bus = write_bus
        self.rows: dict[str, dict[str, Any]] = {}
        #: Worker host names from the claim transaction's ``agents`` read.
        self.worker_hosts: set[str] = {agent_host}
        #: The job this request claimed (``placement_reason`` = ``placed:<host>``).
        self.claimed_id: str | None = None
        self.host_verdicts: dict[str, Decision] = {}
        self.fleet_verdicts: dict[str, Decision] = {}
        self.jobs: dict[str, Job] = {}
        #: ``placement_reason`` each row had before ``finish_bus`` wrote this
        #: pass's text, so ``_record`` still writes the decision for this
        #: request on the file store (where the bus write lands first).
        self._pre_bus: dict[str, str | None] = {}
        #: Per-role GPU pool caps for the backend claim guard (PRIORITY 0);
        #: role name -> cap, 0 blocks, None = no enforcement for that role.
        self.pool_caps: dict[str, int | None] = {}

    async def evaluate(self) -> ClaimPlacement:
        """Read ``host_caps`` from the control-plane store and decide.

        Call it after the claim transaction that :func:`prepare_claim` used has
        finished, so the two stores are never held at once. A store failure
        degrades the placement (allow every claim) and records why instead of
        raising.
        """
        try:
            async with cp_scope(None) as conn:
                await _evaluate_on(conn, self, now=self.now)
        except Exception:  # noqa: BLE001 - a broken store must never block a claim
            self._degrade()
        return self

    def _degrade(self) -> None:
        """No verdicts: allow everything and say why (recorded by ``finalize``)."""
        self.degraded = DEGRADED
        self.host_verdicts.clear()
        self.fleet_verdicts.clear()

    def allows(self, job_id: str) -> bool:
        """Live: may this host take the job? Dry run: always yes (record only).

        A degraded placement has no verdicts: it allows, because a side-store
        failure must never block a claim.
        """
        if self.mode != "live" or self.degraded is not None:
            return True
        verdict = self.host_verdicts.get(job_id)
        return verdict is None or verdict.reason == Reason.PLACED

    def refusal(self, job_id: str) -> str | None:
        if self.degraded is not None:
            return None
        verdict = self.host_verdicts.get(job_id)
        if verdict is None or verdict.reason == Reason.PLACED:
            return None
        return verdict.reason.value

    def _reason_text(self, job_id: str, claimed: bool) -> str:
        if self.degraded is not None:
            return f"{self.degraded}:{'placed' if claimed else 'allowed'}:{self.agent_host}"
        if claimed:
            return f"placed:{self.agent_host}"
        fleet = self.fleet_verdicts[job_id]
        if fleet.reason == Reason.PLACED:
            mine = self.host_verdicts[job_id]
            if mine.reason == Reason.PLACED:
                return f"placeable:{fleet.detail}"
            return f"placeable:{fleet.detail};refused_here:{mine.reason.value}"
        return fleet.reason.value if not fleet.detail else f"{fleet.reason.value}:{fleet.detail}"[:500]

    def _degraded_decision(self, job_id: str, row: Mapping[str, Any], text: str) -> tuple[str, str, dict, dict]:
        """(rule, action, inputs, outcome) for a claim made without a verdict."""
        action = "would_refuse" if self.mode == "dry_run" else "allowed"
        return (
            "placement:degraded",
            action,
            {
                "host": self.agent_host,
                "kind": row.get("kind"),
                "degraded": self.degraded,
            },
            {
                "host_reason": self.degraded,
                "host_detail": "the control-plane store could not be read; the claim was allowed",
                "fleet_reason": self.degraded,
                "fleet_detail": "the control-plane store could not be read; the claim was allowed",
                "placement_reason": text,
            },
        )

    def _is_claimed(self, job_id: str, bus_claimed: str | None) -> bool:
        """Claimed here and not yet written: the bus claim, or the bus claim
        this pass is about to make (file store: the claims go first)."""
        return job_id == self.claimed_id or (job_id == bus_claimed and self.claimed_id is None)

    def _text(self, job_id: str, bus_claimed: str | None) -> str:
        return f"{self.mode}:{self._reason_text(job_id, self._is_claimed(job_id, bus_claimed))}"

    def bind_bus(self, bus_db: Any) -> None:
        """Bind the bus connection the reason writes land on.

        Called by the caller that owns the claim transaction: on both backends
        ``finish_bus`` runs while that transaction is still open, so it writes
        ``jobs.placement_reason`` through it (``jobs`` is a bus table).
        """
        self.write_bus = _bus_writer(bus_db)

    async def finish_bus(self, *, claimed_id: str | None, claimed: bool = True) -> None:
        """Write ``jobs.placement_reason`` for every changed candidate, on the bus.

        The last step of one claim request, with the caller's bus connection
        still open: every candidate takes its reason text and the claimed row
        takes ``placed:<host>``, so the claim loop reads the final text back.
        A failure here is the caller's to handle (it is a bus write): the
        caller runs it after the claim has committed and ignores the error.
        """
        if self.write_bus is None:
            # No bus connection bound: the caller records reasons itself.
            self.claimed_id = claimed_id if claimed else None
            return
        self.claimed_id = claimed_id if claimed else None
        for job_id, row in self.rows.items():
            text = self._text(job_id, None)
            if row.get("placement_reason") == text:
                continue
            await self.write_bus(text, job_id)
            # Remember what the bus *had* so ``_record`` can still tell this
            # pass's change from an earlier poll's: the decision for this
            # request is written after, on the control-plane store.
            self._pre_bus.setdefault(job_id, row.get("placement_reason"))
            row["placement_reason"] = text

    async def finalize(self, cp_db: Any, *, claimed_id: str | None) -> None:
        """Record a decision for every candidate whose reason changed (bounded
        write volume), then the ``placement_reason`` writes on the bus.

        One claim request, two stores, never at once:

        * reference backend (the store is the bus database): ``cp_db`` is the
          claim connection. Decisions, then the reason writes and the ``placed``
          decision, all on it, so the claim loop reads its own write
          (today's behaviour, one connection). The caller's transaction is
          still open -- it commits right after -- so nothing commits here.
        * file store: ``finish_bus`` has already written the reasons on the
          bus connection; this records them on the control-plane store, opened
          here when ``cp_db`` is ``None``. ``cp_db`` is never the bus.

        ``claimed_id`` is ``None`` when ``finish_bus`` already ran (the reason
        writes are done); otherwise it is the id to mark placed.

        The decision write always lands on a real connection: ``cp_db`` when
        the caller supplied one, else a fresh :func:`cp_scope` connection.

        A control-plane store failure is recorded as degraded and never
        raised: the claim already happened, so losing the record is the only
        consequence (the bus-side reason write is done first and is the
        caller's to handle).
        """
        try:
            await self._finalize(cp_db, claimed_id=claimed_id)
        except Exception:  # noqa: BLE001 - a broken store must never fail a claim
            if self.degraded is None:
                self.degraded = DEGRADED

    async def _finalize(self, cp_db: Any, *, claimed_id: str | None) -> None:
        # The caller's ``claimed_id`` names the row this request took; record
        # it up front so ``_record`` sees the claim even when the reason write
        # is not this method's job.
        if claimed_id is not None:
            self.claimed_id = claimed_id
        if cp_db is not None:
            # The caller handed us the bus connection (the reference backend,
            # one connection for everything): the reason writes land on it too.
            if self.write_bus is None:
                self.write_bus = _bus_writer(cp_db)
            await self.finish_bus(claimed_id=claimed_id)
            await self._record(cp_db, bus_claimed_id=None)
            return
        if not _file_store():
            # Reference backend: the store IS the bus database, and the caller
            # already ran ``finish_bus`` on its claim transaction, which has
            # since committed and closed. Open a fresh bus connection and write
            # the decisions there so the claim loop reads its own write.
            # ``cp_scope(None)`` would do the same thing (it never yields
            # ``None``); this branch opens the connection directly to make the
            # commit below explicit.
            from hive.bus.deps import connect_db  # local import: avoids a cycle via hive.bus

            async with connect_db() as bus:
                await self._record(bus, bus_claimed_id=claimed_id)
                await bus.commit()
            return
        # File store: the reason writes go on the bus first (the caller's
        # fresh bus connection, so the claim loop reads the final text back),
        # then the decisions go to the control-plane store -- never both at
        # once.
        claimed = self.claimed_id if claimed_id is None else claimed_id
        await self.finish_bus(claimed_id=claimed)
        async with cp_scope(None) as conn:
            await self._record(conn, bus_claimed_id=None)
            await conn.commit()

    async def _record(self, cp_db: Any, *, bus_claimed_id: str | None) -> None:
        """The ``decisions`` rows; all bus writes are in ``finish_bus``."""
        if self.degraded is not None:
            await self._record_degraded(cp_db)
            return
        for job_id, row in self.rows.items():
            claimed = self._is_claimed(job_id, bus_claimed_id)
            text = self._text(job_id, bus_claimed_id)
            # A row whose reason was ALREADY the final text before this pass
            # was recorded by an earlier poll: only a claim still writes its
            # decision. ``_pre_bus`` is what ``finish_bus`` found, so this
            # pass's own bus write is not mistaken for an earlier poll's.
            previous = self._pre_bus.get(job_id, row.get("placement_reason"))
            if previous == text and not claimed:
                continue
            fleet = self.fleet_verdicts[job_id]
            mine = self.host_verdicts[job_id]
            if claimed and self.mode == "live":
                action = "placed"
            elif claimed:
                action = "would_place"
            else:
                action = "would_refuse" if mine.reason != Reason.PLACED else "would_offer"
            await record_decision(
                cp_db,
                job_id=job_id,
                rule=f"placement:{fleet.reason.value}",
                action=action,
                mode=self.mode,
                inputs={
                    "host": self.agent_host,
                    "kind": row.get("kind"),
                    "requirement": requirement_to_json(self.jobs[job_id].requirement),
                    "derived_from": derivation_rows(row.get("kind")),
                    "failed_hosts": sorted(self.jobs[job_id].failed_hosts),
                    "eligible_hosts": sorted(self.jobs[job_id].eligible_hosts or []),
                },
                outcome={
                    "host_reason": mine.reason.value,
                    "host_detail": mine.detail,
                    "fleet_reason": fleet.reason.value,
                    "fleet_detail": fleet.detail,
                    "placement_reason": f"{self.mode}:{self._reason_text(job_id, claimed)}",
                },
                now=self.now,
            )

    async def _record_degraded(self, cp_db: Any) -> None:
        """Degraded: one decision, best effort, never raises.

        Every row is attempted, then the results are committed once: a commit
        per candidate would serialise a disk flush per row for no benefit, and
        a mid-loop failure must not discard the rows already staged.

        The commit is skipped when nothing was written: an empty write set
        needs no flush, and the callers of ``_record`` commit the connection
        themselves anyway (see ``_finalize``), so the store is never left
        holding a dirty transaction either way.
        """
        wrote = False
        for job_id, row in self.rows.items():
            claimed = job_id == self.claimed_id
            text = f"{self.mode}:{self._reason_text(job_id, claimed)}"
            # ``_pre_bus`` is what the bus held before ``finish_bus`` wrote this
            # pass's text: an earlier poll's write, not this request's.
            if self._pre_bus.get(job_id, row.get("placement_reason")) == text:
                continue
            rule, action, inputs, outcome = self._degraded_decision(job_id, row, text)
            with contextlib.suppress(Exception):  # a broken store must not fail the claim
                await record_decision(
                    cp_db,
                    job_id=job_id,
                    rule=rule,
                    action=action,
                    mode=self.mode,
                    inputs=inputs,
                    outcome=outcome,
                    now=self.now,
                )
                wrote = True
        if wrote:
            with contextlib.suppress(Exception):  # a broken store must not fail the claim
                await cp_db.commit()


# The claim path reads two stores, never at once (see the module docstring and
# ``cp_scope``): the candidate rows and the ``agents`` host list through the
# caller's bus transaction, ``host_caps`` (and the ``decisions`` writes) through
# the control-plane connection, taken AFTER the bus work finishes.
async def prepare_claim(
    db: Any,
    *,
    agent_host: str,
    candidate_ids: Sequence[str],
    now: float,
    mode: str | None = None,
    route_model: str | None = None,
) -> ClaimPlacement | None:
    """Evaluate the placer for one claim request; ``None`` when the mode is off.

    Candidate ``jobs`` rows and the ``agents`` worker hosts come from the bus
    connection. On the reference backend the control-plane tables live on that
    same connection, so the verdicts are read here and the placement comes
    back ready (today's behaviour, one connection). On the file store the
    control-plane read needs a SECOND connection, so it happens in
    :meth:`ClaimPlacement.evaluate` after the caller has released this
    transaction -- never both stores locked together. A store failure in
    either path yields a degraded placement that allows every claim.
    """
    mode = mode or placer_mode()
    if mode == "off" or not candidate_ids:
        return None
    if not _file_store():
        # The reference backend serves the control-plane tables from this very
        # connection, and the claim loop reads ``placement_reason`` back off
        # the rows below: create them here, in the claim transaction, so that
        # loop sees its own write (today's behaviour, one connection).
        await ensure_schema(db)
    agent_host = (agent_host or "").lower()
    placement = ClaimPlacement(mode=mode, agent_host=agent_host, now=now, route_model=route_model)
    placement.rows = await _load_job_rows(db, _unique_ids(candidate_ids))
    # Worker hosts the table has not seen (no watcher, no capability file,
    # no /v1/cp/hosts refresh yet) count as amd64/general/permanent
    # (MIGRATION compatibility rule): the asking host so a claim is never
    # blocked on missing watcher data, and every other active worker host so
    # the fleet-wide reason ("placeable elsewhere" vs "no host matches") is
    # true. One cheap read, no writes on the claim path.
    worker_hosts = {agent_host}
    try:
        async with await db.execute("SELECT DISTINCT host FROM agents WHERE status IN ('online', 'idle')") as cur:
            async for (host,) in cur:
                if host:
                    worker_hosts.add(str(host).lower())
    except Exception:  # noqa: BLE001 - a roster read must never block a claim
        pass
    placement.worker_hosts = worker_hosts
    if not _file_store():
        # One connection for everything: read the control plane here and hand
        # back a ready placement, so callers that never open a second store
        # keep their existing contract. A broken store degrades, never raises.
        try:
            await _evaluate_on(db, placement, now=now)
        except Exception:  # noqa: BLE001 - a broken store must never block a claim
            placement._degrade()
    return placement


async def _evaluate_on(db: Any, placement: ClaimPlacement, *, now: float) -> None:
    """Fill the placement's verdicts from a control-plane connection.

    ``host_caps`` is read here and the verdicts are pure from then on, so the
    connection is released before the claim loop runs and ``finalize`` opens
    it again only to write.
    """
    await ensure_schema(db)
    known = (await _hc.read_host_caps(db)).items()
    known_lower = {h.lower(): row for h, row in known}
    for host in placement.worker_hosts:
        if host not in known_lower:
            known_lower[host] = _hc.default_row(host, now=now)
    # Headroom (slots/in_flight) is the pool manager's call (rank 13); in the
    # pull-based claim path the asking worker IS a free slot, so hosts are
    # evaluated on capability, failure history, quarantine and drain only.
    fleet = {h: _hc.to_host_state(row, now=now, in_flight=0) for h, row in known_lower.items()}
    for state in fleet.values():
        state.slots = max(1, state.slots)
    mine = fleet[placement.agent_host]
    pool_rows: list[tuple[Any, ...]] = []
    try:
        async with await db.execute(
            "SELECT status, claimed_model FROM jobs WHERE status IN ('offered', 'claimed', 'running')"
        ) as cur:
            pool_rows = [tuple(row) for row in await cur.fetchall()]
    except sqlite3.OperationalError:  # an unread count is unknown, never a block
        pool_rows = []
    # GPU pool roles (registry facts): the cap is the measured engine budget
    # minus the reserve, else the role's declared hard ceiling. Per role, so one
    # claim request carrying several candidates still hands out each slot once.
    roles = role_slots.load_default()
    pool_state: dict[str, dict[str, Any]] = {}
    for slot in role_slots.pool_roles(roles):
        caps = gpu_slots.role_caps(slot)
        slots = await asyncio.to_thread(gpu_slots.read_slots, caps.metrics_url)
        placement.pool_caps[slot.name] = (
            gpu_slots.claim_cap(slots, caps.reserve) if slots is not None else caps.hard_ceiling
        )
        pool_state[slot.name] = {
            "slot": slot,
            "caps": caps,
            "slots": slots,
            "claimed": gpu_slots.claimed(pool_rows, slot.models),
        }
    # The pool role a claim lands on is the WORKER's route role (the dequeue
    # decides the same way): an unpinned job rides whichever pool the worker
    # claims on, never the first role in spill order.
    worker_role = gpu_slots.route_pool_role(roles, placement.route_model)
    for job_id, row in placement.rows.items():
        job = _job_from_row(row)
        placement.jobs[job_id] = job
        placement.host_verdicts[job_id] = host_decision(job, mine, now)
        if (
            placement.host_verdicts[job_id].reason == Reason.PLACED
            and worker_role is not None
            and gpu_slots.job_wants_role(row.get("preferred_models"), worker_role, row.get("kind"))
        ):
            state = pool_state[worker_role.name]
            if not gpu_slots.slot_available(state["claimed"], state["slots"], state["caps"].reserve):
                placement.host_verdicts[job_id] = Decision(
                    job_id,
                    None,
                    Reason.ROLE_POOL_CAP,
                    f"role {worker_role.name}: claimed {state['claimed']} >= cap "
                    f"{placement.pool_caps[worker_role.name]}",
                )
            else:
                # one claim request may carry several pooled candidates: each
                # allowed job takes its slot before the next is judged
                state["claimed"] += 1
        placement.fleet_verdicts[job_id] = _fleet_reason(job, fleet.values(), now)


# ----------------------------------------------------------- failure path
#: 2026-11-09 18:00Z item 3: a preflight/infra failure (daemon socket, hook
#: install, disk gate) is the HOST's fault -- it backs the host off on the FIRST
#: fault for N minutes (not only after the second), so a failing row is not
#: re-offered to it instantly, and alerts once the host keeps failing.
HOST_QUARANTINE_ENV = "HIVE_CP_HOST_QUARANTINE_S"
DEFAULT_HOST_QUARANTINE_S = 300
HOST_FAULT_ALERT_ENV = "HIVE_CP_HOST_FAULT_ALERT_N"
DEFAULT_HOST_FAULT_ALERT_N = 5


def host_quarantine_s(env: Mapping[str, str] | None = None) -> float:
    raw = str((os.environ if env is None else env).get(HOST_QUARANTINE_ENV) or "").strip()
    try:
        return float(raw) if raw else float(DEFAULT_HOST_QUARANTINE_S)
    except ValueError:
        return float(DEFAULT_HOST_QUARANTINE_S)


def host_fault_alert_n(env: Mapping[str, str] | None = None) -> int:
    raw = str((os.environ if env is None else env).get(HOST_FAULT_ALERT_ENV) or "").strip()
    try:
        return max(int(raw), 1) if raw else DEFAULT_HOST_FAULT_ALERT_N
    except ValueError:
        return DEFAULT_HOST_FAULT_ALERT_N


async def _ledger_write(conn: Any, host: str, *, now: float) -> dict[str, Any]:
    """Bump the host's backoff ledger on a control-plane connection."""
    async with await conn.execute("SELECT consecutive_failures FROM host_caps WHERE host=?", (host,)) as cur:
        ledger_row = await cur.fetchone()
    if ledger_row is None:
        record = _hc.default_row(host, now=now)
        await conn.execute(
            "INSERT OR IGNORE INTO host_caps (host, arch, cores, ram_gb, classes_json, temporary, draining, slots, state, source, updated_at) "
            "VALUES (?, ?, ?, ?, ?, 0, 0, ?, 'admitted', 'default', ?)",
            (
                host,
                record["arch"],
                record["cores"],
                record["ram_gb"],
                json.dumps(record["classes"]),
                record["slots"],
                now,
            ),
        )
        failures = 0
    else:
        failures = int(ledger_row[0] or 0)
    failures += 1
    # 2026-11-09 18:00Z item 3: quarantine on the FIRST fault (N minutes,
    # HIVE_CP_HOST_QUARANTINE_S, default 300; the schedule still grows the
    # window for repeat faults) so the row is not re-offered to this host
    # instantly, and alert once the host keeps failing
    # (HIVE_CP_HOST_FAULT_ALERT_N, default 5).
    until = now + max(
        host_quarantine_s(),
        BACKOFF_SCHEDULE_S[min(failures - 1, len(BACKOFF_SCHEDULE_S) - 1)],
    )
    alert = failures >= host_fault_alert_n()
    await conn.execute(
        "UPDATE host_caps SET consecutive_failures=?, quarantined_until=COALESCE(?, quarantined_until), "
        "state=CASE WHEN ? IS NULL THEN state ELSE 'quarantined' END, updated_at=? WHERE host=?",
        (failures, until, until, now, host),
    )
    return {"consecutive_failures": failures, "quarantined_until": until, "alert": alert}


async def record_outcome(
    db: Any,
    *,
    job_id: str,
    claimed_by: str | None,
    status: str,
    host_fault: bool,
    result: Any,
    now: float,
    mode: str | None = None,
) -> dict[str, Any] | None:
    """After a worker reports: remember the host for a failed job (so the
    re-offer goes elsewhere) and keep the host backoff ledger.

    ``status`` is the status the PATCH lands on (``failed``, ``done``, or
    ``queued`` for an infrastructure requeue). Returns what was done, or
    ``None`` when the mode is off or the claimant has no host.

    ``failed_hosts`` is a ``jobs`` column and stays on the bus ``db`` (the
    PATCH transaction). The control-plane side -- ``host_caps`` ledger and the
    ``decisions`` row -- goes through ``cp_scope(db)``: the bus ``db`` on the
    reference backend, the control-plane file (never the bus ``db``) on a
    translated one. A store failure there is reported in the returned dict
    (``degraded``) and never raises: a failed PATCH must keep working.
    """
    mode = mode or placer_mode()
    if mode == "off":
        return None
    host = host_from_urn(claimed_by)
    if not host:
        return None
    failed = status == "failed" or (status == "queued" and host_fault)
    outcome: dict[str, Any] = {"host": host, "status": status, "host_fault": host_fault, "mode": mode}
    try:
        async with cp_scope(db) as conn:
            await ensure_schema(conn)
            await _record_outcome_on(
                conn,
                db,
                job_id,
                host=host,
                status=status,
                host_fault=host_fault,
                result=result,
                now=now,
                mode=mode,
                failed=failed,
                claimed_by=claimed_by,
                outcome=outcome,
            )
            # The control-plane file store does not autocommit (aiosqlite opens
            # an implicit transaction and close() drops it), so the ledger and
            # decision writes must be committed here or they never persist.
            await conn.commit()
    except Exception:  # noqa: BLE001 - a broken store must not fail the PATCH
        outcome["degraded"] = DEGRADED
    return outcome


async def _record_outcome_on(
    conn: Any,
    db: Any,
    job_id: str,
    *,
    host: str,
    status: str,
    host_fault: bool,
    result: Any,
    now: float,
    mode: str,
    failed: bool,
    claimed_by: str | None,
    outcome: dict[str, Any],
) -> None:
    if not failed:
        if status == "done" and mode == "live":
            await conn.execute("UPDATE host_caps SET consecutive_failures=0 WHERE host=?", (host,))
            outcome["ledger"] = "reset"
        return
    async with await db.execute("SELECT failed_hosts FROM jobs WHERE id=?", (job_id,)) as cur:
        row = await cur.fetchone()
    current = _json_list(row[0]) if row else []
    # Renewed failures go last; insertion order is the legacy exclusion clock.
    current = [h for h in current if h.lower() != host]
    current.append(host)
    outcome["failed_hosts"] = sorted(current)
    action = "add_failed_host" if mode == "live" else "would_add_failed_host"
    if mode == "live":
        await db.execute("UPDATE jobs SET failed_hosts=? WHERE id=?", (json.dumps(current), job_id))
        if host_fault:
            outcome["ledger"] = await _ledger_write(conn, host, now=now)
            _ledger = outcome.get("ledger")
            if isinstance(_ledger, Mapping) and _ledger.get("alert"):
                # 2026-11-09 18:00Z item 3: the alert is a recorded decision
                # (visible in cp decisions), not just a log line.
                await record_decision(
                    conn,
                    job_id=job_id,
                    rule="host:quarantine_alert",
                    action=action,
                    mode=mode,
                    inputs={"host": host, "consecutive_failures": _ledger.get("consecutive_failures")},
                    outcome=_ledger,
                    now=now,
                )
    failure_reason = result.get("failure_reason") if isinstance(result, Mapping) else None
    await record_decision(
        conn,
        job_id=job_id,
        rule="failure:host_fault" if host_fault else "failure:job_fault",
        action=action,
        mode=mode,
        inputs={"claimed_by": claimed_by, "failure_reason": failure_reason},
        outcome=outcome,
        now=now,
    )


# -------------------------------------------------------- pin conversion
#: HCP-12: a pin is removed only when the known fleet has at least this many hosts (a small or stale host_caps
#: table cannot prove the pinned hosts interchangeable)
PIN_CONVERT_MIN_HOSTS_ENV = "HIVE_CP_PIN_CONVERT_MIN_HOSTS"
DEFAULT_PIN_CONVERT_MIN_HOSTS = 4
_PIN_LANE_B = frozenset({"riskyeats", "etlantis", "calliope"})


def pin_convert_min_hosts(env: Mapping[str, str] | None = None) -> int:
    raw = str((os.environ if env is None else env).get(PIN_CONVERT_MIN_HOSTS_ENV) or "").strip()
    try:
        return max(int(raw), 1) if raw else DEFAULT_PIN_CONVERT_MIN_HOSTS
    except ValueError:
        return DEFAULT_PIN_CONVERT_MIN_HOSTS


def _pin_lane_b(row: Mapping[str, Any]) -> bool:
    repo = str(row.get("repo") or "").strip().lower().rsplit("/", 1)[-1].removesuffix(".git")
    return repo in _PIN_LANE_B


async def apply_pin_conversion(
    db: Any,
    *,
    now: float | None = None,
    apply: bool = False,
    job_ids: Iterable[str] | None = None,
    limit: int | None = None,
) -> dict[str, Any]:
    """Rank 14: report (default) or apply the ``eligible_hosts`` conversion
    for queued/offered rows. Rows whose pin names no known host are listed
    as ``pin_unsatisfiable`` and never changed.

    Each converted row gets an ``action``: ``unpin`` (the requirement is empty,
    the kind derives none and the fleet is big enough: ``eligible_hosts`` is
    cleared) or ``keep_pin`` (the requirement is written beside the pin, which
    stays, because the claim path reads only the pin). A placer offer
    (``placement_reason`` ``live:offer:*``) is the control plane's own
    preference, not a submitter pin, and is skipped; so is every lane-B row.

    ``db`` is a BUS connection (``jobs``): this is a maintenance call, not the
    claim path, and it opens the control-plane store (:func:`cp_scope`) for
    ``host_caps`` and the ``decisions`` row itself -- the converted ``jobs``
    write lands on ``db``. On the reference backend both are the same
    connection.
    """
    now = time.time() if now is None else now
    wanted = {str(j) for j in job_ids} if job_ids else None
    # ``db`` IS the caller's bus connection: hand it to ``cp_scope`` so the
    # reference backend reuses it (one connection) instead of opening another.
    async with cp_scope(db) as conn:
        await ensure_schema(conn)
        known = await _hc.read_host_caps(conn)
        fleet = {h: _hc.to_host_capabilities(row) for h, row in known.items()}
        cols = ("id", "kind", "status", "eligible_hosts", "requirements", "repo", "placement_reason")
        rows: list[dict[str, Any]] = []
        skipped: dict[str, list[str]] = {"lane_b": [], "placer_offer": []}
        async with await db.execute(
            f"SELECT {', '.join(cols)} FROM jobs WHERE status IN ('queued', 'offered') AND eligible_hosts IS NOT NULL "
            "ORDER BY id"
        ) as cur:
            async for raw in cur:
                row = dict(zip(cols, raw, strict=True))
                if wanted is not None and str(row["id"]) not in wanted:
                    continue
                if _pin_lane_b(row):
                    skipped["lane_b"].append(str(row["id"]))
                    continue
                if str(row.get("placement_reason") or "").startswith("live:offer:"):
                    skipped["placer_offer"].append(str(row["id"]))
                    continue
                rows.append(row)
        if limit is not None:
            rows = rows[: max(int(limit), 0)]
        report = pin_conversion_report(rows, fleet)
        report["known_hosts"] = sorted(fleet)
        report["dry_run"] = not apply
        report["skipped"] = skipped
        big_enough = len(fleet) >= pin_convert_min_hosts()
        kinds = {str(row["id"]): row.get("kind") for row in rows}
        for entry in report["rows"]:
            if entry["status"] != "converted":
                entry["action"] = "none"
                continue
            derived = requirement_to_json(derive_requirement(kinds.get(str(entry["job_id"]))))
            unpin = big_enough and not entry["requirements"] and not derived
            entry["action"] = "unpin" if unpin else "keep_pin"
        if not apply:
            return report
        applied = 0
        for entry in report["rows"]:
            if entry["status"] != "converted":
                continue
            if entry["action"] == "unpin":
                sql = (
                    "UPDATE jobs SET requirements=?, eligible_hosts=NULL, placement_reason=? "
                    "WHERE id=? AND status IN ('queued', 'offered')"
                )
            else:
                sql = (
                    "UPDATE jobs SET requirements=?, placement_reason=? WHERE id=? AND status IN ('queued', 'offered')"
                )
            await db.execute(sql, (json.dumps(entry["requirements"]), "live:pin_converted", entry["job_id"]))
            await record_decision(
                conn,
                job_id=entry["job_id"],
                rule="pin_conversion",
                action="convert_pin",
                mode="live",
                inputs={"eligible_hosts": entry["eligible_hosts"]},
                outcome={"requirements": entry["requirements"], "pin": entry["action"]},
                now=now,
            )
            applied += 1
        report["applied"] = applied
        return report
