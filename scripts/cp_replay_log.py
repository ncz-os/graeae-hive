#!/usr/bin/env python3
"""Replay the control plane's decision log against today's deciders, offline (PRODUCT-RELEASE-PLAN 6.1 item 3).

Every runner tick logs each loop's entries with the candidate rows they answered
(:mod:`hive.cp.decision_log`, kept 48 h). This script loads those ticks from a COPY
of a ``cp.db`` and re-runs each loop's decide over the logged candidate set, then
compares the per-row effects. It is the regression check for any change to a
decide function: same rows in, same actions out.

Strictly read-only toward production:

* the store named by ``--db`` is opened ``mode=ro`` and copied (SQLite backup API)
  into a scratch file under ``--work``; every decider runs against that copy, which
  is deleted at the end;
* no network: every HTTP call is refused in-process (``urllib`` and raw sockets),
  the bus listings a sweep reads are answered from the tick's logged INPUTS (below),
  the host roster is unavailable (an observation, exactly as a failed read is in a
  real tick), and the doctor core's bus URL is blanked;
* no model is called: the decision-logic step that may ask one runs after the
  decide in a real tick and is not replayed (its rewrites are counted, not compared).

A logged tick and its replay are compared row by row on ``(job_id, rule, action)``
(:func:`hive.cp.decision_log.effects`). Each difference is classified:

* ``changed`` -- the log and the replay both chose an ACTION for the row and they
  differ: a regression, or a decide change that must be explained;
* ``store_dependent`` -- one side acted and the other observed (``already_decided``,
  a cooldown, a wait): the decide read store state that moved since the tick
  (the replay sees the store as of the copy, not as of the tick);
* ``rewritten`` -- the logged entry is a decision-logic product (``decided``,
  ``decision_pending``, ``ask_human``) the replay does not run, or the replay asked a
  question the log does not have (the logic's intake drops a question whose earlier
  decision stands).

The sweeps (``dlq_sweep``, ``bus_retention``, ``triage``, ``author_gap``, ``closure_sweep``,
``continuation_sweep``) decide on the bus listings they read, the doctor core's own
GETs and closure's git proofs; the disposition loop's ``v2_rules`` stage reads the
failed rows' recorded signatures and the doctor's durable resubmit counter. Since
2026-11-12 the tick logs every such read with the tick (:mod:`hive.cp.decision_inputs`:
canonical, hashed, content addressed, capped), and this script plays them back to the
decide, so those ticks replay like the others (``missing_inputs`` counts a read the
replayed decide made that the tick did not). A tick logged before that, or one whose
snapshot was over the cap (its hash is logged, not its answer), is reported
``not_replayable`` with the reason, never compared on nothing.

Since S3b (2026-11-12) the deployer replays too: its deploy facts, its ancestry check
and the bus rows its restarts are read from are journaled, the replay wires the deployer
with those reads played back, and its entry set is compared exactly (:data:`EXACT_LOOPS`:
an action on one side only is ``changed``). The disposition walk's other reads (the bus
job rows, the agent listing, the lane table, the merge port's facts and proofs, the
class-remedy entries the tick joins) and every loop's configuration (``HIVE_*`` names
the decide reads; never a credential) are journaled as well. The replay never executes:
the restart port, the deploy runtime and ``subprocess`` are refusing fakes
(:func:`no_execution`), and a decide that reaches one makes the run exit 3.

Exit status: 0 when no tick has a ``changed`` row, 3 when one does, when a replayed
decide read something its tick did not (``missing_inputs``: a seam's refusal can be
absorbed by the decide's own fail-safe, so it is never left to the entries) or when it
reached an executor, 2 on a usage or input error.

    scripts/cp_replay_log.py --db cp-export.db --work ./replay-scratch
    scripts/cp_replay_log.py --db cp-export.db --work ./replay-scratch --loop dlq_sweep --hours 6 --json out.json
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import shutil
import socket
import sqlite3
import sys
import tempfile
import time
import urllib.request
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

# `hive` is a package at the repo root; this script lives one level down.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def _inputs() -> Any:
    """:mod:`hive.cp.decision_inputs` as it is loaded NOW, the module the runner records and plays back through.

    Imported per call like ``runner``: a module object bound at this script's import could be a stale copy
    (a host process that re-imported ``hive.*``), and its playback would never reach the runner's seams.
    """
    from hive.cp import decision_inputs

    return decision_inputs


#: Actions the decision-logic step writes over a loop's own entries (not replayed).
REWRITTEN_ACTIONS = frozenset({"decided", "decision_pending", "ask_human"})


class OfflineError(RuntimeError):
    """A replayed decide tried to reach the network."""


class NotReplayable(RuntimeError):
    """The log does not carry what this loop's decide reads."""


@contextlib.contextmanager
def offline() -> Iterator[None]:
    """Refuse every outbound connection for the duration (urllib and raw TCP)."""

    def refuse(*_args: Any, **_kwargs: Any) -> Any:
        raise OfflineError("the replay is offline: no network call is made")

    real_urlopen = urllib.request.urlopen
    real_connect = socket.socket.connect
    urllib.request.urlopen = refuse  # type: ignore[assignment]
    socket.socket.connect = refuse  # type: ignore[assignment]
    try:
        yield
    finally:
        urllib.request.urlopen = real_urlopen  # type: ignore[assignment]
        socket.socket.connect = real_connect  # type: ignore[assignment]


@contextlib.contextmanager
def no_execution(attempts: list[str]) -> Iterator[None]:
    """Fake executors for the duration: no restart, no deploy, no subprocess can run in a replay.

    The replay only decides, so nothing here should ever be reached; a decide that reaches one is recorded in
    ``attempts`` (the run exits 3) and refused. The deployer's restart port is a refusing fake, its deploy
    runtime refuses, and ``subprocess.run`` / ``subprocess.Popen`` (the deploy runner, the ssh restart port, git)
    refuse.
    """
    import subprocess

    from hive.cp import live_deployer, live_registry

    class RefusingRestartPort:
        def restart(self, host: Any, service: Any) -> Any:
            attempts.append(f"restart {host}:{service}")
            raise OfflineError("the replay never restarts a unit")

    def refuse_runtime() -> Any:
        attempts.append("deploy")
        raise live_registry.Refused("replay_never_deploys")

    def refuse_process(*args: Any, **_kwargs: Any) -> Any:
        attempts.append(f"subprocess {str(args[0])[:80] if args else ''}")
        raise OfflineError("the replay never runs a process")

    saved = (live_deployer._PORT, live_deployer.get_runtime, subprocess.run, subprocess.Popen)
    live_deployer.set_port(RefusingRestartPort())
    live_deployer.get_runtime = refuse_runtime  # type: ignore[assignment]
    subprocess.run = refuse_process  # type: ignore[assignment]
    subprocess.Popen = refuse_process  # type: ignore[assignment,misc]
    try:
        yield
    finally:
        live_deployer.set_port(saved[0])
        live_deployer.get_runtime = saved[1]  # type: ignore[assignment]
        subprocess.run = saved[2]  # type: ignore[assignment]
        subprocess.Popen = saved[3]  # type: ignore[assignment,misc]


def copy_store(src: Path, work: Path) -> Path:
    """A scratch copy of ``src``, read through a ``mode=ro`` connection (the source is never written)."""
    work.mkdir(parents=True, exist_ok=True)
    scratch = Path(tempfile.mkdtemp(prefix="cp-replay-", dir=work)) / "cp.db"
    source = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    target = sqlite3.connect(scratch)
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()
    return scratch


def load_ticks(db: Path, *, since: float, loops: Sequence[str] = (), limit: int = 0) -> list[dict[str, Any]]:
    """The logged ticks at or after ``since``, oldest first, each with its entries and candidate rows."""
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        sql = "SELECT tick_id, loop, MIN(at) FROM decision_log WHERE at >= ?"
        params: list[Any] = [float(since)]
        if loops:
            sql += f" AND loop IN ({','.join('?' for _ in loops)})"
            params.extend(loops)
        sql += " GROUP BY tick_id, loop ORDER BY MIN(at)"
        ticks = conn.execute(sql, params).fetchall()
        if limit:
            ticks = ticks[-int(limit) :]
        out = []
        for tick_id, loop, at in ticks:
            found = conn.execute(
                "SELECT entry_json, row_json FROM decision_log WHERE tick_id = ? AND loop = ? ORDER BY seq",
                (tick_id, loop),
            ).fetchall()
            entries: list[dict[str, Any]] = []
            rows: dict[str, dict[str, Any]] = {}
            reads, inputs = _inputs().load(conn, tick_id, loop)
            for entry_json, row_json in found:
                with contextlib.suppress(TypeError, ValueError):
                    entries.append(json.loads(entry_json))
                if row_json:
                    with contextlib.suppress(TypeError, ValueError):
                        row = json.loads(row_json)
                        key = str(row.get("job_id") or row.get("id") or "")
                        rows.setdefault(key, row)
            out.append(
                {
                    "tick_id": tick_id,
                    "loop": loop,
                    "at": float(at),
                    "entries": entries,
                    "rows": list(rows.values()),
                    "reads": reads,
                    "inputs": inputs,
                }
            )
        return out
    finally:
        conn.close()


def listing_reader(rows: Sequence[Mapping[str, Any]]) -> Any:
    """A bus GET answered from the logged rows: status/parent/kind listings and by-id reads; ``None`` is a 404."""
    bus_rows = [dict(r) for r in rows if isinstance(r, Mapping) and r.get("id")]

    def get(path: str) -> Any:
        parts = urlsplit(path)
        route = parts.path.rstrip("/")
        query = {k: v[-1] for k, v in parse_qs(parts.query).items()}
        if route == "/v1/jobs":
            # copies, as the by-id read hands out: a decide that edits a listed row must not edit the log
            found = [dict(r) for r in bus_rows]
            if query.get("status"):
                wanted = {s for s in query["status"].split(",") if s}
                found = [r for r in found if str(r.get("status") or "") in wanted]
            for key in ("parent_job_id", "kind", "repo"):
                if query.get(key):
                    found = [r for r in found if str(r.get(key) or "") == query[key]]
            page = found[: int(query.get("limit") or 100)]
            return {"jobs": page, "count": len(page), "total": len(found)}
        if route.startswith("/v1/jobs/"):
            job_id = unquote(route[len("/v1/jobs/") :])
            return next((dict(r) for r in bus_rows if str(r.get("id")) == job_id), None)
        return None

    return get


def _effects(loop: str, entries: Sequence[Mapping[str, Any]]) -> dict[str, tuple[str, str]]:
    """``{job_id: (rule, action)}`` for the job-scoped entries (the last one wins a duplicate)."""
    from hive.cp import decision_log

    return {job_id: (rule, action) for job_id, rule, action in decision_log.effects(entries)}


def _is_observation(loop: str, action: str) -> bool:
    from hive.cp import action_coverage, live_executor

    return action in live_executor.OBSERVATION_ACTIONS or action_coverage.is_observation(loop, action)


def compare(
    loop: str, logged: Sequence[Mapping[str, Any]], replayed: Sequence[Mapping[str, Any]], *, exact: bool = False
) -> dict[str, Any]:
    """Classify every per-row difference between a logged tick and its replay.

    ``exact``: the decide's entry set comes from journaled inputs alone (:data:`EXACT_LOOPS` with its inputs
    logged), so an action on one side only is ``changed``, not ``store_dependent``.
    """
    want, got = _effects(loop, logged), _effects(loop, replayed)
    out: dict[str, Any] = {
        "rows": len(set(want) | set(got)),
        "same": 0,
        "changed": [],
        "store_dependent": 0,
        "rewritten": 0,
    }
    for job_id in sorted(set(want) | set(got)):
        a, b = want.get(job_id), got.get(job_id)
        if a == b:
            out["same"] += 1
            continue
        if a is not None and a[1] in REWRITTEN_ACTIONS:
            out["rewritten"] += 1
            continue
        if a is None and b is not None and b[1] == "ask_human":
            # the decision logic's intake drops a question whose earlier decision still stands (its history
            # is store state the replay does not run): a question the log lacks is its product too
            out["rewritten"] += 1
            continue
        a_acts = a is not None and not _is_observation(loop, a[1])
        b_acts = b is not None and not _is_observation(loop, b[1])
        if (a_acts and b_acts) or (exact and (a_acts or b_acts)):
            out["changed"].append(
                {"job_id": job_id, "logged": list(a) if a else None, "replayed": list(b) if b else None}
            )
        else:
            out["store_dependent"] += 1
    return out


#: The loop whose ENTRY SET is decided from journaled inputs alone (the deploy facts, the ancestry check, the bus
#: rows, the configuration): the store only sets an entry's tier (an approval), which the comparison does not
#: read. A row one side acted on and the other did not is a changed decide there, never store state.
EXACT_LOOPS = frozenset({"deployer"})


def _no_live_read(*_args: Any, **_kwargs: Any) -> Any:
    raise OfflineError("the replay answers this read from the log only")


def _bus_reads(runner: Any, rows: Sequence[Mapping[str, Any]], reads: Any) -> Any:
    """The tick's bus snapshot: the logged ``tick.bus_rows`` (or its failed read), else the rows with an id."""
    decision_inputs = _inputs()

    def no_hosts(_base_url: str) -> dict[str, Any]:
        raise OfflineError("no host roster in an offline replay")

    common = {"base_url": "", "hosts_fetcher": no_hosts, "host_caps_file": "", "agents_fetcher": lambda _u: []}
    logged = reads.value(decision_inputs.SOURCE_BUS_ROWS, "rows") if reads is not None else None
    if isinstance(logged, Mapping) and decision_inputs.ERROR_KEY in logged:
        return runner.BusReads([], jobs_error=OfflineError(str(logged[decision_inputs.ERROR_KEY])), **common)
    if isinstance(logged, list):
        return runner.BusReads([dict(r) for r in logged if isinstance(r, Mapping)], **common)
    return runner.BusReads([r for r in rows if r.get("id")], **common)


async def replay_tick(conn: Any, tick: Mapping[str, Any]) -> tuple[list[dict[str, Any]], str | None]:
    """Re-run the tick's loop decide over its logged candidates (the runner's own argument wiring).

    Then the step the tick runs on every loop's entries before it logs them (``transient_and_remedies``: the
    transient-ask deferral, and for the disposition loop the class-remedy and operator-answer entries the tick
    joined, played back from ``tick.remedy_entries``), so the comparison is against what was logged.
    """
    from hive.cp import runner

    loop = str(tick["loop"])
    reads = tick.get("reads")
    decision_inputs = _inputs()
    inputs = str(tick.get("inputs") or "none")
    if inputs not in ("none", "complete"):
        raise NotReplayable(inputs)
    if loop == "deployer":
        if reads is None:
            # a deployer tick logged before its deploy facts were journaled: never compared on nothing
            raise NotReplayable(
                "the deployer's deploy facts are not in the decision log (logged before its inputs were)"
            )
        # the deployer is wired only with deploy facts; both reads answer from the log (the callables are never
        # called in playback), and the ancestry check is wired exactly when the tick wired one
        played_check = decision_inputs.recorded_call(decision_inputs.SOURCE_ANCESTOR, _no_live_read)
        deciders = runner._tick_deciders(
            deploy_facts=_no_live_read,
            ancestor_check=played_check if "ancestor_check" in reads.wired() else None,
        )
    else:
        deciders = runner._tick_deciders()
    decider = deciders.get(loop)
    if decider is None:
        raise NotReplayable(f"no decider for {loop} in an offline replay")
    rows = [dict(r) for r in tick["rows"]]
    if reads is not None and reads.value(decision_inputs.SOURCE_ROWS, "rows") is not None:
        # the whole candidate set the decide was handed, not only the rows beside its entries
        rows = [dict(r) for r in reads.value(decision_inputs.SOURCE_ROWS, "rows")]
    get = listing_reader(rows)
    bus = _bus_reads(runner, rows, reads)
    kwargs = runner.decider_kwargs(decider, bus=bus, backlog_get=get)
    if reads is None and "get" in kwargs and not any(r.get("id") for r in rows):
        # a tick logged without its inputs (before 2026-11-12): the sweep's bus listings are not in the log,
        # so a replay would decide on nothing
        raise NotReplayable("the sweep's bus reads are not in the decision log (logged before its inputs were)")
    if reads is not None:
        kwargs = decision_inputs.playback_kwargs(kwargs, reads)
    now = float(tick["at"])
    remedies = reads.value(decision_inputs.SOURCE_REMEDIES, "entries") if reads is not None else None
    try:
        with decision_inputs.active(reads):
            entries, reason = await decider(conn, rows, now=now, **kwargs)
            entries = list(entries or ())
            if reason and not (entries and loop in runner.PARTIAL_REASON_LOOPS):
                entries = []  # the tick skips the loop: nothing of it is logged
            else:
                entries = runner.transient_and_remedies(
                    loop, entries, rows, [dict(e) for e in remedies or ()], now=now, entry={}
                )
        if reads is not None and reads.missing:
            tick["missing_inputs"] = len(reads.missing)
    finally:
        # whatever the decide left open is dropped, on success and on a raise alike (a decide that
        # commits its own ledger writes still leaves them in the scratch copy: store_dependent rows)
        await conn.rollback()
    return entries, reason


async def run(db: Path, work: Path, *, hours: float, loops: Sequence[str], limit: int) -> dict[str, Any]:
    from hive.cp import runner
    from hive.workers import doctor, doctor_state

    ticks = load_ticks(db, since=time.time() - hours * 3600.0, loops=loops, limit=limit)
    scratch = copy_store(db, work)
    report: dict[str, Any] = {"db": str(db), "ticks": len(ticks), "loops": {}}
    saved = (doctor.HIVE_URL, doctor.STATE)
    doctor.HIVE_URL = ""  # the doctor core's own bus calls are disabled, not merely refused
    doctor.STATE = doctor_state.DurableStateStore(doctor_state.MemoryBackend())
    attempts: list[str] = []
    try:
        with offline(), no_execution(attempts):
            async with runner.sqlite_connection(str(scratch)) as conn:
                await runner.ensure_schema(conn)
                await conn.commit()
                for tick in ticks:
                    per = report["loops"].setdefault(
                        tick["loop"],
                        {
                            "ticks": 0,
                            "same_ticks": 0,
                            "changed_ticks": 0,
                            "errors": 0,
                            "rows": 0,
                            "store_dependent": 0,
                            "rewritten": 0,
                            "changed": [],
                        },
                    )
                    per["ticks"] += 1
                    try:
                        entries, _reason = await replay_tick(conn, tick)
                    except NotReplayable as exc:
                        per["not_replayable"] = per.get("not_replayable", 0) + 1
                        per["not_replayable_reason"] = str(exc)
                        continue
                    except Exception as exc:  # noqa: BLE001 - one tick's failure is reported, never fatal
                        per["errors"] += 1
                        per.setdefault("error_samples", []).append(f"{type(exc).__name__}: {exc}"[:300])
                        with contextlib.suppress(Exception):
                            await conn.rollback()
                        continue
                    if tick.get("reads") is not None:
                        per["from_inputs"] = per.get("from_inputs", 0) + 1
                    if tick.get("missing_inputs"):
                        per["missing_inputs"] = per.get("missing_inputs", 0) + int(tick["missing_inputs"])
                        per["missing_input_ticks"] = per.get("missing_input_ticks", 0) + 1
                    diff = compare(
                        tick["loop"],
                        tick["entries"],
                        entries,
                        exact=tick["loop"] in EXACT_LOOPS and tick.get("reads") is not None,
                    )
                    per["rows"] += diff["rows"]
                    per["store_dependent"] += diff["store_dependent"]
                    per["rewritten"] += diff["rewritten"]
                    if diff["changed"]:
                        per["changed_ticks"] += 1
                        per["changed"].extend({"tick_id": tick["tick_id"], **c} for c in diff["changed"][:20])
                    else:
                        per["same_ticks"] += 1
    finally:
        doctor.HIVE_URL, doctor.STATE = saved
        shutil.rmtree(scratch.parent, ignore_errors=True)
    report["changed_ticks"] = sum(p["changed_ticks"] for p in report["loops"].values())
    # a replayed decide that read what its tick never read is a changed decide too, whatever its entries say:
    # a seam's MissingInput may be absorbed by the decide's own fail-safe (the v2 stage parks on any error)
    report["missing_input_ticks"] = sum(p.get("missing_input_ticks", 0) for p in report["loops"].values())
    # a replayed decide that reached an executor (a restart port, a deploy runtime, a subprocess) is a changed
    # decide too: a decide never executes, and the fakes refused it
    report["execution_attempts"] = attempts
    return report


def format_report(report: Mapping[str, Any]) -> str:
    lines = [f"{report['ticks']} logged ticks replayed from {report['db']}"]
    for loop, per in sorted(report["loops"].items()):
        lines.append(
            f"{loop:20s} ticks={per['ticks']:5d} same={per['same_ticks']:5d} changed={per['changed_ticks']:4d} "
            f"errors={per['errors']:3d} store_dependent_rows={per['store_dependent']} rewritten_rows={per['rewritten']}"
            + (
                f" not_replayable={per['not_replayable']} ({per['not_replayable_reason']})"
                if per.get("not_replayable")
                else ""
            )
            + (f" from_inputs={per['from_inputs']}" if per.get("from_inputs") else "")
            + (f" missing_inputs={per['missing_inputs']}" if per.get("missing_inputs") else "")
        )
        for change in per["changed"][:5]:
            lines.append(f"    {change['tick_id'][:12]} {change['job_id']}: {change['logged']} -> {change['replayed']}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", required=True, help="a COPY of cp.db (opened read-only)")
    parser.add_argument("--work", required=True, help="scratch directory for the replay's own store copy")
    parser.add_argument("--hours", type=float, default=48.0, help="how far back to replay (default 48)")
    parser.add_argument("--loop", action="append", default=[], help="replay only this loop (repeatable)")
    parser.add_argument("--limit", type=int, default=0, help="replay at most the newest N ticks")
    parser.add_argument("--json", help="also write the full report here")
    args = parser.parse_args(argv)
    db = Path(args.db)
    if not db.is_file():
        print(f"no such store: {db}", file=sys.stderr)
        return 2
    report = asyncio.run(run(db, Path(args.work), hours=args.hours, loops=args.loop, limit=args.limit))
    print(format_report(report))
    if args.json:
        Path(args.json).write_text(json.dumps(report, indent=2, default=str))
    return 3 if report["changed_ticks"] or report["missing_input_ticks"] or report["execution_attempts"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
