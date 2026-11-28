"""Characterisation tests for `hive/bus/app.py` (2026-11-02).

`hive/bus/app.py` is the bus facade. Almost everything it once held moved into
`hive.bus.routers.*` in Phase 1c; what still lives HERE — and is therefore
characterised HERE — is:

* `agent_offline_after` — the `HIVE_AGENT_STALE_SECONDS` knob (unset / blank /
  non-numeric / non-positive / valid-shorter / value-above-default), including
  that the warnings print the offending value and the above-default branch is
  silent;
* `reap_agent_heartbeats` — the stale/offline transitions on a real temporary
  SQLite bus: the 90 s stale boundary, the offline boundary, unstarted
  (offered/claimed) jobs going back to the queue on agent death, in-flight
  (running) jobs NOT touched, and the exact `agent.stale` / `job.unclaimed` /
  `agent.offline` events;
* `_cancel_stale_jobs` — a successful cancel (event + commit), a refused
  candidate (no cancel, no event, still one commit), and an empty batch (no
  commit at all) — including the pinned defect D1;
* the `reaper_task` loop body, one iteration with fake repo/tx objects: agent
  purge, orphan requeue through the REAL `select_orphan_claims` (fresh claim
  dropped, stale claim requeued, a failed requeue CAS skipped not fatal), the
  interval scheduler (fire + `next_at = now + interval`, per-schedule error
  isolation), stale-job cancel, event purge, the retention sweep (dedupe +
  dependency release), and the swallowed capacity-ledger flush error;
* the `lifespan` — backend init, best-effort capacity-ledger hydrate (the
  error is swallowed), the reaper task started on `app.state` and cancelled on
  shutdown, `repo.close()` awaited exactly once;
* the app object and the facade — title/version, the included router set,
  every documented compat re-export (proven by identity against the owning
  module), the module constants, and the root `agent_bus` shim alias.

Every test runs against a throwaway SQLite database in a temp directory and
fake objects; nothing ever reaches the network or the live bus.

Pinned defect (xfail strict=True):
  D1 — `_cancel_stale_jobs` (hive/bus/app.py:31-43) emits `job.cancelled` with
       `commit=False`, i.e. the caller owns the transaction. Its only commit
       is `if candidates: await db.commit()` — candidate-based, not
       success-based. Consequence: the event's durability depends on WHETHER
       ANY candidate was examined, not on whether anything was cancelled. In
       the reaper loop the same connection is committed later (app.py:410) so
       the event survives there; but called on its own (as a unit, or after a
       future refactor moves the commit), the record of the stale-job cancel
       is lost while the job row — if the backend cancelled it out-of-band —
       says cancelled. The xfail pins that the function alone does NOT make
       its own `commit=False` emit durable.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import json
import os
import tempfile
import time
from unittest import mock

import pytest

from hive.bus import app as bus_app
from hive.bus import deps

# The reaper's windows, pinned to the constants the loop actually passes down.
STALE_AFTER = bus_app.CLAIM_STALE_AFTER
HARD_MAX_AGE = bus_app.CLAIM_HARD_MAX_AGE
NOW = 1_700_000_000.0
SUBMITTER = "urn:agent:zeroclaw:charhost:submit"


# ── a temporary bus (throwaway SQLite, one event loop per test) ─────────────


@contextlib.contextmanager
def temp_bus():
    """Point the shared repo singleton at a fresh temp SQLite DB.

    `hive_repo()` is a process singleton; reset it on the way out so no other
    test inherits this one. The module-level zcgate static mount targets an
    unreadable dir here and prints its failure line at import time; the app
    object is unaffected by the missing mount.
    """
    with tempfile.TemporaryDirectory() as tmp:
        env = {
            "AGENT_BUS_DB": os.path.join(tmp, "bus.db"),
            "HIVE_BACKEND": "sqlite",
        }
        with mock.patch.dict(os.environ, env):
            with mock.patch.object(deps, "_HIVE_REPO", None):
                yield


def run(scenario):
    """Run an async scenario against a temp bus on a fresh event loop.

    ``connect_db`` runs INSIDE the fresh loop: aiosqlite connections bind to
    the loop they are first used on, so a pool connection created on one loop
    is unusable (hangs forever) on the next.
    """

    async def main():
        async with deps.connect_db() as db:
            return await scenario(db)

    asyncio.run(main())


def _init_repo():
    """Initialise the backend DDL inside `temp_bus()`'s temp directory.

    Runs synchronously (its own throwaway loop) BEFORE the scenario's loop
    starts, so no aiosqlite connection is ever pooled across loops: the pool
    is empty when the scenario's `connect_db` opens its connection.
    """

    async def _go():
        await deps.hive_repo().init()

    asyncio.run(_go())


# ── small temp-bus helpers ───────────────────────────────────────────────────


async def _register_active_agent(db, urn: str, *, host: str = "charhost") -> str:
    await db.execute(
        "INSERT INTO agents (urn, kind, host, session_id, status, started_at, last_heartbeat) "
        "VALUES (?, ?, ?, ?, 'online', ?, ?)",
        (urn, "zeroclaw", host, "charsession", time.time(), time.time()),
    )
    await db.commit()
    return urn


async def _set_heartbeat(db, urn: str, last_heartbeat: float) -> None:
    await db.execute("UPDATE agents SET last_heartbeat=? WHERE urn=?", (last_heartbeat, urn))
    await db.commit()


async def _agent_status(db, urn: str) -> str | None:
    async with db.execute("SELECT status FROM agents WHERE urn=?", (urn,)) as cur:
        row = await cur.fetchone()
    return row[0] if row else None


async def _insert_job(
    db,
    jid: str,
    *,
    status: str = "queued",
    claimed_by: str | None = None,
    description: str | None = "char test job",
    started_at: float | None = None,
    ended_at: float | None = None,
    claimed_at: float | None = None,
    last_update_at: float | None = None,
    lease: float | None = None,
    kind: str = "e2e:char",
    result: str | None = None,
) -> str:
    await db.execute(
        "INSERT INTO jobs (id, kind, description, status, claimed_by, submitter_urn, "
        "started_at, ended_at, claimed_at, last_update_at, claim_lease_expires_at, result) "
        "VALUES (?, ?, ?, ?, ?, ?, COALESCE(?, 0), ?, ?, ?, ?, ?)",
        (
            jid,
            kind,
            description,
            status,
            claimed_by,
            SUBMITTER,
            started_at,
            ended_at,
            claimed_at,
            last_update_at,
            lease,
            result,
        ),
    )
    await db.commit()
    return jid


async def _job_row(db, jid: str) -> dict:
    async with db.execute("SELECT status, claimed_by, ended_at FROM jobs WHERE id=?", (jid,)) as cur:
        row = await cur.fetchone()
    assert row is not None, f"job {jid!r} missing"
    return {"status": row[0], "claimed_by": row[1], "ended_at": row[2]}


async def _events(db, kind: str | None = None) -> list[dict]:
    if kind is None:
        query, params = "SELECT kind, payload FROM events ORDER BY ts", ()
    else:
        query, params = "SELECT kind, payload FROM events WHERE kind=? ORDER BY ts", (kind,)
    async with db.execute(query, params) as cur:
        rows = [tuple(r) async for r in cur]
    return [{"kind": r[0], "payload": json.loads(r[1])} for r in rows]


# ── agent_offline_after: the env knob, every branch ─────────────────────────


def _offline_after(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("HIVE_AGENT_STALE_SECONDS", raising=False)
    else:
        monkeypatch.setenv("HIVE_AGENT_STALE_SECONDS", value)
    return bus_app.agent_offline_after()


def test_agent_offline_after_defaults_to_300s(monkeypatch):
    assert _offline_after(monkeypatch, None) == bus_app.HEARTBEAT_OFFLINE_AFTER == 300.0


def test_agent_offline_after_blank_is_unset(monkeypatch):
    # "   " strips to empty: the default, not a ValueError.
    assert _offline_after(monkeypatch, "   ") == 300.0


def test_agent_offline_after_non_numeric_keeps_default_and_warns(monkeypatch, capsys):
    assert _offline_after(monkeypatch, "fast") == 300.0
    out = capsys.readouterr().out
    assert "HIVE_AGENT_STALE_SECONDS='fast' is not a number; ignored" in out


def test_agent_offline_after_non_positive_keeps_default_and_warns(monkeypatch, capsys):
    for value in ("0", "-5"):
        assert _offline_after(monkeypatch, value) == 300.0, value
    out = capsys.readouterr().out
    assert "HIVE_AGENT_STALE_SECONDS='-5' must be positive; ignored" in out


def test_agent_offline_after_shorter_window_is_used(monkeypatch):
    # The knob exists to mark agents dead SOONER (tests, slow-network hosts).
    assert _offline_after(monkeypatch, "45") == 45.0
    assert _offline_after(monkeypatch, "60.5") == 60.5


def test_agent_offline_after_cannot_relax_the_default(monkeypatch, capsys):
    # A value above 300 does NOT loosen the rule: min(seconds, 300) — and it
    # does so silently (the value parses and is positive, so no warning).
    assert _offline_after(monkeypatch, "9000") == 300.0
    assert capsys.readouterr().out == ""


# ── reap_agent_heartbeats: transitions on a real temp bus ────────────────────


def test_reap_agent_heartbeats_marks_stale_at_90s():
    async def scenario(db):
        urn = "urn:agent:zeroclaw:stalehost:s1"
        await _register_active_agent(db, urn, host="stalehost")
        # The stale sweep's SQL: last_heartbeat < stale_cutoff AND >=
        # offline_cutoff, where stale_cutoff = now-90 and offline_cutoff =
        # now-300. The predicate is strict <, so a heartbeat exactly 90 s old
        # is NOT yet stale; 90.1 s old IS.
        await _set_heartbeat(db, urn, NOW - 89.9)
        await bus_app.reap_agent_heartbeats(db, NOW)
        assert await _agent_status(db, urn) == "online", "89.9 s is inside the 90 s window"
        await _set_heartbeat(db, urn, NOW - 90.0)
        await bus_app.reap_agent_heartbeats(db, NOW)
        assert await _agent_status(db, urn) == "online", "exactly 90 s is NOT yet stale (strict <)"
        await _set_heartbeat(db, urn, NOW - 90.1)
        await bus_app.reap_agent_heartbeats(db, NOW)
        assert await _agent_status(db, urn) == "stale", "90.1 s is past the 90 s window"
        stale = [e for e in await _events(db) if e["kind"] == "agent.stale"]
        assert [e["payload"] for e in stale] == [{"urn": urn, "reason": "heartbeat_stale"}]
        assert [e for e in await _events(db) if e["kind"] == "agent.offline"] == []

    with temp_bus():
        _init_repo()
        run(scenario)


def test_reap_agent_heartbeats_noop_when_nothing_is_stale():
    async def scenario(db):
        fresh = "urn:agent:zeroclaw:charhost:f1"
        offline = "urn:agent:zeroclaw:charhost:f2"
        await _register_active_agent(db, fresh)
        await _register_active_agent(db, offline)
        await _set_heartbeat(db, fresh, NOW)
        # An ALREADY-offline agent with an ancient heartbeat is not "stale"
        # again: the stale sweep only walks online/idle, the dead sweep only
        # walks non-offline. Neither fires, so nothing is committed or emitted.
        await _set_heartbeat(db, offline, NOW - 10**6)
        await db.execute("UPDATE agents SET status='offline' WHERE urn=?", (offline,))
        await db.commit()

        await bus_app.reap_agent_heartbeats(db, NOW)

        assert await _agent_status(db, fresh) == "online"
        assert await _agent_status(db, offline) == "offline"
        assert await _events(db) == []

    with temp_bus():
        _init_repo()
        run(scenario)


def test_reap_agent_heartbeats_offline_releases_only_unstarted_jobs():
    async def scenario(db):
        dead = "urn:agent:zeroclaw:charhost:d1"
        await _register_active_agent(db, dead)
        await _set_heartbeat(db, dead, NOW - 10**6)
        # Unstarted work goes back to the queue...
        await _insert_job(db, "job-offered", status="offered", claimed_by=dead)
        await _insert_job(db, "job-claimed", status="claimed", claimed_by=dead)
        # ...but in-flight work is NOT touched by the heartbeat reaper.
        await _insert_job(db, "job-running", status="running", claimed_by=dead)

        await bus_app.reap_agent_heartbeats(db, NOW)

        assert await _agent_status(db, dead) == "offline"
        assert (await _job_row(db, "job-offered"))["status"] == "queued"
        assert (await _job_row(db, "job-claimed"))["status"] == "queued"
        running = await _job_row(db, "job-running")
        assert running["status"] == "running" and running["claimed_by"] == dead

        unclaimed = [e for e in await _events(db) if e["kind"] == "job.unclaimed"]
        assert sorted(e["payload"]["id"] for e in unclaimed) == ["job-claimed", "job-offered"]
        for e in unclaimed:
            assert e["payload"]["prior_claimer"] == dead
            assert e["payload"]["reason"] == "agent_offline_heartbeat_timeout"
        offline = [e for e in await _events(db) if e["kind"] == "agent.offline"]
        assert [e["payload"] for e in offline] == [{"urn": dead, "reason": "heartbeat_timeout"}]

    with temp_bus():
        _init_repo()
        run(scenario)


def test_reap_agent_heartbeats_respects_the_shorter_stale_env(monkeypatch):
    monkeypatch.setenv("HIVE_AGENT_STALE_SECONDS", "10")

    async def scenario(db):
        urn = "urn:agent:zeroclaw:charhost:s2"
        await _register_active_agent(db, urn)
        # 15 s without a heartbeat > the 10 s window → straight to offline
        # (the dead sweep has no stale band: status != offline AND hb < cutoff).
        await _set_heartbeat(db, urn, NOW - 15)
        await bus_app.reap_agent_heartbeats(db, NOW)
        assert await _agent_status(db, urn) == "offline", "10 s window: 15 s is already dead"

    with temp_bus():
        _init_repo()
        run(scenario)


# ── _cancel_stale_jobs ───────────────────────────────────────────────────────


def _candidate(jid="job-x", *, claimed_by=None, lease=None, updated=None, started=None, result=None):
    # The sqlite row shape: (id, claimed_by, claim_lease_expires_at, last_update_at,
    # started_at, result)
    return (jid, claimed_by, lease, updated, started, result)


class FakeCancelRepo:
    """Fake repo for _cancel_stale_jobs: canned candidates, canned outcomes."""

    def __init__(self, candidates, outcomes=None):
        self.candidates = candidates
        # outcome per candidate id: 1 = cancelled, 0 = refused (e.g. parked)
        self.outcomes = outcomes or {}
        self.cancel_calls = []

    async def stale_cancel_candidates(self, db, *, cutoff):
        return self.candidates

    async def cancel_stale_candidate(self, db, candidate, *, ended_at):
        self.cancel_calls.append((candidate, ended_at))
        return self.outcomes.get(candidate[0], 1)


def test_cancel_stale_jobs_cancels_and_emits_per_success():
    async def scenario(db):
        repo = FakeCancelRepo([_candidate("job-x", started=NOW - 10 * 86400)])
        cancelled = await bus_app._cancel_stale_jobs(db, repo, cutoff=NOW, now=NOW + 1)

        assert cancelled == 1
        assert repo.cancel_calls[0][1] == NOW + 1, "ended_at is the reaper's now"
        # The commit=False event is durable via the reaper's final commit.
        events = [e for e in await _events(db) if e["kind"] == "job.cancelled"]
        assert [e["payload"] for e in events] == [{"id": "job-x", "reason": "stale_>7d"}]

    with temp_bus():
        _init_repo()
        run(scenario)


def test_cancel_stale_jobs_refused_candidate_is_skipped_not_fatal():
    async def scenario(db):
        parked = _candidate("job-parked", started=NOW - 10 * 86400, result=json.dumps({"infrastructure_parked": True}))
        ok = _candidate("job-ok", started=NOW - 10 * 86400)
        # The backend refuses the parked row (rowcount 0) and cancels the other.
        repo = FakeCancelRepo([parked, ok], outcomes={"job-parked": 0})
        cancelled = await bus_app._cancel_stale_jobs(db, repo, cutoff=NOW, now=NOW)

        assert cancelled == 1
        # One event, for the one success; the refusal is silent.
        events = [e for e in await _events(db) if e["kind"] == "job.cancelled"]
        assert [e["payload"] for e in events] == [{"id": "job-ok", "reason": "stale_>7d"}]

    with temp_bus():
        _init_repo()
        run(scenario)


def test_cancel_stale_jobs_empty_batch_commits_nothing():
    async def scenario(db):
        commits = []
        real_commit = db.commit

        async def spy_commit():
            commits.append(1)
            await real_commit()

        db.commit = spy_commit
        cancelled = await bus_app._cancel_stale_jobs(db, FakeCancelRepo([]), cutoff=NOW, now=NOW)
        assert cancelled == 0
        assert commits == [], "no candidates → no commit"

    with temp_bus():
        _init_repo()
        run(scenario)


@pytest.mark.xfail(
    strict=True,
    reason=(
        "D1 (defect, pinned 2026-11-02): _cancel_stale_jobs (hive/bus/app.py:31-43) "
        "emits job.cancelled with commit=False — 'the caller owns this transaction; "
        "durable SSE replay reads it after commit' (deps.emit_event) — but its only "
        "commit is the candidate-based `if candidates: await db.commit()` "
        "(line 41-42), not a success-based one. The durability of its own emit is "
        "therefore coupled to the BATCH, not to the emit. Pinned: an empty batch "
        "(no candidates) produces ZERO commits even though the function's contract "
        "says the caller (this function) must commit after each commit=False emit. "
        "In the reaper loop this is masked by the loop's own later commit "
        "(app.py:410), but called standalone the function leaves its own emits "
        "uncommitted."
    ),
)
def test_cancel_stale_jobs_makes_its_commit_false_emit_durable_in_isolation():
    """Want: the function commits after its own commit=False emits, so the
    events are durable regardless of what the caller does next. Reality: with
    NO candidates the function commits ZERO times — the `if candidates:` guard
    (line 41) is the only commit, and it does not fire. The function does NOT
    own the transaction its emit says the caller must own. Pinned: an empty
    batch produces 0 commits, proving the commit is absent, not merely
    coupled to the batch."""

    async def scenario(db):
        class CountingDb:
            def __init__(self, real):
                self._real = real
                self.commits = 0

            async def commit(self):
                self.commits += 1
                await self._real.commit()

            def __getattr__(self, name):
                return getattr(self._real, name)

        counting = CountingDb(db)
        repo = FakeCancelRepo([])  # empty batch: no candidates at all
        cancelled = await bus_app._cancel_stale_jobs(counting, repo, cutoff=NOW, now=NOW)
        assert cancelled == 0
        # The WANT: the function commits after its own (absent) emits to keep
        # its contract honest. Reality: ZERO commits. This assertion FAILS
        # under current code (0 != 1), which is the point of the xfail.
        assert counting.commits >= 1, (
            f"empty batch: {counting.commits} commits — the function does not "
            f"commit in response to its own contract; the `if candidates:` "
            f"guard (app.py:41) is the only commit and it did not fire (D1)"
        )

    with temp_bus():
        _init_repo()
        run(scenario)


# ── the reaper loop body, one iteration with fakes ───────────────────────────


class _FakeCursor:
    """A cursor usable both as ``await db.execute(...)`` and ``async with``.

    The reaper now reads ``job_statuses`` through an async context manager;
    older calls awaited ``db.execute`` directly. One object satisfies both.
    """

    async def fetchone(self):
        return None

    async def fetchall(self):
        return []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def __await__(self):
        async def _self():
            return self

        return _self().__await__()


class FakeTx:
    def __init__(self):
        self.commits = 0

    def execute(self, sql, params=()):
        return _FakeCursor()

    async def commit(self):
        self.commits += 1


class _StopLoop(BaseException):
    """Escapes the reaper loop's `except Exception` (app.py:462) so the loop
    exits after exactly the allowed number of body iterations."""


def _fake_connect(tx_holder):
    """An async-context-manager factory (what `connect_db` must be).

    The loop's stop signal comes from the patched `asyncio.sleep` (second
    call raises `_StopLoop`), so this just hands back a fresh FakeTx per
    iteration.
    """
    state = {"n": 0}

    @contextlib.asynccontextmanager
    async def connect_db():
        state["n"] += 1
        tx = FakeTx()
        tx_holder["tx"] = tx
        yield tx

    return connect_db


class FakeReaperRepo:
    """One reaper-loop iteration of repo calls, canned.

    Also implements the heartbeat-reaper methods (`reap_agent_heartbeats` is
    called at the top of every loop body) so the loop body runs to completion.
    """

    def __init__(self, *, candidates=(), purged=0, due=(), sweep_test=(), sweep_done=(), requeue_outcomes=None):
        self.candidates = list(candidates)
        self.purged = purged
        self.due = list(due)
        self.sweep_test = list(sweep_test)
        self.sweep_done = list(sweep_done)
        self.requeue_outcomes = requeue_outcomes or {}
        self.requeued = []
        self.schedules_fired = []

    # --- heartbeat reaper (called at the top of every loop body) ---
    async def select_stale_agent_urns(self, db, *, stale_cutoff, offline_cutoff):
        return []

    async def mark_agents_stale(self, db, urns):
        pass

    async def select_clock_skew_agent_urns(self, db, *, live_after, future_after):
        # 2026-11-09 phantom-agent sweep (the stale-by-server-clock step)
        return []

    async def select_dead_agent_urns(self, db, *, offline_cutoff):
        return []

    async def select_server_clock_stale_agent_urns(self, db, *, now_ts, max_age_seconds=600.0, future_skew_seconds=300.0):
        return []

    async def release_unstarted_jobs_for_agent(self, db, urn):
        return []

    async def mark_agent_offline(self, db, urn):
        pass

    # --- stale-job cancel (step 4 of the loop body) ---
    async def stale_cancel_candidates(self, db, *, cutoff):
        return []

    async def cancel_stale_candidate(self, db, candidate, *, ended_at):
        return 0

    async def purge_offline_agents(self, db, *, cutoff):
        return self.purged

    async def select_orphan_claim_candidates(self, db, *, now, hard_cutoff, default_cutoff):
        return self.candidates

    async def requeue_orphan_job(self, db, candidate):
        self.requeued.append(candidate[0])
        return self.requeue_outcomes.get(candidate[0], 1)

    async def select_due_schedules(self, db, *, now):
        return self.due

    async def mark_schedule_fired(self, db, *, sched_id, now, next_at):
        self.schedules_fired.append((sched_id, now, next_at))

    async def purge_events_before(self, db, *, cutoff):
        pass

    async def select_sweepable_test_job_ids(self, db, *, statuses, patterns, cutoff):
        return self.sweep_test

    async def select_sweepable_terminal_job_ids(self, db, *, statuses, cutoff):
        return self.sweep_done


def _orphan_candidate(jid, kind="e2e:char", claimer="urn:agent:zeroclaw:dead:1", *, age=4000.0):
    # (job_id, kind, claimed_by, claimed_at, last_update_at, claim_lease_expires_at)
    # Stale for the default 1800 s window when age >= 1800 (no progress, no lease).
    return (jid, kind, claimer, NOW - age, NOW - age, None)


def _run_reaper_once(repo, *, create_job=None, flush=None):
    """Run exactly ONE iteration of `reaper_task`'s body against fakes.

    The loop is `while True: await sleep; try: <body>; except: print`. The
    patched sleep returns for the first call; on the SECOND call it raises
    `_StopLoop` (a BaseException) — which the body's `except Exception`
    (app.py:462) does NOT catch — so the loop exits after exactly one body
    iteration. Returns the (tx, emitted) pair.
    """
    tx_holder = {}
    state = {"sleeps": 0}
    emitted = []

    class FrozenTime:
        @staticmethod
        def time():
            return NOW

    class FakeAsyncio:
        # The module uses `asyncio.sleep` and catches `asyncio.CancelledError`
        # (via `with suppress(asyncio.CancelledError)` in lifespan, and the
        # reaper's except-Exception semantics); sleep must drive the REAL
        # event loop's scheduler.
        CancelledError = asyncio.CancelledError

        @staticmethod
        async def sleep(_s):
            state["sleeps"] += 1
            if state["sleeps"] > 1:
                # Second call = second iteration: stop the loop from inside
                # the body's try. BaseException is not caught by
                # `except Exception` (app.py:462), so it propagates out.
                raise _StopLoop()
            await asyncio.sleep(0)

        create_task = staticmethod(asyncio.create_task)

    async def fake_emit(db, kind, payload, *, commit=True):
        emitted.append((kind, payload, commit))

    flush_ctx = mock.patch.object(bus_app, "flush_capacity_ledger", flush) if flush is not None else mock.MagicMock()
    with (
        mock.patch.object(bus_app, "time", FrozenTime),
        mock.patch.object(bus_app, "asyncio", FakeAsyncio),
        mock.patch.object(bus_app, "connect_db", _fake_connect(tx_holder)),
        mock.patch.object(bus_app, "emit_event", fake_emit),
        mock.patch.object(bus_app, "hive_repo", lambda: repo),
        mock.patch.object(bus_app, "create_job", create_job or _default_create_job),
        flush_ctx,
    ):
        app_like = mock.Mock()
        with pytest.raises(_StopLoop):
            asyncio.run(bus_app.reaper_task(app_like))
    return tx_holder["tx"], emitted


async def _default_create_job(req):
    return {"id": f"synth-{req.kind}"}


def test_reaper_iteration_full_normal_path():
    with temp_bus():
        _init_repo()
        tpl = json.dumps({"kind": "e2e:char", "description": "synth job"})
        repo = FakeReaperRepo(
            candidates=[
                _orphan_candidate("job-stale"),  # age 4000 s → requeued
                _orphan_candidate("job-fresh", age=10.0),  # age 10 s  → dropped
            ],
            purged=3,
            due=[("sched-1", "nightly", SUBMITTER, 3600, tpl, 0)],
            sweep_test=["job-test"],
            sweep_done=["job-done", "job-test"],  # overlap → dedupe, test order kept
        )
        cascaded = []

        async def fake_cascade(db, job_ids, *, allow_active=False):
            cascaded.append(list(job_ids))
            return list(job_ids)

        released = []

        async def fake_release(db, dep_id, dep_status, *, emit_event=None):
            released.append((dep_id, dep_status))

        async def spy_flush(_repo):
            raise RuntimeError("capacity store down")  # must be swallowed

        with (
            mock.patch.object(bus_app, "_cascade_delete_jobs", fake_cascade),
            mock.patch.object(bus_app, "release_dependencies", fake_release),
        ):
            tx, emitted = _run_reaper_once(repo, flush=spy_flush)

        # Orphan requeue went through the REAL select_orphan_claims: only the
        # stale claim was selected, the fresh one dropped.
        assert repo.requeued == ["job-stale"]
        # Scheduler: fired once, next_at = now + interval.
        assert repo.schedules_fired == [("sched-1", NOW, NOW + 3600)]
        # Sweep: deduped (job-test appears once, test-tier order kept), cascade
        # called with the de-duped list, dependencies released per swept id.
        assert cascaded == [["job-test", "job-done"]]
        assert released == [
            ("job-test", bus_app.DEP_PURGED_STATUS),
            ("job-done", bus_app.DEP_PURGED_STATUS),
        ]
        # Events: one job.unclaimed (commit=False) for the requeue, one
        # schedule.fired for the fire.
        kinds = [k for k, _, _ in emitted]
        assert kinds == ["job.unclaimed", "schedule.fired"]
        assert emitted[0][2] is False and emitted[1][2] is True
        assert emitted[0][1]["id"] == "job-stale"
        assert emitted[0][1]["prior_claimer"] == "urn:agent:zeroclaw:dead:1"
        assert emitted[1][1]["fire_count"] == 1  # fcount 0 + 1
        # Commits: purge(1) + requeue(2) + schedule(3) + events-purge(4) +
        # sweep(5) = 5. The capacity-ledger flush raised and was swallowed.
        assert tx.commits == 5


def test_reaper_iteration_failed_requeue_is_skipped_not_fatal():
    with temp_bus():
        _init_repo()
        repo = FakeReaperRepo(
            candidates=[
                _orphan_candidate("job-a"),
                _orphan_candidate("job-b"),
            ],
            requeue_outcomes={"job-a": 0},  # job-a's requeue CAS fails
        )
        tx, emitted = _run_reaper_once(repo)
        # Both selected, both attempted; job-a's failure skips its event only.
        assert repo.requeued == ["job-a", "job-b"]
        unclaimed = [e for e in emitted if e[0] == "job.unclaimed"]
        assert [e[1]["id"] for e in unclaimed] == ["job-b"]
        # The batch still committed.
        assert tx.commits >= 1


def test_reaper_iteration_schedule_error_is_isolated_per_schedule():
    with temp_bus():
        _init_repo()
        tpl_ok = json.dumps({"kind": "e2e:char", "description": "ok"})
        tpl_bad = json.dumps({"kind": "e2e:char", "description": "bad"})
        repo = FakeReaperRepo(
            due=[
                ("s-ok", "ok", SUBMITTER, 60, tpl_ok, 1),
                ("s-bad", "bad", SUBMITTER, 60, tpl_bad, 2),
            ]
        )

        async def strict_create(req):
            if req.description == "bad":
                raise ValueError("cache reject")
            return {"id": "ok-1"}

        tx, emitted = _run_reaper_once(repo, create_job=strict_create)
        # s-bad's error was printed and skipped: only s-ok was marked fired,
        # and the batch still committed.
        assert repo.schedules_fired == [("s-ok", NOW, NOW + 60)]
        fired = [e for e in emitted if e[0] == "schedule.fired"]
        assert [e[1]["schedule_id"] for e in fired] == ["s-ok"]
        assert tx.commits >= 1


def test_reaper_iteration_bad_schedule_json_is_isolated():
    with temp_bus():
        _init_repo()
        repo = FakeReaperRepo(
            due=[
                ("s-badjson", "badjson", SUBMITTER, 60, "{not json", 0),
                ("s-ok", "ok", SUBMITTER, 60, json.dumps({"kind": "e2e:char", "description": "ok"}), 0),
            ]
        )
        tx, emitted = _run_reaper_once(repo)
        # The json.loads blow-up is caught per schedule: s-ok still fires.
        assert repo.schedules_fired == [("s-ok", NOW, NOW + 60)]
        assert tx.commits >= 1


def test_reaper_iteration_no_work_is_still_one_commit_cycle():
    with temp_bus():
        _init_repo()
        repo = FakeReaperRepo()  # nothing at all
        tx, emitted = _run_reaper_once(repo)
        assert repo.requeued == []
        assert emitted == []
        # The loop's final events-purge commit still runs (unconditional at
        # app.py:410) — nothing else was committed.
        assert tx.commits == 1


def test_reaper_iteration_error_is_swallowed_and_loop_continues():
    # The outer `except Exception` (app.py:462) prints `reaper error: ...`
    # and the loop CONTINUES to the next iteration. A failing repo must not
    # take down the reaper task: the error is printed, one body iteration is
    # lost, and the patched sleep drives the next iteration, where the same
    # failure is retried — still swallowed.
    with temp_bus():
        _init_repo()

        class FailingRepo(FakeReaperRepo):
            async def select_stale_agent_urns(self, db, *, stale_cutoff, offline_cutoff):
                raise RuntimeError("sqlite is down")

        repo = FailingRepo()
        tx_holder = {}
        state = {"sleeps": 0}

        class FrozenTime:
            @staticmethod
            def time():
                return NOW

        class FakeAsyncio:
            CancelledError = asyncio.CancelledError

            @staticmethod
            async def sleep(_s):
                state["sleeps"] += 1
                if state["sleeps"] > 2:
                    raise _StopLoop()
                await asyncio.sleep(0)

            create_task = staticmethod(asyncio.create_task)

        with (
            mock.patch.object(bus_app, "time", FrozenTime),
            mock.patch.object(bus_app, "asyncio", FakeAsyncio),
            mock.patch.object(bus_app, "connect_db", _fake_connect(tx_holder)),
            mock.patch.object(bus_app, "emit_event", lambda *a, **k: _no_emit()),
            mock.patch.object(bus_app, "hive_repo", lambda: repo),
        ):
            with pytest.raises(_StopLoop):
                asyncio.run(bus_app.reaper_task(mock.Mock()))

        # Two body iterations ran (each swallowed the same error), so the
        # loop did NOT die on the first failure.
        assert state["sleeps"] == 3, "the loop must continue after a body error"


async def _no_emit():
    return None


# ── the lifespan ─────────────────────────────────────────────────────────────


def test_lifespan_inits_hydrates_starts_and_stops_the_reaper():
    with temp_bus():
        _init_repo()
        loaded = {}
        closed = []

        async def fake_load(repo):
            loaded["rows"] = 2
            return 2

        class WrapRepo:
            """Wrap the real temp-bus repo: count closes, keep everything else."""

            def __init__(self, inner):
                self._inner = inner

            def __getattr__(self, name):
                return getattr(self._inner, name)

            async def close(self):
                closed.append(1)

        with (
            mock.patch.object(bus_app, "load_capacity_ledger", fake_load),
            mock.patch.object(deps, "_HIVE_REPO", WrapRepo(deps.hive_repo())),
        ):
            app = bus_app.app
            seen = {}

            async def main():
                async with bus_app.lifespan(app):
                    seen["task"] = app.state.reaper_task
                    assert not app.state.reaper_task.done()
                seen["cancelled"] = app.state.reaper_task.cancelled()

            asyncio.run(main())

        assert loaded["rows"] == 2, "the hydrate ran against the repo"
        assert seen["task"].cancelled(), "the reaper task was cancelled on shutdown"
        assert closed == [1], "repo.close() was awaited exactly once"


def test_lifespan_hydrate_error_is_swallowed_and_reaper_still_starts():
    with temp_bus():
        _init_repo()

        async def failing_load(repo):
            raise RuntimeError("capacity table missing")

        with mock.patch.object(bus_app, "load_capacity_ledger", failing_load):
            app = bus_app.app

            async def main():
                async with bus_app.lifespan(app):
                    # No raise from the failed hydrate; the reaper still runs.
                    assert not app.state.reaper_task.done()

            asyncio.run(main())


def test_lifespan_repo_close_is_called_even_when_hydrate_fails():
    with temp_bus():
        _init_repo()
        closed = []

        class WrapRepo:
            def __init__(self, inner):
                self._inner = inner

            def __getattr__(self, name):
                return getattr(self._inner, name)

            async def close(self):
                closed.append(1)

        async def failing_load(repo):
            raise RuntimeError("capacity table missing")

        with (
            mock.patch.object(bus_app, "load_capacity_ledger", failing_load),
            mock.patch.object(deps, "_HIVE_REPO", WrapRepo(deps.hive_repo())),
        ):

            async def main():
                async with bus_app.lifespan(bus_app.app):
                    pass

            asyncio.run(main())

        assert closed == [1]


# ── the app object and the facade's re-exports ───────────────────────────────


def test_app_object_metadata():
    assert bus_app.app.title == "GRAEAE Hive Mind"
    assert bus_app.app.version == __import__("hive").__version__


def _routed_paths(routes):
    """Flatten the app's routing table to the concrete route paths.

    A newer FastAPI keeps `include_router()` as a nested placeholder on
    `app.routes` (an included-router wrapper that carries no `path` of its
    own); the real routes hang off its `original_router`. Walk into those so
    the assertion characterises the routes the app actually serves rather
    than the shape of one FastAPI release's routing table.
    """
    for route in routes:
        nested = getattr(route, "original_router", None)
        if nested is not None:
            yield from _routed_paths(nested.routes)
        else:
            yield route


def test_app_includes_the_full_router_set():
    paths = {getattr(r, "path", None) for r in _routed_paths(bus_app.app.routes)}
    expected = {
        "/health",  # system
        "/v1/agents/register",  # agents
        "/v1/jobs",  # jobs
        "/v1/admin/jobs/requeue",  # admin
        "/v1/events",  # events
        "/v1/messages",  # messages
        "/mcp",  # mcp
        "/v1/stats/workers",  # stats
        "/v1/repos",  # repos
        "/v1/schedules",  # schedules
    }
    missing = {p for p in expected if p not in paths}
    assert not missing, f"routes missing from the app: {missing}"


def test_facade_reexports_the_router_entry_points():
    import hive.bus.routers.agents as agents_router
    import hive.bus.routers.jobs as jobs_router
    import hive.bus.routers.messages as messages_router
    import hive.bus.routers.system as system_router

    # The re-exports are the SAME functions the routers define (identity, not
    # a copy) — an external caller hitting the facade hits the live route.
    assert bus_app.register is agents_router.register
    assert bus_app.heartbeat is agents_router.heartbeat
    assert bus_app.list_agents is agents_router.list_agents
    assert bus_app.create_job is jobs_router.create_job
    assert bus_app.claim_job is jobs_router.claim_job
    assert bus_app.get_job is jobs_router.get_job
    assert bus_app.list_jobs is jobs_router.list_jobs
    assert bus_app.update_job is jobs_router.update_job
    assert bus_app.auto_retry_job is jobs_router.auto_retry_job
    assert bus_app.zcgate_release is jobs_router.zcgate_release
    assert bus_app.publish_message is messages_router.publish_message
    assert bus_app.list_messages is messages_router.list_messages
    assert bus_app.health is system_router.health
    assert bus_app.dashboard is system_router.dashboard


def test_facade_reexports_schemas_and_helpers():
    from hive.bus import schemas
    from hive.bus.routers.admin import admin_requeue_jobs as real_admin_requeue

    assert bus_app.RequeueRequest is schemas.RequeueRequest
    assert bus_app.PurgeRequest is schemas.PurgeRequest
    assert bus_app.ReclassifyRequest is schemas.ReclassifyRequest
    assert bus_app.JobPurgeRequest is schemas.JobPurgeRequest
    assert bus_app.admin_requeue_jobs is real_admin_requeue
    assert callable(bus_app.flush_capacity_ledger)
    assert callable(bus_app.load_capacity_ledger)


def test_facade_reexports_roles_and_schema():
    from hive.core import roles
    from hive.persistence import sqlite as sqlite_backend

    assert bus_app.ORCHESTRATOR_RUNTIMES is roles.ORCHESTRATOR_RUNTIMES
    assert bus_app.WORKER_ONLY_RUNTIMES is roles.WORKER_ONLY_RUNTIMES
    assert bus_app.SCHEMA is sqlite_backend.DDL


def test_facade_constants_are_the_live_values():
    assert bus_app.HEARTBEAT_REAP_INTERVAL == 30.0
    assert bus_app.HEARTBEAT_STALE_AFTER == 90.0
    assert bus_app.HEARTBEAT_OFFLINE_AFTER == 300.0
    assert bus_app.SSE_PING_INTERVAL == 15.0
    assert bus_app.EVENTS_RETAIN_HOURS == 168
    assert bus_app.CLAIM_STALE_AFTER == 1800.0
    assert bus_app.SWEEPABLE_STATUSES == ("done", "failed", "failed_completion", "cancelled", "dead-letter")
    # needs-review is intentionally NOT sweepable: it is the human queue.
    assert "needs-review" not in bus_app.SWEEPABLE_STATUSES
    assert "queued" not in bus_app.SWEEPABLE_STATUSES
    assert bus_app.CLAIM_STALE_AFTER_BY_KIND == {
        "orchestration": 3600.0,
        "investigation": 3600.0,
        "benchmark": 3600.0,
        "migration": 7200.0,
    }
    assert bus_app.CLAIM_HARD_MAX_AGE_BY_KIND == {"migration": 21600.0}
    assert bus_app.TEST_JOB_DESC_PATTERNS == (
        "e2e",
        "testdispatch",
        "append a one-line",
        "dated comment",
        "xfam",
        "validate native",
        "hive functional",
        "hive deploy e2e",
    )


def test_facade_agent_bus_alias_is_the_same_module():
    # The fleet imports this module as `agent_bus` — a root shim that is a
    # star-import of hive.bus.app (agent_bus.py: `from hive.bus.app import *`).
    # Star imports copy names into the shim's namespace, so the shim's
    # attributes are the SAME objects (public names); private names (underscore
    # prefix) are NOT re-exported by the star import and must be reached via
    # the package path.
    agent_bus = importlib.import_module("agent_bus")
    assert agent_bus.app is bus_app.app
    assert agent_bus.agent_offline_after is bus_app.agent_offline_after
    assert agent_bus.reap_agent_heartbeats is bus_app.reap_agent_heartbeats
    assert agent_bus.connect_db is bus_app.connect_db
    assert agent_bus.create_job is bus_app.create_job
    # Private name: not on the shim (star import skips _-names); via package.
    assert not hasattr(agent_bus, "_cancel_stale_jobs")
    assert bus_app._cancel_stale_jobs is not None
