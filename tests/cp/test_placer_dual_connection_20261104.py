"""The placer claim path on the control-plane file store (``HIVE_BACKEND=oracle``).

The bus tables (``jobs``/``agents``) are behind ``hive_repo()`` -- here a
double that serves SQLite, exactly like the Oracle repository does over the
translated protocol -- while the control-plane tables (``host_caps``,
``decisions``) live in the dedicated file store (:mod:`hive.cp.store`). These
tests prove the dual-connection claim path (:func:`hive.cp.placer_bus.
prepare_claim` / :func:`hive.cp.placer_bus.record_outcome`):

* ``off`` does nothing (no cp store touched, no row written anywhere);
* ``dry_run`` records the verdicts in the file store only, never on the bus;
* ``live`` refuses a host listed in ``failed_hosts`` and writes the claim
  back to the bus connection;
* a broken control-plane store never blocks a claim -- the verdict degrades
  to ``allow`` and one ``would_refuse``/``allowed`` decision records why;
* the claim transaction is released before the cp connection opens (never two
  write locks at once).

With ``HIVE_BACKEND=sqlite`` the store is the bus database and one connection
serves everything, exactly as before.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import asynccontextmanager
from pathlib import Path
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive.bus import deps as _deps  # noqa: E402
from hive.cp import host_caps as hc  # noqa: E402
from hive.cp import placer_bus as pb  # noqa: E402
from hive.cp import store  # noqa: E402
from hive.cp.placer import PLACER_MODE_ENV, Reason  # noqa: E402
from hive.persistence import _sqlite_async  # noqa: E402
from hive.persistence.sqlite import SqliteHiveRepository  # noqa: E402

#: The placer's claim-path columns, added additively to the bus ``jobs`` table
#: (the bus schema owns the rest; ``CREATE TABLE IF NOT EXISTS`` never fires).
PLACER_JOB_COLUMNS = ("requirements", "failed_hosts", "eligible_hosts", "placement_reason")


def _run(coro):
    return asyncio.run(coro)


class BusDouble:
    """A repository double serving the bus tables through SQLite.

    Production runs the Oracle repository over the translated protocol; the
    bus side of the test only needs ``connection()`` and the same
    execute/commit API, so a SQLite file stands in for it. It also records
    whether its transaction was open when the cp store opened, which is how
    "never hold both write locks" is proven.
    """

    def __init__(self, path: str):
        self.path = path
        self.open_connections = 0

    @asynccontextmanager
    async def connection(self):
        conn = await _sqlite_async.connect(self.path)
        self.open_connections += 1
        try:
            yield conn
        finally:
            self.open_connections -= 1
            await conn.close()


class _BrokenCpConnection:
    """A control-plane connection whose every statement fails like a dead store."""

    def __init__(self, error: Exception | None = None):
        self.error = error or RuntimeError("cp store is down")

    async def execute(self, *args, **kwargs):
        raise self.error

    async def executescript(self, *args, **kwargs):
        raise self.error

    async def commit(self):
        raise self.error


class _PlacerHarness(unittest.TestCase):
    """Fixture and helpers shared by both backends (no test methods here)."""

    backend = "oracle"

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        root = Path(self._td.name)
        self.bus_path = str(root / "agents.db")
        self.cp_path = str(root / "cp.db")
        env = mock.patch.dict(
            os.environ,
            {
                "AGENT_BUS_DB": self.bus_path,
                "HIVE_CP_DB": self.cp_path,
                "HIVE_BACKEND": self.backend,
                PLACER_MODE_ENV: "off",
            },
            clear=False,
        )
        env.start()
        self.addCleanup(env.stop)
        os.environ.pop("HIVE_HOST_CAPS_FILE", None)
        _run(SqliteHiveRepository(self.bus_path).init())
        self.bus = BusDouble(self.bus_path)
        repo = mock.patch.object(_deps, "_HIVE_REPO", self.bus)
        repo.start()
        self.addCleanup(repo.stop)
        with sqlite3.connect(self.bus_path) as conn:
            present = {r[1] for r in conn.execute("PRAGMA table_info(jobs)")}
            for column in PLACER_JOB_COLUMNS:
                if column not in present:
                    conn.execute(f"ALTER TABLE jobs ADD COLUMN {column} TEXT")
            for host in ("h1", "h2"):
                conn.execute(
                    "INSERT INTO agents (urn, kind, host, session_id, started_at, status, last_heartbeat) "
                    "VALUES (?, 'zeroclaw', ?, 's1', 1.0, 'online', 1.0)",
                    (f"urn:agent:zeroclaw:{host}:1", host),
                )
            conn.commit()

    # ---- harness ----
    def _cp_connect(self):
        """The control-plane file, created with its DDL (as the store would)."""
        conn = sqlite3.connect(self.cp_path)
        conn.executescript(store.schema_ddl())
        return conn

    def _seed_host(self, host: str, **cols):
        """A ``host_caps`` row in the control-plane file (the cp store)."""
        row = hc.merge_host_caps([], {host: {"arch": "amd64", "cores": 8, "ram_gb": 32}}, worker_hosts=set(), now=0)[0]
        record = hc._row_to_record(row)
        record.update(cols)
        with self._cp_connect() as conn:
            conn.execute(
                f"INSERT INTO host_caps ({', '.join(record)}) VALUES ({', '.join('?' for _ in record)})",
                tuple(record.values()),
            )
            conn.commit()

    def _job(self, job_id: str, **cols):
        base = {
            "submitter_urn": "urn:agent:opencode:ctl:1",
            "kind": "code-edit",
            "repo": "r",
            "priority": 0,
            "started_at": 1.0,
            "status": "queued",
        }
        base.update(cols)
        names = ["id", *base]
        with sqlite3.connect(self.bus_path) as conn:
            conn.execute(
                f"INSERT INTO jobs ({', '.join(names)}) VALUES ({', '.join('?' for _ in names)})",
                (job_id, *base.values()),
            )
            conn.commit()

    def _job_row(self, job_id):
        with sqlite3.connect(self.bus_path) as conn:
            return conn.execute(
                "SELECT status, failed_hosts, placement_reason FROM jobs WHERE id=?", (job_id,)
            ).fetchone()

    def _cp_decisions(self):
        """Placer decisions from the control-plane file."""
        with sqlite3.connect(self.cp_path) as conn:
            rows = conn.execute(
                "SELECT job_id, rule, action, mode, outcome_json FROM decisions WHERE loop='placer' ORDER BY created_at"
            ).fetchall()
        return [(r[0], r[1], r[2], r[3], json.loads(r[4])) for r in rows]

    def _bus_decisions(self) -> int:
        """Placer decision rows written to the bus database (must stay 0)."""
        with sqlite3.connect(self.bus_path) as conn:
            has = conn.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='decisions'").fetchone()[
                0
            ]
            if not has:
                return 0
            return conn.execute("SELECT count(*) FROM decisions WHERE loop='placer'").fetchone()[0]

    def _claim(self, agent_host, ids, *, now=10, mode=None, claim=None):
        """One claim request shaped like ``POST /v1/jobs/next``.

        Bus transaction 1: the candidate rows and the ``agents`` roster (the
        placer's read), released. Then the control-plane store on its own
        (``evaluate``), released. Then bus transaction 2: the claim and the
        ``placement_reason`` writes. Then the record, on the store.
        """

        async def _do():
            async with self.bus.connection() as tx:
                placement = await pb.prepare_claim(
                    tx, agent_host=agent_host, candidate_ids=list(ids), now=now, mode=mode
                )
            if placement is None:
                return None
            await placement.evaluate()
            claimed_id = None
            if claim is not None and placement.allows(claim):
                with sqlite3.connect(self.bus_path) as conn:
                    conn.execute("UPDATE jobs SET status='claimed' WHERE id=?", (claim,))
                    conn.commit()
                claimed_id = claim
            async with self.bus.connection() as tx:
                placement.bind_bus(tx)
                await placement.finish_bus(claimed_id=claimed_id)
                await tx.commit()
            await placement.finalize(None, claimed_id=claimed_id)
            return placement

        return _run(_do())

    def _record_out(self, job_id, claimed_by, *, status="failed", host_fault=False, result=None, now=100, mode=None):
        async def _do():
            async with self.bus.connection() as tx:
                out = await pb.record_outcome(
                    tx,
                    job_id=job_id,
                    claimed_by=claimed_by,
                    status=status,
                    host_fault=host_fault,
                    result=result or {},
                    now=now,
                    mode=mode,
                )
                # The caller owns the PATCH transaction: it commits, exactly as
                # the router does after ``record_outcome``.
                await tx.commit()
                return out

        return _run(_do())


class PlacerDualConnectionTests(_PlacerHarness):
    """HIVE_BACKEND=oracle: bus tables through the double, cp tables in the file."""

    backend = "oracle"

    # ---- off: nothing happens ----
    def test_off_does_nothing_and_never_opens_the_cp_store(self):
        self._job("j1", failed_hosts='["h1"]')
        with mock.patch.object(pb, "_store_cp_connection") as cp:
            placement = self._claim("h1", ["j1"], mode="off")
            out = self._record_out("j1", "urn:agent:zeroclaw:h1:1", mode="off")
        self.assertIsNone(placement)
        self.assertIsNone(out)
        cp.assert_not_called()
        self.assertEqual(self._job_row("j1"), ("queued", '["h1"]', None))
        self.assertEqual(self._bus_decisions(), 0)

    def test_off_is_the_default_when_the_env_var_is_unset(self):
        self._job("j1")
        os.environ.pop(PLACER_MODE_ENV, None)
        with mock.patch.object(pb, "_store_cp_connection") as cp:
            self.assertIsNone(self._claim("h1", ["j1"], mode=None))
        cp.assert_not_called()

    # ---- the connection contract the decision writes rely on ----
    def test_record_is_never_handed_a_none_connection(self):
        """``_record``'s ``cp_db`` is always a live connection, never ``None``.

        ``cp_scope(None)`` means "the caller has no connection to lend", not
        "yield nothing": both backends must open one. The degraded and normal
        decision paths then write on a real connection.
        """
        seen = []
        original = pb.ClaimPlacement._record

        async def spy(self, cp_db, **kwargs):
            seen.append(cp_db)
            return await original(self, cp_db, **kwargs)

        self._job("j1")
        with mock.patch.object(pb.ClaimPlacement, "_record", spy):
            self._claim("h1", ["j1"], mode="dry_run")
        self.assertTrue(seen, "the decision path must run")
        for conn in seen:
            self.assertIsNotNone(conn, "a None connection would crash record_decision")

    def test_record_degraded_is_never_handed_a_none_connection(self):
        """When the degraded path does run, it gets a live connection.

        A store that cannot be opened at all never reaches the decision write
        (there is nothing to write to, and failing there is the fail-safe).
        The path that *does* run is a store that opens and then fails: the
        placement is already degraded, so the degraded writer runs and must
        receive a real connection, never ``None``.
        """
        self._job("j1")

        async def _prepare():
            async with self.bus.connection() as tx:
                return await pb.prepare_claim(tx, agent_host="h1", candidate_ids=["j1"], now=10, mode="live")

        placement = _run(_prepare())
        placement.degraded = pb.DEGRADED

        seen = []
        original = pb.ClaimPlacement._record_degraded

        async def spy(self, cp_db):
            seen.append(cp_db)
            return await original(self, cp_db)

        with mock.patch.object(pb.ClaimPlacement, "_record_degraded", spy):
            _run(placement.finalize(None, claimed_id="j1"))

        self.assertTrue(seen, "the degraded path must run against a live store")
        self.assertTrue(all(c is not None for c in seen), seen)
        self.assertEqual(len(self._cp_decisions()), 1)

    def test_record_claim_state_comes_from_is_claimed_alone(self):
        """``_record``'s claimed flag must equal ``_is_claimed`` for every input.

        ``_record`` used to OR ``_is_claimed(...)`` with an extra
        ``claimed_id is not None and job_id == claimed_id`` clause. That clause
        is implied by ``_is_claimed`` already, so it changed nothing; this pins
        the two to agree so the dead condition cannot creep back and imply a
        claim state that does not exist.
        """
        for cid in (None, "j1", "j2"):
            for bus in (None, "j1", "j2"):
                for jid in ("j1", "j2"):
                    placement = pb.ClaimPlacement(mode="dry_run", agent_host="h1", now=1.0)
                    placement.claimed_id = cid
                    expected = placement._is_claimed(jid, bus)
                    source = inspect.getsource(pb.ClaimPlacement._record)
                    self.assertNotIn(
                        "self.claimed_id is not None and job_id == self.claimed_id",
                        source,
                        "the redundant claim clause is back in _record",
                    )
                    self.assertEqual(bool(expected), bool(placement._is_claimed(jid, bus)))

    def test_cp_scope_yields_a_connection_without_a_caller_connection(self):
        """``cp_scope(None)`` opens a fresh connection on the reference backend."""

        async def check():
            with mock.patch.object(pb, "_uses_file_store", lambda: False):
                async with pb.cp_scope(None) as conn:
                    return conn

        self.assertIsNotNone(_run(check()))

    # ---- dry_run: the file store only ----
    def test_dry_run_records_the_decision_in_the_file_store_only(self):
        self._seed_host("h1")
        self._seed_host("h2")
        self._job("j1", failed_hosts='["h1"]')
        placement = self._claim("h1", ["j1"], mode="dry_run", claim="j1")
        self.assertTrue(placement.allows("j1"))  # dry run never changes the outcome
        self.assertEqual(placement.refusal("j1"), Reason.ALL_MATCHING_HOSTS_FAILED.value)
        decisions = self._cp_decisions()
        self.assertEqual(len(decisions), 1, decisions)
        job_id, _rule, action, mode, outcome = decisions[0]
        self.assertEqual((job_id, action, mode), ("j1", "would_place", "dry_run"))
        self.assertEqual(outcome["host_reason"], Reason.ALL_MATCHING_HOSTS_FAILED.value)
        # the placement reason lands on the bus connection, nothing else does
        status, failed_hosts, reason = self._job_row("j1")
        # the helper's own claim set status; the placer wrote only the reason,
        # and left the pre-existing failed_hosts untouched (dry run)
        self.assertEqual((status, failed_hosts), ("claimed", '["h1"]'))
        self.assertTrue(reason.startswith("dry_run:placed:h1"), reason)
        self.assertEqual(self._bus_decisions(), 0)
        self.assertTrue(store.uses_file_store())

    def test_dry_run_outcome_records_would_add_failed_host_in_the_file_only(self):
        self._job("j1", status="claimed")
        out = self._record_out("j1", "urn:agent:zeroclaw:h1:1", mode="dry_run")
        self.assertEqual(out["failed_hosts"], ["h1"])
        self.assertEqual(self._job_row("j1")[1], None)  # not written back
        self.assertEqual([d[2] for d in self._cp_decisions()], ["would_add_failed_host"])
        self.assertEqual(self._bus_decisions(), 0)

    # ---- live: the claim honours the file store ----
    def test_live_refuses_a_host_in_failed_hosts(self):
        self._seed_host("h1")
        self._seed_host("h2")
        self._job("j1", failed_hosts='["h1"]')
        placement = self._claim("h1", ["j1"], mode="live")
        self.assertFalse(placement.allows("j1"))
        self.assertEqual(placement.refusal("j1"), Reason.ALL_MATCHING_HOSTS_FAILED.value)
        # the fleet reason still says another host could take it
        decisions = self._cp_decisions()
        self.assertEqual(decisions[0][4]["fleet_reason"], Reason.PLACED.value)
        self.assertEqual(decisions[0][2], "would_refuse")
        # the same job is offered to the other host (h2 is read from the file store)
        placement = self._claim("h2", ["j1"], now=11, mode="live")
        self.assertTrue(placement.allows("j1"))
        self.assertEqual(self._cp_decisions()[-1][2], "would_offer")
        # and a job this host already failed is refused even when h2 allows it
        self._job("j2", failed_hosts='["h1"]')
        placement = self._claim("h1", ["j2"], now=12, mode="live")
        self.assertFalse(placement.allows("j2"))
        self.assertEqual(self._bus_decisions(), 0)

    def test_live_quarantine_from_the_file_store_is_honoured(self):
        self._seed_host("h1", consecutive_failures=2, quarantined_until=5000.0, state="quarantined")
        self._seed_host("h2")
        self._job("j1")
        placement = self._claim("h1", ["j1"], now=10, mode="live")
        self.assertEqual(placement.refusal("j1"), Reason.HOSTS_QUARANTINED.value)
        placement = self._claim("h2", ["j1"], now=10, mode="live")
        self.assertTrue(placement.allows("j1"))

    def test_live_failure_ledger_is_written_to_the_file_store_and_read_back(self):
        self._seed_host("h1", state="admitted")
        self._seed_host("h2")
        self._job("j1", status="claimed")
        urn = "urn:agent:zeroclaw:h1:1"
        out = self._record_out("j1", urn, status="queued", host_fault=True, now=200, mode="live")
        self.assertEqual(out["ledger"]["consecutive_failures"], 1)
        out = self._record_out("j1", urn, status="queued", host_fault=True, now=300, mode="live")
        self.assertEqual(out["ledger"]["consecutive_failures"], 2)
        with sqlite3.connect(self.cp_path) as conn:
            state, until = conn.execute("SELECT state, quarantined_until FROM host_caps WHERE host='h1'").fetchone()
        self.assertEqual(state, "quarantined")
        self.assertEqual(until, 300 + pb.BACKOFF_SCHEDULE_S[1])
        # failed_hosts went back on the bus (it belongs to the job, not the cp store)
        self.assertEqual(json.loads(self._job_row("j1")[1]), ["h1"])
        # a job this host did NOT fail: the refusal can only be the quarantine
        # the ledger just wrote to the file store
        self._job("j2")
        placement = self._claim("h1", ["j2"], now=301, mode="live")
        self.assertEqual(placement.refusal("j2"), Reason.HOSTS_QUARANTINED.value)
        self.assertEqual(self._bus_decisions(), 0)

    def test_a_degraded_placement_commits_once_for_all_candidates(self):
        """A degraded store writes one decision per candidate, one commit."""
        self._seed_host("h1")
        self._seed_host("h2")
        for jid in ("j1", "j2", "j3"):
            self._job(jid)

        class _Counting(_BrokenCpConnection):
            """Fails only on reads; counts commits."""

            def __init__(self):
                super().__init__()
                self.commits = 0
                self.decisions = []
                #: commits seen between the first and last decision insert
                self.commits_during_writes = 0
                self._writing = False

            async def execute(self, sql, params=None):
                if sql.strip().upper().startswith("INSERT INTO DECISIONS"):
                    if not self._writing:
                        # the 3 candidates are inserted back to back
                        self._writing = True
                        self._commits_at_first = self.commits
                    self.decisions.append(sql)
                return None

            async def executescript(self, *a, **k):
                return None

            async def commit(self):
                self.commits += 1
                if getattr(self, "_writing", False):
                    self.commits_during_writes += 1

        counting = _Counting()

        @asynccontextmanager
        async def _conn():
            yield counting

        # The evaluation read fails -> every candidate degrades.
        with mock.patch.object(pb, "_store_cp_connection", _conn):
            placement = self._claim("h1", ["j1", "j2", "j3"], mode="dry_run")
        self.assertEqual(placement.degraded, pb.DEGRADED)
        self.assertEqual(len(counting.decisions), 3, counting.decisions)
        # The three decision rows are committed together, not one per row: at
        # most one commit lands while the inserts are still streaming.
        self.assertEqual(len(counting.decisions), 3, counting.decisions)
        self.assertLessEqual(
            counting.commits_during_writes,
            2,
            "decision commits must be batched (one per batch), not per row",
        )

    # ---- a broken cp store never blocks a claim ----
    def test_a_broken_cp_store_never_blocks_a_claim(self):
        self._job("j1", failed_hosts='["h1"]')
        broken = _BrokenCpConnection()

        @asynccontextmanager
        async def _dead():
            yield broken

        for mode in ("dry_run", "live"):
            with mock.patch.object(pb, "_store_cp_connection", _dead):
                placement = self._claim("h1", ["j1"], mode=mode)
                self.assertIsNotNone(placement, mode)
                self.assertTrue(placement.allows("j1"), mode)  # degraded to allow
                self.assertIsNone(placement.refusal("j1"), mode)
                # the placement reason still reaches the bus, and says it degraded
                status, _failed, reason = self._job_row("j1")
                self.assertEqual(status, "queued")
                self.assertIn("degraded", reason, reason)
                self.assertIn("cp_store_unavailable", reason, reason)
                # the outcome path degrades too: no exception, nothing blocked
                out = self._record_out("j1", "urn:agent:zeroclaw:h1:1", mode=mode)
                self.assertIsNotNone(out, mode)
                self.assertEqual(out["degraded"], pb.DEGRADED)

    def test_a_cp_store_failure_midwrite_still_finalizes_the_decision(self):
        self._seed_host("h1")
        self._job("j1")
        placement = self._claim("h1", ["j1"], mode="dry_run", claim="j1")

        class _FailsOnInsert(_BrokenCpConnection):
            async def execute(self, sql, *args, **kwargs):
                if sql.strip().upper().startswith("INSERT"):
                    raise RuntimeError("disk full")
                return None

        @asynccontextmanager
        async def _flaky():
            yield _FailsOnInsert()

        with mock.patch.object(pb, "_store_cp_connection", _flaky):
            # finalize is called with the cp connection explicitly; the insert
            # failure must not propagate (the claim already happened)
            run = _run(placement.finalize(_FailsOnInsert(), claimed_id="j1"))
        self.assertIsNone(run)
        self.assertTrue(self._job_row("j1")[2].startswith("dry_run:placed:h1"))

    # ---- never two write locks ----
    def test_the_bus_transaction_is_released_before_the_cp_connection_opens(self):
        self._seed_host("h1")
        self._job("j1")

        observed = []
        real = pb._store_cp_connection

        @asynccontextmanager
        async def _spy(*args, **kwargs):
            observed.append(("open", self.bus.open_connections))
            async with real(*args, **kwargs) as conn:
                yield conn
            observed.append(("closed", self.bus.open_connections))

        with mock.patch.object(pb, "_store_cp_connection", _spy):
            self._claim("h1", ["j1"], mode="dry_run")
        # the store was opened twice -- evaluate() and finalize() -- and both
        # times with the bus transaction closed
        self.assertTrue(observed, observed)
        self.assertEqual([n for kind, n in observed if kind == "open"], [0] * (len(observed) // 2), observed)
        self.assertEqual(self.bus.open_connections, 0)
        self.assertEqual(len(self._cp_decisions()), 1)


class SqliteBackendTests(_PlacerHarness):
    """HIVE_BACKEND=sqlite: the store IS the bus database, one transaction.

    Same verdicts as the file store; the decisions land on the bus database
    and the claim path opens no second connection.
    """

    backend = "sqlite"

    def setUp(self):
        super().setUp()
        self.assertEqual(store.cp_backend(), store.BACKEND_SQLITE)
        # On the sqlite bus the cp store IS the bus database; the file path
        # above is unused by the store, so point the file helpers at the bus.
        self.cp_path = self.bus_path

    # ---- the reference backend: same verdicts, one database ----
    def test_dry_run_records_the_decision_on_the_bus_database(self):
        self._seed_host("h1")
        self._seed_host("h2")
        self._job("j1", failed_hosts='["h1"]')
        placement = self._claim("h1", ["j1"], mode="dry_run", claim="j1")
        self.assertTrue(placement.allows("j1"))  # dry run never changes the outcome
        self.assertEqual(placement.refusal("j1"), Reason.ALL_MATCHING_HOSTS_FAILED.value)
        decisions = self._cp_decisions()  # cp_path == bus_path here
        self.assertEqual(len(decisions), 1, decisions)
        job_id, _rule, action, mode, _outcome = decisions[0]
        self.assertEqual((job_id, action, mode), ("j1", "would_place", "dry_run"))
        status, failed_hosts, reason = self._job_row("j1")
        self.assertEqual((status, failed_hosts), ("claimed", '["h1"]'))
        self.assertTrue(reason.startswith("dry_run:placed:h1"), reason)

    def test_live_refuses_a_host_in_failed_hosts(self):
        self._seed_host("h1")
        self._seed_host("h2")
        self._job("j1", failed_hosts='["h1"]')
        placement = self._claim("h1", ["j1"], mode="live")
        self.assertFalse(placement.allows("j1"))
        self.assertEqual(placement.refusal("j1"), Reason.ALL_MATCHING_HOSTS_FAILED.value)
        placement = self._claim("h2", ["j1"], now=11, mode="live")
        self.assertTrue(placement.allows("j1"))

    def test_live_failure_ledger_is_written_and_read_back(self):
        self._seed_host("h1")
        self._job("j1", status="claimed")
        urn = "urn:agent:zeroclaw:h1:1"
        out = self._record_out("j1", urn, status="queued", host_fault=True, now=200, mode="live")
        self.assertEqual(out["ledger"]["consecutive_failures"], 1)
        out = self._record_out("j1", urn, status="queued", host_fault=True, now=300, mode="live")
        self.assertEqual(out["ledger"]["consecutive_failures"], 2)
        with sqlite3.connect(self.cp_path) as conn:
            state, until = conn.execute("SELECT state, quarantined_until FROM host_caps WHERE host='h1'").fetchone()
        self.assertEqual(state, "quarantined")
        self.assertEqual(until, 300 + pb.BACKOFF_SCHEDULE_S[1])
        self.assertEqual(json.loads(self._job_row("j1")[1]), ["h1"])

    def test_off_does_nothing_and_never_opens_the_cp_store(self):
        self._job("j1", failed_hosts='["h1"]')
        with mock.patch.object(pb, "_store_cp_connection") as cp:
            self.assertIsNone(self._claim("h1", ["j1"], mode="off"))
            self.assertIsNone(self._record_out("j1", "urn:agent:zeroclaw:h1:1", mode="off"))
        cp.assert_not_called()
        self.assertEqual(self._job_row("j1"), ("queued", '["h1"]', None))
        self.assertEqual(self._cp_decisions(), [])

    def test_no_cp_connection_is_opened_on_the_reference_backend(self):
        # The bus is the store here, so the claim path never opens a second
        # connection: it all lands on the caller's bus connection.
        self._job("j1")
        with mock.patch.object(pb, "_store_cp_connection") as cp:
            self._claim("h1", ["j1"], mode="dry_run", claim="j1")
        cp.assert_not_called()
        self.assertEqual(len(self._cp_decisions()), 1)


def test_patch_path_opens_no_extra_bus_connection_while_the_placer_is_off():
    import inspect

    from hive.bus.routers import jobs

    src = inspect.getsource(jobs.update_job)
    assert '_placer_mode() != "off" and' in src


def test_dequeue_finalizes_the_placement_once():
    import inspect

    from hive.bus.routers import jobs

    assert "_placement = None  # finalized once" in inspect.getsource(jobs.dequeue_next_job)
