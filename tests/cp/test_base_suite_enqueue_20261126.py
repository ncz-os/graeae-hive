import asyncio
import sqlite3
import time

import pytest

from hive.cp import board_view, live_mergetrain, merge_train, verify_ledger
from hive.cp.live_registry import Refused


class Cursor:
    def __init__(self, cursor):
        self.cursor = cursor

    async def fetchone(self):
        return self.cursor.fetchone()

    async def fetchall(self):
        return self.cursor.fetchall()


class AsyncConnection:
    def __init__(self):
        self.db = sqlite3.connect(":memory:")
        merge_train.create_schema(self.db)

    async def execute(self, sql, params=()):
        return Cursor(self.db.execute(sql, params))

    async def commit(self):
        self.db.commit()

    async def rollback(self):
        self.db.rollback()


class Client:
    actor_urn = "urn:test"

    def __init__(self):
        self.merge_queue_connection = AsyncConnection()
        self.specs = []

    def submit_job(self, spec):
        self.specs.append(dict(spec))
        return {"id": f"child-{len(self.specs)}"}


def test_target_tip_enqueue_deduplicates_and_rate_limits_lane(monkeypatch):
    monkeypatch.setenv("HIVE_CP_BASE_SUITE_ENQUEUE_MIN_S", "600")
    client = Client()

    async def enqueue(tip):
        with pytest.raises(Refused):
            await live_mergetrain.queue_base_suite(client, "repo", "main", tip, "j1")

    asyncio.run(enqueue("a" * 40))
    with pytest.raises(Refused, match="base_suite_queued"):
        asyncio.run(live_mergetrain.queue_base_suite(client, "repo", "main", "a" * 40, "j2"))
    with pytest.raises(Refused, match="base_suite_enqueue_rate_limited"):
        asyncio.run(live_mergetrain.queue_base_suite(client, "repo", "main", "b" * 40, "j3"))
    assert len(client.specs) == 1


def test_stale_null_child_reservation_is_retried():
    client = Client()
    tip = "e" * 40
    client.merge_queue_connection.db.execute(
        "INSERT INTO base_suite_enqueue VALUES (?,?,?,?,NULL,?)",
        ("repo", "repo", "main", tip, time.time() - 15 * 60 - 1),
    )
    client.merge_queue_connection.db.commit()

    with pytest.raises(Refused, match="base_suite_queued"):
        asyncio.run(live_mergetrain.queue_base_suite(client, "repo", "main", tip, "j1"))

    row = client.merge_queue_connection.db.execute(
        "SELECT child_id FROM base_suite_enqueue WHERE lane=? AND tip_sha=?", ("repo", tip)
    ).fetchone()
    assert row == ("child-1",)
    assert len(client.specs) == 1


def test_fresh_null_child_reservation_still_refuses():
    client = Client()
    tip = "f" * 40
    client.merge_queue_connection.db.execute(
        "INSERT INTO base_suite_enqueue VALUES (?,?,?,?,NULL,?)",
        ("repo", "repo", "main", tip, time.time() - 60),
    )
    client.merge_queue_connection.db.commit()

    with pytest.raises(Refused, match="base_suite_queued"):
        asyncio.run(live_mergetrain.queue_base_suite(client, "repo", "main", tip, "j1"))

    assert client.specs == []


def test_enqueue_refuses_cleanly_when_legacy_store_has_no_enqueue_table():
    client = Client()
    client.merge_queue_connection.db.execute("DROP TABLE base_suite_enqueue")
    with pytest.raises(Refused, match="base_suite_enqueue_unavailable"):
        asyncio.run(live_mergetrain.queue_base_suite(client, "repo", "main", "c" * 40, "j1"))
    assert client.specs == []


@pytest.mark.parametrize("response", [RuntimeError("bus unavailable"), {}])
def test_failed_submit_releases_base_suite_reservation(response):
    client = Client()
    if isinstance(response, Exception):
        def submit(_spec):
            raise response
    else:
        def submit(_spec):
            return response
    client.submit_job = submit
    with pytest.raises((RuntimeError, Refused)):
        asyncio.run(live_mergetrain.queue_base_suite(client, "repo", "main", "d" * 40, "j1"))
    rows = client.merge_queue_connection.db.execute("SELECT * FROM base_suite_enqueue").fetchall()
    assert rows == []


def test_lane_facts_expose_queued_target_sha():
    conn = AsyncConnection()
    conn.db.execute(
        "INSERT INTO base_suite_enqueue VALUES (?,?,?,?,?,?)",
        ("repo", "repo", "main", "a" * 40, "child-1", 1000.0),
    )
    facts = asyncio.run(board_view.read_lane_facts(conn, now=1001.0, target_tips={"repo": "a" * 40}))
    assert facts["repo"]["base_suite_reason"] == "queued for " + "a" * 12


@pytest.fixture
def submitted_base_check(monkeypatch):
    client = Client()
    db = client.merge_queue_connection.db
    db.executescript(verify_ledger.DDL)
    client.bus_job_rows = []
    now = 10 * 86400
    monkeypatch.setattr(live_mergetrain.time, "time", lambda: now)
    tip = "b" * 40
    old = now - verify_ledger.REUSE_TTL_S - 10
    db.execute("INSERT INTO base_suite_enqueue VALUES (?,?,?,?,?,?)", ("repo", "repo", "main", tip, "prior", old))
    db.commit()

    def evidence(child="prior", status="measured", age=verify_ledger.REUSE_TTL_S + 1, reason=None):
        at = now - age
        result = {"head_sha": tip, "base_sha": tip, "failure_reason": reason}
        if status == "measured":
            result.update(tests_base={"passed": 10, "failed": 0}, tests_head={"passed": 10, "failed": 0})
        row = {
            "id": child,
            "repo": "repo",
            "kind": "verify:build:zeroclaw",
            "created_at": old,
            "ended_at": at,
            "status": "done" if status == "measured" else status,
            "result": result,
            "description": f"[verify-base-suite] Read-only repository suite verification at exact target tip {tip}.",
        }
        counts = asyncio.run(verify_ledger.record_children(client.merge_queue_connection, [row], now=now))
        assert counts["recorded"] == 1
        db.commit()

    def enqueue():
        return asyncio.run(live_mergetrain.queue_base_suite(client, "repo", "main", tip, "j2"))

    return client, db, evidence, enqueue


def test_expired_measured_base_resubmits_once_with_same_tip_key(submitted_base_check):
    client, db, evidence, enqueue = submitted_base_check
    evidence()
    for _ in range(2):
        with pytest.raises(Refused, match="base_suite_queued"):
            enqueue()
    assert len(client.specs) == 1
    assert client.specs[0]["idempotency_key"] == "verify-base-suite:repo:main:" + "b" * 40
    assert db.execute("SELECT child_id FROM base_suite_enqueue").fetchone() == ("child-1",)
    normal = asyncio.run(verify_ledger.load(client.merge_queue_connection, now=time.time()))
    assert not normal.entries  # a target checked against itself is not a delivery-verification attempt


@pytest.mark.parametrize(("payload", "expected"), [({"jobs": []}, []), ({"unavailable": True}, None)])
def test_live_tick_attaches_actual_job_snapshot(tmp_path, monkeypatch, payload, expected):
    from hive.cp import runner

    monkeypatch.setenv("HIVE_CP_ACTOR_URN", "urn:test")
    clients = []
    factory = runner._live_bus_client

    def build(*args, **kwargs):
        actual = factory(*args, **kwargs)
        if actual is not None:
            clients.append(actual)
        return actual

    async def mode(conn, loop, stamp):
        return "live" if loop == "merge_train" else "off"

    monkeypatch.setattr(runner, "_live_bus_client", build)
    monkeypatch.setattr(runner, "loop_mode", mode)
    runner.tick(
        connection=runner.sqlite_connection(str(tmp_path / "cp.db")),
        bus_url="",
        fetcher=lambda: payload,
        hosts_fetcher=lambda: {"hosts": []},
    )
    assert len(clients) == 1
    assert clients[0].bus_job_rows == expected


@pytest.mark.parametrize("fact", ["missing_child", "unavailable_snapshot", "active_child", "fresh_measurement"])
def test_uncertain_or_active_base_reservation_waits(submitted_base_check, fact):
    client, db, evidence, enqueue = submitted_base_check
    if fact != "missing_child":
        evidence(age=30 if fact == "fresh_measurement" else verify_ledger.REUSE_TTL_S + 1)
    if fact == "unavailable_snapshot":
        client.bus_job_rows = None
    if fact == "active_child":
        client.bus_job_rows = [{"id": "prior", "status": "running"}]
    with pytest.raises(Refused):
        enqueue()
    assert client.specs == []
    assert db.execute("SELECT child_id FROM base_suite_enqueue").fetchone() == ("prior",)


@pytest.mark.parametrize(("failures", "age", "submits"), [(1, 1, 0), (1, 1200, 1), (3, 1200, 0)])
def test_infrastructure_failure_backoff_and_attempt_limit(submitted_base_check, failures, age, submits):
    client, _, evidence, enqueue = submitted_base_check
    for n in range(failures):
        evidence("prior" if n == 0 else f"previous-{n}", "failed", age + n * 1000, "worker_lost")
    with pytest.raises(Refused):
        enqueue()
    assert len(client.specs) == submits


@pytest.mark.parametrize("bus_failure", [True, False])
def test_stale_submitter_cannot_replace_newer_reservation(submitted_base_check, bus_failure):
    client, db, evidence, enqueue = submitted_base_check
    evidence()

    def delayed_response(_):
        db.execute("UPDATE base_suite_enqueue SET child_id='newer', enqueued_at=enqueued_at+1800")
        db.commit()
        if bus_failure:
            raise RuntimeError("connection lost after submit")
        return {"id": "stale"}

    client.submit_job = delayed_response
    with pytest.raises((Refused, RuntimeError)):
        enqueue()
    assert db.execute("SELECT child_id FROM base_suite_enqueue").fetchone() == ("newer",)


def test_two_connections_keep_retry_and_crash_recovery_idempotent(submitted_base_check, tmp_path, monkeypatch):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    client, db, evidence, enqueue = submitted_base_check
    evidence()
    path = tmp_path / "base-queue.db"
    main_conn = sqlite3.connect(path)
    db.backup(main_conn)
    client.merge_queue_connection.db = main_conn
    submitted = threading.Event()
    release = threading.Event()
    requests = []

    class SimulatedCrash(BaseException):
        pass

    def first():
        other = Client()
        other.bus_job_rows = []
        other.merge_queue_connection.db.close()
        other.merge_queue_connection.db = sqlite3.connect(path)

        def submit(spec):
            requests.append(spec["idempotency_key"])
            submitted.set()
            assert release.wait(5)
            raise SimulatedCrash()

        other.submit_job = submit
        try:
            asyncio.run(live_mergetrain.queue_base_suite(other, "repo", "main", "b" * 40, "j1"))
        finally:
            other.merge_queue_connection.db.close()

    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(first)
            try:
                assert submitted.wait(5)
                with pytest.raises(Refused, match="base_suite_queued"):
                    enqueue()
                assert client.specs == []
            finally:
                release.set()
            with pytest.raises(SimulatedCrash):
                future.result(timeout=5)
        assert main_conn.execute("SELECT child_id FROM base_suite_enqueue").fetchone() == ("prior",)
        resumed_at = time.time() + 1800
        monkeypatch.setattr(live_mergetrain.time, "time", lambda: resumed_at)
        with pytest.raises(Refused, match="base_suite_queued"):
            enqueue()
        assert requests == [client.specs[0]["idempotency_key"]]
        assert main_conn.execute("SELECT child_id FROM base_suite_enqueue").fetchone() == ("child-1",)
    finally:
        main_conn.close()
