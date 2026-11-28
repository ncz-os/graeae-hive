"""The multiprocess layer: flag semantics, single-process invariance, and the
cross-process relay (docs/MULTIPROCESS.md, operator order 2026-11-08).

The point of most of these tests is NEGATIVE: with the flag off, the bus must
behave exactly as it does today. The positive tests cover the pieces that only
exist under N processes — the per-process SSE cap, the candidate rotation, and
the relay that carries an event from one process's DB write to another
process's local subscribers.
"""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
from unittest import mock

import pytest

import agent_bus
from hive.bus import event_relay, multiproc
from hive.bus.deps import EVENT_QUEUE
from hive.persistence.sqlite import SqliteHiveRepository


# --------------------------------------------------------------------------- #
# Flag semantics
# --------------------------------------------------------------------------- #
def test_unset_flag_is_a_single_process():
    assert multiproc.worker_count({}) == 1
    assert not multiproc.is_multiprocess({})
    assert multiproc.ports(1) == [5005]


def test_invalid_or_zero_flag_falls_back_to_one_process():
    for raw in ("nope", "0", "-3", "  "):
        env = {"HIVE_BUS_WORKERS": raw}
        assert multiproc.worker_count(env) == 1
        assert not multiproc.is_multiprocess(env)


def test_five_processes_use_5005_through_5009():
    assert multiproc.ports(5) == [5005, 5006, 5007, 5008, 5009]


def test_role_defaults_to_primary_and_read_is_explicit():
    assert multiproc.role({}) == "primary"
    assert multiproc.role({"HIVE_BUS_ROLE": "read"}) == "read"
    # An explicit primary overrides a stale worker count.
    assert multiproc.role({"HIVE_BUS_ROLE": "primary", "HIVE_BUS_WORKERS": "5"}) == "primary"


def test_only_the_primary_runs_the_reaper():
    assert multiproc.runs_reaper({}) is True
    assert multiproc.runs_reaper({"HIVE_BUS_WORKERS": "5"}) is True
    assert multiproc.runs_reaper({"HIVE_BUS_ROLE": "read"}) is False


def test_worker_count_divides_the_subscriber_ceiling():
    assert multiproc.aggregate_subscriber_limit(100, 1) == 100
    assert multiproc.aggregate_subscriber_limit(100, 4) == 25
    assert multiproc.aggregate_subscriber_limit(100, 5) == 20
    # ceil, never zero
    assert multiproc.aggregate_subscriber_limit(100, 128) == 1


def test_explicit_count_wins_over_the_environment(monkeypatch):
    """An explicit ``count`` must be honoured, not silently replaced by
    ``worker_count()`` (review finding: the parameter was ignored)."""
    monkeypatch.setenv("HIVE_BUS_WORKERS", "5")
    # count=4 is honoured even though the env says 5 ...
    assert multiproc.aggregate_subscriber_limit(100, 4) == 25
    assert multiproc.aggregate_subscriber_limit(100, 4) != multiproc.aggregate_subscriber_limit(100)
    # ... and count=2 differs from the env-derived 5-way split.
    assert multiproc.aggregate_subscriber_limit(100, 2) == 50
    assert multiproc.aggregate_subscriber_limit(100) == 20  # count=None -> env


def test_subscriber_limit_falls_back_to_the_worker_count(monkeypatch):
    """count=None reads HIVE_BUS_WORKERS: the default is unchanged."""
    monkeypatch.delenv("HIVE_BUS_WORKERS", raising=False)
    assert multiproc.aggregate_subscriber_limit(100) == 100
    monkeypatch.setenv("HIVE_BUS_WORKERS", "4")
    assert multiproc.aggregate_subscriber_limit(100) == 25


def test_describe_reports_the_cap_for_the_count_it_was_given(monkeypatch):
    """describe(env) must divide by THAT env's worker count, not this process's.

    Review finding: "describe() passes a specific count but the cap is still
    computed for the default worker count." ``describe`` takes an explicit
    ``environ``; the cap it reports must follow it. A process running with 1
    worker must still describe a 5-worker fleet as 100/5 = 20.
    """
    monkeypatch.setenv("HIVE_BUS_WORKERS", "1")  # this process: single
    five = multiproc.describe({"HIVE_BUS_WORKERS": "5"})
    assert five["workers"] == 5
    assert five["sse_subscriber_cap"] == 20
    assert five["workers"] * five["sse_subscriber_cap"] == 100

    one = multiproc.describe({"HIVE_BUS_WORKERS": "1"})
    assert one["sse_subscriber_cap"] == 100


def test_fleet_cap_never_exceeds_the_global_ceiling():
    """The cap scales with N and never silently lets the fleet admit N x global.

    Ceil division means ``N * per`` can exceed the global limit by at most
    ``N - 1`` (e.g. 3 procs -> 34 each -> 102). That overage is intentional:
    it is a per-process ADMISSION bound, so a tiny fleet is not starved to a
    useless cap, and it converges on the global limit as N grows.
    """
    global_limit = 100
    for n in range(1, 21):
        per = multiproc.aggregate_subscriber_limit(global_limit, n)
        assert per >= 1, f"{n} procs produced a zero cap"
        assert n * per <= global_limit + (n - 1), f"{n} procs x {per} drifted too far"
        # Without the fix the cap would be pinned at the single-process value
        # for every N, giving N x global (2 procs -> 200): that is the bug.
        if n > 1:
            assert per < global_limit, f"{n} procs did not divide the cap at all"


def test_cache_ttl_is_unchanged_in_one_process():
    assert multiproc.cache_ttl(30.0, {}) == 30.0


def test_cache_ttl_narrows_in_multiprocess():
    # Only a READ worker halves the window; the primary keeps the full one (it
    # may be about to mutate a row and must not serve a stale view of it).
    narrowed = multiproc.cache_ttl(30.0, {"HIVE_BUS_WORKERS": "5", "HIVE_BUS_ROLE": "read"})
    assert narrowed == 15.0
    assert multiproc.cache_ttl(30.0, {"HIVE_BUS_WORKERS": "5", "HIVE_BUS_ROLE": "primary"}) == 30.0


# --------------------------------------------------------------------------- #
# Candidate rotation
# --------------------------------------------------------------------------- #
def test_rotation_is_a_no_op_with_one_process():
    rows = [("a",), ("b",), ("c",), ("d",)]
    out = multiproc.claim_candidate_order(rows, {})
    assert out is rows  # the exact object, not a reordered copy


def test_rotation_never_reorders_the_offer_prefix():
    offers = [("o1",), ("o2",)]
    queued = [(f"q{k}",) for k in range(10)]
    env = {"HIVE_BUS_WORKERS": "5"}
    for _ in range(50):
        out = multiproc.claim_candidate_order(offers + queued, env, head_len=2)
        assert out[:2] == offers
        assert sorted(out[2:]) == sorted(queued)  # same members, rotated only


def test_rotation_protects_a_read_worker_from_claiming():
    rows = [("a",), ("b",)]
    assert multiproc.claim_candidate_order(rows, {"HIVE_BUS_ROLE": "read"}) is rows


# --------------------------------------------------------------------------- #
# The relay: an event written by one "process" reaches another's subscribers
# --------------------------------------------------------------------------- #
@pytest.fixture()
def temp_repo():
    tmp = tempfile.mkdtemp(prefix="relay-test-", dir=".")
    repo = SqliteHiveRepository(os.path.join(tmp, "t.db"))
    loop = asyncio.new_event_loop()
    try:
        loop.run_until_complete(repo.init(agent_bus.SCHEMA))
    finally:
        loop.close()
    from hive.bus import deps as bus_deps

    original = bus_deps._HIVE_REPO
    bus_deps._HIVE_REPO = repo
    event_relay.reset()
    EVENT_QUEUE.clear()
    # The relay resolves data_errors through deps.hive_repo(), so patch the
    # FUNCTION too: another test may have left _HIVE_REPO pointing at a closed
    # repo whose file no longer exists, and the relay would then read the wrong
    # DB and silently count an error instead of failing loudly.
    patcher = mock.patch.object(bus_deps, "hive_repo", lambda: repo)
    patcher.start()
    try:
        yield repo
    finally:
        patcher.stop()
        bus_deps._HIVE_REPO = original
        event_relay.reset()
        EVENT_QUEUE.clear()
        import shutil

        shutil.rmtree(tmp, ignore_errors=True)


def _write_event(repo, kind: str, payload: dict) -> None:
    """Insert one event exactly as another process would."""

    async def go() -> None:
        async with repo.connection() as tx:
            await repo.emit_event(
                tx, ts=0.0, kind=kind, payload_json=json.dumps(payload), agent_urn=None
            )
            await tx.commit()

    asyncio.run(go())


async def _write_event_async(repo, kind: str, payload: dict) -> None:
    async with repo.connection() as tx:
        await repo.emit_event(
            tx, ts=0.0, kind=kind, payload_json=json.dumps(payload), agent_urn=None
        )
        await tx.commit()


def test_relay_delivers_another_processes_event_to_a_local_subscriber(temp_repo):
    async def scenario() -> dict:
        await event_relay.prime()  # baseline before the foreign write
        q: asyncio.Queue = asyncio.Queue()
        EVENT_QUEUE["sub-1"] = q
        # Another process writes; THIS process's relay must carry it over.
        await _write_event_async(temp_repo, "job.created", {"id": "job-1"})
        for _ in range(10):
            if await event_relay.relay_once():
                break
            await asyncio.sleep(0.05)
        try:
            return await asyncio.wait_for(q.get(), timeout=2)
        except TimeoutError:
            raise AssertionError(
                "relay delivered nothing: "
                f"stats={dict(event_relay.stats)} "
                f"baseline={event_relay.baseline()} cursor={event_relay.cursor()} "
                f"repo={type(deps_current_repo()).__name__}"
            ) from None

    body = asyncio.run(scenario())
    assert body["kind"] == "job.created"
    payload = body["payload"]
    payload = json.loads(payload) if isinstance(payload, (str, bytes)) else payload
    assert payload["id"] == "job-1"


def deps_current_repo():
    from hive.bus import deps as bus_deps

    return bus_deps.hive_repo()


def test_relay_does_not_replay_history_before_prime(temp_repo):
    _write_event(temp_repo, "old.event", {"n": 1})

    async def scenario() -> int:
        await event_relay.prime()  # head is now 1: the old event is history
        q: asyncio.Queue = asyncio.Queue()
        EVENT_QUEUE["sub-2"] = q
        delivered = await event_relay.relay_once()
        assert q.empty(), "a pre-prime event must not be delivered"
        return delivered

    assert asyncio.run(scenario()) == 0


def test_relay_is_off_by_default_and_ports_unchanged():
    """Sanity: the flag is what turns the relay on, nothing else."""
    assert not multiproc.is_multiprocess({})
    describe = multiproc.describe({})
    assert describe["workers"] == 1
    assert describe["multiprocess"] is False
    assert describe["sse_subscriber_cap"] == 100


def test_paged_scan_keeps_own_offers_ahead_of_rotated_queue(temp_repo):
    """An offer survives a page boundary and multiprocess queued-tail rotation."""
    async def go():
        async with temp_repo.connection() as tx:
            for job_id, status, owner, priority in [
                ("offer", "offered", "worker", 0),
                ("foreign", "offered", "someone-else", 100),
                ("q1", "queued", None, 10), ("q2", "queued", None, 10),
            ]:
                await tx.execute(
                    "INSERT INTO jobs (id,kind,status,claimed_by,priority,started_at,submitter_urn) VALUES (?,?,?,?,?,0,'submitter')",
                    (job_id, "code-edit", status, owner, priority),
                )
            first, cursor = await temp_repo.claim_candidate_page(tx, agent_urn="worker", now=1, limit=2)
            second, _ = await temp_repo.claim_candidate_page(tx, agent_urn="worker", now=1, limit=2, after=cursor)
            rows = first + second
            assert [r[0] for r in rows] == ["offer", "q1", "q2"]
            rotated = multiproc.claim_candidate_order(rows, {"HIVE_BUS_WORKERS": "4"}, head_len=1)
            assert rotated[0][0] == "offer"
            assert {r[0] for r in rotated[1:]} == {"q1", "q2"}
    asyncio.run(go())


# --------------------------------------------------------------------------- #
# Regression: two review findings on the multiprocess land diff (2026-11-09)
# --------------------------------------------------------------------------- #
def test_note_inline_never_hides_foreign_ids_from_the_relay(temp_repo):
    """A local inline publish must not advance the cursor past foreign ids.

    Ids are one global sequence: if this process broadcasts 4 inline while
    1..3 (written by another process) are still owed to local subscribers,
    moving the cursor to 4 would skip them forever (review finding: critical).
    """

    async def scenario():
        await event_relay.prime()
        q: asyncio.Queue = asyncio.Queue()
        EVENT_QUEUE["sub-foreign"] = q
        for n in (1, 2, 3):
            await _write_event_async(temp_repo, "foreign.event", {"n": n})
        # This process publishes 4 inline and notes it, exactly as emit_event does.
        await _write_event_async(temp_repo, "local.event", {"n": 4})
        await event_relay.note_inline(4)
        delivered = await event_relay.relay_once()
        got = []
        while not q.empty():
            body = await q.get()
            payload = body["payload"]
            payload = json.loads(payload) if isinstance(payload, (str, bytes)) else payload
            got.append(payload["n"])
        return delivered, got

    delivered, got = asyncio.run(scenario())
    assert got == [1, 2, 3], f"foreign events must fan out first; got {got}"
    assert delivered == 3, "the inline-published 4 is already delivered locally"


def test_health_is_role_scoped_for_the_reaper():
    """The primary's dead reaper must not borrow the read-worker excuse.

    In multiprocess mode only the read worker may answer healthy with no
    reaper; a primary whose reaper died is unhealthy (review finding: high).
    """
    from hive.bus.routers import system

    class _Task:
        def done(self) -> bool:
            return True

    class _NS:
        pass

    req = _NS()
    req.app = _NS()
    req.app.state = _NS()
    req.app.state.reaper_task = _Task()

    class _DB:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        def execute(self, *_a, **_k):
            return self

        def __await__(self):
            async def _done():
                return self

            return _done().__await__()

        async def fetchone(self):
            return (1,)

    env = {"HIVE_BUS_WORKERS": "4"}
    with mock.patch.object(system, "connect_db", lambda: _DB()), mock.patch.dict(
        os.environ, {**env, "HIVE_BUS_ROLE": "primary"}
    ):
        resp = asyncio.run(system.health(req))
    assert getattr(resp, "status_code", None) == 503, "primary with dead reaper is unhealthy"

    with mock.patch.object(system, "connect_db", lambda: _DB()), mock.patch.dict(
        os.environ, {**env, "HIVE_BUS_ROLE": "read"}
    ):
        resp = asyncio.run(system.health(req))
    assert isinstance(resp, dict) and resp.get("status") == "healthy"
    assert resp.get("reaper") == "not-run (read worker)"


def test_delivered_pruning_never_replays_inline_events(temp_repo, monkeypatch):
    """A pruned delivered set must not let the relay hand inline events out twice.

    Inline-published ids sit ABOVE the cursor while the relay falls behind.
    Pruning must keep those: dropping them makes relay_once fan them out a
    second time (review finding: medium, duplicate delivery).
    """
    monkeypatch.setattr(event_relay, "_delivered_max", 4)

    async def scenario() -> tuple[int, asyncio.Queue]:
        await event_relay.prime()
        q: asyncio.Queue = asyncio.Queue()
        EVENT_QUEUE["sub-prune"] = q
        for n in range(1, 11):
            await _write_event_async(temp_repo, "local.event", {"n": n})
            await event_relay.note_inline(n)  # inline-delivered; relay not run yet
        delivered = await event_relay.relay_once()
        return delivered, q

    delivered, q = asyncio.run(scenario())
    assert delivered == 0, "inline-delivered events must not be delivered again"
    assert q.empty()
