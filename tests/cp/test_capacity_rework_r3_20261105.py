"""The capacity/pool wiring, reworked after the r3 review (2026-11-05).

Eight findings came back from two reviewers (muse-spark-1.3-contributor,
nvidia/nemotron-3-ultra). Each one is pinned here as the behaviour that was
wrong, so the fix is a failing test first:

1. ``capacity_target`` held on ANY ``drain_at``, so every temporary host with
   a future departure froze its slot count. Only a departure that has passed
   (or is inside the drain window) holds;
2. ``capacity_target`` read the controller set and the heartbeat timeout from
   a fresh ``PoolConfig()``, ignoring the manager's own config (an operator
   setting ``HIVE_POOL_CONTROLLER_HOSTS`` changed the slot pass and not the
   capacity pass);
3. a failed ``GET /v1/jobs`` made the tick backfill/refresh ``lifecycle`` from
   an empty list. ``backfill_lifecycle`` only upserts, so the rows were not
   rewritten -- but the snapshot the placer and the pool manager read
   (``lifecycle_rows``) was empty, and a claimed-but-unlisted job vanished from
   the re-offer pass. The lifecycle half of the tick is skipped on a failed
   read and the loop entry says so;
4. ``decide_pool_manager`` built each host's capacity numbers without the
   operator overrides the capability file carries (``min_workers``,
   ``max_workers``, ``reserved_cpu``, ``reserved_ram_gb``), so a declared
   ``max_workers: 4`` did not bound the dry-run target;
5. ``merge_host_caps`` merged ``consecutive_failures`` with
   ``led.get(..) or base.get(..) or 0``, which drops a ledger 0 in favour of a
   stale file value;
6. ``BusReads.ensure_hosts`` hardcoded ``loop='placer'`` on its failure
   decision, so the pool manager's host read failure was filed under placer;
7. ``record_not_implemented`` wrote its hourly row without asking the loop's
   mode; the runner now passes the mode and a loop that is ``off`` writes
   nothing (and the heartbeat is not touched);
8. the shed target was ``max(1, floor, current - step)``, so a host whose
   floor is 0 could never shed its last slot. The floor bounds the shed now:
   with no declared floor and no headroom (the base is 0) a host sheds to 0.

Also pinned: no lane-B / riskyeats row may appear in a placer or pool
decision, and every loop the runner ticks stays ``dry_run``.
"""

from __future__ import annotations

import json

import pytest

from hive.cp.pool import (
    CAPACITY_LOAD_SHED,
    CAPACITY_SHED_STEP,
    HostLoad,
    HostRecord,
    PoolConfig,
    PoolManager,
    capacity_target,
)

T0 = 1_700_000_000.0


def host(name="h1", *, cores=16, ram=64, classes=("general",), now=T0, hb_age=5.0, **extra):
    return HostRecord(
        host=name,
        cpu_cores=cores,
        ram_gb=ram,
        classes=tuple(classes),
        last_heartbeat=now - hb_age,
        load=HostLoad(**{k: extra.pop(k) for k in list(extra) if k in HostLoad.__dataclass_fields__}),
        **extra,
    )


def target(record, *, load1=0.0, mem_free=None, queued=0, overrides=None, current=0, now=T0, config=None):
    if mem_free is None:
        mem_free = float(record.ram_gb)
    return capacity_target(
        record,
        load1=load1,
        mem_available_gb=mem_free,
        queue_pressure=queued,
        overrides=overrides,
        current_target=current,
        now=now,
        config=config,
    )


# --------------------------------------------------------------------------
# 1. a future drain_at is not a hold
# --------------------------------------------------------------------------


def test_a_temporary_host_with_a_future_departure_is_not_held():
    """The finding: ANY drain_at froze the host.

    A departure six hours away is not a reason to stop scaling: 16 threads of
    free memory adopt the base, and the operator's ``max_workers`` bounds it
    the same way it bounds any other host.
    """
    later = host(temporary=True, drain_at=T0 + 6 * 3600)
    # the date is not a hold: the host adopts its base on first sight
    got, reason, _inputs = target(later, mem_free=64, queued=9, current=0)
    assert (got, reason) == (12, "grow:queue")
    assert not reason.startswith("hold")


def test_a_future_departure_does_not_freeze_a_general_host():
    """The same fact on a plain host: scaling is unaffected by the date."""
    later = host(drain_at=T0 + 6 * 3600)
    got, reason, _inputs = target(later, mem_free=64, queued=9, current=4)
    assert (got, reason) == (6, "grow:queue")


def test_a_departure_inside_the_drain_window_holds():
    inside = host(temporary=True, drain_at=T0 + 60)
    got, reason, _inputs = target(inside, mem_free=64, queued=9, current=4)
    assert (got, reason) == (4, "hold:draining")


def test_a_departure_already_passed_holds():
    gone = host(temporary=True, drain_at=T0 - 1)
    got, reason, _inputs = target(gone, mem_free=64, queued=9, current=5)
    assert (got, reason) == (5, "hold:draining")


def test_the_drain_window_grows_with_the_slots_the_host_still_runs():
    """A host with more slots needs longer to run them out.

    The window is the host's current slot count at the fleet's claim timeout
    (30 minutes), never below 30 minutes: two slots hold a departure an hour
    out, one slot does not.
    """
    soon = host(drain_at=T0 + 60 * 60, cores=4, ram=8)
    got, reason, _inputs = target(soon, mem_free=8, queued=9, current=2)
    assert (got, reason) == (2, "hold:draining")
    # one slot at the same date: a single 30-minute job finishes in time
    one = host(drain_at=T0 + 60 * 60, cores=4, ram=8)
    got, reason, _inputs = target(one, mem_free=8, queued=9, current=1)
    assert reason != "hold:draining"
    assert got == 2  # it is allowed to grow -- the date did not freeze it
    # a departure inside the bare 30-minute minimum holds even at one slot
    inside = host(drain_at=T0 + 20 * 60, cores=4, ram=8)
    got, reason, _inputs = target(inside, mem_free=8, queued=9, current=1)
    assert (got, reason) == (1, "hold:draining")


def test_the_drain_flag_itself_still_holds():
    flagged = host(draining=True)
    got, reason, _inputs = target(flagged, mem_free=64, queued=9, current=5)
    assert (got, reason) == (5, "hold:draining")


# --------------------------------------------------------------------------
# 2. the manager's config reaches capacity_target
# --------------------------------------------------------------------------


def test_the_managers_controller_set_is_used_not_a_fresh_default():
    """The finding: ``PoolConfig().controller_hosts`` shadowed the operator's set."""
    config = PoolConfig(controller_hosts=frozenset({"bushost"}))
    got, reason, _inputs = target(host("bushost"), mem_free=64, current=4, config=config)
    assert (got, reason) == (0, "hold:controller")
    # a plain host is unaffected, and the stale default does not leak in:
    # 16 threads / 64 GB free at zero queued jobs stays where it is
    assert target(host("pythia"), mem_free=64, current=4, config=config)[0] == 4


def test_the_managers_heartbeat_timeout_is_used():
    """A host that stopped reporting is held when the manager says so.

    16 threads of 64 GB free would give 12 slots; the host's last heartbeat is
    120 s old. The manager's 60 s timeout holds it, the documented 180 s
    default decides (0 -> base).
    """
    config = PoolConfig(heartbeat_timeout_s=60.0)
    record = host(hb_age=120.0)
    got, reason, _inputs = target(record, load1=0.1, mem_free=64, queued=9, current=4, config=config)
    assert (got, reason) == (4, "no live load data")
    # the default 180 s timeout considers the same host still live
    assert target(host(hb_age=120.0), load1=0.1, mem_free=64, queued=9, current=0)[0] == 12


def test_the_manager_passes_its_own_config_to_capacity_target():
    manager = PoolManager(PoolConfig(mode="dry_run", controller_hosts=frozenset({"busbus"})))
    decided = manager.act(
        T0,
        hosts=[host("busbus", cores=64, ram=256)],
        capacity={"busbus": {"load1": 0.1, "mem_available_gb": 256.0}},
    )
    (decision,) = [d for d in decided if d.action == "set_target_workers"]
    assert decision.outcome["reason"] == "hold:controller"
    assert decision.outcome["target"] == 0


# --------------------------------------------------------------------------
# 8. the shed can reach zero
# --------------------------------------------------------------------------


def test_a_host_with_no_floor_and_no_headroom_sheds_to_zero():
    """The finding: ``max(1, ...)`` made zero unreachable.

    Load is critical and free memory is below the reserve, so the base is 0:
    the safe number for this host is no workers at all.
    """
    record = host(cores=16, ram=64)
    got, reason, _inputs = target(record, load1=16 * CAPACITY_LOAD_SHED, mem_free=2, current=1)
    assert (got, reason) == (0, "no headroom")
    # the base has headroom but load is critical: the shed step is not clamped
    # to 1, so a two-slot host sheds both.
    assert target(record, load1=16 * 0.9, mem_free=64, current=2)[0] == 0


def test_the_shed_step_moves_down_two_slots():
    record = host(cores=16, ram=64)
    got, reason, _inputs = target(record, load1=16 * 0.9, mem_free=64, current=6)
    assert (got, reason) == (6 - CAPACITY_SHED_STEP, "shed:load")


def test_a_declared_floor_still_bounds_the_shed():
    record = host(cores=16, ram=64)
    assert target(record, load1=16 * 0.9, mem_free=64, current=2, overrides={"min_workers": 1})[0] == 1


# --------------------------------------------------------------------------
# 5. the ledger's 0 is a fact, not a gap
# --------------------------------------------------------------------------


def test_a_ledger_zero_consecutive_failures_beats_a_stale_file_value():
    from hive.cp.host_caps import merge_host_caps

    watcher = [
        {
            "host": "h1",
            "arch": "amd64",
            "cores": 8,
            "ram_gb": 32.0,
            "gpu": None,
            "gpus": [],
            "npu": None,
            "source": "watcher",
            "watcher_urn": "urn:agent:system:h1:watcher-1",
            "last_heartbeat": T0,
        }
    ]
    ledger = {"h1": {"consecutive_failures": 0, "quarantined_until": None}}
    (row,) = merge_host_caps(watcher, {}, worker_hosts=[], now=T0, ledger=ledger)
    assert row["consecutive_failures"] == 0
    # the ledger still wins when it HAS a count
    ledger = {"h1": {"consecutive_failures": 3, "quarantined_until": None}}
    (row,) = merge_host_caps(watcher, {}, worker_hosts=[], now=T0, ledger=ledger)
    assert row["consecutive_failures"] == 3
    # and with no ledger row the file's value stands
    (row,) = merge_host_caps(watcher, {"h1": {"consecutive_failures": 2}}, worker_hosts=[], now=T0, ledger={})
    assert row["consecutive_failures"] == 2


def test_a_ledger_zero_quarantine_until_is_not_replaced_by_a_stale_file_deadline():
    from hive.cp.host_caps import merge_host_caps

    watcher = [{"host": "h1", "arch": "amd64", "cores": 8, "ram_gb": 32.0, "last_heartbeat": T0}]
    ledger = {"h1": {"consecutive_failures": 0, "quarantined_until": 0.0}}
    (row,) = merge_host_caps(
        watcher, {"h1": {"quarantined_until": 4102444800.0}}, worker_hosts=[], now=T0, ledger=ledger
    )
    assert row["quarantined_until"] == 0.0
    assert row["state"] == "admitted"


# --------------------------------------------------------------------------
# the runner side: the tick, its reads and its overrides
# --------------------------------------------------------------------------

import sys  # noqa: E402
from pathlib import Path  # noqa: E402

sys.path.insert(0, str(Path(__file__).parent))
from test_runner import _query, _set_mode  # noqa: E402
from test_runner import db as _runner_db  # noqa: E402
from test_runner_placer_pool_20261105 import (  # noqa: E402
    CLAIMED_ROW,
    QUEUED_ROW,
    HostBus,
    _decisions,
    _tick,
    _write_caps_file,
    hosts_payload,
    rows_with,
)


@pytest.fixture
def db(tmp_path):
    return _runner_db.__wrapped__(tmp_path)


# ---- 3. a failed jobs read never runs the lifecycle half on an empty list ----


class BrokenJobsBus(HostBus):
    """``GET /v1/jobs`` answers 503; ``GET /v1/hosts`` still answers."""

    def __enter__(self):
        bus = super().__enter__()
        parent_handler = self.server.RequestHandlerClass

        class Handler(parent_handler):  # type: ignore[misc, valid-type]
            def do_GET(self):  # noqa: N802 - http.server API
                from urllib.parse import urlparse

                if urlparse(self.path).path != "/v1/jobs":
                    return super().do_GET()
                self.send_response(503)
                self.end_headers()

        self.server.RequestHandlerClass = Handler
        return bus


def test_a_failed_jobs_read_does_not_refresh_lifecycle_from_an_empty_list(db):
    _set_mode(db, "pool_manager", "dry_run")
    _set_mode(db, "placer", "dry_run")
    seed = rows_with([QUEUED_ROW, dict(CLAIMED_ROW)])
    with HostBus(seed) as bus:
        _tick(db, bus.url)
    before = {r[0]: r[1:] for r in _query(db, "SELECT job_id, state, entered_at, inputs_json FROM lifecycle")}
    assert before, "the first tick seeded the lifecycle rows"
    with BrokenJobsBus(seed) as bus:
        # an hour later, so an unchanged row would show a fresh updated_at
        from test_runner import NOW

        report = _tick(db, bus.url, now=NOW + 3600)
    after = {r[0]: r[1:] for r in _query(db, "SELECT job_id, state, entered_at, inputs_json FROM lifecycle")}
    assert after == before, "a failed jobs read must not run the lifecycle backfill"
    assert report["backfill"] == {"skipped": "jobs_read_failed"}
    assert report["jobs"]["ok"] is False
    # the loops still ran and reported the failure as an observation
    assert [d for d in _decisions(db, "placer") if d["rule"] == "jobs_read_failed"]
    assert [d for d in _decisions(db, "pool_manager") if d["rule"] == "jobs_read_failed"]


def test_a_claimed_job_the_listing_omits_is_still_reoffered_after_a_host_loss(db):
    """The concrete loss: an empty job list erased the claimed snapshot.

    The host's heartbeat is stale, so its claimed job is a re-offer. With the
    snapshot wiped by a failed read, the re-offer could not be decided.
    """
    _set_mode(db, "pool_manager", "dry_run")
    from test_runner import NOW

    stale_hosts = hosts_payload()
    for entry in stale_hosts["hosts"]:
        if entry["host"] == "h-q":
            entry["last_heartbeat"] = NOW - 3600
            entry["age_s"] = 3600
            entry["stale"] = False  # the bus still lists it, it just stopped reporting
    seed = rows_with([dict(CLAIMED_ROW)])
    with HostBus(seed, hosts=stale_hosts) as bus:
        _tick(db, bus.url)
    with BrokenJobsBus(seed, hosts=stale_hosts) as bus:
        _tick(db, bus.url, now=NOW + 60)
    rules = {d["rule"] for d in _decisions(db, "pool_manager")}
    assert "heartbeat_lost" in rules, rules


# ---- 6. the host read failure is filed under the loop that asked -------------


def test_a_pool_host_read_failure_is_not_filed_under_the_placer(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "pool_manager", "dry_run")
    with HostBus(rows_with([QUEUED_ROW]), hosts_fail=True) as bus:
        report = _tick(db, bus.url)
    pool_rows = _decisions(db, "pool_manager")
    assert [d for d in pool_rows if d["rule"] == "hosts_read_failed"]
    assert report["loops"]["pool_manager"]["hosts"]["ok"] is False
    assert not _decisions(db, "placer"), "the placer was off and must record nothing"


def test_ensure_hosts_names_the_calling_loop():
    import asyncio

    from hive.cp.runner import BusReads

    def boom(_url):
        raise RuntimeError("nope")

    bus = BusReads([], base_url="http://bus", hosts_fetcher=boom)
    decision = asyncio.run(bus.ensure_hosts(now=T0, loop="pool_manager"))
    assert decision is not None
    assert decision["inputs"]["loop"] == "pool_manager"
    assert decision["rule"] == "hosts_read_failed"
    # the default stays the placer (the claim path's caller)
    bus = BusReads([], base_url="http://bus", hosts_fetcher=boom)
    decision = asyncio.run(bus.ensure_hosts(now=T0))
    assert decision["inputs"]["loop"] == "placer"


# ---- 4. the operator overrides reach the per-host capacity numbers ----------


def test_the_caps_file_overrides_bound_the_dry_run_capacity_target(db, monkeypatch, tmp_path):
    monkeypatch.setenv(
        "HIVE_HOST_CAPS_FILE",
        _write_caps_file(tmp_path, **{"h-idle": {"max_workers": 3, "reserved_cpu": 4}}),
    )
    _set_mode(db, "pool_manager", "dry_run")
    with HostBus(rows_with([QUEUED_ROW])) as bus:
        _tick(db, bus.url)
    decisions = [d for d in _decisions(db, "pool_manager") if d["action"] == "set_target_workers"]
    by_host = {d["outcome"]["host"]: d for d in decisions}
    assert "h-idle" in by_host
    decided = by_host["h-idle"]
    # 16 threads, 4 reserved -> 9 cpu slots; free RAM 57.6 -> 26; max_workers 3
    assert decided["outcome"]["target"] == 3
    assert decided["inputs"]["reserved_cpu"] == 4
    assert decided["outcome"]["inputs"]["base"] == 3
    # a host with no overrides is unchanged by the wiring
    assert by_host["h-busy"]["inputs"]["reserved_cpu"] == 0


def test_the_caps_file_min_workers_is_a_floor_in_the_tick(db, monkeypatch, tmp_path):
    monkeypatch.setenv("HIVE_HOST_CAPS_FILE", _write_caps_file(tmp_path, **{"h-busy": {"min_workers": 4}}))
    _set_mode(db, "pool_manager", "dry_run")
    with HostBus(rows_with([QUEUED_ROW])) as bus:
        _tick(db, bus.url)
    decisions = [d for d in _decisions(db, "pool_manager") if d["action"] == "set_target_workers"]
    busy = {d["outcome"]["host"]: d for d in decisions}["h-busy"]
    # 4 threads * 0.75 = 3 and (16-4)/2 = 6: the base is 3, the operator asked 4
    assert busy["outcome"]["target"] == 4


# ---- 7. a loop that is off writes no not_implemented row --------------------


def test_an_off_loop_writes_no_not_implemented_row(db):
    with HostBus(rows_with([QUEUED_ROW])) as bus:
        report = _tick(db, bus.url)
    assert report["loops"]["verifier"]["skipped"] == "off"
    assert report["loops"]["verifier"]["not_implemented_recorded"] == 0
    assert _query(db, "SELECT COUNT(*) FROM decisions WHERE rule = 'not_implemented'")[0][0] == 0
    # ``_begin_tick`` stamps heartbeat_at when it CREATES the off row; what
    # record_not_implemented must not do is refresh it for a loop that is off.
    stale = _query(
        db, "SELECT COUNT(*) FROM loop_control WHERE loop IN ('verifier', 'deployer') " "AND heartbeat_at > updated_at"
    )[0][0]
    assert stale == 0, "an off loop's heartbeat is not ours to refresh"


def test_an_on_loop_still_writes_its_hourly_row(db):
    _set_mode(db, "deployer", "dry_run")
    with HostBus(rows_with([QUEUED_ROW])) as bus:
        report = _tick(db, bus.url)
    assert report["loops"]["deployer"]["alive"] is True
    assert report["loops"]["deployer"]["not_implemented_recorded"] == 1
    assert _query(db, "SELECT COUNT(*) FROM decisions WHERE rule = 'not_implemented'")[0][0] == 1


def test_record_not_implemented_refuses_an_off_loop():
    import asyncio
    import sqlite3

    from hive.cp.lifecycle import DDL
    from hive.cp.runner import record_not_implemented

    async def run():
        conn = sqlite3.connect(":memory:")
        conn.row_factory = sqlite3.Row
        conn.executescript(DDL)
        written = await record_not_implemented(conn, "verifier", now=T0, mode="off")
        rows = conn.execute("SELECT COUNT(*) FROM decisions").fetchone()[0]
        heartbeat = conn.execute("SELECT heartbeat_at FROM loop_control WHERE loop='verifier'").fetchone()
        return written, rows, heartbeat

    written, rows, heartbeat = asyncio.run(run())
    assert (written, rows) == (0, 0)
    assert heartbeat is None, "an off loop's heartbeat is not ours to write"


# ---- lane-B rows never reach a placer or pool decision, every loop dry_run --


def test_a_lane_b_excluded_row_is_never_placed_or_pooled(db, monkeypatch):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    _set_mode(db, "placer", "dry_run")
    _set_mode(db, "pool_manager", "dry_run")
    lane_b = dict(
        QUEUED_ROW,
        id="lb1",
        repo="riskyeats",
        description="resubmit to lane-B: build:light run for riskyeats",
    )
    claimed_b = dict(CLAIMED_ROW, id="lbc1", repo="riskyeats", description="lane-B riskyeats authoring")
    with HostBus(rows_with([QUEUED_ROW, lane_b, claimed_b])) as bus:
        _tick(db, bus.url)
    for loop in ("placer", "pool_manager"):
        for decision in _decisions(db, loop):
            assert decision["job_id"] not in {"lb1", "lbc1"}, (loop, decision)
            blob = json.dumps(decision)
            assert "riskyeats" not in blob.lower()
            assert "lane-b" not in blob.lower()


def test_every_loop_the_tick_touches_is_dry_run(db):
    for loop in runner_loops():
        _set_mode(db, loop, "dry_run")
    with HostBus(rows_with([QUEUED_ROW])) as bus:
        report = _tick(db, bus.url)
    for loop, entry in report["loops"].items():
        assert entry["mode"] in {"dry_run", "off"}, (loop, entry)
        assert "live_not_enabled" not in entry
    modes = dict(_query(db, "SELECT loop, mode FROM loop_control"))
    assert set(modes.values()) <= {"dry_run"}
    recorded = _query(db, "SELECT DISTINCT mode FROM decisions")
    assert recorded and all(row[0] == "dry_run" for row in recorded)


def runner_loops():
    from hive.cp.runner import KNOWN_LOOPS

    return KNOWN_LOOPS


# --------------------------------------------------------------------------
# a caller that predates the gate still works (review 2, chunk 2/2)
# --------------------------------------------------------------------------


def test_record_not_implemented_still_defaults_for_an_old_caller(tmp_path):
    """``mode`` is keyword-only with a default, so a caller that predates the
    gate (or never passes it) keeps the pre-gate behaviour: the hourly row is
    written for a loop that is not off, and only an explicit ``off`` silences
    it. A required argument here would have been a TypeError for every such
    caller, and the tick is the only caller this branch has."""
    import asyncio
    import inspect

    from hive.cp.runner import record_not_implemented
    from hive.cp.store import cp_connection

    # the file store: this connection answers ``await conn.execute(..)`` the
    # way the runner's does, without a bus behind it
    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def run():
        async with cp_connection(env) as conn:
            await conn.execute("UPDATE loop_control SET mode = 'dry_run' WHERE loop = 'verifier'")
            first = await record_not_implemented(conn, "verifier", now=T0)
            # inside the hour: the cadence still holds
            second = await record_not_implemented(conn, "verifier", now=T0 + 60)
            rows = await (await conn.execute("SELECT COUNT(*) FROM decisions")).fetchone()
            return first, second, rows[0]

    first, second, rows = asyncio.run(run())
    assert (first, second, rows) == (1, 0, 1)
    # the shape of the reviewer's finding: the argument is keyword-only, so a
    # defaulted call is the only thing that keeps an old caller working
    assert (
        inspect.signature(record_not_implemented).parameters["mode"].default != inspect.Parameter.empty
    ), "mode must keep a default"
