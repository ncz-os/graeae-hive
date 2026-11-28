"""hive.cp.placer_bus against a bare aiosqlite database: claim-path verdicts
per mode, the failure ledger and the pin conversion apply step."""

from __future__ import annotations

import asyncio
import json

import aiosqlite

from hive.cp import host_caps as hc
from hive.cp import placer_bus as pb
from hive.cp.placer import BACKOFF_SCHEDULE_S, Reason

JOBS_DDL = (
    "CREATE TABLE jobs (id TEXT PRIMARY KEY, kind TEXT, repo TEXT, project TEXT, priority INTEGER, started_at REAL, "
    "status TEXT, requirements TEXT, failed_hosts TEXT, eligible_hosts TEXT, placement_reason TEXT)"
)


async def _db(hosts=(("h1", "amd64"), ("h2", "amd64"))):
    db = await aiosqlite.connect(":memory:")
    await db.execute(JOBS_DDL)
    await db.execute("CREATE TABLE agents (urn TEXT PRIMARY KEY, kind TEXT, host TEXT, status TEXT)")
    for host, _arch in hosts:
        await db.execute(
            "INSERT INTO agents VALUES (?, 'zeroclaw', ?, 'online')", (f"urn:agent:zeroclaw:{host}:1", host)
        )
    await pb.ensure_schema(db)
    for host, arch in hosts:
        row = hc.merge_host_caps([], {host: {"arch": arch, "cores": 8, "ram_gb": 32}}, worker_hosts=set(), now=0)[0]
        record = hc._row_to_record(row)
        cols = ", ".join(record)
        await db.execute(
            f"INSERT INTO host_caps ({cols}) VALUES ({', '.join('?' for _ in record)})", tuple(record.values())
        )
    return db


async def _job(db, job_id, kind="code-edit", **cols):
    base = {"repo": "r", "priority": 0, "started_at": 1.0, "status": "queued"}
    base.update(cols)
    names = ["id", "kind", *base]
    await db.execute(
        f"INSERT INTO jobs ({', '.join(names)}) VALUES ({', '.join('?' for _ in names)})",
        (job_id, kind, *base.values()),
    )


async def _decisions(db):
    async with db.execute("SELECT job_id, rule, action, mode, outcome_json FROM decisions ORDER BY created_at") as cur:
        return [(r[0], r[1], r[2], r[3], json.loads(r[4])) for r in await cur.fetchall()]


def run(coro):
    return asyncio.run(coro)


def test_mode_off_returns_none_and_touches_nothing():
    async def go():
        db = await _db()
        await _job(db, "j1")
        assert await pb.prepare_claim(db, agent_host="h1", candidate_ids=["j1"], now=10, mode="off") is None
        assert (
            await pb.record_outcome(
                db,
                job_id="j1",
                claimed_by="urn:agent:w:h1:1",
                status="failed",
                host_fault=False,
                result={},
                now=10,
                mode="off",
            )
            is None
        )
        assert await _decisions(db) == []
        await db.close()

    run(go())


def test_dry_run_allows_everything_but_records_the_refusal():
    async def go():
        db = await _db()
        await _job(db, "j1", failed_hosts='["h1"]')
        placement = await pb.prepare_claim(db, agent_host="h1", candidate_ids=["j1"], now=10, mode="dry_run")
        assert placement.allows("j1") is True
        assert placement.refusal("j1") == Reason.ALL_MATCHING_HOSTS_FAILED.value
        await placement.finalize(db, claimed_id="j1")
        rows = await _decisions(db)
        assert len(rows) == 1 and rows[0][2] == "would_place" and rows[0][3] == "dry_run"
        assert rows[0][4]["host_reason"] == Reason.ALL_MATCHING_HOSTS_FAILED.value
        assert rows[0][4]["fleet_reason"] == Reason.PLACED.value  # h2 could still take it
        async with db.execute("SELECT placement_reason FROM jobs WHERE id='j1'") as cur:
            assert (await cur.fetchone())[0].startswith("dry_run:placed:h1")
        await db.close()

    run(go())


def test_live_refuses_failed_host_and_requirement_mismatch_and_honours_pins():
    async def go():
        db = await _db(hosts=(("h1", "amd64"), ("pi", "arm64")))
        await _job(db, "failed-here", failed_hosts='["h1"]')
        await _job(db, "arm-only", kind="image:aarch64")
        await _job(db, "pinned", eligible_hosts='["pi"]')
        await _job(db, "wild", eligible_hosts='["*"]')
        await _job(db, "plain")
        ids = ["failed-here", "arm-only", "pinned", "wild", "plain"]
        placement = await pb.prepare_claim(db, agent_host="h1", candidate_ids=ids, now=10, mode="live")
        assert [placement.allows(i) for i in ids] == [False, False, False, True, True]
        assert placement.refusal("arm-only") == Reason.NO_HOST_MATCHES.value
        assert placement.refusal("pinned") == Reason.LEGACY_PIN_UNSATISFIABLE.value
        await placement.finalize(db, claimed_id="plain")
        async with db.execute("SELECT id, placement_reason FROM jobs ORDER BY id") as cur:
            reasons = dict(await cur.fetchall())
        assert reasons["plain"] == "live:placed:h1"
        assert reasons["failed-here"].startswith("live:placeable:pi;refused_here:")
        assert reasons["arm-only"].startswith("live:placeable:pi")
        # a second poll with nothing changed writes no new decisions
        before = len(await _decisions(db))
        placement = await pb.prepare_claim(db, agent_host="h1", candidate_ids=ids[:-1], now=11, mode="live")
        await placement.finalize(db, claimed_id=None)
        assert len(await _decisions(db)) == before
        await db.close()

    run(go())


def test_unknown_worker_host_gets_the_default_row_and_can_claim():
    async def go():
        db = await _db(hosts=())
        await _job(db, "j1")
        placement = await pb.prepare_claim(db, agent_host="newbox", candidate_ids=["j1"], now=0, mode="live")
        assert placement.allows("j1")
        await db.close()

    run(go())


def test_fleet_reason_names_the_blocker_when_no_host_fits():
    async def go():
        db = await _db()
        await _job(db, "npu", requirements='{"needs_npu": true}')
        placement = await pb.prepare_claim(db, agent_host="h1", candidate_ids=["npu"], now=0, mode="live")
        assert not placement.allows("npu")
        await placement.finalize(db, claimed_id=None)
        async with db.execute("SELECT placement_reason FROM jobs WHERE id='npu'") as cur:
            text = (await cur.fetchone())[0]
        assert text.startswith("live:" + Reason.NO_HOST_MATCHES.value) and "no npu" in text
        await db.close()

    run(go())


def test_record_outcome_live_appends_failed_host_and_quarantines_on_the_first_host_fault():
    async def go():
        db = await _db()
        await _job(db, "j1", status="claimed")
        urn = "urn:agent:zeroclaw:h1:abc"
        out = await pb.record_outcome(
            db,
            job_id="j1",
            claimed_by=urn,
            status="failed",
            host_fault=False,
            result={"failure_reason": "tests failed"},
            now=100,
            mode="live",
        )
        assert out["failed_hosts"] == ["h1"] and "ledger" not in out
        async with db.execute("SELECT failed_hosts FROM jobs WHERE id='j1'") as cur:
            assert json.loads((await cur.fetchone())[0]) == ["h1"]
        # host faults (infrastructure) feed the backoff ledger: the FIRST fault
        # quarantines (2026-11-09 18:00Z item 3 -- N minutes, never re-offered
        # instantly) and repeat faults grow the window
        out = await pb.record_outcome(
            db, job_id="j1", claimed_by=urn, status="queued", host_fault=True, result={}, now=200, mode="live"
        )
        assert out["ledger"] == {
            "consecutive_failures": 1,
            "quarantined_until": 200 + max(pb.DEFAULT_HOST_QUARANTINE_S, BACKOFF_SCHEDULE_S[0]),
            "alert": False,
        }
        out = await pb.record_outcome(
            db, job_id="j1", claimed_by=urn, status="queued", host_fault=True, result={}, now=300, mode="live"
        )
        assert out["ledger"]["consecutive_failures"] == 2
        assert out["ledger"]["quarantined_until"] == 300 + BACKOFF_SCHEDULE_S[1]
        async with db.execute("SELECT state, quarantined_until FROM host_caps WHERE host='h1'") as cur:
            state, until = await cur.fetchone()
        assert state == "quarantined" and until == 300 + BACKOFF_SCHEDULE_S[1]
        # the quarantined host is refused in the claim path, the other host is not
        await _job(db, "j2")
        p1 = await pb.prepare_claim(db, agent_host="h1", candidate_ids=["j2"], now=301, mode="live")
        p2 = await pb.prepare_claim(db, agent_host="h2", candidate_ids=["j2"], now=301, mode="live")
        assert p1.refusal("j2") == Reason.HOSTS_QUARANTINED.value and p2.allows("j2")
        # success resets the ledger
        out = await pb.record_outcome(
            db, job_id="j1", claimed_by=urn, status="done", host_fault=False, result={}, now=400, mode="live"
        )
        assert out["ledger"] == "reset"
        async with db.execute("SELECT consecutive_failures FROM host_caps WHERE host='h1'") as cur:
            assert (await cur.fetchone())[0] == 0
        actions = [r[2] for r in await _decisions(db)]
        assert actions.count("add_failed_host") == 3
        await db.close()

    run(go())


def test_record_outcome_dry_run_only_records():
    async def go():
        db = await _db()
        await _job(db, "j1", status="claimed")
        out = await pb.record_outcome(
            db,
            job_id="j1",
            claimed_by="urn:agent:w:h1:1",
            status="failed",
            host_fault=True,
            result={},
            now=1,
            mode="dry_run",
        )
        assert out["failed_hosts"] == ["h1"]
        async with db.execute("SELECT failed_hosts FROM jobs WHERE id='j1'") as cur:
            assert (await cur.fetchone())[0] is None
        async with db.execute("SELECT consecutive_failures FROM host_caps WHERE host='h1'") as cur:
            assert (await cur.fetchone())[0] == 0
        assert [r[2] for r in await _decisions(db)] == ["would_add_failed_host"]
        await db.close()

    run(go())


def test_record_outcome_for_a_host_never_seen_creates_its_ledger_row():
    async def go():
        db = await _db(hosts=())
        await _job(db, "j1", status="claimed")
        out = await pb.record_outcome(
            db,
            job_id="j1",
            claimed_by="urn:agent:w:ghost:1",
            status="failed",
            host_fault=True,
            result={},
            now=1,
            mode="live",
        )
        assert out["ledger"]["consecutive_failures"] == 1
        async with db.execute("SELECT source FROM host_caps WHERE host='ghost'") as cur:
            assert (await cur.fetchone())[0] == "default"
        await db.close()

    run(go())


def test_pin_conversion_reports_then_applies():
    async def go():
        db = await _db(hosts=(("h1", "amd64"), ("pi1", "arm64"), ("pi2", "arm64")))
        await _job(db, "a", kind="image", eligible_hosts='["pi1", "pi2"]')
        await _job(db, "b", eligible_hosts='["gone"]')
        await _job(db, "c")
        await _job(db, "d", eligible_hosts='["pi1"]', status="done")
        report = await pb.apply_pin_conversion(db, now=5)
        assert report["dry_run"] is True and report["pinned"] == 2
        assert report["counts"] == {"converted": 1, "pin_unsatisfiable": 1}
        async with db.execute("SELECT eligible_hosts FROM jobs WHERE id='a'") as cur:
            assert (await cur.fetchone())[0] is not None  # dry run wrote nothing
        report = await pb.apply_pin_conversion(db, now=6, apply=True)
        assert report["dry_run"] is False and report["applied"] == 1
        async with db.execute("SELECT eligible_hosts, requirements, placement_reason FROM jobs WHERE id='a'") as cur:
            pins, req, reason = await cur.fetchone()
        # HCP-12: the claim path reads only eligible_hosts, so a pin whose requirement is not empty is KEPT beside it
        assert pins == '["pi1", "pi2"]' and json.loads(req) == {"arch": "arm64"} and reason == "live:pin_converted"
        async with db.execute("SELECT eligible_hosts FROM jobs WHERE id IN ('b', 'd') ORDER BY id") as cur:
            assert [r[0] for r in await cur.fetchall()] == ['["gone"]', '["pi1"]']
        assert [r[1] for r in await _decisions(db)] == ["pin_conversion"]
        await db.close()

    run(go())


FLEET5 = (("h1", "amd64"), ("h2", "amd64"), ("h3", "amd64"), ("h4", "amd64"), ("h5", "amd64"))


def test_pin_conversion_unpins_only_interchangeable_hosts_and_never_lane_b():
    """HCP-12: an empty requirement over a big enough fleet unpins; lane B and placer offers are never touched.

    (An arch-specific pin keeps its pin: ``test_pin_conversion_reports_then_applies``.)
    """

    async def go():
        db = await _db(hosts=FLEET5)
        await _job(db, "any", eligible_hosts='["h1", "h2"]')  # interchangeable amd64 hosts
        await _job(db, "lb", eligible_hosts='["h1"]', repo="riskyeats")
        await _job(db, "off", eligible_hosts='["h3"]', placement_reason="live:offer:h3")
        report = await pb.apply_pin_conversion(db, now=5)
        actions = {row["job_id"]: row["action"] for row in report["rows"]}
        assert actions == {"any": "unpin"}
        assert report["skipped"] == {"lane_b": ["lb"], "placer_offer": ["off"]}
        await pb.apply_pin_conversion(db, now=6, apply=True)
        async with db.execute("SELECT id, eligible_hosts FROM jobs ORDER BY id") as cur:
            pins = dict(await cur.fetchall())
        assert pins == {"any": None, "lb": '["h1"]', "off": '["h3"]'}
        await db.close()

    run(go())


def test_pin_conversion_keeps_every_pin_over_a_small_fleet(monkeypatch):
    """A host_caps table that knows too few hosts cannot prove a pin interchangeable."""

    async def go():
        db = await _db(hosts=(("h1", "amd64"), ("h2", "amd64")))
        await _job(db, "any", eligible_hosts='["h1"]')
        report = await pb.apply_pin_conversion(db, now=5)
        assert [row["action"] for row in report["rows"]] == ["keep_pin"]
        monkeypatch.setenv(pb.PIN_CONVERT_MIN_HOSTS_ENV, "2")
        report = await pb.apply_pin_conversion(db, now=6)
        assert [row["action"] for row in report["rows"]] == ["unpin"]
        await db.close()

    run(go())
