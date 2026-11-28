"""Every sweep replays offline from what its tick READ (plan question 14, 2026-11-12).

A sweep decides on bus listings, the doctor core's own GETs and closure's git proofs; the disposition loop's
``v2_rules`` stage on the failed rows' recorded signatures and the doctor's durable resubmit counter. The tick
now logs each such read with the tick (:mod:`hive.cp.decision_inputs`) and ``scripts/cp_replay_log.py`` plays
it back, so these ticks replay like the row-only loops: same effects exit 0, a changed action exits 3.

The fixtures are the tick-twice cases (``tests/cp/test_tick_twice_20261112.py``), run in ``dry_run`` so the
logged entries are exactly what the decide returned.
"""

from __future__ import annotations

import json
import sqlite3
import sys

import pytest
import test_tick_twice_20261112 as tt
import tick_twice_kit as kit
from test_cp_replay_log_20261112 import replay
from test_runner import _set_mode

from hive.cp import (
    author_gap,
    bus_client,
    bus_retention,
    closure_sweep,
    continuation_sweep,
    decision_inputs,
    dlq_sweep,
    live_executor,
    runner,
    triage,
)

SWEEPS = {
    "dlq_sweep": dlq_sweep,
    "bus_retention": bus_retention,
    "triage": triage,
    "author_gap": author_gap,
    "closure_sweep": closure_sweep,
    "continuation_sweep": continuation_sweep,
}


@pytest.fixture
def harness(monkeypatch, tmp_path):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, kit.ACTOR)
    for name in (
        bus_client.LIVE_COOLDOWN_ENV,
        live_executor.FAIL_COOLDOWN_ENV,
        "HIVE_CP_LIVE_EXCLUDE_REPOS",
        decision_inputs.ENABLED_ENV,
        decision_inputs.MAX_READ_BYTES_ENV,
        decision_inputs.MAX_TICK_BYTES_ENV,
    ):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch, tmp_path


def _runners():
    """Every distinct ``hive.cp.runner`` object a tick or a replay may use.

    Earlier tests in a full run stub ``hive.*`` modules in ``sys.modules`` and restore them, so the runner the
    kit imported, the package attribute the replay script reads (``from hive.cp import runner``) and the
    ``sys.modules`` entry are not guaranteed to be one object: a patch goes on each, through that runner's own
    references to the modules it calls.
    """
    from hive.cp import runner as package_runner

    out = []
    for candidate in (runner, kit.runner, package_runner, sys.modules.get("hive.cp.runner")):
        if candidate is not None and all(candidate is not seen for seen in out):
            out.append(candidate)
    return out


def _patch_everywhere(monkeypatch, module_name, attr, value):
    for each in _runners():
        monkeypatch.setattr(getattr(each, module_name), attr, value)


def _replay(store, tmp_path, loop):
    out = tmp_path / f"report-{loop}.json"
    code = replay.main(
        ["--db", str(store), "--work", str(tmp_path / "work"), "--hours", "1", "--json", str(out), "--loop", loop]
    )
    return code, json.loads(out.read_text())["loops"][loop]


def _inputs(store, loop):
    conn = sqlite3.connect(store)
    try:
        return conn.execute(
            "SELECT source, key, bytes, ref FROM decision_log_inputs WHERE loop = ? ORDER BY seq", (loop,)
        ).fetchall()
    finally:
        conn.close()


def _dry_tick(loop, monkeypatch, tmp_path, http):
    case = next(c for c in tt.CASES if c.loop == loop)
    world, inject, store = tt._prepare(case, monkeypatch, tmp_path, http)
    _set_mode(store, loop, "dry_run")
    kit.run_tick(store, world, http, now=kit.NOW, **inject)
    assert world.calls == [], f"{loop}: a dry-run tick wrote to the bus"
    return store


def _acting(loop, entries):
    return [e for e in entries if e.get("job_id") and not replay._is_observation(loop, str(e.get("action") or ""))]


@pytest.mark.parametrize("loop", sorted(SWEEPS))
def test_a_sweep_tick_replays_from_its_logged_inputs(loop, harness):
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store = _dry_tick(loop, monkeypatch, tmp_path, http)
        reads = _inputs(store, loop)
        assert reads, f"{loop}: the tick logged no inputs"
        assert all(ref for _s, _k, _b, ref in reads), reads  # every answer stored, none hash-only
        calls = len(http.world.calls)
        code, per = _replay(store, tmp_path, loop)
        assert len(http.world.calls) == calls  # offline: the replay never reached the bus
    assert code == 0, per
    assert per.get("from_inputs") == 1 and per["same_ticks"] == 1 and per["changed"] == [], per
    assert "not_replayable" not in per and not per.get("missing_inputs"), per
    assert per["rows"] >= 1


@pytest.mark.parametrize("loop", sorted(SWEEPS))
def test_a_changed_sweep_action_exits_3(loop, harness):
    monkeypatch, tmp_path = harness
    real = getattr(_runners()[-1], loop).decide
    with kit.HttpBus() as http:
        store = _dry_tick(loop, monkeypatch, tmp_path, http)
        flipped = []

        async def changed(conn, rows, **kwargs):
            entries, reason = await real(conn, rows, **kwargs)
            acting = _acting(loop, entries)
            assert acting, f"{loop}: the fixture has no acting entry to change: {entries}"
            acting[0]["action"] = "changed_by_test"
            flipped.append(acting[0]["job_id"])
            return entries, reason

        # decider_kwargs matches a decide by identity: the module attribute and the table both name the wrapper
        _patch_everywhere(monkeypatch, loop, "decide", changed)
        for each in _runners():
            monkeypatch.setitem(each.DECIDERS, loop, changed)
        code, per = _replay(store, tmp_path, loop)
    assert code == 3, per
    assert [c["job_id"] for c in per["changed"]] == flipped
    assert per["changed"][0]["replayed"][1] == "changed_by_test"


def test_a_tick_without_inputs_is_still_reported_not_replayable(harness):
    """A tick logged before 2026-11-12 (or with the recording off) is never compared on nothing."""
    monkeypatch, tmp_path = harness
    monkeypatch.setenv(decision_inputs.ENABLED_ENV, "0")
    with kit.HttpBus() as http:
        store = _dry_tick("dlq_sweep", monkeypatch, tmp_path, http)
    assert _inputs(store, "dlq_sweep") == []
    code, per = _replay(store, tmp_path, "dlq_sweep")
    assert code == 0 and per["not_replayable"] == 1 and "logged before its inputs" in per["not_replayable_reason"]


def test_a_read_over_the_cap_keeps_its_hash_and_is_not_replayable(harness):
    monkeypatch, tmp_path = harness
    monkeypatch.setenv(decision_inputs.MAX_READ_BYTES_ENV, "16")
    with kit.HttpBus() as http:
        store = _dry_tick("dlq_sweep", monkeypatch, tmp_path, http)
    reads = {source: ref for source, _key, _bytes, ref in _inputs(store, "dlq_sweep")}
    assert reads[decision_inputs.SOURCE_BUS_GET] is None and reads[decision_inputs.SOURCE_ROWS] is None, reads
    code, per = _replay(store, tmp_path, "dlq_sweep")
    assert code == 0 and per["not_replayable"] == 1 and "over the snapshot cap" in per["not_replayable_reason"]


def test_a_tampered_snapshot_is_not_replayed(harness):
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store = _dry_tick("dlq_sweep", monkeypatch, tmp_path, http)
    conn = sqlite3.connect(store)
    conn.execute("UPDATE decision_log_inputs SET sha256 = ? WHERE loop = ?", ("0" * 64, "dlq_sweep"))
    conn.commit()
    conn.close()
    code, per = _replay(store, tmp_path, "dlq_sweep")
    assert code == 0 and per["not_replayable"] == 1 and "does not match its logged hash" in per["not_replayable_reason"]


# ---------------------------------------------------------------------------
# v2_rules: the disposition stage's two non-row inputs
# ---------------------------------------------------------------------------


def _v2_world():
    failed = {
        "id": "v2-1",
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "head_branch": "hv/v2-1",
        "base_branch": "main",
        "submitter": "operator",
        "failure_reason": "502 bad gateway from provider",
        "result": {"error": "502 bad gateway from provider"},
    }
    return kit.World([failed])


def _v2_tick(monkeypatch, tmp_path, http, *, resubmits):
    _patch_everywhere(monkeypatch, "v2_rules", "durable_resubmits", lambda _b, _s: resubmits)
    store = kit.new_store(tmp_path / "cp.db")
    kit.set_only_live(store, "disposition")
    _set_mode(store, "disposition", "dry_run")
    world = _v2_world()
    kit.run_tick(store, world, http, now=kit.NOW)
    assert world.calls == []
    return store


def _v2_entry(store):
    conn = sqlite3.connect(store)
    try:
        found = conn.execute(
            "SELECT rule, action FROM decision_log WHERE loop = 'disposition' AND job_id = 'v2-1'"
        ).fetchall()
    finally:
        conn.close()
    return found


@pytest.mark.parametrize("recorded", [True, False], ids=["recorded", "not-recorded"])
def test_a_v2_rule_decision_replays_from_its_logged_priors(recorded, harness):
    """The tick read a durable resubmit count of 0 and released; the replay's own store says 9 (the cap is
    spent). With the read logged the replay gives the tick's answer; without it, the store's (a difference
    the replay can only call store_dependent)."""
    monkeypatch, tmp_path = harness
    if not recorded:
        monkeypatch.setenv(decision_inputs.ENABLED_ENV, "0")
    with kit.HttpBus() as http:
        store = _v2_tick(monkeypatch, tmp_path, http, resubmits=0)
    logged = _v2_entry(store)
    assert logged and logged[0][0].startswith("R") and logged[0][1] == "requeue_elsewhere", logged
    sources = {s for s, *_x in _inputs(store, "disposition")}
    want = {decision_inputs.SOURCE_ROWS, decision_inputs.SOURCE_V2_PRIOR, decision_inputs.SOURCE_V2_RESUBMITS}
    if recorded:
        # S3b: the walk's other reads (bus rows, agents, lanes, remedies, configuration) are journaled beside them
        assert want <= sources, sources
    else:
        assert sources == set()
    _patch_everywhere(monkeypatch, "v2_rules", "durable_resubmits", lambda _b, _s: 9)
    code, per = _replay(store, tmp_path, "disposition")
    assert code == 0, per
    if recorded:
        assert per["store_dependent"] == 0 and per["changed"] == [] and per["same_ticks"] == 1, per
    else:
        assert per["store_dependent"] >= 1, per


# ---------------------------------------------------------------------------
# The recorder itself
# ---------------------------------------------------------------------------


def test_the_doctor_seam_is_restored_and_records_only_gets():
    from hive.workers import doctor

    real = doctor._http
    calls = []

    def fake(method, path, body=None, timeout=15.0):
        calls.append((method, path))
        return 200, {"jobs": [{"id": "x", "status": "done"}]}

    doctor._http = fake
    try:
        reads = decision_inputs.Reads()
        with decision_inputs.active(reads):
            assert doctor._http("GET", "/v1/jobs?parent_job_id=p") == (200, {"jobs": [{"id": "x", "status": "done"}]})
            doctor._http("POST", "/v1/jobs", {"kind": "x"})
        assert doctor._http is fake
        assert [(r["source"], r["key"]) for r in reads.reads] == [
            (decision_inputs.SOURCE_DOCTOR_GET, "/v1/jobs?parent_job_id=p")
        ]
        played = decision_inputs.Reads(playback=reads.reads)
        with decision_inputs.active(played):
            assert doctor._http("GET", "/v1/jobs?parent_job_id=p") == (200, {"jobs": [{"id": "x", "status": "done"}]})
            assert doctor._http("GET", "/v1/jobs/unseen") == (0, None)  # not read by the tick: no answer
        assert played.missing == [(decision_inputs.SOURCE_DOCTOR_GET, "/v1/jobs/unseen")]
        assert calls == [("GET", "/v1/jobs?parent_job_id=p"), ("POST", "/v1/jobs")]
    finally:
        doctor._http = real


def test_a_path_read_twice_replays_both_answers_in_order():
    """A re-read (or a retry) whose live answer changed replays as it ran: first answer, then second."""
    answers = iter([{"jobs": [{"id": "a"}]}, {"jobs": [{"id": "a"}, {"id": "b"}]}])
    reads = decision_inputs.Reads()
    get = decision_inputs.recording_kwargs({"get": lambda _p: next(answers)}, reads)["get"]
    with decision_inputs.active(reads):
        live = [get("/v1/jobs?status=queued"), get("/v1/jobs?status=queued")]
    played = decision_inputs.Reads(playback=reads.reads)
    get = decision_inputs.playback_kwargs({"get": None}, played)["get"]
    with decision_inputs.active(played):
        assert [get("/v1/jobs?status=queued"), get("/v1/jobs?status=queued")] == live
        with pytest.raises(decision_inputs.MissingInput):
            get("/v1/jobs?status=queued")  # a third read the tick never made
    assert len(live[1]["jobs"]) == 2


def test_a_failed_read_fails_the_same_way_on_replay():
    reads = decision_inputs.Reads()

    def boom(_path):
        raise TimeoutError("bus slow")

    get = decision_inputs.recording_kwargs({"get": boom}, reads)["get"]
    with decision_inputs.active(reads), pytest.raises(TimeoutError):
        get("/v1/jobs?status=dead-letter")
    played = decision_inputs.Reads(playback=reads.reads)
    get = decision_inputs.playback_kwargs({"get": None}, played)["get"]
    with decision_inputs.active(played), pytest.raises(decision_inputs.RecordedReadError, match="bus slow"):
        get("/v1/jobs?status=dead-letter")


def test_unchanged_rows_are_stored_once_across_ticks(tmp_path):
    """Content addressing: a listing whose rows did not change adds a manifest, not the rows again."""
    import asyncio
    import secrets

    # payloads that compress like real results do (not a run of one letter)
    rows = [
        {"id": f"j{n}", "status": "needs-review", "result": {"text": secrets.token_hex(1000), "n": n}}
        for n in range(50)
    ]

    async def tick(conn, tick_id, listing, now):
        reads = decision_inputs.Reads()
        get = decision_inputs.recording_kwargs({"get": lambda _p: listing}, reads)["get"]
        with decision_inputs.active(reads):
            get("/v1/jobs?status=needs-review&limit=1000")
        return await decision_inputs.store(conn, tick_id, "closure_sweep", reads, now=now)

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await decision_inputs.ensure_schema(conn)
            first = await tick(conn, "t1", {"jobs": rows, "count": 50}, 1.0)
            same = await tick(conn, "t2", {"jobs": rows, "count": 50}, 2.0)
            moved = [dict(r) for r in rows]
            moved[3] = {**moved[3], "status": "done"}
            one = await tick(conn, "t3", {"jobs": moved, "count": 50}, 3.0)
            await conn.commit()
            return first, same, one

    first, same, one = asyncio.run(scenario())
    assert first["new_blob_bytes"] > 0 and first["hash_only"] == 0
    assert same["new_blob_bytes"] == 0  # the manifest and every row already stored
    assert 0 < one["new_blob_bytes"] < first["new_blob_bytes"] / 10  # one row and one manifest


def test_prune_drops_inputs_with_their_ticks_and_unreferenced_blobs(tmp_path):
    import asyncio

    from hive.cp import decision_log

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await decision_log.ensure_schema(conn)
            # S3b: blobs go BLOB_REFRESH_S after their ticks (a referenced blob is never pruned)
            late = 100.0 + decision_inputs.BLOB_REFRESH_S + 10_000.0
            for tick_id, now, body in (
                ("old", 100.0, {"jobs": [{"id": "a"}]}),
                ("new", late, {"jobs": [{"id": "b"}]}),
            ):
                reads = decision_inputs.Reads()
                with decision_inputs.active(reads):
                    decision_inputs.read(decision_inputs.SOURCE_BUS_GET, "/v1/jobs", lambda body=body: body)
                await decision_log.record_tick(
                    conn,
                    "dlq_sweep",
                    [],
                    [{"job_id": tick_id, "rule": "r", "action": "a"}],
                    now=now,
                    tick_id=tick_id,
                    inputs=reads,
                )
            out = await decision_log.prune(conn, late, keep_s=3600.0, rows_cap=0)
            cur = await conn.execute("SELECT DISTINCT tick_id FROM decision_log_inputs")
            ticks = [r[0] for r in await cur.fetchall()]
            cur = await conn.execute("SELECT count(*) FROM decision_log_blobs")
            blobs = (await cur.fetchone())[0]
            return out, ticks, blobs

    out, ticks, blobs = asyncio.run(scenario())
    assert ticks == ["new"]
    assert out["inputs_prune"]["inputs"] == 1 and out["inputs_prune"]["blobs"] == 2  # old row blob + old manifest
    assert blobs == 2  # the new tick's row and manifest


def test_the_recording_hands_the_decide_the_answer_itself():
    """Transparent: the live decide gets the very object the seam returned; the log keeps a copy taken then."""
    answer = {"jobs": [{"status": "queued", "id": "a"}], "count": 1}
    reads = decision_inputs.Reads()
    get = decision_inputs.recording_kwargs({"get": lambda _p: answer}, reads)["get"]
    with decision_inputs.active(reads):
        seen = get("/v1/jobs?status=queued")
    assert seen is answer
    seen["jobs"].append({"id": "edited-after"})
    recorded = reads.value(decision_inputs.SOURCE_BUS_GET, "/v1/jobs?status=queued")
    assert recorded == {"jobs": [{"status": "queued", "id": "a"}], "count": 1}
    # key order is kept: the replay hands the decide its dicts in the order the tick read them
    assert list(recorded["jobs"][0]) == ["status", "id"]


def test_a_bus_without_rows_falls_back_to_the_tick_rows(monkeypatch):
    """The deployer reads restart requests off ``bus.rows``; a bus object without that attribute means the tick's rows."""
    import asyncio

    from hive.cp import verify_deploy

    seen = {}
    real = verify_deploy.decide_deployer

    def spy(rows, **kw):
        seen["restart_rows"] = kw.get("restart_rows")
        return real(rows, **kw)

    _patch_everywhere(monkeypatch, "verify_deploy", "decide_deployer", spy)
    deployer = _runners()[-1]._tick_deciders(deploy_facts=dict)["deployer"]

    class NoRows:
        pass

    async def go(bus):
        async with runner.sqlite_connection(":memory:") as conn:
            await runner.ensure_schema(conn)
            await deployer(conn, [{"job_id": "x"}], now=kit.NOW, bus=bus)
        return seen["restart_rows"]

    assert asyncio.run(go(NoRows())) == [{"job_id": "x"}]
    assert asyncio.run(go(runner.BusReads([{"id": "b"}], base_url=""))) == [{"id": "b"}]


def test_a_replay_that_reads_what_its_tick_did_not_exits_3(harness):
    """A replayed decide that makes a read its tick never made is a changed decide, even when its own fail-safe
    turns the refusal into the same entries (the v2 stage parks on any error)."""
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store = _dry_tick("dlq_sweep", monkeypatch, tmp_path, http)
    real = _runners()[-1].dlq_sweep.decide

    async def reads_more(conn, rows, *, get=None, **kwargs):
        import contextlib

        with contextlib.suppress(Exception):  # absorbed, as a decide's fail-safe would
            get("/v1/jobs?status=never-read")
        return await real(conn, rows, get=get, **kwargs)

    _patch_everywhere(monkeypatch, "dlq_sweep", "decide", reads_more)
    for each in _runners():
        monkeypatch.setitem(each.DECIDERS, "dlq_sweep", reads_more)
    code, per = _replay(store, tmp_path, "dlq_sweep")
    assert code == 3, per
    assert per["changed"] == [] and per["missing_inputs"] == 1 and per["missing_input_ticks"] == 1, per


def test_a_blob_reused_at_the_same_instant_survives_the_prune(tmp_path):
    """A blob's ``at`` is its newest reference: two ticks at one instant share it, and a prune that keeps them
    keeps the blob (``at`` is never older than a kept tick that references it)."""
    import asyncio

    from hive.cp import decision_log

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await decision_log.ensure_schema(conn)
            for tick_id in ("a", "b"):
                reads = decision_inputs.Reads()
                with decision_inputs.active(reads):
                    decision_inputs.read(decision_inputs.SOURCE_BUS_GET, "/v1/jobs", lambda: {"jobs": [{"id": "x"}]})
                await decision_log.record_tick(
                    conn,
                    "dlq_sweep",
                    [],
                    [{"job_id": tick_id, "rule": "r", "action": "a"}],
                    now=5000.0,
                    tick_id=tick_id,
                    inputs=reads,
                )
            await decision_log.prune(conn, 5000.0 + 10, keep_s=3600.0, rows_cap=0)
            await conn.commit()

    asyncio.run(scenario())
    conn = sqlite3.connect(tmp_path / "cp.db")
    try:
        for tick_id in ("a", "b"):
            reads, status = decision_inputs.load(conn, tick_id, "dlq_sweep")
            assert status == "complete" and reads.value(decision_inputs.SOURCE_BUS_GET, "/v1/jobs") == {
                "jobs": [{"id": "x"}]
            }
    finally:
        conn.close()


def test_a_deployer_tick_without_its_deploy_facts_is_not_replayable(harness):
    """A deployer tick logged before S3b (2026-11-12) has no journaled deploy facts: never compared on nothing."""
    monkeypatch, tmp_path = harness
    store = kit.new_store(tmp_path / "cp.db")
    conn = sqlite3.connect(store)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS decision_log (tick_id TEXT NOT NULL, at REAL NOT NULL, loop TEXT NOT NULL,"
        " seq INTEGER NOT NULL, job_id TEXT, rule TEXT, action TEXT, tier TEXT, entry_json TEXT NOT NULL, row_json TEXT)"
    )
    entry = {"job_id": "restart:host-a:svc-x", "rule": "restart_requested", "action": "restart_service"}
    conn.execute(
        "INSERT INTO decision_log VALUES (?, ?, ?, 0, ?, ?, ?, 'needs_approval', ?, NULL)",
        ("t1", kit.NOW, "deployer", entry["job_id"], entry["rule"], entry["action"], json.dumps(entry)),
    )
    conn.commit()
    conn.close()
    code, per = _replay(store, tmp_path, "deployer")
    assert code == 0 and per["not_replayable"] == 1, per
    assert "deploy facts are not in the decision log" in per["not_replayable_reason"], per
