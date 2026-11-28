"""The deployer and the disposition walk replay EXACTLY from their journaled inputs (S3b, 2026-11-12).

S3 journaled the sweeps' reads and the ``v2_rules`` stage's two non-row inputs. Two gaps were left:

* the deployer decides on deploy facts (a file a timer writes), an ancestry check and the bus rows its restart
  requests are read from; none was journaled, so a deployer tick was ``not_replayable``;
* the disposition walk's other stages read the bus JOB rows (the orphan classifier and the report timers read
  ``result``, which the lifecycle rows do not carry), the agent listing, the lane table, the merge port's
  merged / content-landed facts (with a per-process TTL cache) and its relabel proofs, the class-remedy entries
  the tick joins, and the configuration (``HIVE_*``); the replay answered those from its own process and store,
  so it replayed only approximately.

Each read now goes through :mod:`hive.cp.decision_inputs`; ``scripts/cp_replay_log.py`` plays them back with
fake executors (no restart, no deploy, no process), compares the deployer's entry set exactly, and exits 3 on
a changed action or on a decide that reached an executor.
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import random
import sqlite3
import sys
import time
import zlib
from pathlib import Path

import pytest
import tick_twice_kit as kit
from test_cp_replay_log_20261112 import replay
from test_runner import _set_mode

from hive.cp import (
    bus_client,
    decision_inputs,
    decision_log,
    live_deployer,
    live_executor,
    live_mergetrain,
    orphan_failures,
    runner,
    verify_deploy,
)

PREVIOUS = "1" * 40
TARGET = "2" * 40
RESTART_KEY = "restart:host-a:svc-x"
DEPLOY_KEY = f"deploy:graeae-hive:{PREVIOUS}:{TARGET}"
FIXTURES = Path(__file__).parent / "fixtures"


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
        live_deployer.RESTART_UNITS_ENV,
        live_deployer.RESTART_PORT_ENV,
        "HIVE_CP_DEPLOY_ENABLED",
        runner.SUPERSEDED_FROM_PORT_ENV,
        orphan_failures.PER_TICK_ENV,
    ):
        monkeypatch.delenv(name, raising=False)
    live_deployer.set_port(None)
    live_mergetrain.set_port(None)
    orphan_failures._PROOF_CACHE.clear()
    runner._UNMERGED_CACHE.clear()
    runner._CONTENT_LANDED.clear()
    yield monkeypatch, tmp_path
    live_deployer.set_port(None)
    live_mergetrain.set_port(None)
    orphan_failures._PROOF_CACHE.clear()
    runner._UNMERGED_CACHE.clear()
    runner._CONTENT_LANDED.clear()


def _runners():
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
    report = json.loads(out.read_text())
    return code, report["loops"][loop], report


def _inputs(store, loop):
    conn = sqlite3.connect(store)
    try:
        return conn.execute(
            "SELECT source, key, bytes, ref FROM decision_log_inputs WHERE loop = ? ORDER BY seq", (loop,)
        ).fetchall()
    finally:
        conn.close()


def _logged(store, loop):
    conn = sqlite3.connect(store)
    try:
        return conn.execute(
            "SELECT job_id, rule, action FROM decision_log WHERE loop = ? AND job_id IS NOT NULL ORDER BY seq", (loop,)
        ).fetchall()
    finally:
        conn.close()


def _rewrite_read(store, loop, source, value):
    """Rewrite one logged read CONSISTENTLY (new blob, new hash): the log as if the tick had read ``value``."""
    data = decision_inputs.canonical(value)
    sha = decision_inputs.digest(data)
    conn = sqlite3.connect(store)
    try:
        conn.execute(
            "INSERT OR IGNORE INTO decision_log_blobs (sha256, at, bytes, body) VALUES (?, ?, ?, ?)",
            (sha, kit.NOW, len(data), zlib.compress(data)),
        )
        changed = conn.execute(
            "UPDATE decision_log_inputs SET sha256 = ?, bytes = ?, ref = ? WHERE loop = ? AND source = ?",
            (sha, len(data), sha, loop, source),
        ).rowcount
        conn.commit()
    finally:
        conn.close()
    assert changed == 1, (loop, source, changed)


# ---------------------------------------------------------------------------
# The deployer
# ---------------------------------------------------------------------------


def _restart_row(job_id="r-1"):
    return {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "head_branch": f"hv/{job_id}",
        "base_branch": "main",
        "submitter": "operator",
        "result": {"error": "daemon down", "restart": {"target_host": "host-a", "service": "svc-x"}},
    }


AHEAD = {"integrate_tip": TARGET, "deployed_head": PREVIOUS, "tip_has_new_commits": True}


def _deploy_tick(monkeypatch, tmp_path, http, *, facts=AHEAD, mode="dry_run", **inject):
    _patch_everywhere(monkeypatch, "verify_deploy", "deploy_window_open", lambda _now: True)
    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "host-a:svc-x")
    world = kit.World([_restart_row()])
    store = kit.new_store(tmp_path / "cp.db")
    kit.set_only_live(store, "deployer")
    _set_mode(store, "deployer", mode)
    kit.run_tick(store, world, http, now=kit.NOW, deploy_facts=lambda: dict(facts), **inject)
    return store, world


def test_a_deploy_tick_replays_to_the_same_decisions(harness):
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store, world = _deploy_tick(monkeypatch, tmp_path, http)
        assert world.calls == []
        logged = _logged(store, "deployer")
        assert (DEPLOY_KEY, verify_deploy.RULE_DEPLOY_AVAILABLE, "deploy") in logged, logged
        assert (RESTART_KEY, verify_deploy.RULE_RESTART_REQUESTED, "restart_service") in logged, logged
        sources = {s for s, *_x in _inputs(store, "deployer")}
        assert {
            decision_inputs.SOURCE_DEPLOY_FACTS,
            decision_inputs.SOURCE_BUS_ROWS,
            decision_inputs.SOURCE_ENV,
            decision_inputs.SOURCE_WIRED,
        } <= sources, sources
        # the replay host has neither the facts file nor the allow-list: both come from the log
        monkeypatch.delenv(live_deployer.RESTART_UNITS_ENV)
        calls = len(http.world.calls)
        code, per, report = _replay(store, tmp_path, "deployer")
        assert len(http.world.calls) == calls
    assert code == 0, per
    assert per.get("from_inputs") == 1 and per["same_ticks"] == 1 and per["changed"] == [], per
    assert "not_replayable" not in per and not per.get("missing_inputs") and per["rows"] == 2, per
    assert report["execution_attempts"] == []


def test_changed_deploy_facts_exit_3(harness):
    """The log as if the tick had read "deployed == tip": the logged deploy has no replayed counterpart."""
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store, _world = _deploy_tick(monkeypatch, tmp_path, http)
    _rewrite_read(
        store, "deployer", decision_inputs.SOURCE_DEPLOY_FACTS, {"integrate_tip": TARGET, "deployed_head": TARGET}
    )
    code, per, _report = _replay(store, tmp_path, "deployer")
    assert code == 3, per
    assert per["changed"] == [
        {
            "tick_id": per["changed"][0]["tick_id"],
            "job_id": DEPLOY_KEY,
            "logged": [verify_deploy.RULE_DEPLOY_AVAILABLE, "deploy"],
            "replayed": None,
        }
    ], per


def test_changed_restart_rows_exit_3(harness):
    """The bus rows the restart was read from, rewritten without the request: the restart is a changed decide."""
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store, _world = _deploy_tick(monkeypatch, tmp_path, http)
    quiet = {**_restart_row(), "result": {"error": "daemon down"}}
    _rewrite_read(store, "deployer", decision_inputs.SOURCE_BUS_ROWS, [quiet])
    code, per, _report = _replay(store, tmp_path, "deployer")
    assert code == 3, per
    assert [c["job_id"] for c in per["changed"]] == [RESTART_KEY], per


def test_a_changed_deployer_action_exits_3(harness):
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store, _world = _deploy_tick(monkeypatch, tmp_path, http)
    real = verify_deploy.decide_deployer

    def flipped(rows, **kwargs):
        entries, reason = real(rows, **kwargs)
        for entry in entries:
            if entry.get("action") == "restart_service":
                entry["action"] = "changed_by_test"
        return entries, reason

    _patch_everywhere(monkeypatch, "verify_deploy", "decide_deployer", flipped)
    code, per, _report = _replay(store, tmp_path, "deployer")
    assert code == 3, per
    assert [(c["job_id"], c["replayed"][1]) for c in per["changed"]] == [(RESTART_KEY, "changed_by_test")], per


def test_the_ancestry_check_is_journaled_and_played_back(harness):
    monkeypatch, tmp_path = harness
    asked = []

    def ancestor(deployed, tip):
        asked.append((deployed, tip))
        return True

    with kit.HttpBus() as http:
        store, _world = _deploy_tick(
            monkeypatch,
            tmp_path,
            http,
            facts={"integrate_tip": TARGET, "deployed_head": PREVIOUS},
            ancestor_check=ancestor,
        )
    assert asked == [(PREVIOUS, TARGET)]
    assert decision_inputs.SOURCE_ANCESTOR in {s for s, *_x in _inputs(store, "deployer")}
    code, per, _report = _replay(store, tmp_path, "deployer")
    assert code == 0 and per["same_ticks"] == 1 and not per.get("missing_inputs"), per
    assert asked == [(PREVIOUS, TARGET)]  # the replay asked the log, not the check
    # the log as if the check had said "not an ancestor": no deploy is proposed, and the replay says so
    conn = sqlite3.connect(store)
    key = conn.execute(
        "SELECT key FROM decision_log_inputs WHERE loop = 'deployer' AND source = ?", (decision_inputs.SOURCE_ANCESTOR,)
    ).fetchone()[0]
    conn.close()
    assert json.loads(key) == [PREVIOUS, TARGET]
    _rewrite_read(store, "deployer", decision_inputs.SOURCE_ANCESTOR, False)
    code, per, _report = _replay(store, tmp_path, "deployer")
    assert code == 3 and [c["job_id"] for c in per["changed"]] == [DEPLOY_KEY], per


def test_a_live_restart_tick_replays_without_executing(harness):
    """The tick restarted a unit through the kit's port (approval, allow-list, live); the replay decides the same
    restart and never reaches a port: its fake refuses, and nothing was attempted."""
    monkeypatch, tmp_path = harness

    class Port:
        def __init__(self):
            self.calls = []

        def restart(self, host, service):
            self.calls.append((host, service))
            return {"ok": True, "active": "active"}

    port = Port()
    with kit.HttpBus() as http:
        kit.allow_every_action(monkeypatch, "deployer", [live_deployer.ACT_RESTART_SERVICE])
        live_deployer.set_port(port)
        _patch_everywhere(monkeypatch, "verify_deploy", "deploy_window_open", lambda _now: True)
        monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "host-a:svc-x")
        world = kit.World([_restart_row()])
        store = kit.new_store(tmp_path / "cp.db")
        kit.set_only_live(store, "deployer")

        async def approve():
            from hive.cp import approvals

            async with runner.sqlite_connection(str(store)) as conn:
                await approvals.record(conn, job_id=RESTART_KEY, approved_by="operator:test", now=kit.NOW)
                await conn.commit()

        asyncio.run(approve())
        kit.run_tick(store, world, http, now=kit.NOW, deploy_facts=lambda: {})
        assert port.calls == [("host-a", "svc-x")]
        code, per, report = _replay(store, tmp_path, "deployer")
    assert port.calls == [("host-a", "svc-x")]  # the replay's fake port stood in; the real one was not called
    assert code == 0 and per["same_ticks"] == 1, per
    assert report["execution_attempts"] == []
    assert live_deployer._PORT is port  # the guard put the configured port back


def test_a_replayed_decide_that_reaches_an_executor_exits_3(harness):
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store, _world = _deploy_tick(monkeypatch, tmp_path, http)
    real = verify_deploy.decide_deployer

    def executes(rows, **kwargs):
        import contextlib
        import subprocess

        with contextlib.suppress(Exception):
            live_deployer._PORT.restart("host-a", "svc-x")
        with contextlib.suppress(Exception):
            subprocess.run(["true"], check=False)
        return real(rows, **kwargs)

    _patch_everywhere(monkeypatch, "verify_deploy", "decide_deployer", executes)
    code, per, report = _replay(store, tmp_path, "deployer")
    assert code == 3, (per, report["execution_attempts"])
    assert report["execution_attempts"][0] == "restart host-a:svc-x"
    assert report["execution_attempts"][1].startswith("subprocess")
    assert per["changed"] == [], per  # the entries alone would have passed


def test_a_deployer_tick_logged_before_its_inputs_is_not_replayable(harness):
    monkeypatch, tmp_path = harness
    monkeypatch.setenv(decision_inputs.ENABLED_ENV, "0")
    with kit.HttpBus() as http:
        store, _world = _deploy_tick(monkeypatch, tmp_path, http)
    assert _inputs(store, "deployer") == [] and _logged(store, "deployer")
    code, per, _report = _replay(store, tmp_path, "deployer")
    assert (
        code == 0
        and per["not_replayable"] == 1
        and "deploy facts are not in the decision log" in (per["not_replayable_reason"])
    ), per


# ---------------------------------------------------------------------------
# The disposition walk's non-v2 stages
# ---------------------------------------------------------------------------

BACKLOG = json.loads((FIXTURES / "failed_backlog_20261111.json").read_text())["jobs"]
REAL = next(j for j in BACKLOG if j["id"].startswith("01a1cc3a-fad6"))  # the false delivery_integrity row


class ProvingPort:
    """A merge port that proves REAL's head branch tip is its evidence commit, on top of its base."""

    def __init__(self):
        res = REAL["result"]
        self.tips = {REAL["head_branch"]: res["head_sha"]}
        self.ancestry = {(res["base_sha"], res["head_sha"])}
        self.reads = 0

    def current(self, repo, ref):
        self.reads += 1
        if ref not in self.tips:
            raise live_mergetrain.MergeConflict(f"unknown ref {ref}")
        return self.tips[ref]

    def is_ancestor(self, repo, ancestor, descendant):
        self.reads += 1
        return (ancestor, descendant) in self.ancestry or (
            ancestor.startswith("refs/heads/") and descendant == REAL["result"]["head_sha"]
        )


def _backlog_world():
    jobs = [copy.deepcopy(j) for j in BACKLOG]
    parents = sorted({str(j.get("parent_job_id") or "") for j in jobs} - {""})
    jobs += [{"id": p, "kind": "build:zeroclaw", "status": "needs-review", "repo": "graeae-hive"} for p in parents]
    agents = [{"urn": "urn:agent:zeroclaw:w1", "kind": "zeroclaw", "status": "online"}]
    return kit.World(jobs, agents=agents)


def _seed_lane(store):
    conn = sqlite3.connect(store)
    conn.executescript(runner.LANES_DDL)
    conn.execute(
        "INSERT OR REPLACE INTO merge_lanes (name, project, repo, target, kind, apply, repo_class, repo_owner,"
        " updated_at) VALUES ('graeae-hive', 'hive', 'graeae-hive', 'main', 'git', 0, 'service', 'operator', 0)"
    )
    conn.commit()
    conn.close()


def _disposition_tick(monkeypatch, tmp_path, http):
    monkeypatch.setenv(runner.SUPERSEDED_FROM_PORT_ENV, "1")
    port = ProvingPort()
    live_mergetrain.set_port(port)
    store = kit.new_store(tmp_path / "cp.db")
    kit.set_only_live(store, "disposition")
    _set_mode(store, "disposition", "dry_run")
    _seed_lane(store)
    world = _backlog_world()
    kit.run_tick(store, world, http, now=kit.NOW)
    assert world.calls == []
    return store, port


def test_the_disposition_walk_replays_exactly_offline(harness):
    """Logged with the port proving REAL, the agent listing, a lane and the port switch on; replayed with no port,
    the switch off, a different orphan cap, cold caches and the lane gone from the store: same decisions, no
    store-dependent row, every read answered from the log."""
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store, port = _disposition_tick(monkeypatch, tmp_path, http)
    assert port.reads > 0
    logged = _logged(store, "disposition")
    rules = {rule for _job, rule, _action in logged}
    assert any(rule.startswith(orphan_failures.RULE_PREFIX) for rule in rules), rules  # the orphan stage ran
    # the merge port's answer decided REAL (the port proves its head is the evidence commit on its base)
    real_actions = {a for j, _r, a in logged if j == REAL["id"]}
    assert real_actions & {orphan_failures.ACT_RELABEL, "close_with_evidence"}, real_actions
    sources = {s for s, *_x in _inputs(store, "disposition")}
    assert {
        decision_inputs.SOURCE_ROWS,
        decision_inputs.SOURCE_BUS_ROWS,
        decision_inputs.SOURCE_REMEDIES,
        decision_inputs.SOURCE_AGENTS,
        decision_inputs.SOURCE_LANES,
        decision_inputs.SOURCE_PORT_FACTS,
        decision_inputs.SOURCE_ENV,
    } <= sources, sources
    # the replay's world: none of what the tick read
    live_mergetrain.set_port(None)
    monkeypatch.delenv(runner.SUPERSEDED_FROM_PORT_ENV)
    monkeypatch.setenv(orphan_failures.PER_TICK_ENV, "0")
    orphan_failures._PROOF_CACHE.clear()
    runner._UNMERGED_CACHE.clear()
    runner._CONTENT_LANDED.clear()
    conn = sqlite3.connect(store)
    conn.execute("DELETE FROM merge_lanes")
    conn.commit()
    conn.close()
    code, per, report = _replay(store, tmp_path, "disposition")
    assert code == 0, per
    assert per.get("from_inputs") == 1 and per["same_ticks"] == 1 and per["changed"] == [], per
    assert per["store_dependent"] == 0 and not per.get("missing_inputs"), per
    assert per["rows"] >= len({j for j, _r, _a in logged}), per
    assert report["execution_attempts"] == []


def test_a_changed_bus_row_changes_the_replayed_disposition(harness):
    """The bus rows ARE an input now: the log as if one orphan row's bus row had not been read, and its close
    (decided from its ``result``) is gone from the replay."""
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        store, _port = _disposition_tick(monkeypatch, tmp_path, http)
    closed = [
        j
        for j, r, a in _logged(store, "disposition")
        if r.startswith(orphan_failures.RULE_PREFIX) and a == "close_with_evidence"
    ]
    assert closed
    conn = sqlite3.connect(store)
    reads, status = decision_inputs.load(conn, _tick_id(store, "disposition"), "disposition")
    conn.close()
    assert status == "complete"
    bus_rows = [r for r in reads.value(decision_inputs.SOURCE_BUS_ROWS, "rows") if r["id"] != closed[0]]
    _rewrite_read(store, "disposition", decision_inputs.SOURCE_BUS_ROWS, bus_rows)
    _code, per, _report = _replay(store, tmp_path, "disposition")
    assert per["store_dependent"] + len(per["changed"]) >= 1, per


def test_the_relabel_proof_is_journaled_by_what_it_proves_and_played_back():
    calls = []

    def proof(job, sha):
        calls.append(sha)
        return True

    job = {"repo": "graeae-hive", "head_branch": "hv/x", "base_branch": "main", "result": {"big": "x" * 1000}}
    reads = decision_inputs.Reads()
    with decision_inputs.active(reads):
        assert runner._recorded_branch_proof(proof)(job, "A" * 40) is True
    assert calls == ["A" * 40]
    [item] = reads.reads
    assert item["source"] == decision_inputs.SOURCE_BRANCH_PROOF and item["value"] is True
    assert json.loads(item["key"]) == ["graeae-hive", "hv/x", orphan_failures.proof_base_ref(job), "a" * 40]
    played = decision_inputs.Reads(playback=reads.reads)
    with decision_inputs.active(played):
        assert runner._recorded_branch_proof(proof)(job, "A" * 40) is True
    assert calls == ["A" * 40]  # the replay asked the log


def _tick_id(store, loop):
    conn = sqlite3.connect(store)
    try:
        return conn.execute("SELECT tick_id FROM decision_log WHERE loop = ? LIMIT 1", (loop,)).fetchone()[0]
    finally:
        conn.close()


def test_the_disposition_walk_reads_no_wall_clock_and_no_random(harness):
    """Every time the walk depends on is the tick's ``now``: no stage reads the wall clock or a random source."""
    import uuid

    monkeypatch, tmp_path = harness
    root = str(Path(runner.__file__).resolve().parents[1])
    seen = []

    journal = decision_inputs.__file__

    def inside_a_journaled_read(frame):
        while frame is not None:
            if frame.f_code.co_filename == journal and frame.f_code.co_name in {"read", "aread"}:
                return True
            frame = frame.f_back
        return False

    def watch(name, real):
        def wrapped(*args, **kwargs):
            frame = sys._getframe(1)
            # a clock read INSIDE a journaled read (the doctor's durable counter's TTL) is part of an answer the
            # log keeps; only a clock the walk itself decides on would make a replay depend on when it runs
            if frame.f_code.co_filename.startswith(root) and not inside_a_journaled_read(frame):
                seen.append((name, frame.f_code.co_filename, frame.f_lineno))
            return real(*args, **kwargs)

        return wrapped

    jobs = [copy.deepcopy(j) for j in BACKLOG]
    rows = [
        {
            "job_id": j["id"],
            "state": "closed",
            "status": j["status"],
            "repo": j.get("repo"),
            "kind": j.get("kind"),
            "head_branch": j.get("head_branch"),
            "base_branch": j.get("base_branch"),
            "failure_text": runner.failure_text(j),
            "entered_at": j.get("ended_at"),
        }
        for j in jobs
    ]
    monkeypatch.setenv(runner.SUPERSEDED_FROM_PORT_ENV, "1")
    live_mergetrain.set_port(ProvingPort())

    watched = [(time, n) for n in ("time", "monotonic", "time_ns")]
    watched += [(random, n) for n in ("random", "randint", "choice", "shuffle", "uniform", "sample")]
    watched += [(uuid, "uuid4"), (uuid, "uuid1")]

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            bus = runner.BusReads(jobs, default_host_caps_file=False, agents_fetcher=lambda _u: [])
            saved = [(module, name, getattr(module, name)) for module, name in watched]
            for module, name, real in saved:
                setattr(module, name, watch(f"{module.__name__}.{name}", real))
            try:
                with decision_inputs.active(decision_inputs.Reads(env=True)):
                    return await runner.decide_disposition(conn, rows, now=kit.NOW, bus=bus)
            finally:
                for module, name, real in saved:
                    setattr(module, name, real)

    decisions, _reason = asyncio.run(scenario())
    assert decisions
    assert seen == [], seen


# ---------------------------------------------------------------------------
# The configuration record
# ---------------------------------------------------------------------------


def test_the_configuration_record_keeps_config_and_never_a_credential(monkeypatch):
    monkeypatch.setenv("HIVE_CP_SOME_CAP", "7")
    monkeypatch.setenv("HIVE_ADMIN_TOKEN", "do-not-log-me")
    monkeypatch.setenv("HIVE_PG_DSN", "postgresql://u:p@h/db")
    monkeypatch.setenv("HOME_LIKE_NAME", "x")
    monkeypatch.delenv("HIVE_CP_UNSET_KNOB", raising=False)
    real = os.environ
    reads = decision_inputs.Reads(env=True)
    with decision_inputs.active(reads):
        assert os.environ is not real
        assert os.environ.get("HIVE_CP_SOME_CAP") == "7"
        assert os.getenv("HIVE_CP_UNSET_KNOB", "dflt") == "dflt"
        assert os.environ["HIVE_ADMIN_TOKEN"] == "do-not-log-me"  # the decide still reads it
        assert os.environ.get("HIVE_PG_DSN")
        assert os.environ.get("HOME_LIKE_NAME") == "x"
    assert os.environ is real
    assert reads.env == {"HIVE_CP_SOME_CAP": "7", "HIVE_CP_UNSET_KNOB": None}
    # a whole copy reads every name: configuration is recorded, a credential or another name never
    copied = decision_inputs.Reads(env=True)
    with decision_inputs.active(copied):
        whole = dict(os.environ)
    assert whole["HIVE_ADMIN_TOKEN"] == "do-not-log-me" and whole["HOME_LIKE_NAME"] == "x"
    assert copied.env["HIVE_CP_SOME_CAP"] == "7"
    assert all(decision_inputs.env_recordable(name) for name in copied.env)
    assert not {"HIVE_ADMIN_TOKEN", "HIVE_PG_DSN", "HOME_LIKE_NAME"} & set(copied.env)
    for each in (reads, copied):
        text = json.dumps(each.env_item())
        assert "do-not-log-me" not in text and "postgresql" not in text
    item = reads.env_item()
    # playback: the tick's values, every other recordable name unset, the rest from the real environment
    monkeypatch.setenv("HIVE_CP_SOME_CAP", "99")
    monkeypatch.setenv("HIVE_CP_UNSET_KNOB", "now-set")
    monkeypatch.setenv("HIVE_CP_NEVER_READ", "host-value")
    played = decision_inputs.Reads(playback=[item])
    with decision_inputs.active(played):
        assert os.environ.get("HIVE_CP_SOME_CAP") == "7"
        assert os.environ.get("HIVE_CP_UNSET_KNOB") is None
        assert "HIVE_CP_UNSET_KNOB" not in os.environ
        assert os.environ.get("HIVE_CP_NEVER_READ") is None
        assert os.environ.get("HOME_LIKE_NAME") == "x"
        whole = dict(os.environ)  # a copy sees the tick's configuration too
        assert whole["HIVE_CP_SOME_CAP"] == "7" and "HIVE_CP_NEVER_READ" not in whole and whole["HOME_LIKE_NAME"] == "x"
    assert os.environ is real


def test_the_environment_is_restored_when_the_decide_raises_and_is_not_wrapped_twice():
    real = os.environ
    reads = decision_inputs.Reads(env=True)
    with pytest.raises(RuntimeError), decision_inputs.active(reads):
        proxy = os.environ
        with decision_inputs.active(reads):
            assert os.environ is proxy  # nested: one proxy
        raise RuntimeError("decide failed")
    assert os.environ is real


def test_a_loop_that_does_not_log_its_configuration_leaves_the_environment_alone():
    real = os.environ
    with decision_inputs.active(decision_inputs.Reads()):
        assert os.environ is real


# ---------------------------------------------------------------------------
# Retention: inputs leave with their ticks, never before
# ---------------------------------------------------------------------------


def test_a_budget_stopped_prune_keeps_the_inputs_of_the_ticks_it_kept(tmp_path):
    """The log prune stops at its batch budget with expired ticks still in the log: their inputs stay too."""

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await decision_log.ensure_schema(conn)
            for n, at in enumerate((100.0, 200.0, 300.0)):
                reads = decision_inputs.Reads()
                with decision_inputs.active(reads):
                    decision_inputs.read(decision_inputs.SOURCE_BUS_GET, "/v1/jobs", lambda n=n: {"jobs": [{"id": n}]})
                await decision_log.record_tick(
                    conn,
                    "dlq_sweep",
                    [],
                    [{"job_id": f"j{n}-{k}", "rule": "r", "action": "a"} for k in range(3)],
                    now=at,
                    tick_id=f"t{n}",
                    inputs=reads,
                )
            out = await decision_log.prune(conn, 10_000.0, keep_s=3600.0, rows_cap=0, batch=3, max_batches=1)
            cur = await conn.execute("SELECT DISTINCT tick_id FROM decision_log ORDER BY tick_id")
            kept = [r[0] for r in await cur.fetchall()]
            cur = await conn.execute("SELECT DISTINCT tick_id FROM decision_log_inputs ORDER BY tick_id")
            inputs = [r[0] for r in await cur.fetchall()]
            return out, kept, inputs

    out, kept, inputs = asyncio.run(scenario())
    assert out["done"] is False and kept == ["t1", "t2"], (out, kept)
    assert inputs == kept, (inputs, kept)
    conn = sqlite3.connect(tmp_path / "cp.db")
    try:
        for tick_id in kept:
            assert decision_inputs.load(conn, tick_id, "dlq_sweep")[1] == "complete"
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Production-sized storage (measured 2026-11-12 on the bus host: the lifecycle listing is ~17 600 rows,
# ~70 MB canonical, always over the 16 MiB whole-read cap; the v2 stage's per-row reads were 1 890 of the
# 2 160 index rows a tick wrote)
# ---------------------------------------------------------------------------


def _store_reads(path, tick_id, loop, reads, now):
    async def go():
        async with runner.sqlite_connection(str(path)) as conn:
            await decision_log.ensure_schema(conn)
            out = await decision_inputs.store(conn, tick_id, loop, reads, now=now)
            await conn.commit()
            return out

    return asyncio.run(go())


def _load(path, tick_id, loop):
    conn = sqlite3.connect(path)
    try:
        return decision_inputs.load(conn, tick_id, loop)
    finally:
        conn.close()


def _rows(n, *, size=300, salt=""):
    return [{"job_id": f"{k:06d}", "state": "closed", "pad": f"{salt}{k}" + "x" * size} for k in range(n)]


def test_the_per_row_reads_of_a_tick_are_one_record_each_and_replay_in_order(tmp_path):
    reads = decision_inputs.Reads()
    with decision_inputs.active(reads):
        for k in range(500):
            decision_inputs.read(decision_inputs.SOURCE_V2_RESUBMITS, f"build sig{k % 7}", lambda k=k: k % 3)
            decision_inputs.read(decision_inputs.SOURCE_V2_PRIOR, f"job-{k}", lambda: [])
    out = _store_reads(tmp_path / "cp.db", "t1", "disposition", reads, kit.NOW)
    assert out["reads"] == 2  # was 1 000 index rows
    played, status = _load(tmp_path / "cp.db", "t1", "disposition")
    assert status == "complete"
    with decision_inputs.active(played):
        again = [
            decision_inputs.read(decision_inputs.SOURCE_V2_RESUBMITS, f"build sig{k % 7}", decision_inputs._missing)
            for k in range(500)
        ]
        assert decision_inputs.read(decision_inputs.SOURCE_V2_PRIOR, "job-499", decision_inputs._missing) == []
    assert again == [k % 3 for k in range(500)]
    assert played.missing == []


def test_a_tick_logged_with_one_record_per_read_still_plays_back():
    """The S3 format (2026-11-12, before S3b) had one record per v2 read: it plays back unchanged."""
    played = decision_inputs.Reads(
        playback=[
            {"source": decision_inputs.SOURCE_V2_RESUBMITS, "key": "build sig", "value": 2},
            {"source": decision_inputs.SOURCE_V2_RESUBMITS, "key": "build sig", "value": 3},
        ]
    )
    with decision_inputs.active(played):
        first = decision_inputs.read(decision_inputs.SOURCE_V2_RESUBMITS, "build sig", decision_inputs._missing)
        second = decision_inputs.read(decision_inputs.SOURCE_V2_RESUBMITS, "build sig", decision_inputs._missing)
    assert [first, second] == [2, 3]


def test_a_listing_over_the_whole_read_cap_is_stored_row_by_row(tmp_path, monkeypatch):
    """The cap bounds one row, not the listing: 2 000 rows of ~330 bytes (660 kB) under a 4 kB cap replay."""
    monkeypatch.setenv(decision_inputs.MAX_READ_BYTES_ENV, "4096")
    rows = _rows(2000)
    reads = decision_inputs.Reads()
    reads.note(decision_inputs.SOURCE_ROWS, "rows", rows)
    out = _store_reads(tmp_path / "cp.db", "t1", "dlq_sweep", reads, kit.NOW)
    assert out["hash_only"] == 0 and out["bytes"] > 600_000
    played, status = _load(tmp_path / "cp.db", "t1", "dlq_sweep")
    assert status == "complete" and played.value(decision_inputs.SOURCE_ROWS, "rows") == rows
    # one row over the cap: the read keeps its hash only
    reads = decision_inputs.Reads()
    reads.note(decision_inputs.SOURCE_ROWS, "rows", [*rows, {"job_id": "big", "pad": "y" * 5000}])
    out = _store_reads(tmp_path / "cp.db", "t2", "dlq_sweep", reads, kit.NOW + 1)
    assert out["hash_only"] == 1
    assert "over the snapshot cap" in _load(tmp_path / "cp.db", "t2", "dlq_sweep")[1]


def test_a_changed_or_inserted_row_stores_a_few_chunks_not_every_hash_again(tmp_path):
    rows = _rows(5000, size=200)
    first = decision_inputs.Reads()
    first.note(decision_inputs.SOURCE_ROWS, "rows", rows)
    cold = _store_reads(tmp_path / "cp.db", "t1", "disposition", first, kit.NOW)
    assert cold["hash_only"] == 0 and cold["new_blobs"] > 5000  # every row, the chunks, the top manifest
    moved = [{"job_id": "000000-new", "state": "queued", "pad": "n"}, *[dict(r) for r in rows]]
    moved[2500]["state"] = "merged"
    second = decision_inputs.Reads()
    second.note(decision_inputs.SOURCE_ROWS, "rows", moved)
    steady = _store_reads(tmp_path / "cp.db", "t2", "disposition", second, kit.NOW + 240)
    # two new rows, the chunk each sits in on each level of the tree (content-defined: the insertion shifts
    # nothing else), the top manifest
    assert steady["hash_only"] == 0 and steady["new_blobs"] <= 12, steady
    assert steady["new_blob_bytes"] < cold["new_blob_bytes"] / 20, (steady, cold["new_blob_bytes"])
    played, status = _load(tmp_path / "cp.db", "t2", "disposition")
    assert status == "complete" and played.value(decision_inputs.SOURCE_ROWS, "rows") == moved
    assert _load(tmp_path / "cp.db", "t1", "disposition")[0].value(decision_inputs.SOURCE_ROWS, "rows") == rows


def test_a_cold_store_over_the_tick_budget_converges(tmp_path, monkeypatch):
    """The blobs that fit stay: the first ticks keep the hash only, a later one is complete."""
    monkeypatch.setenv(decision_inputs.MAX_TICK_BYTES_ENV, "60000")
    rows = [{"job_id": f"{k:05d}", "pad": os.urandom(150).hex()} for k in range(1000)]  # ~300 kB incompressible
    statuses = []
    for n in range(8):
        reads = decision_inputs.Reads()
        reads.note(decision_inputs.SOURCE_ROWS, "rows", rows)
        _store_reads(tmp_path / "cp.db", f"t{n}", "dlq_sweep", reads, kit.NOW + 240 * n)
        statuses.append(_load(tmp_path / "cp.db", f"t{n}", "dlq_sweep")[1])
    assert statuses[0] != "complete" and statuses[-1] == "complete", statuses


def test_an_unchanged_row_is_not_rewritten_every_tick_and_a_referenced_blob_survives_the_prune(tmp_path):
    rows = _rows(10)
    path = tmp_path / "cp.db"

    def tick(tick_id, now):
        async def go():
            async with runner.sqlite_connection(str(path)) as conn:
                await decision_log.ensure_schema(conn)
                reads = decision_inputs.Reads()
                reads.note(decision_inputs.SOURCE_ROWS, "rows", rows)
                await decision_log.record_tick(
                    conn,
                    "dlq_sweep",
                    [],
                    [{"job_id": "j", "rule": "r", "action": "a"}],
                    now=now,
                    tick_id=tick_id,
                    inputs=reads,
                )

        asyncio.run(go())

    def ats():
        conn = sqlite3.connect(path)
        try:
            return {at for (at,) in conn.execute("SELECT at FROM decision_log_blobs")}
        finally:
            conn.close()

    start = 1_000_000.0
    tick("a", start)
    tick("b", start + 240)  # inside the refresh window: nothing rewritten
    assert ats() == {start}
    late = start + decision_inputs.BLOB_REFRESH_S + 60
    tick("c", late)  # past it: refreshed once
    assert ats() == {late}

    async def prune():
        async with runner.sqlite_connection(str(path)) as conn:
            # keep only tick "c": the blobs it references are kept, whatever their age relative to the cutoff
            return await decision_log.prune(conn, late + 3600 - 1, keep_s=3600.0, rows_cap=0)

    asyncio.run(prune())
    reads, status = _load(path, "c", "dlq_sweep")
    assert status == "complete" and reads.value(decision_inputs.SOURCE_ROWS, "rows") == rows
    assert _load(path, "a", "dlq_sweep")[1] == "none"


def test_the_loops_of_one_tick_share_the_rows_they_noted(tmp_path):
    """Six loops note the same rows in one tick: stored once, every loop's snapshot complete."""
    rows = _rows(300)
    path = tmp_path / "cp.db"

    async def go():
        async with runner.sqlite_connection(str(path)) as conn:
            await decision_log.ensure_schema(conn)
            for loop in sorted(decision_inputs.ROW_INPUT_LOOPS):
                reads = decision_inputs.Reads()
                reads.note(decision_inputs.SOURCE_ROWS, "rows", rows)
                await decision_log.record_tick(
                    conn, loop, [], [{"job_id": "j", "rule": "r", "action": "a"}], now=kit.NOW, inputs=reads
                )

    asyncio.run(go())
    conn = sqlite3.connect(path)
    try:
        blobs = conn.execute("SELECT count(*) FROM decision_log_blobs").fetchone()[0]
        ticks = conn.execute("SELECT tick_id, loop FROM decision_log").fetchall()
        for tick_id, loop in ticks:
            assert decision_inputs.load(conn, tick_id, loop)[1] == "complete"
    finally:
        conn.close()
    assert len(ticks) == len(decision_inputs.ROW_INPUT_LOOPS)
    assert blobs < 300 + 60  # the rows, their chunk tree and one top manifest, once


def _texty_rows(n):
    rng = random.Random(5)
    words = [f"{rng.getrandbits(40):x}" for _ in range(500)]
    return [
        {
            "job_id": f"j{k:04d}",
            "branch_head": f"{rng.getrandbits(160):040x}",
            "text": " ".join(rng.choices(words, k=300)),
        }
        for k in range(n)
    ]


def test_a_changed_row_is_a_patch_against_its_last_full_version_and_keeps_its_base(tmp_path):
    """Production: ~900 of 17 600 lifecycle rows change a tick, most in ``branch_head`` alone. A changed row is
    stored as the keys that changed against its last full version, and a tick that references the patch keeps
    the base alive through the prune."""
    path = tmp_path / "cp.db"
    rows = _texty_rows(40)

    def tick(tick_id, now, listing):
        async def go():
            async with runner.sqlite_connection(str(path)) as conn:
                await decision_log.ensure_schema(conn)
                reads = decision_inputs.Reads()
                reads.note(decision_inputs.SOURCE_ROWS, "rows", listing)
                out = await decision_inputs.store(conn, tick_id, "dlq_sweep", reads, now=now)
                await conn.execute(
                    "INSERT INTO decision_log (tick_id, at, loop, seq, job_id, rule, action, tier, entry_json)"
                    " VALUES (?, ?, 'dlq_sweep', 0, 'j', 'r', 'a', 'automatic', '{}')",
                    (tick_id, now),
                )
                await conn.commit()
                return out

        return asyncio.run(go())

    start = 2_000_000.0
    tick("a", start, rows)
    moved = [dict(r) for r in rows]
    moved[7]["branch_head"] = "f" * 40
    out = tick("b", start + 240, moved)
    assert out["patches"] == 1 and out["new_blobs"] <= 3, out  # the patch and the manifest
    late = start + decision_inputs.BLOB_REFRESH_S + 60
    tick("c", late, moved)  # references the patch again, past the refresh window: the base is refreshed too

    async def prune():
        async with runner.sqlite_connection(str(path)) as conn:
            return await decision_log.prune(conn, late + 3600 - 1, keep_s=3600.0, rows_cap=0)

    asyncio.run(prune())
    reads, status = _load(path, "c", "dlq_sweep")
    assert status == "complete" and reads.value(decision_inputs.SOURCE_ROWS, "rows") == moved
    conn = sqlite3.connect(path)
    try:
        assert conn.execute("SELECT count(*) FROM decision_log_blob_bases").fetchone()[0] == 1
    finally:
        conn.close()


def test_a_memo_failure_after_the_commit_does_not_lose_the_tick_id(tmp_path, monkeypatch):
    def boom(*_a, **_k):
        raise RuntimeError("memo broke")

    monkeypatch.setattr(decision_inputs, "remember", boom)

    async def go():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await decision_log.ensure_schema(conn)
            reads = decision_inputs.Reads()
            reads.note(decision_inputs.SOURCE_ROWS, "rows", _rows(3))
            return await decision_log.record_tick(
                conn,
                "dlq_sweep",
                [],
                [{"job_id": "j", "rule": "r", "action": "a"}],
                now=kit.NOW,
                tick_id="t1",
                inputs=reads,
            )

    assert asyncio.run(go()) == "t1"
    assert _load(tmp_path / "cp.db", "t1", "dlq_sweep")[1] == "complete"
