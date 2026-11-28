"""Every decided action has an executor or a documented reason not to (2026-11-11 action audit).

The audit found decisions recorded every tick that nothing could ever execute:
disposition ``deploy`` (1287/24 h over 266 merged rows), placer ``offer`` for
jobs any worker may pull (4030/24 h, all refused by the handler), placer
``withhold`` counted as a refusal, and a pool manager with no executor at all
whose ``reoffer`` named a host with no heartbeat (237/24 h, every one a live
seat review). These tests pin the fixes and the guard that keeps the class
from recurring.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from hive.cp import action_coverage, live_executor, live_pool, live_registry, pool, runner
from hive.cp.pool import ClaimedJob, HostLoad, HostRecord, PoolConfig, PoolManager

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "cp_decision_keys_20261111.json"
T0 = 1_794_400_000.0

#: Pairs production recorded before this branch that no decide can emit any more,
#: each with the test that proves it.
RETIRED = {
    ("disposition", "deploy"): "test_a_merged_superseded_row_records_no_deploy",
    ("disposition", "submit_review"): "test_a_reviewer_owned_answer_is_not_recorded_by_disposition",
}


# --------------------------------------------------------------------------
# the guard
# --------------------------------------------------------------------------


def test_no_loop_decides_an_action_nothing_executes():
    emitted = action_coverage.emitted_actions()
    assert set(emitted) == set(action_coverage.SOURCES)
    assert action_coverage.gaps(emitted) == []


def test_the_known_gaps_list_only_shrinks():
    """A listed gap that is handled now (or never emitted) must leave the list."""
    assert action_coverage.closed_known_gaps() == []


def test_every_pair_production_ever_recorded_is_classified():
    pairs = json.loads(FIXTURE.read_text())["pairs"]
    assert len(pairs) == 59
    unclassified = [
        (p["loop"], p["action"])
        for p in pairs
        if action_coverage.classify(p["loop"], p["action"]) == "gap" and (p["loop"], p["action"]) not in RETIRED
    ]
    assert unclassified == []


def test_the_scan_sees_the_decisions_production_records():
    """The static scan is not blind: every executable pair seen in production is found."""
    emitted = action_coverage.emitted_actions()
    pairs = json.loads(FIXTURE.read_text())["pairs"]
    missed = [
        (p["loop"], p["action"])
        for p in pairs
        if p["loop"] in action_coverage.SOURCES
        and action_coverage.classify(p["loop"], p["action"]) in ("handler", "known_gap")
        and p["action"] not in emitted[p["loop"]]
    ]
    assert missed == []


def test_a_new_literal_action_without_a_handler_is_a_gap(monkeypatch):
    emitted = action_coverage.emitted_actions(["placer"])
    emitted["placer"].add("teleport_job")
    assert ("placer", "teleport_job") in action_coverage.gaps(emitted)


def test_the_scanner_reads_dict_keyword_and_positional_sites():
    import ast

    tree = ast.parse(
        "def f(x):\n"
        "    a = {'action': 'one', 'rule': 'r'}\n"
        "    b = {'action': 'two' if x else ACT}\n"
        "    g(action='three')\n"
        "    _decision(None, 'rule', 'four', 'automatic', {})\n"
        "    parser.add_argument('--x', action='append')\n"
        "    c = {'action': x}\n"
    )
    found, dynamic = action_coverage._scan_tree(tree, {"ACT": "five"}, {"_decision": 2})
    assert found == {"one", "two", "three", "four", "five"}
    assert dynamic == 1


def test_the_cli_exits_zero_when_clean_and_one_on_a_gap(monkeypatch, capsys):
    """Review 2026-11-11 (muse) said main() returns None; it returns the exit code."""
    assert action_coverage.main([]) == 0
    real = action_coverage.emitted_actions

    def with_gap(loops=None):
        table = real(loops)
        table["placer"] = set(table["placer"]) | {"teleport_job"}
        return table

    monkeypatch.setattr(action_coverage, "emitted_actions", with_gap)
    assert action_coverage.main([]) == 1
    assert "GAP: placer/teleport_job" in capsys.readouterr().err


def test_only_engine_enum_members_name_a_disposition_pair():
    import ast

    assert action_coverage._enum_member(ast.parse("Action.WAIT", mode="eval").body, "Action")
    assert not action_coverage._enum_member(ast.parse("Other.WAIT", mode="eval").body, "Action")
    assert not action_coverage._enum_member(ast.parse("self.x.WAIT", mode="eval").body, "Action")


def test_enum_actions_resolve_to_their_recorded_value():
    """Review 2026-11-11 (muse, high): a (str, Enum) member is not its value under str()."""
    import ast
    import enum

    class Mixed(str, enum.Enum):  # noqa: UP042 - the mixin is the case under test
        GO = "go_mixed"

    class Plain(enum.Enum):
        GO = "go_plain"

    class Strict(enum.StrEnum):
        GO = "go_strict"

    namespace = {"Mixed": Mixed, "Plain": Plain, "Strict": Strict}
    for text, expected in (
        ("Mixed.GO", "go_mixed"),
        ("Mixed.GO.value", "go_mixed"),
        ("Plain.GO", "go_plain"),
        ("Plain.GO.value", "go_plain"),
        ("Strict.GO", "go_strict"),
    ):
        tree = ast.parse(f"x = {{'action': {text}}}")
        assert action_coverage._scan_tree(tree, namespace, {}) == ({expected}, 0), text


def test_store_audit_reads_decision_keys(tmp_path):
    import sqlite3

    path = tmp_path / "cp.db"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE decision_keys (key TEXT, loop TEXT, action TEXT, count INTEGER)")
    conn.executemany(
        "INSERT INTO decision_keys VALUES (?, ?, ?, ?)",
        [("a", "placer", "withhold", 3), ("b", "placer", "teleport_job", 2), ("c", "disposition", "wait", 9)],
    )
    conn.commit()
    conn.close()
    assert action_coverage.store_gaps(str(path)) == [("placer", "teleport_job", 2)]


@pytest.mark.parametrize(
    ("loop", "action"),
    [
        ("placer", "withhold"),
        # set_slot_target left this list on 2026-11-11 (DOCTOR-RETIREMENT row 25): it has an executor now
        ("pool_manager", "quarantine"),
        ("pool_manager", "set_target_workers"),
        ("pool_manager", "hold_authoring"),
        ("reviewer", "ask_human"),
    ],
)
def test_the_executor_counts_documented_non_actions_as_observations(loop, action):
    entry = {"action": action, "job_id": None}
    assert live_executor.is_observation(entry, f"action_not_allowed:{action}", loop=loop)


def test_the_executor_still_refuses_a_real_action_off_the_allow_list():
    entry = {"action": "reoffer", "job_id": "j1"}
    assert not live_executor.is_observation(entry, "action_not_allowed:reoffer", loop="pool_manager")


# --------------------------------------------------------------------------
# item 1: disposition no longer records another loop's deploy
# --------------------------------------------------------------------------


def test_a_merged_superseded_row_records_no_deploy():
    row = {
        "job_id": "m1",
        "state": "merged",
        "entered_at": 1,
        "repo": "graeae-hive",
        "status": "done",
        "head_merged_into_target": True,
    }
    assert runner.triage_class(dict(row)) == "superseded_by_merged"
    decisions, _ = asyncio.run(runner.decide_disposition(None, [row], now=T0))
    assert [d for d in decisions if d["action"] == "deploy"] == []


def _answer(owner, action, tier="AUTO"):
    engine = runner._disposition()
    return engine.Disposition(
        "j", getattr(engine.Loop, owner), getattr(engine.Action, action), getattr(engine.Tier, tier), "x", 0, "r"
    )


def test_a_reviewer_owned_answer_is_not_recorded_by_disposition():
    engine = runner._disposition()
    assert runner.handed_to_another_loop(engine, _answer("REVIEWER", "SUBMIT_REVIEW"))
    assert runner.handed_to_another_loop(engine, _answer("DEPLOYER", "DEPLOY"))
    assert runner.handed_to_another_loop(engine, _answer("MERGE_TRAIN", "MERGE"))


def test_the_disposition_loop_keeps_what_it_can_execute_and_its_questions():
    engine = runner._disposition()
    own = _answer("DISPOSITION", "CLOSE_WITH_EVIDENCE")
    worker = _answer("WORKER", "REQUEUE_ELSEWHERE")
    ask = _answer("HUMAN", "ASK_HUMAN", "APPROVAL")
    verify = _answer("VERIFIER", "SUBMIT_VERIFICATION")
    wait = _answer("DEPLOYER", "WAIT")
    for disposition in (own, worker, ask, verify, wait):
        assert not runner.handed_to_another_loop(engine, disposition), disposition


def test_a_delivering_row_proven_merged_still_closes_with_evidence():
    row = {
        "job_id": "d1",
        "state": "awaiting_review",
        "entered_at": T0 - 60,
        "repo": "graeae-hive",
        "status": "needs-review",
        "target_branch": "deploy/integrate-20261017",
        "head_sha": "a" * 40,
        "head_branch": "hv/x",
        "head_merged_into_target": True,
    }
    decisions, _ = asyncio.run(runner.decide_disposition(None, [row], now=T0))
    assert [d["action"] for d in decisions if d["job_id"] == "d1"] == ["close_with_evidence"]


# --------------------------------------------------------------------------
# item 2: the placer withholds what any worker may pull
# --------------------------------------------------------------------------


def test_withhold_is_a_documented_non_action_never_on_an_allow_list():
    assert action_coverage.classify("placer", "withhold") == "non_action"
    assert live_registry.handler_for("placer", "withhold") is None


# --------------------------------------------------------------------------
# item 3: the pool manager's executor
# --------------------------------------------------------------------------


def _host(name, *, hb):
    return HostRecord(host=name, cpu_cores=16, ram_gb=64, classes=("general",), last_heartbeat=hb, load=HostLoad())


def test_a_host_that_never_heartbeat_is_unknown_not_lost():
    studio = _host("studio", hb=0.0)
    assert not pool.heartbeat_lost(studio, T0, 180)
    assert pool.slot_target(studio, PoolConfig(), T0) == (0, "no_heartbeat")
    manager = PoolManager(PoolConfig(mode="live"), clock=lambda: T0)
    decisions = manager.act(T0, hosts=[studio], claimed=[ClaimedJob("seat-review", "studio", started_at=T0 - 60)])
    assert [d for d in decisions if d.action == "reoffer"] == []


def test_an_unreadable_heartbeat_is_unknown_and_a_numeric_string_is_read():
    """Review 2026-11-11 (muse): the staleness check used the raw value after coercing it once."""
    assert not pool.heartbeat_lost(_host("x", hb="garbage"), T0, 180)
    assert pool.heartbeat_lost(_host("x", hb=str(T0 - 600)), T0, 180)
    assert not pool.heartbeat_lost(_host("x", hb=str(T0 - 5)), T0, 180)


def test_a_known_heartbeat_gone_stale_still_reoffers():
    gone = _host("hydra", hb=T0 - 600)
    manager = PoolManager(PoolConfig(mode="live"), clock=lambda: T0)
    decisions = manager.act(T0, hosts=[gone], claimed=[ClaimedJob("j1", "hydra", started_at=T0 - 900)])
    reoffers = [d for d in decisions if d.action == "reoffer"]
    assert [(d.job_id, d.rule, d.inputs["last_heartbeat"]) for d in reoffers] == [("j1", "heartbeat_lost", T0 - 600)]


class FakeClient:
    def __init__(self):
        self.calls = []

    def requeue(self, job_id, reason, **kwargs):
        self.calls.append((job_id, reason, kwargs))
        return {"ok": [job_id]}


def _entry(**inputs):
    base = {"host": "hydra", "last_heartbeat": T0 - 600}
    base.update(inputs)
    return {"job_id": "j1", "rule": "heartbeat_lost", "action": "reoffer", "tier": "automatic", "inputs": base}


def test_the_reoffer_handler_requeues_a_lost_claim_off_its_host():
    client = FakeClient()
    out = live_pool.reoffer(client, _entry(), {"job_id": "j1", "status": "running", "claimed_host": "hydra"})
    assert out == {"ok": ["j1"]}
    ((job_id, _reason, kwargs),) = client.calls
    assert job_id == "j1" and kwargs["failed_hosts"] == ["hydra"]
    assert kwargs["override_max_retries"] is True and "hydra" in kwargs["override_reason"]


@pytest.mark.parametrize(
    ("entry", "row", "reason"),
    [
        ({**_entry(), "job_id": ""}, {"status": "running"}, "no_job_id"),
        (_entry(host=""), {"status": "running"}, "no_host"),
        (_entry(last_heartbeat=0.0), {"status": "running"}, "heartbeat_unknown"),
        (_entry(), {"status": "queued"}, "not_claimed:queued"),
        (_entry(), {}, "not_claimed:unknown"),
        (_entry(), {"status": "running", "claimed_host": "argos"}, "row_moved"),
        (_entry(), {"status": "running", "repo": "riskyeats"}, "lane_b_excluded"),
    ],
)
def test_the_reoffer_handler_refuses_what_it_cannot_prove(entry, row, reason):
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as refused:
        live_pool.reoffer(client, entry, row)
    assert str(refused.value) == reason
    assert client.calls == []


def test_the_pool_loop_has_an_executor_and_it_is_inert_until_allow_listed(monkeypatch):
    assert live_registry.handler_for("pool_manager", "reoffer") is live_pool.reoffer
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_POOL_MANAGER", raising=False)
    entry = {**_entry(), "tier": "automatic"}
    reason = live_executor.blocking_reason(
        entry, loop="pool_manager", calls=set(), executed=set(), budget=10, used=0, row={"status": "running"}
    )
    assert reason == "action_not_allowed:reoffer"
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_POOL_MANAGER", "reoffer")
    reason = live_executor.blocking_reason(
        entry, loop="pool_manager", calls=set(), executed=set(), budget=10, used=0, row={"status": "running"}
    )
    assert reason == ""


# --------------------------------------------------------------------------
# item 4: author_gap reads lifecycle rows as what they are
# --------------------------------------------------------------------------


def test_lifecycle_rows_are_not_malformed_author_gap_candidates():
    from hive.cp import author_gap

    lifecycle = [{"job_id": "l1", "state": "awaiting_review"}, {"job_id": "l2", "state": "merged"}]
    listing = [{"id": "b1", "status": "needs-review", "kind": "build:zeroclaw", "repo": "graeae-hive"}]
    queue = author_gap._candidates(lifecycle, listing)
    assert [r.get("id") for r in queue] == ["b1"]
    # a row with neither id is still flagged (kept, so the decide can say so)
    assert [r for r in author_gap._candidates([{"state": "x"}], []) if not r.get("id")] == [{"state": "x"}]


class _AncestryPort:
    def __init__(self, answer):
        self.answer, self.calls = answer, []

    def is_ancestor(self, repo, ancestor, descendant):
        self.calls.append((repo, ancestor, descendant))
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


@pytest.fixture
def no_mirror(monkeypatch):
    from hive.core import doctor_core
    from hive.cp import author_gap, live_mergetrain

    monkeypatch.setattr(doctor_core, "author_gap_descends", lambda row, old, new: None)
    author_gap._PORT_DESCENT.clear()
    yield author_gap
    live_mergetrain.set_port(None)
    author_gap._PORT_DESCENT.clear()


def test_author_gap_proves_descent_through_the_merge_port_when_no_mirror(no_mirror):
    from hive.cp import live_mergetrain

    port = _AncestryPort(True)
    live_mergetrain.set_port(port)
    row = {"id": "01a1c4ac", "repo": "graeae-hive"}
    assert no_mirror._descends(row, "6cb32ef57fee", "40981b669806") is True
    assert no_mirror._descends(row, "6cb32ef57fee", "40981b669806") is True
    assert port.calls == [("graeae-hive", "6cb32ef57fee", "40981b669806")]  # a proof is cached


@pytest.mark.parametrize(("answer", "expected"), [(False, False), (RuntimeError("ssh down"), None)])
def test_author_gap_never_reads_a_failed_or_negative_proof_as_descent(no_mirror, answer, expected):
    from hive.cp import live_mergetrain

    live_mergetrain.set_port(_AncestryPort(answer))
    assert no_mirror._descends({"repo": "graeae-hive"}, "a" * 12, "b" * 12) is expected
    assert no_mirror._descends({"repo": ""}, "a" * 12, "b" * 12) is None


def test_the_author_gap_runner_is_wired_to_the_port_backed_probe(monkeypatch):
    from hive.cp import author_gap
    from hive.workers import doctor_author_gap as gap

    captured = {}

    class Runner:
        def __init__(self, **kwargs):
            captured.update(kwargs)

        def release_finished(self):
            return None

    monkeypatch.setattr(gap, "ENABLED", True)
    monkeypatch.setattr(gap, "Runner", Runner)
    author_gap.wire(now=T0, dry_run=True)
    assert captured["descends"] is author_gap._descends
