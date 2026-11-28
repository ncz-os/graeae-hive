"""Lane-runner rules, each exercised through the fake ports in ``fakes.py``."""

from __future__ import annotations

import math
import sqlite3
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from fakes import FakeClock, FakeForge, FakeVerifier, make_candidates  # noqa: E402

from hive.cp import lifecycle  # noqa: E402
from hive.cp.merge_train import (  # noqa: E402
    MODE_ENV,
    BaseSuiteCache,
    Candidate,
    Lane,
    LaneRunner,
    Mode,
    SqliteBaseSuiteCache,
    mode_from_env,
    record_decisions,
    run_lanes,
)
from hive.cp.merge_train import TestFailure as Failure  # noqa: E402

REPO = "graeae-hive"
TARGET = "main"
LANE = Lane(repo=REPO, target=TARGET, owner="hive-owner")


def _setup(n: int = 10, **verifier_kwargs):
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: make_candidates(REPO, n)})
    verifier = FakeVerifier(**verifier_kwargs)
    runner = LaneRunner(forge, verifier, clock=FakeClock())
    return forge, verifier, runner


# ---------------------------------------------------------------- mode flag


def test_mode_defaults_to_off_and_unknown_values_are_off():
    assert mode_from_env({}) is Mode.OFF
    assert mode_from_env({MODE_ENV: "banana"}) is Mode.OFF
    assert mode_from_env({MODE_ENV: " DRY_RUN "}) is Mode.DRY_RUN
    assert mode_from_env({MODE_ENV: "live"}) is Mode.LIVE


def test_off_mode_touches_nothing():
    forge, verifier, runner = _setup()
    report = runner.run_lane(LANE, Mode.OFF)
    assert report.skipped_reason == "mode off"
    assert forge.calls == [] and verifier.runs == [] and report.decisions == []


def test_run_lanes_reads_the_environment_and_defaults_off():
    forge, verifier, _ = _setup()
    reports = run_lanes([LANE], forge, verifier, env={})
    assert reports[0].skipped_reason == "mode off"
    reports = run_lanes([LANE], forge, verifier, env={MODE_ENV: "dry_run"})
    assert reports[0].would_merge and not forge.pushes


# ------------------------------------------------- (a) base-suite cache


def test_base_suite_runs_once_per_tip_not_once_per_candidate_in_dry_run():
    forge, verifier, runner = _setup(10)
    report = runner.run_lane(LANE, Mode.DRY_RUN)
    assert report.base_suite_runs == 1
    assert len(verifier.full_runs()) == 1 + 3  # base + three batches of 4, 4, 2
    assert sorted(report.would_merge) == sorted(c.id for c in forge.candidates[REPO])


def test_live_merges_seed_the_cache_for_the_new_tip_so_no_second_base_run():
    forge, verifier, runner = _setup(10)
    report = runner.run_lane(LANE, Mode.LIVE)
    assert len(report.merged) == 10
    assert len(forge.pushes) == 3
    assert report.base_suite_runs == 1
    assert report.tip_after == forge.tips[(REPO, TARGET)] != "T0"
    # a second tick on the moved tip still needs no base run
    forge.candidates[REPO] = make_candidates(REPO, 2, base=report.tip_after, prefix="d")
    again = runner.run_lane(LANE, Mode.LIVE)
    assert again.base_suite_runs == 0 and len(again.merged) == 2


def test_cache_entry_expires_after_its_ttl():
    clock = FakeClock()
    cache = BaseSuiteCache(clock, ttl_s=100)
    cache.put(REPO, "T0", {"t::a"})
    assert cache.get(REPO, "T0") == frozenset({"t::a"})
    clock.advance(101)
    assert cache.get(REPO, "T0") is None


def test_sqlite_cache_round_trips_and_expires():
    clock = FakeClock()
    connection = sqlite3.connect(":memory:")
    cache = SqliteBaseSuiteCache(connection, clock, ttl_s=50)
    assert cache.get(REPO, "T0") is None
    cache.put(REPO, "T0", ["t::b", "t::a", "t::a"])
    assert cache.get(REPO, "T0") == frozenset({"t::a", "t::b"})
    assert connection.execute("SELECT count(*) FROM base_suite_cache").fetchone()[0] == 1
    clock.advance(51)
    assert cache.get(REPO, "T0") is None


# ------------------------------------------ (b) disjoint batches and bisect


def test_batches_hold_at_most_four_candidates_with_disjoint_files():
    forge, verifier, runner = _setup(10)
    runner.run_lane(LANE, Mode.DRY_RUN)
    sizes = [len(m) for m in forge.merges()]
    assert sizes == [4, 4, 2]


def test_candidates_touching_the_same_file_never_share_a_batch():
    cands = make_candidates(REPO, 3, files=[["a.py"], ["a.py"], ["a.py"]])
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: cands})
    verifier = FakeVerifier()
    report = LaneRunner(forge, verifier, clock=FakeClock()).run_lane(LANE, Mode.DRY_RUN)
    assert [len(m) for m in forge.merges()] == [1, 1, 1]
    assert len(report.would_merge) == 3


def _bisect_case(culprit_index: int, n: int = 10):
    forge, verifier, runner = _setup(n, culprits={f"hc{culprit_index}": [Failure("tests/test_x.py::test_bad")]})
    report = runner.run_lane(LANE, Mode.LIVE)
    return forge, verifier, report


@pytest.mark.parametrize("culprit_index", [0, 3, 5, 9])
def test_bisect_finds_the_injected_failure_and_merges_everything_else(culprit_index):
    forge, verifier, report = _bisect_case(culprit_index)
    culprit = f"c{culprit_index}"
    assert report.failed == {culprit: ["tests/test_x.py::test_bad"]}
    assert sorted(report.merged) == sorted(f"c{i}" for i in range(10) if i != culprit_index)
    decision = next(d for d in report.decisions if d.job_id == culprit)
    assert decision.action == "review_changes" and decision.rule == "introduced_failure"
    assert culprit not in "".join(sha for _, _, sha, _ in forge.pushes)


def test_bisect_uses_the_minimum_extra_runs_for_one_culprit():
    """A 10-candidate queue costs 1 base run + 3 batch runs when green. One
    culprit adds the bisect of its batch of 4: at most 2*log2(4) runs to
    isolate it plus one run of the survivors together, and never more than
    that bound."""
    _, verifier, report = _bisect_case(0)
    green_cost = 1 + 3
    extra = len(verifier.runs) - green_cost
    bound = 2 * math.ceil(math.log2(4)) + 1
    assert extra == 3  # [c0,c1] fails, [c0] fails alone, [c1,c2,c3] passes and is published
    assert extra <= bound
    assert report.suite_runs == len(verifier.runs)


def test_bisect_with_two_culprits_in_one_batch_isolates_both():
    forge, verifier, runner = _setup(4, culprits={"hc1": [Failure("t::one")], "hc2": [Failure("t::two")]})
    report = runner.run_lane(LANE, Mode.LIVE)
    assert report.failed == {"c1": ["t::one"], "c2": ["t::two"]}
    assert sorted(report.merged) == ["c0", "c3"]
    # every merged candidate passed in the run whose tree was pushed
    pushed = forge.pushes[0][2]
    assert pushed.endswith("hc0+hc3")


def test_failure_only_in_combination_becomes_a_named_question_not_a_merge():
    forge, verifier, runner = _setup(2)

    def interaction(repo, sha, tests):
        if "hc0+hc1" in sha:
            verifier.culprits["hc0"] = [Failure("t::together")]
        else:
            verifier.culprits.pop("hc0", None)

    verifier.on_run = interaction
    report = runner.run_lane(LANE, Mode.LIVE)
    assert report.merged == [] and forge.pushes == []
    assert set(report.questions) == {"c0", "c1"}
    assert "fails when merged with its batch mates" in report.questions["c0"]
    asks = [d for d in report.decisions if d.action == "ask"]
    assert {d.outcome["human"] for d in asks} == {"c0-author", "c1-author"}


# --------------------------------------------------------- (c) fast path


def test_doc_only_diff_runs_only_its_doc_checks_not_the_suite():
    cands = [Candidate("doc", REPO, "review/doc", "hdoc", "T0", frozenset({"docs/API_REFERENCE.md", "README.md"}))]
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: cands})
    verifier = FakeVerifier()
    report = LaneRunner(forge, verifier, clock=FakeClock()).run_lane(LANE, Mode.DRY_RUN)
    assert report.would_merge == ["doc"]
    assert len(verifier.full_runs()) == 1  # the base suite only
    reduced = [r for r in verifier.runs if r[2] is not None]
    assert len(reduced) == 1
    assert reduced[0][2] == ("test_api_contract_20261029.py", "test_audit_doc_links_20261029.py")


def test_test_only_diff_runs_only_the_touched_tests():
    cands = [Candidate("t", REPO, "review/t", "ht", "T0", frozenset({"tests/cp/test_lifecycle.py"}))]
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: cands})
    verifier = FakeVerifier()
    LaneRunner(forge, verifier, clock=FakeClock()).run_lane(LANE, Mode.DRY_RUN)
    reduced = [r for r in verifier.runs if r[2] is not None]
    assert reduced == [(REPO, "merge:T0:ht", ("tests/cp/test_lifecycle.py",))]


def test_a_code_candidate_in_the_batch_forces_the_full_suite():
    cands = [
        Candidate("doc", REPO, "review/doc", "hdoc", "T0", frozenset({"README.md"})),
        Candidate("code", REPO, "review/code", "hcode", "T0", frozenset({"hive/cp/x.py"})),
    ]
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: cands})
    verifier = FakeVerifier()
    LaneRunner(forge, verifier, clock=FakeClock()).run_lane(LANE, Mode.DRY_RUN)
    assert all(r[2] is None for r in verifier.runs)


def test_fast_path_merge_carries_the_base_failures_forward_for_the_new_tip():
    cands = [Candidate("doc", REPO, "review/doc", "hdoc", "T0", frozenset({"README.md"}))]
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: cands})
    verifier = FakeVerifier(base_failures={REPO: {"t::known"}})
    runner = LaneRunner(forge, verifier, clock=FakeClock())
    report = runner.run_lane(LANE, Mode.LIVE)
    assert report.merged == ["doc"]
    assert runner.cache.get(REPO, report.tip_after) == frozenset({"t::known"})


# ------------------------------------------------- (d) environment noise


def test_fixture_error_that_passes_on_retry_is_not_introduced():
    forge, verifier, runner = _setup(1, flaky_once={"tests/test_env.py::test_db"})
    report = runner.run_lane(LANE, Mode.LIVE)
    assert report.merged == ["c0"]
    assert report.env_noise == ["tests/test_env.py::test_db"]
    retry = [r for r in verifier.runs if r[2] == ("tests/test_env.py::test_db",)]
    assert len(retry) == 1  # exactly one retry, of only that id


def test_persistent_error_is_introduced_and_assertion_failures_are_not_retried():
    forge, verifier, runner = _setup(
        2, culprits={"hc0": [Failure("t::setup", "error")], "hc1": [Failure("t::assert", "fail")]}
    )
    report = runner.run_lane(LANE, Mode.LIVE)
    assert report.failed == {"c0": ["t::setup"], "c1": ["t::assert"]}
    assert report.merged == []
    # retries were asked only for error-kind ids, never for the assertion
    retried = [r[2] for r in verifier.runs if r[2] is not None]
    assert all("t::assert" not in tests for tests in retried)


def test_failures_already_on_the_base_are_not_introduced():
    forge, verifier, runner = _setup(
        1, base_failures={REPO: {"t::known_red"}}, culprits={"hc0": [Failure("t::known_red")]}
    )
    report = runner.run_lane(LANE, Mode.LIVE)
    assert report.merged == ["c0"] and report.failed == {}


# --------------------------------------------------- (e) automatic rebase


def test_stale_candidate_is_rebased_by_replaying_its_unique_commits():
    cands = make_candidates(REPO, 1, base="T_old")
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: cands}, unique={"hc0": ["hc0.c1", "hc0.c2"]})
    verifier = FakeVerifier()
    report = LaneRunner(forge, verifier, clock=FakeClock()).run_lane(LANE, Mode.LIVE)
    assert ("cherry_pick", REPO, "T0", ("hc0.c1", "hc0.c2")) in forge.calls
    assert report.rebased == ["c0"] and report.merged == ["c0"]
    rebase = next(d for d in report.decisions if d.action == "rebase")
    assert rebase.outcome["new_head"] == "rebased:T0:hc0.c1+hc0.c2"
    assert forge.merges() == [("rebased:T0:hc0.c1+hc0.c2",)]


def test_stale_candidate_with_nothing_unique_is_skipped_with_a_decision():
    cands = make_candidates(REPO, 1, base="T_old")
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: cands}, unique={"hc0": []})
    report = LaneRunner(forge, FakeVerifier(), clock=FakeClock()).run_lane(LANE, Mode.LIVE)
    assert report.skipped == ["c0"] and report.merged == [] and forge.merges() == []
    assert [d.action for d in report.decisions] == ["skip"]


def test_rebase_conflict_becomes_a_question_to_the_submitter_not_a_redo():
    cands = make_candidates(REPO, 2, base="T_old")
    forge = FakeForge(tips={(REPO, TARGET): "T0"}, candidates={REPO: cands}, cherry_conflicts={"hc1": ["hive/cp/x.py"]})
    report = LaneRunner(forge, FakeVerifier(), clock=FakeClock()).run_lane(LANE, Mode.LIVE)
    assert report.merged == ["c0"]
    assert "hive/cp/x.py" in report.questions["c1"] and "resolve on the branch or close?" in report.questions["c1"]
    ask = next(d for d in report.decisions if d.job_id == "c1")
    assert ask.action == "ask" and ask.tier == "needs_approval" and ask.outcome["human"] == "c1-author"


def test_merge_conflict_of_a_fresh_candidate_is_a_question_and_its_batch_mates_still_merge():
    forge, verifier, runner = _setup(3)
    forge.merge_conflicts["hc1"] = ["conflicting.py"]
    report = runner.run_lane(LANE, Mode.LIVE)
    assert sorted(report.merged) == ["c0", "c2"]
    assert "conflicting.py" in report.questions["c1"]


# ------------------------------------------- (f) lanes, apply, dry_run


def test_apply_false_lane_only_ever_produces_would_merge_even_live():
    forge, verifier, runner = _setup(3)
    report = runner.run_lane(Lane(REPO, TARGET, apply=False), Mode.LIVE)
    assert forge.pushes == [] and report.merged == []
    assert sorted(report.would_merge) == ["c0", "c1", "c2"]
    assert {d.tier for d in report.decisions} == {"needs_approval"}
    assert {d.outcome["reason"] for d in report.decisions} == {"lane apply=false"}


def test_dry_run_writes_decisions_and_never_pushes():
    forge, verifier, runner = _setup(3)
    report = runner.run_lane(LANE, Mode.DRY_RUN)
    assert forge.pushes == [] and forge.tips[(REPO, TARGET)] == "T0"
    assert len(report.decisions) == 3 and {d.action for d in report.decisions} == {"would_merge"}
    assert {d.mode for d in report.decisions} == {"dry_run"}


def test_lanes_run_concurrently_with_one_batch_per_lane_at_a_time():
    repos = ["alpha", "beta"]
    forge = FakeForge(
        tips={(r, TARGET): "T0" for r in repos},
        candidates={r: make_candidates(r, 8, prefix=f"{r[0]}") for r in repos},
    )
    barrier = threading.Barrier(2, timeout=5)
    verifier = FakeVerifier(on_run=lambda repo, sha, tests: barrier.wait())
    runner = LaneRunner(forge, verifier, clock=FakeClock())
    reports = runner.run_lanes([Lane(r, TARGET) for r in repos], Mode.LIVE)
    # both lanes reached every rendezvous, so they ran in parallel; a serial
    # runner would have tripped the barrier timeout
    assert all(len(r.merged) == 8 for r in reports)
    assert verifier.max_active == {"alpha": 1, "beta": 1}
    assert len(forge.pushes) == 4


def test_lane_reports_summarise_counts():
    forge, verifier, runner = _setup(2, culprits={"hc1": [Failure("t::x")]})
    report = runner.run_lane(LANE, Mode.LIVE)
    assert report.summary() == {
        "repo": REPO,
        "target": TARGET,
        "mode": "live",
        "merged": 1,
        "would_merge": 0,
        "failed": 1,
        "questions": 0,
        "rebased": 0,
        "skipped": 0,
        "base_suite_runs": 1,
        "suite_runs": report.suite_runs,
        "decisions": 2,
    }


# ------------------------------------------------------ decision records


def test_decisions_are_written_to_the_lifecycle_decisions_table():
    forge, verifier, runner = _setup(2)
    report = runner.run_lane(LANE, Mode.DRY_RUN)
    connection = sqlite3.connect(":memory:")
    lifecycle.create_schema(connection)
    assert record_decisions(connection, report.decisions) == 2
    rows = connection.execute("SELECT job_id, loop, rule, action, mode FROM decisions ORDER BY job_id").fetchall()
    assert rows == [
        ("c0", "merge_train", "green_batch", "would_merge", "dry_run"),
        ("c1", "merge_train", "green_batch", "would_merge", "dry_run"),
    ]
    # idempotent on the same ids
    assert record_decisions(connection, report.decisions) == 2
    assert connection.execute("SELECT count(*) FROM decisions").fetchone()[0] == 2
