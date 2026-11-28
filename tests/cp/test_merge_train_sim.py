import pytest

from hive.cp.merge_train_sim import (
    Candidate,
    Diff,
    Params,
    RepoConfig,
    compare,
    run_proposed,
)


@pytest.mark.parametrize("name", ["logjam1", "logjam2", "logjam3", "logjam5"])
def test_throughput_improves_on_every_replayed_logjam(name):
    before, after = compare(name)
    assert after.merged > before.merged, (name, before.summary(), after.summary())
    assert after.merges_per_hour > before.merges_per_hour


@pytest.mark.parametrize("name", ["logjam1", "logjam2", "logjam3", "logjam5"])
def test_nothing_is_stuck_silently_after(name):
    _, after = compare(name)
    assert after.stuck_silent == 0
    for c in after.candidates:
        assert c.merged_at is not None or c.owner_question, c.id


def test_logjam1_target_mismatch_rows_are_retargeted_and_unconfigured_repo_gets_a_question():
    before, after = compare("logjam1")
    assert before.stuck_silent == 9  # the measured 5+1+2+1 frozen rows
    retargeted = [c for c in after.candidates if c.rebases and c.repo != "fleet-ops"]
    assert len(retargeted) == 8
    assert all(c.merged_at is not None for c in retargeted)
    fo = next(c for c in after.candidates if c.repo == "fleet-ops")
    assert fo.merged_at is None and "no merge target configured" in fo.owner_question


def test_logjam2_base_suite_cache_and_batching_cut_suite_runs():
    before, after = compare("logjam2")
    assert after.base_suite_runs < before.base_suite_runs / 5
    assert after.suite_runs < before.suite_runs / 2
    assert after.mean_time_to_merge_min < before.mean_time_to_merge_min / 2


def test_logjam2_doc_only_diff_skips_suite_entirely():
    repos = {"r": RepoConfig(target="main")}
    cands = [Candidate("d", "r", "main", diff=Diff.DOC_ONLY, suite_min=30, p_request_changes=0.0)]
    res = run_proposed(cands, repos, 600, Params())
    assert res.suite_runs == 1  # base suite only (first time for this tip)
    assert res.merged == 1


def test_logjam3_convergence_rule_bounds_rounds_and_creates_no_siblings():
    before, after = compare("logjam3")
    assert before.siblings_created > 15
    assert after.siblings_created == 0
    assert max(c.rounds for c in after.candidates) <= Params().max_review_rounds
    # low/medium findings at the cap merge with a follow-up; high ones become a named question
    high = [c for c in after.candidates if c.worst_severity == "high" and c.merged_at is None]
    for c in high:
        assert "merge anyway, split, or close?" in c.owner_question
    assert after.stuck_with_owner == len(high)


def test_logjam5_rebase_replaces_redo_from_scratch():
    before, after = compare("logjam5")
    assert before.redos > 0 and after.redos == 0
    assert after.rebases > 0
    assert after.merged == 8 and before.merged < 8


def test_batch_keeps_conflicting_candidates_apart():
    repos = {"r": RepoConfig(target="main")}
    shared = frozenset({"a.py"})
    cands = [Candidate(f"c{i}", "r", "main", files=shared, suite_min=10, p_request_changes=0.0) for i in range(3)]
    res = run_proposed(cands, repos, 600, Params(batch_size=4))
    # three overlapping candidates cannot share a batch -> three merged-suite runs + one base run
    assert res.suite_runs == 4
    assert res.merged == 3


def test_legacy_matches_measured_order_of_magnitude():
    # sanity: the legacy model yields roughly the observed ~1-2 merges/hour on a busy lane
    before, _ = compare("logjam2")
    assert 0.5 < before.merges_per_hour < 3.0
