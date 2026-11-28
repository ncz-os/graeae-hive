"""Merge train 2026-11-25: the base is provenance; target_mismatch rows get a mechanical outcome.

One fixture per class seen live on 2026-11-25 (97 target_mismatch rows, classified.json):
  * base is an ancestor of the target ................... retarget (existing: snapshot move / [refresh])
  * snapshot-named base whose head carries no unmerged base commit ... own_commits_only move
  * stacked on an unmerged line, inside the hold ......... wait
  * stacked on an unmerged line, past the hold ........... rebase only the own commits (new head, new review)
  * branch gone / base gone .............................. close / the one question (sha unknown)
and the safety rule: a head that carries an unmerged line is never merged, even with a clean merge and green tests.
"""

import asyncio
import sys
from pathlib import Path

import pytest

from hive.cp import live_mergetrain, live_rebase, live_registry, merge_lanes, target_mismatch

sys.path.insert(0, str(Path(__file__).parent))
from test_target_mismatch_20261107 import (  # noqa: E402
    BASE_TIP,
    HEAD,
    NOW,
    TARGET,
    TIP,
    Port,
    _decide,
    _inputs,
    _prepare,
    _row,
)

LANE_ON = merge_lanes.Lane("amd64-kernel-t2", TARGET, (TARGET,), repo_class="kernel", apply=True)
SNAPSHOT = "hv/lane-a-kernel2-int-fix-start-20261123"
OWN_POINT = "c" * 40  # merge-base(base, head) when the head left the base's unmerged commits behind


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    for env in (
        target_mismatch.OWN_COMMITS_ENV,
        target_mismatch.REBASE_ONTO_ENV,
        target_mismatch.SNAPSHOT_BASE_ENV,
        target_mismatch.TARGET_MOVING_ENV,
    ):
        monkeypatch.delenv(env, raising=False)
    target_mismatch.clear_cache()
    yield
    live_mergetrain.set_port(None)
    target_mismatch.clear_cache()


class CleanPort(Port):
    """Merging the target into the head is textually clean (the trap: clean is not enough)."""

    def merge_clean(self, repo, target_sha, head_sha):
        return True


def _classify(row, port, lane=LANE_ON, *, now=NOW, escalate_at=NOW - 1):
    return target_mismatch.classify(row, lane, port, now=now, escalate_at=escalate_at)


def _stacked(**over):
    return _row(target_branch=SNAPSHOT, head_branch="hv/lane-a-child-20261123", **over)


# ---- carries_unmerged -----------------------------------------------------------------------------


def test_carries_is_true_when_the_merge_base_is_not_in_the_target():
    port = Port({TARGET: TIP})
    assert target_mismatch.carries_unmerged(port, "r", BASE_TIP, HEAD, TIP) is True


def test_carries_is_false_when_the_merge_base_is_in_the_target():
    port = Port({TARGET: TIP}, {(OWN_POINT, TIP)}, bases={(BASE_TIP, HEAD): OWN_POINT})
    assert target_mismatch.carries_unmerged(port, "r", BASE_TIP, HEAD, TIP) is False


def test_carries_is_unknown_without_a_merge_base_read():
    class NoMergeBase:
        def is_ancestor(self, *a):
            return False

    assert target_mismatch.carries_unmerged(NoMergeBase(), "r", BASE_TIP, HEAD, TIP) is None
    assert target_mismatch.carries_unmerged(Port({}, down=True), "r", BASE_TIP, HEAD, TIP) is None


# ---- one fixture per live class --------------------------------------------------------------------


def test_class_base_ancestor_of_target_is_retargeted_not_asked():
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP}, {(BASE_TIP, TIP)})
    c = _classify(_stacked(), port)
    assert c["action"] in (target_mismatch.ACT_REBASE, target_mismatch.ACT_RETARGET)
    assert c["action"] != "ask_human"


def test_class_snapshot_whose_head_carries_nothing_unmerged_moves_onto_the_target():
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP}, {(OWN_POINT, TIP)}, bases={(BASE_TIP, HEAD): OWN_POINT})
    c = _classify(_stacked(), port)
    assert (c["rule"], c["action"]) == (target_mismatch.RULE_OWN_COMMITS, target_mismatch.ACT_REBASE)
    assert c["outcome"]["own_commits_base"] == SNAPSHOT and c["outcome"]["own_commits_base_sha"] == BASE_TIP
    assert c["inputs"]["carries_unmerged_line"] is False


def test_class_stacked_inside_the_hold_waits():
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP})
    c = _classify(_stacked(entered_at=NOW - 60), port)
    assert c["action"] == "wait" and c["rule"] == f"{target_mismatch.STACKED_PREFIX}{SNAPSHOT}"
    assert c["outcome"]["carries_unmerged_line"] is True


def test_class_stacked_past_the_hold_rebases_only_its_own_commits():
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP})
    c = _classify(_stacked(entered_at=NOW - target_mismatch.HOLD_MAX_S - 1), port)
    assert (c["rule"], c["action"]) == (target_mismatch.RULE_REBASE_ONTO, target_mismatch.ACT_REBASE_ONTO)
    assert c["outcome"]["upstream_sha"] == BASE_TIP


def test_class_base_gone_with_a_recorded_sha_is_decided_from_the_sha():
    port = Port({TARGET: TIP}, {(OWN_POINT, TIP)}, bases={(BASE_TIP, HEAD): OWN_POINT})
    c = _classify(_stacked(base_sha=BASE_TIP), port)
    assert c["rule"] == target_mismatch.RULE_OWN_COMMITS
    assert c["inputs"]["base_sha_recorded"] == BASE_TIP


def test_class_base_gone_without_a_sha_is_the_one_question():
    c = _classify(_stacked(), Port({TARGET: TIP}))
    assert c["action"] == "ask_human" and "no longer exists" in c["outcome"]["question"]


def test_class_branch_gone_with_its_head_in_the_target_closes():
    c = _classify(_stacked(), Port({TARGET: TIP}, {(HEAD, TIP)}))
    assert c["action"] == "close_superseded_by_proof"


def test_kill_switches_restore_the_old_paths(monkeypatch):
    monkeypatch.setenv(target_mismatch.OWN_COMMITS_ENV, "off")
    monkeypatch.setenv(target_mismatch.REBASE_ONTO_ENV, "off")
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP}, {(OWN_POINT, TIP)}, bases={(BASE_TIP, HEAD): OWN_POINT})
    assert _classify(_stacked(), port)["rule"] != target_mismatch.RULE_OWN_COMMITS
    stacked = Port({TARGET: TIP, SNAPSHOT: BASE_TIP})
    assert _classify(_stacked(entered_at=NOW - target_mismatch.HOLD_MAX_S - 1), stacked)["action"] == "ask_human"


# ---- the safety rule ------------------------------------------------------------------------------------


def test_a_head_carrying_an_unmerged_line_is_never_merged_or_moved_even_when_clean():
    """Negative: clean merge-tree + green suite must not land a carried line under this job's review."""
    port = CleanPort({TARGET: TIP, SNAPSHOT: BASE_TIP, "hv/lane-a-child-20261123": HEAD})
    for entered in (NOW - 60, NOW - target_mismatch.HOLD_MAX_S - 1, NOW - 30 * target_mismatch.HOLD_MAX_S):
        c = _classify(_stacked(entered_at=entered, tests_head="pass", tests_base="pass"), port)
        assert c["action"] not in ("merge", target_mismatch.ACT_REBASE, target_mismatch.ACT_RETARGET), entered
        assert c["action"] in ("wait", target_mismatch.ACT_REBASE_ONTO), entered


def test_the_rebase_handler_refuses_to_move_a_row_that_carries_a_line(monkeypatch):
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP})
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    entry = {
        "job_id": "j1",
        "inputs": {"repo": "amd64-kernel-t2", "apply": True, "head_sha": HEAD, "base_branch": SNAPSHOT},
        "outcome": {"rebase_onto": TARGET, "own_commits_base": SNAPSHOT, "own_commits_base_sha": BASE_TIP},
    }
    row = {"head_sha": HEAD, "target_branch": SNAPSHOT, "repo": "amd64-kernel-t2"}
    with pytest.raises(live_registry.Refused, match="carries_unmerged_line"):
        asyncio.run(live_rebase.rebase_onto_target(object(), entry, row))


def test_the_rebase_handler_moves_an_own_commits_row(monkeypatch):
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP}, {(OWN_POINT, TIP)}, bases={(BASE_TIP, HEAD): OWN_POINT})
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    entry = {
        "job_id": "j1",
        "inputs": {"repo": "amd64-kernel-t2", "apply": True, "head_sha": HEAD, "base_branch": SNAPSHOT},
        "outcome": {"rebase_onto": TARGET, "own_commits_base": SNAPSHOT, "own_commits_base_sha": BASE_TIP},
    }
    row = {"head_sha": HEAD, "target_branch": SNAPSHOT, "repo": "amd64-kernel-t2"}
    out = asyncio.run(live_rebase.rebase_onto_target(object(), entry, row))
    assert out["rebased_onto"] == TARGET and out["previous_base"] == SNAPSHOT


# ---- the rebase-own-commits executor ------------------------------------------------------------------


class Client:
    actor_urn = "urn:test"

    def __init__(self):
        self.jobs = []
        self.closed = []

    def submit_job(self, spec):
        self.jobs.append(spec)
        return {"id": "child-1"}

    def reclassify(self, ids, status, reason, *, fields=None, expected_status=None):
        self.closed.append((tuple(ids), status, reason, fields, expected_status))


def _rebase_entry():
    return {
        "job_id": "j1",
        "inputs": {"repo": "amd64-kernel-t2", "apply": True, "head_sha": HEAD, "head_branch": "hv/child"},
        "outcome": {"rebase_onto": TARGET, "upstream_sha": BASE_TIP, "target": TARGET},
    }


def test_the_executor_submits_a_new_head_job_and_closes_the_stacked_row(monkeypatch):
    port = Port({TARGET: TIP})
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._REBASE_ONTO_SUBMITTED.clear()
    client = Client()
    row = {"head_branch": "hv/child", "head_sha": HEAD, "status": "needs-review", "repo": "amd64-kernel-t2"}
    out = asyncio.run(live_mergetrain.rebase_own_commits(client, _rebase_entry(), row))
    [spec] = client.jobs
    assert spec["head_branch"] == live_mergetrain.rebased_branch_name("hv/child", TIP) != "hv/child"
    assert spec["base_branch"] == TARGET and spec["parent_job_id"] == "j1"
    assert f"git rebase --onto origin/{TARGET} {BASE_TIP}" in spec["description"]
    assert "Never push to or rewrite `hv/child`" in spec["description"]
    # a new job: its head gets its own review; the stacked row's approval is never carried over
    assert "final_verdict" not in spec and "verdict_head" not in spec
    [(ids, status, _reason, fields, expected)] = client.closed
    assert ids == ("j1",) and status == "done" and expected == "needs-review"
    assert fields["closure_evidence"]["kind"] == "rebased_onto_target"
    assert fields["closure_evidence"]["superseded_by_job"] == "child-1"
    assert out["rebase_submitted"] is True and out["child_job_id"] == "child-1"


def test_the_executor_refuses_when_the_target_caught_up(monkeypatch):
    port = Port({TARGET: TIP}, {(BASE_TIP, TIP)})  # the stacked line merged meanwhile
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    client = Client()
    row = {"head_branch": "hv/child", "head_sha": HEAD, "status": "needs-review", "repo": "amd64-kernel-t2"}
    with pytest.raises(live_registry.Refused, match="no_longer_stacked"):
        asyncio.run(live_mergetrain.rebase_own_commits(client, _rebase_entry(), row))
    assert client.jobs == [] and client.closed == []


def test_the_executor_is_registered_and_honours_its_kill_switch(monkeypatch):
    assert live_registry.handler_for(live_mergetrain.LOOP, live_mergetrain.ACT_REBASE_ONTO) is not None
    monkeypatch.setenv(target_mismatch.REBASE_ONTO_ENV, "off")
    with pytest.raises(live_registry.Refused, match="rebase_onto_off"):
        asyncio.run(live_mergetrain.rebase_own_commits(Client(), _rebase_entry(), {}))


# ---- the runner: an unclassified candidate keeps its old decision, never decide_retarget's ask ---------------


def test_a_classifier_failure_emits_nothing_instead_of_unknown_history(tmp_path, monkeypatch):
    live_mergetrain.set_port(Port({TARGET: TIP, SNAPSHOT: BASE_TIP}))

    def boom(*a, **k):
        raise RuntimeError("git timed out")

    monkeypatch.setattr(target_mismatch, "classify_rows", boom)
    path = str(tmp_path / "cp.db")
    _prepare(path, inputs=_inputs(target_branch=SNAPSHOT, head_branch="hv/lane-a-child-20261123"))
    out = [d for d in _decide(path) if d["job_id"] == "j1"]
    assert out == [], "no unknown_history question from decide_retarget"


def test_a_candidate_past_the_git_budget_emits_nothing(tmp_path, monkeypatch):
    live_mergetrain.set_port(Port({TARGET: TIP, SNAPSHOT: BASE_TIP}))
    real = target_mismatch.classify_rows
    monkeypatch.setattr(target_mismatch, "classify_rows", lambda c, p, *, now: real(c, p, now=now, budget=0))
    path = str(tmp_path / "cp.db")
    _prepare(path, inputs=_inputs(target_branch=SNAPSHOT, head_branch="hv/lane-a-child-20261123"))
    out = [d for d in _decide(path) if d["job_id"] == "j1"]
    assert out == []


def test_the_executor_caps_rebases_per_repo_per_hour(monkeypatch):
    port = Port({TARGET: TIP})
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    monkeypatch.setenv(live_mergetrain.REBASE_ONTO_PER_REPO_HOUR_ENV, "2")
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._REBASE_ONTO_SUBMITTED.clear()
    client = Client()
    for n in range(3):
        entry = _rebase_entry()
        entry["job_id"] = f"j{n}"
        row = {"head_branch": f"hv/child-{n}", "head_sha": HEAD, "status": "needs-review", "repo": "amd64-kernel-t2"}
        if n < 2:
            asyncio.run(live_mergetrain.rebase_own_commits(client, entry, row))
        else:
            with pytest.raises(live_registry.Refused, match="rebase_onto_repo_cap"):
                asyncio.run(live_mergetrain.rebase_own_commits(client, entry, row))
    assert len(client.jobs) == 2


def test_a_lane_whose_target_is_about_to_move_holds_instead_of_rebasing(monkeypatch):
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP})
    row = _stacked(entered_at=NOW - target_mismatch.HOLD_MAX_S - 1)
    monkeypatch.setenv(target_mismatch.TARGET_MOVING_ENV, f"{LANE_ON.name}:2030-01-01T00:00Z")
    held = _classify(row, port)
    assert held["action"] == "wait" and held["outcome"]["target_moving"] is True
    monkeypatch.setenv(target_mismatch.TARGET_MOVING_ENV, f"{LANE_ON.name}:2020-01-01T00:00Z")  # expired
    assert _classify(row, port)["action"] == target_mismatch.ACT_REBASE_ONTO
    monkeypatch.setenv(target_mismatch.TARGET_MOVING_ENV, "other-lane:2030-01-01,bad-entry")
    assert _classify(row, port)["action"] == target_mismatch.ACT_REBASE_ONTO


def test_a_diverged_base_is_not_carried_by_a_head_that_never_contained_it(tmp_path):
    """Review finding 2026-11-25 (disproved, pinned): base = C+B, head = C+H, target contains C.

    B is not reachable from the head, so merging the head lands only H (the reviewed change of the job): the row
    may move onto the target. Real git, not a fake port.
    """
    import subprocess

    repo = tmp_path / "r.git"
    env = {
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@t",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@t",
        "PATH": "/usr/bin:/bin",
        "HOME": str(tmp_path),
    }

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True, env=env
        ).stdout.strip()

    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True, env=env)
    git("commit", "-q", "--allow-empty", "-m", "C")
    c = git("rev-parse", "HEAD")
    git("checkout", "-q", "-b", "base")
    git("commit", "-q", "--allow-empty", "-m", "B")
    b = git("rev-parse", "HEAD")
    git("checkout", "-q", "-b", "head", c)
    git("commit", "-q", "--allow-empty", "-m", "H")
    h = git("rev-parse", "HEAD")

    class GitPort:
        def merge_base(self, _repo, left, right):
            return git("merge-base", left, right) or None

        def is_ancestor(self, _repo, ancestor, descendant):
            done = subprocess.run(
                ["git", "-C", str(repo), "merge-base", "--is-ancestor", ancestor, descendant], env=env
            )
            return done.returncode == 0

    assert target_mismatch.carries_unmerged(GitPort(), "r", b, h, c) is False
    assert git("rev-list", f"{c}..{h}").split() == [h], "target..head is exactly the own commit of the job"
    # the stacked case: a head built on top of B carries it
    git("checkout", "-q", "-b", "stacked", b)
    git("commit", "-q", "--allow-empty", "-m", "S")
    s = git("rev-parse", "HEAD")
    assert target_mismatch.carries_unmerged(GitPort(), "r", b, s, c) is True


def test_an_expired_moving_entry_never_masks_an_active_one():
    env = {target_mismatch.TARGET_MOVING_ENV: "amd64-kernel-t2:2020-01-01T00:00Z,amd64-kernel-t2:2030-01-01T00:00Z"}
    until = target_mismatch.target_moving_until("amd64-kernel-t2", "amd64-kernel-t2", env)
    assert until is not None and until > NOW
    env = {target_mismatch.TARGET_MOVING_ENV: "lane-x:2020-01-01T00:00Z,repo-y:2030-01-01T00:00Z"}
    assert target_mismatch.target_moving_until("lane-x", "repo-y", env) > NOW


def test_a_snapshot_pattern_with_a_quantifier_comma_is_kept():
    env = {target_mismatch.SNAPSHOT_SUFFIXES_ENV: r"-snapshot-\d{1,3},-start-\d{8}"}
    patterns = target_mismatch.snapshot_suffixes(env)
    assert patterns == (r"-snapshot-\d{1,3}", r"-start-\d{8}")
    assert target_mismatch.is_snapshot_branch("hv/x-snapshot-12", patterns)


def test_the_rebase_replays_exactly_the_reviewed_range(tmp_path):
    """Review finding 2026-11-25 (disproved, pinned): the reviewed range of a job is base..head.

    With base B and a head B+S+H (S in the head but not in the base), S is in the diff the reviewer approved, so
    `git rebase --onto <target> <base>` replaying S,H lands exactly the reviewed change; nothing below the base
    (the unmerged line the base itself sits on) is replayed. Real git.
    """
    import subprocess

    repo = tmp_path / "w"
    env = {
        "GIT_AUTHOR_NAME": "t",
        "GIT_AUTHOR_EMAIL": "t@t",
        "GIT_COMMITTER_NAME": "t",
        "GIT_COMMITTER_EMAIL": "t@t",
        "PATH": "/usr/bin:/bin",
        "HOME": str(tmp_path),
    }

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True, env=env
        ).stdout.strip()

    subprocess.run(["git", "init", "-q", "-b", "main", str(repo)], check=True, env=env)
    for name in ("T",):
        (repo / name).write_text(name)
        git("add", name)
        git("commit", "-q", "-m", name)
    target = git("rev-parse", "HEAD")
    git("checkout", "-q", "-b", "line")
    for name in ("L1", "B"):  # the unmerged line under the base: L1, then the base tip B
        (repo / name).write_text(name)
        git("add", name)
        git("commit", "-q", "-m", name)
    base = git("rev-parse", "HEAD")
    git("checkout", "-q", "-b", "job")
    for name in ("S", "H"):
        (repo / name).write_text(name)
        git("add", name)
        git("commit", "-q", "-m", name)
    head = git("rev-parse", "HEAD")
    reviewed = git("log", "--format=%s", f"{base}..{head}").split()
    git("checkout", "-q", "-b", "rebased", head)
    git("rebase", "-q", "--onto", target, base)
    landed = git("log", "--format=%s", f"{target}..HEAD").split()
    assert landed == reviewed == ["H", "S"]
    assert not (repo / "L1").exists() and not (repo / "B").exists(), "nothing of the unmerged line is replayed"


def test_the_rebase_handler_refuses_a_row_without_a_base(monkeypatch):
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP}, {(OWN_POINT, TIP)}, bases={(BASE_TIP, HEAD): OWN_POINT})
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    entry = {
        "job_id": "j1",
        "inputs": {"repo": "amd64-kernel-t2", "apply": True, "head_sha": HEAD, "base_branch": SNAPSHOT},
        "outcome": {"rebase_onto": TARGET, "own_commits_base": SNAPSHOT, "own_commits_base_sha": BASE_TIP},
    }
    with pytest.raises(live_registry.Refused, match="own_commits_base_changed"):
        asyncio.run(live_rebase.rebase_onto_target(object(), entry, {"head_sha": HEAD, "repo": "amd64-kernel-t2"}))


def test_a_coalesced_foreign_job_never_closes_the_stacked_row(monkeypatch):
    port = Port({TARGET: TIP})
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._REBASE_ONTO_SUBMITTED.clear()

    class Coalescing(Client):
        def __init__(self, key):
            super().__init__()
            self.key = key

        def submit_job(self, spec):
            self.jobs.append(spec)
            return {"id": "other-job", "coalesced": True, "idempotency_key": self.key or spec["idempotency_key"]}

    row = {"head_branch": "hv/child", "head_sha": HEAD, "status": "needs-review", "repo": "amd64-kernel-t2"}
    foreign = Coalescing("refresh:someone-else")
    asyncio.run(live_mergetrain.rebase_own_commits(foreign, _rebase_entry(), row))
    assert foreign.closed == []
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._REBASE_ONTO_SUBMITTED.clear()
    ours = Coalescing("")
    asyncio.run(live_mergetrain.rebase_own_commits(ours, _rebase_entry(), row))
    assert len(ours.closed) == 1


def test_a_comma_inside_a_character_class_is_kept():
    env = {target_mismatch.SNAPSHOT_SUFFIXES_ENV: r"-snap-[0-9,a-f]+,-start-\d{8}"}
    assert target_mismatch.snapshot_suffixes(env) == (r"-snap-[0-9,a-f]+", r"-start-\d{8}")


def test_a_deleted_snapshot_base_in_the_target_takes_the_executable_own_commits_move(monkeypatch):
    # the snapshot ref is gone; its recorded sha is in the target. The snapshot move would re-read the ref and be
    # refused every tick, so the row takes the own-commits move, whose executor re-proves from the sha alone.
    port = Port({TARGET: TIP}, {(BASE_TIP, TIP)})
    c = _classify(_stacked(base_sha=BASE_TIP), port)
    assert (c["rule"], c["action"]) == (target_mismatch.RULE_OWN_COMMITS, target_mismatch.ACT_REBASE)
    assert "snapshot_base" not in c["outcome"]
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    row = {"head_sha": HEAD, "target_branch": SNAPSHOT, "repo": "amd64-kernel-t2"}
    out = asyncio.run(live_rebase.rebase_onto_target(object(), c, row))
    assert out["rebased_onto"] == TARGET and out["own_commits_base_sha"] == BASE_TIP


def test_the_git_budget_rotates_so_every_row_is_reached():
    """2026-11-25 live: ticks are longer than the cache TTL, so a fixed order classified the same 10 rows forever."""
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP})
    rows = [(_stacked(job_id=f"j{i}", head_sha=f"{i:040d}"), LANE_ON, None) for i in range(7)]
    target_mismatch._ROTATION["start"] = 0
    seen = set()
    for tick in range(4):
        target_mismatch.clear_cache()  # every row's cache has expired between ticks
        seen |= set(target_mismatch.classify_rows(rows, port, now=NOW + tick * 1000, budget=2))
    assert seen == {f"j{i}" for i in range(7)}


def test_the_budget_is_configurable(monkeypatch):
    monkeypatch.setenv(target_mismatch.CHECKS_PER_TICK_ENV, "5")
    assert target_mismatch.checks_per_tick() == 5
    monkeypatch.setenv(target_mismatch.CHECKS_PER_TICK_ENV, "bogus")
    assert target_mismatch.checks_per_tick() == target_mismatch.CHECKS_PER_TICK


def test_the_cursor_resumes_at_the_first_unreached_row_and_cache_hits_cost_nothing():
    port = Port({TARGET: TIP, SNAPSHOT: BASE_TIP})
    rows = [(_stacked(job_id=f"k{i}", head_sha=f"{i + 10:040d}"), LANE_ON, None) for i in range(5)]
    target_mismatch._ROTATION["start"] = 0
    target_mismatch.clear_cache()
    first = target_mismatch.classify_rows(rows, port, now=NOW, budget=2)
    assert set(first) == {"k0", "k1"} and target_mismatch._ROTATION["start"] == 2
    # inside the TTL, k0/k1 replay for free; the budget goes to k2/k3
    second = target_mismatch.classify_rows(rows, port, now=NOW + 1, budget=2)
    assert {"k2", "k3"} <= set(second) and target_mismatch._ROTATION["start"] == 4
    third = target_mismatch.classify_rows(rows, port, now=NOW + 2, budget=2)
    assert set(third) == {f"k{i}" for i in range(5)}  # everything reached: cursor stays
    assert target_mismatch._ROTATION["start"] == 4
