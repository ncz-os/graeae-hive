"""Verify only merge candidates, once per settled head (operator 2026-11-07).

Of the latest 1000 bus jobs 576 were ``verify:build:*``: every new head of a
branch was verified at once, and refresh merges, fix rounds and review
children each push a new head.  The policy keeps the gate (a merge still
needs a green suite at its exact head) and cuts the volume:

1. a head is verified only once its branch has an approving review;
2. a branch is verified only after its head has been still for the debounce;
3. a head that is a CLEAN merge of lane-target history into an already
   verified green head inherits that verification (kill switch);
4. in-flight verifications are capped per repo and per branch;
5. the decision rows carry the counters, and ``simulate`` replays the policy
   over a bus listing.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

from hive.cp import live_verifier, verify_policy

NOW = 1_800_000_000.0
HEAD = "a" * 40
HEAD2 = "b" * 40


class FakeBus:
    hosts_ok = True

    def host_rows(self, *, now=0.0):
        return [{"host": "hydra"}]


def _row(job_id, **facts):
    row = {
        "job_id": job_id,
        "id": job_id,
        "kind": "build:zeroclaw",
        "state": "awaiting_review",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/x-20261107",
        "target_branch": "deploy/integrate-20261017",
        "head_sha": HEAD,
        "ended_at": NOW - 3600,
    }
    row.update(facts)
    return row


def _decide(rows, policy=None, inherited=None, now=NOW):
    policy = policy if policy is not None else verify_policy.VerifyPolicy()
    decisions, _ = live_verifier.decide_verifier(rows, now=now, bus=FakeBus(), policy=policy, inherited=inherited)
    return {d["job_id"]: d for d in decisions}


# ---- 1. approval first ---------------------------------------------------------------


def test_a_head_still_awaiting_its_first_review_is_not_verified():
    out = _decide([_row("b1")])
    assert out["b1"]["action"] == "wait"
    assert out["b1"]["rule"] == verify_policy.RULE_AWAITING_APPROVAL


def test_a_merge_ready_head_is_verified():
    out = _decide([_row("b1", state="merge_ready")])
    assert out["b1"]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION


def test_an_approval_on_an_earlier_head_of_the_branch_makes_the_new_head_a_candidate():
    rows = [
        _row("b0", head_sha=HEAD2, review_verdict="approve", state="stale_approval"),
        _row("b1"),
    ]
    out = _decide(rows)
    assert out["b1"]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION


def test_approval_gate_can_be_switched_off():
    out = _decide([_row("b1")], policy=verify_policy.VerifyPolicy(require_approval=False))
    assert out["b1"]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION


def test_no_policy_keeps_the_legacy_verify_every_head_behaviour():
    decisions, _ = live_verifier.decide_verifier([_row("b1")], now=NOW, bus=FakeBus())
    assert decisions[0]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION


def test_the_kill_switch_restores_legacy_behaviour():
    policy = verify_policy.policy_from_env({"HIVE_CP_VERIFY_POLICY": "off"})
    assert policy.enabled is False
    out = _decide([_row("b1")], policy=policy)
    assert out["b1"]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION


# ---- 2. debounce ---------------------------------------------------------------------


def test_a_head_that_changed_less_than_the_debounce_ago_waits_with_a_retry_time():
    out = _decide([_row("b1", state="merge_ready", ended_at=NOW - 60)])
    assert out["b1"]["action"] == "wait"
    assert out["b1"]["rule"] == verify_policy.RULE_DEBOUNCE
    assert out["b1"]["outcome"]["retry_at"] == pytest.approx(NOW - 60 + verify_policy.DEFAULT_DEBOUNCE_S)


def test_the_debounce_is_per_branch_any_row_of_the_branch_moves_it():
    rows = [
        _row("b1", state="merge_ready", ended_at=NOW - 7200),
        _row("f1", kind="followup:build:zeroclaw", head_sha=HEAD, state="awaiting_review", ended_at=NOW - 30),
    ]
    out = _decide(rows)
    assert out["b1"]["rule"] == verify_policy.RULE_DEBOUNCE


def test_debounce_reads_the_env():
    assert verify_policy.policy_from_env({"HIVE_CP_VERIFY_DEBOUNCE_S": "60"}).debounce_s == 60.0
    assert verify_policy.policy_from_env({"HIVE_CP_VERIFY_DEBOUNCE_S": "junk"}).debounce_s == 1200.0


# ---- 3. inheritance ------------------------------------------------------------------


def test_an_inherited_head_is_not_verified_and_names_its_source():
    out = _decide([_row("b1", state="merge_ready")], inherited={("graeae-hive", HEAD[:12]): HEAD2})
    assert out["b1"]["action"] == "wait"
    assert out["b1"]["rule"] == verify_policy.RULE_INHERITED
    assert out["b1"]["outcome"]["inherited_from"] == HEAD2


def test_inheritance_off_ignores_the_map():
    policy = verify_policy.VerifyPolicy(inherit=False)
    out = _decide([_row("b1", state="merge_ready")], policy=policy, inherited={("graeae-hive", HEAD[:12]): HEAD2})
    assert out["b1"]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION


def _git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


class LocalGit:
    """The verify_policy git callable over a local repository (the SshMergePort answers the same way)."""

    def __init__(self, path):
        self.path = path

    def run_git(self, repo, *args):
        done = subprocess.run(["git", *args], cwd=self.path, capture_output=True, text=True, check=False)
        return done.returncode, done.stdout.strip(), done.stderr.strip()


@pytest.fixture()
def repo(tmp_path: Path):
    _git(tmp_path, "init", "-q", "-b", "main")
    _git(tmp_path, "config", "user.email", "t@example.invalid")
    _git(tmp_path, "config", "user.name", "t")
    (tmp_path / "a.py").write_text("a = 1\n")
    (tmp_path / "shared.py").write_text("s = 1\n")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-q", "-m", "base")
    _git(tmp_path, "checkout", "-q", "-b", "feature")
    (tmp_path / "b.py").write_text("b = 1\n")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-q", "-m", "feature work")
    verified = _git(tmp_path, "rev-parse", "HEAD")
    return tmp_path, verified


def _move_target(path, filename, text):
    _git(path, "checkout", "-q", "main")
    (path / filename).write_text(text)
    _git(path, "add", ".")
    _git(path, "commit", "-q", "-m", f"target touches {filename}")
    tip = _git(path, "rev-parse", "HEAD")
    _git(path, "checkout", "-q", "feature")
    return tip


def test_a_clean_refresh_merge_touching_none_of_the_branch_files_inherits(repo):
    path, verified = repo
    tip = _move_target(path, "a.py", "a = 2\n")
    _git(path, "merge", "-q", "--no-edit", "main")
    head = _git(path, "rev-parse", "HEAD")
    assert verify_policy.inherits_from(LocalGit(path), "r", head, [verified], tip) == verified


def test_a_refresh_merge_whose_target_side_touches_a_branch_file_does_not_inherit(repo):
    path, verified = repo
    # the target edits b.py too (added on both sides would conflict, so the target edits shared.py the branch also edits)
    _git(path, "checkout", "-q", "feature")
    (path / "shared.py").write_text("s = 1\nbranch = 1\n")
    _git(path, "commit", "-qam", "branch edits shared")
    verified = _git(path, "rev-parse", "HEAD")
    tip = _move_target(path, "shared.py", "target = 1\ns = 1\n")
    _git(path, "merge", "-q", "--no-edit", "main")
    head = _git(path, "rev-parse", "HEAD")
    assert verify_policy.inherits_from(LocalGit(path), "r", head, [verified], tip) is None


def test_a_merge_commit_with_hand_edits_does_not_inherit(repo):
    path, verified = repo
    tip = _move_target(path, "a.py", "a = 2\n")
    _git(path, "merge", "-q", "--no-commit", "main")
    (path / "b.py").write_text("b = 99\n")
    _git(path, "add", ".")
    _git(path, "commit", "-q", "--no-edit")
    head = _git(path, "rev-parse", "HEAD")
    assert verify_policy.inherits_from(LocalGit(path), "r", head, [verified], tip) is None


def test_an_ordinary_commit_on_a_verified_head_does_not_inherit(repo):
    path, verified = repo
    (path / "b.py").write_text("b = 2\n")
    _git(path, "commit", "-qam", "fix round")
    head = _git(path, "rev-parse", "HEAD")
    tip = _git(path, "rev-parse", "main")
    assert verify_policy.inherits_from(LocalGit(path), "r", head, [verified], tip) is None


def test_a_merge_of_something_that_is_not_target_history_does_not_inherit(repo):
    path, verified = repo
    _git(path, "checkout", "-q", "-b", "other", "main")
    (path / "c.py").write_text("c = 1\n")
    _git(path, "add", ".")
    _git(path, "commit", "-q", "-m", "unmerged other line")
    _git(path, "checkout", "-q", "feature")
    _git(path, "merge", "-q", "--no-edit", "other")
    head = _git(path, "rev-parse", "HEAD")
    tip = _git(path, "rev-parse", "main")
    assert verify_policy.inherits_from(LocalGit(path), "r", head, [verified], tip) is None


def test_inheritance_for_rows_finds_the_green_prior_head(repo):
    path, verified = repo
    tip = _move_target(path, "a.py", "a = 2\n")
    _git(path, "merge", "-q", "--no-edit", "main")
    head = _git(path, "rev-parse", "HEAD")

    class Port(LocalGit):
        def current(self, repo, target):
            return tip

    green = {"passed": 10, "failed": 0}
    rows = [
        _row(
            "b0", head_sha=verified, verified_head=verified, tests_base=green, tests_head=green, state="stale_approval"
        ),
        _row("b1", head_sha=head, state="merge_ready"),
    ]
    found = verify_policy.inheritance_for_rows(rows, Port(path), now=NOW)
    assert found == {("graeae-hive", head[:12]): verified}


# ---- 4. caps -------------------------------------------------------------------------


def test_one_verification_in_flight_per_branch():
    rows = [
        _row("b0", head_sha=HEAD2, state="merge_ready"),
        # an OPEN verify CHILD is what occupies the branch (a stale fact is not)
        _row("b0-verify", kind="verify:build:zeroclaw", status="claimed", head_sha=HEAD2, state="verifying"),
        _row("b1", state="merge_ready"),
    ]
    out = _decide(rows)
    assert out["b1"]["rule"] == verify_policy.RULE_CAP_BRANCH


def test_the_repo_cap_holds_the_rest_and_merge_ready_goes_first():
    policy = verify_policy.VerifyPolicy(max_inflight_repo=1)
    rows = [
        _row("b1", head_branch="hv/one", head_sha="1" * 40, review_verdict="approve", state="awaiting_review"),
        _row("b2", head_branch="hv/two", head_sha="2" * 40, state="merge_ready"),
    ]
    out = _decide(rows, policy=policy)
    assert out["b2"]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION
    assert out["b1"]["rule"] == verify_policy.RULE_CAP_REPO


# ---- 5. counters ---------------------------------------------------------------------


def test_every_policy_decision_carries_its_counters():
    out = _decide([_row("b1", state="merge_ready")])
    counters = out["b1"]["inputs"]["verify_policy"]
    assert counters["approved"] is True
    assert counters["since_head_change_s"] == pytest.approx(3600)
    assert counters["inflight_repo"] == 0
    assert counters["inflight_branch"] == 0


def test_simulate_counts_avoided_verifications():
    t0 = 1_794_000_000.0

    def job(jid, kind, at, **extra):
        return {
            "id": jid,
            "kind": kind,
            "status": "done",
            "repo": "graeae-hive",
            "head_branch": "hv/x",
            "base_branch": "deploy/integrate-20261017",
            "started_at": at,
            "ended_at": at + 60,
            **extra,
        }

    jobs = [
        # three heads in five minutes, no review yet: legacy verifies all three
        job("v1", "verify:build:zeroclaw", t0, result={"head_sha": "1" * 40}),
        job("v2", "verify:build:zeroclaw", t0 + 120, result={"head_sha": "2" * 40}),
        job("v3", "verify:build:zeroclaw", t0 + 240, result={"head_sha": "3" * 40}),
        # approved at t0+3000; the head stays put: one verification under the policy
        job(
            "r1",
            "review:build:zeroclaw",
            t0 + 2900,
            result={"reviewer": {"model": "m", "verdict": "approve"}, "verdict": "approve"},
        ),
        job("v4", "verify:build:zeroclaw", t0 + 3100, result={"head_sha": "3" * 40}),
    ]
    report = verify_policy.simulate(jobs, verify_policy.VerifyPolicy(), window_end=t0 + 7200)
    assert report["verify_jobs"] == 4
    # head 3 is verified once, after the approval (v4); v3 ran before the head was a candidate
    assert report["policy_verify_jobs"] == 1
    assert report["avoided"] == 3
    assert report["by_reason"]["superseded_before_eligible"] == 2
    assert report["by_reason"]["ran_before_eligible"] == 1


# ---- runner: the inherited head's suite-cache row ----------------------------------------


def _inherit_in_store(tmp_path, monkeypatch, *, mode, source_age_s=60.0, failures="[]"):
    import asyncio

    from hive.cp import runner

    monkeypatch.setattr(
        verify_policy, "inheritance_for_rows", lambda rows, port, now: {("graeae-hive", HEAD[:12]): HEAD2}
    )
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, heartbeat_at, updated_at) "
                "VALUES ('verifier', ?, 0, 0, ?, ?)",
                (mode, NOW, NOW),
            )
            await conn.execute(
                "INSERT INTO base_suite_cache (repo, tip_sha, failures_json, recorded_at) VALUES (?, ?, ?, ?)",
                ("graeae-hive", HEAD2, failures, NOW - source_age_s),
            )
            await conn.commit()
            found = await runner.verifier_inheritance(
                conn, [_row("b1", state="merge_ready")], now=NOW, policy=verify_policy.VerifyPolicy()
            )
            cursor = await conn.execute(
                "SELECT failures_json, recorded_at FROM base_suite_cache WHERE tip_sha = ?", (HEAD,)
            )
            return found, await cursor.fetchall()

    return asyncio.run(work())


def test_live_inheritance_copies_the_source_cache_row_with_its_own_age(tmp_path, monkeypatch):
    found, cached = _inherit_in_store(tmp_path, monkeypatch, mode="live")
    assert found == {("graeae-hive", HEAD[:12]): HEAD2}
    assert [tuple(row) for row in cached] == [("[]", NOW - 60.0)]


def test_dry_run_inheritance_is_recorded_but_writes_nothing(tmp_path, monkeypatch):
    found, cached = _inherit_in_store(tmp_path, monkeypatch, mode="dry_run")
    assert found == {("graeae-hive", HEAD[:12]): HEAD2}
    assert list(cached) == []


def test_no_inheritance_from_a_stale_or_red_source(tmp_path, monkeypatch):
    found, _ = _inherit_in_store(tmp_path, monkeypatch, mode="live", source_age_s=3 * 86400)
    assert found == {}
    red = tmp_path / "red"
    red.mkdir()
    found, _ = _inherit_in_store(red, monkeypatch, mode="live", failures='["regression:+1"]')
    assert found == {}
