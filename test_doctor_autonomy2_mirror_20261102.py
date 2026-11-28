"""Gap 4 (doctor autonomy round 2): a merged row whose branch was deleted never settled.

Live 2026-11-02, row 01a19886-dc0b (fleet-ops hv/fo-merge-pass-quorum-20261031,
head eaa7b299) was merged into fleet-ops main as ab06dc6 and its branch was
deleted, yet the doctor kept reporting ``stays: 3 commit(s) not in main``. Two
faults, both in the read-only git mirror:

1. Every mirror fetch from the doctor container failed with exit 128 ("Host key
   verification failed"): the hermetic git environment dropped
   ``GIT_SSH_COMMAND``, the one variable the deployment sets so ssh can reach
   the git host. The mirrors only held what an older build had fetched.
2. Even with a working fetch, ``mirror_checkout`` returned at once when the
   mirror already HELD the row's commits, so the TARGET branch was never
   refreshed: a merge made after the first fetch was invisible for ever.

Real git repositories; the ssh transport is a local stand-in script.
"""

from __future__ import annotations

import os
import stat
import subprocess

import pytest

from hive.workers import doctor, doctor_head_match
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

ENV = {
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@example.invalid",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@example.invalid",
}


def git(cwd, *args):
    out = subprocess.run(
        ["git", "-C", str(cwd), *args],
        capture_output=True,
        text=True,
        check=True,
        env={**{k: v for k, v in os.environ.items() if not k.startswith("GIT_")}, **ENV},
    )
    return out.stdout.strip()


def commit(work, name, text, message):
    (work / name).write_text(text)
    git(work, "add", name)
    git(work, "commit", "-q", "-m", message)
    return git(work, "rev-parse", "HEAD")


@pytest.fixture(autouse=True)
def fresh_throttle(monkeypatch):
    doctor_head_match.reset_mirror_throttle()
    monkeypatch.setattr(doctor_head_match, "_fetch_sleep", lambda _s: None)
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)
    yield
    doctor_head_match.reset_mirror_throttle()


@pytest.fixture
def fleet(tmp_path):
    """<base>/fleet-ops.git: main, and a work branch the doctor already fetched once."""
    base = tmp_path / "base"
    base.mkdir()
    work = tmp_path / "work"
    subprocess.run(["git", "init", "-q", "-b", "main", str(work)], check=True)
    commit(work, "a.txt", "a\n", "root")
    git(work, "checkout", "-q", "-b", "hv/fo-merge-pass-quorum-20261031")
    head = commit(work, "q.py", "quorum\n", "feat(merge-pass): require a strong-reviewer quorum")
    git(work, "checkout", "-q", "main")
    bare = base / "fleet-ops.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(work), str(bare)], check=True)
    return {"base": base, "work": work, "bare": bare, "head": head}


def merge_and_delete_branch(fleet):
    """What the orchestrator did on ARGONAS: merge into main, push, delete the branch."""
    work = fleet["work"]
    git(
        work,
        "merge",
        "-q",
        "--no-ff",
        "-m",
        "Merge hv/fo-merge-pass-quorum-20261031",
        "hv/fo-merge-pass-quorum-20261031",
    )
    git(work, "push", "-q", str(fleet["bare"]), "main")
    git(fleet["bare"], "branch", "-D", "hv/fo-merge-pass-quorum-20261031")


def fleet_row(head):
    return {
        "id": "01a19886-dc0b-73d9-adb5-e6b591a5f471",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "project": "fleet-ops",
        "repo": "fleet-ops",
        "head_branch": "hv/fo-merge-pass-quorum-20261031",
        "base_branch": "main",
        "result": {
            "head_sha": head,
            "commits": [head],
            "files_changed": ["q.py"],
            "remote_verified": True,
        },
    }


def fake_ssh(tmp_path):
    """A stand-in for ssh: runs the remote command (git-upload-pack '<path>') locally."""
    script = tmp_path / "fake-ssh"
    script.write_text('#!/bin/sh\nfor last; do :; done\nexec sh -c "$last"\n')
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    return str(script)


def test_the_mirror_fetch_keeps_the_deployments_ssh_command(fleet, tmp_path, monkeypatch):
    """Live: exit 128 'Host key verification failed' on every fetch (GIT_SSH_COMMAND dropped)."""
    monkeypatch.setenv("GIT_SSH_COMMAND", fake_ssh(tmp_path))
    base = "ssh://git-host.invalid" + str(fleet["base"])
    path = doctor_head_match.mirror_checkout(
        "fleet-ops", fleet["head"], None, base=base, cache_root=str(tmp_path / "cache")
    )
    assert path, "the fetch must reach the git host through the deployment's ssh command"
    assert doctor_head_match.has_commit(path, fleet["head"])


def test_the_hermetic_question_env_still_drops_other_git_variables(monkeypatch):
    """Only the ssh TRANSPORT survives; nothing that re-points git or its config does."""
    monkeypatch.setenv("GIT_SSH_COMMAND", "ssh -i /k")
    monkeypatch.setenv("GIT_DIR", "/elsewhere")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", "/evil")
    env = doctor_head_match._fetch_env()
    assert env["GIT_SSH_COMMAND"] == "ssh -i /k"
    assert "GIT_DIR" not in env
    assert env["GIT_CONFIG_GLOBAL"] == os.devnull
    assert "GIT_SSH_COMMAND" not in doctor_head_match._git_env()


def test_a_settle_probe_refreshes_the_target_even_when_the_commits_are_held(fleet, tmp_path, monkeypatch):
    """The live shape: head fetched before the merge, merge made later, branch deleted."""
    monkeypatch.setattr(doctor, "GIT_BASE", str(fleet["base"]))
    monkeypatch.setattr(doctor, "GIT_CACHE_ROOT", str(tmp_path / "cache"))
    probe = doctor.obsolete_mirror_probe()
    row = fleet_row(fleet["head"])
    first = probe(row, fleet["head"])
    assert first and dr.obsolete_verdict(first, row).outcome == dr.OBSOLETE_STAYS
    merge_and_delete_branch(fleet)
    doctor_head_match.reset_mirror_throttle()  # the next interval
    again = probe(row, fleet["head"])
    verdict = dr.obsolete_verdict(again, row)
    assert verdict.outcome == dr.OBSOLETE_MERGED, verdict
    assert verdict.branch_deleted is True


def test_the_settle_sweep_cancels_the_merged_row_with_a_deleted_branch(fleet, tmp_path, monkeypatch):
    monkeypatch.setattr(doctor, "GIT_BASE", str(fleet["base"]))
    monkeypatch.setattr(doctor, "GIT_CACHE_ROOT", str(tmp_path / "cache"))
    row = fleet_row(fleet["head"])
    doctor.obsolete_mirror_probe()(row, fleet["head"])  # the mirror already holds the head
    merge_and_delete_branch(fleet)
    doctor_head_match.reset_mirror_throttle()
    calls = []

    def cancel(jid, fields, reason, expected=None):
        calls.append((jid, reason))
        return 200, {"ok": [jid]}

    state = DurableStateStore(MemoryBackend())
    summary = dr.settle_obsolete_sweep(
        [row],
        state=state,
        apply_fields=lambda *a: (200, {}),
        reclassify=lambda *a: (200, {"ok": [row["id"]]}),
        cancel_with_fields=cancel,
        job_lookup=lambda jid: row,
        mirror_probe=doctor.obsolete_mirror_probe(),
        now=1793640000.0,
    )
    assert summary[dr.APPLIED] == 1, summary
    assert calls and "ancestor of main" in calls[0][1] and "feature branch deleted" in calls[0][1]


def test_the_refresh_is_still_one_fetch_per_repo_per_interval(fleet, tmp_path, monkeypatch):
    calls = []
    real = doctor_head_match._fetch_into_mirror

    def counting(*a, **k):
        calls.append(a)
        return real(*a, **k)

    monkeypatch.setattr(doctor_head_match, "_fetch_into_mirror", counting)
    for _ in range(4):
        doctor_head_match.mirror_checkout(
            "fleet-ops",
            fleet["head"],
            None,
            base=str(fleet["base"]),
            cache_root=str(tmp_path / "cache"),
            refresh=True,
        )
    assert len(calls) == 1


def test_a_failed_refresh_still_answers_from_the_held_commits(fleet, tmp_path, monkeypatch):
    """A stale target only ever UNDER-proves a merge (fail closed), so the held mirror is used."""
    cache = str(tmp_path / "cache")
    held = doctor_head_match.mirror_checkout(
        "fleet-ops", fleet["head"], None, base=str(fleet["base"]), cache_root=cache
    )
    assert held
    doctor_head_match.reset_mirror_throttle()
    again = doctor_head_match.mirror_checkout(
        "fleet-ops", fleet["head"], None, base=str(tmp_path / "gone"), cache_root=cache, refresh=True
    )
    assert again == held


def test_the_head_match_path_does_not_refresh(fleet, tmp_path, monkeypatch):
    """Only the settle probes ask for a fresh target; the review head-match keeps its old cost."""
    cache = str(tmp_path / "cache")
    doctor_head_match.mirror_checkout("fleet-ops", fleet["head"], None, base=str(fleet["base"]), cache_root=cache)
    doctor_head_match.reset_mirror_throttle()
    calls = []
    monkeypatch.setattr(doctor_head_match, "_fetch_into_mirror", lambda *a, **k: calls.append(a) or True)
    doctor_head_match.mirror_checkout("fleet-ops", fleet["head"], None, base=str(fleet["base"]), cache_root=cache)
    assert calls == []


@pytest.mark.parametrize("repo", sorted(dr.DEFAULT_INTEGRATION_TARGETS) + sorted(dr.DEFAULT_KERNEL_RELEASE_BRANCHES))
def test_every_fleet_repo_has_a_valid_integration_target(repo):
    """Verified against ARGONAS 2026-11-02: every target branch below exists on the git host."""
    target = dr.integration_targets()[repo]
    assert dr._valid_branch(target) and not dr.is_work_branch(target)
    assert dr.integration_target({"repo": repo}) == target
    assert dr.integration_target({"project": repo}) == target  # a row with only a project still resolves
