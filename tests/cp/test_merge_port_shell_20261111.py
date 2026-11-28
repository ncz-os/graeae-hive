"""The merge port and the repository host's forced command agree (2026-11-11).

Live defect: PYTHIA's merge-port key reaches ARGONAS through a forced command
(``ncz-merge-port-shell``) that allowed only rev-parse/merge-base/update-ref/log.
Every ``merge-tree --write-tree`` came back ``refused: subcommand merge-tree``
(exit 126), :meth:`SshMergePort.merge_clean` read that as "unknown", and the
train queued an LLM ``[refresh]`` job for every approved branch that was not a
fast-forward: 1261 live refresh submissions in five days, 0 merged-tree
candidates, while ``git merge-tree`` on ARGONAS answered clean for them.

These tests run the port's REAL command lines through the tracked copy of the
forced command (``deploy/argonas/ncz-merge-port-shell``) on real bare
repositories, so the port and the host cannot drift apart again unseen; and
they pin that a host refusal is a fault (:class:`PortRefused`), never an
"unknown" that queues authoring work.
"""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import subprocess
from pathlib import Path

import pytest

from hive.cp import closure_sweep, live_mergetrain, live_registry, runner

SHELL = Path(__file__).resolve().parents[2] / "deploy" / "argonas" / "ncz-merge-port-shell"


class _HostPort(live_mergetrain.SshMergePort):
    """The SSH port whose ssh hop is the host's forced command run locally on the same command line."""

    def _argv(self, command: str) -> list[str]:
        return ["env", f"SSH_ORIGINAL_COMMAND={command}", f"NCZ_MERGE_PORT_ROOT={self.root}", "sh", str(SHELL)]


def _git(cwd, *args, env=None):
    full = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", **(env or {})}
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True, env=full).stdout.strip()


def _shell(root, command, stdin=""):
    env = {
        **os.environ,
        "SSH_ORIGINAL_COMMAND": command,
        "NCZ_MERGE_PORT_ROOT": str(root),
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    return subprocess.run(["sh", str(SHELL)], input=stdin, capture_output=True, text=True, env=env, timeout=30)


@pytest.fixture
def bare(tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    ident = {
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "t@example.invalid",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "t@example.invalid",
    }
    root = tmp_path / "git"
    root.mkdir()
    _git(root, "init", "-q", "--bare", "-b", "main", "repo.git")
    work = tmp_path / "work"
    _git(tmp_path, "clone", "-q", str(root / "repo.git"), str(work))

    def commit(path, text, msg):
        (work / path).write_text(text)
        _git(work, "add", path)
        _git(work, "commit", "-q", "-m", msg, env=ident)
        return _git(work, "rev-parse", "HEAD")

    commit("a.txt", "one\n", "base")
    _git(work, "push", "-q", "origin", "HEAD:main")
    _git(work, "checkout", "-q", "-b", "feature")
    commit("feature.txt", "feature\n", "feature")
    _git(work, "push", "-q", "origin", "feature")
    _git(work, "checkout", "-q", "main")
    commit("main.txt", "main moved\n", "target moves")
    _git(work, "push", "-q", "origin", "main")
    gd = root / "repo.git"
    return {
        "root": root,
        "gd": gd,
        "work": work,
        "commit": commit,
        "port": _HostPort(host="local", root=str(root)),
        "main": _git(gd, "rev-parse", "main"),
        "feature": _git(gd, "rev-parse", "feature"),
    }


@pytest.fixture(autouse=True)
def _clean_state():
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._CLEAN_CACHE.clear()
    yield
    live_mergetrain.set_port(None)
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._CLEAN_CACHE.clear()


# ---- every command line the port sends is accepted by the host ---------------------------------------


def test_the_clean_merge_check_runs_through_the_host(bare):
    port = bare["port"]
    assert port.merge_clean("repo", bare["main"], bare["feature"]) is True
    assert port.is_ancestor("repo", bare["main"], bare["feature"]) is False
    assert port.current("repo", "main") == bare["main"]


def test_a_candidate_is_written_landed_and_dropped_through_the_host_as_the_merge_train(bare):
    port, gd = bare["port"], bare["gd"]
    old, head = bare["main"], bare["feature"]
    candidate = port.merge_candidate("repo", "hive-merge/j1", old, head, branch="feature")
    assert _git(gd, "rev-parse", f"{candidate}^1") == old and _git(gd, "rev-parse", f"{candidate}^2") == head
    name, email = live_mergetrain.MERGE_COMMIT_AUTHOR
    assert _git(gd, "log", "-1", "--format=%an <%ae>|%cn <%ce>|%s", candidate) == (
        f"{name} <{email}>|{name} <{email}>|Merge feature (merge train)"
    ), "the host stamps the merge-train identity; the message travels on stdin"
    # the reuse check (rev-list --parents) runs through the host too
    assert port.merge_candidate("repo", "hive-merge/j1", old, head, branch="feature") == candidate
    assert port.land_candidate("repo", "main", candidate, old, ref="hive-merge/j1") == candidate
    assert _git(gd, "for-each-ref", "refs/heads/hive-merge") == "", "the candidate ref is dropped once landed"


def test_the_direct_merge_commit_and_the_secret_scan_run_through_the_host(bare):
    port, gd = bare["port"], bare["gd"]
    old, head = bare["main"], bare["feature"]
    assert port.secrets_clean("repo", old, head) is True
    new = port.merge_commit("repo", "main", head, old, branch="feature")
    assert _git(gd, "rev-parse", "main") == new and _git(gd, "rev-parse", f"{new}^2") == head


def test_a_real_conflict_is_still_a_conflict_through_the_host(bare):
    work, commit = bare["work"], bare["commit"]
    _git(work, "checkout", "-q", "feature")
    commit("a.txt", "feature side\n", "feature edits a")
    _git(work, "push", "-q", "origin", "feature")
    _git(work, "checkout", "-q", "main")
    commit("a.txt", "main side\n", "main edits a")
    _git(work, "push", "-q", "origin", "main")
    gd = bare["gd"]
    assert bare["port"].merge_clean("repo", _git(gd, "rev-parse", "main"), _git(gd, "rev-parse", "feature")) is False


def test_the_closure_proofs_and_the_inheritance_reads_run_through_the_host(bare):
    port = bare["port"]
    proof = closure_sweep.git_proof_via(port)
    # the tree-equal proof needs ``diff --quiet``: before 2026-11-11 the host refused it and every proof was unknown
    assert proof("repo", bare["feature"], "main") == {"git_proven": "refuted"}
    assert proof.branch_tip("repo", bare["feature"], "feature") == {
        "branch_tip": bare["feature"],
        "git_proven": "head_is_tip",
    }
    # verify_policy's inheritance read: rev-parse <sha>^{commit}
    code, out, _err = port.run_git("repo", "rev-parse", "--verify", "-q", f"{bare['main']}^{{commit}}")
    assert code == 0 and out == bare["main"]
    code, _out, _err = port.run_git("repo", "diff", "--quiet", bare["main"], bare["feature"])
    assert code == 1, "diff --quiet answers 1 for a different tree: an answer, not a refusal"


def test_the_batched_heads_read_lists_every_tip_through_the_host(bare):
    """``heads()`` is one ``git ls-remote`` over the same forced command (2026-11-12): the unmerged check
    reads every branch tip in one advertisement instead of one rev-parse per branch."""
    assert bare["port"].heads("repo") == {"main": bare["main"], "feature": bare["feature"]}


def test_the_bus_branch_probe_can_read_refs_through_the_host(bare):
    """``git ls-remote`` / fetch over the same key: git-upload-pack on a repository under the root."""
    done = _shell(bare["root"], f"git-upload-pack '{bare['gd']}'")
    assert done.returncode in (0, 128) and bare["main"] in done.stdout, done.stderr
    outside = _shell(bare["root"], "git-upload-pack '/etc/x.git'")
    assert outside.returncode == 126 and "refused" in outside.stderr


# ---- the host still refuses everything else --------------------------------------------------------------


@pytest.mark.parametrize(
    "tail",
    [
        "push origin main",
        "config core.hooksPath /x",
        "merge-tree --write-tree {a} {b}",
        "merge-tree --write-tree --no-messages {a} {b} extra",
        "commit-tree {a} -p {a} -p {b} -m msg",
        "commit-tree {a} -p {a}",
        "rev-list --all",
        "diff --output=/x {a} {b}",
        "diff {a} {b}",
        "log --format=%H {a}..{b}",
        "fetch-pack x",
    ],
)
def test_the_host_refuses_anything_else(bare, tail):
    line = f"git --git-dir={bare['gd']} " + tail.format(a=bare["main"], b=bare["feature"])
    done = _shell(bare["root"], line)
    assert done.returncode == 126 and done.stderr.startswith("refused"), (line, done.stderr)


@pytest.mark.parametrize(
    "line",
    [
        "git --git-dir={gd} rev-parse main; id",
        "git --git-dir={gd} rev-parse $(id)",
        "git --git-dir=/etc/repo.git rev-parse main",
        "git --git-dir={root}/../x.git rev-parse main",
        "sh -c id",
        "env X=1 git --git-dir={gd} rev-parse main",
    ],
)
def test_the_host_refuses_shell_tricks_and_other_repositories(bare, line):
    done = _shell(bare["root"], line.format(gd=bare["gd"], root=bare["root"]))
    assert done.returncode == 126 and done.stderr.startswith("refused"), (line, done.stderr)


def test_the_host_commit_identity_is_the_merge_train_identity():
    name, email = live_mergetrain.MERGE_COMMIT_AUTHOR
    text = SHELL.read_text()
    assert f'GIT_AUTHOR_NAME="{name}"' in text and f'GIT_COMMITTER_EMAIL="{email}"' in text


# ---- a refusal is a fault, never an unknown that queues authoring --------------------------------------


def _refusing_port(monkeypatch, subcommand="merge-tree"):
    done = subprocess.CompletedProcess(args=[], returncode=126, stdout="", stderr=f"refused: subcommand {subcommand}\n")
    monkeypatch.setattr(live_mergetrain.subprocess, "run", lambda *a, **k: done)
    return live_mergetrain.SshMergePort(host="example.invalid")


def test_a_refused_merge_tree_raises_port_refused_not_unknown(monkeypatch):
    port = _refusing_port(monkeypatch)
    with pytest.raises(live_mergetrain.PortRefused):
        port.merge_clean("repo", "a" * 40, "b" * 40)
    with pytest.raises(live_mergetrain.PortRefused):
        live_mergetrain._merges_cleanly(port, "repo", "a" * 40, "b" * 40)
    assert live_mergetrain._CLEAN_CACHE == {}, "a refusal is never cached as an answer"


class _RefusingCheckPort:
    """The live shape: every read works, the clean-merge check is refused by the host."""

    def __init__(self):
        self.calls = []

    def current(self, repo, ref):
        return "a" * 40 if ref == "deploy/integrate-20261017" else "b" * 40

    def is_ancestor(self, repo, ancestor, descendant):
        return False

    def merge_clean(self, repo, target_sha, head_sha):
        self.calls.append("merge_clean")
        raise live_mergetrain.PortRefused("repository host refused `git merge-tree`: refused: subcommand merge-tree")


class _Client:
    actor_urn = "urn:agent:test"

    def __init__(self):
        self.specs = []

    def submit_job(self, spec):
        self.specs.append(spec)
        return {"id": "refresh-1"}


def _entry():
    return {
        "job_id": "j1",
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "inputs": {
            "repo": "graeae-hive",
            "base_branch": "deploy/integrate-20261017",
            "apply": True,
            "approved_by": "auto:non-author-approve",
            "review_approved": True,
            "merge_policy": "auto",
        },
        "outcome": {"target": "deploy/integrate-20261017"},
    }


def test_the_live_shape_a_refused_check_queues_no_refresh(monkeypatch):
    port, client = _RefusingCheckPort(), _Client()
    live_mergetrain.set_port(port)
    row = {"job_id": "j1", "head_sha": "b" * 40, "head_branch": "freebuff/fb77-20261031"}
    with pytest.raises(live_mergetrain.PortRefused):
        asyncio.run(live_mergetrain.merge(client, _entry(), row))
    assert client.specs == [], "no [refresh] authoring job for a check the host refused"
    assert port.calls == ["merge_clean"]


def test_a_transport_unknown_waits_instead_of_refreshing(monkeypatch):
    class _Unknown(_RefusingCheckPort):
        def merge_clean(self, repo, target_sha, head_sha):
            return None

    client = _Client()
    live_mergetrain.set_port(_Unknown())
    row = {"job_id": "j1", "head_sha": "b" * 40, "head_branch": "hv/x"}
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_mergetrain.merge(client, _entry(), row))
    assert str(exc.value) == "merge_check_unknown" and client.specs == []


def test_a_commit_tree_failure_after_a_clean_check_is_a_fault_not_a_conflict(monkeypatch):
    calls = []

    def fake_run(argv, **kwargs):
        line = argv[-1]
        calls.append(line)
        if " merge-tree " in line:
            return subprocess.CompletedProcess(args=argv, returncode=0, stdout="e" * 40 + "\n", stderr="")
        if " rev-parse " in line:
            return subprocess.CompletedProcess(args=argv, returncode=1, stdout="", stderr="")
        return subprocess.CompletedProcess(args=argv, returncode=128, stdout="", stderr="fatal: empty ident name")

    monkeypatch.setattr(live_mergetrain.subprocess, "run", fake_run)
    port = live_mergetrain.SshMergePort(host="example.invalid")
    with pytest.raises(live_mergetrain.PortUnavailable) as exc:
        port.merge_candidate("repo", "hive-merge/j1", "a" * 40, "b" * 40, branch="feature")
    assert not isinstance(exc.value, live_mergetrain.MergeConflict)
    commit_line = next(line for line in calls if " commit-tree " in line)
    assert " -m " not in commit_line and not commit_line.startswith("env "), "message on stdin, identity the host's"


# ---- review 2026-11-11: every subcommand is argument-checked, writes are always compare-and-swap ------


@pytest.mark.parametrize(
    "tail",
    [
        "update-ref refs/heads/main {a}",  # no old value: not a compare-and-swap
        "update-ref -d refs/heads/main",  # delete without the old value
        "update-ref --stdin",
        "update-ref --no-deref refs/heads/main {a} {b}",
        "update-ref refs/tags/v1 {a} {b}",
        "update-ref HEAD {a} {b}",
        "rev-parse --git-path hooks",
        "rev-parse --all",
        "rev-parse main feature",
        "merge-base --octopus {a} {b}",
        "merge-base --is-ancestor {a}",
        "diff --output=x {a} {b}",
        "merge-tree --write-tree --no-messages --trivial-merge {a}",
        "rev-list --parents -n 1 --all",
    ],
)
def test_the_host_checks_the_arguments_of_every_subcommand(bare, tail):
    line = f"git --git-dir={bare['gd']} " + tail.format(a=bare["main"], b=bare["feature"])
    done = _shell(bare["root"], line)
    assert done.returncode == 126 and done.stderr.startswith("refused"), (line, done.stderr)


def test_the_verify_policy_inheritance_reads_run_through_the_host(bare):
    """verify_policy.inherits_from: merge-base without --is-ancestor, diff --name-only, rev-parse ^{tree}."""
    port = bare["port"]
    code, out, _err = port.run_git("repo", "merge-base", bare["main"], bare["feature"])
    assert code == 0 and len(out) == 40
    code, out, _err = port.run_git("repo", "diff", "--name-only", bare["main"], bare["feature"])
    assert code == 0 and "feature.txt" in out.split()
    code, out, _err = port.run_git("repo", "rev-parse", f"{bare['feature']}^{{tree}}")
    assert code == 0 and len(out) == 40


def test_merges_cleanly_is_still_the_cached_check_the_train_calls():
    """Review 2026-11-11 claimed the helper was removed; it is the train's only clean-merge entry point."""
    assert callable(live_mergetrain._merges_cleanly)
    assert "_merges_cleanly(port, repo, expected_old, head)" in Path(live_mergetrain.__file__).read_text()


def test_a_real_conflict_through_the_host_takes_the_refresh_path_not_unknown(bare):
    """Review 2026-11-11 claimed a conflict would wait as unknown. A textual conflict is ``merge_clean`` -> False
    (merge-tree exit 1 is an answer; the port never raises for it), so the train queues the [refresh]."""
    work, commit, gd = bare["work"], bare["commit"], bare["gd"]
    _git(work, "checkout", "-q", "feature")
    commit("a.txt", "feature side\n", "feature edits a")
    _git(work, "push", "-q", "origin", "feature")
    _git(work, "checkout", "-q", "main")
    commit("a.txt", "main side\n", "main edits a")
    _git(work, "push", "-q", "origin", "main")
    head = _git(gd, "rev-parse", "feature")
    port, client = bare["port"], _Client()
    assert port.merge_clean("repo", _git(gd, "rev-parse", "main"), head) is False
    live_mergetrain.set_port(port)
    entry = _entry()
    entry["inputs"]["repo"] = "repo"
    entry["inputs"]["base_branch"] = "main"
    entry["outcome"]["target"] = "main"
    row = {"job_id": "j1", "head_sha": head, "head_branch": "feature"}
    out = asyncio.run(live_mergetrain.merge(client, entry, row))
    assert out["refresh_submitted"] is True and "merged_tree" not in out
    assert [spec["head_branch"] for spec in client.specs] == ["feature"]
    assert client.specs[0]["description"].startswith(live_mergetrain.REFRESH_MARKER)


@pytest.mark.parametrize(("slot", "invalid"), [
    (0, "main"),
    (0, "refs/heads/bad..ref"),
    (1, "feature"),
    (1, "refs/heads/bad.lock"),
    (2, "refs/heads/main"),
    (3, "refs/heads/main"),
    (4, "refs/heads/feature"),
    (2, "abcd123"),
    (3, "abcd123"),
    (4, "abcd123"),
    (0, "refs/heads/rollout/prod"),
    (1, "refs/heads/rollout/prod"),
    (0, "refs/heads/deploy/prod"),
    (1, "refs/heads/deploy/prod"),
])
def test_auto_merge_host_refuses_invalid_arguments(bare, slot, invalid):
    head, old = bare["feature"], bare["main"]
    args = ["refs/heads/main", "refs/heads/feature", head, old, head]
    args[slot] = invalid
    done = _shell(bare["root"], shlex.join(["git", f"--git-dir={bare['gd']}", "hive-auto-merge", *args]))
    assert done.returncode == 126
    reason = "protected ref" if invalid.endswith("/prod") else (
        "hive-auto-merge ref" if slot < 2 else "hive-auto-merge object id"
    )
    assert reason in done.stderr
    assert _git(bare["gd"], "rev-parse", "main") == old
    assert _git(bare["gd"], "rev-parse", "feature") == head


def test_auto_merge_host_rejects_non_fast_forward(bare):
    with pytest.raises(live_mergetrain.PortRefused, match="non-fast-forward"):
        bare["port"].auto_merge("repo", "main", "feature", bare["feature"], bare["main"], bare["feature"])


@pytest.mark.parametrize("slot", [2, 3, 4])
def test_auto_merge_host_rejects_non_commit_object_ids(bare, slot):
    old, head = bare["main"], bare["feature"]
    args = ["refs/heads/main", "refs/heads/feature", head, old, head]
    args[slot] = _git(bare["gd"], "rev-parse", f"{head}^{{tree}}")
    done = _shell(bare["root"], shlex.join(["git", f"--git-dir={bare['gd']}", "hive-auto-merge", *args]))
    assert done.returncode == 126
    assert "hive-auto-merge commit" in done.stderr


def test_auto_merge_host_rejects_candidate_with_wrong_parents(bare):
    gd, port = bare["gd"], bare["port"]
    old, head = bare["main"], bare["feature"]
    with pytest.raises(live_mergetrain.PortRefused, match="merge parents"):
        port.auto_merge("repo", "main", "feature", _git(gd, "rev-parse", f"{old}^"), old, head)


def test_auto_merge_host_rejects_candidate_with_wrong_tree(bare):
    gd, port = bare["gd"], bare["port"]
    old, head = bare["main"], bare["feature"]
    old_tree = _git(gd, "rev-parse", f"{old}^{{tree}}")
    candidate = _git(
        gd, "-c", "user.name=Test", "-c", "user.email=t@example.invalid",
        "commit-tree", old_tree, "-p", old, "-p", head, "-m", "Incorrect merge tree",
    )
    with pytest.raises(live_mergetrain.PortRefused, match="merge tree"):
        port.auto_merge("repo", "main", "feature", candidate, old, head)
    assert _git(gd, "rev-parse", "main") == old
    assert _git(gd, "rev-parse", "feature") == head


def test_auto_merge_host_rejects_identical_refs(bare):
    old = bare["main"]
    with pytest.raises(live_mergetrain.PortRefused, match="identical refs"):
        bare["port"].auto_merge("repo", "main", "main", old, old, old)


@pytest.mark.parametrize("moved", ["main", "feature"])
def test_auto_merge_host_leaves_both_refs_untouched_after_cas_loss(bare, moved):
    gd, port = bare["gd"], bare["port"]
    head = bare["feature"]
    old = _git(gd, "rev-parse", f"{head}^")
    _git(gd, "update-ref", "refs/heads/main", old)
    _git(gd, "update-ref", f"refs/heads/{moved}", bare["main"])
    expected = _git(gd, "show-ref", "--heads")
    with pytest.raises(live_mergetrain.MergeConflict):
        port.auto_merge("repo", "main", "feature", head, old, head)
    assert _git(gd, "show-ref", "--heads") == expected


def test_auto_merge_host_rejects_symbolic_ref_alias_to_protected_branch(bare):
    gd, port = bare["gd"], bare["port"]
    old, head = bare["main"], bare["feature"]
    _git(gd, "update-ref", "refs/heads/deploy/prod", old)
    _git(gd, "symbolic-ref", "refs/heads/alias", "refs/heads/deploy/prod")
    with pytest.raises(live_mergetrain.PortRefused, match="symbolic ref"):
        port.auto_merge("repo", "alias", "feature", head, old, head)
    assert _git(gd, "rev-parse", "deploy/prod") == old


def test_candidate_scratch_write_and_cleanup_do_not_follow_protected_alias(bare):
    gd, port = bare["gd"], bare["port"]
    old, head = bare["main"], bare["feature"]
    _git(gd, "update-ref", "refs/heads/deploy/prod", old)
    scratch = "hive-merge/job"
    _git(gd, "symbolic-ref", f"refs/heads/{scratch}", "refs/heads/deploy/prod")
    candidate = port.merge_candidate("repo", scratch, old, head, branch="feature")
    assert _git(gd, "rev-parse", "deploy/prod") == old
    assert _git(gd, "rev-parse", scratch) == candidate

    _git(gd, "symbolic-ref", f"refs/heads/{scratch}", "refs/heads/deploy/prod")
    port.drop_candidate("repo", scratch, old)
    assert _git(gd, "rev-parse", "deploy/prod") == old


@pytest.mark.parametrize("collision", ["main", "feature", "refs/heads/main", "refs/heads/feature"])
def test_auto_merge_rejects_candidate_ref_collision(bare, monkeypatch, collision):
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    monkeypatch.delenv("HIVE_CP_MERGE_VERIFY_MODE", raising=False)
    monkeypatch.setattr(live_mergetrain.live_verifier, "suite_gap", lambda repo: "")
    monkeypatch.setattr(live_mergetrain, "candidate_ref", lambda job_id: collision)
    port = bare["port"]
    monkeypatch.setattr(port, "suite_green", lambda repo, tip: True)
    live_mergetrain.set_port(port)
    with pytest.raises(live_registry.Refused, match="merge_candidate_ref_collision"):
        asyncio.run(live_mergetrain.merge(None, standing_entry(), approved_row(bare["feature"])))
    assert _git(bare["gd"], "rev-parse", "main") == bare["main"]
    assert _git(bare["gd"], "rev-parse", "feature") == bare["feature"]


@pytest.mark.parametrize("diverged", [False, True])
def test_auto_merge_handler_lands_and_records_branch_deletion(bare, tmp_path, monkeypatch, diverged):
    gd, port = bare["gd"], bare["port"]
    head = bare["feature"]
    old = bare["main"] if diverged else _git(gd, "rev-parse", f"{head}^")
    _git(gd, "update-ref", "refs/heads/main", old)
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN", "merge")
    monkeypatch.delenv("HIVE_CP_MERGE_VERIFY_MODE", raising=False)
    monkeypatch.setattr(live_mergetrain.live_verifier, "suite_gap", lambda repo: "")
    monkeypatch.setattr(port, "suite_green", lambda repo, tip: True)
    live_mergetrain.set_port(port)
    entry = standing_entry()
    row = approved_row(head)
    async def execute():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, window_started_at, "
                "heartbeat_at, updated_at, changed_by, changed_at) "
                "VALUES ('merge_train', 'live', 10, 0, 1, NULL, 1, 'test', 1)"
            )
            await conn.commit()
            stats = await runner.execute_live(conn, "merge_train", [entry], [row], client=object(), now=1.0)
            assert stats["live_executed"] == 1
            saved = await conn.execute("SELECT outcome_json FROM decisions WHERE job_id = 'job' AND mode = 'live'")
            return json.loads((await saved.fetchone())[0])["response"]

    result = asyncio.run(execute())
    assert result["source_deleted"] is True
    assert result["branch"] == "feature"
    assert result["expected_old"] == old
    assert _git(gd, "rev-parse", "main") == result["sha"]
    assert _git(gd, "for-each-ref", "refs/heads/feature", "refs/heads/hive-merge") == ""
    if diverged:
        assert result["tree_verified"] is True
        assert _git(gd, "show", "-s", "--format=%P", "main") == f"{old} {head}"
    else:
        assert result["sha"] == head


def standing_entry(target="main"):
    return {
        "job_id": "job", "tier": "automatic", "action": "merge", "rule": "base_is_target:merge",
        "inputs": {
            "repo": "repo", "apply": True, "approved_by": "policy", "review_approved": True,
            "standing_approval": True, "merge_policy": "auto", "lane_merge_cap": 6, "lane_merges_1h": 0,
        },
        "outcome": {"target": target},
    }


def approved_row(head="a" * 40):
    return {
        "job_id": "job", "repo": "repo", "base_branch": "main", "head_branch": "feature", "head_sha": head,
        "structured_approve": True, "review_child_status": "done", "review_verdict": "approve",
        "verdict_head": head, "author_model": "gpt-6.2-astra", "review_model": "gemini-4-argon",
        "verified_head": head, "tests_base": {"failed": 0}, "tests_head": {"failed": 0, "passed": 1},
    }


@pytest.mark.parametrize(("changes", "target", "reason"), [
    ({}, "other", "auto_merge_target_mismatch"),
    ({"base_branch": None}, "main", "auto_merge_target_mismatch"),
    ({"base_branch": "rollout/prod"}, "rollout/prod", "protected_target"),
    ({"base_branch": "deploy/prod"}, "deploy/prod", "protected_target"),
    ({"base_branch": "refs/heads/rollout/prod"}, "refs/heads/rollout/prod", "protected_target"),
    ({"base_branch": "refs/heads/deploy/prod"}, "refs/heads/deploy/prod", "protected_target"),
    ({"base_branch": "refs/tags/main"}, "refs/tags/main", "auto_merge_target_mismatch"),
    ({"base_branch": "refs/heads/refs/heads/main"}, "refs/heads/refs/heads/main", "auto_merge_target_mismatch"),
    ({"head_branch": "refs/heads/rollout/prod"}, "main", "protected_source"),
    ({"head_branch": "refs/heads/deploy/prod"}, "main", "protected_source"),
    ({"head_branch": "refs/tags/x"}, "main", "invalid_source_branch"),
    ({"head_branch": "refs/heads/refs/heads/x"}, "main", "invalid_source_branch"),
    ({"head_branch": "rollout/prod"}, "main", "protected_source"),
    ({"head_branch": "deploy/prod"}, "main", "protected_source"),
    ({"head_branch": "main"}, "main", "invalid_source_branch"),
    ({"head_branch": ""}, "main", "invalid_source_branch"),
    ({"structured_approve": False}, "main", "not_review_approved"),
    ({"review_child_status": "failed"}, "main", "not_review_approved"),
    ({"review_verdict": "request_changes"}, "main", "not_review_approved"),
    ({"verdict_head": ""}, "main", "review_not_at_head"),
    ({"verdict_head": "a" * 7}, "main", "review_not_at_head"),
    ({"verdict_head": "b" * 40}, "main", "review_not_at_head"),
    ({"delivered_head": "b" * 40}, "main", "review_not_at_head"),
    ({"own_head_sha": "b" * 40}, "main", "review_not_at_head"),
    ({"author_model": ""}, "main", "no_non_author_approval"),
    ({"author_model": "unknown"}, "main", "no_non_author_approval"),
    ({"review_model": ""}, "main", "no_non_author_approval"),
    ({"review_model": "gpt-6.2-astra"}, "main", "no_non_author_approval"),
    ({"verified_head": "b" * 40}, "main", "not_verified_at_head"),
    ({"verified_head": ""}, "main", "not_verified_at_head"),
    ({"tests_head": {"passed": 1, "failed": 1}}, "main", "verification_not_passed"),
    ({"tests_head": {}}, "main", "verification_not_passed"),
])
def test_auto_merge_refuses_before_opening_the_port(monkeypatch, changes, target, reason):
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    monkeypatch.setenv("HIVE_CP_MERGE_PROTECTED_TARGETS", "none")
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: pytest.fail("merge port opened"))
    row = {**approved_row(), **changes}
    with pytest.raises(live_registry.Refused, match=reason):
        asyncio.run(live_mergetrain.merge(None, standing_entry(target), row))
    assert reason in live_mergetrain.AUTO_MERGE_REFUSALS


@pytest.mark.parametrize("flag", [None, "0", "true"])
def test_auto_merge_requires_explicit_opt_in(monkeypatch, flag):
    if flag is None:
        monkeypatch.delenv("HIVE_AUTO_MERGE", raising=False)
    else:
        monkeypatch.setenv("HIVE_AUTO_MERGE", flag)
    with pytest.raises(live_registry.Refused, match="auto_merge_off"):
        asyncio.run(live_mergetrain.merge(None, standing_entry(), approved_row()))


def test_auto_merge_refuses_suiteless_repo(monkeypatch):
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    monkeypatch.setattr(live_mergetrain.live_verifier, "suite_gap", lambda repo: "undeclared")
    with pytest.raises(live_registry.Refused, match="no_verification_suite"):
        asyncio.run(live_mergetrain.merge(None, standing_entry(), approved_row()))


def test_suite_cache_treats_null_failure_list_as_empty(tmp_path, monkeypatch):
    import sqlite3
    import time

    from hive.cp import store

    db = tmp_path / "cp.db"
    monkeypatch.setattr(store, "cp_db_path", lambda: db)
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE base_suite_cache (repo, tip_sha, failures_json, recorded_at)")
        conn.execute("INSERT INTO base_suite_cache VALUES ('repo', 'head', NULL, ?)", (time.time(),))
    port = live_mergetrain.SshMergePort()
    assert port.suite_green("repo", "head") is True
    assert port.suite_green("repo", "missing") is None


def test_auto_merge_refuses_wrong_repository(monkeypatch):
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    monkeypatch.setattr(live_mergetrain.live_verifier, "suite_gap", lambda repo: "")
    with pytest.raises(live_registry.Refused, match="auto_merge_repo_mismatch"):
        asyncio.run(live_mergetrain.merge(None, standing_entry(), {**approved_row(), "repo": "another"}))


@pytest.mark.parametrize(("ref", "expected"), [
    ("main", "main"), ("refs/heads/main", "main"),
    ("refs/tags/x", None), ("refs/heads/refs/heads/x", None),
    ("", None), ("refs/heads/", None), ("a..b", None), ("a\nb", None), ("a\x7fb", None),
])
def test_normalize_branch_ref(ref, expected):
    assert live_mergetrain.normalize_branch_ref(ref) == expected


def test_auto_merge_accepts_qualified_branch_names(bare, monkeypatch):
    port = bare["port"]
    head = bare["feature"]
    old = _git(bare["gd"], "rev-parse", f"{head}^")
    _git(bare["gd"], "update-ref", "refs/heads/main", old)
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    monkeypatch.setattr(live_mergetrain.live_verifier, "suite_gap", lambda repo: "")
    monkeypatch.setattr(port, "suite_green", lambda repo, tip: True)
    live_mergetrain.set_port(port)
    row = {**approved_row(head), "base_branch": "main", "head_branch": "refs/heads/feature"}
    result = asyncio.run(live_mergetrain.merge(None, standing_entry("refs/heads/main"), row))
    assert result["sha"] == head
    assert _git(bare["gd"], "for-each-ref", "refs/heads/feature") == ""
