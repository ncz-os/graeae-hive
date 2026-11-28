"""Worker post-job workspace cleanup and disk gate (operator 2026-11-02).

PROTEUS reached 97% full with 197 finished job workspaces (385 GB) because the
worker kept every one and only the scratch reaper's 7-day rule removed them.
These tests pin the contract of the fix in ``deploy/hive_worker.py``:

* a finished workspace is removed only when its terminal status was accepted,
  it is clean, and every local commit is on the remote (a real bare repo here);
* ignored build output goes at once, the clone after a grace (longer for
  failed rows), and a small stub outlives it;
* dirty or unpushed work is never deleted and is marked ``.hive-stranded``;
* nothing outside the workspace root is ever removed, symlinks included;
* the disk gate trips, frees space (own sweep + one reaper run) and clears.

Hermetic: HOME points at a temporary directory before the module is loaded,
the remote is a local bare repository, and disk usage is injected.
"""

import errno
import importlib.util
import io
import json
import os
import subprocess
import sys
import types
import uuid
from pathlib import Path

import pytest

WORKER_SRC = Path(__file__).resolve().parent.parent / "deploy" / "hive_worker.py"
GIB = 1024**3


@pytest.fixture
def worker(monkeypatch, tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    for var in ("GIT_AUTHOR_NAME", "GIT_COMMITTER_NAME"):
        monkeypatch.setenv(var, "Test")
    for var in ("GIT_AUTHOR_EMAIL", "GIT_COMMITTER_EMAIL"):
        monkeypatch.setenv(var, "test@example.invalid")
    for var in list(os.environ):
        if var.startswith("HIVE_WORKER_") or var in ("KEEP_WORKSPACE", "WORKSPACE_ROOT"):
            monkeypatch.delenv(var, raising=False)
    budget = types.ModuleType("hive_budget")
    budget.FAILURE_REASON = "budget_exceeded"
    provenance = types.ModuleType("provenance")
    provenance.STATIC_AGENT_MODELS = {}
    provenance.KNOWN_COST_TIERS = set()
    monkeypatch.setitem(sys.modules, "hive_budget", budget)
    monkeypatch.setitem(sys.modules, "provenance", provenance)
    for name in ("codex_delivery", "llm_roles", "push_policy", "review_evidence"):
        module = types.ModuleType("hive." + name)
        if name == "codex_delivery":
            module.fleet_git_env = lambda url, env=None, **kw: dict(env or os.environ)
        if name == "push_policy":
            module.argonas_url_for_slug = lambda slug: slug
        monkeypatch.setitem(sys.modules, "hive." + name, module)
    spec = importlib.util.spec_from_file_location("cleanup_worker", WORKER_SRC)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # The remote here is a local bare repo, which the real ARGONAS-only guard
    # would refuse; the guard itself is covered by its own tests.
    module.guard_push_target = lambda url, where="push": None
    root = tmp_path / "home" / "hive-workspaces"
    root.mkdir()
    module.WORKSPACE_ROOT = str(root)
    module._terminal_posted.clear()
    return module


def git(cwd, *args, check=True):
    return subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True, check=check)


@pytest.fixture
def remote(tmp_path):
    bare = tmp_path / "remote.git"
    subprocess.run(["git", "init", "-q", "--bare", "-b", "main", str(bare)], check=True)
    seed = tmp_path / "seed"
    subprocess.run(["git", "init", "-q", "-b", "main", str(seed)], check=True)
    (seed / "README").write_text("seed\n")
    (seed / ".gitignore").write_text("target/\nnode_modules/\nbig-ignored/\nsmall-ignored/\n")
    (seed / "build").mkdir()
    (seed / "build" / "tracked.txt").write_text("tracked source in a dir named build\n")
    git(seed, "add", "-A")
    git(seed, "commit", "-q", "-m", "seed")
    git(seed, "push", "-q", str(bare), "main")
    return str(bare)


def make_workspace(worker, remote, *, branch="work/x", push=True, job_id=None):
    job_id = job_id or str(uuid.uuid4())
    ws = Path(worker.WORKSPACE_ROOT) / job_id
    subprocess.run(["git", "clone", "-q", remote, str(ws)], check=True)
    git(ws, "checkout", "-q", "-b", branch)
    (ws / "change.txt").write_text("work\n")
    git(ws, "add", "change.txt")
    git(ws, "commit", "-q", "-m", "work")
    if push:
        git(ws, "push", "-q", "origin", branch)
    target = ws / "target" / "debug"
    target.mkdir(parents=True)
    (target / "artifact.bin").write_bytes(b"x" * 4096)
    job = {"id": job_id, "repo": "graeae-hive", "head_branch": branch}
    worker.resolve_repo_url = lambda j: remote
    return job, ws


def finish(worker, job, status="done", preserve=False):
    worker._note_terminal_posted(job["id"], status, {"workspace_preserved": "/x"} if preserve else {})


def stub_of(worker, job):
    return json.loads((Path(worker._clean_dir()) / f"{job['id']}.json").read_text())


@pytest.mark.parametrize("status", ["done", "needs-review"])
def test_cleanup_exception_preserves_terminal_delivery(worker, monkeypatch, status):
    job = {"id": str(uuid.uuid4()), "retry_count": 0}
    ws = Path(worker.WORKSPACE_ROOT) / job["id"]
    ws.mkdir()
    calls = []
    monkeypatch.setattr(worker, "_urn", "agent")
    monkeypatch.setattr(worker, "_http", lambda method, path, body, **kw:
                        (calls.append((method, path, body)) or (200, {})))

    def deliver(_job):
        worker.patch_job(job["id"], status, {"held_ref": "refs/heads/delivered"})

    def fail_cleanup(_job):
        assert calls[0][2]["result"]["held_ref"] == "refs/heads/delivered"
        raise PermissionError(errno.EPERM, "denied")

    monkeypatch.setattr(worker, "_run_job_inner", deliver)
    monkeypatch.setattr(worker, "post_job_cleanup", fail_cleanup)
    worker.run_job(job)
    worker.finish_job_cleanup(job)

    assert [call[1] for call in calls] == [
        f"/v1/jobs/{job['id']}", f"/v1/jobs/{job['id']}/cleanup-warning",
    ]
    assert calls[0][2]["status"] == status
    assert calls[1][2]["errno"] == errno.EPERM
    assert stub_of(worker, job)["cleanup_warning"]["path"] == str(ws)
    assert "PermissionError" in (ws / worker.STRANDED_FILE).read_text()


def test_repair_refuses_outside_paths_symlinks_and_invalid_ids(worker, tmp_path, monkeypatch):
    job_id = str(uuid.uuid4())
    ws = Path(worker.WORKSPACE_ROOT) / job_id
    ws.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    link = ws / "escape"
    link.symlink_to(outside, target_is_directory=True)
    alias = Path(worker.WORKSPACE_ROOT) / str(uuid.uuid4())
    alias.symlink_to(ws, target_is_directory=True)
    monkeypatch.setattr(worker, "_repair_command", lambda *args: pytest.fail("repair ran"))
    for invalid_id, path in [
        (job_id, outside), (job_id, link), (job_id, Path(worker.WORKSPACE_ROOT)),
        (alias.name, alias), (job_id + "\n", ws), ("../" + job_id, ws),
    ]:
        assert not worker._repair_workspace_owner(invalid_id, str(path))
    monkeypatch.setattr(worker, "open", lambda *args, **kwargs:
                        io.StringIO(f"1 0 0:1 / {ws}/mounted rw - none none rw\n"), raising=False)
    assert not worker._repair_workspace_owner(job_id, str(ws))


@pytest.mark.parametrize("success", ["sudo", "docker", "podman", None])
def test_permission_repair_order_timeout_and_single_retry(worker, monkeypatch, success):
    job_id = str(uuid.uuid4())
    ws = Path(worker.WORKSPACE_ROOT) / job_id
    ws.mkdir()
    attempts = []
    commands = []
    preferred, base = "sha256:" + "a" * 64, "sha256:" + "b" * 64
    monkeypatch.setattr(worker.shutil, "which", lambda name: name)

    def remove(path, **kwargs):
        attempts.append(path)
        if len(attempts) == 1:
            raise PermissionError(errno.EACCES, "denied")
        Path(path).rmdir()

    def run(argv, **kwargs):
        assert kwargs["timeout"] == 60
        commands.append(argv)
        if argv[0] == "timeout":
            assert argv[1:6] == ["--kill-after=4s", "55s", "sudo", "-n", "chown"]
            if success != "sudo":
                raise PermissionError(errno.EPERM, "denied")
        elif "images" in argv:
            return subprocess.CompletedProcess(argv, 0, f"alpine:latest {base}\njob-build:dev {preferred}\n", "")
        elif "run" in argv:
            assert "--pull=never" in argv and "--network=none" in argv
            previous_runs = [cmd for cmd in commands[:-1] if cmd[0] == argv[0] and "run" in cmd]
            assert (base if previous_runs else preferred) in argv
            if argv[0] != success:
                raise subprocess.TimeoutExpired(argv, 60)
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(worker.shutil, "rmtree", remove)
    monkeypatch.setattr(worker.subprocess, "run", run)
    if success is None:
        with pytest.raises(PermissionError):
            worker._remove_job_path(job_id, str(ws), "build with job-build:dev")
    else:
        assert worker._remove_job_path(job_id, str(ws), "build with job-build:dev")["errno"] == errno.EACCES
    reached = {"sudo": ["timeout"], "docker": ["timeout", "docker"], "podman": ["timeout", "docker", "podman"]}
    assert list(dict.fromkeys(argv[0] for argv in commands)) == reached[success or "podman"]
    assert len(attempts) == (1 if success is None else 2)


def test_sweep_reports_stranded_workspace_and_continues(worker, remote, monkeypatch, capsys):
    job, ws = make_workspace(worker, remote)
    other, other_ws = make_workspace(worker, remote, branch="work/other")
    for entry in (job, other):
        finish(worker, entry)
        worker.post_job_cleanup(entry, now=10)
    rmtree = worker.shutil.rmtree
    monkeypatch.setattr(worker, "_repair_workspace_owner", lambda *args: False)
    monkeypatch.setattr(worker, "_http", lambda *args, **kwargs: (200, {}))

    def remove(path, **kwargs):
        if Path(path) == ws:
            raise PermissionError(errno.EPERM, "denied")
        return rmtree(path, **kwargs)

    monkeypatch.setattr(worker.shutil, "rmtree", remove)
    assert worker.sweep_workspace_cleanup(now=11 + worker.CLEAN_GRACE_SEC) == 1
    monkeypatch.setattr(worker.shutil, "rmtree", rmtree)
    assert not other_ws.exists()
    stub = stub_of(worker, job)
    assert stub["state"] == "stranded"
    assert stub["cleanup_warning"]["errno"] == errno.EPERM
    assert (ws / worker.STRANDED_FILE).exists()
    assert f"skipped 1 workspace(s), {stub['size_bytes']} bytes measured" in capsys.readouterr().out


@pytest.mark.parametrize("listing", ["", "<none>:<none> sha256:" + "a" * 64 + "\n"])
def test_no_tagged_local_images_skips_container_run(worker, monkeypatch, listing):
    job_id = str(uuid.uuid4())
    ws = Path(worker.WORKSPACE_ROOT) / job_id
    ws.mkdir()
    monkeypatch.setattr(worker.shutil, "which", lambda name: name if name in {"docker", "podman"} else None)
    calls = []

    def run(argv, **kwargs):
        calls.append(argv[0])
        assert "images" in argv
        assert kwargs["timeout"] == 60
        return subprocess.CompletedProcess(argv, 0, listing, "")

    monkeypatch.setattr(worker.subprocess, "run", run)
    assert not worker._repair_workspace_owner(job_id, str(ws))
    assert calls == ["docker", "podman"]


@pytest.mark.parametrize("uid,gid,owner", [(1001, 1002, "0:0"), (0, 1002, "0:1002")])
def test_podman_repair_retries_distinct_tagged_images(worker, monkeypatch, uid, gid, owner):
    job_id = str(uuid.uuid4())
    ws = Path(worker.WORKSPACE_ROOT) / job_id
    ws.mkdir()
    names = ["with space", "with 'single' and \"double\" quotes", "with\nnewline"]
    for name in names:
        (ws / name).touch()
    first, second, untagged = ("sha256:" + digit * 64 for digit in "abc")
    monkeypatch.setattr(worker.os, "getuid", lambda: uid)
    monkeypatch.setattr(worker.os, "getgid", lambda: gid)
    monkeypatch.setattr(worker.shutil, "which", lambda name: name if name == "podman" else None)
    real_rmtree = worker.shutil.rmtree
    removals, runs, stopped = [], [], []

    def remove(path, **kwargs):
        removals.append(path)
        if len(removals) == 1:
            raise PermissionError(errno.EACCES, "denied")
        assert sorted(os.listdir(path)) == sorted(names)
        real_rmtree(path, **kwargs)

    def run(argv, **kwargs):
        assert kwargs["timeout"] == 60 and not kwargs.get("shell")
        assert argv[:2] == ["podman", "--remote=false"]
        if argv[2] == "images":
            return subprocess.CompletedProcess(argv, 0, (
                f"<none>:<none> {untagged}\n"
                f"alpine:latest {first}\n"
                f"busybox:latest {first.removeprefix('sha256:')}\n"
                f"debian:latest {second}\n"
            ), "")
        if argv[2] == "rm":
            stopped.append(argv[-1])
            return subprocess.CompletedProcess(argv, 0, "", "")
        assert argv[2] == "run" and "--pull=never" in argv and "--user=0:0" in argv
        assert argv[argv.index("--volume") + 1] == f"{ws}:/workspace:private"
        entrypoint, image, *args = argv[-6:]
        assert entrypoint == "--entrypoint=chown"
        assert args == ["-hRP", "--", owner, "/workspace"]
        runs.append((image, argv[argv.index("--name") + 1]))
        return subprocess.CompletedProcess(argv, 127 if image == first else 0, "", "")

    monkeypatch.setattr(worker.shutil, "rmtree", remove)
    monkeypatch.setattr(worker.subprocess, "run", run)
    warning = worker._remove_job_path(job_id, str(ws), "<none>:<none>")
    assert warning["errno"] == errno.EACCES
    assert [image for image, _ in runs] == [first, second]
    assert stopped == [runs[0][1]]
    assert removals == [str(ws), str(ws)] and not ws.exists()


def test_verify_failed_removal_is_recorded_without_accepted_terminal(worker, monkeypatch):
    job = {"id": str(uuid.uuid4()), "retry_count": 0}
    ws = Path(worker.WORKSPACE_ROOT) / job["id"]
    ws.mkdir()
    monkeypatch.setattr(worker, "_http", lambda *args, **kwargs: (500, None))

    def remove(*args):
        raise PermissionError(errno.EACCES, "denied")

    monkeypatch.setattr(worker, "_remove_job_path", remove)
    worker.patch_job(job["id"], "done", {})
    assert job["id"] not in worker._terminal_posted
    worker._finish_verify_cleanup(job, str(ws), [])
    marker = json.loads((ws / worker.STRANDED_FILE).read_text())
    stub = stub_of(worker, job)
    assert marker["job_id"] == job["id"]
    assert marker["status"] == stub["status"] == "unknown"
    assert stub["state"] == "stranded" and stub["cleanup_warning_pending"]
    assert stub["cleanup_warning"]["errno"] == errno.EACCES


def test_verify_cleanup_warning_preserves_result(worker, monkeypatch):
    job = {"id": str(uuid.uuid4()), "kind": "verify", "retry_count": 0}
    ws = Path(worker.WORKSPACE_ROOT) / job["id"]
    ws.mkdir()
    scratch = Path(worker._verify_tmpdir(str(ws))) / "suite"
    scratch.mkdir(parents=True)
    calls = []
    monkeypatch.setattr(worker, "_urn", "agent")
    monkeypatch.setattr(worker, "_http", lambda method, path, body, **kw:
                        (calls.append((path, body)) or (200, {})))

    def remove(path):
        assert calls[0][1]["status"] == "done"
        assert path == str(scratch)
        raise PermissionError(errno.EPERM, "denied")

    monkeypatch.setattr(worker, "_verify_rmtree", remove)
    worker.patch_job(job["id"], "done", {"head_sha": "a" * 40})
    worker._finish_verify_cleanup(job, str(ws), [str(scratch)])
    assert not ws.exists()
    assert calls[1][0].endswith("/cleanup-warning")
    assert calls[1][1]["path"] == str(scratch)
    assert calls[1][1]["errno"] == errno.EPERM


# ── the happy path ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("symlink_root", [False, True])
def test_clean_pushed_done_job_prunes_heavy_now_and_removes_after_grace(
    worker, remote, monkeypatch, tmp_path, symlink_root,
):
    if symlink_root:
        link = tmp_path / "linked-workspaces"
        link.symlink_to(worker.WORKSPACE_ROOT, target_is_directory=True)
        monkeypatch.setattr(worker, "WORKSPACE_ROOT", str(link))
    job, ws = make_workspace(worker, remote)
    finish(worker, job, "done")
    stub = worker.post_job_cleanup(job, now=1000.0)
    assert stub["state"] == "scheduled"
    assert stub["check"]["state"] == "safe"
    assert stub["check"]["remote_head"] == git(ws, "rev-parse", "HEAD").stdout.strip()
    # ignored build output gone at once; tracked source in a dir named build kept
    assert not (ws / "target").exists()
    assert (ws / "build" / "tracked.txt").exists()
    assert ws.exists()
    grace = worker.CLEAN_GRACE_SEC
    assert worker.sweep_workspace_cleanup(now=1000.0 + grace - 1) == 0
    assert ws.exists()
    assert worker.sweep_workspace_cleanup(now=1000.0 + grace + 1) == 1
    assert not ws.exists()
    assert stub_of(worker, job)["state"] == "deleted"
    # the stub outlives the workspace, then expires
    worker.sweep_workspace_cleanup(now=1000.0 + grace + 1 + worker.CLEAN_STUB_SEC - 10)
    assert (Path(worker._clean_dir()) / f"{job['id']}.json").exists()
    worker.sweep_workspace_cleanup(now=1000.0 + grace + 2 + worker.CLEAN_STUB_SEC)
    assert not (Path(worker._clean_dir()) / f"{job['id']}.json").exists()


def test_known_heavy_name_and_big_ignored_dir_pruned_small_unknown_kept(worker, remote, monkeypatch):
    job, ws = make_workspace(worker, remote)
    (ws / "node_modules" / "pkg").mkdir(parents=True)
    (ws / "node_modules" / "pkg" / "i.js").write_text("x")
    (ws / "big-ignored").mkdir()
    (ws / "big-ignored" / "blob").write_bytes(b"y" * 200_000)
    (ws / "small-ignored").mkdir()
    (ws / "small-ignored" / "f").write_text("z")
    monkeypatch.setattr(worker, "CLEAN_HEAVY_BYTES", 100_000)
    finish(worker, job)
    worker.post_job_cleanup(job, now=0.0)
    assert not (ws / "node_modules").exists()
    assert not (ws / "big-ignored").exists()
    assert (ws / "small-ignored" / "f").exists()


def test_repo_size_is_recorded_for_the_next_preflight(worker, remote):
    job, ws = make_workspace(worker, remote)
    finish(worker, job)
    stub = worker.post_job_cleanup(job, now=0.0)
    assert stub["size_bytes"] > 0
    assert worker.repo_size_estimate("graeae-hive") == stub["size_bytes"]
    assert worker.repo_size_estimate("other") == int(worker.REPO_SIZE_GB_DEFAULT * GIB)


# ── never delete unsafe work ─────────────────────────────────────────────────


def test_dirty_workspace_is_stranded_and_never_deleted(worker, remote):
    job, ws = make_workspace(worker, remote)
    (ws / "notes.txt").write_text("uncommitted\n")
    finish(worker, job)
    stub = worker.post_job_cleanup(job, now=0.0)
    assert stub["state"] == "stranded"
    assert "uncommitted" in stub["check"]["reason"]
    marker = json.loads((ws / worker.STRANDED_FILE).read_text())
    assert marker["job_id"] == job["id"]
    assert (ws / "target").exists()  # not even build output is touched
    assert worker.sweep_workspace_cleanup(now=10**9) == 0
    assert (ws / "notes.txt").exists()


def test_unpushed_commit_is_stranded(worker, remote):
    job, ws = make_workspace(worker, remote, push=False)
    finish(worker, job)
    stub = worker.post_job_cleanup(job, now=0.0)
    assert stub["state"] == "stranded"
    assert "not on ARGONAS" in stub["check"]["reason"]
    assert worker.sweep_workspace_cleanup(now=10**9) == 0
    assert ws.exists()


def test_unpushed_commit_on_another_local_branch_is_stranded(worker, remote):
    job, ws = make_workspace(worker, remote)
    git(ws, "checkout", "-q", "-b", "side")
    (ws / "side.txt").write_text("side\n")
    git(ws, "add", "side.txt")
    git(ws, "commit", "-q", "-m", "side")
    git(ws, "checkout", "-q", job["head_branch"])
    finish(worker, job)
    assert worker.post_job_cleanup(job, now=0.0)["state"] == "stranded"
    assert ws.exists()


def test_branch_merged_and_deleted_on_remote_still_counts_as_pushed(worker, remote, tmp_path):
    job, ws = make_workspace(worker, remote)
    # the orchestrator merges the branch into main and deletes it (fleet rule)
    other = tmp_path / "merger"
    subprocess.run(["git", "clone", "-q", remote, str(other)], check=True)
    git(other, "merge", "-q", "--ff-only", f"origin/{job['head_branch']}")
    git(other, "push", "-q", "origin", "main", f":{job['head_branch']}")
    finish(worker, job)
    assert worker.post_job_cleanup(job, now=0.0)["state"] == "scheduled"


def test_recheck_at_deletion_time_catches_late_edits(worker, remote):
    job, ws = make_workspace(worker, remote)
    finish(worker, job)
    worker.post_job_cleanup(job, now=0.0)
    (ws / "late.txt").write_text("someone edited after the job\n")
    assert worker.sweep_workspace_cleanup(now=10**9) == 0
    assert ws.exists()
    assert stub_of(worker, job)["state"] == "stranded"


def test_unreachable_remote_is_unknown_not_a_verdict(worker, remote, tmp_path):
    job, ws = make_workspace(worker, remote)
    worker.resolve_repo_url = lambda j: str(tmp_path / "gone.git")
    finish(worker, job)
    stub = worker.post_job_cleanup(job, now=0.0)
    assert stub["state"] == "pending-verify"
    assert not (ws / worker.STRANDED_FILE).exists()
    assert (ws / "target").exists()  # nothing pruned without a verdict
    assert worker.sweep_workspace_cleanup(now=10**9) == 0
    assert ws.exists()


def test_no_accepted_terminal_status_keeps_workspace(worker, remote):
    job, ws = make_workspace(worker, remote)
    # released to the queue, or the terminal PATCH failed: nothing recorded
    assert worker.post_job_cleanup(job, now=0.0) is None
    assert (ws / "target").exists()
    assert not Path(worker._clean_dir(), f"{job['id']}.json").exists()


def test_patch_job_records_only_accepted_terminal_statuses(worker, monkeypatch):
    jid = str(uuid.uuid4())
    monkeypatch.setattr(worker, "_http", lambda *a, **kw: (500, None))
    worker.patch_job(jid, "done", {})
    assert jid not in worker._terminal_posted
    monkeypatch.setattr(worker, "_http", lambda *a, **kw: (200, {}))
    worker.patch_job(jid, "queued", {})
    assert jid not in worker._terminal_posted
    worker.patch_job(jid, "failed", {"workspace_preserved": "/w"})
    assert worker._terminal_posted[jid] == ("failed", True)


@pytest.mark.parametrize("switch", ["clean_off", "keep"])
def test_switches_disable_cleanup(worker, remote, monkeypatch, switch):
    job, ws = make_workspace(worker, remote)
    if switch == "clean_off":
        monkeypatch.setattr(worker, "CLEAN_ENABLED", False)
    else:
        monkeypatch.setattr(worker, "KEEP_WORKSPACE", True)
    finish(worker, job)
    assert worker.post_job_cleanup(job, now=0.0) is None
    assert (ws / "target").exists()


# ── failed rows and continuations ────────────────────────────────────────────


@pytest.mark.parametrize("status,preserve", [("failed", False), ("cancelled", False), ("done", True)])
def test_failed_or_preserved_rows_get_the_long_grace(worker, remote, status, preserve):
    job, ws = make_workspace(worker, remote)
    finish(worker, job, status, preserve=preserve)
    stub = worker.post_job_cleanup(job, now=0.0)
    assert stub["state"] == "scheduled"
    assert stub["delete_after"] == worker.CLEAN_FAILED_GRACE_SEC
    assert worker.sweep_workspace_cleanup(now=worker.CLEAN_GRACE_SEC + 1) == 0
    assert ws.exists()
    # disk pressure never shortens a failed/preserved row's grace
    assert worker.sweep_workspace_cleanup(now=worker.CLEAN_GRACE_SEC + 1, pressure=True) == 0
    assert worker.sweep_workspace_cleanup(now=worker.CLEAN_FAILED_GRACE_SEC + 1) == 1
    assert not ws.exists()


def test_pressure_skips_the_grace_for_done_rows_only(worker, remote):
    done, ws_done = make_workspace(worker, remote, branch="work/a")
    failed, ws_failed = make_workspace(worker, remote, branch="work/b")
    finish(worker, done, "done")
    finish(worker, failed, "failed")
    worker.post_job_cleanup(done, now=0.0)
    worker.post_job_cleanup(failed, now=0.0)
    assert worker.sweep_workspace_cleanup(now=1.0, pressure=True) == 1
    assert not ws_done.exists()
    assert ws_failed.exists()


def test_continuation_is_a_new_job_with_its_own_workspace(worker, remote):
    """A doctor continuation never names a workspace: it is a new job id, cloned
    fresh from the pushed branch. Removing the parent's checkout cannot touch it."""
    from hive.workers import doctor_remediation as dr

    parent, ws_parent = make_workspace(worker, remote)
    row = dict(parent, kind="fix:x", base_branch="main", project="p", status="needs-review")
    spec = dr.grind_spec(row, {}, 1, "deepseek-flash")
    assert "id" not in spec
    assert not {"workspace", "workdir", "workspace_preserved"} & set(spec)
    assert spec["parent_job_id"] == parent["id"]
    child_id = str(uuid.uuid4())
    child, ws_child = make_workspace(worker, remote, branch=parent["head_branch"] + "-c", job_id=child_id)
    finish(worker, parent)
    worker.post_job_cleanup(parent, now=0.0)
    worker.sweep_workspace_cleanup(now=10**9)
    assert not ws_parent.exists()
    assert ws_child.exists() and (ws_child / "target").exists()


def test_same_id_reclaimed_and_recloned_is_never_deleted_by_the_old_schedule(worker, remote, tmp_path):
    """A retry of the SAME job id on this host moves the old checkout aside
    (``_rescue_workspace``) and clones afresh at the same path. The old
    schedule must not delete the live clone, even with no stub cancel."""
    job, ws = make_workspace(worker, remote)
    finish(worker, job)
    worker.post_job_cleanup(job, now=0.0)
    ws.rename(tmp_path / "moved-aside")
    subprocess.run(["git", "clone", "-q", remote, str(ws)], check=True)
    (ws / "in-progress").mkdir()
    assert worker.sweep_workspace_cleanup(now=10**9) == 0
    assert (ws / "in-progress").exists()
    stub = stub_of(worker, job)
    assert stub["state"] == "deleted" and "superseded" in stub["note"]


def test_claim_cancels_the_old_schedule(worker, remote):
    job, ws = make_workspace(worker, remote)
    finish(worker, job)
    worker.post_job_cleanup(job, now=0.0)
    stub = Path(worker._clean_dir()) / f"{job['id']}.json"
    assert stub.exists()
    worker.forget_cleanup(job["id"])
    assert not stub.exists()
    assert worker.sweep_workspace_cleanup(now=10**9) == 0
    assert ws.exists()


# ── containment ──────────────────────────────────────────────────────────────


def test_symlinked_workspace_name_is_never_followed(worker, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "precious").write_text("keep")
    jid = str(uuid.uuid4())
    (Path(worker.WORKSPACE_ROOT) / jid).symlink_to(outside)
    assert worker.job_workspace(jid) is None
    finish(worker, {"id": jid})
    assert worker.post_job_cleanup({"id": jid, "repo": "graeae-hive"}, now=0.0) is None
    assert worker.safe_rmtree(str(Path(worker.WORKSPACE_ROOT) / jid), worker.WORKSPACE_ROOT) is False
    assert (outside / "precious").exists()


@pytest.mark.parametrize("bad", ["../x", "/etc", "not-a-uuid", ""])
def test_job_ids_that_are_paths_name_no_workspace(worker, bad):
    assert worker.job_workspace(bad) is None


def test_safe_rmtree_refuses_outside_root_and_the_root_itself(worker, tmp_path):
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    assert worker.safe_rmtree(str(outside), worker.WORKSPACE_ROOT) is False
    assert worker.safe_rmtree(worker.WORKSPACE_ROOT, worker.WORKSPACE_ROOT) is False
    assert outside.exists() and Path(worker.WORKSPACE_ROOT).exists()


def test_symlinks_inside_a_workspace_are_unlinked_not_followed(worker, remote, tmp_path):
    outside = tmp_path / "outside-data"
    outside.mkdir()
    (outside / "precious").write_text("keep")
    job, ws = make_workspace(worker, remote)
    # an ignored heavy dir that is a symlink out of the workspace, and a link
    # to the outside dir inside a real ignored dir
    (ws / "target").rename(ws / "target-real")
    (ws / "target").symlink_to(outside)
    (ws / "node_modules").mkdir()
    (ws / "node_modules" / "escape").symlink_to(outside)
    (ws / ".gitignore").write_text("target\ntarget-real/\nnode_modules/\n")
    git(ws, "commit", "-q", "-am", "ignore")
    git(ws, "push", "-q", "origin", job["head_branch"])
    finish(worker, job)
    assert worker.post_job_cleanup(job, now=0.0)["state"] == "scheduled"
    assert (outside / "precious").exists()
    assert not (ws / "node_modules").exists()
    worker.sweep_workspace_cleanup(now=10**9)
    assert not ws.exists()
    assert (outside / "precious").exists()


# ── disk gate ────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "pct,free_gb,full",
    [(95.0, 500.0, True), (50.0, 10.0, True), (92.0, 15.0, False), (60.0, 100.0, False)],
)
def test_disk_full_thresholds(worker, monkeypatch, pct, free_gb, full):
    monkeypatch.setattr(worker, "disk_usage", lambda path=None: (pct, int(free_gb * GIB)))
    reason = worker.disk_full()
    assert bool(reason) is full
    if full:
        assert "% used" in reason and "GB free" in reason


def test_disk_usage_reads_the_workspace_filesystem(worker):
    pct, avail = worker.disk_usage()
    assert 0.0 <= pct <= 100.0 and avail > 0


def test_gate_trip_sweeps_runs_reaper_once_and_clears(worker, monkeypatch, tmp_path):
    state = {"pct": 97.0}
    monkeypatch.setattr(worker, "disk_usage", lambda path=None: (state["pct"], 5 * GIB))
    log = tmp_path / "reaper.log"
    reaper = tmp_path / "ncz-scratch-reaper"
    reaper.write_text(f'#!/bin/sh\necho "$@" >> {log}\n')
    reaper.chmod(0o755)
    monkeypatch.setattr(worker, "REAPER_BIN", str(reaper))
    sweeps = []
    real_sweep = worker.sweep_workspace_cleanup

    def sweep(now=None, *, pressure=False):
        sweeps.append(pressure)
        state["pct"] = 40.0
        monkeypatch.setattr(worker, "disk_usage", lambda path=None: (state["pct"], 500 * GIB))
        return real_sweep(now, pressure=pressure)

    monkeypatch.setattr(worker, "sweep_workspace_cleanup", sweep)
    assert worker.disk_gate(now=100.0) == ""
    assert sweeps == [True]
    assert log.read_text().split() == ["--apply"]


def test_gate_stays_shut_and_does_not_free_again_unless_asked(worker, monkeypatch, tmp_path):
    monkeypatch.setattr(worker, "disk_usage", lambda path=None: (97.0, 5 * GIB))
    calls = []
    monkeypatch.setattr(worker, "sweep_workspace_cleanup", lambda now=None, pressure=False: calls.append("s"))
    monkeypatch.setattr(worker, "run_scratch_reaper", lambda now=None: calls.append("r"))
    assert worker.disk_gate(free_space=False)
    assert calls == []
    assert worker.disk_gate(free_space=True)
    assert calls == ["s", "r"]


def test_reaper_runs_at_most_once_per_interval_per_host(worker, monkeypatch, tmp_path):
    log = tmp_path / "reaper.log"
    reaper = tmp_path / "ncz-scratch-reaper"
    reaper.write_text(f"#!/bin/sh\necho run >> {log}\n")
    reaper.chmod(0o755)
    monkeypatch.setattr(worker, "REAPER_BIN", str(reaper))
    assert worker.run_scratch_reaper() == 0
    assert worker.run_scratch_reaper() is None
    assert log.read_text().count("run") == 1


def test_missing_reaper_is_not_an_error(worker, monkeypatch):
    monkeypatch.setattr(worker, "REAPER_BIN", "definitely-not-installed-reaper")
    assert worker.run_scratch_reaper() is None


def test_heartbeat_publishes_disk_full(worker, monkeypatch):
    sent = []
    monkeypatch.setattr(worker, "disk_full", lambda path=None: "disk 97% used, 5.0 GB free")
    monkeypatch.setattr(worker, "build_busy", lambda now=None: "")
    monkeypatch.setattr(worker, "HEARTBEAT_INTERVAL", 0)
    monkeypatch.setattr(worker, "_urn", "urn:agent:zeroclaw:h:1")

    def http(method, path, body=None, timeout=None):
        sent.append(body)
        worker._running = False
        return 200, {}

    monkeypatch.setattr(worker, "_http", http)
    worker.heartbeat_loop()
    assert sent[0]["metadata"]["disk_full"] == "disk 97% used, 5.0 GB free"


# ── workspace creation preflight ─────────────────────────────────────────────


def test_space_preflight_refuses_when_clone_would_cross_the_floor(worker, monkeypatch):
    job = {"id": str(uuid.uuid4()), "repo": "graeae-hive"}
    monkeypatch.setattr(worker, "disk_usage", lambda path=None: (50.0, 16 * GIB))
    err = worker.workspace_space_error(job)
    assert err.startswith("disk_full:") and "graeae-hive" in err and "HIVE_WORKER_MIN_FREE_GB" in err
    monkeypatch.setattr(worker, "disk_usage", lambda path=None: (50.0, 18 * GIB))
    assert worker.workspace_space_error(job) == ""


def test_space_preflight_measures_the_workdir_filesystem(worker, monkeypatch, tmp_path):
    """The gate reads the filesystem the clone will actually land on.

    A test (or a deployment) whose WORKSPACE_ROOT lives on a tmpfs /
    dedicated disk must not be refused because of space left on the root
    filesystem where ``WORKSPACE_ROOT`` was resolved at import time. The
    default call (``workdir=None``) keeps probing WORKSPACE_ROOT verbatim.
    """
    job = {"id": str(uuid.uuid4()), "repo": "graeae-hive"}
    calls = []

    def disk_usage(path=None):
        calls.append(path)
        return (50.0, 2 * GIB)  # below the floor: refusal either way

    monkeypatch.setattr(worker, "disk_usage", disk_usage)
    workdir = str(tmp_path / job["id"])
    assert worker.workspace_space_error(job, workdir=workdir).startswith("disk_full:")
    assert calls == [str(tmp_path)], "the workdir's filesystem must be the one measured"

    # Default call: unchanged live behaviour, WORKSPACE_ROOT itself.
    calls.clear()
    assert worker.workspace_space_error(job).startswith("disk_full:")
    assert calls == [worker.WORKSPACE_ROOT]


def test_space_preflight_probes_an_existing_ancestor_of_a_missing_workdir(worker, monkeypatch):
    """The gate runs BEFORE the clone creates WORKSPACE_ROOT/<job_id>.

    The preflight must therefore never statvfs a not-yet-existing directory
    (FileNotFoundError, which the gate would misreport as 'cannot stat' and
    bounce every freshly claimed job). It measures the nearest existing
    ancestor -- the pre-existing WORKSPACE_ROOT, same filesystem -- instead.
    """
    job = {"id": str(uuid.uuid4()), "repo": "graeae-hive"}
    workdir = str(Path(worker.WORKSPACE_ROOT) / job["id"])
    assert not os.path.exists(workdir)  # fresh claim: the clone would create it
    calls = []
    monkeypatch.setattr(worker, "disk_usage", lambda path=None: (calls.append(path), (50.0, 18 * GIB))[1])

    # Plenty of space: no refusal, and the probe was the existing root, not
    # the missing workdir.
    assert worker.workspace_space_error(job, workdir=workdir) == ""
    assert calls == [os.path.realpath(worker.WORKSPACE_ROOT)]
    # And with space short, the same probe drives the refusal.
    monkeypatch.setattr(worker, "disk_usage", lambda path=None: (50.0, 2 * GIB))
    assert worker.workspace_space_error(job, workdir=workdir).startswith("disk_full:")


def test_run_job_releases_before_cloning_when_disk_is_short(worker, monkeypatch, remote):
    jid = str(uuid.uuid4())
    job = {"id": jid, "repo": "graeae-hive", "kind": "fix:x", "head_branch": "work/y"}
    monkeypatch.setattr(worker, "resolve_repo_url", lambda j: remote)
    monkeypatch.setattr(worker, "private_remote_failure", lambda j, u: None)
    monkeypatch.setattr(worker, "disk_usage", lambda path=None: (50.0, 1 * GIB))
    patches = []
    monkeypatch.setattr(worker, "_http", lambda m, p, body=None, timeout=None: (patches.append(body), (200, {}))[1])
    worker.run_job(job)
    assert not (Path(worker.WORKSPACE_ROOT) / jid).exists()
    assert len(patches) == 1
    assert patches[0]["status"] == "queued"
    assert patches[0]["result"]["failure_reason"] == "disk_full"
    assert patches[0]["result"]["worker_error"].startswith("disk_full:")
