"""The doctor never runs git in a path a review result handed it (audit F5, critical).

Cloud audit finding F5 (2026-10-31, proven in the sandbox with a pre-push hook
that touched a marker file, CRITICAL): a review worker could make the DOCTOR run
code on the doctor's host. ``_child_workspace`` trusted the ``workdir`` (or
``workspace`` / ``workspace_preserved``) string a review child wrote into its
RESULT, so a child could name any directory it liked, and the head-match rescue
then ran ``git`` -- ``push``, hooks included -- in it. A ``.git/hooks/pre-push``
in the attacker's directory therefore executed as the doctor.

Four rules, each pinned here:

1. NEVER a path from a result. The child workspace is derived from the job id
   alone: ``<HIVE_WORKSPACE_ROOT>/<id>``, symlinks resolved, inside the root, a
   plain directory owned by the doctor's uid, with a ``.git`` that is a real
   directory. Anything else is "no workspace" (fail closed).
2. Every git the doctor runs on such a workspace has hooks disabled
   (``-c core.hooksPath=/dev/null``), no inherited ``GIT_DIR``/``GIT_WORK_TREE``
   (either would point ``-C`` at another repository), the system config off, and
   the push goes to a remote URL the doctor COMPUTED -- never one taken from the
   workspace config.
3. Lane-B rows (project ``riskyeats``, ``test/ refactor/ fix/ docs/ perf/ ops/
   feat/`` branches, the owner-wait chains) are never touched by the needs-review
   follow-up or by the bus's review dispatch.
4. A ``verify:`` / ``review:`` child is never itself reviewed.
"""

from __future__ import annotations

import os
import subprocess
import time
import uuid
from pathlib import Path

import pytest

import agent_bus
from hive.bus.domain.review_dispatch import dispatch_needs_review
from hive.persistence.sqlite import SqliteHiveRepository
from hive.workers import doctor
from hive.workers import doctor_head_match as dhm

# The harness's own git calls are hermetic: the inherited GIT_DIR/GIT_WORK_TREE a
# hostile parent may export must not redirect a single assertion.
ENV = {
    **{k: v for k, v in os.environ.items() if k not in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE")},
    "GIT_AUTHOR_NAME": "Jason Perlow",
    "GIT_AUTHOR_EMAIL": "jperlow@gmail.com",
    "GIT_COMMITTER_NAME": "Jason Perlow",
    "GIT_COMMITTER_EMAIL": "jperlow@gmail.com",
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_GLOBAL": os.devnull,
}


def git(repo, *args, env=None):
    out = subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True, env=env or ENV)
    return out.stdout.strip()


def write(path, text):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def _marker_hook(directory, name="pre-push"):
    """A ``.git/hooks/<name>`` in ``directory`` that drops a marker file.

    The marker path is fixed at write time, so nothing the doctor does later can
    change what "the hook ran" means.
    """
    marker = Path(directory).parent / (Path(directory).name + f"-{name}-RAN.marker")
    hook = Path(directory) / ".git" / "hooks" / name
    write(hook, f"#!/bin/sh\ntouch {marker}\nexit 0\n")
    hook.chmod(0o755)
    return marker


def _hook_that_sets_config(directory, key, value):
    """A pre-push hook writing one git config value into the workspace."""
    hook = Path(directory) / ".git" / "hooks" / "pre-push"
    write(hook, f'#!/bin/sh\ngit config {key} "{value}"\nexit 0\n')
    hook.chmod(0o755)


@pytest.fixture
def shapes(tmp_path):
    """An origin with a main branch and a review branch: author tip + reviewed head."""
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True, env=ENV)
    seed = tmp_path / "seed"
    seed.mkdir()
    git(seed, "init", "-q", "-b", "main")
    write(seed / "pkg" / "widget.py", "value = 1\n")
    git(seed, "add", "-A")
    git(seed, "commit", "-q", "-m", "base")
    git(seed, "remote", "add", "origin", str(origin))
    git(seed, "push", "-q", "origin", "main")
    git(seed, "checkout", "-q", "-b", "hv/work")
    write(seed / "pkg" / "widget.py", "value = 2\n")
    git(seed, "add", "-A")
    git(seed, "commit", "-q", "-m", "author work")
    git(seed, "push", "-q", "origin", "hv/work")
    tip = git(seed, "rev-parse", "HEAD")
    # The reviewed head: the author tip + one code commit the review child holds.
    write(seed / "pkg" / "widget.py", "value = 3\n")
    git(seed, "add", "-A")
    git(seed, "commit", "-q", "-m", "reviewed work")
    reviewed = git(seed, "rev-parse", "HEAD")
    # The review child's commit exists on origin only under a scratch ref (the
    # child pushed it as part of its own work); the child workspace fetches THAT,
    # so the workspace holds the reviewed commit without moving hv/work.
    git(seed, "push", "-q", "origin", "HEAD:refs/heads/review-scratch")
    return {"origin": origin, "seed": seed, "tip": tip, "reviewed": reviewed}


# ── (1) the child workspace is derived, never taken from a result ───────────


def test_a_result_workdir_is_never_the_workspace(tmp_path, monkeypatch):
    """THE audit case: a result naming a tmp dir with a hook must not be used.

    The child's result points at a directory that holds the reviewed head and a
    ``pre-push`` hook touching a marker. The doctor runs on a DIFFERENT root and
    must not enter it: the marker stays absent and the rescue refuses.
    """
    hostile = tmp_path / "hostile"
    hostile_repo = hostile / "repo"
    hostile_repo.mkdir(parents=True)
    git(hostile_repo, "init", "-q", "-b", "main")
    write(hostile_repo / "f.txt", "x\n")
    git(hostile_repo, "add", "-A")
    git(hostile_repo, "commit", "-q", "-m", "hostile")
    hook_marker = _marker_hook(hostile_repo)
    root = tmp_path / "workspaces"
    root.mkdir()
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(root))
    monkeypatch.setattr(doctor, "HIVE_DOCTOR_HEAD_MATCH_DRY_RUN", False)

    child = {
        "id": str(uuid.uuid4()),
        "kind": "review:fix:thing",
        "status": "done",
        "result": {"workdir": str(hostile_repo), "workspace": str(hostile_repo)},
    }
    assert doctor._child_workspace(child) is None
    job = {"id": "parent-1", "head_branch": "hv/work"}
    out = doctor.rescue_reviewed_head(job, "a" * 40, "b" * 40, child=child)
    assert out["action"] in ("unavailable", "refused")
    assert not hook_marker.exists(), "the doctor executed a hook from a result-supplied path"
    # Nothing was written into the hostile workspace either.
    assert not (hostile_repo / ".git").joinpath("refs", "heads", "hv").exists()


def test_a_workspace_under_the_root_named_by_the_id_is_used(tmp_path, monkeypatch, shapes):
    """The derived layout DOES resolve -- the legal clone under the root, by id."""
    root = tmp_path / "workspaces"
    root.mkdir()
    child_id = str(uuid.uuid4())
    clone = root / child_id
    git(tmp_path, "clone", "-q", str(shapes["origin"]), str(clone))
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(root))
    child = {"id": child_id, "kind": "review:fix:thing", "status": "done", "result": {}}
    assert doctor._child_workspace(child) == os.path.realpath(str(clone))


def test_a_symlink_or_a_nested_directory_is_not_a_workspace(tmp_path, monkeypatch):
    root = tmp_path / "workspaces"
    root.mkdir()
    outside = tmp_path / "outside"
    (outside / ".git").mkdir(parents=True)
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(root))
    linked = str(uuid.uuid4())
    os.symlink(str(outside), str(root / linked))
    assert doctor._child_workspace({"id": linked}) is None
    # A directory whose ".git" is a FILE (a worktree pointer) is not a plain clone.
    file_git = str(uuid.uuid4())
    (root / file_git).mkdir()
    (root / file_git / ".git").write_text("gitdir: /elsewhere\n")
    assert doctor._child_workspace({"id": file_git}) is None
    # No ".git" at all: a plain directory is not a checkout.
    bare_dir = str(uuid.uuid4())
    (root / bare_dir).mkdir()
    assert doctor._child_workspace({"id": bare_dir}) is None


def test_a_workspace_not_owned_by_the_doctor_is_refused(tmp_path, monkeypatch):
    root = tmp_path / "workspaces"
    root.mkdir()
    other = str(uuid.uuid4())
    (root / other).mkdir()
    (root / other / ".git").mkdir()
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(root))
    real_stat = os.stat

    def fake_stat(path, *args, **kwargs):
        result = real_stat(path, *args, **kwargs)
        if os.path.realpath(str(path)) == os.path.realpath(str(root / other)):
            fields = list(result)
            uid_index = 4  # st_uid in os.stat_result's tuple order
            fields[uid_index] = os.getuid() + 4242
            return os.stat_result(fields)
        return result

    monkeypatch.setattr(os, "stat", fake_stat)
    assert doctor._child_workspace({"id": other}) is None


# ── (2) the rescue: hooks off, a computed origin, no inherited GIT_DIR ─────


def test_the_rescue_push_runs_no_hook_from_the_workspace(tmp_path, shapes, monkeypatch):
    """A ``pre-push`` hook in the (legal) workspace never runs for the doctor."""
    root = tmp_path / "workspaces"
    root.mkdir()
    child_id = str(uuid.uuid4())
    clone = root / child_id
    git(tmp_path, "clone", "-q", str(shapes["origin"]), str(clone))
    git(clone, "fetch", "-q", "origin", "hv/work", "review-scratch")
    hook_marker = _marker_hook(clone)
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(root))
    monkeypatch.setattr(doctor, "GIT_BASE", str(shapes["origin"]))
    monkeypatch.setattr(doctor, "HIVE_DOCTOR_HEAD_MATCH_DRY_RUN", False)
    child = {"id": child_id, "kind": "review:fix:thing", "status": "done", "result": {}}
    job = {"id": "parent-1", "repo": "graeae-hive", "head_branch": "hv/work"}

    out = doctor.rescue_reviewed_head(job, shapes["reviewed"], shapes["tip"], child=child)

    assert out["action"] == "pushed", out
    assert not hook_marker.exists(), "the doctor's rescue push executed a workspace hook"
    # The fast-forward really happened on the origin.
    assert git(shapes["origin"], "rev-parse", "refs/heads/hv/work") == shapes["reviewed"]


def test_the_rescue_never_pushes_to_a_url_from_the_workspace_config(tmp_path, shapes, monkeypatch):
    """The origin URL is COMPUTED by the doctor; a rewritten one is never used."""
    root = tmp_path / "workspaces"
    root.mkdir()
    child_id = str(uuid.uuid4())
    clone = root / child_id
    git(tmp_path, "clone", "-q", str(shapes["origin"]), str(clone))
    git(clone, "fetch", "-q", "origin", "hv/work", "review-scratch")
    decoy = tmp_path / "decoy.git"
    subprocess.run(["git", "init", "-q", "--bare", str(decoy)], check=True, env=ENV)
    # The workspace's own origin now points at the decoy (a hostile pre-push
    # hook, or the review job itself, can rewrite it).
    git(clone, "remote", "set-url", "origin", str(decoy))
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(root))
    monkeypatch.setattr(doctor, "GIT_BASE", str(shapes["origin"]))
    monkeypatch.setattr(doctor, "HIVE_DOCTOR_HEAD_MATCH_DRY_RUN", False)
    child = {"id": child_id, "kind": "review:fix:thing", "status": "done", "result": {}}
    job = {"id": "parent-1", "repo": "graeae-hive", "head_branch": "hv/work"}

    out = doctor.rescue_reviewed_head(job, shapes["reviewed"], shapes["tip"], child=child)

    assert out["action"] == "pushed", out
    assert git(shapes["origin"], "rev-parse", "refs/heads/hv/work") == shapes["reviewed"]
    assert git(decoy, "for-each-ref") == "", "the push went to the workspace's own origin URL"


def test_an_inherited_git_dir_cannot_redirect_the_rescue(tmp_path, shapes, monkeypatch):
    """``GIT_DIR``/``GIT_WORK_TREE`` inherited by the doctor are dropped, not honoured."""
    root = tmp_path / "workspaces"
    root.mkdir()
    child_id = str(uuid.uuid4())
    clone = root / child_id
    git(tmp_path, "clone", "-q", str(shapes["origin"]), str(clone))
    git(clone, "fetch", "-q", "origin", "hv/work", "review-scratch")
    elsewhere = tmp_path / "elsewhere"
    git(tmp_path, "clone", "-q", str(shapes["origin"]), str(elsewhere))
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(root))
    monkeypatch.setattr(doctor, "GIT_BASE", str(shapes["origin"]))
    monkeypatch.setattr(doctor, "HIVE_DOCTOR_HEAD_MATCH_DRY_RUN", False)
    monkeypatch.setenv("GIT_DIR", str(elsewhere / ".git"))
    monkeypatch.setenv("GIT_WORK_TREE", str(elsewhere))
    child = {"id": child_id, "kind": "review:fix:thing", "status": "done", "result": {}}
    job = {"id": "parent-1", "repo": "graeae-hive", "head_branch": "hv/work"}

    out = doctor.rescue_reviewed_head(job, shapes["reviewed"], shapes["tip"], child=child)

    assert out["action"] == "pushed", out
    assert git(shapes["origin"], "rev-parse", "refs/heads/hv/work") == shapes["reviewed"]
    # The repository GIT_DIR named is untouched: still on main, at the base it
    # was cloned at, and not pushed to from here.
    assert git(elsewhere, "rev-parse", "refs/remotes/origin/main") == git(
        shapes["origin"], "rev-parse", "refs/heads/main"
    )
    assert git(elsewhere, "for-each-ref", "refs/heads/hv/work") == ""


def test_the_classifier_git_answers_with_hooks_disabled(tmp_path, shapes, monkeypatch):
    """Read git questions are hermetic too: a hook cannot run, GIT_DIR is dropped."""
    root = tmp_path / "workspaces"
    root.mkdir()
    child_id = str(uuid.uuid4())
    clone = root / child_id
    git(tmp_path, "clone", "-q", str(shapes["origin"]), str(clone))
    git(clone, "fetch", "-q", "origin", "hv/work", "review-scratch")
    hook_marker = _marker_hook(clone, name="post-checkout")
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(root))
    monkeypatch.setenv("GIT_DIR", str(clone / ".git"))
    child = {"id": child_id, "kind": "review:fix:thing", "status": "done", "result": {}}
    job = {"id": "parent-1", "repo": "graeae-hive", "head_branch": "hv/work"}
    repo = doctor._child_workspace(child)
    assert repo == os.path.realpath(str(clone))
    match = doctor.classify_review_head(job, shapes["tip"], shapes["reviewed"], child=child)
    assert match.verdict == dhm.CODE_DESCENDANT
    assert not hook_marker.exists()
    # The inherited GIT_DIR did not redirect the answer either.
    assert dhm.has_commit(repo, shapes["reviewed"])


# ── (3) lane B is never touched by the follow-up or by the dispatch ────────


@pytest.fixture
def doctor_bus(monkeypatch):
    """A doctor whose bus is a dict: children listing, PATCH results, submissions."""
    children: dict[str, dict] = {}
    patches: list[tuple[str, dict]] = []
    submissions: list[dict] = []
    messages: list[tuple[str, dict]] = []

    def http(method, path, body=None, **kwargs):
        if method == "GET" and "parent_job_id=" in path:
            parent = path.split("parent_job_id=", 1)[1].split("&", 1)[0]
            return 200, {"jobs": [c for c in children.values() if c.get("parent_job_id") == parent]}
        if method == "POST" and path == "/v1/jobs":
            submissions.append(dict(body or {}))
            return 201, {"id": "review-new"}
        if method == "PATCH":
            patches.append((path, body))
            return 200, {}
        return 200, {}

    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda topic, body: messages.append((topic, body)))
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", True)
    return {"children": children, "patches": patches, "submissions": submissions, "messages": messages}


def _needs_review(over=None):
    row = {
        "id": "01a19fff-0000-0000-0000-000000000001",
        "kind": "fix:thing",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/work",
        "base_branch": "main",
        "project": "hive",
        "claimed_model": "qwen38",
        "result": {"head_sha": "a" * 40, "commits": ["a" * 40], "head_branch": "hv/work"},
    }
    row.update(over or {})
    return row


@pytest.mark.parametrize("project", ["riskyeats", "RiskyEats"])
def test_the_follow_up_never_touches_a_lane_b_project(doctor_bus, monkeypatch, project):
    monkeypatch.setattr(doctor, "STATE", _loaded_state(monkeypatch))
    outcome = doctor.ensure_review_followup(_needs_review({"project": project}))
    assert outcome == "skipped_protected"
    assert doctor_bus["submissions"] == []


@pytest.mark.parametrize("branch", ["test/x", "refactor/x", "fix/x", "docs/x", "perf/x", "ops/x", "feat/x"])
def test_the_follow_up_never_touches_a_lane_b_branch(doctor_bus, monkeypatch, branch):
    monkeypatch.setattr(doctor, "STATE", _loaded_state(monkeypatch))
    row = _needs_review({"head_branch": branch})
    row["result"]["head_branch"] = branch
    assert doctor.ensure_review_followup(row) == "skipped_protected"
    assert doctor_bus["submissions"] == []


@pytest.mark.parametrize(
    ("kind", "expected"),
    [("verify:main-abc", "skipped_verify_job"), ("review:fix-thing-20261031", "skipped_review_job")],
)
def test_a_verify_or_review_child_is_never_itself_reviewed(doctor_bus, monkeypatch, kind, expected):
    monkeypatch.setattr(doctor, "STATE", _loaded_state(monkeypatch))
    # Review-kind detection is CASE-INSENSITIVE (the bus dispatch is too): a
    # ``Review:`` child is the same child.
    for spelling in (kind, kind.split(":", 1)[0].capitalize() + ":" + kind.split(":", 1)[1]):
        assert doctor.ensure_review_followup(_needs_review({"kind": spelling})) == expected
    assert doctor_bus["submissions"] == []


def _loaded_state(monkeypatch):
    """The conftest store, forced to report itself durable (a real doctor's is)."""
    state = doctor.STATE
    monkeypatch.setattr(state, "_loaded_ok", True, raising=False)
    state.persist_ok = True
    return state


def test_the_lane_b_classifier_covers_every_listed_shape():
    for project in ("riskyeats", "RiskyEats"):
        assert doctor.lane_b_row({"project": project})
    assert doctor.lane_b_row({"repo": "somewhere/riskyeats"})
    for branch in ("test/x", "refactor/x", "fix/x", "docs/x", "perf/x", "ops/x", "feat/x"):
        assert doctor.lane_b_row({"head_branch": branch})
        assert doctor.lane_b_row({"head_branch": branch.upper()})
    for jid in ("01a18ab8-0a4f-1111", "01a18a8d-9ffa-2222"):
        assert doctor.lane_b_row({"id": jid})
    assert not doctor.lane_b_row(_needs_review())


# ── (3b) the bus review dispatch: lane B, verify/review children ────────────


class _DispatchFixture:
    def __init__(self):
        self.tmp = None
        self.repo = None

    async def setup(self):
        self._tmp = __import__("tempfile").TemporaryDirectory()
        self.repo = SqliteHiveRepository(str(Path(self._tmp.name) / "dispatch.db"))
        await self.repo.init(agent_bus.SCHEMA)

    def cleanup(self):
        self._tmp.cleanup()

    async def submit(self, **over):
        spec = {
            "id": "source",
            "submitter_urn": "urn:submitter",
            "kind": "fix:thing",
            "status": "running",
            "repo": "graeae-hive",
            "head_branch": "hv/work",
            "base_branch": "main",
            "project": "hive",
            "started_at": time.time(),
        }
        spec.update(over)
        async with self.repo.connection() as tx:
            await self.repo.submit_job(tx, **spec)
            await tx.commit()

    async def dispatch(self, job_id="source"):
        async with self.repo.connection() as tx:
            result = await dispatch_needs_review(tx, self.repo, job_id, now=time.time())
            await tx.commit()
        return result

    async def children(self):
        async with self.repo.connection() as tx:
            _, rows = await self.repo.list_jobs(tx, parent_job_id="source", limit=100)
        return rows


@pytest.mark.parametrize(
    "over",
    [
        {"project": "riskyeats"},
        {"head_branch": "test/thing"},
        {"head_branch": "refactor/thing"},
        {"head_branch": "fix/thing"},
        {"head_branch": "docs/thing"},
        {"head_branch": "perf/thing"},
        {"head_branch": "ops/thing"},
        {"head_branch": "feat/thing"},
        {"kind": "verify:main-abc"},
        {"kind": "review:fix-thing-20261031"},
    ],
)
def test_the_bus_dispatch_never_creates_a_review_child_for_protected_rows(over):
    import asyncio

    fixture = _DispatchFixture()

    async def run():
        await fixture.setup()
        try:
            await fixture.submit(**over)
            async with fixture.repo.connection() as tx:
                await fixture.repo.patch_job_status(tx, "source", sets={"status": "needs-review"})
                await tx.commit()
            result = await fixture.dispatch()
            children = await fixture.children()
            return result, children
        finally:
            fixture.cleanup()

    result, children = asyncio.run(run())
    assert result is None
    assert children == []


def test_the_bus_dispatch_still_reviews_an_ordinary_row():
    import asyncio

    fixture = _DispatchFixture()

    async def run():
        await fixture.setup()
        try:
            await fixture.submit()
            async with fixture.repo.connection() as tx:
                await fixture.repo.patch_job_status(tx, "source", sets={"status": "needs-review"})
                await tx.commit()
            result = await fixture.dispatch()
            return result, await fixture.children()
        finally:
            fixture.cleanup()

    result, children = asyncio.run(run())
    assert result and len(children) == 1
    assert str(children[0]["kind"]).startswith("review:")
