"""Refresh amplification (live 2026-11-07): a clean, approved, not-fast-forward branch gets no refresh job.

Measured 03:55 ET: 120 of 127 queued jobs were ``[refresh]`` build jobs. The lanes only fast-forward, so every
move of a lane target made every approved branch "not a fast-forward" and queued a 30-minute authoring loop
per branch to merge the target in, even when ``git merge-tree`` merges it without a conflict.

The decision (``live_mergetrain.merge``) is tested with a fake port; the SSH port's merge-commit path is
tested against real git on temporary bare repositories with the ssh hop replaced by a local shell.

2026-11-07 (lane merge policy): a merge commit is written only on a ``merge_policy = auto`` lane and only
after the merged tree passed (tests/cp/test_lane_merge_policy_20261107.py). On these ``approval``-lane
entries a clean branch waits (``clean_merge_commit_off``) whatever ``HIVE_CP_MERGE_COMMIT`` says.
"""

from __future__ import annotations

import asyncio
import os
import subprocess

import pytest

from hive.cp import live_mergetrain, live_registry

OLD = "a" * 40
HEAD = "b" * 40
MERGED = "c" * 40
TARGET = "deploy/integrate-20261017"


class FakePort:
    def __init__(self, *, clean=True, green=True, secrets=True, cas_loss=False):
        self.calls = []
        self.clean = clean
        self.green = green
        self.secrets = secrets
        self.cas_loss = cas_loss

    def current(self, repo, ref):
        self.calls.append(("current", ref))
        return OLD if ref == TARGET else HEAD

    def is_ancestor(self, repo, ancestor, descendant):
        self.calls.append(("is_ancestor", ancestor, descendant))
        return False  # the target moved past the branch, and the branch is not merged

    def suite_green(self, repo, tip):
        self.calls.append(("suite_green", tip))
        return self.green

    def secrets_clean(self, repo, base, head):
        self.calls.append(("secrets_clean", base, head))
        return self.secrets

    def merge_clean(self, repo, target_sha, head_sha):
        self.calls.append(("merge_clean", target_sha, head_sha))
        return self.clean

    def fast_forward(self, repo, target, head, expected_old):  # pragma: no cover - never reached here
        raise AssertionError("a not-fast-forward branch is never fast-forwarded")

    def merge_commit(self, repo, target, head, expected_old, *, branch):
        self.calls.append(("merge_commit", target, head, expected_old, branch))
        if self.cas_loss:
            raise live_mergetrain.MergeConflict("cannot lock ref: is at X but expected Y")
        return MERGED


class _FastForwardPort(FakePort):
    """A target that already contains ``head``: the fast-forward write path."""

    def is_ancestor(self, repo, ancestor, descendant):
        self.calls.append(("is_ancestor", ancestor, descendant))
        return True

    def fast_forward(self, repo, target, head, expected_old):
        self.calls.append(("fast_forward", target, head, expected_old))
        return head


class _Client:
    actor_urn = "urn:agent:test"

    def __init__(self):
        self.specs = []

    def submit_job(self, spec):
        self.specs.append(spec)
        return {"id": f"refresh-{len(self.specs)}"}


@pytest.fixture(autouse=True)
def _clean_state(monkeypatch):
    monkeypatch.delenv(live_mergetrain.MERGE_COMMIT_ENV, raising=False)
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._CLEAN_CACHE.clear()
    yield
    live_mergetrain.set_port(None)
    live_mergetrain._REFRESH_SUBMITTED.clear()
    live_mergetrain._CLEAN_CACHE.clear()


def _entry(**inputs):
    entry = {
        "job_id": "j1",
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "inputs": {
            "repo": "graeae-hive",
            "base_branch": TARGET,
            "lane": "hive",
            "apply": True,
            "approved_by": "auto:non-author-approve",
            "review_approved": True,
        },
        "outcome": {"target": TARGET},
    }
    entry["inputs"].update(inputs)
    return entry


def _row(**facts):
    return {"job_id": "j1", "head_sha": HEAD, "head_branch": "hv/ty-feature", **facts}


def _run(port, entry=None, row=None, client=None):
    live_mergetrain.set_port(port)
    client = client if client is not None else _Client()
    return asyncio.run(live_mergetrain.merge(client, entry or _entry(), row or _row())), client


def _refused(port, entry=None, row=None, client=None):
    client = client if client is not None else _Client()
    with pytest.raises(live_registry.Refused) as exc:
        _run(port, entry, row, client)
    return str(exc.value), client


def _names(port):
    return [c[0] for c in port.calls]


# ---- the decision -----------------------------------------------------------------------------------


def test_an_approval_lane_never_writes_an_unverified_merge_commit_even_with_the_gate_on(monkeypatch):
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
    port = FakePort()
    reason, client = _refused(port)
    assert reason == "clean_merge_commit_off"
    assert client.specs == [], "a clean branch never queues a refresh"
    assert "merge_commit" not in _names(port), "no merge commit without a verified merged tree"


def test_clean_branch_waits_with_no_refresh_when_the_gate_is_off():
    port = FakePort()
    reason, client = _refused(port)
    assert reason == "clean_merge_commit_off"
    assert client.specs == [], "a clean branch never queues a refresh, gate on or off"
    assert "merge_commit" not in _names(port)


@pytest.mark.parametrize("value", ["0", "off", "false", "", "maybe"])
def test_the_gate_is_off_unless_explicitly_on(monkeypatch, value):
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, value)
    assert live_mergetrain.merge_commit_enabled() is False
    reason, _ = _refused(FakePort())
    assert reason == "clean_merge_commit_off"


@pytest.mark.parametrize("gate_on", [True, False])
def test_a_conflicting_branch_keeps_the_refresh_path(monkeypatch, gate_on):
    if gate_on:
        monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
    port = FakePort(clean=False)
    out, client = _run(port)
    assert out["refresh_submitted"] is True
    (spec,) = client.specs
    assert spec["idempotency_key"] == f"refresh:j1:{OLD}" and spec["head_branch"] == "hv/ty-feature"
    assert "merge_commit" not in _names(port)


def test_an_unknown_cleanliness_waits_and_queues_no_refresh(monkeypatch):
    """2026-11-11: "could not answer" is not a conflict. The live train read a refused merge-tree as unknown
    and queued 1261 LLM refreshes in five days for branches git merges cleanly."""
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
    reason, client = _refused(FakePort(clean=None))
    assert reason == "merge_check_unknown" and client.specs == []


def test_a_port_without_the_clean_check_keeps_the_refresh_path():
    port = FakePort()
    port.merge_clean = None  # an older port without the check: today's behaviour
    out, client = _run(port)
    assert out["refresh_submitted"] is True and len(client.specs) == 1


def test_the_refresh_cap_is_unchanged_for_a_conflicting_branch():
    port = FakePort(clean=False)
    reason, client = _refused(port, entry=_entry(refreshes_24h=live_mergetrain.REFRESH_CAP_PER_DAY))
    assert reason == "refresh_cap" and client.specs == []


def test_coalescing_is_unchanged_for_a_conflicting_branch():
    class Coalescing(_Client):
        def submit_job(self, spec):
            self.specs.append(spec)
            return {"id": "refresh-existing", "coalesced": True}

    client = Coalescing()
    for _ in range(live_mergetrain.REFRESH_CAP_PER_DAY + 2):
        out, _ = _run(FakePort(clean=False), client=client)
        assert out["refresh_submitted"] is True and out["coalesced"] is True
    assert not any(live_mergetrain._REFRESH_SUBMITTED.values()), "a coalesced answer takes no cap slot"


def test_lane_b_never_merges_or_refreshes(monkeypatch):
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
    port = FakePort()
    reason, client = _refused(port, entry=_entry(repo="riskyeats"))
    assert reason == "lane_b_excluded" and client.specs == [] and port.calls == []
    reason, _ = _refused(port, row=_row(lane_b_excluded=True))
    assert reason == "lane_b_excluded" and port.calls == []


@pytest.mark.parametrize(
    ("inputs", "reason"),
    [
        ({"approved_by": ""}, "no_approval"),
        ({"review_approved": False}, "no_non_author_approval"),
        ({"apply": False}, "lane_not_applied"),
    ],
)
def test_unapproved_or_unapplied_never_merges(monkeypatch, inputs, reason):
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
    port = FakePort()
    got, client = _refused(port, entry=_entry(**inputs))
    assert got == reason and port.calls == [] and client.specs == []


@pytest.mark.parametrize(("green", "reason"), [(None, "suite_unknown"), (False, "suite_red")])
def test_unverified_never_merges(monkeypatch, green, reason):
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
    port = FakePort(green=green)
    got, client = _refused(port, entry=_entry(merge_policy="auto"))
    assert got == reason and "merge_commit" not in _names(port) and client.specs == []


@pytest.mark.parametrize("secrets", [False, None])
def test_the_secret_gate_guards_the_merge_commit(monkeypatch, secrets):
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
    port = FakePort(secrets=secrets)
    got, _ = _refused(port, entry=_entry(merge_policy="auto"))
    assert got == "secret_gate_not_clean" and "merge_commit" not in _names(port)


def test_a_port_without_the_candidate_methods_never_merges_an_auto_lane(monkeypatch):
    """The fake port here has only the old unverified writer: an auto lane refuses rather than use it."""
    monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
    got, client = _refused(FakePort(), entry=_entry(merge_policy="auto"))
    assert got == "clean_merge_commit_unsupported" and client.specs == []


def test_an_already_merged_branch_is_settled_before_the_clean_check():
    port = FakePort()
    port.is_ancestor = lambda repo, a, d: (port.calls.append(("is_ancestor", a, d)), a == HEAD and d == OLD)[1]
    port.current = lambda repo, ref: OLD if ref == TARGET else HEAD
    out, client = _run(port)
    # 2026-11-11: settled (an executed record the lifecycle reads), not refused every tick
    assert out["merged_settled"] is True and "merge_clean" not in _names(port) and client.specs == []


def test_the_clean_answer_is_cached_per_target_and_head():
    port = FakePort()
    for _ in range(3):
        _refused(port)
    assert _names(port).count("merge_clean") == 1
    port.clean = None  # unknown answers are not cached
    live_mergetrain._CLEAN_CACHE.clear()
    for _ in range(2):
        assert _refused(port)[0] == "merge_check_unknown"  # 2026-11-11: an unknown waits, it never refreshes
    assert _names(port).count("merge_clean") == 3


# ---- the SSH port's git, on real bare repositories ---------------------------------------------------


#: the repository host's forced command (tracked copy): every command line runs through it, as in production
MERGE_PORT_SHELL = os.path.join(os.path.dirname(__file__), "..", "..", "deploy", "argonas", "ncz-merge-port-shell")


class _LocalPort(live_mergetrain.SshMergePort):
    """The SSH port with the ssh hop replaced by the host's forced command run locally: the same command lines."""

    def _argv(self, command: str) -> list[str]:
        return ["env", f"SSH_ORIGINAL_COMMAND={command}", f"NCZ_MERGE_PORT_ROOT={self.root}", "sh", MERGE_PORT_SHELL]


def _git(cwd, *args, env=None):
    full = {**os.environ, "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", **(env or {})}
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True, env=full).stdout.strip()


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
    port = _LocalPort(host="local", root=str(root))
    return {"port": port, "work": work, "root": root, "commit": commit, "ident": ident}


def _sha(bare, ref):
    return _git(bare["root"] / "repo.git", "rev-parse", ref)


def test_real_git_clean_merge_commit(bare):
    port = bare["port"]
    old, head = _sha(bare, "main"), _sha(bare, "feature")
    assert port.is_ancestor("repo", old, head) is False
    assert port.merge_clean("repo", old, head) is True
    new = port.merge_commit("repo", "main", head, old, branch="feature")
    assert new == _sha(bare, "main") and new not in (old, head)
    gd = bare["root"] / "repo.git"
    assert _git(gd, "rev-parse", f"{new}^1") == old, "the target is the first parent"
    assert _git(gd, "rev-parse", f"{new}^2") == head
    assert _git(gd, "log", "-1", "--format=%an <%ae>|%cn <%ce>|%s", new) == (
        "Jason Perlow <jperlow@gmail.com>|Jason Perlow <jperlow@gmail.com>|Merge feature (merge train)"
    )
    assert set(_git(gd, "ls-tree", "--name-only", new).split()) == {"a.txt", "feature.txt", "main.txt"}


def test_real_git_conflict_is_detected_and_nothing_is_written(bare):
    work, commit = bare["work"], bare["commit"]
    _git(work, "checkout", "-q", "feature")
    commit("a.txt", "feature side\n", "feature edits a")
    _git(work, "push", "-q", "origin", "feature")
    _git(work, "checkout", "-q", "main")
    commit("a.txt", "main side\n", "main edits a")
    _git(work, "push", "-q", "origin", "main")
    port = bare["port"]
    old, head = _sha(bare, "main"), _sha(bare, "feature")
    assert port.merge_clean("repo", old, head) is False
    with pytest.raises(live_mergetrain.MergeConflict):
        port.merge_commit("repo", "main", head, old, branch="feature")
    assert _sha(bare, "main") == old, "a conflict writes nothing to the target"


def test_real_git_push_race_is_a_cas_loss(bare):
    port = bare["port"]
    stale, head = _sha(bare, "main"), _sha(bare, "feature")
    work, commit = bare["work"], bare["commit"]
    commit("late.txt", "late\n", "target moves again")
    _git(work, "push", "-q", "origin", "main")
    moved = _sha(bare, "main")
    with pytest.raises(live_mergetrain.MergeConflict):
        port.merge_commit("repo", "main", head, stale, branch="feature")
    assert _sha(bare, "main") == moved, "the CAS lost: the target keeps the racing push"


def test_real_git_unknown_revision_is_unknown_not_conflict(bare):
    port = bare["port"]
    assert port.merge_clean("repo", _sha(bare, "main"), "d" * 40) is None


def test_real_git_conflict_in_a_path_named_connection_is_a_conflict_not_a_transport_failure(bare):
    work, commit = bare["work"], bare["commit"]
    _git(work, "checkout", "-q", "feature")
    commit("connection.py", "feature side\n", "feature adds connection.py")
    _git(work, "push", "-q", "origin", "feature")
    _git(work, "checkout", "-q", "main")
    commit("connection.py", "main side\n", "main adds connection.py")
    _git(work, "push", "-q", "origin", "main")
    port = bare["port"]
    assert port.merge_clean("repo", _sha(bare, "main"), _sha(bare, "feature")) is False


def test_merge_tree_reads_exit_1_as_a_conflict_without_raising(monkeypatch):
    """A ``merge-tree`` conflict (exit 1) is an answer, not an error.

    ``merge-tree --write-tree`` still prints the conflicted tree on exit 1.  ``_merge_tree`` must return
    ``(False, "")`` for it and must never raise ``MergeConflict``; only a transport failure raises, because a
    refactor that lets ``_run`` raise on exit 1 would silently turn every conflict into "unknown" and relegate
    the merge-commit path to never running.
    """

    def port_answering(code, out, monkeypatch):
        # drive the REAL ``_run``: only ``subprocess.run`` is replaced, so a refactor that makes
        # ``_run`` raise on exit 1 is caught here rather than hidden behind a stubbed ``_run``.
        done = live_mergetrain.subprocess.CompletedProcess(args=[], returncode=code, stdout=out, stderr="")
        monkeypatch.setattr(live_mergetrain.subprocess, "run", lambda *a, **k: done)
        return live_mergetrain.SshMergePort(host="example.invalid")

    tree = "e" * 40
    # exit 1 with a conflicted tree first, then the unmerged-entry lines
    assert port_answering(1, f"{tree}\n100644 {'1' * 40} 1\tf\n", monkeypatch)._merge_tree("repo", OLD, HEAD) == (
        False,
        "",
    )
    # exit 0 is a clean merge and yields the tree
    assert port_answering(0, tree, monkeypatch)._merge_tree("repo", OLD, HEAD) == (True, tree)
    # exit 1 with no tree is unknown (an unknown revision), never read as a conflict
    assert port_answering(1, "not something we can merge", monkeypatch)._merge_tree("repo", OLD, HEAD) == (None, "")
    # a leading message line does not hide the tree that follows it
    assert port_answering(1, f"warning: something\n{tree}\n", monkeypatch)._merge_tree("repo", OLD, HEAD) == (False, "")
    # an unrecognised exit code is unknown
    assert port_answering(2, tree, monkeypatch)._merge_tree("repo", OLD, HEAD) == (None, "")
    # object names are hex and case-insensitive: an upper-case tree is a tree, not "unknown"
    assert port_answering(0, tree.upper(), monkeypatch)._merge_tree("repo", OLD, HEAD) == (True, tree)


def test_a_fast_forward_branch_is_merged_without_a_merge_commit_or_a_refresh(monkeypatch):
    """The fast-forward path is reachable: it is not swallowed by the not-a-fast-forward branch.

    ``merge`` returns from the not-a-fast-forward block only when the target has NOT already moved to contain
    ``head``.  When the target IS an ancestor the block is skipped entirely and the function falls through to
    ``_verified_and_clean`` and ``port.fast_forward``; a premature ``return`` inside the block must never make
    those unreachable.
    """

    class Port(FakePort):
        def is_ancestor(self, repo, old, head):
            self.calls.append(("is_ancestor", old, head))
            return True

        def fast_forward(self, repo, target, head, expected_old):
            self.calls.append(("fast_forward", target, head, expected_old))
            return head

    port = Port()
    out, client = _run(port)
    assert out["ok"] is True and out["sha"] == HEAD
    names = [c[0] for c in port.calls]
    assert "fast_forward" in names, "a fast-forward branch is fast-forwarded, never refreshed"
    assert ("fast_forward", TARGET, HEAD, OLD) in port.calls
    assert not [c for c in port.calls if c[0] == "merge_commit"], "no merge commit for a fast-forward"
    assert client.specs == [], "a fast-forward queues no refresh"


def test_the_suite_and_secret_gates_guard_the_write_paths_not_the_refresh_path():
    """The gates guard what WRITES to the target; a refresh only queues a job and deliberately runs them later.

    Both write paths -- the fast-forward and the merge commit -- refuse a red or unknown suite and a dirty secret
    gate.  The refresh path does not write, so it must not refuse on them: the refreshed branch re-enters
    verification, review and these same gates at its new head before anything merges.
    """
    monkeypatch = pytest.MonkeyPatch()
    try:
        monkeypatch.setenv(live_mergetrain.MERGE_COMMIT_ENV, "1")
        # red / unknown suite and a dirty secret gate block the clean-merge WRITE
        # (the write path is a merge_policy=auto lane's, since the 2026-11-07 lane policy)
        for kwargs in ({"green": False}, {"green": None}, {"secrets": False}):
            reason, client = _refused(FakePort(clean=True, **kwargs), entry=_entry(merge_policy="auto"))
            assert reason in {"suite_red", "suite_unknown", "secret_gate_not_clean"}
            assert client.specs == [], "a blocked write never queues a refresh either"
        # ...and they block the fast-forward write
        ff = _FastForwardPort(green=True)
        out, _ = _run(ff)
        assert out["ok"] is True
        for kwargs in ({"green": False}, {"green": None}, {"secrets": False}):
            reason, _ = _refused(_FastForwardPort(**kwargs))
            assert reason in {"suite_red", "suite_unknown", "secret_gate_not_clean"}
        # ...but a CONFLICTING branch refreshes regardless: the gate runs on the refreshed head later
        live_mergetrain._CLEAN_CACHE.clear()  # the clean-merge answer is port-independent for one (repo, base, head)
        out, client = _run(FakePort(clean=False, green=False, secrets=False))
        assert out["refresh_submitted"] is True
        assert len(client.specs) == 1, "a conflicting branch is refreshed so it can be re-authored and re-tested"
    finally:
        monkeypatch.undo()


def test_heads_already_merged_is_checked_exactly_once_on_the_merge_path():
    """The branch block checks, then ``merged_checked`` suppresses ``_submit_refresh``'s identical check."""

    class Port(FakePort):
        def __init__(self, **kw):
            super().__init__(**kw)
            self.merged_checks = 0

        def is_ancestor(self, repo, ancestor, descendant):
            self.calls.append(("is_ancestor", ancestor, descendant))
            return False

    port = Port(clean=False)
    real = live_mergetrain._heads_already_merged

    def counting(p, repo, branch, head, tip):
        port.merged_checks += 1
        return real(p, repo, branch, head, tip)

    live_mergetrain._heads_already_merged = counting
    try:
        out, client = _run(port)
    finally:
        live_mergetrain._heads_already_merged = real
    assert out["refresh_submitted"] is True
    assert port.merged_checks == 1, f"expected one check, saw {port.merged_checks}"


def test_the_suite_gate_is_never_on_the_refresh_path():
    """Structural guard: ``_verified_and_clean`` runs only on the two write paths, never before a refresh.

    A review of the refresh change read the merge function as calling the gate unconditionally and asked for it
    to be moved inside the write branch.  It is already there: the refresh returns first.  This test pins the
    placement so a future edit that hoists the gate to function indent -- or drops the ``return`` -- fails here
    instead of deadlocking every conflicting branch behind ``suite_red``/``suite_unknown``.
    """
    fired = []
    real = live_mergetrain._verified_and_clean

    def recording(port, repo, base, head):
        fired.append(head)
        return real(port, repo, base, head)

    live_mergetrain._verified_and_clean = recording
    try:
        # a CONFLICTING branch with every gate failing still refreshes and never consults the gate
        live_mergetrain._CLEAN_CACHE.clear()
        out, client = _run(FakePort(clean=False, green=False, secrets=False))
        assert out["refresh_submitted"] is True
        assert len(client.specs) == 1
        assert fired == [], f"the refresh path consulted the suite/secret gate: {fired}"
        # ...and an unknown suite refreshes too (never ``suite_unknown`` on a branch that only queues a job)
        live_mergetrain._REFRESH_SUBMITTED.clear()
        live_mergetrain._CLEAN_CACHE.clear()
        out, client = _run(FakePort(clean=False, green=None, secrets=False))
        assert out["refresh_submitted"] is True
        assert fired == [], f"the refresh path consulted the suite/secret gate: {fired}"
        # the fast-forward write path DOES consult it, exactly once
        live_mergetrain._REFRESH_SUBMITTED.clear()
        out, _ = _run(_FastForwardPort(green=True))
        assert out["ok"] is True
        assert fired == [HEAD], f"the fast-forward write path must gate the delivered head: {fired}"
    finally:
        live_mergetrain._verified_and_clean = real


def test_merge_binds_its_helpers_signatures():
    """Every keyword ``merge`` passes a helper is one that helper declares -- read from the code, not the diff.

    Three reviews read the ``merged_checked`` keyword on the ``_submit_refresh`` call as a ``TypeError``
    because ``_submit_refresh`` is defined ~150 lines above the call site and a diff of the call alone never
    shows its signature.  It is a declared keyword-only parameter and it is consumed (it suppresses the
    duplicate ``_heads_already_merged`` check).  This test resolves both ends from the source so the question
    is answered by a failing test rather than another review round.
    """
    import inspect

    for helper in (
        "_submit_refresh",
        "_merged_tree",
        "merged_verification_spec",
        "_submit_merged_verification",
        "_durable_refreshes",
        "_verified_and_clean",
    ):
        assert callable(getattr(live_mergetrain, helper, None)), f"{helper} is not defined in live_mergetrain"
    params = inspect.signature(live_mergetrain._submit_refresh).parameters
    assert "merged_checked" in params, f"_submit_refresh does not accept merged_checked: {list(params)}"
    assert params["merged_checked"].default is False, "merged_checked must default to False"
    # ...and the call site really passes it, so the assertion above tracks the code and not a stale copy.
    src = inspect.getsource(live_mergetrain.merge)
    assert "merged_checked=merged_checked" in src
    assert "refreshes_24h=_durable_refreshes(entry)" in src


def test_submit_refresh_is_called_with_inspectable_keywords():
    """Drive the real call: a refresh completes and queues one job, never a ``TypeError``."""

    class Port(FakePort):
        def is_ancestor(self, repo, ancestor, descendant):
            self.calls.append(("is_ancestor", ancestor, descendant))
            return False

    live_mergetrain._CLEAN_CACHE.clear()
    # a hard import-time signature mismatch would already have failed collection; this pins the call itself
    out, client = _run(Port(clean=False, green=False, secrets=False))
    assert out["refresh_submitted"] is True
    assert len(client.specs) == 1
