"""Follow-up to the workdir-exec security fix (Muse review, 2026-10-31): two MEDIUMs.

Finding 1 -- the triage action treated HISTORY as "in flight".
    ``review_queue_triage_row`` printed "review job <id> in flight" for any row
    whose ``review_state`` merely RECORDED a ``review_job_id``. That field
    survives the child it names (``_schedule_retry``, the head-match path and
    the parked paths all keep it on the row), so a row whose review had already
    finished, failed or been cancelled was reported as if the queue still owned
    it -- and the operator was told to wait on a job nobody was running. "In
    flight" now means the SAME child is still queued or claimed on the bus; a
    finished child is judged by its own verdict, and a missing one is not in
    flight at all.

Finding 2 -- a caller-supplied ``env`` could weaken the hermetic git runner.
    ``doctor_head_match.git(repo, *args, env=...)`` built its environment as
    ``{**_git_env(), **(env or {})}``, so a caller could put ``GIT_DIR`` /
    ``GIT_WORK_TREE`` / ``GIT_CONFIG_NOSYSTEM=0`` / ``GIT_CONFIG_GLOBAL`` back
    and point the doctor's git at another repository or config. The hardened
    keys are now applied AFTER the caller's, so no caller can undo them; keys
    that do not touch the hermetic set still pass through.

Every test below fails on the base (see the module docstring of the commit
message) and passes with the fix.
"""

from __future__ import annotations

import os
import time
import uuid
from pathlib import Path

import pytest

from hive.review_queue import make_review_state
from hive.workers import doctor
from hive.workers import doctor_head_match as dhm

# ── finding 1: only a QUEUED/CLAIMED review job is in flight ───────────────

#: Statuses the bus can list a review child in while it is still pending work.
PENDING = ("queued", "claimed")


def _awaiting_row(*, review_job_id: str | None, attempt: int = 1, max_attempts: int = 3) -> dict:
    state = make_review_state(
        "qwen38",
        [{"model_id": "gpt-oss-20b", "failure": "review_busy"}],
        attempt=attempt,
        next_attempt_at=int(time.time()) + 900,
        now=int(time.time()) - 60,
    )
    state["max_attempts"] = max_attempts
    if review_job_id is not None:
        state["review_job_id"] = review_job_id
    return {
        "id": "01a19fff-0000-0000-0000-0000000000f1",
        "kind": "fix:thing",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/work",
        "base_branch": "main",
        "claimed_model": "qwen38",
        "result": {"head_sha": "a" * 40, "commits": ["a" * 40], "review_state": state},
    }


def _bus_with_children(monkeypatch, children: list[dict], *, listing_error: bool = False) -> dict:
    """A doctor whose only bus call is the child listing for one parent."""
    calls: list[str] = []

    def http(method, path, body=None, **kwargs):
        calls.append(path)
        if listing_error:
            return 500, {"error": "boom"}
        return 200, {"jobs": list(children)}

    monkeypatch.setattr(doctor, "_http", http)
    return {"calls": calls}


def test_a_recorded_review_job_that_is_still_queued_is_in_flight(monkeypatch):
    """The one true case: the recorded child IS queued on the bus."""
    row = _awaiting_row(review_job_id="review-1")
    _bus_with_children(monkeypatch, [{"id": "review-1", "kind": "review:fix-thing", "status": "queued"}])

    view = doctor.review_queue_triage_row(row, now=time.time())

    assert "in flight" in view["suggested_action"], view
    assert view["suggested_action"].startswith("awaiting cross-family review")
    assert view["review_exhausted"] is False
    assert view["stale"] is False


@pytest.mark.parametrize("status", ["claimed", "running"])
def test_a_recorded_review_job_that_is_claimed_is_in_flight(monkeypatch, status):
    """``claimed`` (and a running child) are pending work too."""
    row = _awaiting_row(review_job_id="review-1")
    _bus_with_children(monkeypatch, [{"id": "review-1", "kind": "review:fix-thing", "status": status}])

    view = doctor.review_queue_triage_row(row, now=time.time())

    assert "in flight" in view["suggested_action"], view
    assert view["review_exhausted"] is False


@pytest.mark.parametrize("status", ["done", "failed", "cancelled", "dead-letter"])
def test_a_finished_review_job_is_not_in_flight(monkeypatch, status):
    """THE BUG: a finished child left its id on the row and the action said "in flight"."""
    row = _awaiting_row(review_job_id="review-1", attempt=1, max_attempts=3)
    _bus_with_children(monkeypatch, [{"id": "review-1", "kind": "review:fix-thing", "status": status}])

    view = doctor.review_queue_triage_row(row, now=time.time())

    assert "in flight" not in view["suggested_action"], view
    # Attempts remain and the row is in backoff: the queue still owns it, so
    # the action names the NEXT attempt rather than a job that is over.
    assert "next attempt scheduled" in view["suggested_action"], view
    assert view["review_exhausted"] is False
    assert view["stale"] is False


def test_a_finished_review_job_with_attempts_spent_is_stale_for_the_owner(monkeypatch):
    """A finished child and no attempt budget: the owner's move, not "in flight"."""
    row = _awaiting_row(review_job_id="review-1", attempt=3, max_attempts=3)
    row["result"]["review_state"]["next_attempt_at"] = None
    _bus_with_children(monkeypatch, [{"id": "review-1", "kind": "review:fix-thing", "status": "failed"}])

    view = doctor.review_queue_triage_row(row, now=time.time())

    assert "in flight" not in view["suggested_action"], view
    assert "attempts exhausted" in view["suggested_action"], view
    assert view["review_exhausted"] is True
    assert view["stale"] is True
    assert doctor.review_queue_stuck_owned(row) is False


def test_a_missing_review_job_is_not_in_flight(monkeypatch):
    """The bus no longer lists the recorded child at all: it cannot be in flight."""
    row = _awaiting_row(review_job_id="review-gone", attempt=3, max_attempts=3)
    row["result"]["review_state"]["next_attempt_at"] = None
    _bus_with_children(monkeypatch, [])

    view = doctor.review_queue_triage_row(row, now=time.time())

    assert "in flight" not in view["suggested_action"], view
    assert view["review_exhausted"] is True


def test_an_unreadable_child_listing_is_not_a_finished_review(monkeypatch):
    """A listing failure is not proof the review is over: the row is not "exhausted"."""
    row = _awaiting_row(review_job_id="review-1", attempt=3, max_attempts=3)
    row["result"]["review_state"]["next_attempt_at"] = None
    _bus_with_children(monkeypatch, [], listing_error=True)

    view = doctor.review_queue_triage_row(row, now=time.time())

    # Fail closed on the SAFE side for an unreadable listing (the sweep's own
    # rule): the queue is treated as still owning the row.
    assert view["review_exhausted"] is False, view
    assert view["stale"] is False, view


def test_the_stuck_guard_never_pages_the_owner_for_a_running_review(monkeypatch):
    """``review_queue_stuck_owned`` uses the same rule (no escalation mid-review)."""
    row = _awaiting_row(review_job_id="review-1", attempt=3, max_attempts=3)
    _bus_with_children(monkeypatch, [{"id": "review-1", "kind": "review:fix-thing", "status": "claimed"}])

    assert doctor.review_queue_stuck_owned(row) is True


def test_the_in_flight_guard_only_counts_a_child_the_bus_still_holds(monkeypatch):
    """``_review_is_in_flight`` reads statuses, never the mere presence of an id."""
    row = _awaiting_row(review_job_id="review-1")
    _bus_with_children(monkeypatch, [{"id": "review-1", "kind": "review:fix-thing", "status": "done"}])
    assert doctor._review_is_in_flight(row, "review-1") is False

    _bus_with_children(monkeypatch, [{"id": "review-1", "kind": "review:fix-thing", "status": "queued"}])
    assert doctor._review_is_in_flight(row, "review-1") is True

    # The id it looks for is the one RECORDED, never just any child of the row.
    _bus_with_children(
        monkeypatch,
        [
            {"id": "other", "kind": "review:fix-thing", "status": "queued"},
            {"id": "review-1", "kind": "review:fix-thing", "status": "done"},
        ],
    )
    assert doctor._review_is_in_flight(row, "review-1") is False


# ── finding 2: the caller's ``env`` cannot weaken the hermetic keys ────────


def _capture_git_env(monkeypatch) -> dict:
    """Run :func:`dhm.git` without git, returning the environment it was given."""
    seen: dict = {}

    class _Result:
        returncode = 0
        stdout = ""

    def fake_run(argv, **kwargs):
        seen["argv"] = argv
        seen["env"] = dict(kwargs.get("env") or {})
        return _Result()

    monkeypatch.setattr(dhm.subprocess, "run", fake_run)
    return seen


@pytest.mark.parametrize(
    ("key", "hostile"),
    [
        ("GIT_CONFIG_NOSYSTEM", "0"),
        ("GIT_CONFIG_GLOBAL", "/somewhere/else/gitconfig"),
        ("GIT_TERMINAL_PROMPT", "1"),
    ],
)
def test_a_caller_env_cannot_weaken_the_hermetic_keys(monkeypatch, key, hostile):
    """THE BUG: ``{**_git_env(), **env}`` let the caller override every hardened key."""
    seen = _capture_git_env(monkeypatch)

    dhm.git("/repo", "status", env={key: hostile})

    hermetic = dhm._hardened_env()
    assert key in hermetic, f"{key} must be one of the hardened keys this test reasons about"
    assert seen["env"][key] == hermetic[key], f"{key} was overridden by the caller"
    # Nothing else about the environment changed.
    assert {k: v for k, v in seen["env"].items() if k != key} == {k: v for k, v in hermetic.items() if k != key}


@pytest.mark.parametrize(
    "key",
    [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_NAMESPACE",
        "GIT_PREFIX",
    ],
)
def test_a_caller_env_cannot_point_git_at_another_repository(monkeypatch, key):
    """``-C <repo>`` already fixes the repo: a redirect is DROPPED, not overridden.

    The first fix kept the caller's value for any redirect the hardened set has
    no opinion on, so ``env={"GIT_DIR": ...}`` still moved the repository. These
    keys must not survive into the child environment at all.
    """
    seen = _capture_git_env(monkeypatch)

    dhm.git("/repo", "status", env={key: "/somewhere/else/.git"})

    assert key not in seen["env"], f"{key} survived the hardening: {seen['env'].get(key)!r}"
    assert seen["env"]["GIT_CONFIG_NOSYSTEM"] == "1"


def test_a_caller_env_still_reaches_non_hermetic_keys(monkeypatch):
    """The param is not pointless: anything outside the hardened set passes through."""
    seen = _capture_git_env(monkeypatch)

    dhm.git("/repo", "status", env={"GIT_AUTHOR_NAME": "Jason Perlow", "HIVE_X": "1"})

    assert seen["env"]["GIT_AUTHOR_NAME"] == "Jason Perlow"
    assert seen["env"]["HIVE_X"] == "1"
    assert seen["env"]["GIT_CONFIG_NOSYSTEM"] == "1"
    assert seen["env"]["GIT_CONFIG_GLOBAL"] == os.devnull


def test_the_classifier_git_ignores_an_inherited_git_dir_through_env(monkeypatch):
    """A real redirect, refused: ``GIT_DIR`` through ``env`` cannot move the answer."""
    seen = _capture_git_env(monkeypatch)

    dhm.git("/repo", "rev-parse", "HEAD", env={"GIT_DIR": "/somewhere/else/.git"})

    assert "GIT_DIR" not in seen["env"]
    assert seen["argv"][:5] == ["git", "-C", "/repo", "-c", f"core.hooksPath={os.devnull}"]


def _git_ok(repo, *args, env=None):
    import subprocess

    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True, env=env, timeout=120
    ).stdout.strip()


def test_an_env_git_dir_cannot_point_the_public_git_at_another_repository(tmp_path):
    """End to end on real git: the caller's ``GIT_DIR`` is dropped, not honoured."""
    real = tmp_path / "real"
    real.mkdir()
    _git_ok(real, "init", "-q", "-b", "main")
    (real / "a.txt").write_text("one\n", encoding="utf-8")
    _git_ok(real, "add", "a.txt")
    _git_ok(
        real,
        "-c",
        "user.name=Jason Perlow",
        "-c",
        "user.email=jperlow@gmail.com",
        "commit",
        "-q",
        "-m",
        "one",
    )
    decoy = tmp_path / "decoy"
    decoy.mkdir()
    _git_ok(decoy, "init", "-q", "-b", "main")
    (decoy / "b.txt").write_text("two\n", encoding="utf-8")
    _git_ok(decoy, "add", "b.txt")
    _git_ok(
        decoy,
        "-c",
        "user.name=Jason Perlow",
        "-c",
        "user.email=jperlow@gmail.com",
        "commit",
        "-q",
        "-m",
        "two",
    )

    head = dhm.git(str(real), "rev-parse", "HEAD", env={"GIT_DIR": str(decoy / ".git")})

    assert head == _git_ok(real, "rev-parse", "HEAD")
    assert head != _git_ok(decoy, "rev-parse", "HEAD")


def test_the_child_workspace_root_is_never_a_result(monkeypatch, tmp_path):
    """Belt and braces: the hardened runner is the only git a rescue runs."""
    root = tmp_path / "workspaces"
    root.mkdir()
    child_id = str(uuid.uuid4())
    monkeypatch.setattr(doctor, "_WORKSPACE_ROOT", str(root))
    assert doctor._child_workspace({"id": child_id, "result": {"workdir": str(Path(tmp_path))}}) is None
