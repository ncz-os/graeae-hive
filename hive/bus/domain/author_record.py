"""Authoring records for work done outside a Hive worker (2026-11-25).

Work authored outside a worker -- opencode on STUDIO on the provider credit, the
Codex plugin, Freebuff, agy, the muse-code seat -- has no clean way to say who
wrote it. A review row's author is read from its parent job (``claimed_model``,
``result.models.author`` / ``result.author_model`` / ``result.author``, through
``hive.review_queue.author_models``); a top-level ``author_model`` on
``POST /v1/jobs`` is not part of that chain, and a job pinned to a host no
worker runs on is refused ``422 no_eligible_worker`` because no worker could
claim it.

A RECORD is the one bus shape for that work: a row that is already ``done``
because nothing will ever claim it, carrying the pushed branch, the commits and
the author model the harness used, and marked ``record: true`` so the merge
train reads it beside every ordinary delivery. The route that creates one is
``POST /v1/jobs/record`` (``hive.bus.routers.jobs.create_record_job``).

This module is the pure part: what a record must say to be accepted, and the
row/result a ``/v1/jobs/record`` request becomes. Nothing here reads the
network: the branch probe is the caller's (``branch_admission.probe_remote_branch``),
and the family table is passed in as ``family_of``.

The rules the seats job shares (``hv/lb-seats4-20261125``): a seat's result is
recorded through this same path, so no seat needs a claimer of its own.
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

#: The one kind a record row carries. Kept as a plain word (no ``:`` suffix):
#: ``kind_requires_commit`` already holds every repo job to commit evidence, and
#: read-only prefixes (``review:``/``triage:``/``verify:``) are never records.
RECORD_KIND = "record"

#: The harnesses that may post a record, and the family each runs as when the
#: author model's own family is unknown. A harness is a LABEL on the row (who
#: pushed the branch), never a model family: the family always comes from the
#: author model through the same table the reviewer rules use.
RECORD_HARNESSES: Mapping[str, str] = {
    "opencode": "opencode",
    "codex-plugin": "openai",
    "freebuff": "freebuff",
    "agy": "google",
    "muse-code": "meta",
}

_SHA_RE = re.compile(r"^(?:[0-9a-f]{40}|[0-9a-f]{64})$")
_MODEL_LEN = 200
_MAX_COMMITS = 500
_MAX_TEXT = 500

#: Why a record request is refused; one closed vocabulary, matched by tests and
#: callers (never by prose).
RECORD_REPO_REQUIRED = "record_repo_required"
RECORD_BASE_REQUIRED = "record_base_required"
RECORD_HEAD_REQUIRED = "record_head_required"
RECORD_HEAD_SHA_INVALID = "record_head_sha_invalid"
RECORD_COMMITS_INVALID = "record_commits_invalid"
RECORD_AUTHOR_MODEL_REQUIRED = "record_author_model_required"
RECORD_AUTHOR_MODEL_UNKNOWN = "record_author_model_unknown"
RECORD_HARNESS_REQUIRED = "record_harness_required"
RECORD_TESTS_INVALID = "record_tests_invalid"


@dataclass
class RecordProblem:
    """One refusal: a stable ``code`` and a submitter-facing ``detail`` (one line)."""

    code: str
    detail: str

    @property
    def message(self) -> str:
        """The one-line refusal a submitter sees: the stable code, then the reason."""
        return f"{self.code}: {self.detail}" if self.code and not self.detail.startswith(self.code) else self.detail


@dataclass
class RecordPlan:
    """What a record request becomes once checked: the row fields and the result.

    ``row`` carries only the bus columns the route writes (``claimed_model`` is
    the author model, ``head_branch``/``base_branch``/``repo`` the branch it
    describes); ``result`` is the JSON the done row stores.
    """

    repo: str
    base_branch: str
    head_branch: str
    head_sha: str
    commits: list[str]
    author_model: str
    author_family: str
    harness: str
    tests: dict[str, Any]
    result: dict[str, Any] = field(default_factory=dict)

    def row_fields(self) -> dict[str, Any]:
        """The bus columns the done row carries."""
        return {
            "repo": self.repo,
            "base_branch": self.base_branch,
            "head_branch": self.head_branch,
            "claimed_model": self.author_model,
        }


def _text(value: Any, limit: int = _MAX_TEXT) -> str:
    return " ".join(str(value if value is not None else "").split())[:limit]


def is_sha(value: Any) -> bool:
    return isinstance(value, str) and bool(_SHA_RE.match(value.strip().lower()))


def _sha_list(value: Any) -> list[str]:
    """The commit shas a raw commit list names (strings or ``{"sha": ...}`` objects)."""
    raw = value
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, (list, tuple)):
        return []
    out: list[str] = []
    for item in raw[: _MAX_COMMITS * 2]:
        if isinstance(item, Mapping):
            item = item.get("sha") or item.get("id") or item.get("commit") or ""
        sha = _text(item, 128).lower()
        if is_sha(sha) and sha not in out:
            out.append(sha)
    return out[:_MAX_COMMITS]


def normalize_commits(value: Any, head_sha: str) -> list[str]:
    """The commit list a record carries: lower-case shas, oldest first, head included.

    A single sha is a one-commit list. Anything that is not a list of shas (a
    message, a ref, a path) is dropped: a record names commits, and the head is
    always one of them so every reader that wants "the last commit" finds it.
    """
    out = _sha_list(value)
    head = _text(head_sha, 128).lower()
    if is_sha(head) and head not in out:
        out.append(head)
        # the head is the last commit named; the cap still holds
        out = out[-_MAX_COMMITS:]
    return out


def normalize_tests(value: Any) -> dict[str, Any] | None:
    """The test record a record carries: ``{status, commands, summary}``.

    ``passed``/``failed``/``not_run`` are the only statuses (the delivery
    record's own); a bare string is a status or a summary, and anything else
    that names no status answers ``None`` (the caller refuses: the contract
    wants a test record present).
    """
    if isinstance(value, str):
        text = value.strip().lower().replace("-", "_").replace(" ", "_")
        if text in ("passed", "pass", "ok", "green", "success"):
            return {"status": "passed", "commands": [], "summary": ""}
        if text in ("failed", "fail", "red"):
            return {"status": "failed", "commands": [], "summary": ""}
        if text in ("not_run", "none", "skipped", "notrun", "n/a"):
            return {"status": "not_run", "commands": [], "summary": ""}
        return {"status": "not_run", "commands": [], "summary": _text(value)}
    if not isinstance(value, Mapping):
        return None
    raw_status = _text(value.get("status"), 32).lower().replace("-", "_").replace(" ", "_")
    status = {
        "pass": "passed",
        "ok": "passed",
        "green": "passed",
        "success": "passed",
        "fail": "failed",
        "red": "failed",
        "error": "failed",
        "": "not_run",
        "none": "not_run",
        "skipped": "not_run",
    }.get(raw_status, raw_status)
    if status not in ("passed", "failed", "not_run"):
        return None
    commands = value.get("commands")
    if isinstance(commands, str):
        commands = [commands]
    commands = [_text(c) for c in (commands if isinstance(commands, list) else []) if _text(c)][:20]
    summary = _text(value.get("summary"))
    return {"status": status, "commands": commands, "summary": summary}


def check_record(
    *,
    repo: Any,
    base_branch: Any,
    head_branch: Any,
    head_sha: Any,
    commits: Any,
    author_model: Any,
    harness: Any,
    tests: Any,
    family_of: Callable[[str], str],
    known_family: Callable[[str], bool],
    files_changed: Any = None,
) -> tuple[RecordPlan | None, list[RecordProblem]]:
    """Check a record request and build the plan, or say why it is refused.

    The author model is REQUIRED and must resolve through
    ``review_queue.family_of`` to a family the table knows: an unknown model is
    its own ``model:<id>`` family, which the family rule could never exclude, so
    it is refused here rather than written as an author no reviewer can pair
    with. ``family_of`` and ``known_family`` are passed in (the route hands
    ``hive.review_queue``'s), so this stays a pure function.
    """
    problems: list[RecordProblem] = []
    repo_text = _text(repo, 200)
    base_text = _text(base_branch, 255)
    head_text = _text(head_branch, 255)
    sha_text = _text(head_sha, 128).lower()
    if not repo_text:
        problems.append(RecordProblem(RECORD_REPO_REQUIRED, "a record names the repo its branch was pushed to"))
    if not base_text:
        problems.append(RecordProblem(RECORD_BASE_REQUIRED, "a record names the base branch its work is cut from"))
    if not head_text:
        problems.append(RecordProblem(RECORD_HEAD_REQUIRED, "a record names the branch its work was pushed to"))
    if not is_sha(sha_text):
        problems.append(
            RecordProblem(RECORD_HEAD_SHA_INVALID, "head_sha must be a full 40- or 64-character commit sha")
        )
    commit_list = normalize_commits(commits, sha_text) if is_sha(sha_text) else []
    if not commit_list:
        problems.append(RecordProblem(RECORD_COMMITS_INVALID, "commits must list the commit sha(s) on the branch"))
    author = _text(author_model, _MODEL_LEN)
    author_family = ""
    if not author:
        problems.append(
            RecordProblem(RECORD_AUTHOR_MODEL_REQUIRED, "author_model is required: name the model that wrote the work")
        )
    else:
        try:
            author_family = _text(family_of(author), 80)
        except Exception:  # noqa: BLE001 -- an unreadable table resolves no family
            author_family = ""
        if not author_family or author_family.startswith("model:") or not _known(author_family, known_family):
            problems.append(
                RecordProblem(
                    RECORD_AUTHOR_MODEL_UNKNOWN,
                    f"author_model {author!r} resolves to no known model family; the reviewers could not "
                    "exclude the author's own family, so the record is refused until the model is in the table",
                )
            )
    harness_text = _text(harness, 40).lower()
    if not harness_text:
        problems.append(
            RecordProblem(
                RECORD_HARNESS_REQUIRED,
                "harness is required: one of " + ", ".join(sorted(RECORD_HARNESSES)),
            )
        )
    elif harness_text not in RECORD_HARNESSES:
        problems.append(
            RecordProblem(
                RECORD_HARNESS_REQUIRED,
                f"harness {harness_text!r} is not a record harness; one of " + ", ".join(sorted(RECORD_HARNESSES)),
            )
        )
    test_record = normalize_tests(tests)
    if test_record is None:
        problems.append(
            RecordProblem(
                RECORD_TESTS_INVALID,
                "tests must name a status (passed, failed, not_run), e.g. "
                '{"status": "passed", "commands": [...], "summary": "..."}',
            )
        )
    if problems:
        return None, problems
    files = _changed_files(commits)
    if not files and isinstance(files_changed, (list, tuple)):
        files = _changed_files([{"files": list(files_changed)}])
    result = {
        "record": True,
        "harness": harness_text,
        "author_model": author,
        "models": {"author": author},
        "head_sha": sha_text,
        "commits": list(commit_list),
        "files_changed": files,
        "tests": test_record,
        "summary": f"recorded by {harness_text}: {author} pushed {head_text} at {sha_text[:12]}",
    }
    return (
        RecordPlan(
            repo=repo_text,
            base_branch=base_text,
            head_branch=head_text,
            head_sha=sha_text,
            commits=list(commit_list),
            author_model=author,
            author_family=author_family,
            harness=harness_text,
            tests=test_record,
            result=result,
        ),
        [],
    )


def _known(family: str, known_family: Callable[[str], bool]) -> bool:
    try:
        return bool(known_family(family))
    except Exception:  # noqa: BLE001 -- an unreadable table knows no family
        return False


def _changed_files(commits: Any) -> list[str]:
    """The files a commit list names (``result.files_changed`` fills in when they carry none), de-duplicated."""
    out: list[str] = []
    if not isinstance(commits, (list, tuple)):
        return out
    for entry in commits:
        files = None
        if isinstance(entry, Mapping):
            files = entry.get("files") or entry.get("files_changed")
        if not isinstance(files, (list, tuple)):
            continue
        for path in files:
            path_text = _text(path, 1024)
            if path_text and path_text not in out:
                out.append(path_text)
    return out[:500]


def delivery_evidence(plan: RecordPlan, *, pushed: bool, remote_verified: bool) -> dict[str, Any]:
    """The result's completion evidence for a record, from the branch probe's answer.

    The outcome contract reads the same keys a worker's result carries
    (``head_sha``/``commits``/``files_changed``/``pushed``/``remote_verified``),
    so a record is judged by the contract like any delivery: an unpushed branch
    has no verified head and the contract refuses it.
    """
    evidence = {
        "head_sha": plan.head_sha,
        "commits": list(plan.commits),
        "files_changed": list(plan.result.get("files_changed") or []),
        "pushed": bool(pushed),
        "remote_verified": bool(remote_verified),
    }
    return evidence


def record_status(*, pushed: bool, remote_verified: bool, tests: Mapping[str, Any] | None) -> tuple[str, str | None]:
    """``(status, failure_reason)`` for a record: ``done`` only when it is whole.

    A record with no verified push, or with no test record, is not a delivery:
    it is refused at creation (the caller raises the 422) rather than stored
    done and discovered by every later reader.
    """
    if not pushed or not remote_verified:
        return "failed", "record_branch_unpushed"
    if not isinstance(tests, Mapping) or tests.get("status") not in ("passed", "failed", "not_run"):
        return "failed", RECORD_TESTS_INVALID
    return "done", None


def record_timestamp(now: float | None = None) -> float:
    return time.time() if now is None else float(now)
