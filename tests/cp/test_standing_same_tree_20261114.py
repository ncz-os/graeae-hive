"""A standing verification speaks for a moved head whose TREE did not change (2026-11-14, the 21:20Z ask).

Fix rounds move the head branch: the row's verification ran at the old head, the merge gate refused
``not_verified_at_head`` for ever, and the row requeued back into the reviewer_unavailable chain (live
2026-11-13).  The ask offers the tree rule: let merge_train accept a standing verification whose verified tree
equals the head tree.  ``merge_train.same_tree`` reads both trees through the port (a ``tree_of`` reader, else
the production ``run_git`` ``rev-parse <sha>^{tree}``), and ``approvals.standing_refusal`` waives ONLY the
head-match for it -- an absent verification, a suite that got worse, a review not at the head, a missing head
and a lane-B row refuse exactly as before.  A port that reads no trees answers ``None`` and the gate keeps its
exact-head rule.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3

import pytest

from hive.cp import approvals, live_mergetrain, merge_lanes, merge_train, runner
from hive.cp.lifecycle import DDL

NOW = 1_800_000_000.0
OLD = "a" * 40
HEAD = "e" * 40
TREE_A = "c" * 40
TREE_B = "d" * 40

#: every gate met, the verification at the OLD head (the delivered head has moved since)
MOVED = {
    "base_branch": "main",
    "author_model": "qwen38",
    "review_model": "deepseek-flash",
    "structured_approve": True,
    "review_child_status": "done",
    "delivered_head": HEAD,
    "head_sha": HEAD,
    "head_branch": "feature",
    "verdict_head": HEAD,
    "review_verdict": "approve",
    "verified_head": OLD,
    "tests_base": {"passed": 10, "failed": 1},
    "tests_head": {"passed": 11, "failed": 1},
}


@pytest.fixture(autouse=True)
def _declared_suites(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_AUTO_MERGE", "1")
    """These synthetic repos have suites: the standing check now reads the suite table like the verifier does."""
    import json as _json

    path = tmp_path / "verification-kinds.json"
    path.write_text(
        _json.dumps({"repos": {name: {"kind": "python", "justification": "test"} for name in ("demo", "riskyeats")}})
    )
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))


def _refusal(**kw):
    base = dict(
        policy="auto",
        apply=True,
        review_ok=True,
        head=HEAD,
        verdict_head=HEAD,
        review_verdict="approve",
        verified_head=OLD,
        tests_base={"passed": 10, "failed": 1},
        tests_head={"passed": 11, "failed": 1},
        lane_b=False,
    )
    base.update(kw)
    return approvals.standing_refusal(**base)


def test_an_exact_head_verification_still_stands():
    assert _refusal(verified_head=HEAD) is None


def test_a_moved_head_is_refused_without_the_tree_match():
    """The pinned pre-change rule: a verification at another head refuses (the owner is the verifier)."""
    assert _refusal() == "not_verified_at_head"
    assert _refusal(same_tree=False) == "not_verified_at_head"
    assert _refusal(same_tree=None) == "not_verified_at_head"


def test_the_same_tree_rule_accepts_the_standing_verification_at_a_moved_head():
    assert _refusal(same_tree=True) is None


def test_the_same_tree_rule_never_waives_an_absent_verification():
    assert _refusal(verified_head="", same_tree=True) == "not_verified_at_head"
    assert _refusal(verified_head=None, same_tree=True) == "not_verified_at_head"


def test_the_same_tree_rule_only_waives_the_head_match():
    assert (
        _refusal(same_tree=True, tests_base={"passed": 10, "failed": 1}, tests_head={"passed": 11, "failed": 5})
        == "verification_not_passed"
    )
    assert _refusal(same_tree=True, verdict_head="b" * 40) == "review_not_at_head"
    assert _refusal(same_tree=True, head="") == "no_delivered_head"
    assert _refusal(same_tree=True, review_ok=False) == "not_review_approved"


class _TreePort:
    """A port that answers the ``tree_of`` reader."""

    def __init__(self, trees: dict[str, str]):
        self.trees = trees
        self.calls: list[tuple[str, str]] = []

    def tree_of(self, repo: str, sha: str) -> str:
        self.calls.append((repo, sha))
        return self.trees.get(sha, "")


class _RunGitPort:
    """The production port shape: read-only git commands, no ``tree_of``."""

    def __init__(self, trees: dict[str, str]):
        self.trees = trees

    def run_git(self, repo: str, *args: str):
        sha = str(args[-1]).removesuffix("^{tree}")
        tree = self.trees.get(sha, "")
        return (0, tree, "") if tree else (128, "", "bad revision")


def test_same_tree_reads_the_trees_through_the_ports_tree_reader():
    assert merge_train.same_tree(_TreePort({OLD: TREE_A, HEAD: TREE_A}), "demo", OLD, HEAD) is True
    assert merge_train.same_tree(_TreePort({OLD: TREE_A, HEAD: TREE_B}), "demo", OLD, HEAD) is False


def test_the_production_run_git_shape_answers_the_tree_read():
    assert merge_train.same_tree(_RunGitPort({OLD: TREE_A, HEAD: TREE_A}), "demo", OLD, HEAD) is True
    assert merge_train.same_tree(_RunGitPort({OLD: TREE_A, HEAD: TREE_B}), "demo", OLD, HEAD) is False


def test_a_port_that_reads_no_trees_answers_unknown():
    class _NoReads:
        pass

    assert merge_train.same_tree(_NoReads(), "demo", OLD, HEAD) is None
    assert merge_train.same_tree(_TreePort({}), "demo", OLD, HEAD) is None
    assert merge_train.same_tree(_TreePort({OLD: TREE_A, HEAD: TREE_A}), "", OLD, HEAD) is None
    assert merge_train.same_tree(_TreePort({OLD: TREE_A, HEAD: TREE_A}), "demo", "", HEAD) is None


def test_tree_of_rejects_an_unparseable_answer():
    class _Garbage:
        def run_git(self, repo: str, *args: str):
            return (0, "not-a-tree", "")

    assert merge_train.tree_of(_Garbage(), "demo", OLD) == ""
    assert merge_train.same_tree(_Garbage(), "demo", OLD, HEAD) is None


def _prepare(path: str, *, repo: str = "demo") -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        lane = merge_lanes.Lane(repo, "main", ("main",), apply=True, merge_policy="auto")
        merge_lanes.sync_lanes(conn, {repo: lane}, mode="live", allow_policy_auto=[repo])
        conn.execute(
            "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
            "VALUES ('j1', 'merge_ready', ?, 'main', ?, ?)",
            (NOW, json.dumps({"final_verdict": "approve", **MOVED}), NOW),
        )
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        conn.execute("INSERT INTO lifecycle_repo VALUES ('j1', ?, ?)", (repo, NOW))
        conn.commit()
    finally:
        conn.close()


def _decide(path: str):
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_merge_lanes(conn, rows, now=NOW)

    return asyncio.run(work())[0]


def _with_port(port, fn):
    live_mergetrain.set_port(port)
    try:
        return fn()
    finally:
        live_mergetrain.set_port(None)


@pytest.mark.parametrize("trees", [{OLD: TREE_A, HEAD: TREE_A}, {OLD: TREE_A, HEAD: TREE_B}, {}])
def test_auto_merge_requires_verification_at_the_exact_head(tmp_path, trees):
    path = str(tmp_path / "cp.db")
    _prepare(path)
    decision = _with_port(_TreePort(trees), lambda: _decide(path))[0]
    assert decision["rule"] == "merge_train:standing_not_verified_at_head"
    assert decision["action"] == "wait"
    assert decision["inputs"]["approved_by"] is None


# ---- lane B's three lows on the tree rule (2026-11-14) ---------------------------------------------------------


class _Recorder:
    """A ``run_git`` port that records every read and answers a tree for any name it is asked about."""

    def __init__(self, tree: str = TREE_A, code: int = 0):
        self.tree, self.code = tree, code
        self.calls: list[tuple] = []

    def run_git(self, repo: str, *args: str):
        self.calls.append((repo, *args))
        return (self.code, self.tree, "")


def test_a_ref_name_is_never_read_as_a_commit():
    """LOW1: ``rev-parse main^{tree}`` resolves a moving branch tip; only hex shas (7..64) are ever read."""
    for name in (
        "main",
        "refs/heads/main",
        "HEAD",
        "HEAD~1",
        "origin/main",
        "v1.0",
        "abc12",
        "g" * 40,
        "-x" + "a" * 40,
        "a" * 65,
    ):
        port = _Recorder()
        assert merge_train.tree_of(port, "demo", name) == "", name
        assert port.calls == [], f"{name!r} reached git"
        assert merge_train.same_tree(port, "demo", name, HEAD) is None, name
        assert merge_train.same_tree(port, "demo", HEAD, name) is None, name
        assert port.calls == []


def test_equal_ref_names_are_not_a_same_tree_either():
    assert merge_train.same_tree(_Recorder(), "demo", "main", "main") is None


def test_the_tree_reader_port_is_not_asked_about_a_ref_name_either():
    port = _TreePort({"main": TREE_A, HEAD: TREE_A})
    assert merge_train.same_tree(port, "demo", "main", HEAD) is None
    assert port.calls == []


def test_hex_shas_of_every_legal_length_are_read():
    for sha in ("abcdef1", "A" * 7, "a" * 12, "a" * 40, "a" * 64):
        port = _Recorder()
        assert merge_train.tree_of(port, "demo", sha) == TREE_A, sha
        assert port.calls == [("demo", "rev-parse", f"{sha.lower()}^{{tree}}")]


def test_a_failed_git_command_is_no_tree_even_with_a_plausible_answer():
    """LOW3: ``code == 0`` is part of the contract: a non-zero exit with a tree-shaped stdout is no tree."""
    assert merge_train.tree_of(_Recorder(code=1), "demo", OLD) == ""
    assert merge_train.tree_of(_Recorder(code=128), "demo", OLD) == ""
    assert merge_train.same_tree(_Recorder(code=1), "demo", OLD, HEAD) is None
    assert merge_train.tree_of(_Recorder(code=0), "demo", OLD) == TREE_A


def test_is_commit_sha_accepts_hex_of_7_to_64_in_either_case_and_nothing_else():
    for good in ("abcdef1", "ABCDEF1", "a" * 40, "A" * 64, "0123456789abcdefABCDEF"):
        assert merge_train.is_commit_sha(good), good
    for bad in ("", None, "abcdef", "a" * 65, "main", "HEAD", "abc def1", "abcdef1\n", "ab/cdef1", "gggggggg"):
        assert not merge_train.is_commit_sha(bad), bad
