"""Row 14 (2026-11-11): the merged-rebase proof of the doctor's obsolete-delivery settle, on the merge port.

The doctor's ``classify_obsolete`` superseded a delivered row whose content the
target already carried under other shas (``_merge_adds_nothing``: merging the
head into the target leaves the target's tree unchanged). The first block pins
that guard; the rest pins the loop's reading of the same proof through the
merge port, the fact on the row, the engine's close and the handler.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import disposition, live_registry, obsolete_delivery, runner
from hive.workers import doctor_remediation as dr

TARGET = "t" * 40
HEAD = "h" * 40
TREE = "e" * 40
OTHER_TREE = "f" * 40
NOW = 1_794_700_000.0


# ---------------------------------------------------------------------------
# The doctor (characterisation)
# ---------------------------------------------------------------------------


def _doctor_git(answers):
    def _git_ok(repo, *args):
        return answers[args[0]](args)

    return _git_ok


def test_the_doctor_superseded_a_head_whose_merge_leaves_the_target_tree_unchanged(monkeypatch):
    answers = {
        "merge-tree": lambda a: (True, TREE + "\n"),
        "rev-parse": lambda a: (True, TREE + "\n"),
    }
    monkeypatch.setattr(dr, "_git_ok", _doctor_git(answers))
    assert dr._merge_adds_nothing("/mirror", TARGET, HEAD) is True


@pytest.mark.parametrize(
    "answers",
    [
        {"merge-tree": lambda a: (False, "CONFLICT"), "rev-parse": lambda a: (True, TREE)},  # a conflict
        {"merge-tree": lambda a: (True, TREE), "rev-parse": lambda a: (True, OTHER_TREE)},  # tree changed
        {"merge-tree": lambda a: (True, "fatal: not something we can merge"), "rev-parse": lambda a: (True, TREE)},
    ],
)
def test_the_doctor_never_settled_on_a_conflict_a_changed_tree_or_an_unreadable_answer(monkeypatch, answers):
    monkeypatch.setattr(dr, "_git_ok", _doctor_git(answers))
    assert dr._merge_adds_nothing("/mirror", TARGET, HEAD) is False


# ---------------------------------------------------------------------------
# The port read
# ---------------------------------------------------------------------------


class Port:
    def __init__(self, merge=(0, TREE + "\n", ""), diff=(0, "", "")):
        self.merge, self.diff, self.calls = merge, diff, []

    def run_git(self, repo, *args):
        self.calls.append(args)
        if isinstance(self.merge, Exception):
            raise self.merge
        return self.merge if args[0] == "merge-tree" else self.diff

    def current(self, repo, branch):
        return TARGET if branch.endswith("main") else HEAD

    def is_ancestor(self, repo, ancestor, descendant):
        return False


def test_the_port_proves_content_landed_with_the_two_allowed_commands():
    port = Port()
    assert obsolete_delivery.content_landed(port, "graeae-hive", TARGET, HEAD) is True
    assert port.calls == [
        ("merge-tree", "--write-tree", "--no-messages", TARGET, HEAD),
        ("diff", "--quiet", TREE, TARGET),
    ]


@pytest.mark.parametrize(
    ("port", "expected"),
    [
        (Port(diff=(1, "", "")), False),  # the merge changes the tree: real work
        (Port(merge=(1, TREE + "\n100644 ... 1\tsrc/x.py", "")), False),  # a conflict
        (Port(merge=(0, "fatal: not a tree", "")), None),  # no tree printed
        (Port(merge=(128, "", "refused: subcommand merge-tree")), None),  # the host refused
        (Port(merge=RuntimeError("ssh: connection closed")), None),  # transport
        (Port(diff=(128, "", "bad object")), None),
    ],
)
def test_anything_short_of_the_proof_is_false_or_unknown(port, expected):
    assert obsolete_delivery.content_landed(port, "graeae-hive", TARGET, HEAD) is expected


def test_a_port_without_the_read_or_a_head_that_is_the_target_is_unknown():
    assert obsolete_delivery.content_landed(object(), "r", TARGET, HEAD) is None
    assert obsolete_delivery.content_landed(Port(), "r", TARGET, TARGET) is None


def test_the_unmerged_check_records_the_content_proof_with_its_ttl(monkeypatch):
    from hive.cp import live_mergetrain

    port = Port()
    live_mergetrain.set_port(port)
    try:
        runner._UNMERGED_CACHE.clear()
        runner._CONTENT_LANDED.clear()
        key = ("graeae-hive", "hv/x", "main")
        verdicts = runner._delivered_unmerged_sync([key], NOW)
        assert verdicts == {key: (True, HEAD)}
        assert runner.content_landed_facts([key], NOW) == {key: True}
        assert runner.content_landed_facts([key], NOW + runner.UNMERGED_TTL_S + 1) == {}
        # a False or unknown answer is no fact
        runner._CONTENT_LANDED[key] = (NOW, False)
        assert runner.content_landed_facts([key], NOW) == {}
    finally:
        live_mergetrain.set_port(None)
        runner._UNMERGED_CACHE.clear()
        runner._CONTENT_LANDED.clear()


# ---------------------------------------------------------------------------
# The fact, the engine and the handler
# ---------------------------------------------------------------------------


def _life(**extra):
    row = {
        "job_id": "ob1",
        "state": "awaiting_review",
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "target_branch": "main",
        "head_sha": HEAD,
        "has_commits": True,
        "pushed": True,
        "entered_at": NOW - 3600,
    }
    row.update(extra)
    return row


KEY = ("graeae-hive", "hv/x", "main")


def test_the_fact_rides_the_row_only_when_proven_and_the_head_is_not_merged():
    rows = asyncio.run(runner.with_superseded([_life()], content_landed={KEY: True}))
    assert rows[0]["content_landed"] is True
    rows = asyncio.run(runner.with_superseded([_life()], branch_merged={KEY: True}, content_landed={KEY: True}))
    assert rows[0]["head_merged_into_target"] is True and "content_landed" not in rows[0]
    rows = asyncio.run(runner.with_superseded([_life()], content_landed={}))
    assert "content_landed" not in rows[0]


def test_the_engine_closes_the_row_as_superseded_with_the_content_proof():
    row = _life(content_landed=True)
    assert runner.triage_class(row) == disposition.Triage.SUPERSEDED_BY_MERGED.value
    facts = runner.facts_for({**row, "triage_class": runner.triage_class(row)}, now=NOW)
    assert facts.content_landed is True and facts.head_merged_into_target is None
    assert disposition.superseded_evidence(facts) == {"content_landed": True, "merge_proof": "merge_tree_unchanged"}
    decided = disposition.decide(facts)
    assert decided.action is disposition.Action.CLOSE_WITH_EVIDENCE
    assert "other shas" in decided.reason
    assert decided.evidence == {"content_landed": True, "merge_proof": "merge_tree_unchanged"}


def test_without_the_fact_nothing_changes():
    row = _life()
    assert runner.triage_class(row) != disposition.Triage.SUPERSEDED_BY_MERGED.value
    facts = runner.facts_for(row, now=NOW)
    assert disposition.superseded_evidence(facts) == {}


class Client:
    def __init__(self):
        self.calls = []

    def reclassify(self, ids, status, reason, fields=None):
        self.calls.append((list(ids), status, reason, fields or {}))
        return {"ok": list(ids)}


def _entry():
    return {
        "job_id": "ob1",
        "rule": "superseded_by_merged",
        "action": "close_with_evidence",
        "outcome": {"evidence": {"content_landed": True, "merge_proof": "merge_tree_unchanged"}},
    }


def test_the_handler_cancels_the_row_with_the_doctors_obsolete_delivery_evidence():
    client = Client()
    live_registry.close_with_evidence(client, _entry(), _life(content_landed=True))
    ((ids, status, reason, fields),) = client.calls
    assert ids == ["ob1"] and status == "cancelled"
    assert reason.startswith(f"obsolete_delivery:superseded: the content of {HEAD[:12]} is already in main")
    proof = fields["closure_evidence"]
    assert proof["rule"] == "settle_obsolete_delivery" and proof["outcome"] == "superseded"
    assert proof["merge_proof"] == "merge_tree_unchanged" and proof["head_sha"] == HEAD and proof["target"] == "main"
    assert fields["failure_reason"] == "superseded"


@pytest.mark.parametrize(
    ("row", "refusal"),
    [
        (_life(repo="riskyeats"), "lane_b_excluded"),
        (_life(kind="review:build:zeroclaw"), "not_a_work_row"),
        (_life(status="done"), "not_delivered"),
        (_life(status="queued"), "in_flight"),  # a worker holds it: refused before the status check
        (_life(head_merged_into_target=True), "head_is_merged"),
        (_life(head_sha=""), "no_head_or_target"),
        (_life(target_branch=""), "no_head_or_target"),
    ],
)
def test_the_handler_refuses(row, refusal):
    client = Client()
    with pytest.raises(live_registry.Refused, match=refusal):
        live_registry.close_with_evidence(client, _entry(), row)
    assert client.calls == []


def test_a_merged_head_keeps_its_done_close():
    client = Client()
    entry = _entry()
    entry["outcome"]["evidence"] = {"head_merged_into_target": True}
    live_registry.close_with_evidence(client, entry, _life(head_merged_into_target=True))
    assert client.calls[0][1] == "done"
