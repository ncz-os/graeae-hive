"""The empty-diff parent close: record it, re-prove it on git, close the parent (03:30Z).

Measured 2026-11-11 03:00-03:30Z: most review failures are zoder exit 20 in
~1.4 s ("read-only review wrote no verdict (empty_diff)") on needs-review rows
whose branch has no diff against its base: the content is already in the
target. The parent stays needs-review, so every reviewer keeps spending a
review on it, and each counts as a failure. This pins the control-plane half
(:mod:`hive.cp.closure_sweep`):

* when a review child of a row ends ``empty_diff`` (``review_direct`` empty_diff
  / the empty-diff markers / a dispatch close reason of nothing-to-review), the
  sweep records it and CLOSES the parent with evidence
  ``closure_evidence {reason: empty_diff, base_sha, head_sha, git_proven}``,
  bus status ``done`` (merged-equivalent) when git proves "head is ancestor of
  base" and ``cancelled`` (with ``failure_reason``) when it proves
  "tree-equal";
* the proof is re-computed on ARGONAS (``git merge-base --is-ancestor`` or
  ``git diff --quiet``) through an injectable port, so one bad worker cannot
  close a real row: a REFUTED proof (head not in base, trees differ) never
  closes, and no proof at all is an observation only -- never a silent drop;
* lane B is never closed (the sweep's lane-B rule first, and the handler
  refuses a forged entry);
* a row already handled by the lifecycle entries keeps its own words (no
  annotation pass entry rides along).

The counting half: an empty-diff review outcome is NOT a failure in the
failure-class rate SLO (:mod:`hive.cp.alerts`) and never opens a reviewer route
circuit (:mod:`hive.cp.routes`) -- it says nothing about the route.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import alerts, closure_sweep, failure_classes, routes
from hive.cp.live_registry import Refused

TIP = "a" * 40
BASE = "c" * 40
#: above ``doctor_closure.plausible_since``'s 1e9 floor so ``since`` persists
NOW = 1_762_000_000.0

PROVEN_HEAD_IN_BASE = "head is ancestor of base"
PROVEN_TREE_EQUAL = "tree-equal"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """No ambient kill switch or review policy may leak into a test."""
    monkeypatch.delenv("HIVE_CP_CLOSURE_SWEEP", raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP", raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")


# ---------------------------------------------------------------------------
# fixtures (the closure-loop harness's shapes)
# ---------------------------------------------------------------------------


def _row(jid="w1", *, tip=TIP, status="needs-review", repo="graeae-hive", **result_extra):
    result = {
        "head_sha": tip,
        "base_sha": BASE,
        "remote_verified": True,
        "commits": [{"sha": tip}],
        "models": {"author": "gpt-oss-20b"},
    }
    result.update(result_extra)
    return {
        "id": jid,
        "kind": "build:widget",
        "status": status,
        "repo": repo,
        "head_branch": f"hv/{jid}",
        "base_branch": "main",
        "result": result,
    }


def _child(jid="c1", *, parent="w1", status="failed", **result_extra):
    result = {
        "base_sha": BASE,
        "head_sha": TIP,
        "failure_reason": "reviewer_unavailable",
        "error": "no review chunks were generated",
    }
    result.update(result_extra)
    return {
        "id": jid,
        "kind": "review:build:widget-20261111",
        "status": status,
        "parent_job_id": parent,
        "result": result,
    }


class _FakeConn:
    """Answers the already-decided query with pre-loaded (job_id, rule, outcome) rows."""

    def __init__(self, decided=()):
        self.decided = list(decided)
        self.queries = []

    async def execute(self, sql, params=()):
        self.queries.append((sql, tuple(params)))
        rows = [(jid, rule, outcome) for (jid, rule, outcome) in self.decided]
        wanted = {p for p in params if isinstance(p, str)}

        class _Cursor:
            def fetchall(self_inner):
                return [r for r in rows if not wanted or r[0] in wanted]

        return _Cursor()


class _FakeClient:
    """Captures the handler's one bus write (``reclassify``)."""

    def __init__(self):
        self.calls = []

    def reclassify(self, ids, status, reason, fields=None):
        self.calls.append((list(ids), status, reason, dict(fields or {})))
        return {"ok": True, "job": {"id": (ids or [""])[0], "status": status}}


def _decide(jobs, *, conn=None, get=None, pick=None, git_proof=None, now=NOW):
    conn = conn if conn is not None else _FakeConn()
    entries, reason = asyncio.run(closure_sweep.decide(conn, jobs, now=now, get=get, pick=pick, git_proof=git_proof))
    return entries, reason


def _proof(proven):
    def prove(repo, head, base):
        return {"git_proven": proven}

    return prove


def _close_entries(entries):
    return [e for e in entries if e.get("action") == closure_sweep.ACT_CLOSE_EMPTY_DIFF_PARENT]


def _explained(entries):
    return [e for e in entries if e.get("action") == closure_sweep.ACTION_EXPLAINED]


# ---------------------------------------------------------------------------
# decide: the close entry and its evidence
# ---------------------------------------------------------------------------


class TestDecideClosesWithProof:
    def test_head_in_base_proof_emits_close_entry_with_evidence(self):
        entries, _reason = _decide([_row(), _child()], git_proof=_proof(PROVEN_HEAD_IN_BASE))
        closes = _close_entries(entries)
        assert [e["job_id"] for e in closes] == ["w1"]
        evidence = closes[0]["outcome"]["evidence"]
        assert evidence["close_reason"] == "empty_diff"
        assert evidence["git_proven"] == PROVEN_HEAD_IN_BASE
        assert evidence["base_sha"] == BASE
        assert evidence["head_sha"] == TIP
        assert evidence["review_child"] == "c1"

    def test_tree_equal_proof_emits_close_entry(self):
        entries, _reason = _decide([_row(), _child()], git_proof=_proof(PROVEN_TREE_EQUAL))
        closes = _close_entries(entries)
        assert len(closes) == 1
        assert closes[0]["outcome"]["evidence"]["git_proven"] == PROVEN_TREE_EQUAL

    def test_proof_receives_repo_head_and_base(self):
        seen = []

        def prove(repo, head, base):
            seen.append((repo, head, base))
            return {"git_proven": PROVEN_HEAD_IN_BASE}

        _decide([_row(), _child()], git_proof=prove)
        assert seen == [("graeae-hive", TIP, BASE)]

    def test_child_shas_win_over_row_shas(self):
        seen = []

        def prove(repo, head, base):
            seen.append((head, base))
            return {"git_proven": PROVEN_HEAD_IN_BASE}

        other = "d" * 40
        _decide([_row(), _child(head_sha=other, base_sha="e" * 40)], git_proof=prove)
        assert seen == [(other, "e" * 40)]

    def test_the_row_gets_no_state_or_annotate_entry_alongside_the_close(self):
        entries, _reason = _decide([_row(), _child()], git_proof=_proof(PROVEN_HEAD_IN_BASE))
        mine = [e for e in entries if e.get("job_id") == "w1"]
        assert [e["action"] for e in mine] == [closure_sweep.ACT_CLOSE_EMPTY_DIFF_PARENT]


class TestDecideNeverClosesUnproven:
    def test_refuted_proof_records_the_claim_and_leaves_the_row(self):
        entries, _reason = _decide([_row(), _child()], git_proof=_proof("refuted"))
        assert _close_entries(entries) == []
        records = [e for e in _explained(entries) if e.get("job_id") == "w1"]
        assert len(records) == 1
        assert records[0]["rule"] == closure_sweep.RULE_EMPTY_DIFF
        assert "refuted" in records[0]["outcome"]["reason"]

    def test_no_proof_port_is_an_observation_never_a_close(self):
        entries, _reason = _decide([_row(), _child()], git_proof=None)
        assert _close_entries(entries) == []
        records = [e for e in _explained(entries) if e.get("job_id") == "w1"]
        assert len(records) == 1
        assert records[0]["rule"] == closure_sweep.RULE_EMPTY_DIFF
        assert "unavailable" in records[0]["outcome"]["reason"]
        # never a silent drop: the record names the child that ended empty_diff
        # (22:26Z item 5: the explained entry's audit extras ride the typed
        # outcome's ``evidence`` -- ``Park.evidence`` -- no longer flat keys)
        assert records[0]["outcome"]["evidence"]["empty_diff_child"] == "c1"

    def test_an_unreachable_git_records_and_never_stops_the_sweep(self):
        def prove(repo, head, base):
            raise OSError("no route to host")

        entries, _reason = _decide([_row("w1"), _child(), _row("w2"), _child("c2", parent="w2")], git_proof=prove)
        assert _close_entries(entries) == []
        records = [e for e in _explained(entries) if e.get("rule") == closure_sweep.RULE_EMPTY_DIFF]
        assert sorted(e["job_id"] for e in records) == ["w1", "w2"]

    def test_a_row_without_shas_records_but_never_closes(self):
        child = _child()
        child["result"] = {"error": "no review chunks were generated"}
        row = _row()
        del row["result"]["base_sha"]
        del row["result"]["head_sha"]
        entries, _reason = _decide([row, child], git_proof=_proof(PROVEN_HEAD_IN_BASE))
        assert _close_entries(entries) == []
        records = [e for e in _explained(entries) if e.get("job_id") == "w1"]
        assert len(records) == 1
        assert records[0]["rule"] == closure_sweep.RULE_EMPTY_DIFF

    def test_lane_b_is_never_closed(self):
        entries, _reason = _decide([_row(repo="riskyeats"), _child()], git_proof=_proof(PROVEN_HEAD_IN_BASE))
        assert _close_entries(entries) == []
        lane = [e for e in _explained(entries) if e.get("job_id") == "w1"]
        assert lane and lane[0]["rule"] == closure_sweep.RULE_LANE_B


class TestDecideDetection:
    @pytest.mark.parametrize(
        "result_extra",
        [
            {"failure_reason": "reviewer_unavailable", "error": "no review chunks were generated"},
            {"failure_reason": "reviewer_unavailable", "error": "review incomplete: no review chunks"},
            {"failure_reason": "loop_unresolved", "error": "no commits on top of base deadbeef; exit code 20"},
            {"failure_reason": "reviewer_unavailable", "error": "read-only review wrote no verdict (empty_diff)"},
            {"failure_reason": "reviewer_unavailable", "error": "x", "review_direct": "empty_diff"},
            {"failure_reason": "", "error": "", "closure_evidence": {"reason": "nothing_to_review"}},
        ],
        ids=["chunks", "incomplete", "no-commits", "no-verdict", "review_direct", "dispatch-close"],
    )
    def test_every_empty_diff_shape_closes_with_proof(self, result_extra):
        entries, _reason = _decide([_row(), _child(**result_extra)], git_proof=_proof(PROVEN_HEAD_IN_BASE))
        assert len(_close_entries(entries)) == 1

    def test_a_real_verdict_child_is_not_empty_diff(self):
        child = _child(status="done", error="", failure_reason="")
        child["result"]["verdict"] = {"verdict": "request_changes", "head": TIP, "model": "qwen38"}
        entries, _reason = _decide([_row(), child], git_proof=_proof(PROVEN_HEAD_IN_BASE))
        assert _close_entries(entries) == []
        assert not [e for e in _explained(entries) if e.get("rule") == closure_sweep.RULE_EMPTY_DIFF]

    def test_an_unrelated_failure_child_is_not_empty_diff(self):
        entries, _reason = _decide(
            [_row(), _child(error="push rejected", failure_reason="push_rejected")],
            git_proof=_proof(PROVEN_HEAD_IN_BASE),
        )
        assert _close_entries(entries) == []
        assert not [e for e in _explained(entries) if e.get("rule") == closure_sweep.RULE_EMPTY_DIFF]

    def test_only_review_children_trigger_the_close(self):
        not_a_review = _child()
        not_a_review["kind"] = "build:widget"
        entries, _reason = _decide([_row(), not_a_review], git_proof=_proof(PROVEN_HEAD_IN_BASE))
        assert _close_entries(entries) == []

    def test_a_row_with_a_gap_still_closes_when_the_proof_holds(self):
        """'empty delivery' rows are exactly this class: the hook pre-empts the gap explanation."""
        entries, _reason = _decide(
            [_row(files_changed=[], commits=[]), _child()], git_proof=_proof(PROVEN_HEAD_IN_BASE)
        )
        assert len(_close_entries(entries)) == 1
        assert not [
            e
            for e in _explained(entries)
            if e.get("job_id") == "w1" and "not a closure candidate" in e["outcome"].get("reason", "")
        ]


# ---------------------------------------------------------------------------
# the handler: one reclassify, the evidence shape, the refusals
# ---------------------------------------------------------------------------


class TestHandler:
    def _entry_and_row(self, proven=PROVEN_HEAD_IN_BASE):
        entries, _reason = _decide([_row(), _child()], git_proof=_proof(proven))
        return _close_entries(entries)[0], _row()

    def test_head_in_base_is_done_with_the_item_evidence_shape(self):
        entry, row = self._entry_and_row(PROVEN_HEAD_IN_BASE)
        client = _FakeClient()
        closure_sweep.close_empty_diff_parent(client, entry, row)
        assert len(client.calls) == 1
        ids, status, reason, fields = client.calls[0]
        assert ids == ["w1"]
        assert status == "done"  # merged-equivalent: the content is in the target
        proof = fields["closure_evidence"]
        assert proof["reason"] == "empty_diff"
        assert proof["base_sha"] == BASE
        assert proof["head_sha"] == TIP
        assert proof["git_proven"] == PROVEN_HEAD_IN_BASE
        assert proof["by"] == "closure_sweep/close_empty_diff_parent"
        assert "failure_reason" not in fields
        assert "empty_diff" in reason

    def test_head_in_base_carries_the_merge_target_the_bus_requires(self):
        # live 2026-11-11 10:20Z: the bus answered HTTP 422 "status done requires
        # fields.closure_evidence.merged_into (the merge proof)" to every head-in-base close
        entry, row = self._entry_and_row(PROVEN_HEAD_IN_BASE)
        client = _FakeClient()
        closure_sweep.close_empty_diff_parent(client, entry, row)
        assert client.calls[0][3]["closure_evidence"]["merged_into"] == "main"

    def test_the_lane_target_wins_over_the_row_base(self):
        entry, row = self._entry_and_row(PROVEN_HEAD_IN_BASE)
        row["target_branch"] = "deploy/integrate"
        client = _FakeClient()
        closure_sweep.close_empty_diff_parent(client, entry, row)
        assert client.calls[0][3]["closure_evidence"]["merged_into"] == "deploy/integrate"

    def test_the_evidence_base_branch_answers_when_the_row_names_none(self):
        entry, row = self._entry_and_row(PROVEN_HEAD_IN_BASE)
        del row["base_branch"]
        client = _FakeClient()
        closure_sweep.close_empty_diff_parent(client, entry, row)
        assert client.calls[0][3]["closure_evidence"]["merged_into"] == "main"

    def test_no_target_anywhere_is_refused_without_a_write(self):
        entry, row = self._entry_and_row(PROVEN_HEAD_IN_BASE)
        del row["base_branch"]
        entry["outcome"]["evidence"]["base_branch"] = ""
        client = _FakeClient()
        with pytest.raises(Refused):
            closure_sweep.close_empty_diff_parent(client, entry, row)
        assert client.calls == []

    def test_tree_equal_needs_no_merge_target(self):
        entry, row = self._entry_and_row(PROVEN_TREE_EQUAL)
        del row["base_branch"]
        entry["outcome"]["evidence"]["base_branch"] = ""
        client = _FakeClient()
        closure_sweep.close_empty_diff_parent(client, entry, row)
        assert "merged_into" not in client.calls[0][3]["closure_evidence"]

    def test_tree_equal_is_cancelled_with_failure_reason(self):
        entry, row = self._entry_and_row(PROVEN_TREE_EQUAL)
        client = _FakeClient()
        closure_sweep.close_empty_diff_parent(client, entry, row)
        ids, status, reason, fields = client.calls[0]
        assert ids == ["w1"]
        assert status == "cancelled"
        assert fields["failure_reason"] == "empty_diff"
        assert fields["closure_evidence"]["git_proven"] == PROVEN_TREE_EQUAL
        assert fields["closure_evidence"]["reason"] == "empty_diff"

    def test_a_forged_entry_without_proof_is_refused_without_a_write(self):
        entry, row = self._entry_and_row(PROVEN_HEAD_IN_BASE)
        entry["outcome"]["evidence"] = {"close_reason": "empty_diff", "head_sha": TIP, "base_sha": BASE}
        client = _FakeClient()
        with pytest.raises(Refused):
            closure_sweep.close_empty_diff_parent(client, entry, row)
        assert client.calls == []

    def test_a_refuted_proof_in_the_entry_is_refused_without_a_write(self):
        entry, row = self._entry_and_row(PROVEN_HEAD_IN_BASE)
        entry["outcome"]["evidence"]["git_proven"] = "refuted"
        client = _FakeClient()
        with pytest.raises(Refused):
            closure_sweep.close_empty_diff_parent(client, entry, row)
        assert client.calls == []

    def test_lane_b_is_refused_without_a_write(self):
        entry, row = self._entry_and_row(PROVEN_HEAD_IN_BASE)
        row["repo"] = "riskyeats"
        client = _FakeClient()
        with pytest.raises(Refused):
            closure_sweep.close_empty_diff_parent(client, entry, row)
        assert client.calls == []


# ---------------------------------------------------------------------------
# the counting half: the failure-class SLO and the route circuit
# ---------------------------------------------------------------------------


def _failed_review(**result_extra):
    result = {
        "failure_reason": "reviewer_unavailable",
        "error": "no review chunks were generated",
        "base_sha": BASE,
        "head_sha": TIP,
    }
    result.update(result_extra)
    return {"id": "r1", "kind": "review:build:widget", "status": "failed", "result": result}


def _genuine_failure():
    return {
        "id": "r2",
        "kind": "review:build:widget",
        "status": "failed",
        "result": {"failure_reason": "reviewer_unavailable", "error": "push rejected"},
    }


class TestFailureSlo:
    def test_an_empty_diff_review_is_its_own_non_failure_class(self):
        assert failure_classes.classify(_failed_review()) == failure_classes.EMPTY_DIFF_REVIEW
        assert failure_classes.EMPTY_DIFF_REVIEW in failure_classes.NON_FAILURE_CLASSES

    def test_the_rate_slo_never_counts_an_empty_diff_review(self):
        summary = alerts.failure_class_summary([_failed_review()], now=NOW, window_s=3600.0)
        # even at rate 1 and an old age the non-failure class raises no alert
        fired = alerts.failure_class_alerts(summary, now=NOW + 10_000.0, rate=1, window_s=3600.0, age_s=1.0)
        assert fired == []

    def test_a_genuine_review_failure_still_alerts(self):
        summary = alerts.failure_class_summary([_genuine_failure()], now=NOW, window_s=3600.0)
        fired = alerts.failure_class_alerts(summary, now=NOW + 10_000.0, rate=1, window_s=3600.0, age_s=1.0)
        assert [a["key"] for a in fired] == [failure_classes.OTHER]

    def test_the_remedy_is_leave_not_a_retry(self):
        remedy = failure_classes.remedy(failure_classes.failure_of(_failed_review()))
        assert remedy.action == "leave"
        assert "empty_diff" in remedy.reason

    def test_a_review_child_that_delivered_nothing_but_is_done_counts_too(self):
        done = _failed_review(status="done", failure_reason="", error="")
        done["result"]["closure_evidence"] = {"reason": "nothing_to_review"}
        assert failure_classes.classify(done) == failure_classes.EMPTY_DIFF_REVIEW


class TestRouteCircuit:
    def test_an_empty_diff_outcome_is_not_a_route_outcome(self):
        assert routes.review_outcome("muse", _failed_review(), now=NOW) is None

    def test_a_done_empty_diff_close_is_not_a_route_outcome(self):
        done = _failed_review(status="done", failure_reason="", error="")
        done["result"]["closure_evidence"] = {"reason": "nothing_to_review"}
        assert routes.review_outcome("muse", done, now=NOW) is None

    def test_a_genuine_failure_is_still_a_failure(self):
        outcome = routes.review_outcome("muse", _genuine_failure(), now=NOW)
        assert outcome is not None and outcome.ok is False

    def test_a_verdicted_done_review_is_still_a_good_outcome(self):
        done = {
            "id": "r3",
            "kind": "review:build:widget",
            "status": "done",
            "result": {"verdict": {"verdict": "approve", "head": TIP, "model": "muse"}},
        }
        outcome = routes.review_outcome("muse", done, now=NOW)
        assert outcome is not None and outcome.ok is True

    def test_the_breaker_never_opens_on_empty_diff_alone(self):
        outcomes = [o for o in (routes.review_outcome("muse", _failed_review(), now=NOW),) if o is not None]
        assert routes.route_circuit(outcomes, now=NOW) == {}
