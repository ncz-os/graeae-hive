"""The superseded settle: a needs-review row whose branch moved on to a newer row's delivery closes (2026-11-11).

Drain 2026-11-11: 48 of 118 merge_ready rows were judged at a head their branch had moved past; every one was
an ancestor of the tip, and 43 of those tips were delivered by a NEWER open row on the same branch. The verifier
measures the tip (``verification_head_moved``), so the old row could never verify or merge; the newer row's merge
carries its commits. This pins :mod:`hive.cp.closure_sweep`'s settle:

* the close needs git proof on the repository host (``refs/heads/<branch>`` contains the row's head and is a
  different commit) AND a newer open row on the same branch whose delivered head IS that tip;
* a refuted or missing proof, a tip that is nobody's visible delivery, a terminal or older "owner" -- each is a
  record (or nothing), never a close;
* the handler refuses an entry without the proof or the owner; lane B is never closed.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import closure_sweep
from hive.cp.live_registry import Refused

OLD = "a" * 40
TIP = "b" * 40
BASE = "c" * 40
NOW = 1_762_000_000.0


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.setattr(closure_sweep, "_TIP_PROOFS", {})
    monkeypatch.delenv("HIVE_CP_CLOSURE_SWEEP", raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP", raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")


def _row(jid, *, head, started, status="needs-review", repo="graeae-hive", branch="hv/topic", kind="build:widget"):
    return {
        "id": jid,
        "kind": kind,
        "status": status,
        "repo": repo,
        "head_branch": branch,
        "base_branch": "main",
        "started_at": started,
        "result": {"head_sha": head, "base_sha": BASE, "remote_verified": True, "commits": [{"sha": head}]},
    }


class _FakeConn:
    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self_inner):
                return []

        return _Cursor()


class _Port:
    """``run_git`` answers: the branch tip, and whether ``OLD`` is an ancestor of it."""

    def __init__(self, tip=TIP, ancestor=0, fail=False):
        self.tip, self.ancestor, self.fail, self.calls = tip, ancestor, fail, []

    def run_git(self, repo, *args):
        self.calls.append((repo, *args))
        if self.fail:
            raise OSError("no route to host")
        if args[0] == "rev-parse":
            return (0, self.tip + "\n", "") if self.tip else (1, "", "")
        if args[0] == "merge-base":
            return self.ancestor, "", ""
        return 1, "", ""


class _FakeClient:
    def __init__(self):
        self.calls = []

    def reclassify(self, ids, status, reason, fields=None):
        self.calls.append((list(ids), status, reason, dict(fields or {})))
        return {"ok": True}


def _decide(jobs, port, now=NOW):
    proof = closure_sweep.git_proof_via(port) if port is not None else None
    entries, _reason = asyncio.run(closure_sweep.decide(_FakeConn(), jobs, now=now, git_proof=proof))
    return entries


def _closes(entries):
    return [e for e in entries if e.get("action") == closure_sweep.ACT_CLOSE_SUPERSEDED]


def _records(entries, jid="old"):
    return [e for e in entries if e.get("rule") == closure_sweep.RULE_SUPERSEDED and e.get("job_id") == jid]


def _pair(**owner):
    return [_row("old", head=OLD, started=NOW - 7200), _row("new", head=TIP, started=NOW - 600, **owner)]


class TestCloses:
    def test_old_row_closes_with_git_proven_evidence(self):
        port = _Port()
        closes = _closes(_decide(_pair(), port))
        assert [e["job_id"] for e in closes] == ["old"]
        evidence = closes[0]["outcome"]["evidence"]
        assert evidence["git_proven"] == closure_sweep.PROVEN_HEAD_IN_TIP
        assert evidence["head_sha"] == OLD and evidence["branch_tip"] == TIP
        assert evidence["superseded_by"] == "new"
        assert ("graeae-hive", "merge-base", "--is-ancestor", OLD, TIP) in port.calls

    def test_the_tip_is_read_without_a_peeling_suffix(self):
        # live 2026-11-11 10:20Z: "refs/heads/<b>^{commit}" exited 1 through the repository host's shell
        port = _Port()
        _decide(_pair(), port)
        assert ("graeae-hive", "rev-parse", "--verify", "-q", "refs/heads/hv/topic") in port.calls

    def test_a_done_owner_still_supersedes(self):
        assert [e["job_id"] for e in _closes(_decide(_pair(status="done"), _Port()))] == ["old"]

    def test_the_newer_row_is_never_closed(self):
        entries = _decide(_pair(), _Port())
        assert all(e.get("job_id") != "new" for e in _closes(entries))

    def test_the_closed_row_gets_no_other_entry(self):
        entries = _decide(_pair(), _Port())
        assert [e["action"] for e in entries if e.get("job_id") == "old"] == [closure_sweep.ACT_CLOSE_SUPERSEDED]


class TestNeverClosesUnproven:
    def test_head_not_in_tip_is_a_record(self):
        entries = _decide(_pair(), _Port(ancestor=1))
        assert _closes(entries) == []
        assert "refuted" in _records(entries)[0]["outcome"]["reason"]

    def test_head_is_tip_is_a_record(self):
        entries = _decide(_pair(), _Port(tip=OLD))
        assert _closes(entries) == []
        assert "head_is_tip" in _records(entries)[0]["outcome"]["reason"]

    def test_tip_that_is_not_the_owner_head_is_a_record(self):
        entries = _decide(_pair(), _Port(tip="d" * 40))
        assert _closes(entries) == []
        assert "not the newer row" in _records(entries)[0]["outcome"]["reason"]

    def test_unreachable_git_is_a_record(self):
        entries = _decide(_pair(), _Port(fail=True))
        assert _closes(entries) == []
        assert "unavailable" in _records(entries)[0]["outcome"]["reason"]

    def test_no_port_is_a_record(self):
        entries = _decide(_pair(), None)
        assert _closes(entries) == []
        assert _records(entries)

    def test_a_plain_empty_diff_proof_callable_cannot_close(self):
        entries, _ = asyncio.run(
            closure_sweep.decide(_FakeConn(), _pair(), now=NOW, git_proof=lambda repo, head, base: None)
        )
        assert _closes(entries) == []

    @pytest.mark.parametrize("status", ["failed", "cancelled", "dead-letter", "claimed", "queued"])
    def test_a_terminal_or_undelivered_owner_is_no_owner(self, status):
        entries = _decide(_pair(status=status), _Port())
        assert _closes(entries) == [] and _records(entries) == []

    def test_only_the_earlier_row_is_ever_superseded(self):
        # "late" started after "early" and delivers the tip: only "early" can close, never "late"
        jobs = [_row("late", head=OLD, started=NOW - 600), _row("early", head=TIP, started=NOW - 7200)]
        entries = _decide(jobs, _Port(tip=OLD))
        assert [e["job_id"] for e in _closes(entries)] == ["early"]
        assert _closes(entries)[0]["outcome"]["evidence"]["superseded_by"] == "late"

    def test_a_review_child_on_the_branch_is_no_owner(self):
        jobs = [
            _row("old", head=OLD, started=NOW - 7200),
            _row("rv", head=TIP, started=NOW - 60, kind="review:build:widget"),
        ]
        entries = _decide(jobs, _Port())
        assert _closes(entries) == [] and _records(entries) == []

    def test_another_branch_is_no_owner(self):
        jobs = [_row("old", head=OLD, started=NOW - 7200), _row("new", head=TIP, started=NOW - 60, branch="hv/other")]
        assert _closes(_decide(jobs, _Port())) == []

    def test_lane_b_is_never_closed(self):
        jobs = [
            _row("old", head=OLD, started=NOW - 7200, repo="riskyeats"),
            _row("new", head=TIP, started=NOW - 60, repo="riskyeats"),
        ]
        assert _closes(_decide(jobs, _Port())) == []

    def test_proofs_are_capped_per_tick(self, monkeypatch):
        monkeypatch.setattr(closure_sweep, "SUPERSEDED_PROOFS_PER_TICK", 2)
        jobs = []
        for i in range(4):
            jobs += [
                _row(f"old{i}", head=OLD, started=NOW - 7200, branch=f"hv/t{i}"),
                _row(f"new{i}", head=TIP, started=NOW - 60, branch=f"hv/t{i}"),
            ]
        assert len(_closes(_decide(jobs, _Port()))) == 2


def _rows(n, prefix="t"):
    jobs = []
    for i in range(n):
        jobs += [
            _row(f"old{prefix}{i}", head=OLD, started=NOW - 7200 + i, branch=f"hv/{prefix}{i}"),
            _row(f"new{prefix}{i}", head=TIP, started=NOW - 60, branch=f"hv/{prefix}{i}"),
        ]
    return jobs


class TestProofBudget:
    def test_a_proved_row_is_not_proved_again_within_the_ttl(self):
        port = _Port(ancestor=1)  # refuted: the row stays open
        _decide(_pair(), port)
        before = len(port.calls)
        entries = _decide(_pair(), port, now=NOW + 60)
        assert len(port.calls) == before
        assert "refuted" in _records(entries)[0]["outcome"]["reason"]

    def test_the_budget_moves_on_to_rows_behind_the_oldest(self, monkeypatch):
        # a budget of 2 proofs: the second tick must reach rows the first could not prove
        monkeypatch.setattr(closure_sweep, "SUPERSEDED_PROOFS_PER_TICK", 2)

        class _Mixed(_Port):
            def run_git(self, repo, *args):
                self.calls.append((repo, *args))
                if args[0] == "rev-parse":
                    return 0, TIP, ""
                return 0, "", ""

        jobs = _rows(4)
        port = _Mixed()
        first = {e["job_id"] for e in _closes(_decide(jobs, port))}
        second = {e["job_id"] for e in _closes(_decide(jobs, port, now=NOW + 60))}
        assert len(first) == 2
        assert second - first  # the next tick reached rows the first tick could not prove

    def test_the_proof_is_asked_again_after_the_ttl(self):
        port = _Port(ancestor=1)
        _decide(_pair(), port)
        before = len(port.calls)
        _decide(_pair(), port, now=NOW + closure_sweep.SUPERSEDED_PROOF_TTL_S + 1)
        assert len(port.calls) > before

    def test_an_unreachable_host_is_asked_again_next_tick(self):
        port = _Port(fail=True)
        _decide(_pair(), port)
        before = len(port.calls)
        _decide(_pair(), port, now=NOW + 60)
        assert len(port.calls) > before


class TestHandler:
    def _entry(self):
        return _closes(_decide(_pair(), _Port()))[0]

    def test_handler_cancels_with_superseded_evidence(self):
        client = _FakeClient()
        entry = self._entry()
        closure_sweep.close_superseded_on_branch(
            client, entry, {"job_id": "old", "repo": "graeae-hive", "status": "needs-review"}
        )
        [(ids, status, reason, fields)] = client.calls
        assert ids == ["old"] and status == "cancelled"
        assert fields["failure_reason"] == "superseded"
        assert fields["closure_evidence"]["superseded_by"] == "new"
        assert fields["closure_evidence"]["branch_tip"] == TIP
        assert "superseded by new" in reason

    def test_handler_refuses_an_entry_without_proof(self):
        entry = self._entry()
        entry["outcome"]["evidence"]["git_proven"] = "refuted"
        with pytest.raises(Refused):
            closure_sweep.close_superseded_on_branch(
                _FakeClient(), entry, {"job_id": "old", "repo": "graeae-hive", "status": "needs-review"}
            )

    def test_handler_refuses_an_entry_without_owner(self):
        entry = self._entry()
        entry["outcome"]["evidence"]["superseded_by"] = ""
        with pytest.raises(Refused):
            closure_sweep.close_superseded_on_branch(
                _FakeClient(), entry, {"job_id": "old", "repo": "graeae-hive", "status": "needs-review"}
            )

    def test_handler_refuses_lane_b(self):
        entry = self._entry()
        with pytest.raises(Refused):
            closure_sweep.close_superseded_on_branch(
                _FakeClient(), entry, {"job_id": "old", "repo": "riskyeats", "status": "needs-review"}
            )

    def test_the_action_is_registered(self):
        from hive.cp import live_registry

        assert live_registry.handler_for(closure_sweep.LOOP, closure_sweep.ACT_CLOSE_SUPERSEDED) is not None
