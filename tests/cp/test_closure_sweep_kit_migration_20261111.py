"""22:26Z item (4), sweep 2 of "one at a time": the closure sweep moves onto
the sweep kit (``hv/ltd-cp-closure-sweep-kit-20261111``).

The kit's one Decision schema and typed Effects replace the sweep's own entry
builders -- WHAT to do, never the doing (``sweep_kit.WriteFields`` for the
guarded state repair, ``SubmitReview`` for the capped strong dispatch,
``Close`` for the empty-diff and superseded settles, ``Park`` for every
explanation). Pinned here:

1. the row decisions ARE kit decisions carrying the typed effects;
2. the per-row effects -- ``(job_id, rule, action)`` -- are UNCHANGED, proven
   through the decision-log replay harness (``decision_log.same_effects``);
3. the input identity the live handlers and the recorder dedupe on is
   byte-stable, and the close handler's own read (``outcome.evidence``) is
   intact;
4. the accounting summary entry is unchanged beside the decisions.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import closure_sweep, decision_log, runner, sweep_kit

TIP = "a" * 40
BASE = "c" * 40
#: above ``doctor_closure.plausible_since``'s 1e9 floor so ``since`` persists
NOW = 1_762_000_000.0


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """No ambient kill switch or review policy may leak into a test."""
    monkeypatch.delenv("HIVE_CP_CLOSURE_SWEEP", raising=False)
    monkeypatch.delenv("HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP", raising=False)
    monkeypatch.delenv("HIVE_CP_CLOSURE_ANNOTATE", raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")
    monkeypatch.setattr(closure_sweep, "_TIP_PROOFS", {})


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


def _child(jid="c1", *, parent="w1", verdict="approve", head=TIP, model="muse-spark-1.3"):
    return {
        "id": jid,
        "kind": "review:build:widget-20261111",
        "status": "done",
        "parent_job_id": parent,
        "claimed_model": model,
        "ended_at": 900.0,
        "result": {"verdict": {"verdict": verdict, "head": head, "model": model}},
    }


def _empty_diff_child(jid="c3", *, parent="w3"):
    return {
        "id": jid,
        "kind": "review:build:widget-20261111",
        "status": "done",
        "parent_job_id": parent,
        "result": {"review_direct": "empty_diff"},
    }


def _pick_muse(_row):
    return [{"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"}]


class _FakeConn:
    """Nothing has been decided yet (the decide's already-decided probe)."""

    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self):
                return []

        return _Cursor()


def _git_proof_head_in_base(_repo, _head, _base):
    return {"git_proven": closure_sweep.PROVEN_HEAD_IN_BASE}


def _facts(*, kids=None, git_proof=None, branches=None, done_rows=(), cap=3):
    """The decide's injected seams, fixed: the per-row answer is then pure."""
    kids = kids or {}
    return closure_sweep.Facts(
        kids_of=lambda jid: (list(kids.get(jid, ())), ""),
        branches=branches or {},
        done_rows=done_rows,
        pick=_pick_muse,
        git_proof=git_proof,
        now=NOW,
        cap=cap,
    )


def _decisions(rows, *, kids=None, git_proof=None, decided=None, **kw):
    decisions, _summary = closure_sweep.decisions_for(
        list(rows), set(decided or ()), _facts(kids=kids, git_proof=git_proof, **kw)
    )
    return decisions


async def _entries(rows, **kw):
    entries, _reason = await closure_sweep.decide(
        _FakeConn(), list(rows), now=NOW, pick=_pick_muse, **kw
    )
    return entries


# ------------------------------------------------------- the typed decisions


def test_the_row_decisions_are_kit_decisions_carrying_typed_effects():
    rows = [_row("w1"), _row("w2"), _row("w3"), _row("w4", repo="riskyeats")]
    gap_row = _row("w5")
    gap_row["result"] = {}
    rows.append(gap_row)
    kids = {"w1": [_child()], "w3": [_empty_diff_child()]}
    decisions = _decisions(rows, kids=kids, git_proof=_git_proof_head_in_base)
    assert decisions and all(isinstance(d, sweep_kit.Decision) for d in decisions)
    by_id = {}
    for d in decisions:
        by_id.setdefault(d.job_id, d)
    assert by_id["w1"].effect.kind == "write_fields"  # WriteFields: the guarded repair
    assert by_id["w2"].effect.kind == "submit_review"  # SubmitReview: the capped dispatch
    assert by_id["w3"].effect.kind == "close"  # Close: the empty-diff settle
    assert by_id["w4"].effect.kind == "park"  # Park: the lane-B refusal
    assert by_id["w5"].effect.kind == "park"  # Park: the gap explanation
    assert by_id["w1"].action == closure_sweep.ACT_RECORD_CLOSURE_STATE
    assert by_id["w2"].action == closure_sweep.ACT_SUBMIT_STRONG_REVIEW
    assert by_id["w3"].action == closure_sweep.ACT_CLOSE_EMPTY_DIFF_PARENT


def test_the_execution_names_are_unchanged():
    """The effect identity -- the equivalence contract -- is byte-stable."""
    rows = [_row("w1"), _row("w2"), _row("w3")]
    kids = {"w1": [_child()], "w3": [_empty_diff_child()]}
    decisions = _decisions(rows, kids=kids, git_proof=_git_proof_head_in_base)
    assert sorted((d.job_id, d.rule, d.action) for d in decisions) == [
        ("w1", closure_sweep.RULE_CLOSURE, closure_sweep.ACT_RECORD_CLOSURE_STATE),
        ("w2", closure_sweep.RULE_CLOSURE, closure_sweep.ACT_SUBMIT_STRONG_REVIEW),
        ("w3", closure_sweep.RULE_CLOSURE, closure_sweep.ACT_CLOSE_EMPTY_DIFF_PARENT),
    ]


def test_the_actions_keep_the_inputs_the_handlers_and_dedupe_read():
    entries = asyncio.run(_entries([_row("w1"), _child(), _row("w2")]))
    w1 = next(e for e in entries if e.get("job_id") == "w1")
    assert w1["tier"] == "automatic"
    assert set(w1["inputs"]) == {"repo", "status", "reason", "updates", "expected"}
    assert w1["inputs"]["repo"] == "graeae-hive"
    assert w1["inputs"]["status"] == "needs-review"
    assert w1["inputs"]["reason"] == "strong_approved"  # the closure word, unchanged
    assert w1["inputs"]["expected"] == {
        "review_state": None,
        "head_sha": TIP,
        "commits": [{"sha": TIP}],
        "merge_ready": None,
        "doctor_next": None,
        "remote_verified": True,
    }
    w2 = next(e for e in entries if e.get("job_id") == "w2")
    assert set(w2["inputs"]) == {"repo", "status", "reason", "route", "attempt", "expected"}
    assert w2["inputs"]["reason"] == "strong_review_requested"
    assert w2["inputs"]["route"] == {"id": "muse", "model_id": "muse-spark-1.3", "family": "meta"}
    assert w2["inputs"]["attempt"] == 1


def test_the_close_keeps_the_evidence_the_handler_reads():
    entries = asyncio.run(
        _entries([_row("w3"), _empty_diff_child()], git_proof=_git_proof_head_in_base)
    )
    w3 = next(e for e in entries if e.get("job_id") == "w3")
    assert w3["action"] == closure_sweep.ACT_CLOSE_EMPTY_DIFF_PARENT
    assert w3["inputs"] == {
        "repo": "graeae-hive",
        "status": "needs-review",
        "reason": "empty_diff_close",
        "git_proven": closure_sweep.PROVEN_HEAD_IN_BASE,
        "base_sha": BASE,
        "head_sha": TIP,
    }
    # the close handler's own read: entry["outcome"]["evidence"]
    assert w3["outcome"]["evidence"] == {
        "close_reason": "empty_diff",
        "git_proven": closure_sweep.PROVEN_HEAD_IN_BASE,
        "base_sha": BASE,
        "head_sha": TIP,
        "review_child": "c3",
        "base_branch": "main",
    }


# --------------------------------------------------- the equivalence proofs


def _children_get(by_parent):
    """The replay's children listing: the tick's rows snapshot holds no child rows."""

    def get(path):
        if "parent_job_id=" in str(path):
            jid = str(path).split("parent_job_id=")[1].split("&")[0]
            return {"jobs": list(by_parent.get(jid, ()))}
        return None

    return get


def test_a_replay_of_a_logged_tick_reproduces_the_effects(tmp_path):
    """The acceptance test of the 22:26Z order: same rows -> same effects."""

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            rows = [_row("w1"), _child(), _row("w2"), _row("w3"), _empty_diff_child(), _row("w4", repo="riskyeats")]
            entries = await _entries(rows, git_proof=_git_proof_head_in_base)
            tick_id = await decision_log.record_tick(conn, closure_sweep.LOOP, rows, entries, now=NOW)
            tick = await decision_log.load_tick(conn, tick_id)
            kids = {"w1": [_child()], "w3": [_empty_diff_child()]}
            replayed = await decision_log.replay(
                lambda rs, now: closure_sweep.decide(
                    _FakeConn(),
                    rs,
                    now=now,
                    get=_children_get(kids),
                    pick=_pick_muse,
                    git_proof=_git_proof_head_in_base,
                ),
                tick,
            )
            return decision_log.same_effects(tick["entries"], replayed)

    ok, detail = asyncio.run(scenario())
    assert ok, detail


def test_the_characterisation_pin_still_holds():
    rows = [_row("w1"), _child(), _row("w2"), _row("w3"), _empty_diff_child(), _row("w4", repo="riskyeats")]
    assert decision_log.effects(asyncio.run(_entries(rows, git_proof=_git_proof_head_in_base))) == [
        ("w1", closure_sweep.RULE_CLOSURE, closure_sweep.ACT_RECORD_CLOSURE_STATE),
        ("w2", closure_sweep.RULE_CLOSURE, closure_sweep.ACT_SUBMIT_STRONG_REVIEW),
        ("w3", closure_sweep.RULE_CLOSURE, closure_sweep.ACT_CLOSE_EMPTY_DIFF_PARENT),
        ("w4", closure_sweep.RULE_LANE_B, closure_sweep.ACTION_EXPLAINED),
    ]


def test_the_summary_entry_keeps_the_accounting_beside_the_decisions():
    rows = [_row("w1"), _child(), _row("w2"), _row("w3"), _empty_diff_child(), _row("w4", repo="riskyeats")]
    entries = asyncio.run(_entries(rows, git_proof=_git_proof_head_in_base))
    summary = entries[-1]
    assert summary["job_id"] is None
    assert summary["rule"] == closure_sweep.RULE_SUMMARY
    assert summary["action"] == closure_sweep.ACTION_EXPLAINED
    assert summary["outcome"]["scanned"] == 4
    assert summary["outcome"]["acted"] == 3
    assert summary["outcome"]["explained"] == 1
    assert summary["outcome"]["unexplained"] == []
