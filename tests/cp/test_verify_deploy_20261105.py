"""The verifier and deployer decisions (INBOX item 24 / TASK E).

Both loops are proposals only: every decision is ``needs_approval``, the
deploy-window wait aside, and neither loop has a live handler. These tests pin
each decision and the two frozen windows, plus the wiring rule: with no deploy
facts the tick's table is exactly today's.
"""

from __future__ import annotations

from datetime import UTC, datetime

from hive.cp import runner, verify_deploy

NOW = 1_800_000_000.0


def _epoch(iso: str) -> float:
    return datetime.fromisoformat(iso).replace(tzinfo=UTC).timestamp()


def _row(job_id="j1", *, state="merge_ready", **facts):
    return {
        "job_id": job_id,
        "state": state,
        "repo": "graeae-hive",
        "head_branch": "hv/x",
        "head_sha": "a" * 40,
        "delivered_remote_verified": False,
        **facts,
    }


# ── the deploy window ──────────────────────────────────────────────────────


def test_the_deploy_window_is_open_outside_the_two_frozen_blocks():
    # 2026-11-05 is EST (UTC-5): 07:00, 08:30 and 19:00 are open.
    assert verify_deploy.deploy_window_open(_epoch("2026-11-05T12:00:00")) is True
    assert verify_deploy.deploy_window_open(_epoch("2026-11-05T13:30:00")) is True
    assert verify_deploy.deploy_window_open(_epoch("2026-11-06T00:00:00")) is True


def test_the_deploy_window_is_closed_inside_each_frozen_block():
    # 07:30-08:30 and 18:00-19:00 America/New_York.
    assert verify_deploy.deploy_window_open(_epoch("2026-11-05T12:30:00")) is False
    assert verify_deploy.deploy_window_open(_epoch("2026-11-05T13:29:00")) is False
    assert verify_deploy.deploy_window_open(_epoch("2026-11-05T23:00:00")) is False
    assert verify_deploy.deploy_window_open(_epoch("2026-11-05T23:59:00")) is False


# ── the verifier ──────────────────────────────────────────────────────────


def test_an_unverified_delivery_is_a_verify_delivery_proposal():
    out, reason = verify_deploy.decide_verifier([_row()], now=NOW)
    assert reason is None
    assert len(out) == 1
    decision = out[0]
    assert decision["action"] == "verify_delivery"
    assert decision["tier"] == "needs_approval"
    assert decision["rule"] == "delivery_unverified"
    assert decision["inputs"]["head_sha"] == "a" * 40


def test_a_verified_delivery_decides_nothing():
    out, _ = verify_deploy.decide_verifier([_row(delivered_remote_verified=True)], now=NOW)
    assert out == []


def test_a_head_remote_disagreement_asks_a_human():
    out, _ = verify_deploy.decide_verifier(
        [_row(delivered_remote_verified=True)],
        now=NOW,
        delivery_facts=lambda row: {"head_sha": row["head_sha"], "remote_sha": "b" * 40},
    )
    assert len(out) == 1
    assert out[0]["action"] == "ask_human"
    assert out[0]["rule"] == "delivery_integrity"
    assert out[0]["tier"] == "needs_approval"


def test_a_row_that_delivered_nothing_is_not_verified():
    out, _ = verify_deploy.decide_verifier([_row(state="authoring"), _row("j2", state="deployed")], now=NOW)
    assert out == []


def test_an_unreadable_facts_reader_is_no_facts():
    def boom(row):
        raise RuntimeError("bus down")

    out, _ = verify_deploy.decide_verifier([_row()], now=NOW, delivery_facts=boom)
    assert [d["action"] for d in out] == ["verify_delivery"]


def test_every_verifier_decision_is_needs_approval_never_automatic():
    out, _ = verify_deploy.decide_verifier([_row()], now=NOW)
    assert {d["tier"] for d in out} == {"needs_approval"}


# ── the deployer ──────────────────────────────────────────────────────────


def _facts(tip="a" * 40, deployed="b" * 40):
    return lambda: {"integrate_tip": tip, "deployed_head": deployed}


def test_a_newer_tip_is_a_deploy_proposal_inside_an_open_window():
    out, reason = verify_deploy.decide_deployer([], now=_epoch("2026-11-05T12:00:00"), deploy_facts=_facts())
    assert reason is None
    assert len(out) == 1
    decision = out[0]
    assert decision["action"] == "deploy"
    assert decision["tier"] == "needs_approval"
    assert decision["job_id"] is None
    assert decision["inputs"]["window_open"] is True


def test_the_same_tip_decides_nothing():
    out, reason = verify_deploy.decide_deployer([], now=NOW, deploy_facts=_facts(tip="c" * 40, deployed="c" * 40))
    assert out == [] and reason is None


def test_a_closed_window_waits():
    out, _ = verify_deploy.decide_deployer(
        [], now=_epoch("2026-11-05T12:30:00"), deploy_facts=_facts()
    )
    assert len(out) == 1
    assert out[0]["action"] == "wait"
    assert out[0]["tier"] == "automatic"
    assert out[0]["inputs"]["window_open"] is False


def test_incomplete_deploy_facts_skip_the_loop_with_a_reason():
    out, reason = verify_deploy.decide_deployer([], now=NOW, deploy_facts=lambda: {"integrate_tip": "a" * 40})
    assert out == []
    assert "incomplete" in reason


# ── the deploy rule: the tip must hold commits the deployed head lacks ────


def test_a_deployed_head_that_is_not_an_ancestor_decides_nothing():
    """deploy may never propose a revert: the tip must CONTAIN the deployed head."""
    out, reason = verify_deploy.decide_deployer(
        [],
        now=_epoch("2026-11-05T12:00:00"),
        deploy_facts=_facts(),
        ancestor_check=lambda deployed, tip: False,
    )
    assert out == []
    assert reason and "no commits" in reason


def test_the_facts_may_answer_the_ancestry_question_themselves():
    out, reason = verify_deploy.decide_deployer(
        [],
        now=_epoch("2026-11-05T12:00:00"),
        deploy_facts=lambda: {"integrate_tip": "a" * 40, "deployed_head": "b" * 40, "tip_has_new_commits": False},
    )
    assert out == []
    assert reason and "no commits" in reason


def test_a_tip_that_holds_new_commits_is_the_deploy_signal():
    out, reason = verify_deploy.decide_deployer(
        [],
        now=_epoch("2026-11-05T12:00:00"),
        deploy_facts=_facts(),
        ancestor_check=lambda deployed, tip: True,
    )
    assert reason is None
    assert [d["action"] for d in out] == ["deploy"]


def test_the_facts_flag_true_is_the_deploy_signal():
    out, reason = verify_deploy.decide_deployer(
        [],
        now=_epoch("2026-11-05T12:00:00"),
        deploy_facts=lambda: {"integrate_tip": "a" * 40, "deployed_head": "b" * 40, "tip_has_new_commits": True},
    )
    assert reason is None
    assert [d["action"] for d in out] == ["deploy"]


def test_an_ancestor_check_that_fails_never_authorises_a_deploy():
    def boom(deployed, tip):
        raise RuntimeError("git down")

    out, reason = verify_deploy.decide_deployer(
        [], now=_epoch("2026-11-05T12:00:00"), deploy_facts=_facts(), ancestor_check=boom
    )
    assert out == []
    assert reason and "ancestor" in reason


def test_without_the_ancestry_fact_the_legacy_heuristic_stays():
    """No flag, no callable: today's ``tip != deployed`` heuristic, unchanged."""
    out, reason = verify_deploy.decide_deployer(
        [], now=_epoch("2026-11-05T12:00:00"), deploy_facts=_facts()
    )
    assert reason is None
    assert [d["action"] for d in out] == ["deploy"]


def test_a_tip_with_no_new_commits_waits_for_nothing():
    """A closed window over a tip that advances nothing is not a wait: nothing is available."""
    out, _ = verify_deploy.decide_deployer(
        [],
        now=_epoch("2026-11-05T12:30:00"),
        deploy_facts=lambda: {"integrate_tip": "a" * 40, "deployed_head": "b" * 40, "tip_has_new_commits": False},
    )
    assert out == []


# ── the wiring rule: no deploy facts, exactly today's tick ────────────────


def test_without_deploy_facts_the_table_is_unchanged():
    """The verifier is a live loop now (override 2); only the deployer is opt-in."""
    table = runner._tick_deciders()
    assert set(table) == set(runner.DECIDERS)
    assert "verifier" in table and "deployer" not in table
    assert runner._undecided(table) == runner.NO_DECIDER


def test_with_deploy_facts_the_two_loops_get_deciders():
    table = runner._tick_deciders(deploy_facts=lambda: {"integrate_tip": "a", "deployed_head": "b"})
    assert "verifier" in table and "deployer" in table
    assert runner._undecided(table) == {}
    assert set(table) - set(runner.DECIDERS) == {"deployer"}


def test_the_tick_accepts_the_new_callables():
    import inspect

    params = inspect.signature(runner.tick).parameters
    assert "deploy_facts" in params and "delivery_facts" in params
