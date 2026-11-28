"""The retirement switch must fail closed on missing coverage or stale evidence."""

import pytest

from hive.cp import disposition, live_registry, retirement


@pytest.fixture(autouse=True)
def _clean_allow_list(monkeypatch):
    # The parity read uses the operator's allow-list when it is set: the tests
    # below start from "nothing is allowed" and say so explicitly.
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS", raising=False)
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_DISPOSITION", raising=False)
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", raising=False)


def test_retirement_requires_explicit_switch_and_fresh_complete_evidence(monkeypatch):
    # 2026-11-08: a decision only counts when the operator's allow-list carries
    # its action, so the cover this test needs is real coverage, not just a
    # registered handler.
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", "submit_review")
    candidates = [{"id": "j", "repo": "graeae-hive"}]
    decisions = [{"job_id": "j", "loop": "reviewer", "action": "submit_review"}]
    base = dict(candidates=candidates, decisions=decisions, generated_at=100, now=101, complete=True)
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", raising=False)
    assert retirement.parity_report(**base)["retirement_allowed"] is False
    # a handler with no allow-list entry is not coverage
    assert retirement.parity_report(**base, enabled=True)["retirement_allowed"] is False
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", "submit_review")
    assert retirement.parity_report(**base, enabled=True)["retirement_allowed"] is True
    assert retirement.parity_report(**{**base, "now": 1000}, enabled=True)["retirement_allowed"] is False
    assert retirement.parity_report(**{**base, "complete": False}, enabled=True)["retirement_allowed"] is False
    # the same rules through an EXPLICIT env (a snapshot replay needs it): a
    # registered handler alone is not coverage (a registered-but-not-allowed
    # row is a GAP), and the switch, freshness and completeness gates hold.
    allowed = {"HIVE_CP_LIVE_ACTIONS_REVIEWER": "submit_review"}
    assert retirement.parity_report(**base, env=allowed)["retirement_allowed"] is False
    assert retirement.parity_report(**base, enabled=True, env={})["retirement_allowed"] is False
    assert retirement.parity_report(**base, enabled=True, env=allowed)["retirement_allowed"] is True
    assert retirement.parity_report(**{**base, "now": 1000}, enabled=True, env=allowed)["retirement_allowed"] is False
    assert (
        retirement.parity_report(**{**base, "complete": False}, enabled=True, env=allowed)["retirement_allowed"]
        is False
    )


def test_unimplemented_and_wait_are_real_parity_gaps(monkeypatch):
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_DISPOSITION", raising=False)
    report = retirement.parity_report(
        candidates=[{"id": "a"}, {"id": "b"}, {"id": "c", "repo": "riskyeats"}],
        decisions=[
            {"job_id": "a", "loop": "disposition", "action": "split_task"},
            {"job_id": "b", "loop": "disposition", "action": "wait"},
        ],
        generated_at=100,
        now=101,
        complete=True,
        enabled=True,
        # the disposition loop's own list; split_task/wait are neither registered nor allowed
        env={"HIVE_CP_LIVE_ACTIONS": "requeue_elsewhere"},
    )
    assert report["old_doctor_only"] == ["a", "b"]
    assert report["retirement_allowed"] is False


def _report(decisions, *, env=None, candidates=None, **extra):
    """One parity report over one candidate row (``env`` = the snapshot's allow-list read)."""
    base = dict(
        candidates=candidates or [{"id": "j", "repo": "graeae-hive"}],
        generated_at=100,
        now=101,
        complete=True,
        enabled=True,
    )
    return retirement.parity_report(decisions=decisions, env=env, **base, **extra)


# ---------------------------------------------------------------------------
# Registered but not allow-listed == GAP (this file was extended for that).
# ---------------------------------------------------------------------------


def test_a_registered_but_not_allowed_handler_does_not_count_as_covered():
    """``reviewer/submit_review`` HAS a handler; with no allow-list entry it is a gap."""
    decision = {"job_id": "j", "loop": "reviewer", "action": "submit_review", "tier": "automatic"}
    # no HIVE_CP_LIVE_ACTIONS_REVIEWER: the executor would answer action_not_allowed
    assert retirement.covered_reason(decision, env={}) == ""
    report = _report([decision], env={})
    assert report["old_doctor_only"] == ["j"]
    assert report["registered_not_allowed"] == {"reviewer:submit_review": 1}
    assert report["retirement_allowed"] is False

    # the very same decision IS coverage once the loop's own allow-list names it
    allowed = {"HIVE_CP_LIVE_ACTIONS_REVIEWER": "submit_review"}
    assert retirement.covered_reason(decision, env=allowed) == "executable"
    assert _report([decision], env=allowed)["old_doctor_only"] == []
    assert _report([decision], env=allowed)["registered_not_allowed"] == {}
    assert _report([decision], env=allowed)["retirement_allowed"] is True


def test_the_unsuffixed_allow_list_is_the_disposition_loops_only():
    """Second loop never inherits ``HIVE_CP_LIVE_ACTIONS`` (the executor's own rule)."""
    global_list = {"HIVE_CP_LIVE_ACTIONS": "submit_review,requeue_elsewhere"}
    reviewer = {"job_id": "j", "loop": "reviewer", "action": "submit_review"}
    assert retirement.covered_reason(reviewer, env=global_list) == ""
    assert _report([reviewer], env=global_list)["old_doctor_only"] == ["j"]
    disposition_row = {"job_id": "j", "loop": "disposition", "action": "requeue_elsewhere"}
    assert retirement.covered_reason(disposition_row, env=global_list) == "executable"
    assert _report([disposition_row], env=global_list)["retirement_allowed"] is True


def test_ask_human_with_a_question_covers_its_row_without_any_handler():
    """The retired supervisor's replacement: a recorded question IS the loop's answer."""
    decision = {
        "job_id": "j",
        "loop": "disposition",
        "action": "ask_human",
        "tier": "needs_approval",
        "outcome": {"question": "restore the branch at the delivered head?"},
    }
    assert live_registry.handler_for("disposition", "ask_human") is None
    assert retirement.covered_reason(decision, env={}) == "question"
    assert _report([decision], env={})["retirement_allowed"] is True
    # a bare ask_human with no question text is nothing a person can act on
    bare = {**decision, "outcome": {}}
    assert retirement.covered_reason(bare, env={}) == ""
    assert _report([bare], env={})["old_doctor_only"] == ["j"]


def test_the_ported_restart_is_covered_only_when_the_deployer_allow_list_names_it():
    """Driven through the REAL decider, whose job_id is the restart key, not the row id.

    The decider never grants a restart (tier stays ``needs_approval``); the
    deployer loop's allow-list is what makes it executable, so that is the
    switch this test moves -- and coverage is attributed to the ROW either way.
    """
    from hive.cp import verify_deploy

    allow = {"HIVE_CP_RESTART_ALLOWED_UNITS": "hydra:hive-worker"}
    [decision] = verify_deploy.decide_restarts(
        [{"job_id": "j", "result": {"restart": {"host": "hydra", "service": "hive-worker"}}}], env=allow
    )
    # the decider keys the UNIT (so the executor's cooldown and the approval row
    # bind to it) and names the row in inputs -- coverage must still be per row.
    assert decision["job_id"] == "restart:hydra:hive-worker"
    assert decision["inputs"]["row_id"] == "j"
    assert decision["tier"] == "needs_approval"  # not granted yet: prepare lowers it
    assert not decision.get("loop")  # the decider does not claim a loop: the runner does

    allowed = {"HIVE_CP_LIVE_ACTIONS_DEPLOYER": "restart_service"}
    granted = {**decision, "loop": "deployer", "tier": "automatic"}
    assert live_registry.handler_for("deployer", "restart_service") is not None
    assert retirement.covered_reason(granted, env=allowed) == "executable"
    report = _report([granted], env=allowed)
    assert report["old_doctor_only"] == []  # the ROW "j" is covered, not a gap
    assert report["retirement_allowed"] is True

    # registered but NOT allow-listed: the row stays a gap (fail-closed)
    assert _report([granted], env={})["old_doctor_only"] == ["j"]
    # and an ungranted decision never covers its row, however allow-listed
    assert _report([decision], env=allowed)["old_doctor_only"] == ["j"]


def test_a_restart_decision_covers_its_row_even_though_its_job_id_is_the_unit():
    """decision_row reads inputs.row_id, so the restart key never hides a gap or fakes one."""
    assert retirement.decision_row({"job_id": "restart:hydra:x", "inputs": {"row_id": "row-9"}}) == "row-9"
    assert retirement.decision_row({"job_id": "restart:hydra:x"}) == "restart:hydra:x"
    assert retirement.decision_row({"job_id": "row-3", "inputs": {"row_id": "  "}}) == "row-3"
    assert retirement.decision_row({"inputs": None}) == ""


def test_a_refused_errored_or_overridden_decision_is_never_coverage():
    """The executor refused it (or it failed): it proves nothing even when allow-listed."""
    allowed = {"HIVE_CP_LIVE_ACTIONS_REVIEWER": "submit_review"}
    base = {"job_id": "j", "loop": "reviewer", "action": "submit_review", "tier": "automatic"}
    refused = {**base, "outcome": {"live_refused": "cooldown"}}
    assert _report([refused], env=allowed)["old_doctor_only"] == ["j"]
    errored = {**base, "outcome": {"error": "BusCallError"}}
    assert _report([errored], env=allowed)["old_doctor_only"] == ["j"]
    overridden = {**base, "outcome": {}, "mode_override": "dry_run"}
    assert _report([overridden], env=allowed)["old_doctor_only"] == ["j"]
    never = {**base, "outcome": {}, "tier": "never_automatic"}
    assert _report([never], env=allowed)["old_doctor_only"] == ["j"]


def test_registered_but_not_allowed_handler_does_not_count_as_covered(monkeypatch):
    """A decision whose action has a handler but no allow-list entry is NOT parity.

    The doctor's rows 6 and 7 were ported as reviewer-loop handlers, so a naive
    "is a handler registered?" check would count them covered while the loop's
    ``HIVE_CP_LIVE_ACTIONS_REVIEWER`` does not name them -- they would still be
    inert and the doctor would still be the only thing doing the work. The
    report must read the ALLOW-LIST, not just the registry.
    """
    from hive.cp import bus_client, live_reviewer

    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", raising=False)
    assert live_reviewer.ACT_ADOPT_LEGACY_REVIEW not in bus_client.live_actions(loop="reviewer")
    base = dict(
        candidates=[{"id": "j", "repo": "graeae-hive"}],
        decisions=[
            {
                "job_id": "j",
                "loop": "reviewer",
                "action": live_reviewer.ACT_ADOPT_LEGACY_REVIEW,
                "tier": "auto",
                "outcome": {"evidence": {"adopted_head": "a" * 40}},
            }
        ],
        generated_at=100,
        now=101,
        complete=True,
        enabled=True,
    )
    report = retirement.parity_report(**base)
    assert report["old_doctor_only"] == ["j"]
    assert report["retirement_allowed"] is False

    # An OPERATOR enabling the action for the reviewer loop is what closes the gap.
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", live_reviewer.ACT_ADOPT_LEGACY_REVIEW)
    assert live_reviewer.ACT_ADOPT_LEGACY_REVIEW in bus_client.live_actions(loop="reviewer")
    report = retirement.parity_report(**base)
    assert report["old_doctor_only"] == []
    assert report["retirement_allowed"] is True


def test_a_registered_but_not_allowed_handler_is_not_coverage(monkeypatch):
    # The doctor-port actions are registered: that alone must never retire the
    # doctor for a row that still needs it.
    assert live_registry.handler_for("disposition", disposition.ACT_REMEDIATE_PROTECTION) is not None
    decision = {"job_id": "j", "loop": "disposition", "action": disposition.ACT_REMEDIATE_PROTECTION}
    report = _report([decision])
    assert report["old_doctor_only"] == ["j"]
    assert report["retirement_allowed"] is False

    monkeypatch.setenv(
        "HIVE_CP_LIVE_ACTIONS_DISPOSITION",
        f"resubmit_dead_letter,{disposition.ACT_REMEDIATE_PROTECTION}",
    )
    report = _report([decision])
    assert report["old_doctor_only"] == []
    assert report["retirement_allowed"] is True


def test_an_allow_list_that_omits_the_action_does_not_cover_it(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_DISPOSITION", "resubmit_dead_letter")
    decision = {"job_id": "j", "loop": "disposition", "action": disposition.ACT_REMEDIATE_PROTECTION}
    assert _report([decision])["old_doctor_only"] == ["j"]
    # ... and the snapshot can carry the operator's list itself, for a replay.
    assert _report([{**decision, "allowed": [disposition.ACT_REMEDIATE_PROTECTION]}])["old_doctor_only"] == []


def test_a_loop_with_no_list_covers_nothing(monkeypatch):
    decision = {"job_id": "j", "loop": "reviewer", "action": "submit_review"}
    assert _report([decision])["old_doctor_only"] == ["j"]
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", "submit_review")
    assert _report([decision])["old_doctor_only"] == []


def test_a_runner_decision_with_an_empty_allow_list_covers_nothing_at_runtime(monkeypatch):
    # The same rule the parity read applies is the ONE the executor applies:
    # an empty list means "nothing runs", not "anything registered runs".
    from hive.cp import live_executor

    entry = {"job_id": "j", "rule": disposition.RULE_PROTECTION_VIOLATION,
             "action": disposition.ACT_REMEDIATE_PROTECTION, "tier": "automatic", "outcome": {}}
    assert live_executor.blocking_reason(entry, calls=set(), executed=set(), budget=5, used=0, row={})
