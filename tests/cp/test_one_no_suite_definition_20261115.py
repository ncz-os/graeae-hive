"""zeroclaw is a declared repo, and the declaration answers the verifier's own question (2026-11-15).

Live: all 16 zeroclaw rows sat at ``standing_not_verified_at_head`` while the verifier answered ``verify_not_applicable``
("no verification suite is declared for this repo", ``live_verifier.suite_gap``): zeroclaw had no entry in any suite table.
This pins the declaration and the typed refusals of the standing gate. Making merge_train read the same table (so an
undeclared repo gets the typed ``no_verification_suite`` instead of an endless wait) is the W2 merge-owners change
(79f2d2f2); it is not duplicated here.
"""

from __future__ import annotations

from hive.cp import runner  # first: hive.cp.runner pulls live_verifier in its own order (circular imports otherwise)
from hive.cp import approvals, live_verifier
from hive.core import verification


def test_zeroclaw_is_a_declared_rust_check_repo_with_no_gap():
    assert verification.kind_for("zeroclaw") == ("rust-check", "")
    assert live_verifier.suite_gap("zeroclaw") == ""


def test_an_undeclared_repo_has_a_gap_and_the_standing_gate_names_it():
    assert live_verifier.suite_gap("a-repo-nobody-declared") == "no verification suite is declared for this repo"
    # the typed refusal: not 'not_verified_at_head' (a wait that can never end)
    env = {approvals.LANE_AUTO_ENV: "1", approvals.AUTO_APPROVE_ENV: "1"}
    common = dict(
        policy="auto", apply=True, review_ok=True, head="a" * 40, verdict_head="a" * 40, review_verdict="approve",
        verified_head=None, tests_base=None, tests_head=None, lane_b=False, approvals_meet=True, env=env,
    )
    # the typed refusal, not 'not_verified_at_head' (a wait that can never end)
    assert approvals.standing_refusal(no_suite=True, **common) == "no_verification_suite"
    # and for a repo WITH a suite the same row waits for the verification, as it should
    assert approvals.standing_refusal(no_suite=False, **common) == "not_verified_at_head"


def test_the_env_override_is_still_part_of_the_one_definition(monkeypatch):
    monkeypatch.setenv(live_verifier.NO_SUITE_ENV, "graeae-hive")
    assert live_verifier.suite_gap("graeae-hive") == "listed in " + live_verifier.NO_SUITE_ENV


def test_a_kind_none_repo_keeps_its_justification_as_the_gap():
    table = {"kernel-patches": {"kind": "none", "justification": "a patch series has no unit suite"}}
    assert verification.kind_for("kernel-patches", table=table) == ("none", "a patch series has no unit suite")
