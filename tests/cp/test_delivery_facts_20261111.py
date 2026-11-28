"""The head-vs-remote arm without an injected facts reader (INBOX item 24's gap).

``hive/cp/verify_deploy.py::decide_verifier`` could compare the delivered head
with the remote sha only when a ``delivery_facts`` reader named the remote, and
no such reader existed: "the lifecycle row has no ``remote_sha``, so the
head-vs-remote arm waits for a facts reader/backfill" (INBOX item 24,
2026-11-05). The arm therefore never fired on real rows.

The backfill is ``hive/cp/runner.py::delivered_run_facts`` -- the one place a
result's facts are projected onto the lifecycle row (``backfill_lifecycle``
copies them into ``lifecycle.inputs_json``). It now carries ``remote_sha``: what
the remote really holds, only when the run recorded ``remote_verified`` (the
trust rule ``hive.review_verdict.child_verdict`` already applies). The decide
run then needs no injected reader -- the row's own facts answer -- and the head
it judges is the delivered head (``hive.cp.heads.judged_head``, the rule "the
delivered head wins"), never the branch tip a later push moved.
"""

from __future__ import annotations

from hive.cp import runner, verify_deploy

NOW = 1_800_000_000.0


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


# ── the projection (the backfill's source) ─────────────────────────────────


def test_the_projection_carries_the_verified_remote_sha():
    facts = runner.delivered_run_facts(
        {"result": {"remote_verified": True, "remote_sha": "b" * 40, "commits": ["a" * 40]}}
    )
    assert facts["remote_sha"] == "b" * 40


def test_an_unverified_remote_sha_is_never_a_fact():
    # remote_sha means "what the remote really holds" only when the run
    # verified the remote (hive.review_verdict.child_verdict's trust rule).
    facts = runner.delivered_run_facts({"result": {"remote_sha": "b" * 40}})
    assert not facts.get("remote_sha")


# ── the arm without a reader ───────────────────────────────────────────────


def test_the_head_vs_remote_arm_fires_without_an_injected_reader():
    out, reason = verify_deploy.decide_verifier(
        [_row(delivered_remote_verified=True, remote_sha="b" * 40)], now=NOW
    )
    assert reason is None
    assert [(d["rule"], d["action"], d["tier"]) for d in out] == [
        (
            verify_deploy.RULE_DELIVERY_INTEGRITY,
            verify_deploy.ACT_ASK_HUMAN,
            verify_deploy.TIER_APPROVAL,
        )
    ]


def test_the_integrity_inputs_carry_both_shas_as_evidence():
    out, _ = verify_deploy.decide_verifier(
        [_row(delivered_remote_verified=True, remote_sha="b" * 40)], now=NOW
    )
    assert out[0]["inputs"]["head_sha"] == "a" * 40
    assert out[0]["inputs"]["remote_sha"] == "b" * 40


def test_a_matching_remote_decides_nothing():
    out, _ = verify_deploy.decide_verifier(
        [_row(delivered_remote_verified=True, remote_sha="a" * 40)], now=NOW
    )
    assert out == []


def test_a_moved_branch_judges_the_delivered_head_not_the_tip():
    # head_sha is the tip a later push moved; delivered_head is the head the
    # row delivered. Only the delivered head is compared with the remote, or a
    # moved branch would ask a human about its own delivery (the 2026-11-07
    # heads bug in a new place).
    out, _ = verify_deploy.decide_verifier(
        [
            _row(
                delivered_remote_verified=True,
                delivered_head="a" * 40,
                head_sha="c" * 40,
                remote_sha="a" * 40,
            )
        ],
        now=NOW,
    )
    assert out == []


def test_the_unverified_arm_still_fires_without_a_reader():
    out, _ = verify_deploy.decide_verifier([_row()], now=NOW)
    assert [(d["rule"], d["action"]) for d in out] == [
        (verify_deploy.RULE_DELIVERY_UNVERIFIED, verify_deploy.ACT_VERIFY_DELIVERY)
    ]


def test_the_injected_reader_still_answers_the_remote():
    out, _ = verify_deploy.decide_verifier(
        [_row(delivered_remote_verified=True, remote_sha="c" * 40)],
        now=NOW,
        delivery_facts=lambda row: {"head_sha": row["head_sha"], "remote_sha": "b" * 40},
    )
    assert [(d["rule"], d["action"]) for d in out] == [
        (verify_deploy.RULE_DELIVERY_INTEGRITY, verify_deploy.ACT_ASK_HUMAN)
    ]
    assert out[0]["inputs"]["remote_sha"] == "b" * 40
