"""Repos with no verify suite (2026-11-06): the verifier resubmitted 5 jobs an hour that could only fail
no_verify_suite, and a row of such a repo could never satisfy the merge gate's suite_green."""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import live_mergetrain, live_registry, live_verifier

HEAD = "b" * 40
OLD = "a" * 40


def _row(repo):
    return {"job_id": "j1", "state": "awaiting_review", "repo": repo, "head_sha": HEAD, "target_branch": "main"}


def test_the_verifier_does_not_submit_for_a_suiteless_repo():
    out, _reason = live_verifier.decide_verifier([_row("amd64-kernel-t2")], now=1.0)
    assert out[0]["action"] == "wait" and out[0]["rule"] == live_verifier.RULE_NOT_APPLICABLE


def test_the_verifier_still_submits_for_a_repo_with_a_suite():
    class Bus:
        hosts_ok = True

        def host_rows(self, now=0.0):
            return [{"host": "hydra"}]

    out, _reason = live_verifier.decide_verifier([_row("mnemos")], now=1.0, bus=Bus())
    assert out[0]["action"] == "submit_verification"


class _Port:
    def current(self, repo, target):
        return OLD

    def is_ancestor(self, repo, ancestor, descendant):
        return True

    def suite_green(self, repo, tip):
        return None  # nothing was ever measured: there is no suite

    def secrets_clean(self, repo, base, head):
        return True

    def fast_forward(self, repo, target, head, expected_old):
        return head


def _merge(repo):
    entry = {
        "job_id": "j1",
        "inputs": {"repo": repo, "apply": True, "approved_by": "policy:non-author-approve", "review_approved": True},
        "outcome": {"target": "main"},
    }
    return asyncio.run(live_mergetrain.merge(None, entry, {"job_id": "j1", "head_sha": HEAD}))


@pytest.fixture(autouse=True)
def _port():
    live_mergetrain.set_port(_Port())
    yield
    live_mergetrain.set_port(None)


def test_a_suiteless_repo_does_not_wait_for_a_suite_verdict():
    assert _merge("amd64-kernel-t2")["ok"] is True


def test_a_repo_with_a_suite_still_needs_one():
    with pytest.raises(live_registry.Refused) as exc:
        _merge("mnemos")
    assert str(exc.value) == "suite_unknown"


def test_an_undelivered_suiteless_row_still_says_nothing_delivered():
    row = _row("amd64-kernel-t2")
    row["head_sha"] = ""
    out, _reason = live_verifier.decide_verifier([row], now=1.0)
    assert out[0]["rule"] == live_verifier.RULE_NO_DELIVERY
