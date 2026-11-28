"""The verifier never submits a build for a repo with no verification suite (2026-11-07).

Live: verify children for a repo with no suite answered ``no_verify_suite``
(two in 30 minutes). The control plane now reads the same declaration the
worker and doctor use: ``hive/core/verification.json`` (kind ``none``) and
``hive/workers/hive_verifier.SUITES``. A repo with no suite gets a
``verify_not_applicable`` decision carrying the reason; no job is submitted.
"""

from __future__ import annotations

from hive.cp import live_verifier


class FakeBus:
    hosts_ok = True

    def host_rows(self, now=None):
        return [{"host": "hydra"}]


def _row(repo: str, *, head: str = "a" * 40) -> dict:
    return {
        "job_id": "j-" + repo,
        "kind": "build:zeroclaw",
        "state": "merge_ready",
        "repo": repo,
        "head_sha": head,
        "target_branch": "main",
        "delivered_head": head,
    }


def test_the_declared_none_kind_reports_its_justification():
    reason = live_verifier.suite_gap("amd64-kernel-t2")
    assert "kernel" in reason.lower()


def test_repos_with_a_declared_suite_are_verifiable():
    for repo in ("graeae-hive", "mnemos", "fleet-ops", "zoder", "cix-installer", "ncz-screensavers"):
        assert live_verifier.suite_gap(repo) == "", repo


def test_an_unknown_repo_has_no_suite():
    assert live_verifier.suite_gap("not-a-real-repo") == (
        "no verification suite is declared for this repo"
    )


def test_an_unreadable_or_empty_table_fails_open(tmp_path, monkeypatch):
    path = tmp_path / "verification.json"
    path.write_text("{}")
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(path))
    assert live_verifier.suite_gap("any-repo") == "", "no table at all must not make every repo suiteless"


def test_the_env_override_still_wins(monkeypatch):
    monkeypatch.setenv("HIVE_CP_NO_SUITE_REPOS", "graeae-hive")
    assert live_verifier.suite_gap("graeae-hive") == "listed in HIVE_CP_NO_SUITE_REPOS"
    assert live_verifier.suite_gap("mnemos") == ""


def test_a_no_suite_row_gets_a_not_applicable_decision_without_a_job():
    decisions, _ = live_verifier.decide_verifier([_row("not-a-real-repo")], now=1_794_000_000.0)
    assert len(decisions) == 1
    decision = decisions[0]
    assert decision["rule"] == live_verifier.RULE_NOT_APPLICABLE
    assert decision["action"] == "wait"
    assert decision["outcome"]["verified_not_applicable"] is True
    assert decision["outcome"]["reason"] == "no verification suite is declared for this repo"


def test_a_suite_row_still_gets_a_submission():
    decisions, _ = live_verifier.decide_verifier(
        [_row("graeae-hive")], now=1_794_000_000.0, bus=FakeBus()
    )
    assert decisions[0]["rule"] == live_verifier.RULE_UNVERIFIED
    assert decisions[0]["action"] == live_verifier.ACT_SUBMIT_VERIFICATION
