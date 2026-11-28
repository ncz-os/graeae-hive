"""One verification per delivered head, not per row (2026-11-06).

On the live board one fleet-ops branch (freebuff/FB89-20261101) carried 48
verify children: 28 were parented to review rows sitting in needs-review and
the rest to sibling build rows on the same branch, all re-running the suite
on heads that had already passed. A review, verify or triage row delivers no
commits, and a head verified (or being verified) on one row is verified for
every row that delivered it.
"""

from __future__ import annotations

from hive.cp import live_verifier

HEAD = "a" * 40
NOW = 1_800_000_000.0


class FakeBus:
    hosts_ok = True

    def host_rows(self, *, now=0.0):
        return [{"host": "hydra"}]


def _row(job_id, **facts):
    row = {
        "job_id": job_id,
        "id": job_id,
        "kind": "build:zeroclaw",
        "state": "awaiting_review",
        "status": "needs-review",
        "repo": "fleet-ops",
        "head_branch": "freebuff/FB89-20261101",
        "target_branch": "main",
        "head_sha": HEAD,
    }
    row.update(facts)
    return row


def _actions(rows):
    decisions, _ = live_verifier.decide_verifier(rows, now=NOW, bus=FakeBus())
    return {d["job_id"]: (d["action"], d["rule"]) for d in decisions}


def test_a_review_row_is_never_verified():
    out = _actions([_row("r1", kind="review:build:zeroclaw")])
    assert out.get("r1", ("wait",))[0] != "submit_verification"


def test_verify_and_triage_rows_are_never_verified():
    out = _actions([_row("v1", kind="verify:build:zeroclaw"), _row("t1", kind="triage:zeroclaw")])
    assert all(action != "submit_verification" for action, _ in out.values())


def test_a_head_verified_on_a_sibling_row_is_not_verified_again():
    out = _actions([_row("b1", verified_head=HEAD), _row("b2")])
    assert out["b2"][0] == "wait"
    assert out["b2"][1] == "verified_at_head_elsewhere"


def test_a_head_being_verified_on_a_sibling_row_waits():
    out = _actions([_row("b1", verification_open=True), _row("b2")])
    assert out["b2"] == ("wait", "verification_open_elsewhere")


def test_two_unverified_rows_with_one_head_submit_one_build():
    out = _actions([_row("b1"), _row("b2")])
    submits = [job for job, (action, _) in out.items() if action == "submit_verification"]
    assert submits == ["b1"]
    assert out["b2"] == ("wait", "verification_open_elsewhere")


def test_the_same_head_in_another_repo_is_still_verified():
    out = _actions([_row("b1", verified_head=HEAD), _row("b2", repo="mnemos")])
    assert out["b2"][0] == "submit_verification"


def test_a_build_row_with_a_new_head_is_still_verified():
    out = _actions([_row("b1", verified_head=HEAD), _row("b2", head_sha="b" * 40)])
    assert out["b2"][0] == "submit_verification"


def test_a_verify_child_row_reporting_verified_head_still_rules():
    # The child's row carries the head it verified (or is verifying); it is not itself a
    # delivery, but its status is a fact about the head that a sibling build row must see.
    out = _actions([_row("v1", kind="verify:build:zeroclaw", state="done", verified_head=HEAD), _row("b2")])
    assert out.get("v1", ("wait",))[0] == "wait"
    assert out["b2"] == ("wait", "verified_at_head_elsewhere")


def test_a_verify_child_row_with_an_open_verification_still_rules():
    out = _actions([_row("v1", kind="verify:build:zeroclaw", state="running", verification_open=True), _row("b2")])
    assert out.get("v1", ("wait",))[0] == "wait"
    assert out["b2"] == ("wait", "verification_open_elsewhere")


def test_a_review_row_carrying_verified_status_still_rules():
    out = _actions([_row("r1", kind="review:build:zeroclaw", state="needs-review", verified_head=HEAD), _row("b2")])
    assert out.get("r1", ("wait",))[0] == "wait"
    assert out["b2"] == ("wait", "verified_at_head_elsewhere")


def test_a_triage_row_with_an_open_verification_still_rules():
    out = _actions([_row("t1", kind="triage:zeroclaw", state="done", verification_open=True), _row("b2")])
    assert out.get("t1", ("wait",))[0] == "wait"
    assert out["b2"] == ("wait", "verification_open_elsewhere")


def test_non_delivered_status_does_not_block_a_different_head():
    # The fact is keyed by (repo, head): a verified head on the child row only shields that head.
    out = _actions([_row("v1", kind="verify:build:zeroclaw", state="done", verified_head=HEAD), _row("b2", head_sha="b" * 40)])
    assert out["b2"][0] == "submit_verification"


def test_a_submit_marks_the_head_in_flight_for_its_siblings():
    # The head is marked in-flight as soon as the first row decides to submit it, so a later
    # sibling in the same tick waits instead of double-submitting.
    out = _actions([_row("b1"), _row("v1", kind="verify:build:zeroclaw", state="running"), _row("b2")])
    submits = [job for job, (action, _) in out.items() if action == "submit_verification"]
    assert submits == ["b1"]
    assert out["b2"] == ("wait", "verification_open_elsewhere")
