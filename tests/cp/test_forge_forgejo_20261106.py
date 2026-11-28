"""Forgejo change-request adapter (FJ-1): the neutral port, mapped to Forgejo 17.0.1 REST.

Every test runs against ``FakeForgejo``, an in-memory Forgejo that answers on
the real URL shapes and records every call: no network, no socket, no git.
"""

from __future__ import annotations

import dataclasses
import pathlib

import pytest
from _fakes import BASE, FEATURE, HEAD_SHA, OWNER, REPO, TOKEN, FakeForgejo, forgejo

from hive.cp.forge_forgejo import (
    REDACTED,
    ForgejoAdapter,
    ForgejoRequestError,
    map_change_state,
    map_check_state,
)
from hive.cp.forge_ports import Change, ForgeAdapter

# ------------------------------------------------------------------ the port


def test_adapter_satisfies_the_neutral_port_and_advertises_forgejo_capabilities():
    adapter, _ = forgejo()
    assert isinstance(adapter, ForgeAdapter)
    assert adapter.capabilities() == frozenset({"queue", "auto_merge", "required_approvals", "auto_rebase"})


def test_change_is_frozen_and_carries_every_documented_field():
    change = Change(
        repo=REPO,
        number=7,
        head_branch=FEATURE,
        head_sha=HEAD_SHA,
        target_branch="main",
        author="jo",
        state="open",
        mergeable=True,
        checks={"ci": "success"},
        approvals=1,
        required_approvals=1,
        merged=False,
    )
    assert {f.name for f in dataclasses.fields(Change)} == {
        "repo",
        "number",
        "head_branch",
        "head_sha",
        "target_branch",
        "author",
        "state",
        "mergeable",
        "checks",
        "approvals",
        "required_approvals",
        "merged",
    }
    with pytest.raises(dataclasses.FrozenInstanceError):
        change.number = 8  # type: ignore[misc]


def test_a_change_rejects_a_check_state_outside_the_neutral_vocabulary():
    with pytest.raises(ValueError):
        Change(
            repo=REPO,
            number=1,
            head_branch="x",
            head_sha="a" * 40,
            target_branch="main",
            author="jo",
            state="open",
            mergeable=True,
            checks={"ci": "flaky"},
        )


@pytest.mark.parametrize(
    ("provider", "neutral"),
    [
        ("success", "success"),
        ("pending", "pending"),
        ("running", "pending"),
        ("failure", "failure"),
        ("error", "error"),
    ],
)
def test_check_states_map_to_the_neutral_vocabulary(provider, neutral):
    assert map_check_state(provider) == neutral


@pytest.mark.parametrize("provider", ["whatever", "", None])
def test_an_unrecognised_check_state_is_unknown_never_passed_through(provider):
    assert map_check_state(provider) == "unknown"


@pytest.mark.parametrize(
    ("state", "merged", "expected"),
    [("open", False, "open"), ("closed", False, "closed"), ("closed", True, "merged"), ("open", True, "merged")],
)
def test_forgejo_change_states_map_to_neutral_states(state, merged, expected):
    assert map_change_state(state=state, merged=merged) == expected


@pytest.mark.parametrize("provider", ["draft", "locked", "whatever", ""])
def test_an_unrecognised_change_state_is_unknown_never_silently_open(provider):
    assert map_change_state(state=provider, merged=False) == "unknown"


def test_an_unknown_change_state_stays_unknown_and_is_never_writable():
    # A state this port cannot map (a draft, a locked pull, a state a future
    # Forgejo adds) stays ``unknown``. It is NOT resolved to ``open``: a write
    # path that read ``open`` would approve, merge or close a pull nobody
    # verified is an active change. ``unknown`` is a member of CHANGE_STATES,
    # so the record is legal and the write paths refuse it by name.
    adapter, fake = forgejo()
    fake.add_pull(state="draft")
    change = adapter.get_change(REPO, 7)
    assert change.state == "unknown"
    # Every write path refuses it, and none of them issues a write.
    assert adapter.approve(REPO, 7).status == "refused"
    assert adapter.merge(REPO, 7).status == "refused"
    assert adapter.close_change(REPO, 7).status == "refused"
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/reviews") == []
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/merge") == []
    assert fake.calls_for("PATCH", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7") == []


def test_a_draft_pull_is_updated_not_duplicated():
    # A draft pull for the pair still EXISTS, and Forgejo refuses a second
    # pull for the same pair, so the change is updated rather than recreated.
    adapter, fake = forgejo()
    fake.add_pull(state="draft")
    change = adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="FJ-1")
    assert change.number == 7
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls") == [], "no duplicate pull"


# ------------------------------------------------------- open or update


def test_open_or_update_opens_once_and_updates_the_same_change_afterwards():
    adapter, fake = forgejo()
    opened = adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="FJ-1")
    assert opened.number == 1, "a first change gets the server's next number"
    assert opened.head_branch == FEATURE
    assert opened.target_branch == "main"
    assert opened.state == "open"
    assert len(fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls")) == 1

    updated = adapter.open_or_update_change(
        REPO, head_branch=FEATURE, target_branch="main", title="FJ-1 (rev 2)", body="details"
    )
    assert updated.number == opened.number
    creates = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls")
    assert len(creates) == 1, "the second call must not open a duplicate change"
    patch = fake.calls_for("PATCH", f"/api/v1/repos/{OWNER}/{REPO}/pulls/{opened.number}")
    assert patch and patch[-1]["json"] == {"title": "FJ-1 (rev 2)", "body": "details"}
    assert fake.pulls[opened.number]["title"] == "FJ-1 (rev 2)"


def test_open_or_update_sends_the_documented_create_body():
    adapter, fake = forgejo()
    adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="FJ-1")
    create = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls")[0]
    assert create["json"] == {"head": FEATURE, "base": "main", "title": "FJ-1", "body": ""}


def test_open_or_update_sends_the_body_on_create_too():
    adapter, fake = forgejo()
    adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="FJ-1", body="why")
    create = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls")[0]
    assert create["json"]["body"] == "why", "Forgejo accepts body on create; dropping it lost the description"


def test_open_or_update_reuses_a_merged_change_instead_of_reopening_it():
    fake = FakeForgejo()
    fake.add_pull(state="closed", merged=True)
    adapter, _ = forgejo(fake)
    change = adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="again")
    assert change.number == 7
    assert change.state == "merged"
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls") == []


@pytest.mark.parametrize(
    ("kwargs", "expected_state"),
    [
        ({"state": "open", "merged": False}, "open"),
        ({"state": "closed", "merged": False}, "closed"),
        ({"state": "closed", "merged": True}, "merged"),
    ],
)
def test_find_change_reports_the_state_for_open_closed_and_merged(kwargs, expected_state):
    adapter, fake = forgejo()
    fake.add_pull(**kwargs)
    change = adapter.find_any_change(REPO, head_branch=FEATURE, target_branch="main")
    assert change is not None
    assert change.state == expected_state


@pytest.mark.parametrize(
    "kwargs",
    [{"state": "open", "merged": False}, {"state": "closed", "merged": False}, {"state": "closed", "merged": True}],
)
def test_find_change_returns_only_an_open_change_never_a_settled_one(kwargs):
    adapter, fake = forgejo()
    fake.add_pull(**kwargs)
    change = adapter.find_change(REPO, head_branch=FEATURE, target_branch="main")
    if kwargs["state"] == "open":
        assert change is not None and change.state == "open"
    else:
        assert change is None, "find_change documents 'the open change'; a settled pull is not one"


def test_find_settled_change_returns_closed_and_merged_but_never_an_open_one():
    adapter, fake = forgejo()
    fake.add_pull(number=7, state="closed", merged=True)
    settled = adapter.find_settled_change(REPO, head_branch=FEATURE, target_branch="main")
    assert settled is not None and settled.state == "merged"
    assert adapter.find_change(REPO, head_branch=FEATURE, target_branch="main") is None

    other, other_fake = forgejo()
    other_fake.add_pull(number=8, state="closed", merged=False)
    closed = other.find_settled_change(REPO, head_branch=FEATURE, target_branch="main")
    assert closed is not None and closed.state == "closed"

    open_adapter, open_fake = forgejo()
    open_fake.add_pull(number=9, state="open")
    assert open_adapter.find_settled_change(REPO, head_branch=FEATURE, target_branch="main") is None


def test_find_change_of_a_pair_that_does_not_exist_is_none():
    adapter, fake = forgejo()
    fake.add_pull(number=7, head="hv/some-other-branch")
    assert adapter.find_change(REPO, head_branch=FEATURE, target_branch="main") is None
    assert adapter.find_settled_change(REPO, head_branch=FEATURE, target_branch="main") is None
    assert adapter.find_any_change(REPO, head_branch=FEATURE, target_branch="main") is None


def test_find_change_ignores_a_change_into_a_different_target():
    adapter, fake = forgejo()
    fake.add_pull(number=7, base="deploy/integrate-20261017")
    assert adapter.find_change(REPO, head_branch=FEATURE, target_branch="main") is None
    assert adapter.find_change(REPO, head_branch=FEATURE, target_branch="deploy/integrate-20261017") is not None


def test_a_change_from_the_same_head_into_a_different_base_is_a_different_change():
    adapter, fake = forgejo()
    fake.add_pull(number=3, base="deploy/integrate-20261017")
    opened = adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="to main")
    assert opened.number != 3
    assert opened.target_branch == "main"


# ------------------------------------------------------------- set_check


def test_set_check_posts_the_documented_status_body():
    adapter, fake = forgejo()
    outcome = adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="success", description="1210 passed")
    assert outcome.status == "set"
    posts = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/statuses/{HEAD_SHA}")
    assert len(posts) == 1
    assert posts[0]["json"] == {"state": "success", "context": "hive-suite", "description": "1210 passed"}
    assert fake.statuses[HEAD_SHA] == [{"state": "success", "context": "hive-suite", "description": "1210 passed"}]


@pytest.mark.parametrize("state", ["success", "pending", "failure", "error"])
def test_set_check_accepts_every_neutral_state_and_posts_it(state):
    adapter, fake = forgejo()
    assert adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state=state).status == "set"
    assert fake.statuses[HEAD_SHA][-1]["state"] == state


@pytest.mark.parametrize("bad", [{"approvals": -1}, {"required_approvals": -2}])
def test_change_rejects_a_negative_approval_count(bad):
    with pytest.raises(ValueError, match="must not be negative"):
        Change(
            repo=REPO,
            number=7,
            head_branch=FEATURE,
            head_sha=HEAD_SHA,
            target_branch="main",
            author="human",
            state="open",
            mergeable=True,
            checks={},
            **bad,
        )


def test_set_check_sends_the_description_verbatim_never_a_redacted_one():
    adapter, fake = forgejo()
    adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="success", description="1210 passed")
    posted = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/statuses/{HEAD_SHA}")[0]["json"]
    assert posted["description"] == "1210 passed", "the caller's description is sent as written"
    # Redaction is for what we hand BACK, not for what we send: a description
    # that happens to contain the token is the caller's data, not a leak we
    # may rewrite before the forge stores it.
    assert (
        adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="success", description=f"see {TOKEN}").status
        == "set"
    )
    posted = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/statuses/{HEAD_SHA}")[-1]["json"]
    assert posted["description"] == f"see {TOKEN}"


def test_only_the_returned_outcome_is_redacted_not_the_request():
    adapter, fake = forgejo()
    fake.failures["/statuses/"] = (500, {"message": f"cannot store status for token {TOKEN}"})
    outcome = adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="success", description="go")
    assert outcome.status == "failed"
    assert TOKEN not in repr(outcome), "an error we hand back must not carry the token"


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        ("success", "success"),
        ("pending", "pending"),
        ("failure", "failure"),
        ("error", "error"),
        ("running", "pending"),
        ("flaky", None),
        ("", None),
    ],
)
def test_to_provider_check_state_accepts_both_vocabularies(given, expected):
    adapter, _ = forgejo()
    assert adapter.to_provider_check_state(given) == expected


def test_set_check_maps_pending_and_refuses_a_state_forgejo_does_not_have():
    adapter, fake = forgejo()
    assert adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="pending").status == "set"
    assert fake.statuses[HEAD_SHA][0]["state"] == "pending"
    assert adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="running").status == "set"
    assert adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="flaky").status == "rejected"
    assert len(fake.statuses[HEAD_SHA]) == 2, "a rejected state must never reach the forge"


def test_set_check_state_reaches_the_change_through_the_status_endpoint():
    adapter, fake = forgejo()
    fake.add_pull()
    adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="success")
    assert adapter.get_change(REPO, 7).checks == {"hive-suite": "success"}

    adapter.set_check(REPO, HEAD_SHA, context="hive-suite", state="failure")
    assert adapter.get_change(REPO, 7).checks == {"hive-suite": "failure"}, "the newest status per context wins"


# ---------------------------------------------------------------- approve


def test_approve_posts_an_approved_review_when_protection_requires_one():
    adapter, fake = forgejo()
    fake.add_pull(mergeable=True)
    outcome = adapter.approve(REPO, 7, body="looks good")
    assert outcome.status == "approved"
    posts = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/reviews")
    assert posts[0]["json"] == {"event": "APPROVED", "body": "looks good"}


def test_approve_sends_the_review_body_verbatim_never_redacted():
    adapter, fake = forgejo()
    fake.add_pull()
    adapter.approve(REPO, 7, body="looks right to me")
    posted = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/reviews")[0]["json"]
    assert posted == {"event": "APPROVED", "body": "looks right to me"}
    # A body that merely mentions the token is still the caller's text: it is
    # not a leak we may rewrite before the forge stores the review.
    fake.add_pull(number=9)
    adapter.approve(REPO, 9, body=f"see {TOKEN}")
    posted = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/9/reviews")[0]["json"]
    assert posted["body"] == f"see {TOKEN}"


def test_approve_is_idempotent_when_the_change_is_already_approved():
    adapter, fake = forgejo()
    fake.add_pull(approvals=1)
    outcome = adapter.approve(REPO, 7)
    assert outcome.status == "already_approved"
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/reviews") == []


def test_approve_refuses_a_closed_change():
    adapter, fake = forgejo()
    fake.add_pull(state="closed")
    assert adapter.approve(REPO, 7).status == "refused"
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/reviews") == []


# ------------------------------------------------------------------ merge


def test_merge_before_checks_are_green_is_checks_pending_not_an_error():
    adapter, fake = forgejo()
    fake.add_pull()
    fake.statuses[HEAD_SHA] = [{"state": "pending", "context": "hive-suite", "description": ""}]
    outcome = adapter.merge(REPO, 7, head_sha=HEAD_SHA)
    assert outcome.status == "checks_pending"
    assert "Not all required status checks successful" in outcome.details["detail"]
    merges = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/merge")
    assert merges[0]["json"] == {"Do": "merge", "merge_when_checks_succeed": True}
    assert fake.pulls[7]["merged"] is False


def test_a_failed_update_is_an_error_not_the_stale_change():
    adapter, fake = forgejo()
    fake.add_pull()
    adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="FJ-1", body="a")
    fake.failures["/pulls/7"] = (500, {"message": "cannot update pull"})
    with pytest.raises(ForgejoRequestError) as caught:
        adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="FJ-1", body="b")
    outcome = caught.value.outcome
    assert outcome.status == "failed"
    assert outcome.reason.startswith("update_change returned 500")
    # One PATCH was attempted and it failed; the caller got no Change at all,
    # rather than the pre-update one dressed up as a successful update.
    patches = fake.calls_for("PATCH", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7")
    assert patches[-1]["json"]["body"] == "b", "the failed update was the one attempted"
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls") == [], "a failed update opens nothing"


def test_merge_reports_the_confirmed_merged_flag_so_no_reread_is_needed():
    adapter, fake = forgejo()
    fake.add_pull()
    fake.statuses[HEAD_SHA] = [{"state": "success", "context": "hive-suite", "description": ""}]
    outcome = adapter.merge(REPO, 7, head_sha=HEAD_SHA)
    assert outcome.details["merged"] is True
    assert outcome.details["http_status"] in (200, 201)


def test_a_merge_that_lands_and_vanishes_reads_back_as_merged_not_scheduled():
    # The merge call succeeded, so the pull existed. If the pull is gone on the
    # read-back (merged and the head branch deleted), calling that "not merged"
    # would report a scheduled merge for a merge that already happened.
    adapter, fake = forgejo()
    fake.add_pull()
    fake.statuses[HEAD_SHA] = [{"state": "success", "context": "hive-suite", "description": ""}]
    fake.after_merge_gone = True
    outcome = adapter.merge(REPO, 7, head_sha=HEAD_SHA)
    assert outcome.status == "merged"
    assert outcome.details["merged"] is True
    assert outcome.details["gone"] is True, "the caller learns the change can no longer be read"


def test_merge_after_checks_are_green_schedules_the_merge_without_force_or_squash():
    adapter, fake = forgejo()
    fake.add_pull()
    fake.statuses[HEAD_SHA] = [{"state": "success", "context": "hive-suite", "description": ""}]
    outcome = adapter.merge(REPO, 7, head_sha=HEAD_SHA)
    # The status is derived from the change itself, not guessed from the code:
    # this fake merges on the call, so the answer is ``merged``. Either answer
    # carries the confirmed flag the caller needs.
    assert outcome.status in ("merged", "merge_scheduled")
    assert "merged" in outcome.details, "the caller is told the confirmed state, not asked to re-read"
    body = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/merge")[0]["json"]
    assert body == {"Do": "merge", "merge_when_checks_succeed": True}
    assert "force" not in str(body).lower() and "squash" not in str(body).lower()
    assert adapter.get_change(REPO, 7).merged is True


def test_merge_after_a_scheduled_merge_that_lands_between_ticks_is_not_called_twice():
    adapter, fake = forgejo()
    fake.add_pull()
    fake.failures["/merge"] = (405, {"message": "Not all required status checks successful"})
    assert adapter.merge(REPO, 7).status == "checks_pending"
    fake.failures.clear()
    fake.statuses[HEAD_SHA] = [{"state": "success", "context": "hive-suite", "description": ""}]
    assert adapter.merge(REPO, 7).status in ("merged", "merge_scheduled")
    assert adapter.merge(REPO, 7).status == "merged", "the re-read confirms it and no second merge is sent"
    assert len(fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/merge")) == 2


def test_a_change_the_forge_reports_unmergeable_is_refused_without_a_merge_call():
    adapter, fake = forgejo()
    fake.add_pull(mergeable=False)
    outcome = adapter.merge(REPO, 7, head_sha=HEAD_SHA)
    assert outcome.status == "refused"
    assert outcome.reason == "not_mergeable"
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/merge") == []


def test_a_stale_head_is_refused_before_the_merge_call():
    adapter, fake = forgejo()
    fake.add_pull(sha="d" * 40)
    outcome = adapter.merge(REPO, 7, head_sha=HEAD_SHA)
    assert outcome.status == "refused"
    assert outcome.reason == "head_moved"
    assert outcome.details["actual"] == "d" * 40
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/merge") == []


# --------------------------------------------------------- refresh_on_base


def test_refresh_on_base_asks_forgejo_to_rebase_without_a_force():
    adapter, fake = forgejo()
    fake.add_pull()
    outcome = adapter.refresh_on_base(REPO, 7)
    assert outcome.status == "refreshed"
    calls = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/update")
    assert calls and calls[0]["query"] == {"style": ["rebase"]}
    assert fake.pulls[7]["head"]["sha"] == "c" * 40


def test_refresh_on_base_reports_a_conflict_as_refused():
    adapter, fake = forgejo()
    fake.add_pull()
    fake.failures["/update"] = (409, {"message": "merge conflict"})
    outcome = adapter.refresh_on_base(REPO, 7)
    assert outcome.status == "refused"
    assert outcome.details["conflict"] is True
    assert "conflict" in outcome.reason


@pytest.mark.parametrize("status", [404, 422])
def test_refresh_on_base_separates_a_conflict_from_a_change_it_cannot_refresh(status):
    adapter, fake = forgejo()
    fake.add_pull()
    fake.failures["/update"] = (status, {"message": "no"})
    outcome = adapter.refresh_on_base(REPO, 7)
    assert outcome.status == "refused"
    assert outcome.details["conflict"] is False, "only 409 is a rebase conflict"
    assert "conflict" not in outcome.reason


def test_refresh_on_base_treats_a_405_as_a_broken_deployment_not_a_refusal():
    # 405 is the forge rejecting the METHOD: the update endpoint will not take
    # this call (old or misconfigured Forgejo). Refused would invite a caller
    # to retry or abandon a perfectly good change; this is a failure to report.
    adapter, fake = forgejo()
    fake.add_pull()
    fake.failures["/update"] = (405, {"message": "method not allowed"})
    outcome = adapter.refresh_on_base(REPO, 7)
    assert outcome.status == "failed"
    assert "405" in outcome.reason


# ------------------------------------------------------------ close_change


def test_close_change_closes_without_deleting_the_branch():
    adapter, fake = forgejo()
    fake.add_pull()
    assert adapter.close_change(REPO, 7).status == "closed"
    patch = fake.calls_for("PATCH", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7")[0]
    assert patch["json"] == {"state": "closed"}
    assert adapter.close_change(REPO, 7).status == "already_closed"


# ------------------------------------------------------- branch protection


def test_required_approvals_comes_from_branch_protection():
    adapter, fake = forgejo()
    fake.add_pull()
    assert adapter.get_change(REPO, 7).required_approvals == 1
    fake.required_approvals = None
    assert adapter.get_change(REPO, 7).required_approvals == 0, "an unprotected branch requires nothing"


def test_required_approvals_percent_encodes_a_slash_in_the_target_branch():
    # The branch name is a single path segment. Encoded with the default
    # safe='/', ``release/1.0`` would keep its slash and address
    # .../branch_protections/release/1.0, which Forgejo does not route -- the
    # protection would read as absent and a guarded branch would look
    # unprotected.
    adapter, fake = forgejo()
    fake.add_pull(base="release/1.0")
    assert adapter.get_change(REPO, 7).required_approvals == 1
    reads = [c for c in fake.calls if "/branch_protections/" in c["path"]]
    assert reads, "the protection read must happen"
    assert reads[-1]["path"] == f"/api/v1/repos/{OWNER}/{REPO}/branch_protections/release%2F1.0"
    assert not reads[-1]["path"].endswith("/release/1.0"), "the slash must not survive as a path separator"


def test_a_slash_target_branch_lists_with_its_own_protection_read():
    adapter, fake = forgejo()
    fake.add_pull(number=7, base="release/1.0")
    fake.add_pull(number=8, head="hv/other", base="main")
    changes = adapter.list_changes(REPO)
    assert {c.number for c in changes} == {7, 8}
    encoded = f"/api/v1/repos/{OWNER}/{REPO}/branch_protections/release%2F1.0"
    assert len(fake.calls_for("GET", encoded)) == 1, "the slash branch is read once, encoded"


def test_ensure_branch_protection_posts_the_documented_body():
    adapter, fake = forgejo()
    outcome = adapter.ensure_branch_protection(
        REPO, "main", required_approvals=1, status_check_contexts=("hive-suite",)
    )
    assert outcome.status == "protected"
    body = fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/branch_protections")[0]["json"]
    assert body == {
        "branch_name": "main",
        "required_approvals": 1,
        "enable_status_check": True,
        "status_check_contexts": ["hive-suite"],
        "enable_push": True,
    }


# ------------------------------------------------------------ list changes


def test_list_changes_maps_every_open_change():
    adapter, fake = forgejo()
    fake.add_pull(number=7)
    fake.add_pull(number=8, head="hv/other")
    fake.add_pull(number=9, head="hv/closed", state="closed")
    changes = adapter.list_changes(REPO)
    assert [c.number for c in changes] == [7, 8]
    assert all(isinstance(c, Change) and c.state == "open" for c in changes)


def test_list_changes_reads_each_distinct_target_branch_protection_once():
    adapter, fake = forgejo()
    fake.add_pull(number=7)
    fake.add_pull(number=8, head="hv/other")
    fake.add_pull(number=9, head="hv/third")
    fake.add_pull(number=10, head="hv/to-deploy", base="deploy/integrate-20261017")
    before = len(fake.calls)
    changes = adapter.list_changes(REPO)
    protection_reads = [c for c in fake.calls[before:] if "/branch_protections/" in c["path"]]
    assert len(changes) == 4
    assert (
        len(protection_reads) == 2
    ), "one read per distinct base (main, deploy/integrate-20261017), not one per change"


def test_get_change_of_a_missing_change_is_none_not_a_blank_sentinel():
    adapter, _ = forgejo()
    assert adapter.get_change(REPO, 404) is None


def test_actions_on_a_missing_change_are_refused_never_a_blank_change_merge():
    adapter, fake = forgejo()
    for outcome in (
        adapter.merge(REPO, 404),
        adapter.approve(REPO, 404),
        adapter.close_change(REPO, 404),
    ):
        assert outcome.status == "refused"
        assert outcome.reason == "change_not_found"
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/404/merge") == []


def test_the_outcome_status_vocabulary_is_canonical():
    # A consumer must be able to check an Outcome's status against a shared
    # set, not against a bare string it cannot verify.
    from hive.cp.forge_ports import OUTCOME_STATUSES, Outcome

    # The set covers the statuses the GitLab adapter, the gate chain and the
    # Forgejo adapter all produce, because they share one Outcome record.
    for status in ("approved", "refused", "failed", "landed", "pushed", "off", "dry_run", "merge_scheduled"):
        assert status in OUTCOME_STATUSES
        assert Outcome(status).status == status


def test_a_listing_walks_every_page():
    # Forgejo's default page holds 50 changes. A listing that asked for one
    # page and stopped would silently lose the rest -- and a lookup that
    # missed an existing change would open a duplicate for it.
    adapter, fake = forgejo()
    for number in range(1, 121):
        fake.add_pull(number=number, head=f"hv/feature-{number}")
    adapter.PAGE_SIZE = 50
    changes = adapter.list_changes(REPO)
    assert len(changes) == 120, "every page is walked"
    assert {c.number for c in changes} == set(range(1, 121))


def test_a_change_beyond_the_first_page_is_still_found():
    # The duplicate-create invariant depends on the lookup seeing the change:
    # a pull that sits on page 3 must not be opened a second time.
    adapter, fake = forgejo()
    for number in range(1, 121):
        fake.add_pull(number=number, head=f"hv/feature-{number}")
    adapter.PAGE_SIZE = 50
    change = adapter.find_change(REPO, head_branch="hv/feature-100", target_branch="main")
    assert change is not None and change.number == 100


# ------------------------------------------------- a failed read is not a fact


@pytest.mark.parametrize("status", [401, 403, 429, 500, 502])
def test_a_failed_change_read_is_none_never_a_blank_change(status):
    # A JSON error body IS a Mapping, so a body-type check alone would map a
    # 500 into a change with number 0 and an empty head -- the very blank
    # sentinel the adapter promises never to build.
    fake = FakeForgejo()
    fake.add_pull()
    fake.failures["GET /pulls/7"] = (status, {"message": "internal server error"})
    adapter, _ = forgejo(fake)
    assert adapter.get_change(REPO, 7) is None


@pytest.mark.parametrize("status", [401, 403, 429, 500, 502])
def test_a_failed_change_read_refuses_every_write_and_issues_none(status):
    # The write paths trust the read. With the read failing, they must
    # refuse -- and must NOT issue a write against a change that was never
    # read, which is what a blank sentinel invited.
    fake = FakeForgejo()
    fake.add_pull()
    fake.failures["GET /pulls/7"] = (status, {"message": "internal server error"})
    adapter, _ = forgejo(fake)
    for outcome in (adapter.approve(REPO, 7), adapter.merge(REPO, 7), adapter.close_change(REPO, 7)):
        assert outcome.status == "refused"
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/reviews") == []
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/merge") == []
    assert fake.calls_for("PATCH", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7") == []


def test_an_unreadable_branch_protection_is_not_an_unprotected_target():
    # A protection read that fails must NOT become "0 approvals required":
    # that would downgrade a protected target to unprotected and let the
    # approval gate through. The record says "unknown" and the gate refuses.
    fake = FakeForgejo()
    fake.add_pull(approvals=1)
    fake.required_approvals = 2
    fake.failures["/branch_protections/"] = (500, {"message": "protection service down"})
    adapter, _ = forgejo(fake)
    change = adapter.get_change(REPO, 7)
    assert change.required_approvals is None, "an unreadable protection is not a count of zero"
    outcome = adapter.approve(REPO, 7)
    assert outcome.status == "refused"
    assert (
        fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls/7/reviews") == []
    ), "no approval is issued while the requirement is unknown"


def test_an_unreadable_status_list_is_not_an_empty_check_set():
    # "The forge reported no checks" and "the forge did not answer" are
    # different facts, and only one of them may be reported as empty.
    fake = FakeForgejo()
    fake.add_pull()
    fake.failures["GET /commits/"] = (500, {"message": "status service down"})
    adapter, _ = forgejo(fake)
    change = adapter.get_change(REPO, 7)
    assert change.checks is None, "an unreadable status list is not an empty check set"


def test_a_genuinely_unprotected_target_still_reads_as_zero():
    # The other side of the same coin: a 404 from the protection read IS a
    # fact -- the target is unprotected -- so it reads as 0, not as unknown.
    adapter, fake = forgejo()
    fake.add_pull()
    fake.required_approvals = None
    assert adapter.get_change(REPO, 7).required_approvals == 0


def test_a_failed_listing_does_not_open_a_duplicate_pull():
    # A listing that fails is not "no such pair": acting on it would create
    # a second pull for a pair the forge may already have.
    fake = FakeForgejo()
    fake.add_pull()
    fake.failures["/pulls?state=all"] = (500, {"message": "listing unavailable"})
    adapter, _ = forgejo(fake)
    with pytest.raises(ForgejoRequestError):
        adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="FJ-1")
    assert fake.calls_for("POST", f"/api/v1/repos/{OWNER}/{REPO}/pulls") == [], "no duplicate pull is opened"


def test_the_find_family_reads_each_protection_once_not_once_per_pull():
    # The M+1 discipline list_changes uses must hold for the find_* family
    # too: a lookup must not re-read the protection for every pull it walks.
    adapter, fake = forgejo()
    fake.add_pull(number=7)
    fake.add_pull(number=8, head="hv/other")
    fake.add_pull(number=9, head="hv/third")
    before = len(fake.calls)
    adapter.find_any_change(REPO, head_branch=FEATURE, target_branch="main")
    protection_reads = [c for c in fake.calls[before:] if "/branch_protections/" in c["path"]]
    assert len(protection_reads) == 1, "one protection read for one target branch"


# -------------------------------------------------------- token redaction


def test_the_token_never_leaves_the_adapter_in_a_message_or_a_detail():
    fake = FakeForgejo()
    fake.failures["/merge"] = (500, {"message": f"upstream rejected token {TOKEN} for pull 7"})
    adapter, _ = forgejo(fake)
    fake.add_pull()
    fake.statuses[HEAD_SHA] = [{"state": "success", "context": "hive-suite", "description": ""}]
    outcome = adapter.merge(REPO, 7)
    assert outcome.status == "failed"
    assert TOKEN not in outcome.reason
    assert TOKEN not in str(outcome.details)
    assert REDACTED in outcome.reason


def test_the_token_never_appears_for_a_checks_pending_detail():
    fake = FakeForgejo()
    fake.failures["/merge"] = (405, {"message": f"not all checks successful (auth {TOKEN})"})
    adapter, _ = forgejo(fake)
    fake.add_pull()
    outcome = adapter.merge(REPO, 7)
    assert outcome.status == "checks_pending"
    assert TOKEN not in str(outcome.details)


def test_a_token_straddling_the_body_truncation_boundary_is_still_redacted():
    # Truncating to 200 chars BEFORE redaction cuts a token that crosses the
    # boundary, leaving a fragment that no replacement can match -- a partial
    # leak. Redacting first and truncating the redacted text fixes that.
    fake = FakeForgejo()
    prefix = "x" * 195
    message = f"{prefix}{TOKEN} and the rest of a long server error body"
    fake.failures["/merge"] = (500, {"message": message})
    adapter, _ = forgejo(fake)
    fake.add_pull()
    outcome = adapter.merge(REPO, 7)
    assert outcome.status == "failed"
    assert TOKEN not in outcome.reason
    assert "s3cr3t" not in outcome.reason, "no fragment of the secret may survive the truncation"
    # The replacement may itself be clipped by the bound (hence '<reda'), so
    # the guarantee is the absence of the secret, not the presence of the tag.
    assert "<reda" in outcome.reason


def test_a_token_entirely_inside_the_body_prefix_is_redacted():
    # The control case for the boundary test: a token well inside the retained
    # prefix was already safe, and must stay safe.
    fake = FakeForgejo()
    fake.failures["/merge"] = (500, {"message": f"rejected token {TOKEN} for pull 7"})
    adapter, _ = forgejo(fake)
    fake.add_pull()
    outcome = adapter.merge(REPO, 7)
    assert outcome.status == "failed"
    assert TOKEN not in outcome.reason
    assert REDACTED in outcome.reason


def test_a_non_mapping_error_body_straddling_the_boundary_redacts_first_too():
    adapter, _ = forgejo()
    # A plain-string body takes the same path: redact, then bound the size.
    text = f"{'y' * 190}{TOKEN}trailing"
    bounded = adapter._body_text(text)
    assert TOKEN not in bounded
    assert "s3cr3t" not in bounded
    assert len(bounded) == 200


def test_the_base_url_token_and_owner_are_not_in_the_adapter_repr():
    adapter, _ = forgejo()
    rendered = repr(adapter)
    assert TOKEN not in rendered
    assert BASE in rendered and OWNER in rendered


def test_a_listing_carries_no_token_even_when_the_server_echoes_it():
    fake = FakeForgejo()
    fake.echo = {"leaked": TOKEN}
    adapter, _ = forgejo(fake)
    fake.add_pull()
    changes = adapter.list_changes(REPO)
    assert changes and all(isinstance(c, Change) for c in changes)
    assert TOKEN not in repr(changes[0]), "the port maps only the documented fields"


def test_the_authorization_header_carries_the_token_but_records_none_in_the_outcome():
    adapter, fake = forgejo()
    fake.add_pull()
    adapter.get_change(REPO, 7)
    call = fake.calls[0]
    assert call["headers"]["Authorization"] == f"token {TOKEN}"
    assert call["headers"]["Accept"] == "application/json"
    assert all("s3cr3t" not in path for path in fake.paths())


def test_a_token_source_callable_is_read_on_every_call():
    current = {"token": "first-token"}
    fake = FakeForgejo()
    before = fake.requests
    adapter = ForgejoAdapter(BASE, OWNER, fake, lambda: current["token"])
    fake.add_pull()
    adapter.get_change(REPO, 7)
    current["token"] = "second-token"
    adapter.get_change(REPO, 7)
    headers = [c["headers"]["Authorization"] for c in fake.calls[before:]]
    assert headers[0] == "token first-token"
    assert headers[-1] == "token second-token"
    assert "first-token" not in headers[1:], "a rotated token replaces the old one on the next call"
    assert adapter.redact("x second-token") == f"x {REDACTED}"


def test_the_adapter_module_imports_no_http_client():
    import hive.cp.forge_forgejo as module

    source = pathlib.Path(module.__file__).read_text(encoding="utf-8")
    for forbidden in ("import requests", "import httpx", "import urllib.request", "from urllib.request", "http.client"):
        assert forbidden not in source, f"{forbidden} must not appear in the adapter module"
