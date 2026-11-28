"""FJ-1 r1: regression tests for the rework round-1 review findings.

Round 1 (Muse, ``request_changes``) and the follow-up review (deepseek-flash)
flagged behaviours the original suite did not pin. All of them are deliberate
contracts of the adapter, so this module pins them in tests:

* ``open_or_update_change`` reuses a settled change for the pair, so a caller
  can never end up with a second pull the forge refuses;
* the merge 404 read-back (pull gone right after a 2xx merge) is reported as
  ``merged`` with ``gone=True``;
* a 405 on a refresh is a ``failed`` outcome, distinct from the ``refused`` a
  change-level problem (409/404/422) produces.

A malformed ``number`` in the forge body is coerced to 0 by ``_as_int``,
the same guard the count fields use; the last test pins this contract.
"""

from _fakes import REPO, TOKEN, FakeForgejo, forgejo

FEATURE = "hv/forge-forgejo-adapter-20261106"


def test_open_or_update_change_reuses_a_settled_pair_instead_of_reopening():
    # The documented contract: a pair Forgejo already has a settled pull for
    # is handed back as the settled change, never reopened (Forgejo refuses a
    # second pull for the same pair) and never duplicated.
    adapter, fake = forgejo()
    fake.add_pull(number=7, state="closed", merged=True)
    change = adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="again")
    assert change.number == 7
    assert change.state == "merged"
    creates = [c for c in fake.calls if c["method"] == "POST" and c["path"].endswith("/pulls")]
    assert not creates, "a settled pair is never reopened"


def test_open_or_update_change_still_opens_a_fresh_pair():
    adapter, fake = forgejo()
    change = adapter.open_or_update_change(REPO, head_branch=FEATURE, target_branch="main", title="fresh")
    assert change.state == "open"
    creates = [c for c in fake.calls if c["method"] == "POST" and c["path"].endswith("/pulls")]
    assert len(creates) == 1


def test_merge_readback_404_reports_merged_and_gone():
    # The merge call succeeded, so a pull that is suddenly gone was merged and
    # its head deleted: report merged with gone=True -- the fact a caller
    # relies on rather than a fresh guess.
    fake = FakeForgejo()
    fake.add_pull()
    fake.after_merge_gone = True
    adapter, _ = forgejo(fake)
    outcome = adapter.merge(REPO, 7)
    assert outcome.status == "merged"
    assert outcome.details.get("gone") is True
    assert outcome.details.get("merged") is True
    assert TOKEN not in str(outcome.reason)


def test_merge_readback_not_gone_reports_merge_scheduled():
    fake = FakeForgejo()
    fake.add_pull()
    adapter, _ = forgejo(fake)
    # Default fake route: merge 200, read-back shows the pull merged (state
    # closed, merged True). A pull still readable after the merge call is
    # reported from its merged flag, never 'gone'.
    outcome = adapter.merge(REPO, 7)
    assert outcome.details.get("gone") is False
    assert outcome.status in ("merged", "merge_scheduled")


def test_refresh_405_is_failed_not_refused():
    # 405 means the forge refused the METHOD (endpoint unavailable), a
    # deployment problem; the contract is a 'failed' outcome, distinct from
    # the 'refused' a change-level problem (409/404/422) produces.
    fake = FakeForgejo()
    fake.add_pull()
    adapter, _ = forgejo(fake)
    fake.failures["/update"] = (405, {"message": "method not allowed"})
    outcome = adapter.refresh_on_base(REPO, 7)
    assert outcome.status == "failed"
    assert outcome.details.get("http_status") == 405
    assert "405" in outcome.reason


def test_refresh_conflict_and_missing_stay_refused():
    adapter, fake = forgejo()
    fake.add_pull()
    fake.failures["/update"] = (409, {"message": "conflict"})
    assert adapter.refresh_on_base(REPO, 7).status == "refused"

    other, other_fake = forgejo()
    other_fake.add_pull()
    other_fake.failures["/update"] = (404, {"message": "no such pull"})
    assert other.refresh_on_base(REPO, 7).status == "refused"


def test_to_change_tolerates_a_malformed_number():
    # A non-numeric or non-scalar ``number`` in the forge body must not raise
    # out of get_change / list_changes / merge. _as_int treats it as 0, the
    # same guard the count fields already use.

    fake = FakeForgejo()
    adapter, _ = forgejo(fake)
    for bad in ("not-a-number", None, "", 3.5, [7], {"n": 7}, float("inf")):
        raw = {
            "number": bad,
            "state": "open",
            "merged": False,
            "mergeable": True,
            "approvals": 0,
            "user": {"login": "jo"},
            "head": {"ref": FEATURE, "sha": "a" * 40},
            "base": {"ref": "main", "sha": "b" * 40},
        }
        change = adapter.to_change(REPO, raw)
        # 3.5 -> 3 (int() truncates); everything else -> 0.
        expected = 3 if bad == 3.5 else 0
        assert change.number == expected


def test_merge_readback_500_reports_failed_not_scheduled():
    # A 2xx merge followed by a non-404 read-back failure (e.g. 500) is NOT
    # a scheduled merge: the merge call landed, so reporting
    # 'merge_scheduled' would make the caller retry a merge that already
    # happened. The contract is 'failed' with the read-back status.
    #
    # The failure is injected on the READ-BACK only (the merge POST is a
    # different path), which a bare path substring cannot express.
    fake = FakeForgejo()
    fake.add_pull()
    # The merge reads the pull before the merge call and again after it as a
    # read-back; only the SECOND read (the read-back) fails.
    fake.failures["GET /pulls/7"] = (500, {"message": "read back unavailable"})
    fake.failures_after["GET /pulls/7"] = 2
    adapter, _ = forgejo(fake)
    outcome = adapter.merge(REPO, 7)
    assert outcome.status == "failed"
    assert outcome.details.get("read_back_status") == 500
    assert "500" in outcome.reason
