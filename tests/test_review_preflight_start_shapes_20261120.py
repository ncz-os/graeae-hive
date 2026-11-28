"""INBOX item 45 (2026-11-20): the allowlist must also admit the fleet's NEW sanctioned shapes.

Live bus after ORDER D2: 29 rows use stage bases the two-shape allowlist does not
match, and 11+ needs-review rows stay terminal invalid_base even once D2 merges:

* ``hv/lane-a-<slug>-start-<yyyymmdd>`` -- lane A's round-start bases
  (kerr-r2-start, release-docs-p4-r2-start, bk-zig-start, dell-runner4-start,
  firstboot-r2-start, install-speed-r2-start, nvidia-write-watch-start,
  phylax-scaffold-r5c-start, phylax-rust-r4f-start, worker-cleanup-start ...);
* ``hv/lt-l2-stage-main-<yyyymmdd>`` -- L2's stage, EXISTS on ARGONAS @18b2733b7
  (cut from main; L2 job briefs say "already on ARGONAS, cut from the BASE").

``hv/lane-a-worker-cleanup-start-20261120`` also exists on ARGONAS @7a5bbe18e.
Most -start- bases are not pushed yet (item 42(b) lane-A action): for those the
accurate gate fact is ``base_missing`` (re-probeable via item 42(c)), never the
terminal ``invalid_base``.

Same anchored discipline as D2: fullmatch AFTER valid_branch_name, slug class
[a-z0-9][a-z0-9.-]*, no bare hv/*, no unobserved shapes (lt-l2-stage-worker stays
rejected), protected-lane and protected_head unchanged. D2's own accepts and
rejects must all still hold.
"""

import pytest
from test_review_preflight_stage_allowlist_20261120 import delivery  # noqa: F401

from hive.bus.domain import review_preflight

# Real sanctioned bases in fleet use (live needs-review rows + ARGONAS refs).
ACCEPT_NEW_SHAPES = [
    "hv/lane-a-kerr-r2-start-20261120",
    "hv/lane-a-worker-cleanup-start-20261120",
    "hv/lane-a-release-docs-p4-r2-start-20261120",
    "hv/lane-a-phylax-scaffold-r5c-start-20261120",
    "hv/lane-a-bk-zig-start-20261120",
    "hv/lt-l2-stage-main-20261120",
]

REJECT_INVALID_BASE = [
    "hv/lane-a-x-start",  # no date suffix
    "hv/lane-a-x-start-2026112",  # 7-digit date
    "hv/lane-a-x-start-202611200",  # 9-digit date
    "hv/lane-a-x-start-20261120-extra",  # trailing junk (fullmatch)
    "xhv/lane-a-x-start-20261120",  # leading junk (fullmatch)
    "hv/lane-a--start-20261120",  # empty slug
    "hv/lane-a-X-start-20261120",  # uppercase slug
    "hv/lane-a-x/start-20261120",  # slash inside the slug
    "hv/other-start-20261120",  # not lane A's namespace
    "hv/lt-l2-stage-main",  # no date suffix
    "hv/lt-l2-stage-main-2026112",  # 7-digit date
    "hv/lt-l2-stage-main-202611200",  # 9-digit date
    "hv/lt-l2-stage-main-20261120-extra",  # trailing junk
    "hv/lt-l2-stage-main-",  # empty date
    "hv/lt-l2-stage-main-x",  # non-numeric date
    "hv/lt-l2-stage-worker-3",  # unobserved shape stays rejected
    "hv/lane-a-x-base-20261120-start",  # suffix stacking
]


@pytest.mark.parametrize("base", ACCEPT_NEW_SHAPES)
def test_new_sanctioned_stage_base_is_measured(delivery, base):  # noqa: F811
    git, _, head = delivery
    git("branch", base, "main")
    result = review_preflight.measure("repo", "feature", head, base)
    assert result["state"] == "ready"
    assert result["base_branch"] == base


def test_absent_sanctioned_start_base_reports_base_missing(delivery):  # noqa: F811
    _, _, head = delivery
    result = review_preflight.measure(
        "repo", "feature", head, "hv/lane-a-absent-start-20261120"
    )
    assert result["state"] == "base_missing"


def test_absent_sanctioned_l2_stage_reports_base_missing(delivery):  # noqa: F811
    _, _, head = delivery
    result = review_preflight.measure(
        "repo", "feature", head, "hv/lt-l2-stage-main-20261201"
    )
    assert result["state"] == "base_missing"


@pytest.mark.parametrize("base", REJECT_INVALID_BASE)
def test_unsanctioned_new_shape_stays_invalid(delivery, base):  # noqa: F811
    _, _, head = delivery
    assert (
        review_preflight.measure("repo", "feature", head, base)["state"]
        == "invalid_base"
    )


@pytest.mark.parametrize(
    "base",
    [
        "hv/lane-a-x/../main-start-20261120",  # traversal
        "hv/lane-a-x\n-start-20261120",  # control character
        "hv/lane-a-x\x00-start-20261120",  # NUL
        "hv/lt-l2-stage-main-20261120\n",  # control character
        "hv/lane-a-x-start-20261120/",  # trailing slash (ref syntax)
    ],
)
def test_hostile_new_shape_names_rejected_before_the_allowlist(delivery, base):  # noqa: F811
    _, _, head = delivery
    assert (
        review_preflight.measure("repo", "feature", head, base)["state"]
        == "invalid_ref"
    )


@pytest.mark.parametrize(
    "base",
    [
        "hv/lane-a-blackhole-ember-base-20261120",
        "hv/lt-l1-stage-worker-3",
        "hv/lt-l1-stage-worker-20261119",
    ],
)
def test_d2_original_accepts_still_hold(delivery, base):  # noqa: F811
    git, _, head = delivery
    git("branch", base, "main")
    assert review_preflight.measure("repo", "feature", head, base)["state"] == "ready"


@pytest.mark.parametrize(
    "base",
    ["hv/other", "hv/lane-a-x-base", "hv/rollout/x", "rollout/x", "deploy/x", "unconfigured"],
)
def test_d2_original_rejects_still_hold(delivery, base):  # noqa: F811
    _, _, head = delivery
    assert (
        review_preflight.measure("repo", "feature", head, base)["state"]
        == "invalid_base"
    )


def test_protected_lane_and_head_behaviour_unchanged(delivery):  # noqa: F811
    git, _, head = delivery
    measure = review_preflight.measure
    assert measure("repo", "feature", head, "main")["state"] == "ready"
    assert measure("repo", "main", head, "main")["state"] == "protected_head"
    git("branch", "hv/lt-l2-stage-main-20261120", "main")
    base_head = git("rev-parse", "hv/lt-l2-stage-main-20261120")
    assert (
        measure("repo", "hv/lt-l2-stage-main-20261120", base_head, "hv/lt-l2-stage-main-20261120")["state"]
        == "protected_head"
    )
