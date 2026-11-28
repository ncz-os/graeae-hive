"""Stage base admission and Git ref validation."""

import subprocess

import pytest

from hive.bus.domain import review_preflight


@pytest.fixture
def delivery(tmp_path, monkeypatch):
    def git(*args):
        return subprocess.check_output(
            [
                "git",
                "-c",
                "user.name=test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "-C",
                str(tmp_path),
                *args,
            ],
            text=True,
        ).strip()

    git("init", "-q", "-b", "main")
    path = tmp_path / "code"
    path.write_text("base\n")
    git("add", "code")
    git("commit", "-qm", "base")
    git("switch", "-qc", "feature")
    path.write_text("feature\n")
    git("commit", "-qam", "feature")
    head = git("rev-parse", "HEAD")
    monkeypatch.setattr(
        review_preflight.repos,
        "load_catalog",
        lambda: {
            "repo": {"default_branch": "main", "clone_nfs": str(tmp_path / ".git")},
        },
    )
    return git, path, head


# Real sanctioned bases in fleet use (Lane B's examples + the live stage bases).
ACCEPT_BASES = [
    "hv/lane-a-blackhole-ember-base-20261120",
    "hv/lane-a-saverfix3-base-20261119",
    "hv/lane-a-console-saver-fixes3-base-20261119",
    "hv/lt-l1-stage-worker-3",
    "hv/lb-topic-start-20261121",
    "hv/punch-topic-start-20261121",
    "hv/lt-topic-start-20261121",
    "hv/ltd-stage-base-20261120",
    "hv/team2-topic-base-20261121",
    "hv/lane-a-start-20261121",
    "hv/lt-l1-stage-worker-20261119",
]

# Every one of these must stay refused as a review base.
REJECT_INVALID_BASE = [
    "hv/other",
    "hv/evil",
    "hv/lb-topic-start",
    "hv/punch-topic-20261121",
    "hv/lt-topic-base",
    "hv/lane-a-x-base",  # no date suffix
    "hv/lane-a-x-base-2026112",  # 7-digit date
    "hv/lane-a-x-base-202611200",  # 9-digit date
    "hv/lane-a-x-base-20261120-extra",  # trailing junk (fullmatch)
    "xhv/lane-a-x-base-20261120",  # leading junk (fullmatch)
    "hv/lane-a--base-20261120",  # empty slug
    "hv/lane-a-X-base-20261120",  # uppercase slug
    "hv/lane-a-x/base-20261120",  # slash inside the slug
    "hv/lt-l1-stage-worker-",  # empty slug
    "hv/lt-l1-stage-worker-x/y",  # slash inside the slug
    "hv/rollout/x",
    "rollout/x",
    "deploy/x",
    "refs/heads/hv/anything",
    "unconfigured",
]


@pytest.mark.parametrize("base", ACCEPT_BASES)
def test_sanctioned_stage_base_is_measured(delivery, base):
    git, _, head = delivery
    git("branch", base, "main")
    result = review_preflight.measure("repo", "feature", head, base)
    assert result["state"] == "ready"
    assert result["base_branch"] == base


def test_absent_sanctioned_stage_base_reports_base_missing(delivery):
    _, _, head = delivery
    result = review_preflight.measure("repo", "feature", head, "hv/lane-a-absent-base-20261120")
    assert result["state"] == "base_missing"


@pytest.mark.parametrize("base", REJECT_INVALID_BASE)
def test_unsanctioned_base_stays_invalid(delivery, base):
    _, _, head = delivery
    assert review_preflight.measure("repo", "feature", head, base)["state"] == "invalid_base"


@pytest.mark.parametrize(
    "base",
    [
        "hv/lane-a-x/../main-base-20261120",  # traversal
        "hv/lb-topic..-start-20261121",
        "hv//lb-topic-start-20261121",
        "-hv/lb-topic-start-20261121",
        "hv/lane-a-x\n-base-20261120",  # control character
        "hv/lane-a-x\x00-base-20261120",  # NUL
    ],
)
def test_hostile_names_rejected_before_the_allowlist(delivery, base):
    _, _, head = delivery
    assert review_preflight.measure("repo", "feature", head, base)["state"] == "invalid_ref"


def test_protected_lane_and_head_behaviour_unchanged(delivery):
    git, _, head = delivery
    measure = review_preflight.measure
    assert measure("repo", "feature", head, "main")["state"] == "ready"
    assert measure("repo", "main", head, "main")["state"] == "protected_head"
    # A non-lane, non-sanctioned base stays invalid even when it equals the head branch.
    assert measure("repo", "feature", head, "feature")["state"] == "invalid_base"
    git("branch", "hv/lane-a-x-base-20261120", "main")
    # A sanctioned stage base does not make the HEAD branch protected...
    assert measure("repo", "feature", head, "hv/lane-a-x-base-20261120")["state"] == "ready"
    # ...but reviewing the stage base against itself is still protected_head.
    base_head = git("rev-parse", "hv/lane-a-x-base-20261120")
    assert measure("repo", "hv/lane-a-x-base-20261120", base_head, "hv/lane-a-x-base-20261120")["state"] == "protected_head"


def test_lane_target_base_still_measured(delivery):
    _, _, head = delivery
    lanes = [("lane", '["target-x"]', '["alias-x"]')]
    assert review_preflight.measure("repo", "feature", head, "target-x", lanes)["state"] == "base_missing"
    assert review_preflight.measure("repo", "feature", head, "alias-x", lanes)["state"] == "base_missing"


# --- ancestry admission (2026-11-22): a stacked base whose NAME is not admitted but which git proves safe ---

ANCESTRY_BASES = [
    "hv/lt-l1-stage-monitor-r3-20261119",
    "hv/lt-l2-stage-screensavers-20261120",
    "hv/lb-retire-gemma4-31b-r3-20261120",
    "hv/lane-a-bhspiral-base-20261119",  # already name-admitted: still ready
]


@pytest.mark.parametrize("base", ANCESTRY_BASES)
def test_stacked_base_that_is_an_ancestor_of_the_head_is_admitted(delivery, base):
    git, _, head = delivery
    git("branch", base, "main")  # main is an ancestor of feature
    result = review_preflight.measure("repo", "feature", head, base)
    assert result["state"] == "ready"
    assert result["base_branch"] == base


def test_ancestry_admission_is_recorded_in_the_evidence(delivery):
    git, _, head = delivery
    git("branch", "hv/lt-l1-stage-monitor-r3-20261119", "main")
    result = review_preflight.measure("repo", "feature", head, "hv/lt-l1-stage-monitor-r3-20261119")
    assert result.get("admitted_by") == "ancestry"
    git("branch", "hv/lane-a-x-base-20261120", "main")
    assert "admitted_by" not in review_preflight.measure("repo", "feature", head, "hv/lane-a-x-base-20261120")


def test_stacked_base_that_is_not_an_ancestor_stays_invalid(delivery):
    git, path, head = delivery
    git("switch", "-qc", "side", "main")
    path.write_text("side\n")
    git("commit", "-qam", "side")
    git("branch", "hv/lt-l1-stage-other-r3-20261119", "side")  # diverged from feature
    git("switch", "-q", "feature")
    assert review_preflight.measure("repo", "feature", head, "hv/lt-l1-stage-other-r3-20261119")["state"] == "invalid_base"


@pytest.mark.parametrize("base", ["deploy/integrate-20261017", "rollout/x", "release/1.0", "refs/heads/x"])
def test_protected_prefixes_are_never_admitted_by_ancestry(delivery, base):
    git, _, head = delivery
    if not base.startswith("refs/"):
        git("branch", base, "main")
    assert review_preflight.measure("repo", "feature", head, base)["state"] in {"invalid_base", "invalid_ref"}


def test_ancestry_admission_needs_the_mirror(delivery, monkeypatch):
    _, _, head = delivery
    monkeypatch.setattr(review_preflight.repos, "load_catalog", lambda: {"repo": {"default_branch": "main"}})
    assert review_preflight.measure("repo", "feature", head, "hv/lt-l1-stage-monitor-r3-20261119")["state"] == "invalid_base"
