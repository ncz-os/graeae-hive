"""Branch sweep classification, report and plan tests (throwaway bare repos, no network)."""

from __future__ import annotations

import io
import json
from pathlib import Path

import pytest
from sweep_fixtures import NOW, OPEN_JOBS, Repo, build_pile, classify

from hive.cp import branch_sweep as bs

# --- classification -----------------------------------------------------------


def test_redundant_when_every_commit_is_patch_equivalent_to_target(repo: Repo):
    build_pile(repo)
    c = classify(repo)["review/redundant"]
    assert c.klass == "redundant"
    assert c.prefix == "review/"


def test_superseded_when_tip_is_ancestor_of_another_unmerged_branch(repo: Repo):
    build_pile(repo)
    result = classify(repo)
    assert result["hv/short"].klass == "superseded"
    assert result["hv/short"].superseded_by == "hv/long"
    assert result["hv/short"].reason == "superseded by hv/long"
    assert result["hv/long"].klass == "live"


def test_identical_tips_keep_exactly_one_survivor(repo: Repo):
    repo.branch("hv/twin-b")
    repo.commit("t.txt", "twin")
    repo.push("hv/twin-b")
    repo.branch("hv/twin-a", "hv/twin-b")
    repo.push("hv/twin-a")
    result = classify(repo)
    assert result["hv/twin-a"].klass == "live"
    assert result["hv/twin-b"].klass == "superseded"
    assert result["hv/twin-b"].superseded_by == "hv/twin-a"


def test_abandoned_when_old_and_unreferenced_live_when_referenced(repo: Repo):
    build_pile(repo)
    result = classify(repo, open_heads=OPEN_JOBS)
    assert result["fix/abandoned"].klass == "abandoned"
    assert result["fix/abandoned"].age_days == pytest.approx(40.0)
    assert result["fix/referenced"].klass == "live"
    assert "open job" in result["fix/referenced"].reason
    without_jobs = classify(repo)
    assert without_jobs["fix/referenced"].klass == "abandoned"


def test_recent_unreferenced_branch_is_a_live_candidate(repo: Repo):
    build_pile(repo)
    c = classify(repo)["freebuff/live"]
    assert c.klass == "live"
    assert c.age_days == pytest.approx(2.0)


def test_max_age_days_controls_abandonment(repo: Repo):
    build_pile(repo)
    assert classify(repo, max_age_days=1)["freebuff/live"].klass == "abandoned"
    assert classify(repo, max_age_days=60)["fix/abandoned"].klass == "live"


def test_merged_branches_and_the_target_are_not_listed(repo: Repo):
    repo.branch("review/merged")
    repo.push("review/merged")  # same tip as main
    build_pile(repo)
    names = set(classify(repo))
    assert "main" not in names
    assert "review/merged" not in names


def test_protected_names_are_classified_but_flagged(repo: Repo):
    build_pile(repo)
    result = classify(repo)
    for name in ("release/1.0", "deploy/prod", "kb/notes", "master"):
        assert result[name].klass == "abandoned"
        assert result[name].protected is True
        assert result[name].deletable is False
    assert result["fix/abandoned"].protected is False


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("main", True),
        ("master", True),
        ("release/2.1", True),
        ("deploy/staging", True),
        ("kb/anything", True),
        ("released/x", False),
        ("review/main", False),
        ("fix/master", False),
        ("hv/x", False),
    ],
)
def test_is_protected(name: str, expected: bool):
    assert bs.is_protected(name, "main") is expected


def test_custom_target_is_protected():
    assert bs.is_protected("develop", "develop") is True
    assert bs.is_protected("develop", "main") is False


def test_missing_target_raises(repo: Repo):
    with pytest.raises(bs.BranchSweepError):
        bs.classify_branches(str(repo.bare), "nope")


# --- open jobs file ------------------------------------------------------------


@pytest.mark.parametrize(
    "payload",
    [
        ["fix/a", "hv/b"],
        [{"id": "1", "head_branch": "fix/a"}, {"id": "2", "head_branch": "hv/b"}, {"id": "3"}],
        {"head_branches": ["fix/a", "hv/b"]},
        {"jobs": [{"head_branch": "fix/a"}, {"head_branch": "hv/b"}]},
    ],
)
def test_load_open_heads_accepts_lists_and_objects(tmp_path: Path, payload):
    path = tmp_path / "open.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    assert bs.load_open_heads(path) == frozenset({"fix/a", "hv/b"})


def test_load_open_heads_without_file_is_empty():
    assert bs.load_open_heads(None) == frozenset()


def test_load_open_heads_rejects_unknown_shape(tmp_path: Path):
    path = tmp_path / "open.json"
    path.write_text(json.dumps({"nope": 1}), encoding="utf-8")
    with pytest.raises(ValueError):
        bs.load_open_heads(path)


# --- report --------------------------------------------------------------------


def test_report_counts_per_class_and_per_prefix(repo: Repo):
    build_pile(repo)
    classifications = bs.classify_branches(str(repo.bare), "main", open_heads=OPEN_JOBS, now=NOW)
    report = bs.build_report(classifications, repo=str(repo.bare), target="main", now=NOW)
    assert report["read_only"] is True
    assert report["total_unmerged"] == 10
    assert report["counts_by_class"] == {"redundant": 1, "superseded": 1, "abandoned": 5, "live": 3}
    assert report["counts_by_prefix"]["hv/"] == {"total": 2, "redundant": 0, "superseded": 1, "abandoned": 0, "live": 1}
    assert report["counts_by_prefix"]["fix/"] == {
        "total": 2,
        "redundant": 0,
        "superseded": 0,
        "abandoned": 1,
        "live": 1,
    }
    assert report["counts_by_prefix"]["(none)"]["total"] == 1
    assert report["protected_unmerged"] == ["deploy/prod", "kb/notes", "master", "release/1.0"]
    table = bs.format_table(report)
    assert "redundant" in table and "hv/" in table and "protected (never deleted)" in table
    json.dumps(report)  # serialisable


def test_report_is_read_only(repo: Repo):
    build_pile(repo)
    before = (repo.heads(), repo.tags())
    buf = io.StringIO()
    assert (
        bs.main(["report", "--repo", str(repo.bare), "--target", "main", "--format", "json"], stdout=buf, now=NOW) == 0
    )
    parsed = json.loads(buf.getvalue())
    assert parsed["counts_by_class"]["redundant"] == 1
    assert (repo.heads(), repo.tags()) == before


def test_report_table_format_from_cli(repo: Repo):
    build_pile(repo)
    buf = io.StringIO()
    bs.main(["report", "--repo", str(repo.bare), "--format", "table"], stdout=buf, now=NOW)
    assert buf.getvalue().startswith("target: main")
    assert "review/" in buf.getvalue()


# --- plan ----------------------------------------------------------------------


def test_plan_never_includes_target_protected_or_live(repo: Repo):
    build_pile(repo)
    classifications = bs.classify_branches(str(repo.bare), "main", open_heads=OPEN_JOBS, now=NOW)
    plan = bs.plan_deletions(classifications, target="main")
    assert [c.branch for c in plan.delete] == ["fix/abandoned", "hv/short", "review/redundant"]
    skipped = {s["branch"]: s["why"] for s in plan.skipped}
    assert skipped["release/1.0"] == "protected"
    assert skipped["master"] == "protected"
    assert skipped["freebuff/live"] == "live candidate"
    assert skipped["hv/long"] == "live candidate"


def test_plan_caps_at_max_delete(repo: Repo):
    build_pile(repo)
    classifications = bs.classify_branches(str(repo.bare), "main", open_heads=OPEN_JOBS, now=NOW)
    plan = bs.plan_deletions(classifications, target="main", max_delete=2)
    assert len(plan.delete) == 2
    capped = [s for s in plan.skipped if s["why"].startswith("max-delete cap")]
    assert [s["branch"] for s in capped] == ["review/redundant"]
    assert len(bs.plan_deletions(classifications, target="main", max_delete=0).delete) == 0
    with pytest.raises(ValueError):
        bs.plan_deletions(classifications, target="main", max_delete=-1)
