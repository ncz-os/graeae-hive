"""Characterisation tests for ``hive/cp/branch_sweep.py`` (20261107).

Pins the current behaviour of the branch-sweep module — classification,
reporting, planning, applying, manifest writing and the CLI — against
throwaway bare repositories and fake ``git`` runners, no network. These tests
pin behaviour, they do not judge it: where the current behaviour looks like a
defect it is pinned with ``xfail(strict=True)`` and a comment, never "fixed".

The existing ``tests/cp`` sweep tests cover the happy paths with the shared
``build_pile`` fixture; this file adds the edges they leave open:

- ``run_git`` error propagation and message shape,
- ``list_unmerged_branches`` output parsing (blank lines, target exclusion,
  the tip-based --no-merged semantics),
- the redundant/superseded/abandoned precedence order in ``classify_branches``,
- ``_find_superseder`` survivor rules on real repos,
- ``load_open_heads`` list shapes (``branches`` key, key precedence,
  ignored items, non-list payloads),
- ``build_report`` on an empty classification list and the full table layout,
- ``plan_deletions`` order-independence, skip reasons and the negative cap,
- ``_ref_sha`` / ``archive_tag_name`` / ``write_manifest`` shapes,
- ``apply_sweep`` default date derivation, an empty plan, a reused
  matching tag, manifest entry shapes and the (dead) post-creation tag
  guard,
- ``main`` exit codes and formats, including the apply exit code with a
  failed deletion and the CLI ``--max-delete`` flag path.

No genuine defect was found that warranted a strict xfail. The
post-creation tag guard in ``_archive_and_delete`` is dead code with the
real git runner (see
``test_apply_sweep_post_creation_tag_guard_fires_under_concurrent_writer``
for the full argument), but it is not a defect — it is a safety net for
concurrent writers, and the module's documented safety property is upheld
by the subprocess failing loudly for real git.
"""

from __future__ import annotations

import io
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent / "tests" / "cp"))

from sweep_fixtures import DATE, DAY, NOW, OPEN_JOBS, RECENT, Repo, build_pile, classify, git

from hive.cp import branch_sweep as bs


@pytest.fixture
def repo(tmp_path: Path) -> Repo:
    """A work clone plus the bare remote the sweep operates on (same as tests/cp)."""
    return Repo(tmp_path)


# --- run_git -------------------------------------------------------------------


def test_run_git_returns_stdout(repo: Repo):
    out = bs.run_git(str(repo.bare), "rev-parse", "--verify", "refs/heads/main")
    assert out.strip() == repo.heads()["main"]


def test_run_git_raises_with_command_and_stderr(repo: Repo):
    with pytest.raises(bs.BranchSweepError) as excinfo:
        bs.run_git(str(repo.bare), "rev-parse", "--verify", "refs/heads/does-not-exist")
    # pin the message layout: "git <args> failed (<rc>): <detail>"
    message = str(excinfo.value)
    assert message.startswith("git rev-parse --verify refs/heads/does-not-exist failed (128): ")
    assert "fatal" in message  # git's porcelain prefix; the detail may vary by version


def test_run_git_failed_message_shape(repo: Repo):
    with pytest.raises(bs.BranchSweepError) as excinfo:
        bs.run_git(str(repo.bare), "cat-file", "commit", "no-such-sha")
    message = str(excinfo.value)
    assert message.startswith("git cat-file commit no-such-sha failed (128): ")


# --- list_unmerged_branches ------------------------------------------------------


def test_list_unmerged_branches_parses_and_sorts(repo: Repo):
    build_pile(repo)
    infos = bs.list_unmerged_branches(str(repo.bare), "main")
    names = [b.name for b in infos]
    assert names == sorted(names)
    assert "main" not in names
    # pin: `git for-each-ref --no-merged` is tip-based, so the patch-equivalent
    # review/redundant tip IS listed (classification later downgrades it to
    # "redundant"); only tip-merged branches are excluded.
    assert "review/redundant" in names
    assert "fix/abandoned" in names and "freebuff/live" in names
    info = next(b for b in infos if b.name == "fix/abandoned")
    assert info.tip == repo.heads()["fix/abandoned"]
    assert info.committed_at == NOW - 40 * DAY


def test_list_unmerged_branches_skips_blank_lines_and_the_target():
    out = "hv/b\t" + "b" * 40 + "\t1000\n\nmain\t" + "m" * 40 + "\t2000\nhv/a\t" + "a" * 40 + "\t3000\n"

    def fake_git(path: str, *args: str) -> str:
        if args[:3] == ("rev-parse", "--verify", "--quiet"):
            return ""
        assert args[:3] == (
            "for-each-ref",
            "--format=%(refname:short)%09%(objectname)%09%(committerdate:unix)",
            "--no-merged",
        )
        return out

    infos = bs.list_unmerged_branches("repo", "main", git=fake_git)
    assert [b.name for b in infos] == ["hv/a", "hv/b"]
    assert [b.committed_at for b in infos] == [3000, 1000]


def test_list_unmerged_branches_missing_target_raises(repo: Repo):
    with pytest.raises(bs.BranchSweepError):
        bs.list_unmerged_branches(str(repo.bare), "no-such-target")


# --- is_protected / prefix_of ---------------------------------------------------


@pytest.mark.parametrize(
    ("name", "target", "expected"),
    [
        ("main", "main", True),  # target
        ("develop", "develop", True),  # custom target
        ("master", "main", True),  # fixed name
        ("HEAD", "main", True),  # fixed name
        ("release/2.1", "main", True),  # protected prefix
        ("kb/x", "main", True),
        ("deploy/prod", "main", True),
        ("hv/x", "main", False),
        ("fix/master", "main", False),  # "master" only as a full name
        ("release", "main", False),  # prefix only protects "<prefix>/"
        ("main", "develop", True),  # "main" stays fixed-protected even as a non-target
    ],
)
def test_is_protected(name: str, target: str, expected: bool):
    assert bs.is_protected(name, target) is expected


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("hv/long", "hv/"),
        ("hv/a/b", "hv/"),
        ("master", "(none)"),
        ("fix", "(none)"),
        ("/weird", "/"),  # partition on the first "/"
    ],
)
def test_prefix_of(name: str, expected: str):
    assert bs.prefix_of(name) == expected


# --- load_open_heads --------------------------------------------------------------


def test_load_open_heads_branches_key(tmp_path: Path):
    path = tmp_path / "open.json"
    path.write_text(json.dumps({"branches": ["fix/a", "hv/b"]}), encoding="utf-8")
    assert bs.load_open_heads(path) == frozenset({"fix/a", "hv/b"})


def test_load_open_heads_key_precedence(tmp_path: Path):
    # "head_branches" wins over "branches", which wins over "jobs"
    path = tmp_path / "open.json"
    path.write_text(
        json.dumps(
            {
                "head_branches": ["fix/a"],
                "branches": ["hv/b"],
                "jobs": [{"head_branch": "fix/c"}],
            }
        ),
        encoding="utf-8",
    )
    assert bs.load_open_heads(path) == frozenset({"fix/a"})


def test_load_open_heads_ignores_items_without_head_branch(tmp_path: Path):
    path = tmp_path / "open.json"
    path.write_text(
        json.dumps(
            [
                "fix/a",
                {"id": "1"},  # no head_branch
                {"id": "2", "head_branch": 42},  # head_branch is not a string
                {"id": "3", "head_branch": "fix/b"},
                7,  # not str, not dict
                None,
            ]
        ),
        encoding="utf-8",
    )
    assert bs.load_open_heads(path) == frozenset({"fix/a", "fix/b"})


def test_load_open_heads_rejects_non_list_after_unwrapping(tmp_path: Path):
    path = tmp_path / "open.json"
    path.write_text(json.dumps({"jobs": {"head_branch": "fix/a"}}), encoding="utf-8")
    with pytest.raises(ValueError) as excinfo:
        bs.load_open_heads(path)
    assert "must hold a list" in str(excinfo.value)


def test_load_open_heads_rejects_non_list_scalar(tmp_path: Path):
    path = tmp_path / "open.json"
    path.write_text(json.dumps("just a string"), encoding="utf-8")
    with pytest.raises(ValueError):
        bs.load_open_heads(path)


# --- classify_branches: precedence and edges ------------------------------------


def test_redundant_wins_over_protected_and_age(repo: Repo):
    # An old, unprotected, unreferenced branch whose commits are all
    # patch-equivalent to main must be classified redundant, not abandoned.
    repo.branch("fix/redundant-old")
    sha = repo.commit("ro.txt", "ro", date=NOW - 40 * DAY)
    repo.push("fix/redundant-old")
    repo.checkout("main")
    git(repo.work, "cherry-pick", sha, date=RECENT + 120)
    repo.push("main")
    c = classify(repo)["fix/redundant-old"]
    assert c.klass == "redundant"
    assert c.superseded_by is None
    assert c.deletable is True


def test_protected_branch_is_classified_abandoned_but_not_deletable(repo: Repo):
    build_pile(repo)
    c = classify(repo, open_heads=OPEN_JOBS)["release/1.0"]
    assert c.klass == "abandoned"
    assert c.protected is True
    assert c.deletable is False


def test_superseded_wins_over_abandoned(repo: Repo):
    # hv/short is both an ancestor of hv/long (superseded) and old enough to be
    # abandoned once the age limit is low; superseded must win.
    repo.branch("hv/old-short")
    repo.commit("s1.txt", "one", date=NOW - 30 * DAY)
    repo.push("hv/old-short")
    repo.branch("hv/old-long", "hv/old-short")
    repo.commit("s2.txt", "two", date=NOW - 30 * DAY + DAY)
    repo.push("hv/old-long")
    c = classify(repo, max_age_days=1)["hv/old-short"]
    assert c.klass == "superseded"
    assert c.superseded_by == "hv/old-long"
    assert c.reason == "superseded by hv/old-long"


def test_superseded_wins_over_open_job_reference(repo: Repo):
    repo.branch("hv/ref-short")
    repo.commit("r1.txt", "one")
    repo.push("hv/ref-short")
    repo.branch("hv/ref-long", "hv/ref-short")
    repo.commit("r2.txt", "two")
    repo.push("hv/ref-long")
    c = classify(repo, open_heads=["hv/ref-short"])["hv/ref-short"]
    assert c.klass == "superseded"
    assert c.superseded_by == "hv/ref-long"


def test_abandoned_requires_age_strictly_over_limit(repo: Repo):
    # Exactly at the limit the branch is still live; just over it is abandoned.
    repo.branch("fix/at-limit")
    repo.commit("a.txt", "at", date=NOW - 5 * DAY)
    repo.push("fix/at-limit")
    assert classify(repo, max_age_days=5)["fix/at-limit"].klass == "live"
    assert classify(repo, max_age_days=4)["fix/at-limit"].klass == "abandoned"


def test_future_commit_date_clamps_age_to_zero(repo: Repo):
    repo.branch("fix/future")
    repo.commit("f.txt", "future", date=NOW + DAY)
    repo.push("fix/future")
    c = classify(repo, max_age_days=0)["fix/future"]
    assert c.klass == "live"
    assert c.age_days == 0.0


def test_live_reasons(repo: Repo):
    assert bs._live_reason(True, 3.0, 14) == "an open job references this branch"
    assert bs._live_reason(False, 3.25, 14) == "tip is 3.2 days old (limit 14)"


def test_classify_uses_real_time_when_now_omitted(repo: Repo):
    # now=None falls back to time.time(); with a recent tip the result is live
    # and the age is small.
    repo.branch("fix/recent")
    repo.commit("n.txt", "now", date=RECENT)
    repo.push("fix/recent")
    results = bs.classify_branches(str(repo.bare), "main")
    c = next(x for x in results if x.branch == "fix/recent")
    assert c.klass == "live"
    assert 0.0 <= c.age_days <= 3.0


def test_identical_tips_strict_descendant_wins_over_same_tip(repo: Repo):
    # hv/short is a strict ancestor of both hv/mid and hv/long (same tip), so
    # a strict descendant is picked even though a same-tip pair also exists.
    repo.branch("hv/short3")
    repo.commit("t1.txt", "one")
    repo.push("hv/short3")
    repo.branch("hv/mid3", "hv/short3")
    repo.commit("t2.txt", "two")
    repo.push("hv/mid3")
    repo.branch("hv/long3", "hv/mid3")
    repo.push("hv/long3")  # same tip as hv/mid3
    c = classify(repo)["hv/short3"]
    assert c.klass == "superseded"
    # pin: among the strict descendants {hv/mid3, hv/long3} the lexicographically
    # first name wins — here that is hv/long3, which carries the same tip as
    # hv/mid3 (the strict check is `tips[name] != info.tip`, not a descendant check)
    assert c.superseded_by == "hv/long3"


def test_same_tip_survivor_is_first_unmerged_name(repo: Repo):
    # Two branches share a tip and are both unmerged; the lexicographically
    # first name survives.
    repo.branch("hv/zeta")
    repo.commit("z.txt", "z")
    repo.push("hv/zeta")
    repo.branch("hv/alpha", "hv/zeta")
    repo.push("hv/alpha")
    c = classify(repo)
    assert c["hv/alpha"].klass == "live"
    assert c["hv/zeta"].klass == "superseded"
    assert c["hv/zeta"].superseded_by == "hv/alpha"


def test_merged_tip_with_cherry_pick_is_redundant_not_merged(repo: Repo):
    # Pin: when main gains the same change via cherry-pick, the branch's tip is
    # NOT reachable from main, so for-each-ref --no-merged still lists it and
    # git cherry classifies it "redundant" (deletable) rather than excluding it.
    repo.branch("hv/one")
    sha = repo.commit("o.txt", "one")
    repo.push("hv/one")
    repo.checkout("main")
    git(repo.work, "cherry-pick", sha, date=RECENT + 300)  # new hash, same patch
    repo.push("main")
    c = classify(repo)
    assert "hv/one" in c
    assert c["hv/one"].klass == "redundant"
    assert c["hv/one"].deletable is True


def test_two_unmerged_descendants_supersede_base(repo: Repo):
    # hv/base2 is a strict ancestor of hv/top2 (both unmerged); base2 is
    # superseded by top2. The target main is not part of the unmerged tip set,
    # so it can never be the superseder.
    repo.branch("hv/base2")
    repo.commit("b2.txt", "b2")
    repo.push("hv/base2")
    repo.branch("hv/top2", "hv/base2")
    repo.commit("t2.txt", "t2")
    repo.push("hv/top2")
    c = classify(repo)
    assert c["hv/base2"].klass == "superseded"
    assert c["hv/base2"].superseded_by == "hv/top2"


def test_merged_tip_is_not_listed_or_superseded(repo: Repo):
    # A branch whose tip IS reachable from the target is excluded by
    # `git for-each-ref --no-merged` and never appears in the classification,
    # so it can never be "superseded by main". Pin this edge.
    repo.branch("review/merged-tip")
    repo.commit("m.txt", "m")
    repo.push("review/merged-tip")
    repo.checkout("main")
    git(repo.work, "merge", "-q", "--no-edit", "review/merged-tip", date=RECENT + 500)
    repo.push("main")
    c = classify(repo)
    assert "review/merged-tip" not in c


# --- build_report / format_table --------------------------------------------------


def test_build_report_empty_list(repo: Repo):
    report = bs.build_report([], repo=str(repo.bare), target="main", now=NOW)
    assert report["read_only"] is True
    assert report["total_unmerged"] == 0
    assert report["counts_by_class"] == {"redundant": 0, "superseded": 0, "abandoned": 0, "live": 0}
    assert report["counts_by_prefix"] == {}
    assert report["protected_unmerged"] == []
    assert report["branches"] == []
    assert report["generated_at"] == datetime.fromtimestamp(NOW, tz=UTC).isoformat()
    table = bs.format_table(report)
    assert "unmerged branches: 0" in table
    assert "protected" not in table  # no protected section without protected branches


def test_format_table_layout(repo: Repo):
    build_pile(repo)
    classifications = bs.classify_branches(str(repo.bare), "main", open_heads=OPEN_JOBS, now=NOW)
    report = bs.build_report(classifications, repo=str(repo.bare), target="main", now=NOW)
    table = bs.format_table(report)
    lines = table.split("\n")
    assert lines[0] == "target: main    unmerged branches: 10"
    assert lines[1] == ""
    assert lines[2] == f"{'class':<12}{'count':>8}"
    for i, klass in enumerate(bs.CLASSES):
        expected = f"{klass:<12}{report['counts_by_class'][klass]:>8}"
        assert lines[3 + i] == expected
    assert lines[7] == ""
    header = lines[8]
    assert header.startswith("prefix")
    # per-prefix rows appear in report order (sorted by prefix); the protected
    # section (blank line + one line) is the only trailing block
    prefixes = []
    i = 9
    while lines[i] != "":
        prefixes.append(lines[i][:20].strip())
        i += 1
    assert (
        prefixes
        == sorted(prefixes)
        == [
            "(none)",
            "deploy/",
            "fix/",
            "freebuff/",
            "hv/",
            "kb/",
            "release/",
            "review/",
        ]
    )
    assert lines[i] == ""
    assert lines[i + 1] == "protected (never deleted): deploy/prod, kb/notes, master, release/1.0"
    assert lines[i + 2 :] == []


# --- plan_deletions ----------------------------------------------------------------


def test_plan_deletions_is_order_independent_and_sorts(repo: Repo):
    c1 = bs.Classification(
        branch="z/last", tip="t", klass="redundant", reason="r", prefix="z/", age_days=1.0, protected=False
    )
    c2 = bs.Classification(
        branch="a/first", tip="t", klass="abandoned", reason="r", prefix="a/", age_days=1.0, protected=False
    )
    c3 = bs.Classification(
        branch="m/mid", tip="t", klass="superseded", reason="r", prefix="m/", age_days=1.0, protected=False
    )
    plan = bs.plan_deletions([c1, c2, c3], target="main")
    assert [c.branch for c in plan.delete] == ["a/first", "m/mid", "z/last"]
    assert plan.skipped == []


def test_plan_deletions_skip_reasons(repo: Repo):
    deletable = bs.Classification(
        branch="fix/x", tip="t", klass="redundant", reason="r", prefix="fix/", age_days=1.0, protected=False
    )
    live = bs.Classification(
        branch="hv/y", tip="t", klass="live", reason="r", prefix="hv/", age_days=1.0, protected=False
    )
    protected = bs.Classification(
        branch="release/9", tip="t", klass="abandoned", reason="r", prefix="release/", age_days=1.0, protected=True
    )
    plan = bs.plan_deletions([live, deletable, protected], target="main")
    assert [c.branch for c in plan.delete] == ["fix/x"]
    skipped = {s["branch"]: s["why"] for s in plan.skipped}
    assert skipped == {"hv/y": "live candidate", "release/9": "protected"}


def test_plan_deletions_cap_skip_reason_text(repo: Repo):
    classes = [
        bs.Classification(
            branch=f"fix/b{i}", tip="t", klass="redundant", reason="r", prefix="fix/", age_days=1.0, protected=False
        )
        for i in range(4)
    ]
    plan = bs.plan_deletions(classes, target="main", max_delete=2)
    assert [c.branch for c in plan.delete] == ["fix/b0", "fix/b1"]
    assert plan.skipped == [
        {"branch": "fix/b2", "why": "max-delete cap (2) reached"},
        {"branch": "fix/b3", "why": "max-delete cap (2) reached"},
    ]
    # zero deletes everything to skip
    plan0 = bs.plan_deletions(classes, target="main", max_delete=0)
    assert plan0.delete == []
    assert len(plan0.skipped) == 4
    # negative max_delete is rejected
    with pytest.raises(ValueError, match="max_delete must be zero or positive"):
        bs.plan_deletions(classes, target="main", max_delete=-1)


# --- archive tag naming / refs / manifest -----------------------------------------


def test_archive_tag_name():
    assert bs.archive_tag_name("20261104", "hv/short") == "archive/20261104/hv/short"
    assert bs.archive_tag_name("20261104", "master") == "archive/20261104/master"


def test_ref_sha_missing_ref_is_none(repo: Repo):
    assert bs._ref_sha(str(repo.bare), "refs/heads/nope", bs.run_git) is None
    assert bs._ref_sha(str(repo.bare), "refs/tags/nope", bs.run_git) is None


def test_ref_sha_existing_ref(repo: Repo):
    assert bs._ref_sha(str(repo.bare), "refs/heads/main", bs.run_git) == repo.heads()["main"]


def test_write_manifest_creates_parents_sorted_roundtrip(tmp_path: Path):
    path = tmp_path / "deep" / "nest" / "manifest.json"
    manifest = {"z": 1, "a": {"b": 2}}
    result = bs.write_manifest(manifest, path)
    assert result == path
    text = path.read_text(encoding="utf-8")
    assert text.endswith("\n")
    assert json.loads(text) == manifest
    # sort_keys: "a" appears before "z" in the serialised form
    assert text.index('"a"') < text.index('"z"')


# --- apply_sweep ------------------------------------------------------------------


def build_pile_head_names() -> list[str]:
    return [
        "main",
        "master",
        "release/1.0",
        "deploy/prod",
        "kb/notes",
        "review/redundant",
        "hv/short",
        "hv/long",
        "fix/abandoned",
        "freebuff/live",
        "fix/referenced",
    ]


def _deletable(branch: str, tip: str, klass: str = "redundant") -> bs.Classification:
    return bs.Classification(
        branch=branch,
        tip=tip,
        klass=klass,
        reason="pinned",
        prefix=bs.prefix_of(branch),
        age_days=1.0,
        protected=False,
    )


def test_apply_sweep_default_date_from_now(repo: Repo):
    repo.branch("fix/olddate")
    repo.commit("d.txt", "d", date=NOW - 40 * DAY)
    repo.push("fix/olddate")
    classifications = classify(repo).values()
    default = datetime.fromtimestamp(NOW, tz=UTC).strftime("%Y%m%d")
    assert default != DATE  # the test pins the default derivation, not the constant
    manifest = bs.apply_sweep(str(repo.bare), "main", classifications, apply=False, now=NOW)
    assert manifest["date"] == default
    entry = manifest["deleted"][0]
    assert entry["tag"] == f"archive/{default}/fix/olddate"
    assert entry["dry_run"] is True


def test_apply_sweep_empty_plan(repo: Repo):
    manifest = bs.apply_sweep(str(repo.bare), "main", [], apply=True, date=DATE, now=NOW)
    assert manifest == {
        "tool": "hive.cp.branch_sweep",
        "dry_run": False,
        "repo": str(repo.bare),
        "target": "main",
        "date": DATE,
        "generated_at": datetime.fromtimestamp(NOW, tz=UTC).isoformat(),
        "max_delete": bs.DEFAULT_MAX_DELETE,
        "planned": 0,
        "deleted": [],
        "failed": [],
        "skipped": [],
    }


def test_apply_sweep_existing_tag_at_tip_is_reused_without_error(repo: Repo):
    build_pile(repo)
    classifications = list(classify(repo, open_heads=OPEN_JOBS).values())
    tip = repo.heads()["hv/short"]
    git(repo.bare, "update-ref", f"refs/tags/archive/{DATE}/hv/short", tip)
    calls: list[tuple[str, ...]] = []

    def recording_git(path: str, *args: str) -> str:
        calls.append(args)
        return bs.run_git(path, *args)

    manifest = bs.apply_sweep(str(repo.bare), "main", classifications, apply=True, date=DATE, git=recording_git)
    assert manifest["failed"] == []
    assert "hv/short" in {d["branch"] for d in manifest["deleted"]}
    # an existing matching tag must NOT be re-created (no update-ref to it)
    assert not any(c[:2] == ("update-ref", f"refs/tags/archive/{DATE}/hv/short") for c in calls)


def test_apply_sweep_manifest_entry_shapes_dry_run(repo: Repo):
    build_pile(repo)
    classifications = list(classify(repo, open_heads=OPEN_JOBS).values())
    manifest = bs.apply_sweep(str(repo.bare), "main", classifications, apply=False, date=DATE, now=NOW)
    assert manifest["dry_run"] is True
    assert manifest["planned"] == 3
    deleted = {e["branch"]: e for e in manifest["deleted"]}
    assert set(deleted) == {"fix/abandoned", "hv/short", "review/redundant"}
    for entry in deleted.values():
        assert set(entry) == {"branch", "tip", "tag", "class", "reason", "undo", "dry_run"}
        assert entry["dry_run"] is True
        assert entry["undo"] == f"git update-ref refs/heads/{entry['branch']} {entry['tip']}"


def test_apply_sweep_post_creation_tag_guard_fires_under_concurrent_writer(repo: Repo):
    """Pin the post-creation tag guard (dead code with real git, see comment).

    The module docstring says: "confirm the tag is in place, then delete the
    branch." The check is `if _ref_sha(repo, tag) != c.tip: raise ...` after
    creating the tag. With the real git runner this check is UNREACHABLE:
    `git update-ref` has no create-and-verify mode, so a failed write exits
    non-zero (raising BranchSweepError before the check) and a successful
    write always leaves the tag in place. The check can only fire under a
    concurrent writer that deletes the tag between create and check.

    This test pins the guard's behaviour under that concurrent-write
    scenario (via a fake runner): the branch is kept and the deletion is
    reported as failed. It documents that the safety property ("a branch
    whose tag could not be created is never deleted") is upheld by the
    subprocess failing loudly (for real git) or by the check (for a
    concurrent writer), not by the check alone.
    """
    build_pile(repo)
    tag_ref = f"refs/tags/archive/{DATE}/hv/short"
    real = bs.run_git

    def flaky_git(path: str, *args: str) -> str:
        # pretend the tag was written...
        if args[:2] == ("update-ref", tag_ref):
            return ""
        # ...but a concurrent writer removed it before the check
        if args[:3] == ("rev-parse", "--verify", "--quiet") and args[3] == tag_ref:
            raise bs.BranchSweepError("fatal: not a valid object name")
        return real(path, *args)

    classifications = list(classify(repo, open_heads=OPEN_JOBS).values())
    manifest = bs.apply_sweep(str(repo.bare), "main", classifications, apply=True, date=DATE, git=flaky_git)
    # the guard fires: the branch survives, the deletion is reported as failed
    assert "hv/short" in repo.heads()
    assert "hv/short" in {f["branch"] for f in manifest["failed"]}
    assert f"archive/{DATE}/hv/short" not in repo.tags()


# --- main / CLI ---------------------------------------------------------------------


def test_main_report_format_json_is_pure_json(repo: Repo):
    build_pile(repo)
    buf = io.StringIO()
    assert bs.main(["report", "--repo", str(repo.bare), "--format", "json"], stdout=buf, now=NOW) == 0
    report = json.loads(buf.getvalue())
    assert report["total_unmerged"] == 10


def test_main_report_format_table_only(repo: Repo):
    build_pile(repo)
    buf = io.StringIO()
    assert bs.main(["report", "--repo", str(repo.bare), "--format", "table"], stdout=buf, now=NOW) == 0
    text = buf.getvalue()
    assert text.startswith("target: main")
    assert not text.lstrip().startswith("{")  # no JSON in table mode


def test_main_apply_dry_run_exit_zero_and_manifest_flag(repo: Repo, tmp_path: Path):
    build_pile(repo)
    manifest_path = tmp_path / "m.json"
    buf = io.StringIO()
    code = bs.main(
        ["apply", "--repo", str(repo.bare), "--date", DATE, "--manifest", str(manifest_path)],
        stdout=buf,
        now=NOW,
    )
    assert code == 0
    on_disk = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert on_disk == json.loads(buf.getvalue())
    assert on_disk["dry_run"] is True


def test_main_apply_failed_deletion_exits_one(repo: Repo, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    # Pin: any failed deletion (even when others succeed) flips the exit code
    # to 1, so a run that deleted half the plan still reports failure.
    build_pile(repo)
    jobs = tmp_path / "open.json"
    jobs.write_text(json.dumps(OPEN_JOBS), encoding="utf-8")
    real = bs.run_git

    def flaky(path: str, *args: str) -> str:
        if args[:3] == ("update-ref", "-d", "refs/heads/hv/short"):
            raise bs.BranchSweepError("refused")
        return real(path, *args)

    monkeypatch.setattr(bs, "run_git", flaky)
    buf = io.StringIO()
    code = bs.main(
        ["apply", "--repo", str(repo.bare), "--apply", "--date", DATE, "--open-jobs", str(jobs)],
        stdout=buf,
        now=NOW,
    )
    assert code == 1
    manifest = json.loads(buf.getvalue())
    assert [f["branch"] for f in manifest["failed"]] == ["hv/short"]
    assert {d["branch"] for d in manifest["deleted"]} == {"fix/abandoned", "review/redundant"}
    assert "hv/short" in repo.heads()


def test_main_cli_max_delete_flag(repo: Repo):
    # The --max-delete CLI flag path (the API cap was covered elsewhere).
    build_pile(repo)
    buf = io.StringIO()
    code = bs.main(
        ["apply", "--repo", str(repo.bare), "--apply", "--date", DATE, "--max-delete", "1"],
        stdout=buf,
        now=NOW,
    )
    assert code == 0
    manifest = json.loads(buf.getvalue())
    assert manifest["max_delete"] == 1
    assert [d["branch"] for d in manifest["deleted"]] == ["fix/abandoned"]
    capped = [s["branch"] for s in manifest["skipped"] if s["why"].startswith("max-delete cap")]
    assert capped == ["fix/referenced", "hv/short", "review/redundant"]
    assert set(repo.heads()) == {n for n in build_pile_head_names() if n != "fix/abandoned"}


# --- BranchSweepError ----------------------------------------------------------------


def test_branch_sweep_error_is_a_runtime_error():
    assert issubclass(bs.BranchSweepError, RuntimeError)
    assert str(bs.BranchSweepError("boom")) == "boom"


def test_module_constants():
    assert bs.CLASSES == ("redundant", "superseded", "abandoned", "live")
    assert frozenset({"redundant", "superseded", "abandoned"}) == bs.DELETABLE_CLASSES
    assert frozenset({"main", "master", "HEAD"}) == bs.PROTECTED_NAMES
    assert bs.PROTECTED_PREFIXES == ("release/", "deploy/", "kb/")
    assert bs.DEFAULT_MAX_AGE_DAYS == 14
    assert bs.DEFAULT_MAX_DELETE == 50
    assert bs.ZERO_SHA == "0" * 40


def test_deletable_property_matrix():
    def make(klass: str, protected: bool) -> bool:
        return bs.Classification(
            branch="x/y", tip="t", klass=klass, reason="r", prefix="x/", age_days=1.0, protected=protected
        ).deletable

    assert make("redundant", False) is True
    assert make("superseded", False) is True
    assert make("abandoned", False) is True
    assert make("live", False) is False
    assert make("redundant", True) is False  # protected wins over the class
