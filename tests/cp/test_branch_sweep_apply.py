"""Branch sweep apply tests: tag-before-delete, caps, manifest, idempotency (no network)."""

from __future__ import annotations

import io
import json
import subprocess
import sys
from pathlib import Path

import pytest
from sweep_fixtures import DATE, NOW, OPEN_JOBS, Repo, build_pile, build_pile_heads, git

from hive.cp import branch_sweep as bs


def run_apply(repo: Repo, *extra: str, manifest: Path | None = None) -> dict:
    buf = io.StringIO()
    argv = ["apply", "--repo", str(repo.bare), "--target", "main", "--date", DATE, *extra]
    if manifest is not None:
        argv += ["--manifest", str(manifest)]
    code = bs.main(argv, stdout=buf, now=NOW)
    assert code == 0, buf.getvalue()
    return json.loads(buf.getvalue())


def test_apply_is_dry_run_by_default(repo: Repo, tmp_path: Path):
    build_pile(repo)
    before = (repo.heads(), repo.tags())
    manifest = run_apply(repo, manifest=tmp_path / "m.json")
    assert manifest["dry_run"] is True
    assert {d["branch"] for d in manifest["deleted"]} == {
        "fix/abandoned",
        "fix/referenced",
        "hv/short",
        "review/redundant",
    }
    assert all(d["dry_run"] is True for d in manifest["deleted"])
    assert (repo.heads(), repo.tags()) == before
    assert json.loads((tmp_path / "m.json").read_text())["dry_run"] is True


def test_apply_tags_then_deletes_only_deletable_branches(repo: Repo, tmp_path: Path):
    build_pile(repo)
    jobs = tmp_path / "open.json"
    jobs.write_text(json.dumps(OPEN_JOBS))
    heads_before = repo.heads()
    manifest = run_apply(repo, "--apply", "--open-jobs", str(jobs))
    assert manifest["dry_run"] is False
    deleted = {d["branch"]: d for d in manifest["deleted"]}
    assert set(deleted) == {"fix/abandoned", "hv/short", "review/redundant"}
    heads = repo.heads()
    tags = repo.tags()
    for name, entry in deleted.items():
        assert name not in heads
        assert entry["tag"] == f"archive/{DATE}/{name}"
        assert tags[entry["tag"]] == heads_before[name] == entry["tip"]
    for kept in (
        "main",
        "master",
        "release/1.0",
        "deploy/prod",
        "kb/notes",
        "freebuff/live",
        "hv/long",
        "fix/referenced",
    ):
        assert heads[kept] == heads_before[kept]
    assert len(tags) == 3
    assert manifest["failed"] == []


def test_max_delete_cap_is_enforced_on_apply(repo: Repo):
    build_pile(repo)
    manifest = run_apply(repo, "--apply", "--max-delete", "1")
    assert [d["branch"] for d in manifest["deleted"]] == ["fix/abandoned"]
    assert len(repo.heads()) == len(build_pile_heads()) - 1
    assert len(repo.tags()) == 1
    capped = [s["branch"] for s in manifest["skipped"] if s["why"].startswith("max-delete cap")]
    assert capped == ["fix/referenced", "hv/short", "review/redundant"]


def test_tag_is_written_before_the_branch_is_deleted(repo: Repo):
    build_pile(repo)
    classifications = bs.classify_branches(str(repo.bare), "main", open_heads=OPEN_JOBS, now=NOW)
    calls: list[tuple[str, ...]] = []

    def recording_git(path: str, *args: str) -> str:
        calls.append(args)
        return bs.run_git(path, *args)

    manifest = bs.apply_sweep(str(repo.bare), "main", classifications, apply=True, date=DATE, git=recording_git)
    assert len(manifest["deleted"]) == 3
    for entry in manifest["deleted"]:
        tag_ref = f"refs/tags/{entry['tag']}"
        head_ref = f"refs/heads/{entry['branch']}"
        tag_idx = next(i for i, c in enumerate(calls) if c[:2] == ("update-ref", tag_ref))
        del_idx = next(i for i, c in enumerate(calls) if c[:3] == ("update-ref", "-d", head_ref))
        assert tag_idx < del_idx
        # the delete is a compare-and-delete against the classified tip
        assert calls[del_idx] == ("update-ref", "-d", head_ref, entry["tip"])
        # the tag is created only if it does not exist yet (old value must be the zero sha)
        assert calls[tag_idx] == ("update-ref", tag_ref, entry["tip"], bs.ZERO_SHA)


def test_branch_is_kept_when_its_tag_cannot_be_written(repo: Repo):
    build_pile(repo)
    classifications = bs.classify_branches(str(repo.bare), "main", open_heads=OPEN_JOBS, now=NOW)

    def failing_git(path: str, *args: str) -> str:
        if args[:1] == ("update-ref",) and args[1].startswith("refs/tags/archive/") and args[1].endswith("hv/short"):
            raise bs.BranchSweepError("simulated tag failure")
        return bs.run_git(path, *args)

    manifest = bs.apply_sweep(str(repo.bare), "main", classifications, apply=True, date=DATE, git=failing_git)
    assert [f["branch"] for f in manifest["failed"]] == ["hv/short"]
    assert "simulated tag failure" in manifest["failed"][0]["error"]
    assert "hv/short" in repo.heads()
    assert f"archive/{DATE}/hv/short" not in repo.tags()
    assert {d["branch"] for d in manifest["deleted"]} == {"fix/abandoned", "review/redundant"}


def test_branch_is_kept_when_an_archive_tag_points_elsewhere(repo: Repo):
    build_pile(repo)
    other = repo.heads()["main"]
    git(repo.bare, "update-ref", f"refs/tags/archive/{DATE}/hv/short", other)
    classifications = bs.classify_branches(str(repo.bare), "main", open_heads=OPEN_JOBS, now=NOW)
    manifest = bs.apply_sweep(str(repo.bare), "main", classifications, apply=True, date=DATE)
    assert [f["branch"] for f in manifest["failed"]] == ["hv/short"]
    assert "hv/short" in repo.heads()
    assert repo.tags()[f"archive/{DATE}/hv/short"] == other


def test_branch_is_kept_when_it_moved_after_classification(repo: Repo):
    build_pile(repo)
    classifications = bs.classify_branches(str(repo.bare), "main", open_heads=OPEN_JOBS, now=NOW)
    repo.checkout("fix/abandoned")
    repo.commit("later.txt", "late work")
    repo.push("fix/abandoned")
    manifest = bs.apply_sweep(str(repo.bare), "main", classifications, apply=True, date=DATE)
    assert [f["branch"] for f in manifest["failed"]] == ["fix/abandoned"]
    assert "moved since classification" in manifest["failed"][0]["error"]
    assert "fix/abandoned" in repo.heads()
    assert f"archive/{DATE}/fix/abandoned" not in repo.tags()


def test_manifest_content_allows_undo(repo: Repo, tmp_path: Path):
    build_pile(repo)
    heads_before = repo.heads()
    jobs = tmp_path / "open.json"
    jobs.write_text(json.dumps(OPEN_JOBS))
    path = tmp_path / "out" / "manifest.json"
    manifest = run_apply(repo, "--apply", "--open-jobs", str(jobs), manifest=path)
    on_disk = json.loads(path.read_text(encoding="utf-8"))
    assert on_disk == manifest
    assert manifest["tool"] == "hive.cp.branch_sweep"
    assert manifest["repo"] == str(repo.bare)
    assert manifest["target"] == "main"
    assert manifest["date"] == DATE
    assert manifest["max_delete"] == bs.DEFAULT_MAX_DELETE
    assert manifest["planned"] == 3
    assert manifest["generated_at"].startswith("2027-")
    for entry in manifest["deleted"]:
        assert set(entry) == {"branch", "tip", "tag", "class", "reason", "undo"}
        assert entry["class"] in bs.DELETABLE_CLASSES
        assert entry["undo"] == f"git update-ref refs/heads/{entry['branch']} {entry['tip']}"
    skipped = {s["branch"]: s["why"] for s in manifest["skipped"]}
    assert skipped["freebuff/live"] == "live candidate"
    assert skipped["release/1.0"] == "protected"
    # undo every deletion from the manifest alone
    for entry in manifest["deleted"]:
        git(repo.bare, *entry["undo"].split()[1:])
    assert repo.heads() == heads_before


def test_second_run_is_idempotent(repo: Repo, tmp_path: Path):
    build_pile(repo)
    jobs = tmp_path / "open.json"
    jobs.write_text(json.dumps(OPEN_JOBS))
    first = run_apply(repo, "--apply", "--open-jobs", str(jobs))
    heads_after_first, tags_after_first = repo.heads(), repo.tags()
    second = run_apply(repo, "--apply", "--open-jobs", str(jobs))
    assert len(first["deleted"]) == 3
    assert second["deleted"] == []
    assert second["failed"] == []
    assert second["planned"] == 0
    assert (repo.heads(), repo.tags()) == (heads_after_first, tags_after_first)
    assert {s["branch"] for s in second["skipped"]} == {
        "master",
        "release/1.0",
        "deploy/prod",
        "kb/notes",
        "freebuff/live",
        "hv/long",
        "fix/referenced",
    }


def test_rerun_after_interrupted_run_reuses_matching_tag(repo: Repo):
    """A crash between tag and delete leaves a tag at the tip; the next run finishes the job."""
    build_pile(repo)
    tip = repo.heads()["hv/short"]
    git(repo.bare, "update-ref", f"refs/tags/archive/{DATE}/hv/short", tip)
    manifest = run_apply(repo, "--apply")
    assert "hv/short" in {d["branch"] for d in manifest["deleted"]}
    assert "hv/short" not in repo.heads()
    assert repo.tags()[f"archive/{DATE}/hv/short"] == tip


def test_apply_exit_code_is_nonzero_when_a_deletion_failed(repo: Repo, monkeypatch: pytest.MonkeyPatch):
    build_pile(repo)
    real = bs.run_git

    def failing(path: str, *args: str) -> str:
        if args[:2] == ("update-ref", "-d"):
            raise bs.BranchSweepError("refused")
        return real(path, *args)

    monkeypatch.setattr(bs, "run_git", failing)
    buf = io.StringIO()
    code = bs.main(["apply", "--repo", str(repo.bare), "--apply", "--date", DATE], stdout=buf, now=NOW)
    assert code == 1
    assert json.loads(buf.getvalue())["deleted"] == []


def test_module_runs_as_a_script(repo: Repo):
    build_pile(repo)
    completed = subprocess.run(
        [sys.executable, "-m", "hive.cp.branch_sweep", "report", "--repo", str(repo.bare), "--format", "json"],
        cwd=Path(__file__).resolve().parents[2],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout)["total_unmerged"] == 10
