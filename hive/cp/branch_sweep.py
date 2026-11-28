"""Sweep of unmerged branches on a bare git remote.

Input is the path of a bare repository (the working remote) and the target
branch. Every branch not merged into the target is classified:

- ``redundant``: ``git cherry`` finds no commit missing from the target, so the
  branch is already patch-equivalent to the target.
- ``superseded``: the tip is an ancestor of another unmerged branch's tip, so
  deleting it loses no commits.
- ``abandoned``: the tip is older than ``max_age_days`` and no open job names
  the branch as its ``head_branch``.
- ``live``: everything else. Live candidates are never deleted.

``report`` is read-only. ``apply`` is dry-run unless ``--apply`` is given; a
live run tags every branch it will delete as ``archive/<YYYYMMDD>/<branch>``
before deleting it, never touches the target or a protected name, never
deletes more than ``--max-delete`` branches, and writes a JSON manifest from
which every deletion can be undone. The tool talks only to the repository it
was pointed at and never force-pushes anything. The bus is never called: open
job head branches arrive as a JSON file.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

CLASS_REDUNDANT = "redundant"
CLASS_SUPERSEDED = "superseded"
CLASS_ABANDONED = "abandoned"
CLASS_LIVE = "live"
CLASSES = (CLASS_REDUNDANT, CLASS_SUPERSEDED, CLASS_ABANDONED, CLASS_LIVE)
DELETABLE_CLASSES = frozenset({CLASS_REDUNDANT, CLASS_SUPERSEDED, CLASS_ABANDONED})

PROTECTED_NAMES = frozenset({"main", "master", "HEAD"})
PROTECTED_PREFIXES = ("release/", "deploy/", "kb/")
DEFAULT_MAX_AGE_DAYS = 14
DEFAULT_MAX_DELETE = 50
ZERO_SHA = "0" * 40

GitRunner = Callable[..., str]


class BranchSweepError(RuntimeError):
    """A git command needed by the sweep failed."""


def run_git(repo: str | os.PathLike[str], *args: str) -> str:
    """Run one git command against ``repo`` and return its stdout."""
    command = ["git", "--git-dir", os.fspath(repo), *args]
    completed = subprocess.run(command, capture_output=True, text=True, errors="replace", check=False)
    if completed.returncode != 0:
        detail = completed.stderr.strip() or completed.stdout.strip()
        raise BranchSweepError(f"git {' '.join(args)} failed ({completed.returncode}): {detail}")
    return completed.stdout


@dataclass(frozen=True)
class BranchInfo:
    """One ref under ``refs/heads`` with its tip and tip committer time."""

    name: str
    tip: str
    committed_at: int


@dataclass
class Classification:
    """The sweep's verdict on one unmerged branch."""

    branch: str
    tip: str
    klass: str
    reason: str
    prefix: str
    age_days: float
    protected: bool
    superseded_by: str | None = None

    @property
    def deletable(self) -> bool:
        return self.klass in DELETABLE_CLASSES and not self.protected


def prefix_of(name: str) -> str:
    """Return the ``<first segment>/`` prefix of a branch name, or ``(none)``."""
    head, sep, _rest = name.partition("/")
    return f"{head}/" if sep else "(none)"


def is_protected(name: str, target: str) -> bool:
    """True for the target, the fixed protected names and protected prefixes."""
    if name == target or name in PROTECTED_NAMES:
        return True
    return name.startswith(PROTECTED_PREFIXES)


def load_open_heads(path: str | os.PathLike[str] | None) -> frozenset[str]:
    """Read open job head branches from a JSON file.

    Accepts a list of strings, a list of objects with ``head_branch``, or an
    object with a ``head_branches`` (or ``branches``) list.
    """
    if path is None:
        return frozenset()
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(data, dict):
        for key in ("head_branches", "branches", "jobs"):
            if key in data:
                data = data[key]
                break
        else:
            raise ValueError("open jobs file must hold a list or a head_branches key")
    if not isinstance(data, list):
        raise ValueError("open jobs file must hold a list of branches")
    heads: set[str] = set()
    for item in data:
        if isinstance(item, str):
            heads.add(item)
        elif isinstance(item, dict) and isinstance(item.get("head_branch"), str):
            heads.add(item["head_branch"])
    return frozenset(heads)


def list_unmerged_branches(repo: str, target: str, git: GitRunner | None = None) -> list[BranchInfo]:
    """Every ``refs/heads`` branch whose tip is not reachable from the target."""
    git = git or run_git
    git(repo, "rev-parse", "--verify", "--quiet", f"refs/heads/{target}^{{commit}}")
    out = git(
        repo,
        "for-each-ref",
        "--format=%(refname:short)%09%(objectname)%09%(committerdate:unix)",
        "--no-merged",
        f"refs/heads/{target}",
        "refs/heads",
    )
    branches: list[BranchInfo] = []
    for line in out.splitlines():
        if not line.strip():
            continue
        name, tip, committed = line.split("\t")
        if name == target:
            continue
        branches.append(BranchInfo(name=name, tip=tip, committed_at=int(committed)))
    return sorted(branches, key=lambda b: b.name)


def _is_redundant(repo: str, target: str, branch: str, git: GitRunner) -> bool:
    out = git(repo, "cherry", f"refs/heads/{target}", f"refs/heads/{branch}")
    return not any(line.startswith("+") for line in out.splitlines())


def _containing_branches(repo: str, tip: str, git: GitRunner) -> list[str]:
    out = git(repo, "for-each-ref", "--format=%(refname:short)", f"--contains={tip}", "refs/heads")
    return [line.strip() for line in out.splitlines() if line.strip()]


def classify_branches(
    repo: str,
    target: str,
    *,
    open_heads: Iterable[str] = (),
    max_age_days: int = DEFAULT_MAX_AGE_DAYS,
    now: float | None = None,
    git: GitRunner | None = None,
) -> list[Classification]:
    """Classify every unmerged branch of ``repo`` relative to ``target``."""
    git = git or run_git
    now = time.time() if now is None else now
    open_set = frozenset(open_heads)
    branches = list_unmerged_branches(repo, target, git)
    tips = {b.name: b.tip for b in branches}
    results: list[Classification] = []
    for info in branches:
        age_days = max(0.0, (now - info.committed_at) / 86400.0)
        protected = is_protected(info.name, target)
        superseded_by: str | None = None
        if _is_redundant(repo, target, info.name, git):
            klass, reason = CLASS_REDUNDANT, "every commit is patch-equivalent to one on the target"
        else:
            superseded_by = _find_superseder(info, tips, _containing_branches(repo, info.tip, git))
            if superseded_by is not None:
                klass, reason = CLASS_SUPERSEDED, f"superseded by {superseded_by}"
            elif age_days > max_age_days and info.name not in open_set:
                klass = CLASS_ABANDONED
                reason = f"tip is {age_days:.1f} days old (limit {max_age_days}) and no open job references it"
            else:
                klass, reason = CLASS_LIVE, _live_reason(info.name in open_set, age_days, max_age_days)
        results.append(
            Classification(
                branch=info.name,
                tip=info.tip,
                klass=klass,
                reason=reason,
                prefix=prefix_of(info.name),
                age_days=round(age_days, 2),
                protected=protected,
                superseded_by=superseded_by,
            )
        )
    return results


def _find_superseder(info: BranchInfo, tips: dict[str, str], containing: list[str]) -> str | None:
    """Pick the unmerged branch that carries ``info``'s tip, if any.

    A strict descendant always wins. Branches sharing the identical tip keep
    exactly one survivor: the lexicographically first name.
    """
    strict = sorted(name for name in containing if name in tips and tips[name] != info.tip)
    if strict:
        return strict[0]
    same = sorted(name for name in containing if name in tips and tips[name] == info.tip)
    if same and same[0] != info.name:
        return same[0]
    return None


def _live_reason(referenced: bool, age_days: float, max_age_days: int) -> str:
    if referenced:
        return "an open job references this branch"
    return f"tip is {age_days:.1f} days old (limit {max_age_days})"


def build_report(
    classifications: Sequence[Classification], *, repo: str, target: str, now: float | None = None
) -> dict[str, Any]:
    """Counts per class and per prefix, plus the full classification list."""
    now = time.time() if now is None else now
    by_class = Counter(c.klass for c in classifications)
    per_prefix: dict[str, Counter[str]] = {}
    for c in classifications:
        per_prefix.setdefault(c.prefix, Counter())[c.klass] += 1
    return {
        "read_only": True,
        "repo": repo,
        "target": target,
        "generated_at": datetime.fromtimestamp(now, tz=UTC).isoformat(),
        "total_unmerged": len(classifications),
        "counts_by_class": {klass: by_class.get(klass, 0) for klass in CLASSES},
        "counts_by_prefix": {
            prefix: {"total": sum(counts.values()), **{klass: counts.get(klass, 0) for klass in CLASSES}}
            for prefix, counts in sorted(per_prefix.items())
        },
        "protected_unmerged": sorted(c.branch for c in classifications if c.protected),
        "branches": [asdict(c) for c in classifications],
    }


def format_table(report: dict[str, Any]) -> str:
    """Render the per-class and per-prefix counts as a plain text table."""
    lines = [
        f"target: {report['target']}    unmerged branches: {report['total_unmerged']}",
        "",
        f"{'class':<12}{'count':>8}",
    ]
    for klass in CLASSES:
        lines.append(f"{klass:<12}{report['counts_by_class'][klass]:>8}")
    lines.append("")
    header = f"{'prefix':<20}{'total':>8}" + "".join(f"{klass:>12}" for klass in CLASSES)
    lines.append(header)
    for prefix, counts in report["counts_by_prefix"].items():
        lines.append(f"{prefix:<20}{counts['total']:>8}" + "".join(f"{counts[klass]:>12}" for klass in CLASSES))
    if report["protected_unmerged"]:
        lines.append("")
        lines.append("protected (never deleted): " + ", ".join(report["protected_unmerged"]))
    return "\n".join(lines)


@dataclass
class SweepPlan:
    """What ``apply`` will do: deletions in order plus everything it refused."""

    delete: list[Classification] = field(default_factory=list)
    skipped: list[dict[str, str]] = field(default_factory=list)


def plan_deletions(
    classifications: Sequence[Classification], *, target: str, max_delete: int = DEFAULT_MAX_DELETE
) -> SweepPlan:
    """Select deletable branches in name order, capped at ``max_delete``."""
    if max_delete < 0:
        raise ValueError("max_delete must be zero or positive")
    plan = SweepPlan()
    for c in sorted(classifications, key=lambda c: c.branch):
        if c.branch == target or c.protected:
            plan.skipped.append({"branch": c.branch, "why": "protected"})
        elif c.klass == CLASS_LIVE:
            plan.skipped.append({"branch": c.branch, "why": "live candidate"})
        elif len(plan.delete) >= max_delete:
            plan.skipped.append({"branch": c.branch, "why": f"max-delete cap ({max_delete}) reached"})
        else:
            plan.delete.append(c)
    return plan


def archive_tag_name(date: str, branch: str) -> str:
    return f"archive/{date}/{branch}"


def _ref_sha(repo: str, ref: str, git: GitRunner) -> str | None:
    try:
        out = git(repo, "rev-parse", "--verify", "--quiet", ref)
    except BranchSweepError:
        return None
    sha = out.strip()
    return sha or None


def apply_sweep(
    repo: str,
    target: str,
    classifications: Sequence[Classification],
    *,
    apply: bool = False,
    max_delete: int = DEFAULT_MAX_DELETE,
    date: str | None = None,
    now: float | None = None,
    git: GitRunner | None = None,
) -> dict[str, Any]:
    """Archive-tag and delete the deletable branches; dry-run unless ``apply``.

    For each branch, in order: create ``archive/<date>/<branch>`` at the tip
    (reusing an existing tag that already points at the tip, refusing one that
    points elsewhere), confirm the tag is in place, then delete the branch with
    a compare-and-delete against the classified tip. A branch whose tag could
    not be created is never deleted.
    """
    git = git or run_git
    now = time.time() if now is None else now
    date = date or datetime.fromtimestamp(now, tz=UTC).strftime("%Y%m%d")
    plan = plan_deletions(classifications, target=target, max_delete=max_delete)
    manifest: dict[str, Any] = {
        "tool": "hive.cp.branch_sweep",
        "dry_run": not apply,
        "repo": repo,
        "target": target,
        "date": date,
        "generated_at": datetime.fromtimestamp(now, tz=UTC).isoformat(),
        "max_delete": max_delete,
        "planned": len(plan.delete),
        "deleted": [],
        "failed": [],
        "skipped": plan.skipped,
    }
    for c in plan.delete:
        tag = archive_tag_name(date, c.branch)
        entry = {
            "branch": c.branch,
            "tip": c.tip,
            "tag": tag,
            "class": c.klass,
            "reason": c.reason,
            "undo": f"git update-ref refs/heads/{c.branch} {c.tip}",
        }
        if not apply:
            manifest["deleted"].append({**entry, "dry_run": True})
            continue
        try:
            _archive_and_delete(repo, c, tag, git)
        except BranchSweepError as exc:
            manifest["failed"].append({**entry, "error": str(exc)})
            continue
        manifest["deleted"].append(entry)
    return manifest


def _archive_and_delete(repo: str, c: Classification, tag: str, git: GitRunner) -> None:
    current = _ref_sha(repo, f"refs/heads/{c.branch}", git)
    if current != c.tip:
        raise BranchSweepError(f"{c.branch} moved since classification ({current} != {c.tip}); not deleted")
    existing = _ref_sha(repo, f"refs/tags/{tag}", git)
    if existing is None:
        git(repo, "update-ref", f"refs/tags/{tag}", c.tip, ZERO_SHA)
    elif existing != c.tip:
        raise BranchSweepError(f"tag {tag} already exists at {existing}, not at {c.tip}; not deleted")
    if _ref_sha(repo, f"refs/tags/{tag}", git) != c.tip:
        raise BranchSweepError(f"tag {tag} missing after creation; not deleted")
    git(repo, "update-ref", "-d", f"refs/heads/{c.branch}", c.tip)


def write_manifest(manifest: dict[str, Any], path: str | os.PathLike[str]) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return target


def _add_common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--repo", required=True, help="path of the bare git repository (the working remote)")
    parser.add_argument("--target", default="main", help="target branch (default: main)")
    parser.add_argument("--open-jobs", default=None, help="JSON file of open job head_branches")
    parser.add_argument(
        "--max-age-days", type=int, default=DEFAULT_MAX_AGE_DAYS, help="age before a branch counts as abandoned"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m hive.cp.branch_sweep", description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    report = sub.add_parser("report", help="classify unmerged branches; read-only")
    _add_common(report)
    report.add_argument("--format", choices=("json", "table", "both"), default="both")

    apply = sub.add_parser("apply", help="archive-tag and delete redundant, superseded and abandoned branches")
    _add_common(apply)
    apply.add_argument("--apply", action="store_true", help="actually tag and delete (default: dry run)")
    apply.add_argument("--max-delete", type=int, default=DEFAULT_MAX_DELETE, help="hard cap on deletions per run")
    apply.add_argument("--date", default=None, help="YYYYMMDD used in archive tag names (default: today, UTC)")
    apply.add_argument("--manifest", default=None, help="where to write the JSON manifest (default: stdout only)")
    return parser


def main(argv: Sequence[str] | None = None, *, stdout: Any = None, now: float | None = None) -> int:
    out = stdout or sys.stdout
    args = build_parser().parse_args(argv)
    repo = os.fspath(args.repo)
    open_heads = load_open_heads(args.open_jobs)
    classifications = classify_branches(
        repo, args.target, open_heads=open_heads, max_age_days=args.max_age_days, now=now
    )
    if args.command == "report":
        report = build_report(classifications, repo=repo, target=args.target, now=now)
        if args.format in ("json", "both"):
            out.write(json.dumps(report, indent=2, sort_keys=True) + "\n")
        if args.format in ("table", "both"):
            out.write(format_table(report) + "\n")
        return 0
    manifest = apply_sweep(
        repo,
        args.target,
        classifications,
        apply=args.apply,
        max_delete=args.max_delete,
        date=args.date,
        now=now,
    )
    if args.manifest:
        write_manifest(manifest, args.manifest)
    out.write(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    return 1 if manifest["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
