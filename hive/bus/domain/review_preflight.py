"""Measure a pinned delivery in its catalogued bare repository."""

from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
import tomllib
from pathlib import Path

from hive import repos
from hive.bus.domain.branch_admission import valid_branch_name

# Keep the legacy lane-a prefix and reject its empty-topic spelling.
_STAGE_BASE_RE = re.compile(
    r"hv/(?!lane-a--(?:start|base)-[0-9]{8}$)"
    r"(?:lane-a|[a-z0-9]+)-[a-z0-9][a-z0-9.-]*-(?:start|base)-[0-9]{8}"
    r"|hv/lt-l1-stage-worker-[a-z0-9][a-z0-9.-]*"
    r"|hv/lt-l2-stage-main-[0-9]{8}"
)
ACCEPTED_BASES = (
    "Use the default branch, main, master, a lane target or alias, "
    "hv/<owner>-<topic>-(start|base)-YYYYMMDD (lowercase alphanumeric owner or lane-a), "
    "hv/lt-l1-stage-worker-<topic>, or hv/lt-l2-stage-main-YYYYMMDD. Any other base is admitted when it exists "
    "on the repository host and is an ancestor of the delivered head (not deploy/, rollout/ or release/)."
)


#: Base prefixes the ancestry admission never accepts (release and rollout lines are configuration, not stacking).
_ANCESTRY_REFUSED_PREFIXES = ("deploy/", "rollout/", "release/", "refs/")


def is_stage_base(branch):
    return bool(branch and valid_branch_name(branch) and _STAGE_BASE_RE.fullmatch(branch))


def mirror_directory(entry):
    paths = (entry.get("clone_nfs"), entry.get("argonas_bare"))
    return next((Path(path) for path in paths if path and Path(path, "objects").is_dir()), None)


def branch_tip(repo, branch):
    if not valid_branch_name(branch):
        return None
    try:
        directory = mirror_directory(repos.load_catalog().get(repo) or {})
        if directory is None:
            return None
        parsed = subprocess.run(
            ["git", "--git-dir", str(directory), "rev-parse", "--verify", f"refs/heads/{branch}^{{commit}}"],
            capture_output=True,
            timeout=30,
            check=True,
        )
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return None
    return parsed.stdout.decode("ascii").strip()


def measure(repo, branch, head, base, lanes=()):
    entry = repos.load_catalog().get(repo) or {}
    default = repos._default_branch(entry)
    base = base or default
    evidence = {"head_sha": head, "base_branch": base, "default_branch": default}
    if not valid_branch_name(base) or not valid_branch_name(branch):
        return {**evidence, "state": "invalid_ref"}
    from hive.cp.merge_lanes import _matches_any

    deploy = []
    for target, targets, aliases in lanes:
        deploy.extend([target, *json.loads(targets or "[]"), *json.loads(aliases or "[]")])
    protected = [default, "main", "master", *filter(None, deploy)]
    name_admitted = _matches_any(base, protected) or bool(_STAGE_BASE_RE.fullmatch(base))
    # A base whose NAME is not admitted can still be admitted by proof (2026-11-22): a stacked base branch that
    # exists on the repository host and is an ancestor of the delivered head. Protected prefixes never are, and
    # an unavailable mirror or an unknown git answer stays a refusal (never an admission).
    by_ancestry = not name_admitted
    if by_ancestry and (base.startswith(_ANCESTRY_REFUSED_PREFIXES) or base == branch):
        return {**evidence, "state": "invalid_base"}
    if base == branch or _matches_any(branch, protected):
        return {**evidence, "state": "protected_head"}
    directory = mirror_directory(entry)
    if directory is None:
        if by_ancestry:
            return {**evidence, "state": "invalid_base"}
        return {**evidence, "state": "facts_unavailable", "reason": "catalog_mirror_unavailable"}

    with tempfile.TemporaryDirectory() as temporary:
        # merge-tree writes its computed tree. Keep those objects off the shared mirror.
        env = {
            **os.environ,
            "GIT_OBJECT_DIRECTORY": temporary,
            "GIT_ALTERNATE_OBJECT_DIRECTORIES": str(directory / "objects"),
            "GIT_OPTIONAL_LOCKS": "0",
        }

        def git(*args, stderr=subprocess.DEVNULL, check=True):
            return subprocess.run(
                ["git", "--git-dir", str(directory), *args],
                env=env,
                stdout=subprocess.PIPE,
                stderr=stderr,
                timeout=30,
                check=check,
            )

        def resolve_commit(ref):
            parsed = git("rev-parse", "--verify", f"{ref}^{{commit}}", check=False)
            if parsed.returncode == 0:
                return parsed.stdout.decode().strip()
            # A ref can exist while its object is missing or unreadable. Git
            # can also warn and skip a broken ref while listing references.
            refs = git("for-each-ref", "--format=%(refname)", ref, stderr=subprocess.PIPE)
            if refs.stderr or ref.encode() in refs.stdout.splitlines():
                parsed.check_returncode()
            return None

        branch_ref = f"refs/heads/{branch}"
        tip = resolve_commit(branch_ref)
        if tip is None:
            return {**evidence, "state": "branch_missing", "missing_ref": branch_ref}
        base_ref = f"refs/heads/{base}"
        base_sha = resolve_commit(base_ref)
        if base_sha is None and by_ancestry:
            return {**evidence, "state": "invalid_base"}
        if base_sha is None:
            return {**evidence, "state": "base_missing", "missing_ref": base_ref, "observed_head": tip}
        if tip != head:
            return {**evidence, "state": "head_moved", "observed_head": tip}
        if by_ancestry:
            if git("merge-base", "--is-ancestor", base_sha, head, check=False).returncode != 0:
                return {**evidence, "state": "invalid_base"}
            evidence["admitted_by"] = "ancestry"
        merge_base = git("merge-base", base_sha, head).stdout.decode().strip()
        behind = int(git("rev-list", "--count", f"{head}..{base_sha}").stdout)
        limit = int(os.environ.get("HIVE_REVIEW_MAX_BEHIND", "100"))
        evidence.update(base_sha=base_sha, merge_base=merge_base, commits_behind=behind, max_commits_behind=limit)
        if merge_base == head:
            return {**evidence, "state": "empty_diff", "diff_bytes": 0}
        if behind > limit:
            return {**evidence, "state": "needs_rebase"}
        max_bytes = 400_000
        config = git("cat-file", "-s", f"{head}:review.toml", check=False)
        if config.returncode == 0:
            if int(config.stdout) > 1_000_000:
                return {**evidence, "state": "invalid_review_config"}
            content = git("show", f"{head}:review.toml").stdout.decode()
            try:
                settings = tomllib.loads(content).get("review", {})
                max_bytes = int(settings.get("max_diff_bytes", max_bytes))
            except (ValueError, TypeError, AttributeError):
                return {**evidence, "state": "invalid_review_config"}
        max_bytes = int(os.environ.get("HIVE_REVIEW_MAX_DIFF_BYTES", max_bytes))
        # Count the rendered patch without materializing it on the bus disk or in memory.
        cmd = ["git", "--git-dir", str(directory), "diff", "--no-ext-diff", "--no-textconv", merge_base, head, "--"]
        with subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as diff:
            try:
                count = subprocess.run(["wc", "-c"], stdin=diff.stdout, capture_output=True, timeout=30, check=True)
                if diff.wait(timeout=2):
                    raise subprocess.CalledProcessError(diff.returncode, cmd)
            finally:
                if diff.poll() is None:
                    diff.kill()
            size = int(count.stdout)
        evidence.update(diff_bytes=size, max_diff_bytes=max_bytes)
        if size == 0:
            return {**evidence, "state": "empty_diff"}
        if size > max_bytes:
            return {**evidence, "state": "too_large"}
        if behind:
            merge = git("merge-tree", "--write-tree", "--no-messages", base_sha, head, check=False)
            tree = merge.stdout.partition(b"\n")[0]
            if merge.returncode == 1 and re.fullmatch(rb"[0-9a-f]{40}", tree):
                return {**evidence, "state": "needs_rebase", "merge_conflicts": True}
            merge.check_returncode()
        return {**evidence, "state": "ready"}
