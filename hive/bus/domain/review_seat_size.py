"""A fixed-size seat need not repeat its own measurement of an unchanged Git range."""

import os
import re
import subprocess

from hive import repos, review_queue
from hive.bus.domain.branch_admission import valid_branch_name
from hive.bus.domain.review_preflight import mirror_directory

AGY = "studio-agy-reviewer"
AGY_BYTES = 600_000  # agyreview.MAX_DIFF; the other seat limits are independently configurable
FULL_SHA = re.compile(r"[0-9a-f]{40}")
AT_HEAD = re.compile(r"at HEAD ([0-9a-f]{40})\b")
MAX_RANGES_PER_TICK = 16


def dispatch_head(description):
    """Read the same case-sensitive full pin as the seat daemon."""
    match = AT_HEAD.search(description) if isinstance(description, str) else None
    return match[1] if match else ""


def _current_base(repo, branch, base, head):
    """Use the daemon's pinned head only while its branch still descends from it."""
    try:
        directory = mirror_directory(repos.load_catalog().get(repo) or {})
        if directory is None:
            return None
        options = {
            "env": {**os.environ, "GIT_NO_LAZY_FETCH": "1", "GIT_ALLOW_PROTOCOL": "", "GIT_OPTIONAL_LOCKS": "0"},
            "capture_output": True,
            "text": True,
            "timeout": 2,
        }
        git = ["git", "--git-dir", str(directory), "merge-base"]
        ancestor = subprocess.run([*git, "--is-ancestor", head, f"refs/heads/{branch}"], check=False, **options)
        if ancestor.returncode != 0:
            # The seat uses the current tip after a rewrite. Its diff has not been measured.
            return None
        return subprocess.run([*git, head, f"refs/heads/{base}"], check=True, **options).stdout.strip()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return None


def known_oversize(parent_id, repo, branch, base, head, children, cache=None):
    """Require a prior daemon measurement and a currently provable identical range."""
    base = base or "main"  # seatreview.remote_prepare default
    if not all(isinstance(name, str) and valid_branch_name(name) for name in (branch, base)):
        return False
    if not parent_id or not repo or not isinstance(head, str) or not FULL_SHA.fullmatch(head):
        return False
    previous = set()
    for child in children:
        if (
            child.get("parent_job_id") != parent_id
            or child.get("repo") != repo
            or child.get("head_branch") != branch
            or (child.get("base_branch") or "main") != base
            or not str(child.get("kind") or "").startswith("review:")
            or child.get("status") not in {"failed", "cancelled"}
            or child.get("preferred_models") != [AGY]
            or not isinstance(child.get("required_capabilities"), list)
            or "hard:review-seat:agy" not in child["required_capabilities"]
        ):
            continue
        result = review_queue._result_dict(child.get("result"))
        size = result.get("diff_bytes")
        measured_base = result.get("merge_base")
        if (
            result.get("via") == "seatreview"
            and result.get("driver") == "agy"
            and result.get("reviewer_route") == AGY
            and result.get("reviewed_head") == head
            and result.get("dispatch_head") == head
            and isinstance(measured_base, str)
            and FULL_SHA.fullmatch(measured_base)
            and type(size) is int
            and size > AGY_BYTES
            and result.get("error") == f"seatreview: diff is {size} bytes, the agy seat takes {AGY_BYTES}"
        ):
            previous.add(measured_base)
    if not previous:
        return False
    key = (repo, branch, base, head)
    if cache is None:
        # The receiver checks every submitted or rerouted child independently of a CP tick.
        current = _current_base(*key)
    else:
        if key not in cache:
            if len(cache) >= MAX_RANGES_PER_TICK:
                return False
            cache[key] = _current_base(*key)
        current = cache[key]
    return current is not None and current in previous
