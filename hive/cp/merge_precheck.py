"""Merge-train precheck: refuse scratch paths and unflagged bulk diffs.

Run by :mod:`hive.cp.merge_train` before a candidate enters the ready queue
(INBOX 2026-11-09 15:00Z).  Two rules:

* **scratch paths refuse unconditionally.**  A diff touching ``.work/``
  staging (a review stage wrote prompts, base copies and model dumps inside
  a clone and ``a28c9a59`` swept 22 files onto the deploy line) or a scratch
  artifact (``*.bak``, ``*.orig``) never merges.  The ``HIVE_MERGE_TRAIN_PRECHECK_ALLOW``
  flag does not cover these: scratch belongs in the job workspace or TMPDIR.
* **bulk non-test diffs refuse unless flagged.**  A diff adding more than
  ``DEFAULT_MAX_NONTEST_ADDED`` lines of non-test files (classification:
  :func:`hive.cp.diff_classifier.classify_file`) is refused unless the
  candidate id or branch matches an entry of the allow flag.  An ``auto``
  lane merges on no click, so a bulk diff must merge deliberately.

The size clause reads per-path added-line counts (``Candidate.added_lines``,
populated by the forge adapter from ``git diff --numstat`` when it lists
candidates).  Counts absent -> the size clause is inert; the scratch clause
never is.
"""

from __future__ import annotations

import fnmatch
import os
from collections.abc import Iterable, Mapping

from hive.cp import diff_classifier

#: Root scratch staging directory (never tracked).
SCRATCH_DIR = ".work"
#: Scratch artifact suffixes (never tracked).
SCRATCH_SUFFIXES = (".bak", ".orig")
#: Cap on added lines of non-test files before the allow flag is required.
DEFAULT_MAX_NONTEST_ADDED = 2000
#: Comma-separated globs naming candidates/branches allowed past the size clause.
ALLOW_ENV = "HIVE_MERGE_TRAIN_PRECHECK_ALLOW"


def _normalise(path: str) -> str:
    path = str(path or "").replace("\\", "/").strip()
    while path.startswith("./"):
        path = path[2:]
    return path.rstrip("/") if path else path


def scratch_reason(path: str) -> str | None:
    """Why ``path`` is scratch (never mergeable), or ``None`` when clean."""
    path = _normalise(path)
    if not path:
        return None
    if path == SCRATCH_DIR or path.startswith(SCRATCH_DIR + "/"):
        return f"scratch staging path {path!r} (.work belongs in the job workspace or TMPDIR, never tracked)"
    if path.endswith(SCRATCH_SUFFIXES):
        return f"scratch artifact {path!r} (suffix {path[-4:] if path.endswith('.bak') else '.orig'})"
    return None


def size_reason(
    paths: Iterable[str],
    added_lines: Mapping[str, int] | None,
    *,
    allow: Iterable[str] = (),
    names: Iterable[str] = (),
    max_nontest_added: int = DEFAULT_MAX_NONTEST_ADDED,
) -> str | None:
    """Why the bulk-diff rule refuses, or ``None``.  Counts absent -> inert."""
    if not added_lines:
        return None
    allowed = tuple(str(a).strip() for a in allow if str(a).strip())
    named = tuple(str(n).strip() for n in names if str(n).strip())
    if any(fnmatch.fnmatchcase(name, pattern) for pattern in allowed for name in named):
        return None
    total = 0
    for path in paths:
        path = _normalise(path)
        if diff_classifier.classify_file(path) == diff_classifier.FILE_TEST:
            continue
        total += int(added_lines.get(path, 0) or 0)
    if total > max_nontest_added:
        return (
            f"adds {total} non-test lines (> {max_nontest_added}); name the candidate id or branch in "
            f"{ALLOW_ENV} to merge deliberately"
        )
    return None


def precheck(
    files: Iterable[str],
    added_lines: Mapping[str, int] | None = None,
    *,
    allow: Iterable[str] = (),
    names: Iterable[str] = (),
    max_nontest_added: int = DEFAULT_MAX_NONTEST_ADDED,
) -> str | None:
    """The first refusal reason for this diff, or ``None`` when it may merge."""
    for path in files:
        reason = scratch_reason(path)
        if reason is not None:
            return reason
    return size_reason(files, added_lines, allow=allow, names=names, max_nontest_added=max_nontest_added)


def allow_from_env(env: Mapping[str, str] | None = None) -> frozenset[str]:
    """The allow flag from ``HIVE_MERGE_TRAIN_PRECHECK_ALLOW`` (comma-separated globs)."""
    source = os.environ if env is None else env
    raw = str(source.get(ALLOW_ENV) or "")
    return frozenset(part.strip() for part in raw.split(",") if part.strip())
