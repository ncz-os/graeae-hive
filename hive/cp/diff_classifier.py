"""Classify a candidate's touched files and select the checks they need.

The merge train uses this to pick a verification fast path: a diff that
touches only documentation needs the documentation checks, a diff that
touches only tests needs those tests, and everything else needs the full
suite on the merged tree.

Classification is by path pattern only. It never reads file contents, so
it is cheap enough to run on every candidate and deterministic enough to
be unit-tested against a labelled fixture (see ``tests/cp``).
"""

from __future__ import annotations

import posixpath
from collections.abc import Iterable, Mapping

CODE = "code"
TEST_ONLY = "test_only"
DOC_ONLY = "doc_only"
MIXED = "mixed"
CLASSES = (CODE, TEST_ONLY, DOC_ONLY, MIXED)

#: Per-file categories (not the diff classes above).
FILE_CODE = "code"
FILE_TEST = "test"
FILE_DOC = "doc"

DOC_SUFFIXES = (".md", ".rst", ".txt", ".adoc")
DOC_BASENAMES = frozenset({"LICENSE", "LICENCE", "NOTICE", "AUTHORS", "CONTRIBUTORS", "COPYING"})
TEST_DIRS = frozenset({"tests", "test"})

#: Repository documents and the check that guards each one. A doc-only diff
#: runs the checks of the documents it touched plus the link audit for any
#: markdown file. Paths are repository-relative, POSIX separators.
DOC_CHECKS: Mapping[str, tuple[str, ...]] = {
    "docs/API_REFERENCE.md": ("test_api_contract_20261029.py",),
    "docs/AUTH_MATRIX.md": ("test_auth_matrix_20261031.py",),
    "docs/ENVIRONMENT.md": ("test_check_env_20261029.py",),
    "docs/environment-requirements.json": ("test_check_env_20261029.py",),
    "docs/SCHEMA.md": ("test_schema_ddl_20261031.py",),
    "CHANGELOG.md": ("test_changelog_20261029.py",),
}
LINK_AUDIT = "test_audit_doc_links_20261029.py"


def _normalise(path: str) -> str:
    path = path.replace("\\", "/").strip()
    while path.startswith("./"):
        path = path[2:]
    return posixpath.normpath(path) if path else path


def classify_file(path: str) -> str:
    """Return ``test``, ``doc`` or ``code`` for one repository-relative path."""
    path = _normalise(path)
    if not path or path == ".":
        return FILE_CODE
    parts = path.split("/")
    name = parts[-1]
    directories = parts[:-1]
    if any(d in TEST_DIRS for d in directories):
        return FILE_TEST
    if name == "conftest.py":
        return FILE_TEST
    stem, dot, suffix = name.rpartition(".")
    suffix = f".{suffix}" if dot else ""
    if suffix == ".py" and (stem.startswith("test_") or stem.endswith("_test")):
        return FILE_TEST
    if path in DOC_CHECKS:
        return FILE_DOC
    if "docs" in directories or "doc" in directories:
        # Generated or executable material under docs/ is still documentation
        # for the merge train: it never changes what the suite exercises.
        return FILE_DOC
    if suffix in DOC_SUFFIXES or name in DOC_BASENAMES:
        return FILE_DOC
    return FILE_CODE


def classify(files: Iterable[str]) -> str:
    """Classify a diff by its touched files.

    ``doc_only`` and ``test_only`` are the fast-path classes. ``code`` means
    every file is code; ``mixed`` means more than one category is touched and
    the full suite is required. An empty diff is reported as ``code``: nothing
    is known about it, so the conservative path applies.
    """
    categories = {classify_file(f) for f in files}
    if not categories:
        return CODE
    if categories == {FILE_DOC}:
        return DOC_ONLY
    if categories == {FILE_TEST}:
        return TEST_ONLY
    if categories == {FILE_CODE}:
        return CODE
    return MIXED


def _tests_for_code_file(path: str) -> list[str]:
    """Conventional test locations for a code file (best effort, no I/O)."""
    parts = path.split("/")
    name = parts[-1]
    stem, dot, suffix = name.rpartition(".")
    if not dot or suffix != "py" or stem == "__init__":
        return []
    out = [f"tests/test_{stem}.py", f"test_{stem}.py"]
    if len(parts) > 1:
        out.append("/".join(parts[:-1] + [f"test_{stem}.py"]))
        out.append("/".join(["tests", *parts[1:-1], f"test_{stem}.py"]))
    return out


def select_tests(files: Iterable[str], doc_checks: Mapping[str, tuple[str, ...]] = DOC_CHECKS) -> list[str]:
    """Return the reduced check list for a diff, sorted and deduplicated.

    Test files select themselves. Documents select the checks registered for
    them in ``doc_checks`` and, for any markdown file, the link audit. Code
    files select their conventional sibling tests; callers run the full suite
    for ``code`` and ``mixed`` diffs, so that list is advisory only.
    """
    selected: set[str] = set()
    for raw in files:
        path = _normalise(raw)
        if not path or path == ".":
            continue
        category = classify_file(path)
        if category == FILE_TEST:
            if path.endswith(".py") and not path.endswith("conftest.py"):
                selected.add(path)
            continue
        if category == FILE_DOC:
            selected.update(doc_checks.get(path, ()))
            if path.endswith(".md"):
                selected.add(LINK_AUDIT)
            continue
        selected.update(_tests_for_code_file(path))
    return sorted(selected)
