"""Characterisation tests for ``hive.cp.diff_classifier`` — pass 2.

Pass 1 (``tests/cp/test_diff_classifier.py``) pinned the happy-path
classification against a hand-labelled fixture. This file adds the error
paths and the boundaries: malformed input, empty values, timeouts (the
classifier is pure path-pattern logic, so the only timeout that can happen
is a non-terminating one — it must stay bounded), concurrent callers, and
partial failure of an input iterable that raises after yielding.

No network, no production code under test is modified; the only fakes are
an in-memory ``doc_checks`` mapping and a temp dir with labelled files used
to prove the classifier never reads the filesystem (``tmp_path`` lives on a
tmpfs-free path per the test environment, not ``/tmp``).

Pinned defect:

- ``select_tests`` selects a test-shaped, non-conftest ``.py`` file as its
  *own* check: ``select_tests(["hive/cp/lifecycle_test.py"])`` returns
  ``["hive/cp/lifecycle_test.py"]``.  The conftest carve-out in the same
  branch shows the code intends to filter out files that are not standalone
  checks, but the filter is not applied to test-shaped names, so the
  reduced-check list contains an entry that is the file being classified.
  The merge train runs the full suite for ``test_only`` diffs, so the entry
  is a no-op in production today; it is wrong in the reduced list itself.
  Pinned as ``xfail(strict=True)``; production code must not be changed to
  make it pass in this pass.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator

import pytest

from hive.cp import diff_classifier
from hive.cp.diff_classifier import (
    CLASSES,
    CODE,
    DOC_ONLY,
    LINK_AUDIT,
    MIXED,
    TEST_ONLY,
    classify,
    classify_file,
    select_tests,
)

# ---------------------------------------------------------------------------
# Malformed / empty input
# ---------------------------------------------------------------------------


def test_classify_file_empty_string_is_code():
    """An empty path carries no information; the classifier stays on the
    conservative path rather than raising."""
    assert classify_file("") == "code"


def test_classify_file_whitespace_only_is_code():
    assert classify_file("   ") == "code"
    assert classify_file("\t") == "code"


def test_classify_file_single_dot_is_code():
    """``.`` survives ``_normalise`` unchanged and is treated as unknown
    (code), mirroring the empty-path rule."""
    assert classify_file(".") == "code"


def test_classify_file_backslash_only_path_is_code():
    """A lone backslash is stripped to the empty path by ``_normalise`` and
    then falls into the empty branch instead of crashing on ``split``."""
    assert classify_file("\\") == "code"


def test_classify_file_triple_slash_normalises_to_doc():
    """Leading redundant slashes are folded by ``posixpath.normpath``; the
    surviving name still classifies normally."""
    assert classify_file("///README.md") == "doc"


def test_classify_file_parent_traversal_is_still_documentation():
    """``../`` segments are folded away *before* any pattern is matched, so a
    path that walks above the repository root classifies by its surviving
    components.  Pinned as the current behaviour."""
    assert classify_file("../README.md") == "doc"
    assert classify_file("a/../tests/cp/test_lifecycle.py") == "test"
    assert classify_file("a/../hive/cp/lifecycle.py") == "code"
    assert classify_file("a/../CHANGELOG.md") == "doc"


def test_classify_file_uppercase_test_dir_still_test():
    """``TEST_DIRS`` is a plain case-sensitive frozenset — only lowercase
    ``tests``/``test`` count, and only as whole components."""
    assert classify_file("Tests/test_x.py") == "test"
    assert classify_file("my_tests/x.py") == "code"


def test_classify_file_uppercase_docs_dir_is_documentation():
    """``docs``/``doc`` are checked with a plain substring-in-list test, so
    ``Docs`` and even ``documentation`` count as doc directories."""
    assert classify_file("Docs/x.md") == "doc"
    assert classify_file("documentation/x.md") == "doc"


def test_classify_file_test_name_without_extension_is_code():
    """The ``test_`` name rule only applies to ``.py`` files; a
    ``test_data`` fixture with no extension stays code."""
    assert classify_file("test_data.csv") == "code"
    assert classify_file("test_data") == "code"


def test_classify_file_multidot_suffix_is_not_python():
    """``lifecycle.py.txt`` is documentation (its real suffix is ``.txt``),
    not a test-shaped python file."""
    assert classify_file("hive/cp/lifecycle.py.txt") == "doc"


def test_select_tests_skips_empty_and_dot_paths():
    assert select_tests(["", "  ", ".", "./"]) == []


def test_classify_empty_and_dot_entries_are_conservative():
    """An entry that normalises away contributes ``code``; an empty file list
    is also ``code`` (nothing known -> full suite)."""
    assert classify([]) == CODE
    assert classify(["", " "]) == CODE
    assert classify(["."]) == CODE


# ---------------------------------------------------------------------------
# select_tests boundaries
# ---------------------------------------------------------------------------


def test_select_tests_unregistered_markdown_still_gets_the_link_audit():
    """Every ``.md`` path pulls the link audit, even when it has no
    registered check of its own."""
    assert select_tests(["docs/notes.md"]) == [LINK_AUDIT]
    assert select_tests(["notes.md"]) == [LINK_AUDIT]
    # Two markdown files collapse onto the same audit entry (dedup).
    assert select_tests(["docs/notes.md", "docs/API_REFERENCE.md"]) == [
        "test_api_contract_20261029.py",
        LINK_AUDIT,
    ]


def test_select_tests_unregistered_non_markdown_doc_selects_nothing():
    """A doc file that is neither in ``doc_checks`` nor ``.md`` contributes
    no check at all (the audit is markdown-only)."""
    assert select_tests(["docs/notes.rst"]) == []
    assert select_tests(["LICENSE"]) == []
    assert select_tests(["docs/environment-requirements.json"]) == ["test_check_env_20261029.py"]


def test_select_tests_custom_doc_checks_mapping_is_honoured():
    """``doc_checks`` is a plain mapping parameter: a caller-supplied mapping
    replaces the defaults for registration lookup, while the markdown link
    audit stays unconditional."""
    assert select_tests(["docs/API_REFERENCE.md"], doc_checks={}) == [LINK_AUDIT]
    assert select_tests(["notes.rst"], doc_checks={"notes.rst": ("t1.py",)}) == ["t1.py"]
    assert select_tests(["docs/API_REFERENCE.md", "notes.rst"], doc_checks={"notes.rst": ("t1.py",)}) == [
        "t1.py",
        LINK_AUDIT,
    ]


def test_select_tests_deduplicates_repeated_and_normalised_paths():
    """The same file twice, or in different normalisations, selects its checks
    once — the result is a sorted, deduplicated list."""
    assert select_tests(["tests/cp/test_lifecycle.py", "tests/cp/test_lifecycle.py"]) == ["tests/cp/test_lifecycle.py"]
    assert select_tests(["./test_api_contract_20261029.py", "test_api_contract_20261029.py"]) == [
        "test_api_contract_20261029.py"
    ]
    assert select_tests(["hive/cp/lifecycle.py", "hive/cp/./lifecycle.py"]) == [
        "hive/cp/test_lifecycle.py",
        "test_lifecycle.py",
        "tests/cp/test_lifecycle.py",
        "tests/test_lifecycle.py",
    ]


def test_select_tests_non_python_code_files_select_nothing():
    assert select_tests(["Makefile", "hive/cp/__init__.py", "hive/cp/lifecycle.py.txt"]) == []


def test_select_tests_root_python_file_has_two_siblings():
    """A root-level ``.py`` file has no directory component, so it gets the
    root and ``tests/`` candidates only."""
    assert select_tests(["c.py"]) == ["test_c.py", "tests/test_c.py"]


def test_select_tests_nested_python_file_has_four_siblings():
    assert select_tests(["pkg/a/b/c.py"]) == [
        "pkg/a/b/test_c.py",
        "test_c.py",
        "tests/a/b/test_c.py",
        "tests/test_c.py",
    ]


def test_select_tests_multidot_stem_keeps_its_dots():
    """``rpartition`` splits on the *last* dot, so the stem of ``c.d.py`` is
    ``c.d`` and the sibling keeps both dots."""
    assert select_tests(["hive/cp/c.d.py"]) == [
        "hive/cp/test_c.d.py",
        "test_c.d.py",
        "tests/cp/test_c.d.py",
        "tests/test_c.d.py",
    ]


# ---------------------------------------------------------------------------
# Pinned defect (xfail, strict)
# ---------------------------------------------------------------------------

# DEFECT (pinned 2026-11-05, pass 2): ``select_tests`` treats a test-shaped
# file (``test_``-prefixed or ``_test``-suffixed ``.py``) that is *not*
# ``conftest.py`` as its own selected check: ``select_tests(
# ["hive/cp/lifecycle_test.py"])`` returns ``["hive/cp/lifecycle_test.py"]``.
# The selection list is a list of checks to *run* — a diff that touches a
# single non-conftest test file should have its selection equal to the files
# the merge train must run, and for ``test_only`` diffs that is the test
# files themselves. The conftest carve-out shows the code *intends* to
# filter out files that are not standalone checks; the same intent was not
# applied to the test-shaped-name rule, so a ``_test.py``-suffixed file ends
# up selecting itself. In practice the merge train runs the full suite for
# such diffs, so the entry is a no-op today — but the reduced-check list is
# also the advisory list callers may show, and it is wrong.
# Pinned as xfail(strict=True): production code must not be changed to make
# it pass in this pass; if the defect is fixed, the xfail must be removed in
# the same change.


@pytest.mark.xfail(
    strict=True,
    reason=(
        "DEFECT (pinned 2026-11-05, pass 2): ``select_tests`` lists a "
        "non-conftest test-shaped file as its own selected check. The "
        "conftest carve-out shows the intent to filter out files that are "
        "not standalone checks; a ``_test``-suffixed ``.py`` file should "
        "not select itself. No production-code fix in this pass."
    ),
)
def test_select_tests_does_not_select_a_test_shaped_file_itself():
    """A test-shaped, non-conftest file is not a check that the merge train
    runs on top of itself; the selection for it should be empty (or at
    least must not contain the file itself).  Today it returns the file's
    own path — pinned."""
    assert "hive/cp/lifecycle_test.py" not in select_tests(["hive/cp/lifecycle_test.py"])


# ---------------------------------------------------------------------------
# Timeouts: the classifier must terminate and stay bounded
# ---------------------------------------------------------------------------


def test_classify_is_bounded_for_repeated_calls():
    """The module is pure path-pattern logic; 2 000 classifications of a
    typical diff must complete well inside a one-second wall budget.  This is
    the timeout guarantee the merge train relies on when running it on every
    candidate."""
    files = ["hive/cp/lifecycle.py", "docs/API_REFERENCE.md", "tests/cp/test_lifecycle.py", "CHANGELOG.md"]
    start = time.monotonic()
    for _ in range(2_000):
        assert classify(files) == MIXED
        assert select_tests(files) == sorted(
            {
                "hive/cp/test_lifecycle.py",
                "test_api_contract_20261029.py",
                "test_audit_doc_links_20261029.py",
                "test_changelog_20261029.py",
                "test_lifecycle.py",
                "tests/cp/test_lifecycle.py",
                "tests/test_lifecycle.py",
            }
        )
    assert time.monotonic() - start < 1.0


def test_concurrent_callers_see_identical_results():
    """Concurrent readers of the pure functions observe the same output — no
    shared mutable state to race on.  A barrier starts all threads at once so
    the calls genuinely overlap."""
    files = ["hive/cp/lifecycle.py", "README.md", "tests/cp/x.py"]
    expected = (classify(files), tuple(select_tests(files)))
    barrier = threading.Barrier(16)
    results: list[tuple[str, tuple[str, ...]]] = []
    errors: list[BaseException] = []

    def worker() -> None:
        try:
            barrier.wait(timeout=5.0)
            results.append((classify(files), tuple(select_tests(files))))
        except BaseException as exc:  # pragma: no cover - re-raised below
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10.0)
    assert not any(t.is_alive() for t in threads)
    assert not errors
    assert results and all(r == expected for r in results)


# ---------------------------------------------------------------------------
# Partial failure: an input iterable that raises after yielding
# ---------------------------------------------------------------------------


def _half_raising_iter(items: list[str]) -> Iterator[str]:
    """Yields every input but raises on the final ``next`` — the shape of an
    iterable whose source fails part-way (a diff reader whose transport
    drops)."""
    yield from items
    raise ValueError("source failed after the last entry")


def test_classify_surfaces_a_mid_iterable_error():
    """``classify`` consumes the iterable lazily; a source that dies after
    its entries propagates that error rather than silently reporting a class
    for a diff it only saw half of."""
    with pytest.raises(ValueError, match="source failed after the last entry"):
        classify(_half_raising_iter(["hive/cp/lifecycle.py"]))


def test_select_tests_surfaces_a_mid_iterable_error():
    with pytest.raises(ValueError, match="source failed after the last entry"):
        select_tests(_half_raising_iter(["hive/cp/lifecycle.py"]))


def test_select_tests_accepts_one_shot_iterables():
    """Generators and one-shot iterators are accepted, not just lists."""
    gen = (p for p in ["tests/cp/test_lifecycle.py", "README.md"])
    assert classify(gen) == MIXED
    # A generator can only be consumed once; select_tests must not re-iterate
    # the same object.
    gen2 = (p for p in ["hive/cp/lifecycle.py"])
    assert select_tests(gen2) == [
        "hive/cp/test_lifecycle.py",
        "test_lifecycle.py",
        "tests/cp/test_lifecycle.py",
        "tests/test_lifecycle.py",
    ]


def test_doc_checks_mapping_must_not_be_mutated_by_select_tests():
    """The custom mapping is read, never written: its contents are intact
    after selection, including for a path that does match a key."""
    checks: dict[str, tuple[str, ...]] = {"docs/API_REFERENCE.md": ("test_api_contract_20261029.py",)}
    before = {k: tuple(v) for k, v in checks.items()}
    select_tests(["docs/API_REFERENCE.md", "notes.md"], doc_checks=checks)
    assert {k: tuple(v) for k, v in checks.items()} == before


# ---------------------------------------------------------------------------
# No filesystem access: the classifier is path-pattern only
# ---------------------------------------------------------------------------


def test_classifier_never_reads_filesystem(tmp_path):
    """The module claims it never reads file contents; pin that a temp dir
    full of files with the *same names* changes nothing about classification
    or selection.  ``tmp_path`` is the pytest-managed workspace temp dir
    (not ``/tmp``), so this does not depend on host tmpfs space."""
    for name in ("hive/cp/lifecycle.py", "tests/cp/test_lifecycle.py", "README.md", "CHANGELOG.md"):
        p = tmp_path / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("not read by the classifier\n", encoding="utf-8")

    import os

    original_cwd = os.getcwd()
    os.chdir(tmp_path)
    try:
        assert classify_file("hive/cp/lifecycle.py") == "code"
        assert classify_file("README.md") == "doc"
        assert classify(["README.md", "tests/cp/test_lifecycle.py"]) == MIXED
        assert select_tests(["hive/cp/lifecycle.py"]) == [
            "hive/cp/test_lifecycle.py",
            "test_lifecycle.py",
            "tests/cp/test_lifecycle.py",
            "tests/test_lifecycle.py",
        ]
        # The files must not have been opened or mutated.
        assert (tmp_path / "README.md").read_text(encoding="utf-8") == "not read by the classifier\n"
    finally:
        os.chdir(original_cwd)


# ---------------------------------------------------------------------------
# Sanity: the public surface is stable
# ---------------------------------------------------------------------------


def test_public_constants_and_signatures():
    assert CLASSES == (CODE, TEST_ONLY, DOC_ONLY, MIXED)
    assert CODE == "code" and TEST_ONLY == "test_only" and DOC_ONLY == "doc_only" and MIXED == "mixed"
    assert LINK_AUDIT == "test_audit_doc_links_20261029.py"
    assert set(diff_classifier.DOC_CHECKS) == {
        "docs/API_REFERENCE.md",
        "docs/AUTH_MATRIX.md",
        "docs/ENVIRONMENT.md",
        "docs/environment-requirements.json",
        "docs/SCHEMA.md",
        "CHANGELOG.md",
    }
    assert all(isinstance(v, tuple) for v in diff_classifier.DOC_CHECKS.values())
    # select_tests' default is the module mapping itself.
    assert select_tests.__defaults__ == (diff_classifier.DOC_CHECKS,)
    # classify and classify_file take a single positional argument.
    import inspect

    assert list(inspect.signature(classify_file).parameters) == ["path"]
    assert list(inspect.signature(classify).parameters) == ["files"]
    assert list(inspect.signature(select_tests).parameters) == ["files", "doc_checks"]
    assert classify_file.__doc__ and classify.__doc__ and select_tests.__doc__


def test_iterable_types_are_accepted():
    """``Iterable[str]`` in the signatures means sets, tuples and generators
    all work; pin that the classifier does not secretly require a list."""
    assert classify({"README.md", "LICENSE"}) == DOC_ONLY
    assert classify(("hive/cp/lifecycle.py",)) == CODE
    assert select_tests({"hive/cp/lifecycle.py"}) == [
        "hive/cp/test_lifecycle.py",
        "test_lifecycle.py",
        "tests/cp/test_lifecycle.py",
        "tests/test_lifecycle.py",
    ]


def test_typing_annotations_reference_iterable_and_mapping():
    """The module annotates ``files`` as ``Iterable[str]`` and ``doc_checks``
    as ``Mapping[str, tuple[str, ...]]`` — pin the annotation objects so a
    silent narrowing to ``list`` is caught."""
    from collections.abc import Iterable
    from collections.abc import Mapping as _Mapping
    from typing import get_type_hints

    hints = get_type_hints(classify)
    assert hints["files"] == Iterable[str]
    assert hints["return"] is str
    hints_file = get_type_hints(classify_file)
    assert hints_file["path"] is str
    assert hints_file["return"] is str
    hints_select = get_type_hints(select_tests)
    assert hints_select["files"] == Iterable[str]
    assert hints_select["doc_checks"] == _Mapping[str, tuple[str, ...]]
    assert hints_select["return"] == list[str]


if __name__ == "__main__":  # pragma: no cover - allows `python test_...py` smoke runs
    import sys

    sys.exit(pytest.main([__file__, "-v"]))
