"""Diff classifier: path-pattern classes and the reduced check selection."""

from __future__ import annotations

from hypothesis import given
from hypothesis import strategies as st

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

# Fifty hand-labelled diffs: (touched files, label). The labels were written
# from the file lists before the classifier ran on them; the test below asks
# for 95% agreement, so a few deliberately awkward cases are included.
LABELLED_DIFFS: list[tuple[list[str], str]] = [
    (["docs/API_REFERENCE.md"], DOC_ONLY),
    (["README.md"], DOC_ONLY),
    (["docs/control-plane/ARCHITECTURE.md", "docs/control-plane/RISKS.md"], DOC_ONLY),
    (["CHANGELOG.md", "docs/ENVIRONMENT.md"], DOC_ONLY),
    (["docs/environment-requirements.json"], DOC_ONLY),
    (["LICENSE"], DOC_ONLY),
    (["docs/sop/hive-adapters.md", "docs/sop/README.md"], DOC_ONLY),
    (["docs/control-plane/prototype/merge_train.py.txt"], DOC_ONLY),
    (["PLAN-FB124.md"], DOC_ONLY),
    (["docs/SCHEMA.md", "docs/AUTH_MATRIX.md", "docs/API_REFERENCE.md"], DOC_ONLY),
    (["notes.rst"], DOC_ONLY),
    (["docs/images/lanes.svg"], DOC_ONLY),
    (["tests/cp/test_lifecycle.py"], TEST_ONLY),
    (["test_doctor_chaos.py"], TEST_ONLY),
    (["tests/conftest.py", "tests/cp/test_lifecycle.py"], TEST_ONLY),
    (["tests/fixtures/test_fleet_env.json"], TEST_ONLY),
    (["test_api_contract_20261029.py", "test_auth_matrix_20261031.py"], TEST_ONLY),
    (["tests/persistence_contract/test_backend.py"], TEST_ONLY),
    (["hive/cp/lifecycle_test.py"], TEST_ONLY),
    (["conftest.py"], TEST_ONLY),
    (["tests/cp/fakes.py"], TEST_ONLY),
    (["test_queue_logic.py", "tests/test_worker_build_busy.py"], TEST_ONLY),
    (["hive/cp/lifecycle.py"], CODE),
    (["hive/bus/app.py", "hive/bus/routers/jobs.py"], CODE),
    (["deploy/hive_worker.py"], CODE),
    (["pyproject.toml"], CODE),
    (["scripts/check_env.py"], CODE),
    (["hive/cp/__init__.py"], CODE),
    (["static/dashboard.js", "dashboard.html"], CODE),
    (["migrations/0007_lifecycle.sql"], CODE),
    (["hive-auto-restore.service", "hive-auto-restore.timer"], CODE),
    (["agent_bus.py", "queue_logic.py", "retry_policy.py"], CODE),
    (["hive/workers/merge_train.py"], CODE),
    (["Makefile"], CODE),
    (["hive/persistence/sqlite.py", "hive/persistence/dialect.py"], CODE),
    (["hive/cp/merge_train.py", "tests/cp/test_merge_train.py"], MIXED),
    (["hive/cp/diff_classifier.py", "docs/API_REFERENCE.md"], MIXED),
    (["README.md", "test_readme_links.py"], MIXED),
    (["hive/bus/app.py", "docs/API_REFERENCE.md", "test_api_contract_20261029.py"], MIXED),
    (["docs/ENVIRONMENT.md", "docs/environment-requirements.json", "hive/cp/merge_train.py"], MIXED),
    (["scripts/gen_schema_doc.py", "docs/SCHEMA.md"], MIXED),
    (["tests/cp/test_lifecycle.py", "CHANGELOG.md"], MIXED),
    (["hive/cp/lifecycle.py", "tests/cp/test_lifecycle.py", "docs/control-plane/MIGRATION.md"], MIXED),
    (["deploy/hive_worker.py", "deploy/README.md"], MIXED),
    (["pyproject.toml", "README.md"], MIXED),
    # awkward cases: a reviewer may read these differently from the patterns
    (["docs/conf.py"], DOC_ONLY),
    (["tests/fixtures/sample_repo/hive/core.py"], TEST_ONLY),
    (["scripts/test_render_control_env.py"], TEST_ONLY),
    (["hive/workers/testing_utils.py"], CODE),
    ([], CODE),
]


def test_fixture_has_fifty_labelled_diffs_covering_every_class():
    assert len(LABELLED_DIFFS) == 50
    assert {label for _, label in LABELLED_DIFFS} == set(CLASSES)


def test_classifier_agrees_with_hand_labels_on_at_least_95_percent():
    disagreements = [(files, label, classify(files)) for files, label in LABELLED_DIFFS if classify(files) != label]
    agreement = 1 - len(disagreements) / len(LABELLED_DIFFS)
    assert agreement >= 0.95, disagreements


def test_doc_only_test_only_and_code_are_exact_on_the_unambiguous_cases():
    assert classify(["docs/API_REFERENCE.md", "README.md"]) == DOC_ONLY
    assert classify(["tests/cp/test_lifecycle.py", "test_doctor_chaos.py"]) == TEST_ONLY
    assert classify(["hive/cp/lifecycle.py"]) == CODE
    assert classify(["hive/cp/lifecycle.py", "README.md"]) == MIXED
    assert classify(["tests/cp/test_lifecycle.py", "README.md"]) == MIXED


def test_classify_file_patterns():
    assert classify_file("tests/anything/at_all.json") == "test"
    assert classify_file("test_x.py") == "test"
    assert classify_file("pkg/x_test.py") == "test"
    assert classify_file("conftest.py") == "test"
    assert classify_file("docs/x.py") == "doc"
    assert classify_file("CHANGELOG.md") == "doc"
    assert classify_file("./hive/cp/x.py") == "code"
    assert classify_file("hive\\cp\\x.py") == "code"
    assert classify_file("test_data.csv") == "code"


def test_select_tests_for_test_only_diff_is_the_touched_tests():
    files = ["tests/cp/test_lifecycle.py", "test_doctor_chaos.py", "tests/conftest.py", "tests/fixtures/x.json"]
    assert select_tests(files) == ["test_doctor_chaos.py", "tests/cp/test_lifecycle.py"]


def test_select_tests_for_doc_only_diff_is_the_registered_doc_checks():
    assert select_tests(["docs/API_REFERENCE.md"]) == ["test_api_contract_20261029.py", LINK_AUDIT]
    assert select_tests(["docs/ENVIRONMENT.md", "docs/environment-requirements.json"]) == [
        LINK_AUDIT,
        "test_check_env_20261029.py",
    ]
    assert select_tests(["docs/SCHEMA.md", "CHANGELOG.md"]) == [
        LINK_AUDIT,
        "test_changelog_20261029.py",
        "test_schema_ddl_20261031.py",
    ]
    assert select_tests(["docs/notes.txt"]) == []


def test_select_tests_for_code_files_is_the_conventional_siblings():
    assert select_tests(["hive/cp/lifecycle.py"]) == [
        "hive/cp/test_lifecycle.py",
        "test_lifecycle.py",
        "tests/cp/test_lifecycle.py",
        "tests/test_lifecycle.py",
    ]
    assert select_tests(["hive/cp/__init__.py", "Makefile"]) == []


paths = st.lists(
    st.from_regex(r"\A(docs/|tests/|hive/)?[a-z_]{1,8}(/[a-z_]{1,8}){0,2}(\.py|\.md|\.json|_test\.py)?\Z"),
    max_size=6,
)


@given(paths)
def test_classify_is_total_deterministic_and_order_independent(files):
    first = classify(files)
    assert first in CLASSES
    assert classify(list(reversed(files))) == first
    assert classify(files) == first
    assert select_tests(files) == sorted(set(select_tests(files)))


@given(paths.filter(bool))
def test_single_category_diffs_never_classify_as_mixed(files):
    categories = {classify_file(f) for f in files}
    result = classify(files)
    if len(categories) == 1:
        assert result != MIXED
    else:
        assert result == MIXED
