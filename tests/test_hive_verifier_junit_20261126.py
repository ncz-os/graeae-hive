from __future__ import annotations

from pathlib import Path

from hive.workers import hive_verifier


def test_junit_parser_accepts_a_report(tmp_path: Path) -> None:
    report = tmp_path / "report.xml"
    report.write_text(
        '<testsuite tests="1" failures="0"><testcase name="ok"/></testsuite>',
        encoding="utf-8",
    )

    root = hive_verifier._junit_root(report)

    assert root is not None
    assert hive_verifier.junit_counts(root) == (1, 0)


def test_junit_parser_rejects_declarations(tmp_path: Path) -> None:
    report = tmp_path / "report.xml"
    report.write_text(
        '<!DOCTYPE testsuite [<!ENTITY sample "value">]>'
        '<testsuite tests="1" failures="0"><testcase name="&sample;"/></testsuite>',
        encoding="utf-8",
    )

    assert hive_verifier._junit_root(report) is None
