"""Complexity tags select reviewer roles (operator 2026-11-08 21:00Z)."""

from __future__ import annotations

from hive.cp import complexity as cx


def test_docs_tests_and_config_are_light():
    assert cx.classify_diff({"files": ["docs/runbook.md", "tests/test_x.py", "config/app.toml"]}) == cx.LIGHT


def test_an_auth_change_is_critical_even_when_small():
    assert cx.classify_diff({"files": ["hive/auth.py"], "diff_lines": 3}) == cx.CRITICAL


def test_a_large_or_wide_diff_is_heavy():
    assert cx.classify_diff({"files": ["hive/a.py"], "diff_lines": 500}) == cx.HEAVY
    assert cx.classify_diff({"files": [f"hive/m{i}.py" for i in range(12)]}) == cx.HEAVY


def test_code_is_standard_and_missing_facts_do_not_invent_light():
    assert cx.classify_diff({"files": ["hive/cp/runner.py"], "diff_lines": 40}) == cx.STANDARD
    assert cx.classify_diff({}) == cx.STANDARD


def test_the_tag_is_never_downgraded():
    assert cx.effective_tag("heavy", "light") == cx.HEAVY
    assert cx.effective_tag("light", "critical") == cx.CRITICAL
    assert cx.effective_tag(None, None) == cx.STANDARD


def test_light_work_uses_the_light_role_first_and_critical_needs_two():
    assert cx.review_roles("light")[0] == "reviewer.light-api"
    assert cx.review_roles("critical")[0] == "reviewer.strong-api"
    assert cx.critical_pair(cx.review_roles("critical")) is True


def test_author_does_not_match_the_auth_marker():
    assert cx.classify_diff({"files": ["hive/cp/author.py"], "diff_lines": 10}) == cx.STANDARD
    assert cx.classify_diff({"files": ["hive/authentication.py"], "diff_lines": 10}) == cx.CRITICAL
