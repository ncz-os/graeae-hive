"""in-flight verify caps count RUNNING verify children, never stale facts.

Live 2026-11-08: inflight_repo read 35 (mnemos) / 39 (graeae-hive) while only five
verify children existed and none was pending. ``verification_open`` is a fact on
lifecycle rows that can outlive the child; the cap must follow the child's status.
"""
from hive.cp import verify_policy as vp

def _row(**extra):
    row = {"id": "j1", "repo": "graeae-hive", "head_branch": "hv/x", "status": "done"}
    row.update(extra); return row

def test_terminal_children_are_not_inflight():
    rows = [
        _row(id="v1", kind="verify:build:zeroclaw", status="failed", head_sha="a" * 40),
        _row(id="v2", kind="verify:build:zeroclaw", status="done", head_sha="b" * 40),
        _row(id="v3", kind="verify:build:zeroclaw", status="cancelled", head_sha="c" * 40),
    ]
    repo, branch = vp.inflight(rows)
    assert sum(repo.values()) == 0 and sum(branch.values()) == 0

def test_a_claimed_child_counts_once_per_head():
    rows = [
        _row(id="v1", kind="verify:build:zeroclaw", status="claimed", head_sha="a" * 40),
        _row(id="v2", kind="verify:build:zeroclaw", status="queued", head_sha="a" * 40),
    ]
    repo, _ = vp.inflight(rows)
    assert repo["graeae-hive"] == 1

def test_a_queued_verify_build_counts():
    rows = [_row(id="v1", kind="build:zeroclaw", description="verification of abc [verify]", status="queued", head_sha="a" * 40)]
    repo, _ = vp.inflight(rows)
    assert repo["graeae-hive"] == 1

def test_stale_verification_open_facts_are_ignored():
    rows = [_row(id="p1", kind="build:zeroclaw", status="done", verification_open=True)]
    repo, _ = vp.inflight(rows)
    assert sum(repo.values()) == 0
