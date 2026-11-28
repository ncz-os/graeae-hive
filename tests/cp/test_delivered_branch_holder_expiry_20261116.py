from __future__ import annotations

from hive.cp import branch_items

NOW = 1_800_000_000.0
HOUR = 3600.0


def _row(job_id: str, state: str, age: float, **extra):
    return {
        "job_id": job_id,
        "kind": "build:python",
        "repo": "graeae-hive",
        "head_branch": "hv/task",
        "state": state,
        "entered_at": NOW - age,
        **extra,
    }


def test_old_stalled_delivered_holder_expires_and_explains_progress(monkeypatch):
    monkeypatch.setenv(branch_items.DELIVERED_MAX_AGE_ENV, str(6 * HOUR))
    rows = [_row("older", "merge_ready", 8 * HOUR), _row("stalled", "review_changes_requested", 7 * HOUR)]
    assert "older" not in branch_items.holders(rows, now=NOW)
    assert branch_items.expired_delivered_holders(rows, now=NOW) == {"older": "stalled"}


def test_younger_delivered_holder_still_holds(monkeypatch):
    monkeypatch.setenv(branch_items.DELIVERED_MAX_AGE_ENV, str(6 * HOUR))
    rows = [_row("older", "merge_ready", 8 * HOUR), _row("newer", "review_changes_requested", 5 * HOUR)]
    assert branch_items.holders(rows, now=NOW)["older"].job_id == "newer"


def test_progressing_delivered_holder_never_expires(monkeypatch):
    monkeypatch.setenv(branch_items.DELIVERED_MAX_AGE_ENV, str(6 * HOUR))
    rows = [
        _row("older", "merge_ready", 8 * HOUR),
        _row("newer", "review_changes_requested", 7 * HOUR),
        {"job_id": "fix-child", "parent_job_id": "newer", "state": "authoring"},
    ]
    assert branch_items.holders(rows, now=NOW)["older"].job_id == "newer"


def test_zero_limit_preserves_unbounded_delivered_holding(monkeypatch):
    monkeypatch.setenv(branch_items.DELIVERED_MAX_AGE_ENV, "0")
    rows = [_row("older", "merge_ready", 100 * HOUR), _row("newer", "review_changes_requested", 99 * HOUR)]
    assert branch_items.holders(rows, now=NOW)["older"].job_id == "newer"


def test_undated_delivered_holder_keeps_holding_and_is_listed(monkeypatch):
    monkeypatch.setenv(branch_items.DELIVERED_MAX_AGE_ENV, str(HOUR))
    rows = [_row("older", "merge_ready", 5 * HOUR), _row("undated", "review_changes_requested", 0)]
    rows[1].pop("entered_at")
    rows[1]["job_id"] = "legacy-undated-id"
    assert branch_items.holders(rows, now=NOW)["older"].job_id == "legacy-undated-id"
    assert branch_items.undated_delivered_holders(rows) == ["legacy-undated-id"]
