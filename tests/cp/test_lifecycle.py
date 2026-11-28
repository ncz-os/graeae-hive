"""Lifecycle backfill contract tests."""

import json

import pytest

from hive.cp.lifecycle import (
    LIFECYCLE_STATES,
    REVIEW_STATES,
    STATUS_STATES,
    backfill_report,
    create_schema,
    database_backfill_report,
    derive_lifecycle_state,
)


@pytest.mark.parametrize(
    ("status", "review_state", "expected"),
    [
        (status, review_state, derive_lifecycle_state(status, review_state))
        for status in STATUS_STATES
        for review_state in REVIEW_STATES
    ],
)
def test_every_status_and_review_state_pair_maps_to_a_lifecycle_state(status, review_state, expected):
    assert expected in LIFECYCLE_STATES


def test_backfill_report_counts_per_state_without_mutating_rows():
    rows = [
        {"id": "a", "status": "queued", "result": None},
        {"id": "b", "status": "needs-review", "result": json.dumps({"review_state": {"state": "awaiting_review"}})},
    ]
    report = backfill_report(rows)
    assert report["dry_run"] is True
    assert report["total"] == 2
    assert report["counts_by_state"]["queued"] == 1
    assert report["counts_by_state"]["awaiting_review"] == 1
    assert all("lifecycle_state" not in row for row in rows)


def test_schema_creates_lifecycle_and_decisions_tables():
    import sqlite3

    connection = sqlite3.connect(":memory:")
    create_schema(connection)
    tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"lifecycle", "decisions"} <= tables


def test_database_report_reads_jobs_without_creating_lifecycle_rows():
    import sqlite3

    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE jobs (id TEXT, status TEXT, result TEXT)")
    connection.execute("INSERT INTO jobs VALUES ('x', 'queued', NULL)")
    report = database_backfill_report(connection)
    assert report["dry_run"] is True
    assert report["counts_by_state"] == {"queued": 1}
    assert connection.execute("SELECT count(*) FROM sqlite_master WHERE name='lifecycle'").fetchone()[0] == 0


#: The status vocabularies the bus actually writes. ``dead-letter`` is spelled
#: with a hyphen everywhere outside hive/cp (retention.DEAD_STATUSES, the
#: doctor's dead-letter classification, the job-lifecycle doc pins), so the
#: control plane must accept that exact string: a rename here would make
#: derive_lifecycle_state fall through to "open" for every dead-lettered job.
BUS_STATUSES = (
    "queued",
    "claimed",
    "running",
    "needs-review",
    "done",
    "failed",
    "failed_completion",
    "cancelled",
    "dead-letter",
)


@pytest.mark.parametrize("status", BUS_STATUSES)
def test_every_bus_status_is_a_known_status_state(status):
    assert status in STATUS_STATES


def test_dead_letter_is_hyphenated_like_the_rest_of_the_bus():
    assert "dead-letter" in STATUS_STATES
    assert "dead_letter" not in STATUS_STATES


@pytest.mark.parametrize("review_state", [None, "awaiting_review", "approved_mergeable"])
def test_dead_letter_derives_closed(review_state):
    assert derive_lifecycle_state("dead-letter", review_state) == "closed"
