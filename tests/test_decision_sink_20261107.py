"""Characterisation: the sqlite decision sink (FB966)."""

from __future__ import annotations

import inspect
import json
import sqlite3
from collections.abc import Iterator

import pytest

from hive.cp.forge_gitlab import sqlite_decision_sink
from hive.cp.forge_ports import Decision

# Mirrors the ``decisions`` table of hive.cp.lifecycle.
DDL = """
CREATE TABLE decisions (
  id TEXT PRIMARY KEY,
  job_id TEXT,
  loop TEXT,
  rule TEXT,
  action TEXT,
  tier TEXT,
  mode TEXT,
  inputs_json TEXT,
  outcome_json TEXT,
  created_at REAL
)
"""

COLUMNS = "id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at"


@pytest.fixture()
def connection() -> Iterator[sqlite3.Connection]:
    conn = sqlite3.connect(":memory:")
    conn.executescript(DDL)
    try:
        yield conn
    finally:
        conn.close()


def make(**overrides) -> Decision:
    fields = {
        "id": "d1",
        "job_id": "job-1",
        "loop": "merge_train",
        "rule": "push_candidate",
        "action": "push_gitlab",
        "tier": "auto",
        "mode": "dry_run",
        "inputs": {"branch": "feat", "project": "hive"},
        "outcome": {"status": "pushed"},
        "created_at": 1700000000.5,
    }
    fields.update(overrides)
    return Decision(**fields)


def rows(conn: sqlite3.Connection) -> list[tuple]:
    return conn.execute(f"SELECT {COLUMNS} FROM decisions").fetchall()


def test_one_row_per_decision(connection):
    sink = sqlite_decision_sink(connection)
    assert sink(make()) is None
    stored = rows(connection)
    assert len(stored) == 1
    assert stored[0] == (
        "d1",
        "job-1",
        "merge_train",
        "push_candidate",
        "push_gitlab",
        "auto",
        "dry_run",
        json.dumps({"branch": "feat", "project": "hive"}, sort_keys=True),
        json.dumps({"status": "pushed"}, sort_keys=True),
        1700000000.5,
    )


def test_json_is_stored_with_sorted_keys(connection):
    sink = sqlite_decision_sink(connection)
    sink(make(inputs={"b": 2, "a": 1}, outcome={"z": [1, 2], "y": None}))
    stored = rows(connection)[0]
    assert stored[7] == '{"a": 1, "b": 2}'
    assert stored[8] == '{"y": null, "z": [1, 2]}'


def test_a_missing_job_id_is_stored_as_null(connection):
    sink = sqlite_decision_sink(connection)
    sink(make(job_id=None))
    assert rows(connection)[0][1] is None


def test_two_decisions_mean_two_rows(connection):
    sink = sqlite_decision_sink(connection)
    sink(make(id="d1"))
    sink(make(id="d2", rule="merge_candidate", action="merge_gitlab"))
    stored = rows(connection)
    assert [row[0] for row in stored] == ["d1", "d2"]


def test_a_duplicate_id_is_not_an_upsert(connection):
    sink = sqlite_decision_sink(connection)
    sink(make(outcome={"status": "pushed"}))
    with pytest.raises(sqlite3.IntegrityError):
        sink(make(outcome={"status": "merged"}))
    stored = rows(connection)
    assert len(stored) == 1
    assert stored[0][8] == json.dumps({"status": "pushed"}, sort_keys=True)
    sink(make(id="d2"))
    assert len(rows(connection)) == 2


def test_the_sink_does_not_close_the_connection(connection):
    sink = sqlite_decision_sink(connection)
    sink(make())
    assert connection.execute("SELECT 1").fetchone() == (1,)


def test_the_sink_commits(connection):
    sink = sqlite_decision_sink(connection)
    sink(make())
    assert connection.in_transaction is False


def test_the_sink_commits_the_callers_open_work(tmp_path):
    path = str(tmp_path / "decisions.db")
    first = sqlite3.connect(path)
    first.executescript(DDL + ";\nCREATE TABLE marker (n INTEGER);")
    first.commit()
    first.execute("INSERT INTO marker (n) VALUES (1)")
    assert first.in_transaction is True
    sqlite_decision_sink(first)(make())
    second = sqlite3.connect(path)
    try:
        assert second.execute("SELECT n FROM marker").fetchall() == [(1,)]
        assert len(second.execute("SELECT id FROM decisions").fetchall()) == 1
    finally:
        second.close()
        first.close()


def test_a_missing_schema_raises():
    bare = sqlite3.connect(":memory:")
    try:
        with pytest.raises(sqlite3.OperationalError, match="no such table: decisions"):
            sqlite_decision_sink(bare)(make())
    finally:
        bare.close()


def test_unserialisable_inputs_are_refused_before_the_insert(connection):
    sink = sqlite_decision_sink(connection)
    with pytest.raises(TypeError):
        sink(make(inputs={"bad": object()}))
    assert rows(connection) == []


def test_the_sink_snapshots_the_mappings_at_call_time(connection):
    decision = make(inputs={"branch": "feat"})
    sink = sqlite_decision_sink(connection)
    sink(decision)
    decision.inputs["branch"] = "changed"
    assert rows(connection)[0][7] == '{"branch": "feat"}'


def test_created_at_is_stored_with_real_affinity(connection):
    sink = sqlite_decision_sink(connection)
    sink(make(created_at=1700000000))
    stored = rows(connection)[0][9]
    assert stored == 1700000000
    assert isinstance(stored, float)


def test_the_sink_is_a_plain_sync_callable():
    sink = sqlite_decision_sink(sqlite3.connect(":memory:"))
    assert callable(sink)
    assert not inspect.iscoroutinefunction(sink)
