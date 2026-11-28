import asyncio
import sqlite3
import time

import pytest

from hive.cp import board_view, live_mergetrain, merge_train, runner, store


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("[]", True),
        ('["test_a"]', False),
        ("null", None),
        ("false", None),
        ("0", None),
        ("{}", None),
        ("", None),
        ("not json", None),
        ("[{}]", None),
        ('["  "]', None),
    ],
)
def test_cache_readers_agree_on_evidence(tmp_path, monkeypatch, raw, expected):
    db = tmp_path / "cache.db"
    now = time.time()
    monkeypatch.setattr(store, "cp_db_path", lambda: db)
    with sqlite3.connect(db) as conn:
        cache = merge_train.SqliteBaseSuiteCache(conn)
        conn.execute("INSERT INTO base_suite_cache VALUES (?,?,?,?)", ("repo", "tip", raw, now))
        conn.commit()
        cached = cache.get("repo", "tip")
    assert cached == {True: frozenset(), False: frozenset({"test_a"}), None: None}[expected]
    assert live_mergetrain.SshMergePort().suite_green("repo", "tip") is expected

    async def read():
        async with runner.sqlite_connection(str(db)) as conn:
            inherited = await runner._fresh_cache_row(conn, "repo", "tip", now=now)
            facts = await board_view.read_lane_facts(conn, now=now, target_tips={"repo": "tip"})
            return inherited, facts["repo"]["base_suite"]["result"]

    inherited, display = asyncio.run(read())
    assert (inherited is not None) == (expected is True)
    assert display == {True: "green", False: "red", None: "unknown"}[expected]


@pytest.mark.parametrize("recorded", ["unparseable", "nan", "inf", 20000000000])
def test_invalid_measurement_time_cannot_authorize_or_propagate_green(tmp_path, monkeypatch, recorded):
    db = tmp_path / "cache.db"
    monkeypatch.setattr(store, "cp_db_path", lambda: db)
    with sqlite3.connect(db) as conn:
        merge_train.create_schema(conn)
        conn.execute("INSERT INTO base_suite_cache VALUES (?,?,?,?)", ("repo", "tip", "[]", recorded))

    async def inherited():
        async with runner.sqlite_connection(str(db)) as conn:
            return await runner._fresh_cache_row(conn, "repo", "tip", now=time.time())

    assert live_mergetrain.SshMergePort().suite_green("repo", "tip") is None
    assert asyncio.run(inherited()) is None
