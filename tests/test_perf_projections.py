import asyncio
import sqlite3
from contextlib import asynccontextmanager
from unittest.mock import patch

from hive.persistence.sqlite import SqliteHiveRepository
from hive.persistence.oracle import BackendCursor, _translate_sql
from hive.bus.routers import work_items


def test_result_is_not_selected_or_decoded_when_omitted():
    class Tx:
        def __init__(self):
            self.sql = []
        def execute(self, sql, args):
            self.sql.append((sql, args))
            row = [None] * 35
            row[0] = 'j'
            # A DB returns NULL for the projection, but malformed JSON for the
            # original column. This fails if the old fetch-and-discard returns.
            row[10] = None if 'NULL AS result' in sql else '{broken'
            return BackendCursor(rows=[(7,)] if 'COUNT(*)' in sql else [tuple(row)])
    async def run():
        tx = Tx()
        total, jobs = await SqliteHiveRepository(':memory:').list_jobs(
            tx, include_result=False, status='done', reason_prefix='dead_letter:', limit=3)
        assert total == 7 and jobs[0]['id'] == 'j'
        assert 'result' not in jobs[0]
        query, args = tx.sql[1]
        assert 'NULL AS result' in query
        assert 'ORDER BY COALESCE(ended_at, started_at) DESC LIMIT ?' in query
        assert args == ['done'] + ['dead\\_letter:%'] * 5 + [3]
        assert query.count("LIKE ? ESCAPE '\\'") == 5
        for field in ('last_decline_reason', 'last_release_reason', 'failure_reason', 'error', 'note'):
            assert f"JSON_VALUE(result,'$.{field}')" in query
        translated, binds = _translate_sql(query, args)
        assert 'NULL AS result' in translated and 'hive_jobs' in translated
        assert 'FETCH FIRST' in translated and tuple(args) == binds
        assert 'result' in tx.sql[0][0]  # reason predicate still uses real result
    asyncio.run(run())


def test_sqlite_projection_body_matches_full_listing(tmp_path, monkeypatch):
    # Real SQLite SQL via the repository's supported adapter; no thread wakeup
    # dependency in restricted execution environments.
    from hive.persistence import sqlite as module, _sqlite_async
    monkeypatch.setattr(module, 'aiosqlite', _sqlite_async)
    async def run():
        repo = SqliteHiveRepository(str(tmp_path/'jobs.db'))
        await repo.init()
        async with repo.connection() as tx:
            await tx.execute("INSERT INTO jobs (id, submitter_urn, kind, description, status, started_at, result) "
                             "VALUES (?, ?, ?, ?, ?, ?, ?)",
                             ('j', 'u', 'build', 'desc', 'done', 10, '{"large":"payload"}'))
            await tx.commit()
            full_total, full = await repo.list_jobs(tx, include_result=True)
            slim_total, slim = await repo.list_jobs(tx, include_result=False)
            assert full[0].pop('result') == {'large': 'payload'}
            assert full_total == slim_total == 1
            assert full == slim
        await repo.close()
    asyncio.run(run())


def test_states_reads_only_required_columns_and_preserves_contract():
    conn = sqlite3.connect(':memory:')
    conn.execute('CREATE TABLE lifecycle(job_id TEXT, state TEXT, entered_at, inputs_json TEXT)')
    conn.executemany('INSERT INTO lifecycle VALUES (?, ?, ?, ?)', [
        ('a', 'merged', 12.5, '{invalid'), ('b', 'checking', 'bad', 'x'*100000)])
    queries = []
    conn.set_trace_callback(queries.append)
    class AsyncConn:
        async def execute(self, sql):
            return conn.execute(sql)
    @asynccontextmanager
    async def connection():
        yield AsyncConn()
    async def run():
        with patch.object(work_items, 'cp_connection', connection), patch.object(work_items, '_store_unavailable', return_value=False):
            assert await work_items._states() == ({'a': 'merged', 'b': 'checking'}, {'a': 12.5}, True)
            assert queries == ['SELECT job_id, state, entered_at FROM lifecycle']
            conn.execute('DROP TABLE lifecycle')
            assert await work_items._states() == ({}, {}, False)
            conn.execute('CREATE TABLE lifecycle(job_id TEXT, state TEXT, entered_at)')
            assert await work_items._states() == ({}, {}, True)
    try:
        asyncio.run(run())
    finally:
        conn.close()


def test_states_unavailable_does_not_open_database():
    with patch.object(work_items, '_store_unavailable', return_value=True), patch.object(work_items, 'cp_connection', side_effect=AssertionError('opened')):
        assert asyncio.run(work_items._states()) == ({}, {}, False)
