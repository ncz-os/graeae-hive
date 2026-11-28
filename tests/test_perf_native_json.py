import asyncio
import datetime
import json
from decimal import Decimal
from unittest.mock import patch

import pytest
from hive.persistence.oracle import BackendCursor
from hive.persistence.sqlite import SqliteHiveRepository, _job_json


@pytest.mark.parametrize('value', [{}, [], {'nested': [1, True, None, 'hello', {'x': 3.5}]}, [1, 2]])
def test_native_fast_path_has_no_codec(value):
    async def run():
        cur = BackendCursor(rows=[(value,)])
        cur.preserve_json()
        with patch('hive.persistence.oracle._json.dumps', side_effect=AssertionError('encoded')):
            row = await cur.fetchone()
            assert _job_json(row[0]) is value
    asyncio.run(run())


@pytest.mark.parametrize('value', [
    {'d': Decimal('1.25'), 'whole': Decimal('2'), 'time': datetime.datetime(2026, 1, 1)},
    {'bytes': b'hello', 'uuid': b'0123456789abcdef'},
    {1: 'integer key', 'tuple': (1, 2)}, {'wide': 2**80},
])
def test_special_values_keep_legacy_normalization(value):
    async def run():
        legacy = await BackendCursor._normalize_row((value,))
        cur = BackendCursor(rows=[(value,)])
        cur.preserve_json()
        actual = await cur.fetchone()
        assert actual == legacy
        assert _job_json(actual[0]) == json.loads(legacy[0])
    asyncio.run(run())


def test_legacy_cursor_and_lobs_unchanged():
    class Lob:
        async def read(self):
            return '{"lob":true}'
    async def run():
        cur = BackendCursor(rows=[({}, Lob()), ([], None)])
        assert await cur.fetchall() == [('{}', '{"lob":true}'), ('[]', None)]
        assert await cur.fetchone() is None
    asyncio.run(run())


def test_job_listing_native_and_text_bodies_identical():
    fields = [None] * 35
    fields[0:7] = ['j', 'u', None, 'build', 'description', 5, 'done']
    values = {10: {'tail': 'x'*10000}, 12: [], 13: {}, 14: ['pythia'],
              29: [], 30: ['model'], 31: [], 34: {}}
    for idx, value in values.items():
        fields[idx] = value
    class Tx:
        def __init__(self, native):
            self.native = native
        def execute(self, sql, args):
            row = list(fields)
            if not self.native:
                for idx, value in values.items():
                    row[idx] = json.dumps(value)
            return BackendCursor(rows=[(1,)] if 'COUNT(*)' in sql else [tuple(row)])
    async def run():
        repo = SqliteHiveRepository(':memory:')
        native = await repo.list_jobs(Tx(True))
        text = await repo.list_jobs(Tx(False))
        assert native == text
        assert native[0] == 1
        for name, idx in [('result', 10), ('required_capabilities', 12), ('eligible_kinds', 13),
                          ('eligible_hosts', 14), ('preferred_providers', 29),
                          ('preferred_models', 30), ('depends_on', 31), ('mnemos_refs', 34)]:
            assert native[1][0][name] == values[idx]
    asyncio.run(run())
