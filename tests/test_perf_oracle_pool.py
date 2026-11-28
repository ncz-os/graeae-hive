import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from hive.persistence.oracle import OracleHiveRepository


def driver(monkeypatch):
    connections = []
    async def acquire():
        raw = SimpleNamespace(rollback=AsyncMock(), close=AsyncMock(), commit=AsyncMock())
        connections.append(raw)
        await asyncio.sleep(0)
        return raw
    pool = SimpleNamespace(acquire=acquire, close=AsyncMock())
    mod = SimpleNamespace(create_pool_async=Mock(return_value=pool),
                          connect_async=AsyncMock(), POOL_GETMODE_TIMEDWAIT=object())
    monkeypatch.setitem(sys.modules, 'oracledb', mod)
    monkeypatch.setenv('HIVE_ORACLE_POOL', '1')
    monkeypatch.setenv('HIVE_ORACLE_POOL_MAX', '4')
    return mod, pool, connections


def test_pool_shared_concurrent_and_closed(monkeypatch):
    mod, pool, raws = driver(monkeypatch)
    repo = OracleHiveRepository('oracle://u:p@localhost/service')
    async def run():
        async def request():
            async with repo.connection() as tx:
                await tx.commit()
        await asyncio.gather(*(request() for _ in range(12)))
        await repo.close()
        await repo.close()
    asyncio.run(run())
    mod.create_pool_async.assert_called_once_with(
        user='u', password='p', dsn='localhost:1521/service', min=1, max=4, increment=1,
        getmode=mod.POOL_GETMODE_TIMEDWAIT, wait_timeout=5000)
    mod.connect_async.assert_not_called()
    assert len(raws) == 12
    for raw in raws:
        raw.commit.assert_awaited_once()
        raw.rollback.assert_awaited_once()
        raw.close.assert_awaited_once()
    pool.close.assert_awaited_once_with()


@pytest.mark.parametrize('failure', [ValueError, asyncio.CancelledError])
def test_failure_and_cancellation_release(monkeypatch, failure):
    _, _, raws = driver(monkeypatch)
    repo = OracleHiveRepository('oracle://u:p@localhost/service')
    async def run():
        with pytest.raises(failure):
            async with repo.connection():
                raise failure()
        await repo.close()
    asyncio.run(run())
    raws[0].rollback.assert_awaited_once()
    raws[0].close.assert_awaited_once()


def test_rollback_failure_still_releases(monkeypatch):
    _, _, raws = driver(monkeypatch)
    repo = OracleHiveRepository('oracle://u:p@localhost/service')
    async def run():
        with pytest.raises(RuntimeError, match='rollback'):
            async with repo.connection():
                raws[0].rollback.side_effect = RuntimeError('rollback')
        await repo.close()
    asyncio.run(run())
    raws[0].close.assert_awaited_once()


def test_acquire_failure_does_not_open_standalone(monkeypatch):
    mod, pool, _ = driver(monkeypatch)
    pool.acquire = AsyncMock(side_effect=TimeoutError('pool exhausted'))
    repo = OracleHiveRepository('oracle://u:p@localhost/service')
    async def run():
        with pytest.raises(TimeoutError):
            async with repo.connection():
                pytest.fail('must not yield')
        await repo.close()
    asyncio.run(run())
    mod.connect_async.assert_not_called()
    pool.close.assert_awaited_once()


def test_pool_disabled_preserves_standalone(monkeypatch):
    mod, _, _ = driver(monkeypatch)
    monkeypatch.setenv('HIVE_ORACLE_POOL', '0')
    raw = SimpleNamespace(close=AsyncMock())
    mod.connect_async.return_value = raw
    repo = OracleHiveRepository('oracle://u:p@localhost/service')
    async def run():
        async with repo.connection():
            pass
        await repo.close()
    asyncio.run(run())
    mod.create_pool_async.assert_not_called()
    mod.connect_async.assert_awaited_once_with(user='u', password='p', dsn='localhost:1521/service')
    raw.close.assert_awaited_once()
