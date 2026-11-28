"""Why the ``bus_retention`` loop reads ``off`` on the bus (DOCTOR-RETIREMENT row 19, 2026-11-11).

The port is complete (``tests/cp/test_bus_retention_20261111.py``): decide in
``runner.DECIDERS``, handler registered, inert until allow-listed. It is ``off``
live because the runner creates every loop's ``loop_control`` row OFF with a
budget of 0 the first time it looks at it, and nobody has set this one. Enabling
it is a ``loop_control`` write (``dry_run`` with a budget, then ``live``) plus
``HIVE_CP_LIVE_ACTIONS_BUS_RETENTION=purge_terminal_rows`` and a writable
``HIVE_RETENTION_DIR`` for the snapshot. This pins the default.
"""

from __future__ import annotations

import asyncio

from hive.cp import bus_retention, loops, runner


class _Cursor:
    def __init__(self, row):
        self.row = row

    async def fetchone(self):
        return self.row


class _Db:
    """Records the SQL the tick runs; answers the row the INSERT created."""

    def __init__(self):
        self.sql: list[tuple[str, tuple]] = []

    async def execute(self, sql, params=()):
        self.sql.append((" ".join(sql.split()), tuple(params)))
        if sql.lstrip().startswith("SELECT"):
            return _Cursor(("off", 0, 0, None))
        return _Cursor(None)


def test_a_new_loop_row_is_created_off_with_no_budget():
    db = _Db()
    mode, budget, used, _window = asyncio.run(loops._begin_tick(db, bus_retention.LOOP, 1_794_433_000.0))
    assert (mode, budget, used) == ("off", 0, 0)
    insert = next(sql for sql, _p in db.sql if sql.startswith("INSERT INTO loop_control"))
    assert "VALUES (?, 'off', 0, 0" in insert and "ON CONFLICT(loop) DO NOTHING" in insert


def test_the_loop_is_wired_but_decides_nothing_while_off(monkeypatch):
    assert bus_retention.LOOP in loops.KNOWN_LOOPS
    assert runner.DECIDERS[bus_retention.LOOP] is bus_retention.decide
    # the env can only restrict further: ``off`` plans nothing even with a reader
    monkeypatch.setenv(bus_retention.MODE_ENV, "off")
    assert bus_retention.forced_mode() == "off"
