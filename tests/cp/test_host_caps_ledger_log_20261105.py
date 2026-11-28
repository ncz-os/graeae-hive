"""An unreadable host_caps ledger is an empty ledger, and it says so (INBOX 28(1)).

``host_caps_ledger`` is fail-soft on purpose: a DB error must never become a
fleet-wide hold. But the placer then sees the same empty map as "nothing is
quarantined", so the error has to be visible in the log.
"""

from __future__ import annotations

import asyncio
import logging

from hive.cp import host_caps, runner


def test_an_unreadable_ledger_is_empty_and_logged(monkeypatch, caplog):
    def boom(conn):
        raise RuntimeError("database is locked")

    monkeypatch.setattr(host_caps, "read_host_caps", boom)
    with caplog.at_level(logging.WARNING, logger="hive.cp.runner"):
        ledger = asyncio.run(runner.host_caps_ledger(None))
    assert ledger == {}
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings, "an unreadable ledger must not be silent"
    assert "host_caps" in warnings[0].getMessage()
    assert "database is locked" in warnings[0].getMessage()
