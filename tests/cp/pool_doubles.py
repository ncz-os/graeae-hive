"""Test doubles for the pool manager's collaborators.

Two other control-plane pieces are built in parallel by other work items:
the loop runner (``hive/cp/loops.py``, rank 4) and the ``host_caps`` table
(``hive/cp/host_caps.py``, rank 11). The pool manager only needs their
contracts, so these doubles stand in for them under ``tests/cp/`` and are
never imported by ``hive/``.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from hive.cp.pool import Decision, HostLoad, HostRecord, PoolManager


class FakeHostCapsTable:
    """In-memory ``host_caps`` rows keyed by host name.

    Rows carry what the real table will carry (watcher specs joined with the
    per-host capability file plus live load and a heartbeat age); ``records``
    turns them into the ``HostRecord`` inputs the pool manager consumes.
    """

    def __init__(self, rows: Iterable[dict[str, Any]] = ()):
        self.rows: dict[str, dict[str, Any]] = {}
        for row in rows:
            self.upsert(row)
        self.state_writes: list[tuple[str, str]] = []

    def upsert(self, row: dict[str, Any]) -> None:
        self.rows[row["host"]] = dict(row)

    def heartbeat(self, host: str, at: float, **load: Any) -> None:
        row = self.rows[host]
        row["last_heartbeat"] = at
        row.setdefault("load", {}).update(load)

    def set_state(self, host: str, state: str) -> None:
        self.rows[host]["state"] = state
        self.state_writes.append((host, state))

    def records(self) -> list[HostRecord]:
        out = []
        for row in self.rows.values():
            load = row.get("load") or {}
            out.append(
                HostRecord(
                    host=row["host"],
                    cpu_cores=int(row.get("cpu_cores", 1)),
                    ram_gb=float(row.get("ram_gb", 1.0)),
                    classes=tuple(row.get("classes", ("general",))),
                    gpus=int(row.get("gpus", 0)),
                    temporary=bool(row.get("temporary", False)),
                    drain_at=row.get("drain_at"),
                    last_heartbeat=float(row.get("last_heartbeat", 0.0)),
                    load=HostLoad(
                        load_1min=float(load.get("load_1min", 0.0)),
                        ram_used_pct=float(load.get("ram_used_pct", 0.0)),
                        disk_pct=float(load.get("disk_pct", 0.0)),
                        build_busy=str(load.get("build_busy", "")),
                    ),
                )
            )
        return out


class FakeLoopRunner:
    """Minimal stand-in for the control-plane loop runner contract.

    It owns the loop's mode (``off`` / ``dry_run`` / ``live``), calls the
    loop's ``act`` once per tick, enforces the actions-per-hour budget and
    collects every returned decision the way the real runner writes them to
    the ``decisions`` table.
    """

    def __init__(self, loop: PoolManager, mode: str = "off", budget_per_hour: int = 1000):
        self.loop = loop
        self.loop.mode = mode
        self.budget_per_hour = budget_per_hour
        self.decisions: list[Decision] = []
        self.ticks = 0
        self.heartbeat_at: float | None = None

    @property
    def mode(self) -> str:
        return self.loop.mode

    def set_mode(self, mode: str) -> None:
        self.loop.mode = mode

    def tick(self, now: float, **inputs: Any) -> list[Decision]:
        self.ticks += 1
        self.heartbeat_at = now
        if self.loop.mode == "off":
            return []
        window_start = now - 3600.0
        spent = sum(1 for d in self.decisions if d.created_at > window_start and d.applied)
        produced = self.loop.act(now, **inputs)
        kept: list[Decision] = []
        for decision in produced:
            if decision.applied and spent >= self.budget_per_hour:
                decision = decision.with_outcome({"budget_exhausted": True}, applied=False)
            elif decision.applied:
                spent += 1
            kept.append(decision)
        self.decisions.extend(kept)
        return kept
