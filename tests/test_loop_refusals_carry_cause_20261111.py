"""A loop's "durable state unavailable" refusal names the cause (2026-11-11).

For a whole day the bus host's tick summaries read ``triage refused: durable
state unavailable`` / ``author_gap refused: durable state unavailable`` and
nothing more, while the store knew exactly why: ``state save failed:
PermissionError: [Errno 13] Permission denied: '/home/<svc>/.local'``. The
doctor's own ``run`` seams already append ``doctor._state_cause()``; the three
decide functions the runner ticks did not. Pinned here: each decide's skip
reason carries the store's reason text, and a store that offers none still
reads as before.
"""

from __future__ import annotations

import asyncio
import types

import pytest

from hive.core import doctor_core
from hive.cp import author_gap, continuation_sweep, triage
from hive.workers import doctor

CAUSE = "state save failed: PermissionError: [Errno 13] Permission denied: '/home/svc/.local'"


def _not_durable(cause: str | None):
    state = types.SimpleNamespace(loaded_ok=True, persist_ok=False)
    if cause is not None:
        state.unavailable_reason = cause
    return state


@pytest.fixture(autouse=True)
def _kill_switches(monkeypatch):
    for module in (author_gap, continuation_sweep, triage):
        monkeypatch.delenv(module.MODE_ENV, raising=False)


@pytest.mark.parametrize(
    ("module", "label"),
    [(author_gap, "author_gap refused"), (continuation_sweep, "continuation refused"), (triage, "triage refused")],
)
def test_the_decide_skip_reason_carries_the_stores_cause(monkeypatch, module, label):
    state = _not_durable(CAUSE)
    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor_core, "STATE", state)  # author_gap reads the core seam now
    entries, reason = asyncio.run(module.decide(None, [], now=1.0))
    assert entries == []
    assert reason.startswith(f"{label}: durable state unavailable")
    assert CAUSE in reason


@pytest.mark.parametrize("module", [author_gap, continuation_sweep, triage])
def test_a_store_without_a_reason_reads_as_before(monkeypatch, module):
    state = _not_durable(None)
    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor_core, "STATE", state)  # author_gap reads the core seam now
    _entries, reason = asyncio.run(module.decide(None, [], now=1.0))
    assert reason.endswith("durable state unavailable")
