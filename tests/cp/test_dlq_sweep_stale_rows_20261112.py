"""The dead-letter sweep decides the bus queue, not stale lifecycle copies (2026-11-12).

Live 2026-11-12 15:15Z: the bus held ONE dead-letter row (lane B), yet ``dlq_sweep`` re-tagged ~21 rows
``dlq_needs_review`` every 30 minutes. The rows came from the lifecycle store: 27 lifecycle rows still carried
``status = dead-letter`` facts although the bus had purged the jobs (``GET /v1/jobs/<id>`` 404) and the ghost
settle had already marked them ``closure_reason = job_gone_from_bus``. Every pass re-decided them, the admin
reclassify answered ``not_found`` (or the executor refused ``fail_cooldown``) and the next pass did it again.

* a ghost-settled lifecycle row never enters the sweep's queue;
* when the bus listing was read, it is the queue: a lifecycle copy the listing does not carry is explained
  (``dlq_sweep:not_on_bus``), never acted on;
* without a listing (no reader, or a failed read) the lifecycle copies are swept as before, ghosts excepted.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import dlq_sweep, ghost_rows


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in ("DLQ_PROTECT_KIND_PREFIXES", "DLQ_PROTECT_PROJECTS", "HIVE_CP_DLQ_SWEEP", "DLQ_SWEEP_DRY_RUN"):
        monkeypatch.delenv(name, raising=False)


class _Conn:
    async def execute(self, sql, params=()):
        class _Cursor:
            def fetchall(self):
                return []

        return _Cursor()


def _life(job_id, **facts):
    """A lifecycle-shaped row as ``lifecycle_rows`` hands it to the loops (facts flattened, no ``result``)."""
    return {"job_id": job_id, "state": "closed", "status": "dead-letter", "kind": "build:zeroclaw", **facts}


def _bus(job_id, **result):
    return {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": "dead-letter",
        "repo": "graeae-hive",
        "max_retries": 2,
        "retry_count": 0,
        "result": {"dead_letter": True, **result},
    }


def _decide(rows, get=None):
    return asyncio.run(dlq_sweep.decide(_Conn(), rows, now=1000.0, get=get))


def _acted(entries):
    return [e for e in entries if e.get("job_id") and e["action"] != dlq_sweep.ACTION_EXPLAINED]


def _summary(entries):
    return [e for e in entries if e["rule"] == dlq_sweep.RULE_SUMMARY][0]["outcome"]


def test_a_ghost_settled_lifecycle_row_is_never_swept():
    ghost = _life("g1", closure_reason=ghost_rows.GONE_REASON, error="something odd")
    entries, reason = _decide([ghost])
    assert reason is None
    assert _acted(entries) == []
    assert _summary(entries)["scanned"] == 0


def test_a_lifecycle_copy_the_bus_listing_does_not_carry_is_explained_not_retagged():
    stale = _life("s1", error="something odd")
    entries, _reason = _decide([stale], get=lambda path: {"jobs": [_bus("b1", error="connection refused")]})
    acted = {e["job_id"]: e["action"] for e in _acted(entries)}
    assert acted == {"b1": dlq_sweep.ACT_RESUBMIT_DEAD_LETTER}
    explained = [e for e in entries if e.get("job_id") == "s1"]
    assert [e["rule"] for e in explained] == [dlq_sweep.RULE_NOT_ON_BUS]
    summary = _summary(entries)
    assert summary["unexplained"] == []
    assert summary["not_on_bus"] == 1


def test_the_live_shape_one_bus_row_and_many_stale_copies_acts_on_the_bus_row_only():
    stale = [_life(f"s{i}", error="something odd") for i in range(5)]
    ghosts = [_life(f"g{i}", closure_reason=ghost_rows.GONE_REASON) for i in range(3)]
    entries, _reason = _decide(stale + ghosts, get=lambda path: {"jobs": [_bus("b1", error="something odd")]})
    assert {e["job_id"] for e in _acted(entries)} == {"b1"}


def test_a_failed_listing_read_still_sweeps_the_lifecycle_copies_but_not_ghosts():
    def broken(path):
        raise OSError("bus down")

    rows = [_life("s1", error="something odd"), _life("g1", closure_reason=ghost_rows.GONE_REASON)]
    entries, _reason = _decide(rows, get=broken)
    assert {e["job_id"] for e in _acted(entries)} == {"s1"}


def test_without_a_reader_the_rows_are_the_queue_as_before():
    entries, _reason = _decide([_bus("b1", error="something odd")])
    assert {e["job_id"]: e["action"] for e in _acted(entries)} == {"b1": dlq_sweep.ACT_DLQ_NEEDS_REVIEW}


@pytest.mark.parametrize("payload", [{}, {"jobs": None}, {"jobs": "bad"}])
def test_a_malformed_listing_is_an_error_and_never_read_as_an_empty_queue(payload):
    entries, _reason = _decide([_life("s1", error="something odd")], get=lambda path: payload)
    summary = _summary(entries)
    assert summary["listing_error"]
    # a malformed answer is a failed read: the lifecycle copies are swept as on any failed read
    assert {e["job_id"] for e in _acted(entries)} == {"s1"}


def test_a_repeated_stale_copy_is_reported_once():
    stale = _life("s1", error="something odd")
    entries, _reason = _decide([stale, dict(stale)], get=lambda path: {"jobs": []})
    assert _summary(entries)["not_on_bus"] == 1
    assert [e["job_id"] for e in entries if e["rule"] == dlq_sweep.RULE_NOT_ON_BUS] == ["s1"]
