"""Every canceller writes a reason into the job's own result (P1: the no_reason class).

The 2026-11-08 inventory (tools/failure_inventory.py) showed 510 terminal rows
with no reason anywhere readable -- the "closed with nothing" class. 561 of the
567 live no_reason rows carry only ``result.closure_evidence`` (a reason the
fleet's reason contract -- ``result.failure_reason``/``error``, the keys
``_reason_prefix_key`` and ``failure_classes`` read) never sees.

The writers this covers:

* ``live_registry.close_report`` / ``close_decided`` /
  ``_close_superseded_series_row`` -- the disposition and decision closes that
  reclassify to ``cancelled`` with ``fields={"closure_evidence": ...}``;
* ``live_reviewer.cancel_review_child`` -- the S15 over-limit child cancel;
* ``persistence.sqlite.cancel_stale_candidate`` / ``cancel_jobs`` -- the bus's
  stale sweeps that UPDATE the row to cancelled in raw SQL.

Contract: after any of these cancels the row classifies as something OTHER than
``no_reason`` -- the reason the operator was promised is in the row itself.
"""

from __future__ import annotations

import asyncio
import json

import agent_bus
from hive.cp import failure_classes as fc
from hive.cp import live_registry, live_reviewer
from hive.persistence.sqlite import SqliteHiveRepository

NO_REASON = fc.NO_REASON


class FakeClient:
    """Records the registry's reclassify calls instead of touching the bus."""

    def __init__(self):
        self.calls: list[dict] = []

    def reclassify(self, job_ids, status, reason, *, fields=None):
        self.calls.append(
            {"job_ids": list(job_ids), "status": status, "reason": reason, "fields": dict(fields or {})}
        )
        return {"ok": list(job_ids)}


def _classified(fields, *, kind="review:build:zeroclaw", status="cancelled"):
    return {"id": "j1", "kind": kind, "status": status, "description": "", "result": dict(fields or {})}


def _repo_run(tmp_path, coro_fn):
    async def go():
        repo = SqliteHiveRepository(str(tmp_path / "cancel-reasons.db"))
        await repo.init(agent_bus.SCHEMA)
        return await coro_fn(repo)

    return asyncio.run(go())


def test_the_report_close_cancel_writes_a_failure_reason():
    client = FakeClient()
    entry = {
        "job_id": "j1",
        "inputs": {"kind": "verify:build:zeroclaw", "repo": "graeae-hive"},
        "rule": "review ttl expired",
    }
    live_registry.close_report(client, entry, {"close_reason": "review_ttl_expired", "kind": "verify:build:zeroclaw"})

    (call,) = client.calls
    assert call["status"] == "cancelled"
    assert call["fields"].get("failure_reason"), "the cancel wrote no failure_reason"
    assert call["fields"]["closure_evidence"]["reason"] == "review_ttl_expired"
    assert fc.classify(_classified(call["fields"], kind="verify:build:zeroclaw")) != NO_REASON


def test_the_decided_close_cancel_writes_a_failure_reason():
    client = FakeClient()
    entry = {"job_id": "j1", "inputs": {"kind": "review:build:zeroclaw", "repo": "graeae-hive"}, "rule": "superseded"}
    live_registry.close_decided(
        client, entry, {"close_reason": "decided_superseded"}, {"id": "j1", "repo": "graeae-hive"}
    )

    (call,) = client.calls
    assert call["status"] == "cancelled"
    assert call["fields"].get("failure_reason"), "the cancel wrote no failure_reason"
    assert fc.classify(_classified(call["fields"])) != NO_REASON


def test_the_superseded_series_cancel_writes_the_rich_reason():
    client = FakeClient()
    entry = {"job_id": "j1", "inputs": {"kind": "build:kernel"}, "rule": "newer landed row supersedes"}
    row = {"id": "j1", "head_sha": "a" * 40, "head_branch": "hv/k-1", "target_branch": "main"}
    evidence = {
        "superseded_by_landed_job": "j0",
        "superseded_by_sha": "b" * 40,
        "repo_class": "kernel",
    }
    live_registry._close_superseded_series_row(client, entry, row, evidence)

    (call,) = client.calls
    assert call["status"] == "cancelled"
    assert "superseded by j0@" in call["fields"]["failure_reason"]
    assert fc.classify(_classified(call["fields"], kind="build:kernel")) != NO_REASON


def test_the_review_child_cancel_writes_a_failure_reason():
    client = FakeClient()
    entry = {
        "job_id": "j1",
        "inputs": {"kind": "review:build:zeroclaw", "repo": "graeae-hive"},
        "rule": "over the review child limit",
    }
    asyncio.run(live_reviewer.cancel_review_child(client, entry, {"id": "j1"}))

    (call,) = client.calls
    assert call["status"] == "cancelled"
    assert call["fields"].get("failure_reason"), "the cancel wrote no failure_reason"
    assert fc.classify(_classified(call["fields"])) != NO_REASON


def test_the_stale_candidate_sweep_writes_a_failure_reason(tmp_path):
    async def go(repo):
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                ("j-stale", "urn:submitter", "build:zeroclaw", "queued", 100.0, "graeae-hive", "{}"),
            )
            await tx.commit()
        async with repo.connection() as tx:
            candidates = await repo.stale_cancel_candidates(tx, cutoff=200.0)
            assert len(candidates) == 1
            changed = await repo.cancel_stale_candidate(tx, candidates[0], ended_at=300.0)
            await tx.commit()
        assert changed == 1
        async with repo.connection() as tx:
            async with tx.execute("SELECT status, result FROM jobs WHERE id=?", ("j-stale",)) as cur:
                status, raw = await cur.fetchone()
        assert status == "cancelled"
        result = json.loads(raw or "{}")
        assert result.get("failure_reason"), "the sweep cancelled without a reason"
        row = {"id": "j-stale", "kind": "build:zeroclaw", "status": "cancelled", "description": "", "result": result}
        assert fc.classify(row) != NO_REASON

    _repo_run(tmp_path, go)


def test_the_cancel_jobs_sweep_writes_a_failure_reason_and_keeps_the_result(tmp_path):
    async def go(repo):
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                ("j-1", "urn:submitter", "build:zeroclaw", "queued", 100.0, "graeae-hive", json.dumps({"note": "x"})),
            )
            await tx.commit()
        async with repo.connection() as tx:
            await repo.cancel_jobs(tx, ["j-1"], ended_at=300.0)
            await tx.commit()
        async with repo.connection() as tx:
            async with tx.execute("SELECT status, result FROM jobs WHERE id=?", ("j-1",)) as cur:
                status, raw = await cur.fetchone()
        assert status == "cancelled"
        result = json.loads(raw or "{}")
        assert result.get("failure_reason"), "the sweep cancelled without a reason"
        assert result.get("note") == "x", "the sweep must merge into the result, not replace it"
        row = {"id": "j-1", "kind": "build:zeroclaw", "status": "cancelled", "description": "", "result": result}
        assert fc.classify(row) != NO_REASON

    _repo_run(tmp_path, go)


def test_the_cancel_jobs_sweep_leaves_an_unparseable_result_alone(tmp_path):
    """A result that does not parse is never overwritten (the same rule cancel_stale_candidate follows)."""

    async def go(repo):
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, repo, result) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                ("j-bad", "urn:submitter", "build:zeroclaw", "queued", 100.0, "graeae-hive", "not json at all"),
            )
            await tx.commit()
        async with repo.connection() as tx:
            await repo.cancel_jobs(tx, ["j-bad"], ended_at=300.0)
            await tx.commit()
        async with repo.connection() as tx:
            async with tx.execute("SELECT status, result FROM jobs WHERE id=?", ("j-bad",)) as cur:
                status, raw = await cur.fetchone()
        assert status == "queued", "an unparseable result must be left for a person, not swept blind"
        assert raw == "not json at all", "the sweep must not overwrite a result it could not read"

    _repo_run(tmp_path, go)
