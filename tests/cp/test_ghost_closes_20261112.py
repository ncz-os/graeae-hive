"""Ghost rows re-closed every tick (live 2026-11-12 01:07Z, deploy tip d3e68ebe).

Every disposition tick executed ~24 ``close_with_evidence`` decisions ("superseded: the failed row's work
is in its target") whose bus answer was ``{"ok": [], "not_found": ["<job_id>"]}`` and yet recorded
``executed: true``. The job ids answered 404 on ``GET /v1/jobs/<id>``: lifecycle rows whose bus job was
purged by retention. Recorded as executed, they sat in the LIVE cooldown and were "closed" again when it
ran out, spending the per-tick action budget (``actions_in_window`` 26, ``budget_exhausted``) so the real
dispositions of the live failed rows never got a slot.

Three facts pinned here:

1. a bus answer that lists the job under ``not_found`` / ``skipped_*`` is a FAILED call for every
   reclassify-style handler (the dead-letter handlers already said so), recorded with the response;
2. a ``not_found`` settles the lifecycle row as a ghost once (``closure_reason = job_gone_from_bus``, the
   ghost sweep's own marker) and the disposition population never decides it again;
3. a call that keeps failing backs off: the failure cooldown doubles per consecutive failure.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive.cp import bus_client, disposition, ghost_rows, live_executor, live_registry, runner

NOW = 1_800_000_000.0
LOOP = "selftestghost"
ACTION = "close_with_evidence"
GHOST = "01a1a973-e2ed-7c62-b902-30bc1b23fa05"


class Client:
    """A bus client answering one canned response for every admin call."""

    def __init__(self, response):
        self.response = response
        self.calls: list[tuple] = []

    def reclassify(self, job_ids, status, reason, **kwargs):
        self.calls.append(("reclassify", list(job_ids), status, reason, kwargs))
        return self.response

    def requeue(self, job_id, reason, **kwargs):
        self.calls.append(("requeue", job_id, reason, kwargs))
        return self.response

    def purge_dead_letter(self, job_id, reason):
        self.calls.append(("purge", job_id, reason))
        return self.response


def _not_found(job_id):
    return {"ok": [], "not_found": [job_id], "skipped_done": [], "skipped_retry_budget": [], "skipped_conflict": []}


def _merge_proof_entry(job_id, rule="superseded: the failed row's work is in its target"):
    return {
        "job_id": job_id,
        "rule": rule,
        "action": ACTION,
        "tier": "automatic",
        "inputs": {"state": "closed", "triage_class": "superseded_by_merged", "owner": "disposition"},
        "outcome": {"evidence": {"head_merged_into_target": True}},
    }


def _row(job_id, **extra):
    return {
        "job_id": job_id,
        "repo": "graeae-hive",
        "target_branch": "main",
        "head_sha": "abc123",
        "head_branch": f"hv/{job_id}",
        "status": "failed",
        **extra,
    }


# ------------------------------------------------------------------ 1. the handlers' contract
def test_a_close_the_bus_did_not_perform_is_not_moved_and_carries_the_response():
    response = _not_found(GHOST)
    client = Client(response)
    with pytest.raises(live_registry.NotMoved) as exc:
        live_registry.close_with_evidence(client, _merge_proof_entry(GHOST), _row(GHOST))
    assert exc.value.bucket == "not_found"
    assert exc.value.response is response
    assert "not_found" in str(exc.value)
    assert client.calls[0][1:3] == ([GHOST], "done")


def test_every_reclassify_style_handler_applies_the_moved_contract():
    series_class = next(iter(disposition.SUPERSEDE_BY_NEWER_CLASSES))
    cases = [
        (  # the decision logic's cancel
            _merge_proof_entry(GHOST) | {"outcome": {"evidence": {"close_reason": "decided_abandon"}}},
            _row(GHOST),
        ),
        (  # a report close
            _merge_proof_entry(GHOST)
            | {"inputs": {"kind": "review:build:zeroclaw"}, "outcome": {"evidence": {"close_reason": "report_dead"}}},
            _row(GHOST),
        ),
        (  # a superseded kernel/image series row
            _merge_proof_entry(GHOST)
            | {
                "outcome": {
                    "evidence": {
                        "superseded_by_landed_job": "j9",
                        "superseded_by_sha": "f" * 40,
                        "repo_class": series_class,
                    }
                }
            },
            _row(GHOST),
        ),
        (  # the failed-row stage's close
            _merge_proof_entry(GHOST) | {"outcome": {"evidence": {"close_reason": "failed_row_empty_diff"}}},
            _row(GHOST),
        ),
    ]
    for entry, row in cases:
        for bucket in ("not_found", "skipped_conflict", "skipped_done"):
            client = Client({"ok": [], bucket: [GHOST]})
            with pytest.raises(live_registry.NotMoved) as exc:
                live_registry.close_with_evidence(client, entry, row)
            assert exc.value.bucket == bucket, (entry["outcome"], bucket)
        moved = Client({"ok": [GHOST]})
        assert live_registry.close_with_evidence(moved, entry, row)["ok"] == [GHOST]
    # the purge of a dead-letter row, and the requeue, say the same thing
    dead = _row(GHOST, status="dead-letter")
    with pytest.raises(live_registry.NotMoved):
        live_registry.remove_dead_letter(Client({"ok": [], "not_found": [GHOST]}), {"job_id": GHOST}, dead)
    with pytest.raises(live_registry.NotMoved) as exc:
        asyncio.run(
            live_registry.requeue_elsewhere(
                Client({"ok": [], "skipped_retry_budget": [GHOST]}),
                {"job_id": GHOST, "rule": "r", "action": "requeue_elsewhere"},
                _row(GHOST),
            )
        )
    assert exc.value.bucket == "skipped_retry_budget"
    # the shapes a test double or an older bus answers still pass
    assert live_registry.moved(GHOST, {"ok": True}, "x") == {"ok": True}
    assert live_registry.moved(GHOST, {"requeued": 1}, "x") == {"requeued": 1}
    assert live_registry.moved(GHOST, "done", "x") == {"result": "done"}


# ------------------------------------------------------------------ 2. the executor + the ghost settle
async def _execute(conn, client, entries, rows, *, now, budget=100, fail_cooldown=600.0):
    return await live_executor.execute(
        conn,
        entries,
        loop=LOOP,
        client=client,
        rows=rows,
        budget=budget,
        used=0,
        window_start=0.0,
        now=now,
        cooldown_s=1800.0,
        record_decisions=runner.record_decisions,
        fail_cooldown_s_value=fail_cooldown,
    )


async def _seed(conn, job_id, *, state="closed", facts=None):
    await conn.execute(
        "INSERT INTO lifecycle (job_id, state, entered_at, inputs_json, updated_at) VALUES (?,?,?,?,?)",
        (
            job_id,
            state,
            1.0,
            json.dumps(
                {"kind": "build:zeroclaw", "status": "failed", "triage_class": "superseded_by_merged", **(facts or {})}
            ),
            1.0,
        ),
    )


async def _lifecycle(conn, job_id):
    cursor = await conn.execute("SELECT state, inputs_json FROM lifecycle WHERE job_id = ?", (job_id,))
    rows = cursor.fetchall()
    if hasattr(rows, "__await__"):
        rows = await rows
    state, raw = rows[0]
    return state, json.loads(raw or "{}")


async def _decisions(conn, job_id):
    rows = await live_executor._fetch(
        conn,
        "SELECT mode, outcome_json FROM decisions WHERE loop = ? AND job_id = ? ORDER BY created_at",
        (LOOP, job_id),
    )
    return [(mode, json.loads(outcome or "{}")) for mode, outcome in rows]


def test_a_not_found_close_is_a_failed_call_that_settles_the_ghost_once(tmp_path, monkeypatch):
    monkeypatch.setenv(f"HIVE_CP_LIVE_ACTIONS_{LOOP.upper()}", ACTION)
    response = _not_found(GHOST)
    client = Client(response)
    live_registry.register(LOOP, ACTION, live_registry.close_with_evidence)
    try:

        async def work():
            async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
                await runner.ensure_schema(conn)
                await _seed(conn, GHOST)
                await conn.commit()
                entry, rows = _merge_proof_entry(GHOST), {GHOST: _row(GHOST)}
                first = await _execute(conn, client, [entry], rows, now=NOW)
                decisions = await _decisions(conn, GHOST)
                lifecycle = await _lifecycle(conn, GHOST)
                second = await _execute(conn, client, [entry], rows, now=NOW + 60)
                # the population: the settled ghost is never decided again, whatever its bus status says
                stored = await runner.lifecycle_rows(conn)
                decided, _reason = await runner.decide_disposition(conn, stored, now=NOW + 60)
                return first, decisions, lifecycle, second, stored, decided

        first, decisions, (state, facts), second, stored, decided = asyncio.run(work())
    finally:
        live_registry.unregister(LOOP, ACTION)
    assert len(client.calls) == 1, "one call ever for a ghost"
    assert first["live_executed"] == 0 and first["live_failed"] == 1 and first["live_ghosts"] == 1
    assert first["actions_in_window"] == 1, "the request went out: the unit is spent, once"
    assert decisions == [
        (
            "dry_run",
            {
                "dry_run": True,
                "evidence": {"head_merged_into_target": True},
                "executed": False,
                "error": decisions[0][1]["error"],
                "response": response,
                "not_moved": "not_found",
                "ghost_settled": True,
            },
        )
    ]
    assert "not_found" in decisions[0][1]["error"]
    assert state == "closed"
    assert facts["closure_reason"] == ghost_rows.GONE_REASON
    assert facts["closure_evidence"]["source"] == ghost_rows.ADMIN_NOT_FOUND
    assert facts["closure_evidence"]["previous_state"] == "closed"
    assert facts["closure_evidence"]["loop"] == LOOP and facts["closure_evidence"]["action"] == ACTION
    assert facts["kind"] == "build:zeroclaw" and facts["status"] == "failed", "history is kept"
    assert second["live_executed"] == 0 and second["live_failed"] == 0
    assert second["live_refusals"] == {"fail_cooldown": 1}, "a failed call, not an executed one"
    assert [row["job_id"] for row in stored] == [GHOST]
    assert stored[0]["closure_reason"] == ghost_rows.GONE_REASON
    assert decided == [], "a settled ghost leaves the disposition population"


def test_a_ghost_leaves_every_stage_of_the_population(tmp_path):
    """The dead-letter, protection, redo and clobbered-branch stages run before the state filter; a ghost is
    skipped before any of them."""

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            for job_id, facts in (
                ("dead", {"status": "dead-letter", "failure_reason": "clone failed: transient"}),
                ("redo", {"status": "failed", "pushed": False, "head_sha": "abc"}),
                ("fail", {"status": "failed", "has_commits": True, "branch_head": "x", "target_sha": "y"}),
            ):
                await _seed(conn, job_id, facts=facts)
                settled = await ghost_rows.settle_gone_row(conn, job_id, now=NOW, evidence={"loop": "disposition"})
                assert settled is True
            await conn.commit()
            stored = await runner.lifecycle_rows(conn)
            decided, _reason = await runner.decide_disposition(conn, stored, now=NOW)
            return stored, decided

    stored, decided = asyncio.run(work())
    assert len(stored) == 3 and all(row["closure_reason"] == ghost_rows.GONE_REASON for row in stored)
    assert decided == []


def test_settling_a_ghost_is_idempotent_and_needs_a_row(tmp_path):
    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await _seed(conn, "g", state="awaiting_review")
            await conn.commit()
            ghost_rows.LAST_PROBED["g"] = 5.0
            first = await ghost_rows.settle_gone_row(conn, "g", now=NOW, evidence={"loop": "x", "action": "a"})
            again = await ghost_rows.settle_gone_row(conn, "g", now=NOW + 1, evidence={"loop": "x", "action": "a"})
            missing = await ghost_rows.settle_gone_row(conn, "nope", now=NOW, evidence={})
            blank = await ghost_rows.settle_gone_row(conn, "", now=NOW, evidence={})
            state, facts = await _lifecycle(conn, "g")
            return first, again, missing, blank, state, facts

    first, again, missing, blank, state, facts = asyncio.run(work())
    assert (first, again, missing, blank) == (True, False, False, False)
    assert state == "closed"
    assert facts["closure_reason"] == ghost_rows.GONE_REASON
    assert facts["closure_evidence"] == {
        "previous_state": "awaiting_review",
        "probed_at": NOW,
        "source": ghost_rows.ADMIN_NOT_FOUND,
        "loop": "x",
        "action": "a",
    }
    assert "g" not in ghost_rows.LAST_PROBED, "the sweep's rotation memory forgets a settled row"


def test_a_settle_whose_guard_misses_settles_nothing_and_evidence_cannot_forge_the_marker(tmp_path, monkeypatch):
    """Review 2026-11-12: the guarded UPDATE can miss (the row moved between the read and the write); that is
    reported as not settled, and a caller's evidence never overrides previous_state / probed_at / source."""

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            await _seed(conn, "g", state="queued")
            await conn.commit()
            forged = {"source": "forged", "previous_state": "forged", "probed_at": 0.0, "loop": "x"}
            missed = await ghost_rows._close_gone(conn, "g", state="awaiting_review", facts={"kind": "k"}, now=NOW)
            unchanged = await _lifecycle(conn, "g")
            ghost_rows.LAST_PROBED["g"] = 5.0
            real_close = ghost_rows._close_gone

            async def moved_meanwhile(*args, **kwargs):
                return 0

            monkeypatch.setattr(ghost_rows, "_close_gone", moved_meanwhile)
            not_settled = await ghost_rows.settle_gone_row(conn, "g", now=NOW, evidence=forged)
            still_probed = "g" in ghost_rows.LAST_PROBED
            monkeypatch.setattr(ghost_rows, "_close_gone", real_close)
            settled = await ghost_rows.settle_gone_row(conn, "g", now=NOW, evidence=forged)
            state, facts = await _lifecycle(conn, "g")
            sweep = ghost_rows.closure_facts({"kind": "k"}, previous_state="queued", now=NOW, listed=3)
            return missed, unchanged, not_settled, still_probed, settled, state, facts, sweep

    missed, unchanged, not_settled, still_probed, settled, state, facts, sweep = asyncio.run(work())
    assert missed == 0 and unchanged[0] == "queued" and "closure_reason" not in unchanged[1]
    assert not_settled is False and still_probed is True, "a missed guard settles nothing and forgets nothing"
    assert settled is True and state == "closed"
    assert facts["closure_evidence"] == {
        "loop": "x",
        "source": ghost_rows.ADMIN_NOT_FOUND,
        "previous_state": "queued",
        "probed_at": NOW,
    }
    assert sweep["closure_evidence"]["http_status"] == 404 and "source" not in sweep["closure_evidence"]


def test_the_sweep_closure_shape_is_unchanged():
    out = ghost_rows.closure_facts({"kind": "k"}, previous_state="queued", now=NOW, listed=10)
    assert out["closure_evidence"] == {
        "previous_state": "queued",
        "http_status": 404,
        "probed_at": NOW,
        "absent_from_listing_of": 10,
    }


# ------------------------------------------------------------------ 3. a failing call backs off
def test_fail_cooldown_doubles_per_consecutive_failure():
    f = live_executor.fail_cooldown_for
    assert f(0, cooldown_s=600.0, doublings=6) == 0.0
    assert f(1, cooldown_s=600.0, doublings=6) == 600.0
    assert f(2, cooldown_s=600.0, doublings=6) == 1200.0
    assert f(3, cooldown_s=600.0, doublings=6) == 2400.0
    assert f(50, cooldown_s=600.0, doublings=6) == 600.0 * 64, "capped at the doublings"
    assert f(50, cooldown_s=600.0, doublings=0) == 600.0, "0 doublings keeps the flat cooldown"


def test_fail_backoff_doublings_env():
    assert live_executor.fail_backoff_doublings({}) == live_executor.DEFAULT_FAIL_BACKOFF_DOUBLINGS
    assert live_executor.fail_backoff_doublings({live_executor.FAIL_BACKOFF_ENV: "0"}) == 0
    assert live_executor.fail_backoff_doublings({live_executor.FAIL_BACKOFF_ENV: "3"}) == 3
    assert live_executor.fail_backoff_doublings({live_executor.FAIL_BACKOFF_ENV: "-1"}) == 6
    assert live_executor.fail_backoff_doublings({live_executor.FAIL_BACKOFF_ENV: "x"}) == 6


def test_a_call_that_keeps_failing_is_retried_less_and_less_and_a_success_resets(tmp_path, monkeypatch):
    monkeypatch.setenv(f"HIVE_CP_LIVE_ACTIONS_{LOOP.upper()}", ACTION)
    monkeypatch.delenv(live_executor.FAIL_BACKOFF_ENV, raising=False)
    client = Client(None)
    outcome = {"fail": True}

    def handle(client_, entry, row):
        client_.calls.append(entry["job_id"])
        if outcome["fail"]:
            raise bus_client.BusCallError("HTTP 503 /v1/admin/jobs/reclassify")
        return {"ok": [entry["job_id"]]}

    live_registry.register(LOOP, ACTION, handle)
    try:

        async def work():
            async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
                await runner.ensure_schema(conn)
                await conn.commit()
                entry, rows = _merge_proof_entry("j1"), {"j1": _row("j1")}
                calls_at: list[float] = []
                # 1 failure -> 600 s; 2 -> 1200 s; 3 -> 2400 s
                for offset in (0, 60, 601, 1200, 1802, 3000, 4203):
                    before = len(client.calls)
                    await _execute(conn, client, [entry], rows, now=NOW + offset)
                    if len(client.calls) > before:
                        calls_at.append(offset)
                failing = await live_executor.failed_jobs(
                    conn, now=NOW + 4204, cooldown_s=600.0, loop=LOOP, doublings=6
                )
                flat = await live_executor.failed_jobs(conn, now=NOW + 4204 + 601, cooldown_s=600.0, loop=LOOP)
                # a success resets the streak: the next failure waits the base cooldown again
                outcome["fail"] = False
                ok = await _execute(conn, client, [entry], rows, now=NOW + 4203 + 4801)
                outcome["fail"] = True
                t_fail = NOW + 4203 + 4801 + 1801  # past the live cooldown of the success
                await _execute(conn, client, [entry], rows, now=t_fail)
                short = await live_executor.failed_jobs(
                    conn, now=t_fail + 601, cooldown_s=600.0, loop=LOOP, doublings=6
                )
                still = await live_executor.failed_jobs(
                    conn, now=t_fail + 599, cooldown_s=600.0, loop=LOOP, doublings=6
                )
                return calls_at, failing, flat, ok, short, still

        calls_at, failing, flat, ok, short, still = asyncio.run(work())
    finally:
        live_registry.unregister(LOOP, ACTION)
    assert calls_at == [0, 601, 1802, 4203], calls_at
    assert failing == {"j1"}, "four consecutive failures: 4800 s of cooldown"
    assert flat == set(), "doublings=0 is the flat 600 s cooldown of before"
    assert ok["live_executed"] == 1
    assert still == {"j1"} and short == set(), "after a success the streak restarts at the base cooldown"
