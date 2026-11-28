"""Rows 18 and 36 (2026-11-11): the class-remedy sweep is idempotent live, and the playbook actions have owners.

The doctor's ``scan_for_failure_clusters`` turned N+ failures of one base kind
into a ``triage:<kind>`` job whose playbook actions (``action_resubmit_jobs``,
``action_cancel_jobs``, ...) acted on the whole kind. The control plane's
``hive.cp.class_remedy._sweep_core`` (run by ``remedy_tick.run`` inside the
tick) is the class-level remedy left. ``HIVE_CLASS_REMEDY_MODE=live`` is safe
only if running the sweep twice over the same backlog produces no second
action: the first block pins the doctor's cluster decision, the second pins
that invariant, the third pins where each playbook action lives now.
"""

from __future__ import annotations

import asyncio
import sqlite3
import time

import pytest

from hive.cp import class_remedy as cr
from hive.cp import live_registry, remedy_tick, runner
from hive.cp.lifecycle import create_schema as create_lifecycle_schema
from hive.workers import doctor

NOW = 1_800_000_000.0
MIN = 60.0


# ---------------------------------------------------------------------------
# The doctor (characterisation)
# ---------------------------------------------------------------------------


def _failed(i, kind="build:zeroclaw", **extra):
    row = {"id": f"f{i}", "kind": kind, "status": "failed", "ended_at": time.time() - 60, "result": {}}
    row.update(extra)
    return row


def _scan(monkeypatch, failed, threshold=3):
    def http(method, path, *args, **kwargs):
        if "status=failed" in path:
            return 200, {"jobs": failed}
        return 200, {"jobs": []}

    monkeypatch.setattr(doctor, "_http", http)
    monkeypatch.setattr(doctor, "CLUSTER_THRESHOLD", threshold)
    monkeypatch.setattr(doctor, "cooldown_active", lambda key, ttl: False)
    monkeypatch.setattr(doctor, "triaged_through", lambda bk, newest: False)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    return doctor.scan_for_failure_clusters()


def test_the_doctor_clustered_n_failures_of_one_base_kind_into_one_triage(monkeypatch):
    clusters = _scan(monkeypatch, [_failed(1), _failed(2), _failed(3), _failed(4, kind="build:codex")])
    assert clusters == [{"base_kind": "build:zeroclaw", "count": 3, "sample_job_id": "f1"}]


def test_the_doctor_left_a_cluster_below_the_threshold_and_a_protected_owner_alone(monkeypatch):
    assert _scan(monkeypatch, [_failed(1), _failed(2)]) == []
    monkeypatch.setattr(doctor, "dlq_protected", lambda j: "owner")
    assert _scan(monkeypatch, [_failed(1), _failed(2), _failed(3)]) == []


# ---------------------------------------------------------------------------
# The sweep, twice
# ---------------------------------------------------------------------------


def _db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, status TEXT, repo TEXT, result TEXT, started_at REAL)")
    create_lifecycle_schema(conn)
    return conn


def _seed(conn, job_ids, *, state="queued", triage="actionable", repo="org/app", age_min=45.0, now=NOW):
    for job_id in job_ids:
        conn.execute(
            "INSERT OR REPLACE INTO jobs (id, status, repo, started_at) VALUES (?, 'needs-review', ?, ?)",
            (job_id, repo, now - age_min * MIN),
        )
        conn.execute(
            "INSERT OR REPLACE INTO lifecycle (job_id, state, triage_class, entered_at, updated_at) VALUES (?, ?, ?, ?, ?)",
            (job_id, state, triage, now - age_min * MIN, now),
        )
    conn.commit()


def _rows(job_ids, **kw):
    base = dict(state="queued", triage_class="actionable", repo="org/app", status="failed", entered_at=NOW - 45 * MIN)
    base.update(kw)
    return [dict(base, job_id=j) for j in job_ids]


def test_running_the_live_sweep_twice_on_the_same_backlog_produces_no_second_action():
    conn = _db()
    _seed(conn, ["a", "b", "c"])
    first = cr.sweep(conn, now=NOW, mode="live")
    assert [a["remedy"] for a in first["applied"]] == ["reoffer_elsewhere"]
    assert sorted(r["job_id"] for r in first["applied"][0]["row_actions"]) == ["a", "b", "c"]
    # the same tick again, the same backlog: the class has a remedy pending, nothing is applied again
    again = cr.sweep(conn, now=NOW, mode="live")
    assert again["applied"] == [] and again["escalated"] == [] and again["throttled"] == []
    # a later tick inside the measure window and the hour: still nothing
    later = cr.sweep(conn, now=NOW + 5 * MIN, mode="live")
    assert later["applied"] == []
    assert conn.execute("SELECT count(*) FROM class_remedy").fetchone()[0] == 1


def _tick_runs(tmp_path, batches, env):
    """``remedy_tick.run`` over the tick's own async store, once per batch of rows, in order."""

    async def scenario():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            out = []
            for rows in batches:
                out.append(await remedy_tick.run(conn, rows, now=NOW, environ=env))
                await conn.commit()
            return out

    return asyncio.run(scenario())


def test_the_tick_step_hands_the_executor_no_entry_the_second_time(tmp_path):
    rows = _rows(["a", "b", "c"])
    env = {"HIVE_CLASS_REMEDY_MODE": "live"}
    (summary, entries), (again, again_entries) = _tick_runs(tmp_path, [rows, rows], env)
    assert summary["applied"] == 1 and summary["live_entries"] == 3
    assert {e["action"] for e in entries} == {"requeue_elsewhere"}
    assert all(e["rule"] == "class_remedy:reoffer_elsewhere" for e in entries)
    assert again["applied"] == 0 and again["live_entries"] == 0 and again_entries == []


def test_the_tick_step_only_requeues_dead_rows_and_never_lane_b(tmp_path):
    rows = _rows(["a", "b", "c", "d", "e"])
    rows[0]["status"] = "running"  # a live job is never requeued by a class remedy
    rows[1]["repo"] = "riskyeats"  # lane B is not part of the class at all
    ((_summary, entries),) = _tick_runs(tmp_path, [rows], {"HIVE_CLASS_REMEDY_MODE": "live"})
    assert sorted(e["job_id"] for e in entries) == ["c", "d", "e"]


def test_off_by_default_and_dry_run_hands_the_executor_nothing(tmp_path):
    rows = _rows(["a", "b", "c"])
    ((summary, entries),) = _tick_runs(tmp_path, [rows], {})
    assert (summary, entries) == ({"mode": "off"}, [])
    ((summary, entries),) = _tick_runs(tmp_path, [rows], {"HIVE_CLASS_REMEDY_MODE": "dry_run"})
    assert summary["applied"] == 1 and entries == []


# ---------------------------------------------------------------------------
# The playbook actions and their control-plane owners (row 36)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("loop", "action"),
    [
        ("deployer", "restart_service"),  # action_restart_service
        ("disposition", "requeue_elsewhere"),  # action_resubmit_jobs (the class re-offer), action_release_to_queue
        ("placer", "requeue_elsewhere"),  # action_release_to_queue (the stuck-claim release)
        ("disposition", "resubmit_orphan_failure"),  # action_resubmit_jobs (one failed row at a time)
        ("disposition", "close_with_evidence"),  # action_cancel_jobs (a cancel with evidence, never a purge)
    ],
)
def test_every_ported_playbook_action_has_a_registered_handler(loop, action):
    assert live_registry.handler_for(loop, action) is not None


def test_dispatch_codex_fix_is_not_ported_on_purpose():
    for verbs in live_registry.HANDLERS.values():
        assert not any("codex" in verb for verb in verbs)
