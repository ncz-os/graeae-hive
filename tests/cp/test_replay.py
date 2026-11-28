"""Replay: the 19 doctor_replay_cases through the disposition engine, as a
table-driven test and through ``POST /v1/cp/replay`` (read-only)."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from pathlib import Path
from unittest import mock

import pytest

os.environ.setdefault("HIVE_BACKEND", "sqlite")

from hive.cp import replay  # noqa: E402

FIXTURE = Path(__file__).parent / "fixtures" / "doctor_replay_cases.json"
CASES = json.loads(FIXTURE.read_text())["cases"]
LOGJAMS = range(1, 12)


def test_fixture_has_19_cases_with_unique_ids_covering_all_11_logjams():
    assert len(CASES) == 19
    assert len({c["id"] for c in CASES}) == 19
    assert {c["logjam"] for c in CASES} == set(LOGJAMS)
    for case in CASES:
        assert case["expected"]["action"] and case["triage_class"] and case["status"], case["id"]


@pytest.mark.parametrize("case", CASES, ids=[c["id"] for c in CASES])
def test_each_case_maps_to_the_expected_disposition(case, engine):
    result = replay.replay_case(case)
    assert result["action"] == case["expected"]["action"], (case["id"], result)
    for key in ("tier", "owner", "human"):
        if key in case["expected"]:
            assert result[key] == case["expected"][key], (case["id"], key, result)
    assert result["matches"] is True
    assert result["action"] in {a.value for a in engine.Action}
    if result["action"] == "ask_human":
        assert result["question"] and result["human"]


def test_stale_base_cases_rebase_not_redo():
    by_id = {c["id"]: c for c in CASES}
    assert replay.replay_case(by_id["l5-stale-base-rebase-not-redo"])["action"] == "rebase_onto_target"
    assert replay.replay_case(by_id["l5-stale-base-conflict-asks-submitter"])["action"] == "ask_human"


def test_state_is_derived_from_status_and_review_state_unless_given():
    facts = replay.facts_from_case(
        {
            "id": "x",
            "status": "needs-review",
            "review_state": "approved_mergeable",
            "triage_class": "actionable",
            "age_min": 1,
        }
    )
    assert facts.state.value == "merge_ready"
    facts = replay.facts_from_case(
        {"id": "x", "status": "queued", "triage_class": "actionable", "age_min": 1, "state": "placing"}
    )
    assert facts.state.value == "placing"


def test_unknown_triage_or_state_is_a_value_error():
    with pytest.raises(ValueError):
        replay.facts_from_case({"id": "x", "status": "queued", "triage_class": "nope", "age_min": 1})
    with pytest.raises(ValueError):
        replay.facts_from_case(
            {"id": "x", "status": "queued", "triage_class": "actionable", "age_min": 1, "state": "limbo"}
        )
    with pytest.raises(ValueError):
        replay.facts_from_case({"id": "x", "status": "bogus", "triage_class": "actionable", "age_min": 1})


def test_replay_report_counts_mismatches():
    cases = [dict(CASES[0]), dict(CASES[1], expected={"action": "merge"})]
    report = replay.replay_cases(cases)
    assert report["dry_run"] is True and report["count"] == 2 and report["mismatches"] == 1
    assert [r["matches"] for r in report["results"]] == [True, False]


# ---- the endpoint --------------------------------------------------------------

REPLAY_ACTOR = "urn:agent:claude-code:op:replay"


@pytest.fixture
def bus(tmp_path):
    import agent_bus
    from hive.bus import deps as _deps
    from hive.bus.deps import hive_repo

    env = mock.patch.dict(os.environ, {"AGENT_BUS_DB": str(tmp_path / "bus.db"), "HIVE_BACKEND": "sqlite"})
    env.start()
    for var in ("MNEMOS_URL", "MNEMOS_TOKEN", "HIVE_SHARED_SECRET", "HIVE_BUS_ADMIN_TOKEN"):
        os.environ.pop(var, None)
    repo_patch = mock.patch.object(_deps, "_HIVE_REPO", None)
    repo_patch.start()
    asyncio.run(hive_repo().init())
    # POST /v1/cp/replay is orchestrator-only (2026-11-06): register the caller.
    conn = sqlite3.connect(str(tmp_path / "bus.db"))
    conn.execute(
        "INSERT INTO agents (urn, kind, runtime, host, session_id, started_at, status, last_heartbeat) "
        "VALUES (?, 'claude-code', 'claude-code', 'op', 's1', 0, 'online', 0)",
        (REPLAY_ACTOR,),
    )
    conn.commit()
    conn.close()
    try:
        yield agent_bus.app, str(tmp_path / "bus.db")
    finally:
        repo_patch.stop()
        env.stop()


def _post(app, body):
    import httpx

    async def _do():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            r = await c.post("/v1/cp/replay", json=body, headers={"X-Hive-Actor": REPLAY_ACTOR})
            return r.status_code, r.json()

    return asyncio.run(_do())


def _counts(db_path):
    conn = sqlite3.connect(db_path)
    try:
        return tuple(
            conn.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in ("lifecycle", "decisions", "jobs")
        )
    finally:
        conn.close()


def test_endpoint_replays_inline_rows_and_writes_nothing(bus):
    app, db_path = bus
    before = _counts(db_path)
    code, body = _post(app, {"rows": CASES})
    assert code == 200, body
    assert body["dry_run"] is True and body["count"] == 19 and body["mismatches"] == 0
    assert {r["id"] for r in body["results"]} == {c["id"] for c in CASES}
    assert _counts(db_path) == before


def test_endpoint_replays_a_stored_row_by_job_id_without_writing(bus):
    app, db_path = bus
    conn = sqlite3.connect(db_path)
    now = 1_800_000_000.0
    conn.execute(
        "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, repo, result) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (
            "stored-1",
            "urn:agent:x:y:z",
            "fix:x",
            "needs-review",
            now - 7200,
            "org/app",
            json.dumps({"review_state": {"state": "approved_mergeable"}}),
        ),
    )
    conn.execute(
        "INSERT INTO lifecycle (job_id, state, triage_class, entered_at) VALUES (?, ?, ?, ?)",
        ("stored-1", "merge_ready", "target_mismatch", now - 5400),
    )
    conn.commit()
    conn.close()
    before = _counts(db_path)
    code, body = _post(app, {"job_ids": ["stored-1"], "now": now})
    assert code == 200, body
    result = body["results"][0]
    assert result["id"] == "stored-1" and result["state"] == "merge_ready"
    assert result["action"] == "retarget_to_configured_branch" and result["age_min"] == pytest.approx(90.0)
    assert _counts(db_path) == before


def test_endpoint_derives_state_when_no_lifecycle_row_exists(bus):
    app, db_path = bus
    conn = sqlite3.connect(db_path)
    now = 1_800_000_000.0
    conn.execute(
        "INSERT INTO jobs (id, submitter_urn, kind, status, started_at) VALUES (?, ?, ?, ?, ?)",
        ("stored-2", "urn:agent:x:y:z", "loop", "queued", now - 3600),
    )
    conn.commit()
    conn.close()
    code, body = _post(app, {"job_ids": ["stored-2"], "now": now})
    assert code == 200, body
    assert body["results"][0]["state"] == "queued" and body["results"][0]["triage_class"] == "unknown"


def test_endpoint_refuses_unknown_values_and_ids(bus):
    app, _ = bus
    code, body = _post(app, {"rows": [{"id": "x", "status": "queued", "triage_class": "nope", "age_min": 1}]})
    assert code == 400 and "triage" in body["detail"]
    code, body = _post(app, {"job_ids": ["never-there"]})
    assert code == 404
    code, _ = _post(app, {"rows": "not-a-list"})
    assert code == 422
    code, body = _post(app, {})
    assert code == 200 and body["count"] == 0


def test_endpoint_caps_the_number_of_rows_per_replay(bus):
    app, _ = bus
    rows = [{"id": f"r{i}", "status": "queued", "triage_class": "actionable", "age_min": 1} for i in range(501)]
    code, body = _post(app, {"rows": rows})
    assert code == 422 and "500" in body["detail"]
    code, body = _post(app, {"rows": rows[:500]})
    assert code == 200 and body["count"] == 500


def test_endpoint_uses_claimed_at_for_age_when_present(bus):
    app, db_path = bus
    conn = sqlite3.connect(db_path)
    now = 1_800_000_000.0
    conn.execute(
        "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_at) VALUES (?, ?, ?, ?, ?, ?)",
        ("stored-3", "urn:agent:x:y:z", "loop", "running", now - 7200, now - 600),
    )
    conn.commit()
    conn.close()
    code, body = _post(app, {"job_ids": ["stored-3"], "now": now})
    assert code == 200, body
    assert body["results"][0]["state"] == "authoring" and body["results"][0]["age_min"] == pytest.approx(10.0)
