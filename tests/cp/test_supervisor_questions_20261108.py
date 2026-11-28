"""The retired LLM supervisor, replaced by loop questions (HCP-03, 2026-11-08).

``hive.cp.supervisor_questions.decide`` is pure: rows in, ``ask_human``
questions out, every one carrying the evidence the supervisor's trigger read.
Nothing here calls a model, a bus or a clock (``now`` is always passed).
"""

from __future__ import annotations

import uuid

from hive.cp import supervisor_questions as sq

NOW = 1_700_003_600.0  # 2023-11-14T22:20:00Z, one hour after the rows below start


_seq = 0


def _v7(started: float = NOW - 3600.0) -> str:
    """A UUIDv7-shaped id whose first 12 hex digits are ``started`` in ms (a real row's age)."""
    global _seq
    _seq += 1
    started_ms = int(started * 1000)
    # real UUID layout: 8-4-4-4-12 (48-bit ms + version 7 + variant, then a counter)
    return f"{started_ms:012x}"[0:8] + "-" + f"{started_ms:012x}"[8:12] + f"-7000-8000-{_seq:012x}"


def _row(started: float = NOW - 3600.0, **kw):
    """A needs-review row with a UUIDv7 id carrying ``started`` (default: one hour before ``NOW``)."""
    row = {
        "id": _v7(started),
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/thing",
        "result": {},
    }
    row.update(kw)
    return row


def test_stall_hours_reads_the_env_and_falls_back_on_garbage():
    assert sq.stall_hours({}) == sq.DEFAULT_STALL_HOURS == 2.0
    assert sq.stall_hours({sq.STALL_HOURS_ENV: "0.25"}) == 0.25
    for bad in ("", "soon", "0", "-3", None):
        assert sq.stall_hours({sq.STALL_HOURS_ENV: bad}) == 2.0


def test_result_parses_json_strings_and_survives_garbage():
    assert sq._result({"result": '{"doctor_next": {"reason": "needs_human"}}'})["doctor_next"]["reason"] == (
        "needs_human"
    )
    assert sq._result({"result": "{not json"}) == {}
    assert sq._result({"result": None}) == {}


def test_row_age_comes_from_the_uuidv7_timestamp():
    row = _row()
    started = sq._row_started(row)
    assert started is not None
    assert abs((NOW - started) / 3600.0 - 1.0) < 0.01
    # a non-v7 id falls back to the oldest time field, never to a guess
    assert sq._row_started({"id": "plain", "started_at": 10.0, "claimed_at": 20.0}) == 10.0
    assert sq._row_started({"id": "plain"}) is None


def test_lane_b_rows_are_never_asked():
    for repo in ("riskyeats", "etlantis", "calliope"):
        row = _row(repo=repo, result={"doctor_next": {"reason": "needs_human", "owner": "operator"}})
        assert sq.trigger_for(row, now=NOW) is None
        assert sq.decide([row], now=NOW) == []
    assert sq.trigger_for(_row(lane_b_excluded=True), now=NOW) is None


def test_a_human_owner_asks_a_question_with_its_evidence():
    row = _row(result={"doctor_next": {"reason": "unpushed_head", "owner": "operator", "since": NOW - 7200}})
    rule, evidence = sq.trigger_for(row, now=NOW)
    assert rule == sq.RULE_NEEDS_HUMAN
    assert evidence["trigger"] == "needs_human"
    assert evidence["why"] == "owner operator: unpushed_head"
    assert evidence["doctor_next"] == {"reason": "unpushed_head", "owner": "operator", "since": NOW - 7200}
    assert evidence["doctor_next_age_hours"] == 2.0
    assert evidence["row_id"] == row["id"] and evidence["repo"] == "graeae-hive"

    [entry] = sq.decide([row], now=NOW)
    assert entry["action"] == "ask_human" and entry["tier"] == "needs_approval"
    assert entry["rule"] == sq.RULE_NEEDS_HUMAN
    assert entry["outcome"]["human"] == "operator"
    assert entry["outcome"]["evidence"]["trigger"] == "needs_human"
    assert row["id"][:13] in entry["outcome"]["question"]
    assert "rework, requeue or close" in entry["outcome"]["question"]


def test_the_doctors_own_working_and_informational_reasons_are_not_questions():
    for reason in sorted(sq.WORKING | sq.INFORMATIONAL):
        row = _row(result={"doctor_next": {"reason": reason, "owner": "doctor", "since": NOW - 7200}})
        assert sq.trigger_for(row, now=NOW) is None, reason


def test_a_stalled_row_is_asked_once_and_a_row_with_work_in_flight_is_not():
    stalled = _row(result={"doctor_next": {"reason": "unknown_loop", "owner": "doctor", "since": NOW - 3 * 3600}})
    rule, evidence = sq.trigger_for(stalled, now=NOW)
    assert rule == sq.RULE_STALLED
    assert evidence["why"].endswith("with no progress")

    child = {
        "id": str(uuid.UUID(int=7)),
        "status": "running",
        "repo": "graeae-hive",
        "head_branch": "hv/thing",
        "parent_job_id": stalled["id"],
    }
    board = {str(stalled["id"]): stalled, child["id"]: child}
    assert sq.in_flight(stalled, board) == child["id"]
    assert sq.trigger_for(stalled, now=NOW, board=board) is None


def test_in_flight_matches_same_task_siblings_and_tolerates_a_colonless_slug():
    row = _row()
    sibling = {**row, "id": _v7(), "status": "queued", "head_branch": "hv/thing-r2"}
    board = {str(row["id"]): row, sibling["id"]: sibling}
    assert sq.in_flight(row, board) == sibling["id"]
    # a row with no repo uses the slug ":branch"; no colon can never crash the split
    blank = {"id": "a", "head_branch": "hv/thing", "status": "needs-review"}
    assert sq._slug_branch(sq._task_slug(blank)) == "hv/thing"
    assert sq._slug_branch("noseparator") == ""
    assert sq.in_flight(blank, {**board, "a": blank}) == ""


def test_a_row_without_doctor_next_is_asked_only_once_it_is_stalled():
    young = _row()  # one hour old
    assert sq.trigger_for(young, now=NOW) is None
    rule, evidence = sq.trigger_for(young, now=NOW + 3600)
    assert rule == sq.RULE_NO_NEXT
    assert evidence["trigger"] == "no_doctor_next" and evidence["doctor_next"] is None
    [entry] = sq.decide([young], now=NOW + 3600)
    assert "no doctor_next" in entry["outcome"]["question"]


def test_decide_ranks_human_first_then_no_next_then_stalled_and_honours_limit():
    human = _row(result={"doctor_next": {"reason": "needs_human", "owner": "operator"}})
    stalled = _row(result={"doctor_next": {"reason": "odd", "owner": "doctor", "since": NOW - 3 * 3600}})
    lonely = _row(started=NOW - 7200)  # no doctor_next, and two hours old: RULE_NO_NEXT
    rows = [stalled, lonely, human]
    out = sq.decide(rows, now=NOW)
    assert [entry["rule"] for entry in out] == [sq.RULE_NEEDS_HUMAN, sq.RULE_NO_NEXT, sq.RULE_STALLED]
    assert [entry["job_id"] for entry in sq.decide(rows, now=NOW, limit=1)] == [human["id"]]
    assert sq.decide(rows, now=NOW, limit=0) == []


def test_every_question_carries_evidence_and_survives_prepare():
    out = sq.decide([_row(result={"doctor_next": {"reason": "needs_human", "owner": "operator"}})], now=NOW)
    assert len(out) == 1
    assert out[0]["outcome"]["evidence"] and out[0]["outcome"]["question"]
    assert sq.prepare(out) == out
    # a question stripped of its evidence is dropped rather than recorded bare
    assert sq.prepare([{**out[0], "outcome": {}}]) == []
    assert sq.prepare([{**out[0], "outcome": {"evidence": out[0]["outcome"]["evidence"]}}]) == []


def test_an_entry_cannot_be_built_without_its_rule():
    import pytest

    with pytest.raises(ValueError):
        sq._entry("", _row(), {"repo": "graeae-hive"})


# ---------------------------------------------------------------------------
# The disposition loop actually raises these questions (the wiring, not just
# the pure decider): the retired supervisor has no other caller.
# ---------------------------------------------------------------------------


def test_the_runner_raises_questions_from_the_disposition_decider(monkeypatch):
    from hive.cp import runner

    monkeypatch.delenv(runner.SUPERVISOR_QUESTIONS_ENV, raising=False)
    row = _row(result={"doctor_next": {"reason": "needs_human", "owner": "operator"}})
    out = runner.supervisor_question_decisions([row], now=NOW)
    assert [entry["action"] for entry in out] == ["ask_human"]
    assert out[0]["job_id"] == row["id"]
    assert out[0]["outcome"]["evidence"]["trigger"] == "needs_human"

    # a row the disposition loop already decided this tick is never asked twice
    assert runner.supervisor_question_decisions([row], now=NOW, already=out) == []

    # the kill switch turns the questions off without touching anything else
    monkeypatch.setenv(runner.SUPERVISOR_QUESTIONS_ENV, "0")
    assert runner.supervisor_question_decisions([row], now=NOW) == []
    monkeypatch.setenv(runner.SUPERVISOR_QUESTIONS_ENV, "1")
    assert len(runner.supervisor_question_decisions([row], now=NOW)) == 1


def test_a_broken_port_never_stops_the_tick(monkeypatch):
    from hive.cp import runner

    monkeypatch.delenv(runner.SUPERVISOR_QUESTIONS_ENV, raising=False)

    def boom(*_a, **_kw):
        raise RuntimeError("port down")

    monkeypatch.setattr(runner.supervisor_questions, "decide", boom)
    assert runner.supervisor_question_decisions([_row()], now=NOW) == []


def test_decide_disposition_appends_supervisor_questions():
    """The questions ride the disposition decisions (the only loop that reads them)."""
    import inspect

    from hive.cp import runner

    source = inspect.getsource(runner.decide_disposition)
    assert "supervisor_question_decisions(" in source


def test_a_row_the_deployer_restart_already_decided_is_not_asked_again(monkeypatch):
    """The dedup reads the ROW, not the job_id: a restart decision is keyed restart:<host>:<unit>."""
    from hive.cp import runner, verify_deploy

    monkeypatch.delenv(runner.SUPERVISOR_QUESTIONS_ENV, raising=False)
    row = _row(result={"doctor_next": {"reason": "needs_human", "owner": "operator"}})
    assert len(runner.supervisor_question_decisions([row], now=NOW)) == 1  # would be asked

    # the same row, decided this tick as a restart: its job_id is NOT the row id
    [restart] = verify_deploy.decide_restarts(
        [
            {
                "job_id": row["id"],
                "result": {"restart": {"host": "hydra", "service": "hive-worker"}},
            }
        ],
        env={"HIVE_CP_RESTART_ALLOWED_UNITS": "hydra:hive-worker"},
    )
    assert restart["job_id"] == "restart:hydra:hive-worker"
    assert restart["job_id"] != row["id"]

    assert runner.supervisor_question_decisions([row], now=NOW, already=[restart]) == []

    # a decision for a DIFFERENT row must not silence this one
    other = verify_deploy.decide_restarts(
        [{"job_id": _v7(), "result": {"restart": {"host": "hydra", "service": "hive-worker"}}}],
        env={"HIVE_CP_RESTART_ALLOWED_UNITS": "hydra:hive-worker"},
    )
    assert len(runner.supervisor_question_decisions([row], now=NOW, already=other)) == 1


def test_a_no_doctor_next_row_with_work_in_flight_is_not_asked(monkeypatch):
    """RULE_NO_NEXT honours the same in-flight rule as RULE_STALLED."""
    from hive.cp import supervisor_questions as sq

    old = NOW - 10 * 3600.0
    row = _row(old)
    row.pop("result", None)  # no doctor_next at all -> the no_next branch
    assert sq.trigger_for(row, now=NOW)[0] == sq.RULE_NO_NEXT

    busy = _row(old, status="running", claimed_by="worker-1")  # a sibling still working
    busy["parent_job_id"] = row["id"]  # ... that belongs to this row
    board = {busy["id"]: busy, row["id"]: row}
    assert sq.trigger_for(row, now=NOW, board=board) is None
    assert [e for e in sq.decide([row, busy], now=NOW) if e["job_id"] == row["id"]] == []
    # ... and without the sibling the row is asked again
    assert [e for e in sq.decide([row], now=NOW) if e["rule"] == sq.RULE_NO_NEXT] != []


def test_rows_sharing_an_id_are_each_considered_once(monkeypatch):
    """A board keyed by id must not swallow a second row with the same (or no) id."""
    from hive.cp import supervisor_questions as sq

    old = NOW - 10 * 3600.0
    result = {"doctor_next": {"reason": "needs_human", "owner": "operator"}}
    a = _row(old, result=result)
    b = dict(_row(old, result=result))
    b["id"] = a["id"]  # literally the same id, a different row
    assert b["id"] == a["id"]
    out = sq.decide([a, b], now=NOW)
    assert len(out) == 2  # both rows asked, not collapsed to one

    blank_a = {"status": "needs-review", "result": result}
    blank_b = {"status": "needs-review", "result": result}
    assert len(sq.decide([blank_a, blank_b], now=NOW)) == 2


def test_the_dedup_compares_rows_on_both_sides(monkeypatch):
    """A decision whose row differs from its job_id suppresses exactly that row's question."""
    from hive.cp import runner

    monkeypatch.delenv(runner.SUPERVISOR_QUESTIONS_ENV, raising=False)
    row = _row(result={"doctor_next": {"reason": "needs_human", "owner": "operator"}})
    # a decision that keys a unit but names the row in inputs (a restart's shape)
    decision = {"job_id": "restart:hydra:hive-worker", "action": "restart_service", "inputs": {"row_id": row["id"]}}
    assert runner.supervisor_question_decisions([row], now=NOW, already=[decision]) == []


def test_a_zero_started_at_is_an_age_not_unknown():
    """``age_h`` guards on ``is not None``: a falsy-but-real 0 timestamp is still an age.

    ``_row_started`` returns ``None`` for an unreadable row and a float otherwise;
    the falsy ``0.0`` must not be folded back into "unknown" (which would make the
    row silently un-askable).
    """
    from hive.cp import supervisor_questions as sq

    rid = _v7()  # a v7 id: its own timestamp wins over the fields
    assert sq._row_started({"id": rid, "started_at": 0}) == sq._row_started({"id": rid})
    # a row with no readable time at all is "unknown", and stays un-askable
    assert sq._row_started({"id": "", "started_at": 0}) is None

    row = {"id": "", "status": "needs-review", "started_at": 0}
    assert sq.trigger_for(row, now=NOW) is None  # unknown age: no question
    # and a genuinely old row does ask, with a numeric age in the evidence
    old = _row(NOW - 10 * 3600.0)
    old.pop("result", None)
    rule, evidence = sq.trigger_for(old, now=NOW)
    assert rule == sq.RULE_NO_NEXT
    assert isinstance(evidence["age_hours"], float) and evidence["age_hours"] >= 9.0
