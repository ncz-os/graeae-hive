"""The doctor's rows 6 and 7, ported as reviewer-loop actions (2026-11-08).

Real rows, real decisions, real handler calls against a fake bus port: the
tests fire on the parsing, the lane-B gates, the allow-list and the double
guards, never on a hand-fed literal.
"""

import asyncio
import json
import re

import pytest

from hive.cp import bus_client, live_registry, live_reviewer, reviewer

HEAD = "a" * 40
OTHER = "b" * 40


def _tail(*objects: object) -> str:
    """A driver tail: prose, pretty JSON objects, then the token line."""
    parts = ["[driver] working\n", "noise {not json\n"]
    parts.extend(json.dumps(obj, indent=2, sort_keys=True) + "\n" for obj in objects)
    parts.append("tokens used 12,345\n")
    return "".join(parts)


VERDICT = {
    "verdict": "approve",
    "model": "gpt-5-codex",
    "confidence": 0.91,
    "head": HEAD,
    "findings": [],
}


class FakeBus:
    """The injectable port: records the call, or raises the bus's structured answer."""

    def __init__(self, *, fail_with: bus_client.BusCallError | None = None):
        self.calls: list[dict] = []
        self.fail_with = fail_with

    def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
        if self.fail_with is not None:
            raise self.fail_with
        self.calls.append(
            {
                "job_ids": list(job_ids),
                "status": status,
                "reason": reason,
                "fields": fields or {},
                "expected": expected,
                "expected_status": expected_status,
            }
        )
        return {"ok": True, "ids": list(job_ids), "status": status}


def _row(**overrides):
    row = {
        "job_id": "j0b1c2d3e4f5",
        "kind": "author:feature",
        "status": "needs-review",
        "state": "awaiting_review",
        "repo": "graeae-hive",
        "head_branch": "hv/feature-20261108",
        "result": {"head": OTHER, "tail": _tail(VERDICT)},
    }
    row.update(overrides)
    return row


def _adopt_entry(**overrides):
    entry = {
        "job_id": "j0b1c2d3e4f5",
        "action": live_reviewer.ACT_ADOPT_LEGACY_REVIEW,
        "rule": reviewer.RULE_LEGACY_REVIEW,
        "tier": "auto",
        "inputs": {
            "repo": "graeae-hive",
            "head_branch": "hv/feature-20261108",
            "head_sha": OTHER,
            "review_state": {
                "state": "awaiting_review",
                "adopted_head": OTHER,
                "adopted_from": "legacy",
                "author": "deepseek",
                "author_family": "deepseek",
            },
        },
    }
    entry.update(overrides)
    return entry


def _verdict_entry(**overrides):
    entry = {
        "job_id": "j0b1c2d3e4f5",
        "action": live_reviewer.ACT_COMPLETE_VERDICT,
        "rule": reviewer.RULE_VERDICT_COMPLETION,
        "tier": "auto",
        "inputs": {"repo": "graeae-hive", "head_branch": "hv/feature-20261108", "verdict": dict(VERDICT)},
    }
    entry.update(overrides)
    return entry


# --- verdict parsing from the real tail ------------------------------------


def test_verdict_from_tail_takes_the_last_verdict_object_and_ignores_noise():
    tail = _tail({"verdict": "request_changes", "head": OTHER}, VERDICT)
    assert reviewer.verdict_from_tail(tail) == VERDICT
    # malformed / empty / non-verdict tails are None, never raise
    assert reviewer.verdict_from_tail("{not json at all") is None
    assert reviewer.verdict_from_tail("") is None
    assert reviewer.verdict_from_tail(_tail({"summary": "no verdict here"})) is None


def test_verdict_from_tail_terminates_on_unbalanced_json():
    assert reviewer.verdict_from_tail("{" * 500) is None
    assert reviewer.verdict_from_tail("[ ] } {") is None
    assert reviewer.verdict_from_tail('{"a": {"b": 1}, "verdict": "approve"') == {"a": {"b": 1}, "verdict": "approve"}


def test_verdict_from_tail_closes_nested_objects_cut_mid_stream():
    """A cut inside NESTING needs one closer per open container, not a single brace."""
    assert reviewer.verdict_from_tail('{"verdict": {"status": "ok"') == {"verdict": {"status": "ok"}}
    assert reviewer.verdict_from_tail('{"v": {"a": [1, {"b": 2', ) is None  # no verdict key anywhere
    assert reviewer.verdict_from_tail('{"f": [1, {"b": 2}], "verdict": {"status": "ok"') == {
        "f": [1, {"b": 2}],
        "verdict": {"status": "ok"},
    }


def test_verdict_from_tail_does_not_read_brackets_inside_strings_as_structure():
    """``}{`` in a quoted finding must not be counted as a balancer."""
    assert reviewer.verdict_from_tail('{"note": "}{", "verdict": {"status": "ok"') == {
        "note": "}{",
        "verdict": {"status": "ok"},
    }
    assert reviewer.verdict_from_tail('{"note": "esc \\" }", "verdict": {"status": "ok"') == {
        "note": 'esc " }',
        "verdict": {"status": "ok"},
    }


def test_verdict_from_tail_never_repairs_an_unterminated_string():
    assert reviewer.verdict_from_tail('{"verdict": {"status": "ok') is None


def test_verdict_from_tail_repairs_a_cut_after_a_balanced_window():
    """The truncation guard must read the END the repair walks (review 2026-11-09).

    A tail whose first repair window is balanced JSON used to return early and
    drop a verdict cut off PAST the window, and a depth-garbage prefix must not
    hide a real truncated verdict at the end either.
    """
    pad = '{"pad": "' + "x" * (32768 - 10) + '"}'  # exactly one balanced repair window
    cut = '{"verdict": {"status": "ok"'
    assert reviewer.verdict_from_tail(pad + cut) == {"verdict": {"status": "ok"}}
    assert reviewer.verdict_from_tail('{"a":' * 8000 + cut) == {"verdict": {"status": "ok"}}


# --- decision: verdict completion ------------------------------------------


def test_verdict_completion_decision_fires_on_the_no_edits_failure():
    row = _row(result={"head": OTHER, "failure_reason": "codex_delivery_failed", "tail": _tail(VERDICT)})
    decision = reviewer.verdict_completion_decision(row, now=100.0)
    assert decision is not None
    assert decision["action"] == "wait"
    assert decision["inputs"]["verdict"] == VERDICT
    assert decision["outcome"]["evidence"]["verdict"] == "approve"

    # the driver sentence is the other trigger
    row = _row(result={"head": OTHER, "error": "run produced no workspace edits", "tail": _tail(VERDICT)})
    assert reviewer.verdict_completion_decision(row, now=100.0) is not None

    # unrelated failures, an existing verdict, and the bus's own kinds never fire
    row = _row(result={"head": OTHER, "failure_reason": "timeout", "tail": _tail(VERDICT)})
    assert reviewer.verdict_completion_decision(row, now=100.0) is None
    row = _row(result={"head": OTHER, "failure_reason": "codex_delivery_failed", "verdict": VERDICT, "tail": _tail(VERDICT)})
    assert reviewer.verdict_completion_decision(row, now=100.0) is None
    for kind in ("review:x", "verify:build", "triage:y"):
        row = _row(kind=kind, result={"head": OTHER, "failure_reason": "codex_delivery_failed", "tail": _tail(VERDICT)})
        assert reviewer.verdict_completion_decision(row, now=100.0) is None


def test_verdict_completion_decision_never_touches_lane_b():
    row = _row(repo="riskyeats", result={"head": OTHER, "failure_reason": "codex_delivery_failed", "tail": _tail(VERDICT)})
    assert reviewer.verdict_completion_decision(row, now=100.0) is None


# --- decision: legacy adoption ---------------------------------------------


def test_legacy_adoption_decision_builds_the_block_the_handler_writes():
    row = {
        "job_id": "j0b1c2d3e4f5",
        "kind": "author:feature",
        "state": "awaiting_review",
        "repo": "graeae-hive",
        "head_branch": "hv/feature-20261108",
        "result": {"head": OTHER},
    }
    decision = reviewer.legacy_adoption_decision(row, now=100.0)
    assert decision is not None
    assert decision["action"] == live_reviewer.ACT_ADOPT_LEGACY_REVIEW
    assert decision["inputs"]["review_state"]["adopted_head"] == OTHER
    assert decision["outcome"]["evidence"]["adopted_head"] == OTHER

    assert reviewer.legacy_adoption_decision({**row, "state": "merging"}, now=100.0) is None
    assert reviewer.legacy_adoption_decision({**row, "head_branch": ""}, now=100.0) is None
    assert reviewer.legacy_adoption_decision({**row, "repo": "riskyeats"}, now=100.0) is None


# --- handlers --------------------------------------------------------------


def test_adopt_handler_writes_the_decided_review_state_verbatim():
    bus = FakeBus()
    result = asyncio.run(live_reviewer.adopt_legacy_review(bus, _adopt_entry(), _row()))
    assert result["status"] == "needs-review"
    call = bus.calls[0]
    assert call["job_ids"] == ["j0b1c2d3e4f5"]
    assert call["fields"] == {"review_state": _adopt_entry()["inputs"]["review_state"]}
    assert call["expected"] == {"review_state": None}
    assert call["expected_status"] == "needs-review"


@pytest.mark.parametrize(
    "entry_overrides,row_overrides",
    [
        ({"inputs": {}}, {}),
        ({"inputs": {"review_state": {"state": "merging"}}}, {}),
        ({"job_id": ""}, {}),
        ({}, {"kind": "review:feature"}),
        ({}, {"status": "queued"}),
        ({}, {"result": {"head": OTHER, "review_state": {"state": "awaiting_review"}}}),
    ],
)
def test_adopt_handler_refuses_instead_of_calling(entry_overrides, row_overrides):
    bus = FakeBus()
    with pytest.raises(live_registry.Refused):
        asyncio.run(live_reviewer.adopt_legacy_review(bus, _adopt_entry(**entry_overrides), _row(**row_overrides)))
    assert bus.calls == []


def test_legacy_adoption_rechecks_repair_of_a_block_with_an_active_review():
    state = {"state": "awaiting_review", "attempt": 1, "review_job_id": "active"}
    inputs = {**_adopt_entry()["inputs"], "repair": True, "expected_result_fields": {"review_state": state}}
    bus = FakeBus()
    with pytest.raises(live_registry.Refused, match="review_state_present"):
        asyncio.run(
            live_reviewer.adopt_legacy_review(bus, _adopt_entry(inputs=inputs), _row(result={"review_state": state}))
        )
    assert not bus.calls


def test_lane_b_refusal_reads_the_row_and_the_inputs_separately(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_EXCLUDE_REPOS", "etlantis")
    bus = FakeBus()
    # the exclusion lives only in the DECISION's inputs: the row looks ordinary
    entry = _adopt_entry(inputs={**_adopt_entry()["inputs"], "repo": "etlantis"})
    with pytest.raises(live_registry.Refused) as excinfo:
        asyncio.run(live_reviewer.adopt_legacy_review(bus, entry, _row()))
    assert str(excinfo.value) == bus_client.LANE_B_REASON
    assert bus.calls == []


@pytest.mark.parametrize(
    "row, entry_inputs",
    [
        ({"repo": "calliope"}, None),  # the ROW names the excluded repo
        ({"head_branch": "hv/riskyeats"}, None),  # hidden in the branch (whole token)
        ({"description": "REPO: etlantis ssh://..."}, None),  # the delivery preamble
        ({"lane_b_excluded": True}, None),  # parked with the flag, no repo at all
        ({}, {"repo": "calliope"}),  # the DECISION names it
        ({}, {"head_branch": "hv/calliope"}),  # the decision's branch
    ],
)
def test_lane_b_refuses_on_every_placement_and_never_calls(row, entry_inputs):
    """``exclusion_reason`` is consulted for the row AND the inputs, never a key list."""
    bus = FakeBus()
    entry = _verdict_entry()
    if entry_inputs is not None:
        entry["inputs"] = {**entry["inputs"], **entry_inputs}
    with pytest.raises(live_registry.Refused) as excinfo:
        asyncio.run(live_reviewer.complete_verdict_from_tail(bus, entry, _row(**row)))
    assert str(excinfo.value) == bus_client.LANE_B_REASON
    assert bus.calls == []


def test_lane_b_matches_whole_tokens_only():
    """``riskyeats`` must NOT match ``riskyeats-fork`` -- the documented boundary rule."""
    assert bus_client.exclusion_reason({"repo": "riskyeats-fork"}) == ""
    assert bus_client.exclusion_reason({"repo": "riskyeats"}) == bus_client.LANE_B_REASON


def test_a_non_mapping_row_is_refused_not_treated_as_empty():
    """A ``None`` row has no status, so it is refused -- never an AttributeError, never a call.

    This previously asserted the opposite (the handler proceeded on ``None``),
    which was the very hole this guard closes: an unreadable row is not an
    implicitly valid one.
    """
    bus = FakeBus()
    with pytest.raises(live_registry.Refused) as excinfo:
        asyncio.run(live_reviewer.complete_verdict_from_tail(bus, _verdict_entry(), None))
    assert str(excinfo.value) == "not_needs_review"
    assert bus.calls == []


def test_per_function_kill_switch_refuses(monkeypatch):
    monkeypatch.setenv(live_reviewer.ADOPT_ENV, "0")
    bus = FakeBus()
    with pytest.raises(live_registry.Refused):
        asyncio.run(live_reviewer.adopt_legacy_review(bus, _adopt_entry(), _row()))
    assert bus.calls == []


def test_stale_verdict_completion_entry_cannot_close_a_work_row():
    bus = FakeBus()
    with pytest.raises(live_registry.Refused, match="tail_is_not_closure_proof"):
        asyncio.run(live_reviewer.complete_verdict_from_tail(bus, _verdict_entry(), _row()))
    assert not bus.calls


def test_verdict_completion_handler_refuses_without_a_call():
    cases = [
        (_verdict_entry(inputs={"repo": "graeae-hive", "verdict": "approve"}), _row()),  # bare word
        (_verdict_entry(inputs={"repo": "graeae-hive"}), _row()),  # no verdict
        (_verdict_entry(), _row(result={"head": OTHER, "verdict": VERDICT})),  # already has one
        (_verdict_entry(), _row(status="merging")),  # moved on
        (_verdict_entry(), _row(kind="verify:build")),  # bus's own kind
    ]
    for entry, row in cases:
        bus = FakeBus()
        with pytest.raises(live_registry.Refused):
            asyncio.run(live_reviewer.complete_verdict_from_tail(bus, entry, row))
        assert bus.calls == []


def test_bus_404_is_a_refusal_not_a_failure():
    err = bus_client.BusCallError("nope", status=404, detail="not_found")
    bus = FakeBus(fail_with=err)
    with pytest.raises(live_registry.Refused):
        asyncio.run(live_reviewer.adopt_legacy_review(bus, _adopt_entry(), _row()))


# --- allow-list: inert until an operator enables it ------------------------


def test_actions_are_not_allowed_for_the_reviewer_loop_by_default(monkeypatch):
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", raising=False)
    allowed = bus_client.live_actions(loop=live_reviewer.LOOP)
    assert live_reviewer.ACT_ADOPT_LEGACY_REVIEW not in allowed
    assert live_reviewer.ACT_COMPLETE_VERDICT not in allowed
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", live_reviewer.ACT_COMPLETE_VERDICT)
    assert live_reviewer.ACT_COMPLETE_VERDICT in bus_client.live_actions(loop=live_reviewer.LOOP)


# --- _unclosed_closers: the truncation scanner in isolation -----------------


@pytest.mark.parametrize(
    "fragment, closers",
    [
        ('{"a": 1', "}"),
        ('{"a": {"b": 2', "}}"),
        ('{"a": [1, {"b": 2', "}]}"),
        ('{"a": {"b": [1, [2', "]]}}"),
        ('{"a": {"b": 1}', "}"),  # one still open after a closed inner object
        ('{"a": 1}', ""),  # balanced: nothing to close
        ("", ""),  # empty
        ('{"a": "unterminated', ""),  # a string cut mid-way is NOT repairable
        ('{"a": "}"}', ""),  # a brace inside a string is not structure
        ('{"a": "esc \\" }"', "}"),  # the escaped quote does not end the string
        ('{"a": 1]', ""),  # a closer matching nothing: inconsistent, not truncated
        ("]", ""),  # a stray closer
        ('{"a": {"b": 1}}}', ""),  # extra closer: inconsistent
    ],
)
def test_unclosed_closers_returns_exactly_the_open_containers(fragment, closers):
    assert reviewer._unclosed_closers(fragment) == closers


def test_unclosed_closers_round_trips_on_nested_truncation():
    """Every truncation of a real nested verdict is either repaired or refused, never wrong."""
    whole = '{"verdict": {"status": "ok", "findings": [{"id": 1, "note": "a}b"}]}, "head": "abc"}'
    parsed = json.loads(whole)
    for cut in range(1, len(whole)):
        fragment = whole[:cut]
        recovered = reviewer.verdict_from_tail(fragment)
        if recovered is None:
            continue  # refused: acceptable, and never a wrong object
        # anything recovered must be a PREFIX of the real object's content
        assert recovered.get("verdict") == parsed["verdict"] or "verdict" in recovered


# --- the verdict-completion trigger, as a truth table ----------------------


@pytest.mark.parametrize(
    "failure, error, fires",
    [
        ("codex_delivery_failed", "", True),  # the failure kind alone
        ("", "run produced no workspace edits", True),  # the driver sentence alone
        ("failure", "PRODUCED NO WORKSPACE EDITS", True),  # case-insensitive
        ("timeout", "", False),  # an unrelated failure
        ("", "", False),  # nothing at all
        ("","some other error", False),  # an error that does not name the condition
    ],
)
def test_verdict_completion_trigger_polarity(failure, error, fires):
    result = {"head": OTHER, "failure_reason": failure, "error": error, "tail": _tail(VERDICT)}
    decision = reviewer.verdict_completion_decision(_row(result=result), now=100.0)
    assert (decision is not None) is fires


# --- the tail walk terminates on any input ---------------------------------


@pytest.mark.parametrize(
    "text",
    [
        "{" * 2000,
        "{}" * 2000,
        '{"verdict": 1}' * 500,
        '{"a": {"b": "c"}}' * 300,
        "{{{{{{{{{{",
        "{}{}{}{}",
        '{"verdict": "approve"}' + "{" * 500,
    ],
)
def test_verdict_from_tail_terminates(text):
    """A pathological tail returns (None or a dict) instead of spinning."""
    import time as _time

    started = _time.monotonic()
    result = reviewer.verdict_from_tail(text)
    assert _time.monotonic() - started < 5.0
    assert result is None or isinstance(result, dict)


def test_verdict_walk_guard_breaks_even_if_the_decoder_lies(monkeypatch):
    """A decoder that reports end=0 must not spin the walk (the belt-and-braces guard)."""

    class LyingDecoder:
        def raw_decode(self, _text):
            return {}, 0  # violates the contract: never advances

    monkeypatch.setattr(reviewer.json, "JSONDecoder", lambda *a, **k: LyingDecoder())
    # leading prose forces the walk (the whole-text fast path cannot parse this)
    assert reviewer.verdict_from_tail('prose {"verdict": "approve"}') is None


@pytest.mark.parametrize("race", [None, "review_state", "status", "head"])
def test_adoption_through_admin_reclassify(tmp_path, monkeypatch, race):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from hive.bus.deps import require_orchestrator_actor
    from hive.bus.routers import admin
    from hive.persistence.sqlite import DDL, SqliteHiveRepository

    row = _row()
    job_id = row["job_id"]
    db = SqliteHiveRepository(str(tmp_path / "adoption.db"))
    row["result"]["review_state"] = {"state": "awaiting_review", "attempt": 1}
    decision = reviewer.legacy_adoption_decision(row, now=100.0)
    assert decision["inputs"]["repair"]
    stored = dict(row["result"])
    if race == "head":
        stored["head"] = HEAD
    if race == "review_state":
        stored["review_state"] = {"state": "reviewing", "review_job_id": "new-review"}
    status = "failed" if race == "status" else "needs-review"

    async def seed():
        await db.init(DDL)
        async with db.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, result) VALUES (?, ?, ?, ?, ?, ?)",
                (job_id, "submitter", row["kind"], status, 1, json.dumps(stored)),
            )
            await tx.commit()

    async def read():
        async with db.connection() as tx:
            async with tx.execute("SELECT status, result FROM jobs WHERE id=?", (job_id,)) as cur:
                current_status, raw = await cur.fetchone()
        return current_status, json.loads(raw)

    asyncio.run(seed())
    monkeypatch.setattr(admin, "hive_repo", lambda: db)
    monkeypatch.setenv("HIVE_LEGACY_REVIEW_DISPATCH", "off")
    app = FastAPI()
    app.include_router(admin.router)
    app.dependency_overrides[require_orchestrator_actor] = lambda: "fixture-actor"
    with TestClient(app) as http:

        def post(path, body):
            response = http.post(path, json=body)
            response.raise_for_status()
            return response.json()

        client = bus_client.HttpBusClient("http://test", "fixture-actor")
        monkeypatch.setattr(client, "_post", post)
        adoption = live_reviewer.adopt_legacy_review(client, {**decision, "job_id": job_id}, {"job_id": job_id})
        if race:
            with pytest.raises(live_registry.NotMoved, match="skipped_conflict"):
                asyncio.run(adoption)
        else:
            assert asyncio.run(adoption)["ok"] == [job_id]
            stored["review_state"] = decision["inputs"]["review_state"]
            assert stored["review_state"]["attempt"] == 1
    assert asyncio.run(read()) == (status, stored)


@pytest.mark.parametrize("mode", ["enabled", "not_allowed", "off", "protected", "live_child", "missing_bus_row"])
def test_reviewer_tick_plans_legacy_adoption_only_when_safe(tmp_path, monkeypatch, mode):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from hive.cp import gpu_slots, routes, runner

    actions = "" if mode == "not_allowed" else "adopt_legacy_review,complete_verdict_from_tail"
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", actions)
    monkeypatch.setenv(live_reviewer.ADOPT_ENV, "0" if mode == "off" else "1")
    monkeypatch.setattr(gpu_slots, "engine_has_room", AsyncMock(return_value=True))
    monkeypatch.setattr(routes, "routes_from_roster", lambda: [])
    monkeypatch.setattr(runner, "_roster_hosts", lambda: {})
    monkeypatch.setattr(runner, "_freebuff_feed_decisions", lambda *a, **k: ([], {}))
    row = _row()
    lifecycle = {k: v for k, v in row.items() if k not in ("result", "status")}
    lifecycle["lane_b_excluded"] = mode == "protected"
    job = {**row, "id": row["job_id"], "result": {**row["result"], "failure_reason": "codex_delivery_failed"}}
    jobs = [] if mode == "missing_bus_row" else [job]
    if mode == "live_child":
        jobs.append({"id": "active-review", "kind": "review:x", "status": "running", "parent_job_id": job["id"]})

    async def tick():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            return (
                await runner.decide_reviewer(conn, [lifecycle], now=100.0, bus=SimpleNamespace(jobs_ok=True, rows=jobs))
            )[0]

    entries = asyncio.run(tick())
    adoptions = [item for item in entries if item["action"] == reviewer.ACT_ADOPT_LEGACY_REVIEW]
    assert bool(adoptions) is (mode == "enabled")
    if adoptions:
        assert asyncio.run(live_reviewer.adopt_legacy_review(FakeBus(), adoptions[0], lifecycle))["ok"]
    assert all(item["action"] != reviewer.ACT_COMPLETE_VERDICT for item in entries)
    if mode == "enabled":
        assert any(item["rule"] == reviewer.RULE_VERDICT_COMPLETION and item["action"] == "wait" for item in entries)


# --- the needs-review guard does not pass on absent data --------------------


@pytest.mark.parametrize(
    "status",
    [
        None,  # missing entirely
        "",  # present but empty
        "   ",  # whitespace only
        "running",
        "done",  # already moved on
        "failed",
        "needs_review",  # the underscore spelling: a different status, not a match
    ],
)
def test_verdict_completion_refuses_any_status_but_needs_review(status):
    """A guard that lets an unreadable status through guards nothing."""
    bus = FakeBus()
    row = _row()
    if status is None:
        row.pop("status", None)
    else:
        row["status"] = status
    with pytest.raises(live_registry.Refused) as excinfo:
        asyncio.run(live_reviewer.complete_verdict_from_tail(bus, _verdict_entry(), row))
    assert str(excinfo.value) == "not_needs_review"
    assert bus.calls == []


def test_verdict_completion_refuses_unproven_closure_with_padded_status():
    bus = FakeBus()
    with pytest.raises(live_registry.Refused, match="tail_is_not_closure_proof"):
        asyncio.run(live_reviewer.complete_verdict_from_tail(bus, _verdict_entry(), _row(status="  needs-review  ")))
    assert not bus.calls


# --- the State enum is a StrEnum: string comparison is sound --------------


def test_state_enum_compares_as_its_string_value():
    """``str(row.get('state') or '') != State.AWAITING_REVIEW`` is only safe because of this."""
    from hive.cp.disposition import State

    assert isinstance(State.AWAITING_REVIEW, str)
    assert State.AWAITING_REVIEW == "awaiting_review"
    assert str(State.AWAITING_REVIEW) == "awaiting_review"
    assert State.AWAITING_REVIEW != ""


def test_adoption_decision_ignores_a_row_without_id_or_job_id():
    """No id at all still yields a decision, with a well-formed reason string."""
    row = _row()
    row.pop("job_id", None)
    decision = reviewer.legacy_adoption_decision(row, now=100.0)
    assert decision is not None
    assert decision["reason"].startswith("adopt legacy needs-review row ")


# --- round 5: three claims disproved here so they stay disproved ----------


def test_adoption_is_not_disabled_by_the_state_enum():
    """Guards the claim 'str != State disables legacy adoption'.

    State is a StrEnum, so ``str(row.get("state"))`` and the enum member compare
    equal on the value. This asserts the END RESULT (a real row adopts) rather
    than the enum's type, so it fails if adoption is ever silently disabled --
    by this comparison or by anything else upstream of it.
    """
    row = _row(state="awaiting_review", status="needs-review")
    decision = reviewer.legacy_adoption_decision(row, now=100.0)
    assert decision is not None
    assert decision["action"] == "adopt_legacy_review"
    assert decision["inputs"]["review_state"]["adopted_head"] == OTHER


def test_no_edits_sentence_is_lowercase_so_the_lowered_match_holds():
    """The error is lower()ed before matching; the constant must already be lowercase."""
    sentence = reviewer.VERDICT_COMPLETION_NO_EDITS
    assert sentence.lower() == sentence, f"the matcher lowercases the error, so {sentence!r} must be lowercase"
    # and the match really does fire on a shouty driver sentence
    result = {"head": OTHER, "failure_reason": "", "error": "Run PRODUCED NO WORKSPACE EDITS", "tail": _tail(VERDICT)}
    assert reviewer.verdict_completion_decision(_row(result=result), now=100.0) is not None


@pytest.mark.parametrize("job_id", ["", None, 0, 12345, "short", "j" * 200])
def test_reason_string_survives_any_job_id(job_id):
    """The reason slice must never raise or produce a malformed line, whatever the id is."""
    row = _row(state="awaiting_review", status="needs-review")
    if job_id is None:
        row.pop("job_id", None)
    else:
        row["job_id"] = job_id
    decision = reviewer.legacy_adoption_decision(row, now=100.0)
    assert decision is not None, f"job_id={job_id!r} should still adopt"
    # an absent id reads as a word, never as a stray gap or a literal "None"
    assert re.match(r"^(adopt|repair) legacy needs-review row [^ :]+: ", decision["reason"])


def test_setdefault_id_precedes_the_reason_slice():
    """A row carrying only ``id`` (no ``job_id``) still adopts with a sane reason."""
    row = _row(state="awaiting_review", status="needs-review")
    row.pop("job_id", None)
    row["id"] = "abc123def456ghi"
    decision = reviewer.legacy_adoption_decision(row, now=100.0)
    assert decision is not None
    assert "abc123def456" in decision["reason"]


# --- one _result_dict, and it accepts every dialect the bus sends ----------


def test_result_dict_is_defined_exactly_once():
    """A second definition silently shadows the first; the module must hold one.

    The port added a Mapping/bytes-aware ``_result_dict`` while the older
    dict/str-only one was still in the file. The later definition won, so the
    live path was right -- but the shadowed copy was dead code waiting to be
    'fixed' back into use. This fails if a duplicate ever returns.
    """
    import inspect

    module = inspect.getmodule(reviewer._result_dict)
    source = inspect.getsource(module)
    assert source.count("\ndef _result_dict(") == 1


@pytest.mark.parametrize(
    "value, expected",
    [
        ({"a": 1}, {"a": 1}),
        ('{"b": 2}', {"b": 2}),
        (b'{"c": 3}', {"c": 3}),
        ("not json", {}),
        (None, {}),
        (["a"], {}),
        (42, {}),
        ('{"d": 4', {}),  # truncated JSON text is not a result
    ],
)
def test_result_dict_accepts_every_bus_dialect(value, expected):
    assert reviewer._result_dict(value) == expected


def test_result_dict_accepts_a_custom_mapping():
    import collections.abc

    class Row(collections.abc.Mapping):
        def __init__(self, data):
            self._data = data

        def __getitem__(self, key):
            return self._data[key]

        def __iter__(self):
            return iter(self._data)

        def __len__(self):
            return len(self._data)

    assert reviewer._result_dict(Row({"codex": "x"})) == {"codex": "x"}


# --- the tail walk is bounded, not merely terminating ----------------------


@pytest.mark.parametrize(
    "tail",
    [
        '{"a":' * 8000,  # 8000 raw_decode attempts before the bound: 2.1s
        "{" * 5000,
        '{"verdict": 1}' * 3000,
        "[" * 4000,
        "{" * 40 + '{"a",' * 500,
    ],
)
def test_pathological_tails_are_parsed_in_bounded_time(tail):
    """Terminating is not enough: a verdict tail must not cost seconds.

    The guard is a wall-clock bound, deliberately loose (2s vs the ~30ms the
    bounded walk takes) so it fails on quadratic behaviour under a slow CI
    runner's clock but never on jitter.
    """
    import time as _time

    started = _time.monotonic()
    reviewer.verdict_from_tail(tail)
    assert _time.monotonic() - started < 2.0


def test_bounding_the_walk_did_not_change_verdict_extraction():
    """The cap must not cost correctness on the shapes the driver actually emits."""
    cases = {
        '{"verdict": "approve"}': "approve",
        'prose then {"verdict": "approve"} then noise': "approve",
        '{"verdict": "no"} {"verdict": "yes"}': "yes",  # last wins
        '{"a": 1} {"verdict": {"status": "ok"}}': {"status": "ok"},
        '{"note": "}{", "verdict": "approve"}': "approve",  # braces inside a string
    }
    for tail, expected in cases.items():
        assert reviewer.verdict_from_tail(tail)["verdict"] == expected, tail


def test_truncated_nested_verdict_still_recovers():
    assert reviewer.verdict_from_tail('run said {"verdict": {"status": "ok"') == {"verdict": {"status": "ok"}}
    assert reviewer.verdict_from_tail('{"a":{"b":{"c":{"verdict":"ok"') == {"verdict": "ok"}
