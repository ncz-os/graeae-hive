"""The reviewer loop's live handler (2026-11-05, INBOX item 21 / TASK B).

The reviewer loop emits ``submit_review`` for a row awaiting review and picks
the route from the routes ledger. These tests pin what the handler does with
that entry: it asks the bus for the review through the review-dispatch path,
and it refuses (never calls) a row it must not touch -- lane B, an author-family
route, an entry with no route or no author, and a row the bus says already has
a review. A refusal is not a failure: the executor must record it as one and
spend no budget unit.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import bus_client, live_executor, live_registry, live_reviewer, runner

LOOP = "reviewer"
ACTION = "submit_review"


def _run(coro):
    return asyncio.run(coro)


def _entry(
    job_id: str = "j1",
    *,
    route: str = "cerberus-reviewer",
    family: str = "openai",
    authors: tuple[str, ...] = ("qwen38",),
    rule: str = "head_match",
) -> dict:
    return {
        "job_id": job_id,
        "rule": rule,
        "action": ACTION,
        "tier": "automatic",
        "inputs": {"route": route, "route_family": family, "authors": list(authors)},
        "outcome": {},
    }


class FakeClient:
    """Records the review calls; ``error`` is raised instead of answering."""

    def __init__(self, error: Exception | None = None):
        self.calls: list[tuple] = []
        self.error = error
        self.actor_urn = "urn:test"

    def submit_review(self, job_id, reviewer_route, reason):
        self.calls.append((job_id, reviewer_route, reason))
        if self.error is not None:
            raise self.error
        return {"ok": True, "review_job_id": "review-1"}


# ── registration ──────────────────────────────────────────────────────────


def test_the_reviewer_handler_is_registered():
    assert live_registry.handler_for(LOOP, ACTION) is live_reviewer.submit_review
    assert live_registry.has_handlers(LOOP) is True


# ── the success path ──────────────────────────────────────────────────────


def test_a_submit_asks_the_bus_for_the_review():
    client = FakeClient()
    out = _run(live_reviewer.submit_review(client, _entry(), {}))
    assert client.calls == [("j1", "cerberus-reviewer", "head_match")]
    assert out["review_job_id"] == "review-1"


# ── refusals: the handler must be safe on its own ─────────────────────────


def test_a_lane_b_row_is_refused_without_a_call():
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as exc:
        _run(
            live_reviewer.submit_review(
                client, _entry(), {"repo": "riskyeats", "head_branch": "riskyeats/hv-x"}
            )
        )
    assert str(exc.value) == bus_client.LANE_B_REASON
    assert client.calls == []


def test_an_author_family_route_is_refused_without_a_call():
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_reviewer.submit_review(client, _entry(family="alibaba"), {}))
    assert str(exc.value) == "author_family"
    assert client.calls == []


def test_an_anthropic_route_is_refused_even_for_a_local_author():
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_reviewer.submit_review(client, _entry(family="anthropic"), {}))
    assert str(exc.value) == "author_family"
    assert client.calls == []


def test_an_entry_without_a_route_is_refused():
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_reviewer.submit_review(client, _entry(route=""), {}))
    assert str(exc.value) == "no_reviewer_route"
    assert client.calls == []


def test_an_entry_without_an_author_is_refused():
    client = FakeClient()
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_reviewer.submit_review(client, _entry(authors=()), {}))
    assert str(exc.value) == "no_author"
    assert client.calls == []


def test_an_existing_review_is_refused():
    client = FakeClient(
        error=bus_client.BusCallError('HTTP 409 /v1/admin/jobs/review: {"detail":"review_exists"}')
    )
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_reviewer.submit_review(client, _entry(), {}))
    assert str(exc.value) == "review_exists"


def test_a_structured_409_detail_is_refused():
    """The client carries status/detail; a real refusal needs no message parsing."""
    client = FakeClient(
        error=bus_client.BusCallError(
            "HTTP 409 /v1/admin/jobs/review: {...}", status=409, detail="review_exists"
        )
    )
    with pytest.raises(live_registry.Refused) as exc:
        _run(live_reviewer.submit_review(client, _entry(), {}))
    assert str(exc.value) == "review_exists"


def test_a_500_with_a_refusal_word_in_its_body_is_still_a_failure():
    """A failure that happens to echo 'review_exists' must not be read as a refusal."""
    client = FakeClient(
        error=bus_client.BusCallError("HTTP 500 /v1/admin/jobs/review: 'review_exists' bug", status=500)
    )
    with pytest.raises(bus_client.BusCallError):
        _run(live_reviewer.submit_review(client, _entry(), {}))


def test_any_other_bus_error_is_a_failure_not_a_refusal():
    client = FakeClient(error=bus_client.BusCallError("HTTP 500 /v1/admin/jobs/review: boom"))
    with pytest.raises(bus_client.BusCallError):
        _run(live_reviewer.submit_review(client, _entry(), {}))


# ── the executor: a refusal costs nothing and is not a failure ────────────


async def _with_db(path: str, work):
    async with runner.sqlite_connection(path) as conn:
        await runner.ensure_schema(conn)
        await conn.commit()
        return await work(conn)


def _default_work(conn, entries, client, *, loop=LOOP):
    async def go():
        return await live_executor.execute(
            conn,
            entries,
            loop=loop,
            client=client,
            rows={entry["job_id"]: {} for entry in entries},
            budget=10,
            used=0,
            window_start=1_800_000_000.0 - 60,
            now=1_800_000_000.0,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )

    return go()


def test_a_handler_refusal_is_recorded_as_a_refusal_at_no_cost(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", ACTION)
    client = FakeClient(
        error=bus_client.BusCallError('HTTP 409 /v1/admin/jobs/review: {"detail":"review_exists"}')
    )
    out = _run(_with_db(str(tmp_path / "cp.db"), lambda conn: _default_work(conn, [_entry()], client)))
    assert out["live_executed"] == 0
    assert out["live_failed"] == 0, "a refusal is not a failed call"
    assert out["live_refused"] == 1
    assert out["live_refusals"] == {"review_exists": 1}
    assert out["actions_in_window"] == 0, "a refusal spends no budget unit"


def test_a_successful_submit_is_live_and_spends_one_unit(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", ACTION)
    client = FakeClient()

    async def work(conn):
        return await live_executor.execute(
            conn,
            [_entry()],
            loop=LOOP,
            client=client,
            rows={"j1": {}},
            budget=10,
            used=0,
            window_start=1_800_000_000.0 - 60,
            now=1_800_000_000.0,
            cooldown_s=1800.0,
            record_decisions=runner.record_decisions,
            fail_cooldown_s_value=600.0,
        )

    out = _run(_with_db(str(tmp_path / "cp.db"), work))
    assert out["live_executed"] == 1
    assert out["live_failed"] == 0
    assert out["actions_in_window"] == 1
    assert client.calls and client.calls[0][0] == "j1"


def test_the_reviewer_action_is_not_allowed_without_its_own_allow_list(tmp_path, monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    monkeypatch.delenv("HIVE_CP_LIVE_ACTIONS_REVIEWER", raising=False)
    client = FakeClient()
    out = _run(_with_db(str(tmp_path / "cp.db"), lambda conn: _default_work(conn, [_entry()], client)))
    assert out["live_executed"] == 0
    assert out["live_refused"] == 1, "the gate refusal is recorded"
    assert out["live_refusals"].get("action_not_allowed:submit_review") == 1
    assert client.calls == []
