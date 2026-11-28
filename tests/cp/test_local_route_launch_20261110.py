"""Local reviewer routes are picked but never launch (orchestrator 2026-11-10 15:10Z).

The reviewer loop picked ``submit_review`` for rows the review dispatch
structurally refuses -- a review child, a triage report, a lane-B row, an empty
delivery, a row that moved on, an approval that already covers the delivered
head. The live submit answered 409 ``not_reviewable``, the executor recorded
the refusal in the dry_run record shape (an attempted call that raised records
``mode='dry_run'``), and the local routes -- picked first for the oldest rows,
the rows that can never launch -- burned every pick. CERBERUS had zero reviews
in 8 h while its picks read 40 -> 0.

The screen shares the dispatch's own predicates (``doctor_decline_paths``,
``review_queue.is_empty_delivery``, the dispatch's ``stale_review_reason``), so
a pick the loop makes is a pick the dispatch will take.

Side bug (same item): the routes ledger upsert refreshed only
``in_flight``/``updated_at``, so the board kept showing cerberus-reviewer =
gpt-oss-20b/openai/12 after the roster changed to devstral-small-2/mistral/4.
"""

from __future__ import annotations

import asyncio
from unittest import mock

from hive.cp import matrix, runner
from hive.cp import routes as cp_routes

SHA = "a" * 40
BASE = "b" * 40

ROSTER = [
    {
        "id": "r-muse",
        "model_id": "muse-spark-1.3",
        "family": "meta",
        "location": "hosted",
        "provider_id": "meta",
        "concurrency": 8,
        "flags": {"priority": 1},
    }
]


def _row(job_id, **extra):
    row = {
        "job_id": job_id,
        "state": "awaiting_review",
        "entered_at": 100.0,
        "repo": "installer",
        "head_branch": f"hv/{job_id}",
        "head_sha": SHA,
        "claimed_model": "deepseek-chat",
        "kind": "build:zeroclaw",
        "status": "needs-review",
    }
    row.update(extra)
    return row


class _Bus:
    """The production BusSnapshot shape: the job listing lives in ``rows``."""

    jobs_ok = True

    def __init__(self, jobs):
        self.rows = jobs
        self.jobs = jobs


def _decisions(tmp_path, rows, bus=None):
    from hive.cp.store import cp_connection

    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            with mock.patch.object(
                cp_routes,
                "routes_from_roster",
                lambda *a, **k: [cp_routes.route_from_roster(e, price_for=lambda m: None) for e in ROSTER],
            ):
                return await runner.decide_reviewer(conn, rows, now=1000.0, bus=bus)

    decisions, _reason = asyncio.run(go())
    return decisions


def _skips(decisions):
    return [d for d in decisions if d.get("rule") == runner.RULE_REVIEW_NOT_ELIGIBLE]


# ── the rows the dispatch structurally refuses are never picked ───────────


def test_a_review_child_row_is_never_picked_for_review(tmp_path):
    """A review child is evidence, not work: no route pick for a review of a review."""
    decisions = _decisions(tmp_path, [_row("01a1aaaa", kind="review:build:zeroclaw")])
    assert "submit_review" not in [d["action"] for d in decisions]
    [skip] = _skips(decisions)
    assert skip["action"] == "wait"
    assert skip["tier"] == "automatic"
    assert skip["inputs"]["skip_reason"] == "skipped_review_job"


def test_a_triage_row_is_never_picked_for_review(tmp_path):
    """Triage rows are remediation reports, not branches to review."""
    decisions = _decisions(tmp_path, [_row("01a1aaaa", kind="triage:review:build:zeroclaw")])
    assert "submit_review" not in [d["action"] for d in decisions]
    [skip] = _skips(decisions)
    assert skip["inputs"]["skip_reason"] == "skipped_triage_row"


def test_a_lane_b_row_is_never_picked_for_review(tmp_path):
    """Lane B's verdict is the owner's; no review path adopts or submits for it."""
    decisions = _decisions(tmp_path, [_row("01a1aaaa", head_branch="test/feature-x")])
    assert "submit_review" not in [d["action"] for d in decisions]
    [skip] = _skips(decisions)
    assert skip["inputs"]["skip_reason"] == "skipped_protected"


def test_an_empty_delivery_is_never_picked_for_review(tmp_path):
    """Nothing delivered: the author is rerun, never reviewed (the base-commit approve)."""
    job = {
        "id": "01a1aaaa",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "repo": "installer",
        "head_branch": "hv/01a1aaaa",
        "result": {"commits": [], "files_changed": [], "head_sha": SHA, "base_sha": SHA},
    }
    decisions = _decisions(tmp_path, [_row("01a1aaaa")], bus=_Bus([job]))
    assert "submit_review" not in [d["action"] for d in decisions]
    [skip] = _skips(decisions)
    assert skip["inputs"]["skip_reason"] == "skipped_empty_delivery"


def test_a_row_that_moved_on_is_never_picked_for_review(tmp_path):
    """The tick's own listing is the live status: a row that left needs-review/done takes no pick."""
    job = {
        "id": "01a1aaaa",
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "installer",
        "head_branch": "hv/01a1aaaa",
        "result": {"head_sha": SHA},
    }
    decisions = _decisions(tmp_path, [_row("01a1aaaa")], bus=_Bus([job]))
    assert "submit_review" not in [d["action"] for d in decisions]
    [skip] = _skips(decisions)
    assert skip["inputs"]["skip_reason"] == "moved_on"


def test_an_approval_covering_the_head_is_never_picked_for_review(tmp_path):
    """Evidence that already covers the delivered head: the dispatch reconciles, never re-asks."""
    job = {
        "id": "01a1aaaa",
        "kind": "build:zeroclaw",
        "status": "done",
        "repo": "installer",
        "head_branch": "hv/01a1aaaa",
        "result": {
            "head_sha": SHA,
            "review_evidence": {"review_job_id": "01a1bbbb", "verdict": {"verdict": "approve", "head": SHA}},
        },
    }
    decisions = _decisions(tmp_path, [_row("01a1aaaa")], bus=_Bus([job]))
    assert "submit_review" not in [d["action"] for d in decisions]
    [skip] = _skips(decisions)
    assert skip["inputs"]["skip_reason"] == "already_reviewed"


def test_a_stale_approval_is_still_re_reviewed(tmp_path):
    """A stale approval is a RE-REVIEW (INBOX 40): the screen must not hold it back."""
    job = {
        "id": "01a1aaaa",
        "kind": "build:zeroclaw",
        "status": "done",
        "repo": "installer",
        "head_branch": "hv/01a1aaaa",
        "result": {
            "head_sha": SHA,
            "review_evidence": {"review_job_id": "01a1bbbb", "verdict": {"verdict": "approve", "head": BASE}},
        },
    }
    decisions = _decisions(tmp_path, [_row("01a1aaaa")], bus=_Bus([job]))
    assert not _skips(decisions)
    assert "submit_review" in [d["action"] for d in decisions]


# ── the happy path is unchanged ──────────────────────────────────────────


def test_a_reviewable_author_row_still_picks_a_route(tmp_path):
    decisions = _decisions(tmp_path, [_row("01a1aaaa")])
    assert not _skips(decisions)
    [submit] = [d for d in decisions if d["action"] == "submit_review"]
    assert submit["inputs"]["route"] == "r-muse"
    assert submit["inputs"]["route_family"] == "meta"


# ── the screen is the dispatch's own vocabulary ──────────────────────────


def test_the_screen_names_the_dispatch_reasons():
    cases = [
        ({"id": "j", "kind": "review:build:zeroclaw"}, "skipped_review_job"),
        ({"id": "j", "kind": "verify:build:zeroclaw"}, "skipped_verify_job"),
        ({"id": "j", "kind": "triage:build:zeroclaw"}, "skipped_triage_row"),
        ({"id": "j", "kind": "build:zeroclaw", "status": "failed"}, "moved_on"),
        ({"id": "j", "kind": "build:zeroclaw", "status": "needs-review"}, ""),
    ]
    for job, want in cases:
        assert runner.not_reviewable_reason(job, {}, delivered_head=SHA) == want, job


def test_the_matrix_names_the_not_eligible_rule():
    key = matrix.decision_key("reviewer", runner.RULE_REVIEW_NOT_ELIGIBLE, "wait", "automatic")
    assert key in matrix.BY_KEY


# ── side bug: the ledger upsert refreshes the static columns ─────────────


def test_the_ledger_upsert_refreshes_the_static_columns_from_the_roster(tmp_path):
    """A roster change must not leave the board showing the old model/family/concurrency."""
    from hive.cp.store import cp_connection

    env = {"HIVE_BACKEND": "oracle", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
    old = cp_routes.route_from_roster(
        {
            "id": "r-oss",
            "model_id": "gpt-oss-20b",
            "family": "openai",
            "location": "local",
            "provider_id": "local",
            "concurrency": 12,
            "flags": {"priority": 0},
        },
        price_for=lambda m: None,
    )
    new = cp_routes.route_from_roster(
        {
            "id": "r-oss",
            "model_id": "devstral-small-2",
            "family": "mistral",
            "location": "local",
            "provider_id": "mistral",
            "concurrency": 4,
            "flags": {"priority": 0},
        },
        price_for=lambda m: None,
    )

    async def go():
        async with cp_connection(env) as conn:
            await runner.ensure_schema(conn)
            await cp_routes.record_in_flight(conn, [old], now=1000.0)
            await cp_routes.record_in_flight(conn, [new], now=2000.0)
            return await cp_routes.ledger_rows(conn)

    [row] = asyncio.run(go())
    assert row["model"] == "devstral-small-2"
    assert row["family"] == "mistral"
    assert row["provider"] == "mistral"
    assert row["concurrency"] == 4
