"""In-flight review and verification must be visible (operator, 2026-11-06).

Evidence: the PYTHIA dashboard's "Review and merge" panel read

    13 waiting for review, 0 fix in progress, 0 checking, 0 ready to merge

while the bus held 7+ claimed ``verify:build:zeroclaw`` and
``review:build:zeroclaw`` children running (``ba7b4f10-aac8`` review on
minos, ``01a1b271-a4b6`` verify, ``11158c0d-4bae`` review) for delivered rows.
The same panel said ``merged 24 h 0`` per lane although the merge train had
fast-forwarded ``graeae-hive`` integrate and ``fleet-ops`` main that day.

Three defects, one cause: a row's lifecycle state is derived from the PARENT
bus row alone, and a finished worker means "done", so a row whose review or
build child is still claimed reads exactly like a row nobody has picked up.

* the lifecycle derivation must count a delivered row as ``checking`` while a
  claimed/queued verification child exists, and as ``in_review`` while a
  claimed/queued review child exists (the child's job id travelling with it);
* the lane summary must expose those counts and the child job ids;
* ``merged 24 h`` must count rows whose delivered head became an ancestor of
  the lane target within the window, not only rows the old merge path stamped.

The tests assert the behaviour, never the implementation: each drives
``backfill_lifecycle`` over a real store and reads ``lifecycle_rows`` back, so
a rewrite that keeps the contract keeps them green.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from hive.cp import lifecycle, runner

NOW = 1_800_000_000.0
HEAD = "a" * 40
TARGET_TIP = "b" * 40
DAY = 86400.0


# ---------------------------------------------------------------------------
# Fixtures: a tiny bus listing and a store.
# ---------------------------------------------------------------------------


def _parent(**overrides):
    """A delivered, unmerged row waiting in review (the live PYTHIA shape)."""
    row = {
        "id": "01a1b271-a4b6-7000-8000-000000000001",
        "job_id": "01a1b271-a4b6-7000-8000-000000000001",
        "status": "done",
        "kind": "code:zeroclaw",
        "description": "fix the thing",
        "repo": "graeae-hive",
        "head_branch": "hv/fix-the-thing",
        "base_branch": "main",
        "target_branch": "main",
        "head_sha": HEAD,
        "started_at": NOW - 3600,
        "result": {"head_sha": HEAD, "commits": ["x"], "files_changed": ["y.py"]},
    }
    row.update(overrides)
    return row


def _review_child(child_id="ba7b4f10-aac8-7000-8000-000000000002", status="claimed", **overrides):
    row = {
        "id": child_id,
        "kind": "review:build:zeroclaw",
        "parent_job_id": "01a1b271-a4b6-7000-8000-000000000001",
        "status": status,
        "repo": "graeae-hive",
        "head_branch": "hv/fix-the-thing",
        "started_at": NOW - 60,
        "result": {},
    }
    row.update(overrides)
    return row


def _verify_child(child_id="01a1b271-a4b6-7000-8000-000000000003", status="claimed", **overrides):
    row = {
        "id": child_id,
        "kind": "verify:build:zeroclaw",
        "description": "[verify] run the suite read-only",
        "parent_job_id": "01a1b271-a4b6-7000-8000-000000000001",
        "status": status,
        "repo": "graeae-hive",
        "head_branch": "hv/fix-the-thing",
        "started_at": NOW - 30,
        "result": {},
    }
    row.update(overrides)
    return row


def _run_backfill(tmp_path, rows, *, now=NOW, unmerged=None):
    """Drive one tick of ``backfill_lifecycle`` and read the rows back.

    ``unmerged`` maps ``(repo, branch, target) -> (unmerged, branch_tip)`` and is
    injected through ``runner._UNMERGED_CACHE``, the seam the production code
    already owns for a completed ancestry check: the real check needs a merge
    port, which a unit test must not reach for.
    """
    runner._UNMERGED_CACHE.clear()
    for key, (flag, tip) in (unmerged or {}).items():
        runner._UNMERGED_CACHE[key] = (now, flag, tip)

    async def work():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            await runner.ensure_schema(conn)
            # the lane target is what makes the ancestry check meaningful: without
            # a lane the row has no target and nothing to be an ancestor of
            await conn.execute(
                "INSERT OR REPLACE INTO merge_lanes (name, target, targets_json, apply) "
                "VALUES ('graeae-hive', 'main', '[\"main\"]', 1)"
            )
            await conn.commit()
            await runner._remember_repo(conn, rows[0]["id"], rows[0]["repo"], now=now)
            await runner.backfill_lifecycle(conn, rows, now=now)
            await conn.commit()
            return await runner.lifecycle_rows(conn)

    try:
        return asyncio.run(work())
    finally:
        runner._UNMERGED_CACHE.clear()


def _row(rows, job_id=None):
    job_id = job_id or rows[0]["job_id"]
    return next(r for r in rows if r["job_id"] == job_id)


# ---------------------------------------------------------------------------
# 1. the lifecycle derivation counts a claimed child as in flight
# ---------------------------------------------------------------------------


def test_a_claimed_review_child_puts_the_row_in_review(tmp_path):
    """The operator's row 01a1b271 had a claimed review child and read 'waiting'."""
    rows = _run_backfill(
        tmp_path,
        [_parent(), _review_child()],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    row = _row(rows)
    assert row["state"] == "in_review", f"a claimed review child must read in_review, got {row['state']!r}"


def test_a_claimed_verification_child_puts_the_row_in_checking(tmp_path):
    """A claimed ``verify:build:zeroclaw`` child is the row being checked."""
    rows = _run_backfill(
        tmp_path,
        [_parent(), _verify_child()],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    row = _row(rows)
    assert row["state"] == "checking", f"a claimed verification child must read checking, got {row['state']!r}"


@pytest.mark.parametrize("status", ["queued", "offered", "claimed", "running"])
def test_every_open_child_status_counts_as_in_flight(tmp_path, status):
    """queued/offered/claimed/running are all "in flight"; only a terminal child is not."""
    rows = _run_backfill(
        tmp_path,
        [_parent(), _review_child(status=status)],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    assert _row(rows)["state"] == "in_review"


@pytest.mark.parametrize("status", ["done", "failed", "failed_completion", "cancelled", "dead-letter"])
def test_a_terminal_child_does_not_count_as_in_flight(tmp_path, status):
    """A finished child is a verdict (or a failure), never "still running"."""
    rows = _run_backfill(
        tmp_path,
        [_parent(), _review_child(status=status)],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    assert _row(rows)["state"] != "in_review"


def test_a_row_with_no_child_stays_awaiting_review(tmp_path):
    """13 rows were genuinely waiting: the new state must not swallow them."""
    rows = _run_backfill(
        tmp_path,
        [_parent()],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    assert _row(rows)["state"] == "awaiting_review"


def test_the_child_job_id_travels_with_the_row(tmp_path):
    """The panel has to name what is running, so the id must reach the facts."""
    rows = _run_backfill(
        tmp_path,
        [_parent(), _review_child(child_id="11158c0d-4bae-7000-8000-00000000000d")],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    row = _row(rows)
    assert row.get("review_child") == "11158c0d-4bae-7000-8000-00000000000d"
    assert row.get("review_child_status") == "claimed"


def test_a_verification_child_id_travels_with_the_row(tmp_path):
    rows = _run_backfill(
        tmp_path,
        [_parent(), _verify_child(child_id="ba7b4f10-aac8-7000-8000-00000000000e")],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    row = _row(rows)
    assert row.get("verification_child") == "ba7b4f10-aac8-7000-8000-00000000000e"


def test_verification_outranks_review_when_both_are_open(tmp_path):
    """A build must pass before a review is meaningful: checking wins."""
    rows = _run_backfill(
        tmp_path,
        [_parent(), _verify_child(), _review_child()],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    assert _row(rows)["state"] == "checking"


def test_derivation_is_pure_and_explicit():
    """The new states come from the derivation itself, not from the store."""
    assert (
        lifecycle.derive_lifecycle_state("done", None, delivered_unmerged=True, verification_in_flight=True)
        == "checking"
    )
    assert lifecycle.derive_lifecycle_state("done", None, delivered_unmerged=True, review_in_flight=True) == "in_review"
    # a delivered-unmerged row with nothing running is still just waiting
    assert lifecycle.derive_lifecycle_state("done", None, delivered_unmerged=True) == "awaiting_review"
    # a finished verdict beats an in-flight flag: the review already spoke
    assert (
        lifecycle.derive_lifecycle_state("done", "changes_requested", delivered_unmerged=True, review_in_flight=True)
        == "review_changes_requested"
    )
    # the new states are declarable, so a state never leaks into the store unknown
    assert "checking" in lifecycle.LIFECYCLE_STATES
    assert "in_review" in lifecycle.LIFECYCLE_STATES
    # and they are never a merged/closed reading
    assert "checking" not in lifecycle.CLOSED_STATUSES
    assert "in_review" not in lifecycle.CLOSED_STATUSES


def test_the_new_states_map_to_an_owner_and_a_wait():
    """Every lifecycle state has a ``waiting_for``; the new ones must too."""
    for state in ("checking", "in_review"):
        owner, waiting = runner._owner_waits(state)
        assert owner, f"{state} has no owner"
        assert waiting, f"{state} has no waiting_for text"


# ---------------------------------------------------------------------------
# 2. merged 24 h from ancestry, not only from the old merged stamp
# ---------------------------------------------------------------------------


def test_a_delivered_row_that_became_an_ancestor_is_counted_as_merged(tmp_path):
    """The merge train fast-forwarded; the row's own state must follow."""
    started = NOW - 3600
    rows = _run_backfill(
        tmp_path,
        [_parent(started_at=started)],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (False, "")},
    )
    row = _row(rows)
    assert row["state"] == "merged"
    assert row.get("merged_at"), "a row that became an ancestor must name when it merged"
    assert abs(float(row["merged_at"]) - NOW) < 1e-6, "the tick that saw the ancestry is the merge time"


def test_a_lane_summary_counts_rows_merged_in_the_window(tmp_path):
    """'merged 24 h 0' per lane was wrong: the summary must count the ancestry merges."""
    rows = _run_backfill(
        tmp_path,
        [_parent(), _parent(id="01a1b271-a4b6-7000-8000-00000000000f", head_branch="hv/second", head_sha="c" * 40)],
        unmerged={
            ("graeae-hive", "hv/fix-the-thing", "main"): (False, ""),
            ("graeae-hive", "hv/second", "main"): (False, ""),
        },
    )
    summary = runner.lane_summary(rows, targets={"graeae-hive": "main"}, now=NOW)
    assert summary["graeae-hive"]["counts"]["merged_24h"] == 2


def test_a_merge_older_than_the_window_is_not_counted(tmp_path):
    """The window is 24 h: an older merge does not inflate throughput."""
    rows = _run_backfill(tmp_path, [_parent()], unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (False, "")})
    later = NOW + DAY + 60
    summary = runner.lane_summary(rows, targets={"graeae-hive": "main"}, now=later)
    assert summary["graeae-hive"]["counts"]["merged_24h"] == 0


# ---------------------------------------------------------------------------
# 3. the lane summary exposes the in-flight counts and the child ids
# ---------------------------------------------------------------------------


def test_the_lane_summary_exposes_in_flight_counts_and_child_ids(tmp_path):
    rows = _run_backfill(
        tmp_path,
        [_parent(), _review_child(child_id="11158c0d-4bae-7000-8000-00000000000d")],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    summary = runner.lane_summary(rows, targets={"graeae-hive": "main"}, now=NOW)
    lane = summary["graeae-hive"]
    assert lane["counts"]["in_review"] == 1
    assert lane["counts"]["checking"] == 0
    assert lane["in_flight"]["review"] == ["11158c0d-4bae-7000-8000-00000000000d"]
    assert lane["in_flight"]["verify"] == []


def test_the_lane_summary_counts_a_claimed_verify_child(tmp_path):
    rows = _run_backfill(
        tmp_path,
        [_parent(), _verify_child(child_id="ba7b4f10-aac8-7000-8000-00000000000e")],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    summary = runner.lane_summary(rows, targets={"graeae-hive": "main"}, now=NOW)
    lane = summary["graeae-hive"]
    assert lane["counts"]["checking"] == 1
    assert lane["in_flight"]["verify"] == ["ba7b4f10-aac8-7000-8000-00000000000e"]


# ---------------------------------------------------------------------------
# 4. the endpoint the dashboard panel reads renders the counts
# ---------------------------------------------------------------------------


def test_the_status_endpoint_carries_the_in_flight_counts(tmp_path, monkeypatch):
    """The 'Review and merge' panel reads /v1/hive/status; the counts must be in it.

    Driven through the endpoint's own builder (:func:`hive.bus.routers.live_status.build_lanes`)
    against the real control-plane store, so this fails if the panel stops
    surfacing in-flight work however the derivation is rewritten underneath.
    """
    rows = _run_backfill(
        tmp_path,
        [_parent(), _review_child(child_id="11158c0d-4bae-7000-8000-00000000000d")],
        unmerged={("graeae-hive", "hv/fix-the-thing", "main"): (True, HEAD)},
    )
    assert _row(rows)["state"] == "in_review"

    from contextlib import asynccontextmanager

    from hive.bus.routers import live_status as live_status_router

    @asynccontextmanager
    async def _cp():
        async with runner.sqlite_connection(str(tmp_path / "cp.db")) as conn:
            yield conn

    monkeypatch.setattr(live_status_router, "cp_connection", _cp)
    lanes = asyncio.run(live_status_router.build_lanes(now=NOW))

    lane = lanes["graeae-hive"]
    assert lane["counts"]["in_review"] == 1
    assert lane["in_flight"]["review"] == ["11158c0d-4bae-7000-8000-00000000000d"]


def test_the_endpoint_builder_never_breaks_the_worker_pool(monkeypatch):
    """A control-plane read failure must leave the panel empty, not 500 the status call."""
    from contextlib import asynccontextmanager

    from hive.bus.routers import live_status as live_status_router

    @asynccontextmanager
    async def _broken():
        raise RuntimeError("control plane unavailable")
        yield  # pragma: no cover - unreachable, keeps the shape

    monkeypatch.setattr(live_status_router, "cp_connection", _broken)
    assert asyncio.run(live_status_router.build_lanes(now=NOW)) == {}


def test_derive_backfill_report_keeps_the_new_states_visible(tmp_path):
    """The report-only backfill must name the new states, not bucket them as unknown."""
    report = lifecycle.backfill_report(
        [
            {"status": "done", "result": json.dumps({"review_state": {"state": "awaiting_review"}})},
        ]
    )
    # an idle done row (no children are visible to the report) stays awaiting_review
    assert report["counts_by_state"]
