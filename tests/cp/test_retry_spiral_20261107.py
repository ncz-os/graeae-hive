"""One open build row per work item (operator 2026-11-07: "These numbers are still too high").

Live evidence (PYTHIA bus, 2026-11-07 00:18 ET): ``hv/forge-forgejo-adapter-20261106`` (graeae-hive) carried 9
needs-review/failed build rows, all ``[refresh]`` jobs of the merge train. Two rows on the branch
(01a1b166-caff, 01a1b19d-6b66) were both ``merge_ready``; every time ``deploy/integrate-20261017`` moved, each
of them queued its OWN refresh (the idempotency key names the parent job and the target tip), so two refreshes
of the same branch ran at once, and a parent kept firing new refreshes while an earlier one was still running
or awaiting review. The 3-per-day refresh cap lived in process memory and every runner restart emptied it:
cp.db recorded 25 + 17 live merge decisions for those two rows in 36 h.

The rules under test:

* a work item is ``(repo, head_branch)`` over its AUTHORING rows (``build:`` / ``fix:``; review, verify and
  triage rows never count);
* while one authoring row of the item is in flight, no other row of the item merges, refreshes or takes a
  review slot (``branch_in_flight``);
* a row with a NEWER open row on the same branch waits (``superseded_on_branch``): the newer row carries the
  branch tip, and the older head is contained in it -- nothing delivered is lost, nothing is cancelled;
* the refresh cap is counted from the durable decisions table, so a restart no longer resets it; at the cap
  the handler refuses ``refresh_cap`` and the decider turns the row into ONE owner question (``ask_human``).
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from unittest import mock

import pytest

from hive.cp import branch_items, live_mergetrain, live_registry, merge_lanes, runner
from hive.cp import routes as cp_routes
from hive.cp.lifecycle import DDL
from hive.cp.loops import _insert_decision

NOW = 1_800_000_000.0
REPO = "graeae-hive"
BRANCH = "hv/forge-forgejo-adapter-20261106"
TARGET = "deploy/integrate-20261017"


def _uuid7(at: float, tail: str = "0000") -> str:
    """A UUIDv7-shaped id whose timestamp is ``at`` (the bus's build ids are v7)."""
    ms = format(int(at * 1000), "012x")
    return f"{ms[:8]}-{ms[8:]}-7000-8000-00000000{tail}"


OLD = _uuid7(NOW - 14 * 3600, "0001")  # 01a1b166-caff: the first delivery, merge_ready
MID = _uuid7(NOW - 9 * 3600, "0002")  # 01a1b19d-6b66: a second row on the branch, merge_ready
NEW = _uuid7(NOW - 1 * 3600, "0003")  # a [refresh] of the branch


def _prepare(path: str, rows: list[tuple[str, str, dict]]) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(DDL)
        conn.execute("ALTER TABLE lifecycle ADD COLUMN inputs_json TEXT")
        merge_lanes.sync_lanes(conn, {REPO: merge_lanes.Lane(REPO, TARGET, (TARGET,), apply=True)}, mode="live")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS lifecycle_repo (job_id TEXT PRIMARY KEY, repo TEXT NOT NULL, updated_at REAL NOT NULL)"
        )
        for job_id, state, facts in rows:
            conn.execute(
                "INSERT INTO lifecycle (job_id, state, entered_at, target_branch, inputs_json, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (job_id, state, NOW - 600, TARGET, json.dumps(facts), NOW),
            )
            conn.execute("INSERT INTO lifecycle_repo VALUES (?, ?, ?)", (job_id, REPO, NOW))
        conn.commit()
    finally:
        conn.close()


def _facts(kind: str = "build:zeroclaw", branch: str = BRANCH, head: str = "a" * 40, **extra) -> dict:
    return {"kind": kind, "head_branch": branch, "head_sha": head, "final_verdict": "approve", **extra}


def _decide(path: str, decisions: list[dict] | None = None) -> dict[str, dict]:
    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            for d in decisions or []:
                await _insert_decision(conn, **d)
            await conn.commit()
            rows = await runner.lifecycle_rows(conn)
            return await runner.decide_merge_lanes(conn, rows, now=NOW)

    out, _reason = asyncio.run(work())
    return {d["job_id"]: d for d in out}


def _refresh_decision(job_id: str, at: float, *, bus_id: str, branch: str | None = None, coalesced=False) -> dict:
    response = {"id": bus_id, "ok": True, "refresh_submitted": True, "job_id": job_id, "repo": REPO, "target": TARGET}
    if branch is not None:
        response["branch"] = branch
    if coalesced:
        response["coalesced"] = True
    return {
        "job_id": job_id,
        "loop": "merge_train",
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "mode": "live",
        "inputs": {"repo": REPO},
        "outcome": {"executed": True, "response": response},
        "timestamp": at,
    }


def _refusal(job_id: str, at: float, reason: str = "refresh_cap") -> dict:
    return {
        "job_id": job_id,
        "loop": "merge_train",
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "mode": "dry_run",
        "inputs": {"repo": REPO},
        "outcome": {"dry_run": True, "live_refused": reason},
        "timestamp": at,
    }


# ── the work item: one actor per (repo, head_branch) ─────────────────────


def test_two_merge_ready_rows_on_one_branch_only_the_newest_merges(tmp_path):
    """The live shape: 01a1b166 and 01a1b19d were both merge_ready and each queued its own refresh."""
    path = str(tmp_path / "cp.db")
    _prepare(path, [(OLD, "merge_ready", _facts()), (MID, "merge_ready", _facts())])
    got = _decide(path)
    assert got[MID]["action"] == "merge"
    assert got[OLD]["action"] == "wait"
    assert got[OLD]["rule"] == "merge_train:superseded_on_branch"
    assert got[OLD]["outcome"]["holder"] == MID
    assert got[MID]["inputs"]["head_branch"] == BRANCH


def test_an_in_flight_refresh_holds_every_other_row_of_the_branch(tmp_path):
    """A refresh still running: the parent must not queue a second one when the target moves again."""
    path = str(tmp_path / "cp.db")
    _prepare(path, [(OLD, "merge_ready", _facts()), (NEW, "authoring", _facts(head=""))])
    got = _decide(path)
    assert got[OLD]["action"] == "wait"
    assert got[OLD]["rule"] == "merge_train:branch_in_flight"
    assert got[OLD]["outcome"]["holder"] == NEW


def test_a_newer_delivery_awaiting_review_supersedes_the_older_merge_ready_row(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, [(OLD, "merge_ready", _facts()), (NEW, "awaiting_review", _facts(head="b" * 40))])
    got = _decide(path)
    assert got[OLD]["action"] == "wait" and got[OLD]["rule"] == "merge_train:superseded_on_branch"


def test_a_closed_newer_row_hands_the_item_back_to_the_older_row(tmp_path):
    """A refresh that failed (closed) is not the item's head: the approved row decides again."""
    path = str(tmp_path / "cp.db")
    _prepare(path, [(OLD, "merge_ready", _facts()), (NEW, "closed", _facts(head="b" * 40))])
    assert _decide(path)[OLD]["action"] == "merge"


def test_review_verify_and_triage_rows_are_not_part_of_the_work_item(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(
        path,
        [
            (OLD, "merge_ready", _facts()),
            (_uuid7(NOW - 60, "0010"), "authoring", _facts(kind="review:build:zeroclaw")),
            (_uuid7(NOW - 50, "0011"), "queued", _facts(kind="verify:build:zeroclaw")),
            (_uuid7(NOW - 40, "0012"), "awaiting_review", _facts(kind="triage:build:zeroclaw")),
        ],
    )
    assert _decide(path)[OLD]["action"] == "merge"


def test_another_branch_never_holds_this_one(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, [(OLD, "merge_ready", _facts()), (NEW, "authoring", _facts(branch="hv/other"))])
    assert _decide(path)[OLD]["action"] == "merge"


def test_a_ghost_in_flight_row_older_than_a_day_does_not_hold_the_branch(tmp_path):
    ghost = _uuid7(NOW - 3 * 86400, "0099")
    path = str(tmp_path / "cp.db")
    _prepare(path, [(ghost, "authoring", _facts(head="")), (OLD, "merge_ready", _facts())])
    assert _decide(path)[OLD]["action"] == "merge"


def test_rows_without_branch_facts_keep_the_old_behaviour(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(
        path, [("j1", "merge_ready", {"final_verdict": "approve"}), ("j2", "merge_ready", {"final_verdict": "approve"})]
    )
    got = _decide(path)
    assert got["j1"]["action"] == got["j2"]["action"] == "merge"


# ── the durable refresh cap ──────────────────────────────────────────────


def test_the_refresh_count_survives_a_restart_and_is_counted_per_branch(tmp_path):
    """Two legacy records (no ``branch`` in the response: matched through the row) + one new record."""
    path = str(tmp_path / "cp.db")
    _prepare(path, [(MID, "merge_ready", _facts()), (OLD, "closed", _facts())])
    live_mergetrain._REFRESH_SUBMITTED.clear()  # a restarted runner: nothing in memory
    got = _decide(
        path,
        [
            _refresh_decision(OLD, NOW - 5 * 3600, bus_id="r1"),
            _refresh_decision(MID, NOW - 3 * 3600, bus_id="r2"),
            _refresh_decision(MID, NOW - 3 * 3600 + 1, bus_id="r2", coalesced=True),  # the same bus job again
            _refresh_decision("someone-else", NOW - 3600, bus_id="r3", branch=BRANCH),
            _refresh_decision(MID, NOW - 2 * 86400, bus_id="r0"),  # outside the window
        ],
    )
    assert got[MID]["inputs"]["refreshes_24h"] == 3
    assert got[MID]["action"] == "merge"  # the cap alone never blocks a fast-forward


def test_at_the_cap_a_recorded_refusal_becomes_one_owner_question(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, [(MID, "merge_ready", _facts())])
    got = _decide(
        path,
        [_refresh_decision(MID, NOW - h * 3600, bus_id=f"r{h}") for h in (1, 2, 3)] + [_refusal(MID, NOW - 120)],
    )
    d = got[MID]
    assert d["action"] == "ask_human"
    assert d["rule"] == "merge_train:refresh_cap"
    assert BRANCH in d["outcome"]["question"] and "3" in d["outcome"]["question"]
    assert d["outcome"]["human"]


def test_below_the_cap_an_old_refusal_does_not_ask(tmp_path):
    path = str(tmp_path / "cp.db")
    _prepare(path, [(MID, "merge_ready", _facts())])
    got = _decide(path, [_refresh_decision(MID, NOW - 3600, bus_id="r1"), _refusal(MID, NOW - 120)])
    assert got[MID]["action"] == "merge"


# ── the handler ──────────────────────────────────────────────────────────


class _Port:
    def __init__(self):
        self.calls = []

    def current(self, repo, ref):
        return {TARGET: "f" * 40, BRANCH: "a" * 40}[ref]

    def is_ancestor(self, repo, ancestor, descendant):
        return False  # never a fast-forward, never merged

    def suite_green(self, repo, tip):  # pragma: no cover - never reached
        return True

    def secrets_clean(self, repo, base, head):  # pragma: no cover - never reached
        return True

    def fast_forward(self, repo, target, head, expected_old):  # pragma: no cover - never reached
        raise AssertionError("no merge here")


class _Client:
    actor_urn = "urn:agent:test"

    def __init__(self, response=None):
        self.specs = []
        self.response = response or {"id": "refresh-1"}

    def submit_job(self, spec):
        self.specs.append(spec)
        return dict(self.response)


def _entry(**inputs):
    return {
        "job_id": MID,
        "rule": "base_is_target:merge",
        "action": "merge",
        "tier": "automatic",
        "inputs": {
            "repo": REPO,
            "base_branch": TARGET,
            "apply": True,
            "approved_by": "operator",
            "review_approved": True,
            **inputs,
        },
        "outcome": {"target": TARGET},
    }


def _merge(client, entry):
    live_mergetrain.set_port(_Port())
    try:
        return asyncio.run(live_mergetrain.merge(client, entry, {"head_sha": "a" * 40, "head_branch": BRANCH}))
    finally:
        live_mergetrain.set_port(None)


@pytest.fixture(autouse=True)
def _empty_memory():
    live_mergetrain._REFRESH_SUBMITTED.clear()
    yield
    live_mergetrain._REFRESH_SUBMITTED.clear()


def test_the_handler_refuses_a_refresh_at_the_durable_cap_after_a_restart():
    client = _Client()
    with pytest.raises(live_registry.Refused) as exc:
        _merge(client, _entry(refreshes_24h=live_mergetrain.REFRESH_CAP_PER_DAY))
    assert str(exc.value) == "refresh_cap"
    assert client.specs == []


def test_the_handler_names_the_branch_in_its_response():
    out = _merge(_Client(), _entry(refreshes_24h=0))
    assert out["refresh_submitted"] is True and out["branch"] == BRANCH


def test_a_coalesced_submission_does_not_spend_a_cap_slot():
    client = _Client(response={"id": "refresh-1", "coalesced": True})
    for _ in range(live_mergetrain.REFRESH_CAP_PER_DAY + 2):
        out = _merge(client, _entry())
        assert out["refresh_submitted"] is True
    assert live_mergetrain._REFRESH_SUBMITTED.get((REPO, BRANCH), []) == []


# ── the reviewer spends no slot on a superseded row ──────────────────────

ROSTER = [
    {
        "id": "r-muse",
        "model_id": "muse-spark-1.3",
        "family": "meta",
        "location": "hosted",
        "provider_id": "meta",
        "concurrency": 1,
        "flags": {"priority": 1},
    }
]


def _awaiting(job_id, branch=BRANCH, state="awaiting_review", kind="build:zeroclaw"):
    return {
        "job_id": job_id,
        "state": state,
        "entered_at": NOW - 600,
        "repo": REPO,
        "kind": kind,
        "head_branch": branch,
        "head_sha": "c0ffee1",
        "claimed_model": "deepseek-flash",
    }


def _review(tmp_path, rows):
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
                return await runner.decide_reviewer(conn, rows, now=NOW, bus=None)

    decisions, _reason = asyncio.run(go())
    return {d["job_id"]: d for d in decisions}


def test_a_superseded_row_waits_and_its_review_slot_goes_to_the_items_head(tmp_path):
    """One slot: the 14 h old row must not take it from the newer row that carries the branch tip."""
    got = _review(tmp_path, [_awaiting(OLD), _awaiting(MID)])
    assert got[OLD]["action"] == "wait" and got[OLD]["rule"] == "superseded_on_branch"
    assert got[OLD]["inputs"]["holder"] == MID
    assert got[MID]["action"] == "submit_review"


def test_a_row_whose_branch_is_being_rewritten_is_not_reviewed(tmp_path):
    got = _review(tmp_path, [_awaiting(OLD), _awaiting(NEW, state="authoring")])
    assert got[OLD]["action"] == "wait" and got[OLD]["rule"] == "branch_in_flight"


def test_rows_on_different_branches_are_reviewed_as_before(tmp_path):
    got = _review(tmp_path, [_awaiting(OLD, branch="hv/a"), _awaiting(MID, branch="hv/b")])
    assert got[OLD]["action"] == "submit_review"  # oldest first, takes the only slot


def test_every_row_of_the_loop_is_decided_without_a_name_error(tmp_path):
    """The holder lookup reads ``held`` once per row; it must be bound on EVERY iteration.

    Review of the refresh merge (2026-11-07) flagged ``held`` in ``decide_reviewer`` as a possible NameError:
    the per-row hold reason is assigned at the TOP of the loop body (before the holder lookup reads it), so a
    row that is neither in flight, cooling nor held must still decide -- not raise. The three shapes below
    cover the loop's first iteration in each case: no hold at all, a holder, and a mixed branch list.
    """
    for rows in (
        [_awaiting(OLD)],  # nothing holds the row: held must still be bound
        [_awaiting(OLD), _awaiting(NEW, state="authoring")],  # holder wins, also a binding
        [_awaiting(OLD, branch="hv/a"), _awaiting(MID, branch="hv/b")],  # unrelated branches
    ):
        got = _review(tmp_path, rows)  # a NameError would escape here
        # every REVIEWABLE row gets a decision; an authoring row is not the reviewer's to decide
        assert set(got) == {r["job_id"] for r in rows if r["state"] in runner.REVIEWABLE_STATES}
        assert all(d["action"] and d["rule"] for d in got.values())


# ── the pure helper ──────────────────────────────────────────────────────


def test_holders_over_a_replayed_spiral():
    """The forge branch as listed: nine rows, the newest open one holds all the others."""
    rows = [
        {
            "job_id": _uuid7(NOW - (20 - i) * 3600, f"{i:04d}"),
            "state": state,
            "repo": REPO,
            "kind": "build:zeroclaw",
            "head_branch": BRANCH,
        }
        for i, state in enumerate(
            [
                "merge_ready",
                "merge_ready",
                "awaiting_review",
                "awaiting_review",
                "awaiting_review",
                "awaiting_review",
                "awaiting_review",
                "closed",
                "awaiting_review",
            ]
        )
    ]
    holders = branch_items.holders(rows, now=NOW)
    newest_open = rows[8]["job_id"]
    assert newest_open not in holders
    assert {holders[r["job_id"]].job_id for r in rows[:7]} == {newest_open}
    assert rows[7]["job_id"] not in holders  # a closed row is never held: it decides nothing


def test_an_expired_in_flight_row_that_is_also_the_newest_holds_nothing():
    """Muse round 1: a ghost claim newer than the delivered row must not hold it as ``superseded_on_branch``."""
    delivered = _uuid7(NOW - 4 * 86400, "0100")
    ghost = _uuid7(NOW - 2 * 86400, "0101")
    rows = [
        {"job_id": delivered, "state": "merge_ready", "repo": REPO, "kind": "build:zeroclaw", "head_branch": BRANCH},
        {"job_id": ghost, "state": "authoring", "repo": REPO, "kind": "build:zeroclaw", "head_branch": BRANCH},
    ]
    assert branch_items.holders(rows, now=NOW) == {}


def test_an_in_flight_row_is_never_held():
    """Muse round 2: the writer is the item's head while it runs, whatever is newer or also running."""
    a = _uuid7(NOW - 3600, "0200")
    b = _uuid7(NOW - 1800, "0201")
    c = _uuid7(NOW - 600, "0202")
    rows = [
        {"job_id": a, "state": "authoring", "repo": REPO, "kind": "build:zeroclaw", "head_branch": BRANCH},
        {"job_id": b, "state": "queued", "repo": REPO, "kind": "build:zeroclaw", "head_branch": BRANCH},
        {"job_id": c, "state": "merge_ready", "repo": REPO, "kind": "build:zeroclaw", "head_branch": BRANCH},
    ]
    held = branch_items.holders(rows, now=NOW)
    assert set(held) == {c} and held[c].in_flight
