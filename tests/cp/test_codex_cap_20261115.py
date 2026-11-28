"""Codex reviewer route cap (operator 2026-11-15: 'Raise codex cap').

The codex-worker roster row went from concurrency 0 (operator 2026-11-06: no unattended Codex review) to 2, one slot
per online codex worker. Only the cap moves: the quota gate, the ladder and the astra rule stay as they were.
"""

from __future__ import annotations

import json
from pathlib import Path

from hive import review_queue
from hive.cp import routes as cp_routes

ROSTER = Path(review_queue.ROSTER_PATH)


def _codex_row() -> dict:
    routes = json.loads(ROSTER.read_text())["routes"]
    rows = routes.values() if isinstance(routes, dict) else routes
    return next(r for r in rows if r["id"] == "codex-worker")


def test_codex_worker_cap_is_two_and_the_route_has_headroom():
    row = _codex_row()
    assert row["concurrency"] == 2
    route = cp_routes.route_from_roster(row)
    assert route.concurrency == 2
    assert route.headroom(0.0) == 2


def test_only_the_codex_row_changed_its_cap_policy_fields_are_untouched():
    row = _codex_row()
    flags = row["flags"]
    assert flags["codex"]["ladder"] == ["gpt-6-luna", "gpt-6.1-terra", "gpt-6.2-sol"]
    assert flags["codex"]["authorization_model"] == "gpt-6.2-astra"
    assert flags["codex"]["min_remaining_pct"] == 30
    assert flags["operator_only"] is True
    assert row["family"] == "openai" and row["kind"] == "codex" and row["worker"] == "hive-worker-codex.service"


def test_astra_is_never_on_the_ladder_or_the_route_model():
    row = _codex_row()
    assert "gpt-6.2-astra" not in row["flags"]["codex"]["ladder"]
    assert row["model_id"] != "gpt-6.2-astra"


def test_other_routes_keep_their_caps():
    routes = json.loads(ROSTER.read_text())["routes"]
    rows = {r["id"]: r for r in (routes.values() if isinstance(routes, dict) else routes)}
    # the Claude seat and agy seat are separate operator decisions and were not touched
    assert rows["studio-claude-reviewer"]["concurrency"] == 4
    assert rows["studio-agy-reviewer"]["concurrency"] == 6
    assert rows["deepseek-flash"]["concurrency"] == 24
    assert rows["muse-spark-1.3-contributor"]["concurrency"] == 30


def test_the_gate_still_fails_closed_for_every_reason():
    entry = _codex_row()
    ok = {"remaining_pct": 80.0}
    assert review_queue.codex_gate(entry=entry, worker_online=None, usage=ok)["reason"] == "codex_worker_unknown"
    assert review_queue.codex_gate(entry=entry, worker_online=False, usage=ok)["reason"] == "codex_worker_offline"
    assert review_queue.codex_gate(entry=entry, worker_online=True, usage=None)["reason"] == "codex_usage_unknown"
    assert (
        review_queue.codex_gate(entry=entry, worker_online=True, usage={"remaining_pct": 12})["reason"]
        == "codex_quota_low"
    )
    assert review_queue.codex_gate(entry=entry, worker_online=True, usage=ok)["allowed"] is True
    off = review_queue.codex_gate(entry=entry, worker_online=True, usage=ok, env={review_queue.CODEX_ENABLED_ENV: "0"})
    assert off["reason"] == "codex_disabled"
