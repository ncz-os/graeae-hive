"""The reviewer's fix-round decision now has a live executor (2026-11-07, item 10).

The reviewer loop decided ``fix_round_same_branch`` and nothing acted. The
executor submits a fix job on the SAME branch (never a sibling ``-rN``), with
the round cap, lane B excluded and a per-function kill switch. The loop's
allow-list still gates it.
"""

from __future__ import annotations

import asyncio

import pytest

from hive.cp import live_registry, live_reviewer

HEAD = "a" * 40


class Client:
    actor_urn = "urn:agent:test:cp"

    def __init__(self):
        self.specs = []

    def submit_job(self, spec):
        self.specs.append(dict(spec))
        return {"id": "fix-1"}


def _entry(**inputs):
    base = {"branch": "hv/x", "next_round": 1, "max_rounds": 2, "delivered_head": HEAD}
    base.update(inputs)
    return {"job_id": "j1", "inputs": base}


def _row(**extra):
    row = {"job_id": "j1", "repo": "graeae-hive", "head_branch": "hv/x", "kind": "build:zeroclaw", "head_sha": HEAD}
    row.update(extra)
    return row


def test_the_handler_is_registered_for_the_reviewer_loop():
    assert live_registry.handler_for("reviewer", live_reviewer.ACT_FIX_ROUND) is live_reviewer.fix_round


def test_a_fix_round_commits_on_the_same_branch():
    client = Client()
    out = asyncio.run(live_reviewer.fix_round(client, _entry(), _row()))
    assert out == {"id": "fix-1"}
    spec = client.specs[0]
    assert spec["head_branch"] == spec["base_branch"] == "hv/x"
    assert spec["kind"] == "build:zeroclaw"
    assert spec["parent_job_id"] == "j1"
    assert spec["idempotency_key"].startswith("cp-fix-round:j1:")
    assert "FIX ROUND 1/2" in spec["description"]


def test_a_lane_b_row_is_never_fixed():
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_reviewer.fix_round(Client(), _entry(), _row(lane_b_excluded=True)))
    assert str(exc.value) == "lane_b_excluded"


def test_a_sibling_branch_is_refused():
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_reviewer.fix_round(Client(), _entry(branch="hv/x-r2"), _row(head_branch="hv/x-r2")))
    assert str(exc.value) == "sibling_branch"


def test_a_branch_that_is_not_the_delivered_branch_is_refused():
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_reviewer.fix_round(Client(), _entry(branch="hv/other"), _row()))
    assert str(exc.value) == "branch_mismatch"


def test_the_round_cap_is_enforced():
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_reviewer.fix_round(Client(), _entry(next_round=3), _row()))
    assert str(exc.value) == "fix_round_cap"


def test_the_kill_switch_refuses_without_a_call(monkeypatch):
    monkeypatch.setenv("HIVE_CP_LIVE_FIX_ROUND", "0")
    client = Client()
    with pytest.raises(live_registry.Refused) as exc:
        asyncio.run(live_reviewer.fix_round(client, _entry(), _row()))
    assert str(exc.value) == "fix_round_disabled"
    assert client.specs == []
