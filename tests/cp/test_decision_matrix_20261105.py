"""The decision matrix: the doc is generated, and observed keys have rows (INBOX 30).

The 13 keys below are the live snapshot from GET /v1/cp/decisions (2026-11-05,
PYTHIA, 500 rows). If one of them loses its row here, the tick's coverage check
would raise a question about a rule we already understand.
"""

from __future__ import annotations

import asyncio
import pathlib

from hive.cp import matrix, runner

NOW = 1_800_000_000.0
DOC = pathlib.Path(__file__).resolve().parents[2] / "docs/control-plane/DECISION-MATRIX.md"

OBSERVED = [
    "disposition:terminal:wait:automatic",
    "disposition:lane_b_owner:wait:automatic",
    "reviewer:head_match:submit_review:automatic",
    "disposition:route_unproductive:wait:automatic",
    "placer:placed:offer:automatic",
    "pool_manager:slot_target:set_slot_target:automatic",
    "disposition:freebuff_lineage:ask_human:needs_approval",
    "disposition:delivered_with_cleanup_noise_the_review_flow_owns_this_row:wait:automatic",
    "placer:claimed_host_unavailable:requeue_elsewhere:automatic",
    "verifier:not_implemented:not_implemented:automatic",
    "deployer:not_implemented:not_implemented:automatic",
    "merge_train:repo_not_configured:ask_human:needs_approval",
    "merge_train:unknown_history:ask_human:needs_approval",
]


def test_the_doc_is_generated_from_the_code():
    assert DOC.is_file(), "run scripts/gen_decision_matrix.py"
    assert DOC.read_text() == matrix.render(), "DOC is out of date: run scripts/gen_decision_matrix.py"


def test_every_observed_key_has_a_row():
    missing = [key for key in OBSERVED if matrix.row_for(key) is None]
    assert missing == [], f"observed keys with no matrix row: {missing}"


def test_a_known_key_is_recorded_mapped_and_an_unknown_one_is_a_gap(tmp_path):
    path = str(tmp_path / "cp.db")

    async def work():
        async with runner.sqlite_connection(path) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()
            await matrix.record_key(conn, loop="placer", rule="placed:hydra", action="offer", tier="automatic", now=NOW)
            await matrix.record_key(conn, loop="x", rule="brand_new", action="wait", tier="automatic", now=NOW)
            return {row["key"]: row for row in await matrix.rows(conn)}

    rows = asyncio.run(work())
    assert rows["placer:placed:offer:automatic"]["unmapped"] is False
    assert rows["placer:placed:offer:automatic"]["matrix_row"] == "placer:placed:offer:automatic"
    assert rows["x:brand_new:wait:automatic"]["unmapped"] is True


def test_the_rows_are_unique_and_complete():
    keys = [row["key"] for row in matrix.ROWS]
    assert len(keys) == len(set(keys))
    for row in matrix.ROWS:
        for name in ("key", "loop", "rule_class", "action", "tier", "owner", "rationale", "doc_anchor"):
            assert str(row.get(name) or "").strip(), (row.get("key"), name)
