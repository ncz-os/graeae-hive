"""Characterize shared facts against the existing implementations on recorded rows."""
from __future__ import annotations

import json
from pathlib import Path

from hive.cp import facts_contract, heads


def test_judged_head_matches_legacy_functions_for_recorded_rows():
    fixture = json.loads((Path(__file__).parent / "fixtures" / "review_children_20261115.json").read_text())
    recorded = [row for rows in fixture.values() if isinstance(rows, list) for row in rows if isinstance(row, dict)]
    rows = recorded[:4] + [
        {"delivered_head": "  abc ", "head_sha": "def"},
        {"delivered_head": "", "head_sha": " def "},
        {},
    ]
    for row in rows:
        expected = heads.judged_head(row)
        assert facts_contract.judged_head(row) == expected


def test_snapshot_fact_shapes_are_read_only_and_explicit():
    row = {"delivered_head": "abc", "target_sha": "def", "approve_models_at_head": ["m1", "m2"]}
    assert facts_contract.target_tip(row) == "def"
    assert facts_contract.quorum(row) == ("m1", "m2")
    assert facts_contract.review_at_head(row)
    assert facts_contract.ancestry(None, "git-error") == facts_contract.Ancestry(None, "git-error")
    assert facts_contract.suite_capability("") == "declared"
    assert facts_contract.suite_capability("no verification suite is declared for this repo") == "unknown"
    assert facts_contract.suite_capability(None) == "unknown"
