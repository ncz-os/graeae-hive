"""The verify-once replay (scripts/verify_once_replay.py) on live rows (2026-11-07).

Fixture: the verify children of three heads from the 2026-11-07 bus snapshot, results trimmed. The
fleet-ops head b893d755 was verified 12 times: 11 against target tip e3c946ef, once against 9b4069e5.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = Path(__file__).resolve().parent / "fixtures" / "verify_once_live_rows_20261107.json"


def _script():
    spec = importlib.util.spec_from_file_location("verify_once_replay", ROOT / "scripts" / "verify_once_replay.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _jobs():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["jobs"]


def test_the_twelve_times_verified_head_needs_one_build_per_target_tip():
    jobs = [j for j in _jobs() if "b893d75571c1" in j["description"]]
    assert len(jobs) == 12
    out = _script().replay(jobs)
    assert out["kept"] == 2, "one per (head, target tip): e3c946ef and 9b4069e5"
    assert out["avoided"] == 10
    assert _script().replay(jobs, keyed_by_target=False)["kept"] == 1


def test_the_fixture_totals():
    report = _script().report(_jobs())
    assert report["by_key"]["verify_children"] == 24
    assert report["by_key"]["avoided"] == 18 and report["by_key"]["kept"] == 6
    assert report["by_head"]["avoided"] == 20
    assert report["by_key"]["avoided_share"] == 0.75


def test_the_brief_review_shows_as_hours_of_ended_at_lag():
    timing = _script().inline_review_timing(_jobs())
    assert timing["with_brief_review"]["rows"] == 9
    lag_p50 = timing["with_brief_review"]["ended_after_verified_p50_p90"][0]
    assert lag_p50 > 120, "the reviewer's PATCH re-stamped ended_at hours after the run"
    assert timing["without"]["ended_after_verified_p50_p90"] == [0.0, 0.0]


def test_an_infrastructure_failure_never_avoids_a_retry():
    jobs = [j for j in _jobs() if "b893d75571c1" in j["description"]][:2]
    first = jobs[0]
    jobs[0] = {
        **first,
        "status": "failed",
        "ended_at": first["started_at"] + 60,  # it failed fast, long before the second was submitted
        "result": {"failure_reason": "clone_failed", "repo": "fleet-ops"},
    }
    out = _script().replay(jobs)
    assert out["kept"] == 2 and out["avoided"] == 0


def test_the_cli_prints_a_summary(capsys):
    assert _script().main([str(FIXTURE)]) == 0
    printed = capsys.readouterr().out
    assert "verify-once by (repo, head, target)" in printed and "avoided 18" in printed
