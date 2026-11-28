"""MiniMax Token Plan budget limiter (operator 2026-11-07).

"As to Minimax we need to limit its slots and track its usage ... Needs to be
reserved as reviewer" and "base this on prior consumption behavior". The
limiter is budget based: the sustainable burn is the weekly points left (less
an emergency floor) over the hours to the weekly reset; when the trailing burn
measured from the PYTHIA usage log runs above it, MiniMax takes no authoring
and reviews only as a last resort. The 30 % / 10 % thresholds stay as
fallbacks. The numbers below are the real samples of 2026-11-06/07.
"""

from __future__ import annotations

import calendar
import json
from pathlib import Path

import pytest

from hive.core import minimax_budget as mb

ROSTER = Path(__file__).resolve().parents[1] / "hive" / "core" / "reviewer-roster.json"


def _t(text: str) -> float:
    return float(calendar.timegm(__import__("time").strptime(text, "%Y-%m-%dT%H:%M:%SZ")))


def _line(ts, interval, weekly, reset="2026-11-13T00:02Z"):
    return json.dumps(
        {
            "ts": ts,
            "state": "ok",
            "model": "general",
            "interval_remaining_pct": interval,
            "interval_reset": "2026-11-07T16:49Z",
            "weekly_remaining_pct": weekly,
            "weekly_reset": reset,
        }
    )


# The live log: last samples before the 22 h logging gap, then the first one after it.
REAL = [
    _line("2026-11-06T16:52:20Z", 85, 68),
    _line("2026-11-06T17:02:20Z", 77, 67),
    _line("2026-11-06T17:12:20Z", 69, 66),
    _line("2026-11-07T15:37:13Z", 0, 19),
]
NOW = _t("2026-11-07T15:40:00Z")
RESET = _t("2026-11-13T00:02:00Z")


def test_parse_skips_unknown_and_garbage_lines():
    lines = REAL + ["not json", json.dumps({"ts": "2026-11-07T15:38:00Z", "state": "unknown", "error": "x"}), ""]
    samples = mb.parse_samples(lines)
    assert [s["weekly"] for s in samples] == [68, 67, 66, 19]
    assert samples[-1]["weekly_reset"] == RESET


def test_allowed_rate_with_the_real_numbers():
    hours = (RESET - NOW) / 3600
    assert hours == pytest.approx(128.37, abs=0.01)
    # 19 % left, 3 points held back for emergencies, over ~128 h
    assert mb.allowed_rate(19, hours) == pytest.approx(16 / hours)
    assert mb.allowed_rate(19, hours) == pytest.approx(0.125, abs=0.001)
    assert mb.allowed_rate(2, hours) == 0.0  # under the floor nothing is sustainable
    assert mb.allowed_rate(50, 0) == 0.0  # at the reset instant: no division by zero


def test_trailing_burn_reaches_back_over_the_gap_to_the_last_sample():
    burn, span = mb.trailing_burn(mb.parse_samples(REAL), NOW)
    # 66 -> 19 over 17:12 -> 15:37 (22.4 h): about 2.1 points per hour
    assert span == pytest.approx(22.415, abs=0.01)
    assert burn == pytest.approx(47 / span)
    assert 2.0 < burn < 2.2


def test_first_samples_after_a_gap_still_reach_back_to_the_anchor():
    # live 2026-11-07: the timer came back at 15:37 and logged 15:37/15:47/15:57 (0.3 h) after the 22 h gap
    lines = REAL + [_line("2026-11-07T15:47:13Z", 0, 19), _line("2026-11-07T15:57:13Z", 0, 19)]
    now = _t("2026-11-07T16:00:00Z")
    burn, span = mb.trailing_burn(mb.parse_samples(lines), now)
    assert span == pytest.approx((_t("2026-11-07T15:57:13Z") - _t("2026-11-06T17:12:20Z")) / 3600)
    assert burn == pytest.approx(47 / span)
    assert mb.verdict(mb.parse_samples(lines), now)["state"] == mb.OVER_BUDGET


def test_trailing_burn_inside_the_window_and_a_weekly_reset_is_not_burn():
    base = _t("2026-11-06T05:00:00Z")
    lines = [
        _line(__import__("time").strftime("%Y-%m-%dT%H:%M:%SZ", __import__("time").gmtime(base + i * 3600)), 100, w)
        for i, w in enumerate([12, 2, 100, 98, 96, 94, 92])
    ]
    burn, span = mb.trailing_burn(mb.parse_samples(lines), base + 6 * 3600)
    # 12 -> 2 is burn (10), 2 -> 100 is the weekly reset (ignored), then 2 per hour for 4 h (8)
    assert span == pytest.approx(6.0)
    assert burn == pytest.approx(18 / 6.0)


def test_today_is_over_budget_no_authoring_reviews_last_resort():
    v = mb.verdict(mb.parse_samples(REAL), NOW)
    assert v["state"] == mb.OVER_BUDGET
    assert v["authoring"] is False
    assert v["review_slots"] == 0 and v["review_last_resort"] is True
    assert v["allowed_pph"] == pytest.approx(0.125, abs=0.001)
    assert v["actual_pph"] == pytest.approx(2.097, abs=0.01)
    # 19 points at ~2.1/h: gone in ~9 h, long before the 11-13 reset
    assert v["exhausts_before_reset"] is True
    assert v["projected_exhaustion"] == pytest.approx(NOW + 19 / v["actual_pph"] * 3600, abs=1)
    assert v["fresh"] is True
    assert "sustainable 0.12 pts/h vs actual 2.10 pts/h" in v["summary"]


def test_under_budget_authoring_allowed_and_re_expands():
    start = _t("2026-11-10T00:00:00Z")
    lines = [
        _line(
            __import__("time").strftime("%Y-%m-%dT%H:%M:%SZ", __import__("time").gmtime(start + i * 600)),
            90,
            60 - (i // 6) * 0.5,
        )
        for i in range(37)
    ]
    v = mb.verdict(mb.parse_samples(lines), start + 36 * 600 + 60)
    # 60 -> 57 in 6 h = 0.5/h, allowed (57-3)/~66 h = ~0.8/h
    assert v["state"] == mb.UNDER_BUDGET
    assert v["authoring"] is True and v["review_slots"] == 1


def test_thresholds_are_fallbacks_when_the_burn_is_unknown():
    one = [_line("2026-11-07T15:37:13Z", 80, 25)]
    v = mb.verdict(mb.parse_samples(one), NOW)
    assert v["actual_pph"] is None
    assert v["state"] == mb.TIGHT and v["authoring"] is False and v["review_slots"] == 1
    v = mb.verdict(mb.parse_samples([_line("2026-11-07T15:37:13Z", 80, 8)]), NOW)
    assert v["state"] == mb.STOP and v["authoring"] is False and v["review_slots"] == 0
    v = mb.verdict(mb.parse_samples([_line("2026-11-07T15:37:13Z", 80, 70)]), NOW)
    assert v["state"] == mb.UNDER_BUDGET and v["authoring"] is True
    v = mb.verdict(mb.parse_samples([_line("2026-11-07T15:37:13Z", 10, 70)]), NOW)
    assert v["state"] == mb.TIGHT, "a 5 h window under 25 % is tight too"


def test_stale_log_is_flagged_and_its_burn_is_not_trusted():
    v = mb.verdict(mb.parse_samples(REAL[:3]), NOW)  # newest sample 22 h old: the real gap
    assert v["fresh"] is False
    assert v["age_s"] == pytest.approx(NOW - _t("2026-11-06T17:12:20Z"))
    assert "STALE" in v["summary"]
    assert v["actual_pph"] is None
    # stale 66 % alone is not proof MiniMax can author: authoring stays off until fresh data
    assert v["authoring"] is False


def test_no_samples_is_unknown():
    v = mb.verdict([], NOW)
    assert v["state"] == mb.UNKNOWN and v["authoring"] is False and v["fresh"] is False


def test_roster_minimax_routes_are_one_slot_last_resort_reviewers():
    rows = {r["id"]: r for r in json.loads(ROSTER.read_text())["routes"]}
    for rid in ("minimax-m3", "minimax-m3-1-flash"):
        assert rows[rid]["concurrency"] == 1
        # below Muse / DeepSeek / qwen (0), above the slow EIH Nemotron (-10)
        assert rows[rid]["flags"]["priority"] == -5
    muse = next(r for r in rows.values() if r["family"] == "meta")
    assert muse["flags"]["priority"] > rows["minimax-m3"]["flags"]["priority"]
