"""Review capacity is the sum of the roster's route concurrency (2026-11-07).

``awaiting_review`` grew while worker slots sat idle. The reviewer loop picks a
route only while it has headroom (``concurrency - in_flight``), so the review
cap the board shows (57 on 2026-11-07) is not a constant anywhere: it is the
sum of the roster's ``concurrency`` column, with Muse contributor measured down
from its fixed 30 to 12 (150 RPM / 3M TPM per team bursts at 30).
"""

from __future__ import annotations

import json
from pathlib import Path

from hive.cp import routes as cp_routes

ROSTER = Path(__file__).resolve().parents[2] / "hive" / "core" / "reviewer-roster.json"
NOW = 1_700_000_000.0


def _rows() -> list[dict]:
    return json.loads(ROSTER.read_text())["routes"]


def _no_price(_model: str):
    return None


def _cap(rows) -> int:
    return sum(r.headroom(NOW) for r in cp_routes.routes_from_roster(rows, price_for=_no_price))


def _expected(rows) -> int:
    return sum(
        min(int(r["concurrency"]), cp_routes.MUSE_CONCURRENCY_DEFAULT)
        if r["id"] == "muse-spark-1.3-contributor"
        else int(r["concurrency"])
        for r in rows
    )


def test_the_review_cap_is_the_roster_concurrency_total_with_muse_measured_down():
    rows = _rows()
    assert _cap(rows) == _expected(rows)


def test_raising_a_route_raises_the_cap_by_the_same_amount():
    rows = _rows()
    base = _cap(rows)
    bumped = [dict(r, concurrency=int(r["concurrency"]) + 5) if r["id"] == "tydeus-qwen38" else r for r in rows]
    assert _cap(bumped) == base + 5


def test_muse_is_capped_to_twelve_review_slots():
    muse = next(r for r in _rows() if r["id"] == "muse-spark-1.3-contributor")
    route = cp_routes.route_from_roster(muse, price_for=_no_price)
    # 12 concurrent review loops keep bursts under 150 requests per minute per team
    assert muse["concurrency"] == 30
    assert route.concurrency == cp_routes.MUSE_CONCURRENCY_DEFAULT == 12
