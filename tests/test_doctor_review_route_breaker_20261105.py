"""A route whose breaker is open is not offered a review (2026-11-05).

Item 12's remainder. Cycle 6 made ``REVIEW_QUEUE_ROUTE_HEALTH`` live from
``HIVE_REVIEW_ROUTE_UNHEALTHY`` (branch ``hv/ltd-review-route-health-20261105``),
which is the operator's lever but still a manual list. The doctor already owns
the *dynamic* version of the same fact: ``route_breaker.Breakers``, the durable
per-route breaker the strong-review path consults before every call.

Live 2026-11-05: 12 rows parked in the review queue with ``last_failure:
review_empty`` and 5–9 tries each, cycling the same routes (MiniMax-M3 among
them while the operator's rule said MiniMax was exhausted until
2026-11-06T00:01Z). The queue re-offered a route the doctor's own breaker had
just opened, because ``_review_route_health()`` only ever looked at the static
map.

So the health function now answers "down" for a route whose breaker is open for
any id it can be keyed by (route id, model id, role id), and the env list still
wins. One read per distinct id per pick (the pick asks about every route), and an
unreadable store reads as CLOSED -- a broken store must never mark the whole
fleet down.
"""

from __future__ import annotations

import pytest

from hive.workers import doctor


class FakeBreakers:
    """``is_open(route_id)`` from a set, counting calls (never a store, never I/O)."""

    def __init__(self, open_ids=()):
        self.open_ids = set(open_ids)
        self.calls: list[str] = []

    def is_open(self, route_id: str, **_kwargs) -> bool:
        self.calls.append(route_id)
        return route_id in self.open_ids


@pytest.fixture(autouse=True)
def _no_env_list(monkeypatch):
    monkeypatch.setattr(doctor, "REVIEW_QUEUE_ROUTE_HEALTH", {})


def test_a_route_with_an_open_breaker_is_not_healthy(monkeypatch):
    monkeypatch.setattr(doctor, "route_breakers", lambda: FakeBreakers({"minimax-m3"}))
    healthy = doctor._review_route_health()
    assert healthy({"id": "minimax-m3", "model_id": "MiniMax-M3"}) is False


def test_the_model_id_is_consulted_when_the_route_id_is_not_the_breaker_key(monkeypatch):
    monkeypatch.setattr(doctor, "route_breakers", lambda: FakeBreakers({"MiniMax-M3"}))
    healthy = doctor._review_route_health()
    assert healthy({"id": "minimax-bulk", "model_id": "MiniMax-M3"}) is False


def test_a_route_with_a_closed_breaker_is_still_healthy(monkeypatch):
    monkeypatch.setattr(doctor, "route_breakers", lambda: FakeBreakers())
    healthy = doctor._review_route_health()
    assert healthy({"id": "cerberus-reviewer", "model_id": "cerberus-reviewer"}) is True


def test_the_env_list_still_wins(monkeypatch):
    monkeypatch.setattr(doctor, "REVIEW_QUEUE_ROUTE_HEALTH", doctor._review_route_health_from_env("quiet-route"))
    monkeypatch.setattr(doctor, "route_breakers", lambda: FakeBreakers())
    healthy = doctor._review_route_health()
    assert healthy({"id": "quiet-route"}) is False


def test_each_distinct_id_is_asked_once_per_pick(monkeypatch):
    fake = FakeBreakers()
    monkeypatch.setattr(doctor, "route_breakers", lambda: fake)
    healthy = doctor._review_route_health()
    route = {"id": "r1", "model_id": "m1", "roles": ["role-a", "role-a"]}
    healthy(route)
    healthy(route)
    assert sorted(fake.calls) == ["m1", "r1", "role-a"]


def test_an_unreadable_breaker_store_is_not_a_fleet_wide_outage(monkeypatch):
    class Broken:
        def is_open(self, route_id: str, **_kwargs) -> bool:
            raise RuntimeError("store unreadable")

    monkeypatch.setattr(doctor, "route_breakers", lambda: Broken())
    healthy = doctor._review_route_health()
    assert healthy({"id": "cerberus-reviewer"}) is True, "unknown is not down"
