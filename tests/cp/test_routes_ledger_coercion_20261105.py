"""A bad value in the routes ledger must not crash the loop that reads it (2026-11-05).

Same class as item 16(c), one layer down. ``merge_ledger`` copies the ledger
row's raw values onto the ``Route`` dataclass (only ``in_flight`` is cast), and
every reader then casts on use:

* ``Route.is_saturated`` / ``is_burned`` do ``float(self.saturated_until)``;
* ``Route.headroom`` does ``int(self.concurrency)`` / ``int(self.in_flight)``;
* ``hive/cp/reviewer.py`` calls ``headroom()`` for every candidate route.

SQLite is dynamically typed, so a ``REAL`` column can hold TEXT: one row with a
non-numeric ``burned_until`` (a hand-written UPDATE, an older dialect, a merged
row) raises inside the reviewer loop and loses that tick's decisions. The
boundary is ``merge_ledger``, so that is where the coercion belongs -- one cast
per row instead of a fragile ``float()`` at every reader.
"""

from __future__ import annotations

from hive.cp.routes import Route, merge_ledger

NOW = 1_800_000_000.0


def _route(**over) -> Route:
    base = dict(id="r1", model="m1", family="meta", concurrency=2, in_flight=0)
    base.update(over)
    return Route(**base)


# ── the coercion ──────────────────────────────────────────────────────────


def test_garbage_timestamps_become_none_instead_of_raising():
    route = merge_ledger(
        [_route()],
        [{"id": "r1", "saturated_until": "n/a", "burned_until": "later", "last_signal_at": "?", "updated_at": "—"}],
    )[0]
    assert route.saturated_until is None
    assert route.burned_until is None
    assert route.last_signal_at is None
    assert route.updated_at is None


def test_a_garbage_in_flight_becomes_zero():
    route = merge_ledger([_route()], [{"id": "r1", "in_flight": "many"}])[0]
    assert route.in_flight == 0


def test_garbage_prices_become_none():
    route = merge_ledger([_route()], [{"id": "r1", "price_in": "free", "price_out": "cheap"}])[0]
    assert route.price_in is None
    assert route.price_out is None


def test_numeric_strings_are_still_read():
    route = merge_ledger(
        [_route()],
        [{"id": "r1", "saturated_until": "1800000100.5", "in_flight": "2"}],
    )[0]
    assert route.saturated_until == 1800000100.5
    assert route.in_flight == 2


def test_a_clean_row_is_unchanged():
    route = merge_ledger(
        [_route()],
        [{"id": "r1", "saturated_until": NOW + 60, "burned_until": None, "in_flight": 1, "last_signal": "ok"}],
    )[0]
    assert route.saturated_until == NOW + 60
    assert route.burned_until is None
    assert route.in_flight == 1
    assert route.last_signal == "ok"


def test_a_route_with_no_ledger_row_is_untouched():
    original = _route(concurrency=4, in_flight=2)
    merged = merge_ledger([original], [{"id": "other", "saturated_until": "junk"}])[0]
    assert merged is original


# ── and the readers survive the bad row ───────────────────────────────────


def test_the_readers_do_not_raise_on_a_coerced_row():
    route = merge_ledger(
        [_route()],
        [{"id": "r1", "saturated_until": "n/a", "burned_until": "n/a", "in_flight": "x"}],
    )[0]
    assert route.is_saturated(NOW) is False
    assert route.is_burned(NOW) is False
    assert route.headroom(NOW) == 2, "2 slots, 0 in flight after the coercion"


def test_a_route_built_by_hand_with_a_bad_value_also_survives():
    """The readers are tolerant too: a Route constructed elsewhere cannot crash them.

    An unreadable slot count is ONE slot (the roster's documented default), not
    zero: a route that cannot say how many slots it has must not vanish from the
    picker (review 2026-11-05, high).
    """
    route = Route(id="r2", model="m2", family="meta", concurrency="two", in_flight="three")  # type: ignore[arg-type]
    assert route.is_saturated(NOW) is False
    assert route.is_burned(NOW) is False
    assert route.headroom(NOW) == 1
