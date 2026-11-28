"""hive.bus.deps is the SSE router's import surface — pin it (2026-11-08).

``hive/bus/routers/events.py`` does ``from hive.bus.deps import
LOCAL_MAX_EVENT_SUBSCRIBERS`` at module import, so that name (and every other
name the routers import from ``deps``) has to exist in ``hive.bus.deps`` or the
whole bus fails to import at startup — an error no request ever reports,
because the process never serves one.

This test exists because a review of the multiprocess change raised exactly
that failure mode: it read a stale diff in which ``deps`` did not yet define the
name and flagged a runtime ImportError. Rather than argue with a diff, the
contract is executable: the symbol must exist, must be exported, and must equal
the fleet ceiling in a single process (the deployed default).

NOTE: these tests must NOT ``importlib.reload(hive.bus.deps)``. Reloading
rebuilds the module's globals (``EVENT_QUEUE``, the repo singleton) and breaks
every other module that captured those objects at import — which corrupts every
later test in the same process. The cap maths is therefore exercised by calling
``multiproc.aggregate_subscriber_limit`` directly.
"""

from __future__ import annotations

import hive.bus.deps as deps
from hive.bus import multiproc


def test_every_routers_import_is_defined_in_deps():
    """Each name ``hive.bus.routers.events`` imports from ``deps`` exists."""
    from hive.bus.routers import events as events_router

    imported = [events_router.EVENT_QUEUE, events_router.MAX_EVENT_SUBSCRIBERS]
    assert len(imported) == 2
    # The two constants the router re-uses by reference must be the SAME
    # objects ``deps`` exposes (not a copy that could drift).
    assert events_router.EVENT_QUEUE is deps.EVENT_QUEUE
    assert events_router.MAX_EVENT_SUBSCRIBERS is deps.MAX_EVENT_SUBSCRIBERS
    assert events_router.LOCAL_MAX_EVENT_SUBSCRIBERS == deps.LOCAL_MAX_EVENT_SUBSCRIBERS


def test_local_subscriber_cap_is_exported_and_defined():
    assert "LOCAL_MAX_EVENT_SUBSCRIBERS" in deps.__all__
    assert hasattr(deps, "LOCAL_MAX_EVENT_SUBSCRIBERS")


def test_every_name_in_all_is_defined():
    """A name in ``__all__`` that is missing breaks ``import *`` consumers."""
    missing = [name for name in deps.__all__ if not hasattr(deps, name)]
    assert missing == [], f"hive.bus.deps.__all__ names never defined: {missing}"


def test_single_process_cap_equals_the_fleet_ceiling():
    """Deployed default: the process cap IS the configured ceiling (no change).

    This is the module-level value the running process computed at import with
    whatever ``HIVE_BUS_WORKERS`` it saw. In the test process that is one
    process, so the two constants must already be equal.
    """
    expected = multiproc.aggregate_subscriber_limit(
        deps.MAX_EVENT_SUBSCRIBERS, multiproc.worker_count()
    )
    assert expected == deps.LOCAL_MAX_EVENT_SUBSCRIBERS
    # And with one worker that helper is the identity.
    assert multiproc.aggregate_subscriber_limit(100, 1) == 100  # noqa: SIM300


def test_multiprocess_cap_divides_the_fleet_ceiling():
    """N processes each admit a share; the summed cap is still the configured one."""
    ceiling = 100
    assert multiproc.aggregate_subscriber_limit(ceiling, 4) == 25
    assert 4 * multiproc.aggregate_subscriber_limit(ceiling, 4) == ceiling
    assert multiproc.aggregate_subscriber_limit(ceiling, 5) == 20
    assert 5 * multiproc.aggregate_subscriber_limit(ceiling, 5) == ceiling
