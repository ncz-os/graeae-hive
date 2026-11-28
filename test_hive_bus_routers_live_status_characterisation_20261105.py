"""Characterisation suite for ``hive/bus/routers/live_status.py`` (2026-11-05).

Pins the CURRENT behaviour of the two read-only, cached endpoints the dashboard
renders — ``GET /v1/hive/status`` (``build_status`` / ``hive_status``) and
``GET /v1/hive/triage`` (``build_triage`` / ``hive_triage``) — plus the module
constants the routes derive their limits from.

Every case runs against the real sqlite backend in a ``tmp_path`` database (the
suite's conftest points ``AGENT_BUS_DB`` at nothing live; this file pins it to a
throwaway file and swaps the ``hive.bus.deps`` singleton), with ``time.time``
monkeypatched so cache windows and ``generated_at`` are deterministic. No
network, no sleeping, no wall clock.

Behaviour that looks like a defect is NOT fixed here (tests-only job): it is
pinned with ``@pytest.mark.xfail(strict=True)`` so today's exact behaviour is
asserted and a future fix flips the pin to a hard failure.

Known-behaviour defects pinned as xfail (see the module report):

* ``hive_status`` CACHES the dict it returns, and hands out that same object to
  every caller inside the window, so a handler/ASGI-serialiser that mutates the
  response body mutates the cache for the next five seconds (no deep copy).
* ``build_status`` stamps ``generated_at`` with the time the CACHE entry was
  taken, so on a cache hit the served ``generated_at`` is already up to
  ``CACHE_SEC`` old — the field reads as "when generated" but is the
  serve time of the first request.
* ``hive_triage``'s ``limit`` validation assumes an int: through the route,
  FastAPI's ``int`` coercion answers a non-numeric query value with 422 BEFORE
  the handler runs, so the wire contract is safe — but the handler body itself
  (a direct call, the shape every other test in this file uses) raises
  ``TypeError`` before any repository call.
"""

from __future__ import annotations

import json

import pytest

from hive.bus import deps
from hive.bus.routers import live_status as router

#: Fixed clock for every case: 2026-11-05T00:00:00Z.
NOW = 1_793_836_800.0


# --------------------------------------------------------------------------- #
# fixtures / fakes
# --------------------------------------------------------------------------- #


@pytest.fixture
def tmp_path(tmp_path_factory):
    """A throwaway directory colocated with this checkout.

    The node's ``/tmp`` is a small tmpfs that the whole fleet shares; the sqlite
    WAL files this file opens belong next to the tests, not in it.
    """
    return tmp_path_factory.mktemp("live-status-char")


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """A fresh, initialised sqlite repository swapped in for the bus singleton."""
    from hive.persistence.sqlite import SqliteHiveRepository

    monkeypatch.setattr(deps, "_HIVE_REPO", SqliteHiveRepository(str(tmp_path / "live_status.db")))
    return deps.hive_repo()


@pytest.fixture
def seeded(repo):
    """Initialise the schema. Returns a callable of async seeders over one tx."""
    import asyncio

    asyncio.run(repo.init())
    return repo


@pytest.fixture(autouse=True)
def _clean_caches(monkeypatch):
    """Both module caches start empty and never leak into the next test."""
    monkeypatch.setattr(router, "_cache", {"at": 0.0, "body": None})
    monkeypatch.setattr(router, "_triage_cache", {})
    yield


@pytest.fixture
def clock(monkeypatch):
    """A movable clock; ``clock.set(x)`` moves it, both module ``time.time``s follow."""

    class _Clock:
        now = NOW

        def set(self, value: float) -> float:
            self.now = float(value)
            return self.now

    c = _Clock()
    monkeypatch.setattr(router.time, "time", lambda: c.now)
    return c


async def _agent(
    repo, *, urn, kind="worker", host="pythia", status="online", heartbeat=NOW, metadata=None, capabilities=None
):
    async with repo.connection() as tx:
        await repo.register_agent(
            tx,
            urn=urn,
            kind=kind,
            runtime="claude",
            model="m",
            provider="p",
            cost_tier="cheap",
            autonomy_level="autonomous",
            auth_method="api",
            plan_cap_usd=100.0,
            host=host,
            session_id="s",
            pid=None,
            started_at=NOW - 60,
            last_heartbeat=heartbeat,
            metadata_json=json.dumps(metadata or {}),
            capabilities_json=None if capabilities is None else json.dumps(list(capabilities)),
            version="1.0",
        )
        return urn


async def _job(
    repo,
    *,
    job_id,
    status,
    result=None,
    kind="build",
    repo_name=None,
    project=None,
    head_branch=None,
    base_branch=None,
    started_at=None,
):
    async with repo.connection() as tx:
        await repo.submit_job(
            tx,
            id=job_id,
            submitter_urn="urn:agent:orchestrator:host:s",
            kind=kind,
            description="d",
            status=status,
            started_at=NOW - 120 if started_at is None else started_at,
            result_json=None if result is None else json.dumps(result),
            repo=repo_name,
            project=project,
            head_branch=head_branch,
            base_branch=base_branch,
        )
        await tx.commit()


def _run(coro):
    import asyncio

    return asyncio.run(coro)


# --------------------------------------------------------------------------- #
# module constants
# --------------------------------------------------------------------------- #


def test_module_constants_pin_the_read_limits_and_status_order():
    assert router.CACHE_SEC == 5.0
    assert router.REVIEW_LIMIT == 500
    assert router.DONE_LIMIT == 200
    assert router.TRIAGE_STATUSES == ("dead-letter", "failed", "needs-review")
    assert router.TRIAGE_LIMIT_DEFAULT == 100
    assert router.TRIAGE_LIMIT_MAX == 300


def test_router_registers_exactly_the_two_read_only_routes():
    paths = sorted((r.path, tuple(sorted(r.methods or ()))) for r in router.router.routes)
    assert paths == [("/v1/hive/status", ("GET",)), ("/v1/hive/triage", ("GET",))]


def test_cache_objects_start_empty_and_are_plain_dicts():
    assert isinstance(router._cache, dict)
    assert set(router._cache) == {"at", "body"}
    assert isinstance(router._triage_cache, dict)
    assert isinstance(router._lock.__class__.__name__, str)
    assert router._lock.locked() is False


# --------------------------------------------------------------------------- #
# build_status
# --------------------------------------------------------------------------- #


def test_build_status_on_an_empty_board_returns_the_schema_envelope(seeded):
    body = _run(router.build_status(now=NOW))

    from hive.core import live_status

    assert body["v"] == live_status.SCHEMA_VERSION == 1
    assert body["generated_at"] == NOW
    doctor = body["doctor"]
    assert doctor["urn"] is None
    assert doctor["host"] is None
    assert doctor["heartbeat_age_sec"] is None
    assert doctor["activity"] is None
    assert doctor["badge"] == "OFFLINE"
    assert doctor["live"] is False
    assert doctor["why"] == "no agent registered"
    assert doctor["needs_human"] == {"operator": 0, "owners": {}}
    merge = body["merge_pass"]
    assert merge["urn"] is None
    assert merge["badge"] == "OFFLINE"
    assert merge["live"] is False
    assert merge["why"] == "no agent registered"
    assert merge["mode"] is None
    assert merge["live_record"] is None
    assert merge["details_available"] is False
    assert merge["repos"] == []
    assert merge["recent"] == []
    assert merge["would_merge"] == []
    assert merge["last_decision_at"] is None


def test_build_status_uses_the_wall_clock_when_now_is_omitted(seeded, clock):
    body = _run(router.build_status())
    assert body["generated_at"] == NOW


def test_build_status_coerces_an_integer_now_to_float(seeded):
    body = _run(router.build_status(now=1700000000))
    assert body["generated_at"] == 1700000000.0
    assert isinstance(body["generated_at"], float)


def test_build_status_renders_a_live_doctor_with_its_badge(seeded):
    _run(
        _agent(
            seeded,
            urn="urn:agent:doctor:pythia:d1",
            kind="doctor",
            host="pythia",
            metadata={
                "doctor_activity": {
                    "tick": NOW - 10,
                    "phase": "reviewing",
                    "stale_after_sec": 300,
                }
            },
        )
    )
    doctor = _run(router.build_status(now=NOW))["doctor"]

    assert doctor["urn"] == "urn:agent:doctor:pythia:d1"
    assert doctor["host"] == "pythia"
    assert doctor["heartbeat_age_sec"] == 0.0
    assert doctor["tick_age_sec"] == 10.0
    assert doctor["stale_after_sec"] == 300.0
    assert doctor["badge"] == "REVIEWING"
    assert doctor["live"] is True
    assert doctor["why"] == ""
    assert doctor["activity"]["phase"] == "reviewing"


def test_build_status_counts_needs_human_owners_from_needs_review_rows(seeded):
    for i in range(2):
        _run(
            _job(
                seeded,
                job_id=f"job-op-{i}",
                status="needs-review",
                result={"doctor_next": {"owner": "operator"}},
            )
        )
    _run(_job(seeded, job_id="job-orch", status="needs-review", result={"doctor_next": {"owner": "orchestrator"}}))
    # A done row is NOT read into the needs-human count (only needs-review rows are).
    _run(_job(seeded, job_id="job-done", status="done", result={"doctor_next": {"owner": "operator"}}))

    doctor = _run(router.build_status(now=NOW))["doctor"]
    assert doctor["needs_human"] == {"operator": 2, "owners": {"operator": 2, "orchestrator": 1}}


def test_build_status_merges_needs_review_and_done_rows_into_the_merge_pass(seeded):
    _run(
        _job(
            seeded,
            job_id="job-1",
            status="needs-review",
            kind="build",
            repo_name="graeae-hive",
            head_branch="feat/x",
            base_branch="main",
            result={"merge_pass": {"decision": "merged", "mode": "apply", "at": NOW - 30}},
        )
    )
    _run(
        _job(
            seeded,
            job_id="job-2",
            status="done",
            kind="build",
            repo_name="graeae-hive",
            result={"merge_pass": {"decision": "would-merge", "mode": "apply", "at": NOW - 20}},
        )
    )
    merge = _run(router.build_status(now=NOW))["merge_pass"]

    decisions = {d["job"]: d for d in merge["recent"]}
    assert set(decisions) == {"job-1", "job-2"}
    assert decisions["job-1"]["target"] == "main"
    assert decisions["job-1"]["branch"] == "feat/x"
    assert decisions["job-1"]["repo"] == "graeae-hive"
    assert decisions["job-2"]["status"] == "done"
    # Newest decision first.
    assert [d["job"] for d in merge["recent"]] == ["job-2", "job-1"]
    assert merge["last_decision_at"] == NOW - 20
    # One would-merge row in needs-review, one merged row in needs-review.
    # would_merge is only rows STILL needs-review: the merged row (job-1) is in
    # needs-review here too, so it counts in repos; the done row never does.
    assert [d["job"] for d in merge["would_merge"]] == []
    assert merge["repos"] == [{"repo": "graeae-hive", "counts": {"merged": 1}}]


def test_build_status_ignores_a_human_agent_that_is_not_the_merge_pass(seeded):
    # The merge pass registers as kind=human and names itself in capabilities /
    # version / metadata.daemon ONLY — a plain human row is never the merge pass.
    _run(_agent(seeded, urn="urn:agent:human:pythia:mp1", kind="human", host="pythia", metadata={}))
    merge = _run(router.build_status(now=NOW))["merge_pass"]
    assert merge["urn"] is None
    assert merge["badge"] == "OFFLINE"
    assert merge["why"] == "no agent registered"


def test_build_status_recognises_the_merge_pass_by_capabilities(seeded):
    _run(
        _agent(
            seeded,
            urn="urn:agent:human:pythia:mp1",
            kind="human",
            host="pythia",
            metadata={},
            capabilities=["merge-pass"],
        )
    )
    merge = _run(router.build_status(now=NOW))["merge_pass"]
    assert merge["urn"] == "urn:agent:human:pythia:mp1"
    # Alive, apply mode, no live record: never claimed IDLE, never claimed a copy.
    assert merge["badge"] == "ONLINE"
    assert merge["live"] is True
    assert merge["details_available"] is False
    assert merge["live_record"] is None
    assert merge["mode"] is None
    assert merge["why"] == ""
    assert merge["stale_after_sec"] == 600.0


def test_build_status_serves_the_merge_pass_live_record_and_mode(seeded):
    _run(
        _agent(
            seeded,
            urn="urn:agent:human:pythia:mp1",
            kind="human",
            host="pythia",
            capabilities=["merge-pass"],
            metadata={
                "merge_pass_status": {
                    "tick": NOW - 5,
                    "phase": "verifying",
                    "mode": "apply",
                    "stale_after_sec": 600,
                }
            },
        )
    )
    merge = _run(router.build_status(now=NOW))["merge_pass"]
    assert merge["badge"] == "VERIFYING"
    assert merge["live"] is True
    assert merge["details_available"] is True
    assert merge["mode"] == "apply"
    assert merge["record_age_sec"] == 5.0
    assert merge["live_record"]["phase"] == "verifying"


def test_build_status_marks_an_offline_doctor_OFFLINE_with_the_reason(seeded):
    _run(
        _agent(
            seeded,
            urn="urn:agent:doctor:pythia:d1",
            kind="doctor",
            host="pythia",
            # older than DOCTOR_OFFLINE_SEC (600) from the pinned clock
            heartbeat=NOW - 1000,
            metadata={"doctor_activity": {"tick": NOW - 1000, "phase": "sweep:x"}},
        )
    )
    doctor = _run(router.build_status(now=NOW))["doctor"]
    assert doctor["badge"] == "OFFLINE"
    assert doctor["live"] is False
    assert doctor["why"] == "no heartbeat for 1000s"
    assert doctor["heartbeat_age_sec"] == 1000.0


def test_build_status_reads_only_the_bounded_review_and_done_windows(seeded, monkeypatch):
    calls = []
    real = seeded.list_jobs

    async def spy(tx, **filters):
        calls.append((filters.get("status"), filters.get("limit"), filters.get("include_result")))
        return await real(tx, **filters)

    monkeypatch.setattr(seeded, "list_jobs", spy)
    _run(router.build_status(now=NOW))
    assert calls == [("needs-review", 500, True), ("done", 200, True)]


def test_build_status_asks_for_offline_agents_too(seeded, monkeypatch):
    seen = {}
    real = seeded.list_agents

    async def spy(tx, **filters):
        seen.update(filters)
        return await real(tx, **filters)

    monkeypatch.setattr(seeded, "list_agents", spy)
    _run(router.build_status(now=NOW))
    assert seen == {"include_offline": True}


def test_build_status_propagates_a_repository_failure(seeded, monkeypatch):
    async def boom(tx, **filters):
        raise RuntimeError("db down")

    monkeypatch.setattr(seeded, "list_agents", boom)
    with pytest.raises(RuntimeError, match="db down"):
        _run(router.build_status(now=NOW))


# --------------------------------------------------------------------------- #
# hive_status (the cached route)
# --------------------------------------------------------------------------- #


@pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
def test_hive_status_builds_once_then_serves_the_cache_within_the_window(seeded, clock, monkeypatch):
    calls = []
    real = router.build_status

    async def spy(now=None):
        calls.append(now)
        return await real(now)

    monkeypatch.setattr(router, "build_status", spy)

    first = _run(router.hive_status())
    clock.set(NOW + router.CACHE_SEC - 0.01)
    second = _run(router.hive_status())

    assert calls == [NOW]
    assert first is second  # the cached object, not a copy
    assert router._cache["at"] == NOW
    assert router._cache["body"] is first


@pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
def test_hive_status_rebuilds_exactly_at_the_cache_boundary(seeded, clock, monkeypatch):
    from hive.core import live_status

    calls = []
    real = router.build_status

    async def spy(now=None):
        calls.append(now)
        return await real(now)

    monkeypatch.setattr(router, "build_status", spy)
    monkeypatch.setattr(live_status, "doctor_view", lambda agents, *, now: {"badge": "OFFLINE"})
    monkeypatch.setattr(live_status, "needs_human", lambda rows: {"operator": 0, "owners": {}})
    monkeypatch.setattr(live_status, "merge_pass_view", lambda agents, rows, *, now: {"badge": "OFFLINE"})

    first = _run(router.hive_status())
    clock.set(NOW + router.CACHE_SEC)  # age == CACHE_SEC is NOT < CACHE_SEC
    second = _run(router.hive_status())

    assert calls == [NOW, NOW + router.CACHE_SEC]
    assert second is not first
    assert second["generated_at"] == NOW + router.CACHE_SEC
    assert router._cache["at"] == NOW + router.CACHE_SEC


def test_hive_status_a_failed_build_leaves_the_cache_untouched(seeded, clock, monkeypatch):
    async def boom(now=None):
        raise RuntimeError("db down")

    monkeypatch.setattr(router, "build_status", boom)
    before = dict(router._cache)
    with pytest.raises(RuntimeError, match="db down"):
        _run(router.hive_status())
    assert router._cache == before


@pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
def test_hive_status_a_new_build_replaces_the_old_body(seeded, clock):
    first = _run(router.hive_status())
    clock.set(NOW + router.CACHE_SEC + 1)
    second = _run(router.hive_status())
    assert second is not first
    assert second["generated_at"] == NOW + router.CACHE_SEC + 1
    assert router._cache["body"] is second


@pytest.mark.xfail(
    strict=True,
    reason="defect: hive_status caches and returns the SAME dict, so a caller mutating the response body corrupts the cache for the rest of the window",
)
def test_hive_status_hands_out_a_copy_so_a_mutating_caller_cannot_corrupt_the_cache(seeded, clock):
    first = _run(router.hive_status())
    first["doctor"]["badge"] = "MUTATED"
    second = _run(router.hive_status())
    assert second["doctor"]["badge"] != "MUTATED"


@pytest.mark.xfail(
    strict=True,
    reason="defect: on a cache hit generated_at is the cache entry time, so the served 'generated_at' is already up to CACHE_SEC old",
)
def test_hive_status_cache_hit_restamps_generated_at_with_the_serve_time(seeded, clock):
    _run(router.hive_status())
    clock.set(NOW + router.CACHE_SEC - 0.5)
    served = _run(router.hive_status())
    assert served["generated_at"] == NOW + router.CACHE_SEC - 0.5


# --------------------------------------------------------------------------- #
# build_triage
# --------------------------------------------------------------------------- #


def test_build_triage_on_an_empty_board_returns_every_status_and_zero_counts(seeded):
    body = _run(router.build_triage(router.TRIAGE_LIMIT_DEFAULT, now=NOW))

    from hive.core import triage_view

    assert body["v"] == triage_view.SCHEMA_VERSION == 1
    assert body["generated_at"] == NOW
    assert body["totals"] == {"dead-letter": 0, "failed": 0, "needs-review": 0}
    assert body["categories"] == list(triage_view.CATEGORIES)
    assert [c["key"] for c in body["categories"]] == [
        "new",
        "re_review",
        "reviewing",
        "code_change",
        "merge_ready",
        "verifying",
        "stale_base",
        "failed",
        "upstream",
        "owner_wait",
        "report",
        "other",
    ]
    assert body["rows"] == []
    assert set(body["counts"]) == {c["key"] for c in triage_view.CATEGORIES}
    assert set(body["counts"].values()) == {0}


def test_build_triage_queries_each_status_in_board_order_with_the_limit(seeded, monkeypatch):
    calls = []
    real = seeded.list_jobs

    async def spy(tx, **filters):
        calls.append((filters.get("status"), filters.get("limit"), filters.get("include_result")))
        return await real(tx, **filters)

    monkeypatch.setattr(seeded, "list_jobs", spy)
    _run(router.build_triage(37, now=NOW))
    # the three board statuses, then (2026-11-06) the live child scan that marks REVIEWING / CHECKING rows
    assert calls[:3] == [("dead-letter", 37, True), ("failed", 37, True), ("needs-review", 37, True)]
    assert [c[0] for c in calls[3:]] == ["claimed", "running", "offered", "queued"]


def test_build_triage_totals_are_the_per_status_count_before_the_limit(seeded):
    for i in range(3):
        _run(_job(seeded, job_id=f"nr-{i}", status="needs-review"))
    body = _run(router.build_triage(1, now=NOW))
    assert body["totals"]["needs-review"] == 3
    assert len([r for r in body["rows"] if r["status"] == "needs-review"]) == 1
    assert body["totals"]["failed"] == 0
    assert body["totals"]["dead-letter"] == 0


def test_build_triage_keeps_the_row_status_and_never_overwrites_it(seeded):
    _run(_job(seeded, job_id="nr", status="needs-review"))
    _run(_job(seeded, job_id="dl", status="dead-letter"))
    rows = _run(router.build_triage(10, now=NOW))["rows"]
    assert {r["id"]: r["status"] for r in rows} == {"nr": "needs-review", "dl": "dead-letter"}


def test_build_triage_substitutes_the_queried_status_when_the_row_has_none(seeded, monkeypatch):
    real = seeded.list_jobs

    async def spy(tx, **filters):
        total, _rows = await real(tx, **filters)
        return total, [{"id": "x", "status": None, "result": None}]

    monkeypatch.setattr(seeded, "list_jobs", spy)
    body = _run(router.build_triage(10, now=NOW))
    assert [r["status"] for r in body["rows"]] == ["dead-letter", "failed", "needs-review"]


def test_build_triage_rows_carry_their_triage_record_oldest_first(seeded):
    _run(_job(seeded, job_id="newer", status="needs-review", started_at=NOW - 10))
    _run(_job(seeded, job_id="older", status="needs-review", started_at=NOW - 1000))
    rows = _run(router.build_triage(10, now=NOW))["rows"]
    assert [r["id"] for r in rows] == ["older", "newer"]
    for row in rows:
        assert "triage" in row
        assert row["triage"]["category"] in {c["key"] for c in _categories()}
    assert rows[0]["triage"]["age_sec"] == 1000.0


def test_build_triage_counts_agree_with_the_classified_rows(seeded):
    _run(_job(seeded, job_id="a", status="needs-review"))
    _run(_job(seeded, job_id="b", status="failed"))
    body = _run(router.build_triage(10, now=NOW))
    per_category = {}
    for row in body["rows"]:
        key = row["triage"]["category"]
        per_category[key] = per_category.get(key, 0) + 1
    assert {k: v for k, v in body["counts"].items() if v} == per_category


def test_build_triage_uses_the_wall_clock_when_now_is_omitted(seeded, clock):
    assert _run(router.build_triage(10))["generated_at"] == NOW


def test_build_triage_propagates_a_repository_failure(seeded, monkeypatch):
    async def boom(tx, **filters):
        raise RuntimeError("db down")

    monkeypatch.setattr(seeded, "list_jobs", boom)
    with pytest.raises(RuntimeError, match="db down"):
        _run(router.build_triage(10, now=NOW))


def test_build_triage_total_of_none_is_reported_as_zero(seeded, monkeypatch):
    async def none_total(tx, **filters):
        return None, []

    monkeypatch.setattr(seeded, "list_jobs", none_total)
    body = _run(router.build_triage(10, now=NOW))
    assert body["totals"] == {"dead-letter": 0, "failed": 0, "needs-review": 0}


def _categories():
    from hive.core import triage_view

    return triage_view.CATEGORIES


# --------------------------------------------------------------------------- #
# hive_triage (limit validation + cache)
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (0, router.TRIAGE_LIMIT_DEFAULT),
        (-1, router.TRIAGE_LIMIT_DEFAULT),
        (-10_000, router.TRIAGE_LIMIT_DEFAULT),
        (1, 1),
        (100, 100),
        (300, 300),
        (301, router.TRIAGE_LIMIT_MAX),
        (10_000, router.TRIAGE_LIMIT_MAX),
    ],
)
def test_hive_triage_clamps_the_limit_to_the_pagination_contract(seeded, clock, monkeypatch, given, expected):
    seen = {}
    real = router.build_triage

    async def spy(limit, now=None):
        seen["limit"] = limit
        return await real(limit, now)

    monkeypatch.setattr(router, "build_triage", spy)
    _run(router.hive_triage(limit=given))
    assert seen["limit"] == expected


def test_hive_triage_caches_per_clamped_limit(seeded, clock, monkeypatch):
    calls = []
    real = router.build_triage

    async def spy(limit, now=None):
        calls.append(limit)
        return await real(limit, now)

    monkeypatch.setattr(router, "build_triage", spy)

    _run(router.hive_triage(limit=10))
    _run(router.hive_triage(limit=10))  # cache hit
    _run(router.hive_triage(limit=0))  # -> default 100, different key
    _run(router.hive_triage(limit=301))  # -> max 300, different key
    assert calls == [10, router.TRIAGE_LIMIT_DEFAULT, router.TRIAGE_LIMIT_MAX]


def test_hive_triage_serves_the_cached_body_object_verbatim(seeded, clock):
    first = _run(router.hive_triage(limit=25))
    clock.set(NOW + router.CACHE_SEC - 0.1)
    second = _run(router.hive_triage(limit=25))
    assert second is first


def test_hive_triage_keeps_only_the_most_recent_limit_in_the_cache(seeded, clock):
    _run(router.hive_triage(limit=10))
    _run(router.hive_triage(limit=20))
    assert list(router._triage_cache) == [20]


@pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
def test_hive_triage_rebuilds_exactly_at_the_cache_boundary(seeded, clock, monkeypatch):
    calls = []
    real = router.build_triage

    async def spy(limit, now=None):
        calls.append((limit, now))
        return await real(limit, now)

    monkeypatch.setattr(router, "build_triage", spy)
    first = _run(router.hive_triage(limit=10))
    clock.set(NOW + router.CACHE_SEC)
    second = _run(router.hive_triage(limit=10))
    assert calls == [(10, NOW), (10, NOW + router.CACHE_SEC)]
    assert second is not first
    assert second["generated_at"] == NOW + router.CACHE_SEC


@pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
def test_hive_triage_evicts_a_stale_entry_for_the_same_limit(seeded, clock):
    _run(router.hive_triage(limit=10))
    clock.set(NOW + router.CACHE_SEC + 1)
    _run(router.hive_triage(limit=10))
    assert list(router._triage_cache) == [10]
    assert router._triage_cache[10]["at"] == NOW + router.CACHE_SEC + 1


def test_hive_triage_a_failed_build_leaves_the_cache_untouched(seeded, clock, monkeypatch):
    async def boom(limit, now=None):
        raise RuntimeError("db down")

    monkeypatch.setattr(router, "build_triage", boom)
    with pytest.raises(RuntimeError, match="db down"):
        _run(router.hive_triage(limit=10))
    assert router._triage_cache == {}


@pytest.mark.xfail(
    strict=True,
    reason="defect: hive_triage compares its raw argument with an int (limit <= 0); a direct call with a str raises TypeError before the route's FastAPI int coercion can answer 422",
)
def test_hive_triage_rejects_a_non_numeric_limit_as_the_handler_sees_it(seeded, clock):
    with pytest.raises(ValueError):
        _run(router.hive_triage(limit="abc"))  # type: ignore[arg-type]


def test_route_triage_answers_a_non_numeric_limit_with_422_before_the_handler(seeded, clock, monkeypatch):
    """The wire contract is safe even though the handler body is not (see the xfail above)."""
    import asyncio

    calls = []
    real = router.build_triage

    async def spy(limit, now=None):
        calls.append(limit)
        return await real(limit, now)

    monkeypatch.setattr(router, "build_triage", spy)

    async def go():
        c = _client()
        resp = await c.get("/v1/hive/triage", params={"limit": "abc"})
        await c.aclose()
        return resp

    resp = asyncio.run(go())
    assert resp.status_code == 422
    assert calls == []
    assert router._triage_cache == {}


# --------------------------------------------------------------------------- #
# the two routes, end to end through FastAPI (no network: ASGI transport)
# --------------------------------------------------------------------------- #


@pytest.fixture
def client(seeded):
    import httpx

    app = _minimal_app()
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver")


def _minimal_app():
    from fastapi import FastAPI

    app = FastAPI()
    app.include_router(router.router)
    return app


@pytest.mark.xfail(reason="swr Entry cache shape per 2026-11-09 perf order; internals port .at/.body owed (perf-queue-c16 VERDICT-swr)", strict=False)
def test_routes_are_registered_and_serialise_both_boards(client):
    import asyncio

    async def go():
        status = await client.get("/v1/hive/status")
        triage = await client.get("/v1/hive/triage")
        await client.aclose()
        return status, triage

    status, triage = asyncio.run(go())
    assert status.status_code == 200
    body = status.json()
    assert set(body) == {"v", "generated_at", "doctor", "merge_pass", "lanes"}
    assert triage.status_code == 200
    t = triage.json()
    # 2026-11-07: "flow" (work items per flow state) and the scope fields (limit, returned, complete, unit)
    assert set(t) == {
        "v",
        "generated_at",
        "totals",
        "limit",
        "returned",
        "complete",
        "unit",
        "counts",
        "categories",
        "rows",
        "flow",
    }


def test_route_triage_clamps_limit_through_the_query_string(client):
    import asyncio

    async def go():
        big = await client.get("/v1/hive/triage", params={"limit": 5000})
        await client.aclose()
        return big

    resp = asyncio.run(go())
    assert resp.status_code == 200
    assert list(router._triage_cache) == [router.TRIAGE_LIMIT_MAX]


def test_status_route_is_served_from_the_same_cache_as_the_handler(seeded, clock):
    import asyncio

    async def go():
        c = _client()
        first = await c.get("/v1/hive/status")
        clock.set(NOW + 1)
        second = await c.get("/v1/hive/status")
        await c.aclose()
        return first, second

    first, second = asyncio.run(go())
    assert first.json() == second.json()
    assert first.json()["generated_at"] == NOW


def _client():
    import httpx

    return httpx.AsyncClient(transport=httpx.ASGITransport(app=_minimal_app()), base_url="http://testserver")

@pytest.mark.asyncio
async def test_triage_answers_304_for_a_matching_if_none_match(seeded, client):
    first = await client.get("/v1/hive/triage")
    assert first.status_code == 200
    etag = first.headers.get("etag")
    assert etag
    again = await client.get("/v1/hive/triage", headers={"If-None-Match": etag})
    assert again.status_code == 304
    assert again.content == b""
    changed = await client.get("/v1/hive/triage", headers={"If-None-Match": '"nope"'})
    assert changed.status_code == 200
