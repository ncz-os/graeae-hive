"""GPU role-slot pool: one active lease = one slot on the shared engine.

Operator 2026-11-08: "we can only run as many qwen jobs on workers that we have
available slots on the gpu" — generalised 2026-11-08 19:55Z: the capacity lives
in the role-slot registry, never in a model-named constant. The engine serves N
concurrent sequences; without a cap every registered worker holds a lease and
the engine's queue starves. Authoring work stops at the role's author ceiling;
review/verify keep the reserve slots so the pool cannot starve itself.
"""

from hive.core.role_slots import RoleSlot
from hive.cp import gpu_slots


def _pool(**meta):
    base = {
        "pool_default": True,
        "pool_author_ceiling": 10,
        "pool_hard_ceiling": 13,
        "pool_reserve": 3,
        "pool_reserve_kinds": ["review", "verify"],
    }
    base.update(meta)
    return RoleSlot(
        name="author.local-gpu",
        capabilities=frozenset({"author", "review", "verify"}),
        cost_class="local",
        spill_rank=10,
        hard_cap_reason="gpu_slots",
        models=("test-coder",),
        providers=("local",),
        metadata=base,
    )


def test_route_matches_registered_model_any_provider():
    role = _pool()
    assert gpu_slots.route_pool_role([role], "test-coder")
    assert gpu_slots.route_pool_role([role], " TEST-CODER ")
    assert not gpu_slots.route_pool_role([role], "deepseek-flash")
    assert not gpu_slots.route_pool_role([role], "")


def test_default_caps_leave_a_review_reserve():
    caps = gpu_slots.role_caps(_pool())
    assert caps.hard_ceiling == 13  # total ceiling, all kinds
    assert caps.author_ceiling == 10
    assert caps.author_ceiling < caps.hard_ceiling
    assert caps.reserve == 3


def test_authoring_blocked_at_author_cap_but_reviews_still_claim():
    role = _pool()
    caps = gpu_slots.role_caps(role)
    n = caps.author_ceiling
    assert gpu_slots.pool_allows("build:zeroclaw", n - 1, caps)
    assert not gpu_slots.pool_allows("build:zeroclaw", n, caps)
    assert not gpu_slots.pool_allows("build:zeroclaw", caps.hard_ceiling + 5, caps)
    # review and verify kinds use the reserve
    assert gpu_slots.pool_allows("review:build:zeroclaw", n, caps)
    assert gpu_slots.pool_allows("verify:build:zeroclaw", n + 2, caps)
    # no authoring running: reviews may fill every slot up to the total
    assert gpu_slots.pool_allows("review:build:zeroclaw", caps.hard_ceiling - 1, caps)
    assert not gpu_slots.pool_allows("review:build:zeroclaw", caps.hard_ceiling, caps)


def test_ten_queued_authoring_jobs_never_exceed_the_cap():
    caps = gpu_slots.role_caps(_pool())
    occupancy, claimed = 0, 0
    for _ in range(30):
        if gpu_slots.pool_allows("build:zeroclaw", occupancy, caps):
            occupancy += 1
            claimed += 1
    assert claimed == caps.author_ceiling


def test_total_never_exceeds_hard_max_for_any_kind_mix():
    caps = gpu_slots.role_caps(_pool())
    occupancy = 0
    for kind in ["build:zeroclaw"] * 30 + ["review:build:zeroclaw"] * 30 + ["verify:x"] * 30:
        if gpu_slots.pool_allows(kind, occupancy, caps):
            occupancy += 1
    assert occupancy == caps.hard_ceiling == 13


def test_reviews_alone_fill_the_whole_pool():
    caps = gpu_slots.role_caps(_pool())
    occupancy = 0
    while gpu_slots.pool_allows("review:build:zeroclaw", occupancy, caps):
        occupancy += 1
    assert occupancy == 13


def test_a_job_wants_the_pool_role_for_its_effective_model():
    role = _pool()
    # unpinned jobs default to the pool_default role's first model
    assert gpu_slots.job_pool_role([role], None) is role
    assert gpu_slots.job_pool_role([role], ["test-coder"]) is role
    assert gpu_slots.job_pool_role([role], ["deepseek-flash"]) is None


def test_a_role_without_pool_metadata_still_has_safe_caps():
    plain = RoleSlot(
        name="reviewer.free-api",
        capabilities=frozenset({"review"}),
        cost_class="free",
        spill_rank=20,
    )
    caps = gpu_slots.role_caps(plain)
    assert caps.hard_ceiling == 0  # 0 = no declared capacity = no claims
    assert not gpu_slots.pool_allows("review:x", 0, caps)
