"""GPU slot budget (operator 2026-11-08, PRIORITY 0).

Every claimed build job whose effective coder route is a GPU pool role
occupies ONE engine slot. Slots come from the engine's own metrics
(``max_num_seqs``), never a hardcoded number; the claim path refuses a new
job once ``slots - reserve`` jobs are claimed. The model names, metrics URL
and caps are registry (role-slot) facts — this module only does the arithmetic.
"""

from __future__ import annotations

from hive.cp import gpu_slots, placer

METRICS = 'vllm:cache_config_info{max_num_seqs="16",model="some-coder"} 1.0\n'


def test_slots_come_from_the_engine_metric():
    assert gpu_slots.slots_from_text(METRICS) == 16
    assert gpu_slots.slots_from_text("nothing here") is None


def test_the_env_override_wins(monkeypatch):
    monkeypatch.setenv("HIVE_GPU_SLOTS", "10")
    assert gpu_slots.read_slots() == 10


def test_no_url_or_override_means_unknown_never_a_guess(monkeypatch):
    monkeypatch.delenv("HIVE_GPU_SLOTS", raising=False)
    monkeypatch.delenv("HIVE_GPU_METRICS_URL", raising=False)
    assert gpu_slots.read_slots() is None


def test_the_cap_reserves_review_slots():
    assert gpu_slots.claim_cap(16, reserve=3) == 13
    assert gpu_slots.claim_cap(4, reserve=3) == 1


def test_effective_model_and_unpinned_default():
    assert gpu_slots.effective_model(["some-coder"], default_model="fallback") == "some-coder"
    assert gpu_slots.effective_model(None, default_model="fallback") == "fallback"
    assert gpu_slots.effective_model(["", " some-coder "], default_model="fallback") == "some-coder"


def test_thirty_claimed_jobs_never_exceed_the_cap():
    slots = 16
    claimed = 0
    allowed = 0
    for _ in range(30):
        if gpu_slots.slot_available(claimed, slots, reserve=3):
            claimed += 1
            allowed += 1
    assert allowed == 13
    assert claimed == 13


def test_no_slots_read_means_no_enforcement():
    assert gpu_slots.slot_available(1000, None) is True


def test_the_claim_reason_is_role_named_not_model_named():
    assert placer.Reason.ROLE_POOL_CAP.value == "role_pool_cap"


def test_claimed_counts_only_the_role_models_and_counts_offered_as_reserved():
    rows = [
        ("claimed", "some-coder"),
        ("running", "SOME-CODER"),
        ("offered", "some-coder"),  # routed to a worker: the slot is reserved
        ("claimed", "deepseek-flash"),
        ("queued", "some-coder"),
        ("done", "some-coder"),
    ]
    assert gpu_slots.claimed(rows, ("some-coder",)) == 3


def test_the_claim_update_is_atomic_under_the_cap():
    import sqlite3

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, status TEXT, claimed_model TEXT)")
    for i in range(13):
        conn.execute("INSERT INTO jobs VALUES (?, 'claimed', 'some-coder')", (f"c{i}",))
    conn.execute("INSERT INTO jobs VALUES ('new', 'queued', NULL)")
    placeholders = ",".join("?" * 1)
    guard = (
        "UPDATE jobs SET status='claimed', claimed_model='some-coder' WHERE id=? "
        "AND (SELECT COUNT(*) FROM jobs WHERE status IN ('offered', 'claimed', 'running') "
        f"AND id != ? AND lower(claimed_model) IN ({placeholders})) < ?"
    )
    assert conn.execute(guard, ("new", "new", "some-coder", 13)).rowcount == 0
    assert conn.execute(guard, ("new", "new", "some-coder", 14)).rowcount == 1


def test_an_offered_row_reserves_a_slot_but_its_own_transition_is_free():
    import sqlite3

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE jobs (id TEXT PRIMARY KEY, status TEXT, claimed_model TEXT)")
    for i in range(12):
        conn.execute("INSERT INTO jobs VALUES (?, 'claimed', 'some-coder')", (f"c{i}",))
    # 'mine' is already offered: the slot is reserved (13 holders) ...
    conn.execute("INSERT INTO jobs VALUES ('mine', 'offered', 'some-coder')")
    placeholders = ",".join("?" * 1)
    guard = (
        "UPDATE jobs SET status='claimed', claimed_model='some-coder' WHERE id=? "
        "AND (SELECT COUNT(*) FROM jobs WHERE status IN ('offered', 'claimed', 'running') "
        f"AND id != ? AND lower(claimed_model) IN ({placeholders})) < ?"
    )
    # ... but claiming it is a transition, not a 14th consumer: allowed at cap 13.
    assert conn.execute(guard, ("mine", "mine", "some-coder", 13)).rowcount == 1
    # a NEW queued job is still refused: 13 others hold the pool.
    conn.execute("INSERT INTO jobs VALUES ('other', 'queued', NULL)")
    assert conn.execute(guard, ("other", "other", "some-coder", 13)).rowcount == 0
