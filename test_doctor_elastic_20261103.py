"""Elastic capacity (operator 2026-11-03: "we need elastic scaling for coding and reviewing").

Review slots, the per-route cap, the open-fix valve and the per-pass review submissions
follow the backlog: the configured value is the floor, one slot is added per N open rows,
a hard ceiling stops it, and an idle board gets the floor back.
"""

import pytest

from hive.workers import doctor, doctor_author_gap, doctor_elastic, doctor_review


@pytest.fixture(autouse=True)
def _reset(monkeypatch):
    monkeypatch.setattr(doctor_elastic, "ENABLED", True)  # conftest pins it off for the other tests
    doctor_elastic.set_backlog(0)
    yield
    doctor_elastic.set_backlog(0)


def test_scaled_is_the_floor_plus_one_per_n_rows_up_to_the_ceiling():
    assert doctor_elastic.scaled(3, 3, 10) == 3  # empty board: the floor
    doctor_elastic.set_backlog(2)
    assert doctor_elastic.scaled(3, 3, 10) == 3
    doctor_elastic.set_backlog(3)
    assert doctor_elastic.scaled(3, 3, 10) == 4
    doctor_elastic.set_backlog(9)
    assert doctor_elastic.scaled(3, 3, 10) == 6
    doctor_elastic.set_backlog(500)
    assert doctor_elastic.scaled(3, 3, 10) == 10  # the ceiling
    doctor_elastic.set_backlog(0)
    assert doctor_elastic.scaled(3, 3, 10) == 3  # it falls back with the backlog


def test_a_base_above_the_ceiling_or_a_bad_step_is_left_alone():
    doctor_elastic.set_backlog(100)
    assert doctor_elastic.scaled(12, 3, 10) == 12  # never lowered below the configured base
    assert doctor_elastic.scaled(3, 0, 10) == 3
    assert doctor_elastic.scaled(3, 3, 3) == 3


def test_it_can_be_pinned_off(monkeypatch):
    doctor_elastic.set_backlog(100)
    monkeypatch.setattr(doctor_elastic, "ENABLED", False)
    assert doctor_elastic.scaled(3, 3, 10) == 3


def test_the_review_runner_the_route_cap_and_the_fixer_valve_follow_the_backlog():
    doctor_elastic.set_backlog(0)
    base_reviews, base_route = doctor_review.max_concurrent(), doctor_review.route_ceiling()
    base_fixes, base_submit = doctor_author_gap.max_open(), doctor.review_submit_max()
    assert base_reviews == doctor_review.MAX_CONCURRENT and base_fixes == doctor_author_gap.MAX_OPEN
    doctor_elastic.set_backlog(30)
    assert doctor_review.max_concurrent() > base_reviews
    assert doctor_review.route_ceiling() >= base_route
    assert doctor_review.route_ceiling() <= doctor_review.max_concurrent()
    assert doctor_author_gap.max_open() > base_fixes
    assert doctor.review_submit_max() > base_submit
    assert doctor_review.max_concurrent() <= doctor_elastic.REVIEW_CEIL
    assert doctor_author_gap.max_open() <= doctor_elastic.FIX_CEIL
    assert doctor.review_submit_max() <= doctor_elastic.SUBMIT_CEIL


def test_the_review_pool_is_sized_for_the_ceiling_not_the_floor():
    import inspect

    src = inspect.getsource(doctor_review.DoctorReviewer.__init__)
    assert "doctor_elastic.REVIEW_CEIL" in src


def test_the_fix_valve_uses_the_scaled_cap():
    row = {"id": "x"}
    facts = {"valve": {"open": doctor_author_gap.MAX_OPEN, "today": 0}}
    assert doctor_author_gap.MAX_OPEN < doctor_elastic.FIX_CEIL
    doctor_elastic.set_backlog(0)
    assert int(facts["valve"]["open"]) >= doctor_author_gap.max_open()  # at the floor: full
    doctor_elastic.set_backlog(60)
    assert int(facts["valve"]["open"]) < doctor_author_gap.max_open()  # backlog: room for more
    assert row


ALL = [
    "qwen38",
    "deepseek-flash",
    "MiniMax-M3.1-Flash",
    "mimo-v2.6-flash",
    "muse-spark-1.3-contributor",
    "nvidia/nemotron-3-ultra-550b-a55b",
    "MiniMax-M3",
    "zai-org/glm-5.3",
]
CAPS = {
    "qwen38": 8,
    "deepseek-flash": 12,
    "MiniMax-M3.1-Flash": 5,
    "mimo-v2.6-flash": 6,
    "muse-spark-1.3-contributor": 4,
    "nvidia/nemotron-3-ultra-550b-a55b": 3,
    "MiniMax-M3": 3,
    "zai-org/glm-5.3": 2,
}


def load(**kw):
    """Every capped model idle except the named ones (``__`` stands for ``-``/``.``/``/`` in a name)."""
    base = {m: 0 for m in ALL}
    for key, value in kw.items():
        base[
            {
                "qwen": "qwen38",
                "ds": "deepseek-flash",
                "mmflash": "MiniMax-M3.1-Flash",
                "mimo": "mimo-v2.6-flash",
                "muse": "muse-spark-1.3-contributor",
                "nemo": "nvidia/nemotron-3-ultra-550b-a55b",
                "m3": "MiniMax-M3",
                "glm": "zai-org/glm-5.3",
            }[key]
        ] = value
    doctor_elastic.set_model_load(base)


def test_the_first_attempt_prefers_free_qwen38_until_it_fills_then_spreads(monkeypatch):
    monkeypatch.setattr(doctor_elastic, "MODEL_CAPS", CAPS)
    routing = {"minimax": "usable", "deepseek_peak": False}
    pick = lambda: doctor_author_gap.pick_fixer(1, routing, avoid_families=set())[1]  # noqa: E731
    load()
    assert pick() == "qwen38"  # idle board: the free local model first
    load(qwen=8)  # at the cap: never overcommitted
    assert pick() != "qwen38"
    load(qwen=7)  # nearly full: the spill goes to an idle paid route
    assert pick() != "qwen38"
    # the spill is spread, not piled: the least loaded of the others wins each time
    load(qwen=8, ds=6, mmflash=1, mimo=3, muse=2, nemo=2)
    assert pick() == "MiniMax-M3.1-Flash"
    load(qwen=8, ds=1, mmflash=5, mimo=3, muse=4, nemo=3)
    assert pick() == "deepseek-flash"  # MiniMax, Muse and Nemotron are at their caps


def test_reviewer_models_code_too(monkeypatch):
    """Interchangeable (operator 2026-11-03): Muse and Nemotron-ultra are in the coder pool."""
    monkeypatch.setattr(doctor_elastic, "MODEL_CAPS", CAPS)
    routing = {"minimax": "usable", "deepseek_peak": False}
    load(qwen=8, ds=12, mmflash=5, mimo=6)  # every classic coder is full
    rung, model = doctor_author_gap.pick_fixer(1, routing, avoid_families=set())
    assert model in ("muse-spark-1.3-contributor", "nvidia/nemotron-3-ultra-550b-a55b")
    # but never another EIH model, and never the reviewer's own family
    assert doctor_author_gap.pick_fixer(1, routing, avoid_families={"meta", "nvidia"}) is not None
    assert doctor_author_gap.pick_fixer(1, routing, avoid_families={"meta", "nvidia"})[1] not in (
        "muse-spark-1.3-contributor",
        "nvidia/nemotron-3-ultra-550b-a55b",
    )


def test_later_attempts_use_their_own_rung_and_spread_inside_it(monkeypatch):
    monkeypatch.setattr(doctor_elastic, "MODEL_CAPS", CAPS)
    routing = {"minimax": "usable", "deepseek_peak": False}
    load(ds=6, mmflash=4, mimo=5, muse=3, nemo=2)
    rung, model = doctor_author_gap.pick_fixer(2, routing, avoid_families=set())
    assert rung == 1 and model in (
        "deepseek-flash",
        "MiniMax-M3.1-Flash",
        "mimo-v2.6-flash",
        "muse-spark-1.3-contributor",
        "nvidia/nemotron-3-ultra-550b-a55b",
    )
    # everything saturated: nothing to pick, never an overcommit
    load(qwen=8, ds=12, mmflash=5, mimo=6, muse=4, nemo=3, m3=3, glm=2)
    assert doctor_author_gap.pick_fixer(2, routing, avoid_families=set()) is None


def test_caps_parse_and_a_disabled_controller_never_saturates(monkeypatch):
    monkeypatch.setenv("HIVE_DOCTOR_MODEL_CAPS", "qwen38=4, deepseek-flash=9,bad,x=y")
    assert doctor_elastic._caps() == {"qwen38": 4, "deepseek-flash": 9}
    monkeypatch.setattr(doctor_elastic, "MODEL_CAPS", {"qwen38": 1})
    doctor_elastic.set_model_load({"qwen38": 5})
    assert doctor_elastic.saturated("qwen38")
    monkeypatch.setattr(doctor_elastic, "ENABLED", False)
    assert not doctor_elastic.saturated("qwen38")


def test_the_model_load_is_counted_from_the_claimed_listing(monkeypatch):
    jobs = [
        {"claimed_model": "qwen38"},
        {"claimed_model": "qwen38"},
        {"claimed_model": "deepseek-flash"},
        {"claimed_model": "none"},
        {},
    ]
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: (200, {"jobs": jobs}))
    doctor.refresh_model_load()
    assert doctor_elastic.model_load("qwen38") == 2 and doctor_elastic.model_load("deepseek-flash") == 1
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: (500, None))
    doctor.refresh_model_load()  # a failed read keeps the last counts
    assert doctor_elastic.model_load("qwen38") == 2


VLLM = """# HELP x
vllm:num_requests_running{engine="0",model_name="qwen38"} 16.0
vllm:num_requests_waiting{engine="0",model_name="qwen38"} 5.0
vllm:kv_cache_usage_perc{engine="0",model_name="qwen38"} 0.59
"""


def test_vllm_metrics_are_parsed():
    assert doctor_elastic.parse_vllm_metrics(VLLM) == {"running": 16.0, "waiting": 5.0, "kv": 0.59}
    assert doctor_elastic.parse_vllm_metrics("nothing here") == {}


def test_a_backed_up_model_server_is_saturated_whatever_the_job_count_says(monkeypatch):
    monkeypatch.setattr(doctor_elastic, "MODEL_CAPS", {"qwen38": 8})
    doctor_elastic.set_model_load({"qwen38": 2})  # the board shows only 2 jobs ...
    assert not doctor_elastic.saturated("qwen38")
    doctor_elastic.set_backend("qwen38", {"running": 16, "waiting": 5, "kv": 0.6})  # ... but vLLM has a queue
    assert doctor_elastic.saturated("qwen38")
    doctor_elastic.set_backend("qwen38", {"running": 4, "waiting": 0, "kv": 0.95})  # KV cache nearly full
    assert doctor_elastic.saturated("qwen38")
    doctor_elastic.set_backend("qwen38", {"running": 4, "waiting": 0, "kv": 0.3})
    assert not doctor_elastic.saturated("qwen38")
    doctor_elastic.set_backend("qwen38", None)


def test_the_backend_probe_failure_carries_no_signal(monkeypatch):
    monkeypatch.setattr(doctor_elastic, "METRICS_URLS", {"qwen38": "http://x/metrics"})
    doctor_elastic.set_backend("qwen38", {"running": 99, "waiting": 9, "kv": 0.99})
    doctor_elastic.refresh_backends(lambda url: (_ for _ in ()).throw(OSError("down")))
    assert not doctor_elastic.saturated("qwen38")
    doctor_elastic.refresh_backends(lambda url: VLLM)
    assert doctor_elastic.saturated("qwen38")
    doctor_elastic.set_backend("qwen38", None)
