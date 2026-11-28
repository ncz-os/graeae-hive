"""Complexity tier x model strength (operator 2026-11-09: "strength floors"; strength = zoder SWE/Elo corpus)."""

import pytest  # noqa: E402

from hive import review_policy as rp
from hive import review_queue
from hive.cp import complexity
from hive.workers import doctor_closure
from hive.workers import doctor_remediation as dr

FIXTURE = __import__("pathlib").Path(__file__).resolve().parent / "fixtures" / "model-strength.json"


@pytest.fixture(autouse=True)
def _fleet_strength_snapshot(monkeypatch):
    from hive import review_policy

    monkeypatch.setenv(review_policy.STRENGTH_ENV, str(FIXTURE))
    review_policy._CACHE["key"] = None


def _row(files, **kw):
    return {"id": "j", "status": "needs-review", "result": {"files_changed": files}, **kw}


def test_strength_comes_from_the_snapshot_by_exact_model():
    assert rp.strength("qwen38") == rp.strength("tydeus-coder") == 0.763
    assert rp.strength("cerberus-reviewer") == 0.5
    assert rp.strength("tydeus-reviewer") == 0.431  # its own corpus row (gemma-4-26b-a4b), never gemma-31b's


def test_light_stays_light_and_unknown_is_standard():
    assert complexity.effective_tag("light", "light") == "light"
    assert complexity.effective_tag(None, None) == "standard"
    assert complexity.effective_tag("light", "heavy") == "heavy"


def test_tier_from_the_delivered_files_ignores_workspace_scratch():
    assert rp.tier_of(_row(["docs/a.md", "tests/test_x.py", ".scratch/r.json"])) == "light"
    assert rp.tier_of(_row(["hive/bus/app.py"])) == "standard"
    assert rp.tier_of(_row(["hive/core/secrets.py"])) == "critical"
    assert rp.tier_of(_row([f"hive/m{i}.py" for i in range(12)])) == "heavy"


def test_floors_pick_who_may_review():
    assert rp.reviewer_eligible("gpt-oss-20b", "light")  # light volume goes to the local reviewers
    assert rp.reviewer_eligible("tydeus-reviewer", "light")  # gemma-4-26B 0.431
    assert not rp.reviewer_eligible("gpt-oss-20b", "standard")
    assert rp.reviewer_eligible("qwen38", "standard")
    assert not rp.reviewer_eligible("qwen38", "heavy")
    assert rp.reviewer_eligible("deepseek-flash", "heavy")
    assert not rp.reviewer_eligible("muse-spark-1.3-contributor", "standard")  # advisory only
    assert rp.reviewer_eligible("MiniMax-M3.1-Flash", "light") and not rp.reviewer_eligible(
        "MiniMax-M3.1-Flash", "standard"
    )


def test_policy_off_restores_every_reviewer():
    assert rp.reviewer_eligible("gpt-oss-20b", "critical", env={rp.POLICY_ENV: "off"})


def test_critical_needs_two_distinct_strong_families():
    fam = review_queue.family_of
    assert not rp.approvals_meet(["deepseek-flash"], "critical", family_of=fam)
    assert rp.approvals_meet(["deepseek-flash"], "heavy", family_of=fam)
    assert not rp.approvals_meet(["deepseek-flash"], "heavy", family_of=fam, author_families=["deepseek"])


def test_qwen_is_strong_for_standard_work_only_with_the_job():
    row = _row(["hive/bus/app.py"])
    assert dr.is_strong_reviewer("qwen38", job=row)
    assert not dr.is_strong_reviewer("qwen38")
    assert not dr.is_strong_reviewer("qwen38", job=_row([f"hive/m{i}.py" for i in range(12)]))  # heavy
    assert not dr.is_strong_reviewer("muse-spark-1.3-contributor", job=row)
    assert dr.is_strong_reviewer("deepseek-flash", job=row)
    assert doctor_closure.quorum_strong("qwen38")


def test_the_shared_picker_returns_only_eligible_reviewers_cheapest_local_first():
    roster = [
        {"id": "g", "model_id": "gpt-oss-20b", "family": "openai", "location": "local", "concurrency": 4, "flags": {}},
        {"id": "q", "model_id": "qwen38", "family": "alibaba", "location": "local", "concurrency": 4, "flags": {}},
        {
            "id": "m",
            "model_id": "MiniMax-M3",
            "family": "minimax",
            "location": "provider",
            "concurrency": 1,
            "flags": {},
        },
        {
            "id": "f",
            "model_id": "MiniMax-M3.1-Flash",
            "family": "minimax",
            "location": "provider",
            "concurrency": 1,
            "flags": {},
        },
        {
            "id": "d",
            "model_id": "deepseek-flash",
            "family": "deepseek",
            "location": "provider",
            "concurrency": 8,
            "flags": {},
        },
    ]
    ids = [r["id"] for r in review_queue.pick_reviewers("claude-opus-5-5", roster, tier="standard")]
    assert ids == ["q", "m", "d"]
    ids = [r["id"] for r in review_queue.pick_reviewers("claude-opus-5-5", roster, tier="light")]
    # cost class first (local, subscription, metered), strongest first inside a class (operator 2026-11-09)
    assert ids == ["q", "g", "m", "f", "d"]
    ids = [r["id"] for r in review_queue.pick_reviewers("claude-opus-5-5", roster, tier="heavy")]
    assert ids == ["d"]


def test_cost_class_orders_before_strength():
    import calendar

    noon = calendar.timegm((2026, 11, 9, 15, 0, 0))  # 15Z: inside the EIH good window
    night = calendar.timegm((2026, 11, 9, 23, 0, 0))  # 23Z: outside it
    assert rp.cost_class("qwen38", noon) == 0
    assert rp.cost_class("nvidia/nemotron-3-ultra-550b-a55b", noon) == 1
    assert rp.cost_class("nvidia/nemotron-3-ultra-550b-a55b", night) > rp.cost_class("deepseek-flash", night)
    assert rp.cost_class("MiniMax-M3", noon) < rp.cost_class("mimo-v2.6-pro", noon) < rp.cost_class("deepseek-flash")
    keys = sorted(["deepseek-flash", "MiniMax-M3", "qwen38", "gpt-oss-20b"], key=rp.order_key)
    assert keys == ["qwen38", "gpt-oss-20b", "MiniMax-M3", "deepseek-flash"]
    assert rp.cost_class("brand-new-model") == rp.UNKNOWN_COST_CLASS


def test_critical_work_pairs_deepseek_with_gemini_argon():
    critical = _row(["hive/core/secrets.py"])
    assert rp.tier_of(critical) == "critical"
    assert dr.is_strong_reviewer("gemini-4-argon", job=critical)
    assert dr.is_strong_reviewer("deepseek-flash", job=critical)
    # 0.777: below the 0.80 review floor but at the 0.74 second floor (operator 2026-11-12), so it may be the
    # second family -- never the top approval
    assert dr.is_strong_reviewer("gemini-3.6-flash", job=critical)
    assert not dr.is_strong_reviewer("gemini-3.6-flash", job=_row(["hive/cp/runner.py"], complexity="heavy"))
    fam = review_queue.family_of
    assert fam("gemini-4-argon") == "google" != fam("deepseek-flash")
    assert not rp.approvals_meet(["deepseek-flash"], "critical", family_of=fam)
    assert rp.approvals_meet(["deepseek-flash", "gemini-4-argon"], "critical", family_of=fam)
    assert rp.approvals_meet(["deepseek-flash", "gemini-3.6-flash"], "critical", family_of=fam)
    assert not rp.approvals_meet(["gemini-3.6-flash", "qwen38"], "critical", family_of=fam)
    assert doctor_closure.quorum_strong("gemini-4-argon")
