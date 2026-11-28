"""Doctor reviewer rotation and the Muse truncation root cause (operator 2026-11-03).

"Fix the stuck review, why is Muse truncating." Row 01a1988f (graeae-hive,
hv/gh-worker-line-merge-20261031) parked on ``strong_review_exhausted`` after
12 Muse reviews of one head all ended ``truncated``.

1. ROOT CAUSE, replayed against the live Muse API (head d860447, 171 KB diff
   in 2 groups, 23,771 prompt tokens per group): the doctor sent no
   ``reasoning_effort``, and Muse reasons until the cap. Group 1 at
   max_tokens 16384 ended ``finish_reason=length`` with 16,382 reasoning
   tokens and EMPTY content; the same request needed 27,223 completion tokens
   with the provider default, 11,982 at ``medium`` and 4,450 at ``low``. The
   fake Muse below answers from those measured numbers.
2. ROTATION: an unsatisfactory review (truncated, empty, prose, invalid JSON,
   5xx, a verdict for another head) burns that FAMILY for the head: the next
   eligible family is asked at once, the failed one never again on that head,
   and the row is exhausted only once every eligible family failed.
3. AVAILABILITY: HTTP 410 (EIH retired ``z-ai/glm-5.3``) takes the route out
   for the UTC day; a 429 is a short per-route cooldown. Neither burns the
   family on the head.
"""

from __future__ import annotations

import json

import pytest

import test_doctor_owned_review_20261102 as base
from hive.workers import doctor_closure as dc
from hive.workers import doctor_review as rv
from hive.workers import route_breaker as rb
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

table_only = base.table_only
state = base.state
fleet = base.fleet
mirror = base.mirror

#: Measured completion tokens Muse needed for group 1 of the live replay, by reasoning_effort.
MUSE_NEEDS = {None: 27223, "medium": 11982, "low": 4450}


def fake_muse(model="muse-spark-1.3-contributor"):
    """Muse as measured: past ``max_tokens`` it stops with ``length`` and EMPTY content."""

    def answer(body):
        need = MUSE_NEEDS[body.get("reasoning_effort")]
        if need > int(body["max_tokens"]):
            return {"content": "", "finish": "length", "model": model}
        return base.honest(model)(body)

    return answer


def muse_route(fleet):
    return base.route(fleet, "meta-muse", "muse-spark-1.3", "meta")


# ── 1. the Muse root cause ──────────────────────────────────────────────────


def test_the_muse_profile_sends_an_explicit_reasoning_effort_with_headroom():
    prof = rv.profile_for({"id": "meta-muse", "model": "muse-spark-1.3-contributor", "family": "meta"})
    assert prof.reasoning_effort == "medium"
    assert prof.max_tokens > MUSE_NEEDS["medium"]
    retry = rv.length_retry_profile(prof)
    assert retry is not None and retry.reasoning_effort == "low" and retry.max_tokens >= prof.max_tokens


def test_a_large_group_gets_a_muse_verdict_in_one_call_not_a_truncation(fleet):
    """Before: 16384 tokens and no effort -> length, empty content, a second (32k) call."""
    r = muse_route(fleet)
    fleet.default["meta-muse"] = fake_muse()
    head = "d" * 40
    got = base._one(fleet, r, head)
    assert got["verdict"] is not None and got["failure"] == ""
    calls = fleet.calls("meta-muse")
    assert len(calls) == 1, [c[1].get("max_tokens") for c in calls]
    assert calls[0][1]["reasoning_effort"] == "medium"


def test_a_length_retry_drops_the_effort_to_low(fleet, monkeypatch):
    r = muse_route(fleet)
    head = "e" * 40
    # a group that would need more than the first cap even at medium
    monkeypatch.setitem(MUSE_NEEDS, "medium", 40000)
    fleet.default["meta-muse"] = fake_muse()
    got = base._one(fleet, r, head)
    assert got["verdict"] is not None
    sent = [(c[1].get("reasoning_effort"), c[1]["max_tokens"]) for c in fleet.calls("meta-muse")]
    assert sent == [("medium", 24576), ("low", 32768)]


# ── 2. rotation on any unsatisfactory review ────────────────────────────────

HEAD_OTHER = "f" * 40

UNSATISFACTORY = {
    "truncated": lambda body: {"content": "", "finish": "length"},
    "empty": lambda body: {"content": ""},
    "prose_only": lambda body: {"content": "Looks fine to me, nothing blocking."},
    "invalid_json": lambda body: {"content": '{"verdict": "approve", "reviewed_head": '},
    "http_503": lambda body: {"status": 503, "body": "overloaded"},
    "other_head": lambda body: {
        "content": json.dumps({"verdict": "approve", "reviewed_head": HEAD_OTHER, "findings": []})
    },
}


def three_families(fleet):
    return [
        base.route(fleet, "meta-muse", "muse-spark-1.3", "meta"),
        base.route(fleet, "xai-direct", "grok-4.7", "xai"),
        base.route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
    ]


def sweep_until(bus, row, state, doer, done, limit=8):
    for _ in range(limit):
        bus.sweep([row], state, doer)
        if done(row):
            return True
    return False


@pytest.mark.parametrize("how", sorted(UNSATISFACTORY))
def test_any_unsatisfactory_review_rotates_to_the_next_family_at_once(state, fleet, mirror, monkeypatch, how):
    """One route per attempt, so the rotation happens ACROSS attempts (the closure's ledger)."""
    monkeypatch.setattr(rv, "ATTEMPT_MAX_ROUTES", 1)
    monkeypatch.setattr(rv, "TRUNC_CHUNK", False)
    git_dir, head = mirror
    routes = three_families(fleet)
    fleet.default["meta-muse"] = UNSATISFACTORY[how]
    fleet.default["xai-direct"] = base.honest("grok-4.7")
    fleet.default["deepseek-direct"] = base.honest("deepseek-flash")
    doer = base.reviewer(state, fleet, routes, git_dir)
    row, bus = base.work_row(head), base.Bus()
    bus.sweep([row], state, doer)
    muse_calls = len(fleet.calls("meta-muse"))
    assert muse_calls >= 1
    assert sweep_until(bus, row, state, doer, lambda r: r["result"]["review_state"].get("reviewer_model"))
    rs = row["result"]["review_state"]
    assert rs["reviewer_model"] in ("grok-4.7", "deepseek-flash")  # the next family by order
    assert len(fleet.calls("meta-muse")) == muse_calls  # never asked again on this head
    assert "meta" in base.sr_of(row)["burned"]


def test_a_failed_family_is_not_asked_again_while_the_next_one_is_busy(state, fleet, mirror, monkeypatch):
    """Before: the only free route was the one that just failed, so it was asked again."""
    monkeypatch.setattr(rv, "ATTEMPT_MAX_ROUTES", 1)
    monkeypatch.setattr(rv, "TRUNC_CHUNK", False)
    git_dir, head = mirror
    routes = three_families(fleet)[:2]
    fleet.default["meta-muse"] = UNSATISFACTORY["truncated"]
    fleet.default["xai-direct"] = base.honest("grok-4.7")
    doer = base.reviewer(state, fleet, routes, git_dir)
    row, bus = base.work_row(head), base.Bus()
    bus.sweep([row], state, doer)
    first = len(fleet.calls("meta-muse"))
    doer.route_in_flight["xai-direct"] = 1  # xai at its slot cap
    for _ in range(3):
        bus.sweep([row], state, doer)
    assert len(fleet.calls("meta-muse")) == first
    assert not fleet.calls("xai-direct")
    doer.route_in_flight["xai-direct"] = 0
    assert sweep_until(bus, row, state, doer, lambda r: r["result"]["review_state"].get("reviewer_model"))
    assert row["result"]["review_state"]["reviewer_model"] == "grok-4.7"


def test_exhausted_only_once_every_eligible_family_failed_and_then_at_once(state, fleet, mirror, monkeypatch):
    monkeypatch.setattr(rv, "ATTEMPT_MAX_ROUTES", 1)
    monkeypatch.setattr(rv, "TRUNC_CHUNK", False)
    git_dir, head = mirror
    routes = three_families(fleet)
    fleet.default["meta-muse"] = UNSATISFACTORY["truncated"]
    fleet.default["xai-direct"] = UNSATISFACTORY["prose_only"]
    fleet.default["deepseek-direct"] = UNSATISFACTORY["http_503"]
    doer = base.reviewer(state, fleet, routes, git_dir)
    row, bus = base.work_row(head), base.Bus()
    for _ in range(6):
        bus.sweep([row], state, doer)
    asked = {rid: len(fleet.calls(rid)) for rid in ("meta-muse", "xai-direct", "deepseek-direct")}
    assert all(asked.values()), asked
    assert asked["deepseek-direct"] == 1  # a 503 is not retried on the route
    assert set(base.sr_of(row)["burned"]) == {"meta", "xai", "deepseek"}
    outcome, _new = dc.closure_one(
        row, children=[], pick=lambda r: [], submit=lambda *a: "", now=doer.clock(), direct=doer
    )
    assert outcome == "strong_review_exhausted"
    for _ in range(3):
        bus.sweep([row], state, doer)
    assert {rid: len(fleet.calls(rid)) for rid in asked} == asked  # nobody asked twice


def test_at_the_attempt_cap_an_untried_family_is_still_asked(state, fleet, mirror):
    """Before: past cap + extra attempts the row went to the operator with a family never asked."""
    git_dir, head = mirror
    routes = three_families(fleet)
    fleet.default["deepseek-direct"] = base.honest("deepseek-flash")
    doer = base.reviewer(state, fleet, routes, git_dir)
    row = base.work_row(head)
    now = doer.clock()
    row["result"]["review_state"] = {
        "strong_review": {
            "mode": dc.MODE_DIRECT,
            "state": dc.SR_FAILED,
            "head": head,
            "attempt": dc.CLOSURE_MAX_ATTEMPTS + dc.LADDER_EXTRA_ATTEMPTS,
            "last_failure": "truncated",
            "next_attempt_at": now - 1,
            "tried": [
                {"route": "meta-muse", "model_id": "muse-spark-1.3", "family": "meta", "failure": "truncated"},
                {"route": "xai-direct", "model_id": "grok-4.7", "family": "xai", "failure": "prose_only"},
            ],
        }
    }
    outcome, new = dc.closure_one(row, children=[], pick=lambda r: [], submit=lambda *a: "", now=now, direct=doer)
    assert outcome == "direct_review_started"
    assert new["strong_review"]["ladder"] == ["deepseek-direct"]


def test_the_ledger_outlives_the_twelve_entry_tried_cap():
    sr = {
        "burned": {"meta": "truncated"},
        "tried": [{"route": "xai-direct", "family": "xai", "failure": "busy"}] * 12,
    }
    assert dc.burned_families(sr) == {"meta": "truncated"}


def test_availability_failures_never_burn_a_family():
    tried = [
        {"route": "r", "family": f, "failure": failure}
        for f, failure in (("a", "rate_limit"), ("b", "gone"), ("c", "quota"), ("d", "busy"), ("e", "too_large"))
    ]
    assert dc.burned_families({"tried": tried}) == {}
    assert dc.burned_families({"tried": [{"family": "x", "failure": "overloaded"}]}) == {"x": "overloaded"}


# ── 3. 410 Gone and 429 ─────────────────────────────────────────────────────


def test_410_is_gone_and_429_is_a_rate_limit():
    assert rb.classify_http(410, "model reached its end of life") == rb.GONE
    assert rb.classify_anthropic(410, "") == rb.GONE
    assert rb.classify_http(429, "slow down") == rb.RATE_LIMIT
    assert rb.GONE in rb.ROUTE_CLASSES


def test_a_gone_route_is_out_for_the_utc_day_and_alerts_once():
    clock = base.Clock(1793700000.0)  # 2026-11-03T09:20Z
    alerts = []
    b = rb.Breakers(None, clock=clock, alert=lambda t, p: alerts.append(p))
    b.failure("nvidia-eih-glm", rb.GONE, detail="410")
    b.failure("nvidia-eih-glm", rb.GONE, detail="410")
    allowed, why, until = b.check("nvidia-eih-glm", take_probe=False)
    assert not allowed and why.startswith("gone until 2026-11-04T00:00")
    assert [a["kind"] for a in alerts] == ["route_model_gone"]
    clock.t = until + 1
    assert b.check("nvidia-eih-glm")[0]  # the next day: one half-open call


def test_one_429_opens_a_short_cooldown_at_once():
    """Before: three 429s inside ten minutes were needed, so the same route was asked again."""
    clock = base.Clock()
    b = rb.Breakers(None, clock=clock)
    b.failure("nvidia-eih", rb.RATE_LIMIT)
    allowed, _why, until = b.check("nvidia-eih", take_probe=False)
    assert not allowed and until == pytest.approx(clock.t + rb.RATE_LIMIT_OPEN_SEC)
    assert rb.RATE_LIMIT_OPEN_SEC <= 300


@pytest.mark.parametrize("status,body", [(410, "reached its end of life"), (429, "rate limited")])
def test_410_and_429_fail_over_in_the_same_attempt_without_burning_the_family(state, fleet, mirror, status, body):
    git_dir, head = mirror
    routes = three_families(fleet)[:2]
    fleet.default["meta-muse"] = {"status": status, "body": body}
    fleet.default["xai-direct"] = base.honest("grok-4.7")
    doer = base.reviewer(state, fleet, routes, git_dir)
    row, bus = base.work_row(head), base.Bus()
    assert sweep_until(bus, row, state, doer, lambda r: r["result"]["review_state"].get("reviewer_model"))
    assert row["result"]["review_state"]["reviewer_model"] == "grok-4.7"
    assert len(fleet.calls("meta-muse")) == 1  # never retried inside the cooldown
    assert "meta" not in base.sr_of(row).get("burned", {})
    assert doer.breakers.is_open("meta-muse")


def test_eih_glm_is_never_a_reviewer_and_glm_goes_through_arcee(state, fleet, mirror):
    """Operator 2026-11-03: EIH reviews only with Nemotron-ultra; GLM only via Arcee (paid, capped)."""
    git_dir, head = mirror
    routes = [
        base.route(fleet, "nvidia-eih-glm", "z-ai/glm-5.3-flash", "zhipu"),
        base.route(fleet, "arcee-direct", "zai-org/glm-5.3", "zhipu", paid=True),
    ]
    doer = base.reviewer(state, fleet, routes, git_dir)
    plan = doer.plan(base.work_row(head), author="MiniMax-M3")
    assert dict(plan.skipped)["nvidia-eih-glm"] == "z-ai/glm-5.3-flash on nvidia-eih-glm is never a reviewer"
    assert "nvidia-eih-glm" not in [r["id"] for r in plan.routes]


def test_the_rotation_order_is_the_operators(state, fleet, mirror, monkeypatch):
    """Muse, DeepSeek (off-peak), Nemotron-ultra, MiniMax, Arcee GLM, Anthropic (Codex is the gated rung)."""
    monkeypatch.setattr(rv, "ATTEMPT_MAX_ROUTES", 10)
    monkeypatch.setattr(dc, "_QUORUM_LOOKUP", {**dc._QUORUM_LOOKUP, "glm-5.3": "glm"})
    git_dir, head = mirror
    routes = [
        base.route(fleet, "anthropic", "claude-sonnet-5-5", "anthropic", kind="anthropic"),
        base.route(fleet, "arcee-direct", "zai-org/glm-5.3", "zhipu", paid=True),
        base.route(fleet, "minimax-m3", "MiniMax-M3", "minimax"),
        base.route(fleet, "nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia"),
        base.route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
        base.route(fleet, "meta-muse", "muse-spark-1.3", "meta"),
    ]
    doer = base.reviewer(state, fleet, routes, git_dir)
    for _ in range(3):
        doer.health.record("nvidia-eih", True, 1.0)  # a good hourly prior never jumps the family order
    plan = doer.plan(base.work_row(head, author="qwen38"), author="qwen38")
    order = [r["id"] for r in plan.routes]
    assert order == ["meta-muse", "deepseek-direct", "nvidia-eih", "minimax-m3", "arcee-direct", "anthropic"], (
        plan.describe()
    )


def test_the_review_queue_does_not_reask_a_failed_family_while_another_is_untried():
    from hive.workers import doctor

    routes = [
        {"id": "meta-muse", "model_id": "muse-spark-1.3", "family": "meta"},
        {"id": "deepseek", "model_id": "deepseek-flash", "family": "deepseek"},
    ]
    state = {"tried": [{"model_id": "muse-spark-1.3", "family": "meta", "failure": "review_prose_only"}]}
    assert [r["id"] for r in doctor._ordered_routes(routes, state)] == ["deepseek"]
    # only the failed family left: it comes back (tried last), the attempt cap still parks
    assert [r["id"] for r in doctor._ordered_routes(routes[:1], state)] == ["meta-muse"]
    # a submitted (not failed) review never counts
    submitted = {"tried": [{"model_id": "muse-spark-1.3", "family": "meta", "failure": "review_submitted"}]}
    assert [r["id"] for r in doctor._ordered_routes(routes, submitted)] == ["deepseek", "meta-muse"]
    # an availability failure (429, quota, 410) never burns the family in the queue either
    for failure in ("rate_limit", "quota", "gone", "breaker_open"):
        walled = {"tried": [{"model_id": "muse-spark-1.3", "family": "meta", "failure": failure}]}
        assert [r["id"] for r in doctor._ordered_routes(routes, walled)] == ["deepseek", "meta-muse"], failure


def test_the_review_queue_honours_the_persisted_burned_ledger_past_the_tried_cap():
    """``tried`` keeps only the newest 12 entries; the families that failed on this
    head also live in ``burned``. A family that fell out of ``tried`` is still
    not asked again while another eligible family has not been tried (Nemotron
    review of this branch, 2026-11-03)."""
    from hive.workers import doctor

    routes = [
        {"id": "meta-muse", "model_id": "muse-spark-1.3", "family": "meta"},
        {"id": "deepseek", "model_id": "deepseek-flash", "family": "deepseek"},
    ]
    # tried is full of OTHER attempts (no muse entry any more); the ledger remembers muse
    other = [{"model_id": "x", "family": "nvidia", "failure": "review_submitted"}] * 12
    ledger_only = {"tried": other, "burned": {"meta": "truncated"}}
    assert [r["id"] for r in doctor._ordered_routes(routes, ledger_only)] == ["deepseek"]
    # no tried at all, only the ledger: the early "nothing tried" return must not skip it
    assert [r["id"] for r in doctor._ordered_routes(routes, {"burned": {"meta": "truncated"}})] == ["deepseek"]
    # every eligible family burned: they all come back (the attempt cap parks)
    both = {"burned": {"meta": "truncated", "deepseek": "review_empty"}}
    assert {r["id"] for r in doctor._ordered_routes(routes, both)} == {"meta-muse", "deepseek"}


def test_a_stored_burned_entry_for_an_availability_class_burns_nothing():
    """The ledger is re-filtered on read (Nemotron review, 2026-11-03)."""
    sr = {"burned": {"meta": "rate_limit", "deepseek": "gone", "nvidia": "truncated", "minimax": "review_submitted"}}
    assert dc.burned_families(sr) == {"nvidia": "truncated"}


def test_the_ledger_is_dropped_when_the_head_moves(state, fleet, mirror):
    git_dir, head = mirror
    routes = three_families(fleet)[:1]
    doer = base.reviewer(state, fleet, routes, git_dir)
    row = base.work_row(head)
    row["result"]["review_state"] = {
        "strong_review": {
            "mode": dc.MODE_DIRECT,
            "state": dc.SR_FAILED,
            "head": "0" * 40,  # an older head
            "attempt": 1,
            "burned": {"meta": "truncated"},
            "tried": [{"route": "meta-muse", "family": "meta", "failure": "truncated"}],
        }
    }
    outcome, new = dc.closure_one(
        row, children=[], pick=lambda r: [], submit=lambda *a: "", now=doer.clock(), direct=doer
    )
    assert outcome == "direct_review_started"
    assert new["strong_review"]["head"] == head and not new["strong_review"].get("burned")


def _closure_outcome(row, doer):
    return dc.closure_one(
        json.loads(json.dumps(row)), children=[], pick=lambda r: [], submit=lambda *a: "", now=doer.clock(), direct=doer
    )[0]


def test_before_the_cap_a_busy_untried_family_waits_and_a_walled_one_parks(fleet, mirror):
    """The same plan state gives the same outcome below and above the attempt cap, in a backoff or not."""
    git_dir, head = mirror
    routes = three_families(fleet)[:2]
    for attempt in (1, dc.CLOSURE_MAX_ATTEMPTS + dc.LADDER_EXTRA_ATTEMPTS):
        doer = base.reviewer(DurableStateStore(MemoryBackend(), refresh_secs=0.0), fleet, routes, git_dir)
        row = base.work_row(head)
        row["result"]["review_state"] = {
            "strong_review": {
                "mode": dc.MODE_DIRECT,
                "state": dc.SR_FAILED,
                "head": head,
                "attempt": attempt,
                "last_failure": "truncated",
                "next_attempt_at": doer.clock() + 3600,  # inside a backoff
                "tried": [
                    {"route": "meta-muse", "model_id": "muse-spark-1.3", "family": "meta", "failure": "truncated"}
                ],
            }
        }
        doer.route_in_flight["xai-direct"] = 1
        assert _closure_outcome(row, doer) == "direct_review_waiting", attempt
        doer.route_in_flight["xai-direct"] = 0
        doer.breakers.failure("xai-direct", rb.RATE_LIMIT)
        assert _closure_outcome(row, doer) == "all_reviewers_unavailable", attempt
