"""Doctor idle capacity (operator 2026-11-03: "[The doctor] sits idle a lot").

Measured live (zc-doctor, 60 min to 03:30Z): review slots 0 of 3 busy 19% of
the time, 1 of 3 58%; ~1,650 of ~1,700 remediation evaluations an hour were
``no_change`` re-derivations of unchanged rows; three DeepSeek-authored rows
sat in ``strong_review_truncated`` with "ladder meta-muse (the only strong
route for this row)".

1. ROUTE LADDER -- the doctor's copy of the merge-pass quorum was stale (no
   ``glm-5.3``/``grok`` spelling), so EIH GLM and xai-direct were "not strong"
   and never planned or probed; and a route that failed on a head was asked
   again after a backoff instead of the next family.
2. CHURN -- an unchanged row is not re-evaluated until its fingerprint
   changes or a TTL expires.
3. PROACTIVE -- idle slots take bounded useful work.
4. UTILISATION -- the stats line and the status record say WHY slots idle.

The rows and routes are the live ones (``tests/fixtures/doctor_idle_capacity_20261103.json``).
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

import test_doctor_owned_review_20261102 as base
import test_doctor_throughput_20261102 as tp
from hive.workers import doctor_closure as dc
from hive.workers import doctor_review as rv

FIXTURE = json.loads((Path(__file__).parent / "tests" / "fixtures" / "doctor_idle_capacity_20261103.json").read_text())
LIVE_NOW = 1793676400.0  # 2026-11-03T03:26:40Z, the sweep the rows were read at
TRUNCATED_IDS = (
    "01a19c7e-3ffe-75f4-b8d2-ea401d97b617",
    "01a1988f-4c65-720e-aa86-393f9b5a090f",
    "01a1988a-7f27-7cb4-b0ab-359fb738e7bd",
)
#: The keys the zc-doctor container holds (names only; XAI_API_KEY since 02:00Z).
KEYS = {k: "x" for k in ("DEEPSEEK_API_KEY", "META_MUSE_API_KEY", "MINIMAX_API_KEY", "NVIDIA_API_KEY", "XAI_API_KEY")}

table_only = base.table_only
state = base.state
fleet = base.fleet


def live_row(jid: str) -> dict:
    return copy.deepcopy(next(r for r in FIXTURE["rows"] if r["id"] == jid))


def live_reviewer(state, fleet, *, now=LIVE_NOW, probed=("meta-muse", "deepseek-direct"), **kw):
    """The live route list on loopback fakes, with the live probe and quota records."""
    routes = [{**r, "base_url": fleet.base(r["id"])} for r in FIXTURE["routes"]]
    doer = base.reviewer(
        state,
        fleet,
        routes,
        "/nonexistent",
        clock=base.Clock(now),
        env=dict(KEYS),
        probed=False,
        urlopen=tp.quota_urlopen(0),  # live: "minimax quota exhausted until 2026-11-06T00:01Z"
        **kw,
    )
    for rid in probed:
        r = next(x for x in routes if x["id"] == rid)
        for repo in ("graeae-hive", "fleet-ops", "amd64-kernel-t2"):
            model = doer._route_model(dict(r), {"repo": repo})["model"]
            rec = {"passed": True, "model": model, "version": doer._probe_version(), "at": now, "latency": 7.0}
            for key in (doer._probe_key(rid, model), doer._probe_key(rid)):
                doer.state.set_value(key, rec, ttl=86400 * 7)
    # live: nvidia-eih failed its probe (rejected_clean_variant, 33.7 s)
    eih = next(x for x in routes if x["id"] == "nvidia-eih")
    doer.state.set_value(
        doer._probe_key("nvidia-eih", eih["model"]),
        {
            "passed": False,
            "kind": "rejected_clean_variant",
            "model": eih["model"],
            "version": doer._probe_version(),
            "at": now,
        },
        ttl=86400 * 7,
    )
    return doer


def mark_pass(doer, rid, model, now=LIVE_NOW):
    doer.state.set_value(
        doer._probe_key(rid, model),
        {"passed": True, "model": model, "version": doer._probe_version(), "at": now, "latency": 5.0},
        ttl=86400 * 7,
    )


def failed_of(row) -> dict:
    return dc.failed_routes(row["result"]["review_state"]["strong_review"])


def stale_quorum(monkeypatch):
    """The mirror as deployed at 100234e (before fleet-ops 9eab45e/fc48bb4 were copied)."""
    monkeypatch.setattr(
        dc, "_QUORUM_STRONG_FAMILIES", ("minimax", "deepseek", "meta", "openai-codex", "nvidia-nemotron-ultra", "glm")
    )
    aliases = {
        "meta": ("muse", "muse-contrib", "muse_contrib", "muse-spark-1.3"),
        "minimax": ("minimax-m3", "minimax-m3.1", "minimax-m3.1-flash"),
        "nvidia-nemotron-ultra": ("nemotron-ultra", "nemotron-3-ultra", "nemotron-3-ultra-550b-a55b"),
        "openai-codex": ("codex", "gpt-5", "gpt-6", "gpt-7"),
    }
    monkeypatch.setattr(dc, "_QUORUM_FAMILY_ALIASES", aliases)
    monkeypatch.setattr(dc, "_QUORUM_LOOKUP", {a: f for f, al in aliases.items() for a in al})
    monkeypatch.setattr(dc, "_QUORUM_VENDOR_FAMILIES", {})


# ── 1. ROUTE LADDER ─────────────────────────────────────────────────────────


def test_before_the_three_truncated_rows_had_one_strong_route_and_why(state, fleet, monkeypatch):
    """Root cause, from the live rows: DeepSeek authored all three (deepseek excluded),
    MiniMax quota-walled, nvidia-eih failed its probe, and the stale quorum mirror
    refused GLM and Grok before their key or probe was looked at."""
    stale_quorum(monkeypatch)
    doer = live_reviewer(state, fleet)
    for jid in TRUNCATED_IDS:
        row = live_row(jid)
        assert dc.author_of(row) == "deepseek-flash"
        plan = doer.plan(row, author="deepseek-flash", now=LIVE_NOW, failed=failed_of(row))
        skipped = dict(plan.skipped)
        assert [r["id"] for r in plan.routes] == ["meta-muse"], plan.describe()
        assert skipped["deepseek-direct"] == "author family deepseek"
        assert skipped["minimax-m3"].startswith("minimax quota exhausted")
        assert skipped["nvidia-eih"].startswith("conformance failed: rejected_clean_variant")
        # operator 2026-11-03: EIH reviews only with Nemotron-ultra (GLM through Arcee)
        assert skipped["nvidia-eih-glm"] == "z-ai/glm-5.3 on nvidia-eih-glm is never a reviewer"
        assert skipped["xai-direct"] == "grok-4.7 is not strong in the merge-pass quorum"


def test_after_glm_and_xai_are_planned_and_probed_first_then_lead_the_ladder(state, fleet):
    """Dry-run planner output for the three live rows after the fix.

    Before their probes ran: both new routes are due (the probe sweep starts
    them); after they pass: the untried families lead and the route that
    truncated on this head goes last."""
    doer = live_reviewer(state, fleet)
    out = {}
    for jid in TRUNCATED_IDS:
        row = live_row(jid)
        plan = doer.plan(row, author="deepseek-flash", now=LIVE_NOW, failed=failed_of(row))
        # operator 2026-11-03: EIH GLM never reviews (GLM through Arcee), so only xai is due
        assert {r["id"] for r in plan.probe_due} == {"xai-direct"}, plan.describe()
        assert [r["id"] for r in plan.routes] == ["meta-muse"]
        out[jid] = plan.describe()
    assert out[TRUNCATED_IDS[0]] == (
        "ladder=meta-muse skipped=[nvidia-eih: conformance failed: rejected_clean_variant at 2026-11-03T03:26Z; "
        "nvidia-eih-glm: z-ai/glm-5.3 on nvidia-eih-glm is never a reviewer; "
        "minimax-m3: minimax quota exhausted until 2026-11-02T18:20Z; deepseek-direct: author family deepseek; "
        "xai-direct: conformance probe due]"
    )
    mark_pass(doer, "nvidia-eih-glm", "z-ai/glm-5.3")
    mark_pass(doer, "xai-direct", "grok-4.7")
    after = {}
    for jid in TRUNCATED_IDS:
        row = live_row(jid)
        plan = doer.plan(row, author="deepseek-flash", now=LIVE_NOW, failed=failed_of(row))
        after[jid] = [r["id"] for r in plan.routes]
    # xai first, the route that truncated last (EIH GLM never reviews since 2026-11-03).
    assert after == {jid: ["xai-direct", "meta-muse"] for jid in TRUNCATED_IDS}


def test_the_probe_sweep_probes_every_due_strong_route_without_a_row(state, fleet, monkeypatch):
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    started = doer.probe_sweep(now=LIVE_NOW)
    # never: weak locals, the failed nvidia-eih (not due), quota-walled MiniMax, or passed routes
    assert sorted(started) == ["xai-direct"]  # EIH GLM never reviews (2026-11-03)
    assert {"xai-direct", "meta-muse", "nvidia-eih"} <= set(doer.known_routes)
    assert "nvidia-eih-glm" not in doer.known_routes  # never a reviewer (2026-11-03)
    assert "cerberus-reviewer" not in doer.known_routes
    # a dry run or the switch off starts nothing
    assert live_reviewer(state, fleet, executor=tp.Hold()).probe_sweep(now=LIVE_NOW, dry_run=True) == []
    monkeypatch.setattr(rv, "PROBE_SWEEP", False)
    assert live_reviewer(state, fleet, executor=tp.Hold()).probe_sweep(now=LIVE_NOW) == []


def test_the_probe_sweep_respects_the_key_the_kill_switch_and_the_spend_cap(state, fleet, monkeypatch):
    # xai-direct is the only due strong route (EIH GLM never reviews since 2026-11-03)
    assert live_reviewer(state, fleet, executor=tp.Hold()).probe_sweep(now=LIVE_NOW) == ["xai-direct"]
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    doer.env.pop("XAI_API_KEY")
    assert doer.probe_sweep(now=LIVE_NOW) == []
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    doer.env["HIVE_DOCTOR_XAI_REVIEW"] = "0"  # the route's kill switch
    assert doer.probe_sweep(now=LIVE_NOW) == []
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    doer._spend_route("xai-direct", 2.0)  # its $2.00 daily cap is spent
    assert doer.probe_sweep(now=LIVE_NOW) == []


def test_stats_line_names_every_known_route_even_when_no_row_was_planned(state, fleet):
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    doer.probe_sweep(now=LIVE_NOW)
    line = doer.stats_line(sorted(doer.known_routes))
    assert "probes=[-]" not in line and "xai-direct:unprobed" in line and "meta-muse:pass" in line


def _closure(row, doer, *, now):
    return dc.closure_one(
        row,
        children=[],
        pick=lambda r: [],
        submit=lambda *a: "",
        now=now,
        direct=doer,
        fixers=[],
    )


def test_a_truncation_moves_the_ladder_to_the_next_family_now_not_after_the_backoff(state, fleet):
    """Live 01a1988a: attempt 3/6, Muse truncated, ``next strong family at 03:33:36Z``."""
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    mark_pass(doer, "nvidia-eih-glm", "z-ai/glm-5.3")
    mark_pass(doer, "xai-direct", "grok-4.7")
    row = live_row(TRUNCATED_IDS[2])
    sr = row["result"]["review_state"]["strong_review"]
    assert sr["next_attempt_at"] > LIVE_NOW  # still in its backoff
    outcome, new = _closure(row, doer, now=LIVE_NOW)
    assert outcome == "direct_review_started"
    assert new["strong_review"]["route"] == "xai-direct"
    # operator 2026-11-03: the family that truncated on this head is not asked again on it
    assert new["strong_review"]["ladder"] == ["xai-direct"]
    assert new["strong_review"]["attempt"] == 4


def test_the_backoff_holds_when_no_untried_family_is_left(state, fleet, monkeypatch):
    stale_quorum(monkeypatch)  # Muse is the only strong route again
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    outcome, _new = _closure(live_row(TRUNCATED_IDS[2]), doer, now=LIVE_NOW)
    # Operator 2026-11-03 ledger: Muse burned on this head, the only untried
    # eligible family (MiniMax) is quota-walled, so the row parks as
    # unavailable (never re-asks Muse, never exhausted while MiniMax may return).
    assert outcome == "all_reviewers_unavailable"


def test_the_kill_switch_keeps_the_old_backoff(state, fleet, monkeypatch):
    monkeypatch.setattr(dc, "LADDER_ADVANCE", False)
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    mark_pass(doer, "nvidia-eih-glm", "z-ai/glm-5.3")
    outcome, _new = _closure(live_row(TRUNCATED_IDS[2]), doer, now=LIVE_NOW)
    assert outcome == "strong_review_backoff"


def test_a_row_at_the_attempt_cap_gets_bounded_extra_attempts_only_on_untried_families(state, fleet):
    """Live 01a1988f: 6/6 attempts, all on Muse: it may still ask xai, never Muse again."""
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    mark_pass(doer, "xai-direct", "grok-4.7")
    row = live_row(TRUNCATED_IDS[1])
    row["result"]["review_state"]["strong_review"]["next_attempt_at"] = LIVE_NOW - 1
    outcome, new = _closure(row, doer, now=LIVE_NOW)
    assert outcome == "direct_review_started"
    assert "meta-muse" not in new["strong_review"]["ladder"]
    assert new["strong_review"]["attempt"] == 7
    # Operator 2026-11-03: past the old hard bound an untried family is still
    # asked; the row is the operator's only once every eligible family failed.
    row["result"]["review_state"]["strong_review"]["attempt"] = dc.CLOSURE_MAX_ATTEMPTS + dc.LADDER_EXTRA_ATTEMPTS
    doer = live_reviewer(state, fleet, executor=tp.Hold())  # the first start holds the xai slot
    mark_pass(doer, "xai-direct", "grok-4.7")
    assert _closure(row, doer, now=LIVE_NOW)[0] == "direct_review_started"
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    mark_pass(doer, "xai-direct", "grok-4.7")
    sr = row["result"]["review_state"]["strong_review"]
    sr["burned"] = {"meta": "truncated", "xai": "invalid_json"}
    # MiniMax is eligible but quota-walled (live): parked as unavailable, not exhausted
    assert _closure(row, doer, now=LIVE_NOW)[0] == "all_reviewers_unavailable"
    sr["burned"]["minimax"] = "truncated"
    assert _closure(row, doer, now=LIVE_NOW)[0] == "strong_review_exhausted"


def test_a_diff_failure_never_moves_the_ladder(state, fleet):
    doer = live_reviewer(state, fleet, executor=tp.Hold())
    mark_pass(doer, "nvidia-eih-glm", "z-ai/glm-5.3")
    row = live_row(TRUNCATED_IDS[2])
    sr = row["result"]["review_state"]["strong_review"]
    sr["last_failure"] = "diff_unavailable"
    assert _closure(row, doer, now=LIVE_NOW)[0] == "strong_review_backoff"


def test_deepseek_in_its_peak_window_stays_eligible_for_review_but_sorts_last(state, fleet, monkeypatch):
    """Reviews are operator-blocking: in the 2x window DeepSeek is still asked when nothing cheaper is."""
    monkeypatch.setattr(rv, "_peak", lambda now: True)
    doer = live_reviewer(state, fleet)
    mark_pass(doer, "nvidia-eih-glm", "z-ai/glm-5.3")
    row = live_row(TRUNCATED_IDS[2])
    plan = doer.plan(row, author="qwen38", now=LIVE_NOW)  # a non-DeepSeek author
    ids = [r["id"] for r in plan.routes]
    assert "deepseek-direct" not in dict(plan.skipped)
    monkeypatch.setattr(rv, "ATTEMPT_MAX_ROUTES", 10)
    ids = [r["id"] for r in doer.plan(row, author="qwen38", now=LIVE_NOW).routes]
    assert ids[-1] == "deepseek-direct"
    # ...and the daily cap still holds in the window
    doer._spend(rv.DAILY_BUDGET_USD)
    plan = doer.plan(row, author="qwen38", now=LIVE_NOW, budget_ok=False)
    assert "deepseek-direct" in dict(plan.waiting)


# ── 2. CHURN ────────────────────────────────────────────────────────────────

from hive.workers import doctor_idle as di  # noqa: E402
from hive.workers import doctor_remediation as dr  # noqa: E402
from hive.workers.doctor_state import DurableStateStore, MemoryBackend  # noqa: E402


class Out:
    def __init__(self, status="no_change", cause="", detail="", reason=""):
        self.status, self.cause, self.detail, self.reason, self.attempts = status, cause, detail, reason, 0

    def as_log(self):
        return json.dumps({"status": self.status})


def skip_at(now):
    clock = base.Clock(now)
    return di.EvalSkip(clock=clock, ttl=300.0, enabled=True, timer_floor=30.0), clock


def test_an_unchanged_row_is_answered_from_its_last_no_change():
    skip, _clock = skip_at(LIVE_NOW)
    row = live_row(TRUNCATED_IDS[2])
    assert skip.lookup("remediate", row) is None
    assert skip.remember("remediate", row, Out())
    assert skip.lookup("remediate", copy.deepcopy(row)).status == "no_change"
    assert skip.take_counts() == {"remediate": {"evaluated": 1, "skipped": 1}}


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r["result"].__setitem__("head_sha", "f" * 40),  # a new head
        lambda r: r.__setitem__("status", "failed"),  # a status move
        lambda r: r["result"]["review_state"]["strong_review"].__setitem__("state", "reviewed"),  # a new review
        lambda r: r["result"]["merge_pass"].__setitem__("decision", "blocked"),  # a merge-pass decision
        lambda r: r["result"]["merge_pass"].__setitem__("reasons", ["conflict a.py"]),
        lambda r: r["result"].__setitem__("doctor_next", {"reason": "merge_ready", "owner": "merge_pass"}),
    ],
)
def test_a_changed_head_status_review_or_merge_pass_decision_invalidates_at_once(change):
    skip, _clock = skip_at(LIVE_NOW)
    row = live_row(TRUNCATED_IDS[2])
    row["result"]["review_state"]["strong_review"]["next_attempt_at"] = None
    skip.remember("remediate", row, Out())
    moved = copy.deepcopy(row)
    change(moved)
    assert skip.lookup("remediate", moved) is None


def test_the_merge_pass_timestamp_alone_does_not_invalidate():
    skip, _clock = skip_at(LIVE_NOW)
    row = live_row(TRUNCATED_IDS[2])
    row["result"]["review_state"]["strong_review"]["next_attempt_at"] = None
    skip.remember("remediate", row, Out())
    again = copy.deepcopy(row)
    again["result"]["merge_pass"]["at"] = "2026-11-03T03:40:00Z"
    again["result"]["doctor_next"]["since"] = LIVE_NOW + 5
    assert skip.lookup("remediate", again) is not None


def test_the_external_revision_invalidates_too():
    skip, _clock = skip_at(LIVE_NOW)
    row = live_row(TRUNCATED_IDS[2])
    row["result"]["review_state"]["strong_review"]["next_attempt_at"] = None
    skip.remember("continuation", row, Out(), extra="kid1:running")
    assert skip.lookup("continuation", row, extra="kid1:running") is not None
    assert skip.lookup("continuation", row, extra="kid1:done") is None


def test_ttl_expiry_and_a_live_timer_bound_the_skip():
    skip, clock = skip_at(LIVE_NOW)
    row = live_row(TRUNCATED_IDS[2])
    row["result"]["review_state"]["strong_review"]["next_attempt_at"] = None
    skip.remember("remediate", row, Out())
    clock.t = LIVE_NOW + 301
    assert skip.lookup("remediate", row) is None  # TTL (5 min) expired
    timed = live_row(TRUNCATED_IDS[2])  # live: strong_review.next_attempt_at 03:33:36Z, 416 s ahead
    clock.t = LIVE_NOW
    skip.remember("remediate", timed, Out())
    timer = di.live_timer(timed)
    clock.t = timer - 1
    assert skip.lookup("remediate", timed) is None  # TTL 300 s < the timer: TTL wins
    row2 = live_row(TRUNCATED_IDS[2])
    row2["result"]["review_state"]["strong_review"]["next_attempt_at"] = LIVE_NOW + 60
    clock.t = LIVE_NOW
    skip.remember("remediate", row2, Out())
    clock.t = LIVE_NOW + 61
    assert skip.lookup("remediate", row2) is None  # the timer came due before the TTL


@pytest.mark.parametrize("status", ["applied", "skipped", "escalated", "deferred", "failed", "would_apply"])
def test_only_no_change_is_ever_remembered(status):
    skip, _clock = skip_at(LIVE_NOW)
    row = live_row(TRUNCATED_IDS[2])
    row["result"]["review_state"]["strong_review"]["next_attempt_at"] = None
    assert not skip.remember("remediate", row, Out(status))
    assert skip.lookup("remediate", row) is None


def test_the_switch_off_evaluates_every_row():
    skip = di.EvalSkip(enabled=False)
    row = live_row(TRUNCATED_IDS[2])
    skip.remember("remediate", row, Out())
    assert skip.lookup("remediate", row) is None


def _state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


def test_the_remediation_sweep_skips_unchanged_rows_and_counts_them(monkeypatch):
    calls = []
    monkeypatch.setattr(dr, "remediate_one", lambda row, **kw: calls.append(row["id"]) or Out(cause="healthy"))
    skip, _clock = skip_at(LIVE_NOW)
    rows = [live_row(j) for j in TRUNCATED_IDS]
    for r in rows:
        r["result"]["review_state"]["strong_review"]["next_attempt_at"] = None
    kw = dict(state=_state(), apply_fields=None, reclassify=None, escalate=None, now=LIVE_NOW, skip=skip)
    first = dr.sweep(rows, **kw)
    second = dr.sweep(rows, **kw)
    assert len(calls) == 3 and "skipped_unchanged" not in first
    assert second["skipped_unchanged"] == 3 and second["no_change"] == 3  # the counts the stats read are unchanged
    rows[0]["result"]["head_sha"] = "e" * 40
    dr.sweep(rows, **kw)
    assert calls[-1] == rows[0]["id"] and len(calls) == 4


def test_a_skipped_obsolete_row_still_reports_its_verdict(monkeypatch):
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(
        dr, "settle_obsolete_delivery", lambda row, **kw: Out(detail="master", reason="stays: 8 commit(s)")
    )
    skip, _clock = skip_at(LIVE_NOW)
    rows = [live_row(TRUNCATED_IDS[2])]
    rows[0]["result"]["review_state"]["strong_review"]["next_attempt_at"] = None
    kw = dict(state=_state(), apply_fields=None, reclassify=None, now=LIVE_NOW, skip=skip)
    one = dr.settle_obsolete_sweep(rows, **kw)
    two = dr.settle_obsolete_sweep(rows, **kw)
    assert two["skipped_unchanged"] == 1 and two["verdicts"] == one["verdicts"]


def test_repo_epoch_moves_when_a_sibling_row_moves():
    rows = [live_row(j) for j in TRUNCATED_IDS]
    before = di.repo_epochs(rows)
    rows[1]["status"] = "done"  # 01a1988f graeae-hive merged
    after = di.repo_epochs(rows)
    assert before["graeae-hive"] != after["graeae-hive"] and before["fleet-ops"] == after["fleet-ops"]


def test_the_closure_and_its_slo_watchdog_still_see_every_row(monkeypatch):
    """The skip lives in the remediation halves only; the backlog the SLO counts is the full listing."""
    import inspect

    assert "skip" not in inspect.signature(dc.closure_sweep).parameters
    assert "skip" not in inspect.signature(dc.closure_one).parameters


# ── 4. UTILISATION ──────────────────────────────────────────────────────────


def test_idle_reasons_name_why_each_idle_slot_idles():
    nexts = [
        {"reason": "strong_review_truncated", "owner": "doctor"},
        {"reason": "merge_ready", "owner": "merge_pass"},
        {"reason": "merge_ready", "owner": "merge_pass"},
        {"reason": "stale_base", "owner": "author"},
        {"reason": "fix_in_flight", "owner": "doctor"},
    ]
    assert di.idle_reasons(nexts, 2) == ["cooldown", "waiting_on_merge_pass"]
    assert di.idle_reasons(nexts, 5) == [
        "cooldown",
        "waiting_on_merge_pass",
        "waiting_on_merge_pass",
        "waiting_on_author",
        "nothing_eligible",
    ]
    assert di.idle_reasons(nexts, 3, fix=True) == [
        "waiting_on_merge_pass",
        "waiting_on_merge_pass",
        "waiting_on_author",
    ]
    assert di.idle_reasons([], 1) == ["nothing_eligible"]


def test_the_utilisation_line_and_snapshot():
    clock = base.Clock(LIVE_NOW)
    util = di.Utilization(clock=clock, window=900)
    for busy in (1, 1, 2, 0):
        util.sample(reviews=busy, reviews_max=3, fixes=2, fixes_max=4)
        clock.t += 45
    util.note_evals(evaluated=20, skipped=60, acted=2)
    util.note_idle([{"reason": "merge_ready", "owner": "merge_pass"}], free_reviews=3, free_fixes=2)
    snap = util.snapshot()
    assert snap["reviews"] == {"avg": 1.0, "max": 3, "now": 0}
    assert snap["evals"] == {"evaluated": 20, "skipped": 60, "acted": 2}
    assert snap["idle"]["review"] == {"waiting_on_merge_pass": 1, "nothing_eligible": 2}
    assert util.line() == (
        "util_15m reviews=1.0/3 fixes=2.0/4 evals evaluated=20 skipped=60 acted=2 "
        "idle_review=[waiting_on_merge_pass:1,nothing_eligible:2] idle_fix=[waiting_on_merge_pass:1,nothing_eligible:1]"
    )
    clock.t += 1000
    assert util.snapshot()["samples"] == 0  # the window slides


def test_the_closure_publishes_utilisation_on_its_stats_line_and_summary(monkeypatch):
    import test_doctor_closure_20261102 as tc

    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    util = di.Utilization(clock=base.Clock(tc.NOW))
    summary = tc.Bus().sweep([tc.work_row()], _state(), utilization=util)
    assert "util_15m reviews=0.0/3" in summary["stats_line"]
    assert summary["utilization"]["idle"]["review"]


def test_the_status_record_carries_the_utilisation_section():
    from hive.workers import doctor_status as ds

    rec = ds.Recorder(clock=lambda: LIVE_NOW)
    ds.note_closure({"utilization": {"reviews": {"avg": 1.2}}}, rec)
    assert rec.snapshot(LIVE_NOW)["utilization"] == {"reviews": {"avg": 1.2}}


# ── 5. BACKLOG NOISE (orchestrator 2026-11-03) ──────────────────────────────


def report_row(prefix: str) -> dict:
    return copy.deepcopy(next(r for r in FIXTURE["report_rows"] if r["id"].startswith(prefix)))


def test_report_rows_are_counted_apart_from_the_backlog_slo():
    rows = [live_row(j) for j in TRUNCATED_IDS] + [report_row("01a19f2b"), report_row("01a19f49")]
    stats = dc.backlog_stats(rows, now=LIVE_NOW, owner_wait=lambda r: False)
    assert stats["size"] == 3 and stats["reports"] == 2
    assert "reports=2" in dc.stats_line(stats, 60, {"breaches": []})


def test_report_rows_count_again_with_the_switch_off(monkeypatch):
    monkeypatch.setattr(dc, "REPORTS_OUT_OF_BACKLOG", False)
    rows = [live_row(TRUNCATED_IDS[0]), report_row("01a19f2b")]
    assert dc.backlog_stats(rows, now=LIVE_NOW, owner_wait=lambda r: False)["size"] == 2


def test_a_needs_review_verify_row_gets_a_doctor_next_on_its_first_sweep(monkeypatch):
    import test_doctor_closure_20261102 as tc

    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    row = report_row("01a19f49")  # live: doctor_next None, completion_evidence_missing
    bus = tc.Bus()
    bus.sweep([row], _state())
    written = [u for jid, u in bus.patches if jid == row["id"]]
    assert written and written[0][dc.DOCTOR_NEXT_KEY]["reason"] == "report_row"
    monkeypatch.setattr(dc, "ANNOTATE_REPORTS", False)
    bus = tc.Bus()
    bus.sweep([report_row("01a19f49")], _state())
    assert not bus.patches


def _claimed_parent(pid: str) -> dict:
    return {"id": pid, "kind": "build:zeroclaw", "status": "claimed", "repo": "graeae-hive", "result": {}}


@pytest.mark.parametrize("prefix", ["f3566d43", "deed78a0"])
def test_a_failed_review_child_with_no_verdict_is_settled_while_its_parent_is_reworked(prefix, monkeypatch):
    """Live: f3566d43 (zoder cancel not confirmed) and deed78a0 (ENOSPC clone), parents claimed."""
    import test_doctor_closure_20261102 as tc

    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    child = report_row(prefix)
    parent = _claimed_parent(child["parent_job_id"])
    bus = tc.Bus()
    s = dc.settle_reports(
        [child], state=_state(), reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=LIVE_NOW
    )
    assert s["settled"] == 1 and bus.moves[0][1] == "cancelled"
    assert "failed without a structured verdict" in bus.moves[0][2] and "no approval implied" in bus.moves[0][2]
    # the parent's CURRENT review is never settled, and the switch keeps the old rule
    parent["result"] = {"review_state": {"review_job_id": child["id"]}}
    bus = tc.Bus()
    dc.settle_reports([child], state=_state(), reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=LIVE_NOW)
    assert bus.moves == []
    monkeypatch.setattr(dc, "SETTLE_FAILED_REPORTS", False)
    parent["result"] = {}
    dc.settle_reports([child], state=_state(), reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=LIVE_NOW)
    assert bus.moves == []


def test_a_review_child_recorded_in_its_parents_tried_is_settled(monkeypatch):
    import test_doctor_closure_20261102 as tc

    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    child = report_row("f3566d43")
    child["status"] = "needs-review"
    parent = {
        "id": child["parent_job_id"],
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "result": {
            "review_state": {"strong_review": {"tried": [{"job_id": child["id"], "failure": "loop_unresolved"}]}}
        },
    }
    bus = tc.Bus()
    dc.settle_reports([child], state=_state(), reclassify=bus.reclassify, job_lookup=lambda _j: parent, now=LIVE_NOW)
    assert bus.moves and "recorded on its parent" in bus.moves[0][2]


def test_a_verify_row_whose_answer_is_the_gate_record_is_settled_with_a_compare_and_set(monkeypatch):
    import test_doctor_closure_20261102 as tc

    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    row = report_row("01a19f2b")  # live: 3913 passed; no new failures vs base
    res = row["result"]
    state = _state()
    base_branch = dr.verify_job_base(row) or res["base"]
    record = dr.read_verify_result(row, repo=res["repo"], base=base_branch, tip=res["tip"])
    assert record is not None, "the live row reads as a verifier record"
    dr.save_gate_record(state, record, now=LIVE_NOW)
    cas = []

    def cancel(jid, fields, reason, expected=None):
        cas.append((jid, fields, reason, expected))
        return 200, {"ok": [jid]}

    bus = tc.Bus()
    s = dc.settle_reports(
        [row],
        state=state,
        reclassify=bus.reclassify,
        job_lookup=lambda _j: None,
        now=LIVE_NOW,
        cancel_with_fields=cancel,
    )
    assert s["settled"] == 1 and bus.moves == []  # never a bare move
    jid, fields, _reason, expected = cas[0]
    assert jid == row["id"] and expected == {
        "tip": res["tip"],
        "summary": res["summary"],
        "runner": res["runner"],
        "job_id": res["job_id"],
    }
    assert fields["settled_evidence"]["reason"].startswith("verify_recorded:")
    # a record written from ANOTHER verify job: this row may still be the one read
    other = _state()
    dr.save_gate_record(other, {**record, "job_id": "someone-else"}, now=LIVE_NOW)
    cas.clear()
    dc.settle_reports(
        [row],
        state=other,
        reclassify=bus.reclassify,
        job_lookup=lambda _j: None,
        now=LIVE_NOW,
        cancel_with_fields=cancel,
    )
    assert cas == []
    # no record yet: kept
    dc.settle_reports(
        [row],
        state=_state(),
        reclassify=bus.reclassify,
        job_lookup=lambda _j: None,
        now=LIVE_NOW,
        cancel_with_fields=cancel,
    )
    assert cas == []


def _failed_work(error: str, **over) -> dict:
    row = {
        "id": "01a19f80-0000-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "cix-installer",
        "head_branch": "hv/x",
        "base_branch": "main",
        "claimed_by": "urn:agent:zeroclaw:minos:4ce69e1a-40ee-4163-8f1d-dd663ed38aaa",
        "retry_count": 2,
        "max_retries": 2,
        "result": {"error": error, "commits": []},
    }
    row.update(over)
    return row


ENOSPC = (
    "clone_failed: b'fatal: write error: No space left on device\\nfatal: fetch-pack: invalid index-pack output\\n'"
)
CANCEL = report_row("f3566d43")["result"]["error"]


def test_an_enospc_failure_is_an_infra_retry_only_once_its_host_has_room(monkeypatch):
    row = _failed_work(ENOSPC)
    monkeypatch.setattr(dr, "HOST_FREE_GB", lambda host: {"minos": 661.7}.get(host))
    cause = dr.classify(row)
    assert cause is not None and (cause.name, cause.detail) == (dr.INFRA_RETRIES, "disk_full_freed")
    monkeypatch.setattr(dr, "HOST_FREE_GB", lambda host: 3.0)  # still full
    assert dr.classify(row) is None
    monkeypatch.setattr(dr, "HOST_FREE_GB", None)  # unknown is unproven
    assert dr.classify(row) is None


def test_a_cancel_the_daemon_never_acknowledged_on_an_empty_run_is_an_infra_retry():
    """Live error text (f3566d43), on a WORK row: nothing delivered, zoder exit 20."""
    assert "cancel not confirmed" in CANCEL and "no commits on top of base" in CANCEL
    row = _failed_work(CANCEL)
    cause = dr.classify(row)
    assert cause is not None and cause.detail == "daemon_cancel_unconfirmed"
    # a run that delivered commits is not "nothing happened"
    assert dr.classify(_failed_work(CANCEL, result={"error": CANCEL, "commits": [{"sha": "a" * 40}]})) is None


def test_the_proven_fixed_causes_never_rerun_a_report_row_and_obey_the_switch(monkeypatch):
    monkeypatch.setattr(dr, "HOST_FREE_GB", lambda host: 661.7)
    for prefix in ("deed78a0", "f3566d43"):  # live review rows: settled instead
        assert dr.fixed_infra_cause(report_row(prefix)) is None
    monkeypatch.setattr(dr, "FIXED_INFRA_RETRY", False)
    assert dr.fixed_infra_cause(_failed_work(ENOSPC)) is None
    assert dr.fixed_infra_cause(_failed_work(CANCEL)) is None


def test_the_infra_retry_plan_is_the_existing_capped_requeue(monkeypatch):
    monkeypatch.setattr(dr, "HOST_FREE_GB", lambda host: 661.7)
    row = _failed_work(ENOSPC)
    plan = dr.plan_for(row, dr.classify(row), default_branch="main")
    assert plan.requeue and plan.override and plan.reason == "infra_retry:disk_full_freed"


# ── 3. PROACTIVE ────────────────────────────────────────────────────────────

from hive.workers import doctor_author_gap as gap  # noqa: E402
from hive.workers import doctor_proactive as dp  # noqa: E402


def ready_rows() -> list[dict]:
    return copy.deepcopy(FIXTURE["merge_ready_rows"])


@pytest.fixture
def switches_on(monkeypatch):
    monkeypatch.setattr(dp, "ENABLED", True)
    monkeypatch.setattr(dp, "DRY_RUN", False)
    monkeypatch.setattr(gap, "ENABLED", True)
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)


class Submit:
    def __init__(self):
        self.specs = []

    def __call__(self, spec):
        self.specs.append(spec)
        return 201, {"id": f"01a19f90-0000-7000-8000-{len(self.specs):012d}"}


def test_the_live_approved_rows_become_verify_work_in_priority_order(switches_on):
    """Live 03:26Z: two approved rows blocked by the merge pass for the MACHINE (base suite
    interrupted at collection; cargo not found), two approved rows with gates not run, and
    an approved kernel row (hardware: never)."""
    got = [(c["kind"], c["row"]["id"][:13]) for c in dp.verify_candidates(ready_rows(), state=_state())]
    assert got == [
        ("retry_blocked_verify", "01a19dc2-a120"),  # zoder: "cargo: command not found"
        ("retry_blocked_verify", "01a19eba-2743"),  # graeae-hive: "Interrupted: 1 error during collection"
        ("pre_verify", "01a19dfb-5723"),  # mnemos: blocked on a real compile error, gates not run
    ]  # 01a19e1b-929d (cix-installer followup, gates not run) names no head_branch: nothing to verify
    assert "01a19c7e-3da4" not in json.dumps(got)  # amd64-kernel-t2
    assert dp.ineligible(next(r for r in ready_rows() if r["id"].startswith("01a19c7e"))) == (
        "amd64-kernel-t2 needs hardware"
    )


def test_riskyeats_lane_b_and_pinned_rows_are_never_proactive_work():
    row = ready_rows()[0]
    assert dp.ineligible({**row, "repo": "riskyeats"}) in ("lane B", "repo riskyeats excluded")
    assert dp.ineligible({**row, "eligible_hosts": ["cixmini"], "pin_reason": "hardware"}) == "host-pinned (hardware)"
    assert dp.ineligible({**row, "status": "failed"}) == "not a needs-review work row"


def test_the_verify_pass_requests_capped_work_and_records_the_pass_decision(switches_on):
    state, submit = _state(), Submit()
    pro = dp.Proactive(state=state, request_verify=submit, now=LIVE_NOW)
    summary = pro.verify(ready_rows(), idle=True)
    assert len(submit.specs) == dp.MAX_VERIFY_PER_SWEEP == 2
    assert summary["acted"] == {"retry_blocked_verify": 2} and summary["skipped"] == {"capped": 1}
    assert {s["kind"] for s in submit.specs} == {dr.VERIFY_KIND}
    # the same rows next sweep: pending (no second request), and the cause is recorded
    again = dp.Proactive(state=state, request_verify=submit, now=LIVE_NOW + 60).verify(ready_rows(), idle=True)
    assert len(submit.specs) == 3 and again["acted"] == {"pre_verify": 1}
    assert dp.verify_candidates(ready_rows(), state=state) == []


def test_a_blocked_row_is_asked_again_only_when_the_pass_reason_changed(switches_on):
    state, submit = _state(), Submit()
    rows = [r for r in ready_rows() if r["id"].startswith("01a19dc2")]
    dp.Proactive(state=state, request_verify=submit, now=LIVE_NOW).verify(rows, idle=True)
    tip = rows[0]["result"]["merge_ready"]["head"]
    key = dr.verify_marker_key(rows[0]["id"], tip)
    state.set_value(key, {**state.value(key), "unreadable": True}, ttl=3600)  # the answer was unreadable
    assert dp.verify_candidates(rows, state=state) == []  # same blocked reason: the cause did not change
    rows[0]["result"]["merge_pass"]["reasons"] = ["base suite could not run (exit 2): timed out"]
    assert dp.verify_candidates(rows, state=state) == []  # reworded, same class (environment): no loop
    # the pass moves to another class (a real conflict), then back to the environment: one more ask
    rows[0]["result"]["merge_pass"]["reasons"] = ["conflict src/lib.rs"]
    dp.Proactive(state=state, request_verify=submit, now=LIVE_NOW + 60).verify(rows, idle=True)
    rows[0]["result"]["merge_pass"]["reasons"] = ["build host environment: cargo: command not found on proteus"]
    assert [c["kind"] for c in dp.verify_candidates(rows, state=state)] == ["retry_blocked_verify"]
    dp.Proactive(state=state, request_verify=submit, now=LIVE_NOW + 120).verify(rows, idle=True)
    assert state.value(dp.record_key(rows[0]["id"], tip))["n"] == 2
    assert state.value(key)["key_suffix"] == "pa2"  # the earlier request's cap cleared once, a fresh key
    # at MAX_BLOCKED_RETRIES no further class change re-asks
    rows[0]["result"]["merge_pass"]["reasons"] = ["conflict src/lib.rs"]
    dp.Proactive(state=state, request_verify=submit, now=LIVE_NOW + 180).verify(rows, idle=True)
    rows[0]["result"]["merge_pass"]["reasons"] = ["base suite could not run (exit 2)"]
    assert dp.verify_candidates(rows, state=state) == []


def test_dry_run_and_the_switches(switches_on, monkeypatch):
    submit = Submit()
    dry = dp.Proactive(state=_state(), request_verify=submit, now=LIVE_NOW, dry_run=True).verify(
        ready_rows(), idle=True
    )
    assert submit.specs == [] and dry["acted"] == {"retry_blocked_verify": 2}
    assert dp.Proactive(state=_state(), request_verify=submit, now=LIVE_NOW).verify(ready_rows(), idle=False)[
        "refused"
    ] == ("no idle slot")
    for mod, name in ((dp, "ENABLED"), (gap, "ENABLED"), (dr, "REMEDIATE_ENABLED")):
        monkeypatch.setattr(mod, name, False)
        assert "refused" in dp.Proactive(state=_state(), request_verify=submit, now=LIVE_NOW).verify(
            ready_rows(), idle=True
        )
        monkeypatch.setattr(mod, name, True)
    assert submit.specs == []


def test_the_review_and_refresh_bonuses_are_bounded_and_spend_guarded(switches_on):
    pro = dp.Proactive(state=_state(), now=LIVE_NOW)
    assert pro.review_bonus(free_slots=3, capped_last_sweep=5, spend_ok=True) == dp.MAX_REVIEW_BONUS
    assert pro.review_bonus(free_slots=1, capped_last_sweep=5, spend_ok=True) == 1
    assert pro.review_bonus(free_slots=3, capped_last_sweep=0, spend_ok=True) == 0  # nothing was held back
    assert pro.review_bonus(free_slots=3, capped_last_sweep=5, spend_ok=False) == 0
    assert pro.summary["skipped"] == {"spend_guard": 1}
    assert pro.refresh_bonus(free_slots=2, refused_last_sweep=4) == dp.MAX_REFRESH_BONUS
    assert pro.refresh_bonus(free_slots=0, refused_last_sweep=4) == 0
    assert (
        dp.Proactive(state=_state(), now=LIVE_NOW, dry_run=True).review_bonus(
            free_slots=3, capped_last_sweep=5, spend_ok=True
        )
        == 0
    )  # a dry run previews, never spends


def test_the_counting_budget_reports_what_it_refused():
    budget = dp.CountingBudget(1)
    assert budget.take() and not budget.take() and not budget.take()
    assert budget.refused == 2


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.__setitem__("retry_count", 5),
        lambda r: r.__setitem__("max_retries", 9),
        lambda r: r.__setitem__("claimed_by", "urn:agent:zeroclaw:hydra:x"),
        lambda r: r.__setitem__("preferred_models", ["muse-spark-1.3"]),
    ],
)
def test_codex_r1_any_top_level_field_an_evaluation_reads_invalidates(change):
    skip, _clock = skip_at(LIVE_NOW)
    row = live_row(TRUNCATED_IDS[2])
    row["result"]["review_state"]["strong_review"]["next_attempt_at"] = None
    skip.remember("remediate", row, Out())
    stamped = copy.deepcopy(row)
    stamped["last_update_at"] = LIVE_NOW + 30  # a doctor PATCH stamp alone is not a change
    assert skip.lookup("remediate", stamped) is not None
    moved = copy.deepcopy(row)
    change(moved)
    assert skip.lookup("remediate", moved) is None


def test_codex_r1_an_enospc_row_is_re_evaluated_once_its_host_has_room(monkeypatch):
    calls = []
    monkeypatch.setattr(dr, "remediate_one", lambda row, **kw: calls.append(row["id"]) or Out())
    monkeypatch.setattr(dr, "HOST_FREE_GB", lambda host: 3.0)
    skip, _clock = skip_at(LIVE_NOW)
    rows = [_failed_work(ENOSPC)]
    kw = dict(state=_state(), apply_fields=None, reclassify=None, escalate=None, now=LIVE_NOW, skip=skip)
    kw["skip_extra"] = dr.remediation_revision
    dr.sweep(rows, **kw)
    dr.sweep(rows, **kw)
    assert len(calls) == 1  # still full: skipped
    monkeypatch.setattr(dr, "HOST_FREE_GB", lambda host: 661.7)
    dr.sweep(rows, **kw)
    assert len(calls) == 2  # room again: evaluated at once


# ── 6. MERGE-PASS BLOCKS ARE A HUMAN'S DECISION (orchestrator 2026-11-03) ───


def _ready(prefix):
    row = next(r for r in ready_rows() if r["id"].startswith(prefix))
    return row, row["result"]["merge_ready"]


@pytest.mark.parametrize(
    "prefix,cls",
    [
        ("01a19dc2-a120", "environment"),  # zoder: "cargo: command not found"
        ("01a19eba-2743", "environment"),  # graeae-hive ty-dialect: base suite could not run
        ("01a19dfb-5723", "build"),  # mnemos mn-fed-features: the merged tree did not compile
    ],
)
def test_a_merge_ready_row_the_merge_pass_blocked_is_the_operators_decision(prefix, cls):
    row, mr = _ready(prefix)
    nxt = dc.doctor_next_for(row, {"merge_ready": mr})
    assert nxt["owner"] == "operator" and nxt["reason"] == f"merge_pass_blocked_{cls}"
    assert "decision:" in nxt["action"] and "waiting" not in nxt["action"]
    stats = dc.backlog_stats([row], now=LIVE_NOW, owner_wait=lambda r: False, computed={row["id"]: nxt})
    assert [h["job"] for h in stats["needs_human"]] == [row["id"]]
    assert stats["needs_human"][0]["decision"]


def test_the_c702c29_escalation_line_is_the_needs_human_decision():
    row, mr = _ready("01a19dc2-a120")
    row["result"]["merge_pass"] = {
        "decision": "blocked",
        "reasons": ["build host environment: cargo not on PATH on proteus"],
        "next_action": "operator: decision: build host environment: cargo not on PATH on proteus",
        "needs_human": True,
        "owner": "operator",
        "sha": mr["head"],
        "escalation": {"count": 2, "cap": 2, "head": mr["head"], "blocker": "build host environment", "retry": "x"},
    }
    nxt = dc.doctor_next_for(row, {"merge_ready": mr})
    stats = dc.backlog_stats([row], now=LIVE_NOW, owner_wait=lambda r: False, computed={row["id"]: nxt})
    assert stats["needs_human"][0]["decision"] == "build host environment: cargo not on PATH on proteus"


def test_a_block_recorded_for_another_head_or_a_waiting_pass_keeps_merge_ready():
    row, mr = _ready("01a19dc2-a120")
    row["result"]["merge_pass"]["sha"] = "0" * 40  # the pass judged an older head
    assert dc.doctor_next_for(row, {"merge_ready": mr})["owner"] == "merge_pass"
    row["result"]["merge_pass"] = {"decision": "waiting", "reasons": ["awaiting review"], "sha": mr["head"]}
    assert dc.doctor_next_for(row, {"merge_ready": mr})["reason"] == "merge_ready"


def test_the_switch_restores_the_old_merge_ready_label(monkeypatch):
    monkeypatch.setattr(dc, "MERGE_PASS_BLOCKS_SURFACE", False)
    row, mr = _ready("01a19dc2-a120")
    assert dc.doctor_next_for(row, {"merge_ready": mr})["owner"] == "merge_pass"


@pytest.mark.parametrize(
    "decision,cls",
    [
        ({"decision": "blocked", "reasons": ["configuration error: target not in the allowlist"]}, "configuration"),
        ({"decision": "blocked", "reasons": ["conflict hive/workers/doctor.py"]}, "conflict"),
        ({"decision": "blocked", "reasons": ["3 new failing tests"]}, "tests"),
        ({"decision": "needs_human", "reasons": ["?"]}, "other"),
        ({"decision": "waiting", "reasons": ["awaiting review"]}, ""),
        ({"decision": "not-configured", "reasons": ["not configured"]}, ""),
    ],
)
def test_blocker_classes(decision, cls):
    assert dc.merge_pass_blocker_class(decision) == cls


def test_only_the_environment_class_is_retried_by_the_doctor(switches_on):
    rows = ready_rows()
    for r in rows:
        if r["id"].startswith("01a19dc2"):
            r["result"]["merge_pass"]["reasons"] = ["configuration error: no cargo path_prefix for zoder"]
    kinds = {c["row"]["id"][:13]: c["kind"] for c in dp.verify_candidates(rows, state=_state())}
    assert kinds.get("01a19dc2-a120") != "retry_blocked_verify"
    assert kinds["01a19eba-2743"] == "retry_blocked_verify"
