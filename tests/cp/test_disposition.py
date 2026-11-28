import itertools

from hive.cp.disposition import (
    FREEBUFF_LINEAGE_RULE,
    OWNERSHIP,
    Action,
    Disposition,
    Loop,
    RowFacts,
    State,
    Tier,
    Triage,
    daemon_fault_evidence,
    decide,
)


def test_every_state_has_exactly_one_owner_and_timeout():
    assert set(OWNERSHIP) == set(State)
    for _s, (owner, timeout) in OWNERSHIP.items():
        assert isinstance(owner, Loop) and timeout >= 0


def test_triage_vocabulary_grew_from_28_to_32():
    """The brief's 28 production classes plus 2026-11-04's two
    (``superseded_by_merged``, ``worker_daemon_fault``) and 2026-11-05's two
    (``delivered_with_cleanup_noise``, ``route_unproductive``)."""
    assert len(Triage) == 32
    assert Triage.DELIVERED_WITH_CLEANUP_NOISE.value == "delivered_with_cleanup_noise"
    assert Triage.ROUTE_UNPRODUCTIVE.value == "route_unproductive"


def _grid():
    for state, triage, age, attempts, fams, other_fam, other_host, commits, rounds, sev, rebase in itertools.product(
        list(State),
        list(Triage),
        (1.0, 10_000.0),
        (0, 1, 3),
        (0, 1, 2),
        (True, False),
        (True, False),
        (True, False),
        (0, 2),
        (None, "low", "high"),
        (True, False),
    ):
        yield RowFacts(
            "j",
            state,
            triage,
            age_min=age,
            attempts=attempts,
            families_tried=frozenset(f"f{i}" for i in range(fams)),
            hosts_tried=frozenset({"h1"}),
            has_commits=commits,
            diff_lines=500 if attempts == 3 else 50,
            review_rounds=rounds,
            worst_open_severity=sev,
            rebase_clean=rebase,
            other_family_available=other_fam,
            other_host_available=other_host,
        )


def test_engine_is_total_over_the_fact_space():
    n = 0
    for f in _grid():
        d = decide(f)
        n += 1
        assert isinstance(d, Disposition)
        assert d.owner in Loop and d.action in Action and d.tier in Tier
        assert d.waiting_for and d.reason
        assert d.escalate_at_min >= 0
        if d.action is Action.ASK_HUMAN:
            assert d.question and d.human, f
        else:
            assert d.question is None
    assert n > 50_000


def test_every_stuck_row_ends_in_an_automatic_action_or_a_named_question():
    """Logjam 10: a row past its state's timeout never gets a bare WAIT."""
    for f in _grid():
        _, timeout = OWNERSHIP[f.state]
        if f.age_min <= timeout or f.state in (State.DEPLOYED, State.CLOSED):
            continue
        d = decide(f)
        if "not requeued (" in d.reason or d.reason.startswith("lane_b_owner"):
            # 2026-11-05 (item 15): a row that is NOT stuck (queued/failed/
            # cancelled/unknown status) or that belongs to the owner's lane is
            # deliberately not acted on, and the reason names the gate. That is
            # the ONE legitimate wait for an aged row.
            assert d.owner is Loop.DISPOSITION, (f, d)
            continue
        assert d.action is not Action.WAIT, (f, d)
        if d.action is Action.ASK_HUMAN:
            assert d.human in ("operator", f.submitter, f.repo_owner)
            assert f.job_id in d.question


def test_empty_delivery_ladder_other_family_then_other_host_then_close(monkeypatch):
    base = dict(job_id="e1", state=State.AUTHORING, triage=Triage.EMPTY_DELIVERY, age_min=5)
    d0 = decide(RowFacts(**base, attempts=1, families_tried=frozenset({"qwen"})))
    assert d0.action is Action.RERUN_OTHER_FAMILY and d0.tier is Tier.AUTO
    d1 = decide(RowFacts(**base, attempts=2, families_tried=frozenset({"qwen", "deepseek"})))
    assert d1.action is Action.RERUN_OTHER_HOST
    d2 = decide(RowFacts(**base, attempts=3, families_tried=frozenset({"qwen", "deepseek"})))
    assert d2.action is Action.CLOSE_WITH_EVIDENCE and "no work lost" in d2.reason


def test_fix_exhausted_replans_then_splits_then_asks_precisely():
    base = dict(job_id="x1", state=State.AUTHORING, triage=Triage.FIX_EXHAUSTED, age_min=5, attempts=3)
    d0 = decide(RowFacts(**base, families_tried=frozenset({"qwen"})))
    assert d0.action is Action.RERUN_OTHER_FAMILY
    d1 = decide(RowFacts(**base, families_tried=frozenset({"qwen", "deepseek"}), diff_lines=900))
    assert d1.action is Action.SPLIT_TASK
    d2 = decide(RowFacts(**base, families_tried=frozenset({"qwen", "deepseek"}), diff_lines=90, submitter="jason"))
    assert d2.action is Action.ASK_HUMAN and d2.human == "jason"
    assert "3 author attempts in 2 families" in d2.question


def test_awaiting_review_with_a_live_child_waits_even_past_timeout():
    d = decide(
        RowFacts("a1", State.AWAITING_REVIEW, Triage.AWAITING_REVIEW, age_min=48 * 60, review_in_flight=True)
    )
    assert d.action is Action.WAIT and d.owner is Loop.REVIEWER


def test_never_automatic_classes_always_ask():
    for t in (Triage.PROTECTED, Triage.DLQ_PROTECTED, Triage.ATTRIBUTION_VIOLATION, Triage.BUDGET_SPENT):
        d = decide(RowFacts("p", State.AWAITING_REVIEW, t, age_min=1))
        assert d.action is Action.ASK_HUMAN and d.tier is Tier.APPROVAL


def test_kernel_repo_merge_is_automatic_like_any_other():
    # operator 2026-11-07: kernel/image merges no longer need an approval click; lane apply gates them
    d = decide(RowFacts("k", State.MERGE_READY, Triage.APPROVED_UNMERGED, age_min=1, repo_class="kernel"))
    assert d.action is Action.MERGE and d.tier is Tier.AUTO
    d = decide(RowFacts("n", State.MERGE_READY, Triage.APPROVED_UNMERGED, age_min=1))
    assert d.tier is Tier.AUTO


def test_target_mismatch_and_unconfigured_repo():
    d = decide(RowFacts("t", State.MERGE_READY, Triage.TARGET_MISMATCH, age_min=1))
    assert d.action is Action.RETARGET and d.owner is Loop.MERGE_TRAIN
    d = decide(RowFacts("u", State.MERGE_READY, Triage.REPO_NOT_CONFIGURED, age_min=1, repo_owner="kernel-team"))
    assert d.action is Action.ASK_HUMAN and d.human == "kernel-team" and "merge-pass.toml" in d.question


def test_stale_base_rebases_unless_conflict():
    d = decide(RowFacts("s", State.MERGE_READY, Triage.STALE_BASE, age_min=1, rebase_clean=True))
    assert d.action is Action.REBASE
    d = decide(RowFacts("s", State.MERGE_READY, Triage.STALE_BASE, age_min=1, rebase_clean=False))
    assert d.action is Action.ASK_HUMAN


def test_review_convergence_rule():
    d = decide(
        RowFacts("r", State.REVIEW_CHANGES, Triage.ACTIONABLE, age_min=1, review_rounds=2, worst_open_severity="low")
    )
    assert d.action is Action.ACCEPT_LOW_FINDINGS
    d = decide(
        RowFacts("r", State.REVIEW_CHANGES, Triage.ACTIONABLE, age_min=1, review_rounds=2, worst_open_severity="high")
    )
    assert d.action is Action.ASK_HUMAN
    d = decide(RowFacts("r", State.REVIEW_CHANGES, Triage.ACTIONABLE, age_min=1, review_rounds=1))
    assert d.action is Action.WAIT


def test_verdict_only_descendant_carries_verdict_else_delta_review():
    d = decide(RowFacts("v", State.AWAITING_REVIEW, Triage.HEAD_MISMATCH, age_min=1, delta_is_code=False))
    assert d.action is Action.CARRY_VERDICT
    d = decide(RowFacts("v", State.AWAITING_REVIEW, Triage.HEAD_MISMATCH, age_min=1, delta_is_code=True))
    assert d.action is Action.DELTA_REVIEW


def test_legacy_pin_is_relaxed_not_left_queued():
    d = decide(RowFacts("pin", State.QUEUED, Triage.PIN_UNSATISFIABLE, age_min=1))
    assert d.action is Action.RELAX_PIN and d.owner is Loop.PLACER


def test_daemon_session_limit_is_a_host_fault_not_the_authors():
    """A daemon that refuses new sessions never ran the author (2026-11-05)."""
    text = (
        "loop ended unresolved after 1 iteration(s); "
        "last recorded reason: session_limit: daemon sessions exhausted"
    )
    evidence = daemon_fault_evidence(text, total_cost=0)
    assert evidence == {"kind": "session_limit", "total_cost": 0.0}
    # a refusal is only the fault when the run PROVED it spent nothing
    # (operator 2026-11-05: an unknown spend is not proof, so it stays the
    # author's failure); the refusal shape itself is still recognised at zero.
    assert daemon_fault_evidence(text) is None
    assert daemon_fault_evidence(text, total_cost=0.31) is None
    assert daemon_fault_evidence("loop ended unresolved after 1 iteration(s)", total_cost=0) is None
    d = decide(
        RowFacts(
            "s1",
            State.AUTHORING,
            Triage.WORKER_DAEMON_FAULT,
            age_min=1,
            bus_status="needs-review",
            claimed_host="h1",
            daemon_fault_evidence=evidence,
        )
    )
    assert d.action is Action.REQUEUE_ELSEWHERE and d.tier is Tier.AUTO and d.owner is Loop.WORKER
    assert d.evidence["kind"] == "session_limit"
    assert d.evidence["failed_hosts"] == ["h1"] and d.evidence["total_cost"] == 0.0


_TRAILER_TEXT = "attribution violation: ai_attribution_trailer on 2 commits; the worker could not strip it"


def test_freebuff_attribution_trailer_asks_extraction_and_never_requeues():
    """A freebuff/ branch with an attribution trailer is a lineage problem (2026-11-05)."""
    for state in (State.CLOSED, State.AWAITING_REVIEW, State.REVIEW_CHANGES, State.NEEDS_HUMAN):
        for triage in (Triage.ATTRIBUTION_VIOLATION, Triage.UNKNOWN, Triage.WORKER_DAEMON_FAULT):
            d = decide(
                RowFacts(
                    "fb1", state, triage, age_min=1, head_branch="freebuff/topic-x", failure_text=_TRAILER_TEXT
                )
            )
            assert d.action is Action.ASK_HUMAN and d.tier is Tier.APPROVAL, (state, triage, d)
            assert d.human == "extraction" and d.owner is Loop.HUMAN
            assert d.reason == FREEBUFF_LINEAGE_RULE
            assert "fb1" in d.question
            assert "land via extraction onto a fresh branch off the target, or abandon" in d.question
            assert d.evidence["head_branch"] == "freebuff/topic-x"


def test_non_freebuff_attribution_row_is_not_caught_by_the_lineage_rule():
    d = decide(
        RowFacts(
            "hv1",
            State.AWAITING_REVIEW,
            Triage.ATTRIBUTION_VIOLATION,
            age_min=1,
            head_branch="hv/topic-x",
            failure_text=_TRAILER_TEXT,
        )
    )
    assert d.action is Action.ASK_HUMAN and d.human != "extraction"
    assert d.reason == Triage.ATTRIBUTION_VIOLATION.value
    # a freebuff branch without the trailer marker is not a lineage problem either
    d = decide(RowFacts("fb2", State.CLOSED, Triage.UNKNOWN, age_min=1, head_branch="freebuff/y", failure_text="x"))
    assert d.action is Action.WAIT and d.reason == "terminal"
    # and a merged freebuff row is left to the deployer
    d = decide(RowFacts("fb3", State.MERGED, Triage.UNKNOWN, age_min=1, head_branch="freebuff/z", failure_text=_TRAILER_TEXT))
    assert d.action is Action.DEPLOY
