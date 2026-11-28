"""INBOX 2026-11-11 04:15Z: reviewer strength must follow OUR review history.

The operator's example: GPQA ranks Gemma 84.3 > Glimmer 83.5 and our own
reviews say the opposite. ``hive.cp.review_quality`` measures each reviewer
model from bus + cp.db history (30 days, lane B never) and emits a candidate
``measured`` block for build_model_strength.py. Read-only and deterministic;
it must NOT change live strength -- the orchestrator reviews the table with
the operator first.

Pinned here: the outcome rules of the item (approve merged clean vs
overturned; request_changes fixed vs overturned), finding precision against
the reviewed diff, the structured-verdict share (no reviewer_unavailable /
zero-chunk / empty), per-tier reporting, the minimum-n gate before a score,
and the calibration that keeps the public score only as a prior.
"""

from __future__ import annotations

from hive.cp import review_quality as rq

SHA = "a" * 40
SHA2 = "b" * 40
SHA3 = "c" * 40


def _child(
    job_id: str,
    parent_id: str,
    model: str,
    verdict: str | None,
    head: str,
    *,
    at: float,
    findings: list | None = None,
    location_files: list[str] | None = None,
    latency_ms: float = 1000.0,
    complete: bool = True,
    failed_models: int = 0,
    status: str = "done",
    project: str = "graeae-hive",
) -> dict:
    """A review child row in the exact shape the bus serves (2026-11-11)."""
    fnd = findings
    if fnd is None and location_files:
        fnd = [
            {"title": "t", "body": "b", "severity": "high", "location": f"{path}:1-2"}
            for path in location_files
        ]
    evidence = {
        "complete": complete,
        "failed_models": failed_models,
        "verdict": verdict,
        "reviewers": (
            [
                {
                    "model": model,
                    "verdict": verdict,
                    "findings": fnd or [],
                    "filtered_findings": [],
                    "ok": verdict == "approve",
                    "summary": "s",
                }
            ]
            if verdict is not None
            else []
        ),
        "provenance": [{"provider": model, "latency_ms": latency_ms}],
    }
    return {
        "id": job_id,
        "kind": "review:build:zeroclaw",
        "status": status,
        "parent_job_id": parent_id,
        "claimed_model": model,
        "project": project,
        "result": {
            "reviewer": {"model": model, "verdict": verdict, "source": "zoder_verdict"},
            "review_evidence": evidence,
            "reviewed_head": head,
            "head_sha": SHA,
        },
        "created_at": at,
        "last_update_at": at + 60,
    }


def _parent(job_id: str, *, files=None, merged=None, project="graeae-hive", at=100.0) -> dict:
    row = {
        "id": job_id,
        "kind": "build:zeroclaw",
        "status": "done",
        "project": project,
        "result": {"files_changed": list(files or ["hive/cp/runner.py"]), "head_sha": SHA},
        "created_at": at,
        "last_update_at": at + 60,
    }
    if merged is not None:
        row["base_merged_into_target"] = merged
    return row


def _strong(*groups: str) -> set[str]:
    return set(groups)


# ---------------------------------------------------------------- grouping


def test_seat_and_old_names_fold_into_their_group_and_unknown_names_do_not():
    # Glimmer's seat history under its old backing names (the item's list)
    for name in (
        "cerberus-reviewer",
        "CERBERUS-GEMMA",
        "cerberus-coder",
        "muse-glimmer-30b",
        "gpt-oss-20b",
        "gemma4-31b",
        "devstral-2-24b",
    ):
        assert rq.group_of(name) == "glimmer", name
    assert rq.group_of("tydeus-reviewer") == "tydeus-reviewer"
    assert rq.group_of("tydeus-gemma26") == "tydeus-reviewer"
    assert rq.group_of("muse-spark-1.3-contributor") == "muse"
    assert rq.group_of("deepseek-flash") == "deepseek"
    assert rq.group_of("zai-org/glm-5.3") == "glm"
    assert rq.group_of("arcee-direct") == "glm"
    assert rq.group_of("nvidia/nemotron-3-ultra-550b-a55b") == "nemotron"
    assert rq.group_of("eih-nemotron") == "nemotron"
    assert rq.group_of("mimo-v2.6-pro") == "mimo"
    assert rq.group_of("seat-agy") == "seat-agy"
    assert rq.group_of("seat-freebuff") == "seat-freebuff"
    # an unknown name is its own group, never guessed into a neighbour
    assert rq.group_of("some-new-model") == "some-new-model"


# ---------------------------------------------------------------- outcomes


def test_an_approve_that_merged_clean_counts_as_agreement():
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA, at=200.0),
    ]
    records = rq.verdict_records(rows)
    (rec,) = records
    assert rq.classify_outcome(rec, records, strong=_strong("glimmer")) == "clean"


def test_an_approve_overturned_by_a_later_strong_request_changes_on_the_same_head():
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "approve", SHA, at=200.0),
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "request_changes", SHA, at=300.0),
    ]
    records = rq.verdict_records(rows)
    by_id = {r["job_id"]: r for r in records}
    assert rq.classify_outcome(by_id["01rv0001-child"], records, strong=_strong("glimmer")) == "overturned"


def test_an_approve_is_not_overturned_by_a_later_fix_round_on_the_branch():
    # 05:35Z calibration (supersedes the 04:15Z pin): a later review of a
    # MOVED head is a fix round about newer commits, not a verdict on the
    # approve's head -- the approve stands (unresolved here: nothing says the
    # base merged). The only overturn is a later strong request_changes of
    # the SAME head.
    parent = _parent("01p00000-parent", merged=False)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "approve", SHA, at=200.0),
        # the branch moved afterwards: a review of the NEW head is a fix round
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA2, at=300.0),
    ]
    records = rq.verdict_records(rows)
    by_id = {r["job_id"]: r for r in records}
    assert rq.classify_outcome(by_id["01rv0001-child"], records, strong=_strong("glimmer")) == "unresolved"


def test_request_changes_whose_findings_were_fixed_counts_as_agreement():
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "cerberus-reviewer", "request_changes", SHA, at=200.0),
        # head moved and the next STRONG review of the new head approved:
        # the findings held and were fixed
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA2, at=300.0),
    ]
    records = rq.verdict_records(rows)
    by_id = {r["job_id"]: r for r in records}
    assert rq.classify_outcome(by_id["01rv0001-child"], records, strong=_strong("glimmer")) == "fixed"


def test_request_changes_overturned_by_a_strong_approve_on_the_same_head():
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "request_changes", SHA, at=200.0),
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA, at=300.0),
    ]
    records = rq.verdict_records(rows)
    by_id = {r["job_id"]: r for r in records}
    assert rq.classify_outcome(by_id["01rv0001-child"], records, strong=_strong("glimmer")) == "overturned"


def test_a_same_head_overturn_is_not_shadowed_by_a_later_fix_round():
    """Review 2026-11-11: ``fixed`` must not fire on a later fix round when
    the history recorded the same-head strong approve (the overturn) first."""
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "request_changes", SHA, at=200.0),
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA, at=300.0),
        _child("01rv0003-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA2, at=400.0),
    ]
    records = rq.verdict_records(rows)
    by_id = {r["job_id"]: r for r in records}
    assert rq.classify_outcome(by_id["01rv0001-child"], records, strong=_strong("glimmer")) == "overturned"


def test_a_fix_round_settled_first_stays_fixed_despite_a_late_stale_overturn():
    parent = _parent("01p00000-parent", merged=True)
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "request_changes", SHA, at=200.0),
        _child("01rv0002-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA2, at=300.0),
        _child("01rv0003-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA, at=400.0),
    ]
    records = rq.verdict_records(rows)
    by_id = {r["job_id"]: r for r in records}
    assert rq.classify_outcome(by_id["01rv0001-child"], records, strong=_strong("glimmer")) == "fixed"


def test_an_approve_with_no_evidence_of_the_outcome_stays_unresolved():
    parent = _parent("01p00000-parent", merged=None)  # nothing says merged or moved
    rows = [
        parent,
        _child("01rv0001-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA, at=200.0),
    ]
    records = rq.verdict_records(rows)
    (rec,) = records
    assert rq.classify_outcome(rec, records, strong=_strong("glimmer")) == "unresolved"


# ---------------------------------------------------------------- findings


def test_finding_precision_counts_only_locations_inside_the_reviewed_diff():
    parent = _parent("01p00000-parent", files=["hive/cp/runner.py", "tests/cp/test_x.py"])
    child = _child(
        "01rv0001-child",
        "01p00000-parent",
        "cerberus-reviewer",
        "request_changes",
        SHA,
        at=200.0,
        findings=[
            {"title": "a", "body": "b", "severity": "high", "location": "hive/cp/runner.py:10-20"},
            {"title": "c", "body": "d", "severity": "low", "location": "not/in/diff.py:5"},
        ],
    )
    (rec,) = rq.verdict_records([parent, child])
    assert rq.finding_precision(rec) == 0.5


# ---------------------------------------------------------------- measures


def test_measure_emits_no_score_below_the_minimum_n_but_reports_the_counts():
    rows = [_parent("01p00000-parent", merged=True)]
    for i in range(5):
        rows.append(
            _child(f"01rv{i:04d}-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA, at=200.0 + i)
        )
    records = rq.verdict_records(rows)
    stats = rq.measure(records, strong=_strong("glimmer"), priors={"glimmer": 0.9}, min_n=30)
    entry = stats["models"]["glimmer"]
    assert entry["n"] == 5
    assert entry["agreement_pct"] == 100.0
    assert entry["score"] is None  # n < min_n: no measured score, only counts
    assert "glimmer" not in stats["measured"]


def test_measure_calibrates_the_score_with_the_public_score_only_as_a_prior():
    rows = [_parent("01p00000-parent", merged=True)]
    for i in range(30):
        rows.append(
            _child(f"01rv{i:04d}-child", "01p00000-parent", "cerberus-reviewer", "approve", SHA, at=200.0 + i)
        )
    records = rq.verdict_records(rows)
    stats = rq.measure(
        records, strong=_strong("glimmer"), priors={"glimmer": 0.2}, min_n=30, prior_weight=30.0
    )
    entry = stats["models"]["glimmer"]
    # 30 clean + prior 0.2 at weight 30: (30 + 30*0.2) / (30 + 30) = 0.6
    assert entry["score"] == 0.6
    assert stats["measured"]["glimmer"]["score"] == 0.6
    assert stats["measured"]["glimmer"]["n"] == 30


def test_measure_reports_structured_share_latency_and_complexity_tiers():
    rows = [
        _parent("01p00000-parent", merged=True, files=["a.py"]),
        _child("01rv0001-child", "01p00000-parent", "tydeus-reviewer", "approve", SHA, at=200.0, latency_ms=100.0),
        _child(
            "01rv0002-child",
            "01p00000-parent",
            "tydeus-reviewer",
            "approve",
            SHA,
            at=300.0,
            latency_ms=300.0,
        ),
        # a worker fault: not a structured verdict, must dilute the share
        _child(
            "01rv0003-child",
            "01p00000-parent",
            "tydeus-reviewer",
            None,
            SHA,
            at=400.0,
            complete=False,
            latency_ms=500.0,
        ),
    ]
    records = rq.verdict_records(rows)
    stats = rq.measure(records, strong=_strong("glimmer"), priors={}, min_n=1)
    entry = stats["models"]["tydeus-reviewer"]
    assert entry["n"] == 3
    assert entry["structured_pct"] == round(2 / 3 * 100, 1)
    assert entry["median_latency_ms"] == 300.0
    assert entry["tiers"]["small"]["n"] == 3  # the parent's single file is a small diff


def test_lane_b_rows_are_never_measured_and_the_history_window_drops_old_rows():
    rows = [
        _parent("01p00000-laneb", merged=True, project="riskyeats"),
        _child("01rv0001-child", "01p00000-laneb", "cerberus-reviewer", "approve", SHA, at=200.0),
        _parent("01p00000-old", merged=True),
        _child("01rv0002-child", "01p00000-old", "cerberus-reviewer", "approve", SHA, at=200.0),
    ]
    records = rq.verdict_records(rows)
    kept = rq.history_window(records, now=100.0 * 86400, days=30)
    assert kept == []
    assert all(r["group"] for r in rq.verdict_records([rows[0], rows[1]]))
    # lane B: dropped at record build time, never in any denominator
    assert [r["job_id"] for r in rq.verdict_records([rows[0], rows[1]])] == []


def test_history_window_drops_non_numeric_timestamps_but_keeps_absent_ones():
    # A record with NO timestamp stays (its age cannot be disproved); a record
    # whose timestamp is present but NON-NUMERIC is dropped, never a crash.
    now = 1_000_000.0
    inside = now - 1000.0          # recent
    outside = now - 40 * 86400.0   # 40 days ago (past the 30-day cutoff)
    future = now + 5000.0
    recs = [
        {"job_id": "absent", "at": None},
        {"job_id": "in-window", "at": inside},
        {"job_id": "bad-string", "at": "not-a-number"},
        {"job_id": "future", "at": future},
        {"job_id": "old", "at": outside},
        {"job_id": "no-key"},
    ]
    kept = rq.history_window(recs, now=now, days=30)
    assert [r["job_id"] for r in kept] == ["absent", "in-window", "no-key"]


def test_merge_db_facts_falls_back_to_own_job_id_when_parent_is_missing():
    import sqlite3, tempfile, os

    db = tempfile.mktemp(suffix=".db")
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE lifecycle (job_id TEXT, base_merged_into_target INTEGER)")
    con.execute("INSERT INTO lifecycle VALUES ('own-id', 1)")
    con.commit()
    con.close()
    try:
        # parent_id is absent: the record's own job_id must still be flagged.
        recs = [{"job_id": "own-id", "parent_id": "", "merged": None}]
        touched = rq.merge_db_facts(recs, db)
        assert touched == 1
        assert recs[0]["merged"] is True
        # parent_id present but not in the table: left untouched.
        recs2 = [{"job_id": "other", "parent_id": "missing", "merged": None}]
        assert rq.merge_db_facts(recs2, db) == 0
        assert recs2[0]["merged"] is None
    finally:
        os.unlink(db)


def test_load_priors_never_crashes_on_malformed_strength_files():
    import json, tempfile, os

    table = {"prior_model": {"g-bool": "m1", "g-good": "m2", "g-bad": "m3", "g-list": "m4"}}
    # models is a dict but entries are malformed (bool score, non-dict entry).
    p = tempfile.mktemp(suffix=".json")
    with open(p, "w") as fh:
        json.dump({"models": {"m1": {"score": True}, "m2": {"score": 0.8}, "m3": {"score": "x"}, "m4": [1, 2]}}, fh)
    try:
        priors = rq.load_priors(p, table)
        assert priors == {"g-good": 0.8}
    finally:
        os.unlink(p)

    # models is not a Mapping at all.
    p2 = tempfile.mktemp(suffix=".json")
    with open(p2, "w") as fh:
        json.dump({"models": ["a", "list"]}, fh)
    try:
        assert rq.load_priors(p2, table) == {}
    finally:
        os.unlink(p2)


def test_render_never_crashes_on_a_partial_models_entry():
    # A missing key renders a blank cell, never a KeyError that kills the CLI.
    out = rq.render({"models": {"partial": {"n": 1}}})
    assert "partial" in out
    # a full entry still renders all its columns
    full = rq.render(
        {
            "models": {
                "g": {
                    "n": 5,
                    "resolved_n": 4,
                    "agreement_pct": 75.0,
                    "overturn_pct": 25.0,
                    "structured_pct": 100.0,
                    "precision_pct": 90.0,
                    "median_latency_ms": 120.0,
                    "prior": 0.7,
                    "score": 0.71,
                    "tiers": {"small": {"n": 2, "agreement_pct": 100.0}},
                }
            }
        }
    )
    assert "75.0" in full and "0.71" in full and "tier small" in full


def test_merge_db_facts_stringifies_ids_before_lookup():
    import sqlite3, tempfile, os

    db = tempfile.mktemp(suffix=".db")
    con = sqlite3.connect(db)
    con.execute("CREATE TABLE lifecycle (job_id TEXT, base_merged_into_target INTEGER)")
    con.execute("INSERT INTO lifecycle VALUES ('123', 1)")
    con.execute("INSERT INTO lifecycle VALUES ('456', 0)")
    con.commit()
    con.close()
    try:
        # int id falls back to its own job_id (stringified to match the table).
        recs = [{"job_id": 123, "parent_id": "", "merged": None}]
        assert rq.merge_db_facts(recs, db) == 1
        assert recs[0]["merged"] is True
        # parent_id present and matching: flagged via the parent key.
        recs2 = [{"job_id": "999", "parent_id": "456", "merged": None}]
        assert rq.merge_db_facts(recs2, db) == 1
        assert recs2[0]["merged"] is False
    finally:
        os.unlink(db)
