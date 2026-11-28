"""Old worker delivery records remain consumable without replaying failed children."""

import copy

import pytest

from hive import review_queue
from hive.workers import doctor

HEAD = "a" * 40
OTHER = "b" * 40


def child(**result):
    return {"id": "review-child", "kind": "review:build:zeroclaw", "status": "done", "result": result}


@pytest.mark.parametrize("shape", ["review_evidence", "reviewer", "hive_reviews"])
def test_old_delivery_shapes_keep_reviewed_head(shape):
    record = {"model": "gpt-oss-20b", "verdict": "approve", "source": "zoder_verdict"}
    value = {"reviewers": [record]} if shape == "review_evidence" else record
    if shape == "hive_reviews":
        value = [{**record, "stage": "delivery"}]
    result = doctor._review_child_outcome(
        child(head_sha=HEAD, **{shape: value}), head_sha=HEAD, author_families={"deepseek"}
    )
    assert result["kind"] == "approve"
    assert result["head_sha"] == HEAD


def test_mismatched_structured_head_survives_noisy_tail_for_descendant_check():
    outcome = doctor._review_child_outcome(
        child(
            head_sha=OTHER,
            review_evidence={"reviewers": [{"model": "gpt-oss-20b", "verdict": "approve"}]},
            tail="truncated logging",
        ),
        head_sha=HEAD,
    )
    assert outcome["kind"] == "approve" and outcome["head_sha"] == OTHER


@pytest.mark.parametrize("source", ["launched_route", None])
def test_old_route_launch_or_brief_review_never_counts(source):
    result = child(
        head_sha=HEAD,
        reviewer={"model": "gpt-oss-20b", "verdict": "approve", "source": source},
        hive_reviews=[{"model": "gpt-oss-20b", "verdict": "approve", "source": "zoder_verdict"}],
    )
    assert doctor._review_child_outcome(result, head_sha=HEAD)["kind"] == "reviewer_failure"


def test_failed_child_is_consumed_durably_without_erasing_evidence(monkeypatch):
    state = review_queue.make_review_state("deepseek-flash", [], attempt=1, now=1)
    job = {"id": "parent", "result": {"auto_review_job_id": "review-child", "review_state": state}}

    def patch(job, updated):
        job["result"]["review_state"] = copy.deepcopy(updated)
        return True

    monkeypatch.setattr(doctor, "_patch_review_state", patch)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    monkeypatch.setattr(doctor, "_needs_review_child_review_jobs", lambda job: [])
    doctor._schedule_retry(job, state, [], "review_failed", now=10, review_job_id="review-child")
    restarted = copy.deepcopy(job)
    assert restarted["result"]["auto_review_job_id"] == "review-child"
    assert doctor._in_flight_review_job_id(restarted, restarted["result"]) == ""


@pytest.mark.parametrize("model", ["z-ai/glm5", "zai-org/glm-5", "glm5"])
def test_glm_reviewers_share_a_known_family(model):
    assert review_queue.family_of(model) == "zhipu"


@pytest.mark.parametrize("status", ["done", "needs-review"])
def test_terminal_legacy_verdict_is_consumable_but_not_overreach(status):
    row = child(head_sha=HEAD, reviewer={"model": "gpt-oss-20b", "verdict": "approve", "source": "zoder_verdict"})
    row["status"] = status
    assert doctor._review_child_outcome(row, head_sha=HEAD)["kind"] == "approve"
    row["result"]["review_overreach"] = True
    assert doctor._review_child_outcome(row, head_sha=HEAD)["failure"] == "review_overreach"


@pytest.mark.parametrize("status", ["failed", "cancelled", "dead-letter"])
def test_unclean_terminal_legacy_verdict_is_a_reviewer_failure(status):
    # 2026-11-03: a verdict counts only from a done / needs-review child (see
    # test_doctor_failed_child_verdict_20261103). Overreach keeps its name.
    row = child(head_sha=HEAD, reviewer={"model": "gpt-oss-20b", "verdict": "approve", "source": "zoder_verdict"})
    row["status"] = status
    assert doctor._review_child_outcome(row, head_sha=HEAD) == {
        "kind": "reviewer_failure",
        "failure": "review_failed",
        "reviewers": [],
    }
    row["result"]["review_overreach"] = True
    assert doctor._review_child_outcome(row, head_sha=HEAD)["failure"] == "review_overreach"


@pytest.mark.parametrize("head", [None, ""])
def test_legacy_missing_head_never_borrows_parent_head(head):
    row = child(head_sha=head, reviewer={"model": "gpt-oss-20b", "verdict": "approve", "source": "zoder_verdict"})
    assert doctor._review_child_outcome(row, head_sha=HEAD)["failure"] == "review_head_missing"


def test_evidence_head_overrides_delivery_head():
    row = child(
        head_sha=OTHER,
        review_evidence={"head_sha": HEAD, "reviewers": [{"model": "gpt-oss-20b", "verdict": "approve"}]},
    )
    assert doctor._review_child_outcome(row, head_sha=HEAD)["head_sha"] == HEAD


def test_same_family_old_review_is_refused():
    row = child(head_sha=HEAD, reviewer={"model": "deepseek-flash", "verdict": "approve", "source": "zoder_verdict"})
    assert (
        doctor._review_child_outcome(row, head_sha=HEAD, author_families={"deepseek"})["failure"]
        == "review_same_family"
    )


@pytest.mark.parametrize("dry_run,enabled", [(True, True), (False, False)])
def test_queue_switches_stop_before_adoption_and_dispatch(monkeypatch, dry_run, enabled):
    monkeypatch.setattr(doctor, "DRY_RUN", dry_run)
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", enabled)

    def forbidden(*args, **kwargs):
        pytest.fail("disabled review path attempted work")

    monkeypatch.setattr(doctor, "submit_adopted_reviews", forbidden)
    monkeypatch.setattr(doctor, "_needs_review_child_review_jobs", forbidden)
    row = {"id": "parent", "kind": "build:zeroclaw", "status": "needs-review", "result": {}}
    doctor.run_review_queue_sweep(rows=[row])
    doctor.ensure_review_followup(row)
    doctor.process_awaiting_review_row(row)
    assert row["result"] == {}


def test_default_roster_consumes_fleet_loader(monkeypatch):
    from hive.core import fleet_zoder

    route = {
        "id": "deepseek-fleet",
        "model_id": "deepseek-flash",
        "provider_id": "deepseek",
        "family": "deepseek",
        "location": "provider",
        "concurrency": 2,
        "cost_class": "paid",
    }
    monkeypatch.setattr(fleet_zoder, "fleet_roster", lambda: [route])
    assert review_queue.load_roster()[0]["id"] == "deepseek-fleet"


@pytest.mark.parametrize("alias", ["head", "reviewed_head"])
def test_explicit_review_head_alias_never_replaced_by_delivery(alias):
    row = child(
        head_sha=HEAD, review_evidence={alias: OTHER, "reviewers": [{"model": "gpt-oss-20b", "verdict": "approve"}]}
    )
    assert doctor._review_child_outcome(row, head_sha=HEAD)["head_sha"] == OTHER


def test_conflicting_review_head_aliases_fail_closed():
    row = child(
        head_sha=HEAD,
        review_evidence={
            "head_sha": HEAD,
            "reviewed_head": OTHER,
            "reviewers": [{"model": "gpt-oss-20b", "verdict": "approve"}],
        },
    )
    assert doctor._review_child_outcome(row, head_sha=HEAD)["kind"] == "reviewer_failure"


def test_explicit_sweep_rows_cannot_bypass_lane_b(monkeypatch):
    row = {
        "id": "protected",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "head_branch": "fix/thing",
        "result": {"review_state": review_queue.make_review_state("deepseek-flash", [], now=1)},
    }
    original = copy.deepcopy(row)
    monkeypatch.setattr(doctor, "submit_adopted_reviews", lambda **kw: {"adopted": 0, "submitted": 0})
    monkeypatch.setattr(doctor, "process_awaiting_review_row", lambda *a, **kw: pytest.fail("protected row advanced"))
    assert doctor.run_review_queue_sweep(rows=[row])["scanned"] == 0
    assert row == original


@pytest.mark.parametrize("model", ["unknown", "", "auto", "invented-model"])
def test_legacy_record_requires_known_named_reviewer(model):
    row = child(head_sha=HEAD, reviewer={"model": model, "verdict": "approve", "source": "zoder_verdict"})
    assert doctor._review_child_outcome(row, head_sha=HEAD, author_families={"deepseek"})["kind"] == "reviewer_failure"


def test_runtime_roster_reads_real_fleet_files(monkeypatch):
    from pathlib import Path

    config = Path(__file__).parent / "tests/fixtures/fleet_ops_20261101/config.fleet.toml"
    monkeypatch.setenv("HIVE_ZODER_FLEET_CONFIG", str(config))
    routes = review_queue.load_roster()
    assert any(r["model_id"] == "tydeus-reviewer" and r["family"] == "google" for r in routes)
    for family in ("deepseek", "meta", "openai", "zhipu"):
        assert any(r["family"] == family for r in routes)


@pytest.mark.parametrize("capped", [False, True])
def test_mismatched_auto_child_consumption_survives_restart(monkeypatch, capped):
    state = review_queue.make_review_state("deepseek-flash", [], attempt=1, now=1)
    job = {"id": "parent", "result": {"auto_review_job_id": "review-child", "review_state": state}}
    match = doctor.doctor_head_match.HeadMatch(doctor.doctor_head_match.NOT_DESCENDANT, OTHER, HEAD, reason="unrelated")
    monkeypatch.setattr(doctor, "classify_review_head", lambda *a, **k: match)
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: None)
    monkeypatch.setattr(doctor, "_needs_review_child_review_jobs", lambda job: [])
    patches = []

    def patch(job, updated):
        patches.append(copy.deepcopy(updated))
        job["result"]["review_state"] = copy.deepcopy(updated)
        return True

    monkeypatch.setattr(doctor, "_patch_review_state", patch)
    doctor._head_match_path(
        job,
        state,
        child(),
        HEAD,
        review_job_id="review-child",
        now=10,
        allow_work=not capped,
        child_outcome={"head_sha": OTHER},
    )
    restarted = copy.deepcopy(job)
    assert doctor._in_flight_review_job_id(restarted, restarted["result"]) == ("review-child" if capped else "")
    assert len(patches) == (0 if capped else 1)
    if not capped:
        # A row classified by the previous build has the same evidence but no
        # consumption marker. Repair it once instead of its equality shortcut.
        old_state = job["result"]["review_state"]
        old_state.pop("consumed_auto_review_job_id")
        doctor._head_match_path(
            job, old_state, child(), HEAD, review_job_id="review-child", now=20, child_outcome={"head_sha": OTHER}
        )
        assert len(patches) == 2
        assert job["result"]["review_state"]["consumed_auto_review_job_id"] == "review-child"
