"""Sanitized-resubmit gap: the fresh job must carry no stale identity or
verdict state from the dead one.

Characterisation tests (2026-11-11, DOCTOR-RETIREMENT row 31 (b)).

When a decline path remediates by resubmit — the ``no_workspace_for_repo:<repo>``
(catalog found) and ``invalid_head_branch`` families — the executor copies the
dead row's scalar fields into the fresh JobCreate body and patches in the
corrected ones. The copy is supposed to drop every identity and verdict field
that belongs to the dead row. These tests pin the classifier-level sanitizer
``doctor_decline_paths.resubmit_fields_for``:

* for the invalid-head family it returns the sanitized branch fields (the
  existing contract) plus the stale fields that must be dropped;
* for the canonical-repo family it returns the canonical repo fields plus the
  same drops.

The drop list is ``doctor_decline_paths.RESUBMIT_DROP_FIELDS`` — the doctor's
stale-identity / terminal-state / review-verdict vocabulary that the resubmit
body builder applies on top of the job-copy.
"""

from __future__ import annotations

from hive.workers import doctor_decline_paths as dp


def _dirty_job(**extra) -> dict:
    """A dead row carrying every kind of stale state a fresh resubmit must
    drop: bus identity, claim identity, terminal/verdict status, review state,
    retry accounting, and the original decline record."""
    job = {
        "id": "job-dead-001",
        "kind": "fix:hive-one",
        "base_kind": "fix:hive-one",
        "description": "do the work",
        "project": "hive",
        "repo": "graeae-hive",
        "head_branch": "fix/weird/name",
        "claimed_by": "agent:hydra:abc123",
        "status": "needs-review",
        "review_state": {"status": "awaiting_review", "reviewer": "zoder", "verdict": "rejected"},
        "failure_reason": "invalid_head_branch",
        "last_release_reason": "released_by_host",
        "retry_count": 2,
        "max_retries": 3,
        "priority": 5,
        "worker_error": "invalid_head_branch",
        "last_decline_reason": "invalid_head_branch",
        "target_workspace": "ws-dead-001",
        "result": {"worker_error": "invalid_head_branch"},
        "created_at": "2026-11-11T00:00:00Z",
        "ended_at": "2026-11-11T01:00:00Z",
    }
    job.update(extra)
    return job


# ── the drop vocabulary ─────────────────────────────────────────────────────


def test_drop_vocabulary_covers_identity_and_verdict_state():
    """The sanitizer knows every stale identity / verdict / claim field the
    dead row can carry. The drop list resets the dead row's own retry count
    but PRESERVES ``max_retries`` (the submitter's retry policy); the
    server-assigned timestamps are omitted entirely, never copied as None.

    This is a deliberate characterisation pin of the vocabulary: adding a
    field to ``RESUBMIT_DROP_FIELDS`` (or moving one to the omit list) must
    update this assertion in lockstep.
    """
    expected = {
        "id",
        "claimed_by",
        "status",
        "review_state",
        "failure_reason",
        "last_release_reason",
        "retry_count",
        "worker_error",
        "last_decline_reason",
        "target_workspace",
        "result",
    }
    assert set(dp.RESUBMIT_DROP_FIELDS) == expected
    assert "max_retries" not in dp.RESUBMIT_DROP_FIELDS
    assert set(dp.RESUBMIT_OMIT_FIELDS) == {"created_at", "ended_at"}


def _stale_fields(job: dict) -> list[str]:
    """The drop fields that are present on the dead row, INCLUDING falsy
    values — ``retry_count=0`` and empty strings are still the dead row's
    state, and the sanitizer must drop them regardless of truthiness."""
    return [k for k in sorted(set(dp.RESUBMIT_DROP_FIELDS)) if k in job]


# ── invalid_head_branch family ──────────────────────────────────────────────


def test_invalid_head_resubmit_carries_no_stale_identity_or_verdict():
    job = _dirty_job(result={"worker_error": "invalid_head_branch"})
    decision = dp.classify_decline_reason("invalid_head_branch", job)
    assert decision.action == "resubmit"
    fields = dp.resubmit_fields_for(job, decision)

    # The corrected work fields are still patched in...
    assert fields["head_branch"] == "fix-hive-one-fix-weird-name"
    assert not fields["head_branch"].startswith("-")
    # ...together with the drop instructions...
    for key in _stale_fields(job):
        assert key in fields, f"{key!r} must be dropped on the fresh job"
        assert fields[key] is None, f"{key!r} must be dropped, not copied"
    # ...while ordinary work fields are left for the executor's copy.
    assert "repo" not in fields
    assert "description" not in fields
    assert "kind" not in fields
    # The submitter's retry policy survives; the dead row's own attempts do not.
    assert "max_retries" not in fields, "max_retries is the submitter's policy, not stale state"
    assert fields["retry_count"] is None, "the dead row's retry_count is dropped"
    # Server-assigned timestamps are omitted entirely, never copied as None.
    assert "created_at" not in fields
    assert "ended_at" not in fields


def test_invalid_head_with_created_from_keeps_base_and_drops_state():
    job = _dirty_job(
        branch_created_from="release/2.0",
        result={"worker_error": "invalid_head_branch"},
    )
    decision = dp.classify_decline_reason("invalid_head_branch", job)
    fields = dp.resubmit_fields_for(job, decision)
    assert fields["branch_created_from"] == "release/2.0", "the recorded base is kept"
    assert fields["status"] is None
    assert fields["claimed_by"] is None
    assert fields["review_state"] is None
    assert fields["failure_reason"] is None


# ── no_workspace_for_repo family ────────────────────────────────────────────


def test_canonical_repo_resubmit_carries_no_stale_identity_or_verdict(monkeypatch):
    import hive.repos

    monkeypatch.setattr(
        hive.repos,
        "find_exact",
        lambda repo_id: {"id": "graeae-hive", "display_name": "GRAEAE Hive", "aliases": ["hive"]},
    )
    job = _dirty_job(result={"worker_error": "no_workspace_for_repo:hive"}, repo="hive")
    decision = dp.classify_decline_reason("no_workspace_for_repo:hive", job)
    assert decision.action == "resubmit"
    fields = dp.resubmit_fields_for(job, decision)

    assert fields["repo"] == "graeae-hive", "the canonical catalog id is patched in"
    for key in _stale_fields(job):
        assert key in fields, f"{key!r} must be dropped on the fresh job"
        assert fields[key] is None, f"{key!r} must be dropped, not copied"
    assert "kind" not in fields
    assert "description" not in fields
    assert "max_retries" not in fields
    assert "created_at" not in fields
    assert "ended_at" not in fields


def test_falsy_stale_fields_are_dropped_too():
    """A dead row whose stale fields are falsy (retry_count=0, empty result
    dict, empty failure_reason) still gets every present drop field — the
    sanitizer checks presence, not truthiness."""
    decision = dp.classify_decline_reason("invalid_head_branch", {})
    assert decision.action == "resubmit"
    fields = dp.resubmit_fields_for(
        {"retry_count": 0, "review_state": {}, "failure_reason": "", "worker_error": ""},
        decision,
    )
    assert fields["retry_count"] is None, "retry_count=0 is still the dead row's state"
    assert fields["review_state"] is None
    assert fields["failure_reason"] is None
    assert fields["worker_error"] is None
    # Absent keys are not invented.
    assert "status" not in fields
    assert "claimed_by" not in fields


# ── non-resubmit decisions must not carry sanitizer output ──────────────────


def test_needs_review_decision_has_no_resubmit_fields(monkeypatch):
    import hive.repos

    monkeypatch.setattr(hive.repos, "find_exact", lambda repo_id: None)
    decision = dp.classify_decline_reason("no_workspace_for_repo:zzz-nope", {})
    assert decision.action == "needs_review"
    assert dp.resubmit_fields_for({}, decision) == {}


def test_routing_signal_decision_has_no_resubmit_fields():
    decision = dp.classify_decline_reason("released_by_host", {})
    assert decision.action == "no_action"
    assert dp.resubmit_fields_for({}, decision) == {}


# ── the executor applies it (2026-11-11 wiring) ──────────────────────────────
# The cp triage loop runs doctor.process_triage_job live, which reaches
# _handle_decline_job. Before the wiring the sanitizer above had no caller:
# the executor copied the dead row\x27s scalars (claimed_by, retry_count,
# failure_reason ...) into the fresh JobCreate, so a resubmit started with
# the dead row\x27s retry count and claim identity.


def _posted(monkeypatch, job):
    import hive.workers.doctor as doctor

    sent = []
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "_signature_resubmits", lambda *_a: [])
    monkeypatch.setattr(doctor, "_record_signature_resubmit", lambda *_a: None)

    def fake_http(method, path, body=None, timeout=15.0):
        sent.append((method, path, dict(body or {})))
        return 201, {"id": "fresh-1"}

    monkeypatch.setattr(doctor, "_http", fake_http)
    out = doctor._handle_decline_job(job, "fix:hive-one")
    posts = [s for s in sent if s[0] == "POST" and s[1] == "/v1/jobs"]
    return out, posts


def test_the_invalid_head_resubmit_posts_a_clean_body(monkeypatch):
    job = _dirty_job(result={"worker_error": "invalid_head_branch"})
    out, posts = _posted(monkeypatch, job)
    assert "resubmitted" in out["stdout"]
    assert len(posts) == 1
    body = posts[0][2]
    for key in dp.RESUBMIT_DROP_FIELDS + dp.RESUBMIT_OMIT_FIELDS:
        assert key not in body, key
    assert body["head_branch"] == dp.sanitize_head_branch("fix:hive-one", "fix/weird/name")
    # the work fields and the submitter\x27s retry policy are kept
    assert body["description"] == "do the work" and body["max_retries"] == 3 and body["repo"] == "graeae-hive"
    assert None not in body.values()


def test_the_canonical_repo_resubmit_drops_the_workspace_and_the_stale_state(monkeypatch):
    from unittest import mock

    job = _dirty_job(result={"worker_error": "no_workspace_for_repo:hive"}, repo="hive")
    with mock.patch("hive.repos.find_exact", return_value={"id": "graeae-hive"}):
        out, posts = _posted(monkeypatch, job)
    assert len(posts) == 1, out
    body = posts[0][2]
    assert body["repo"] == "graeae-hive"
    for key in dp.RESUBMIT_DROP_FIELDS:
        assert key not in body, key
