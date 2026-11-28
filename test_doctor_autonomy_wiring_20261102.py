"""The doctor wires the autonomy halves into its remediation sweep (2026-11-02).

* the obsolete-delivery settle and the closure run inside ``run_remediation_sweep``;
* the merged-row settle asks for a repo default ONLY when the row names no base
  (live: one "repo catalog lookup failed" warning per row per sweep on a host
  with no catalog file), and that default is the configured integration target
  before the catalog;
* the strong-review submit uses its own idempotency family;
* the closure writes only to needs-review rows.
"""

from __future__ import annotations

import pytest

from hive.workers import doctor
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend


def build_row(**over):
    row = {
        "id": "01a19897-5b18-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "project": "mnemos",
        "repo": "mnemos",
        "head_branch": "hv/mn-f2-missing-rows-20261031",
        "base_branch": "master",
        "result": {"head_sha": "a" * 40, "commits": [{"sha": "a" * 40}]},
    }
    row.update(over)
    return row


@pytest.fixture
def wired(monkeypatch):
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "STATE", DurableStateStore(MemoryBackend(), refresh_secs=0))
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *_a, **_k: None)
    monkeypatch.setattr(doctor, "_review_route_health", lambda: lambda _r: True)
    monkeypatch.setattr(doctor, "fetch_remediable_rows", lambda **_k: [build_row()])
    monkeypatch.setattr(doctor.review_queue, "load_roster", lambda: [{"id": "m", "model_id": "m"}])
    monkeypatch.setattr(doctor, "merged_mirror_probe", lambda: lambda row, base: None)
    monkeypatch.setattr(doctor, "obsolete_mirror_probe", lambda: lambda row, head: None)
    monkeypatch.setattr(doctor, "run_continuation_sweep", lambda *a, **k: {})
    return monkeypatch


def test_the_sweep_runs_the_obsolete_settle_and_the_closure(wired):
    seen = {}

    def closure(**kw):
        seen["closure"] = kw
        return {"stats_line": "x"}

    wired.setattr(doctor, "run_closure_sweep", closure)
    summary = doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert summary["obsolete_settle"]["enabled"] is True
    assert "verdicts" in summary["obsolete_settle"]
    assert summary["closure"] == {"stats_line": "x"}
    assert seen["closure"]["obsolete"] == summary["obsolete_settle"]["verdicts"]


def test_the_closure_failure_never_costs_the_other_halves(wired):
    def boom(**_kw):
        raise RuntimeError("bus down")

    wired.setattr(doctor, "run_closure_sweep", boom)
    summary = doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert summary["closure"]["errors"] == 1 and "merged_settle" in summary


def test_a_row_with_a_base_never_asks_for_the_repo_default(wired):
    asked = []
    wired.setattr(doctor, "run_closure_sweep", lambda **_k: {})
    real = dr.settle_merged_sweep

    def spy(rows, **kw):
        kw["default_branch"] = lambda row: asked.append(row["id"]) or None
        kw["mirror_probe"] = lambda row, base: None
        return real(rows, **kw)

    wired.setattr(dr, "settle_merged_sweep", spy)
    doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert asked == []


def test_the_settle_default_is_the_integration_target_before_the_catalog(monkeypatch):
    def boom(*_a, **_k):
        raise AssertionError("the catalog must not be asked for a configured repo")

    monkeypatch.setattr("hive.repos.get_repo", boom)
    assert doctor._row_settle_default(build_row(base_branch=None)) == "master"
    assert doctor._row_settle_default(build_row(repo="cix-installer", project="cix-installer")) == (
        "release/preview4-20261025"
    )


def test_the_settle_default_falls_back_to_the_catalog_for_an_unknown_repo(monkeypatch):
    monkeypatch.setattr("hive.repos.get_repo", lambda *_a, **_k: {"id": "x", "default_branch": "trunk"})
    assert doctor._row_settle_default(build_row(repo="x", project="x")) == "trunk"


def test_the_strong_review_submit_has_its_own_idempotency_family(monkeypatch):
    specs = []
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda _j: "")
    monkeypatch.setattr(doctor, "submit_job_spec", lambda spec: specs.append(spec) or (201, {"id": "01a1-new"}))
    row = build_row(claimed_model="deepseek-flash")
    jid = doctor._closure_submit(row, {"id": "muse-spark-1.3", "model_id": "muse-spark-1.3", "family": "meta"}, 2)
    assert jid == "01a1-new"
    assert specs[0]["idempotency_key"].startswith(f"strong-review:{row['id']}:2:")
    assert specs[0]["preferred_models"] == ["muse-spark-1.3"]
    assert specs[0]["parent_job_id"] == row["id"] and specs[0]["kind"].startswith("review:")


@pytest.mark.parametrize("status", ["failed", "dead-letter", "cancelled", "done"])
def test_the_closure_never_patches_a_row_that_is_not_needs_review(monkeypatch, status):
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: pytest.fail("no write"))
    assert doctor._patch_row_result(build_row(status=status), {"doctor_next": {}}) is False


def test_the_closure_patch_merges_into_the_current_result(monkeypatch):
    calls = []
    row = build_row(claimed_by="urn:w")
    current = {**row, "result": {**row["result"], "worker_note": "kept"}}
    monkeypatch.setattr(doctor, "_chain_job", lambda _j: current)
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: calls.append(a) or (200, {}))
    assert doctor._patch_row_result(row, {"doctor_next": {"reason": "r"}})
    method, path, body = calls[0]
    assert method == "PATCH" and path.endswith(row["id"])
    assert body["status"] == "needs-review" and body["claimed_by"] == "urn:w"
    assert body["result"]["head_sha"] == "a" * 40 and body["result"]["doctor_next"] == {"reason": "r"}
    assert body["result"]["worker_note"] == "kept"  # built from the CURRENT row


@pytest.mark.parametrize(
    "change",
    [
        {"result": {"head_sha": "b" * 40, "commits": [{"sha": "b" * 40}]}},
        {"result": {"head_sha": "a" * 40, "commits": [{"sha": "a" * 40}], "review_state": {"state": "x"}}},
        {"status": "queued"},
        {"base_branch": "other"},
    ],
)
def test_the_closure_never_overwrites_a_row_that_changed_since_the_listing(monkeypatch, change):
    """Round-5 review: the PATCH replaces the whole result, so a stale write would lose a newer review."""
    row = build_row()
    current = {**row, **change}
    monkeypatch.setattr(doctor, "_chain_job", lambda _j: current)
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: pytest.fail("no write on a changed row"))
    assert doctor._patch_row_result(row, {"doctor_next": {"reason": "r"}}) is False


def test_an_unreadable_re_read_writes_nothing(monkeypatch):
    def boom(_j):
        raise RuntimeError("bus down")

    monkeypatch.setattr(doctor, "_chain_job", boom)
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: pytest.fail("no write"))
    assert doctor._patch_row_result(build_row(), {"doctor_next": {}}) is False


def test_the_closure_listing_reports_the_bus_total(monkeypatch):
    def http(method, path, *a, **k):
        status = path.split("status=", 1)[1].split("&", 1)[0]
        return 200, {"jobs": [build_row(status=status)], "total": 700}

    monkeypatch.setattr(doctor, "_http", http)
    rows, total = doctor.fetch_triage_rows()
    assert len(rows) == 2 and total == 1400


def test_the_continuation_pass_reads_a_fresh_listing(wired):
    """Round-6 review: never continue a row the settle halves just cancelled."""
    listings = []

    def fetch(**_k):
        listings.append(len(listings))
        return [build_row()] if len(listings) == 1 else []

    seen = {}
    wired.setattr(doctor, "fetch_remediable_rows", fetch)
    wired.setattr(doctor, "run_closure_sweep", lambda **_k: {})
    wired.setattr(doctor, "run_continuation_sweep", lambda rows, **_k: seen.setdefault("rows", rows) and {} or {})
    doctor.run_remediation_sweep(dry_run=False, now=1000.0)
    assert seen["rows"] == []  # the last listing, not the first
    assert len(listings) >= 2


def test_a_truncated_child_listing_is_never_treated_as_complete(monkeypatch):
    """Round-6 review: a pending review outside the page must not read as missing."""
    monkeypatch.setattr(doctor, "_http", lambda *a, **k: (200, {"jobs": [{"id": "c1"}], "total": 2000}))
    with pytest.raises(RuntimeError, match="truncated"):
        doctor._needs_review_child_jobs(build_row())
