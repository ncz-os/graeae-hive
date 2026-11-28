"""The lane-B guard judges the HEAD branch, never the row's base (live 2026-11-02).

The doctor skipped every row of project ``amd64-kernel-t2`` as ``lane_b_owned``
(4 rows: ``hv/ak-sidebyside-amd64-refind-addonly``, ``hv/k74-amd64-port``,
``hv/kb-amd64-73``, ...) although none of them is lane B. Those jobs' HEAD
branches are ``hv/...``; what made them look like lane B was their BASE branch,
``feat/amd64-7.3.1-r295-20261101`` -- the operator's branch family, but here just
the integration base the rows started from.

The rule (from the guard's own comments and ``docs/REVIEW_QUEUE.md``: "rows in
project ``riskyeats``, on the ``test/`` ... ``feat/`` branch families ..."):

* lane B is a row the operator OWNS: project/repo ``riskyeats``, a lane-B job id
  or lane-B parent (the two owner-wait chains), or a HEAD branch in a lane-B
  branch family;
* a branch family says which branch a row is ON: the base branch a row DIVERGED
  FROM is not where the row's work lives, so ``base_branch`` is never a lane-B
  signal -- judging it made ordinary ``hv/...`` work onto a ``feat/...`` base
  invisible to the doctor;
* every other field of the row (``result.base_branch``, ``result.head_branch``,
  any other branch-ish key) is not a lane-B signal either: only the head.

These tests are hermetic: rows are dicts and the remediation predicates are
pure, so no bus, store or network is touched.
"""

import pytest

from hive.workers import doctor, doctor_decline_paths
from hive.workers import doctor_remediation as dr
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

#: A live-shaped amd64-kernel-t2 row: ordinary ``hv/`` head onto a ``feat/``
#: base. It is NOT lane B -- the base is where it diverged, not what it is.
AMD64_ROW = {
    "id": "01a1a1b2-0000-7000-8000-00000000a004",
    "kind": "build:amd64-kernel-t2",
    "status": "needs-review",
    "repo": "graeae-hive",
    "project": "amd64-kernel-t2",
    "head_branch": "hv/ak-sidebyside-amd64-refind-addonly",
    "base_branch": "feat/amd64-7.3.1-r295-20261101",
    "result": {
        "head_branch": "hv/ak-sidebyside-amd64-refind-addonly",
        "base_branch": "feat/amd64-7.3.1-r295-20261101",
        "head_sha": "a" * 40,
    },
}

LANE_B_PREFIXES = ("test/", "refactor/", "fix/", "docs/", "perf/", "ops/", "feat/")


def test_a_non_lane_b_row_onto_a_feat_base_is_not_lane_b():
    """The live bug: an ``hv/`` head onto a ``feat/`` base is ordinary work."""
    assert dr.is_lane_b_owned(AMD64_ROW) is False
    assert doctor_decline_paths.lane_b_row(AMD64_ROW) is False
    assert doctor.lane_b_row(AMD64_ROW) is False
    assert doctor.review_followup_protected(AMD64_ROW) is False
    assert doctor_decline_paths.never_reviewed_row(AMD64_ROW) == ""


@pytest.mark.parametrize("base", ["feat/x", "fix/x", "test/x", "docs/x", "perf/x", "ops/x", "refactor/x"])
def test_no_base_branch_prefix_makes_a_row_lane_b(base):
    """Every lane-B family, on the BASE branch, is still not lane B."""
    row = {**AMD64_ROW, "base_branch": base}
    assert dr.is_lane_b_owned(row) is False
    assert doctor_decline_paths.lane_b_row(row) is False


@pytest.mark.parametrize("branch", LANE_B_PREFIXES)
def test_a_lane_b_head_branch_is_still_lane_b(branch):
    """The protection stays: a HEAD on a lane-B family is lane B."""
    for project in ("amd64-kernel-t2", "riskyeats", ""):
        row = {**AMD64_ROW, "head_branch": f"{branch}thing", "project": project}
        assert dr.is_lane_b_owned(row) is True
        assert doctor_decline_paths.lane_b_row(row) is True


@pytest.mark.parametrize("project", ["riskyeats", "RiskyEats"])
def test_project_riskyeats_is_still_lane_b(project):
    """The protection stays: project ``riskyeats`` is lane B however it is spelled."""
    row = {**AMD64_ROW, "project": project, "head_branch": "hv/work"}
    assert dr.is_lane_b_owned(row) is True
    assert doctor_decline_paths.lane_b_row(row) is True


def test_a_riskyeats_head_branch_is_lane_b_even_over_a_hv_base():
    """A lane-B HEAD on project ``riskyeats`` is lane B (both signals agree)."""
    row = {**AMD64_ROW, "project": "riskyeats", "head_branch": "feat/amd64"}
    assert dr.is_lane_b_owned(row) is True
    assert doctor_decline_paths.lane_b_row(row) is True


def test_no_other_branch_field_is_a_lane_b_signal():
    """Only the HEAD is judged: a ``result`` payload cannot smuggle lane B in.

    A base branch echoed into the row's result (or any other branch-ish key) is
    not where the row's work lives; judging it skipped the live amd64 rows.
    """
    row = {
        "id": "01a1a1b2-0000-7000-8000-00000000b001",
        "kind": "build:amd64-kernel-t2",
        "status": "failed",
        "repo": "graeae-hive",
        "project": "amd64-kernel-t2",
        "head_branch": "hv/k74-amd64-port",
        "base_branch": "deploy/integrate-20261017",
        "branch": "feat/smuggled",
        "result": {
            "head_branch": "hv/k74-amd64-port",
            "base_branch": "feat/amd64-7.3.1-r295-20261101",
            "target_branch": "fix/smuggled",
        },
    }
    assert dr.is_lane_b_owned(row) is False
    assert doctor_decline_paths.lane_b_row(row) is False


def test_the_remediation_does_not_skip_the_amd64_row_as_lane_b_owned(monkeypatch):
    """The live symptom: the sweep called these rows ``lane_b_owned`` and left.

    A ``host_pinned`` row passes the rest of the guard, so the only thing that
    can stop it before the field patch is the lane-B predicate.
    """
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)
    state = DurableStateStore(MemoryBackend(), refresh_secs=0.0)
    row = {**AMD64_ROW, "status": "failed", "eligible_hosts": ["cerberus"]}
    outcome = dr.remediate_one(
        row,
        state=state,
        apply_fields=lambda *a, **k: True,
        reclassify=lambda *a, **k: True,
        escalate=lambda *a, **k: None,
        default_branch=lambda _j: "deploy/integrate-20261017",
        branch_exists=lambda _b: True,
        roster=[],
        now=600.0,
        dry_run=True,
    )
    assert outcome.reason != "lane_b_owned"


def test_the_doctor_still_treats_the_riskyeats_guard_as_protection():
    """The protection the doctor relies on is unchanged for real lane-B rows."""
    assert doctor.review_followup_protected({"project": "riskyeats", "head_branch": "hv/x"}) is True
    assert doctor.review_followup_protected({"project": "amd64-kernel-t2", "head_branch": "hv/x"}) is False


# ── The two review findings (round 2), pinned so they cannot come back ──────


@pytest.mark.parametrize(
    "result",
    [None, {"head_branch": "hv/work"}, '{"head_branch": "hv/work"}', "not-json"],
)
def test_the_remediation_predicate_runs_without_a_name_error(result):
    """Finding: ``is_lane_b_owned`` referenced an undefined ``result_dict``.

    Every row shape must be answerable, including a TEXT ``result`` (which is
    what ``result_dict`` exists to decode). A ``NameError`` here would break
    the sweep for every row; assert on the answer, which forces the call."""
    row = {"id": "01a1a1b2-0000-7000-8000-00000000c001", "project": "amd64-kernel-t2", "head_branch": "hv/work"}
    if result is not None:
        row["result"] = result
    assert dr.is_lane_b_owned(row) is False


def test_the_two_lane_b_predicates_are_one_definition():
    """Finding: the two guards could disagree. They are now the same code.

    ``doctor_remediation.is_lane_b_owned`` is the remediation sweep's spelling
    of ``doctor_decline_paths.lane_b_row``; the doctor's follow-up and the bus
    dispatch use the latter. If they ever diverge, the bus touches a row the
    sweep refuses (or the reverse)."""
    rows = [
        AMD64_ROW,
        {**AMD64_ROW, "head_branch": "feat/x"},
        {**AMD64_ROW, "base_branch": "feat/x"},
        {**AMD64_ROW, "project": "riskyeats"},
        {**AMD64_ROW, "repo": "somewhere/riskyeats"},
        {**AMD64_ROW, "id": "01a18ab8-0a4f-2222"},
        {**AMD64_ROW, "result": {"head_branch": "fix/x"}},
        None,
    ]
    for row in rows:
        assert dr.is_lane_b_owned(row) == doctor_decline_paths.lane_b_row(row), row


def test_the_remediation_also_refuses_a_lane_b_parent_chain():
    """The one deliberate difference: the sweep also reads ``parent_job_id``.

    A review path is handed the row itself, so the head-branch predicate does
    not need the parent. The remediation sweep does: a child of an owner-wait
    chain is the operator's too, and it must still be refused as lane B."""
    child = {**AMD64_ROW, "parent_job_id": "01a18a8d-9ffa-3333"}
    assert dr.is_lane_b_owned(child) is True
    assert doctor_decline_paths.lane_b_row(child) is False


def test_the_guard_reads_the_head_branch_and_never_the_base_branch():
    """Finding: ``lane_b_row`` still checked ``base_branch``.

    A branch family on the BASE alone must never make a row lane B; only the
    head can. Both entry points are asserted, so a future edit to either is
    caught."""
    for prefix in LANE_B_PREFIXES:
        row = {**AMD64_ROW, "head_branch": "hv/work", "base_branch": f"{prefix}base"}
        assert doctor_decline_paths.lane_b_row(row) is False, prefix
        assert dr.is_lane_b_owned(row) is False, prefix


# ── The review finding (round 3): the row's OWN chain id ────────────────────


@pytest.mark.parametrize("jid", ["01a18ab8-0a4f-7c11-9d22-3e4f5a6b7c8d", "01a18a8d-9ffa-7b22-8c33-4d5e6f7a8b9c"])
def test_the_remediation_refuses_a_row_whose_own_id_is_in_a_lane_b_chain(jid):
    """Finding: the ``id`` check was dropped and only the parent was tested.

    The delegation kept it (``lane_b_row`` tests the row's own id first), so an
    ordinary-looking amd64 row that happens to carry a chain id is still the
    operator's and must be refused by the sweep. Both chain prefixes."""
    row = {"id": jid, "project": "amd64-kernel-t2", "head_branch": "hv/ordinary", "base_branch": "main"}
    assert dr.is_lane_b_owned(row) is True
    assert doctor_decline_paths.lane_b_row(row) is True


@pytest.mark.parametrize("jid", ["01a18ab8-0a4f-7c11", "01A18AB8-0A4F-7C11", "01a18a8d-9ffa-x"])
def test_a_chain_id_is_recognised_whatever_its_case(jid):
    """A job id is case-insensitive: the uppercase spelling is the same chain."""
    row = {"id": jid, "project": "amd64-kernel-t2", "head_branch": "hv/ordinary"}
    assert dr.is_lane_b_owned(row) is True
    assert doctor_decline_paths.lane_b_row(row) is True


@pytest.mark.parametrize("parent", ["01a18ab8-0a4f-parent", "01A18AB8-0A4F-PARENT", "01a18a8d-9ffa-p"])
def test_a_lane_b_parent_chain_is_recognised_whatever_its_case(parent):
    """The parent chain is the sweep's own check, and it lowercases like the rest."""
    row = {**AMD64_ROW, "parent_job_id": parent}
    assert dr.is_lane_b_owned(row) is True


def test_a_row_id_that_merely_mentions_a_chain_is_not_lane_b():
    """A prefix match, not a substring one: the chain id must START the id."""
    row = {**AMD64_ROW, "id": "ffffffff-01a18ab8-0a4f", "parent_job_id": "ffffffff-01a18a8d-9ffa"}
    assert dr.is_lane_b_owned(row) is False
    assert doctor_decline_paths.lane_b_row(row) is False


def test_the_sweep_refuses_a_chain_id_even_if_lane_b_row_stopped_checking_it(monkeypatch):
    """The delegation must not be the ONLY thing protecting the row's own id.

    Today ``lane_b_row`` refuses a chain id, so ``is_lane_b_owned`` inherits it.
    But that is a contract held in another module: an edit there (or a caller
    that swaps the predicate) would silently un-protect every chain-owned row
    the sweep acts on. Pin the sweep's own guarantee by neutering the delegate
    and asserting the id is still refused -- this is the defect the review
    described, and it must be impossible whether or not the delegate cooperates.
    """
    job = {"id": "01a18ab8-0a4f-7c11-9d22-3e4f5a6b7c8d", "project": "amd64-kernel-t2", "head_branch": "hv/x"}
    assert dr.is_lane_b_owned(job) is True
    monkeypatch.setattr(doctor_decline_paths, "lane_b_row", lambda _job: False)
    assert dr.is_lane_b_owned(job) is True, "the sweep no longer refuses a chain id on its own"
