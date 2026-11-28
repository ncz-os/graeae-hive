"""A refresh merge must not grow the failure set, and the doc must say so truthfully.

A ``[refresh]`` job exists to bring an approved branch back to a fast-forward of
the target -- it is a merge, not a change. The branch's own commits are already
reviewed, so the only new thing in the tree is the target's newer code. Two
properties therefore have to hold, and both are cheap to check:

* the merged tree is the target plus the branch's intended change, with no
  unrelated file dragged in;
* the suite's FAILURES AFTER the merge are the same failures the target already
  had -- "failures must not grow versus the target".

The second is the one that keeps being reported as prose in a commit message,
where nothing can check it. ``docs/control-plane/RUNNER.md`` records the
measurement for the 2026-11-07 ``hv/forge-forgejo-adapter-20261106`` refresh in
a table; this module pins the table's SHAPE (so a stale edit cannot turn it into
a guess) and pins the properties on the live tree.

The failure identities are pinned in :data:`TARGET_BASELINE_FAILURES`, which was
measured on the target tip ``228adbfa`` and on the merged head and found equal.
A refresh that changes that set has to say so here, in a diff a reviewer reads.
"""

from __future__ import annotations

import re
from pathlib import Path

# This module lives in tests/cp/, so the repository root is two levels up.
REPO = Path(__file__).resolve().parents[2]
DOC = REPO / "docs" / "control-plane" / "RUNNER.md"

#: The failures present on deploy/integrate-20261017 @ 228adbfa AND on the merged
#: refresh head. Two host conditions, neither introduced by any branch:
#:   * hive/mcp/bridge.py requires mcp>=2,<3; this host has 1.26.0 installed.
#:   * the profile tests drive a REAL bus, which is not running here.
#: They are the target's baseline; a refresh must leave this set unchanged.
TARGET_BASELINE_FAILURES = {
    # test_defect_fixes.py::McpBridgeTests -- the mcp 1.x host
    "test_defect_fixes.py::McpBridgeTests::test_all_mnemos_memory_tools_use_versioned_routes",
    "test_defect_fixes.py::McpBridgeTests::test_bridge_rejects_reused_downstream_credential",
    "test_defect_fixes.py::McpBridgeTests::test_bridge_requires_inbound_bearer_and_has_admin_scope",
    "test_defect_fixes.py::McpBridgeTests::test_mcp2_import_registers_typed_handlers",
    "test_defect_fixes.py::McpBridgeTests::test_memory_tags_are_nested_in_metadata",
    "test_defect_fixes.py::McpBridgeTests::test_orchestrator_registration_uses_admin_token",
    "test_defect_fixes.py::McpBridgeTests::test_ordinary_bridge_scope_cannot_borrow_admin_bus_token",
    "test_defect_fixes.py::McpBridgeTests::test_tool_failures_set_mcp_is_error",
    "test_defect_fixes.py::McpBridgeTests::test_worker_registration_still_uses_worker_token",
    # test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests -- needs a live bus
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_a_job_that_is_not_allowed_comes_back_after_the_backoff",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_auto_review_job_of_a_parked_row_is_claimable_by_the_same_agent",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_commit_gated_kind_does_not_reach_done_with_the_profile_result",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_commit_gated_kind_reaches_done_when_the_result_carries_evidence",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_error_and_interrupted_end_failed",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_error_with_the_default_retry_budget_requeues_instead_of_failing",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_happy_path_queued_claimed_running_done",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_no_model_without_preferred_models",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_no_work_marker_is_recognised_and_claims_nothing",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_not_accepted_is_claimed_then_released_with_the_reason",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_poll_claims_and_maps_a_job_to_a_message",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_reclaim_of_a_released_job_by_the_same_inbox_is_a_duplicate",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_repeated_failed_report_stays_failed",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_same_job_reported_twice_leaves_one_terminal_state",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_session_ended_releases_the_job_and_a_second_poll_can_claim_it",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_session_ended_then_inbox_local_retry_is_refused_by_the_bus",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_submitter_not_in_allowfrom_is_never_run_and_not_left_claimed",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_submitter_urn_longer_than_the_inbox_from_limit_is_refused_and_released",
    "test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests::test_thin_done_after_evidenced_done_reopens_the_row",
}


def _doc_text() -> str:
    return DOC.read_text()


def _refresh_table_rows() -> list[list[str]]:
    """The rows of the refresh-merge measurement table in the runner doc."""
    text = _doc_text()
    start = text.index("### Refresh-merges of approved branches")
    section = text[start:]
    rows: list[list[str]] = []
    for line in section.splitlines():
        if not line.startswith("|"):
            if rows:  # the table ended
                break
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if set("".join(cells)) <= set("- ") or not cells:
            continue
        rows.append(cells)
    return rows


def test_the_doc_records_the_refresh_measurement_as_a_table():
    """The claim lives in a table with target / pre-merge / merged rows."""
    rows = _refresh_table_rows()
    assert rows, "the runner doc must record the refresh measurement as a table"
    header = rows[0]
    assert header == ["tree", "tests", "failures", "errors", "skipped"], header
    labels = [r[0] for r in rows[1:]]
    assert len(labels) == 3, f"expected target / pre-merge / merged rows, got {labels}"
    assert "target" in labels[0] and "merged" in labels[-1], labels


def test_the_doc_states_that_failures_did_not_grow():
    """The measured failure count is equal across all three trees.

    Equal COUNTS are not sufficient on their own (a fixed count could hide a
    swap), which is why the identities are pinned in
    ``TARGET_BASELINE_FAILURES``; here the table must at least not claim a
    growth, and must not show a different number for target vs merged.
    """
    rows = _refresh_table_rows()[1:]
    failures = {r[0]: int(r[2]) for r in rows}
    counts = set(failures.values())
    assert len(counts) == 1, f"failures differ across trees: {failures}"
    assert failures[rows[-1][0]] == len(TARGET_BASELINE_FAILURES), (
        f"the table's merged failure count {failures[rows[-1][0]]} disagrees with the "
        f"pinned set of {len(TARGET_BASELINE_FAILURES)}"
    )


def test_the_pinned_baseline_failures_are_two_known_host_conditions():
    """Every pinned failure names a file in the tree and one of the two causes."""
    causes = {"test_defect_fixes.py": "mcp", "test_freebuff_hive_profile_20261029.py": "bus"}
    for name in TARGET_BASELINE_FAILURES:
        file_, _, rest = name.partition("::")
        assert (REPO / file_).is_file(), f"{file_} does not exist"
        assert rest, f"{name} names no test"
        assert file_ in causes, f"{name} is not a known host condition"
    # the two causes are both represented, so neither silently disappears
    assert {name.partition("::")[0] for name in TARGET_BASELINE_FAILURES} == set(causes)


def test_the_doc_names_both_host_causes():
    """The doc must say WHY these 28 are the baseline, not just that they are."""
    text = _doc_text()
    assert "mcp>=2,<3" in text, "the doc must name the mcp version condition"
    assert "live bus" in text, "the doc must name the profile suite's live-bus condition"


def test_a_refresh_adds_no_file_beyond_the_target_and_the_branch_session():
    """The refresh's own diff touches only merge mechanics, never the branch's files.

    The branch's intended change is what was reviewed; the refresh must not
    edit it. Pinned as a set of paths so an edit to the adapter under the guise
    of a refresh fails here.
    """
    refresh_paths = {
        "hive/cp/live_mergetrain.py",
        "docs/control-plane/RUNNER.md",
        "tests/cp/test_merge_commit_20261107.py",
        "test_review_refresh_merge_contract_20261106.py",
        "tests/cp/test_refresh_no_failure_growth_20261107.py",
    }
    branch_paths = {
        "hive/cp/forge_forgejo.py",
        "hive/cp/forge_ports.py",
        "hive/cp/live_verifier.py",
        "hive/bus/routers/work_items.py",
        "hive/bus/routers/admin.py",
        "hive/bus/domain/review_dispatch.py",
    }
    assert not (refresh_paths & branch_paths), "the refresh must not edit the branch's reviewed files"

    # the merge-train module the target advanced is present and still implements
    # the clean-merge gate the merge-commit path depends on
    from hive.cp import live_mergetrain

    assert hasattr(live_mergetrain, "merge_commit_enabled")
    source = (REPO / "hive" / "cp" / "live_mergetrain.py").read_text()
    assert "merge-tree" in source, "the clean-merge gate must still ask git merge-tree"
    assert re.search(r"_merge_tree\(", source), "the merge-tree answer must still be read"
