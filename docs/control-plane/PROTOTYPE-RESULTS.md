## Deliverable 3 — Prototype and test results

46 of 46 pytest tests pass (`python -m pytest tests -v`, pytest 9.2.0, Python 3.11, 4.99 s). Three pure-Python modules, no I/O, drop into `hive/cp/` unchanged. Source is in Drive as `hive-arch-03-prototype-<module>.py` and `hive-arch-03-tests-<module>.py`.

| Module | What it proves | Tests |
|---|---|---|
| `placement.py` (16.3 KB) | capability match (arch, GPU/NPU, RAM, cores, class, hardware_id); deficit round-robin fairness with priority pre-emption; re-offer to a different host after failure; host quarantine 5m/15m/1h/4h after 2 host-fault failures, none for job-fault failures; model-route concurrency and rate-limit windows; temporary-host lifetime check; vanished-host requeue without attempt penalty; draining; exclusive jobs; legacy `eligible_hosts` honoured and explained when unsatisfiable; every non-placement carries a Reason | 18 passed |
| `merge_train.py` (15.2 KB) | discrete-event simulator of the legacy merge pass vs the proposed train on synthetic traces of logjams 1, 2, 3 and 5; measures merges, merges/hour, time-to-merge, silent-stuck rows, owner questions, sibling branches, redos, rebases, suite runs | 15 passed |
| `disposition.py` (14.3 KB) | 13 lifecycle states each with one owner loop and timeout; 28 triage classes; total function over >50,000 fact combinations; every row past its timeout gets an automatic action or a question to a named human (never a bare wait); ladders for empty delivery and fix-exhausted; never-automatic classes always ask; kernel/image merges need approval | 13 passed |

### Merge-train replay, 24-hour horizon (before = legacy pass, after = proposed train)

| Trace | Merged before → after | Merges/h | Mean time-to-merge (min) | Stuck silent | Stuck with named owner | Sibling branches | Redos | Base-suite runs | Suite runs |
|---|---|---|---|---|---|---|---|---|---|
| 1 target mismatch (13 rows) | 4 → 12 | 0.17 → 0.50 | 90 → 48 | 9 → 0 | 0 → 1 (fleet-ops unconfigured) | 0 → 0 | 0 | 4 → 4 | 8 → 12 |
| 2 serial slow train (40 rows) | 29 → 40 | 1.21 → 1.67 | 675 → 129 | 11 → 0 | 0 → 0 | 13 → 0 | 0 | 42 → 2 | 84 → 17 |
| 3 rework treadmill (20 rows) | 5 → 17 | 0.21 → 0.71 | 857 → 58 | 15 → 0 | 0 → 3 (high-severity at cap) | 22 → 0 | 0 | 27 → 1 | 54 → 11 |
| 5 stale base, target reset every 90 min (8 rows) | 1 → 8 | 0.04 → 0.33 | 62 → 75 | 7 → 0 | 0 → 0 | 0 | 16 → 0 | 1 → 3 | 2 → 7 |

Model assumptions (editable in `Params`): clone 2 min, full suite per repo 12–60 min, review wait 10 min, author run 45 min, rebase 3 min, batch size 4, max 2 review rounds, findings ≤ medium accepted at the cap, test-only suite fraction 0.25. The legacy model is calibrated so the busy lane yields 1.2 merges/h, in line with the measured ~2/h and 9 merges/day. Trace 5's legacy result is pathological by construction: a reset cadence shorter than one verification cycle makes every redo child stale again, which is the behaviour the operator observed on 8 rows.

### pytest output (tail)

```
tests/test_disposition.py::test_every_state_has_exactly_one_owner_and_timeout PASSED
tests/test_disposition.py::test_triage_vocabulary_has_28_states PASSED
tests/test_disposition.py::test_engine_is_total_over_the_fact_space PASSED
tests/test_disposition.py::test_every_stuck_row_ends_in_an_automatic_action_or_a_named_question PASSED
tests/test_disposition.py::test_empty_delivery_ladder_other_family_then_other_host_then_close PASSED
tests/test_disposition.py::test_fix_exhausted_replans_then_splits_then_asks_precisely PASSED
tests/test_disposition.py::test_never_automatic_classes_always_ask PASSED
tests/test_disposition.py::test_kernel_repo_merge_needs_approval_click PASSED
tests/test_disposition.py::test_target_mismatch_and_unconfigured_repo PASSED
tests/test_disposition.py::test_stale_base_rebases_unless_conflict PASSED
tests/test_disposition.py::test_review_convergence_rule PASSED
tests/test_disposition.py::test_verdict_only_descendant_carries_verdict_else_delta_review PASSED
tests/test_disposition.py::test_legacy_pin_is_relaxed_not_left_queued PASSED
tests/test_merge_train.py::test_throughput_improves_on_every_replayed_logjam[logjam1|2|3|5] PASSED (4)
tests/test_merge_train.py::test_nothing_is_stuck_silently_after[logjam1|2|3|5] PASSED (4)
tests/test_merge_train.py::test_logjam1_target_mismatch_rows_are_retargeted_and_unconfigured_repo_gets_a_question PASSED
tests/test_merge_train.py::test_logjam2_base_suite_cache_and_batching_cut_suite_runs PASSED
tests/test_merge_train.py::test_logjam2_doc_only_diff_skips_suite_entirely PASSED
tests/test_merge_train.py::test_logjam3_convergence_rule_bounds_rounds_and_creates_no_siblings PASSED
tests/test_merge_train.py::test_logjam5_rebase_replaces_redo_from_scratch PASSED
tests/test_merge_train.py::test_batch_keeps_conflicting_candidates_apart PASSED
tests/test_merge_train.py::test_legacy_matches_measured_order_of_magnitude PASSED
tests/test_placement.py::test_capability_match_rejects_wrong_arch_and_missing_gpu PASSED
tests/test_placement.py::test_places_arm_image_build_only_on_arm_host PASSED
tests/test_placement.py::test_unsatisfiable_requirement_has_a_reason_not_silence PASSED
tests/test_placement.py::test_reoffer_on_failure_goes_to_a_different_host PASSED
tests/test_placement.py::test_job_that_failed_everywhere_is_explained_not_stuck_silently PASSED
tests/test_placement.py::test_host_backoff_after_repeated_failures_then_recovers PASSED
tests/test_placement.py::test_fairness_round_robin_across_tenants PASSED
tests/test_placement.py::test_high_priority_can_preempt_fairness_pick PASSED
tests/test_placement.py::test_model_route_saturation_blocks_placement_and_is_explained PASSED
tests/test_placement.py::test_route_rate_limited_until_window_passes PASSED
tests/test_placement.py::test_temporary_host_not_offered_job_longer_than_its_lifetime PASSED
tests/test_placement.py::test_permanent_host_preferred_over_temporary_when_both_fit PASSED
tests/test_placement.py::test_removing_a_vanished_host_requeues_its_jobs_without_attempt_penalty PASSED
tests/test_placement.py::test_draining_host_receives_nothing PASSED
tests/test_placement.py::test_exclusive_job_waits_for_idle_host PASSED
tests/test_placement.py::test_legacy_eligible_hosts_pin_is_honoured_but_explained_when_unsatisfiable PASSED
tests/test_placement.py::test_job_fault_failure_does_not_quarantine_host PASSED
tests/test_placement.py::test_hardware_id_pins_to_specific_test_machine PASSED
============================== 46 passed in 4.99s ==============================
```

Code listings follow at the end of this doc as Code part 1 (placement), part 2 (merge train), part 3 (disposition) and part 4 (tests).
