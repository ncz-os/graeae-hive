# Tiered merge queue validation

Baseline: `origin/main` at `012469c04626795bc3688f7511c79304e12c7fed` (also the starting HEAD).
No working-repository commits or pushes, deployments, configuration changes, or external forge actions were performed. Real-Git tests used disposable local fixtures.

| Completed run | Total | Passed | Failed | Xfailed |
| --- | ---: | ---: | ---: | ---: |
| Main: all tests/cp | 6036 | 5848 | 188 | 0 |
| Changed tree: all tests/cp | 6073 | 5886 | 187 | 0 |
| New tiered regressions | 37 | 37 | 0 | 0 |
| Main: selected root tests | 133 | 127 | 5 | 1 |
| Changed tree: selected root tests | 133 | 127 | 5 | 1 |

Added CP failures: **0**. Removed CP failures: **1**. Added root failures: **0**. The baseline-only role-pool concurrency failure passed in the final run; no role-pool code was changed.
The full suite was run without exclusions on the changed tree. The baseline excluded only the new test file.
Tests used a test-only 1 ms selector polling wrapper, also passed to Python subprocesses: this sandbox blocks asyncio thread wakeup sockets. No application code was changed for that workaround. Local HTTP-server socket creation remained blocked and those tests were run and reported as failures.

Baseline CP failures: 187 socket-permission failures; the remaining failure is the role-pool concurrency assertion listed below.
All 17 `TestTargetSpelling` cases passed on the baseline, including the three cases cited in the brief.
The root test selection was `test_hive_persistence_base_characterisation_20261105.py`, `test_hive_verifier_characterisation_20261107.py`, and `test_review_refresh_merge_contract_20261106.py`. No root test was edited.
Ruff passes on all changed Python files; `git diff --check` passes.

## Defects and behavior

- Existing fast-forward landing already skipped merged-tree verification. Fixed the decider cap that could prevent that path; pending batch verdicts can also be consumed at the cap without submitting another child.
- Added exact-head, non-author review-floor and suite checks, real merge-base path-set disjointness, and deterministic batched candidates with serial bisection and per-member accounting.
- Renames include both paths. The new path-set command preserves significant filename whitespace instead of applying the legacy output strip.
- Durable revision CAS protects queue state; landing intent survives a crash between target CAS and decision recording. Recovery settles without relanding or requiring expired verification again.
- Post-checks require their own exact child verdict, coalesce and debounce, hold and ask on red or terminal missing evidence, and support default-off guarded revert commits.
- Protected targets retain the existing outright refusal before candidate creation. That guard was not weakened into permission to land after verification.

## Red-to-green evidence

Initial policy/path tests: 4 failed, 2 passed before implementation; all now pass. The first batch tests failed because the queue implementation was absent. A later feature run against baseline APIs recorded 11 failed, 14 errors, 3 passed.
`test_changed_path_output_preserves_significant_filename_whitespace`: 1 failed before the normalization fix; passes afterward.
`test_restart_after_target_cas_settles_without_relanding_or_reverification` (2 parameters) and `test_failed_post_merge_child_holds_and_asks_instead_of_waiting_forever`: 3 failed before the recovery fixes; all pass afterward.

## Files changed

- `hive/cp/live_mergetrain.py`
- `hive/cp/merge_queue.py`
- `hive/cp/live_verifier.py`
- `hive/cp/runner.py`
- `hive/persistence/base.py`
- `deploy/argonas/ncz-merge-port-shell`
- `tests/cp/test_tiered_merge_20261117.py`
- `docs/control-plane/TIERED-MERGE-QUEUE.md`
- `docs/control-plane/TIERED-MERGE-VALIDATION.md`

## Passing new test nodes

- `tests/cp/test_tiered_merge_20261117.py::test_batch_completes_every_open_member_with_batch_evidence`
- `tests/cp/test_tiered_merge_20261117.py::test_batch_enforces_aggregate_lane_cap`
- `tests/cp/test_tiered_merge_20261117.py::test_candidate_ancestry_must_be_proven_before_cas`
- `tests/cp/test_tiered_merge_20261117.py::test_cap_decider_allows_reading_pending_batch_verdict`
- `tests/cp/test_tiered_merge_20261117.py::test_cas_conflict_clears_batch_for_rebuild_next_tick`
- `tests/cp/test_tiered_merge_20261117.py::test_changed_path_output_preserves_significant_filename_whitespace`
- `tests/cp/test_tiered_merge_20261117.py::test_changed_paths_use_merge_base_and_both_real_diff_sets`
- `tests/cp/test_tiered_merge_20261117.py::test_conflicting_batch_member_is_skipped_and_not_charged`
- `tests/cp/test_tiered_merge_20261117.py::test_deterministic_candidate_bytes_ignore_clock_and_have_all_parents`
- `tests/cp/test_tiered_merge_20261117.py::test_disjoint_fast_path_lands_with_zero_children`
- `tests/cp/test_tiered_merge_20261117.py::test_failed_post_merge_child_holds_and_asks_instead_of_waiting_forever`
- `tests/cp/test_tiered_merge_20261117.py::test_fast_forward_does_not_create_verify_child_in_off_mode`
- `tests/cp/test_tiered_merge_20261117.py::test_fast_forward_is_not_blocked_by_exhausted_merged_verify_budget`
- `tests/cp/test_tiered_merge_20261117.py::test_hash_object_contract_rejects_arbitrary_types_and_options`
- `tests/cp/test_tiered_merge_20261117.py::test_mode_defaults_off_and_requires_exact_value`
- `tests/cp/test_tiered_merge_20261117.py::test_overlap_and_unknown_paths_never_fast_path`
- `tests/cp/test_tiered_merge_20261117.py::test_pending_batch_verdict_can_land_at_verification_cap`
- `tests/cp/test_tiered_merge_20261117.py::test_post_merge_autorevert_defaults_off_and_is_guarded`
- `tests/cp/test_tiered_merge_20261117.py::test_post_merge_check_coalesces_new_landings_until_open_child_finishes`
- `tests/cp/test_tiered_merge_20261117.py::test_post_merge_debounce_and_red_hold`
- `tests/cp/test_tiered_merge_20261117.py::test_post_merge_does_not_reuse_premerge_green_cache`
- `tests/cp/test_tiered_merge_20261117.py::test_post_merge_exact_child_green_completes_check`
- `tests/cp/test_tiered_merge_20261117.py::test_post_merge_red_emits_operator_ask_through_verifier_decider`
- `tests/cp/test_tiered_merge_20261117.py::test_protected_target_is_still_refused`
- `tests/cp/test_tiered_merge_20261117.py::test_real_changed_path_sets_and_deterministic_batch_restart`
- `tests/cp/test_tiered_merge_20261117.py::test_real_overlapping_paths_are_not_disjoint`
- `tests/cp/test_tiered_merge_20261117.py::test_red_batch_bisects_before_refreshing_member`
- `tests/cp/test_tiered_merge_20261117.py::test_rename_source_is_in_the_real_changed_path_set`
- `tests/cp/test_tiered_merge_20261117.py::test_repository_state_survives_new_client_and_rejects_stale_writer`
- `tests/cp/test_tiered_merge_20261117.py::test_restart_after_target_cas_settles_without_relanding_or_reverification[bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb]`
- `tests/cp/test_tiered_merge_20261117.py::test_restart_after_target_cas_settles_without_relanding_or_reverification[cccccccccccccccccccccccccccccccccccccccc]`
- `tests/cp/test_tiered_merge_20261117.py::test_secret_gate_checks_actual_candidate`
- `tests/cp/test_tiered_merge_20261117.py::test_strict_review_enforces_floor_and_non_author`
- `tests/cp/test_tiered_merge_20261117.py::test_strict_review_rejects_missing_and_stale_evidence`
- `tests/cp/test_tiered_merge_20261117.py::test_three_overlapping_jobs_verify_once_land_once_and_resume`
- `tests/cp/test_tiered_merge_20261117.py::test_unknown_member_cap_refuses_without_submission`
- `tests/cp/test_tiered_merge_20261117.py::test_verification_counter_charges_members_once_not_waiters`

## Existing root failure nodes (same before and after)

- `test_hive_persistence_base_characterisation_20261105.py::test_abstract_method_count_is_68`
- `test_hive_persistence_base_characterisation_20261105.py::test_abstract_method_set_is_exactly_the_pinned_surface`
- `test_hive_persistence_base_characterisation_20261105.py::test_the_instantiation_error_names_every_unimplemented_method_in_order`
- `test_review_refresh_merge_contract_20261106.py::test_the_auth_matrix_document_keeps_its_row_count`
- `test_review_refresh_merge_contract_20261106.py::test_the_characterisation_file_covers_every_public_verdict_function`

## Baseline CP failure nodes

- `tests/cp/test_alerts_renotify_20261107.py::test_the_runner_tick_runs_the_alert_step`
- `tests/cp/test_capacity_rework_r3_20261105.py::test_a_claimed_job_the_listing_omits_is_still_reoffered_after_a_host_loss`
- `tests/cp/test_capacity_rework_r3_20261105.py::test_a_failed_jobs_read_does_not_refresh_lifecycle_from_an_empty_list`
- `tests/cp/test_capacity_rework_r3_20261105.py::test_a_lane_b_excluded_row_is_never_placed_or_pooled`
- `tests/cp/test_capacity_rework_r3_20261105.py::test_a_pool_host_read_failure_is_not_filed_under_the_placer`
- `tests/cp/test_capacity_rework_r3_20261105.py::test_an_off_loop_writes_no_not_implemented_row`
- `tests/cp/test_capacity_rework_r3_20261105.py::test_an_on_loop_still_writes_its_hourly_row`
- `tests/cp/test_capacity_rework_r3_20261105.py::test_every_loop_the_tick_touches_is_dry_run`
- `tests/cp/test_capacity_rework_r3_20261105.py::test_the_caps_file_min_workers_is_a_floor_in_the_tick`
- `tests/cp/test_capacity_rework_r3_20261105.py::test_the_caps_file_overrides_bound_the_dry_run_capacity_target`
- `tests/cp/test_cp_delivered_noise_unproductive_20261105.py::test_the_tick_classifies_and_decides_both_shapes`
- `tests/cp/test_cp_replay_log_20261112.py::test_a_changed_decide_is_reported_and_fails_the_run`
- `tests/cp/test_cp_replay_log_20261112.py::test_a_dry_run_tick_replays_to_the_same_effects`
- `tests/cp/test_cp_replay_log_20261112.py::test_a_sweep_tick_replays_from_its_logged_inputs`
- `tests/cp/test_cp_replay_log_20261112.py::test_the_replay_is_offline`
- `tests/cp/test_cp_replay_log_20261112.py::test_the_source_store_is_never_written`
- `tests/cp/test_cp_row_facts_attempts_20261105.py::test_a_tick_sees_the_real_attempt_count`
- `tests/cp/test_daemon_fault_false_positive_20261105.py::test_a_claimed_row_is_never_a_daemon_fault`
- `tests/cp/test_daemon_fault_false_positive_20261105.py::test_a_proven_wedge_on_a_stuck_row_still_requeues_elsewhere`
- `tests/cp/test_daemon_fault_false_positive_20261105.py::test_a_queued_row_is_never_a_daemon_fault_even_with_the_wedge_text`
- `tests/cp/test_daemon_fault_false_positive_20261105.py::test_a_queued_row_with_no_result_text_is_never_requeued`
- `tests/cp/test_daemon_fault_false_positive_20261105.py::test_host_inference_alone_never_creates_the_class`
- `tests/cp/test_daemon_fault_false_positive_20261105.py::test_the_live_false_positives_are_never_requeued`
- `tests/cp/test_decision_log_20261110.py::test_the_tick_logs_the_effects_it_decided`
- `tests/cp/test_deploy_facts_20261105.py::test_incomplete_facts_still_heartbeat_the_deployer`
- `tests/cp/test_deploy_facts_20261105.py::test_the_tick_runs_the_deployer_decider_when_given_facts`
- `tests/cp/test_deployer_tick_20261112.py::test_a_lifecycle_row_alone_asks_for_nothing`
- `tests/cp/test_deployer_tick_20261112.py::test_a_restart_runs_once_over_three_ticks`
- `tests/cp/test_deployer_tick_20261112.py::test_a_restart_survives_a_deploy_skip[no-deployed-head]`
- `tests/cp/test_deployer_tick_20261112.py::test_a_restart_survives_a_deploy_skip[no-facts]`
- `tests/cp/test_deployer_tick_20261112.py::test_a_restart_survives_a_deploy_skip[tip-not-ahead]`
- `tests/cp/test_deployer_tick_20261112.py::test_a_tick_deploys_once_with_a_fake_executor`
- `tests/cp/test_deployer_tick_20261112.py::test_the_restart_is_off_by_default`
- `tests/cp/test_lane_b_fact_20261105.py::test_a_tick_refuses_a_row_whose_repo_is_unknown_but_whose_description_names_it`
- `tests/cp/test_live_exclude_repos_20261105.py::test_an_excluded_rows_decision_carries_the_reason_and_stays_dry_run`
- `tests/cp/test_live_exclude_repos_20261105.py::test_the_exclusion_survives_a_live_loop_mode`
- `tests/cp/test_live_exclude_repos_20261105.py::test_the_lane_b_fact_lands_on_the_lifecycle_row`
- `tests/cp/test_live_executor_20261105.py::test_a_blank_actor_urn_makes_no_bus_calls`
- `tests/cp/test_live_executor_20261105.py::test_a_budget_refusal_is_handed_to_the_dry_run_recorder`
- `tests/cp/test_live_executor_20261105.py::test_a_crash_inside_the_executor_does_not_abort_the_tick`
- `tests/cp/test_live_executor_20261105.py::test_a_dry_run_decision_does_not_start_the_cooldown`
- `tests/cp/test_live_executor_20261105.py::test_a_dry_run_observation_does_not_spend_the_budget`
- `tests/cp/test_live_executor_20261105.py::test_a_failed_call_is_recorded_not_executed_and_the_tick_continues`
- `tests/cp/test_live_executor_20261105.py::test_a_failed_call_spends_the_hours_budget`
- `tests/cp/test_live_executor_20261105.py::test_a_failed_call_starts_the_failure_cooldown`
- `tests/cp/test_live_executor_20261105.py::test_a_failure_while_recording_does_not_stop_the_tick`
- `tests/cp/test_live_executor_20261105.py::test_a_lane_b_repo_is_never_executed_live[calliope]`
- `tests/cp/test_live_executor_20261105.py::test_a_lane_b_repo_is_never_executed_live[etlantis]`
- `tests/cp/test_live_executor_20261105.py::test_a_lane_b_repo_is_never_executed_live[riskyeats]`
- `tests/cp/test_live_executor_20261105.py::test_a_lane_b_row_with_no_repo_column_is_read_from_its_description`
- `tests/cp/test_live_executor_20261105.py::test_a_live_tick_executes_the_allowed_action`
- `tests/cp/test_live_executor_20261105.py::test_a_loop_with_a_handler_is_gated_by_its_own_allow_list[merge_train]`
- `tests/cp/test_live_executor_20261105.py::test_a_loop_with_a_handler_is_gated_by_its_own_allow_list[placer]`
- `tests/cp/test_live_executor_20261105.py::test_a_loop_with_a_handler_is_gated_by_its_own_allow_list[reviewer]`
- `tests/cp/test_live_executor_20261105.py::test_a_loop_without_a_handler_stays_dry_run_whatever_its_mode[deployer]`
- `tests/cp/test_live_executor_20261105.py::test_a_non_allow_listed_action_is_not_executed`
- `tests/cp/test_live_executor_20261105.py::test_a_row_in_cooldown_is_not_executed_again`
- `tests/cp/test_live_executor_20261105.py::test_a_wait_observation_is_not_a_refusal`
- `tests/cp/test_live_executor_20261105.py::test_an_unexpected_exception_is_caught_and_recorded`
- `tests/cp/test_live_executor_20261105.py::test_dry_run_mode_makes_no_bus_calls`
- `tests/cp/test_live_executor_20261105.py::test_no_actor_urn_makes_no_bus_calls`
- `tests/cp/test_live_executor_20261105.py::test_the_cooldown_expires`
- `tests/cp/test_live_executor_20261105.py::test_the_failed_host_a_live_requeue_names_is_the_claiming_host`
- `tests/cp/test_live_executor_20261105.py::test_the_hourly_budget_bounds_and_counters_executed_actions`
- `tests/cp/test_live_executor_20261105.py::test_the_tick_reaches_the_executor_through_execute_live`
- `tests/cp/test_live_executor_commit_20261105.py::test_an_executed_row_survives_a_failing_observation_recorder`
- `tests/cp/test_live_executor_r3_20261105.py::test_500_wait_decisions_over_10_ticks_add_at_most_500_rows`
- `tests/cp/test_live_executor_r3_20261105.py::test_a_budget_refusal_is_recorded_once_an_hour`
- `tests/cp/test_live_executor_r3_20261105.py::test_a_cooldown_refusal_is_recorded_at_most_once_an_hour`
- `tests/cp/test_live_executor_r3_20261105.py::test_a_failed_call_starts_a_failure_cooldown`
- `tests/cp/test_live_executor_r3_20261105.py::test_a_failure_cooldown_never_blocks_a_different_job`
- `tests/cp/test_live_executor_r3_20261105.py::test_a_new_observation_is_recorded`
- `tests/cp/test_live_executor_r3_20261105.py::test_a_quiet_tick_is_not_reported_as_budget_exhausted`
- `tests/cp/test_live_executor_r3_20261105.py::test_a_recorder_failure_does_not_claim_budget_exhaustion`
- `tests/cp/test_live_executor_r3_20261105.py::test_an_attempted_call_spends_a_budget_unit_even_when_it_fails`
- `tests/cp/test_live_executor_r3_20261105.py::test_only_attempted_entries_are_recorded_by_the_executor`
- `tests/cp/test_live_executor_r3_20261105.py::test_the_cap_counts_new_entries_only_never_the_rows_already_recorded`
- `tests/cp/test_live_executor_r3_20261105.py::test_the_failure_cooldown_defaults_to_ten_minutes`
- `tests/cp/test_live_executor_r3_20261105.py::test_the_per_tick_cap_applies_to_the_live_path`
- `tests/cp/test_live_executor_r3_20261105.py::test_the_second_live_tick_adds_no_rows_for_unchanged_observations`
- `tests/cp/test_live_executor_write_lock_20261107.py::test_no_live_call_runs_inside_the_write_lock`
- `tests/cp/test_live_requeue_route_change_20261105.py::test_a_live_requeue_passes_the_avoided_models`
- `tests/cp/test_live_requeue_route_change_20261105.py::test_a_live_requeue_without_a_route_change_sends_no_avoid_models`
- `tests/cp/test_live_requeue_route_change_20261105.py::test_a_live_requeue_without_the_flag_sends_no_avoid_models`
- `tests/cp/test_live_warn_once_20261106.py::test_the_fallback_is_logged_once_but_reported_every_tick`
- `tests/cp/test_loop_fixes_20261105.py::test_a_decider_that_leaves_a_write_open_does_not_kill_the_tick`
- `tests/cp/test_loop_fixes_20261105.py::test_a_loop_that_raises_is_contained_and_the_rest_tick`
- `tests/cp/test_loop_fixes_20261105.py::test_decider_less_loops_heartbeat_every_tick`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_a_changed_bus_row_changes_the_replayed_disposition`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_a_changed_deployer_action_exits_3`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_a_deploy_tick_replays_to_the_same_decisions`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_a_deployer_tick_logged_before_its_inputs_is_not_replayable`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_a_live_restart_tick_replays_without_executing`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_a_replayed_decide_that_reaches_an_executor_exits_3`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_changed_deploy_facts_exit_3`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_changed_restart_rows_exit_3`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_the_ancestry_check_is_journaled_and_played_back`
- `tests/cp/test_replay_deployer_disposition_20261112.py::test_the_disposition_walk_replays_exactly_offline`
- `tests/cp/test_requeue_guards_20261105.py::test_a_tick_requeues_the_worker_row_and_only_waits_on_the_owner_lane`
- `tests/cp/test_role_pool_concurrency_20261108.py::RolePoolConcurrencyTests::test_thirty_parallel_dequeues_never_exceed_the_cap`
- `tests/cp/test_runner.py::test_backfill_maps_status_to_lifecycle_state`
- `tests/cp/test_runner.py::test_budget_caps_actions_per_hour`
- `tests/cp/test_runner.py::test_dry_run_records_merge_lane_decisions_and_never_writes_to_bus`
- `tests/cp/test_runner.py::test_fetch_jobs_reads_only`
- `tests/cp/test_runner.py::test_live_is_logged_and_treated_as_dry_run`
- `tests/cp/test_runner.py::test_main_interval_stops_on_sigterm`
- `tests/cp/test_runner.py::test_main_once_exits_zero_and_logs_to_stdout`
- `tests/cp/test_runner.py::test_off_writes_no_decisions_but_heartbeats`
- `tests/cp/test_runner.py::test_second_tick_is_idempotent_and_a_new_action_is_recorded`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_changed_placement_records_a_new_decision`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_claimed_job_on_a_healthy_host_is_not_requeued`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_custom_hosts_fetcher_overrides_the_bus_host_read`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_draining_hosts_claimed_job_yields_requeue_elsewhere`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_failed_host_read_is_an_observation_and_the_tick_continues`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_failed_host_read_reports_the_error_not_skipped`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_missing_caps_file_means_the_documented_defaults`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_quarantined_hosts_claimed_job_yields_requeue_elsewhere`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_queued_job_with_a_capable_idle_host_yields_an_offer`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_queued_job_with_no_capable_host_yields_a_withhold_with_the_reason`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_queued_job_with_no_headroom_withholds_for_headroom`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_second_tick_over_unchanged_inputs_records_nothing`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_stale_heartbeat_reoffers_its_claimed_job`
- `tests/cp/test_runner_placer_pool_20261105.py::test_a_temporary_draining_hosts_claimed_job_is_reoffered`
- `tests/cp/test_runner_placer_pool_20261105.py::test_an_offer_costs_budget_and_a_withhold_does_not`
- `tests/cp/test_runner_placer_pool_20261105.py::test_an_unconstrained_job_is_withheld_never_offered`
- `tests/cp/test_runner_placer_pool_20261105.py::test_the_deployer_records_one_not_implemented_observation_an_hour`
- `tests/cp/test_runner_placer_pool_20261105.py::test_the_other_loops_decisions_are_unchanged`
- `tests/cp/test_runner_placer_pool_20261105.py::test_the_pool_manager_reads_an_empty_routes_ledger_without_failing`
- `tests/cp/test_runner_placer_pool_20261105.py::test_the_pool_manager_records_slot_targets`
- `tests/cp/test_runner_placer_pool_20261105.py::test_the_tick_reads_hosts_anonymously_and_never_writes`
- `tests/cp/test_runner_placer_pool_20261105.py::test_verifier_and_deployer_stay_off_when_their_mode_is_off`
- `tests/cp/test_runner_superseded_faults_20261104.py::test_a_newer_sibling_row_alone_does_not_close_the_row_without_a_proven_merge`
- `tests/cp/test_runner_superseded_faults_20261104.py::test_ancestor_check_is_inert_when_not_injected`
- `tests/cp/test_runner_superseded_faults_20261104.py::test_ancestor_check_raising_never_closes_a_branch`
- `tests/cp/test_runner_superseded_faults_20261104.py::test_daemon_fault_finds_the_host_from_the_claim_urn`
- `tests/cp/test_runner_superseded_faults_20261104.py::test_daemon_fault_requeues_elsewhere_and_reports_a_quarantine_candidate`
- `tests/cp/test_runner_superseded_faults_20261104.py::test_every_enabled_loop_dispatches_its_own_decider`
- `tests/cp/test_runner_superseded_faults_20261104.py::test_failure_with_cost_is_not_a_daemon_fault`
- `tests/cp/test_runner_superseded_faults_20261104.py::test_head_merged_into_target_closes_with_evidence`
- `tests/cp/test_runner_superseded_faults_20261104.py::test_no_loop_mode_records_nothing`
- `tests/cp/test_sweep_replay_20261112.py::test_a_changed_sweep_action_exits_3[author_gap]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_changed_sweep_action_exits_3[bus_retention]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_changed_sweep_action_exits_3[closure_sweep]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_changed_sweep_action_exits_3[continuation_sweep]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_changed_sweep_action_exits_3[dlq_sweep]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_changed_sweep_action_exits_3[triage]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_read_over_the_cap_keeps_its_hash_and_is_not_replayable`
- `tests/cp/test_sweep_replay_20261112.py::test_a_replay_that_reads_what_its_tick_did_not_exits_3`
- `tests/cp/test_sweep_replay_20261112.py::test_a_sweep_tick_replays_from_its_logged_inputs[author_gap]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_sweep_tick_replays_from_its_logged_inputs[bus_retention]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_sweep_tick_replays_from_its_logged_inputs[closure_sweep]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_sweep_tick_replays_from_its_logged_inputs[continuation_sweep]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_sweep_tick_replays_from_its_logged_inputs[dlq_sweep]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_sweep_tick_replays_from_its_logged_inputs[triage]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_tampered_snapshot_is_not_replayed`
- `tests/cp/test_sweep_replay_20261112.py::test_a_tick_without_inputs_is_still_reported_not_replayable`
- `tests/cp/test_sweep_replay_20261112.py::test_a_v2_rule_decision_replays_from_its_logged_priors[not-recorded]`
- `tests/cp/test_sweep_replay_20261112.py::test_a_v2_rule_decision_replays_from_its_logged_priors[recorded]`
- `tests/cp/test_tick_twice_20261112.py::test_a_restart_request_reaches_the_deployer`
- `tests/cp/test_tick_twice_20261112.py::test_the_world_refuses_what_the_bus_refuses`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[author_gap]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[bus_retention]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[closure_sweep]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[continuation_sweep]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[deployer]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[disposition]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[dlq_sweep]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[escalation]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[merge_train]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[placer]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[pool_manager]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[reviewer]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[triage]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_after_store_replace[verifier]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[author_gap]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[bus_retention]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[closure_sweep]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[continuation_sweep]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[deployer]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[disposition]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[dlq_sweep]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[escalation]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[merge_train]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[placer]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[pool_manager]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[reviewer]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[triage]`
- `tests/cp/test_tick_twice_20261112.py::test_tick_twice_makes_no_second_effect[verifier]`

## Baseline failures absent from the changed run

- `tests/cp/test_role_pool_concurrency_20261108.py::RolePoolConcurrencyTests::test_thirty_parallel_dequeues_never_exceed_the_cap`
