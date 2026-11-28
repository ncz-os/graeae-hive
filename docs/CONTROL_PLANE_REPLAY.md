# Recovering control-plane effects

Set `HIVE_CP_OPERATIONS_APPLY=1` on the CP runner to enable journaled HTTP dispatch. The default is `0`. Before a new dispatch uses the protocol, the CP checks for `capabilities.cp_operations_apply: true` on `/v1/version`. An older bus continues receiving ordinary mutations through their direct endpoints. A conditional requeue carries the observed status and retry count through either protocol. It requires `/v1/admin/jobs/requeue/v2` for direct dispatch. A bus without that endpoint leaves the job untouched.

The live executor and sweep executor bind each shipped HTTP client to the decision that authorized it. The identity includes the loop, action, subject, repository, target, parent, head and available attempt or approval coordinates. An effect within that decision has a separate identity for its destination or job. Transient load and quota samples do not identify a new attempt.

Before sending an envelope, the sender commits the first request to its file-backed control-plane SQLite store in `cp_effect_journal`. A retry uses the first audit reason and recorded observations. Changing the mutation arguments raises a conflict. The receiver checks the active orchestrator and any additional host-maintenance credential, compares the recorded job observations, and dispatches through its normal validated handler. For a whole-result PATCH it requires the digest of the whole result read by the caller. The bus records the job mutation, emitted lifecycle events and original response in one transaction using the existing receipt table. A repeat returns that response even after the job has moved or been purged. Submission admission probes precede the job writer transaction. Review preflight caches and best-effort telemetry keep their existing lifecycle.

The runner checks up to 16 outstanding bus requests per tick through an authenticated receipt-only endpoint when the protocol is enabled and advertised. If the bus applied the request, the runner fills in the original local response. If no receipt exists, a subsequent eligible decision can retry under its current live gates. An absent, retired or operator-disabled decision never gets dispatched by the recovery reader. If the receiver is downgraded or the flag is turned off, a completed step can replay its local receipt. An outstanding envelope waits for reconciliation.

## Registered actions

| Loop | Registered actions |
| --- | --- |
| Author gap | adopt_fix_head, dispatch_fix, settle_verify, superseded_by_marker |
| Bus retention | purge_terminal_rows |
| Closure sweep | cancel_superseded_review_child, close_empty_diff_parent, close_settled_report, close_superseded_by_proof, close_superseded_done_on_branch, close_superseded_on_branch, record_closure_state, request_refresh, submit_review, submit_strong_review |
| Continuation sweep | apply_continuation |
| Deployer | deploy, restart_service |
| Disposition | close_with_evidence, convert_pin_to_requirement, dlq_needs_review, merge_with_follow_up_issue, redo_same_branch, relabel_delivered, remediate_protection_violation, remove_dead_letter, requeue_elsewhere, resubmit_dead_letter, resubmit_orphan_failure, resubmit_sanitized_dead_letter, submit_verification |
| Dead-letter sweep | dlq_needs_review, remediate_protection_violation, remove_dead_letter, resubmit_dead_letter, resubmit_sanitized_dead_letter |
| Escalation | fix_round_same_branch, request_refresh, reroute_review, submit_review |
| Merge train | close_superseded_by_proof, merge, rebase_onto_target, rebase_own_commits_onto_target, retarget_to_configured_branch |
| Placer | convert_pin_to_requirement, offer, requeue_elsewhere |
| Pool manager | drain_host, reoffer, request_reap, set_slot_target |
| Reviewer | adopt_legacy_review, cancel_review_child, close_fix_round_child, complete_verdict_from_tail, feed_freebuff, fix_round_same_branch, mark_merge_ready, merge_with_follow_up_issue, reroute_review, submit_review, write_back_review_state |
| Triage | process_triage |
| Verifier | submit_verification, submit_verify_fix |

The receiver handles job and message submission, guarded job PATCH, review creation and reroute, offer, reclassification, retry, terminal purge, pin conversion and host-maintenance requests. The shared doctor HTTP builders use the same client inside a live decision. Normal ownership, lane, budget and authorization gates still apply. Local bookkeeping, including the pool-manager's slot target and the doctor's episode markers, uses its existing stores. Bus and Git receipts provide recovery evidence for cross-service steps. They do not roll back a multi-step action as a unit.

## Git and external hooks

The ordinary merge handler records the target, exact predecessor, intended candidate, source and delivered head before issuing the existing Git compare-and-set. A retry can proceed against an unchanged predecessor after rechecking the merge gates. The handler and runner can recover a landed candidate by reading the target ref. If the target advanced from the predecessor and its history excludes the candidate, the abandoned intent can be cleared. Uncertain ancestry or a surviving source after an expected source deletion requires investigation. The runner checks up to four pending Git records per tick and never moves a ref during that scan. The tiered merge queue maintains its own persisted landing intent and ancestry reconciliation.

A deploy or service restart persists its intent before invoking the external hook. A missing hook answer can mean the service already restarted or only part of a deployment ran. The same approved request cannot repeat that invocation. Inspect the deployment's checkout, service health, restart ledger and host journal before deciding whether to authorize a new operation. An interrupted hook with no independent completion evidence requires operator reconciliation. This can also happen when a process dies between persisting its intent and entering the hook.

The control-plane query below lists unresolved records and their original evidence. The request contains job data and should be handled with the same access controls as the bus database.

```sql
SELECT kind, operation_id, created_at, last_checked, request_json
FROM cp_effect_journal
WHERE response_json IS NULL
ORDER BY created_at;
```
