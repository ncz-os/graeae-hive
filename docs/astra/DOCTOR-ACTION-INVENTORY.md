# Legacy doctor retirement audit

This is an inventory, not a parity certificate. The legacy service must remain
report-only until a complete, contemporaneous comparison shows no uncovered
legacy actions. No service was stopped for this work.

Source entry points: `hive/workers/doctor.py`, its imported remediation,
author-gap, scenario and review modules, and `docs/DOCTOR_STATUS.md`.

| Legacy entry point / action family | Control-plane disposition | Status |
| --- | --- | --- |
| `action_restart_service`; token repair dispatch | Operator action; do not port general host SSH/restart autonomy into row loops | Deliberately retain human approval; deploy restarts have a separate scoped adapter |
| `action_resubmit_jobs`; `action_release_to_queue`; orphan/unclaimable sweeps | Placer/disposition requeue with host and status guards | Existing limited requeue handler; not full resubmission parity |
| `action_cancel_jobs`; scenario cancellation of superseded parents or excess children | Disposition with ancestry evidence and precise child targets | Decisions exist; comprehensive live settlement/cancellation still missing |
| `action_dispatch_codex_fix`; author-gap `_dispatch` | Disposition continuation/fixer job, route constraints and hourly cap | Missing live adapter; do not claim parity |
| Protection-violation retry | Disposition, exclude offending host, preserve evidence, one retry | Existing daemon/host safeguards are not a full replacement |
| `run_needs_review_sweep`; `run_review_followup_sweep`; `run_review_queue_sweep` | Reviewer structured non-author dispatch | Existing handler; failed-child route ladder is incomplete |
| `run_remediation_sweep`: empty delivery, waiting review, review job, stranded WIP | Disposition rescue/re-author or reviewer handoff | Classification exists in pieces; complete action coverage remains missing |
| `run_continuation_sweep`: request changes, stale verification, follow-up issue | Disposition fix; verifier read-only build; reviewer re-review | Verifier retry repaired; continuation dispatch/adoption remains missing |
| `run_closure_sweep`; author-gap `_adopt`, `_supersede`, `_settle_verify` | Reconcile child evidence into parent lifecycle and settle proven merged work | Review/verification facts are read; full adoption/closure parity not proven |
| Scenario `requeue`, `cancel`, `submit_review` | Corresponding allow-listed per-loop handler | Requeue/review exist; field-repair and excess-child cancellation coverage incomplete |
| `handle_dead_letter_queue`: resubmit/remove/needs-review | Disposition with durable attempt ledger and protected-row exclusion | Missing complete live DLQ adapter |
| Failure-cluster scan and `submit_auto_triage`; claimed triage processing | Read-only evidence and precise operator questions | Do not port unconstrained model-driven mutations; deterministic remediation still needed |
| `run_retention_sweep` | Separate retention maintenance, not a remediation loop | Do not port deletion into row recovery; preserve established retention policy |
| Mirror prefetch, route probes, heartbeat/status publication | Read-only infrastructure and observability | Keep where needed; not evidence of row-action parity |
| Lane-B actions | None | Excluded; never port into these loops |

`hive.cp.retirement.parity_report` is a read-only gate. Its inputs must be the
legacy doctor's actual actionable rows and the new decisions from the same
complete snapshot. It rejects stale/incomplete evidence, missing executors,
wait-only coverage and explicit refusals. The enable argument defaults false.
It does not operate a service or change the legacy doctor's switches.

Operator stop procedure, only after all missing adapters and acceptance tests
are complete:

1. Keep `HIVE_DOCTOR_REMEDIATE=0`; capture a complete report-only legacy sweep
   and the new loops' decisions over the identical snapshot.
2. Run the parity gate with `complete=True`, the actual snapshot timestamp,
   and `enabled=False`. Inspect every `old_doctor_only` row and require zero.
3. Repeat over representative quiet and busy periods; require healthy loop
   heartbeats, bounded retries, current approvals and no unexplained backlog.
4. Obtain the required structured non-OpenAI review and operator retirement
   decision. The gate may then be evaluated with `enabled=True`; it must still
   return `retirement_allowed=True` on fresh complete evidence.
5. The orchestrator stops `zc-doctor`, preserving its configuration and durable
   state for rollback. This development session must not perform that step.
6. If ownership or progress regresses, the orchestrator restores the old
   service in report-only mode first. Do not enable competing remediators.
