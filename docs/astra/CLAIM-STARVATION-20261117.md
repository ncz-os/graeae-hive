# Claim starvation repair — 2026-11-17

Baseline: `origin/main` / starting HEAD `3e84447966f310b862afee068d348e6f1141be2e`.
Changes remain uncommitted; no push, merge, deployment or production query.

## Behavior

The dequeue path walks keyset pages through `HiveMindRepository.claim_candidate_page`.
Own offers precede queued work; priority, normalized submission time and job ID
provide stable ordering, including tied timestamps. Only queued rows participate
in multiprocess rotation. Each page passes the existing dependency, eligibility,
placement, grant, plan-lane and capacity gates. The binding claim CAS and dependency
recheck are unchanged. Oracle inherits the portable repository implementation;
its existing translator converts the bound LIMIT to FETCH FIRST.

`HIVE_CLAIM_MAX_SCAN` defaults to 50,000 rows per request. Pages contain at most
256 rows and never exceed `CLAIM_SCAN_WINDOW` or the remaining budget. Reaching
the budget produces a `scan_limit` claim hold. Process-local cumulative
`requests`, `candidates` and `limit_hits` are exposed as
`claims_held.scan_totals` in the existing GPU-pool read model. Work beyond the
configured budget requires raising that budget; this is not an unbounded scan.

Dequeue, targeted claim and administrative offer paths recover when failure
exclusions cover every otherwise eligible active, healthy host. Routing filters,
submitter pins, derived hardware requirements, quarantine and drain remain in
force. Recovery expires one oldest exclusion, retaining newer exclusions. Explicit
`result.failed_host_times` take precedence; otherwise durable `failed_hosts` order
is used, with the last failed claimant moved to the end as the newest known failure. New failure writes
preserve occurrence order and move renewed failures to the end. Historical rows
that were alphabetically sorted have no recoverable exact chronology; their
stored order is the deterministic tie-break for unknown ages.

The repository locks the job, compares the complete routing/failure snapshot,
and refuses changes after a competing claim, offer, pin or failure update. The
exclusion update and `job_audit_log` row commit together. The audit reason is
`all_eligible_hosts_excluded`, with the expired host. Infrastructure park clocks,
retry budgets and host quarantine are not cleared.

External placement evaluation, engine metrics, GPU-pool reads and placement
finalization have a configurable `HIVE_CLAIM_READ_TIMEOUT_S` deadline (default
5 seconds per operation). A timed-out admission read returns HTTP 503 and unwinds
the repository context; it does not grant a claim without placement/capacity
evidence. Finalization happens after commit and remains best-effort, with the
same deadline. This bounds external waits while borrowing a connection; it does
not claim that all database calls or the whole request have a five-second bound.

## Validation and limits

The regression file exercises eligible work behind 300 blocked rows with a
256-row candidate window, dependency blocking, scan-budget reporting, sole-host
and live-placement exclusion recovery, administrative offers, stale-snapshot and
pin refusal, tied-key pagination on both repository implementations, Oracle SQL
translation, and stalled placement cancellation. The former source-text scan
assertion in the multiprocess suite is replaced by executable paging/offer-order
coverage.

The unchanged main source is tested from a `git archive` snapshot with the new
regressions copied in. Both full control-plane runs use the repository's existing
test-only selector-wakeup runner, because this sandbox loses asynchronous SQLite
thread wakeups. This does not replace the application persistence backend.

Exact counts and failure-ID comparisons are recorded in
[evidence](evidence/claim-starvation-validation-20261117.json).

Live Oracle execution and pool-load testing remain outstanding: no live test
schema was available. Oracle tests here execute the inherited repository methods
on SQLite and separately check the Oracle SQL translation. The required external
pre-merge review remains outstanding; nothing has been merged. Historical
exclusion chronology cannot be reconstructed when older writes discarded it.

## Changed files

- `hive/persistence/base.py` — page and exclusion-recovery interfaces.
- `hive/persistence/sqlite.py` — portable keyset query, locked exclusion update and audit.
- `hive/persistence/oracle.py` — documents the inherited portable implementation.
- `hive/bus/routers/jobs.py` — paged dequeue, recovery and external-read deadlines.
- `hive/bus/routers/admin.py` — exclusion recovery before offer admission.
- `hive/bus/exclusion_recovery.py` — fleet eligibility and oldest-exclusion selection.
- `hive/bus/claim_hold.py` — cumulative scan metrics.
- `hive/cp/placer_bus.py` — preserve failure occurrence order.
- `test_claim_starvation_20261117.py` — ten regression cases, including backend subtests.
- `tests/test_multiproc_20261108.py` — executable page/offer ordering regression.
- This report and its linked validation evidence.

## Final results

| Run | Final tree | Unchanged main |
| --- | --- | --- |
| Entire `tests/cp` (6,116 collected items) | 5,927 passed, 189 failed; 49 subtests passed | 5,926 passed, 190 failed; 49 subtests passed |
| Both changed test files | 32 passed; 2 subtests passed | 13 failure reports, 21 passed |
| Claim/submitter/dependency/offer/placement compatibility | 129 passed, 2 failed; 10 subtests passed | Same |
| Root authorization matrix | 14 passed, 3 failed | Same |
| Placement connection and concurrency check | 23 passed | Same |

The changed-file baseline has 11 failing test functions plus two failing backend
subtests (13 pytest failure reports). No expected-failure markers or weakened
assertions were used. The legacy-last-claimant ordering case also failed against
the initial implementation before its correction.

Full CP failure comparison: **zero added, one removed, 189 shared**. Shared
failures are 187 socket-permission errors and the two 120-second runner subprocess
timeouts. The removed failure is the main archive's missing Git metadata in
`test_no_non_test_config_surface_names_the_standard_tier`. Both full runs emitted
the same two deprecation warnings. The 17 `TestTargetSpelling` cases pass on both
trees; the three reported historical failures do not reproduce here. The three
known root authorization failures do reproduce unchanged. The two compatibility
failures are old fixture schemas missing `job_codex_authorizations` on both trees.

`git diff --check` passes. Scoped Ruff finds the same 22 existing findings as main
and no added findings; the new recovery/metric/test code passes its scoped check.
The final full run was repeated after the last behavior correction and reproduces
the same failure set. The suite is not green, and this is not live-backend or
production-load certification.
