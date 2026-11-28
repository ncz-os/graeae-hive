# Hive drain model (W2, 2026-11-15)

Measured on PYTHIA prod (`37ae389c0`, bus `192.168.207.67:5005`) at 02:35-02:55Z 2026-11-15, read-only GETs
(`/v1/cp/lifecycle`, `/v1/cp/loops`, `/v1/cp/lanes`, `/v1/cp/decisions?loop=...&limit=300`, `/v1/jobs?...`). Fixtures
of the same payloads are under `tests/cp/fixtures/` (`review_children_20261115.json`, `verify_churn_20261115.json`,
`drain_slo_live_20261115.json`). The board that reads this table is `python -m hive.cp.drain_slo --bus URL`.

## 1. Per-status drain table

"Owner" is the loop (or party) whose action moves the row out. "Exit works?" is judged from the live decisions of
that loop for those rows, not from the code's intent. Counts and ages are lifecycle `phases[]` (time in the state);
bus statuses are `/v1/jobs?status=`.

| Status | Owner | What moves a row out | Observed now (count, oldest) | Rate evidence | Exit works? |
|---|---|---|---|---|---|
| `queued` (bus) | placer, then a worker claim (`/v1/jobs/next`) | a worker claims it; placer/pool_manager add capacity | 2 review children, 0.1 h | placer 5 decisions/h, 0 actions/h (nothing to place) | yes |
| `placing` (offered) | placer | worker claim | 0 | - | yes |
| `authoring` (claimed/running) | worker; `claimed-stale`: bus reaper lease expiry + disposition `stuck_claim` | the worker delivers, or the lease lapses and the row is requeued | 12-14 (9 worker-active, 3 lane-B waiting), 0.8 h | 11 claimed, oldest claim 0.6 h: none stale | yes |
| `checking` (verify child open) | verifier loop submits, a worker runs `verify:build:zeroclaw` | the child finishes; `review_ttl_expired` closes a child older than 30 min | 1, 0.2 h | verify children finishing: 3-7/h now, 60-76/h 8-12 h ago (see 2.2) | yes |
| `verifying` | n/a (the lifecycle never derives it for a delivered row) | - | 0 | - | n/a |
| `in_review` | reviewer loop submits, a worker runs the review | the child ends with a verdict; TTL closes a dead one | 4-5, 0.4 h | review children finishing: 8-19 done/h last 7 h, 39-52/h 9-11 h ago | yes |
| `awaiting_review` | reviewer (`submit_review`, `awaiting_review_stale` after 2 h) | an exact-head verdict | 35-36, **190.7 h**; 12 unlabelled over 4 h | reviewer: 42 live actions/h, but 65+50 of the newest 300 reviewer decisions were `submit_review` refused `review_exists` (per-head cap 12 / live child), 11 `not_reviewable` | **partly**: rows at the cap 12 reviews/head park for ever (refused-review timer `HIVE_REVIEW_REFUSED_MAX_S` is 0 = off) -> human; see 2.3 |
| `stale_approval` | reviewer (re-review of the delivered head) | a new exact-head verdict | 8-10, 9.1 h; 2 are `needs_you` | reviewer `awaiting_review_stale` | partly: 2 escalated to a person, 7 unlabelled > 4 h |
| `review_changes_requested` | worker fix round on the same branch (`continuation_sweep`, `author_gap`) | the fix lands and a new review approves | 61-62, **38.2 h**; 54 flagged stuck; 15 unlabelled > 6 h | continuation_sweep/author_gap: 38 `wait` decisions/h each, ~0 actions | **no for the false ones**: see 2.1 (a failed review was read as `request_changes`) |
| `blocked_infra` | reviewer retry | environment recovers, review re-run | 0 | - | yes |
| `stale_base` | merge_train refresh job | refresh lands | 0 | - | yes |
| `empty_delivery_wip` | closure_sweep / author_gap | close with evidence | 0 | - | yes |
| `merge_ready` | merge_train | merge; or one of the refusal classes below | 36-37, **82.9 h**; 15 unlabelled > 4 h | **52-54 rows/h leave and enter the state, 4.5 merges/h land** (lane `merged_24h` 108): the state flaps | **no**: 52 of 53 newest decisions were refusals; see 2.4 |
| `needs_human` | disposition / escalation (a typed question) | a person answers (`POST /v1/cp/questions/{id}/answer`) | 0 (3 `needs_you` rows under other states) | escalation loop is `dry_run`: its rung-3 `ask_human` is `escalation_would: true`, never sent | no by design until escalation is live |
| `lane_b_hold` | the lane owner's own session (riskyeats, etlantis, calliope, clio...) | automation never acts | 14-15, 34.2 h | disposition 46+9+4+3 `lane_b_owner` waits | by rule (labelled) |
| `needs-review` (bus) | reviewer, `closure_sweep`, disposition | review, close with evidence | 57 (45 build, 6 triage, 5 review), oldest 124.8 h | closure_sweep 160 decisions/h, 0 closes of these | partly (see human list) |
| `failed` (bus) | disposition (`orphan_failure`, `failed_supersede`, `dlq_resubmit`) | classified remedy: retry / supersede / close | 15 (13 build, 2 fix-forward), 157.2 h | disposition 16 actions/h, 3 errors/h | partly: class `no_reason` (76 rows) and `other` (832) are `needs_human` / `leave` |
| `dead-letter` | dlq_sweep | resubmit or close | 0 | dlq_sweep 19 actions/h | yes |
| `merged`, `closed` | terminal | - | 12,434 / 10,759 | - | - |

### Merge-train refusal classes (newest decision per job, 53 rows)

| Class (rule) | Rows | Real owner | Next action | Exit works? |
|---|---|---|---|---|
| `standing_not_verified_at_head` | 16 (14 zeroclaw) | zeroclaw: nobody (the verifier answers `verify_not_applicable`: no declared suite); others: the verifier | zeroclaw: declare a suite in `hive/core/verification.json` or click-approve | **no** for zeroclaw (loop of two loops) -> fixed to `no_verification_suite`, owner operator (branch `merge-owners`) |
| `needs_strong_review` | 14 | reviewer | strong-tier review of the head | partly: the reviewer asks, the bus answers `review_exists` for 8 of them |
| `base_is_target:merge` at `needs_approval` | 12 | `review_not_at_head` 5 / `not_review_approved` 6: the reviewer (a failed review read as a verdict, 2.1); click path otherwise | re-review the head | **no**: the reviewer loop never looks at a `merge_ready` row; "nobody was asked" for 9 h |
| `standing_verification_not_passed` | 4 | verifier `verify_fix` | one fix round, then re-verify | depends on `HIVE_CP_LIVE_VERIFY_FIX`; the suite is noisy (the same head read 5, 24 and 35 failures) |
| `secret_gate_not_clean` | 1 (11 decisions) | the author (secret in the diff) | remove it | human |
| `suite_red` | 1 (6 decisions) | the author | fix the suite regression | human/author |
| `target_mismatch:head_in_target` | 2 | disposition (settle as merged) | close as merged | yes (`already_merged`) |
| `transient_retry:reviewer_unavailable` | 3 | reviewer | a route that answers (2.3) | yes after the failover fix |

## 2. Root causes found, with evidence

### 2.1 A review no model produced was read as a verdict (reviewer, lifecycle, merge gate, route breaker)
Live review children (24 h, `tests/cp/fixtures/review_children_20261115.json`): zoder writes `review_verdict:
request_changes` with `review_evidence.failure = {class: transient, code: reviewers_unavailable}` and `ok_models: 0`
(0 of 1 reviewers completed) - 28 of the 305 `done` children in the 24 h sample (cerberus-reviewer 11, zai-org/glm-5.3 10, qwen38 7).
`review_verdict._recorded_failure` read `evidence.failure` as text (it is a dict), `runner._finished_review` read only the
top-level `failure`, and `routes.review_outcome` called any `done` child with a verdict word a good outcome. Effects:
rows moved to `review_changes_requested` (a fix round for a review nobody gave), the gate answered
`not_review_approved`, and no route ever tripped its breaker (`/v1/cp/routes`: every route `saturated_until: null`).
Fix: `review_verdict.review_failure`, `cp_child_verdict`, `routes.review_outcome` (branch `reviewer-failover`).

### 2.2 Verifier throughput
The 7-10 actions/h are not a cap: `verify_policy` shows `inflight_repo` 1 of 30 and the ledger hourly cap is 0
(unbounded). Verify children finished at 60-76 per hour 8-12 h ago and 3-7 per hour in the last seven hours. Of the
133 rows the verifier decided on in 2.5 h: 38 `verification_head_moved`, 33 `verified_once`, 31 `verify_awaiting_approval`, 23
`verify_not_applicable`, 3 submitted, 2 open, 1 debounce, 1 exhausted. What consumed the worker slots before was
re-measurement: one approved graeae-hive head (003d3a7b) was measured 15 times in 10.4 h, once per target tip
(`verify_ledger` key includes the target sha, the lane lands ~2 merges/h), while the merge gate said
`review_not_at_head` for the whole time (`tests/cp/fixtures/verify_churn_20261115.json`). Fix: a `merge_ready` row the
gate refuses for a reason no verification changes is not re-measured (`verify_not_mergeable`, owner named) and first
measurements go before re-measurements (branch `verifier-fairness`). The 14 zeroclaw rows were never the verifier's
(`verify_not_applicable`): see the refusal table. `verification_head_moved` (38 rows, up to 198 h) names the backfill as
owner ("the row is judged at the tip once the backfill reads it again"); it did not, for hours: not fixed here, on the
human list.

### 2.3 Reviewer availability
(a) the 2.1 breaker bug; (b) TYDEUS vLLM serves `tydeus-coder arete-27b qwen38` and answers `model: tydeus-coder`
for a request for `qwen38` (probed 2026-11-15 02:50Z: HTTP 200, text `ok`, response model `tydeus-coder`; CERBERUS
answers `cerberus-reviewer` for any name, so no alias risk there, its zoder provider also declares
`model_aliases`); zoder refuses the reply (`reviewer provenance mismatch: requested qwen38, response model
tydeus-coder`, exit 20). The text lives in the child's error/tail only. Now a distinct signal
`route_alias_mismatch` (not `reviewer_unavailable`): one occurrence opens the route circuit for an hour and the pick falls
through to the next permitted non-author-family route (`reviewer.pick_route`); counted in the SLO board. Config fix
for the route itself is zoder-config (`model_aliases` for the TYDEUS provider), outside this repo.
(c) `diff_truncated` (diff > 1 MiB, 32 of the 305 `done` children): a permanent per-row failure on every route; the CP already
read it as no verdict, so the row retries until the per-head cap of 12 and then parks: human (split the delivery).
(d) health checks: `hive.cp.route_probe` sends one real chat completion per route and checks text and model identity
(the CERBERUS unit is `failed (timeout)` while `/v1/models` answers 200); it is not wired into the tick.

### 2.4 Merge train
`standing_refusal(no_suite=...)` was fed only `HIVE_CP_NO_SUITE_REPOS`, while the verifier uses `suite_gap` (the table
and the file). Result: 14 zeroclaw rows waited up to 13 h "for the verifier" that answers `verify_not_applicable`.
`last_pass.mode` (`GET /v1/cp/lanes`) was the `mode` column of one decision of the newest tick; that column is "was
this decision executed live" and every wait or refused action on a live loop is recorded `dry_run` (see
`live_executor.blocking_reason`, `OBSERVATION_ACTIONS`). No lane has a hidden dry_run: `loop_control.merge_train` is `live`;
of the newest 300 merge_train decisions (7.5 h) 202 were waits, 94 were `merge` refused (77 `tier:needs_approval`, 11
`secret_gate_not_clean`, 6 `suite_red`) and 4 executed live: the `dry_run` is the refusal, not the lane. `last_pass.mode` now carries the loop mode with `executed_live` / `observed`.

## 3. Rows that can only leave through a person (after these fixes)

| Rows | Why | Who / how |
|---|---|---|
| 14 zeroclaw `merge_ready` | no suite declared for zeroclaw (policy: no standing merge without a verification) | operator: declare `zeroclaw` in `hive/core/verification.json` (`rust`, or `none` with a justification) and deploy, or click-approve each |
| `awaiting_review` rows at the 12-review per-head cap | `review_exists` for ever | operator: set `HIVE_REVIEW_REFUSED_MAX_S` (e.g. 7200) so the refused-review timer asks once, or turn the escalation loop live |
| `diff_truncated` rows | diff over 1 MiB | author: split the delivery or exclude generated files |
| `secret_gate_not_clean`, `suite_red` rows | real defects | author fix round |
| failed `no_reason` (76) / `other` (832) | no classifier | `needs_human` / `leave` by design |
| `verification_head_moved` rows (38) | the row's head is not re-read | unproven owner (backfill); watch the SLO |
| rows flapping in/out of `merge_ready` (52/h) | cause not proven; 2.1 removes the review-failure source | verify after deploy with `merge_ready churn` |
| escalation loop `dry_run` | rung-3 `ask_human` never sent | operator decision to promote it |

## Bounded jobs and host maintenance

The worker enforces an elapsed wall-time ceiling for each attempt, including
preparation and finalization. At the ceiling it stops managed subprocesses,
preserves the workspace and reports `job_wall_time_ceiling` as a failure.
The worker checks the deadline between synchronous calls, so a call in flight
can delay cleanup. The bus watchdog still applies to the claim.
Configure the same positive integer limits on the bus and workers. Missing,
invalid or non-positive values use these defaults.

| Job kind | Environment variable | Default seconds |
|---|---|---:|
| Build | `HIVE_JOB_WALL_BUILD_SECONDS` | 3600 |
| Review | `HIVE_JOB_WALL_REVIEW_SECONDS` | 7200 |
| Verify | `HIVE_JOB_WALL_VERIFY_SECONDS` | 1800 |
| Rebase, merge and conflict resolution | `HIVE_JOB_WALL_REBASE_MERGE_SECONDS` | 2700 |
| Codex and otherwise unclassified jobs on a Codex worker | `HIVE_JOB_WALL_CODEX_SECONDS` | 3600 |
| Other kinds | `HIVE_JOB_WALL_DEFAULT_SECONDS` | 7200 |

Kind matching uses the part before the first colon. The bus watchdog checks
roughly every 30 seconds. After the ceiling and 60 seconds of settlement grace,
it can requeue the claim with `job_wall_time_ceiling` in the job result and
`job.unclaimed` event. The watchdog defers while all three signals are present
for the same claim attempt:

- A recent worker heartbeat reports evidence for that job ID and claim timestamp.
- The job renewed its lease in the last 120 seconds, and the lease is still live.
- A new ledger row scoped to the job workspace or fresh captured child output
  was observed within the last 120 seconds, measured through the current bus time.

New evidence renews this protection on each watchdog pass. The worker still
enforces its local ceiling. An explicit maintenance deadline takes precedence
over progress.

Before installing configuration, send an admin-authenticated
`POST /v1/admin/hosts/{host}/maintenance` with a registered active orchestrator
or doctor in `X-Hive-Actor` and a body such as
`{"drain":true,"deadline_minutes":10,"reason":"configuration install"}`.
The bus returns the deadline as epoch seconds and immediately blocks new Hive
claims on that host. The drain survives worker and bus restarts and applies to
all Hive worker slots on the host. Workers receive the deadline on heartbeat,
let jobs finish up to that deadline and then stop local execution and release any
remaining claim with `host_maintenance_deadline`. The watchdog can requeue any
remaining protocol-capable claims after the same 60-second settlement grace.

Poll the admin-authenticated `GET` on that path for `active_jobs`. When it is
empty, verify locally that the processes the installer waits for have exited.
This also covers manually started processes and workers without deadline
support. After the install, send `{"resume":true}` to the same POST endpoint.
The deadline bounds work on the host. The drain stays in force until resumed.

Deploy the bus first. It continues the existing orphan policy for workers that
have yet to advertise the deadline protocol. Upgrade workers on the target host
before depending on timed interruption of local jobs.
