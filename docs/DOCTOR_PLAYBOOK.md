<!-- The supervisor that read this manual was deleted on 2026-11-11 (DOCTOR-RETIREMENT row 20);
     the playbook data in hive/core/supervisor/ and its loader stay as reference. -->
# Doctor procedure manual (playbook)

GENERATED from `hive/core/supervisor/playbook/*.toml` by
`python3 -m hive.workers.supervisor_playbook --render`; do not edit by hand
(`test_doctor_supervisor_20261103.py` fails when this file drifts).

The doctor supervisor (`docs/DOCTOR_SUPERVISOR.md`) retrieves the entries
whose symptoms match a stuck row and shows only those to the model. Tool
risk classes come from `hive/core/supervisor/tools.json`: **read**,
**safe-write** (runs only in live mode, through an existing doctor
primitive) and **gated** (never run by the doctor: a proposal for the
orchestrator).

## Classes

| id | severity | title |
| --- | --- | --- |
| `orphan_report_row` | low | Report row (review/verify/triage child) whose parent is gone or settled |
| `host_disk_full` | high | ENOSPC: clone_failed on a host with a full disk |
| `worker_session_limit` | high | Worker zoder daemon wedged (Session limit -32001, cancel not confirmed) |
| `flaky_infra` | low | Transient infrastructure failure (provider 5xx, timeout, network) |
| `stale_base` | medium | Head cannot merge into its target (stale base, merge conflict) |
| `merge_pass_infra_blocked` | high | Merge pass blocked by infrastructure, not by the code |
| `merged_tree_broken` | high | The merged tree does not compile or fails tests the base passes |
| `continuation_cap` | medium | Continuation cap reached (automatic continuations exhausted) |
| `obsolete_merged` | low | Obsolete: the work is already merged elsewhere |
| `duplicate_fixers` | medium | Two fixer/continuation jobs on one head |
| `deploy_needed` | low | Code merged but not deployed |
| `strong_review_truncated` | medium | Strong review ran out of tokens (finish_reason=length) |
| `split_required` | medium | Diff too large to review even in chunks |
| `review_advanced_branch` | high | A review job changed the author branch (reviewed head != delivered head) |
| `reviewer_family_conflict` | medium | Reviewer family equals author family |
| `route_breaker_open` | low | Review route breaker open (rate limit, credit, auth, overload) |
| `no_fixer_available` | medium | Strong request_changes with no usable fixer |

## `orphan_report_row`: Report row (review/verify/triage child) whose parent is gone or settled

Severity: **low**.

Seen: 2026-11-02: 25 finished review/verify/triage children with an unknown parent (no settle rule) -> settle-orphan-children sweep shipped

Symptoms:

- `doctor_next.reason` in `report_row`, `triage_report`
- kind matches `^(review|verify|triage):`
- evidence matches `unknown parent`
- evidence matches `parent .* (gone|cancelled|done)`
- evidence matches `settles with its parent`

Diagnostics:

- `row_detail`: parent_job_id and the parent's status (siblings)

Allowed actions:

- `reclassify_cancel` [safe-write] when the parent is done/cancelled or missing and the report carries no unconsumed verdict (args: superseded_by=<the parent when on the board, else ''> (needs git proof when empty))
- `file_decision_request` [safe-write] when the report still carries a verdict nobody consumed (args: options: attach verdict to parent | cancel)

Verification: the report row is settled with its record kept (deadline 120 min).

Escalation: a report row has no live parent: settle it

Never:

- requeue a report row
- copy a report's verdict onto another head
- tools refused for this class: `requeue_row`, `dispatch_fix`, `merge_branch`

## `host_disk_full`: ENOSPC: clone_failed on a host with a full disk

Severity: **high**.

Seen: 2026-11-01 23:50 ET: 3 clone_failed 'No space left on device' (achilles 100% full) -> reaper freed 132 GiB; 2026-11-02: 01a19e68 clone_failed on achilles -> drain marker; minos ENOSPC; PROTEUS 97% drained, reaped, undrained

Symptoms:

- failure reason matches `clone_failed|enospc`
- evidence matches `No space left on device`
- evidence matches `ENOSPC`
- evidence matches `disk full`

Diagnostics:

- `host_health`: the host named in the row: online workers, draining, build_busy, disk_pct, reaper_last_run, reap_ineffective (the doctor_disk pass already requests reaps above 85% and drains on reap_ineffective)
- `board_summary`: other rows failing on the same host

Allowed actions:

- `trigger_reaper` [gated] when proposal: free scratch on that host (bus reap request; the workers run ncz-scratch-reaper --apply between jobs) (args: host)
- `drain_worker` [gated] when proposal: stop the host claiming new work (bus drain request; the workers write their drain marker) (args: host=<host from evidence>)
- `requeue_row` [safe-write] when after the proposals, the row can retry on ANOTHER host (retry budget not spent) (args: reason: ENOSPC on <host>, not the work)

Verification: the row claims on another host, or the host's disk is freed (orchestrator) (deadline 120 min).

Escalation: a host's disk is full and the doctor_disk pass already escalated it (reap_ineffective, or above 92% after two reap attempts): the host is drained and a needs_human decision names the largest kept items; free space by hand, then remove the drain marker

Never:

- delete files
- requeue onto the same full host repeatedly
- tools refused for this class: `delete_data`

## `worker_session_limit`: Worker zoder daemon wedged (Session limit -32001, cancel not confirmed)

Severity: **high**.

Seen: 2026-11-02: row 01a198b2-5721 'session/new resume failed: Session limit reached (code -32001)'; 01a19dc0-df9c 'cancel not confirmed after 2 attempt(s) (daemon did not acknowledge session/cancel within 749ms)'; workers restarted by exact PID after idle checks

Symptoms:

- evidence matches `Session limit reached`
- evidence matches `code -32001`
- evidence matches `cancel not confirmed`
- evidence matches `daemon did not acknowledge`
- evidence matches `left shared zeroclaw daemon`

Diagnostics:

- `host_health`: is the host idle (no current_job, not build_busy)?
- `board_summary`: how many rows died the same way on the same host

Allowed actions:

- `restart_worker_daemon` [gated] when proposal ONLY, and only when host_health shows the host idle (args: host, daemon=zoder)
- `requeue_row` [safe-write] when the row's own work is intact and its retry budget is not spent (args: reason: daemon session limit, not the work)

Verification: the next run on that host does not hit the session limit (deadline 120 min).

Escalation: the zoder daemon on this host is wedged: restart it by exact PID when the host is idle (orchestrator-only)

Never:

- restart a daemon (orchestrator-only)
- restart while the host has a job
- pkill by pattern
- tools refused for this class: `delete_data`

## `flaky_infra`: Transient infrastructure failure (provider 5xx, timeout, network)

Severity: **low**.

Seen: 2026-11-02: EIH Nemotron HTTP 503 (reviews with no findings treated as failed runs and retried); 'Doctor sweep applied 3 (infra_retries 3)'; MiniMax provider_rate_limited cooldown ~60 min

Symptoms:

- failure reason matches `provider_transport|provider_rate_limited|reviewer_unavailable|timeout`
- evidence matches `HTTP 50[234]`
- evidence matches `Connection reset`
- evidence matches `timed out`
- evidence matches `rate.?limit`
- evidence matches `provider_cooldown`

Diagnostics:

- `row_history`: same signature retried before? how many times?
- `route_health`: is the provider's breaker open (then wait, do not requeue)?

Allowed actions:

- `requeue_row` [safe-write] when retry budget not spent and the same signature has not failed twice (args: reason: transient <class>)
- `file_decision_request` [safe-write] when the same transient signature failed twice already (args: options: wait for provider | switch route | cancel)

Verification: the requeued run gets past the failing step (deadline 90 min).

Escalation: the same transient failure repeats: it is not transient

Never:

- requeue a third time on the same signature
- tools refused for this class: `dispatch_fix`, `merge_branch`

## `stale_base`: Head cannot merge into its target (stale base, merge conflict)

Severity: **medium**.

Seen: 2026-11-02: row 01a19562-f835 'stale_base for 7.9h ... merge conflict with deploy/integrate-20261017 in hive/workers/doctor.py; newer row 01a19f6d (claimed)'; 01a19dc2 merge_pass blocked 'conflict hive/workers/doctor.py'

Symptoms:

- `doctor_next.reason` in `stale_base`
- evidence matches `merge conflict`
- evidence matches `conflict [^ ]+\.(py|rs|c|h|toml|sh)`
- evidence matches `cannot merge into its target`

Diagnostics:

- `row_detail`: siblings: is a newer row (continuation, merge-pass continuation, -rN branch) live or done for the same task?
- `git_ref_info`: how far behind the target; is the head already contained in it?

Allowed actions:

- `reclassify_cancel` [safe-write] when a newer row carries the same task and is claimed/running/done (args: superseded_by=<that row id>)
- `file_decision_request` [safe-write] when no newer row and no continuation in flight (args: options: rebase by hand | cancel as superseded | dispatch a rebase continuation)

Verification: row cancelled with superseded_by, or a continuation delivers a head that merges cleanly (deadline 240 min).

Escalation: the head cannot merge into its target: cancel it as superseded or rebase it by hand

Never:

- requeue the same stale head (it conflicts again)
- resolve the conflict itself
- tools refused for this class: `requeue_row`, `merge_branch`

## `merge_pass_infra_blocked`: Merge pass blocked by infrastructure, not by the code

Severity: **high**.

Seen: 2026-11-02: merge-pass unblock work for 'cargo: command not found' on the runner PATH and pytest collection errors ('base suite could not run (exit 2)'); 2026-11-01 HYDRA env drift: base failed 28 tests, 'mcp_bridge requires mcp>=2,<3; found 1.30.0'

Symptoms:

- evidence matches `cargo: command not found`
- evidence matches `base suite could not run`
- evidence matches `exit 2\)`
- evidence matches `collection error`
- evidence matches `ModuleNotFoundError`
- evidence matches `requires [a-z_-]+>=`
- evidence matches `command not found`

Diagnostics:

- `merge_pass_decision`: decision blocked/waiting, and whether the BASE alone fails the same way
- `host_health`: which runner host; is it the build host that drifted?

Allowed actions:

- `retry_verification` [safe-write] when a one-off (the same base passed earlier today)
- `file_decision_request` [safe-write] when the base itself cannot run its suite on the runner (args: options: fix the runner environment | run the gate on another host | merge by hand after a manual suite)

Verification: the next merge-pass record on this head is not the same infra failure (deadline 120 min).

Escalation: the merge pass cannot run the suite on its runner (environment, not code): fix the runner or run the gate elsewhere

Never:

- dispatch a code fix for an environment failure
- mark the gate passed
- tools refused for this class: `dispatch_fix`, `merge_branch`

## `merged_tree_broken`: The merged tree does not compile or fails tests the base passes

Severity: **high**.

Seen: 2026-11-02: workdir-exec merge 39229dc broke 31 existing tests -> rework dispatched; vb merged tree failed 7 of its own tests -> rework; 2026-10-31 'cargo: custom build command for ring v0.17.14 failed'

Symptoms:

- evidence matches `merged tree`
- evidence matches `new_failing`
- evidence matches `merged_failing_count`
- evidence matches `did not compile`
- evidence matches `error\[E[0-9]+\]`
- evidence matches `could not compile`

Diagnostics:

- `merge_pass_decision`: new_failing names: failing on the merged tree but not on the base
- `row_history`: is a rework already in flight?

Allowed actions:

- `dispatch_fix` [safe-write] when new failures are named, the base passes, and no fix is open (args: objection: the failing test names / compiler error, one line)
- `file_decision_request` [safe-write] when the base also fails (not this branch's fault) or the fix cap is spent (args: options: fix base first | rework | cancel)

Verification: a later head on the row passes the merged-tree gate (deadline 360 min).

Escalation: the merged tree breaks tests the base passes: rework or cancel

Never:

- merge a tree with new failures
- edit tests to make them pass
- tools refused for this class: `merge_branch`, `requeue_row`

## `continuation_cap`: Continuation cap reached (automatic continuations exhausted)

Severity: **medium**.

Seen: 2026-11-02: row 01a19dc2-9e63 merge_pass 'operator: 2 automatic continuations already filed for this branch (cap 2); a human must take over'

Symptoms:

- `doctor_next.reason` in `continuation`
- evidence matches `continuations already filed`
- evidence matches `cap 2\)`
- evidence matches `a human must take over`
- evidence matches `continuation .* has not delivered`

Diagnostics:

- `row_detail`: the continuation rows (siblings): delivered, claimed, failed?

Allowed actions:

- `reclassify_cancel` [safe-write] when a continuation delivered the work (it is done or merge_ready) (args: superseded_by=<the continuation>)
- `file_decision_request` [safe-write] when no continuation delivered (args: options: take it over by hand | cancel | rerun once more with a stronger author)

Verification: the original row is cancelled, or the orchestrator answered (deadline 240 min).

Escalation: a doctor continuation has not delivered and the cap is spent: cancel or rerun it by hand

Never:

- file a third continuation
- tools refused for this class: `requeue_row`, `dispatch_fix`

## `obsolete_merged`: Obsolete: the work is already merged elsewhere

Severity: **low**.

Seen: 2026-11-02: 12 needs-review rows whose commits were all ancestors of their base were cancelled with a reason; 5 obsolete approved_mergeable rows cancelled

Symptoms:

- `doctor_next.reason` in `obsolete_merged`, `obsolete_superseded`, `nothing_delivered`
- evidence matches `already merged`
- evidence matches `ancestor of`
- evidence matches `merged elsewhere`
- evidence matches `superseded by`

Diagnostics:

- `git_ref_info`: is the head contained in the target (git-proven merge)?

Allowed actions:

- `reclassify_cancel` [safe-write] when git proves the head is in the target, or a newer done row carries it (args: superseded_by='' when git-proven, else the newer row)

Verification: the row is cancelled with its record kept (deadline 60 min).

Escalation: the row looks merged but git cannot prove it: confirm and cancel

Never:

- cancel without git proof or a superseding row
- tools refused for this class: `requeue_row`, `merge_branch`

## `duplicate_fixers`: Two fixer/continuation jobs on one head

Severity: **medium**.

Seen: 2026-11-02: doctor continuation 01a19f66 and merge-pass continuation 01a19f6d both claimed on the same branch family (parent 01a19dc2)

Symptoms:

- evidence matches `merge-pass continuation`
- evidence matches `continuation 01[0-9a-f-]+ \(claimed\)`

Diagnostics:

- `row_detail`: siblings: two non-terminal fix/continuation rows on the same task slug

Allowed actions:

- `reclassify_cancel` [safe-write] when the evidence names two live fixers on one head: cancel the NEWER one, superseded_by the older (it holds the claim longer) (args: row_id=<the newer duplicate, must be in scope>, superseded_by=<the older>)
- `post_note` [safe-write] when the duplicate is not in scope (args: text: name both rows)

Verification: one fixer left on the head (deadline 60 min).

Escalation: two fixers work one head: keep one

Never:

- cancel both
- cancel a row outside scope
- tools refused for this class: `requeue_row`

## `deploy_needed`: Code merged but not deployed

Severity: **low**.

Seen: 2026-11-02: 'doctor author-gap fix MERGED (not deployed)'; graeae-hive integrate 81afbc8 not deployed; the deploy batch was held for lane B's evening publish

Symptoms:

- evidence matches `not deployed`
- evidence matches `merged, not deployed`
- evidence matches `deploy needed`
- evidence matches `awaiting deploy`

Diagnostics:

- `board_summary`: how many rows wait on the same deploy

Allowed actions:

- `deploy_service` [gated] when always a proposal: deploys are the orchestrator's (args: service, ref, reason)
- `post_note` [safe-write] when a deploy window is already announced

Verification: the orchestrator acknowledged the proposal (deadline 480 min).

Escalation: merged code is waiting for a deploy window

Never:

- deploy
- restart a PYTHIA service
- tools refused for this class: `restart_worker_daemon`, `merge_branch`

## `strong_review_truncated`: Strong review ran out of tokens (finish_reason=length)

Severity: **medium**.

Seen: 2026-11-02: 5 of 5 Muse truncations on the board (row 01a1988a, 102 KB diff: 8190 reasoning tokens, EMPTY content); live row 01a1988f strong_review_truncated after 6 Muse attempts

Symptoms:

- `doctor_next.reason` in `strong_review_truncated`
- evidence matches `finish_reason=length`
- evidence matches `truncated; meta/`
- evidence matches `ran out of tokens`

Diagnostics:

- `row_history`: strong_review.tried: how many attempts, which families, all 'truncated'?
- `route_health`: is another strong family's breaker closed and under its spend cap?

Allowed actions:

- `request_review` [safe-write] when another strong family (deepseek off-peak, xai, openai) is not the author's family and its route is closed (args: family=<other strong family>, split=true when diff_bytes > 60000)
- `file_decision_request` [safe-write] when every strong family was tried or is the author's (args: options: raise the route token budget | pick reviewer route | split the change)

Verification: review_state.strong_review.state leaves 'truncated' (a verdict recorded or a new attempt in flight) on the same head (deadline 120 min).

Escalation: every strong review of this head ran out of tokens: raise the route's budget, pick another reviewer, or split the change

Never:

- treat a truncated reply as an approval
- re-ask the same route with the same budget
- merge without a strong verdict
- tools refused for this class: `merge_branch`, `requeue_row`

## `split_required`: Diff too large to review even in chunks

Severity: **medium**.

Seen: 2026-11-02: row 01a19a28-8cc4 (amd64-kernel-t2) split_required: 1634109 diff bytes > hard cap 600000; the 1.6 MB was the branch behind its base plus renames, its own work was 10,989 bytes; cancelled as superseded by a newer branch

Symptoms:

- `doctor_next.reason` in `split_required`, `too_large`
- evidence matches `split_required`
- evidence matches `diff bytes > hard cap`
- evidence matches `cannot be reviewed even in chunks`

Diagnostics:

- `git_ref_info`: how far behind its target is the head? A stale base inflates the diff
- `row_detail`: sizes{}: is most of the size vendored/upstream patches or renames?

Allowed actions:

- `reclassify_cancel` [safe-write] when a newer row carries the same task and is live or done (args: superseded_by=<newer row id from the evidence siblings>)
- `file_decision_request` [safe-write] when no superseding row (args: options: rebase onto target then re-review | split the branch | provenance review of vendored files)

Verification: the row is cancelled with superseded_by, or a decision request is open (deadline 60 min).

Escalation: the diff cannot be reviewed: split the branch, rebase it, or accept a provenance review of the vendored part

Never:

- review a truncated diff
- approve by provenance without the orchestrator
- tools refused for this class: `merge_branch`, `requeue_row`

## `review_advanced_branch`: A review job changed the author branch (reviewed head != delivered head)

Severity: **high**.

Seen: 2026-11-02: row 01a19dc0-df9c review_overreach (changed a test file on the author branch); 01a19a28 'approved, but the review job advanced the branch: reviewed head 5ec65cf3e343 differs from delivered head 422e87c8d8a2'

Symptoms:

- evidence matches `review job advanced the branch`
- evidence matches `review_overreach`
- evidence matches `reviewed head [0-9a-f]+ differs from delivered head`

Diagnostics:

- `row_detail`: review_head_match.verdict and the files the review touched
- `git_ref_info`: is the delivered head a descendant of the reviewed head?

Allowed actions:

- `request_review` [safe-write] when the delivered head is the author's work and only the review's own change is extra: review the delivered head again (args: family=<strong non-author family>)
- `file_decision_request` [safe-write] when the review changed code the author did not write (args: options: revert the review commit | accept it and re-review | cancel)

Verification: a strong verdict names the delivered head (deadline 180 min).

Escalation: a review job wrote to the author branch: confirm the branch tip before merging

Never:

- count the approval for the delivered head
- merge the advanced tip
- tools refused for this class: `merge_branch`

## `reviewer_family_conflict`: Reviewer family equals author family

Severity: **medium**.

Seen: 2026-11-01: DeepSeek reviewed DeepSeek-authored work (request_changes treated as advisory); the doctor starved of a strong non-author reviewer until NVIDIA_API_KEY was added

Symptoms:

- `doctor_next.reason` in `no_strong_reviewer`
- evidence matches `family == author family`
- evidence matches `same family as the author`
- evidence matches `no strong cross-family reviewer`

Diagnostics:

- `row_detail`: review_state.author_family vs strong_review.family
- `route_health`: which non-author strong families are healthy

Allowed actions:

- `request_review` [safe-write] when a strong family other than the author's is healthy (args: family=<not the author's>)
- `file_decision_request` [safe-write] when no other strong family is configured (args: options: enable another reviewer route | accept advisory review | cancel)

Verification: a verdict from a family != author_family on the delivered head (deadline 180 min).

Escalation: no strong cross-family reviewer is configured for this row

Never:

- count a same-family verdict toward the quorum
- tools refused for this class: `merge_branch`

## `route_breaker_open`: Review route breaker open (rate limit, credit, auth, overload)

Severity: **low**.

Seen: route_breaker deployed 2026-11-02; no live trip recorded that day. 'meta-muse: busy 1/1' held reviews back 128 of 172 sweeps (saturation, not a breaker)

Symptoms:

- `doctor_next.reason` in `strong_review_waiting`, `strong_review_failed`, `strong_review_cooldown`
- evidence matches `breaker open`
- evidence matches `route [a-z0-9.-]+ skipped`
- evidence matches `insufficient credits`
- evidence matches `busy [0-9]+/[0-9]+`

Diagnostics:

- `route_health`: which breaker is open, its class and until

Allowed actions:

- `request_review` [safe-write] when another strong family's route is closed (args: family=<healthy strong family>)
- `post_note` [safe-write] when the breaker closes on its own soon (rate limit, quota with a reset time) (args: text: which route, until when)
- `raise_spend_cap` [gated] when credit/budget class: proposal only (args: route_id, reason)

Verification: a review attempt starts on another route, or the breaker half-opens (deadline 120 min).

Escalation: the strong review route is saturated or broken: pick another reviewer route or raise its concurrency

Never:

- change keys
- raise spend caps itself
- tools refused for this class: `merge_branch`, `change_key`

## `no_fixer_available`: Strong request_changes with no usable fixer

Severity: **medium**.

Seen: 2026-11-02 live: rows 01a19ea7, 01a19cc5 'no fixer usable now for fix 3/3 (MiniMax tight, DeepSeek peak, Codex rung off)'

Symptoms:

- `doctor_next.reason` in `request_changes`, `no_fixer_available`
- evidence matches `no fixer usable now`
- evidence matches `Codex rung off`

Diagnostics:

- `row_history`: how many fix rounds ran; did each objection get addressed?
- `route_health`: when does the DeepSeek peak or MiniMax window end?

Allowed actions:

- `post_note` [safe-write] when a fixer window opens within ~2 h (DeepSeek off-peak, MiniMax reset) (args: text: the window and that the doctor retries then)
- `dispatch_fix` [safe-write] when a fixer route is usable now and the fix cap is not spent (args: objection: the verified blocking finding, one line)
- `file_decision_request` [safe-write] when fix cap spent (3/3) or no window soon (args: options: enable the Codex rung | name a fixer model | cancel)

Verification: a fix child claims, or the decision request is answered (deadline 180 min).

Escalation: enable the Codex rung (HIVE_DOCTOR_AUTHOR_GAP_CODEX=1), name a fixer model, or cancel the row

Never:

- dispatch a fixer of the reviewer's own family
- exceed the fix-round cap
- tools refused for this class: `merge_branch`, `raise_spend_cap`

## What the doctor can NOT do

- **Merge to a protected or release branch.** The merge pass and the orchestrator merge. The supervisor can only propose merge_branch.
- **Deploy, or restart PYTHIA services (bus, doctor, MNEMOS).** Deploy windows are announced by the orchestrator; a restart can drop in-flight work. deploy_service is a proposal.
- **Restart a worker daemon or touch a host.** Orchestrator-only, by exact PID, only when the host is idle. restart_worker_daemon, drain_worker and trigger_reaper are proposals.
- **Delete data (rows, branches, workspaces, files).** Cancellation keeps the record; deletion is irreversible. delete_data is a proposal.
- **Touch RiskyEats / lane B rows.** Another lane owns them. Lane-B rows are refused before any model call and never in scope.
- **Spend beyond its caps or change keys.** The supervisor has its own daily cap and call rate; raise_spend_cap and change_key are proposals.
- **Run a shell command or emit code.** The model emits a JSON plan naming catalog tools; deterministic code validates and runs it.
- **Act on a row outside the invocation's scope.** Every row id in a step must be the row (or cluster) it was asked about; ids copied from evidence text are refused.

## Tool catalog

| tool | risk | per-day cap | preconditions | primitive |
| --- | --- | --- | --- | --- |
| `board_summary` | read | - | - | doctor_closure.backlog_stats over the cycle's board snapshot |
| `row_detail` | read | - | in_scope | doctor._chain_job + supervisor evidence bundle |
| `row_history` | read | - | in_scope | doctor_remediation.audit_events + review_state.strong_review.tried |
| `doctor_log_tail` | read | - | - | doctor_status.ACTIVITY last_actions |
| `host_health` | read | - | - | doctor._list_agents (heartbeat metadata) |
| `merge_pass_decision` | read | - | in_scope | row result.merge_pass |
| `route_health` | read | - | - | route_breaker.Breakers.record + DoctorReviewer.spent_today |
| `git_ref_info` | read | - | in_scope | doctor_head_match.mirror_checkout + is_ancestor_or_same |
| `requeue_row` | safe-write | 10 | in_scope, not_lane_b, status_in:failed,needs-review, retry_cap_ok, row_unchanged | doctor._remediate_reclassify(status=queued) |
| `reclassify_cancel` | safe-write | 10 | in_scope, not_lane_b, status_in:failed,needs-review,queued, superseded_or_merged, row_unchanged | doctor._remediate_cancel_with_fields(expected_result_fields) |
| `dispatch_fix` | safe-write | 6 | in_scope, not_lane_b, status_in:needs-review, no_fix_in_flight, row_unchanged | doctor_author_gap Runner (fix_spec + pick_fixer + submit_job_spec) |
| `request_review` | safe-write | 10 | in_scope, not_lane_b, status_in:needs-review, family_not_author, route_closed, row_unchanged | doctor.doctor_reviewer() (DoctorReviewer plan + queue) |
| `retry_verification` | safe-write | 6 | in_scope, not_lane_b, status_in:needs-review, row_unchanged | doctor_remediation._request_verify |
| `post_note` | safe-write | 30 | in_scope_or_empty | doctor.broadcast_doctor_message(topic=doctor.supervisor) |
| `file_decision_request` | safe-write | 20 | in_scope, not_lane_b | doctor.broadcast_doctor_message(topic=orchestrator.coordination) |
| `drain_worker` | gated | - | - | POST /v1/admin/hosts/{host}/maintenance {"drain": true} (worker writes ~/.config/hive-worker/drain) |
| `undrain_worker` | gated | - | - | none |
| `restart_worker_daemon` | gated | - | - | none |
| `trigger_reaper` | gated | - | - | POST /v1/admin/hosts/{host}/maintenance {"reap": true} (worker runs ncz-scratch-reaper --apply) |
| `deploy_service` | gated | - | - | none |
| `merge_branch` | gated | - | - | none |
| `delete_data` | gated | - | - | none |
| `raise_spend_cap` | gated | - | - | none |
| `change_key` | gated | - | - | none |
