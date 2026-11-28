# Disposition rules: superseded work and worker/daemon faults

Two classes recur every few hours in production. Both used to be read as "the
author failed, ask it again", which is what built the rework chains
(`request_changes -> r1 -> r1-r1 -> ...`). These are the two rules that end
them. Both live in `hive/cp/disposition.py`, both decide from facts the runner
supplies in `hive/cp/runner.py`, and both record a decision only (`dry_run`):
every loop keeps its `off` / `dry_run` / `live` mode and nothing acts on a bus,
a forge or a host.

| Triage class | Action | Tier | Owner | Decided from |
|---|---|---|---|---|
| `superseded_by_merged` | `close_with_evidence` | automatic | disposition | `head_merged_into_target` **true**, or `newer_row_state` terminal on the same `head_branch` root |
| `worker_daemon_fault` | `requeue_elsewhere` | automatic | worker | the result says the author never ran (see below) |

Neither rule replaces a row's other classes. A row that is proven superseded is
closed with the proof; a row whose run never reached the author is re-offered.
Anything else is decided exactly as before: with no provenance fact and no fault
signal both rules are inert.

## Rework chains: `superseded_by_merged`

The doctor reworks a branch that is already in its target (or already replaced
by a newer row) because the row alone does not say so. The rule reads two facts:

* **`head_merged_into_target`** — the row's `head_sha` is an ancestor of the
  lane target. Only the runner can answer it, so it is an injectable
  `ancestor_check(sha, target) -> bool` callable on the tick
  (`hive.cp.runner.tick(..., ancestor_check=...)`). **Unset is unknown**: the
  fact stays `None`, the rule stays inert and no git call is ever made from the
  tick. A check that raises is logged and treated as unknown.
* **`newer_row_state` / `superseded_by_job`** — a newer row on the same branch
  root (`branch_root()` strips every `-rN` suffix, so `hv/x`, `hv/x-r1` and
  `hv/x-r1-r1` share one root) whose state is terminal (`merged`, `deployed`,
  `closed`). A newer row that is still being authored is not evidence.

`head_merged_into_target` **false** never closes a branch, and neither does an
unknown fact: a legitimately unmerged branch keeps its ordinary decision.

Evidence on the decision: `{"head_merged_into_target": true}` or
`{"newer_row_state": "merged", "superseded_by_job": "<id>"}`.

A row already `merged` keeps its deploy answer: the rule can never close the row
that proves the merge.

## `worker_daemon_fault`

The author never ran, so retrying the *author* was always the wrong answer.
`daemon_fault_evidence(text, total_cost=...)` recognises two shapes:

| Shape | Is a daemon fault | Why |
|---|---|---|
| `cancel not confirmed ... daemon did not acknowledge session/cancel` | yes | the session never ended: no author turn happened |
| `no review chunks were generated` with `total_cost` 0 (or no cost field) | yes | nothing was produced and nothing was spent |
| `no review chunks were generated` with `total_cost` > 0 | **no** | the author ran and spent money: this is the author's failure |
| `total_cost` unknown, text is the empty review | no | not proof either way |

The decision is `requeue_elsewhere`, tier automatic, owner `worker`, with:

* `failed_hosts` — the claiming host (the placer's existing semantics: the row
  is never re-offered to a host it failed on);
* `host_faults_1h` — worker/daemon faults the claiming host hit inside
  `DAEMON_FAULT_WINDOW_S` (one hour), this row included, counted per row;
* `quarantine_candidate: true` when that count reaches
  `HIVE_DAEMON_FAULT_QUARANTINE_THRESHOLD` (default 2).

`quarantine_candidate` is a **report in the decision record**, not a host
change: the pool manager owns `host_caps`, and this rule never writes it.

The claiming host comes from `claimed_host` when the row carries it, else from
the claim urn `urn:agent:<kind>:<host>:<session>` (`claimed_by`, falling back to
`claimed_agent`) — the same shape `host_from_urn` reads in the placer and
`_host_from_urn` reads in the harness; the parsed host is lowercased. A urn
that is not that shape yields **no host**: the row is still requeued, but it is
not counted against a host, because attributing a fault to a guessed machine
would quarantine an innocent one.

A daemon fault does not spend the author's attempt budget (`attempts` does not
gate the rule): the row is re-offered whatever its author ladder says.

## Lifecycle mapping

A failed row whose result carries a daemon fault is mapped to `authoring`
instead of `closed` (`hive/cp/lifecycle.derive_lifecycle_state(..., worker_daemon_fault=True)`):
it is waiting for its re-offer on another host. The job's *status*, and every
other status's mapping, is unchanged.

## Where to read the decisions

```sh
curl -s 'http://<bus-host>:5005/v1/cp/decisions?loop=disposition&limit=20' \
  | jq '.decisions[] | select(.action == "close_with_evidence" or .action == "requeue_elsewhere")'
```

`outcome.evidence` carries the proof (the ancestry flag or the newer row) or the
fault (`kind`, `claimed_host`, `host_faults_1h`, `failed_hosts`,
`quarantine_candidate`).

Tests: `tests/cp/test_disposition_superseded_faults_20261104.py` (the rules and
their negatives) and `tests/cp/test_runner_superseded_faults_20261104.py` (the
runner wiring with a fake bus and an injected `ancestor_check`).

## Doctor retirement: dead-letter and protection-violation remediation (2026-11-08)

The retired `zc-doctor` handled two classes nothing else owned. Both are now
disposition-loop actions: decided in `hive/cp/disposition.py`, executed through
`hive/cp/live_registry.py` (`bus_client` port, fakes in the tests), double
guarded, lane-B excluded, gated by `HIVE_CP_LIVE_ACTIONS_DISPOSITION` and the
loop cooldown, `dry_run` until the orchestrator enables them, and every
decision carries its evidence (recorded on the row by `live_executor._record`).

| Legacy function | Rule | Actions | Decided from |
|---|---|---|---|
| `handle_dead_letter_queue` (`DLQ_APPLY=1`) | `dead_letter_remediation` | `resubmit_dead_letter`, `remove_dead_letter`, `dlq_needs_review` | a dead-letter row that is not lane B and not an owner-protected kind/project |

Dead-letter verdicts, in order:

* an unschedulable decline (`DLQ_UNSCHEDULABLE_PREFIXES`) -> `remove_dead_letter`
  (the row can never run; the bus's operator grant is the gate);
* a transient/infrastructure failure (`DLQ_TRANSIENT_RE`) -> `resubmit_dead_letter`
  **while the submitter's retry budget allows an attempt**, else
  `dlq_needs_review`: the row is re-tagged `failed` for a human, never re-run on
  the submitter's behalf and never purged;
* anything else -> `dlq_needs_review` ("unclassified"). The doctor re-tagged
  rather than guessed; so does this rule.

An unreadable `max_retries` is *not* a spent budget (the field is read as
unreadable, and the row is resubmitted -- the doctor's own reading); a readable
zero or a spent count is.

| Legacy function | Rule | Action | Decided from |
|---|---|---|---|
| `handle_protection_violation` | `protection_violation` | `remediate_protection_violation` | a finished attempt with no commits whose `failure_reason` IS `protection_violation`, or whose text carries the doctor's marker `driver modified another session's checkout: <path>` |

The predicate is exact on purpose: a row that merely mentions a
`protection_violation` policy in unrelated error text is not a violation. The
handler purges the empty row, then re-dispatches the same job with
`failed_hosts=[offending host]`, so the next attempt is never offered to the
machine that touched another session's checkout. With no provable host (an
unparseable claim) it purges and **refuses** the re-dispatch rather than
guessing. The cap is `HIVE_CP_PROTECTION_MAX_RETRIES`.

Lane B is one rule for every handler and every disposition rule:
`disposition._lane_b_row` (the explicit flag, `bus_client.exclusion_reason`, and
the repo name parsed from `owner/repo`, `repo.git`, a git URL or an SSH remote
against `riskyeats`/`etlantis`/`calliope`). `live_registry` imports it instead of
keeping a second copy, so the floor and the rules can never disagree.

### Retirement coverage

`hive.cp.retirement.parity_report` counts a decision as coverage only when its
action has a handler **and** the loop's allow-list carries it. A registered
handler on a loop whose allow-list omits the action (or a loop with no list) is
not coverage: the legacy row is still doctor-only, and the gate stays closed.

## The failed backlog: every failed row ends acted, closed or asked (2026-11-11)

Measured on the bus: 64 rows in `status=failed`, 40 of them labelled
`reviewer_unavailable` while the result tail said the author's model provider
failed (or was unreachable, or refused the context), the finalizer could not
commit, or the review diff was over zoder's limit. Nothing acted on any of them.
Five defects, each with its fix:

| Root cause | Where | Fix |
|---|---|---|
| `failure_classes.remedy` (`retry_author`, `resubmit_review`, `retry_once`) only feeds `alerts.failure_class_summary`; no loop ever executed those remedies, and `class_remedy` never forms a class from `closed` rows (timeout 0) | `hive/cp/alerts.py`, `hive/cp/class_remedy.py` | the executing stage is `hive/cp/orphan_failures.py`; the alert names what the stage does |
| `loop_outcome.classify` read `no commits on top of base` as `empty_diff` (parked for ever) or the teardown label `author_failed` whatever the tail said | `hive/workers/loop_outcome.py` | `proven_cause`: `provider_failed`, `daemon_fault`, `finalizer_error`, `push_rejected`, `review_too_large`, and a reviewer timeout / truncated diff as `reviewer_unavailable`; the proof beats the label |
| the orphan stage's population excluded children (`parent_job_id`) and report rows: 23 fix-round children and 10 reports had no owner | `hive/cp/orphan_failures.py` | every failed row that is ours; a report only while its parent is open in the listing (settled parents are the review timers') |
| the v2 table's parks (R3 `delivery_integrity_check_failed`, six rows) matched first every tick and spent the stage cap (`HIVE_CP_V2_RULES_PER_TICK`=3) on parks nothing executes, so the stage never ran for the rows behind them | `hive/cp/runner.py::decide_disposition` | only a release (`requeue_elsewhere`) spends the cap |
| `resubmit_orphan_failure` is not on `HIVE_CP_LIVE_ACTIONS`: the eight rows the stage did decide were refused | runner env | **operator:** add `resubmit_orphan_failure` to `HIVE_CP_LIVE_ACTIONS`; set `HIVE_CP_LIVE_ROUTE_CHANGE=1` so a `provider_failed` resubmit avoids the model route that failed |

The judge (`hive/cp/decision_logic.py`) was not the blocker: a failed row's
engine answer is `terminal, wait`, never a question, so nothing reached it. It
WAS a trap for the fix: rule 3 (`job_closed`) answers any question about a
failed job at once, so a `needs_human` question about a failed row would have
evaporated. A question whose rule starts with `orphan_failure:` is now escalated
to the named human (`HIVE_DECISION_HUMAN`) with a deadline; the default action at
the deadline cancels the row with the evidence (`decided_abandon`).

### The stage's table (`hive.cp.orphan_failures`)

| class | decision |
|---|---|
| `provider_failed`, `provider_credits_exhausted`, `daemon_fault`, `author_failed`, `timeout`, `crash`, `killed_by_signal` | `resubmit_orphan_failure` under the auto cap (2) and the submitter's budget, never on the failed host; `provider_failed` and `provider_credits_exhausted` (the provider answered HTTP 402, its credit is spent; 2026-11-12) also name `avoid_models` (the route) |
| `reviewer_unavailable` (a reviewer timeout / truncated diff) | `wait` through the backoff, then the resubmit |
| `clone_failed`, `clone_transport_error`, `suite_unmeasurable`, `loop_unresolved`, `review_push_failed` | ONE resubmit elsewhere, then a question (a report child: its report is closed, its owner loop re-submits) |
| `empty_diff`, `nothing_to_commit` | `close_with_evidence` (`failed_row_<class>`: cancelled with the evidence, branch kept) |
| `ai_attribution_trailer` | a question naming the exact commits; never merged as is |
| `review_overreach`, `finalizer_error`, `push_rejected`, `review_too_large`, `exhausted_request_changes`, local-only commits, a spent budget | a question with the reason |
| `unknown` | a named leave carrying the recorded text (nothing a question could carry) |
| `delivery_integrity_check_failed` | the unpushed-head redo, then the engine's superseded close (a failed row whose head is proven in its target), else the v2 table's R3 park |
| `false_integrity_failure` | `relabel_delivered`: a `delivery_integrity_check_failed` row that WAS a delivery (see below); back to `needs-review` with the proof |
| `approved_unmerged` | leave: the merge train's |

Decision volume: a settled row's unchanged observation (`terminal`, a named
leave or hold, any non-action on a `closed`/`deployed` row) is recorded once per
`SETTLED_OBSERVATION_DEDUP_WINDOW_S` (24 h); an action, a question and a live
row's wait keep the hour. Before this ~8,000 closed rows re-recorded their park
every hour (~500 "new" decisions a tick, the per-tick cap hit every tick).

A dead-letter move the bus did not perform (`not_found`, `skipped_conflict`,
`skipped_retry_budget`) is a failed call (`live_registry.NotMoved`), never an
executed decision: the seen window (`HIVE_CP_DLQ_SEEN_TTL`) used to hide such a
row for six hours while nothing had changed.

Tests: `tests/cp/test_failed_backlog_disposition_20261111.py` over
`tests/cp/fixtures/failed_backlog_20261111.json` (the 64 rows, reduced and
anonymised).

## False integrity failures: a real delivery labelled `delivery_integrity_check_failed` (2026-11-12)

Measured on the bus (105 failed rows, 37 of them `delivery_integrity_check_failed`;
27 with exit 0): the zoder author committed and pushed itself, the worker's
finalizer found nothing left to commit, and the integrity check read the
finalizer's empty commit list against the evidence commits as a contradiction:

```
result.failure_reason = "delivery_integrity_check_failed"
result.exit_code = 0
result.error = "failed with exit 0: loop exited 0 but the run counts as a failure: delivery not verified"
result.delivery_integrity_errors = [
  "integrity contradiction: attribution=nothing_delivered; evidence commits=['<sha>'], finalizer commits=[]",
  "integrity contradiction: evidence commits=['<sha>']; finalizer recorded no commit SHAs",
]
result.commits = ["<sha>", ...]   result.head_sha = result.remote_sha = "<sha>"   result.pushed = true
result.attribution.status = "nothing_delivered"   result.finalizer = {status: nothing_to_commit, commits: []}
```

The worker line is fixed separately; the already-failed rows get an honest
disposition through the loops, never a hand edit. The stage's cause
`false_integrity_failure` (`hive.cp.orphan_failures.cause_of`) fires only when
BOTH hold:

1. **the shape** (`hive.cp.failure_classes.false_integrity_evidence`, pure):
   exit 0, every integrity error is the finalizer-empty contradiction over the
   same non-empty evidence list, attribution `nothing_delivered` with no
   violation, the finalizer committed nothing, the tree clean (no untracked
   files), and the row's `commits` / `head_sha` / `remote_sha` name the same
   newest commit. Any other finding -- an invalid commit subject, a dirty
   tree, an attribution violation, a finalizer that did commit, a non-zero exit
   -- is a real failure and the shape does not hold;
2. **the branch proof** (`orphan_failures.port_branch_proof`, the merge port the
   unmerged check, the obsolete-delivery check and the merge train read):
   `port.current(repo, head_branch)` IS the evidence commit and
   `port.is_ancestor(repo, <base_sha or refs/heads/base_branch>, <sha>)`. The
   port unable to answer (no `HIVE_MERGE_SSH_HOST`, a transport failure, a
   missing ref) is **unknown**, and unknown never relabels. A definite answer is
   cached 300 s; a tick reads at most `HIVE_CP_RELABEL_PROOFS_PER_TICK` (20)
   uncached proofs. The runner supplies the proof only with
   `HIVE_CP_SUPERSEDED_FROM_PORT=1` (the switch the other port reads use).

The decision is `relabel_delivered` (rule `orphan_failure:false_integrity_failure:relabel`,
tier automatic, matrix key `disposition:orphan_failure:relabel_delivered:automatic`).
In the tick it is the one decision a v2 **park** yields to: the R3 park of such a
row becomes the relabel; every other park and every v2 release stands. The
handler (`live_registry.relabel_delivered`) reclassifies the row to
`needs-review` through the admin API in ONE compare-and-set (`expected_status=failed`
and `failure_reason` still the misread one; a row that moved is `skipped_conflict`,
a `NotMoved` failed call), setting `result.delivered=true`,
`result.head_sha=<evidence commit>`, `result.failure_reason=null` and
`closure_evidence={relabelled_from: delivery_integrity_check_failed, proof:
remote_tip_equals_evidence, head_sha, head_branch, base_ref}`. The reviewer loop
then owns it as a delivered head awaiting review. Lane B is refused, a row no
longer `failed` is refused, an entry without the proof is refused. One decision
per row: the relabelled row leaves the failed population, and a replayed tick
over unchanged rows re-derives the same `(job_id, rule, action)`, which the
recorder dedups and the executor's cooldown holds.

**The window (2026-11-12 07:50Z, live):** the stage decides only the BUS rows the
tick's snapshot carries (the classifier reads `result`, which the lifecycle
reconstruction does not keep), and the base read is the newest 500 jobs. 33 of
95 failed rows (10 of 33 `delivery_integrity_check_failed`) were in that window;
the two rows the port proved were older, had no bus row in the tick, and kept the
bare `terminal` park with no relabel ever decided. Every tick now also reads
`GET /v1/jobs?status=failed&limit=300` once (`runner.read_failed_backlog`,
`HIVE_CP_FAILED_BACKLOG=0` turns it off) and merges it by id into the snapshot
exactly as the review backlog is merged, so every failed row reaches the stage
(`report["failed_backlog"]`: `listed`, `added`, `errors`).

**Operator:** `relabel_delivered` is executable but not permitted until it is on
`HIVE_CP_LIVE_ACTIONS` (the disposition allow-list); until then the tick records
the relabel as a dry-run decision and the row keeps its status.

Tests: `tests/cp/test_relabel_delivered_20261112.py` (the real row relabels with
a proving port; no commits, a moved tip, a dirty tree, an attribution violation,
a non-zero exit and an unavailable port do not; the handler's CAS and refusals;
a replayed tick relabels once).
