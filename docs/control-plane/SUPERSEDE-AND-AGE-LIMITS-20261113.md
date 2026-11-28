# Supersession proofs and hard age limits (2026-11-13)

Operator: "The older the backlog gets the higher the risk of the code being superseded. We need a process that
checks for superseded code so we can remove older code from the review chain." and "We cannot have hours long and
days long gaps on review and merge."

Measured the same day (`GET /v1/cp/lifecycle`): `awaiting_review` 52 rows (oldest 157 h, SLA 2 h),
`review_changes_requested` 50 (43 h), `merge_ready` 70 (50 h, SLA 1 h), `stale_approval` 9 (15 h). The merge train
moved about 34 rows/h out against about 44/h in. The head of the line moves; the old tail is stuck, and that tail is
where superseded code sits.

This runs inside the existing `closure_sweep` loop (no new loop). The pure half is `hive/cp/supersede.py`; the
sweep wiring and the live handlers are in `hive/cp/closure_sweep.py`.

## The proofs

All deterministic, no LLM. Every git fact comes through one seam (`supersede.GitFacts`) over the `run_git(repo,
*args)` port the merge train already uses (`SshMergePort`; only commands the repository host's forced command
accepts, nothing new on ARGONAS). Each proof returns `{kind, evidence}` or nothing. A fact that cannot be read
(clone unreachable, transport error, unknown object) fails open: the row stays and one parked decision
(`closure_sweep:supersede_unavailable`) records the reason.

| kind | proof | acts as |
|---|---|---|
| `already_in_target` | The head is an ancestor of the target tip, or every file changed between merge-base and head has the same blob at the target tip (a path that differs, or a delete the tip does not have, refutes it) AND `git merge-tree --write-tree` of head into tip equals the tip's tree (this second check catches a rename whose old path the target still holds). A head whose tree equals its merge base changes nothing (`via: no_net_change`). | close |
| `already_in_lane_target` | (2026-11-14) The `already_in_target` test made against the LANE's configured target (`Lane.target`, one concrete branch) for a row whose OWN base cannot be proved against: a base no lane merges into (`supersede_target_not_lane`) or a retired base (`supersede_stale_target`) (live: 9 cix-installer rows based on `main` / integration lines, the lane merging into `ARGONAS`). **Never for a row whose own base IS a valid lane target and the proof against it was refuted** (a backport / cherry-pick row for `release/x` whose change is in `main` but not in `release/x` has not reached its base; closing it would release its dependents as satisfied). Never for a self-target or invalid target; evidence names `target_branch` / `lane_target` (the tip the close re-reads) and `own_target`. **Gated four ways, see "The lane kind's gates" below.** | close |
| `newer_sibling` | Another non-closed delivered row on the same repo and target, delivered later, whose changed-file set is a superset of this row's AND whose head contains this row's head (`via: tip_contains_head`) or has identical blobs for every file this row changed (`via: same_blobs`). The sibling must be in an eligible state and at least as far along the chain (below). Newest 12 siblings are compared. | close |
| `merged_via_tip` | The head is inside the branch's current tip and the tip is inside the target. | close |
| `on_branch_tip` | The head is inside the branch's current tip, the tip is not merged, and a newer open row delivers exactly that tip (the closure sweep's existing `superseded_on_branch`, now for every review-chain phase). | close |
| `base_stale` | `git merge-tree --write-tree` conflicts with the target AND the row is older than `HIVE_CP_STALE_BASE_AGE_S`. Classification only. | refresh onto the current base, never a close |

Order per row: branch-tip proofs, `already_in_target`, `newer_sibling`, then `already_in_lane_target` for a row still unproved; the conflict check runs only for a row no
proof closes and old enough to need it. A close that proves nothing is never emitted.

Swept phases: `awaiting_review`, `review_changes_requested`, `stale_approval`, `merge_ready`, `stale_base`, for
delivered rows (bus status `needs-review` or `done`). Report children (`review:`, `verify:`, `triage:`), rows with
no head, and **lane B rows (riskyeats, etlantis, calliope) are never examined**: no git call, no decision. Lane B is
matched by PREFIX in the repo, branch, project and the start of the description (`riskyeats-v2`, `etlantis_core`,
`RiskyEats.git`, `ncz-os/riskyeats`, `calliope-engine` all hit; `myriskyeats` and `riskyeating-notes` do not), by ONE
predicate, `hive/core/lane_b.py`, used by the client pass, the close handlers and the bus.

### Which head, which siblings (review of 2026-11-13)

- **The row's own delivered head.** The lifecycle's `head_sha` is the live branch tip for the newest delivered row
  of an unmerged branch, which after a force-push or a reused branch name is somebody else's commit. The backfill now
  keeps the job's own recorded head as `own_head_sha`; every proof is made at it. When it differs from the judged
  head it must be an ancestor of it, else the row is parked (`closure_sweep:supersede_head_mismatch`). A row with no
  `own_head_sha` (before its first backfill after the deploy) is parked the same way; the first tick after a deploy
  therefore parks every row once.
- **Peers are compared at THEIR OWN delivered head too.** The superseding sibling and the branch-tip owner are
  judged at the live branch tip like any row, so after a force-push they could stand for somebody else's commit. A
  peer is compared at its `own_head_sha`, and skipped when it has none, when the repository does not have it, or when
  it is not inside the peer's judged head. The bus requires the proof's `sibling_head` / `branch_tip` to be one of the
  superseding row's own recorded heads, and the row to be in the same repository and not lane B.
- **The target must be a lane target, and not the row's own branch** (first live tick, 2026-11-13: job 01a1cde3 had
  `base_branch == head_branch`, so "the head is in the target tip" was trivially true of any row whose own branch
  advanced). A row whose target is its own branch is parked `closure_sweep:supersede_self_target`; one whose target is
  not a branch its repository's merge lane merges into (`merge_lanes` targets, globs allowed; no lane read = every row
  parked, the safe way for a broken wiring to fail) is parked `supersede_target_not_lane`; one whose target ref does
  not exist in the repository (a retired integration branch) is parked `supersede_stale_target`, with the repo and
  the ref as evidence. Each has a CONSTANT reason, a summary count (`self_target`, `target_not_lane`,
  `stale_target`), and is never proved, closed or refreshed. `on_branch_tip` needs a DIFFERENT row that owns the tip
  as its own delivered head: a row whose own later commits advanced its branch is never closed by them.
- **No own head yet.** A row with no `own_head_sha` gets one parked `supersede_head_mismatch` decision, nothing is
  proved or closed, but its age limits (a review, a re-derivation, the merge-ready classification) still apply.
  The ghost-row probe (`ghost_rows.absent_candidates`) now reads rows in the supersession phases that lack the fact
  first, in their own quota of 100 a pass (the general quota stays 25) and not again for an hour, so the tail is not
  blind for hours after a deploy.
- **Peers are structurally checked** (v5). A superseding sibling or branch-tip owner must have the SAME target as the
  row, must not be a self-target row, and must not be the row's fix-round child or parent along `parent_job_id`: a
  fix-round child is parked `supersede_self_target` and can never merge, and the reviewer's fix-round settlement
  cancels the child for its parent, so closing the parent for it would lose the whole work item.
- **A target with revision syntax** (`hv/x~0`, `hv/x^{}`, `@{`, `:` ...) or any other invalid branch name is parked
  `supersede_bad_target`: `rev-parse` resolves it to the row's own tip.
- **Classified rows keep their age limits** (self-target, bad target, stale target, target not a lane): the review
  escalation and the merge-ready classification still run. A refresh or re-derivation is withheld for the self-target,
  bad-target and stale-target rows (a target that is missing, invalid or the row's own branch), not for a row whose
  target merely is not a lane. A row with no `own_head_sha` is never acted on (an action must name the row's OWN
  head; the live tip may be another job's commit); only its classification runs. The undo marker is honoured there too.
- The lanes are read through the input journal (`_load_lanes_recorded`), so the pass replays; the ghost-row probe has
  a wall-clock budget (`HIVE_CP_GHOST_PROBE_BUDGET_S`, default 30 s) checked between probes; the in-memory "no open
  child" set drops entries older than a day and keeps at most 5000.
- **Eligible states and ranks.** Only `awaiting_review` and `in_review` (rank 1), `stale_approval` (2) and
  `merge_ready` (3) can supersede a row, and only a row at least as far along as the one it supersedes: a
  `merge_ready` row is never closed for a sibling or a branch-tip owner still awaiting review. A sibling in
  `review_changes_requested`, `needs_human`, `blocked_infra`, `checking` or `stale_base` supersedes nothing.
  `merged_via_tip` has no owner (the work is in the target) so ranks do not apply to it.
- **Merge train.** A row the merge train took an action on (not a `wait` observation) inside
  `HIVE_CP_SUPERSEDE_MERGE_WINDOW_S` (900 s) is left alone, and the close handler re-reads the target tip and refuses
  (`target_moved`) when it moved since the proof, because a merge in progress changes no bus status.

### What a close does

- `closure_sweep:superseded:<kind>` decision, action `close_superseded_by_proof`: the bus row goes
  `cancelled` with `failure_reason: superseded` and `closure_evidence {reason: "superseded:<kind>", git_proven:
  "supersession proof", kind, head_sha, target_tip | branch_tip | superseded_by + sibling_head, via, files_checked,
  was_status, by}`, compare-and-set on the status the decision saw (`expected_status`). For `newer_sibling` and
  `on_branch_tip` the row also carries `superseded_by_job`, so dependents are re-pointed to the sibling.
- Its open review children (`queued`, `offered`, `claimed`, `running`) are cancelled (and listed in the evidence as
  `review_children`; the list is read per row from the bus, never from the tick's window, and a listing that cannot be
  trusted parks the row instead of closing it) with the same reason, as
  `cancel_superseded_review_child` decisions whose rule is `superseded:<kind>` (that text is the child's
  `failure_reason`). The status guard is what lets the bus cancel a claimed or running child. **A child is cancelled only after its parent's
  close is confirmed**: the child's handler re-reads the parent from the bus and refuses unless it is `cancelled` with
  `closure_evidence.reason` equal to this reason (and not undone). So a refused close (the target moved, lane B, a row
  that moved, the per-tick cap) leaves the review running, and a child whose cancel did not land the same tick is
  followed up on a later one from the closes the loop recorded as executed in the last day, newest first. A parent with
  no open child is dropped for an hour, so the 25 reads a tick walk down the list instead of re-reading the first
  parents for ever. The child's handler also requires the parent's `failure_reason: superseded` and
  `closure_evidence.by` to be the close handler's.
- A `done` row closes the same way. The bus needs to know the new proofs for that: `hive/bus/routers/admin.py`
  `_superseded_done_close` accepts them with the fields each names (`SUPERSEDE_REQUIRED_FIELDS`, pinned equal to
  `supersede.REQUIRED_FIELDS` by a test). **The bus must be deployed with this change before the switch goes `on`,
  or every `done` row's close answers `skipped_done` (recorded as a refusal, nothing written).**
- **Dependents.** A close PROVEN to be in the target (`already_in_target`, `merged_via_tip`) releases queued/offered
  dependents as SATISFIED (the edge is dropped, like a done dependency); a sibling close (`newer_sibling`,
  `on_branch_tip`) re-points them to `superseded_by_job`. No supersession close cascades a `dependency_failed`
  cancel.
- `fields.superseded_by_job` (where dependents are re-pointed) must be the proof's `superseded_by`; a sibling close
  without it is refused, because dependents would otherwise be cancelled or wait for a row that is not the sibling.
- **The bus re-checks the evidence** (it does not trust the caller): the row is not lane B (the shared predicate);
  `head_sha` is one of the row's own recorded heads (`result.head_sha`/`remote_sha`); `target_tip`, `branch_tip`,
  `sibling_head` are full object names; `superseded_by` exists, is a delivery (`needs-review` or `done`) and is not
  the row itself. A refusal is `skipped_done` for a done row and `skipped_conflict` for any other, and nothing
  cascades. The older `superseded_on_branch` proof gets the lane-B check only.

## The hard age limits

Deterministic escalations, evaluated for rows no proof closes. Age is time in the current lifecycle phase
(`entered_at`).

| row | limit | action |
|---|---|---|
| `awaiting_review`, no live review child | `HIVE_CP_REVIEW_ESCALATE_S` (7200 = the SLA) | `submit_review` on the route the reviewer loop's own pick returns (`ReviewerLoop.decide` over the routes ledger: author-family block, tier floor, budget gate, headroom, circuit breakers). No route is a recorded wait (`closure_sweep:review_escalate`), never a bypass. The handler is `live_reviewer.submit_review`, which re-checks lane B, family and review base. |
| `awaiting_review`, no live review child | `HIVE_CP_REVIEW_STALE_S` (21600) | the proofs re-run; if none applies the row is re-derived on the CURRENT base: `request_refresh` (rule `closure_sweep:review_rederive`) through the merge train's own `_submit_refresh` (key `refresh:<job>:<target tip>`, the 3-per-24-h refresh cap, already-merged check). |
| any swept phase | `HIVE_CP_STALE_BASE_AGE_S` (21600) and a merge-tree conflict | `request_refresh` (rule `closure_sweep:base_stale`, `class: base_stale`). |
| `merge_ready` | `HIVE_CP_MERGE_ESCALATE_S` (3600 = the SLA) | `closure_sweep:merge_blocked` observation, one per row per hour, `inputs.class` one of `suite_unknown`, `needs_approval`, `target_mismatch`, `suite_red`, `conflict`, `unclassified`, read from git (merge-tree) and the merge train's latest decision for the row (its rule, `live_refused`, `standing_refused`). `conflict` carries `inputs.phase: stale_base`. |

A live review child holds an `awaiting_review` row: its own TTL timers close a dead one. The refresh cap is
respected from the durable decisions table (merge_train and closure_sweep refreshes in 24 h) as well as in memory.

## Switches and limits

| env | default | meaning |
|---|---|---|
| `HIVE_CP_SUPERSEDE` | `dry_run` | `off`: the pass decides nothing and asks git nothing. `dry_run`: every decision is recorded as an observation (`action: decided`) naming what it WOULD do, nothing executes. `on`: the real actions are emitted. Any other value is `dry_run`. |
| `HIVE_CP_SUPERSEDE_MAX_PER_TICK` | `10` | actions (closes, refreshes, reviews) one tick may emit; the rest wait for the next tick (summary `capped`). A close and its child cancels count as one. The cap applies in `dry_run` too, so the dry run shows what `on` would do per tick. |
| `HIVE_CP_SUPERSEDE_PROOFS_PER_TICK` | `40` | rows proved (git work) per tick, oldest first, read at call time. `0` is an explicit "no proofs": the pass runs, proves nothing, logs `proofs are disabled` once per tick and reports `proofs_disabled` in the summary (`HIVE_CP_SUPERSEDE=off` is the switch for off; the module constant `SUPERSEDED_PROOFS_PER_TICK = 0` means the same). A definite answer is remembered 30 min so the budget reaches the rows behind the oldest (summary `deferred`, `cached`). |
| `HIVE_CP_SUPERSEDE_MERGE_WINDOW_S` | `900` | a row the merge train acted on this recently is left alone (summary `merge_active`). |
| `HIVE_CP_SUPERSEDE_TIME_BUDGET_S` | `45` | wall-clock seconds one tick may spend on git proofs; the rest wait for the next tick (summary `deferred`). The budget is HARD: the git seam checks the deadline before every call, so a proof of dozens of ssh round trips is abandoned (the row is parked, fails open, summary `abandoned`) when it expires; what was already answered is remembered and the next tick finishes it. The runner's loops are sequential, so a slow repository host costs this pass rows, never the other loops their cadence. |
| `HIVE_CP_SUPERSEDE_LANE_TARGET`, `..._LANE_TARGET_REPOS`, `..._LANE_TARGET_MAX_PER_TICK` | off, empty, `2` | the `already_in_lane_target` kind's own switch, repository allow-list and per-tick cap: see "The lane kind's gates". |
| `HIVE_CP_STALE_BASE_AGE_S` | `21600` | the `base_stale` age. |
| `HIVE_CP_REVIEW_ESCALATE_S` | `7200` | the review escalation age. |
| `HIVE_CP_REVIEW_STALE_S` | `21600` | the re-derive age. |
| `HIVE_CP_MERGE_ESCALATE_S` | `3600` | the merge_ready classification age. |

Every new action also sits behind the loop's existing gates: `closure_sweep` must be `live`, and the action must be
on `HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP`. The four new actions are `close_superseded_by_proof`,
`cancel_superseded_review_child`, `request_refresh` and `submit_review`. Each handler also refuses unless
`HIVE_CP_SUPERSEDE=on` (`supersede_dry_run` / `supersede_off`), so an allow-listed action cannot run on a dry run.
The pass runs only when the runner hands the sweep its git port (`closure_sweep.git_proof_via(SshMergePort())`, set
in `runner.main`); without it the pass is silent.

## The lane kind's gates (lane B revise, 2026-11-14)

`already_in_lane_target` is the one kind that proves containment in a branch OTHER than the row's own base, so it has its
own switches. ALL of these must hold, in the pass (decision) and again in the close handler (write time):

| Gate | Default | What |
|---|---|---|
| `HIVE_CP_SUPERSEDE_LANE_TARGET` | off | ON only for `on`, `1`, `true`, `yes` (case-insensitive); any other value, including `dry_run`, is off. Independent of `HIVE_CP_SUPERSEDE`. |
| `HIVE_CP_SUPERSEDE_LANE_TARGET_REPOS` | empty = no repository | comma-separated repository names (case-insensitive). **Why an allow-list:** the proof and the write-time tip re-read read only the ARGONAS bare repository. Where GitLab is canonical (operator rule 2026-10-28; e.g. cix-installer, whose hourly mirror overwrites ARGONAS-first pushes) a head "in" the ARGONAS lane target but not on GitLab could be closed, its dependents released, and the work lost on the next mirror rewrite. Add a repository ONLY when ARGONAS == canonical for its lane target, or once a GitLab containment check exists. The pass adds no GitLab network access. |
| bus capability | probe | the pass asks the bus `GET /v1/version` and proposes the kind only when `capabilities.supersede_kinds` lists `already_in_lane_target`; a bus without the field (older deploy), a 404, a transport failure or a malformed body all mean "not capable". The probe is made only when the switch is on and the allow-list is non-empty. The handler probes again through the bus client before it writes (`Refused`: `lane_kind_off`, `lane_kind_repo_not_allowed`, `bus_capability_unknown`, `bus_lacks_lane_kind`). |
| `HIVE_CP_SUPERSEDE_LANE_TARGET_MAX_PER_TICK` | `2` | closes of THIS kind per tick (its own cap, applied in `dry_run` too; summary `lane_kind_capped`); `0` closes none. The general `HIVE_CP_SUPERSEDE_MAX_PER_TICK` still applies on top. |

`dry_run` records every lane close it WOULD make (`would_close`, `lane_kind_would_close`) without closing, with all the
gates above applied, so the dry run is a faithful preview. Summary counters: `lane_kind_closed`,
`lane_kind_would_close`, `lane_kind_capped`.

### Target spelling (lane B follow-up, 2026-11-14)

A branch has one name under `refs/heads/`, so `refs/heads/release/x` and `release/x` are the same target and are
normalised everywhere targets are used or compared: the row's own base (`supersede.norm_target`: whitespace and one
leading `refs/heads/`; the proof resolves `refs/heads/<name>`, so a prefixed base used to read as a missing ref), the
lane target patterns, the configured lane target, the self-target test and the close handler's write-time tip re-read.
Case is NOT folded for what is resolved or grouped (a git ref is case-sensitive: `Release/x` is not `release/x`), but
it is folded wherever the safe answer is to refuse: a base that is not a lane target yet matches a lane pattern when case
is ignored (`Release/x` against `release/*`; it classifies `stale_target` because no such ref exists) NEVER gets the
lane proof, since it is a row for that lane's branch whose work is not in it (the old exact match closed it as
`already_in_lane_target`); a base equal to the lane target under another spelling (`argonas` for `ARGONAS`) is the
row's own base, proved once. The handler refuses (`lane_target_is_own_base`) an entry whose `own_target` or decided base
is the lane target under any spelling, or whose evidence names a different branch for `target_branch` and `lane_target`.
`HIVE_CP_SUPERSEDE_LANE_TARGET_MAX_PER_TICK` (and every other numeric knob) treats `inf` / `nan` as unset instead of
raising inside `config()`; the pass decides oldest-first (`entered_at`, then job id) before any cap, so the per-tick caps
take the oldest rows whatever order the lifecycle listing arrives in.

### The order trap: deploy the bus FIRST

A bus that does not know the kind answers `_supersession_proof` with `None`. A `done` row is then refused
(`skipped_done`, safe), but a `needs-review` row is PLAIN-cancelled WITHOUT the server-side re-checks (lane B, the row's own
head, the undone marker) and `release_dependencies` runs with `cancelled`, so `dependency_failed` DESTROYS the dependents.
Hence: (1) deploy the bus (`hive/bus/routers/admin.py`, `system.py`: it then advertises the kind in `/v1/version`), (2)
verify `curl -s $BUS/v1/version | jq .capabilities`, (3) only then deploy the control plane, (4) only then set
`HIVE_CP_SUPERSEDE_LANE_TARGET=on` and the allow-list (start with `dry_run` on `HIVE_CP_SUPERSEDE` and read the
`would_close` observations). With the capability probe, a control plane deployed first simply never proposes the kind.
The replay tool (`scripts/cp_replay_log.py`) does not journal the probe: a replayed tick sees no capable bus and
proposes no lane close.

## Reading the decisions

```
GET /v1/cp/decisions?loop=closure_sweep&limit=500
```

- `rule` `closure_sweep:superseded:<kind>`: the proof. In `dry_run` the action is `decided` and
  `outcome.evidence.would_action` / `outcome.evidence.evidence` hold what `on` would send (and
  `would_cancel_children`). In `on` the action is `close_superseded_by_proof` and `outcome.evidence` is the proof.
- `closure_sweep:supersede_unavailable`: a proof could not be computed; `outcome.reason` says why. The row stayed.
- `closure_sweep:base_stale`, `closure_sweep:review_rederive`, `closure_sweep:review_escalate`,
  `closure_sweep:merge_blocked`: the age limits; `inputs.class` and `inputs.age_s` name the case.
- The `closure_sweep:summary` entry carries `outcome.supersede`: `scanned`, `lane_b`, `proofs`, `cached`,
  `deferred`, `unavailable`, `closed`, `would_close`, `children_cancelled`, `base_stale`, `review_escalated`,
  `rederived`, `merge_blocked` (counts per class), `capped`.

## First read-only measurement (2026-11-13 18:30Z)

The pass run once, read-only, over the live lifecycle (cp.db opened `mode=ro`; the ARGONAS bare repositories read
through an alternates object directory so merge-tree wrote its trees to scratch), with every cap lifted: 171 rows
swept (awaiting_review 44, merge_ready 71, review_changes_requested 50, stale_approval 6), 161 proved (the rest
are report children or have no head), none unavailable, no lane B. It took 275 s and about 1,080 git calls over an
NFS mount, which is why the default time budget is 45 s: the first passes work through the backlog over several
ticks and later passes are answered from the cache.

| result | rows |
|---|---|
| `already_in_target` | 4 (merge_ready: two heads already ancestors of the target, two whose head changes nothing net) |
| `merged_via_tip` | 1 (awaiting_review) |
| `newer_sibling`, `on_branch_tip` | 0 |
| `base_stale` refresh (conflict and older than 6 h) | 10 (awaiting_review 5, merge_ready 3, review_changes_requested 1, stale_approval 1) |
| `review_rederive` (unreviewed over 6 h, no conflict) | 5 |
| `review_escalate` | 0 (no work row sat between 2 h and 6 h without a live child at that moment) |
| `merge_blocked` classes (merge_ready past 1 h, 43 rows) | suite_unknown 19, unclassified 14, conflict 5, needs_approval 3, suite_red 2 |

The five closes were spot-checked against git. The other ten awaiting_review rows over 6 h old are
review/triage report children, which the pass never touches. So on today's lifecycle the proofs alone remove about
5 rows; the age limits act on about 15 more (a refresh or re-derivation onto the current base) and name the
blocker of the 43 slow merge_ready rows. The big lever is the merge_ready classification: 24 of 43 wait on a
verification suite that is unknown or red, or on a recorded approval, and 14 have no merge_train decision this table
knows; no supersession check can touch those.

## Audit trail

Every close decision, and the `closure_evidence` the handler writes on the bus row, carries: `proved_at` (when the
verdict was computed), `cache_hit` (whether the proof cache answered), `own_state` (the row's lifecycle state at
decision time), `judged_head` and `head_sha` (the own delivered head), `target_tip`, and per kind `files` (the compared
paths, first 50), `tree` and `target_tree` (the merge-tree result and the target's tree it was compared with),
`sibling_state` / `sibling_rank` or `owner_state` / `owner_rank`, and `review_children` (id, status, kind of each open
review child the close cancels). Per-file blob ids are not recorded: reading a blob by path needs `rev-parse
<rev>:<path>` or `ls-tree`, which the repository host's forced command (`ncz-merge-port-shell`) does not accept.

## Undo

`scripts/supersede_undo.py <job id>` prints the plan (dry run, the default); `--apply` performs it. Configuration is
`HIVE_URL` and `HIVE_CP_ACTOR_URN`.

The undo **sticks**: it writes `closure_evidence.undone_at`, `undone_by` and `undone_head`. The backfill exposes them
on the lifecycle row, the pass never supersedes that row again at that head (`closure_sweep:supersede_undone`, ahead of
the cache), and the bus refuses a supersession close of it (`undone`); a new head clears the effect. The reopen is
guarded with `expected_status: cancelled`, and only a row this control plane closed (`failure_reason: superseded` and
`closure_evidence.by` the close handler's) is planned: a row cancelled later for another reason, or one whose evidence
is merely stale, is refused. Only children that are cancelled now, with a `superseded:*` failure_reason, are re-queued, and only once the bus
confirmed the reopen (its `ok` list names the row).

What a reclassify back to `needs-review` restores: the row is in the review chain again (a `done` row comes back as
`needs-review`: the bus never reopens a row to `done` without a merge proof), and the script re-queues each review
child listed in `closure_evidence.review_children` (`queued`, with the retry-budget override and a reason).

What it does NOT restore, so check by hand when it matters:

- `closure_evidence` and `failure_reason: superseded` stay on the row (the audit record);
- dependents: a close in the target released them as satisfied (the edge is gone), a sibling close re-pointed them to
  the sibling; they keep that. A close made before this review's bus fix may have cascaded `dependency_failed`
  cancels onto them: re-queue those by hand (`GET /v1/jobs?status=cancelled`, `result.dependency_failed.dependency_id`
  is the row);
- a refresh job a later tick submitted for the row, and any review the reopened row already got.

## What persists between `dry_run` and `on`

The proof cache and the immutable git-answer memo are process memory: a bus/runner restart clears them, and the
proof cache is also cleared whenever `HIVE_CP_SUPERSEDE` changes mode inside a process, so a dry run's verdicts are
never replayed live (the cache key also carries each row's and sibling's state, rank and heads). What does persist is
the `decisions` table: the dry run's observations (`action: decided`, one per row per hour) stay as history and do not
collide with the `on` actions, which have different action names; the durable refresh counts read only LIVE
`refresh_submitted` decisions, which a dry run never makes. And the lifecycle's `own_head_sha` fact: it is written by
the backfill every tick, so it exists as soon as the deployed runner has run once.

## Flipping dry_run to on

1. Deploy the bus with `_superseded_done_close` (otherwise `done` rows are refused).
2. Run one or two days at the default (`dry_run`) and read the decisions above. Spot-check every kind: for a
   `would_close` row, `git merge-base --is-ancestor <head> <target>` or `git diff --stat <target> <head>` on the
   repository host should agree with the evidence.
3. Add the four actions to `HIVE_CP_LIVE_ACTIONS_CLOSURE_SWEEP`, set `HIVE_CP_SUPERSEDE=on`, restart the runner,
   and keep `HIVE_CP_SUPERSEDE_MAX_PER_TICK` at 10 for the first day. To step back: `HIVE_CP_SUPERSEDE=dry_run`
   (handlers refuse at once), or `off`.

Not done by this change: nothing is deployed or restarted, and the lifecycle row of a `conflict`-classified
merge_ready row is not moved to `stale_base` by the pass (the phase is derived from the row's own facts); the
decision records the hint and the refresh request follows once the row is old enough.
