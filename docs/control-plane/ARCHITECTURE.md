## Deliverable 1 — Architecture

Replace the single 7.9k-line doctor with six small control loops over one explicit lifecycle state machine stored in the bus. Each loop observes one state class, decides with a deterministic rule table, acts through tiered actions (automatic / approval / never) and writes a replayable decision record. The bus gains a capability model + placer, a lifecycle/ownership table, and a merge train that targets GitLab in parallel lanes. Full text with SQL is in Drive file `hive-arch-01-architecture.md`.

### Components

| Component | Owns | Replaces / wraps today |
|---|---|---|
| Bus (extended) | jobs, agents, hosts + new tables `host_caps`, `routes`, `lifecycle`, `decisions`, `merge_lanes`, `base_suite_cache`, `loop_control` | `hive/bus/*` kept; new routers under `/v1/cp/*`; old endpoints unchanged |
| Placer loop | capability match, fairness, re-offer, host backoff, route saturation | `job_agent_eligible` + `order_candidates_for_worker` become a fallback filter |
| Pool manager loop | host admission/drain, temporary-host lifetime, slot targets, route health | `fanout.desired_worker_count`, `HIVE_HOST_DENYLIST`, per-host reconciler (kept as executor) |
| Workers | claim/author/push/report; heartbeat adds optional `caps` | `deploy/hive_worker.py` kept |
| Verifier loop | build gate, suite on merged tree, delivery integrity, diff class | doctor `import_preflight`, `record_green_mergeable`, worker `completion_evidence` |
| Reviewer loop | non-author route selection, quorum, head match, delta review, convergence | `review_queue.py`, `doctor_head_match.py`, `doctor_models.py` |
| Merge train loop | lanes per repo, base-suite cache, batching, retarget, rebase, GitLab merge, ARGONAS mirror | private merge-pass; `hive/workers/merge_train.py` |
| Deployer loop | bundle, backup, preflight, restart, health, rollback | manual windowed procedure |
| Disposition engine | total function RowFacts → Disposition; the only loop allowed to ask a human | `doctor_v2.sweep_needs_review`, `doctor_rules.classify_row`, `doctor_remediation.plan_for` |
| Operator console | lanes, stuck classes, questions, kill switches, budgets | `dashboard.html`, `hive_status.py` |

Each loop has `HIVE_LOOP_<NAME>_MODE = off|dry_run|live`, an actions-per-hour budget, a heartbeat row and a decision log: six switches instead of 138 knobs.

### Lifecycle state machine (owner and timeout per state)

| State | Owner | Timeout | On timeout | Exits to |
|---|---|---|---|---|
| queued | placer | 30 min | place elsewhere / ask if no capable host | placing, closed |
| placing | placer | 15 min | re-offer to next host | authoring, queued |
| authoring | worker | 120 min | re-offer other host (≤3), then ask | verifying, needs_human |
| verifying | verifier | 90 min | ask (hung build host) | awaiting_review, review_changes, closed |
| awaiting_review | reviewer | 180 min | resubmit on next route; routes exhausted → ask | review_changes, merge_ready |
| stale_approval | reviewer | 120 min | re-review at the delivered head; still stale after the cap → ask | awaiting_review, merge_ready, needs_human |
| blocked_infra | reviewer | 180 min | retry when the environment (sandbox, merge base) recovers; unrecovered → ask | awaiting_review, needs_human |
| stale_base | human | 24 h | rebase onto the target (lieutenant or person) | verifying, closed |
| empty_delivery_wip | disposition | 120 min | verify the WIP commits preserved on the branch, or requeue the author | verifying, merge_ready, closed |
| lane_b_hold | lane_b | 24 h | never automated: the lane-B session owns the row | any (never automatic) |
| review_changes_requested | worker | 120 min | re-author other family | verifying (round+1), merge_ready (cap, ≤medium), needs_human (cap, high) |
| merge_ready | merge_train | 60 min | retarget / rebase / ask (repo unconfigured) | merging |
| merging | merge_train | 90 min | ask (batch hung) | merged, review_changes |
| merged | deployer | 240 min | deploy | deploying |
| deploying | deployer | 30 min | rollback | deployed, merged |
| deployed | disposition | 0 min | terminal | — |
| closed | disposition | 0 min | terminal | — |
| needs_human | human | 24 h | re-notify, never auto-close | any |

Verdicts attach to a head sha. A verdict-only descendant (non-code delta) carries the verdict; a code delta gets a delta review, never a full re-review. Review rounds happen on the same branch, never on `-rN` siblings. Convergence: max 2 rounds; at the cap, findings ≤ medium merge with an auto-filed follow-up issue; high/blocker becomes a named question to the repo owner.

### Control loops

| Loop | Observes | Decides with | Acts | Kill switch / failure mode |
|---|---|---|---|---|
| placer | queued rows, host_caps, routes | capability match → deficit round-robin per repo → best fit; `failed_hosts` excluded; backoff 5m/15m/1h/4h | writes offer + `placement_reason` | off → old eligibility filter dequeues as today |
| pool manager | heartbeats, temp-host TTL, route probes | admit/drain/quarantine; slot target = min(cores/4, ram/8)+gpus minus load shed | `host_caps.state`, `routes.saturated_until`, `target_workers` | off → hosts stay as declared |
| verifier | authoring→verifying rows | diff class; suite on merged tree vs cached base; introduced = merged_fail − base_fail; fixture ERRORs classed env_noise and retried once | verification record + transition | dry-run records without transitions |
| reviewer | awaiting_review rows, route ledger | non-author family with capacity and in-window price (registry, never estimate); quorum = 1 strong or 2 local for low-risk repos | submits review; verdict @ head | routes down → disposition asks after 180 min |
| merge train | merge_ready per lane | retarget; rebase; batch ≤4 disjoint-file candidates; bisect on failure; fast path for doc/test-only | GitLab merge, ARGONAS mirror push | lane-level kill; apply=false hard gate per lane (any class, 2026-11-07) |
| deployer | merged control-plane rows | version compare, change window | bundle → backup → preflight → restart → health → rollback | approval tier for production bus |
| disposition | rows past timeout; stuck classes (≥3 rows same state+triage) | total rule table + class remedy catalogue | automatic action or one question to a named human | the only loop that may create `needs_human` |

Class-level adaptation: rows grouped by (state, triage_class, repo). A group of ≥3 rows that has not drained for 2× the timeout gets a remedy from the catalogue (retarget-all, rebase-all, switch route family, raise batch size, local-only quorum for low-risk repos, pause submitter), applied under its tier, recorded in `class_remedy`, measured after one window; no drain → next remedy or escalate. Outcomes are kept so the remedy that worked last is tried first.

### Data model additions

New tables `host_caps`, `routes`, `lifecycle`, `decisions`, `merge_lanes`, `base_suite_cache`, `class_remedy`, `loop_control`; new `jobs` columns `requirements`, `failed_hosts`, `placement_reason`. New endpoints under `/v1/cp/`: loops (modes, kill switch), lifecycle, questions (+answer), hosts, routes, lanes, decisions, replay. Existing endpoints and columns unchanged. DDL in the Drive file.

### Capability model and placement

Requirement on the job (all optional): arch, needs_gpu, gpu_vendor, needs_npu, min_ram_gb, min_cores, host_class, hardware_id, model_route, exclusive, min_disk_gb, expected_runtime_s, allow_temporary; derived from `kind` when absent. Host capabilities come from the system watcher's existing `metadata.specs` plus `temporary`, `hardware_id`, `classes` from a per-host file. Algorithm: static match → dynamic filter (not failed here, not quarantined, not draining, temp lifetime fits, slot free, route has concurrency) → deficit round-robin over repos with priority pre-emption at ≥3 points → best fit (permanent first, most free slots, lowest load) → always record a Reason when not placed. Failure with host fault adds the host to `failed_hosts` and quarantines it after 2 consecutive failures; test failures never penalise the host. Legacy `eligible_hosts` is honoured as an extra filter and converted to a requirement when it names no live host.

### Merge train (GitLab primary, ARGONAS mirror)

One lane per repo from `merge_lanes` (migrated from merge-pass.toml), lanes in parallel. Base mismatch → retarget (rebase onto target; conflict → question to submitter). Repo without lane → question to owner. Nothing skipped silently. Base suite cached per (repo, target_sha, host_class). Batches of ≤4 disjoint-file candidates verified once, bisected on failure. Heavy suites get their own slot. Doc-only → lint only; test-only → touched test files. Merge via GitLab API behind secret scan, attribution hook and public-scrub export; then mirror push to ARGONAS, never the reverse. fleet-ops stays ARGONAS-only. Divergence repair is a one-time approved job per repo: GitLab is truth, ARGONAS unique commits tagged `argonas/legacy-<date>`, the three unrelated-history repos get a question each. Kernel/image series (2026-11-07): an open row of a kernel or image lane is closed (bus status `cancelled`, `closure_evidence.superseded_by` + sha, never deleted) once a newer row of the same repo, branch root and target is proven merged into the target. Never automatic: a lane apply flip (only an explicit `--allow-apply-flip <lane>`), force-push to GitLab, branch deletion on GitLab.

### Reviewer policy, pool manager, safety tiers, observability

Reviewer: exclude author family and saturated routes; sort by in-window price, latency, in-flight. Quorum: one strong family on exact head, or two local families for risk=low repos; weak-only past 180 min → approval question remembered per repo. Pool manager: temp host must announce `drain_at` ≥30 min ahead; GPU hosts reserve one slot for review when review depth >5; quarantined host gets one probe job after its window. A `drain_at` in the future is not a hold -- the host scales until its departure is inside the window it needs to run its current slots out (30 min per slot, never less than 30 min). The per-host capacity wishes `min_workers` (floor), `max_workers` (ceiling), `reserved_cpu` and `reserved_ram_gb` come from the capability file and bound the target from the first tick; with no declared floor a host under critical load may shed to 0. The pool manager's controller set and heartbeat timeout are the manager's own `PoolConfig`, the same ones the slot pass uses.

| Tier | Examples | Mechanism |
|---|---|---|
| automatic | re-offer, rebase, retarget, delta review, batch merge on normal repos, close empty delivery with evidence, slot scaling, quarantine | loop budget/hour, dry-run, decision record |
| needs approval | merge on apply=false lanes, local-only quorum for a repo, production bus deploy, pausing a submitter, forge reconciliation, raising a spend cap for one row | question row answered in console |
| never automatic | lane apply flip, reboot/reimage test hosts, key placement, force-push to GitLab, spend past caps, LLM supervisor live | not representable as an action |

Observability: `decisions` + `/v1/cp/replay` make every action replayable; console = lifecycle grouped by (state, class) + lanes, routes, hosts, questions, loop modes; per-loop metrics (ticks, actions, rows past timeout, merges/hour per lane, cache hit rate, batch size, bisects, rework rounds per merge, saturated-minutes, quarantined hosts, placement-reason histogram); alerts for a silent loop, a question open >24 h, a lane below its merges/hour floor for 3 h, a class with no remedy left.
