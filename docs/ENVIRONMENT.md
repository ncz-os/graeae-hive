# Environment variables operators must set

Operator rule (2026-10-29): **an address comes from the environment or a fleet
inventory, never from source.** A baked-in address goes stale without anyone
noticing (ULTRA, MEDUSA and PROTEUS in this tree were all wrong) and every clone
of the repo carries it.

Nothing in this list has a baked-in default any more. Where a variable is unset,
the feature it configures is **disabled with one log line** and the code takes its
existing "unavailable" path; it does not crash and it does not guess.

The doctor is the service most affected: deploy it **with these variables set**,
or the model calls and bus features it needs are off.

## The registry: `hive/core/env_registry.py` (2026-11-22)

Known `HIVE_*` variables the code reads are listed declaratively in
[`hive/core/env_registry.py`](../hive/core/env_registry.py) — name, default,
owner module, short purpose, and a `deprecated` flag. The list is seeded from
the static scan of [`scripts/audit_env_usage.py`](../scripts/audit_env_usage.py)
(`collect_reads` over `hive/` and `deploy/`) and includes manually registered
non-literal reads the scanner cannot resolve. The scanner is not a complete
inventory: its drift tests cover literal reads only, while a separate
regression list pins representative mapping, `env.get`, and dynamic-family
reads. The registry currently has 562 registered names (134 of them
`HIVE_DOCTOR_*`).

Five of the 562 entries are **dynamic-read families**: `HIVE_SLOTS_`,
`HIVE_REVIEW_FLOOR_`, `HIVE_WORKER_REVIEW_DEADLINE_`,
`HIVE_WORKER_VERIFY_PYTHON_`, and `HIVE_CP_LIVE_ACTIONS_` (plus the generic
`HIVE_` decision-inputs prefix, which is not a variable family).
The code builds their concrete names by concatenation — for example
`HIVE_SLOTS_ANTHROPIC` is read as `"HIVE_SLOTS_" + provider.upper()`, and
`HIVE_REVIEW_FLOOR_HEAVY_TOP` as `FLOOR_ENV_PREFIX + tier + "_" + key` — so one
registry row covers every variable in that family. `unknown_hive_env()` treats
those five as prefixes: any environment variable starting with one of them is
registered, not unknown.

```python
from hive.core import env_registry

env_registry.registry_names()          # set of every registered HIVE_* name
env_registry.matches_registry(name)    # True for exact names and for family-prefix children
env_registry.unknown_hive_env()        # HIVE_* in the environment that are NOT registered
```

At startup the bus app (`hive/bus/app.py`) and the cp runner
(`hive/cp/runner.py`) each call `unknown_hive_env()` once and, if the operator
set a name the registry does not know, log one line:

```
unknown HIVE_ env: HIVE_TYPO_NAME (not in hive/core/env_registry.py)
```

The warning is **never fatal** — startup proceeds. To add a variable, extend
the code and the registry entry together; `tests/test_env_registry_20261122.py`
re-runs the audit scan in both directions for literal reads and stale rows,
and pins known examples of non-literal reads. This reduces drift but does not
prove the registry covers every environment lookup in the code.

## The bus

| Variable | Meaning | Example |
|---|---|---|
| `HIVE_URL` | Base URL of the graeae-hive bus. Required by the doctor, `deploy/hive_worker.py`, the system watcher, `hive-auto-restore.py` and `bs_audit.py`. | `http://<bus-host>:5005` |
| `HIVE_BUS_TOKEN` | Optional worker-tier bearer token. | — |
| `HIVE_BUS_ADMIN_TOKEN` | Optional admin-tier bearer token; the doctor needs it to register as an orchestrator and to call `/v1/admin/*`. | — |

Unset `HIVE_URL`: the doctor warns once and its bus calls return "no answer"; a
worker refuses to poll and exits `2`; the watcher skips bus calls; `bs_audit.py`
refuses to run.

### Agent deregistration and the stale-agent reaper

`POST /v1/agents/{urn}/deregister` takes an agent offline and records why. Body
(optional): `{"reason": "<text>"}`. Allowed for the admin tier
(`Authorization: Bearer $HIVE_BUS_ADMIN_TOKEN`, with that variable set in the
bus's own environment) or for the agent itself (`X-Hive-Actor` equal to the urn;
`X-Hive-Token` too when `HIVE_SHARED_SECRET` is set). Any other caller gets
`401`/`403`; an unknown urn gets `404`. With `HIVE_BUS_ADMIN_TOKEN` unset on the
bus nobody is admin-tier, so only the agent itself can deregister.

It is idempotent: the reason and time are stored in the agent's metadata under
`deregistered`, and a repeat call on an agent already offline returns the same
record with `200` and changes nothing (no second event). Unstarted
(`offered`/`claimed`) jobs the agent held are released back to the queue, as the
reaper does for a dead agent; running jobs are left to the orphan-claim sweep.
`/v1/agents/stats` counts the agent under `offline`.

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_AGENT_STALE_SECONDS` | Reaper rule: an agent with no heartbeat for this many seconds becomes `offline` (the same transition as the built-in 300s rule). It can only shorten the window; unset, blank, non-numeric, non-positive, or above 300 leaves behaviour exactly as before (`stale` at 90s, `offline` at 300s). Read on every reaper pass. | unset |
| `HIVE_REQUIRE_JOB_REPO` | Bus submit admission. A `build:*` or `review:*` job with no `repo` is always answered with a `no_repo_mapping` entry in `warnings[]` (workers decline such jobs and they dead-letter; `project` is only a label). Set to `1`/`true`/`yes`/`on` to reject them with HTTP 422 naming the missing field instead. Warn-only by default because existing callers still submit repo-less `build:`/`review:` jobs. Rollback: unset. | unset |
| `HIVE_CLASS_REMEDY_MODE` | Control-plane class remedy sweep (`hive/cp/class_remedy.py`), run by the loop runner once per tick (`hive/cp/remedy_tick.py`): `off` (default) does nothing; `dry_run` records the remedy a stuck class (3 or more rows in one lifecycle state and triage class past their timeout) would get, with rows before and after, and changes no row; `live` also hands the per-row actions it can perform (a re-run on another host becomes the disposition loop's `requeue_elsewhere`, only for a `failed` or `needs-review` row, never lane B) to the disposition executor, whose allow-list, budget and mode still apply. Unknown values mean `off`. Rollback: unset. | `off` |

## Work-items scan: compact job-summary projection (2026-11-09)

`GET /v1/work-items` (and the cached build `GET /v1/cp/overview` and the
lifecycle/triage readers ride) reads up to 5000 jobs of the window per cache
miss. Before this change each row's WHOLE `result` payload was decoded; the
builder (`hive/cp/work_items.py`) reads only a handful of fields. The scan now
projects exactly those fields in SQL (`JSON_VALUE` for scalars, `JSON_QUERY` for
the nested `reviewer`/`verdict` objects -- see `hive/cp/job_summary.py` for the
documented, file:line-annotated list) and reconstructs `result` from them. The
built items are byte-identical either way (proven by
`tests/cp/test_work_items_summary_parity_20261109.py` over recorded rows);
`tests/bench_work_items_summary.py` prints the rows/s and bytes decoded.

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_WORK_ITEMS_SUMMARY` | The scan's projection. Unset (or blank, or any value that is not an off word) keeps the compact projection ON. Set it to `0` / `false` / `no` / `off` / `disabled` (case-insensitive) to restore the previous path exactly: `list_jobs(since, limit, include_result=True)` with no `result_fields`, i.e. the whole `result` payload decoded per row. Output is identical either way; only the decoded bytes differ, so this is a kill switch, not a behaviour switch. Read on every build. Rollback: unset. | on |

## Control-plane remedies, rebases and alerts (HCP-04/05/07/08/12, 2026-11-07)

All optional; read by the loop runner (`python -m hive.cp.runner`) on every tick, so a change needs a runner restart only when it is set through the unit's environment file. Every switch defaults to the behaviour described in its row; `0`/`off`/`false`/`no` turns a switch off.

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_CP_TRANSIENT_RETRY` | Kill switch for the transient failure classes (`reviewer_unavailable`, `review_busy`, `review_http_503`, `review_empty`, `review_prose_only`, `review_truncated`, `rate_limited`, `review_rate_limited`). On: the class sweep retries them with backoff and never asks or escalates, and every loop's `ask_human` about such a row is recorded as a `wait` with its next retry time. Off: the old class ladders and questions. | on |
| `HIVE_CP_REMEDY_BACKOFF_S` | Comma-separated retry delays in seconds for a transient class, by attempt; the last one repeats. An unreadable or non-positive list keeps the default. | `300,900,3600,14400` |
| `HIVE_CP_REBASE_CLEAN` | Kill switch for the merge train's clean rebase (`hive/cp/live_rebase.py`): a merge_ready row whose base is its own branch, and whose merge onto the lane target is textually clean, is moved onto the lane target instead of asked about. It acts live only when `rebase_onto_target` is in `HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN` and the lane has `apply = true`. | on |
| `HIVE_CP_ALERTS` | Kill switch for the alerts computed at the end of each runner tick (`hive/cp/alerts.py`, feed `GET /v1/cp/alerts`): a silent loop, a question open too long, a lane under its merge floor, a class out of remedies. | on |
| `HIVE_CP_RENOTIFY` | Kill switch for re-notifying open questions that name a person (decision-logic escalations) and `needs_human` rows. Re-notifying never closes or changes a question. | on |
| `HIVE_CP_RENOTIFY_S` | Seconds between re-notifications of one open question. | `86400` |
| `HIVE_CP_ALERT_SILENT_LOOP_S` | A `dry_run` or `live` loop with no heartbeat for this many seconds is a `silent_loop` alert (also derived when the feed is read). | `900` |
| `HIVE_CP_ALERT_QUESTION_S` | An open question (or `needs_human` row) older than this is a `question_unanswered` alert. | `86400` |
| `HIVE_CP_LANE_FLOORS` | Merge floors per lane, `lane=merges_per_hour,...`. A lane with merge_ready rows waiting that landed fewer than floor x window merges in the window is a `lane_under_floor` alert. Unset: no floors, no lane alerts. | unset |
| `HIVE_CP_ALERT_LANE_WINDOW_S` | The window, in seconds, the lane floor is measured over. | `10800` |
| `HIVE_CP_ALERT_NTFY_URL` | When set, each new alert and each re-notification is POSTed as plain text to this ntfy topic URL (5 s timeout), after the tick's rows are committed. Unset: the feed is the only channel. | unset |
| `HIVE_CP_PIN_CONVERT_MIN_HOSTS` | `POST /v1/admin/cp/pins/convert` removes an `eligible_hosts` pin only when the converted requirement is empty and `host_caps` knows at least this many hosts; otherwise the requirement is written beside the pin (the claim path reads only the pin). | `4` |
| `HIVE_CP_SNAPSHOT_BASE` | Kill switch for the merge train's snapshot-base rule (`hive/cp/target_mismatch.py`): a merge_ready row whose base is a topic snapshot of the lane target (name matches `HIVE_CP_SNAPSHOT_SUFFIXES` and its tip is an ancestor of the target) is moved onto the lane target with no authoring job instead of asked about or refreshed. Off: the row takes the stacked path (a `[refresh]`, a hold, then the question). | on |
| `HIVE_CP_SNAPSHOT_SUFFIXES` | Comma-separated regexes, matched at the end of the base branch name, that name a topic snapshot of the lane target. An entry that does not compile is dropped; an empty or unreadable value, or one that leaves no pattern that compiles, keeps the default. `deploy/`, `rollout/` and `deployment/` bases are never snapshots whatever this says. | `-start-\d{4}\d{2}\d{2},-base-\d{4}\d{2}\d{2}` |
| `HIVE_CP_OWN_COMMITS` | Kill switch for the merge train's own-commits rule (`hive/cp/target_mismatch.py`): a target-mismatched row whose head carries none of its base's unmerged commits (`merge-base(base, head)` is in the lane target) is moved onto the lane target with no authoring job; the move is re-proved at execution. Off: such a row takes the stacked path. | on |
| `HIVE_CP_REBASE_ONTO` | Kill switch for the rebase-own-commits rule: a stacked row (its head carries commits of an unmerged line) past its hold gets ONE job that rebases only `base..head` onto the lane target into a new head branch `<branch>-onto-<tip8>` (fresh review), and the stacked row closes as superseded by it. Live only when `rebase_own_commits_onto_target` is in `HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN`. Off: the old question after the hold. | on |
| `HIVE_CP_REBASE_ONTO_PER_REPO_HOUR` | At most this many rebase-own-commits jobs per repo per hour (in-memory window, reset by a restart; the durable refresh cap also applies). A negative or unreadable value keeps the default. | `3` |
| `HIVE_CP_TARGET_MOVING` | Lanes whose target is about to move (a release merge is pending): `<lane-or-repo>:<ISO time>,...`. Until that time, stacked rows of the lane are held instead of rebased (a rebase now would be redone after the move). The latest matching entry wins; each entry expires on its own; a bare date means midnight UTC. | unset |

## Backend, claim, and sweep tuning (all optional)

Every variable below has a compiled-in default: unset keeps current behaviour. They are documented here because the code reads them from the environment.

| Variable | Meaning | Example |
|---|---|---|
| `AGENT_BUS_DB` | SQLite bus database file used when HIVE_BACKEND=sqlite. Optional. Overrides the sqlite database path; unset keeps /srv/agent-bus/agents.db. | `/srv/agent-bus/agents.db` |
| `HIVE_CP_DB` | SQLite file holding the control-plane tables (lifecycle, decisions, loop_control, merge_lanes, class_remedy, host_caps, routes, base_suite_cache, verify_ledger) when the control plane is served from its own file. Optional. Unset keeps cp.db next to AGENT_BUS_DB, else ./cp.db. | `/srv/agent-bus/cp.db` |
| `HIVE_CP_STORE` | Where the control-plane tables live: bus or file. Optional. Unset keeps today's behaviour (the bus database on sqlite, the control-plane file on every other backend); explicit bus or file overrides it. | `file` |
| `HIVE_CP_OVERVIEW` | Kill switch for GET /v1/cp/overview, the work-item board numbers the dashboard's flow line and STUCK tile read. Optional. Unset (or anything but 0/false/off/no) serves the route; 0 answers 404 and the dashboard derives its numbers as before. | `0` |
| `HIVE_HOSTS_POOLS` | Kill switch for the agent pools in GET /v1/hosts (pools per host, agent_pools, agents_online), which replace the dashboard's /v1/agents fetch. Optional. Unset keeps them; 0 leaves them out and the dashboard fetches /v1/agents again. | `0` |
| `HIVE_CP_LOOPS_WRITABLE` | The writable flag of GET /v1/cp/loops: whether the dashboard shows the loop mode control. Optional. Unset keeps it true; 0 hides the control. The PUT itself still needs admin tier. | `0` |
| `HIVE_CP_RUNNER_HOST` | Host name GET /v1/cp/loops reports as each loop's host. Optional. Unset reports an empty host. | `<host>` |
| `HIVE_CP_ACTOR_URN` | Actor URN the control plane records on a live disposition action; unset means no live bus client at all. Optional. Unset (or blank) keeps today's behaviour: every disposition decision is recorded `dry_run` and no admin call is made. Live is also gated by the loop's own `loop_control.mode`, which this does not change. | `<actor-urn>` |
| `HIVE_CP_LIVE_ACTIONS` | Comma-separated allow-list of disposition actions a live tick may execute; unset keeps `requeue_elsewhere`. Optional. Nothing outside this list is ever executed, whatever the loop mode says. | `requeue_elsewhere` |
| `HIVE_CP_LIVE_COOLDOWN_S` | Seconds after a live-executed action during which the same job is not acted on again; unset keeps 1800. Optional. Only an executed action starts this cooldown: a dry_run record, a refused entry or a failed call leaves it unstarted (a failed call starts its own, separate clock, below). | `1800` |
| `HIVE_CP_LIVE_FAIL_COOLDOWN_S` | Seconds after a live action that was ATTEMPTED and FAILED during which the same job is not acted on again; unset keeps 600. Optional. The attempted call still spends its hourly budget unit; this clock only keeps a refusing endpoint from being re-hit for every eligible row on the next tick, and the row is attempted again once it runs out. Per job, so one job's failure never holds back another. | `600` |
| `HIVE_CP_DLQ_PER_TICK` | Dead-letter rows the disposition loop decides per tick. Optional. Unset keeps 1: one remediation (resubmit, remove or re-tag) per tick, so a backlog drains steadily instead of in one burst. | `1` |
| `HIVE_CP_PROTECTION_PER_TICK` | Protection-violation rows the disposition loop decides per tick (doctor port, item 12). Optional. Unset keeps 1. | `1` |
| `HIVE_CP_PROTECTION_MAX_RETRIES` | How many times an original job id may be re-dispatched after a protection violation; values below 1 keep 1, so a violation cannot chain. Optional. | `1` |
| `DLQ_PROTECT_KIND_PREFIXES` | Comma-separated job-kind prefixes a dead-letter row must be REPORTED for, never remediated (an owner handles them). Optional. Unset protects none. | `<prefix>`, |
| `DLQ_PROTECT_PROJECTS` | Comma-separated projects whose dead-letter rows are REPORTED only. Optional. Unset protects none. | `<project>` |
| `HIVE_CP_LIVE_ROUTE_CHANGE` | Set to 1/true/yes/on to let a live requeue carry the decision's `avoid_models` into `POST /v1/admin/jobs/requeue`, so the re-offer cannot be claimed on the model that just changed nothing; unset (or 0) keeps today's request (host only). Optional. The bus side accepts the field whether or not this is set; a loop already in `live` keeps its mode. | `1` |
| `HIVE_CP_LIVE_EXCLUDE_REPOS` | Comma-separated repositories added to the lane-B set no live action may touch; unset keeps `riskyeats`. Optional. The default (the owner's lane) is always excluded whatever this says, so a partial value can never remove that protection. | `<repo-name>` |
| `HIVE_BACKEND` | Persistence backend: sqlite, oracle, or db2. Optional. Selects the persistence backend; unset keeps sqlite. | `sqlite` |
| `ORACLE_DSN` | Oracle connection string for the oracle backend. Only needed for HIVE_BACKEND=oracle; unset and oracle rows cannot be read. | `<oracle-dsn>` |
| `DB2_DSN` | Db2 connection string for the db2 backend. Only needed for HIVE_BACKEND=db2; HIVE_DB2_DSN is honoured as a fallback. | `<db2-dsn>` |
| `CLAIM_LEASE_SECONDS` | Claim lease lifetime in seconds. Optional. Unset keeps 1800. | `1800` |
| `CLAIM_SCAN_WINDOW` | Maximum queued rows scanned per claim pass. Optional. Unset keeps 10000. | `10000` |
| `HIVE_HOST_DENYLIST` | Comma-separated hostnames never eligible for claims. Optional. Empty (unset) denies nothing. | `<host-a>,<host-b>` |
| `HIVE_LLM_CAP_GATE` | Set to 1/true/yes/on to exclude hosts with no llm-* provider from LLM work instead of maintaining HIVE_HOST_DENYLIST by hand. Optional. Unset (or 0) disables the gate. | `1` |
| `HIVE_LOOP_PLACER_MODE` | Control-plane placer mode: off, dry_run or live. Optional. Unset (or off) keeps the legacy eligibility filter on POST /v1/jobs/next; dry_run only records placer verdicts (decisions table, jobs.placement_reason); live skips a host the job already failed on and re-offers it elsewhere. | `dry_run` |
| `HIVE_HOST_CAPS_FILE` | Path to the per-host capability file (JSON or TOML, `[hosts.<name>]`: classes build/test/model/general, temporary, drain_at, hardware_id, slots, and the capacity wishes min_workers, max_workers, reserved_cpu, reserved_ram_gb) read by GET /v1/cp/hosts, the placer and the pool manager's capacity target. Optional. Unset means capabilities come from the system watcher specs alone and every host is a permanent build/general host. | `/etc/hive/host-caps.toml` |
| `HIVE_LOOP_POOL_MODE` | Control-plane pool manager loop mode: off, dry_run (decisions recorded, nothing changed) or live. Optional. Unset keeps off: the pool manager observes only and decides nothing. | `dry_run` |
| `HIVE_DASHBOARD_CP_PANEL` | Dashboard Control plane panel. Set to `1` to show the read-only panel above the Triage Queue (control loops from `GET /v1/cp/loops` and the newest 25 decisions from `GET /v1/cp/decisions`). Read once at snapshot time; unset (or anything but `1`) hides the panel and makes no extra bus calls. | `1` |
| `HIVE_POOL_REVIEW_RESERVE` | Slots the pool manager keeps free for review on a saturated model route so authoring cannot starve reviews. Optional. Unset keeps 1. | `1` |
| `HIVE_POOL_CONTROLLER_HOSTS` | Comma-separated hostnames the pool manager always targets at zero worker slots (the control-plane host). Optional. Unset keeps the bus host only. | `<bus-host>` |
| `AGENT_HOST` | Agent hostname announced at registration. Optional. Defaults to the short hostname. | `<worker-host>` |
| `DOCTOR_TRIAGE_MODEL` | Model id for the doctor triage phase. Optional. Unset keeps cerberus-reviewer. | `cerberus-reviewer` |
| `DOCTOR_REVIEW_MODEL` | Model id for the doctor review phase. Optional. Unset keeps cerberus-reviewer. | `cerberus-reviewer` |
| `DOCTOR_FIX_MODEL` | Model id for the in-doctor fix phase. Optional. Unset keeps qwen38. | `qwen38` |
| `DOCTOR_VERDICT_COMPLETION_DRY_RUN` | Set to 1 to log the verdict-completion call without performing it. Optional. Unset (or anything but 1) performs the call. | `1` |
| `LOOP_WINDOW_SEC` | Loop-outcome window in seconds for escalation counting. Optional. Unset keeps 1800 (30 min). | `1800` |
| `LOOP_ESCALATE_THRESHOLD` | Failures within the loop window before a loop escalates. Optional. Unset keeps 3. | `3` |
| `MAX_SSH_PER_HOUR` | Cap on SSH recovery attempts per host per hour. Optional. Unset keeps 3. | `3` |
| `MIN_HOST_COOLDOWN` | Seconds a host stays cooled down after a recovery attempt. Optional. Unset keeps 1800. | `1800` |
| `MAX_TOKEN_FIX_PER_HOST` | Cap on token-fix attempts per host. Optional. Unset keeps 3. | `3` |
| `NEEDS_REVIEW_SCAN_INTERVAL` | Seconds between needs-review follow-up sweeps. Optional. Unset keeps 3600. | `3600` |
| `NEEDS_REVIEW_OLDER_HOURS` | Only follow up needs-review rows older than this many hours. Optional. Unset keeps 24. | `24` |
| `REVIEW_FOLLOWUP_MAX_PER_SWEEP` | Maximum review follow-ups performed per sweep. Optional. Unset keeps 3. | `3` |
| `HIVE_REVIEW_REPROBE_MAX_PER_TICK` | Maximum review preflight probes per bus tick. Valid values are decimal integers from `0` to `2147483647` without signs, spaces, or leading zeros. `0` disables background probes and retries. Initial synchronous preflight still runs. Unset or invalid values use the default. | `8` |
| `HIVE_REVIEW_LEGACY_CATCHUP_MAX_PER_TICK` | Maximum previously unscheduled terminal gates probed within the bus tick limit. Valid values are decimal integers from `0` to `2147483647` without signs, spaces, or leading zeros. `0` disables legacy catch-up. Unset or invalid values use the default. | `2` |
| `HIVE_REVIEW_INFRA_RETRY_MAX` | Failed review child attempts allowed for one delivery head within the infrastructure window before review admission is exhausted. Only `review:` children count; `review_ttl_expired` counts once per head. Values below 1 are clamped to 1; invalid values use the default. | `3` |
| `HIVE_REVIEW_INFRA_WINDOW_S` | Rolling window in seconds for review infrastructure failures. Existing undated failures begin their window when first observed after upgrade. Values below 1 are clamped to 1; invalid values use the default. | `21600` |
| `HIVE_ARGONAS_GIT_ROOT` | Local root of the ARGONAS git mirror. Optional. Unset uses the registry's NFS mount constant. | `<argonas-git-root>` |
| `HIVE_SHARED_SECRET` | Shared token the bus compares against the X-Hive-Token header. Optional. Unset disables shared-token auth on the bus. | — |

## Control-plane loops (all optional)

Each control loop (`docs/control-plane/ARCHITECTURE.md`) has one mode switch. Unset is `off`: the loop decides nothing and the legacy doctor path keeps running. `dry_run` records decisions and changes nothing; `live` also acts.

| Variable | Meaning | Example |
|---|---|---|
| `HIVE_LOOP_REVIEWER_MODE` | Reviewer loop mode: off, dry_run or live. Optional. Unset (or any other value) keeps off. | `dry_run` |
| `HIVE_REVIEW_MAX_ROUNDS` | Review fix rounds on one branch before the convergence rule merges findings at or below medium (with a follow-up item) or asks the repo owner about a higher one. Optional. Unset or below 1 keeps 2. | `2` |

## Worker workspace cleanup and disk gate (all optional)

Read by `deploy/hive_worker.py` (2026-11-02). After a job's terminal status is
accepted, a workspace that is clean and whose every commit ARGONAS already has
loses its ignored build output at once and is removed after a grace; anything
dirty or unpushed is kept and marked `.hive-stranded`. Between jobs the worker
claims nothing while the workspace filesystem is too full (heartbeat
`disk_full`, DISK-FULL on the dashboard) and runs the scratch reaper once.
`KEEP_WORKSPACE=1` still keeps everything.

After a permission error the worker tries noninteractive ownership repair,
then a local Docker or Podman image with pulls disabled. It retries removal
once after repair. If cleanup fails, delivery and job status stay in place.
The worker records `cleanup_warning`, leaves a `.hive-stranded` marker when
it can, and reports skipped workspace counts and measured bytes in the sweep.

### Container builds in job briefs

Have the build write outputs as the job user with Docker or Podman
`--user "$(id -u):$(id -g)"`, or use rootless Podman with `--userns=keep-id`.
Direct outputs to a directory the job user owns. If the build needs root,
have it chown the outputs to the job user's UID and GID before finishing.

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_WORKER_CLEAN` | "1" (default) lets the worker clean a finished workspace once it is clean and every commit is on ARGONAS; "0" keeps every workspace. | `1` |
| `HIVE_WORKER_CLEAN_GRACE_MIN` | Minutes a clean, pushed done/needs-review workspace is kept before removal. | `120` |
| `HIVE_WORKER_CLEAN_FAILED_GRACE_MIN` | Minutes a clean, pushed failed/cancelled (or workspace_preserved) workspace is kept. | `1440` |
| `HIVE_WORKER_CLEAN_STUB_HOURS` | Hours the WORKSPACE_ROOT/.hive-clean/<job>.json stub outlives the removed workspace. | `24` |
| `HIVE_WORKER_CLEAN_HEAVY_MB` | Ignored directories larger than this are removed right after a clean, pushed job, as are known build/cache dirs. | `100` |
| `HIVE_WORKER_CLEAN_SWEEP_SEC` | Seconds between the worker's cleanup sweeps of expired workspaces. | `60` |
| `HIVE_WORKER_DISK_MAX_PCT` | The worker claims nothing while the workspace filesystem is above this Use%. | `92` |
| `HIVE_WORKER_MIN_FREE_GB` | The worker claims nothing while the workspace filesystem has less than this many GB free; also the floor of the clone preflight. | `15` |
| `HIVE_WORKER_REPO_SIZE_GB` | Clone size assumed by the preflight for a repo this host has not measured. | `2` |
| `HIVE_WORKER_REAPER` | The scratch reaper the disk gate runs with --apply when it trips (PATH, else ~/.local/bin). | `ncz-scratch-reaper` |
| `HIVE_WORKER_DISK_REAP_SEC` | At most one reaper run per host per this many seconds. | `3600` |
| `HIVE_WORKER_DISK_REAP_TIMEOUT` | Seconds before a reaper run started by the disk gate is abandoned. | `1800` |

## Fleet addresses

| Variable | Meaning | Example |
|---|---|---|
| `HIVE_FLEET_INVENTORY` | Path to the fleet inventory JSON. **No default path**, because a default path would itself carry an address. Shape: [`docs/fleet-inventory.example.json`](fleet-inventory.example.json) (TEST-NET addresses only — copy it outside the repo and fill in the real ones). | `/etc/graeae/fleet-inventory.json` |
| `ARGONAS_SSH_HOST` | ARGONAS hostname or address, used to build `ssh://` clone URLs and to run ARGONAS discovery. | `<argonas-host>` |
| `ARGONAS_SSH_PASS` | Password for the ARGONAS discovery user (`root`). Discovery only. | — |

The inventory carries `address`, `user`, `auth` (`key`\|`password`), `os`
(`linux`\|`macos`) and, for a password host, `password_env`. It is read by:

- `hive/core/fleet_inventory.py` — the one loader (missing, malformed and partial
  files all degrade: no addresses is not a crash).
- `hive/workers/doctor.py` — the full fleet table used by the token-fix path.
- `hive/workers/doctor_gates.py` — the restart allowlist. `cixmini` is the one
  static entry, because its address and sudo user are their own variables
  (`CIXMINI_IP`, `DOCTOR_CIXMINI_SUDO_USER`, `CIXMINI_SSH_PASSWORD`).

Unset `HIVE_FLEET_INVENTORY`: no host is known, so a restart is refused **by
name** and token-mismatch auto-fix falls through to the LLM instead of SSHing to a
guess. Editing the inventory takes effect on the next doctor start.

### cixmini

`cixmini` is the one host the restart allowlist still names statically, because
its address and its sudo user are their own variables and the inventory cannot
carry a sudo user.

| Variable | Meaning | Example |
|---|---|---|
| `CIXMINI_IP` | Address of the cixmini host, used by the restart allowlist. | `<cixmini-host>` |
| `DOCTOR_CIXMINI_SUDO_USER` | Sudo user for the cixmini restart recipe. | `<cixmini-sudo-user>` |
| `CIXMINI_SSH_PASSWORD` | SSH password for the cixmini host. | — |

## Doctor model endpoints (all required)

Every phase base is env-only. There is no CERBERUS/TYDEUS default: which host
serves which model is exactly the sort of address that goes stale in source.

| Variable | Meaning | Example |
|---|---|---|
| `DOCTOR_OPENWEIGHT_BASE_URL` | OpenAI-compatible base for the triage/review phases and any unknown phase. | `http://<cerberus-host>:8080/v1` |
| `DOCTOR_TRIAGE_BASE_URL` | Triage phase base. Defaults to `DOCTOR_OPENWEIGHT_BASE_URL`. | `http://<hydra-host>:8080/v1` |
| `DOCTOR_REVIEW_BASE_URL` | Review phase base. Defaults to `DOCTOR_OPENWEIGHT_BASE_URL`. | `http://<cerberus-host>:8080/v1` |
| `DOCTOR_FIX_BASE_URL` | Fix phase base (where `qwen38` is served). | `http://<tydeus-host>:8006/v1` |
| `DOCTOR_FALLBACK_BASE_URLS` | Comma list of local llama-server bases tried after the phase base, in order. **No default rungs.** | `http://<hydra-host>:8080/v1,http://<build-host-b>:8080/v1` (both are equivalent ROCm light hosts) |
| `DOCTOR_FALLBACK_MODELS` | Parallel list of model ids, one per fallback base. Keeps its non-address default (`gemma4-e2b,gemma4-e2b`); it does nothing with no bases. A shorter list than `DOCTOR_FALLBACK_BASE_URLS` is allowed: any trailing base reuses the phase model. | `gemma4-e2b,gemma4-e2b` (two ids, one per base above) |
| `DOCTOR_OPENWEIGHT_MODEL` | Model id for the open-weight path. | `gpt-oss-20b` |
| `DOCTOR_OPENWEIGHT_API_KEY` | Key for the open-weight path, when the server wants one. | — |
| `DOCTOR_REVIEWER_HEALTH_URL` | Optional bounded probe used by the loop sweep before an automatic requeue. Unset means "assume healthy"; the requeue cap still applies. | `http://<cerberus-host>:8080/health` |
| `DOCTOR_NEEDS_REVIEW_ESCALATE_SECONDS` | Seconds a `needs-review` row may sit untouched, with no automatic review action left, before the doctor publishes ONE `doctor.needs_review_stuck` message for it (again only when the row's state changes). Zero or negative turns the message off; unset, blank or non-numeric means `1800`. Read when the doctor starts. | `1800` |

Unset `DOCTOR_OPENWEIGHT_BASE_URL` (and no phase override): `invoke_doctor_agent`
returns `disabled: no base URL configured` and logs one line; it never POSTs to a
relative URL. Unset `DOCTOR_FIX_BASE_URL`: the fix phase is disabled the same way.
Unset `DOCTOR_FALLBACK_BASE_URLS`: the phase base is the whole chain, so there is
no failover rung.

## Strict-route worker

| Variable | Meaning | Example |
|---|---|---|
| `HIVE_TYDEUS_BASE_URL` | Pins the exact base the strict-route coder must be served from. Unset: the manifest's coder `base_url` is checked for shape only, and the weaker check is logged once. | `http://<tydeus-host>:8006/v1` |

## MNEMOS

| Variable | Meaning | Example |
|---|---|---|
| `MNEMOS_URL` | MNEMOS base URL (MCP bridge, `Settings.mnemos_url`, loop-event fetches). | `http://<mnemos-host>:5002` |
| `MNEMOS_TOKEN` | Bearer token. No default; `mnemos.*` bridge tools refuse without it. | — |

## Alerts

| Variable | Meaning | Example |
|---|---|---|
| `HIVE_BUS_URL` | Bus base URL used by `hive/tools/deepseek_spend_alert.py`. | `http://<bus-host>:5005` |

## Control-plane loops (all optional)

Each control-plane loop has one mode switch. Unset is `off`: the loop does
nothing and touches nothing. `dry_run` runs the loop's rules and writes
decision records without changing the forge or the bus. `live` acts.

| Variable | Meaning | Example |
|---|---|---|
| `HIVE_LOOP_MERGE_TRAIN_MODE` | Merge-train lane runner mode: `off`, `dry_run` or `live`. Optional. Unset or any other value keeps `off`. `dry_run` fetches, speculatively merges and verifies candidates and records would-merge decisions; only `live` on a lane with `apply=true` pushes. | `dry_run` |
| `HIVE_DAEMON_FAULT_QUARANTINE_THRESHOLD` | How many worker/daemon faults (a cancel the zoder daemon never acknowledged, or `no review chunks were generated` at zero cost) one claiming host may accumulate inside an hour before the disposition decision reports it as a `quarantine_candidate`. Optional. Unset, blank, below 1 or not a number keeps `2`. The report is a decision record only: no host is changed by it (the pool manager owns host state). | `2` |

Unset with the bus enabled: the tool raises a configuration error before running
(it does not post anywhere); `--no-bus` runs it offline.

## Control plane: merge lanes (optional)

The merge lanes tooling (`hive/cp/merge_lanes.py`) loads the merge pass's
target table into `merge_lanes` and decides what to do with each merge_ready
row whose base branch is not the lane target (retarget, or one named
question). It never merges and never performs a git operation; the one
switch below only governs whether it writes its plan.

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_MERGE_LANES_MODE` | Control-plane merge lanes write mode: dry_run (default) or live (sync merge_lanes from the merge-pass table and set lifecycle.target_branch for retargeted rows). In dry_run the tool still records its decisions, tagged `dry_run`. A stored `apply = 0` lane is raised to 1 only when named with `--allow-apply-flip <lane>` (live mode writes it). Since 2026-11-07 the lane class (kernel, image) no longer forces `apply` off: `apply` is the only merge gate. A lane's `merge_policy` (never, approval, auto) is raised to `auto` only when named with `--allow-policy-auto <lane>`; lowering it always applies. | `dry_run` |
| `HIVE_AUTO_MERGE` | Set to `1` to enable standing auto-merges on applied `auto` lanes. Requires a structured non-author approval and passing verification at the job head. The ARGONAS merge-port shell advances the job's base branch and deletes the source in one transaction. Both refs must be outside `rollout/*` and `deploy/*`. Install the updated forced command before enabling. | unset (off) |
| `HIVE_CP_LANE_AUTO` | Kill switch for the standing approval of every `merge_policy = auto` lane: 0/off/false/no makes them wait for a human approval like `approval` lanes. | on |
| `HIVE_CP_LANE_MERGE_CAP_PER_HOUR` | Standing-approval merges per lane per rolling hour (a lane's `merge_cap_per_hour` overrides it; 0 stops them). Human-approved merges are not capped. | `6` |
| `HIVE_CP_MERGED_VERIFY_CAP_PER_DAY` | Merged-tree verifications per merge-ready row per rolling 24 h on an `auto` lane. The merge-train handler refuses past it (`merged_tree_verification_cap`) and the decider asks the lane's owner once; both read this one value (`hive/cp/live_mergetrain.py:merged_verify_cap`). Raise it when the target moves often (every move under a waiting row costs one verification). Blank or not an integer: the default; a negative number is 0 (no merged-tree verification). | `6` |
| `HIVE_CP_MERGE_COMMIT` | The verified merge-commit path of `auto` lanes (merge candidate, merged-tree verification, CAS). Unset or 1/on: on for `auto` lanes only; any other value turns it off. Other lanes never write a merge commit. | unset (on for auto lanes) |

## Review policy: tier floors (optional)

The strength policy (`hive/review_policy.py`) gives each work tier (`light`, `standard`, `heavy`, `critical`)
floors on the reviewers' corpus strength (the snapshot named by `HIVE_MODEL_STRENGTH`; its scores are built from the
corpus and are never edited by hand). `reviews` approvals from distinct non-author families are needed; one of them
must meet `top`; on a tier that needs two or more reviews every other counted approval must meet `second` (on a
one-review tier `second` has no effect). A model is asked for a tier, and its approve counts, from the lower of
`review` and `second` (on a one-review tier: `review`); below that its approve is advisory.

| Tier | `author` | `review` | `reviews` | `top` | `second` |
|---|---|---|---|---|---|
| light | 0.55 | 0.43 | 1 | 0.43 | 0.43 |
| standard | 0.64 | 0.64 | 1 | 0.64 | 0.64 |
| heavy | 0.75 | 0.80 | 1 | 0.80 | 0.80 |
| critical | 0.85 | 0.80 | 2 | 0.85 | 0.74 |

Operator 2026-11-12 ("Deepseek or higher level muse"): critical work takes deepseek-flash (or Gemini 4 Argon) at the
top floor and Muse (muse-spark-1.3-contributor, 0.744) as the second family. Any model at or above 0.74 in another
non-author family counts as that second family too (with the 2026-11-11 snapshot also qwen38 0.763 and
gemini-3.6-flash 0.777).

Every cell can be overridden with `HIVE_REVIEW_FLOOR_<TIER>_<KEY>` (for example `HIVE_REVIEW_FLOOR_HEAVY_TOP=0.74`).
Floors are numbers from 0 to 1 and `reviews` an integer of at least 1; a blank value is unset and an unreadable one
keeps the code default (logged once). The overrides apply wherever the policy is read: the merge gate, the reviewer
loop's quorum and route pick, the bus review dispatch, the doctor's strong-review checks; set an override in every
one of those services' environments, or they disagree about the same row.

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_REVIEW_FLOOR_CRITICAL_SECOND` | The strength the second family's approve must reach on critical work (`HIVE_REVIEW_FLOOR_<TIER>_<KEY>`; the table above lists every default). `0.80` restores the 2026-11-09 rule (both families at the review floor). | `0.74` |

## Control-plane loops (all optional, default off)

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_LOOP_DEPLOYER_MODE` | Deployer loop mode (`hive/cp/deployer.py`): `off` plans nothing and touches nothing; `dry_run` computes the plan and records one `decisions` row, with no command, request or file written; `live` runs the plan (announce, backup, fetch, merge, import preflight, restart, health, doctor logs, read checks) with automatic rollback to the previous HEAD, and only for a lane whose `auto_deploy` flag is set. Kernel and image lanes are never deployed. Unknown values fail closed to `off`. Rollback: unset. | `off` |

## Control plane: unit restarts (deployer `restart_service`, optional)

The legacy doctor's restart allowlist, approval gate and SSH rate caps
(`docs/control-plane/DOCTOR-RETIREMENT.md` row 32), in `hive/cp/live_deployer.py`. Nothing
restarts until all of these hold: `restart_service` is in `HIVE_CP_LIVE_ACTIONS_DEPLOYER`, the
deployer loop is `live`, the exact `host:unit` pair is listed, `HIVE_CP_RESTART_PORT=ssh`, and an
approval for `restart:<host>:<unit>` exists whose `approved_by` starts with `operator:`, whose
`approved_at` is fresh and which no restart has consumed yet (one approval, one restart). PYTHIA
and ARGOS, the bus and control-plane units (`graeae-hive*`, `hive-cp-runner*`, `agent-bus*`,
`hive-bus*`) and every unit whose name carries a lane-B repository are refused whatever the list
says. Each restart is reserved in the `cp_restart_ledger` table before the SSH call, and lane B is
told on the `orchestrator.coordination` topic before (no notice, no restart) and after.

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_CP_RESTART_ALLOWED_UNITS` | Comma list of `host:unit` pairs a restart may target (`hydra:zeroclaw-worker@2`). `.service` is optional. A malformed entry allows nothing. The retired `HIVE_CP_RESTART_ALLOWED_HOSTS` / `HIVE_CP_RESTART_ALLOWED_SERVICES` cross product is ignored (the refusal says so). | empty (nothing) |
| `HIVE_CP_RESTART_PORT` | `ssh` installs the SSH restart port (`sudo systemctl restart` then `systemctl is-active`, `BatchMode=yes`; password targets through `sshpass -e`). Anything else: no live restart path (`restart_port_unavailable`). | unset |
| `HIVE_CP_RESTART_MAX_PER_HOUR` | Restarts attempted fleet-wide per rolling hour, counted from the ledger (a failed attempt counts). Not a number: `0` (no restarts). | `3` |
| `HIVE_CP_RESTART_HOST_COOLDOWN_S` | Seconds between two restart attempts on one host, any unit. Not a number keeps the default. | `1800` |
| `HIVE_CP_RESTART_APPROVAL_MAX_AGE_S` | An approval issued longer ago than this no longer authorises a restart, whatever its `expires_at`. Capped at 3600; not a number: `0`. | `900` |
| `HIVE_CP_RESTART_NOTICE_SESSION` | The lane-B session named in every restart notice (`notify_session`). | `jasonperlow-0a` |
| `HIVE_CP_RESTART_NOTICE_TO_URNS` | Comma list of agent URNs that also get a direct copy of each notice (the broadcast on the topic is the notice). | empty |
| `HIVE_CP_RESTART_SSH_KEY` | Identity file for key-auth restart targets. | ssh default |
| `HIVE_CP_RESTART_SUDO_PASSWORD` | Sudo password for key-auth targets without NOPASSWD, written to the remote `sudo -S` on stdin (falls back to `DOCTOR_SUDO_PASSWORD`). | unset (`sudo -n`) |

## Control plane: verify once (optional)

The verifier submits one verification per (repo, full head sha, target tip, policy version) and reuses
it for every row that delivered that head (`hive/cp/verify_ledger.py`). The `verify_ledger` table is
written from the bus listing every tick, in `dry_run` as well. `scripts/verify_once_replay.py` replays a
job snapshot and reports how many verifies the keying would have avoided.

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_VERIFY_ONCE` | `0`/`off`/`false`/`no` turns the ledger off: the verifier goes back to the old per-row rule (the ledger is still written, never read). Any other value, or unset, keeps it on. | on |
| `HIVE_VERIFY_POLICY_VERSION` | The policy half of the verification key. Changing it (after a suite change) makes every head a new key, so each is verified once more. | `1` |
| `HIVE_VERIFY_SUBMITS_PER_HOUR` | At most this many verifications submitted in a rolling hour; past it a row waits with `verify_hourly_cap`. A value that is not a number keeps the default; `0` stops new submissions. | `30` |
| `HIVE_VERIFY_INLINE_REVIEW` | `1` lets the hive-reviewer timer record its brief review on `verify:` jobs again (bus side; the fleet-ops `hive-reviewer.py` reads the same name). Unset keeps the review off: the bus answers 409 to it and the reviewer skips `verify:` kinds. | off |

## Legacy doctor retirement switches (all optional)

The legacy doctor's switch-off order and the inventory of what each hook does are in
`docs/control-plane/DOCTOR-RETIREMENT.md`. Every switch below defaults to today's behaviour.

| Variable | Meaning | Example |
|---|---|---|
| `HIVE_DOCTOR_SIBLING_BRANCHES` | HCP-03 rollback only. `1` restores the legacy `<branch>-rN` sibling for a doctor continuation (lost-work and stale-base). Unset (default): the continuation is a new head on the row's own branch (`hive.cp.reviewer.same_branch`); an existing `-rN` row is continued on its own branch, never a new `-rN+1`; a stale branch carrying another line's history goes to the operator instead of a sibling rebase. | `1` |
| `HIVE_DOCTOR_SWEEP_MIRROR_PREFETCH` | HCP-02 kill switch, default on. `0`/`off` stops the per-cycle git mirror prefetch for needs-review rows. Its only consumer is the remediation sweep (off while `HIVE_DOCTOR_REMEDIATE=0`); the verifier and merge-train loops keep their own mirrors. Shown in the doctor activity record `hooks.disabled`. | `0` |
| `HIVE_DOCTOR_SWEEP_MERGED_SETTLE` | HCP-02 kill switch, default on. `0`/`off` stops the doctor's merged-row settle (cancel a row whose commits are all in its base); the disposition loop's `superseded_by_merged` -> `close_with_evidence` covers it. The sweep then reports `merged_settle.refused`. | `0` |
| `HIVE_DOCTOR_SCENARIOS_OFF` | HCP-02 kill switch, default empty. Comma list of triage scenario ids the doctor stops acting on and paging for, because a live loop resolves them: only `S5`, `S10` and `S12` are accepted; any other id is ignored (still acted on) and listed in `hooks.scenarios_ignored`. The row is still classified and logged (`wait: handed_over`). | `S12,S5` |

## Control plane: bus job retention (optional)

The legacy doctor's cap-based terminal-row purge (`docs/control-plane/DOCTOR-RETIREMENT.md` row 19)
now runs as the `bus_retention` loop (`hive/cp/bus_retention.py`). The loop starts `off` with a budget of 0;
set it to `dry_run` first and read its `bus_retention:summary` / `bus_retention:plan` decisions. A
live purge also needs `HIVE_CP_LIVE_ACTIONS_BUS_RETENTION=purge_terminal_rows`. The planner, its
protections and its `RETENTION_*` knobs (caps, TTLs, `RETENTION_MIN_AGE_S`) are the doctor's,
unchanged (`hive/workers/retention.py`).

| Variable | Meaning | Default |
|---|---|---|
| `HIVE_CP_BUS_RETENTION` | Restricts only: `off` silences the loop's decide step, `dry_run` refuses every live purge, `live` is a passthrough (the loop mode stays the authority). | unset |
| `HIVE_CP_BUS_RETENTION_MAX_PER_TICK` | At most this many row ids in one purge decision (and one live purge call). Not a number or negative: `0` (plan, purge nothing). | `50` |
| `HIVE_RETENTION_DIR` | Where the JSONL snapshot of every row is written before it is purged (one file per UTC hour). A snapshot that cannot be written refuses the purge. | `~/.hive/retention` |

## Before deploy

Every variable above is a variable the doctor needs *at runtime*, and none of
them has a default any more. That is the point — but it moves the failure: a
container started without them no longer crashes, it starts *wrong*. It logs one
line, disables the feature that needed the variable, and keeps polling. Nothing
is broken and nothing looks broken; the doctor is simply blind, and you find
out later that a job was never triaged.

So check before you start it, not after:

```bash
# in the container image / host, with the doctor's environment loaded
python scripts/check_env.py

# ... and, if you want proof the bus is reachable at the configured address
python scripts/check_env.py --probe

# to check a specific environment file instead of the process environment
python scripts/check_env.py --env-file /etc/graeae/doctor.env
```

Exit codes:

| Code | Meaning |
|---|---|
| `0` | Ready: every required variable passed (and the probe answered, if `--probe` was given). |
| `1` | Not ready: at least one required variable is missing or malformed. The failing variables are named on stdout. |
| `2` | The variables are fine but the probe did not answer. The bus is not reachable at `HIVE_URL`. |

`--probe` does exactly one bounded GET against `HIVE_URL/v1/agents/stats`, with
a short timeout, and reports the status only — never the body.

Secret values are never printed. The rule is by **name**: any variable whose
name contains `token`, `key`, `secret`, `password`, `passwd` or `credential` is
reported as `ok (set)` and nothing else, so a token that lands in a variable
someone forgot to mark secret still is not echoed. A URL that turns out to
carry embedded credentials is reported with the userinfo replaced by `***@`
rather than as the whole URL.

The list of variables the checker enforces is machine-readable:
[`docs/environment-requirements.json`](environment-requirements.json). It is the
twin of this document, and a test asserts the two agree — a variable added to
one and not the other fails the suite, so the checker and this page cannot
drift apart.

Required for the doctor, in one place:

| Variable | Why it is required |
|---|---|
| `HIVE_URL` | Every bus call the doctor makes goes through it. |
| `HIVE_BUS_ADMIN_TOKEN` | The doctor registers as an orchestrator and calls `/v1/admin/*`; both use the admin token. |
| `HIVE_FLEET_INVENTORY` | Without it no host address is known, so restarts and token-mismatch auto-fix are refused. |
| `DOCTOR_OPENWEIGHT_BASE_URL` | Serves the triage and review phases and every unknown phase. |
| `DOCTOR_FIX_BASE_URL` | Where the fix model is served. |
| `DOCTOR_OPENWEIGHT_MODEL` | The model id the open-weight path asks for; there is no safe default to guess. |
| `MNEMOS_URL` | Loop-event fetches go to MNEMOS; without it the doctor cannot classify a failed loop. |
| `MNEMOS_TOKEN` | `fetch_loop_events` returns `None` without it, so the loop classification silently stops. |
