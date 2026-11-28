# Hive control plane as a product: reproducible, idempotent, releasable (2026-11-11)

Status: design and execution plan, documentation only. Nothing in this document changes code, a
deploy, a loop mode or a host. It is the graeae-hive half of the fleet-ops reproducible-deploys spec
(R1-R10) and follows [LOOP-ARCHITECTURE-20261110.md](LOOP-ARCHITECTURE-20261110.md) and
[REVIEW-ENGINE-20261110.md](REVIEW-ENGINE-20261110.md). Where a statement is read from the tree it
cites `file:line` (line numbers as of the integrate tip `a7d14004`, 2026-11-11); where it is a judgement
it is marked **inference**. Host names, addresses and
account names are deliberately absent: "the bus host" runs the bus and the runner, "the build host"
builds artifacts, "the git mirror host" holds the bare repositories.

Operator target (2026-11-11, verbatim intent): four images -- `hive-bus` (API + dashboard),
`hive-control-plane` (all 13 loops in one process, each moded by config, the upstream PR monitor
folded in as a loop), `hive-engine` (the deterministic per-job engine being built on the
`hv/review-engine-*` line, HMAC-signed `hive-review/v1` envelopes), `hive-worker` (a thin per-host
poller that claims jobs and launches engine containers). State moves from the SQLite `cp.db` into
Postgres with versioned migrations; configuration comes from one manifest per environment; deploys
are build-once / deploy-by-digest with plan, apply and rollback behind health gates; every loop
action is proven safe to replay. Order: stabilise and fix (in progress), the doctor ports (in
progress), then this. Cutover only after a scratch-environment dry run, with lane B told and a
rollback ready.

Sections: 1 current state, 2 target architecture, 3 state plan, 4 config plan, 5 deploy plan,
6 idempotency plan, 7 upstream monitor as a loop, 8 worker thinning, 9 phased execution,
10 open questions, 11 execution record.

---

## 1. Current-state inventory

### 1.1 Processes and units

| Process | Unit (in this tree) | Entry point | Store it writes | Notes |
|---|---|---|---|---|
| Bus API + dashboard | `deploy/systemd/graeae-hive@.service` (one instance per port; role from a per-instance drop-in, `deploy/systemd/graeae-hive@5005.service.d/role.conf`); a path-routing front `deploy/haproxy/graeae-hive.cfg` | `uvicorn hive.bus.app:app --host 127.0.0.1 --port %i --workers 1` (`deploy/systemd/graeae-hive@.service`) | the jobs backend (`HIVE_BACKEND`, `hive/persistence/factory.py:11-46`) AND the control-plane store (section 1.4) | `hive/bus/app.py:514-519` `lifespan` calls `repo.init()`; 27 router modules are included at `hive/bus/app.py:560-585`. Only the primary runs the reaper (`hive/bus/multiproc.py`); `/health` returns 503 when the DB probe fails or a primary's reaper is not running (`hive/bus/routers/system.py:21-55`). The dashboard is one static file served from `HIVE_DASHBOARD_PATH` (`hive/bus/routers/system.py:62-93`); the tracked copy is `dashboard.html` at the repo root. |
| Control-plane runner | `deploy/hive-cp-runner.service` (`User=graeae-hive`, `EnvironmentFile=/etc/hive/hive-cp-runner.env`, `ReadWritePaths=/var/lib/hive`) | `python -m hive.cp.runner --interval 60` | the control-plane store | one sequential tick over `KNOWN_LOOPS` (`hive/cp/runner.py:5583-5839`, the loop at `:5695`); reads the bus over HTTP only, writes to it only through the live executor ([RUNNER.md](RUNNER.md)). |
| Upstream PR monitor | `deploy/upstream-monitor.service` + `deploy/upstream-monitor.timer` (30 min, `RandomizedDelaySec=300`) | `python -m hive.workers.upstream_monitor --once` | the control-plane store (`upstream_prs`) | a oneshot that polls GitHub (GET only), submits rework continuations with `POST /v1/jobs` and marks merged PRs done with `PATCH /v1/jobs/{id}` through its own urllib transport (`hive/workers/upstream_monitor.py:640-692`), outside the live executor. |
| Deterministic verifier | `deploy/hive-verifier.service` (template only, "nothing installs this") | `python -m hive.workers.hive_verifier` | none (bus PATCH) | the reference suite table `hive/workers/hive_verifier.py` `SUITES` that the worker must mirror ([WORKER-VERIFY.md](WORKER-VERIFY.md)). |
| Worker (one unit per kind, N fan-out instances) | `systemd/hive-worker-<kind>.service` and `hive-worker-zeroclaw@.service` on the rollout branch (see 1.5) | `/usr/bin/python3 /opt/graeae/hive_worker.py` with `WORKER_KIND=zeroclaw` or `codex` | none (bus only) | registers, heartbeats, claims, runs the driver, PATCHes the result. |
| Deploy facts timer | not in this tree | writes `deploy-facts.json` (`hive/cp/deploy_facts.py:1-17`, default path `/var/lib/hive-deploy-facts/facts.json`) | a file | the deployer loop's only input; the runner cannot reach the git host itself. |
| Legacy doctor | retired 2026-11-08 ([RUNNER.md](RUNNER.md) "HCP-03"); `hive/workers/doctor.py` is still imported by eight control-plane modules (LOOP-ARCHITECTURE section 1) | | | the ports that remove the imports are the "in progress" prerequisite. |

Measured cadence on the production runner: ticks land about every 3 minutes, so the slowest loop sets
the cadence for all (LOOP-ARCHITECTURE section 1).

### 1.2 The 13 loops and how they are moded today

`hive/cp/loops.py:16-40` names them: `placer`, `pool_manager`, `verifier`, `reviewer`, `merge_train`,
`deployer`, `disposition`, `dlq_sweep`, `closure_sweep`, `continuation_sweep`, `author_gap`, `triage`,
`bus_retention`. The decide function per loop is the `DECIDERS` table (`hive/cp/runner.py:5487-5500`).

A loop's mode is a **row**, not configuration: `loop_control.mode` in the store (`off` / `dry_run` /
`live`, `hive/cp/lifecycle.py:95-106`), created `off` the first time the tick looks at the loop
(`hive/cp/loops.py:98-124`), changed by `PUT /v1/cp/loops/{loop}` (`hive/bus/routers/loops.py:46`) or by
hand with `sqlite3` ([RUNNER.md](RUNNER.md) "Turn a loop on"). The hourly action budget
(`actions_per_hour`) is the same row. `live` acts only when three more things hold, all environment:
an actor URN (`HIVE_CP_ACTOR_URN`, `hive/cp/bus_client.py:40`), a per-loop allow-list
`HIVE_CP_LIVE_ACTIONS_<LOOP>` (the un-suffixed `HIVE_CP_LIVE_ACTIONS` is the disposition loop's,
`hive/cp/bus_client.py:214-232`), and a registered handler (`hive/cp/live_registry.py`; the 31
`register(...)` calls are listed in section 6.2). Several loops carry a second, older mode switch in
the environment that predates the table (`HIVE_LOOP_PLACER_MODE` `hive/cp/placer.py:418`,
`HIVE_LOOP_POOL_MODE` `hive/cp/pool.py:63`, `HIVE_LOOP_REVIEWER_MODE` `hive/cp/reviewer.py:63`,
`HIVE_LOOP_MERGE_TRAIN_MODE` `hive/cp/merge_train.py:49`, `HIVE_LOOP_DEPLOYER_MODE`
`hive/cp/deployer.py:48`, `HIVE_MERGE_LANES_MODE` `hive/cp/merge_lanes.py:75`, `HIVE_GPU_POOL_MODE`
`hive/cp/gpu_pool.py:40`, `HIVE_CLASS_REMEDY_MODE` `hive/cp/class_remedy.py:67`) plus per-loop kill
switches (`HIVE_CP_DLQ_SWEEP`, `HIVE_CP_CLOSURE_SWEEP`, `HIVE_CP_CONTINUATION_SWEEP`,
`HIVE_CP_TRIAGE`, `HIVE_CP_AUTHOR_GAP`, `HIVE_CP_BUS_RETENTION`, `HIVE_CP_SUPERVISOR_QUESTIONS`,
`HIVE_CP_GHOST_CLOSE`, `HIVE_CP_AUTO_APPROVE`, `HIVE_CP_LANE_AUTO`, `HIVE_CP_MERGE_COMMIT`). So one
loop's effective mode is the conjunction of a store row and up to four environment variables spread
over three places. Section 4 collapses this into one manifest section per loop.

### 1.3 Drop-ins by category (the environment the two units really run with)

The operator reports about 40 drop-in files under the bus unit's and the runner unit's `.d`
directories on the bus host. The fleet-ops repository tracks **nine** of them (the bus host's
`systemd/` tree under gitops, README "captured from the live host so the repo matches what runs",
2026-11-09). The gap between
nine tracked and about forty live is itself a drift finding (**inference**: the live count is the
operator's, not measured here). What the tracked nine carry, by category, with the variables they set:

| Category | Drop-in (fleet-ops) | Variables | Where the code reads them |
|---|---|---|---|
| Live actor + allow-lists | `hive-cp-runner.service.d/live-canary.conf` | `HIVE_CP_ACTOR_URN`, `HIVE_CP_LIVE_ACTIONS` (disposition: requeue + close), `HIVE_CP_LIVE_ACTIONS_REVIEWER`, `_PLACER` (empty), `_VERIFIER`, `_MERGE_TRAIN`, `_DEPLOYER` | `hive/cp/bus_client.py:185-232`, `hive/cp/live_executor.py` |
| Live allow-lists, later additions | `dlq-sweep-live-20261110.conf`, `sweeps-live-20261110.conf`, `reviewer-reroute-live-20261110.conf` | `HIVE_CP_LIVE_ACTIONS_DLQ_SWEEP`, `_CLOSURE_SWEEP`, `_CONTINUATION_SWEEP`, `_REVIEWER` (a second definition; systemd applies drop-ins in lexical order, so the later file's `Environment=` wins -- the same key lives in two files) | same |
| Lane-B exclusion and cooldowns | `live-canary.conf` | `HIVE_CP_LIVE_EXCLUDE_REPOS` (three lane-B repos), `HIVE_CP_LIVE_COOLDOWN_S` | `hive/cp/bus_client.py:43`, `hive/cp/live_executor.py:119-131` |
| Pool authority | `live-canary.conf` | `HIVE_CP_POOL_LIVE_HOSTS` (nine worker host names) | `hive/cp/pool.py:69` |
| Merge train | `live-canary.conf`, `merge-cap-20261111.conf` | `HIVE_MERGE_SSH_HOST` (**an address in a drop-in**: exactly the class the spec's R1/R5 forbid), `HIVE_CP_SUPERSEDED_FROM_PORT`, `HIVE_CP_LANE_MERGE_CAP_PER_HOUR` | `hive/cp/live_mergetrain.py:110`, `hive/cp/runner.py:1250`, `hive/cp/approvals.py:54` |
| Verify routing | `verify-pin-20261108.conf` | `HIVE_VERIFY_PREFERRED_MODELS` | `hive/cp/live_verifier.py` |
| GPU pool engines (bus) | `graeae-hive.service.d/local-route-caps-20261109.conf`, `llama-engines-20261110.conf`, `zz-qwen-engine-24-20261111.conf` | `HIVE_LOCAL_ROUTE_CAPS`, `HIVE_LLAMA_ENGINES` (label=URL pairs, an address again), `HIVE_QWEN_ENGINE_MAX_QUEUE` | `hive/cp/gpu_slots.py:101`, `hive/bus/routers/api_usage.py:30-33`, `hive/cp/gpu_slots.py:293-294` |
| GPU pool engines (not tracked; names from code) | -- | `HIVE_GPU_POOL_MODE`, `HIVE_GPU_POOL_ENGINES`, `HIVE_GPU_POOL_BACKLOG_OVERRIDE`, per engine `HIVE_GPU_POOL_<E>_SLOTS`, `_SLOTS_URL`, `_MODEL`, `_CLAIM_MODELS`, `_CODER_ROUTE`, `_REVIEW_ROUTES`, `_CODER_HOSTS`, `HIVE_GPU_REVIEW_RESERVE_<E>` | `hive/cp/gpu_pool.py:40-61` |
| Budget gate / secret gate (reported by the operator, not tracked in fleet-ops) | -- | the budget gate is `hive/core/budget_gate.py` + `hive/core/minimax_budget.py` (`HIVE_MINIMAX_USAGE_LOG`); the secret gate is the merge train's exact-value gate (tip commit `63ce9479`); their drop-in variable names are **not visible from this tree** | **inference**: they are among the ~31 untracked drop-ins |
| Store location | `/etc/hive/hive-cp-runner.env` (not in git) | `HIVE_URL`, `HIVE_BACKEND`, `HIVE_CP_STORE`, `HIVE_CP_DB`, `AGENT_BUS_DB`, `POSTGRES_DSN`/`HIVE_PG_DSN` | `hive/cp/store.py:71-183`, `hive/persistence/factory.py:32-37` |

Every `HIVE_*` name read anywhere under `hive/` is inventoried in section 4.2 (182 literal
`os.environ` reads plus about 150 names read through `*_ENV` constants; 108 are declared in
`docs/environment-requirements.json`, which `scripts/check_env.py` validates). Running the
`scripts/audit_doc_links.py` rules over section 4.2 lists **38 names the code reads that the
requirements file does not declare** (among them `HIVE_CP_DLQ_PER_TICK`, `HIVE_CP_REVIEW_CHILD_LIMIT`,
`HIVE_VERIFY_PREFERRED_MODELS`, `POSTGRES_DSN`, `GITHUB_TOKEN`); declaring them is a phase-1 deliverable,
because the manifest schema is generated from that file.

### 1.4 Stores

| Store | Backend today (bus host) | Written by | Size / rows (operator, after vacuum) |
|---|---|---|---|
| Jobs backend (`jobs`, `agents`, `events`, `messages`, `job_audit_log`, `job_result_history`, `hive_cache`, `worker_kind_stats`, `scheduled_jobs`, `capacity_*`, `usage_ledger`; DDL `hive/persistence/sqlite.py:127-340, 612`) | Postgres (`HIVE_BACKEND=postgres`, `hive/persistence/postgres.py`) | the bus | not in scope here |
| Control-plane store `cp.db` (one SQLite file, WAL) | the **file store**: on any backend other than `sqlite`, `cp_backend()` answers `file` and the path is `HIVE_CP_DB`, else `cp.db` next to `AGENT_BUS_DB` (`hive/cp/store.py:152-183`) | the runner, the upstream monitor, AND the bus: fifteen bus modules open `cp_connection()` directly (`hive/bus/routers/{work_items,cp_hosts,cp_lifecycle,cp_replay,cp_routes,loops,cp_capacity,admin,api_usage,cp_approve,cp_console,upstream,live_status,cp_decisions}.py`, `hive/bus/domain/review_dispatch.py`), and the claim path reads `host_caps` through it (`hive/cp/placer_bus.py:86,159`, called from `hive/bus/routers/jobs.py:1280`) | ~1.8 GB; `decision_log` 243k rows |

The 23 control-plane tables, their owner module and retention:

| Table | DDL | Retention / growth today | Written by |
|---|---|---|---|
| `lifecycle` (+ `inputs_json`, `merged_at` added by `ALTER`) | `hive/cp/lifecycle.py:65-80`, `hive/cp/runner.py:799-807` | one row per job the tick has seen; never pruned | runner backfill, `ghost_rows`, bus `upstream` router |
| `lifecycle_transitions` | `hive/cp/lifecycle.py:116-144` -- filled by **SQLite triggers** on `lifecycle` | 30 days (`HIVE_CP_TRANSITIONS_KEEP_DAYS`, added on the tip 2026-11-11, `hive/cp/runner.py:2521`) | the triggers |
| `lifecycle_repo` | `hive/cp/runner.py:803` | one row per job | runner |
| `decisions` | `hive/cp/lifecycle.py:81-93` | 7 days or 1.5 M rows, batched prune, never under 48 h (`hive/cp/runner.py:192-200, 2422-2470`) | runner (dry-run recorder and live executor), bus `PUT /v1/cp/loops` |
| `decision_log` | `hive/cp/decision_log.py:77-92` | `HIVE_CP_DECISION_LOG_KEEP_HOURS` (48 h) and 250 k rows, whole ticks, oldest first (`hive/cp/decision_log.py:40-50`); the ~13 M rows/day measured before the cap is why `cp.db` reached 18.7 GB once | runner `_log_tick` |
| `decision_keys` | `hive/cp/matrix.py:30-43` | never pruned by design (the matrix coverage registry) | runner |
| `loop_control` | `hive/cp/lifecycle.py:95-106` | 13 rows | runner, bus `PUT /v1/cp/loops` |
| `merge_lanes` (+ `merge_policy`, `merge_cap_per_hour` added by `ALTER`) | `hive/cp/merge_lanes.py:88-115` | one row per lane | lane sync, runner |
| `class_remedy` | `hive/cp/class_remedy.py:99-119` | grows per remedy; no prune found | runner (`hive/cp/remedy_tick.py`) |
| `host_caps` | `hive/cp/host_caps.py:62-84` | one row per host | runner (pool manager), bus `cp_hosts`, claim path |
| `routes`, `route_breakers` | `hive/cp/routes.py:303-331` | one row per route | runner, bus `cp_routes` |
| `base_suite_cache` | `hive/cp/merge_train.py:244-251` | one row per (repo, tip); no prune found | runner |
| `verify_ledger` | `hive/cp/verify_ledger.py:74-94` | 14 days, when a listing holds verify children ([STORE.md](STORE.md) "Retention in the file") | runner |
| `upstream_prs` | `hive/cp/upstream.py:31-44` | rows leave 7 days after merge (`hive/cp/upstream.py:258`) | bus `upstream` router, the monitor |
| `cp_approvals` | `hive/cp/approvals.py:173-180` | one row per approved job (`expires_at`) | bus `cp_approve` |
| `cp_alerts`, `failure_class_status` | `hive/cp/alerts.py:100-121` | open/cleared alerts; one row per class | runner `alerts_step` |
| `pool_host_ledger` | `hive/cp/runner.py:5177-5184` | one row per host | runner |
| `cp_restart_ledger` | `hive/cp/restart_ledger.py:36-49` | one row per restart attempt; no prune found | runner (deployer) |
| `api_usage_minute`, `api_usage_cursor` | `hive/cp/api_usage.py:22-42` | 8 days, dropped on ingest (`hive/cp/api_usage.py:47`) | bus `POST /v1/stats/api-usage/ingest` |

Two schema facts matter for section 3: the store has **no schema version** -- every table is
`CREATE TABLE IF NOT EXISTS` applied from the modules' `DDL` constants (`hive/cp/store.py:104-134,
186-196`), with columns added after shipping handled by ad-hoc `PRAGMA table_info` + `ALTER TABLE`
in three places (`hive/cp/runner.py:811-835`, `hive/cp/merge_lanes.py:117-130`,
`hive/cp/verify_ledger.py`); and the `migrations/` directory holds exactly one unapplied jobs-backend
proposal (`migrations/2026-06-03-jobs-dedup.sql`), nothing for the control plane.

### 1.5 The two code lines

| Line | Branch | What ships | Tests |
|---|---|---|---|
| Bus + control plane ("serve") | `deploy/integrate-20261017` (this tree, tip `63ce9479`) | the `hive` package: `hive.bus`, `hive.cp`, `hive.core`, `hive.persistence`, `hive.workers` (`pyproject.toml` `[tool.setuptools] packages`); version `0.2.0`; a reference copy of the worker at `deploy/hive_worker.py` that the characterisation tests load | `tests/` (230 files) plus root `test_*.py` (116) |
| Worker ("rollout") | `rollout/hive-worker-line-20261101` (tip `25eb4aa7`) | `hive_worker.py` (12,855 lines, the copy audited at `../hive_worker_line.py`), `hive_budget.py`, `provenance.py`, `deploy/hive-worker-deploy.sh` + `.service` + `.timer`, `systemd/hive-worker-*.service` templates, `hosts/<host>/hive-worker.conf` (KINDS, ZEROCLAW_FANOUT, RUN_AS) and optional `hosts/<host>/hive-worker-zeroclaw-route.conf` | none on that line; "the fleet pulls it" ([WORKER-VERIFY.md](WORKER-VERIFY.md) "The two lines") |

The two copies are not generated from one another; every rule in WORKER-VERIFY.md was found as drift
between them.

### 1.6 Deploy mechanisms today

| Component | Mechanism | Rollback | Problems the spec names |
|---|---|---|---|
| Bus + runner on the bus host | **bundle merges into the live checkout** `/srv/agent-bus` (spec R2/R8; `deploy/README.md` says this checkout "alone is not a complete runtime"); drop-ins copied by hand, `systemctl daemon-reload`, restart (the fleet-ops README beside the drop-ins); env rendered per [`docs/CONTROL_HOST_DEPLOY.md`](../CONTROL_HOST_DEPLOY.md) | a rollback text file next to the checkout (spec appendix) | no digest, no plan, state changed by `sqlite3` against `cp.db` |
| Worker on every host | `hive-worker-deploy.timer` every 5 min (`OnCalendar=*:0/5`) runs `hive-worker-deploy.sh`: clones the repo from the git mirror host over SSH (a password fallback via `sshpass` is wired in the script), checks out `DEPLOY_REF` (a **branch tip**, not a digest), installs `hive_worker.py` and a fixed `MODULES` list into `/opt/graeae`, installs unit templates and the host route drop-in, `touch`es the script so running workers restart at their next idle poll (`HIVE_WORKER_AUTO_RESTART`); the script self-updates and re-execs | none beyond moving the branch | the unit template hard-codes the bus URL (an address in a unit), the install is a file copy, "a change there reaches every host within ~5 minutes" with no gate |
| zoder / zeroclaw | binaries dropped per host (spec R6) | none | out of scope here; pinned inside `hive-engine` (section 2.3) |
| Loop modes, allow-lists, routes, lanes | `sqlite3`/`PUT /v1/cp/loops` against the store; `Environment=` drop-ins | unset the variable / set the row back | nothing in git describes the running state (spec appendix: "no" in the "recorded in git" column for every cp.db change) |

---

## 2. Target architecture: four images

One source tree, one build, four images from four entry points. All four are built from the same
tagged commit so bus, control plane and worker never disagree about the roster, the model families or
the envelope schema (LOOP-ARCHITECTURE 2.3 "hive-core-types"); the engine image pins the zoder release
it runs (spec R6).

### 2.1 `hive-bus`

| | |
|---|---|
| Contents | the `hive` package (`hive.bus`, `hive.persistence`, `hive.core`, the read-only `hive.cp` modules the routers import), `dashboard.html`, the Postgres driver (`asyncpg` is imported lazily, `hive/persistence/postgres.py:7`) |
| Entrypoint | `uvicorn hive.bus.app:app --host 0.0.0.0 --port 5005 --workers 1`; N instances with `HIVE_BUS_WORKERS=N` and one `HIVE_BUS_ROLE=primary` (`hive/bus/multiproc.py:45-52`), the front from `deploy/haproxy/graeae-hive.cfg` |
| Ports | 5005 (primary) and 5006-5009 (read workers) behind the front, exactly as `deploy/systemd/graeae-hive@.service` documents |
| Config inputs | `manifest.bus.*` (section 4) rendered to one env file: backend DSN by key-master name, `HIVE_BUS_ADMIN_TOKEN` by name, `HIVE_SHARED_SECRET` by name, `HIVE_ORCHESTRATOR_KINDS`, `HIVE_LOCAL_ROUTE_CAPS`, `HIVE_LLAMA_ENGINES`, `HIVE_QWEN_ENGINE_*`, the GPU pool engine block, retention |
| Health | `GET /health` (DB probe + reaper, role) `hive/bus/routers/system.py:21`; `GET /v1/stats/costs` `hive/bus/routers/stats.py:43`; `GET /v1/stats/api-usage` `hive/bus/routers/api_usage.py:117`; `GET /v1/cp/capacity` `hive/bus/routers/cp_capacity.py:133`; `GET /v1/hive/triage` `hive/bus/routers/live_status.py:227` |
| State | the jobs backend and the control-plane schema, both in Postgres (section 3); the image holds no state |

### 2.2 `hive-control-plane`

| | |
|---|---|
| Contents | the same `hive` package; entry `python -m hive.cp.runner` today, becoming the in-process scheduler of LOOP-ARCHITECTURE 2.2 (one asyncio task per loop with its own cadence and `wait_for` deadline; `runner.py` shrinks to it) |
| Entrypoint | `python -m hive.cp.runner --interval 60` until the scheduler lands; then `python -m hive.cp.scheduler` (new module, proposed) with the same `--once` for tests and `--bus-url` |
| Ports | none inbound. **Proposed:** one local health port (default 5015) answering `/health` with `{tick_at, loops: {name: {mode, heartbeat_age_s, last_error}}}` so the deploy tool and the drift check do not need the bus to see the runner. Today the runner has no endpoint; its health is read through the bus (`GET /v1/cp/loops`, `hive/bus/routers/cp_decisions.py:248`, `LOOP_STALE_AFTER_SEC` at `:180`). |
| Config inputs | `manifest.control_plane.*` (section 4): the store DSN by name, the bus URL, the actor URN, per-loop `{mode, actions_per_hour, cadence_s, deadline_s, live_actions, kill switches}`, the merge port host by name, lane-B repos, cooldowns, retention; the GitHub token for the upstream loop by name |
| Health | the health port above; `/v1/cp/loops` on the bus (`heartbeat_age_s` < `stale_after_sec` for every loop whose manifest mode is not `off`); zero tracebacks in the container log since start |
| State | none in the image; the control-plane schema in Postgres; the `deploy-facts.json` file becomes a manifest-declared bind mount or (preferred, **inference**) a small bus endpoint written by the deploy tool itself |

Fourteen loops once the upstream monitor joins (section 7). The scheduler owns a single writer
connection per loop task; with Postgres the "one writer" constraint SQLite imposed no longer
decides the process split, so staying in one process is a choice for read-your-writes and
simplicity, not a necessity (LOOP-ARCHITECTURE 2.2, 3.5).

### 2.3 `hive-engine`

Built on the `hv/review-engine-*` line by another agent; **this plan integrates with it and does not
duplicate it.** None of those branches is present in this clone (the only `engine` branches here are
`hv/ltd-engine-load-route-pick-20261110`, `hv/ltd-qwen-engine-gate-restore-20261109`,
`hv/orch-dash-engines-20261111`, all control-plane routing), so what follows is the contract from
[REVIEW-ENGINE-20261110.md](REVIEW-ENGINE-20261110.md) sections 2 and 4, which both sides must hold:

| | |
|---|---|
| Contents | the deterministic steps of a job: checkout exact head, merge-base, diff + chunk plan, suite/lint (the verify suites of `hive/workers/hive_verifier.py` and the worker's `_VERIFY_SUITES`, one table), the pinned zoder release and its zeroclaw daemon (spec R6), the verdict artifact writer and `review/<branch>-<job>` push with remote-SHA check, the no-fabrication check, the served-model record, the HMAC signer |
| Entrypoint | one container per job: `hive-engine run --job <json> --out <envelope.json>`; an MCP-HTTP surface on the worker host for the reviewer model's single `submit_verdict` tool (REVIEW-ENGINE section 2) |
| Ports | MCP-HTTP bound to the host loopback only (REVIEW-ENGINE 1.5 names the ic-engine precedent on a local port); nothing fleet-facing |
| Config inputs | the job row (repo, head, base, kind, preferred models), the per-host HMAC key **by key-master name**, the route table rendered from `manifest.routing` (zoder `config.toml` / `review.toml`, spec R10), the git mirror URL by name |
| Output contract | envelope `schema_version: "hive-review/v1"` = `{generated_at, job_id, repo, base_sha, head_sha, diff_sha256, sections: {diff_stats, chunks, tests, verdict, findings_located, served_models}, section_meta, failed_sections, review_result: {hmac, engine_version, command, run_id}}`, signed as ic-engine signs (canonical JSON, hmac blanked, HMAC-SHA256) |
| Health | `hive-engine selftest` (sign + validate a fixture envelope, run `zoder --version`, check the suite table) at image build and as the worker's post-deploy smoke |

What the bus and control plane must do for integration (phase 2 and 3 of REVIEW-ENGINE section 4):
`validate_review_envelope` on the result PATCH (schema version, required fields, `compare_digest`
against the host key, `head_sha` equal to the row's delivered head, verdict model a named non-author
family); a per-review flag "signature valid" counted in dry run and enforced later. Today's phase 1
(`run_review_direct` in the worker, `hive_worker_line.py:12159-12200`, result keys `review_evidence`,
`remote_ref`, `remote_sha`, `remote_verified`, `base_sha`, `files_changed`) is the field set the bus
already reads, so the envelope's `sections.verdict` must carry those same keys or the bus reader
(`hive/review_record.py`) must learn the envelope -- an open question (section 10, Q4).

### 2.4 `hive-worker`

| | |
|---|---|
| Contents | the thin poller (section 8): register, heartbeat, host gates, claim, launch an engine container with the job, relay the envelope, cleanup; `hive-core-types` for the roster and verdict schema; no zoder, no git, no suite tables |
| Entrypoint | `hive-worker --kind zeroclaw` (slot from `HIVE_WORKER_SLOT`), one systemd unit per slot as today (`hive-worker-zeroclaw@.service`) running the image through podman/quadlet; every fleet host runs containers (operator 2026-11-12, question 10), so no host needs the wheel-only path of LOOP-ARCHITECTURE 3.4 |
| Ports | none |
| Config inputs | `manifest.hosts.<host>.worker.*`: bus URL, kinds, slots, light-gate thresholds, disk/reaper policy, drain/busy marker paths, engine image digest, the engine's HMAC key name; **no model ladder** (section 8) |
| Health | heartbeat accepted by the bus (`POST /v1/agents/heartbeat`), `hive-engine selftest` passes on the host, worker reports `version`, `engine_digest`, `zoder_version` in the heartbeat metadata |

### 2.5 The contract between the images

**Bus API, versioned.** The worker uses six paths (`hive_worker_line.py`): `POST /v1/agents/register`
(body `runtime, kind, host, instance, pid, model, models, provider, autonomy_level, capabilities,
version, metadata` -> `urn`, `:5408-5468`), `POST /v1/agents/heartbeat` (metadata `current_job,
draining, build_busy, disk_full, accelerators, reaper facts`; the answer carries `directives` for
reap/drain, `:5470-5513`), `POST /v1/jobs/next?agent_urn=` (200 job, 409 or 404 re-register,
`:12822-12840`), `POST /v1/jobs/{id}/claim?by=` for light jobs (`:4073`), `PATCH /v1/jobs/{id}`
(status + result, `patch_job` `:5772`), `GET /v1/repos/{slug}`. The control plane writes to the bus only
through `/v1/admin/jobs/{requeue,review,review-reroute,offer,upstream,reclassify,purge}` and
`/v1/admin/cp/approve` with `X-Hive-Actor` and a registered orchestrator-kind actor
(`hive/bus/deps.py:380-400`). **Proposal:** freeze these as `bus-api/v1`, served on `/v1/*` unchanged;
the bus answers `GET /v1/version` with `{api: "v1", build: <digest>, schema: <migration id>}`; the
worker and control plane send `X-Hive-Client: hive-worker/<build>`; the claim path refuses a worker
whose build is outside the manifest's allowed window (LOOP-ARCHITECTURE 2.3 "skew"). A compatibility
rule already exists and stays: worker endpoints keep their shapes, new job columns are nullable
([MIGRATION.md](MIGRATION.md) "Compatibility rules").

**Engine envelope.** `hive-review/v1` as in 2.3; the worker never opens it, it relays it in the PATCH
body under `result.envelope` and copies the fields the bus reads today beside it until phase 3 flips
the reader.

**Worker claim protocol.** Unchanged wire shape; two additions: the registration `version` field moves
from the literal `hive_worker.py/2` to the image digest, and the heartbeat carries `engine_digest`.
The claim is already exactly-once by construction (`UPDATE ... WHERE status='queued'` + rowcount,
[`docs/MULTIPROCESS.md`](../MULTIPROCESS.md) "Claim correctness").

---

## 3. State plan: the control-plane tables into Postgres

### 3.1 What exists to reuse

- The Postgres repository already applies the **lifecycle** and **merge_lanes** control-plane DDL on
  `init()` through the sqlite-to-postgres translator (`hive/persistence/postgres.py:275-292`:
  `postgres_ddl(... + CONTROL_PLANE_DDL + MERGE_LANES_DDL + USAGE_LEDGER_DDL)`, with
  `CONTROL_PLANE_DDL = hive.cp.lifecycle.DDL` and `MERGE_LANES_DDL = hive.cp.merge_lanes.DDL`,
  `hive/persistence/sqlite.py:24-25`), adds columns with `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`
  and installs compatibility functions (`json_value`, `json_query`, two-argument `round`,
  `datetime(epoch, 'unixepoch')`, `hive/persistence/postgres.py:79-101`). So eight of the 23 tables
  (`lifecycle`, `decisions`, `loop_control`, `merge_lanes` and whatever `USAGE_LEDGER_DDL` brings)
  already have a Postgres shape, untested against the control-plane code paths.
- `_PgConnection` gives the `execute` / `executemany` / `executescript` / `commit` / `rollback`
  surface the `cp` modules use (`hive/persistence/postgres.py:167-217`), including `?` -> `$n`
  rewriting (`to_numbered`, `hive/persistence/dialect.py`) and typed null checks for the
  `IS NOT NULL` compare-and-set shapes the shared SQL uses (`type_null_checks`, `:116-130`).
- `cp_connection()` is the single seam: every control-plane read and write, in the runner and in the
  fifteen bus modules, goes through it (`hive/cp/store.py:264-283`). Adding a third branch,
  `HIVE_CP_STORE=postgres`, is one function.
- The ordering rule for two connections ("bus read first, release, then the control-plane
  connection", `hive/cp/store.py:25-31`) exists only because both were the same SQLite file; it stays
  harmless on Postgres.

### 3.2 Schema: what moves, what changes, what is dropped

Move every table in 1.4 with its columns unchanged, so no module changes its SQL. Type mapping is the
translator's (`TEXT`, `INTEGER` -> `BIGINT`, `REAL` -> `DOUBLE PRECISION`). Four things cannot be a
straight copy:

| Item | Today | On Postgres |
|---|---|---|
| `lifecycle_transitions` filled by SQLite triggers (`hive/cp/lifecycle.py:116-135`) | `CREATE TRIGGER ... AFTER INSERT/UPDATE OF state` with `strftime('%s','now')` | a plpgsql trigger function + two triggers in the migration; the `at` column keeps epoch seconds (`EXTRACT(EPOCH FROM now())`) so readers are unchanged |
| `PRAGMA table_info` column probes (`hive/cp/runner.py:812-815`, `hive/cp/merge_lanes.py:119`, `hive/cp/verify_ledger.py`) | SQLite only | not needed once columns come from migrations; the probes stay for the SQLite test path and are skipped when `cp_backend() == "postgres"` |
| `rowid` arithmetic in the decisions row cap (`hive/cp/runner.py:2422-2449`) | `max(rowid)`, `rowid <= ?` | `decisions` gains `seq BIGSERIAL`; the cap reads `max(seq)` (same O(log n) edge lookup). Record the change in the migration that adds the column |
| `incremental_vacuum` / `store_size_bytes` / `HIVE_CP_DB_ALERT_BYTES` (`hive/cp/runner.py:2538-2585`) and the opener's `PRAGMA auto_vacuum=INCREMENTAL` + 30 s `busy_timeout` (`hive/cp/store.py:89-92, 241-253`) | file-size housekeeping | replaced by `pg_total_relation_size` per table in the tick report; the alert threshold becomes a per-table row count in the manifest |

Dropped or bounded (operator intent, confirmed by the tree):

- `decisions` is **empty today** in the live store (operator). Keep the table (the executor's cooldown
  and the dedup window read it, `hive/cp/live_executor.py:251-304`, `hive/cp/runner.py:2351-2363`);
  nothing to migrate. **Inference:** it is empty because the recorder path currently writes
  `decision_log` and the executor's attempts, and the retention prune drained the rest; verify in the
  dry run that the cooldown query returns rows on Postgres after one live action.
- `decision_log` 243 k rows: migrate only the last 48 h (its own retention); the rest is already
  past `LOG_KEEP_HOURS`. On Postgres the row cap becomes a time partition or a daily `DELETE` by
  `at`; the manifest key `control_plane.retention.decision_log_hours` (default 48) replaces
  `HIVE_CP_DECISION_LOG_KEEP_HOURS` and `_MAX_ROWS`.
- `api_usage_minute`: 8 days, as now (`hive/cp/api_usage.py:47`).
- `base_suite_cache`, `class_remedy`, `cp_restart_ledger`: no prune exists; add a manifest retention
  (90 days) and a weekly prune in the `bus_retention` loop, which is already the retention planner
  (`hive/cp/loops.py:37-39`). `verify_ledger` keeps its 14 days.
- `decision_keys` and `lifecycle` / `lifecycle_repo`: kept whole (small; the matrix registry is never
  pruned by design); `lifecycle_transitions` keeps its new 30-day prune.

### 3.3 Versioned migrations

Reuse: the `migrations/` directory and the `.sql` + `.md` pair convention of
`migrations/2026-06-03-jobs-dedup.sql`; `split_sql_script` (`hive/persistence/postgres.py:34-72`) to
run a file statement by statement with comments and dollar-quoting respected (the trigger function
bodies must bypass the splitter the way `PG_COMPAT_FUNCTIONS` do, `:294`).

Add (new, proposed; names are proposals, not paths in this tree):

- migrations/cp/0001_baseline.sql ... 000N_<change>.sql (new directory), each idempotent (`IF NOT EXISTS`,
  `ADD COLUMN IF NOT EXISTS`), each with a `-- down:` section or a paired `_down.sql`.
- a table `cp_schema_version (id INTEGER PRIMARY KEY, applied_at, build, checksum)`; the migrator
  refuses a file whose checksum differs from the applied row (a migration is never edited after it
  ships; write a new one).
- a module `hive.cp.migrate` with `plan` (which files would run) and `apply`, used by the deploy tool
  and by `hive-control-plane` at start-up in **check-only** mode: a container whose code expects
  version N against a store at N-1 exits 3 with one log line and the health gate fails; it never
  migrates on its own. The deploy tool migrates (spec R8 "migrated by the deploy tool with backup +
  restore test").
- a test that builds the schema twice from the migrations and once from the modules' `DDL`
  constants and diffs `information_schema.columns`: the module constants stay the documentation of
  the shape, the migrations are the only thing that changes a live store.

### 3.4 Dual-write, compare, cut over

All three processes that write the store (runner, bus, monitor) must switch together, because the
store is shared (1.4). Steps, each reversible by one manifest key (`control_plane.store.mode`):

1. **`file` (today).** Nothing changes.
2. **Baseline migration.** The deploy tool creates the Postgres schema (`0001_baseline`) in a
   dedicated database or schema `hive_cp` next to the jobs tables (same cluster, same backup policy).
   Health gate: `cp_schema_version = 1`.
3. **`dual`.** `cp_connection()` yields a wrapper that applies every write to both stores and reads
   from the file; a write that fails on Postgres is logged with the SQL and counted, never raised
   (the file store stays authoritative). Only the bus and runner see this mode; the monitor is folded
   into the runner first (section 7) or runs `dual` through the same `cp_connection()`.
   Duration: 48 h, long enough for `decision_log` to roll over and every loop to run live at least
   once.
4. **Compare.** A read-only job (new script, proposed name scripts/cp_store_compare.py) diffs row counts
   and a canonical hash per table (sorted columns, JSON columns normalised) between file and
   Postgres; `decisions`, `decision_log`, `api_usage_minute` are compared over the overlap window
   only. Acceptance: zero differences on the state tables (`lifecycle`, `loop_control`,
   `merge_lanes`, `host_caps`, `routes`, `route_breakers`, `upstream_prs`, `cp_approvals`,
   `pool_host_ledger`, `decision_keys`), and the write-failure counter at zero.
5. **One-shot copy of the state tables** (the dual period cannot have written rows that predate it):
   `lifecycle`, `lifecycle_repo`, `lifecycle_transitions`, `decision_keys`, `merge_lanes`,
   `host_caps`, `routes`, `route_breakers`, `base_suite_cache`, `verify_ledger`, `class_remedy`,
   `cp_restart_ledger`, `cp_approvals`, `upstream_prs`, `pool_host_ledger`, `failure_class_status`,
   `cp_alerts`, `loop_control`, plus the last 48 h of `decision_log` and 8 days of
   `api_usage_minute`. Done with the runner stopped (one tick's gap, about one minute) and the bus's
   control-plane write routes refusing with 503 for the copy window (the job routes keep serving), so
   no write races the copy; `dual` does not queue writes, it applies them synchronously. Re-run the
   compare: zero differences.
6. **`postgres`.** Postgres is authoritative for reads and writes, and every write is still applied to
   the file too (the reverse of `dual`: a failed file write is logged and counted, never raised) for the
   rollback window (7 days); only then do the file writes stop and the file is renamed, not deleted.
7. **Rollback** at any step: set `mode` back to `file` and restart the three processes. In step 6 the
   file is still being written, so it is as current as the last successful file write (the counter says
   whether any failed); after the window it is stale by the time since the file writes stopped, and a
   rollback then is a restore, not a mode switch. The `decisions`/`decision_log` gap is accepted (both are
   observations with their own retention). (Review 2026-11-12: the earlier text called the file "at most
   one restart stale" while nothing wrote it.)

### 3.5 Replacing a container without loss

With the state in Postgres: stop the old `hive-control-plane`, start the new one, the first tick
rereads `loop_control` and every ledger; the executor's cooldown and dedup windows are store state,
so a replayed tick refuses what the old container already did (section 6). The bus is replaced
instance by instance behind the front, read workers first, primary last (the `MULTIPROCESS_RUNBOOK`
order); the reaper moves with the primary. A worker is replaced only when idle (today's
`HIVE_WORKER_AUTO_RESTART` idle-poll restart becomes the deploy tool's drain-then-replace). An engine
container is per job; replacing the image never touches a running job.

---

## 4. Config plan: one manifest per environment

### 4.1 Shape

`gitops/manifests/<env>.toml` in fleet-ops (spec R1), with these graeae-hive sections. Secrets appear
only as `secret = "<key-master entry name>"`; the deploy tool resolves them at render time into an
env file with mode 0600 on the target, never into the manifest, a unit or an image. Host names appear
only under `[hosts.<name>]`; the shipped code never contains one (today's exceptions: the worker unit
template's bus URL and `HIVE_MERGE_SSH_HOST` / `HIVE_LLAMA_ENGINES` values in drop-ins, 1.3).

```toml
[artifacts]
hive_bus           = { digest = "sha256:...", build = "<tag>" }
hive_control_plane = { digest = "sha256:...", build = "<tag>" }
hive_engine        = { digest = "sha256:...", build = "<tag>", zoder = "<zoder release + sha256>" }
hive_worker        = { digest = "sha256:...", build = "<tag>" }

[store]
jobs_dsn   = { secret = "hive/pg/jobs_dsn" }      # HIVE_BACKEND=postgres, POSTGRES_DSN
cp_dsn     = { secret = "hive/pg/cp_dsn" }        # HIVE_CP_STORE=postgres (new value)
cp_mode    = "postgres"                           # file | dual | postgres  (section 3.4)
cp_schema  = 7                                    # the migration id the build expects

[bus]
workers = 5                                       # HIVE_BUS_WORKERS; one primary + 4 read
admin_token      = { secret = "hive/bus/admin_token" }     # HIVE_BUS_ADMIN_TOKEN
shared_secret    = { secret = "hive/bus/shared_secret" }   # HIVE_SHARED_SECRET
orchestrator_kinds = [ ... ]                      # HIVE_ORCHESTRATOR_KINDS; default = DEFAULT_ORCHESTRATOR_KINDS in hive/bus/deps.py
local_route_caps = { "<host>-reviewer" = 8, "<host2>-reviewer" = 12 }  # HIVE_LOCAL_ROUTE_CAPS
llama_engines    = { "<label>" = "engine:<host>-reviewer" }           # resolved to a URL from [engines]
qwen_engine      = { name = "<host>-coder", max_queue = 24 }

[control_plane]
actor_urn      = "urn:agent:system:<env>:hive-control-plane"  # HIVE_CP_ACTOR_URN
exclude_repos  = ["riskyeats", "etlantis", "calliope"]        # HIVE_CP_LIVE_EXCLUDE_REPOS (lane B)
live_cooldown_s = 1800                                       # HIVE_CP_LIVE_COOLDOWN_S
fail_cooldown_s = 600                                        # HIVE_CP_LIVE_FAIL_COOLDOWN_S
merge_port     = { kind = "ssh", host = "git-mirror", key = { secret = "hive/merge/ssh_key" } }
health_port    = 5015

[control_plane.retention]
decisions_days = 7            # HIVE_CP_DECISIONS_RETENTION_DAYS (+ _MAX_ROWS)
decision_log_hours = 48       # HIVE_CP_DECISION_LOG_KEEP_HOURS (+ _MAX_ROWS, _PRUNE_BATCH)
api_usage_days = 8
ledgers_days = 90             # verify_ledger, base_suite_cache, class_remedy, cp_restart_ledger

[control_plane.loops.reviewer]
mode = "live"                 # loop_control.mode  (off | dry_run | live)
actions_per_hour = 20         # loop_control.actions_per_hour
cadence_s = 60
deadline_s = 120
live_actions = ["submit_review", "reroute_review", "fix_round_same_branch"]  # HIVE_CP_LIVE_ACTIONS_REVIEWER
[control_plane.loops.reviewer.knobs]
max_rounds = 2                # HIVE_REVIEW_MAX_ROUNDS
policy = "..."                # HIVE_CP_REVIEW_POLICY
# ... one [control_plane.loops.<name>] per loop; knobs are the loop's own names from 4.2

[control_plane.loops.pool_manager]
mode = "live"
live_actions = ["reoffer"]
authoritative_hosts = ["<host>", "..."]      # HIVE_CP_POOL_LIVE_HOSTS; must be [hosts.*] names

[control_plane.loops.upstream_monitor]        # section 7
mode = "dry_run"
cadence_s = 1800
live_actions = []                             # ["submit_rework", "mark_done"] when live
github_token = { secret = "forge/github/readonly_token" }   # GITHUB_TOKEN, GET only

[routing]            # spec R10: the ONE source for roster, families, ladders, caps (rendered to zoder, worker, bus)
# ...

[hosts.<name>]
roles = ["worker"]
worker = { kinds = ["zeroclaw"], slots = 4, bus = "bus", engine_hmac_key = { secret = "hive/engine/hmac/<name>" } }
worker.gates = { light = true, light_max = 2, min_free_gb = 20, disk_max_pct = 85, reap_pct = 80 }
```

Rules the renderer enforces (tests in fleet-ops): every `live_actions` entry is a registered handler
for that loop (`hive/cp/live_registry.py`, the `register(...)` list in 6.2) or the build fails; every
`authoritative_hosts` and `llama_engines` reference names a `[hosts.*]` / `[engines.*]` entry; a
`mode = "live"` loop with an empty `live_actions` is a warning (live-and-inert is legal, as the
placer is today, but must be deliberate); the same manifest rendered twice is byte-identical (R10).

### 4.2 Variable-to-key mapping (every `HIVE_*` read under `hive/`)

Grouped by consumer. Default is the code's default. "secret" = resolved by key-master name.
Variables not listed here are either lane-B/doctor legacy (`HIVE_DOCTOR_*`, `DOCTOR_*`, 60 names,
retired with the doctor -- the MIGRATION.md "Delete" list) or test-only.

**Store and bus plumbing**

| Variable | Manifest key | Default | Source |
|---|---|---|---|
| `HIVE_BACKEND`, `POSTGRES_DSN` / `HIVE_PG_DSN`, `HIVE_PG_POOL`, `HIVE_PG_POOL_MAX` | `store.jobs_dsn` (secret), `store.pool_max` | sqlite; pool on, 20 | `hive/persistence/factory.py:32-37`, `hive/persistence/postgres.py:235-247` |
| `HIVE_CP_STORE`, `HIVE_CP_DB`, `AGENT_BUS_DB` | `store.cp_mode`, `store.cp_dsn` (secret); the file path only while `cp_mode != postgres` | bus / `cp.db` | `hive/cp/store.py:71-183` |
| `HIVE_URL`, `HIVE_BUS_URL` (monitor), `PORT` | `bus.url` rendered per consumer (`HIVE_URL`); the bus serves it, never consumes it | 5005 | `hive/core/config.py:92-93`, `hive/workers/upstream_monitor.py:634` |
| `HIVE_BUS_TOKEN`, `HIVE_BUS_ADMIN_TOKEN`, `HIVE_SHARED_SECRET`, `MCP_BRIDGE_TOKEN`, `MCP_BRIDGE_ADMIN_TOKEN`, `MNEMOS_TOKEN`, `GITLAB_PAT`, `GITHUB_PAT`, `BUILDKITE_API_TOKEN`, `CLOUDFLARE_R2_API_TOKEN`, the mirror-host SSH password variable | `bus.secrets.*` (all secret) | empty = feature off | `hive/core/config.py:94-120` |
| `HIVE_BUS_WORKERS`, `HIVE_BUS_ROLE`, `HIVE_BUS_EVENT_RELAY_INTERVAL`, `AGENT_BUS_MAX_EVENT_SUBSCRIBERS` | `bus.workers`, role per instance (rendered), `bus.sse.*` | 1 / primary / 0.25 / 100 | `hive/bus/multiproc.py:45-52`, `hive/bus/event_relay.py:50` |
| `HIVE_ORCHESTRATOR_KINDS`, `HIVE_HOST_DENYLIST`, `HIVE_PROVIDER_DENYLIST`, `HIVE_REQUIRE_JOB_REPO`, `HIVE_AGENT_STALE_SECONDS`, `HIVE_AGENT_PURGE_AFTER`, `CLAIM_LEASE_SECONDS`, `CLAIM_SCAN_WINDOW`, `HIVE_CLAIM_HARD_MAX_AGE`, `RETAIN_DONE_JOBS_DAYS`, `RETAIN_TEST_JOBS_DAYS`, `HIVE_INFRA_PARK_TTL_S`, `HIVE_LEGACY_REVIEW_DISPATCH`, `HIVE_DASHBOARD_PATH`, `HIVE_DASHBOARD_CP_PANEL`, `HIVE_BUS_SWR`, `HIVE_WORK_ITEMS_*`, `HIVE_CP_OVERVIEW_CACHE_S`, `HIVE_CP_LOOPS_WRITABLE`, `HIVE_FASTJSON`, `MNEMOS_URL`, `HIVE_MNEMOS_SERVERS_FILE`, `HIVE_REPO_CATALOG`, `HIVE_FLEET_INVENTORY`, `HIVE_HOSTS_POOLS` | `bus.*` one key each, same names lower-cased | code defaults | `hive/core/config.py`, `hive/bus/deps.py:390`, `hive/bus/routers/*` |
| `HIVE_LOCAL_ROUTE_CAPS`, `HIVE_LLAMA_ENGINES`, `HIVE_QWEN_ENGINE_NAME`, `HIVE_QWEN_ENGINE_METRICS_URL`, `HIVE_QWEN_ENGINE_MAX_QUEUE`, `HIVE_GPU_SLOTS`, `HIVE_GPU_METRICS_URL`, `HIVE_POOL_FALLTHROUGH_MODELS`, `HIVE_POOL_FALLTHROUGH_WAIT_S`, `HIVE_MUSE_CONCURRENCY` | `bus.engines.*` with URLs resolved from `[engines]` (never literal) | unset = no cap | `hive/cp/gpu_slots.py`, `hive/bus/routers/api_usage.py:30-33`, `hive/cp/routes.py:80` |
| `HIVE_GPU_POOL_MODE`, `HIVE_GPU_POOL_ENGINES`, `HIVE_GPU_POOL_BACKLOG_OVERRIDE`, `HIVE_GPU_POOL_<E>_{SLOTS,SLOTS_URL,MODEL,CLAIM_MODELS,CODER_ROUTE,REVIEW_ROUTES,CODER_HOSTS}`, `HIVE_GPU_REVIEW_RESERVE_<E>` | `[control_plane.gpu_pool]` `mode`, `engines = [...]`, `[control_plane.gpu_pool.engine.<E>]` with the seven fields | off | `hive/cp/gpu_pool.py:40-61` |

**Control plane: runner-wide**

| Variable | Manifest key | Default | Source |
|---|---|---|---|
| `HIVE_CP_ACTOR_URN` | `control_plane.actor_urn` | unset = dry run everywhere | `hive/cp/bus_client.py:40` |
| `HIVE_CP_LIVE_ACTIONS`, `HIVE_CP_LIVE_ACTIONS_<LOOP>` | `control_plane.loops.<loop>.live_actions` (the un-suffixed one is `loops.disposition.live_actions`) | nothing allowed | `hive/cp/bus_client.py:214-232` |
| `HIVE_CP_LIVE_COOLDOWN_S`, `HIVE_CP_LIVE_FAIL_COOLDOWN_S`, `HIVE_CP_LIVE_EXCLUDE_REPOS`, `HIVE_CP_LIVE_ROUTE_CHANGE` | `control_plane.live_cooldown_s`, `fail_cooldown_s`, `exclude_repos`, `loops.disposition.knobs.route_change` | 1800 / 600 / lane B / off | `hive/cp/bus_client.py:42-43`, `hive/cp/live_executor.py:119-131` |
| `HIVE_CP_RUNNER_HOST`, `HIVE_CP_REVIEW_REFRESH_PER_TICK`, `HIVE_CP_SUPERSEDED_FROM_PORT`, `HIVE_CP_GHOST_CLOSE`, `HIVE_CP_AUTO_APPROVE`, `HIVE_CP_SUPERVISOR_QUESTIONS`, `HIVE_CP_SUPERVISOR_STALL_HOURS` | `control_plane.knobs.*` | code defaults | `hive/cp/runner.py:140-143, 371, 1250, 3606`, `hive/cp/supervisor_questions.py:87` |
| `HIVE_CP_DECISIONS_RETENTION_DAYS`, `HIVE_CP_DECISIONS_MAX_ROWS`, `HIVE_CP_STORE_PRUNE_BUDGET_S`, `HIVE_CP_STORE_VACUUM_PAGES`, `HIVE_CP_DB_ALERT_BYTES`, `HIVE_CP_TRANSITIONS_KEEP_DAYS`, `HIVE_CP_DECISION_LOG_KEEP_HOURS`, `HIVE_CP_DECISION_LOG_MAX_ROWS`, `HIVE_CP_DECISION_LOG_PRUNE_BATCH` | `control_plane.retention.*` (the SQLite-only vacuum/size keys are dropped in `postgres` mode) | 7 d / 1.5 M / 3 s / 8192 / 512 MiB / 30 d / 48 h / 250 k / 10 k | `hive/cp/runner.py:188-220`, `hive/cp/decision_log.py:43-46` |
| `HIVE_CP_DECISION_LOG_INPUTS`, `HIVE_CP_DECISION_LOG_INPUT_MAX_BYTES`, `HIVE_CP_DECISION_LOG_INPUT_TICK_BYTES` (S3, 2026-11-12) | `control_plane.retention.decision_log_inputs`, `.input_max_bytes`, `.input_tick_bytes` | on / 16 MiB per read (canonical) / 4 MiB new compressed blobs per loop tick | `hive/cp/decision_inputs.py` |
| `HIVE_CP_ALERTS`, `HIVE_CP_RENOTIFY`, `HIVE_CP_RENOTIFY_S`, `HIVE_CP_ALERT_SILENT_LOOP_S`, `HIVE_CP_ALERT_QUESTION_S`, `HIVE_CP_ALERT_LANE_WINDOW_S`, `HIVE_CP_ALERT_NTFY_URL`, `HIVE_CP_LANE_FLOORS`, `HIVE_CP_ALERT_CLASS_RATE`, `HIVE_CP_ALERT_CLASS_WINDOW_S`, `HIVE_CP_ALERT_CLASS_AGE_S` | `[control_plane.alerts]` | on; URL by name | `hive/cp/alerts.py:71-81` |
| `HIVE_HOST_CAPS_FILE`, `HIVE_CP_DEPLOY_FACTS_FILE` | `control_plane.inputs.host_caps` (rendered from `[hosts.*]`, the file disappears), `control_plane.inputs.deploy_facts` | optional | `hive/cp/host_caps.py:34`, `hive/cp/deploy_facts.py:27` |

**Control plane: per loop** (`[control_plane.loops.<loop>.knobs]`; the kill switches become
`mode = "off"`)

| Loop | Variables today | Source |
|---|---|---|
| placer | `HIVE_LOOP_PLACER_MODE`, `HIVE_CP_HOST_QUARANTINE_S`, `HIVE_CP_HOST_FAULT_ALERT_N`, `HIVE_CP_PIN_CONVERT_MIN_HOSTS` | `hive/cp/placer.py:418`, `hive/cp/placer_bus.py:726-728, 909` |
| pool_manager | `HIVE_LOOP_POOL_MODE`, `HIVE_CP_POOL_LIVE_HOSTS`, `HIVE_POOL_REVIEW_RESERVE`, `HIVE_POOL_CONTROLLER_HOSTS` | `hive/cp/pool.py:63-69` |
| verifier | `HIVE_CP_VERIFY_POLICY`, `HIVE_CP_VERIFY_REQUIRE_APPROVAL`, `HIVE_CP_VERIFY_DEBOUNCE_S`, `HIVE_CP_VERIFY_INHERIT`, `HIVE_CP_VERIFY_MAX_INFLIGHT_REPO`, `HIVE_CP_VERIFY_MAX_INFLIGHT_BRANCH`, `HIVE_CP_NO_SUITE_REPOS`, `HIVE_VERIFY_PREFERRED_MODELS`, `HIVE_CP_LIVE_VERIFY_FIX`, `HIVE_VERIFY_ONCE`, `HIVE_VERIFY_POLICY_VERSION`, `HIVE_VERIFY_SUBMITS_PER_HOUR`, `HIVE_VERIFY_INLINE_REVIEW` | `hive/cp/verify_policy.py:49-54`, `hive/cp/live_verifier.py:56`, `hive/cp/live_verify_fix.py:59` |
| reviewer | `HIVE_LOOP_REVIEWER_MODE`, `HIVE_REVIEW_MAX_ROUNDS`, `HIVE_CP_REVIEW_POLICY`, `HIVE_CP_REVIEW_CHILD_LIMIT`, `HIVE_CP_REVIEW_CHILD_CANCEL_PER_TICK`, `HIVE_CP_LIVE_FIX_ROUND`, `HIVE_CP_LIVE_MERGE_READY`, `HIVE_CP_LIVE_ADOPT_LEGACY_REVIEW`, `HIVE_CP_LIVE_VERDICT_COMPLETION`, `HIVE_AWAITING_REVIEW_MAX_S`, `HIVE_REVIEW_HEAD_ATTEMPTS`, `HIVE_REVIEW_HOLD_S`, `HIVE_REPORT_DISPOSITION`, `HIVE_REFRESH_MODEL`, `HIVE_REVIEW_CODEX_ENABLED`, `HIVE_MODEL_STRENGTH`, `HIVE_REVIEW_POLICY` | `hive/cp/reviewer.py:63-64, 241`, `hive/cp/runner.py:4182-4189`, `hive/cp/live_reviewer.py:148, 231, 359-360`, `hive/cp/review_timers.py:77-81`, `hive/review_policy.py:34-35`, `hive/review_queue.py:83` |
| merge_train | `HIVE_LOOP_MERGE_TRAIN_MODE`, `HIVE_MERGE_LANES_MODE`, `HIVE_MERGE_SSH_HOST`, `HIVE_CP_MERGE_COMMIT`, `HIVE_CP_LANE_AUTO`, `HIVE_CP_LANE_MERGE_CAP_PER_HOUR`, `HIVE_CP_APPROVAL_TTL`, `HIVE_MERGE_TRAIN_PRECHECK_ALLOW`, `HIVE_CP_REBASE_CLEAN`, `HIVE_CP_STACKED_HOLD_MAX_S`, `HIVE_CP_GATE_DESTRUCTIVE`, `HIVE_CP_AUTO_APPROVE_DESTRUCTIVE` | `hive/cp/merge_train.py:49`, `hive/cp/merge_lanes.py:75`, `hive/cp/live_mergetrain.py:110-113`, `hive/cp/approvals.py:50-54`, `hive/cp/merge_precheck.py:38`, `hive/cp/target_mismatch.py:60-64` |
| deployer | `HIVE_LOOP_DEPLOYER_MODE`, `HIVE_CP_DEPLOY_ENABLED`, `HIVE_CP_RESTART_ALLOWED_UNITS`, `HIVE_CP_RESTART_MAX_PER_HOUR`, `HIVE_CP_RESTART_HOST_COOLDOWN_S`, `HIVE_CP_RESTART_APPROVAL_MAX_AGE_S`, `HIVE_CP_RESTART_NOTICE_SESSION`, `HIVE_CP_RESTART_NOTICE_TO_URNS`, `HIVE_CP_RESTART_PORT`, `HIVE_CP_RESTART_SSH_KEY` (secret), `HIVE_CP_RESTART_SUDO_PASSWORD` (secret); `HIVE_CP_RESTART_ALLOWED_HOSTS` / `_SERVICES` retired 2026-11-11 | `hive/cp/deployer.py:48`, `hive/cp/live_deployer.py:308-333` |
| disposition | `HIVE_CP_LIVE_ACTIONS`, `HIVE_CP_DLQ_PER_TICK`, `HIVE_CP_REDO_PER_TICK`, `HIVE_CP_S18_PER_TICK`, `HIVE_CP_PROTECTION_PER_TICK`, `HIVE_CP_V2_RULES_PER_TICK`, `HIVE_CP_LIVE_REDO`, `HIVE_CP_ORPHAN_PER_TICK`, `HIVE_DAEMON_FAULT_QUARANTINE_THRESHOLD`, `HIVE_CP_TRANSIENT_RETRY`, `HIVE_CP_REMEDY_BACKOFF_S`, `HIVE_CLASS_REMEDY_MODE`, `HIVE_CP_CLASS_REMEDY_*` | `hive/cp/runner.py:3299-3303`, `hive/cp/live_continuations.py:46`, `hive/cp/orphan_failures.py:71`, `hive/cp/disposition.py:893`, `hive/cp/class_remedy.py:67, 190-226` |
| dlq_sweep | `HIVE_CP_DLQ_SWEEP`, `HIVE_CP_DLQ_SEEN_TTL`, `DLQ_SWEEP_DRY_RUN`, `DLQ_PROTECT_PROJECTS`, `DLQ_PROTECT_KIND_PREFIXES` | `hive/cp/dlq_sweep.py:79-84` |
| closure_sweep | `HIVE_CP_CLOSURE_SWEEP`, `HIVE_CP_CLOSURE_SEEN_TTL`, `HIVE_CP_CLOSURE_ANNOTATE`, `HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP` | `hive/cp/closure_sweep.py:74-101` |
| continuation_sweep | `HIVE_CP_CONTINUATION_SWEEP` | `hive/cp/continuation_sweep.py:67` |
| author_gap | `HIVE_CP_AUTHOR_GAP` | `hive/cp/author_gap.py:75` |
| triage | `HIVE_CP_TRIAGE` (+ the triage model pair `DOCTOR_TRIAGE_MODEL` / `DOCTOR_TRIAGE_BASE_URL`, the only doctor knobs MIGRATION.md keeps) | `hive/cp/triage.py:66` |
| bus_retention | `HIVE_CP_BUS_RETENTION`, `HIVE_CP_BUS_RETENTION_MAX_PER_TICK` | `hive/cp/bus_retention.py:68-69` |
| upstream_monitor (new) | `HIVE_BUS_URL`, `HIVE_MONITOR_URN`, `GITHUB_TOKEN` | `hive/workers/upstream_monitor.py:634-635, 849` |

**Worker** (`[hosts.<name>].worker`; the full list is the 70 names in `hive_worker_line.py`, grouped):
identity and bus (`WORKER_KIND`, `HIVE_URL`, `AGENT_HOST`, `HIVE_WORKER_SLOT`, `HIVE_WORKER_SLOTS`,
`POLL_INTERVAL`, `HEARTBEAT_INTERVAL`, `JOB_TIMEOUT`, `WORKSPACE_ROOT`, `HIVE_WORKER_STATE_DIR`,
`XDG_STATE_HOME`, `KEEP_WORKSPACE`); host gates (`HIVE_WORKER_GATE_LIGHT*`, `HIVE_WORKER_GATE_HEAVY_CAPS`,
`HIVE_WORKER_BUSY_DIR`, `HIVE_WORKER_BUSY_TTL`, `HIVE_WORKER_DRAIN_FILE`, `HIVE_WORKER_BUS_DRAIN`,
`HIVE_WORKER_LIGHT_DIR`, `HIVE_ACCEL_*`, the two mirror-host auth-check variables); disk and reaper (`HIVE_WORKER_CLEAN*`,
`HIVE_WORKER_DISK_*`, `HIVE_WORKER_MIN_FREE_GB`, `HIVE_WORKER_REPO_SIZE_GB`, `HIVE_WORKER_REAP*`,
`REAP_*`); lifecycle (`HIVE_WORKER_AUTO_RESTART`); **model routing, which leaves the worker**
(`HIVE_ZODER_AGENT`, `HIVE_ZODER_REVIEWER`, `HIVE_ZODER_REVIEWER_ROUTES[_FILE]`,
`HIVE_ZODER_REVIEWER_QUIET_TZ`, `HIVE_ZODER_LADDER`, `HIVE_TRIAGE_LADDER`, `HIVE_LOCAL_REVIEW_ROUTES`,
`HIVE_MODEL_STRENGTH`, `HIVE_MINIMAX_*`, `HIVE_MIMO_BUDGET_*`, `HIVE_CODEX_REVIEWER`, `CODEX_MODEL`,
`CODEX_SANDBOX`, the local coder engine base-URL variable, `HIVE_STRICT_ROLE_*`, `HIVE_PROTECT_ENFORCE`,
`HIVE_ZEROCLAW_REVIEW_GATE`, `HIVE_REVIEW_DIRECT`) -- section 8 says where each goes.

### 4.3 Loop modes and allow-lists as manifest sections, and how they reach the store

`loop_control` stays the runtime truth the tick reads (`hive/cp/runner.py:2324-2328`), because a
human kill switch through `PUT /v1/cp/loops/{loop}` must keep working in an incident. The manifest
becomes the **desired** state: `apply` writes each `[control_plane.loops.<loop>]` `mode` and
`actions_per_hour` through `set_loop_control` (`hive/cp/loops.py:235-313`, which records a
`set_mode` decision with the actor, so the audit trail is the existing one) with
`actor = "manifest:<commit>"`; the drift check compares the row to the manifest and reports a
hand change as `DRIFT` until it is written back (spec R4). `live_actions` and the knobs are rendered
into the runner's env file exactly as the drop-ins set them today, so no code path changes in the
first release; a later release reads them from the manifest file directly and drops the env
indirection.

Secrets by name: the renderer resolves `{ secret = "<name>" }` through the key master and writes the
value only into the target's 0600 env file; the rendered file's hash recorded in the apply ledger is
the hash of the file with secret values replaced by their names, so the ledger is safe to store.

---

## 5. Deploy plan: build once, deploy by digest, plan / apply / rollback

### 5.1 Build

On the build host (never the orchestration host), from a tag `hive-vX.Y.Z` on the serve line:

1. `python -m build` -> `graeae_hive_mind-X.Y.Z-py3-none-any.whl` (the project is already a
   setuptools package, `pyproject.toml`); the worker wheel is the same source tree with the thin
   entry point (LOOP-ARCHITECTURE 3.4).
2. Four `Containerfile`s (new, proposed, under `deploy/images/`) that install the wheel plus the
   per-image extras: `hive-bus` and `hive-control-plane` add `asyncpg`; `hive-engine` adds git, the
   pinned zoder release by sha256 and the forky toolchain the verify suites need; `hive-worker` adds
   only the container client.
3. Each image is pushed to the fleet registry (the git mirror host or the artifact store the spec's
   R2 names) and recorded with digest, source commit, builder, toolchain in a provenance file.
4. A `hive-engine selftest` and a bus smoke (`uvicorn` start, `/health` 200 against a throwaway
   Postgres) run inside the build; a failed smoke produces no digest.
5. The manifest `[artifacts]` section is a commit in fleet-ops that names the four digests. **No
   deploy reads a branch tip.**

### 5.2 Plan / apply / rollback

The tool is fleet-ops' (`fleet deploy plan|apply|rollback <env>`, spec R3). What it does for the Hive
components, in order:

| Step | plan prints | apply does | gate |
|---|---|---|---|
| 0 | the manifest commit, the current and target digests per image, the store mode, the migration ids (current -> target) | records the apply in the rollback ledger (5.4) with status `started` | the previous apply is not `started` |
| 1 | migrations that would run | backs up the `hive_cp` schema (`pg_dump`), runs `hive.cp.migrate apply`, verifies `cp_schema_version` | a restore of the dump into a scratch database succeeds (R7/R8 "tested restore") |
| 2 | bus instances that change | announces the bus restart to lane B (Hive topic `orchestrator.coordination`, the standing rule), replaces read workers one at a time, then the primary | per instance: `/health` 200 with the right `role`; then `/v1/stats/costs`, `/v1/cp/capacity`, `/v1/stats/api-usage` 200; `/v1/hive/triage` 200; zero tracebacks in the instance log for 60 s |
| 3 | runner changes (digest, env diff with secret values masked, loop desired-state diff) | replaces `hive-control-plane`, applies the loop desired state through the bus | the runner health port answers; within `2 x cadence` every loop whose mode is not `off` has `heartbeat_age_s < stale_after_sec` on `/v1/cp/loops`; zero tracebacks since start; the tick report's `jobs.ok` and `hosts.ok` are true |
| 4 | per host: worker digest, engine digest, env diff | drains the host (`~/.config/hive-worker/drain`, the existing marker), waits for idle, replaces the worker unit's image, runs `hive-engine selftest`, removes the drain | the host's heartbeat is accepted within 2 x `HEARTBEAT_INTERVAL` and reports the new digests |
| 5 | -- | submits one canary job (`verify:` kind on a repo with a known suite, the WORKER-VERIFY.md check) | the job reaches `done` with `tests_base`/`tests_head` counts inside 15 min (R8 "a canary job end to end") |
| 6 | -- | marks the ledger row `applied`; the drift check's next cycle must be empty | `fleet deploy plan` prints nothing (R10) |

Any failed gate runs `rollback` to the ledger's previous row automatically: images by digest, env
files from the ledger's rendered copies, loop desired state from the previous manifest, and the
migration's `down` only if the step 1 gate had passed and the schema id moved (a failed step 2-5
never touches the schema again). The bus is rolled back primary first (so the reaper is the known
build), then read workers.

### 5.3 Layout: compose for the scratch environment, quadlets for the fleet

- `deploy/compose/hive.yaml` (new, proposed): `postgres`, `hive-bus` (one primary), `hive-control-plane`,
  one `hive-worker` with a bind-mounted `hive-engine` image, all from `${HIVE_*_DIGEST}` variables
  the renderer fills from the manifest. This is the scratch environment of section 9.6 and the
  integration-test target.
- `deploy/quadlet/` (new, proposed): `hive-bus@.container` (one per port, role via a per-instance
  drop-in exactly as `deploy/systemd/graeae-hive@.service` does it today), `hive-control-plane.container`,
  `hive-worker@.container`; each `Image=` is a digest, each `EnvironmentFile=` is the rendered 0600
  file. The `.d` directories of today become **one** rendered drop-in per unit, `50-manifest.conf`,
  with a "generated from manifest <commit>, do not edit" header; the drift check reports any other
  file in the directory.
- The haproxy front keeps `deploy/haproxy/graeae-hive.cfg`, rendered from `bus.workers`.

### 5.4 Rollback ledger

One append-only table in the control-plane schema, written by the deploy tool (not by a loop), and
mirrored as a file on the artifact store:

`cp_deploy_ledger (id, env, manifest_commit, started_at, finished_at, status {started, applied,
rolled_back, failed}, images_json {bus, control_plane, engine, worker: digest}, schema_from,
schema_to, env_hashes_json {unit: sha256 of the rendered env with secrets masked}, gates_json {gate:
{ok, detail, at}}, actor, rollback_of)`.

The deployer loop's `deploy` decision (`hive/cp/verify_deploy.py`, [DEPLOYER-DESIGN.md](DEPLOYER-DESIGN.md))
gains its real port here: `DeployPort.deploy(repo, tip, expected_old)` is `fleet deploy apply` with
`expected_old` = the ledger's last `applied` manifest commit (a CAS on the ledger row, the same shape
as the merge port). Until the operator approves that, the ledger is written by people running the
tool and the loop stays at `needs_approval` (DEPLOYER-DESIGN "never automatic").

---

## 6. Idempotency plan: every loop action safe to replay

### 6.1 The replay test harness ("tick twice = same effects")

What exists:

- the decision log records every entry with its inputs and candidate row per tick
  (`hive/cp/decision_log.py:107-165`), `load_tick` reconstructs the candidate set, `replay` runs a
  decide over it and `same_effects` compares `(job_id, rule, action)` sets order-insensitively
  (`tests/cp/test_decision_log_20261110.py:98-120` proves it for `dlq_sweep`);
- the dedup window: a decision with the same `(job_id, rule, action)` (plus inputs for loop-level
  decisions) inside `DECISION_DEDUP_WINDOW_S` (3600 s, `:188`) is not recorded again (`hive/cp/runner.py:2331-2363`,
  `tests/cp/test_decisions_dedup_20261105.py`);
- the executor's cooldown gates: a job executed live within `HIVE_CP_LIVE_COOLDOWN_S` or failed within
  `HIVE_CP_LIVE_FAIL_COOLDOWN_S` is refused (`hive/cp/live_executor.py:251-304`), and the sweep kit's
  `_executed_keys` reads only `mode='live'` rows (`hive/cp/sweep_kit.py:308-325`);
- per-pass idempotency tests already exist for ghost rows, branch sweep, live registry, forge
  approve/merge (`tests/cp/test_ghost_rows_20261107.py:115`, `tests/cp/test_branch_sweep_apply.py:176`,
  `tests/cp/test_forge_forgejo_20261106.py:382, 468`).

What is added (new tests under `tests/cp/`, names proposed):

1. **`test_tick_twice_*`**: for every loop in `KNOWN_LOOPS`, build a fixture store and a fake bus
   (`fetcher`, `hosts_fetcher`, `backlog_fetcher`, `job_probe` are already injectable,
   `hive/cp/runner.py:5583-5597`), set the loop `live` with a recording `bus_port` that captures
   every call, run `tick_async` twice with the same `now` and the same bus answers, and assert:
   the second tick makes **zero** bus calls, records zero new `decisions` rows, and the
   `decision_log` effects of tick 2 equal tick 1 (`same_effects`). A third tick with `now` advanced
   past the cooldown but unchanged inputs must still make zero calls for actions whose bus-side state
   changed (the row is no longer `queued`, the review child exists), and exactly one for actions
   whose refusal was only the cooldown -- that second class is the list in 6.2 that needs a store
   key.
2. **`test_tick_twice_after_store_replace`**: tick once against store A, copy A to B (simulating a
   container replacement with state preserved), tick B: zero calls. Then tick against an **empty**
   store with the same bus: the calls that recur are exactly the ones whose idempotency depends on
   the store rather than on the bus or git; that list must be empty before cutover (it is the gap
   list of 6.2).
3. **Replay over the production log**: a read-only script (new, proposed name scripts/cp_replay_log.py)
   loads the last 48 h of `decision_log` ticks and replays each loop's decide; any effect
   difference is a regression report, run in CI against a nightly export (LOOP-ARCHITECTURE 3.2).

### 6.2 Decision keys and CAS inventory per loop, with the gaps

Legend: **key** = what makes the action a no-op the second time; **CAS** = the compare-and-set that
refuses a moved row; **gap** = replay safety that rests only on the store's cooldown.

| Loop | Live actions (`hive/cp/live_registry.py` registrations) | Key / CAS today | Gap |
|---|---|---|---|
| placer | `offer` (`hive/cp/live_placer.py`) | the bus refuses a job that is not `queued` and writes `eligible_hosts` once (`POST /v1/admin/jobs/offer`, `hive/bus/routers/admin.py:992`, `patch_job_status(... expected_status="queued")` at `:1081`) | none: a second offer of the same host is a no-op write; a different host is a new decision (correct) |
| pool_manager | `reoffer` (`hive/cp/live_pool.py`); `set_target_workers`, `quarantine`, `release_quarantine` applied in the decide (`pool_host_ledger`, `host_caps`) | requeue is guarded by the row's status on the bus; ledger writes are upserts keyed by host | **gap:** `reoffer` of a job whose host heartbeat is stale depends on the cooldown; add `failed_hosts` containing the host as the bus-side key (the requeue already sends `failed_hosts`, [RUNNER.md](RUNNER.md) "requeue_elsewhere") so a second reoffer is refused by the bus, not by the store |
| verifier | `submit_verification` (`hive/cp/live_verifier.py`), `submit_verify_fix` (`hive/cp/live_verify_fix.py`) | `verify_ledger` is keyed by child and by `(repo, head_sha)` (`hive/cp/verify_ledger.py:74-94`, the verify-once rule, `HIVE_VERIFY_ONCE`) | **gap:** the ledger is store state; the bus accepts a second `verify:` child for the same head. Add a job `idempotency_key = "verify:<repo>:<head_sha>:<policy>"` on submit so the active-dedup index refuses the duplicate (the mechanism of `migrations/2026-06-03-jobs-dedup.sql`, already in the Postgres `init`, `hive/persistence/postgres.py:289`) |
| reviewer | `submit_review`, `reroute_review`, `fix_round`, `mark_merge_ready`, `cancel_review_child`, `adopt_legacy_review`, `complete_verdict_from_tail` (`hive/cp/live_reviewer.py`) | `submit_review` goes through `dispatch_needs_review` with an idempotency key and an active-child check (`hive/bus/domain/review_dispatch.py:573`; the bus answers `review_exists`); `cancel` and `mark_merge_ready` are status CAS (`patch_job_status(... expected_status=...)`) | **gap:** `fix_round` (a new continuation job) and `reroute_review` (a `preferred_models` rewrite) have no bus-side key; add `idempotency_key = "fix:<parent>:<head>:<round>"` and make reroute a CAS on the child's current `preferred_models` (the bus already refuses a child "moving" onto its own route, fleet-ops drop-in note 2026-11-10) |
| merge_train | `merge`, `retarget` (`hive/cp/live_mergetrain.py`), `rebase_onto_target` (`hive/cp/live_rebase.py`) | git CAS: `update-ref <target> <new> <expected_old>` (`hive/cp/live_mergetrain.py:392-398, 422-427, 531-532`), a lost CAS is `cas_conflict` (`:880`); the approval row is consumed per job | none for `merge`; `retarget`/`rebase` write a branch and a `lifecycle.target_branch` -- the branch write is a CAS on the branch tip (same port) |
| deployer | `deploy`, `restart_service` (`hive/cp/live_deployer.py`) | `cp_restart_ledger` reserves `restart_key` before the SSH call and caps per hour/host (`hive/cp/restart_ledger.py`); one approval is one restart; `deploy` consumes its approval and the handler refuses unless the checkout's HEAD is still the approved previous head (`deployed_head_changed`), exercised through the real executor over a fake checkout (S3, `tests/cp/test_deployer_tick_20261112.py`) | the production `DeployPort` (DEPLOYER-DESIGN); section 5.4 gives it the ledger CAS |
| disposition | `requeue_elsewhere`, `close_with_evidence` (bus `requeue`/`reclassify`), `redo_same_branch` (`hive/cp/live_continuations.py`), `resubmit_orphan_failure` (`hive/cp/orphan_failures.py`), supervisor `ask_human` (record only) | requeue: the bus refuses a non-claimed/non-failed row; reclassify: `expected_status` + `expected_retry_count` (`hive/bus/routers/admin.py:230-240`) | **gap:** `redo_same_branch` and `resubmit_orphan_failure` create jobs without an idempotency key; add `"redo:<parent>:<head>"` / `"orphan:<job>"` |
| dlq_sweep | `resubmit_dead_letter`, `remove_dead_letter`, `dlq_needs_review`, `remediate_protection_violation` (guarded, `hive/cp/dlq_sweep.py`) | `remove`/`needs_review` are status CAS on the bus; the `_guarded` wrapper refuses a moved row | **gap:** `resubmit_dead_letter` creates a job; key `"dlq:<job>:<retry_count>"` |
| closure_sweep | `record_closure_state`, `submit_strong_review`, `close_empty_diff_parent`, `close_superseded_on_branch`, `close_superseded_done_on_branch` (`hive/cp/closure_sweep.py`) | closes are `cancelled`-from-`done` CAS (`hive/bus/routers/admin.py:214-218`, `closure_evidence.superseded_by`); `submit_strong_review` reuses the review dispatch key | none beyond the review key already present |
| continuation_sweep | `apply_continuation` (`hive/cp/continuation_sweep.py`) | the continuation spec names the parent and round | **gap:** verify the spec's `idempotency_key` is set (the doctor's `continuation_spec` builds it; confirm in the port) |
| author_gap | per-action handlers (`hive/cp/author_gap.py`) | CAS on the row (listed in the CAS grep) | audit each action in the tick-twice test |
| triage | `process_triage` (`hive/cp/triage.py`) | the doctor core's `process_triage_job` writes `triage` once per signature (`TRIAGE_SEEN_TTL_SEC`) | **gap:** the seen-TTL is process memory in the doctor core; move it to a `triage_seen (job_id, signature, at)` table in the migration so a replaced container does not re-triage |
| bus_retention | `purge_terminal_rows` (`hive/cp/bus_retention.py`) | `POST /v1/admin/jobs/purge` by explicit id list; a purged id is gone | none (a second purge of a missing id is a 404 the handler maps to a refusal) |
| upstream_monitor (new) | `submit_rework`, `mark_done` (section 7) | `last_activity_id` per PR in `upstream_prs` (`hive/cp/upstream.py:31-44`) | **gap:** store-only; add the continuation `idempotency_key = "upstream:<job>:<activity_id>"` |

Acceptance for this section: the gap column is empty, `test_tick_twice_after_store_replace` passes
with an empty store for every loop, and `hive/cp/action_coverage.py` (every emitted action has a
handler or a classified place; `tests/cp/test_cp_action_coverage_20261111.py`) stays green.

---

## 7. The upstream PR monitor as a loop

Today: a separate process on a 30-minute timer, its own bus transport (`default_submit` ->
`POST /v1/jobs`, `default_mark_done` -> `PATCH /v1/jobs/{id}`, `hive/workers/upstream_monitor.py:640-692`),
its own env (`HIVE_BUS_URL`, `HIVE_MONITOR_URN`, `GITHUB_TOKEN`), its own `cp_connection()` writes
(`poll_all` -> `apply_result` -> `upstream.update_poll` / `mark_done`, `:694-758`), and none of the
control plane's gates: no `loop_control` mode, no budget, no allow-list, no lane-B exclusion, no
decision record, no cooldown.

What changes:

1. `"upstream_monitor"` joins `KNOWN_LOOPS` (`hive/cp/loops.py`) and `DECIDERS`
   (`hive/cp/runner.py:5487`). Its decide is the already-pure pair `evaluate` + `next_action`
   (`hive/workers/upstream_monitor.py:268-418`): rows in (`upstream.all_rows`), decisions out
   (`rework:<reason>` -> action `submit_rework`; `merged` -> `mark_done`; `ping`/`wait`/`close` ->
   observations with the `action` evidence the panel shows). The GitHub GETs are the loop's "reads",
   done through an injected `ReadOnlyClient` the way `BusReads` injects the bus reads; the ETag and
   `last_activity_id` writes stay in `apply_result` and run in the decide's transaction.
2. Two handlers register in `hive/cp/live_registry.py`: `submit_rework` (the rework continuation
   through the executor's `BusClient`, with the idempotency key of 6.2) and `mark_done` (a status CAS
   `done` from the row's current status). Both are inert until
   `[control_plane.loops.upstream_monitor].live_actions` names them, and both obey lane B, cooldown,
   budget and the actor URN like every other action. `HIVE_MONITOR_URN` disappears: the actor is
   `HIVE_CP_ACTOR_URN`.
3. Cadence: the scheduler runs this loop every `cadence_s = 1800` with the module's existing jitter
   and `max_prs` cap; a 403/429 backoff is a recorded observation (`RateLimited`,
   `hive/workers/upstream_monitor.py:70`) that sets the loop's next run, not an exception.
4. `GITHUB_TOKEN` is `{ secret = ... }` in the manifest and reaches the container as an env var; it is
   GET-only by construction (`ReadOnlyClient`, "tests drive a transport that raises on anything but
   GET").
5. `deploy/upstream-monitor.service` and `.timer` are deleted in the release that ships the loop; the
   `--backfill` report remains a CLI (`python -m hive.workers.upstream_monitor --backfill`) because it
   is read-only and operator-driven.
6. Panel and API unchanged: `GET /v1/cp/upstream` (`hive/bus/routers/upstream.py:104`) reads the same
   table; `POST /v1/admin/jobs/upstream` keeps writing `upstream_prs` from the bus side.

Matrix: the new decision keys (`upstream_monitor:rework:submit_rework:automatic`,
`upstream_monitor:merged:mark_done:automatic`, `upstream_monitor:ping:wait:...`) need rows in
`hive/cp/matrix.py` `ROWS` or `scripts/gen_decision_matrix.py --check` fails the build ([RUNNER.md](RUNNER.md)
"The decision registry").

---

## 8. Worker thinning: what moves to the engine image, what stays

The worker file is 12,855 lines and 378 functions (`hive_worker_line.py`). Classified by where each
concern belongs under LOOP-ARCHITECTURE 2.1 ("workers: claim, run, report one job; host gates"):

| Concern (today in `hive_worker.py`) | Goes to | Why |
|---|---|---|
| Clone, fetch, merge-base, `git diff --quiet`, branch and ref handling, `_rescue_workspace` (`:9230-9300`), push guards (`hive/push_policy.py`) | **hive-engine** | deterministic git steps are the engine's first table row (REVIEW-ENGINE section 2) |
| `run_review_direct` and the verdict artifact write/push/remote check (`:12159-12300`), `review_direct_*` helpers | **hive-engine** | this *is* phase 1 of the engine; phase 2 moves it behind the MCP tool |
| `zoder --json loop ... --check "<self> --verify-delivery"` (`:10889-10905`), `--verify-delivery` (`__main__`), delivery/completion gates, `_driver_supports_*` probes (`:158-230`) | **hive-engine** | the zoder release is pinned in the engine image (spec R6); the delivery check becomes an engine section |
| the verify suites `_VERIFY_SUITES`, `_verify_env` PATH rules, the no-own-`-q` rule, shell suites, `suite_output_tail`, `missing_toolchain` hand-back (WORKER-VERIFY.md rules 1-8) | **hive-engine** | one suite table shared with `hive/workers/hive_verifier.py` `SUITES` and `hive/core/verification.json`; the worker never names a suite again |
| model routing: `HIVE_ZODER_LADDER` and the cost x strength ladder (`:1956-3320`), reviewer routes, MiniMax/MiMo budget gates (`hive/core/minimax_budget.py`, `hive_budget.py`), `registered_models`, roster/provider/family copies | **control plane** decides, **engine** executes the pinned route from the job row | the 2026-11-10 incident was three copies of provider names (LOOP-ARCHITECTURE section 1); the worker keeps only the host gate "can I serve this pin" through `hive-core-types` |
| codex driver (`codex exec`, `:11081-11096`, `CODEX_*`) | **hive-engine** (a second driver), or a separate `hive-engine-codex` image if the sandbox requirements differ (open question Q7) | same reasoning as zoder |
| register, heartbeat, directives (`:5408-5530`), claim loop (`:12738-12840`), `patch_job` and terminal-patch memory (`:5772`, `_forget_terminal_patches`), 404/409 re-register | **hive-worker** | the claim protocol (2.5) |
| host gates: build-busy markers and `claim_gate` (`:3641-4050`), light-job gate and `_run_light_tick`, disk gate, proactive reaper, cleanup sweep (`sweep_workspace_cleanup`, `post_job_cleanup`), accelerator facts, drain file and bus drain directive (`:5136-5163`) | **hive-worker** | they are about the host, not the job |
| `restart_after_source_update` / `HIVE_WORKER_AUTO_RESTART` | **hive-worker**, replaced by the deploy tool's drain-then-replace (5.2 step 4) | the mtime-watch exists only because the deploy is a file copy |
| container launch: build the engine's job JSON from the claimed row, bind the workspace and the HMAC key file, run with `JOB_TIMEOUT`, collect `envelope.json`, kill on timeout | **hive-worker** (new) | the one thing a thin poller adds |
| result relay: PATCH the envelope and (until phase 3) the flat result fields the bus reads | **hive-worker** | the worker never interprets the envelope |

Size target (**inference**): the worker drops under 2,000 lines; the engine inherits about 6,000 of
the remaining 10,800 and the rest (routing, roster copies, budget ladders) is deleted in favour of
the control plane's routes ledger and `hive-core-types`. The reference copy `deploy/hive_worker.py`
and the rollout copy become one package built once, ending the two-lines drift class
(WORKER-VERIFY.md "The two lines").

---

## 9. Phased execution plan

Order (operator): stabilise and fix (in progress), the doctor ports (in progress), then this plan.
Each phase ends with tests green on the serve line, a structured non-author review, and a MNEMOS
record. Nothing below starts a live cutover; phase 7 is the only one that changes production.

| Phase | Deliverables | Acceptance | Risks |
|---|---|---|---|
| **0. Prerequisites (in progress, not this plan)** | doctor ports landed; no `hive.workers.doctor` import under `hive/cp`; `hive-core-types` with the roster/family characterisation tests (LOOP-ARCHITECTURE step 1) | `grep` shows zero doctor imports in `hive/cp`; worker heartbeats carry a library version | the ports keep moving the ground under 6.2; re-run the inventory before phase 3 |
| **1. Inventory and baseline manifest** | `gitops/manifests/fleet.toml` generated from the live bus host and worker hosts covering every row of 1.3 and 4.2 (all ~40 drop-ins, `loop_control`, `merge_lanes`, `routes.burned_until`, per-host worker conf); the mapping test that every `*_ENV` constant and literal `os.environ` name under `hive/` appears in the manifest schema or in a documented drop list | `fleet deploy plan` prints the diff between the baseline and live as the known drift list; the untracked drop-ins are all in git | hand changes during the inventory window; freeze them (operator notice) for one day |
| **2. Migrations and the Postgres store, in tests** | `hive.cp.migrate`, migrations/cp/0001_baseline.sql (+ trigger function, `seq` column), `cp_schema_version`, `HIVE_CP_STORE=postgres` branch in `cp_connection()`, the `dual` wrapper, the compare script; the whole `tests/cp` suite runs against a throwaway Postgres in CI in addition to SQLite | `tests/cp` green on both backends; schema-from-migrations equals schema-from-DDL; `dual` write-failure counter zero over the suite | the translator's regex SQL rewriting meets a control-plane statement it cannot translate (`PRAGMA`, `rowid`, `strftime`) -- the test run finds every one before production |
| **3. Idempotency harness** | the tick-twice tests of 6.1 for all 14 loops; the gap fixes of 6.2 (idempotency keys on every job-creating action, `triage_seen`, `failed_hosts` on reoffer); the replay-over-log script | the gap column of 6.2 is empty; `test_tick_twice_after_store_replace` passes with an empty store | an action whose bus-side key cannot be made unique (a legitimate second review round) -- make the round part of the key |
| **4. Scheduler, upstream loop, health port** | `hive.cp.scheduler` (per-loop task, cadence, `wait_for` deadline), `upstream_monitor` as the 14th loop (section 7), the runner health port, manifest-rendered env for the runner (`live_actions`, knobs); the old timer units deleted | replay equivalence holds across the scheduler change (LOOP-ARCHITECTURE 3.3); placement cadence under a full sweep within 2x target; `/v1/cp/loops` shows 14 fresh heartbeats | a loop that held the tick's single transaction now runs beside others -- one connection per loop task and no cross-loop read-your-writes assumption; the tests of phase 3 catch a dependency |
| **5. Images, wheel and the thin worker** | the four `Containerfile`s and the build pipeline on the build host; the worker wheel + thin poller; the engine image **from the `hv/review-engine-*` line** with the contract of 2.3 (integration, not duplication: the engine agent owns the envelope and signer, this plan owns the worker launch and the bus validation flag); `deploy/compose/hive.yaml`; quadlets | an end-to-end job (submit -> claim -> engine -> signed envelope -> bus `done`) passes in compose; `hive-engine selftest` green; images reproducible (same commit -> same wheel hash) | the engine line and this plan drift on field names (Q4); fix by a shared schema file in `hive-core-types` consumed by both |
| **6. Deploy tool integration and drift** | fleet-ops `fleet deploy plan/apply/rollback` for the Hive components with the gates of 5.2, the ledger of 5.4, the drift check of R4 reading images, env hashes, `loop_control` and `merge_lanes` | apply twice on the scratch environment: second plan empty; a forced bad `/health` rolls back automatically; a hand `PUT /v1/cp/loops` shows as DRIFT within one cycle | gate thresholds too tight for the real bus (the 60 s traceback window) -- measure on scratch first |
| **7. Scratch dry run, then cutover** | the checklist of 9.6 | the production bus host runs the four images from the manifest; `fleet deploy plan fleet` empty; worker hosts report digests; bundle merges and the per-host file copy are retired | listed in 9.6 |

### 9.6 Scratch-environment dry run and cutover checklist

Dry run (on the build host or a scratch VM, never the bus host):

1. Bring up `deploy/compose/hive.yaml` from the manifest's digests with an empty Postgres.
2. Restore the production jobs backup and the `cp.db` copy; run the migration (`0001_baseline`),
   the one-shot copy of 3.4 step 5, the compare script: zero differences.
3. Run the runner for one hour in `dry_run` for every loop against a bus fed the restored jobs;
   compare its `decision_log` effects to production's for the same window (replay script): report
   every difference and explain each.
4. Flip the scratch loops to the production manifest's modes with a fake `bus_port`; the tick-twice
   test against the restored data passes.
5. Run `fleet deploy apply scratch` twice; the second plan is empty. Break `/health` on purpose; the
   rollback runs and the ledger shows `rolled_back`.
6. Record the dry run (ledger export, compare output, replay report) in MNEMOS and the fleet-ops
   commit that pins the manifest.

Cutover (production bus host; one operator-approved window; the standing rules apply):

1. **Lane B notice** on Hive topic `orchestrator.coordination` with the window, the expected bus
   restarts (one per instance), and the rollback plan; wait for the acknowledgement or the agreed
   silence period.
2. Freeze hand changes: the freeze is procedural -- no `sqlite3`, no drop-in edits, no
   `PUT /v1/cp/loops` during the window; the drift check will flag any.
3. Back up: `pg_dump` of the jobs database, copy of `cp.db` (with WAL checkpointed), the current
   `/etc/systemd/system/*.d` trees and env files, the rollback ledger row `started`.
4. Set every loop to `dry_run` through the manifest (one apply of the loop desired state only) so no
   live action straddles the store move; confirm `/v1/cp/loops`.
5. Store: `dual` for 48 h (step 3.4-3), compare, one-shot copy with the runner stopped, `postgres`,
   compare again. This step can run days before the image cutover; it is reversible by `mode = file`.
6. Images: apply in the order of 5.2 (migrations already at target; bus read workers, primary;
   runner; workers host by host with drain; canary job).
7. Restore the loop modes from the manifest; watch one full hour: heartbeats fresh, `live_executed`
   counts nonzero where expected, zero tracebacks, the budget windows behaving, the merge train's
   first `merge` a real fast-forward.
8. Rollback ready throughout: `fleet deploy rollback fleet --to <previous manifest commit>` restores
   the bundle checkout units, drop-ins and env files from the ledger copies and sets `store.cp_mode
   = file` (the file is at most one restart stale). Rollback of the schema is never automatic after
   step 6; it is the `down` of the one migration, run by a person.
9. Lane B told again on completion or rollback; MNEMOS record; the retired mechanisms (bundle merge,
   `hive-worker-deploy.timer`, hand drop-ins) are removed from the hosts in the following apply,
   not in the window.

---

## 10. Open questions for the operator

1. **Postgres placement.** The jobs tables are already on Postgres on the bus host. Do the control-plane
   tables go in the same database as a schema `hive_cp` (one backup, one DSN, cross-table joins
   possible later) or in a separate database (independent retention and vacuum)? The plan assumes
   the same cluster, separate schema.
    **Default taken (S1, 2026-11-12):** same cluster, separate schema `hive_cp` (one backup, one DSN). Confirm before S4.
2. **Store cutover timing.** `dual` for 48 h before the image cutover (recommended, reversible), or
   one window for both? The 48 h dual period doubles every control-plane write and must be watched.
    **Default taken:** `dual` for 48 h before any image cutover; reversible by `mode = file`.
3. **Who deploys.** The spec puts plan/apply/rollback in fleet-ops. Does the deployer loop get the
   `DeployPort` that calls that tool (section 5.4), or does the loop stay `needs_approval` with a
   person running the tool for the first releases? DEPLOYER-DESIGN's five questions are still open.
    **Default taken:** the deployer loop stays `needs_approval`; a person runs plan/apply for the first releases.
4. **Engine envelope vs today's result fields.** Does the bus reader (`hive/review_record.py`) learn
   `result.envelope.sections.verdict`, or does the engine also emit the flat fields
   (`review_evidence`, `remote_ref`, `remote_sha`, `remote_verified`, `base_sha`, `files_changed`)
   during phase 2? The plan assumes both until phase 3 enforces signatures.
    **Default taken:** the engine emits both the envelope and the flat fields until signatures are enforced.
5. **Dry run before enforcing signatures.** How long does "unsigned accepted, counted" run before
   "unsigned is not an approval" (REVIEW-ENGINE phase 2 -> 3)? Proposal: one week of zero invalid
   signatures on the scratch and production counters.
    **Default taken:** one week of zero invalid signatures on both the scratch and the production counters.
6. **The 13th loop's scope.** `bus_retention` plans purges of bus job rows; should the control-plane
   retention (3.2: ledgers at 90 days, `decision_log` at 48 h) be this loop's job too, or a migration-time
   policy the store enforces (partitions)? The plan assumes the loop.
    **Default taken (more conservative than the plan's assumption):** `bus_retention` keeps purging bus job rows only; the control-plane tables keep the runner's own store housekeeping until the Postgres schema owns retention (S4).
7. **Codex in the engine.** One `hive-engine` image with two drivers (zoder and codex) or a separate
   `hive-engine-codex` image with its own sandbox policy (the confined-worker rule)? The codex OAuth
   token's single home is a constraint either way.
    **Default taken:** no codex driver in `hive-engine`; a separate image only on explicit operator authorization.
8. **Runner health port.** Is a local health endpoint on the control-plane container acceptable
   (5015, loopback or fleet LAN), or must the deploy tool read runner health only through the bus
   (`/v1/cp/loops`)? The plan prefers the port so a bus outage does not blind the gate.
    **Default taken:** loopback only (127.0.0.1:5015) when the port lands; the deploy gate also reads `/v1/cp/loops`.
9. **Manifest authority over `loop_control`.** When the manifest says `live` and a person set
   `dry_run` by `PUT /v1/cp/loops` in an incident, the drift check reports it; should `apply`
   ever flip it back automatically (the manifest wins), or always stop and ask (the person wins
   until the manifest is edited)? The plan assumes the person wins and the drift line stays red.
    **Default taken:** the person wins; `apply` never flips a hand-set mode and the drift line stays red.
10. **Worker hosts without a container runtime.** The thin worker runs the engine as a container;
    hosts that cannot (the Fedora arm64 build host runs its own containers; the arm single-board
    hosts are control-plane only) need either the wheel-only engine or exclusion from job kinds that
    need the engine. Which hosts are container-capable today is a fleet inventory question.
    **Answered (operator 2026-11-12):** "All hosts can run containers": every fleet host runs the engine as a
    container; no host is excluded from engine-needing job kinds and no wheel-only engine is built.
11. **Secrets rendering host.** The renderer resolves key-master names into 0600 files on each target;
    does it run on the orchestration host (which holds the key master) and push, or on a fleet host
    with a read-only key-master replica? The spec's R7 "rendered from key-master names by the deploy
    tool" does not say.
    **Answered (operator 2026-11-12):** every fleet host may render secrets ("all hosts can run containers and
    secrets"): the renderer runs on each target and writes its own 0600 files from key-master names, so no host
    is a push-only secrets hub. The key master's single home and its read path stay a fleet-ops concern.
12. **Retention of `decision_keys` and `lifecycle`.** Both are never pruned by design (one row per
    key seen, one per job seen); on Postgres they grow forever (small today). Accept, or archive
    `lifecycle` rows closed for more than a year?
    **Default taken:** accept the growth; revisit when either table passes 1 GB.
13. **GitLab in the merge train.** The architecture names GitLab as the merge target with the mirror
    host as a mirror ([ARCHITECTURE.md](ARCHITECTURE.md) "Merge train"); the live port is the mirror
    host's `update-ref`. Does the product release ship the GitLab forge port, or is that a later
    release? It changes the `merge_port` manifest section.
    **Default taken:** a later release; the mirror's `update-ref` CAS stays the merge port.
14. **Replayable sweeps (new, S1).** The tick logs the LIFECYCLE row beside each entry; the six sweeps decide on
    the bus listings they read, so their candidates are not in the decision log and
    `scripts/cp_replay_log.py` reports their ticks `not_replayable`. Logging the bus rows makes them replayable
    and grows the log (bus rows carry results; the log once reached 18.7 GB).
    **Answered (operator 2026-11-12, "go with sweep best practice"), done in S3:** every read a decide makes through
    its seams is journaled with the tick (record/replay at the input boundary), canonical, hashed and content
    addressed, with a per-read and a per-tick cap and the decision log's own retention; the replay plays it back.
    Measured growth and the method: section 11, S3. **S3b (2026-11-12):** measured on production, every sweep and
    disposition tick was still `not_replayable` (the 17 600-row lifecycle listing, ~70 MB canonical, was over the
    whole-read cap) and the per-row `v2_rules` reads made 1 890 of the 2 160 index rows a tick; both fixed, the
    disposition walk's other reads and the deployer journaled too. Section 11, S3b.
15. **The deployer's restart path (new, S1).** `verify_deploy.decide_restarts` reads `result.restart` from the
    rows it is given, and the tick gives the deployer lifecycle rows, which carry no `result`: a restart request
    on a job row never becomes a `restart_service` decision. Separately, when the deploy facts are incomplete
    (or the tip has no new commits, or the ancestor check fails) the decider's restarts are returned together
    with a skip reason, and the tick drops every entry of a decider that returns a reason. Fixing either turns
    a privileged path on that has never run. **Answered (operator 2026-11-12, "fix deployed"), fixed in S3:** both
    defects fixed with failing tests first; the restart still needs every switch of section 6.2 and they all
    default off in code (nothing is enabled anywhere). Section 11, S3. **S3b:** a deployer tick now replays
    offline from its journaled deploy facts, ancestry check, bus rows and configuration, against fake executors.
16. **Postgres 17 (new, S2).** Rename the bus's `json_value()`/`json_query()` compatibility functions (and the SQL
    that calls them) before any Postgres upgrade, or pin 16 in the manifest? **Answered (operator 2026-11-12,
    "investigate Postgres issue"), fixed at the root in S3:** the functions are renamed and the schema runs on 16
    and 17; the scratch environment still defaults to 16 (the bus host's) and runs on 17 with `--pg 17`.
    Section 11, S3. **S3b:** the migration is NOT run on production (the bus host is on 16 and the old names stay
    for a rollback to the prior code); the runbook for the day of an upgrade is in section 11, S3b.

---

## 11. Execution record

### S1 (2026-11-12): the tick-twice harness and the replay script

Branch `hv/product-s1-tick-twice-20261112` on the integrate tip `ab22cb00`; no production cutover, nothing deployed.

| Deliverable | Where | What it proves |
|---|---|---|
| tick-twice kit | `tests/cp/tick_twice_kit.py` | an in-memory bus (rows, listings, by-id reads; each write endpoint modelled: applies the write, refuses what the real bus refuses, idempotency-key dedup, review-exists), the live port, and the same world over HTTP so the doctor core's own writes are seen |
| per-loop cases, all 13 loops | `tests/cp/test_tick_twice_20261112.py` | per loop, a fixture that takes a real live action through the real `tick_async`; tick 2 (same `now`, same answers): zero bus writes, no new live execution, every new decision row an observation or a stateful refusal; tick 3 (2 h later, past the 1800 s cooldown and the 3600 s dedup window, inside the 4 h review timeout) against the bus that shows tick 1's writes: zero new effects; a copied store: zero writes; an EMPTY store against the post-tick bus: no recurring effect (`STORE_ONLY` is empty) |
| offline replay | `scripts/cp_replay_log.py`, `tests/cp/test_cp_replay_log_20261112.py` | read-only (source opened `mode=ro`, scratch copy, no network, no model): replays logged ticks through `runner.decider_kwargs` (the one argument table the tick now uses too) and exits 3 on a changed action |

What 6.2's gap column says, re-measured on the tip (the plan was written on `a7d14004`): `fix_round`
(`cp-fix-round:<job>:<head>:r<N>`), `redo_same_branch` (`redo_key`), `submit_verification`
(`verify:<job>:<head12>`), the sanitized dead-letter resubmit, the follow-up, the refresh and the merged-tree
verification all carry an idempotency key already; `reoffer`, `resubmit_dead_letter` and the orphan resubmit are
requeues the bus refuses for a row that is no longer claimed / dead-letter / failed (tick 3 proves it on the
fixtures). The tick-twice and empty-store tests pass for every loop, so no store-only action was found on these
fixtures. The doctor core's durable store (`doctor.STATE`) is store state too: the empty-store test replaces it.

Harness limits, stated: the triage, continuation and author-gap cases stub the doctor core at its seam (the
cascade, `continue_one`, the gap Runner), keyed with the core's own idempotency keys; the closure case runs the
real core. The `deploy` action itself is not exercised (it needs the bus host and an approval by design).

Defects found:

1. **Fixed (failing test first):** the verifier read build hosts only when an earlier loop had fetched the host
   roster; with the placer and the pool manager off (or one task per loop) every head waited `no_build_hosts`.
   `tests/cp/test_verifier_reads_hosts_20261112.py`.
2. **Pinned, not fixed (question 15):** the deployer's restart requests never reach its decide in a tick.
3. **Pinned in the script, not fixed (question 14):** sweep ticks are not replayable from the decision log.
4. Harness finding about the clock: a live handler stamps its writes with the wall clock while the decide reads
   them against the tick's `now`; a fixture clock far from the wall reads every fresh write as ancient. The kit
   runs at the wall clock. In production the two are the same clock, so this is a test-design fact, not a defect.

Doctor-port branches (`hv/ltd-cp-doctor-core-move6/7-20261112`): move7 contains move6 and merges cleanly onto
the integrate tip; it relocates the doctor's shared core collaborators into `hive/core/doctor_core.py` (the
phase-0 "no `hive.workers.doctor` import under `hive/cp`" step). It does not re-port any landed doctor row: of
its 60 functions only four share a name with an existing `hive/` function, and the one with behaviour
(`dlq_protected`) is a thin wrapper over `hive.cp.dlq_sweep.protected`. Not a duplicate; not merged by this stage.

### S2 (2026-11-12): the wheel, the four images, the engine selftest, the scratch environment

Branch `hv/product-s2-images-20261112` (on S1); built and smoked on the build host with rootless podman; nothing
pushed to a registry, nothing deployed.

| Deliverable | Where | Result |
|---|---|---|
| the wheel | `pyproject.toml` | `hive.engine` and `hive.mcp` were not packaged, none of the tables `hive.core` reads next to its modules were package data, and the bus imports two root modules (`queue_logic`, `retry_policy`) the wheel did not carry; all fixed, each pinned by a test. Built once per run inside the digest-pinned base image with `SOURCE_DATE_EPOCH` = the commit time: two builds of one commit give the same sha256 (`build.sh --check-reproducible`) |
| four Containerfiles | `deploy/images/{hive-bus,hive-control-plane,hive-engine,hive-worker}.Containerfile` | all build; every image runs as uid 1000. The engine's existing Containerfile moved here (one file; `hive/engine/container.py` points at it; the image is now `localhost/hive-engine`) and installs the wheel `--no-deps` (the engine is stdlib only). Bus and control plane install the wheel plus `asyncpg` under `deploy/images/constraints.txt` (the runtime dependency pins, `build.sh --lock`) |
| the worker image | `deploy/images/hive-worker.Containerfile` | packages the ROLLOUT line at an exact commit (recorded in provenance; the module list is read from that commit's `deploy/hive-worker-deploy.sh`), because the running worker is not in this tree and `deploy/hive_worker.py` here imports rollout-only modules. It replaces the file copy, not the worker; the wheel joins it with the thin poller (section 8) |
| repo-relative files | `deploy/images/repo-data.txt` | the package reads `docs/doctor_v2_rules.toml`, `data/repos.json`, `data/repos_overlay.json` and three more by a path relative to the directory containing it: in an image that is site-packages, so the first image ran with the v2 rules disabled ("doctor v2 rules not loaded") and no repo catalog. The bus and control-plane images now place them where the package looks; `build.sh` checks it in each image and a test fails on a lookup the list lacks. Moving them into the package is the later, reviewed fix |
| build | `deploy/images/build.sh` | committed state only (`git archive`), the base image by digest, one wheel, four images, then the build-time smokes: the engine selftest, the worker importing every module, the bus importing its app, the runner's CLI, the repo-relative files; any failure removes every image the run built. `provenance.json`: commit, base digest, wheel sha256, worker commit, image ids |
| engine selftest | `python3 -m hive.engine selftest` (`hive/engine/selftest.py`) | signs a fixture envelope with an in-memory key, validates it, refuses three tampers (a changed section, another key, another head), git present, the verification table readable; `zoder` reported, not required (the reviewer runs outside the container) |
| scratch environment | `deploy/compose/hive.yaml`, `deploy/compose/scratch-smoke.sh` | a throwaway Postgres, the bus primary, the control plane and the engine selftest, host network, scratch ports on 127.0.0.1, a random per-run password. The smoke: `/health` 200 `healthy`, `/v1/stats/costs` 200, one runner tick with every loop `off` (13 heartbeats, every mode `off`), the selftest `ok`; then `down -v` and the venv removed |

Defects and facts found by S2:

1. **The bus does not start on Postgres 17** (`PostgresSyntaxError: syntax error at or near "("` in `init`): it
   creates a `json_value()` function for the shared SQL, and 17 made `JSON_VALUE` reserved syntax. The scratch
   database is 16 like the bus host's; a Postgres upgrade needs that function renamed first (question 16).
2. The bus reports `version 0.1.0` on `/health` (`hive/bus/app.py`) while the package is `0.2.0`; `GET /v1/version`
   with the image digest (2.5) replaces both.
3. Rootless podman on the build host has no pasta/slirp4netns, so every build and the scratch run use the host
   network; scratch ports are checked free first.
4. `podman compose` has no provider on the build host; the smoke installs `podman-compose` into a venv under
   its work directory and removes it.

### S3 (2026-11-12): the deployer's restart path, replayable sweeps, Postgres 17

Branch `hv/product-q14-q16-20261112` on the integrate tip `5642d34c`; operator answers of 2026-11-12 to questions
10, 11, 14, 15 and 16. Nothing deployed, no service restarted, no switch enabled anywhere.

**Question 15, the deployer (fixed, failing tests first).** Two root causes, both in `hive/cp/runner.py`:

1. `_tick_deciders._deployer` handed `verify_deploy.decide_deployer` the tick's LIFECYCLE rows, and
   `decide_restarts` reads `result.restart` / `result.triage.restart` / `result.doctor_next`, which only a bus
   job row carries. The deployer now decides restarts over the tick's bus rows (`decide_deployer(...,
   restart_rows=bus.rows)`, handed by `decider_kwargs` through the `reads_bus_rows` marker); a failed `/v1/jobs`
   read means no request and no restart.
2. `tick_async` skipped every loop whose decider returned a reason (`if reason: ... continue`), and
   `decide_deployer` returns its restarts together with a reason whenever the deploy half has nothing to propose
   (incomplete facts, a tip with nothing new, a failed ancestor check). The deployer is now the one
   `PARTIAL_REASON_LOOPS` loop: its entries go through and the reason is reported as `partial_reason`. Every other
   loop keeps "a reason skips the loop"; the only other decider that returns entries beside a reason is the
   verifier, and its behaviour is unchanged.

The privileged action stays behind every switch, all off by default in code: the loop `live` with an actor URN,
`HIVE_CP_LIVE_ACTIONS_DEPLOYER` naming `restart_service`, the exact `host:unit` in `HIVE_CP_RESTART_ALLOWED_UNITS`,
`HIVE_CP_RESTART_PORT=ssh`, and a fresh, single-use `operator:` approval (`test_the_restart_is_off_by_default`
runs a live tick with an approval and a request on the bus and the defaults: nothing runs). The S1 strict xfail is
a plain test now. `tests/cp/test_deployer_tick_20261112.py` exercises the `deploy` action itself through the real
`deployer.run_deployer` executor over a fake checkout: tick 1 deploys; a repeated tick, a tick on stale facts, a
second approval past the cooldown (the handler's HEAD CAS answers `deployed_head_changed`) and an empty store
deploy nothing; a restart runs once over three ticks and is refused on an empty store.

**Question 14, replayable sweeps (best practice: record/replay at the input boundary).** `hive/cp/decision_inputs.py`
journals every read a decide makes through its seams, in order, with the tick: the tick's `get` (the sweeps'
listings), the doctor core's `_http` GETs while the decide runs, closure's `git_proof`, the `v2_rules` stage's
prior signatures and durable resubmit count, and, for the six sweeps and the disposition walk, the whole
candidate row set (a sweep reads rows that are not its own entries: closure's children and branch owners).
Each read is canonical JSON (compact, key order as read; the decide itself gets the answer untouched), hashed
(sha256) and stored content addressed: an answer is a
zlib blob keyed by its hash, and a listing is a manifest of per-row blobs, so a row that did not change between
ticks is stored once. Bounds: a read over `HIVE_CP_DECISION_LOG_INPUT_MAX_BYTES` (16 MiB canonical) or past the
per-tick new-blob budget `HIVE_CP_DECISION_LOG_INPUT_TICK_BYTES` (4 MiB compressed) keeps its hash only, and that
tick is reported `not_replayable` with the reason (the next tick reuses the blobs already stored, so a cold store
converges); retention is the decision log's own: `decision_log.prune` drops a tick's input rows with the tick
(same cutoff, whole ticks, batched) and a blob once no kept tick references it. The `bus_retention` loop keeps
purging bus rows only (question 6's default); the decision log's retention stays the runner's per-tick prune.
`HIVE_CP_DECISION_LOG_INPUTS=0` turns the recording off. The inputs are written under a nested savepoint, so a
failure to store them loses the inputs, never the entries.

`scripts/cp_replay_log.py` plays the reads back (offline: the network is refused in-process), checks every
reconstructed answer against its logged hash, and reports `from_inputs` and `missing_inputs` (a read the replayed
decide made that the tick did not; a doctor read answers "no answer", a seam read raises, so the decide takes its
failed-read path). A tick with a missing input exits 3 like a changed action, whatever its entries say: a decide's
own fail-safe can absorb the refusal (the `v2_rules` stage parks on any error). `tests/cp/test_sweep_replay_20261112.py`: each of the six
sweeps' tick-twice fixtures replays to the same effects with no bus call and exits 3 on a changed action; a tick
without inputs, a hash-only read and a tampered hash are each `not_replayable`; the `v2_rules` stage replays its
logged resubmit count against a store that says otherwise (and, with the recording off, the same tick is only
`store_dependent`). Store state the decide reads (the store's own executed set, the doctor's durable store) is
still the replay's copy, and its differences stay classified `store_dependent`, as before.

Growth, measured with a real tick (the six sweeps and the disposition walk in dry run, every other loop off, the
real doctor core over the harness bus) on a 1000-row world re-keyed from the captured live rows in
`tests/cp/fixtures/failed_backlog_20261111.json` and `tests/fixtures/author_gap_live_20261102.json`:

| tick | canonical bytes read | inputs added (new blobs + read index rows) | decision log entries + rows | store file growth, inputs on / off | tick time, on / off |
|---|---|---|---|---|---|
| cold store | 19.4 MB | 2.76 MB (2.51 MB blobs, 1 962 of them) | 3.58 MB | 11.0 MB / 7.3 MB | 23.4 s / 22.1 s |
| steady (same bus) | 19.4 MB | 0.26 MB (index rows only, no new blob) | 3.58 MB | 5.23 MB / 4.92 MB | 23.9 s / 22.4 s |
| 5% of rows changed | 19.4 MB | 0.38 MB (56 new blobs, 0.12 MB) | 3.55 MB | 5.34 MB / 4.86 MB | 23.5 s / 22.6 s |

So in steady operation the inputs cost about 0.3 MB a tick, against the decision log's own ~4.9 MB, and about 5%
of tick time; the 1 011 read index rows a tick are mostly the continuation core's per-parent child reads (960 over
three ticks). The log's existing 250 k-row cap and 48 h age bound the window, and the inputs leave with their ticks.

**Question 16, Postgres 17 (root cause and fix).** Reproduced on `postgres:16.15` and `postgres:17.11` (rootless
podman, host network, no pasta/slirp): the bus's `init` fails on 17 with `asyncpg.exceptions.PostgresSyntaxError:
syntax error at or near "("`, SQLSTATE 42601, position 38, on `CREATE OR REPLACE FUNCTION json_value(doc text, path
text)` (`hive/persistence/postgres.py`, `PG_COMPAT_FUNCTIONS`). Postgres 17 added the SQL/JSON functions
`JSON_VALUE`, `JSON_QUERY`, `JSON_EXISTS`, `JSON_TABLE` as keywords (category C in `pg_get_keywords()`), so an
unquoted `json_value(` is grammar, not a function name: the `CREATE FUNCTION` cannot parse, and on 17 an unquoted
call would reach the native construct, which raises on a malformed document (`invalid input syntax for type
json`) where the compatibility function answers NULL. Every place the names appear: the two compatibility
functions (postgres only); the shared SQL in `hive/persistence/sqlite.py` and `hive/cp/job_summary.py`, which
calls `JSON_VALUE(` / `JSON_QUERY(` (sqlite registers UDFs of those names, Oracle runs them natively, MySQL and
DB2 translate their own); no migration file named them. Fix: the functions are `hive_json_value` /
`hive_json_query`, and the postgres connection rewrites the shared SQL's unquoted calls on every statement path
(`_run`, `executemany`, `executescript`; string literals and quoted identifiers untouched,
`postgres.rename_json_functions`). The old names are no longer created; on an existing database they are left for
a bus process still on the old code during a rolling restart, and `migrations/2026-11-12-pg17-json-functions.sql`
(idempotent, the old names quoted so it parses on 17) creates the new ones and drops the old once every process
runs this code. Harmless if left: a 16 database with both sets dumped and restored into 17 restores with zero
errors (`pg_dump` writes the schema-qualified name), and an unquoted call on 17 never resolves to it.

Verified on both servers: `init` twice; the persistence contract suite with `POSTGRES_DSN` set (on the unfixed tip:
95 passed on 16, 80 passed and 15 errors on 17; fixed: 104 passed on each, the 9 new rename tests included); the
upgrade path (a database made by the old bus on 16, the new `init`, dumped and restored into 17, the new `init`
on 17, the migration twice on each, the new `init` again); and the scratch smoke (`--pg 16` and `--pg 17`).

**`/health` version.** The bus reported `0.1.0` (`hive/bus/app.py`, `hive/bus/routers/system.py`) while the package
is `0.2.0`; `hive.__version__` is now the one source, pinned equal to `pyproject.toml` by a test.

How to verify: `pytest tests/cp/test_deployer_tick_20261112.py tests/cp/test_sweep_replay_20261112.py
tests/cp/test_tick_twice_20261112.py tests/test_pg17_json_functions_20261112.py tests/test_bus_version_20261112.py`;
`POSTGRES_DSN=postgresql://...@127.0.0.1:<port>/<db> pytest tests/persistence_contract` against a throwaway 16 and
17; `deploy/images/build.sh` then `deploy/compose/scratch-smoke.sh --tag <tag> --work <dir> --pg 17`;
`scripts/cp_replay_log.py --db <copy of cp.db> --work <dir>` on a store the new runner wrote.

### S3b (2026-11-12): the limits S3 left, fixed; production measured

Branch `hv/s3b-replay-20261112` on the integrate tip after S3 (`776a8411`, deployed to the bus host at 19:42Z as
`dep-0440`). Operator order: fix the S3 limits for questions 14 to 16 directly. Nothing deployed, no service
restarted, no setting or schema changed on production; the production numbers below were read read-only.

**1. The deployer replays (question 15).** A deployer tick now journals what it reads besides its rows: the deploy
facts (`deploy.facts`: the timer's integrate tip, deployed head and ancestry flag), every ancestry check
(`git.ancestor`, keyed by its two shas, only when the tick wired one), the bus rows its restart requests are read
from (`tick.bus_rows`, or the failed read) and its configuration (`env`, below). `scripts/cp_replay_log.py` wires
the deployer with those reads played back and compares its entry set EXACTLY (a deploy or restart on one side only
is `changed`, never `store_dependent`: the store sets only an entry's tier). The replay never executes: the restart
port, the deploy runtime and `subprocess` are refusing fakes (`no_execution`), and a replayed decide that reaches
one exits 3 even when its entries match. A deployer tick logged before S3b is `not_replayable` with that reason.
Tests (`tests/cp/test_replay_deployer_disposition_20261112.py`): a recorded deploy tick replays to the same
decisions with neither the facts file nor the allow-list on the replay host; changed deploy facts, changed restart
rows, a flipped ancestry answer and a changed deployer action each exit 3; a live restart tick (approval,
allow-list, kit port) replays without calling any port.

**2. The disposition walk's non-v2 stages replay exactly (question 14).** Every read in those stages was found and
journaled: the bus JOB rows (`tick.bus_rows`: the orphan classifier and the report and review timers read
`result`, which lifecycle rows do not carry; the replay used to rebuild an empty bus from lifecycle rows), the
agent listing (`bus.agents`: the live worker kinds), the lane table (`store.merge_lanes`, the store's rows as
JSON), the merge port's merged and content-landed facts (`port.superseded`: the port and this process's TTL
caches, which a replay process does not have), the relabel proofs (`port.branch_proof`, keyed by repo, branch,
base ref and sha), the class-remedy and operator-answer entries the tick joins (`tick.remedy_entries`), and the
configuration. The replay also runs the step the tick runs on every loop's entries before logging them
(`transient_and_remedies`), and a question the log lacks is the decision logic's (its intake drops a question
whose earlier decision stands) and counts as `rewritten`. Configuration: every `HIVE_*`/`DLQ_*` name a decide reads
through `os.environ` while it runs is recorded with its value (one record a tick); a name that looks like a
credential (`TOKEN`, `SECRET`, `PASS`, `KEY`, `CRED`, `AUTH`, `COOKIE`, `DSN`, `URL`) never is; the replay runs
with the tick's values and every other such name unset. Wall clock and random: an instrumented test runs the walk
over the 64-row failed-backlog fixture with `time`, `random` and `uuid` watched; no stage reads any of them
outside a journaled read (the doctor's durable resubmit counter applies its 30-day TTL against the wall clock
inside the journaled `v2.resubmits` read; its answer is in the log). Test: a full tick over that fixture (orphan
closes and resubmits, review-TTL closes, a port-proven supersede, an unpushed-head redo, supervisor questions)
logged with a port, the port switch on, a lane and agents, replays with no port, the switch off, another orphan
cap, cold caches and the lane gone from the store: same decisions, zero `store_dependent` rows, no missing input.

**3. The final merge after the approval (`534ad448..776a8411`).** Reviewed with zoder (`-m
muse-spark-1.3-contributor`): **approve**, six chunks, no finding (the net diff is the Wonder/Ember reviewer
routes merge: model families, registry prices, roster, the strength floor, its tests).

**4. Production, measured read-only (bus host, 2026-11-12 19:42Z-20:28Z).**

| measure | value |
|---|---|
| ticks with recording | 10 by 20:28Z (19:42Z's read of `/v1/jobs` failed during the deploy); one runner tick every ~4.4 min |
| index rows a tick | 2 163 (of which `v2.prior_actions` + `v2.resubmits`: 1 890, about 945 each) |
| canonical bytes read a tick | ~485 MB (six loops x the lifecycle listing, 69.8 MB each, plus the doctor GETs) |
| largest reads | `tick.rows` 69.8 MB (17 611 lifecycle rows), `/v1/jobs?status=needs-review&limit=1000` 2.07 MB |
| new blobs a tick | 88, 0.11 MB compressed |
| on-disk growth of the input tables | 0.84 MB a tick (13.9 MB for nine ticks: rows 5.6, blobs 7.0, indexes 1.3) |
| tick time, start to log line | 194.5 s before (15 ticks 18:38-19:38Z), 209.8 s after (9 ticks 19:46-20:21Z): +7.9% |
| replayable ticks | NONE of the sweeps or the disposition walk: every `tick.rows` read was over the 16 MiB whole-read cap and kept its hash only |
| retention | the decision log's 250 000-row cap binds, not its 48 h age: the log holds ~43 minutes (ten ticks). The prune took the 19:42Z tick's inputs and blobs with its rows (oldest input = oldest log row = 19:46:10Z; no input row without its tick) |
| lifecycle churn | ~880-1 120 of 17 600 rows change a tick (sampled each minute for ten minutes: two ticks, none reverting), almost all in `branch_head`; rows average 3.7 kB canonical, 1.26 kB compressed |

Against the S3 fixture (+0.31 MB a tick, +5% tick time) growth was 2.7x, past the 2x line; tick time inside it.
The fixture had 1 000 rows; production has 17 600 with ~1 000 changing a tick. Reductions, each with a test:

* the per-row `v2_rules` reads are one record per source per tick (`GROUPED_SOURCES`): 1 890 index rows a tick
  become 2 (the S3 format still plays back);
* the whole-read cap now bounds each stored blob (one answer, one ROW), not a listing's total, so the lifecycle
  listing is stored and the ticks replay; a listing past 64 rows keeps its row hashes in a tree of
  content-defined chunks (about 8 hashes a chunk), so a few changed or inserted rows rewrite a few small chunks;
* a changed row is stored as a PATCH (the keys that changed) against its last full version when that is at most
  half its size (the base is linked in `decision_log_blob_bases` and kept while a tick references the patch);
* blob writes are batched (one SELECT and one refresh per 400 hashes, and the loops of one tick share what an
  earlier loop stored), the tick's rows are serialised once per loop (no JSON deep copy), and a blob's `at` is
  refreshed at most every 30 min (`BLOB_REFRESH_S`; blobs go that long after their last tick), so an unchanged
  row is no longer rewritten every tick;
* the inputs of a tick are never pruned ahead of the tick when the log prune stops on its budget.

Measured on a production-shaped world (17 600 rows of ~3.2 kB, 1 000 changed a tick; 1 000 bus rows with 30
changed and 5 new a tick; six row loops; `v2` reads as production), steady state per runner tick:

| code | journal growth | journal time | replayable |
|---|---|---|---|
| S3 as deployed (16 MiB whole-read cap) | 0.55 MB | 2.6 s | no |
| S3 with the cap raised so it stores | 3.77 MB | 7.6 s | yes |
| S3b | 1.05 MB | 1.5 s | yes |

So S3b makes production replayable at 1.05 MB a tick, against 0.84 MB measured for S3 that replayed nothing; with
the log's actual ten-tick window plus the 30-minute blob margin the input tables hold ~15-25 MB in steady state
(the decision log itself is ~560 MB). The remaining cost is the lifecycle churn itself (the patches, their base
links and the chunks they touch). Not verified: the S3b numbers on production itself (nothing deployed); the
tick-time effect there (expected to fall: the journal's own time drops from 2.6 s to 1.5 s on the same world).

**5. Postgres 17 (question 16).** Read-only on the bus host (`pg_proc`): the `hive` database is on 16.15 and has
both `public.hive_json_value(doc text, path text)` / `hive_json_query(doc text, path text)` (created by the
S3 bus at startup) and the old `json_value` / `json_query`, which stay for a rollback to the prior code. The
migration was not run. Runbook for the day of a Postgres upgrade:

1. Every bus process (the primary and any replica or helper that opens the database) runs code with the rename
   (S3 or later); confirm each one's version, and that no process of the prior code is left.
2. On the 16 server, run `migrations/2026-11-12-pg17-json-functions.sql`, then run it a second time: the second
   run must change nothing (idempotent).
3. Verify: `select proname from pg_proc where proname like 'hive_json%'` lists both new functions and
   `select proname from pg_proc where proname in ('json_value','json_query')` lists none; `/health` is `healthy`;
   one runner tick completes. From here a rollback to code older than S3 needs the old functions back.
4. Upgrade (dump and restore, or `pg_upgrade`) to 17, start the bus, and repeat the checks of step 3 there.

**Tests.** Full suite, one process: the S3 tip `776a8411` 162 failed / 4 errors; this branch 162 failed / 4
errors, the same set but two: `test_claim_hold` (the known flake) passed here, and
`test_work_items_aborted_20261109.py::test_wi_card_shows_the_abort_reason` failed here only because it finds
`static/dashboard.js` by splitting the module path on the first `hive/`, which a checkout directory whose name ends
in `-hive` breaks (it passes in a directory named otherwise; not touched here). New tests:
`tests/cp/test_replay_deployer_disposition_20261112.py` (25; 21 of the first 24 fail on the S3 tip); changed:
`tests/cp/test_sweep_replay_20261112.py` (the prune margin, the deployer's new `not_replayable` reason, the v2
record set). Review: zoder, `muse-spark-1.3-contributor`, request_changes (one finding disproved: a "missing
bracket" in an annotation that parses; one fixed: the offline stubs take keywords), then comment (fixed: a memo
failure after the commit no longer answers "not logged"), then **approve**.


---

## Appendix A: files read for this plan

Control plane: `hive/cp/store.py`, `hive/cp/runner.py`, `hive/cp/loops.py`, `hive/cp/bus_client.py`,
`hive/cp/live_executor.py`, `hive/cp/live_registry.py`, `hive/cp/sweep_kit.py`, `hive/cp/decision_log.py`,
`hive/cp/matrix.py`, `hive/cp/lifecycle.py`, `hive/cp/merge_lanes.py`, `hive/cp/merge_train.py`,
`hive/cp/routes.py`, `hive/cp/host_caps.py`, `hive/cp/alerts.py`, `hive/cp/api_usage.py`,
`hive/cp/approvals.py`, `hive/cp/restart_ledger.py`, `hive/cp/upstream.py`, `hive/cp/verify_ledger.py`,
`hive/cp/class_remedy.py`, `hive/cp/gpu_pool.py`, `hive/cp/deploy_facts.py`, `hive/cp/replay.py`,
`hive/cp/live_mergetrain.py`, `hive/cp/placer_bus.py`. Persistence: `hive/persistence/postgres.py`,
`hive/persistence/sqlite.py`, `hive/persistence/factory.py`. Bus: `hive/bus/app.py`, `hive/bus/deps.py`,
`hive/bus/multiproc.py`, `hive/bus/routers/system.py`, `hive/bus/routers/stats.py`,
`hive/bus/routers/cp_decisions.py`, `hive/bus/routers/upstream.py`, `hive/bus/routers/admin.py`,
`hive/bus/domain/review_dispatch.py`. Monitor: `hive/workers/upstream_monitor.py`. Worker: the rollout
line's `hive_worker.py`, `deploy/hive-worker-deploy.sh`, `.service`, `.timer`, `systemd/*.service`,
`hosts/*/hive-worker.conf`. Deploy: `deploy/hive-cp-runner.service`, `deploy/upstream-monitor.*`,
`deploy/systemd/graeae-hive@.service`, `deploy/haproxy/graeae-hive.cfg`, `deploy/*.env.example`,
`deploy/README.md`. Docs: `docs/control-plane/LOOP-ARCHITECTURE-20261110.md`, `RUNNER.md`,
`ARCHITECTURE.md`, `STORE.md`, `MIGRATION.md`, `DEPLOYER-DESIGN.md`, `REVIEW-ENGINE-20261110.md`,
`WORKER-VERIFY.md`, `docs/ENVIRONMENT.md`, `docs/environment-requirements.json`, `docs/MULTIPROCESS.md`,
`docs/CONTROL_HOST_DEPLOY.md`, `migrations/`. Fleet-ops (read-only clone): the bus host's `systemd/`
drop-ins and README under gitops, the reproducible-deploys spec (R1-R10).
