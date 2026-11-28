# Control-plane runner

`python -m hive.cp.runner` is one process that ticks the control-plane loops.
It reads the bus **over HTTP only** (anonymous `GET /v1/jobs` and, since
2026-11-05, anonymous `GET /v1/hosts`) and keeps its state in the
control-plane store (`cp_connection()`). It never writes to a host, and it
writes to the bus in exactly one place: a live disposition tick's executor,
which POSTs `/v1/admin/jobs/requeue` with the configured actor URN (see
[The live executor](#the-live-executor-requeue_elsewhere)); every other tick
makes no HTTP write at all.

One tick: refresh `lifecycle` from the bus job rows (idempotent, the
status->state mapping in `MIGRATION.md`), then for every loop in
`hive.cp.loops.KNOWN_LOOPS` whose `loop_control.mode` is not `off`, run its
decide function over the rows that loop owns and record each new decision.
`dry_run` records decisions only. `live` is implemented for the
**disposition loop only** and only when an actor URN is configured (see
[The live executor](#the-live-executor-requeue_elsewhere) below); every other
loop on `live` is logged as `live not enabled` and runs as `dry_run`.

The decider for each loop comes from `DECIDERS`; a loop with no pure decider
(`verifier`, `deployer`) is reported under `skipped` with the reason and, while
its mode is not `off`, still records ONE `not_implemented` observation per hour
so `/v1/cp/loops` shows the loop alive rather than silent. The tick report says
two things about such a loop: `alive: true` (a flag -- the loop is present and
answering) and `not_implemented_recorded: 0|1` (what this tick actually wrote).
The flag stays `true` on the second tick of an hour while the count drops to 0,
so "alive" and "wrote a row" cannot be confused. Because the dispatch
is per loop, a loop left on `off` never exercises it —
`test_every_enabled_loop_dispatches_its_own_decider` turns every decidable loop
on in `dry_run` so a broken dispatch fails in CI, not in production. Only
`disposition` and the deployer receive the `ancestor_check` callable; the
deployer's call is its deploy rule: `ancestor_check(deployed_head, integrate_tip)`
answers "the tip holds commits the deployed head lacks", and without the
callable (or the facts file's `tip_has_new_commits` flag) the deployer keeps
its legacy `tip != deployed` heuristic.

## What the placer and the pool manager read (2026-11-05)

Both loops used to be skipped: the tick did not read their inputs. It reads
them now, once per tick, through a single `BusReads` so the two loops share one
`GET /v1/hosts` and one job read.

* **hosts** — `GET /v1/hosts` on the same base URL, anonymous, turned by
  `hive.cp.host_caps.merge_host_caps` into one `HostCapabilities`/`HostState`
  per host: the watcher's specs, overlaid with the optional
  `HIVE_HOST_CAPS_FILE`. A missing or unreadable file is the documented default
  (arch `any`, host class `general`), never an error.
* **jobs** — the queued and claimed rows the tick already fetched; no extra
  read. A claimed job's host is `claimed_host`, so the placer can tell whether
  that host is quarantined or draining.
* **routes ledger** — read with the control-plane connection the tick already
  holds (`hive.cp.routes.ledger_rows`). An empty or absent ledger is a fine
  empty ledger.

What each loop records, all `mode: dry_run` with `outcome: {dry_run: True, ...}`:

* **placer**, per queued job — the host it *would* be offered to
  (`placed:<host>`) or the reason it is withheld: `no_capable_host`,
  `matching_hosts_have_no_free_slot` (headroom), `fairness` or a host in
  backoff. For a claimed job whose host is quarantined or draining it records
  `would_requeue_elsewhere`.
* **pool_manager** — slot targets per host (target 0 with reason `quarantined`
  while a host is in backoff, so a quarantined host is still visible), the
  `release_quarantine` when the window elapses, the re-offer of a lost or
  drained host's claimed job, and the review reserve.

A failed read is a recorded observation (`hosts_read_failed` /
`jobs_read_failed`), never an exception that kills the tick. The tick report's
`reads` block says which happened, so a log reader is not misled: `ok: true`
when the read worked, `ok: false` with `error` when it was attempted and
failed, and `ok: false, skipped: true` when no loop asked for the hosts at all
(the jobs read failed first, so `GET /v1/hosts` was never attempted). Every external read
has a timeout. Decisions are de-duplicated against the last recorded decision
for that job, so an unchanged tick records nothing; the loop budget still
applies (only `wait`, `ask_human` and the empty action are observations and
cost nothing — an `offer` or a `withhold` is an action and pays).


## Run it

```sh
# one tick, then exit (the way a timer unit would run it)
python -m hive.cp.runner --once --bus-url http://127.0.0.1:8080

# forever, every 60s (the way the service unit runs it)
HIVE_URL=http://127.0.0.1:8080 python -m hive.cp.runner --interval 60

# an explicit store file instead of cp_connection()
python -m hive.cp.runner --once --bus-url URL --db /var/lib/hive/cp.db
```

`SIGTERM`/`SIGINT` stop it after the current tick with exit 0. A failed tick
logs the reason and exits 1 (`--once`) or retries on the next interval.

Install `deploy/hive-cp-runner.service` (User=graeae-hive, environment from
`/etc/hive`, `Restart=on-failure`). `HIVE_URL` must be set (or `--bus-url`
given) or the runner refuses to start.

### The doctor's durable state (`DOCTOR_STATE_PATH`)

The `triage`, `continuation_sweep` and `author_gap` loops run the doctor's own
code, and every guard on them is a record in the doctor's durable store
(`hive.workers.doctor.STATE`). The store is built once, when the doctor is
imported, from `DOCTOR_STATE_PATH`; the doctor's own fallback is a file under
`$XDG_STATE_HOME` or `$HOME`, which a service with a read-only home cannot
write. The runner therefore installs its own default BEFORE the doctor is
imported: `<store dir>/hive-doctor/state.json`, where `<store dir>` is the
control-plane store's directory (`--db`, else `HIVE_CP_DB`, else next to
`AGENT_BUS_DB`, else the working directory). Wherever `cp.db` can be written,
so can this. An explicit `DOCTOR_STATE_PATH` always wins.

At startup the runner logs one line, `doctor durable state: <path> (<why>)`,
and an `ERROR ... cannot be written: <cause>` line when the directory cannot be
created or written. While the store is not durable the three loops refuse
every action; their tick summary carries the cause (`... refused: durable
state unavailable (state save failed: PermissionError: ...)`), so a refusal
names the file to fix. Set `DOCTOR_STATE_PATH` in `/etc/hive/hive-cp-runner.env`
when the store directory is not the right place (it must be inside the unit's
`ReadWritePaths`).

## Turn a loop on (dry_run first)

`loop_control` is a table, not a file. A loop with no row is `off`; the tick
creates the row at the moment it looks (so visiting the loop in the runner is
what makes it configurable). Set the mode with sqlite3 against the store:

```sh
sqlite3 /var/lib/hive/hive.db "INSERT INTO loop_control (loop, mode, actions_per_hour, updated_at) \
  VALUES ('merge_train', 'dry_run', 20, strftime('%s','now')) \
  ON CONFLICT(loop) DO UPDATE SET mode='dry_run', actions_per_hour=20;"
```

`mode` is one of `off`, `dry_run`, `live`. `live` acts only for a loop that
has a handler in `hive/cp/live_registry.py` AND only with `HIVE_CP_ACTOR_URN`
set; every other loop's `live` is logged and run as `dry_run` (nothing here
changes a loop's mode or its default). Today the registry holds the
`disposition` loop's `requeue_elsewhere` and the `reviewer` loop's
`submit_review`, the `placer` loop's `offer`; see the sections below.
`actions_per_hour` is the budget: `wait` and `ask_human` are observations and
always record; every other action costs one unit of the window. The live
executor pays a unit for an action it ATTEMPTED -- whether the bus answered or
the call failed. The request went out either way, and pricing a failure at zero
is what lets a refusing endpoint be re-hit for every eligible row of every
tick. A refused entry (a gate in the table below) was never attempted and
spends nothing, so a refusal never crowds the next legitimate action out of the
hour.

## The live executor (one per-loop registry)

`hive/cp/live_executor.py` is the one place the control plane writes to the
bus. A tick uses it for a loop when **all** of these hold:

1. `loop_control.mode` for the loop is `live`;
2. the loop has at least one handler in `hive/cp/live_registry.py`; and
3. `HIVE_CP_ACTOR_URN` is set (a blank or missing URN is the dry run: no bus
   client is built and no HTTP write is made at all).

A decision is executed only when **every** gate passes:

| gate | where it is read |
|---|---|
| `tier` is `automatic` | the decision |
| `action` is in the loop's allow-list (`HIVE_CP_LIVE_ACTIONS_<LOOP>`; `HIVE_CP_LIVE_ACTIONS` is the disposition fallback) and a handler is registered for it | `hive/cp/bus_client.py`, `hive/cp/live_registry.py` |
| no `mode_override` / `lane_b_excluded` flag | the decision and its outcome |
| `exclusion_reason(row)` is empty | `hive/cp/bus_client.py` (lane B: `riskyeats` is always excluded) |
| no decision this executor EXECUTED live within `HIVE_CP_LIVE_COOLDOWN_S` (default 1800 s) | the `decisions` table (`mode='live'`, `outcome.executed=true`) |
| no call to this job FAILED within `HIVE_CP_LIVE_FAIL_COOLDOWN_S` (default 600 s) | the `decisions` table (`mode='dry_run'`, `outcome.executed=false`, an `outcome.error` and no `live_refused`) |
| the window's `actions_per_hour` still has a unit | `loop_control` |

The gates are applied in that order (tier, allow-list, flags, lane B,
`cooldown`, `fail_cooldown`, `already_called`, `budget_exhausted`), so a
refusal names the first gate that stopped it. The per-tick cap
(`MAX_DECISIONS_PER_TICK`) applies to this path too: the entries the executor
does not attempt are handed to the dry-run recorder, which truncates them the
same way a dry-run tick does. A capped tick sets the loop's own `capped` and,
because a truncation must never be silent, also `budget_exhausted`; the two
stay separately readable -- `capped` is the per-tick cap, `budget_exhausted`
means "not everything fitted" (the hour's budget ran out or the cap truncated).

Execution is the action's handler from `hive/cp/live_registry.py`, called as
`handler(client, entry, row)`; a handler raises on failure and returns the
bus response. The disposition handler is `requeue_elsewhere`:
`HttpBusClient(base_url=bus_url, actor_urn).requeue(job_id, reason=<the
decision's rule text>, failed_hosts=[the claiming host of the row],
avoid_models=<the decision's route change>)` -- `POST /v1/admin/jobs/requeue`
with `X-Hive-Actor`. The claiming host is never re-offered the row; when the
store does not know it the list is empty rather than guessed.

`avoid_models` is the ROUTE CHANGE (2026-11-05, INBOX 19). A
`route_unproductive` decision records `evidence = {avoid_models: [<the model
the run used>], route_change: true}`; the handler sends that list only when
`HIVE_CP_LIVE_ROUTE_CHANGE` is on (default OFF) and the evidence says
`route_change` is true. The bus removes those names (case-insensitively) from
the job's `preferred_models` in the same UPDATE as the requeue; a list emptied
that way is left unset so any route may take the job; the reason on the archived
attempt carries `avoid_models: before -> after` and one
`job.requeue_route_change` event is emitted. With the flag off -- or for a
decision that names no route change, such as `worker_daemon_fault` -- the
request body is exactly the one the handler always sent.

A handler that refuses its own entry (a row that already has a live review, a
job that is no longer offerable) raises `live_registry.Refused(reason)`. The
executor records it like a gate (`live_refused`, `outcome.live_refused=<reason>`)
and the entry costs no budget unit; any other exception is a failed call.

### Add a live loop

1. write `hive/cp/<loop>_....py` with the handler and one `live_registry.register(loop, action, handler)` line;
2. import that module from `hive/cp/live_registry.py` (one line, bottom of the file) so the registry has it at startup;
3. set the loop live and its allow-list: e.g. `HIVE_CP_LIVE_ACTIONS_REVIEWER=submit_review`;
4. cooldown, failure cooldown, budget and lane-B gates come from the executor and apply unchanged.
5. classify every action the loop's decide can emit (2026-11-11): it needs a handler, or a place in
   `hive/cp/action_coverage.py` -- `NON_ACTIONS` (an observation by design), `APPLIED_IN_TICK` (the
   decide writes it and a named consumer applies it) or, only with a written reason, `KNOWN_GAPS`.
   `tests/cp/test_cp_action_coverage_20261111.py` fails on anything else, and on a `KNOWN_GAPS`
   entry that is no longer a gap. `python3 -m hive.cp.action_coverage --db /srv/agent-bus/cp.db`
   audits every pair the store has ever recorded (read-only).

The record says what happened:

| result | `mode` | `outcome` |
|---|---|---|
| the bus answered | `live` | `{executed: true, response: {...}}` |
| `BusCallError` or any exception | `dry_run` | `{executed: false, error: "<text>"}` |
| a gate above refused it, or the handler raised `Refused` | `dry_run` | `{executed: false, live_refused: "<gate>"}` |

Only entries the executor ATTEMPTED are written here; observations and refusals
go to `runner.record_decisions`, the recorder a dry-run tick uses, so the dedup
and the per-tick cap are shared and cannot drift apart. A refusal whose reason
cannot change on its own (`cooldown`, `fail_cooldown`, `already_called`,
`budget_exhausted`) is recorded at most once per hour.

One failed call never stops the tick or the other rows: each entry is recorded
on its own and the loop continues. That guarantee covers the whole per-entry
step, not only the HTTP call -- a failure while *recording* the entry (a store
that rejects the row, a malformed decision, a bad `rows` value) is caught too,
counted in `live_failed`, recorded as not-executed on a best-effort basis, and
the loop moves on to the next entry. If the executor's own scaffolding fails
(the cooldown query, the heartbeat), the failure is contained at the tick
boundary: that loop's entry reports `live_error` and the other loops still get
their tick, so one loop can never halt the run. Only an ATTEMPTED action spends a
unit of the hourly budget, and a failed call starts the failure cooldown;
a refused entry or a dry-run observation spends nothing and starts no clock,
so neither silences the row on the next tick without drawing down the hour.

Rollback is one variable: unset `HIVE_CP_ACTOR_URN` (or set the loop back to
`dry_run`) and the tick is exactly the dry run again. The run summary reports
it per loop: `live_not_enabled: false`, `live_executed`, `live_failed`,
`live_refused`, `live_refusals` (by gate) and `actions_in_window`.

## The reviewer loop, live (`submit_review`)

`hive/cp/reviewer.py` decides and picks the route from the routes ledger (never
the author's family, never a route whose breaker is open);
`hive/cp/live_reviewer.py` is the handler that makes `submit_review` real.

There is ONE review dispatch. The handler calls
`POST /v1/admin/jobs/review`, which runs
`hive.bus.domain.review_dispatch.dispatch_needs_review` -- the same atomic
child+parent-marker operation the doctor's needs-review path runs, with the
same idempotency key -- and pins the child's `preferred_models` to the entry's
route model. The bus re-checks the cross-family rule, so a handler bug cannot
route a review back to the author's family.

Turn it on (this changes no default):

```sh
sqlite3 /var/lib/hive/hive.db "UPDATE loop_control SET mode='live', actions_per_hour=20 WHERE loop='reviewer';"
export HIVE_CP_ACTOR_URN=<a registered agent urn>
export HIVE_CP_LIVE_ACTIONS_REVIEWER=submit_review
```

Refused without a call: a lane-B row; an entry with no route, no route family
or no author; a route whose family is the author's (or Anthropic, or MiMo); and
a row whose bus answer is `review_exists` -- an active review child, or one
submitted in the last hour. `wait` and `ask_human` decisions are not in the
allow-list, so they stay observations and cost no budget; the usual cooldown,
failure cooldown and hourly budget apply to `submit_review` unchanged.

Rollback: unset `HIVE_CP_LIVE_ACTIONS_REVIEWER` (nothing is allowed) or set the
loop back to `dry_run`.

## The review-cap follow-up filer (`merge_with_follow_up_issue`)

`hive/cp/reviewer.py::review_convergence` and the disposition engine decide
`merge_with_follow_up_issue` when findings at or below medium survive the
review cap; `hive/cp/live_followup.py` files them. One `followup:<kind>` bus
job per residual finding (parented to the work row, never re-opening the grind
loop), idempotent per (job, finding, reviewed head). The merge itself stays
the merge train's: fast-forward `update-ref` on ARGONAS, GitLab reached only
through the gated hourly gitlab-sync, never a GitLab-API merge path.

The entry's own finding list is authoritative when present (the reviewer loop's
convergence inputs). The disposition engine's answer carries none -- its facts
name only the worst severity -- so the handler then reads the latest finished
review child's findings from the bus, filing what the review named and nothing
else. Findings above medium, or with no parseable severity, are skipped (the
decider treats an unknown severity as blocking); when nothing is filable the
entry is refused and names the skipped severities.

Turn it on (this changes no default):

```sh
export HIVE_CP_LIVE_ACTIONS_REVIEWER=merge_with_follow_up_issue
export HIVE_CP_LIVE_ACTIONS=merge_with_follow_up_issue
```

The reviewer entry runs under the reviewer allow-list, the disposition entry
(the engine's MERGE_TRAIN-owned answer, which this registration stops from
being suppressed as `handed_to_another_loop`) under the disposition list.
Kill switch: `HIVE_CP_LIVE_FOLLOW_UP=0` silences the handler entirely.
Refused without a call: the kill switch off; no job id; a lane-B row; a
report row or a row already a follow-up; no usable findings anywhere. A bus
idempotency answer (`duplicate`/`dedup`/`idempotency`) means already filed and
is not a failure; any other bus error is.

## The pool manager, live (authoritative capacity targets)

`decide_pool_manager` runs the operator's capacity policy over each host's live
numbers and files one `set_target_workers` per host whose target changed. With
the loop `live`, a decision is **authoritative** -- the reconciler may apply it
-- only for a host named in `HIVE_CP_POOL_LIVE_HOSTS` (comma list, lower-cased).
**Unset means no host**: the loop still records decisions, but `authoritative`
is false everywhere, so a mis-flipped loop cannot resize the fleet at once.
`dry_run` never marks a target authoritative.

Safety, all in `hive/cp/pool.py::capacity_target`: the target is clamped between
the host's floor and `CAPACITY_HARD_MAX_SLOTS` (the operator `min_workers` /
`max_workers` bound it inside that), it moves at most one grow/shed step per
`CAPACITY_DWELL_S`, and these hold their current target: `pythia`/`cyclops`
(controller hosts), a draining host inside its drain window, a quarantined
host, a host with `max_workers: 0` (forced to 0, never grown), a test lease or
busy marker, `no_scale`, and missing or stale load data.

Rollout order (HYDRA first): set `HIVE_CP_POOL_LIVE_HOSTS=hydra` on PYTHIA, put
`pool_manager` live with a small `actions_per_hour`, watch the applied targets
for one dwell window (`CAPACITY_DWELL_S`), then extend the list. The env is
read per decision, so changing the list needs no restart.

What else the pool manager decides, and who applies it (2026-11-11):

| action | applied by |
|---|---|
| `set_target_workers` | the decide (`pool_host_ledger`); the reconciler pulls `GET /v1/cp/capacity/<host>` |
| `quarantine`, `release_quarantine` | the decide (host_caps ledger); the placer and the claim path read it |
| `set_slot_target` | `hive/cp/live_pool.py` (DOCTOR-RETIREMENT row 25, 2026-11-11): writes the host's slot target into `pool_host_ledger.slot_target` / `slot_reason`, which `GET /v1/cp/capacity` and `/v1/cp/capacity/<host>` serve beside the reconciler's `target_workers` (unchanged); the decide reads the applied target back, so the same target twice is no decision and the handler refuses `unchanged`; inert until `HIVE_CP_LIVE_ACTIONS_POOL_MANAGER=set_slot_target` |
| `hold_authoring`, `resume_authoring` | nobody: advisory; the binding per-engine review floor is the bus claim path (role_slots `pool_reserve`, `HIVE_LOCAL_ROUTE_CAPS`) |
| `reoffer` | `hive/cp/live_pool.py` (requeue off a host whose KNOWN heartbeat went stale, or a drained temporary host), inert until `HIVE_CP_LIVE_ACTIONS_POOL_MANAGER=reoffer` |
| `request_reap`, `drain_host` (+ an `ask_human` on escalation) | `hive/cp/disk_pressure.py` (DOCTOR-RETIREMENT row 24, 2026-11-11): the doctor's disk pass over the tick's worker heartbeats (`doctor_disk.host_view`, imported): a managed host above `HIVE_DOCTOR_REAP_PCT` (85) whose workers have not reaped within 30 min gets `POST /v1/admin/hosts/<host>/maintenance {reap}`; an ineffective reap, or a host still above `HIVE_DOCTOR_REAP_HARD_PCT` (92) after two honoured or unanswered attempts, gets `{drain}` plus one question per 6 h. The episode (attempts, last request, escalation) is read from the executor's own records; `disk_pressure_recovered` closes it. Host-scoped entries carry `job_id` `host:<name>`, so the executor's 1800 s cooldown is the doctor's per-host request interval. Inert until `HIVE_CP_LIVE_ACTIONS_POOL_MANAGER=request_reap,drain_host`; `HIVE_CP_DISK_PRESSURE=0` turns the stage off. The maintenance route checks the bus admin tier, so the runner's env carries `HIVE_BUS_ADMIN_TOKEN` when the bus has one (sent on that route only) |

A host that never reported a heartbeat (`last_heartbeat` 0: an orchestrator
session the claim urn names, such as the STUDIO seat reviewers) is unknown, not
lost: no `reoffer`, slot target 0 with reason `no_heartbeat`.

The placer loop has one more executable decision (DOCTOR-RETIREMENT row 10,
2026-11-11): `convert_pin_to_requirement` (`hive/cp/pin_conversion.py`), the
doctor's unclaimable-queued sweep. A queued row older than 15 min
(`HIVE_CP_PIN_STALE_QUEUE_SEC`), unclaimed, not parked, not owner-protected,
pinned to `eligible_hosts` none of which has an online worker agent in the
tick's listing, is handed to the bus's own conversion
(`POST /v1/admin/cp/pins/convert`, exactly that row): the requirement the
pinned hosts imply is written beside the pin and the pin cleared when the
fleet proves them interchangeable. Never a row with a `pin_reason`, a placer
offer (`placement_reason` `live:offer:*`) or lane B; a conversion the bus did
not apply is refused with the bus's status. Inert until
`HIVE_CP_LIVE_ACTIONS_PLACER=convert_pin_to_requirement`; the same handler is
registered for the disposition loop so the engine's own `host_pin_unsatisfiable`
answer is executable through `HIVE_CP_LIVE_ACTIONS`.
## The placer loop, live (`offer`)

`hive/cp/runner.py::decide_placer` schedules queued jobs against the host rows
(the ledger included) and emits one `offer` per CONSTRAINED job and host (a job
with no hard requirement is a `withhold`, rule `any_host_may_claim`, with the
scheduler's pick in `inputs.scheduler_pick`: any worker may pull it and an offer
would pin it, 2026-11-11);
`hive/cp/live_placer.py` is the handler. The offer is a PREFERENCE:
`POST /v1/admin/jobs/offer` writes the job's `eligible_hosts` and records
`job.offer`, so the claim path steers the job to the chosen host without
pinning it there.

Turn it on (no default changes):

```sh
sqlite3 /var/lib/hive/hive.db "UPDATE loop_control SET mode='live', actions_per_hour=20 WHERE loop='placer';"
export HIVE_CP_ACTOR_URN=<a registered agent urn>
export HIVE_CP_LIVE_ACTIONS_PLACER=offer
```

Refused without a call: a lane-B row; an entry with no host; a host the decision
recorded as draining or with an open quarantine window (the scheduler already
excludes those, so this is the decision-to-call race). The bus refuses, and the
handler maps to a refusal: a job that is not `queued`; a pinned job
(`hardware_id` or a submit-time `eligible_hosts`); an unknown or non-worker
host; a `pool-*` host for a job that does not ask for `hard:pool:light`; a host
in the job's `failed_hosts`.

Rollback: unset `HIVE_CP_LIVE_ACTIONS_PLACER` or set the loop back to `dry_run`.
## The upstream PR monitor (read-only, `hive.workers.upstream_monitor`)

A job filed as an upstream PR leaves the triage queue (the `UPSTREAM PR`
category); this timer is what brings it back when upstream asks for rework.

```sh
python -m hive.workers.upstream_monitor --once       # what the timer runs
python -m hive.workers.upstream_monitor --backfill   # the report only, no writes
```

It sends GETs only (conditional, one per PR per poll, 403/429 backoff), never
writes to GitHub/GitLab, and re-enters the queue through the doctor's own
continuation spec (`upstream_rework`) with the maintainer comment as an
untrusted brief. A merged PR marks its bus job `done` (the monitor's only bus write) and its panel row leaves seven days after the merge; a closed PR keeps its row as the record.

Once per event, never once per poll (2026-11-12). `upstream_prs.last_activity_id`
is one JSON object with a channel per kind: `review_id` and `comment_id` (the
newest GitHub review id and issue-comment id SEEN; two unrelated sequences, each
compared only with itself), plus the `ci:<head sha>` and `conflict:<base sha>`
tokens. Every verdict writes the full state back, so an unchanged PR polled
again submits nothing. A row still holding the pre-2026-11-12 single `id` slot
(a bare number or `{"id": ...}`) is re-baselined on its next poll without
firing on ANY channel (a failing head or a conflict it shows then is baselined too, since the old slot never stored those tokens): the poll result says `rebaselined`, the `id` key is gone, and
`rework_count` is unchanged. Before this, the `open` verdict carried an empty
state that was written over the stored tokens, and one `id` slot compared a
review id with a comment id: two PRs were sent 21 response jobs in one night.

Response jobs (`triage:upstream-response`, filed for external PRs and close
signals) are deduped against the bus: the pass reads `GET /v1/jobs` once and
files no second job for a PR that already has one in `queued`/`offered`/
`claimed`/`running`/`needs-review` (the poll result names it under `deduped`);
each spec also carries `idempotency_key =
upstream-response:<owner/name#n>:<event id>`. The newest finished response job
per PR is read from that same listing and its answer recorded on the row:
`recommended_action`, `reply_draft`, `why` when the job answered with the
`{action, why, reply_draft, ...}` object (looked for in `result.deliverable`,
then `result.tail`), and `response_ref` (`<branch>@<sha>: <files>`) when the
model wrote its answer into a file on the pushed branch instead, as every done
row of 2026-11-12 did. `GET /v1/cp/upstream` serves these columns beside
`action`/`action_reason`, so the panel shows the recommended reply per PR. An
unreachable bus skips the dedupe and the recording for that pass and logs it.

Schedule: `deploy/upstream-monitor.timer` (30 min, jittered);
install with `systemctl enable --now upstream-monitor.timer` on PYTHIA.
`--backfill` lists rows whose evidence already names a PR, grouped by
repository, and moves nothing until the operator approves the batch.
## The merge train, live (`merge`)

The merge_train loop decides `merge` for a merge-ready row with
`needs_approval`. Nothing runs until a human records an approval:
`POST /v1/admin/cp/approve` writes one row in `cp.db` (`job_id`, `approved_by`,
`approved_at`, `expires_at`, `reason`), and the decider lowers that row's tier
to `automatic` while the approval is unexpired (default 1 hour). The executor
never runs a non-automatic tier, so the approval is the switch.

`hive/cp/live_mergetrain.py` then performs one compare-and-swap on ARGONAS:
`git update-ref <target> <head> <expected_old>` (never forced, no forge calls)
through the injectable `MergePort`; tests use a fake. The bare-repo host is
`HIVE_MERGE_SSH_HOST` (no default: a fleet address is configuration, not code). Every gate must hold:

1. the lane's `apply` is true (false everywhere today -- the train is inert);
2. a recorded, unexpired approval (`inputs.approved_by`);
3. a non-author structured approve on the row (`inputs.review_approved`);
4. the base-suite cache for the delivered head is fresh and green
   (`port.suite_green`; unknown is a refusal, never a guess);
5. the target's current sha is an ancestor of the head (a real fast-forward);
6. the repository is not lane B.

A CAS loss between the ancestor read and the `update-ref` is `cas_conflict`
(recorded as a refusal): the branch moved, and the next tick decides again.

When gate 5 fails (the target moved past an approved branch), the port first
asks whether the branch merges CLEANLY into the target tip
(`git merge-tree --write-tree`, cached per target/head sha pair). A clean branch
never gets a `[refresh]` job (2026-11-07: refreshes were 120 of 127 queued jobs):
on a `merge_policy = auto` lane the port writes the merge commit
(`Merge <branch> (merge train)`, author Jason Perlow) as a candidate on
`refs/heads/hive-merge/<job>` after gates 1-4 and 6 and the secret gate held,
and the target moves to that exact commit (CAS) only once the candidate's own
suite is green in the base-suite cache. An unknown candidate gets one
`[verify-merged]` verification job (base = the target, head = the candidate;
at most 6 per job a day, then one owner question); a red one (a semantic
conflict) never lands and takes the refresh path; a target that moved is
`cas_conflict` and the next tick verifies a candidate on the new tip. Any other
lane is refused `clean_merge_commit_off` and waits; no merge commit is ever
written without a verified merged tree. `HIVE_CP_MERGE_COMMIT=0` turns the
auto-lane path off. Only a conflict, or an unknown answer, queues a refresh
(one per target tip, 3/day cap, coalesced per work item).

### A snapshot base is the lane target (2026-11-25)

A row whose base is not the lane target is classified before it merges
(`hive/cp/target_mismatch.py`). One case is not a mismatch at all: a **snapshot
base**. Submitters cut a per-topic snapshot off the lane target
(`<topic>-start-YYYYMMDD` or `<topic>-base-YYYYMMDD`, the configured
`HIVE_CP_SNAPSHOT_SUFFIXES`) and never base a job on the default or deploy
line, so a row based on a snapshot is based on the lane target itself. When the
base matches that pattern AND its tip is an ancestor of the lane target
(`git merge-base --is-ancestor` on the bare repo, read-only), the row is
retargeted onto the lane target -- rule `target_mismatch:snapshot_base`,
action `rebase_onto_target` -- with no authoring job and no question: the live
handler (`live_rebase.rebase_onto_target`) re-reads that the snapshot is still
contained, the runner moves the row's `target_branch` onto the lane target with
the same compare-and-set the clean-rebase rule uses
(`live_rebase.apply_rebased`), and the ordinary merge path (approval at the
verdict head, suite, secret gate, CAS on the target) takes it from there. A
snapshot whose tip is NOT in the lane target (cut from another line) keeps the
stacked path, and `deploy/*`, `rollout/*` and `deployment/*` bases are never
snapshots. `HIVE_CP_SNAPSHOT_BASE=off` turns the rule off; it is an
independent kill switch from `HIVE_CP_REBASE_CLEAN`, and turning the
clean-rebase rule off leaves the snapshot-base rule on (the live handler checks
only the switch the entry's own rule answers to). Live 2026-11-25:
105 of 162 open merge-train rows sat in `target_mismatch` on such bases;
this is the merge-pass `integration` semantics (a topic-snapshot row merges
into the integration branch).

### Lane merge policy (2026-11-07)

`merge_lanes.merge_policy` says who approves a lane's merges:

| policy | merges when |
|---|---|
| `never` | never (decision `merge_train:policy_never`, `wait`; a click does not help) |
| `approval` (default) | a recorded human approval (`POST /v1/admin/cp/approve`, 1 h window) |
| `auto` | a human approval, or the standing approval: lane `apply = true`, non-author approve at the exact delivered head, verification at that head not worse than the target, not lane B |

Kill switches: `HIVE_CP_LANE_AUTO=0` (every auto lane back to clicks),
`HIVE_CP_AUTO_APPROVE=0` (same, the older switch), a per-lane revert of
`merge_policy` (the sync always lowers it; raising to `auto` needs
`--allow-policy-auto <lane>`), `HIVE_CP_LANE_MERGE_CAP_PER_HOUR` (default 6)
or a lane's `merge_cap_per_hour` (0 stops the lane's standing merges; human
approvals are not capped), `HIVE_CP_MERGE_COMMIT=0`, and the loop mode (a
`merge_train` loop that is not `live` executes nothing).

### Refresh-merges of approved branches (2026-11-07)

A `[refresh]` job that exists only to bring an approved branch back to a
fast-forward of the target is a **merge, not a change**: the branch's own
commits are already reviewed, and the refresh adds only the target's newer
code. It is therefore held to two rules.

* **The tree after the merge equals the target plus the branch's change.**
  Nothing else may appear. When the target's advance and the branch's diff
  touch disjoint files the merge has no conflicts and nothing is
  hand-resolved; a conflict that would need a design decision is stopped and
  reported (which files, and why) rather than guessed at.
* **Failures must not grow versus the target.** The refresh runs the
  repository's suite on the target tip, on the branch before the merge, and on
  the merged head, and compares the failure *sets* -- a count that matches by
  accident is not enough.

Live example, `hv/forge-forgejo-adapter-20261106` onto `deploy/integrate-20261017`
at `228adbfa`: the target's advance touched only
`hive/cp/live_mergetrain.py`, `docs/control-plane/RUNNER.md` and
`tests/cp/test_merge_commit_20261107.py`, and the branch touched only its
forge adapter, its routers and `hive/cp/live_verifier.py`, so the merge was
clean with zero conflicts. Same command, same host, `pytest` over the 303
modules in `.collect_list.txt`:

| tree | tests | failures | errors | skipped |
| --- | --- | --- | --- | --- |
| target `228adbfa` | 7244 | 28 | 0 | 124 |
| branch `7203a9a1` (pre-merge) | 7244 | 28 | 0 | 124 |
| merged head | 7249 | 28 | 0 | 124 |

The 28 are the same 28 on all three trees, by name: `test_defect_fixes.py`
`McpBridgeTests` (9) and `test_freebuff_hive_profile_20261029.py`
`ProfileOnRealBusTests` (19). Both are host conditions on the target itself --
`hive/mcp/bridge.py` requires `mcp>=2,<3` and this host has 1.26.0, and the
profile tests need a live bus -- so they are the target's baseline, not this
branch's regressions. The merged head runs 5 more tests than the target because
the refresh carries its own guards
(`tests/cp/test_refresh_no_failure_growth_20261107.py`), which is why the
comparison is made on the failure *sets* and not on the counts.

The target then advanced to `a638f8db` (worker verify-delta list,
`review_record` head naming, plus three test modules), and a second refresh
merged it on 2026-11-07, again with zero conflicts because the target's
advance touched only `deploy/hive_worker.py`, `hive/review_record.py` and
`tests/`. Same host, same command, `pytest` over the full root + `tests/`
collection:

| tree | tests | failures | errors | skipped |
| --- | --- | --- | --- | --- |
| branch `00470b27` (pre-merge) | 9348 | 31 | 0 | 133 |
| merged head `f9d1c262` | 9368 | 31 | 0 | 133 |

The 31 failures are identical by name on both trees (compared as sets from the
junit reports: zero new, zero different). They are host conditions, not
branch regressions: 28 of them are the baseline named above (the `mcp`
version and the missing live bus), and the other 3 come from dashboard render
modules that shell out to `node`, which is not installed on this host. The
merged head runs 20 more tests than the pre-merge branch because the
target's advance carried `tests/test_worker_new_failures_20261108.py`,
`tests/test_review_record_head_20261108.py` and
`tests/test_review_verdict_reader_20261108.py`, all of which pass here.

The target then advanced to `215082e1` (dlq sweep hardening, API usage cost
labels, review-policy floor tests, PG pool fixes, and ~60 further commits),
and the FB982 refresh merged it on 2026-11-09. `hive/cp/bus_client.py` did
not move between `cd5eedc4` and `215082e1`, the branch's test file was
already on the target at the identical blob, and the branch's only
branch-only file is `PLAN-FB982.md` — so the merge was clean with zero
conflicts and no hand-resolution. Same host, same command (`pytest` over the
full root + `tests/` collection), three trees:

| tree | tests | failures | errors | skipped |
| --- | --- | --- | --- | --- |
| target `215082e1` | 11658 | 109 | 0 | 130 |
| branch `8b79f23f` (pre-merge) | 11026 | 95 | 0 | 122 |
| merged head `9b1aa6eb` | 11658 | 109 | 0 | 130 |

By failure *names* (junit `testcase` ids), the merged head equals the target
exactly: zero new, zero different — the refresh rule holds. The merged head
also adds nothing to the pre-merge branch's failure set (its 95 are all in
the target's 109). The 14 ids that fail on the target yet passed in the
pre-merge run (roster / review-pool sorting, the merge-pass family pin, the
minimax author gate) were re-run on both trees in isolation and in small
batches: they pass on the pre-merge branch and fail on the target and the
merged head alike. That flip is in the target's own advance (the roster and
merge-pass data it landed), not in the refresh — the merged head and the
target fail them byte-identically — so they are target baseline, not
regressions. The pre-merge branch runs 632 fewer tests than the target
because the target's advance carries ~60 test modules the branch predates.

A third refresh brought `hv/cp-live-executor-r4-20261105-r1-r1` back onto
`deploy/integrate-20261017`, now at `3d09dfa1` (the perf job-summary projection
landed). Unlike the two above it was **not** conflict-free: the branch adds a
per-job failure cooldown (`HIVE_CP_LIVE_FAIL_COOLDOWN_S`, default 600 s) and a
separately-readable `capped` verdict, and the target had advanced the same two
documents. `git merge-tree` reported exactly two content conflicts,
`docs/ENVIRONMENT.md` and `docs/environment-requirements.json`;
`docs/control-plane/RUNNER.md`, `hive/cp/live_executor.py` and
`hive/cp/runner.py` auto-merged. Nothing needed a design decision, so the merge
proceeded:

* `docs/ENVIRONMENT.md` — kept the branch's `HIVE_CP_LIVE_FAIL_COOLDOWN_S` row
  and its fuller `HIVE_CP_LIVE_COOLDOWN_S` wording, and kept every target row
  the branch lacked (`HIVE_CP_DLQ_PER_TICK`, `HIVE_CP_PROTECTION_*`,
  `DLQ_PROTECT_*`, `HIVE_CP_LIVE_ROUTE_CHANGE`).
* `docs/environment-requirements.json` — the two entries are distinct and both
  apply, so both are kept: the branch's `HIVE_CP_LIVE_FAIL_COOLDOWN_S` and the
  target's `HIVE_CP_LIVE_ROUTE_CHANGE`.
* The auto-merged `docs/control-plane/RUNNER.md` carries the target's per-tick
  cap paragraph *and* the branch's `capped` / `budget_exhausted` split;
  `hive/cp/live_executor.py` and `hive/cp/runner.py` keep the branch's `capped`
  production and consumption next to the target's newer route-change, write-lock
  and evidence code.

Same host, same command, `pytest` over the full root + `tests/` collection:

| tree | tests | failures | errors | skipped |
| --- | --- | --- | --- | --- |
| branch `efc44fb2` (pre-merge) | 9214 | 0 | 0 | 94 |
| target `3d09dfa1` | 10692 | 75 | 0 | 100 |
| merged head `f752f15d` | 10697 | 75 | 0 | 100 |

Compared as sets from the junit reports, the merged head's 75 failures are the
target's 75 by name -- zero new, zero different -- so failures did not grow
versus the target. They are host conditions on the target itself (the `mcp`
version and the host-dependent dashboard/route suites), not this branch's
regressions: the pre-merge branch, which predates the target's advance, had
none of them. The merged head runs 5 more tests than the target because the
branch carries its own guards in
`tests/cp/test_live_executor_r3_20261105.py`, which is why the comparison is
made on the failure *sets* and not on the counts.

## The decision registry and the matrix gaps

Every decision the tick records also feeds `decision_keys` (INBOX 30): one row
per **normalised key** -- `<loop>:<rule class>:<action>:<tier>`, where the rule's
`:detail` segments, digits, job ids and shas are stripped, so `placed:hydra` and
`placed:cerberus` are one key. The decisions log is pruned after seven days;
this registry is not, so "this key was seen" is never lost.

`hive/cp/matrix.py::ROWS` is the matrix: one row per key with its owner, the
waiting timeout, why it exists and where the rule is documented.
`docs/control-plane/DECISION-MATRIX.md` is GENERATED from it:

```sh
scripts/gen_decision_matrix.py           # write the doc
scripts/gen_decision_matrix.py --check   # what the test suite runs
```

A key the registry has seen but `ROWS` does not name is a **gap**. The tick
reports `matrix {known, unmapped, keys}` in its summary and records one
`ask_human` question per gap key (`decision_matrix_gap:<key>`, at most 20 a
tick, one per key per hour through the recorder's window). `GET /v1/cp/matrix`
is the dashboard's "Decision matrix gaps" panel.

Adding a rule to a decider without adding its matrix row therefore fails the
build (the doc check), and anything that slips through is visible within the
hour.

## The two facts only the runner can supply

The disposition rules for **superseded work** and **worker/daemon faults**
(see `docs/control-plane/DISPOSITION.md`) need two things a lifecycle row does
not carry:

* **head ancestry** — whether the row's head sha is an ancestor of the lane
  target. The tick takes an injectable `ancestor_check(sha, target) -> bool`;
  the CLI never wires one, so the fact is unknown, the rule is inert and the
  tick makes no git call. Tests inject a lambda.
* **worker/daemon fault counts** — folded from the job rows the tick already
  read (`result`, `claimed_host`), per claiming host over the last hour.

Both only add a `decisions` row (with the evidence in `outcome.evidence`); no
loop acts, and every loop keeps its mode (only the disposition loop's live
executor above ever writes to the bus).

```python
from hive.cp import runner

report = runner.tick(
    connection=runner.cp_connection(),
    bus_url="http://<bus-host>:5005",
    ancestor_check=lambda sha, target: my_repo.is_ancestor(sha, target),
)
```

## Read what it decided

```sh
curl -s 'http://127.0.0.1:8080/v1/cp/decisions?loop=merge_train&limit=20' | jq '.decisions[] | {job_id, rule, action, tier}'
curl -s 'http://127.0.0.1:8080/v1/cp/decisions?job_id=k1'          # one job, newest first
curl -s 'http://127.0.0.1:8080/v1/cp/loops' | jq '.loops[] | {loop, mode, heartbeat_age_s}'
```

Both are anonymous reads like the other `/v1/cp/*` listings. `store_present:
false` means this bus back end cannot serve the store (on `HIVE_BACKEND=oracle`
the SQLite control-plane tables do not exist there) — it is an empty answer,
not an error. Backup before a first `dry_run` week: the decisions table is the
only record of what the loop would have done.

See also: [WORKER-VERIFY.md](WORKER-VERIFY.md) for the `verify:*` job the
runner's verifier loop submits -- what a host measures, what the result keys
mean, and why the two worker copies must land together.

### Merge-train live allow-list (2026-11-17)

The standard live deployment allow-list includes head-in-target closes:

```sh
HIVE_CP_LIVE_ACTIONS_MERGE_TRAIN=merge,close_supersede
```

Preserve any additional explicitly enabled actions when updating the service
configuration. `close_supersede` is the operational head-in-target close action;
its proof and status checks remain required. An unset per-loop list still allows
no live actions. This example does not enable a loop or register a new handler.

Tiered verification is an optimization. Exact-head scored review evidence
selects the queue; other ordinarily approved jobs use single-job merged-tree
verification and landing. Both paths honor post-merge lane holds and the existing
approval, protected-target, suite, secret and compare-and-swap checks.
