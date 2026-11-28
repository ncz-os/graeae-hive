# Doctor and merge-pass live status (2026-11-02)

**Retired 2026-11-11 (doctor part).** The legacy `zc-doctor` no longer runs
(`docs/control-plane/DOCTOR-RETIREMENT.md`), so `GET /v1/hive/status` serves
`"doctor": {"retired": true}` -- no agent is matched, no badge is derived -- and
the dashboard has no doctor card. The `doctor_activity` record, its schema and
the doctor sections below are kept as the record of what the doctor published;
the merge-pass half of this document is current.

Operator order: "add a doctor status in the dashboard along with the other
worker statuses. It should indicate what it is doing at any time", and the
same for the merge pass.

The dashboard's **Worker Pool** shows two cards above the worker hosts: the
doctor and the merge pass. Scripts read the same data from
`GET /v1/hive/status`.

## Transport

No new storage and no new write route. Both daemons are registered bus agents
and already heartbeat `POST /v1/agents/heartbeat`; the live record rides that
heartbeat's `metadata`:

| daemon | metadata key | writer |
|---|---|---|
| doctor | `doctor_activity` | `hive/workers/doctor_status.py` (publisher thread in the doctor) |
| merge pass | `merge_pass_status` | fleet-ops merge pass (**not emitted yet**, see below) |

The bus merges the key into the agent row like any other metadata key. On write
(`register` and `heartbeat`) and again on read (`GET /v1/hive/status`) the bus
cleans each of the two keys with `hive.core.live_status.clean_record`:

* strings cut to 200 characters, control characters dropped;
* anything shaped like a credential replaced by `[redacted]` (bearer values,
  `token=`/`password=`-style pairs, `sk-`, `ghp_`, `glpat-`, `nvapi-`, `xox?-`,
  `AKIA...`, JWTs, and any 32+ character letters-and-digits run such as a key
  or a full sha);
* keys naming a credential, a prompt or a body dropped (`token`, `secret`,
  `password`, `auth`, `key`, `prompt`, `body`, `diff`, `stdout`, `stderr`,
  `tail`, ... as a `_`/`-`/`.` separated word);
* depth 5, 24 items per list, and **8 KB** per record (lists are halved,
  last actions first; past that only `phase`/`tick` survive with
  `truncated: true`).

Other metadata keys (the worker build gate, `cwd`, ...) pass through untouched.
The writer cleans the same way before sending; the bus never trusts it (the
LAN bus has no per-agent auth).

Job rows are named by **id, kind, repo and branch only**. The job
`description` is the prompt and is never copied into a record; review verdict
bodies, diffs and tokens are never copied either.

## Doctor record (`doctor_activity`, schema v1)

```json
{
  "v": 1,
  "phase": "idle | sweep:<name> | reviewing | triaging | adopting | dispatching_fix | superseding | settling | probing | waiting_on_<what>",
  "current": {"job": "<id>", "kind": "<kind>", "repo": "<repo>", "branch": "<head_branch>"},
  "detail": "one line of text",
  "step": [3, null],
  "since": 1793600000.0,
  "tick": 1793600012.5,
  "published_at": 1793600012.5,
  "stale_after_sec": 240,
  "queue": {"backlog": 7, "oldest_age_sec": 3700, "oldest_job": "<id>",
            "reviews_in_flight": 1, "reviews_max": 3, "reviews_queued": 0,
            "fixes_open": 1, "fixes_max": 4},
  "reviews": [{"job": "<id>", "kind": "...", "repo": "...", "branch": "...", "route": "deepseek-direct", "since": 0}],
  "last_actions": [{"at": 0, "action": "adopting", "result": "adopted=1", "job": "<id>", "took_sec": 0.4}],
  "routes": {"breakers": [{"route": "muse", "state": "open | half-open", "kind": "rate_limit", "until": 0}],
             "spend_today": 1.25, "spend_cap": 5.0},
  "switches": {"remediate": "live | dry-run | off", "triage_actions": "live | dry-run",
               "author_gap": "live | dry-run | off", "author_gap_codex": "on | off",
               "anthropic": "on | off", "xai": "on | off", "codex_review": "on | off"},
  "slo": {"state": "ok | alarm", "breaches": ["backlog_age"], "backlog": 7, "oldest_age_sec": 3700, "oldest_job": "<id>"},
  "supervisor": {"mode": "0 | shadow | live", "route": "meta-muse", "calls_today": 3, "spend_today": 0.04,
                 "spend_cap": 1.5, "calls_last_hour": 1, "calls_per_hour": 4, "probe": "ok: <model> | failed: ...",
                 "next_at": 0, "drafts": 0,
                 "last": [{"at": 0, "rows": ["<id>"], "class": "stale_base", "outcome": "plan",
                           "would": ["row_detail"], "proposals": ["restart_worker_daemon"], "forbidden": 0}],
                 "proposals_open": [{"job": "<id>", "tool": "restart_worker_daemon", "at": 0}]},
  "health": {"last_sweep": "sweep:remediation", "last_sweep_sec": 4.2, "last_sweep_at": 0,
             "sweep_period_sec": 120, "errors_1h": 0, "hook_errors": 0,
             "merge_pass_heartbeat_age_sec": 40}
}
```

* `phase`: the innermost phase the doctor's main loop is in. Between phases
  the loop is idle, but the record still says what the doctor is doing:
  `reviewing` while a doctor-owned review runs (the oldest one is
  `current`), `probing` while a route conformance probe runs,
  `waiting_on_review_route` while reviews are queued with no free route slot,
  `waiting_on_state` while the durable state store is not loaded.
* `step`: `[n, m]`; the closure sweep reports the row it is on as `[n, null]`
  (the total is not known up front).
* `last_actions`: newest first, at most 10. Every row action (triage,
  adopt, dispatch fix, supersede, settle) is kept; a sweep is kept only when it
  changed something or failed.
* `queue.backlog`, `slo` and `health.merge_pass_heartbeat_age_sec` come from
  the last closure sweep (the backlog SLO watchdog); `needs_human` is counted by
  the bus from the board (below).
* `supervisor` (2026-11-03, `docs/DOCTOR_SUPERVISOR.md`): the doctor
  supervisor's mode, today's plans and spend against its cap, the route's
  conformance probe, its last 5 plans (class, outcome, would-execute list,
  gated proposals, forbidden count) and the open gated proposals for the
  orchestrator. `{}` when the supervisor has not ticked yet. The card shows a
  supervisor row and lists the plans with the last actions.
* `health.errors_1h`: phases that raised or returned an `errors` count in
  the last hour. `health.hook_errors`: failures of the status code itself
  (always swallowed; the doctor never stops for them).

### `utilization` (2026-11-03)

`doctor_idle.Utilization.snapshot()` from the closure sweep: `reviews` and
`fixes` (`avg` over `window_sec`, `max`, `now`), `evals` (`evaluated`,
`skipped` unchanged, `acted`) and `idle` (`review`/`fix`: reason -> idle slots;
reasons `cooldown`, `waiting_on_merge_pass`, `waiting_on_author`,
`waiting_on_operator`, `no_fixer`, `nothing_eligible`). The dashboard can show
WHY a slot is idle from this section alone.

### Where it hooks in

`doctor.main()` calls `doctor_status.install(sys.modules[__name__])` once,
after registration (one line; `HIVE_DOCTOR_STATUS=0` turns it off). `install`
wraps these in place with a transparent phase frame (same arguments, same
return value, same exception):

| wrapped | phase |
|---|---|
| `run_needs_review_sweep`, `sweep_orphan_failures`, `sweep_unclaimable_queued` | `sweep:needs_review`, `sweep:orphan_failure`, `sweep:unclaimable` |
| `prefetch_review_mirrors`, `run_remediation_sweep`, `run_continuation_sweep`, `run_closure_sweep` | `sweep:mirror_prefetch`, `sweep:remediation`, `sweep:continuation`, `sweep:closure` |
| `handle_dead_letter_queue`, `scan_for_failure_clusters`, `run_retention_sweep` | `sweep:dlq`, `sweep:failure_scan`, `sweep:retention` |
| `process_triage_job` | `triaging` (the claimed job is `current`) |
| `doctor_remediation.settle_merged_sweep` / `settle_obsolete_sweep` | `settling` |
| `doctor_author_gap.Runner._adopt` / `_dispatch` / `_supersede` / `_settle_verify` | `adopting` / `dispatching_fix` / `superseding` / `settling` |
| `doctor_author_gap.Runner.pre` | names the closure row being worked (`current`, `step`) |
| `doctor_loop_body` | moves `tick` on every loop pass |

Phases are recorded only from the main thread; review threads are read by the
sampler (`reviews`), so a background call never touches the phase stack. A
renamed sweep function only loses its label (it is skipped, not an error).

### Publishing

A daemon thread in the doctor sends the record as `metadata.doctor_activity`
on its own heartbeat: on change (at most every 2 s), at least every 5 s while
not idle (`HIVE_DOCTOR_STATUS_BUSY_SEC`), at least every 30 s while idle. The
sampler (reviewer, breakers, spend, switches) runs at most every 5 s and reads
module state only, never the network.

### STALE and OFFLINE

* `tick` moves on every loop pass and every phase boundary.
  `stale_after_sec` is two sweep periods (the observed interval between
  remediation sweeps), clamped to 120 s .. 2 h.
* When `tick` is older than `stale_after_sec` the publisher **stops
  sending**, so a hung loop is never kept alive by the status thread.
* The bus serves the doctor as **STALE** when its record's `tick` is older
  than `stale_after_sec` (or it publishes no record at all), and **OFFLINE**
  when no doctor agent is registered, its row is `offline`, or its last
  heartbeat is older than 600 s. Neither is ever shown as live work.

Badges: `IDLE` (idle), `SWEEPING` (`sweep:*`, `settling`, `probing`),
`REVIEWING`, `FIXING` (`triaging`, `adopting`, `dispatching_fix`,
`superseding`), `BLOCKED` (`waiting_on_*`), `STALE`, `OFFLINE`.

## Merge pass

Today (fleet-ops `merge_pass/bus.py`) the merge pass heartbeats the bus with
**no metadata** after every pass and writes `result.merge_pass`
(`decision`, `reasons`, `next_action`, `at`, `mode`, `sha`, `target`, `rule`)
on review-queue rows. The bus derives from those, with no merge-pass change:

* liveness and heartbeat age from its agent row (recognised exactly as the
  doctor's watchdog does: `metadata.daemon`, capability or version
  `merge-pass`);
* `mode` (apply / dry-run) from its newest decision record;
* per-repo decision counts over the rows still in the review queue;
* the last 10 decisions (merges and declines, with the first reason), newest first;
* the would-merge list (dry-run candidates still in the queue);
* `needs_human` for the doctor card: review-queue rows whose
  `result.doctor_next.owner` is `operator` (all owners are in `owners`).

Badges: `IDLE`, `VERIFYING`, `MERGING` (from its live record), `APPLY-OFF`
(alive and in dry-run), `ONLINE` (alive in apply mode but no live record, so
what it is doing now is unknown: never claimed IDLE),
`STALE` (no heartbeat for 600 s, the doctor watchdog's `merge_pass_silent`
threshold, or the record's own `stale_after_sec`; and, once it publishes a
record, that record's `tick` older than the same window or missing, so a bare
heartbeat cannot keep an old `merging` live), `OFFLINE` (no agent, row offline,
or no heartbeat for 30 min).

### What the merge pass should emit next (additive)

Until the merge pass sends `metadata.merge_pass_status` on its heartbeat, the
card says "live details unavailable" and shows only the board-derived data.
The minimal additive record (all fields optional; the bus cleans and caps it
like the doctor's):

```json
{
  "v": 1,
  "phase": "idle | verifying | merging",
  "mode": "apply | dry-run",
  "apply_repos": {"graeae-hive": true, "fleet-ops": false},
  "tick": 1793600000.0,
  "interval_sec": 120,
  "stale_after_sec": 600,
  "last_pass": {"at": 0, "duration_sec": 95, "counts": {"merged": 1, "waiting": 3}, "error": null},
  "current": {"job": "<id>", "repo": "<repo>", "branch": "<head>", "target": "<base>",
              "step": "quorum check | merge in scratch | suite on HYDRA | push", "since": 0}
}
```

`tick` (epoch seconds, set when the record is built) is required: a record
without it, or older than `stale_after_sec`, is served STALE. Send it with
each `POST /v1/agents/heartbeat` (`{"urn": ..., "status":
"online", "metadata": {"merge_pass_status": {...}}}`), and also at each step
change during a pass so a long HYDRA suite run shows `VERIFYING` instead of
going quiet. `phase` starting `verif` (or `quorum`/`suite`) renders
VERIFYING, starting `merg` (or `push`) renders MERGING.

## `GET /v1/hive/status`

Read-only, anonymous like the other dashboard reads, cached 5 s.

```json
{
  "v": 1,
  "generated_at": 1793600013.0,
  "doctor": {"retired": true},
  "merge_pass": {"badge": "APPLY-OFF", "live": true, "why": "", "urn": "...", "heartbeat_age_sec": 31,
                 "mode": "dry-run", "live_record": null, "details_available": false,
                 "repos": [{"repo": "graeae-hive", "counts": {"merged": 1, "waiting": 2}}],
                 "recent": [{"job": "...", "kind": "...", "repo": "...", "branch": "...", "target": "...",
                             "status": "needs-review", "decision": "blocked", "reason": "...", "mode": "dry-run", "at": 0}],
                 "would_merge": [], "last_decision_at": 0, "stale_after_sec": 600}
}
```

## Operator view (dashboard)

Worker Pool, first row (the doctor card was removed with the doctor's
retirement, 2026-11-11; the description below is historical):

* **doctor** card: badge; what it is doing now with elapsed time and the
  target job (click opens the job); the detail line; counters (backlog,
  needs-human, reviews x/3 with queued, fixes open x/max); SLO chip (ok, or
  ALARM with the oldest row age and the breaches on hover); spend today vs cap
  and any open/half-open route breakers; kill-switch chips; last sweep and
  its duration, errors in the last hour, merge-pass heartbeat age, last
  update; a collapsible list of in-flight reviews and the last 10 actions.
  STALE/OFFLINE cards say why and what was last seen, never "working".
* **merge pass** card: badge; mode (and per-repo apply flags once emitted);
  heartbeat age; last pass time and duration (or last decision time); the
  current candidate and step once emitted (otherwise "live details
  unavailable"); per-repo decision counts; collapsible would-merge list
  (dry-run) and the last 10 merges/declines with reasons.

Both cards refresh on the dashboard's existing poll. All text from the board
is set with `textContent` (no `innerHTML` in that code), badges come from a
fixed list (anything else renders UNKNOWN), and job links are only built for
id-shaped ids. If `GET /v1/hive/status` fails, both cards say "status
unavailable".

### Control plane panel

Behind `HIVE_DASHBOARD_CP_PANEL=1` (default OFF), a read-only **Control
plane** panel sits above the Triage Queue:

* **loops** table (from `GET /v1/cp/loops`, read-only, no writes): one row
  per loop — loop name, mode badge (off / dry_run / live), actions in the
  window vs budget, heartbeat age (stale-highlighted at 3 ticks, 60 s tick),
  and last tick.
* **decisions** table (from `GET /v1/cp/decisions`): the newest 25 — time,
  loop, job short id, rule, action, tier, mode, and a DRY-RUN badge for
  dry-run decisions. Clicking a row opens the job modal with the decision's
  `inputs` and `outcome` JSON.
* When `store_present` is `false` on both feeds the panel shows a clear
  empty state ("control-plane store not present — <reason>") instead of
  tables.

No new endpoints; the panel is read-only and the two feeds are already
served (docs/API_REFERENCE.md). All text is set with `textContent` (no
`innerHTML`), mode names come from a fixed list (anything else renders
UNKNOWN), and nothing on the panel performs a write.

## Triage Queue categories (`GET /v1/hive/triage`, 2026-11-03)

Read-only, anonymous, cached 5 s, `?limit=` 1-300 per status (default 100).
Returns the needs-review, failed and dead-letter rows oldest first, each
with a `triage` record from `hive/core/triage_view.py`, plus `counts` per
category, `totals` per status and `categories` (key, label, icon, legend
text). The category comes from the doctor's own `result.doctor_next`
reason and owner, the row's `review_state` and its status; the dashboard
only renders it.

| category | derived from |
|---|---|
| WAITING FOR REVIEW | review reasons (`review_in_flight`, `review_queue`, `awaiting_strong_review`, ...) on a first pass, or a row the doctor has not swept |
| REVIEW AGAIN | `strong_review_failed/truncated/cooldown/waiting/exhausted`, `all_reviewers_unavailable`, `no_strong_reviewer`, `fix_delivered`; or a review reason when `review_state` shows attempt >= 2, a last failure, an adopted fix, a request for changes or an earlier reviewer |
| FIX IN PROGRESS: fix in flight | `fix_in_flight`, `continuation` (fixer model parsed from the action) |
| FIX IN PROGRESS: waiting for a fixer | `request_changes`, `gates_failed`, `grind_grace`, `no_fixer_available`, `dispatch_capped` |
| FIX IN PROGRESS: exhausted | `author_gap_exhausted`, `split_required`, `too_large`, or a waiting reason handed to the operator/orchestrator |
| READY TO MERGE | `merge_ready` (and any other merge-pass-owned reason) |
| CHECKING | `strong_approved`, `green_recorded`, `verify_*` |
| NEEDS REBASE | `stale_base`, `merge_pass_blocked_conflict` |
| FAILED | status failed/dead-letter without a more specific reason, `empty_delivery`, doctor-owned `not_pushed` |
| WAITING ON A PERSON | lane B rows, `upstream_pr_queue`, `merge_pass_blocked_*`, exhausted empty deliveries, any other operator/orchestrator-owned reason |
| REPORT | `review:`, `verify:`, `triage:` rows |
| SETTLING | anything else the doctor owns (superseded, obsolete, ...) |

`needs_human` is true whenever the next owner is the operator or the
orchestrator (except the informational `upstream_pr_queue` /
`triage_report`) and for dead-letter rows. Each card shows a left bar
(colour = family, pattern = sub-state), a chip with icon and text, the
attempt counter, the reviewer or fixer model, row age and time in the
current state, and the doctor's action as tooltip; filter chips with
counts and a legend sit above the list. An older bus without the route
falls back to the plain status listing.

## Switches

| variable | default | effect |
|---|---|---|
| `HIVE_DOCTOR_STATUS` | `1` | `0`: the doctor wraps nothing and publishes no record (the card then reads STALE). |
| `HIVE_DOCTOR_STATUS_BUSY_SEC` | `5` | Minimum publish rate while not idle. |

## Deploy

* Bus: needs the new code (router + heartbeat cleaning) and a bus restart; the
  dashboard files are served from the same tree.
* Doctor: needs the new code in its container image (rebuild) and a restart.
  An older doctor keeps working; its card reads STALE ("publishes no activity
  record") until it is updated.
* Merge pass: nothing required; emitting `merge_pass_status` is a later,
  additive change in fleet-ops.
