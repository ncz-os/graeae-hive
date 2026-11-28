## Deliverable 4 — Migration plan

Six phases, each shippable alone behind one flag with a rollback and an acceptance metric. Phase 1 deploys in a day and unsticks the 9 frozen merge_ready rows plus the pin-stuck queued rows. Nothing is deleted until its replacement has run live for a week. Full table in Drive file `hive-arch-04-migration.md`.

| Phase | Ships | Flag | Replaces | Rollback | Acceptance metric |
|---|---|---|---|---|---|
| 1. Unstick merge_ready (day 1) | `lifecycle` + `decisions` tables with backfill; `merge_lanes` from merge-pass.toml; `/v1/cp/lifecycle`, `/v1/cp/questions`; disposition dry_run for all classes, live for target_mismatch, repo_not_configured, pin_unsatisfiable; merge pass reads `lifecycle.target_branch` | `HIVE_LOOP_DISPOSITION_MODE=live`, `HIVE_DISPOSITION_LIVE_CLASSES=…` | `sweep_needs_review` report; merge-pass silent skip | mode off; additive tables; merge pass falls back to base_branch | merge_ready >60 min with no question: 9 → 0; 5 kernel rows merge after approval click |
| 2. Merge train on GitLab (week 1) | lane runner, base-suite cache, batch ≤4, bisect, fast path, env_noise retry; GitLab API merge; ARGONAS mirror; gate chain | `HIVE_LOOP_MERGE_TRAIN_MODE` per lane; `merge_lanes.apply` (per lane, any class) | private merge-pass; `hive/workers/merge_train.py` | dry_run; re-enable private pass | ≥6 merges/h on graeae-hive lane at depth ≥10; base runs/merges ≤0.2; divergence 0 |
| 3. Review convergence + routes (week 2) | `routes` table from registry and 429/credit headers; reviewer loop; same-branch fix rounds; cap 2; delta review; carry verdict | `HIVE_LOOP_REVIEWER_MODE`; `HIVE_REVIEW_MAX_ROUNDS=2` | `review_queue.pick_reviewers`, head_match, models chain, `continuation_*` (-rN path), grind loop | off → legacy review_queue; siblings stay disabled | -rN branches/week = 0; rounds per merge ≤1.5; awaiting_review p95 <180 min |
| 4. Placer + pool manager (week 3) | `host_caps` from watcher specs + per-host file; `requirements`, `failed_hosts`, `placement_reason`; placer first in `/v1/jobs/next`; quarantine; temp-host drain_at; pin conversion | `HIVE_LOOP_PLACER_MODE`, `HIVE_LOOP_POOL_MODE` | eligibility host filter, `HIVE_HOST_DENYLIST`, hand pins in `submit_job.py` | off → legacy filter | rows with eligible_hosts = 0; same-host retry after host fault = 0; every queued >30 min row has a reason |
| 5. Disposition fully live + class remedies (week 4) | all 28 classes; empty_delivery / fix_exhausted ladders; `class_remedy`; console page | `HIVE_DISPOSITION_LIVE_CLASSES=all`, `HIVE_CLASS_REMEDY_MODE` | doctor sweeps (dead-letter, needs-review, orphan, unclaimable, remediation, clusters), `classify_row`, decline paths | shrink live class list; dry_run | rows past timeout with WAIT = 0; stale empty/exhausted rows = 0; every needs_human row has question + human |
| 6. Deployer + doctor lane (week 5) | bundle → backup → preflight → restart → health → rollback; doctor lane with local quorum and auto deploy | `HIVE_LOOP_DEPLOYER_MODE`; lane `auto_deploy` | manual windowed procedure | off; `hive-auto-restore.py` | merged→running <1 h doctor lane, <24 h bus; forced-bad-health rollback passes |

Compatibility rules: worker endpoints keep their shapes; new job columns are nullable; a worker without `caps` is treated as amd64/general/permanent; `jobs.status` and `STATUS_TRANSITIONS` unchanged; legacy `eligible_hosts` honoured until phase 4's conversion; the old doctor keeps running in phases 1–4 and each phase switches one of its sweeps off via its existing env the day the replacing loop goes live.

One-time approved jobs: lifecycle backfill (dry-run report first); sweep of the 381 unmerged `review/`, `hv/`, `fix/` branches (tag `archive/<date>/<name>`, delete on ARGONAS only, live candidates kept, abandoned ones listed in one question per repo); forge reconciliation for the 6 divergent and 3 unrelated repos (GitLab truth, `argonas/legacy-<date>` tags, mirror reset, one question per unrelated repo); `eligible_hosts` → `requirements` conversion.

Delete: `hive/workers/doctor.py` except `process_triage_job`, `doctor_remediation.py`, `doctor_v2.py`, `doctor_rules.py`, `doctor_decline_paths.py`, `doctor_state*.py`, `doctor_grants.py`, `doctor_gates.py` (restart allowlist moves to the deployer), `remediation*.py`, `loop_outcome.py`, `zeroclaw_doctor.py`, `hive/workers/merge_train.py`, `scripts/doctor_replay.py`; `docs/doctor_v2_rules.toml` (R1–R10 become disposition rules with the same ids), `docs/DOCTOR_*.md`, `docs/NEEDS_REVIEW_POLICY.md`; all `HIVE_DOCTOR_*` and `DOCTOR_*` knobs except the triage model pair, replaced by 6 `HIVE_LOOP_*_MODE` + 6 `HIVE_LOOP_*_BUDGET` + `HIVE_DISPOSITION_LIVE_CLASSES`; the ~50 root `test_doctor_*.py` files once `tests/cp/` covers them.

## HCP-03 — the retired supervisor, restart gate (2026-11-08)

The operator retired the legacy `zc-doctor` on 2026-11-08, ahead of the ADR-D-HCP7
parity soak. Two of its functions were still doing work and are ported here as
loop actions; the rest is dropped and the drop is recorded, not left implicit.

### (7) Restart allow-list and approval gate → `deployer/restart_service`

The legacy doctor's `action_restart_service` was a playbook actuator the SOP
called directly: allow-list the unit, require an operator approval, then SSH.
It is now one control-plane action split the same way as every other:

* **decided** — `hive.cp.verify_deploy.decide_restarts` turns a row that ASKS
  for a restart (`result.restart`, a `restart_service` / `triage.restart`
  block, or a pending `doctor_next.reason == "restart_service"`) into a
  `restart_service` decision keyed `restart:<host>:<service>`. The tier is
  ALWAYS `needs_approval`: the decider never grants a restart.
* **keyed and lowered** — `hive.cp.live_deployer.prepare` always stamps the
  restart key onto the decision (so the executor's cooldown and the approval
  row address the same unit) and lowers the tier to `automatic` ONLY when the
  unit is allow-listed (the exact `host:unit` pair in
  `HIVE_CP_RESTART_ALLOWED_UNITS`; the older `HIVE_CP_RESTART_ALLOWED_HOSTS` x
  `HIVE_CP_RESTART_ALLOWED_SERVICES` cross product is retired and ignored,
  2026-11-11) AND a current approval row exists whose `approved_by` starts
  with `operator:`, whose `approved_at` is fresh
  (`HIVE_CP_RESTART_APPROVAL_MAX_AGE_S`, 900 s) and that no restart has
  consumed. An unreadable `expires_at` is not an approval.
* **executed** — `hive.cp.live_deployer.restart_service` runs through its
  injectable port behind the executor's own gates (tier, allow-list, lane B,
  cooldown, budget, `dry_run`) and re-checks the allow-list and the approval row
  itself, refusing `restart_not_allowed` / `restart_approval_required`.
* **evidence** — every step records `restart_key`, `allowlisted`,
  `approval_present`, `approval_valid`, `approved_by`, `approval_refusal`.
* **rails (2026-11-11, DOCTOR-RETIREMENT row 32)** — the bus and
  control-plane units and every lane-B unit are refused on any host; the
  durable `cp_restart_ledger` reserves each attempt before the SSH call and
  caps restarts fleet-wide per hour (`HIVE_CP_RESTART_MAX_PER_HOUR`, 3) and
  per host (`HIVE_CP_RESTART_HOST_COOLDOWN_S`, 1800 s); one approval is one
  restart; lane B is told on `orchestrator.coordination` before (a notice
  that cannot be posted refuses the restart) and after; the SSH port is
  installed only by `HIVE_CP_RESTART_PORT=ssh`.

Lane B (riskyeats / etlantis / calliope) is never a restart decision, and the
executor and the handler refuse it again. The default is `dry_run`, so the port
is inert until the orchestrator enables the deployer loop.

### (8) The LLM supervisor → loop questions (`hive.cp.supervisor_questions`)

Deleted 2026-11-11 (DOCTOR-RETIREMENT row 20): `hive/workers/doctor_supervisor.py` and its replay
harness `hive/workers/supervisor_replay.py` are gone; `supervisor_tools.py` (read tools) and
`supervisor_playbook.py` (the manual loader) stay with their tests.

The legacy `doctor_supervisor.py` was an autonomous LLM actor: select stalled
rows, ask a model for a JSON plan over a playbook, validate it, and in `live`
mode execute the plan's safe-write steps. It never completed a pass in
production. It is replaced by one `ask_human` question per row it would have
escalated:

* `hive.cp.supervisor_questions.decide` is pure (rows in, decisions out; `now`
  passed in) and fires three triggers ported from the supervisor: a
  `needs_human` owner, a `doctor_next` reason that is itself a question, and a
  row stalled past `HIVE_CP_SUPERVISOR_STALL_HOURS` (default 2) with nothing in
  flight. Lane B, informational `doctor_next` reasons and rows with a sibling
  still queued/claimed/running are never asked.
* The disposition decider calls it (`runner.supervisor_question_decisions`) and
  never asks twice about a row it already decided this tick.
  `HIVE_CP_SUPERVISOR_QUESTIONS=0` is a kill switch; the loop mode, its hourly
  budget and the executor's per-row cooldown are the real gates.
* Every question carries the evidence the supervisor's trigger read (the
  trigger, the `doctor_next` reason/owner/age, the row's age, the `in_flight`
  sibling, the class-free signature). `ask_human` is a record, not an
  executable action: it needs no handler and no allow-list entry.

**Intentionally dropped** (no replacement, on purpose):

* the model call — route, profile, conformance probe, daily spend cap and call
  rate. There is no LLM actor left to bound.
* the playbook retrieval and the `playbook_draft` learning loop.
* `supervisor_tools.validate_plan` and plan execution: an LLM-authored plan is
  never executed.
* cluster invocations — a cluster is asked as one question per stalled row,
  which is what an operator reads anyway.
* the durable per-row seen-cooldown in `doctor_state` — the runner's decision
  dedup and the executor's cooldown window are the loop's own guards.

### Parity gate: registered but not allow-listed is a GAP

`hive.cp.retirement.parity_report` no longer counts a decision as covered just
because a handler exists. It reads the same allow-list the executor reads
(`hive.cp.bus_client.loop_allows`: the loop's own
`HIVE_CP_LIVE_ACTIONS_<LOOP>`, the un-suffixed list only for `disposition`, and
`ask_human` as a record-only action). A registered-but-refused handler is
reported in `registered_not_allowed` and its row stays in `old_doctor_only`, so
the switch fails closed. `tests/cp/test_retirement_20261106.py` exercises that
path for the reviewer, disposition, deployer-restart and question cases.
