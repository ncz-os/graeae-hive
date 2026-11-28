# Astra control-plane handoff

## Operator decisions and environment blocker

1. **Do not deploy this checkout as a completed mission.** Acceptance items below
   still have implementation and evidence gaps.
2. The session permission profile mounts this checkout's `.git` read-only.
   `git add` failed creating `.git/index.lock` with `Read-only file system`.
   The operator must make `.git` writable before the required logical commits
   and ARGONAS pushes can happen. No alternative checkout or Git metadata
   workaround was used. All changes are currently uncommitted.
3. Keep deploy autonomy disabled (`HIVE_CP_DEPLOY_ENABLED` unset). Decide the
   production service mapping, build-in-progress interlock, coordination with
   lane B, and restart order before enabling the adapter. Its default refusal
   is deliberate; its fake-runner tests are not production certification.
4. Keep merge-lane `apply` flags unchanged. Lane B remains excluded.
5. Do not stop the legacy doctor. Zero-gap parity has **not** been demonstrated.
   The inventory and proposed stop procedure are in
   [DOCTOR-ACTION-INVENTORY.md](DOCTOR-ACTION-INVENTORY.md).
6. Obtain a structured non-OpenAI review before merge. None was requested from
   an external service or obtained in this development session.

## Branch and scope

Checkout: `/home/jasonperlow/hive-workspaces/astra-doctor-20261106/graeae-hive`.
Branch: `hv/astra-doctor-final-20261106`.
Origin verified as
`ssh://jasonperlow@192.168.207.101/mnt/datapool/git/graeae-hive.git`.
No deployment, production connection, service stop, lane-B mutation, or remote
push was performed. No commits were possible under the permission profile.

## Changes and test evidence

- **Verifier:** terminal failed/cancelled/dead-letter children are no longer
  treated as permanently open. Per-head attempt IDs persist across partial
  bus listings. Retries back off 300/600 seconds, cap at three builds, use
  distinct stable retry keys and emit an exhaustion question. The handler
  independently checks exhaustion/backoff. Worker instructions identify the
  full delivered commit and require detached verification. Bus `ended_at`
  starts the cooldown. Proven by `test_verification_retry_20261106.py` and
  existing `test_live_verifier_20261105.py`.
- **Disposition/questions:** cross-loop reviewer/verifier timeout questions
  are no longer discarded by the ownership filter. The actual question text
  survives recording. `GET /v1/cp/questions` exposes the latest unanswered
  question per loop/job and removes it when that loop records a subsequent
  decision. Tests: `test_escalation_20261106.py`,
  `test_questions_20261106.py`, existing CP read tests. The endpoint is a
  decision-log view, subject to retention; it is not a durable answer workflow.
- **Merge train:** adds a fail-closed secret gate before CAS. It scans incoming
  commit history with the repository's high-confidence credential detector;
  unreadable or binary changes cannot pass. Patch contents are not returned
  to decision logs. This detector is not comprehensive DLP. Existing approval,
  lane apply, ancestry, suite and lane-B checks remain. Tests in
  `test_live_mergetrain_20261105.py` prove unknown/failed scans prevent CAS.
- **Deployer:** new registered adapter connects approved decisions to the
  existing bundle/merge/import/restart/health/rollback executor. It defaults
  disabled, requires local PYTHIA identity and explicit configuration, binds
  approval to both full SHAs, checks approval expiry and actual current HEAD,
  and rechecks the 07:30–08:30 and 18:00–19:00 ET frozen windows. The underlying
  planner additionally retains its historical half-hour margins. Fake-runner
  tests prove rollback on failed health, refusal for expired approval, frozen
  windows and HEAD drift. No live procedure was exercised.
- **Replay/retirement:** replay tests cover all 77 supplied triage rows,
  ownership/deadlines, enum-state timeout decisions and recorded lane-B
  exclusion. A read-only parity gate rejects stale/incomplete evidence,
  missing handlers and wait-only coverage. Its enable argument defaults false
  and it never stops a service. Tests: `test_recorded_replay_20261106.py` and
  `test_retirement_20261106.py`.
- **Placer/pool manager:** no behavior changes.

Regression tests were written and observed failing before the corresponding
fixes. Existing registration tests were updated for the newly registered
(deactivated by default) deploy handler; the no-handler test explicitly
removes its registry entry to retain that invariant.

## Acceptance ledger

| Brief item | Proven here | Still required |
| --- | --- | --- |
| 1. Single owner, action/time, lifecycle dashboard | Recorded rows have owner/wait/deadline; timeout questions exposed | Persist next action; make dashboard derive from lifecycle; precise durable person-only ownership and answer workflow |
| 2. Reviewer | Existing structured/cross-family and stale-head tests remain | Complete failed-child retry through Muse/MiniMax-M3/Nemotron/off-peak DeepSeek; bus marker/idempotency currently prevents some retries |
| 3. Verifier | Read-only full-head instructions, terminal settlement, persistent retry cap/backoff, exhaustion question | Prove all malformed-result, transport-failure and truncated-listing cases end-to-end; validate worker actually checks out the requested SHA |
| 4. Merge train | Existing guards plus new secret gate tests | Full acceptance audit including current head/base suite-cache semantics and approval freshness |
| 5. Deployer | Disabled live adapter, scoped approval, windows, HEAD-drift guard, fake health-failure rollback | Production build interlock, service/container mapping, CP-runner restart ordering and lane-B announcement acknowledgment; no production proof |
| 6. Disposition | Existing bounded requeue guards; cross-loop escalation fixed | Continuation/fixer dispatch, WIP rescue, zero-cost route-switch ladder, stale-base job, DLQ apply and zombie parity |
| 7. Replay/property | 77-row ownership replay; exhaustive state timeout check | End-to-end multi-tick progress property across actual mutable loop transitions and all failed-job evidence |
| 8. Legacy retirement | Inventory, fail-closed comparison mechanism, stop procedure | Complete report-only legacy-vs-new comparison with zero uncovered actionable rows |
| 9. Full validation | See validation section | Resolve repository-wide lint debt; retain only the brief's permitted test failures |

## Deployment and rollback procedure for the orchestrator

This is a review checklist for the existing executor, **not authorization to
run it**. Resolve the acceptance gaps above and review the branch first.

1. Record actual production checkout HEAD and service configuration. Establish
   a fresh build-idle interlock and lane-B coordination acknowledgment. Remain
   outside both ET frozen windows (and the existing planner's padded windows).
2. Stage a bundle containing the reviewed target. Configure the local checkout,
   bus URL, bundle source, backup directory, service interpreter and actual
   restartable service names. The adapter refuses incomplete configuration.
3. Obtain a short-lived approval through the existing actor-gated CP approval
   mechanism, keyed as `deploy:graeae-hive:<previous-full-SHA>:<target-full-SHA>`.
   A changed previous HEAD requires a new approval; do not weaken the check.
4. When explicitly authorized, the existing executor order is: announce on
   `orchestrator.coordination`; back up checkout excluding `.git` and DBs;
   record previous HEAD; fetch the bundle target into a temporary deploy ref;
   merge (abort conflicts); import `agent_bus` using the service interpreter;
   restart bus; require healthy `/v1/hosts`; restart the configured doctor
   service; inspect its logs for traceback; verify read endpoints; finish note.
5. The current generic executor names two systemd services. Production includes
   `hive-cp-runner` and container `zc-doctor`; their correct orchestration is
   **not implemented/proven by this adapter**. Do not map a container to a
   fictional systemd service or assume that restarting a runner from itself
   preserves rollback supervision.
6. On import failure, restore the previous tree without restarting services.
   On post-restart failure, restore previous HEAD, restart bus, recheck health,
   restart the configured doctor service and record rollback success/failure.
   A failed rollback requires operator intervention. No reset/restart was run
   against a real checkout by this development session.

Required adapter configuration, in addition to loop mode, allow-list, actor
and nonzero budget: `HIVE_CP_DEPLOY_ENABLED=1` (default unset),
`HIVE_CP_DEPLOY_CHECKOUT`, `HIVE_CP_DEPLOY_BUS_URL`, `HIVE_CP_DEPLOY_SOURCE`
(local `.bundle`), `HIVE_CP_DEPLOY_BACKUP_DIR`, `HIVE_CP_DEPLOY_VENV_PYTHON`,
`HIVE_CP_DEPLOY_BUS_SERVICE`, `HIVE_CP_DEPLOY_DOCTOR_SERVICE`.
Do not enable these before the unresolved production interlocks are implemented.

## Validation

The stock interpreter had MCP 1.26.0 although `pyproject.toml` requires 2.x.
The first complete root-suite run had 28 dependency failures plus the permitted
supervisor-card failure. A checkout-local dependency directory with MCP 2.3.0,
its types package and HTTP transport dependencies corrected the environment;
the affected test files then passed (73 passed, 9 skipped).

The first test runs exhausted `/tmp` inodes. Only this session's temporary
pytest directories were removed. Subsequent full suites used explicit pytest
`--basetemp` directories in this checkout. Test fixtures remained temporary;
no production data or external builds were used by the new tests.

Final commands/results are recorded in `VALIDATION.md`: `tests/` had 1556 passes;
the root suite had 5584 passes and only the explicitly permitted supervisor-card
failure. Repo-wide ruff findings
in unchanged files are reported there rather than silently suppressed.

## Suggested commit boundaries once Git is writable

Use author and committer Jason Perlow `<jperlow@gmail.com>`, with no attribution
trailers. Review overlapping runner hunks when staging:

1. Verifier facts/retry handling and regression tests.
2. Timeout question recording and questions endpoint/tests.
3. Merge secret gate and tests.
4. Disabled deploy adapter, runner/registry wiring and tests.
5. Replay, retirement inventory/gate, validation and handoff.

Run the relevant tests for each boundary and push each green milestone only to
this checkout's verified ARGONAS origin. No commits or pushes listed here have
already occurred.
