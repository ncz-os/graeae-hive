# Worker deadline, cancellation and marker fixes — 2026-11-17

Implementation target: `deploy/hive_worker.py`. Baseline: `origin/main` at
`3e84447966f310b862afee068d348e6f1141be2e`. Nothing is committed, deployed or
ported to the worker line.

## Deadlines

For `review:*` jobs, let L be added plus deleted lines from
`git diff --numstat <resolved origin/base>...HEAD`. Each binary entry counts as
1,000 lines. Missing/unreadable base or diff uses UNKNOWN_LINES (5,000).
The resolved model from launch provenance (falling back to the selected route
name) is classified as REASONING when its
name contains `astra`, `argon`, `reason`, `o3` or `o4` (case insensitive), and
STANDARD otherwise. Unknown routes therefore use STANDARD.

```
computed = (BASE + ceil(L / 1000) * PER_1000_LINES) * route_multiplier
agent = max(JOB_TIMEOUT, min(MAX, computed))
loop = agent + 300
outer = loop + GRACE
```

Non-review jobs use `agent = JOB_TIMEOUT`, with the same loop and outer
allowances. The zoder command receives the computed agent and loop limits;
the subprocess watchdog receives outer. Codex's outer watchdog uses the same
budget calculation. Existing review acceptance, secret, target and route gates
are unchanged.

All settings below have the prefix `HIVE_WORKER_REVIEW_DEADLINE_`:

| Suffix | Default |
| --- | ---: |
| BASE | 1800 seconds |
| PER_1000_LINES | 300 seconds |
| UNKNOWN_LINES | 5000 lines |
| STANDARD_MULTIPLIER | 1 |
| REASONING_MULTIPLIER | 2 |
| MAX | 14400 seconds |
| GRACE | 60 seconds |

Settings accept integers. Invalid integers fall back to defaults; values below
one clamp to one. MAX caps the calculated review component, not an explicitly
larger JOB_TIMEOUT. GRACE also applies to non-review jobs. An operator cannot
configure the outer watchdog below the inner loop using these overrides.

## Cancellation and cleanup

Each run has a distinct `(job_id, Event)` execution token. A renewal rejected
with 403/404/409 signals only the token captured before that renewal. The
existing owned-running 409 recovery still performs its same-state CAS renewal.
Transient transport/server failures do not cancel work.

The execution thread checks the token at most one second apart while waiting
for worker-owned subprocesses. It sends SIGTERM to the child's session group,
waits five seconds without reaping the leader (reserving its PID), then sends
SIGKILL and allows at most five seconds for pipe draining. The heartbeat thread
never signals a PID. Preparation and finalizer Git calls use the same runner;
parallel verification threads inherit the execution token. A completed/reaped
child is never signalled by this cancellation handler.

Cancellation unwinds exception-catching finalizers, reaps workspace processes
using the existing ownership rules, and does not post a result or retry a result
PATCH. Existing post-job cleanup preserves a workspace with no accepted terminal
result. Neither SQLite nor Oracle persistence code changes: this is local process
lifetime state, and bus updates still go through the existing API/repository path.

The separately deployed `hive.codex_delivery` sidecar is absent from this checkout.
Its internal subprocesses cannot be verified or adapted here; the worker's own
preparation/driver/finalizer subprocesses are covered. Its delivery integration
must be checked during the worker-line port. No verdict rule is relaxed to work
around this deployment boundary.

## Busy and drain markers

New producers should call `write_busy_marker(path, pid, hard=True/False)` or write
this format (start_time is Linux `/proc/<pid>/stat` field 22, parsed after the final
`)` in the comm field):

```
12345
start_time=987654321
hard
```

The `hard` line is optional; a `.hard` filename still establishes a hard gate.
A live PID with a different start time is stale. Unreadable process identity
remains conservatively busy. Legacy PID-only markers remain supported and keep
their old conservative behavior; external build scripts must adopt the new
format to obtain PID-reuse protection. No build-marker producers are present in
this checkout; the producer API is supplied here for that rollout.

Drain remains an explicit operator stop until removed. Heartbeats add
`drain_age_seconds` and `drain_age_warning` (true at 24 hours). There is no expiry.

## Validation

| Run | Passed | Failed | Passing subtests |
| --- | ---: | ---: | ---: |
| Entire `tests/cp`, main archive | 5926 | 190 | 49 |
| Entire `tests/cp`, edited tree | 5927 | 189 | 49 |
| Targeted compatibility, main | 108 | 1 | 2 |
| Targeted compatibility plus new regressions, edited tree | 121 | 1 | 2 |
| New regression file, main | 0 | 13 | 0 |
| New regression file, edited tree | 13 | 0 | 0 |

Both CP runs collected 6,116 items. Failure-set comparison: **zero added,
189 shared, one baseline-only**. The shared failures are 187 sandbox socket
permission failures and two runner subprocess timeouts. The baseline-only
`test_muse_contributor_only_20261107::test_no_non_test_config_surface_names_the_standard_tier`
failure is `git ls-files` lacking Git metadata in the archive; it is not a
product fix. The supplied historical TargetSpelling failures do not reproduce.
The shared targeted failure is
`test_worker_claim_loop_20261029::ClaimLoopTests::test_busy_gate_skips_claim`.
No assertions or acceptance rules were weakened. The new root regression file
was run in its entirety on both trees. No other root test files were edited.

Both CP runs use the existing
`docs/astra/evidence/deadlock_test_runner_20261117.py` asyncio wakeup workaround.
Exact commands, counts and failure identifiers/messages are in
[evidence/worker-lifetime-validation-20261117.json](evidence/worker-lifetime-validation-20261117.json).
Syntax and whitespace checks pass. New tests pass Ruff; the worker retains the
same 21 pre-existing findings as main. No live worker deployment or production
Oracle/SQLite service was exercised. The required gemini-4-argon review remains
a pre-merge requirement; it was not performed here. No merge, commit or push.


## Final step: exact worker-line port checklist (not applied)

Target is the root `hive_worker.py` on `rollout/hive-worker-line-20261101`.
Carry the semantic changes and call-site replacements below into that file;
do not overwrite newer worker-line implementations wholesale. Port the
`_execution` / `_execution_local` globals and revised JOB_TIMEOUT documentation
with these functions. The existing `_proc_start_time` / `_proc_stat_fields`,
`job_workspace` and workspace process-reaper safeguards remain prerequisites.

New class/functions:

- `ClaimLost`
- `_check_claim`
- `_stop_job_process`
- `_communicate_job`
- `_job_subprocess_run`
- `_job_check_output`
- `_deadline_setting`
- `_driver_deadlines`
- `write_busy_marker`
- `drain_heartbeat_fields`

Existing functions whose changes must be carried (including every worker-owned
subprocess call-site replacement):

- `_driver_supports_verified_delivery`
- `load_strict_routes`
- `_driver_supports_strict_routes`
- `repo_requires_ai_disclosure`
- `commit_attribution_violations`
- `_effective_hooks_dir`
- `_rev_on_remote`
- `strip_ai_attribution`
- `_busy_marker_pid_alive`
- `build_gate_state`
- `_ws_git`
- `workspace_push_state`
- `_nvidia_gpus`
- `run_scratch_reaper`
- `heartbeat_metadata`
- `heartbeat_loop`
- `patch_job`
- `completion_evidence`
- `_porcelain_entries`
- `_current_branch`
- `_default_branch`
- `finalize_uncommitted_work`
- `delivery_integrity_errors`
- `_ancestry`
- `_base_ref`
- `_commits_on_range`
- `_git_output`
- `_remote_of`
- `configure_git_identity`
- `_git_config`
- `resolved_push_url`
- `_force_workspace_origin`
- `_repo_head_and_branch`
- `run_job`
- `_rescue_workspace`
- `_probe_remote_branch`
- `_capture_probe_stderr`
- `_verify_run_suites`
- `_verify_run_suite`
- `_run_verify_job`
- `_run_job_inner`
- `_review_git`

During rollout, update external busy-marker producers to include start_time,
check the absent `hive.codex_delivery` sidecar's subprocess cancellation
integration, and obtain gemini-4-argon review before any merge. Those deployment
steps are deliberately not performed in this main checkout.
