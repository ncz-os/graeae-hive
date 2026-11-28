# Verification: `docs/investigation-no-repo-mapping-20261016.md`

**Date:** 2026-11-07  **Base:** `deploy/integrate-20261017` @ `bf0def95` (merged forward to `9c66a437` on 2026-11-14)  **Reviewer:** mimo-v2.6-pro (round 1, via hive delegate; non-author) + coder (round 2 re-review, non-author); author Jason Perlow

Round 1 (mimo) returned REQUEST_CHANGES with 3 findings (branch-count example in row 13; row 3 cross-reference; undated "three release reasons" sentence). All three were verified against source and fixed in commit `7f0a4ac6`. Round 2 (non-author re-review) returned **APPROVE** with no findings.

Method: every concrete claim in the investigation (file paths, function/route
names, env variables, default values, commands, status codes, numbers) was
checked against the repository at the branch base. Verdicts: **VERIFIED** (matches
source), **WRONG** (contradicted by source — corrected in the investigation
commit), **UNVERIFIED** (a live-host observation that cannot be checked from the
repo alone).

Worker-file references below were checked against `hive_worker.py` as committed
on `feat/hive-worker-finalizer-20261004` (the branch the investigation cites as
the worker's home) and, where noted, against all historical blobs.

| # | Claim | Where checked (file:function / ref) | Verdict | Correction |
|---|-------|-------------------------------------|---------|------------|
| 1 | Error string `no_repo_mapping` in `result.worker_error` | `hive/bus/domain/jobs.py:JOB_LEVEL_DECLINE_REASONS` + `hive/bus/routers/jobs.py:update_job` (release path reads `result.worker_error`); worker `hive_worker.py:release_job` | VERIFIED | — |
| 2 | `hive_worker.py` deployed at `/opt/graeae/hive_worker.py` | on-host path; not in repo | UNVERIFIED | path is consistent with the repo's own verify-delivery invocations |
| 3 | Code sketch: `resolve_repo_url(job)` + `if not repo_url: release_job(job_id, "no_repo_mapping")` | `hive_worker.py:resolve_repo_url` / `release_job` (on `feat/hive-worker-finalizer-20261004`) | VERIFIED | — (the sketch is correctly dated "as of 2026-10-16 (pre-6851996b)" in the doc; the later-added registry fallback is covered by row 4) |
| 4 | `resolve_repo_url` "resolves **only** against a hardcoded `REPO_MAP`" and the three regexes "still require the extracted slug to already be a `REPO_MAP` key" | `hive_worker.py:resolve_repo_url`, `_REPO_URL_RES`, `_registry_repo_url` | **WRONG** | The cited branch already contains `feat(hive-worker): resolve repos via the bus's PAT-generated registry` (6851996b, 2026-10-16): regex-extracted and bare-slug names fall back to `_registry_repo_url(slug)` → `GET /v1/repos/{slug}` (TTL 300s), keeping the "URL must come from the trusted catalog" guarantee. This is the recommendation in the doc's own Fixes table, so the "Where it is emitted" section (and header status) now describe a stale worker version. |
| 5 | `REPO_MAP` holds **17 repos** (stated in "Where it is emitted" and again in Root cause 1: "Worker `REPO_MAP`: **17**") | `hive_worker.py:REPO_MAP` — counted keys in every historical blob: {10, 15, 16} keys | **WRONG** | No committed worker has 17 keys; the worker that was live on 2026-10-16 held **16** (corroborated by `docs/audit-3-fixes-20261016.md`: "REPO_MAP … with 16 entries" and `hive/bus/domain/jobs.py` NOTE "the deployed worker's REPO_MAP holds 16 repos"). The finalizer-branch tip blob also has 16 keys. Both occurrences corrected. Re-checked 2026-11-14 against the merged base: the tracked worker builds `REPO_MAP` from `_FLEET_SLUGS` (15 slugs) plus the `graeae-hive-mind` alias — still 16 keys. |
| 6 | Worker emits exactly three release reasons — `no_repo_mapping`, `malformed_job_id`, `invalid_head_branch` — "all job-level unschedulable" | `hive_worker.py` call sites of `release_job` (as of `f4e7bf67`, the 2026-10-16 fix-line tip: exactly these three; same on the finalizer tip; `12c7bc58`, 2026-10-17, adds a fourth — `workdir_outside_workspace_root`); `hive/bus/domain/jobs.py:is_unresolvable_release` | VERIFIED | Accurate for the 2026-10-16-era worker the section dates itself to (the doc now says so explicitly); later worker lines emit a fourth reason. The "all job-level" qualifier is stale for `no_repo_mapping` on the bus: since audit BLOCKING-1 (2026-10-16) the bus classifies it as deployment-dependent — it counts toward dead-letter only when the job's repo is genuinely absent from the catalog (see #11). |
| 7 | Build: `hive/registry.py:build_registry()` (gitlab PAT + github token + ARGONAS + buildkite + R2) | `hive/registry.py:build_registry` (discovery sources: `discover_gitlab`, `discover_github`, `discover_argonas`, `discover_buildkite`, `discover_r2`) | VERIFIED | — |
| 8 | `data/repos.json` built by `scripts/build_repo_registry.py` | `scripts/build_repo_registry.py:main` (default output `data/repos.json`), which calls `hive.registry.build_registry` | VERIFIED | — |
| 9 | Served: `GET /v1/repos`, `GET /v1/repos/{id}`, `GET /v1/repos/resolve?q=` | `hive/bus/routers/repos.py` (`/v1/repos`, `/v1/repos/{repo_id}`, `/v1/repos/resolve` with `q: str`) | VERIFIED | — |
| 10 | Live: **123 repos**, sources `argonas, buildkite, github, gitlab, overlay` | `data/repos.json` `_meta.count = 123`, `_meta.sources = ["argonas","buildkite","github","gitlab","overlay"]` | VERIFIED | — |
| 11 | Bus "only increments `decline_count` (→ dead-letter at `MAX_DECLINE_REQUEUES=3`) when `worker_error ∈ DECLINE_REASON_PREFIXES`. That tuple held only `no_workspace_for_kind`/`no_workspace_for_repo` — **none** of the worker's three reasons" | `hive/bus/domain/jobs.py:MAX_DECLINE_REQUEUES` (=3); `DECLINE_REASON_PREFIXES` as of fix commit `f2ceeb9e` = the two workspace reasons only; `hive/bus/routers/jobs.py:update_job` (old line: `if _werr in DECLINE_REASON_PREFIXES or …`) | VERIFIED | Accurate as a description of pre-`f2ceeb9` state (and of the commit's own message). At the branch base the tuple additionally contains `malformed_job_id`/`invalid_head_branch`/`invalid_base_branch` via `JOB_LEVEL_DECLINE_REASONS`, while `no_repo_mapping` is *deliberately excluded* and counted only when genuinely absent from the catalog, on a larger `NO_REPO_MAPPING_DECLINE_BUDGET` (20) — the audit BLOCKING-1 refinement of this fix. |
| 12 | Fix `f2ceeb9` "adds the three reasons + `is_unresolvable_release()`" | `git show f2ceeb9e` (`fix(hive): count worker job-level release reasons toward dead-letter`, 2026-10-16 18:42): `hive/bus/domain/jobs.py` +17 (all three reasons into `DECLINE_REASON_PREFIXES`, `is_unresolvable_release()`), `hive/bus/routers/jobs.py` PATCH release path uses it, adds `test_decline_reasons.py` | VERIFIED | — |
| 13 | `hive_worker.py` "exists only on deploy branches (`feat/hive-worker-finalizer-20261004`, `deploy/hive-canonical-20261003`, `wip/studio/2026-06-15-register-dedup`), never on `master`" | `git ls-tree origin/master` (absent), `origin/deploy/integrate-20261017` (absent); present on the three named branches and many others (`deploy/completion-integrity-20261001`, `fix/hive-worker-*`, `feat/worker-*`, …) | **WRONG** | The "exists only on" enumeration is wrong: 219 remote branch tips carry the file, including `fix/codex-readonly-delivery-20261018` (e.g. `12c7bc58`, 2026-10-17). The "never on `master`" half is verified. Re-checked 2026-11-14 against the merged base: both halves have since changed — the worker is tracked on `deploy/integrate-20261017` as `deploy/hive_worker.py` (since `9fcd71f`, 2026-10-27) and on `master` (since `e5cc0c29`, 2026-11-02), and 5608 of 5979 remote-tracking tips carry it. The investigation's section 4 was corrected accordingly. |
| 14 | The live file's blob (`bf7a8eb4…`) "matches **no committed blob**" | `git cat-file` over all historical `hive_worker.py` blobs (310 commits, deduped) | UNVERIFIED | Plausible (on-host drift) but the live on-host blob cannot be inspected from the repo. Note: the finalizer-branch tip blob is `cc6bd4cc`, not `bf7a8eb4`. |
| 15 | Noncommit kinds: bus classifies `investigation`/`analysis`/`review`/`triage`/`docs:` as noncommit | `hive/bus/domain/workspace.py:ADMISSION_NONCOMMIT_PREFIXES` (contains all five, plus `architecture`, `track:`, `ops:`, `diag:`, `ping:`, `hive-stats`, `dream-walker`, `research`, `design`) | VERIFIED | — |
| 16 | `hive/bus/routers/jobs.py` (release path), `hive/bus/domain/jobs.py` (`DECLINE_REASON_PREFIXES`, `is_unresolvable_release`) | both files, as cited | VERIFIED | — |
| 17 | `test_decline_reasons.py` exists (pin for the classification) | `test_decline_reasons.py` (9 tests, all pass at base) | VERIFIED | — |
| 18 | `hive/registry.py`, `scripts/build_repo_registry.py`, `data/repos.json` exist as cited | all three present and consistent | VERIFIED | — |
| 19 | Verify command: `curl http://192.168.207.67:5005/v1/jobs?limit=50` piped to python over `["jobs"]` | `hive/bus/routers/jobs.py:list_jobs` returns `{"count", "total", "jobs": …}` | VERIFIED | live-host check: `http://192.168.207.67:5005` is the live bus address observed on 2026-10-16 — it is **not** a repo default; re-checked 2026-11-14, the tracked worker sets `HIVE_URL = os.environ.get("HIVE_URL", "")` and refuses to poll when it is unset (`deploy/hive_worker.py`). |
| 20 | Verify command: `curl 'http://192.168.207.67:5005/v1/repos/resolve?q=graeae-hive'` | `hive/bus/routers/repos.py:resolve_repos` (query param `q`) | VERIFIED | live-host check |
| 21 | Symptom example: live job `01a146dc-e19c-72b6-8163-ffdc71b5c8c0`, kind `investigation:magnetar-installer-pool-online`, `queued`, `retry_count 5` | live bus row, 2026-10-16; identical figures in the `f2ceeb9e` commit message | UNVERIFIED | on-host observation; the kind/retry figures are corroborated by the fix commit message |
| 22 | Header status: "thrash fixed, worker resolution fix pending" | Fixes table row 1 vs commit 6851996b | **WRONG** | Fix 1 (worker resolves via `GET /v1/repos/{id}`, cached, with `REPO_MAP` offline fallback) landed as 6851996b (+ `f4e7bf67` URL-shape guard) on `fix/hive-worker-registry-url-guard-20261016` the same day. The fix is committed (deployment/reconcile per Fix 4 is still open), so "pending" is stale for the code change itself. |

## Counts per verdict

- **VERIFIED:** 15 (rows 1, 3, 6, 7, 8, 9, 10, 11, 12, 15, 16, 17, 18, 19, 20)
- **WRONG:** 4 (rows 4, 5, 13, 22)
- **UNVERIFIED:** 3 (rows 2, 14, 21) — all on-host observations not visible from the repo

Total claims checked: 22.

## Corrections applied to the investigation doc

Rows 4, 5, 13 and 22 are factual errors (the doc predates the same-day worker
fixes 6851996b/f4e7bf67 and under-states where `hive_worker.py` lives). They were
corrected in dedicated commits on top of this branch (the "17" appeared twice —
in "Where it is emitted" and in Root cause 1 — and both occurrences were
corrected); opinions and the root-cause narrative were left untouched.

## Round 3 (2026-11-14): the verification regression on this branch

**Trigger.** The verify job for this branch's head (`003d3a7b`) reported
`head 9388 passed / 35 failed` against `base 7987 passed / 24 failed` and
listed 24 node IDs as "failing on head and not on base".

**What the numbers really are.** The verifier runs this repo as two suites
(`hive/workers/hive_verifier.py`: `tests` and `root`). At the base tip the
`root` suite produces **no pass/fail summary at all** — four root-level test
modules fail to import (`test_doctor_status_20261102.py`,
`test_doctor_supervisor_20261103.py`,
`test_hive_workers_supervisor_replay_characterisation_20261105.py`,
`test_supervisor_cas_20261103.py` — the base retired `hive/workers/doctor_supervisor.py`
but left those modules behind), so pytest exits 4 and the suite is counted as
*unmeasured*. The base row therefore counts the `tests` suite only, while the
head row counted both suites. The comparison was between two different sets.

**The real defect: the branch was stale.** The branch's merge-base was
`bf0def95` (2026-11-07) while the integration base had moved on to
`9c66a437` (2026-11-14). The branch still carried the pre-base
`static/dashboard.js`, `deploy/hive_worker.py` and `scripts/flow_replay.py`.
Merging the base forward (`0626d2f7`) makes the branch's tree the base's tree
plus this documentation change, so the two sides of the comparison now run the
same code and the base's own unmeasured root suite is no longer a difference
between them.

**Per-test verdict (run on this host, 2026-11-14).** "base" is
`origin/deploy/integrate-20261017` @ `9c66a437` in a separate worktree;
"head" is this branch after the merge.

| Listed node ID | At the old head `003d3a7b` | At the base | At the new head | Verdict |
|---|---|---|---|---|
| `test_dashboard_control_plane_20261104.ClassBoardTest` (6 tests) | pass | pass | pass | not a regression on this host — the harness run compared a head whose root suite ran against a base whose root suite never ran, so the base had no result to compare against |
| `test_dashboard_control_plane_20261104.OptionalFeedTest::test_404_is_remembered_and_is_not_a_failure` | pass | pass | pass | not a regression |
| `test_dashboard_doctor_status_20261102.ControlLoopsTest` (5 tests) | pass | **fail** | **fail** | not a regression — fails on the base too (the test reaches for a bus that this host does not serve) |
| `test_dashboard_doctor_status_20261102.MergeLanesTest` (2 tests) | **fail** | **fail** | **fail** | not a regression — fails on the base too |
| `test_dashboard_gpu_vendor_badge.DashboardGpuVendorBadgeTest` (3 tests) | pass | pass | pass | not a regression |
| `test_dashboard_triage_colors_20261103.DashboardTriageRenderTest` (4 tests) | pass | pass | pass | not a regression |
| `test_doctor_supervisor_20261103::test_dashboard_doctor_card_shows_the_supervisor_with_text_only` | pass | module does not import (the base retired `doctor_supervisor`) | module does not import | not a regression — the node ID no longer exists after the merge, so it can no longer be "failing on head and not on base" |
| `test_no_new_hardcoded_addresses::test_no_file_gains_a_hardcoded_fleet_address` | **fail** (`scripts/flow_replay.py` hardcoded a fleet address) | pass | pass | **real regression, fixed by the merge** (the base's `scripts/flow_replay.py` reads the address from the environment) |
| `test_worker_claim_loop_20261029.ClaimLoopTests::test_busy_gate_skips_claim` | **fail** | **fail** | **fail** | not a regression — fails on the base too (the worker tries to reach `hive-test-bus.invalid`) |

**Full-suite counts on this host** (`python3 -m pytest -p no:cacheprovider
--continue-on-collection-errors`): base `141 failed / 15673 passed / 73
skipped / 58 xfailed / 4 collection errors`; new head `141 failed / 15673
passed / 73 skipped / 58 xfailed / 4 collection errors` — the failure sets are
identical (`diff` of the two FAILED lists is empty). Without
`--continue-on-collection-errors` both checkouts stop with the same four
collection errors (they belong to the base, not to this branch) and exit 4.

**Review rounds on this round (non-author).**

| Round | Reviewer model | Reviewed head | Verdict | Findings |
|---|---|---|---|---|
| 3 | `grok-4.7` (non-author) | `45e306d4` | **REQUEST_CHANGES** | 4 findings: the present-tense "every repo not hand-added to `REPO_MAP` is invisible to workers" contradicted the registry fallback; root cause 3's "the fix adds the three reasons" contradicted the landed decline semantics (`JOB_LEVEL_DECLINE_REASONS`, `NO_REPO_MAPPING_DECLINE_BUDGET`); "not on `master` until reconciled" was false since `e5cc0c29`; the verification row stamped the bus address as a verified worker default although the tracked worker reads `HIVE_URL` from the environment. |
| 3 (re-review) | `grok-4.7` (non-author) | `b203b941` | **APPROVE** | none — every claim checked against the source facts above |

All four findings were verified against the source before anything was changed:
`hive/bus/domain/jobs.py` (`JOB_LEVEL_DECLINE_REASONS`,
`NO_REPO_MAPPING_DECLINE_BUDGET = 20`, `is_unresolvable_release()`),
`deploy/hive_worker.py` (`HIVE_URL = os.environ.get("HIVE_URL", "")`,
`_FLEET_SLUGS` + alias = 16 `REPO_MAP` keys) and `git ls-tree origin/master`
(the worker is on `master` since `e5cc0c29`). They were fixed in `b203b941`;
the round-3 re-review of that head returned APPROVE with no findings.
