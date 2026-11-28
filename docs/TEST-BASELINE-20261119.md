# Test baseline — 2026-11-19 (hv/lb-test-baseline-triage)

Base: `hv/lb-test-baseline-triage-z2-20261119` @ `344a6c28`, with `origin/main`
merged in first. `origin/main` is at `032d4a01` in this round; every number
below is measured against that merge point.

This job is **test-only**. No file under `hive/` or `deploy/` is changed. The
change set is one doc plus five stale-test removals and one test-only DDL
expectation update. An agent scratch note (`memory/2026-11-19.md`) that an
unfinished run had committed was removed in an earlier round: `origin/main`
dropped agent `memory/` artifacts from the merge train (`d10bdefd`) and a
scratch note is neither a test nor a doc.

## Diff scoping (read this before reviewing `a349d19a..HEAD`)

The original review base `a349d19a` predates `origin/main`, so
`git diff a349d19a..HEAD` also shows everything that landed on `origin/main`
between `a349d19a` and the merge point — the H1 route-manifest bus feature, the
Alibaba plan-lease work, and the hive-worker workspace-cleanup work
(`hive/core/alibaba_plan.py`, `hive/bus/provider_slots.py`,
`hive/bus/routers/slots.py`, `hive/engine/review.py`,
`hive/persistence/{db2,mysql,oracle,sqlite}.py`, `scripts/provider_slot.py`,
`deploy/hive_worker.py`, `docs/ALIBABA-PLAN-CONCURRENCY.md`, …). **Those files
are `origin/main`'s work, brought in by the required `git merge origin/main`;
they are not this job's changes and this job does not touch them.**

The authoritative scope of *this* job is the three-dot diff against
`origin/main` (three dots, so the comparison is against the merge base — the
two-dot form would also show anything that landed on `origin/main` after this
branch last fetched it).

## Change scope

Literal output of `git diff --stat origin/main...HEAD` at `HEAD` (seven files):

```
 docs/TEST-BASELINE-20261119.md                     |  440 +++++++
 test_doctor_status_20261102.py                     |  591 ---------
 test_doctor_supervisor_20261103.py                 |  854 -------------
 test_doctor_supervisor_retired_20261108.py         |   32 -
 ..._supervisor_replay_characterisation_20261105.py | 1340 --------------------
 test_mysql_characterisation_20261102.py            |   20 +-
 test_supervisor_cas_20261103.py                    |  579 ---------
 7 files changed, 458 insertions(+), 3398 deletions(-)
```

The doc's own `+/-` column grows with each revision of this file (it is the
only file this round rewrites); the seven file names, the five removed test
files and their deletion counts are fixed.

Seven files: this doc, five stale-test deletions, one test-only DDL-expectation
update. Zero files under `hive/` or `deploy/`; zero `memory/` files. No
`conftest.py` or marker change.

## How the numbers were measured

Every count here is **measured**, not estimated, with the command below run
**serially** (no xdist) on five disjoint chunks in **both** trees:

* clean-main side: a detached worktree of `origin/main` (`032d4a01`)
* branch side: this branch's checkout

```
python3 -m pytest -p no:cacheprovider -p no:xdist \
    -o addopts= --continue-on-collection-errors --tb=line <target>
```

`-o addopts=` clears the `-q` that `pyproject.toml` sets in `addopts`, so
pytest prints its full summary line with item counts. (`-q` is deliberately
**not** passed on the command line: a command-line `-q` suppresses the summary
line even when `-o addopts=` clears the ini value, which is why the two must
not be mixed.) `--continue-on-collection-errors` is needed because the stale
files fail at import.

| chunk | target |
|-------|--------|
| `tests/cp` | `tests/cp` |
| `tests/oracle` | `tests/oracle` (collects no tests — see note) |
| `tests/persistence_contract` | `tests/persistence_contract` |
| `tests/*.py` | `tests/test_*.py` (the files under `tests/`) |
| `./test_*.py` | the root-level `test_*.py` files (311 on main, 306 on branch) |

`tests/oracle` collects nothing on either side (`exit 5`, "no tests ran"); it
is a fixture package, not a suite.

Host state matters. These runs were made on a quiet host, one chunk at a time,
with **no other suite running** — and the root chunk is still **order- and
host-dependent**; see "The root chunk is not deterministic" below.

## Measured results

### Clean `origin/main` (`032d4a01`)

| chunk | failed | errors | passed | skipped | xfailed |
|-------|-------:|-------:|-------:|--------:|--------:|
| `tests/cp` | 27 | 0 | 6297 | 0 | 0 |
| `tests/oracle` | 0 | 0 | 0 | 0 | 0 |
| `tests/persistence_contract` | 0 | 0 | 97 | 198 | 0 |
| `tests/*.py` (under `tests/`) | 51 | 0 | 2970 | 2 | 0 |
| `./test_*.py` | 152 | 4 | 8076 | 9 | 62 |
| **total** | **230** | **4** | **17440** | **209** | **62** |

(`./test_*.py` also reports subtests passed; `tests/cp` likewise. Subtests are
not counted as separate outcomes above.)

### This branch

| chunk | failed | errors | passed | skipped | xfailed |
|-------|-------:|-------:|-------:|--------:|--------:|
| `tests/cp` | 27 | 0 | 6297 | 0 | 0 |
| `tests/oracle` | 0 | 0 | 0 | 0 | 0 |
| `tests/persistence_contract` | 0 | 0 | 97 | 198 | 0 |
| `tests/*.py` (under `tests/`) | 51 | 0 | 2970 | 2 | 0 |
| `./test_*.py` | 146 | 0 | 8079 | 9 | 62 |
| **total** | **224** | **0** | **17443** | **209** | **62** |

`tests/cp`, `tests/persistence_contract` and `tests/*.py` are **identical in
outcome** between the two sides: `comm` on the sorted `FAILED`/`ERROR` lists is
empty in both directions for those three chunks (27 / 0 / 51 failures each).

### Re-measurement on a later main (`e63297a5`, serial, quiet host, two runs per tree)

The tables above are the `032d4a01` round. A later round re-ran the same
chunks serially, twice per tree, on `origin/main` at `e63297a5` and on this
branch with `d8492237` merged (the branch lacked only the later test-only file
`tests/test_gate_unscreened_arms_20261120.py`, which accounts for its 30 fewer
`tests/*.py` passes; failures are unaffected). Failed counts, run 1 / run 2:

| chunk | main | branch |
|-------|------|--------|
| `tests/cp` | 27 / 27 | 27 / 27 |
| `tests/persistence_contract` | 0 / 0 | 0 / 0 |
| `tests/*.py` | 51 / 51 | 51 / 51 |
| `./test_*.py` | 148 + 4 errors / 147 + 4 errors | 143 / 144 |

Run-to-run spread on this quiet host: 0 ids in `tests/cp`, `tests/*.py` and
`tests/persistence_contract`; 3 ids in `./test_*.py` (1 to 2 in failed count).
That is inside the stated range above. The `tests/cp` failed sets are identical
between trees in all four runs. An earlier loaded-host pass saw `tests/cp` at 31
failures on main against 27 on the branch; the four extra were
`test_live_mergetrain_20261105` ids that pass when run alone, so that 4-id
difference is host-load flake and not a code difference. The only ids failing
on the branch and not on main in any run were `test_review_record_bus.py`
(`BusEndToEndTests`) and two `test_doctor_review_head_match_20261031.py` ids;
each passes alone on both trees (9 and 30 passed). `PreferencePersistenceTests`
fails alone on both trees (2 failed / 3 passed selected).

### Delta, per file

The whole deterministic delta is in the root chunk `./test_*.py`, and it
reconciles per file:

| item | file | main | branch | change |
|---|---|---|---|---|
| collection errors | `test_doctor_status_20261102.py` | 1 error | gone | −1 error |
| collection errors | `test_doctor_supervisor_20261103.py` | 1 error | gone | −1 error |
| collection errors | `test_hive_workers_supervisor_replay_characterisation_20261105.py` | 1 error | gone | −1 error |
| collection errors | `test_supervisor_cas_20261103.py` | 1 error | gone | −1 error |
| pre-existing failure | `test_mcp_job_create_schema_20261105.py::test_every_jobcreate_field_is_exposed` | 1 failed | 1 failed | 0 (both sides) |
| failures | `test_doctor_supervisor_retired_20261108.py` | 2 | gone | −2 |
| failures → passed | `test_mysql_characterisation_20261102.py` (`TestInitDefaultSchema`, 2 tests) | 2 failed | 2 passed | −2 failed / +2 passed |

Summing the table rows: **−4 collection errors, −2 failures, +2 passed** on
the deleted and rewritten files (the `test_mcp_job_create_schema_20261105.py`
row is unchanged on both sides and cancels itself).

The *group* totals move run to run because the flaky ids below are not zero on
every run; the **per-file table does not move**. On the run tabulated above,
main was 152 failed / 4 errors / 8076 passed and branch 146 failed / 0 errors /
8079 passed. Group-total difference: −6 failed, −4 errors, +3 passed. The
table accounts for −4 errors and −4 of the failed-or-passed movement
(2 retired failures + 2 MySQL failures-that-pass); the remaining handful of
group-total movement is the flaky set, not the change set — see "The root chunk
is not deterministic" below, where two main-only runs of the same tree differ
by six items with no code change at all.

Which tests left "passed" (i.e. were passing on main and are no longer there):
**none**. The five removed files contributed no passing test on main — four
could not even be collected and the fifth failed 2 of its 3 tests (the third,
`test_the_doctor_does_not_call_the_supervisor`, asserts the doctor does not
reach for the supervisor and still passes once the module is gone, so it
contributes nothing either way). Which left "failed": the two
`TestInitDefaultSchema` tests in `test_mysql_characterisation_20261102.py`,
which are now in the passing column (+2). Which left "errors": the four stale
collections above. Nothing else moved.

`test_doctor_supervisor_retired_20261108.py` reports **2 to 3** failures
depending on the run: two of its three tests fail deterministically on
(`ImportError: cannot import name 'doctor_supervisor'`); the third can fail on
ordering with the other two. This round's isolated run measured **2 failed, 1
passed** on main (see "Verification performed"). The per-file table uses 2,
the number this round actually measured.

### The root chunk is not deterministic — stated range

The root chunk's absolute counts swing with host load, port and bus state. The
**observed full-run range is at least 30 ids**:

* on a loaded host, two serial root runs gave main `151 failed + 4 errors /
  8075 passed` and branch `181 failed / 8042 passed` — a 30-id swing driven
  entirely by the RealBus cluster (below), which failed together in one full
  run and pass or fail identically when each file is run alone.
* on this quiet host, two serial root runs gave main `152 / 4 / 8076` then
  `146 / 4 / 8080`, and branch `146 / 0 / 8079` then `142 / 0 / 8081` — a
  10-id spread on each tree **with no code change between the two runs**.

**Range to assume: at least ±15 per side, at least 30 across a loaded-vs-quiet
pair.** Only the per-file delta is a stable claim; the group totals are not.

Tests observed to pass or fail **depending on bus/port state or run order**
(the "RealBus cluster", named explicitly because it drives the swing):

* `test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests` (3 tests)
* `test_freebuff_runtime_20261029.py`
* `test_submit_dep_base_gate_20261107.py`
* `test_base_branch_20261021.py::BaseBranchRoundTripTests`
* `test_review_record_bus.py` (`BusEndToEndTests::test_worker_result_and_brief_review_end_up_consistent`)
* `test_claimed_provenance.py`
* `test_live_status_bus_20261102.py` (`LiveStatusBusTests`)

Each of these files was run **alone on both trees** this round and behaves
**identically** on main and branch (see "Verification performed"); they fail
only when a whole-suite root run collides on the bus/port. No other root file
shows this pattern.

Additional ids seen to flip between whole-run passes with no code change, but
**not** part of the RealBus cluster:

* `test_event_streams_20261031.py::StreamCase::test_log_limit_clamp_and_empty`
* `test_worker_claim_loop_20261029.py::ClaimLoopTests::test_claim_next_runs_job`
* `test_doctor_review_head_match_20261031.py::test_doctor_does_not_count_an_overreach_approval`
  (and, in some runs, its siblings
  `test_doctor_records_approved_mergeable_for_a_verdict_only_descendant` and
  `test_verdict_only_descendant_approval_reaches_the_merge_pass`)

`test_defect_fixes.py::PersistenceTests::test_job_list_result_projection_is_opt_in_without_breaking_default`
fails on both trees individually with the **same** error, so it is a
pre-existing failure on both sides, not a regression and not a flip.

**The only deterministic main-only items** are the four stale collections and
the `test_doctor_supervisor_retired_20261108.py` failures (both gone on the
branch) plus the two `TestInitDefaultSchema` failures (now passing). Everything
else that differs between a main run and a branch run is one of the flaky ids
above.

## Pre-existing failures on both sides (not flaky, not this job's)

Measured alone or in the full run on **both** trees with the same outcome and
the same cause — these are real debt, not regressions:

| file | failures | cause |
|---|---:|---|
| `test_job_prefs_deps_20261017.py::PreferencePersistenceTests` | 2 (of 18; 2 failed / 16 passed alone) | `sqlite3.OperationalError: no such table: job_codex_authorizations` |
| `test_claimed_provenance.py` | 1 | same missing `job_codex_authorizations` table |
| `test_defect_fixes.py::PersistenceTests::test_job_list_result_projection_is_opt_in_without_breaking_default` | 1 | same error both sides |

`PreferencePersistenceTests` is **not** in the flaky list: it fails on both
trees individually (2 failed / 16 passed, measured alone this round), with a
missing-table cause, so it is a pre-existing failure and belongs here.

## What changed here

1. **Five stale test files removed.** Per-file proof:

   | removed file | why it is stale | where the behaviour is covered now |
   |---|---|---|
   | `test_doctor_status_20261102.py` | 30 test functions; the badge/STALE/OFFLINE half calls `live_status.doctor_view`, `doctor_badge_for_phase`, `DOCTOR_OFFLINE_SEC`, all removed 2026-11-11. On main the **whole file** fails at collection with `AttributeError: module 'hive.core.live_status' has no attribute 'DOCTOR_OFFLINE_SEC'` — so it is a collection error, not a half-failure; see the per-test table below. | recorder/publisher/install/sampler behaviour is re-covered by `test_doctor_status_characterisation_20261107.py` (30 tests over the same `hive/workers/doctor_status.py` surface); the retired-badge behaviour is asserted *gone* by `tests/test_doctor_retired_status_20261111.py` |
   | `test_doctor_supervisor_20261103.py` | imports `hive.workers.doctor_supervisor` and `hive.workers.supervisor_replay`, both **absent on `origin/main`** (`git cat-file -e origin/main:hive/workers/doctor_supervisor.py` fails); asserted the shadow/live planner, catalog validation, selection and conformance the supervisor ran | `tests/test_doctor_supervisor_deleted_20261111.py::test_the_supervisor_modules_are_gone` pins that both module files do not exist; `::test_nothing_live_imports_the_deleted_modules` scans `hive/` and `deploy/` for any importer; `::test_the_question_port_and_the_read_tools_still_import` keeps `supervisor_playbook` / `supervisor_tools.host_health` importable, and `tests/test_worker_supervisor_contract_20261107.py` (3 tests) drives `host_health` for the disk/reaper facts |
   | `test_hive_workers_supervisor_replay_characterisation_20261105.py` | characterises `hive/workers/supervisor_replay.py` (absent on `origin/main`) via `doctor_supervisor` | `tests/test_doctor_supervisor_deleted_20261111.py::test_the_supervisor_modules_are_gone` names `hive/workers/supervisor_replay.py` in its `DELETED` tuple; nothing live imports it (`::test_nothing_live_imports_the_deleted_modules`) |
   | `test_supervisor_cas_20261103.py` | pins live-write hardening of the deleted `doctor_supervisor`/`supervisor_replay` cancel/requeue paths | `tests/test_doctor_supervisor_deleted_20261111.py::test_the_supervisor_modules_are_gone` + `::test_nothing_live_imports_the_deleted_modules`; the `board_snapshot` helper it touched is exercised by `test_doctor_throughput_20261102.py` |
   | `test_doctor_supervisor_retired_20261108.py` | asserted the supervisor module "stays importable for replay" — the module is now fully **removed**, so its premise inverted (2 of its 3 tests fail on main; the third passes vacuously) | `tests/test_doctor_supervisor_deleted_20261111.py::test_the_supervisor_modules_are_gone` asserts the module files do **not** exist — the inverse of this file's `test_the_supervisor_module_is_still_importable_for_replay` |

   None of these removed files contained a passing test on main that asserted
   something still true: four failed at *collection* (import error) and the
   fifth failed 2 of its 3 tests because its premise — "the supervisor module
   is still importable" — was inverted by the deletion (its third test passes
   only because the import is gone, which is the inverse assertion the
   replacement file makes explicitly). **No previously-passing test was turned
   into a skip or a deletion**, and no previously-failing *real* test was
   deleted.

   ### `test_doctor_status_20261102.py`, test by test

   The file has 30 test functions. On main it never runs any of them (collection
   error), so nothing in it was green. Each name, and what replaces it or why it
   asserts retired behaviour:

   | test (module-level unless noted) | disposition |
   |---|---|
   | `test_idle_by_default_and_phase_transitions` | recorder half — `test_doctor_status_characterisation_20261107.py::test_phase_stack_and_transitions` |
   | `test_exception_passes_through_and_is_counted` | `::test_action_outcomes_and_error_window` |
   | `test_row_phases_always_logged_quiet_sweeps_not` | `::test_row_ref_names_and_bounded` |
   | `test_ring_buffer_is_bounded` | `::test_summarize_counters_and_types` |
   | `test_other_threads_never_touch_the_phase_stack` | `::test_phase_stack_and_transitions` |
   | `test_stale_window_is_two_sweep_periods_clamped` | `::test_main_sweep_period_and_stale_window` |
   | `test_recorder_failure_never_raises` | `::test_hook_failed_broken_clock_and_recording` |
   | `test_anything_shaped_like_a_token_is_redacted` | `::test_snapshot_sanitized_and_bounded` |
   | `test_ordinary_ids_and_branches_survive` | `::test_snapshot_sanitized_and_bounded` |
   | `test_secret_and_body_keys_are_dropped` | `::test_snapshot_sanitized_and_bounded` |
   | `test_control_characters_are_stripped_html_is_left_for_the_renderer` | `::test_snapshot_sanitized_and_bounded` |
   | `test_size_cap_holds_under_8kb` | `::test_snapshot_sanitized_and_bounded` |
   | `test_heartbeat_metadata_bound_touches_only_status_keys` | `::test_snapshot_sanitized_and_bounded` |
   | `test_live_badges` (9 params) | retired — `live_status.doctor_view` / badge removed 2026-11-11; asserted *gone* by `tests/test_doctor_retired_status_20261111.py::test_the_core_has_no_doctor_view` |
   | `test_stale_record_never_renders_live` | retired — same; `::test_the_core_has_no_doctor_view` |
   | `test_dead_doctor_is_offline` (3 params) | retired — `DOCTOR_OFFLINE_SEC` no longer exists (it is the collection error); `::test_the_core_has_no_doctor_view` |
   | `test_freshest_online_doctor_wins` | retired — `doctor_view` gone; `::test_the_core_has_no_doctor_view` |
   | `test_publisher_rate_limits_and_publishes_while_busy` | `::test_publisher_idle_and_busy` |
   | `test_publisher_goes_quiet_when_the_loop_is_hung` | `::test_publisher_stale_boundary` |
   | `test_a_hook_failure_keeps_what_failed_not_just_a_count` | `::test_hook_bookkeeping` |
   | `test_the_last_hook_failure_is_the_latest_one` | `::test_hook_bookkeeping` |
   | `test_a_hook_failure_with_a_broken_clock_still_records_the_error` | `::test_hook_failed_broken_clock_and_recording` |
   | `test_the_status_payload_carries_the_last_hook_failure` | `::test_snapshot_sanitized_and_bounded` / `::test_sections_and_snapshot_shape` |
   | `test_no_failure_means_no_last_error` | `::test_hook_bookkeeping` |
   | `test_publisher_post_failure_is_swallowed` | `::test_publisher_sampler_and_post_failure` |
   | `test_instrument_is_transparent_and_idempotent` | `::test_wrap_transparent_and_idempotent` |
   | `test_runner_pre_names_the_row_and_counts_steps` | `::test_wrap_pre_counts_rows` / `::test_wrap_row_arg_and_detail_variants` |
   | `test_install_disabled_and_never_raises` | `::test_install_disabled` / `::test_install_never_raises` |
   | `test_install_posts_on_the_doctor_heartbeat` | `::test_install_heartbeat_and_sampler` |
   | `test_sampler_reports_reviews_breakers_spend_and_switches` | `::test_sample_hooks_reports` / `::test_sample_reviewer_sections_and_derived` |

   26 of 30 names have a live replacement in
   `test_doctor_status_characterisation_20261107.py` (30 tests collected
   there); the other 4 — the `live_badges` / `STALE` / `OFFLINE` /
   `freshest_wins` group — assert retired badge behaviour and are replaced by
   inverse assertions in `tests/test_doctor_retired_status_20261111.py`.
   Nothing in this file is silently dropped.

2. **`test_mysql_characterisation_20261102.py`** — the two
   `TestInitDefaultSchema` cases now expect the cursor trace that `init()`
   actually produces: the core DDL **followed by** the portable spend-ledger
   DDL (`hive/persistence/spend.py:portable_ddl("mysql")`,
   `hive_spend_snapshots` and its indexes). Measured: 53 passed / 2 xfailed on
   this branch, 2 failed / 51 passed / 2 xfailed on main (whole file, both
   trees, serial).

3. **This document.**

## Circular import in `hive/cp/live_verifier.py` (real, NOT fixed here)

A **circular import** between `hive/cp/live_registry.py` and
`hive/cp/live_verifier.py` is real on `main` and breaks collection for the
tests that import the verifier:

```
$ python3 -c "import hive.cp.live_verifier"
AttributeError: partially initialized module 'hive.cp.live_verifier' has no
attribute 'submit_checking_verification' (most likely due to a circular import)
```

* **File / symbol:** `hive/cp/live_registry.py` — the top-level call
  `register("disposition", "submit_verification",
  live_verifier.submit_checking_verification)` reads an attribute of
  `hive/cp/live_verifier` *while that module is still importing the registry*.
* **Measured blast radius:** 26 files under `tests/cp/` mention
  `live_verifier`; each was collected on its own. **Five** of them fail at
  collection on this branch (five, not "every importer"):

  ```
  tests/cp/test_review_first_20261107.py
  tests/cp/test_verifier_no_suite_20261107.py
  tests/cp/test_verify_once_decision_logic_20261107.py
  tests/cp/test_verify_once_per_head_20261106.py
  tests/cp/test_verify_volume_policy_20261107.py
  ```

  The other 21 collect normally (e.g. `tests/cp/test_live_verifier_20261105.py`
  collects 18 tests) because they import the verifier *after* something else
  has already finished importing the registry, or import only
  `live_registry`. The failure is import-order dependent, which is why the
  `tests/cp` chunk does **not** report these as errors: by the time pytest
  reaches them the modules are already loaded. In the root chunk the same five
  files are not involved — no root-level `test_*.py` imports
  `hive.cp.live_verifier`.
* **What the four stale supervisor files ran into** was their *own* import
  error (`doctor_supervisor` is gone), not this one; the earlier draft's claim
  that the verifier cycle is why they failed was wrong.
* **Fix idea (a product job, with its own review):** invert the registry's
  dependency — inject `Refused`/`register` into `live_verifier` instead of
  having it import the registry at module load, or register a lazy wrapper that
  resolves `live_verifier.submit_checking_verification` at call time. This
  touches a product file, so it is **not** part of this test-only triage.

## NOT changed in this job

* `test_dashboard_doctor_status_20261102.py` is **not removed** and **not in
  the diff**. It fails 9 tests on both sides — `ControlLoopsTest::
  {test_idle_derived_from_hive_status, test_reviewing_with_hostile_strings,
  test_stale_and_offline, test_unknown_badge_and_bus_down,
  test_loops_feed_with_mode_control}`, `MergeLanesTest::{test_lanes_derived_
  from_triage_rows_and_decisions, test_lanes_feed}` and
  `ControlPlaneMarkupTest::{test_panels_exist_and_refresh_is_wired,
  test_mode_control_is_an_operator_action}` — its control-loop and merge-lane
  tests render the retired doctor card / doctor badges. It is reported here as
  remaining stale debt with the same retired-doctor cause as
  `tests/test_doctor_retired_status_20261111.py` now asserts the inverse of;
  removing or rewriting it needs its own per-assertion coverage review.
* No product file is touched. See "Change scope".

Other measured, unfixed real/product-or-data failures present on **both** sides
and unchanged by this job, by exact count from the measured runs:

| file | failures |
|---|---:|
| `tests/test_provider_manifest_20261117.py` | 16 |
| `tests/test_mcp_surface_20261106.py` | 16 |
| `./test_review_queue_fixes_20261031.py` | 11 |
| `./test_dashboard_doctor_status_20261102.py` | 9 |
| `tests/test_mcp_bridge_surface_20261106.py` | 7 |
| `./test_dashboard_kind_colors_20261109.py` | 7 |
| `./test_bridge_characterisation_20261107.py` | 6 |
| `./test_hive_bus_routers_live_status_characterisation_20261105.py` | 5 |
| `./test_doctor_idle_capacity_20261103.py` | 5 |
| `./test_doctor_fleet_config_20261101_astra.py` | 5 |
| `tests/test_manifest_review_regressions_20261117.py` | 4 |
| `./test_review_queue_20261031.py` | 4 |
| `./test_hive_capacity.py` | 4 |
| `./test_app_characterisation_20261102.py` | 4 |
| `./test_freebuff_hive_profile_20261029.py` | 3 (`ProfileOnRealBusTests` — also flaky, above: 3 failed / 16 passed alone on both trees) |
| `./test_job_prefs_deps_20261017.py` | 2 (`job_codex_authorizations` table missing) |

…and the long tail of single- and few-failure files in the run logs. None of
them is a regression from this branch: the per-chunk failure sets are identical
to `main`.

## Verification performed

* Whole suite run serially, per chunk, on clean `main` (`032d4a01`) and on the
  branch — the measured tables above. Per-chunk failure sets compared with
  `comm`: **identical** for `tests/cp` (27 both), `tests/persistence_contract`
  (0 both, 97 passed / 198 skipped both) and `tests/*.py` (51 both).
* Root chunk (`./test_*.py`) run **twice per tree**, serially, quiet host:
  main `152 / 4 / 8076` then `146 / 4 / 8080`; branch `146 / 0 / 8079` then
  `142 / 0 / 8081`. **Zero branch-only failures across all four runs** — every
  id that failed on the branch also failed on main in the same round.
* The five stale files were run from `origin/main`'s copies on the main tree:
  the four non-retired ones give **4 collection errors** (0 tests run); the
  retired file alone gives **2 failed, 1 passed**.
* `test_mysql_characterisation_20261102.py` run serially on both trees:
  branch 53 passed / 2 xfailed, main 2 failed / 51 passed / 2 xfailed.
  `TestInitDefaultSchema` alone: 3 passed / 1 xfailed on branch, 2 failed / 1
  passed / 1 xfailed on main.
* `test_job_prefs_deps_20261017.py` run alone on both trees: **2 failed / 16
  passed** on each, with the same `no such table: job_codex_authorizations`
  error — a pre-existing failure, not flaky.
* **Each user of the RealBus cluster run alone on both trees**, identical
  outcome each time (see "The root chunk is not deterministic"):

  ```
  test_freebuff_hive_profile_20261029.py::ProfileOnRealBusTests  3 failed / 16 passed (both)
  test_freebuff_runtime_20261029.py                               7 passed (both)
  test_submit_dep_base_gate_20261107.py                           9 passed (both)
  test_base_branch_20261021.py::BaseBranchRoundTripTests          4 passed (both)
  test_review_record_bus.py                                       9 passed (both)
  test_claimed_provenance.py                                      1 failed / 13 passed (both)
  test_live_status_bus_20261102.py                                1 failed / 1 passed / 3 xfailed / 3 xpassed (both)
  ```

  So none of them is a branch regression; they are bus/port flakes that only
  fire inside a whole-suite root run.

**Not verified:** a fully-green default suite — the ~230 pre-existing failures
above (including the real circular import) remain and need separate product
jobs. Anything requiring a live MySQL DSN, DB2, or the fleet inventory is
skipped in this environment and is counted in the `skipped` column, not here.
The root-chunk absolute counts are host-dependent (at least ±15 per side, at
least 30 across a loaded-vs-quiet pair, with no code change), so only the
per-file delta is a stable claim.
