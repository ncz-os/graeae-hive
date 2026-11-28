# B5: parallel test-run proof per repository

Punchlist B5. The verifier (`deploy/hive_worker.py`) runs each repository's
suite serially; xdist is only added when available
(`_verify_pytest_options`, line 9636: `-n min(4, cpus//2) --dist loadfile` when
`xdist` imports). Before any per-repo parallel setting is enabled in the suite
definition (`_VERIFY_SUITES`, line 9214), this proves it per repository with
measurements — not opinions.

## Method

- **Checkouts**: fresh clones of `main` made only for this job, kept in
  `~/scratch-b5/` (never an existing clone or build directory).
- **Suites**: exactly what `deploy/hive_worker.py` runs (the worker also adds
  `--junitxml=<file>` beside the workspace; that is omitted here because it
  does not change collection or results):
  - `graeae-hive`: `tests` = `python3 -m pytest -p no:cacheprovider tests` and
    `root` = `python3 -m pytest -p no:cacheprovider <root test_*.py files>`
  - `mnemos`: `tests` = `python3 -m pytest -p no:cacheprovider tests`
  - `fleet-ops`: `zeroclaw` = `python3 -m pytest -p no:cacheprovider gitops/zeroclaw/tests`
- **Modes**: serial, and parallel with the worker's own setting
  (`-n 4 --dist loadfile` on this 20-CPU host; the worker caps at 4).
  Each mode 3 times.
- **Comparison**: the SET of failing test ids (from each run's junit report),
  never just counts. Wall time recorded per run.
- **Host**: 20 CPUs, Python 3.14.4, pytest 9.1.1, xdist 3.8.0.
- **Harness**: `.hive/b5-runs/run_suite.sh` (committed so the proof is
  reproducible: `run_suite.sh <checkout> <tests|root|zeroclaw> <serial|parallel>
  <run_no> <output_dir>`). This doc is the deliverable; the raw measurement
  dumps (`.meta` / `.xml` / `.failed` files written beside the scratch
  checkout) are **not** committed — the distilled numbers above are the proof,
  and committing 170-failure execution dumps (or empty false-positive `.failed`
  markers from green runs) would only pollute history. `run_suite.sh` writes a
  `.failed` file only when a run actually produces failures.

## 1. fleet-ops — `zeroclaw` suite (PROVEN)

Clean checkout of `main` @ `bdb8fb90718b35d2c995bf36ad8f5464a4f26215`.
133 tests collected; 133 passed in every run.

| run | serial wall (s) | parallel wall (s) | failing-test set |
| --- | --- | --- | --- |
| 1 | 18.56 | 14.74 | ∅ |
| 2 | 17.01 | 15.78 | ∅ |
| 3 | 15.49 | 17.75 | ∅ |

- **Serial failing sets**: all three ∅ (133 passed, 0 failed).
- **Parallel failing sets**: all three ∅ (133 passed, 0 failed).
- **Identical across runs**: yes — the six sets are all empty and therefore
  identical.
- **Tests that only fail in parallel**: none.
- **Verdict**: deterministic in parallel; wall time is roughly flat (the 133
  tests are I/O-heavy, so 4 workers give no speedup), but parallel runs never
  change the result. **Parallel is safe and is enabled** (see Decision).

## 2. mnemos — `tests` suite (NOT MEASURABLE — left serial)

Clean checkout of `main` @ `144511105bf71e643e3e550a6969f5a95a107923`.

The `main` branch of mnemos contains **no files**: commit `144511105`
("work1") has an empty tree (`4b825dc642cb6eb9a060e54bf8d69288fbee4904`).
Verified on the bare repository (`git ls-tree -r --name-only main` is empty;
563 files live under `tests/` only on `master` @ `5bc22b690`).

Running the worker's suite definition (`python3 -m pytest -p
no:cacheprovider tests`) on the `main` checkout therefore collects **0
items** and exits 0 ("no tests ran") — identically in serial and parallel
(both are vacuously deterministic with ∅ failures).

| run | mode | collected | wall (s) | failing-test set |
| --- | --- | --- | --- | --- |
| 1 | serial | 0 | 0.05 | ∅ |
| 2 | serial | 0 | 0.05 | ∅ |
| 3 | serial | 0 | 0.05 | ∅ |
| 1 | parallel | 0 | 0.06 | ∅ |
| 2 | parallel | 0 | 0.06 | ∅ |
| 3 | parallel | 0 | 0.06 | ∅ |

- **Serial vs parallel failing sets**: both ∅; identical across all six runs.
- **Tests that only fail in parallel**: none (no tests ran).
- **Verdict**: `main` is an empty tree, so there is no measured non-empty suite
  to parallelize. The `master` checkout (`5bc22b690`) has 563 `tests/` files
  but is **not** the `main` tree this proof is for; measuring it would prove
  the wrong tree. **Parallel is NOT enabled for mnemos**: "do not enable
  parallelism anywhere that is not proven" applies — there is nothing proven.

## 3. graeae-hive — `tests` suite (NOT PROVEN — collection conflict)

Clean checkout of `main` @ `fb68d53729138d4030448d156a0d0d87fac71643`.
`tests/` collects 10,183 items.

| run | mode | wall (s) | failing-test set |
| --- | --- | --- | --- |
| 1 | serial | 287.05 | 98 failures (baseline S_tests) |
| 2 | serial | 285.35 | 98 failures — **identical** to S_tests |
| 3 | serial | 298.31 | 98 failures — **identical** to S_tests |
| 1 | parallel | 4.95 | **0 tests executed** — collection abort |
| 2 | parallel | 6.52 | **0 tests executed** — collection abort (same) |
| 3 | parallel | 7.40 | **0 tests executed** — collection abort (same) |

Parallel runs never execute any test. Every parallel run dies with
`ERROR collecting gwN — Different tests were collected between gw0 and gwN`
(xdist's cross-worker consistency check). The divergence is in
`tests/test_worker_gate_load_20261107.py::test_hard_marker_blocks_everything`:
it is parametrized over `("kernel", f"{os.getpid()}\nhard\n")`, so the param
string embeds the **process id of the worker collecting it**. Each xdist
worker (gw0..gw3) is a different process, so each collects a different test id
(`...[kernel-<pid>\n...]`). The failing set is therefore not "98 failures"
but the 3 collection-error nodes (`gw1`, `gw2`, `gw3`), identical across the
three parallel runs — but it is a **total measurement failure**, not a
deterministic result comparable to serial.

- **Serial failing sets**: identical across runs (98 stable pre-existing
  failures on this host — dashboard render, CP submit/seat-mode, etc.).
- **Parallel failing sets**: identical across parallel runs, but they measure
  nothing (empty tree of executed tests).
- **Tests that only fail in parallel**: every test in the suite fails to run
  in parallel mode; the likely shared-state cause is not shared state at all —
  it is a **process-id-derived parametrization at collection time**
  (`os.getpid()` in `tests/test_worker_gate_load_20261107.py` line 189), which
  makes xdist see different test sets per worker.
- **Verdict**: **not deterministic, not provable** — xdist aborts before
  running anything. Parallel is left off.

## 4. graeae-hive — `root` suite (NOT PROVEN — parallel-only failures)

Root-level `test_*.py` files (~160 files, 8,644 items collected).

| run | mode | wall (s) | failing-test set |
| --- | --- | --- | --- |
| 1 | serial | 567.73 | 168 failures (baseline S_root) |
| 2 | serial | 429.56 | 168 failures — **identical** to S_root |
| 3 | serial | 425.40 | 168 failures — **identical** to S_root |
| 1 | parallel | 111.14 | 171 failures — S_root ∪ {A,B,C} |
| 2 | parallel | 112.68 | 172 failures — S_root ∪ {A,B,C,D,E} |
| 3 | parallel | 109.52 | 171 failures — S_root ∪ {A,B,C,D,E minus one} |

All parallel runs contain the entire serial failure set; nothing fails only in
serial. But five tests fail **only in parallel** (A–E):

| parallel-only failing test | observed error |
| --- | --- |
| `test_defect_fixes.PersistenceTests::test_job_list_result_projection_is_opt_in_without_breaking_default` | `sqlite3.OperationalError: no such table: job_codex_authorizations` (failed 3/3 parallel runs) |
| `test_claimed_provenance.ClaimedProvenanceTests::test_patch_persists_and_is_returned_by_get_and_list` | `sqlite3.OperationalError: no such table: job_codex_authorizations` (2/3) |
| `test_job_prefs_deps_20261017.PreferencePersistenceTests::test_list_jobs_endpoint_returns_preferences` | `sqlite3.OperationalError: no such table: job_codex_authorizations` (2/3) |
| `test_job_prefs_deps_20261017.PreferencePersistenceTests::test_list_jobs_status_filter_returns_only_matching_rows` | `sqlite3.OperationalError: no such table: job_codex_authorizations` (2/3) |
| `test_app_characterisation_20261102::test_lifespan_repo_close_is_called_even_when_hydrate_fails` | one parallel run (1/3) |

- **Serial failing sets**: identical across runs (168 stable failures).
- **Parallel failing sets**: **NOT identical** to each other (171 vs 172 vs
  171) and **NOT identical** to the serial set — they are strict supersets.
- **Tests that only fail in parallel**: the five above.
- **Likely shared-state cause**: these are all SQLite persistence tests that
  build a fresh `SqliteHiveRepository` and `init(agent_bus.SCHEMA)`. Under
  xdist they share one host filesystem, and the failures point at
  `no such table: job_codex_authorizations` — the shared SQLite state /
  temporary-directory isolation is being lost between concurrently running
  workers (shared temp paths / database-file state leaking across parallel
  test processes). The fact that the errors appear nondeterministically
  (2/3, 3/3, 1/3 across runs) confirms shared-state interference, not a
  deterministic code bug.
- **Verdict**: **not deterministic** — parallel introduces failures that do
  not exist in serial, and those failures vary run-to-run. Parallel is left
  off.

## Decision per repository

| repo | deterministic in parallel? | parallel enabled in suite definition? | reason |
| --- | --- | --- | --- |
| fleet-ops | **yes** — 6/6 runs, ∅ failures | **yes** — explicit suite entry `("zeroclaw_parallel", ...)` in `_VERIFY_SUITES` | measured identical failure sets across serial and parallel; 133/133 always |
| mnemos | **not measurable** — `main` is an empty tree (0 tests) | **no** — left serial | nothing to prove; enabling parallelism for an unmeasured tree is forbidden |
| graeae-hive (`tests`) | **no** — xdist collection abort (`Different tests were collected between gw0 and gwN`) caused by `os.getpid()`-derived param in `tests/test_worker_gate_load_20261107.py` | **no** — left serial | parallel never runs any test; not a measurement, just a crash |
| graeae-hive (`root`) | **no** — parallel-only failures in 5 SQLite persistence tests; parallel sets differ from each other and from serial | **no** — left serial | shared SQLite/state interference between parallel workers |

### Implementation (fleet-ops only)

`deploy/hive_worker.py` gains one explicit suite entry for the proven repo:

```python
"fleet-ops": [
    ("zeroclaw", _PYTEST_ROOT + ["gitops/zeroclaw/tests"]),
    ("zeroclaw_parallel", _PYTEST_ROOT + ["gitops/zeroclaw/tests", "-n", "4", "--dist", "loadfile"]),
],
```

The other two repos keep their serial entries untouched. Because
`_VERIFY_SUITES` changed, `SUITES_FINGERPRINT` (`_suites_fingerprint`,
line 9375) changes automatically — every cached base/head measurement is
invalidated, which is the intended safeguard (stale counts can never read as
"not worse"). A worker that sees xdist missing still applies its global
`_verify_pytest_options` to both entries, so the behavior is additive, not
destructive.

A regression test (`tests/test_xdist_proof_b5_20261121.py`) pins:
- the fleet-ops parallel entry exists with the measured argv;
- the mnemos and graeae-hive entries remain exactly serial;
- `_verify_pytest_options` still adds `-n 4 --dist loadfile` when xdist is
  available (the worker's own parallel setting that this proof measured).

**Counts summary**: fleet-ops 133 tests × 6 runs all green; mnemos 0 tests ×
6 runs (empty tree); graeae-hive `tests` 10,183 items serial (98 failed × 3
identical) / parallel 0 executed (collection abort × 3 identical); graeae-hive
`root` 8,644 items serial (168 failed × 3 identical) / parallel 171–172
failed (superset with 5 parallel-only SQLite-state failures).
