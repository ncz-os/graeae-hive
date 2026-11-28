# Storage and workstation watcher validation — 2026-11-17

Implemented in the prepared clone. No commits, pushes, remote messages, or deployments.

## Results

- New behavioral regressions: **20 failed before, 20 passed after**. The same tests were copied into an untouched source archive for the before run.
- Full requested scope, including all `tests/cp`, all dashboard tests, root watcher tests, root host characterization tests, and the root authorization matrix: **6,167 passed, 219 failed, 3 xfailed**; **69 passing subtests**. All 20 new tests are included in this full run.
- Every final failure reproduced on unchanged baseline code. 218 reproduced in the failed-case baseline run. The remaining `test_mergetrain_settle_20261111.py::test_an_unmerged_branch_is_not_settled` passes alone on both versions, but fails on baseline after `test_merge_lane_lease_20261116.py` (19 pass, 1 fail), due to retained clean-merge cache state.
- Many failures require localhost sockets, which this sandbox denies (`PermissionError: Operation not permitted`). The baseline also has older dashboard assertions and the known authorization/target-spelling failures. No unrelated production fixes were made.
- Python compilation, JavaScript syntax, new probe/test lint, plist parsing, and `git diff --check` passed.

Full-suite command:

```sh
PYTHONPATH=/tmp/hive-test-support:$PWD python -m pytest \
  tests/cp test_dashboard_*.py tests/test_dashboard*.py test_watcher_*.py \
  test_cp_hosts_characterisation_20261107.py test_auth_matrix_20261031.py \
  -n 4 --dist loadfile --timeout=30 --tb=short -ra \
  --junitxml=/tmp/storage-final.xml
```

The temporary `sitecustomize.py` in `/tmp/hive-test-support` schedules a 0.0001-second
asyncio wakeup for each event-loop iteration. This lets aiosqlite complete when the
sandbox denies socketpair thread notifications. It changes no repository code,
database behavior, assertions, or socket permissions. Initial stalled runs were stopped.

Session evidence: `/tmp/all-new-before.log`, `/tmp/focused-final.log`,
`/tmp/storage-final.log`, `/tmp/storage-final.xml`,
`/tmp/storage-baseline-failures.log`, and `/tmp/storage-baseline-order.log`.

## Deployment and fixture limits

Deployment instructions are in `storage-workstation-watchers.md`; the launchd template
requires the actual bus URL and installed Python path. No host was changed from this
network-isolated workspace. The two storage captures are copied verbatim from the
operator inputs. Process fixtures are representative sanitized ps/tmux records;
a real STUDIO capture and live verification remain to be performed on that host.
The operator's no-commit instruction takes precedence over the request for separate commits.

## Files changed

- `config/studio-processes.json`
- `dashboard.html`
- `docs/launchd/com.ncz.hive-system-watcher.plist`
- `docs/storage-watchers-validation.md`
- `docs/storage-workstation-watchers.md`
- `hive/bus/routers/agents.py`
- `hive/watchers/__init__.py`
- `hive/watchers/process_probe.py`
- `hive/watchers/storage_probe.py`
- `pyproject.toml`
- `static/dashboard.css`
- `static/dashboard.js`
- `system_watcher.py`
- `tests/cp/test_dashboard_special_hosts_20261117.py`
- `tests/cp/test_storage_host_feed_20261117.py`
- `tests/cp/test_watcher_plugins_20261117.py`
- `tests/fixtures/processes/ps.txt`
- `tests/fixtures/processes/tmux.txt`
- `tests/fixtures/storage/argonas.txt`
- `tests/fixtures/storage/argonas2.txt`
