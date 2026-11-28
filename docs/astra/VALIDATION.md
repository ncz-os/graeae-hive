# Validation record — 2026-11-06 UTC

Base commit: `1ac84c9529a78047ae9b3012228eed6d73514dec`.
Branch: `hv/astra-doctor-final-20261106`. Changes remain uncommitted because
`.git` is mounted read-only by the session permission profile.

## Test environment

Python 3.13. The system interpreter's MCP 1.26.0 does not meet this repository's
`mcp>=2,<3` requirement. Dependencies were installed into a checkout-local
`.astra-test-deps` directory, not into the system environment:

```
python3 -m pip install --target .astra-test-deps --no-deps 'mcp>=2,<3'
python3 -m pip install --target .astra-test-deps 'mcp-types==2.3.0' 'httpx2>=2.10.0'
```

Resolved MCP 2.3.0, mcp-types 2.3.0 and httpx2 2.16.0. Subsequent test commands
prefixed `PYTHONPATH` with this local directory. No production access is needed.
Local test/dependency directories are disposable and are not deliverables.

`--basetemp` moves pytest-created fixtures into this checkout because `/tmp`
was at its inode limit. `-o addopts=` removes the repository's second `-q`
so pytest prints an explicit final count. No test selection was excluded from
the full-suite commands.

## Results

- Initial `python3 -m pytest -q tests`: exit 0 (before modifications).
- Final `python3 -m pytest -o addopts= -q tests --basetemp=.astra-tests-tmp`
  with the local dependency path: **1556 passed, 52 skipped, 1 xfailed,
  19 subtests passed**, 99.04 seconds. Skips/xfail are the suite's existing
  declarations, not newly added suppressions.
- Changed live-executor/registry regression tests: **48 passed**, 15.56 seconds.
- API/schema, auth matrix and pagination contract tests after documenting the
  questions endpoint and incrementing the pinned route count: **43 passed,
  29 subtests passed**, 2.02 seconds (two websocket deprecation warnings).
- Changed Python files: `ruff check` **passes**.
- Repository-wide `ruff check . --extend-exclude '.astra-*'`: **195 findings**
  in unchanged files, 87 advertised as automatically fixable. No lint rules
  were disabled. Generated temporary/dependency trees were excluded.
- `git diff --check`: **passes**.

Final full root suite, with the same local dependency path:

```
python3 -m pytest -o addopts= -q test_*.py --basetemp=.astra-root-test-tmp
```

**5584 passed, 1 failed, 9 skipped, 23 xfailed, 247 subtests passed**, 343.08
seconds. The sole failure is the explicitly permitted
`test_doctor_supervisor_20261103.py::test_dashboard_doctor_card_shows_the_supervisor_with_text_only`
(`KeyError: 'text'`). The other permitted failure did not fail in this run.
Two warnings are existing websocket deprecations. No other test failures remain.

The API-reference, authorization-matrix and pagination drift introduced by the
new endpoint was corrected; the matrix's pinned route count is now 59.
Disposable `.astra-*` dependency/test directories were removed after validation.

## Red-to-green evidence

New regression tests were run before implementation:

- Terminal verifier children, retry backoff/cap, retry idempotency and history:
  initially 10 failures. Partial-listing persistence then exposed a further
  failure; bus `ended_at` and full-SHA worker instructions each exposed another.
  All pass after fixes.
- Questions endpoint: initial HTTP 404; passes after registration/implementation.
- Cross-loop timeout questions: initially dropped; reviewer/verifier timeout
  cases pass after preserving the decision and question text.
- Merge secret gate: initially two unsafe-CAS tests and missing scanner test
  failed; all pass with the gate.
- Deploy adapter: seven initial missing-handler/module failures; simulated
  rollback, approval expiry and window tests pass. HEAD-drift test failed
  before the execution-time HEAD check and passes afterward.
- Retirement gate: initial missing-module collection failure; explicit-switch,
  freshness, completeness and missing-handler tests now pass.

No tests prove complete remediation parity, production restart orchestration,
or a fully lifecycle-derived dashboard. See the acceptance ledger in HANDOFF.md.
