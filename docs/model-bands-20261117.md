# Strength bands and parallel route selection — 2026-11-17

`HIVE_ROUTE_SELECT=off` is the default. `on` enables worker and control-plane reviewer selection.
Review counts, strength floors, distinct-family requirements, engine gates, circuit breakers,
claim guards and provider caps remain authoritative. A band is an equivalence class for routing,
not permission for an approval to count.

| Band | Default score | Snapshot examples |
| --- | --- | --- |
| S1 | >= 0.80 | deepseek-flash 0.864, gemini-4-argon 0.861, muse-wonder 0.860 |
| S2 | >= 0.70, < 0.80 | qwen38 0.763, Muse contributor 0.744, gemini-3.6-flash 0.777 |
| S3 | >= 0.60, < 0.70 | mimo-v2.6 variants 0.64–0.67, MiniMax-M3 0.648 |
| S4 | < 0.60 or unknown | All unscored models unless explicitly overridden |

Scores come from `HIVE_MODEL_STRENGTH`, otherwise `/etc/hive/model-strength.json` when
installed, otherwise the existing `~/.zoder/model-strength.json`. The dated test fixture preserves
the supplied scores without changing the older fixture used by review-policy tests. Snapshot
aliases, registry model keys and host role names resolve to the same score. Exact snapshot ids
retain case-sensitive distinctions used by the existing TokenLab/seat policy.

`HIVE_MODEL_BAND_EDGES='[0.80,0.70,0.60]'` changes the three decreasing thresholds.
`HIVE_MODEL_BANDS_FILE` points to an optional JSON object:

```json
{
  "tydeus-coder": "S2",
  "equivalent": [["qwen38", "muse-spark-1.3-contributor", "gemini-3.6-flash"]]
}
```

Explicit assignments win over scores, including through aliases. Equivalent groups inherit an
explicit member assignment; without one they use the weakest member's band. Conflicting
assignments are rejected. Neither this file nor band edges change review approval floors.

## Selection

1. Build routes from the model registry, fleet provider roles and reviewer roster, with ledger burn/saturation windows.
   Pricing entries alone do not prove a provider is enabled or a model is served.
2. Filter disabled providers, unserved models, excluded ids/providers, lane restrictions,
   exhausted provider or route capacity, quota windows, budgets and family conflicts.
   MiMo never reviews; Qwen and Alibaba are the same family for exclusion. Nemotron and
   roster `review_only` routes remain review-only. Review callers first apply every existing
   tier, first-pass, strength, opt-in, engine, family and budget gate.
3. Plan routes require a fresh lease with this host as holder. Missing lease support excludes
   them. Alibaba's registry concurrency cap remains 3. The shared plan-lane capacity is at most
   4, defaults to 3, and includes both Alibaba and MiMo. Selection cannot grant or renew a lease.
4. MiniMax uses the existing 5-hour/weekly budget verdict plus telemetry windows. DeepSeek
   peak hours (01–04 and 06–10 UTC, Monday–Friday) exclude bulk only. Monthly budget gates
   still apply. Contributor Muse has a maximum 150 RPM; MiMo daily remaining credits must
   be positive. Missing Muse RPM, MiMo credit or MiniMax quota measurements exclude that provider
   with an explicit unknown-state reason; stale telemetry never clears a quota hold.
5. Count claimed/running bus jobs by claimed provider and canonical model. Missing provider
   attribution is conservatively charged to every matching provider. Take the greater of
   measured jobs and ledger/telemetry load. Multiple models share their provider's capacity.
6. Rank the requested band by `(in_flight / capacity) / weight`, then registry cost, then a
   stable SHA-256 of job id, provider and route. `HIVE_ROUTE_WEIGHTS` is a JSON mapping of
   provider to positive weight; weights never increase capacity. Unknown costs sort last.
7. Only if that band has no available route, try successively stronger bands. Never select a
   weaker band. Worker retries exclude previously selected providers before escalating.

This is a read-only snapshot, not an atomic reservation. Concurrent callers can observe the
same headroom. Existing admission/claim guards must remain enabled; the endpoint creates no
claim key. Sequential selection with refreshed claimed jobs balances 12 jobs across four
three-slot equivalent providers and stops offering them when all are full.

## Availability and quota snapshot

`HIVE_ROUTE_STATE_FILE` is an optional local JSON snapshot produced by fleet operations.
It must be replaced atomically. This repository has no plan-lane lease service and no live
Muse RPM or MiMo credit collector; the adapter reads their published measurements.
An example shape (timestamps are Unix seconds; replace them with live values):

```json
{
  "expires_at": 1794930000,
  "providers": {
    "alibaba-plan": {
      "enabled": true,
      "served": ["qwen4-max", "qwen3.8-max", "glm-5.3"],
      "capacity": 3,
      "in_flight": 0,
      "models": {"qwen4-max": {"launch": "alibaba-plan-qwen4-max"}}
    },
    "meta": {
      "enabled": true,
      "served": ["muse-spark-1.3-contributor"],
      "capacity": 12,
      "rpm": 90,
      "rpm_cap": 150
    }
  },
  "plan_lease": {"holder": "worker-host", "expires_at": 1794930000, "capacity": 3, "in_flight": 0}
}
```

Provider entries also accept `blocked_until`, `weekly_spent`, `daily_remaining`, `plan` and
`lanes`. Per-model entries accept `launch` and `lanes`. Lane configuration can narrow existing
review-only restrictions, never widen them. Registry concurrency caps bound configured capacity.
Use the configured engine slot counts for local providers (TYDEUS 24, CERBERUS Glimmer 8).
The deployed fleet registry supplies enabled providers, served models, role permissions and
configured concurrency, including coding-only roles. Telemetry can narrow those restrictions; it
cannot enable a disabled fleet provider or exceed its configured cap. Without either a usable
fleet registry or fresh availability telemetry, coding routes are excluded and workers fall back
to their existing static ladder. Review selection retains its already-filtered roster when there is no
telemetry override; plan routes still require a verified lease. Telemetry publication and enabling
additional providers are deployment work, not performed by this code change.

## JSON API and consumers

`GET /v1/route/select?band=S2&lane=coding&author_family=&exclude=&job_id=j1&host=worker-host`

The read-only endpoint follows existing anonymous listing authorization, allowing worker and
orchestrator callers. `exclude` is a comma-separated list of route ids, model ids or providers;
`author_family` accepts comma-separated families. `host` identifies the intended execution host
for lease checking. It is not a lease authorization or grant. Invalid band/lane returns 422;
unreadable configuration returns 503.

```json
{
  "v": 1,
  "generated_at": 1794930000,
  "need_band": "S2",
  "lane": "coding",
  "candidates": [{
    "id": "tydeus-qwen38", "launch": "tydeus-coder", "model": "qwen38",
    "provider": "local-vllm", "family": "alibaba", "band": "S2",
    "in_flight": 6, "capacity": 24, "load_ratio": 0.25, "cost": 0
  }],
  "skipped": [{"id": "alibaba-plan-qwen4-max", "reason": "plan_lease_other_host"}]
}
```

Each candidate includes load, capacity, band, model, provider and launch identity. Skipped entries
carry a reason such as `provider_at_cap`, `plan_lease_unavailable`, `minimax_weekly_spent`,
`deepseek_peak_bulk`, `author_family` or an existing review gate code. A stronger available
route is reported as `lower_band_has_headroom` while a weaker band still has capacity.

Workers make a bounded three-second request, verify the selected launch against their own
model/provider configuration and retain explicit route pins. Failure, malformed response or an
empty/unlaunchable list uses the existing ladder. Chosen route, band, attempted providers and
up to twelve skipped explanations are written to the existing result's `route_selection` field;
claimed model/provider provenance continues to report the actual launch. Review decisions retain
`route`, add `route_band`, and preserve skipped reasons in `route_reasons`.

The out-of-repository `~/.claude/rules/bin/coding-route.py` is not changed. It can call this
endpoint with the same parameters and use `candidates[0].launch`, retaining its own guards and
static fallback. Its file is absent in this workspace; its additional private lane rules must
be represented in the deployment's `lanes` configuration before that consumer is enabled.

## Rollout

1. Install the current score snapshot and review the band/alias results with the feature off.
2. Publish fresh provider availability, capacity and quota telemetry; connect the separately
   deployed plan-lane lease holder/expiry. Confirm Alibaba exclusion reasons until that exists.
3. Query the endpoint without enabling consumers. Check provider load against bus claims,
   review family exclusions, spent MiniMax, peak DeepSeek bulk, and local engine capacities.
4. Enable one worker with `HIVE_ROUTE_SELECT=on`; inspect result provenance and actual usage.
5. Enable the reviewer loop after confirming floors/quorum and decision explanations; expand
   workers gradually. The required independent review remains a prerequisite to merge.
6. Update the external coding-route consumer separately using this contract. Roll back by
   setting `HIVE_ROUTE_SELECT=off`; no migrations or claim protocol changes are needed.

## Changed files

- `hive/core/model_bands.py`: score/alias bands and operator overrides.
- `hive/core/route_select.py`: shared selection, load accounting and availability/quota adapters.
- `hive/bus/routers/cp_routes.py`: read-only selection endpoint.
- `deploy/hive_worker.py`: opt-in bus selection, static fallback and result provenance.
- `hive/cp/reviewer.py`: selection after existing review gates and decision explanations.
- `hive/cp/runner.py`: bus job load and within-tick reservations passed to reviewer decisions.
- `test_model_bands_20261117.py`, `test_route_select_20261117.py`,
  `test_route_select_worker_20261117.py`, `tests/cp/test_model_band_selection_20261117.py`:
  new regression coverage.
- `tests/fixtures/model-strength-20261117.json`: dated score fixture.
- `test_auth_matrix_20261031.py`: selection endpoint added to the read contract check.
- `docs/API_REFERENCE.md`, `docs/AUTH_MATRIX.md`, and this document: API and rollout contract.

## Validation environment

Baseline: `origin/main` at `012469c04626795bc3688f7511c79304e12c7fed`, also the starting HEAD.
No commits or pushes were made. The baseline is an isolated export with copied Git metadata;
both final CP comparisons use the same four file shards covering the entire directory, with
the new CP file appended to the first shard. A full-directory single-process run was also
performed; it caught an awaited-cursor portability contract that was fixed before the final run. Root comparisons use identical existing test files plus the
new root regression files in the changed tree.

This sandbox denies loopback socket creation (`PermissionError: Operation not permitted`).
A standalone `aiosqlite.connect()` also hung because asyncio's cross-thread wakeups did not
wake its selector. Both runs used the same temporary wrapper that schedules a 1 ms periodic
asyncio callback; repository code and test assertions were not patched for this workaround.
Subprocess tests do not inherit that wrapper and can time out. Socket-dependent tests remain
failures, not skips or xfails. A first baseline export without Git metadata was discarded after
its config inventory test could not run `git ls-files`.

The initial new-module tests failed collection before implementation. The worker selection
regression failed against the static ladder before integration (2 passed, 1 failed). A later
five-hour MiniMax regression failed before the explicit empty-window exclusion and passed
afterward. The final focused routing and reviewer run has **82 passed**.

Not performed here: live fleet deployment, publishing RPM/credit telemetry, installing the
separately owned lease service, enabling the feature, editing the external coding-route script,
or the required independent pre-merge review. These remain rollout/orchestrator responsibilities.

Final comparison (no tests skipped or marked expected-failure for this change):

| Suite | Main passed | Main failed | Changed passed | Changed failed |
| --- | ---: | ---: | ---: | ---: |
| Entire `tests/cp` (same four file shards) | 5,845 | 191 | 5,853 | 190 |
| Root regression selection | 94 | 9 | 132 | 9 |

Both CP runs also passed 49 subtests; both root runs passed 30 subtests. Each run had one
warning. There are **zero new failing test IDs**. The one baseline-only failure was
`tests/cp/test_merge_ready_drain_20261111.py::test_a_merge_counts_as_drain_out_through_the_real_triggers`;
it passed in the changed tree and is not claimed as a fix from this work. The root failure sets,
including the failed subtest, are identical. The three previously noted `TestTargetSpelling`
cases did not fail in these runs.

The changed CP failures comprise 187 sandbox socket permission errors, two subprocess
timeouts, and the pre-existing `clean_merge_commit_unsupported` failure in
`test_an_unmerged_branch_is_not_settled`. An additional **17 endpoint/portability tests passed**
after fixing the cursor contract. All **45 new tests** pass (38 root, 7 CP); the focused run
including existing reviewer checks has 82 passes.

Root selection: `test_auth_matrix_20261031.py`, `test_api_contract_20261029.py`,
`test_model_registry.py`, `test_worker_provider_cooldown_20261115.py`,
`test_worker_minimax_author_gate_20261107.py`, `test_claimed_provenance.py`, plus the three
new root test files. Ruff checks for the new modules/tests and bus router, compilation checks,
and `git diff --check` pass. Existing unrelated lint findings in the reviewer file were left alone.
