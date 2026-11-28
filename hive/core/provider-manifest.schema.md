# Provider manifest v1

`provider-manifest.toml` is the offline master overlay over `model-registry.toml`.
The registry loader and its legacy consumers remain unchanged. The bus reads
`HIVE_PROVIDER_MANIFEST`, defaulting to the adjacent repository manifest. A missing
file retains legacy selector behavior. Invalid or unreadable files hold plan claims;
ordinary claims retain legacy admission. Failures emit an error log and
`GET /v1/manifest` returns HTTP 503 with `health.status = "unavailable"`
(success responses have `health.status = "ok"`). The loader
never fetches the corpus, reads provider keys, or calls a provider.

Root `version = 1` is the schema version. One named table per id; quote ids that
contain dots or slashes. Unknown root, provider and model fields are rejected.

| Table | Fields | Type / meaning |
|---|---|---|
| `provider.<id>` | `endpoint` | String, public or private URL; no credentials |
| | `billing` | `local`, `free`, `subscription`, `metered` |
| | `concurrency_cap` | Nonnegative integer; zero means unavailable |
| | `plan`, `plan_lane` | Booleans; single-host grant and shared plan admission |
| | `quota_guard` | `none`, `minimax`, `deepseek_peak`, `mimo_budget`, `alibaba` |
| | `data_policy`, `family` | Strings, `unspecified` when inventory has no fact |
| | `selector_provider` | Canonical provider id; aliases share capacity, load and grants |
| | `key_ref` | Bare identifier, 1–48 characters: letter/underscore followed by letters, digits, underscores or hyphens; never key material |
| `model.<id>` | `provider`, `family` | Provider table id and reviewer-family identity |
| | `band` | Always present: S1 ≥ .80, S2 ≥ .70, S3 ≥ .60, otherwise S4 |
| | `lanes` | Array drawn from `code`, `review`, `bulk`, `hard`; empty means explicit-only |
| | `review_eligible` | Boolean; MiMo must be false and cannot have review lane |
| | `launch` | Worker role alias |
| | `serves` | Array of exact model/route aliases; case preserved for harness ids |
| | `corpus_leaf` | Array of public corpus ids, e.g. `aiand/qwen/qwen3.8-27b` |
| | `score` | Optional finite 0–1 corpus `agentic_score`, or `w_swe` when absent |
| | `price_in`, `price_out` | Optional nonnegative USD per million tokens, from the master model registry when matched; otherwise corpus economics and pricing catalog |
| | `source`, `source_generated_at` | Required source provenance and corpus generation date strings |
| | `override` | Optional inline `{ value = ..., reason = "..." }`; required for operator-declared strength/band/price |
| `grant.<host>` | `providers`, `models` | Arrays of exact ids; both must grant the route; plan providers have at most one host; Astra forbidden |
| `complexity.<tier>` | `author_band`, `reviewer_band` | Required S1–S4; tiers `light`, `standard`, `heavy`, `critical` |
| | `min_reviewers` | Positive integer; critical requires at least two |
| | `distinct_reviewer_family` | Must be true; author family is also excluded |

All provider fields are required. All model fields except `score`, `price_in`,
`price_out`, and `override` are required. When a model matches the master registry,
both prices must be present and agree with the registry; validation rejects drift.
The `source` field records corpus/strength provenance; registry prices take
precedence over corpus pricing. Unscored models remain S4 with source
`no_corpus_row`. No synthetic prices are assigned. Missing values may use the
legacy model-strength snapshot, reported as `model-strength.json_fallback` in
availability; an explicit `no_corpus_row` never silently promotes a model.
The seed uses two S1 reviewers for critical jobs (both are strong and at least
one is S1); existing approval floors and distinct-family requirements remain.
MiMo Pro has no automatic lanes; explicit-only launch is an operator choice.

Keys belong to the separately deployed, untracked `provider-keys` file, mode
0600. The bus never opens or serves it. Secret field names and key-shaped values
anywhere in the manifest are rejected, including inside an override. Errors do
not echo the offending input. Response telemetry is redacted independently.

Example (provider/model excerpt; the executable complete fixture with grants
and all four complexity tiers is `tests/fixtures/provider-manifest-min.toml`):

```toml
version = 1
[provider.mimo-plan]
endpoint = "https://api.xiaomimimo.com/v1"
billing = "subscription"
concurrency_cap = 1
plan = true
plan_lane = true
quota_guard = "mimo_budget"
data_policy = "unspecified"
selector_provider = "mimo-plan"
family = "xiaomi"
key_ref = "mimo_plan"

[model."mimo-v2.6-flash"]
provider = "mimo-plan"
family = "xiaomi"
band = "S4"
lanes = ["code", "bulk"]
review_eligible = false
launch = "mimo_flash"
serves = ["xiaomi/mimo-v2.6-flash", "mimo_flash"]
corpus_leaf = ["xiaomi/mimo-v2.6-flash"]
score = 0.329
source = "zoder/corpus/model_corpus.json"
source_generated_at = "2026-11-17"

[grant.cerberus]
providers = ["mimo-plan"]
models = ["mimo-v2.6-flash"]
```

## Worker fetch contract

* `GET /v1/manifest`: full tables `provider`, `model`, `grant`, `complexity`,
  integer `version`, SHA-256 `hash` of the exact file bytes.
* `GET /v1/manifest/host/{host}`: same schema restricted to the host's grants,
  plus normalized `host` and boolean `plan_lease_holder`. Unknown hosts get
  empty grants. Provider rows contain caps and plan flags. Complexity is shared.
* `GET /v1/route/availability?host=cerberus`: `version`, `hash`, `providers`;
  each provider has `selector_provider`, `enabled`, `capacity`, `in_flight`,
  `sources`, and nullable `reason`. Unknown telemetry providers are disabled
  with `unmapped_provider`.
* All three routes are read-only, anonymous under the existing bus network
  authorization policy. Responses include `ETag` and
  `Cache-Control: private, no-cache`. Send `If-None-Match` verbatim on polls;
  unchanged representations return HTTP 304 with no body. Host and availability
  ETags cover dynamic state as well as the file hash. Missing/invalid manifest
  returns 503 with a generic error. Workers should retain the last good view.
* `GET /v1/route/select` accepts `host` and optional `complexity_tier`; tier
  supplies the band for the requested lane. Existing `band` callers remain
  supported. `HIVE_ROUTE_SELECT` remains off by default.

Regenerate the bootstrap offline with
`python -m tools.seed_provider_manifest /path/to/zoder /path/to/fleet-ops/gitops/fleet/zoder-config`. The committed equivalence
inventory retains its historical evidence; refreshed corpus values supersede
its scores. Registry prices are validated alongside concurrency caps. Fleet-ops owns daily refresh and deployment. Worker fetch,
cache/refusal and worker-line integration are follow-up work.

## Opt-in rollout

Claim enforcement defaults off and requires `HIVE_PROVIDER_MANIFEST_GUARD=on`.
With this switch unset, claims and plan classification do not read the manifest.
Manifest routing requires both `HIVE_ROUTE_SELECT=on` and an explicit
`HIVE_PROVIDER_MANIFEST=/path/to/provider-manifest.toml`. The read-only manifest
and availability endpoints remain enabled independently of these switches.
With manifest routing enabled, a job without a complexity tier uses the standard
author band S2; an unrecognised tier falls back to the static ladder. The worker
loads the manifest once per selection attempt, before processing candidates.
When the selected file is absent, claim admission uses the live plan lease holder;
an empty `HIVE_PLAN_LANE_HOST` disables that lane restriction.
