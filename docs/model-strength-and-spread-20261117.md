# Model strength and usage spread — 2026-11-17

This is a versioned data proposal for the band selector. It changes no router, registry, account, quota, or deployment. The orchestrator owns commit and review. No paid evaluation calls were made.

## Consumer contract

Both JSON documents use `schema_version: 1` and `as_of: 2026-11-17`. `models` and `providers` are arrays sorted by exact `id`. Every registry model key resolves through `registry_keys` or `registry_exclusions`; wildcard pricing rows are explicitly excluded. All named roster and configured text-model identities are represented. Provider identifiers include aliases and historical entries; they are not independent accounts or extra capacity.

Band intervals are S1 [0.80, 1], S2 [0.70, 0.80), S3 [0.60, 0.70), and S4 [0, 0.60). The strength field is the fleet composite, not SWE-bench percent divided by 100. The calibration formula was not available. Unknown strength and band are null, with an explicit reason and empty automatic roles. Public benchmark results alone do not justify inventing a composite score.

Lookup exact model IDs and aliases before any case folding. `DeepSeek-V4.1-Flash` (TokenLab, 0.864) and `deepseek-v4.1-flash` (Freebuff harness, 0.71) are intentionally distinct. Ambiguous case-insensitive lookups must fail closed. Resolve provider aliases through `quota_group`/`inherits_limits_from`; enforce both route and group caps atomically. Do not sum them. A null provider cap is unknown, not unlimited. Numeric proposed admission caps are labelled as policy, not vendor guarantees.

`roles_allowed` denotes score-qualified capability, not authorization. Apply roster restrictions, author-family exclusion, opt-in gates, host ownership, current quotas and budgets as well. Unknown author family blocks automatic review. Qwen and Arete are `alibaba`; GLM is `zhipu`, even on Alibaba. Gemma and Gemini share `google`; local Glimmer and hosted Muse share `meta`. MiMo never reviews. All Codex entries retain the existing operator-only roster restriction; Astra always needs explicit authorization. Anthropic seat review remains explicit-only. NVIDIA entries remain backup-review-only.

`equivalence_group_id` identifies the score band; `equivalence_groups` adds the lane. Equivalence is provisional admission eligibility, not a claim of identical performance. Relative cost factors use a declared reference workload (1M uncached input + 1M output) and the cheapest verified metered price within the lane/band. This is deliberately not a forecast of per-task spend. Plans, local hardware, unknown prices and credit conversions have null factors. Compute actual expected cost from measured input, output, cache hit and reasoning-token usage before dispatch.

## Equivalence table by lane

### Coding

| Band | Models (strength) | Basis / use |
|---|---|---|
| S1 | `claude-sonnet-5-5` (0.86), `deepseek-flash` (0.864), `deepseek-v4-flash` (0.864), `gemini-4-argon` (0.861), `muse-wonder-1.0` (0.86) | Frontier floor; strong review only here. |
| S2 | `gemini-3.6-flash` (0.777), `muse-spark-1.3-contributor` (0.744), `qwen38` (0.763) | Routine coding and standard review; never substitute for S1. |
| S3 | `MiniMax-M3` (0.648), `mimo-v2.6-flash` (0.642), `mimo-v2.6-pro` (0.666), `zai-org/glm-5.3` (0.669) | Bounded coding/bulk or standard review when task floor permits. |
| S4 | None with supported eligibility | Light review and simple bulk only; no hard coding. |

### Bulk

| Band | Models (strength) | Basis / use |
|---|---|---|
| S1 | `claude-sonnet-5-5` (0.86), `deepseek-flash` (0.864), `deepseek-v4-flash` (0.864), `gemini-4-argon` (0.861), `muse-wonder-1.0` (0.86) | Frontier floor; strong review only here. |
| S2 | `gemini-3.6-flash` (0.777), `muse-spark-1.3-contributor` (0.744), `qwen38` (0.763) | Routine coding and standard review; never substitute for S1. |
| S3 | `MiniMax-M3` (0.648), `mimo-v2.6-flash` (0.642), `mimo-v2.6-pro` (0.666), `zai-org/glm-5.3` (0.669) | Bounded coding/bulk or standard review when task floor permits. |
| S4 | `MiniMax-M3.1-Flash` (0.574), `gpt-oss-20b` (0.5) | Light review and simple bulk only; no hard coding. |

### Hard

| Band | Models (strength) | Basis / use |
|---|---|---|
| S1 | `claude-sonnet-5-5` (0.86), `deepseek-flash` (0.864), `deepseek-v4-flash` (0.864), `gemini-4-argon` (0.861), `muse-wonder-1.0` (0.86) | Frontier floor; strong review only here. |
| S2 | None with supported eligibility | Routine coding and standard review; never substitute for S1. |
| S3 | None with supported eligibility | Bounded coding/bulk or standard review when task floor permits. |
| S4 | None with supported eligibility | Light review and simple bulk only; no hard coding. |

### Review

| Band | Models (strength) | Basis / use |
|---|---|---|
| S1 | `DeepSeek-V4.1-Flash` (0.864), `claude-sonnet-5-5` (0.86), `deepseek-flash` (0.864), `deepseek-v4-flash` (0.864), `gemini-4-argon` (0.861), `muse-wonder-1.0` (0.86) | Frontier floor; strong review only here. |
| S2 | `Qwen3.8-27B` (0.763), `deepseek-v4.1-flash` (0.71), `gemini-3.6-flash` (0.777), `muse-spark-1.3-contributor` (0.744), `qwen38` (0.763) | Routine coding and standard review; never substitute for S1. |
| S3 | `MiniMax-M3` (0.648), `nvidia/nemotron-3-ultra-550b-a55b` (0.69), `zai-org/glm-5.3` (0.669) | Bounded coding/bulk or standard review when task floor permits. |
| S4 | `Gemma-4-31B-IT` (0.449), `MiniMax-M3.1-Flash` (0.574), `gemma4-31b` (0.449, retired 2026-11-20: not selectable), `gpt-oss-20b` (0.5), `tydeus-reviewer` (0.431) | Light review and simple bulk only; no hard coding. |

Unclassified models have **no automatic lane allocation**: `DeepSeek-V4-Flash`, `amazon.nova-lite-v1:0`, `amazon.nova-micro-v1:0`, `amazon.nova-pro-v1:0`, `clarke-1.0`, `claude-haiku-4-5`, `claude-haiku-5-5`, `claude-opus-4-6`, `claude-opus-4-7`, `claude-opus-5-5`, `claude-sonnet-4-6`, `claude-sonnet-4-7`, `deepseek-v4-pro`, `devstral-small-2`, `gemini-2.5-flash`, `gemini-2.5-flash-lite`, `gemini-3.1-pro`, `gemini-3.8-flash`, `gemini-3.8-flash-high`, `gemini-3.8-flash-low`, `gemini-3.8-flash-medium`, `glm-3.5-90`, `gpt-5.4-nano`, `gpt-5.5`, `gpt-5.5-pro`, `gpt-6-astra`, `gpt-6-luna`, `gpt-6-sol`, `gpt-6.1-terra`, `gpt-oss-120b`, `grok-4.1-fast`, `grok-4.20`, `grok-4.3`, `grok-4.7`, `hal-1.0`, `kimi-k2.6`, `llama-3.1-8b-instant`, `llama-3.3-70b-versatile`, `llama-4-scout-17b`, `muse-ember-1.0`, `muse-glimmer-30b`, `nvidia/nemotron-35`, `o3`, `o4-mini`, `qwen2.5-coder-32b`, `qwen3-32b`, `qwen3.8-flash`, `qwen3.8-max`, `qwen4-max`, `sonar`, `sonar-pro`, `stepfun-3.5`, `tycho-1.0`.

The direct legacy ID `deepseek-v4-flash` inherits 0.864 from `deepseek-flash` because current provider documentation verifies identical served weights. TokenLab `DeepSeek-V4-Flash` remains unscored older weights.

Glimmer is correctly inventoried as CERBERUS's current model, but no defensible strength score was supplied. The stale config alias mapping CERBERUS to GPT-OSS must not import GPT-OSS's score into Glimmer. `qwen38` is an operator-approved deployed-route score; the Arete SFT and base hosted Qwen still need a paired comparison.

## Spread policy

Use local capacity first within the required band and lane. Once local capacity is occupied, rotate by weighted deficit across eligible same-band providers. Keep separate counters by lane and band; a cheaper lower-band provider never inherits higher-band work to satisfy a percentage. Renormalize positive weights after family, quota, health and budget filtering. If no eligible candidate remains, queue the work. Zero-share providers are inventory or explicit reserves, not a hidden fallback ladder.

These percentages are starting planning weights, not measured capacity-optimal shares. Local share is not a ceiling: idle qualified local capacity takes work even above target. The observed local fraction supports a roughly 70% planning prior for routine work. The remaining bulk allocation deliberately uses sunk subscriptions; hard work uses the cheapest supported S1 route while retaining two other families. The exact capacity clipping formula and missing inputs are in `spread_policy.capacity_derivation`.

| Provider / shared route | Coding | Bulk | Hard | Review (mixed demand) |
|---|---:|---:|---:|---:|
| alibaba-plan | 0% | 10% | 0% | 10% |
| deepseek-direct | 0% | 0% | 60% | 5% |
| google-gemini-argon | 0% | 0% | 30% | 5% |
| google-gemini-flash | 5% | 0% | 0% | 0% |
| meta-muse-wonder | 0% | 0% | 10% | 5% |
| mimo | 0% | 15% | 0% | 0% |
| muse-contributor | 25% | 5% | 0% | 25% |
| nvidia-eih | 0% | 0% | 0% | 10% |
| tydeus-coder | 70% | 70% | 0% | 30% |
| tydeus-reviewer | 0% | 0% | 0% | 10% |
| All other inventoried providers | 0% | 0% | 0% | 0% |

The review column assumes a mixture of light, standard and strong tasks; it is not a strong-review allocation. The strong subqueue is S1 only: DeepSeek direct 50%, Gemini Argon 30%, Muse Wonder 20%, then filtered by author family and remaining budgets. For Qwen-authored work, remove local Qwen and hosted Qwen before renormalizing. Gemma can take light reviews only. Alibaba GLM may review Qwen because the family is zhipu. Freebuff's current Flash seat is S2, so it cannot consume an S1 review slot.

Plan providers run on one designated host per account with a shared cap across all models. Alibaba's enforced cap is **3**, matching the registry; the operator/public 3–4 range does not authorize raising it to 4. Its configured per-route RPM of 20 is not additive across hosts. MiniMax's proposed shared cap is 1 across M3 and M3.1; its weekly quota is spent until **2026-11-20 00:03 UTC**. After that timestamp require fresh positive quota telemetry, including the rolling 5-hour window. Until then its share is zero. After verified reset, the S3 bulk remote pool can start MiMo 50%, Alibaba GLM 30%, MiniMax M3 20%; M3.1-Flash remains S4.

MiMo's 132B annual credits are not 132B tokens. `MIMO_DAILY_CREDIT_BUDGET` is required and its observed value is unknown. A proposed non-leap-year starting pace is floor(132,000,000,000 / 365) = **361,643,835 credits/day**, further clipped by actual remaining credits divided by days to expiry. No admission until the setting and balance are available. MiMo gets no reviewer work. Alibaba plan price, purchased credits, anniversary and remaining balance are unknown; do not infer entitlement from a public tier.

DeepSeek bulk, if explicitly allocated surplus S1 bulk work, runs off-peak only. Default bulk share is zero to protect its **$100/month ceiling**. Peak is 2× during 01:00–04:00 and 06:00–10:00 UTC Monday–Friday, excluding Chinese public holidays; without a verified holiday calendar use the conservative weekday schedule. Hard/review work may use peak pricing only after cost admission. The public Flash rate is now **$0.15 input / $0.60 output / $0.003 cached input per MTok** off-peak. Do not budget using the older registry rates.

Keep total actual spend strictly below **$200/week**, including allocated subscription charges. Reserve estimated cost before dispatch and reconcile reported usage afterwards. Read existing daily/monthly guards too: local zoder config reports $25/day and $100/month, but their account scope is not established here; do not repurpose these as a fleet-wide budget. Missing ledger balances or token estimates block metered admission. Counts alone cannot demonstrate affordability. AI Studio credit and prepaid Arcee balance are finite and currently unknown.

Muse Contributor has an operator-declared shared team/model limit of **150 RPM / 3M TPM**; retain a conservative fleet concurrency policy of 12, because roster concurrency 30 previously burst that limit. Wonder is a separate model bucket. TokenLab's **20 RPM and $10/30 days** are shared fleet allowances, not per-host grants; apply the local config's more restrictive per-route limits too. EIH is free but 503-prone; release leases and open the existing circuit breaker on overload rather than chase its nominal capacity.

Reserve Freebuff frontier allowance for the day's heaviest cross-family reviews: **one call per model per provider day**, with an atomic reservation. The current frontier catalog, reset timezone and supported harness scores are unknown, so its percentage stays zero. Do not label the known S2 Flash seat frontier. Codex and Anthropic explicit seats similarly have no automatic target.

**Stop rule:** 401, 403, a ban, or a spent-quota 429 means skip, alert, and zero retries. Do not rotate credentials or hosts to evade a shared limit. Rate-limit 429 means release/defer according to Retry-After; an unclassified 429 stays skipped pending classification. A 503 means overload/unavailability, not proof of spent credits: release the slot, use bounded existing circuit-breaker recovery, and select only another healthy eligible same-band route.

## Worked 24-hour example

The supplied counters total **193,707 calls**. They contain no lane mix, token totals, latency, author-family distribution, account balances, or calls per task. Thus the actual feasible optimal share is **null**, not a uniquely computable percentage. The following is a fully specified desired allocation assuming 40% coding, 50% bulk, 5% hard and 5% mixed review, one call per task for arithmetic, and sufficient eligible capacity. These are proposed assumptions, not measurements. A real agentic task often makes many calls; production weighting should use task and token counters separately.

| Provider | Observed calls | Observed share | Desired share | Desired calls | Change |
|---|---:|---:|---:|---:|---:|
| alibaba-plan | 7 | 0.0036% | 5.50% | 10,654 | +10,647 |
| deepseek-direct | 33,700 | 17.3974% | 3.25% | 6,295 | -27,405 |
| google-gemini-argon | 0 | 0.0000% | 1.75% | 3,390 | +3,390 |
| google-gemini-flash | 0 | 0.0000% | 2.00% | 3,874 | +3,874 |
| meta-muse-wonder | 0 | 0.0000% | 0.75% | 1,453 | +1,453 |
| mimo | 0 | 0.0000% | 7.50% | 14,528 | +14,528 |
| minimax | 0 | 0.0000% | 0.00% | 0 | +0 |
| muse-contributor | 25,000 | 12.9061% | 13.75% | 26,635 | +1,635 |
| nvidia-eih | 0 | 0.0000% | 0.50% | 969 | +969 |
| tydeus-coder | 135,000 | 69.6929% | 64.50% | 124,941 | -10,059 |
| tydeus-reviewer | 0 | 0.0000% | 0.50% | 968 | +968 |

Desired provider share = sum(lane fraction × lane provider share); integer calls use largest-remainder allocation with provider-ID tie breaking. The desired counts sum to 193,707. DeepSeek falls by 27,405 calls; Alibaba rises by 10,647; MiMo rises by 14,528 once enabled. MiniMax stays at zero. Local capacity remains first: the illustrated decline in local fraction is workload-mix arithmetic, not an instruction to idle TYDEUS.

Apply feasibility **before** pursuing those counts. For example, Alibaba's 10,654 calls/day at shared concurrency 3 needs mean occupied request time no greater than 3×86,400/10,654 ≈ 24.33 seconds, even before quota and RPM clipping. MiMo's 14,528 calls/day at proposed concurrency 1 needs ≈5.95 seconds and an average no greater than 361,643,835/14,528 ≈24,892.89 credits/call at the suggested daily pace. Neither latency nor credits/call is known. The desired table therefore must not be deployed as unconditional call quotas. Today, missing MiMo settings/balances keep its effective share at zero; queue or redistribute eligible same-band work after local admission rather than sending paid calls blindly.

## Evidence, provenance and conflicts

All public sources below were retrieved on **2026-11-17**. Repository facts are reported snapshots, not fresh account measurements. Every score evidence item contains its own source/date/status in JSON.

| Source | What it establishes | Limits |
|---|---|---|
| Operator directive, 2026-11-17 | Twelve required strength scores; budget ceilings; MiniMax spent-until; local identities and plan rules | Authoritative fleet policy, not independent benchmark verification |
| [Strength fixture](../tests/fixtures/model-strength.json), generated 2026-11-07 | Additional fleet scores and quoted SWE/Elo fields | Stale Muse 0.339 and CERBERUS alias superseded; raw Elo values not reproduced on current leaderboard |
| [Registry](../hive/core/model-registry.toml), read 2026-11-17 | Model keys, reported prices, Alibaba cap 3, local role pool | Reported prices are not verified current invoices; plan prices are ranking figures |
| [Roster](../hive/core/reviewer-roster.json) and [review policy notes](REVIEW_QUEUE.md), read 2026-11-17 | Current identities, families, route caps, TokenLab/Freebuff harness distinction | Conflicts explicitly recorded; route caps are not provider throughput |
| Local `~/.zoder/config.fleet.toml` and `config.toml`, read 2026-11-17 | Served model IDs and configured shared groups / route limits | Only nonsecret routing facts extracted; CERBERUS alias is stale |
| [Vals SWE-bench Verified](https://www.vals.ai/benchmarks/swebench), updated 2026-09-01 | Exact public task/harness measurements below | Archived benchmark; old V4 Flash result cannot establish V4.1 performance |
| [Arena coding](https://arena.ai/leaderboard/chat/text/coding), dated 2026-11-11 | Effort-specific public preference scores below | Different scale/date from fixture; no calibrated conversion to fleet strength |
| [DeepSeek prices](https://api-docs.deepseek.com/quick_start/pricing/) | Current Flash/Pro identity, token prices, peak schedule, published model concurrency | Fleet caps and budget stay tighter than public service caps |
| [Meta prices and limits](https://dev.meta.ai/docs/pricing-rate-limits) | Spark contributor/Wonder/Ember prices and per-team, per-model accounting | Account health and credit balance unknown |
| [MiMo subscription](https://mimo.mi.com/docs/en-US/tokenplan/Token%20Plan/subscription) | 132B annual Standard credits; published annual offer $168.96 | Actual purchase price, expiry, remaining credits and per-call conversion unverified |
| [Alibaba Token Plan](https://www.alibabacloud.com/help/en/model-studio/token-plan-personal-overview), updated 2026-11-16 | Public concurrency tier range and subscription-month reset | Actual purchased plan and credits unknown |
| [MiniMax Token Plan](https://platform.minimax.io/subscribe/token-plan) | Indexed documentation describes 5-hour rolling and weekly windows | Redirected current page exposes no account allowance; use operator reset, not an inferred entitlement |

### Strength inputs

| Model | Fleet strength | SWE verified % (fixture) | Coding Elo (fixture) | Strength authority |
|---|---:|---:|---:|---|
| DeepSeek-V4.1-Flash | 0.864 | None | None | docs/REVIEW_QUEUE.md |
| Gemma-4-31B-IT | 0.449 | None | None | docs/REVIEW_QUEUE.md |
| MiniMax-M3 | 0.648 | 75.0 | 1484.1 | operator-directive:2026-11-17 |
| MiniMax-M3.1-Flash | 0.574 | 61.0 | 1582.0 | tests/fixtures/model-strength.json |
| Qwen3.8-27B | 0.763 | None | None | docs/REVIEW_QUEUE.md |
| claude-sonnet-5-5 | 0.86 | None | None | operator-directive:2026-11-17 |
| deepseek-flash | 0.864 | 88.8 | 1581.7 | operator-directive:2026-11-17 |
| deepseek-v4-flash | 0.864 | None | None | https://api-docs.deepseek.com/quick_start/pricing/ |
| deepseek-v4.1-flash | 0.71 | None | None | docs/REVIEW_QUEUE.md |
| gemini-3.6-flash | 0.777 | 79.6 | 1537.0 | operator-directive:2026-11-17 |
| gemini-4-argon | 0.861 | None | 1682.7 | operator-directive:2026-11-17 |
| gemma4-31b | 0.449 | None | 1369.5 | tests/fixtures/model-strength.json (retired 2026-11-20: kept for historical rows, not selectable) |
| gpt-oss-20b | 0.5 | 50.0 | None | tests/fixtures/model-strength.json |
| mimo-v2.6-flash | 0.642 | None | 1636.3 | tests/fixtures/model-strength.json |
| mimo-v2.6-pro | 0.666 | None | 1623.5 | operator-directive:2026-11-17 |
| muse-spark-1.3-contributor | 0.744 | None | 1653.6 | operator-directive:2026-11-17 |
| muse-wonder-1.0 | 0.86 | None | None | operator-directive:2026-11-17 |
| nvidia/nemotron-3-ultra-550b-a55b | 0.69 | 69.0 | None | operator-directive:2026-11-17 |
| qwen38 | 0.763 | 86.0 | 1590.5 | operator-directive:2026-11-17 |
| tydeus-reviewer | 0.431 | None | 1358.8 | tests/fixtures/model-strength.json |
| zai-org/glm-5.3 | 0.669 | 95.4 | 1620.7 | operator-directive:2026-11-17 |

Public measurements are retained separately; they do not overwrite these calibrated policy values:

| Model | Metric | Value | Measurement date |
|---|---|---:|---|
| MiniMax-M3 | SWE-bench Verified percent; Mini-SWE-agent | 75 | 2026-09-01 |
| claude-opus-4-7 | SWE-bench Verified percent; Mini-SWE-agent | 82 | 2026-09-01 |
| claude-opus-5-5 | arena coding score; effort-specific, not interchangeable with snapshot Elo | 1547 | 2026-11-11 |
| claude-sonnet-4-6 | SWE-bench Verified percent; Mini-SWE-agent | 77.4 | 2026-09-01 |
| deepseek-v4-pro | SWE-bench Verified percent; Mini-SWE-agent | 96.4 | 2026-09-01 |
| gemini-3.6-flash | SWE-bench Verified percent; Mini-SWE-agent | 79.6 | 2026-09-01 |
| gemini-3.8-flash | SWE-bench Verified percent; Mini-SWE-agent | 80 | 2026-09-01 |
| gemini-4-argon | arena coding score; effort-specific, not interchangeable with snapshot Elo | 1553 | 2026-11-11 |
| gpt-5.5 | SWE-bench Verified percent; Mini-SWE-agent | 82.6 | 2026-09-01 |
| gpt-6-astra | arena coding score; effort-specific, not interchangeable with snapshot Elo | 1548 | 2026-11-11 |
| kimi-k2.6 | SWE-bench Verified percent; Mini-SWE-agent | 76.2 | 2026-09-01 |
| mimo-v2.6-pro | arena coding score; effort-specific, not interchangeable with snapshot Elo | 1538 | 2026-11-11 |
| muse-spark-1.3-contributor | arena coding score; effort-specific, not interchangeable with snapshot Elo | 1534 | 2026-11-11 |
| muse-wonder-1.0 | arena coding score; effort-specific, not interchangeable with snapshot Elo | 1542 | 2026-11-11 |
| qwen3.8-max | SWE-bench Verified percent; Mini-SWE-agent | 85.6 | 2026-09-01 |
| qwen38 | SWE-bench Verified percent; Mini-SWE-agent | 86 | 2026-09-01 |
| zai-org/glm-5.3 | SWE-bench Verified percent; Mini-SWE-agent | 95.4 | 2026-09-01 |

For Arena, Argon/Opus use High effort; Astra and Wonder use Max; Spark's public row is Spark 1.3 Max, not an independently measured contributor-specific harness. The fixture's DeepSeek 88.8 SWE result is for older V4 Flash, while the operator-approved current route score is 0.864. GLM's 95.4 SWE percent and 0.669 fleet score are different metrics and intentionally coexist. No normalization is reverse-engineered from them.

## Unknown and unverified numbers

JSON null always means unknown, never zero/unlimited. The following inventories are exhaustive by numeric field category; each JSON price/evidence row states its verification status.

- **Strength unknown:** `DeepSeek-V4-Flash`, `amazon.nova-lite-v1:0`, `amazon.nova-micro-v1:0`, `amazon.nova-pro-v1:0`, `clarke-1.0`, `claude-haiku-4-5`, `claude-haiku-5-5`, `claude-opus-4-6`, `claude-opus-4-7`, `claude-opus-5-5`, `claude-sonnet-4-6`, `claude-sonnet-4-7`, `deepseek-v4-pro`, `devstral-small-2`, `gemini-2.5-flash`, `gemini-2.5-flash-lite`, `gemini-3.1-pro`, `gemini-3.8-flash`, `gemini-3.8-flash-high`, `gemini-3.8-flash-low`, `gemini-3.8-flash-medium`, `glm-3.5-90`, `gpt-5.4-nano`, `gpt-5.5`, `gpt-5.5-pro`, `gpt-6-astra`, `gpt-6-luna`, `gpt-6-sol`, `gpt-6.1-terra`, `gpt-oss-120b`, `grok-4.1-fast`, `grok-4.20`, `grok-4.3`, `grok-4.7`, `hal-1.0`, `kimi-k2.6`, `llama-3.1-8b-instant`, `llama-3.3-70b-versatile`, `llama-4-scout-17b`, `muse-ember-1.0`, `muse-glimmer-30b`, `nvidia/nemotron-35`, `o3`, `o4-mini`, `qwen2.5-coder-32b`, `qwen3-32b`, `qwen3.8-flash`, `qwen3.8-max`, `qwen4-max`, `sonar`, `sonar-pro`, `stepfun-3.5`, `tycho-1.0`.
- **Composite calibration:** formula, weights, exact task-harness mapping, confidence intervals and paired model equivalence margins are unknown for all models. The twelve directive values are accepted operator declarations, not independently reconstructed scores. Additional fixture scores (including 0.574, 0.642, 0.431, 0.5) and documented hosted scores are repository evidence only. Every fixture Elo figure remains unverified against its original dated source.
- **Current account numeric state:** remaining daily/weekly/monthly funds for every provider; AI Studio and Arcee credit balances; MiniMax 5h/weekly amounts; Alibaba flat paid price, monthly credits and reset instant; MiMo actual paid price, annual expiry, remaining credits, credit conversion by model/token type, and `MIMO_DAILY_CREDIT_BUDGET`; Freebuff exact frontier model count and reset timezone; Codex remaining quota/window lengths are all unknown.
- **Measured routing inputs:** per-lane demand, family mix, calls per task, average/p95 latency, occupied slot time, cache ratio, tokens/credits per call, success and overload rates, local electricity/amortization cost, actual feasible shares and dollar savings are unknown. Every target percentage and conservative cap described as proposed is a policy choice, not a measured fact.
- **Concurrency cap null:** `anthropic`, `bedrock`, `eih`, `gemini-flash`, `gemini-pro`, `google-gemini-flash`, `groq`, `groq-gpt-oss-120b`, `local`, `local-llamacpp`, `local-vllm`, `meta`, `meta-muse-ember`, `ngc`, `nvidia`, `nvidia-ngc`, `ollama`, `ollama-cerberus`, `openai`, `openai-gpt55`, `openai-mini`, `openai-pro`, `openrouter`, `pantheon`, `perplexity`, `radium`, `stepfun`, `together`, `together-pro`, `unknown`, `xai`.
- **RPM null:** `agy`, `alibaba-plan`, `anthropic`, `arcee`, `arcee-direct`, `bedrock`, `cerberus-reviewer`, `claude`, `codex`, `codex-worker`, `deepseek`, `deepseek-direct`, `eih`, `freebuff`, `gemini`, `gemini-flash`, `gemini-pro`, `google-gemini-argon`, `google-gemini-flash`, `groq`, `groq-gpt-oss-120b`, `local`, `local-llamacpp`, `local-vllm`, `meta`, `meta-muse-ember`, `mimo`, `minimax`, `minimax-flash`, `minimax-m3`, `ngc`, `nvidia`, `nvidia-eih`, `nvidia-ngc`, `ollama`, `ollama-cerberus`, `openai`, `openai-gpt55`, `openai-mini`, `openai-pro`, `openrouter`, `pantheon`, `perplexity`, `radium`, `stepfun`, `together`, `together-pro`, `tydeus-coder`, `tydeus-reviewer`, `unknown`, `xai`, `xiaomi`. Aliases may inherit a canonical group limit; null is not an extra allowance.
- **TPM null:** `agy`, `alibaba-plan`, `alibaba-plan-glm-5-3`, `alibaba-plan-qwen3-8-flash`, `alibaba-plan-qwen3-8-max`, `alibaba-plan-qwen4-max`, `amd-tokenlab`, `amd-tokenlab-deepseek-v4-1-flash`, `amd-tokenlab-deepseek-v4-flash`, `amd-tokenlab-gemma-4-31b`, `amd-tokenlab-qwen3-8-27b`, `anthropic`, `arcee`, `arcee-direct`, `bedrock`, `cerberus-reviewer`, `claude`, `codex`, `codex-worker`, `deepseek`, `deepseek-direct`, `eih`, `freebuff`, `gemini`, `gemini-flash`, `gemini-pro`, `google-gemini-argon`, `google-gemini-flash`, `groq`, `groq-gpt-oss-120b`, `local`, `local-llamacpp`, `local-vllm`, `meta`, `meta-muse-ember`, `mimo`, `minimax`, `minimax-flash`, `minimax-m3`, `ngc`, `nvidia`, `nvidia-eih`, `nvidia-ngc`, `ollama`, `ollama-cerberus`, `openai`, `openai-gpt55`, `openai-mini`, `openai-pro`, `openrouter`, `pantheon`, `perplexity`, `radium`, `stepfun`, `together`, `together-pro`, `tydeus-coder`, `tydeus-reviewer`, `unknown`, `xai`, `xiaomi`. Aliases must inherit group limits where present.
- **Flat billed price:** unknown for every provider. MiMo's $168.96 public offer is recorded separately, not treated as the paid invoice.
- **Cached token prices:** null for every registry-only price row; current public cached prices are recorded only for DeepSeek direct and Meta. Synthetic relative cost factors remain null unless both model and reference have verified metered prices.

Unverified current registry token rates (USD/MTok input/output; explicitly reported, not invented):

| Provider/model | Input | Output |
|---|---:|---:|
| alibaba-plan/qwen4-max | 1.413 | 4.24 |
| alibaba-plan/qwen3.8-max | 1.65 | 4.951 |
| alibaba-plan/glm-5.3 | 1.4 | 4.4 |
| amd-tokenlab/DeepSeek-V4-Flash | 0.14 | 0.28 |
| amd-tokenlab/DeepSeek-V4.1-Flash | 0.28 | 0.56 |
| amd-tokenlab/Qwen3.8-27B | 0.035 | 0.07 |
| amd-tokenlab/Gemma-4-31B-IT | 0.035 | 0.07 |
| anthropic/claude-opus-4-7 | 5.0 | 25.0 |
| anthropic/claude-opus-4-6 | 5.0 | 25.0 |
| anthropic/claude-sonnet-4-6 | 3.0 | 15.0 |
| anthropic/claude-sonnet-4-7 | 3.0 | 15.0 |
| anthropic/claude-haiku-4-5 | 1.0 | 5.0 |
| anthropic/* | 3.0 | 15.0 |
| anthropic/claude-opus-5-5 | 4.0 | 20.0 |
| anthropic/claude-sonnet-5-5 | 2.0 | 10.0 |
| anthropic/claude-haiku-5-5 | 0.1 | 0.5 |
| arcee/zai-org/glm-5.3 | 1.4 | 4.4 |
| bedrock/amazon.nova-micro-v1:0 | 0.035 | 0.14 |
| bedrock/amazon.nova-lite-v1:0 | 0.06 | 0.24 |
| bedrock/amazon.nova-pro-v1:0 | 0.8 | 3.2 |
| bedrock/* | 0.06 | 0.24 |
| deepseek/* | 0.435 | 0.87 |
| deepseek-direct/* | 0.435 | 0.87 |
| gemini/gemini-2.5-flash-lite | 0.1 | 0.4 |
| gemini/gemini-2.5-flash | 0.3 | 2.5 |
| gemini/gemini-3.1-pro | 2.0 | 12.0 |
| gemini/* | 1.25 | 10.0 |
| gemini/gemini-4-argon | 2.0 | 10.0 |
| groq/llama-3.3-70b-versatile | 0.59 | 0.79 |
| groq/llama-3.1-8b-instant | 0.05 | 0.08 |
| groq/llama-4-scout-17b | 0.11 | 0.34 |
| groq/qwen3-32b | 0.29 | 0.59 |
| groq/gpt-oss-120b | 0.15 | 0.6 |
| groq/gpt-oss-20b | 0.075 | 0.3 |
| groq/* | 0.29 | 0.59 |
| local/qwen38 | 0.0 | 0.0 |
| local/gemma4-31b | 0.0 | 0.0 |
| minimax/minimax-m3 | 0.4 | 1.2 |
| minimax/* | 0.4 | 1.2 |
| minimax/minimax-m3.1-flash | 0.4 | 1.2 |
| nvidia/nemotron-3-ultra-550b-a55b | 0.0 | 0.0 |
| nvidia/nemotron-35 | 0.0 | 0.0 |
| openai/gpt-5.5 | 5.0 | 30.0 |
| openai/gpt-5.5-pro | 30.0 | 180.0 |
| openai/gpt-5.4-nano | 0.2 | 1.25 |
| openai/o4-mini | 0.55 | 2.2 |
| openai/o3 | 2.0 | 8.0 |
| openai/* | 5.0 | 30.0 |
| perplexity/sonar | 1.0 | 1.0 |
| perplexity/sonar-pro | 3.0 | 15.0 |
| perplexity/* | 1.0 | 1.0 |
| radium/tycho-1.0 | 0.5 | 2.25 |
| radium/clarke-1.0 | 1.5 | 7.0 |
| radium/hal-1.0 | 2.75 | 13.75 |
| together/deepseek-v4-pro | 2.1 | 4.4 |
| together/kimi-k2.6 | 1.2 | 4.4 |
| together/glm-3.5-90 | 0.1 | 0.15 |
| together/qwen2.5-coder-32b | 0.05 | 0.12 |
| together/* | 0.4 | 1.2 |
| xai/grok-4.3 | 1.25 | 2.5 |
| xai/grok-4.1-fast | 0.2 | 0.5 |
| xai/grok-4.20 | 2.0 | 6.0 |
| xai/* | 1.25 | 2.5 |
| xiaomi/mimo-v2.6-flash | 0.14 | 0.28 |

All other provider/model prices absent from that table and the public-verified JSON rows are unknown. Catalog access itself is unverified for unnamed OpenRouter, Freebuff frontier and EIH GLM models; do not invent an ID or borrow another provider's cap. This inventory cannot prove every historical live call without the fleet usage ledger.

## Measurements that settle the uncertainties

1. Export a sanitized 24-hour ledger with provider, exact model/version, harness, lane, author family, task ID, request count, token classes, billed credits/USD, timestamps, occupied duration, response status and Retry-After. Export account quota remaining/reset fields and the configured MiMo daily allowance. Reconcile those totals against invoices and shared caps. Do not export credentials or prompt content.
2. Freeze a paired evaluation manifest of **24 repository tasks**: 8 routine bug fixes, 4 constrained refactors, 4 bulk extraction/documentation tasks, 4 hard multi-file faults and 4 seeded review tasks. Use historical commits with known tests plus held-out tests; no task may include its solution. Review tasks should contain known defects and clean controls. These counts are a proposed design, not executed measurements.
3. Run every candidate on the same relevant tasks, base commits, tool permissions, context limits, output budget and stop criteria, with **two repeats per task**. Pin served weight version, quantization and harness. Evaluate fixes with hidden tests and regressions; score reviews by defect recall, false positives and valid patch-head references. Review adjudication must exclude the author family. Report each lane separately.
4. Record paired success differences with task-clustered bootstrap intervals, valid reviews, cost per accepted task, p50/p95 latency and error rates. Predeclare a **5 percentage-point noninferiority margin** as a proposed operational tolerance; this small pilot will often be inconclusive. Expand the task sample until uncertainty is narrow enough; never declare equivalence from an overlapping point estimate alone. Calibrate any new fleet score on held-out anchor tasks and document the formula before filling null scores.
5. Measure TYDEUS Arete versus hosted base Qwen; CERBERUS Glimmer versus Spark/Ember; and identical DeepSeek weights across direct, TokenLab and Freebuff harnesses. These are the highest-priority identity/quality gaps. Separately measure quota consumption and slot occupancy before increasing plan weights. No paid calls are authorized by this measurement specification.

## Validation

Run: `python -m pytest -q -p no:cacheprovider tests/test_model_bands_data_20261117.py tests/test_model_registry_schema_20261103.py test_model_registry.py`.

Validation: **188 passed, 2 subtests passed** (93 new data-contract cases, 53 registry-schema cases, 42 model-registry cases). Existing assertions were not modified. The tests cover registry and roster completeness, families, exact aliases, unknown handling, band edges, operator scores, plan caps, stop rules, target totals and example arithmetic. They do not establish live provider entitlement or empirical equivalence.
