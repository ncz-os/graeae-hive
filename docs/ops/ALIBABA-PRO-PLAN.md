# Alibaba Pro plan — operator note

## Plan

- Alibaba Model Studio Token Plan Pro since 2026-11-25.
- 200,000 credits per month.
- The console allows 6-8 concurrent agents. The fleet cap is 6, set in
  the bus slot ledger under the account `alibaba-plan`
  (`hive/core/provider-slots.toml`).
- The bus drop-in `plan-lane-20261117.conf` sets `HIVE_PLAN_LANE_MAX`,
  which overrides `hive/core/provider-slots.toml`.

## Models

- `qwen4-max` is the production model. `qwen4-max-preview` was
  discontinued 2026-11-25; old pins are remapped to `qwen4-max`.
- `glm-5.3` is the other plan model in use.
- `qwen3.8-max` and `qwen3.8-flash` are not used: their provider caps
  are 0 in `hive/core/provider-manifest.toml`.

## Coding ladder

From `hive/core/model-registry.toml` (coding lane), in order: `coder`,
`alibaba_glm_5_3`, `minimax_flash`, `minimax`, `alibaba_max`,
`mimo_flash`, `deepseek`. The `alibaba_max` rung is production
`qwen4-max`.

## Reviews

- `glm-5.3` reviews Qwen-authored work.
- Qwen never reviews Qwen.

## Spent quota

A spent quota returns HTTP 429 with the message "token-plan 1-month
quota has been exhausted". Escalate to the next rung; do not retry.
Tell the operator.