# Provider slots

Hive keeps one concurrency budget per subscription account. Hive job claims,
lieutenant loops, interactive sessions, and tools use the same ledger. The
**Provider slots** table in **Fleet & spend** shows live holders across hosts.
Concurrency limits operate alongside provider usage limits such as MiMo's
daily credits and MiniMax's plan windows.

| Provider | Default slots | Bus environment override |
| --- | ---: | --- |
| `alibaba-plan` | 4 | `HIVE_SLOTS_ALIBABA_PLAN` |
| `mimo-plan` | 4 | `HIVE_SLOTS_MIMO_PLAN` |
| `minimax` | 5 | `HIVE_SLOTS_MINIMAX` |

Defaults are in [provider-slots.toml](../hive/core/provider-slots.toml). When
`HIVE_PLAN_LANE_MAX` is set, it takes precedence for Alibaba. To move to
Alibaba Pro, set that variable to the purchased concurrency (6–8) on every bus
instance and restart the bus. If using only the new variables, set
`HIVE_SLOTS_ALIBABA_PLAN` instead. A lower cap blocks new holders until the
live count falls below it. Existing holders can still renew.

Alibaba plan claims match the public plan model IDs and provider aliases listed
in the slot configuration, including `custom.alibaba_plan_qwen4_max_preview`.
This lets claims count against `alibaba-plan` when the worker reports the model
ID and zoder provider profile rather than the account name.

The local slots require a matching provider and listed model. TYDEUS uses the
`author.local-gpu` role in the [model registry](../hive/core/model-registry.toml).
Its ledger uses the shared pool's hard ceiling of 26, and the pool gate stops
authoring at 22 so review and verify can use the remaining capacity. CERBERUS
has 8 slots for the `cerberus-reviewer` route and its documented aliases,
sourced from the [reviewer roster](../hive/core/reviewer-roster.json). The
`tydeus-reviewer` and CERBERUS `gpt-oss-20b` routes are uncapped.

The bus initializes the additive `provider_slot_leases` table on startup.
Existing workers continue to use the usual job endpoints.

Any eligible worker can claim a job whose first resolved model preference is
an Alibaba or MiMo plan route. The bus checks and records the provider slot in
the claim transaction. When that provider is full, dequeue keeps scanning for
runnable jobs and reports `all_rungs_full` if it cannot place the work. The
worker uses its placement backoff and the unclaimed job keeps its retry budget.

The claim lease governs the reservation. The Alibaba worker exchanges its
reservation for a shorter execution lease at launch. See
[Alibaba plan concurrency](ALIBABA-PLAN-CONCURRENCY.md) for the worker,
cooling, and rollout. Job completion, failure, cancellation, requeue, or expiry
frees an unconverted reservation. Active jobs from before the migration count when
their stored claim identifies a capped provider. `GET /v1/plan-lane` lists the
live Alibaba holders by default. Use `?provider=mimo-plan` for MiMo.

For rollback, set `HIVE_PLAN_LANE_LEGACY_HOSTS=1` on each bus instance and
restart it. This restores the single-host check, failover interval, and holder
file publication while retaining the slot caps. In normal operation
`HIVE_PLAN_LANE_HOST` is ignored and the bus logs its presence once.

Use the wrapper on every path outside the bus claim flow, including the
MiniMax orchestrator routing tool and lieutenant loops. This also applies when
a consumer chooses its subscription after claiming a job whose bus route did
not identify that account. Use a distinct holder name per concurrent consumer.
Alibaba refuses a duplicate active holder. For other providers, retries for
the same holder and actor renew the existing lease.

## HTTP API

All timestamps are Unix seconds. Mutations require the active registered
`X-Hive-Actor` and the `X-Hive-Token` when the bus uses a shared secret.
The actor that acquired an API lease renews or releases it.

| Endpoint | Request and response |
| --- | --- |
| `GET /v1/slots` | `{"providers":{"alibaba-plan":{...},"grok":{...},"mimo-plan":{...}}}` |
| `GET /v1/slots/{provider}` | Provider summary includes effective `cap`, configured cap, `learned_cap`, ceiling, cooling state, held/free counts, and holders. Each holder has `holder`, `kind`, `host`, `job_id`, `age`, and `expires_in`. |
| `POST /v1/slots/outcomes` | JSON `{provider, job_id, outcome, reset_at?}` where outcome is `clean`, `negative`, or `hard_stop`. Job reports are idempotent. Negative outcomes halve the learned cap and cool until `reset_at` or a bounded default; clean reports add one after the configured streak (default 5). |
| `POST /v1/slots/acquire` | JSON `{provider, holder, holder_kind, host, ttl_s, job_id?}`. Returns HTTP 200 with `{lease_id, expires_at}`, or HTTP 409 with `{provider, cap, held, retry_after_s}`. |
| `POST /v1/slots/{lease_id}/renew` | JSON `{ttl_s}`. Returns `{lease_id, expires_at}`, or HTTP 404 if the lease expired, was released, or belongs to another actor. |
| `POST /v1/slots/{lease_id}/release` | Returns `{lease_id, released: true}`. Repeated release succeeds while that lease ID exists. An unknown lease ID or actor mismatch returns HTTP 404. |

Holder kinds are `hive_job`, `lieutenant`, `session`, and `tool`. An API
lease uses its own TTL even when it carries a `job_id` for correlation.
TTL is measured from acquisition or renewal and is limited to 86,400 seconds.
Expired leases stop counting without a sweep. Reacquiring after expiry or
release generates a new lease ID. The retry delay is an estimate since holders
may renew or release sooner.

## Wrap an opencode cycle

Export `HIVE_BUS_URL` (or `HIVE_URL`), `HIVE_ACTOR_URN` for the registered
loop actor, and `HIVE_SHARED_SECRET` when required by the bus. On each wake,
run the same opencode command the loop already uses through the wrapper.

```bash
scripts/provider_slot.py run \
  --provider alibaba-plan --holder lieutenant-general --kind lieutenant --ttl 1800 \
  -- opencode run --model "$OPENCODE_PLAN_MODEL" "$CYCLE_PROMPT"
```

The wrapper renews every third of the TTL, releases on exit or a handled
signal, and propagates the command's exit status. Exit 75 means the loop should
wait for its next scheduled attempt. By default a bus outage skips the cycle,
and a failed renewal stops a cycle already running. `--fail-open` is available
for non-plan providers. A full-cap response always skips the cycle.
