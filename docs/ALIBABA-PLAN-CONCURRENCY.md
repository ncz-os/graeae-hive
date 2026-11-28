# Alibaba plan concurrency

The bus slot ledger serializes admission for the shared `alibaba-plan`
account across hosts. The default cap is four. Set
`HIVE_SLOTS_ALIBABA_PLAN` consistently on all bus replicas.
`HIVE_PLAN_LANE_MAX` takes precedence when it is set. Match zoder's
per-host Alibaba plan rate-limit group to the same cap.

- A job with an Alibaba plan first preference reserves capacity in the
  existing claim transaction. At launch the worker exchanges that reservation
  for an execution lease in the same ledger transaction. A runtime ladder or
  reviewer selection can also acquire an execution lease. When a job runs
  another route, the worker drops the Alibaba reservation.
- Run each Alibaba opencode cycle through `scripts/provider_slot.py`.
  Use a distinct holder for each independent loop and a registered actor.
  A second Alibaba acquire for a live holder is refused.
- The doctor's configurable OpenAI-compatible callers acquire leases before
  sending requests to the Alibaba token-plan endpoint. The engine's standalone
  Zoder review judge also leases explicit Alibaba routes.

Full, cooling, and unreachable ledgers refuse plan starts. The worker skips
the plan rungs and tries the next eligible route. Opencode skips that cycle
with exit 75. Worker leases have a 60-second TTL and renew every 20 seconds.
The wrapper renews every third of its configured TTL. Renewal failure stops a
running leased launcher. Release is safe to repeat and an abandoned lease
ages out. Use a short wrapper TTL appropriate to the loop's heartbeat and
cleanup budget. HTTP 402, HTTP 429, and recognized quota errors start the
fleet cooldown. As a fail-safe, guarded launchers and the opencode wrapper
accept quota diagnostics without Alibaba attribution, including diagnostics
that name another provider. Authentication and access denials in launcher
diagnostics require Alibaba attribution. Direct requests to the Alibaba
token-plan endpoint already identify the provider.
Set `HIVE_ALIBABA_PLAN_COOLDOWN_SECONDS` to override 300 seconds.

`GET /v1/slots` reports cap, in-flight, holder host and job, cooling
state and deadline, and the maximum occupancy observed over the last hour.
A launcher lease covers the driver invocation. A detached daemon or direct
credential use outside these launchers requires separate enforcement.

For rollback, set `HIVE_PLAN_LANE_LEGACY_HOSTS=1` and
`HIVE_PLAN_LANE_HOST` to the designated host on every bus replica, then
restart. Restore that host as the sole credential recipient in FleetOps.
Drain or stop other plan consumers before changing the policy.

Before widening credential placement, deploy the bus schema, worker and
lieutenant wrapper, and verify that zoder's daemon stops provider work when
its launcher dies and that its internal fallback routes cannot bypass the
lease. Update `ALIBABA_PLAN_ZODER_HOSTS` in
`gitops/fleet/zoder-config/deploy.py` and `alibaba_plan.zoder_hosts` in
the key master together. Render the plan `rate_limit_group` concurrency
with the same cap as the ledger on each enabled zoder host.
