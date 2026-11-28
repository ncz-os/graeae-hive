# Authorization matrix: who may call every route

For every route in the bus OpenAPI schema: the declared dependency (what the
code says guards it) and the effective gate (what actually happens), verified
against `deploy/integrate-20261017` (`f50f9d7`) and enforced live by
`test_auth_matrix_20261031.py`, which parses the machine-readable table below
and the app's OpenAPI paths and asserts the two sets are equal, then asserts
each cell in-process.

Roles: **anon** (no credential of any kind), **registered** (agent row exists),
**active** (status online/idle), **claimant** (matches the job's `claimed_by`),
**submitter** (matches the job's `submitter_urn`), **orchestrator** (agent row
carries the orchestrator capability), **admin-tier** (valid
`HIVE_BUS_ADMIN_TOKEN` bearer). `require_mutation_actor` = X-Hive-Actor naming
a registered active agent (+ `X-Hive-Token` matching `HIVE_SHARED_SECRET` when
set). Unless otherwise noted, gates were verified with the secret/token env
vars UNSET, so only the actor half applies.

`<!-- FB56-MATRIX-START -->`

| Method | Path | Gate |
|---|---|---|
| GET | / | anon |
| GET | /health | anon |
| GET | /v1/manifest | anon |
| GET | /v1/manifest/host/{host} | anon |
| GET | /v1/route/availability | anon |
| GET | /v1/route-manifest | anon |
| POST | /v1/route-manifest/applied | same-host-active-agent |
| GET | /v1/route-manifest/status | anon |
| GET | /v1/version | anon |
| POST | /mcp | passthrough |
| POST | /v1/admin/hosts/{host}/maintenance | active-agent-and-admin-tier |
| POST | /v1/admin/jobs/purge | any-active-agent |
| POST | /v1/admin/jobs/reclassify | any-active-agent |
| POST | /v1/admin/jobs/requeue | any-active-agent |
| POST | /v1/admin/cp/approve | any-active-agent |
| POST | /v1/admin/cp/pins/convert | any-active-agent |
| POST | /v1/admin/jobs/review | any-active-agent |
| POST | /v1/admin/jobs/review-reroute | any-active-agent |
| POST | /v1/admin/jobs/offer | any-active-agent |
| POST | /v1/admin/jobs/upstream | any-active-agent |
| POST | /v1/admin/upstream/external | any-active-agent |
| GET | /v1/cp/upstream | anon |
| GET | /v1/admin/jobs/{job_id}/history | any-active-agent |
| GET | /v1/agents | anon |
| GET | /v1/agents/stats | anon |
| GET | /v1/agents/{urn_path}/throttle | anon |
| PUT | /v1/cp/loops/{loop} | active-agent-and-admin-tier |
| GET | /v1/agents/whoami | anon |
| GET | /v1/cp/routes | anon |
| GET | /v1/cp/gpu-pool | anon |
| GET | /v1/cp/fabric | anon |
| GET | /v1/route/select | anon |
| GET | /v1/plan-lane | anon |
| GET | /v1/hive/status | anon |
| GET | /v1/hive/triage | anon |
| GET | /v1/hosts | anon |
| GET | /v1/cp/hosts | anon |
| GET | /v1/cp/capacity | anon |
| GET | /v1/cp/capacity/{host} | anon |
| GET | /v1/cp/decisions | anon |
| GET | /v1/cp/lifecycle | anon |
| GET | /v1/cp/lanes | anon |
| GET | /v1/cp/overview | anon |
| GET | /v1/work-items | anon |
| GET | /v1/work-items/{item_id} | anon |
| GET | /v1/cp/questions | anon |
| POST | /v1/cp/questions/{question_id}/answer | any-active-agent |
| GET | /v1/cp/alerts | anon |
| GET | /v1/cp/console | anon |
| GET | /v1/cp/console/questions | anon |
| GET | /v1/cp/console/hosts | anon |
| GET | /v1/cp/console/routes | anon |
| GET | /v1/cp/loops | anon |
| GET | /v1/mnemos/servers | anon |
| POST | /v1/cp/replay | anon |
| POST | /v1/agents/heartbeat | registered |
| POST | /v1/agents/register | anon |
| POST | /v1/agents/{urn_path}/deregister | admin-or-self |
| POST | /v1/agents/{urn_path}/plan-reset | orchestrator-and-admin-tier |
| GET | /v1/events | anon |
| GET | /v1/events/log | anon |
| PATCH | /v1/jobs/{job_id} | claimant-or-submitter-cancel |
| GET | /v1/jobs | anon |
| GET | /v1/jobs/metrics | anon |
| GET | /v1/jobs/summary | anon |
| GET | /v1/jobs/{job_id} | anon |
| GET | /v1/jobs/{job_id}/preview | anon |
| POST | /v1/jobs | orchestrator-submitter-urn |
| POST | /v1/jobs/next | registered-active |
| POST | /v1/jobs/purge | any-active-agent |
| POST | /v1/jobs/{job_id}/auto-retry | anon |
| POST | /v1/jobs/{job_id}/claim | registered-active |
| POST | /v1/jobs/{job_id}/codex-authorization | orchestrator-and-admin-tier |
| POST | /v1/jobs/{job_id}/release | anon |
| GET | /v1/messages | anon |
| POST | /v1/messages | registered-active-from |
| GET | /v1/repos | anon |
| GET | /v1/repos/resolve | anon |
| GET | /v1/repos/{repo_id} | anon |
| DELETE | /v1/schedules/{sid} | any-active-agent |
| GET | /v1/schedules | anon |
| PATCH | /v1/schedules/{sid} | any-active-agent |
| POST | /v1/schedules | any-active-agent |
| GET | /v1/slots | anon |
| GET | /v1/slots/{provider} | anon |
| POST | /v1/slots/acquire | any-active-agent |
| POST | /v1/slots/outcomes | any-active-agent |
| POST | /v1/slots/{lease_id}/renew | lease-actor |
| POST | /v1/slots/{lease_id}/release | lease-actor |
| GET | /v1/stats/cache | anon |
| GET | /v1/stats/api-usage | anon |
| POST | /v1/stats/api-usage/ingest | any-active-agent |
| GET | /v1/stats/costs | anon |
| GET | /v1/stats/workers | anon |

`<!-- FB56-MATRIX-END -->`

Route additions checked against the live OpenAPI schema (2026-11-17):

- `GET /v1/stats/api-usage`: anonymous; `get_usage` in `hive/bus/routers/api_usage.py` has no auth dependency or caller check.
- `POST /v1/stats/api-usage/ingest`: any active registered agent (including workers); `ingest_usage` uses `require_mutation_actor`, including the shared-secret check when configured.
- `GET /v1/version`: anonymous; `version` in `hive/bus/routers/system.py` returns build/schema metadata without an auth gate.
- `GET /v1/cp/gpu-pool`: anonymous; `gpu_pool_split` in `hive/bus/routers/cp_routes.py` reads pool state without an auth gate.
- `GET /v1/cp/fabric`: anonymous; `cp_fabric` in `hive/bus/routers/cp_fabric.py` checks only the feature flag, not caller credentials.
- `POST /v1/jobs/{job_id}/codex-authorization`: orchestrator AND admin Bearer; `authorize_codex_model` in `hive/bus/routers/jobs.py` requires `require_orchestrator_actor` and `is_admin_tier`.
- `GET /v1/plan-lane`: anonymous; `get_plan_lane` in `hive/bus/routers/jobs.py` reads lane status without an auth gate.

`GET /v1/route/select` is also served and already listed: `select_route` in
`hive/bus/routers/cp_routes.py` has no auth gate. These routers and their
registrations in `hive/bus/app.py` add no router-level auth dependencies.

Gate glossary (effective behaviour, not aspiration):

- **anon**: no credential checked. Reads, registration, heartbeat,
  auto-retry, release trigger, and one submit path (see below) are all anon.
- **anon, POST** (`POST /v1/cp/replay`, 2026-11-04): a read-only replay of rows
  through the disposition engine. It writes no lifecycle or decisions row, so it
  has no mutation gate; unknown vocabulary is 400, an unknown job id 404. Tests:
  `tests/cp/test_replay.py`.
  `GET /v1/cp/routes` (control plane, 2026-11-04) is a read like the other
  listings: it never writes and never creates the ledger table. Tests:
  `tests/cp/test_routes_endpoint.py`.
  The control-plane reads keep their gates and change only their storage: on a
  non-sqlite backend `GET /v1/cp/hosts` and `GET /v1/cp/routes` read the
  control-plane file (`hive/cp/store.py`), `GET /v1/cp/hosts` still reads the
  roster through the bus, and none of the three new storage paths adds auth.
  Tests: `tests/cp/test_cp_store_endpoints.py`.
  `GET /v1/cp/decisions` and `GET /v1/cp/loops` (control plane, 2026-11-04) read
  the runner's decisions and loop state; they never write and never create a
  table. On a back end without the SQLite store they answer `store_present:
  false`, never 500. Tests: `tests/cp/test_cp_read_endpoints.py`.
- **passthrough** (`POST /mcp`): dispatches to handler functions directly, so
  each method inherits its handler's gate (`job.create` → orchestrator-
  submitter-urn, `message.publish` → registered-active-from, the rest anon);
  unknown methods 404. No transport-level gate of its own.
- **registered** (heartbeat): the URN must have an agent row (409 otherwise);
  status is not re-checked.
- **registered-active** (`/v1/jobs/next`, `/claim`, `from_urn` on messages):
  409/403 unless the agent is registered AND online/idle. Dequeue and claim
  both refuse unknown (409) and stale/offline (409) agents.
- **orchestrator-submitter-urn** (`POST /v1/jobs`): the CALLER is anonymous —
  the check is on the body's `submitter_urn`, which must be a registered
  active agent whose runtime is an orchestrator runtime (worker runtimes 403).
  No proof that the caller owns that URN (FB56-3).
- **claimant-or-submitter-cancel** (`PATCH /v1/jobs/{id}`): writes need
  `claimed_by` matching the current claimant (403 otherwise); a submitter (or
  orchestrator-capable agent via `cancel_actor`) may move to `cancelled` with
  only status/reason/cancel_actor; eligible_* reassignment only on
  queued/offered; claim bypass via PATCH is refused (409).
- **admin-or-self** (deregister): `is_admin_tier` bearer OR X-Hive-Actor == the
  target URN (+ shared secret if set). 401 with neither, 403 for a third agent.
- **active-agent-and-admin-tier** (`POST /v1/admin/hosts/{host}/maintenance`,
  2026-11-03): `require_mutation_actor` AND, when `HIVE_BUS_ADMIN_TOKEN` is set,
  the admin-tier bearer (403 without it). It drains hosts, so it is the one
  `/v1/admin` route that is admin-tier. Tests:
  `test_doctor_proactive_reap_20261103.py`.
- **active-agent-and-admin-tier** (`PUT /v1/cp/loops/{loop}`): loop mode and
  budget changes require a registered active actor and the admin-tier bearer.
- **orchestrator-and-admin-tier** (plan-reset and Codex authorization):
  `require_orchestrator_actor` requires a registered active actor of an allowed
  orchestrator kind (plus the shared secret when configured); `is_admin_tier`
  additionally requires a valid `HIVE_BUS_ADMIN_TOKEN` Bearer. An unset admin
  token fails closed. See `hive/bus/deps.py`.
- **same-host-active-agent** requires `X-Hive-Actor` for an active agent registered on the reporting host, the shared token when configured, and the per-host report HMAC in `X-Manifest-Signature`.
- Anonymous manifest fetches serve default routing for unknown hosts. Valid unknown host names retain their normalised name and signing key. Invalid names use the reserved `default` name and key.
- **lease-actor** (provider slot renewal and release) requires an active
  registered actor who owns the lease. A different actor receives 404.
- **any-active-agent** (the five `require_mutation_actor` routes + schedules
  mutations): any registered active agent. NOT admin-tier despite the
  `/v1/admin` prefix (FB56-4).

## Findings (behaviour differs from what the dependency or path declares)

- **FB56-1 (closed by audit M14, 2026-11-11): plan-reset requires an
  orchestrator actor AND admin Bearer.** `reset_plan_period` in
  `hive/bus/routers/agents.py` declares `Depends(require_orchestrator_actor)`
  and rejects `not is_admin_tier(authorization)` before updating spend.
  The regression test now checks anonymous 401, worker 403, missing/invalid
  admin Bearer 403, and authorized orchestrator 200.
- **FB56-2 (open): `POST /v1/jobs/{job_id}/auto-retry` has no gate at all.**
  Anyone can consume a failed job's retry budget and bounce it to `queued`
  (the policy check is on the ROW, not the caller). Pinned as anonymous-200.
- **FB56-3 (open, needs operator call): submitter impersonation by design?**
  `POST /v1/jobs` authenticates nobody — only the body's `submitter_urn` is
  checked for orchestrator runtime. Any caller can submit jobs attributed to
  any orchestrator. If the bus network is trusted this is fine; if not, the
  submit path needs caller authentication. Pinned: anonymous submit AS the
  orchestrator succeeds; worker-runtime submitter 403s.
- **FB56-4 (open): `/v1/admin/*` and both purge routes are any-agent, not
  admin.** The path prefix promises admin-only, `is_admin_tier` exists and is
  used by deregister, but these five routes declare only
  `require_mutation_actor`. Any active worker can requeue / reclassify /
  dead-letter-purge / bulk-purge. Pinned: plain-worker X-Hive-Actor gets 200.
- **FB56-5 (open): `POST /v1/jobs/{job_id}/release` is anonymous.** It mints a
  `release:<repo>` job (submitted as the active orchestrator) for any job with
  a non-blocked preview bundle. Low blast radius (still needs a worker to
  claim it) but unauthenticated job creation. Pinned as anonymous-200/404.
