# Control host deploy (doctor + bus)

The doctor runs in a container from a systemd quadlet unit and the bus runs
as a systemd service. This repo ships the `graeae-hive@.service` template.
Standalone deployments use `graeae-hive.service`. The integrate branch makes
their addresses environment-only (Source: `docs/ENVIRONMENT.md`,
`docs/environment-requirements.json`, `scripts/check_env.py`). The doctor
container currently has NONE of `HIVE_URL`, `HIVE_BUS_ADMIN_TOKEN`,
`HIVE_FLEET_INVENTORY`, `MNEMOS_URL`, `MNEMOS_TOKEN` set (per the brief).
This doc supplies them without committing any secret or real address.

## Control-plane rollout flags

All four flags default to `0`. Set a flag to `1` in the indicated service environments to enable it. The services check the setting when they use the feature.

| Flag | Where to set it | Enabled behavior |
| --- | --- | --- |
| `HIVE_PAID_REVIEW_ADMISSION` | Bus, CP reviewer and doctor | Automatic paid review uses a claim-bound worker and a funded reservation. For DeepSeek direct, install the current UTC fleet-week opening, keep a fresh available USD balance, and provide a worker advertising `budgeted-review-deepseek`. Renew the fleet opening each Monday. The default keeps existing routes and the monthly DeepSeek budget gate. Inline doctor calls have no job claim, so metered reviews use the worker path once enforcement is on. [Funding procedure](BUDGET_POLICY.md) |
| `HIVE_CP_OPERATIONS_APPLY` | CP runner | New dispatches use the operation envelope when `/v1/version` advertises `capabilities.cp_operations_apply`. Otherwise they use their direct endpoints. A direct conditional requeue requires `/v1/admin/jobs/requeue/v2` and fails closed if the bus lacks it. |
| `HIVE_REQUIRE_UNMETERED_REVIEW` | Bus and CP reviewer | Automatic review children that use ordinary workers require the `unmetered-review` capability. This includes older automatically generated briefs. Enable after the intended workers advertise the capability. Seat and bounded paid routes retain their own transport labels. |
| `HIVE_PG_EVENT_STREAM_V2` | PostgreSQL migration session, bus and reaper | Enables capture at migration time and v2 read endpoints at serving time. A default installation creates no capture triggers. After activation, the reaper maintains the journal during an API rollback. [Migration command and rollback](POSTGRES_EVENT_PUBLICATION.md) |

## Files

- `deploy/doctor.container.env.example` — placeholders only (Source: the
  file itself). Copy outside the repo and fill in.
- `deploy/bus.service.env.example` — admin-token placeholder only. The bus
  serves `HIVE_URL`; it does not consume it.
- `scripts/render_control_env.py` — fills the three address-derived values
  from an inventory JSON (`HIVE_URL` → `http://<pythia>:5005`,
  `MNEMOS_URL` → `http://<pythia>:5002`,
  `DOCTOR_REVIEWER_HEALTH_URL` → `http://<cerberus>:8080/health`) and leaves
  every token as `<from key store>` (Source: the script; tested by
  `scripts/test_render_control_env.py`, 4 passed).
- No committed file carries a real hostname, address, or token (placeholders
  use `<...>`).

## Ordered steps

1. Render outside the repo (UNVERIFIED host paths from the brief; the render
   itself is verified by tests):
   `scripts/render_control_env.py --inventory <inventory.json> --out-dir
   <secrets-dir>` → `<secrets-dir>/doctor.container.env`,
   `<secrets-dir>/bus.service.env`.
2. Put real tokens into the rendered files by hand from the operator key
   store (replace the two `<from key store>` placeholders). Never print
   them; never commit them (Source: lane rules; `check_env.py` never prints
   secret values — Source: `scripts/check_env.py` docstring).
3. Install the inventory JSON at the path the doctor will read
   (example: `/etc/graeae/fleet-inventory.json`) and bind-mount it into the
   doctor container read-only (UNVERIFIED mount syntax — no quadlet file in
   this repo to cite).
4. Wire the quadlet: non-secrets (`HIVE_URL`, `HIVE_FLEET_INVENTORY`,
   `MNEMOS_URL`, model bases) as quadlet `Environment=` lines;
   secrets (`HIVE_BUS_ADMIN_TOKEN`, `MNEMOS_TOKEN`) ONLY via
   `EnvironmentFile=<secrets-dir>/doctor.container.env` with mode `0600`
   (UNVERIFIED unit syntax — no quadlet file in this repo; the secret/non-
   secret split follows `docs/ENVIRONMENT.md` and
   `environment-requirements.json` kinds `secret` vs `url`/`inventory`).
5. Verify BEFORE restarting anything: run `scripts/check_env.py` with the
   same environment the container will see
   (`scripts/check_env.py --env-file <secrets-dir>/doctor.container.env`;
   `--probe` for one bounded bus GET) (Source: `scripts/check_env.py`
   docstring: exit 0 ready, 1 not ready, 2 probe failed). Fix every failure
   before proceeding.
6. Restart the doctor container (UNVERIFIED command — host procedure, no
   restart from a repo commit per lane rules).
7. Restart the bus with its env file
   (`EnvironmentFile=<secrets-dir>/bus.service.env`, mode `0600`)
   (UNVERIFIED unit syntax). Announce a bus restart to other sessions first
   (per FB1 runbook 04; UNVERIFIED in this repo).
8. Re-run `check_env.py --probe` and confirm the doctor registers and polls
   (Source: `check_env.py` probe semantics).

## SSH access for branch probes

The shipped `deploy/systemd/graeae-hive@.service` template exposes the
service account's SSH identity, config and known hosts through a read-only
bind while masking the rest of the home directory. Installations using the
standalone bus unit need the same settings in
`/etc/systemd/system/graeae-hive.service.d/branch-probe-ssh.conf`.

```ini
[Service]
ProtectHome=tmpfs
BindReadOnlyPaths=-/home/graeae-hive/.ssh
```

Keep the SSH key readable by `graeae-hive`. The optional bind allows the bus
to start when the SSH directory is absent. If the SSH probe is unavailable,
branch admission checks the repository's catalog paths on the ARGONAS NFS
mount. Reload systemd and apply the change during the announced bus restart.

## Hive and MNEMOS

Hive works without MNEMOS: jobs are still queued, picked up, checked and
merged. We strongly recommend running them together, because MNEMOS is where
the stack keeps its memory. When a worker has both `MNEMOS_URL` and
`MNEMOS_TOKEN` in its environment, a job's brief tells the coding agent to
search for what earlier attempts on that job found (`zoder mnemos --search`)
and to record its progress as it goes (`zoder mnemos --record`). Hive reads
those saved loop events to work out why a job ended. Its dashboard shows the
status of every MNEMOS server (`GET /v1/mnemos/servers`, server list from
`HIVE_MNEMOS_SERVERS_FILE`), and the MCP bridge exposes Hive and MNEMOS
through one MCP server. With `MNEMOS_URL` unset, the MNEMOS features are
disabled with one log line. Without MNEMOS, every attempt starts from its
brief alone, and nothing is remembered between attempts or sessions.

## Rollback

- Restore the previous env files and restart the same two units; no repo
  change is involved so nothing needs reverting in git (UNVERIFIED
  procedure).
- The doctor degrades safely when a variable is unset (one log line, feature
  disabled — Source: `docs/ENVIRONMENT.md` header), so a bad value can be
  neutralized by unsetting it and restarting.

## What NOT to do

- Do NOT put tokens in quadlet `Environment=` lines, unit files, or the repo
  (Source: lane rules; secret kinds in `environment-requirements.json`).
- Do NOT commit rendered files with real addresses or tokens (placeholders
  only in `deploy/*.example`).
- Do NOT restart services from a repo commit or over SSH automation; host
  procedure only, and I (the merger) do the deploys (per the brief).
