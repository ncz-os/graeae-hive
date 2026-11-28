# MNEMOS servers feed (`GET /v1/mnemos/servers`)

The dashboard's **MNEMOS servers** panel shows, for every mnemos server in the
fleet, its own mnemos status (version, database, memory totals) and its
federation status (peers, last sync age, pulled counts, errors), plus replica
lag against its primary. Operator order (2026-11-05): *"Federation status and
mnemos status should show for all mnemos servers in the hive dashboard"*.

One read-only, anonymous endpoint feeds it — no bus table, no persistence, no
writes. The logic lives in `hive/core/mnemos_servers.py`; the route
(`hive/bus/routers/mnemos_servers.py`) is a thin shell over `snapshot()`.

## Server list

The list is operator data, not source. Point `HIVE_MNEMOS_SERVERS_FILE` at a
JSON or TOML file:

```json
{"servers": [
  {"name": "pythia",  "base_url": "http://192.168.207.67:5002", "role": "primary"},
  {"name": "cyclops", "base_url": "http://192.168.207.89:5002", "role": "replica", "expected_peer": "pythia"}
]}
```

```toml
[[servers]]
name = "pythia"
base_url = "http://192.168.207.67:5002"
role = "primary"

[[servers]]
name = "cyclops"
base_url = "http://192.168.207.89:5002"
role = "replica"
expected_peer = "pythia"
```

| field | meaning |
| --- | --- |
| `name` | the server's name in the fleet (how it appears in cards and verdicts) |
| `base_url` | scheme + host + port; the probe appends `/health`, `/stats`, `/v1/federation/status` |
| `role` | `primary` \| `replica` \| `standby`; anything else is treated as `standby` |
| `expected_peer` | for a replica, the server it should be following — what makes its federation checkable |

**Defaults when `HIVE_MNEMOS_SERVERS_FILE` is unset:** the two servers above
(`pythia` = primary at `http://192.168.207.67:5002`, `cyclops` = replica of
`pythia` at `http://192.168.207.89:5002`). No other fleet address is written
into the code: every additional server comes from the file. An unreadable or
malformed file falls back to the defaults; a file that declares
`"servers": []` means "no servers" and is honoured (the panel shows its empty
state).

## What each server is asked

Three GETs per server, in parallel, each bounded by `PER_CALL_TIMEOUT_S`
(3 s):

| path | used for |
| --- | --- |
| `/health` | `status`, `version`, `profile`, `database_connected`, worker states |
| `/stats` | `total_memories`, `native_memories`, `federated_memories`, `memories_by_peer` |
| `/v1/federation/status` | `peers[]`: `name`, `enabled`, `last_sync_at`, `total_pulled`, `last_error`, `last_error_at`, `compat_mode`, `peer_mnemos_version` |

A server that does not answer federation (401, 403, 404, or anything that is
not a federation document) is reported as `federation.status = "unavailable"`
— a normal state of the fleet, not an error. A 5xx or garbage on that path is
`"error"`.

## Derived fields

Per server (`servers[]`):

- `state`: `ok` | `degraded` | `down` | `unreachable`, with `reason`.
  `unreachable` = no answer inside the timeout; `down` = answered but not
  healthy (or a non-timeout failure); `degraded` = healthy but with a problem
  (database not connected, replica lag, version skew, peer errors, federation
  disabled or unreadable, stats unavailable).
- `replica_lag` (replica with a reachable primary): `{memories, percent,
  primary, primary_total}` = primary total minus replica total. Lag at or above
  1 memory / 1 % is degraded.
- `version_skew`: `{expected, actual}` when the server's version differs from
  the fleet's common version.
- `peer_errors`: `[{peer, error, at}]` from the federation document.

Document-level: `v` (`SCHEMA_VERSION`), `generated_at`, `verdict`
(`ok` | `degraded` | `down` | `empty`), `verdict_detail`.

## Timing

The probes run concurrently and the whole gather is bounded by
`ENDPOINT_DEADLINE_S` (6 s). One hanging server costs one per-call timeout
(3 s), never the endpoint's deadline, so the panel always refreshes. No
exception escapes: a fetcher that throws, hangs or returns garbage becomes a
state with a reason.

## Dashboard

`static/dashboard.js` (the `mnemos servers panel` block) renders one card per
server and refreshes with the dashboard's existing polling; `dashboard.html`
carries the `#mns-panel` markup and `static/dashboard.css` its styles. Every
dynamic string is set with `textContent`.

## Contract

The output shape is pinned by `test_mnemos_servers_20261105.py`.
