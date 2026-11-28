# Worker route manifest

The bus builds the manifest from `hive/core/model-registry.toml` and the
provider cap file it references. The shared Zoder template holds the worker
configuration. Endpoint classes resolve its provider URI markers, with
`endpoints.default` supplying the baseline and `host_classes` selecting any
override. The existing `[host.*]` entries supply additive Zoder role and router
tables. The ladder lists agent aliases in execution order. Each alias resolves
its model through the agent's `model_provider` in the same template. Reviewer
entries resolve models through the same provider table. The original generated
registry consumers retain their existing formats.

## Fetch and verify

`GET /v1/route-manifest?host=<name>` returns canonical UTF-8 JSON. Omit
`host` to request the reserved `default` profile. Strip surrounding
whitespace, lowercase ASCII DNS labels, discard an optional trailing dot and
take the first label. A valid name outside the configured inventory and
registry gets the default sections and overlay paths, with its normalised name
in `host` and its own derived key. An invalid name gets the `default` body
signed with the `default` key. A missing signing master or invalid
configuration returns 503.

| Field | Wire type and meaning |
| --- | --- |
| `schema_version` | Integer wire schema version, currently 1. |
| `manifest_version` | Lowercase SHA-256 hex of the canonical JSON object containing only `schema_version`, `generated_from`, `host`, `sections`, and `overlay_keys`. Omit both `manifest_version` and `manifest_seq`. |
| `manifest_seq` | Positive integer assigned by the bus and persisted in its database. It starts at 1 and increases when the published registry generation changes, including a deliberate return to previously published content. Each host within a generation sees the same sequence. |
| `generated_from` | Lowercase SHA-256 hex of the registry file's raw bytes. Changes to the referenced slot caps also change the affected manifest version. |
| `host` | Normalised requested host or `default`. Included in the content hash and signature. |
| `sections.zoder_toml` | Rendered Zoder TOML text. Provider credentials appear as environment variable references in the legacy `__NAME_API_KEY__` syntax. Local providers use the fixed `local-none` sentinel. |
| `sections.worker_route` | Environment variable names mapped to strings. `HIVE_ZODER_LADDER` is a comma-separated list of agent aliases, in order. Resolve every rung's model from the supplied Zoder TOML. |
| `sections.reviewer_routes` | Ordered rows with string fields `route` (reviewer alias), `provider` (key under `providers.models.custom`), `model` (served model ID), and `family` (Hive's canonical model family). |
| `sections.provider_slots` | Canonical account name mapped to its positive integer baseline cap in `provider-slots.toml`. |
| `overlay_keys` | Exact JSON Pointer leaf paths permitted for local overrides. For these paths, treat the TOML string as a parsed object and URI `hostname` as a virtual leaf. Keep the scheme, port, and path when substituting the hostname. Slot overrides must be positive integers. Apply overrides after verification. Provider and model identities, ladder order, and reviewer family are signed and immutable locally. |

Canonical JSON sorts object keys lexicographically, uses compact separators
`(",", ":")`, emits UTF-8 with non-ASCII characters unescaped, and has no
trailing newline. Whitespace inside strings, including the TOML text, is part
of the content. The signature covers the entire canonical response body,
including `manifest_version` and `manifest_seq`.

Illustrative response with shortened content and digest placeholders.

```json
{
  "schema_version": 1,
  "manifest_version": "<64 lowercase hex characters>",
  "manifest_seq": 42,
  "generated_from": "<64 lowercase hex characters>",
  "host": "examplehost",
  "sections": {
    "zoder_toml": "schema_version = 3\n",
    "worker_route": {"HIVE_ZODER_LADDER": "coder,minimax_flash"},
    "reviewer_routes": [
      {"route": "minimax-m3", "provider": "minimax", "model": "MiniMax-M3", "family": "minimax"}
    ],
    "provider_slots": {"minimax": 5}
  },
  "overlay_keys": ["/sections/provider_slots/minimax"]
}
```

The `ETag` is the quoted `manifest_version`. Send it back in `If-None-Match`
to receive a 304 when the content hash matches. Both 200 and 304 carry
`X-Manifest-Signature` (lowercase hex HMAC-SHA256) and `X-Manifest-Sequence`
(decimal). On a 304, reconstruct the signed body from the cached manifest
with `manifest_seq` set to the header value before checking the HMAC. The
sequence can advance while the content hash returns to an earlier value.
If the cached body is unavailable, fetch without `If-None-Match`.

Before applying, verify the HMAC with a constant-time comparison, validate
the schema and expected host, recompute the content hash, and compare the
signed sequence with the highest accepted sequence persisted locally. A lower
sequence is stale. At the same sequence, the host must see the same content
hash. Store the signed body separately from local overlays so it remains
available for conditional fetches. Bus processes sharing a persistence store
must use the same registry revision and slot caps. The designated reaper
process publishes at startup and refreshes on its periodic pass. Both GET
endpoints read the published sequence without writing to the database. If
the loaded generation has yet to be published, they return 503 until the
publication refresh completes.

## Verification keys

The bus reads the master from `HIVE_MANIFEST_MASTER_KEY` as UTF-8 bytes.
The bus-side installer command `scripts/route-manifest-key <host>` writes exactly
64 hexadecimal characters followed by one newline to stdout. The host key
file holds that hex text with exactly 64 hex characters and an optional
single trailing newline. Provision only that host's derived key. Host
clients decode the hex to 32 bytes before using it as the HMAC key.

Derivation is HKDF-SHA256 with an empty salt, the master bytes as IKM,
`route-manifest:` followed by the normalised host as ASCII info, and a
32-byte output.

Verify-only example with fake inputs.

| Input or result | Value |
| --- | --- |
| Fake ASCII master | `test-vector-master-not-a-secret` |
| Host | `examplehost` |
| Canonical sample body | `{"host":"examplehost"}` |
| Derived key (hex) | `8ea7a531bdc9c4abaf65a71c53ad6d026429d74d86cd736efe30f29905b1046c` |
| Body HMAC (hex) | `a0becf3b3df8610ec240c2f32c5587accef863dda3d153a95831bd3e8680f6c3` |

## Report and audit

`POST /v1/route-manifest/applied` accepts an object with `host`,
`manifest_version`, `status` (one of `applied`, `rejected`, or `stale`),
and optional `reason` (a string of at most 1,024 UTF-8 bytes or null).
Use the active agent's `X-Hive-Actor` and the configured `X-Hive-Token`
when required. The agent must be registered on the reporting host. Report
the version actually attempted and use a credential-free reason. Set
`X-Manifest-Signature` to the lowercase hex HMAC-SHA256 of the canonical JSON
of the posted report body, using the same per-host key as for verification.
Canonicalise the complete posted object, preserving the distinction between
an omitted `reason` and an explicit null. A missing or invalid signature,
or an invalid registered host, returns 403. Reports still require a known
inventory or registry host. A successful write returns the normalised
`host` and report `status`.

`GET /v1/route-manifest/status` returns the current `manifest_seq` and a
`hosts` object keyed by short host name. Each entry has the current
`manifest_version`, the last successful `applied_version` or null, a
`current` boolean comparing the two, and `age_s` since the last successful
application or null. The latest report supplies `last_status`,
`reported_version`, `reported_at` (Unix seconds), and `last_reason`.
`last_rejection_reason` retains the last rejected report's reason across
subsequent applications and stale reports. Hosts without reports have null
report fields. Failed attempts preserve the last successful application.

## Single source and sync

The authoritative worker model and provider tables are fleet-ops
`gitops/fleet/zoder-config/config.toml`, reviewed in git. The registry's
`[route_manifest].zoder_template` and `[route_manifest.endpoints.default]` are
generated from it and must never be hand-edited. Regenerate with
`scripts/sync_zoder_template.py --source <path to that config.toml> --write`;
`--check` (the default) exits 1 with a table-level diff when the registry has
drifted. Endpoint URIs become `@name@` markers resolved through the host
endpoint class, and credentials stay environment-variable placeholders. The
script refuses a source whose agents lack a worker ladder rung, or that would
leave an endpoint overlay without a provider. After a sync, the bus publishes
a new manifest generation and each host client applies it through its gate
(`route-manifest-client/gate.py`). Hosts must not hand-edit the applied route.
