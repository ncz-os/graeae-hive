# Doctor model chain (slot aware)

Operator rule 2026-10-31: the doctor's main model is gpt-oss (CERBERUS
`gpt-oss-20b`, llama-server `:8080`, 8 slots) but it can be overloaded — give it
backups (MiniMax-M3, DeepSeek, Muse, and qwen) and make the choice **slot
aware**: a busy endpoint is *skipped*, not dialled until the call fails.

Everything lives in `hive/workers/doctor_models.py`; `hive/workers/doctor.py`
has one call site in `invoke_doctor_agent`.

The chain is **generated from the fleet zoder config**, not hand-written here:
`hive/core/fleet_zoder.py` reads providers from `config.fleet.toml`, roles
from adjacent `provider-role-map.json`, and reviewer order from adjacent
`hive-worker-reviewer-routes`. Embedded `[[roles]]` / `[[reviewer_routes]]`
tables remain supported and take precedence over their respective sidecars.
The same loader feeds the runtime review queue and can generate its snapshot.
`DOCTOR_MODEL_CHAIN` is only the override for a host that wants a bespoke chain.

## Where the config comes from

`fleet_zoder.default_config_path()` picks **one** path plus its sidecars — it does not merge the candidates. The first of these to apply wins:

1. `HIVE_ZODER_FLEET_CONFIG`, if it is set to a non-empty value. An explicit
   path is returned as written and never falls through to the next step, even
   when the file is missing (the loader then logs "not found" and keeps the
   legacy chain);
2. otherwise the **installed** copy: `HIVE_ZODER_INSTALLED_CONFIG` if set,
   else `~/.zoder/config.fleet.toml`. This wins over the repo copy because
   `deploy.py` rewrites it on every host. It is used only if the file exists;
3. otherwise the repo-relative copy under `gitops/fleet/zoder-config/`, so a
   checkout without a deploy still has a config;
4. otherwise `""` — no config and no guess.

Step 2 expands a leading tilde the way a shell does: `~/x` is relative to the
home directory, and `~user/x` is that user's home (`deploy.py` installs under
the operator's home, so the tilde form is the normal case).

The loader **fails closed**: a missing file, a provider with no role row, or a
role naming a family the family table does not know leaves the doctor on the
legacy single-model chain and logs why, once per process. It never guesses.

## Opting in

Set `DOCTOR_MODEL_CHAIN` to a TOML (or JSON) file:

```toml
reserve = 2          # llama-server slots the doctor never takes (default 2)
max_attempts = 4     # rungs one call may try (default 4)

[[rungs]]
id = "cerberus-reviewer"
model = "muse-glimmer-30b"                     # CERBERUS since 2026-11-10 (was gpt-oss-20b)
base_url = "http://192.0.2.101:8080/v1"   # from the fleet inventory
kind = "llama"                                 # llama | vllm | openai
family = "meta"
cost_class = "A"
phases = ["triage", "review", "fix"]
max_concurrent = 8                             # the llama-server's slot count
# host/port (instead of a base_url) resolve the address from the fleet inventory
```

When `DOCTOR_MODEL_CHAIN` is **unset** and no usable fleet config exists,
`chain_from_env` returns `None` and the legacy chain runs unchanged: one base per phase (`DOCTOR_<PHASE>_MODEL`,
`DOCTOR_<PHASE>_BASE_URL`, `DOCTOR_OPENWEIGHT_*`) plus the
`DOCTOR_FALLBACK_BASE_URLS` / `DOCTOR_FALLBACK_MODELS` rungs. There is no extra
probe traffic on that path.

## The default order

The real fleet files produce this order, grouped by declared cost:

1. Local: CERBERUS gpt-oss, TYDEUS gemma, TYDEUS qwen38.
2. Free: EIH Nemotron, EIH GLM, MiniMax subscription (quota guarded).
3. Paid: DeepSeek (off-peak guard), Muse standard.

The November 1 operator instruction adds Muse standard despite the older
sidecar's opt-in note. Muse contributor is a review-roster route restricted
to the approved repositories; it never enters the doctor's chain. Codex is
also a roster-only worker route behind `review_queue.codex_gate`.

The supplied sidecars omit local server type and slot counts. An unspecified
local server must expose valid `/slots` occupancy; its capacity comes from
the number of returned slots, with at least one reserved. Empty, malformed,
unhealthy, or exhausted capacity is skipped. A vLLM endpoint without `/slots`
is conservatively skipped until its role declares `server = "vllm"` and a
validated `concurrency` limit (JSON keys in the role sidecar). No server type
or capacity is inferred from prose notes. Optional local `reserve` values
are honored. Local endpoint URLs come from the provider config.

* `quota_guard = "minimax"` — a Token Plan 429 `usage limit reached (2056)` (or
  a `minimax-quota` run exiting 3, reported via `mark_quota_exhausted`) blocks
  M3 for the quota window.
* `quota_guard = "deepseek_peak"` — DeepSeek doubles its price 01:00–04:00 and
  06:00–10:00 UTC, Mon–Fri. Bulk work skips the rung in those windows;
  operator-blocking work (`operator_blocking=True`) may spend the peak rate.

The doctor's own in-flight calls per rung are counted by `ModelChain.lease`;
a rung at its cap is skipped and the next rung is considered.

A 429 / 503 / timeout / transport error is "busy": the rung cools down for 30s,
doubling on each further failure (capped at 15 minutes). Other 4xx statuses are
a config error: the rung cools down and the call stops (it would fail
everywhere). A reply that is empty, prose-only for a structured phase, or
truncated is a failure of that rung and the next rung is tried in the same
call. "Structured" means the reply parses to an object with a non-empty
`action_type` (`doctor.parse_doctor_response` alone accepts a bare truncated
object, so the chain checks for the field).

A busy rung's cached "busy" reading is re-probed on the next attempt, so a site
that answers (with a transport error, say) is retried before a colder rung.

## Selection

The first healthy, non-busy rung that lists the phase wins. On a REVIEW the
chain never picks a rung of the **author's** family (`review_queue.family_of`,
the same table `reviewer-roster.json` uses). Every decision logs one line on
`doctor.models`:

```
doctor.chain {"phase": "review", "rung": "deepseek-flash", "model": "deepseek-flash",
              "family": "deepseek", "skipped": ["cerberus-reviewer: busy 7/8 busy ..."]}
```

## Env and secrets the deploy must provide

Names only — no values ever appear in the repo or in the logs. A rung carries
the **name** of its key variable (`api_key_env`); a rung with a literal key is
rejected at load time.

**Which deploy path provides them:** `deploy.py` installs each host's provider
keys into that host's zoder config (`~/.zoder/config.fleet.toml`), which is why
the installed copy outranks the repo copy in the path order above. The doctor
reads key values only from the container environment. Placeholder tokens in
the fleet config supply variable names; deployed literal tokens are ignored
by chain generation.
Nobody writes a key into the doctor env by hand and nobody commits one: the
rung names the variable and the deploy supplies the value.

| Name | Purpose |
| --- | --- |
| `HIVE_ZODER_FLEET_CONFIG` | explicit fleet config path (override) |
| `HIVE_ZODER_INSTALLED_CONFIG` | installed fleet config path (override of the `~/.zoder/` default) |
| `DOCTOR_MODEL_CHAIN` | path to a bespoke TOML/JSON chain file (unset = fleet config, then legacy chain) |
| `MINIMAX_API_KEY` | MiniMax-M3 API key |
| `DEEPSEEK_API_KEY` | DeepSeek API key |
| `MUSE_BASE_URL` | Meta Muse API base URL |
| `META_MUSE_API_KEY` | Meta Muse API key from the fleet placeholder |
| `NVIDIA_API_KEY` | Both EIH Nemotron and GLM routes |
| `MUSE_API_KEY` | Legacy bespoke-chain Meta Muse key name |
| `HIVE_ZODER_ROLE_MAP` | Role JSON override (default: next to fleet TOML) |
| `HIVE_ZODER_REVIEWER_ROUTES` | Reviewer-order text override (default: next to fleet TOML) |

The existing `DOCTOR_<PHASE>_MODEL`, `DOCTOR_<PHASE>_BASE_URL`,
`DOCTOR_OPENWEIGHT_*`, `DOCTOR_FALLBACK_BASE_URLS`, `DOCTOR_FALLBACK_MODELS` and
`DOCTOR_OPENWEIGHT_API_KEY` keep their meaning for the legacy (unset) path.

## Generating a reviewer roster snapshot

The live queue reads the configured fleet files at runtime. The checked-in
snapshot remains the fallback for installs without those files. To generate a
snapshot from the same source without embedding API key values:

```python
import json
from pathlib import Path
from hive.core.fleet_zoder import render_roster

roster = render_roster(Path("/path/to/config.fleet.toml"))
assert roster["routes"], "unusable fleet config"
Path("hive/core/reviewer-roster.json").write_text(json.dumps(roster, indent=2) + "\n")
```

The sanitized real-file regression fixtures are in
`tests/fixtures/fleet_ops_20261101/`. They preserve provider placeholders and
replace private addresses with documentation addresses. Existing embedded
TOML tests continue to cover backward compatibility.
