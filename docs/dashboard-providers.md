# Dashboard provider visibility (operator 2026-11-21)

The dashboard must show work for four **distinct** providers — never merged:

| Name | Family | What it is | Source on the bus |
|------|--------|------------|-------------------|
| **Codex** | `codex` (tool) | The Codex agent/worker. ChatGPT plan via OAuth: **zero marginal cost per call**, a weekly plan quota. | Jobs claimed by `kind=codex` workers; `claimed_runtime` starts with `codex`; registration/heartbeat metadata names the physical host. |
| **GPT** | `openai` (API) | OpenAI API **spend** — API credit grants, metered. | Jobs with `claimed_provider=openai`; the metered collector (`hive/tools/spend_collect.py`) reports organization cost. |
| **Claude** | `claude-code` (tool) | Claude Code sessions and agents, including orchestrator sessions. | Agents with `kind=claude-code` (and `claimed_runtime=claude-code` jobs); registration/heartbeat metadata names the physical host. |
| **Anthropic** | `anthropic` (API) | Claude API **spend** — API credit, metered (includes the `zoder anthropic` routes). | Jobs with `claimed_provider=anthropic`; the metered collector reports organization cost. |

## 1. Attribution (claim / registration time + read-time mapping)

- **Codex workers** (`deploy/hive_worker.py`, `WORKER_KIND=codex`) register with
  `provider=codex` (never `local`) and, at claim, record
  `claimed_provider=codex` with `claimed_model` = the model actually launched
  (`gpt-6-luna`, `gpt-6.1-terra`, `gpt-6.2-sol`, `gpt-6.2-astra`).
- **Claude Code agents** register with `provider=claude-code`
  (`hive/bus/routers/agents.py` normalizes the registration provider for
  `runtime=claude-code` / `kind=claude-code`, replacing mis-registrations such
  as `google`).
- **API routes keep their own families**: `openai` (GPT API) and `anthropic`
  (Claude API credit routes) are never rewritten.
- **History is never rewritten.** `hive/bus/domain/provider_families.py`
  applies a read-time mapping (`map_job`): a row with `claimed_runtime`
  `codex*` reads as family `codex`; `claude-code*` / `claude-cli*` reads as
  `claude-code`, regardless of what `claimed_provider` says. The summary SQL
  (`hive/bus/routers/providers.py`) applies the same mapping.

## 2. Virtual host boxes (Fleet tab)

The Fleet grid (`static/dashboard.js` → `renderVirtualHostBoxes`) draws two
virtual boxes styled like host boxes:

- **Codex** — lists registered Codex workers and their current/recent jobs.
  Each entry names the physical host the worker runs on (`urn` host segment,
  or registration metadata when present).
- **Claude Code** — lists registered `claude-code` agents (sessions) and their
  jobs. Each entry names the host recorded in registration/heartbeat metadata
  (`metadata.host` / `metadata.workstation` / `metadata.origin_host` /
  `metadata.running_on`); when that field is missing the box says so
  (`host missing in registration/heartbeat metadata`).

Physical host boxes keep showing their normal jobs; a Codex job still appears
in its Codex box and names its host.

## 3. Provider summary endpoint

`GET /v1/stats/providers` — read-only, same conventions as `/v1/stats/*`.
Returns per family (`codex`, `openai`, `claude-code`, `anthropic`, `alibaba`,
`minimax`, `deepseek`, `meta`, `local`, `other`) and per model, over **24 h**
and **7 d**: `jobs` by status, `in_flight`, `tokens_in` / `tokens_out` and
`cost_usd` **where known (`null` when unknown — never `0` for unknown)**.

## 4. The four cards

`static/dashboard.js` → `renderProviderCards` renders four cards in
`dashboard.html` (`#provider-cards`), kept separate:

- **Codex (tool)** — jobs/in-flight by model, weekly plan quota (percent left,
  reset time), unused full-reset tokens with their expiry.
- **GPT (OpenAI API)** — API credit grants (balance, grant expiry), metered
  spend when the collector has it.
- **Claude (tool)** — sessions/agents online and jobs.
- **Anthropic (API)** — Claude API credit (remaining USD, expiry, daily pace)
  and `zoder anthropic` route usage.

Every card shows an explicit **“no data”** state with the reason when a source
is missing (e.g. “plan quota not recorded (no vendor API)”, “collector not
running”).

## 5. Plan facts store

There is **no provider API** for plan quotas and credit balances — the Codex
weekly quota and full-reset tokens, the OpenAI credit grants, and the Claude
API credit grant (monthly renewal) are only visible in the vendor consoles.
The bus therefore stores operator-recorded rows in `hive_plan_facts`:

```
{provider_family, metric, value, unit, as_of, expires_at, source_note}
```

- `GET /v1/stats/provider-facts` — read the store (returns `as_of` and
  `stale` — `true` after **36 h**).
- `POST /v1/stats/provider-facts` — record/update a row. **Orchestrator
  capability required** (same guard as the other admin endpoints:
  `require_orchestrator_actor`).

### How an operator records plan facts

Send one POST per metric with the `X-Hive-Actor` header of a registered
orchestrator (e.g. a `claude-code` or `human` agent):

```bash
curl -X POST "$HIVE_URL/v1/stats/provider-facts" \
  -H "X-Hive-Actor: urn:agent:claude-code:workstation:session-1" \
  -H "Content-Type: application/json" \
  -d '{
    "provider_family": "codex",
    "metric": "weekly_quota_remaining_pct",
    "value": 62.5,
    "unit": "%",
    "as_of": 1763900000,
    "expires_at": null,
    "source_note": "ChatGPT console, read 2026-11-24"
  }'
```

Documented metrics (`hive/bus/domain/plan_facts.py` → `KNOWN_METRICS`):

| Family | Metric | Meaning |
|--------|--------|---------|
| `codex` | `weekly_quota_remaining_pct` | percent of the weekly plan quota left |
| `codex` | `weekly_quota_reset_at` | epoch seconds of the next weekly reset |
| `codex` | `full_reset_tokens_remaining` | unused full-reset tokens |
| `codex` | `full_reset_tokens_expires_at` | epoch seconds of their expiry |
| `openai` | `credit_grant_balance_usd` | remaining API credit grant (USD) |
| `openai` | `credit_grant_expires_at` | epoch seconds of grant expiry |
| `claude-code` | `sessions_online` | recorded session count |
| `anthropic` | `credit_remaining_usd` | remaining Claude API credit (USD) |
| `anthropic` | `credit_expires_at` | epoch seconds of grant/renewal expiry |
| `anthropic` | `daily_pace_usd` | daily spend pace (USD) |

No real numbers are seeded in code or tests; fixtures only. Values are marked
`stale` on the cards after 36 hours and shown with `as of <time>`.

## 6. Metered collector (deployment step for the operator)

`hive/tools/spend_collect.py` (the `hive-spend-collect` unit) polls the vendor
organization cost reports. **This change does not enable anything and does not
change deployed config.** The keys it needs (`env=env`):

| Provider | Env key | Note |
|----------|---------|------|
| `openai` (GPT API) | `OPENAI_API_KEY` | **must be admin-capable** — the OpenAI organization cost report requires admin access; without it GPT API spend stays `unconfigured`. |
| `anthropic` (Claude API) | `ANTHROPIC_ADMIN_API_KEY` (fall back `ANTHROPIC_API_KEY`) | **must be admin-capable** — the Anthropic organization cost report requires admin access; without it Anthropic API spend stays `unconfigured`. |
| `deepseek` | `DEEPSEEK_API_KEY` | balance-based. |
| `muse` | `MUSE_API_KEY` | unavailable on this path. |

Until such admin-capable keys exist, the GPT and Anthropic cards read the
collector state (`unknown` / `unconfigured`) and say so explicitly.
