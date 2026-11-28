# Spend accounting

The Fleet & spend tab reads `GET /v1/stats/spend`. It shows provider-reported USD, registry-priced job attribution, and zero-marginal subscription and local usage. The existing job and API-usage stats endpoints still serve older clients.

## Provider collector

The bus applies the additive spend schema on startup for SQLite, PostgreSQL, Oracle, Db2 and MySQL. Run the collector against that same backend with `python3 -m hive.tools.spend_collect`. The example service and ten-minute timer are under `deploy/systemd/`. Point the service at the bus database through its usual backend environment and hydrate keys into the collector environment.

- `DEEPSEEK_API_KEY` reads the USD balance. Decreases count as spend. Net increases indicate top-ups. A top-up can conceal spend in the same polling interval.
- `ANTHROPIC_ADMIN_API_KEY`, `ANTHROPIC_ADMIN_KEY` or `ANTHROPIC_API_KEY` reads the Anthropic organization cost report. `OPENAI_ADMIN_KEY`, `OPENAI_ADMIN_API_KEY` or `OPENAI_API_KEY` reads OpenAI organization costs. Both require admin-capable credentials. Organization cost scope may include activity outside Hive. Codex seat credits outside the OpenAI organization report are outside this feed.
- `MUSE_API_KEY`, `META_API_KEY` or `MODEL_API_KEY` enables the explicit Muse stub. It reports unknown because a Meta developer usage endpoint has not been established. Missing keys report unconfigured.

Reports use UTC. Month-to-date uses provider daily buckets. Rolling 24-hour and 7-day API costs use the latest report and an archived poll near the boundary to subtract the earlier part of that UTC day. Posting lag and subsequent revisions can shift these numbers. Missing boundaries yield unknown. DeepSeek can show partial observed spend while history accumulates or when samples are missing. The reconciliation gap is provider USD minus priced, linked usage in the same window. Unlinked and unpriced calls are counted separately.

Provider references are the [DeepSeek balance API](https://api-docs.deepseek.com/api/get-user-balance/), [Anthropic cost report](https://platform.claude.com/docs/en/api/beta/organization/cost_report/retrieve), [OpenAI organization costs](https://developers.openai.com/api/reference/resources/admin/subresources/organization/subresources/usage/methods/costs), and [Meta Team usage](https://dev.meta.ai/help/usage-and-limits/api-usage).

## Per-call shipping

Set `HIVE_SPEND_INGEST_TOKEN` on the bus and opted-in hosts. Run `python3 -m hive.tools.spend_ship` as the ledger owner with `HIVE_SPEND_BUS_URL` and `HIVE_SPEND_ACTOR` set to the bus URL and the current registered system watcher's URN on that host. The URL accepts HTTPS or loopback HTTP. Pass `HIVE_SHARED_SECRET` if the bus uses it. The shipper reads `~/.zoder/ledger.jsonl`, saves its acknowledged byte offset alongside it, and sends only rows with `calls == 1`. Use `--ledger` and `--checkpoint` for alternate locations. The shipper sends count fields and route identifiers only. A row with a `job_id` tag or field links when its timestamp and reporting host match the recorded claim. Untagged calls and calls whose claim has already been replaced remain unlinked. Existing workers need no changes.

The bus also reads the Codex token footer in terminal worker result tails when available. For a separate completed `codex exec` log, use `--codex-output FILE --job-id ID --model MODEL --claimed-at TIMESTAMP` (using the job claim’s `claimed_at` Unix timestamp). The bus deduplicates these two sources per claim and skips Codex logs whose recorded claim cannot be verified. Before claim, an admin can set `"billing": "credits"` on the existing Codex model authorization endpoint. A matching credit authorization uses the higher configured input/output tariff as the bound at the registry rates because the footer only gives a total. Context or processing-tier surcharges can differ. [OpenAI model pricing](https://developers.openai.com/api/docs/pricing) Codex without a matching credit authorization counts as plan usage. Keep authorization aligned with the actual credentials used for the job.

MiniMax uses its configured quota log, MiMo reads current route telemetry and `MIMO_DAILY_CREDIT_BUDGET`, and Alibaba reads shared plan-lane occupancy. Set `HIVE_MINIMAX_MONTHLY_FEE_USD`, `HIVE_MIMO_MONTHLY_FEE_USD` or `HIVE_ALIBABA_MONTHLY_FEE_USD` on the bus to show the monthly fee and its calendar-prorated month-to-date amount separately.
