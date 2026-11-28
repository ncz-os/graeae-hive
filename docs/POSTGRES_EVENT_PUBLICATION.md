# PostgreSQL event delivery and reconnects

**Version 2 is opt-in for PostgreSQL.** Its JSON log and SSE endpoints use the same durable publication sequence. Version 1 continues serving numeric source IDs. The private PostgreSQL 17.9 tests reproduced the legacy reconnect loss and exercised the migration, dispatcher and both v2 transports.

## Reproduced behavior

| Step | Visible behavior |
| --- | --- |
| Transaction A inserts an event and stays open | PostgreSQL allocates source ID 1. Other transactions cannot see it. |
| Transaction B inserts and commits | Ordinary inline SSE sends source ID 2. The relay reads the row and advances to 2. |
| Transaction A commits | Both source rows now exist. The relay sends zero frames. A reconnect asking for rows after 2 returns none. |

The repository allocates the identity with `INSERT … RETURNING id` before commit. The public JSON log, SSE replay and relay all use `id > cursor`. The live SSE frame also contains that same identity. Fixing just reconnect pagination, sorting a page, or deduplicating within one process leaves the demonstrated loss intact.

A second fixture established two limits on a compatible read barrier. A reader waiting for a table-level `SHARE` lock behind transaction A also blocked an unrelated new event writer. With a legal PostgreSQL sequence cache of eight, two connections committed source IDs 1 and 9. An exclusive-of-writers barrier saw head 9. The first connection subsequently inserted and committed source ID 2 from its unused sequence cache. Relying on gaps to close, or an arbitrary delay before exposing a gap, cannot establish a safe cursor.

## How v2 publishes

The optional migration installs the schema by default. Enabling capture attaches transactional triggers to the source `events` table. They copy the immutable source ID, payload, kind, timestamp and actor into `hive_event_journal_v2`. A null publication sequence marks a pending row. Source rollback also rolls back the copy. Raw SQL writers and older bus processes use the same triggers. Source cleanup can run before publication because the journal has its own payload.

A reader that reaches the end of the published stream can publish up to 256 pending events in a short transaction. Publishers use `FOR UPDATE SKIP LOCKED` on a singleton counter. They assign consecutive ordinals and advance the counter atomically. A busy publisher never locks the source table. Readers observing a competing publisher can retry the same cursor. The existing reaper also publishes and removes one expired journal prefix per pass using the existing seven-day event retention. Journal retention starts at publication and pending events do not expire. A malformed legacy JSON payload is delivered as its original text with `payload_encoding=text`, so it cannot strand later events. Monitor backlog if the bus is idle or ingest outpaces the reaper.

An SSE subscriber shares the normal per-process subscriber cap. A local inline event wakes it, and a one-second poll picks up commits from other processes. All frames are read from the journal. Missed or coalesced wakeups do not discard events. Publication order records when a row becomes deliverable. Source transactions already visible in the same batch are ordered deterministically by source ID.

The reverse-commit test published source IDs 2 and 1 with respective publication sequences 1 and 2. A failed publisher rolled back its counter and pending-row updates. Another transaction published the same event exactly once on retry. An independent source writer committed while the publisher counter was locked.

## Enablement and client protocol

1. Run the migration as the trusted schema owner on PostgreSQL 14+ with the intended schema search path. Pass the rollout environment flag to the SQL session with the command below. When the flag is unset or `0`, a fresh installation creates the schema without capture triggers. To start capture, set `HIVE_PG_EVENT_STREAM_V2=1` in the migration environment and rerun the same command. Its DDL lock fences source writers while installing both triggers and recording the high watermark. Reapplying either mode preserves existing capture, cursors and backfill progress.

   ```sh
   PGOPTIONS="${PGOPTIONS:+$PGOPTIONS }-c hive.pg_event_stream_v2=${HIVE_PG_EVENT_STREAM_V2:-0}" \
     psql -v ON_ERROR_STOP=1 -f migrations/2026-11-27-postgres-event-stream-v2.sql
   ```

2. Set `HIVE_PG_EVENT_STREAM_V2=1` on serving and reaper processes. Serve `GET /v2/events/log` for readiness. Each request or reaper pass can advance a committed backfill batch. A 503 during initial backfill is retriable. A legacy deletion during backfill preserves the row in the journal. Reapplying the migration preserves generation, history and progress. Disabled or non-PostgreSQL instances return 404 for the v2 endpoints.
3. Both `GET /v2/events/log?after=<cursor>&limit=100` and `GET /v2/events?after=<cursor>` start after an opaque token shaped like `v2.<generation-uuid>.<sequence>`. With no cursor, both start at the retained floor. SSE uses this token as its frame ID and accepts the browser's `Last-Event-ID` on reconnect. The explicit `after` parameter takes precedence. The JSON log returns events, a cursor for the next read, the earliest cursor and a `more` flag. A reader may briefly receive an empty page with `more=true` while a peer publishes. Retry the returned cursor.
4. A numeric legacy cursor receives HTTP 400. A stale generation or future cursor receives 409. An expired cursor receives 410 and the earliest recoverable cursor. If the stream becomes stale after HTTP headers have already been sent, SSE emits a `stream-error` control frame and closes. That frame does not change the client's last consumed event cursor.
5. To migrate a stored numeric checkpoint, call `GET /v2/events/log?legacy_since_id=123&limit=100`. This returns the first retained page and a `migration.replay_from` token. A legacy numeric checkpoint cannot establish which smaller IDs were missed. Use each page's opaque `cursor` as the next `after`. A consumer that applies external effects must record each immutable `event_id` with its effect and only then advance its checkpoint. Previously applied effects can be deduplicated only if those identities were retained. Source transitions removed before capture or journal retention cannot be reconstructed from either cursor.

## Managed consumers

The dashboard tests the bounded v2 log on connection. It renders the returned page, records each delivered cursor in origin-scoped tab session storage, and follows the same publication stream over SSE. Each reconnect checks the log first and subscribes after the latest delivered cursor. The dashboard refreshes current state and reports a gap when retention or a new generation invalidates its saved checkpoint. A numeric cursor starts a retained replay into a fresh event display. The event feed has no external side effects. Reloading an existing tab resumes its checkpoint. A new tab starts at the retained floor.

An older bus or a backend without v2 continues serving the legacy dashboard feed. A live legacy tab probes for v2 every minute and on disconnect. A tab that already consumed v2 keeps its checkpoint during rollback or an outage and continues the dashboard's ordinary snapshot refresh. It resumes missed publications when v2 returns. Keep the database capture trigger installed throughout a flag rollback. A 503 from backfill, a failed request or an expired subscription never switches an established v2 consumer to the numeric stream.

The MCP bridge exposes `hive_v2_events_log` for bounded polling with the same migration and resume arguments. The legacy `hive_events_log` retains its numeric contract. Long-lived SSE connections belong to HTTP clients. The fleet onboarding and worker deploy scripts install job-polling worker code. The older worker checkout's embedded dashboard talks only to its same-origin SQLite bus and is outside its worker deployment payload.

Before a client cutover, measure source write overhead, pending age, publication throughput, subscriber count, replay latency and retention under expected traffic. A bus flag rollback stops serving v2. Once capture has been activated, the reaper continues backfill, publication and retention during rollback, including for journals installed by the earlier migration. Consumers can resume within the retention window.
