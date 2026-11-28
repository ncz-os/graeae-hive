-- Optional PostgreSQL migration. Run on the chosen bus schema, with psql -v ON_ERROR_STOP=1.
-- For capture, pass HIVE_PG_EVENT_STREAM_V2 through PGOPTIONS as documented in
-- docs/POSTGRES_EVENT_PUBLICATION.md. An unset session setting installs schema only.
BEGIN;
CREATE TABLE IF NOT EXISTS hive_event_stream_v2 (
    singleton smallint PRIMARY KEY CHECK (singleton = 1),
    generation uuid NOT NULL DEFAULT gen_random_uuid(),
    ready boolean NOT NULL DEFAULT false,
    backfill_after bigint NOT NULL DEFAULT 0,
    backfill_until bigint NOT NULL DEFAULT 0,
    last_seq bigint NOT NULL DEFAULT 0,
    retained_through bigint NOT NULL DEFAULT 0,
    CHECK (retained_through >= 0 AND last_seq >= retained_through)
);
CREATE TABLE IF NOT EXISTS hive_event_journal_v2 (
    event_id bigint PRIMARY KEY,
    ts double precision NOT NULL,
    kind text NOT NULL,
    payload text NOT NULL,
    agent_urn text,
    seq bigint UNIQUE,
    published_at double precision,
    CHECK ((seq IS NULL) = (published_at IS NULL))
);
CREATE INDEX IF NOT EXISTS hive_event_pending_v2 ON hive_event_journal_v2 (event_id) WHERE seq IS NULL;
CREATE OR REPLACE FUNCTION hive_capture_event_v2() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $fn$
BEGIN
    IF TG_OP = 'DELETE' THEN
        -- Preserve retained pre-install rows if legacy cleanup races backfill.
        EXECUTE format(
            'INSERT INTO %1$I.hive_event_journal_v2 (event_id,ts,kind,payload,agent_urn)
             SELECT $1,$2,$3,$4,$5 WHERE EXISTS (
                 SELECT 1 FROM %1$I.hive_event_stream_v2 WHERE singleton=1 AND NOT ready
             ) ON CONFLICT (event_id) DO NOTHING', TG_TABLE_SCHEMA
        ) USING OLD.id, OLD.ts, OLD.kind, OLD.payload, OLD.agent_urn;
        RETURN OLD;
    END IF;
    EXECUTE format(
        'INSERT INTO %I.hive_event_journal_v2 (event_id,ts,kind,payload,agent_urn) VALUES ($1,$2,$3,$4,$5)',
        TG_TABLE_SCHEMA
    ) USING NEW.id, NEW.ts, NEW.kind, NEW.payload, NEW.agent_urn;
    RETURN NEW;
END;
$fn$;
REVOKE ALL ON FUNCTION hive_capture_event_v2() FROM PUBLIC;
DO $install$
BEGIN
    IF current_setting('hive.pg_event_stream_v2', true) IS DISTINCT FROM '1' THEN
        RETURN;
    END IF;
    CREATE OR REPLACE TRIGGER hive_capture_event_v2 AFTER INSERT ON events
    FOR EACH ROW EXECUTE FUNCTION hive_capture_event_v2();
    CREATE OR REPLACE TRIGGER hive_capture_retained_event_v2 AFTER DELETE ON events
    FOR EACH ROW EXECUTE FUNCTION hive_capture_event_v2();

-- At this point the trigger DDL has fenced pre-install writers. Only the
-- indexed high watermark is captured under that lock. Later readers and the
-- existing reaper backfill bounded batches after releasing this transaction.
    INSERT INTO hive_event_stream_v2 (singleton,backfill_until,ready)
    SELECT 1,high,high=0 FROM (SELECT coalesce(max(id),0) AS high FROM events) last_event
    ON CONFLICT (singleton) DO NOTHING;
END;
$install$;
COMMIT;
