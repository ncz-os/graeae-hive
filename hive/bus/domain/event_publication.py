"""PostgreSQL v2 publication order is independent of source event allocation order."""

from __future__ import annotations

import json
import math
import os
import re

from hive.persistence.postgres import PostgresHiveRepository

BATCH = 256
CURSOR = re.compile(r"v2\.([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\.(0|[1-9][0-9]{0,18})")

# Source writers only insert new rows. All publishers and retention passes take
# the same singleton lock. A gap in the BIGSERIAL source sequence is immaterial.
PROMOTE = """
WITH batch AS (
    SELECT event_id FROM hive_event_journal_v2 WHERE seq IS NULL ORDER BY event_id LIMIT ?
), numbered AS (
    SELECT event_id,row_number() OVER (ORDER BY event_id) AS ordinal FROM batch
), assigned AS (
    UPDATE hive_event_journal_v2 j SET seq=?::bigint+n.ordinal,
        published_at=extract(epoch FROM statement_timestamp())
    FROM numbered n WHERE j.event_id=n.event_id RETURNING j.seq
)
UPDATE hive_event_stream_v2 SET last_seq=last_seq+(SELECT count(*) FROM assigned)
WHERE singleton=1
"""

# The capture trigger protects new rows and legacy deletions throughout
# backfill. Only source ids that existed at installation require this keyset scan.
BACKFILL = """
WITH batch AS MATERIALIZED (
    SELECT id,ts,kind,payload,agent_urn FROM events WHERE id>? AND id<=? ORDER BY id LIMIT ?
), copied AS (
    INSERT INTO hive_event_journal_v2 (event_id,ts,kind,payload,agent_urn)
    SELECT id,ts,kind,payload,agent_urn FROM batch ON CONFLICT (event_id) DO NOTHING
), progress AS (
    SELECT coalesce(max(id),?::bigint) AS high,count(*) AS n FROM batch
)
UPDATE hive_event_stream_v2 SET backfill_after=progress.high,
    ready=progress.high>=backfill_until OR progress.n<? FROM progress WHERE singleton=1
"""

# Remove one expired prefix, even if the database wall clock stepped backwards.
# Pending payloads survive source retention until successfully published.
PRUNE = """
WITH batch AS (
    SELECT seq,published_at FROM hive_event_journal_v2 WHERE seq IS NOT NULL ORDER BY seq LIMIT ?
), cut AS (
    SELECT coalesce(min(seq) FILTER (WHERE published_at>=?)-1,max(seq)) AS last FROM batch
), removed AS (
    DELETE FROM hive_event_journal_v2 WHERE seq<=(SELECT last FROM cut) RETURNING seq
)
UPDATE hive_event_stream_v2 SET retained_through=coalesce((SELECT max(seq) FROM removed),retained_through)
WHERE singleton=1
"""


class StreamError(Exception):
    def __init__(self, status: int, message: str, earliest: str | None = None):
        super().__init__(message)
        self.status = status
        self.earliest = earliest


def enabled(repo):
    return os.environ.get("HIVE_PG_EVENT_STREAM_V2") == "1" and isinstance(repo, PostgresHiveRepository)


async def maintain_journal(tx, repo, cutoff):
    """An activated producer continues capturing during an API rollback."""
    if not isinstance(repo, PostgresHiveRepository):
        return
    async with tx.execute("SELECT to_regclass('hive_event_stream_v2') IS NOT NULL") as cur:
        (installed,) = await cur.fetchone()
    if installed:
        # Schema-only installs have no singleton, so publish_batch does no work.
        await publish_batch(tx, cutoff=cutoff)
    await tx.commit()


def parse_cursor(value):
    if value is None:
        return None
    match = CURSOR.fullmatch(value)
    if not match or int(match[2]) > 2**63 - 1:
        raise StreamError(400, "invalid v2 event cursor")
    return match[1], int(match[2])


async def publish_batch(tx, *, cutoff=None):
    async with tx.execute(
        "SELECT last_seq,ready,backfill_after,backfill_until FROM hive_event_stream_v2 "
        "WHERE singleton=1 FOR UPDATE SKIP LOCKED"
    ) as cur:
        row = await cur.fetchone()
    if row is None:
        return
    if not row[1]:
        await tx.execute(BACKFILL, (row[2], row[3], BATCH, row[3], BATCH))
        return
    await tx.execute(PROMOTE, (BATCH, row[0]))
    if cutoff is not None:
        await tx.execute(PRUNE, (BATCH, cutoff))


def _finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("non-finite JSON number")
    return number


def _event(generation, row):
    seq, event_id, ts, kind, payload, agent = row
    result = {"cursor": f"v2.{generation}.{seq}", "event_id": event_id, "ts": ts, "kind": kind, "agent_urn": agent}
    if not math.isfinite(ts):
        result.update(ts=None, source_ts=str(ts))
    try:
        result["payload"] = json.loads(payload, parse_float=_finite_float, parse_constant=_finite_float)
    except (ValueError, RecursionError):
        # Old/direct writers can store arbitrary text. Preserve its identity
        # and exact value without stranding the following committed events.
        result.update(payload=payload, payload_encoding="text")
    return result


async def snapshot(tx, cursor, limit):
    # Metadata and page must come from one MVCC snapshot. A concurrent prune
    # then cannot silently skip an expired prefix between two statements.
    after = cursor[1] if cursor else None
    async with tx.execute(
        """
        SELECT s.generation::text,s.retained_through,s.last_seq,
               EXISTS (SELECT 1 FROM hive_event_journal_v2 WHERE seq IS NULL),
               j.seq,j.event_id,j.ts,j.kind,j.payload,j.agent_urn
        FROM hive_event_stream_v2 s LEFT JOIN LATERAL (
            SELECT seq,event_id,ts,kind,payload,agent_urn FROM hive_event_journal_v2
            WHERE seq>coalesce(?::bigint,s.retained_through) AND seq<=s.last_seq ORDER BY seq LIMIT ?
        ) j ON true WHERE s.singleton=1 AND s.ready ORDER BY j.seq
        """,
        (after, limit),
    ) as cur:
        rows = await cur.fetchall()
    if not rows:
        return None
    generation, floor, head, pending = rows[0][:4]
    earliest = f"v2.{generation}.{floor}"
    if cursor and cursor[0] != generation:
        raise StreamError(409, "event stream generation changed", earliest)
    if after is not None and after < floor:
        raise StreamError(410, "event cursor expired", earliest)
    if after is not None and after > head:
        raise StreamError(409, "event cursor is ahead of the stream", earliest)
    events = [_event(generation, row[4:]) for row in rows if row[4] is not None]
    last = rows[-1][4] if events else floor if after is None else after
    return {
        "events": events,
        "cursor": f"v2.{generation}.{last}",
        "earliest_cursor": earliest,
        "more": pending or last < head,
    }


async def page(repo, after, limit):
    cursor = parse_cursor(after)
    try:
        async with repo.connection() as tx:
            result = await snapshot(tx, cursor, limit)
            if result is None or (not result["events"] and result["more"]):
                await publish_batch(tx)
                await tx.commit()
                result = await snapshot(tx, cursor, limit)
            if result is None:
                raise StreamError(503, "v2 event backfill is in progress")
            return result
    except StreamError:
        raise
    except Exception as exc:
        raise StreamError(503, "v2 event store unavailable") from exc
