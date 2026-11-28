"""Portable storage for route publication and host acknowledgments."""

STATE_COLUMNS = "id INTEGER PRIMARY KEY, generation VARCHAR(64), manifest_seq BIGINT DEFAULT 0 NOT NULL"
REPORT_COLUMNS = """
    host VARCHAR(63) PRIMARY KEY,
    applied_version VARCHAR(64),
    applied_at REAL,
    last_status VARCHAR(8) NOT NULL,
    reported_version VARCHAR(64) NOT NULL,
    reported_at REAL NOT NULL,
    reported_reason VARCHAR(1024),
    rejection_reason VARCHAR(1024)
"""


async def lock_publication(tx):
    # A singleton row serializes publication and report upserts on every backend.
    await tx.execute("UPDATE route_manifest_state SET manifest_seq=manifest_seq WHERE id=1")


async def publication(tx):
    async with tx.execute("SELECT generation, manifest_seq FROM route_manifest_state WHERE id=1") as cursor:
        row = await cursor.fetchone()
    if row is None:
        raise RuntimeError("Missing route manifest state")
    return row[0], int(row[1])


async def publish(tx, generation, seq):
    await tx.execute(
        "UPDATE route_manifest_state SET generation=?, manifest_seq=? WHERE id=1",
        (generation, seq),
    )


async def report(tx, host, version, status, reason, now):
    # UPDATE matching rows before INSERT under the publication lock. A failed
    # attempt leaves the previous successful application intact.
    async with tx.execute("SELECT host FROM route_manifest_reports WHERE host=?", (host,)) as cursor:
        exists = await cursor.fetchone() is not None
    if not exists:
        await tx.execute(
            "INSERT INTO route_manifest_reports (host, last_status, reported_version, reported_at, reported_reason) "
            "VALUES (?,?,?,?,?)",
            (host, status, version, now, reason),
        )
    else:
        await tx.execute(
            "UPDATE route_manifest_reports SET last_status=?, reported_version=?, reported_at=?, "
            "reported_reason=? WHERE host=?",
            (status, version, now, reason, host),
        )
    if status == "applied":
        await tx.execute(
            "UPDATE route_manifest_reports SET applied_version=?, applied_at=? WHERE host=?",
            (version, now, host),
        )
    if status == "rejected":
        await tx.execute("UPDATE route_manifest_reports SET rejection_reason=? WHERE host=?", (reason, host))


async def reports(tx):
    async with tx.execute(
        "SELECT host, applied_version, applied_at, last_status, reported_version, reported_at, "
        "reported_reason, rejection_reason "
        "FROM route_manifest_reports"
    ) as cursor:
        return {row[0]: row[1:] for row in await cursor.fetchall()}
