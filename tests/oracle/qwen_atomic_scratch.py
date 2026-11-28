#!/usr/bin/env python3
"""Scratch-schema concurrency proof for the Oracle qwen38 slot cap.

Run ONLY against a scratch schema. Every object this script creates is named
``zz_scratch_20261108_*`` and is dropped in ``finally``. It never reads or
writes a Hive table.

    ORACLE_DSN=user/password@host:port/service python3 tests/oracle/qwen_atomic_scratch.py

The production pattern it proves (hive/persistence/oracle.py OracleHiveRepository.claim_job):

    SELECT id FROM qwen_pool_lock WHERE id = 1 FOR UPDATE   -- serialise
    SELECT COUNT(*) FROM jobs WHERE status IN ('offered','claimed','running')
      AND lower(claimed_model)='qwen38' AND (lease is null or lease > now)
    -- claim when count < cap

Why this serialises under Oracle read-committed: ``FOR UPDATE`` takes a row
write-lock on the single lock row. A second claim blocks there until the first
transaction commits, then its count sees the committed claim. Without the lock
two sessions could both read ``count < cap`` and both claim.
"""

from __future__ import annotations

import os
import sys
import threading
import time

LOCK = "zz_scratch_20261108_lock"
JOBS = "zz_scratch_20261108_jobs"
CAP = 13
ATTEMPTS = 30


def _connect():
    import oracledb  # noqa: PLC0415 - optional dependency, only this script needs it

    dsn = os.environ.get("ORACLE_DSN", "").strip()
    if not dsn:
        raise SystemExit("ORACLE_DSN is required (scratch schema only)")
    if "@" in dsn and "/" in dsn.split("@", 1)[0]:
        userpass, rest = dsn.split("@", 1)
        user, password = userpass.split("/", 1)
        return oracledb.connect(user=user, password=password, dsn=rest)
    user = os.environ.get("ORACLE_USER") or ""
    password = os.environ.get("ORACLE_PASSWORD") or ""
    if not user:
        raise SystemExit("ORACLE_DSN must be user/password@dsn, or set ORACLE_USER/ORACLE_PASSWORD")
    return oracledb.connect(user=user, password=password, dsn=dsn)


def _setup(conn) -> None:
    cur = conn.cursor()
    for table, ddl in (
        (LOCK, f"CREATE TABLE {LOCK} (id NUMBER PRIMARY KEY, note VARCHAR2(64))"),
        (
            JOBS,
            f"CREATE TABLE {JOBS} (id NUMBER PRIMARY KEY, status VARCHAR2(16), "
            "claimed_model VARCHAR2(32), claim_lease_expires_at NUMBER)",
        ),
    ):
        try:
            cur.execute(ddl)
        except Exception:  # noqa: BLE001 - a leftover scratch table is reset below
            try:
                cur.execute(f"DROP TABLE {table} PURGE")
            except Exception:  # noqa: BLE001
                pass
            cur.execute(ddl)
    cur.execute(f"INSERT INTO {LOCK} (id, note) VALUES (1, 'serialises qwen38 claims')")
    for job_id in range(1, ATTEMPTS + 1):
        cur.execute(f"INSERT INTO {JOBS} (id, status, claimed_model, claim_lease_expires_at) VALUES (:1, 'queued', NULL, NULL)", (job_id,))
    conn.commit()


def _claim(job_id: int, cap: int) -> int:
    conn = _connect()
    try:
        cur = conn.cursor()
        # The serialising step: every qwen claim waits here for the previous one.
        cur.execute(f"SELECT id FROM {LOCK} WHERE id = 1 FOR UPDATE")
        cur.fetchone()
        now = time.time()
        cur.execute(
            f"SELECT COUNT(*) FROM {JOBS} WHERE status IN ('offered','claimed','running') "
            "AND lower(claimed_model) = 'qwen38' "
            "AND (claim_lease_expires_at IS NULL OR claim_lease_expires_at > :1)",
            (now,),
        )
        active = int(cur.fetchone()[0])
        if active >= cap:
            conn.rollback()
            return 0
        cur.execute(
            f"UPDATE {JOBS} SET status = 'claimed', claimed_model = 'qwen38', "
            "claim_lease_expires_at = :1 WHERE id = :2 AND status = 'queued'",
            (now + 3600, job_id),
        )
        if cur.rowcount != 1:
            conn.rollback()
            return 0
        conn.commit()
        return 1
    finally:
        conn.close()


def _active() -> int:
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(
            f"SELECT COUNT(*) FROM {JOBS} WHERE status IN ('offered','claimed','running') "
            "AND lower(claimed_model) = 'qwen38'"
        )
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def main() -> int:
    try:
        import oracledb  # noqa: F401,PLC0415
    except Exception:
        print("SKIP: python-oracledb is not importable on this host")
        return 2
    conn = _connect()
    try:
        _setup(conn)
    finally:
        conn.close()
    try:
        results: list[int] = []
        lock = threading.Lock()

        def worker(job_id: int) -> None:
            got = _claim(job_id, CAP)
            with lock:
                results.append(got)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(1, ATTEMPTS + 1)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        claimed = sum(results)
        active = _active()
        print(f"cap={CAP} attempts={ATTEMPTS} granted={claimed} active={active}")
        ok = claimed <= CAP and active <= CAP and claimed == active
        if not ok:
            print("FAIL: the cap was exceeded")
            return 1
        # second, smaller cap on a fresh set of rows
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(f"DELETE FROM {JOBS}")
            for job_id in range(1, 11):
                cur.execute(
                    f"INSERT INTO {JOBS} (id, status, claimed_model, claim_lease_expires_at) VALUES (:1, 'queued', NULL, NULL)",
                    (job_id,),
                )
            conn.commit()
        finally:
            conn.close()
        small: list[int] = []
        small_lock = threading.Lock()

        def worker_small(job_id: int) -> None:
            got = _claim(job_id, 3)
            with small_lock:
                small.append(got)

        ts = [threading.Thread(target=worker_small, args=(i,)) for i in range(1, 11)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        claimed_small = sum(small)
        active_small = _active()
        print(f"cap=3 attempts=10 granted={claimed_small} active={active_small}")
        ok = ok and claimed_small == 3 and active_small == 3
        print("PASS" if ok else "FAIL")
        return 0 if ok else 1
    finally:
        conn = _connect()
        try:
            cur = conn.cursor()
            for table in (JOBS, LOCK):
                try:
                    cur.execute(f"DROP TABLE {table} PURGE")
                except Exception:  # noqa: BLE001 - best-effort cleanup
                    pass
            conn.commit()
        finally:
            conn.close()


if __name__ == "__main__":
    sys.exit(main())
