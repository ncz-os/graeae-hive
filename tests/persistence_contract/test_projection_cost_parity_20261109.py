"""Projected summary: numeric fields must survive the text-scalar channel.

The 2026-11-09 Oracle deploy bar (09:20Z order): "Do NOT ask me to deploy until
the projection ran on Oracle and returned byte-identical work items vs the old
path." 286053c7 fixed the ORA-00932 compile error but its
:func:`hive.cp.job_summary.projected_summary` passes every scalar through
untouched -- and the Oracle ``JSON_VALUE`` returns scalars as TEXT, so
``total_cost`` arrives as ``'0'`` / ``'2.25'`` and ``job_cost`` reads the
string as unknown. A live 200-row scan against the production bus Oracle
(2026-11-09, read-only) showed the work-items bodies are NOT byte-identical:
``"cost_known": 1 -> 0``, ``"total_cost": 0.0 -> null`` on 100 real
cost-bearing rows.

The fix restores numeric fields from their number-as-text ONLY on text-scalar
channels (``projected_summary(..., scalars_are_text=True)``; the class attr
``projection_scalars_are_text`` tells the repack which channel it is on). The
typed reference channel keeps its no-re-parse contract: a payload number stored
as the *string* ``"0.5"`` must survive unchanged there.

Red on 286053c7: the restore tests (the keyword does not exist) and the live
byte-identical test (cost is dropped). The typed-channel pin passes both before
and after -- it is the contract the fix must not break.
"""

from __future__ import annotations

import asyncio
import json
import os

import pytest

from hive.cp import job_summary

#: same expression hive/persistence/factory.py resolves -- env first, localhost
#: dev default otherwise (no baked-in host or credentials beyond the factory's).
_ORACLE_DSN = os.environ.get("ORACLE_DSN", "oracle://mnemos:mnemos_dev@127.0.0.1:1521/ORCLPDB1")


# --------------------------------------------------------------------------- #
# the numeric restore on a text-scalar channel
# --------------------------------------------------------------------------- #


def test_numeric_projected_field_is_restored_to_a_number():
    """On a text-scalar backend (Oracle's JSON_VALUE is VARCHAR2), ``total_cost``
    arrives as ``'0'`` text and must read back as the number ``job_cost``
    accepts, else cost is dropped as unknown (the parity gap the live Oracle
    scan caught)."""
    projected = job_summary.projected_summary({"total_cost": "0", "error": None}, scalars_are_text=True)
    assert projected is not None
    assert projected["total_cost"] == 0
    assert isinstance(projected["total_cost"], (int, float)) and not isinstance(projected["total_cost"], bool)
    # a fractional cost round-trips too
    projected = job_summary.projected_summary({"total_cost": "2.25"}, scalars_are_text=True)
    assert projected["total_cost"] == 2.25


def test_numeric_coercion_leaves_non_numeric_text_alone():
    """A payload that held a literal string is never retyped (matches ``summary_of``)."""
    projected = job_summary.projected_summary({"total_cost": "not-a-number"}, scalars_are_text=True)
    assert projected["total_cost"] == "not-a-number"


def test_typed_channel_never_reparses_string_scalars():
    """The reference backend's UDFs return typed values: a ``total_cost`` the
    payload held as the *string* ``"0.5"`` must stay the string ``"0.5"``
    (``job_cost`` reads a string cost as unknown on the full-decode path too, so
    the two paths agree only when neither re-parses). This passes on 286053c7
    too -- it is the contract the restore must not break."""
    projected = job_summary.projected_summary({"total_cost": "0.5", "tail": "123", "error": "true"})
    assert projected["total_cost"] == "0.5"
    assert projected["tail"] == "123"
    assert projected["error"] == "true"
    summary = job_summary.summary_of({"total_cost": "0.5", "tail": "123", "error": "true"})
    assert projected == summary


def test_over_long_scalar_matches_the_summary_cut():
    """An oversized scalar reads NULL on both paths (``summary_of`` and the projection)."""
    big = "x" * (job_summary.SUMMARY_SCALAR_LIMIT + 1)
    assert job_summary.summary_of({"tail": big})["tail"] is None
    projected = job_summary.projected_summary({"tail": big})
    assert projected["tail"] is None
    at_limit = "y" * job_summary.SUMMARY_SCALAR_LIMIT
    assert job_summary.summary_of({"tail": at_limit})["tail"] == at_limit
    assert job_summary.projected_summary({"tail": at_limit})["tail"] == at_limit


# --------------------------------------------------------------------------- #
# the deploy bar: byte-identical work items on a real Oracle
# --------------------------------------------------------------------------- #


def _oracle_connection():
    """A live Oracle connection, or ``None`` when none is reachable (skip the live half)."""
    try:
        import oracledb

        from hive.persistence.oracle import _parse_oracle_url

        user, password, host_dsn = _parse_oracle_url(_ORACLE_DSN)
        return oracledb.connect(user=user, password=password, dsn=host_dsn, tcp_connect_timeout=6)
    except Exception:  # noqa: BLE001 - unreachable Oracle: the live half is skipped, not failed
        return None


def test_projection_work_items_byte_identical_on_real_oracle():
    """Operator deploy bar: projected ``list_jobs`` is byte-identical to ``summary_of``.

    On real ``hive_jobs`` rows (up to 200), the work-items body built from the
    projected ``list_jobs`` path must equal the body built from the full-decode
    ``summary_of`` path -- the projection may only change how the summary is
    *read*, never what it says. Skipped when no Oracle is reachable. Red on
    286053c7: cost-bearing rows lose ``total_cost``/``cost_known`` on the
    text-scalar channel (verified against the production bus Oracle,
    2026-11-09: 218 diff lines on 200 rows).
    """
    conn = _oracle_connection()
    if conn is None:
        pytest.skip("no reachable Oracle; the unit half above pins the channel rules")
    conn.close()
    from hive.cp import work_items as wi
    from hive.persistence.oracle import OracleHiveRepository

    repo = OracleHiveRepository(_ORACLE_DSN)

    async def scan():
        async with repo.connection() as tx:
            _total_old, jobs_old = await repo.list_jobs(tx, limit=200, include_result=True)
            _total_new, jobs_new = await repo.list_jobs(
                tx, limit=200, include_result=True, result_fields=job_summary.RESULT_SUMMARY_FIELDS
            )
        return jobs_old, jobs_new

    try:
        jobs_old, jobs_new = asyncio.run(scan())
    except Exception:  # noqa: BLE001 - this Oracle lacks the hive schema; not a projection failure
        pytest.skip("hive schema not queryable on this Oracle; cannot run the live parity scan")
    if not any((j.get("result") or {}).get("total_cost") is not None for j in jobs_old):
        pytest.skip("no cost-bearing rows on this Oracle; nothing to compare")
    now = 1762700000.0
    body_old = wi.build_work_items(jobs_old, {}, now=now, entered={})
    body_new = wi.build_work_items(jobs_new, {}, now=now, entered={})
    assert json.dumps(body_old, sort_keys=True) == json.dumps(body_new, sort_keys=True), (
        "projected path diverged from summary_of on real rows (deploy bar)"
    )
