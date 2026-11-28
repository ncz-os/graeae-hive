"""Work-item projection: compact job summary (perf order 2026-11-08).

``GET /v1/work-items`` builds its ledger from up to ``JOB_SCAN_MAX`` (5000)
job rows, and ``hive.cp.work_items`` reads a HANDFUL of result fields per row.
Before this change the router decoded each row's WHOLE result payload -- a
1 MB blob cost as much as the summary it carried, per row, per build
(``jobs_scanned`` rows every cache expiry). ``GET /v1/hive/overview`` and the
lifecycle reader ride the same cached build.

The projection selects exactly the fields below in SQL (``JSON_VALUE`` for
scalars, ``JSON_QUERY`` for the two nested objects; both are the common dialect
the reference backend registers as UDFs and every translating backend has
natively), and the builder reconstructs ``result`` from them, so the items the
router serves are byte-identical to the full-decode build.

WHICH FIELDS (the documented list, with the reader that consumes each)
---------------------------------------------------------------------
Scalar fields (``JSON_VALUE(result,'$.<field>')``):

* ``total_cost``  -- :func:`hive.cp.work_items.job_cost` (``hive/cp/work_items.py:76``),
  the run's spend when the worker records it as a number.
* ``error``       -- :func:`job_cost` (``hive/cp/work_items.py:83``), the
  ``"total_cost_usd": N`` fallback when ``total_cost`` is absent (text scan).
* ``tail``        -- :func:`job_cost` (``hive/cp/work_items.py:83``), same
  fallback: zoder prints its usage frame here.
* ``model``       -- :func:`hive.cp.work_items.job_model` (``hive/cp/work_items.py:113``),
  the last-resort model name for any job.
* ``review_model``-- :func:`job_model` (``hive/cp/work_items.py:109``), a
  review child's reviewer model when the verdict object does not name one.
* ``remote_verified`` -- :func:`hive.review_verdict.child_verdict`
  (``hive/review_verdict.py:57``): which sha the review really left the
  branch at -- gates the approve verdict word :func:`hive.cp.work_items.job_verdict`
  (``hive/cp/work_items.py:123``) reads.
* ``remote_sha``  -- :func:`child_verdict` (``hive/review_verdict.py:57``),
  the reviewed head when ``remote_verified`` is true.
* ``head_sha``    -- :func:`child_verdict` (``hive/review_verdict.py:58``),
  the fallback reviewed head.

Nested-object fields (``JSON_QUERY(result,'$.<field>')``):

* ``reviewer``    -- :func:`child_verdict` (``hive/review_verdict.py:49``)
  reads ``reviewer.verdict`` (the verdict word) and ``reviewer.model``
  (the FB40 named-model gate); :func:`job_model` (``hive/cp/work_items.py:107``)
  reads ``reviewer.model``. The whole object is kept so any of its members
  (``display`` / ``family`` included) survive for the builder unchanged.
* ``verdict``     -- :func:`child_verdict` (``hive/review_verdict.py:46``)
  reads the legacy ``verdict.verdict`` / ``verdict.model`` shape;
  :func:`job_model` (``hive/cp/work_items.py:108``) reads ``verdict.model``.

Nothing else in ``result`` reaches the builder: host / started / ended /
status / branch / kind / parent_job_id all come from the row columns, never
from ``result``. If a reader starts consuming another ``result`` field, this
list must grow with it -- the router test
``tests/cp/test_work_items_projection_20261108.py`` pins the exact set.

Every row reconstructs ``result`` holding ONLY these fields. Because the
builder reads only these fields, that reconstruction is output-identical to
the full decode (``tests/cp/test_work_items_summary_parity_20261109.py``
proves it on recorded rows, old path vs new).
"""

from __future__ import annotations

import json
from typing import Any

#: The exact result fields ``hive.cp.work_items`` reads (see the module
#: docstring for the file:line list). This is the whole summary.
RESULT_SUMMARY_FIELDS = (
    "total_cost",
    "error",
    "tail",
    "reviewer",
    "verdict",
    "review_model",
    "model",
    "remote_verified",
    "remote_sha",
    "head_sha",
    # WHY an item aborted (operator 2026-11-09 21:20Z item 2): the outcome
    # split reads these to show a reason on every aborted work item.
    "close_reason",
    "failure_reason",
    "last_decline_reason",
)
#: result fields whose members the builder reads: projected with ``JSON_QUERY``
#: so the whole object survives (``JSON_VALUE`` on an object yields NULL on Oracle).
SUMMARY_OBJECT_FIELDS = ("reviewer", "verdict", "close_reason")
#: the compact summary's own key (``{"summary": {...}}``)
SUMMARY_KEY = "summary"
#: Numeric fields the text-scalar channels read back as number-as-text (Oracle's
#: ``JSON_VALUE`` returns VARCHAR2, so ``total_cost`` arrives as ``'0'`` /
#: ``'2.25'``). :func:`projected_summary` restores these to numbers ONLY on a
#: text-scalar channel (``scalars_are_text=True``); the typed reference channel
#: keeps its no-re-parse contract (a payload number stored as the *string*
#: ``"0.5"`` survives unchanged there). Without the restore the builder reads
#: the text as unknown cost -- the deploy-bar gap the live Oracle scan caught
#: (2026-11-09: ``"cost_known": 1 -> 0`` on 100 real rows).
SUMMARY_NUMERIC_FIELDS = ("total_cost",)
#: The scalar length at which the SQL projection reads a value as NULL: Oracle
#: ``JSON_VALUE`` returns VARCHAR2(4000), so a longer scalar reads NULL there.
#: :func:`summary_of` mirrors the same cut so both paths hand the builder one shape.
SUMMARY_SCALAR_LIMIT = 4000


def _json_path(field: str) -> str:
    """The ``JSON_VALUE``/``JSON_QUERY`` path for one result field (a plain member name)."""
    return f"$.{field}"


def build_summary_sql(fields: tuple[str, ...] = RESULT_SUMMARY_FIELDS) -> str:
    """The SELECT-list fragment that projects ``result`` down to ``fields``.

    Written in the common dialect: ``JSON_VALUE`` for scalars, and for each
    object field ``COALESCE(JSON_QUERY(...), JSON_VALUE(...))`` -- ``JSON_QUERY``
    returns the member as JSON text when it is an object/array and NULL when it
    is a scalar, so the ``JSON_VALUE`` fallback keeps a bare-string ``reviewer``
    / ``verdict`` (JSON_QUERY's scalar NULL would otherwise drop it and the
    summary would differ from the full payload). ``JSON_VALUE`` is NULL for an
    object on Oracle, so the two never disagree; the ``COALESCE`` is plain SQL
    every backend's translator carries through.
    """
    out = []
    for field in fields:
        path = _json_path(field)
        if field in SUMMARY_OBJECT_FIELDS:
            out.append(
                f"COALESCE(JSON_QUERY(result,'{path}'), JSON_VALUE(result,'{path}'))"
            )
        else:
            out.append(f"JSON_VALUE(result,'{path}')")
    return ", ".join(out)


def summary_of(result: Any) -> dict[str, Any] | None:
    """The compact summary of a full result payload: only the fields the builder reads.

    ``None`` when there is nothing to summarize (no result, or a payload that
    is not an object) -- the same rows that carry no usable result today.
    Both paths produce the same shape: a scalar string past
    ``SUMMARY_SCALAR_LIMIT`` reads NULL, exactly as the SQL projection does.
    """
    if not isinstance(result, dict):
        return None
    out: dict[str, Any] = {}
    for field in RESULT_SUMMARY_FIELDS:
        value = result.get(field)
        if isinstance(value, str) and len(value) > SUMMARY_SCALAR_LIMIT:
            value = None  # what the SQL projection reads: an oversized scalar is NULL
        out[field] = value
    return out


#: fields the projection returns as booleans: the SQL/JSON scalars come back
#: as the text ``true``/``false`` on every backend, so they are coerced back
#: before the builder sees them (``child_verdict`` tests ``is True``).
SUMMARY_BOOLEAN_FIELDS = ("remote_verified",)


def _decode_object(value: Any) -> Any:
    """A projected object field: ``JSON_QUERY`` hands back compact JSON text.

    Only text that actually *is* a JSON container (starts with ``{`` or ``[``
    after whitespace) is decoded to the object; a JSON-encoded scalar string
    (``"\\"value\\""`` -- what a backend that wraps scalars in ``JSON_QUERY``
    could hand back instead of the standard NULL) is unwrapped to its string,
    matching the raw scalar a ``JSON_VALUE`` would have returned; anything else
    -- a literal string, a number spelled as text, a malformed fragment -- is
    handed through **unchanged**, so the value is never retyped. That mirrors
    :func:`summary_of`, which keeps whatever the full payload held.
    ``JSON_QUERY`` returns container text or NULL per the SQL/JSON standard; the
    quoted-string unwrap is purely defensive for a non-conforming backend.
    """
    if not isinstance(value, str):
        return value
    head = value.lstrip()[:1]
    if head in ("{", "["):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return value
    if head == '"':
        # a JSON-encoded scalar string: unwrap to the string it encodes, so the
        # builder sees the bare value, exactly as a JSON_VALUE scalar read
        try:
            decoded = json.loads(value)
        except (TypeError, ValueError):
            return value
        return decoded if isinstance(decoded, str) else value
    return value  # not a JSON container or encoded string: keep as-is


def _to_num(value: Any) -> Any:
    """A projected numeric field on a text-scalar channel: number-as-text -> number.

    ``'0'`` / ``'2.25'`` (what Oracle's VARCHAR2 ``JSON_VALUE`` returns) reads
    back as the number ``job_cost`` accepts. A non-numeric string is the
    payload's own text and is returned unchanged (matching ``summary_of``);
    already-typed values pass through.
    """
    if isinstance(value, bool) or not isinstance(value, str):
        return value
    try:
        return int(value)
    except ValueError:
        pass
    try:
        return float(value)
    except ValueError:
        return value


def projected_summary(values: dict[str, Any], *, scalars_are_text: bool = False) -> dict[str, Any] | None:
    """The summary dict built from SQL-projected column values.

    ``values`` maps each projected field to the value its SQL column returned:
    scalars as already-typed values (number / bool / str / NULL), the object
    fields as compact JSON text. Scalars are NEVER re-parsed as JSON -- a
    ``tail`` of ``"123"`` or an ``error`` of ``"null"`` is the *text* the
    worker wrote, not a number or a missing value, and re-parsing it would
    silently change the builder's cost reading (the parity bug this function
    replaces). Only a container-shaped object field is decoded, and only a
    boolean field's ``true``/``false`` text is coerced; every other value is
    passed through untouched, so the builder sees exactly what
    :func:`summary_of` would have handed it from the full payload.

    ``scalars_are_text`` marks a text-scalar channel (Oracle / Postgres / MySQL
    / DB2 native ``JSON_VALUE`` returns text): there a numeric field's
    number-as-text is restored to a number via :func:`_to_num`, and only for
    :data:`SUMMARY_NUMERIC_FIELDS` -- every other scalar keeps the no-re-parse
    rule. The typed reference channel (SQLite UDFs) defaults to ``False`` and
    is never re-typed.

    Returns ``None`` when there is nothing to project (an empty mapping -- the
    empty ``zip`` of a mismatched column slice) or when ``values`` is not a mapping.
    A mapping missing a field still yields every documented key (missing -> the
    value it holds, usually ``None``), so the builder always sees one shape.
    """
    if not isinstance(values, dict) or not values:
        return None
    out: dict[str, Any] = {}
    for field in RESULT_SUMMARY_FIELDS:
        value = values.get(field)
        if field in SUMMARY_OBJECT_FIELDS:
            out[field] = _decode_object(value)
        elif field in SUMMARY_BOOLEAN_FIELDS:
            out[field] = _to_bool(value)
        elif scalars_are_text and field in SUMMARY_NUMERIC_FIELDS:
            out[field] = _to_num(value)
        else:
            out[field] = value
        # the exact summary_of rule: an oversized scalar reads NULL. The
        # Oracle projection carries the value over (its RETURNING is wide
        # because VARCHAR2(4000) is byte-capped); this keeps the two paths
        # byte-identical for multibyte scalars at the 4000-char boundary.
        if isinstance(out[field], str) and len(out[field]) > SUMMARY_SCALAR_LIMIT:
            out[field] = None
    return out


def _to_bool(value: Any) -> Any:
    """A projected boolean field: ``true``/``false`` text (or a typed bool) -> ``bool``.

    Any other value -- ``None``, a number, a string the payload held literally
    such as ``"yes"`` -- is returned **unchanged**, never coerced to ``None``,
    so it matches what :func:`summary_of` hands the builder from the full
    payload. Consumers test identity (``x is True``), so an untouched ``"yes"``
    behaves exactly as it does today.
    """
    if value is True or value is False:
        return value
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered == "true":
            return True
        if lowered == "false":
            return False
    return value


def summary_result(payload: Any) -> Any:
    """Turn one result column into a result the builder can read.

    ``None``/empty -> ``None`` (a row with no result); an already-compact dict
    -> itself; a JSON string -> decoded, falling back to the raw text when the
    payload is not JSON. Used where ``result`` arrives as a full JSON blob
    (``summarize_rows``); the SQL projection path uses :func:`projected_summary`
    on typed scalars and never re-parses them.
    """
    if payload is None or payload == "":
        return None
    if isinstance(payload, dict):
        if SUMMARY_KEY in payload and set(payload) == {SUMMARY_KEY}:
            return payload[SUMMARY_KEY]
        return payload
    if isinstance(payload, bytes):
        payload = payload.decode("utf-8", errors="replace")
    if isinstance(payload, str):
        try:
            return json.loads(payload)
        except (TypeError, ValueError):
            return payload
    return payload


def summarize_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Copy ``rows`` so each carries the compact summary under ``result``.

    The row itself is never mutated: callers may hold rows they still read as
    full payloads (the router's listing contract is unchanged for them).
    """
    out: list[dict[str, Any]] = []
    for row in rows:
        copy = dict(row)
        if "result" in copy:
            copy["result"] = summary_result(copy["result"])
        out.append(copy)
    return out
