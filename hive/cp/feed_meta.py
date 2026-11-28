"""Scope and completeness for the dashboard's bus feeds (operator 2026-11-07, Astra audit finding b).

Every listing the dashboard reads says how much of the whole it carries, so a
client never renders a healthy zero for rows the bus did not send: ``1000 of
3521 jobs`` is a page, ``500 decisions`` with no total is unknown. One shape,
the ``page`` block::

    {"returned": 50, "limit": 50, "total": 234, "truncated": true, "complete": false}

``total`` is ``None`` when the bus cannot count cheaply; ``complete`` is then
``None`` (unknown), never ``True``.
"""

from __future__ import annotations

from typing import Any


def page(returned: int, *, limit: int | None, total: int | None = None) -> dict[str, Any]:
    """The ``page`` block for a listing of ``returned`` rows out of ``total`` (``None``: not counted)."""
    returned = max(int(returned or 0), 0)
    # a route function called directly (not through FastAPI) still holds its ``Query`` default
    limit = limit if isinstance(limit, int) and not isinstance(limit, bool) else None
    if total is None:
        truncated = limit is not None and returned >= int(limit)
        return {
            "returned": returned,
            "limit": limit,
            "total": None,
            "truncated": truncated,
            "complete": False if truncated else None,
        }
    total = max(int(total), returned)
    return {
        "returned": returned,
        "limit": limit,
        "total": total,
        "truncated": total > returned,
        "complete": total <= returned,
    }
