"""The one head every loop judges a lifecycle row at (2026-11-07).

Before this, the verifier read ``head_sha or delivered_head`` and the reviewer
``delivered_head or head_sha``. For a done-but-unmerged row the backfill moves
``head_sha`` to the branch tip ARGONAS holds now while ``delivered_head`` (from
the row's own result) still named the first push, so the two loops judged
different commits, and the verifier never matched its own finished children
(one fleet-ops head was verified 12 times in 72 h).

Rule: **the delivered head wins**. ``delivered_head`` is the head the row
delivered as the backfill last established it (the branch tip when the branch
moved after the result was written), and ``head_sha`` is only the fallback for
rows that carry no delivered fact. The backfill keeps the two equal whenever it
knows the tip, so in practice both name the same commit.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def _text(value: Any) -> str:
    return str(value or "").strip()


def judged_head(row: Mapping[str, Any]) -> str:
    """``delivered_head`` if the row carries one, else ``head_sha``, else ``""``."""
    if not isinstance(row, Mapping):
        return ""
    return _text(row.get("delivered_head")) or _text(row.get("head_sha"))
