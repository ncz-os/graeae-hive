"""Monthly provider budget gate: a model over its ceiling serves the hard lane only (operator 2026-11-11).

Operator 2026-11-11 16:10Z: DeepSeek month-to-date $256.64 against a $100/month ceiling ("make more use out of agy
and freebuff to lower burn rate"). The fleet spend meter (fleet-ops ``gitops/fleet/spend-meter``, PYTHIA) reads the
real DeepSeek balance every 10 minutes and writes a small JSON file naming every model over its ceiling::

    {"schema_version": 1, "at": "2026-11-11T16:20:00Z",
     "over": {"deepseek-flash": {"mtd_usd": 257.1, "ceiling_usd": 100, "hard_lane_tiers": ["heavy", "critical"]}}}

``HIVE_BUDGET_OVER_FILE`` names that file. While a model is listed, :func:`blocks` keeps it off every row whose tier
is not one of its ``hard_lane_tiers`` (default heavy and critical: the only rows whose review floor it alone meets)
and off every caller that has no tier (pool fall-through, reroutes). Unset variable, missing or unreadable file:
nothing is blocked (today's behaviour). Names are matched through the strength snapshot's aliases
(:func:`hive.review_policy.canonical`), so ``deepseek``/``deepseek-direct`` are ``deepseek-flash`` while the Freebuff
seat's ``deepseek-v4.1-flash`` (free) is a different model and is never blocked by it.
"""

from __future__ import annotations

import json
import os
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

ENV = "HIVE_BUDGET_OVER_FILE"
#: The tiers a listed model still serves when its entry names none.
DEFAULT_HARD_LANE_TIERS = ("heavy", "critical")

_CACHE: dict[str, Any] = {"key": None, "over": {}}
_LOCK = threading.Lock()


def path(env: Mapping[str, str] | None = None) -> Path | None:
    raw = str((env if env is not None else os.environ).get(ENV) or "").strip()
    return Path(raw) if raw else None


def _over(env: Mapping[str, str] | None = None) -> dict[str, Mapping[str, Any]]:
    target = path(env)
    if target is None:
        return {}
    try:
        st = target.stat()
    except OSError:
        return {}
    key = (str(target), st.st_mtime_ns, st.st_size)
    with _LOCK:
        if _CACHE["key"] != key:
            try:
                data = json.loads(target.read_text())
            except (OSError, ValueError):
                data = {}
            over = data.get("over") if isinstance(data, Mapping) else None
            _CACHE.update(
                key=key,
                over={str(k): v for k, v in (over or {}).items() if isinstance(v, Mapping)}
                if isinstance(over, Mapping)
                else {},
            )
        return dict(_CACHE["over"])


def _canonical(model: Any) -> str:
    from hive import review_policy

    return str(review_policy.canonical(model) or "").strip().lower()


def entry(model: Any, env: Mapping[str, str] | None = None) -> Mapping[str, Any] | None:
    """The over-budget entry naming ``model`` (any alias), or None."""
    over = _over(env)
    if not over or not str(model or "").strip():
        return None
    want = _canonical(model)
    for name, row in over.items():
        if _canonical(name) == want:
            return row
    return None


def blocks(model: Any, tier: Any, env: Mapping[str, str] | None = None) -> bool:
    """Whether ``model`` is over budget for work of ``tier`` (None: a caller with no tier, never the hard lane)."""
    row = entry(model, env)
    if row is None:
        return False
    tiers = row.get("hard_lane_tiers")
    if not isinstance(tiers, (list, tuple)):
        tiers = DEFAULT_HARD_LANE_TIERS
    allowed = {str(t or "").strip().lower() for t in tiers}
    return str(tier or "").strip().lower() not in allowed
