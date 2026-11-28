"""The lane-B predicate the supersession pass and the bus both use (2026-11-13, Opus attack review).

Lane B (the owner's repositories: riskyeats, etlantis, calliope) is never touched by an automatic close. The control
plane's own ``bus_client.exclusion_reason`` matches a name only as a WHOLE token, so ``riskyeats-v2``, ``etlantis_core``
or ``calliope-engine`` slipped past it. This predicate matches by PREFIX: a lane-B token at the start of a word
(anything not a letter or digit before it) in the row's repo, branch, project or the start of its description is a
hit, so ``riskyeats-v2``, ``RiskyEats.git``, ``ncz-os/riskyeats`` and ``hv/etlantis_core-fix`` all are. A hit is
enough to refuse a supersession close; it is a refusal, never a classification, so it errs wide.

Not a hit, by design: a name that merely CONTAINS a token mid-word (``myriskyeats``) or only resembles one
(``riskyeating-notes``).

``HIVE_CP_LIVE_EXCLUDE_REPOS`` (comma-separated) only ADDS tokens, exactly as for ``bus_client``. One module, so the
client pass (``hive.cp.supersede``) and the bus handler (``hive.bus.routers.admin``) cannot disagree.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from typing import Any

TOKENS = ("riskyeats", "etlantis", "calliope")
EXCLUDE_ENV = "HIVE_CP_LIVE_EXCLUDE_REPOS"
#: how much of a row's description is read (the delivery preamble names the repository first)
DESCRIPTION_CHARS = 800
FIELDS = ("repo", "head_branch", "project")


def tokens(env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """The default tokens plus whatever the environment adds (never fewer than the defaults)."""
    source = os.environ if env is None else env
    extra = [part.strip().lower() for part in str(source.get(EXCLUDE_ENV) or "").split(",") if part.strip()]
    return tuple(dict.fromkeys([*TOKENS, *extra]))


def hit(row: Any, env: Mapping[str, str] | None = None) -> bool:
    """Whether any lane-B token starts a word in the row's repo, branch, project or description. Never raises."""
    if not isinstance(row, Mapping):
        return False
    text = "\n".join(str(row.get(name) or "") for name in FIELDS)
    text += "\n" + str(row.get("description") or "")[:DESCRIPTION_CHARS]
    pattern = "(?<![a-z0-9])(?:" + "|".join(re.escape(t) for t in tokens(env)) + ")"
    return re.search(pattern, text.lower()) is not None


#: repositories the gate's lane-B exclusion must never switch off, whatever ``HIVE_CP_LIVE_EXCLUDE_REPOS`` says
GATE_PROTECTED = ("graeae-hive", "mnemos", "zoder", "fleet-ops")
_SEPARATORS = "-_."


def _last_segment(value: Any) -> str:
    """The repository name of a repo / project value: its LAST path segment, lower-case, ``.git`` stripped.

    ``ncz-os/RiskyEats.git``, ``https://gitlab.com/ncz-os/riskyeats.git`` and ``git@gitlab.com:ncz-os/riskyeats.git``
    all end in ``riskyeats``. Only the last segment is a repository name: an org or a host (``ncz-os``, ``gitlab.com``,
    ``https:``) is shared by repos that are not lane B, so it must never match.
    """
    parts = [p for p in re.split(r"[/:@\\]", str(value or "").strip().lower()) if p]
    return parts[-1].removesuffix(".git").strip() if parts else ""


def _segment_matches(segment: str, token: str) -> bool:
    return segment == token or (segment.startswith(token) and segment[len(token)] in _SEPARATORS)


def gate_tokens(env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """The tokens the ENGINE GATE exempts: the defaults plus env additions that cannot switch a protected repo off.

    For a gate a wide match is fail-OPEN (the row is never gated), so ``HIVE_CP_LIVE_EXCLUDE_REPOS`` additions that would
    match graeae-hive, mnemos, zoder or fleet-ops (``graeae-hive`` itself, or a prefix-word of it) are ignored.
    """
    extra = [t for t in tokens(env) if t not in TOKENS]
    safe = [t for t in extra if not any(_segment_matches(p, t) for p in GATE_PROTECTED)]
    return (*TOKENS, *dict.fromkeys(safe))


def gate_hit(row: Any, env: Mapping[str, str] | None = None) -> bool:
    """Whether the ENGINE GATE leaves this row alone (lane B). Narrower than :func:`hit`, on purpose.

    Matches the LAST path segment of the row's ``repo`` and ``project`` only: a segment that IS a lane-B token or starts with one
    followed by ``-``, ``_`` or ``.`` (``riskyeats``, ``RiskyEats.git``, ``ncz-os/riskyeats``, ``riskyeats-staging``).
    ``myriskyeats``, ``risky-eats`` and ``etl-antis`` do not match. The branch and the description are never read: a
    graeae-hive row whose text mentions calliope is still gated (:func:`hit` is the wide, refusal-side predicate).
    """
    if not isinstance(row, Mapping):
        return False
    wanted = gate_tokens(env)
    for name in ("repo", "project"):
        segment = _last_segment(row.get(name))
        if segment and any(_segment_matches(segment, token) for token in wanted):
            return True
    return False
