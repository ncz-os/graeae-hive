"""Work complexity tags and the reviewer-role order they select.

Operator 2026-11-08 21:00Z: jobs carry ``light | standard | heavy | critical``,
set by the submitter and recomputed from the delivered diff, never downgraded.
The fabric places review demand by that tier. This module is the pure tier
table and the diff classifier; role names (not model names) are the output.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

LIGHT = "light"
STANDARD = "standard"
HEAVY = "heavy"
CRITICAL = "critical"
TAGS = (LIGHT, STANDARD, HEAVY, CRITICAL)
_RANK = {tag: i for i, tag in enumerate(TAGS)}

#: Files whose change makes a review critical regardless of size.
CRITICAL_MARKERS = (
    "auth",
    "authentication",
    "authorization",
    "security",
    "secret",
    "credential",
    "payment",
    "billing",
    "migration",
    "schema",
    "crypto",
    "permission",
)
#: A light diff is docs/tests/config only.
_DOC_SUFFIXES = (".md", ".rst", ".txt", ".adoc")
_TEST_MARKERS = ("/test", "test_", "_test.", "/tests/", "conftest.py")
_CONFIG_SUFFIXES = (".toml", ".yaml", ".yml", ".json", ".ini", ".cfg", ".conf", ".example")

#: Reviewer role preference per tier. Local and free units come first; paid
#: strong APIs are the last rung. Critical names a second slot from another
#: family, which the caller enforces with the non-author rule.
REVIEW_ROLES = {
    LIGHT: ("reviewer.light-api", "reviewer.local-gpu", "reviewer.free-api"),
    STANDARD: ("reviewer.local-gpu", "reviewer.free-api", "reviewer.light-api", "reviewer.strong-api"),
    HEAVY: ("reviewer.local-gpu", "reviewer.free-api", "reviewer.strong-api"),
    CRITICAL: ("reviewer.strong-api", "reviewer.local-gpu", "reviewer.free-api"),
}


def _files(diff: Mapping[str, Any]) -> list[str]:
    raw = diff.get("files") or diff.get("files_changed") or []
    if isinstance(raw, str):
        raw = raw.splitlines()
    return [str(item).strip().lower() for item in raw if str(item or "").strip()]


def _lines(diff: Mapping[str, Any]) -> int:
    for key in ("diff_lines", "lines_changed", "changed_lines"):
        try:
            return max(0, int(diff.get(key) or 0))
        except (TypeError, ValueError):
            continue
    return 0


def _is_critical(path: str) -> bool:
    """A marker must be a whole path segment or a prefix of one, not a substring."""
    import re

    parts = [part for part in re.split(r"[/_.-]", path) if part]
    return any(
        part == marker or part.startswith(marker + "_") or part.endswith("_" + marker) or part == marker + "s"
        for part in parts
        for marker in CRITICAL_MARKERS
    )


def _is_light(path: str) -> bool:
    return path.endswith(_DOC_SUFFIXES) or path.endswith(_CONFIG_SUFFIXES) or any(m in path for m in _TEST_MARKERS)


def classify_diff(diff: Mapping[str, Any]) -> str:
    """The computed tier from a delivered diff; absence of facts is standard."""
    files = _files(diff)
    lines = _lines(diff)
    if any(_is_critical(path) for path in files):
        return CRITICAL
    if lines >= 400 or len(files) >= 12:
        return HEAVY
    if files and all(_is_light(path) for path in files) and lines <= 200:
        return LIGHT
    return STANDARD


def effective_tag(submitted: Any, computed: Any) -> str:
    """The higher of the submitter's tag and the computed one (never downgrade); neither known is standard.

    It used to start from ``standard``, so ``effective_tag("light", "light")`` was ``standard`` and no work was
    ever light (Astra 2026-11-09)."""
    best = None
    for raw in (submitted, computed):
        tag = str(raw or "").strip().lower()
        if tag in _RANK and (best is None or _RANK[tag] > _RANK[best]):
            best = tag
    return best or STANDARD


def review_roles(tag: Any) -> tuple[str, ...]:
    """The role order for a review at ``tag``; unknown tags use standard."""
    return REVIEW_ROLES.get(str(tag or "").strip().lower(), REVIEW_ROLES[STANDARD])


def critical_pair(roles: Iterable[str]) -> bool:
    """Whether the chosen roles can supply the critical two-reviewer pair."""
    return len([role for role in roles if role.startswith("reviewer.")]) >= 2
