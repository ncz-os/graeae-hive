"""Read-only shared facts derived from the lifecycle snapshot.

These helpers expose existing facts to loops with one vocabulary. They do not
decide whether a fact is sufficient for a particular policy.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

SuiteCapability = Literal["declared", "exempt", "unknown"]
AncestryValue = Literal[True, False, None]


@dataclass(frozen=True)
class Ancestry:
    value: AncestryValue
    provenance: str


def judged_head(row: Mapping[str, Any]) -> str:
    from hive.cp import heads

    return heads.judged_head(row)


def target_tip(row: Mapping[str, Any]) -> str:
    """The target tip recorded in this snapshot row, if any."""
    return str(row.get("target_sha") or "").strip()


def suite_capability(gap: str | None) -> SuiteCapability:
    """Classify the existing verifier suite-gap answer without changing its policy."""
    if gap is None:
        return "unknown"
    if not gap:
        return "declared"
    if gap == "verification kind none" or gap.startswith("listed in HIVE_CP_NO_SUITE_REPOS"):
        return "exempt"
    return "unknown"


def ancestry(value: AncestryValue, provenance: str) -> Ancestry:
    """Attach the source of a tri-state ancestry result supplied by the tick."""
    return Ancestry(value=value, provenance=provenance)


def review_at_head(row: Mapping[str, Any], head: str | None = None) -> bool:
    """Whether a snapshot contains an exact-head approval model."""
    wanted = str(head or judged_head(row)).strip()
    return bool(wanted and row.get("approve_models_at_head"))


def quorum(row: Mapping[str, Any]) -> tuple[str, ...]:
    """The exact-head approval models already recorded in the snapshot."""
    return tuple(str(model).strip() for model in row.get("approve_models_at_head") or () if str(model or "").strip())


def open_child(rows: Iterable[Mapping[str, Any]]) -> dict[str, dict[str, list[Mapping[str, Any]]]]:
    """Open review and verification children as classified by the runner."""
    from hive.cp.runner import open_children

    return open_children(rows)


def branch_holder(rows: Iterable[Mapping[str, Any]], *, now: float) -> dict[str, Any]:
    """Branch ownership facts from the lifecycle snapshot."""
    from hive.cp.branch_items import holders

    return holders(rows, now=now)

