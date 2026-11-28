"""Stable role slots for the capacity fabric (operator 2026-11-08 19:55Z).

A role slot is an idempotent, named unit of capacity that the allocator can
address without naming a model in code: ``author.local-gpu-a``,
``reviewer.free-api``, and so on. The role maps to models/routes/hosts in the
model registry; changing a model is a registry edit, not a code edit.

Pool capacity (the GPU slot budget, operator 2026-11-08 PRIORITY 0) is a
registry fact on the role: ``pool_author_ceiling``, ``pool_hard_ceiling``,
``pool_reserve``, ``pool_reserve_kinds``, ``pool_metrics_url`` and
``pool_default``. Code only does the arithmetic.

This module is only the reader. It does not place work and it has no default
slots: a registry with no ``[[role_slot]]`` section declares no role capacity,
which is the safe public-source default. The private fleet-ops overlay is a
full registry file named by ``HIVE_ROLE_REGISTRY``.
"""

from __future__ import annotations

import os
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_REGISTRY = Path(__file__).resolve().parent / "model-registry.toml"
OVERLAY_ENV = "HIVE_ROLE_REGISTRY"
CAPABILITIES = frozenset({"author", "review", "verify", "build", "embed"})
COST_CLASSES = frozenset({"local", "free", "cheap", "paid", "plan"})
HARD_CAPS = frozenset({"gpu_slots", "worker_slots", "minimax_plan"})
#: Pool metadata keys and their required TOML types (bool is rejected as int).
POOL_INT_KEYS = ("pool_author_ceiling", "pool_hard_ceiling", "pool_reserve")
POOL_LIST_KEYS = ("pool_reserve_kinds",)
POOL_STR_KEYS = ("pool_metrics_url",)
POOL_BOOL_KEYS = ("pool_default",)
#: Structural keys that live on RoleSlot fields, not in metadata. Pool capacity
#: keys stay in metadata (``gpu_slots.role_caps`` reads them).
STRUCTURAL_KEYS = frozenset({"name", "capabilities", "cost_class", "hard_cap_reason", "models", "hosts", "providers"})


@dataclass(frozen=True)
class RoleSlot:
    name: str
    capabilities: frozenset[str]
    cost_class: str
    #: 0 = first spill choice, 100 = last. The allocator sorts by this, then name.
    spill_rank: int = 100
    hard_cap_reason: str | None = None
    models: tuple[str, ...] = ()
    hosts: tuple[str, ...] = ()
    providers: tuple[str, ...] = ()
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "capabilities": sorted(self.capabilities),
            "cost_class": self.cost_class,
            "spill_rank": self.spill_rank,
            "hard_cap_reason": self.hard_cap_reason,
            "models": list(self.models),
            "hosts": list(self.hosts),
            "providers": list(self.providers),
            "metadata": dict(self.metadata),
        }


def _list(value: Any) -> tuple[str, ...]:
    if not isinstance(value, list):
        return ()
    return tuple(str(item).strip() for item in value if str(item or "").strip())


def _validate_pool_metadata(name: str, raw: Mapping[str, Any]) -> dict[str, Any]:
    """Known pool keys must have their declared types; anything else is metadata."""
    for key in POOL_INT_KEYS:
        if key in raw:
            value = raw[key]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{name}: {key} must be a non-negative integer")
    for key in POOL_LIST_KEYS:
        if key in raw and not isinstance(raw[key], list):
            raise ValueError(f"{name}: {key} must be a list of strings")
    for key in POOL_STR_KEYS:
        if key in raw and not isinstance(raw[key], str):
            raise ValueError(f"{name}: {key} must be a string")
    for key in POOL_BOOL_KEYS:
        if key in raw and not isinstance(raw[key], bool):
            raise ValueError(f"{name}: {key} must be a boolean")
    return {k: v for k, v in raw.items() if k not in STRUCTURAL_KEYS}


def load(path: str | Path = DEFAULT_REGISTRY) -> list[RoleSlot]:
    """Read ``[[role_slot]]`` rows; an absent section is an empty fabric."""
    with open(path, "rb") as handle:
        data = tomllib.load(handle)
    rows = data.get("role_slot") or []
    if not isinstance(rows, list):
        raise ValueError("role_slot must be an array of tables")
    out: list[RoleSlot] = []
    seen: set[str] = set()
    for raw in rows:
        if not isinstance(raw, Mapping):
            raise ValueError("a role_slot must be a table")
        name = str(raw.get("name") or "").strip()
        if not name or name in seen:
            raise ValueError(f"role_slot name must be unique and non-empty: {name!r}")
        capabilities = frozenset(_list(raw.get("capabilities")))
        if not capabilities or not capabilities <= CAPABILITIES:
            raise ValueError(f"{name}: capabilities must be a non-empty subset of {sorted(CAPABILITIES)}")
        cost = str(raw.get("cost_class") or "").strip().lower()
        if cost not in COST_CLASSES:
            raise ValueError(f"{name}: cost_class must be one of {sorted(COST_CLASSES)}")
        try:
            rank = int(raw.get("spill_rank", 100))
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{name}: spill_rank must be an integer") from exc
        if rank < 0 or rank > 100:
            raise ValueError(f"{name}: spill_rank must be within 0..100")
        hard = str(raw.get("hard_cap_reason") or "").strip() or None
        if hard is not None and hard not in HARD_CAPS:
            raise ValueError(f"{name}: hard_cap_reason must be one of {sorted(HARD_CAPS)}")
        metadata = _validate_pool_metadata(name, raw)
        seen.add(name)
        out.append(
            RoleSlot(
                name=name,
                capabilities=capabilities,
                cost_class=cost,
                spill_rank=rank,
                hard_cap_reason=hard,
                models=_list(raw.get("models")),
                hosts=_list(raw.get("hosts")),
                providers=_list(raw.get("providers")),
                metadata=metadata,
            )
        )
    return out


_CACHE: dict[str, tuple[tuple[Any, ...], list[RoleSlot]]] = {}


def load_default() -> list[RoleSlot]:
    """The registry the fleet runs: ``HIVE_ROLE_REGISTRY`` overlay, else the shipped file.

    Cached on (path, mtime_ns, size) so the claim hot path does not re-parse
    the TOML on every request; editing the file invalidates the cache.
    """
    override = str(os.environ.get(OVERLAY_ENV) or "").strip()
    path = Path(override) if override else DEFAULT_REGISTRY
    try:
        stat = path.stat()
        key = (str(path), stat.st_mtime_ns, stat.st_size)
    except OSError:
        return []
    cached = _CACHE.get(str(path))
    if cached and cached[0] == key:
        return cached[1]
    slots = load(path)
    _CACHE[str(path)] = (key, slots)
    return slots


def by_capability(slots: Iterable[RoleSlot], capability: str) -> list[RoleSlot]:
    """Roles that can serve ``capability``, first spill choice first."""
    return sorted(
        (slot for slot in slots if capability in slot.capabilities),
        key=lambda slot: (slot.spill_rank, slot.name),
    )


def pool_roles(slots: Iterable[RoleSlot]) -> list[RoleSlot]:
    """Roles that declare GPU slot capacity, stable order (spill, then name)."""
    return sorted(
        (slot for slot in slots if slot.hard_cap_reason == "gpu_slots"),
        key=lambda slot: (slot.spill_rank, slot.name),
    )


def _norm(value: Any) -> str:
    return str(value or "").strip().lower()


def pool_role_for_model(slots: Iterable[RoleSlot], model: Any) -> RoleSlot | None:
    """The pool role whose ``models`` contain ``model`` (first declared wins)."""
    wanted = _norm(model)
    if not wanted:
        return None
    for slot in pool_roles(slots):
        if wanted in {_norm(item) for item in slot.models}:
            return slot
    return None


def default_pool_role(slots: Iterable[RoleSlot]) -> RoleSlot | None:
    """The pool role unpinned jobs land on (``pool_default = true``)."""
    for slot in pool_roles(slots):
        if slot.metadata.get("pool_default") is True:
            return slot
    return None
