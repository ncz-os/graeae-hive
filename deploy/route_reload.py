"""Route reload at job boundaries (pure helpers; no network, no globals).

The worker reads its route (ladder, author agent, reviewers) from environment
variables at import. A route change therefore used to need a unit restart,
which kills a running job. The manifest client now writes the route as a
systemd drop-in (``Environment=HIVE_NAME=token`` lines). When ``HIVE_ROUTE_FILE``
names that file, the worker re-reads it between jobs and applies it to the NEXT
job only. This module parses and validates the file and tracks what was last
applied; ``hive_worker.reload_route_at_boundary`` rebinds the worker globals.

Unset ``HIVE_ROUTE_FILE`` disables the feature entirely (today's behaviour).
An unreadable or invalid file never changes the route in use.
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass, field

ROUTE_FILE_ENV = "HIVE_ROUTE_FILE"
MAX_ROUTE_BYTES = 65536
ROUTE_KEYS = (
    "HIVE_ZODER_AGENT",
    "HIVE_ZODER_REVIEWER",
    "HIVE_CODEX_REVIEWER",
    "HIVE_ZODER_LADDER",
)
_LINE = re.compile(r"^Environment=(HIVE_[A-Z0-9_]+)=([^\s\"']+)$")
_TOKEN = re.compile(r"^[A-Za-z0-9_.:/@+-]+$")


class RouteError(ValueError):
    """The route file is unusable; the previous route stays in use."""


def parse_route(text: str) -> dict[str, str]:
    """HIVE_ route values of a drop-in. Any HIVE_ line that is not exactly
    ``Environment=HIVE_NAME=token`` is an error, never a silent skip."""
    env: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "HIVE_" not in line:
            continue
        match = _LINE.match(line)
        if not match:
            raise RouteError("unparsable route line")
        env[match.group(1)] = match.group(2)
    return env


def validate_route(env: dict[str, str]) -> dict[str, str]:
    """The route keys this worker applies, each a safe token (ladder: comma list)."""
    out: dict[str, str] = {}
    for key in ROUTE_KEYS:
        value = env.get(key, "")
        if not value:
            continue
        parts = value.split(",") if key == "HIVE_ZODER_LADDER" else [value]
        if any(not _TOKEN.match(part) for part in parts):
            raise RouteError("unsafe value for " + key)
        out[key] = value
    if not out.get("HIVE_ZODER_LADDER"):
        raise RouteError("route has no ladder")
    return out


@dataclass
class RouteReloader:
    """Tracks the route file between jobs. ``poll`` is cheap when unchanged."""

    path: str = ""
    signature: tuple[int, int] | None = None
    applied_hash: str = ""
    pending_hash: str = ""
    status: str = "unchanged"
    reason: str = ""
    history: list[str] = field(default_factory=list)

    @classmethod
    def from_env(cls) -> "RouteReloader":
        return cls(path=os.environ.get(ROUTE_FILE_ENV, "").strip())

    @property
    def enabled(self) -> bool:
        return bool(self.path)

    def poll(self) -> dict[str, str] | None:
        """New validated route when the file changed since the last poll, else None.

        Sets ``status``: ``unchanged`` | ``ok`` | ``rejected`` (with ``reason``).
        A rejected file is remembered by signature so it is logged once.
        """
        if not self.enabled:
            return None
        try:
            info = os.stat(self.path)
        except OSError:
            self.status, self.reason = "unchanged", "route file absent"
            return None
        signature = (info.st_mtime_ns, info.st_size)
        if signature == self.signature:
            return None
        try:
            with open(self.path, "rb") as handle:
                data = handle.read(MAX_ROUTE_BYTES + 1)
        except OSError:
            # transient (a lock, a non-atomic replace): do NOT remember the signature, so the next poll retries
            self.status, self.reason = "rejected", "route file unreadable"
            return None
        self.signature = signature
        try:
            if len(data) > MAX_ROUTE_BYTES:
                raise RouteError("route file too large")
            route = validate_route(parse_route(data.decode("utf-8")))
        except (UnicodeDecodeError, RouteError) as exc:
            self.status = "rejected"
            self.reason = str(exc) if isinstance(exc, RouteError) else "route file unreadable"
            return None
        digest = hashlib.sha256(data).hexdigest()
        if digest == self.applied_hash:
            self.status, self.reason = "unchanged", ""
            return None
        self.pending_hash = digest
        return route

    def accept(self) -> None:
        """The caller applied the route returned by the last ``poll``."""
        self.applied_hash = self.pending_hash
        self.status, self.reason = "ok", ""

    def reject(self, reason: str) -> None:
        """The caller refused the route: the previous route and its hash stay in force."""
        self.pending_hash = ""
        self.status, self.reason = "rejected", reason

    def metadata(self) -> dict[str, str]:
        """Heartbeat facts: whether a reload happened, was refused, or nothing changed."""
        if not self.enabled:
            return {}
        return {
            "route_reload": self.status,
            "route_reload_hash": self.applied_hash[:12],
            "route_reload_reason": self.reason,
        }
