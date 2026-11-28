"""Cooldowns for placement failures, shared by the worker and the bus."""

import random
import threading
import time

ALL_RUNGS_FULL = "all_rungs_full"
CAPACITY_RESULTS = frozenset({"role_pool_saturated", "minimax_pool_saturated", "plan_lane_unavailable"})
BASE_SECONDS = 5.0
CAP_SECONDS = 120.0
FORGET_SECONDS = 600.0


def host_release(reason: str | None) -> bool:
    return reason == ALL_RUNGS_FULL or (reason or "").partition(":")[0] == "budget_exceeded"


class PlacementBackoff:
    def __init__(self):
        self._entries: dict[tuple[str, str], tuple[float, int]] = {}
        self._lock = threading.Lock()

    def fail(self, host: str, route: str = "") -> None:
        now = time.monotonic()
        key = (host, route)
        with self._lock:
            self._entries = {
                k: v for k, v in self._entries.items() if now - v[0] < FORGET_SECONDS
            }
            until, failures = self._entries.get(key, (0.0, 0))
            if until > now:
                return  # concurrent reports belong to the same cooldown
            failures = min(failures + 1, 6)
            delay = min(BASE_SECONDS * 2 ** (failures - 1), CAP_SECONDS)
            self._entries[key] = (now + delay * random.uniform(0.8, 1.0), failures)

    def defer(self, host: str, seconds: float) -> None:
        """Honor a bus hold without counting an additional placement failure."""
        with self._lock:
            key = (host, "")
            until, failures = self._entries.get(key, (0.0, 0))
            self._entries[key] = (max(until, time.monotonic() + seconds), failures)

    def remaining(self, host: str, route: str = "") -> float:
        now = time.monotonic()
        with self._lock:
            host_until = self._entries.get((host, ""), (0.0, 0))[0]
            route_until = self._entries.get((host, route), (0.0, 0))[0]
            return max(0.0, host_until - now, route_until - now)

    def clear(self, host: str, route: str = "") -> None:
        with self._lock:
            key = (host, route)
            if self._entries.get(key, (0.0, 0))[0] <= time.monotonic():
                self._entries.pop(key, None)
