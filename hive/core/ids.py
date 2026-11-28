"""The fleet's id generator: one shape, every creator.

Job and message ids are UUIDv7 -- time-ordered, so an index insert is
append-only, id order is creation order, and the first 12 hex characters are a
creation timestamp that the control plane's age helpers read
(``hive/cp/runner.py::_uuid7_age``, ``hive/workers/doctor_closure.py::row_started_at``).

It lived in ``hive/bus/deps.py``, which imports FastAPI and the repository
factory; a domain module could not use it without dragging the whole bus
dependency set in, and so the shared review dispatch generated
``uuid.uuid4()`` instead (live 2026-11-07: 85 of 101 review children). Stdlib
only, so any creator on any line can import it.
"""

from __future__ import annotations

import secrets
import time
import uuid


def uuidv7() -> str:
    """Time-ordered UUID for monotonic index inserts."""
    ts_ms = int(time.time() * 1000)
    rand_a = secrets.randbits(12)
    rand_b = secrets.randbits(62)
    val = (ts_ms & ((1 << 48) - 1)) << 80 | (0x7 << 76) | (rand_a << 64) | (0x2 << 62) | rand_b
    return str(uuid.UUID(int=val))
