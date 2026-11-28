"""ONE board listing per doctor cycle, shared by every sweep (2026-11-02).

Measured on the live doctor: the needs-review, remediation, closure, obsolete
and orphan sweeps each re-listed the board -- about 250 ``GET
/v1/jobs?status=...`` and 75 ``parent_job_id`` lookups per two minutes -- for
a board of ~520 rows. Inside a cycle the doctor now lists the board ONCE
(every status, one page) and answers each listing from that copy:

* only plain listings are served: ``/v1/jobs`` with ``status``, ``limit``,
  ``parent_job_id`` and ``include_result`` -- any other query, a single-row
  read (``/v1/jobs/<id>``, the re-read every compare-and-set write makes) and
  every write go to the bus as before;
* a board the one page cannot hold (``total`` above the page) is never
  served: the cycle falls back to live listings, so nothing is decided on a
  truncated board;
* a listing that would return more rows than its own ``limit`` asked for goes
  to the bus (its order and truncation are the bus's);
* any write the doctor makes invalidates the copy: the next listing in the
  same cycle reads the board again, so "a FRESH listing after the settle
  halves" still sees what those halves did;
* only the thread that opened the cycle is served (a review completion
  thread always reads the bus);
* every row handed out is a deep copy (sweeps mutate the rows they hold).
"""

from __future__ import annotations

import copy
import logging
import threading
from collections.abc import Callable
from typing import Any
from urllib.parse import parse_qs, urlsplit

log = logging.getLogger("hive.doctor.board")

_SERVED_KEYS = frozenset({"status", "limit", "parent_job_id", "include_result"})


def _status(value: Any) -> str:
    text = str(value or "").strip().lower().replace("_", "-")
    return {"failed-completion": "failed_completion"}.get(text, text)


class BoardSnapshot:
    """A per-cycle copy of the board (see the module doc)."""

    def __init__(self, fetch: Callable[[], tuple[int, Any]], *, page: int = 1000, enabled: bool = True):
        self.fetch = fetch
        self.page = int(page)
        self.enabled = enabled
        self._lock = threading.RLock()
        self._owner: int | None = None
        self._rows: list[dict] | None = None
        self._usable = True
        self.fetches = 0
        self.served = 0

    # -- the cycle -----------------------------------------------------------
    def begin(self) -> None:
        with self._lock:
            self._owner = threading.get_ident() if self.enabled else None
            self._rows = None
            self._usable = True
            self.fetches = 0
            self.served = 0

    def end(self) -> dict[str, int]:
        with self._lock:
            stats = {"list_calls": self.fetches, "served": self.served}
            self._owner = None
            self._rows = None
            return stats

    def invalidate(self) -> None:
        with self._lock:
            self._rows = None

    @property
    def active(self) -> bool:
        return self._owner is not None and self._owner == threading.get_ident()

    def peek(self) -> list[dict] | None:
        """The rows this cycle already listed (deep copies), or None. Never fetches.

        For a caller that must not wait on the bus (the doctor supervisor's
        tick): None when no listing was made yet this cycle, a write
        invalidated it, the board did not fit one page, or the caller is not
        the cycle's thread."""
        if not self.active:
            return None
        with self._lock:
            if self._rows is None:
                return None
            self.served += 1
            return copy.deepcopy(self._rows)

    # -- serving -------------------------------------------------------------
    def _load(self) -> list[dict] | None:
        if self._rows is not None:
            return self._rows
        if not self._usable:
            return None
        self.fetches += 1
        code, resp = self.fetch()
        jobs = resp.get("jobs") if isinstance(resp, dict) else None
        total = resp.get("total") if isinstance(resp, dict) else None
        if code != 200 or not isinstance(jobs, list):
            self._usable = False  # this cycle reads the bus listing by listing, as before
            return None
        if isinstance(total, int) and total > len(jobs):
            log.warning("board snapshot: %d of %d rows in one page; live listings this cycle", len(jobs), total)
            self._usable = False
            return None
        self._rows = [j for j in jobs if isinstance(j, dict)]
        return self._rows

    def serve(self, path: str) -> tuple[int, dict] | None:
        """``(200, listing)`` from the copy, or None: the caller asks the bus."""
        if not self.active:
            return None
        parts = urlsplit(path)
        if parts.path.rstrip("/") != "/v1/jobs":
            return None
        query = parse_qs(parts.query, keep_blank_values=True)
        if not set(query) <= _SERVED_KEYS or any(len(v) != 1 for v in query.values()):
            return None
        try:
            limit = int(query.get("limit", ["100"])[0])
        except ValueError:
            return None
        limit = max(1, min(limit, self.page))
        with self._lock:
            rows = self._load()
            if rows is None:
                return None
            want_status = _status(query["status"][0]) if "status" in query else ""
            want_parent = str(query["parent_job_id"][0]) if "parent_job_id" in query else ""
            hits = [
                r
                for r in rows
                if (not want_status or _status(r.get("status")) == want_status)
                and (not want_parent or str(r.get("parent_job_id") or "") == want_parent)
            ]
            if len(hits) > limit:
                return None  # the bus's own page and order
            self.served += 1
            jobs = copy.deepcopy(hits)
        return 200, {"count": len(jobs), "total": len(jobs), "jobs": jobs}
