"""The tick-twice idempotency kit (PRODUCT-RELEASE-PLAN-20261111 section 6.1).

A loop action is replay-safe when running the same tick again changes nothing:
the second tick, with the same ``now`` and the same bus answers, makes no bus
write at all, and a later tick -- past every cooldown, against a bus that shows
what the first tick did -- leaves the bus exactly as it was. This kit gives the
tests in ``test_tick_twice_20261112.py`` the three pieces that needs:

* :class:`World` -- an in-memory bus: job rows, hosts and agents, the GET
  listings the tick and the live handlers read (status / parent / kind filters,
  by-id reads), and a model of each write endpoint that APPLIES the write
  (requeue puts the row back in the queue, a review child appears, a purged row
  is gone) and refuses a write the real bus refuses (a review that exists, an
  offer of a row that is not queued). Every write is a ``call``; a write that
  changed the bus is also an ``effect``.
* :class:`Port` -- the :class:`hive.cp.bus_client.BusClient` the live executor
  acts through, recording into the world.
* :class:`HttpBus` -- the same world over real HTTP, so a code path that
  bypasses the port (the doctor core's own PATCH, a ``urlopen`` in a decider)
  is seen as a write too instead of escaping the harness.

Nothing here knows a loop: the per-loop fixtures live in the test module.
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import shutil
import sqlite3
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from hive.cp import bus_client, loops, runner

#: The ticks run at the wall clock: a live handler stamps its own writes with ``time.time()`` and the
#: decide reads them back against the tick's ``now``, so a fixture clock years away from the wall reads
#: every fresh write as ancient (a review requested "years ago" has timed out).
NOW = float(int(time.time()))
ACTOR = "urn:agent:cp:tick-twice:harness"

#: Statuses a job leaves on its own only by being worked; a row in one of them
#: is "active" for the bus's idempotency-key dedup and the review-exists check.
ACTIVE = frozenset({"queued", "claimed", "running", "needs-review", "waiting"})
#: Statuses the requeue endpoint moves back to the queue.
REQUEUEABLE = frozenset(
    {"claimed", "running", "failed", "failed_completion", "dead-letter", "needs-review", "cancelled", "expired"}
)


class World:
    """An in-memory bus: rows, the GET listings, and the write endpoints' effects."""

    def __init__(
        self,
        rows: Sequence[Mapping[str, Any]],
        *,
        hosts: Sequence[Mapping[str, Any]] = (),
        agents: Sequence[Mapping[str, Any]] = (),
    ) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        for row in rows:
            self.rows[str(row["id"])] = copy.deepcopy(dict(row))
        self.hosts = [copy.deepcopy(dict(h)) for h in hosts]
        self.agents = [copy.deepcopy(dict(a)) for a in agents]
        #: every write the tick made, in order: ``(endpoint, detail)``
        self.calls: list[tuple[str, dict[str, Any]]] = []
        #: the writes that changed the bus: ``(endpoint, job_id, what)``
        self.effects: list[tuple[str, str, str]] = []
        #: GET paths read (for fixtures that need to know a listing was asked)
        self.reads: list[str] = []
        self._seq = 0
        self._lock = threading.RLock()

    # ------------------------------------------------------------ copies
    def copy(self) -> World:
        """A fresh world with the same rows and no recorded calls (the "same bus answers")."""
        with self._lock:
            out = World(list(self.rows.values()), hosts=self.hosts, agents=self.agents)
            out._seq = self._seq
            return out

    # ------------------------------------------------------------ reads
    def jobs(self) -> list[dict[str, Any]]:
        """Every row, newest first (insertion order reversed: a fixture lists oldest first)."""
        with self._lock:
            return [copy.deepcopy(r) for r in reversed(list(self.rows.values()))]

    def fetch(self) -> dict[str, Any]:
        """The tick's base ``GET /v1/jobs?limit=500``."""
        jobs = self.jobs()[:500]
        return {"jobs": jobs, "count": len(jobs), "total": len(self.rows)}

    def hosts_fetch(self, _base_url: str = "", **_kw: Any) -> dict[str, Any]:
        return {"hosts": copy.deepcopy(self.hosts)}

    def probe(self, job_id: str) -> tuple[int | None, Mapping[str, Any] | None]:
        row = self.rows.get(str(job_id))
        return (200, copy.deepcopy(row)) if row is not None else (404, None)

    def get(self, path: str) -> Any:
        """A bus GET: a listing, a by-id read (``None`` for a 404), hosts or agents."""
        with self._lock:
            self.reads.append(path)
            parts = urlsplit(path)
            route = parts.path.rstrip("/")
            query = {k: v[-1] for k, v in parse_qs(parts.query).items()}
            if route == "/v1/jobs":
                return self._listing(query)
            if route.startswith("/v1/jobs/"):
                job_id = unquote(route[len("/v1/jobs/") :])
                row = self.rows.get(job_id)
                return copy.deepcopy(row) if row is not None else None
            if route == "/v1/hosts":
                return {"hosts": copy.deepcopy(self.hosts)}
            if route == "/v1/agents":
                return {"agents": copy.deepcopy(self.agents)}
            return None

    def _listing(self, query: Mapping[str, str]) -> dict[str, Any]:
        rows = self.jobs()
        status = query.get("status")
        if status:
            wanted = {s.strip() for s in status.split(",") if s.strip()}
            rows = [r for r in rows if str(r.get("status") or "") in wanted]
        for key in ("parent_job_id", "kind", "repo", "project"):
            if query.get(key):
                rows = [r for r in rows if str(r.get(key) or "") == query[key]]
        total = len(rows)
        offset = int(query.get("offset") or 0)
        limit = int(query.get("limit") or 100)
        page = rows[offset : offset + limit]
        return {"jobs": page, "count": len(page), "total": total}

    # ------------------------------------------------------------ writes
    def _call(self, endpoint: str, **detail: Any) -> None:
        self.calls.append((endpoint, detail))

    def _effect(self, endpoint: str, job_id: str, what: str) -> None:
        self.effects.append((endpoint, str(job_id), what))

    def _row(self, job_id: str) -> dict[str, Any]:
        row = self.rows.get(str(job_id))
        if row is None:
            raise bus_client.BusCallError(f"HTTP 404 job {job_id}", status=404, detail="not_found")
        return row

    def new_id(self, prefix: str) -> str:
        self._seq += 1
        return f"{prefix}-{self._seq:04d}"

    def requeue(self, job_id: str, *, reason: str = "", failed_hosts: Sequence[str] = (), **kw: Any) -> dict:
        with self._lock:
            self._call("requeue", job_id=job_id, failed_hosts=list(failed_hosts), **kw)
            row = self._row(job_id)
            if str(row.get("status") or "") not in REQUEUEABLE:
                raise bus_client.BusCallError(
                    f"HTTP 409 not requeueable {job_id}", status=409, detail="not_requeueable"
                )
            row["status"] = "queued"
            row["retry_count"] = int(row.get("retry_count") or 0) + 1
            hosts = list(row.get("failed_hosts") or []) + [h for h in failed_hosts if h]
            if hosts:
                row["failed_hosts"] = sorted(set(hosts))
            self._effect("requeue", job_id, "queued")
            return {"ok": [job_id]}

    def reclassify(
        self,
        job_ids: Sequence[str],
        status: str,
        reason: str = "",
        *,
        fields: Mapping[str, Any] | None = None,
        expected: Mapping[str, Any] | None = None,
        expected_status: str | None = None,
    ) -> dict:
        with self._lock:
            ids = [str(j) for j in job_ids]
            self._call(
                "reclassify",
                job_ids=ids,
                status=status,
                fields=dict(fields or {}),
                expected=dict(expected or {}),
                expected_status=expected_status,
            )
            ok: list[str] = []
            moved: list[str] = []
            for job_id in ids:
                row = self.rows.get(job_id)
                if row is None:
                    moved.append(job_id)
                    continue
                if expected_status is not None and str(row.get("status") or "") != str(expected_status):
                    moved.append(job_id)
                    continue
                result = row.get("result") if isinstance(row.get("result"), dict) else {}
                if expected and any(result.get(k) != v for k, v in expected.items()):
                    moved.append(job_id)
                    continue
                before = (row.get("status"), json.dumps(result, sort_keys=True, default=str))
                row["status"] = status
                if fields:
                    result = {**result, **dict(fields)}
                    row["result"] = result
                after = (row.get("status"), json.dumps(row.get("result") or {}, sort_keys=True, default=str))
                ok.append(job_id)
                if before != after:
                    self._effect("reclassify", job_id, status)
            return {"ok": ok, "moved": moved, "updated": len(ok)}

    def submit_job(self, spec: Mapping[str, Any]) -> dict:
        with self._lock:
            body = copy.deepcopy(dict(spec))
            self._call("submit_job", spec=body)
            key = str(body.get("idempotency_key") or "").strip()
            if key:
                for row in self.rows.values():
                    if str(row.get("idempotency_key") or "") == key and str(row.get("status") or "") in ACTIVE:
                        # the bus's active-dedup index: the same key answers the existing job
                        return {"id": row["id"], "deduplicated": True, "status": row.get("status")}
            job_id = self.new_id("sub")
            row = {"status": "queued", "result": {}, **body, "id": job_id}
            self.rows[job_id] = row
            self._effect("submit_job", job_id, str(body.get("kind") or ""))
            return {"id": job_id, "status": "queued"}

    def _active_review_child(self, job_id: str) -> dict[str, Any] | None:
        for row in self.rows.values():
            if str(row.get("parent_job_id") or "") != str(job_id):
                continue
            if not str(row.get("kind") or "").startswith("review"):
                continue
            if str(row.get("status") or "") in ACTIVE:
                return row
        return None

    def submit_review(self, job_id: str, reviewer_route: str, reason: str = "", *, expected_head=None) -> dict:
        with self._lock:
            self._call("submit_review", job_id=job_id, route=reviewer_route)
            parent = self._row(job_id)
            if expected_head is not None and parent.get("result", {}).get("head_sha") != expected_head:
                raise bus_client.BusCallError("review_head_mismatch", status=409, detail="review_head_mismatch")
            child = self._active_review_child(job_id)
            if child is not None:
                raise bus_client.BusCallError("HTTP 409 review exists", status=409, detail="review_exists")
            child_id = self.new_id("rev")
            self.rows[child_id] = {
                "id": child_id,
                "kind": "review:zoder",
                "status": "queued",
                "parent_job_id": job_id,
                "repo": parent.get("repo"),
                "head_branch": parent.get("head_branch"),
                "base_branch": parent.get("base_branch"),
                "preferred_models": [reviewer_route],
                "idempotency_key": f"needs-review-followup:{job_id}",
                "result": {},
            }
            parent.setdefault("result", {})
            if isinstance(parent["result"], dict):
                parent["result"]["auto_review_job_id"] = child_id
            self._effect("submit_review", job_id, child_id)
            return {"review_head_sha": expected_head, "review_job_id": child_id, "id": child_id}

    def reroute_review(self, job_id: str, reviewer_route: str, reason: str = "") -> dict:
        with self._lock:
            self._call("reroute_review", job_id=job_id, route=reviewer_route)
            row = self._row(job_id)
            if str(row.get("status") or "") != "queued":
                raise bus_client.BusCallError("HTTP 409 not queued", status=409, detail="not_queued")
            if list(row.get("preferred_models") or []) == [reviewer_route]:
                return {"ok": True, "unchanged": True}
            row["preferred_models"] = [reviewer_route]
            self._effect("reroute_review", job_id, reviewer_route)
            return {"ok": True}

    def offer(self, job_id: str, hosts: Sequence[str], reason: str = "") -> dict:
        with self._lock:
            self._call("offer", job_id=job_id, hosts=list(hosts))
            row = self._row(job_id)
            if str(row.get("status") or "") != "queued":
                raise bus_client.BusCallError("HTTP 409 not queued", status=409, detail="not_queued")
            wanted = sorted(str(h) for h in hosts)
            if sorted(row.get("eligible_hosts") or []) == wanted:
                return {"ok": True, "unchanged": True}
            row["eligible_hosts"] = wanted
            self._effect("offer", job_id, ",".join(wanted))
            return {"ok": True}

    def purge(self, job_ids: Sequence[str], endpoint: str) -> dict:
        with self._lock:
            ids = [str(j) for j in job_ids]
            self._call(endpoint, job_ids=ids)
            matched: list[str] = []
            for job_id in ids:
                if self.rows.pop(job_id, None) is not None:
                    matched.append(job_id)
                    self._effect(endpoint, job_id, "purged")
            return {"deleted": len(matched), "matched_ids": matched}

    def publish(self, topic: str, payload: Mapping[str, Any], to_urn: str | None = None) -> dict:
        with self._lock:
            self._call("publish_message", topic=topic, to_urn=to_urn)
            self._effect("publish_message", str(payload.get("job_id") or ""), topic)
            return {"id": self.new_id("msg")}

    def host_maintenance(self, host: str, *, reap: bool, drain: bool) -> dict:
        with self._lock:
            self._call("request_host_maintenance", host=host, reap=reap, drain=drain)
            self._effect("request_host_maintenance", host, f"reap={reap} drain={drain}")
            return {"ok": True}

    def convert_pin(self, job_id: str) -> dict:
        with self._lock:
            self._call("convert_pin", job_id=job_id)
            row = self._row(job_id)
            if not row.get("eligible_hosts"):
                return {"converted": 0}
            row["required_hosts"] = list(row.pop("eligible_hosts"))
            self._effect("convert_pin", job_id, "converted")
            return {"converted": 1}

    def patch(self, job_id: str, body: Mapping[str, Any]) -> dict:
        """``PATCH /v1/jobs/{id}`` (the doctor core's own write path)."""
        with self._lock:
            self._call("patch_job", job_id=job_id, body=copy.deepcopy(dict(body)))
            row = self._row(job_id)
            before = json.dumps(row, sort_keys=True, default=str)
            if "status" in body:
                row["status"] = body["status"]
            if isinstance(body.get("result"), Mapping):
                result = row.get("result") if isinstance(row.get("result"), dict) else {}
                row["result"] = {**result, **dict(body["result"])}
            if json.dumps(row, sort_keys=True, default=str) != before:
                self._effect("patch_job", job_id, str(body.get("status") or "fields"))
            return copy.deepcopy(row)

    def other_write(self, method: str, path: str, body: Any) -> dict:
        """Any other HTTP write: recorded as a call AND an effect (unknown writes are never assumed harmless)."""
        with self._lock:
            self._call(f"{method} {path}", body=body)
            self._effect(f"{method} {path}", "", "unmodelled")
            return {"ok": True}


class Port:
    """The live executor's :class:`hive.cp.bus_client.BusClient`, writing into a :class:`World`."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.actor_urn = ACTOR

    @property
    def bus_job_rows(self) -> list[Mapping[str, Any]] | None:
        return self.world.jobs()

    def list_jobs(self, path: str) -> Mapping[str, Any]:
        payload = self.world.get(path)
        if payload is None:
            raise bus_client.BusCallError(f"HTTP 404 {path}", status=404, detail="not_found")
        return payload

    def requeue(self, job_id, reason, *, failed_hosts=(), avoid_models=(), **kw):
        return self.world.requeue(
            job_id, reason=reason, failed_hosts=failed_hosts, avoid_models=list(avoid_models), **kw
        )

    def reclassify(self, job_ids, status, reason, *, fields=None, expected=None, expected_status=None):
        return self.world.reclassify(
            job_ids, status, reason, fields=fields, expected=expected, expected_status=expected_status
        )

    def submit_job(self, spec):
        return self.world.submit_job(spec)

    def submit_review(self, job_id, reviewer_route, reason, *, expected_head=None):
        return self.world.submit_review(job_id, reviewer_route, reason, expected_head=expected_head)

    def reroute_review(self, job_id, reviewer_route, reason):
        return self.world.reroute_review(job_id, reviewer_route, reason)

    def offer(self, job_id, hosts, reason):
        return self.world.offer(job_id, hosts, reason)

    def purge_dead_letter(self, job_id, reason):
        return self.world.purge([job_id], "purge_dead_letter")

    def purge_jobs(self, job_ids, reason):
        return self.world.purge(job_ids, "purge_jobs")

    def publish_message(self, topic, payload, *, to_urn=None):
        return self.world.publish(topic, payload, to_urn)

    def request_host_maintenance(self, host, *, reap=False, drain=False, reason=""):
        return self.world.host_maintenance(host, reap=reap, drain=drain)

    def convert_pin(self, job_id, reason):
        return self.world.convert_pin(job_id)


class HttpBus:
    """The world over HTTP: GETs answer from it, every write lands in it (and is recorded).

    The world can be swapped between ticks (``bus.world = other``) so one
    server serves the "same answers" copy and the post-effect world in turn.
    """

    def __init__(self, world: World | None = None) -> None:
        self.world = world if world is not None else World([])
        bus = self

        class Handler(BaseHTTPRequestHandler):
            def _send(self, code: int, payload: Any) -> None:
                data = json.dumps(payload, default=str).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_GET(self):  # noqa: N802 - http.server API
                payload = bus.world.get(self.path)
                if payload is None:
                    self._send(404, {"detail": "not_found"})
                else:
                    self._send(200, payload)

            def _write(self):
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                try:
                    body = json.loads(raw.decode() or "{}")
                except ValueError:
                    body = {"raw": raw.decode("utf-8", "replace")}
                path = urlsplit(self.path).path
                try:
                    answer = bus.route(self.command, path, body)
                except bus_client.BusCallError as exc:
                    self._send(int(exc.status or 500), {"detail": exc.detail or str(exc)})
                    return
                self._send(200, answer)

            do_POST = do_PUT = do_PATCH = do_DELETE = _write  # noqa: N815 - http.server API

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def route(self, method: str, path: str, body: Any) -> Any:
        """The write endpoints a code path outside the port reaches, on the world's models."""
        world = self.world
        body = body if isinstance(body, dict) else {}
        if method == "PATCH" and path.startswith("/v1/jobs/"):
            return world.patch(unquote(path[len("/v1/jobs/") :]), body)
        if method == "POST" and path == "/v1/jobs":
            return world.submit_job(body)
        if method == "POST" and path == "/v1/admin/jobs/requeue":
            ok = [j for j in body.get("job_ids") or [] if world.requeue(j, reason=str(body.get("reason") or ""))]
            return {"ok": ok}
        if method == "POST" and path == "/v1/admin/jobs/reclassify":
            return world.reclassify(
                body.get("job_ids") or [],
                str(body.get("status") or ""),
                str(body.get("reason") or ""),
                fields=body.get("fields"),
                expected=body.get("expected_result_fields"),
                expected_status=body.get("expected_status"),
            )
        if method == "POST" and path in {bus_client.REVIEW_PATH, bus_client.REVIEW_AT_HEAD_PATH}:
            return world.submit_review(
                str(body.get("job_id") or ""), str(body.get("reviewer_route") or ""), expected_head=body.get("expected_head")
            )
        if method == "POST" and path == "/v1/messages":
            return world.publish(str(body.get("topic") or ""), body.get("payload") or {}, body.get("to_urn"))
        return world.other_write(method, path, body)

    def __enter__(self) -> HttpBus:
        self.thread.start()
        return self

    def __exit__(self, *_exc: Any) -> None:
        self.server.shutdown()
        self.server.server_close()


# ---------------------------------------------------------------------------
# The store and the tick.
# ---------------------------------------------------------------------------


def set_only_live(store: Path, loop: str, *, budget: int = 1000) -> None:
    """Every known loop ``off`` except ``loop``, which is ``live`` with a budget that never binds."""
    conn = sqlite3.connect(store)
    try:
        for name in loops.KNOWN_LOOPS:
            mode = "live" if name == loop else "off"
            conn.execute(
                "INSERT INTO loop_control (loop, mode, actions_per_hour, actions_in_window, updated_at) "
                "VALUES (?, ?, ?, 0, 0) ON CONFLICT(loop) DO UPDATE SET mode = excluded.mode, "
                "actions_per_hour = excluded.actions_per_hour",
                (name, mode, budget if name == loop else 0),
            )
        conn.commit()
    finally:
        conn.close()


def new_store(path: Path) -> Path:
    """An empty control-plane store with the runner's schema."""

    async def init() -> None:
        async with runner.sqlite_connection(str(path)) as conn:
            await runner.ensure_schema(conn)
            await conn.commit()

    asyncio.run(init())
    return path


def copy_store(src: Path, dst: Path) -> Path:
    """A container replaced with its state kept: the store file copied as it is."""
    shutil.copyfile(src, dst)
    return dst


def count(store: Path, sql: str, params: Sequence[Any] = ()) -> int:
    conn = sqlite3.connect(store)
    try:
        return int(conn.execute(sql, tuple(params)).fetchone()[0])
    finally:
        conn.close()


def decision_rows(store: Path, loop: str) -> int:
    return count(store, "SELECT COUNT(*) FROM decisions WHERE loop = ?", (loop,))


def decision_rows_since(store: Path, loop: str, skip: int) -> list[dict[str, Any]]:
    """The decision rows ``loop`` recorded after its first ``skip`` rows, oldest first."""
    conn = sqlite3.connect(store)
    try:
        found = conn.execute(
            "SELECT job_id, rule, action, mode, outcome_json FROM decisions WHERE loop = ? ORDER BY rowid", (loop,)
        ).fetchall()
    finally:
        conn.close()
    out = []
    for job_id, rule, action, mode, outcome in found[skip:]:
        try:
            parsed = json.loads(outcome or "{}")
        except ValueError:
            parsed = {}
        out.append({"job_id": job_id, "rule": rule, "action": action, "mode": mode, "outcome": parsed})
    return out


def dump(store: Path, loop: str) -> list[tuple[Any, ...]]:
    """``(job_id, rule, action, mode, refusal)`` per decision row: the failure message of a case that did not act."""
    return [
        (r["job_id"], r["rule"], r["action"], r["mode"], r["outcome"].get("live_refused") or r["outcome"].get("error"))
        for r in decision_rows_since(store, loop, 0)
    ]


def is_settled(loop: str, row: Mapping[str, Any]) -> bool:
    """A decision row that is no action: an observation, or a refusal a clock (not a change) will lift."""
    from hive.cp import action_coverage, live_executor

    outcome = row.get("outcome") if isinstance(row.get("outcome"), Mapping) else {}
    if outcome.get("executed") is True:
        return False
    action = str(row.get("action") or "")
    if action in live_executor.OBSERVATION_ACTIONS or action_coverage.is_observation(loop, action):
        return True
    return str(outcome.get(live_executor.REFUSAL_KEY) or "") in live_executor.STATEFUL_REFUSALS


def acting_effects(loop: str, entries: Sequence[Mapping[str, Any]]) -> list[tuple[str, str, str]]:
    """The decision-log effects that are actions (observations dropped)."""
    from hive.cp import action_coverage, decision_log, live_executor

    return [
        effect
        for effect in decision_log.effects(entries)
        if effect[2] not in live_executor.OBSERVATION_ACTIONS and not action_coverage.is_observation(loop, effect[2])
    ]


def live_executed(store: Path, loop: str) -> list[tuple[str, str]]:
    """``(job_id, action)`` of every decision the executor ran live for ``loop``."""
    conn = sqlite3.connect(store)
    try:
        found = conn.execute(
            "SELECT job_id, action, outcome_json FROM decisions WHERE loop = ? AND mode = 'live'", (loop,)
        ).fetchall()
    finally:
        conn.close()
    out = []
    for job_id, action, outcome in found:
        try:
            if json.loads(outcome or "{}").get("executed") is True:
                out.append((str(job_id), str(action)))
        except ValueError:
            continue
    return sorted(out)


def logged_effects(store: Path, loop: str) -> list[list[dict[str, Any]]]:
    """Each logged tick's entries for ``loop``, oldest tick first (the decision log)."""
    conn = sqlite3.connect(store)
    try:
        ticks = conn.execute(
            "SELECT tick_id, MIN(at) FROM decision_log WHERE loop = ? GROUP BY tick_id ORDER BY MIN(at), MIN(rowid)",
            (loop,),
        ).fetchall()
        out = []
        for tick_id, _at in ticks:
            entries = conn.execute(
                "SELECT entry_json FROM decision_log WHERE tick_id = ? AND loop = ? ORDER BY seq", (tick_id, loop)
            ).fetchall()
            out.append([json.loads(e[0]) for e in entries])
        return out
    finally:
        conn.close()


def run_tick(
    store: Path,
    world: World,
    http: HttpBus,
    *,
    now: float,
    **inject: Any,
) -> dict[str, Any]:
    """One real :func:`hive.cp.runner.tick_async` against ``world`` (port, HTTP and fetchers all on it)."""
    http.world = world
    # a handler that writes the control plane's own store (the restart ledger, the slot target) opens
    # ``cp_connection()``: point it at the tick's file, the file store the bus host runs with
    store_env = {"HIVE_BACKEND": "postgres", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(store)}
    saved = {name: os.environ.get(name) for name in store_env}
    os.environ.update(store_env)
    try:
        return _tick(store, world, http, now=now, **inject)
    finally:
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def _tick(store: Path, world: World, http: HttpBus, *, now: float, **inject: Any) -> dict[str, Any]:
    return asyncio.run(
        runner.tick_async(
            connection=runner.sqlite_connection(str(store)),
            bus_url=http.url,
            fetcher=world.fetch,
            hosts_fetcher=world.hosts_fetch,
            backlog_fetcher=world.get,
            job_probe=world.probe,
            bus_port=Port(world),
            now=now,
            **inject,
        )
    )


def allow_every_action(monkeypatch: Any, loop: str, actions: Sequence[str]) -> None:
    """The loop's own allow-list naming ``actions`` (the un-suffixed list is the disposition loop's)."""
    monkeypatch.setenv(bus_client.loop_actions_env(loop), ",".join(sorted(actions)))
    if loop == "disposition":
        monkeypatch.setenv(bus_client.LIVE_ACTIONS_ENV, ",".join(sorted(actions)))


def doctor_state() -> Any:
    """A fresh durable store for the doctor core (the real store over its in-memory backend)."""
    from hive.workers import doctor_state as ds

    return ds.DurableStateStore(ds.MemoryBackend())


def doctor_on(monkeypatch: Any, http: HttpBus) -> Any:
    """Point the doctor core at the harness bus: its own HTTP, its durable store, no cycle snapshot."""
    from hive.workers import doctor

    state = doctor_state()
    monkeypatch.setattr(doctor, "HIVE_URL", http.url)
    monkeypatch.setattr(doctor, "STATE", state)
    monkeypatch.setattr(doctor, "_urn", ACTOR)
    monkeypatch.setattr(doctor.BOARD, "enabled", False)
    return state


Fixture = Callable[..., tuple[World, dict[str, Any]]]
