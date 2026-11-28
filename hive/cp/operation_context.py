"""Stable effect identities shared by both live executors. No network work during a CP transaction."""

from __future__ import annotations

from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field

from hive.core.operations import digest

current = ContextVar("cp_effect", default=None)

# Only evidence identifying the intended transition. Clock samples, load, quota
# and lane counters change across ticks and cannot identify a new operation.
COORDINATES = (
    "repo",
    "target",
    "target_branch",
    "base_branch",
    "head_branch",
    "head_sha",
    "judged_head_sha",
    "target_tip",
    "parent_job_id",
    "child_id",
    "review_job_id",
    "host",
    "service",
    "approval_id",
    "approval_at",
    "approved_at",
    "deployed_head",
    "integrate_tip",
    "incident_id",
    "failure_count",
    "retry_count",
    "attempts",
    "last_request_at",
    "reaper_last_run",
    "restart_key",
    "approved_by",
)
JOB_PATHS = {
    "/v1/admin/jobs/requeue",
    "/v1/admin/jobs/reclassify",
    "/v1/admin/jobs/review",
    "/v1/admin/jobs/review-at-head",
    "/v1/admin/jobs/review-bounded",
    "/v1/admin/jobs/review-reroute",
    "/v1/admin/jobs/purge",
    "/v1/jobs/purge",
    "/v1/admin/jobs/offer",
    "/v1/admin/cp/pins/convert",
}


@dataclass
class Decision:
    conn: object
    identity: str
    row: dict
    job_id: str
    coordinates: dict
    client: object
    store_path: str | None = None
    observations: dict = field(default_factory=dict)
    operations_capable: bool | None = None
    has_bus_intent: bool = False

    def observe(self, row):
        if isinstance(row, dict) and row.get("id"):
            self.observations[str(row["id"])] = row

    def uses_operations(self):
        return self.client.operations_enabled(self)

    def needs_envelope(self):
        # A receiver downgrade cannot turn an uncertain enveloped mutation into
        # a fresh legacy write. Preserve its original request shape for lookup.
        return self.has_bus_intent or self.uses_operations()

    def envelope(self, path, body):
        target = body.get("job_ids") or body.get("ids") or body.get("job_id") or body.get("parent_job_id")
        targets = target if isinstance(target, list) else [target] if target else []
        patch_id = path.removeprefix("PATCH /v1/jobs/") if path.startswith("PATCH /v1/jobs/") else None
        if patch_id:
            targets = [patch_id]
        guards = []
        if path in JOB_PATHS or path == "/v1/jobs" or patch_id:
            for jid in sorted(set(targets)):
                source = self.observations.get(jid, self.row if self.job_id == jid else {})
                if not source:
                    continue
                guard = {"job_id": jid}
                for key in ("status", "retry_count", "repo", "head_branch", "head_sha"):
                    value = source.get(key)
                    if value is not None and value != "":
                        guard[key] = value
                if patch_id and "result" in body:
                    if "result" not in source:
                        continue
                    guard["result_hash"] = digest(source.get("result") or {})
                guards.append(guard)
        if patch_id and not guards:
            from hive.cp.bus_client import BusCallError

            raise BusCallError("missing_observed_patch_revision", status=409)
        payload = body.get("payload") or {}
        # Specific substeps retain distinct identities when a handler publishes
        # before/after notices or files several child jobs for different parents.
        step = digest(
            [
                path,
                sorted(set(targets)),
                body.get("kind"),
                body.get("head_branch"),
                body.get("topic"),
                body.get("to_urn"),
                body.get("in_reply_to"),
                payload.get("phase") if isinstance(payload, dict) else None,
            ]
        )
        return {"decision": self.identity, "step": step, "path": path, "body": dict(body), "observed": guards}


@contextmanager
def bind(conn, client, loop, entry, row):
    from hive.cp.bus_client import HttpBusClient

    if not isinstance(client, HttpBusClient):
        yield
        return
    sources = (row or {}, entry.get("inputs") or {}, entry.get("outcome") or {})
    coordinates = {
        k: source[k]
        for source in sources
        for k in COORDINATES
        if isinstance(source.get(k), (str, int, float)) and source[k] != ""
    }
    inputs = entry.get("inputs") or {}
    if loop in {"reviewer", "escalation"} and entry.get("action") == "submit_review" and inputs.get("delivered_head"):
        coordinates["review_expected_head"] = str(inputs["delivered_head"]).lower()
        if inputs.get("route"):
            coordinates["review_route"] = [inputs["route"], inputs.get("route_launch") or inputs["route"]]
        previous = inputs if inputs.get("review_child") else row or {}
        terminal = {"failed", "cancelled", "dead-letter", "dead_letter", "done", "needs-review"}
        if previous.get("review_child") and previous.get("review_child_status") in terminal:
            coordinates["previous_review_child"] = previous["review_child"]
    if (
        loop in {"verifier", "disposition"}
        and entry.get("action") == "submit_verification"
        and inputs.get("target_sha")
        and not inputs.get("post_merge")
    ):
        # The bus serializes active checks by head. A durable receipt identifies the
        # individual measurement, including retries and rechecks after its TTL expires.
        coordinates["verification_target_sha"] = inputs["target_sha"]
        once = inputs.get("verify_once")
        if isinstance(once, dict):
            for key in ("policy", "attempt", "previous_child_id"):
                if once.get(key) is not None:
                    coordinates["verification_" + key] = once[key]
        else:
            from hive.cp.live_verifier import _same

            facts = row or {}
            coordinates["verification_attempt"] = (
                int(facts.get("verification_attempts") or 0)
                if _same(facts.get("verification_head"), inputs.get("head_sha"))
                else 0
            )
    job_id = str(entry.get("job_id") or "")
    identity = digest([loop, entry.get("action"), job_id, coordinates])
    state = Decision(conn, identity, dict(row or {}), job_id, coordinates, client)
    for candidate in client.bus_job_rows or []:
        if candidate.get("id") == job_id:
            state.observe(candidate)
    token = current.set(state)
    try:
        yield
    finally:
        current.reset(token)


@asynccontextmanager
async def dispatch(conn, client, loop, entry, row):
    from hive.cp import effect_journal, live_registry

    with bind(conn, client, loop, entry, row):
        state = current.get()
        if state is not None:
            # The shipped CP store is file-backed SQLite, including when the bus uses PG.
            # A sync HttpBusClient opens this same database only during its short intent/receipt writes.
            async with conn.execute("PRAGMA database_list") as cursor:
                databases = await cursor.fetchall()
            state.store_path = next((name for _, slot, name in databases if slot == "main" and name), None)
            if not state.store_path:
                if entry.get("action") in {"merge", "deploy", "restart_service"} or state.uses_operations():
                    raise live_registry.Refused("operation_store_unavailable")
                yield
                return
            await conn.execute(effect_journal.DDL)
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS cp_effect_journal_decision ON cp_effect_journal "
                "(json_extract(request_json,'$.decision')) WHERE kind='bus'"
            )
            async with conn.execute(
                "SELECT 1 FROM cp_effect_journal WHERE kind='bus' AND json_extract(request_json,'$.decision')=? LIMIT 1",
                (state.identity,),
            ) as cursor:
                state.has_bus_intent = await cursor.fetchone() is not None
            await conn.commit()
        yield
