"""Backend-neutral Hive Mind persistence interfaces.

Follows the MNEMOS/EPIMONE convention (see
docs/analysis-mnemos-reuse-20261015.md): every storage method takes the
caller's ``Transaction`` handle as its first argument, so multi-step writes stay
atomic on one connection:

    async with repo.connection() as tx:
        await repo.patch_job_status(tx, job_id, sets={...})

Backends own their dialect; callers touch only this ABC.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, Protocol, runtime_checkable

Row = tuple[Any, ...]


@runtime_checkable
class Transaction(Protocol):
    """Backend-neutral transaction/connection handle."""

    async def execute(self, sql: str, params: Any = ...) -> Any: ...

    async def executemany(self, sql: str, seq_of_params: Any) -> Any: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...


class HiveMindRepository(ABC):
    #: True only when claim_job enforces the GPU pool slot cap inside one atomic
    #: statement on this backend (sqlite compares-and-sets in the claim UPDATE;
    #: Oracle serialises on its pool lock row; the others are not proven yet).
    supports_atomic_pool_cap: bool = False
    """Storage facade used by the Hive Mind bus.

    Backend-neutral: the factory selects a backend (sqlite/oracle/db2) from the
    environment; the bus depends only on this ABC. Every method takes a ``tx``
    (see module docstring) except lifecycle (``init``/``close``/``connection``).
    """

    @abstractmethod
    async def init(self, schema: str | None = None) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    def connection(self) -> AbstractAsyncContextManager[Transaction]: ...

    async def lock_gpu_pool(self, tx: Transaction) -> None:
        """Hold a shared writer lock until the live pool claim transaction ends."""
        raise NotImplementedError

    async def merge_queue_load(self, tx: Transaction, repo: str, target: str) -> Row | None:
        """Queue document and revision on the CP store transaction, independent of the bus backend."""
        await tx.execute("CREATE TABLE IF NOT EXISTS cp_merge_queue ("
                         "repo TEXT NOT NULL, target TEXT NOT NULL, state_json TEXT NOT NULL, "
                         "revision INTEGER NOT NULL, PRIMARY KEY (repo, target))")
        cursor = await tx.execute("SELECT state_json, revision FROM cp_merge_queue WHERE repo = ? AND target = ?",
                                  (repo, target))
        return await cursor.fetchone()

    async def merge_queue_save(
        self, tx: Transaction, repo: str, target: str, state_json: str, *, expected_revision: int
    ) -> int:
        """CAS a queue document; return its new revision. A stale writer never overwrites a lane hold."""
        revision = expected_revision
        if revision:
            cursor = await tx.execute(
                "UPDATE cp_merge_queue SET state_json = ?, revision = ? "
                "WHERE repo = ? AND target = ? AND revision = ?",
                (state_json, revision + 1, repo, target, revision))
            if cursor.rowcount != 1:
                raise RuntimeError("merge queue state changed concurrently")
        else:
            await tx.execute("INSERT INTO cp_merge_queue (repo, target, state_json, revision) VALUES (?, ?, ?, ?)",
                             (repo, target, state_json, 1))
        return revision + 1

    async def merge_queue_lanes(self, tx: Transaction) -> list[Row]:
        await self.merge_queue_load(tx, "", "")
        cursor = await tx.execute("SELECT repo, target FROM cp_merge_queue")
        return await cursor.fetchall()

    @abstractmethod
    async def cp_blocker_observe(self, tx: Transaction, job_id: str, rule: str, now: float) -> Row:
        """Durable (first_seen, attempts, retry_at) on the CP store transaction."""
        ...

    @abstractmethod
    async def cp_blocker_retry(self, tx: Transaction, job_id: str, rule: str, *,
                               now: float, retry_at: float, expected_attempts: int) -> Row:
        """Consume one due retry with CAS; return the durable state."""
        ...

    # Plan lane state and mutex live on the same transaction as claim_job.
    @abstractmethod
    async def plan_lane_lock(self, tx: Transaction) -> None: ...

    @abstractmethod
    async def plan_lane_read(self, tx: Transaction) -> dict | None: ...

    @abstractmethod
    async def plan_lane_save(self, tx: Transaction, state: dict) -> None: ...

    @abstractmethod
    async def plan_lane_agents(self, tx: Transaction) -> list[dict]: ...

    @abstractmethod
    async def plan_lane_preference(self, tx: Transaction, job_id: str) -> str | None: ...

    @abstractmethod
    async def manifest_preferred_provider(self, tx: Transaction, job_id: str) -> str | None: ...

    @abstractmethod
    async def lock_provider_slots(self, tx: Transaction) -> None: ...

    # ---- events ----
    @abstractmethod
    async def emit_event(
        self,
        tx: Transaction,
        *,
        ts: float,
        kind: str,
        payload_json: str,
        agent_urn: str | None,
    ) -> int | None:
        """Insert the event in the caller transaction and return its durable replay ID when available."""
        ...

    @abstractmethod
    async def tail_events(
        self, tx: Transaction, *, since_id: int | None = None, limit: int = 100
    ) -> list[dict[str, Any]]: ...

    # ---- agents ----
    @asynccontextmanager
    async def savepoint(self, tx: Transaction) -> AsyncIterator[None]:
        """Isolate a best-effort statement block: a failure inside leaves the transaction usable.

        The reference dialect (sqlite) needs nothing -- a failed statement does not
        poison its transaction -- so the default is a pass-through. Postgres aborts
        the whole transaction on any error, so its repository overrides this with
        ``SAVEPOINT`` / ``ROLLBACK TO SAVEPOINT`` (audit 2026-11-11, M3). The
        exception still propagates: the caller decides whether to swallow it.
        """
        yield

    @abstractmethod
    async def register_agent(self, tx: Transaction, **fields: Any) -> None: ...

    @abstractmethod
    async def heartbeat_agent(
        self,
        tx: Transaction,
        *,
        urn: str,
        ts: float,
        status: str,
        metadata_json: str | None = None,
        metadata_patch: dict[str, Any] | None = None,
    ) -> int: ...

    @abstractmethod
    async def require_agent(self, tx: Transaction, *, urn: str) -> Row | None: ...

    @abstractmethod
    async def list_agents(self, tx: Transaction, **filters: Any) -> list[dict[str, Any]]: ...

    @abstractmethod
    async def dedup_agent_instance(
        self, tx: Transaction, *, host: str, kind: str, instance: str, keep_urn: str
    ) -> list[str]: ...

    # ---- jobs ----

    #: Whether ``list_jobs(reason_prefix=...)`` is expressed IN the backend's
    #: own SQL (case-insensitive prefix match on the job's result JSON, over
    #: the deploy-line reason fields). sqlite/postgres/mysql can; oracle and
    #: db2 cannot through their adapters, so the bus falls back to a Python
    #: filter and reports the pre-filter ``total``.
    list_jobs_sql_reason: bool = False

    @abstractmethod
    async def submit_job(self, tx: Transaction, **fields: Any) -> None: ...

    @abstractmethod
    async def claim_next_job(
        self,
        tx: Transaction,
        *,
        agent_urn: str,
        now: float,
        active_statuses: set[str],
        claim_lease_seconds: float,
        host_denylist: set[str],
        match_capabilities: Any,
        kind_aliases: Any,
        json_list: Any,
        cost_tiers: list[str],
        throttle_headroom: float,
    ) -> dict[str, Any] | None: ...

    @abstractmethod
    async def patch_job_status(
        self,
        tx: Transaction,
        job_id: str,
        *,
        sets: Mapping[str, Any],
        expected_status: str | None = None,
        expected_retry_count: int | None = None,
    ) -> int: ...

    @abstractmethod
    async def patch_job_result_cas(
        self,
        tx: Transaction,
        job_id: str,
        *,
        sets: Mapping[str, Any],
        expected_status: str,
        expected_result: str | None,
        expected_retry_count: int | None = None,
    ) -> int:
        """UPDATE one job row only if BOTH its status and its result payload are unchanged.

        ``expected_retry_count`` (optional) adds ``retry_count`` to the guard.

        ``expected_result`` is the raw ``result`` value the caller read; ``None``
        matches a NULL result (null-safe equality, never ``= NULL``). Returns
        the rowcount: 0 means the status or the payload changed under the caller
        (a conflict), so a concurrent writer's result is never overwritten.

        The null-safe compare is dialect-specific (sqlite ``IS ?``, postgres
        ``IS NOT DISTINCT FROM``, mysql ``<=>``; Oracle/Db2 store ``result`` as
        a CLOB that SQL cannot compare at all), so it lives here, not in the
        router.
        """
        ...

    @abstractmethod
    async def archive_and_requeue_job(
        self,
        tx: Transaction,
        *,
        job_id: str,
        actor: str,
        reason: str | None,
        archived_at: float,
        expected_status: str | None = None,
        expected_retry_count: int | None = None,
        action: str = "requeue",
        extra_sets: Mapping[str, Any] | None = None,
    ) -> int:
        """Archive the job's result payload, then requeue the row, in ONE transaction.

        The only operation that clears ``result``: the previous admin requeue
        wrote ``result=NULL`` directly and destroyed the review evidence stored
        there (FB51). An empty result adds no history entry; a lost
        compare-and-set returns 0 and leaves no history row behind.

        ``extra_sets`` are additional column writes carried by the SAME UPDATE
        as the requeue (the route change of a live requeue: ``preferred_models``
        minus the avoided names, 2026-11-05, INBOX 19). They ride the same
        compare-and-set on ``status`` and are overridden by the requeue's own
        reset, so a caller cannot use them to move a row out of ``queued``.
        """
        ...

    @abstractmethod
    async def list_job_result_history(self, tx: Transaction, *, job_id: str, limit: int = 50) -> list[dict[str, Any]]:
        """The archived result payloads for one job, newest first (read-only)."""
        ...

    @abstractmethod
    async def get_job(self, tx: Transaction, *, job_id: str) -> Row | None: ...

    @abstractmethod
    async def list_jobs(self, tx: Transaction, **filters: Any) -> tuple[int, list[dict[str, Any]]]: ...

    @abstractmethod
    async def find_active_dedup_job(self, tx: Transaction, *, dedup_hash: str) -> Row | None: ...

    @abstractmethod
    async def jobs_exist(self, tx: Transaction, *, ids: Sequence[str]) -> set[str]: ...

    @abstractmethod
    async def agent_kind_runtimes(self, tx: Transaction) -> list[Row]: ...

    # ---- dequeue storage primitives (algorithm stays in the router) ----
    @abstractmethod
    async def agent_claim_context(self, tx: Transaction, urn: str) -> Row | None: ...

    @abstractmethod
    async def pool_occupancy(
        self, tx: Transaction, *, provider: str | None, model: str, now: float, model_prefix: str | None = None
    ) -> list[Row]: ...

    @abstractmethod
    async def queued_candidates(
        self,
        tx: Transaction,
        *,
        agent_urn: str,
        now: float,
        limit: int,
        unsatisfied_dep_job_ids: set[str] | None = None,
    ) -> list[Row]:
        """The dequeue candidate scan (queued, plus this agent's own offered).

        ``unsatisfied_dep_job_ids`` is an ADVISORY hint (job ids whose
        ``depends_on`` are not all done) that bounds the scan; the binding
        dependency gate is the in-transaction re-check inside
        :meth:`claim_job`, which applies even when the hint is omitted.
        """
        ...

    @abstractmethod
    async def claim_candidate_page(
        self,
        tx: Transaction,
        *,
        agent_urn: str,
        now: float,
        limit: int,
        after: tuple | None = None,
    ) -> tuple[list[Row], tuple | None]:
        """Keyset page, own offers first, then priority/time/id; advisory only.

        Rows append offer rank (0=own offer, 1=queued) and a failure-history
        hint to queued_candidates columns."""
        ...

    @abstractmethod
    async def failure_exclusion_snapshot(self, tx: Transaction, *, job_id: str) -> dict | None:
        """Routing and failure facts for exclusion recovery."""
        ...

    @abstractmethod
    async def expire_failure_exclusion(self, tx: Transaction, *, snapshot: dict, host: str, now: float) -> bool:
        """Expire one exclusion with locked fact comparison and a same-transaction audit."""
        ...

    @abstractmethod
    async def jobs_with_unsatisfied_deps(self, tx: Transaction, *, ids: Sequence[str]) -> set[str]:
        """Of ``ids``, which jobs have a ``depends_on`` entry not all ``done``?

        Fail-closed on the depends_on COLUMN: malformed JSON or a non-array
        counts as unsatisfied, and a reference to a job id that does not exist
        counts as unsatisfied (such a dep can never reach done). Only ids that
        exist in the jobs table are evaluated; an id with no row produces no
        row (callers pass candidate ids just read from the same table).
        """
        ...

    @abstractmethod
    async def completed_job_ids(self, tx: Transaction, *, ids: Sequence[str]) -> set[str]: ...

    @abstractmethod
    async def dependencies_satisfied(self, tx: Transaction, job_id: str) -> bool:
        """True when every ``depends_on`` job of ``job_id`` is status='done'."""

    @abstractmethod
    async def claim_job(
        self,
        tx: Transaction,
        *,
        job_id: str,
        agent_urn: str,
        now: float,
        lease_expires_at: float,
        runtime: str,
        model: str,
        provider: str,
        cost_tier: str,
        pool_cap: int | None = None,
        pool_models: Sequence[str] | None = None,
    ) -> int: ...

    @abstractmethod
    async def job_update_context(self, tx: Transaction, job_id: str) -> Row | None:
        """PATCH pre-read: status/claim/provenance/retry/decline/kind/repo/result/submitter.

        ``submitter_urn`` is the last column so the PATCH handler can authorize a
        submitter (or orchestrator-capable agent) cancellation of its own job
        without a second query (defect 2026-10-25).
        """
        ...

    @abstractmethod
    async def job_stats_context(self, tx: Transaction, job_id: str) -> Row | None: ...

    #: Whether :meth:`claim_candidate_list` is expressed in this backend's SQL
    #: (sqlite does). Multiprocess deployments claim from several processes at
    #: once; the router asks for this ordered list so each process can start at
    #: a different row. Backends that do not implement it fall back to
    #: :meth:`queued_candidates` — the claim itself stays atomic either way.
    supports_claim_candidate_list: bool = False

    async def claim_candidate_list(
        self,
        tx: Transaction,
        *,
        agent_urn: str,
        now: float,
        limit: int,
        unsatisfied_dep_job_ids: set[str] | None = None,
    ) -> tuple[list[Row], list[Row]]:
        """Candidates for the claim scan as ``(own_offers, queued)``.

        Same columns and same filters as :meth:`queued_candidates`, but returned
        in two groups so the router can rotate only the queued tail across
        processes (see ``hive.bus.multiproc.claim_candidate_order``). The offers
        must never rotate: accepting an offer is this agent's own in-flight
        work, not a race with another process.

        The result is ADVISORY, exactly like ``queued_candidates``: the binding
        gate is the atomic in-transaction compare-and-set in
        :meth:`claim_job`. Only ``supports_claim_candidate_list`` backends
        provide it; the default raises so the router falls back.
        """
        raise NotImplementedError(f"{type(self).__name__} has no claim_candidate_list")

    @abstractmethod
    async def agent_spend_add(self, tx: Transaction, *, urn: str, delta: float) -> None: ...

    @abstractmethod
    async def usage_ledger_insert(self, tx: Transaction, **fields: Any) -> None: ...

    @abstractmethod
    async def insert_job_audit(self, tx: Transaction, **fields: Any) -> None: ...

    @abstractmethod
    async def job_claim_context(self, tx: Transaction, job_id: str) -> Row | None: ...

    @abstractmethod
    async def job_retry_context(self, tx: Transaction, job_id: str) -> Row | None: ...

    @abstractmethod
    async def job_release_context(self, tx: Transaction, job_id: str) -> Row | None: ...

    @abstractmethod
    async def active_orchestrator_urn(self, tx: Transaction) -> str | None: ...

    @abstractmethod
    async def active_agent_models(self, tx: Transaction) -> list[dict[str, Any]]:
        """``[{"model", "provider"}]`` for every non-offline agent.

        Feeds submit-time ``preferred_models`` admission (which model names
        some registered worker can actually serve). Deliberately narrow: two
        columns, no JSON parsing, so the check stays cheap on the hot submit
        path and every backend can answer it with one indexed SELECT.
        """
        ...

    # ---- stats reads ----
    @abstractmethod
    async def worker_stats_rows(
        self, tx: Transaction, *, kind: str | None, include_system: bool, top_n: int
    ) -> list[dict[str, Any]]: ...

    @abstractmethod
    async def cache_stats(self, tx: Transaction, *, top_n: int) -> dict[str, Any]: ...

    @abstractmethod
    async def cost_stats_rows(self, tx: Transaction, *, group_by: str, cutoff: float) -> list[dict[str, Any]]: ...

    # ---- messages ----
    @abstractmethod
    async def post_message(self, tx: Transaction, **fields: Any) -> None: ...

    @abstractmethod
    async def list_messages(self, tx: Transaction, **filters: Any) -> list[dict[str, Any]]: ...

    # ---- result cache ----
    @abstractmethod
    async def cache_lookup(self, tx: Transaction, *, cache_key: str, cutoff: float) -> dict[str, Any] | None: ...

    @abstractmethod
    async def cache_store(self, tx: Transaction, **fields: Any) -> None: ...

    @abstractmethod
    async def cache_record_hit(self, tx: Transaction, *, cache_key: str, cost_saved_usd: float, ts: float) -> None: ...

    # ---- stats + schedules ----
    @abstractmethod
    async def upsert_worker_kind_stats(self, tx: Transaction, **fields: Any) -> None: ...

    @abstractmethod
    async def create_schedule(self, tx: Transaction, **fields: Any) -> None: ...

    @abstractmethod
    async def list_schedules(self, tx: Transaction) -> list[dict[str, Any]]: ...

    # ---- reaper: agent lifecycle maintenance ----
    @abstractmethod
    async def select_stale_agent_urns(
        self, tx: Transaction, *, stale_cutoff: float, offline_cutoff: float
    ) -> list[str]: ...

    @abstractmethod
    async def mark_agents_stale(self, tx: Transaction, urns: list[str]) -> None: ...

    @abstractmethod
    async def select_clock_skew_agent_urns(
        self, tx: Transaction, *, live_after: float, future_after: float
    ) -> list[str]:
        """Agents whose heartbeat is outside the server-clock live window
        (2026-11-09 phantom-agent order): older than ``live_after`` or ahead of
        ``future_after`` is stale regardless of the stamp's value. Part of the
        reaper contract (muse review finding: the reaper calls it
        unconditionally, so every backend must provide it)."""
        ...

    @abstractmethod
    async def select_dead_agent_urns(self, tx: Transaction, *, offline_cutoff: float) -> list[str]: ...

    @abstractmethod
    async def release_unstarted_jobs_for_agent(self, tx: Transaction, urn: str) -> list[str]: ...

    @abstractmethod
    async def mark_agent_offline(self, tx: Transaction, urn: str) -> None: ...

    @abstractmethod
    async def purge_offline_agents(self, tx: Transaction, *, cutoff: float) -> int: ...

    # ---- reaper: job lifecycle maintenance ----
    @abstractmethod
    async def select_orphan_claim_candidates(
        self, tx: Transaction, *, now: float, hard_cutoff: float, default_cutoff: float
    ) -> list[tuple]: ...

    @abstractmethod
    async def requeue_orphan_job(self, tx: Transaction, candidate: tuple) -> int: ...

    @abstractmethod
    async def select_due_schedules(self, tx: Transaction, *, now: float) -> list[tuple]: ...

    @abstractmethod
    async def mark_schedule_fired(self, tx: Transaction, *, sched_id: str, now: float, next_at: float) -> None: ...

    @abstractmethod
    async def set_schedule_enabled(self, tx: Transaction, *, sched_id: str, enabled: bool) -> int: ...

    @abstractmethod
    async def select_stale_queued_job_ids(self, tx: Transaction, *, cutoff: float) -> list[str]: ...

    @abstractmethod
    async def cancel_jobs(self, tx: Transaction, ids: list[str], *, ended_at: float) -> None: ...

    @abstractmethod
    async def purge_events_before(self, tx: Transaction, *, cutoff: float) -> None: ...

    @abstractmethod
    async def purge_messages_before(self, tx: Transaction, *, cutoff: float) -> int: ...

    @abstractmethod
    async def purge_expired_cache(self, tx: Transaction, *, cutoff: float) -> int: ...

    @abstractmethod
    async def select_sweepable_test_job_ids(
        self, tx: Transaction, *, statuses: list[str], patterns: tuple[str, ...], cutoff: float
    ) -> list[str]: ...

    @abstractmethod
    async def select_sweepable_terminal_job_ids(
        self, tx: Transaction, *, statuses: list[str], cutoff: float
    ) -> list[str]: ...

    # ---- capacity ledger (Phase 5) ----
    @abstractmethod
    async def capacity_state_load(self, tx: Transaction) -> list[Row]: ...

    @abstractmethod
    async def capacity_state_save(self, tx: Transaction, **fields: Any) -> None: ...

    @abstractmethod
    async def capacity_fold_usage(
        self, tx: Transaction, *, dedup_key: str, service: str, tokens: int, cost_usd: float, now: float
    ) -> bool: ...
