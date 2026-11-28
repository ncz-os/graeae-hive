"""SQLite Hive Mind repository."""

from __future__ import annotations

import json
import logging
import os
import re
import time
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from hive.cp.gpu_slots import api_pin_exclusion_sql as _api_pin_exclusion_sql

try:
    import aiosqlite
except ModuleNotFoundError:
    from . import _sqlite_async as aiosqlite

from hive.cp import job_summary
from hive.cp.lifecycle import DDL as CONTROL_PLANE_DDL
from hive.cp.merge_lanes import DDL as MERGE_LANES_DDL

from . import spend
from .base import HiveMindRepository, Transaction
from .route_manifest import REPORT_COLUMNS, STATE_COLUMNS

log = logging.getLogger(__name__)


def _job_json(value):
    # Oracle listing cursors may preserve already decoded JSON. Empty
    # containers must stay empty containers, not become SQL NULL.
    if isinstance(value, (dict, list)):
        return value
    return json.loads(value) if value else None


#: Dependency statuses whose write releases queued/offered dependents.
RELEASE_DEP_STATUSES = ("failed", "failed_completion", "dead-letter", "cancelled")
#: Why the stale sweeps cancel a row (P1, 2026-11-09): a cancel whose result
#: carries no reason is the ``no_reason`` failure class, so the sweep writes one
#: into the row itself.
STALE_CANCEL_REASON = "stale_queued_swept: no claimant moved the row before the cutoff"
#: The purge path (row deleted outright) cannot report the dep's status.
RELEASE_DEP_PURGED = "purged"
#: Agent timestamps (started_at / last_heartbeat) may run at most this many
#: seconds ahead of the server clock; more is a leaked fixture clock and is
#: rejected (2026-11-09 12:10Z phantom-agent order: server stamps time).
AGENT_FUTURE_SKEW_SECONDS = 300.0
#: The reason a dependent is cancelled with when a dependency it needs died.
DEPENDENCY_FAILED_REASON = "dependency_failed"
#: Result keys naming the job that superseded a cancelled dependency. Only a
#: ``cancelled`` dep carrying one of these (and whose replacement row exists)
#: re-points its dependents instead of failing them.
SUPERSEDE_KEYS = ("superseded_by_job", "superseded_by", "replaced_by", "resubmitted_as")
#: Release-record actions (``record["action"]``).
DEP_ACTION_RELEASED = "released"  # edge dropped (dep done, then purged)
DEP_ACTION_REPOINTED = "repointed"  # edge moved to the dep's replacement
DEP_ACTION_CANCELLED = "cancelled"  # dependent cancelled: dependency_failed


def _elastic_slots_on() -> bool:
    from hive.bus.domain import elastic_slots

    return elastic_slots.elastic_enabled()


def _verify_takes_no_provider_slot(kind) -> bool:
    """A verify job runs a suite and never calls the worker's model, so it must not take (or wait on) that model's
    provider slot. With the pool full every general worker lost every verify claim (2026-11-24: tydeus-coder 26/26
    held, 14 of them by verify jobs). Only with elastic slots on; off keeps the legacy accounting."""
    from hive.bus.domain import elastic_slots

    return _elastic_slots_on() and elastic_slots.is_verify_kind(kind)


@dataclass(frozen=True)
class SqlExpr:
    """A raw SQL expression value for patch_job_status ``sets`` (code-side only).

    Lets a caller express ``col = col + 1`` / ``col = NULL`` / ``col = SYSTIMESTAMP``
    without string-building SQL in the router. The expression text is never
    caller input.
    """

    sql: str


#: An UPDATE guard: the agent row does not carry the ``deregistered`` record an admin
#: deregister writes (status offline + the record in metadata). Portable LIKE over the
#: stored JSON text, evaluated at write time.
_NOT_DEREGISTERED = "NOT (status='offline' AND COALESCE(metadata, '') LIKE '%\"deregistered\"%')"

#: A pool slot in use: an assigned/claimed/running row whose claim lease has
#: not expired at the bound ``now`` (one ``?``). ONE definition for every
#: slot count -- the sqlite atomic claim, ``pool_occupancy`` and the Postgres
#: serialised count -- so a lease that died without a release frees its slot
#: the same way on every backend (audit 2026-11-11, H4).
ACTIVE_LEASE_PREDICATE = (
    "status IN ('offered','claimed','running') AND (claim_lease_expires_at IS NULL OR claim_lease_expires_at > ?)"
)

#: Columns an admin requeue resets. ONE definition, used by
#: :meth:`SqliteHiveRepository.archive_and_requeue_job`, so the endpoint never
#: spells out the reset list (FB51).
REQUEUE_RESET_SETS: dict[str, Any] = {
    "status": "queued",
    "claimed_by": None,
    "claimed_at": None,
    "ended_at": None,
    "result": None,
    "claimed_runtime": None,
    "claimed_model": None,
    "claimed_provider": None,
    "claimed_cost_tier": None,
    "claimed_host_caps": None,
    "claim_lease_expires_at": None,
    "tokens_in": None,
    "tokens_out": None,
    "estimated_cost_usd": None,
    "result_mnemos_id": None,
    # A requeue is an attempt (the ``job_result_history.attempt`` it archives):
    # the counter advances so ``_retry_budget_exhausted`` sees every requeue.
    # Writing 0 here let a requeued-then-failed row come back with a fresh
    # budget for ever (audit 2026-11-11, H3).
    "retry_count": SqlExpr("retry_count+1"),
    "retry_backoff_until": None,
}

#: Result payloads that carry no evidence, so archiving them would add noise.
_EMPTY_RESULT_SPELLINGS = {"", "{}", "[]", "null"}


def _requeue_sets(extra_sets: Mapping[str, Any] | None) -> dict[str, Any]:
    """The column writes of one requeue: ``extra_sets``, then the reset on top.

    The reset always wins for a column it owns (``status``, the claim fields,
    ``result``), so an ``extra_sets`` caller (the route change of a live
    requeue: ``preferred_models``, 2026-11-05) can never move the row out of
    ``queued``.
    """
    return {**dict(extra_sets or {}), **REQUEUE_RESET_SETS}


class DependencyNotReady(RuntimeError):
    """Raised when a claim is attempted on a job whose ``depends_on`` are not
    all ``done``. Raised inside the caller's transaction so the claim path can
    skip the candidate (batch dequeue) or answer 409 (targeted claim)."""

    def __init__(self, job_id: str) -> None:
        super().__init__(f"job has unsatisfied DAG dependencies: {job_id}")
        self.job_id = job_id


NARROW_HOSTS = {"bigpi", "clawpi", "zeropi"}
NARROW_ALLOWLIST = ("cixmini-os:", "ncz-os-", "fleet-infra:")


REQUEUE_RECEIPT_COLUMNS = (
    "operation_id VARCHAR(64) PRIMARY KEY, request_hash VARCHAR(64) NOT NULL, response_json CLOB NOT NULL"
)


# An actor marks an API-managed lease. A bus-managed lease follows the linked
# attempt's job state, including reaper and administrative transitions.
PROVIDER_SLOT_LEASE_COLUMNS = """
    id VARCHAR(36) PRIMARY KEY,
    provider VARCHAR(64) NOT NULL,
    holder VARCHAR(256) NOT NULL,
    holder_kind VARCHAR(16) NOT NULL
        CHECK (holder_kind IN ('hive_job', 'lieutenant', 'session', 'tool')),
    host VARCHAR(256) NOT NULL,
    job_id VARCHAR(64),
    acquired_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    renewed_at REAL NOT NULL,
    released_at REAL,
    actor VARCHAR(512),
    UNIQUE (holder, provider)
"""


PROVIDER_SLOT_ACTIVITY_COLUMNS = """
    provider VARCHAR(64) NOT NULL,
    observed_at REAL NOT NULL,
    in_flight INTEGER NOT NULL,
    cooling_until REAL NOT NULL
"""

PROVIDER_SLOT_LEARNING_DDL = """
CREATE TABLE IF NOT EXISTS provider_slot_learning (
    provider VARCHAR(64) PRIMARY KEY,
    learned_cap INTEGER NOT NULL,
    clean_streak INTEGER NOT NULL DEFAULT 0,
    cooling_until REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS provider_slot_reports (
    job_id VARCHAR(64) PRIMARY KEY,
    provider VARCHAR(64) NOT NULL,
    outcome VARCHAR(16) NOT NULL,
    reported_at REAL NOT NULL
);
"""

DDL = f"""
-- Fresh-DB shape; matches what the code actually reads & writes
-- (graeae:schema-drift fix 2026-05-23). For live DBs the lifespan
-- migrator below issues idempotent ALTER/CREATE to converge.
CREATE TABLE IF NOT EXISTS route_manifest_state ({STATE_COLUMNS});
INSERT INTO route_manifest_state (id) SELECT 1
WHERE NOT EXISTS (SELECT 1 FROM route_manifest_state WHERE id=1);
CREATE TABLE IF NOT EXISTS route_manifest_reports ({REPORT_COLUMNS});
CREATE TABLE IF NOT EXISTS provider_slot_leases ({PROVIDER_SLOT_LEASE_COLUMNS});
CREATE INDEX IF NOT EXISTS idx_provider_slot_expiry ON provider_slot_leases(released_at, expires_at);
CREATE TABLE IF NOT EXISTS provider_slot_activity ({PROVIDER_SLOT_ACTIVITY_COLUMNS});
{PROVIDER_SLOT_LEARNING_DDL}
CREATE INDEX IF NOT EXISTS idx_slot_activity ON provider_slot_activity(provider, observed_at);
CREATE TABLE IF NOT EXISTS provider_slot_mutex (id INTEGER PRIMARY KEY);
INSERT INTO provider_slot_mutex (id) SELECT 1
WHERE NOT EXISTS (SELECT 1 FROM provider_slot_mutex WHERE id=1);
CREATE TABLE IF NOT EXISTS plan_lane_lease (
  id INTEGER PRIMARY KEY, state_json TEXT
);
INSERT INTO plan_lane_lease (id, state_json) SELECT 1, NULL
WHERE NOT EXISTS (SELECT 1 FROM plan_lane_lease WHERE id=1);
CREATE TABLE IF NOT EXISTS host_drains (
    host VARCHAR(63) PRIMARY KEY,
    deadline REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS agents (
  urn TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  host TEXT NOT NULL,
  session_id TEXT NOT NULL,
  pid INTEGER,
  capabilities TEXT,
  version TEXT,
  started_at REAL NOT NULL,
  last_heartbeat REAL NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('online','idle','stale','offline','error')),
  metadata TEXT,
  -- v0.2 cost/runtime/autonomy columns (graeae:schema-drift)
  runtime TEXT,
  model TEXT,
  provider TEXT,
  autonomy_level TEXT,
  cost_tier TEXT,
  current_load TEXT,
  auth_method TEXT,
  plan_cap_usd REAL,
  plan_period_used_usd REAL DEFAULT 0,
  subscription_pools TEXT
);
CREATE INDEX IF NOT EXISTS idx_agents_status      ON agents(status);
CREATE INDEX IF NOT EXISTS idx_agents_kind        ON agents(kind);

CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  submitter_urn TEXT NOT NULL,                  -- who created the work (user/human OR delegating agent)
  parent_job_id TEXT,
  kind TEXT NOT NULL,                           -- code-edit/research/review/build/test/etc
  description TEXT,
  priority INTEGER NOT NULL DEFAULT 0,          -- higher = more urgent
  deadline REAL,
  required_capabilities TEXT,                   -- json array; worker must have ALL
  eligible_kinds TEXT,                          -- json array; agent kinds eligible (null = any)
  eligible_hosts TEXT,                          -- json array; agent hosts eligible (null = any); e.g. ["cixmini"]
  site TEXT,                                    -- git_sites.json key (github/gitlab-ncz/codeberg/internal)
  repo TEXT,                                    -- owner/name path on that site
  head_branch TEXT,                             -- branch / PR head to check out
  base_branch TEXT,                             -- optional upstream branch head_branch forks off (worker clones base_branch then creates head_branch locally if head_branch doesn't exist upstream)
  branch_created_from TEXT,                     -- submit-time admission: base_branch the worker will create head_branch FROM (head_branch absent on origin, base present)
  pr_number INTEGER,                            -- PR/MR number (forge-specific ref scheme)
  project TEXT,                                 -- #10 FIX: separate project tag from capabilities (riskyeats/investorclaw/etc)
  status TEXT NOT NULL CHECK(status IN ('queued','offered','claimed','running','done','failed','failed_completion','cancelled','dead-letter','needs-review')),
  claimed_by TEXT,                              -- worker urn (set on claim/dequeue)
  claimed_at REAL,
  started_at REAL NOT NULL,                     -- when job ENTERED queue
  ended_at REAL,
  result TEXT,
  -- v0.2 cost/autonomy/retry columns (graeae:schema-drift)
  required_autonomy TEXT,
  max_cost_tier TEXT,
  preferred_providers TEXT,                     -- json array
  preferred_models TEXT,                        -- json array
  claimed_runtime TEXT,
  claimed_model TEXT,
  claimed_provider TEXT,
  claimed_cost_tier TEXT,
  tokens_in INTEGER,
  tokens_out INTEGER,
  estimated_cost_usd REAL,
  mnemos_refs TEXT,                             -- json array of mem_* ids
  result_mnemos_id TEXT,
  required_resources TEXT,                      -- json
  claimed_host_caps TEXT,                       -- json
  tags TEXT,                                    -- json array
  depends_on TEXT,                              -- json array of job ids
  retry_count INTEGER NOT NULL DEFAULT 0,
  max_retries INTEGER NOT NULL DEFAULT 2,
  retry_backoff_until REAL,
  last_update_at REAL,
  claim_lease_expires_at REAL,
  -- control-plane placer (docs/control-plane, rank 12): all nullable, read only when HIVE_LOOP_PLACER_MODE != off
  requirements TEXT,                            -- json object; declarative placement requirement (hive.cp.placer.Requirement)
  failed_hosts TEXT,                            -- json array; hosts this job already failed on (never re-offered there in live mode)
  placement_reason TEXT,                        -- last placer verdict ("<mode>:<reason>"), for the console
  complexity_tier TEXT,                         -- submitter-declared complexity (light|standard|heavy|critical; hive/cp/complexity.py)
  lane TEXT                                     -- submitter-requested routing lane (coding|hard|bulk|review)
);
CREATE INDEX IF NOT EXISTS idx_jobs_status            ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_submitter         ON jobs(submitter_urn);
CREATE INDEX IF NOT EXISTS idx_jobs_claimed_by        ON jobs(claimed_by);
CREATE INDEX IF NOT EXISTS idx_jobs_parent            ON jobs(parent_job_id);
CREATE INDEX IF NOT EXISTS idx_jobs_queue             ON jobs(status, priority DESC, started_at ASC);

CREATE TABLE IF NOT EXISTS job_audit_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id TEXT NOT NULL,
  ts REAL NOT NULL,
  actor_urn TEXT,
  old_status TEXT,
  new_status TEXT,
  old_claimed_by TEXT,
  new_claimed_by TEXT,
  patch TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_job_audit_job_ts ON job_audit_log(job_id, ts);

-- Append-only archive of the result payload a job carried when an admin
-- requeue/reclassify cleared it (FB51). A table rather than a JSON list on the
-- jobs row: the row stays small on the hot queue path, the history is never
-- rewritten, and every backend can append by key without parsing CLOB JSON.
CREATE TABLE IF NOT EXISTS job_result_history (
  id TEXT PRIMARY KEY,
  job_id TEXT NOT NULL,
  attempt INTEGER NOT NULL,
  prior_status TEXT,
  archived_at REAL NOT NULL,
  actor_urn TEXT,
  reason TEXT,
  action TEXT,
  payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_job_result_history_job ON job_result_history(job_id, archived_at);

CREATE TABLE IF NOT EXISTS job_requeue_receipts ({REQUEUE_RECEIPT_COLUMNS.replace("CLOB", "TEXT")});

-- Operator-bound Codex model authorizations. The job row remains untrusted;
-- only the admin/orchestrator route writes this table.
CREATE TABLE IF NOT EXISTS job_codex_authorizations (
  job_id TEXT NOT NULL,
  model TEXT NOT NULL,
  actor_urn TEXT NOT NULL,
  created_at REAL NOT NULL,
  PRIMARY KEY (job_id)
);

CREATE TABLE IF NOT EXISTS messages (
  id TEXT PRIMARY KEY,
  from_urn TEXT NOT NULL,
  to_urn TEXT,
  in_reply_to TEXT,
  topic TEXT NOT NULL,
  payload TEXT NOT NULL,
  ts REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_to    ON messages(to_urn);
CREATE INDEX IF NOT EXISTS idx_messages_topic ON messages(topic);
CREATE INDEX IF NOT EXISTS idx_messages_ts    ON messages(ts);

CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts REAL NOT NULL,
  kind TEXT NOT NULL,
  payload TEXT NOT NULL,
  agent_urn TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_ts    ON events(ts);
CREATE INDEX IF NOT EXISTS idx_events_kind  ON events(kind);
CREATE INDEX IF NOT EXISTS idx_events_agent ON events(agent_urn);

-- v0.2 tables (graeae:schema-drift fix 2026-05-23)
CREATE TABLE IF NOT EXISTS hive_cache (
  cache_key TEXT PRIMARY KEY,
  result_json TEXT NOT NULL,
  source_job_id TEXT,
  result_mnemos_id TEXT,
  hit_count INTEGER NOT NULL DEFAULT 0,
  cost_saved_usd REAL NOT NULL DEFAULT 0,
  model TEXT,
  provider TEXT,
  cached_at REAL NOT NULL,
  last_hit_at REAL
);
CREATE INDEX IF NOT EXISTS idx_hive_cache_cached_at ON hive_cache(cached_at);

CREATE TABLE IF NOT EXISTS worker_kind_stats (
  urn TEXT NOT NULL,
  kind TEXT NOT NULL,
  success_count INTEGER NOT NULL DEFAULT 0,
  fail_count INTEGER NOT NULL DEFAULT 0,
  cancelled_count INTEGER NOT NULL DEFAULT 0,
  total_tokens_in INTEGER NOT NULL DEFAULT 0,
  total_tokens_out INTEGER NOT NULL DEFAULT 0,
  total_cost_usd REAL NOT NULL DEFAULT 0,
  total_duration_sec REAL NOT NULL DEFAULT 0,
  last_run REAL,
  PRIMARY KEY (urn, kind)
);
CREATE INDEX IF NOT EXISTS idx_wkstats_kind ON worker_kind_stats(kind);

CREATE TABLE IF NOT EXISTS scheduled_jobs (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  created_by_urn TEXT NOT NULL,
  interval_seconds INTEGER NOT NULL,
  job_template TEXT NOT NULL,
  enabled INTEGER NOT NULL DEFAULT 1,
  last_fired_at REAL,
  next_fire_at REAL NOT NULL,
  fire_count INTEGER NOT NULL DEFAULT 0,
  created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sched_next ON scheduled_jobs(next_fire_at, enabled);

-- Per-service capacity ledger (Phase 5). Persisted so admission state survives a
-- bus restart and is shared; every write is a keyed SET-upsert (idempotent).
CREATE TABLE IF NOT EXISTS capacity_ledger (
  service TEXT PRIMARY KEY,
  in_flight INTEGER NOT NULL DEFAULT 0,
  tokens_used INTEGER NOT NULL DEFAULT 0,
  spent_usd REAL NOT NULL DEFAULT 0,
  limited_until REAL NOT NULL DEFAULT 0,
  window_start REAL NOT NULL DEFAULT 0,
  updated_at REAL NOT NULL DEFAULT 0
);

-- Dedup keys for usage folds: a replayed telemetry report (same key) must not
-- double-count into the ledger. The UNIQUE key makes the fold idempotent.
CREATE TABLE IF NOT EXISTS capacity_usage (
  dedup_key TEXT PRIMARY KEY,
  service TEXT NOT NULL,
  tokens INTEGER NOT NULL DEFAULT 0,
  cost_usd REAL NOT NULL DEFAULT 0,
  ts REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cap_usage_service_ts ON capacity_usage(service, ts);
"""


_JSON_PATH_TOKEN = re.compile(r"\.([^.\[\]]+)|\[(\d+)\]")


def _json_value(doc: Any, path: Any) -> Any:
    """SQL ``JSON_VALUE(doc, '$.a.b[0]')`` for stock SQLite, which does not provide it.

    The repository SQL is written once in the common dialect and the other backends
    (Oracle, PostgreSQL, MySQL, DB2) translate it to engines that all have the SQL/JSON
    ``JSON_VALUE``. SQLite supplies the same function here, so the shared SQL never has to
    switch to a SQLite-only spelling that the other backends cannot run.
    Scalars come back as scalars, objects and arrays as compact JSON text, booleans as
    'true'/'false' (as the other engines return them); a missing key, bad path or invalid
    JSON is NULL. A scalar string longer than ``job_summary.SUMMARY_SCALAR_LIMIT`` is
    NULL too -- the Oracle ``JSON_VALUE`` VARCHAR2(4000) behaviour the projection relies on.
    """
    if doc is None or not isinstance(path, str) or not path.startswith("$"):
        return None
    try:
        value = json.loads(doc) if isinstance(doc, (str, bytes)) else doc
    except (TypeError, ValueError):
        return None
    return _json_walk_value(value, path)


def _json_query(doc: Any, path: Any) -> Any:
    """SQL ``JSON_QUERY(doc, '$.a')`` for stock SQLite, which does not provide it.

    ``JSON_QUERY`` returns an OBJECT or ARRAY as JSON text, and NULL for a
    scalar, a missing member or invalid JSON -- the behaviour the summary
    projection relies on for the nested ``reviewer`` / ``verdict`` fields (a
    ``JSON_VALUE`` on an object yields NULL on Oracle, so objects need this).
    The other backends run the SQL/JSON ``JSON_QUERY`` natively.
    """
    if doc is None or not isinstance(path, str) or not path.startswith("$"):
        return None
    try:
        value = json.loads(doc) if isinstance(doc, (str, bytes)) else doc
    except (TypeError, ValueError):
        return None
    value = _json_walk(value, path)
    # JSON_QUERY of a scalar (or absent member) is NULL, not the scalar
    if not isinstance(value, (dict, list)):
        return None
    return json.dumps(value, separators=(",", ":"))


def _json_walk(doc_value: Any, path: str) -> Any:
    """The raw member ``path`` names inside an already-decoded ``doc_value`` (or ``None``)."""
    value = doc_value
    for key, index in _JSON_PATH_TOKEN.findall(path[1:]):
        if key:
            if not isinstance(value, dict) or key not in value:
                return None
            value = value[key]
        else:
            i = int(index)
            if not isinstance(value, list) or i >= len(value):
                return None
            value = value[i]
    return value


def _json_walk_value(value: Any, path: str) -> Any:
    """``JSON_VALUE``'s rendering of the member ``path`` names, from an already-decoded document."""
    value = _json_walk(value, path)
    if value is None:
        return None
    if isinstance(value, str) and len(value) > job_summary.SUMMARY_SCALAR_LIMIT:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"))
    return value


# Registry-known provider names (NG2-HV-025): the provider half of the
# declared ``<provider>/<model>`` model keys plus the declared provider
# table names. The unknown-provider fallback only folds into one of these;
# a vendor/org prefix that is not a provider (zai-org/..., openai/gpt-x on
# a NULL-provider row) stays in 'unknown' so production never invents a
# spend bucket no ledger row can match.
_REGISTRY_PROVIDER_NAMES = frozenset(
    {
        "amd-tokenlab",
        "anthropic",
        "arcee",
        "bedrock",
        "claude",
        "deepseek",
        "deepseek-direct",
        "eih",
        "gemini",
        "gemini-flash",
        "gemini-pro",
        "groq",
        "local",
        "local-llamacpp",
        "local-vllm",
        "meta",
        "minimax",
        "ngc",
        "nvidia",
        "nvidia-ngc",
        "ollama",
        "ollama-cerberus",
        "openai",
        "openai-gpt55",
        "openai-mini",
        "openai-pro",
        "pantheon",
        "perplexity",
        "radium",
        "together",
        "together-pro",
        "xai",
        "xiaomi",
    }
)


def _is_missing_table_error(exc: BaseException) -> bool:
    """True when ``exc`` means the optional rollup table is absent (not a real
    failure): sqlite ``no such table``, postgres ``UndefinedTable`` (SQLSTATE
    42P01), oracle ``ORA-00942``, mysql ``ER_NO_SUCH_TABLE (1146)``, DB2
    ``SQL0204N``."""
    text = f"{type(exc).__name__}: {exc}".lower()
    code = str(getattr(exc, "pgcode", "") or getattr(exc, "sqlstate", "") or "").upper()
    if code == "42P01":
        return True
    # ``1146`` is only a missing-table signal from mysql with its canonical
    # ``table ... doesn't exist`` wording; a bare numeric match would swallow
    # unrelated errors whose message happens to embed those digits.
    if "1146" in text and re.search(r"table .* doesn'?t exist", text):
        return True
    return any(
        marker in text
        for marker in ("no such table", "undefinedtable", "ora-00942", "sql0204")
    )


def _registry_provider_for_model(claimed_model: Any) -> str | None:
    """Provider half of a ``<provider>/<model>`` claimed_model, when it is a
    registry-known provider (else ``None``: the row stays ``'unknown'``)."""
    if not isinstance(claimed_model, str) or "/" not in claimed_model:
        return None
    head = claimed_model.split("/", 1)[0].strip().lower()
    return head if head in _REGISTRY_PROVIDER_NAMES else None


def _fold_provider_model_fallback(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Fold ``unknown``-bucket rows with a ``<provider>/<model>`` claimed_model
    into the registry provider bucket (NG2-HV-025).

    The GROUP BY runs on ``COALESCE(NULLIF(claimed_provider,''),'unknown')``
    plus the raw ``claimed_model`` so every backend groups on plain columns;
    rows whose provider was unset but whose model names a ``provider/model``
    key move to that provider. Sums and counts merge; the average duration
    is a duration-weighted recomputation over the folded rows that carried a
    non-NULL average (a NULL SQL average contributes no weight, and a bucket
    whose rows all had NULL averages stays NULL rather than 0.0). The
    internal ``claimed_model`` grouping column is dropped here so folded
    rows never leak it; ``cost_stats_rows`` only revisits rows it built.
    """
    folded: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for row in rows:
        bucket = row["bucket"] or "unknown"
        if bucket == "unknown":
            fallback = _registry_provider_for_model(row.get("claimed_model"))
            if fallback:
                bucket = fallback
        slot = folded.get(bucket)
        if slot is None:
            slot = dict(row)
            slot.pop("claimed_model", None)
            slot["bucket"] = bucket
            avg = row.get("avg_duration_sec")
            slot["_dur_sum"] = (avg * (row.get("job_count") or 0)) if avg is not None else 0.0
            slot["_dur_n"] = (row.get("job_count") or 0) if avg is not None else 0
            folded[bucket] = slot
            order.append(bucket)
        else:
            slot["job_count"] = (slot["job_count"] or 0) + (row.get("job_count") or 0)
            slot["tokens_in"] = (slot["tokens_in"] or 0) + (row.get("tokens_in") or 0)
            slot["tokens_out"] = (slot["tokens_out"] or 0) + (row.get("tokens_out") or 0)
            slot["estimated_cost_usd"] = round(
                (slot["estimated_cost_usd"] or 0) + (row.get("estimated_cost_usd") or 0), 4
            )
            avg = row.get("avg_duration_sec")
            if avg is not None:
                slot["_dur_sum"] = slot["_dur_sum"] + avg * (row.get("job_count") or 0)
                slot["_dur_n"] = slot["_dur_n"] + (row.get("job_count") or 0)
    out = []
    for bucket in order:
        slot = folded[bucket]
        n = slot.pop("_dur_n")
        total = slot.pop("_dur_sum")
        if n:
            slot["avg_duration_sec"] = round(total / n, 2)
        # else: keep the single-row SQL average as-is (NULL stays NULL).
        slot.pop("claimed_model", None)
        out.append(slot)
    out.sort(key=lambda r: (-(r.get("estimated_cost_usd") or 0), -(r.get("job_count") or 0)))
    return out


def _memoized_json_functions() -> tuple[Any, Any]:
    """A ``(JSON_VALUE, JSON_QUERY)`` pair sharing a ONE-DOCUMENT memo.

    The summary projection selects N fields off ONE row's ``result`` in a
    single row step, so the N UDF calls for a row arrive back to back with the
    SAME ``doc``. Decoding that document once per row (not once per field) is
    what keeps the SQLite projection cheaper than the whole-payload decode it
    replaces (the benchmark ``tests/bench_work_items_summary.py`` shows both).
    The memo lives in the closure returned here and is registered on ONE
    connection, so it is never shared across threads, tasks or connections --
    no global mutable state and no cross-query race. It holds at most the last
    document seen (bounded), and is a pure function of ``(doc, path)``: two
    different documents never share a slot, so a value can never leak from one
    row to another.
    """
    memo: dict[str, Any] = {"raw": object(), "value": None}

    def _decode(doc: Any) -> Any:
        if not isinstance(doc, (str, bytes)):
            return doc
        if memo["raw"] == doc:
            return memo["value"]
        try:
            value = json.loads(doc)
        except (TypeError, ValueError):
            value = None
        memo["raw"] = doc
        memo["value"] = value
        return value

    def json_value(doc: Any, path: Any) -> Any:
        if doc is None or not isinstance(path, str) or not path.startswith("$"):
            return None
        value = _decode(doc)
        if value is None:
            return None
        return _json_walk_value(value, path)

    def json_query(doc: Any, path: Any) -> Any:
        if doc is None or not isinstance(path, str) or not path.startswith("$"):
            return None
        value = _decode(doc)
        if value is None:
            return None
        walked = _json_walk(value, path)
        if not isinstance(walked, (dict, list)):
            return None
        return json.dumps(walked, separators=(",", ":"))

    return json_value, json_query


#: the ``jobs`` columns ``list_jobs`` selects *before* ``result``. The SELECT
#: and the summary reprojection below both derive from this one tuple, so the
#: result column can never drift from the index the repack slices at.
_JOB_COLUMNS_BEFORE_RESULT = (
    "id",
    "submitter_urn",
    "parent_job_id",
    "kind",
    "description",
    "priority",
    "status",
    "claimed_by",
    "started_at",
    "ended_at",
)
#: the ``jobs`` columns ``list_jobs`` selects *after* ``result``. Together with
#: :data:`_JOB_COLUMNS_BEFORE_RESULT` these are the whole row; the SELECT and the
#: summary repack below both derive from these tuples, so a row's width and the
#: index the projection occupies can never drift from the query.
_JOB_COLUMNS_AFTER_RESULT = (
    "estimated_cost_usd",
    "required_capabilities",
    "eligible_kinds",
    "eligible_hosts",
    "site",
    "repo",
    "head_branch",
    "base_branch",
    "pr_number",
    "max_retries",
    "retry_count",
    "claimed_at",
    "claim_lease_expires_at",
    "last_update_at",
    "claimed_model",
    "claimed_provider",
    "claimed_runtime",
    "claimed_cost_tier",
    "preferred_providers",
    "preferred_models",
    "depends_on",
    "project",
    "max_cost_tier",
    "mnemos_refs",
    "complexity_tier",
    "lane",
)
#: where ``result`` sits in a ``list_jobs`` row (``len`` of the columns above)
_RESULT_COLUMN_INDEX = len(_JOB_COLUMNS_BEFORE_RESULT)
#: how many columns a ``list_jobs`` row carries when ``result`` is ONE slot:
#: pre-result + result + post-result. A projection must reproduce exactly this
#: width (its N columns collapsing back to the single result slot).
_ROW_WIDTH_WITH_SINGLE_RESULT = len(_JOB_COLUMNS_BEFORE_RESULT) + 1 + len(_JOB_COLUMNS_AFTER_RESULT)


# Additive live-schema convergence, shared by every backend's init (sqlite runs them through
# _ensure_column; postgres through ADD COLUMN IF NOT EXISTS).
LIVE_COLUMNS: tuple[tuple[str, str, str], ...] = (
    # agents — v0.2 cost/runtime/autonomy columns
    ("agents", "runtime", "runtime TEXT"),
    ("agents", "model", "model TEXT"),
    ("agents", "provider", "provider TEXT"),
    ("agents", "autonomy_level", "autonomy_level TEXT"),
    ("agents", "cost_tier", "cost_tier TEXT"),
    ("agents", "current_load", "current_load TEXT"),
    ("agents", "auth_method", "auth_method TEXT"),
    ("agents", "plan_cap_usd", "plan_cap_usd REAL"),
    ("agents", "plan_period_used_usd", "plan_period_used_usd REAL DEFAULT 0"),
    ("agents", "subscription_pools", "subscription_pools TEXT"),
    # jobs — project tag + v0.2 cost/autonomy/retry columns
    ("jobs", "project", "project TEXT"),
    ("jobs", "eligible_hosts", "eligible_hosts TEXT"),
    ("jobs", "required_autonomy", "required_autonomy TEXT"),
    ("jobs", "max_cost_tier", "max_cost_tier TEXT"),
    ("jobs", "preferred_providers", "preferred_providers TEXT"),
    ("jobs", "preferred_models", "preferred_models TEXT"),
    ("jobs", "claimed_runtime", "claimed_runtime TEXT"),
    ("jobs", "claimed_model", "claimed_model TEXT"),
    ("jobs", "claimed_provider", "claimed_provider TEXT"),
    ("jobs", "claimed_cost_tier", "claimed_cost_tier TEXT"),
    ("jobs", "tokens_in", "tokens_in INTEGER"),
    ("jobs", "tokens_out", "tokens_out INTEGER"),
    ("jobs", "estimated_cost_usd", "estimated_cost_usd REAL"),
    ("jobs", "mnemos_refs", "mnemos_refs TEXT"),
    ("jobs", "result_mnemos_id", "result_mnemos_id TEXT"),
    ("jobs", "required_resources", "required_resources TEXT"),
    ("jobs", "claimed_host_caps", "claimed_host_caps TEXT"),
    ("jobs", "tags", "tags TEXT"),
    ("jobs", "depends_on", "depends_on TEXT"),
    ("jobs", "retry_count", "retry_count INTEGER NOT NULL DEFAULT 0"),
    ("jobs", "max_retries", "max_retries INTEGER NOT NULL DEFAULT 2"),
    ("jobs", "retry_backoff_until", "retry_backoff_until REAL"),
    ("jobs", "last_update_at", "last_update_at REAL"),
    ("jobs", "claim_lease_expires_at", "claim_lease_expires_at REAL"),
    # Thrash fix (2026-06-02): per-job count of worker-decline requeues.
    ("jobs", "decline_count", "decline_count INTEGER NOT NULL DEFAULT 0"),
    ("jobs", "site", "site TEXT"),
    ("jobs", "repo", "repo TEXT"),
    ("jobs", "head_branch", "head_branch TEXT"),
    # base_branch (2026-10-21): optional upstream branch head_branch forks off.
    # Live HIVE_JOBS rows created before this migration have no value here;
    # hive_worker.py on 4d4fc85 already reads job.get("base_branch") so the
    # optional/nullable contract is the one it expects.
    ("jobs", "base_branch", "base_branch TEXT"),
    # branch_created_from (2026-10-25): the base_branch the worker will
    # create head_branch from, recorded at SUBMIT when head_branch is
    # absent on origin but base_branch exists (submit-time branch
    # admission). NULL means "nothing to create".
    ("jobs", "branch_created_from", "branch_created_from TEXT"),
    ("jobs", "pr_number", "pr_number INTEGER"),
    # control-plane placer (rank 12): nullable, additive; unused while
    # HIVE_LOOP_PLACER_MODE is off (the default).
    ("jobs", "requirements", "requirements TEXT"),
    ("jobs", "failed_hosts", "failed_hosts TEXT"),
    ("jobs", "placement_reason", "placement_reason TEXT"),
    # submitter-declared complexity tier + routing lane (2026-11-27): the
    # tier tells the worker which lane an authoring job belongs on (heavy and
    # critical go to the "hard" lane), so complex work does not start on the
    # free local rung. Nullable: a row without them keeps today's behaviour.
    ("jobs", "complexity_tier", "complexity_tier TEXT"),
    ("jobs", "lane", "lane TEXT"),
)

LIVE_INDEXES: tuple[str, ...] = (
    "CREATE INDEX IF NOT EXISTS idx_agents_status      ON agents(status)",
    "CREATE INDEX IF NOT EXISTS idx_agents_kind        ON agents(kind)",
    "CREATE INDEX IF NOT EXISTS idx_agents_runtime     ON agents(runtime)",
    "CREATE INDEX IF NOT EXISTS idx_agents_model       ON agents(model)",
    "CREATE INDEX IF NOT EXISTS idx_agents_provider    ON agents(provider)",
    "CREATE INDEX IF NOT EXISTS idx_agents_cost_tier   ON agents(cost_tier)",
    "CREATE INDEX IF NOT EXISTS idx_agents_auth_method ON agents(auth_method)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_project           ON jobs(project)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_autonomy          ON jobs(required_autonomy)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_max_cost_tier     ON jobs(max_cost_tier)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_claimed_provider  ON jobs(claimed_provider)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_claimed_tier      ON jobs(claimed_cost_tier)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_backoff           ON jobs(retry_backoff_until)",
    "CREATE INDEX IF NOT EXISTS idx_jobs_claim_lease       ON jobs(claim_lease_expires_at)",
    "CREATE TABLE IF NOT EXISTS job_audit_log ("
    "id INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL, ts REAL NOT NULL, "
    "actor_urn TEXT, old_status TEXT, new_status TEXT, old_claimed_by TEXT, "
    "new_claimed_by TEXT, patch TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS idx_job_audit_job_ts ON job_audit_log(job_id, ts)",
    # FB51: converge a live DB that predates the result archive.
    "CREATE TABLE IF NOT EXISTS job_result_history ("
    "id TEXT PRIMARY KEY, job_id TEXT NOT NULL, attempt INTEGER NOT NULL, "
    "prior_status TEXT, archived_at REAL NOT NULL, actor_urn TEXT, reason TEXT, "
    "action TEXT, payload TEXT NOT NULL)",
    "CREATE INDEX IF NOT EXISTS idx_job_result_history_job ON job_result_history(job_id, archived_at)",
)

#: Per-job cost ledger. The live Oracle table (MNEMOS.USAGE_LEDGER) predates this DDL and is owned by MNEMOS; the
#: sqlite reference and postgres create the same columns so ``usage_ledger_insert`` runs on every backend (FB38-1).
REVIEW_INTENT_DDL = """
CREATE TABLE IF NOT EXISTS review_intents (
  project TEXT NOT NULL,
  repo TEXT NOT NULL,
  head_branch TEXT NOT NULL,
  head_sha TEXT NOT NULL,
  child_id TEXT,
  reviews_created INTEGER NOT NULL DEFAULT 0,
  terminal_reason TEXT,
  gate_state TEXT,
  gate_base TEXT,
  gate_evidence TEXT,
  probe_after DOUBLE PRECISION NOT NULL DEFAULT 0,
  PRIMARY KEY (project, repo, head_branch, head_sha)
);
CREATE INDEX IF NOT EXISTS idx_review_intents_probe ON review_intents(gate_state,probe_after);
CREATE TABLE IF NOT EXISTS review_intent_children (
  child_id TEXT PRIMARY KEY,
  verdict_json TEXT,
  project TEXT NOT NULL,
  repo TEXT NOT NULL,
  head_branch TEXT NOT NULL,
  head_sha TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_review_branch ON jobs(repo,head_branch);
CREATE TABLE IF NOT EXISTS review_intent_parents (
  parent_id TEXT NOT NULL,
  project TEXT NOT NULL,
  repo TEXT NOT NULL,
  head_branch TEXT NOT NULL,
  head_sha TEXT NOT NULL,
  resume_dispatch INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (parent_id,project,repo,head_branch,head_sha)
);
CREATE INDEX IF NOT EXISTS idx_review_intent_parent_head ON review_intent_parents(project,repo,head_branch,head_sha);
CREATE INDEX IF NOT EXISTS idx_review_intent_resume ON review_intent_parents(resume_dispatch);
CREATE TABLE IF NOT EXISTS review_intent_failures (
  child_id TEXT NOT NULL,
  attempt INTEGER NOT NULL,
  reason TEXT NOT NULL,
  observed_at DOUBLE PRECISION NOT NULL DEFAULT 0,
  PRIMARY KEY (child_id,attempt)
);
CREATE INDEX IF NOT EXISTS idx_review_intent_children_head ON review_intent_children(project,repo,head_branch,head_sha);
"""

USAGE_LEDGER_DDL = """
CREATE TABLE IF NOT EXISTS usage_ledger (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  provider TEXT NOT NULL,
  model TEXT NOT NULL,
  task_kind TEXT NOT NULL,
  tokens_in INTEGER NOT NULL,
  tokens_out INTEGER NOT NULL,
  tokens_reasoning INTEGER NOT NULL DEFAULT 0,
  est_cost_usd REAL NOT NULL,
  latency_ms INTEGER NOT NULL,
  outcome TEXT NOT NULL,
  caller_subsystem TEXT NOT NULL,
  tier TEXT NOT NULL,
  ts TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
  session_id TEXT,
  request_count INTEGER NOT NULL DEFAULT 1,
  plan_window_id TEXT,
  subscription_amortized REAL NOT NULL DEFAULT 0,
  path_kind TEXT NOT NULL DEFAULT 'api'
);
CREATE INDEX IF NOT EXISTS usage_ledger_model_idx ON usage_ledger(provider, model);
CREATE INDEX IF NOT EXISTS usage_ledger_session_idx ON usage_ledger(session_id);
CREATE INDEX IF NOT EXISTS usage_ledger_ts_idx ON usage_ledger(ts);
CREATE INDEX IF NOT EXISTS usage_ledger_window_idx ON usage_ledger(plan_window_id);
CREATE INDEX IF NOT EXISTS usage_ledger_budget_window_idx ON usage_ledger(caller_subsystem, ts);
"""

ACTIVE_DEDUP_INDEX = (
    "CREATE UNIQUE INDEX IF NOT EXISTS jobs_active_dedup_uq ON jobs (dedup_hash) "
    "WHERE dedup_hash IS NOT NULL AND status IN ('queued', 'offered', 'claimed', 'running')"
)


EVENT_INSERT_SQL = "INSERT INTO events (ts, kind, payload, agent_urn) VALUES (?, ?, ?, ?)"


class SqliteHiveRepository(HiveMindRepository):
    async def cp_blocker_observe(self, tx, job_id, rule, now):
        # CP transactions are the local CP store, separate from the bus database.
        await tx.execute("CREATE TABLE IF NOT EXISTS cp_blocker_budget ("
                         "job_id TEXT NOT NULL, rule TEXT NOT NULL, first_seen REAL NOT NULL, "
                         "attempts INTEGER NOT NULL, retry_at REAL NOT NULL, PRIMARY KEY (job_id, rule))")
        await tx.execute("INSERT INTO cp_blocker_budget (job_id, rule, first_seen, attempts, retry_at) "
                         "VALUES (?, ?, ?, 0, ?) ON CONFLICT(job_id, rule) DO NOTHING",
                         (job_id, rule, now, now))
        cursor = await tx.execute("SELECT first_seen, attempts, retry_at FROM cp_blocker_budget "
                                  "WHERE job_id = ? AND rule = ?", (job_id, rule))
        return await cursor.fetchone()

    async def cp_blocker_retry(self, tx, job_id, rule, *, now, retry_at, expected_attempts):
        await tx.execute("UPDATE cp_blocker_budget SET attempts = attempts + 1, retry_at = ? "
                         "WHERE job_id = ? AND rule = ? AND attempts = ? AND retry_at <= ?",
                         (retry_at, job_id, rule, expected_attempts, now))
        return await self.cp_blocker_observe(tx, job_id, rule, now)

    supports_atomic_pool_cap = True
    #: The reference dialect can express the reason prefix filter: case-
    #: insensitive prefix match on the result JSON text (LIKE is
    #: case-insensitive for ASCII in sqlite, so LOWER is unneeded — the
    #: postgres subclass adds its own explicit LOWER to be safe).
    list_jobs_sql_reason = True
    #: The summary projection's scalars arrive as TYPED values on the reference
    #: UDF channel (number / bool / str as the payload wrote them), so
    #: projected_summary must never re-type them (the no-re-parse contract).
    #: Native-SQL/JSON backends (Oracle / Postgres / MySQL / DB2) return every
    #: JSON_VALUE scalar as TEXT and override this to True, so numeric fields
    #: are restored from their number-as-text there.
    projection_scalars_are_text = False
    #: Backend lock clause for the auto-retry row read. SQLite serialises via the
    #: connection; Oracle/Db2 override this to add FOR UPDATE. Kept as a class
    #: attr so the dialect lives in the backend, never in the router.
    _retry_lock_clause = ""
    #: Null-safe equality on ``jobs.result`` with one bound arg, for
    #: ``patch_job_result_cas``. sqlite's ``IS ?`` is sqlite-only (Oracle
    #: ORA-00908, 2026-11-01); each backend overrides it, and ``None`` means
    #: ``result`` cannot be compared in SQL (a CLOB): the row is then read
    #: under ``_retry_lock_clause`` and compared in Python.
    _result_cas_sql: str | None = "result IS ?"

    review_intents_supported = True

    def __init__(self, db_path: str, *, busy_timeout_ms: int = 5000) -> None:
        self.db_path = db_path
        self.busy_timeout_ms = busy_timeout_ms

    async def init(self, schema: str | None = None) -> None:
        """Create/converge the schema. Owns ALL sqlite DDL (Phase 1e): base
        schema, additive live-column migrations, status-CHECK rebuilds, and
        idempotent index re-creates. Called by the bus lifespan via repo.init()."""
        db_dir = os.path.dirname(self.db_path)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        async with self.connection() as db:
            await db.executescript("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")
            await db.executescript((schema or DDL) + CONTROL_PLANE_DDL + MERGE_LANES_DDL + USAGE_LEDGER_DDL)
            await db.executescript(spend.portable_ddl("sqlite"))

            # graeae:schema-drift (2026-05-23): additive migrations for live DBs.
            # New-column indexes stay out of SCHEMA because CREATE INDEX fails on
            # old live tables until the corresponding ALTER TABLE has run.
            async def _ensure_column(conn, table: str, col: str, ddl_fragment: str) -> None:
                cursor = await conn.execute(f"PRAGMA table_info({table})")
                cols = {row[1] for row in await cursor.fetchall()}
                if col not in cols:
                    await conn.execute(f"ALTER TABLE {table} ADD COLUMN {ddl_fragment}")

            async def _ensure_agents_status_allows_stale(conn) -> None:
                async with conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='agents'") as cur:
                    row = await cur.fetchone()
                table_sql = row[0] if row else ""
                if "stale" in table_sql:
                    return
                cols = (
                    "urn",
                    "kind",
                    "host",
                    "session_id",
                    "pid",
                    "capabilities",
                    "version",
                    "started_at",
                    "last_heartbeat",
                    "status",
                    "metadata",
                    "runtime",
                    "model",
                    "provider",
                    "autonomy_level",
                    "cost_tier",
                    "current_load",
                    "auth_method",
                    "plan_cap_usd",
                    "plan_period_used_usd",
                    "subscription_pools",
                )
                col_list = ", ".join(cols)
                await conn.execute("ALTER TABLE agents RENAME TO agents__pre_stale_migration")
                await conn.execute(
                    "CREATE TABLE agents ("
                    "urn TEXT PRIMARY KEY, "
                    "kind TEXT NOT NULL, "
                    "host TEXT NOT NULL, "
                    "session_id TEXT NOT NULL, "
                    "pid INTEGER, "
                    "capabilities TEXT, "
                    "version TEXT, "
                    "started_at REAL NOT NULL, "
                    "last_heartbeat REAL NOT NULL, "
                    "status TEXT NOT NULL CHECK(status IN ('online','idle','stale','offline','error')), "
                    "metadata TEXT, "
                    "runtime TEXT, "
                    "model TEXT, "
                    "provider TEXT, "
                    "autonomy_level TEXT, "
                    "cost_tier TEXT, "
                    "current_load TEXT, "
                    "auth_method TEXT, "
                    "plan_cap_usd REAL, "
                    "plan_period_used_usd REAL DEFAULT 0, "
                    "subscription_pools TEXT)"
                )
                await conn.execute(
                    f"INSERT INTO agents ({col_list}) SELECT {col_list} FROM agents__pre_stale_migration"
                )
                await conn.execute("DROP TABLE agents__pre_stale_migration")

            async def _ensure_jobs_status_allows_dead_letter(conn) -> None:
                # Thrash fix (2026-06-02): older live jobs tables have a CHECK(status
                # IN (...)) that predates 'dead-letter'/'failed_completion'. SQLite
                # cannot ALTER a CHECK in place, so rebuild the table preserving its
                # (possibly drifted) columns + data. No-op when the constraint is
                # already permissive or absent (fresh DBs are created from SCHEMA,
                # which already lists dead-letter).
                async with conn.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='jobs'") as cur:
                    row = await cur.fetchone()
                table_sql = row[0] if row else ""
                if not table_sql:
                    return  # no jobs table yet (e.g. 0-byte/mid-recovery DB) — SCHEMA will create it
                if "CHECK" not in table_sql.upper() or "dead-letter" in table_sql:
                    return  # no status CHECK, or already permissive — nothing to do
                async with conn.execute("PRAGMA table_info(jobs)") as cur:
                    old_cols = [r[1] for r in await cur.fetchall()]
                await conn.execute("ALTER TABLE jobs RENAME TO jobs__pre_deadletter_migration")
                await conn.executescript(DDL)  # recreate jobs (+others, all IF NOT EXISTS) with new CHECK
                # Copy only columns common to old + recreated table — guards against
                # drift columns the recreated SCHEMA lacks (the live_columns ALTERs
                # below re-add any expected-but-missing ones afterwards).
                async with conn.execute("PRAGMA table_info(jobs)") as cur:
                    new_cols = {r[1] for r in await cur.fetchall()}
                common = [c for c in old_cols if c in new_cols]
                col_list = ", ".join(common)
                await conn.execute(
                    f"INSERT INTO jobs ({col_list}) SELECT {col_list} FROM jobs__pre_deadletter_migration"
                )
                await conn.execute("DROP TABLE jobs__pre_deadletter_migration")

            # Run CHECK-constraint rebuilds BEFORE additive column ALTERs: the
            # rebuild recreates the table from SCHEMA (sans drift columns), then the
            # loop re-adds any missing columns (incl. decline_count) to the new table.
            # (SQLite-only path — Oracle/Db2 converge via their repository init().)
            await _ensure_jobs_status_allows_dead_letter(db)
            for table, col, ddl_fragment in LIVE_COLUMNS:
                await _ensure_column(db, table, col, ddl_fragment)
            await _ensure_agents_status_allows_stale(db)

            # D8 round 3: authorization is single-valued per job. Older tables
            # used (job_id, model); retain the newest row, then rebuild the key.
            async with db.execute("PRAGMA table_info(job_codex_authorizations)") as cur:
                auth_columns = await cur.fetchall()
            auth_pk = [row[1] for row in sorted(auth_columns, key=lambda row: row[5]) if row[5]]
            if auth_pk != ["job_id"]:
                await db.execute(
                    "DELETE FROM job_codex_authorizations WHERE rowid NOT IN "
                    "(SELECT rowid FROM (SELECT rowid, ROW_NUMBER() OVER "
                    "(PARTITION BY job_id ORDER BY created_at DESC, rowid DESC) AS rn "
                    "FROM job_codex_authorizations) WHERE rn=1)"
                )
                await db.execute("ALTER TABLE job_codex_authorizations RENAME TO job_codex_authorizations__old")
                await db.execute(
                    "CREATE TABLE job_codex_authorizations (job_id TEXT NOT NULL, model TEXT NOT NULL, "
                    "actor_urn TEXT NOT NULL, created_at REAL NOT NULL, PRIMARY KEY (job_id))"
                )
                await db.execute(
                    "INSERT INTO job_codex_authorizations SELECT job_id, model, actor_urn, created_at "
                    "FROM job_codex_authorizations__old"
                )
                await db.execute("DROP TABLE job_codex_authorizations__old")

            # (Oracle decline_count / CK_HIVE_JOBS_STATUS DDL removed: it was a
            # superseded duplicate of OracleHiveRepository.init/_apply_migrations,
            # which Oracle now runs via repo.init() above.)

            # Idempotent index re-creates (in case live DB pre-dates an index).
            await db.executescript(REVIEW_INTENT_DDL)
            await self._ensure_column(db, "review_intent_failures", "observed_at", "observed_at DOUBLE PRECISION NOT NULL DEFAULT 0")
            for stmt in LIVE_INDEXES:
                await db.execute(stmt)
            await db.commit()
            await self._ensure_column(db, "jobs", "dedup_hash", "dedup_hash TEXT")
            await self._ensure_column(db, "jobs", "decline_count", "decline_count INTEGER NOT NULL DEFAULT 0")
            await db.execute(ACTIVE_DEDUP_INDEX)
            await db.commit()

    async def close(self) -> None:
        return None

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[Transaction]:
        db = await aiosqlite.connect(
            self.db_path,
            timeout=self.busy_timeout_ms / 1000,
            check_same_thread=False,
        )
        try:
            # the summary projection walks ONE row's result N times per row:
            # a per-connection memo decodes that document once (never a global)
            json_value_udf, json_query_udf = _memoized_json_functions()
            await db.create_function("JSON_VALUE", 2, json_value_udf, deterministic=True)
            await db.create_function("JSON_QUERY", 2, json_query_udf, deterministic=True)
            await db.execute("PRAGMA journal_mode=WAL")
            await db.execute("PRAGMA synchronous=NORMAL")
            await db.execute(f"PRAGMA busy_timeout={self.busy_timeout_ms}")
            # Back-ref to the repository that opened this handle: bus helpers
            # that receive ONLY the tx (e.g. hive.bus.deps.release_dependencies)
            # resolve dialect methods on the owning backend instead of
            # re-resolving the module-global repo singleton, which a router
            # may have mocked to a different (temp) repository.
            db._repo = self  # type: ignore[attr-defined]
            yield db
        finally:
            await db.close()

    async def _ensure_column(self, db: Any, table: str, col: str, ddl_fragment: str) -> None:
        try:
            cursor = await db.execute(f"PRAGMA table_info({table})")
            cols = {row[1] for row in await cursor.fetchall()}
        except Exception:
            return
        if col not in cols:
            await db.execute(f"ALTER TABLE {table} ADD COLUMN {ddl_fragment}")

    _event_returning_sql: str | None = None
    _event_rowid_lookup: str | None = None

    async def emit_event(
        self,
        tx: Transaction,
        *,
        ts: float,
        kind: str,
        payload_json: str,
        agent_urn: str | None,
    ) -> int | None:
        values = (ts, kind, payload_json, agent_urn)
        if self._event_returning_sql:
            async with tx.execute(self._event_returning_sql, values) as cur:
                return int((await cur.fetchone())[0])
        async with tx.execute(EVENT_INSERT_SQL, values) as cur:
            rowid = getattr(cur, "lastrowid", None)
        if rowid is not None and self._event_rowid_lookup:
            # Oracle returns the physical ROWID; clients resume from the numeric events.id.
            async with tx.execute(self._event_rowid_lookup, (rowid,)) as cur:
                return int((await cur.fetchone())[0])
        return int(rowid) if rowid is not None else None

    async def register_agent(self, tx: Transaction, **fields: Any) -> None:
        # Server stamps time; client/fixture time cannot persist (2026-11-09
        # 12:10Z: phantom agents reached the production registry with a test
        # fixture NOW in 2027 and never went stale). A timestamp a little ahead
        # of the server clock is tolerated (clock skew), more is rejected.
        limit = time.time() + AGENT_FUTURE_SKEW_SECONDS
        for key in ("started_at", "last_heartbeat"):
            value = fields.get(key)
            if value is not None and value > limit:
                raise ValueError(f"agent {key} must not be in the future (server stamps time): {value}")
        db = tx
        await db.execute(
            "INSERT INTO agents (urn, kind, runtime, model, provider, cost_tier, autonomy_level, "
            "auth_method, plan_cap_usd, plan_period_used_usd, subscription_pools, host, session_id, "
            "pid, capabilities, version, started_at, last_heartbeat, status, metadata) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, 'online', ?)",
            (
                fields["urn"],
                fields["kind"],
                fields["runtime"],
                fields["model"],
                fields["provider"],
                fields["cost_tier"],
                fields["autonomy_level"],
                fields["auth_method"],
                fields["plan_cap_usd"],
                fields.get("subscription_pools_json"),
                fields["host"],
                fields["session_id"],
                fields.get("pid"),
                fields.get("capabilities_json"),
                fields.get("version"),
                fields["started_at"],
                fields["last_heartbeat"],
                fields.get("metadata_json"),
            ),
        )
        await db.commit()

    async def heartbeat_agent(
        self,
        tx: Transaction,
        *,
        urn: str,
        ts: float,
        status: str,
        metadata_json: str | None = None,
        metadata_patch: dict[str, Any] | None = None,
    ) -> int:
        # Same future-timestamp guard as register_agent (server stamps time).
        if ts > time.time() + AGENT_FUTURE_SKEW_SECONDS:
            raise ValueError(f"agent heartbeat ts must not be in the future (server stamps time): {ts}")
        db = tx
        # The row's status and metadata are read first: a DEREGISTERED agent
        # (``status='offline'`` with the ``deregistered`` record the deregister
        # route writes) is never revived by a late heartbeat -- rowcount 0, so
        # the route answers 409 and the worker re-registers (audit 2026-11-11,
        # H5). A plain reaper offline (no record) may come back. The UPDATE
        # itself refuses a row that carries the record (``_NOT_DEREGISTERED``),
        # so a deregister that lands between the read and the write wins even
        # for an agent that was already offline.
        async with db.execute("SELECT status, metadata FROM agents WHERE urn=?", (urn,)) as meta_cur:
            meta_row = await meta_cur.fetchone()
        if not meta_row:
            return 0
        prior_status = meta_row[0]
        try:
            existing = json.loads(meta_row[1]) if meta_row[1] else {}
        except Exception:
            existing = {}
        if not isinstance(existing, dict):
            existing = {}
        if prior_status == "offline" and isinstance(existing.get("deregistered"), dict):
            return 0
        # A patch is merged with the stored metadata INSIDE the storage layer
        # (one connection) so read-merge-write is atomic — the endpoint no
        # longer needs a raw SELECT. Mirrors the old endpoint merge idiom.
        if metadata_patch is not None:
            existing.update(metadata_patch)
            metadata_json = json.dumps(existing, default=str)
        if metadata_json is not None:
            cur = await db.execute(
                f"UPDATE agents SET last_heartbeat=?, status=?, metadata=? WHERE urn=? AND {_NOT_DEREGISTERED}",
                (ts, status, metadata_json, urn),
            )
        else:
            cur = await db.execute(
                f"UPDATE agents SET last_heartbeat=?, status=? WHERE urn=? AND {_NOT_DEREGISTERED}",
                (ts, status, urn),
            )
        await db.commit()
        return cur.rowcount

    async def require_agent(self, tx: Transaction, *, urn: str) -> tuple[Any, ...] | None:
        db = tx
        async with db.execute("SELECT runtime, status FROM agents WHERE urn=?", (urn,)) as cur:
            return await cur.fetchone()

    async def list_agents(self, tx: Transaction, **filters: Any) -> list[dict[str, Any]]:
        sql = (
            "SELECT urn, kind, host, status, last_heartbeat, capabilities, version, metadata, "
            "pid, runtime, model, provider, cost_tier, autonomy_level FROM agents WHERE 1=1"
        )
        args: list[Any] = []
        if filters.get("status"):
            sql += " AND status=?"
            args.append(filters["status"])
        elif not filters.get("include_offline", False):
            sql += " AND status='online'"
        for key in ("kind", "host", "runtime", "pid", "cost_tier"):
            if filters.get(key) is not None:
                sql += f" AND {key}=?"
                args.append(filters[key])
        sql += " ORDER BY last_heartbeat DESC"
        rows: list[dict[str, Any]] = []
        db = tx
        async with db.execute(sql, args) as cur:
            async for r in cur:
                meta = json.loads(r[7]) if r[7] else {}
                rows.append(
                    {
                        "urn": r[0],
                        "kind": r[1],
                        "host": r[2],
                        "status": r[3],
                        "last_heartbeat": r[4],
                        "capabilities": json.loads(r[5]) if r[5] else None,
                        "version": r[6],
                        "metadata": meta,
                        # Multi-model registration: the full ladder a worker
                        # advertised (e.g. the codex worker's gpt-6 rungs) is
                        # carried out of the metadata JSON so the submit-time
                        # served-model check sees every rung, not just the
                        # host-default single column.
                        "models": list(meta.get("_models") or []) if isinstance(meta, dict) else [],
                        "pid": r[8],
                        "runtime": r[9],
                        "model": r[10],
                        "provider": r[11],
                        "cost_tier": r[12],
                        "autonomy_level": r[13],
                    }
                )
        return rows

    async def dedup_agent_instance(
        self, tx: Transaction, *, host: str, kind: str, instance: str, keep_urn: str
    ) -> list[str]:
        """Best-effort removal of stale prior agent rows for a stable instance.

        Select-then-filter in Python (metadata is a CLOB normalized to str on
        Oracle) so the path is identical on every backend. NEVER deletes a row
        that currently holds an in-flight job claim (so a stale duplicate can't
        orphan a running job). Returns the URNs deleted. A failure here must
        never fail a register (the caller catches it).
        """
        db = tx
        async with db.execute("SELECT urn, metadata FROM agents WHERE host=? AND kind=?", (host, kind)) as dup_cur:
            dup_rows = await dup_cur.fetchall()
        stale: list[str] = []
        for d_row in dup_rows or []:
            try:
                d_urn = d_row[0]
                d_meta = d_row[1] if len(d_row) > 1 else None
            except (IndexError, TypeError):
                continue
            if d_urn == keep_urn:
                continue
            if isinstance(d_meta, dict):
                m = d_meta
            else:
                if isinstance(d_meta, (bytes, bytearray)):
                    try:
                        d_meta = d_meta.decode("utf-8", errors="replace")
                    except Exception:
                        d_meta = None
                try:
                    m = json.loads(d_meta) if d_meta else {}
                except Exception:
                    m = {}
            if isinstance(m, dict) and m.get("_instance") == instance:
                stale.append(d_urn)
        for s_urn in stale:
            await db.execute(
                "DELETE FROM agents WHERE urn=? "
                "AND ? NOT IN (SELECT claimed_by FROM jobs "
                "WHERE claimed_by IS NOT NULL AND status IN ('offered','claimed','running'))",
                (s_urn, s_urn),
            )
        return stale

    async def submit_job(self, tx: Transaction, **fields: Any) -> None:
        """Insert one job row.

        Defaults to a fresh ``queued`` row; callers may pass
        ``status``/``result_json``/``ended_at``/``claimed_provider``/``claimed_model``/
        ``claimed_cost_tier``/``estimated_cost_usd``/``result_mnemos_id`` (the
        cache-hit path inserts an already-``done`` row). No commit here — the
        caller owns the transaction (EPIMONE shape).
        """
        db = tx
        await db.execute(
            "INSERT INTO jobs (id, submitter_urn, parent_job_id, kind, description, priority, deadline, "
            "required_capabilities, eligible_kinds, eligible_hosts, project, max_cost_tier, preferred_providers, "
            "preferred_models, mnemos_refs, depends_on, max_retries, dedup_hash, site, repo, head_branch, base_branch, branch_created_from, pr_number, "
            "complexity_tier, lane, "
            "status, started_at, ended_at, result, claimed_provider, claimed_model, claimed_cost_tier, "
            "estimated_cost_usd, result_mnemos_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                fields["id"],
                fields["submitter_urn"],
                fields.get("parent_job_id"),
                fields["kind"],
                fields.get("description"),
                fields.get("priority", 0),
                fields.get("deadline"),
                fields.get("required_capabilities_json"),
                fields.get("eligible_kinds_json"),
                fields.get("eligible_hosts_json"),
                fields.get("project"),
                fields.get("max_cost_tier"),
                fields.get("preferred_providers_json"),
                fields.get("preferred_models_json"),
                fields.get("mnemos_refs_json"),
                fields.get("depends_on_json"),
                int(fields.get("max_retries", 2)),
                fields.get("dedup_hash"),
                fields.get("site"),
                fields.get("repo"),
                fields.get("head_branch"),
                fields.get("base_branch"),
                fields.get("branch_created_from"),
                fields.get("pr_number"),
                fields.get("complexity_tier"),
                fields.get("lane"),
                fields.get("status", "queued"),
                fields["started_at"],
                fields.get("ended_at"),
                fields.get("result_json"),
                fields.get("claimed_provider"),
                fields.get("claimed_model"),
                fields.get("claimed_cost_tier"),
                fields.get("estimated_cost_usd"),
                fields.get("result_mnemos_id"),
            ),
        )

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
    ) -> dict[str, Any] | None:
        db = tx
        async with db.execute(
            "SELECT kind, capabilities, runtime, model, provider, cost_tier, auth_method, "
            "plan_cap_usd, plan_period_used_usd, status FROM agents WHERE urn=?",
            (agent_urn,),
        ) as cur:
            row = await cur.fetchone()
        if not row:
            return {"error": "not_registered"}
        (
            agent_kind,
            caps_json,
            a_runtime,
            a_model,
            a_provider,
            a_tier,
            a_auth,
            a_cap,
            a_used,
            agent_status,
        ) = row
        if agent_status not in active_statuses:
            return {"error": "inactive", "status": agent_status}
        urn_parts = agent_urn.split(":")
        urn_host = (urn_parts[3] if len(urn_parts) >= 4 else "").lower()
        if urn_host in host_denylist:
            return {"error": "host_denylisted", "host": urn_host}
        agent_caps = set(json.loads(caps_json)) if caps_json else set()
        eligible_aliases = kind_aliases(agent_kind, a_runtime)
        a_tier = (a_tier or "C").upper()
        if a_tier not in cost_tiers:
            a_tier = "C"
        a_auth = (a_auth or "unknown").lower()
        sub_throttled = a_auth == "subscription" and a_cap and a_used and a_used >= throttle_headroom * a_cap

        await db.execute("BEGIN IMMEDIATE")
        committed = False
        try:
            async with db.execute(
                "SELECT id, kind, description, priority, deadline, required_capabilities, eligible_kinds, "
                "eligible_hosts, submitter_urn, parent_job_id, started_at, max_cost_tier, preferred_providers, "
                "preferred_models, mnemos_refs, depends_on, retry_count FROM jobs WHERE status='queued' "
                "AND (retry_backoff_until IS NULL OR retry_backoff_until <= ?) "
                "ORDER BY priority DESC, started_at ASC",
                (now,),
            ) as cur:
                async for r in cur:
                    (
                        job_id,
                        j_kind,
                        j_desc,
                        j_prio,
                        j_dead,
                        j_caps_json,
                        _j_kinds_json,
                        _j_hosts_json,
                        j_sub,
                        j_par,
                        j_started,
                        j_max_tier,
                        j_pref_providers,
                        j_pref_models,
                        j_mnemos_refs,
                        j_deps_json,
                        j_retry_count,
                    ) = r
                    if urn_host in NARROW_HOSTS and not (j_kind or "").startswith(NARROW_ALLOWLIST):
                        continue
                    # Same fail-closed gate as claim_job: distinct ids, and
                    # unreadable depends_on never skips its prerequisites.
                    if j_deps_json and not await self._deps_all_done(db, j_deps_json):
                        continue
                    if _j_kinds_json:
                        kinds = set(json_list(_j_kinds_json))
                        if kinds and "*" not in kinds and not kinds.intersection(eligible_aliases):
                            continue
                    if _j_hosts_json:
                        hosts = set(json_list(_j_hosts_json))
                        host_lc = {h.lower() for h in hosts}
                        agent_host = (urn_parts[3] if len(urn_parts) > 3 else "").lower()
                        if hosts and "*" not in hosts and agent_host not in host_lc:
                            continue
                    if j_caps_json:
                        labels = json_list(j_caps_json)
                        if labels and not match_capabilities(labels, agent_caps).eligible:
                            continue
                    job_max_tier = (j_max_tier or "B").upper()
                    if job_max_tier not in cost_tiers:
                        continue
                    if a_tier not in cost_tiers:
                        continue
                    if cost_tiers.index(a_tier) > cost_tiers.index(job_max_tier):
                        continue
                    if sub_throttled and job_max_tier != "A":
                        continue
                    from hive.bus import plan_lane, provider_slots
                    from hive.core.provider_slots import claim_provider

                    ledger_plan = not plan_lane.legacy_hosts_enabled() and plan_lane.plan_model(j_pref_models)
                    if j_pref_providers and not ledger_plan:
                        provs = json.loads(j_pref_providers)
                        if provs and a_provider not in provs:
                            continue
                    if j_pref_models and not ledger_plan:
                        models = json.loads(j_pref_models)
                        if models and a_model not in models:
                            continue
                    allowed, lane_model = await plan_lane.admit(
                        self, db, job_id, agent_urn, a_model, a_provider, now
                    )
                    if not allowed:
                        continue
                    lane_provider = (
                        plan_lane.plan_provider(lane_model) if ledger_plan or lane_model != a_model else a_provider
                    )
                    slot_provider = claim_provider(lane_model, lane_provider)
                    if slot_provider and _verify_takes_no_provider_slot(j_kind):
                        slot_provider = None
                    if slot_provider and not await provider_slots.job_slot_available(self, db, slot_provider, job_id):
                        continue
                    claim_cur = await db.execute(
                        "UPDATE jobs SET status='claimed', claimed_by=?, claimed_at=?, "
                        "claimed_runtime=?, claimed_model=?, claimed_provider=?, claimed_cost_tier=?, "
                        "claim_lease_expires_at=? WHERE id=? AND status='queued' "
                        "AND NOT EXISTS (SELECT 1 FROM agents a JOIN host_drains d ON d.host=LOWER(a.host) "
                        "WHERE a.urn=? AND a.kind IN ('zeroclaw','codex'))",
                        (
                            agent_urn,
                            now,
                            a_runtime,
                            lane_model,
                            lane_provider,
                            a_tier,
                            now + claim_lease_seconds,
                            job_id,
                            agent_urn,
                        ),
                    )
                    if (getattr(claim_cur, "rowcount", 0) or 0) < 1:
                        continue
                    if slot_provider:
                        await provider_slots.record_job_claim(
                            db, slot_provider, job_id, agent_urn, now, now + claim_lease_seconds
                        )
                    await db.execute("COMMIT")
                    committed = True
                    return {
                        "id": job_id,
                        "kind": j_kind,
                        "description": j_desc,
                        "priority": j_prio,
                        "deadline": j_dead,
                        "max_cost_tier": j_max_tier,
                        "submitter_urn": j_sub,
                        "parent_job_id": j_par,
                        "claimed_at": now,
                        "queued_at": j_started,
                        "mnemos_refs": json.loads(j_mnemos_refs) if j_mnemos_refs else [],
                        # Fallback claim path: surface the routed prefs + the
                        # CURRENT attempt so a worker honours model preference
                        # and climbs an escalation rung the same way it does
                        # on POST /v1/jobs/next.
                        "preferred_providers": json.loads(j_pref_providers) if j_pref_providers else [],
                        "preferred_models": json.loads(j_pref_models) if j_pref_models else [],
                        "depends_on": json.loads(j_deps_json) if j_deps_json else [],
                        "retry_count": int(j_retry_count or 0),
                        "claimed_resources": {
                            "runtime": a_runtime,
                            "model": lane_model,
                            "provider": lane_provider,
                            "cost_tier": a_tier,
                        },
                    }
            await db.execute("COMMIT")
            committed = True
            return None
        finally:
            if not committed:
                await db.execute("ROLLBACK")

    async def patch_job_status(
        self,
        tx: Transaction,
        job_id: str,
        *,
        sets: Mapping[str, Any],
        expected_status: str | None = None,
        expected_retry_count: int | None = None,
    ) -> int:
        """Backend-neutral UPDATE of one job row, on the caller's transaction.

        Follows the EPIMONE/MNEMOS convention: the method takes the `tx` handle
        the caller opened (`async with repo.connection() as tx:`) so multi-step
        writes stay atomic. Column names come from code (never caller input);
        every VALUE is bound; None renders SQL NULL. When ``expected_status`` is
        given the UPDATE is a compare-and-set on ``status=?`` (rowcount 0 = lost
        the race / status changed); ``expected_retry_count`` adds
        ``retry_count=?`` to the same WHERE. Returns rowcount.

        ``sets`` may carry a raw SQL-expression value via the sentinel
        ``SqlExpr`` (e.g. ``retry_count=retry_count+1``) — used by the PATCH
        release/retry paths; the expression text is always code-side.
        """
        if not sets:
            return 0
        assign_parts = []
        args: list[Any] = []
        for col, val in sets.items():
            if isinstance(val, SqlExpr):
                assign_parts.append(f"{col}={val.sql}")
            else:
                assign_parts.append(f"{col}=?")
                args.append(val)
        args.append(job_id)
        where = "id=?"
        if expected_status is not None:
            where += " AND status=?"
            args.append(expected_status)
        if expected_retry_count is not None:
            where += " AND retry_count=?"
            args.append(int(expected_retry_count))
        cur = await tx.execute(f"UPDATE jobs SET {', '.join(assign_parts)} WHERE {where}", args)
        return cur.rowcount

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
        """Compare-and-set on ``status`` AND ``result`` (see the ABC).

        With ``_result_cas_sql`` the payload guard is one null-safe predicate
        in the UPDATE. Without it (Oracle/Db2: ``result`` is a CLOB) the row is
        read under ``_retry_lock_clause`` and compared here; the lock holds
        until the caller's commit, so no writer can slip between the compare
        and the write, and the UPDATE still carries the status guard.
        """
        if not sets:
            return 0
        if self._result_cas_sql is None:
            async with tx.execute(
                "SELECT result FROM jobs WHERE id=? AND status=?" + self._retry_lock_clause,
                (job_id, expected_status),
            ) as cur:
                row = await cur.fetchone()
            if row is None or row[0] != expected_result:
                return 0
            return await self.patch_job_status(
                tx, job_id, sets=sets, expected_status=expected_status, expected_retry_count=expected_retry_count
            )
        assign_parts = []
        args: list[Any] = []
        for col, val in sets.items():
            if isinstance(val, SqlExpr):
                assign_parts.append(f"{col}={val.sql}")
            else:
                assign_parts.append(f"{col}=?")
                args.append(val)
        args.extend([job_id, expected_status, expected_result])
        retry_guard = ""
        if expected_retry_count is not None:
            retry_guard = " AND retry_count=?"
            args.append(int(expected_retry_count))
        cur = await tx.execute(
            f"UPDATE jobs SET {', '.join(assign_parts)} WHERE id=? AND status=? AND {self._result_cas_sql}{retry_guard}",
            args,
        )
        return cur.rowcount

    #: The result fields ``reason_prefix`` searches, in the same order the
    #: Python fallback (``routers/jobs.py:_reason_prefix_filter``) reads them.
    _REASON_FIELDS = (
        "last_decline_reason",
        "last_release_reason",
        "failure_reason",
        "error",
        "note",
    )

    @staticmethod
    def _escape_like(text: str) -> str:
        """Escape ``%``/``_``/backslashes so a prefix binds as literal text."""
        return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")

    def _reason_prefix_sql(self, prefix: str) -> tuple[str, list[str]]:
        """The reason_prefix predicate: WHERE fragment plus its bound args.

        A case-insensitive prefix match on each documented reason field
        (``JSON_VALUE`` reads the raw ``result`` text, so a LOB-backed backend
        never compares the blob itself). LIKE wildcards in the prefix are
        escaped and every comparison carries ``ESCAPE '\\'``, so ``_``/``%``
        match only a literal prefix. sqlite's LIKE is already
        case-insensitive for ASCII, so the reference needs no LOWER();
        subclasses wrap the match in an explicit LOWER() where LIKE is
        case-sensitive. The pattern is bound, never interpolated.
        """
        ors = " OR ".join(f"JSON_VALUE(result,'$.{f}') LIKE ? ESCAPE '\\'" for f in self._REASON_FIELDS)
        pattern = f"{self._escape_like(prefix)}%"
        return f" AND ({ors})", [pattern] * len(self._REASON_FIELDS)

    def _review_state_sql(self, wanted: str) -> tuple[str, list[str]]:
        """The review_state predicate: WHERE fragment plus its bound args.

        Matches rows whose ``result.review_state.state`` equals ``wanted``
        exactly (the router only ever passes ``awaiting_review``; unknown
        values are a 400 there). A plain equality on the extracted scalar --
        no LIKE, so no escaping questions.
        """
        return " AND JSON_VALUE(result,'$.review_state.state') = ?", [wanted]

    async def get_job(self, tx: Transaction, *, job_id: str) -> tuple[Any, ...] | None:
        db = tx
        async with db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)) as cur:
            return await cur.fetchone()

    async def list_jobs(self, tx: Transaction, **filters: Any) -> tuple[int, list[dict[str, Any]]]:
        """Backend-neutral job listing (GET /v1/jobs).

        Filters: status, agent_urn, parent_job_id, since, limit, include_result.
        Returns (total_count, rows). Sorting: terminal statuses by ended/started
        DESC; otherwise recency-first with priority as tiebreak.

        ``preferred_providers``/``preferred_models``/``depends_on`` are part of
        the row (fault 2026-10-17: JobCreate accepted them and the row stored
        them, but the response dropped them).
        """
        status = filters.get("status")
        agent_urn = filters.get("agent_urn")
        parent_job_id = filters.get("parent_job_id")
        since = filters.get("since")
        limit = int(filters.get("limit") or 100)
        include_result = bool(filters.get("include_result", True))
        reason_prefix = filters.get("reason_prefix")
        result_fields = filters.get("result_fields")
        projection: tuple[str, ...] | None = None
        if result_fields:
            if reason_prefix:
                raise ValueError(
                    "result_fields and reason_prefix are mutually exclusive: "
                    "the summary projection and the reason predicate disagree on the result column"
                )
            projection = tuple(str(f) for f in result_fields)
        # the SELECT is built from _JOB_COLUMNS_BEFORE_RESULT so the result
        # column's index (the repack below) can never drift from the query.
        _before = ", ".join(_JOB_COLUMNS_BEFORE_RESULT)
        # The result slot: a requested summary projection REPLACES it outright
        # (include_result is then irrelevant -- the caller asked for the compact
        # summary, not the payload), else `result` or NULL when include_result
        # is off. Because the projection -- or `result`/NULL -- always occupies
        # this one slot, the row width and the index the repack slices at are
        # identical on every path.
        if projection is not None:
            _result_expr = job_summary.build_summary_sql(projection)
        elif include_result:
            _result_expr = "result"
        else:
            _result_expr = "NULL AS result"
        col_sql = f"SELECT {_before}, {_result_expr}, {', '.join(_JOB_COLUMNS_AFTER_RESULT)} FROM jobs WHERE 1=1"
        cnt_sql = "SELECT COUNT(*) FROM jobs WHERE 1=1"

        args: list[Any] = []
        cnt_args: list[Any] = []
        if status:
            col_sql += " AND status=?"
            cnt_sql += " AND status=?"
            args.append(status)
            cnt_args.append(status)
        if agent_urn:
            col_sql += " AND (submitter_urn=? OR claimed_by=?)"
            cnt_sql += " AND (submitter_urn=? OR claimed_by=?)"
            args.extend([agent_urn, agent_urn])
            cnt_args.extend([agent_urn, agent_urn])
        if parent_job_id:
            col_sql += " AND parent_job_id=?"
            cnt_sql += " AND parent_job_id=?"
            args.append(parent_job_id)
            cnt_args.append(parent_job_id)
        if since:
            col_sql += " AND started_at >= ?"
            cnt_sql += " AND started_at >= ?"
            args.append(since)
            cnt_args.append(since)
        review_state = filters.get("review_state")
        if reason_prefix:
            # reason_prefix: case-insensitive prefix match on the deploy-line
            # reason fields — result.last_decline_reason (dead-letter),
            # result.last_release_reason (release), result.failure_reason,
            # result.error, plus the dead-letter result.note (it starts with
            # "dead_letter:" and must stay searchable). Each field is read
            # with JSON_VALUE (NULL when absent or non-string, so only real
            # text can match); LIKE wildcards in the prefix are escaped.
            # Combined with the status filter by AND (both in WHERE), and in
            # the COUNT too.
            reason_sql, reason_args = self._reason_prefix_sql(str(reason_prefix))
            col_sql += reason_sql
            cnt_sql += reason_sql
            args.extend(reason_args)
            cnt_args.extend(reason_args)
        if review_state:
            # review_state (awaiting_review): the review-state block on the
            # row's result (result.review_state.state). A SQL filter on both
            # the listing and the COUNT, so rows past the newest `limit`
            # window are still found (the runner's backlog read depends on it).
            review_sql, review_args = self._review_state_sql(str(review_state))
            col_sql += review_sql
            cnt_sql += review_sql
            args.extend(review_args)
            cnt_args.extend(review_args)
        terminal = {"done", "failed", "cancelled", "dead-letter"}
        if status in terminal:
            col_sql += " ORDER BY COALESCE(ended_at, started_at) DESC LIMIT ?"
        else:
            col_sql += " ORDER BY COALESCE(ended_at, started_at) DESC, priority DESC LIMIT ?"
        # The status filter is bound exactly once, in the WHERE clause above.
        # (A previous revision appended it a second time after the ORDER BY and
        # then string-injected `status=?` into WHERE, leaving three
        # placeholders for two args — "Incorrect number of bindings supplied".)
        args.append(limit)
        rows: list[dict[str, Any]] = []
        db = tx
        async with db.execute(cnt_sql, cnt_args) as cur:
            r = await cur.fetchone()
            total = r[0] if r else 0
        async with db.execute(col_sql, args) as cur:
            preserve_json = getattr(cur, "preserve_json", None)
            if preserve_json is not None:
                preserve_json()
            async for r in cur:
                if projection is not None:
                    # one compact result from the projected columns, repacked at
                    # the result position so the column map below is unchanged.
                    # Scalars are already typed and are never re-parsed as JSON;
                    # only the JSON_QUERY object fields are decoded.
                    #
                    # Invariant (asserted, not implied): the projection columns
                    # are exactly the contiguous block r[_start:_end] -- the
                    # result slot widened by len(projection)-1 -- and every
                    # column after it (r[_end:]) is the untouched trailing set.
                    # So the fetched row is len(projection)-1 wider than a plain
                    # row, and collapsing the block to one slot restores the
                    # single-result width.
                    _start = _RESULT_COLUMN_INDEX
                    _end = _start + len(projection)
                    _expected_fetch_width = _ROW_WIDTH_WITH_SINGLE_RESULT + len(projection) - 1
                    if len(r) != _expected_fetch_width:
                        raise RuntimeError(
                            f"summary projection: fetched row has {len(r)} columns, "
                            f"expected {_expected_fetch_width} (SELECT/repack drift)"
                        )
                    _projected_cols = r[_start:_end]
                    if len(_projected_cols) != len(projection):
                        # the SELECT and the repack disagree on width: refuse to
                        # zip rather than hand back a mislabelled summary
                        raise RuntimeError(
                            f"summary projection: expected {len(projection)} projected "
                            f"columns at row index {_start}, got {len(_projected_cols)}"
                        )
                    projected = (
                        job_summary.projected_summary(
                            dict(zip(projection, _projected_cols, strict=True)),
                            scalars_are_text=self.projection_scalars_are_text,
                        )
                        or {}
                    )
                    # collapse the projected block back to the single result slot;
                    # r[_end:] carries every trailing column intact
                    r = r[:_start] + (json.dumps(projected),) + r[_end:]
                    if len(r) != _ROW_WIDTH_WITH_SINGLE_RESULT:  # collapsed width
                        raise RuntimeError(
                            f"summary projection: row after repack has {len(r)} columns, "
                            f"expected {_ROW_WIDTH_WITH_SINGLE_RESULT}"
                        )
                job = {
                    "id": r[0],
                    "submitter_urn": r[1],
                    "parent_job_id": r[2],
                    "kind": r[3],
                    "description": r[4],
                    "priority": r[5],
                    "status": r[6],
                    "claimed_by": r[7],
                    "started_at": r[8],
                    "ended_at": r[9],
                    "result": _job_json(r[10]),
                    "estimated_cost_usd": r[11],
                    "required_capabilities": _job_json(r[12]),
                    "eligible_kinds": _job_json(r[13]),
                    "eligible_hosts": _job_json(r[14]),
                    "site": r[15],
                    "repo": r[16],
                    "head_branch": r[17],
                    "base_branch": r[18],
                    "pr_number": r[19],
                    "max_retries": r[20],
                    "retry_count": r[21],
                    "claimed_at": r[22],
                    "claim_lease_expires_at": r[23],
                    "last_update_at": r[24],
                    "claimed_model": r[25],
                    "claimed_provider": r[26],
                    "claimed_runtime": r[27],
                    "claimed_cost_tier": r[28],
                    "preferred_providers": _job_json(r[29]),
                    "preferred_models": _job_json(r[30]),
                    "depends_on": _job_json(r[31]),
                    "project": r[32],
                    "max_cost_tier": r[33],
                    "mnemos_refs": _job_json(r[34]),
                    # the submitter's declared complexity tier and lane (2026-11-27):
                    # the worker reads them to pick the routing lane.
                    "complexity_tier": r[35],
                    "lane": r[36],
                }
                if not include_result and projection is None:
                    # no payload requested and no summary asked for: drop the slot
                    job.pop("result", None)
                rows.append(job)
        return total, rows

    async def find_active_dedup_job(self, tx: Transaction, *, dedup_hash: str) -> tuple[Any, ...] | None:
        db = tx
        async with (
            db.execute(
                "SELECT id, started_at FROM jobs WHERE dedup_hash=? "
                "AND status IN ('queued', 'offered', 'claimed', 'running') "
                "ORDER BY started_at ASC LIMIT 1",
                (dedup_hash,),
            ) as cur,
        ):
            return await cur.fetchone()

    async def jobs_exist(self, tx: Transaction, *, ids: Sequence[str]) -> set[str]:
        """Of ``ids``, which job ids exist? (one query, bound placeholders)."""
        if not ids:
            return set()
        db = tx
        placeholders = ",".join("?" * len(ids))
        async with db.execute(f"SELECT id FROM jobs WHERE id IN ({placeholders})", tuple(ids)) as cur:
            return {row[0] async for row in cur}

    async def agent_kind_runtimes(self, tx: Transaction) -> list[tuple[str, str]]:
        """(kind, runtime) for every registered agent (kind-alias checking)."""
        db = tx
        async with db.execute("SELECT kind, runtime FROM agents") as cur:
            return [(r[0], r[1]) async for r in cur]

    async def agent_claim_context(self, tx: Transaction, urn: str) -> tuple[Any, ...] | None:
        """The agent row fields the dequeue eligibility check needs."""
        db = tx
        async with db.execute(
            "SELECT kind, capabilities, runtime, model, provider, cost_tier, "
            "auth_method, plan_cap_usd, plan_period_used_usd, status, current_load "
            "FROM agents WHERE urn=?",
            (urn,),
        ) as cur:
            return await cur.fetchone()

    async def pool_occupancy(
        self,
        tx: Transaction,
        *,
        provider: str | None,
        model: str,
        now: float,
        model_prefix: str | None = None,
    ) -> list[tuple[Any, ...]]:
        """Active (claimed_by, id) leases for a pool model (any provider when None).

        ``model_prefix`` (the MiniMax Token Plan pool, M6) counts every lease
        whose model name starts with the prefix OR whose provider is ``provider``;
        a hosted API session is the slot itself, so the GPU engine pin exclusion
        does not apply to that count.
        """
        db = tx
        if model_prefix:
            sql = f"SELECT claimed_by, id FROM jobs WHERE {ACTIVE_LEASE_PREDICATE} AND (lower(claimed_model) LIKE ?"
            args: list[Any] = [now, model_prefix.lower() + "%"]
            if provider is not None:
                sql += " OR lower(claimed_provider)=lower(?)"
                args.append(provider)
            sql += ")"
            async with db.execute(sql, tuple(args)) as cur:
                return [tuple(r) async for r in cur]
        sql = (
            f"SELECT claimed_by, id FROM jobs WHERE {ACTIVE_LEASE_PREDICATE} AND lower(claimed_model)=lower(?)"
        ) + _api_pin_exclusion_sql(pool_models=[model])
        args = [now, model]
        if provider is not None:
            sql += " AND claimed_provider=?"
            args.append(provider)
        async with db.execute(sql, tuple(args)) as cur:
            return [tuple(r) async for r in cur]

    async def queued_candidates(
        self,
        tx: Transaction,
        *,
        agent_urn: str,
        now: float,
        limit: int,
        unsatisfied_dep_job_ids: set[str] | None = None,
    ) -> list[tuple[Any, ...]]:
        """The dequeue candidate scan (queued, plus this agent's own offered).

        ``unsatisfied_dep_job_ids`` (2026-10-25): ids of jobs with a NOT-done
        ``depends_on`` entry, computed inside the caller's transaction. They
        are excluded here ONLY to bound the scan; the binding gate is the
        in-transaction re-check in :meth:`claim_job`, which holds even when a
        caller passes no hint. ``None`` is the legacy no-hint call: no filter.
        """
        db = tx
        blocked = sorted(unsatisfied_dep_job_ids or ())
        sql = (
            "SELECT id, submitter_urn, parent_job_id, kind, description, priority, deadline, "
            "required_capabilities, eligible_kinds, eligible_hosts, project, max_cost_tier, "
            "preferred_providers, preferred_models, mnemos_refs, depends_on, retry_backoff_until, started_at, "
            "site, repo, head_branch, base_branch, pr_number "
            "FROM jobs WHERE (status='queued' OR (status='offered' AND claimed_by=?)) "
            "AND (retry_backoff_until IS NULL OR retry_backoff_until <= ?) "
        )
        args: list[Any] = [agent_urn, now]
        if blocked:
            sql += f"AND id NOT IN ({','.join(['?'] * len(blocked))}) "
            args.extend(blocked)
        sql += "ORDER BY priority DESC, started_at ASC LIMIT ?"
        args.append(limit)
        async with db.execute(sql, args) as cur:
            return [tuple(r) async for r in cur]

    #: See ``HiveMindRepository.supports_claim_candidate_list``.
    supports_claim_candidate_list = True

    async def claim_candidate_list(
        self,
        tx: Transaction,
        *,
        agent_urn: str,
        now: float,
        limit: int,
        unsatisfied_dep_job_ids: set[str] | None = None,
    ) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
        """:meth:`queued_candidates` split into ``(own_offers, queued)``.

        Two scans rather than one: a second process claiming at the same moment
        must not scan the identical ordered prefix, and only the queued tail may
        be rotated (``hive.bus.multiproc.claim_candidate_order``) — an agent's
        own offers are its own in-flight work, never a cross-process race.
        Columns, filters and ordering are exactly ``queued_candidates``', so the
        rows are drop-in compatible with the claim loop.
        """
        db = tx
        blocked = sorted(unsatisfied_dep_job_ids or ())
        cols = (
            "id, submitter_urn, parent_job_id, kind, description, priority, deadline, "
            "required_capabilities, eligible_kinds, eligible_hosts, project, max_cost_tier, "
            "preferred_providers, preferred_models, mnemos_refs, depends_on, retry_backoff_until, started_at, "
            "site, repo, head_branch, base_branch, pr_number"
        )
        block_sql = ""
        block_args: list[Any] = []
        if blocked:
            block_sql = f"AND id NOT IN ({','.join(['?'] * len(blocked))}) "
            block_args = list(blocked)
        tail = "ORDER BY priority DESC, started_at ASC LIMIT ?"

        offers_sql = (
            f"SELECT {cols} FROM jobs WHERE status='offered' AND claimed_by=? "
            "AND (retry_backoff_until IS NULL OR retry_backoff_until <= ?) "
            f"{block_sql}{tail}"
        )
        queued_sql = (
            f"SELECT {cols} FROM jobs WHERE status='queued' "
            "AND (retry_backoff_until IS NULL OR retry_backoff_until <= ?) "
            f"{block_sql}{tail}"
        )
        async with db.execute(offers_sql, [agent_urn, now, *block_args, limit]) as cur:
            offers = [tuple(r) async for r in cur]
        async with db.execute(queued_sql, [now, *block_args, limit]) as cur:
            queued = [tuple(r) async for r in cur]
        return offers, queued

    async def claim_candidate_page(
        self,
        tx: Transaction,
        *,
        agent_urn: str,
        now: float,
        limit: int,
        after: tuple | None = None,
    ) -> tuple[list[tuple[Any, ...]], tuple | None]:
        # Explicit NULL normalization and id tie-break make the cursor portable
        # across SQLite and Oracle (which inherits this implementation).
        keys = [
            "CASE WHEN status='offered' THEN 0 ELSE 1 END",
            "-COALESCE(priority, 0)",
            "COALESCE(started_at, 0)",
            "id",
        ]
        sql = (
            "SELECT id, submitter_urn, parent_job_id, kind, description, priority, deadline, "
            "required_capabilities, eligible_kinds, eligible_hosts, project, max_cost_tier, "
            "preferred_providers, preferred_models, mnemos_refs, depends_on, retry_backoff_until, started_at, "
            "site, repo, head_branch, base_branch, pr_number, " + keys[0] + ", "
            "CASE WHEN failed_hosts IS NOT NULL OR result IS NOT NULL THEN 1 ELSE 0 END, "
            # the submitter's declared complexity tier and routing lane (2026-11-27):
            # the claim payload must carry them so the worker can pick the lane.
            "complexity_tier, lane "
            "FROM jobs WHERE (status='queued' OR (status='offered' AND claimed_by=?)) "
            "AND (retry_backoff_until IS NULL OR retry_backoff_until <= ?) "
        )
        args = [agent_urn, now]
        if after is not None:
            terms = []
            for i, key in enumerate(keys):
                terms.append("(" + " AND ".join([f"{k}=?" for k in keys[:i]] + [f"{key}>?"]) + ")")
                args.extend(after[: i + 1])
            sql += "AND (" + " OR ".join(terms) + ") "
        sql += "ORDER BY " + ", ".join(keys) + " LIMIT ?"
        args.append(limit)
        async with tx.execute(sql, args) as cur:
            rows = [tuple(r) async for r in cur]
        cursor = (rows[-1][23], -(rows[-1][5] or 0), rows[-1][17] or 0, rows[-1][0]) if rows else None
        return rows, cursor

    async def failure_exclusion_snapshot(self, tx: Transaction, *, job_id: str) -> dict | None:
        columns = (
            "id",
            "status",
            "result",
            "failed_hosts",
            "kind",
            "requirements",
            "eligible_hosts",
            "eligible_kinds",
            "required_capabilities",
            "preferred_models",
            "preferred_providers",
            "max_cost_tier",
            "placement_reason",
            "last_update_at",
            "claimed_by",
        )
        async with tx.execute("SELECT " + ",".join(columns) + " FROM jobs WHERE id=?", (job_id,)) as cur:
            row = await cur.fetchone()
        return dict(zip(columns, row, strict=True)) if row else None

    async def expire_failure_exclusion(self, tx: Transaction, *, snapshot: dict, host: str, now: float) -> bool:
        # UPDATE acquires the row/write lock on both SQLite and Oracle. Compare
        # the complete routing snapshot under that lock; never overwrite a new
        # failure, offer, pin or claim observed after eligibility was evaluated.
        await tx.execute("UPDATE jobs SET id=id WHERE id=?", (snapshot["id"],))
        current = await self.failure_exclusion_snapshot(tx, job_id=snapshot["id"])
        if current != snapshot or current["status"] not in ("queued", "offered"):
            return False
        result = json.loads(current["result"] or "{}")
        failed = json.loads(current["failed_hosts"] or "[]")
        failed = [h for h in failed if str(h).lower() != host]
        previous = str(result.get("last_failed_claimant") or "").split(":")
        if len(previous) > 3 and previous[3].lower() == host:
            result.pop("last_failed_claimant", None)
        result.setdefault("failed_host_times", {}).pop(host, None)
        await self.patch_job_status(
            tx,
            snapshot["id"],
            sets={
                "failed_hosts": json.dumps(failed),
                "result": json.dumps(result),
                "last_update_at": now,
            },
            expected_status=current["status"],
        )
        await self.insert_job_audit(
            tx,
            job_id=snapshot["id"],
            ts=now,
            actor_urn="urn:hive:bus:exclusion-recovery",
            old_status=current["status"],
            new_status=current["status"],
            old_claimed_by=current["claimed_by"],
            new_claimed_by=current["claimed_by"],
            patch_json=json.dumps({"reason": "all_eligible_hosts_excluded", "expired_host": host}),
        )
        return True

    async def jobs_with_unsatisfied_deps(self, tx: Transaction, *, ids: Sequence[str]) -> set[str]:
        """Of ``ids``, which jobs have a ``depends_on`` entry not all ``done``?

        The fail-closed evaluation is SHARED with :meth:`claim_job`'s
        in-transaction gate (``_deps_all_done``), so a candidate that looks
        open here is re-checked at claim time under the write lock.

        Batched (2026-10-25 review fix): ONE ``SELECT ... WHERE id IN (...)``
        fetches every ``depends_on`` value for the scan, then each row is
        evaluated with the same fail-closed ``_deps_all_done`` the claim gate
        uses. The previous per-id loop was an N+1 inside the claim
        transaction — exactly the pattern the original ``completed_job_ids``
        batching removed.
        """
        db = tx
        dedup = list(dict.fromkeys(ids))
        if not dedup:
            return set()
        placeholders = ",".join("?" * len(dedup))
        async with db.execute(
            f"SELECT id, depends_on FROM jobs WHERE id IN ({placeholders})",
            dedup,
        ) as cur:
            rows = [(r[0], r[1]) async for r in cur]
        out: set[str] = set()
        for job_id, depends_on in rows:
            if not await self._deps_all_done(db, depends_on):
                out.add(job_id)
        return out

    async def completed_job_ids(self, tx: Transaction, *, ids: Sequence[str]) -> set[str]:
        """Of ``ids``, which are status='done'? (dependency gate)."""
        if not ids:
            return set()
        db = tx
        placeholders = ",".join("?" * len(ids))
        async with db.execute(
            f"SELECT id FROM jobs WHERE id IN ({placeholders}) AND status='done'",
            tuple(ids),
        ) as cur:
            return {row[0] async for row in cur}

    async def dependencies_satisfied(self, tx: Transaction, job_id: str) -> bool:
        """True when EVERY ``depends_on`` job of ``job_id`` is status='done'.

        A missing job, a non-JSON/empty value, or any non-array JSON counts as
        satisfied (only a real, non-empty list of ids can block). The read is
        plain SQL (no dialect-specific JSON functions) so sqlite, Oracle and
        Db2 all evaluate it identically.
        """
        db = tx
        async with db.execute("SELECT depends_on FROM jobs WHERE id=?", (job_id,)) as cur:
            row = await cur.fetchone()
        return await self._deps_all_done(db, row[0] if row else None)

    @staticmethod
    async def _deps_all_done(db: Any, depends_on: Any) -> bool:
        # Fail closed: unreadable or non-array depends_on must never let a
        # job skip its prerequisites. Absent / JSON null / [] means no deps.
        try:
            deps = json.loads(depends_on) if depends_on else []
        except (TypeError, ValueError):
            return False
        if deps is None:
            return True
        if not isinstance(deps, list):
            return False
        if not deps:
            return True
        ids = list(dict.fromkeys(str(d) for d in deps if d is not None))
        if not ids:
            return True
        placeholders = ",".join("?" * len(ids))
        async with db.execute(
            f"SELECT COUNT(*) FROM jobs WHERE id IN ({placeholders}) AND status='done'",
            tuple(ids),
        ) as cur:
            done = (await cur.fetchone())[0]
        return int(done or 0) >= len(ids)

    async def release_dependents(self, tx: Transaction, *, dep_id: str, dep_status: str) -> list[dict[str, Any]]:
        """Settle queued/offered jobs whose ``depends_on`` names a finished ``dep_id``.

        Incident 2026-10-27: dependents of a dead/purged dep sat ``queued``
        forever. The first fix STRIPPED the dead id so the dependent became
        claimable, which ran work on a base that never existed (2026-11-07, lane
        B: a share-card job ran after its badge job failed without pushing its
        head branch). A dependency that did not finish cannot satisfy anyone, so
        the dependent now fails closed (operator brief 2026-11-07):

        * ``dep_status`` in :data:`RELEASE_DEP_STATUSES` (failed /
          failed_completion / dead-letter / cancelled) or
          :data:`RELEASE_DEP_PURGED` (row gone, status unknown): every
          queued/offered dependent is CANCELLED with ``result.reason =
          "dependency_failed"`` and ``result.dependency_failed = {dependency_id,
          dependency_status}``; its ``depends_on`` is kept as provenance. The
          cancel cascades to that dependent's own dependents.
        * ``cancelled`` with a replacement (a ``SUPERSEDE_KEYS`` result key
          naming an existing row): the edge is re-pointed to the replacement and
          the dependent keeps waiting.
        * ``done`` (only reached from the purge paths, which pass the status
          the row had before its DELETE): the edge is dropped, so the dependent
          is claimable (a gone row can never read as done to the claim gate).

        A dependent that is already claimed/running is NEVER touched. Runs in the
        CALLER's transaction, in the same transaction as the status write or the
        DELETE. Database errors propagate so the caller can roll back. A lost
        status compare-and-set is skipped (the dependent entered flight).

        Returns one record per settled dependent:
        ``{"dependent_id", "failed_dep_id", "dep_status", "remaining", "action"}``
        plus ``"reason"`` for cancels and ``"replacement_id"`` for re-points;
        ``remaining`` is the dependent's ``depends_on`` afterwards.
        """
        return await self._settle_dependents(tx, dep_id=dep_id, dep_status=dep_status, visited=set())

    async def _settle_dependents(
        self, tx: Transaction, *, dep_id: str, dep_status: str, visited: set[str]
    ) -> list[dict[str, Any]]:
        """One level of :meth:`release_dependents`; recurses for cancel cascades."""
        db = tx
        visited.add(str(dep_id))
        replacement: str | None = None
        if dep_status == "cancelled":
            async with db.execute("SELECT status, result FROM jobs WHERE id=?", (dep_id,)) as cur:
                dep_row = await cur.fetchone()
            if dep_row and dep_row[0] == "cancelled":
                dep_result = dep_row[1]
                if isinstance(dep_result, str):
                    try:
                        dep_result = json.loads(dep_result)
                    except (TypeError, ValueError):
                        dep_result = None
                if isinstance(dep_result, dict):
                    for key in SUPERSEDE_KEYS:
                        cand = str(dep_result.get(key) or "").strip()
                        if cand and cand != dep_id:
                            async with db.execute("SELECT 1 FROM jobs WHERE id=?", (cand,)) as cur:
                                if await cur.fetchone() is not None:
                                    replacement = cand
                                    break
        async with db.execute(
            "SELECT id, status, depends_on, result FROM jobs WHERE status IN ('queued','offered')",
        ) as cur:
            rows = [tuple(r) async for r in cur]
        settled: list[dict[str, Any]] = []
        cascade: list[str] = []
        now = time.time()
        for job_id, status, depends_on, result in rows:
            if not depends_on:
                continue
            try:
                deps = json.loads(depends_on)
            except (TypeError, ValueError):
                continue
            if not isinstance(deps, list) or dep_id not in deps:
                continue
            record: dict[str, Any] = {"dependent_id": job_id, "failed_dep_id": dep_id, "dep_status": dep_status}
            if dep_status == "done":
                remaining = [d for d in deps if d != dep_id]
                sets: dict[str, Any] = {
                    "depends_on": json.dumps(remaining, separators=(",", ":")) if remaining else None,
                    "last_update_at": now,
                }
                record.update(remaining=remaining, action=DEP_ACTION_RELEASED)
            elif replacement is not None:
                remaining = list(dict.fromkeys(replacement if d == dep_id else d for d in deps))
                sets = {"depends_on": json.dumps(remaining, separators=(",", ":")), "last_update_at": now}
                record.update(remaining=remaining, action=DEP_ACTION_REPOINTED, replacement_id=replacement)
            else:
                prior = result
                if isinstance(prior, str):
                    try:
                        prior = json.loads(prior)
                    except (TypeError, ValueError):
                        prior = {"raw": prior}
                merged = dict(prior) if isinstance(prior, dict) else {}
                merged["reason"] = DEPENDENCY_FAILED_REASON
                merged["failure_reason"] = DEPENDENCY_FAILED_REASON
                merged["dependency_failed"] = {"dependency_id": dep_id, "dependency_status": dep_status}
                sets = {
                    "status": "cancelled",
                    "result": json.dumps(merged, separators=(",", ":"), default=str),
                    "ended_at": now,
                    "last_update_at": now,
                }
                remaining = list(deps)
                record.update(remaining=remaining, action=DEP_ACTION_CANCELLED, reason=DEPENDENCY_FAILED_REASON)
            rc = await self.patch_job_status(db, job_id, sets=sets, expected_status=status)
            if rc < 1:
                # Lost the compare-and-set: the dependent left queued/offered
                # (claimed) between the scan and the update. Its work is in
                # flight, so leaving it alone is correct.
                continue
            if record["action"] == DEP_ACTION_CANCELLED:
                await self.insert_job_audit(
                    db,
                    job_id=job_id,
                    ts=now,
                    actor_urn="urn:hive:bus:dependency-gate",
                    old_status=status,
                    new_status="cancelled",
                    old_claimed_by=None,
                    new_claimed_by=None,
                    patch_json=json.dumps(
                        {"reason": DEPENDENCY_FAILED_REASON, "dependency_id": dep_id, "dependency_status": dep_status},
                        separators=(",", ":"),
                    ),
                )
                cascade.append(job_id)
            settled.append(record)
        for child in cascade:
            if child in visited:
                continue
            settled.extend(await self._settle_dependents(db, dep_id=child, dep_status="cancelled", visited=visited))
        return settled

    async def drop_missing_dependencies(self, tx: Transaction, *, job_id: str) -> list[dict[str, Any]]:
        """Claim-time defensive drop of ``depends_on`` ids whose rows are gone.

        A row can be deleted by an admin purge that predates this fix, so a
        dependent's ``depends_on`` can reference an id that no longer exists.
        Such an id can never reach ``done``, and the fail-closed gate would
        block the job forever (the 2026-10-27 incident's escape was an admin
        purge).

        Called from the claim paths (``claim_job`` / ``claim_next_job``)
        in-transaction, before the gate re-check: ids with no jobs row are
        removed from ``depends_on`` (a log line per drop, at the call site), and
        the job is claimable if that empties the list. Ids that still exist are
        never touched — a real, not-yet-done dep still blocks (the gate below
        keeps deciding that). A NULL/empty or malformed ``depends_on`` is
        left to the gate exactly as before: malformed fails closed, absent is
        satisfied. Returns one record per dropped id:
        ``{"dependent_id", "failed_dep_id", "dep_status", "remaining"}`` (same
        shape as :meth:`release_dependents`) — empty list when nothing to drop.

        RACE GUARD: the update is a compare-and-set on the row's status as
        read in this same transaction — only ``queued``/``offered`` rows are
        ever rewritten. If the row changed status between the read and the
        write, the CAS loses (rowcount 0), the drop is SKIPPED (warning log),
        and the claim proceeds unchanged: the gate below re-reads the row and
        makes the claim decision, so a lost drop can never corrupt a claimed
        or in-flight row's ``depends_on``.
        """
        db = tx
        async with db.execute("SELECT status, depends_on FROM jobs WHERE id=?", (job_id,)) as cur:
            row = await cur.fetchone()
        if not row:
            return []
        status, depends_on = row[0], row[1]
        if status not in ("queued", "offered"):
            # Not claimable in the first place — nothing to defensively drop
            # for a claim, and the claim CAS below refuses it anyway.
            return []
        if not depends_on:
            return []
        try:
            deps = json.loads(depends_on)
        except (TypeError, ValueError):
            return []
        if not isinstance(deps, list):
            return []
        ids = [str(d) for d in deps if d is not None and str(d).strip()]
        if not ids:
            return []
        # Comma-separated placeholders, one per id: "?,?,?" for three ids.
        placeholders = ",".join("?" for _ in ids)
        try:
            # The savepoint keeps a Postgres transaction usable when the scan fails (M3).
            async with self.savepoint(db):
                async with db.execute(f"SELECT id FROM jobs WHERE id IN ({placeholders})", tuple(ids)) as cur:
                    existing = {r[0] async for r in cur}
        except Exception as exc:  # noqa: BLE001 - fall back to fail-closed (no drop)
            log.warning("dependency drop for %s skipped: existence scan failed: %s", job_id, exc)
            return []
        dropped = [i for i in ids if i not in existing]
        if not dropped:
            return []
        dropped_set = set(dropped)
        remaining = [d for d in deps if d is None or str(d) not in dropped_set]
        try:
            async with self.savepoint(db):
                rc = await self.patch_job_status(
                    db,
                    job_id,
                    sets={
                        # NULL (not '[]') is the canonical no-dependencies
                        # representation; the gate below re-reads the column.
                        "depends_on": json.dumps(remaining, separators=(",", ":")) if remaining else None,
                        "last_update_at": time.time(),
                    },
                    expected_status=status,
                )
        except Exception as exc:  # noqa: BLE001 - fail closed: the gate still blocks
            log.warning("dependency drop for %s skipped: %s", job_id, exc)
            return []
        if rc < 1:
            # Lost the compare-and-set: the row left queued/offered between the
            # read and the write. Skip the drop (log it) and let the claim
            # CAS / gate decide on the row as it now stands.
            log.warning("dependency drop for %s skipped: status changed during drop", job_id)
            return []
        return [
            {
                "dependent_id": job_id,
                "failed_dep_id": dep,
                "dep_status": RELEASE_DEP_PURGED,
                "remaining": remaining,
            }
            for dep in dropped
        ]

    async def _require_dependencies_done(self, db: Any, job_id: str) -> None:
        """Raise ``DependencyNotReady`` unless the job's DAG prerequisites are done."""
        async with db.execute("SELECT depends_on FROM jobs WHERE id=?", (job_id,)) as cur:
            row = await cur.fetchone()
        if not await self._deps_all_done(db, row[0] if row else None):
            raise DependencyNotReady(job_id)

    async def plan_lane_lock(self, tx):
        # A write, even of the same value, serializes SQLite transactions.
        cursor = await tx.execute("UPDATE plan_lane_lease SET id=id WHERE id=1")
        if cursor.rowcount != 1:
            raise RuntimeError("missing plan lane mutex")

    async def plan_lane_read(self, tx):
        async with tx.execute("SELECT state_json FROM plan_lane_lease WHERE id=1") as cur:
            row = await cur.fetchone()
        return json.loads(row[0]) if row and row[0] else None

    async def plan_lane_save(self, tx, state):
        await tx.execute("UPDATE plan_lane_lease SET state_json=? WHERE id=1", (json.dumps(state),))

    async def plan_lane_agents(self, tx):
        columns = ("host", "kind", "runtime", "status", "last_heartbeat", "metadata")
        async with tx.execute("SELECT " + ",".join(columns) + " FROM agents") as cur:
            return [dict(zip(columns, row, strict=True)) for row in await cur.fetchall()]

    async def plan_lane_preference(self, tx, job_id):
        async with tx.execute("SELECT preferred_models FROM jobs WHERE id=?", (job_id,)) as cur:
            row = await cur.fetchone()
        return row[0] if row else None

    async def manifest_preferred_provider(self, tx, job_id):
        async with tx.execute("SELECT preferred_providers FROM jobs WHERE id=?", (job_id,)) as cur:
            row = await cur.fetchone()
        providers = json.loads(row[0]) if row and row[0] else []
        return next(iter(providers), None)

    async def lock_provider_slots(self, tx: Transaction) -> None:
        if not tx.in_transaction:
            await tx.execute("BEGIN IMMEDIATE")

    async def lock_gpu_pool(self, tx: Transaction) -> None:
        """Serialize the live pool's count and claim using SQLite's writer transaction."""
        if not tx.in_transaction:
            await tx.execute("BEGIN IMMEDIATE")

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
    ) -> int:
        """Atomic claim: queued -> claimed, or this agent's own offered -> claimed.

        The compare-and-set predicate is what makes it race-safe (rowcount 0 =
        lost the race / not claimable). No commit — the caller owns the tx.

        DAG GATE (fault 2026-10-17; hardened 2026-10-25): the SELECT in the
        caller and the UPDATE here are separate statements. The gate is
        evaluated INSIDE this transaction, immediately before the
        compare-and-set — so a job whose ``depends_on`` rows are not all
        ``done`` is never handed out, even if the caller's pre-read saw a
        different state. The 2026-10-25 hardening matters because the
        caller's pre-scan (``queued_candidates`` + the router's candidate
        filter) is advisory: it can miss a dependency row (or see a dep as
        done that is not yet), and a job whose deps finished AFTER the
        pre-scan is the legitimate case the gate exists to handle correctly
        either way. ``_deps_all_done`` fail-closes on malformed values (a
        corrupt ``depends_on`` string is NEVER handed out), and a missing dep
        row (deleted / unknown id) also blocks: a reference to a job that does
        not exist can never reach ``done``. A NULL/empty ``depends_on`` or
        ``[]`` counts as satisfied.

        Test seam: a mocked ``claim_job`` on the dequeue router must apply the
        SAME gate (``repo._require_dependencies_done``) or it would pin only
        the advisory pre-scan half of the chain — see ``_stub_claim`` in
        test_job_prefs_deps_20261017.
        """
        from hive.bus import plan_lane, provider_slots
        from hive.core.provider_slots import claim_provider

        prior_model = model
        allowed, model = await plan_lane.admit(self, tx, job_id, agent_urn, model, provider, now)
        if not allowed:
            return 0
        if model != prior_model:
            provider = plan_lane.plan_provider(model)
        slot_provider = claim_provider(model, provider)
        if slot_provider and _elastic_slots_on():
            async with tx.execute("SELECT kind FROM jobs WHERE id=?", (job_id,)) as _kcur:
                _krow = await _kcur.fetchone()
            if _verify_takes_no_provider_slot(_krow[0] if _krow else None):
                slot_provider = None
        if slot_provider and not await provider_slots.job_slot_available(self, tx, slot_provider, job_id):
            return 0
        db = tx
        for _dropped in await self.drop_missing_dependencies(db, job_id=job_id):
            log.info(
                "dependency release at claim time: %s dropped missing dependency %s (remaining=%s)",
                _dropped["dependent_id"],
                _dropped["failed_dep_id"],
                _dropped["remaining"],
            )
            # One release event per dropped id (incident 2026-10-27), in this
            # same claim transaction. Imported lazily: hive.bus.deps loads
            # hive.persistence.factory (which imports this module) at module
            # import, so a top-level import here would cycle.
            import hive.bus.deps as _deps_mod

            _module_emit = getattr(_deps_mod, "emit_event", None)
            await _module_emit(
                db,
                "job.dependency_released",
                {
                    "dependent_id": _dropped["dependent_id"],
                    "failed_dep_id": _dropped["failed_dep_id"],
                    "dep_status": _dropped["dep_status"],
                    "remaining": _dropped["remaining"],
                },
                commit=False,
            )
        await self._require_dependencies_done(db, job_id)
        statement = (
            "UPDATE jobs SET status='claimed', claimed_by=?, claimed_at=?, "
            "claimed_runtime=?, claimed_model=?, claimed_provider=?, claimed_cost_tier=?, "
            "claim_lease_expires_at=?, last_update_at=?, "
            "ended_at=NULL, result=NULL "
            "WHERE id=? AND (status='queued' OR (status='offered' AND claimed_by=?)) "
            "AND NOT EXISTS (SELECT 1 FROM agents a JOIN host_drains d ON d.host=LOWER(a.host) "
            "WHERE a.urn=? AND a.kind IN ('zeroclaw','codex'))"
        )
        args: list[Any] = [
            agent_urn,
            now,
            runtime,
            model,
            provider,
            cost_tier,
            lease_expires_at,
            now,
            job_id,
            agent_urn,
            agent_urn,
        ]
        if pool_cap is not None:
            # PRIORITY 0 (2026-11-08): the fleet-wide GPU pool slot cap is enforced in
            # the SAME statement as the claim. Two concurrent claims serialize on
            # the write and the second re-counts, so neither can exceed the cap.
            # The pool's model set is registry data (``pool_models``); without it
            # the claim's own model is the pool.
            models = [str(m or "").strip().lower() for m in (pool_models or ()) if str(m or "").strip()]
            if not models:
                models = [str(model or "").strip().lower()]
            placeholders = ",".join("?" for _ in models)
            # The row being claimed is excluded: offered -> claimed is a
            # transition of an already-reserved slot, never a new consumer.
            # An expired lease is not a slot in use: the same predicate as
            # ``pool_occupancy`` and the Postgres count (H4).
            statement += (
                f" AND (SELECT COUNT(*) FROM jobs WHERE {ACTIVE_LEASE_PREDICATE} "
                f"AND id != ? AND lower(claimed_model) IN ({placeholders}){_api_pin_exclusion_sql(pool_models=models)}) < ?"
            )
            args.append(now)
            args.append(job_id)
            args.extend(models)
            args.append(int(pool_cap))
        cur = await db.execute(statement, tuple(args))
        if cur.rowcount and slot_provider:
            await provider_slots.record_job_claim(tx, slot_provider, job_id, agent_urn, now, lease_expires_at)
        return cur.rowcount

    async def job_update_context(self, tx: Transaction, job_id: str) -> tuple[Any, ...] | None:
        """The PATCH pre-read: status/claim/retry/decline/kind/repo/result for one job."""
        db = tx
        async with db.execute(
            "SELECT status, claimed_by, claimed_provider, claimed_model, retry_count, "
            "max_retries, COALESCE(decline_count, 0), kind, repo, result, submitter_urn "
            "FROM jobs WHERE id=?",
            (job_id,),
        ) as cur:
            return await cur.fetchone()

    async def job_stats_context(self, tx: Transaction, job_id: str) -> tuple[Any, ...] | None:
        """The terminal-stats pre-read (worker_kind_stats + usage_ledger inputs)."""
        db = tx
        async with db.execute(
            "SELECT kind, description, max_cost_tier, required_capabilities, "
            "claimed_model, claimed_provider, claimed_by, result, started_at "
            "FROM jobs WHERE id=?",
            (job_id,),
        ) as cur:
            return await cur.fetchone()

    async def agent_spend_add(self, tx: Transaction, *, urn: str, delta: float) -> None:
        """Roll MTD spend onto the claiming agent (subscription-throttle input)."""
        db = tx
        await db.execute(
            "UPDATE agents SET plan_period_used_usd = COALESCE(plan_period_used_usd,0) + ? WHERE urn=?",
            (delta, urn),
        )

    async def usage_ledger_insert(self, tx: Transaction, **fields: Any) -> None:
        """Append one per-job cost-ledger row (ts = CURRENT_TIMESTAMP, portable across backends)."""
        db = tx
        await db.execute(
            "INSERT INTO usage_ledger (provider, model, task_kind, tokens_in, "
            "tokens_out, tokens_reasoning, est_cost_usd, latency_ms, outcome, "
            "caller_subsystem, tier, ts, session_id, request_count, "
            "subscription_amortized, path_kind) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, ?, ?, ?, ?)",
            (
                fields.get("provider"),
                fields.get("model"),
                fields.get("task_kind"),
                fields.get("tokens_in", 0),
                fields.get("tokens_out", 0),
                fields.get("tokens_reasoning", 0),
                fields.get("est_cost_usd", 0),
                fields.get("latency_ms", 0),
                fields.get("outcome", "err"),
                fields.get("caller_subsystem", "hive"),
                (fields.get("tier") or "A").upper(),
                fields.get("session_id"),
                fields.get("request_count", 1),
                fields.get("subscription_amortized", 0),
                fields.get("path_kind", "worker"),
            ),
        )

    async def insert_job_audit(self, tx: Transaction, **fields: Any) -> None:
        """Append one job_audit_log row (the PATCH audit trail)."""
        db = tx
        await db.execute(
            "INSERT INTO job_audit_log (job_id, ts, actor_urn, old_status, new_status, "
            "old_claimed_by, new_claimed_by, patch) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                fields["job_id"],
                fields["ts"],
                fields.get("actor_urn"),
                fields.get("old_status"),
                fields.get("new_status"),
                fields.get("old_claimed_by"),
                fields.get("new_claimed_by"),
                fields.get("patch_json"),
            ),
        )

    async def list_job_result_history(self, tx: Transaction, *, job_id: str, limit: int = 50) -> list[dict[str, Any]]:
        """The archived result payloads for one job, newest first (read-only)."""
        rows: list[dict[str, Any]] = []
        async with tx.execute(
            "SELECT id, job_id, attempt, prior_status, archived_at, actor_urn, reason, action, payload "
            "FROM job_result_history WHERE job_id=? ORDER BY archived_at DESC, attempt DESC LIMIT ?",
            (job_id, max(1, int(limit))),
        ) as cur:
            async for r in cur:
                payload = r[8]
                try:
                    payload = json.loads(payload) if payload else None
                except (TypeError, ValueError):
                    payload = r[8]
                rows.append(
                    {
                        "id": r[0],
                        "job_id": r[1],
                        "attempt": r[2],
                        "prior_status": r[3],
                        "archived_at": r[4],
                        "actor": r[5],
                        "reason": r[6],
                        "action": r[7],
                        "payload": payload,
                    }
                )
        return rows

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
        """Archive the job's result payload, then requeue the row. One transaction.

        FB51: the previous endpoint wrote ``result=NULL`` through
        ``patch_job_status``, which destroyed the ``hive_reviews`` evidence a
        reviewer had recorded. This operation is the single place that clears a
        result, so the evidence always lands in ``job_result_history`` first.

        Returns the requeued rowcount (0 = no such job, or the status changed
        under us). A result that carries nothing (None/blank/``{}``/``[]``) adds
        no history entry, and a lost compare-and-set removes the entry this call
        had just written, so a losing concurrent requeue leaves no duplicate.

        ``extra_sets`` (2026-11-05: the route change of a live requeue) are
        written by the SAME UPDATE, under the same compare-and-set on
        ``status``. They may not touch a column the requeue itself owns -- the
        reset always wins -- so a caller cannot move the row out of ``queued``
        or re-pin a claim.
        """
        db = tx
        async with db.execute("SELECT status, result, retry_count FROM jobs WHERE id=?", (job_id,)) as cur:
            row = await cur.fetchone()
        if not row:
            return 0
        prior_status = row[0]
        prior_result = row[1]
        prior_attempt = int(row[2] or 0)
        if expected_status is not None and prior_status != expected_status:
            return 0
        if expected_retry_count is not None and prior_attempt != expected_retry_count:
            return 0
        archive_id = None
        if prior_result is not None and str(prior_result).strip().lower() not in _EMPTY_RESULT_SPELLINGS:
            archive_id = uuid.uuid4().hex
            await db.execute(
                "INSERT INTO job_result_history "
                "(id, job_id, attempt, prior_status, archived_at, actor_urn, reason, action, payload) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    archive_id,
                    job_id,
                    prior_attempt + 1,
                    prior_status,
                    float(archived_at),
                    actor,
                    reason,
                    action,
                    prior_result if isinstance(prior_result, str) else json.dumps(prior_result, default=str),
                ),
            )
        changed = await self.patch_job_status(
            tx, job_id, sets=_requeue_sets(extra_sets), expected_status=prior_status,
            expected_retry_count=expected_retry_count,
        )
        if changed != 1 and archive_id is not None:
            # Lost the compare-and-set: the row is someone else's now, so this
            # call must not leave a history entry behind.
            await db.execute("DELETE FROM job_result_history WHERE id=?", (archive_id,))
        return changed

    async def job_claim_context(self, tx: Transaction, job_id: str) -> tuple[Any, ...] | None:
        """The by-id claim pre-read (status/kind/caps/kinds/hosts/tier/prefs/deps)."""
        db = tx
        async with db.execute(
            "SELECT status, kind, required_capabilities, eligible_kinds, "
            "eligible_hosts, max_cost_tier, preferred_providers, preferred_models, "
            "depends_on, retry_backoff_until, started_at "
            "FROM jobs WHERE id=?",
            (job_id,),
        ) as cur:
            return await cur.fetchone()

    async def job_retry_context(self, tx: Transaction, job_id: str) -> tuple[Any, ...] | None:
        """The auto-retry pre-read, row-locked per this backend's dialect."""
        db = tx
        async with db.execute(
            "SELECT status, kind, max_retries, retry_count, result FROM jobs WHERE id=?" + self._retry_lock_clause,
            (job_id,),
        ) as cur:
            return await cur.fetchone()

    async def job_release_context(self, tx: Transaction, job_id: str) -> tuple[Any, ...] | None:
        """The zcgate release pre-read (result/status)."""
        db = tx
        async with db.execute("SELECT result, status FROM jobs WHERE id=?", (job_id,)) as cur:
            return await cur.fetchone()

    async def active_orchestrator_urn(self, tx: Transaction) -> str | None:
        """Latest non-offline orchestrator URN (the release-job submitter)."""
        db = tx
        async with db.execute(
            "SELECT urn FROM agents WHERE runtime IN ('mnemos','human','claude-code','claude') "
            "AND status != 'offline' ORDER BY last_heartbeat DESC LIMIT 1"
        ) as cur:
            r = await cur.fetchone()
        return r[0] if r else None

    async def active_agent_models(self, tx: Transaction) -> list[dict[str, Any]]:
        """``[{"model", "provider"}]`` for every non-offline agent (narrow read)."""
        db = tx
        async with db.execute("SELECT model, provider FROM agents WHERE status != 'offline'") as cur:
            return [{"model": r[0], "provider": r[1]} for r in await cur.fetchall()]

    async def worker_stats_rows(
        self, tx: Transaction, *, kind: str | None, include_system: bool, top_n: int
    ) -> list[dict[str, Any]]:
        """Per-worker per-kind capability scores (GET /v1/stats/workers)."""
        db = tx
        sql = (
            "SELECT urn, kind, success_count, fail_count, cancelled_count, "
            "total_tokens_in, total_tokens_out, ROUND(total_cost_usd,4), "
            "ROUND(total_duration_sec/NULLIF(success_count+fail_count,0),1) AS avg_dur, "
            "datetime(last_run,'unixepoch') AS last_run, "
            "ROUND(100.0 * success_count / NULLIF(success_count+fail_count+cancelled_count,0), 1) AS success_pct "
            "FROM worker_kind_stats WHERE 1=1"
        )
        args: list[Any] = []
        if kind:
            sql += " AND kind=?"
            args.append(kind)
        if not include_system:
            sql += " AND urn NOT LIKE 'urn:agent:system:%'"
        sql += " ORDER BY success_count DESC, success_pct DESC LIMIT ?"
        args.append(top_n)
        rows: list[dict[str, Any]] = []
        async with db.execute(sql, args) as cur:
            async for r in cur:
                rows.append(
                    {
                        "urn": r[0],
                        "kind": r[1],
                        "success_count": r[2],
                        "fail_count": r[3],
                        "cancelled_count": r[4],
                        "total_tokens_in": r[5],
                        "total_tokens_out": r[6],
                        "total_cost_usd": r[7],
                        "avg_duration_sec": r[8],
                        "last_run": r[9],
                        "success_pct": r[10],
                    }
                )
        return rows

    async def cache_stats(self, tx: Transaction, *, top_n: int) -> dict[str, Any]:
        """Result-cache hit-rate + cost savings (GET /v1/stats/cache)."""
        db = tx
        async with db.execute("SELECT COUNT(*), SUM(hit_count), ROUND(SUM(cost_saved_usd),4) FROM hive_cache") as cur:
            r = await cur.fetchone()
        totals = {
            "cached_jobs": r[0] or 0,
            "total_hits": r[1] or 0,
            "total_cost_saved_usd": r[2] or 0,
        }
        async with db.execute("SELECT COUNT(*) FROM jobs WHERE result LIKE '%\"cache_hit\": true%'") as cur:
            r2 = await cur.fetchone()
        totals["jobs_short_circuited"] = r2[0] or 0
        entries = []
        async with db.execute(
            "SELECT cache_key, hit_count, cost_saved_usd, model, provider, "
            "datetime(cached_at,'unixepoch') AS cached_at, source_job_id "
            "FROM hive_cache ORDER BY hit_count DESC, cost_saved_usd DESC LIMIT ?",
            (top_n,),
        ) as cur:
            async for row in cur:
                entries.append(
                    {
                        "cache_key": row[0][:16],
                        "hit_count": row[1],
                        "cost_saved_usd": row[2],
                        "model": row[3],
                        "provider": row[4],
                        "cached_at": row[5],
                        "source_job_id": row[6],
                    }
                )
        return {"totals": totals, "top_entries": entries}

    async def cost_stats_rows(self, tx: Transaction, *, group_by: str, cutoff: float) -> list[dict[str, Any]]:
        """Aggregated cost stats (GET /v1/stats/costs).

        ``provider`` groups on the claim fact alone: ``claimed_provider``,
        falling back to the provider half of a ``<provider>/<model>``
        ``claimed_model`` when that half is a registry-known provider, else
        ``'unknown'``. Retired ``result.agent_alias`` patterns
        (siliconflow/groq/xai/codex) must never override it.
        ``ledger_cost_usd`` joins the NG2-HV-022 ``api_usage_day`` rollup for
        the same day window as the jobs query (``day >= UTC(cutoff)``);
        ``estimated_cost_usd`` stays the jobs-table list price.
        """
        db = tx
        if group_by == "day":
            sel = "DATE(ended_at, 'unixepoch')"
        elif group_by == "provider":
            # NG2-HV-025: no agent_alias CASE — the alias patterns map retired
            # aliases (siliconflow, groq, xai, codex) and miss every current
            # provider (muse/mimo/minimax-direct/arcee/eih/freebuff). The claim
            # fact wins; the group_by key is the raw claimed_provider with
            # NULL/empty normalised to 'unknown'. The registry model-key
            # fallback (provider half of a <provider>/<model> claimed_model)
            # is applied in Python below — INSTR/SUBSTR string-splitting in
            # the shared SQL would need a per-backend translator (postgres
            # has STRPOS, not INSTR) and this keeps every backend's GROUP BY
            # on plain columns.
            sel = "COALESCE(NULLIF(claimed_provider,''),'unknown')"
        elif group_by == "model":
            sel = "COALESCE(claimed_model,'unknown')"
        elif group_by == "runtime":
            sel = "COALESCE(claimed_runtime,'unknown')"
        elif group_by == "cost_tier":
            sel = "COALESCE(claimed_cost_tier,'unknown')"
        elif group_by == "claimed_by":
            sel = "COALESCE(claimed_by,'unknown')"
        else:  # kind
            sel = "kind"
        group_extra = ", claimed_model" if group_by == "provider" else ""
        sql = (
            f"SELECT {sel} AS bucket, "
            "COUNT(*) AS job_count, "
            "SUM(COALESCE(tokens_in,0)) AS tot_in, "
            "SUM(COALESCE(tokens_out,0)) AS tot_out, "
            "ROUND(SUM(COALESCE(estimated_cost_usd,0)),4) AS tot_cost_usd, "
            "ROUND(AVG(CASE WHEN ended_at IS NOT NULL THEN ended_at-started_at END),2) AS avg_dur_s "
            + (", claimed_model " if group_by == "provider" else "")
            + "FROM jobs WHERE ended_at IS NOT NULL AND ended_at >= ? "
            f"GROUP BY bucket{group_extra} "
            "ORDER BY tot_cost_usd DESC, job_count DESC"
        )
        rows: list[dict[str, Any]] = []
        async with db.execute(sql, (cutoff,)) as cur:
            async for r in cur:
                if group_by == "provider":
                    # bucket, counts, avg, then the raw claimed_model the
                    # registry fallback folds on below.
                    rows.append(
                        {
                            "bucket": r[0],
                            "job_count": r[1],
                            "tokens_in": r[2],
                            "tokens_out": r[3],
                            "estimated_cost_usd": r[4],
                            "avg_duration_sec": r[5],
                            "claimed_model": r[6],
                        }
                    )
                else:
                    rows.append(
                        {
                            "bucket": r[0],
                            "job_count": r[1],
                            "tokens_in": r[2],
                            "tokens_out": r[3],
                            "estimated_cost_usd": r[4],
                            "avg_duration_sec": r[5],
                        }
                    )
        if group_by == "provider":
            rows = _fold_provider_model_fallback(rows)
            # NG2-HV-022 ledger spend: per-provider cost_usd from api_usage_day
            # when the rollup table exists (it lands with NG2-HV-022; older
            # stores simply report 0.0). Scoped to the same day window as the
            # jobs aggregation (day >= UTC date of cutoff) so a since_hours
            # caller never sees lifetime spend beside windowed list price.
            # Best-effort through the savepoint guard: on strict backends
            # (postgres) a missing table aborts the transaction. Only a
            # missing-table error is swallowed (``no such table`` /
            # ``UndefinedTable``); anything else propagates so a broken
            # ledger never masquerades as 0.0 spend.
            import datetime as _dt

            window_day = _dt.datetime.fromtimestamp(cutoff, tz=_dt.UTC).strftime("%Y-%m-%d")
            try:
                async with self.savepoint(db):
                    async with db.execute(
                        "SELECT provider, SUM(cost_usd) FROM api_usage_day "
                        "WHERE day >= ? GROUP BY provider",
                        (window_day,),
                    ) as lcur:
                        ledger_rows = await lcur.fetchall()
            except Exception as exc:  # noqa: BLE001 - missing-table tolerated, see _is_missing_table_error
                if _is_missing_table_error(exc):
                    log.debug("cost_stats_rows: api_usage_day absent, ledger 0.0: %r", exc)
                    ledger_rows = []
                else:
                    raise
            ledger: dict[str, float] = {}
            for pr, co in ledger_rows or []:
                try:
                    key = str(pr or "unknown")
                    ledger[key] = ledger.get(key, 0.0) + float(co or 0)
                except (TypeError, ValueError):
                    continue
            for row in rows:
                row.pop("claimed_model", None)
                row["ledger_cost_usd"] = round(ledger.get(row["bucket"] or "unknown", 0.0), 4)
        return rows

    async def post_message(self, tx: Transaction, **fields: Any) -> None:
        db = tx
        await db.execute(
            "INSERT INTO messages (id, from_urn, to_urn, in_reply_to, topic, payload, ts) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                fields["id"],
                fields["from_urn"],
                fields.get("to_urn"),
                fields.get("in_reply_to"),
                fields["topic"],
                fields["payload_json"],
                fields["ts"],
            ),
        )
        await db.commit()

    async def list_messages(self, tx: Transaction, **filters: Any) -> list[dict[str, Any]]:
        """Backend-neutral message listing (GET /v1/messages)."""
        to_urn = filters.get("to_urn")
        topic = filters.get("topic")
        since = filters.get("since")
        limit = int(filters.get("limit") or 100)
        sql = "SELECT id, from_urn, to_urn, in_reply_to, topic, payload, ts FROM messages WHERE 1=1"
        args: list[Any] = []
        if to_urn:
            sql += " AND (to_urn=? OR to_urn IS NULL)"
            args.append(to_urn)
        if topic:
            sql += " AND topic LIKE ?"
            args.append(topic.replace("*", "%"))
        if since:
            sql += " AND ts >= ?"
            args.append(since)
        sql += " ORDER BY ts DESC LIMIT ?"
        args.append(limit)
        rows: list[dict[str, Any]] = []
        db = tx
        async with db.execute(sql, args) as cur:
            async for r in cur:
                rows.append(
                    {
                        "id": r[0],
                        "from": r[1],
                        "to": r[2],
                        "in_reply_to": r[3],
                        "topic": r[4],
                        "payload": json.loads(r[5]),
                        "ts": r[6],
                    }
                )
        return rows

    async def tail_events(
        self, tx: Transaction, *, since_id: int | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        sql = "SELECT id, ts, kind, payload, agent_urn FROM events"
        args: list[Any] = []
        if since_id is not None:
            sql += " WHERE id > ?"
            args.append(since_id)
        sql += " ORDER BY id ASC LIMIT ?"
        args.append(limit)
        rows: list[dict[str, Any]] = []
        db = tx
        async with db.execute(sql, args) as cur:
            async for r in cur:
                rows.append(
                    {
                        "id": r[0],
                        "ts": r[1],
                        "kind": r[2],
                        "payload": json.loads(r[3]),
                        "agent_urn": r[4],
                    }
                )
        return rows

    async def cache_lookup(self, tx: Transaction, *, cache_key: str, cutoff: float) -> dict[str, Any] | None:
        db = tx
        async with db.execute(
            "SELECT result_json, source_job_id, result_mnemos_id, hit_count, cost_saved_usd, model, provider, cached_at "
            "FROM hive_cache WHERE cache_key=? AND cached_at >= ?",
            (cache_key, cutoff),
        ) as cur:
            r = await cur.fetchone()
        if not r:
            return None
        return {
            "result": json.loads(r[0]) if r[0] else None,
            "source_job_id": r[1],
            "result_mnemos_id": r[2],
            "hit_count": r[3],
            "cost_saved_usd": r[4],
            "model": r[5],
            "provider": r[6],
            "cached_at": r[7],
        }

    async def cache_store(self, tx: Transaction, **fields: Any) -> None:
        db = tx
        await db.execute(
            "INSERT INTO hive_cache (cache_key, result_json, source_job_id, result_mnemos_id, hit_count, "
            "cost_saved_usd, model, provider, cached_at, last_hit_at) VALUES (?, ?, ?, ?, 0, 0, ?, ?, ?, NULL) "
            "ON CONFLICT(cache_key) DO UPDATE SET result_json=excluded.result_json, "
            "source_job_id=excluded.source_job_id, result_mnemos_id=excluded.result_mnemos_id, "
            "cached_at=excluded.cached_at, model=excluded.model, provider=excluded.provider",
            (
                fields["cache_key"],
                fields["result_json"],
                fields.get("source_job_id"),
                fields.get("result_mnemos_id"),
                fields.get("model"),
                fields.get("provider"),
                fields["cached_at"],
            ),
        )
        await db.commit()

    async def cache_record_hit(self, tx: Transaction, *, cache_key: str, cost_saved_usd: float, ts: float) -> None:
        db = tx
        await db.execute(
            "UPDATE hive_cache SET hit_count=hit_count+1, cost_saved_usd=COALESCE(cost_saved_usd,0)+?, "
            "last_hit_at=? WHERE cache_key=?",
            (cost_saved_usd, ts, cache_key),
        )
        await db.commit()

    async def upsert_worker_kind_stats(self, tx: Transaction, **fields: Any) -> None:
        col = fields["column"]
        if col not in {"success_count", "fail_count", "cancelled_count"}:
            raise ValueError(f"invalid worker stats column: {col!r}")
        db = tx
        await db.execute(
            f"INSERT INTO worker_kind_stats (urn, kind, {col}, total_tokens_in, total_tokens_out, "
            f"total_cost_usd, total_duration_sec, last_run) VALUES (?, ?, 1, ?, ?, ?, ?, ?) "
            f"ON CONFLICT(urn, kind) DO UPDATE SET {col}=worker_kind_stats.{col}+1, "
            f"total_tokens_in=worker_kind_stats.total_tokens_in+?, "
            f"total_tokens_out=worker_kind_stats.total_tokens_out+?, "
            f"total_cost_usd=worker_kind_stats.total_cost_usd+?, "
            f"total_duration_sec=worker_kind_stats.total_duration_sec+?, last_run=?",
            (
                fields["urn"],
                fields["kind"],
                fields.get("tokens_in", 0),
                fields.get("tokens_out", 0),
                fields.get("cost_usd", 0),
                fields.get("duration_sec", 0),
                fields["last_run"],
                fields.get("tokens_in", 0),
                fields.get("tokens_out", 0),
                fields.get("cost_usd", 0),
                fields.get("duration_sec", 0),
                fields["last_run"],
            ),
        )
        await db.commit()

    async def create_schedule(self, tx: Transaction, **fields: Any) -> None:
        db = tx
        await db.execute(
            "INSERT INTO scheduled_jobs (id, name, created_by_urn, interval_seconds, job_template, enabled, "
            "last_fired_at, next_fire_at, created_at) VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?)",
            (
                fields["id"],
                fields["name"],
                fields["created_by_urn"],
                fields["interval_seconds"],
                fields["job_template_json"],
                fields["enabled"],
                fields["next_fire_at"],
                fields["created_at"],
            ),
        )
        await db.commit()

    async def list_schedules(self, tx: Transaction) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        db = tx
        async with db.execute(
            "SELECT id, name, created_by_urn, interval_seconds, enabled, last_fired_at, next_fire_at, fire_count, created_at "
            "FROM scheduled_jobs ORDER BY next_fire_at ASC"
        ) as cur:
            async for r in cur:
                rows.append(
                    {
                        "id": r[0],
                        "name": r[1],
                        "created_by_urn": r[2],
                        "interval_seconds": r[3],
                        "enabled": bool(r[4]),
                        "last_fired_at": r[5],
                        "next_fire_at": r[6],
                        "fire_count": r[7],
                        "created_at": r[8],
                    }
                )
        return rows

    # ---- reaper: agent lifecycle maintenance ----
    async def select_stale_agent_urns(
        self, tx: Transaction, *, stale_cutoff: float, offline_cutoff: float
    ) -> list[str]:
        db = tx
        async with db.execute(
            "SELECT urn FROM agents "
            "WHERE status IN ('online','idle','error') "
            "AND last_heartbeat < ? AND last_heartbeat >= ?",
            (stale_cutoff, offline_cutoff),
        ) as cur:
            return [row[0] async for row in cur]

    async def mark_agents_stale(self, tx: Transaction, urns: list[str]) -> None:
        db = tx
        await db.executemany(
            "UPDATE agents SET status='stale' WHERE urn=? AND status != 'offline'",
            [(u,) for u in urns],
        )

    async def select_clock_skew_agent_urns(
        self, tx: Transaction, *, live_after: float, future_after: float
    ) -> list[str]:
        """Agents whose heartbeat is outside the server-clock live window.

        2026-11-09 phantom-agent order ("stale-by-server-clock sweep ... regardless
        of value"): a stamp older than ``live_after`` OR ahead of ``future_after``
        is not live, whatever the value says. The fixed-fixture 2027 clock that
        minted urn:agent:zeroclaw:contract:* rows would otherwise never age into
        any staleness cutoff (every existing reaper compares ``< cutoff``).
        Already-stale and offline rows are skipped: the sweep settles each row
        ONCE (a repeat would re-emit agent.stale on every reap interval)."""
        db = tx
        async with db.execute(
            "SELECT urn FROM agents "
            "WHERE status NOT IN ('offline','stale') AND (last_heartbeat < ? OR last_heartbeat > ?)",
            (live_after, future_after),
        ) as cur:
            return [row[0] async for row in cur]

    async def select_dead_agent_urns(self, tx: Transaction, *, offline_cutoff: float) -> list[str]:
        db = tx
        async with db.execute(
            "SELECT urn FROM agents WHERE status != 'offline' AND last_heartbeat < ?",
            (offline_cutoff,),
        ) as cur:
            return [row[0] async for row in cur]

    async def release_unstarted_jobs_for_agent(self, tx: Transaction, urn: str) -> list[str]:
        """Release only NOT-YET-STARTED work (offered/claimed) for a dead agent.

        A missed heartbeat is not proof of an abandoned job: reclaiming running
        work here would discard a live worker's result (PATCH 'done' is illegal
        out of 'queued'). In-flight reclaim is the orphan-claim path's job.
        Returns the released job ids (for event emission)."""
        db = tx
        async with db.execute(
            "SELECT id FROM jobs WHERE claimed_by=? AND status IN ('offered','claimed')",
            (urn,),
        ) as cur:
            ids = [row[0] async for row in cur]
        await db.execute(
            "UPDATE jobs SET status='queued', claimed_by=NULL, claimed_at=NULL, "
            "claimed_runtime=NULL, claimed_model=NULL, claimed_provider=NULL, "
            "claimed_cost_tier=NULL, claim_lease_expires_at=NULL, "
            "ended_at=NULL, result=NULL "
            "WHERE claimed_by=? AND status IN ('offered','claimed')",
            (urn,),
        )
        return ids

    async def mark_agent_offline(self, tx: Transaction, urn: str) -> None:
        db = tx
        await db.execute("UPDATE agents SET status='offline' WHERE urn=?", (urn,))

    async def purge_offline_agents(self, tx: Transaction, *, cutoff: float) -> int:
        """Set-based hard-delete of agents offline beyond the purge window.

        Re-checks every safety condition AT DELETE TIME (status, heartbeat age,
        no in-flight claim) so an agent that heartbeats or claims work between a
        select and delete cannot be removed. Returns rows deleted."""
        db = tx
        cur = await db.execute(
            "DELETE FROM agents WHERE status='offline' AND last_heartbeat < ? "
            # non-correlated NOT IN (was a correlated `agents.urn` subquery): the
            # sqlite->Oracle table-name rewrite only translates FROM/JOIN/ON
            # positions, so a table-qualified `agents.urn` survived untranslated
            # and ORA-00904'd, crashing the reaper every 30s. IS NOT NULL guards
            # NOT-IN null-poison.
            "AND (urn IS NULL OR urn NOT IN (SELECT claimed_by FROM jobs "
            "WHERE claimed_by IS NOT NULL AND status IN ('offered','claimed','running')))",
            (cutoff,),
        )
        return max(0, getattr(cur, "rowcount", 0) or 0)  # some drivers report -1

    # ---- reaper: job lifecycle maintenance ----
    async def select_orphan_claim_candidates(
        self, tx: Transaction, *, now: float, hard_cutoff: float, default_cutoff: float
    ) -> list[tuple]:
        """Offers and claims needing lease recovery (kind-specific TTL applied in Python).

        Staleness is measured against COALESCE(last_update_at, claimed_at) so a
        worker still PATCHing progress is never reclaimed. j.claimed_at IS NULL
        surfaces the corrupt/phantom claim whose all-NULL timestamps would
        otherwise make the staleness predicates UNKNOWN."""
        from hive.core.job_bounds import wall_limits

        db = tx
        async with db.execute(
            "SELECT j.id, j.kind, j.claimed_by, j.claimed_at, j.last_update_at, "
            "j.claim_lease_expires_at, j.status, a.last_heartbeat, a.metadata, a.kind, d.deadline "
            "FROM jobs j "
            "LEFT JOIN agents a ON a.urn = j.claimed_by "
            "LEFT JOIN host_drains d ON d.host=LOWER(a.host) AND a.kind IN ('zeroclaw','codex') "
            "WHERE j.status IN ('offered','claimed','running') "
            "AND ( a.status = 'offline' OR a.urn IS NULL OR "
            "      j.claimed_at IS NULL OR "
            "      j.claim_lease_expires_at <= ? OR "
            "      j.claimed_at < ? OR "
            "      COALESCE(j.last_update_at, j.claimed_at) < ? OR d.deadline <= ? )",
            (now, max(hard_cutoff, now - min(wall_limits().values())), default_cutoff, now),
        ) as cur:
            return [tuple(r) async for r in cur]

    async def requeue_orphan_job(self, tx: Transaction, candidate: tuple) -> int:
        db = tx
        job_id, _kind, claimant, claimed_at, updated_at, lease, status = candidate[:7]
        reason, guard, guard_args = None, "", ()
        if len(candidate) > 11:
            heartbeat, _, _, deadline, reason = candidate[7:]
            if reason == "host_maintenance_deadline":
                guard = (
                    " AND EXISTS (SELECT 1 FROM agents a JOIN host_drains d ON d.host=LOWER(a.host) "
                    "WHERE a.urn=? AND d.deadline=?)"
                )
                guard_args = (claimant, deadline)
            elif reason == "job_wall_time_ceiling":
                guard = " AND EXISTS (SELECT 1 FROM agents WHERE urn=? AND last_heartbeat=?)"
                guard_args = (claimant, heartbeat)
        cur = await db.execute(
            "UPDATE jobs SET status='queued', claimed_by=NULL, claimed_at=NULL, "
            "claimed_runtime=NULL, claimed_model=NULL, claimed_provider=NULL, "
            "claimed_cost_tier=NULL, claim_lease_expires_at=NULL, "
            "ended_at=NULL, result=? "
            "WHERE id=? AND status=? "
            "AND (claimed_by=? OR (claimed_by IS NULL AND ? IS NULL)) "
            "AND (claimed_at=? OR (claimed_at IS NULL AND ? IS NULL)) "
            "AND (last_update_at=? OR (last_update_at IS NULL AND ? IS NULL)) "
            "AND (claim_lease_expires_at=? OR (claim_lease_expires_at IS NULL AND ? IS NULL))" + guard,
            (json.dumps({"worker_error": reason}) if reason else None,
             job_id, status, claimant, claimant, claimed_at, claimed_at, updated_at, updated_at, lease, lease,
             *guard_args),
        )
        return cur.rowcount

    async def select_due_schedules(self, tx: Transaction, *, now: float) -> list[tuple]:
        db = tx
        async with db.execute(
            "SELECT id, name, created_by_urn, interval_seconds, job_template, fire_count "
            "FROM scheduled_jobs WHERE enabled=1 AND next_fire_at <= ?",
            (now,),
        ) as cur:
            return [tuple(r) async for r in cur]

    async def mark_schedule_fired(self, tx: Transaction, *, sched_id: str, now: float, next_at: float) -> None:
        db = tx
        await db.execute(
            "UPDATE scheduled_jobs SET last_fired_at=?, next_fire_at=?, fire_count=fire_count+1 WHERE id=?",
            (now, next_at, sched_id),
        )

    async def set_schedule_enabled(self, tx: Transaction, *, sched_id: str, enabled: bool) -> int:
        """Enable/disable one schedule (the reaper disables a schedule whose job keeps failing, M1)."""
        cur = await tx.execute("UPDATE scheduled_jobs SET enabled=? WHERE id=?", (1 if enabled else 0, sched_id))
        return cur.rowcount

    async def stale_cancel_candidates(self, tx: Transaction, *, cutoff: float) -> list[tuple]:
        async with tx.execute(
            "SELECT id, claimed_by, claim_lease_expires_at, last_update_at, started_at, result "
            "FROM jobs WHERE status='queued' AND started_at < ? ORDER BY started_at LIMIT 1000",
            (cutoff,),
        ) as cur:
            return [tuple(row) async for row in cur]

    async def cancel_stale_candidate(self, tx: Transaction, candidate: tuple, *, ended_at: float) -> int:
        job_id, claimant, lease, updated, started, result = candidate
        try:
            evidence = json.loads(result) if result else {}
        except (TypeError, ValueError):
            return 0
        if not isinstance(evidence, dict) or evidence.get("infrastructure_parked"):
            return 0
        # The reason in the row's own result (P1, 2026-11-09): a cancel with no
        # failure_reason reads as the "no_reason" failure class. A fresh dict:
        # the parsed copy is never mutated in place.
        evidence = {**evidence, "failure_reason": STALE_CANCEL_REASON}
        cur = await tx.execute(
            "UPDATE jobs SET status='cancelled', ended_at=?, result=? WHERE id=? AND status='queued' "
            "AND started_at=? AND (claimed_by=? OR (claimed_by IS NULL AND ? IS NULL)) "
            "AND (claim_lease_expires_at=? OR (claim_lease_expires_at IS NULL AND ? IS NULL)) "
            "AND (last_update_at=? OR (last_update_at IS NULL AND ? IS NULL))",
            (ended_at, json.dumps(evidence), job_id, started, claimant, claimant, lease, lease, updated, updated),
        )
        return cur.rowcount

    async def select_stale_queued_job_ids(self, tx: Transaction, *, cutoff: float) -> list[str]:
        db = tx
        async with db.execute(
            "SELECT id FROM jobs WHERE status='queued' AND started_at < ?",
            (cutoff,),
        ) as cur:
            return [r[0] async for r in cur]

    async def cancel_jobs(self, tx: Transaction, ids: list[str], *, ended_at: float) -> None:
        db = tx
        # Read-modify-write so each cancelled row keeps its result and gains the
        # reason (P1, 2026-11-09): a cancel with no failure_reason reads as the
        # "no_reason" failure class. Backend-neutral: no JSON SQL functions and
        # the CAS is on last_update_at (a scalar -- result is a LOB on oracle/
        # db2 and cannot be compared in SQL). Every result writer stamps
        # last_update_at (the PATCH handler does), so a row that moved since the
        # read is NOT cancelled and NOT clobbered: it is logged and left for the
        # next sweep pass. A result that does not parse to a JSON object is left
        # alone for the same reason -- never overwritten (the same rule
        # ``cancel_stale_candidate`` follows).
        for job_id in ids:
            raw = None
            touched: float | None = None
            async with db.execute("SELECT result, last_update_at FROM jobs WHERE id=?", (job_id,)) as cur:
                found = await cur.fetchone()
                if found is not None:
                    raw, touched = found[0], found[1]
            result: dict[str, Any] = {}
            if raw:
                try:
                    parsed = json.loads(raw)
                except (TypeError, ValueError):
                    log.warning("cancel_jobs: %s has an unparseable result; left untouched for the next pass", job_id)
                    continue
                if not isinstance(parsed, dict):
                    log.warning("cancel_jobs: %s result is not a JSON object; left untouched for the next pass", job_id)
                    continue
                result = parsed
            result["failure_reason"] = STALE_CANCEL_REASON
            cur = await db.execute(
                "UPDATE jobs SET status='cancelled', ended_at=?, result=? WHERE id=? "
                "AND (last_update_at=? OR (last_update_at IS NULL AND ? IS NULL))",
                (ended_at, json.dumps(result), job_id, touched, touched),
            )
            if cur.rowcount != 1:
                log.warning("cancel_jobs: %s moved since the read; left for the next sweep pass", job_id)

    async def purge_events_before(self, tx: Transaction, *, cutoff: float) -> None:
        db = tx
        await db.execute("DELETE FROM events WHERE ts < ?", (cutoff,))

    async def purge_messages_before(self, tx: Transaction, *, cutoff: float) -> int:
        """Hard-delete bus messages older than cutoff. Returns rows deleted."""
        db = tx
        cur = await db.execute("DELETE FROM messages WHERE ts < ?", (cutoff,))
        return max(0, getattr(cur, "rowcount", 0) or 0)

    async def purge_expired_cache(self, tx: Transaction, *, cutoff: float) -> int:
        """Hard-delete hive_cache rows older than cutoff. Returns rows deleted."""
        db = tx
        cur = await db.execute("DELETE FROM hive_cache WHERE cached_at < ?", (cutoff,))
        return max(0, getattr(cur, "rowcount", 0) or 0)

    async def select_sweepable_test_job_ids(
        self, tx: Transaction, *, statuses: list[str], patterns: tuple[str, ...], cutoff: float
    ) -> list[str]:
        """Terminal jobs matching a test/e2e description pattern older than cutoff."""
        db = tx
        status_ph = ",".join("?" for _ in statuses)
        like_ph = " OR ".join("LOWER(description) LIKE ?" for _ in patterns)
        params: list = list(statuses)
        params += [f"%{p.lower()}%" for p in patterns]
        params.append(cutoff)
        async with db.execute(
            f"SELECT id FROM jobs WHERE status IN ({status_ph}) "
            f"AND description IS NOT NULL AND ({like_ph}) "
            f"AND COALESCE(ended_at, started_at) < ?",
            tuple(params),
        ) as cur:
            return [r[0] async for r in cur]

    async def select_sweepable_terminal_job_ids(
        self, tx: Transaction, *, statuses: list[str], cutoff: float
    ) -> list[str]:
        """Any terminal job older than the retention window (age = COALESCE(ended_at, started_at))."""
        db = tx
        status_ph = ",".join("?" for _ in statuses)
        params: list = list(statuses)
        params.append(cutoff)
        async with db.execute(
            f"SELECT id FROM jobs WHERE status IN ({status_ph}) AND COALESCE(ended_at, started_at) < ?",
            tuple(params),
        ) as cur:
            return [r[0] async for r in cur]

    # ---- capacity ledger (Phase 5) ----
    async def capacity_state_load(self, tx: Transaction) -> list[tuple[Any, ...]]:
        """Every persisted per-service counter row (service, in_flight, tokens_used,
        spent_usd, limited_until, window_start, updated_at)."""
        db = tx
        async with db.execute(
            "SELECT service, in_flight, tokens_used, spent_usd, limited_until, window_start, updated_at "
            "FROM capacity_ledger"
        ) as cur:
            return [tuple(r) async for r in cur]

    async def capacity_state_save(self, tx: Transaction, **fields: Any) -> None:
        """Idempotent keyed SET-upsert of one service's counters.

        SET semantics (not increments) so re-saving the same state is a no-op —
        a restart or a replay converges instead of double-counting. Written as
        SELECT + INSERT/UPDATE (backend-neutral; the Oracle adapter translates)."""
        db = tx
        service = fields["service"]
        vals = (
            int(fields.get("in_flight", 0)),
            int(fields.get("tokens_used", 0)),
            float(fields.get("spent_usd", 0.0)),
            float(fields.get("limited_until", 0.0)),
            float(fields.get("window_start", 0.0)),
            float(fields.get("updated_at", 0.0)),
        )
        async with db.execute("SELECT 1 FROM capacity_ledger WHERE service=?", (service,)) as cur:
            exists = await cur.fetchone()
        if exists:
            await db.execute(
                "UPDATE capacity_ledger SET in_flight=?, tokens_used=?, spent_usd=?, limited_until=?, "
                "window_start=?, updated_at=? WHERE service=?",
                (*vals, service),
            )
        else:
            await db.execute(
                "INSERT INTO capacity_ledger (in_flight, tokens_used, spent_usd, limited_until, window_start, "
                "updated_at, service) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (*vals, service),
            )

    async def capacity_fold_usage(
        self, tx: Transaction, *, dedup_key: str, service: str, tokens: int, cost_usd: float, now: float
    ) -> bool:
        """Fold one usage report into a service's window counters — idempotently.

        The ``dedup_key`` (e.g. a job id + attempt) is the idempotency key: if it
        was already folded, this is a no-op and returns False. Returns True when
        the fold applied. The increments are guarded by the key, so replaying the
        same report never double-counts."""
        db = tx
        async with db.execute("SELECT 1 FROM capacity_usage WHERE dedup_key=?", (dedup_key,)) as cur:
            if await cur.fetchone():
                return False  # already folded — idempotent
        await db.execute(
            "INSERT INTO capacity_usage (dedup_key, service, tokens, cost_usd, ts) VALUES (?, ?, ?, ?, ?)",
            (dedup_key, service, int(tokens), float(cost_usd), float(now)),
        )
        async with db.execute("SELECT 1 FROM capacity_ledger WHERE service=?", (service,)) as cur:
            exists = await cur.fetchone()
        if exists:
            await db.execute(
                "UPDATE capacity_ledger SET tokens_used=COALESCE(tokens_used,0)+?, "
                "spent_usd=COALESCE(spent_usd,0)+?, updated_at=? WHERE service=?",
                (int(tokens), float(cost_usd), float(now), service),
            )
        else:
            await db.execute(
                "INSERT INTO capacity_ledger (tokens_used, spent_usd, updated_at, service) VALUES (?, ?, ?, ?)",
                (int(tokens), float(cost_usd), float(now), service),
            )
        return True
