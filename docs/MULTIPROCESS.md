# Running the bus as N processes

Operator order, 2026-11-08: *"we need to multithread the bus"*. Python threads
do not help — the GIL caps one uvicorn process near one core (PYTHIA has 12) and
it runs ~70 % GIL-busy. The lever is **multiple processes behind a path-routing
front**. This document is the inventory of what breaks, the fixes, and the
deployment shape. **Default is unchanged: one process.** Nothing here is active
unless `HIVE_BUS_WORKERS` is set above 1.

- Code: [`hive/bus/multiproc.py`](../hive/bus/multiproc.py) (flag + policy),
  [`hive/bus/event_relay.py`](../hive/bus/event_relay.py) (cross-process SSE),
  [`hive/bus/routers/events.py`](../hive/bus/routers/events.py) (per-process cap),
  [`hive/persistence/sqlite.py`](../hive/persistence/sqlite.py)
  (`claim_candidate_list`).
- Deploy: [`deploy/systemd/graeae-hive@.service`](../deploy/systemd/graeae-hive@.service),
  [`deploy/haproxy/graeae-hive.cfg`](../deploy/haproxy/graeae-hive.cfg),
  [`deploy/multiprocess.env.example`](../deploy/multiprocess.env.example).
- Runbook: [`docs/MULTIPROCESS_RUNBOOK.md`](MULTIPROCESS_RUNBOOK.md).
- Smoke: [`scripts/multiprocess_smoke.py`](../scripts/multiprocess_smoke.py).

## The one rule

**Any decision that must hold across processes is made by the database, not by
a lock in a process.** An `asyncio.Lock` is invisible to the process next door.
The claim path already satisfies this: `claim_job` is a single
`UPDATE … WHERE status='queued' AND …` whose rowcount decides the winner, so
under any number of processes exactly one claimer gets the row. Everything below
is state that was *fine* to keep in memory because there was one process, and
what keeps it correct with N.

## Inventory: in-process state under `hive/bus/` and `hive/cp/`

| State | Where | Breaks with N procs? | Fix |
|---|---|---|---|
| Job claim / lease decision | `hive/bus/routers/jobs.py` `claim_job`; repo `claim_candidate_*` | **No, already safe** — one `UPDATE … WHERE status='queued'` + rowcount. The scan is advisory. | None needed for correctness. For *contention*, `claim_candidate_list` returns `(offers, queued)` and `multiproc.claim_candidate_order` rotates the queued tail per claim draw so N claimers don't all lose on the same head row. `offers` never rotate. |
| Claim scan ordering | `hive/persistence/sqlite.py` `queued_candidates` | No (advisory) | `claim_candidate_list` (new, sqlite) returns `(offers, queued)` so the router can rotate only the queued tail. Used only when `is_multiprocess()`; the base class leaves `supports_claim_candidate_list=False`. Single process keeps `queued_candidates` unchanged. |
| `CLAIM_SCAN_WINDOW` candidate list crossing a process boundary | `hive/bus/deps.py` constant | No — read-only constant | None. |
| **SSE subscriber dict** `EVENT_QUEUE` | `hive/bus/deps.py`, built/read in `routers/events.py` | **YES.** An event published by process A reached only A's dict; a subscriber on B never saw it. | `hive/bus/event_relay.py` tails the durable `events` table by `id` (one indexed range read every `HIVE_BUS_EVENT_RELAY_INTERVAL`, default 0.25 s) and fans out to this process's local queues. The SSE wire frames are untouched by the split (they still carry `id` for resume). Inert unless `HIVE_BUS_WORKERS>1`. |
| **SSE subscriber cap** `MAX_EVENT_SUBSCRIBERS` | `hive/bus/deps.py` (`AGENT_BUS_MAX_EVENT_SUBSCRIBERS`, default 100) | **YES.** The dict is per-process, so N processes each admitted 100 → a silent N× fleet cap. | `LOCAL_MAX_EVENT_SUBSCRIBERS = ceil(MAX/N)` — each process admits its share so the summed cap stays the configured fleet number. The 503 body still reports the fleet `MAX` (plus this process's share when they differ). |
| `qwen pool` accounting `sched.qwen_*` / lease counts | `hive/scheduler.py`, read on the claim path | **No for the binding decision** — the lease occupancy is read from the DB inside the claim transaction, so a second process sees the same rows. | None. The in-memory helper counts are advisory hints only and never authorize a claim. |
| Review/verify caps | claim path in `hive/bus/routers/jobs.py` | No — enforced via the same transactional occupancy read as qwen leases | None. |
| Reaper loop (`reaper_task`) | `hive/bus/app.py` lifespan | **YES.** N reapers fire every scheduled job N times and race the same sweep rows. | Only the **primary** runs it: `multiproc.runs_reaper()` is `False` for read workers. Single process: always `True` (unchanged). `/health` treats "no reaper" as healthy *only* in multiprocess read workers, and now reports `role`. |
| Module-level caches: `work_items`, `cp_overview`, `cp_lifecycle`, `cp_hosts`, `system` | `hive/bus/`, `hive/cp/` | **Benign only if stale-up-to-TTL is acceptable** — each process has its own copy, so a write on the primary is not visible to a read worker until its entry expires. | Keep per-process; bounded staleness is the contract. `multiproc.cache_ttl()` narrows the effective TTL in multiprocess mode so the window does not multiply by the number of processes. Read workers exist to serve reads; they never own a write. |
| Loop singletons (`asyncio` loop, module globals bound at import) | process-wide | No — each process has its own loop by design | None. |
| Process-local counters (`note_claim`, `recent_claims`) | `hive/bus/multiproc.py` | **YES if used for a decision.** They are per-process and would silently disagree. | They are **diagnostics only** — never read to authorize a claim or a cap. Documented here so nobody promotes them to a control decision. |
| Newest hold per worker host (`record`/`recent`) | `hive/bus/claim_hold.py` (`_RECENT`, 10 min TTL) | **YES.** Holds are recorded only where claims run (the primary); `recent()` reads this process's dict, so a read worker always reports `claims_held: {}`. | Route, not state: `GET /v1/cp/gpu-pool` is pinned to the **primary** in `deploy/haproxy/graeae-hive.cfg` (`gpu_pool_path` exclusion), so the diagnostic reads the process that records it. |
| `_HIVE_REPO` / `hive_repo()` singleton | `hive/bus/deps.py` | No — each process resolves its own repo handle | None. |
| `emit_event` function object captured by domain modules | `hive/bus/domain/review_dispatch.py` etc. | No — same code path per process; relay carries it across | None. |
| `loop_lock(name)` helper | `hive/bus/multiproc.py` | **YES if used to guard a claim/cap.** An asyncio lock is per-event-loop. | Present only for genuinely process-local serialisation (e.g. flushing a local cache); it is **not** a cross-process mutex and must not be used as one. |

## What "safe to be stale" means for caches

A read worker's `/v1/jobs`, `/v1/cp/*`, `/v1/stats/*` responses may lag a write
on the primary by up to the cache TTL. That is the whole point of routing reads
away: they are read-mostly and eventually consistent. Anything the operator needs
to see *immediately after writing* (the job they just POSTed) is served by the
**primary**, because every POST/PATCH goes there.

## Claim correctness (the "exactly once" proof)

`claim_job` performs one statement:

```sql
UPDATE jobs SET status='claimed', claimed_by=?, … 
 WHERE id=? AND status='queued' AND … (deps, caps, lease, qwen occupancy) …
```

`cursor.rowcount == 1` → this process won; `== 0` → someone else did (or the row
no longer qualifies) and the loop moves to the next candidate. Two processes
cannot both see rowcount 1: SQLite serialises the write in WAL mode (and the
Oracle path uses `FOR UPDATE SKIP LOCKED`). The advisory candidate scan and the
per-process rotation change *which* row a claimer tries first, never *who wins*.
The 50-concurrent-claimer smoke test exercises exactly this.

## Cross-process events

```
process A: emit_event() ──INSERT──▶ events table (id, type, payload, ts)
                                          │
     every 0.25 s, each process: SELECT … WHERE id > cursor ORDER BY id LIMIT 500
                                          ▼
                          EVENT_QUEUE[id] → SSE frames (unchanged)
```

`event_relay.prime()` reads the head at startup so a freshly started worker does
not replay history; `note_inline` advances the cursor past an event this process
already fanned out locally so it is not delivered twice. The wire contract —
`id: <event id>\ndata: <json>\n\n` with the same ping interval — is unchanged
by the split: a frame carries the event's row id whether it was fanned out
inline or handed over by the relay, so a client can resume from either (see the
row above on `EVENT_QUEUE`).

## Why the default is byte-identical

- `HIVE_BUS_WORKERS` unset/`1` → `is_multiprocess()` is `False`.
- Reaper always runs (`runs_reaper()` → `True`).
- The claim path takes the **legacy single-query scan** (`queued_candidates`)
  unchanged. The split `claim_candidate_list` path is gated on
  `is_multiprocess()`, because it returns offers first and scheduler
  tie-breaking is input-order sensitive — taking it in one process would change
  which job is claimed first.
- `claim_candidate_order` returns the list unchanged (not a copy).
- `LOCAL_MAX_EVENT_SUBSCRIBERS == MAX_EVENT_SUBSCRIBERS`, so the 503 body is
  identical.
- The relay task is never created.

`tests/test_multiproc_20261108.py` asserts each of these.
