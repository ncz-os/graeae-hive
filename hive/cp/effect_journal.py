"""Durable local evidence for effects outside the control-plane transaction."""

from __future__ import annotations

import json
import sqlite3
import time
from contextlib import contextmanager, suppress
from pathlib import Path

from hive.core.operations import digest

DDL = """
CREATE TABLE IF NOT EXISTS cp_effect_journal (
  operation_id TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  request_json TEXT NOT NULL,
  response_json TEXT,
  last_checked REAL NOT NULL DEFAULT 0,
  created_at REAL NOT NULL
);
"""


@contextmanager
def connection(path):
    db = sqlite3.connect(path, timeout=1)
    try:
        with db:
            yield db
    finally:
        db.close()


def start(path, key, kind, request):
    """Return the immutable first intent and its response. No lock crosses the external call."""
    encoded = json.dumps(request, sort_keys=True, separators=(",", ":"), allow_nan=False)
    with connection(path) as db:
        inserted = db.execute(
            "INSERT INTO cp_effect_journal (operation_id,kind,request_json,created_at) VALUES (?,?,?,?) "
            "ON CONFLICT(operation_id) DO NOTHING",
            (key, kind, encoded, time.time()),
        ).rowcount
        stored, response = db.execute(
            "SELECT request_json,response_json FROM cp_effect_journal WHERE operation_id=?", (key,)
        ).fetchone()
    return bool(inserted), json.loads(stored), json.loads(response) if response is not None else None


def finish(path, key, answer, *, intent=None):
    sql = "UPDATE cp_effect_journal SET response_json=? WHERE operation_id=? AND response_json IS NULL"
    params = [json.dumps(answer, sort_keys=True, allow_nan=False), key]
    if intent is not None:
        sql += " AND request_json=?"
        params.append(json.dumps(intent, sort_keys=True, separators=(",", ":"), allow_nan=False))
    with connection(path) as db:
        db.execute(sql, params)


def discard_pending(path, key, intent):
    """A proven no-effect result releases only this still-unanswered request."""
    encoded = json.dumps(intent, sort_keys=True, separators=(",", ":"), allow_nan=False)
    with connection(path) as db:
        db.execute(
            "DELETE FROM cp_effect_journal WHERE operation_id=? AND request_json=? AND response_json IS NULL",
            (key, encoded),
        )


def read(path, key):
    with connection(path) as db:
        row = db.execute(
            "SELECT request_json,response_json FROM cp_effect_journal WHERE operation_id=?", (key,)
        ).fetchone()
    return (json.loads(row[0]), json.loads(row[1]) if row[1] is not None else None) if row else None


def external_key(kind, evidence):
    return digest(["cp-external-v1", kind, evidence])


def store():
    from hive.cp.operation_context import current

    state = current.get()
    return state.store_path if state else None


def inspect_hook(kind, key_parts, evidence):
    """Check a prior invocation before issuing notices, consuming another approval or reserving rate budget."""
    from hive.cp.live_registry import Refused

    path = store()
    found = read(path, external_key(kind, key_parts)) if path else None
    if found is None:
        return None
    original, answer = found
    if original != evidence:
        raise Refused("external_operation_conflict")
    if answer is None:
        raise Refused("external_outcome_requires_reconciliation")
    return answer


def reserve_hook(kind, key_parts, evidence):
    """Once the hook may have received a request, a missing answer is an operator hold."""
    from hive.cp.live_registry import Refused

    path = store()
    if not path:
        return None, None
    key = external_key(kind, key_parts)
    new, stored, prior = start(path, key, kind, evidence)
    if stored != evidence:
        raise Refused("external_operation_conflict")
    if not new and prior is None:
        raise Refused("external_outcome_requires_reconciliation")
    return key, prior


def finish_hook(key, answer):
    if key:
        finish(store(), key, answer)


def git_key(job_id, repo, target, head):
    return external_key("git-landing", [job_id, repo, target, head])


def prepare_git(job_id, repo, target, head, old, candidate, expects_source_delete, branch, *, port=None):
    from hive.cp.live_registry import Refused

    path = store()
    if not path:
        return
    key = git_key(job_id, repo, target, head)
    wanted = {
        "job_id": job_id,
        "repo": repo,
        "target": target,
        "branch": branch,
        "old": old,
        "candidate": candidate,
        "head": head,
        "source_delete": expects_source_delete,
    }
    _, original, answer = start(path, key, "git-landing", wanted)
    if original != wanted and answer is None and port and port.current(repo, target) == original["old"]:
        # The lane's sender lock excludes a concurrent CAS at this unchanged tip.
        # A restarted planner may have regenerated the candidate or changed approval.
        discard_pending(path, key, original)
        _, original, answer = start(path, key, "git-landing", wanted)
    if original != wanted:
        raise Refused("git_intent_changed")
    if answer is not None:
        raise Refused("git_target_requires_reconciliation")
    return wanted


def git_not_landed(port, intent, actual):
    """A fast-forward of the old tip that excludes our candidate proves a lost race."""
    ancestry = getattr(port, "ancestor_state", None)
    return bool(actual and ancestry) and (
        ancestry(intent["repo"], intent["old"], actual) is True
        and ancestry(intent["repo"], intent["candidate"], actual) is False
    )


@contextmanager
def git_lane_lock(path, repo, target):
    """Serialize this lane's local senders. Process exit releases the kernel lock."""
    import fcntl

    from hive.cp.live_registry import Refused

    lock = Path(path + ".landing-" + digest([repo, target]) + ".lock")
    with lock.open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise Refused("lane_candidate_busy") from exc
        yield


@contextmanager
def git_attempt(port, job_id, repo, target, head, old, candidate, expects_source_delete, branch):
    path = store()
    if not path:
        yield
        return
    with git_lane_lock(path, repo, target):
        intent = prepare_git(job_id, repo, target, head, old, candidate, expects_source_delete, branch, port=port)
        try:
            yield intent
        except Exception:
            # Git may lose its reply after committing. An unreadable or ambiguous ref stays pending.
            with suppress(Exception):
                recover_git(port, job_id, repo, target, head, failed_attempt=intent)
            raise


def recover_git(port, job_id, repo, target, head, *, failed_attempt=None):
    from hive.cp.live_registry import Refused

    path = store()
    if not path:
        return None
    key = git_key(job_id, repo, target, head)
    stored = read(path, key)
    if stored is None:
        return None
    intent, answer = stored
    if failed_attempt is not None and failed_attempt != intent:
        return None
    actual = port.current(repo, target)
    if actual != intent["candidate"]:
        if answer is None:
            if actual == intent["old"]:
                if failed_attempt:
                    discard_pending(path, key, intent)
                return None
            if git_not_landed(port, intent, actual):
                discard_pending(path, key, intent)
                return None
        raise Refused("git_target_requires_reconciliation")
    if source_present(port, intent):
        # The target CAS may have succeeded separately from source cleanup.
        # Never delete a branch that may already have been re-created.
        raise Refused("git_source_requires_reconciliation")
    if answer is None:
        answer = git_answer(intent)
        finish(path, key, answer, intent=intent)
    return answer


def finish_git(intent, answer):
    if intent:
        key = git_key(intent["job_id"], intent["repo"], intent["target"], intent["head"])
        finish(store(), key, answer, intent=intent)


def source_present(port, intent):
    if not intent["source_delete"]:
        return False
    # Early journal rows retained a qualified source ref. The Git port accepts branch names.
    branch = intent["branch"].removeprefix("refs/heads/")
    if hasattr(port, "branch_exists"):
        return port.branch_exists(intent["repo"], branch)
    return bool(port.current(intent["repo"], branch))


async def reconcile_bus(conn, client):
    """Recover committed answers even when the job has left the planner's active window."""
    from hive.core.operations import operation_key

    async with conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='cp_effect_journal'") as cur:
        if not await cur.fetchone():
            return {}
    async with conn.execute(
        "SELECT operation_id,request_json FROM cp_effect_journal WHERE kind='bus' AND response_json IS NULL "
        "ORDER BY last_checked,created_at LIMIT 16"
    ) as cur:
        pending = [(k, json.loads(v)) for k, v in await cur.fetchall()]
    if not pending:
        return {}
    # Release the read cursor before HTTP; the runner committed its own work before this call.
    import asyncio

    if not await asyncio.to_thread(client.operations_enabled):
        return {}
    todo = [(key, req) for key, req in pending if operation_key(client.actor_urn, req["decision"], req["step"]) == key]
    recovered = {}
    try:
        if todo:
            answer = await asyncio.to_thread(
                client._post,
                "/v1/cp/operations/receipts",
                {"operations": [req for _, req in todo]},
                admin_tier=any(req["path"].startswith("/v1/admin/hosts/") for _, req in todo),
            )
            found = answer.get("receipts", {})
            recovered = {key: found[key] for key, _ in todo if isinstance(found.get(key), dict)}
    finally:
        for key, _ in pending:
            value = json.dumps(recovered[key]) if key in recovered else None
            await conn.execute(
                "UPDATE cp_effect_journal SET last_checked=?,response_json=COALESCE(response_json,?) WHERE operation_id=?",
                (time.time(), value, key),
            )
        await conn.commit()
    return {"queried": len(todo), "recovered": len(recovered)}


async def reconcile_git(conn):
    """Settle landed refs even when their parent has disappeared from the live backlog."""
    import asyncio

    from hive.cp import live_mergetrain

    async with conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='cp_effect_journal'") as cur:
        if not await cur.fetchone():
            return {}
    async with conn.execute(
        "SELECT operation_id,request_json FROM cp_effect_journal WHERE kind='git-landing' AND response_json IS NULL "
        "ORDER BY last_checked,created_at LIMIT 4"
    ) as cur:
        pending = [(key, json.loads(value)) for key, value in await cur.fetchall()]
    if not pending:
        return {}
    port = live_mergetrain.get_port()
    settled = 0
    for key, intent in pending:
        answer = None
        try:
            actual = await asyncio.to_thread(port.current, intent["repo"], intent["target"])
            if actual == intent["candidate"]:
                if not await asyncio.to_thread(source_present, port, intent):
                    answer = git_answer(intent)
            elif actual != intent["old"] and await asyncio.to_thread(git_not_landed, port, intent, actual):
                await conn.execute(
                    "DELETE FROM cp_effect_journal WHERE operation_id=? AND request_json=? AND response_json IS NULL",
                    (key, json.dumps(intent, sort_keys=True, separators=(",", ":"))),
                )
        except Exception:
            # The Git transport may be unreachable. Polling cannot authorize a mutation.
            pass
        await conn.execute(
            "UPDATE cp_effect_journal SET last_checked=?,response_json=COALESCE(response_json,?) "
            "WHERE operation_id=? AND request_json=?",
            (
                time.time(),
                json.dumps(answer) if answer is not None else None,
                key,
                json.dumps(intent, sort_keys=True, separators=(",", ":")),
            ),
        )
        await conn.commit()
        settled += int(answer is not None)
    return {"queried": len(pending), "recovered": settled}


def git_answer(intent):
    return {
        "ok": True,
        "job_id": intent["job_id"],
        "repo": intent["repo"],
        "target": intent["target"],
        "head": intent["head"],
        "sha": intent["candidate"],
        "expected_old": intent["old"],
        "target_sha_after": intent["candidate"],
        "reconciled": True,
        "merge_commit": intent["candidate"] != intent["head"],
    }
