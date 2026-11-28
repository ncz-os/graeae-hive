"""Opt-in merge queue. Durable intent, candidate verdicts and lane holds use the repository ABC.

No new bus endpoint: children use submit_job, closures use reclassify, and operator
questions are ordinary ask_human decisions. All stored heads are immutable object IDs.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from types import SimpleNamespace

from hive.cp import bus_client, live_registry
from hive.cp import live_mergetrain as train
from hive.persistence import get_hive_repository

POST_MARKER = "[verify-post-merge]"
TRAIN_BATCH_ENV = "HIVE_CP_TRAIN_BATCH"
TRAIN_BATCH_MAX_ENV = "HIVE_CP_TRAIN_BATCH_MAX"


def train_batch_mode(env=None):
    """Configured train batching mode; unknown values fail closed to off."""
    source = os.environ if env is None else env
    value = str(source.get(TRAIN_BATCH_ENV, "off") or "off").strip().lower()
    return value if value in {"off", "shadow", "live"} else "off"


def train_batch_max(env=None):
    source = os.environ if env is None else env
    try:
        return max(2, min(32, int(source.get(TRAIN_BATCH_MAX_ENV, "4"))))
    except (TypeError, ValueError):
        return 4


def number(name, default):
    try:
        return max(0, int(os.environ.get(name, default)))
    except ValueError:
        return default


def repository(client):
    return getattr(client, "merge_queue_repository", None) or get_hive_repository()


def connection(client):
    conn = getattr(client, "merge_queue_connection", None)
    if conn is None:
        raise live_registry.Refused("merge_queue_store_unavailable")
    return conn


def batch_member_disjoint(port, repo, old, first_head, candidate_head):
    """Whether a second ready head may join the speculative train batch."""
    if candidate_head == first_head:
        return True
    paths_disjoint = getattr(port, "paths_disjoint", lambda *a: False)
    if train_batch_mode() != "live":
        # Preserve the legacy batch rule unless live batching is explicitly enabled.
        return paths_disjoint(repo, old, candidate_head) is not True
    return paths_disjoint(repo, first_head, candidate_head) is True


async def load(client, repo, target):
    row = await repository(client).merge_queue_load(connection(client), repo, target)
    return {**json.loads(row[0]), "_revision": row[1]} if row else {}


async def save(client, repo, target, state):
    conn = connection(client)
    payload = json.dumps({k: v for k, v in state.items() if k != "_revision"}, sort_keys=True)
    state["_revision"] = await repository(client).merge_queue_save(
        conn, repo, target, payload, expected_revision=int(state.get("_revision", 0))
    )
    # Intent must survive a process death between CAS and the executor's decision record.
    await conn.commit()


def check_member(port, entry, row, repo, target, old):
    inputs = train._inputs(entry)
    if inputs.get("repo") != repo or (train._outcome(entry).get("target") or inputs.get("base_branch")) != target:
        raise live_registry.Refused("batch_lane_mismatch")
    if (
        inputs.get("apply") is not True
        or not inputs.get("approved_by")
        or inputs.get("review_approved") is not True
        or entry.get("tier") != "automatic"
    ):
        raise live_registry.Refused("batch_approval_missing")
    if inputs.get("merge_policy") == "never":
        raise live_registry.Refused("lane_policy_never")
    if bus_client.exclusion_reason(row) or row.get("lane_b_excluded"):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if not train.tiered_review_ok(row):
        raise live_registry.Refused("tiered_review_evidence_missing")
    head = str(row.get("delivered_head") or row.get("head_sha") or "")
    # Unlike the legacy suiteless exemption, the optimization requires an actual green head.
    if port.suite_green(repo, head) is not True:
        raise live_registry.Refused("suite_not_green_at_head")
    train._verified_and_clean(port, repo, old, head)
    if train.is_standing_approval(inputs):
        raise live_registry.Refused("standing_merge_requires_single_job")
    if (inputs.get("stale_base") or {}).get("decision") == "stale_base_foreign_history":
        raise live_registry.Refused("stale_base_foreign_history")
    return head


def identity(old, members):
    text = old + "".join(f":{m['entry']['job_id']}:{m['row']['head_sha']}" for m in members)
    return hashlib.sha256(text.encode()).hexdigest()


def member_ids(members):
    return [m["entry"]["job_id"] for m in members]


async def reconcile(client, port, repo, target, state):
    intent = state.get("intent")
    if intent:
        tip = port.current(repo, target)
        contained = tip == intent["sha"] or train._ancestor_state(port, repo, intent["sha"], tip)
        if contained is None:
            raise live_registry.Refused("ancestry_unknown")
        if not contained and time.time() - intent["at"] < 60:
            raise live_registry.Refused("landing_in_progress")
        if contained:
            state["last"] = intent
            state["pending_since"] = intent["at"]
        state.pop("intent", None)
        await save(client, repo, target, state)


def guarded_cas(port, repo, target, candidate, old):
    """The shared landing boundary for merges and explicitly enabled rollback commits."""
    train._guard_merge_target(target)
    if bus_client.exclusion_reason({"repo": repo}):
        raise live_registry.Refused(bus_client.LANE_B_REASON)
    if train._ancestor_state(port, repo, old, candidate) is not True:
        raise live_registry.Refused("candidate_ancestry_unproven")
    if port.secrets_clean(repo, old, candidate) is not True:
        raise live_registry.Refused("secret_gate_not_clean")
    sha = port.fast_forward(repo, target, candidate, old)
    if sha != candidate:
        raise RuntimeError("landing returned a different candidate")
    return sha


def settle_member(client, member, repo, target, sha, ids):
    row = member["row"]
    job_id = member["entry"]["job_id"]
    status = str(row.get("status") or "")
    if status and status != "done" and callable(getattr(client, "reclassify", None)):
        response = client.reclassify(
            [job_id],
            "done",
            f"merged into {target} ({sha[:12]})",
            fields={
                "closure_evidence": {
                    "merged_into": target,
                    "target_sha": sha,
                    "head_sha": row["head_sha"],
                    "head_branch": row["head_branch"],
                    "by": "merge_train/batch",
                },
                "merged_via_batch": ids,
                "merged_sha": sha,
            },
            expected_status=status,
        )
        # Do not silently report completed members that the bus refused to close.
        if isinstance(response, dict) and "ok" in response and job_id not in response["ok"]:
            raise live_registry.NotMoved("batch_member_not_closed", response=response)


async def land(client, port, repo, target, old, candidate, members, state, *, fast=False):
    train._guard_merge_target(target)
    if state.get("hold"):
        raise live_registry.Refused("post_merge_red")
    # Scan the actual incoming candidate as well as every delivered head.
    if port.secrets_clean(repo, old, candidate) is not True:
        raise live_registry.Refused("secret_gate_not_clean")
    intent = {"sha": candidate, "old": old, "members": member_ids(members), "at": time.time()}
    state["intent"] = intent
    await save(client, repo, target, state)
    try:
        sha = guarded_cas(port, repo, target, candidate, old)
    except train.MergeConflict as exc:
        state.pop("intent", None)
        state.pop("batch", None)
        await save(client, repo, target, state)
        raise live_registry.Refused("cas_conflict") from exc
    if sha != candidate:
        raise RuntimeError("landing returned a different candidate")
    state["last"] = intent
    state["pending_since"] = time.time()
    state.pop("intent", None)
    state.pop("batch", None)
    await save(client, repo, target, state)
    for member in members:
        settle_member(client, member, repo, target, sha, member_ids(members))
    return {
        "ok": True,
        "sha": sha,
        "repo": repo,
        "target": target,
        "expected_old": old,
        "merged_via_batch": member_ids(members),
        "tiered_fast_path": fast,
        "tree_verified": not fast,
    }


async def check_lane(client, port, repo, target):
    """Keep lane reconciliation and post-merge holds common to both merge paths."""
    state = await load(client, repo, target)
    await reconcile(client, port, repo, target, state)
    if state.get("hold"):
        raise live_registry.Refused("post_merge_red")
    # A red result blocks landing immediately, even if the verifier tick has not run yet.
    pending = state.get("post")
    if pending and post_verdict(client, pending, port, repo) is False:
        await post_merge(client, repo, target, now=time.time())
        raise live_registry.Refused("post_merge_red")
    return state


async def merge(client, entry, row):
    port = train.get_port()
    inputs = train._inputs(entry)
    repo = inputs["repo"]
    target = train._outcome(entry).get("target") or inputs["base_branch"]
    train._guard_merge_target(target)
    state = await check_lane(client, port, repo, target)
    old = port.current(repo, target)
    head = str(row.get("delivered_head") or row.get("head_sha") or "")
    ancestor = train._ancestor_state(port, repo, old, head)
    if ancestor is None:
        raise live_registry.Refused("ancestry_unknown")
    own = {"entry": entry, "row": {**row, "head_sha": head}}
    already_merged = head == old or (not ancestor and train._ancestor_state(port, repo, head, old))
    if already_merged is None:
        raise live_registry.Refused("ancestry_unknown")
    if already_merged is True:
        last = state.get("last")
        if last and entry["job_id"] in last["members"]:
            settle_member(client, own, repo, target, last["sha"], last["members"])
            return {
                "ok": True,
                "merged_settled": True,
                "expected_old": last["sha"],
                "merged_via_batch": last["members"],
            }
        return train._settle_already_merged(
            client,
            row,
            repo=repo,
            target=target,
            branch=row["head_branch"],
            head=head,
            target_tip=old,
            job_id=entry["job_id"],
        )
    check_member(port, entry, row, repo, target, old)
    if ancestor:
        return await land(client, port, repo, target, old, head, [own], state, fast=True)
    if not train.merge_commit_allowed(inputs.get("merge_policy")):
        raise live_registry.Refused("clean_merge_commit_off")
    disjoint = getattr(port, "paths_disjoint", lambda *a: False)(repo, old, head)
    if disjoint is True and not state.get("batch"):
        clean = train._merges_cleanly(port, repo, old, head)
        if clean is False:
            return train._submit_refresh(
                client,
                row,
                repo=repo,
                target=target,
                target_tip=old,
                job_id=entry["job_id"],
                refreshes_24h=train._durable_refreshes(entry),
                merged_checked=True,
            )
        if clean is not True:
            raise live_registry.Refused("merge_check_unknown")
        ref = train.candidate_ref("fast-" + identity(old, [own]))
        candidate = port.batch_candidate(repo, ref, old, [(head, row["head_branch"])])
        return await land(client, port, repo, target, old, candidate, [own], state, fast=True)
    batch = state.get("batch")
    if batch and batch["old"] != old:
        state.pop("batch")
        batch = None
    if not batch:
        requested = inputs.get("batch_members") or [own]
        members = []
        for member in requested:
            mrow = member["row"]
            mhead = check_member(port, member["entry"], mrow, repo, target, old)
            if not batch_member_disjoint(port, repo, old, head, mhead):
                continue
            if any(m["row"]["head_sha"] == mhead for m in members):
                continue
            members.append({"entry": member["entry"], "row": {**mrow, "head_sha": mhead}})
            legacy_max = max(1, number("HIVE_CP_MERGE_BATCH_MAX", 4))
            max_members = train_batch_max() if train_batch_mode() == "live" else legacy_max
            if len(members) >= max_members:
                break
        if not members:
            raise live_registry.Refused("lane_merge_cap")
        batch = {"old": old, "groups": [members]}
        state["batch"] = batch
        await save(client, repo, target, state)
    # Recheck current decisions for every member; a persisted approval is not authority forever.
    current = {m["entry"]["job_id"]: m for m in inputs.get("batch_members", [own])}
    group = batch["groups"][0]
    for member in group:
        fresh = current.get(member["entry"]["job_id"])
        if (
            not fresh
            or str(fresh["row"].get("delivered_head") or fresh["row"].get("head_sha")) != member["row"]["head_sha"]
        ):
            state.pop("batch", None)
            await save(client, repo, target, state)
            raise live_registry.Refused("batch_approval_changed")
        check_member(port, fresh["entry"], fresh["row"], repo, target, old)
        member["entry"] = fresh["entry"]
    return await verify_group(client, port, repo, target, old, state, group)


async def verify_group(client, port, repo, target, old, state, group):
    ref = train.candidate_ref("batch-" + identity(old, group))
    # Skip conflicts while constructing the group, never include an unmerged member in evidence.
    accepted = []
    candidate = old
    for member in group:
        proposed = accepted + [member]
        try:
            candidate = port.batch_candidate(
                repo, ref, old, [(m["row"]["head_sha"], m["row"]["head_branch"]) for m in proposed]
            )
        except train.MergeConflict:
            continue
        accepted = proposed
    if not accepted:
        state.pop("batch", None)
        await save(client, repo, target, state)
        member = group[0]
        return train._submit_refresh(
            client,
            member["row"],
            repo=repo,
            target=target,
            target_tip=old,
            job_id=member["entry"]["job_id"],
            refreshes_24h=train._durable_refreshes(member["entry"]),
            merged_checked=True,
        )
    group = accepted
    state["batch"]["groups"][0] = group
    verdicts = state.setdefault("verdicts", {})
    green = verdicts.get(candidate)
    if green is None:
        green = port.suite_green(repo, candidate)
    if green is not None:
        opened = state.pop("open", None)
        if opened:
            train._lane_lease_release(repo, target, opened.get("holder", ""))
        verdicts[candidate] = green
        await save(client, repo, target, state)
    if green is True:
        return await land(client, port, repo, target, old, candidate, group, state)
    if green is False:
        if len(group) > 1:
            mid = len(group) // 2
            state["batch"]["groups"] = [group[:mid], group[mid:]] + state["batch"]["groups"][1:]
            await save(client, repo, target, state)
            return await verify_group(client, port, repo, target, old, state, group[:mid])
        member = group[0]
        state["last_breaking_row"] = member["entry"]["job_id"]
        result = train._submit_refresh(
            client,
            member["row"],
            repo=repo,
            target=target,
            target_tip=old,
            job_id=member["entry"]["job_id"],
            refreshes_24h=train._durable_refreshes(member["entry"]),
            merged_checked=True,
        )
        state["batch"]["groups"].pop(0)
        if not state["batch"]["groups"]:
            state.pop("batch")
        await save(client, repo, target, state)
        return {**result, "merged_tree": "red"}
    opened = state.get("open")
    if opened and opened["candidate"] == candidate:
        rows = getattr(client, "bus_job_rows", None) or []
        failed = any(
            r.get("id") == opened.get("child_id") and r.get("status") in {"failed", "cancelled", "dead-letter"}
            for r in rows
        )
        if failed:
            state["hold"] = {
                "lane_hold": True,
                "reason": "batch_verification_unavailable",
                "question": f"{repo}:{target} batch verification ended without a verdict. Retry or inspect?",
                "suspect": {"members": opened["members"], "sha": candidate},
            }
            await save(client, repo, target, state)
        raise live_registry.Refused("merged_tree_verification_open")
    for member in group:
        used = train._inputs(member["entry"]).get("merged_verifications_24h")
        durable = sum(
            1
            for v in state.get("verifications", {}).values()
            if member["entry"]["job_id"] in v["members"] and time.time() - v["at"] < 86400
        )
        if train._count(used):
            used = max(used, durable)
        if not train._count(used) or used >= train.merged_verify_cap():
            state.pop("batch", None)
            await save(client, repo, target, state)
            raise live_registry.Refused("merged_tree_verification_cap")
    holder = "batch-" + identity(old, group)
    other = train._lane_holder(client, repo, target, holder, time.time())
    if other and (not opened or other != opened.get("parent")):
        raise live_registry.Refused("lane_candidate_busy")
    spec = train.merged_verification_spec(
        repo=repo,
        target=target,
        ref=ref,
        candidate=candidate,
        branch=", ".join(m["row"]["head_branch"] for m in group),
        job_id=group[0]["entry"]["job_id"],
    )
    spec["idempotency_key"] = f"verify-merged-batch:{repo}:{target}:{candidate[:12]}"
    spec["description"] += " Batch members (creation order): " + ", ".join(member_ids(group)) + "."
    # Persist the submission intent. Bus idempotency makes retry after a crash safe.
    opened_state = {
        "candidate": candidate,
        "parent": spec["parent_job_id"],
        "members": member_ids(group),
        "holder": holder,
    }
    try:
        spec["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
        spec["eligible_kinds"] = ["zeroclaw"]
        submitted = client.submit_job(spec)
    except Exception:
        state.pop("open", None)
        await save(client, repo, target, state)
        raise
    opened_state["child_id"] = submitted.get("id") or submitted.get("job_id")
    state["open"] = opened_state
    state.setdefault("verifications", {})[candidate] = {"members": member_ids(group), "at": time.time()}
    await save(client, repo, target, state)
    train._lane_lease_take(repo, target, holder, time.time())
    return {
        **submitted,
        "ok": True,
        "candidate_sha": candidate,
        "merged_tree_verification_submitted": not submitted.get("coalesced", False),
        "verification_members": member_ids(group),
    }


def post_verdict(client, pending, port, repo):
    """Read the exact post child; a premerge cache hit cannot finish this check."""
    from hive.cp.runner import cache_verdict

    for child in getattr(client, "bus_job_rows", None) or []:
        if str(child.get("id")) != str(pending.get("child_id")):
            continue
        if child.get("status") != "done":
            continue
        result = child.get("result") or {}
        if isinstance(result, str):
            try:
                result = json.loads(result)
            except ValueError:
                continue
        if not isinstance(result, dict) or result.get("head_sha") != pending["sha"]:
            continue
        verdict = cache_verdict(result.get("tests_base"), result.get("tests_head"))
        if verdict is not None:
            return not verdict
    # A cached red is sufficient to stop the lane; green still needs this new measurement.
    return False if port.suite_green(repo, pending["sha"]) is False else None


def post_landing(pending, last):
    """Recover legacy pending metadata only when its pinned landing still matches."""
    sha = pending.get("landing", pending["sha"])
    snapshot = pending.get("landing_snapshot", last) or {}
    if snapshot.get("sha") == sha:
        return snapshot
    return {"sha": sha, "members": []}


async def post_merge(client, repo, target, *, now):
    port = train.get_port()
    state = await load(client, repo, target)
    await reconcile(client, port, repo, target, state)
    if state.get("hold"):
        return state["hold"]
    pending = state.get("post")
    if pending:
        green = post_verdict(client, pending, port, repo)
        suspect = post_landing(pending, state.get("last"))
        batch = (
            f"landing {suspect['sha']} (jobs {', '.join(suspect['members'])})"
            if suspect["members"]
            else (f"landing {suspect['sha']} (member history unavailable)")
        )
        if green is False:
            hold = {
                "lane_hold": True,
                "reason": "post_merge_red",
                "suspect": suspect,
                "question": f"{repo}:{target} post-merge verification RED at {pending['sha']}. "
                f"Inspect {batch} before releasing the lane?",
            }
            state["hold"] = hold
            await save(client, repo, target, state)
            if os.environ.get("HIVE_CP_POST_MERGE_AUTOREVERT", "0") == "1":
                train._guard_merge_target(target)
                if pending["sha"] != suspect["sha"] or not suspect.get("old") or not suspect["members"]:
                    hold["autorevert"] = "checked_landing_unconfirmed; operator action required"
                elif port.current(repo, target) != suspect["sha"]:
                    hold["autorevert"] = "target_moved; operator action required"
                else:
                    candidate = port.revert_candidate(repo, suspect["old"], suspect["sha"])
                    if port.secrets_clean(repo, suspect["sha"], candidate) is not True:
                        hold["autorevert"] = "secret_gate_not_clean; operator action required"
                    else:
                        try:
                            reverted = guarded_cas(port, repo, target, candidate, suspect["sha"])
                        except train.MergeConflict:
                            hold["autorevert"] = "cas_conflict; operator action required"
                        else:
                            if reverted != candidate:
                                raise RuntimeError("revert returned a different candidate")
                            hold["reverted_sha"] = reverted
                await save(client, repo, target, state)
            return hold
        if green is not True:
            terminal = any(
                str(child.get("id")) == str(pending.get("child_id"))
                and child.get("status") in {"done", "failed", "cancelled", "dead-letter"}
                for child in getattr(client, "bus_job_rows", None) or []
            )
            if terminal:
                state["hold"] = {
                    "lane_hold": True,
                    "reason": "post_merge_verification_failed",
                    "suspect": suspect,
                    "question": f"{repo}:{target} post-merge child ended without a usable verdict at {pending['sha']}. "
                    f"Inspect the check and {batch} before releasing the lane?",
                }
                await save(client, repo, target, state)
                return state["hold"]
            return {"verification_open": True}
        state["checked"] = pending["sha"]
        state["checked_landing"] = pending.get("landing", pending["sha"])
        state.pop("post")
        await save(client, repo, target, state)
    last = state.get("last")
    if not last or state.get("checked_landing", state.get("checked")) == last["sha"]:
        return {"idle": True}
    if now - state["pending_since"] < number("HIVE_CP_POST_MERGE_VERIFY_DEBOUNCE_S", 300):
        return {"debounced": True}
    sha = port.current(repo, target)
    spec = train.merged_verification_spec(
        repo=repo, target=target, ref=target, candidate=sha, branch=target, job_id=last["members"][0]
    )
    spec["base_branch"] = last["old"]
    spec["description"] = (
        f"{POST_MARKER} read-only verification of target {target} at exact tip {sha}. "
        f"Run the repository suite on pinned pre-landing base {last['old']} and on {sha}; "
        "report tests_base, tests_head, base_sha, head_sha as JSON. "
        "Use detached checkouts, change nothing, do not modify branches or push."
    )
    spec["idempotency_key"] = f"verify-post-merge:{repo}:{target}:{sha[:12]}"
    spec["submitter_urn"] = str(getattr(client, "actor_urn", "") or bus_client.actor_urn())
    spec["eligible_kinds"] = ["zeroclaw"]
    result = client.submit_job(spec)
    state["post"] = {
        "sha": sha,
        "landing": last["sha"],
        "landing_snapshot": last,
        "submitted_at": now,
        "child_id": result.get("id") or result.get("job_id"),
    }
    await save(client, repo, target, state)
    return {**result, "post_merge_verification_submitted": True}


def group_entries(entries, rows):
    """Group only fully authorized decisions, after all legacy policy overrides."""
    by_id = {r["job_id"]: r for r in rows}
    groups = {}
    for entry in entries:
        if (
            entry["action"] == "merge"
            and entry["tier"] == "automatic"
            and not train.is_standing_approval(entry["inputs"])
            and train.tiered_review_ok(by_id[entry["job_id"]])
        ):
            key = (entry["inputs"]["repo"], entry["outcome"]["target"])
            groups.setdefault(key, []).append(entry)
    batch_mode = train_batch_mode()
    for group in groups.values():
        group.sort(key=lambda e: str(e["job_id"]))  # UUIDv7 order is creation order
        proposed_size = min(len(group), train_batch_max())
        if batch_mode == "live":
            active, overflow = group[:proposed_size], group[proposed_size:]
            active_members = [
                {"entry": {**e, "inputs": dict(e["inputs"])}, "row": by_id[e["job_id"]]} for e in active
            ]
            for entry in active:
                entry["inputs"]["batch_members"] = active_members
            # Keep overflow decisions explicit and executable as one-row batches.
            for entry in overflow:
                entry["inputs"]["batch_members"] = [
                    {"entry": {**entry, "inputs": dict(entry["inputs"])}, "row": by_id[entry["job_id"]]}
                ]
        else:
            members = [{"entry": {**e, "inputs": dict(e["inputs"])}, "row": by_id[e["job_id"]]} for e in group]
            for entry in group:
                entry["inputs"]["batch_members"] = members
                if batch_mode == "shadow":
                    entry["inputs"]["train_batch_shadow_size"] = proposed_size
    return entries


async def post_decisions(conn, *, now):
    client = SimpleNamespace(merge_queue_connection=conn)
    entries = []
    for repo, target in await repository(client).merge_queue_lanes(conn):
        state = await load(client, repo, target)
        if not state.get("last") and not state.get("intent") and not state.get("hold"):
            continue
        hold = state.get("hold")
        pending = state.get("post") or {}
        subject = state.get("last") or state.get("intent") or {}
        if pending:
            subject = post_landing(pending, subject)
        if hold and hold.get("suspect"):
            subject = hold["suspect"]
        members = subject.get("members") or []
        entries.append(
            {
                "job_id": members[0] if members else pending.get("child_id") or "",
                "rule": "merge_train:post_merge_red" if hold else "merge_train:post_merge_tip",
                "action": "ask_human" if hold else "submit_verification",
                "tier": "needs_approval" if hold else "automatic",
                "inputs": {"repo": repo, "base_branch": target, "post_merge": True},
                "outcome": {"human": "operator", **(hold or {})},
            }
        )
    return entries
