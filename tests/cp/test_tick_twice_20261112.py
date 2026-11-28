"""Tick twice = same effects, for every loop in ``KNOWN_LOOPS`` (PRODUCT-RELEASE-PLAN-20261111 6.1).

Each case builds a fixture bus that makes one loop take at least one live
action, turns that loop (and only that loop) ``live`` with an actor and its full
allow-list, and runs the real :func:`hive.cp.runner.tick_async`:

1. tick 1 -- the fixture's actions happen (asserted, so a case that silently
   stops acting fails instead of passing vacuously);
2. tick 2, same ``now``, the SAME bus answers as tick 1 saw -- zero bus writes,
   zero new decision rows, and the decision log answers every row the same way
   (:func:`hive.cp.decision_log.same_effects`);
3. tick 3, past every cooldown, against the bus that shows tick 1's writes --
   zero new effects: whatever made the action a no-op the second time is
   bus-side state, not only the store's cooldown;
4. the store copied (a container replaced with its state kept) -- zero writes;
5. an EMPTY store against the post-tick-1 bus -- the effects that recur are the
   actions whose replay safety rests on the store alone. That list is pinned in
   :data:`STORE_ONLY` (the gap column of plan 6.2); it must shrink, never grow.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
import tick_twice_kit as kit

from hive.cp import bus_client, live_executor, live_registry, loops, runner

#: past the live cooldown (1800 s) and the decision dedup window (3600 s), inside every domain timeout
#: (a strong review times out after 4 h): what recurs here recurs because the store forgot, not the clock
LATER = 2 * 3600.0


@dataclass
class Case:
    loop: str
    build: Callable[..., tuple[kit.World, dict[str, Any]]]
    #: the (job_id, action) pairs tick 1 must execute live, at least
    expect: set[tuple[str, str]] = field(default_factory=set)
    #: the fixture's configuration rows (lanes): re-applied to a replaced store, they are not state.
    #: Its state rows (approvals) are seeded once: an empty store holds no approval, like production's.
    config: Callable[[Path], None] | None = None
    #: replaces the doctor core's durable store with an empty one (it is store state too)
    fresh_state: Callable[[], None] | None = None


# ---------------------------------------------------------------------------
# Per-loop fixtures. Each returns (world, tick kwargs) and may set env through
# ``monkeypatch``; ``tmp_path`` is for loops that write files (snapshots).
# ---------------------------------------------------------------------------


def _dlq_row(job_id: str, **result: Any) -> dict[str, Any]:
    return {
        "id": job_id,
        "kind": "build:x",
        "status": "dead-letter",
        "project": None,
        "repo": "graeae-hive",
        "max_retries": 2,
        "retry_count": 0,
        "result": {"dead_letter": True, **result},
    }


def build_dlq_sweep(monkeypatch, tmp_path, http):
    for name in ("DLQ_PROTECT_KIND_PREFIXES", "DLQ_PROTECT_PROJECTS", "HIVE_CP_DLQ_SWEEP", "DLQ_SWEEP_DRY_RUN"):
        monkeypatch.delenv(name, raising=False)
    world = kit.World(
        [
            _dlq_row("dl-resubmit", error="connection refused by daemon.sock"),
            _dlq_row("dl-remove", last_decline_reason="no_repo_mapping"),
            _dlq_row("dl-review", error="something odd"),
        ]
    )
    return world, {}


OLD = 1_700_000_000.0  # rows ended long before the wall clock the live re-check reads


def _terminal(job_id: str, status: str = "cancelled") -> dict[str, Any]:
    return {"id": job_id, "kind": "build:zeroclaw", "status": status, "ended_at": OLD, "repo": "graeae-hive"}


def build_bus_retention(monkeypatch, tmp_path, http):
    monkeypatch.delenv("HIVE_CP_BUS_RETENTION", raising=False)
    monkeypatch.setenv("RETENTION_MAX_CANCELLED", "2")
    monkeypatch.setenv("HIVE_RETENTION_DIR", str(tmp_path / "retention"))
    rows = [_terminal(f"old-{n}") for n in range(5)]
    return kit.World(rows), {}


def build_disposition(monkeypatch, tmp_path, http):
    # a stuck row the engine requeues: 75 min of wall clock, nothing changed
    row = {
        "id": "stuck-1",
        "repo": "graeae-hive",
        "base_branch": "main",
        "status": "needs-review",
        "head_branch": "hv/stuck-1",
        "head_sha": "abc123",
        "claimed_model": "qwen38",
        "submitter": "operator",
        "result": {"commits": [], "files_changed": [], "elapsed_s": 4488, "exit_code": 0},
    }
    return kit.World([row]), {}


def _host(name: str, **over: Any) -> dict[str, Any]:
    host = {
        "host": name,
        "urn": f"urn:agent:system:{name}:watcher-1",
        "status": "online",
        "last_heartbeat": kit.NOW - 5,
        "age_s": 5,
        "stale": False,
        "arch": "x86_64",
        "cpu_threads": 16,
        "ram_gb": 64,
        "gpus": [],
        "has_npu": False,
        "load_1min": 0.2,
        "ram_used_pct": 10.0,
        "srv_free_gb": 500,
    }
    host.update(over)
    return host


def build_placer(monkeypatch, tmp_path, http):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    queued = {
        "id": "q-arch",
        "repo": "worker",
        "base_branch": "deploy/integrate-20261017",
        "status": "queued",
        "kind": "author",
        "submitter": "alice",
        "priority": 5,
        "requirements": {"arch": "amd64"},
    }
    return kit.World([queued], hosts=[_host("host-a"), _host("host-b", cpu_threads=8)]), {}


def build_pool_manager(monkeypatch, tmp_path, http):
    caps = tmp_path / "host_caps.json"
    caps.write_text(json.dumps({"hosts": {"host-t": {"temporary": True, "drain_at": kit.NOW - 1}}}))
    monkeypatch.setenv("HIVE_HOST_CAPS_FILE", str(caps))
    claimed = {
        "id": "c-temp",
        "repo": "worker",
        "base_branch": "deploy/integrate-20261017",
        "status": "claimed",
        "kind": "author",
        "submitter": "carol",
        "claimed_host": "host-t",
    }
    return kit.World([claimed], hosts=[_host("host-a"), _host("host-t")]), {}


HEAD = "a" * 40


def build_verifier(monkeypatch, tmp_path, http):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    # the volume policy (approval first, debounce) is its own tested gate; here the head is due now
    monkeypatch.setenv("HIVE_CP_VERIFY_POLICY", "off")
    row = {
        "id": "v-1",
        "kind": "author",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/v-1",
        "base_branch": "main",
        "head_sha": HEAD,
        "submitter": "operator",
        "claimed_model": "qwen38",
        "result": {"head_sha": HEAD, "commits": [HEAD], "files_changed": ["hive/x.py"], "pushed": True},
    }
    return kit.World([row], hosts=[_host("host-a")]), {}


def build_reviewer(monkeypatch, tmp_path, http):
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    row = {
        "id": "nr-1",
        "kind": "author",
        "repo": "graeae-hive",
        "base_branch": "main",
        "status": "needs-review",
        "head_branch": "hv/nr-1",
        "head_sha": HEAD,
        "claimed_model": "deepseek-chat",
        "submitter": "operator",
        "review_rounds": 1,
        "review_wait_min": 400,
        "result": {"head_sha": HEAD, "commits": [HEAD], "files_changed": ["hive/x.py"], "pushed": True},
    }
    return kit.World([row], hosts=[_host("host-a")]), {}


class GitPort:
    """The merge train's repository port over a dict of branch tips; a moved ref is a world effect."""

    def __init__(self, http: kit.HttpBus, tips: dict[tuple[str, str], str], ancestry: set[tuple[str, str]]):
        self.http = http
        self.tips = tips
        self.ancestry = ancestry

    def current(self, repo, target):
        return self.tips.get((repo, target), "")

    def is_ancestor(self, repo, ancestor, descendant):
        return ancestor == descendant or (ancestor, descendant) in self.ancestry

    def suite_green(self, repo, tip):
        return True

    def secrets_clean(self, repo, base, head):
        return True

    def fast_forward(self, repo, target, head, expected_old):
        from hive.cp import live_mergetrain

        self.http.world._call("git_update_ref", repo=repo, target=target, head=head, expected_old=expected_old)
        if self.tips.get((repo, target)) != expected_old:
            raise live_mergetrain.MergeConflict("stale info")
        if expected_old != head:
            self.tips[(repo, target)] = head
            self.http.world._effect("git_update_ref", f"{repo}:{target}", head)
        return head


MERGE_HEAD = "e" * 40
MERGE_OLD = "a" * 40


def build_merge_train(monkeypatch, tmp_path, http):
    from hive.cp import approvals, live_mergetrain, merge_lanes

    for name in (approvals.LANE_AUTO_ENV, approvals.AUTO_APPROVE_ENV, approvals.LANE_MERGE_CAP_ENV):
        monkeypatch.delenv(name, raising=False)
    kinds = tmp_path / "verification.json"
    kinds.write_text(json.dumps({"repos": {"graeae-hive": {"kind": "python", "justification": "test repo"}}}))
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(kinds))
    monkeypatch.setattr(live_mergetrain, "_REFRESH_SUBMITTED", {})
    monkeypatch.setattr(live_mergetrain, "_CLEAN_CACHE", {})
    parent = {
        "id": "m-1",
        "kind": "author",
        "repo": "graeae-hive",
        "status": "needs-review",
        "head_branch": "hv/m-1",
        "base_branch": "main",
        "head_sha": MERGE_HEAD,
        "submitter": "operator",
        "claimed_model": "qwen38",
        "result": {
            "head_sha": MERGE_HEAD,
            "pushed": True,
            "commits": [MERGE_HEAD],
            "files_changed": ["hive/x.py"],
            "review_state": {"state": "approved_mergeable"},
        },
    }
    review = {
        "id": "m-1-review",
        "kind": "review:zoder",
        "status": "done",
        "parent_job_id": "m-1",
        "repo": "graeae-hive",
        "claimed_model": "deepseek-flash",
        "result": {"review_verdict": "approve", "verdict_head": MERGE_HEAD, "head_sha": MERGE_HEAD},
    }
    verify = {
        "id": "m-1-verify",
        "kind": "verify:build:zoder",
        "status": "done",
        "parent_job_id": "m-1",
        "repo": "graeae-hive",
        "description": f"[verify] read-only verification of {MERGE_HEAD[:12]}. Run the suite.",
        "started_at": 5.0,
        "result": {"head_sha": MERGE_HEAD, "tests_base": {"passed": 10}, "tests_head": {"passed": 10}},
    }
    world = kit.World([parent, review, verify])
    port = GitPort(http, {("graeae-hive", "main"): MERGE_OLD}, {(MERGE_OLD, MERGE_HEAD)})
    monkeypatch.setattr(live_mergetrain, "_PORT", port)

    def config(store):
        conn = sqlite3.connect(store)
        try:
            lane = merge_lanes.Lane("graeae-hive", "main", ("main",), apply=True)
            merge_lanes.sync_lanes(conn, {"graeae-hive": lane}, mode="live")
            conn.commit()
        finally:
            conn.close()

    def state(store):
        async def approve():
            async with runner.sqlite_connection(str(store)) as aconn:
                await approvals.record(aconn, job_id="m-1", approved_by="operator", now=kit.NOW)
                await aconn.commit()

        asyncio.run(approve())

    return world, {"_config": config, "_state": state}


class RestartPort:
    """The deployer's restart port: a restart is an effect on the world the tick runs against."""

    def __init__(self, http: kit.HttpBus):
        self.http = http

    def restart(self, host, service):
        self.http.world._call("restart", host=host, service=service)
        self.http.world._effect("restart", f"{host}:{service}", "restarted")
        return {"ok": True, "active": "active"}


def build_deployer(monkeypatch, tmp_path, http):
    from hive.cp import approvals, live_deployer

    monkeypatch.setenv(live_deployer.RESTART_UNITS_ENV, "host-a:svc-x")
    row = {
        "id": "r-1",
        "kind": "build:zeroclaw",
        "status": "failed",
        "repo": "graeae-hive",
        "head_branch": "hv/r-1",
        "base_branch": "main",
        "submitter": "operator",
        "result": {"error": "daemon down", "restart": {"target_host": "host-a", "service": "svc-x"}},
    }
    world = kit.World([row], hosts=[_host("host-a")])
    monkeypatch.setattr(live_deployer, "_PORT", RestartPort(http))
    # the tick decides the restart from the BUS row's ``result.restart`` (plan question 15, fixed
    # 2026-11-12); the deploy action itself is exercised in tests/cp/test_deployer_tick_20261112.py

    def state(store):
        async def approve():
            async with runner.sqlite_connection(str(store)) as aconn:
                await approvals.record(
                    aconn, job_id=live_deployer.restart_key("host-a", "svc-x"), approved_by="operator:test", now=kit.NOW
                )
                await aconn.commit()

        asyncio.run(approve())

    # deployed == tip: the steady state
    return world, {"_state": state, "deploy_facts": lambda: {"integrate_tip": "1" * 40, "deployed_head": "1" * 40}}


def build_triage(monkeypatch, tmp_path, http):
    from hive.workers import doctor

    monkeypatch.delenv("HIVE_CP_TRIAGE", raising=False)
    holder = {"state": kit.doctor_on(monkeypatch, http)}
    # the cascade (decline table, signature map, the bounded model question) is the doctor's own and
    # tested there; here it settles a row deterministically, so the loop's replay is what is measured
    monkeypatch.setattr(
        doctor,
        "process_triage_job",
        lambda job: {"exit_code": 0, "stdout": "action=no_action", "action": {"action_type": "no_action"}},
    )
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "loop_attempts", lambda job_id, window=None, at=None: [])
    row = {
        "id": "t-1",
        "kind": "triage:build:zeroclaw",
        "status": "queued",
        "description": "3 fails on build:zeroclaw",
        "repo": "mnemos",
        "project": "mnemos",
        "result": {},
    }

    def fresh():
        holder["state"] = kit.doctor_state()
        monkeypatch.setattr(doctor, "STATE", holder["state"])

    return kit.World([row]), {"_fresh_state": fresh}


TIP = "b" * 40


def _closure_parent(job_id: str) -> dict[str, Any]:
    return {
        "id": job_id,
        "kind": "build:widget",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": f"hv/{job_id}",
        "base_branch": "main",
        "result": {"head_sha": TIP, "remote_verified": True, "commits": [{"sha": TIP}], "models": {"author": "qwen38"}},
    }


def build_closure_sweep(monkeypatch, tmp_path, http):
    from hive.workers import doctor

    for name in ("HIVE_CP_CLOSURE_SWEEP", "HIVE_DOCTOR_CLOSURE_MAX_PER_SWEEP"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HIVE_REVIEW_POLICY", "off")
    holder = {"state": kit.doctor_on(monkeypatch, http)}
    child = {
        "id": "cl-1-review",
        "kind": "review:build:widget-20261110",
        "status": "done",
        "parent_job_id": "cl-1",
        "claimed_model": "muse-spark-1.3",
        "ended_at": 900.0,
        "result": {"verdict": {"verdict": "approve", "head": TIP, "model": "muse-spark-1.3"}},
    }

    def fresh():
        holder["state"] = kit.doctor_state()
        monkeypatch.setattr(doctor, "STATE", holder["state"])

    return kit.World([_closure_parent("cl-1"), child]), {"_fresh_state": fresh}


def build_continuation_sweep(monkeypatch, tmp_path, http):
    import types

    from hive.workers import doctor
    from hive.workers import doctor_remediation as dr

    monkeypatch.delenv("HIVE_CP_CONTINUATION_SWEEP", raising=False)
    holder = {"state": kit.doctor_on(monkeypatch, http)}
    monkeypatch.setattr(doctor, "EVAL_SKIP", None)

    def continue_one(row, *, submit, dry_run=False, allow_submit=True, **_kw):
        # the core's grind, reduced to its write: ONE continuation job per (root, round, tip), keyed exactly
        # as ``doctor_remediation.continuation_spec`` keys it; the row's own children show it already exists
        jid = str(row.get("id"))
        tip = str((row.get("result") or {}).get("head_sha") or "")
        key = f"{dr.CONTINUATION_KEY_PREFIX}:{jid}:r1:{tip[:12]}"
        open_child = [
            c
            for c in (http.world.get(f"/v1/jobs?parent_job_id={jid}&limit=200") or {}).get("jobs", [])
            if c.get("idempotency_key") == key
        ]
        if open_child:
            return types.SimpleNamespace(status=dr.NO_CHANGE, cause="", detail="in flight", attempts=1), None
        spec = {
            "kind": "build:widget",
            "parent_job_id": jid,
            "head_branch": row.get("head_branch"),
            "repo": row.get("repo"),
            "idempotency_key": key,
        }
        if dry_run or not allow_submit:
            return types.SimpleNamespace(status="planned", cause="submit", detail="", attempts=1), spec
        submit(spec)
        return types.SimpleNamespace(status=dr.APPLIED, cause="submit", detail="", attempts=1), spec

    monkeypatch.setattr(dr, "continue_one", continue_one)
    row = {
        "id": "co-1",
        "kind": "build:widget",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/co-1",
        "result": {"head_sha": TIP},
    }

    def fresh():
        holder["state"] = kit.doctor_state()
        monkeypatch.setattr(doctor, "STATE", holder["state"])

    return kit.World([row]), {"_fresh_state": fresh}


def build_author_gap(monkeypatch, tmp_path, http):
    from hive.cp import author_gap
    from hive.workers import doctor
    from hive.workers import doctor_author_gap as gap

    monkeypatch.delenv("HIVE_CP_AUTHOR_GAP", raising=False)
    holder = {"state": kit.doctor_on(monkeypatch, http)}

    class GapRunner:
        """The core's Runner reduced to its dispatch: one fix job per (row, tip, attempt), keyed as the core keys it."""

        def valve(self):
            return {"open": 0, "today": 0}

        def _key(self, row):
            tip = str((row.get("result") or {}).get("head_sha") or "")
            return f"{gap.IDEMPOTENCY_PREFIX}:{row.get('id')}:{tip[:12]}:a1"

        def plan(self, row):
            children = (http.world.get(f"/v1/jobs?parent_job_id={row.get('id')}&limit=200") or {}).get("jobs", [])
            if any(c.get("idempotency_key") == self._key(row) for c in children):
                return {"action": gap.NONE, "detail": "fix in flight"}
            return {
                "action": author_gap.ACT_DISPATCH,
                "detail": "author gap",
                "spec": {"idempotency_key": self._key(row)},
            }

        def _execute(self, row, decision):
            spec = {
                "kind": "build:widget",
                "parent_job_id": row.get("id"),
                "repo": row.get("repo"),
                "head_branch": row.get("head_branch"),
                "idempotency_key": self._key(row),
            }
            code, body = doctor.submit_job_spec(spec)
            return body if code in (200, 201) else None

    monkeypatch.setattr(author_gap, "wire", lambda **_kw: GapRunner())
    monkeypatch.setattr(author_gap, "_decide_row", lambda runner, row, now: (runner.plan(row), ""))
    row = {
        "id": "ag-1",
        "kind": "build:widget",
        "status": "needs-review",
        "repo": "graeae-hive",
        "head_branch": "hv/ag-1",
        "base_branch": "main",
        "result": {"head_sha": TIP, "remote_verified": True, "commits": [{"sha": TIP}]},
    }

    def fresh():
        holder["state"] = kit.doctor_state()
        monkeypatch.setattr(doctor, "STATE", holder["state"])

    return kit.World([row]), {"_fresh_state": fresh}


def build_escalation(monkeypatch, tmp_path, http):
    """A review that sat 3.5 h (past the 3 h SLA, before rung 2 at 6 h): rung 1 asks for it on the next route."""
    monkeypatch.delenv("HIVE_HOST_CAPS_FILE", raising=False)
    monkeypatch.setenv("HIVE_CP_ESCALATION", "on")
    row = {
        "id": "esc-1",
        "kind": "author",
        "repo": "graeae-hive",
        "base_branch": "main",
        "status": "needs-review",
        "head_branch": "hv/esc-1",
        "head_sha": HEAD,
        "claimed_model": "deepseek-chat",
        "submitter": "operator",
        "result": {"head_sha": HEAD, "commits": [HEAD], "files_changed": ["hive/x.py"], "pushed": True},
    }

    def state(store):
        # the row entered awaiting_review 3.5 h ago (a new row would enter at the tick's own clock)
        conn = sqlite3.connect(store)
        try:
            conn.execute(
                "INSERT INTO lifecycle (job_id, state, entered_at, review_rounds, triage_class, updated_at) "
                "VALUES ('esc-1', 'awaiting_review', ?, 0, 'unknown', ?)",
                (kit.NOW - 3.5 * 3600.0, kit.NOW),
            )
            conn.commit()
        finally:
            conn.close()

    return kit.World([row], hosts=[_host("host-a")]), {"_state": state}


CASES: list[Case] = [
    Case("dlq_sweep", build_dlq_sweep, {("dl-resubmit", "resubmit_dead_letter"), ("dl-remove", "remove_dead_letter")}),
    Case("bus_retention", build_bus_retention),
    Case("disposition", build_disposition, {("stuck-1", "requeue_elsewhere")}),
    Case("placer", build_placer, {("q-arch", "offer")}),
    Case("pool_manager", build_pool_manager, {("c-temp", "reoffer")}),
    Case("verifier", build_verifier),
    Case("reviewer", build_reviewer),
    Case("merge_train", build_merge_train, {("m-1", "merge")}),
    Case("deployer", build_deployer, {("restart:host-a:svc-x", "restart_service")}),
    Case("triage", build_triage, {("t-1", "process_triage")}),
    Case("closure_sweep", build_closure_sweep, {("cl-1", "submit_strong_review")}),
    Case("continuation_sweep", build_continuation_sweep, {("co-1", "apply_continuation")}),
    Case("author_gap", build_author_gap, {("ag-1", "dispatch_fix")}),
    Case("escalation", build_escalation, {("esc-1", "submit_review")}),
]

#: (loop, endpoint) pairs whose replay safety rests on the store alone (plan 6.2's gap column).
STORE_ONLY: set[tuple[str, str]] = set()


def _case_ids(case: Case) -> str:
    return case.loop


@pytest.fixture
def harness(monkeypatch, tmp_path):
    monkeypatch.setenv(bus_client.ACTOR_URN_ENV, kit.ACTOR)
    for name in (bus_client.LIVE_COOLDOWN_ENV, live_executor.FAIL_COOLDOWN_ENV, "HIVE_CP_LIVE_EXCLUDE_REPOS"):
        monkeypatch.delenv(name, raising=False)
    return monkeypatch, tmp_path


def _prepare(case: Case, monkeypatch, tmp_path, http):
    world, inject = case.build(monkeypatch, tmp_path, http)
    case.config = inject.pop("_config", None)
    state = inject.pop("_state", None)
    case.fresh_state = inject.pop("_fresh_state", None)
    kit.allow_every_action(monkeypatch, case.loop, sorted(live_registry.HANDLERS.get(case.loop, {})))
    store = kit.new_store(tmp_path / "cp.db")
    kit.set_only_live(store, case.loop)
    for seed in (case.config, state):
        if seed is not None:
            seed(store)
    return world, inject, store


def test_every_known_loop_has_a_case():
    assert sorted(c.loop for c in CASES) == sorted(loops.KNOWN_LOOPS)


@pytest.mark.parametrize("case", CASES, ids=_case_ids)
def test_tick_twice_makes_no_second_effect(case, harness):
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        world, inject, store = _prepare(case, monkeypatch, tmp_path, http)
        before = world.copy()
        report1 = kit.run_tick(store, world, http, now=kit.NOW, **inject)
        executed = set(kit.live_executed(store, case.loop))
        assert world.effects, f"{case.loop}: the fixture took no live action: {kit.dump(store, case.loop)}"
        assert case.expect <= executed, (case.expect - executed, report1["loops"].get(case.loop))
        rows_after_1 = kit.decision_rows(store, case.loop)

        # tick 2: same now, the same bus answers tick 1 saw
        same = before.copy()
        report2 = kit.run_tick(store, same, http, now=kit.NOW, **inject)
        assert same.calls == [], f"{case.loop}: tick 2 wrote to the bus: {same.calls}"
        assert set(kit.live_executed(store, case.loop)) == executed, report2["loops"].get(case.loop)
        # every row tick 2 added is an observation or a stateful refusal, never a new action
        added = kit.decision_rows_since(store, case.loop, rows_after_1)
        acting = [r for r in added if not kit.is_settled(case.loop, r)]
        assert acting == [], f"{case.loop}: tick 2 recorded new actions: {acting}"
        # the decision log holds both ticks (the replay script's input); their effects may differ: a
        # sweep that reads its own executed set or the core's durable store decides ``already_decided``
        # or the next step instead, and the gates above prove no second action ran
        assert len(kit.logged_effects(store, case.loop)) >= 2

        # tick 3: past every cooldown, the bus shows tick 1's writes
        effects_1 = list(world.effects)
        report3 = kit.run_tick(store, world, http, now=kit.NOW + LATER, **inject)
        new = world.effects[len(effects_1) :]
        assert new == [], f"{case.loop}: tick 3 changed the bus again: {new} {report3['loops'].get(case.loop)}"


@pytest.mark.parametrize("case", CASES, ids=_case_ids)
def test_tick_twice_after_store_replace(case, harness):
    monkeypatch, tmp_path = harness
    with kit.HttpBus() as http:
        world, inject, store = _prepare(case, monkeypatch, tmp_path, http)
        before = world.copy()
        kit.run_tick(store, world, http, now=kit.NOW, **inject)
        assert world.effects

        # the container replaced with its state kept: the copied store acts exactly like the original
        replaced = kit.copy_store(store, tmp_path / "replaced.db")
        same = before.copy()
        kit.run_tick(replaced, same, http, now=kit.NOW, **inject)
        assert same.calls == [], f"{case.loop}: a replaced store wrote again: {same.calls}"

        # an EMPTY store against the bus tick 1 left: what recurs depends on the store alone
        empty = kit.new_store(tmp_path / "empty.db")
        kit.set_only_live(empty, case.loop)
        if case.config is not None:
            case.config(empty)  # configuration (lanes) is not the state under test; approvals are
        if case.fresh_state is not None:
            case.fresh_state()
        after = world.copy()
        kit.run_tick(empty, after, http, now=kit.NOW, **inject)
        recurring = {(case.loop, endpoint) for endpoint, _job, _what in after.effects}
        expected = {pair for pair in STORE_ONLY if pair[0] == case.loop}
        assert recurring <= expected, f"{case.loop}: store-only replay safety: {sorted(after.effects)}"


def test_the_world_refuses_what_the_bus_refuses():
    """The kit's own contract: a write the real bus refuses is refused here, and changes nothing."""
    world = kit.World([{"id": "q1", "status": "queued"}, {"id": "p1", "status": "needs-review", "result": {}}])
    with pytest.raises(bus_client.BusCallError):
        world.requeue("q1")
    world.submit_review("p1", "route-a")
    with pytest.raises(bus_client.BusCallError) as exc:
        world.submit_review("p1", "route-a")
    assert exc.value.detail == "review_exists"
    first = world.submit_job({"kind": "verify:x", "idempotency_key": "k1"})
    again = world.submit_job({"kind": "verify:x", "idempotency_key": "k1"})
    assert again["deduplicated"] is True and again["id"] == first["id"]
    assert [e[0] for e in world.effects] == ["submit_review", "submit_job"]
    # a write routed over HTTP with nothing to act on answers, it never drops the connection
    assert kit.HttpBus(world).route("POST", "/v1/admin/jobs/requeue", {}) == {"ok": []}


def test_a_restart_request_reaches_the_deployer(harness):
    """A bus row whose result asks for a restart becomes a ``restart_service`` decision in a real tick.

    ``verify_deploy.decide_restarts`` reads ``result.restart`` (HCP-03), and ``tick_async`` used to hand
    the deployer only its LIFECYCLE rows, whose facts carry no ``result``: the request was never seen.
    Found by this harness (S1), pinned as a strict xfail, fixed 2026-11-12 (plan question 15): the
    deployer reads restart requests off the tick's bus rows.
    """
    monkeypatch, tmp_path = harness
    case = Case("deployer", build_deployer)
    with kit.HttpBus() as http:
        world, inject, store = _prepare(case, monkeypatch, tmp_path, http)
        kit.run_tick(store, world, http, now=kit.NOW, **inject)
    assert any(row[2] == "restart_service" for row in kit.dump(store, "deployer"))
