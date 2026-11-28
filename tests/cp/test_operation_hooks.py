import asyncio
import io
import json
import sqlite3
import subprocess
import urllib.error
from types import SimpleNamespace

import aiosqlite
import pytest

from hive.cp import effect_journal, live_mergetrain, operation_context
from hive.cp.bus_client import HttpBusClient
from hive.cp.live_registry import Refused


def test_uncertain_restart_stays_held_after_reopening_store(tmp_path):
    path = tmp_path / "db"
    entry = {"job_id": "restart-request", "action": "restart_service"}
    actor = HttpBusClient("http://invalid", "tester")
    calls = []

    async def handler(crash):
        async with aiosqlite.connect(path) as cp, operation_context.dispatch(cp, actor, "deployer", entry, {}):
            key, prior = effect_journal.reserve_hook("restart", ["req", 3], {"host": "test-host"})
            if prior is None:
                calls.append("restart")
                if crash:
                    raise OSError("hook reply lost")
                effect_journal.finish_hook(key, {"ok": True})

    with pytest.raises(OSError):
        asyncio.run(handler(True))
    with pytest.raises(Refused, match="external_outcome_requires_reconciliation"):
        asyncio.run(handler(False))
    assert calls == ["restart"]


def test_native_git_lost_after_update_ref_recovers_only_the_prepared_target(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()

    def git(*args):
        return subprocess.check_output(["git", "-C", str(repo), *args], text=True).strip()

    git("init", "-q", "-b", "main")
    git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-q", "--allow-empty", "-m", "base")
    old = git("rev-parse", "HEAD")
    git("switch", "-q", "-c", "work")
    git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-q", "--allow-empty", "-m", "work")
    head = git("rev-parse", "HEAD")
    calls = []

    class Port:
        def current(self, repo, branch):
            return git("rev-parse", "refs/heads/" + branch)

        def is_ancestor(self, repo, left, right):
            return (
                subprocess.run(
                    ["git", "-C", str(tmp_path / "repo"), "merge-base", "--is-ancestor", left, right]
                ).returncode
                == 0
            )

        def suite_green(self, repo, sha):
            return True

        def secrets_clean(self, repo, old, head):
            return True

        def fast_forward(self, repo, target, head, old):
            calls.append((target, head, old))
            git("update-ref", "refs/heads/" + target, head, old)
            # A process crash skips the sender's ordinary exception cleanup.
            raise SystemExit("lost Git response after ref commit")

    monkeypatch.setattr(live_mergetrain, "get_port", lambda: Port())
    monkeypatch.setattr(live_mergetrain, "tiered_enabled", lambda: False)
    row = {"job_id": "j", "head_sha": head}
    entry = {
        "job_id": "j",
        "action": "merge",
        "inputs": {
            "repo": "project",
            "apply": True,
            "review_approved": True,
            "approved_by": "operator",
            "base_branch": "main",
        },
    }
    client = HttpBusClient("http://invalid", "tester")

    async def run():
        async with (
            aiosqlite.connect(tmp_path / "cp") as cp,
            operation_context.dispatch(cp, client, "merge_train", entry, row),
        ):
            return await live_mergetrain.merge(client, entry, row)

    with pytest.raises(SystemExit, match="lost Git"):
        asyncio.run(run())

    async def reconcile_without_planner():
        async with aiosqlite.connect(tmp_path / "cp") as cp:
            return await effect_journal.reconcile_git(cp)

    assert asyncio.run(reconcile_without_planner()) == {"queried": 1, "recovered": 1}
    assert asyncio.run(run())["reconciled"]
    assert len(calls) == 1 and git("rev-parse", "main") == head
    git("update-ref", "refs/heads/main", old, head)
    with pytest.raises(Refused, match="git_target_requires_reconciliation"):
        asyncio.run(run())
    assert len(calls) == 1


@pytest.mark.parametrize("executor", ["live", "sweep"])
def test_real_executor_persists_before_wiring_shipped_http_client(executor, tmp_path, monkeypatch):
    from hive.cp import live_executor, live_registry, runner, sweep_kit

    database = tmp_path / "cp.sqlite"
    seen = []

    def opener(req, timeout):
        if req.full_url.endswith("/v1/version"):
            return io.BytesIO(b'{"capabilities":{"cp_operations_apply":true}}')
        with sqlite3.connect(database) as read:
            persisted = read.execute("SELECT request_json,response_json FROM cp_effect_journal").fetchone()
        payload = json.loads(req.data)
        assert json.loads(persisted[0]) == payload and persisted[1] is None
        assert req.full_url == "http://test/v1/cp/operations/apply"
        seen.append(payload)
        return io.BytesIO(b'{"ok":["j"]}')

    client = HttpBusClient("http://test", "test", opener=opener)
    monkeypatch.setenv("HIVE_CP_OPERATIONS_APPLY", "1")
    monkeypatch.setenv("HIVE_CP_LIVE_ACTIONS", "requeue_elsewhere")
    verb = "requeue_elsewhere"
    row = {"id": "j", "status": "failed", "retry_count": 1}
    decision = sweep_kit.Decision(
        loop="disposition", rule="fixture", action=verb, row=row, effect=sweep_kit.Requeue(action=verb)
    )

    async def run():
        async with runner.sqlite_connection(str(database)) as conn:
            await runner.ensure_schema(conn)
            await conn.execute(
                "INSERT INTO loop_control (loop,mode,actions_per_hour,actions_in_window,updated_at) VALUES ('disposition','live',4,0,1)"
            )
            await conn.commit()
            if executor == "live":
                outcome = await live_executor.execute(
                    conn,
                    [decision.as_entry()],
                    loop="disposition",
                    client=client,
                    rows={"j": row},
                    budget=4,
                    used=0,
                    window_start=10,
                    now=10,
                    cooldown_s=0,
                )
                assert outcome["live_executed"] == 1, outcome
            else:
                await sweep_kit.record(
                    conn,
                    [decision],
                    now=10,
                    dry_run=False,
                    executor=sweep_kit.BusExecutor(client, {("disposition", verb): live_registry.requeue_elsewhere}),
                )
            assert len(seen) == 1
            async with conn.execute("SELECT response_json FROM cp_effect_journal WHERE kind='bus'") as cur:
                assert json.loads((await cur.fetchone())[0]) == {"ok": ["j"]}

    asyncio.run(run())


@pytest.mark.parametrize("path", ["fast_forward", "land_candidate", "auto_merge"])
def test_lost_git_cas_retries_against_new_tip(path, tmp_path, monkeypatch):
    from hive.cp import live_verifier

    old, newer, head = "1" * 40, "2" * 40, "3" * 40
    candidates = {old: "4" * 40, newer: "5" * 40}
    tip = old
    writes = []

    def land(repo, target, candidate, expected, **unused):
        nonlocal tip
        writes.append(expected)
        if len(writes) == 1:
            tip = newer
            raise live_mergetrain.MergeConflict("target advanced")
        assert expected == tip
        tip = candidate
        return candidate

    port = SimpleNamespace(
        current=lambda repo, branch: tip,
        is_ancestor=lambda repo, left, right: left in (old, newer) and right == head,
        ancestor_state=lambda repo, left, right: left == old and right == newer,
        suite_green=lambda *_: True,
        secrets_clean=lambda *_: True,
        merge_candidate=lambda repo, ref, base, branch_head, **kw: candidates[base],
        land_candidate=land,
        fast_forward=land,
        auto_merge=lambda repo, target, branch, candidate, expected, source: land(repo, target, candidate, expected),
        drop_candidate=lambda *_: None,
    )
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)
    monkeypatch.setattr(live_mergetrain, "tiered_enabled", lambda: False)
    monkeypatch.setattr(live_verifier, "suite_gap", lambda _: False)
    row = {"job_id": "j", "head_sha": head, "head_branch": "feature"}
    entry = {
        "job_id": "j",
        "action": "merge",
        "inputs": {
            "repo": "project",
            "apply": True,
            "review_approved": True,
            "approved_by": "operator",
            "base_branch": "main",
            "standing_approval": path == "auto_merge",
        },
    }
    client = HttpBusClient("http://invalid", "tester")

    async def run():
        async with (
            aiosqlite.connect(tmp_path / "cp") as cp,
            operation_context.dispatch(cp, client, "merge_train", entry, row),
        ):
            if path == "fast_forward":
                return await live_mergetrain.merge(client, entry, row)
            return await live_mergetrain._merged_tree(
                port,
                client,
                entry,
                row,
                repo="project",
                target="main",
                branch="feature",
                head=head,
                expected_old=tip,
                job_id="j",
            )

    with pytest.raises(Refused, match="cas_conflict"):
        asyncio.run(run())
    key = effect_journal.git_key("j", "project", "main", head)
    assert effect_journal.read(tmp_path / "cp", key) is None
    answer = asyncio.run(run())
    assert answer["sha"] == (head if path == "fast_forward" else candidates[newer])
    assert writes == [old, newer]
    assert effect_journal.read(tmp_path / "cp", key)[1] == answer


@pytest.mark.parametrize("candidate_in_target", [False, True, None])
def test_unanswered_preexisting_git_intent_requires_proof_before_retry(tmp_path, candidate_in_target):
    client = HttpBusClient("http://invalid", "tester")
    port = SimpleNamespace(
        current=lambda *_: "racing-tip",
        ancestor_state=lambda repo, left, right: True if left == "base" else candidate_in_target,
    )
    coords = ("j", "project", "main", "head")

    async def run():
        async with (
            aiosqlite.connect(tmp_path / "cp") as cp,
            operation_context.dispatch(cp, client, "merge_train", {}, {}),
        ):
            effect_journal.prepare_git(*coords, "base", "candidate", False, "source")
            if candidate_in_target is False:
                assert effect_journal.recover_git(port, *coords) is None
                effect_journal.prepare_git(*coords, "racing-tip", "new-candidate", False, "source")
            else:
                with pytest.raises(Refused, match="git_target_requires_reconciliation"):
                    effect_journal.recover_git(port, *coords)

    asyncio.run(run())


@pytest.mark.parametrize("flag,advertisement", [(False, True), (True, False), (True, "404"), (True, "malformed")])
def test_mixed_version_dispatch_uses_direct_review_and_guarded_requeue(monkeypatch, flag, advertisement):
    from hive.core.requeue import requeue_operation_id
    from hive.cp import live_registry, live_reviewer

    seen = []

    def opener(request, timeout):
        path = request.full_url.removeprefix("http://test")
        seen.append((request.get_method(), path))
        if path == "/v1/version":
            if advertisement == "404":
                raise urllib.error.HTTPError(request.full_url, 404, "old bus", {}, None)
            if advertisement == "malformed":
                return io.BytesIO(b'{"capabilities":"unknown"}')
            return io.BytesIO(json.dumps({"capabilities": {"cp_operations_apply": advertisement}}).encode())
        if path == "/v1/admin/jobs/review":
            assert "expected_head" not in json.loads(request.data)
            return io.BytesIO(b'{"review_job_id":"child"}')
        assert path == "/v1/admin/jobs/requeue/v2"
        body = json.loads(request.data)
        assert body["expected_status"] == "failed" and body["expected_retry_count"] == 0
        assert body["operation_id"] == requeue_operation_id("j", "failed", 0)
        return io.BytesIO(b'{"ok":["j"]}')

    client = HttpBusClient("http://test", "tester", opener=opener)
    if flag:
        monkeypatch.setenv("HIVE_CP_OPERATIONS_APPLY", "1")
    else:
        monkeypatch.delenv("HIVE_CP_OPERATIONS_APPLY", raising=False)
    entry = {
        "job_id": "j",
        "inputs": {"route": "review", "route_family": "openai", "authors": ["qwen38"], "delivered_head": "a" * 40},
    }
    row = {"id": "j", "status": "failed", "retry_count": 0}
    with operation_context.bind(None, client, "disposition", entry, row):
        assert asyncio.run(live_registry.requeue_elsewhere(client, entry, row))["ok"] == ["j"]
        assert asyncio.run(live_reviewer.submit_review(client, entry, row))["review_job_id"] == "child"
    assert seen == ([("GET", "/v1/version")] if flag else []) + [
        ("POST", "/v1/admin/jobs/requeue/v2"),
        ("POST", "/v1/admin/jobs/review"),
    ]


def test_advertisement_and_switch_are_required_per_use(monkeypatch):
    from hive.bus.routers import system
    from hive.core import doctor_core

    def opener(request, timeout):
        path = request.full_url.removeprefix("http://test")
        if path == "/v1/version":
            return io.BytesIO(json.dumps({"capabilities": system.capabilities()}).encode())
        if request.get_method() == "GET":
            return io.BytesIO(json.dumps({"id": "j", "path": path}).encode())
        return io.BytesIO(json.dumps({"path": path}).encode())

    client = HttpBusClient("http://test", "tester", opener=opener)
    with operation_context.bind(None, client, "disposition", {}, {}):
        monkeypatch.setenv("HIVE_CP_OPERATIONS_APPLY", "1")
        assert client.offer("j", ["test"], "")["path"] == "/v1/cp/operations/apply"
        state = operation_context.current.get()
        assert doctor_core.http_send("GET", "/v1/messages") == (200, {"id": "j", "path": "/v1/messages"})
        assert not state.observations
        doctor_core.http_send("GET", "/v1/jobs/j")
        assert state.observations["j"]["path"] == "/v1/jobs/j"
        monkeypatch.delenv("HIVE_CP_OPERATIONS_APPLY")
        assert client.offer("j", ["test"], "")["path"] == "/v1/admin/jobs/offer"


def test_deployer_releases_pre_action_refusals_but_records_partial_execution(monkeypatch, tmp_path):
    from hive.cp import deployer, live_deployer

    previous, target = "a" * 40, "b" * 40
    actor = {"approved_by": "first", "expires_at": 100}
    entry = {
        "job_id": live_deployer.approval_key(target, previous),
        "inputs": {"integrate_tip": target, "deployed_head": previous},
    }
    client = HttpBusClient("http://invalid", "tester")
    reports = iter(["refused", "aborted"])

    async def approval(*args):
        return actor

    monkeypatch.setattr(live_deployer, "approval", approval)
    monkeypatch.setattr(live_deployer, "now", lambda: 50)
    monkeypatch.setattr(live_deployer.verify_deploy, "deploy_window_open", lambda _: True)
    runner = SimpleNamespace(run=lambda *args, **kwargs: SimpleNamespace(ok=True, stdout=previous))
    monkeypatch.setattr(
        live_deployer, "get_runtime", lambda: SimpleNamespace(runner=runner, config=SimpleNamespace(checkout="fixture"))
    )
    monkeypatch.setattr(
        deployer,
        "run_deployer",
        lambda *args, **kw: deployer.DeployReport(next(reports), target, previous, reason="gate"),
    )

    async def run():
        async with (
            aiosqlite.connect(tmp_path / "cp") as cp,
            operation_context.dispatch(cp, client, "deployer", entry, {}),
        ):
            return await live_deployer.deploy(client, entry, {})

    with pytest.raises(Refused, match="gate"):
        asyncio.run(run())
    actor["approved_by"] = "second"
    with pytest.raises(RuntimeError, match="deployment aborted"):
        asyncio.run(run())
    with pytest.raises(Refused, match="deployment_requires_reconciliation"):
        asyncio.run(run())


@pytest.mark.parametrize("lost_reply", [True, False])
def test_saved_bus_operation_never_reissues_legacy_write(tmp_path, monkeypatch, lost_reply):
    from hive.cp.bus_client import BusCallError

    calls = []
    advertised = True

    def opener(request, timeout):
        if request.get_method() == "GET":
            return io.BytesIO(json.dumps({"capabilities": {"cp_operations_apply": advertised}}).encode())
        calls.append(request.full_url)
        if lost_reply:
            raise OSError("lost after commit")
        return io.BytesIO(b'{"ok":true}')

    client = HttpBusClient("http://test", "tester", opener=opener)
    monkeypatch.setenv("HIVE_CP_OPERATIONS_APPLY", "1")

    async def attempt():
        async with (
            aiosqlite.connect(tmp_path / "cp") as conn,
            operation_context.dispatch(conn, client, "placer", {"job_id": "j", "action": "offer"}, {}),
        ):
            return client.offer("j", ["test"], "fixture")

    if lost_reply:
        with pytest.raises(BusCallError, match="lost after commit"):
            asyncio.run(attempt())
    else:
        assert asyncio.run(attempt()) == {"ok": True}
    advertised = False
    for switch in ("1", "0"):
        monkeypatch.setenv("HIVE_CP_OPERATIONS_APPLY", switch)
        if lost_reply:
            with pytest.raises(BusCallError, match="requires_reconciliation"):
                asyncio.run(attempt())
        else:
            assert asyncio.run(attempt()) == {"ok": True}
    assert calls == ["http://test/v1/cp/operations/apply"]


def test_regenerated_candidate_at_unmoved_tip_waits_for_sender_then_retries(tmp_path):
    coords = ("j", "project", "main", "head", "old")
    client = HttpBusClient("http://invalid", "tester")
    port = SimpleNamespace(current=lambda *_: "old")

    async def run():
        async with (
            aiosqlite.connect(tmp_path / "cp") as conn,
            operation_context.dispatch(conn, client, "merge_train", {}, {}),
        ):
            with effect_journal.git_attempt(port, *coords, "first", False, "feature"):
                with (
                    pytest.raises(Refused, match="lane_candidate_busy"),
                    effect_journal.git_attempt(port, *coords, "racing", False, "feature"),
                ):
                    pytest.fail("another sender still owns this lane")
            # Simulate a sender exiting before its CAS, with a newly computed candidate on restart.
            with effect_journal.git_attempt(port, *coords, "regenerated", False, "feature"):
                intent, response = effect_journal.read(tmp_path / "cp", effect_journal.git_key(*coords[:4]))
                assert intent["candidate"] == "regenerated" and response is None

    asyncio.run(run())


def test_qualified_source_in_legacy_intent_blocks_false_standing_merge_receipt(tmp_path, monkeypatch):
    coords = ("j", "project", "main", "head")
    client = HttpBusClient("http://invalid", "tester")
    port = SimpleNamespace(current=lambda *_: "candidate", branch_exists=lambda repo, branch: branch == "feature")
    monkeypatch.setattr(live_mergetrain, "get_port", lambda: port)

    async def run():
        async with (
            aiosqlite.connect(tmp_path / "cp") as conn,
            operation_context.dispatch(conn, client, "merge_train", {}, {}),
        ):
            effect_journal.prepare_git(*coords, "base", "candidate", True, "refs/heads/feature")
            with pytest.raises(Refused, match="git_source_requires_reconciliation"):
                effect_journal.recover_git(port, *coords)
            assert await effect_journal.reconcile_git(conn) == {"queried": 1, "recovered": 0}

    asyncio.run(run())
