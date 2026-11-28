"""Automatic review submission binds the CP observation, child brief, and durable receipt."""

import json
import subprocess
import time

import httpx
import pytest

import agent_bus
from hive import repos
from hive.bus import deps
from hive.bus.domain import review_dispatch, review_preflight
from hive.cp import bus_client, operation_context

PATH = "/v1/admin/jobs/review-at-head"
ACTOR = "urn:agent:claude-code:fixture:review"
FIRST = "a" * 40
SECOND = FIRST[:12] + "b" * 28


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("stranded", [False, True], ids=["stored-delivery", "catalog-tip"])
def test_stale_pin_rejected_then_current_receipt_replays(backend, tmp_path, monkeypatch, stranded):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: ACTOR)
    monkeypatch.setenv("HIVE_CP_DB", str(tmp_path / "cp.sqlite"))
    monkeypatch.setenv("HIVE_REVIEW_INTENTS", "1")
    tip = SECOND if stranded else FIRST
    monkeypatch.setattr(review_preflight, "branch_tip", lambda *_: tip)
    monkeypatch.setenv("HIVE_SHARED_SECRET", "fixture")
    result = {"head_sha": FIRST, "commits": [FIRST], "files_changed": ["file"]}
    if stranded:
        result.update(finalizer={"status": "skipped_codex_delivery"}, codex_delivery={"delivered": False})

    async def scenario():
        async with repo.connection() as tx:
            await repo.submit_job(
                tx,
                id="parent",
                status="needs-review",
                kind="build:work",
                submitter_urn=ACTOR,
                repo="sample",
                head_branch="topic",
                base_branch="main",
                started_at=time.time(),
                result_json=json.dumps(result),
                claimed_model="qwen38",
            )
            await tx.commit()
        client = bus_client.HttpBusClient("http://fixture", ACTOR)
        row = {"job_id": "parent", "head_branch": "topic", "repo": "sample"}

        def envelope(head, previous=""):
            inputs = {
                "delivered_head": head,
                "review_child": previous,
                "review_child_status": "failed" if previous else "",
            }
            entry = {"job_id": "parent", "action": "submit_review", "inputs": inputs}
            with operation_context.bind(None, client, "reviewer", entry, row):
                return operation_context.current.get().envelope(
                    PATH,
                    {
                        "job_id": "parent",
                        "reviewer_route": "studio-freebuff-reviewer",
                        "expected_head": head,
                        "automatic": True,
                    },
                )

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://fixture"
        ) as http:
            headers = {"X-Hive-Token": "fixture"}
            stale, current = envelope(FIRST if stranded else SECOND), envelope(tip)
            assert stale["decision"] != current["decision"]
            refusal = await http.post("/v1/cp/operations/apply", json=stale, headers=headers)
            assert (refusal.status_code, refusal.json().get("detail")) == (409, "review_head_mismatch")
            async with repo.connection() as tx:
                async with tx.execute("SELECT status, result FROM jobs WHERE id='parent'") as cur:
                    status, stored = await cur.fetchone()
                    assert status == "needs-review" and json.loads(stored) == result
                for table in ("review_intents", "review_intent_children", "job_requeue_receipts"):
                    async with tx.execute("SELECT count(*) FROM " + table) as cur:
                        assert (await cur.fetchone())[0] == 0
                async with tx.execute("SELECT count(*) FROM jobs WHERE parent_job_id='parent'") as cur:
                    assert (await cur.fetchone())[0] == 0
            accepted = await http.post("/v1/cp/operations/apply", json=current, headers=headers)
            assert accepted.status_code == 200, accepted.text
            answer = accepted.json()
            assert answer["review_head_sha"] == tip
            child = answer["review_job_id"]
            async with repo.connection() as tx:
                async with tx.execute("SELECT description FROM jobs WHERE id=?", (child,)) as cur:
                    assert f"at HEAD {tip} against base main." in (await cur.fetchone())[0]
                await tx.execute("UPDATE jobs SET status='failed',ended_at=? WHERE id=?", (time.time(), child))
                await tx.commit()
            replay = await http.post("/v1/cp/operations/apply", json=current, headers=headers)
            assert replay.status_code == 200 and replay.json() == answer
            retry = envelope(tip, previous=child)
            assert retry["decision"] != current["decision"]
            again = await http.post("/v1/cp/operations/apply", json=retry, headers=headers)
            assert again.status_code == 200, again.text
            assert again.json()["review_job_id"] != child and again.json()["review_head_sha"] == tip

    backend.run(scenario())


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("wrong", ["head", "base"])
def test_existing_child_for_wrong_range_rolls_back(backend, tmp_path, monkeypatch, wrong):
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: ACTOR)
    monkeypatch.setenv("HIVE_CP_DB", str(tmp_path / "cp.sqlite"))
    monkeypatch.setenv("HIVE_REVIEW_INTENTS", "1")
    monkeypatch.setenv("HIVE_SHARED_SECRET", "fixture")
    result = {"head_sha": SECOND, "commits": [SECOND], "files_changed": ["file"]}

    async def scenario():
        shared = dict(submitter_urn=ACTOR, repo="sample", head_branch="topic", base_branch="main", started_at=1)
        async with repo.connection() as tx:
            await repo.submit_job(
                tx,
                id="parent",
                status="needs-review",
                kind="build:work",
                result_json=json.dumps(result),
                claimed_model="qwen38",
                **shared,
            )
            # Historical DONE row may contain a verdict for the requested head while its brief
            # was pinned elsewhere. Returning it as the new dispatch would certify a different input.
            await repo.submit_job(
                tx,
                id="old",
                parent_job_id="parent",
                status="done",
                kind="review:build:work",
                description=review_dispatch._review_range_brief(
                    "topic", FIRST if wrong == "head" else SECOND, "other" if wrong == "base" else "main"
                ),
                result_json=json.dumps({"verdict": {"verdict": "approve", "head": SECOND}}),
                **{**shared, "base_branch": "other" if wrong == "base" else "main"},
            )
            await tx.commit()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://fixture"
        ) as http:
            res = await http.post(
                PATH,
                headers={"X-Hive-Token": "fixture"},
                json={
                    "job_id": "parent",
                    "reviewer_route": "studio-freebuff-reviewer",
                    "expected_head": SECOND,
                },
            )
            assert (res.status_code, res.json().get("detail")) == (409, "review_head_mismatch")
            async with repo.connection() as tx, tx.execute("SELECT result FROM jobs WHERE id='parent'") as cur:
                assert json.loads((await cur.fetchone())[0]) == result

    backend.run(scenario())


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("actual", ["empty", "committed-empty", "changed-base", "unrelated-child"])
def test_no_chunks_needs_matching_current_git_range(backend, tmp_path, monkeypatch, actual):
    def git(*args):
        return subprocess.check_output(["git", "-C", str(tmp_path), *args], text=True).strip()

    git("init", "-qb", "main")
    git("config", "user.name", "Fixture")
    git("config", "user.email", "fixture@example.invalid")
    git("commit", "--allow-empty", "-qm", "base")
    base = git("rev-parse", "HEAD")
    git("switch", "-qc", "topic")
    (tmp_path / "file").write_text("real change")
    git("add", "file")
    git("commit", "-qm", "work")
    tip = git("rev-parse", "HEAD")
    # The first review compared the topic to a target already containing it.
    git("branch", "-f", "main", tip)
    if actual == "changed-base":
        git("branch", "-f", "main", base)
    monkeypatch.setattr(
        repos, "load_catalog", lambda: {"sample": {"clone_nfs": str(tmp_path / ".git"), "default_branch": "main"}}
    )
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: ACTOR)
    monkeypatch.setenv("HIVE_CP_DB", str(tmp_path / "cp.sqlite"))
    monkeypatch.setenv("HIVE_SHARED_SECRET", "fixture")
    monkeypatch.setenv("HIVE_REVIEW_INTENTS", "1")
    shared = dict(submitter_urn=ACTOR, repo="sample", head_branch="topic", base_branch="main", started_at=1)
    result = {"head_sha": tip, "commits": [tip], "files_changed": ["file"]}

    async def scenario():
        async with repo.connection() as tx:
            await repo.submit_job(
                tx,
                id="parent",
                status="needs-review",
                kind="build:work",
                result_json=json.dumps(result),
                claimed_model="qwen38",
                **shared,
            )
            await repo.submit_job(
                tx,
                id="old",
                parent_job_id="parent",
                status="cancelled",
                kind="review:build:work",
                description=review_dispatch._review_range_brief(
                    "topic", base if actual == "unrelated-child" else tip, "main"
                ),
                result_json=json.dumps({"error": "review incomplete: no review chunks were generated (empty diff)"}),
                **shared,
            )
            await tx.commit()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://fixture"
        ) as http:
            body = {"job_id": "parent", "reviewer_route": "studio-freebuff-reviewer", "expected_head": tip}
            headers = {"X-Hive-Token": "fixture"}
            if actual == "committed-empty":
                action = {"decision": "a" * 64, "step": "submit", "path": PATH, "body": body}
                res = await http.post("/v1/cp/operations/apply", headers=headers, json=action)
                assert res.status_code == 200 and res.json() == {
                    "ok": False,
                    "job_id": "parent",
                    "review_head_sha": tip,
                    "reason": "empty_diff_closed",
                }
                assert (await http.post("/v1/cp/operations/apply", headers=headers, json=action)).json() == res.json()
            else:
                res = await http.post(PATH, headers=headers, json=body)
            async with repo.connection() as tx, tx.execute("SELECT status,result FROM jobs WHERE id='parent'") as cur:
                status, stored = await cur.fetchone()
            if actual in {"empty", "committed-empty"}:
                if actual == "empty":
                    assert res.status_code == 409 and res.headers["X-Review-Block-Reason"] == "empty_diff_closed"
                assert status == "done"
                closure = json.loads(stored)["closure_evidence"]
                assert (closure["head_sha"], closure["base_sha"], closure["diff_bytes"]) == (tip, tip, 0)
            else:
                assert res.status_code == 200 and res.json()["review_head_sha"] == tip
                assert status == "needs-review" and "closure_evidence" not in json.loads(stored)

    backend.run(scenario())


@pytest.mark.parametrize("response", ["legacy-404", "unknown-operation", "absent-sha", "wrong-sha", "closed"])
def test_cp_does_not_fallback_or_accept_unconfirmed_review(response):
    import asyncio
    import io
    import urllib.error

    from hive.cp import live_registry, live_reviewer

    seen = []

    def opener(request, timeout):
        seen.append(request)
        if response in ("legacy-404", "unknown-operation"):
            detail = "Not Found" if response == "legacy-404" else "unsupported_operation_path"
            code = 404 if response == "legacy-404" else 422
            raise urllib.error.HTTPError(
                request.full_url, code, "", {}, io.BytesIO(json.dumps({"detail": detail}).encode())
            )
        payload = {"review_job_id": "old"}
        if response == "wrong-sha":
            payload["review_head_sha"] = SECOND
        if response == "closed":
            payload = {"ok": False, "reason": "empty_diff_closed", "review_head_sha": FIRST, "job_id": "parent"}
        return io.BytesIO(json.dumps(payload).encode())

    cp = bus_client.HttpBusClient("http://fixture", ACTOR, opener=opener)
    inputs = {"authors": ["qwen38"], "route": "review", "route_family": "openai", "delivered_head": FIRST}
    entry = {"job_id": "parent", "inputs": inputs}
    reason = {
        "legacy-404": "review_pin_protocol_unavailable",
        "unknown-operation": "review_pin_protocol_unavailable",
        "closed": "not_reviewable:empty_diff_closed",
    }.get(response, "review_head_unconfirmed")
    with pytest.raises(live_registry.Refused, match=reason):
        asyncio.run(live_reviewer.submit_review(cp, entry, {}))
    assert len(seen) == 1 and seen[0].full_url.endswith(PATH)
    assert json.loads(seen[0].data)["expected_head"] == FIRST


@pytest.mark.parametrize("loop", ["reviewer", "escalation"])
def test_route_or_terminal_child_changes_review_operation(loop):
    cp = bus_client.HttpBusClient("http://fixture", ACTOR)

    def operation(head, route, child="", status=""):
        inputs = {"delivered_head": head, "route": route, "review_child": child, "review_child_status": status}
        entry = {"job_id": "parent", "action": "submit_review", "inputs": inputs}
        with operation_context.bind(None, cp, loop, entry, {"head_sha": FIRST}):
            return operation_context.current.get().identity

    first = operation(FIRST, "route1")
    assert first == operation(FIRST, "route1")
    assert first != operation(SECOND, "route1")
    assert first != operation(FIRST, "route2")
    assert first != operation(FIRST, "route1", "previous", "failed")
    assert first == operation(FIRST, "route1", "active", "running")


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
def test_direct_pinned_submit_holds_parent_revision_until_commit(backend, tmp_path, monkeypatch):
    import asyncio

    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: ACTOR)
    monkeypatch.setenv("HIVE_CP_DB", str(tmp_path / "cp.sqlite"))
    monkeypatch.setenv("HIVE_SHARED_SECRET", "fixture")
    monkeypatch.setenv("HIVE_REVIEW_INTENTS", "0")

    async def scenario():
        async with repo.connection() as tx:
            await repo.submit_job(
                tx,
                id="parent",
                kind="build:work",
                submitter_urn=ACTOR,
                status="needs-review",
                started_at=1,
                repo="sample",
                head_branch="topic",
                base_branch="main",
                claimed_model="qwen38",
                result_json=json.dumps({"head_sha": FIRST, "commits": [FIRST], "files_changed": ["a"]}),
            )
            await tx.commit()
        read_parent, finish = asyncio.Event(), asyncio.Event()
        original = review_dispatch.evidence_reviewer_model

        async def pause_after_parent_read(*args, **kwargs):
            read_parent.set()
            await asyncio.wait_for(finish.wait(), 10)
            return await original(*args, **kwargs)

        monkeypatch.setattr(review_dispatch, "evidence_reviewer_model", pause_after_parent_read)
        new_result = json.dumps({"head_sha": SECOND, "commits": [SECOND], "files_changed": ["b"]})
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://fixture"
        ) as http:
            submit = asyncio.create_task(
                http.post(
                    PATH,
                    headers={"X-Hive-Token": "fixture"},
                    json={
                        "job_id": "parent",
                        "reviewer_route": "studio-freebuff-reviewer",
                        "expected_head": FIRST,
                    },
                )
            )
            try:
                await asyncio.wait_for(read_parent.wait(), 10)
                async with repo.connection() as concurrent:
                    if backend.name == "postgres":
                        await concurrent.execute("SET LOCAL lock_timeout='60ms'")
                    else:
                        await concurrent.execute("PRAGMA busy_timeout=60")
                    with pytest.raises(Exception, match="lock timeout|database is locked"):
                        await concurrent.execute("UPDATE jobs SET result=? WHERE id='parent'", (new_result,))
                    await concurrent.rollback()
            finally:
                finish.set()
                response = await submit
            assert response.status_code == 200 and response.json()["review_head_sha"] == FIRST
            async with repo.connection() as tx:
                await tx.execute("UPDATE jobs SET result=? WHERE id='parent'", (new_result,))
                await tx.commit()

    backend.run(scenario())
