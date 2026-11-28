"""Run an actual companion worker against the forge's ASGI API and isolated SQL backend.

Set HIVE_WORKER_CONTRACT_CHECKOUT to the companion checkout to run this contract.
The child process isolates the two different hive packages. Its HTTP requests are
relayed to ASGI over pipes. Provider responses and the private Git remote are fixtures.
"""

import asyncio
import io
import json
import os
import subprocess
import sys
import time
import uuid
from dataclasses import replace
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit

import pytest


def git(cwd, *args):
    return subprocess.check_output(["git", "-C", str(cwd), *args], text=True, stderr=subprocess.PIPE).strip()


def peer(checkout, scenario):
    sys.path.insert(0, checkout)
    import hive_worker as worker

    from hive.engine import budgeted_review

    job = json.loads(sys.stdin.readline())
    root = Path(os.environ["TMPDIR"])
    provider = job.pop("fixture_provider")
    head = job.pop("fixture_head")
    actor = job.pop("fixture_actor")
    remote = job.pop("fixture_remote")
    worker._urn = actor
    worker._current_job_id = job["id"]
    worker._budgeted_credit_keys.update(worker.take_budgeted_credit_keys())
    worker.WORKSPACE_ROOT = str(root / "workspaces")
    worker.resolve_repo_url = lambda _: remote
    worker.private_remote_failure = lambda *_: None
    worker._force_workspace_origin = lambda *_: None
    profile = worker.budgeted_job_profile(job)
    assert worker.budgeted_review_job_ready(job) and profile.provider == provider

    def wire(method, path, body, headers):
        print("FORGE_REQUEST " + json.dumps([method, path, body, headers]), flush=True)
        code, result = json.loads(sys.stdin.readline())
        return code, result

    worker._http = lambda method, path, body, timeout: wire(method, path, body, {})
    calls = []

    def post(url, headers, body, timeout):
        if url.startswith(worker.HIVE_URL + "/v1/slots/budget/"):
            path = url.removeprefix(worker.HIVE_URL)
            response = wire("POST", path, body, headers)
            if scenario == "lost-start" and path.endswith("/start"):
                assert response[0] == 200
                return 0, {}
            return response
        assert url == profile.endpoint and body["model"] == profile.model
        assert head in body["messages"][-1]["content"] and "+x = 2" in body["messages"][-1]["content"]
        calls.append(url)
        if scenario == "lost-provider":
            return 0, {}
        review = json.dumps({"head_sha": head, "verdict": "approve", "summary": "Fixture review", "findings": []})
        if provider == "anthropic-credit":
            return 200, {
                "type": "message",
                "role": "assistant",
                "model": profile.model,
                "stop_reason": "end_turn",
                "content": [{"type": "text", "text": review}],
                "usage": {"input_tokens": 18, "output_tokens": 7},
            }
        return 200, {
            "model": "o3-2025-04-16",
            "choices": [{"finish_reason": "stop", "message": {"role": "assistant", "content": review}}],
            "usage": {"prompt_tokens": 18, "completion_tokens": 7},
        }

    budgeted_review.post_json = post
    worker._run_job_inner(job)
    print("FORGE_RESULT " + json.dumps(calls), flush=True)


async def run_peer(client, checkout, root, job, scenario, key):
    root.mkdir()
    # No fleet credentials or external service configuration is inherited by this worker.
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(root),
        "TMPDIR": str(root),
        "AGENT_HOST": "studio",
        "PYTHONDONTWRITEBYTECODE": "1",
        "HIVE_URL": "http://fixture.invalid",
        "WORKER_KIND": "zeroclaw",
        "HIVE_REVIEW_ENGINE": "on",
        "HIVE_ENGINE_KEY_FILE": str(key),
        "HIVE_SHARED_SECRET": "fixture-bus",
        "HIVE_BUDGETED_ANTHROPIC_REVIEW": "1",
        "HIVE_BUDGETED_OPENAI_REVIEW": "1",
        "HIVE_BUDGETED_ANTHROPIC_API_KEY": "fixture",
        "HIVE_BUDGETED_OPENAI_API_KEY": "fixture",
    }
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-u",
        __file__,
        str(checkout),
        scenario,
        env=env,
        cwd=root,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    trace, output, calls = [], [], None
    try:
        proc.stdin.write((json.dumps(job) + "\n").encode())
        async with asyncio.timeout(35):
            while raw := await proc.stdout.readline():
                line = raw.decode().rstrip()
                if line.startswith("FORGE_REQUEST "):
                    method, path, body, headers = json.loads(line.removeprefix("FORGE_REQUEST "))
                    assert path == "/v1/jobs/" + job["id"] or path.startswith("/v1/slots/budget/")
                    answer = await client.request(method, path, json=body, headers=headers)
                    trace.append((path, body, answer.status_code, answer.json()))
                    proc.stdin.write(json.dumps([answer.status_code, answer.json()]).encode() + b"\n")
                    await proc.stdin.drain()
                elif line.startswith("FORGE_RESULT "):
                    calls = json.loads(line.removeprefix("FORGE_RESULT "))
                else:
                    output.append(line)
            assert await proc.wait() == 0 and calls is not None, (output[-10:], trace)
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    return trace, calls


async def automatic_child(client, parent, actor, provider, cap, stale_head):
    """Drive the CP picker/handler/client and bus /next with one eligible live credit transport."""
    from hive import review_policy, review_queue
    from hive.cp import bus_client, live_registry, live_reviewer, reviewer, routes

    registered = await client.post(
        "/v1/agents/register", json={"kind": "system", "host": "fixture-cp", "status": "online"}
    )
    assert registered.status_code == 200, registered.text
    orchestrator = registered.json()["urn"]
    roster = [routes.route_from_roster(entry, price_for=lambda _: None) for entry in review_queue.load_roster()]
    # Exhaust the other available workers; keep the complete production roster in the pick.
    roster = [r if r.provider == provider else replace(r, in_flight=r.concurrency) for r in roster]
    eligible = routes.gate_seat_routes(roster, [cap.removeprefix("hard:")])
    reasons = {}
    route = reviewer.pick_route(
        eligible,
        authors=["qwen38"],
        now=time.time(),
        repo=parent["repo"],
        tier=review_policy.tier_of(parent),
        job_id=parent["id"],
        jobs=[parent],
        automatic=True,
        reasons=reasons,
    )
    assert route and route.provider == provider, reasons
    loop = asyncio.get_running_loop()

    def opener(request, timeout):
        path = urlsplit(request.full_url).path
        assert path == "/v1/admin/jobs/review-bounded" and request.get_method() == "POST"
        body = json.loads(request.data)
        assert body["automatic"] is True and body["reviewer_route"] == route.id
        request_coro = client.post(path, json=body, headers=dict(request.header_items()))
        response = asyncio.run_coroutine_threadsafe(request_coro, loop).result(timeout)
        if response.is_error:
            raise HTTPError(
                request.full_url,
                response.status_code,
                response.reason_phrase,
                response.headers,
                io.BytesIO(response.content),
            )
        return io.BytesIO(response.content)

    cp = bus_client.HttpBusClient("http://fixture.invalid", orchestrator, opener=opener)
    decision = {
        "job_id": parent["id"],
        "inputs": {
            "delivered_head": parent["result"]["head_sha"],
            "route": route.id,
            "route_launch": route.launch,
            "route_family": route.family,
            "authors": ["qwen38"],
        },
        "reasons": ["qualified review"],
    }
    stale = {**decision, "inputs": {**decision["inputs"], "delivered_head": stale_head}}
    with pytest.raises(live_registry.Refused, match="review_head_mismatch"):
        await asyncio.to_thread(lambda: asyncio.run(live_reviewer.submit_review(cp, stale, parent)))
    children = await client.get("/v1/jobs", params={"parent_job_id": parent["id"]})
    assert children.status_code == 200 and children.json()["total"] == 0

    dispatched = await asyncio.to_thread(lambda: asyncio.run(live_reviewer.submit_review(cp, decision, parent)))
    ordinary = await client.post(
        "/v1/agents/register",
        json={
            "kind": "zeroclaw",
            "host": "studio",
            "status": "online",
            "capabilities": ["verified-git-delivery", "python", "git"],
        },
    )
    assert ordinary.status_code == 200 and ordinary.json()["urn"] != actor
    refused = await client.post("/v1/jobs/next", params={"agent_urn": ordinary.json()["urn"]})
    assert refused.status_code == 204, refused.text
    picked = await client.post("/v1/jobs/next", params={"agent_urn": actor})
    assert picked.status_code == 200, (picked.status_code, picked.text, picked.headers)
    child = picked.json()
    assert child["id"] == dispatched["review_job_id"] and child["parent_job_id"] == parent["id"]
    assert cap in child["required_capabilities"] and child["preferred_models"] == [route.model]
    assert child["description"].startswith(review_policy.AUTO_REVIEW_BRIEF)
    return child


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize(
    "provider,model,cap",
    [
        ("anthropic-credit", "claude-sonnet-5-5", "hard:budgeted-review-anthropic"),
        ("openai-api-credit", "o3", "hard:budgeted-review-openai"),
    ],
)
@pytest.mark.parametrize("scenario", ["automatic", "refresh", "lost-start", "lost-provider"])
def test_signed_worker_and_forge_budget_interoperate(backend, tmp_path, monkeypatch, provider, model, cap, scenario):
    checkout = os.environ.get("HIVE_WORKER_CONTRACT_CHECKOUT")
    if not checkout:
        pytest.skip("HIVE_WORKER_CONTRACT_CHECKOUT not configured")
    assert (Path(checkout) / "hive_worker.py").is_file()
    import httpx

    import agent_bus
    from hive.bus import deps
    from hive.engine import envelope

    remote, seed = tmp_path / "fixture.git", tmp_path / "seed"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(remote))
    git(tmp_path, "clone", "-q", str(remote), str(seed))
    git(seed, "config", "user.name", "Fixture")
    git(seed, "config", "user.email", "fixture@example.invalid")
    for n in (1, 2):
        if n == 2:
            git(seed, "checkout", "-qb", "hv/feature")
        (seed / "a.py").write_text(f"x = {n}\n")
        git(seed, "add", "a.py")
        git(seed, "commit", "-qm", "fixture")
        git(seed, "push", "-q", "origin", "HEAD")
    head = git(seed, "rev-parse", "HEAD")
    key = tmp_path / "studio.key"
    key.write_bytes(b"k" * 32)
    key.chmod(0o600)
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_SHARED_SECRET", "fixture-bus")
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    monkeypatch.setenv("HIVE_BUS_TOKEN", "fixture-bus")
    monkeypatch.setenv("HIVE_ENGINE_KEYS_DIR", str(tmp_path))
    monkeypatch.setenv("HIVE_ENGINE_GATE", "enforce")
    monkeypatch.setenv("HIVE_ENGINE_GATE_STATS", str(tmp_path / "gate-stats.json"))
    monkeypatch.setenv("HIVE_ENGINE_GATE_LOG", str(tmp_path / "gate.log"))
    if scenario == "automatic":
        from hive.core.provider_manifest import DEFAULT_PATH

        monkeypatch.setenv("HIVE_ROUTE_SELECT", "on")
        monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "on")
        monkeypatch.setenv("HIVE_MODEL_STRENGTH", str(Path(__file__).parents[1] / "fixtures" / "model-strength.json"))
        monkeypatch.setenv("HIVE_PROVIDER_MANIFEST", str(DEFAULT_PATH))

    async def run():
        child, parent = str(uuid.uuid4()), str(uuid.uuid4())
        now = int(time.time())
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://fixture.invalid"
        ) as client:
            reg = await client.post(
                "/v1/agents/register",
                json={
                    "kind": "zeroclaw",
                    "host": "studio",
                    "status": "online",
                    "capabilities": [cap.removeprefix("hard:"), "verified-git-delivery", "git", "python"],
                },
                headers={"X-Hive-Token": "fixture-bus"},
            )
            assert reg.status_code == 200, reg.text
            actor = reg.json()["urn"]
            job = {
                "id": child,
                "parent_job_id": parent,
                "kind": "review:build:zeroclaw",
                "repo": "fixture",
                "head_branch": "hv/feature",
                "base_branch": "main",
                "required_capabilities": [cap],
                "preferred_models": [model],
                "description": f"Review at HEAD {head} against base main.",
                "fixture_provider": provider,
                "fixture_actor": actor,
                "fixture_head": head,
                "fixture_remote": str(remote),
            }
            parent_result = {
                "auto_review_job_id": child,
                "head_sha": head,
                "author_model": "qwen38",
                "complexity": "heavy",
                "models": {"author": "qwen38"},
                "files_changed": ["hive/bus/budget.py"],
            }
            if scenario == "automatic":
                del parent_result["auto_review_job_id"]
                parent_result.update(
                    commits=[head],
                    worktree_clean=True,
                    remote_verified=True,
                    files_changed=["a.py"],
                    pushed=True,
                    remote_sha=head,
                    complexity="heavy" if provider == "openai-api-credit" else "standard",
                )
            async with backend.repo.connection() as tx:
                await tx.execute(
                    "INSERT INTO jobs(id,kind,submitter_urn,status,repo,claimed_model,started_at,result,head_branch,base_branch) "
                    "VALUES(?,'build:zeroclaw',?,'needs-review','fixture','qwen38',?,?,'hv/feature','main')",
                    (parent, actor, now, json.dumps(parent_result)),
                )
                if scenario != "automatic":
                    await tx.execute(
                        "INSERT INTO jobs(id,kind,submitter_urn,status,repo,parent_job_id,started_at,claimed_at,"
                        "claimed_by,claim_lease_expires_at,required_capabilities,preferred_models,description) "
                        "VALUES(?,?,?,'claimed','fixture',?,?,?,?,?,?,?,?)",
                        (
                            child,
                            job["kind"],
                            actor,
                            parent,
                            now,
                            now,
                            actor,
                            now + 900,
                            json.dumps([cap]),
                            json.dumps([model]),
                            job["description"],
                        ),
                    )
                await tx.execute(
                    "INSERT INTO hive_budget_limits(account,period,begins_at,ends_at,cap_micro) "
                    "VALUES(?,'credit',?,?,?)",
                    (provider, now - 60, now + 600, 0 if scenario == "refresh" else 70_000_000),
                )
                await tx.commit()
            expected_branch_tip = head
            if scenario == "automatic":
                row = {
                    "id": parent,
                    "repo": "fixture",
                    "kind": "build:zeroclaw",
                    "head_branch": "hv/feature",
                    "base_branch": "main",
                    "status": "needs-review",
                    "claimed_model": "qwen38",
                    "result": parent_result,
                }
                claimed = await automatic_child(client, row, actor, provider, cap, git(seed, "rev-parse", "HEAD^"))
                child = claimed["id"]
                job = {**claimed, **{k: v for k, v in job.items() if k.startswith("fixture_")}}
                # A second author push after the claim must not change what the paid worker reviews.
                (seed / "a.py").write_text("x = 3\n")
                git(seed, "commit", "-qam", "fixture follow-up")
                git(seed, "push", "-q", "origin", "HEAD")
                expected_branch_tip = git(seed, "rev-parse", "HEAD")
            if scenario == "refresh":
                parked, calls = await run_peer(client, checkout, tmp_path / "unfunded", job, "unfunded", key)
                assert calls == [] and parked[1][2] == 409 and parked[-1][1]["status"] == "queued", parked
                # Simulate an operator refreshing this credit and the scheduler's next real claim.
                async with backend.repo.connection() as tx:
                    await tx.execute("UPDATE hive_budget_limits SET cap_micro=70000000 WHERE account=?", (provider,))
                    await tx.execute(
                        "UPDATE jobs SET status='claimed',claimed_by=?,claimed_at=?,claim_lease_expires_at=? WHERE id=?",
                        (actor, now + 1, now + 900, child),
                    )
                    await tx.commit()
            trace, calls = await run_peer(client, checkout, tmp_path / "attempt", job, scenario, key)
            assert trace[0][1]["claimed_provider"] == provider and trace[0][1]["claimed_model"] == model, trace
            assert trace[1][0].endswith("/reserve") and trace[1][2] == 200, trace
            assert trace[2][0].endswith("/start") and trace[2][2] == 200, trace
            assert trace[-1][2] == 200, trace
            async with backend.repo.connection() as tx:
                async with tx.execute(
                    "SELECT state,amount_micro,used_in,used_out FROM hive_budget_calls WHERE job_id=?", (child,)
                ) as cur:
                    ledger = await cur.fetchall()
            assert len(ledger) == 1
            state, amount, inputs, outputs = ledger[0]
            if scenario == "lost-start":
                assert calls == [] and state == "started" and trace[-1][1]["status"] == "queued"
                reply = await client.post(
                    trace[2][0], json={}, headers={"X-Hive-Actor": actor, "X-Hive-Token": "fixture-bus"}
                )
                assert reply.status_code == 409
            elif scenario == "lost-provider":
                assert len(calls) == 1 and state == "uncertain" and amount == trace[1][3]["reserved_micro"]
                assert trace[-1][1]["status"] == "failed"
            else:
                assert len(calls) == 1 and state == "settled" and (inputs, outputs) == (18, 7)
                assert amount == (106 if provider == "anthropic-credit" else 92)
                result = trace[-1][1]["result"]
                assert trace[-1][1]["status"] == "done" and result["remote_verified"]
                envelope.validate(result["review_envelope"], key.read_bytes(), expect_head=head)
                assert result["remote_sha"] in git(remote, "show-ref", "--heads")
                assert git(remote, "rev-parse", result["remote_sha"] + "^") == head
                async with backend.repo.connection() as tx:
                    async with tx.execute(
                        "SELECT status,claimed_provider,claimed_model,required_capabilities,result FROM jobs WHERE id=?",
                        (child,),
                    ) as cur:
                        status, claimant_provider, claimant_model, caps, raw = await cur.fetchone()
                stored = json.loads(raw)
                check = stored["review_envelope_check"]
                assert check["signed"] and check["valid"] and check["model"] == model, check
                assert check["expected_head"] == check["envelope_head"] == head
                from hive.cp import runner

                child_row = {
                    "status": status,
                    "claimed_provider": claimant_provider,
                    "claimed_model": claimant_model,
                    "required_capabilities": json.loads(caps),
                    "result": stored,
                }
                parent_row = {"claimed_model": "qwen38", "result": parent_result}
                monkeypatch.setenv("HIVE_ENGINE_GATE", "off")
                assert runner.child_review_marker(parent_row, child_row, delivered=head) == "approved_mergeable"
                assert runner.child_review_marker(parent_row, child_row, delivered=head[:12]) is None
                assert runner.approve_models_at_head(parent_row, [child_row], head=head) == [model]
            if scenario.startswith("lost-"):
                # A fresh claim and attempt UUID still cannot purchase another review after an ambiguous call.
                async with backend.repo.connection() as tx:
                    await tx.execute(
                        "UPDATE jobs SET status='claimed',claimed_by=?,claimed_at=?,claim_lease_expires_at=? WHERE id=?",
                        (actor, now + 2, now + 900, child),
                    )
                    await tx.commit()
                parked, retried = await run_peer(client, checkout, tmp_path / "reclaim", job, "retry", key)
                assert not retried and parked[1][2] == 409 and parked[-1][1]["status"] == "queued", parked
            assert git(remote, "rev-parse", "hv/feature") == expected_branch_tip

    backend.run(run())


if __name__ == "__main__":
    peer(*sys.argv[1:])
