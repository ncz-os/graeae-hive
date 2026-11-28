"""Run a CP-requested verification through the bus and the separately shipped worker."""

import asyncio
import os
import socket
import subprocess
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest


def git(directory, *args):
    return subprocess.check_output(["git", "-C", directory, *args], text=True, stderr=subprocess.PIPE).strip()


def commit_suite(seed, count):
    witness = seed.parent / "tested-commits"
    setup = (
        "import subprocess\nfrom pathlib import Path\n\n"
        "def setup_module():\n"
        "    checkout = Path(__file__).resolve().parent\n"
        f"    assert checkout.is_relative_to(Path({str(seed.parent / 'jobs')!r}).resolve())\n"
        "    commit = subprocess.check_output(['git', '-C', checkout, 'rev-parse', 'HEAD'], text=True).strip()\n"
        f"    with Path({str(witness)!r}).open('a') as log:\n"
        "        print(commit, file=log)\n\n"
    )
    (seed / "test_sample.py").write_text(setup + "".join(f"def test_{i}():\n    assert True\n\n" for i in range(count)))
    git(seed, "add", "test_sample.py")
    git(seed, "commit", "-qm", "fixture")
    git(seed, "push", "-q", "origin", "HEAD")
    return git(seed, "rev-parse", "HEAD")


def worker_process(checkout, actor, remote, job_id):
    sys.path.insert(0, checkout)
    import hive_worker as worker

    worker._urn = actor
    worker.resolve_repo_url = lambda job: remote
    worker.private_remote_failure = lambda *_: None
    worker._VERIFY_SUITES["fixture"] = [("sample", [sys.executable, "-m", "pytest", "-q"])]
    code, job = worker._http("POST", "/v1/jobs/next?agent_urn=" + actor)
    assert code == 200 and job["id"] == job_id, (code, job)
    worker._run_job_inner(job)


@pytest.mark.parametrize("backend", ["sqlite"], indirect=True)
@pytest.mark.parametrize("measured_base", [None, "c" * 40, "b" * 40], ids=["missing", "advanced-tip", "pinned"])
def test_completion_patch_checks_persisted_verify_pair(backend, monkeypatch, measured_base):
    import httpx

    import agent_bus
    from hive.bus import deps

    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    head, base = "a" * 40, "b" * 40
    job_id = backend.uid()

    async def run():
        async with repo.connection() as tx:
            await repo.submit_job(
                tx,
                id=job_id,
                kind="verify:fixture",
                submitter_urn="urn:agent:system:fixture:cp",
                status="running",
                started_at=1,
                description=f"Verify the delivered change\nVERIFY_COMMITS_V1 {head} {base}",
            )
            await tx.commit()
        result = {"head_sha": head, "tests_head": {"passed": 2}, "tests_base": {"passed": 1}, "verdict": "pass"}
        if measured_base is not None:
            result["base_sha"] = measured_base
        transport = httpx.ASGITransport(app=agent_bus.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://fixture") as client:
            path = f"/v1/jobs/{job_id}"
            response = await client.patch(path, json={"status": "done", "result": result})
            view = await client.get(path)
            view.raise_for_status()
            job = view.json()
        if measured_base == base:
            assert response.status_code == 200, response.text
            assert job["status"] == "done" and job["result"]["tests_head"] == {"passed": 2}
        else:
            assert response.status_code == 409, response.text
            assert response.json()["reason"] == "verify_pin_mismatch"
            assert job["status"] == "failed" and job["result"]["failure_reason"] == "verify_pin_mismatch"
            assert {"tests_head", "tests_base", "verdict"}.isdisjoint(job["result"])

    backend.run(run())


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("legacy_worker", [False, True], ids=["pinned-worker", "pre-pin-worker"])
def test_worker_measures_the_requested_target_after_branch_advances(backend, tmp_path, monkeypatch, legacy_worker):
    import httpx
    import uvicorn

    import agent_bus
    from hive.bus import deps
    from hive.cp import bus_client, live_verifier

    checkout_var = "HIVE_LEGACY_VERIFY_WORKER_CHECKOUT" if legacy_worker else "HIVE_WORKER_CONTRACT_CHECKOUT"
    checkout = os.environ.get(checkout_var)
    if not checkout:
        pytest.skip(f"set {checkout_var} to the corresponding worker checkout")
    assert (Path(checkout) / "hive_worker.py").is_file()
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_SHARED_SECRET", "contract")
    monkeypatch.setenv("HIVE_BUS_TOKEN", "contract")
    kinds = tmp_path / "verification.json"
    kinds.write_text('{"repos":{"fixture":{"kind":"python"}}}')
    monkeypatch.setenv("HIVE_VERIFICATION_KINDS_FILE", str(kinds))
    remote, seed = tmp_path / "upstream.git", tmp_path / "seed"
    git(tmp_path, "init", "--quiet", "--bare", "-b", "main", str(remote))
    git(tmp_path, "clone", "--quiet", str(remote), str(seed))
    git(seed, "config", "user.name", "Fixture")
    git(seed, "config", "user.email", "fixture@example.invalid")
    base = commit_suite(seed, 1)
    git(seed, "switch", "-qc", "feature")
    head = commit_suite(seed, 2)

    async def exercise(url):
        async with httpx.AsyncClient(base_url=url, trust_env=False) as client:

            async def register(kind):
                reply = await client.post(
                    "/v1/agents/register",
                    json={
                        "kind": kind,
                        "host": "verify-fixture",
                        "capabilities": ["git", "python", "verified-git-delivery"],
                    },
                )
                reply.raise_for_status()
                return reply.json()["urn"]

            operator = await register("human")
            worker = await register("zeroclaw")
            parent = str(uuid.uuid4())
            async with backend.repo.connection() as tx:
                await backend.repo.submit_job(
                    tx,
                    id=parent,
                    kind="build",
                    status="needs-review",
                    repo="fixture",
                    project="fixture",
                    head_branch="feature",
                    base_branch="main",
                    started_at=1,
                    submitter_urn=operator,
                )
            row = {
                "job_id": parent,
                "repo": "fixture",
                "head_branch": "feature",
                "base_branch": "main",
                "verification_target_branch": "main",
                "target_sha": base,
                "delivered_head": head,
                "state": "needs-review",
            }
            snapshot = SimpleNamespace(
                hosts_ok=True, host_rows=lambda **_: [{"host": "verify-fixture"}], bus_job_rows=[]
            )
            entries, reason = live_verifier.decide_verifier(
                [row], now=time.time(), bus=snapshot, ledger=live_verifier.verify_ledger.Ledger([], time.time())
            )
            assert reason is None and len(entries) == 1 and entries[0]["action"] == "submit_verification"
            entry = entries[0]
            cp = bus_client.HttpBusClient(url, operator)
            child = await asyncio.to_thread(lambda: asyncio.run(live_verifier.submit_verification(cp, entry, row)))
            git(seed, "switch", "-q", "main")
            newer = commit_suite(seed, 3)
            env = {
                "HOME": str(tmp_path),
                "TMPDIR": str(tmp_path),
                "PATH": os.environ["PATH"],
                "WORKSPACE_ROOT": str(tmp_path / "jobs"),
                "AGENT_HOST": "verify-fixture",
                "HIVE_URL": url,
                "WORKER_KIND": "zeroclaw",
                "HIVE_SHARED_SECRET": "contract",
                "HIVE_BUS_TOKEN": "contract",
                "GIT_CONFIG_NOSYSTEM": "1",
                "PYTHONDONTWRITEBYTECODE": "1",
                "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1",
            }
            peer = await asyncio.to_thread(
                subprocess.run,
                [sys.executable, __file__, checkout, worker, str(remote), child["id"]],
                env=env,
                cwd=tmp_path,
                text=True,
                capture_output=True,
                timeout=70,
            )
            assert peer.returncode == 0, peer.stdout + peer.stderr
            view = await client.get("/v1/jobs/" + child["id"])
            view.raise_for_status()
            stored = view.json()
            tested = (tmp_path / "tested-commits").read_text().splitlines()
            assert tested == [newer if legacy_worker else base, head]
            assert stored["base_branch"] == "main"
            result = stored["result"]
            if legacy_worker:
                assert stored["status"] == "failed", (result, peer.stdout)
                assert result["failure_reason"] == "verify_pin_mismatch"
                assert "tests_base" not in result and "tests_head" not in result
                observed = live_verifier.verify_ledger._observe(stored)
                assert (observed["head_sha"], observed["target_sha"]) == (head, base)
                assert observed["infra"] and observed["status"] == "failed"
            else:
                assert stored["status"] == "done", (result, peer.stdout)
                assert (result["base_sha"], result["head_sha"]) == (base, head)
                assert (result["tests_base"]["passed"], result["tests_head"]["passed"]) == (1, 2)
            assert git(remote, "rev-parse", "main", "feature").splitlines() == [newer, head]

    async def run():
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            server = uvicorn.Server(uvicorn.Config(agent_bus.app, lifespan="off", log_level="error", access_log=False))
            serving = asyncio.create_task(server.serve(sockets=[listener]))
            try:
                async with asyncio.timeout(10):
                    while not server.started:
                        await asyncio.sleep(0.01)
                await exercise(f"http://127.0.0.1:{listener.getsockname()[1]}")
            finally:
                server.should_exit = True
                await serving

    backend.run(run())


if __name__ == "__main__":
    worker_process(*sys.argv[1:])
