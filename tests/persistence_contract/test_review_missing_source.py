"""A confirmed missing source must recover on the same commit before an automatic review is retried."""

import json
import subprocess
import time

import httpx
import pytest

import agent_bus
from hive import repos
from hive.bus import deps
from hive.bus.domain import review_dispatch, review_intent

AGY = "studio-agy-reviewer"
ACTOR = "urn:agent:claude-code:ops:fixture"


def old_child(head, *, at=None):
    return {
        "parent_job_id": "parent",
        "kind": "review:build:work",
        "status": "cancelled",
        "repo": "sample",
        "head_branch": "topic",
        "base_branch": "main",
        "description": f"READ-ONLY review. Do not modify any file, branch, or commit. Review branch topic at HEAD {head} against base main. Return structured verdict JSON.",
        "ended_at": time.time() if at is None else at,
        "preferred_models": [AGY],
        "required_capabilities": ["hard:review-seat:agy"],
        "result": {
            "via": "seatreview",
            "driver": "agy",
            "reviewer_route": AGY,
            "failure_reason": "report_dead",
            "error": "seatreview: diff host: fatal: couldn't find remote ref refs/heads/topic\nfatal: the remote end hung up unexpectedly",
        },
    }


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
@pytest.mark.parametrize("retry", ["restored", "new_delivery", "operator"])
def test_automatic_redispatch_waits_for_missing_ref_and_resumes(backend, tmp_path, monkeypatch, retry):
    def git(*args):
        return subprocess.check_output(["git", "-C", str(tmp_path), *args], text=True).strip()

    git("init", "-q", "-b", "main")
    git("config", "user.name", "Fixture")
    git("config", "user.email", "fixture@example.invalid")
    git("commit", "-qm", "base", "--allow-empty")
    git("switch", "-qc", "topic")
    (tmp_path / "note.txt").write_text("delivered change\n")
    git("add", "note.txt")
    git("commit", "-qm", "delivered")
    head = git("rev-parse", "HEAD")
    key = ("sample", "sample", "topic", head)
    monkeypatch.setattr(
        repos, "load_catalog", lambda: {"sample": {"clone_nfs": str(tmp_path / ".git"), "default_branch": "main"}}
    )
    monkeypatch.setenv("HIVE_CP_DB", str(tmp_path / "cp.sqlite"))
    monkeypatch.setenv("HIVE_REVIEW_INTENTS", "1")
    monkeypatch.setenv("HIVE_REVIEW_PREFLIGHT", "1")
    monkeypatch.setattr(deps, "_HIVE_REPO", backend.repo)
    monkeypatch.setenv("HIVE_SHARED_SECRET", "fixture-bus")

    async def run():
        repo = backend.repo
        # A previous ready gate must not hide a subsequent deletion of the same branch.
        await review_intent.prepare(repo, key, "main")
        async with repo.connection() as tx:
            async with tx.execute("SELECT gate_state FROM review_intents WHERE " + review_intent.KEY, key) as cursor:
                assert (await cursor.fetchone())[0] == "ready"
        git("switch", "-q", "main")
        git("branch", "-D", "topic")
        child = old_child(head)
        parent_result = {"head_sha": head, "commits": [head], "files_changed": ["note.txt"], "worktree_clean": True}
        async with repo.connection() as tx:
            shared = dict(
                submitter_urn=ACTOR,
                started_at=child["ended_at"] - 5,
                repo="sample",
                head_branch="topic",
                base_branch="main",
            )
            await repo.submit_job(
                tx,
                **shared,
                id="parent",
                kind="build:work",
                status="needs-review",
                result_json=json.dumps(parent_result),
                claimed_model="qwen38",
            )
            await repo.submit_job(
                tx,
                **shared,
                id="old",
                parent_job_id="parent",
                kind=child["kind"],
                status=child["status"],
                description=child["description"],
                ended_at=child["ended_at"],
                preferred_models_json=json.dumps(child["preferred_models"]),
                required_capabilities_json=json.dumps(child["required_capabilities"]),
                result_json=json.dumps(child["result"]),
            )
            if retry == "operator":
                # Ready records written by older buses have no measurement timestamp.
                await tx.execute("UPDATE review_intents SET gate_evidence='{}' WHERE " + review_intent.KEY, key)
            await tx.commit()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://fixture.invalid"
        ) as client:
            registered = await client.post(
                "/v1/agents/register",
                json={"kind": "system", "host": "fixture-cp", "status": "online"},
                headers={"X-Hive-Token": "fixture-bus"},
            )
            assert registered.status_code == 200, registered.text
            headers = {"X-Hive-Actor": registered.json()["urn"], "X-Hive-Token": "fixture-bus"}

            async def submit(automatic=True):
                return await client.post(
                    "/v1/admin/jobs/review",
                    headers=headers,
                    json={"job_id": "parent", "reviewer_route": "studio-freebuff-reviewer", "automatic": automatic},
                )

            unauthenticated = await client.post(
                "/v1/admin/jobs/review",
                json={"job_id": "parent", "reviewer_route": "studio-freebuff-reviewer", "automatic": False},
            )
            assert unauthenticated.status_code == 401
            refused = await submit()
            assert refused.status_code == 409, refused.text
            for due in await review_intent.due_keys(repo, time.time()):
                await review_intent.probe(repo, due)
            await review_intent.resume_dispatches(repo)
            still_missing = await submit()
            assert still_missing.status_code == 409, still_missing.text
            async with repo.connection() as tx:
                async with tx.execute(
                    "SELECT gate_state,gate_evidence FROM review_intents WHERE " + review_intent.KEY, key
                ) as cursor:
                    state, evidence = await cursor.fetchone()
                assert state == "branch_missing" and json.loads(evidence)["missing_ref"] == "refs/heads/topic"
                async with tx.execute("SELECT COUNT(*) FROM jobs WHERE parent_job_id='parent'") as cursor:
                    assert (await cursor.fetchone())[0] == 1
            assert key not in await review_intent.due_keys(repo, time.time())
            if retry == "operator":
                # The authenticated operator's explicit route keeps its established override.
                result = await submit(automatic=False)
            else:
                git("switch", "-qc", "topic", head)
                (tmp_path / "note.txt").write_text("a different delivery\n")
                git("commit", "-qam", "different delivery")
                moved = git("rev-parse", "HEAD")
                await review_intent.refresh_ref_gate(repo, key)
                assert (await submit()).status_code == 409
                async with repo.connection() as tx:
                    async with tx.execute(
                        "SELECT gate_state FROM review_intents WHERE " + review_intent.KEY, key
                    ) as cursor:
                        assert (await cursor.fetchone())[0] == "head_moved"
                if retry == "restored":
                    git("switch", "-q", "main")
                    git("branch", "-f", "topic", head)
                    # The real service waits for its next bounded re-probe interval.
                    monkeypatch.setattr(review_intent, "FORCED_REPROBE_INTERVAL", 0)
                    await review_intent.refresh_ref_gate(repo, key)
                else:
                    head_result = dict(parent_result, head_sha=moved, commits=[moved])
                    async with repo.connection() as tx:
                        await tx.execute("UPDATE jobs SET result=? WHERE id='parent'", (json.dumps(head_result),))
                        await tx.commit()
                result = await submit()
            assert result.status_code == 200, result.text
            child_id = result.json()["review_job_id"]
            async with repo.connection() as tx:
                async with tx.execute(
                    "SELECT description,preferred_models FROM jobs WHERE id=?", (child_id,)
                ) as cursor:
                    description, routes = await cursor.fetchone()
                assert (moved if retry == "new_delivery" else head) in description
                assert json.loads(routes) == ["studio-freebuff-reviewer"]
                assert ("Operator-pinned route" in description) == (retry == "operator")
            assert (await submit()).status_code == 409

    backend.run(run())


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("parent_job_id", "elsewhere"),
        ("repo", "other"),
        ("head_branch", "topic-v2"),
        ("base_branch", "release"),
        ("preferred_models", ["studio-freebuff-reviewer"]),
        ("required_capabilities", []),
        ("status", "done"),
        ("description", "A source file quotes " + old_child("a" * 40)["description"]),
        ("description", old_child("b" * 40)["description"]),
        ("result.via", "build"),
        ("result.driver", "other"),
        ("result.reviewed_head", "b" * 40),
        ("result.dispatch_head", "b" * 40),
        ("result.head_sha", "b" * 40),
        ("result.failure_reason", "timeout"),
        ("result.reviewer_route", "studio-freebuff-reviewer"),
        ("result.error", "seatreview: diff host: fatal: couldn't find remote ref refs/heads/topic-v2"),
        ("result.error", "seatreview: diff host: fatal: couldn't find remote ref refs/heads/main"),
        ("result.error", "seatreview: diff host: fatal: unable to access origin: Connection timed out"),
        ("result.error", "Quoted: " + old_child("a" * 40)["result"]["error"]),
        ("result.error", old_child("a" * 40)["result"]["error"] + "\na source file says this"),
        ("ended_at", float("nan")),
        ("ended_at", True),
        ("ended_at", 11),
    ],
)
def test_unrelated_or_unbound_failures_never_trigger_missing_source(field, value):
    key = ("sample", "sample", "topic", "a" * 40)
    child = old_child(key[3], at=10)
    section, _, name = field.partition(".")
    if name:
        child[section][name] = value
    else:
        child[section] = value
    assert review_dispatch._missing_source_reported_at([child], "parent", key, "main", 10) is None


def test_branch_with_regex_metacharacters_is_matched_literally():
    key = ("sample", "sample", "hv/a+b.v2", "a" * 40)
    child = old_child(key[3], at=10)
    branch = key[2]
    child["head_branch"] = branch
    child["description"] = child["description"].replace("topic", branch)
    child["result"]["error"] = child["result"]["error"].replace("topic", branch)
    assert review_dispatch._missing_source_reported_at([child], "parent", key, "main", 10) == 10
    child["result"]["error"] = child["result"]["error"].replace(branch, "hv/aaabXv2")
    assert review_dispatch._missing_source_reported_at([child], "parent", key, "main", 10) is None
