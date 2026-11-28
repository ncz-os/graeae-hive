"""Replay the seat daemon's immutable range evidence through dispatch and reroute."""

import asyncio
import json
import subprocess
import time

import httpx
import pytest

import agent_bus
from hive import repos
from hive.bus import deps

AGY = "studio-agy-reviewer"
ACTOR = "urn:agent:claude-code:ops:fixture"


@pytest.fixture
def review_range(tmp_path, monkeypatch):
    def git(*args):
        return subprocess.check_output(["git", "-C", str(tmp_path), *args], text=True).strip()

    git("init", "-q", "-b", "main")
    git("config", "user.name", "Fixture")
    git("config", "user.email", "fixture@example.invalid")
    git("commit", "-q", "--allow-empty", "-m", "base")
    base = git("rev-parse", "HEAD")
    git("checkout", "-qb", "topic")
    (tmp_path / "large.txt").write_text("a" * 620000 + "\n")
    git("add", "large.txt")
    git("commit", "-qm", "delivered")
    head = git("rev-parse", "HEAD")
    size = len(
        subprocess.check_output(
            [
                "git",
                "-C",
                str(tmp_path),
                "diff",
                "--no-color",
                "-U5",
                base,
                head,
                "--",
                ".",
                ":(exclude)REVIEW_VERDICT_*.json",
                ":(exclude)review-verdict-*.json",
            ]
        )
    )
    monkeypatch.setattr(repos, "load_catalog", lambda: {"example": {"argonas_bare": str(tmp_path / ".git")}})
    failure = {
        "via": "seatreview",
        "driver": "agy",
        "reviewer_route": AGY,
        "diff_bytes": size,
        "error": f"seatreview: diff is {size} bytes, the agy seat takes 600000",
        "failure_reason": "report_dead",
        "dispatch_head": head,
        "reviewed_head": head,
        "merge_base": base,
        "branch_tip": head,
    }
    return git, head, failure


@pytest.mark.parametrize("backend", ["sqlite", "postgres"], indirect=True)
def test_dispatch_and_reroute_use_the_prior_seat_measurement(backend, monkeypatch, review_range):
    git, head, failure = review_range
    repo = backend.repo
    monkeypatch.setattr(deps, "_HIVE_REPO", repo)
    monkeypatch.setitem(agent_bus.app.dependency_overrides, deps.require_orchestrator_actor, lambda: ACTOR)
    monkeypatch.setenv("HIVE_REVIEW_INTENTS", "0")
    monkeypatch.delenv("HIVE_BUS_TOKEN", raising=False)
    now = time.time()

    async def write(tx, jid, parent, kind, status, result, pin):
        await tx.execute(
            "INSERT INTO jobs (id,parent_job_id,submitter_urn,kind,status,started_at,ended_at,repo,head_branch,base_branch,result,description,claimed_model,preferred_models,required_capabilities) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                jid,
                parent,
                ACTOR,
                kind,
                status,
                now - 4000,
                now - 3900 if status == "cancelled" else None,
                "example",
                "topic",
                "main",
                json.dumps(result),
                f"Review branch topic at HEAD {head} against main",
                "qwen38",
                json.dumps([pin]) if pin else None,
                json.dumps(["hard:review-seat:agy"]) if pin == AGY else None,
            ),
        )

    async def check():
        async with repo.connection() as tx:
            await write(
                tx,
                "parent",
                None,
                "build:work",
                "needs-review",
                {"head_sha": head, "commits": [head], "files_changed": ["docs/note.md"]},
                None,
            )
            await write(tx, "old", "parent", "review:build:work", "cancelled", failure, AGY)
            await tx.commit()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://test"
        ) as client:

            def request(jid, route=AGY):
                return {"job_id": jid, "reviewer_route": route, "reason": "test exact seat diff"}

            response = await client.post("/v1/admin/jobs/review", json=request("parent"))
            assert (response.status_code, response.headers.get("X-Review-Block-Reason")) == (
                409,
                "seat_diff_too_large",
            ), response.text
            alternate = await client.post("/v1/admin/jobs/review", json=request("parent", "cerberus-reviewer"))
            assert alternate.status_code == 200, alternate.text
            child = alternate.json()["review_job_id"]
            response = await client.post("/v1/admin/jobs/review-reroute", json=request(child))
            assert (response.status_code, response.json().get("detail")) == (409, "seat_diff_too_large"), response.text
            git("update-ref", "refs/heads/main", head)
            response = await client.post("/v1/admin/jobs/review-reroute", json=request(child))
            assert response.status_code == 200, response.text

    asyncio.run(check())


def test_both_planners_choose_another_seat_for_this_range(tmp_path, monkeypatch, review_range):
    from types import SimpleNamespace

    from hive import review_queue
    from hive.core.ids import uuidv7
    from hive.cp import routes, runner
    from hive.cp.store import cp_connection

    _, head, failure = review_range
    now = time.time() + 4000
    parent = {
        "id": "p",
        "kind": "build:work",
        "status": "needs-review",
        "repo": "example",
        "head_branch": "topic",
        "base_branch": "main",
        "claimed_model": "qwen38",
        "result": {"head_sha": head, "commits": [head], "files_changed": ["docs/x.md"]},
    }
    child = {
        **parent,
        "id": "old",
        "kind": "review:build:work",
        "parent_job_id": "p",
        "status": "cancelled",
        "result": failure,
        "preferred_models": [AGY],
        "required_capabilities": ["hard:review-seat:agy"],
        "description": f"Review branch topic at HEAD {head} against base main.",
    }
    row = {**parent, "job_id": "p", "state": "awaiting_review", "entered_at": now - 100, "head_sha": head}
    entries = [r for r in review_queue.load_roster() if r["id"] in (AGY, "studio-freebuff-reviewer")]
    roster = routes.routes_from_roster(entries, price_for=lambda _: None)
    caps = {"review-seat:agy", "review-seat:freebuff"}
    monkeypatch.setattr(routes, "routes_from_roster", lambda *a, **kw: roster)
    monkeypatch.setenv("HIVE_ROUTE_SELECT", "off")
    monkeypatch.setenv("HIVE_CP_REVIEW_POLICY", "off")
    monkeypatch.setenv("HIVE_CP_REVIEW_TIMERS", "off")

    def bus(jobs):
        return SimpleNamespace(rows=jobs, jobs_ok=True, live_seat_capabilities=lambda _: caps)

    async def submit(jobs):
        env = {"HIVE_BACKEND": "sqlite", "HIVE_CP_STORE": "file", "HIVE_CP_DB": str(tmp_path / "cp.db")}
        async with cp_connection(env) as tx:
            await runner.ensure_schema(tx)
            decisions, _ = await runner.decide_reviewer(tx, [row], now=now, bus=bus(jobs))
            return [d["inputs"]["route"] for d in decisions if d["action"] == "submit_review"]

    assert asyncio.run(submit([parent])) == [AGY]
    assert asyncio.run(submit([parent, child])) == ["studio-freebuff-reviewer"]
    queued = {**child, "id": uuidv7(), "status": "queued", "result": {}, "preferred_models": ["current-other"]}
    live = routes.gate_seat_routes(roster, caps)

    def repin(jobs, candidates):
        return [d["inputs"]["route"] for d in runner.reroute_stuck_reviews(bus(jobs), [row], candidates, now=now)]

    agy_only = [r for r in live if r.id == AGY]
    assert repin([parent, queued], agy_only) == [AGY]
    assert repin([parent, queued, child], agy_only) == []
    assert repin([parent, queued, child], live) == ["studio-freebuff-reviewer"]


def test_unknown_or_mismatched_evidence_does_not_read_git(review_range, monkeypatch):
    from hive.bus.domain import review_seat_size

    _, head, failure = review_range
    child = {
        "parent_job_id": "p",
        "repo": "example",
        "head_branch": "topic",
        "base_branch": "main",
        "kind": "review:work",
        "status": "failed",
        "result": failure,
        "preferred_models": [AGY],
        "required_capabilities": ["hard:review-seat:agy"],
    }

    def no_git(*args):
        pytest.fail("unrelated history must not cause a Git read")

    monkeypatch.setattr(review_seat_size, "_current_base", no_git)

    def known(c, cache=None):
        return review_seat_size.known_oversize("p", "example", "topic", "main", head, [c], cache)

    for field, value in [
        ("parent_job_id", "q"),
        ("base_branch", "old"),
        ("head_branch", "wrong"),
        ("repo", "other"),
        ("kind", "build:work"),
        ("status", "queued"),
        ("preferred_models", ["wrong"]),
        ("required_capabilities", []),
    ]:
        assert not known({**child, field: value})
    for field, value in [
        ("reviewed_head", "a" * 40),
        ("dispatch_head", ""),
        ("merge_base", "bad"),
        ("driver", "freebuff"),
        ("diff_bytes", True),
        ("error", "generic"),
    ]:
        assert not known({**child, "result": {**failure, field: value}})
    assert not known(child, dict.fromkeys(range(review_seat_size.MAX_RANGES_PER_TICK)))
    key = ("example", "topic", "main", head)
    assert known(child, {key: failure["merge_base"]})
    assert not known(child, {key: None})


def test_rewritten_delivery_changes_the_daemons_reviewed_tree(review_range):
    from hive.bus.domain import review_seat_size

    git, head, result = review_range
    child = {
        "parent_job_id": "p",
        "repo": "example",
        "head_branch": "topic",
        "base_branch": "main",
        "kind": "review:work",
        "status": "cancelled",
        "preferred_models": [AGY],
        "required_capabilities": ["hard:review-seat:agy"],
        "result": result,
    }

    def known():
        return review_seat_size.known_oversize("p", "example", "topic", "main", head, [child])

    assert known()
    git("commit", "--allow-empty", "-qm", "still descends from delivery")
    assert known()
    git("update-ref", "refs/heads/topic", result["merge_base"])
    assert not known()
    git("update-ref", "-d", "refs/heads/topic")
    assert not known()


def test_seat_recognizes_only_the_daemons_full_case_sensitive_pin():
    from hive.bus.domain import review_seat_size

    full = "ab" * 20
    assert review_seat_size.dispatch_head("Review topic at HEAD " + full + " against main") == full
    for text in [None, "at head " + full, "at HEAD " + full[:12], "at HEAD " + full * 2]:
        assert review_seat_size.dispatch_head(text) == ""
