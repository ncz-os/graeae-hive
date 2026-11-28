"""Truncated strong reviews, terminal states and review capacity (operator 2026-11-02 "Fix").

Live board 2026-11-03T02:23Z (tests/fixtures/doctor_trunc_terminal_live_20261103.json):

* Four rows read ``strong_review_failed``; every one was a ``finish_reason=length``
  reply (Muse x3, DeepSeek x1). Replaying the doctor's own request showed why:
  ``completion_tokens 8192, reasoning_tokens 8190`` (Muse) and ``8192 / 8192``
  (DeepSeek) -- the reasoning ate the whole 8192-token cap and the content was
  EMPTY. The one "repair" call re-sent the same cap, so it truncated too. The
  same request with max_tokens 24576 (Muse, 12562 used) and 32768 (DeepSeek,
  26969 used) answered a valid verdict.
* 01a19e1b-929d (a ``followup:`` row) got TWO doctor fixes on the same head 22 s
  apart (qwen38, then mimo) and then ``no_fixer_available`` forever: the
  author gap ignored its own ``followup:`` fix children, so it never saw the
  first fix in flight, never adopted the delivered one, and the ladder above
  rung 2 was empty (MiniMax tight, DeepSeek peak, Codex gate off) with no
  deadline and no decision.
* 01a19873-2191 (31.5 h, the backlog_age alarm): 29 h ``healthy_row`` while no
  strong review existed for its delivered head, then ``no blocking finding``,
  then a grind fix that delivered nothing and a ``stall`` -- the row never
  reached a human although nothing moved its head for a day.
"""

from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

os.environ.setdefault("HIVE_BUS_TOKEN", "test-bus-token")

import pytest

from hive import review_queue as rq
from hive.workers import doctor_author_gap as ag
from hive.workers import doctor_closure as dc
from hive.workers import doctor_remediation as dr
from hive.workers import doctor_review as rv
from hive.workers import route_breaker as rb
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

FIXTURE = Path(__file__).parent / "tests" / "fixtures" / "doctor_trunc_terminal_live_20261103.json"
LIVE = json.loads(FIXTURE.read_text(encoding="utf-8"))
NOW = 1_793_672_630.0  # the board read, 2026-11-03T02:23:50Z


@pytest.fixture(autouse=True)
def table_only(monkeypatch):
    monkeypatch.setitem(sys.modules, "provenance", None)
    monkeypatch.setitem(sys.modules, "hive.llm_roles", None)
    rq._family_of_cached.cache_clear()
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)
    monkeypatch.setattr(dr, "RECENT_PROVIDER_LIMITS", {})
    monkeypatch.setattr(rv, "_peak", lambda now: False)
    monkeypatch.setattr(ag, "ENABLED", True)
    monkeypatch.setattr(ag, "DRY_RUN", False)
    yield
    rq._family_of_cached.cache_clear()


class Clock:
    def __init__(self, t=NOW):
        self.t = float(t)

    def __call__(self):
        return self.t


def live_row(prefix: str) -> dict:
    return copy.deepcopy(next(r for r in LIVE["rows"] if r["id"].startswith(prefix)))


def reply(name: str) -> dict:
    return copy.deepcopy(LIVE["replies"][name]["payload"])


# ── a scripted reviewer on loopback (raw provider payloads) ────────────────


class Server:
    def __init__(self):
        self.script: list = []
        self.requests: list[dict] = []
        srv = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                return None

            def do_POST(self):  # noqa: N802
                body = json.loads(self.rfile.read(int(self.headers["content-length"])))
                srv.requests.append(body)
                action = srv.script.pop(0) if srv.script else {"status": 500}
                if callable(action):
                    action = action(body)
                if "status" in action:
                    self.send_response(action["status"])
                    self.send_header("content-length", "0")
                    self.end_headers()
                    return
                data = json.dumps(action["payload"]).encode()
                self.send_response(200)
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def route(self, rid, model, family, **over):
        return {
            "id": rid,
            "model": model,
            "family": family,
            "base_url": f"http://127.0.0.1:{self.httpd.server_address[1]}/{rid}/v1",
            "api_key_env": None,
            "kind": "openai",
            "max_concurrent": 1,
            "phases": ["review"],
            **over,
        }

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


@pytest.fixture
def server():
    s = Server()
    yield s
    s.close()


def ok_payload(model, head, verdict="approve", findings=None):
    content = json.dumps({"verdict": verdict, "reviewed_head": head, "findings": findings or []})
    return {
        "model": model,
        "choices": [{"message": {"content": content}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 1000, "completion_tokens": 500},
    }


def call(server, r, head, **kw):
    return rv.review_on_route(
        r,
        rv.profile_for(r),
        f"Head sha (echo it as reviewed_head): {head}\n",
        head,
        urlopen=urllib.request.urlopen,
        clock=Clock(),
        env={},
        **kw,
    )


# ── 1. truncated strong reviews ─────────────────────────────────────────────


def test_the_live_muse_truncation_is_classified_with_its_token_use(server):
    """The real reply: empty content, finish_reason=length, 8190 of 8192 tokens spent reasoning."""
    live = LIVE["replies"]["muse_truncated"]
    r = server.route("meta-muse", "muse-spark-1.3-contributor", "meta")
    server.script = [{"payload": reply("muse_truncated")}]
    got = rv.chat(
        r, rv.profile_for(r), [{"role": "user", "content": "x"}], urlopen=urllib.request.urlopen, clock=Clock()
    )
    assert not got.ok and got.error == rv.TRUNCATED and got.text == ""
    assert got.detail.startswith("finish_reason=length")
    assert "8192 completion tokens" in got.detail and "8190 reasoning" in got.detail
    assert live["payload"]["usage"]["completion_tokens_details"]["reasoning_tokens"] == 8190


@pytest.mark.parametrize(
    ("trunc", "ok", "rid", "model", "family"),
    [
        ("muse_truncated", "muse_ok_24k", "meta-muse", "muse-spark-1.3-contributor", "meta"),
        ("deepseek_truncated", "deepseek_ok_32k", "deepseek-direct", "deepseek-flash", "deepseek"),
    ],
)
def test_a_length_finish_is_retried_once_with_the_profiles_larger_budget(server, trunc, ok, rid, model, family):
    head = LIVE["replies"][ok]["head"]
    r = server.route(rid, model, family)
    prof = rv.profile_for(r)
    # The profile's retry budget covers what the live replay needed.
    used = LIVE["replies"][ok]["payload"]["usage"]["completion_tokens"]
    assert prof.length_retry_max_tokens > used > prof.max_tokens // 2
    server.script = [{"payload": reply(trunc)}, {"payload": reply(ok)}]
    got = call(server, r, head)
    want = json.loads(LIVE["replies"][ok]["payload"]["choices"][0]["message"]["content"])["verdict"]
    assert got["failure"] == "" and got["verdict"]["verdict"] == want
    assert len(server.requests) == 2  # one retry, no repair call
    assert server.requests[0]["max_tokens"] == prof.max_tokens
    assert server.requests[1]["max_tokens"] == prof.length_retry_max_tokens
    assert got["length_retry"]["max_tokens"] == prof.length_retry_max_tokens
    assert got["cost"] > 0  # both calls are paid and counted


def test_still_truncated_after_the_retry_is_truncated_with_both_details(server):
    head = LIVE["replies"]["muse_ok_24k"]["head"]
    r = server.route("meta-muse", "muse-spark-1.3-contributor", "meta")
    server.script = [{"payload": reply("muse_truncated")}, {"payload": reply("muse_truncated")}]
    got = call(server, r, head)
    assert got["verdict"] is None and got["failure"] == rv.TRUNCATED
    assert "length retry" in got["detail"] and len(server.requests) == 2


def test_the_length_retry_is_not_made_once_the_daily_cap_is_spent(server):
    head = LIVE["replies"]["muse_ok_24k"]["head"]
    r = server.route("meta-muse", "muse-spark-1.3-contributor", "meta")
    server.script = [{"payload": reply("muse_truncated")}]
    got = call(server, r, head, budget_ok=lambda: False)
    assert got["failure"] == rv.BUDGET and len(server.requests) == 1


def test_a_profile_without_a_retry_budget_keeps_the_old_repair(server):
    head = "c" * 40
    r = server.route("r", "some-model", "zhipu", kind="vllm")
    assert rv.profile_for(r).length_retry_max_tokens == 0
    server.script = [
        {
            "payload": {
                **ok_payload("some-model", head),
                "choices": [{"message": {"content": "{"}, "finish_reason": "length"}],
            }
        },
        {"payload": ok_payload("some-model", head)},
    ]
    got = call(server, r, head)
    assert got["verdict"]["verdict"] == "approve" and got["repaired"] is True


def git(cwd, *args):
    return subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True, check=True).stdout.strip()


@pytest.fixture
def mirror(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.email", "t@example.invalid")
    git(repo, "config", "user.name", "t")
    (repo / "a.py").write_text("x = 1\n")
    git(repo, "add", "a.py")
    git(repo, "commit", "-q", "-m", "base")
    git(repo, "checkout", "-q", "-b", "hv/work")
    (repo / "a.py").write_text("".join(f"x{i} = {i}\n" for i in range(40)))
    (repo / "b.py").write_text("".join(f"y{i} = {i}\n" for i in range(40)))
    git(repo, "add", "a.py", "b.py")
    git(repo, "commit", "-q", "-m", "work")
    return str(repo), git(repo, "rev-parse", "HEAD")


def work_row(head, author="qwen38", **over):
    row = {
        "id": "01a19960-5829-7000-8000-000000000001",
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "head_branch": "hv/work",
        "base_branch": "main",
        "claimed_model": author,
        "result": {"head_sha": head, "commits": [head], "files_changed": ["a.py", "b.py"], "remote_verified": True},
    }
    row.update(over)
    return row


def doer_for(server, routes, git_dir):
    state = DurableStateStore(MemoryBackend(), refresh_secs=0.0)
    clock = Clock()
    doer = rv.DoctorReviewer(
        billing_for_endpoint=lambda _url: "local",  # fixture services
        routes=lambda row: [dict(r) for r in routes],
        state=state,
        breakers=rb.Breakers(state, clock=clock, env={}),
        mirror=lambda row, head: git_dir,
        clock=clock,
        env={},
        executor=rv._Inline(),
        target_of=lambda row: "main",
    )
    for r in routes:
        model = doer._route_model(dict(r), {"repo": "graeae-hive"})["model"]
        state.set_value(
            doer._probe_key(r["id"], model),
            {"passed": True, "kind": "", "model": model, "version": doer._probe_version(), "at": clock(), "latency": 1},
            ttl=86400 * 7,
        )
    return doer


def test_still_truncated_falls_to_a_chunked_review_automatically(server, mirror, monkeypatch):
    git_dir, head = mirror
    monkeypatch.setattr(rv, "TRUNC_CHUNK_MIN_CAP_BYTES", 200)
    whole = rv.diff_plan(git_dir, "main", head)
    assert len(whole.groups) == 1

    def answer(body):
        user = body["messages"][1]["content"]
        if "file group 1 of 1:" in user:  # the whole diff: the reasoning runs out
            return {"payload": reply("muse_truncated")}
        return {"payload": ok_payload("muse-spark-1.3-contributor", head)}

    server.script = [answer] * 10
    r = server.route("meta-muse", "muse-spark-1.3", "meta")
    doer = doer_for(server, [r], git_dir)
    plan = doer.plan(work_row(head), author="qwen38")
    rec = doer.attempt(rv.Ticket("t1", "row", head, NOW), work_row(head), plan.routes)
    assert rec["verdict"]["verdict"] == "approve"
    entry = rec["tried"][-1]
    assert entry["chunked_after_truncation"]["groups"] >= 2
    assert "finish_reason=length" in entry["chunked_after_truncation"]["first_failure"]
    # whole diff: first call + one length retry; then one call per smaller group
    assert len(server.requests) == 2 + entry["chunked_after_truncation"]["groups"]


def test_the_chunked_fallback_can_be_switched_off(server, mirror, monkeypatch):
    git_dir, head = mirror
    monkeypatch.setattr(rv, "TRUNC_CHUNK", False)
    server.script = [{"payload": reply("muse_truncated")}] * 4
    r = server.route("meta-muse", "muse-spark-1.3", "meta")
    doer = doer_for(server, [r], git_dir)
    rec = doer.attempt(
        rv.Ticket("t1", "row", head, NOW), work_row(head), doer.plan(work_row(head), author="qwen38").routes
    )
    assert rec["verdict"] is None and rec["failure"] == rv.TRUNCATED and len(server.requests) == 2


def test_a_truncated_strong_review_is_its_own_class_with_the_last_failure_text():
    row = live_row("01a1988a-7f27")
    nxt = dc.doctor_next_for(row, {"closure": "strong_review_failed"})
    assert nxt["reason"] == "strong_review_truncated" and nxt["owner"] == "doctor"
    assert "finish_reason=length" in nxt["action"]
    other = live_row("01a19eba-2743")  # last failure: muse busy (the route), not the reply
    assert dc.doctor_next_for(other, {"closure": "strong_review_failed"})["reason"] == "strong_review_failed"


# ── 2. terminal states: nothing ages silently ──────────────────────────────


class State:
    loaded_ok = persist_ok = True

    def __init__(self):
        self.data: dict = {}

    def value(self, key, default=None):
        return self.data.get(key, default)

    def set_value(self, key, value, ttl=None):
        self.data[key] = value


def muse_objection(row):
    head = dr.delivered_head(row)
    return {
        "id": "doctor-review:x",
        "kind": "review:doctor-owned",
        "status": "done",
        "parent_job_id": row["id"],
        "claimed_model": "muse-spark-1.3",
        "ended_at": NOW - 4 * 3600,
        "doctor_owned": True,
        "result": {
            "head_sha": head,
            "reviewer": {"model": "muse-spark-1.3", "models": ["muse-spark-1.3"], "verdict": "request_changes"},
            "verdict": {
                "verdict": "request_changes",
                "head": head,
                "findings": [
                    {"severity": "high", "file": "f.sh", "line": 3, "location": "f.sh:3", "title": "t", "body": "b"}
                ],
            },
            "doctor_owned": True,
        },
    }


def test_live_followup_row_sees_its_own_fix_in_flight_and_never_doubles_it():
    """01a19e1b-929d: fixes on a followup row are followup-kind children on the row's own branch."""
    row = live_row("01a19e1b-929d")
    kids = [live_row("01a19f26-0942"), live_row("01a19f26-5934")]
    assert {k["kind"] for k in kids} == {row["kind"]}
    assert [k["id"] for k in ag.fix_children(row, kids)] == [k["id"] for k in kids]
    facts = {
        "closure": "strong_request_changes",
        "children": kids,
        "reviews": [muse_objection(row)],
        "descends": {},
        "ledger": {},
        "routing": {"minimax": "tight", "deepseek_peak": True},
        "valve": {"open": 0, "today": 0},
    }
    assert ag.plan(row, facts, now=NOW)["action"] == ag.FIX_IN_FLIGHT
    # the delivered MiMo fix is adopted once git proves it descends
    kids[0]["status"] = "done"
    kids[0]["result"] = {}
    facts["descends"] = {"5cfc9e44659fa9d63041acb5d7811d46f4fe32e1": True}
    got = ag.plan(row, facts, now=NOW)
    assert got["action"] == ag.ADOPT and got["adopt"]["to"].startswith("5cfc9e4")


def test_an_open_doctor_fix_on_the_head_blocks_a_second_dispatch_without_a_listing():
    row = live_row("01a19e1b-929d")
    tip = dr.delivered_head(row)
    facts = {
        "closure": "strong_request_changes",
        "children": [],  # the listing lags the submit
        "reviews": [muse_objection(row)],
        "descends": {},
        "ledger": {"attempts": [{"head": tip, "model": "qwen38", "rung": 0, "job_id": "J1", "at": NOW - 22}]},
        "open": {"J1": {"row": row["id"], "at": NOW - 22}},
        "routing": {"minimax": "usable", "deepseek_peak": False},
        "valve": {"open": 1, "today": 1},
    }
    got = ag.plan(row, facts, now=NOW)
    assert got["action"] == ag.FIX_IN_FLIGHT and "J1" in got["detail"]


def test_no_fixer_says_why_per_rung_and_becomes_the_orchestrators_after_the_wait(monkeypatch):
    row = live_row("01a19e1b-929d")
    tip = dr.delivered_head(row)
    attempts = [
        {"head": tip, "model": "qwen38", "rung": 0, "job_id": "J1", "at": NOW - 7200},
        {"head": tip, "model": "mimo-v2.6-flash", "rung": 1, "job_id": "J2", "at": NOW - 7100},
    ]
    facts = {
        "closure": "strong_request_changes",
        "children": [],
        "reviews": [muse_objection(row)],
        "descends": {},
        "ledger": {"attempts": attempts},
        "routing": {
            "minimax": "tight",
            "deepseek_peak": True,
            "codex": False,
            "eih": False,
            "arcee": False,
            "muse": False,
        },
        "valve": {"open": 0, "today": 2},
    }
    got = ag.plan(row, facts, now=NOW)
    assert got["action"] == ag.NO_FIXER and got["owner"] == "doctor"
    assert "MiniMax-M3: MiniMax tight" in got["detail"] and "deepseek-flash: DeepSeek peak" in got["detail"]
    assert "gpt-6-luna: Codex rung off" in got["detail"]
    facts["ledger"] = {"attempts": attempts, "no_fixer_since": NOW - ag.NO_FIXER_SEC - 60}
    late = ag.plan(row, facts, now=NOW)
    assert late["action"] == ag.NO_FIXER and late["owner"] == "orchestrator"
    assert late["reason"] == "no_fixer_available" and "decision:" in late["detail"]


def test_the_runner_stamps_no_fixer_once_and_clears_it_on_a_dispatch():
    row = live_row("01a19e1b-929d")
    state = State()
    runner = ag.Runner(
        state=state,
        children=lambda r: [],
        reviews=lambda r: [muse_objection(r)],
        descends=lambda r, a, b: None,
        job_lookup=lambda j: None,
        patch_result=lambda r, u: True,
        submit=lambda spec: (201, {"id": "NEW"}),
        cancel=lambda *a: (200, {}),
        reclassify=lambda *a: (200, {}),
        routing=lambda: {"minimax": "tight", "deepseek_peak": True, "eih": False, "arcee": False, "muse": False},
        now=NOW,
    )
    tip = dr.delivered_head(row)
    state.set_value(
        ag.ledger_key(row["id"]),
        {
            "attempts": [
                {"head": tip, "model": "qwen38", "job_id": "J1"},
                {"head": tip, "model": "mimo", "job_id": "J2"},
            ]
        },
    )
    out = runner.post(row, closure="strong_request_changes", nxt={"reason": "x", "action": "y", "owner": "doctor"})
    assert out["reason"] == "request_changes" and out["owner"] == "doctor"
    assert state.value(ag.ledger_key(row["id"]))["no_fixer_since"] == NOW
    runner.now = NOW + 600
    runner.post(row, closure="strong_request_changes", nxt=None)
    assert state.value(ag.ledger_key(row["id"]))["no_fixer_since"] == NOW  # first seen kept


def test_a_row_with_no_progress_for_hours_and_nothing_running_needs_a_human():
    row = live_row("01a19873-2191")
    tip = dr.delivered_head(row)
    row["result"]["review_state"]["strong_review"]["verdict_at"] = NOW - 20 * 3600
    nxt = {"reason": "unmerged_work", "action": "3 commit(s) not in release", "owner": "doctor", "since": NOW - 600}
    # first sight of the head: the clock starts now, never an instant escalation
    assert ag.enforce_progress(nxt, row, {}, now=NOW) is nxt
    ledger = {"progress": {"head": tip, "at": NOW - ag.NO_PROGRESS_SEC - 60}}
    out = ag.enforce_progress(nxt, row, ledger, now=NOW)
    assert out["owner"] == "orchestrator" and out["reason"] == "unmerged_work"
    assert "no progress on 4dd0ce59b987" in out["action"] and "decision:" in out["action"]
    # something running is the doctor working, not a human decision
    for reason in ("fix_in_flight", "awaiting_strong_review", "review_in_flight"):
        busy = {**nxt, "reason": reason}
        assert ag.enforce_progress(busy, row, ledger, now=NOW) is busy
    # a fresh strong verdict on the head is progress
    row["result"]["review_state"]["strong_review"]["verdict_at"] = NOW - 60
    assert ag.enforce_progress(nxt, row, ledger, now=NOW) is nxt


def test_live_oldest_row_keeps_its_fix_in_flight_and_would_have_reached_a_human():
    """01a19873-2191 at 31.5 h: a qwen38 fix is claimed now (doctor working); before it, 22 h with no move."""
    row = live_row("01a19873-2191")
    kids = [live_row("01a19f25-a58b")]
    facts = {
        "closure": "strong_request_changes",
        "children": kids,
        "reviews": [],
        "descends": {},
        "ledger": {},
    }
    assert ag.plan(row, facts, now=NOW)["action"] == ag.FIX_IN_FLIGHT
    before = {"reason": "request_changes", "action": "grind stalled", "owner": "doctor", "since": NOW - 5 * 3600}
    ledger = {"progress": {"head": dr.delivered_head(row), "at": NOW - 22 * 3600}}
    row["result"]["review_state"]["strong_review"].pop("verdict_at")  # before the Muse verdict of 21:10Z
    out = ag.enforce_progress(before, row, ledger, now=NOW)
    assert out["owner"] == "orchestrator" and "decision:" in out["action"]


def test_the_runner_records_the_head_it_first_saw_and_restarts_the_clock_when_it_moves():
    row = live_row("01a19873-2191")
    state = State()
    runner = ag.Runner(
        state=state,
        children=lambda r: [],
        reviews=lambda r: [],
        descends=lambda r, a, b: None,
        job_lookup=lambda j: None,
        patch_result=lambda r, u: True,
        submit=lambda spec: (201, {"id": "x"}),
        cancel=lambda *a: (200, {}),
        reclassify=lambda *a: (200, {}),
        routing=lambda: {},
        now=NOW,
    )
    nxt = {"reason": "unmerged_work", "action": "a", "owner": "doctor", "since": NOW}
    assert runner.age(row, nxt) == nxt
    assert state.value(ag.ledger_key(row["id"]))["progress"] == {"head": dr.delivered_head(row), "at": NOW}
    runner.now = NOW + ag.NO_PROGRESS_SEC + 60
    assert runner.age(row, {**nxt, "since": runner.now})["owner"] == "orchestrator"
    row["result"]["head_sha"] = "f" * 40
    assert runner.age(row, {**nxt, "since": runner.now})["owner"] == "doctor"
    assert state.value(ag.ledger_key(row["id"]))["progress"]["head"] == "f" * 40


def test_the_stats_line_and_the_slo_alarm_separate_doctor_work_from_human_decisions():
    rows, computed = [], {}
    for i, (reason, owner, action) in enumerate(
        [
            ("request_changes", "doctor", "fix 1/3 on qwen38"),
            ("fix_in_flight", "doctor", "fix running"),
            ("no_fixer_available", "orchestrator", "no fixer for 2.1h; decision: enable the Codex rung or cancel"),
            ("split_required", "orchestrator", "1.6 MB; proposal: review the APFS patch apart"),
            ("upstream_pr_queue", "orchestrator", "merged on ARGONAS only, queued for an upstream PR"),
        ]
    ):
        jid = f"01a19f00-0000-7000-8000-{i:012d}"
        rows.append({"id": jid, "status": "needs-review", "kind": "build:zeroclaw", "started_at": NOW - 3600 * (i + 1)})
        computed[jid] = {"reason": reason, "owner": owner, "action": action}
    stats = dc.backlog_stats(
        rows, now=NOW, owner_wait=lambda r: computed[r["id"]]["owner"] != "doctor", computed=computed
    )
    assert stats["owners"] == {"doctor": 2, "orchestrator": 3}
    assert [h["job"][-1:] for h in stats["needs_human"]] == ["2", "3"]  # upstream PR queue is not a decision
    assert stats["needs_human"][0]["decision"] == "enable the Codex rung or cancel"
    line = dc.stats_line(stats, 10.0, {"breaches": []})
    assert "doctor_working=2" in line and "needs_human=2" in line
    published = []
    verdict = dc.slo_check(stats, merge_pass_age=10.0, state=State(), publish=lambda t, p: published.append(p), now=NOW)
    assert verdict["breaches"] == ["needs_human"]
    (msg,) = published
    assert [h["decision"] for h in msg["needs_human"]] == [
        "enable the Codex rung or cancel",
        "1.6 MB; proposal: review the APFS patch apart",
    ]
    assert msg["doctor_working"] == 2


def test_the_needs_human_breach_has_its_own_switch(monkeypatch):
    monkeypatch.setattr(dc, "SLO_NEEDS_HUMAN", False)
    stats = {"size": 1, "oldest_age_sec": 0, "needs_human": [{"job": "j", "reason": "r", "decision": "d"}]}
    assert dc.slo_check(stats, merge_pass_age=1.0, state=State(), publish=lambda t, p: None, now=NOW)["breaches"] == []


# ── 3. capacity: the per-route cap was the binding one ─────────────────────


def test_a_profile_may_raise_a_routes_concurrency_up_to_the_ceiling(server, mirror):
    """Live 2 h: global slots never full (max 2/3), per-sweep starts <= 2 of 10, 'meta-muse: busy 1/1' 128 times."""
    git_dir, head = mirror
    r = server.route("meta-muse", "muse-spark-1.3", "meta", max_concurrent=1)
    doer = doer_for(server, [r], git_dir)
    planned = doer.plan(work_row(head), author="qwen38")
    assert planned.routes[0]["max_concurrent"] == min(
        rv.profile_for(planned.routes[0]).max_concurrent, rv.ROUTE_CEILING
    )
    assert planned.routes[0]["max_concurrent"] == 2
    big = server.route("meta-muse", "muse-spark-1.3", "meta", max_concurrent=5)
    doer2 = doer_for(server, [big], git_dir)
    assert doer2.plan(work_row(head), author="qwen38").routes[0]["max_concurrent"] == 5  # never lowered


def test_the_route_ceiling_never_exceeds_the_global_slots(monkeypatch):
    assert rv.ROUTE_CEILING <= rv.MAX_CONCURRENT
