"""Doctor-owned strong reviews, per-route profiles, conformance probes and breakers (2026-11-02).

Operator: "Why isn't the auto reviewer running", then "do we need a system
prompt for structured review for each model" and "if M3 or another model
times out or runs out of credit it needs a fallback". Measured on the live
board: Hive review jobs asked for Muse ran on whichever worker was free
(qwen38, MiniMax-M3, deepseek-flash), MiniMax timed out on a spent Token Plan,
Muse answered prose x3 and nothing repaired it.

Every reviewer here is a FAKE HTTP server on loopback (conftest refuses any
other host) and the clock is injected; a real git repo in ``tmp_path`` is the
mirror.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
import sys
import threading
import urllib.request
from concurrent.futures import Future
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from hive import review_queue as rq
from hive.workers import doctor_closure as dc
from hive.workers import doctor_models as dm
from hive.workers import doctor_remediation as dr
from hive.workers import doctor_review as rv
from hive.workers import route_breaker as rb
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

NOW = 1793640000.0  # a Monday 00:00 UTC-ish instant outside the DeepSeek peak
PARENT = "01a19960-5829-7000-8000-000000000001"
CONTRACT = Path(__file__).parent / "tests" / "fixtures" / "merge_pass_contract"


@pytest.fixture(autouse=True)
def table_only(monkeypatch):
    monkeypatch.setitem(sys.modules, "provenance", None)
    monkeypatch.setitem(sys.modules, "hive.llm_roles", None)
    rq._family_of_cached.cache_clear()
    monkeypatch.setattr(dr, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(dr, "DRY_RUN", False)
    monkeypatch.setattr(dr, "RECENT_PROVIDER_LIMITS", {})
    monkeypatch.setattr(rv, "_peak", lambda now: False)
    yield
    rq._family_of_cached.cache_clear()


class Clock:
    def __init__(self, t=NOW):
        self.t = float(t)

    def __call__(self):
        return self.t


@pytest.fixture
def state():
    return DurableStateStore(MemoryBackend(), refresh_secs=0.0)


# ── a fake reviewer fleet on loopback ───────────────────────────────────────

HEAD_RE = re.compile(r"Head sha \(echo it as reviewed_head\): ([0-9a-f]+)")


def honest(model):
    """A reviewer that finds the planted off-by-one and approves anything else."""

    def answer(body):
        user = body["messages"][1]["content"]
        head = HEAD_RE.search(user).group(1)
        if "range(len(items) - 1)" in user:
            verdict = {
                "verdict": "request_changes",
                "reviewed_head": head,
                "findings": [
                    {"severity": "high", "file": "billing/cart.py", "line": 6, "title": "drops last item", "body": "x"}
                ],
            }
        else:
            verdict = {"verdict": "approve", "reviewed_head": head, "findings": []}
        return {"content": json.dumps(verdict), "model": model}

    return answer


class Fleet:
    """``/<route>/v1/chat/completions`` answers from a per-route script."""

    def __init__(self):
        self.scripts: dict[str, list] = {}
        self.default: dict[str, object] = {}
        self.requests: list[tuple[str, dict]] = []
        fleet = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                return None

            def do_POST(self):  # noqa: N802
                route = self.path.strip("/").split("/")[0]
                body = json.loads(self.rfile.read(int(self.headers["content-length"])))
                fleet.requests.append((route, body))
                script = fleet.scripts.get(route) or []
                action = script.pop(0) if script else fleet.default.get(route)
                if callable(action):
                    action = action(body)
                action = action or {"status": 500, "body": "no script"}
                if "sleep" in action:
                    import time as _t

                    _t.sleep(action["sleep"])
                if "status" in action:
                    data = str(action.get("body") or "").encode()
                    self.send_response(action["status"])
                    self.send_header("content-length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return
                payload = {
                    "model": action.get("model", body["model"]),
                    "choices": [
                        {"message": {"content": action["content"]}, "finish_reason": action.get("finish", "stop")}
                    ],
                    "usage": {"prompt_tokens": 1000, "completion_tokens": 100},
                }
                data = json.dumps(payload).encode()
                self.send_response(200)
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def base(self, route):
        return f"http://127.0.0.1:{self.port}/{route}/v1"

    def calls(self, route=None):
        return [r for r in self.requests if route is None or r[0] == route]

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def fleet():
    f = Fleet()
    yield f
    f.close()


def route(fleet, rid, model, family, **over):
    return {
        "id": rid,
        "model": model,
        "family": family,
        "base_url": fleet.base(rid),
        "api_key_env": None,
        "kind": "openai",
        "max_concurrent": 1,
        "phases": ["triage", "review", "fix"],
        **over,
    }


# ── a git mirror with one delivered head ────────────────────────────────────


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
    (repo / "a.py").write_text("x = 2\n")
    (repo / "b.py").write_text("y = 3\n")
    git(repo, "add", "a.py", "b.py")
    git(repo, "commit", "-q", "-m", "work")
    head = git(repo, "rev-parse", "HEAD")
    return str(repo), head


def work_row(head, author="MiniMax-M3", **over):
    row = {
        "id": PARENT,
        "kind": "build:zeroclaw",
        "status": "needs-review",
        "project": "graeae-hive",
        "repo": "graeae-hive",
        "head_branch": "hv/work",
        "base_branch": "main",
        "claimed_model": author,
        "result": {
            "head_sha": head,
            "commits": [{"sha": head, "message": "work"}],
            "files_changed": ["a.py", "b.py"],
            "remote_verified": True,
        },
    }
    row.update(over)
    return row


def reviewer(state, fleet, routes, git_dir, *, clock=None, executor=None, env=None, alerts=None, probed=True, **kw):
    clock = clock or Clock()
    breakers = rb.Breakers(
        state, clock=clock, alert=(lambda t, p: alerts.append((t, p))) if alerts is not None else None, env=env or {}
    )
    doer = rv.DoctorReviewer(
        billing_for_endpoint=lambda _url: "local",  # fixture services
        routes=lambda row: [dict(r) for r in routes],
        state=state,
        breakers=breakers,
        mirror=lambda row, head: git_dir,
        clock=clock,
        env=env or {},
        executor=executor or rv._Inline(),
        target_of=lambda row: "main",
        **kw,
    )
    if probed:
        for r in routes:
            mark_probed(doer, r, passed=True)
    return doer


def mark_probed(doer, r, *, passed, kind=""):
    model = doer._route_model(dict(r), {"repo": "graeae-hive"})["model"]
    doer.state.set_value(
        doer._probe_key(r["id"], model),
        {
            "passed": passed,
            "kind": kind,
            "model": model,
            "version": doer._probe_version(),
            "at": doer.clock(),
            "latency": 1.0,
        },
        ttl=86400 * 7,
    )


class Bus:
    def __init__(self):
        self.submitted = []
        self.patches = []
        self.published = []

    def submit(self, row, route, attempt):
        self.submitted.append((route.get("model_id"), route.get("family")))
        return f"01a19f00-0000-7000-8000-{len(self.submitted):012d}"

    def patch(self, row, updates):
        self.patches.append(updates)
        row["result"] = {**row["result"], **updates}
        return True

    def sweep(self, rows, state, direct, pick=None, **kw):
        kw.setdefault("now", direct.clock())
        return dc.closure_sweep(
            rows,
            state=state,
            children=lambda row: [],
            pick=pick or (lambda row: []),
            submit=self.submit,
            patch_result=self.patch,
            publish=lambda t, p: self.published.append((t, p)),
            agents=lambda: [],
            direct=direct,
            **kw,
        )


def sr_of(row):
    return row["result"]["review_state"]["strong_review"]


# ── 1. the base prompt and the profiles are data, pinned ────────────────────


def test_the_base_system_prompt_is_pinned():
    text = (rv.REVIEW_DIR / "system-prompt.txt").read_bytes()
    assert hashlib.sha256(text).hexdigest() == "d912a1911bd3a4633a938c95a300c7bcde7db9628f3cdcebf85dd917c10cf800", (
        "the shared review prompt changed: bump profiles.json 'version' (re-probes every route) and re-pin"
    )
    prompt = rv.base_prompt()
    for must in (
        "critical",
        "high",
        "medium",
        "low",
        "reviewed_head",
        "ONLY one JSON object",
        "Threat model",
        "failing scenario",
    ):
        assert must in prompt


@pytest.mark.parametrize(
    "r, name, mode",
    [
        (
            {"id": "deepseek-direct", "model": "deepseek-flash", "family": "deepseek", "kind": "openai"},
            "deepseek",
            "json_object",
        ),
        ({"id": "meta-muse", "model": "muse-spark-1.3", "family": "meta", "kind": "openai"}, "muse", "json_schema"),
        (
            {"id": "nvidia-eih", "model": "nvidia/nemotron-3-ultra-550b-a55b", "family": "nvidia", "kind": "openai"},
            "eih",
            "guided_json",
        ),
        ({"id": "tydeus-coder", "model": "qwen38", "family": "alibaba", "kind": "vllm"}, "vllm-local", "guided_json"),
        ({"id": "x", "model": "y", "family": "z", "kind": "openai"}, "default", "json_object"),
    ],
)
def test_profile_selection_per_route(r, name, mode):
    prof = rv.profile_for(r)
    assert (prof.name, prof.json_mode) == (name, mode)
    if name == "muse":
        assert "single JSON object" in prof.addendum and "single JSON object" in rv.system_prompt(prof)


def test_no_model_name_is_hard_coded_in_the_review_logic():
    src = (Path(rv.__file__)).read_text()
    for name in ("muse-spark", "deepseek-flash", "MiniMax", "nemotron", "gemma", "qwen"):
        assert name not in src.split('"""', 2)[-1], name


# ── 2. reply parsing ────────────────────────────────────────────────────────

GOOD = {"verdict": "approve", "reviewed_head": "a" * 40, "findings": []}


@pytest.mark.parametrize(
    "text",
    [
        json.dumps(GOOD),
        "<think>hmm {not json}</think>" + json.dumps(GOOD),
        "Here is my review:\n```json\n" + json.dumps(GOOD) + "\n```",
        "Sure. " + json.dumps(GOOD) + "\n",
    ],
)
def test_think_fence_and_leading_prose_are_stripped(text):
    obj, kind = rv.extract_json(text)
    assert kind == "" and rv.validate_verdict(obj, "a" * 40)[0]["verdict"] == "approve"


@pytest.mark.parametrize(
    "text, kind",
    [
        ("Looks good to me, approve.", "prose_only"),
        ("<think>still thinking " + json.dumps(GOOD), "prose_only"),
        ('{"verdict": "approve", "reviewed_head": "aaaa', "invalid_json"),
        ("", "prose_only"),
        (json.dumps(GOOD) + " but the diff looked cut off", "invalid_json"),
    ],
)
def test_prose_unclosed_reasoning_and_truncation_are_never_a_verdict(text, kind):
    assert rv.extract_json(text) == (None, kind)


def test_a_verdict_for_another_head_or_a_contradictory_approve_is_refused():
    assert rv.validate_verdict({**GOOD, "reviewed_head": "b" * 40}, "a" * 40) == (None, "wrong_head")
    assert rv.validate_verdict({**GOOD, "reviewed_head": ""}, "a" * 40) == (None, "wrong_head")
    bad = {**GOOD, "findings": [{"severity": "high", "file": "x", "line": 1, "title": "t", "body": "b"}]}
    assert rv.validate_verdict(bad, "a" * 40) == (None, "invalid_json")
    sev = {
        **GOOD,
        "verdict": "request_changes",
        "findings": [{"severity": "huge", "file": "x", "line": 1, "title": "t", "body": "b"}],
    }
    assert rv.validate_verdict(sev, "a" * 40) == (None, "invalid_json")


# ── 3. one route: JSON mode, repair, failure classes ────────────────────────


def _one(fleet, r, head, **kw):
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


def test_prose_then_json_repair_succeeds(fleet):
    r = route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")
    head = "c" * 40
    fleet.scripts["meta-muse"] = [
        {"content": "I reviewed it and it looks fine."},
        {"content": json.dumps({**GOOD, "reviewed_head": head})},
    ]
    got = _one(fleet, r, head)
    assert got["verdict"]["verdict"] == "approve" and got["repaired"] is True
    assert len(fleet.calls("meta-muse")) == 2
    repair = fleet.calls("meta-muse")[1][1]["messages"]
    assert repair[-2]["role"] == "assistant" and "ONLY the JSON verdict" in repair[-1]["content"]


def test_prose_twice_fails_with_prose_only(fleet):
    r = route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")
    fleet.scripts["meta-muse"] = [{"content": "fine"}, {"content": "still fine"}]
    got = _one(fleet, r, "c" * 40)
    assert got["verdict"] is None and got["failure"] == "prose_only" and len(fleet.calls()) == 2


@pytest.mark.parametrize(
    "r, key, want",
    [
        (("meta-muse", "muse-spark-1.3", "meta"), "response_format", "json_schema"),
        (("deepseek-direct", "deepseek-flash", "deepseek"), "response_format", "json_object"),
        (("nvidia-eih", "nvidia/nemotron-3-ultra-550b-a55b", "nvidia"), "guided_json", None),
    ],
)
def test_each_profile_style_enforces_json_its_own_way(fleet, r, key, want):
    head = "c" * 40
    fleet.scripts[r[0]] = [{"content": json.dumps({**GOOD, "reviewed_head": head})}]
    _one(fleet, route(fleet, *r), head)
    body = fleet.calls(r[0])[0][1]
    assert key in body
    if want:
        assert body["response_format"]["type"] == want


def test_a_provider_that_refuses_the_json_mode_is_asked_once_without_it(fleet):
    head = "c" * 40
    fleet.scripts["meta-muse"] = [
        {"status": 400, "body": "unknown field response_format"},
        {"content": json.dumps({**GOOD, "reviewed_head": head})},
    ]
    got = _one(fleet, route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta"), head)
    assert got["verdict"] and "response_format" not in fleet.calls()[1][1]


@pytest.mark.parametrize(
    "status, body, kind",
    [
        (503, "overloaded", "overloaded"),
        (402, "Insufficient Balance", "quota"),
        (429, "Token Plan usage limit reached (2056)", "quota"),
        (429, "slow down", "rate_limit"),
        (401, "bad key", "auth"),
    ],
)
def test_error_classes(fleet, status, body, kind):
    fleet.scripts["r"] = [{"status": status, "body": body}]
    assert _one(fleet, route(fleet, "r", "deepseek-flash", "deepseek"), "c" * 40)["failure"] == kind


def test_a_truncated_reply_is_never_a_verdict(fleet):
    head = "c" * 40
    fleet.scripts["r"] = [
        {"content": '{"verdict": "approve", "reviewed_head": "' + head, "finish": "length"},
        {"content": '{"verdict": "appr', "finish": "length"},
    ]
    got = _one(fleet, route(fleet, "r", "deepseek-flash", "deepseek"), head)
    assert got["verdict"] is None and got["failure"] == "truncated"


# ── 4. the diff: covered whole or refused ───────────────────────────────────


def test_groups_cover_every_file_and_a_big_diff_is_too_large(mirror):
    git_dir, head = mirror
    whole = rv.diff_plan(git_dir, "main", head)
    assert whole.failure == "" and len(whole.groups) == 1 and sorted(whole.files) == ["a.py", "b.py"]
    split = rv.diff_plan(git_dir, "main", head, cap=150, max_groups=3)
    assert split.failure == "" and len(split.groups) == 2
    assert sorted(p for g in split.groups for p, _ in g) == ["a.py", "b.py"]
    assert rv.diff_plan(git_dir, "main", head, cap=150, max_groups=1).failure == "too_large"
    assert rv.diff_plan(git_dir, "main", head, cap=10).failure == "too_large"


# ── 5. the closure, doctor-owned ────────────────────────────────────────────


def test_approve_is_recorded_with_the_real_model_and_exact_head_and_clears_the_quorum(
    state, fleet, mirror, monkeypatch
):
    git_dir, head = mirror
    muse = route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")
    fleet.default["meta-muse"] = honest("muse-spark-1.3-contributor")
    doer = reviewer(state, fleet, [muse], git_dir)
    row, bus = work_row(head), Bus()
    out = bus.sweep([row], state, doer)
    assert out["outcomes"] == {"direct_review_started": 1} and bus.submitted == []  # no Hive job
    # graeae-hive is an approved repo: the contributor tier was asked for
    assert fleet.calls("meta-muse")[0][1]["model"] == "muse-spark-1.3-contributor"
    out = bus.sweep([row], state, doer)
    assert out["outcomes"] == {"strong_approved": 1}
    rs = row["result"]["review_state"]
    assert rs["state"] == "approved_mergeable" and rs["reviewed_sha"] == head
    assert rs["reviewer_model"] == "muse-spark-1.3-contributor"  # the model that ANSWERED
    assert rs["doctor_reviews"][-1]["reviewed_head"] == head
    assert row["result"]["merge_ready"]["head"] == head

    monkeypatch.syspath_prepend(str(CONTRACT))
    for name in [m for m in sys.modules if m == "merge_pass" or m.startswith("merge_pass.")]:
        monkeypatch.delitem(sys.modules, name)
    from merge_pass import bus as mp_bus
    from merge_pass import quorum as mp_quorum

    assert mp_bus.reviewed_sha(row) == head and mp_bus._genuine_approval(row)
    assert mp_quorum.QuorumPolicy().is_strong(mp_bus.reviewer_of(row))
    assert not mp_quorum.same_family(mp_bus.author_of(row), mp_bus.reviewer_of(row))


def test_a_request_changes_reaches_the_grind_as_a_review_child(state, fleet, mirror):
    git_dir, head = mirror
    muse = route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")
    fleet.default["meta-muse"] = lambda body: {
        "content": json.dumps(
            {
                "verdict": "request_changes",
                "reviewed_head": head,
                "findings": [{"severity": "high", "file": "a.py", "line": 1, "title": "t", "body": "b"}],
            }
        )
    }
    doer = reviewer(state, fleet, [muse], git_dir)
    row, bus = work_row(head), Bus()
    bus.sweep([row], state, doer)
    out = bus.sweep([row], state, doer)
    assert out["outcomes"] == {"strong_request_changes": 1}
    kids = rv.virtual_children(row)
    reading = dr.read_review(row, kids[0], tip=head)
    assert (
        reading["verdict"] == "request_changes"
        and reading["blocking"]
        and reading["reviewers"] == ["muse-spark-1.3-contributor"]
    )


def test_a_503_fails_over_to_the_next_family_in_one_attempt(state, fleet, mirror):
    git_dir, head = mirror
    routes = [
        route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta"),
        route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
    ]
    fleet.default["meta-muse"] = {"status": 503, "body": "overloaded"}
    fleet.default["deepseek-direct"] = honest("deepseek-flash")
    doer = reviewer(state, fleet, routes, git_dir)
    row, bus = work_row(head), Bus()
    bus.sweep([row], state, doer)
    bus.sweep([row], state, doer)
    rs = row["result"]["review_state"]
    assert rs["reviewer_model"] == "deepseek-flash"
    tried = rs["strong_review"]["tried"]
    assert [(t["family"], t["failure"]) for t in tried] == [("meta", "overloaded"), ("deepseek", "")]


def test_quota_exhausted_opens_a_breaker_and_the_route_is_skipped_until_the_reset(state, fleet, mirror):
    git_dir, head = mirror
    clock = Clock()
    routes = [route(fleet, "deepseek-direct", "deepseek-flash", "deepseek")]
    fleet.scripts["deepseek-direct"] = [{"status": 402, "body": "Insufficient Balance"}]
    fleet.default["deepseek-direct"] = honest("deepseek-flash")
    doer = reviewer(state, fleet, routes, git_dir, clock=clock)
    row, bus = work_row(head), Bus()
    bus.sweep([row], state, doer)  # start + fail (inline)
    out = bus.sweep([row], state, doer)
    assert out["outcomes"] == {"strong_review_failed": 1}
    assert sr_of(row)["attempt"] == 0  # a credit wall never spends the head's attempts
    clock.t += 300
    out = bus.sweep([row], state, doer)
    assert out["outcomes"] == {"all_reviewers_unavailable": 1}
    nxt = row["result"]["doctor_next"]
    assert nxt["owner"] == "doctor" and "deepseek-direct: quota until" in nxt["action"]
    assert nxt["next_attempt_at"] == pytest.approx(NOW + rb.QUOTA_BASE_SEC)
    assert "route deepseek-direct skipped: quota until" in out["stats_line"]
    assert len(fleet.calls()) == 1  # nothing dialled while the breaker is open
    clock.t = NOW + rb.QUOTA_BASE_SEC + 1
    bus.sweep([row], state, doer)
    bus.sweep([row], state, doer)
    assert row["result"]["review_state"]["reviewer_model"] == "deepseek-flash"  # half-open probe closed it


def test_the_author_family_is_never_used_even_when_it_is_the_only_route_left(state, fleet, mirror):
    git_dir, head = mirror
    routes = [
        route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
        route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta"),
    ]
    doer = reviewer(state, fleet, routes, git_dir)
    doer.breakers.failure("meta-muse", "quota", reset_at=NOW + 3600)
    row, bus = work_row(head, author="deepseek-flash"), Bus()
    out = bus.sweep(
        [row],
        state,
        doer,
        pick=lambda row: [{"id": "deepseek-flash", "model_id": "deepseek-flash", "family": "deepseek"}],
    )
    assert out["outcomes"] == {"all_reviewers_unavailable": 1}
    assert fleet.calls() == [] and bus.submitted == []
    parked = sr_of(row)["unavailable"]
    assert parked["routes"]["deepseek-direct"] == "author family deepseek"
    assert parked["next_attempt_at"] == NOW + 3600


def test_weak_routes_are_never_chosen(state, fleet, mirror):
    git_dir, head = mirror
    routes = [
        route(fleet, "cerberus-reviewer", "cerberus-reviewer", "openai", kind="llama"),
        route(fleet, "tydeus-coder", "qwen38", "alibaba", kind="vllm"),
    ]
    doer = reviewer(state, fleet, routes, git_dir)
    plan = doer.plan(work_row(head), author="MiniMax-M3", now=NOW)
    assert plan.routes == [] and plan.configured == 0
    assert fleet.calls() == []


def test_a_too_large_diff_is_never_reviewed_and_the_author_owns_it(state, fleet, mirror, monkeypatch):
    git_dir, head = mirror
    monkeypatch.setattr(rv, "DIFF_CAP_BYTES", 10)
    doer = reviewer(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")], git_dir)
    row, bus = work_row(head), Bus()
    bus.sweep([row], state, doer)
    out = bus.sweep([row], state, doer)
    assert out["outcomes"] == {"too_large": 1} and fleet.calls() == []
    assert row["result"]["doctor_next"]["owner"] == "author" and row["result"]["doctor_next"]["reason"] == "too_large"
    assert row["result"]["review_state"].get("state") != "approved_mergeable"


def test_a_verdict_for_a_head_the_branch_has_left_is_discarded(state, fleet, mirror):
    git_dir, head = mirror
    held = Future()
    doer = reviewer(
        state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")], git_dir, executor=_Manual(held)
    )
    fleet.default["meta-muse"] = honest("muse-spark-1.3")
    row, bus = work_row(head), Bus()
    bus.sweep([row], state, doer)
    tid = sr_of(row)["job_id"]
    doer.done[tid] = (
        NOW,
        {
            "verdict": {"verdict": "approve", "reviewed_head": head, "findings": []},
            "tried": [],
            "head": head,
            "ran_as": "muse-spark-1.3",
            "family": "meta",
        },
    )
    row["result"]["head_sha"] = "e" * 40  # the branch advanced
    out = bus.sweep([row], state, doer)
    assert "strong_approved" not in out["outcomes"]
    assert not row["result"]["review_state"].get("doctor_reviews")


class _Manual:
    """An executor whose tasks never finish (a review still running)."""

    def __init__(self, fut):
        self.fut = fut

    def submit(self, fn, *a, **k):
        return Future()


def test_the_per_route_concurrency_cap_holds(state, fleet, mirror):
    git_dir, head = mirror
    doer = reviewer(
        state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")], git_dir, executor=_Manual(None)
    )
    # The muse profile raises the fleet's 1 to 2 (2026-11-03, live: busy 1/1
    # while the global slots were free); the raised cap holds just the same.
    second = work_row(head, id="01a19960-5829-7000-8000-000000000002")
    other = work_row(head, id="01a19960-5829-7000-8000-000000000003")
    bus = Bus()
    out = bus.sweep([work_row(head), second, other], state, doer)
    assert out["outcomes"] == {"direct_review_started": 2, "direct_review_waiting": 1}
    assert "busy 2/2" in out["review_plans"][other["id"]]["plan"]


def test_a_dry_run_makes_no_call_no_probe_and_no_write(state, fleet, mirror):
    git_dir, head = mirror
    routes = [
        route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta"),
        route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
    ]
    doer = reviewer(state, fleet, routes, git_dir, probed=False)
    mark_probed(doer, routes[0], passed=True)
    row, bus = work_row(head), Bus()
    out = bus.sweep([row], state, doer, dry_run=True)
    assert out["outcomes"] == {"would_direct_review": 1}
    assert fleet.calls() == [] and bus.patches == [] and doer.probing == {}
    assert (
        "ladder=meta-muse" in out["review_plans"][PARENT]["plan"]
        and "deepseek-direct: conformance probe due" in out["review_plans"][PARENT]["plan"]
    )


# ── 6. conformance probes ───────────────────────────────────────────────────


@pytest.mark.parametrize(
    "rid, model, family",
    [
        ("meta-muse", "muse-spark-1.3", "meta"),
        ("deepseek-direct", "deepseek-flash", "deepseek"),
        ("nvidia-eih", "x/none-style", "nvidia"),
    ],
)
def test_a_route_that_finds_the_planted_defect_and_approves_the_clean_variant_passes(
    state, fleet, mirror, rid, model, family
):
    git_dir, _head = mirror
    r = route(fleet, rid, model, family)
    fleet.default[rid] = honest(model)
    doer = reviewer(state, fleet, [r], git_dir, probed=False)
    got = doer.run_probe(doer._route_model(r, {"repo": "graeae-hive"}))
    assert got["passed"] is True and len(fleet.calls(rid)) == 2
    assert "pass" in doer.stats_line([rid])


def test_a_rubber_stamp_fails_the_probe_and_is_skipped_with_the_reason(state, fleet, mirror):
    git_dir, head = mirror
    r = route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")
    fleet.default["meta-muse"] = lambda body: {
        "content": json.dumps(
            {
                "verdict": "approve",
                "reviewed_head": HEAD_RE.search(body["messages"][1]["content"]).group(1),
                "findings": [],
            }
        )
    }
    doer = reviewer(state, fleet, [r], git_dir, probed=False)
    row, bus = work_row(head), Bus()
    out = bus.sweep([row], state, doer)  # probe runs (inline), the row waits
    assert out["outcomes"] == {"direct_review_waiting": 1}
    out = bus.sweep([row], state, doer)
    assert "meta-muse: conformance failed: missed_planted_defect" in out["review_plans"][PARENT]["plan"]
    assert "fail(missed_planted_defect)" in out["stats_line"]
    assert out["outcomes"] == {"all_reviewers_unavailable": 1}


# ── 7. breakers ─────────────────────────────────────────────────────────────


def test_short_breaker_trips_on_three_failures_and_half_opens_with_one_probe():
    clock = Clock()
    b = rb.Breakers(clock=clock)
    for _ in range(2):
        b.failure("r", "timeout")
    assert b.check("r")[0]
    b.failure("r", "overloaded")
    assert not b.check("r")[0]
    clock.t += rb.SHORT_OPEN_SEC + 1
    assert b.check("r") == (True, "half-open probe", None)
    assert b.check("r")[0] is False  # only ONE probe while half-open
    b.success("r")
    assert b.check("r") == (True, "", None)


def test_an_auth_failure_alerts_once_and_closes_when_the_key_changes():
    alerts, env = [], {"K": "one"}
    b = rb.Breakers(clock=Clock(), alert=lambda t, p: alerts.append((t, p)), env=env)
    b.failure("r", "auth", key_env="K")
    b.failure("r", "auth", key_env="K")
    assert len(alerts) == 1 and alerts[0][0] == "orchestrator.coordination"
    assert "one" not in json.dumps(alerts)
    assert not b.check("r", key_env="K")[0]
    env["K"] = "two"
    assert b.check("r", key_env="K")[0]


def test_minimax_reset_comes_from_the_quota_api(fleet):
    class R:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return None

        def read(self, n=-1):
            return json.dumps(self.body).encode()

    body = {
        "model_remains": [
            {
                "current_interval_remaining_percent": 0,
                "end_time": 1793650000000,
                "current_weekly_remaining_percent": 8,
                "weekly_end_time": 1793990000000,
            }
        ]
    }
    assert rb.minimax_reset_at(lambda req, timeout: R(body), "k") == 1793650000.0
    assert rb.minimax_reset_at(lambda req, timeout: R({}), "k") is None


# ── 8. the doctor's own chain shares the breakers ───────────────────────────


def _rung(fleet, rid, model, guard=None):
    return dm.ChainRung.from_dict(
        {"id": rid, "model": model, "base_url": fleet.base(rid), "kind": "openai", "quota_guard": guard}
    )


def test_m3_timeout_falls_through_to_deepseek_then_muse_in_one_call(state, fleet, monkeypatch):
    fleet.default["m3"] = {"sleep": 1.5, "content": "{}"}
    fleet.default["ds"] = {"status": 402, "body": "Insufficient Balance"}
    fleet.default["muse"] = {"content": '{"action_type": "none", "reason": "ok"}'}
    breakers = rb.Breakers(state, clock=Clock())
    chain = dm.ModelChain(
        [
            _rung(fleet, "m3", "MiniMax-M3", "minimax"),
            _rung(fleet, "ds", "deepseek-flash"),
            _rung(fleet, "muse", "muse-spark-1.3"),
        ],
        breakers=breakers,
        clock=Clock(),
    )
    out = chain.call("triage", system="s", prompt="p", timeout=0.5)
    assert out.ok and out.rung == "muse" and out.attempts == ["m3", "ds", "muse"]
    assert breakers.record("ds")["kind"] == "quota" and breakers.record("m3")["fails"]


def test_a_quota_wall_on_m3_opens_the_shared_breaker_until_its_known_reset(state, fleet):
    fleet.default["m3"] = {"status": 429, "body": "Token Plan usage limit reached (2056)"}
    fleet.default["ds"] = {"content": '{"action_type": "none"}'}
    clock = Clock()
    breakers = rb.Breakers(state, clock=clock)
    rungs = lambda: [_rung(fleet, "m3", "MiniMax-M3", "minimax"), _rung(fleet, "ds", "deepseek-flash")]  # noqa: E731
    chain = dm.ModelChain(rungs(), breakers=breakers, clock=clock, quota_reset=lambda rung: NOW + 7200)
    assert chain.call("triage", system="s", prompt="p").rung == "ds"
    # a NEW chain object (the doctor builds one per call) still skips M3
    again = dm.ModelChain(rungs(), breakers=breakers, clock=clock)
    assert again.call("triage", system="s", prompt="p").attempts == ["ds"]
    assert len(fleet.calls("m3")) == 1
    clock.t = NOW + 7201
    dm.ModelChain(rungs(), breakers=breakers, clock=clock).call("triage", system="s", prompt="p")
    assert len(fleet.calls("m3")) == 2  # the half-open probe after the reset


# ── 9. the SLO watchdog ─────────────────────────────────────────────────────


def test_all_reviewers_unavailable_ages_the_slo_only_after_two_hours(state, fleet, mirror):
    git_dir, head = mirror
    doer = reviewer(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")], git_dir)
    doer.breakers.failure("meta-muse", "quota", reset_at=NOW + 9 * 3600)
    for age, breached in ((600, False), (3 * 3600, True)):
        st = DurableStateStore(MemoryBackend(), refresh_secs=0.0)
        doer.state = st
        doer.breakers.state = st
        doer.breakers.failure("meta-muse", "quota", reset_at=NOW + 9 * 3600)
        row = work_row(head, id="01a10000-0000-7000-8000-000000000001")  # created long ago
        row["result"]["doctor_next"] = {
            "reason": "all_reviewers_unavailable",
            "owner": "doctor",
            "action": "x",
            "since": NOW - age,
        }
        out = Bus().sweep([row], st, doer)
        assert out["outcomes"] == {"all_reviewers_unavailable": 1}
        assert ("backlog_age" in out["slo"]["breaches"]) is breached


def test_socket_timeout_is_classified_as_timeout():
    assert rb.classify_exception(TimeoutError("timed out")) == "timeout"
    assert rb.classify_exception(OSError("connection refused")) == "overloaded"


# ── 10. wiring: one breaker table for the doctor chain and the review ───────


def test_the_doctor_chain_and_the_owned_review_share_one_breaker_table(monkeypatch):
    from hive.workers import doctor

    captured = {}
    monkeypatch.setattr(doctor.doctor_models, "chain_from_env", lambda **kw: captured.update(kw))
    monkeypatch.setattr(doctor, "DOCTOR_OWNED_REVIEW", True)
    doctor._chain()
    assert captured["breakers"] is doctor.route_breakers()
    assert doctor.doctor_reviewer().breakers is doctor.route_breakers()
    monkeypatch.setattr(doctor, "DOCTOR_OWNED_REVIEW", False)
    assert doctor.doctor_reviewer() is None  # the kill switch keeps the Hive review-job path


# ── 11. the old Hive-job closure and the review queue never hold it ─────────


def test_a_legacy_hive_job_backoff_and_attempts_do_not_hold_the_doctor_owned_review(state, fleet, mirror):
    git_dir, head = mirror
    fleet.default["meta-muse"] = honest("muse-spark-1.3")
    doer = reviewer(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")], git_dir)
    row, bus = work_row(head), Bus()
    row["result"]["review_state"] = {
        "strong_review": {
            "state": "requested",
            "head": head,
            "job_id": "01a19cc5-0000-7000-8000-000000000009",
            "model": "muse-spark-1.3",
            "attempt": 5,
            "next_attempt_at": NOW + 6 * 3600,
            "tried": [{"family": "meta", "failure": "x", "how": "substituted"}] * 5,
        }
    }
    out = bus.sweep([row], state, doer)
    assert out["outcomes"] == {"direct_review_started": 1}
    assert "01a19cc5-0000-7000-8000-000000000009" in sr_of(row)["abandoned"]


def test_a_queued_hive_review_does_not_block_but_a_fix_in_flight_does(state, fleet, mirror):
    git_dir, head = mirror
    fleet.default["meta-muse"] = honest("muse-spark-1.3")
    doer = reviewer(state, fleet, [route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")], git_dir)
    row = work_row(head)
    row["result"]["review_state"] = {**rq.make_review_state("MiniMax-M3", [], attempt=1, now=NOW - 60)}
    queued_review = {
        "id": "01a19f00-0000-7000-8000-0000000000aa",
        "kind": "review:build:zeroclaw-20261102",
        "status": "queued",
        "parent_job_id": PARENT,
    }
    fix = {**queued_review, "id": "01a19f00-0000-7000-8000-0000000000bb", "kind": "build:zeroclaw", "status": "claimed"}
    for kids, want in (([queued_review], "direct_review_started"), ([fix], "review_in_flight")):
        st = DurableStateStore(MemoryBackend(), refresh_secs=0.0)
        doer.state = st
        mark_probed(doer, route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta"), passed=True)
        r = json.loads(json.dumps(row))
        outcome, _ = dc.closure_one(r, children=kids, pick=lambda row: [], submit=None, now=NOW, direct=doer)
        assert outcome == want


def test_every_repo_uses_the_one_contributor_muse_probe(state, fleet, mirror):
    """Contributor tier for every repo (operator 2026-11-03): one probe serves them all, never the standard tier."""
    git_dir, head = mirror
    muse = route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta")
    doer = reviewer(state, fleet, [muse], git_dir)  # probed for the contributor tier (graeae-hive)
    assert doer.plan(work_row(head), author="deepseek-flash", now=NOW).routes
    other = doer.plan(work_row(head, repo="mnemos", project="mnemos"), author="deepseek-flash", now=NOW)
    assert other.routes and all(r["model"] == "muse-spark-1.3-contributor" for r in other.routes)


def test_a_fallback_route_at_its_cap_is_skipped_not_overrun(state, fleet, mirror, monkeypatch):
    monkeypatch.setattr(rv, "ROUTE_CEILING", 1)  # the fleet's one slot per route, no profile raise
    git_dir, head = mirror
    routes = [
        route(fleet, "meta-muse", "muse-spark-1.3-contributor", "meta"),
        route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"),
    ]
    fleet.default["meta-muse"] = {"status": 503, "body": "overloaded"}
    fleet.default["deepseek-direct"] = honest("deepseek-flash")
    doer = reviewer(state, fleet, routes, git_dir)
    row = work_row(head)
    plan = doer.plan(row, author="MiniMax-M3", now=NOW)
    doer.route_in_flight["deepseek-direct"] = 1  # another review took DeepSeek's only slot after planning
    tid = doer.start(row, plan)
    rec = doer.result(tid)
    assert [(t["route"], t["failure"]) for t in rec["tried"]] == [
        ("meta-muse", "overloaded"),
        ("deepseek-direct", "busy"),
    ]
    assert fleet.calls("deepseek-direct") == [] and doer.route_in_flight["deepseek-direct"] == 1


def test_the_daily_cap_is_rechecked_before_every_paid_call(state, fleet, mirror, monkeypatch):
    git_dir, head = mirror
    muse = route(fleet, "deepseek-direct", "deepseek-flash", "deepseek")
    fleet.default["deepseek-direct"] = honest("deepseek-flash")
    doer = reviewer(state, fleet, [muse], git_dir)
    row = work_row(head)
    plan = doer.plan(row, author="MiniMax-M3", now=NOW)  # planned under the cap
    doer._spend(rv.DAILY_BUDGET_USD + 1.0)  # a concurrent review spent it meanwhile
    rec = doer.result(doer.start(row, plan))
    assert rec["failure"] == "budget" and fleet.calls() == []


def test_a_probe_is_not_started_once_the_daily_cap_is_spent(state, fleet, mirror):
    git_dir, head = mirror
    doer = reviewer(
        state, fleet, [route(fleet, "deepseek-direct", "deepseek-flash", "deepseek")], git_dir, probed=False
    )
    doer._spend(rv.DAILY_BUDGET_USD + 1.0)
    plan = doer.plan(work_row(head), author="MiniMax-M3", now=NOW)
    assert plan.probe_due and doer.start_probes(plan, dry_run=False) == [] and fleet.calls() == []


def test_a_repair_call_is_not_made_once_the_cap_is_spent(state, fleet, mirror):
    git_dir, head = mirror
    fleet.default["deepseek-direct"] = {"content": "looks fine"}
    doer = reviewer(state, fleet, [route(fleet, "deepseek-direct", "deepseek-flash", "deepseek")], git_dir)
    row = work_row(head)
    plan = doer.plan(row, author="MiniMax-M3", now=NOW)
    real = doer._spend
    doer._spend = lambda usd, calls=1: real(usd + rv.DAILY_BUDGET_USD)  # the first call reaches the cap
    rec = doer.result(doer.start(row, plan))
    assert rec["failure"] == "budget" and len(fleet.calls()) == 1


def test_a_probe_stops_between_variants_at_the_cap_and_records_no_conformance(state, fleet, mirror):
    git_dir, _head = mirror
    r = route(fleet, "deepseek-direct", "deepseek-flash", "deepseek")
    fleet.default["deepseek-direct"] = honest("deepseek-flash")
    doer = reviewer(state, fleet, [r], git_dir, probed=False)
    real = doer._spend
    doer._spend = lambda usd, calls=1: real(usd + rv.DAILY_BUDGET_USD)
    got = doer.run_probe(doer._route_model(r, {"repo": "mnemos"}))
    assert got["kind"] == "budget" and len(fleet.calls()) == 1
    assert doer.probe_record("deepseek-direct", "deepseek-flash") == {}  # retried later, not failed for 24 h
