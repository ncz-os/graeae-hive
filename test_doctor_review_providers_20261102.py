"""Doctor review provider routes: Anthropic Messages API, xAI, and the gated Codex rung (2026-11-02).

Operator: "We can also start using monthly Claude API credits on review",
then "You can also add codex to doctor ... we also have xAI". Every reviewer
is a FAKE HTTP server on loopback; key values are placeholders and are never
printed.
"""

# ruff: noqa: F811 -- the shared fixtures are imported by name and requested as arguments
from __future__ import annotations

import json
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from hive.workers import doctor_closure as dc
from hive.workers import doctor_review as rv
from hive.workers import route_breaker as rb
from test_doctor_owned_review_20261102 import (  # noqa: F401 -- fixtures are used by name
    GOOD,
    HEAD_RE,
    NOW,
    Bus,
    Clock,
    fleet,
    git,
    honest,
    mark_probed,
    mirror,
    reviewer,
    route,
    sr_of,
    state,
    table_only,
    work_row,
)

KEY = "placeholder-review-key-0001"
SWITCH_ON = {"ANTHROPIC_REVIEW_API_KEY": KEY, "HIVE_DOCTOR_ANTHROPIC_REVIEW": "1"}


class Messages:
    """A fake Messages API: ``/<route>/v1/messages`` answers from a script; requests and headers are kept."""

    def __init__(self):
        self.scripts: dict[str, list] = {}
        self.default: dict[str, object] = {}
        self.requests: list[tuple[str, str, dict, dict]] = []
        fake = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *a):
                return None

            def do_POST(self):  # noqa: N802
                parts = self.path.strip("/").split("/")
                body = json.loads(self.rfile.read(int(self.headers["content-length"])))
                fake.requests.append((parts[0], "/".join(parts[1:]), dict(self.headers.items()), body))
                script = fake.scripts.get(parts[0]) or []
                action = script.pop(0) if script else fake.default.get(parts[0])
                if callable(action):
                    action = action(body)
                action = action or {"status": 500, "body": "no script"}
                if "status" in action:
                    data = str(action.get("body") or "").encode()
                    self.send_response(action["status"])
                else:
                    payload = {
                        "id": "msg_fake",
                        "type": "message",
                        "role": "assistant",
                        "model": action.get("model", body["model"]),
                        "content": action.get("blocks") or [{"type": "text", "text": action["text"]}],
                        "stop_reason": action.get("stop", "end_turn"),
                        "usage": action.get("usage", {"input_tokens": 1000, "output_tokens": 100}),
                    }
                    data = json.dumps(payload).encode()
                    self.send_response(200)
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def base(self, rid):
        return f"http://127.0.0.1:{self.port}/{rid}/v1"

    def calls(self, rid=None):
        return [r for r in self.requests if rid is None or r[0] == rid]

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def api():
    fake = Messages()
    yield fake
    fake.close()


def honest_claude(model=None):
    def answer(body):
        user = body["messages"][0]["content"]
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
        return {
            "model": model or body["model"],
            "blocks": [{"type": "thinking", "thinking": ""}, {"type": "text", "text": json.dumps(verdict)}],
        }

    return answer


def anthropic_route(api, model="claude-sonnet-5-5", **over):
    doc_route = next(r for r in rv.load_profiles()["routes"] if r["id"] == "anthropic")
    out = {k: v for k, v in doc_route.items() if not k.startswith("_")}
    out.update({"base_url": api.base("anthropic"), "model": model, "phases": ["review"], **over})
    return out


def _one(r, head, env=None, **kw):
    return rv.review_on_route(
        r,
        rv.profile_for(r),
        f"Head sha (echo it as reviewed_head): {head}\n",
        head,
        urlopen=urllib.request.urlopen,
        clock=Clock(),
        env=SWITCH_ON if env is None else env,
        **kw,
    )


# ── 1. the Messages API client ──────────────────────────────────────────────


def test_a_content_block_reply_is_a_verdict_and_the_request_is_the_messages_shape(api):
    head = "c" * 40
    api.scripts["anthropic"] = [
        {
            "blocks": [
                {"type": "thinking", "thinking": ""},
                {"type": "text", "text": json.dumps({**GOOD, "reviewed_head": head})},
            ]
        }
    ]
    got = _one(anthropic_route(api), head)
    assert got["verdict"]["verdict"] == "approve" and got["repaired"] is False
    assert got["served_model"] == "claude-sonnet-5-5"
    (rid, path, headers, body) = api.calls()[0]
    headers = {k.lower(): v for k, v in headers.items()}
    assert path == "v1/messages"
    assert headers["x-api-key"] == KEY and headers["anthropic-version"] == "2023-06-01"
    assert "authorization" not in headers
    assert body["model"] == "claude-sonnet-5-5" and body["max_tokens"] == 16000
    assert body["system"] and [m["role"] for m in body["messages"]] == ["user"]
    assert body["output_config"]["format"]["type"] == "json_schema"
    assert "temperature" not in body and "response_format" not in body


def test_the_key_is_read_from_the_review_env_var_only(api):
    head = "c" * 40
    api.default["anthropic"] = {"text": json.dumps({**GOOD, "reviewed_head": head})}
    _one(anthropic_route(api), head, env={"ANTHROPIC_API_KEY": "other-key", "HIVE_DOCTOR_ANTHROPIC_REVIEW": "1"})
    headers = {k.lower(): v for k, v in api.calls()[0][2].items()}
    assert "x-api-key" not in headers  # ANTHROPIC_API_KEY is never used


def test_a_prose_reply_gets_one_repair_call(api):
    head = "c" * 40
    api.scripts["anthropic"] = [
        {"text": "I looked at the diff and it seems fine to me."},
        {"text": json.dumps({**GOOD, "reviewed_head": head})},
    ]
    got = _one(anthropic_route(api), head)
    assert got["verdict"]["verdict"] == "approve" and got["repaired"] is True
    repair = api.calls()[1][3]["messages"]
    assert [m["role"] for m in repair] == ["user", "assistant", "user"]
    assert "ONLY the JSON verdict" in repair[-1]["content"]


def test_truncation_and_refusal_are_never_a_verdict(api):
    head = "c" * 40
    api.scripts["anthropic"] = [
        {"text": '{"verdict": "approve", "reviewed_head": "' + head, "stop": "max_tokens"},
        {"text": '{"verdict": "appr', "stop": "max_tokens"},
    ]
    assert _one(anthropic_route(api), head)["failure"] == "truncated"
    api.scripts["anthropic"] = [{"text": "", "stop": "refusal"}]
    got = _one(anthropic_route(api), head)
    assert got["verdict"] is None and got["failure"] == "refusal" and got["repaired"] is False


@pytest.mark.parametrize(
    "status, body, kind",
    [
        (429, '{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}', "rate_limit"),
        (529, '{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}', "overloaded"),
        (
            400,
            '{"type":"error","error":{"type":"invalid_request_error","message":"Your credit balance is too low to '
            'access the Anthropic API. Please go to Plans & Billing to upgrade or purchase credits."}}',
            "credit",
        ),
        (401, '{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}', "auth"),
        (403, '{"type":"error","error":{"type":"permission_error","message":"no"}}', "auth"),
    ],
)
def test_messages_api_error_classes(api, status, body, kind):
    api.scripts["anthropic"] = [{"status": status, "body": body}]
    got = _one(anthropic_route(api), "c" * 40)
    assert got["failure"] == kind and len(api.calls()) == 1  # never retried, never repaired


def test_a_refused_output_format_is_asked_once_without_it(api):
    head = "c" * 40
    api.scripts["anthropic"] = [
        {"status": 400, "body": '{"type":"error","error":{"type":"invalid_request_error","message":"output_config"}}'},
        {"text": json.dumps({**GOOD, "reviewed_head": head})},
    ]
    got = _one(anthropic_route(api), head)
    assert got["verdict"] and "output_config" not in api.calls()[1][3]


def test_cost_comes_from_the_messages_usage_block_and_the_profile_price():
    prof = rv.profile_for({"kind": "anthropic", "model": "claude-sonnet-5-5", "family": "anthropic"})
    usage = {
        "input_tokens": 1000,
        "output_tokens": 100,
        "cache_read_input_tokens": 2000,
        "cache_creation_input_tokens": 400,
    }
    assert rv.cost_of(usage, prof) == pytest.approx((1000 * 2.0 + 2000 * 0.10 + 400 * 2.50 + 100 * 10.0) / 1e6)
    opus = rv.profile_for({"kind": "anthropic", "model": "claude-opus-5-5", "family": "anthropic"})
    haiku = rv.profile_for({"kind": "anthropic", "model": "claude-haiku-5-5", "family": "anthropic"})
    assert (opus.name, opus.price_in_per_mtok, opus.price_out_per_mtok) == ("anthropic-opus", 4.0, 20.0)
    assert (haiku.name, haiku.price_in_per_mtok, haiku.price_out_per_mtok) == ("anthropic-haiku", 0.10, 0.50)
    assert opus.tier == haiku.tier == prof.tier == 4


def test_a_credit_wall_opens_until_funded_and_alerts_once():
    alerts = []
    clock = Clock()
    br = rb.Breakers(None, clock=clock, alert=lambda t, p: alerts.append(p), env={})
    br.failure("anthropic", rb.CREDIT, key_env="ANTHROPIC_REVIEW_API_KEY")
    allowed, why, until = br.check("anthropic", take_probe=False)
    assert not allowed and "credit" in why and until == NOW + rb.CREDIT_RECHECK_SEC
    clock.t = until + 1
    assert br.check("anthropic")[0]  # one half-open recheck
    br.failure("anthropic", rb.CREDIT, key_env="ANTHROPIC_REVIEW_API_KEY")  # still unfunded
    assert [a["kind"] for a in alerts] == ["route_credit_exhausted"]
    assert all(KEY not in json.dumps(a) for a in alerts)
    br.success("anthropic")
    br.failure("anthropic", rb.CREDIT)
    assert len(alerts) == 2  # a new episode alerts again


# ── 2. enable switches and the budget ───────────────────────────────────────


@pytest.mark.parametrize(
    "env, enabled",
    [
        ({}, False),
        ({"ANTHROPIC_REVIEW_API_KEY": KEY}, False),
        ({"HIVE_DOCTOR_ANTHROPIC_REVIEW": "1"}, False),
        ({"ANTHROPIC_REVIEW_API_KEY": KEY, "HIVE_DOCTOR_ANTHROPIC_REVIEW": "0"}, False),
        ({"ANTHROPIC_API_KEY": KEY, "HIVE_DOCTOR_ANTHROPIC_REVIEW": "1"}, False),
        (SWITCH_ON, True),
    ],
)
def test_the_anthropic_route_needs_both_the_key_and_the_switch(env, enabled):
    routes, status = rv.extra_routes(env=env)
    assert ("anthropic" in {r["id"] for r in routes}) is enabled
    assert status["anthropic"].startswith("enabled" if enabled else "disabled")
    assert KEY not in json.dumps(status)


def test_the_overall_cap_rises_by_the_route_cap_only_while_enabled(state, monkeypatch):
    monkeypatch.setattr(rv, "DAILY_BUDGET_USD", 5.0)
    off = reviewer(state, None, [], None, env={"ANTHROPIC_REVIEW_API_KEY": KEY}, probed=False)
    on = reviewer(state, None, [], None, env=SWITCH_ON, probed=False)
    capped = reviewer(state, None, [], None, env={**SWITCH_ON, "HIVE_DOCTOR_ANTHROPIC_DAILY_USD": "2.5"}, probed=False)
    xai = reviewer(state, None, [], None, env={"XAI_API_KEY": KEY}, probed=False)
    assert (off.daily_budget(), on.daily_budget(), capped.daily_budget()) == (5.0, 11.0, 7.5)
    assert xai.daily_budget() == 5.0  # xAI has its own cap but does not raise the overall one
    assert "spend_today=$0.00/11.00" in on.stats_line([]) and "route anthropic: enabled cap $6.00" in on.stats_line([])
    assert "route anthropic: disabled: HIVE_DOCTOR_ANTHROPIC_REVIEW is not 1" in off.stats_line([])


def test_the_route_cap_is_enforced_before_every_call(state, api, mirror):
    git_dir, head = mirror
    doer = reviewer(state, None, [], git_dir, env=SWITCH_ON, probed=False, is_strong=lambda m: True)
    r = anthropic_route(api)
    mark_probed(doer, r, passed=True)
    prof = rv.profile_for(r)
    assert doer._budget_ok(prof, "anthropic")
    doer._spend_on("anthropic", 6.0)
    assert not doer._budget_ok(prof, "anthropic")
    plan = doer.plan(work_row(head), author="MiniMax-M3", now=NOW)
    assert ("anthropic", "route daily cap $6.00 spent") in plan.waiting and plan.routes == []


# ── 3. routing: family exclusion, priority, models ──────────────────────────


def _doer_with(state, api, fleet, git_dir, extra=(), env=SWITCH_ON):
    routes = [route(fleet, "deepseek-direct", "deepseek-flash", "deepseek"), *extra]
    doer = reviewer(state, fleet, routes, git_dir, env=env, is_strong=lambda m: True)
    doer.doc = {
        **doer.doc,
        "routes": [
            {**r, "base_url": api.base("anthropic")} if r["id"] == "anthropic" else r for r in doer.doc["routes"]
        ],
    }
    mark_probed(doer, anthropic_route(api), passed=True)
    return doer


@pytest.mark.parametrize(
    "author, branch",
    [("claude-opus-5-5", "hv/work"), ("opus", "hv/work"), ("claude-code", "hv/work"), ("MiniMax-M3", "opus/doctor-x")],
)
def test_claude_never_reviews_an_anthropic_authored_row(state, api, fleet, mirror, author, branch):
    git_dir, head = mirror
    doer = _doer_with(state, api, fleet, git_dir)
    row = work_row(head, author=author, head_branch=branch)
    plan = doer.plan(row, author=author, now=NOW)
    assert "anthropic" not in [r["id"] for r in plan.routes]
    assert ("anthropic", "author family anthropic") in plan.skipped


def test_an_opus_authored_row_is_refused_even_by_a_quorum_that_names_anthropic(monkeypatch):
    monkeypatch.setattr(dc, "quorum_strong", lambda m: True)
    row = {"head_branch": "opus/doctor-anthropic-route-20261102"}
    assert not dc._counts_for_merge(row, "claude-sonnet-5-5", "opus")
    assert not dc._counts_for_merge({"head_branch": "hv/x"}, "claude-haiku-5-5", "claude-opus-5-5")
    assert dc._counts_for_merge({"head_branch": "hv/x"}, "claude-sonnet-5-5", "MiniMax-M3")


def test_anthropic_is_the_lowest_priority_route_except_on_a_high_risk_row(state, api, fleet, mirror):
    git_dir, head = mirror
    doer = _doer_with(state, api, fleet, git_dir)
    plan = doer.plan(work_row(head), author="MiniMax-M3", now=NOW)
    assert [r["id"] for r in plan.routes] == ["deepseek-direct", "anthropic"]
    row = work_row(head)
    row["result"]["files_changed"] = ["deploy/doctor.container", "a.py"]
    plan = doer.plan(row, author="MiniMax-M3", now=NOW)
    assert [r["id"] for r in plan.routes] == ["anthropic", "deepseek-direct"]


def test_the_model_follows_the_diff_and_alternatives_need_their_own_probe(state, api, fleet, mirror):
    git_dir, head = mirror
    doer = _doer_with(state, api, fleet, git_dir)
    r = {**anthropic_route(api), "default_model": "claude-sonnet-5-5"}
    small = rv.DiffPlan(["a.py"], [[("a.py", "x")]], size=100)
    risky = rv.DiffPlan(["deploy/x.service"], [[("deploy/x.service", "x")]], size=50000)
    big = rv.DiffPlan(["a.py"], [[("a.py", "x")]], size=50000)
    assert {doer._select_model(r, d, NOW) for d in (small, risky, big)} == {"claude-sonnet-5-5"}  # unprobed
    plan = doer.plan(work_row(head), author="MiniMax-M3", now=NOW)
    assert {(p["id"], p["model"]) for p in plan.probe_due} == {
        ("anthropic", "claude-haiku-5-5"),
        ("anthropic", "claude-opus-5-5"),
    }
    for m in ("claude-haiku-5-5", "claude-opus-5-5"):
        mark_probed(doer, {**r, "model": m}, passed=True)
    assert doer._select_model(r, small, NOW) == "claude-haiku-5-5"
    assert doer._select_model(r, risky, NOW) == "claude-opus-5-5"
    assert doer._select_model(r, big, NOW) == "claude-sonnet-5-5"  # Opus never by default


def test_an_anthropic_review_is_recorded_with_the_model_that_answered(state, api, fleet, mirror, monkeypatch):
    git_dir, head = mirror
    monkeypatch.setattr(dc, "quorum_strong", lambda m: True)
    doer = _doer_with(state, api, fleet, git_dir)
    doer.breakers.failure("deepseek-direct", "quota", reset_at=NOW + 3600)
    api.default["anthropic"] = honest_claude()
    row, bus = work_row(head), Bus()
    bus.sweep([row], state, doer)
    bus.sweep([row], state, doer)
    rs = row["result"]["review_state"]
    # a two-line diff is small: the Haiku model, probed in the same sweep, reviewed it
    assert rs["doctor_reviews"][-1]["ran_as"] == "claude-haiku-5-5"
    assert rs["doctor_reviews"][-1]["reviewed_head"] == head
    assert rs["state"] == "approved_mergeable" and rs["reviewed_sha"] == head
    # every call (the review and the alternative models' probes) is charged at its own model's price
    prices = {"claude-sonnet-5-5": (2.0, 10.0), "claude-haiku-5-5": (0.10, 0.50), "claude-opus-5-5": (4.0, 20.0)}
    want = sum((1000 * prices[b["model"]][0] + 100 * prices[b["model"]][1]) / 1e6 for _r, _p, _h, b in api.calls())
    assert doer.route_spent_today("anthropic") == pytest.approx(want)
    assert any(b["model"] == "claude-haiku-5-5" and "hv/work" in b["messages"][0]["content"] for *_x, b in api.calls())


def test_the_conformance_probe_runs_on_the_messages_api(state, api, fleet, mirror):
    git_dir, _head = mirror
    doer = _doer_with(state, api, fleet, git_dir)
    api.default["anthropic"] = honest_claude("claude-sonnet-5-5")
    got = doer.run_probe(anthropic_route(api))
    assert got["passed"] and len(api.calls("anthropic")) == 2


# ── 4. xAI ──────────────────────────────────────────────────────────────────


def test_xai_profile_family_and_route_switches():
    r = {"id": "xai-direct", "model": "grok-4.7", "family": "xai", "kind": "openai"}
    prof = rv.profile_for(r)
    assert (prof.name, prof.json_mode, prof.price_in_per_mtok, prof.price_out_per_mtok) == (
        "xai-grok",
        "json_object",
        2.0,
        6.0,
    )
    assert prof.quota_is_credit
    assert rv.review_queue.family_of("grok-4.7") == "xai"
    on, status = rv.extra_routes(env={"XAI_API_KEY": KEY})
    assert [x["id"] for x in on] == ["xai-direct"] and on[0]["daily_cap_usd"] == 2.0
    assert rv.extra_routes(env={"XAI_API_KEY": KEY, "HIVE_DOCTOR_XAI_REVIEW": "0"})[0] == []
    assert rv.extra_routes(env={})[1]["xai-direct"] == "disabled: XAI_API_KEY not set"


def test_xai_credit_exhaustion_is_a_credit_wall(fleet):
    r = route(fleet, "xai-direct", "grok-4.7", "xai")
    fleet.scripts["xai-direct"] = [{"status": 402, "body": "insufficient credits"}]
    assert _one(r, "c" * 40, env={})["failure"] == "credit"


def test_xai_never_reviews_an_xai_authored_row_and_ranks_after_deepseek(state, api, fleet, mirror):
    git_dir, head = mirror
    env = {"XAI_API_KEY": KEY}
    routes = [route(fleet, "deepseek-direct", "deepseek-flash", "deepseek")]
    doer = reviewer(state, fleet, routes, git_dir, env=env, is_strong=lambda m: True)
    doer.doc = {**doer.doc, "routes": [{**r, "base_url": fleet.base("xai-direct")} for r in doer.doc["routes"]]}
    mark_probed(doer, {"id": "xai-direct", "model": "grok-4.7"}, passed=True)
    plan = doer.plan(work_row(head), author="MiniMax-M3", now=NOW)
    assert [r["id"] for r in plan.routes] == ["deepseek-direct", "xai-direct"]
    plan = doer.plan(work_row(head, author="grok-4.7"), author="grok-4.7", now=NOW)
    assert ("xai-direct", "author family xai") in plan.skipped


# ── 5. the Codex rung: switch, scope, caps, model ───────────────────────────

CODEX = {"id": "codex-worker", "model_id": "gpt-6-luna", "family": "openai", "kind": "codex"}


def _codex_case(state, fleet, git_dir, head, env, *, files=("deploy/x.service",), author="MiniMax-M3", **row_over):
    routes = [route(fleet, "deepseek-direct", "deepseek-flash", "deepseek")]
    doer = reviewer(state, fleet, routes, git_dir, env=env)
    doer.breakers.failure("deepseek-direct", "quota", reset_at=NOW + 3600)
    row = work_row(head, author=author, **row_over)
    row["result"]["files_changed"] = list(files)
    return doer, row


def _sweep(bus, row, state, doer):
    return bus.sweep([row], state, doer, pick=lambda r: [dict(CODEX)])


def test_codex_is_off_by_default(state, fleet, mirror):
    git_dir, head = mirror
    doer, row = _codex_case(state, fleet, git_dir, head, {})
    bus = Bus()
    out = _sweep(bus, row, state, doer)
    assert out["outcomes"] == {"all_reviewers_unavailable": 1} and bus.submitted == []
    assert "HIVE_DOCTOR_CODEX_REVIEW is not 1" in sr_of(row)["unavailable"]["routes"]["codex-worker"]


def test_codex_runs_luna_for_a_high_risk_row_or_when_every_route_is_open(state, fleet, mirror):
    git_dir, head = mirror
    doer, row = _codex_case(state, fleet, git_dir, head, {"HIVE_DOCTOR_CODEX_REVIEW": "1"})
    bus = Bus()
    assert _sweep(bus, row, state, doer)["outcomes"] == {"strong_review_requested": 1}
    assert bus.submitted == [("gpt-6-luna", "openai")]
    # a row that is not high-risk: Codex only because every other strong route is open
    doer2, row2 = _codex_case(state, fleet, git_dir, head, {"HIVE_DOCTOR_CODEX_REVIEW": "1"}, files=("a.py",))
    plan = doer2.plan(row2, author="MiniMax-M3", now=NOW)
    assert plan.all_open and doer2.codex_gate(row2, plan, author="MiniMax-M3", now=NOW)[0] is False  # busy 1/1


def test_codex_is_refused_on_a_low_risk_row_with_a_healthy_route_family(state, fleet, mirror):
    git_dir, head = mirror
    doer, row = _codex_case(state, fleet, git_dir, head, {"HIVE_DOCTOR_CODEX_REVIEW": "1"}, files=("a.py",))
    plan = doer.plan(row, author="MiniMax-M3", now=NOW)
    plan.breaker_open = 0  # a route skipped for another reason (fixer family, key unset)
    ok, why = doer.codex_gate(row, plan, author="MiniMax-M3", now=NOW)
    assert not ok and "high-risk row or when every other strong route is breaker-open" in why


def test_codex_never_reviews_an_openai_authored_row(state, fleet, mirror):
    git_dir, head = mirror
    doer, row = _codex_case(state, fleet, git_dir, head, {"HIVE_DOCTOR_CODEX_REVIEW": "1"}, author="gpt-6-luna")
    ok, why = doer.codex_gate(row, doer.plan(row, author="gpt-6-luna", now=NOW), author="gpt-6-luna", now=NOW)
    assert not ok and "OpenAI-authored" in why


def test_codex_caps_four_a_day_and_one_in_flight(state, fleet, mirror):
    git_dir, head = mirror
    doer, row = _codex_case(state, fleet, git_dir, head, {"HIVE_DOCTOR_CODEX_REVIEW": "1"})
    plan = doer.plan(row, author="MiniMax-M3", now=NOW)
    assert doer.codex_gate(row, plan, author="MiniMax-M3", now=NOW)[0]
    doer.codex_note("job-1", "r1", NOW)
    assert doer.codex_gate(row, plan, author="MiniMax-M3", now=NOW) == (False, "codex busy 1/1")
    doer.codex_release("job-1")
    for n in range(2, 5):
        doer.codex_note(f"job-{n}", "r", NOW)
        doer.codex_release(f"job-{n}")
    assert doer.codex_counts(NOW) == (4, 0)
    assert doer.codex_gate(row, plan, author="MiniMax-M3", now=NOW) == (False, "codex daily cap 4 spent")


def test_a_finished_codex_child_releases_its_slot(state, fleet, mirror):
    git_dir, head = mirror
    doer, row = _codex_case(state, fleet, git_dir, head, {"HIVE_DOCTOR_CODEX_REVIEW": "1"})
    bus = Bus()
    _sweep(bus, row, state, doer)
    jid = sr_of(row)["job_id"]
    assert doer.codex_counts(NOW) == (1, 1)
    child = {"id": jid, "kind": "review:x", "status": "failed", "parent_job_id": row["id"], "result": {}}
    dc._release_codex(doer, row["result"]["review_state"], [child], dry_run=True)
    assert doer.codex_counts(NOW) == (1, 1)  # never in a dry run
    dc._release_codex(doer, row["result"]["review_state"], [child], dry_run=False)
    assert doer.codex_counts(NOW) == (1, 0)


@pytest.mark.parametrize(
    "marker, model",
    [
        (None, "gpt-6-luna"),
        ("gpt-6.2-sol", "gpt-6.2-sol"),
        ("gpt-6-astra", ""),
        ("gpt-6.2-astra", ""),
        ("gpt-6.1-terra", "gpt-6-luna"),
        ("gpt-6-sol", "gpt-6-luna"),
    ],
)
def test_codex_model_is_luna_unless_the_operator_marks_sol_and_never_astra(state, marker, model):
    doer = rv.DoctorReviewer(
        billing_for_endpoint=lambda _url: "local",  # fixture services
        routes=lambda _: [],
        state=state,
        breakers=rb.Breakers(state),
        mirror=lambda *_: None,
        env={"HIVE_DOCTOR_CODEX_REVIEW": "1"},
        executor=rv._Inline(),
    )
    row = work_row("a" * 40, codex_review_model=marker)
    assert doer.codex_model(row) == model
    if not model:
        ok, why = doer.codex_gate(row, rv.Plan(), author="MiniMax-M3", now=NOW)
        assert not ok and "never-used" in why
