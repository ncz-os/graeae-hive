"""Route health by a real completion, against fake routes (W2 drain, 2026-11-15).

The fakes reproduce what was measured on 2026-11-15 02:50Z: TYDEUS answers 200 with ``model: tydeus-coder`` for a
request for ``qwen38`` (its vLLM serves ``tydeus-coder arete-27b qwen38``), CERBERUS answers ``cerberus-reviewer``
for any name, and a route whose unit is dead can still list its model.
"""

from __future__ import annotations

import dataclasses

from hive.cp import reviewer
from hive.cp import route_probe as probe
from hive.cp import routes as cp_routes

NOW = 1_794_711_000.0


def _ok_body(model, text="ok"):
    return {"model": model, "choices": [{"message": {"role": "assistant", "content": text}, "finish_reason": "stop"}]}


class FakeNet:
    """``post`` over a dict of base_url -> behaviour (a callable of the request body, or an exception to raise)."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def __call__(self, url, body, headers, timeout):
        self.calls.append((url, body["model"], timeout))
        base = url.removesuffix("/chat/completions")
        behaviour = self.routes[base]
        if isinstance(behaviour, BaseException):
            raise behaviour
        return behaviour(body)


TYDEUS = probe.ProbeTarget("qwen38", "http://tydeus/v1", "qwen38")
CERBERUS = probe.ProbeTarget("cerberus-reviewer", "http://cerberus/v1", "cerberus-reviewer")


def test_a_healthy_route_answers_with_its_own_name():
    net = FakeNet({"http://cerberus/v1": lambda body: (200, _ok_body("cerberus-reviewer"))})
    result = probe.probe_route(CERBERUS, net, now=NOW)
    assert (result.ok, result.reason, result.served) == (True, probe.OK, "cerberus-reviewer")
    assert net.calls == [("http://cerberus/v1/chat/completions", "cerberus-reviewer", probe.DEFAULT_TIMEOUT_S)]


def test_tydeus_answering_tydeus_coder_for_qwen38_is_an_alias_mismatch_not_a_health_pass():
    net = FakeNet({"http://tydeus/v1": lambda body: (200, _ok_body("tydeus-coder"))})
    result = probe.probe_route(TYDEUS, net, now=NOW)
    assert (result.ok, result.reason) == (False, probe.ALIAS_MISMATCH)
    assert (result.requested, result.served) == ("qwen38", "tydeus-coder")


def test_a_declared_alias_is_not_a_mismatch():
    declared = dataclasses.replace(TYDEUS, aliases=("tydeus-coder", "arete-27b"))
    net = FakeNet({"http://tydeus/v1": lambda body: (200, _ok_body("tydeus-coder"))})
    assert probe.probe_route(declared, net, now=NOW).ok is True


def test_a_reasoning_model_that_answers_only_in_reasoning_is_alive():
    body = {"model": "qwen38", "choices": [{"message": {"content": None, "reasoning": "the user wants ok"}}]}
    net = FakeNet({"http://tydeus/v1": lambda b: (200, body)})
    assert probe.probe_route(TYDEUS, net, now=NOW).ok is True


def test_the_failure_modes_are_told_apart():
    cases = {
        "http_error": lambda b: (503, {"error": {"message": "overloaded"}}),
        "empty": lambda b: (200, {"model": "cerberus-reviewer", "choices": [{"message": {"content": ""}}]}),
        "bad_json": lambda b: (200, None),
    }
    for reason, behaviour in cases.items():
        result = probe.probe_route(CERBERUS, FakeNet({"http://cerberus/v1": behaviour}), now=NOW)
        assert (result.ok, result.reason) == (False, reason)
    timed_out = probe.probe_route(CERBERUS, FakeNet({"http://cerberus/v1": TimeoutError("slow")}), now=NOW)
    assert timed_out.reason == probe.TIMEOUT
    refused = probe.probe_route(CERBERUS, FakeNet({"http://cerberus/v1": ConnectionRefusedError("no")}), now=NOW)
    assert refused.reason == probe.TRANSPORT


def test_the_probe_never_raises_on_a_garbage_body():
    net = FakeNet({"http://cerberus/v1": lambda b: (200, {"choices": "nope"})})
    assert probe.probe_route(CERBERUS, net, now=NOW).ok is False


def test_failed_probes_open_the_circuit_at_once_and_the_pick_falls_through():
    net = FakeNet(
        {
            "http://tydeus/v1": lambda b: (200, _ok_body("tydeus-coder")),
            "http://cerberus/v1": lambda b: (503, {"error": "down"}),
            "http://deepseek/v1": lambda b: (200, _ok_body("deepseek-flash")),
        }
    )
    targets = [TYDEUS, CERBERUS, probe.ProbeTarget("deepseek-flash", "http://deepseek/v1", "deepseek-flash")]
    opened = cp_routes.route_circuit(probe.outcomes(probe.probe_all(targets, net, now=NOW)), NOW)
    assert opened == {
        "qwen38": NOW + cp_routes.ALIAS_MISMATCH_OPEN_SEC,
        "cerberus-reviewer": NOW + cp_routes.CIRCUIT_OPEN_SEC,
    }
    routes = [
        cp_routes.Route(id="tydeus-qwen38", model="qwen38", family="alibaba", launch="qwen38", location="local"),
        cp_routes.Route(id="cerberus-reviewer", model="cerberus-reviewer", family="meta", location="local"),
        cp_routes.Route(id="deepseek-flash", model="deepseek-flash", family="deepseek"),
    ]
    routes = [dataclasses.replace(r, saturated_until=cp_routes.breaker_until(r, opened)) for r in routes]
    picked = reviewer.pick_route(routes, authors=["claude-sonnet-5-5"], now=NOW)
    assert picked is not None and picked.id == "deepseek-flash"


def test_targets_come_from_the_zoder_config_with_its_aliases_and_only_free_providers():
    text = """
[[providers]]
id = "tydeus"
base_url = "http://tydeus/v1"
paid = false
auth = { type = "bearer", token = "local-none" }
serves = ["qwen38"]
model_aliases = [["qwen38", "tydeus-coder", "arete-27b"]]

[[providers]]
id = "cerberus"
base_url = "http://cerberus/v1"
paid = false
serves = ["cerberus-reviewer"]
model_aliases = [["cerberus-reviewer", "cerberus-narrator"]]

[[providers]]
id = "metered"
base_url = "https://api.example/v1"
paid = true
auth = { type = "bearer", token = "do-not-probe" }
serves = ["metered-model"]
"""
    targets = probe.targets_from_zoder_config(text)
    assert [t.route for t in targets] == ["qwen38", "cerberus-reviewer"]
    assert targets[0].aliases == ("arete-27b", "tydeus-coder") and targets[0].api_key == ""
    assert probe.targets_from_zoder_config(text, routes=["cerberus-reviewer"])[0].base_url == "http://cerberus/v1"
    net = FakeNet({"http://tydeus/v1": lambda b: (200, _ok_body("tydeus-coder"))})
    assert probe.probe_route(targets[0], net, now=NOW).ok is True, "the configured alias makes the reply acceptable"
    assert "do-not-probe" not in repr(targets)


def test_a_bad_url_keeps_its_own_cause_and_only_an_unreadable_body_is_no_json():
    import io
    import urllib.error
    from unittest import mock

    class Reply:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b"<html>not json</html>"

    with mock.patch("urllib.request.urlopen", return_value=Reply()):
        assert probe.http_post("http://x/v1/chat/completions", {}, {}, 1.0) == (200, None)
    with mock.patch("urllib.request.urlopen", side_effect=ValueError("unknown url type: 'bogus'")):
        try:
            probe.http_post("bogus://x", {}, {}, 1.0)
        except ValueError as exc:
            assert "unknown url type" in str(exc)
        else:
            raise AssertionError("a misconfigured base_url must keep its own cause, not read as an HTTP 200")
    err = urllib.error.HTTPError("http://x", 503, "busy", {}, io.BytesIO(b'{"error": "busy"}'))
    with mock.patch("urllib.request.urlopen", side_effect=err):
        assert probe.http_post("http://x", {}, {}, 1.0) == (503, {"error": "busy"})
