"""Characterisation: `doctor._http_send` (FB844).

`urllib.request.urlopen` is replaced with a fake transport that records the
`Request`, so the encoded body, headers and timeout are inspectable without a
socket, and every failure path can be exercised.
"""

from __future__ import annotations

import io
import json
import urllib.error

import pytest

from hive.workers import doctor

URL = "http://bus.test:8080"


class FakeResponse:
    def __init__(self, status, payload):
        self.status = status
        self._raw = json.dumps(payload).encode() if payload is not None else b""

    def read(self):
        return self._raw

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture
def bus(monkeypatch):
    monkeypatch.setattr(doctor, "HIVE_URL", URL)
    monkeypatch.setattr(doctor, "HIVE_BUS_TOKEN", "bus-token")
    monkeypatch.setattr(doctor, "HIVE_BUS_ADMIN_TOKEN", "admin-token")
    monkeypatch.setattr(doctor, "_urn", "urn:agent:doctor:test")
    return monkeypatch


@pytest.fixture
def transport(bus):
    calls = []

    def fake_urlopen(req, timeout=None):
        calls.append({"req": req, "timeout": timeout})
        return FakeResponse(200, {"ok": True})

    bus.setattr(doctor.urllib.request, "urlopen", fake_urlopen)
    return calls


def headers(req):
    return {k.lower(): v for k, v in req.headers.items()}


def test_a_200_returns_the_decoded_body(transport):
    assert doctor._http_send("GET", "/v1/jobs") == (200, {"ok": True})
    assert len(transport) == 1


def test_an_empty_body_decodes_to_none(transport, bus):
    bus.setattr(doctor.urllib.request, "urlopen", lambda req, timeout=None: FakeResponse(204, None))
    assert doctor._http_send("GET", "/v1/jobs") == (204, None)


def test_the_body_is_json_encoded_once_with_a_json_content_type(transport):
    doctor._http_send("POST", "/v1/jobs", {"a": 1, "b": [2, 3]})
    req = transport[0]["req"]
    assert req.data == json.dumps({"a": 1, "b": [2, 3]}).encode()
    assert json.loads(req.data) == {"a": 1, "b": [2, 3]}
    assert headers(req)["content-type"] == "application/json"


def test_no_body_sends_no_data_and_keeps_the_method(transport):
    doctor._http_send("DELETE", "/v1/jobs/x")
    req = transport[0]["req"]
    assert req.data is None
    assert req.get_method() == "DELETE"
    assert headers(req)["content-type"] == "application/json"


def test_a_non_2xx_is_returned_rather_than_raised(bus):
    def fake_urlopen(req, timeout=None):
        raise urllib.error.HTTPError(URL, 409, "conflict", {}, io.BytesIO(b'{"error": "nope"}'))

    bus.setattr(doctor.urllib.request, "urlopen", fake_urlopen)
    assert doctor._http_send("PATCH", "/v1/jobs/x", {"a": 1}) == (409, {"error": "nope"})


def test_a_non_2xx_with_an_unparsable_body_returns_none(bus):
    def fake_urlopen(req, timeout=None):
        raise urllib.error.HTTPError(URL, 502, "bad gateway", {}, io.BytesIO(b"<html>no</html>"))

    bus.setattr(doctor.urllib.request, "urlopen", fake_urlopen)
    assert doctor._http_send("GET", "/v1/jobs") == (502, None)


def test_a_transport_failure_becomes_no_answer_with_a_warning(bus, caplog):
    calls = []

    def fake_urlopen(req, timeout=None):
        calls.append(req)
        raise urllib.error.URLError("timed out")

    bus.setattr(doctor.urllib.request, "urlopen", fake_urlopen)
    with caplog.at_level("WARNING", logger="hive.doctor"):
        assert doctor._http_send("GET", "/v1/jobs") == (0, None)
    assert len(calls) == 1  # one attempt, never a silent retry
    assert any("timed out" in r.getMessage() for r in caplog.records)


def test_an_unset_url_short_circuits_without_a_call(bus, monkeypatch):
    bus.setattr(doctor, "HIVE_URL", "")
    calls = []
    bus.setattr(doctor.urllib.request, "urlopen", lambda *a, **k: calls.append(a))
    bus.setattr(doctor.fleet_inventory, "warn_once", lambda *a, **k: None)
    assert doctor._http_send("POST", "/v1/jobs", {"a": 1}) == (0, None)
    assert calls == []


def test_the_timeout_is_applied(transport):
    doctor._http_send("GET", "/v1/jobs")
    doctor._http_send("GET", "/v1/jobs", timeout=2.5)
    assert [c["timeout"] for c in transport] == [15.0, 2.5]


def test_the_url_is_the_base_plus_the_path_and_carries_no_credentials(transport):
    doctor._http_send("GET", "/v1/jobs?limit=5")
    req = transport[0]["req"]
    assert req.full_url == f"{URL}/v1/jobs?limit=5"
    assert "bus-token" not in req.full_url
    assert "admin-token" not in req.full_url


def test_the_bus_token_is_a_bearer_header(transport):
    doctor._http_send("GET", "/v1/jobs")
    assert headers(transport[0]["req"])["authorization"] == "Bearer bus-token"


def test_an_admin_path_uses_the_admin_token(transport):
    doctor._http_send("POST", "/v1/admin/jobs/reclassify", {"reason": "x"})
    assert headers(transport[0]["req"])["authorization"] == "Bearer admin-token"


def test_a_doctor_register_uses_the_admin_token(transport):
    doctor._http_send("POST", "/v1/agents/register", {"runtime": "doctor", "kind": "doctor"})
    req = transport[0]["req"]
    assert headers(req)["authorization"] == "Bearer admin-token"
    assert "x-hive-actor" not in headers(req)


def test_writes_carry_the_actor_header_when_the_urn_is_known(transport):
    doctor._http_send("POST", "/v1/jobs", {"a": 1})
    doctor._http_send("PATCH", "/v1/jobs/x", {"a": 1})
    assert headers(transport[0]["req"])["x-hive-actor"] == "urn:agent:doctor:test"
    assert headers(transport[1]["req"])["x-hive-actor"] == "urn:agent:doctor:test"


def test_reads_do_not_carry_the_actor_header(transport):
    doctor._http_send("GET", "/v1/jobs")
    assert "x-hive-actor" not in headers(transport[0]["req"])


def test_no_token_means_no_authorization_header(bus, transport):
    bus.setattr(doctor, "HIVE_BUS_TOKEN", "")
    doctor._http_send("GET", "/v1/jobs")
    assert "authorization" not in headers(transport[0]["req"])


def test_an_unset_urn_keeps_writes_actorless(bus, transport):
    bus.setattr(doctor, "_urn", "")
    doctor._http_send("POST", "/v1/jobs", {"a": 1})
    assert "x-hive-actor" not in headers(transport[0]["req"])
