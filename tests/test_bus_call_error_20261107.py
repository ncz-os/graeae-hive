"""Characterisation: the bus call error (FB981)."""

from __future__ import annotations

import io
import json
import urllib.error

import pytest

from hive.cp import bus_client
from hive.cp.bus_client import BusCallError, HttpBusClient


class FakeResponse:
    def __init__(self, body: bytes) -> None:
        self.body = body

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *exc_info: object) -> bool:
        return False

    def read(self) -> bytes:
        return self.body


def client(opener) -> HttpBusClient:
    return HttpBusClient("http://bus.test", "urn:hive:actor:test", timeout=1.0, opener=opener)


def raising(exc: BaseException):
    def opener(request, timeout):
        raise exc

    return opener


def test_it_is_a_runtime_error():
    assert issubclass(BusCallError, RuntimeError)
    assert issubclass(BusCallError, Exception)
    assert not issubclass(BusCallError, ValueError)


def test_the_message_is_preserved():
    error = BusCallError("the bus refused")
    assert str(error) == "the bus refused"
    assert error.args == ("the bus refused",)


def test_status_defaults_to_none():
    assert BusCallError("m").status is None


def test_status_is_carried():
    assert BusCallError("m", status=503).status == 503


def test_detail_defaults_to_empty():
    assert BusCallError("m").detail == ""


def test_detail_is_carried():
    assert BusCallError("m", detail="job is running").detail == "job is running"


def test_status_is_keyword_only():
    with pytest.raises(TypeError):
        BusCallError("m", 500)


def test_an_http_error_becomes_a_bus_call_error():
    body = b'{"detail":"job is running"}'
    error = urllib.error.HTTPError("http://bus.test/x", 422, "Unprocessable", None, io.BytesIO(body))
    with pytest.raises(BusCallError) as caught:
        client(raising(error)).requeue("job-1", "why")
    assert caught.value.status == 422
    assert caught.value.detail == "job is running"
    assert str(caught.value).startswith("HTTP 422 ")
    assert bus_client.REQUEUE_PATH in str(caught.value)


def test_an_empty_error_body_leaves_no_trailer():
    error = urllib.error.HTTPError("http://bus.test/x", 404, "Not Found", None, None)
    with pytest.raises(BusCallError) as caught:
        client(raising(error)).requeue("job-1", "why")
    assert caught.value.status == 404
    assert caught.value.detail == ""
    assert str(caught.value).endswith(bus_client.REQUEUE_PATH)


def test_a_non_object_error_body_yields_no_detail():
    error = urllib.error.HTTPError("http://bus.test/x", 400, "Bad", None, io.BytesIO(b'["nope"]'))
    with pytest.raises(BusCallError) as caught:
        client(raising(error)).requeue("job-1", "why")
    assert caught.value.status == 400
    assert caught.value.detail == ""


def test_a_transport_failure_has_no_status():
    error = urllib.error.URLError("connection refused")
    with pytest.raises(BusCallError) as caught:
        client(raising(error)).requeue("job-1", "why")
    assert caught.value.status is None
    assert caught.value.detail == ""
    assert str(caught.value).startswith(f"{bus_client.REQUEUE_PATH}: ")


def test_a_successful_call_returns_the_payload():
    payload = {"job_ids": ["job-1"]}
    result = client(lambda request, timeout: FakeResponse(json.dumps(payload).encode())).requeue("job-1", "why")
    assert result == payload


def test_an_empty_response_is_an_empty_mapping():
    assert client(lambda request, timeout: FakeResponse(b"")).requeue("job-1", "why") == {}


def test_a_non_json_response_is_wrapped_raw():
    result = client(lambda request, timeout: FakeResponse(b"not json")).requeue("job-1", "why")
    assert result == {"raw": "not json"}


def test_a_non_object_json_response_is_wrapped_result():
    result = client(lambda request, timeout: FakeResponse(b"[1, 2]")).requeue("job-1", "why")
    assert result == {"result": [1, 2]}


def test_the_actor_header_is_sent():
    seen: dict[str, object] = {}

    def opener(request, timeout):
        seen["url"] = request.full_url
        seen["method"] = request.get_method()
        seen["headers"] = {key.lower(): value for key, value in request.headers.items()}
        seen["body"] = json.loads(request.data.decode())
        return FakeResponse(b"{}")

    client(opener).requeue("job-1", "why")
    assert seen["url"] == f"http://bus.test{bus_client.REQUEUE_PATH}"
    assert seen["method"] == "POST"
    assert seen["headers"][bus_client.ACTOR_HEADER.lower()] == "urn:hive:actor:test"
    assert seen["body"] == {"job_ids": ["job-1"], "reason": "why"}
