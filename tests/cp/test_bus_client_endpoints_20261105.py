"""The HTTP adapter must call the endpoints the bus actually serves."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from hive.cp import bus_client


class _Resp:
    def __init__(self, body=b"{}"):
        self._body = body

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def _client(seen):
    def opener(request, timeout):
        seen.append(request)
        return _Resp(b'{"ok": ["j1"]}')

    return bus_client.HttpBusClient("http://bus.example:5005", "urn:agent:cp:test", opener=opener)


def test_review_token_stays_on_the_fixed_review_endpoints(monkeypatch):
    seen = []
    client = _client(seen)
    monkeypatch.setenv("HIVE_BUS_TOKEN", "fixture-token")
    client.submit_review("j", "bounded", "pick")
    client.reroute_review("j", "bounded", "reroute")
    client.submit_job({"kind": "fixture"})
    assert [r.unredirected_hdrs.get("X-hive-token") for r in seen] == ["fixture-token", "fixture-token", None]
    assert all("X-hive-token" not in r.headers for r in seen)


def test_authenticated_review_refuses_redirects_before_replaying_credentials_or_mutations(monkeypatch):
    seen = []

    class Redirect(BaseHTTPRequestHandler):
        status = 302

        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length") or 0))
            seen.append((self.path, self.headers.get("X-Hive-Token")))
            self.send_response(self.status)
            self.send_header("Location", f"http://localhost:{self.server.server_port}/redirected")
            self.end_headers()

        def do_GET(self):
            seen.append((self.path, self.headers.get("X-Hive-Token")))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    monkeypatch.setenv("HIVE_BUS_TOKEN", "fixture-token")
    with HTTPServer(("127.0.0.1", 0), Redirect) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        try:
            cp = bus_client.HttpBusClient(f"http://127.0.0.1:{server.server_port}", "fixture-actor")
            for code in (301, 302, 303, 307, 308):
                Redirect.status = code
                with pytest.raises(bus_client.BusCallError) as raised:
                    cp.submit_review("parent", "bounded", "pick")
                assert raised.value.status == code
        finally:
            server.shutdown()
            thread.join(2)
    assert seen == [(bus_client.REVIEW_PATH, "fixture-token")] * 5


def test_requeue_posts_the_job_id_list_to_the_real_admin_endpoint():
    seen = []
    _client(seen).requeue("j1", "host daemon fault", failed_hosts=("h1",))
    request = seen[0]
    assert request.full_url == "http://bus.example:5005/v1/admin/jobs/requeue"
    assert request.get_method() == "POST"
    assert json.loads(request.data) == {"job_ids": ["j1"], "reason": "host daemon fault"}
    assert request.get_header("X-hive-actor") == "urn:agent:cp:test"


def test_submit_review_posts_the_route_pin_to_the_real_admin_endpoint(monkeypatch):
    monkeypatch.setenv("HIVE_PAID_REVIEW_ADMISSION", "1")
    seen = []
    _client(seen).submit_review("j1", "cerberus-reviewer", "head_match")
    request = seen[0]
    assert request.full_url == "http://bus.example:5005/v1/admin/jobs/review"
    assert request.get_method() == "POST"
    assert json.loads(request.data) == {
        "job_id": "j1",
        "reviewer_route": "cerberus-reviewer",
        "reason": "head_match",
        "automatic": True,
    }
    assert request.get_header("X-hive-actor") == "urn:agent:cp:test"


def test_an_http_refusal_carries_the_status_and_the_detail():
    import io
    import urllib.error

    import pytest

    def opener(request, timeout):
        raise urllib.error.HTTPError(
            request.full_url,
            409,
            "Conflict",
            {},
            io.BytesIO(b'{"detail":"review_exists"}'),
        )

    client = bus_client.HttpBusClient("http://bus.example:5005", "urn:agent:cp:test", opener=opener)
    with pytest.raises(bus_client.BusCallError) as exc:
        client.submit_review("j1", "cerberus-reviewer", "head_match")
    assert exc.value.status == 409
    assert exc.value.detail == "review_exists"
    assert "HTTP 409" in str(exc.value)


def test_reclassify_posts_to_the_real_admin_endpoint():
    seen = []
    _client(seen).reclassify(["j1", "j2"], "cancelled", "superseded")
    request = seen[0]
    assert request.full_url == "http://bus.example:5005/v1/admin/jobs/reclassify"
    assert json.loads(request.data) == {"job_ids": ["j1", "j2"], "status": "cancelled", "reason": "superseded"}


def test_submit_review_flags_off_does_not_mark_the_review_automatic(monkeypatch):
    monkeypatch.delenv("HIVE_PAID_REVIEW_ADMISSION", raising=False)
    monkeypatch.delenv("HIVE_REQUIRE_UNMETERED_REVIEW", raising=False)
    seen = []
    _client(seen).submit_review("j1", "cerberus-reviewer", "head_match")
    assert "automatic" not in json.loads(seen[0].data)
