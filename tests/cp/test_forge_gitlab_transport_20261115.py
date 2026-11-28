"""Regression tests for NG2-HV-027: forge blips must not raise out of the merge lane.

* An ``HttpClient`` whose ``request`` raises ``httpx.ConnectTimeout`` made
  ``merge_candidate`` raise instead of returning
  ``Outcome("failed", "transport_error")`` — the ``Outcome('failed', ...)``
  contract and the per-decision ``merge_failed`` record were bypassed.
* A ``429``/``502``/``503`` on an idempotent ``GET`` (e.g. the project lookup)
  was returned as a plain failure with no retry and no ``Retry-After``
  handling, while the ``PUT`` merge must stay unretried.
"""

from __future__ import annotations

import httpx
import pytest
from forge_fakes import FakeHttp, adapter, merge_http, project

from hive.cp.forge_ports import GitLabHttpClient, HttpResponse


class RaisingHttp:
    """An ``HttpClient`` whose transport is down: every request raises."""

    def __init__(self, exc: Exception) -> None:
        self.exc = exc
        self.calls: list[tuple[str, str]] = []

    def request(self, method, path, *, params=None, json=None):  # noqa: ARG002
        self.calls.append((method.upper(), path))
        raise self.exc

    def writes(self) -> list:
        return [call for call in self.calls if call[0] in {"POST", "PUT", "DELETE"}]


def test_transport_timeout_returns_failed_transport_error_and_records_it():
    forge, _, _, decisions = adapter(http=RaisingHttp(httpx.ConnectTimeout("connect timed out")))
    outcome = forge.merge_candidate(project(), "hv/x", "main", job_id="job-t1")
    assert outcome.status == "failed"
    assert outcome.reason == "transport_error"
    assert outcome.details["http_status"] == 599
    assert [d.rule for d in decisions] == ["merge_failed"]
    assert decisions[0].outcome == {"reason": "transport_error", "http_status": 599}


def test_transport_error_body_from_client_is_a_599_with_an_error_key():
    sleeps: list[float] = []
    client = GitLabHttpClient(
        "https://gitlab.example.invalid",
        "token",
        sleep=sleeps.append,
        transport=httpx.MockTransport(lambda request: (_ for _ in ()).throw(httpx.ConnectTimeout("down"))),
    )
    response = client.request("GET", "/projects/42")
    assert response == HttpResponse(599, {"error": "down"})
    assert sleeps == []


def test_client_retries_idempotent_gets_on_429_502_503_honouring_retry_after():
    seen: list[httpx.Request] = []
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if len(seen) == 1:
            return httpx.Response(429, headers={"Retry-After": "2"}, json={"message": "slow down"})
        if len(seen) == 2:
            return httpx.Response(502, json={"message": "bad gateway"})
        return httpx.Response(200, json={"id": 42, "jobs_enabled": True})

    client = GitLabHttpClient(
        "https://gitlab.example.invalid", "token", sleep=sleeps.append, transport=httpx.MockTransport(handler)
    )
    response = client.request("GET", "/projects/42")
    assert response.status_code == 200
    assert response.body == {"id": 42, "jobs_enabled": True}
    assert len(seen) == 3  # initial attempt + 2 bounded retries
    assert sleeps == [2.0, 0.0]  # Retry-After honoured; absent header retries at once


def test_client_retries_head_on_429_502_503():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if len(seen) < 3:
            return httpx.Response(503, json={"message": "unavailable"})
        return httpx.Response(200, json={"id": 42})

    client = GitLabHttpClient(
        "https://gitlab.example.invalid", "token", sleep=lambda s: None, transport=httpx.MockTransport(handler)
    )
    response = client.request("HEAD", "/projects/42")
    assert response.status_code == 200
    assert len(seen) == 3


def test_client_gives_up_after_two_retries_and_returns_the_last_status():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(503, json={"message": "unavailable"})

    client = GitLabHttpClient(
        "https://gitlab.example.invalid", "token", sleep=lambda s: None, transport=httpx.MockTransport(handler)
    )
    response = client.request("GET", "/projects/42")
    assert response.status_code == 503
    assert len(seen) == 3


def test_client_never_retries_the_put_merge():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(503, json={"message": "unavailable"})

    client = GitLabHttpClient(
        "https://gitlab.example.invalid", "token", sleep=lambda s: None, transport=httpx.MockTransport(handler)
    )
    response = client.request("PUT", "/projects/42/merge_requests/7/merge", json={"squash": False})
    assert response.status_code == 503
    assert len(seen) == 1


def test_merge_candidate_records_transport_error_for_a_599_project_lookup():
    http = FakeHttp().on("GET", "/projects/42", 599, {"error": "connect timed out"})
    forge, _, _, decisions = adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "failed"
    assert outcome.reason == "transport_error"
    assert outcome.details["http_status"] == 599
    assert decisions[-1].rule == "merge_failed"
    assert decisions[-1].outcome == {"reason": "transport_error", "http_status": 599}


def test_retry_after_is_capped_so_a_rogue_header_cannot_stall_the_lane():
    seen: list[httpx.Request] = []
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if len(seen) == 1:
            return httpx.Response(429, headers={"Retry-After": "3600"}, json={})
        return httpx.Response(200, json={"id": 42})

    client = GitLabHttpClient(
        "https://gitlab.example.invalid", "token", sleep=sleeps.append, transport=httpx.MockTransport(handler)
    )
    assert client.request("GET", "/projects/42").status_code == 200
    assert sleeps == [pytest.approx(GitLabHttpClient.MAX_RETRY_AFTER)]


def test_unaffected_paths_still_merge_and_still_reject():
    forge, _, http, decisions = adapter(http=merge_http(existing=True))
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert outcome.status == "merged"
    http = merge_http()
    http.on("PUT", "/projects/42/merge_requests/7/merge", 405, {"message": "405 Method Not Allowed"})
    forge, _, _, decisions = adapter(http=http)
    outcome = forge.merge_candidate(project(), "hv/x", "main")
    assert (outcome.status, outcome.reason) == ("failed", "merge_rejected_by_gitlab")
    assert decisions[-1].outcome == {"reason": "merge_rejected_by_gitlab", "http_status": 405}
