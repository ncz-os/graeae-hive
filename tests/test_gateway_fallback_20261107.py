"""Characterisation: `doctor._gateway_failure_allows_fallback` (FB854).

The predicate decides whether a failed gateway call may hand over to the
open-weight chain. Only genuine transport outages may; an auth or permission
answer never may, and every unrecognised reason takes the conservative False.
It is pure: no logging, no file IO, no state.
"""

from __future__ import annotations

import inspect

import pytest

from hive.workers import doctor

FALLBACK = doctor._gateway_failure_allows_fallback

OUTAGE_MARKERS = (
    "connection refused",
    "connection reset",
    "connection aborted",
    "timed out",
    "timeout",
    "network is unreachable",
    "no route to host",
    "temporarily unavailable",
)


def http_reason(status: int, body: str = "") -> str:
    """The exact reason `_invoke_gateway` builds for an HTTPError."""
    return f"gateway HTTP {status}: {body!r}"


def transport_reason(detail: str) -> str:
    """The exact reason `_invoke_gateway` builds for any other exception."""
    return f"gateway call failed: {detail}"


class Bomb:
    """Any attribute access on the logger is a purity failure."""

    def __getattr__(self, name):
        raise AssertionError(f"predicate touched the logger ({name})")


def test_transient_gateway_statuses_allow_fallback():
    for status in (502, 503, 504):
        assert FALLBACK(http_reason(status)) is True
        assert FALLBACK(http_reason(status, "upstream down")) is True


def test_only_the_three_transient_statuses_are_retryable():
    for status in (400, 401, 403, 404, 408, 429, 500, 501, 505, 599):
        assert FALLBACK(http_reason(status)) is False, status


def test_status_matching_is_case_insensitive():
    assert FALLBACK("GATEWAY HTTP 503: b''") is True
    assert FALLBACK("Gateway Http 504") is True


def test_status_needs_a_word_boundary():
    assert FALLBACK("gateway HTTP 5030") is False
    assert FALLBACK("gateway HTTP 502x") is False
    assert FALLBACK("gateway HTTP 503.") is True


def test_the_status_may_sit_anywhere_in_the_text():
    assert FALLBACK("proxy said gateway HTTP 502 to us") is True


def test_transient_status_wins_even_when_the_body_says_unauthorized():
    assert FALLBACK(http_reason(503, "unauthorized")) is True


@pytest.mark.parametrize("marker", OUTAGE_MARKERS)
def test_each_documented_transport_marker_allows_fallback(marker):
    assert FALLBACK(transport_reason(marker)) is True
    assert FALLBACK(transport_reason(f"[Errno 61] {marker} while connecting")) is True


def test_transport_markers_are_case_folded_first():
    assert FALLBACK(transport_reason("Connection Refused")) is True
    assert FALLBACK(transport_reason("Connection TIMED OUT")) is True


@pytest.mark.parametrize(
    "reason",
    [
        http_reason(401, "unauthorized"),
        http_reason(403, "forbidden"),
        transport_reason("unauthorized"),
        transport_reason("forbidden: invalid token"),
        transport_reason("permission denied"),
        transport_reason("HTTP 401 Unauthorized"),
        transport_reason("invalid api key"),
    ],
)
def test_auth_and_permission_failures_do_not_allow_fallback(reason):
    assert FALLBACK(reason) is False


@pytest.mark.parametrize(
    "reason",
    [
        "",
        None,
        "gateway empty response: {}",
        "gateway HTTP 200: b''",
        "unexpected",
        transport_reason("something odd"),
    ],
)
def test_empty_or_unrecognised_reasons_take_the_conservative_answer(reason):
    assert FALLBACK(reason) is False


def test_a_marker_alone_is_not_enough():
    for marker in OUTAGE_MARKERS:
        assert FALLBACK(marker) is False, marker


def test_leading_whitespace_defeats_the_transport_prefix():
    assert FALLBACK(" " + transport_reason("connection refused")) is False


def test_return_is_always_a_bool():
    for reason in (
        http_reason(503),
        transport_reason("connection refused"),
        transport_reason("unauthorized"),
        "",
        None,
    ):
        assert isinstance(FALLBACK(reason), bool)


def test_the_predicate_is_pure(monkeypatch):
    monkeypatch.setattr(doctor, "log", Bomb())

    def forbidden_open(*args, **kwargs):
        raise AssertionError("predicate opened a file")

    monkeypatch.setattr(doctor, "open", forbidden_open, raising=False)

    values = [http_reason(503), transport_reason("connection refused"), transport_reason("unauthorized"), "", None]
    keys_before = set(doctor.__dict__)
    first = [FALLBACK(value) for value in values]
    second = [FALLBACK(value) for value in values]
    assert first == second
    assert set(doctor.__dict__) == keys_before


def test_a_non_string_reason_raises():
    with pytest.raises(AttributeError):
        FALLBACK(503)
    with pytest.raises(TypeError):
        FALLBACK(b"gateway call failed: connection refused")


def test_the_predicate_takes_one_reason_argument():
    parameters = inspect.signature(FALLBACK).parameters
    assert list(parameters) == ["reason"]
    assert parameters["reason"].default is inspect.Parameter.empty
