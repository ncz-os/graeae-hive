"""NG2-HV-026: scripts/submit_job.py retries transient 502/503/504.

A fake bus answering 503 + Retry-After then 200 must succeed (the old
single-shot send() raised ValueError on the first 503). 4xx must never
be retried, Retry-After is honoured and capped at 60 s, and each retry
is reported on stderr. Idempotency across retries comes from the
content-derived idempotency_key set in build_payload.
"""

from __future__ import annotations

import importlib.util
import io
import json
import pathlib
import urllib.error

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _load_submit():
    spec = importlib.util.spec_from_file_location("submit_job_retry", ROOT / "scripts" / "submit_job.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


mod = _load_submit()


def _payload() -> dict:
    return {"kind": "code-edit", "submitter_urn": "urn:agent:test:actor", "idempotency_key": "submit-job:test"}


class _Answer:
    def __init__(self, doc):
        self._body = io.BytesIO(json.dumps(doc).encode())

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def read(self, *_a):
        return self._body.read()


def _http_error(code: int, retry_after: str | None = None) -> urllib.error.HTTPError:
    body = io.BytesIO(b"busy")
    headers = {"Retry-After": retry_after} if retry_after is not None else {}
    return urllib.error.HTTPError("http://bus.example.invalid/v1/jobs", code, "busy", headers, body)


def test_503_then_200_succeeds(monkeypatch, capsys):
    calls: list = []
    sleeps: list = []

    def _fake_urlopen(req, timeout=None):  # noqa: ARG001 - signature matches urllib
        calls.append(req)
        if len(calls) == 1:
            raise _http_error(503, "1")
        return _Answer({"id": "retry-ok"})

    monkeypatch.setattr(mod.urllib.request, "urlopen", _fake_urlopen)
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    monkeypatch.setenv("HIVE_URL", "http://bus.example.invalid")
    monkeypatch.setenv("HIVE_ACTOR_URN", "urn:agent:test:actor")

    assert mod.send(_payload()) == {"id": "retry-ok"}
    assert len(calls) == 2  # old code raised on the first 503 with one call
    assert sleeps == [1.0]
    err = capsys.readouterr().err
    assert "503" in err and "retrying" in err
    # Same body both times: the idempotency key makes the re-POST safe.
    assert json.loads(calls[0].data)["idempotency_key"] == json.loads(calls[1].data)["idempotency_key"]


def test_4xx_is_never_retried(monkeypatch):
    calls: list = []

    def _fake_urlopen(req, timeout=None):  # noqa: ARG001 - signature matches urllib
        calls.append(req)
        raise _http_error(422)

    monkeypatch.setattr(mod.urllib.request, "urlopen", _fake_urlopen)
    monkeypatch.setenv("HIVE_URL", "http://bus.example.invalid")
    monkeypatch.setenv("HIVE_ACTOR_URN", "urn:agent:test:actor")

    with pytest.raises(ValueError, match=r"\(422\)"):
        mod.send(_payload())
    assert len(calls) == 1


def test_retry_after_is_capped_at_60s(monkeypatch):
    sleeps: list = []

    def _fake_urlopen(req, timeout=None):  # noqa: ARG001 - signature matches urllib
        raise _http_error(503, "600")

    monkeypatch.setattr(mod.urllib.request, "urlopen", _fake_urlopen)
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    monkeypatch.setenv("HIVE_URL", "http://bus.example.invalid")
    monkeypatch.setenv("HIVE_ACTOR_URN", "urn:agent:test:actor")

    with pytest.raises(ValueError, match=r"\(503\)"):
        mod.send(_payload())
    assert max(sleeps) <= 60.0
    assert all(s == 60.0 for s in sleeps)


def test_persistent_503_gives_up_after_three_attempts(monkeypatch):
    calls: list = []

    def _fake_urlopen(req, timeout=None):  # noqa: ARG001 - signature matches urllib
        calls.append(req)
        raise _http_error(503, "0")

    monkeypatch.setattr(mod.urllib.request, "urlopen", _fake_urlopen)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.setenv("HIVE_URL", "http://bus.example.invalid")
    monkeypatch.setenv("HIVE_ACTOR_URN", "urn:agent:test:actor")

    with pytest.raises(ValueError, match=r"\(503\)"):
        mod.send(_payload())
    assert len(calls) == 3


def test_missing_retry_after_retries_without_sleep(monkeypatch):
    calls: list = []
    sleeps: list = []

    def _fake_urlopen(req, timeout=None):  # noqa: ARG001 - signature matches urllib
        calls.append(req)
        if len(calls) == 1:
            raise _http_error(502)
        return _Answer({"id": "retry-ok-502"})

    monkeypatch.setattr(mod.urllib.request, "urlopen", _fake_urlopen)
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    monkeypatch.setenv("HIVE_URL", "http://bus.example.invalid")
    monkeypatch.setenv("HIVE_ACTOR_URN", "urn:agent:test:actor")

    assert mod.send(_payload()) == {"id": "retry-ok-502"}
    assert len(calls) == 2
    assert sleeps == []


@pytest.mark.parametrize("retry_after", ["garbage", "NaN", "-5", "", "Wed, 21 Oct 2015 07:28:00 GMT"])
def test_malformed_retry_after_retries_immediately(monkeypatch, retry_after):
    calls: list = []
    sleeps: list = []

    def _fake_urlopen(req, timeout=None):  # noqa: ARG001 - signature matches urllib
        calls.append(req)
        if len(calls) == 1:
            raise _http_error(503, retry_after)
        return _Answer({"id": "retry-ok-malformed"})

    monkeypatch.setattr(mod.urllib.request, "urlopen", _fake_urlopen)
    monkeypatch.setattr(mod.time, "sleep", lambda s: sleeps.append(s))
    monkeypatch.setenv("HIVE_URL", "http://bus.example.invalid")
    monkeypatch.setenv("HIVE_ACTOR_URN", "urn:agent:test:actor")

    assert mod.send(_payload()) == {"id": "retry-ok-malformed"}
    assert len(calls) == 2
    assert sleeps == []


def test_urlerror_is_not_retried(monkeypatch):
    calls: list = []

    def _fake_urlopen(req, timeout=None):  # noqa: ARG001 - signature matches urllib
        calls.append(req)
        raise urllib.error.URLError("conn refused")

    monkeypatch.setattr(mod.urllib.request, "urlopen", _fake_urlopen)
    monkeypatch.setenv("HIVE_URL", "http://bus.example.invalid")
    monkeypatch.setenv("HIVE_ACTOR_URN", "urn:agent:test:actor")

    with pytest.raises(ValueError, match="cannot reach the bus"):
        mod.send(_payload())
    assert len(calls) == 1


def test_500_is_not_retried(monkeypatch):
    calls: list = []

    def _fake_urlopen(req, timeout=None):  # noqa: ARG001 - signature matches urllib
        calls.append(req)
        raise _http_error(500)

    monkeypatch.setattr(mod.urllib.request, "urlopen", _fake_urlopen)
    monkeypatch.setenv("HIVE_URL", "http://bus.example.invalid")
    monkeypatch.setenv("HIVE_ACTOR_URN", "urn:agent:test:actor")

    with pytest.raises(ValueError, match=r"\(500\)"):
        mod.send(_payload())
    assert len(calls) == 1
