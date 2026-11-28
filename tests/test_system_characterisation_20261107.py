"""Characterisation of hive/bus/routers/system.py (2026-11-07, base deploy/integrate-20261017).

Pins the current behaviour of the two routes: health (/health) and dashboard (/).
Tests only; divergences are pinned and named, not fixed.
"""

from __future__ import annotations

import builtins
import json
import os
import tempfile
import types
import unittest
import unittest.mock as mock

import pytest
from fastapi.responses import HTMLResponse, JSONResponse

from hive.bus.routers import system as sysmod

# ── fakes ──


class _FakeCursor:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def fetchone(self):
        return (1,)


class _FakeDB:
    def execute(self, *args, **kwargs):
        return _FakeCursor()


class _FakeConn:
    def __init__(self, db):
        self._db = db

    async def __aenter__(self):
        return self._db

    async def __aexit__(self, *exc):
        return False


class _FailConn:
    def __init__(self, exc):
        self._exc = exc

    async def __aenter__(self):
        raise self._exc

    async def __aexit__(self, *exc):
        return False


def _patch_connect(monkeypatch, conn):
    monkeypatch.setattr(sysmod, "connect_db", lambda: conn)


def _request(reaper):
    state = types.SimpleNamespace(reaper_task=reaper)
    app = types.SimpleNamespace(state=state)
    return types.SimpleNamespace(app=app)


class _Running:
    def done(self):
        return False


class _Done:
    def done(self):
        return True


def _body_json(resp):
    assert isinstance(resp, JSONResponse)
    return json.loads(resp.body.decode())


# ── health ──


class TestHealth(unittest.IsolatedAsyncioTestCase):
    async def test_healthy_shape(self):
        mp = pytest.MonkeyPatch()
        try:
            _patch_connect(mp, _FakeConn(_FakeDB()))
            out = await sysmod.health(_request(_Running()))
        finally:
            mp.undo()
        assert isinstance(out, dict)
        assert out["status"] == "healthy"
        assert out["service"] == "graeae-hive-mind"
        assert out["version"] == __import__("hive").__version__
        assert isinstance(out["ts"], float)

    async def test_db_failure_is_503(self):
        mp = pytest.MonkeyPatch()
        try:
            _patch_connect(mp, _FailConn(RuntimeError("db down")))
            out = await sysmod.health(_request(_Running()))
        finally:
            mp.undo()
        assert isinstance(out, JSONResponse)
        assert out.status_code == 503
        body = _body_json(out)
        assert body["status"] == "unhealthy"
        assert "database probe failed" in body["detail"]
        assert "db down" in body["detail"]

    async def test_missing_reaper_is_503(self):
        mp = pytest.MonkeyPatch()
        try:
            _patch_connect(mp, _FakeConn(_FakeDB()))
            out = await sysmod.health(_request(None))
        finally:
            mp.undo()
        assert isinstance(out, JSONResponse)
        assert out.status_code == 503
        assert _body_json(out)["detail"] == "reaper task is not running"

    async def test_finished_reaper_is_503(self):
        mp = pytest.MonkeyPatch()
        try:
            _patch_connect(mp, _FakeConn(_FakeDB()))
            out = await sysmod.health(_request(_Done()))
        finally:
            mp.undo()
        assert isinstance(out, JSONResponse)
        assert out.status_code == 503
        assert _body_json(out)["status"] == "unhealthy"

    async def test_routes_registered(self):
        paths = sorted(getattr(r, "path", "") for r in sysmod.router.routes)
        assert "/health" in paths
        assert "/" in paths


# ── dashboard ──


def _repo_fallback_path() -> str:
    return os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(sysmod.__file__))))),
        "dashboard.html",
    )


def _read_repo_fallback() -> str:
    with open(_repo_fallback_path()) as f:
        return f.read()


class TestDashboard(unittest.IsolatedAsyncioTestCase):
    async def test_env_file_wins(self):
        with tempfile.NamedTemporaryFile("w", suffix=".html", delete=False) as fh:
            fh.write("<h1>live dashboard</h1>")
            live = fh.name
        old = os.environ.get("HIVE_DASHBOARD_PATH")
        os.environ["HIVE_DASHBOARD_PATH"] = live
        try:
            out = await sysmod.dashboard()
        finally:
            if old is None:
                del os.environ["HIVE_DASHBOARD_PATH"]
            else:
                os.environ["HIVE_DASHBOARD_PATH"] = old
            os.unlink(live)
        assert isinstance(out, HTMLResponse)
        assert out.status_code == 200
        assert "<h1>live dashboard</h1>" in out.body.decode()
        assert out.headers["Cache-Control"] == "no-store, no-cache, must-revalidate"
        assert out.headers["Pragma"] == "no-cache"

    async def test_fallback_to_repo_copy(self):
        old = os.environ.get("HIVE_DASHBOARD_PATH")
        os.environ["HIVE_DASHBOARD_PATH"] = "/nonexistent/path/dashboard.html"
        try:
            with mock.patch("os.path.getmtime", side_effect=OSError):
                out = await sysmod.dashboard()
        finally:
            if old is None:
                del os.environ["HIVE_DASHBOARD_PATH"]
            else:
                os.environ["HIVE_DASHBOARD_PATH"] = old
        assert isinstance(out, HTMLResponse)
        assert out.status_code == 200
        expected = (
            _read_repo_fallback()
            .replace("/static/dashboard.css", "/static/dashboard.css?v=0")
            .replace("/static/dashboard.js", "/static/dashboard.js?v=0")
        )
        assert out.body.decode() == expected

    async def test_missing_both_is_404(self):
        attempted_paths = []

        def _boom(path, *a, **k):
            attempted_paths.append(os.fspath(path))
            raise FileNotFoundError(str(path))

        old = os.environ.get("HIVE_DASHBOARD_PATH")
        os.environ["HIVE_DASHBOARD_PATH"] = '/nonexistent/<live & "dashboard">.html'
        try:
            with mock.patch.object(builtins, "open", _boom):
                out = await sysmod.dashboard()
        finally:
            if old is None:
                del os.environ["HIVE_DASHBOARD_PATH"]
            else:
                os.environ["HIVE_DASHBOARD_PATH"] = old
        assert isinstance(out, HTMLResponse)
        assert out.status_code == 404
        assert "dashboard.html missing" in out.body.decode()
        assert "Expected at /nonexistent/&lt;live &amp; &quot;dashboard&quot;&gt;.html" in out.body.decode()
        assert attempted_paths == ['/nonexistent/<live & "dashboard">.html', _repo_fallback_path()]

    async def test_cache_bust_rewrites_static_urls(self):
        html = "<script src='/static/dashboard.js'></script><link href='/static/dashboard.css'>"
        with tempfile.NamedTemporaryFile("w", suffix=".html", delete=False) as fh:
            fh.write(html)
            live = fh.name
        old = os.environ.get("HIVE_DASHBOARD_PATH")
        os.environ["HIVE_DASHBOARD_PATH"] = live
        try:
            out = await sysmod.dashboard()
        finally:
            if old is None:
                del os.environ["HIVE_DASHBOARD_PATH"]
            else:
                os.environ["HIVE_DASHBOARD_PATH"] = old
            os.unlink(live)
        body = out.body.decode()
        assert "/static/dashboard.js?v=" in body
        assert "/static/dashboard.css?v=" in body

    async def test_permission_error_falls_back(self):
        real_open = builtins.open
        fallback_html = _read_repo_fallback()

        def _fake_open(path, *a, **k):
            if str(path) == "/nonexistent/perm.html":
                raise PermissionError("root-owned")
            return real_open(path, *a, **k)

        old = os.environ.get("HIVE_DASHBOARD_PATH")
        os.environ["HIVE_DASHBOARD_PATH"] = "/nonexistent/perm.html"
        try:
            with mock.patch.object(builtins, "open", _fake_open), mock.patch("os.path.getmtime", side_effect=OSError):
                out = await sysmod.dashboard()
        finally:
            if old is None:
                del os.environ["HIVE_DASHBOARD_PATH"]
            else:
                os.environ["HIVE_DASHBOARD_PATH"] = old
        assert isinstance(out, HTMLResponse)
        assert out.status_code == 200
        expected = fallback_html.replace("/static/dashboard.css", "/static/dashboard.css?v=0").replace(
            "/static/dashboard.js", "/static/dashboard.js?v=0"
        )
        assert out.body.decode() == expected
