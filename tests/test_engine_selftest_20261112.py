"""``python3 -m hive.engine selftest``: the engine image's build smoke (PRODUCT-RELEASE-PLAN-20261111 2.3)."""

from __future__ import annotations

import json

from hive.engine import __main__ as cli
from hive.engine import envelope as env_mod
from hive.engine import selftest


def _by_name(report):
    return {check["name"]: check for check in report["checks"]}


def test_the_selftest_passes_where_the_engine_can_run():
    report = selftest.run()
    assert report["selftest"] == "ok", report
    checks = _by_name(report)
    assert checks["envelope"]["ok"] and "3 tampers refused" in checks["envelope"]["detail"]
    assert checks["git"]["ok"] and checks["imports"]["ok"] and checks["verification_table"]["ok"]
    assert checks["zoder"]["required"] is False


def test_a_verifier_that_accepts_a_tampered_envelope_fails_the_selftest(monkeypatch):
    real = env_mod.validate

    def lenient(envelope, key, *, expect_head=None):
        if envelope["sections"]["diff_stats"].get("files") == 1:
            return None  # the forgery the selftest plants: a verifier that misses it is broken
        return real(envelope, key, expect_head=expect_head)

    monkeypatch.setattr(env_mod, "validate", lenient)
    report = selftest.run()
    assert report["selftest"] == "failed"
    assert "a changed section" in _by_name(report)["envelope"]["detail"]


def test_no_git_fails_the_selftest(monkeypatch):
    real = selftest.shutil.which
    monkeypatch.setattr(selftest.shutil, "which", lambda name: None if name == "git" else real(name))
    report = selftest.run()
    assert report["selftest"] == "failed"
    assert _by_name(report)["git"]["ok"] is False


def test_a_missing_zoder_is_reported_not_failed(monkeypatch):
    real = selftest.shutil.which
    monkeypatch.setattr(selftest.shutil, "which", lambda name: None if name == "zoder" else real(name))
    report = selftest.run()
    assert report["selftest"] == "ok"
    assert "absent" in _by_name(report)["zoder"]["detail"]


def test_the_cli_prints_the_report_and_exits_by_it(capsys):
    assert cli.main(["selftest"]) == 0
    assert json.loads(capsys.readouterr().out)["selftest"] == "ok"


def test_an_unreadable_verification_table_is_a_failed_check_not_a_crash(monkeypatch):
    from hive.core import verification

    monkeypatch.setattr(verification, "load", lambda *a, **k: None)
    report = selftest.run()
    assert report["selftest"] == "failed"
    assert "not a mapping" in _by_name(report)["verification_table"]["detail"]
