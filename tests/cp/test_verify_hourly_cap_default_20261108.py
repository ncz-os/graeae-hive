"""The verify rolling-hour submission cap is GONE by default (operator 2026-11-08 20:25Z).

"a FIXED hourly cap still exists in the verify policy, remove it: capacity-driven only".

A fixed 30/hour held verifications back while build slots sat free -- the same
defect class the 18:00Z capacity policy removed everywhere else. Volume is now
driven by capacity alone (live build slots per the verifier capacity gate);
``HIVE_VERIFY_SUBMITS_PER_HOUR`` stays as an explicit operator stopgap, where 0
(or unset) means unbounded and a positive number restores the old hold.
"""

from __future__ import annotations

from hive.cp import decision_logic as dl
# import-order: live_registry registers against live_verifier at module level,
# so it must load first or the pair collides mid-import (standalone runs).
import hive.cp.live_registry  # noqa: F401
from hive.cp import live_verifier, verify_ledger
from tests.cp import test_verify_once_20261107 as once
from tests.cp import test_verify_once_decision_logic_20261107 as once_dl


def test_the_default_is_unbounded(monkeypatch):
    monkeypatch.delenv(verify_ledger.ENV_CAP, raising=False)
    assert verify_ledger.hourly_cap() == 0, "0 = no fixed cap; capacity decides"
    # 100 submissions inside the hour still do not hold a new one
    recent = [once._entry(f"c{i}", head="d" * 40, at=once.NOW - 60) for i in range(100)]
    out = once._decide([once._row("r1")], once._ledger(*recent))
    assert out["r1"]["action"] == "submit_verification", out["r1"]


def test_an_explicit_zero_is_unbounded_too(monkeypatch):
    monkeypatch.setenv(verify_ledger.ENV_CAP, "0")
    recent = [once._entry(f"c{i}", head="d" * 40, at=once.NOW - 60) for i in range(50)]
    out = once._decide([once._row("r1")], once._ledger(*recent))
    assert out["r1"]["action"] == "submit_verification", out["r1"]


def test_a_positive_env_restores_the_stopgap(monkeypatch):
    monkeypatch.setenv(verify_ledger.ENV_CAP, "1")
    recent = [once._entry("c0", head="d" * 40, at=once.NOW - 60)]
    out = once._decide([once._row("r1")], once._ledger(*recent))
    assert out["r1"]["rule"] == live_verifier.RULE_HOURLY_CAP


def test_the_requeue_is_unbounded_by_default(monkeypatch):
    monkeypatch.delenv(verify_ledger.ENV_CAP, raising=False)
    kids = [once_dl._verify(i, "hydra") for i in range(3)]
    recent = [
        once_dl._entry(f"o{i}", status="measured", infra=False, reason="", head="d" * 40, at=once_dl.NOW - 60)
        for i in range(50)
    ]
    ledger = once_dl._ledger(*(once_dl._entry(k["id"]) for k in kids), *recent)
    verdict = dl.deterministic(once_dl._q(), once_dl._facts([once_dl._job(), *kids], ledger), now=once_dl.NOW, cfg=once_dl._cfg())
    assert verdict.rule != "verify_hourly_cap", verdict


def test_the_requeue_stopgap_still_holds_when_set(monkeypatch):
    monkeypatch.setenv(verify_ledger.ENV_CAP, "1")
    kids = [once_dl._verify(i, "hydra") for i in range(3)]
    recent = [once_dl._entry("other", status="measured", infra=False, reason="", head="d" * 40, at=once_dl.NOW - 60)]
    ledger = once_dl._ledger(*(once_dl._entry(k["id"]) for k in kids), *recent)
    verdict = dl.deterministic(once_dl._q(), once_dl._facts([once_dl._job(), *kids], ledger), now=once_dl.NOW, cfg=once_dl._cfg())
    assert verdict.decision == "skip" and verdict.rule == "verify_hourly_cap"
