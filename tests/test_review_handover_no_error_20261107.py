"""A review hand-over is a skip, not an error (Muse review of the lieutenant's merge packet, 2026-11-06).

With HIVE_DOCTOR_REVIEW_DISPATCH off and the cp reviewer loop live, _submit_review_followup returns no review id on
purpose. ensure_review_followup treated every empty id as a failure and raised RuntimeError on each sweep.
"""

from __future__ import annotations

from hive.workers import doctor


def _job():
    return {
        "id": "01a1aaaa-0000-7000-8000-000000000001",
        "status": "needs-review",
        "kind": "build:zeroclaw",
        "repo": "graeae-hive",
    }


def test_a_handed_over_review_is_a_skip_not_a_runtime_error(monkeypatch):
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: "")
    monkeypatch.setattr(
        doctor, "_review_dispatch_handed_over", lambda: "review dispatch handed to the reviewer loop (live)"
    )
    monkeypatch.setattr(
        doctor,
        "_submit_review_followup",
        lambda job, **kw: ("", None, "review dispatch handed to the reviewer loop (live)"),
    )
    assert doctor.ensure_review_followup(_job()) == "handed_over"


def test_a_real_failure_still_raises(monkeypatch):
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor.doctor_remediation, "REMEDIATE_ENABLED", True)
    monkeypatch.setattr(doctor, "_review_child_refusal", lambda job: "")
    monkeypatch.setattr(doctor, "_review_dispatch_handed_over", lambda: "")
    monkeypatch.setattr(doctor, "_submit_review_followup", lambda job, **kw: ("", None, "bus refused"))
    try:
        doctor.ensure_review_followup(_job())
    except RuntimeError as exc:
        assert "bus refused" in str(exc)
    else:
        raise AssertionError("a refused submit must still raise")


def test_the_deployed_worker_keeps_the_toolchain_path_and_flags_overflow_after_dedup():
    import re
    from pathlib import Path

    src = (Path(__file__).resolve().parent.parent / "deploy" / "hive_worker.py").read_text()
    # the shell suite runs with the same PATH fix as every other suite
    assert re.search(
        r'runner\(\s*\["bash", str\(script\)\].*?timeout=_VERIFY_SUITE_TIMEOUT,\s*env=_verify_env\(\)', src, re.S
    )
    # failures_truncated follows the final merged list, not one suite's list
    assert "if len(merged) > JUNIT_MAX_FIXTURES:" in src


def test_an_empty_delta_between_different_heads_is_not_adoptable():
    from hive.workers import doctor_advance as adv

    assert "if not changed:" in __import__("inspect").getsource(adv.decide)
