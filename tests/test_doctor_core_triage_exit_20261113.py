"""Move piece 7c-ii-b (2026-11-13): the triage cascade + decision callers leave
``hive.workers.doctor`` and ``hive/cp/triage.py`` leaves the doctor main module.

Tests first, per the standing order. Three families:

* **Oracles + twins** -- every moved entry point is pinned by behaviour through
  ``doctor.*`` (green on the base tree) and the SAME behaviour through
  ``doctor_core.*`` (red on the base tree: the names do not exist there yet).
  The twins are the red-first proof that the move carries the bodies.
* **Seam-forwarding pins** -- every name the suite monkeypatches on ``doctor.*``
  and a moved body reads must keep steering ``doctor.*`` call paths after the
  move (the 2026-11-12 23:13Z lesson: a bare core call silently drops a
  ``doctor.*`` patch). Green on both trees; they are the regression pins.
* **Exit pins** -- no ``hive/cp`` module may import the doctor MAIN module, and
  ``hive.cp.triage`` must run with ``hive.workers.doctor`` blocked at the
  import hook. Red on the base tree (triage still imports it), green after the
  re-point.
"""

from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path

from hive.core import doctor_core
from hive.workers import doctor

REPO_ROOT = Path(__file__).resolve().parent.parent


class _State:
    """Minimal durable-store double (the pins only need these members)."""

    loaded_ok = True
    persist_ok = True

    def __init__(self, *, loaded_ok: bool = True):
        self.loaded_ok = loaded_ok
        self.data: dict = {}
        self.touched: dict = {}

    def value(self, key, default=None):
        return self.data.get(key, default)

    def set_value(self, key, value, ttl=None):
        self.data[key] = value

    def touch(self, key, ttl=None):
        self.touched.setdefault(key, []).append(1_762_000_000.0)

    def timestamps(self, key, ttl=None):
        return list(self.touched.get(key, []))


def _job(jid: str = "01aaaaaa0000-0000", **kw) -> dict:
    row = {
        "id": jid,
        "kind": "build:zeroclaw",
        "status": "failed",
        "description": "",
        "result": {},
    }
    row.update(kw)
    return row


# ── oracles (doctor.*) + twins (doctor_core.*) ─────────────────────────────


def test_oracle_is_unschedulable():
    got = doctor._is_unschedulable([{"result": "Remote branch foo not found"}])
    assert got == "Remote branch foo not found"
    assert doctor._is_unschedulable([{"result": "ordinary failure"}]) is None


def test_twin_is_unschedulable():
    got = doctor_core._is_unschedulable([{"result": "Remote branch foo not found"}])
    assert got == "Remote branch foo not found"
    assert doctor_core._is_unschedulable([{"result": "ordinary failure"}]) is None


def test_oracle_is_unschedulable_no_repo_mapping_needs_the_catalog(monkeypatch):
    monkeypatch.setattr(doctor, "repo_in_catalog", lambda repo: False)
    got = doctor._is_unschedulable([{"result": "no_repo_mapping", "repo": "absent"}])
    assert got == "no_repo_mapping"


def test_twin_is_unschedulable_no_repo_mapping_needs_the_catalog(monkeypatch):
    monkeypatch.setattr(doctor_core, "repo_in_catalog", lambda repo: False)
    got = doctor_core._is_unschedulable([{"result": "no_repo_mapping", "repo": "absent"}])
    assert got == "no_repo_mapping"


def test_oracle_classify_triage_state_rules_first():
    # empty_result is a TABLE class: no model call, deterministic.
    out = doctor._classify_triage_state({"id": "01aaaaaa0000-0000", "result": {}})
    assert out["action_type"] == "escalate"
    assert out["rule_id"] == "empty_result"


def test_twin_classify_triage_state_rules_first():
    out = doctor_core._classify_triage_state({"id": "01aaaaaa0000-0000", "result": {}})
    assert out["action_type"] == "escalate"
    assert out["rule_id"] == "empty_result"


def test_oracle_unknown_signature_decision_empty_reason_is_none():
    assert doctor._unknown_signature_decision(_job(), "") is None


def test_twin_unknown_signature_decision_empty_reason_is_none():
    assert doctor_core._unknown_signature_decision(_job(), "") is None


def test_oracle_match_known_signature_transient_ws_releases():
    out = doctor._match_known_signature(_job(description="ws_exception mid-job"), "build:zeroclaw", [])
    assert out["action_type"] == "release_to_queue"
    assert "no LLM" in out["reason"]


def test_twin_match_known_signature_transient_ws_releases():
    out = doctor_core._match_known_signature(_job(description="ws_exception mid-job"), "build:zeroclaw", [])
    assert out["action_type"] == "release_to_queue"
    assert "no LLM" in out["reason"]


def test_oracle_doctor_v2_decision_no_rules_is_none(monkeypatch):
    monkeypatch.setattr(doctor, "DOCTOR_V2_RULES", [])
    assert doctor._doctor_v2_decision(_job(), "build:zeroclaw", []) is None


def test_twin_doctor_v2_decision_no_rules_is_none():
    assert doctor_core._doctor_v2_decision(_job(), "build:zeroclaw", [], v2_rules=[]) is None


def test_oracle_resubmit_job_once_dry_run(monkeypatch):
    monkeypatch.setattr(doctor, "DRY_RUN", True)
    monkeypatch.setattr(doctor, "_signature_resubmits", lambda *a, **k: [])
    monkeypatch.setattr(doctor, "_record_signature_resubmit", lambda *a, **k: None)
    out = doctor._resubmit_job_once(_job(), {"head_branch": "fixed"}, "note")
    assert "DRY_RUN: would resubmit" in out["stdout"]
    assert out["action"]["resubmit_body"]["head_branch"] == "fixed"
    assert out["action"]["already_resubmitted"] is False


def test_twin_resubmit_job_once_dry_run():
    out = doctor_core._resubmit_job_once(
        _job(),
        {"head_branch": "fixed"},
        "note",
        resubmits_fn=lambda *a, **k: [],
        record_fn=lambda *a, **k: None,
        dry_run=True,
    )
    assert "DRY_RUN: would resubmit" in out["stdout"]
    assert out["action"]["resubmit_body"]["head_branch"] == "fixed"


def test_oracle_resubmit_job_once_holds_the_second_time(monkeypatch):
    monkeypatch.setattr(doctor, "DRY_RUN", True)
    monkeypatch.setattr(doctor, "_signature_resubmits", lambda *a, **k: [1.0])
    out = doctor._resubmit_job_once(_job(), {"head_branch": "fixed"}, "note")
    assert out["action"]["already_resubmitted"] is True
    assert "held" in out["stdout"]


def test_twin_resubmit_job_once_holds_the_second_time():
    out = doctor_core._resubmit_job_once(
        _job(), {"head_branch": "fixed"}, "note", resubmits_fn=lambda *a, **k: [1.0], dry_run=True
    )
    assert out["action"]["already_resubmitted"] is True


def test_oracle_handle_decline_job_no_reason_is_none():
    assert doctor._handle_decline_job(_job(), "build:zeroclaw") is None


def test_twin_handle_decline_job_no_reason_is_none():
    assert doctor_core._handle_decline_job(_job(), "build:zeroclaw") is None


def test_oracle_process_triage_job_protected_lane(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: True)
    out = doctor.process_triage_job(_job())
    assert out == {"exit_code": 0, "stdout": "protected lane: escalated", "action": {"action_type": "escalate"}}


def test_twin_process_triage_job_protected_lane(monkeypatch):
    monkeypatch.setattr(doctor_core, "dlq_protected", lambda job: True)
    out = doctor_core.process_triage_job(_job())
    assert out == {"exit_code": 0, "stdout": "protected lane: escalated", "action": {"action_type": "escalate"}}


def test_oracle_process_triage_job_refuses_without_the_store(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "STATE", _State(loaded_ok=False))
    monkeypatch.setattr(doctor, "loop_attempts", lambda *a, **k: [])
    out = doctor.process_triage_job(_job(kind="doctor:execute"))
    assert out["exit_code"] == 1
    assert out["stdout"].startswith("REFUSED: safety state unavailable")


def test_twin_process_triage_job_refuses_without_the_store(monkeypatch):
    monkeypatch.setattr(doctor_core, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor_core, "STATE", _State(loaded_ok=False))
    monkeypatch.setattr(doctor_core, "loop_attempts", lambda *a, **k: [])
    out = doctor_core.process_triage_job(_job(kind="doctor:execute"))
    assert out["exit_code"] == 1
    assert out["stdout"].startswith("REFUSED: safety state unavailable")


def test_oracle_signature_resubmit_roundtrip(monkeypatch):
    monkeypatch.setattr(doctor, "STATE", _State())
    assert doctor._signature_resubmits("build:zeroclaw", "sig") == []
    doctor._record_signature_resubmit("build:zeroclaw", "sig")
    assert doctor._signature_resubmits("build:zeroclaw", "sig") != []


def test_twin_signature_resubmit_roundtrip(monkeypatch):
    monkeypatch.setattr(doctor_core, "STATE", _State())
    assert doctor_core._signature_resubmits("build:zeroclaw", "sig") == []
    doctor_core._record_signature_resubmit("build:zeroclaw", "sig")
    assert doctor_core._signature_resubmits("build:zeroclaw", "sig") != []


def test_oracle_max_same_signature_resubmits_is_a_number():
    assert isinstance(doctor._max_same_signature_resubmits(), int)


def test_twin_max_same_signature_resubmits_is_a_number():
    assert isinstance(doctor_core._max_same_signature_resubmits(), int)


def test_oracle_repo_in_catalog_is_a_fail_open_loader():
    assert callable(doctor.repo_in_catalog)
    # An empty repo can never be resolved: NOT catalog-present (the docstring
    # contract in hive.bus.domain.jobs.repo_in_catalog).
    assert doctor.repo_in_catalog("") is False


def test_twin_repo_in_catalog_is_a_fail_open_loader():
    assert callable(doctor_core.repo_in_catalog)
    assert doctor_core.repo_in_catalog("") is False


# ── seam-forwarding pins (green both trees; the 23:13Z regression family) ──


def test_forwarding_dlq_protected_patch_steer_process_triage_job(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: True)
    out = doctor.process_triage_job(_job())
    assert out["stdout"] == "protected lane: escalated"


def test_forwarding_loop_attempts_patch_steer_process_triage_job(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "STATE", _State())
    monkeypatch.setattr(doctor, "loop_attempts", lambda *a, **k: [1.0, 2.0, 3.0, 4.0])
    out = doctor.process_triage_job(_job())
    assert out["action"]["action_type"] == "escalate"
    assert out.get("loop_detected") is True


def test_forwarding_state_patch_steer_process_triage_job(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "loop_attempts", lambda *a, **k: [])
    monkeypatch.setattr(doctor, "STATE", _State(loaded_ok=False))
    out = doctor.process_triage_job(_job(kind="doctor:execute"))
    assert out["stdout"].startswith("REFUSED: safety state unavailable")


def test_forwarding_decline_patch_steer_process_triage_job(monkeypatch):
    sentinel = {"exit_code": 0, "stdout": "sentinel-decline"}
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "STATE", _State())
    monkeypatch.setattr(doctor, "loop_attempts", lambda *a, **k: [])
    monkeypatch.setattr(doctor, "fetch_failed_jobs_for_kind", lambda *a, **k: [])
    monkeypatch.setattr(doctor, "_handle_decline_job", lambda job, base_kind: sentinel)
    out = doctor.process_triage_job(_job())
    assert out is sentinel


def test_forwarding_known_patch_steer_process_triage_job(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "STATE", _State())
    monkeypatch.setattr(doctor, "loop_attempts", lambda *a, **k: [])
    monkeypatch.setattr(doctor, "fetch_failed_jobs_for_kind", lambda *a, **k: [])
    monkeypatch.setattr(doctor, "broadcast_doctor_message", lambda *a, **k: True)
    monkeypatch.setattr(doctor, "_handle_decline_job", lambda job, base_kind: None)
    monkeypatch.setattr(doctor, "_doctor_v2_decision", lambda *a: None)
    monkeypatch.setattr(
        doctor,
        "_match_known_signature",
        lambda *a: {"action_type": "escalate", "confidence": 1.0, "reason": "sentinel-known"},
    )
    out = doctor.process_triage_job(_job())
    assert out["auto_detected"] is True
    assert out["action"]["reason"] == "sentinel-known"


def test_forwarding_classify_patch_steer_process_triage_job(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "STATE", _State())
    monkeypatch.setattr(doctor, "loop_attempts", lambda *a, **k: [])
    monkeypatch.setattr(doctor, "fetch_failed_jobs_for_kind", lambda *a, **k: [])
    monkeypatch.setattr(doctor, "_handle_decline_job", lambda job, base_kind: None)
    monkeypatch.setattr(doctor, "_doctor_v2_decision", lambda *a: None)
    monkeypatch.setattr(doctor, "_match_known_signature", lambda *a: None)
    monkeypatch.setattr(doctor, "_unknown_signature_decision", lambda *a: None)
    monkeypatch.setattr(doctor, "_is_unschedulable", lambda *a: None)
    monkeypatch.setattr(
        doctor,
        "_classify_triage_state",
        lambda *a: {"action_type": "no_action", "rule_id": "residue:no_action", "reason": "sentinel-classify"},
    )
    out = doctor.process_triage_job(_job())
    assert "no action" in out["stdout"]


def test_forwarding_resubmit_http_dry_run_patches(monkeypatch):
    calls = []
    monkeypatch.setattr(doctor, "DRY_RUN", False)
    monkeypatch.setattr(doctor, "_signature_resubmits", lambda *a, **k: [])
    monkeypatch.setattr(doctor, "_record_signature_resubmit", lambda *a, **k: None)
    monkeypatch.setattr(doctor, "_http", lambda method, path, body=None, timeout=15.0: calls.append((method, path)) or (201, {"id": "01bbbbbb0000-0000"}))
    out = doctor._resubmit_job_once(_job(), {"head_branch": "fixed"}, "note")
    assert calls == [("POST", "/v1/jobs")]
    assert "resubmitted" in out["stdout"]


def test_forwarding_record_resubmits_patches_via_handle_decline(monkeypatch):
    # sanitized resubmit (DOCTOR-RETIREMENT row 31) walks decline -> resubmit:
    # the durable-counter patches must arrive there (already-resubmitted hold).
    monkeypatch.setattr(doctor, "DRY_RUN", True)
    monkeypatch.setattr(doctor, "_signature_resubmits", lambda *a, **k: [1.0])
    monkeypatch.setattr(doctor, "_record_signature_resubmit", lambda *a, **k: None)
    out = doctor._handle_decline_job(
        _job(result={"worker_error": "invalid_head_branch: refs/heads/nope"}), "build:zeroclaw"
    )
    assert out["action"]["already_resubmitted"] is True


def test_forwarding_urn_patch_steer_match_known(monkeypatch):
    # A failure claimed by our own urn is NEVER evidence for our own diagnosis.
    monkeypatch.setattr(doctor, "_urn", "urn:mine")
    out = doctor._match_known_signature(
        _job(description="clean"),
        "build:zeroclaw",
        [{"kind": "build:zeroclaw", "claimed_by": "urn:mine", "result": "ws_exception"}],
    )
    assert out is None
    monkeypatch.setattr(doctor, "_urn", "")
    out = doctor._match_known_signature(
        _job(description="clean"),
        "build:zeroclaw",
        [{"kind": "build:zeroclaw", "claimed_by": "urn:other", "result": "ws_exception"}],
    )
    assert out["action_type"] == "release_to_queue"


def test_oracle_core_default_urn_is_the_pre_move_cp_shape():
    # Rebuttal pin (muse r1 high, "core path loses the doctor _urn filter").
    # The pre-move CP process carried doctor._urn == "" (module default at
    # doctor.py:504 — the register() `global _urn` at :740/:777 only runs in
    # the doctor DAEMON's startup; the CP triage handler never registers), so
    # the moved core default (urn unset -> "") is the SAME behaviour on the
    # CP triage path: the kind-prefix arm is what excludes the doctor's own
    # rows and it is intact, and the claimed_by arm is inert exactly as
    # pre-move. The daemon path threads the registered urn through the
    # doctor wrapper (test_forwarding_urn_patch_steer_match_known).
    out = doctor_core._match_known_signature(
        _job(description="clean"),
        "build:zeroclaw",
        [{"kind": "doctor:fix", "claimed_by": "urn:mine", "result": "ConnectionClosed"}],
    )
    assert out is None  # kind arm: a doctor-authored row is never evidence
    out = doctor_core._match_known_signature(
        _job(description="clean"),
        "build:zeroclaw",
        [{"kind": "build:zeroclaw", "claimed_by": "urn:mine", "result": "ws_exception"}],
    )
    assert out["action_type"] == "release_to_queue"  # claimed_by arm inert (pre-move CP shape)


def test_oracle_core_seam_defaults_and_arities_all_resolve():
    # Regression pins (nemotron r1 claims 1-3, disproved at source and runtime
    # but locked here): every default-seam target of the moved cluster exists
    # in doctor_core, and the default callees accept the PLAIN call shapes the
    # moved bodies use. The r1 audit DID catch one real same-class bug (the
    # bare execute_sop_decision(job) call against core's required-http
    # signature) — fixed by the sop_fn seam and pinned below.
    import inspect

    for name in (
        "STATE", "http_send", "dlq_protected", "loop_attempts",
        "fetch_failed_jobs_for_kind", "_handle_decline_job",
        "_doctor_v2_decision", "_match_known_signature",
        "_unknown_signature_decision", "_is_unschedulable",
        "_classify_triage_state", "_resubmit_job_once",
        "apply_release", "action_dispatch_codex_fix", "broadcast_message",
        "_signature_resubmits", "_record_signature_resubmit",
        "_max_same_signature_resubmits", "invoke_doctor_agent",
        "_note_doctor_model_call", "DOCTOR_V2_MODE", "DOCTOR_V2_RULES",
        "execute_sop_decision", "strip_kind_tag", "state_cause",
        "repo_in_catalog",
    ):
        assert getattr(doctor_core, name) is not None, name
    inspect.signature(doctor_core._handle_decline_job).bind(_job(), "build:w")
    inspect.signature(doctor_core._doctor_v2_decision).bind(_job(), "build:w", [])
    inspect.signature(doctor_core._match_known_signature).bind(_job(), "build:w", [])
    inspect.signature(doctor_core._classify_triage_state).bind(_job())
    inspect.signature(doctor_core._unknown_signature_decision).bind(_job(), "boom")
    inspect.signature(doctor_core._is_unschedulable).bind([])


def test_oracle_sop_lane_reaches_execute_sop_decision(monkeypatch):
    # the doctor:execute SOP lane reaches execute_sop_decision through the seam
    monkeypatch.setattr(
        doctor_core,
        "execute_sop_decision",
        lambda j, **kw: {"exit_code": 0, "stdout": "sop-ok", "action": {"action_type": "no_action"}},
    )
    out = doctor_core.process_triage_job(_job(kind="doctor:execute"))
    assert "sop-ok" in out["stdout"]


def test_forwarding_sop_patch_steer_process_triage_job(monkeypatch):
    monkeypatch.setattr(doctor, "dlq_protected", lambda job: False)
    monkeypatch.setattr(doctor, "STATE", _State())
    monkeypatch.setattr(
        doctor,
        "execute_sop_decision",
        lambda job: {"exit_code": 0, "stdout": "sop-sentinel", "action": {"action_type": "no_action"}},
    )
    out = doctor.process_triage_job(_job(kind="doctor:execute"))
    assert "sop-sentinel" in out["stdout"]


def test_forwarding_catalog_patch_steer_is_unschedulable(monkeypatch):
    monkeypatch.setattr(doctor, "repo_in_catalog", lambda repo: False)
    assert doctor._is_unschedulable([{"result": "no_repo_mapping", "repo": "absent"}]) == "no_repo_mapping"


# ── exit pins (red on the base tree: triage still imports the doctor) ──────


def _cp_doctor_main_importers() -> set[str]:
    import ast

    found = set()
    for path in sorted((REPO_ROOT / "hive" / "cp").glob("*.py")):
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "hive.workers":
                if any(a.name == "doctor" for a in node.names):
                    found.add(path.name)
            elif isinstance(node, ast.Import) and any(a.name == "hive.workers.doctor" for a in node.names):
                found.add(path.name)
    return found


def test_exit_no_hive_cp_module_imports_the_doctor_main_module():
    assert _cp_doctor_main_importers() == set()


def test_exit_triage_runs_with_the_doctor_main_module_blocked():
    script = textwrap.dedent(
        """
        import sys

        class _Blocker:
            def find_spec(self, name, path=None, target=None):
                if name == "hive.workers.doctor":
                    raise ImportError("hive.workers.doctor is unimportable (exit test)")
                return None

        sys.meta_path.insert(0, _Blocker())
        from hive.cp import triage

        kw = triage.wire()
        assert callable(kw["process"]), kw
        assert callable(kw["patch"]), kw
        assert kw["state"] is not None
        rows = [{"id": "01aaaaaa0000-0000", "kind": "triage:build:zeroclaw", "status": "queued",
                 "description": "3 fails on build:zeroclaw", "result": {}}]
        entries, err = asyncio.run(triage.decide(None, rows, now=1762000000.0))
        assert err is None, err
        assert entries, entries
        print("EXIT-OK")
        """
    )
    proc = subprocess.run(
        [sys.executable, "-c", f"import asyncio\n{script}"],
        capture_output=True,
        text=True,
        cwd=str(REPO_ROOT),
        timeout=120,
    )
    assert proc.returncode == 0, proc.stderr
    assert "EXIT-OK" in proc.stdout
