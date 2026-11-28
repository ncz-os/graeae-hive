"""Every doctor grant kind has a control-plane owner, and nothing live reads the doctor's grant file (row 33).

``hive/workers/doctor_grants.py`` was the operator-only CLI that wrote scoped,
expiring, single-use grants into the doctor's durable file store; the doctor's
``ApprovalGate`` consumed them before a purge, a restart, a bulk cancel or a
delegated Codex fix. DOCTOR-RETIREMENT.md row 33 maps each kind to its
control-plane owner (``cp_approvals`` + ``POST /v1/admin/cp/approve`` for a
restart, the loop allow-lists for the rest). This file pins that map against
the registry, pins that no control-plane or bus module reads the grant store,
and pins the one reader that survives -- the doctor's ``dispatch_codex_fix``
gate, still reachable from the triage loop's ``process_triage_job`` -- as a
gate that can only REFUSE now that nothing issues grants (Codex runs only on an
explicit operator request). The CLI module itself stays on MIGRATION.md's
delete list with its own characterisation tests; it is a writer, not a live
reader.
"""

from __future__ import annotations

import pathlib
import re

import pytest

from hive.cp import dlq_sweep, gates, live_deployer, live_registry
from hive.workers.doctor_state import DurableStateStore, MemoryBackend

ROOT = pathlib.Path(__file__).resolve().parents[2]

#: the doctor's grant kinds (``gates.DESTRUCTIVE_ACTIONS``) -> the control-plane owner that replaced the grant
OWNERS = {
    # one approval row (``restart:<host>:<unit>``, ``approved_by operator:<id>``), one restart (row 32)
    "restart_service": ("deployer", live_deployer.ACT_RESTART_SERVICE),
    # the dlq_sweep loop's allow-list; the bus route enforces its own grant
    "dlq_remove": (dlq_sweep.LOOP, dlq_sweep.ACT_REMOVE_DEAD_LETTER),
    # disposition ``close_with_evidence`` (the evidence rides the decision)
    "cancel_jobs": ("disposition", "close_with_evidence"),
    # not ported on purpose: Codex runs only on an explicit operator request
    "dispatch_codex_fix": None,
}


def test_the_grant_kinds_are_the_doctors():
    assert frozenset(OWNERS) == gates.DESTRUCTIVE_ACTIONS


@pytest.mark.parametrize(("kind", "owner"), [(k, v) for k, v in OWNERS.items() if v is not None])
def test_each_ported_grant_kind_has_a_registered_control_plane_handler(kind, owner):
    loop, action = owner
    assert live_registry.handler_for(loop, action) is not None, f"{kind}: no handler for {loop}/{action}"


def test_the_restart_owner_is_an_approval_row_not_a_grant():
    assert live_deployer.restart_key("Hydra", "hive-worker@1.service") == "restart:hydra:hive-worker@1.service"


def test_the_codex_fix_grant_has_no_control_plane_handler_anywhere():
    """Deliberate: the doctor's delegated Codex fix is not ported (operator: Codex only on explicit request)."""
    assert all("dispatch_codex_fix" not in verbs for verbs in live_registry.HANDLERS.values())


def test_no_control_plane_or_bus_module_reads_the_grant_store():
    """The grant file's readers were the doctor's ``APPROVALS`` gate and the CLI's ``list``; neither is here."""
    offenders = []
    # the reader and writer APIs of the grant store, and the CLI that drove them
    pattern = re.compile(r"doctor_grants|ApprovalGate\(|consume_grant\(|record_approval\(|keys\(\"approval")
    for folder in ("hive/cp", "hive/bus"):
        for path in sorted((ROOT / folder).rglob("*.py")):
            text = path.read_text()
            if path.name == "gates.py" and folder == "hive/cp":
                # the gate CLASS lives here (the doctor's wrapper subclasses it); it is never instantiated here
                assert "ApprovalGate(" not in text.replace("class ApprovalGate(", "")
                continue
            if pattern.search(text):
                offenders.append(str(path.relative_to(ROOT)))
    assert offenders == []


def test_the_surviving_reader_can_only_refuse():
    """``process_triage_job`` (the cp triage loop) can still reach ``action_dispatch_codex_fix``; with
    nothing writing grants its gate refuses, so the triage loop never dispatches a Codex fix."""
    from hive.workers import doctor

    empty = gates.ApprovalGate(DurableStateStore(MemoryBackend()), gate_enabled=True, auto_approve=False, ttl=900.0)
    original = doctor.APPROVALS
    doctor.APPROVALS = empty
    try:
        text = doctor.action_dispatch_codex_fix("fix the token mismatch on the worker", "01a1cb00-parent")
    finally:
        doctor.APPROVALS = original
    assert text.startswith("REFUSED: dispatch_codex_fix needs a scoped operator grant")


def test_the_grant_cli_is_a_writer_on_the_delete_list_not_a_live_reader():
    migration = (ROOT / "docs/control-plane/MIGRATION.md").read_text()
    assert "doctor_grants.py" in migration.split("Delete:", 1)[1].split("\n", 1)[0]
    # the CLI is imported by nothing in hive/ (its own module aside)
    importers = [
        str(p.relative_to(ROOT))
        for p in (ROOT / "hive").rglob("*.py")
        if p.name != "doctor_grants.py" and "doctor_grants" in p.read_text()
    ]
    assert importers == []
