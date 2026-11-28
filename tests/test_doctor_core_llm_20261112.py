"""Characterisation pins for the LLM/decision-invocation cluster (doctor_core
move piece 7c-ii-a, 2026-11-12).

Same pattern as pieces 6/7b/7c-i: one doctor-side ORACLE per behaviour (green
on the base commit -- these exercise the pre-move ``hive.workers.doctor``
functions through their patchable globals) and one ``doctor_core`` TWIN that
drives the moved implementation (RED on base with ``AttributeError``, green
once the move lands).

The oracles stub SHARED boundaries (stdlib ``urllib.request.urlopen``, the
``doctor_rules`` family module, ``doctor_models.chain_from_env``) or patch the
same name in BOTH namespaces for const-reading functions -- so the same test
keeps working through the doctor's call-time wrappers after the move. The one
seam the cluster needs is ``_chain(breakers_fn=...)``: ``route_breakers`` is a
patch site (7 uses in the suite), and the doctor wrapper forwards its own
``route_breakers`` global at call time.
"""

import json
import urllib.error
import urllib.request

import pytest

from hive.core import doctor_core
from hive.workers import doctor
from hive.workers import doctor_models, doctor_rules


# --------------------------------------------------------------------------
# stubs
# --------------------------------------------------------------------------


class _FakeLedger:
    """The CallLedger surface the cluster touches: record() and counter()."""

    def __init__(self):
        self.records = []
        self._n = 0

    def record(self, **entry):
        self.records.append(entry)
        self._n += 1
        return {"alert": False, "calls_last_hour": self._n, "slot_taken_last_hour": 0}

    def counter(self):
        return {"calls": self._n, "slot_taken": 0}


class _FakeResp:
    def __init__(self, payload: bytes):
        self._payload = payload

    def read(self):
        return self._payload

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _urlopen_factory(replies):
    """Turn a queue of payloads (bytes or Exception) into a fake urlopen."""
    calls = []
    queue = list(replies)

    def _fake(req, timeout=None):
        calls.append((req, timeout))
        if not queue:
            raise urllib.error.URLError("no reply queued")
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return _FakeResp(item)

    _fake.calls = calls
    return _fake


def _patch_ledger(monkeypatch):
    """Fresh fake ledger through the SHARED family-module boundary."""
    fake = _FakeLedger()
    monkeypatch.setattr(doctor_rules, "CallLedger", lambda clock=None: fake)
    monkeypatch.setattr(doctor, "_MODEL_CALL_LEDGER", None, raising=False)
    monkeypatch.setattr(doctor_core, "_MODEL_CALL_LEDGER", None, raising=False)
    return fake


def _patch_const(monkeypatch, name, value):
    """Pin a module const in BOTH namespaces (alias + moved original)."""
    monkeypatch.setattr(doctor, name, value, raising=False)
    monkeypatch.setattr(doctor_core, name, value, raising=False)


# --------------------------------------------------------------------------
# parse_doctor_response
# --------------------------------------------------------------------------


def test_llm_parse_direct_json_oracle():
    assert doctor.parse_doctor_response('{"action_type": "no_action", "reason": "r"}') == {
        "action_type": "no_action",
        "reason": "r",
    }


def test_llm_parse_direct_json_core():
    assert doctor_core.parse_doctor_response('{"action_type": "no_action", "reason": "r"}') == {
        "action_type": "no_action",
        "reason": "r",
    }


def test_llm_parse_fenced_oracle():
    got = doctor.parse_doctor_response('here you go:\n```json\n{"action_type": "escalate"}\n```\ndone')
    assert got == {"action_type": "escalate"}


def test_llm_parse_fenced_core():
    got = doctor_core.parse_doctor_response('here you go:\n```json\n{"action_type": "escalate"}\n```\ndone')
    assert got == {"action_type": "escalate"}


def test_llm_parse_garbage_oracle():
    assert doctor.parse_doctor_response("no json here at all") is None
    assert doctor.parse_doctor_response("") is None


def test_llm_parse_garbage_core():
    assert doctor_core.parse_doctor_response("no json here at all") is None
    assert doctor_core.parse_doctor_response("") is None


# --------------------------------------------------------------------------
# build_residue_prompt
# --------------------------------------------------------------------------


def test_llm_residue_prompt_oracle():
    row = {
        "id": "job-0123456789abcdef",
        "kind": "riskyeats:render",
        "failure_reason": "boom",
        "result": "x" * 3000,
    }
    text = doctor.build_residue_prompt(row, None)
    assert text.startswith("TRIAGE RESIDUE")
    assert "job_id: job-01234" in text  # truncated to 12 chars
    assert "kind: riskyeats:render" in text
    assert "failure_reason: boom" in text
    assert "result (truncated): " in text and "x" * 2000 in text and "x" * 2001 not in text
    assert "rule_out: none; decision classes: no_action | release_to_queue | escalate" in text


def test_llm_residue_prompt_core():
    row = {
        "id": "job-0123456789abcdef",
        "kind": "riskyeats:render",
        "failure_reason": "boom",
        "result": "x" * 3000,
    }
    text = doctor_core.build_residue_prompt(row, None)
    assert text.startswith("TRIAGE RESIDUE")
    assert "job_id: job-01234" in text
    assert "rule_out: none; decision classes: no_action | release_to_queue | escalate" in text


# --------------------------------------------------------------------------
# the model-call ledger (record / counter ride on results)
# --------------------------------------------------------------------------


def test_llm_ledger_record_and_counter_oracle(monkeypatch):
    fake = _patch_ledger(monkeypatch)
    summary = doctor._record_model_call(rung="http://a:1", phase="triage", latency_ms=12.0, outcome="ok")
    assert summary["calls_last_hour"] == 1
    assert fake.records == [{"rung": "http://a:1", "phase": "triage", "latency_ms": 12.0, "outcome": "ok"}]
    assert doctor.doctor_model_call_counter() == {"calls": 1, "slot_taken": 0}


def test_llm_ledger_record_and_counter_core(monkeypatch):
    fake = _patch_ledger(monkeypatch)
    summary = doctor_core._record_model_call(
        rung="http://a:1", phase="triage", latency_ms=12.0, outcome="ok"
    )
    assert summary["calls_last_hour"] == 1
    assert fake.records == [{"rung": "http://a:1", "phase": "triage", "latency_ms": 12.0, "outcome": "ok"}]
    assert doctor_core.doctor_model_call_counter() == {"calls": 1, "slot_taken": 0}


def test_llm_ledger_note_oracle(monkeypatch):
    fake = _patch_ledger(monkeypatch)
    doctor._note_doctor_model_call("triage", "unavailable", 3.0)
    assert fake.records == [{"rung": "", "phase": "triage", "latency_ms": 3.0, "outcome": "unavailable"}]


def test_llm_ledger_note_core(monkeypatch):
    fake = _patch_ledger(monkeypatch)
    doctor_core._note_doctor_model_call("triage", "unavailable", 3.0)
    assert fake.records == [{"rung": "", "phase": "triage", "latency_ms": 3.0, "outcome": "unavailable"}]


# --------------------------------------------------------------------------
# _classify_attempt_failure / _slots_report_full / _is_codex_alias
# --------------------------------------------------------------------------


def test_llm_classify_attempt_failure_oracle():
    assert doctor._classify_attempt_failure("HTTP 502 from upstream") == "http_5xx"
    assert doctor._classify_attempt_failure("http 404 bad model") == "http_4xx"
    assert doctor._classify_attempt_failure("empty response from server") == "empty"
    assert doctor._classify_attempt_failure("call failed at open") == "transport"
    assert doctor._classify_attempt_failure("call failed: nope") == "transport"
    assert doctor._classify_attempt_failure("something else entirely") == "other"
    assert doctor._classify_attempt_failure("") == "other"


def test_llm_classify_attempt_failure_core():
    assert doctor_core._classify_attempt_failure("HTTP 502 from upstream") == "http_5xx"
    assert doctor_core._classify_attempt_failure("http 404 bad model") == "http_4xx"
    assert doctor_core._classify_attempt_failure("empty response from server") == "empty"
    assert doctor_core._classify_attempt_failure("call failed at open") == "transport"
    assert doctor_core._classify_attempt_failure("call failed: nope") == "transport"
    assert doctor_core._classify_attempt_failure("something else entirely") == "other"
    assert doctor_core._classify_attempt_failure("") == "other"


def test_llm_slots_report_full_oracle():
    # An EMPTY list is UNKNOWN, not busy (the "free slot found taken" guard).
    assert doctor._slots_report_full([]) is False
    assert doctor._slots_report_full(None) is False
    assert doctor._slots_report_full([{"is_processing": True}]) is True
    assert doctor._slots_report_full([{"is_processing": True}, {"is_processing": False}]) is False
    assert doctor._slots_report_full(["not-a-dict"]) is False


def test_llm_slots_report_full_core():
    assert doctor_core._slots_report_full([]) is False
    assert doctor_core._slots_report_full(None) is False
    assert doctor_core._slots_report_full([{"is_processing": True}]) is True
    assert doctor_core._slots_report_full([{"is_processing": True}, {"is_processing": False}]) is False
    assert doctor_core._slots_report_full(["not-a-dict"]) is False


def test_llm_codex_alias_oracle():
    assert doctor._is_codex_alias("gpt-4o") is True
    assert doctor._is_codex_alias(" GPT-4 ") is True  # case/space folded
    assert doctor._is_codex_alias("qwen3-coder") is False
    assert doctor._is_codex_alias("") is False


def test_llm_codex_alias_core():
    assert doctor_core._is_codex_alias("gpt-4o") is True
    assert doctor_core._is_codex_alias(" GPT-4 ") is True
    assert doctor_core._is_codex_alias("qwen3-coder") is False
    assert doctor_core._is_codex_alias("") is False


# --------------------------------------------------------------------------
# _phase_model / _fallback_rungs (const-driven; both namespaces patched)
# --------------------------------------------------------------------------


def test_llm_phase_model_oracle(monkeypatch):
    _patch_const(monkeypatch, "_PHASE_MODELS", {"triage": "qwen3", "fix": "gpt-4o"})
    _patch_const(monkeypatch, "DOCTOR_OPENWEIGHT_MODEL", "llama-70b")
    assert doctor._phase_model("triage") == "qwen3"
    assert doctor._phase_model("fix") == "llama-70b"  # Codex alias never returned
    assert doctor._phase_model("unknown") == "llama-70b"  # empty/absent falls back


def test_llm_phase_model_core(monkeypatch):
    _patch_const(monkeypatch, "_PHASE_MODELS", {"triage": "qwen3", "fix": "gpt-4o"})
    _patch_const(monkeypatch, "DOCTOR_OPENWEIGHT_MODEL", "llama-70b")
    assert doctor_core._phase_model("triage") == "qwen3"
    assert doctor_core._phase_model("fix") == "llama-70b"
    assert doctor_core._phase_model("unknown") == "llama-70b"


def test_llm_fallback_rungs_oracle(monkeypatch):
    _patch_const(
        monkeypatch,
        "DOCTOR_FALLBACK_BASE_URLS",
        ("http://b:1", "http://b:2", "http://phase:1", "http://b:1", "", None),
    )
    _patch_const(monkeypatch, "DOCTOR_FALLBACK_MODELS", ("m1",))
    _patch_const(monkeypatch, "DOCTOR_OPENWEIGHT_MODEL", "llama-70b")
    # More bases than models -> trailing bases reuse phase_model; the phase
    # base and duplicates are dropped; nothing raises IndexError.
    assert doctor._fallback_rungs("http://phase:1", "pm") == [
        ("http://b:1", "m1"),
        ("http://b:2", "pm"),
    ]


def test_llm_fallback_rungs_core(monkeypatch):
    _patch_const(
        monkeypatch,
        "DOCTOR_FALLBACK_BASE_URLS",
        ("http://b:1", "http://b:2", "http://phase:1", "http://b:1", "", None),
    )
    _patch_const(monkeypatch, "DOCTOR_FALLBACK_MODELS", ("m1",))
    _patch_const(monkeypatch, "DOCTOR_OPENWEIGHT_MODEL", "llama-70b")
    assert doctor_core._fallback_rungs("http://phase:1", "pm") == [
        ("http://b:1", "m1"),
        ("http://b:2", "pm"),
    ]


# --------------------------------------------------------------------------
# _openweight_api_key (env override wins)
# --------------------------------------------------------------------------


def test_llm_api_key_env_oracle(monkeypatch):
    _patch_const(monkeypatch, "DOCTOR_OPENWEIGHT_API_KEY", "pinned-key")
    assert doctor._openweight_api_key() == "pinned-key"


def test_llm_api_key_env_core(monkeypatch):
    _patch_const(monkeypatch, "DOCTOR_OPENWEIGHT_API_KEY", "pinned-key")
    assert doctor_core._openweight_api_key() == "pinned-key"


# --------------------------------------------------------------------------
# _chain -- the one seam (breakers_fn; doctor forwards its route_breakers)
# --------------------------------------------------------------------------


def test_llm_chain_breakers_seam_oracle(monkeypatch):
    sentinel = object()
    recorded = {}

    def _fake_chain_from_env(**kwargs):
        recorded.update(kwargs)
        return None

    monkeypatch.setattr(doctor_models, "chain_from_env", _fake_chain_from_env)
    monkeypatch.setattr(doctor, "route_breakers", lambda: sentinel)
    assert doctor._chain() is None
    assert recorded["breakers"] is sentinel
    assert "urlopen" in recorded and "clock" in recorded and "quota_reset" in recorded


def test_llm_chain_breakers_seam_core(monkeypatch):
    sentinel = object()
    recorded = {}

    def _fake_chain_from_env(**kwargs):
        recorded.update(kwargs)
        return None

    monkeypatch.setattr(doctor_models, "chain_from_env", _fake_chain_from_env)
    assert doctor_core._chain(breakers_fn=lambda: sentinel) is None
    assert recorded["breakers"] is sentinel
    assert "urlopen" in recorded and "clock" in recorded and "quota_reset" in recorded


# --------------------------------------------------------------------------
# invoke_doctor_agent -- ok path and the every-rung-down path
# --------------------------------------------------------------------------


def _envelope(content: str) -> bytes:
    """An OpenAI-compatible chat completion whose content is ``content``."""
    return json.dumps({"choices": [{"message": {"content": content}}]}).encode()


def _patch_invoke_env(monkeypatch):
    """A configured phase base/model (empty base disables the call entirely)."""
    monkeypatch.delenv("DOCTOR_MODEL_CHAIN", raising=False)
    _patch_const(monkeypatch, "DOCTOR_OPENWEIGHT_BASE_URL", "http://model:8080/v1")
    _patch_const(monkeypatch, "DOCTOR_OPENWEIGHT_MODEL", "llama-70b")
    _patch_const(monkeypatch, "DOCTOR_FALLBACK_BASE_URLS", ())


def test_llm_invoke_ok_oracle(monkeypatch):
    _patch_ledger(monkeypatch)
    _patch_invoke_env(monkeypatch)
    fake = _urlopen_factory([_envelope('{"action_type": "no_action", "confidence": 0.9, "reason": "pinned"}')])
    monkeypatch.setattr(urllib.request, "urlopen", fake)
    ok, text = doctor.invoke_doctor_agent("the prompt", phase="triage")
    assert ok is True
    assert json.loads(text)["action_type"] == "no_action"
    assert fake.calls  # the transport was actually consulted


def test_llm_invoke_ok_core(monkeypatch):
    _patch_ledger(monkeypatch)
    _patch_invoke_env(monkeypatch)
    fake = _urlopen_factory([_envelope('{"action_type": "no_action", "confidence": 0.9, "reason": "pinned"}')])
    monkeypatch.setattr(urllib.request, "urlopen", fake)
    ok, text = doctor_core.invoke_doctor_agent("the prompt", phase="triage")
    assert ok is True
    assert json.loads(text)["action_type"] == "no_action"
    assert fake.calls


def test_llm_invoke_every_rung_down_oracle(monkeypatch):
    _patch_ledger(monkeypatch)
    _patch_invoke_env(monkeypatch)
    fake = _urlopen_factory([])  # every call raises URLError("no reply queued")
    monkeypatch.setattr(urllib.request, "urlopen", fake)
    ok, text = doctor.invoke_doctor_agent("the prompt", phase="triage")
    assert ok is False
    assert "failed on every local endpoint" in text
    assert fake.calls  # at least the phase rung was tried


def test_llm_invoke_every_rung_down_core(monkeypatch):
    _patch_ledger(monkeypatch)
    _patch_invoke_env(monkeypatch)
    fake = _urlopen_factory([])
    monkeypatch.setattr(urllib.request, "urlopen", fake)
    ok, text = doctor_core.invoke_doctor_agent("the prompt", phase="triage")
    assert ok is False
    assert "failed on every local endpoint" in text
    assert fake.calls


# --------------------------------------------------------------------------
# DOCTOR_SYSTEM carries its WHOLE construction: the base prompt plus the
# diagnostic-hosts suffix (the AugAssign binding must move with the def --
# the review that found the split is pinned here).
# --------------------------------------------------------------------------


def test_llm_doctor_system_keeps_diagnostic_hosts_oracle():
    assert doctor.DOCTOR_SYSTEM.startswith("You diagnose Hive job failures.")
    assert "Diagnostic hosts: " in doctor.DOCTOR_SYSTEM


def test_llm_doctor_system_keeps_diagnostic_hosts_core():
    assert doctor_core.DOCTOR_SYSTEM.startswith("You diagnose Hive job failures.")
    assert "Diagnostic hosts: " in doctor_core.DOCTOR_SYSTEM
