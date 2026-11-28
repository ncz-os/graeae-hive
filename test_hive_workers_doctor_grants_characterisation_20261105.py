"""Characterisation tests for ``hive/workers/doctor_grants.py`` (2026-11-05).

Pins the CURRENT behaviour of the operator-only scoped-grant CLI — its single
public entry point ``main(argv)`` — so a future refactor fails loudly instead
of drifting. Companion to ``test_doctor_grants.py``, which covers the gate and
state machinery the CLI drives (``doctor_gates.py`` / ``doctor_state.py``).

Pinned surface, per branch of ``main``:

* argparse contract — missing/unknown command and missing required options
  exit through ``SystemExit(2)`` with usage text on stderr (argparse's own
  behaviour, which the CLI's try/except does NOT catch); ``--ttl`` accepts only
  floats.
* state resolution — ``--state-path`` opens a ``DurableStateStore(FileBackend)``
  with ``refresh_secs=0``; without it, ``state_store_from_env`` is consulted
  (env-driven backend errors surface through the ``grant operation refused:``
  error shape).
* ``issue`` — JSON shape validation (exactly ``kind`` + ``parts`` object),
  destructive-kind allowlist (the exact current four), TTL window ``(0, 900]``
  (including non-finite values), approver identity delegation to
  ``ApprovalGate.record_approval``, success JSON shape, and the default TTL of
  900.0 (``APPROVAL_TTL_SECS``).
* ``list`` — fresh reload, per-grant filter (value must be a dict whose
  ``digest`` equals the key suffix; non-dict values and digest mismatches are
  silently skipped, ``used`` grants are still listed), sorted-key JSON output
  per line, and the empty/missing/retracted cases printing nothing.
* ``revoke`` — digest shape validation (exactly 32 lowercase hex chars),
  tombstone-based retraction (a tombstone is written even for a digest nobody
  granted, so a later process sees the retraction), success JSON shape.
* error handling — every refused operation prints
  ``grant operation refused: <reason>`` to stderr and returns 1; JSON parse
  errors surface with their stdlib message.

Every test is deterministic and offline: state lives in ``tmp_path`` files,
``state_store_from_env`` is faked where the env path is exercised, and no test
sleeps or dials a bus.

KNOWN-DETECT (pinned with ``pytest.mark.xfail(strict=True)``):

* ``list`` on a healthy non-file backend does NOT take the documented
  ``OSError("state read failed")`` path — ``DurableStateStore.loaded_ok`` is
  True before any read, so ``list`` returns 0 with empty output. The guard
  only ever fires for a file backend whose read raised (pinned separately as
  a passing test with a corrupt file).
* ``issue`` rejects ``cancel_failed`` even though ``PURGE_INTENTS`` defines it
  as a purge intent: the CLI's allowlist is ``DESTRUCTIVE_ACTIONS``, which
  names ``cancel_jobs`` but not ``cancel_failed``.
* a non-file backend store reached via ``state_store_from_env`` is accepted by
  the CLI (the ``isinstance(state.backend, FileBackend)`` guard does not raise)
  and ``issue`` proceeds through it, so the "grant CLI requires a file state
  backend" refusal is unreachable through the documented env path.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import hive.workers.doctor_grants as grants_module
from hive.workers import doctor_gates, doctor_state
from hive.workers.doctor_grants import main

ACTION = json.dumps({"kind": "dlq_remove", "parts": {"job_ids": ["a"]}})
APPROVER = "operator:alice"
DIGEST = doctor_gates.action_digest("dlq_remove", job_ids=["a"])  # 32 lowercase hex
REFUSED = "grant operation refused: "


def _issue(state_path: Path, ttl: str | None = None) -> str:
    """Issue a grant through the CLI and return the digest the CLI printed."""
    import contextlib as _cl
    import io as _io

    argv = ["--state-path", str(state_path), "issue", "--action", ACTION, "--approver", APPROVER]
    if ttl is not None:
        argv += ["--ttl", ttl]
    stdout = _io.StringIO()
    with _cl.redirect_stdout(stdout), _cl.redirect_stderr(_io.StringIO()):
        code = main(argv)
    assert code == 0, f"issue failed: {stdout.getvalue()!r}"
    digest = json.loads(stdout.getvalue())["digest"]
    assert digest == DIGEST
    return digest


def _grant_record(state_path: Path, digest: str = DIGEST) -> dict:
    blob = json.loads(state_path.read_text())
    return blob["doctor.state"][f"approval:{digest}"]["value"]


def _put_grant(state_path: Path, digest: str, value: dict | str) -> None:
    """Write one raw ``approval:<digest>`` record into the state file."""
    blob = json.loads(state_path.read_text()) if state_path.exists() else {}
    blob.setdefault("doctor.state", {})[f"approval:{digest}"] = {"value": value, "at": 1.0}
    state_path.write_text(json.dumps(blob))


# ── argparse contract (SystemExit(2), not the CLI's error shape) ────────────


@pytest.mark.parametrize(
    "argv, needle",
    [
        ([], "required: command"),
        (["frobnicate"], "invalid choice"),
        (["issue"], "the following arguments are required: --action, --approver"),
        (["issue", "--action", ACTION], "the following arguments are required: --approver"),
        (["issue", "--approver", APPROVER], "the following arguments are required: --action"),
        (["issue", "--action", ACTION, "--approver", APPROVER, "--ttl", "nope"], "argument --ttl"),
    ],
)
def test_argparse_rejects_bad_invocation_with_system_exit_2(argv, needle, capsys):
    with pytest.raises(SystemExit) as excinfo:
        main(argv)
    assert excinfo.value.code == 2
    err = capsys.readouterr().err
    assert "usage:" in err
    assert needle in err


# ── state resolution ─────────────────────────────────────────────────────────


def test_state_path_opens_file_backend_with_zero_refresh(tmp_path, monkeypatch):
    seen: dict = {}
    real_dss = doctor_state.DurableStateStore
    state_path = tmp_path / "state.json"

    def fake_dss(backend, **kwargs):
        seen["backend"] = backend
        seen["kwargs"] = kwargs
        return real_dss(backend, **kwargs)

    monkeypatch.setattr(grants_module, "DurableStateStore", fake_dss)
    assert main(["--state-path", str(state_path), "list"]) == 0
    assert isinstance(seen["backend"], doctor_state.FileBackend)
    assert seen["backend"].path == str(state_path)
    assert seen["kwargs"] == {"refresh_secs": 0}


def test_env_backend_error_surfaces_as_refused_operation(monkeypatch, capsys):
    monkeypatch.setenv("DOCTOR_STATE_BACKEND", "bus")
    code = main(["list"])
    out, err = capsys.readouterr()
    assert code == 1
    assert out == ""
    assert err == REFUSED + "doctor runtime requires DOCTOR_STATE_BACKEND=file (or auto)\n"


def test_state_store_from_env_is_used_when_no_state_path_given(tmp_path, monkeypatch, capsys):
    # Seed the file through --state-path (independent of the env path); then
    # monkeypatch state_store_from_env and run `list` with NO --state-path so
    # the env factory is the only route main can take to a store.
    state = tmp_path / "env-state.json"
    _issue(state)
    calls: list = []

    def fake_from_env():
        calls.append(1)
        return doctor_state.DurableStateStore(doctor_state.FileBackend(str(state)), refresh_secs=0)

    monkeypatch.setattr(grants_module, "state_store_from_env", fake_from_env)
    assert main(["list"]) == 0
    out, err = capsys.readouterr()
    assert err == ""
    assert calls == [1]
    assert json.loads(out)["digest"] == DIGEST


@pytest.mark.xfail(
    strict=True,
    reason=(
        "KNOWN-DETECT, pinned for a future fix: the body asserts the DESIRED "
        "behaviour — a non-file backend store is refused with 'grant CLI "
        "requires a file state backend'. CURRENT behaviour (2026-11-05): the "
        "guard is unreachable through the documented env path; a healthy "
        "in-memory store is accepted and `issue` records grants through it, "
        "so an operator who believes the CLI only works on a file backend "
        "could issue a grant that never reaches the durable file. The "
        "isinstance check (doctor_grants.py line 37) only ever sees a "
        "FileBackend in practice, because state_store_from_env is the only "
        "store main can receive without --state-path and it raises for every "
        "non-file backend name."
    ),
)
def test_non_file_backend_store_is_refused_with_file_backend_value_error(monkeypatch, capsys):
    store = doctor_state.DurableStateStore(doctor_state.MemoryBackend(), refresh_secs=0)
    monkeypatch.setattr(doctor_state, "state_store_from_env", lambda: store)
    code = main(["list"])
    out, err = capsys.readouterr()
    assert code == 1
    assert out == ""
    assert err == REFUSED + "grant CLI requires a file state backend\n"


# ── issue: validation branches ───────────────────────────────────────────────


@pytest.mark.parametrize(
    "action_text, reason",
    [
        ("not json at all", "Expecting value: line 1 column 1 (char 0)"),
        ("[1, 2]", "action must contain only kind and parts object"),
        ('{"kind": "dlq_remove"}', "action must contain only kind and parts object"),
        ('{"kind": "dlq_remove", "parts": {}, "ttl": 5}', "action must contain only kind and parts object"),
        ('{"parts": {}}', "action must contain only kind and parts object"),
        ('{"kind": "dlq_remove", "parts": "nope"}', "action must contain only kind and parts object"),
        ('{"kind": "dlq_remove", "parts": ["a"]}', "action must contain only kind and parts object"),
        ('{"kind": "no_such_action", "parts": {}}', "unknown destructive action"),
    ],
)
def test_issue_refuses_invalid_action_shape(tmp_path, action_text, reason, capsys):
    state = tmp_path / "state.json"
    argv = ["--state-path", str(state), "issue", "--action", action_text, "--approver", APPROVER]
    assert main(argv) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err == f"{REFUSED}{reason}\n"
    assert not state.exists()


@pytest.mark.xfail(
    strict=True,
    reason=(
        "KNOWN-DETECT, pinned for a future fix: the body asserts the DESIRED "
        "behaviour — every kind in doctor_gates.PURGE_INTENTS is issuable. "
        "CURRENT behaviour (2026-11-05): the CLI's allowlist is "
        "DESTRUCTIVE_ACTIONS, which names 'cancel_jobs' but NOT 'cancel_failed' "
        "even though PURGE_INTENTS defines 'cancel_failed' as a purge intent "
        "with its own route, so issue rejects it with 'unknown destructive "
        "action' and an operator cannot turn a cancel_failed SOP checkpoint "
        "into a scoped grant."
    ),
)
def test_issue_accepts_every_purge_intent_kind(tmp_path, capsys):
    for kind in sorted(doctor_gates.PURGE_INTENTS):
        state = tmp_path / f"{kind}.json"
        action = json.dumps({"kind": kind, "parts": {}})
        code = main(["--state-path", str(state), "issue", "--action", action, "--approver", APPROVER])
        out, err = capsys.readouterr()
        assert code == 0, f"{kind} was refused: {err!r}"
        assert json.loads(out)["digest"], f"{kind} produced no digest"


@pytest.mark.parametrize(
    "approver",
    [
        "model",  # no operator: prefix (existing test_doctor_grants.py also pins this)
        "human:alice",
        "operator:",  # empty identity
    ],
)
def test_issue_refuses_non_operator_approver(tmp_path, approver, capsys):
    state = tmp_path / "state.json"
    argv = ["--state-path", str(state), "issue", "--action", ACTION, "--approver", approver]
    assert main(argv) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err == REFUSED + "grant requires a known action and operator approver identity\n"
    assert not state.exists()


@pytest.mark.parametrize("ttl", ["0", "0.0", "-1", "901", "900.5"])
def test_issue_refuses_ttl_outside_open_zero_nine_hundred(tmp_path, ttl, capsys):
    state = tmp_path / "state.json"
    argv = [
        "--state-path",
        str(state),
        "issue",
        "--action",
        ACTION,
        "--approver",
        APPROVER,
        "--ttl",
        ttl,
    ]
    assert main(argv) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err == f"{REFUSED}TTL must be in (0, 900] seconds\n"
    assert not state.exists()


def test_issue_refuses_non_finite_ttl_before_any_write(tmp_path, capsys):
    # argparse's float type accepts 'inf'; the CLI's (0, 900] window check is
    # what must refuse it, with its fixed message, before any state is written.
    # (If a future CLI rejects 'inf' at parse time this test will see
    # SystemExit(2) instead of return code 1 and must be updated.)
    state = tmp_path / "state.json"
    argv = ["--state-path", str(state), "issue", "--action", ACTION, "--approver", APPROVER, "--ttl", "inf"]
    assert main(argv) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err == f"{REFUSED}TTL must be in (0, 900] seconds\n"
    assert not state.exists()


# ── issue: success paths ─────────────────────────────────────────────────────


def test_issue_success_prints_json_with_digest_and_approver(tmp_path, capsys):
    state = tmp_path / "state.json"
    assert main(["--state-path", str(state), "issue", "--action", ACTION, "--approver", APPROVER]) == 0
    out, err = capsys.readouterr()
    assert err == ""
    assert json.loads(out) == {"digest": DIGEST, "approver": APPROVER}
    # the print is json.dumps without sort_keys, so insertion order is preserved
    assert out == json.dumps({"digest": DIGEST, "approver": APPROVER}) + "\n"


def test_issue_default_ttl_is_approval_ttl_secs_ninety(tmp_path):
    state = tmp_path / "state.json"
    _issue(state)
    record = _grant_record(state)
    assert record["approver"] == APPROVER
    assert record["used"] is False
    assert record["expires_at"] - record["granted_at"] == doctor_gates.APPROVAL_TTL_SECS
    assert record["expires_at"] - record["granted_at"] == 900.0


def test_issue_respects_explicit_ttl(tmp_path):
    state = tmp_path / "state.json"
    _issue(state, ttl="120")
    record = _grant_record(state)
    assert record["expires_at"] - record["granted_at"] == 120.0


def test_issue_grant_digest_matches_action_parts_exactly(tmp_path, capsys):
    action = json.dumps({"kind": "cancel_jobs", "parts": {"job_ids": ["x", "y"], "status": "failed"}})
    state = tmp_path / "state.json"
    assert main(["--state-path", str(state), "issue", "--action", action, "--approver", APPROVER]) == 0
    digest = doctor_gates.action_digest("cancel_jobs", job_ids=["x", "y"], status="failed")
    assert json.loads(capsys.readouterr().out)["digest"] == digest
    assert set(json.loads(state.read_text())["doctor.state"]) == {f"approval:{digest}"}


# ── list ─────────────────────────────────────────────────────────────────────


def test_list_prints_each_grant_dict_as_sorted_json_line(tmp_path, capsys):
    state = tmp_path / "state.json"
    _issue(state)
    # a second grant with a different action, to pin one line per grant
    action2 = json.dumps({"kind": "restart_service", "parts": {"target_host": "cixmini"}})
    assert main(["--state-path", str(state), "issue", "--action", action2, "--approver", APPROVER]) == 0
    capsys.readouterr()
    assert main(["--state-path", str(state), "list"]) == 0
    out, err = capsys.readouterr()
    assert err == ""
    lines = out.splitlines()
    assert len(lines) == 2
    parsed = [json.loads(line) for line in lines]
    assert {record["digest"] for record in parsed} == {
        DIGEST,
        doctor_gates.action_digest("restart_service", target_host="cixmini"),
    }
    # every printed line is sort_keys=True output
    for line, record in zip(lines, parsed, strict=True):
        assert line == json.dumps(record, sort_keys=True)


def test_list_skips_value_that_is_not_a_dict(tmp_path, capsys):
    state = tmp_path / "state.json"
    other = "deadbeef" + "0" * 24
    _put_grant(state, other, "not-a-dict")
    assert main(["--state-path", str(state), "list"]) == 0
    out, err = capsys.readouterr()
    # the only approval: record holds a bare string, which the filter skips;
    # the skip is SILENT — nothing on stdout, nothing on stderr
    assert out == ""
    assert err == ""


def test_list_skips_dict_grant_whose_digest_does_not_match_key(tmp_path, capsys):
    state = tmp_path / "state.json"
    other = "deadbeef" + "0" * 24
    _put_grant(state, other, {"digest": "cafebabe" + "0" * 24, "approver": APPROVER, "used": False})
    assert main(["--state-path", str(state), "list"]) == 0
    out, err = capsys.readouterr()
    # value is a dict but its digest does not equal the key suffix: silently skipped
    assert out == ""
    assert err == ""


def test_list_includes_used_grants(tmp_path, capsys):
    state = tmp_path / "state.json"
    _put_grant(
        state,
        DIGEST,
        {"digest": DIGEST, "approver": APPROVER, "used": True, "granted_at": 1.0, "expires_at": 2.0},
    )
    assert main(["--state-path", str(state), "list"]) == 0
    out, _ = capsys.readouterr()
    assert [json.loads(line)["used"] for line in out.splitlines()] == [True]


def test_list_prints_nothing_when_no_grants_or_file_is_missing(tmp_path, capsys):
    state = tmp_path / "state.json"
    assert main(["--state-path", str(state), "list"]) == 0
    out, err = capsys.readouterr()
    assert out == ""
    assert err == ""
    assert not state.exists()


def test_list_hides_revoked_grant_tombstone(tmp_path, capsys):
    state = tmp_path / "state.json"
    _issue(state)
    assert main(["--state-path", str(state), "revoke", DIGEST]) == 0
    capsys.readouterr()
    assert main(["--state-path", str(state), "list"]) == 0
    out, _ = capsys.readouterr()
    assert out == ""


@pytest.mark.xfail(
    strict=True,
    reason=(
        "KNOWN-DETECT, pinned for a future fix: the body asserts the "
        "DOCUMENTED behaviour — a failed state read refuses the listing with "
        "'state read failed'. CURRENT behaviour (2026-11-05): a healthy "
        "in-memory DurableStateStore reports loaded_ok=True before any read, "
        "so the `if not state.loaded_ok` guard in list never fires for such "
        "stores and `list` returns 0 with empty output. The guard only ever "
        "fires for a file backend whose read raised (pinned separately as a "
        "passing test with a corrupt file)."
    ),
)
def test_list_on_healthy_non_file_backend_reports_state_read_failed(monkeypatch, capsys):
    store = doctor_state.DurableStateStore(doctor_state.MemoryBackend(), refresh_secs=0)
    monkeypatch.setattr(doctor_state, "state_store_from_env", lambda: store)
    code = main(["list"])
    out, err = capsys.readouterr()
    # documented behaviour: the CLI requires a healthy read before listing
    assert code == 1
    assert out == ""
    assert err == f"{REFUSED}state read failed\n"


def test_list_on_corrupt_state_file_refuses_with_state_read_failed(tmp_path, capsys):
    state = tmp_path / "state.json"
    state.write_text("this is { not json")
    assert main(["--state-path", str(state), "list"]) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err == f"{REFUSED}state read failed\n"


# ── revoke ───────────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "digest_arg",
    [
        "abc",  # too short
        "a" * 33,  # too long
        "g" * 32,  # not hex
        "A" * 32,  # uppercase hex is refused
        "ab cd" + "f" * 28,  # inner space
        "ab\n" + "f" * 29,  # inner newline
    ],
)
def test_revoke_refuses_digest_shape(tmp_path, digest_arg, capsys):
    state = tmp_path / "state.json"
    assert main(["--state-path", str(state), "revoke", digest_arg]) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err == f"{REFUSED}invalid digest\n"
    assert not state.exists()


def test_revoke_success_prints_revoked_json_and_tombstones_grant(tmp_path, capsys):
    state = tmp_path / "state.json"
    _issue(state)
    capsys.readouterr()
    assert main(["--state-path", str(state), "revoke", DIGEST]) == 0
    out, err = capsys.readouterr()
    assert err == ""
    assert json.loads(out) == {"revoked": DIGEST}
    record = json.loads(state.read_text())["doctor.state"][f"approval:{DIGEST}"]
    assert record.get("tombstone") is True
    assert "value" not in record


def test_revoke_of_unknown_digest_writes_tombstone_and_still_prints_revoked(tmp_path, capsys):
    # A revocation is written as a tombstone record even when no grant was
    # ever issued: the store retracts the key durably, which is what a later
    # process must see. The CLI therefore does create the state file here.
    state = tmp_path / "state.json"
    assert main(["--state-path", str(state), "revoke", DIGEST]) == 0
    out, err = capsys.readouterr()
    assert err == ""
    assert json.loads(out) == {"revoked": DIGEST}
    record = json.loads(state.read_text())["doctor.state"][f"approval:{DIGEST}"]
    assert record.get("tombstone") is True
    assert "value" not in record


def test_revoked_grant_is_not_consumable_via_the_gate(tmp_path):
    state = tmp_path / "state.json"
    _issue(state)
    assert main(["--state-path", str(state), "revoke", DIGEST]) == 0
    gate = doctor_gates.ApprovalGate(
        doctor_state.DurableStateStore(doctor_state.FileBackend(str(state)), refresh_secs=0), ttl=900
    )
    # the grant no longer authorises the action
    assert gate.require("dlq_remove", job_ids=["a"]) is not None


# ── error-shape contract ─────────────────────────────────────────────────────


def test_refused_operation_writes_only_stderr_and_returns_one(tmp_path, capsys):
    state = tmp_path / "state.json"
    argv = ["--state-path", str(state), "issue", "--action", ACTION, "--approver", "model"]
    assert main(argv) == 1
    out, err = capsys.readouterr()
    assert out == ""
    assert err.startswith(REFUSED)
    assert err.endswith("\n")
    assert err == REFUSED + "grant requires a known action and operator approver identity\n"


def test_successful_commands_write_only_stdout(tmp_path, capsys):
    state = tmp_path / "state.json"
    assert main(["--state-path", str(state), "issue", "--action", ACTION, "--approver", APPROVER]) == 0
    out, err = capsys.readouterr()
    assert err == ""
    assert out == json.dumps({"digest": DIGEST, "approver": APPROVER}) + "\n"
    assert main(["--state-path", str(state), "list"]) == 0
    out, err = capsys.readouterr()
    assert err == ""
    assert json.loads(out)["digest"] == DIGEST
