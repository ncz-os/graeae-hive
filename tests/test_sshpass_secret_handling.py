"""Exercise password-auth SSH without contacting a host.

Covers the round-1 review fixes:
- stdin reaches remote sudo without forcing a PTY
- the generated shell recipe is wrapped uniformly in ``bash -c`` (bash-only syntax)
- redact_ssh_output never suppresses diagnostics when the password contains a newline
- live_deployer redacts credential echoes in stdout and stderr
- registry skips password-bearing paths instead of producing bogus slugs
- short credential values are redacted
- OSError reporting includes the missing executable name
"""

import secrets
import subprocess
from types import SimpleNamespace

import pytest

from hive import registry
from hive.core import doctor_core
from hive.cp import gates, live_deployer


@pytest.fixture
def fake_sshpass(tmp_path, monkeypatch):
    password = secrets.token_hex(16) + " *[$]"
    marker = tmp_path / "sshpass-checked"
    fake = tmp_path / "sshpass"
    fake.write_text(
        """#!/bin/bash
[[ "$1" == -e && "$2" == ssh && "$SSHPASS" == "$EXPECTED_PASSWORD" ]] || exit 90
for arg in "$@"; do
    [[ "$arg" != *"$EXPECTED_PASSWORD"* ]] || exit 91
done
if [[ "$EXPECT_SUDO" == yes ]]; then
    IFS= read -r sudo_input
    [[ "$sudo_input" == "$SSHPASS" ]] || exit 92
fi
printf 'checked' > "$SSH_CHECK_MARKER"
printf 'SSH stdout: %s\n' "$SSHPASS"
printf 'SSH stderr: %s\n' "$SSHPASS" >&2
exit 5
"""
    )
    fake.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path), prepend=":")
    monkeypatch.setenv("EXPECTED_PASSWORD", password)
    monkeypatch.setenv("SSH_CHECK_MARKER", str(marker))
    monkeypatch.setenv("EXPECT_SUDO", "no")
    return password, marker


def test_discovery_password_is_scoped_and_failure_is_quiet(fake_sshpass, capsys):
    password, marker = fake_sshpass
    assert registry.discover_argonas(host="example.invalid", password=password) == set()
    assert marker.read_text() == "checked"
    captured = capsys.readouterr()
    assert captured.out == captured.err == ""


def test_discovery_skips_password_bearing_path(monkeypatch):
    """A password-bearing path must not become a bogus slug."""
    password = "ab"
    import unittest.mock as mock

    with mock.patch.object(registry.subprocess, "run") as m:
        m.return_value = subprocess.CompletedProcess(
            args=[], returncode=0,
            stdout=f"/mnt/git/{password}.git\n",
            stderr="",
        )
        slugs = registry.discover_argonas(host="example.invalid", password=password)
        assert slugs == set()


def test_doctor_restart_sanitizes_failure(fake_sshpass, monkeypatch):
    password, marker = fake_sshpass
    monkeypatch.setenv("CIXMINI_IP", "example.invalid")
    monkeypatch.setenv("CIXMINI_SSH_PASSWORD", password)
    monkeypatch.setenv("EXPECT_SUDO", "yes")
    monkeypatch.setattr(doctor_core, "ssh_rate_ok", lambda *a, **kw: True)
    monkeypatch.setattr(doctor_core, "_record_ssh_action", lambda *a, **kw: None)
    result = doctor_core.action_restart_service(
        "cixmini",
        "zeroclaw-worker.service",
        state=SimpleNamespace(persist_ok=True),
        approvals=SimpleNamespace(require=lambda *a, **kw: None),
    )
    assert marker.read_text() == "checked"
    assert password not in result
    assert "SSH stderr: [REDACTED]" in result


def _patch_doctor_restart(monkeypatch):
    """Patch doctor_core so action_restart_service runs without a real host."""
    monkeypatch.setattr(doctor_core, "ssh_rate_ok", lambda *a, **kw: True)
    monkeypatch.setattr(doctor_core, "_record_ssh_action", lambda *a, **kw: None)


def test_doctor_restart_sends_password_without_forcing_tty(fake_sshpass, monkeypatch):
    """sudo -S receives stdin without merging remote stderr through a PTY."""
    password, marker = fake_sshpass
    monkeypatch.setenv("CIXMINI_IP", "example.invalid")
    monkeypatch.setenv("CIXMINI_SSH_PASSWORD", password)
    monkeypatch.setenv("EXPECT_SUDO", "yes")
    _patch_doctor_restart(monkeypatch)
    # Patch subprocess.run to capture the cmd.
    import unittest.mock as mock
    with mock.patch.object(doctor_core.subprocess, "run") as m:
        m.return_value = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="sudo: password required")
        doctor_core.action_restart_service(
            "cixmini", "zeroclaw-worker.service",
            state=SimpleNamespace(persist_ok=True),
            approvals=SimpleNamespace(require=lambda *a, **kw: None),
        )
    cmd = m.call_args.args[0]
    assert "-tt" not in cmd
    assert "sudo -S -p ''" in cmd[-1]
    # sshpass must still be present (it provides the SSH password via SSHPASS).
    assert cmd[0] == "sshpass"
    assert cmd[1] == "-e"
    # The password must be sent on stdin (not in the argv).
    assert m.call_args.kwargs.get("input") == password + "\n"


def test_doctor_restart_error_includes_filename(fake_sshpass, monkeypatch):
    """OSError reporting must name the missing executable (F5)."""
    password, _marker = fake_sshpass
    monkeypatch.setenv("CIXMINI_IP", "example.invalid")
    monkeypatch.setenv("CIXMINI_SSH_PASSWORD", password)
    _patch_doctor_restart(monkeypatch)
    import unittest.mock as mock
    # FileNotFoundError(errno, strerror, filename) — the third arg sets .filename
    # without putting the path into .args (the subprocess error path).
    with mock.patch.object(doctor_core.subprocess, "run",
                           side_effect=FileNotFoundError(2, "No such file or directory", "sshpass")):
        result = doctor_core.action_restart_service(
            "cixmini", "zeroclaw-worker.service",
            state=SimpleNamespace(persist_ok=True),
            approvals=SimpleNamespace(require=lambda *a, **kw: None),
        )
    assert "FileNotFoundError" in result
    assert "sshpass" in result


def test_control_plane_restart_sanitizes_stdout_and_stderr(fake_sshpass, monkeypatch):
    """Credential echoes are redacted from both returned output fields."""
    password, marker = fake_sshpass
    monkeypatch.setenv("CIXMINI_IP", "example.invalid")
    monkeypatch.setenv("CIXMINI_SSH_PASSWORD", password)
    monkeypatch.setenv("EXPECT_SUDO", "yes")
    monkeypatch.setattr(live_deployer, "restart_allowed", lambda *a: "")
    monkeypatch.setitem(
        gates.RESTART_TARGETS,
        "cixmini",
        {"address_env": "CIXMINI_IP", "user": "worker", "auth": "password", "password_env": "CIXMINI_SSH_PASSWORD"},
    )
    result = live_deployer.SshRestartPort().restart("cixmini", "zeroclaw-worker@1")
    assert marker.read_text() == "checked"
    assert result["returncode"] == 5
    assert password not in result["active"]
    assert result["active"] == "SSH stdout: [REDACTED]"
    assert "SSH stderr: [REDACTED]" in result["stderr_tail"]


def test_control_plane_restart_handles_short_password(fake_sshpass, monkeypatch):
    """The restart port redacts short credentials in returned output."""
    short_pw = "ab"
    _password, marker = fake_sshpass
    monkeypatch.setenv("EXPECTED_PASSWORD", short_pw)
    monkeypatch.setenv("CIXMINI_IP", "example.invalid")
    monkeypatch.setenv("CIXMINI_SSH_PASSWORD", short_pw)
    monkeypatch.setattr(live_deployer, "restart_allowed", lambda *a: "")
    monkeypatch.setitem(gates.RESTART_TARGETS, "cixmini", {
        "address_env": "CIXMINI_IP", "user": "worker", "auth": "password",
        "password_env": "CIXMINI_SSH_PASSWORD",
    })
    result = live_deployer.SshRestartPort().restart("cixmini", "zeroclaw-worker@1")
    assert marker.read_text() == "checked"
    assert result["active"] == "SSH stdout: [REDACTED]"


def test_generated_shell_recipe_uses_bash_wrapper(fake_sshpass, monkeypatch):
    """Both branches must use bash -c (F3): bash-only syntax must not run under sh."""
    password, marker = fake_sshpass
    monkeypatch.setattr(
        doctor_core, "all_fleet_hosts",
        lambda: {
            "testhost": {"auth": "sshpass", "ip": "example.invalid"},
            "nokeyhost": {"auth": "passwordless", "ip": "example.invalid"},
        },
    )
    sshpass_task = doctor_core._build_token_fix_codex_task("testhost")
    sshpass_recipe = sshpass_task.split("STEP 1", 1)[1].split("\n", 1)[1].split("STEP 2", 1)[0].strip()
    assert sshpass_recipe.startswith("bash -c"), f"sshpass branch must start with bash -c: {sshpass_recipe[:60]}"

    nokey_task = doctor_core._build_token_fix_codex_task("nokeyhost")
    nokey_recipe = nokey_task.split("STEP 1", 1)[1].split("\n", 1)[1].split("STEP 2", 1)[0].strip()
    assert nokey_recipe.startswith("bash -c"), f"key-auth branch must start with bash -c: {nokey_recipe[:60]}"


def test_generated_shell_recipe_sanitizes_failure(fake_sshpass, monkeypatch):
    password, marker = fake_sshpass
    monkeypatch.setenv("TESTHOST_SSH_PASSWORD", password)
    monkeypatch.setattr(
        doctor_core, "all_fleet_hosts",
        lambda: {"testhost": {"auth": "sshpass", "ip": "example.invalid"}},
    )
    task = doctor_core._build_token_fix_codex_task("testhost")
    recipe = task.split("STEP 1", 1)[1].split("\n", 1)[1].split("STEP 2", 1)[0].strip()
    # The recipe is now `bash -c '...'`. Run it via bash (which handles the outer call).
    result = subprocess.run(["bash", "-x", "-c", recipe], capture_output=True, text=True, timeout=10)
    assert marker.read_text() == "checked"
    assert result.returncode == 5
    assert password not in result.stdout + result.stderr
    assert "SSH stdout: [REDACTED]" in result.stdout
    assert "SSH stderr: [REDACTED]" in result.stderr


def test_shell_redact_helper_preserves_output_and_redacts_password():
    """The line helper retains diagnostics while replacing credential text."""
    script = doctor_core._SSH_REDACT_OUTPUT + """
PASSWORD='ordinary-password'
printf '%s\\n' 'ordinary-password and useful diagnostic' | redact_ssh_output
"""
    result = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=5)
    assert result.stdout == "[REDACTED] and useful diagnostic\n"
    assert result.returncode == 0
