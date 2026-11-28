"""The test-integrity guard needs a git path; the doctor only knows a repo NAME.

Live 2026-11-02: ``integrity(row["repo"], ...)`` ran ``git -C <name> diff`` and failed with CalledProcessError, so
every continuation with a pending fix was rejected ("changed tests it must not (cannot read the fix diff)").
"""

from __future__ import annotations

import subprocess
from pathlib import Path

from hive.workers import doctor, doctor_head_match


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _repo_with_a_new_test(tmp_path: Path) -> tuple[Path, str, str]:
    repo = tmp_path / "mirror.git"
    repo.mkdir()
    _git(repo, "init", "-q")
    (repo / "code.py").write_text("x = 1\n")
    _git(repo, "add", "code.py")
    _git(repo, "commit", "-q", "-m", "base")
    base = _git(repo, "rev-parse", "HEAD")
    (repo / "test_code.py").write_text("def test_x():\n    assert 1\n")
    _git(repo, "add", "test_code.py")
    _git(repo, "commit", "-q", "-m", "fix adds a test")
    return repo, base, _git(repo, "rev-parse", "HEAD")


def test_the_guard_reads_the_diff_from_the_mirror_not_from_the_repo_name(tmp_path, monkeypatch):
    repo, base, head = _repo_with_a_new_test(tmp_path)
    seen = {}

    def fake_mirror(name, tip, reviewed, **_kw):
        seen["name"] = name
        return str(repo)

    monkeypatch.setattr(doctor_head_match, "mirror_checkout", fake_mirror)
    verdict = doctor.integrity_on_mirror("graeae-hive", base=base, head=head)
    assert seen["name"] == "graeae-hive"
    assert verdict["ok"] is True, verdict


def test_a_repo_with_no_mirror_fails_closed_with_a_clear_reason(monkeypatch):
    monkeypatch.setattr(doctor_head_match, "mirror_checkout", lambda *a, **k: None)
    verdict = doctor.integrity_on_mirror("graeae-hive", base="a" * 40, head="b" * 40)
    assert verdict["ok"] is False
    assert "mirror" in verdict["why"]


def test_the_continuation_sweep_is_wired_to_the_mirror_wrapper():
    import inspect

    assert "integrity=integrity_on_mirror" in inspect.getsource(doctor.run_continuation_sweep)
