"""The verifier must not crash when its workspace directory survives the rmtree."""

from __future__ import annotations

from hive.workers import hive_verifier


class _Failed:
    returncode = 1
    stdout = "clone failed: synthetic"
    stderr = ""


def test_an_existing_workspace_is_reused_not_a_file_exists_crash(tmp_path, monkeypatch):
    # A prior crash, a killed process, or an unreadable rmtree can leave
    # <root>/<job_id> in place. ``mkdir(parents=True)`` without exist_ok then
    # raised FileExistsError and the verify row was cancelled unhandled.
    (tmp_path / "job-1").mkdir()
    monkeypatch.setattr(hive_verifier.shutil, "rmtree", lambda *args, **kwargs: None)
    monkeypatch.setattr(hive_verifier, "_git", lambda *args, **kwargs: _Failed())

    out = hive_verifier.verify(
        {"repo": "graeae-hive", "head_branch": "hv/x", "base": "main", "tip": "a" * 40},
        job_id="job-1",
        git_base="ssh://example.invalid",
        root=tmp_path,
        cache=tmp_path / "cache",
        host="test",
        timeout=5,
    )

    assert "clone failed" in (out.get("detail") or out.get("summary") or "")
