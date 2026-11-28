"""The doctor's git mirror survives a start-up fetch burst (live 2026-11-02).

At start-up every sweep asks the mirror for several repos within a second and
the git host refuses some of the ssh connections ("git mirror fetch failed for
graeae-hive / meta-cix / cix-installer / mnemos"). The fetch was one-shot, so
each of those repos then waited the whole throttle interval with no answer and
every rule that needs git (merged settle, head match, obsolete settle) read
"not proven". One bounded retry after a short backoff rides out the burst; a
host that is really down still fails closed after the retry, and the failure
is logged with git's own reason.
"""

from __future__ import annotations

import subprocess

from hive.workers import doctor_head_match


def _bare(tmp_path):
    base = tmp_path / "base"
    base.mkdir()
    work = tmp_path / "work"
    subprocess.run(["git", "init", "-q", "-b", "main", str(work)], check=True)
    (work / "a.txt").write_text("a\n")
    subprocess.run(["git", "-C", str(work), "add", "a.txt"], check=True)
    subprocess.run(
        ["git", "-C", str(work), "-c", "user.name=t", "-c", "user.email=t@e", "commit", "-q", "-m", "a"], check=True
    )
    tip = subprocess.run(["git", "-C", str(work), "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
    subprocess.run(["git", "clone", "-q", "--bare", str(work), str(base / "demo.git")], check=True)
    return str(base), tip


def test_one_failed_fetch_is_retried_once_after_a_backoff(tmp_path, monkeypatch):
    base, tip = _bare(tmp_path)
    doctor_head_match.reset_mirror_throttle()
    real = doctor_head_match._git
    calls = {"fetch": 0}
    sleeps = []

    def flaky(repo, *args):
        if args and args[0] == "fetch":
            calls["fetch"] += 1
            if calls["fetch"] == 1:
                return 255, ""
        return real(repo, *args)

    monkeypatch.setattr(doctor_head_match, "_git", flaky)
    monkeypatch.setattr(doctor_head_match, "_fetch_sleep", sleeps.append)
    got = doctor_head_match.mirror_checkout("demo", tip, None, base=base, cache_root=str(tmp_path / "cache"))
    assert got is not None
    assert calls["fetch"] == 2
    assert sleeps == [doctor_head_match.MIRROR_FETCH_RETRY_DELAY]


def test_a_host_that_stays_down_fails_closed_after_exactly_one_retry(tmp_path, monkeypatch, caplog):
    doctor_head_match.reset_mirror_throttle()
    calls = {"fetch": 0}

    def down(repo, *args):
        if args and args[0] == "fetch":
            calls["fetch"] += 1
            return 128, ""
        return 1, ""

    monkeypatch.setattr(doctor_head_match, "_git", down)
    monkeypatch.setattr(doctor_head_match, "_fetch_sleep", lambda _s: None)
    got = doctor_head_match.mirror_checkout(
        "demo", "a" * 40, None, base=str(tmp_path / "nowhere"), cache_root=str(tmp_path / "cache")
    )
    assert got is None
    assert calls["fetch"] == 2  # bounded: one retry, never a loop
    assert "git mirror fetch failed for demo" in caplog.text


def test_the_retry_is_still_one_throttled_fetch_per_interval(tmp_path, monkeypatch):
    doctor_head_match.reset_mirror_throttle()
    calls = {"fetch": 0}

    def down(repo, *args):
        if args and args[0] == "fetch":
            calls["fetch"] += 1
            return 128, ""
        return 1, ""

    monkeypatch.setattr(doctor_head_match, "_git", down)
    monkeypatch.setattr(doctor_head_match, "_fetch_sleep", lambda _s: None)
    for _ in range(3):
        doctor_head_match.mirror_checkout(
            "demo", "a" * 40, None, base=str(tmp_path / "nowhere"), cache_root=str(tmp_path / "cache"), now=1000.0
        )
    assert calls["fetch"] == 2  # the first pass's fetch + its one retry; later passes are throttled
