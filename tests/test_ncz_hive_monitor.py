"""Tests for deploy/ncz_hive_monitor.py (pytest, no network, no real tty).

Style follows repo deploy-script tests: import the module, drive the pure
core directly, stub I/O at the boundary.
"""

from __future__ import annotations

import contextlib
import json
import os
import pty
import re
import select
import subprocess
import sys
import time
import tty
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "deploy"))

import ncz_hive_monitor as mon  # noqa: E402


@pytest.fixture()
def sample_listing():
    return json.loads((ROOT / "tests/fixtures/hive_monitor_job_list.sample.json").read_text())


def _state(host="typhon", **kw):
    st = mon.MonitorState(host)
    st.counts = {"queued": 1, "claimed": 2, "needs-review": 1, "failed": 1}
    for k, v in kw.items():
        setattr(st, k, v)
    return st


# -- core: import without a tty --------------------------------------------


def test_import_has_no_tty_side_effects():
    assert mon.VERSION
    assert hasattr(mon, "compose_page")
    assert hasattr(mon, "build_foot_argv")
    assert hasattr(mon, "wayland_available")


# -- page composition -------------------------------------------------------


@pytest.mark.parametrize("size", [(80, 24), (132, 43), (200, 60)])
def test_compose_sizes(size):
    now = 1793315000.0
    st = _state()
    st.my_job = {
        "id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
        "project": "p",
        "kind": "zeroclaw",
        "status": "claimed",
        "retry_count": 1,
        "max_retries": 3,
        "claimed_model": "m",
        "started_at": now - 65,
    }
    st.job_start = now - 65
    w, h = size
    grid = mon.compose_page(st, w, h, 3, now, "green", False)
    assert len(grid) == h
    assert all(len(r) == w for r in grid)
    text = "\n".join(grid)
    assert "NCZ-OS HIVE JOB MONITOR" in text
    assert "aaaaaaaa" in text
    assert "QUEUED" in text and "LAMPS" in text


def test_compose_too_small():
    grid = mon.compose_page(_state(), 40, 12, 0, 1793315000.0, "green", False)
    assert len(grid) == 12
    assert all(len(r) == 40 for r in grid)
    assert "TOO SMALL" in grid[0]


def test_compose_standby():
    grid = mon.compose_page(_state(), 80, 24, 5, 1793315000.0, "green", False)
    text = "\n".join(grid)
    assert "STANDBY  NO JOB" in text
    assert "o o o o o o o o" in text  # dark lamps


def test_box_ascii_fallback():
    uni = mon.compose_page(_state(), 80, 24, 0, 1793315000.0, "green", False)
    asc = mon.compose_page(_state(), 80, 24, 0, 1793315000.0, "green", True)
    assert "┌" in uni[1]
    assert asc[1].startswith("+") and set(asc[1]) <= set("+- JOB")
    assert not any(ord(c) > 127 for c in "\n".join(asc))


def test_detect_ascii():
    assert mon.detect_ascii(lang="C", term="xterm") is True
    assert mon.detect_ascii(lang="en_US.UTF-8", term="xterm-256color") is False
    assert mon.detect_ascii(lang="en_US.UTF-8", term="linux") is True


def test_counters():
    assert mon.format_counter(3) == "0003"
    assert mon.format_counter(12345) == "9999"
    grid = mon.compose_page(_state(), 80, 24, 0, 1793315000.0, "green", False)
    tote = next(r for r in grid if "QUEUED" in r)
    assert re.search(r"QUEUED 0001.*CLAIMED 0002.*NEEDS-REVIEW 0001.*FAILED 0001", tote)


def test_lamps_reels_deterministic():
    assert mon.render_lamps(0, True) == "@ @ o o o o o o"
    assert mon.render_lamps(7, True) == "@ o o o o o o @"
    assert mon.render_lamps(0, True) == mon.render_lamps(8, True)  # period 8
    assert mon.render_lamps(99, False) == "o o o o o o o o"
    assert mon.reel_frame(0, True) == mon.reel_frame(4, True)  # period 4
    assert mon.reel_frame(9, False) == mon.reel_frame(3, False)  # idle still


def test_elapsed():
    assert mon.format_elapsed(0) == "00:00:00"
    assert mon.format_elapsed(3723) == "01:02:03"
    assert mon.format_elapsed(-5) == "00:00:00"


def test_log_scrolling_truncation():
    st = _state()
    for i in range(50):
        st.add_event(f"event number {i} with a very long tail {'x' * 200}", f"job{i}")
    grid = mon.compose_page(st, 80, 24, 0, 1793315000.0, "green", False)
    assert len(grid) == 24 and all(len(r) == 80 for r in grid)
    text = "\n".join(grid)
    assert "event number 49" in text
    assert "event number 0" not in text  # scrolled off


# -- parsing -----------------------------------------------------------------


def test_parse_sample_listing(sample_listing):
    parsed = mon.parse_job_list(sample_listing, "typhon")
    assert parsed["counts"] == {"queued": 1, "claimed": 2, "needs-review": 1, "failed": 1}
    assert [j["id"] for j in parsed["mine"]] == ["aaaa1111-0000-4000-8000-000000000001"]
    assert mon.derive_phase(parsed["mine"][0]) == "CLAIMED"
    other = [j for j in parsed["jobs"] if j["id"].startswith("dddd")][0]
    assert mon.derive_phase(other) == "REVIEW"


def test_parse_stale_empty_malformed():
    assert mon.parse_job_list({}, "h")["jobs"] == []
    assert mon.parse_job_list({"jobs": []}, "h")["counts"]["queued"] == 0
    assert mon.parse_job_list({"jobs": "garbage"}, "h")["jobs"] == []
    assert mon.parse_job_list(None, "h")["mine"] == []
    assert mon.parse_job_list({"jobs": [{"status": "bogus"}]}, "h")["counts"]["failed"] == 0


def test_host_match_variants():
    assert mon.host_matches_claim("typhon", "urn:agent:zeroclaw:typhon:1")
    assert mon.host_matches_claim("TYPHON", "urn:agent:zeroclaw:typhon:1")
    assert not mon.host_matches_claim("typhon", "urn:agent:zeroclaw:other:1")
    assert not mon.host_matches_claim("typhon", None)
    assert not mon.host_matches_claim("", "urn:agent:zeroclaw:typhon:1")


def test_derive_phase_iterations():
    assert mon.derive_phase({"status": "done"}) == "DONE"
    assert mon.derive_phase({"status": "claimed", "result": {"models": {"author": "m"}}}) == "AUTHOR"
    assert (
        mon.derive_phase(
            {"status": "claimed", "result": {"loop_result": {"teardown": {"reason": "reviewer_unavailable"}}}}
        )
        == "REVIEW"
    )
    assert mon.derive_phase({}) == "CLAIMED"
    assert mon.derive_iteration({"retry_count": 1, "max_retries": 3}) == (2, 4)
    assert mon.derive_iteration({}) == (1, 1)


def test_state_events(sample_listing):
    st = mon.MonitorState("typhon")
    st.update_from_listing(mon.parse_job_list(sample_listing, "typhon"), now=1000.0)
    assert st.my_job is not None
    assert any("claimed" in t for _, _, t in st.events)
    # Phase change emits an event.
    mine = dict(st.my_job)
    mine["result"] = {"models": {"author": "m"}}
    st.update_from_listing({"jobs": [], "mine": [mine], "counts": st.counts}, now=1001.0)
    assert any("phase" in t for _, _, t in st.events)
    # Job leaves -> finish event.
    st.update_from_listing({"jobs": [], "mine": [], "counts": st.counts}, now=1002.0)
    assert st.my_job is None and any("finished" in t for _, _, t in st.events)


def test_process_list_fallback(monkeypatch):
    class R:
        returncode = 0
        stdout = "  PID COMMAND\n    1 python3 hive_worker.py --foo\n"

    monkeypatch.setattr(subprocess, "run", lambda *a, **k: R())
    assert mon.process_list_busy() is True
    R.stdout = "  PID COMMAND\n    1 python3 something_else.py\n"
    assert mon.process_list_busy() is False


# -- diff --------------------------------------------------------------------


def test_diff_only_changed_rows():
    old = ["aaa", "bbb", "ccc"]
    new = ["aaa", "B", "ccc", "ddd"]
    changed = mon.diff_lines(old, new)
    assert changed == [(1, "B"), (3, "ddd")]
    styled = ["A", "B", "C", "D"]
    blob = mon.diff_to_ansi(old, styled, changed)
    assert blob == "\x1b[2;1HB\x1b[4;1HD".encode("utf-8")  # noqa: UP012 -- explicit is clearer here
    assert mon.diff_lines(old, list(old)) == []


def test_restore_sequence_on_exit_and_exception():
    writes: list[str] = []

    class FakeOut:
        def write(self, t):
            writes.append(t)

        def flush(self):
            pass

    scr = mon.Screen(None, enable_mouse=True)
    scr.out = FakeOut()
    scr.restore()
    seq = "".join(writes)
    assert "\x1b[?1003l\x1b[?1006l" in seq
    assert "\x1b[?25h" in seq and "\x1b[0m" in seq and "\x1b[?1049l" in seq


# -- wayland front-end --------------------------------------------------------


def test_foot_argv_exact(monkeypatch):
    argv = mon.build_foot_argv("/opt/x/ncz_hive_monitor.py", 16)
    assert argv == [
        "foot",
        "--fullscreen",
        "--app-id",
        "ncz-hive-monitor",
        "--title",
        "ncz-hive-monitor",
        "-o",
        "cursor.blink=no",
        "-o",
        "scrollback.lines=0",
        "-o",
        "font.size=16",
        "-o",
        "colors.background=000000",
        "-o",
        "colors.foreground=33ff33",
        "-e",
        "/opt/x/ncz_hive_monitor.py",
        "--tty-self",
    ]


def test_wayland_fallback_no_foot(monkeypatch, tmp_path):
    monkeypatch.setenv("WAYLAND_DISPLAY", "wayland-0")
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    (tmp_path / "wayland-0").touch()
    monkeypatch.setattr(mon.shutil, "which", lambda *a, **k: None)
    ok, reason = mon.wayland_available()
    assert ok is False and "foot" in reason


def test_wayland_fallback_no_socket(monkeypatch, tmp_path):
    monkeypatch.delenv("WAYLAND_DISPLAY", raising=False)
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    monkeypatch.setattr(mon.shutil, "which", lambda *a, **k: "/usr/bin/foot")
    ok, reason = mon.wayland_available()
    assert ok is False and "WAYLAND_DISPLAY" in reason


def test_wayland_exec(monkeypatch):
    monkeypatch.setenv("WAYLAND_DISPLAY", "wayland-0")
    monkeypatch.setenv("XDG_RUNTIME_DIR", "/run/user/1000")
    monkeypatch.setattr(mon.shutil, "which", lambda *a, **k: "/usr/bin/foot")
    monkeypatch.setattr(mon.os.path, "exists", lambda *a, **k: True)
    called = {}

    def fake_exec(cmd, argv):
        called["cmd"] = cmd
        called["argv"] = argv
        raise RuntimeError("no real exec in tests")

    monkeypatch.setattr(mon.os, "execvp", fake_exec)
    with pytest.raises(RuntimeError):
        mon.main(["--wayland"])
    assert called["cmd"] == "foot"
    assert called["argv"][0] == "foot" and "--tty-self" in called["argv"]


# -- dismiss on input ----------------------------------------------------------


def _drive_real_loop(no_dismiss: bool) -> object:
    """Run the real mon.run_loop in a forked child with a pty as input.

    Returns the run_loop return code, or "STILL-RUNNING" if the child is
    still alive after input (used for the --no-dismiss case). The child
    gets a headless Screen writing to StringIO, with in_fd = pty slave.
    """
    import io
    import unittest.mock as mock

    parent, child = pty.openpty()
    pid = os.fork()
    if pid == 0:  # child
        try:
            os.close(parent)
            import types

            args = types.SimpleNamespace(ascii=True, theme="green", no_dismiss=no_dismiss)
            mon.GRACE_SECONDS = 0.5 if no_dismiss else 2.0
            try:
                tty.setcbreak(child)
            except Exception:  # noqa: BLE001 -- best effort
                pass

            class PtyScreen(mon.Screen):
                def open(self):
                    self.out = io.StringIO()
                    self.in_fd = child
                    self._owns_in_fd = False

                def restore(self):
                    pass

                def close(self):
                    pass

            with mock.patch.object(mon, "Screen", PtyScreen):
                with mock.patch.object(mon, "terminal_size", lambda *a, **k: (80, 24)):
                    rc = mon.run_loop(args, "h", None, "", demo=True, once=False)
            os._exit(rc if isinstance(rc, int) else 0)
        except Exception:  # noqa: BLE001
            os._exit(99)
    # parent
    try:
        os.close(child)
        time.sleep(2.6)  # past grace in both modes
        with contextlib.suppress(OSError):
            os.write(parent, b"x")
        # Dismiss mode should exit promptly; no-dismiss must keep running.
        for _ in range(40):
            done_pid, status = os.waitpid(pid, os.WNOHANG)
            if done_pid == pid:
                return os.waitstatus_to_exitcode(status)
            time.sleep(0.2)
        return "STILL-RUNNING"
    finally:
        with contextlib.suppress(OSError):
            os.close(parent)
        with contextlib.suppress(OSError):
            try:
                os.kill(pid, 9)
                os.waitpid(pid, 0)
            except (ProcessLookupError, ChildProcessError):
                pass


def test_dismiss_on_input_pty():
    rc = _drive_real_loop(no_dismiss=False)
    assert rc == mon.EXIT_DISMISSED


def test_grace_period_respected():
    # Input during grace is swallowed by the real run_loop: send a key
    # immediately (inside grace), confirm the loop is still alive, then
    # send a key after grace and confirm it dismisses.
    import io
    import unittest.mock as mock

    parent, child = pty.openpty()
    pid = os.fork()
    if pid == 0:  # child runs the real loop
        try:
            os.close(parent)
            import types

            args = types.SimpleNamespace(ascii=True, theme="green", no_dismiss=False)
            try:
                tty.setcbreak(child)
            except Exception:  # noqa: BLE001
                pass

            class PtyScreen(mon.Screen):
                def open(self):
                    self.out = io.StringIO()
                    self.in_fd = child
                    self._owns_in_fd = False

                def restore(self):
                    pass

                def close(self):
                    pass

            with mock.patch.object(mon, "Screen", PtyScreen):
                with mock.patch.object(mon, "terminal_size", lambda *a, **k: (80, 24)):
                    rc = mon.run_loop(args, "h", None, "", demo=True, once=False)
            os._exit(rc if isinstance(rc, int) else 0)
        except Exception:  # noqa: BLE001
            os._exit(99)
    else:
        try:
            os.close(child)
            os.write(parent, b"y")  # sent immediately -> inside grace
            time.sleep(1.0)
            done_pid, _ = os.waitpid(pid, os.WNOHANG)
            assert done_pid == 0, "loop dismissed on input inside grace"
            time.sleep(2.0)  # now past grace
            with contextlib.suppress(OSError):
                os.write(parent, b"z")
            _, status = os.waitpid(pid, 0)
            assert os.waitstatus_to_exitcode(status) == mon.EXIT_DISMISSED
        finally:
            with contextlib.suppress(OSError):
                os.close(parent)
            with contextlib.suppress(OSError):
                try:
                    os.kill(pid, 9)
                    os.waitpid(pid, 0)
                except (ProcessLookupError, ChildProcessError):
                    pass


def test_no_dismiss_ignores_input():
    rc = _drive_real_loop(no_dismiss=True)
    assert rc == "STILL-RUNNING"


def test_screen_close_releases_dev_tty_fd(monkeypatch):
    parent, child = pty.openpty()
    try:
        ttyname = os.ttyname(child)
        real_open = os.open

        def route_open(path, flags, *a, **k):
            if path == "/dev/tty":
                # O_NOCTTY: opening /dev/tty never changes the controlling terminal, but opening the pty by name does
                # when pytest is a session leader without one (the verify worker); closing the pty then hangs pytest
                # up (SIGHUP, "stopped from outside (exit -1)").
                return real_open(ttyname, flags | os.O_NOCTTY, *a, **k)
            return real_open(path, flags, *a, **k)

        monkeypatch.setattr(mon.os, "open", route_open)
        import io as _io

        scr = mon.Screen(None)
        scr.open()
        assert scr._owns_in_fd is True
        in_fd = scr.in_fd
        assert in_fd is not None
        scr.close()
        with pytest.raises(OSError):
            os.fstat(in_fd)  # fd really closed
    finally:
        with contextlib.suppress(OSError):
            os.close(parent)
        with contextlib.suppress(OSError):
            os.close(child)


def test_once_unreachable_bus_stays_standby(capsys):
    import types

    args = types.SimpleNamespace(ascii=True, theme="green", no_dismiss=False)
    rc = mon.run_loop(args, "testhost", None, "http://127.0.0.1:1/", demo=False, once=True)
    assert rc == 0
    out, err = capsys.readouterr()
    assert "STANDBY" in out
    assert "bus unreachable" in err


def test_loop_first_poll_failure_stays_up(monkeypatch, capsys):
    # Unreachable bus on the first paint must not traceback: the real
    # run_loop stays up showing STANDBY. Drive via fork + closed-port bus.
    import io
    import unittest.mock as mock

    parent, child = pty.openpty()
    pid = os.fork()
    if pid == 0:  # child runs the real loop against a closed port
        try:
            os.close(parent)
            import types

            args = types.SimpleNamespace(ascii=True, theme="green", no_dismiss=True)
            mon.GRACE_SECONDS = 999.0
            try:
                tty.setcbreak(child)
            except Exception:  # noqa: BLE001
                pass

            class PtyScreen(mon.Screen):
                def open(self):
                    self.out = io.StringIO()
                    self.in_fd = child
                    self._owns_in_fd = False

                def restore(self):
                    pass

                def close(self):
                    pass

            with mock.patch.object(mon, "Screen", PtyScreen):
                with mock.patch.object(mon, "terminal_size", lambda *a, **k: (80, 24)):
                    rc = mon.run_loop(args, "h", None, "http://127.0.0.1:1/", demo=False, once=False)
            os._exit(rc if isinstance(rc, int) else 7)
        except Exception:  # noqa: BLE001 -- a traceback here fails the test
            import traceback as _tb

            _tb.print_exc()
            os._exit(99)
    else:
        try:
            os.close(child)
            time.sleep(3.0)
            done_pid, status = os.waitpid(pid, os.WNOHANG)
            assert done_pid == 0, f"loop exited early: {os.waitstatus_to_exitcode(status) if done_pid else '?'}"
        finally:
            with contextlib.suppress(OSError):
                os.close(parent)
            with contextlib.suppress(OSError):
                try:
                    os.kill(pid, 9)
                    os.waitpid(pid, 0)
                except (ProcessLookupError, ChildProcessError):
                    pass


def test_clean_field_strips_controls():
    evil = "a\x1b[31mX\x1b[0m\nb\tc\x07d\x08e\x0df\x7fg\x80h\x9fi\u202eX\u2066Y\u2069\u200bZ\u200eW\ufeff"
    out = mon.clean_field(evil)
    assert "\x1b" not in out
    assert not any(ord(c) < 0x20 or 0x7F <= ord(c) <= 0x9F for c in out)
    assert not any(
        0x200B <= ord(c) <= 0x200F
        or 0x202A <= ord(c) <= 0x202E
        or 0x2066 <= ord(c) <= 0x2069
        or ord(c) == 0xFEFF
        for c in out
    )
    assert "a" in out and "X" in out and "Z" in out


def test_compose_sanitises_job_fields():
    st = _state()
    st.my_job = {
        "id": "aaaaaaaa\x1b[2Jevil-extra-long-id-b",
        "project": "proj\x1b[31mRED",
        "kind": "zeroclaw\nINJECT",
        "status": "claimed",
        "claimed_model": "m\x07\x08odel",
        "retry_count": 0,
        "max_retries": 1,
    }
    st.job_start = 1793315000.0
    st.add_event("\x1b[1mEVENT\x1b[0m text\u202e", "job\x1b[2K8")
    grid = mon.compose_page(st, 80, 24, 0, 1793315000.0, "green", False)
    assert len(grid) == 24 and all(len(r) == 80 for r in grid)
    body = "\n".join(grid)
    assert "\x1b" not in body  # compose_page emits plain cells, no ANSI
    assert "\u202e" not in body
    assert "RED" in body and "EVENT" in body


def test_once_output_has_only_own_escapes():
    st = _state()
    st.my_job = {
        "id": "aaaaaaaa\x1b[2Jevil",
        "project": "p\x1b[31m",
        "kind": "k\x07",
        "status": "claimed",
        "claimed_model": "m\x08",
        "retry_count": 0,
        "max_retries": 1,
    }
    st.job_start = 1793315000.0
    grid = mon.compose_page(st, 80, 24, 0, 1793315000.0, "green", False)
    text = "\n".join(mon.style_page(grid, "green", False)) + "\n"
    assert "\x1b[2J" not in text and "\x1b[1H" not in text
    for m in re.finditer("\x1b", text):
        tail = text[m.start() : m.start() + 12]
        assert re.match(r"\x1b\[[0-9;]*m", tail), tail


def test_demo_and_once_no_bus(tmp_path):
    r = subprocess.run(
        [
            sys.executable,
            str(ROOT / "deploy" / "ncz_hive_monitor.py"),
            "--once",
            "--demo",
            "--theme",
            "amber",
            "--ascii",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        env={**os.environ, "LANG": "C", "TERM": "xterm"},
    )
    assert r.returncode == 0
    assert "NCZ-OS HIVE JOB MONITOR" in r.stdout
    assert "┌" not in r.stdout  # ascii mode
    r2 = subprocess.run(
        [sys.executable, str(ROOT / "deploy" / "ncz_hive_monitor.py"), "--once", "--theme", "mono"],
        capture_output=True,
        text=True,
        timeout=30,
        env={**os.environ, "NCZ_HIVE_BUS": "", "LANG": "en_US.UTF-8", "TERM": "xterm-256color"},
    )
    assert r2.returncode == 0
    assert "STANDBY  NO JOB" in r2.stdout




def test_screen_dev_tty_test_survives_a_session_leader_pytest():
    # The verify worker runs pytest as a session leader with no controlling
    # terminal; a test that opens a pty without O_NOCTTY and closes it gets
    # pytest hung up (exit -1). Run the pty-opening test that way.
    node = f"{Path(__file__).resolve()}::test_screen_close_releases_dev_tty_fd"
    run = subprocess.run(
        [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q", node],
        cwd=Path(__file__).resolve().parents[1],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=120,
        start_new_session=True,
        check=False,
    )
    assert run.returncode == 0, (run.returncode, run.stdout[-2000:], run.stderr[-2000:])
