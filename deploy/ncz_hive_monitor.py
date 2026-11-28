#!/usr/bin/env python3
"""NCZ-OS Hive job monitor: a 1970s data-processing ANSI screen.

One program per host. It runs full screen on a Linux text console
(server, ``--tty``) and inside a full-screen terminal window on a Wayland
desktop (``--wayland`` execs ``foot`` running this same program).

Structure: importable library core (pure Python, no I/O) plus a thin CLI.
The core (state model, page composition into a cell grid, grid diff to ANSI
bytes) is fully unit-tested; the two front-ends share it with nothing
duplicated.

Usage:
  ncz_hive_monitor.py [--tty [PATH]] [--wayland] [--bus URL] [--demo]
      [--once] [--theme green|amber|mono] [--ascii] [--no-dismiss]
      [--font-size N]

Exit codes: 0 normal, 10 dismissed by input (key/mouse), 2 usage error.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import select
import shutil
import signal
import socket as _socket
import subprocess
import sys
import termios
import time
import tty
import urllib.parse
import urllib.request

VERSION = "1.0.0"

# ---------------------------------------------------------------------------
# Core: pure, no I/O.
# ---------------------------------------------------------------------------

THEMES = ("green", "amber", "mono")

# 16-colour palette only. (fg, bright) SGR colour numbers.
_THEME_FG = {"green": 32, "amber": 33, "mono": 37}
_THEME_DIM_FG = {"green": 32, "amber": 33, "mono": 37}

LAMP_ON = "@"
LAMP_OFF = "o"

# Tape-reel rotation frames (4). ASCII fallback uses plain strokes.
REEL_FRAMES_UNICODE = ("-", "/", "|", "\\")
REEL_FRAMES_ASCII = ("-", "/", "|", "\\")
# Unicode reel faces for flavour; ASCII mode never uses them.
REEL_FACE_UNICODE = ("◐", "◓", "◑", "◒")


def detect_ascii(lang: str | None = None, term: str | None = None) -> bool:
    """True when box drawing must fall back to ASCII ``+-|``.

    Falls back when LANG is not UTF-8 or TERM is the linux console
    (no unicode font assumed). Pure function of its inputs so tests can
    drive it without touching the environment.
    """
    if lang is None:
        lang = os.environ.get("LANG", "")
    if term is None:
        term = os.environ.get("TERM", "")
    norm = (lang or "").lower().replace("-", "")
    if "utf8" not in norm and "utf-8" not in (lang or "").lower():
        return True
    return (term or "") == "linux"


def box_chars(ascii_mode: bool) -> dict[str, str]:
    if ascii_mode:
        return {"tl": "+", "tr": "+", "bl": "+", "br": "+", "h": "-", "v": "|", "lt": "+", "rt": "+"}
    return {"tl": "┌", "tr": "┐", "bl": "└", "br": "┘", "h": "─", "v": "│", "lt": "├", "rt": "┤"}


def format_elapsed(seconds: float) -> str:
    seconds = max(0, int(seconds))
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def format_counter(n: int) -> str:
    try:
        v = int(n)
    except (TypeError, ValueError):
        v = 0
    return f"{max(0, min(v, 9999)):04d}"


def lamp_states(tick: int, running: bool) -> list[bool]:
    """8 lamps. Dark when idle; a slow fixed pattern while a job runs.

    Deterministic in ``tick``: two adjacent lamps lit, marching around.
    """
    if not running:
        return [False] * 8
    t = int(tick) % 8
    return [i in (t, (t + 1) % 8) for i in range(8)]


def render_lamps(tick: int, running: bool) -> str:
    return " ".join(LAMP_ON if on else LAMP_OFF for on in lamp_states(tick, running))


def reel_frame(tick: int, running: bool, ascii_mode: bool = False) -> str:
    """One reel face for ``tick``. Still (frame 0) when idle."""
    frames = REEL_FRAMES_ASCII if ascii_mode else REEL_FACE_UNICODE
    if not running:
        return frames[0]
    return frames[int(tick) % len(frames)]


def host_matches_claim(host: str, claimed_by: str | None) -> bool:
    """Whether a job's ``claimed_by`` URN names THIS host.

    The bus answers ``claimed_by`` as e.g. ``urn:agent:zeroclaw:HOST:SLOT``;
    the host is matched case-insensitively against the URN segments and the
    whole string (covers ``agent_urn``-shaped values too).
    """
    if not host or not claimed_by:
        return False
    h = host.strip().lower().split(".")[0]
    if not h:
        return False
    text = str(claimed_by).strip().lower()
    if not text:
        return False
    if text == h:
        return True
    parts = re.split(r"[^a-z0-9-]+", text)
    if h in parts:
        return True
    return f":{h}:" in f":{text}:" or text.endswith(f":{h}") or f":{h}" in text


def derive_phase(job: dict) -> str:
    """Phase label CLAIMED / AUTHOR / REVIEW / FIX / DONE from result fields."""
    job = job or {}
    status = str(job.get("status") or "").lower()
    if status in ("done", "completed", "succeeded", "success"):
        return "DONE"
    result = job.get("result")
    if not isinstance(result, dict):
        return "CLAIMED"
    loop = result.get("loop_result")
    if isinstance(loop, dict):
        teardown = loop.get("teardown") if isinstance(loop.get("teardown"), dict) else {}
        reason = str(teardown.get("reason") or loop.get("reason") or "").lower()
        if "review" in reason or loop.get("verdicts") or result.get("reviewer"):
            return "REVIEW"
        if "fix" in reason or "retry" in reason or "author" in reason:
            if "fail" in reason or "request_changes" in reason:
                return "FIX"
            return "AUTHOR"
    if result.get("reviewer") or result.get("review_evidence") or result.get("reviewers"):
        return "REVIEW"
    if result.get("author") or result.get("models"):
        return "AUTHOR"
    return "CLAIMED"


def derive_iteration(job: dict) -> tuple[int, int]:
    job = job or {}
    cur = job.get("retry_count", 0)
    mx = job.get("max_retries", 0)
    try:
        cur_i = int(cur or 0)
    except (TypeError, ValueError):
        cur_i = 0
    try:
        mx_i = int(mx or 0)
    except (TypeError, ValueError):
        mx_i = 0
    # Displayed as 1-based attempt n/max-attempts.
    return (max(0, cur_i) + 1, max(0, mx_i) + 1)


def parse_job_list(payload: object, host: str) -> dict:
    """Parse a recorded/listed ``{"jobs": [...]}`` response (pure).

    Returns ``{"jobs": [...], "mine": [...], "counts": {...}}`` where counts
    holds queued/claimed/needs-review/failed totals over the whole listing.
    Never raises on stale/empty/malformed input: garbage in -> empty out.
    """
    jobs: list[dict] = []
    if isinstance(payload, dict):
        raw = payload.get("jobs")
        if isinstance(raw, list):
            jobs = [j for j in raw if isinstance(j, dict)]
    counts = {"queued": 0, "claimed": 0, "needs-review": 0, "failed": 0}
    for job in jobs:
        st = str(job.get("status") or "").lower().replace("_", "-")
        if st in ("queued", "offered"):
            counts["queued"] += 1
        elif st in ("claimed", "running"):
            counts["claimed"] += 1
        elif st == "needs-review":
            counts["needs-review"] += 1
        elif st in ("failed", "failed-completion"):
            counts["failed"] += 1
    mine = [j for j in jobs if host_matches_claim(host, j.get("claimed_by"))]
    return {"jobs": jobs, "mine": mine, "counts": counts}


class MonitorState:
    """Small state model: recent events ring + last poll outcome."""

    def __init__(self, host: str, max_events: int = 200):
        self.host = host
        self.max_events = max_events
        self.events: list[tuple[float, str, str]] = []  # (ts, job8, text)
        self.counts = {"queued": 0, "claimed": 0, "needs-review": 0, "failed": 0}
        self.my_job: dict | None = None
        self.job_start: float | None = None
        self.last_error: str = ""

    def add_event(self, text: str, job_id: str = "", now: float | None = None) -> None:
        ts = time.time() if now is None else now
        self.events.append((ts, str(job_id or "")[:8], str(text)))
        del self.events[: max(0, len(self.events) - self.max_events)]

    def update_from_listing(self, parsed: dict, now: float | None = None) -> None:
        """Fold a parsed listing into state; emit claim/phase/finish events."""
        ts = time.time() if now is None else now
        self.counts = dict(parsed.get("counts", self.counts))
        mine = parsed.get("mine") or []
        new_job = mine[0] if mine else None
        old_id = str((self.my_job or {}).get("id") or "")
        new_id = str((new_job or {}).get("id") or "")
        if new_id != old_id:
            if old_id:
                self.add_event(f"job {old_id[:8]} finished/left host", old_id, now=ts)
                self.job_start = None
            if new_id:
                self.add_event(f"job {new_id[:8]} claimed", new_id, now=ts)
                self.job_start = ts
            self.my_job = dict(new_job) if new_job else None
        elif new_job is not None:
            old_phase = derive_phase(self.my_job or {})
            new_phase = derive_phase(new_job)
            if new_phase != old_phase:
                self.add_event(f"job {new_id[:8]} phase {old_phase}->{new_phase}", new_id, now=ts)
            self.my_job = dict(new_job)


# Display-field hygiene: every externally supplied string (bus job
# fields, event text, process-list text) passes through here before it
# enters the cell grid, so control characters can never move the cursor
# or change attributes. Truncation happens AFTER this runs.
_CLEAN_RE = re.compile("[\x00-\x1f\x7f-\x9f\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]")


def clean_field(value: object) -> str:
    """Return printable text only: strip C0/C1 controls (ESC, CR, LF, TAB,
    BEL, DEL), bidi/format controls and zero-width marks."""
    return _CLEAN_RE.sub("", str(value))


def _pad(text: str, width: int) -> str:
    if len(text) > width:
        return text[:width]
    return text + " " * (width - len(text))


def compose_page(
    state: MonitorState, width: int, height: int, tick: int, now: float, theme: str = "green", ascii_mode: bool = False
) -> list[str]:
    """Compose the full page as a cell grid: exactly ``height`` rows of
    exactly ``width`` cells (no ANSI codes; styling is applied later)."""
    box = box_chars(ascii_mode)
    if width < 80 or height < 24:
        msg = "TERMINAL TOO SMALL - NEED 80x24"
        row = _pad(msg[:width], width)
        grid = [row] + [_pad("", width) for _ in range(height - 1)]
        return grid[:height]

    running = state.my_job is not None
    wide = width >= 132  # double-width spacing for readability
    gap = "  " if wide else " "
    inner = width - 2

    def frame(title: str, body: list[str]) -> list[str]:
        top = box["tl"] + box["h"] * inner + box["tr"]
        bot = box["bl"] + box["h"] * inner + box["br"]
        titled = box["tl"] + box["h"] * 2 + f" {title} " + box["h"] * max(0, inner - len(title) - 5) + box["tr"]
        out = [titled]
        for line in body:
            out.append(box["v"] + _pad(line, inner) + box["v"])
        out.append(bot)
        void = top  # keep helper shape obvious; unused
        _ = void
        return out

    date_s = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now))
    header = f"NCZ-OS HIVE JOB MONITOR{gap}HOST {clean_field(state.host.upper())}{gap}{date_s}"
    header = _pad(header, width)

    if running:
        job = state.my_job or {}
        jid = clean_field(job.get("id") or "?")[:8]
        project = clean_field(job.get("project") or job.get("repo") or "-")
        kind = clean_field(job.get("kind") or "-")
        model = clean_field(
            job.get("claimed_model") or (job.get("result") or {}).get("models", "")
            if isinstance(job.get("result"), dict)
            else job.get("claimed_model") or "-"
        )
        if isinstance(model, dict):
            model = clean_field(model.get("author") or "-")
        phase = derive_phase(job)
        it, mx = derive_iteration(job)
        if state.job_start:
            elapsed = format_elapsed(now - state.job_start)
        else:
            started = job.get("started_at")
            try:
                elapsed = format_elapsed(now - float(started)) if started else "--:--:--"
            except (TypeError, ValueError):
                elapsed = "--:--:--"
        job_lines = [
            f"JOB {jid}{gap}PROJECT {project}"[:inner],
            f"KIND {kind}{gap}MODEL {model}"[:inner],
            f"PHASE {phase}{gap}ITER {it}/{mx}{gap}ELAPSED {elapsed}"[:inner],
        ]
    else:
        job_lines = ["STANDBY  NO JOB", "AWAITING CLAIM FROM BUS", "HOST IDLE"]
    job_panel = frame("JOB", [_pad(ln, inner) for ln in job_lines])

    c = state.counts
    tote = (
        f"QUEUED {format_counter(c.get('queued', 0))}{gap}"
        f"CLAIMED {format_counter(c.get('claimed', 0))}{gap}"
        f"NEEDS-REVIEW {format_counter(c.get('needs-review', 0))}{gap}"
        f"FAILED {format_counter(c.get('failed', 0))}"
    )
    tote = _pad(tote, width)

    lamps = _pad("LAMPS " + render_lamps(tick, running), width)
    r = reel_frame(tick, running, ascii_mode)
    reels = _pad(f"REEL [{r}] [{r}]  TAPE READY", width)

    # Log area: last N events that fit.
    used = 1 + len(job_panel) + 3 + 1  # header + job + tote + lamps + reels
    log_rows = max(1, height - used - 1)
    log_title = box["lt"] + box["h"] * 2 + " LOG " + box["h"] * max(0, inner - 7) + box["rt"]
    log_bot = box["bl"] + box["h"] * inner + box["br"]
    events = state.events[-log_rows:]
    log_body: list[str] = []
    for ts, j8, text in events:
        t = time.strftime("%H:%M:%S", time.localtime(ts))
        line = f"{t} {clean_field(j8)} {clean_field(text)}" if j8 else f"{t} {clean_field(text)}"
        log_body.append(box["v"] + _pad(line, inner) + box["v"])
    while len(log_body) < log_rows:
        log_body.append(box["v"] + _pad("", inner) + box["v"])
    # Truncation safety: every emitted row is exactly `width` cells.
    log_panel = [_pad(log_title, width)] + [_pad(ln, width) for ln in log_body[:log_rows]] + [_pad(log_bot, width)]

    grid = [header] + [_pad(ln, width) for ln in job_panel] + [tote, lamps, reels] + log_panel
    if len(grid) > height:
        grid = grid[:height]
    while len(grid) < height:
        grid.append(_pad("", width))
    # Enforce exact cell width on every row.
    return [_pad(ln, width)[:width] for ln in grid[:height]]


# Green-bar: alternate dim/normal rows in the LOG area when styled.
def style_page(grid: list[str], theme: str = "green", ascii_mode: bool = False) -> list[str]:
    """Apply the plain-ANSI theme (SGR 0/1/2/7, 16-colour palette only)."""
    fg = _THEME_FG.get(theme, 32)
    out: list[str] = []
    in_log = False
    log_row = 0
    for line in grid:
        if " LOG " in line:
            in_log = True
            out.append(f"\x1b[1;{fg}m{line}\x1b[0m")
            continue
        if in_log and line and line[0] in ("│", "|", "└", "+"):
            if line[0] in ("└", "+") and set(line.strip()) <= set("─└┘+- "):
                in_log = False
                out.append(f"\x1b[1;{fg}m{line}\x1b[0m")
                continue
            # Alternate dim/normal intensity for the green-bar effect.
            if theme == "mono":
                code = "0;37" if log_row % 2 else "1;37"
            elif log_row % 2:
                code = f"2;{fg}"
            else:
                code = f"0;{fg}"
            out.append(f"\x1b[{code}m{line}\x1b[0m")
            log_row += 1
            continue
        if line.startswith("NCZ-OS"):
            out.append(f"\x1b[1;{7 if theme == 'mono' else fg}m{line}\x1b[0m")
        elif line.startswith("LAMPS") or line.startswith("REEL"):
            out.append(f"\x1b[1;{fg}m{line}\x1b[0m" if theme != "mono" else f"\x1b[1;37m{line}\x1b[0m")
        elif "QUEUED" in line and "CLAIMED" in line:
            out.append(f"\x1b[1;{fg}m{line}\x1b[0m" if theme != "mono" else line)
        else:
            out.append(f"\x1b[0;{fg}m{line}\x1b[0m" if theme != "mono" else line)
    return out


def diff_lines(old: list[str], new: list[str]) -> list[tuple[int, str]]:
    """Row indices (0-based) whose content changed. New rows count as changed."""
    changed: list[tuple[int, str]] = []
    for i, line in enumerate(new):
        if i >= len(old) or old[i] != line:
            changed.append((i, line))
    return changed


def diff_to_ansi(old: list[str], new_styled: list[str], changed: list[tuple[int, str]]) -> bytes:
    """Cursor-addressed ANSI bytes writing only changed rows (1-based)."""
    parts: list[str] = []
    for row, _ in changed:
        parts.append(f"\x1b[{row + 1};1H{new_styled[row]}")
    return "".join(parts).encode("utf-8", "replace")


# ---------------------------------------------------------------------------
# Data layer (same process): bus poll + process-list fallback. Thin I/O over
# the pure core above; kept stdlib-only (urllib).
# ---------------------------------------------------------------------------

POLL_PATH = "/v1/jobs?status=claimed|queued|needs-review|failed&limit=500"
POLL_INTERVAL = 5.0
POLL_BACKOFF = 30.0


def bus_url_from(args_bus: str | None = None) -> str:
    if args_bus:
        return args_bus.strip()
    env = os.environ.get("NCZ_HIVE_BUS", "").strip()
    if env:
        return env
    try:
        with open("/etc/hive-worker-env", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, val = line.partition("=")
                if key.strip() == "HIVE_BUS":
                    val = val.strip().strip("\"'")
                    if val:
                        return val
    except OSError:
        pass
    return ""


def fetch_job_list(bus_url: str, timeout: float = 5.0) -> dict:
    """One GET of the read-only job list. No auth header. Raises on error."""
    # The bus accepts repeated status params; the pipe form is normalised here.
    base = bus_url.rstrip("/")
    statuses = ["claimed", "queued", "needs-review", "failed"]
    query = "&".join(f"status={urllib.parse.quote(s)}" for s in statuses) + "&limit=500"
    url = f"{base}/v1/jobs?{query}"
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        raw = resp.read(4 * 1024 * 1024)
    data = json.loads(raw.decode("utf-8", "replace"))
    if not isinstance(data, dict):
        raise ValueError("malformed job list response")
    return data


def process_list_busy(marker: str = "hive_worker.py") -> bool:
    """Local fallback: a hive_worker.py child process means busy."""
    try:
        procs = subprocess.run(
            ["ps", "-eo", "args"],
            capture_output=True,
            text=True,
            timeout=5,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    if procs.returncode != 0:
        return False
    me = str(os.getpid())
    return any(marker in line and me not in line for line in (procs.stdout or "").splitlines())


def demo_state(host: str, now: float) -> MonitorState:
    st = MonitorState(host)
    st.counts = {"queued": 3, "claimed": 1, "needs-review": 2, "failed": 1}
    st.my_job = {
        "id": "dem0job1-sample-0001",
        "project": "demo",
        "kind": "zeroclaw",
        "status": "claimed",
        "claimed_by": f"urn:agent:zeroclaw:{host}:1",
        "claimed_model": "demo-model",
        "retry_count": 1,
        "max_retries": 3,
        "started_at": now - 3723,
    }
    st.job_start = now - 3723
    st.add_event("job dem0job1 claimed", "dem0job1", now=now - 300)
    st.add_event("job dem0job1 phase CLAIMED->AUTHOR", "dem0job1", now=now - 120)
    return st


# ---------------------------------------------------------------------------
# Terminal front-ends. Same core, nothing duplicated.
# ---------------------------------------------------------------------------

ALT_ENTER = "\x1b[?1049h"
ALT_LEAVE = "\x1b[?1049l"
HIDE_CURSOR = "\x1b[?25l"
SHOW_CURSOR = "\x1b[?25h"
MOUSE_ON = "\x1b[?1003h\x1b[?1006h"
MOUSE_OFF = "\x1b[?1003l\x1b[?1006l"
SGR_RESET = "\x1b[0m"

EXIT_DISMISSED = 10
GRACE_SECONDS = 2.0


def build_foot_argv(self_path: str, font_size: int) -> list[str]:
    """Exact foot argv: cheap (no blinking cursor, no scrollback) + theme."""
    return [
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
        f"font.size={int(font_size)}",
        "-o",
        "colors.background=000000",
        "-o",
        "colors.foreground=33ff33",
        "-e",
        self_path,
        "--tty-self",
    ]


def wayland_available() -> tuple[bool, str]:
    """(ok, reason). Checks WAYLAND_DISPLAY / socket + foot presence."""
    disp = os.environ.get("WAYLAND_DISPLAY", "").strip()
    xdg = os.environ.get("XDG_RUNTIME_DIR", "").strip()
    has_socket = False
    if disp:
        # WAYLAND_DISPLAY set counts as a Wayland session signal even when
        # the socket path is not visible (abstract or forwarded display).
        has_socket = True
    elif xdg:
        try:
            names = os.listdir(xdg)
        except OSError:
            names = []
        has_socket = any(n.startswith("wayland-") for n in names)
    if not (disp or has_socket):
        return False, "no WAYLAND_DISPLAY and no wayland socket under XDG_RUNTIME_DIR"
    if shutil.which("foot") is None:
        return False, "terminal 'foot' not found"
    return True, ""


class Screen:
    """Owns terminal setup/restore. Writes to a tty path or stdout."""

    def __init__(self, tty_path: str | None = None, enable_mouse: bool = True):
        self.tty_path = tty_path
        self.enable_mouse = enable_mouse
        self.out = None
        self.in_fd = None
        self._owns_in_fd = False
        self._old_termios = None

    def open(self) -> None:
        if self.tty_path:
            self.out = open(  # noqa: SIM115 -- long-lived handle, closed in close()
                self.tty_path, "w", encoding="utf-8", errors="replace"
            )
            # Read input from the tty itself when we own it.
            try:
                self.in_fd = os.open(self.tty_path, os.O_RDONLY | os.O_NONBLOCK)
                self._owns_in_fd = True
            except OSError:
                self.in_fd = None
                self._owns_in_fd = False
        else:
            self.out = sys.stdout
            try:
                self.in_fd = os.open("/dev/tty", os.O_RDONLY | os.O_NONBLOCK)
                self._owns_in_fd = True
            except OSError:
                self.in_fd = sys.stdin.fileno()
                self._owns_in_fd = False
        self.write(ALT_ENTER + HIDE_CURSOR + (MOUSE_ON if self.enable_mouse else ""))
        try:
            if self.in_fd is not None:
                self._old_termios = termios.tcgetattr(self.in_fd)
                tty.setcbreak(self.in_fd)
        except (termios.error, OSError):
            self._old_termios = None

    def write(self, text: str) -> None:
        if self.out is None:
            return
        try:
            if isinstance(text, bytes):
                buf = getattr(self.out, "buffer", None)
                if buf is not None:
                    buf.write(text)
                    buf.flush()
                else:
                    self.out.write(text.decode("utf-8", "replace"))
                    self.out.flush()
                return
            self.out.write(text)
            self.out.flush()
        except (OSError, ValueError, TypeError):
            pass

    def restore(self) -> None:
        try:
            if self._old_termios is not None and self.in_fd is not None:
                termios.tcsetattr(self.in_fd, termios.TCSADRAIN, self._old_termios)
        except (termios.error, OSError):
            pass
        self._old_termios = None
        self.write((MOUSE_OFF if self.enable_mouse else "") + SHOW_CURSOR + SGR_RESET + ALT_LEAVE)

    def close(self) -> None:
        try:
            self.restore()
        finally:
            try:
                if self.tty_path and self.out not in (None, sys.stdout):
                    self.out.close()
            except (OSError, ValueError):
                pass
            finally:
                self.out = None
            if self.in_fd is not None and self._owns_in_fd:
                fd = self.in_fd
                self.in_fd = None
                self._owns_in_fd = False
                with contextlib.suppress(OSError):
                    os.close(fd)
            else:
                self.in_fd = None
                self._owns_in_fd = False


def terminal_size(fallback: tuple[int, int] = (80, 24)) -> tuple[int, int]:
    try:
        sz = os.get_terminal_size()
        return (sz.columns or fallback[0], sz.lines or fallback[1])
    except OSError:
        return fallback


def _install_resize_flag(stop):
    def _handler(signum, frame):
        stop["resize"] = True

    with contextlib.suppress(OSError, ValueError):
        signal.signal(signal.SIGWINCH, _handler)


def run_loop(args, host: str, out_tty: str | None, bus_url: str, demo: bool = False, once: bool = False) -> int:
    ascii_mode = bool(args.ascii) or detect_ascii()
    theme = args.theme
    screen = None
    if once:
        now = time.time()
        st = demo_state(host, now) if demo else MonitorState(host)
        if not demo and bus_url:
            try:
                _poll_once(st, host, bus_url, now)
            except Exception as exc:  # noqa: BLE001 -- unreachable bus shows STANDBY
                st.last_error = clean_field(exc)[:120]
                print(f"ncz-hive-monitor: bus unreachable ({exc}); showing STANDBY", file=sys.stderr)
        w, h = terminal_size()
        grid = compose_page(st, w, h, 0, now, theme, ascii_mode)
        sys.stdout.write("\n".join(style_page(grid, theme, ascii_mode)) + "\n")
        return 0

    enable_mouse = not args.no_dismiss
    screen = Screen(out_tty, enable_mouse=enable_mouse)
    stop = {"resize": False}
    _install_resize_flag(stop)
    dying: list[bool] = [False]

    def _die(signum, frame):
        dying[0] = True

    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(OSError, ValueError):
            signal.signal(sig, _die)

    start = time.time()
    try:
        screen.open()
    except OSError as exc:
        print(f"ncz-hive-monitor: cannot open tty: {exc}", file=sys.stderr)
        return 2
    try:
        st = demo_state(host, time.time()) if demo else MonitorState(host)
        last_poll = 0.0
        poll_error_until = 0.0
        tick = 0
        old_grid: list[str] = []
        w, h = terminal_size()
        # Initial full paint.
        now = time.time()
        if not demo and bus_url:
            try:
                _poll_once(st, host, bus_url, now)
                last_poll = now
            except Exception as exc:  # noqa: BLE001 -- back off, stay up
                last_poll = now
                poll_error_until = now + POLL_BACKOFF
                st.last_error = clean_field(exc)[:120]
        elif not demo and not bus_url and process_list_busy():
            st.my_job = {
                "id": "LOCALJOB",
                "project": "local",
                "kind": "hive_worker.py",
                "status": "claimed",
                "retry_count": 0,
                "max_retries": 1,
            }
            st.job_start = now
        grid = compose_page(st, w, h, tick, now, theme, ascii_mode)
        styled = style_page(grid, theme, ascii_mode)
        screen.write("\x1b[2J\x1b[H" + "\n".join(styled))
        old_grid = grid
        next_tick = start + 1.0
        in_fd = screen.in_fd
        no_dismiss = bool(getattr(args, "no_dismiss", False))
        while not dying[0]:
            delay = max(0.0, next_tick - time.time())
            rlist = [in_fd] if in_fd is not None else []
            try:
                ready, _, _ = select.select(rlist, [], [], min(delay, 0.2))
            except (OSError, ValueError):
                ready = []
            if ready:
                if no_dismiss:
                    with contextlib.suppress(OSError):
                        os.read(in_fd, 4096)
                elif time.time() - start >= GRACE_SECONDS:
                    screen.restore()
                    return EXIT_DISMISSED
                else:
                    with contextlib.suppress(OSError):
                        os.read(in_fd, 4096)
            if stop.get("resize"):
                stop["resize"] = False
                w, h = terminal_size()
                screen.write("\x1b[2J\x1b[H")
                old_grid = []
            now = time.time()
            if now >= next_tick:
                tick += 1
                next_tick = start + (tick + 1) * 1.0
                if not demo:
                    interval = POLL_BACKOFF if now < poll_error_until else POLL_INTERVAL
                    if bus_url and now - last_poll >= interval:
                        try:
                            _poll_once(st, host, bus_url, now)
                            last_poll = now
                        except Exception as exc:  # noqa: BLE001 -- back off, stay up
                            last_poll = now
                            poll_error_until = now + POLL_BACKOFF
                            st.last_error = clean_field(exc)[:120]
                    elif not bus_url and process_list_busy():
                        if st.my_job is None:
                            st.my_job = {
                                "id": "LOCALJOB",
                                "project": "local",
                                "kind": "hive_worker.py",
                                "status": "claimed",
                                "retry_count": 0,
                                "max_retries": 1,
                            }
                            st.job_start = now
                            st.add_event("local hive_worker.py busy", "LOCALJOB", now=now)
                    elif not bus_url and st.my_job is not None and st.my_job.get("id") == "LOCALJOB":
                        st.my_job = None
                        st.add_event("local worker idle", "", now=now)
                w2, h2 = terminal_size()
                if (w2, h2) != (w, h):
                    w, h = w2, h2
                    screen.write("\x1b[2J\x1b[H")
                    old_grid = []
                grid = compose_page(st, w, h, tick, now, theme, ascii_mode)
                styled = style_page(grid, theme, ascii_mode)
                changed = diff_lines(old_grid, grid)
                if changed:
                    screen.write(diff_to_ansi(old_grid, styled, changed))
                old_grid = grid
            # Sleep to the next tick; never spin.
            remaining = next_tick - time.time()
            if remaining > 0:
                time.sleep(min(remaining, 0.2))
        return 0
    finally:
        screen.restore()
        with contextlib.suppress(Exception):  # noqa: BLE001 -- restore must not raise
            screen.close()


def _poll_once(st: MonitorState, host: str, bus_url: str, now: float) -> None:
    data = fetch_job_list(bus_url)
    parsed = parse_job_list(data, host)
    st.update_from_listing(parsed, now=now)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="NCZ-OS Hive job monitor")
    ap.add_argument(
        "--tty", nargs="?", const="__current__", default=None, help="full-screen on a text console / given tty"
    )
    ap.add_argument("--tty-self", action="store_true", help=argparse.SUPPRESS)  # foot re-exec target
    ap.add_argument("--wayland", action="store_true", help="run full-screen in foot on a Wayland desktop")
    ap.add_argument("--bus", default=None, help="bus base URL")
    ap.add_argument("--demo", action="store_true", help="built-in sample data")
    ap.add_argument("--once", action="store_true", help="render one page, exit")
    ap.add_argument("--theme", choices=list(THEMES), default="green")
    ap.add_argument("--ascii", action="store_true", help="ASCII box fallback")
    ap.add_argument("--no-dismiss", action="store_true", help="disable dismiss-on-input")
    ap.add_argument("--font-size", type=int, default=14)
    args = ap.parse_args(argv)

    host = _socket.gethostname().split(".")[0]
    bus_url = bus_url_from(args.bus)

    if args.wayland and not args.tty_self:
        ok, reason = wayland_available()
        if ok:
            argv_exec = build_foot_argv(os.path.abspath(__file__), args.font_size)
            os.execvp("foot", argv_exec)
            return 0  # pragma: no cover - exec replaces the process
        print(f"ncz-hive-monitor: {reason}; falling back to --tty on this terminal", file=sys.stderr)
        return run_loop(args, host, None, bus_url, demo=args.demo, once=args.once)

    out_tty: str | None = None
    if args.tty_self or args.tty == "__current__":
        out_tty = None
    elif args.tty:
        out_tty = args.tty
    elif args.no_dismiss and sys.stdout.isatty():
        out_tty = None
    return run_loop(args, host, out_tty, bus_url, demo=args.demo, once=args.once)


if __name__ == "__main__":
    raise SystemExit(main())
