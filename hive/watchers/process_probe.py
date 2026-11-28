#!/usr/bin/env python3
"""Process-group telemetry; never reads environments, prompts or file contents."""

import contextlib
import json
import os
import re
import shutil
import subprocess


def sanitize(text):
    text = re.sub(r'(?i)\b[\w-]*(?:key|token|secret|password)[\w-]*\s*=\s*(?:"[^"]*"|\S+)', "***", str(text))
    text = re.sub(r"(?i)\bBearer\s+\S+|\bsk-[\w-]+", "***", text)
    text = re.sub(r"(?<![\w])[A-Za-z0-9_+/=-]{32,}(?![\w])", "***", text)
    return text[:120]


def parse_etime(text):
    days, sep, rest = text.partition("-")
    if not sep:
        rest, days = days, "0"
    result = 0
    for part in rest.split(":"):
        result = result * 60 + int(part)
    return int(days) * 86400 + result


def tmux_sessions(text):
    return [sanitize(line.split(":", 1)[0]) for line in text.splitlines() if ":" in line]


def parse_processes(text, config, tmux="", cwd_lookup=None):
    rows = []
    for line in text.splitlines():
        f = line.split(None, 6)
        if len(f) < 7:
            continue
        try:
            rows.append(
                dict(pid=int(f[0]), ppid=int(f[1]), etime=parse_etime(f[2]), cpu=float(f[3]), rss=int(f[4]), argv=f[6])
            )
        except ValueError:
            continue
    sessions = tmux_sessions(tmux)
    groups = []
    for cfg in config.get("groups", []) if isinstance(config, dict) else config:
        patterns = [re.compile(p) for p in cfg.get("match", [])]
        matched = [r for r in rows if any(p.search(r["argv"]) for p in patterns)]
        group = dict(
            name=sanitize(cfg["name"]),
            label=sanitize(cfg.get("label", cfg["name"])),
            kind=cfg.get("kind", "tool"),
            expected=bool(cfg.get("expected")),
            running=bool(matched),
            count=len(matched),
            pids=[r["pid"] for r in matched[:10]],
            oldest_etime_s=max((r["etime"] for r in matched), default=0),
            cpu_pct=round(sum(r["cpu"] for r in matched), 2),
            rss_mb=round(sum(r["rss"] for r in matched) / 1024, 2),
        )
        # argv is used for matching only: emitting no argv also avoids exposing
        # prompts passed on a command line. Sanitization is applied to labels too.
        if cfg.get("tmux_session"):
            group["tmux_sessions"] = [s for s in sessions if s == cfg["tmux_session"]]
        if cfg["name"] == "claude" and cfg.get("kind") == "agent":
            names = set()
            for row in matched[:10]:
                if cwd_lookup:
                    cwd = cwd_lookup(row["pid"])
                    if cwd:
                        names.add(sanitize(os.path.basename(cwd.rstrip("/"))))
            group["cwd_basenames"] = sorted(names)[:10]
        groups.append(group)
    return dict(ok=True, groups=groups)


def run(args):
    r = subprocess.run(args, capture_output=True, text=True, timeout=2)
    if r.returncode:
        raise OSError(args[0] + " unavailable")
    return r.stdout


def collect():
    try:
        with open(os.environ["HIVE_PROBE_PROCESSES"]) as f:
            config = json.load(f)
        text = run(["ps", "-axo", "pid,ppid,etime,pcpu,rss,comm,args"])
        tmux = ""
        if shutil.which("tmux"):
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                tmux = run(["tmux", "ls"])

        def cwd(pid):
            if not shutil.which("lsof"):
                return None
            try:
                data = run(["lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"])
                return next((line[1:] for line in data.splitlines() if line.startswith("n")), None)
            except (OSError, subprocess.SubprocessError):
                return None

        return parse_processes(text, config, tmux, cwd)
    except (OSError, KeyError, ValueError, TypeError, re.error, subprocess.SubprocessError):
        return dict(ok=False, reason="Process probe configuration or command unavailable")


if __name__ == "__main__":
    print(json.dumps(collect()))
