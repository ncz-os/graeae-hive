#!/usr/bin/env python3
"""Read-only, unprivileged ZFS telemetry. No third-party dependencies."""

import contextlib
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import time


def find_bin(name):
    return shutil.which(name) or next(
        (p for p in ("/usr/sbin/" + name, "/sbin/" + name) if os.path.isfile(p) and os.access(p, os.X_OK)), None
    )


def size_bytes(value):
    m = re.fullmatch(r"([\d.]+)([KMGTPE]?)(?:i?B)?", value, re.I)
    return int(float(m[1]) * 1024 ** (" KMGTPE".index(m[2].upper()) if m[2] else 0)) if m else 0


def parse_status(text):
    result = {}
    for block in re.split(r"(?m)^\s*pool:\s*", text)[1:]:
        name = block.splitlines()[0].strip()
        state = re.search(r"(?m)^\s*state:\s*(\S+)", block)
        scan = re.search(r"(?m)^\s*scan:\s*(.*)", block)
        line = scan[1] if scan else "none requested"
        scrub = {"status": "never", "line": line}
        done = re.search(r"scrub repaired (\S+) in (.*?) with (\d+) errors on (.*)", line)
        if done:
            scrub.update(status="completed", repaired_bytes=size_bytes(done[1]), duration=done[2], errors=int(done[3]))
            try:
                date = dt.datetime.strptime(done[4].strip(), "%a %b %d %H:%M:%S %Y")
                scrub["completed_at"] = date.isoformat()
                scrub["completed_ts"] = date.timestamp()
            except ValueError:
                pass
        elif "scrub in progress" in line:
            progress = re.search(r"([\d.]+)% done(?:,\s*(.*?) to go)?", block)
            scrub.update(
                status="in_progress",
                percent=float(progress[1]) if progress else None,
                eta=progress[2] if progress else None,
            )
        devices = []
        tree = block.split("config:", 1)[-1].split("errors:", 1)[0]
        for row in tree.splitlines():
            m = re.match(
                r"(\s*)(\S+)\s+(ONLINE|DEGRADED|FAULTED|UNAVAIL|OFFLINE|REMOVED|AVAIL|SUSPENDED)\s+(\S+)\s+(\S+)\s+(\S+)",
                row,
            )
            if m:
                devices.append(
                    dict(
                        name=m[2],
                        state=m[3],
                        depth=len(m[1].expandtabs(8)),
                        read=size_bytes(m[4]),
                        write=size_bytes(m[5]),
                        cksum=size_bytes(m[6]),
                    )
                )
        errors = re.search(r"(?m)^errors:\s*(.*)", block)
        leaves = [d for i, d in enumerate(devices) if i + 1 == len(devices) or devices[i + 1]["depth"] <= d["depth"]]
        result[name] = dict(
            state=state[1] if state else "UNKNOWN",
            scrub=scrub,
            vdevs=devices,
            bad_devices=[d for d in devices if d["name"] != name and d["state"] != "ONLINE"],
            # Sum leaf counters without counting their aggregate parent rows twice.
            error_totals={
                k: max(sum(d[k] for d in leaves), max((d[k] for d in devices), default=0))
                for k in ("read", "write", "cksum")
            },
            errors=errors[1] if errors else "Unavailable",
        )
    return result


def parse_capture(sections, now=None):
    now = time.time() if now is None else now
    status = parse_status(sections.get("zpool status", ""))
    pools, alerts = [], []

    def alert(level, code, name, detail):
        alerts.append(dict(level=level, code=code, text=name + ": " + detail))

    for line in sections.get("zpool list", "").splitlines():
        f = line.split()
        if len(f) < 9:
            continue
        try:
            # Default modern output adds FREEING and EXPANDSZ after free.
            tail = f[-5:]
            p = dict(
                name=f[0],
                size=int(f[1]),
                alloc=int(f[2]),
                free=int(f[3]),
                frag=float(tail[0].rstrip("%")) if tail[0] != "-" else 0,
                cap=float(tail[1].rstrip("%")),
                dedup=float(tail[2].rstrip("x")),
                health=tail[3],
                altroot=tail[4],
            )
        except ValueError:
            continue
        p.update(
            status.get(
                p["name"],
                dict(
                    scrub={"status": "never"},
                    vdevs=[],
                    bad_devices=[],
                    error_totals=dict(read=0, write=0, cksum=0),
                    errors="Unavailable",
                ),
            )
        )
        p["used_pct"] = round(100 * p["alloc"] / p["size"], 2) if p["size"] else 0
        scrub = p["scrub"]
        p["scrub_age_days"] = max(0, (now - scrub["completed_ts"]) / 86400) if "completed_ts" in scrub else None
        name = p["name"]
        if p["health"] != "ONLINE" or p.get("state", "ONLINE") != "ONLINE":
            alert("crit", "pool_health", name, p["health"])
        if p["bad_devices"]:
            alert("crit", "device_health", name, "devices not ONLINE")
        if any(d[k] for d in p["vdevs"] for k in ("read", "write", "cksum")):
            alert("crit", "io_errors", name, "device I/O or checksum errors")
        if p["errors"] != "No known data errors":
            alert("crit", "data_errors", name, p["errors"])
        if p["used_pct"] >= 80:
            alert("crit" if p["used_pct"] >= 90 else "warn", "capacity", name, f"{p['used_pct']}% used")
        if scrub["status"] == "in_progress":
            alert("info", "scrub_progress", name, "scrub in progress")
        elif p["scrub_age_days"] is None or p["scrub_age_days"] > 35:
            alert("warn", "scrub_overdue", name, "scrub overdue or never completed")
        if p["frag"] >= 50:
            alert("warn", "fragmentation", name, f"{p['frag']}% fragmented")
        pools.append(p)
    datasets = []
    for line in sections.get("zfs list d1", "").splitlines():
        f = line.split()
        if len(f) >= 6:
            with contextlib.suppress(ValueError):
                datasets.append(
                    dict(
                        name=f[0],
                        used=int(f[1]),
                        avail=int(f[2]),
                        refer=int(f[3]),
                        mountpoint=f[4],
                        compressratio=float(f[5].rstrip("x")),
                    )
                )
    arc = {}
    for line in sections.get("arcstats", "").splitlines():
        f = line.split()
        if len(f) == 3 and f[0] in ("size", "c_max", "hits", "misses") and f[2].isdigit():
            arc[f[0]] = int(f[2])
    if arc:
        arc["hit_ratio"] = round(100 * arc.get("hits", 0) / max(1, arc.get("hits", 0) + arc.get("misses", 0)), 2)
    disks = []
    for line in sections.get("disks", "").splitlines():
        f = line.split(None, 4)
        if len(f) >= 4 and f[3] == "disk" and not re.fullmatch(r"mmcblk\d+boot\d+", f[0]):
            disks.append(
                dict(name=f[0], size=size_bytes(f[1]), rotational=f[2] == "1", model=f[4] if len(f) > 4 else "")
            )

    def count(key):
        text = sections.get(key, "").strip()
        return int(text) if text.isdigit() else len(text.splitlines())

    uptime = sections.get("uptime", "").splitlines()
    try:
        up = float(uptime[0].split()[0])
        load = [float(x) for x in uptime[1].split()[:3]]
    except (ValueError, IndexError):
        up = None
        load = []
    return dict(
        ok=bool(pools),
        reason="" if pools else "zpool unavailable or invalid output",
        pools=pools,
        datasets=datasets,
        snapshot_count=count("snapshots"),
        arc=arc,
        nfs_clients=count("nfs"),
        smb_clients=count("smb"),
        disks=disks,
        disk_raw_bytes=sum(d["size"] for d in disks),
        uptime_sec=up,
        load=load,
        alerts=alerts,
    )


def collect():
    sections, failures = {}, {}
    commands = {
        "zpool list": ["zpool", "list", "-Hp", "-o", "name,size,alloc,free,frag,cap,dedup,health,altroot"],
        "zpool status": ["zpool", "status"],
        "zfs list d1": ["zfs", "list", "-Hp", "-d1", "-o", "name,used,avail,refer,mountpoint,compressratio"],
        "snapshots": ["zfs", "list", "-H", "-t", "snapshot", "-o", "name"],
        "nfs": ["ss", "-Htn", "state", "established", "sport = :2049"],
        "smb": ["ss", "-Htn", "state", "established", "sport = :445"],
        "disks": ["lsblk", "-bdn", "-o", "NAME,SIZE,ROTA,TYPE,MODEL"],
    }
    if not find_bin("zpool"):
        return dict(ok=False, reason="zpool command unavailable")
    for name, args in commands.items():
        binary = find_bin(args[0])
        try:
            if not binary:
                raise OSError(args[0] + " command unavailable")
            r = subprocess.run([binary] + args[1:], capture_output=True, text=True, timeout=2)
            if r.returncode:
                raise OSError(args[0] + " failed")
            sections[name] = r.stdout
        except (OSError, subprocess.SubprocessError) as exc:
            failures[name] = str(exc)
    for key, path in [("arcstats", "/proc/spl/kstat/zfs/arcstats"), ("uptime", "/proc/uptime")]:
        try:
            with open(path) as f:
                sections[key] = f.read()
        except OSError:
            failures[key] = path + " unavailable"
    if "uptime" in sections:
        sections["uptime"] += "\n" + " ".join(map(str, os.getloadavg()))
    result = parse_capture(sections)
    if failures:
        result.update(ok=False, reason="; ".join(failures.values()), unavailable=failures)
    return result


if __name__ == "__main__":
    print(json.dumps(collect()))
