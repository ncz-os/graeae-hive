"""Host gates for the thin harness worker (NG-GH-70).

Evaluated before every claim in :meth:`hive.workers.run.HarnessWorker.run_once`.
While any gate is true the worker claims nothing; a running job is never
interrupted (gates are only consulted before ``claim``).

Gates:
* ``drain`` — ``HIVE_WORKER_DRAIN_FILE`` exists (default
  ``~/.config/hive-worker/drain``), or a ``"drain"`` directive arrived in the
  last heartbeat answer.
* ``build_busy`` — a marker file under ``HIVE_WORKER_BUSY_DIR`` whose first
  line is a live pid means a build is running (busy). A marker whose first
  line is a dead pid is ignored. A marker with no pid counts as busy only
  while younger than ``HIVE_WORKER_BUSY_TTL`` (default 12 h).
* ``disk_full`` — free bytes on the workspace root (``WORKSPACE_ROOT``,
  falling back to ``HIVE_WORKSPACE_ROOT``, then ``~/hive-workspaces``) are
  below ``HIVE_WORKER_MIN_FREE_GB`` (default 15).

All helpers read the environment live (no import-time caching) so tests and
long-lived workers see current values. Nothing here raises: an unreadable
directory, an unparsable env value, or an un-stat-able path degrades to the
fail-open answer for that gate, except where noted.
"""

from __future__ import annotations

import errno
import os
import time
from typing import Any

DEFAULT_DRAIN_FILE = os.path.join(os.path.expanduser("~"), ".config", "hive-worker", "drain")
DEFAULT_BUSY_DIR = os.path.join(os.path.expanduser("~"), ".config", "hive-worker", "busy")
DEFAULT_BUSY_TTL_S = 12.0 * 3600.0
DEFAULT_MIN_FREE_GB = 15.0
DEFAULT_WORKSPACE_ROOT = os.path.join(os.path.expanduser("~"), "hive-workspaces")


def drain_file_path() -> str:
    """Path of the drain sentinel file."""
    return (os.environ.get("HIVE_WORKER_DRAIN_FILE") or DEFAULT_DRAIN_FILE).strip() or DEFAULT_DRAIN_FILE


def busy_dir() -> str:
    """Directory holding build-busy marker files."""
    return (os.environ.get("HIVE_WORKER_BUSY_DIR") or DEFAULT_BUSY_DIR).strip() or DEFAULT_BUSY_DIR


def busy_ttl_s() -> float:
    """Max age (seconds) for a pid-less busy marker to count as busy."""
    raw = (os.environ.get("HIVE_WORKER_BUSY_TTL") or "").strip()
    if not raw:
        return DEFAULT_BUSY_TTL_S
    try:
        multipliers = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}
        if raw[-1].lower() in multipliers and len(raw) > 1:
            return float(raw[:-1]) * multipliers[raw[-1].lower()]
        return float(raw)
    except (ValueError, OverflowError):
        return DEFAULT_BUSY_TTL_S


def workspace_root() -> str:
    """Workspace root whose free space the disk gate watches."""
    for key in ("WORKSPACE_ROOT", "HIVE_WORKSPACE_ROOT"):
        val = (os.environ.get(key) or "").strip()
        if val:
            return val
    return DEFAULT_WORKSPACE_ROOT


def min_free_gb_default() -> float:
    """Minimum free gigabytes before the disk gate trips."""
    raw = (os.environ.get("HIVE_WORKER_MIN_FREE_GB") or "").strip()
    if not raw:
        return DEFAULT_MIN_FREE_GB
    try:
        return float(raw)
    except (ValueError, OverflowError):
        return DEFAULT_MIN_FREE_GB


def _directive_list(directives: Any) -> list[str]:
    if directives is None:
        return []
    if isinstance(directives, str):
        return [directives]
    try:
        return [str(d) for d in list(directives)]
    except TypeError:
        return [str(directives)]


def is_draining(directives: Any = None) -> bool:
    """True when the drain file exists or a ``drain`` directive was received."""
    if any(d.strip().lower() == "drain" for d in _directive_list(directives) if d.strip()):
        return True
    try:
        return os.path.exists(drain_file_path())
    except Exception:
        return False


def _pid_is_live(pid: int) -> bool:
    """True when ``pid`` names a running process (ours included)."""
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except OSError as e:
        # EPERM: process exists, we may not signal it. ESRCH: no such process.
        return e.errno == errno.EPERM
    except Exception:
        return False
    return True


def _marker_is_busy(path: str, now: float, ttl_s: float) -> bool:
    """Apply the per-marker rule: live pid -> busy; dead pid -> ignored;
    pid-less marker younger than ``ttl_s`` -> busy, else ignored."""
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            first = fh.readline().strip()
    except OSError:
        return False
    pid: int | None = None
    if first:
        try:
            pid = int(first.split()[0])
        except (ValueError, OverflowError):
            pid = None
    if pid is not None:
        return _pid_is_live(pid)
    try:
        age = now - os.path.getmtime(path)
    except OSError:
        return False
    return age < ttl_s


def is_build_busy(directory: str | None = None, ttl_s: float | None = None) -> bool:
    """True when any busy marker under ``directory`` indicates a live build."""
    watched = directory if directory else busy_dir()
    ttl = busy_ttl_s() if ttl_s is None else ttl_s
    try:
        names = sorted(os.listdir(watched))
    except OSError:
        return False
    now = time.time()
    return any(_marker_is_busy(os.path.join(watched, name), now, ttl) for name in names)


def free_bytes(path: str | None = None) -> float | None:
    """Free bytes for unprivileged use at ``path``; None when unmeasurable."""
    try:
        st = os.statvfs(path or workspace_root())
        return float(st.f_bavail) * float(st.f_frsize)
    except (OSError, AttributeError, ValueError):
        return None


def is_disk_full(
    path: str | None = None,
    threshold_gb: float | None = None,
    min_free_gb: float | None = None,
) -> bool:
    """True when free bytes on the workspace root are below the threshold.

    Fail-closed on an unmeasurable filesystem: when ``free_bytes`` returns
    ``None`` (``os.statvfs`` failed) the gate trips, matching the rollout-line
    worker (``deploy/hive_worker.py`` ``disk_full`` returns a truthy
    ``"disk check failed: ..."`` reason on ``OSError``, which blocks the
    claim). Claiming a job onto a disk we cannot measure risks mid-job disk
    exhaustion with no recovery path. A ``threshold_gb``/``min_free_gb`` of
    zero (or negative) disables the gate entirely and always returns False.
    """
    threshold = threshold_gb if threshold_gb is not None else min_free_gb
    if threshold is None:
        threshold = min_free_gb_default()
    try:
        limit = float(threshold) * 1024.0**3
    except (TypeError, ValueError, OverflowError):
        return False
    if limit <= 0:
        # Gate disabled by configuration (e.g. HIVE_WORKER_MIN_FREE_GB=0).
        return False
    free = free_bytes(path)
    if free is None:
        # Fail closed: unknown disk state must not admit a new claim.
        return True
    return free < limit


def extract_directives(heartbeat_answer: Any) -> list[str]:
    """Pull bus directives out of a heartbeat answer dict.

    Accepts ``{"directives": [...]}``, a bare ``{"directive": "..."}``, or a
    truthy ``{"drain": true}`` for forward compatibility with the bus side.
    Non-dict answers carry no directives.
    """
    if not isinstance(heartbeat_answer, dict):
        return []
    out = _directive_list(heartbeat_answer.get("directives"))
    single = heartbeat_answer.get("directive")
    if single:
        out.extend(_directive_list(single))
    if heartbeat_answer.get("drain"):
        out.append("drain")
    seen: set[str] = set()
    deduped: list[str] = []
    for item in out:
        key = item.strip().lower()
        if key and key not in seen:
            seen.add(key)
            deduped.append(item.strip())
    return deduped


def evaluate(directives: Any = None) -> dict[str, bool]:
    """Evaluate every gate; returns ``{draining, build_busy, disk_full}``."""
    return {
        "draining": bool(is_draining(directives)),
        "build_busy": bool(is_build_busy()),
        "disk_full": bool(is_disk_full()),
    }


def blocked(gates: dict[str, bool] | None = None, **kwargs: Any) -> bool:
    """True when any gate in an :func:`evaluate` result (or fresh check) is set."""
    current = gates if gates is not None else evaluate(kwargs.get("directives"))
    return any(bool(v) for v in current.values())
