"""Where the control-plane runner keeps the doctor's durable safety state.

The doctor's loops the runner hosts (``triage``, ``continuation_sweep``,
``author_gap``) refuse every action while ``hive.workers.doctor.STATE`` is not
durable, and that store is built ONCE, when ``hive.workers.doctor`` is first
imported, from the environment (:func:`hive.workers.doctor_state.state_store_from_env`):
``DOCTOR_STATE_PATH``, else ``$XDG_STATE_HOME/hive-doctor/state.json``, else
``$HOME/.local/state/hive-doctor/state.json``.

That default is a WORKER's: it assumes a writable home. The runner is a service
whose home is read-only (``ProtectHome=read-only``, a root-owned home), so on
the bus host the first save raised ``PermissionError: [Errno 13] Permission
denied: '/home/<svc>/.local'`` and the three loops answered "refused: durable
state unavailable" for a whole day (2026-11-11).

The runner's default is therefore the control-plane store's own directory
(:func:`hive.cp.store.cp_db_path`: ``HIVE_CP_DB``, else next to
``AGENT_BUS_DB``, else the working directory; ``--db`` on the command line
wins, exactly as it does for the store): ``<that dir>/hive-doctor/state.json``.
Wherever ``cp.db`` can be written, so can this. An explicit
``DOCTOR_STATE_PATH`` is always kept.

:func:`install` must run BEFORE anything imports ``hive.workers.doctor`` (the
runner's own import block pulls it in), which is why ``hive.cp.runner`` calls
it at the top of its module, under ``if __name__ == "__main__"``: only the
``python -m hive.cp.runner`` process is the runner; an importer of the module
(a test, a tool) keeps its own environment untouched.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ENV = "DOCTOR_STATE_PATH"
STATE_DIRNAME = "hive-doctor"
STATE_FILENAME = "state.json"

#: The default :func:`install` put into the environment, or ``None`` when it
#: installed nothing (an explicit ``DOCTOR_STATE_PATH`` was already set, or the
#: process is not the runner). :func:`source` reads it.
INSTALLED: str | None = None

SOURCE_EXPLICIT = "DOCTOR_STATE_PATH"
SOURCE_CONTROL_PLANE = "control-plane default, next to the store"
SOURCE_DOCTOR = "doctor default under XDG_STATE_HOME/HOME"


def _env(environ: Mapping[str, str] | None) -> Mapping[str, str]:
    return os.environ if environ is None else environ


def db_from_argv(argv: Sequence[str] | None) -> str:
    """The ``--db PATH`` / ``--db=PATH`` the runner was started with, or ``""``."""
    args = list(argv if argv is not None else [])
    for index, arg in enumerate(args):
        if arg == "--db" and index + 1 < len(args):
            return str(args[index + 1]).strip()
        if arg.startswith("--db="):
            return arg[len("--db=") :].strip()
    return ""


def store_dir(environ: Mapping[str, str] | None = None, argv: Sequence[str] | None = None) -> str:
    """The directory the control-plane store lives in (``--db`` wins, as for the store)."""
    explicit = db_from_argv(argv)
    if explicit:
        return str(Path(explicit).expanduser().parent)
    from hive.cp.store import cp_db_path  # local: keeps this module import-light

    return str(Path(cp_db_path(environ)).expanduser().parent)


def default_path(environ: Mapping[str, str] | None = None, argv: Sequence[str] | None = None) -> str:
    """``<store dir>/hive-doctor/state.json``: the runner's default for ``DOCTOR_STATE_PATH``."""
    return str(Path(store_dir(environ, argv)) / STATE_DIRNAME / STATE_FILENAME)


def install(environ: Mapping[str, str] | None = None, argv: Sequence[str] | None = None) -> str:
    """Put the runner's default into the environment unless ``DOCTOR_STATE_PATH`` is set.

    Returns the path in force. ``environ`` defaults to ``os.environ`` (the real
    thing: the doctor reads it at import); a mutable mapping is accepted for
    tests. The ``--db`` argument is read from ``argv`` (``sys.argv`` by default).
    """
    global INSTALLED
    env: Any = os.environ if environ is None else environ
    explicit = str(env.get(ENV) or "").strip()
    if explicit:
        return explicit
    path = default_path(env, sys.argv[1:] if argv is None else argv)
    env[ENV] = path
    INSTALLED = path
    return path


def in_force(state: Any) -> str:
    """The file the doctor's store actually uses, read from the store itself."""
    backend = getattr(state, "backend", None)
    return str(getattr(backend, "path", "") or "")


def source(path: str, environ: Mapping[str, str] | None = None) -> str:
    """Why ``path`` is the one in force, for the startup log line."""
    explicit = str(_env(environ).get(ENV) or "").strip()
    if INSTALLED is not None and path and os.path.expanduser(path) == os.path.expanduser(INSTALLED):
        return SOURCE_CONTROL_PLANE
    if explicit and path and os.path.expanduser(path) == os.path.expanduser(explicit):
        return SOURCE_EXPLICIT
    return SOURCE_DOCTOR


def prepare(path: str) -> str | None:
    """Create the state file's directory and prove it writable; the error text, or ``None``.

    The store itself creates the directory on its first save, so this changes
    nothing about how it persists; it moves the failure to startup, where the
    operator reads one line that names the path and the cause, instead of a
    day of "refused: durable state unavailable" from three loops.
    """
    if not path:
        return "no state path is in force"
    directory = os.path.dirname(os.path.expanduser(path)) or "."
    try:
        os.makedirs(directory, exist_ok=True)
    except OSError as error:
        return f"{type(error).__name__}: {error}"
    if not os.access(directory, os.W_OK):
        return f"directory {directory} is not writable by this process"
    return None
