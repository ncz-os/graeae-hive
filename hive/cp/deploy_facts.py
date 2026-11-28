"""The deployer's inputs, read from a small JSON file a timer keeps fresh (2026-11-05).

``hive/cp/verify_deploy.py`` decides ``deploy`` when the integrate tip holds commits the deployed head
lacks. The runner (user ``graeae-hive``) cannot reach the git host, so a timer that can writes
``deploy-facts.json``::

    {"integrate_tip": "<sha>", "deployed_head": "<sha>", "tip_has_new_commits": true, "at": <epoch seconds>}

``tip_has_new_commits`` is the timer's own ancestor answer (does the tip hold
commits the deployed head lacks?); it is optional for compatibility and only a
real boolean is passed through. With it, the deploy rule is enforced end to
end; without it the decider keeps its legacy inequality heuristic.

``deployed_head`` is the integrate tip itself when the running checkout CONTAINS the tip (a merge plus
snapshot commits never equals the tip's sha), else the checkout's own HEAD. A file older than
:data:`MAX_AGE_S` is stale and reads as "no facts": a deploy decision off an old tip is worse than none.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable, Mapping
from typing import Any

FILE_ENV = "HIVE_CP_DEPLOY_FACTS_FILE"
DEFAULT_FILE = "/var/lib/hive-deploy-facts/facts.json"
MAX_AGE_S = 1800.0


def read_facts(path: str | None = None, *, now: float | None = None) -> dict[str, Any]:
    """The facts file's content, or ``{}`` when missing, unreadable, malformed or stale."""
    target = path or os.environ.get(FILE_ENV) or DEFAULT_FILE
    try:
        with open(target, encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError):
        return {}
    if not isinstance(data, Mapping):
        return {}
    stamp = data.get("at")
    current = time.time() if now is None else float(now)
    try:
        if stamp is None or current - float(stamp) > MAX_AGE_S:
            return {}
    except (TypeError, ValueError):
        return {}
    out = {k: data[k] for k in ("integrate_tip", "deployed_head") if k in data}
    flag = data.get("tip_has_new_commits")
    if isinstance(flag, bool):
        out["tip_has_new_commits"] = flag
    return out


def file_reader(path: str | None = None) -> Callable[[], Mapping[str, Any]]:
    """A ``deploy_facts`` callable for :func:`hive.cp.runner.tick`."""
    return lambda: read_facts(path)
