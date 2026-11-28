"""Record the git answers of one real supersession pass (read-only) into the replay fixture.

Usage (on a host that can ssh to the repository host as a user who may run read-only git there)::

    PYTHONPATH=<repo> python3 record_supersede_replay_20261115.py rows.json supersede_live_replay_20261114.json

``rows.json`` is ``{"rows": [...], "lanes": {repo: {"target": ...}}, "now": <epoch>}`` (lifecycle-shaped rows built
from ``GET /v1/jobs/<id>`` of the merge_ready jobs and ``GET /v1/cp/lanes``; no tokens, no job bodies).

The script runs ``hive.cp.supersede.decide`` over those rows against the REAL bare repositories, recording every
``run_git`` answer, and computes an INDEPENDENT oracle for each row with direct git commands (ancestor, or a clean
``merge-tree`` whose tree is the target tip's tree), so the replay test does not grade the code with itself.
Nothing is written to any repository.
"""

from __future__ import annotations

import dataclasses
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

from hive.cp import supersede

#: the repository host and the root of its bare repositories (override per environment)
HOST = os.environ.get("HIVE_RECORD_GIT_HOST", "jasonperlow@192.168.207.101")
ROOT = os.environ.get("HIVE_RECORD_GIT_ROOT", "/mnt/datapool/git")
SSH = [
    "ssh",
    "-o",
    "BatchMode=yes",
    "-o",
    "ControlMaster=auto",
    "-o",
    "ControlPath=~/.ssh/cm-w1-%r@%h",
    "-o",
    "ControlPersist=60",
]


def run(repo: str, *args: str) -> tuple[int, str, str]:
    command = f"git --git-dir={shlex.quote(f'{ROOT}/{repo}.git')} " + " ".join(shlex.quote(a) for a in args)
    done = subprocess.run([*SSH, HOST, command], capture_output=True, text=True, timeout=60, check=False)
    return done.returncode, (done.stdout or "").strip(), (done.stderr or "").strip()


class Recorder:
    def __init__(self) -> None:
        self.answers: dict[tuple, tuple[int, str, str]] = {}

    def run_git(self, repo: str, *args: str):
        key = (repo, *args)
        if key not in self.answers:
            self.answers[key] = run(repo, *args)
        return self.answers[key]


def oracle(row: dict, lane_target: str) -> dict:
    """Is the row's head already in the target (own base when it is the lane target, else the lane target)?"""
    repo, head = row["repo"], row["own_head_sha"]
    out: dict = {}
    for name, branch in (("own_base", row["target_branch"]), ("lane_target", lane_target)):
        if not branch or branch.endswith("*"):
            out[name] = None
            continue
        code, tip, _ = run(repo, "rev-parse", "--verify", "-q", f"refs/heads/{branch}")
        if code != 0 or not tip:
            out[name] = None
            continue
        if run(repo, "cat-file", "-e", head)[0] != 0:
            out[name] = None
            continue
        anc = run(repo, "merge-base", "--is-ancestor", head, tip)[0]
        mt_code, mt_out, _ = run(repo, "merge-tree", "--write-tree", "--no-messages", tip, head)
        tree = mt_out.splitlines()[0].strip() if mt_out else ""
        tip_tree = run(repo, "rev-parse", f"{tip}^{{tree}}")[1]
        out[name] = bool(anc == 0 or (mt_code == 0 and tree and tree == tip_tree))
    return out


def main(rows_path: str, out_path: str) -> None:
    data = json.loads(Path(rows_path).read_text())
    rows, lanes, now = data["rows"], data["lanes"], float(data["now"])
    lane_targets = {repo: (info["target"],) for repo, info in lanes.items()}
    lane_target = {repo: info["target"] for repo, info in lanes.items() if not info["target"].endswith("*")}
    rec = Recorder()
    cfg = dataclasses.replace(
        supersede.Config(mode="dry_run"), proofs_per_tick=500, time_budget_s=3000.0, max_per_tick=500
    )
    ctx = supersede.Context(
        git=supersede.GitFacts(rec), now=now, cfg=cfg, lane_targets=lane_targets, lane_target=lane_target
    )
    started = time.time()
    decisions, summary = supersede.decide(rows, ctx)
    expected = {row["job_id"]: oracle(row, lane_target.get(row["repo"], "")) for row in rows}
    fixture = {
        "recorded_at": started,
        "note": "read-only git answers of one supersession pass over the merge_ready rows of the live bus",
        "now": now,
        "rows": rows,
        "lanes": lanes,
        "answers": [[list(k), list(v)] for k, v in rec.answers.items()],
        "expected": expected,
        "recorded_summary": {k: v for k, v in summary.items() if not isinstance(v, dict)},
        "recorded_rules": summary["rules"],
    }
    Path(out_path).write_text(json.dumps(fixture, indent=1, sort_keys=True) + "\n")
    print(f"rows={len(rows)} answers={len(rec.answers)} seconds={time.time() - started:.0f}")
    print(json.dumps(summary["rules"], sort_keys=True))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: record_supersede_replay_20261115.py ROWS.json OUT.json")
    main(sys.argv[1], sys.argv[2])
