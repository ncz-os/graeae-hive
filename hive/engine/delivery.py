"""Delivery gate facts for an AUTHORING job, computed by the engine, not the model.

The worker today reads the driver's exit code and a stderr tail and ends up
labelling "no commits on top of base; exit code 20" as ``reviewer_unavailable``
(39 of 53 failed rows on 2026-11-11). This module asks git the five questions that
decide a delivery and returns ONE typed outcome:

* ``no_delivery``                 -- no commit on top of the base the job started from
* ``attribution_trailer``         -- a commit still credits a model / wrong author identity
* ``uncommitted_tracked_changes`` -- tracked files changed but not committed
* ``remote_branch_missing``       -- the branch was never pushed
* ``push_rejected``               -- git refused the push (class from its stderr)
* ``delivery_sha_mismatch``       -- the remote holds a different commit than HEAD
* ``daemon_fault``                -- the driver's exit was the zoder daemon's exit-path fault
  ("cancel not confirmed", exit 20/50) and the facts above say the delivery is fine
* ``delivered``                   -- commits, clean tracked worktree, remote == HEAD

Pure with respect to the model: nothing here reads model output except the driver
exit code and its stderr tail, and only to tell a daemon fault from a real failure.
"""

from __future__ import annotations

import re
from collections.abc import Callable

from hive.engine import envelope as env_mod
from hive.engine import gitfacts

DAEMON_FAULT_EXITS = frozenset({20, 50})
_DAEMON_FAULT_RE = re.compile(
    r"cancel not confirmed|daemon did not acknowledge session/cancel|cancelled agent session"
    r"|left shared zeroclaw daemon pid=\d+ running",
    re.IGNORECASE,
)
_AI_TRAILER_RE = re.compile(
    r"^\s*(co-authored-by:\s*.*(claude|gpt|codex|copilot|gemini|deepseek|minimax|qwen|gemma|llama|anthropic|openai)"
    r"|generated with \[?claude|claude-session:|signed-off-by:\s*.*(claude|anthropic))",
    re.IGNORECASE | re.MULTILINE,
)

AttributionCheck = Callable[[list[str]], list[dict]]


def driver_exit_is_daemon_fault(exit_code: int, tail: str) -> bool:
    return exit_code in DAEMON_FAULT_EXITS and bool(_DAEMON_FAULT_RE.search(tail or ""))


def attribution_violations(
    workdir: str,
    base: str,
    head: str,
    env: dict | None,
    *,
    author_email: str | None = None,
) -> list[dict]:
    """Commits in ``base..head`` with an AI trailer or an author/committer identity other than the configured one."""
    out: list[dict] = []
    for sha, body in gitfacts.commit_messages(workdir, base, head, env):
        if _AI_TRAILER_RE.search(body):
            out.append({"commit": sha, "kind": "trailer"})
    if author_email:
        wanted = author_email.strip().lower()
        for sha, ae, ce in gitfacts.commit_identities(workdir, base, head, env):
            if ae.lower() != wanted or ce.lower() != wanted:
                out.append(
                    {"commit": sha, "kind": "identity", "author": ae, "committer": ce}
                )
    return out


def delivery_facts(
    workdir: str,
    base_sha: str,
    *,
    branch: str | None,
    remote: str = "origin",
    env: dict | None = None,
    author_email: str | None = None,
    attribution_check: AttributionCheck | None = None,
    driver_exit: int | None = None,
    driver_tail: str = "",
    finalizer_status: str | None = None,
    finalizer_error: str | None = None,
) -> dict:
    """Every delivery fact plus the one outcome code; see the module docstring."""
    facts: dict = {
        "base_sha": base_sha,
        "head_sha": gitfacts.head_sha(workdir, env),
        "branch": branch,
        "commits": [],
        "tracked_dirty": [],
        "untracked": [],
        "remote_sha": None,
        "remote_ref": f"refs/heads/{branch}" if branch else None,
        "remote_error": "",
        "attribution": [],
        "driver_exit": driver_exit,
        "daemon_fault": False,
        "finalizer_status": finalizer_status,
        "outcome": "",
        "detail": "",
        "diff_sha256": "",
        "diff_stats": {},
        "files_changed": [],
    }
    head = facts["head_sha"]
    if not head:
        probe = gitfacts.git(workdir, "rev-parse", "HEAD", env=env)
        facts.update(
            outcome="finalizer_error",
            detail="repository has no readable HEAD: "
            + (probe.stderr_tail or f"exit {probe.rc}"),
        )
        return facts
    facts["commits"] = gitfacts.commits_between(workdir, base_sha, head, env)
    entries = gitfacts.status_porcelain(workdir, env)
    facts["tracked_dirty"] = gitfacts.tracked_dirty(entries)[:50]
    facts["untracked"] = gitfacts.untracked(entries)[:50]
    # compute diff facts for delivery envelope and empty-diff gate
    diff_step = gitfacts.diff_bytes(workdir, base_sha, head, env)
    diff_text = diff_step.out if diff_step.ok else ""
    facts["diff_sha256"] = gitfacts.diff_sha256(diff_text)
    diff_stats = gitfacts.diff_stats(workdir, base_sha, head, env)
    facts["diff_stats"] = diff_stats
    facts["files_changed"] = [f["path"] for f in diff_stats.get("files", [])]
    if branch:
        sha, step = gitfacts.remote_sha(workdir, remote, branch, env)
        facts["remote_sha"] = sha
        if not step.ok and step.rc != 2:
            facts["remote_error"] = step.stderr_tail
    if facts["commits"]:
        if attribution_check is not None:
            # the worker's own checker takes the exact commit list (it walks nothing else)
            facts["attribution"] = list(attribution_check(list(facts["commits"])))[:20]
        else:
            facts["attribution"] = attribution_violations(
                workdir, base_sha, head, env, author_email=author_email
            )[:20]
    facts["daemon_fault"] = driver_exit is not None and driver_exit_is_daemon_fault(
        driver_exit, driver_tail
    )

    # one outcome, decided in the order a person would check
    if (
        finalizer_status
        and finalizer_status
        not in (
            "nothing_to_commit",
            "committed",
            "pushed",
            "clean",
            "skipped",
        )
        and not facts["commits"]
    ):
        facts.update(
            outcome="finalizer_error",
            detail=f"finalizer={finalizer_status}: {finalizer_error or ''}"[:800],
        )
        return facts
    if not facts["commits"]:
        why = "no commits on top of base " + base_sha[:12]
        if facts["tracked_dirty"]:
            why += f"; {len(facts['tracked_dirty'])} tracked file(s) left uncommitted"
        facts.update(outcome="no_delivery", detail=why)
        return facts
    # empty diff gate: commits exist but net change is empty
    if facts["diff_stats"].get("file_count", 0) == 0:
        facts.update(
            outcome="empty_delivery",
            detail=f"{len(facts['commits'])} commit(s) but net diff is empty",
        )
        return facts
    if facts["attribution"]:
        facts.update(
            outcome="attribution_trailer",
            detail=f"{len(facts['attribution'])} commit(s) carry AI attribution or a foreign identity",
        )
        return facts
    if facts["tracked_dirty"]:
        facts.update(
            outcome="uncommitted_tracked_changes",
            detail=", ".join(facts["tracked_dirty"][:5]),
        )
        return facts
    if branch:
        if facts["remote_error"]:
            facts.update(
                outcome="push_rejected",
                detail=f"{gitfacts.classify_push_error(facts['remote_error'])}: {facts['remote_error']}",
            )
            return facts
        if not facts["remote_sha"]:
            facts.update(
                outcome="remote_branch_missing",
                detail=f"{remote} has no {facts['remote_ref']}",
            )
            return facts
        if facts["remote_sha"] != head:
            facts.update(
                outcome="delivery_sha_mismatch",
                detail=f"remote {facts['remote_sha'][:12]} != HEAD {head[:12]}",
            )
            return facts
    if facts["daemon_fault"]:
        facts.update(
            outcome="daemon_fault",
            detail=f"driver exit {driver_exit} was the daemon's exit-path fault; delivery verified",
        )
        return facts
    facts.update(
        outcome="delivered", detail=f"{len(facts['commits'])} commit(s), remote == HEAD"
    )
    return facts


def build_envelope(
    facts: dict, *, job_id: str, repo: str, host: str, key: bytes | None
) -> dict:
    """A ``hive-delivery/v1`` envelope for ``facts``; signed when ``key`` is given."""
    key_id = env_mod.key_id_for(key) if key else ""
    env = env_mod.new_envelope(
        job_id=job_id,
        repo=repo,
        host=host,
        command="delivery",
        key_id=key_id,
        schema_version=env_mod.DELIVERY_SCHEMA_VERSION,
    )
    env["base_sha"] = facts.get("base_sha") or ""
    env["head_sha"] = facts.get("head_sha") or ""
    env["diff_sha256"] = facts.get("diff_sha256") or ""
    env_mod.set_section(
        env,
        "commits",
        {
            "count": len(facts.get("commits") or []),
            "shas": list(facts.get("commits") or [])[:100],
        },
    )
    env_mod.set_section(
        env,
        "worktree",
        {
            "tracked_dirty": facts.get("tracked_dirty") or [],
            "untracked": facts.get("untracked") or [],
        },
    )
    env_mod.set_section(
        env,
        "remote",
        {
            "ref": facts.get("remote_ref"),
            "sha": facts.get("remote_sha"),
            "error": facts.get("remote_error") or "",
        },
    )
    env_mod.set_section(
        env, "attribution", {"violations": facts.get("attribution") or []}
    )
    env_mod.set_section(
        env,
        "diff",
        {
            "sha256": facts.get("diff_sha256") or "",
            "stats": facts.get("diff_stats") or {},
            "files_changed": facts.get("files_changed") or [],
        },
    )
    env_mod.set_section(
        env,
        "driver",
        {
            "exit": facts.get("driver_exit"),
            "daemon_fault": bool(facts.get("daemon_fault")),
            "finalizer": facts.get("finalizer_status"),
        },
    )
    env_mod.set_outcome(env, facts["outcome"], facts.get("detail") or "")
    if key:
        env_mod.attach_hmac(env, key)
    return env
