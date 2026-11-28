"""Test-only fixtures for the engine / bus-gate acceptance suite (lane B, 2026-11-13).

Everything here mints envelopes with TEST keys that exist only in this file. Nothing reads a key
file, /etc/hive-bus or ~/.config/hive-engine. The helpers are pure Python (git only where a
helper says so) so a future engine change shows up as a failing acceptance test.
"""

from __future__ import annotations

import copy
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from hive import review_queue  # noqa: E402
from hive.engine import bus_gate  # noqa: E402
from hive.engine import envelope as env_mod  # noqa: E402

TEST_KEY = b"acceptance-test-key-A-" + b"a" * 16  # 38 bytes, never a real key
OTHER_KEY = b"acceptance-test-key-B-" + b"b" * 16
HOST = "hydra"  # a host that HAS a key in the test key map
KEYLESS_HOST = "medusa"  # a host with no key in the test key map
KEYS = {HOST: TEST_KEY}
JOB_ID = "job-accept-1"
REPO = "graeae-hive"
HEAD = "c" * 40
BASE = "b" * 40

#: one real model per family, for the family matrix (family names as hive.review_queue.family_of answers)
FAMILY_MODELS = {
    "meta": "muse-spark-1.3-contributor",
    "deepseek": "deepseek-flash",
    "minimax": "MiniMax-M3.1-Flash-Preview",
    "zhipu": "glm-5.3",
    "nvidia": "nvidia/nemotron-3-ultra-550b-a55b",
    "openai": "gpt-6-luna",
}


def bus_family_of(name: str) -> str | None:
    """The lambda the bus passes to the gate: an unknown model is None, never a guessed family."""
    fam = review_queue.family_of(name)
    return None if not fam or fam.startswith("model:") else fam


def mint_review_envelope(
    *,
    head: str = HEAD,
    model: str = FAMILY_MODELS["meta"],
    host: str = HOST,
    key: bytes | None = TEST_KEY,
    job_id: str = JOB_ID,
    repo: str = REPO,
    schema_version: str = env_mod.SCHEMA_VERSION,
    engine_version: str | None = None,
    verdict: str = "approve",
) -> dict:
    """A ``hive-review/v1`` envelope signed with ``key`` (unsigned when ``key`` is None)."""
    env = env_mod.new_envelope(
        job_id=job_id,
        repo=repo,
        host=host,
        command="review",
        key_id=env_mod.key_id_for(key) if key else "",
        schema_version=schema_version,
    )
    if engine_version is not None:
        env[env_mod.RESULT_FIELD]["engine_version"] = engine_version
    env["base_sha"] = BASE
    env["head_sha"] = head
    env_mod.set_section(env, "verdict", {"verdict": verdict, "model": model})
    env_mod.set_outcome(env, "done")
    if key:
        env_mod.attach_hmac(env, key)
    return env


def child_result(envelope: dict | None, model: str = FAMILY_MODELS["meta"]) -> dict:
    """A review child's result as the bus reads it (``review_envelope`` beside the phase-1 reviewer)."""
    out: dict = {"reviewer": {"verdict": "approve", "model": model}}
    if envelope is not None:
        out["review_envelope"] = envelope
    return out


def resign(envelope: dict, key: bytes = TEST_KEY) -> dict:
    """Re-sign after a deliberate field change (so only the changed field, not the hmac, is wrong)."""
    env_mod.attach_hmac(envelope, key)
    return envelope


def tampered(envelope: dict, mutate) -> dict:
    """A deep copy mutated AFTER signing (the signature is now wrong)."""
    out = copy.deepcopy(envelope)
    mutate(out)
    return out


VERDICT = {"verdict": "approve", "head": HEAD}


def gate(
    mode: str,
    child: dict,
    tmp_path,
    *,
    delivered_head: str | None = HEAD,
    author_family: str | None = None,
    keys: dict | None = None,
    **extra,
):
    """Run ``bus_gate.screen`` in ``mode``; return ``(verdict_out, child_check_dict, stats_path)``.

    ``verdict_out`` is the (unchanged) VERDICT in dry_run, None when enforce refuses.
    """
    stats = Path(tmp_path) / "gate-stats.json"
    out = bus_gate.screen(
        dict(VERDICT),
        child,
        delivered_head=delivered_head,
        author_family=author_family,
        family_of=bus_family_of if author_family else None,
        keys=KEYS if keys is None else keys,
        env={"HIVE_ENGINE_GATE": mode},
        stats_path=stats,
        **extra,
    )
    return out, child.get(bus_gate.CHECK_FIELD), stats


# ---- delivery envelopes -------------------------------------------------------------------------


def delivery_facts(
    outcome: str, *, head: str = HEAD, remote: str | None = None, detail: str = ""
) -> dict:
    """Facts shaped like ``hive.engine.delivery.delivery_facts`` returns, for ``outcome``."""
    return {
        "base_sha": BASE,
        "head_sha": head,
        "branch": "hv/accept",
        "commits": [] if outcome == "no_delivery" else [head],
        "tracked_dirty": ["a.py"] if outcome == "uncommitted_tracked_changes" else [],
        "untracked": [],
        "remote_sha": remote if remote is not None else head,
        "remote_ref": "refs/heads/hv/accept",
        "remote_error": "",
        "attribution": [],
        "driver_exit": 0,
        "daemon_fault": False,
        "finalizer_status": None,
        "outcome": outcome,
        "detail": detail,
    }


def mint_delivery_envelope(
    outcome: str = "delivered", *, key: bytes | None = TEST_KEY, host: str = HOST, **kw
) -> dict:
    from hive.engine import delivery

    return delivery.build_envelope(
        delivery_facts(outcome, **kw), job_id=JOB_ID, repo=REPO, host=host, key=key
    )


# ---- real git graph for head classes ------------------------------------------------------------


def _git(repo: Path, *args: str) -> str:
    env = {
        "GIT_AUTHOR_NAME": "Jason Perlow",
        "GIT_AUTHOR_EMAIL": "jperlow@gmail.com",
        "GIT_COMMITTER_NAME": "Jason Perlow",
        "GIT_COMMITTER_EMAIL": "jperlow@gmail.com",
        "PATH": "/usr/bin:/bin:/usr/local/bin",
        "HOME": str(repo),
    }
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    ).stdout.strip()


def commit_file(repo: Path, rel: str, text: str, msg: str) -> str:
    path = repo / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    _git(repo, "add", "--", rel)
    _git(repo, "commit", "-q", "-m", msg)
    return _git(repo, "rev-parse", "HEAD")


def make_head_graph(root: Path) -> dict:
    """A real repo with the head relationships the gate must tell apart. Returns ``{repo, shas...}``.

    ``tip``            the delivered head T (code commit on main)
    ``verdict_child``  T + a verdict artifact only (the review's own verdict commit descending from T)
    ``code_child``     T + a code change
    ``ancestor``       the commit BEFORE T (a reviewed head that the author branch has since moved past)
    ``unrelated``      a root commit sharing no history with T
    """
    repo = Path(root) / "heads"
    repo.mkdir(parents=True)
    _git(repo, "init", "-q", "-b", "main")
    base = commit_file(repo, "README", "base\n", "base")
    tip = commit_file(repo, "src/app.py", "print(1)\n", "work")
    _git(repo, "checkout", "-q", "-b", "verdict", tip)
    verdict_child = commit_file(
        repo, ".hive/review/review-verdict-j1.json", "{}\n", "review: verdict"
    )
    _git(repo, "checkout", "-q", "-b", "code", tip)
    code_child = commit_file(repo, "src/app.py", "print(2)\n", "code on top")
    _git(repo, "checkout", "-q", "--orphan", "other")
    _git(repo, "rm", "-rqf", ".")
    unrelated = commit_file(repo, "x.txt", "x\n", "unrelated root")
    _git(repo, "checkout", "-q", "main")
    return {
        "repo": str(repo),
        "base": base,
        "tip": tip,
        "ancestor": base,
        "verdict_child": verdict_child,
        "code_child": code_child,
        "unrelated": unrelated,
    }
