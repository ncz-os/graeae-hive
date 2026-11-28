"""The review pipeline: every verifiable step engine-owned, judgement from one tool call.

    run_review(job, workdir, route, judge=..., ...) -> (status, result)

``result`` carries the same fields the bus reads from the worker's phase-1 path
(``review_evidence``, ``review_verdict``, ``head_sha``, ``remote_sha``,
``remote_verified``, ``remote_ref``, ``branch``, ``files_changed``, ``base_sha``)
plus ``review_envelope`` (signed, ``hive-review/v1``) and ``engine_outcome``.

Judges (how the verdict is obtained; the engine never trusts what they say about
the diff, only their judgement):

* :class:`ZoderJudge`  -- runs ``zoder --json review --scope branch`` and parses its JSON
* :class:`McpJudge`    -- serves the MCP tool surface on localhost, launches a reviewer
                          command with ``HIVE_REVIEW_MCP_URL`` / ``HIVE_REVIEW_MCP_TOKEN`` in
                          its environment, waits for ``submit_verdict``
* :class:`PriorJudge`  -- a verdict obtained elsewhere (phase-1 shadow mode): the engine
                          recomputes the facts, validates and signs, and verifies the ref the
                          phase-1 path pushed instead of publishing again
"""

from __future__ import annotations

import contextlib
import json
import os
import subprocess
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from hive.core import alibaba_plan
from hive.engine import envelope as env_mod
from hive.engine import gitfacts, mcp_server
from hive.engine import verdict as verdict_mod
from hive.engine.outcomes import OUTCOMES

SOURCE = "hive.engine review (deterministic pipeline, signed envelope)"
PLACEHOLDER_MODELS = frozenset({"(failed)", "unknown", "none", "", "auto"})


class JudgeTimeout(Exception):
    pass


@dataclass
class JudgeContext:
    workdir: str
    merge_base: str
    head: str
    route: str
    diff_text: str
    index: gitfacts.DiffIndex
    env: dict | None
    timeout: int
    job: dict
    stats: dict = field(default_factory=dict)


Judge = Callable[[JudgeContext], dict | None]


class ZoderJudge:
    """``zoder --json review --scope branch --base <merge-base> -m <route> --allow-paid`` on the host."""

    def __init__(self, driver: str = "zoder", extra_args: list[str] | None = None):
        self.driver = driver
        self.extra_args = list(extra_args or [])
        self.stderr_tail = ""

    def __call__(self, ctx: JudgeContext) -> dict | None:
        cmd = [
            self.driver,
            "--json",
            "review",
            "--scope",
            "branch",
            "--base",
            ctx.merge_base,
            "-m",
            ctx.route,
            "--allow-paid",
        ]
        cmd += self.extra_args
        try:
            if alibaba_plan.configured_plan_route(ctx.route, ctx.env):
                proc = alibaba_plan.run_guarded(cmd, cwd=ctx.workdir, env=ctx.env or None, timeout=ctx.timeout)
            else:
                proc = subprocess.run(
                    cmd,
                    cwd=ctx.workdir,
                    env=ctx.env or None,
                    capture_output=True,
                    text=True,
                    timeout=ctx.timeout,
                    check=False,
                )
        except alibaba_plan.PlanUnavailable:
            self.stderr_tail = "Alibaba plan slot unavailable"
            return None
        except subprocess.TimeoutExpired as exc:
            raise JudgeTimeout("zoder review timed out") from exc
        self.stderr_tail = (proc.stderr or proc.stdout or "")[-600:]
        return parse_json_tail(proc.stdout or "")


class PriorJudge:
    """A verdict already obtained (phase-1 shadow): the engine validates and signs it."""

    def __init__(self, payload: dict | None):
        self.payload = payload

    def __call__(self, ctx: JudgeContext) -> dict | None:
        return self.payload if isinstance(self.payload, dict) else None


class McpJudge:
    """Serve the MCP surface, run ``command`` with the URL and token in its env, wait for ``submit_verdict``."""

    def __init__(self, command: list[str], *, model: str | None = None):
        self.command = list(command)
        self.model = model
        self.session: mcp_server.ReviewSession | None = None
        self.proc_rc: int | None = None
        self.stderr_tail = ""

    def __call__(self, ctx: JudgeContext) -> dict | None:
        context = {
            "repo": str(ctx.job.get("repo") or ctx.job.get("project") or ""),
            "branch": ctx.job.get("head_branch"),
            "base_sha": ctx.merge_base,
            "head_sha": ctx.head,
            "diff_stats": ctx.stats,
        }
        session = mcp_server.ReviewSession(
            context=context,
            diff_text=ctx.diff_text,
            index=ctx.index,
            model=self.model or ctx.route,
        )
        self.session = session
        server, _thread, url = mcp_server.serve(session)
        try:
            env = dict(ctx.env or os.environ)
            env["HIVE_REVIEW_MCP_URL"] = url
            env["HIVE_REVIEW_MCP_TOKEN"] = session.token
            # stdout is discarded and stderr goes to a bounded temp file: a reviewer that writes more than
            # the pipe buffer before it submits must not block on an undrained pipe until the deadline
            errlog = tempfile.TemporaryFile(  # noqa: SIM115 - closed in the finally below
                mode="w+", encoding="utf-8", errors="replace"
            )
            try:
                proc = subprocess.Popen(
                    self.command,
                    cwd=ctx.workdir,
                    env=env,
                    stdout=subprocess.DEVNULL,
                    stderr=errlog,
                    text=True,
                )
            except OSError as exc:
                self.stderr_tail = f"reviewer command could not start: {exc}"
                return None
            deadline = time.monotonic() + ctx.timeout
            while True:
                if session.submitted.is_set():
                    break
                if proc.poll() is not None:
                    break
                if time.monotonic() > deadline:
                    proc.kill()
                    with contextlib.suppress(subprocess.TimeoutExpired):
                        proc.wait(timeout=30)
                    self.stderr_tail = _tail_of(errlog)
                    self.proc_rc = proc.returncode
                    raise JudgeTimeout(
                        "reviewer did not submit a verdict before the timeout"
                    )
                time.sleep(0.2)
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            self.proc_rc = proc.returncode
            self.stderr_tail = _tail_of(errlog)
        finally:
            with contextlib.suppress(Exception):
                errlog.close()
            server.shutdown()
            server.server_close()
        if session.verdict is None:
            return None
        v = session.verdict
        return {
            "verdict": v["verdict"],
            "summary": v["summary"],
            "findings": v["findings"],
            "reviewers": [{"model": v["model"], "verdict": v["verdict"]}],
            "served_models": [v["model"]],
        }


def _tail_of(handle, limit: int = 600) -> str:
    """The last ``limit`` characters of a temp log file (empty when it cannot be read)."""
    try:
        handle.seek(0, 2)
        size = handle.tell()
        handle.seek(max(0, size - 4 * limit))
        return handle.read()[-limit:]
    except (OSError, ValueError):
        return ""


def parse_json_tail(text: str) -> dict | None:
    """The last JSON object on stdout (one line), else the first-``{``..last-``}`` span."""
    for line in reversed(text.splitlines()):
        line = line.strip()
        if line.startswith("{"):
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if isinstance(value, dict):
                return value
    start, end = text.find("{"), text.rfind("}")
    if 0 <= start < end:
        try:
            value = json.loads(text[start : end + 1])
            return value if isinstance(value, dict) else None
        except ValueError:
            return None
    return None


def served_models(payload: dict) -> list[dict]:
    """What the provider said it served, per reviewer entry (never the model's own claim in prose)."""
    out = []
    for entry in payload.get("reviewers") or []:
        if not isinstance(entry, dict):
            continue
        name = str(entry.get("model") or entry.get("model_id") or "").strip()
        if name.lower() in PLACEHOLDER_MODELS or name.startswith("("):
            continue
        rec = {"model": name}
        prov = (
            entry.get("provenance") if isinstance(entry.get("provenance"), dict) else {}
        )
        for k in ("requested", "response_model", "endpoint", "provider"):
            if prov.get(k):
                rec[k] = str(prov[k])[:200]
        out.append(rec)
    return out[:12]


def _only_verdict_files(
    workdir: str, commit: str, names: list[str], env: dict | None
) -> bool:
    """Whether ``commit`` changes nothing but this job's verdict artifact(s) against its first parent."""
    step = gitfacts.git(
        workdir,
        "diff-tree",
        "--no-commit-id",
        "--name-only",
        "-r",
        f"{commit}^",
        commit,
        env=env,
    )
    if not step.ok:
        step = gitfacts.git(
            workdir,
            "diff-tree",
            "--no-commit-id",
            "--name-only",
            "-r",
            "--root",
            commit,
            env=env,
        )
    files = [ln.strip() for ln in step.out.splitlines() if ln.strip()]
    return bool(files) and all(f in names for f in files)


def _finish(
    envelope: dict, code: str, detail: str, result: dict, key: bytes | None
) -> tuple[str, dict]:
    env_mod.set_outcome(envelope, code, detail)
    if key:
        env_mod.attach_hmac(envelope, key)
    row = OUTCOMES[code]
    result["review_envelope"] = envelope
    result["engine_outcome"] = code
    if row.status != "done":
        result["failure_reason"] = row.failure_reason
        result.setdefault("error", f"{code}: {detail}"[:1200])
    return row.status, result


def run_review(
    job: dict,
    workdir: str,
    route: str,
    *,
    judge: Judge,
    host: str,
    key: bytes | None,
    verdict_paths: Callable[[str | None, str | None], list[str]],
    verdict_ref: Callable[[str | None, str | None], str],
    commit_subject: Callable[[str | None], str],
    env: dict | None = None,
    remote: str = "origin",
    timeout: int = 7200,
    publish: bool = True,
    expected_remote_head: str | None = None,
    review_record_apply: Callable[..., object] | None = None,
    reviewed_head: str | None = None,
) -> tuple[str, dict]:
    """Run one review job through the deterministic pipeline. Returns ``(status, result)``.

    ``reviewed_head`` names the commit under review when it is not the workspace HEAD (shadow
    mode: the phase-1 path has already committed its verdict artifact on top of it).
    """
    job_id = str(job.get("id") or "")
    branch = job.get("head_branch")
    base_branch = str(job.get("base_branch") or "main")
    repo = str(job.get("repo") or job.get("project") or "")
    key_id = env_mod.key_id_for(key) if key else ""
    envelope = env_mod.new_envelope(
        job_id=job_id, repo=repo, host=host, command="review", key_id=key_id
    )
    result: dict = {
        "via": "hive_worker",
        "driver": "hive.engine review",
        "review_direct": True,
        "review_engine": True,
        "reviewer_route": route,
    }

    head = (
        gitfacts.rev_sha(workdir, reviewed_head, env)
        if reviewed_head
        else gitfacts.head_sha(workdir, env)
    )
    if not head:
        env_mod.fail_section(envelope, "checkout", "cannot read HEAD")
        return _finish(
            envelope, "head_unreadable", "cannot read the reviewed head", result, key
        )
    envelope["head_sha"] = head
    gitfacts.fetch(workdir, remote, base_branch, env)
    merge_base = gitfacts.merge_base(workdir, f"{remote}/{base_branch}", env, head=head)
    if not merge_base:
        env_mod.fail_section(
            envelope, "checkout", f"no merge base with {remote}/{base_branch}"
        )
        return _finish(
            envelope,
            "no_merge_base",
            f"no merge base with {remote}/{base_branch}",
            result,
            key,
        )
    envelope["base_sha"] = merge_base
    env_mod.set_section(
        envelope,
        "checkout",
        {"head_sha": head, "merge_base": merge_base, "base_branch": base_branch},
    )
    # result.base_sha is the REVIEWED head on purpose: for a read-only review child the bus reads the code it
    # covered from ``base_sha`` (hive.review_verdict.reviewed_head_of_artifact_child), exactly as the phase-1
    # path reports it; the merge base lives in ``merge_base`` and in the envelope's own ``base_sha``.
    result.update(base_sha=head, reviewed_head=head, merge_base=merge_base)

    diff = gitfacts.diff_bytes(workdir, merge_base, head, env)
    if not diff.ok:
        env_mod.fail_section(envelope, "diff", diff.stderr_tail)
        return _finish(
            envelope,
            "diff_failed",
            f"git diff {merge_base[:12]}..{head[:12]} failed: {diff.stderr_tail}",
            result,
            key,
        )
    if not diff.out.strip():
        env_mod.set_section(
            envelope,
            "diff_stats",
            {"file_count": 0, "added": 0, "removed": 0, "files": []},
        )
        result["error"] = (
            "review incomplete: no review chunks were generated (empty diff)"
        )
        return _finish(
            envelope,
            "empty_diff",
            "no changes between the merge base and the head",
            result,
            key,
        )
    envelope["diff_sha256"] = gitfacts.diff_sha256(diff.out)
    stats = gitfacts.diff_stats(workdir, merge_base, head, env)
    index = gitfacts.index_diff(diff.out)
    chunks = mcp_server.chunk_diff(diff.out)
    env_mod.set_section(envelope, "diff_stats", stats)
    env_mod.set_section(
        envelope,
        "chunks",
        {"count": len(chunks), "lines_per_chunk": mcp_server.CHUNK_LINES},
    )

    ctx = JudgeContext(
        workdir=workdir,
        merge_base=merge_base,
        head=head,
        route=route,
        diff_text=diff.out,
        index=index,
        env=env,
        timeout=timeout,
        job=job,
        stats=stats,
    )
    try:
        payload = judge(ctx)
    except JudgeTimeout as exc:
        env_mod.fail_section(envelope, "verdict", str(exc))
        return _finish(envelope, "reviewer_timeout", str(exc), result, key)
    tail = getattr(judge, "stderr_tail", "") or ""
    if payload is None:
        env_mod.fail_section(envelope, "verdict", "no structured verdict")
        result["error"] = ("reviewer_unavailable: no structured verdict; " + tail)[
            :1200
        ]
        return _finish(
            envelope,
            "reviewer_unavailable",
            "the reviewer returned no structured verdict",
            result,
            key,
        )
    result["review_evidence"] = dict(payload)
    try:
        verdict = verdict_mod.normalize(payload, route=route)
    except verdict_mod.VerdictError as exc:
        env_mod.fail_section(envelope, "verdict", str(exc))
        result["error"] = f"reviewer_unavailable: {exc}"
        return _finish(envelope, "verdict_schema_invalid", str(exc), result, key)
    location = verdict_mod.locate(verdict["findings"], index)
    env_mod.set_section(
        envelope,
        "findings_located",
        {
            "located": location["located_count"],
            "unlocated": location["unlocated_count"],
            "unlocated_findings": [
                {
                    "file": f.get("file"),
                    "line": f.get("line"),
                    "severity": f.get("severity"),
                }
                for f in location["unlocated"][:20]
            ],
        },
    )
    env_mod.set_section(
        envelope,
        "served_models",
        served_models(payload) or [{"model": verdict["model"], "source": "route"}],
    )
    fabricated = verdict_mod.blocking_unlocated(location)
    if fabricated:
        env_mod.fail_section(
            envelope,
            "verdict",
            f"{len(fabricated)} blocking finding(s) cite code outside the diff",
        )
        result["error"] = (
            "review_fabricated: blocking findings cite files or lines the diff does not touch"
        )
        return _finish(
            envelope,
            "findings_unlocated",
            f"{len(fabricated)} blocking finding(s) outside the diff",
            result,
            key,
        )
    kept = [f for f in location["located"]]
    verdict = dict(
        verdict, findings=[{k: v for k, v in f.items() if k != "located"} for f in kept]
    )
    env_mod.set_section(
        envelope,
        "verdict",
        {
            "verdict": verdict["verdict"],
            "model": verdict["model"],
            "summary": verdict["summary"][:600],
            "findings": len(verdict["findings"]),
        },
        source="reviewer",
    )

    names = verdict_paths(branch, job_id)
    ref = verdict_ref(branch, job_id)
    evidence = dict(payload)
    if not [
        r
        for r in (evidence.get("reviewers") or [])
        if isinstance(r, dict) and verdict_mod.named_model(r.get("model"))
    ]:
        evidence["reviewers"] = verdict["reviewers"]
    evidence["head_sha"] = head
    result.update(
        review_evidence=evidence,
        review_verdict=verdict["verdict"],
        remote_ref=ref,
        branch=ref,
        files_changed=[names[0]],
        cost_usd=payload.get("cost_usd"),
    )

    if not publish:
        remote_sha, step = gitfacts.remote_sha(workdir, remote, ref, env)
        expect = expected_remote_head or ""
        verified = bool(remote_sha) and (not expect or remote_sha == expect)
        env_mod.set_section(
            envelope,
            "publish",
            {
                "ref": ref,
                "remote_sha": remote_sha,
                "expected": expect,
                "verified": verified,
                "mode": "verify_only",
            },
        )
        result.update(
            head_sha=expect or remote_sha or head,
            remote_sha=remote_sha,
            remote_verified=verified,
        )
        if review_record_apply:
            review_record_apply(result, launched=route)
        if not verified:
            return _finish(
                envelope,
                "remote_sha_mismatch",
                f"{ref}: remote {str(remote_sha)[:12]} != expected {expect[:12]}: {step.stderr_tail}",
                result,
                key,
            )
        return _finish(envelope, "done", "verdict verified on the remote", result, key)

    target = Path(workdir) / names[0]
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(
            json.dumps(
                verdict_mod.artifact(
                    job_id=job_id,
                    branch=branch,
                    verdict=verdict,
                    reviewed_head=head,
                    source=SOURCE,
                ),
                indent=1,
                sort_keys=True,
            )
            + "\n",
            encoding="utf-8",
        )
    except OSError as exc:
        env_mod.fail_section(envelope, "publish", f"write: {exc}")
        return _finish(
            envelope,
            "verdict_write_failed",
            f"cannot write {names[0]}: {exc}",
            result,
            key,
        )
    add = gitfacts.git(workdir, "add", "-f", "--", names[0], env=env)
    commit = (
        gitfacts.git(
            workdir,
            "commit",
            "-q",
            "-m",
            commit_subject(branch),
            "--",
            names[0],
            env=env,
        )
        if add.ok
        else add
    )
    if not add.ok or not commit.ok:
        step = add if not add.ok else commit
        env_mod.fail_section(
            envelope,
            "publish",
            f"{'add' if not add.ok else 'commit'}: {step.stderr_tail}",
        )
        return _finish(
            envelope,
            "verdict_commit_failed",
            f"git {'add' if not add.ok else 'commit'} of the verdict artifact failed: {step.stderr_tail}",
            result,
            key,
        )
    commit_sha = gitfacts.head_sha(workdir, env) or ""
    pushed = gitfacts.push(workdir, remote, f"HEAD:refs/heads/{ref}", env)
    replaced = False
    if not pushed.ok and gitfacts.classify_push_error(pushed.err) == "non_fast_forward":
        # the review ref is this job's own; an earlier attempt of the SAME job left its artifact there. Replace it only
        # when that commit holds nothing but this job's verdict file(s) (checked from the fetched object), with a lease.
        existing, _ = gitfacts.remote_sha(workdir, remote, ref, env)
        if (
            existing
            and gitfacts.fetch(workdir, remote, f"refs/heads/{ref}", env).ok
            and _only_verdict_files(workdir, existing, names, env)
        ):
            pushed = gitfacts.push(
                workdir, remote, f"HEAD:refs/heads/{ref}", env, lease=existing
            )
            replaced = pushed.ok
    remote_sha, _ = gitfacts.remote_sha(workdir, remote, ref, env)
    verified = bool(remote_sha) and remote_sha == commit_sha
    env_mod.set_section(
        envelope,
        "publish",
        {
            "ref": ref,
            "commit": commit_sha,
            "remote_sha": remote_sha,
            "verified": verified,
            "replaced_previous": replaced,
            "push_rc": pushed.rc,
            "push_error": pushed.stderr_tail if not pushed.ok else "",
        },
    )
    result.update(head_sha=commit_sha, remote_sha=remote_sha, remote_verified=verified)
    if review_record_apply:
        review_record_apply(result, launched=route)
    if not pushed.ok:
        return _finish(
            envelope,
            "verdict_push_rejected",
            f"push to {ref} refused ({gitfacts.classify_push_error(pushed.err)}): {pushed.stderr_tail}",
            result,
            key,
        )
    if not verified:
        return _finish(
            envelope,
            "remote_sha_mismatch",
            f"{ref}: remote {str(remote_sha)[:12]} != pushed {commit_sha[:12]}",
            result,
            key,
        )
    return _finish(
        envelope,
        "verdict_ref_replaced" if replaced else "done",
        "verdict published and verified on the remote",
        result,
        key,
    )
