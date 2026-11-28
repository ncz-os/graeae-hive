"""CLI: ``python3 -m hive.engine <keygen|key-id|verify|review|delivery|selftest|gate-report|sign-review>`` (also the container entrypoint)."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from hive.engine import ENGINE_VERSION
from hive.engine import delivery as delivery_mod
from hive.engine import envelope as env_mod
from hive.engine import review as review_mod


def _host(args) -> str:
    import socket

    return args.host or os.environ.get("AGENT_HOST") or socket.gethostname().split(".")[0]


def cmd_keygen(args) -> int:
    path, key_id = env_mod.ensure_host_key(args.path)
    print(json.dumps({"path": str(path), "key_id": key_id}))
    return 0


def cmd_key_id(args) -> int:
    print(env_mod.key_id_for(env_mod.load_key(args.path or env_mod.default_key_path())))
    return 0


def cmd_verify(args) -> int:
    envelope = json.loads(Path(args.envelope).read_text())
    if args.keys_dir:
        answer = env_mod.verify_with_keys(envelope, env_mod.load_keys_dir(args.keys_dir), expect_head=args.head)
    else:
        key = env_mod.load_key(args.key or env_mod.default_key_path())
        try:
            env_mod.validate(envelope, key, expect_head=args.head)
            answer = {"signed": True, "valid": True, "reason": "ok"}
        except env_mod.EnvelopeError as exc:
            answer = {
                "signed": bool(envelope.get(env_mod.RESULT_FIELD, {}).get("hmac")),
                "valid": False,
                "reason": str(exc),
            }
    print(json.dumps(answer, sort_keys=True))
    return 0 if answer["valid"] else 3


def _paths_and_refs():
    # the same names the worker and the bus use (hive/review_queue.py); imported lazily so a container with only
    # hive/engine on board still runs when given explicit --verdict-path/--verdict-ref
    try:
        from hive import review_queue

        return review_queue.review_verdict_paths, review_queue.review_verdict_ref
    except Exception:  # noqa: BLE001
        return None, None


def cmd_review(args) -> int:
    job = json.loads(Path(args.job).read_text())
    key = env_mod.load_key(args.key or env_mod.default_key_path()) if not args.unsigned else None
    paths_fn, ref_fn = _paths_and_refs()
    if args.verdict_path and args.verdict_ref:

        def paths_fn(_branch, _job_id):
            return [args.verdict_path]

        def ref_fn(_branch, _job_id):
            return args.verdict_ref

    if paths_fn is None or ref_fn is None:
        print(
            "review: need --verdict-path and --verdict-ref (hive.review_queue not importable)",
            file=sys.stderr,
        )
        return 2
    if args.judge == "zoder":
        judge = review_mod.ZoderJudge(args.driver or "zoder")
    elif args.judge.startswith("mcp:"):
        judge = review_mod.McpJudge(args.judge[4:].split(), model=args.route)
    elif args.judge.startswith("prior:"):
        judge = review_mod.PriorJudge(json.loads(Path(args.judge[6:]).read_text()))
    else:
        print(f"review: unknown judge {args.judge!r}", file=sys.stderr)
        return 2
    status, result = review_mod.run_review(
        job,
        args.workdir,
        args.route,
        judge=judge,
        host=_host(args),
        key=key,
        verdict_paths=paths_fn,
        verdict_ref=ref_fn,
        commit_subject=lambda b: f"review({str(b or '')[:50]}): verdict artifact",
        env=dict(os.environ),
        timeout=args.timeout,
        publish=not args.no_publish,
    )
    print(json.dumps({"status": status, "result": result}, sort_keys=True, default=str))
    return 0 if status == "done" else 1


def cmd_delivery(args) -> int:
    key = env_mod.load_key(args.key or env_mod.default_key_path()) if not args.unsigned else None
    facts = delivery_mod.delivery_facts(
        args.workdir,
        args.base,
        branch=args.branch,
        env=dict(os.environ),
        author_email=args.author_email,
        driver_exit=args.driver_exit,
        driver_tail=args.driver_tail or "",
    )
    envelope = delivery_mod.build_envelope(
        facts, job_id=args.job_id or "", repo=args.repo or "", host=_host(args), key=key
    )
    print(json.dumps({"facts": facts, "envelope": envelope}, sort_keys=True, default=str))
    return 0 if facts["outcome"] in ("delivered", "daemon_fault") else 1


def cmd_gate_report(args) -> int:
    """Projected reject rate per enforce scope (no setting changes): see ``hive.engine.gate_report``."""
    import time

    from hive.engine import bus_gate, gate_report

    notes: list[str] = []
    if args.jobs_json:
        data = json.loads(Path(args.jobs_json).read_text())
        rows, notes = gate_report.rows_from_jobs(data.get("jobs", []) if isinstance(data, dict) else data)
    else:
        decisions = Path(args.decisions) if args.decisions else bus_gate.decisions_path(stats_path=args.stats)
        since = time.time() - args.hours * 3600 if args.hours else None
        rows = gate_report.load_decisions(decisions, since=since) if decisions else []
        if rows:
            notes = [f"decision log {decisions}: {len(rows)} reviews, one per review child"]
        else:
            stats_file = Path(args.stats or bus_gate.os.environ.get(bus_gate.STATS_ENV) or bus_gate.DEFAULT_STATS)
            try:
                stats = json.loads(stats_file.read_text())
            except (OSError, ValueError) as exc:
                print(f"gate-report: no decision log rows and cannot read {stats_file}: {exc}", file=sys.stderr)
                return 2
            rows, notes = gate_report.rows_from_stats(stats if isinstance(stats, dict) else {})
    extra = []
    for spec in args.scope or []:
        name, _, rest = spec.partition("=")
        sources, _, classes = rest.partition(";classes=")
        extra.append((name or "custom", sources or None, classes or None))
    rep = gate_report.report(
        rows,
        notes=notes,
        comment_policy=args.comment_policy,
        signing_hosts=[h for h in args.signing_hosts.split(",") if h],
        threshold_pct=args.threshold,
        extra_scopes=extra,
    )
    print(json.dumps(rep, sort_keys=True) if args.json else gate_report.render(rep))
    return 0


def cmd_sign_review(args) -> int:
    """Sign a review a non-engine submitter ran (seat daemon, script): prints the envelope JSON."""
    from hive.engine import bus_sign

    key = env_mod.load_key(args.key) if args.key else bus_sign.load_source_key(args.source)
    envelope = bus_sign.sign_review(
        job_id=args.job_id,
        repo=args.repo,
        source=args.source,
        key=key,
        head_sha=args.head,
        verdict=args.verdict,
        model=args.model,
        base_sha=args.base or "",
        summary=args.summary or "",
        findings=args.findings,
    )
    print(json.dumps(envelope, sort_keys=True))
    return 0


def cmd_selftest(args) -> int:
    from hive.engine import selftest

    report = selftest.run()
    print(json.dumps(report, sort_keys=True))
    return 0 if report["selftest"] == "ok" else 1


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="hive.engine", description=f"hive review/delivery engine {ENGINE_VERSION}")
    p.add_argument(
        "--host",
        help="host name recorded in envelopes (default: AGENT_HOST or the hostname)",
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    k = sub.add_parser("keygen", help="create the host signing key if absent (0600, 32 random bytes)")
    k.add_argument("--path")
    k.set_defaults(fn=cmd_keygen)
    ki = sub.add_parser("key-id", help="print the public key id of the host key")
    ki.add_argument("--path")
    ki.set_defaults(fn=cmd_key_id)
    v = sub.add_parser("verify", help="verify an envelope file")
    v.add_argument("envelope")
    v.add_argument("--key")
    v.add_argument("--keys-dir")
    v.add_argument("--head")
    v.set_defaults(fn=cmd_verify)
    r = sub.add_parser("review", help="run the review pipeline on a workspace")
    r.add_argument("--job", required=True, help="job JSON (id, repo, head_branch, base_branch)")
    r.add_argument("--workdir", required=True)
    r.add_argument("--route", required=True)
    r.add_argument(
        "--judge",
        default="zoder",
        help="zoder | mcp:<command...> | prior:<verdict.json>",
    )
    r.add_argument("--driver")
    r.add_argument("--key")
    r.add_argument("--unsigned", action="store_true")
    r.add_argument("--no-publish", action="store_true")
    r.add_argument("--timeout", type=int, default=7200)
    r.add_argument("--verdict-path")
    r.add_argument("--verdict-ref")
    r.set_defaults(fn=cmd_review)
    d = sub.add_parser("delivery", help="delivery gate facts for an authoring workspace")
    d.add_argument("--workdir", required=True)
    d.add_argument("--base", required=True)
    d.add_argument("--branch")
    d.add_argument("--job-id")
    d.add_argument("--repo")
    d.add_argument("--author-email")
    d.add_argument("--driver-exit", type=int)
    d.add_argument("--driver-tail")
    d.add_argument("--key")
    d.add_argument("--unsigned", action="store_true")
    d.set_defaults(fn=cmd_delivery)
    gr = sub.add_parser("gate-report", help="projected reject rate per enforce scope (read-only)")
    gr.add_argument("--decisions", help="decision log (default: beside the stats file)")
    gr.add_argument("--stats", help="stats file (default HIVE_ENGINE_GATE_STATS)")
    gr.add_argument("--jobs-json", help="a /v1/jobs listing instead of the tally (structure only, no signatures)")
    gr.add_argument("--hours", type=float, default=24.0, help="decision-log window (0 = all)")
    gr.add_argument("--comment-policy", choices=("refuse", "accept", "engine"), default="accept")
    gr.add_argument("--signing-hosts", default="achilles,typhon,hydra,ultra")
    gr.add_argument("--threshold", type=float, default=2.0, help="advance when excess refusals are below this %%")
    gr.add_argument("--scope", action="append", help="name=<sources>[;classes=<classes>] (repeatable)")
    gr.add_argument("--json", action="store_true")
    gr.set_defaults(fn=cmd_gate_report)
    sr = sub.add_parser("sign-review", help="sign a review a non-engine submitter ran (hive-review/v1, per-source key)")
    sr.add_argument("--source", required=True, help="envelope host and key file stem, e.g. seat-agy")
    sr.add_argument("--key", help="key file (default $HIVE_ENGINE_SOURCE_KEYS_DIR/<source>.key)")
    sr.add_argument("--job-id", required=True)
    sr.add_argument("--repo", required=True)
    sr.add_argument("--head", required=True, help="the commit the reviewer was shown")
    sr.add_argument("--verdict", required=True)
    sr.add_argument("--model", required=True)
    sr.add_argument("--base")
    sr.add_argument("--summary")
    sr.add_argument("--findings", type=int, default=0)
    sr.set_defaults(fn=cmd_sign_review)
    st = sub.add_parser("selftest", help="offline image check: sign/validate, git, the verification table")
    st.set_defaults(fn=cmd_selftest)
    args = p.parse_args(argv)
    try:
        return args.fn(args)
    except env_mod.EnvelopeError as exc:
        print(f"hive.engine: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
