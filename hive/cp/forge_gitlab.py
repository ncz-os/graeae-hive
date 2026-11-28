"""GitLab merge adapter and ARGONAS mirror for the merge train (logjam 8).

Operator decision: GitLab is PRIMARY, every candidate is pushed and merged
there through the GitLab REST API; ARGONAS (an ssh git remote) is a backup
mirror that follows GitLab; a private repo listed in ``ForgeConfig.exempt``
(fleet-ops) stays ARGONAS-only and never reaches GitLab.

The adapter talks to the world only through the ports in
``hive.cp.forge_ports``; the gate chain, the never-force choke point and the
drift table live in ``hive.cp.forge_gates``. It runs in one of three modes,
defaulting to ``off``: ``off`` does nothing, ``dry_run`` runs every read and
every gate and records what it would do, ``live`` writes. The mode is injected
by the loop runner (which owns the ``HIVE_LOOP_MERGE_TRAIN_MODE`` switch);
this module reads no environment. Decisions go to the ``decisions`` table from
``hive.cp.lifecycle`` through ``sqlite_decision_sink``.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from hive.cp.forge_gates import (
    check_attribution,
    check_authors,
    classify_drift,
    gate_summary,
    push_to_forge,
    run_gate_chain,
    validate_refspecs,
)
from hive.cp.forge_ports import (
    Clock,
    Decision,
    DecisionSink,
    ForgeConfig,
    GatePort,
    GateResult,
    GitResult,
    GitRunner,
    HttpClient,
    HttpResponse,
    Outcome,
    Project,
)

__all__ = [
    "LOOP",
    "Decision",
    "ForgeAdapter",
    "ForgeConfig",
    "GateResult",
    "GitResult",
    "HttpResponse",
    "Outcome",
    "Project",
    "check_attribution",
    "check_authors",
    "classify_drift",
    "sqlite_decision_sink",
    "validate_refspecs",
]

LOOP = "merge_train"


def sqlite_decision_sink(connection: sqlite3.Connection) -> DecisionSink:
    """A sink that inserts into the ``decisions`` table created by ``hive.cp.lifecycle``."""

    def sink(decision: Decision) -> None:
        connection.execute(
            "INSERT INTO decisions (id, job_id, loop, rule, action, tier, mode, inputs_json, outcome_json, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                decision.id,
                decision.job_id,
                decision.loop,
                decision.rule,
                decision.action,
                decision.tier,
                decision.mode,
                json.dumps(decision.inputs, sort_keys=True),
                json.dumps(decision.outcome, sort_keys=True),
                decision.created_at,
            ),
        )
        connection.commit()

    return sink


class ForgeAdapter:
    def __init__(
        self,
        config: ForgeConfig,
        *,
        http: HttpClient,
        git: GitRunner,
        clock: Clock,
        decisions: DecisionSink,
        secret_gate: GatePort,
        scrub_rules: GatePort,
    ) -> None:
        self.config = config
        self.http = http
        self.git = git
        self.clock = clock
        self.decisions = decisions
        self.secret_gate = secret_gate
        self.scrub_rules = scrub_rules

    # -- helpers -----------------------------------------------------------

    @property
    def off(self) -> bool:
        return self.config.mode == "off"

    @property
    def live(self) -> bool:
        return self.config.mode == "live"

    def _record(
        self,
        job_id: str | None,
        rule: str,
        action: str,
        tier: str,
        inputs: Mapping[str, Any],
        outcome: Mapping[str, Any] | None = None,
    ) -> Decision:
        decision = Decision(
            id=uuid.uuid4().hex,
            job_id=job_id,
            loop=LOOP,
            rule=rule,
            action=action,
            tier=tier,
            mode=self.config.mode,
            inputs=dict(inputs),
            outcome=dict(outcome or {}),
            created_at=self.clock(),
        )
        self.decisions(decision)
        return decision

    def _exempt(self, project: Project, job_id: str | None, operation: str) -> Outcome | None:
        if project.name not in self.config.exempt:
            return None
        self._record(job_id, "exempt_repo", "skip", "auto", {"project": project.name, "operation": operation})
        return Outcome("exempt", f"{project.name} is ARGONAS-only and never goes to GitLab")

    # -- (3) the choke point -------------------------------------------------

    def push_to_forge(
        self, project: Project, remote: str, refspecs: Sequence[str], job_id: str | None = None
    ) -> Outcome:
        """Every outward push of this adapter goes through ``forge_gates.push_to_forge``; this binds the recorder."""

        def record(rule, action, tier, inputs, outcome):
            return self._record(job_id, rule, action, tier, inputs, outcome)

        return push_to_forge(self.git, self.config, project, remote, refspecs, record=record)

    # -- (2) gate chain + candidate push -----------------------------------

    def push_candidate(
        self, project: Project, branch: str, job_id: str | None = None, base: str | None = None
    ) -> Outcome:
        """Run the mandatory gate chain, then push the candidate branch to GitLab through the choke point."""
        if self.off:
            return Outcome("off")
        exempt = self._exempt(project, job_id, "push_candidate")
        if exempt:
            return exempt
        base = base or f"refs/remotes/{self.config.gitlab_remote}/{project.default_branch}"
        rev_range = f"{base}..refs/heads/{branch}"
        results = run_gate_chain(
            self.git,
            project.git_dir,
            rev_range,
            secret_gate=self.secret_gate,
            scrub_rules=self.scrub_rules,
            allowed_emails=self.config.allowed_author_emails,
        )
        names = [r.name for r in results if not r.clean]
        report = gate_summary(results)
        inputs = {"project": project.name, "branch": branch, "rev_range": rev_range}
        if names:
            self._record(
                job_id, "gate_failed", "block_push", "auto", {**inputs, "failed_gates": names}, {"gates": report}
            )
            return Outcome("blocked", f"gate(s) failed: {', '.join(names)}", {"failed_gates": names, "gates": report})
        refspec = f"refs/heads/{branch}:refs/heads/{branch}"
        pushed = self.push_to_forge(project, self.config.gitlab_remote, [refspec], job_id=job_id)
        if pushed.status in {"pushed", "dry_run"}:
            outcome = {"status": pushed.status, "command": pushed.details.get("command"), "gates": report}
            self._record(job_id, "push_candidate", "push_gitlab", "auto", inputs, outcome)
        return Outcome(pushed.status, pushed.reason, {**pushed.details, "gates": report})

    # -- (1) merge via the GitLab API --------------------------------------

    def _get(self, path: str, params: Mapping[str, Any] | None = None) -> HttpResponse:
        try:
            return self.http.request("GET", path, params=params)
        except Exception as exc:  # noqa: BLE001 - any transport failure becomes a 599
            return HttpResponse(599, {"error": str(exc) or type(exc).__name__})

    def _mutate(self, method: str, path: str, body: Mapping[str, Any]) -> HttpResponse:
        try:
            return self.http.request(method, path, json=body)
        except Exception as exc:  # noqa: BLE001 - any transport failure becomes a 599
            return HttpResponse(599, {"error": str(exc) or type(exc).__name__})

    def merge_candidate(self, project: Project, branch: str, target: str, job_id: str | None = None) -> Outcome:
        """Open or find the MR, require a green pipeline where the project has CI, merge without squash.

        GitLab has no endpoint that moves a protected branch directly; a
        fast-forward of the target is the merge of the MR under the project's
        ``merge_method``, and the returned sha is the merge commit or, for a
        fast-forward, the head sha.
        """
        if self.off:
            return Outcome("off")
        exempt = self._exempt(project, job_id, "merge_candidate")
        if exempt:
            return exempt
        inputs: dict[str, Any] = {"project": project.name, "branch": branch, "target": target}
        base = f"/projects/{project.api_id}"

        def failed(reason: str, response: HttpResponse) -> Outcome:
            if response.status_code == 599:
                reason = "transport_error"
            outcome = {"reason": reason, "http_status": response.status_code}
            self._record(job_id, "merge_failed", "report", "auto", inputs, outcome)
            return Outcome("failed", reason, {"http_status": response.status_code, "body": response.body})

        def dry_run(reason: str, **details: Any) -> Outcome:
            self._record(job_id, "merge_candidate", "merge_gitlab", "auto", inputs, {"status": "dry_run", **details})
            return Outcome("dry_run", reason, details)

        info = self._get(base)
        if info.status_code != 200 or not isinstance(info.body, Mapping):
            return failed("project_lookup_failed", info)
        has_ci = bool(info.body.get("jobs_enabled", True))

        query = {"source_branch": branch, "target_branch": target, "state": "opened"}
        listed = self._get(f"{base}/merge_requests", query)
        if listed.status_code != 200 or not isinstance(listed.body, list):
            return failed("merge_request_lookup_failed", listed)
        mr: Mapping[str, Any] | None = listed.body[0] if listed.body else None
        created = False
        if mr is None:
            if not self.live:
                return dry_run("would open a merge request and merge it", would_create_mr=True, has_ci=has_ci)
            body = {"source_branch": branch, "target_branch": target, "title": f"{branch} -> {target}"}
            opened = self._mutate(
                "POST", f"{base}/merge_requests", {**body, "squash": False, "remove_source_branch": False}
            )
            if opened.status_code not in (200, 201) or not isinstance(opened.body, Mapping):
                return failed("merge_request_create_failed", opened)
            mr, created = opened.body, True
        iid = mr.get("iid")
        inputs["mr_iid"] = iid
        fresh = self._get(f"{base}/merge_requests/{iid}")
        if fresh.status_code == 200 and isinstance(fresh.body, Mapping):
            mr = fresh.body
        head_sha = mr.get("sha")

        pipeline = mr.get("head_pipeline") if isinstance(mr.get("head_pipeline"), Mapping) else None
        pipeline_status = pipeline.get("status") if pipeline else None
        if has_ci and pipeline_status != "success":
            reason = "pipeline_missing" if pipeline_status is None else f"pipeline_{pipeline_status}"
            self._record(
                job_id,
                "merge_refused",
                "wait",
                "auto",
                {**inputs, "pipeline_status": pipeline_status},
                {"reason": reason},
            )
            return Outcome("refused", reason, {"mr_iid": iid, "pipeline_status": pipeline_status, "head_sha": head_sha})

        if not self.live:
            return dry_run("would merge", mr_iid=iid, head_sha=head_sha, created_mr=created)
        merge_body = {"squash": False, "should_remove_source_branch": False, "sha": head_sha}
        merged = self._mutate("PUT", f"{base}/merge_requests/{iid}/merge", merge_body)
        if merged.status_code != 200 or not isinstance(merged.body, Mapping):
            return failed("merge_rejected_by_gitlab", merged)
        merge_sha = merged.body.get("merge_commit_sha") or merged.body.get("sha") or head_sha
        details = {"merge_sha": merge_sha, "mr_iid": iid, "head_sha": head_sha, "created_mr": created}
        self._record(
            job_id, "merge_candidate", "merge_gitlab", "auto", inputs, {"merge_sha": merge_sha, "created_mr": created}
        )
        return Outcome("merged", "", details)

    # -- (4) the mirror and its drift guard ---------------------------------

    def _tracking_sha(self, project: Project, remote: str, branch: str) -> str | None:
        ref = f"refs/remotes/{remote}/{branch}^{{commit}}"
        result = self.git.run(["rev-parse", "--verify", "-q", ref], project.git_dir)
        sha = result.stdout.strip()
        return sha if result.returncode == 0 and sha else None

    def _count(self, project: Project, spec: str) -> int:
        result = self.git.run(["rev-list", "--count", spec], project.git_dir)
        try:
            return int(result.stdout.strip() or 0)
        except ValueError:
            return 0

    def _drift_counts(self, project: Project, gitlab_sha: str, argonas_sha: str | None) -> tuple[bool, int, int]:
        """(related, commits only on ARGONAS, commits only on GitLab) for one branch."""
        if argonas_sha is None:
            return True, 0, self._count(project, gitlab_sha)
        if argonas_sha == gitlab_sha:
            return True, 0, 0
        base = self.git.run(["merge-base", argonas_sha, gitlab_sha], project.git_dir)
        related = base.returncode == 0 and bool(base.stdout.strip())
        counted = self.git.run(
            ["rev-list", "--left-right", "--count", f"{argonas_sha}...{gitlab_sha}"], project.git_dir
        )
        parts = counted.stdout.split()
        if counted.returncode == 0 and len(parts) == 2 and all(p.isdigit() for p in parts):
            return related, int(parts[0]), int(parts[1])
        return related, self._count(project, argonas_sha), self._count(project, gitlab_sha)

    def mirror_to_backup(self, project: Project, branch: str | None = None, job_id: str | None = None) -> Outcome:
        """Fast-forward ARGONAS to GitLab's sha; when ARGONAS is ahead, diverged or unrelated, record drift, do not push."""
        if self.off:
            return Outcome("off")
        exempt = self._exempt(project, job_id, "mirror_to_backup")
        if exempt:
            return exempt
        branch = branch or project.default_branch
        gitlab, argonas = self.config.gitlab_remote, self.config.backup_remote
        for remote in (gitlab, argonas):
            refspec = f"+refs/heads/{branch}:refs/remotes/{remote}/{branch}"
            self.git.run(["fetch", "--no-tags", remote, refspec], project.git_dir)
        gitlab_sha = self._tracking_sha(project, gitlab, branch)
        argonas_sha = self._tracking_sha(project, argonas, branch)
        if gitlab_sha is None:
            return Outcome("refused", f"{gitlab} has no branch {branch!r}; nothing to mirror", {"branch": branch})
        related, argonas_only, gitlab_only = self._drift_counts(project, gitlab_sha, argonas_sha)
        classification = classify_drift(
            gitlab_sha, argonas_sha, argonas_only=argonas_only, gitlab_only=gitlab_only, related=related
        )
        inputs = {
            "project": project.name,
            "branch": branch,
            "classification": classification,
            "gitlab_sha": gitlab_sha,
            "argonas_sha": argonas_sha,
            "argonas_only": argonas_only,
            "gitlab_only": gitlab_only,
        }
        if classification == "in_sync":
            return Outcome("in_sync", "", inputs)
        if classification != "argonas_behind":
            self._record(job_id, "forge_drift", "ask_human", "approval", inputs, {"pushed": False})
            return Outcome("drift", f"{argonas} is {classification} on {branch}; not pushed", inputs)
        pushed = self.push_to_forge(project, argonas, [f"{gitlab_sha}:refs/heads/{branch}"], job_id=job_id)
        details = {**inputs, **pushed.details}
        if pushed.status not in {"pushed", "dry_run"}:
            return Outcome(pushed.status, pushed.reason, details)
        outcome = {"status": pushed.status, "command": pushed.details.get("command")}
        self._record(job_id, "mirror_backup", "push_backup", "auto", inputs, outcome)
        return Outcome("mirrored" if pushed.status == "pushed" else "dry_run", pushed.reason, details)

    # -- the whole landing ----------------------------------------------------

    def land(self, project: Project, branch: str, target: str, job_id: str | None = None) -> Outcome:
        """Push through the gates, merge on GitLab, then mirror the target to ARGONAS."""
        if self.off:
            return Outcome("off")
        exempt = self._exempt(project, job_id, "land")
        if exempt:
            return exempt
        base = f"refs/remotes/{self.config.gitlab_remote}/{target}"
        pushed = self.push_candidate(project, branch, job_id=job_id, base=base)
        if pushed.status not in {"pushed", "dry_run"}:
            return pushed
        merged = self.merge_candidate(project, branch, target, job_id=job_id)
        if merged.status not in {"merged", "dry_run"}:
            return merged
        mirrored = self.mirror_to_backup(project, target, job_id=job_id)
        details = {**merged.details, "mirror": mirrored.details, "mirror_status": mirrored.status}
        if mirrored.status in {"mirrored", "in_sync"} and merged.status == "merged":
            return Outcome("landed", "", details)
        if mirrored.status == "drift":
            return Outcome("drift", mirrored.reason, details)
        if "dry_run" in {merged.status, mirrored.status}:
            return Outcome("dry_run", "would land", details)
        return Outcome(mirrored.status, mirrored.reason, details)
