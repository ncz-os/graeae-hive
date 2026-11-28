"""Gate chain, never-force choke point and drift classification for the forge adapter.

The gate chain runs BEFORE any push to a public forge: secret gate (port),
public-scrub rules (port), AI-attribution check on the commit messages and an
author check. ``push_to_forge`` is the ONE function through which every
outward push goes; it refuses force flags, ``+`` refspecs, ``--mirror``,
deletions, refs outside ``refs/heads/`` and ``refs/tags/``, non-fast-forward
updates and remotes that are neither the GitLab remote nor the backup remote.
``classify_drift`` is the logjam 8 table (in_sync / argonas_behind /
gitlab_behind / diverged / unrelated).
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable, Sequence
from typing import Any
from urllib.parse import urlsplit

from hive.cp.forge_ports import (
    Commit,
    ForgeConfig,
    GateError,
    GatePort,
    GateResult,
    GitRunner,
    Outcome,
    Project,
    Recorder,
)

DRIFT_CLASSES = ("in_sync", "argonas_behind", "gitlab_behind", "diverged", "unrelated")

#: Hosts that are public forges. The backup remote may never resolve to one.
PUBLIC_FORGE_HOSTS = frozenset({"gitlab", "gitlab.com", "github", "github.com", "codeberg.org", "bitbucket.org"})

#: Push options that are never allowed, matched as whole tokens on the final argv.
FORBIDDEN_PUSH_TOKENS = frozenset(
    {"--force", "-f", "--force-with-lease", "--mirror", "--all", "--delete", "--prune", "--tags"}
)

ALLOWED_REF_PREFIXES = ("refs/heads/", "refs/tags/")

#: Substrings that identify an AI tool in a Co-Authored-By value or an author identity.
AI_IDENTITY_MARKERS = (
    "claude",
    "anthropic",
    "copilot",
    "chatgpt",
    "openai",
    "codex",
    "gemini",
    "cursor",
    "devin",
    "aider",
    "windsurf",
    "gpt",
)

_COAUTHOR_RE = re.compile(r"^\s*co[-\s]?authored[-\s]by\s*:\s*(?P<value>.+?)\s*$", re.IGNORECASE)
_GENERATED_FOOTER_RE = re.compile(r"^\s*(?:\U0001F916\s*)?generated\s+(?:with|by)\b", re.IGNORECASE)
_SESSION_LINK_RE = re.compile(r"^\s*https://claude\.ai/code/session[/_]\S*\s*$", re.IGNORECASE)
_LOG_FORMAT = "--format=%H%x00%an%x00%ae%x00%B%x1e"


# ----------------------------------------------------------------- gates


def _read_commits(git: GitRunner, git_dir: str, rev_range: str) -> list[Commit]:
    result = git.run(["log", "--no-merges", _LOG_FORMAT, "--end-of-options", rev_range], git_dir)
    if result.returncode != 0:
        raise GateError(f"git log {rev_range} failed: {result.stderr.strip()[:200]}")
    commits = []
    for record in result.stdout.split("\x1e"):
        if not record.strip():
            continue
        parts = record.lstrip("\n").split("\x00", 3)
        if len(parts) != 4:
            raise GateError("unparseable git log record")
        commits.append(Commit(parts[0].strip(), parts[1].strip(), parts[2].strip(), parts[3]))
    return commits


def _names_ai_tool(text: str) -> bool:
    lowered = text.lower()
    return any(marker in lowered for marker in AI_IDENTITY_MARKERS)


def attribution_findings(commit: Commit) -> list[str]:
    """Lines in one commit message that attribute the work to an AI tool."""
    findings = []
    for line in commit.message.splitlines():
        coauthor = _COAUTHOR_RE.match(line)
        if coauthor and _names_ai_tool(coauthor.group("value")):
            findings.append(f"{commit.sha[:12]}: Co-Authored-By names an AI tool: {line.strip()}")
        elif _GENERATED_FOOTER_RE.match(line):
            findings.append(f"{commit.sha[:12]}: generated-with footer: {line.strip()}")
        elif _SESSION_LINK_RE.match(line):
            findings.append(f"{commit.sha[:12]}: AI session link: {line.strip()}")
    return findings


def check_attribution(git: GitRunner, git_dir: str, rev_range: str) -> GateResult:
    """Reject Co-Authored-By lines naming an AI tool, generated-with footers and session links."""
    findings: list[str] = []
    for commit in _read_commits(git, git_dir, rev_range):
        findings.extend(attribution_findings(commit))
    return GateResult("attribution", not findings, tuple(findings))


def check_authors(git: GitRunner, git_dir: str, rev_range: str, allowed_emails: frozenset[str]) -> GateResult:
    """Every commit author is a configured human identity and never an AI identity."""
    findings = []
    allowed = {email.lower() for email in allowed_emails}
    for commit in _read_commits(git, git_dir, rev_range):
        identity = f"{commit.author_name} <{commit.author_email}>"
        if _names_ai_tool(identity):
            findings.append(f"{commit.sha[:12]}: author {identity} is an AI identity")
        elif allowed and commit.author_email.lower() not in allowed:
            findings.append(f"{commit.sha[:12]}: author {identity} is not an allowed author")
    return GateResult("author", not findings, tuple(findings))


def _coerce_gate(name: str, raw: Any) -> GateResult:
    if isinstance(raw, GateResult):
        return GateResult(name, raw.clean, tuple(raw.findings))
    if isinstance(raw, tuple) and len(raw) == 2:
        clean, findings = raw
        return GateResult(name, bool(clean), tuple(str(f) for f in findings))
    return GateResult(name, bool(raw.clean), tuple(str(f) for f in getattr(raw, "findings", ())))


def run_gate_chain(
    git: GitRunner,
    git_dir: str,
    rev_range: str,
    *,
    secret_gate: GatePort,
    scrub_rules: GatePort,
    allowed_emails: frozenset[str],
) -> list[GateResult]:
    """Run every gate in order and return every result; a crashing gate counts as failed."""
    steps: list[tuple[str, Callable[[], Any]]] = [
        ("secret", lambda: secret_gate(git_dir, rev_range)),
        ("public_scrub", lambda: scrub_rules(git_dir, rev_range)),
        ("attribution", lambda: check_attribution(git, git_dir, rev_range)),
        ("author", lambda: check_authors(git, git_dir, rev_range, allowed_emails)),
    ]
    results = []
    for name, step in steps:
        try:
            results.append(_coerce_gate(name, step()))
        except Exception as error:  # noqa: BLE001 - a gate that cannot run must block
            results.append(GateResult(name, False, (f"{name} gate did not run: {error}",)))
    return results


def gate_summary(results: Iterable[GateResult]) -> dict[str, Any]:
    """Compact serialisable view of a gate chain run."""
    return {r.name: {"clean": r.clean, "findings": list(r.findings)} for r in results}


# ----------------------------------------------------------- choke point


def validate_refspecs(refspecs: Sequence[str], *, protected: frozenset[str], allow_delete: bool) -> str | None:
    """Return why a push refspec list is refused, or None when every refspec is a plain branch or tag update."""
    if not refspecs:
        return "no refspec given; a push must name what it updates"
    for spec in refspecs:
        if not spec or any(ch.isspace() or ord(ch) < 32 for ch in spec):
            return f"malformed refspec {spec!r}"
        if spec.startswith("-"):
            return f"{spec!r} is an option, not a refspec; force, mirror, delete and prune are never allowed"
        if spec.startswith("+") or "+refs/" in spec:
            return f"{spec!r} is a '+' refspec, which is a force-push and is never allowed"
        if ":" not in spec:
            return f"{spec!r} must be an explicit src:dst refspec"
        src, dst = spec.split(":", 1)
        if not dst.startswith(ALLOWED_REF_PREFIXES) or dst in ALLOWED_REF_PREFIXES:
            return f"{spec!r} targets {dst!r}; only refs/heads/* and refs/tags/* may be pushed"
        if not src:
            branch = dst.removeprefix("refs/heads/")
            if dst.startswith("refs/heads/") and branch in protected:
                return f"{spec!r} deletes protected branch {branch!r}, which is never allowed"
            if not allow_delete:
                return f"{spec!r} deletes a remote ref, which this adapter never does"
    return None


def assert_never_force(argv: Sequence[str]) -> None:
    """Last check on the assembled argv, so no caller can smuggle a force flag past the refspec check."""
    for token in argv:
        lowered = token.strip().lower()
        if lowered in FORBIDDEN_PUSH_TOKENS or lowered.startswith("--force-with-lease=") or lowered.startswith("+"):
            raise ValueError(f"refusing {list(argv)!r}: {token!r} is never allowed")


def remote_host(url: str) -> str:
    """Host part of an ssh://, scp-like or https remote url (lowercase)."""
    url = url.strip()
    if "://" in url:
        return (urlsplit(url).hostname or "").lower()
    if ":" in url and "/" not in url.split(":", 1)[0]:
        return url.split(":", 1)[0].rsplit("@", 1)[-1].lower()
    return ""


def push_to_forge(
    git: GitRunner,
    config: ForgeConfig,
    project: Project,
    remote: str,
    refspecs: Sequence[str],
    *,
    record: Recorder,
) -> Outcome:
    """The ONE function every outward push goes through. Never forces, never deletes, never mirrors.

    ``record(rule, action, tier, inputs, outcome)`` writes the decision for a
    refusal or a failed push; the caller records the successful action with
    its own context. In ``dry_run`` the validated command is returned unrun.
    """
    if config.mode == "off":
        return Outcome("off")
    refspecs = list(refspecs)
    inputs = {"project": project.name, "remote": remote, "refspecs": refspecs}

    def reject(reason: str) -> Outcome:
        record("push_rejected", "refuse_push", "never", inputs, {"reason": reason})
        return Outcome("rejected", reason, {"refspecs": refspecs})

    if remote == config.gitlab_remote:
        kind = "public"
    elif remote == config.backup_remote:
        kind = "backup"
    else:
        return reject(f"remote {remote!r} is neither the GitLab remote nor the backup remote")
    if kind == "public" and project.name in config.exempt:
        return reject(f"{project.name} is exempt (ARGONAS-only) and never pushed to a public forge")
    protected = config.protected_branches | project.protected_branches | {project.default_branch}
    error = validate_refspecs(refspecs, protected=protected, allow_delete=False)
    if error:
        return reject(error)
    urls = git.run(["remote", "get-url", "--push", "--all", remote], project.git_dir)
    if kind == "backup" and urls.returncode == 0:
        for url in urls.stdout.splitlines():
            if remote_host(url) in PUBLIC_FORGE_HOSTS:
                return reject(f"backup remote {remote!r} pushes to a public forge ({remote_host(url)})")
    for spec in refspecs:
        src, dst = spec.split(":", 1)
        if not dst.startswith("refs/heads/"):
            continue
        tracking = f"refs/remotes/{remote}/{dst.removeprefix('refs/heads/')}"
        known = git.run(["rev-parse", "--verify", "-q", f"{tracking}^{{commit}}"], project.git_dir)
        if known.returncode != 0 or not known.stdout.strip():
            continue
        if git.run(["merge-base", "--is-ancestor", tracking, src], project.git_dir).returncode != 0:
            return reject(f"{spec!r} is not a fast-forward of {tracking}; a force-push is never allowed")
    argv = ["push", remote, *refspecs]
    try:
        assert_never_force(argv)
    except ValueError as error:
        return reject(str(error))
    command = ["git", *argv]
    if config.mode != "live":
        return Outcome("dry_run", "would push", {"command": command, "refspecs": refspecs})
    result = git.run(argv, project.git_dir)
    if result.returncode != 0:
        detail = result.stderr.strip()[:200]
        record("push_failed", "report", "auto", inputs, {"returncode": result.returncode, "stderr": detail})
        return Outcome("failed", f"push to {remote} failed: {detail}", {"command": command})
    return Outcome("pushed", "", {"command": command, "refspecs": refspecs})


# ----------------------------------------------------------- drift guard


def classify_drift(
    gitlab_sha: str | None,
    argonas_sha: str | None,
    *,
    argonas_only: int,
    gitlab_only: int,
    related: bool,
) -> str:
    """Classify a (GitLab, ARGONAS) branch pair as in LOGJAM-MATRIX logjam 8."""
    if gitlab_sha is None:
        return "gitlab_behind"
    if argonas_sha is None:
        return "argonas_behind"
    if gitlab_sha == argonas_sha:
        return "in_sync"
    if not related:
        return "unrelated"
    if argonas_only == 0 and gitlab_only == 0:
        return "in_sync"
    if argonas_only == 0:
        return "argonas_behind"
    if gitlab_only == 0:
        return "gitlab_behind"
    return "diverged"
