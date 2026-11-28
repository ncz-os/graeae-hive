"""Deterministic git facts for the engine: every answer comes from git, never from a model.

Each helper returns a plain value or a :class:`GitStep` with the exit code and the
captured stderr, so a failed step is classified from what git said (``push
rejected``, ``non-fast-forward``, ``not found``) instead of a bare exit number.
"""

from __future__ import annotations

import hashlib
import re
import subprocess
from dataclasses import dataclass, field

GIT_TIMEOUT = 120
PUSH_TIMEOUT = 300

_HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")
_FULL_SHA_RE = re.compile(r"^[0-9a-f]{40}$")


@dataclass
class GitStep:
    rc: int
    out: str = ""
    err: str = ""

    @property
    def ok(self) -> bool:
        return self.rc == 0

    @property
    def stderr_tail(self) -> str:
        lines = [ln for ln in (self.err or "").splitlines() if ln.strip()]
        return " | ".join(lines[-4:])[:800]


def git(
    workdir: str, *args: str, env: dict | None = None, timeout: int = GIT_TIMEOUT
) -> GitStep:
    """One git call in ``workdir``; never raises."""
    try:
        out = subprocess.run(
            ["git", "-C", str(workdir), *args],
            capture_output=True,
            text=True,
            timeout=timeout,
            env=env or None,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return GitStep(
            124, "", f"git {args[0] if args else ''} timed out after {timeout}s"
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return GitStep(1, "", f"git {args[0] if args else ''} could not run: {exc}")
    return GitStep(out.returncode, out.stdout, out.stderr)


def head_sha(workdir: str, env: dict | None = None) -> str | None:
    step = git(workdir, "rev-parse", "HEAD", env=env)
    sha = step.out.strip()
    return sha if step.ok and _FULL_SHA_RE.match(sha) else None


def rev_sha(workdir: str, rev: str, env: dict | None = None) -> str | None:
    step = git(
        workdir, "rev-parse", "--verify", "--quiet", f"{rev}^{{commit}}", env=env
    )
    sha = step.out.strip()
    return sha if step.ok and _FULL_SHA_RE.match(sha) else None


def merge_base(
    workdir: str, base_ref: str, env: dict | None = None, *, head: str = "HEAD"
) -> str | None:
    step = git(workdir, "merge-base", head, base_ref, env=env)
    sha = step.out.strip()
    return sha if step.ok and _FULL_SHA_RE.match(sha) else None


def fetch(workdir: str, remote: str, ref: str, env: dict | None = None) -> GitStep:
    return git(workdir, "fetch", "-q", remote, ref, env=env, timeout=PUSH_TIMEOUT)


def diff_bytes(workdir: str, base: str, head: str, env: dict | None = None) -> GitStep:
    """The unified diff ``base..head`` with every rendering option pinned, so its hash is stable."""
    return git(
        workdir,
        "-c",
        "core.quotepath=false",
        "diff",
        "--no-color",
        "--no-ext-diff",
        "--no-renames",
        "--unified=3",
        "--src-prefix=a/",
        "--dst-prefix=b/",
        base,
        head,
        env=env,
    )


def diff_sha256(diff_text: str) -> str:
    return hashlib.sha256(diff_text.encode("utf-8", "surrogateescape")).hexdigest()


def diff_stats(workdir: str, base: str, head: str, env: dict | None = None) -> dict:
    step = git(workdir, "diff", "--numstat", "--no-renames", base, head, env=env)
    files: list[dict] = []
    added = removed = 0
    for line in step.out.splitlines():
        parts = line.split("\t")
        if len(parts) != 3:
            continue
        a, r, path = parts
        try:
            ai, ri = (int(a) if a != "-" else 0), (int(r) if r != "-" else 0)
        except ValueError:
            continue
        added += ai
        removed += ri
        files.append({"path": path, "added": ai, "removed": ri, "binary": a == "-"})
    return {
        "files": files[:400],
        "file_count": len(files),
        "added": added,
        "removed": removed,
    }


def _norm_path(path: str | None) -> str:
    """``./a/b`` and ``/a/b`` -> ``a/b``; a leading dot in a real name (``.hidden/x``) is kept."""
    text = (path or "").strip()
    while text.startswith("./"):
        text = text[2:]
    return text.lstrip("/")


@dataclass
class DiffIndex:
    """Which (file, new-side line) pairs the diff touches; the no-fabrication oracle."""

    lines: dict[str, set[int]] = field(default_factory=dict)
    files: set[str] = field(default_factory=set)

    def has_file(self, path: str) -> bool:
        path = _norm_path(path)
        return path in self.files

    def has_line(self, path: str, line: int | None) -> bool:
        path = _norm_path(path)
        if path not in self.files:
            return False
        if line is None:
            return True  # a file-level finding on a touched file is located
        return int(line) in self.lines.get(path, set())


def index_diff(diff_text: str) -> DiffIndex:
    """Parse a unified diff into the new-side line numbers it adds or shows as context."""
    index = DiffIndex()
    current: str | None = None
    old_name: str | None = None
    new_line = 0
    for raw in diff_text.splitlines():
        if raw.startswith("diff --git "):
            current = None
            old_name = None
            continue
        if raw.startswith("+++ "):
            name = raw[4:].strip()
            if name == "/dev/null":
                # a deleted file: still a touched path (findings may cite it file-level), no new-side lines
                current = None
                if old_name:
                    index.files.add(old_name)
                continue
            name = name.removeprefix("b/")
            current = name
            index.files.add(current)
            index.lines.setdefault(current, set())
            continue
        if raw.startswith("--- "):
            name = raw[4:].strip()
            old_name = None if name == "/dev/null" else (name.removeprefix("a/"))
            continue
        m = _HUNK_RE.match(raw)
        if m:
            new_line = int(m.group(1))
            continue
        if current is None:
            continue
        if raw.startswith("+"):
            index.lines[current].add(new_line)
            new_line += 1
        elif raw.startswith(("-", "\\")):
            continue
        else:
            index.lines[current].add(new_line)
            new_line += 1
    return index


def commits_between(
    workdir: str, base: str, head: str, env: dict | None = None
) -> list[str]:
    step = git(workdir, "rev-list", f"{base}..{head}", env=env)
    return [s for s in step.out.split() if _FULL_SHA_RE.match(s)] if step.ok else []


def status_porcelain(workdir: str, env: dict | None = None) -> list[tuple[str, str]]:
    step = git(workdir, "status", "--porcelain", "--untracked-files=all", env=env)
    entries = []
    for line in step.out.splitlines():
        if len(line) >= 4:
            entries.append((line[:2], line[3:]))
    return entries


def tracked_dirty(entries: list[tuple[str, str]]) -> list[str]:
    return [path for xy, path in entries if xy != "??"]


def untracked(entries: list[tuple[str, str]]) -> list[str]:
    return [path for xy, path in entries if xy == "??"]


def remote_sha(
    workdir: str, remote: str, ref: str, env: dict | None = None
) -> tuple[str | None, GitStep]:
    """``(sha | None, step)`` for ``refs/heads/<ref>`` on ``remote``; ``None`` when the ref is absent or git failed."""
    full = ref if ref.startswith("refs/") else f"refs/heads/{ref}"
    step = git(
        workdir, "ls-remote", "--exit-code", remote, full, env=env, timeout=PUSH_TIMEOUT
    )
    if step.rc == 2:
        return None, step  # --exit-code: 2 = no matching ref
    if not step.ok:
        return None, step
    first = step.out.split()
    return (first[0] if first and _FULL_SHA_RE.match(first[0]) else None), step


def classify_push_error(stderr: str) -> str:
    """A push failure class from git's own words."""
    text = (stderr or "").lower()
    if "non-fast-forward" in text or "fetch first" in text or "stale info" in text:
        return "non_fast_forward"
    if (
        "permission denied" in text
        or "publickey" in text
        or "authentication failed" in text
    ):
        return "auth"
    if (
        "could not read from remote" in text
        or "connection" in text
        or "timed out" in text
    ):
        return "transport"
    if "pre-receive hook declined" in text or "hook declined" in text:
        return "hook_declined"
    if "protected" in text:
        return "protected_ref"
    if (
        "does not appear to be a git repository" in text
        or "repository not found" in text
    ):
        return "remote_missing"
    return "rejected"


def push(
    workdir: str,
    remote: str,
    refspec: str,
    env: dict | None = None,
    *,
    lease: str | None = None,
) -> GitStep:
    """Push one refspec. ``lease`` = the remote sha we expect to replace (``--force-with-lease``), never a bare force."""
    args = ["push", "-q"]
    if lease is not None:
        target = refspec.split(":", 1)[1] if ":" in refspec else refspec
        args.append(f"--force-with-lease={target}:{lease}")
    args += [remote, refspec]
    return git(workdir, *args, env=env, timeout=PUSH_TIMEOUT)


def commit_messages(
    workdir: str, base: str, head: str, env: dict | None = None
) -> list[tuple[str, str]]:
    """``[(sha, raw message)]`` for every commit in ``base..head``."""
    step = git(workdir, "log", "--format=%H%x00%B%x1e", f"{base}..{head}", env=env)
    out = []
    if not step.ok:
        return out
    for record in step.out.split("\x1e"):
        record = record.strip("\n")
        if "\x00" not in record:
            continue
        sha, body = record.split("\x00", 1)
        sha = sha.strip()
        if _FULL_SHA_RE.match(sha):
            out.append((sha, body))
    return out


def commit_identities(
    workdir: str, base: str, head: str, env: dict | None = None
) -> list[tuple[str, str, str]]:
    """``[(sha, author email, committer email)]`` for ``base..head``."""
    step = git(workdir, "log", "--format=%H %ae %ce", f"{base}..{head}", env=env)
    out = []
    for line in step.out.splitlines() if step.ok else []:
        parts = line.split()
        if len(parts) == 3 and _FULL_SHA_RE.match(parts[0]):
            out.append((parts[0], parts[1], parts[2]))
    return out
