"""Does a review approval cover the head a row DELIVERED?

The doctor's head-match rule is exact: an approve closes a needs-review row only
when the reviewer names the row's delivered ``head_sha``. Production on
2026-10-31 showed why exactness alone is not enough: four rows (01a19270,
1007c484, 01a1922a, 01a18fe6) had a ``review:*`` child with a structured
approve from ``cerberus-reviewer`` and still sat needs-review, because the
review job had committed its OWN VERDICT ARTIFACT
(``REVIEW_VERDICT_<branch>.json`` / ``review-verdict-<job>.json``) onto the
author's branch. The head it approved was the author tip plus one
verdict-only commit -- an approval of exactly the code the row delivered.

This module answers the one question the doctor asks, with git:

    given the row's delivered tip T and the head R the reviewer approved,
    does the approval cover T -- and if not, why not?

Four verdicts, all of them measured against ``git`` on a workspace that holds
the commits (never against what the child CLAIMS in its result):

``verdict_only``
    T is an ancestor of R (or R == T) and ``T..R`` touches ONLY review verdict
    artifacts. The approve covers T: the reason reads
    ``approved at R (verdict-only descendant of T)``.
``code_descendant``
    T is an ancestor of R and ``T..R`` changes code: the review approved work
    that is newer than, or not on, the head branch (case (c)). The doctor may
    rescue it with a PURE FAST-FORWARD push when the review child's workspace
    holds R; otherwise it is reported with the exact sha and a one-line action.
``overreach``
    R does not descend from T AND the review changed code (case (b): a schema
    fix and a test committed onto the author branch). The approval does not
    cover T and must never be counted for it.
``not_descendant``
    R is unrelated to T (or unknown). Head-exact still applies: not an
    approval.

Observations that reach the same git state are classified identically --
``classify`` is a pure function of the commit graph, so a second sweep reaches
the same verdict and the caller's idempotency check can short-circuit.

Nothing here merges. ``rescue_ff`` only ever moves a branch FORWARD to a
commit it already has (``git merge --ff-only``), never a merge commit and never
a force push.
"""

from __future__ import annotations

import fnmatch
import logging
import os
import re
import subprocess
import threading
from dataclasses import dataclass, field

log = logging.getLogger("hive.workers.doctor_head_match")

#: The only files a review job may leave on the AUTHOR's branch. Anything else
#: -- a schema fix, a new test, a reformat -- is review overreach: the approval
#: covers the reviewer's edits, not the author's tip, so it is not counted.
VERDICT_ARTIFACT_PATTERNS = (
    "REVIEW_VERDICT_*.json",
    "review-verdict-*.json",
)

#: The ONLY directories a verdict artifact may live in: the repo root and the
#: review directory. A verdict-shaped name anywhere else (``src/foo/``,
#: ``tests/``, a nested ``.hive/review/sub/``) is a file like any other and is
#: never discounted -- otherwise a code-adjacent json hides a change.
VERDICT_ARTIFACT_DIRS = ("", ".hive/review")

#: Git subprocess ceiling: these are local, read-only questions.
GIT_TIMEOUT = 120


class Actions:
    """One-line operator actions, per verdict (never a paragraph)."""

    RESCUE_OR_CONFIRM = "push the reviewed tip as a fast-forward, or re-review the branch tip"
    RE_REVIEW = "re-review the branch tip; the review's own edits are not covered by its approve"
    RE_REVIEW_EXACT = "re-review the delivered head; this approval is for a different commit"


@dataclass
class HeadMatch:
    """The classifier's answer: a verdict, the two shas, and the evidence."""

    verdict: str
    reviewed: str
    tip: str
    files: list[str] = field(default_factory=list)
    reason: str = ""
    #: ``True`` only for ``verdict_only``: the approval covers ``tip``.
    ok_for_tip: bool = False
    #: ``True`` for ``code_descendant``: the reviewed head carries real work that
    #: is not on the head branch (the fast-forward rescue path may apply).
    newer_work: bool = False

    def __post_init__(self) -> None:
        # Derived, never trusted from the caller: an approval covers the tip
        # EXACTLY when the verdict is ``verdict_only``, and only a
        # ``code_descendant`` carries newer work. A caller (or a constructor
        # used in a test) can therefore never build a match that says "approve
        # everything" while its verdict says otherwise.
        self.ok_for_tip = self.verdict == VERDICT_ONLY
        self.newer_work = self.verdict == CODE_DESCENDANT

    def as_dict(self) -> dict:
        return {
            "verdict": self.verdict,
            "reviewed": self.reviewed,
            "tip": self.tip,
            "files": list(self.files),
            "reason": self.reason,
            "ok_for_tip": self.ok_for_tip,
            "newer_work": self.newer_work,
        }


#: The row state recorded when an approval covers the delivered tip but a
#: verdict-only commit sits on top of it: the MERGE PASS may merge ``head_sha``
#: (never the doctor). The row's status stays ``needs-review``.
APPROVED_MERGEABLE = "approved_mergeable"

VERDICT_ONLY = "verdict_only"
CODE_DESCENDANT = "code_descendant"
OVERREACH = "overreach"
NOT_DESCENDANT = "not_descendant"
#: The descent exists but git could not read what it changed: never an
#: approval, never a fast-forward rescue.
NOT_PROVEN = "not_proven"

#: ``approved["basis"]`` for a verdict-only descendant: the merge pass exempts
#: that basis from the ``approved_sha == head_sha`` identity check because the
#: two shas are DIFFERENT BY CONSTRUCTION there (T is an ancestor of R).
BASIS_VERDICT_ONLY = VERDICT_ONLY

_SHOWN = 12


# ── switch parsing ──────────────────────────────────────────────────────────


def env_switch(name: str, *, default: bool = True) -> bool:
    """Read a boolean env switch; an unset/blank value is ``default``.

    Only the documented falsy spellings turn a default-on switch off
    (``0/false/no/off``), so a typo leaves the protection on.
    """
    raw = os.environ.get(name)
    if raw is None or not str(raw).strip():
        return default
    return str(raw).strip().lower() not in ("0", "false", "no", "off")


# ── artifact names ──────────────────────────────────────────────────────────


def normalize_path(path: str) -> str:
    """A repo-relative path with literal leading ``./`` segments removed.

    Only the two-character PREFIX ``./`` is stripped -- never a character set
    (``lstrip('./')`` turned ``.github/x`` into ``github/x`` and ``..x`` into ``x``).
    """
    clean = str(path or "").strip().replace("\\", "/")
    while clean.startswith("./"):
        clean = clean[2:]
    return clean


def is_verdict_artifact(path: str) -> bool:
    """Whether ``path`` is a review verdict artifact and nothing else.

    A verdict-shaped BASENAME in one of ``VERDICT_ARTIFACT_DIRS``; no basename
    fallback, so the same name in any other directory is a real change.
    """
    clean = normalize_path(path)
    if not clean:
        return False
    directory, _, base = clean.rpartition("/")
    if directory not in VERDICT_ARTIFACT_DIRS:
        return False
    return any(fnmatch.fnmatchcase(base, pattern) for pattern in VERDICT_ARTIFACT_PATTERNS)


def non_artifact_files(paths) -> list[str]:
    """The paths that are NOT verdict artifacts (sorted, deduplicated)."""
    return sorted({str(p) for p in paths or [] if str(p).strip() and not is_verdict_artifact(p)})


#: The ref prefix a READ-ONLY review child pushes its verdict artifact to. The
#: delivery policy every review job carries (``review:build:...``) is
#: ``review/<head branch>-<review job id>``: the review NEVER commits to the
#: author's branch, so a child whose ``result.branch`` names its own review ref
#: did not move the branch under review, whatever head it reports.
REVIEW_REF_PREFIX = "review/"


def pushed_ref(result) -> str:
    """The branch the review child's push went to.

    ``result.remote_ref`` (``refs/heads/`` dropped) when recorded, else
    ``result.branch``. Live 2026-11-07: the worker records the reviewer's LOCAL
    workspace branch in ``result.branch`` (``review-verdict-ws``,
    ``review-deliver-tmp``) and the ref it pushed in ``result.remote_ref``
    (``refs/heads/review/<branch>-<id>``); reading ``branch`` alone took nine
    verdict pushes to the child's own review ref for author-branch pushes and
    held their rows on a person (S6) for up to 36 h. A ref outside
    ``refs/heads/`` is returned whole, so it never reads as a review branch.
    """
    if not isinstance(result, dict):
        return ""
    remote = str(result.get("remote_ref") or "").strip()
    if remote:
        return remote[len("refs/heads/") :] if remote.startswith("refs/heads/") else remote
    return str(result.get("branch") or "").strip()


def pushed_to_own_review_ref(result, author_branch) -> bool:
    """The review child's push went to its OWN ``review/...`` ref, not the author's branch.

    Read from the ref the child pushed (:func:`pushed_ref`), never from
    its shas: a read-only review's ``head_sha``/``remote_sha`` IS its verdict
    artifact's commit, so the shas alone cannot answer which ref moved. A row
    that records no ref, the author's ref, or any other ref answers False --
    the caller must then treat a different head as a branch that advanced.
    """
    branch = pushed_ref(result)
    if not branch.startswith(REVIEW_REF_PREFIX):
        return False
    return branch != str(author_branch or "").strip()


def only_verdict_artifacts(result) -> bool:
    """``result.files_changed`` is non-empty and names nothing but verdict artifacts.

    Fail closed: a missing or empty list is not proof of an artifact-only push
    (the worker reports the files it committed; absence proves nothing).
    """
    if not isinstance(result, dict):
        return False
    files = result.get("files_changed")
    if not isinstance(files, list) or not files:
        return False
    return all(isinstance(name, str) and is_verdict_artifact(name) for name in files)


def artifact_push_covers_tip(result, *, author_branch, delivered_head, reviewed_head, pushed_head=None) -> bool:
    """The approved commit is the child's OWN verdict artifact on top of the delivered head.

    Live 2026-11-05: six needs-review rows (zoder 01a1a967-d187, mnemos
    01a1a95c-bd34 / 01a1a919-3bda, calliope 01a1a882-9f7a, etlantis
    01a1a87d-f3ed / 01a1a87d-ef5e) were held as "the review job advanced the
    branch" when nothing had advanced: the review child had delivered its
    verdict artifact on its own ``review/...`` ref, whose base IS the delivered
    head. Every fact must be recorded for this to answer True:

    * the push went to the child's own review ref (:func:`pushed_to_own_review_ref`);
    * the approved head IS the head the child pushed (``pushed_head``, when given);
    * the child's ``base_sha`` IS the delivered head;
    * ``files_changed`` names nothing but verdict artifacts.

    Anything missing answers False: the caller keeps the row for a person.
    """
    if not pushed_to_own_review_ref(result, author_branch):
        return False
    if not isinstance(result, dict):
        return False
    approved = str(reviewed_head or "").strip().lower()
    delivered = str(delivered_head or "").strip().lower()
    base = str(result.get("base_sha") or "").strip().lower()
    if not approved or not delivered or base != delivered:
        return False
    pushed = str(pushed_head or "").strip().lower()
    if pushed and pushed != approved:
        return False
    return only_verdict_artifacts(result)


# ── git plumbing ────────────────────────────────────────────────────────────
# Every git this module runs touches a REVIEW CHILD's workspace, and a review
# child is untrusted (audit F5, 2026-10-31: a pre-push hook in an
# attacker-chosen directory executed as the doctor). So the argv and the
# environment are fixed here, once:
#
#   * ``-c core.hooksPath=/dev/null`` -- no hook in the workspace can run
#     (``pre-push`` on the rescue, ``post-checkout`` on a ``-C`` probe: git
#     honours the workspace's own config for both);
#   * ``GIT_DIR`` / ``GIT_WORK_TREE`` / ``GIT_COMMON_DIR`` / ``GIT_CONFIG`` are
#     DROPPED from the inherited environment -- either one would point ``-C``
#     at a different repository or config than the one named;
#   * ``GIT_CONFIG_NOSYSTEM=1`` and ``GIT_CONFIG_GLOBAL=/dev/null`` -- the host's
#     git config (a system hook path, a system push refspec) never applies;
#   * ``GIT_TERMINAL_PROMPT=0`` -- no auth prompt can hang the sweep.
#
# ``_git`` (read-only questions) uses this argv too. ``git`` (the public
# plumbing) keeps its ``check=True`` contract.

#: The workspace config keys that could point a push (or a fetch) somewhere the
#: doctor did not choose.
REMOTE_URL_CONFIG_KEYS = ("remote.origin.url", "remote.origin.pushurl", "remote.pushdefault")


def _git_env() -> dict:
    """The environment every doctor-side git inherits: hermetic, never the workspace's."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env["GIT_CONFIG_GLOBAL"] = os.devnull
    env["GIT_TERMINAL_PROMPT"] = "0"
    return env


def git_argv(repo: str, *args: str) -> list[str]:
    """The argv for one doctor-side git in ``repo``: hooks disabled, config pinned."""
    return [
        "git",
        "-C",
        str(repo),
        "-c",
        f"core.hooksPath={os.devnull}",
        "-c",
        "safe.directory=*",
        *args,
    ]


#: Variables that point git at a DIFFERENT repository, index or work tree. They
#: are never merely overridden -- the argv already names the repo with ``-C``, so
#: any of these can only be an escape from it, whoever supplied it.
_REPO_REDIRECTS = (
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_COMMON_DIR",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_NAMESPACE",
    "GIT_PREFIX",
)


def _hardened_env(env: dict | None = None) -> dict:
    """The environment a doctor git runs with: ``env`` first, the hermetic keys LAST.

    Order is the whole point (Muse review, 2026-10-31, MEDIUM): merging the
    caller's ``env`` OVER :func:`_git_env` let a caller put ``GIT_DIR`` /
    ``GIT_WORK_TREE`` back, or set ``GIT_CONFIG_NOSYSTEM=0`` and a
    ``GIT_CONFIG_GLOBAL`` of its choosing -- undoing exactly the guarantees this
    module exists to make. The hermetic keys are applied AFTER the caller's, so a
    caller can add anything outside that set (an author identity for a test)
    and can weaken nothing in it.

    The repository redirects in :data:`_REPO_REDIRECTS` are DROPPED rather than
    overridden: ``-C <repo>`` already fixes the repository, so a value for any of
    them can only re-point it, and a caller that is handed a hostile one must not
    be able to pass it along (the previous fix kept the caller's key verbatim
    when the hardened set had no value for it).
    """
    hardened = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    hardened.update(env or {})
    for key in _REPO_REDIRECTS:
        hardened.pop(key, None)
    hardened.update(_git_env())
    return hardened


def git(repo: str, *args: str, env: dict | None = None) -> str:
    """Run one git command in ``repo`` and return its stripped stdout.

    Raises ``subprocess.CalledProcessError`` on a non-zero exit, like
    ``subprocess.run(..., check=True)`` -- the module's public plumbing. Hooks
    are disabled and the environment is :func:`_hardened_env`: ``env`` ADDS to
    the inherited environment, and the hermetic keys above are applied over it,
    so no caller can remove or weaken them.
    """
    out = subprocess.run(
        git_argv(repo, *args),
        capture_output=True,
        text=True,
        timeout=GIT_TIMEOUT,
        check=True,
        env=_hardened_env(env),
    )
    return out.stdout.strip()


def _git(repo: str, *args: str) -> tuple[int, str]:
    """Run one READ-ONLY git question; ``(exit, stdout)`` never raises on a bad sha.

    A ``fetch`` (the mirror's only network call) runs with :func:`_fetch_env`,
    so it reaches the git host the way the deployment configured; a failing
    fetch logs git's own last words (the live "exit 128" said nothing)."""
    fetch = bool(args) and args[0] == "fetch"
    try:
        out = subprocess.run(
            git_argv(repo, *args),
            capture_output=True,
            text=True,
            timeout=GIT_TIMEOUT,
            check=False,
            env=_fetch_env() if fetch else _git_env(),
        )
    except (OSError, subprocess.SubprocessError) as exc:
        log.warning("git %s failed in %s: %s", " ".join(args), repo, exc)
        return 1, ""
    if fetch and out.returncode != 0:
        log.warning("git fetch exit %s: %s", out.returncode, (out.stderr or "").strip()[-300:])
    return out.returncode, out.stdout


_FULL_SHA = re.compile(r"[0-9a-fA-F]{40}")


def is_full_sha(sha: str) -> bool:
    """Whether ``sha`` is a full 40-hex object name (never a ref name or an abbreviation)."""
    return bool(_FULL_SHA.fullmatch(str(sha or "").strip()))


def has_commit(repo: str, sha: str) -> bool:
    """Whether ``sha`` names a commit this workspace holds."""
    sha = str(sha or "").strip()
    if len(sha) < 4:
        return False
    code, out = _git(repo, "cat-file", "-t", sha)
    return code == 0 and out.strip() == "commit"


def is_ancestor_or_same(repo: str, ancestor: str, descendant: str) -> bool:
    """``ancestor`` is reachable from ``descendant`` (``True`` when equal)."""
    if not ancestor or not descendant:
        return False
    code, _ = _git(repo, "merge-base", "--is-ancestor", ancestor, descendant)
    return code == 0


def ancestor(repo: str, ancestor_sha: str, descendant_sha: str) -> bool:
    """``ancestor_sha`` strictly precedes (or equals) ``descendant_sha``."""
    return is_ancestor_or_same(repo, ancestor_sha, descendant_sha)


def changed_files(repo: str, older: str, newer: str) -> list[str] | None:
    """The paths ``older..newer`` touches (``git diff --name-only``).

    ``None`` when git could not answer: a failed diff is "not proven", never
    "no files changed" (``[]`` read as a verdict-only descent).
    """
    code, out = _git(repo, "diff", "--name-only", f"{older}..{newer}")
    if code != 0:
        return None
    return sorted({line.strip() for line in out.splitlines() if line.strip()})


def verdict_only_between(repo: str | None, tip: str, reviewed: str) -> bool:
    """``tip`` is an ancestor of ``reviewed`` and the descent touched ONLY verdict artifacts.

    The one question ``merge_handoff`` must answer without trusting a recorded
    flag: the commit the reviewer signed may sit ON TOP of the delivered tip as
    long as the commits in between add nothing but the review's own verdict
    file. A workspace that cannot prove it (absent, missing commits, a diff that
    fails) answers ``False``: an unprovable descent is not an approval.
    """
    tip = str(tip or "").strip()
    reviewed = str(reviewed or "").strip()
    if not repo or not tip or not reviewed:
        return False
    if not os.path.isdir(str(repo)):
        return False
    if tip == reviewed:
        # The same head only when git proves it IS a head: two identical
        # strings that name no commit (garbage, a ref name, an abbreviation)
        # are not an approval of anything.
        return is_full_sha(tip) and has_commit(repo, tip)
    if not has_commit(repo, reviewed) or not has_commit(repo, tip):
        return False
    if not is_ancestor_or_same(repo, tip, reviewed):
        return False
    files = changed_files(repo, tip, reviewed)
    if files is None:
        # The descent exists but its content is unreadable: never assume the
        # commits in between were only the verdict artifact.
        return False
    return not non_artifact_files(files)


def _files_from_git(repo: str, reviewed: str) -> list[str] | None:
    """The code ``reviewed`` itself commits, by diffing it against its first parent.

    ``None`` when git cannot answer (no parent, a failed rev-list or diff);
    ``[]`` ONLY when git proved the commit changed nothing but verdict
    artifacts (or nothing at all). Callers must not collapse the two with
    ``or``: a proven ``[]`` is evidence, ``None`` is its absence.
    """
    code, out = _git(repo, "rev-list", "--parents", "-n", "1", reviewed)
    parts = out.split()
    if code != 0 or len(parts) < 2:
        return None
    files = changed_files(repo, parts[1], reviewed)
    return None if files is None else non_artifact_files(files)


def can_fast_forward(repo: str, tip: str, reviewed: str) -> bool:
    """Whether moving ``tip`` to ``reviewed`` is a pure fast-forward the workspace holds."""
    if not tip or not reviewed:
        return False
    if not has_commit(repo, reviewed):
        return False
    return is_ancestor_or_same(repo, tip, reviewed)


def workspace_remote_problems(repo: str) -> list[str]:
    """The workspace-config values that could redirect a push (empty when clean).

    Read with the workspace's LOCAL config pinned to ``/dev/null``, so the answer
    is the file on disk and nothing else. Even an EMPTY list is only a
    diagnostic: :func:`rescue_ff` never pushes to a URL it read here.
    """
    problems: list[str] = []
    for key in REMOTE_URL_CONFIG_KEYS:
        code, out = _git(repo, "config", "--local", "--get", key)
        value = out.strip()
        if code != 0 or not value:
            continue
        if key == "remote.pushdefault" and not value.startswith(("-", "/", "://")) and ":" not in value:
            continue  # a remote NAME is harmless: the push names an explicit URL
        problems.append(f"{key}={value[:120]}")
    return problems


#: A head branch name the push may name: a plain ref, never an option, a
#: revision range or a path.
_BRANCH_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]*")


def rescue_push_url(base: str | None, repo_name: str | None) -> str | None:
    """The URL a rescue pushes to: ``<base>/<repo name>.git``, COMPUTED, or None.

    Never read from the workspace config (audit F5): the workspace belongs to
    the review child, so ``remote.origin.url`` there is child-controlled. The
    name is a NAME (letters, digits, ``._-``), exactly as the read-only mirror
    requires, and the base must be configured.
    """
    name = str(repo_name or "").strip()
    base = str(base or "").strip().rstrip("/")
    if not base or not _REPO_NAME_RE.fullmatch(name) or ".." in name or name.endswith(".git"):
        return None
    # A base that IS a repository (``.../graeae-hive.git``) is used as given:
    # the configured base may be the bare repo itself, not a hosting root. A
    # base without that suffix is a hosting root and gets the name appended.
    if base.endswith(".git"):
        return base
    return f"{base}/{name}.git"


def rescue_ff(
    repo: str,
    tip: str,
    reviewed: str,
    *,
    branch: str | None = None,
    remote: str = "origin",
    dry_run: bool = False,
    push_url: str | None = None,
    allow_unset_destination: bool = False,
) -> dict:
    """Push the reviewed head onto the head branch ONLY as a pure fast-forward.

    Called with the review child's workspace (the only place the reviewed
    commit is known to exist). ``git push <url> <reviewed>:refs/heads/<branch>``
    is a fast-forward by construction -- no merge commit, ``--force`` is never
    passed -- and ``--dry-run`` keeps this side-effect free for a preview.

    ``push_url`` is the URL the DOCTOR computed (:func:`rescue_push_url`); the
    push carries it in argv, so no ``remote.<name>.*`` value in the workspace
    config (a URL, a ``pushurl``, a ``remote.pushdefault``) can redirect it.
    ``allow_unset_destination`` exists for a
    DRY RUN and for tests: it falls back to ``remote`` (a NAME resolved from the
    workspace's config), which is never used to move a real branch. Hooks are
    disabled by :func:`git_argv`. Returns ``{"action": "would_push" | "pushed" |
    "refused", "sha", "old"}``.
    """
    out = {"action": "refused", "sha": reviewed, "old": tip}
    if not branch or not _BRANCH_NAME_RE.fullmatch(str(branch)):
        out["reason"] = "no head branch to update"
        return out
    destination = str(push_url or "")
    if not destination:
        if not (allow_unset_destination and dry_run and remote):
            out["reason"] = "no push destination the doctor computed (never the workspace's remote)"
            return out
        destination = str(remote)
    if not can_fast_forward(repo, tip, reviewed):
        out["reason"] = "not a pure fast-forward in this workspace"
        return out
    args = ["push", "--porcelain"]
    if dry_run:
        args.append("--dry-run")
    args += [destination, f"{reviewed}:refs/heads/{branch}"]
    code, _ = _git_env_run(repo, args, _git_env())
    if code == 0:
        out["action"] = "would_push" if dry_run else "pushed"
    else:
        out["reason"] = "push refused (non-fast-forward or transport error)"
    return out


def _git_env_run(repo: str, args: list[str], env: dict) -> tuple[int, str]:
    """``_git`` with an explicit environment (the rescue's push)."""
    try:
        out = subprocess.run(
            git_argv(repo, *args),
            capture_output=True,
            text=True,
            timeout=GIT_TIMEOUT,
            check=False,
            env=env,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        log.warning("git %s failed in %s: %s", " ".join(args), repo, exc)
        return 1, ""
    return out.returncode, out.stdout


# ── the classifier ──────────────────────────────────────────────────────────


def _shown(sha: str) -> str:
    return str(sha or "")[:_SHOWN]


def classify_descendant(
    repo: str,
    tip: str,
    reviewed: str,
    *,
    pushed_files=None,
    pushed_commits=None,
) -> HeadMatch:
    """Classify ``reviewed`` against the delivered ``tip`` in ``repo``.

    ``repo`` is a workspace that HOLDS both commits (the review child's own
    checkout, or a clone of the head branch that already fetched the reviewed
    head). ``pushed_files`` / ``pushed_commits`` are the child's own report of
    what it committed and are used only when git cannot diff (the commits are
    not present here): they can never turn a code change into a verdict-only
    approval.
    """
    tip = str(tip or "").strip()
    reviewed = str(reviewed or "").strip()
    if not tip or not reviewed:
        return HeadMatch(NOT_DESCENDANT, reviewed, tip, reason="review or delivered head missing")
    if not has_commit(repo, reviewed):
        return HeadMatch(
            NOT_DESCENDANT,
            reviewed,
            tip,
            reason=f"reviewed head {_shown(reviewed)} is not in this workspace",
        )
    if reviewed == tip:
        # The SAME validation ``verdict_only_between`` applies: identical
        # strings are the same head only when they are a full 40-hex sha this
        # workspace holds. ``has_commit`` alone also accepts ``HEAD``, a
        # branch name or an abbreviation -- none of which is a reviewed head.
        if verdict_only_between(repo, tip, reviewed):
            return HeadMatch(
                VERDICT_ONLY,
                reviewed,
                tip,
                reason="approved exact delivered HEAD",
                ok_for_tip=True,
            )
        return HeadMatch(
            NOT_DESCENDANT,
            reviewed,
            tip,
            reason=f"approved head {_shown(reviewed)} is not a full commit sha held in this workspace",
        )
    if not is_ancestor_or_same(repo, tip, reviewed):
        # Not a descendant: never an approval. "overreach" needs evidence that
        # the review COMMITTED code. git is the evidence when it can answer:
        # ``[]`` PROVES the reviewed commit changed no code and the self report
        # cannot replace it (it is only quoted as doubt). Only a git FAILURE
        # (``None``) lets the self report name the files -- adding doubt, never
        # removing it.
        proven = _files_from_git(repo, reviewed)
        report = non_artifact_files(pushed_files)
        if proven:
            return HeadMatch(
                OVERREACH,
                reviewed,
                tip,
                files=proven,
                reason=(
                    f"review_overreach: the review job changed code ({', '.join(proven[:3])}) on a head that "
                    f"does not descend from the delivered head {_shown(tip)}; its approve is not counted"
                ),
            )
        if proven is None and report:
            return HeadMatch(
                OVERREACH,
                reviewed,
                tip,
                files=report,
                reason=(
                    f"review_overreach: what the review job changed is not proven (git could not read it); "
                    f"it reported code ({', '.join(report[:3])}) on a head that does not descend from the "
                    f"delivered head {_shown(tip)}; its approve is not counted"
                ),
            )
        if proven is None:
            detail = "; what it changed is not proven (git could not read it)"
        elif report:
            detail = f"; git shows no code change (the child reported {', '.join(report[:3])})"
        else:
            detail = ""
        return HeadMatch(
            NOT_DESCENDANT,
            reviewed,
            tip,
            reason=(
                f"approved head {_shown(reviewed)} is not a descendant of the delivered head {_shown(tip)}{detail}"
            ),
        )
    files = changed_files(repo, tip, reviewed)
    if files is None:
        # git could not diff (a shallow or damaged workspace). What the descent
        # changed is NOT PROVEN: it is neither an approval of the tip nor newer
        # work to fast-forward, whatever the child reported (a self report can
        # only add doubt, and an empty one proves nothing).
        report = non_artifact_files(pushed_files)
        shown = f"; the child reported {', '.join(report[:3])}" if report else ""
        return HeadMatch(
            NOT_PROVEN,
            reviewed,
            tip,
            files=report,
            reason=(
                f"descent {_shown(tip)}..{_shown(reviewed)} not proven: git could not read the changed files{shown}"
            ),
        )
    code_files = non_artifact_files(files)
    if not code_files:
        # Every changed path is a verdict artifact in a review directory (or the
        # trees are identical): the approval covers the delivered tip.
        return HeadMatch(
            VERDICT_ONLY,
            reviewed,
            tip,
            files=files,
            reason=f"approved at {reviewed} (verdict-only descendant of {tip})",
            ok_for_tip=True,
        )
    return HeadMatch(
        CODE_DESCENDANT,
        reviewed,
        tip,
        files=files,
        reason=(
            f"approval covers newer work not on the head branch: reviewed {_shown(reviewed)} descends from "
            f"{_shown(tip)} and changed {', '.join(code_files[:3])}"
        ),
        newer_work=True,
    )


def checkout_for(repo: str | None, tip: str, reviewed: str | None = None) -> str | None:
    """The workspace to classify in: the one that holds BOTH commits (or None).

    The classifier diffs ``tip..reviewed``, so the workspace must hold the
    reviewed head AND the delivered tip. A workspace holding only the tip would
    answer ``not_descendant`` for every review (the exact-head bug this module
    fixes, seen from the other side) and a workspace holding only the reviewed
    head cannot prove ancestry -- neither is ever returned.
    """
    if not repo or not os.path.isdir(str(repo)):
        return None
    repo = str(repo)
    reviewed = str(reviewed or "").strip()
    if not has_commit(repo, tip):
        return None
    if reviewed and not has_commit(repo, reviewed):
        return None
    return repo


# ── Read-only mirror of the authoritative git host (2026-11-01) ────────────
# A review of a DESCENDANT commit (the verdict-artifact commit a review job
# pushes) can only be judged by asking git where both commits live. Review
# workspaces live on the WORKER hosts; the doctor runs on the bus host, so the
# local-workspace answer was always "not reachable" and every such review was
# discarded (17 rows in review_head_mismatch). The git host holds both commits,
# so the doctor keeps one bare mirror per repo and fetches into it -- read-only,
# bounded (one fetch per repo per interval), and fail closed (any failure means
# "no mirror", i.e. the old head-exact rule).

_REPO_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
MIRROR_FETCH_INTERVAL = float(os.environ.get("HIVE_DOCTOR_GIT_FETCH_INTERVAL", "120"))
_MIRROR_FETCHED: dict[str, float] = {}
#: Whether the LAST fetch of each repo succeeded (read by :func:`refresh_mirrors`).
_MIRROR_OK: dict[str, bool] = {}
#: Mirror fetches for DIFFERENT repos run in parallel (bounded); one repo is
#: never fetched twice at once (its own lock).
MIRROR_FETCH_WORKERS = max(1, int(float(os.environ.get("HIVE_DOCTOR_GIT_FETCH_WORKERS", "4") or 4)))
_MIRROR_LOCKS: dict[str, threading.Lock] = {}
_MIRROR_LOCKS_GUARD = threading.Lock()


def _repo_lock(name: str) -> threading.Lock:
    with _MIRROR_LOCKS_GUARD:
        return _MIRROR_LOCKS.setdefault(name, threading.Lock())


def reset_mirror_throttle() -> None:
    """Forget the per-repo fetch times (tests, a deliberate refresh)."""
    _MIRROR_FETCHED.clear()
    _MIRROR_OK.clear()


#: One bounded retry after this many seconds (live 2026-11-02: at start-up the
#: doctor asks the git host for several repos within a second and the host
#: refuses some of the ssh connections; a one-shot fetch then left the repo
#: unanswerable for a whole throttle interval).
MIRROR_FETCH_RETRY_DELAY = float(os.environ.get("HIVE_DOCTOR_GIT_FETCH_RETRY_DELAY", "2.0"))


def _fetch_sleep(seconds: float) -> None:
    """The retry backoff (a module hook so tests never really sleep)."""
    import time as _time

    _time.sleep(max(0.0, float(seconds)))


#: The ssh TRANSPORT variables a mirror fetch keeps from the doctor's own
#: environment (live 2026-11-02: the hermetic env dropped ``GIT_SSH_COMMAND``,
#: the variable the deployment sets so ssh finds its key and known-hosts file,
#: and every fetch from the container failed "Host key verification failed",
#: exit 128). They choose HOW to reach the git host, never which repository,
#: index or config git reads.
_FETCH_TRANSPORT_KEYS = ("GIT_SSH_COMMAND", "GIT_SSH", "GIT_SSH_VARIANT")


def _fetch_env() -> dict:
    """The hermetic env plus the deployment's own ssh transport (fetches only)."""
    env = _git_env()
    for key in _FETCH_TRANSPORT_KEYS:
        value = os.environ.get(key)
        if value:
            env[key] = value
    return env


def _fetch_into_mirror(cache: str, url: str) -> bool:
    """A read-only fetch of every branch into the bare mirror; ``False`` on any failure.

    One retry after :data:`MIRROR_FETCH_RETRY_DELAY` -- bounded, never a loop:
    a host that refuses twice is down for this interval and the caller fails
    closed."""
    args = ("fetch", "--quiet", "--no-tags", "--prune", url, "+refs/heads/*:refs/heads/*")
    code, _ = _git(cache, *args)
    if code == 0:
        return True
    log.info("git mirror fetch exit %s for %s; retrying once in %.1fs", code, url, MIRROR_FETCH_RETRY_DELAY)
    _fetch_sleep(MIRROR_FETCH_RETRY_DELAY)
    code, _ = _git(cache, *args)
    return code == 0


def mirror_checkout(
    repo_name: str | None,
    tip: str,
    reviewed: str | None,
    *,
    base: str | None,
    cache_root: str | None,
    now: float | None = None,
    refresh: bool = False,
) -> str | None:
    """A bare mirror of ``<base>/<repo_name>.git`` that holds BOTH commits, or None.

    ``repo_name`` is a NAME (letters, digits, ``._-``), never a path. The mirror
    is created on first use and fetched at most once per repo per
    ``MIRROR_FETCH_INTERVAL`` -- an unknown commit never makes the doctor fetch
    on every sweep. Nothing here ever pushes.

    ``refresh`` (the settle probes): fetch even when the commits are already
    held, still at most once per interval, because the question is about the
    TARGET branch, which moves (live 2026-11-02: fleet-ops main merged a row
    whose head the mirror already held, and the stale main said "not merged"
    for ever). A failed refresh answers from what is held: a stale target can
    only under-prove a merge, never invent one."""
    name = str(repo_name or "").strip()
    if not base or not cache_root or not _REPO_NAME_RE.fullmatch(name) or ".." in name or name.endswith(".git"):
        return None
    with _repo_lock(name):
        return _mirror_checkout_locked(name, tip, reviewed, base=base, cache_root=cache_root, now=now, refresh=refresh)


def _mirror_checkout_locked(
    name: str, tip: str, reviewed: str | None, *, base: str, cache_root: str, now: float | None, refresh: bool
) -> str | None:
    cache = os.path.join(str(cache_root), name + ".git")
    try:
        if not os.path.isdir(cache):
            os.makedirs(str(cache_root), exist_ok=True)
            init = subprocess.run(
                ["git", "init", "--bare", "-q", cache], capture_output=True, text=True, timeout=GIT_TIMEOUT, check=False
            )
            if init.returncode != 0:
                return None
    except (OSError, subprocess.SubprocessError) as exc:
        log.warning("git mirror %s unavailable: %s", name, exc)
        return None
    held = checkout_for(cache, tip, reviewed)
    if held and not refresh:
        return held
    import time as _time

    stamp = _time.time() if now is None else float(now)
    last = _MIRROR_FETCHED.get(name)
    if last is not None and stamp - last < MIRROR_FETCH_INTERVAL:
        return held
    _MIRROR_FETCHED[name] = stamp  # recorded BEFORE the fetch: a failing host is not hammered either
    ok = _fetch_into_mirror(cache, str(base).rstrip("/") + "/" + name + ".git")
    _MIRROR_OK[name] = ok
    if not ok:
        log.warning("git mirror fetch failed for %s", name)
        return held
    return checkout_for(cache, tip, reviewed)


def refresh_mirrors(
    repo_names, *, base: str | None, cache_root: str | None, now: float | None = None, workers: int | None = None
) -> dict[str, bool]:
    """Refresh the mirror of every named repo, DIFFERENT repos in parallel (bounded pool).

    Each repo keeps its own per-interval throttle and its one retry
    (:func:`mirror_checkout` with ``refresh``), so a later read in the same
    cycle finds it fresh and fetches nothing. One repo failing (or raising)
    never blocks or fails the others: it is ``False`` here and its readers
    fail closed as before."""
    from concurrent.futures import ThreadPoolExecutor

    names = sorted({str(n or "").strip() for n in repo_names or [] if str(n or "").strip()})
    if not names or not base or not cache_root:
        return {}

    def one(name: str) -> bool:
        try:
            # tip "" asks for no commit: the call only creates/fetches the mirror.
            mirror_checkout(name, "", None, base=base, cache_root=cache_root, now=now, refresh=True)
            return bool(_MIRROR_OK.get(name))
        except Exception as exc:  # noqa: BLE001 -- one repo never takes the others down
            log.warning("git mirror refresh failed for %s: %s", name, exc)
            return False

    with ThreadPoolExecutor(max_workers=min(len(names), workers or MIRROR_FETCH_WORKERS)) as pool:
        return dict(zip(names, pool.map(one, names), strict=True))
