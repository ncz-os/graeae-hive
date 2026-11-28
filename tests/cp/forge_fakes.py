"""Test doubles for the forge adapter tests: no network, no real git.

The fakes record the calls they receive so a test can assert that a blocked
gate or a rejected refspec produced NO push and NO merge-request write.
"""

from __future__ import annotations

from hive.cp.forge_gitlab import ForgeAdapter, ForgeConfig, GateResult, GitResult, HttpResponse, Project

GITLAB_SHA = "a" * 40
ARGONAS_SHA = "b" * 40
MERGE_SHA = "c" * 40
MR_LIST = "/projects/42/merge_requests"
MR_7 = "/projects/42/merge_requests/7"


def commit_log(*commits: tuple[str, str, str]) -> str:
    """Render (author name, author email, message) triples as the git log the gates read."""
    return "".join(f"{'f' * 40}\x00{name}\x00{email}\x00{message}\x1e" for name, email, message in commits)


CLEAN_LOG = commit_log(("Jo Operator", "jo@example.invalid", "fix: tidy the placer\n"))


class FakeGit:
    """Scripted GitRunner: longest matching argument prefix wins; default is success with no output."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, ...]] = []
        self.responses: dict[tuple[str, ...], tuple[int, str, str]] = {}

    def on(self, *prefix: str, rc: int = 0, out: str = "", err: str = "") -> FakeGit:
        self.responses[tuple(prefix)] = (rc, out, err)
        return self

    def run(self, args, cwd):  # noqa: ARG002 - cwd is part of the port
        self.calls.append(tuple(args))
        for key in sorted(self.responses, key=len, reverse=True):
            if tuple(args[: len(key)]) == key:
                rc, out, err = self.responses[key]
                return GitResult(rc, out, err)
        return GitResult(0, "", "")

    def pushes(self) -> list[tuple[str, ...]]:
        return [call for call in self.calls if call and call[0] == "push"]


class FakeHttp:
    """Scripted HttpClient keyed by (method, path); records every request."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict | None]] = []
        self.responses: dict[tuple[str, str], HttpResponse] = {}

    def on(self, method: str, path: str, status: int, body=None) -> FakeHttp:
        self.responses[(method.upper(), path)] = HttpResponse(status, body)
        return self

    def request(self, method, path, *, params=None, json=None):
        self.calls.append((method.upper(), path, json))
        response = self.responses.get((method.upper(), path))
        if response is None:
            return HttpResponse(404, {"message": "404 Not Found"})
        return response

    def writes(self) -> list[tuple[str, str, dict | None]]:
        return [call for call in self.calls if call[0] in {"POST", "PUT", "DELETE"}]


def clean_gate(git_dir, rev_range):  # noqa: ARG001 - port signature
    return GateResult("secret", True, ())


def failing_gate(name):
    def gate(git_dir, rev_range):  # noqa: ARG001 - port signature
        return GateResult(name, False, (f"{name}: planted finding",))

    return gate


def project(name="graeae-hive", **overrides) -> Project:
    fields = {"name": name, "gitlab_id": 42, "git_dir": "/srv/checkouts/" + name, "default_branch": "main"}
    fields.update(overrides)
    return Project(**fields)


def adapter(
    git: FakeGit | None = None,
    http: FakeHttp | None = None,
    mode: str = "live",
    secret_gate=clean_gate,
    scrub_rules=clean_gate,
    allowed_emails=("jo@example.invalid",),
    decisions: list | None = None,
    **config_overrides,
) -> tuple[ForgeAdapter, FakeGit, FakeHttp, list]:
    git = git or FakeGit()
    http = http or FakeHttp()
    sink: list = [] if decisions is None else decisions
    config = ForgeConfig(mode=mode, allowed_author_emails=frozenset(allowed_emails), **config_overrides)
    forge = ForgeAdapter(
        config,
        http=http,
        git=git,
        clock=lambda: 1_700_000_000.0,
        decisions=sink.append,
        secret_gate=secret_gate,
        scrub_rules=scrub_rules,
    )
    return forge, git, http, sink


def git_with_log(log: str = CLEAN_LOG) -> FakeGit:
    return FakeGit().on("log", out=log)


def mirror_git(gitlab=GITLAB_SHA, argonas=ARGONAS_SHA, argonas_only=0, gitlab_only=0, related=True) -> FakeGit:
    """A checkout whose gitlab/main and argonas/main tracking refs resolve as given."""
    git = FakeGit()
    for remote, sha in (("gitlab", gitlab), ("argonas", argonas)):
        ref = f"refs/remotes/{remote}/main^{{commit}}"
        git.on("rev-parse", "--verify", "-q", ref, rc=0 if sha else 1, out=(sha or "") + "\n")
    git.on("merge-base", rc=0 if related else 1, out=("e" * 40 + "\n") if related else "")
    git.on("rev-list", "--left-right", "--count", out=f"{argonas_only}\t{gitlab_only}\n")
    return git


def merge_http(pipeline_status="success", jobs_enabled=True, existing=True) -> FakeHttp:
    """GitLab project 42 with MR !7 from hv/x to main in the given pipeline state."""
    head = {"status": pipeline_status, "id": 99} if pipeline_status else None
    mr = {
        "iid": 7,
        "sha": GITLAB_SHA,
        "state": "opened",
        "head_pipeline": head,
        "source_branch": "hv/x",
        "target_branch": "main",
    }
    http = FakeHttp()
    http.on("GET", "/projects/42", 200, {"id": 42, "jobs_enabled": jobs_enabled, "default_branch": "main"})
    http.on("GET", MR_LIST, 200, [mr] if existing else [])
    http.on("POST", MR_LIST, 201, mr)
    http.on("GET", MR_7, 200, mr)
    http.on("PUT", MR_7 + "/merge", 200, {**mr, "state": "merged", "merge_commit_sha": MERGE_SHA})
    return http
