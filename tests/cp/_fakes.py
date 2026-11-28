"""FakeForgejo test double and factory for the Forgejo adapter test modules.

Extracted from ``test_forge_forgejo_20261106.py`` so that other test modules
in this directory can reach the fakes without ``sys.path`` mutation or
``importlib`` file-path loading. This module is self-contained: it imports
only from ``hive.cp`` (the production package) and the standard library.
"""

from __future__ import annotations

from urllib.parse import parse_qs, urlsplit

from hive.cp.forge_forgejo import ForgejoAdapter

BASE = "https://forgejo.example.invalid"
OWNER = "graeae"
REPO = "graeae-hive"
HEAD_SHA = "a" * 40
FEATURE = "hv/forge-forgejo-adapter-20261106"
TOKEN = "s3cr3t-token-value"


def _pull(
    number=7,
    *,
    head=FEATURE,
    base="main",
    sha=HEAD_SHA,
    state="open",
    merged=False,
    mergeable=True,
    approvals=0,
    user="jo",
) -> dict:
    return {
        "number": number,
        "state": state,
        "merged": merged,
        "mergeable": mergeable,
        "approvals": approvals,
        "user": {"login": user},
        "head": {"ref": head, "sha": sha},
        "base": {"ref": base, "sha": "b" * 40},
    }


class FakeForgejo:
    """An in-memory Forgejo: real URL shapes, recorded calls, simple in-memory state."""

    def __init__(self, *, protected_approvals: int | None = 1) -> None:
        self.calls: list[dict] = []
        self.requests = 0
        #: url path -> the first path segment that is a state override, e.g. {"merge": 405}
        self.failures: dict[str, tuple[int, dict]] = {}
        #: marker -> the Nth matching request (1-based) the failure starts at.
        #: A merge reads the pull BEFORE the merge call and again AFTER it, so
        #: failing only the read-back needs "from the second match on".
        self.failures_after: dict[str, int] = {}
        #: how many requests each failure marker has matched so far
        self._matches_seen: dict[str, int] = {}
        # When set, a merge deletes the pull: merged and the branch gone, so the
        # read-back 404s. Models the race the merge handler has to get right.
        self.after_merge_gone = False
        self.pulls: dict[int, dict] = {}
        self.statuses: dict[str, list[dict]] = {}
        self.required_approvals = protected_approvals
        self._next = 1
        #: an extra top-level key the server echoes back (used by the leak tests)
        self.echo: dict = {}

    # -- helpers a test reads ------------------------------------------

    def add_pull(self, number: int = 7, **kwargs) -> dict:
        pull = _pull(number, **kwargs)
        self.pulls[pull["number"]] = pull
        self._next = max(self._next, pull["number"] + 1)
        return pull

    def paths(self, method: str | None = None) -> list[str]:
        return [c["path"] for c in self.calls if method is None or c["method"] == method]

    def calls_for(self, method: str, path: str) -> list[dict]:
        return [c for c in self.calls if c["method"] == method and c["path"] == path]

    # -- the HttpPort surface ------------------------------------------

    def request(self, method: str, url: str, headers=None, json=None):
        self.requests += 1
        parts = urlsplit(url)
        assert parts.netloc == "forgejo.example.invalid", parts.netloc
        path = parts.path
        query = parse_qs(parts.query)
        self.calls.append(
            {"method": method.upper(), "path": path, "query": query, "json": json, "headers": dict(headers or {})}
        )
        for marker, (status, body) in self.failures.items():
            if not self._matches(marker, method.upper(), path, query):
                continue
            seen = self._matches_seen.get(marker, 0) + 1
            self._matches_seen[marker] = seen
            if seen < self.failures_after.get(marker, 1):
                continue
            return status, body
        return self._route(method.upper(), path, query, json)

    @staticmethod
    def _matches(marker: str, method: str, path: str, query: dict) -> bool:
        """Whether a failure marker applies to this request.

        A marker is one of:

        * ``"METHOD /path"`` -- the method must match AND the path must start
          with the given prefix. This is how a test fails ONLY the read-back
          of a merge without failing the merge call itself, which a bare path
          substring cannot express (the read-back path is a prefix of the
          merge path).
        * ``"/path?query"`` -- the path and the raw query must match, so a
          listing can be failed without failing every other pull request.
        * ``"/path"`` -- a plain substring of the path (any method).
        """
        wanted_method = None
        wanted = marker
        if " " in marker:
            wanted_method, _, wanted = marker.partition(" ")
        if wanted_method is not None and wanted_method.upper() != method:
            return False
        if "?" in wanted:
            base, _, raw_query = wanted.partition("?")
            if base not in path:
                return False
            wanted_pairs = parse_qs(raw_query)
            return all(query.get(key) == value for key, value in wanted_pairs.items())
        return wanted in path

    def _route(self, method: str, path: str, query: dict, body):
        prefix = f"/api/v1/repos/{OWNER}/{REPO}"
        if not path.startswith(prefix):
            return 404, {"message": "no such repo"}
        rest = path[len(prefix) :]
        if rest == "/pulls" and method == "GET":
            wanted = query.get("state", ["open"])[0]
            listed = [p for p in self.pulls.values() if wanted == "all" or (p["state"] == "open" and not p["merged"])]
            listed = [dict(p, **self.echo) for p in listed]
            # Forgejo pages a listing: ``limit``/``page`` are honoured here so
            # a test can prove the adapter walks the pages.
            limit = int(query.get("limit", [len(listed) or 1])[0])
            page = int(query.get("page", ["1"])[0])
            start = (page - 1) * limit
            return 200, listed[start : start + limit]
        if rest == "/pulls" and method == "POST":
            for pull in self.pulls.values():
                if pull["head"]["ref"] == body["head"] and pull["base"]["ref"] == body["base"]:
                    return 409, {"message": "pull request already exists"}
            pull = self.add_pull(number=self._next, head=body["head"], base=body["base"])
            pull["title"] = body.get("title", "")
            return 201, dict(pull)
        if rest.startswith("/pulls/"):
            tail = rest[len("/pulls/") :]
            number_text, _, action = tail.partition("/")
            try:
                number = int(number_text)
            except ValueError:
                return 404, {"message": "no such pull"}
            pull = self.pulls.get(number)
            if pull is None:
                return 404, {"message": "pull request does not exist"}
            if not action and method == "GET":
                return 200, dict(pull)
            if not action and method == "PATCH":
                pull.update({k: body[k] for k in ("title", "body", "state") if k in body})
                return 200, dict(pull)
            if action == "reviews" and method == "POST":
                pull["approvals"] = pull.get("approvals", 0) + 1
                return 200, {"id": 1, "state": "APPROVED"}
            if action == "merge" and method == "POST":
                if not pull["mergeable"]:
                    return 405, {"message": "Not all required status checks successful"}
                pending = any(s["state"] != "success" for s in self.statuses.get(pull["head"]["sha"], []))
                if pending:
                    return 405, {"message": "Not all required status checks successful"}
                pull["state"] = "closed"
                pull["merged"] = True
                if self.after_merge_gone:
                    del self.pulls[number]
                return 200, {"merged": True}
            if action.startswith("update") and method == "POST":
                assert query.get("style") == ["rebase"], query
                pull["head"] = {**pull["head"], "sha": "c" * 40}
                self.echo = {}
                return 200, True
            return 404, {"message": f"no such action {action}"}
        if rest == "/branch_protections" and method == "POST":
            self.required_approvals = body["required_approvals"]
            return 201, {"branch_name": body["branch_name"], **body}
        if rest.startswith("/branch_protections/") and method == "GET":
            if self.required_approvals is None:
                return 404, {"message": "no protection"}
            return 200, {"branch_name": rest.rsplit("/", 1)[-1], "required_approvals": self.required_approvals}
        if rest.startswith("/commits/") and rest.endswith("/statuses"):
            sha = rest[len("/commits/") : -len("/statuses")]
            newest = self.statuses.get(sha, [])
            # Forgejo lists newest first. ``state`` and ``status`` are the same
            # value: the create body calls it ``state``, the read calls it ``status``.
            return 200, [{**entry, "status": entry["state"]} for entry in reversed(newest)]
        if rest.startswith("/statuses/") and method == "POST":
            sha = rest[len("/statuses/") :]
            self.statuses.setdefault(sha, []).append(dict(body))
            return 201, {**body, "status": body["state"]}
        return 404, {"message": f"unrouted {method} {rest}"}


def forgejo(fake: FakeForgejo | None = None, **kwargs) -> tuple[ForgejoAdapter, FakeForgejo]:
    fake = fake or FakeForgejo()
    adapter = ForgejoAdapter(BASE, OWNER, fake, TOKEN, **kwargs)
    return adapter, fake
