"""Characterisation tests for ``hive/registry.py`` (2026-11-02).

Pins the CURRENT behaviour of the repo-registry discovery module — normal,
edge and error cases — so a future refactor fails loudly instead of drifting.
Every test is offline: the HTTP layer and the SSH subprocess are mocked,
credentials come from a fake ``_keys`` / fake ``get_settings``, and all files
live in temp dirs. No network, no real NAS, no ``~/.api_keys_master.json``.

What is pinned, per public object:

* ``slugify``            — correlation key normalisation (normal + edge).
* ``argonas_ssh_url``    — URL shape, and the skip + one-shot warning when
                           ``ARGONAS_SSH_HOST`` is unset.
* ``argonas_nfs_path``   — the NFS spelling of the bare path.
* ``_http_json``         — 200/parse-error/HTTPError/transport-error shapes,
                           and the fixed 25s timeout + User-Agent header.
* ``_keys``              — missing / malformed key file -> ``{}``.
* ``discover_gitlab``    — pagination stop, per_page, facet mapping,
                           non-list / 404 bodies, first-wins duplicate slugs.
* ``discover_github``    — same pagination shape; hard stop at 10 pages even
                           on full pages.
* ``discover_argonas``   — host skip, ssh/sshpass command construction,
                           stdout parsing, subprocess error swallowing.
* ``discover_buildkite`` — slug from repository vs. fallback to pipeline
                           slug; page cap.
* ``discover_r2``        — dict shape / non-dict body / 403 shapes.
* ``correlate``          — merge order, source-tag order, facet overwrite.
* ``merge_overlay``      — curated-field application, slugified keys,
                           entry creation, "overlay" tag once, id reset.
* ``build_registry``     — credential precedence (arg > settings > key file),
                           skip handling, empty-settings + empty-key-file,
                           argonas tagging, clone recipes, sorted output,
                           _meta aggregation, overlay missing/malformed.

The current code is believed correct; any behaviour that looks like a defect
is pinned as ``@unittest.expectedFailure`` (the unittest analogue of
``pytest.mark.xfail(strict=True)``) with a comment and reported.
"""

from __future__ import annotations

import io
import json
import subprocess
import tempfile
import unittest
import urllib.error
from pathlib import Path
from unittest import mock

import hive.core.fleet_inventory as fleet_inventory
import hive.registry as reg


class _SettingsRow:
    """Fake ``hive.core.config.Settings`` exposing ONLY the five fields
    ``build_registry`` reads; any other attribute raises, so a future build
    that starts reading new settings fails loudly here instead of reading
    the live host's real configuration."""

    def __init__(self, **overrides):
        base = {
            "gitlab_pat": "",
            "github_pat": "",
            "buildkite_api_token": "",
            "r2_account_id": "",
            "cloudflare_r2_api_token": "",
            "argonas_ssh_pass": "",
        }
        base.update(overrides)
        object.__setattr__(self, "_fields", base)

    def __getattribute__(self, name):
        if name.startswith("_"):
            return object.__getattribute__(self, name)
        fields = object.__getattribute__(self, "_fields")
        if name in fields:
            return fields[name]
        raise AttributeError(f"unexpected settings read: {name!r}")


def _reset_warnings():
    fleet_inventory._warned.clear()


def _fake_response(status, payload):
    """A fake ``urlopen`` context manager yielding a canned body."""
    buf = io.BytesIO(json.dumps(payload).encode())
    buf.status = status  # type: ignore[attr-defined]
    return buf


# --------------------------------------------------------------------------- #
# slugify
# --------------------------------------------------------------------------- #
class SlugifyTests(unittest.TestCase):
    def test_plain_name(self):
        self.assertEqual(reg.slugify("Graveae-Hive"), "graveae-hive")

    def test_namespace_path_takes_last_segment(self):
        self.assertEqual(reg.slugify("ncz-os/graeae-hive-mind"), "graeae-hive-mind")

    def test_git_suffix_stripped(self):
        self.assertEqual(reg.slugify("/mnt/datapool/git/MyRepo.git"), "myrepo")

    def test_trailing_slash_then_git(self):
        self.assertEqual(reg.slugify("owner/repo.git/"), "repo")

    def test_whitespace_stripped(self):
        self.assertEqual(reg.slugify("  spaced repo  "), "spaced repo")

    def test_case_lowered_after_split(self):
        self.assertEqual(reg.slugify("Owner/My-Repo"), "my-repo")

    def test_uppercase_git_suffix_not_stripped(self):
        # Characterisation: only the literal lowercase ".git" suffix is
        # stripped, so "My-Repo.GIT" keeps its suffix (no .lower before rstrip).
        self.assertEqual(reg.slugify("Owner/My-Repo.GIT"), "my-repo.git")

    def test_git_only_stripped_from_end(self):
        # ".git" mid-name is NOT a suffix; only the trailing form is dropped.
        self.assertEqual(reg.slugify("repo.git.bak"), "repo.git.bak")


# --------------------------------------------------------------------------- #
# argonas url / path helpers
# --------------------------------------------------------------------------- #
class ArgonasHelperTests(unittest.TestCase):
    def setUp(self):
        _reset_warnings()

    def tearDown(self):
        _reset_warnings()

    def test_nfs_path_shape(self):
        self.assertEqual(reg.argonas_nfs_path("graeae-hive"), "/mnt/argonas_git/graeae-hive.git")

    def test_ssh_url_shape_when_host_set(self):
        with mock.patch.object(reg, "ARGONAS_SSH_HOST", "192.0.2.101"):
            self.assertEqual(
                reg.argonas_ssh_url("graeae-hive"),
                "ssh://jasonperlow@192.0.2.101/mnt/datapool/git/graeae-hive.git",
            )

    def test_ssh_url_empty_and_warns_when_host_unset(self):
        with mock.patch.object(reg, "ARGONAS_SSH_HOST", ""):
            with self.assertLogs("hive.fleet_inventory", level="WARNING") as logs:
                self.assertEqual(reg.argonas_ssh_url("graeae-hive"), "")
                # Second call with the same key is silent: one line per problem.
                self.assertEqual(reg.argonas_ssh_url("other"), "")
            self.assertEqual(len(logs.output), 1)
            self.assertIn("ARGONAS_SSH_HOST is not set", logs.output[0])


# --------------------------------------------------------------------------- #
# _http_json
# --------------------------------------------------------------------------- #
class HttpJsonTests(unittest.TestCase):
    def test_success_returns_status_and_parsed_body(self):
        calls = {}

        def fake_urlopen(req, timeout=None):
            calls["req"] = req
            calls["timeout"] = timeout
            return _fake_response(200, {"a": 1})

        with mock.patch.object(reg.urllib.request, "urlopen", side_effect=fake_urlopen):
            status, body = reg._http_json("https://example.invalid/x", {"H": "v"})
        self.assertEqual(status, 200)
        self.assertEqual(body, {"a": 1})
        # The fixed 25s timeout and the pinned User-Agent are the contract.
        self.assertEqual(calls["timeout"], 25)
        self.assertEqual(calls["req"].headers.get("H"), "v")
        self.assertEqual(calls["req"].get_header("User-agent"), "hive-registry")

    def test_unexpected_exception_returns_zero_and_none(self):
        # The bare ``except Exception`` branch: any non-HTTP failure (a
        # ValueError from the Request constructor for a malformed URL, a
        # socket reset, ...) degrades to (0, None).
        def fake_urlopen(req, timeout=None):
            raise ValueError("unknown url type")

        def fake_request(url, headers=None, **kw):
            return mock.Mock(full_url=url, headers=headers or {})

        with (
            mock.patch.object(reg.urllib.request, "Request", side_effect=fake_request),
            mock.patch.object(reg.urllib.request, "urlopen", side_effect=fake_urlopen),
        ):
            self.assertEqual(reg._http_json("://bad-url", {}), (0, None))

    def test_http_error_returns_code_and_none(self):
        def fake_urlopen(req, timeout=None):
            raise urllib.error.HTTPError("u", 404, "Not Found", {}, io.BytesIO(b"{}"))

        with mock.patch.object(reg.urllib.request, "urlopen", side_effect=fake_urlopen):
            self.assertEqual(reg._http_json("https://example.invalid/x", {}), (404, None))

    def test_transport_error_returns_zero_and_none(self):
        def fake_urlopen(req, timeout=None):
            raise urllib.error.URLError("connection refused")

        with mock.patch.object(reg.urllib.request, "urlopen", side_effect=fake_urlopen):
            self.assertEqual(reg._http_json("https://example.invalid/x", {}), (0, None))

    def test_unparseable_body_returns_zero_and_none(self):
        buf = io.BytesIO(b"not json at all")
        buf.status = 200  # type: ignore[attr-defined]
        with mock.patch.object(reg.urllib.request, "urlopen", return_value=buf):
            self.assertEqual(reg._http_json("https://example.invalid/x", {}), (0, None))


# --------------------------------------------------------------------------- #
# _keys
# --------------------------------------------------------------------------- #
class KeysTests(unittest.TestCase):
    def test_missing_file_is_empty_dict(self):
        with mock.patch.object(reg, "_API_KEYS", Path("/nonexistent/.api_keys_master.json")):
            self.assertEqual(reg._keys(), {})

    def test_malformed_json_is_empty_dict(self):
        with tempfile.TemporaryDirectory() as td:
            bad = Path(td) / "keys.json"
            bad.write_text("{ not json")
            with mock.patch.object(reg, "_API_KEYS", bad):
                self.assertEqual(reg._keys(), {})

    def test_valid_file_is_parsed(self):
        with tempfile.TemporaryDirectory() as td:
            good = Path(td) / "keys.json"
            good.write_text(json.dumps({"gitlab": {"ncz_os_pat": "x"}}))
            with mock.patch.object(reg, "_API_KEYS", good):
                self.assertEqual(reg._keys(), {"gitlab": {"ncz_os_pat": "x"}})


# --------------------------------------------------------------------------- #
# discover_gitlab
# --------------------------------------------------------------------------- #
class DiscoverGitlabTests(unittest.TestCase):
    def _page(self, slugs):
        return [
            {
                "path_with_namespace": f"ncz-os/{s}",
                "web_url": f"https://gitlab.com/ncz-os/{s}",
                "ssh_url_to_repo": f"git@gitlab.com:ncz-os/{s}.git",
                "http_url_to_repo": f"https://gitlab.com/ncz-os/{s}.git",
                "visibility": "internal",
                "default_branch": "master",
                "last_activity_at": "2026-01-01T00:00:00Z",
            }
            for s in slugs
        ]

    def test_single_page_maps_facet_by_slug(self):
        with mock.patch.object(reg, "_http_json", return_value=(200, self._page(["alpha", "beta"]))):
            out = reg.discover_gitlab("pat")
        self.assertEqual(set(out), {"alpha", "beta"})
        entry = out["alpha"]["gitlab"]
        self.assertEqual(entry["path_with_namespace"], "ncz-os/alpha")
        self.assertEqual(entry["url"], "https://gitlab.com/ncz-os/alpha")
        self.assertEqual(entry["ssh_url_to_repo"], "git@gitlab.com:ncz-os/alpha.git")
        self.assertEqual(entry["visibility"], "internal")
        self.assertEqual(entry["default_branch"], "master")

    def test_missing_optional_facet_fields_are_none(self):
        # Only path_with_namespace is required; every other facet field comes
        # from .get() and is None when the API omits it.
        with mock.patch.object(reg, "_http_json", return_value=(200, [{"path_with_namespace": "o/bare"}])):
            out = reg.discover_gitlab("pat")
        self.assertEqual(
            out["bare"]["gitlab"],
            {
                "path_with_namespace": "o/bare",
                "url": None,
                "ssh_url_to_repo": None,
                "http_url_to_repo": None,
                "visibility": None,
                "default_branch": None,
                "last_activity_at": None,
            },
        )

    def test_paginates_until_short_page(self):
        full = self._page([f"p{i}" for i in range(100)])
        short = self._page(["last"])
        responses = iter([(200, full), (200, short)])
        with mock.patch.object(reg, "_http_json", side_effect=lambda url, headers: next(responses)) as m:
            out = reg.discover_gitlab("pat")
        self.assertEqual(len(m.call_args_list), 2)
        self.assertIn("last", out)
        self.assertEqual(len(out), 101)
        self.assertIn("page=1", m.call_args_list[0].args[0])
        self.assertIn("page=2", m.call_args_list[1].args[0])

    def test_non_list_body_breaks(self):
        with mock.patch.object(reg, "_http_json", return_value=(200, {"oops": True})):
            self.assertEqual(reg.discover_gitlab("pat"), {})

    def test_http_404_breaks(self):
        with mock.patch.object(reg, "_http_json", return_value=(404, None)):
            self.assertEqual(reg.discover_gitlab("pat"), {})

    def test_duplicate_slug_later_page_value_wins(self):
        # Two different namespaces resolve to the same slug. ``setdefault``
        # creates the facet dict once, but each occurrence then OVERWRITES the
        # facet's keys — so the last-seen value for a given key wins.
        body = [
            {"path_with_namespace": "a/repo", "default_branch": "first"},
            {"path_with_namespace": "b/repo", "default_branch": "second"},
        ]
        with mock.patch.object(reg, "_http_json", return_value=(200, body)):
            out = reg.discover_gitlab("pat")
        self.assertEqual(out["repo"]["gitlab"]["default_branch"], "second")
        self.assertEqual(out["repo"]["gitlab"]["path_with_namespace"], "b/repo")

    def test_pat_is_sent_as_private_token(self):
        seen = {}

        def fake_http(url, headers):
            seen.update(headers)
            return (200, [])

        with mock.patch.object(reg, "_http_json", side_effect=fake_http):
            reg.discover_gitlab("secret-pat")
        self.assertEqual(seen.get("PRIVATE-TOKEN"), "secret-pat")


# --------------------------------------------------------------------------- #
# discover_github
# --------------------------------------------------------------------------- #
class DiscoverGithubTests(unittest.TestCase):
    def _repo(self, name):
        return {
            "full_name": f"octo/{name}",
            "html_url": f"https://github.com/octo/{name}",
            "ssh_url": f"git@github.com:octo/{name}.git",
            "clone_url": f"https://github.com/octo/{name}.git",
            "private": False,
            "default_branch": "main",
            "pushed_at": "2026-01-01T00:00:00Z",
        }

    def test_single_page_maps_facet(self):
        with mock.patch.object(reg, "_http_json", return_value=(200, [self._repo("g1")])):
            out = reg.discover_github("tok")
        self.assertEqual(out["g1"]["github"]["full_name"], "octo/g1")
        self.assertEqual(out["g1"]["github"]["default_branch"], "main")

    def test_short_page_stops_pagination(self):
        # A page shorter than per_page (100) ends the loop after one request.
        with mock.patch.object(reg, "_http_json", return_value=(200, [self._repo("g1")])) as m:
            out = reg.discover_github("tok")
        self.assertEqual(list(out), ["g1"])
        self.assertEqual(len(m.call_args_list), 1)

    def test_full_then_short_page(self):
        full = [self._repo(f"r{i}") for i in range(100)]
        short = [self._repo("last")]
        responses = iter([(200, full), (200, short)])
        with mock.patch.object(reg, "_http_json", side_effect=lambda url, headers: next(responses)) as m:
            out = reg.discover_github("tok")
        self.assertEqual(len(out), 101)
        self.assertIn("last", out)
        self.assertIn("page=2", m.call_args_list[1].args[0])

    def test_404_breaks(self):
        with mock.patch.object(reg, "_http_json", return_value=(404, None)) as m:
            self.assertEqual(reg.discover_github("tok"), {})
        self.assertEqual(len(m.call_args_list), 1)

    def test_hard_stops_at_ten_pages_even_on_full_pages(self):
        # Pin the page cap: 10 full pages are consumed, the 11th is never
        # requested. (No loop, bounded by design.)
        full = [self._repo(f"r{i}") for i in range(100)]
        with mock.patch.object(reg, "_http_json", return_value=(200, full)) as m:
            out = reg.discover_github("tok")
        self.assertEqual(len(m.call_args_list), 10)
        self.assertEqual(len(out), 100)
        self.assertIn("page=10", m.call_args_list[-1].args[0])

    def test_token_is_sent_as_auth_header(self):
        seen = {}

        def fake_http(url, headers):
            seen.update(headers)
            return (200, [])

        with mock.patch.object(reg, "_http_json", side_effect=fake_http):
            reg.discover_github("tok-123")
        self.assertEqual(seen.get("Authorization"), "token tok-123")

    def test_empty_list_breaks_immediately(self):
        with mock.patch.object(reg, "_http_json", return_value=(200, [])) as m:
            self.assertEqual(reg.discover_github("tok"), {})
        self.assertEqual(len(m.call_args_list), 1)


# --------------------------------------------------------------------------- #
# discover_argonas
# --------------------------------------------------------------------------- #
class DiscoverArgonasTests(unittest.TestCase):
    def setUp(self):
        _reset_warnings()

    def tearDown(self):
        _reset_warnings()

    def test_skips_and_warns_when_no_host(self):
        with mock.patch.object(reg, "ARGONAS_SSH_HOST", ""):
            with self.assertLogs("hive.fleet_inventory", level="WARNING") as logs:
                self.assertEqual(reg.discover_argonas(host=None), set())
            self.assertEqual(len(logs.output), 1)
            self.assertIn("ARGONAS_SSH_HOST is not set", logs.output[0])

    def test_explicit_empty_host_also_skips(self):
        # host="" is falsy: the module-level default does not rescue it.
        with mock.patch.object(reg, "ARGONAS_SSH_HOST", "192.0.2.101"):
            self.assertEqual(reg.discover_argonas(host=""), set())

    def test_parses_stdout_lines(self):
        proc = subprocess.CompletedProcess(
            args=[], returncode=0, stdout="/mnt/datapool/git/a.git\n/mnt/datapool/git/b.git\n", stderr=""
        )
        with mock.patch.object(reg.subprocess, "run", return_value=proc) as m:
            slugs = reg.discover_argonas(host="192.0.2.101")
        self.assertEqual(slugs, {"a", "b"})
        cmd = m.call_args.args[0]
        # The documented discovery shape: root user, pubkey off, 10s connect.
        self.assertEqual(cmd[0], "ssh")
        self.assertIn("PubkeyAuthentication=no", cmd)
        self.assertIn("StrictHostKeyChecking=no", cmd)
        self.assertIn("ConnectTimeout=10", cmd)
        self.assertIn("root@192.0.2.101", cmd)
        self.assertEqual(cmd[-1], "ls -d /mnt/datapool/git/*.git 2>/dev/null")

    def test_password_wraps_sshpass(self):
        proc = subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="")
        with mock.patch.object(reg.subprocess, "run", return_value=proc) as m:
            reg.discover_argonas(host="192.0.2.101", password="pw")
        cmd = m.call_args.args[0]
        self.assertEqual(cmd[:3], ["sshpass", "-e", "ssh"])
        self.assertEqual(m.call_args.kwargs["env"]["SSHPASS"], "pw")

    def test_file_not_found_returns_empty_set(self):
        with mock.patch.object(reg.subprocess, "run", side_effect=FileNotFoundError()):
            self.assertEqual(reg.discover_argonas(host="192.0.2.101"), set())

    def test_timeout_returns_empty_set(self):
        with mock.patch.object(reg.subprocess, "run", side_effect=subprocess.TimeoutExpired("ssh", 45)):
            self.assertEqual(reg.discover_argonas(host="192.0.2.101"), set())

    def test_only_git_lines_count(self):
        proc = subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout="/mnt/datapool/git/keep.git\n/mnt/datapool/git/keepdir.git\nstray.txt\n",
            stderr="noise",
        )
        with mock.patch.object(reg.subprocess, "run", return_value=proc):
            self.assertEqual(reg.discover_argonas(host="192.0.2.101"), {"keep", "keepdir"})


# --------------------------------------------------------------------------- #
# discover_buildkite
# --------------------------------------------------------------------------- #
class DiscoverBuildkiteTests(unittest.TestCase):
    def test_slug_from_repository_url(self):
        body = [
            {
                "slug": "pipe-a",
                "repository": "https://github.com/o/Repo-A.git",
                "default_branch": "main",
                "web_url": "w",
            }
        ]
        with mock.patch.object(reg, "_http_json", return_value=(200, body)):
            out = reg.discover_buildkite("tok", org="org-x")
        self.assertIn("repo-a", out)
        self.assertEqual(out["repo-a"]["buildkite"]["pipeline"], "pipe-a")
        self.assertEqual(out["repo-a"]["buildkite"]["org"], "org-x")

    def test_falls_back_to_pipeline_slug_when_no_repository(self):
        body = [{"slug": "pipe-only", "repository": None}]
        with mock.patch.object(reg, "_http_json", return_value=(200, body)):
            out = reg.discover_buildkite("tok")
        self.assertIn("pipe-only", out)

    def test_empty_repository_string_uses_pipeline_slug(self):
        body = [{"slug": "p2", "repository": ""}]
        with mock.patch.object(reg, "_http_json", return_value=(200, body)):
            out = reg.discover_buildkite("tok")
        self.assertIn("p2", out)

    def test_short_page_stops_pagination(self):
        with mock.patch.object(reg, "_http_json", return_value=(200, [{"slug": "p1", "repository": ""}])) as m:
            out = reg.discover_buildkite("tok")
        self.assertEqual(list(out), ["p1"])
        self.assertEqual(len(m.call_args_list), 1)

    def test_full_then_short_page(self):
        full = [{"slug": f"p{i}", "repository": ""} for i in range(100)]
        short = [{"slug": "last", "repository": ""}]
        responses = iter([(200, full), (200, short)])
        with mock.patch.object(reg, "_http_json", side_effect=lambda url, headers: next(responses)) as m:
            out = reg.discover_buildkite("tok")
        self.assertEqual(len(out), 101)
        self.assertIn("last", out)
        self.assertIn("page=2", m.call_args_list[1].args[0])

    def test_bearer_token_header(self):
        seen = {}

        def fake_http(url, headers):
            seen.update(headers)
            return (200, [])

        with mock.patch.object(reg, "_http_json", side_effect=fake_http):
            reg.discover_buildkite("bk-token")
        self.assertEqual(seen.get("Authorization"), "Bearer bk-token")

    def test_org_default_is_ncz_os(self):
        seen = {}

        def fake_http(url, headers):
            seen["url"] = url
            return (200, [])

        with mock.patch.object(reg, "_http_json", side_effect=fake_http):
            reg.discover_buildkite("tok")
        self.assertIn("/organizations/ncz-os/pipelines", seen["url"])

    def test_page_cap_at_ten(self):
        full = [{"slug": f"p{i}", "repository": ""} for i in range(100)]
        with mock.patch.object(reg, "_http_json", return_value=(200, full)) as m:
            out = reg.discover_buildkite("tok")
        self.assertEqual(len(m.call_args_list), 10)
        self.assertEqual(len(out), 100)


# --------------------------------------------------------------------------- #
# discover_r2
# --------------------------------------------------------------------------- #
class DiscoverR2Tests(unittest.TestCase):
    def test_returns_buckets_from_result(self):
        with mock.patch.object(
            reg, "_http_json", return_value=(200, {"result": {"buckets": [{"name": "b1"}, {"name": "b2"}]}})
        ):
            buckets = reg.discover_r2("acc", "tok")
        self.assertEqual([b["name"] for b in buckets], ["b1", "b2"])

    def test_non_dict_body_is_empty_list(self):
        with mock.patch.object(reg, "_http_json", return_value=(200, ["list-not-dict"])):
            self.assertEqual(reg.discover_r2("acc", "tok"), [])

    def test_http_error_is_empty_list(self):
        with mock.patch.object(reg, "_http_json", return_value=(403, None)):
            self.assertEqual(reg.discover_r2("acc", "tok"), [])

    def test_missing_result_key_is_empty_list(self):
        with mock.patch.object(reg, "_http_json", return_value=(200, {})):
            self.assertEqual(reg.discover_r2("acc", "tok"), [])


# --------------------------------------------------------------------------- #
# correlate
# --------------------------------------------------------------------------- #
class CorrelateTests(unittest.TestCase):
    def test_empty(self):
        self.assertEqual(reg.correlate(), {})

    def test_merge_preserves_source_order_and_facets(self):
        gl = {"repo": {"gitlab": {"default_branch": "master"}}}
        gh = {"repo": {"github": {"default_branch": "main"}}, "only-gh": {"github": {}}}
        merged = reg.correlate(gl, gh)
        self.assertEqual(merged["repo"]["id"], "repo")
        self.assertEqual(merged["repo"]["sources"], ["gitlab", "github"])
        self.assertEqual(merged["repo"]["gitlab"]["default_branch"], "master")
        self.assertEqual(merged["repo"]["github"]["default_branch"], "main")
        self.assertEqual(merged["only-gh"]["sources"], ["github"])

    def test_later_source_overwrites_same_facet_key(self):
        a = {"r": {"gitlab": {"branch": "one"}}}
        b = {"r": {"gitlab": {"branch": "two"}}}
        merged = reg.correlate(a, b)
        # Second source's value for the SAME facet wins; "sources" lists it once.
        self.assertEqual(merged["r"]["gitlab"]["branch"], "two")
        self.assertEqual(merged["r"]["sources"], ["gitlab"])

    def test_input_maps_are_not_mutated(self):
        gl = {"repo": {"gitlab": {}}}
        snapshot = json.loads(json.dumps(gl))
        reg.correlate(gl)
        self.assertEqual(gl, snapshot)


# --------------------------------------------------------------------------- #
# merge_overlay
# --------------------------------------------------------------------------- #
class MergeOverlayTests(unittest.TestCase):
    def test_overlay_fields_apply_to_existing_entry(self):
        entries = {"repo": {"id": "repo", "sources": ["gitlab"]}}
        merged = reg.merge_overlay(entries, {"repo": {"notes": "n", "deps": ["x"]}})
        self.assertEqual(merged["repo"]["notes"], "n")
        self.assertEqual(merged["repo"]["deps"], ["x"])
        self.assertEqual(merged["repo"]["sources"], ["gitlab", "overlay"])
        self.assertEqual(merged["repo"]["id"], "repo")

    def test_overlay_key_is_slugified(self):
        # "InvestorClaw" ships as "investorclaw" (see the shipped overlay drift test).
        merged = reg.merge_overlay({}, {"InvestorClaw": {"notes": "n"}})
        self.assertIn("investorclaw", merged)
        self.assertEqual(merged["investorclaw"]["id"], "investorclaw")

    def test_overlay_creates_entry_for_unknown_slug(self):
        merged = reg.merge_overlay({}, {"newrepo": {"notes": "n"}})
        self.assertEqual(merged["newrepo"]["sources"], ["overlay"])
        self.assertEqual(merged["newrepo"]["notes"], "n")

    def test_overlay_tag_added_only_once(self):
        merged = reg.merge_overlay({"r": {"id": "r", "sources": ["overlay"]}}, {"r": {"notes": "n"}})
        self.assertEqual(merged["r"]["sources"].count("overlay"), 1)

    def test_overlay_entry_id_reset_to_slug(self):
        entries = {"r": {"id": "WRONG", "sources": ["gitlab"]}}
        merged = reg.merge_overlay(entries, {"r": {}})
        self.assertEqual(merged["r"]["id"], "r")

    def test_empty_overlay_is_noop(self):
        entries = {"r": {"id": "r", "sources": ["gitlab"]}}
        self.assertIs(reg.merge_overlay(entries, {}), entries)


# --------------------------------------------------------------------------- #
# build_registry
# --------------------------------------------------------------------------- #
class BuildRegistrySkipTests(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.overlay = Path(self.td.name) / "overlay.json"
        self._p1 = mock.patch.object(reg, "get_settings", return_value=_SettingsRow())
        self._p2 = mock.patch.object(reg, "ARGONAS_SSH_HOST", "")
        self._p1.start()
        self._p2.start()

    def tearDown(self):
        self._p1.stop()
        self._p2.stop()
        self.td.cleanup()

    def _write_overlay(self, repos):
        self.overlay.write_text(json.dumps({"repos": repos}))

    def _build(self, discoverers=None, keys=None, skip=(), overlay_file=None, **creds):
        patches = [mock.patch.object(reg, "_keys", return_value=keys or {})]
        for name, value in (discoverers or {}).items():
            patches.append(mock.patch.object(reg, name, return_value=value))
        for p in patches:
            p.start()
        try:
            return reg.build_registry(
                overlay_path=overlay_file if overlay_file is not None else self.overlay,
                skip=skip,
                **creds,
            )
        finally:
            for p in reversed(patches):
                p.stop()

    def test_skip_all_sources_builds_overlay_only(self):
        self._write_overlay({"solo": {"notes": "n"}})
        called = {}
        for name in ("discover_gitlab", "discover_github", "discover_buildkite", "discover_argonas", "discover_r2"):
            m = mock.Mock(name=name, return_value={"x": {"gitlab": {}}} if name != "discover_r2" else [{"name": "b"}])
            called[name] = m
        reg = self._build(discoverers=called, keys={}, skip=("gitlab", "github", "argonas", "buildkite", "r2"))
        for m in called.values():
            m.assert_not_called()
        self.assertEqual([e["id"] for e in reg["repos"]], ["solo"])
        self.assertEqual(reg["repos"][0]["sources"], ["overlay"])
        self.assertEqual(reg["_meta"]["count"], 1)
        self.assertEqual(reg["_meta"]["r2_buckets"], [])
        self.assertEqual(reg["_meta"]["generated_by"], "hive.registry.build_registry")

    def test_no_credentials_no_sources_no_entries(self):
        self._write_overlay({})
        reg = self._build(discoverers={}, keys={})
        self.assertEqual(reg["repos"], [])
        self.assertEqual(reg["_meta"]["count"], 0)
        self.assertEqual(reg["_meta"]["sources"], [])


class BuildRegistryCredPrecedenceTests(unittest.TestCase):
    """build_registry resolves each credential as explicit arg > settings > key file."""

    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.overlay = Path(self.td.name) / "overlay.json"
        self.overlay.write_text(json.dumps({"repos": {}}))
        self._p1 = mock.patch.object(reg, "ARGONAS_SSH_HOST", "")
        self._p1.start()

    def tearDown(self):
        self._p1.stop()
        self.td.cleanup()

    def _run_with(self, keys, settings, discover_name, spy, **creds):
        # ``reg._keys`` / ``reg.get_settings`` / ``reg.discover_*`` are plain
        # module-global names: patch them (mock.patch.object does not follow
        # the attribute-reference chain).
        patches = [
            mock.patch.object(reg, "_keys", return_value=keys),
            mock.patch.object(reg, "get_settings", return_value=settings),
            mock.patch.object(reg, discover_name, side_effect=spy),
        ]
        for p in patches:
            p.start()
        try:
            return reg.build_registry(overlay_path=self.overlay, **creds)
        finally:
            for p in reversed(patches):
                p.stop()

    def test_arg_beats_settings_and_keyfile(self):
        seen = {}
        self._run_with(
            {"gitlab": {"ncz_os_pat": "file-pat"}},
            _SettingsRow(gitlab_pat="settings-pat"),
            "discover_gitlab",
            lambda pat: {"gl": {"gitlab": {}}} if not seen.update({"pat": pat}) else {"gl": {"gitlab": {}}},
            gitlab_pat="arg-pat",
        )
        self.assertEqual(seen["pat"], "arg-pat")

    def test_settings_beats_keyfile(self):
        seen = {}
        self._run_with(
            {"gitlab": {"ncz_os_pat": "file-pat"}},
            _SettingsRow(gitlab_pat="settings-pat"),
            "discover_gitlab",
            lambda pat: {"gl": {"gitlab": {}}} if not seen.update({"pat": pat}) else {"gl": {"gitlab": {}}},
        )
        self.assertEqual(seen["pat"], "settings-pat")

    def test_keyfile_used_when_arg_and_settings_empty(self):
        seen = {}
        self._run_with(
            {"gitlab": {"ncz_os_pat": "file-pat"}},
            _SettingsRow(),
            "discover_gitlab",
            lambda pat: {"gl": {"gitlab": {}}} if not seen.update({"pat": pat}) else {"gl": {"gitlab": {}}},
        )
        self.assertEqual(seen["pat"], "file-pat")

    def test_github_token_keyfile_field(self):
        seen = {}
        self._run_with(
            {"github": {"oauth_token_perlowja": "gh-file"}},
            _SettingsRow(),
            "discover_github",
            lambda tok: {"gh": {"github": {}}} if not seen.update({"tok": tok}) else {"gh": {"github": {}}},
        )
        self.assertEqual(seen["tok"], "gh-file")

    def test_buildkite_token_keyfile_field(self):
        seen = {}
        self._run_with(
            {"buildkite": {"api_access_token": "bk-file"}},
            _SettingsRow(),
            "discover_buildkite",
            lambda tok: {"bk": {"buildkite": {}}} if not seen.update({"tok": tok}) else {"bk": {"buildkite": {}}},
        )
        self.assertEqual(seen["tok"], "bk-file")

    def test_r2_account_and_token_keyfile_fields(self):
        seen = {}
        self._run_with(
            {"cloudflare": {"r2_ncz_apt_account_id": "acc-file", "r2_ncz_apt_token": "cf-file"}},
            _SettingsRow(),
            "discover_r2",
            lambda acc, tok: [] if not seen.update({"acc": acc, "tok": tok}) else [],
        )
        self.assertEqual(seen["acc"], "acc-file")
        self.assertEqual(seen["tok"], "cf-file")

    def test_arg_password_beats_keyfile(self):
        # The argonas password chain: explicit arg > settings (the key file
        # has no argonas field, so it never participates).
        seen = {}

        def capture(*a, **k):
            seen["password"] = k.get("password")
            return set()

        patches = [
            mock.patch.object(reg, "_keys", return_value={}),
            mock.patch.object(reg, "get_settings", return_value=_SettingsRow(argonas_ssh_pass="settings-pass")),
            mock.patch.object(reg, "discover_argonas", side_effect=capture),
        ]
        for p in patches:
            p.start()
        try:
            reg.build_registry(overlay_path=self.overlay, argonas_password="arg-pass")
        finally:
            for p in reversed(patches):
                p.stop()
        self.assertEqual(seen["password"], "arg-pass")

    def test_settings_password_used_when_arg_empty(self):
        seen = {}

        def capture(*a, **k):
            seen["password"] = k.get("password")
            return set()

        patches = [
            mock.patch.object(reg, "_keys", return_value={}),
            mock.patch.object(reg, "get_settings", return_value=_SettingsRow(argonas_ssh_pass="settings-pass")),
            mock.patch.object(reg, "discover_argonas", side_effect=capture),
        ]
        for p in patches:
            p.start()
        try:
            reg.build_registry(overlay_path=self.overlay)
        finally:
            for p in reversed(patches):
                p.stop()
        self.assertEqual(seen["password"], "settings-pass")

    def test_r2_requires_both_account_and_token(self):
        # With only the account id, discover_r2 is never called.
        seen = {}
        self._run_with(
            {"cloudflare": {"r2_ncz_apt_account_id": "acc-file"}},
            _SettingsRow(),
            "discover_r2",
            lambda acc, tok: [] if not seen.update({"called": True}) else [],
        )
        self.assertNotIn("called", seen)


class BuildRegistryArgonasTests(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.overlay = Path(self.td.name) / "overlay.json"
        self.overlay.write_text(json.dumps({"repos": {}}))
        self._p1 = mock.patch.object(reg, "get_settings", return_value=_SettingsRow())
        self._p2 = mock.patch.object(reg, "ARGONAS_SSH_HOST", "")
        self._p1.start()
        self._p2.start()

    def tearDown(self):
        self._p1.stop()
        self._p2.stop()
        self.td.cleanup()

    def _build(self, discoverers=None, keys=None, skip=(), **creds):
        patches = [mock.patch.object(reg, "_keys", return_value=keys or {})]
        for name, value in (discoverers or {}).items():
            patches.append(mock.patch.object(reg, name, return_value=value))
        for p in patches:
            p.start()
        try:
            return reg.build_registry(overlay_path=self.overlay, skip=skip, **creds)
        finally:
            for p in reversed(patches):
                p.stop()

    def test_argonas_slugs_tagged_with_nfs_path_and_present(self):
        reg = self._build(discoverers={"discover_argonas": {"solo"}}, keys={})
        entry = reg["repos"][0]
        self.assertEqual(entry["id"], "solo")
        self.assertTrue(entry["argonas_present"])
        self.assertEqual(entry["argonas_bare"], "/mnt/argonas_git/solo.git")
        self.assertIn("argonas", entry["sources"])
        # Characterisation: with no host configured the entry still carries
        # clone_ssh="" (setdefault with an empty url) alongside the nfs path.
        self.assertEqual(entry["clone_ssh"], "")
        self.assertEqual(entry["clone_nfs"], "/mnt/argonas_git/solo.git")

    def test_argonas_host_set_adds_ssh_clone_recipe(self):
        with mock.patch.object(reg, "ARGONAS_SSH_HOST", "192.0.2.101"):
            result = self._build(discoverers={"discover_argonas": {"solo"}}, keys={})
        entry = result["repos"][0]
        self.assertEqual(entry["clone_ssh"], "ssh://jasonperlow@192.0.2.101/mnt/datapool/git/solo.git")
        self.assertEqual(entry["clone_nfs"], "/mnt/argonas_git/solo.git")

    def test_argonas_slug_not_doubled_when_forge_has_it(self):
        reg = self._build(
            discoverers={
                "discover_argonas": {"shared"},
                "discover_gitlab": {"shared": {"gitlab": {"default_branch": "master"}}},
            },
            keys={"gitlab": {"ncz_os_pat": "p"}},
        )
        entry = reg["repos"][0]
        self.assertEqual(entry["id"], "shared")
        self.assertIn("gitlab", entry["sources"])
        self.assertIn("argonas", entry["sources"])
        self.assertEqual(entry["sources"].count("argonas"), 1)
        self.assertEqual(entry["sources"].count("gitlab"), 1)

    def test_argonas_password_passed_through(self):
        seen = {}

        def capture(*a, **k):
            seen["password"] = k.get("password")
            return {"pw-slug"}

        patches = [
            mock.patch.object(reg, "_keys", return_value={}),
            mock.patch.object(reg, "discover_argonas", side_effect=capture),
        ]
        for p in patches:
            p.start()
        try:
            self._build(discoverers=None, keys=None, argonas_password="npass")
        finally:
            for p in reversed(patches):
                p.stop()
        self.assertEqual(seen["password"], "npass")

    def test_skip_argonas_calls_no_discoverer(self):
        seen = {}

        def capture(*a, **k):
            seen["called"] = True
            return set()

        patches = [
            mock.patch.object(reg, "_keys", return_value={}),
            mock.patch.object(reg, "discover_argonas", side_effect=capture),
        ]
        for p in patches:
            p.start()
        try:
            self._build(discoverers=None, keys=None, skip=("argonas",))
        finally:
            for p in reversed(patches):
                p.stop()
        self.assertNotIn("called", seen)


class BuildRegistryOutputShapeTests(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.overlay = Path(self.td.name) / "overlay.json"
        self.overlay.write_text(json.dumps({"repos": {}}))
        self._p1 = mock.patch.object(reg, "get_settings", return_value=_SettingsRow())
        self._p2 = mock.patch.object(reg, "ARGONAS_SSH_HOST", "")
        self._p1.start()
        self._p2.start()

    def tearDown(self):
        self._p1.stop()
        self._p2.stop()
        self.td.cleanup()

    def _build(self, discoverers=None, keys=None, skip=(), overlay_file=None, **creds):
        patches = [mock.patch.object(reg, "_keys", return_value=keys or {})]
        for name, value in (discoverers or {}).items():
            patches.append(mock.patch.object(reg, name, return_value=value))
        for p in patches:
            p.start()
        try:
            return reg.build_registry(
                overlay_path=overlay_file if overlay_file is not None else self.overlay,
                skip=skip,
                **creds,
            )
        finally:
            for p in reversed(patches):
                p.stop()

    def test_repos_sorted_by_id(self):
        self.overlay.write_text(json.dumps({"repos": {"zeta": {"notes": "n"}, "alpha": {"notes": "m"}}}))
        reg = self._build(discoverers={}, keys={})
        self.assertEqual([e["id"] for e in reg["repos"]], ["alpha", "zeta"])

    def test_meta_sources_union_sorted(self):
        reg = self._build(
            discoverers={
                "discover_argonas": {"ar"},
                "discover_gitlab": {"gl": {"gitlab": {}}},
            },
            keys={"gitlab": {"ncz_os_pat": "p"}},
        )
        self.assertEqual(reg["_meta"]["sources"], ["argonas", "gitlab"])

    def test_r2_bucket_names_in_meta(self):
        reg = self._build(
            discoverers={"discover_r2": [{"name": "b1"}, {"name": "b2"}]},
            keys={"cloudflare": {"r2_ncz_apt_account_id": "a", "r2_ncz_apt_token": "t"}},
        )
        self.assertEqual(reg["_meta"]["r2_buckets"], ["b1", "b2"])

    def test_overlay_missing_file_is_empty(self):
        missing = Path(self.td.name) / "nope.json"
        reg = self._build(discoverers={}, keys={}, overlay_file=missing)
        self.assertEqual(reg["repos"], [])

    def test_overlay_top_level_without_repos_key(self):
        odd = Path(self.td.name) / "odd.json"
        odd.write_text(json.dumps({"unexpected": True}))
        reg = self._build(discoverers={}, keys={}, overlay_file=odd)
        self.assertEqual(reg["repos"], [])

    def test_clone_recipes_not_added_for_overlay_only(self):
        self.overlay.write_text(json.dumps({"repos": {"ov-only": {"notes": "n"}}}))
        reg = self._build(discoverers={}, keys={})
        entry = reg["repos"][0]
        self.assertNotIn("clone_ssh", entry)
        self.assertNotIn("clone_nfs", entry)

    def test_forge_only_entry_gets_no_clone_recipe(self):
        reg = self._build(
            discoverers={"discover_gitlab": {"fg": {"gitlab": {}}}},
            keys={"gitlab": {"ncz_os_pat": "p"}},
        )
        entry = reg["repos"][0]
        self.assertNotIn("clone_ssh", entry)
        self.assertNotIn("clone_nfs", entry)
        self.assertFalse(entry.get("argonas_present"))


if __name__ == "__main__":
    unittest.main()
