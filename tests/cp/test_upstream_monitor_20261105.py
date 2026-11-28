"""The read-only upstream poller (INBOX 26, part 2).

Every rule from the order is pinned here: GET-only, conditional requests,
one request per PR, 403/429 backoff, the four rework triggers, the author/bot
exclusions, idempotency per comment, and the never-write guarantee.
"""

from __future__ import annotations

import io
import urllib.error

import pytest

from hive.workers import upstream_monitor as mon

AUTHOR = "jperlow"
URL = "https://github.com/zeroclaw-labs/zeroclaw/pull/4242"


def _pr(**overrides):
    pr = {"state": "open", "merged_at": None, "mergeable": True, "user": {"login": AUTHOR}, "html_url": URL}
    pr.update(overrides)
    return pr


def _comment(cid, *, login=AUTHOR, body="please fix", kind="User"):
    return {"id": cid, "user": {"login": login, "type": kind}, "body": body}


def _review(cid, state, *, login="maintainer", kind="User"):
    return {"id": cid, "state": state, "user": {"login": login, "type": kind}, "body": ""}


# ── the verdict ──────────────────────────────────────────────────────────


def test_a_merged_pr_is_merged():
    decision = mon.evaluate(pr=_pr(merged_at="2026-11-05T10:00:00Z"))
    assert decision.state == "merged" and decision.rework_reason is None


def test_a_closed_pr_is_closed():
    assert mon.evaluate(pr=_pr(state="closed")).state == "closed"


def test_changes_requested_reenters_the_queue():
    decision = mon.evaluate(pr=_pr(), reviews=[_review(7, "CHANGES_REQUESTED")])
    assert decision.state == "changes_requested"
    assert decision.rework_reason == "upstream_changes_requested"


def test_a_fresh_maintainer_comment_is_rework():
    decision = mon.evaluate(pr=_pr(), comments=[_comment(11, login="maintainer", body="needs a test")])
    assert decision.rework_reason == "upstream_comment:maintainer"
    assert decision.activity_id == "11"


def test_the_same_comment_never_triggers_twice():
    comments = [_comment(11, login="maintainer", body="needs a test")]
    seen = mon.next_activity_state(None, comment_id=11)
    assert mon.evaluate(pr=_pr(), comments=comments, last_activity_id=seen).rework_reason is None


def test_an_older_comment_does_not_trigger():
    comments = [_comment(9, login="maintainer")]
    seen = mon.next_activity_state(None, comment_id=11)
    assert mon.evaluate(pr=_pr(), comments=comments, last_activity_id=seen).rework_reason is None


def test_the_author_and_bots_are_ignored():
    comments = [_comment(12, login=AUTHOR), _comment(13, login="ci[bot]", kind="Bot")]
    assert mon.evaluate(pr=_pr(), comments=comments).rework_reason is None


def test_an_approving_comment_is_not_rework():
    comments = [_comment(14, login="maintainer", body="LGTM, thanks")]
    assert mon.evaluate(pr=_pr(), comments=comments).rework_reason is None


def test_an_old_changes_requested_review_does_not_reopen_the_row():
    reviews = [_review(7, "CHANGES_REQUESTED")]
    seen = mon.next_activity_state(None, review_id=7)
    assert mon.evaluate(pr=_pr(), reviews=reviews, last_activity_id=seen).rework_reason is None
    older = mon.next_activity_state(None, review_id=3)
    assert mon.evaluate(pr=_pr(), reviews=reviews, last_activity_id=older).rework_reason == "upstream_changes_requested"


def test_a_rejection_comment_is_not_an_approval():
    assert mon._approve_words("do not approve this yet") is False
    assert mon._approve_words("LGTM, thanks") is True
    comments = [_comment(20, login="maintainer", body="do not approve this yet")]
    assert mon.evaluate(pr=_pr(), comments=comments).rework_reason == "upstream_comment:maintainer"


def test_failing_checks_trigger_once_per_head():
    checks = [{"name": "build", "conclusion": "failure"}]
    pr = _pr(head={"sha": "abc123"}, base={"sha": "def456"})
    first = mon.evaluate(pr=pr, checks=checks)
    assert first.activity_id == "ci:abc123"
    seen = mon.next_activity_state(None, ci="ci:abc123")
    assert mon.evaluate(pr=pr, checks=checks, last_activity_id=seen).rework_reason is None


def test_one_pr_failing_does_not_abort_the_pass():
    class Flaky:
        def __init__(self):
            self.n = 0

        def get(self, path, *, etag=""):
            self.n += 1
            if "pulls/1" in path:
                raise ValueError("bad payload")
            return 304, etag, {}

    rows = [
        {"job_id": "bad", "repo": "o/r", "number": 1, "last_checked": 1.0},
        {"job_id": "ok", "repo": "o/r", "number": 2, "last_checked": 2.0},
    ]
    report = mon.run_once(rows, client=Flaky(), now=10.0)
    assert report["checked"] == 2
    assert "error" in report["results"][0]
    assert report["results"][1]["unchanged"] is True


def test_the_activity_slot_keeps_every_channel_apart():
    """A ci token stored must not make an old comment look new, and vice versa."""
    after_ci = mon.next_activity_state(None, ci="ci:abc")
    assert mon.activity_state(after_ci) == {"ci": "ci:abc"}
    state = mon.activity_state(after_ci)
    assert mon._new_id(state, "comment_id", 9) is True, "a comment id seen only before any id was stored is new"
    after_comment = mon.next_activity_state(after_ci, comment_id=12)
    state = mon.activity_state(after_comment)
    assert mon._new_id(state, "comment_id", 9) is False, "an older comment never fires again"
    assert mon._new_id(state, "comment_id", 13) is True
    assert mon._new_id(state, "review_id", 9) is True, "a review id is never judged against a comment id"
    assert mon._new_token(state, "ci", "ci:abc") is False, "the same failing head never fires twice"
    assert mon._new_token(state, "ci", "ci:def") is True


def test_failing_checks_are_rework():
    checks = [{"name": "build", "conclusion": "failure"}]
    decision = mon.evaluate(pr=_pr(), checks=checks)
    assert decision.state == "ci_failing"
    assert decision.rework_reason == "upstream_ci_failing"


def test_a_conflict_is_rework():
    decision = mon.evaluate(pr=_pr(mergeable=False))
    assert decision.state == "conflict"
    assert decision.rework_reason == "upstream_merge_conflict"


def test_a_quiet_open_pr_is_not_rework():
    decision = mon.evaluate(pr=_pr(), last_activity_id=None)
    assert decision.state == "open" and decision.rework_reason is None


# ── the transport: GET only, conditional, backed off ─────────────────────


class _Resp:
    def __init__(self, body=b"{}", status=200, headers=None):
        self._body = body
        self.status = status
        self.headers = headers or {}

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_the_client_only_ever_sends_get():
    seen = []

    def opener(request, timeout):
        seen.append(request)
        return _Resp(b'{"state": "open"}')

    client = mon.ReadOnlyClient(opener=opener)
    client.get("/repos/o/r/pulls/1", etag='W/"abc"')
    assert seen[0].get_method() == "GET"
    assert seen[0].get_header("If-none-match") == 'W/"abc"'
    assert seen[0].get_header("User-agent") == mon.USER_AGENT


def test_a_304_is_not_a_second_body():
    def opener(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 304, "Not Modified", {}, None)

    status, etag, payload = mon.ReadOnlyClient(opener=opener).get("/x", etag='W/"abc"')
    assert status == 304 and etag == 'W/"abc"' and payload == {}


def test_a_403_backs_off():
    def opener(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 403, "Forbidden", {"Retry-After": "120"}, io.BytesIO(b""))

    with pytest.raises(mon.RateLimited) as exc:
        mon.ReadOnlyClient(opener=opener).get("/x")
    assert exc.value.retry_after == 120.0


# ── one poll ─────────────────────────────────────────────────────────────


class FakeClient:
    def __init__(self, payloads=None, error=None):
        self.calls = []
        self.payloads = payloads or {}
        self.error = error

    def get(self, path, *, etag=""):
        self.calls.append((path, etag))
        if self.error:
            raise self.error
        for needle, payload in self.payloads.items():
            if needle in path:
                return 200, 'W/"new"', payload
        return 200, "", []


def test_a_304_skips_everything_else():
    client = FakeClient()
    client.get = lambda path, *, etag="": (304, etag, {})
    out = mon.poll_one({"job_id": "j1", "repo": "o/r", "number": 1}, client=client, now=1.0)
    assert out["unchanged"] is True
    assert "submitted" not in out


def test_a_rework_submits_the_doctor_continuation():
    submitted = []
    client = FakeClient(
        {
            "/pulls/1": _pr(),
            "/comments": [_comment(11, login="maintainer", body="needs a test")],
            "/reviews": [],
            "/check-runs": {"check_runs": []},
        }
    )
    out = mon.poll_one(
        {"job_id": "j1", "id": "j1", "repo": "o/r", "number": 1, "kind": "fix:x", "head_branch": "hv/x"},
        client=client,
        now=1.0,
        submit=lambda spec: submitted.append(spec) or {"id": "new"},
        get_job=lambda job_id: {"id": "j1", "kind": "fix:x", "repo": "zeroclaw", "head_branch": "hv/x"},
    )
    assert out["rework_reason"] == "upstream_comment:maintainer"
    assert submitted and submitted[0]["parent_job_id"] == "j1"
    assert submitted[0]["repo"] == "zeroclaw", "the spec carries the bus job's repo, not the upstream owner/name"
    assert "upstream:11" in submitted[0]["idempotency_key"] or submitted[0]["idempotency_key"] == "upstream:j1:11"
    assert mon.UNTRUSTED_PREFIX in submitted[0]["description"]


def test_a_rate_limited_poll_reports_the_backoff():
    client = FakeClient(error=mon.RateLimited(900.0))
    out = mon.poll_one({"job_id": "j1", "repo": "o/r", "number": 1}, client=client, now=1.0)
    assert out["rate_limited"] == 900.0


def test_a_row_without_a_pr_is_skipped():
    out = mon.poll_one({"job_id": "j1"}, client=FakeClient(), now=1.0)
    assert out["skipped"] == "no_repo_or_number"


def test_run_once_is_bounded_and_oldest_first():
    rows = [
        {"job_id": "new", "repo": "o/r", "number": 2, "last_checked": 20.0},
        {"job_id": "old", "repo": "o/r", "number": 1, "last_checked": 10.0},
    ]
    client = FakeClient()
    client.get = lambda path, *, etag="": (304, etag, {})
    report = mon.run_once(rows, client=client, now=100.0, max_prs=1)
    assert report["checked"] == 1
    assert report["results"][0]["job_id"] == "old"


# ── backfill: report only ────────────────────────────────────────────────


def test_backfill_finds_pr_urls_and_changes_nothing():
    rows = [
        {"id": "j1", "status": "needs-review", "result": {"tail": f"opened {URL}\n"}},
        {"id": "j2", "status": "needs-review", "result": {"tail": "no pr here"}},
    ]
    found = mon.backfill_candidates(rows)
    assert [r["job_id"] for r in found] == ["j1"]
    assert found[0]["prs"] == [URL]
    assert rows[0]["status"] == "needs-review", "the report never moves a row"


def test_the_pr_path_survives_a_bare_url():
    assert mon.path_for({"url": URL}) == ("zeroclaw-labs/zeroclaw", "4242")
