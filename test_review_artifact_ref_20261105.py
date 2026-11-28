"""A READ-ONLY review child never advances the author's branch.

Live 2026-11-05: six ``needs-review`` rows (zoder 01a1a967-d187, mnemos
01a1a95c-bd34 / 01a1a919-3bda, calliope 01a1a882-9f7a, etlantis
01a1a87d-f3ed / 01a1a87d-ef5e) carried

    approved, but the review job advanced the branch: reviewed head <sha>
    differs from delivered head <sha>; a human or the owner must confirm the
    branch tip before merging

and nothing had advanced any author branch. A read-only review child is told to
commit ``REVIEW_VERDICT_<branch>.json`` and push it to the SEPARATE ref
``review/<head branch>-<review job id>``; the child's ``base_sha`` is the
delivered head by construction. The reconcile tested exactly that
(``child_result["base_sha"] == delivered_head``) for "the child advanced the
branch", so EVERY review child that successfully delivered its verdict artifact
was reported as having advanced the branch and its parent was held for a person
forever -- an approval of precisely the delivered code, thrown away. The same
false premise escalated those rows as review overreach (S6: "review child pushed
<sha> to the author's branch").

The reconcile and S6 now read the ref the child pushed to (``result.branch``):

* its own ``review/...`` ref, with ``base_sha`` the delivered head, and a
  ``files_changed`` list of nothing but its own verdict artifact -> the approved
  commit is the artifact on top of the delivered head: the approval covers the
  delivered head and the parent closes;
* the author's ref (or no recorded ref, any non-artifact file, or an approved
  sha that is not the child's own push) -> unchanged: ``needs-review`` with the
  "advanced the branch" evidence, a person decides.
"""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from unittest import mock

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import httpx  # noqa: E402

import agent_bus  # noqa: E402
from hive.bus import deps as _deps  # noqa: E402
from hive.bus.deps import hive_repo  # noqa: E402
from hive.workers import doctor_scenarios as sc  # noqa: E402

DELIVERED = "1a2b3c4d" * 5  # the parent's delivered head (fake sha)
ARTIFACT = "9e8d7c6b" * 5  # the review child's verdict-artifact commit (fake sha)
OTHER = "5f4e3d2c" * 5
AUTHOR_BRANCH = "feature/widget"
REVIEW_REF = f"review/{AUTHOR_BRANCH}-7c793e7f-7439-4ad2-aa15-7f3f09554ad4"
VERDICT_FILE = f"REVIEW_VERDICT_{AUTHOR_BRANCH.replace('/', '-')}.json"


def _run(coro):
    return asyncio.run(coro)


def review_child_result(
    *,
    verdict="approve",
    head=ARTIFACT,
    base=DELIVERED,
    files=None,
    branch=REVIEW_REF,
    top_level_verdict=None,
):
    """The worker-shaped result a ``review:*`` child PATCHes (the live key list)."""
    result = {
        "verdict": top_level_verdict,
        "reviewer": {
            "model": "cerberus-reviewer",
            "models": ["cerberus-reviewer"],
            "verdict": verdict,
            "source": "zoder_verdict",
        },
        "review_evidence": {
            "requested": "",
            "reviewers": [
                {
                    "model": "cerberus-reviewer",
                    "role": "",
                    "family": "openai",
                    "verdict": verdict,
                    "ok": True,
                    "findings": {"total": 0},
                }
            ],
            "first": None,
            "secondaries": [],
            "skipped": [],
            "warnings": [],
        },
        "head_sha": head,
        "remote_sha": head,
        "base_sha": base,
        "remote_verified": True,
        "exit_code": 0,
        "commits": [head],
        "files_changed": [VERDICT_FILE] if files is None else files,
        "worktree_clean": True,
        "pushed": True,
    }
    if branch is not None:
        result["branch"] = branch
    return result


class ReviewArtifactRefBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        env = mock.patch.dict(
            os.environ, {"AGENT_BUS_DB": os.path.join(self._td.name, "rv.db"), "HIVE_BACKEND": "sqlite"}
        )
        env.start()
        self.addCleanup(env.stop)
        repo = mock.patch.object(_deps, "_HIVE_REPO", None)
        repo.start()
        self.addCleanup(repo.stop)
        _run(hive_repo().init())
        self.submitter = self._register(
            {
                "kind": "opencode",
                "host": "e2e",
                "runtime": "opencode",
                "status": "online",
                "capabilities": ["code", "orchestrate"],
                "cost_tier": "C",
                "auth_method": "api",
            }
        )
        self.worker = self._register(
            {
                "kind": "zeroclaw",
                "host": "e2e",
                "runtime": "zeroclaw",
                "status": "online",
                "capabilities": ["code", "bash", "python"],
                "cost_tier": "B",
                "auth_method": "api",
            }
        )

    def _request(self, method, path, body=None, actor=None):
        async def _do():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=agent_bus.app), base_url="http://t") as c:
                headers = {"X-Hive-Actor": actor} if actor and method in ("POST", "PATCH", "PUT", "DELETE") else None
                resp = await c.request(method, path, json=body, headers=headers)
                try:
                    return resp.status_code, resp.json()
                except Exception:  # noqa: BLE001 -- a non-JSON body is a failure to report
                    return resp.status_code, resp.text

        return _run(_do())

    def _register(self, payload):
        code, data = self._request("POST", "/v1/agents/register", payload)
        self.assertEqual(code, 200, data)
        return data["urn"]

    def _get(self, jid):
        code, data = self._request("GET", f"/v1/jobs/{jid}")
        self.assertEqual(code, 200, data)
        return data

    def _sql(self, sql, params=()):
        async def _do():
            async with hive_repo().connection() as tx:
                async with tx.execute(sql, params) as cur:
                    rows = await cur.fetchall()
                await tx.commit()
                return rows

        return _run(_do())

    def _claim(self, jid):
        code, data = self._request("POST", f"/v1/jobs/{jid}/claim?by={self.worker}", None, actor=self.worker)
        self.assertEqual(code, 200, data)

    def _submit(self, kind, *, parent=None, description="REVIEW ARTIFACT REF TEST"):
        body = {"kind": kind, "description": description, "submitter_urn": self.submitter, "priority": 200}
        if parent:
            body["parent_job_id"] = parent
        code, data = self._request("POST", "/v1/jobs", body, actor=self.worker)
        self.assertIn(code, (200, 201), data)
        return data["id"]

    def parent_in_review(self):
        """A delivered row on a real head branch, parked in needs-review."""
        jid = self._submit("fix:widget")
        self._claim(jid)
        result = {
            "head_sha": DELIVERED,
            "commits": [DELIVERED],
            "files_changed": ["pkg/widget.py"],
            "summary": "delivered",
            "worktree_clean": True,
        }
        code, data = self._request(
            "PATCH",
            f"/v1/jobs/{jid}",
            {"status": "needs-review", "claimed_by": self.worker, "result": result},
            actor=self.worker,
        )
        self.assertEqual(code, 200, data)
        # The reconcile compares the child's ref with the row's; give the row one.
        self._sql("UPDATE jobs SET head_branch=? WHERE id=?", (AUTHOR_BRANCH, jid))
        self.assertEqual(self._get(jid)["head_branch"], AUTHOR_BRANCH)
        return jid

    def auto_child(self, parent):
        rows = self._sql("SELECT id FROM jobs WHERE parent_job_id=? AND kind LIKE 'review:%'", (parent,))
        self.assertEqual(len(rows), 1, "dispatch must have created exactly one review child")
        return rows[0][0]

    def complete_child(self, child, result):
        self._claim(child)
        code, data = self._request(
            "PATCH",
            f"/v1/jobs/{child}",
            {"status": "done", "claimed_by": self.worker, "result": result},
            actor=self.worker,
        )
        self.assertEqual(code, 200, data)

    def row(self, parent):
        return self._get(parent)

    def evidence(self, parent):
        return (self.row(parent).get("result") or {}).get("review_evidence") or {}


class ReadOnlyArtifactPushTests(ReviewArtifactRefBase):
    def test_a_verdict_artifact_push_to_its_own_ref_approves_the_delivered_head(self):
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, review_child_result())
        row = self.row(parent)
        self.assertEqual(row["status"], "done", row.get("result"))
        ev = self.evidence(parent)
        self.assertEqual(ev["review_job_id"], child)
        self.assertIs(ev["head_matches"], True)
        self.assertEqual(ev["reviewed_head"], DELIVERED, "the artifact commit is not the reviewed code")
        self.assertIs(ev["verdict_artifact_push"], True)
        self.assertIs(ev["child_advanced_branch"], False)
        self.assertNotIn("advanced the branch", str(ev.get("reason")))
        self.assertEqual(row["result"]["doctor_reason"], "approved exact delivered HEAD")
        self.assertFalse(row["result"]["review_evidence"].get("approved_unmerged_tip"))
        self.assertEqual(row["result"]["head_sha"], DELIVERED, "the delivered head is never rewritten")

    def test_b_a_push_to_the_author_branch_still_asks_a_person(self):
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, review_child_result(branch=AUTHOR_BRANCH))
        row = self.row(parent)
        self.assertEqual(row["status"], "needs-review")
        ev = self.evidence(parent)
        self.assertIs(ev["head_matches"], False)
        self.assertIs(ev["child_advanced_branch"], True)
        self.assertEqual(ev["reviewed_head"], ARTIFACT)
        self.assertIn("advanced the branch", ev["reason"])
        self.assertEqual(ev["approved_unmerged_tip"], ARTIFACT)

    def test_c_code_changed_on_its_own_ref_stays_needs_review(self):
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, review_child_result(files=[VERDICT_FILE, "pkg/widget.py"]))
        row = self.row(parent)
        self.assertEqual(row["status"], "needs-review", "a review that wrote code is not an approval of the tip")
        ev = self.evidence(parent)
        self.assertIs(ev["head_matches"], False)
        self.assertIs(ev["child_advanced_branch"], True)
        self.assertEqual(ev["reviewed_head"], ARTIFACT)

    def test_d_no_recorded_ref_fails_closed(self):
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, review_child_result(branch=None))
        row = self.row(parent)
        self.assertEqual(row["status"], "needs-review")
        ev = self.evidence(parent)
        self.assertIs(ev["head_matches"], False)
        self.assertIs(ev["child_advanced_branch"], True)
        self.assertIn("advanced the branch", ev["reason"])

    def test_e_an_approved_commit_that_is_not_the_childs_own_push_fails_closed(self):
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        result = review_child_result()
        result["verdict"] = {"verdict": "approve", "head": OTHER}
        self.complete_child(child, result)
        row = self.row(parent)
        self.assertEqual(row["status"], "needs-review")
        ev = self.evidence(parent)
        self.assertIs(ev["head_matches"], False)
        self.assertEqual(ev["reviewed_head"], OTHER)
        self.assertIs(ev["child_advanced_branch"], True)

    def test_f_a_request_changes_verdict_on_its_own_ref_stays_needs_review(self):
        parent = self.parent_in_review()
        child = self.auto_child(parent)
        self.complete_child(child, review_child_result(verdict="request_changes"))
        row = self.row(parent)
        self.assertEqual(row["status"], "needs-review")
        self.assertEqual(self.evidence(parent)["reason"], "review did not approve")


def _sc_row(**over):
    row = {
        "id": "row-0001",
        "kind": "fix:thing",
        "status": "needs-review",
        "repo": "graeae-hive",
        "project": "graeae-hive",
        "head_branch": AUTHOR_BRANCH,
        "base_branch": "main",
        "claimed_model": "qwen38",
        "retry_count": 0,
        "max_retries": 2,
        "result": {"head_sha": DELIVERED, "commits": [DELIVERED], "remote_verified": True},
    }
    row.update(over)
    return row


def _sc_child(**over):
    child = {
        "id": "child-0001",
        "kind": "review:thing-20261105",
        "status": "done",
        "parent_job_id": "row-0001",
        "head_branch": AUTHOR_BRANCH,
        "claimed_model": "cerberus-reviewer",
        "result": review_child_result(),
    }
    child.update(over)
    return child


class ReviewOverreachScenarioTests(unittest.TestCase):
    """S6 is "pushed code or tests onto the AUTHOR's branch", so a review ref is not it."""

    def test_s6_does_not_fire_for_a_verdict_artifact_push_to_its_own_ref(self):
        decision = sc.detect_review_overreach(_sc_row(), [_sc_child()], {}, {})
        self.assertIsNone(decision, "a read-only review child pushed nothing onto the author's branch")

    def test_s6_still_fires_for_a_push_on_the_author_branch(self):
        child = _sc_child(result=review_child_result(branch=AUTHOR_BRANCH))
        decision = sc.detect_review_overreach(_sc_row(), [child], {}, {})
        self.assertIsNotNone(decision)
        self.assertEqual(decision.scenario, "S6")
        self.assertEqual(decision.evidence["pushed_head"], ARTIFACT)

    def test_s6_still_fires_when_the_child_records_no_ref(self):
        child = _sc_child(result=review_child_result(branch=None))
        decision = sc.detect_review_overreach(_sc_row(), [child], {}, {})
        self.assertIsNotNone(decision, "an unrecorded ref fails closed: a person looks")


if __name__ == "__main__":
    unittest.main()
