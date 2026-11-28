"""MiniMax preference re-pointing at submit + truthful admission signal (operator 2026-11-07: "Fix all").

Live: of 110 jobs carrying a MiniMax preference, 83 ran on deepseek-flash, 14 on MiniMax-M3.1-Flash and the bus
told every submitter the preference "will be ignored ... (e.g. qwen38)". Now:
  * an AUTHORING submit naming MiniMax while the budget forbids MiniMax authoring is re-pointed to deepseek-flash
    before it is stored (reviews / verifications keep their preference: MiniMax is reserved for reviews);
  * a name the worker ladder routes is an info ``notice`` naming the real fallback chain, not a warning.
"""

from __future__ import annotations

import json
from unittest import mock

from hive.bus.domain.model_admission import admission_notices, admission_warnings
from hive.bus.schemas import JobCreate
from hive.core import minimax_budget as mb
from test_dependency_release_20261027 import _RepoCase, hive_jobs_router

OVER = {"state": mb.OVER_BUDGET, "authoring": False, "reason": "trailing burn 2.10 pts/h > sustainable 0.12 pts/h"}
OK = {"state": mb.UNDER_BUDGET, "authoring": True, "reason": "ok"}


def test_minimax_names():
    for name in (
        "MiniMax-M3",
        "minimax-m3.1-flash",
        "MiniMax-M3.1-Flash-Preview",
        "minimax_flash",
        "custom.minimax/M3",
    ):
        assert mb.is_minimax_model(name), name
    for name in ("deepseek-flash", "qwen38", "muse-spark-1.3-contributor", "", None):
        assert not mb.is_minimax_model(name), name


def test_repoint_only_when_authoring_is_forbidden():
    assert mb.repoint_preferences(["MiniMax-M3.1-Flash"], OVER) == (["deepseek-flash"], ["MiniMax-M3.1-Flash"])
    # order kept, no duplicate deepseek-flash
    assert mb.repoint_preferences(["MiniMax-M3", "deepseek-flash", "qwen38"], OVER) == (
        ["deepseek-flash", "qwen38"],
        ["MiniMax-M3"],
    )
    assert mb.repoint_preferences(["MiniMax-M3.1-Flash"], OK) == (["MiniMax-M3.1-Flash"], [])
    assert mb.repoint_preferences(["MiniMax-M3.1-Flash"], None) == (["MiniMax-M3.1-Flash"], [])
    assert mb.repoint_preferences(["qwen38"], OVER) == (["qwen38"], [])
    assert mb.repoint_preferences(None, OVER) == (None, [])


def test_read_log_verdict_tails_the_usage_log(tmp_path):
    log = tmp_path / "usage.jsonl"
    rows = [
        {
            "ts": "2026-11-06T17:12:20Z",
            "state": "ok",
            "interval_remaining_pct": 69,
            "weekly_remaining_pct": 66,
            "weekly_reset": "2026-11-13T00:02Z",
        },
        {
            "ts": "2026-11-07T15:37:13Z",
            "state": "ok",
            "interval_remaining_pct": 0,
            "weekly_remaining_pct": 19,
            "weekly_reset": "2026-11-13T00:02Z",
        },
    ]
    log.write_text("garbage-partial-line\n" + "\n".join(json.dumps(r) for r in rows) + "\n")
    now = mb._epoch("2026-11-07T15:40:00Z")
    v = mb.read_log_verdict(str(log), now=now)
    assert v["state"] == mb.OVER_BUDGET and v["authoring"] is False
    assert mb.read_log_verdict(str(tmp_path / "missing.jsonl"), now=now) is None


def test_ladder_routed_names_are_notices_with_the_real_chain():
    served = {"qwen38", "deepseek-flash"}
    assert admission_warnings(["MiniMax-M3.1-Flash"], served) == []
    notes = admission_notices(["MiniMax-M3.1-Flash", "minimax-m3.1-flash"], served)
    assert len(notes) == 1
    assert "deepseek-flash" in notes[0] and "mimo-v2.6-flash" in notes[0] and "budget" in notes[0]
    # a name nothing routes is still a warning, and it no longer says "e.g."
    warn = admission_warnings(["frontier-x"], served)
    assert len(warn) == 1 and "e.g." not in warn[0]
    assert admission_notices(["frontier-x"], served) == []
    # a served name is neither
    assert admission_warnings(["deepseek-flash"], served) == admission_notices(["deepseek-flash"], served) == []


class SubmitRepointTests(_RepoCase):
    async def _submit(self, repository, decision, **fields):
        with (
            mock.patch.object(hive_jobs_router, "hive_repo", return_value=repository),
            mock.patch.object(hive_jobs_router, "require_orchestrator_submitter", new=mock.AsyncMock()),
            mock.patch.object(mb, "read_log_verdict", return_value=decision),
        ):
            return await hive_jobs_router.create_job(JobCreate(submitter_urn="urn:submitter", **fields))

    async def _prefs(self, repo, job_id):
        async with repo.connection() as tx:
            async with tx.execute("SELECT preferred_models FROM jobs WHERE id=?", (job_id,)) as cur:
                (raw,) = await cur.fetchone()
        return json.loads(raw) if raw else None

    async def test_authoring_submit_is_repointed_while_over_budget(self):
        repo = await self._repo()
        await self._agent(repo)
        out = await self._submit(repo, OVER, kind="fix:x", preferred_models=["MiniMax-M3.1-Flash"])
        self.assertEqual(await self._prefs(repo, out["id"]), ["deepseek-flash"])
        self.assertTrue(any(n.startswith("preferred_model_repointed") for n in out["notices"]), out)
        self.assertFalse([w for w in out["warnings"] if "preferred_model" in w], out)

    async def test_review_submit_keeps_minimax_and_budget_ok_keeps_it_too(self):
        repo = await self._repo()
        await self._agent(repo)
        review = await self._submit(repo, OVER, kind="review:build:zeroclaw", preferred_models=["MiniMax-M3"])
        self.assertEqual(await self._prefs(repo, review["id"]), ["MiniMax-M3"])
        ok = await self._submit(repo, OK, kind="fix:y", preferred_models=["MiniMax-M3.1-Flash"])
        self.assertEqual(await self._prefs(repo, ok["id"]), ["MiniMax-M3.1-Flash"])
        self.assertTrue(any(n.startswith("preferred_model_ladder_routed") for n in ok["notices"]), ok)


def test_doctor_fixer_ladder_drops_minimax_when_over_budget(monkeypatch):
    from hive.workers import doctor

    monkeypatch.setattr(doctor.route_breaker, "minimax_remaining", lambda *a, **k: (90.0, 90.0))
    monkeypatch.setattr(mb, "read_log_verdict", lambda *a, **k: OVER)
    assert doctor._author_gap_routing()["minimax"] == "tight"
    monkeypatch.setattr(mb, "read_log_verdict", lambda *a, **k: OK)
    assert doctor._author_gap_routing()["minimax"] == "usable"
    monkeypatch.setattr(mb, "read_log_verdict", lambda *a, **k: None)
    assert doctor._author_gap_routing()["minimax"] == "usable", "unreadable log: thresholds decide"
