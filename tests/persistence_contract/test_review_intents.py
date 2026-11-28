import pytest

from hive.bus.domain import review_intent


@pytest.fixture(autouse=True)
def require_intent_backend(backend):
    if backend.name not in {"sqlite", "postgres"}:
        pytest.skip("review intent storage runs on sqlite and postgres")


def test_exact_head_admission_and_rollback(backend):
    async def check():
        repo = backend.repo
        key = review_intent.identity("project", "repo", "feature", "a" * 40)
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, key, "first") is None
            await repo.submit_job(tx, id="first", submitter_urn="author", kind="review:build", started_at=1)
            await tx.commit()
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, key, "second") == "first"
            assert (await review_intent.stats(tx))["reviews_created_distribution"] == {1: 1}
            await tx.execute("UPDATE jobs SET status='failed' WHERE id=?", ("first",))
            assert await review_intent.reserve(tx, key, "second") is None
            await tx.rollback()
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, key, "third") == "first"
            new_head = review_intent.identity("project", "repo", "feature", "b" * 40)
            assert await review_intent.reserve(tx, new_head, "third") is None

    backend.run(check())


def test_retry_budget_counts_archived_and_current_attempt_once(backend, monkeypatch):
    monkeypatch.setenv("HIVE_REVIEW_INFRA_RETRY_MAX", "2")
    monkeypatch.setenv("HIVE_REVIEW_PREFLIGHT", "off")

    async def check():
        repo = backend.repo
        key = review_intent.identity("p", "r", "b", "f" * 40)
        payload = '{"failure_reason":"reviewer_unavailable"}'
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, key, "child") is None
            await repo.submit_job(
                tx,
                id="child",
                submitter_urn="s",
                kind="review:build",
                status="failed",
                result_json=payload,
                started_at=1,
            )
            assert await review_intent.requeue_refusal(tx, "child") is None
            await repo.archive_and_requeue_job(tx, job_id="child", actor="test", reason="retry", archived_at=2)
            await tx.execute("UPDATE jobs SET status='failed', result=? WHERE id='child'", (payload,))
            assert await review_intent.requeue_refusal(tx, "child") == review_intent.EXHAUSTED
            assert await review_intent.reserve(tx, key, "fresh") == review_intent.EXHAUSTED
            assert await review_intent.infrastructure_failures(tx, key) == 2
            assert (await review_intent.stats(tx))["by_state"] == {review_intent.EXHAUSTED: 1}

    backend.run(check())


def test_competing_parents_create_one_child(backend):
    import asyncio

    async def check():
        repo = backend.repo
        key = review_intent.identity("project", "repo", "feature", "c" * 40)

        async def submit(child):
            async with repo.connection() as tx:
                live = await review_intent.reserve(tx, key, child)
                if not live:
                    await repo.submit_job(tx, id=child, submitter_urn="source", kind="review:build", started_at=1)
                await tx.commit()
                return live or child

        answers = await asyncio.gather(submit("one"), submit("two"))
        assert len(set(answers)) == 1
        async with repo.connection() as tx:
            assert (await review_intent.stats(tx))["reviews_created_distribution"] == {1: 1}

    backend.run(check())


def test_legacy_failed_child_exhausts_parent_before_either_creator_retries(backend, monkeypatch):
    import json

    monkeypatch.setenv("HIVE_REVIEW_INFRA_RETRY_MAX", "1")

    async def check():
        repo = backend.repo
        head = "e" * 40
        key = review_intent.identity("p", "r", "feature", head)
        async with repo.connection() as tx:
            fields = dict(
                repo="r", project="p", head_branch="feature", base_branch="main", started_at=1, submitter_urn="source"
            )
            await repo.submit_job(
                tx,
                **fields,
                id="parent",
                kind="build",
                status="needs-review",
                result_json=json.dumps({"head_sha": head}),
            )
            await repo.submit_job(
                tx,
                **fields,
                id="legacy",
                kind="review:build",
                parent_job_id="parent",
                description=f"Review this branch at HEAD {head}",
                status="failed",
                result_json=json.dumps({"failure_reason": "reviewer_unavailable"}),
            )
            assert await review_intent.requeue_refusal(tx, "legacy") == review_intent.EXHAUSTED
            assert await review_intent.reserve(tx, key, "fresh") == review_intent.EXHAUSTED
            async with tx.execute("SELECT result FROM jobs WHERE id='parent'") as cursor:
                data = json.loads((await cursor.fetchone())[0])
            assert data["review_intent"]["reason"] == review_intent.EXHAUSTED
            assert data["review_intent"]["infra_failures"] == 1
            new_key = review_intent.identity("p", "r", "feature", "f" * 40)
            assert await review_intent.reserve(tx, new_key, "fresh") is None

    backend.run(check())


@pytest.mark.parametrize("case", ["verify_suite_failure", "ttl_once", "verdict_recovers", "new_head", "three_reviews"])
def test_review_infrastructure_budget_recovery_cases(backend, monkeypatch, case):
    import json

    monkeypatch.setenv("HIVE_REVIEW_INFRA_RETRY_MAX", "3")
    monkeypatch.setenv("HIVE_REVIEW_PREFLIGHT", "off")

    async def check():
        repo = backend.repo
        key = review_intent.identity("p", "r", "feature", "d" * 40)
        async with repo.connection() as tx:
            if case == "verify_suite_failure":
                await review_intent.reserve(tx, key, "verify", verification=True)
                await repo.submit_job(tx, id="verify", project="p", repo="r", head_branch="feature",
                                      kind="verify:build", submitter_urn="s", started_at=1)
                await review_intent.observe_failure(tx, "verify", 1, {"failure_reason": "suite_unmeasurable"})
                assert await review_intent.infrastructure_failures(tx, key) == 0
                assert await review_intent.reserve(tx, key, "new") is None
            elif case == "ttl_once":
                await review_intent.reserve(tx, key, "review")
                await repo.submit_job(tx, id="review", project="p", repo="r", head_branch="feature",
                                      kind="review:build", submitter_urn="s", started_at=1)
                await review_intent.observe_failure(tx, "review", 1, {"failure_reason": "review_ttl_expired"})
                await review_intent.observe_failure(tx, "review", 2, {"failure_reason": "review_ttl_expired"})
                assert await review_intent.infrastructure_failures(tx, key) == 1
            elif case == "verdict_recovers":
                for n in (1, 2):
                    child = f"review{n}"
                    await review_intent.reserve(tx, key, child)
                    await repo.submit_job(tx, id=child, project="p", repo="r", head_branch="feature",
                                              kind="review:build", status="done", submitter_urn="s", started_at=n)
                    await review_intent.observe_failure(tx, child, 1, {"failure_reason": "reviewer_unavailable"})
                await tx.execute("UPDATE review_intents SET terminal_reason=? WHERE project=? AND repo=? AND head_branch=? AND head_sha=?",
                                 (review_intent.EXHAUSTED, *key))
                await review_intent.observe_failure(tx, "review2", 2, {"verdict": {"verdict": "approve"}})
                async with tx.execute("SELECT terminal_reason FROM review_intents WHERE project=? AND repo=? AND head_branch=? AND head_sha=?", key) as cursor:
                    assert (await cursor.fetchone())[0] is None
                assert await review_intent.infrastructure_failures(tx, key) == 1
                assert await review_intent.reserve(tx, key, "fresh") is None
            elif case == "new_head":
                await tx.execute("INSERT INTO review_intents(project,repo,head_branch,head_sha,terminal_reason) VALUES(?,?,?,?,?)",
                                 (*key, review_intent.EXHAUSTED))
                new_key = (*key[:3], "e" * 40)
                assert await review_intent.reserve(tx, new_key, "new") is None
            else:
                for n in range(3):
                    child = f"review{n}"
                    await review_intent.reserve(tx, key, child)
                    await repo.submit_job(tx, id=child, project="p", repo="r", head_branch="feature",
                                          kind="review:build", status="failed", result_json=json.dumps({"failure_reason": "reviewer_unavailable"}),
                                          submitter_urn="s", started_at=n)
                    await review_intent.observe_failure(tx, child, 1, {"failure_reason": "reviewer_unavailable"})
                assert await review_intent.reserve(tx, key, "fresh") == review_intent.EXHAUSTED

    backend.run(check())


@pytest.mark.parametrize(
    ("parent_base", "requested_base"),
    [("main", "main"), ("feature", "feature"), ("feature", "main")],
    ids=["ordinary", "stored-round-base", "resolved-round-base"],
)
def test_reuse_requires_signed_matching_evidence_for_another_parent(
    backend, monkeypatch, parent_base, requested_base
):
    import json
    import secrets
    from unittest.mock import AsyncMock

    from hive.bus.domain import review_dispatch
    from hive.engine import bus_gate, envelope

    head = "a" * 40
    base = "b" * 40
    signing_key = secrets.token_bytes(32)
    reviewer = "deepseek-flash"
    signed = envelope.new_envelope(
        job_id="child", repo="repo", host="test", command="review", key_id=envelope.key_id_for(signing_key)
    )
    signed.update(head_sha=head, base_sha=base)
    envelope.set_section(signed, "verdict", {"verdict": "request_changes", "model": reviewer})
    envelope.set_outcome(signed, "done")
    envelope.attach_hmac(signed, signing_key)
    monkeypatch.setenv("HIVE_ENGINE_GATE", "enforce")
    monkeypatch.delenv("HIVE_REVIEW_SHARE_SIGNED_VERDICTS", raising=False)
    monkeypatch.setattr(envelope, "load_keys_dir", lambda **kwargs: {"test": signing_key})
    monkeypatch.setattr(bus_gate, "record", lambda *args, **kwargs: None)
    monkeypatch.setattr(bus_gate, "log_decision", lambda *args, **kwargs: None)
    read_facts = AsyncMock(return_value={"judged_head": head})
    monkeypatch.setattr(review_dispatch, "judged_facts_of_row", read_facts)
    monkeypatch.setattr(
        review_dispatch, "judged_head_of_row", AsyncMock(side_effect=AssertionError("CP read in reuse"))
    )

    async def check():
        repo = backend.repo
        key = review_intent.identity("p", "repo", "feature", head)
        assert await review_dispatch.read_verdict_reuse_inputs(repo, "second") is None
        monkeypatch.setenv("HIVE_REVIEW_SHARE_SIGNED_VERDICTS", "1")
        inputs = await review_dispatch.read_verdict_reuse_inputs(repo, "second")
        read_facts.assert_awaited_once_with("second")

        def unexpected_key_read(**kwargs):
            pytest.fail("signing keys read inside the write transaction")

        monkeypatch.setattr(envelope, "load_keys_dir", unexpected_key_read)
        fields = dict(
            repo="repo", project="p", head_branch="feature", started_at=1, submitter_urn="source"
        )
        async with repo.connection() as tx:
            await review_intent.reserve(tx, key, "child")
            await repo.submit_job(tx, **fields, id="original", kind="build:codex", base_branch="main")
            await repo.submit_job(
                tx,
                **fields,
                id="child",
                kind="review:build",
                parent_job_id="first",
                base_branch=requested_base,
                claimed_model=reviewer,
                status="done",
                result_json=json.dumps(
                    {"verdict": {"verdict": "request_changes", "head": head}, "review_envelope": signed}
                ),
            )
            await repo.submit_job(
                tx,
                **fields,
                id="second",
                kind="fix:codex",
                parent_job_id="original",
                base_branch=parent_base,
                status="needs-review",
                claimed_model="qwen38",
                result_json=json.dumps({"head_sha": head, "author_model": "qwen38"}),
            )
            await tx.execute(
                "UPDATE review_intents SET gate_state='ready',gate_evidence=?",
                (json.dumps({"state": "ready", "merge_base": base}),),
            )

            writes = []

            async def reuse(reuse_inputs=None, target=requested_base):
                return await review_dispatch.reuse_intent_verdict(
                    tx,
                    repo,
                    key,
                    "second",
                    target,
                    now=2,
                    emit_event=None,
                    reuse_inputs=reuse_inputs,
                    after_commit=writes,
                )

            assert await reuse() is None
            assert await reuse(({"judged_head": "c" * 40}, inputs[1])) is None
            assert await reuse(inputs, "unrelated") is None
            other_base = "main" if requested_base == "feature" else "feature"
            assert await reuse(inputs, other_base) is None
            assert await reuse(inputs) == "child"
            assert writes
            read_facts.assert_awaited_once_with("second")
            async with tx.execute("SELECT status,result FROM jobs WHERE id='second'") as cursor:
                status, result = await cursor.fetchone()
            assert status == "needs-review"
            assert json.loads(result)["review_evidence"]["verdict"]["verdict"] == "request_changes"

    backend.run(check())


def test_reuse_own_verdict_requires_matching_target_and_head(backend):
    import json

    from hive.bus.domain import review_dispatch

    head = "a" * 40
    verdict = {"verdict": "request_changes", "head": head}
    fields = dict(project="p", repo="repo", head_branch="feature", started_at=1, submitter_urn="author")

    async def check():
        repo = backend.repo
        async with repo.connection() as tx:
            await repo.submit_job(tx, **fields, id="original", kind="build:codex", base_branch="main")
            await repo.submit_job(
                tx, **fields, id="parent", kind="fix:codex", parent_job_id="original", base_branch="feature",
                result_json=json.dumps({"review_evidence": {"review_job_id": "child", "verdict": verdict}}),
            )
            await repo.submit_job(
                tx, **fields, id="child", kind="review:fix:codex", parent_job_id="parent", base_branch="feature",
                status="done", result_json=json.dumps({"verdict": verdict}),
            )

            async def reuse(base, judged_head=head):
                key = review_intent.identity("p", "repo", "feature", judged_head)
                return await review_dispatch.reuse_intent_verdict(
                    tx, repo, key, "parent", base, now=2, emit_event=None,
                )

            assert await reuse("feature") == "child"
            assert await reuse("main") is None
            assert await reuse("feature", "b" * 40) is None
            await tx.execute("UPDATE jobs SET base_branch='main' WHERE id='child'")
            assert await reuse("main") == "child"
            assert await reuse("feature") is None

    backend.run(check())


def test_review_result_patch_spends_budget_only_for_failed_child(backend, monkeypatch):
    from hive.bus.routers import jobs
    from hive.bus.schemas import JobUpdate

    repo = backend.repo
    monkeypatch.setattr(jobs, "hive_repo", lambda: repo)
    monkeypatch.setenv("HIVE_REVIEW_INFRA_RETRY_MAX", "1")
    key = review_intent.identity("p", "repo", "feature", "a" * 40)
    claimant = "urn:agent:codex:reviewer"

    async def check():
        for status, expected in (("cancelled", 0), ("failed", 1)):
            async with repo.connection() as tx:
                assert await review_intent.reserve(tx, key, status) is None
                await repo.submit_job(
                    tx, id=status, kind="review:build", status="running",
                    started_at=1, submitter_urn="author", claimed_by=claimant, max_retries=0,
                )
                await tx.commit()
            await jobs.update_job(
                status,
                JobUpdate(status=status, claimed_by=claimant, result={"failure_reason": "reviewer_unavailable"}),
            )
            async with repo.connection() as tx:
                async with tx.execute(
                    "SELECT COUNT(*) FROM review_intent_failures WHERE child_id=?", (status,)
                ) as cursor:
                    assert (await cursor.fetchone())[0] == expected
                assert await review_intent.infrastructure_failures(tx, key) == expected
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, key, "next") == review_intent.EXHAUSTED

    backend.run(check())


def test_gate_persists_numbers_and_probe_runs_once(backend, monkeypatch):
    import asyncio
    from unittest.mock import Mock

    from hive.bus.domain import review_preflight

    measure = Mock(return_value={"state": "too_large", "diff_bytes": 500_000, "max_diff_bytes": 400_000})
    monkeypatch.setattr(review_preflight, "measure", measure)

    async def check():
        repo = backend.repo
        key = review_intent.identity("p", "repo", "feature", "a" * 40)
        await asyncio.gather(review_intent.prepare(repo, key, "main"), review_intent.prepare(repo, key, "main"))
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, key, "first", base="main") == "too_large"
            assert await review_intent.reserve(tx, key, "second", base="main") == "too_large"
            evidence = await review_intent.disposition(tx, key, "too_large")
            assert evidence["diff_bytes"] == 500_000 and evidence["max_diff_bytes"] == 400_000
            assert (await review_intent.stats(tx))["reviews_created_distribution"] == {0: 1}
        measure.assert_called_once()

    backend.run(check())


def test_child_registration_is_idempotent_during_reserve_prepare_and_probe(backend, monkeypatch):
    from hive.bus.domain import review_preflight

    monkeypatch.setattr(review_preflight, "measure", lambda *args: {"state": "ready"})

    async def check():
        repo = backend.repo
        old = ("p", "repo", "feature", "a" * 40)
        new = (*old[:3], "b" * 40)
        async with repo.connection() as tx:
            for _ in range(2):
                assert await review_intent.reserve(tx, old, "child") is None
            await repo.submit_job(
                tx,
                id="child",
                project="p",
                repo="repo",
                head_branch="feature",
                kind="review:build",
                submitter_urn="source",
                started_at=1,
                status="done",
                description=f"Review at HEAD {new[3]}",
            )
            await tx.commit()

        # The legacy brief names a different head from the durable reservation.
        # Adoption must leave the reservation intact even on the first prepare.
        for _ in range(2):
            await review_intent.prepare(repo, new, "main")
            await review_intent.probe(repo, new)
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, old, "child") is None
            async with tx.execute("SELECT head_sha FROM review_intent_children WHERE child_id='child'") as cursor:
                assert await cursor.fetchall() == [(old[3],)]
            assert (await review_intent.stats(tx))["reviews_created_distribution"] == {0: 1, 1: 1}

    backend.run(check())


@pytest.mark.parametrize(
    ("kind", "description", "recorded", "blocks"),
    [
        ("review:build", "Review at HEAD aaaaaaa", "a" * 40, False),
        ("verify:build", "verification of aaaaaaa", "a" * 40, False),
        ("review:build", "Review at HEAD " + "b" * 40, "a" * 40, False),
        ("review:build", "Review this branch", "", False),
        ("review:build", "Review this branch", "b" * 40, False),
        ("review:build", "Review this branch", "a" * 40, True),
    ],
)
def test_legacy_scan_requires_an_exact_head(backend, kind, description, recorded, blocks):
    import json

    async def check():
        repo = backend.repo
        key = ("p", "repo", "feature", "a" * 40)
        async with repo.connection() as tx:
            await repo.submit_job(
                tx,
                id="legacy",
                project="p",
                repo="repo",
                head_branch="feature",
                kind=kind,
                submitter_urn="source",
                started_at=1,
                description=description,
                result_json=json.dumps({"head_sha": recorded}),
            )
            answer = await review_intent.reserve(tx, key, "fresh", verification=kind.startswith("verify:"))
            assert answer == ("legacy" if blocks else None)

    backend.run(check())


def test_adoption_preserves_first_live_review_until_it_finishes(backend):
    async def check():
        repo = backend.repo
        key = ("p", "repo", "feature", "a" * 40)
        async with repo.connection() as tx:

            async def representative():
                async with tx.execute("SELECT child_id,reviews_created FROM review_intents") as cursor:
                    return await cursor.fetchone()

            for index, (child, status) in enumerate((("first", "running"), ("second", "queued"), ("last", "done"))):
                await repo.submit_job(
                    tx,
                    id=child,
                    project="p",
                    repo="repo",
                    head_branch="feature",
                    kind="review:build",
                    submitter_urn="source",
                    started_at=index + 1,
                    status=status,
                    description=f"Review at HEAD {key[3]}",
                )
            await review_intent.lock_intent(tx, key)
            assert await representative() == ("first", 3)
            await review_intent.lock_intent(tx, key)
            assert await representative() == ("first", 3)
            await tx.execute("UPDATE jobs SET status='done' WHERE id='first'")
            await review_intent.lock_intent(tx, key)
            assert await representative() == ("second", 3)

    backend.run(check())


@pytest.mark.parametrize("state", ["branch_missing", "base_missing", "facts_unavailable"])
def test_preflight_terminal_ref_or_bounded_mirror_retry(backend, monkeypatch, state):
    from unittest.mock import Mock

    from hive.bus.domain import review_preflight

    monkeypatch.setenv("HIVE_REVIEW_PREFLIGHT", "1")
    monkeypatch.setenv("HIVE_REVIEW_INFRA_RETRY_MAX", "2")
    measure = Mock(return_value={"state": state, "base_branch": "main"})
    if state == "facts_unavailable":
        measure.side_effect = OSError("mirror unavailable")
    monkeypatch.setattr(review_preflight, "measure", measure)

    async def check():
        repo = backend.repo
        key = ("p", "repo", "feature", "a" * 40)
        await review_intent.prepare(repo, key, "main")
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, key, "first", base="main") == state
            await tx.execute("UPDATE review_intents SET probe_after=0")
            await tx.commit()
        await review_intent.probe(repo, key)
        await review_intent.probe(repo, key)
        terminal = "facts_unavailable_exhausted" if state == "facts_unavailable" else state
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, key, "second", base="main") == terminal
            evidence = await review_intent.disposition(tx, key, terminal)
            assert evidence["head_sha"] == key[3]
            if terminal != state:
                assert evidence["probe_attempts"] == evidence["budget"] == 2
            else:
                assert evidence["base_branch"] == "main"
            # Item 42(c): the forced probe_after=0 above bootstrapped one
            # re-probe of the fact-dependent terminal gate. A gate terminal
            # from its first probe counts that probe too; the mirror-exhausted
            # gate only counts the bootstrap (its first probes were retries).
            assert evidence["reprobe_attempts"] == (1 if terminal == "facts_unavailable_exhausted" else 2)
            assert (await review_intent.stats(tx))["by_state"] == {terminal: 1}
            async with tx.execute("SELECT COUNT(*) FROM review_intent_children") as cursor:
                assert (await cursor.fetchone())[0] == 0

    backend.run(check())
    # Item 42(c): fact-dependent terminals re-probe. prepare measured once, the
    # forced probe_after=0 bootstrap measured once more; the third probe is not
    # due because the re-probe scheduled the next one +900s out.
    assert measure.call_count == 2


@pytest.mark.parametrize("verification", [True, False])
def test_exhaustion_only_blocks_review_reservations(backend, monkeypatch, verification):
    monkeypatch.setenv("HIVE_REVIEW_INFRA_RETRY_MAX", "1")
    async def check():
        repo = backend.repo
        key = ("p", "r", "feature", "a" * 40)
        async with repo.connection() as tx:
            await review_intent.reserve(tx, key, "failed")
            await repo.submit_job(tx, id="failed", kind="review:build", submitter_urn="s", started_at=1,
                                  status="failed", result_json='{"failure_reason":"reviewer_unavailable"}')
            assert await review_intent.reserve(tx, key, "next", verification=verification) == (
                None if verification else review_intent.EXHAUSTED)
    backend.run(check())


@pytest.mark.parametrize("age,expected", [(99, 1), (101, 0)])
def test_infrastructure_failures_age_out(backend, monkeypatch, age, expected):
    now = [1000.0]
    monkeypatch.setenv("HIVE_REVIEW_INFRA_WINDOW_S", "100")
    monkeypatch.setenv("HIVE_REVIEW_PREFLIGHT", "off")
    monkeypatch.setenv("HIVE_REVIEW_INFRA_RETRY_MAX", "1")
    monkeypatch.setattr(review_intent.time, "time", lambda: now[0])
    async def check():
        repo = backend.repo
        key = ("p", "r", "feature", "a" * 40)
        async with repo.connection() as tx:
            await review_intent.reserve(tx, key, "failed")
            await repo.submit_job(tx, id="failed", kind="review:build", submitter_urn="s", started_at=1,
                                  status="failed", result_json='{"failure_reason":"reviewer_unavailable"}')
            await review_intent.observe_failure(tx, "failed", 1, {"failure_reason": "reviewer_unavailable"})
            assert await review_intent.requeue_refusal(tx, "failed") == review_intent.EXHAUSTED
            now[0] += age
            assert await review_intent.infrastructure_failures(tx, key) == expected
            assert await review_intent.requeue_refusal(tx, "failed") == (review_intent.EXHAUSTED if expected else None)
            async with tx.execute("SELECT terminal_reason FROM review_intents WHERE " + review_intent.KEY, key) as cursor:
                assert (await cursor.fetchone())[0] == (review_intent.EXHAUSTED if expected else None)
    backend.run(check())


@pytest.mark.parametrize("initial", ["base_missing", "invalid_base", "needs_rebase", "ready"])
def test_corrected_base_is_reprobed(backend, monkeypatch, initial):
    from hive.bus.domain import review_preflight
    monkeypatch.setenv("HIVE_REVIEW_PREFLIGHT", "1")
    monkeypatch.setattr(review_preflight, "measure", lambda repo, branch, head, base, lanes: {
        "state": initial if base == "wrong" else "ready"})
    async def check():
        repo = backend.repo
        key = ("p", "repo", "feature", "a" * 40)
        await review_intent.prepare(repo, key, "wrong")
        await review_intent.prepare(repo, key, "main")
        async with repo.connection() as tx:
            assert await review_intent.reserve(tx, key, "new", base="main") is None
    backend.run(check())


@pytest.mark.parametrize("legacy", [True, False])
def test_base_missing_continues_hourly_after_probe_budget(backend, monkeypatch, legacy):
    from hive.bus.domain import review_preflight
    now = [10000.0]
    monkeypatch.setattr(review_intent.time, "time", lambda: now[0])
    monkeypatch.setenv("HIVE_REVIEW_GATE_REPROBE_MAX", "1")
    monkeypatch.setattr(review_preflight, "measure", lambda *args: {"state": "base_missing"})
    async def check():
        repo = backend.repo
        key = ("p", "repo", "feature", "a" * 40)
        await review_intent.prepare(repo, key, "main")
        if legacy:
            async with repo.connection() as tx:
                await tx.execute("UPDATE review_intents SET probe_after=-1 WHERE " + review_intent.KEY, key)
                await tx.commit()
        now[0] += 3601
        assert key in await review_intent.due_keys(repo, now[0])
        monkeypatch.setattr(review_preflight, "measure", lambda *args: {"state": "ready"})
        await review_intent.probe(repo, key)
        async with repo.connection() as tx:
            assert await review_intent.request_gate(tx, key, "main") is None
    backend.run(check())


@pytest.fixture
def published_review(tmp_path, monkeypatch):
    import subprocess

    from hive import repos

    bare = tmp_path / "repo.git"

    def git(*args, data=None):
        return subprocess.check_output(
            ["git", "--git-dir", str(bare), "-c", "user.name=Test",
             "-c", "user.email=test@example.invalid", *args],
            input=data, text=True,
        ).strip()

    git("init", "--bare", "-q")
    empty = git("mktree", data="")
    base = git("commit-tree", empty, "-m", "base")
    blob = git("hash-object", "-w", "--stdin", data="change\n")
    tree = git("mktree", data=f"100644 blob {blob}\tfile\n")
    head = git("commit-tree", tree, "-p", base, "-m", "change")
    branch = "hv/punch-example-20261121"
    start = "hv/punch-example-start-20261121"
    for ref, commit in (("main", base), (start, base), (branch, head), ("empty", base)):
        git("update-ref", f"refs/heads/{ref}", commit)
    monkeypatch.setattr(repos, "load_catalog", lambda: {
        "repo": {"default_branch": "main", "clone_nfs": str(bare)},
        "RiskyEats": {"default_branch": "main", "clone_nfs": str(bare)},
    })
    return branch, start, base, head


@pytest.mark.parametrize("case", ["stranded", "stranded_base", "missing", "empty", "lane_b", "fix_round"])
def test_review_delivery_admission(backend, published_review, case):
    import json
    from types import SimpleNamespace

    from hive.bus.domain import review_dispatch

    branch, start, base_sha, head = published_review

    async def check():
        repo = backend.repo
        name = "RiskyEats" if case == "lane_b" else "repo"
        source = {"empty": "empty", "missing": "absent"}.get(case, branch)
        result = {"head_sha": head}
        if case in {"stranded", "stranded_base", "missing"}:
            result = {
                "base_sha": base_sha, "commits": [], "files_changed": [],
                "finalizer": {"status": "skipped_codex_delivery"},
                "codex_delivery": {"delivered": False},
                "remote_sha": base_sha,
            }
            if case == "stranded_base":
                result["head_sha"] = base_sha
        elif case == "empty":
            result = {"head_sha": base_sha, "base_sha": base_sha, "commits": [], "files_changed": []}
        parent_base = branch if case == "fix_round" else "main"
        fields = dict(repo=name, head_branch=source, submitter_urn="author", kind="build:codex", started_at=1)
        async with repo.connection() as tx:
            if case == "fix_round":
                await repo.submit_job(tx, id="original", base_branch=start, **fields)
            await repo.submit_job(
                tx, id="parent", base_branch=parent_base, status="needs-review",
                parent_job_id="original" if case == "fix_round" else None,
                result_json=json.dumps(result), **fields,
            )
            req = SimpleNamespace(
                kind="review:build:codex", repo=name, project=None, head_branch=source,
                base_branch=parent_base, description="", review_head_sha=None, parent_job_id="parent",
            )
            key = await review_intent.request_identity(tx, req)
            if case == "missing":
                assert key is None
            elif case != "lane_b":
                assert key[-1] == (base_sha if case == "empty" else head)
            await tx.commit()
        expected_base = start if case == "fix_round" else parent_base
        await review_intent.prepare(repo, key, expected_base)
        async with repo.connection() as tx:
            child = await review_dispatch.dispatch_needs_review(tx, repo, "parent", now=100)
            if case in {"stranded", "stranded_base", "fix_round"}:
                assert child
                async with tx.execute("SELECT base_branch,description FROM jobs WHERE id=?", (child,)) as cursor:
                    actual_base, description = await cursor.fetchone()
                assert actual_base == expected_base
                assert f"at HEAD {head}" in description
            else:
                assert child is None

    backend.run(check())


def test_cancelled_reviews_and_old_infra_failures_do_not_exhaust_budget(backend, monkeypatch, published_review):
    import json

    branch, _, _, head = published_review
    clock = [1000]
    monkeypatch.setattr(review_intent, "time", type("Clock", (), {"time": staticmethod(lambda: clock[0])}))
    monkeypatch.setenv("HIVE_REVIEW_INFRA_WINDOW_S", "60")
    monkeypatch.setenv("HIVE_REVIEW_INFRA_RETRY_MAX", "3")

    async def check():
        repo = backend.repo
        key = ("repo", "repo", branch, head)
        await review_intent.prepare(repo, key, "main")
        async with repo.connection() as tx:
            infra = {"failure_reason": "reviewer_unavailable"}
            for i in range(3):
                child = f"review-{i}"
                assert await review_intent.reserve(tx, key, child, base="main") is None
                await repo.submit_job(
                    tx, id=child, repo="repo", head_branch=branch, kind="review:build:local",
                    status="failed", started_at=clock[0], submitter_urn="reviewer", result_json=json.dumps(infra),
                )
                await review_intent.observe_failure(tx, child, 1, infra)
            assert await review_intent.reserve(tx, key, "blocked") == review_intent.EXHAUSTED
            await tx.execute("UPDATE jobs SET status='cancelled' WHERE id IN ('review-0','review-1')")
            await repo.archive_and_requeue_job(tx, job_id="review-0", actor="test", reason="retry", archived_at=clock[0])
            await tx.execute("UPDATE jobs SET status='failed',result=? WHERE id='review-0'",
                             (json.dumps({"failure_reason": "model_output_invalid"}),))
            await review_intent.observe_failure(tx, "review-1", 1, infra)
            unverified = {"failure_reason": "review_unverified"}
            await repo.submit_job(
                tx, id="unverified", repo="repo", head_branch=branch, kind="review:build:local",
                status="failed", started_at=clock[0], submitter_urn="reviewer", result_json=json.dumps(unverified),
            )
            await review_intent.insert_child(tx, key, "unverified")
            await review_intent.observe_failure(tx, "unverified", 1, unverified)
            await tx.execute(
                "INSERT INTO review_intent_failures(child_id,attempt,reason,observed_at) VALUES(?,?,?,?) "
                "ON CONFLICT(child_id,attempt) DO NOTHING",
                ("unverified", 1, "review_unverified", clock[0]),
            )
            assert await review_intent.infrastructure_failures(tx, key) == 1
            clock[0] += 61
            await repo.submit_job(
                tx, id="legacy-old", repo="repo", head_branch=branch, kind="review:build:local",
                status="failed", started_at=900, ended_at=950, submitter_urn="reviewer",
                result_json=json.dumps(infra),
            )
            await review_intent.insert_child(tx, key, "legacy-old")
            assert await review_intent.infrastructure_failures(tx, key) == 0
            assert await review_intent.reserve(tx, key, "recovered", base="main") is None

    backend.run(check())


@pytest.mark.parametrize("case", ["stranded", "fix_round", "missing", "empty"])
def test_submit_review_admits_catalogued_delivery(backend, monkeypatch, published_review, case):
    import json
    from unittest.mock import AsyncMock

    from fastapi import HTTPException

    from hive.bus.routers import jobs
    from hive.bus.schemas import JobCreate

    branch, start, base_sha, head = published_review
    repo = backend.repo
    source = {"missing": "absent", "empty": "empty"}.get(case, branch)
    parent_base = branch if case == "fix_round" else "main"
    monkeypatch.setattr(jobs, "hive_repo", lambda: repo)
    monkeypatch.setattr(jobs, "require_orchestrator_submitter", AsyncMock())
    monkeypatch.setattr(repo, "list_agents", AsyncMock(return_value=[
        {"kind": "codex", "host": "worker", "status": "online"},
    ]))
    monkeypatch.setattr(jobs, "job_agent_eligible", lambda *_: (True, ""))
    monkeypatch.setattr(jobs, "resolve_workspace_shadow", lambda *_: ("workspace", "explicit"))
    monkeypatch.setattr(jobs._ba_mod, "resolve_remote_url", lambda _: None)
    monkeypatch.setattr(jobs, "emit_event", AsyncMock())

    async def check():
        fields = dict(repo="repo", head_branch=source, submitter_urn="author", kind="build:codex", started_at=1)
        result = {"head_sha": head} if case == "fix_round" else {}
        if case == "stranded":
            result = {
                "finalizer": {"status": "skipped_codex_delivery"},
                "codex_delivery": {"delivered": False},
                "base_sha": base_sha,
                "remote_sha": base_sha,
            }
        async with repo.connection() as tx:
            if case == "fix_round":
                await repo.submit_job(tx, id="original", base_branch=start, **fields)
            await repo.submit_job(
                tx, id="parent", base_branch=parent_base, status="needs-review",
                parent_job_id="original" if case == "fix_round" else None,
                result_json=json.dumps(result), **fields,
            )
            await tx.commit()
        request = JobCreate(
            kind="review:build:codex", repo="repo", head_branch=source, base_branch=parent_base,
            description="Review the published delivery.", submitter_urn="author", parent_job_id="parent",
        )
        if case in {"missing", "empty"}:
            with pytest.raises(HTTPException) as error:
                await jobs.create_job(request)
            assert error.value.status_code == 409
            detail = error.value.detail
            assert (detail["reason"] if isinstance(detail, dict) else detail) == {
                "missing": "head_unresolved", "empty": "empty_diff",
            }[case]
            return
        response = await jobs.create_job(request)
        async with repo.connection() as tx:
            async with tx.execute(
                "SELECT j.base_branch,i.head_sha FROM jobs j JOIN review_intent_children i ON j.id=i.child_id "
                "WHERE j.id=?", (response["id"],)
            ) as cursor:
                assert tuple(await cursor.fetchone()) == (start if case == "fix_round" else "main", head)

    backend.run(check())


@pytest.mark.parametrize("mode", ["submit", "resume"])
def test_changed_tip_refreshes_refusal(backend, monkeypatch, published_review, tmp_path, mode):
    import subprocess
    from unittest.mock import AsyncMock, Mock

    from hive.bus.domain import review_dispatch, review_preflight

    branch, _, base, head = published_review
    clock = [1000.0]
    monkeypatch.setattr(review_intent.time, "time", lambda: clock[0])
    measure = Mock(wraps=review_preflight.measure)
    monkeypatch.setattr(review_preflight, "measure", measure)
    monkeypatch.setattr(review_dispatch, "legacy_review_dispatch_enabled", lambda: True)
    monkeypatch.setattr(review_dispatch, "judged_head_of_row", AsyncMock(return_value=""))
    monkeypatch.setattr(review_dispatch, "read_verdict_reuse_inputs", AsyncMock(return_value=None))
    dispatch = AsyncMock()
    monkeypatch.setattr(review_dispatch, "dispatch_needs_review", dispatch)

    def git(*args):
        return subprocess.check_output(
            ["git", "--git-dir", str(tmp_path / "repo.git"),
             "-c", "user.name=Test", "-c", "user.email=test@example.invalid", *args],
            text=True,
        ).strip()

    requested = git("commit-tree", head + "^{tree}", "-p", head, "-m", "delivery")
    ref = f"refs/heads/{branch}"
    git("update-ref", ref, base)

    async def check():
        repo = backend.repo
        key = ("repo", "repo", branch, requested)
        await review_intent.prepare(repo, key, "main")
        if mode == "resume":
            async with repo.connection() as tx:
                await repo.submit_job(
                    tx, id="parent", repo="repo", head_branch=branch, kind="build:codex",
                    submitter_urn="author", started_at=1, status="needs-review",
                )
                await review_intent.bind_parent(tx, key, "parent", resume=True)
                await tx.commit()

        async def refresh():
            if mode == "resume":
                await review_intent.resume_dispatches(repo)
            else:
                await review_intent.prepare(repo, key, "main")

        async def gate():
            async with repo.connection() as tx:
                state = await review_intent.request_gate(tx, key, "main")
                evidence = await review_intent.disposition(tx, key, state)
                return state, evidence.get("observed_head")

        assert await gate() == ("head_moved", base)
        await refresh()
        assert await gate() == ("head_moved", base)
        assert measure.call_count == 1

        git("update-ref", ref, head)
        await refresh()
        assert await gate() == ("head_moved", head)
        assert measure.call_count == 2

        git("update-ref", ref, requested)
        clock[0] += 9
        await refresh()
        assert await gate() == ("head_moved", head)
        assert measure.call_count == 2

        clock[0] += 1
        await refresh()
        assert await gate() == (None, None)
        assert measure.call_count == 3
        assert measure.call_args.args[2] == requested
        assert dispatch.await_count == int(mode == "resume")
        if mode == "submit":
            async with repo.connection() as tx:
                assert await review_intent.reserve(tx, key, "child", base="main") is None

    backend.run(check())


@pytest.mark.parametrize("state", ["branch_missing", "base_missing"])
def test_published_ref_refreshes_refusal(backend, monkeypatch, state):
    from unittest.mock import Mock

    from hive.bus.domain import review_preflight

    key = ("repo", "repo", "feature", "a" * 40)
    tips = {} if state == "branch_missing" else {"feature": key[3]}
    measure = Mock(side_effect=[{"state": state, "observed_head": tips.get("feature")}, {"state": "ready"}])
    monkeypatch.setattr(review_preflight, "measure", measure)
    monkeypatch.setattr(review_preflight, "branch_tip", lambda repo, ref: tips.get(ref))

    async def check():
        repo = backend.repo
        await review_intent.prepare(repo, key, "main")
        await review_intent.prepare(repo, key, "main")
        assert measure.call_count == 1
        tips.update(feature=key[3], main="b" * 40)
        await review_intent.prepare(repo, key, "main")
        assert measure.call_count == 2
        async with repo.connection() as tx:
            assert await review_intent.request_gate(tx, key, "main") is None

    backend.run(check())


@pytest.mark.parametrize("state", ["invalid_ref"])
def test_name_refusals_are_terminal(backend, monkeypatch, state):
    # invalid_base is no longer terminal: review_preflight admits a base against
    # the lane targets/aliases read from merge_lanes (plus the default branch
    # and stage patterns), and lane configuration changes at run time. Only the
    # name-only refusals (invalid_ref, protected_head) stay stopped at
    # probe_after=-1.
    from unittest.mock import Mock

    from hive.bus.domain import review_preflight

    clock = [1000.0]
    monkeypatch.setattr(review_intent.time, "time", lambda: clock[0])
    measure = Mock(return_value={"state": state})
    branch_tip = Mock()
    monkeypatch.setattr(review_preflight, "measure", measure)
    monkeypatch.setattr(review_preflight, "branch_tip", branch_tip)

    async def check():
        repo = backend.repo
        key = ("repo", "repo", "feature", "a" * 40)
        base = "hv/lb-topic"
        await review_intent.prepare(repo, key, base)
        async with repo.connection() as tx:
            async with tx.execute("SELECT probe_after FROM review_intents") as cursor:
                assert (await cursor.fetchone())[0] == -1
            evidence = await review_intent.disposition(tx, key, state)
            assert "hv/<owner>-<topic>-(start|base)-YYYYMMDD" in evidence["accepted_bases"]
        clock[0] += 86400
        assert key not in await review_intent.due_keys(repo, clock[0])
        await review_intent.probe(repo, key)
        await review_intent.prepare(repo, key, base)
        assert measure.call_count == 1
        branch_tip.assert_not_called()

    backend.run(check())


def test_invalid_base_refusal_opens_when_lane_configuration_admits_the_base(backend, monkeypatch):
    # A refusal recorded under an older lane configuration must be re-measured on
    # the reprobe cadence and open once merge_lanes admits the base.
    from unittest.mock import Mock

    from hive.bus.domain import review_preflight

    clock = [1000.0]
    monkeypatch.setattr(review_intent.time, "time", lambda: clock[0])
    measure = Mock(side_effect=[{"state": "invalid_base"}, {"state": "ready"}])
    monkeypatch.setattr(review_preflight, "measure", measure)
    monkeypatch.setattr(review_preflight, "branch_tip", Mock())

    async def check():
        repo = backend.repo
        key = ("repo", "repo", "feature", "a" * 40)
        base = "hv/lb-topic"
        await review_intent.prepare(repo, key, base)
        async with repo.connection() as tx:
            async with tx.execute(
                "SELECT gate_state,probe_after FROM review_intents WHERE " + review_intent.KEY, key
            ) as cursor:
                state, probe_after = await cursor.fetchone()
        assert state == "invalid_base"
        # A reprobe is scheduled (not stopped at -1) and the disposition records
        # the admitted base shapes for the parent.
        assert probe_after > clock[0]
        async with repo.connection() as tx:
            disposition = await review_intent.disposition(tx, key, "invalid_base")
        assert "hv/<owner>-<topic>-(start|base)-YYYYMMDD" in disposition["accepted_bases"]
        # The lane configuration now admits the base: wait out the reprobe
        # interval, reserve through the gate, and the re-measure must open it.
        clock[0] += 901
        assert key in await review_intent.due_keys(repo, clock[0])
        await review_intent.probe(repo, key)
        async with repo.connection() as tx:
            async with tx.execute(
                "SELECT gate_state,probe_after FROM review_intents WHERE " + review_intent.KEY, key
            ) as cursor:
                state, probe_after = await cursor.fetchone()
        assert state == "ready"
        assert probe_after == 0
        assert measure.call_count == 2

    backend.run(check())
