"""Unpinned pool work falls through to the operator's hosted list after the bounded wait (2026-11-11).

Live: 28 ``review:build:zeroclaw`` jobs with no ``preferred_models`` sat 7-73 min behind a saturated local engine
while 26 pool workers polled and got 204, because :func:`hive.cp.gpu_slots.fallthrough_model` needed at least two
preferred models (it only ever picked a LATER entry of the job's own list), so an unpinned job could never fall
through at all.
"""

from __future__ import annotations

import json
import os
import tempfile
from unittest import mock

from hive.core import budget_gate, model_registry, role_slots
from hive.cp import gpu_slots

ROLE = role_slots.RoleSlot(
    name="author.local-gpu",
    capabilities=frozenset({"author"}),
    cost_class="local",
    spill_rank=10,
    hard_cap_reason="gpu_slots",
    models=("test-coder",),
    providers=("local",),
    metadata={"pool_default": True, "pool_author_ceiling": 2, "pool_hard_ceiling": 3, "pool_reserve": 1},
)
HOSTED = "mimo-v2.6-flash,muse-spark-1.3-contributor,deepseek-flash"


def _family(model):
    return {"muse-spark-1.3-contributor": "meta", "deepseek-flash": "deepseek", "mimo-v2.6-flash": "xiaomi"}.get(
        str(model).lower(), f"model:{str(model).lower()}"
    )


def _fall(prefs, kind, *, waited=1000.0, wait=900.0, author=None, family_of=_family, env=None):
    with mock.patch.dict(os.environ, {gpu_slots.FALLTHROUGH_MODELS_ENV: HOSTED, **(env or {})}):
        with mock.patch.object(model_registry, "off_until_active", return_value=None):
            return gpu_slots.fallthrough_model(
                prefs,
                ROLE,
                kind,
                queued_at=0.0,
                now=waited,
                wait_s=wait,
                author_model=author,
                family_of=family_of,
                forbidden=lambda name: False,
            )


def test_the_hosted_list_keeps_the_operators_order():
    with mock.patch.dict(os.environ, {gpu_slots.FALLTHROUGH_MODELS_ENV: " b , a ,b, c "}):
        assert gpu_slots.fallthrough_models() == ("b", "a", "c")
    with mock.patch.dict(os.environ, {gpu_slots.FALLTHROUGH_MODELS_ENV: ""}):
        assert gpu_slots.fallthrough_models()[:3] == ("deepseek-flash", "deepseek", "mimo-v2.6-flash")


def test_an_unpinned_authoring_job_falls_onto_the_first_non_mimo_model():
    assert _fall([], "build:zeroclaw") == "muse-spark-1.3-contributor"
    assert _fall(None, "build:zeroclaw") == "muse-spark-1.3-contributor"


def test_an_unpinned_job_waits_the_bounded_wait_first():
    assert _fall([], "build:zeroclaw", waited=899.0) is None
    assert _fall([], "build:zeroclaw", waited=900.0) == "muse-spark-1.3-contributor"
    assert _fall([], "build:zeroclaw", wait=None) is None


def test_an_unpinned_review_needs_a_known_author_and_leaves_the_authors_family():
    # fail closed: no author, no fall-through
    assert _fall([], "review:build:zeroclaw") is None
    assert _fall([], "review:build:zeroclaw", author="test-coder", family_of=None) is None
    # the author's family is skipped; the next hosted model takes it
    assert _fall([], "review:build:zeroclaw", author="test-coder") == "muse-spark-1.3-contributor"
    assert _fall([], "review:build:zeroclaw", author="muse-spark-1.3-contributor") == "deepseek-flash"


def test_a_model_over_budget_is_skipped_for_an_unpinned_job():
    with tempfile.TemporaryDirectory() as tmp:
        over = os.path.join(tmp, "over.json")
        with open(over, "w", encoding="utf-8") as fh:
            json.dump({"schema_version": 1, "over": {"muse-spark-1.3-contributor": {"mtd_usd": 1}}}, fh)
        assert _fall([], "build:zeroclaw", env={budget_gate.ENV: over}) == "deepseek-flash"


def test_a_single_pin_is_still_a_pin_and_off_pool_work_never_falls_through():
    assert _fall(["test-coder"], "build:zeroclaw") is None  # names no next model
    assert _fall(["deepseek-flash"], "build:zeroclaw") is None  # never waited on the pool
    assert _fall([], "verify:build:zeroclaw") is None  # verify loads no engine


def test_a_pinned_list_keeps_its_own_later_entries():
    assert _fall(["test-coder", "mimo-v2.6-flash", "deepseek-flash"], "build:zeroclaw") == "mimo-v2.6-flash"
    assert (
        _fall(["test-coder", "mimo-v2.6-flash", "deepseek-flash"], "review:x", author="test-coder") == "deepseek-flash"
    )


def test_minimax_is_never_a_fall_through_target():
    with mock.patch.dict(os.environ, {gpu_slots.FALLTHROUGH_MODELS_ENV: "minimax-m3,deepseek-flash"}):
        got = gpu_slots.fallthrough_model(
            [], ROLE, "build:x", queued_at=0.0, now=1000.0, wait_s=900.0, forbidden=lambda name: False
        )
    assert got == "deepseek-flash"


def test_fallthrough_state_names_the_wait():
    assert gpu_slots.fallthrough_state(0.0, 100.0, None) == "off"
    assert gpu_slots.fallthrough_state(0.0, 100.0, 900.0) == "waiting"
    assert gpu_slots.fallthrough_state(0.0, 900.0, 900.0) == "eligible"
    assert gpu_slots.fallthrough_state(None, 900.0, 900.0) == "waiting"
