"""The seat reviewer's author checks, pinned against their own removal (2026-11-13).

* ``_ANTHROPIC_AUTHOR_RE``: an id the family table DOES know (qwen, deepseek, google, minimax) but that also
  names an Anthropic model is refused by the anthropic seat. The family test alone passes every one of them.
* ``_author_models``: every object shape a row may record an author in (a model/name/id object, nested
  objects, an object under ``models.authors``, mixed and nested lists) is read, so a co-author named there is
  refused; a dict with only other keys, ``None``, ints or an empty list adds nothing.
* recursion: ``add()`` recurses without a depth bound. A 5000-deep authors list raises ``RecursionError`` out of
  the submit endpoint (an unhandled 500) instead of refusing. A depth cap now names an unknown author, so the seat refuses the row.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import pytest
from fastapi import HTTPException

os.environ.setdefault("HIVE_BACKEND", "sqlite")

import agent_bus
from hive import review_queue
from hive.bus.routers import admin as admin_router
from hive.persistence.sqlite import SqliteHiveRepository

ACTOR = "urn:agent:claude-code:studio:seat"
SEAT = "studio-claude-reviewer"
RESULT = {"files_changed": ["hive/thing.py"], "head_sha": "b" * 40, "commits": ["b" * 40]}

#: known, non-anthropic families by the table, but each id names an Anthropic model
KNOWN_FAMILY_ANTHROPIC_IDS = (
    "qwen-opus",
    "deepseek-claude",
    "gemma4-31b/claude-sonnet",
    "qwen38+claude",
    "minimax-m3-opus",
)

#: (result fields, description): each records an anthropic co-author in a non-string shape
AUTHOR_SHAPES = (
    ({"author": {"model": "claude"}}, "author object with model"),
    ({"author": {"model": {"name": "claude"}}}, "model object with name"),
    ({"models": {"authors": {"model": "claude-sonnet-5-5"}}}, "object under models.authors"),
    ({"models": {"authors": {"name": "claude"}}}, "name object under models.authors"),
    ({"author": {"id": "opus"}}, "author object with id"),
    ({"author": [7, None, "claude"]}, "mixed list"),
    ({"models": {"authors": [7, None, {"id": "opus"}]}}, "mixed list with an object"),
    ({"author": [[["claude"]]]}, "list nested three deep"),
    ({"models": {"author": [["qwen38", ["anthropic/claude-haiku-5-5"]]]}}, "nested list under models.author"),
)


def _seat() -> dict:
    return next(entry for entry in review_queue.load_roster() if entry["id"] == SEAT)


def _seat_ok(claimed_model: str, result: dict) -> bool:
    with mock.patch.dict(os.environ, {"HIVE_ALLOW_ANTHROPIC_REVIEW": "seat"}):
        return admin_router._reviewer_family_ok(
            _seat(),
            review_queue.legacy_author_model({"claimed_model": claimed_model}, result),
            authors=admin_router._author_models(claimed_model, result),
        )


class KnownFamilyAnthropicIdTests(unittest.TestCase):
    def test_the_family_table_knows_each_id_as_a_non_anthropic_family(self):
        # the premise: without the regex these ids would pass the family test
        for author in KNOWN_FAMILY_ANTHROPIC_IDS:
            family = review_queue.family_of(author)
            self.assertTrue(family, author)
            self.assertNotEqual(family, "anthropic", author)
            self.assertFalse(family.startswith(review_queue.UNKNOWN_FAMILY_PREFIX), author)

    def test_the_seat_refuses_them_as_the_claimed_author(self):
        with mock.patch.dict(os.environ, {"HIVE_ALLOW_ANTHROPIC_REVIEW": "seat"}):
            for author in KNOWN_FAMILY_ANTHROPIC_IDS:
                self.assertFalse(admin_router._reviewer_family_ok(_seat(), author), author)

    def test_the_seat_refuses_them_as_a_co_author(self):
        with mock.patch.dict(os.environ, {"HIVE_ALLOW_ANTHROPIC_REVIEW": "seat"}):
            for author in KNOWN_FAMILY_ANTHROPIC_IDS:
                self.assertFalse(
                    admin_router._reviewer_family_ok(_seat(), "qwen38", authors=["qwen38", author]), author
                )
            # the control: the same call with clean authors is allowed
            self.assertTrue(admin_router._reviewer_family_ok(_seat(), "qwen38", authors=["qwen38", "deepseek-flash"]))

    def test_a_fleet_route_still_reviews_them(self):
        # the regex is a seat-only rule: a cross-family fleet route keeps the plain family test
        route = next(entry for entry in review_queue.load_roster() if entry["id"] == "cerberus-reviewer")
        for author in ("qwen-opus", "deepseek-claude", "minimax-m3-opus"):
            self.assertTrue(admin_router._reviewer_family_ok(route, author), author)


class AuthorShapeTests(unittest.TestCase):
    def test_every_object_shape_is_read(self):
        for extra, what in AUTHOR_SHAPES:
            found = admin_router._author_models("qwen38", {**RESULT, **extra})
            self.assertEqual(found[0], "qwen38", what)
            self.assertGreater(len(found), 1, what)

    def test_every_object_shape_is_refused_by_the_seat(self):
        for extra, what in AUTHOR_SHAPES:
            self.assertFalse(_seat_ok("qwen38", {**RESULT, **extra}), what)
        self.assertTrue(_seat_ok("qwen38", RESULT))

    def test_objects_without_a_model_name_or_id_add_nothing(self):
        for extra in (
            {"author": {"vendor": "claude", "note": "opus"}},
            {"author": {"model": None, "name": 7, "id": []}},
            {"author": {}},
            {"author": []},
            {"author": [None, 7, [], {}]},
            {"models": {"authors": {"by": "claude"}}},
            {"models": {"authors": []}},
            {"author_model": None},
        ):
            self.assertEqual(admin_router._author_models("qwen38", {**RESULT, **extra}), ["qwen38"], extra)
            self.assertTrue(_seat_ok("qwen38", {**RESULT, **extra}), extra)


def _deep(depth: int, leaf: str) -> list:
    root = node = []
    for _ in range(depth):
        child: list = []
        node.append(child)
        node = child
    node.append(leaf)
    return root


async def _submit_deep_row(depth: int):
    with tempfile.TemporaryDirectory() as temp:
        repo = SqliteHiveRepository(str(Path(temp) / "deep.db"))
        await repo.init(agent_bus.SCHEMA)
        result = {**RESULT, "models": {"authors": _deep(depth, "claude-opus-5-5")}}
        async with repo.connection() as tx:
            await tx.execute(
                "INSERT INTO jobs (id, submitter_urn, kind, status, started_at, claimed_model, repo, head_branch, "
                "base_branch, result) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    "deep-1",
                    "urn:submitter",
                    "build:zeroclaw",
                    "needs-review",
                    time.time(),
                    "qwen38",
                    "graeae-hive",
                    "hv/deep-1",
                    "deploy/integrate-20261017",
                    json.dumps(result),
                ),
            )
            await tx.commit()
        with mock.patch.dict(os.environ, {"HIVE_ALLOW_ANTHROPIC_REVIEW": "seat"}):
            with mock.patch.object(admin_router, "hive_repo", lambda: repo):
                return await admin_router.admin_submit_review(
                    agent_bus.ReviewRequest(job_id="deep-1", reviewer_route=SEAT, reason="seat reviewer"),
                    actor=ACTOR,
                )


def test_a_shallow_nested_anthropic_author_is_refused_on_submit():
    import asyncio

    with pytest.raises(HTTPException) as ctx:
        asyncio.run(_submit_deep_row(50))
    assert ctx.value.detail == "author_family_route"


def test_a_5000_deep_authors_list_is_refused_not_a_500():
    import asyncio

    with pytest.raises(HTTPException) as ctx:
        asyncio.run(_submit_deep_row(5000))
    assert ctx.value.detail == "author_family_route"


def test_a_shallow_nested_author_list_is_still_read():
    nested = ["qwen38", ["claude-opus-5-5"]]
    assert "claude-opus-5-5" in admin_router._author_models(None, {"models": {"authors": nested}})


def test_too_deep_names_the_unknown_author_sentinel():
    deep = "x"
    for _ in range(20):
        deep = [deep]
    assert admin_router._AUTHOR_TOO_DEEP in admin_router._author_models(None, {"models": {"authors": deep}})


def _wrap_list(n: int, leaf):
    value = leaf
    for _ in range(n):
        value = [value]
    return value


def _wrap_map(n: int, leaf):
    value = leaf
    for _ in range(n):
        value = {"model": value}
    return value


def _authors_of(value):
    return admin_router._author_models(None, {"models": {"authors": value}})


@pytest.mark.parametrize("wrap", [_wrap_list, _wrap_map])
def test_a_clean_leaf_wrapped_exactly_at_the_cap_is_read_and_allowed_by_the_seat(wrap, monkeypatch):
    monkeypatch.setenv("HIVE_ALLOW_ANTHROPIC_REVIEW", "seat")
    assert admin_router._AUTHOR_MODELS_MAX_DEPTH == 8
    authors = _authors_of(wrap(8, "deepseek-flash"))
    assert authors == ["deepseek-flash"]
    assert admin_router._reviewer_family_ok(_seat(), "qwen38", authors=["qwen38", *authors])


@pytest.mark.parametrize("wrap", [_wrap_list, _wrap_map])
def test_a_leaf_wrapped_one_past_the_cap_names_only_the_sentinel_and_is_refused(wrap, monkeypatch):
    monkeypatch.setenv("HIVE_ALLOW_ANTHROPIC_REVIEW", "seat")
    authors = _authors_of(wrap(9, "deepseek-flash"))
    assert authors == [admin_router._AUTHOR_TOO_DEEP]
    assert not admin_router._reviewer_family_ok(_seat(), "qwen38", authors=["qwen38", *authors])


@pytest.mark.parametrize("wrap", [_wrap_list, _wrap_map])
def test_a_hidden_claude_id_below_the_cap_is_still_refused(wrap, monkeypatch):
    monkeypatch.setenv("HIVE_ALLOW_ANTHROPIC_REVIEW", "seat")
    authors = _authors_of(wrap(8, "claude-opus-5-5"))
    assert authors == ["claude-opus-5-5"]
    assert not admin_router._reviewer_family_ok(_seat(), "qwen38", authors=["qwen38", *authors])


@pytest.mark.parametrize("leaf", [None, 7, 1.5, True])
def test_scalar_non_string_leaves_past_the_cap_add_nothing(leaf):
    assert _authors_of(_wrap_list(9, leaf)) == []


@pytest.mark.parametrize("leaf", [[], {}, ""])
def test_a_container_or_string_past_the_cap_names_the_sentinel(leaf):
    got = _authors_of(_wrap_list(9, leaf))
    assert admin_router._AUTHOR_TOO_DEEP in got


def test_a_mapping_without_author_keys_at_the_cap_adds_nothing():
    assert _authors_of(_wrap_list(8, {"other": "x"})) == []


if __name__ == "__main__":
    unittest.main()
