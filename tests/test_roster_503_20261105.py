"""INBOX 31 (code half): an unreadable reviewer roster is a 503, not a 500.

Live 2026-11-05 17:35Z: `PermissionError` from the roster's fleet-config read
escaped the review endpoint as HTTP 500, so a live `submit_review` recorded a
failed action and the canary was switched back to dry_run. The bus cannot serve
a review without its roster, but that is a TEMPORARY refusal ("the roster is
unavailable"), never an unhandled error: the caller retries and the executor
cools down.
"""

from __future__ import annotations

import unittest
from unittest import mock

from fastapi import HTTPException

from hive import review_queue
from hive.bus.routers import admin as admin_router


class RosterUnavailableTests(unittest.TestCase):
    def test_an_unreadable_roster_is_503(self):
        def boom(*a, **k):
            raise PermissionError(13, "Permission denied", "/home/graeae-hive/.zoder/config.fleet.toml")

        with mock.patch.object(review_queue, "load_roster", boom):
            with self.assertRaises(HTTPException) as ctx:
                admin_router._roster_route("cerberus-reviewer")
        self.assertEqual(ctx.exception.status_code, 503)
        self.assertEqual(ctx.exception.detail, "roster_unavailable")

    def test_a_readable_roster_still_validates_the_route(self):
        entry = {"id": "route-x", "model_id": "model-x", "family": "openai"}
        with mock.patch.object(review_queue, "load_roster", lambda *a, **k: [entry]):
            got = admin_router._roster_route("route-x")
            self.assertEqual({k: got[k] for k in entry}, entry)
            self.assertEqual(got["launch"], "model-x")
            with self.assertRaises(HTTPException) as ctx:
                admin_router._roster_route("nope")
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertEqual(ctx.exception.detail, "unknown_reviewer_route")

    def test_the_launch_name_the_reviewer_loop_sends_is_accepted(self):
        """Live 2026-11-08: the loop submits the worker-served name (roles[0]); id-only matching refused it."""
        entry = {"id": "cerberus-gemma", "model_id": "gemma4-31b", "roles": ["cerberus-reviewer"], "family": "google"}
        with mock.patch.object(review_queue, "load_roster", lambda *a, **k: [entry]):
            by_launch = admin_router._roster_route("cerberus-reviewer")
            by_id = admin_router._roster_route("cerberus-gemma")
            with self.assertRaises(HTTPException):
                admin_router._roster_route("gemma4-31b")
        self.assertEqual(by_launch["launch"], "cerberus-reviewer")
        self.assertEqual(by_id["launch"], "cerberus-reviewer")
