"""verify: jobs hold no GPU pool slot (2026-11-11).

The worker runs a verify job as clone + suite on base and head + failure diff, with no model, so neither the
Python gate (job_wants_role) nor its SQL twin (api_pin_exclusion_sql) may count one against a pool, whatever it is
pinned to. Before this, an unpinned verify rode the qwen38 pool and verifies were pinned to the Glimmer reviewer
just to keep them off Arete.
"""

import sqlite3
import unittest

from hive.core import role_slots
from hive.cp import gpu_slots

ROLE = role_slots.RoleSlot(
    name="author.local-gpu", capabilities=frozenset({"author"}), cost_class="local", models=("qwen38",)
)


class VerifyNoPoolSlotTests(unittest.TestCase):
    def test_a_verify_job_never_wants_the_pool(self):
        for prefs in ([], ["qwen38"], ["coder"], ["cerberus-reviewer"]):
            self.assertFalse(gpu_slots.job_wants_role(prefs, ROLE, "verify:build:zeroclaw"), prefs)
        self.assertFalse(gpu_slots.claim_takes_slot("qwen38", [], ROLE, "verify:build:zeroclaw"))

    def test_other_kinds_keep_their_pool_rules(self):
        self.assertTrue(gpu_slots.job_wants_role([], ROLE, "build:zeroclaw"))
        self.assertTrue(gpu_slots.job_wants_role(["qwen38"], ROLE, "review:build:zeroclaw"))

    def test_the_sql_twin_drops_verify_rows(self):
        db = sqlite3.connect(":memory:")
        db.execute("CREATE TABLE jobs (id TEXT, kind TEXT, preferred_models TEXT, claimed_model TEXT, status TEXT)")
        rows = [
            ("b", "build:zeroclaw", "[]", "qwen38", "claimed"),
            ("v1", "verify:build:zeroclaw", "[]", "qwen38", "claimed"),
            ("v2", "verify:build:zeroclaw", '["qwen38"]', "qwen38", "claimed"),
            ("r", "review:build:zeroclaw", "[]", "qwen38", "claimed"),
        ]
        db.executemany("INSERT INTO jobs VALUES (?,?,?,?,?)", rows)
        sql = "SELECT id FROM jobs WHERE status = ? AND lower(claimed_model) = ?" + gpu_slots.api_pin_exclusion_sql(
            pool_models=["qwen38"]
        )
        ids = sorted(r[0] for r in db.execute(sql, ("claimed", "qwen38")))
        self.assertEqual(ids, ["b", "r"])


if __name__ == "__main__":
    unittest.main()
