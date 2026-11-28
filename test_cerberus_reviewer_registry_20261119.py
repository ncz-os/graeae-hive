"""CERBERUS reviewer registry identity (2026-11-19): the GPU-pool glimmer
engine serves ``cerberus-reviewer`` (Muse-Glimmer-30B, family meta) -- not Gemma.

The engine's model id AND its family are both read from the SAME registry
entry (``local/cerberus-reviewer``); the string ``gemma4-31b`` no longer
appears in the registry or in the generated cerberus zoder fragment.
"""

from __future__ import annotations

import unittest
from pathlib import Path

from hive.core.model_registry import load_registry
from hive.review_queue import family_of

REPO = Path(__file__).resolve().parent
REGISTRY = REPO / "hive" / "core" / "model-registry.toml"
GENERATED_ZODER = REPO / "hive" / "core" / "generated" / "cerberus" / "zoder.toml"


class CerberusReviewerRegistryIdentityTest(unittest.TestCase):
    def test_glimmer_engine_model_and_family_come_from_one_registry_entry(self):
        reg = load_registry(REGISTRY)
        entry = reg.by_key("local/cerberus-reviewer")
        self.assertIsNotNone(entry, "registry has no local/cerberus-reviewer entry")
        # The model id served on the CERBERUS :8080 engine.
        self.assertEqual(entry.model, "cerberus-reviewer")
        # The family of that SAME entry's model: meta (Muse-Glimmer), not Gemma.
        self.assertEqual(family_of(entry.model), "meta")
        # Placement survived the rename: same endpoint, same reviewer route.
        self.assertEqual(entry.endpoint, "http://cerberus:8080/v1")
        self.assertIn("zoder.reviewer", entry.routes)
        # The host slot points at the renamed key.
        self.assertEqual(reg.hosts["cerberus"]["zoder_reviewer"], "local/cerberus-reviewer")

    def test_no_gemma4_31b_in_registry_or_generated_cerberus_zoder(self):
        self.assertNotIn("gemma4-31b", REGISTRY.read_text())
        text = GENERATED_ZODER.read_text()
        self.assertNotIn("gemma4-31b", text)
        self.assertIn('model = "cerberus-reviewer"', text)


if __name__ == "__main__":
    unittest.main()
