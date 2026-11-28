"""Attribution for Codex (tool) and Claude Code (tool) jobs and agents.

Covers the claim/registration-time fix (2026-11-21):
* a Codex worker records provider family ``codex`` with the actual model,
  never ``local``;
* registered claude-code agents report family ``claude-code``;
* old rows (provider ``local``, runtime ``codex`` / ``claude-code``) are
  mapped at read time; history is never rewritten.
"""

from __future__ import annotations

import unittest
from pathlib import Path

import sys

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

from hive.bus.domain import provider_families


class MapJobReadTimeMapping(unittest.TestCase):
    def test_codex_runtime_maps_to_tool_family(self):
        # Old rows: provider 'local', runtime 'codex' -> codex tool.
        self.assertEqual(
            provider_families.map_job("local", "gpt-6-luna", "codex"),
            ("codex", "gpt-6-luna"),
        )
        # Registration-time value: provider is already 'codex'.
        self.assertEqual(
            provider_families.map_job("codex", "gpt-6.2-sol", "codex"),
            ("codex", "gpt-6.2-sol"),
        )

    def test_claude_code_runtime_maps_to_tool_family(self):
        self.assertEqual(
            provider_families.map_job("google", "claude-sonnet-4-6", "claude-code"),
            ("claude-code", "claude-sonnet-4-6"),
        )
        self.assertEqual(
            provider_families.map_job("local", "claude-opus-4-7", "claude-cli"),
            ("claude-code", "claude-opus-4-7"),
        )

    def test_api_families_keep_their_own_values(self):
        self.assertEqual(
            provider_families.map_job("openai", "gpt-5.5", None),
            ("openai", "gpt-5.5"),
        )
        self.assertEqual(
            provider_families.map_job("anthropic", "claude-haiku-4-5", None),
            ("anthropic", "claude-haiku-4-5"),
        )

    def test_none_values_yields_other_family(self):
        # Updated 2026-11-21 (round 3): map_job normalizes missing providers to
        # the 'other' catch-all family (never None) so callers can always
        # display/compare; only the model may be None.
        self.assertEqual(provider_families.map_job(None, None, None), ("other", None))


class JobFamilyReadTime(unittest.TestCase):
    def test_old_codex_row_is_codex_tool(self):
        row = {
            "claimed_provider": "local",
            "claimed_model": "gpt-6.1-terra",
            "claimed_runtime": "codex",
        }
        self.assertEqual(provider_families.job_family(row), "codex")

    def test_old_claude_code_row_is_claude_code_tool(self):
        row = {"claimed_provider": "google", "claimed_model": None, "claimed_runtime": "claude-code"}
        self.assertEqual(provider_families.job_family(row), "claude-code")

    def test_openai_row_stays_openai(self):
        row = {"claimed_provider": "openai", "claimed_model": "gpt-5.5", "claimed_runtime": None}
        self.assertEqual(provider_families.job_family(row), "openai")


class RegistrationProvider(unittest.TestCase):
    def test_codex_registration_is_codex(self):
        self.assertEqual(provider_families.registration_provider("codex", "codex", "local"), "codex")

    def test_claude_code_registration_is_claude_code(self):
        self.assertEqual(
            provider_families.registration_provider("claude-code", "claude-code", "google"),
            "claude-code",
        )

    def test_other_registrations_keep_provider(self):
        self.assertEqual(provider_families.registration_provider("zeroclaw", "zeroclaw", "local"), "local")
        self.assertEqual(provider_families.registration_provider("claude-code", "claude-code", "anthropic"), "claude-code")


class AgentFamilyFromRow(unittest.TestCase):
    def test_codex_agent_row(self):
        self.assertEqual(
            provider_families.agent_family_from_agent("codex", "codex", "local"), "codex"
        )

    def test_claude_code_agent_row_with_google_provider(self):
        # The mis-registration observed 2026-11-21.
        self.assertEqual(
            provider_families.agent_family_from_agent("claude-code", "claude-code", "google"),
            "claude-code",
        )

    def test_local_agent_row_stays_local(self):
        self.assertEqual(
            provider_families.agent_family_from_agent("zeroclaw", "zeroclaw", "local"), "local"
        )

    def test_openai_agent_row(self):
        self.assertEqual(
            provider_families.agent_family_from_agent("codex", "codex", "openai"), "codex"
        )


class MetadataHost(unittest.TestCase):
    def test_metadata_host_from_dict(self):
        agent = {"metadata": {"workstation": "build-host-1"}}
        self.assertEqual(provider_families.metadata_host(agent), "build-host-1")

    def test_metadata_host_missing(self):
        self.assertIsNone(provider_families.metadata_host({"metadata": {"cwd": "/x"}}))
        self.assertIsNone(provider_families.metadata_host({}))

    def test_metadata_host_from_json_string(self):
        self.assertEqual(
            provider_families.metadata_host({"metadata": '{"host": "studio"}'}),
            "studio",
        )
