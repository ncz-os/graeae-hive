"""Gemini work launched through claude-code seat agents is Google work, never Claude."""

from pathlib import Path

from hive.bus.domain import provider_families
from hive.bus.routers import providers

JS = (Path(__file__).resolve().parent.parent / "static" / "dashboard.js").read_text()


def test_google_is_a_canonical_family():
    assert "google" in provider_families.FAMILIES


def test_gemini_model_on_claude_code_runtime_is_google_not_claude():
    assert provider_families.map_job("google", "gemini-3.8-flash", "claude-code") == ("google", "gemini-3.8-flash")
    assert provider_families.map_job("claude-code", "Gemini-4-Neon", "claude-code")[0] == "google"


def test_claude_model_and_unknown_model_still_read_as_the_claude_tool():
    assert provider_families.map_job("anthropic", "claude-sonnet-5-5", "claude-code")[0] == "claude-code"
    assert provider_families.map_job("google", None, "claude-code")[0] == "claude-code"  # no model: tool family


def test_codex_runtime_unchanged():
    assert provider_families.map_job("local", "gpt-6-luna", "codex")[0] == "codex"


def test_google_provider_without_tool_runtime_is_google():
    assert provider_families.map_job("google", "gemini-4-neon", None)[0] == "google"
    assert provider_families.map_job("gemini", None, None)[0] == "google"


def test_agent_family_uses_the_model():
    seat = {"kind": "claude-code", "runtime": "claude-code", "provider": "google", "model": "gemini-3.8-flash"}
    claude = {"kind": "claude-code", "runtime": "claude-code", "provider": "anthropic", "model": "claude-sonnet-5-5"}
    assert provider_families.agent_family(seat) == "google"
    assert provider_families.agent_family(claude) == "claude-code"
    assert provider_families.agent_family_from_agent("claude-code", "claude-code", "google", "gemini-3.8-flash") == "google"
    assert provider_families.agent_family_from_agent("claude-code", "claude-code", "google") == "claude-code"
    assert provider_families.agent_family_from_agent("codex", "codex", "local", "gpt-6-luna") == "codex"


def test_sql_expression_matches_the_python_mapping_order():
    expr = providers.family_expression()
    gemini = expr.index("LIKE 'gemini%'")
    assert gemini < expr.index("LIKE 'codex%'") < expr.index("LIKE 'claude-code%'")
    assert "= 'google' THEN 'claude-code'" not in expr


def test_dashboard_script_mirrors_the_model_rule_and_shows_gemini_and_tool_agents():
    assert "m.indexOf('gemini')===0)return 'google'" in JS
    assert "prov-card-google" in JS
    assert "/v1/agents?status=online&view=tools" in JS
    assert "k==='codex'||k==='claude-code'" in JS
