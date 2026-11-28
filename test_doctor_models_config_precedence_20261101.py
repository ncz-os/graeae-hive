"""Pinning test for the config-precedence wording in docs/DOCTOR_MODELS.md.

Review finding (DeepSeek, INFO, round 3): the precedence list read as if the
three config locations were consulted in turn and merged, and it did not say
that an explicit ``HIVE_ZODER_FLEET_CONFIG`` is never overridden -- nor that the
installed copy only wins when the file exists. The prose is what an operator
reads before moving or installing a fleet config, so it is pinned against the
behaviour of :func:`hive.core.fleet_zoder.default_config_path`.
"""

from __future__ import annotations

from pathlib import Path

import hive.core.fleet_zoder as fz

ROOT = Path(__file__).resolve().parent
DOC = ROOT / "docs" / "DOCTOR_MODELS.md"

CONFIG = """
[[providers]]
id = "p1"
paid = false

[[roles]]
id = "r1"
provider = "p1"
model_id = "m1"
family = "minimax"

[[reviewer_routes]]
id = "route1"
provider = "p1"
roles = ["r1"]
mode = "free"
"""


def test_regression_the_doc_says_the_loader_reads_one_file_and_does_not_merge():
    text = DOC.read_text()
    section = text.split("## Where the config comes from", 1)[1].split("\n## ", 1)[0]
    flat = " ".join(section.split())
    assert "does not merge" in flat, "the precedence list must say the candidates are not merged"
    assert "does not merge the candidates" in flat
    # The old wording that read as a fallback chain after every step.
    assert "resolves, in order:" not in flat
    # And the two behaviours a reader would otherwise guess wrong.
    assert "never falls through" in flat, "an explicit path must be documented as final"
    assert "only if the file exists" in flat, "the installed copy wins only when it exists"


def test_regression_the_doc_precedence_matches_the_loader(tmp_path, monkeypatch):
    """Behaviour the rewording describes, checked so the prose cannot drift."""
    from_explicit = tmp_path / "explicit.toml"
    from_explicit.write_text(CONFIG)
    installed = tmp_path / "home" / ".zoder" / "config.fleet.toml"
    installed.parent.mkdir(parents=True)
    installed.write_text(CONFIG)
    repo_copy = tmp_path / "repo.toml"
    repo_copy.write_text(CONFIG)
    monkeypatch.setattr(fz, "REPO_COPY", repo_copy)
    home = tmp_path / "home"

    # 1. An explicit path wins outright, even when it does not exist: no fall
    #    through to the installed copy, which DOES exist here.
    ghost = tmp_path / "ghost.toml"
    assert fz.default_config_path(env={fz.FLEET_CONFIG_ENV: str(ghost)}, home=home) == str(ghost)

    # 2. Without one, the installed copy wins over the repo copy.
    assert fz.default_config_path(env={}, home=home) == str(installed)

    # 3. The installed copy is used only if it exists; otherwise the repo copy.
    missing_home = tmp_path / "empty-home"
    missing_home.mkdir()
    assert fz.default_config_path(env={}, home=missing_home) == str(repo_copy)

    # 4. Neither: "" -- no config and no guess.
    monkeypatch.setattr(fz, "REPO_COPY", tmp_path / "no-repo-copy.toml")
    assert fz.default_config_path(env={}, home=missing_home) == ""


def test_regression_the_doc_keeps_the_tilde_note_next_to_the_precedence():
    """The tilde explanation must stay with the precedence list it explains."""
    section = DOC.read_text().split("## Where the config comes from", 1)[1].split("\n## ", 1)[0]
    assert "tilde" in section.lower()
