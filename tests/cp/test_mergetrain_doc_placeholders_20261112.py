"""A documented placeholder credential is advisory when the exact-value gate is clean (2026-11-12).

Live 2026-11-12: 4 approved mnemos branches (freebuff/FB1124, hv/bl-mn-31, freebuff/FB1129, hv/bl-mn-06)
sat at ``secret_gate_not_clean`` for hours. The fleet exact-value gate was clean on every one (full-history
fetch, base = master tip); the hits were the pattern scanner's ``basic_auth_uri`` on DOCUMENTATION examples
(``docs/INSTALL.md``: ``postgres://user:pass@...``; ``docs/MIGRATING-ORACLE-TO-POSTGRES.md``:
``postgresql://postgres:<password>@...`` and ``mnemos_user:...@``). A placeholder is not a secret.

* in a documentation file (markdown / rst / txt, or under ``docs/``) a credential URI or ``pw=`` whose value
  is a placeholder (``<...>``, ``...``, ``${VAR}``, ``$VAR``, ``{...}``, ``***``, ``xxx``, ``pass``,
  ``password``, ``changeme`` ...) is advisory -- only while the exact-value gate is configured and clean;
* a literal value in a doc still blocks, a placeholder in CODE still blocks, and without the gate the pattern
  scanner blocks everything, as before.
"""

from __future__ import annotations

import pytest

from hive.cp import live_mergetrain

OLD, HEAD = "a" * 40, "b" * 40


class _Gate:
    def __init__(self, hit_on=()):
        self.hit_on = tuple(hit_on)

    def scan_text(self, text, report):
        return any(value in text for value in self.hit_on)


def _patch(path, *lines):
    body = "\n".join(lines)
    return f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -0,0 +1 @@\n{body}\n"


@pytest.fixture
def port(monkeypatch):
    def make(patch, gate):
        p = live_mergetrain.SshMergePort(host="test.invalid")
        monkeypatch.setattr(p, "_git", lambda *args: patch)
        monkeypatch.setattr(live_mergetrain, "exact_value_gate", lambda env=None: gate)
        return p.secrets_clean("mnemos", OLD, HEAD)

    return make


@pytest.mark.parametrize(
    "line",
    [
        "+    MNEMOS_DATABASE_URL=postgres://user:pass@db.example:5432/mnemos",  # docs/INSTALL.md (live)
        "+psql postgresql://postgres:<password>@localhost:5432/postgres",  # the migration doc (live)
        "+export DSN=postgresql://mnemos_user:...@localhost/mnemos",  # the migration doc (live)
        "+DSN=postgresql://mnemos:${MNEMOS_DB_PASSWORD}@db/mnemos",
        "+oracle://MNEMOS:password@host:1521/FREEPDB1",
    ],
)
def test_a_documented_placeholder_passes_with_a_clean_gate(port, line):
    assert port(_patch("docs/INSTALL.md", line), _Gate()) is True


def test_a_placeholder_in_a_top_level_markdown_file_passes_too(port):
    assert port(_patch("README.md", "+    postgres://user:pass@localhost/db"), _Gate()) is True


def test_a_literal_password_in_a_doc_still_blocks(port):
    assert port(_patch("docs/INSTALL.md", "+postgres://admin:Tr0ub4dor3x@db.example/mnemos"), _Gate()) is False


def test_a_placeholder_in_code_still_blocks(port):
    assert port(_patch("mnemos/db/dsn.py", '+DSN = "postgres://user:pass@db/mnemos"'), _Gate()) is False


def test_without_the_gate_a_documented_placeholder_still_blocks(port):
    assert port(_patch("docs/INSTALL.md", "+postgres://user:pass@localhost/db"), None) is False


def test_a_doc_with_one_placeholder_and_one_real_value_blocks(port):
    patch = _patch(
        "docs/OPS.md",
        "+postgres://user:pass@localhost/db",
        "+postgres://svc:Zq9vLm2pX7@db.internal/prod",
    )
    assert port(patch, _Gate()) is False


def test_a_known_secret_value_in_a_doc_blocks_even_beside_placeholders(port):
    patch = _patch("docs/INSTALL.md", "+postgres://user:pass@localhost/db", "+token: realvalue")
    assert port(patch, _Gate(hit_on=("realvalue",))) is False


def test_the_doc_path_and_placeholder_rules():
    assert live_mergetrain._is_doc_path("docs/INSTALL.md")
    assert live_mergetrain._is_doc_path("docs/guide/setup.txt")
    assert live_mergetrain._is_doc_path("README.md")
    assert live_mergetrain._is_doc_path("CONTRIBUTING.rst")
    assert not live_mergetrain._is_doc_path("mnemos/db.py")
    assert not live_mergetrain._is_doc_path(".env.example")
    assert not live_mergetrain._is_doc_path("docker-compose.yml")
    for value in ("<password>", "...", "${PW}", "$PW", "{pw}", "***", "xxxx", "pass", "PASSWORD", "changeme"):
        assert live_mergetrain._is_placeholder_secret(value), value
    for value in ("Tr0ub4dor3x", "hunter2", "p@ss", "", "s3cr3t-value"):
        assert not live_mergetrain._is_placeholder_secret(value), value
