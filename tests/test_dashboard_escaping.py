"""Checks the dashboard's HTML text escaping helper."""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_dashboard_escapes_markup_delimiters_and_quotes():
    source = (ROOT / "static" / "dashboard.js").read_text(encoding="utf-8")
    match = re.search(r"function esc\(v\)\{[^\n]+\}", source)
    assert match is not None
    value = "<tag a=\"b\" c='d'>&"
    script = f"{match.group(0)};process.stdout.write(JSON.stringify(esc({json.dumps(value)})));"
    result = subprocess.run(["node", "-e", script], check=True, capture_output=True, text=True)
    assert json.loads(result.stdout) == "&lt;tag a=&quot;b&quot; c=&#39;d&#39;&gt;&amp;"
