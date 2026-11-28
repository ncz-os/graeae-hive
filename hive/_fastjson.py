"""Opt-in faster ``json.loads`` for the bus process.

Profiling PYTHIA's bus (py-spy --gil, 2026-11-08) showed ~30% of GIL time in
``json`` decode/encode of job ``result`` rows. ``install()`` rebinds
``json.loads`` to ``orjson.loads`` when orjson imports, falling back to the
stdlib on ANY orjson error so edge inputs (NaN, Infinity, odd surrogates)
behave exactly as before. A no-op when orjson is missing or
``HIVE_FASTJSON=0``.
"""

from __future__ import annotations

import json
import os

_INSTALLED = False


def install() -> bool:
    global _INSTALLED
    if _INSTALLED or os.environ.get("HIVE_FASTJSON", "1") == "0":
        return False
    try:
        import orjson
    except ImportError:
        return False
    stdlib_loads = json.loads

    def loads(s, *args, **kwargs):  # type: ignore[no-untyped-def]
        if args or kwargs or not isinstance(s, (str, bytes, bytearray)):
            return stdlib_loads(s, *args, **kwargs)
        try:
            return orjson.loads(s)
        except Exception:
            return stdlib_loads(s)

    json.loads = loads
    _INSTALLED = True
    return True
