"""Elastic capacity: review and fixer slots follow the backlog (operator 2026-11-03).

"We need elastic scaling for coding and reviewing." The doctor's review runner and its
fixer valve used fixed limits (3 reviews in flight, 4 open fixes), so a deep backlog was
served at the quiet-hour rate. Each limit keeps its configured value as the BASE (the
floor, what a quiet board gets) and rises by one slot for every ``per`` open triage rows,
up to a hard ceiling. The backlog is set once per sweep; when it falls the limits fall
with it. Daily spend caps, the per-route breakers and every other gate are unchanged, so
elasticity only adds parallelism, never bypasses a safety.

``HIVE_DOCTOR_ELASTIC=0`` pins every limit to its base.
"""

from __future__ import annotations

import os


def _flag(name: str, default: str = "1") -> bool:
    return os.environ.get(name, default).strip().lower() not in ("0", "false", "no", "off", "")


def _int(name: str, default: int, minimum: int = 1) -> int:
    try:
        return max(minimum, int(os.environ.get(name, "").strip() or default))
    except ValueError:
        return max(minimum, default)


ENABLED = _flag("HIVE_DOCTOR_ELASTIC")
#: Open triage rows that add one slot, and the ceiling each limit may reach.
REVIEW_PER = _int("HIVE_DOCTOR_ELASTIC_REVIEW_PER", 3)
REVIEW_CEIL = _int("HIVE_DOCTOR_ELASTIC_REVIEW_CEIL", 10)
ROUTE_PER = _int("HIVE_DOCTOR_ELASTIC_ROUTE_PER", 8)
ROUTE_CEIL = _int("HIVE_DOCTOR_ELASTIC_ROUTE_CEIL", 4)
FIX_PER = _int("HIVE_DOCTOR_ELASTIC_FIX_PER", 3)
FIX_CEIL = _int("HIVE_DOCTOR_ELASTIC_FIX_CEIL", 12)
SUBMIT_PER = _int("HIVE_DOCTOR_ELASTIC_SUBMIT_PER", 2)
SUBMIT_CEIL = _int("HIVE_DOCTOR_ELASTIC_SUBMIT_CEIL", 10)

_BACKLOG = 0

#: Per-model in-flight caps (``HIVE_DOCTOR_MODEL_CAPS="qwen38=8,deepseek-flash=14"``). The local qwen38 (one
#: vLLM server on TYDEUS) took 21 of 28 running jobs on 2026-11-03 while every other model sat idle:
#: past its cap a model is skipped when the doctor picks a fixer, so the work spills to the next rung.
_DEFAULT_CAPS = "qwen38=8,deepseek-flash=12,MiniMax-M3.1-Flash=1,MiniMax-M3=1,mimo-v2.6-flash=6,muse-spark-1.3-contributor=4,nvidia/nemotron-3-ultra-550b-a55b=3,zai-org/glm-5.3=2"
#: A model with no cap is assumed to take this many jobs (so it still shows a load fraction).
UNCAPPED = 10
#: Added to the load fraction so the FREE local model fills first and the paid routes take the spill.
_COST = {"qwen38": 0.0}
_COST_PAID = 0.12


def _caps() -> dict[str, int]:
    out: dict[str, int] = {}
    for part in os.environ.get("HIVE_DOCTOR_MODEL_CAPS", _DEFAULT_CAPS).split(","):
        name, _, value = part.partition("=")
        if name.strip() and value.strip().isdigit():
            out[name.strip()] = int(value)
    return out


MODEL_CAPS = _caps()
_MODEL_LOAD: dict[str, int] = {}


def set_model_load(counts: dict[str, int]) -> None:
    """Record the running jobs per model (called once per sweep from the bus board)."""
    global _MODEL_LOAD  # noqa: PLW0603
    _MODEL_LOAD = {str(k): int(v) for k, v in counts.items() if k}


def model_load(model: str) -> int:
    return int(_MODEL_LOAD.get(model, 0))


#: Local model servers the doctor asks directly (vLLM Prometheus ``/metrics``), so a model is judged by its REAL
#: backlog and not only by how many jobs the board says run on it. ``HIVE_DOCTOR_MODEL_METRICS="qwen38=http://host:port/metrics"``.
_DEFAULT_METRICS = ""  # no address in code: set HIVE_DOCTOR_MODEL_METRICS in the doctor env
BACKEND_RUNNING_CAP = _int("HIVE_DOCTOR_BACKEND_RUNNING_CAP", 12)
BACKEND_KV_CAP = float(os.environ.get("HIVE_DOCTOR_BACKEND_KV_CAP", "0.9") or 0.9)


def _metrics_urls() -> dict[str, str]:
    out = {}
    for part in os.environ.get("HIVE_DOCTOR_MODEL_METRICS", _DEFAULT_METRICS).split(","):
        name, _, url = part.partition("=")
        if name.strip() and url.strip().startswith("http"):
            out[name.strip()] = url.strip()
    return out


METRICS_URLS = _metrics_urls()
_BACKEND: dict[str, dict] = {}


def parse_vllm_metrics(text: str) -> dict:
    """``{running, waiting, kv}`` from a vLLM ``/metrics`` body (missing values are left out)."""
    out = {}
    for key, name in (
        ("running", "num_requests_running"),
        ("waiting", "num_requests_waiting"),
        ("kv", "kv_cache_usage_perc"),
        ("kv", "gpu_cache_usage_perc"),
    ):
        for line in text.splitlines():
            if line.startswith(f"vllm:{name}{{") or line.startswith(f"vllm:{name} "):
                try:
                    out.setdefault(key, float(line.rsplit(" ", 1)[1]))
                except ValueError:
                    pass
                break
    return out


def set_backend(model: str, reading: dict | None) -> None:
    if reading:
        _BACKEND[model] = reading
    else:
        _BACKEND.pop(model, None)


def refresh_backends(fetch) -> None:
    """Read every configured model server once (``fetch(url) -> text``); an unreachable one carries no signal."""
    for model, url in METRICS_URLS.items():
        try:
            set_backend(model, parse_vllm_metrics(fetch(url)))
        except Exception:  # noqa: BLE001 -- a probe failure never blocks routing
            set_backend(model, None)


def backend_saturated(model: str) -> bool:
    reading = _BACKEND.get(model)
    if not reading:
        return False
    return (
        reading.get("waiting", 0) > 0
        or reading.get("running", 0) >= BACKEND_RUNNING_CAP
        or reading.get("kv", 0) >= BACKEND_KV_CAP
    )


def load_score(model: str) -> float:
    """In-flight jobs over the model's cap, plus a small cost penalty for paid routes (lower = pick first)."""
    cap = MODEL_CAPS.get(model, UNCAPPED)
    load = model_load(model) if ENABLED else 0  # disabled: the ladder order alone decides
    return load / max(1, cap) + _COST.get(model, _COST_PAID)


def saturated(model: str) -> bool:
    """Whether ``model`` already runs its cap of jobs (never for a model without a cap, or when disabled)."""
    if not ENABLED:
        return False
    cap = MODEL_CAPS.get(model)
    return bool((cap is not None and model_load(model) >= cap) or backend_saturated(model))


def set_backlog(rows: int) -> None:
    """Record the number of open triage rows (called once per sweep)."""
    global _BACKLOG  # noqa: PLW0603 -- one process-wide reading, like the other sweep globals
    _BACKLOG = max(0, int(rows))


def backlog() -> int:
    return _BACKLOG


def scaled(base: int, per: int, ceiling: int) -> int:
    """``base`` plus one slot per ``per`` backlog rows, never above ``ceiling`` and never below ``base``."""
    base = int(base)
    if not ENABLED or ceiling <= base or per <= 0:
        return base
    return max(base, min(int(ceiling), base + _BACKLOG // int(per)))
