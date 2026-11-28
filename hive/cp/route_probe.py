"""Reviewer route health: one REAL completion per route, not a ``/v1/models`` listing (W2 drain, 2026-11-15).

``/v1/models`` answered 200 for a route whose service unit had failed, and listed a model name for which every
completion came back under another name (zoder refuses that reply as a provenance
mismatch). Neither shows in a listing. The probe sends a tiny chat completion, and checks the three things a
review needs: the endpoint answers inside the timeout, the answer carries text, and the model name in the answer is
the one that was asked for (or a name the route's config declares as its alias).

The module is pure over an injected ``post`` callable, so tests run it against fake routes. It writes nothing: its
:func:`outcomes` are :class:`hive.cp.routes.ReviewOutcome` rows the route circuit breaker already understands, and
the CLI prints a JSON report (exit 3 when any route fails) for the standing SLO board. The routes it probes come
from the zoder provider table (:func:`targets_from_zoder_config`: ``base_url``, ``serves``, ``model_aliases``): it
invents none, and probes only providers the config marks ``paid = false``.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import tomllib
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from typing import Any

from hive.cp import routes as cp_routes

OK = "ok"
HTTP_ERROR = "http_error"
TIMEOUT = "timeout"
TRANSPORT = "transport"
BAD_JSON = "bad_json"
EMPTY = "empty"
ALIAS_MISMATCH = cp_routes.SIGNAL_ALIAS_MISMATCH

DEFAULT_TIMEOUT_S = 30.0
PROMPT = "Reply with the single word: ok"
MAX_TOKENS = 64

#: ``post(url, body, headers, timeout) -> (http status, parsed json body)``; raises TimeoutError / OSError
Post = Callable[[str, Mapping[str, Any], Mapping[str, str], float], tuple[int, Any]]


@dataclass(frozen=True)
class ProbeTarget:
    """One route to probe: the exact name zoder asks for and the names the endpoint may answer with."""

    route: str
    base_url: str
    model: str
    aliases: tuple[str, ...] = ()
    api_key: str = field(default="", repr=False)


@dataclass(frozen=True)
class ProbeResult:
    route: str
    ok: bool
    reason: str
    latency_s: float
    requested: str
    served: str
    at: float
    detail: str = ""


def _names(target: ProbeTarget) -> set[str]:
    return {name.strip().lower() for name in (target.model, *target.aliases) if str(name or "").strip()}


def probe_route(
    target: ProbeTarget, post: Post, *, now: float | None = None, timeout_s: float = DEFAULT_TIMEOUT_S
) -> ProbeResult:
    """One chat completion against ``target``; never raises."""
    stamp = time.time() if now is None else float(now)
    started = time.monotonic()
    body = {"model": target.model, "messages": [{"role": "user", "content": PROMPT}], "max_tokens": MAX_TOKENS}
    headers = {"content-type": "application/json"}
    if target.api_key:
        headers["authorization"] = f"Bearer {target.api_key}"

    def result(ok: bool, reason: str, served: str = "", detail: str = "") -> ProbeResult:
        return ProbeResult(
            target.route, ok, reason, round(time.monotonic() - started, 3), target.model, served, stamp, detail[:200]
        )

    try:
        status, payload = post(target.base_url.rstrip("/") + "/chat/completions", body, headers, timeout_s)
    except TimeoutError:
        return result(False, TIMEOUT, detail=f"no answer in {timeout_s:g}s")
    except OSError as exc:
        return result(False, TRANSPORT, detail=f"{type(exc).__name__}: {exc}")
    if not isinstance(payload, Mapping):
        return result(False, BAD_JSON, detail=f"http {status}")
    if status != 200:
        error = payload.get("error")
        return result(False, HTTP_ERROR, detail=f"http {status} {json.dumps(error, default=str) if error else ''}")
    served = str(payload.get("model") or "")
    choices = payload.get("choices")
    message = (
        choices[0].get("message") if isinstance(choices, list) and choices and isinstance(choices[0], Mapping) else {}
    )
    message = message if isinstance(message, Mapping) else {}
    text = str(message.get("content") or message.get("reasoning") or message.get("reasoning_content") or "").strip()
    if served and served.strip().lower() not in _names(target):
        return result(False, ALIAS_MISMATCH, served, f"requested {target.model}, response model {served}")
    if not text:
        return result(False, EMPTY, served, "no text in the first choice")
    return result(True, OK, served)


def probe_all(
    targets: Iterable[ProbeTarget], post: Post, *, now: float | None = None, timeout_s: float = DEFAULT_TIMEOUT_S
) -> list[ProbeResult]:
    return [probe_route(target, post, now=now, timeout_s=timeout_s) for target in targets]


def outcomes(results: Iterable[ProbeResult]) -> list[cp_routes.ReviewOutcome]:
    """Probe results as breaker outcomes: a failed real completion takes the route out for one circuit window,
    an alias mismatch for the longer one (it fails the same way until the alias is configured)."""
    out = []
    for item in results:
        if item.ok:
            out.append(cp_routes.ReviewOutcome(item.route, item.at, ok=True))
            continue
        window = cp_routes.ALIAS_MISMATCH_OPEN_SEC if item.reason == ALIAS_MISMATCH else cp_routes.CIRCUIT_OPEN_SEC
        out.append(cp_routes.ReviewOutcome(item.route, item.at, ok=False, signal=item.reason, open_sec=window))
    return out


def targets_from_zoder_config(text: str, *, routes: Iterable[str] | None = None) -> list[ProbeTarget]:
    """Probe targets from a zoder config's ``[[providers]]`` (free providers only; ``serves`` names the models).

    ``model_aliases`` is a list of name groups; every group containing a served model makes the others its aliases.
    ``routes`` limits the probe to those served model names.
    """
    doc = tomllib.loads(text)
    wanted = {str(r).strip().lower() for r in routes} if routes is not None else None
    out: list[ProbeTarget] = []
    for provider in doc.get("providers") or []:
        if not isinstance(provider, Mapping) or provider.get("paid") is not False or not provider.get("base_url"):
            continue
        groups = [list(map(str, g)) for g in provider.get("model_aliases") or [] if isinstance(g, list)]
        auth = provider.get("auth") if isinstance(provider.get("auth"), Mapping) else {}
        key = str(auth.get("token") or "")
        for model in provider.get("serves") or []:
            model = str(model)
            if wanted is not None and model.lower() not in wanted:
                continue
            aliases = tuple(sorted({n for g in groups if model in g for n in g if n != model}))
            out.append(
                ProbeTarget(model, str(provider["base_url"]), model, aliases, "" if key == "local-none" else key)
            )
    return out


def http_post(url: str, body: Mapping[str, Any], headers: Mapping[str, str], timeout: float) -> tuple[int, Any]:
    request = urllib.request.Request(url, data=json.dumps(body).encode(), headers=dict(headers), method="POST")  # noqa: S310
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - operator-supplied route URL
            status, raw = response.status, response.read()
    except urllib.error.HTTPError as exc:
        status, raw = exc.code, exc.read()
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            raise TimeoutError(str(exc.reason)) from exc
        raise OSError(str(exc.reason)) from exc
    try:
        return status, json.loads(raw or b"{}")
    except ValueError:  # only an unreadable BODY is "no json"; a bad url above is the caller's, with its own cause
        return status, None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Probe reviewer routes with one real completion each (read-only).")
    parser.add_argument("--zoder-config", required=True, help="a zoder config.toml: its free [[providers]] are probed")
    parser.add_argument("--route", action="append", help="probe only this served model name (repeatable)")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_S)
    args = parser.parse_args(argv)
    with open(args.zoder_config, encoding="utf-8") as handle:
        targets = targets_from_zoder_config(handle.read(), routes=args.route)
    results = probe_all(targets, http_post, timeout_s=args.timeout)
    json.dump({"at": time.time(), "results": [asdict(r) for r in results]}, sys.stdout, indent=1, sort_keys=True)
    sys.stdout.write("\n")
    return 3 if any(not r.ok for r in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
