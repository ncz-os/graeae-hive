"""THE review/author policy: complexity tier x model strength, local first (operator 2026-11-09).

Operator: "the least amount of reviews required but prioritizing local resources before needing to go into api";
"this should also depend on code complexity ... rating code complexity and reviewer and coder strength";
"model strength should be coming out of our SWE and ELO rankings" (the zoder model corpus); decision 19:12Z
"strength floors" (Astra's tiers).

A work row's tier is ``light | standard | heavy | critical`` (``hive/cp/complexity.py``: the submitter's tag and
the delivered diff, never downgraded). A model's strength is its ``agentic_score`` in the versioned snapshot
``hive/core/model-strength.json`` (built from the zoder corpus by ``scripts/build_model_strength.py``). A reviewer
is asked only when it meets the tier's floor, so the FIRST review is normally one that can close the row
(amended 2026-11-11: a route whose ``flags.first_pass`` names the tier may take its rows below the floor as
the cheap first pass -- its approve is advisory and the strong review it triggers closes the row -- but no
weak review is asked twice for the same head). Among the eligible reviewers the order is the local-first ladder
(``review_queue.REVIEW_ORDER``). A model with no score is never eligible above ``light``'s unknown default (it
never borrows another model's score).

``HIVE_REVIEW_POLICY=off`` restores the pre-policy behaviour (every merge-countable reviewer eligible).
"""

from __future__ import annotations

import json
import logging
import math
import os
import threading
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from hive.core import paid_review
from hive.cp import complexity

#: The strength snapshot is fleet data (served model ids + aliases), installed next to the fleet zoder config;
#: ``HIVE_MODEL_STRENGTH`` overrides the path. No file = the policy is OFF (legacy behaviour, nothing parks).
STRENGTH_ENV = "HIVE_MODEL_STRENGTH"
POLICY_ENV = "HIVE_REVIEW_POLICY"

LOGGER = logging.getLogger(__name__)


def strength_path(env: Mapping[str, str] | None = None) -> Path:
    raw = str((env if env is not None else os.environ).get(STRENGTH_ENV) or "").strip()
    return Path(raw) if raw else Path.home() / ".zoder" / "model-strength.json"


LIGHT, STANDARD, HEAVY, CRITICAL = complexity.LIGHT, complexity.STANDARD, complexity.HEAVY, complexity.CRITICAL

#: Minimum strength per tier (Astra 2026-11-09, operator-approved). ``reviews`` approvals from distinct
#: non-author families are needed; ``top`` is the floor at least one of them must meet; ``second`` (operator
#: 2026-11-12, "Deepseek or higher level muse") lowers the floor every OTHER counted approval must meet when the tier
#: needs more than one review (they count from the lower of ``review`` and ``second``, :func:`count_floor`): CRITICAL
#: work takes DeepSeek (deepseek-flash 0.864) or Gemini 4 Argon (0.861) at the
#: top floor and Muse (muse-spark-1.3-contributor 0.744) as the second family. On a one-review tier ``second`` has
#: no effect (the one approval must meet ``top``). Every value can be overridden per tier with
#: ``HIVE_REVIEW_FLOOR_<TIER>_<KEY>`` (:func:`floors`).
TIERS: dict[str, dict[str, float | int]] = {
    # light (docs/tests/config-only, or a bounded rework delta): the local high-volume reviewers serve it
    # (operator 2026-11-09: "allow a large quantity of light or bounded reviews to be serviced by gpt and gemma":
    # gpt-oss-20b 0.50, gemma-4-26B 0.431), one review, the review standard still applies
    LIGHT: {"author": 0.55, "review": 0.43, "reviews": 1, "top": 0.43, "second": 0.43},
    STANDARD: {"author": 0.64, "review": 0.64, "reviews": 1, "top": 0.64, "second": 0.64},
    HEAVY: {"author": 0.75, "review": 0.80, "reviews": 1, "top": 0.80, "second": 0.80},
    CRITICAL: {"author": 0.85, "review": 0.80, "reviews": 2, "top": 0.85, "second": 0.74},
}

#: The floor keys :func:`floors` reads from the environment (``HIVE_REVIEW_FLOOR_<TIER>_<KEY>``).
FLOOR_KEYS: tuple[str, ...] = ("author", "review", "reviews", "top", "second")
FLOOR_ENV_PREFIX = "HIVE_REVIEW_FLOOR_"
_WARNED: set[tuple[str, str]] = set()

_CACHE: dict[str, Any] = {"key": None, "models": {}, "aliases": {}, "data": {}}
_LOCK = threading.Lock()


def enabled(env: Mapping[str, str] | None = None) -> bool:
    raw = str((env if env is not None else os.environ).get(POLICY_ENV, "on")).strip().lower()
    if raw in ("0", "off", "false", "no"):
        return False
    return bool(_load(strength_path(env))["models"])


def _load(path: Path) -> dict[str, dict]:
    try:
        st = path.stat()
    except OSError:
        return {"models": {}, "aliases": {}, "data": {}}
    key = (str(path), st.st_mtime_ns, st.st_size)
    with _LOCK:
        if _CACHE["key"] != key:
            try:
                data = json.loads(path.read_text())
            except (OSError, ValueError):
                data = {}
            aliases = {str(k).lower(): str(v) for k, v in dict(data.get("aliases") or {}).items()}
            _CACHE.update(key=key, models=dict(data.get("models") or {}), aliases=aliases, data=dict(data))
        return {"models": _CACHE["models"], "aliases": _CACHE["aliases"], "data": _CACHE["data"]}


def _models() -> dict[str, dict]:
    return _load(strength_path())["models"]


def canonical(model: Any) -> str:
    """The snapshot id a fleet spelling names ('' when nothing is named)."""
    name = str(model or "").strip()
    if name.lower().startswith("model:"):
        name = name.split(":", 1)[1]
    low = name.lower()
    # an exact id first (2026-11-12): TokenLab's ``DeepSeek-V4.1-Flash`` (deepseek-flash's twin, 0.864) and the
    # Freebuff seat's ``deepseek-v4.1-flash`` (0.71) are two rows that differ only in case
    if name in _models():
        return name
    aliases = _load(strength_path())["aliases"]
    if low in aliases:
        return aliases[low]
    for known in _models():
        if known.lower() == low:
            return known
    return name


def strength(model: Any) -> float | None:
    """The model's agentic_score, or ``None`` when the snapshot has no exact score for it."""
    if os.environ.get("HIVE_ROUTE_SELECT", "off").lower() == "on":
        from hive.core.provider_manifest import load_manifest, selector_enabled
        manifest = load_manifest() if selector_enabled() else None
        if manifest is not None:
            _, entry = manifest.resolve(str(model))
            if entry and ("score" in entry or entry["source"] == "no_corpus_row"):
                return entry.get("score")
    row = _models().get(canonical(model))
    if row is None:
        contract = paid_review.BY_PIN.get(str(model))
        if contract and contract.provider != "deepseek-direct":
            from hive.core.provider_manifest import load_manifest

            try:
                manifest = load_manifest()
                _, scored = manifest.resolve(contract.model, contract.provider) if manifest else (None, None)
                return scored.get("score") if scored else None
            except (ValueError, OSError):
                return None
    if not isinstance(row, dict):
        return None
    try:
        return None if row.get("score") is None else float(row["score"])
    except (TypeError, ValueError):
        return None


def tier_of(row: Mapping[str, Any] | None) -> str:
    """The row's tier: the submitter's ``complexity`` and the delivered diff, never downgraded.

    The submitter's declared tier (the ``complexity_tier`` column, 2026-11-27)
    counts as a submitted tag here too, so the diff-based recomputation may
    RAISE the tier but never lower it below what the submitter declared.
    """
    row = row or {}
    result = row.get("result")
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except ValueError:
            result = {}
    result = result if isinstance(result, Mapping) else {}
    files = [
        str(f)
        for f in (result.get("files_changed") or row.get("files_changed") or [])
        if str(f or "").strip() and not str(f).startswith((".scratch/", ".hive/"))
    ]
    diff = {"files": files}
    for key in ("diff_lines", "lines_changed", "changed_lines"):
        if result.get(key) is not None:
            diff["diff_lines"] = result.get(key)
            break
    computed = complexity.classify_diff(diff) if files else None
    submitted = (
        row.get("complexity")
        or row.get("complexity_tier")
        or result.get("complexity")
        or result.get("complexity_tier")
    )
    return complexity.effective_tag(submitted, computed)


def floor_env_name(tier: str, key: str) -> str:
    """The env variable that overrides one tier floor, e.g. ``HIVE_REVIEW_FLOOR_CRITICAL_SECOND``."""
    return f"{FLOOR_ENV_PREFIX}{str(tier).strip().upper()}_{str(key).strip().upper()}"


def _floor_value(key: str, raw: Any) -> float | int | None:
    """A parsed override, or ``None`` when it is unreadable (``reviews``: an integer >= 1; others: 0..1)."""
    text = str(raw).strip()
    if key == "reviews":
        try:
            value = int(text)
        except ValueError:
            return None
        return value if value >= 1 else None
    try:
        value = float(text)
    except ValueError:
        return None
    return value if math.isfinite(value) and 0.0 <= value <= 1.0 else None


def floors(tier: str, env: Mapping[str, str] | None = None) -> dict[str, float | int]:
    """The tier's floors: :data:`TIERS`, each key overridable with ``HIVE_REVIEW_FLOOR_<TIER>_<KEY>``.

    An unknown tier is ``standard``. A blank override is unset; an unreadable one (not a number, outside 0..1, a
    ``reviews`` below 1) keeps the code default and is logged once.
    """
    name = str(tier or "").strip().lower()
    if name not in TIERS:
        name = STANDARD
    out = dict(TIERS[name])
    source = env if env is not None else os.environ
    for key in FLOOR_KEYS:
        var = floor_env_name(name, key)
        raw = source.get(var)
        if raw is None or not str(raw).strip():
            continue
        value = _floor_value(key, raw)
        if value is None:
            if (var, str(raw)) not in _WARNED:
                _WARNED.add((var, str(raw)))
                LOGGER.warning("%s=%r is not a valid %s floor; using %r", var, raw, key, out[key])
            continue
        out[key] = value
    return out


def count_floor(tier: str, env: Mapping[str, str] | None = None) -> float:
    """The lowest strength whose approve COUNTS toward the tier (operator 2026-11-12).

    A one-review tier: its ``review`` floor. A tier that needs more reviews: the lower of ``review`` and ``second``
    (the second family may sit below the review floor; :func:`approvals_meet` still needs one approval at ``top``).
    It is the floor to be asked (:func:`reviewer_eligible`) and the line below which an approve is advisory.
    """
    f = floors(tier, env)
    review = float(f["review"])
    if int(f["reviews"]) < 2:
        return review
    return min(review, float(f["second"]))


def reviewer_eligible(model: Any, tier: str, *, env: Mapping[str, str] | None = None) -> bool:
    """Whether ``model`` may review work of ``tier`` (meets the tier's counting floor). Policy off: always.

    On a tier that needs two reviews this is the ``second`` floor when it is lower (2026-11-12): Muse may be asked
    for CRITICAL work, and its approve is one of the two families; the merge gate still needs one at ``top``.
    """
    if not enabled(env):
        return True
    score = strength(model)
    return score is not None and score >= count_floor(tier, env)


def advisory(model: Any, tier: str, *, env: Mapping[str, str] | None = None) -> bool:
    """Whether a review by ``model`` is ADVISORY for work of ``tier`` (operator 2026-11-11).

    A review below the row's tier counting floor (:func:`count_floor`: ``review``, or the lower ``second`` on a
    tier that needs two reviews) is recorded as advisory: its request_changes is still a real verdict, but its
    approve never closes the row and never counts toward ``approvals_meet`` -- the row waits for a reviewer at
    or above the floor. Policy off: never. A model with no score is NOT advisory (it keeps today's completion
    behaviour; it is only never eligible to be asked).
    """
    if not enabled(env):
        return False
    score = strength(model)
    if score is None:
        return False
    return score < count_floor(tier, env)


def is_first_pass(flags: Any, tier: str) -> bool:
    """Whether ``flags.first_pass`` names ``tier``: a route that may take the tier's rows below the floor as
    the cheap first pass (its approve is advisory; the strong review it triggers closes the row)."""
    if not isinstance(flags, Mapping):
        return False
    names = flags.get("first_pass")
    if not isinstance(names, (list, tuple)):
        return False
    want = str(tier or "").strip().lower()
    return any(str(name or "").strip().lower() == want for name in names)


def author_eligible(model: Any, tier: str, *, env: Mapping[str, str] | None = None) -> bool:
    if not enabled(env):
        return True
    score = strength(model)
    return score is not None and score >= float(floors(tier, env)["author"])


def approvals_meet(
    models: Iterable[Any],
    tier: str,
    *,
    family_of,
    author_families: Iterable[str] = (),
    env: Mapping[str, str] | None = None,
) -> bool:
    """Whether these approving reviewers satisfy the tier: enough distinct non-author families at the tier's
    counting floor (:func:`count_floor`), at least one of them at the top floor.

    One review: that approval at ``top``. Two (CRITICAL): one family at ``top`` and another distinct non-author
    family at ``second`` or above (operator 2026-11-12: DeepSeek at the top, Muse as the second family)."""
    f = floors(tier, env)
    lowest = count_floor(tier, env)
    blocked = {fam for fam in author_families if fam}
    best: dict[str, float] = {}
    for model in models:
        family = family_of(model)
        score = strength(model)
        if not family or family in blocked or score is None:
            continue
        if score >= lowest:
            best[family] = max(best.get(family, 0.0), score)
    return len(best) >= int(f["reviews"]) and max(best.values(), default=0.0) >= float(f["top"])


def _counted(
    models: Iterable[Any],
    tier: str,
    *,
    family_of,
    author_families: Iterable[str] = (),
    env: Mapping[str, str] | None = None,
) -> dict[str, float]:
    """``{family: best score}`` of the approvals that COUNT toward the tier (non-author, at the counting floor)."""
    lowest = count_floor(tier, env)
    blocked = {fam for fam in author_families if fam}
    best: dict[str, float] = {}
    for model in models:
        family = family_of(model)
        score = strength(model)
        if not family or family in blocked or score is None or score < lowest:
            continue
        best[family] = max(best.get(family, 0.0), score)
    return best


def counted_families(
    models: Iterable[Any],
    tier: str,
    *,
    family_of,
    author_families: Iterable[str] = (),
    env: Mapping[str, str] | None = None,
) -> set[str]:
    """The families whose approvals count toward the tier (2026-11-12): an advisory approve names no family here, so
    a weak approve of one family (a 0.71 Freebuff DeepSeek) never hides that family's strong route."""
    return set(_counted(models, tier, family_of=family_of, author_families=author_families, env=env))


def next_review_floor(
    models: Iterable[Any],
    tier: str,
    *,
    family_of,
    author_families: Iterable[str] = (),
    env: Mapping[str, str] | None = None,
) -> float | None:
    """The strength the NEXT reviewer of a row must have for its approve to complete the tier (2026-11-12).

    ``models`` are the approving reviewers at the delivered head. ``None`` when the policy is off, nothing approved
    yet (the first ask keeps the cheap-first order) or the approvals already meet the tier. Otherwise the ``top``
    floor while no counted approval reaches it (a held heavy/critical row waits for exactly that: asking another
    sub-top reviewer cannot close it), else the counting floor (:func:`count_floor`) for the missing family.
    """
    if not enabled(env):
        return None
    named = [m for m in models if str(m or "").strip()]
    if not named or approvals_meet(named, tier, family_of=family_of, author_families=author_families, env=env):
        return None
    top = float(floors(tier, env)["top"])
    best = _counted(named, tier, family_of=family_of, author_families=author_families, env=env)
    return count_floor(tier, env) if max(best.values(), default=0.0) >= top else top


# ---------------------------------------------------------------------------
# Cost x strength order (operator 2026-11-09: "base the escalation on cost and model strength").
# ---------------------------------------------------------------------------

#: A model with no cost class in the snapshot sorts after every known class.
UNKNOWN_COST_CLASS = 9


def cost_class(model: Any, now: float | None = None) -> int:
    """The model's cost class from the snapshot (0 local, 1 free-hosted, 2-3 subscriptions, 4 Freebuff, 5 metered).

    The free-hosted (EIH) class only holds inside its measured good hours (``eih_good_hours_utc``); outside them it
    drops to ``eih_off_hours_class`` (after the metered APIs): EIH is free but erratic outside those windows.
    """
    import time as _time

    data = _load(strength_path())["data"]
    row = (data.get("cost") or {}).get(canonical(model)) or {}
    try:
        klass = int(row.get("class"))
    except (TypeError, ValueError):
        return UNKNOWN_COST_CLASS
    if klass == 1:
        hour = _time.gmtime(_time.time() if now is None else now).tm_hour
        windows = data.get("eih_good_hours_utc") or []
        if not any(
            int(a) <= hour < int(b) for a, b in windows if isinstance(a, int | float) and isinstance(b, int | float)
        ):
            try:
                return int(data.get("eih_off_hours_class") or UNKNOWN_COST_CLASS)
            except (TypeError, ValueError):
                return UNKNOWN_COST_CLASS
    return klass


#: Route-id prefixes that are SUBSCRIPTION (plan) routes whatever their model's snapshot row says: the Alibaba
#: plan serves qwen4-max, qwen3.8-max and glm-5.3, none of which has a snapshot cost row (they sorted as unknown,
#: after every metered API) and glm-5.3 also has a metered twin (arcee); Muse Code (`muse exec`, subscription CLI)
#: joins the plans 2026-11-25. Class 2 = MiniMax's class. The hosted Muse ids (muse-spark/muse-wonder/muse-ember)
#: are NOT a prefix here and keep their metered/unknown class.
PLAN_ROUTE_PREFIXES = ("alibaba-plan", "muse-code", "musecode")
PLAN_ROUTE_COST_CLASS = 2


REVIEW_BILLING_RANK = {"local": 0, "subscription": 1, "free": 1, "metered": 2}


def _review_providers() -> dict:
    from hive.core.provider_manifest import load_manifest

    try:
        manifest = load_manifest()
    except (OSError, ValueError):
        return {}
    return manifest.providers if manifest else {}


def review_provider_billing() -> dict[str, str]:
    """Snapshot billing by physical provider once per pick. Missing policy grants no spend."""
    return {key: row["billing"] for key, row in _review_providers().items()}


def review_endpoint_billing(base_url: str) -> str | None:
    """The inline doctor dials a URL. Require one declared billing mode at that exact endpoint."""
    url = str(base_url or "").strip().rstrip("/")
    if not url:
        return None
    modes = {p["billing"] for p in _review_providers().values() if p["endpoint"].rstrip("/") == url}
    return modes.pop() if len(modes) == 1 else None


def automatic_review_budget_reason(billing: str | None) -> str:
    """Hive records completed spend; automatic metered reviews need an account-wide reservation."""
    if not paid_review.admission_enabled() or billing in ("free", "subscription", "local"):
        return ""
    return "weekly_spend_reservation_required" if billing == "metered" else "billing_unknown"


BOUNDED_REVIEW_CAP = "budgeted-review-deepseek"
UNMETERED_REVIEW_CAP = "unmetered-review"
AUTO_REVIEW_BRIEF = "READ-ONLY review."
MANUAL_REVIEW_BRIEF = "READ-ONLY review. Operator-pinned route."


def require_unmetered_review() -> bool:
    return os.environ.get("HIVE_REQUIRE_UNMETERED_REVIEW") == "1"


def review_brief_mode(brief: str, *, automatic: bool) -> str:
    for prefix in (MANUAL_REVIEW_BRIEF, AUTO_REVIEW_BRIEF):
        if brief.startswith(prefix):
            return (AUTO_REVIEW_BRIEF if automatic else MANUAL_REVIEW_BRIEF) + brief[len(prefix):]
    return brief


def legacy_automatic_review(job) -> bool:
    return (bool(job.get("parent_job_id")) and str(job.get("kind") or "").startswith("review:")
            and str(job.get("description") or "").startswith(AUTO_REVIEW_BRIEF)
            and not str(job.get("description") or "").startswith(MANUAL_REVIEW_BRIEF))



def bounded_review_route(route: Mapping[str, Any]) -> bool:
    return paid_review.roster_contract(route) is not None


def automatic_cp_review_reason(route: Mapping[str, Any], billing: Mapping[str, str], *, bounded_worker=False) -> str:
    """Honor operator stops and the physical provider's spend policy at selection and dispatch."""
    from hive.core.model_registry import off_until_active

    if (route.get("flags") or {}).get("operator_only"):
        return "operator_only_route"
    provider = route.get("provider_id")
    if off_until_active(route.get("id"), route.get("model_id"), provider, route.get("launch")):
        return "operator_stop"
    if paid_review.admission_enabled() and bounded_worker and billing.get(provider) == "metered" and bounded_review_route(route):
        return ""
    if (route.get("flags") or {}).get("bounded_credit"):
        return "bounded_credit_unavailable"
    return automatic_review_budget_reason(billing.get(provider))


def route_cost_class(route_id: Any, model: Any, now: float | None = None) -> int:
    """The cost class of a ROUTE: a plan route is a subscription, otherwise the model's snapshot class."""
    rid = str(route_id or "").strip().lower()
    if any(rid.startswith(prefix) for prefix in PLAN_ROUTE_PREFIXES):
        return PLAN_ROUTE_COST_CLASS
    return cost_class(model, now)


def route_order_key(route_id: Any, model: Any, now: float | None = None) -> tuple:
    """``order_key`` for a route: plan routes take the subscription class, then the strongest model first."""
    score = strength(model)
    return (route_cost_class(route_id, model, now), -(score if score is not None else 0.0))


def order_key(model: Any, now: float | None = None) -> tuple:
    """Sort key for an eligible route: cheapest cost class first, then the strongest model within the class."""
    score = strength(model)
    return (cost_class(model, now), -(score if score is not None else 0.0))
