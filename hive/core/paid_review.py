"""Exact worker contracts for claimed, single-call reviews on direct provider APIs."""

import os
import re
from typing import NamedTuple


def admission_enabled() -> bool:
    return os.environ.get("HIVE_PAID_REVIEW_ADMISSION") == "1"


class DirectReview(NamedTuple):
    route: str
    provider: str
    model: str
    family: str
    base_url: str
    capability: str


ROUTES = (
    DirectReview(
        "deepseek-flash",
        "deepseek-direct",
        "deepseek-flash",
        "deepseek",
        "https://api.deepseek.com/v1",
        "budgeted-review-deepseek",
    ),
    DirectReview(
        "anthropic-credit-sonnet",
        "anthropic-credit",
        "claude-sonnet-5-5",
        "anthropic",
        "https://api.anthropic.com/v1",
        "budgeted-review-anthropic",
    ),
    DirectReview(
        "openai-credit-o3", "openai-api-credit", "o3", "openai", "https://api.openai.com/v1", "budgeted-review-openai"
    ),
)
BY_CLAIM = {(r.provider, r.model): r for r in ROUTES}
BY_PIN = {pin: r for r in ROUTES for pin in (r.route, r.model)}
CAPABILITIES = frozenset(r.capability for r in ROUTES)
HARD_CAPS = frozenset("hard:" + c for c in CAPABILITIES)


def roster_contract(route):
    contract = BY_PIN.get(route.get("id"))
    if not contract or route.get("id") != contract.route:
        return None
    provider = route.get("provider_id")
    if provider == "deepseek" and contract.provider == "deepseek-direct":
        provider = "deepseek-direct"
    roles = [str(name).strip() for name in route.get("roles") or () if str(name or "").strip()]
    if (
        provider,
        route.get("model_id"),
        route.get("launch", roles[0] if roles else contract.model),
        route.get("family"),
        route.get("location"),
        route.get("base_url"),
    ) != (contract.provider, contract.model, contract.model, contract.family, "provider", contract.base_url):
        return None
    return contract


CREDIT_PROVIDERS = frozenset(r.provider for r in ROUTES if r.provider != "deepseek-direct")
CREDIT_CAPS = frozenset("hard:" + r.capability for r in ROUTES if r.provider in CREDIT_PROVIDERS)


# Allow a top-up or refreshed balance to re-open a previously parked route.
BUDGET_RECHECK_SECONDS = 300


def recent_parks(result, now):
    history = result.get("budget_review_parks")
    if not admission_enabled() or not isinstance(history, dict):
        return {}
    return {
        route.model: stamp
        for route in ROUTES
        if isinstance(stamp := history.get(route.model), (int, float)) and 0 <= now - stamp < BUDGET_RECHECK_SECONDS
    }


def credit_child(child):
    return child.get("claimed_provider") in CREDIT_PROVIDERS or bool(
        CREDIT_CAPS.intersection(child.get("required_capabilities") or [])
    )


def verified_credit(child):
    """Return the exact credit contract and head authenticated by the bus on completion."""
    contract = BY_CLAIM.get((child.get("claimed_provider"), child.get("claimed_model")))
    result = child.get("result")
    check = result.get("review_envelope_check") if isinstance(result, dict) else None
    head = check.get("envelope_head") if isinstance(check, dict) else None
    if (
        not contract
        or contract.provider not in CREDIT_PROVIDERS
        or child.get("status") != "done"
        or HARD_CAPS.intersection(child.get("required_capabilities") or ()) != {"hard:" + contract.capability}
        or not isinstance(check, dict)
        or check.get("mode") != "enforce"
        or check.get("signed") is not True
        or check.get("valid") is not True
        or check.get("model") != contract.model
        or not isinstance(head, str)
        or re.fullmatch(r"[0-9a-f]{40}", head) is None
        or head != check.get("expected_head")
    ):
        return None
    return contract, head


def independent(family, authors):
    from hive import review_queue

    families = [review_queue.family_of(a) for a in authors if a]
    return bool(families) and all(
        f and f != family and not f.startswith(review_queue.UNKNOWN_FAMILY_PREFIX) for f in families
    )


def eligible_parent(contract, parent):
    """Verify credit-specific scope from the actual parent, never the child prompt."""
    from hive import review_policy, review_queue

    if contract.provider == "deepseek-direct":
        return True
    if not parent:
        return False
    result = parent.get("result")
    result = result if isinstance(result, dict) else {}
    if not independent(contract.family, review_queue.author_models(parent.get("claimed_model"), result)):
        return False
    if contract.provider != "openai-api-credit":
        return True
    kind = str(parent.get("kind") or "").lower()
    if not kind or any(
        word in {"test", "tests", "unittest", "verify", "pytest"} for word in kind.replace("-", ":").split(":")
    ):
        return False
    files = result.get("files_changed")
    files = files if isinstance(files, list) else []
    from hive.workers.doctor_adopt import is_test_file

    if files and all(is_test_file(path) for path in files):
        return False
    return (
        review_policy.tier_of(parent) in {"heavy", "critical"}
        or review_queue.review_lane(repo=parent.get("repo"), paths=files, kind=kind) == review_queue.LANE_HARD
    )
