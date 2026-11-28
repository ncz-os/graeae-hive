"""The merge QUORUM: who may bless a branch, and what may stop it (2026-11-01).

Operator 2026-11-01: the doctor must be self sufficient, so a merge verdict
cannot rest on ANY named non-author approve.  On PYTHIA 58 of 64
``cerberus-reviewer`` reviews approved -- a local ``gpt-oss-20b`` that
rubber-stamps -- while Muse and DeepSeek rejected branches it had approved.
A verdict from a model that approves almost everything is worth nothing on
its own.

So a branch is mergeable only when, together:

1. a STRONG non-author reviewer approved the exact tip (or a verdict-only
   descendant of it).  Strong is the configurable family list in
   ``[merge_quorum]`` (default: minimax, deepseek, meta (muse),
   openai-codex, nvidia-nemotron-ultra, glm, anthropic, xai).  The
   author's own family NEVER counts;
2. no other reviewer has an unresolved high or critical located finding on
   the same tip that nobody answered.  A later reviewer verdict recorded as
   ``disproved`` on a ``result.finding_dispositions`` entry -- with evidence
   -- is an answer, and only then is the finding resolved;
3. weak reviewers (``cerberus-reviewer``, ``tydeus-reviewer``, or any model
   outside the strong list) may add confidence, but never satisfy the
   quorum alone.

The family of a model is its OWN name: a model is ``minimax``, or it is not.
Matching substrings would let ``deepseek`` bless work authored by
``deepseek-flash`` under a different spelling, which is exactly the
self-review the rule forbids.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

# The families whose approval is strong by default.  ``meta`` names the Muse
# tier; ``openai-codex`` the GPT/Codex ladder; ``nvidia-nemotron-ultra`` the
# EIH Ultra backup reviewer; ``glm`` the open-weight GLM routes (EIH and
# Arcee); ``anthropic`` the Claude models; ``xai`` the Grok models
# (2026-11-02).  A repo may replace this list in the table.
STRONG_FAMILIES = (
    # TYDEUS qwen38 (operator 2026-11-09 "strength floors": SWE-bench 86, agentic 0.763); the doctor asks it only
    # for work whose tier it meets (graeae-hive hive/review_policy.py)
    "qwen",
    "minimax",
    "deepseek",
    "meta",
    "openai-codex",
    "nvidia-nemotron-ultra",
    "glm",
    "anthropic",
    "xai",
)

# The local, cheap reviewers.  They are never a quorum on their own; they are
# named here so the report can say WHY their approve did not count, and so a
# table that leaves them out of the weak set still cannot promote them.
WEAK_REVIEWERS = ("cerberus-reviewer", "tydeus-reviewer")

# Product-name spellings of a family, so a bus row that records the model
# rather than the family still finds its family: ``muse-spark-1.3`` is the
# Muse tier, ``nvidia/nemotron-3-ultra-550b-a55b`` the Ultra reviewer, and
# ``MiniMax-M3.1-Flash`` the MiniMax route (gitops/fleet/zoder-config).
# Only the spelling is mapped -- a family is never inferred from a substring,
# so adding a name here is a deliberate, reviewable act.
FAMILY_ALIASES = {
    "qwen": ("qwen38", "qwen3.8", "qwen3.8-27b", "tydeus-coder"),
    "meta": (
        "muse",
        "muse-contrib",
        "muse_contrib",
        "muse-spark-1.3",
        "muse-spark-1.3-contributor",
    ),
    # ``MiniMax-M3.1-Flash-Preview`` is the retired id of the Flash route;
    # rows written before the rename still carry it.
    "minimax": (
        "minimax-m3",
        "minimax-m3.1",
        "minimax-m3.1-flash",
        "minimax-m3.1-flash-preview",
    ),
    "nvidia-nemotron-ultra": (
        "nemotron-ultra",
        "nemotron-3-ultra",
        "nemotron-3-ultra-550b-a55b",
    ),
    # The GPT ladder only.  A bare ``gpt`` is NOT mapped: the local
    # ``gpt-oss-20b`` reviewer is not the Codex tier, and a loose prefix rule
    # would have made the rubber stamp a quorum.
    "openai-codex": ("codex", "gpt-5", "gpt-6", "gpt-7"),
    # The GLM routes the doctor reviews with (2026-11-02): EIH
    # ``z-ai/glm-5.3`` and Arcee ``zai-org/glm-5.3`` / ``zai-org/glm-5.3-flash``
    # (the vendor prefix is dropped first), and any later ``glm-*``.
    "glm": ("glm", "glm-5", "glm-5.3", "glm-5.3-flash"),
    # The Claude models: ``claude-sonnet-5-5``, ``claude-opus-5-5``,
    # ``claude:haiku``, ``anthropic/claude-*``.  A Claude-authored branch is
    # never approved by Claude (the author's family never counts).
    "anthropic": ("claude",),
    # The xAI models: ``grok-4.7``, ``grok-build-0.1``, ``xai/<model>``.
    "xai": ("grok", "xai"),
}

# A vendor prefix that IS the family: ``xai/<anything>`` is an xAI model
# whatever it is called.  Every other vendor prefix is dropped (a model is
# judged by its own name, never by its host).
VENDOR_FAMILIES = {"xai": "xai"}

# A finding at one of these severities blocks the merge until it is answered.
BLOCKING_SEVERITIES = ("high", "critical")

# A disposition in one of these words answers the finding it names.
ANSWERED_DISPOSITIONS = ("disproved",)

# A finding is located when it says WHERE it is: a file, a path, a line, or
# a symbol.  A bare prose remark names nothing a reviewer could verify.
_LOCATION_KEYS = ("file", "path", "filename", "line", "lines", "location", "symbol")
_LOCATION_FINDING_KEYS = ("file", "path", "filename", "lines", "line")
# Evidence has to be something: an empty string or a bare `{}` is a claim.
_EVIDENCE_KEYS = ("evidence", "proof", "reason")


def family_of(value: Any) -> str | None:
    """The family a model name belongs to -- its own name, lowercased.

    A family is never inferred from a substring: ``deepseek-flash`` is the
    family ``deepseek-flash`` and not ``deepseek``, so an author on the
    DeepSeek route cannot be "reviewed" by another DeepSeek spelling of
    itself.  The one exception is the explicit ``FAMILY_ALIASES`` table,
    where a product spelling (``muse-spark-1.3``) names a configured family
    (``meta``) on purpose.
    """
    if not isinstance(value, str):
        return None
    text = value.strip().lower()
    if not text or text in ("unknown", "none", "null", "n/a", "-"):
        return None
    # The vendor prefix is not a different family; the model name after it
    # is.  Removed from EVERY name (``nvidia/nemotron-ultra`` included), so
    # a model is always judged by its own name and never by its host.
    if "/" in text:
        vendor = text.split("/")[0]
        if vendor in VENDOR_FAMILIES:
            return VENDOR_FAMILIES[vendor]
        tail = text.split("/")[-1]
        if tail:
            text = tail
    # A product spelling names its configured family.  This is an exact
    # lookup, never a substring rule: only a name written in
    # ``FAMILY_ALIASES`` maps, so ``gpt-oss-20b`` stays its own family and
    # cannot borrow the Codex tier.
    return _FAMILY_LOOKUP.get(text, text)


# Flat ``spelling -> family`` index over ``FAMILY_ALIASES``, built once so a
# verdict costs a dict lookup rather than a scan of every family.
_FAMILY_LOOKUP: dict[str, str] = {
    alias: family for family, aliases in FAMILY_ALIASES.items() for alias in aliases
}


# The fleet's route ids for a configured family, read by ``canonical`` (the
# quorum's view) only.  ``deepseek-flash`` is the DeepSeek route's model id
# in gitops/fleet/zoder-config (``deepseek-v4-pro`` is billed and served as
# the same Flash weights): without this every DeepSeek approve was "weak",
# because ``deepseek-flash`` is not literally ``deepseek``.  ``family_of``
# still reports the spelling the row used, and ``same_family`` still treats
# ``deepseek`` and ``deepseek-flash`` as one family, so a DeepSeek author is
# never blessed by a DeepSeek reviewer.
ROUTE_ALIASES = {
    "deepseek": ("deepseek-flash", "deepseek-v4-pro", "deepseek-v4-flash", "deepseek-chat"),
}


def canonical(model: Any) -> str | None:
    """``family_of``, then the configured family a product name stands for."""
    family = family_of(model)
    if family is None:
        return None
    for name, spellings in ROUTE_ALIASES.items():
        if family in spellings:
            return name
    for name, spellings in FAMILY_ALIASES.items():
        if family == name or any(family == spelling for spelling in spellings):
            return name
        # ``<spelling>-x``, ``<spelling>.x`` and ``<spelling>:x`` are versions
        # or tiers of a listed spelling (``glm-5.3``, ``claude:opus``).
        if any(
            family.startswith(spelling + sep) for spelling in spellings for sep in ("-", ".", ":")
        ):
            return name
    return family


def same_family(left: Any, right: Any) -> bool:
    """Same model, or one is the other's family prefix (``m``/``m-v2``)."""
    one = canonical(left)
    other = canonical(right)
    if one is None or other is None:
        return False
    if one == other:
        return True
    return one.startswith(other + "-") or other.startswith(one + "-")


@dataclass
class QuorumPolicy:
    """The per-repo quorum rule, loaded from ``[merge_quorum]``."""

    strong_families: tuple[str, ...] = STRONG_FAMILIES
    weak_reviewers: tuple[str, ...] = WEAK_REVIEWERS

    def is_strong(self, model: Any) -> bool:
        family = canonical(model)
        if family is None:
            return False
        # A weak reviewer is weak even if a table also lists its family.
        if family in {canonical(name) for name in self.weak_reviewers}:
            return False
        return family in {canonical(name) for name in self.strong_families}

    def is_weak(self, model: Any) -> bool:
        family = canonical(model)
        if family is None:
            return False
        if family in {canonical(name) for name in self.weak_reviewers}:
            return True
        return not self.is_strong(model)

    def bans_family(self, author: Any, reviewer: Any) -> bool:
        """The author's family never counts, whatever list it is on."""
        return same_family(author, reviewer)

    def as_dict(self) -> dict:
        return {
            "strong_families": list(self.strong_families),
            "weak_reviewers": list(self.weak_reviewers),
        }


# ---------------------------------------------------------------------------
# Findings
# ---------------------------------------------------------------------------
def _text(value: Any) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return text or None


def _severity(finding: dict) -> str:
    return (_text(finding.get("severity")) or "").strip().lower()


def _located(finding: dict) -> bool:
    """A finding is located when it names a place a reviewer can look at."""
    for key in _LOCATION_KEYS:
        if _text(finding.get(key)):
            return True
    # A finding that carries a list of locations names places too.
    for value in finding.values():
        if (
            isinstance(value, list)
            and value
            and all(isinstance(v, str) and v.strip() for v in value)
        ):
            return True
    return False


def _key(finding: dict) -> str | None:
    """The finding's identity, so a disposition can name it back."""
    for key in ("finding_id", "id", "key"):
        text = _text(finding.get(key))
        if text:
            return re.sub(r"\s+", " ", text).strip().lower()
    return None


def _fingerprint(finding: dict) -> str | None:
    """A key-less finding is identified by where it is and what it says."""
    parts = []
    for key in _LOCATION_FINDING_KEYS:
        text = _text(finding.get(key))
        if text:
            parts.append(text.lower())
    title = _text(finding.get("title")) or _text(finding.get("issue"))
    if title:
        parts.append(re.sub(r"\s+", " ", title).strip().lower())
    return "|".join(parts) if parts else None


def _has_evidence(disposition: dict) -> bool:
    for key in _EVIDENCE_KEYS:
        value = disposition.get(key)
        if isinstance(value, str) and value.strip():
            return True
        if isinstance(value, (list, tuple)) and any(str(v).strip() for v in value):
            return True
        if isinstance(value, dict) and value:
            return True
    return False


def dispositions_of(row: dict, result: dict) -> list[dict]:
    """``result.finding_dispositions``, however the row spelled it.

    The schema names the field ``result.finding_dispositions``; a row that
    stores it on the row itself, or as ``{finding_id: disposition}`` instead
    of a list, is read too -- the key it is filed under becomes its
    ``finding_id`` when the entry names none.
    """
    for source in (result, row):
        value = source.get("finding_dispositions")
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
        if isinstance(value, dict):
            out = []
            for key, entry in value.items():
                if not isinstance(entry, dict):
                    continue
                named = dict(entry)
                named.setdefault("finding_id", key)
                out.append(named)
            return out
    return []


def _answered(finding: dict, row: dict, result: dict) -> bool:
    """Is this finding answered by a ``disproved`` disposition with evidence?"""
    keys = {key for key in (_key(finding), _fingerprint(finding)) if key}
    if not keys:
        return False
    for disposition in dispositions_of(row, result):
        if not _has_evidence(disposition):
            continue
        status = (
            _text(disposition.get("status")) or _text(disposition.get("disposition")) or ""
        ).lower()
        if status not in ANSWERED_DISPOSITIONS:
            continue
        named = {key for key in (_key(disposition), _fingerprint(disposition)) if key}
        if named & keys:
            return True
    return False


def raw_findings(result: dict, row: dict) -> list[dict]:
    for source in (result, row):
        value = source.get("findings")
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
    return []


@dataclass
class FindingRef:
    """One blocking finding on the tip, and who raised it."""

    reviewer: str | None
    model: str | None
    severity: str
    key: str
    file: str | None = None

    def as_dict(self) -> dict:
        out = {
            "reviewer": self.reviewer,
            "model": self.model,
            "severity": self.severity,
            "key": self.key,
        }
        if self.file:
            out["file"] = self.file
        return out


@dataclass
class Evidence:
    """What the bus said about one branch, from one place.

    The verdicts and findings kept together: a caller may read them from ONE
    row (``--explain`` reads the whole job list itself) or hand assembled
    tables to ``bus.find_mergeable``.  Both paths reach the same decision.
    """

    strong: list[dict] = field(default_factory=list)
    weak: list[dict] = field(default_factory=list)
    findings: list[FindingRef] = field(default_factory=list)
    rejected: list[dict] = field(default_factory=list)


@dataclass
class Decision:
    """Why a branch is or is not mergeable, naming the reviewers."""

    repo: str
    branch: str
    sha: str | None
    mergeable: bool
    reasons: list[str] = field(default_factory=list)
    strong_approvals: list[dict] = field(default_factory=list)
    weak_approvals: list[dict] = field(default_factory=list)
    blocking_findings: list[dict] = field(default_factory=list)
    rejected: list[dict] = field(default_factory=list)
    quorum: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        return {
            "repo": self.repo,
            "branch": self.branch,
            "sha": self.sha,
            "mergeable": self.mergeable,
            "reasons": list(self.reasons),
            "strong_approvals": list(self.strong_approvals),
            "weak_approvals": list(self.weak_approvals),
            "blocking_findings": list(self.blocking_findings),
            "rejected": list(self.rejected),
            "quorum": dict(self.quorum),
        }


def _approval_names(entry: dict) -> str:
    reviewer = entry.get("reviewer") or "an unnamed reviewer"
    model = entry.get("model")
    family = entry.get("family")
    if model and model != reviewer:
        return f"{reviewer} ({model}, family {family})"
    return f"{reviewer} (family {family})"


def decide(
    *,
    repo: str,
    branch: str,
    sha: str | None,
    author: str | None,
    evidence: Evidence,
    policy: QuorumPolicy,
) -> Decision:
    """The quorum decision for one branch, with the reasons spelled out."""
    reasons: list[str] = []
    strong = list(evidence.strong)
    weak = list(evidence.weak)

    if evidence.rejected:
        reasons.append(
            "a reviewer rejected this tip: "
            + ", ".join(_approval_names(entry) for entry in evidence.rejected)
        )

    unresolved: list[dict] = []
    for finding in evidence.findings:
        if finding.severity not in BLOCKING_SEVERITIES:
            continue
        unresolved.append(finding.as_dict())
    if unresolved:
        names = ", ".join(
            f"{entry.get('reviewer') or 'an unnamed reviewer'} "
            f"({entry.get('model') or 'no model'}) {entry['severity']} finding {entry['key']}"
            for entry in unresolved
        )
        reasons.append(f"unresolved high/critical located finding(s) on the tip: {names}")

    if not strong:
        if weak:
            reasons.append(
                "only weak reviewer(s) approved -- "
                + ", ".join(_approval_names(entry) for entry in weak)
                + " -- and a weak approve never satisfies the quorum alone"
            )
        elif not reasons:
            reasons.append("no strong non-author reviewer approved the tip")

    if author and any(
        policy.bans_family(author, entry.get("model") or entry.get("reviewer")) for entry in strong
    ):
        # ``strong`` never includes the author's family; this is a safety net
        # for a caller that hand-built the table.
        reasons.append(f"the author's own family ({author}) approved its own work")

    mergeable = not unresolved and bool(strong) and not evidence.rejected
    return Decision(
        repo=repo,
        branch=branch,
        sha=sha,
        mergeable=mergeable,
        reasons=reasons,
        strong_approvals=list(evidence.strong),
        weak_approvals=list(evidence.weak),
        blocking_findings=unresolved,
        rejected=list(evidence.rejected),
        quorum=policy.as_dict(),
    )
