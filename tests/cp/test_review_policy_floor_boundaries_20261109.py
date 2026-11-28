"""Boundary tests for hive/review_policy.py tier floors (FB1134).

Verifies the public API of hive.review_policy:
- Exactly AT each tier floor is eligible, and just below (floor - 0.001) is not (review and author).
- Critical tier requires two non-author families with at least one at the higher (top) floor.
- Unscored models are ineligible above their default (and ineligible for all tiers when policy is active).
- Route ordering sorts by cost class ascending, then higher strength first within each class.

All tests use small in-test strength snapshots via monkeypatching; never reads /etc/hive.
"""

from __future__ import annotations

import calendar

import pytest

from hive import review_policy as rp

# Small in-test snapshot fixture providing deterministic scores and cost classes
SNAPSHOT_DATA = {
    "models": {
        # Light boundaries (review: 0.43, author: 0.55)
        "m-light-rev-at": {"score": 0.43},
        "m-light-rev-below": {"score": 0.429},
        "m-light-auth-at": {"score": 0.55},
        "m-light-auth-below": {"score": 0.549},
        # Standard boundaries (review: 0.64, author: 0.64)
        "m-std-rev-at": {"score": 0.64},
        "m-std-rev-below": {"score": 0.639},
        "m-std-auth-at": {"score": 0.64},
        "m-std-auth-below": {"score": 0.639},
        # Heavy boundaries (review: 0.80, author: 0.75)
        "m-heavy-rev-at": {"score": 0.80},
        "m-heavy-rev-below": {"score": 0.799},
        "m-heavy-auth-at": {"score": 0.75},
        "m-heavy-auth-below": {"score": 0.749},
        # Critical boundaries (review: 0.80, author: 0.85, top: 0.85)
        "m-crit-rev-at": {"score": 0.80},
        "m-crit-rev-below": {"score": 0.799},
        "m-crit-auth-at": {"score": 0.85},
        "m-crit-auth-below": {"score": 0.849},
        "m-crit-top-at": {"score": 0.85},
        "m-crit-top-below": {"score": 0.849},
        # Critical second floor (0.74, operator 2026-11-12)
        "m-crit-second-at": {"score": 0.74},
        "m-crit-second-below": {"score": 0.739},
        # Critical family test models
        "fam1-top": {"score": 0.85},
        "fam1-top-below": {"score": 0.849},
        "fam1-rev-at": {"score": 0.80},
        "fam1-rev-below": {"score": 0.799},
        "fam2-top": {"score": 0.85},
        "fam2-rev-at": {"score": 0.80},
        "fam2-rev-below": {"score": 0.799},
        "fam2-second-at": {"score": 0.74},
        "fam2-second-below": {"score": 0.739},
        # Unscored / edge score models
        "m-unscored-null": {"score": None},
        "m-unscored-str": {"score": "not-a-number"},
        # Ordering test models across cost classes
        "ord-local-high": {"score": 0.75},
        "ord-local-low": {"score": 0.50},
        "ord-local-unscored": {"score": None},
        "ord-eih": {"score": 0.80},
        "ord-sub-high": {"score": 0.90},
        "ord-sub-low": {"score": 0.60},
        "ord-metered-high": {"score": 0.95},
        "ord-metered-low": {"score": 0.85},
        "ord-unknown-cost": {"score": 0.99},
    },
    "aliases": {
        "alias-light-at": "m-light-rev-at",
    },
    "cost": {
        "ord-local-high": {"class": 0},
        "ord-local-low": {"class": 0},
        "ord-local-unscored": {"class": 0},
        "ord-eih": {"class": 1},
        "ord-sub-high": {"class": 2},
        "ord-sub-low": {"class": 2},
        "ord-metered-high": {"class": 5},
        "ord-metered-low": {"class": 5},
    },
    "eih_good_hours_utc": [[5, 11], [14, 22]],
    "eih_off_hours_class": 6,
}


@pytest.fixture(autouse=True)
def in_memory_strength_snapshot(monkeypatch):
    """Isolate tests from /etc/hive and external filesystem by monkeypatching the snapshot loader."""
    snapshot = {
        "models": dict(SNAPSHOT_DATA["models"]),
        "aliases": {str(k).lower(): str(v) for k, v in SNAPSHOT_DATA["aliases"].items()},
        "data": dict(SNAPSHOT_DATA),
    }
    monkeypatch.setattr(rp, "_load", lambda path=None: snapshot)
    monkeypatch.setattr(rp, "_CACHE", {"key": None, "models": {}, "aliases": {}, "data": {}})


# ---------------------------------------------------------------------------
# 1. Tier floor boundary tests: exactly AT floor is eligible, just below is not
# ---------------------------------------------------------------------------


class TestTierFloorBoundaries:
    """Verifies that a model exactly AT each tier floor is eligible and one just below is not."""

    @pytest.mark.parametrize(
        ("tier", "model_at", "model_below", "expected_floor"),
        [
            (rp.LIGHT, "m-light-rev-at", "m-light-rev-below", 0.43),
            (rp.STANDARD, "m-std-rev-at", "m-std-rev-below", 0.64),
            (rp.HEAVY, "m-heavy-rev-at", "m-heavy-rev-below", 0.80),
        ],
    )
    def test_reviewer_floor_boundary_light_standard_heavy(
        self, tier: str, model_at: str, model_below: str, expected_floor: float
    ):
        assert rp.floors(tier)["review"] == expected_floor
        assert rp.strength(model_at) == expected_floor
        assert rp.strength(model_below) == pytest.approx(expected_floor - 0.001)

        # Exactly at review floor: eligible
        assert rp.reviewer_eligible(model_at, tier) is True
        # Just below review floor: ineligible
        assert rp.reviewer_eligible(model_below, tier) is False

    @pytest.mark.parametrize(
        ("tier", "model_at", "model_below", "expected_floor"),
        [
            (rp.LIGHT, "m-light-auth-at", "m-light-auth-below", 0.55),
            (rp.STANDARD, "m-std-auth-at", "m-std-auth-below", 0.64),
            (rp.HEAVY, "m-heavy-auth-at", "m-heavy-auth-below", 0.75),
        ],
    )
    def test_author_floor_boundary_light_standard_heavy(
        self, tier: str, model_at: str, model_below: str, expected_floor: float
    ):
        assert rp.floors(tier)["author"] == expected_floor
        assert rp.strength(model_at) == expected_floor
        assert rp.strength(model_below) == pytest.approx(expected_floor - 0.001)

        # Exactly at author floor: eligible
        assert rp.author_eligible(model_at, tier) is True
        # Just below author floor: ineligible
        assert rp.author_eligible(model_below, tier) is False

    def test_critical_tier_individual_floors(self):
        """Critical tier has review floor 0.80 and author floor 0.85."""
        assert rp.floors(rp.CRITICAL)["review"] == 0.80
        assert rp.floors(rp.CRITICAL)["author"] == 0.85

        # Reviewer: a two-review tier is asked down to its second floor 0.74 (operator 2026-11-12)
        assert rp.floors(rp.CRITICAL)["second"] == 0.74
        assert rp.reviewer_eligible("m-crit-rev-at", rp.CRITICAL) is True
        assert rp.reviewer_eligible("m-crit-rev-below", rp.CRITICAL) is True
        assert rp.reviewer_eligible("m-crit-second-at", rp.CRITICAL) is True
        assert rp.reviewer_eligible("m-crit-second-below", rp.CRITICAL) is False

        # Author floor 0.85
        assert rp.author_eligible("m-crit-auth-at", rp.CRITICAL) is True
        assert rp.author_eligible("m-crit-auth-below", rp.CRITICAL) is False


# ---------------------------------------------------------------------------
# 2. Critical tier approvals: two non-author families, one at higher floor
# ---------------------------------------------------------------------------


class TestCriticalTierFamilyApprovals:
    """Verifies that the critical tier needs two non-author families with one at the higher floor."""

    @staticmethod
    def _family_lookup(model: str) -> str:
        if model.startswith("fam1"):
            return "family_alpha"
        if model.startswith("fam2"):
            return "family_beta"
        return "family_other"

    def test_critical_needs_two_reviews(self):
        """A single approval, even at or above the top floor, cannot satisfy critical tier."""
        assert rp.floors(rp.CRITICAL)["reviews"] == 2
        assert rp.floors(rp.CRITICAL)["top"] == 0.85
        assert (
            rp.approvals_meet(
                ["fam1-top"],
                rp.CRITICAL,
                family_of=self._family_lookup,
            )
            is False
        )

    def test_critical_requires_distinct_families(self):
        """Two approvals from the SAME family do not meet the 2 distinct families requirement."""
        # Both models from family_alpha
        assert (
            rp.approvals_meet(
                ["fam1-top", "fam1-rev-at"],
                rp.CRITICAL,
                family_of=self._family_lookup,
            )
            is False
        )

    def test_critical_blocks_author_families(self):
        """Reviewers whose family matches an author family do not count."""
        assert (
            rp.approvals_meet(
                ["fam1-top", "fam2-rev-at"],
                rp.CRITICAL,
                family_of=self._family_lookup,
                author_families=["family_alpha"],
            )
            is False
        )

    def test_critical_top_floor_boundary(self):
        """Both families meet review floor (0.80), but at least one must meet top floor (0.85)."""
        # Both exactly at review floor 0.80 (below top floor 0.85) -> False
        assert (
            rp.approvals_meet(
                ["fam1-rev-at", "fam2-rev-at"],
                rp.CRITICAL,
                family_of=self._family_lookup,
            )
            is False
        )

        # One just below top floor (0.849) + one at review floor (0.80) -> False
        assert (
            rp.approvals_meet(
                ["fam1-top-below", "fam2-rev-at"],
                rp.CRITICAL,
                family_of=self._family_lookup,
            )
            is False
        )

        # One exactly AT top floor (0.85) + one exactly AT review floor (0.80) -> True
        assert (
            rp.approvals_meet(
                ["fam1-top", "fam2-rev-at"],
                rp.CRITICAL,
                family_of=self._family_lookup,
            )
            is True
        )

    def test_critical_second_reviewer_below_review_floor(self):
        """One reviewer meets top floor (0.85); the other counts down to the second floor (0.74, operator
        2026-11-12): 0.799 and exactly 0.74 count, 0.739 does not."""
        for second, expected in (("fam2-rev-below", True), ("fam2-second-at", True), ("fam2-second-below", False)):
            assert (
                rp.approvals_meet(
                    ["fam1-top", second],
                    rp.CRITICAL,
                    family_of=self._family_lookup,
                )
                is expected
            ), second

    def test_critical_both_at_or_above_top_floor(self):
        """Both reviewers at top floor (0.85) from distinct families -> True."""
        assert (
            rp.approvals_meet(
                ["fam1-top", "fam2-top"],
                rp.CRITICAL,
                family_of=self._family_lookup,
            )
            is True
        )


# ---------------------------------------------------------------------------
# 3. Unscored model eligibility
# ---------------------------------------------------------------------------


class TestUnscoredModelEligibility:
    """Verifies that an unscored model is ineligible above its default (and for all tiers when policy is active)."""

    @pytest.mark.parametrize("tier", [rp.LIGHT, rp.STANDARD, rp.HEAVY, rp.CRITICAL])
    def test_missing_model_ineligible(self, tier: str):
        missing = "completely-unknown-model-xyz"
        assert rp.strength(missing) is None
        assert rp.reviewer_eligible(missing, tier) is False
        assert rp.author_eligible(missing, tier) is False

    @pytest.mark.parametrize("tier", [rp.LIGHT, rp.STANDARD, rp.HEAVY, rp.CRITICAL])
    def test_null_score_model_ineligible(self, tier: str):
        assert rp.strength("m-unscored-null") is None
        assert rp.reviewer_eligible("m-unscored-null", tier) is False
        assert rp.author_eligible("m-unscored-null", tier) is False

    def test_non_numeric_score_ineligible(self):
        assert rp.strength("m-unscored-str") is None
        assert rp.reviewer_eligible("m-unscored-str", rp.LIGHT) is False
        assert rp.author_eligible("m-unscored-str", rp.LIGHT) is False

    def test_unscored_model_does_not_satisfy_approvals_meet(self):
        assert (
            rp.approvals_meet(
                ["m-unscored-null"],
                rp.LIGHT,
                family_of=lambda _: "fam",
            )
            is False
        )

    def test_policy_off_restores_eligibility_for_unscored_models(self):
        """When policy is disabled, unscored models are restored to eligible."""
        env_off = {rp.POLICY_ENV: "off"}
        assert rp.reviewer_eligible("completely-unknown-model-xyz", rp.CRITICAL, env=env_off) is True
        assert rp.author_eligible("completely-unknown-model-xyz", rp.CRITICAL, env=env_off) is True

    def test_unscored_model_never_borrows_score_without_alias(self):
        """A model never borrows another model's score unless an explicit alias exists."""
        # alias-light-at maps to m-light-rev-at
        assert rp.canonical("alias-light-at") == "m-light-rev-at"
        assert rp.strength("alias-light-at") == 0.43

        # Unaliased model sharing part of a name never borrows a score
        assert rp.strength("m-light-rev-at-derivative") is None
        assert rp.reviewer_eligible("m-light-rev-at-derivative", rp.LIGHT) is False


# ---------------------------------------------------------------------------
# 4. Ordering by (cost class, then higher strength first)
# ---------------------------------------------------------------------------


class TestCostClassAndStrengthOrdering:
    """Verifies that route ordering sorts by cost class, then higher strength first."""

    def test_cost_class_values(self):
        assert rp.cost_class("ord-local-high") == 0
        assert rp.cost_class("ord-sub-high") == 2
        assert rp.cost_class("ord-metered-high") == 5
        # Unknown cost class falls back to UNKNOWN_COST_CLASS (9)
        assert rp.cost_class("ord-unknown-cost") == rp.UNKNOWN_COST_CLASS

    def test_cost_class_precedence_over_strength(self):
        """Cheaper cost class sorts before higher cost class even if strength is lower."""
        # ord-local-low: class 0, strength 0.50
        # ord-metered-high: class 5, strength 0.95
        key_local = rp.order_key("ord-local-low")
        key_metered = rp.order_key("ord-metered-high")

        assert key_local < key_metered
        sorted_models = sorted(["ord-metered-high", "ord-local-low"], key=rp.order_key)
        assert sorted_models == ["ord-local-low", "ord-metered-high"]

    def test_higher_strength_first_within_same_cost_class(self):
        """Within the same cost class, the stronger model sorts first."""
        # ord-local-high (0.75) vs ord-local-low (0.50), both class 0
        sorted_local = sorted(["ord-local-low", "ord-local-high"], key=rp.order_key)
        assert sorted_local == ["ord-local-high", "ord-local-low"]

        # ord-sub-high (0.90) vs ord-sub-low (0.60), both class 2
        sorted_sub = sorted(["ord-sub-low", "ord-sub-high"], key=rp.order_key)
        assert sorted_sub == ["ord-sub-high", "ord-sub-low"]

    def test_unscored_model_sorts_last_within_class(self):
        """An unscored model in class 0 has score None (coerced to 0.0), sorting after scored models."""
        sorted_local = sorted(
            ["ord-local-low", "ord-local-unscored", "ord-local-high"],
            key=rp.order_key,
        )
        assert sorted_local == ["ord-local-high", "ord-local-low", "ord-local-unscored"]

    def test_unknown_cost_class_sorts_after_known_classes(self):
        """A model with unknown cost class sorts after all known classes regardless of high strength."""
        sorted_models = sorted(
            ["ord-unknown-cost", "ord-metered-low", "ord-local-high"],
            key=rp.order_key,
        )
        assert sorted_models == ["ord-local-high", "ord-metered-low", "ord-unknown-cost"]

    def test_eih_good_hours_vs_off_hours(self):
        """EIH (class 1) drops to eih_off_hours_class (6) outside good hours."""
        noon_utc = calendar.timegm((2026, 11, 9, 15, 0, 0))  # 15Z: in [14, 22]
        night_utc = calendar.timegm((2026, 11, 9, 23, 0, 0))  # 23Z: outside

        # During good hours: class 1 (before class 2 and 5)
        assert rp.cost_class("ord-eih", noon_utc) == 1
        sorted_noon = sorted(["ord-sub-high", "ord-eih"], key=lambda m: rp.order_key(m, noon_utc))
        assert sorted_noon == ["ord-eih", "ord-sub-high"]

        # During off hours: class 6 (after class 5 metered)
        assert rp.cost_class("ord-eih", night_utc) == 6
        sorted_night = sorted(["ord-metered-high", "ord-eih"], key=lambda m: rp.order_key(m, night_utc))
        assert sorted_night == ["ord-metered-high", "ord-eih"]

    def test_comprehensive_ladder_order(self):
        """Full ladder sort produces exact expected sequence:
        local (0) high -> local (0) low -> local (0) unscored ->
        sub (2) high -> sub (2) low -> metered (5) high -> metered (5) low -> unknown cost (9).
        """
        all_models = [
            "ord-metered-low",
            "ord-unknown-cost",
            "ord-local-unscored",
            "ord-sub-low",
            "ord-local-high",
            "ord-metered-high",
            "ord-sub-high",
            "ord-local-low",
        ]
        expected = [
            "ord-local-high",
            "ord-local-low",
            "ord-local-unscored",
            "ord-sub-high",
            "ord-sub-low",
            "ord-metered-high",
            "ord-metered-low",
            "ord-unknown-cost",
        ]
        assert sorted(all_models, key=rp.order_key) == expected
