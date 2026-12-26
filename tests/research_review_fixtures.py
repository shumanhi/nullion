"""Construct a prior review for tests that start after initial publication."""
from nullion.research_item_review import _FieldReview, _ItemizedFieldStatus


def prior_review(eligible):
    return _FieldReview({}, (), None, _ItemizedFieldStatus(
        eligible=eligible, missing_eligibility=(), missing_fields=()))
