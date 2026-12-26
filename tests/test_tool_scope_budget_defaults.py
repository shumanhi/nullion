"""Scope ceilings leave room for reasoning without classifying plain chat."""
from unittest.mock import patch

from hypothesis import given, strategies as st

from nullion import turn_context_policy as policy


def test_scope_defaults_and_invalid_overrides_leave_room_for_reasoning():
    for overrides in ({}, {"NULLION_TOOL_SCOPE_CLASSIFIER_MAX_TOKENS": "invalid",
                           "NULLION_TOOL_SCOPE_CLASSIFIER_TIMEOUT_SECONDS": "invalid"}):
        with patch.dict("os.environ", overrides, clear=True):
            assert policy._tool_scope_classifier_max_tokens() == 1536
            assert policy._tool_scope_classifier_timeout_seconds() == 30


@given(tokens=st.integers(min_value=-10000, max_value=10000),
       timeout=st.floats(min_value=-100, max_value=300, allow_nan=False, allow_infinity=False))
def test_explicit_scope_limits_keep_their_existing_bounds(tokens, timeout):
    with patch.dict("os.environ", {"NULLION_TOOL_SCOPE_CLASSIFIER_MAX_TOKENS": str(tokens),
                                  "NULLION_TOOL_SCOPE_CLASSIFIER_TIMEOUT_SECONDS": str(timeout)}):
        assert policy._tool_scope_classifier_max_tokens() == max(32, tokens)
        assert policy._tool_scope_classifier_timeout_seconds() == max(0.5, timeout)


@given(prompt=st.text(min_size=1, max_size=200))
def test_ungated_plain_turn_does_not_use_larger_scope_budget(prompt):
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_navigate", "Navigate", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 2), lambda _: None)

    calls = []

    class NoClassifier:
        def create(self, **kwargs):
            calls.append(kwargs)
            return {}

    decision = policy.build_turn_tool_scope_decision(model_client=NoClassifier(),
        user_message=prompt, evidence=policy.TurnToolEvidence(), registry=registry)
    assert not calls
    assert not decision.valid
