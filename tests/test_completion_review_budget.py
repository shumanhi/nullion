import pytest
from nullion.agent_turn.reports import _completion_review_request_timeout

@pytest.mark.parametrize('tokens,expected',[(1100,20),(3200,45),(8192,60)])
def test_review_budget_scales_only_for_actual_structured_response(monkeypatch,tokens,expected):
    monkeypatch.delenv('NULLION_COMPLETION_REVIEW_TIMEOUT_SECONDS',raising=False)
    assert _completion_review_request_timeout(tokens)==expected

@pytest.mark.parametrize('configured,expected',[('3',3),('45',45),('90',60)])
def test_explicit_review_deadline_remains_authoritative(monkeypatch,configured,expected):
    monkeypatch.setenv('NULLION_COMPLETION_REVIEW_TIMEOUT_SECONDS',configured)
    assert _completion_review_request_timeout(8192)==expected
