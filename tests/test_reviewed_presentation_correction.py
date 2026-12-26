from dataclasses import replace


from nullion.agent_turn.state import _CompletionReviewDecision
from nullion.agent_turn.reports import _publishable_review_correction
from nullion.chat_text import REPORT_MESSAGE_FORMAT, render_report_message
from tests.report_presentation_fixture import report_fixture


def correction_payload():
    message, _, _ = report_fixture()
    return {'disposition': 'complete', 'reply_target': 'corrected_findings',
        'source_presentation_valid': True, 'all_material_requirements_enumerated': True,
        'unresolved_requirements': [], 'retry_tool_names': [],
        'material_requirements': [{'requirement_id': 'r', 'satisfied': True,
            'draft_covered': True, 'evidence_invocation_ids': ['source']}],
        'supported_findings': [{'text': {'format': REPORT_MESSAGE_FORMAT, 'message': message},
            'presentation': 'paragraph', 'requirement_ids': ['r'], 'evidence_invocation_ids': ['source']}]}


def corrected_report():
    message, _, _ = report_fixture()
    return _CompletionReviewDecision('complete', reply_target='corrected_findings',
        source_presentation_valid=True, corrected_reply=render_report_message(message))


def test_corrected_report_uses_existing_compact_contract_and_needs_runtime_grounding():
    review = corrected_report()
    assert '$720' in review.corrected_reply and '$760' in review.corrected_reply
    assert 'Historical detail' not in review.corrected_reply
    assert _publishable_review_correction(review) is None
    grounded = replace(review, execution_satisfied=True)
    assert _publishable_review_correction(grounded) == review.corrected_reply
    for changed in [replace(grounded, disposition='blocked'), replace(grounded, execution_satisfied=False),
            replace(grounded, runtime_failure_code='action_denied'), replace(grounded, review_error='bad_evidence')]:
        assert _publishable_review_correction(changed) is None
