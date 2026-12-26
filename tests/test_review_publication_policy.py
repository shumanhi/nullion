from nullion.agent_turn.state import _CompletionReviewDecision
from nullion.workflow_reasoning import mark_review_unavailable, review_warning_reply


def test_warning_is_rendered_once_from_metadata_without_exposing_provider_error():
    metadata = {}
    mark_review_unavailable(metadata, _CompletionReviewDecision('retry', review_error='private-provider-payload', review_timed_out=True))
    reply = review_warning_reply('Selected value: 7.', metadata)
    assert reply == 'Selected value: 7.'
    assert metadata['outcome_review_role'] == 'helper'
    assert 'private-provider-payload' not in reply
    assert review_warning_reply(reply, metadata) == reply
    assert 'outcome_review_warning_offset' not in metadata
    changed = review_warning_reply('Revised finding: 9.', metadata)
    assert changed == 'Revised finding: 9.'
    assert review_warning_reply(changed, metadata) == changed
