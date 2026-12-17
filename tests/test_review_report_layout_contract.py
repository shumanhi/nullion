
import pytest

from nullion.agent_turn.reports import _completion_review_request_context
from nullion.chat_text import render_report_message
from nullion.preferences import Preferences
from tests.test_reviewed_presentation_correction import correction_payload


def test_draft_expansion_cannot_override_saved_detail_policy_or_invalidate_review_context(monkeypatch):
    from nullion import preferences
    monkeypatch.setattr(preferences,'load_preferences',lambda:Preferences(response_length='balanced'))
    base={'response_presentation':{'report_presentation':'structured','report_detail_level':'detailed'}}
    context=_completion_review_request_context(base)
    assert context['report_presentation_contract']['detail_level']=='compact'
    compact={'response_presentation':{'report_presentation':'structured','report_detail_level':'compact'}}
    assert _completion_review_request_context(compact)==context
    monkeypatch.setattr(preferences,'load_preferences',lambda:Preferences(response_length='detailed'))
    assert _completion_review_request_context(base)['report_presentation_contract']['detail_level']=='detailed'


@pytest.mark.parametrize('emoji', ['none','minimal','expressive'])
def test_report_and_fallback_share_emoji_policy_and_preserve_required_content(emoji):
    message=correction_payload()['supported_findings'][0]['text']['message']
    result=render_report_message(message,preferences=Preferences(emoji_level=emoji))
    assert result.count('📊')==(0 if emoji=='none' else 1)
    assert '$720' in result and '$760' in result and 'Historical detail' not in result


@pytest.mark.parametrize('user', ['木材向けの強い接着剤で価格を比較。', 'Compara adhesivos resistentes para madera por precio.'])
def test_reply_reference_keeps_owned_user_goal_instead_of_only_the_assistants_catalog(user):
    state={'tool_flow_context':{'request_context':{'parent_turn_id':'owned-parent',
        'quoted_message':{'reply_to_from_bot':True,'reply_to_text':'Earlier assistant catalog and optional specifications.'},
        'linked_turns':[{'user':user,'assistant':'Earlier assistant catalog and optional specifications.'}]}}}
    result=_completion_review_request_context(state)['request_context']
    assert result['quoted_reference_role']=='assistant'
    assert result['parent_turn_id']=='owned-parent' and result['linked_turns'][0]['user']==user
    assert result['quoted_message']['reply_to_text'].startswith('Earlier assistant')
    state['tool_flow_context']['request_context'].pop('parent_turn_id')
    assert 'linked_turns' not in _completion_review_request_context(state)['request_context']
