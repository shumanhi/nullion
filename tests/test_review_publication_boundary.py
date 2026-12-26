"""Only certified findings and typed outcome state can become public copy."""
from dataclasses import replace

import pytest
from nullion.agent_turn.state import (_CompletionReviewDecision, _CompletionReviewMaterialRequirement, _CompletionReviewSupportedFinding)
from nullion.agent_turn.reports import _completion_review_open_task_reply, _completion_review_request_context

NOTES = ['Remove the unsupported draft explanation and write a corrected answer.',
         'Elimina la explicación sin pruebas y vuelve a redactar la respuesta.',
         '下書きの未確認の説明を削除して書き直してください。', 'أزل الشرح غير المدعوم من المسودة.']


def review(note, *, kind='fact', satisfied=True):
    return _CompletionReviewDecision('retry', (note,), all_material_requirements_enumerated=True,
        user_facing_failure=note, source_presentation_valid=False,
        material_requirements=(_CompletionReviewMaterialRequirement('r','Internal scope',kind,satisfied,False,('source',)),),
        supported_findings=(_CompletionReviewSupportedFinding('Selected hall: 20:30; 3 of 30 seats available.',('source',)),))


@pytest.mark.parametrize('note',NOTES)
@pytest.mark.parametrize('disposition',['retry','blocked'])
def test_editing_diagnostics_never_become_a_footer_when_requested_facts_are_satisfied(note,disposition):
    decision=replace(review(note),disposition=disposition)
    assert _completion_review_open_task_reply(decision)=='Selected hall: 20:30; 3 of 30 seats available.'
    assert decision.disposition==disposition  # publication is not a completion grant
    assert decision.user_facing_failure==note and decision.unresolved_requirements==(note,)


@pytest.mark.parametrize('note',NOTES)
@pytest.mark.parametrize('kind,notice',[
    ('fact','Some requested information remains unconfirmed.'),
    ('action','The remaining requested actions have not been confirmed.'),
    ('deliverable','The requested output is not yet complete.')])
def test_genuine_gaps_use_typed_copy_and_preserve_every_verified_detail(note,kind,notice):
    decision=review(note,kind=kind,satisfied=False)
    assert _completion_review_open_task_reply(decision)==decision.supported_findings[0].text+'\n\n'+notice


@pytest.mark.parametrize('note',NOTES)
@pytest.mark.parametrize('disposition',['needs_user_input','needs_approval','blocked'])
def test_no_findings_and_malformed_clarifications_never_dump_internal_checklists(note,disposition):
    decision=_CompletionReviewDecision(disposition,(note,),user_facing_failure=note)
    message=_completion_review_open_task_reply(decision)
    assert note not in message
    if disposition in {'needs_user_input','needs_approval'}:
        assert '1. ' in message and '2. ' in message


def test_real_numbered_clarification_keeps_its_question_and_numeric_answers():
    decision=_CompletionReviewDecision('needs_user_input',('internal',),user_facing_failure='private',
        clarification_question='Which source should I use?',clarification_options=('Selected source','Choose another'))
    assert _completion_review_open_task_reply(decision)=='Which source should I use?\n\n1. Selected source\n2. Choose another'


def test_runtime_timeout_is_preserved_without_publishing_model_diagnostics():
    decision=replace(review('private correction'),runtime_failure_code='deadline')
    assert _completion_review_open_task_reply(decision).endswith('before the response time limit.')
    assert 'private' not in _completion_review_open_task_reply(decision)


def test_review_outage_cannot_publish_uncertified_findings():
    decision=replace(review('private'),review_error='invalid_citations')
    assert 'Selected hall' not in _completion_review_open_task_reply(decision)


def test_request_clock_is_typed_context_shared_with_review_without_parsing_profile_prose():
    clock={'timezone':'Pacific/Honolulu','accepted_at_utc':'2026-11-01T01:10:00+00:00',
        'accepted_local_datetime':'2026-10-31T15:10:00-10:00','accepted_local_date':'2026-10-31'}
    context=_completion_review_request_context({'tool_flow_context':{'request_time_context':clock,
        'user_profile_context':'Opaque profile context'}})
    assert context['request_time_context']==clock
    assert _completion_review_request_context({'tool_flow_context':{}})=={}


def test_saved_task_execution_uses_its_run_clock_instead_of_old_creation_clock():
    context=_completion_review_request_context({'tool_flow_context':{'scheduled_task_run':True,
        'request_time_context':{'accepted_local_date':'2024-01-01'},
        'scheduled_execution_context':{'local_datetime':'2028-05-04T08:00:00+09:00'}}})
    assert 'request_time_context' not in context
    assert context['scheduled_execution_context']['local_datetime']=='2028-05-04T08:00:00+09:00'


@pytest.mark.parametrize('disposition',['needs_user_input','needs_approval'])
def test_clarification_and_approval_do_not_erase_certified_findings(disposition):
    decision=replace(review('private editing instructions'),disposition=disposition,
        clarification_question='Which target?',clarification_options=('First target','Another target'))
    answer=_completion_review_open_task_reply(decision)
    assert answer.startswith(decision.supported_findings[0].text)
    assert '1. ' in answer and '2. ' in answer and 'private editing instructions' not in answer


@pytest.mark.parametrize('zone,instant,expected_date',[
    ('Pacific/Honolulu','2026-11-01T01:10:00+00:00','2026-10-31'),
    ('Pacific/Kiritimati','2026-10-31T22:10:00+00:00','2026-11-01'),
    ('UTC','2026-11-01T01:10:00+00:00','2026-11-01')])
def test_request_clock_handles_both_sides_of_utc_midnight(zone,instant,expected_date):
    from datetime import datetime
    from nullion.preferences import Preferences,build_request_time_context
    clock=build_request_time_context(Preferences(timezone=zone),now=datetime.fromisoformat(instant))
    assert clock['timezone']==zone and clock['accepted_local_date']==expected_date
    assert clock['accepted_at_utc']==instant


@pytest.mark.parametrize('message',['Connection refused','接続できません','Connexion refusée'])
def test_source_adapter_exposes_network_failure_by_exception_type_not_message(message):
    import urllib.error
    from nullion.tools import _build_web_fetch_handler,ToolInvocation
    def fail(url,timeout):
        raise urllib.error.URLError(message)
    result=_build_web_fetch_handler(fail)(ToolInvocation(invocation_id='read',tool_name='web_fetch',
        principal_id='web:fixture',arguments={'url':'https://example.org/source'},capsule_id='fixture'))
    assert result.status=='failed' and result.output=={'reason':'network_error','error_type':'URLError'}
    decision=_CompletionReviewDecision('blocked',('Internal editing note',),runtime_failure_code=result.output['reason'])
    reply=_completion_review_open_task_reply(decision)
    assert 'network error' in reply and message not in reply and 'Internal editing note' not in reply


def test_dispatch_receipt_preserves_uncertain_result_without_claiming_success():
    decision = _CompletionReviewDecision('blocked',runtime_failure_code='operation_pending')
    assert 'dispatched' in _completion_review_open_task_reply(decision)
    assert 'unavailable' in _completion_review_open_task_reply(decision)
