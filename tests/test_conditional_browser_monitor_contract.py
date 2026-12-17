from types import SimpleNamespace

import pytest

from nullion.agent_turn.policy import _completion_review_original_request
from nullion.cron_delivery import (_apply_cron_alert_delivery_policy, CronRunDeliveryCallbacks,
    run_cron_delivery_workflow, cron_delivery_block_reason, manual_cron_silent_delivery_text)
from nullion.tools import ToolResult


def job(task='条件一致だけ通知。', mode='verified_matches_only'):
    return SimpleNamespace(id='monitor', name='Monitor', task=task, artifact_delivery_options={'alert_delivery_mode':mode})


@pytest.mark.parametrize('task', ['条件一致だけ通知。', 'Solo coincidencias verificadas.', 'Uniquement les résultats vérifiés.'])
@pytest.mark.parametrize('manual', [False, True])
def test_failed_matches_only_run_stays_failed_without_automatic_alert(task, manual):
    state={'text':'Unverified date and checkout.', 'cron_report_failed':True,
           'cron_failure_notice':True, 'response_fulfilled':False, 'tool_results':[], 'artifacts':[]}
    events=[];sent=[]
    callbacks=CronRunDeliveryCallbacks(effective_channel=lambda _: 'telegram', delivery_target=lambda *_:'83',
        run_agent_turn=lambda *_:state, record_event=lambda kind,*a,**kw:events.append(kind),
        block_reason=cron_delivery_block_reason, save_web_delivery=lambda *a:False,
        send_platform_delivery=lambda *a:sent.append(a[-1]) or True,
        silent_delivery_text=manual_cron_silent_delivery_text if manual else None)
    result=run_cron_delivery_workflow(job(task),label='Run',callbacks=callbacks)
    assert result['cron_run_failed'] and not result['execution_outcome']['execution_succeeded']
    assert result['cron_alert_delivery_reason']=='insufficient_evidence'
    assert result['cron_delivery_status']==('sent' if manual else 'silent')
    assert len(sent)==(1 if manual else 0)
    if manual:
        assert 'could not verify whether the saved alert conditions were met' in sent[0]
        assert 'Unverified date and checkout.' not in sent[0]
    assert events[-1]==('cron.delivery.sent' if manual else 'cron.delivery.silent')


@pytest.mark.parametrize('cause', ['cron_report_failed','cron_run_failed','cron_delivery_failed'])
def test_strict_alert_policy_cannot_be_bypassed_by_typed_failure(cause):
    result={cause:True,'response_fulfilled':False,'text':'Internal failure'}
    _apply_cron_alert_delivery_policy(job(),result,model_client=None)
    assert result['cron_alert_delivery_decision']=='silent'
    assert result['cron_alert_delivery_reason']=='insufficient_evidence'
    assert result['response_fulfilled'] is False


@pytest.mark.parametrize('reply', ['{}', '{"decision":"send","reason":"insufficient_evidence"}',
                                  '{"decision":"silent","reason":"insufficient_evidence"}'])
def test_unknown_alert_decision_never_becomes_a_verified_negative(reply):
    class Model:
        def create(self, **kwargs):return {'content':[{'type':'text','text':reply}]}
    result={'text':'No current match confirmed.', 'tool_results':[ToolResult('read','browser_extract_text','completed',{'text':'Date options only.'})]}
    _apply_cron_alert_delivery_policy(job(), result, model_client=Model())
    assert result['cron_alert_delivery_decision']=='silent'
    assert result['cron_alert_delivery_reason']=='insufficient_evidence'
    assert result['cron_report_failed'] and result['response_fulfilled'] is False


@pytest.mark.parametrize('mode', ['verified_matches_only', 'report_each_run'])
def test_browser_monitor_uses_the_original_task_under_both_notification_modes(mode):
    state = {'tool_flow_context': {'scheduled_task_run': True, 'scheduled_alert_delivery_mode': mode,
             'scheduled_task_request': '指定日の条件を確認。'}, 'user_message': 'Runtime wrapper'}
    assert _completion_review_original_request(state) == '指定日の条件を確認。'


def test_presentation_repair_cannot_override_unverified_source_scope():
    result={'text':'Readable partial findings','response_fulfilled':True,
            'cron_source_verification_required':True,'cron_source_verification_satisfied':False}
    _apply_cron_alert_delivery_policy(job(),result,model_client=None)
    assert result['cron_alert_delivery_reason']=='insufficient_evidence'
    assert result['response_fulfilled'] is False




def test_manual_matches_only_failure_withholds_legacy_partial_findings():
    result = {'text': 'Long partial report and generic retry footer', 'cron_report_failed': True,
              'response_fulfilled': False, 'cron_partial_report_text': 'Source blocked; target-date seats unverified.'}
    sent = []
    callbacks = CronRunDeliveryCallbacks(effective_channel=lambda _: 'telegram', delivery_target=lambda *_: '83',
        run_agent_turn=lambda *_: result, record_event=lambda *a, **kw: None,
        block_reason=cron_delivery_block_reason, save_web_delivery=lambda *a: False,
        send_platform_delivery=lambda *a: sent.append(a[-1]) or True,
        silent_delivery_text=manual_cron_silent_delivery_text)
    outcome = run_cron_delivery_workflow(job(), label='Run', callbacks=callbacks)
    assert len(sent) == 1
    assert 'Source blocked; target-date seats unverified.' not in sent[0]
    assert 'could not verify whether the saved alert conditions were met' in sent[0]
    assert outcome['cron_alert_delivery_reason'] == 'insufficient_evidence'
    assert 'generic retry footer' not in sent[0]
    assert outcome['execution_outcome']['execution_succeeded'] is False


def test_alert_protocol_failure_notice_is_not_an_earlier_recovered_browser_failure():
    from nullion.cron_delivery import _cron_report_failure_notice
    result = {'cron_alert_delivery_policy_failed': True,
        'cron_alert_delivery_policy_failure': 'invalid_structured_decision',
        'tool_results': [ToolResult('old', 'browser_navigate', 'failed', {}, error='Navigation failed')]}
    notice = _cron_report_failure_notice(result)
    assert 'alert-delivery decision' in notice and 'No matching alert was published' in notice
    assert 'browser operation failed' not in notice
