"""An alert job whose answer calls a goal "nothing new" although a page stayed closed: that goal stays open, the rest goes out."""
import json
from types import SimpleNamespace

import pytest

from nullion.cron_delivery import _apply_cron_alert_delivery_policy
from nullion.cron_execution_tools import CronExecutionToolRegistry, ScheduledDeliveryHistory
from nullion.request_outcomes import _remember_evidence_reference, apply_research_answer, apply_scope
from nullion.research_budget import _FixedResearchScope
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from nullion.workflow_recovery import WorkflowCheckpoint

FERRY, HARBOR, CLOSED = 'https://faehre.example/aktuell', 'https://hafen.example/meldungen', 'https://zoll.example/liste'
NEWS = {FERRY: 'Ab dem 4. Januar fährt die Fähre täglich.', HARBOR: '港は1月6日から再開する。'}
MENU = 'JETZT SPENDEN | Foto: Agentur'
GOALS = {'ferry': 'Neues zur Fähre', 'harbor': '港の再開', 'customs': 'Neue Zollregeln'}
ANSWER = (f'Die Fähre fährt ab dem 4. Januar täglich. [faehre.example]({FERRY})\n\n'
          f'Der Hafen öffnet am 6. Januar wieder. [hafen.example]({HARBOR})')
JOB = SimpleNamespace(id='job', task='Melde nur Neues.', delivery_channel='telegram', delivery_target='1',
                      artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})


def _run(closed=True):
    return ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'items': [], 'details': [],
        'documents': [{'url': url, 'source_url': url, 'document_title': f'Seite {number}', 'text': f'{MENU}\n{text}\n{MENU}'}
                      for number, (url, text) in enumerate(NEWS.items(), 1)],
        'pages': [*({'status': 'completed', 'requested_url': url, 'page_url': url, 'read_kind': 'text'} for url in NEWS),
                  *([{'status': 'failed', 'requested_url': CLOSED, 'read_kind': 'text', 'failure_reason': 'source_error'}] if closed else [])]})


def _registry():
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 30,
                            capability_tags=('web',)), lambda call: None)
    return _FixedResearchScope(CronExecutionToolRegistry(tools, scheduled_delivery_history=ScheduledDeliveryHistory(
        'run', 'job', 'telegram:1', '2026-12-29', 'America/New_York', True)))


def _proof(goal, page, quote=None, **mark):
    """This goal, closed with the passage of that page by the ID it was shown with."""
    return lambda read: {'id': goal, 'status': 'verified', **mark, 'evidence': [{'evidence_ref': _remember_evidence_reference(
        read, f'/documents/{list(NEWS).index(page)}/text', len(MENU) + 1, NEWS[page], None), **({'quote': quote} if quote else {})}]}


def _submit(read, *updates):
    goals = apply_scope({}, {'required_outcomes': [{'id': key, 'description': text} for key, text in GOALS.items()]}, ())
    checkpoint, errors, notes = WorkflowCheckpoint('w', 'c', 'g', outcomes=goals), [], []
    answer = apply_research_answer({'answer': ANSWER, 'outcome_updates': [update(read) for update in updates]}, checkpoint, [read], _registry(),
                                   lambda row: row.status == 'completed', citation_errors=errors, citation_diagnostics=notes)
    return answer, checkpoint, errors, notes


def _decide(result, checkpoint, read, reason='verified_match'):
    decision = json.dumps({'decision': 'send' if reason == 'verified_match' else 'silent', 'reason': reason})
    client = SimpleNamespace(create=lambda **_: {'content': [{'type': 'text', 'text': decision}]})
    result = {'response_fulfilled': False, '_cron_public_sources_only': True, 'tool_results': [read], **result}
    _apply_cron_alert_delivery_policy(JOB, result, model_client=client, workflow_checkpoint={'outcomes': checkpoint.outcomes})
    return result


PROVEN = (_proof('ferry', FERRY), _proof('harbor', HARBOR))
NO_NEWS = _proof('customs', HARBOR, nothing_new=True)


def test_the_written_answer_goes_out_and_names_the_goal_that_stays_open():
    read = _run()
    answer, checkpoint, errors, notes = _submit(read, *PROVEN, NO_NEWS)
    assert errors == [] and notes == ['goal_stays_open']
    assert {key: row['status'] for key, row in checkpoint.outcomes.items()} == {
        'ferry': 'verified', 'harbor': 'verified', 'customs': 'pending'}
    text = _decide({'text': answer}, checkpoint, read)['text']
    assert text.startswith(ANSWER) and text.count('Couldn’t check') == 1 and text.endswith(GOALS['customs'])
    assert MENU not in text and all(passage not in text for passage in NEWS.values())


def test_with_every_page_open_the_goal_is_closed():
    _, checkpoint, errors, notes = _submit(_run(closed=False), *PROVEN, NO_NEWS)
    assert errors == notes == [] and checkpoint.outcomes['customs']['nothing_new'] is True


@pytest.mark.parametrize('reason', ['verified_match', 'no_verified_match', 'insufficient_evidence'])
def test_an_open_goal_alone_is_neither_sent_nor_ends_as_nothing_new(reason):
    read = _run()
    answer, checkpoint, *_ = _submit(read, NO_NEWS)
    result = _decide({'text': answer}, checkpoint, read, reason)
    assert result['cron_alert_delivery_decision'] == 'silent'
    assert result['cron_alert_delivery_reason'] == 'insufficient_evidence' and result['cron_report_failed'] is True
    assert result['cron_unread_sites'] == ('zoll.example',)


@pytest.mark.parametrize('later', ['closed', 'left_open'])
def test_a_later_answer_about_the_goal_replaces_the_mark(later):
    _, checkpoint, *_ = _submit(_run(), NO_NEWS)
    assert checkpoint.outcomes['customs']['not_checked'] is True
    read = _run(closed=False)
    update = NO_NEWS(read) if later == 'closed' else {'id': 'customs', 'status': 'pending'}
    done = apply_scope(checkpoint.outcomes, {'outcome_updates': [update]}, [read], registry=_registry())
    assert 'not_checked' not in done['customs']


def test_a_wrong_proof_is_still_a_fault_of_the_answer():
    _, checkpoint, errors, _ = _submit(_run(), PROVEN[0], _proof('harbor', HARBOR, 'Das steht dort nicht.'), NO_NEWS)
    assert [error['id'] for error in errors] == ['harbor'] and checkpoint.outcomes['harbor']['status'] == 'pending'


def test_without_a_written_answer_each_goal_stands_beside_its_own_page():
    read = _run()
    _, checkpoint, *_ = _submit(read, *PROVEN, NO_NEWS)
    text = _decide({'text': 'I couldn’t finish.', 'response_presentation': {'empty_answer': True}}, checkpoint, read)['text']
    assert text.splitlines()[:2] == [f'- Neues zur Fähre: [Seite 1]({FERRY})', f'- 港の再開: [Seite 2]({HARBOR})']
    assert text.count('Couldn’t check') == 1 and GOALS['customs'] in text
    assert MENU not in text and 'Sources' not in text and 'not shown here' not in text and 'couldn’t finish' not in text
