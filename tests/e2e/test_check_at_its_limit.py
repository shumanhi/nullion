"""A check that ends at its limit always reaches the person: as a message, as Doctor's card or as a counted failure."""
import json
import os
import re

import pytest
from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')

BILL = 'Stadtwerke: 48,20 € fällig am 4. März'
PAGE = 'https://bills.test/e/42'


@pytest.mark.parametrize('case', ['card_arrives', 'card_still_open', 'card_fails', 'no_way_to_ask', 'match_sent', 'settled', 'plain_report'])
def test_an_unfinished_check_is_never_silent(tmp_path, monkeypatch, case):
    from nullion import crons
    from nullion.approval_display import approval_display_from_request
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.tracker_status import tracker_statuses

    # Four lookups use up what an alert or a report may read, with the part it adds by itself.
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '1')
    runtime = setup_runtime(tmp_path, monkeypatch)
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'pages': [{'status': 'completed', 'page_url': PAGE}],
            'documents': [{'url': PAGE, 'text': BILL}], 'items': [], 'details': []})

    registry.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=('web',)), read)
    options = {} if case == 'plain_report' else {'artifact_delivery_options': {'alert_delivery_mode': 'verified_matches_only'}}
    job = crons.add_cron('Rechnungen', '* * * * *', 'Prüfe beide Rechnungen.', enabled=False,
                         delivery_channel='telegram', delivery_target='2222', **options)
    decision = {'match_sent': {'decision': 'send', 'reason': 'verified_match'},
                'settled': {'decision': 'silent', 'reason': 'no_verified_match'}}.get(
                    case, {'decision': 'silent', 'reason': 'insufficient_evidence'})

    class Model:
        rounds = 0

        def create(self, **kwargs):
            if str(kwargs.get('system', '')).startswith('Classify delivery'):
                return text_response(json.dumps(decision))
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            assert self.rounds < 25, 'The job never ended'
            if self.rounds == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['web'], 'tool_names': ['browser_read_pages'], 'research_effort': 'standard',
                    'required_outcomes': [{'id': 'strom', 'kind': 'fact', 'description': 'Stromrechnung'},
                                          {'id': 'gas', 'kind': 'fact', 'description': 'Gasrechnung'}]})
            if self.rounds == 2:
                return {'stop_reason': 'tool_use', 'content': [
                    {'type': 'tool_use', 'id': f'read-{at}', 'name': 'browser_read_pages', 'input': {'urls': [PAGE + at]}}
                    for at in ('', '?page=2', '?page=3', '?page=4')]}
            shown = json.dumps(kwargs.get('messages'), ensure_ascii=False, default=str)
            if self.rounds == 3 and case not in {'plain_report', 'settled'}:
                ref = re.search(r'E[0-9a-f]{16}', shown[shown.index(BILL):])[0]
                return tool_response('present_research_answer', {'answer': BILL, 'outcome_updates': [
                    {'id': 'strom', 'status': 'verified', 'evidence': [{'evidence_ref': ref}]}, {'id': 'gas', 'status': 'pending'}]})
            return text_response(BILL)

    asked = []

    def ask(job, channel, target, result):
        asked.append((result['approval_id'], len(deliveries)))
        if case == 'card_fails':
            raise ConnectionError('The chat could not be reached')
        return True

    def run():
        return run_scheduled(job, Model(), runtime, registry, send, notify_approval_required=None if case == 'no_way_to_ask' else ask)

    result = run()
    if case == 'card_still_open':
        # The next run ends the same way while the first card waits for its answer.
        assert len(asked) == 1
        result = run()
        waiting = [row.approval_id for row in runtime.store.list_approval_requests() if row.status.value == 'pending']
        assert waiting == [asked[0][0]] and len(asked) == 1, 'One card per job'
    status = tracker_statuses(runtime.checkpoint_path, [job])[job.id]
    details = [approval_display_from_request(runtime.store.get_approval_request(key)).detail for key, _ in asked]
    if case in {'match_sent', 'plain_report'}:
        assert len(deliveries) == 1 and BILL in deliveries[0]['text'], result
        # The message arrived, so no card follows. It names what is still open.
        assert asked == [] and deliveries[0]['text'].count('Gasrechnung') == 1, deliveries
    elif case == 'settled':
        assert deliveries == [] and asked == [], result
    elif case == 'card_arrives':
        assert deliveries == [] and result['cron_delivery_status'] == 'paused_for_approval'
        assert details == ['No alert was sent, because this check is not finished.']
    else:
        # Nobody saw a card, so the failure counts and Doctor reports it.
        assert not result.get('suspended_for_approval') and status['consecutive_failures'] == 1, status
