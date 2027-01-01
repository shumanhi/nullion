"""A report job with many goals of the same kind: its file is written, and one proof can settle several of them."""
import json
import re

import pytest

from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

URL = 'https://site.example/story'
NAMES = ('Aral', 'Biel', 'Cham', 'Deva', 'Enns', 'Fier', 'Gela')
FACT = ', '.join(f'{name} {number * 11}' for number, name in enumerate(NAMES, 1))


@pytest.mark.parametrize('wording', ['{}の生産数と新しい発表', 'Production of {} and new notices if there are any'])
@pytest.mark.parametrize('case', ['a few each time', 'one each time', 'nothing in the end'])
def test_a_finished_file_gets_all_its_proofs(tmp_path, monkeypatch, wording, case):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',), input_schema={'type': 'object', 'required': ['pages'], 'properties': {
            'pages': {'type': 'array', 'items': {'type': 'object'}}}}), lambda call: ToolResult(
                call.invocation_id, call.tool_name, 'completed', {'result_kind': 'browser_page_collection',
                    'documents': [{'url': URL, 'document_title': 'Numbers', 'text': FACT, 'links': []}],
                    'pages': [{'status': 'completed', 'requested_url': URL, 'page_url': URL, 'read_kind': 'text'}]}))
    registry.register(ToolSpec('file_write', 'Write HTML', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        produced_artifact_extensions=('.html',)), _build_file_write_handler(allowed_roots=(tmp_path,)))
    job = crons.add_cron('工場', '* * * * *', '工場の生産数を調べ HTML レポートを添付。', enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'artifact_deliverables': [{'role': 'file', 'extension': '.html'}], 'artifact_focus_min_source_results': 1})
    path = artifact_root_for_principal('telegram:2222') / 'report.html'
    goals = [f'goal-{number}' for number in range(len(NAMES))]

    class Client:
        rounds, last_steps = 0, []

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.rounds += 1
            for block in (reply := self.answer(options))['content']:
                if 'id' in block:
                    block['id'] += str(self.rounds)
            return reply

        def answer(self, options):
            tools = {tool['name']: tool for tool in options.get('tools') or ()}
            shown = json.dumps(options['messages'], ensure_ascii=False)
            if self.rounds == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['web', 'local_files'], 'tool_names': ['browser_read_pages', 'file_write'],
                    'required_tool_names': [], 'research_effort': 'standard', 'required_outcomes': [
                        *({'id': key, 'kind': 'fact', 'description': wording.format(name)} for key, name in zip(goals, NAMES)),
                        {'id': 'report', 'kind': 'artifact', 'description': 'HTML'}]})
            if self.rounds == 2:
                return tool_response('browser_read_pages', {'pages': [{'url': URL}]})
            if not path.exists():
                return tool_response('file_write', {'path': str(path), 'content': f'<html><body>{FACT}</body></html>'})
            fields = (tools.get('request_tool_scope') or {}).get('input_schema', {}).get('properties', {})
            if 'proofs' not in fields:
                return text_response(f'OK\nMEDIA:{path}')
            still_open = fields['proofs']['items']['properties']['outcomes']['items']['enum']
            if last := 'The files are ready.' in shown:
                assert list(tools) == ['request_tool_scope']
                self.last_steps.append(len(still_open))
            place = shown.index(FACT)
            reference = min(re.finditer(r'\bE[0-9a-f]{16}\b', shown), key=lambda found: abs(found.start() - place)).group()
            some = still_open[:1] if not last else ['unknown'] if case == 'nothing in the end' else still_open[:2 if case == 'a few each time' else 1]
            return tool_response('request_tool_scope', {'capabilities': [], 'proofs': [
                {'outcomes': some, 'refs': [reference]}, {'outcomes': 'unreadable'}]})

    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    upload, = [row for row in deliveries if 'path' in row]
    message = '\n'.join(str(row.get('caption') or row.get('text') or '') for row in deliveries)
    outcomes = result['response_presentation']['request_outcomes']['outcomes']
    left = [row['description'] for row in outcomes if row['kind'] == 'fact' and row['status'] != 'verified']
    if case == 'a few each time':
        assert len(client.last_steps) > 1 and client.last_steps == sorted(client.last_steps, reverse=True), client.last_steps
        assert not left and 'Couldn’t confirm' not in message, message
        assert result['execution_outcome']['status'] == 'succeeded'
    elif case == 'one each time':
        assert len(client.last_steps) == 3 and left and 'Couldn’t confirm' in message, (client.last_steps, message)
    else:
        assert len(client.last_steps) == 1, 'An answer that settles nothing is the last.'
        assert len(left) > 2 and result['execution_outcome']['status'] == 'partially_succeeded'
        note = message.split('Couldn’t confirm', 1)[1]
        # The shared words come once, and every open name is there or counted.
        assert note.count(wording.format('').strip().split(' ')[-1]) == 1 and (NAMES[-1] in note or 'more' in note), note
