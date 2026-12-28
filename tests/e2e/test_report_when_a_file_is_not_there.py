"""A report job looks for a file with the real terminal tool. If the file isn't there, that is an answer and the report is complete."""
import json

import pytest

from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply


@pytest.mark.parametrize('goal', ['先週のファイルがあるか', 'Ob die Datei von letzter Woche da ist'])
@pytest.mark.parametrize('case, complete', [('missing', True), ('unreadable', False), ('other_failure', False)])
@pytest.mark.parametrize('with_if', [False, True])
def test_a_missing_file_is_an_answer(tmp_path, monkeypatch, goal, case, complete, with_if):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler,
                               _build_terminal_exec_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry, receipts = ToolRegistry(filesystem_allowed_roots=(tmp_path,)), []
    wanted = tmp_path / 'last-week.json'
    if case == 'unreadable':
        wanted.mkdir()
    elif case == 'other_failure':
        wanted.write_text('{}')
    command = f'cat {wanted}' + (' --no-such-option' if case == 'other_failure' else '')
    if with_if:
        command = f'if test -e {wanted}; then {command}; else cat {wanted}; fi'
    run = _build_terminal_exec_handler(tmp_path)

    def terminal(invocation):
        receipts.append(run(invocation))
        return receipts[-1]

    registry.register(ToolSpec('terminal_exec', 'Run a command', ToolRiskLevel.LOW, ToolSideEffectClass.DANGEROUS_EXEC, False, 20), terminal)
    registry.register(ToolSpec('file_write', 'Write HTML', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        produced_artifact_extensions=('.html',)), _build_file_write_handler(allowed_roots=(tmp_path,)))
    registry.register(ToolSpec('web_search', 'Search the web', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5, capability_tags=('web',)),
                      lambda _: pytest.fail('Nothing to search for'))
    job = crons.add_cron('レポート', '* * * * *', goal, enabled=False, delivery_channel='telegram', delivery_target='2222',
        artifact_delivery_options={'artifact_deliverables': [{'role': 'file', 'extension': '.html'}], 'artifact_focus_min_source_results': 1})
    path = artifact_root_for_principal('telegram:2222') / 'report.html'

    numbers, saves_numbers = tmp_path / 'numbers.json', complete and with_if

    def write(names, target, content):
        if 'file_write' in names:
            return tool_response('file_write', {'path': str(target), 'content': content})
        return tool_response('code_mode', {'tool_names': ['file_write'], 'code':
            f"call_tool('file_write', {{'path': {str(target)!r}, 'content': {content!r}}})['status']"})

    class Client:
        rounds, closed, file_closes_itself = 0, 0, False

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.rounds += 1
            shown = '\n'.join(str(block.get('text')) for row in options['messages'] if isinstance(row.get('content'), list)
                              for block in row['content'] if isinstance(block, dict))
            reply = self.answer({tool['name'] for tool in options.get('tools') or ()}, shown)
            for block in reply['content']:
                if 'id' in block:
                    block['id'] += str(self.rounds)
            return reply

        def answer(self, names, shown):
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['local_files'],
                    'tool_names': ['terminal_exec', 'file_write'], 'required_tool_names': [], 'research_effort': 'standard',
                    'required_outcomes': [{'id': 'prior', 'kind': 'fact', 'description': goal},
                                          {'id': 'report', 'kind': 'artifact', 'description': 'HTML'}]})
            if self.rounds == 2:
                return tool_response('code_mode', {'tool_names': ['terminal_exec'],
                    'code': f"call_tool('terminal_exec', {{'command': {command!r}}})['output']"})
            if path.exists():
                self.file_closes_itself |= '"artifact_outcome_id": "report"' in shown
            if path.exists() and saves_numbers and not numbers.exists():
                # This step has no goal of its own. The note must not make the job end without it.
                assert 'Finish any step the task still asks for' in shown
                return write(names, numbers, '{"count": 7}')
            if path.exists() or not names:
                return text_response(f'OK\nMEDIA:{path}')
            if self.rounds == 3:
                self.closed += 1
                pointer = '/absent_files/0' if 'absent_files' in receipts[0].output else '/stderr'
                value = receipts[0].output['absent_files'][0] if 'absent_files' in receipts[0].output else receipts[0].output['stderr']
                return tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [{'id': 'prior', 'status': 'verified', 'evidence': [
                    {'invocation_id': receipts[0].invocation_id, 'json_pointer': pointer, 'value': value}]}]})
            return write(names, path, '<html><body>OK</body></html>')

    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    assert client.closed == 1 and receipts[0].status == 'failed' and receipts[0].output['command_executed'] is True
    # With nothing else open, the job hears that the finished file closes its own goal. That saves a step.
    assert client.file_closes_itself is complete
    assert numbers.exists() is saves_numbers
    # Our own check says it, never the error text.
    assert receipts[0].output.get('absent_files') == ([str(wanted)] if complete else None)
    assert len([row for row in deliveries if 'path' in row]) == 1, 'The file goes out either way.'
    run = next(event for event in reversed(runtime.store.list_conversation_events('telegram:2222'))
               if event.get('event_type') == 'conversation.cron_run')
    assert (run['report_partial'], run['remaining_work']) == ((False, []) if complete else (True, [goal])), json.dumps(result, default=str)[:3000]
