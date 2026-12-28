"""A command that failed must not take the file tool away from a scheduled report."""
import json

import pytest

from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

QUOTE = '確認した件数 47'
HTML = f'<html><body>{QUOTE}</body></html>'


def _job(tmp_path, monkeypatch, ending):
    """A report job with a command that counts, one that fails, and a tool that must never be used."""
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    receipts = []

    def command(invocation):
        failed = invocation.arguments['command'] != 'count'
        output = {'stdout': '' if failed else QUOTE + '\n', 'command_executed': True}
        if failed:
            output |= {'execution_outcome': ending, 'output_complete': False,
                       **({'exit_code': 1} if ending == 'nonzero_exit' else {})}
        else:
            output['exit_code'] = 0
        row = ToolResult(invocation.invocation_id, invocation.tool_name, 'failed' if failed else 'completed', output)
        receipts.append(row)
        return row

    registry.register(ToolSpec('terminal_exec', 'Read current measurements', ToolRiskLevel.LOW,
        ToolSideEffectClass.DANGEROUS_EXEC, False, 5), command)
    registry.register(ToolSpec('file_write', 'Write HTML', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        produced_artifact_extensions=('.html',)), _build_file_write_handler(allowed_roots=(tmp_path,)))
    registry.register(ToolSpec('send_notice', 'Send a notice to a person', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5),
                      lambda _: pytest.fail('Nothing may be sent'))
    job = crons.add_cron('レポート', '* * * * *', '件数を確認し HTML レポートを添付。', enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'artifact_deliverables': [{'role': 'file', 'extension': '.html'}], 'artifact_focus_min_source_results': 1})
    return (job, runtime, registry, send, deliveries, receipts,
            artifact_root_for_principal('telegram:2222') / 'report.html')


SCOPE = {'capabilities': ['local_files'], 'tool_names': ['terminal_exec', 'file_write', 'send_notice'],
         'required_tool_names': [], 'research_effort': 'standard',
         'required_outcomes': [{'id': 'count', 'kind': 'fact', 'description': '確認した件数'},
                               {'id': 'report', 'kind': 'artifact', 'description': 'HTML レポート'}]}


def _program(command):
    return tool_response('code_mode', {'tool_names': ['terminal_exec'],
        'code': f"call_tool('terminal_exec', {{'command': {command!r}}})['output']['stdout']"})


@pytest.mark.parametrize('ending', ['nonzero_exit', 'timeout'])
@pytest.mark.parametrize('keeps_programming', [False, True])
def test_report_is_written_after_a_command_failed(tmp_path, monkeypatch, ending, keeps_programming):
    job, runtime, registry, send, deliveries, receipts, path = _job(tmp_path, monkeypatch, ending)

    class Client:
        rounds, offered, handoff, looks, packet, drafts = 0, None, 0, 0, '', 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.rounds += 1
            names = {tool['name'] for tool in options.get('tools') or ()}
            reply = self.answer(names, json.dumps(options['messages'], ensure_ascii=False))
            for block in reply['content']:
                if 'id' in block:
                    block['id'] += str(self.rounds)
            return reply

        def answer(self, names, messages):
            if self.rounds == 1:
                return tool_response('request_tool_scope', SCOPE)
            if self.rounds in (2, 3):
                return _program('count' if self.rounds == 2 else 'check')
            if self.rounds == 4:
                self.offered = 'file_write' in names
            if path.exists() or not names:
                return text_response(f'{QUOTE}。\nMEDIA:{path}')
            if 'code_mode' in names and (keeps_programming or 'file_write' not in names):
                self.drafts += 1
                return tool_response('code_mode', {'tool_names': [], 'code': f'draft = {HTML!r}  # {self.drafts}\nmissing_name'})
            if keeps_programming and 'inspect_retained_evidence' in names:
                if 'request_tool_scope' in names:  # The step that is only there for the missing file.
                    self.handoff += 1
                    self.packet = messages
                    assert names == {'file_write', 'request_tool_scope', 'inspect_retained_evidence'}
                self.looks += 1
                return tool_response('inspect_retained_evidence', {'invocation_id': receipts[0].invocation_id,
                                                                   'json_pointer': '/stdout', 'offset': self.looks})
            if keeps_programming:
                assert names <= {'file_write', 'request_tool_scope'}, names
            return tool_response('file_write', {'path': str(path), 'content': HTML})

    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    uploads = [row for row in deliveries if 'path' in row]
    if ending == 'timeout':
        # Nobody knows what a command did that was cut off. The careful way stays.
        assert client.offered is False
        return
    assert client.offered is True
    assert len(uploads) == 1 and QUOTE in uploads[0]['bytes'].decode(), result
    if keeps_programming:
        # Two looks at the saved results, then only the file is left to write.
        assert client.handoff == 2
        assert 'unfinished_program' in client.packet and f'# {client.drafts}' in client.packet


@pytest.mark.parametrize('ending', ['nonzero_exit', 'timeout'])
@pytest.mark.parametrize('reason, last', [('code_mode_host_failure', '10 ** 5000'), ('code_mode_resource_limit', "'x' * 10 ** 9")])
def test_report_is_written_after_the_program_session_was_lost(tmp_path, monkeypatch, ending, reason, last):
    job, runtime, registry, send, deliveries, receipts, path = _job(tmp_path, monkeypatch, ending)

    class Client:
        rounds, offered = 0, []

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.rounds += 1
            names = {tool['name'] for tool in options.get('tools') or ()}
            if self.rounds == 1:
                reply = tool_response('request_tool_scope', SCOPE)
            elif self.rounds < 4:
                reply = _program('count' if self.rounds == 2 else 'check')
            elif self.rounds == 4:
                reply = tool_response('code_mode', {'tool_names': [], 'code': last})
            elif 'file_write' in names and not path.exists():
                self.offered.append(names)
                reply = tool_response('file_write', {'path': str(path), 'content': HTML})
            else:
                reply = text_response(f'{QUOTE}。\nMEDIA:{path}')
            for block in reply['content']:
                if 'id' in block:
                    block['id'] += str(self.rounds)
            return reply

    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    lost = [row for row in result['tool_results'] if row.tool_name == 'code_mode'][-1]
    assert lost.output['reason'] == reason, lost.output
    # Neither command runs a second time.
    assert len(receipts) == 2
    uploads = [row for row in deliveries if 'path' in row]
    if ending == 'timeout':
        assert not uploads and not client.offered
        return
    # Only the file is left to do, without programs and without sending anything.
    assert client.offered and not client.offered[0] & {'code_mode', 'terminal_exec', 'send_notice'}
    assert len(uploads) == 1 and QUOTE in uploads[0]['bytes'].decode(), result
