"""A job that used up its research calls still writes the file it owes from what it already read."""
import json

import pytest

from tests.e2e.test_scheduled_report_completion import (
    run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response, workflow_provider_reply)

REPORT = '<!doctype html><html><body><h1>Traffic</h1><p>site-2: 47</p></body></html>'


@pytest.mark.parametrize('task', ['Check the sites and attach an HTML report.', 'サイトを確認し、HTML レポートを添付。'])
@pytest.mark.parametrize('reads', ['command_and_page', 'nothing', 'empty_page', 'status_only', 'ends_by_itself', 'repeats'])
def test_a_job_out_of_research_calls_still_writes_its_report(tmp_path, monkeypatch, task, reads):
    from nullion import crons
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    found = reads in {'command_and_page', 'ends_by_itself', 'repeats'}

    def command(invocation):
        shown = json.dumps({'site': invocation.arguments['command'], 'views': 47}) if found else 'ok' if reads == 'status_only' else ''
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'exit_code': 0, 'stdout': shown})

    def page(invocation):
        if reads == 'empty_page':
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                              {'url': invocation.arguments['url'], 'title': 'Page', 'text': ' '})
        if not found:
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {'reason': 'blocked'}, 'Blocked')
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                          {'url': invocation.arguments['url'], 'title': 'Page', 'text': 'site-2: 47'})

    registry.register(ToolSpec('terminal_exec', 'Run a command', ToolRiskLevel.LOW,
        ToolSideEffectClass.DANGEROUS_EXEC, False, 5), command)
    registry.register(ToolSpec('site_read', 'Read a page', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',)), page)
    registry.register(ToolSpec('file_write', 'Write files', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        capability_tags=('local_files',), produced_artifact_extensions=('.html',)),
        _build_file_write_handler(allowed_roots=(tmp_path,)))
    job = crons.add_cron('Traffic', '* * * * *', task, enabled=False, delivery_channel='telegram',
        delivery_target='2222', artifact_delivery_options={
            'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html'],
            'artifact_focus_min_source_results': 12, 'deliver_required_extensions_only': True,
            'html_image_mode': 'self_contained'})
    target = tmp_path / 'traffic.html'

    class Model:
        rounds, handoffs = 0, 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            number = self.rounds
            assert number < 60, 'The job never ended'
            if number == 1:
                return tool_response('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['terminal_exec', 'site_read', 'file_write'], 'research_effort': 'extended',
                    'required_outcomes': [{'id': 'facts', 'kind': 'fact', 'description': 'Findings'},
                                          {'id': 'report', 'kind': 'artifact', 'description': 'HTML report'}]})
            if 'Finish only the missing scheduled files' in str(kwargs['messages']):
                self.handoffs += 1
                assert 'Otherwise write no file' in str(kwargs['messages'])
                if reads == 'status_only':
                    return text_response('The commands returned no traffic figures.')
                if not target.exists():
                    return tool_response('file_write', {'path': str(target), 'content': REPORT})
                return text_response('site-2: 47')
            if not kwargs.get('tools'):
                return text_response('47')
            if reads == 'ends_by_itself' and number > 6:
                return text_response('No change since the last check.')
            # The model keeps computing over old results and never writes the file on its own.
            tools, code = [], f"{number}\n'seen {0 if reads == 'repeats' else number}'"
            if number < 4:
                tools, code = ['terminal_exec'], f"call_tool('terminal_exec', {{'command': 'site-{number}'}})"
            elif number < 6:
                tools, code = ['site_read'], f"call_tool('site_read', {{'url': 'https://example.com/{number}'}})"
            response = tool_response('code_mode', {'tool_names': tools, 'code': code})
            response['content'][0]['id'] += str(number)
            return response

    model = Model()
    result = run_scheduled(job, model, runtime, registry, send)
    uploads = [row for row in deliveries if 'bytes' in row]
    if reads == 'repeats':
        # Six programs that show the same thing end the job's reading, and the file still arrives.
        assert model.rounds <= 14, model.rounds
    if reads in {'command_and_page', 'repeats'}:
        assert model.handoffs == 2 and target.exists()
        assert len(uploads) == 1 and b'site-2: 47' in uploads[0]['bytes'], deliveries
        assert result['artifacts'] and result['artifact_delivery_satisfied'] is True
    elif reads == 'status_only':
        assert 1 <= model.handoffs <= 3 and not target.exists() and not uploads and len(deliveries) == 1
        assert result['response_fulfilled'] is False, result
    else:
        # A run that ends within its limit ends as before. Without a single
        # finding there is nothing to put in a report.
        assert model.handoffs == 0 and not target.exists() and not uploads and len(deliveries) == 1


@pytest.mark.parametrize('early_status', [False, True])
def test_a_repeating_job_without_a_file_still_gives_its_answer(tmp_path, monkeypatch, early_status):
    from nullion import crons
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    reads = []

    def page(invocation):
        reads.append(invocation.arguments['url'])
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                          {'url': invocation.arguments['url'], 'title': 'Page', 'text': 'site-2: 47'})

    registry.register(ToolSpec('site_read', 'Read a page', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',)), page)
    job = crons.add_cron('Traffic', '* * * * *', 'Tell me the views.', enabled=False, delivery_channel='telegram',
        delivery_target='2222')
    # Preparation that only reports a status comes first, then the lookup, then the same finding again and again.
    steps = ['ok'] * 4 * early_status + ['read'] + ['same'] * (7 - 4 * early_status)

    class Model:
        rounds = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            number = self.rounds
            if number == 1:
                return tool_response('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['site_read'],
                    'research_effort': 'extended',
                    'required_outcomes': [{'id': 'facts', 'kind': 'fact', 'description': 'Findings'}]})
            if number - 2 >= len(steps):
                return text_response('site-2 had 47 views.')
            step = steps[number - 2]
            tools, code = [], f"{number}\n{'ok' if step == 'ok' else 'site-2 47 views'!r}"
            if step == 'read':
                tools, code = ['site_read'], "call_tool('site_read', {'url': 'https://example.com/2'})"
            response = tool_response('code_mode', {'tool_names': tools, 'code': code})
            response['content'][0]['id'] += str(number)
            return response

    model = Model()
    run_scheduled(job, model, runtime, registry, send)
    # Every step ran, so neither early statuses nor repeats took the job's answer away.
    assert reads == ['https://example.com/2'] and model.rounds >= len(steps) + 2
    assert len(deliveries) == 1 and '47 views' in str(deliveries), deliveries


@pytest.mark.parametrize('owed', ['report_only', 'saved_data_too'])
@pytest.mark.parametrize('found', [True, False])
def test_failing_programs_do_not_cost_the_report(tmp_path, monkeypatch, owed, found):
    from nullion import crons
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))

    def page(invocation):
        if not found:
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {'reason': 'blocked'}, 'Blocked')
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                          {'url': invocation.arguments['url'], 'title': 'Page', 'text': 'site-2: 47'})

    registry.register(ToolSpec('site_read', 'Read a page', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',)), page)
    registry.register(ToolSpec('file_write', 'Write files', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        capability_tags=('local_files',), produced_artifact_extensions=('.html',)),
        _build_file_write_handler(allowed_roots=(tmp_path,)))
    job = crons.add_cron('Traffic', '* * * * *', 'Check the site and attach an HTML report.', enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html']})
    target = tmp_path / 'traffic.html'
    outcomes = [{'id': 'facts', 'kind': 'fact', 'description': 'Findings'},
                {'id': 'report', 'kind': 'artifact', 'description': 'HTML report'}]
    if owed == 'saved_data_too':
        outcomes.insert(1, {'id': 'history', 'kind': 'action', 'description': 'Update the saved history'})

    requests = []

    class Model:
        rounds = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            assert self.rounds < 30, 'The job never ended'
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['site_read', 'file_write'], 'research_effort': 'extended', 'required_outcomes': outcomes})
            if 'Finish only the missing scheduled files' in str(kwargs['messages']) and kwargs.get('tools'):
                requests.append(str(kwargs['messages']))
                if found and not target.exists():
                    return tool_response('file_write', {'path': str(target), 'content': REPORT})
                return text_response('site-2: 47' if found else 'The site could not be read.')
            if not kwargs.get('tools'):
                return text_response('site-2: 47' if found else 'The site could not be read.')
            read = self.rounds < 4
            response = tool_response('code_mode', {'tool_names': ['site_read'] if read else [],
                'code': f"call_tool('site_read', {{'url': 'https://example.com/{self.rounds}'}})" if read else '1 / 0'})
            response['content'][0]['id'] += str(self.rounds)
            return response

    result = run_scheduled(job, Model(), runtime, registry, send)
    uploads = [row for row in deliveries if 'bytes' in row]
    assert 'code_mode_python_recovery_exhausted' in {row.output.get('reason') for row in result['tool_results']}
    assert target.exists() is found and len(uploads) == int(found), deliveries
    if found:
        assert b'site-2: 47' in uploads[0]['bytes']
        # The writer is told what is not done, so the report can't present it as done.
        assert ('["Update the saved history"]' in requests[0]) is (owed == 'saved_data_too')
        assert ('These parts of the task are not done' in requests[0]) is (owed == 'saved_data_too')
    if owed == 'saved_data_too':
        assert result['response_fulfilled'] is False
        assert result['execution_outcome']['status'] != 'succeeded'
