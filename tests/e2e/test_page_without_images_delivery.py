"""A finished page is sent even when the plan asked for one with pictures inside and there were none."""
import json

import pytest

from tests.e2e.test_scheduled_report_completion import (
    run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response, workflow_provider_reply)

PLAIN = '<!doctype html><html><body><h1>Traffic</h1><p>site-1: 47</p></body></html>'
CHART = PLAIN.replace('</p>', '</p><svg width="20" height="20"><circle cx="10" cy="10" r="6"/></svg>')



def program(number, tools, code):
    response = tool_response('code_mode', {'tool_names': tools, 'code': code})
    response['content'][0]['id'] += str(number)
    return response


@pytest.mark.parametrize('task', ['Check the traffic and attach a self-contained HTML report. No empty charts.',
                                  'アクセス数を確認し、単体で開ける HTML を添付。空のグラフは不要。'])
@pytest.mark.parametrize('limit', ['within the limit', 'out of research calls'])
@pytest.mark.parametrize(('page', 'role', 'facts_done'), [
    ('plain', 'embedded_html', True), ('plain', 'embedded_html', False), ('chart', 'embedded_html', True),
    ('plain', 'file', False), ('plain', 'linked_html', False)])
def test_a_finished_page_reaches_the_chat(tmp_path, monkeypatch, task, page, role, facts_done, limit):
    from nullion import crons
    from nullion.read_delivery import ReadPresentation
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('site_read', 'Read a page', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',), read_presentation=lambda row: ReadPresentation(f"確認した件数: {row.output['text']}")),
        lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed',
            {'url': 'https://example.com/1', 'title': 'Traffic', 'text': 'site-1: 47'}))
    registry.register(ToolSpec('file_write', 'Write files', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        capability_tags=('local_files',), produced_artifact_extensions=('.html',)),
        _build_file_write_handler(allowed_roots=(tmp_path,)))
    job = crons.add_cron('Traffic', '* * * * *', task, enabled=False, delivery_channel='telegram',
        delivery_target='2222', artifact_delivery_options={
            'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html'],
            'artifact_focus_min_source_results': 12, 'deliver_required_extensions_only': True,
            'html_image_mode': 'self_contained', 'required_artifact_content_tokens': ['Traffic']})
    target = tmp_path / 'traffic.html'
    body = {'plain': PLAIN, 'chart': CHART}[page]

    class Model:
        rounds, reported = 0, False

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=facts_done):
                return response
            self.rounds += 1
            assert self.rounds < 60, 'The job never ended'
            names = {tool['name'] for tool in kwargs.get('tools') or ()}
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['site_read', 'file_write'], 'research_effort': 'standard',
                    'artifact_extensions': ['.html'],
                    'artifact_deliverables': [{'role': role, 'extension': '.html', 'required': True}],
                    'required_outcomes': [{'id': 'facts', 'kind': 'fact', 'description': 'Findings'},
                                          {'id': 'report', 'kind': 'artifact', 'description': 'HTML report'}]})
            if self.rounds == 2:
                return program(self.rounds, ['site_read'], "call_tool('site_read', {'url': 'https://example.com/1'})")
            if limit == 'out of research calls' and self.rounds < 17 and 'code_mode' in names:
                return program(self.rounds, [], f"{self.rounds}\n'seen {self.rounds}'")
            if not target.exists() and 'code_mode' in names:
                return program(self.rounds, ['file_write'],
                    f"call_tool('file_write', {{'path': {str(target)!r}, 'content': {body!r}}})")
            if not target.exists() and 'file_write' in names:
                return tool_response('file_write', {'path': str(target), 'content': body})
            if not self.reported and 'request_tool_scope' in names:
                self.reported = True
                return tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                    {'id': 'facts', 'status': 'blocked'}]})
            return text_response('site-1: 47')

    result = run_scheduled(job, Model(), runtime, registry, send)
    uploads = [row for row in deliveries if 'bytes' in row]
    shown = json.dumps([{k: v for k, v in row.items() if k != 'bytes'} for row in deliveries], ensure_ascii=False)
    assert len(uploads) == 1 and b'site-1: 47' in uploads[0]['bytes'], (shown, result.get('reason'))
    assert 'could not confirm' not in shown
    # Only a separate linked edition would still be owed.
    assert ('still missing' in shown) == (role == 'linked_html'), shown
