"""A whole report job: it opens its pages, sees them whole in the next step and writes its file from them."""
import json

from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

FACT = '第{}工場の生産数は{}台'
STORIES = {f'https://site{n}.example/story': FACT.format(n, n * 11) for n in (1, 2, 3)}


def _document(url):
    """A story whose only useful line stands far down."""
    filler = ' '.join(f'{index}番目の段落。' for index in range(1200))
    return {'url': url, 'document_title': url, 'text': f'{filler} {STORIES[url]}。 {filler}', 'links': []}


def test_a_job_writes_its_file_from_the_pages_it_just_opened(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               _build_file_write_handler)

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry, opened = ToolRegistry(filesystem_allowed_roots=(tmp_path,)), []

    def read(invocation):
        urls = [page['url'] for page in invocation.arguments['pages']]
        opened.extend(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': [_document(url) for url in urls],
            'pages': [{'status': 'completed', 'requested_url': url, 'page_url': url, 'read_kind': 'text'} for url in urls]})

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',), independent_batch=('pages', 'independent_pages'), input_schema={
            'type': 'object', 'required': ['pages'], 'properties': {
                'pages': {'type': 'array', 'items': {'type': 'object'}}, 'independent_pages': {'type': 'boolean'}}}), read)
    registry.register(ToolSpec('file_write', 'Write HTML', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        produced_artifact_extensions=('.html',)), _build_file_write_handler(allowed_roots=(tmp_path,)))
    job = crons.add_cron('工場', '* * * * *', '工場の生産数を調べ HTML レポートを添付。', enabled=False,
        delivery_channel='telegram', delivery_target='2222', artifact_delivery_options={
            'artifact_deliverables': [{'role': 'file', 'extension': '.html'}], 'artifact_focus_min_source_results': 3})
    path = artifact_root_for_principal('telegram:2222') / 'report.html'
    plan = tool_response('request_tool_scope', {
        'capabilities': ['web', 'local_files'], 'tool_names': ['browser_read_pages', 'file_write'],
        'required_tool_names': [], 'research_effort': 'standard',
        'required_outcomes': [{'id': 'count', 'kind': 'fact', 'description': '生産数'},
                              {'id': 'report', 'kind': 'artifact', 'description': 'HTML レポート'}]})

    class Client:
        rounds, seen = 0, None

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.rounds += 1
            for block in (reply := self.answer(json.dumps(options['messages'], ensure_ascii=False)))['content']:
                if 'id' in block:
                    block['id'] += str(self.rounds)
            return reply

        def answer(self, messages):
            if self.rounds == 1:
                return plan
            if self.rounds == 2:
                return tool_response('code_mode', {'tool_names': ['browser_read_pages'], 'code':
                    f"call_tool('browser_read_pages', {{'pages': {[{'url': url} for url in STORIES]!r}}})['status']"})
            if self.seen is None:
                self.seen = messages
            if path.exists():
                return text_response(f'{" ".join(STORIES.values())}\nMEDIA:{path}')
            return tool_response('code_mode', {'tool_names': ['file_write'], 'code':
                f"call_tool('file_write', {{'path': {str(path)!r}, 'content': {'<html><body>' + ' '.join(STORIES.values()) + '</body></html>'!r}}})['status']"})

    client = Client()
    result = run_scheduled(job, client, runtime, registry, send)
    assert opened == list(STORIES), 'Each page is read once.'
    # Each fact stands in the middle of its page, and the first step after the read sees all of them.
    assert [fact in client.seen for fact in STORIES.values()] == [True] * 3
    assert len([row for row in deliveries if 'path' in row]) == 1, result
    assert client.rounds <= 4
