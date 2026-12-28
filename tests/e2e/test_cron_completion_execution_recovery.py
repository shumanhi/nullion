"""Real scheduled runner, graph, SQLite and platform artifact delivery boundary."""
import os
from pathlib import Path

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, run_scheduled, telegram_boundary, tool_response, text_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


def test_cancelled_native_report_never_enters_delivery_content_review(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.cron_delivery import run_single_agent_cron_turn
    from nullion.crons import CronJob
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    runtime = setup_runtime(tmp_path, monkeypatch)
    path = Path(artifact_root_for_principal('telegram:123'))/'selected.html'
    path.parent.mkdir(parents=True, exist_ok=True)
    cancelled = {'value': False}; writes = []
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    def write(inv):
        writes.append(inv)
        path.write_text('<!doctype html><html><body><p>Selected result</p></body></html>')
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'path': str(path), 'bytes_written': path.stat().st_size})
    registry.register(ToolSpec('file_write', 'Write selected HTML', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 2,
        input_schema={'type': 'object', 'properties': {'path': {'type': 'string'}, 'content': {'type': 'string'}},
            'required': ['path', 'content']}), write)
    class Provider:
        after_cancel_calls = 0
        def create(self, **kw):
            if cancelled['value']: self.after_cancel_calls += 1
            protocol = workflow_provider_reply(kw)
            if protocol is not None: return protocol
            return tool_response('file_write', {'path': str(path), 'content':
                '<!doctype html><html><body><p>Selected result</p></body></html>'}) if not writes else text_response('Report attached.')
    @contextmanager
    def cancellation_boundary():
        yield
        # A real external cancellation arrives after the producer returns,
        # before the delegated content owner would start another model call.
        cancelled['value'] = True
    provider = Provider()
    job = CronJob(id='cancel-handoff', name='確認', task='選択された結果を .html に保存。', schedule='* * * * *',
        artifact_delivery_options={'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html']})
    result = run_single_agent_cron_turn(job, 'telegram:123', label='Scheduled task',
        orchestrator=AgentOrchestrator(model_client=provider), runtime=runtime, tool_registry=registry,
        settings=SimpleNamespace(enabled_skill_packs=()), cancellation_checker=lambda: cancelled['value'],
        turn_guard=cancellation_boundary)
    assert len(writes) == 1 and path.exists()
    assert result['cron_run_cancelled'] is True and result['response_fulfilled'] is False
    assert provider.after_cancel_calls == 0
