from datetime import datetime
import json
import os
from types import SimpleNamespace

import pytest

from tests.e2e.test_cron_repair_runtime_contract import runtime_and_registry, text_response

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E only')


def delivery(job, runtime, registry, provider, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.cron_delivery import (CronRunDeliveryCallbacks, run_cron_delivery_workflow,
        run_single_agent_cron_turn, cron_delivery_block_reason)
    from tests.e2e.test_scheduled_report_completion import telegram_boundary

    sent, send = telegram_boundary(monkeypatch)
    result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: 'telegram', delivery_target=lambda job, channel: '123',
        run_agent_turn=lambda job, conversation: run_single_agent_cron_turn(job, conversation,
            label='Scheduled task', orchestrator=AgentOrchestrator(model_client=provider), runtime=runtime,
            tool_registry=registry, settings=SimpleNamespace(enabled_skill_packs=()), model_client=provider),
        record_event=lambda *a, **kw: None, block_reason=cron_delivery_block_reason,
        save_web_delivery=lambda *a: pytest.fail('Unexpected Web delivery'),
        send_platform_delivery=send))
    return result, sent


def test_daily_report_route_survives_dst_and_early_manual_run_needs_no_provider(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import web_app, crons, workflow_validity
    runtime, registry = runtime_and_registry(tmp_path, monkeypatch)
    class Provider:
        def create(self, **kwargs):
            pytest.fail('Out-of-window runs must not spend model tokens')
    policy = dict(mode='daily', timezone='America/New_York', start_time='16:00',
                  end_time='23:59:59', weekdays=[0, 1, 2, 3, 4])
    with TestClient(web_app.create_app(runtime, orchestrator=None, registry=registry)) as client:
        reply = client.post('/api/crons', json=dict(name='終値', task='締め後に報告。',
            schedule='5 16 * * 1-5', schedule_timezone='America/New_York', execution_window=policy,
            artifact_delivery_options={'required_artifact_extensions': ['.html'], 'requires_attachment_delivery': True}))
        assert reply.status_code == 200, reply.text
        ident = reply.json()['job']['id']
        job = crons.get_cron(ident)
        assert job.execution_window == policy
        from nullion.crons import _compute_next_run
        from zoneinfo import ZoneInfo
        for before, expected in [('2026-10-30T19:00:00+00:00', '2026-10-30T20:05:00+00:00'),
                                 ('2026-11-04T20:00:00+00:00', '2026-11-04T21:05:00+00:00')]:
            actual = _compute_next_run(job.schedule, after=datetime.fromisoformat(before), tz=ZoneInfo(job.schedule_timezone))
            assert datetime.fromisoformat(actual) == datetime.fromisoformat(expected)
        monkeypatch.setattr(workflow_validity, 'current_time', lambda: datetime.fromisoformat('2026-11-04T20:00:00+00:00'))
        result, sent = delivery(job, runtime, registry, Provider(), monkeypatch)
        assert result['cron_delivery_status'] == 'silent', result
        assert sent == []
        assert crons.get_cron(ident).enabled
        assert not list(tmp_path.rglob('*.html'))
