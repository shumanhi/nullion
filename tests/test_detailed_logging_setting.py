"""Detailed timings are only saved when asked for. What Nullion needs is always saved."""
import logging

import pytest

from tests.everything_saved import everything_saved
from nullion.latency_phases import TurnLatencyRecorder
from nullion.runtime import bootstrap_persistent_runtime
from nullion.runtime_store import conversation_event_observer
from nullion.tools import (ToolExecutor, ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel,
                           ToolSideEffectClass, ToolSpec)

TIMINGS = {'conversation.model_timing', 'conversation.tool_timing', 'conversation.latency_timing'}


def _question(tmp_path):
    from nullion.agent_orchestrator import AgentOrchestrator

    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    registry = ToolRegistry()
    for name, effect in (('read_page', ToolSideEffectClass.READ), ('save_note', ToolSideEffectClass.WRITE)):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 5, input_schema={'type': 'object'}),
                          lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'ok': True}))

    class Model:
        step = 0

        def create(self, **kwargs):
            self.step += 1
            if self.step > 1:
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': '完了'}]}
            return {'stop_reason': 'tool_use', 'content': [
                {'type': 'tool_use', 'id': name, 'name': name, 'input': {}} for name in ('read_page', 'save_note')]}

    result = AgentOrchestrator(model_client=Model()).run_turn(
        conversation_id='web:1', principal_id='workspace_admin', user_message='確認', conversation_history=[],
        tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store)
    TurnLatencyRecorder(surface='web', conversation_id='web:1').finish(runtime.store, outcome='completed')
    runtime.checkpoint()
    store = everything_saved(tmp_path / 'runtime.db')  # A start leaves the history in the database.
    started = [row.payload['tool_name'] for row in store.events if row.event_type == 'tool.invocation.started']
    return (result, {row['event_type'] for row in store.conversation_events} & TIMINGS, started,
            [row.event_type for row in store.events].count('tool.invocation.completed'),
            [row.action for row in store.audit_records])


@pytest.mark.parametrize('setting', [None, 'false', 'true'])
def test_timings_follow_the_setting(tmp_path, monkeypatch, setting):
    monkeypatch.delenv('NULLION_LATENCY_TRACE_ENABLED')
    if setting:
        monkeypatch.setenv('NULLION_LATENCY_TRACE_ENABLED', setting)
    result, timings, started, completed, audit = _question(tmp_path)
    assert result.final_text
    assert timings == (TIMINGS if setting == 'true' else set())
    assert started == (['read_page', 'save_note'] if setting == 'true' else ['save_note'])
    assert completed == 2
    assert audit.count('tool.invocation.started') == audit.count('tool.invocation.completed') == 2


def test_a_scheduled_run_keeps_its_timings(tmp_path, monkeypatch):
    monkeypatch.delenv('NULLION_LATENCY_TRACE_ENABLED')
    seen = []

    def observe(event):
        seen.append(event['event_type'])

    observe.keeps_timings = True
    with conversation_event_observer(observe):
        _, timings, _, _, _ = _question(tmp_path)
    assert {'conversation.model_timing', 'conversation.tool_timing'} <= timings and set(seen) >= timings


@pytest.mark.parametrize('setting', ['false', 'true'])
def test_only_the_extra_connection_event_is_optional(tmp_path, monkeypatch, setting):
    monkeypatch.setenv('NULLION_LATENCY_TRACE_ENABLED', setting)
    store = bootstrap_persistent_runtime(tmp_path / 'runtime.db').store
    executor = ToolExecutor(store=store, registry=ToolRegistry())
    call = ToolInvocation('i', 'web_fetch', 'workspace_admin', {})
    for event in ('tool.egress.detected', 'tool.egress.allowed', 'tool.egress.denied'):
        executor._record_egress_event(event, call, {'host': 'hall.test'})
    expected = ['tool.egress.allowed', 'tool.egress.denied']
    assert [row.event_type for row in store.events] == (['tool.egress.detected'] if setting == 'true' else []) + expected
    assert [row.action for row in store.audit_records] == ['tool.egress.detected', *expected]


def test_a_slow_save_is_still_reported(monkeypatch, caplog):
    from types import SimpleNamespace

    monkeypatch.delenv('NULLION_LATENCY_TRACE_ENABLED')
    saved = []
    recorder = TurnLatencyRecorder(surface='web', conversation_id='web:1', logger=logging.getLogger('speed'))
    recorder.finish(SimpleNamespace(add_conversation_event=saved.append), outcome='completed',
                    phase_timings=[{'phase': 'save', 'ms': 9000.0}])
    assert 'turn slow save' in caplog.text and not saved
