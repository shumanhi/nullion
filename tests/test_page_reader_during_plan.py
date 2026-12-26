"""A slow first step gets the page reader ready, with any model. A quick reply loads nothing."""
import asyncio
import time
from types import SimpleNamespace as Row

import pytest

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.agent_turn import provider as model_provider
from nullion.plugins.browser_plugin import browser_tools, public_page_reads
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec


@pytest.fixture
def loads(monkeypatch):
    loads = []
    monkeypatch.setattr(public_page_reads, 'prepare_page_reader', lambda: loads.append(1))
    monkeypatch.setattr(model_provider, '_PAGE_READER_DELAY_SECONDS', .05)
    return loads


def first_step(seconds, *, flow=None, results=(), offered=('request_tool_scope',), registered=('browser_read_pages',)):
    turn = Row(state={'tool_flow_context': flow}, results=list(results), registry=Row(list_specs=lambda: [Row(name=name) for name in registered]))
    with model_provider._page_reader_ready_for_plan(turn, Row(tools=[{'name': name} for name in offered])):
        time.sleep(seconds)
    time.sleep(.1)


def test_only_a_slow_first_step_that_can_plan_a_read_loads_the_reader(loads):
    first_step(0)
    assert not loads
    first_step(.15)
    first_step(.15, offered=('browser_read_pages',))
    assert loads == [1, 1]
    for other in (dict(results=[1]), dict(offered=()), dict(offered=('other_tool',)), dict(registered=()),
                  dict(flow={'scheduled_task_run': True})):
        first_step(.15, **other)
    assert loads == [1, 1]


def test_a_failed_step_or_a_failed_load_changes_nothing(loads, monkeypatch):
    turn = Row(state={}, results=[], registry=Row(list_specs=lambda: [Row(name='browser_read_pages')]))
    with pytest.raises(TimeoutError):
        with model_provider._page_reader_ready_for_plan(turn, Row(tools=[{'name': 'request_tool_scope'}])):
            raise TimeoutError
    time.sleep(.1)
    assert not loads

    def broken():
        loads.append(1)
        raise RuntimeError('no browser')

    monkeypatch.setattr(public_page_reads, 'prepare_page_reader', broken)
    first_step(.15)
    assert loads == [1]


@pytest.mark.parametrize('seconds,loaded', [(0, []), (.2, [1])])
def test_a_real_turn_with_a_client_that_knows_nothing_about_it(loads, seconds, loaded):
    class Model:
        def create(self, *, messages, tools, max_tokens=None, system=None, timeout=None):
            time.sleep(seconds)
            return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': '了解しました。'}]}

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 10),
                      lambda call: ToolResult(call.invocation_id, call.tool_name, 'completed', {}))
    result = AgentOrchestrator(model_client=Model()).run_turn(
        conversation_id='web:one', principal_id='member', user_message='こんにちは', conversation_history=[],
        tool_registry=registry, policy_store=None, approval_store=None)
    assert result.final_text == '了解しました。' and loads[:1] == loaded


def test_the_reader_is_loaded_on_the_browser_loop_and_the_read_takes_it(monkeypatch):
    prepared = []

    async def prepare(*settings):
        prepared.append((settings, asyncio.get_running_loop()))

    monkeypatch.setattr(public_page_reads, '_prepare_worker', prepare)
    monkeypatch.setattr(public_page_reads, '_worker_used', False)
    monkeypatch.delenv('NULLION_BROWSER_CDP_URL', raising=False)
    public_page_reads.prepare_page_reader()  # This browser reads its own pages.
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', 'http://127.0.0.1:9222')
    public_page_reads.prepare_page_reader()

    async def settle():
        return public_page_reads._worker_settings(), asyncio.get_running_loop()

    settings, loop = asyncio.run_coroutine_threadsafe(settle(), browser_tools._ensure_browser_loop()).result(5)
    # A read compares exactly these, so the worker fits it.
    assert prepared == [(settings, loop)]
