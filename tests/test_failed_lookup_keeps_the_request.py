"""One lookup that fails is corrected or named. It never ends a request that can still be answered."""
import pytest

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.agent_turn.execution import _opened_a_page
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec


@pytest.mark.parametrize('failures, calls, reply', [(1, 2, 'Bedeckt, 4 Grad.'), (9, 2, None)])
def test_a_place_that_the_forecast_does_not_know_is_corrected_once(failures, calls, reply):
    asked = []

    def forecast(invocation):
        asked.append(invocation.arguments['location_text'])
        if len(asked) <= failures:
            return ToolResult(invocation.invocation_id, 'weather_forecast', 'failed', {'reason': 'weather_forecast_failed'},
                              'Could not resolve location')
        return ToolResult(invocation.invocation_id, 'weather_forecast', 'completed', {'summary': 'bedeckt'}, None)

    tools = ToolRegistry()
    tools.register(ToolSpec('weather_forecast', 'Wetter', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5), forecast)
    steps = iter(['Zwei Gipfel bei Garrison', 'Garrison, NY'])

    class Model:
        def create(self, **_):
            place = next(steps, None)
            return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': 'Bedeckt, 4 Grad.'}]} if place is None else {
                'stop_reason': 'tool_use', 'content': [
                    {'type': 'tool_use', 'id': place, 'name': 'weather_forecast', 'input': {'location_text': place}}]}

    result = AgentOrchestrator(model_client=Model()).run_turn(
        conversation_id='c', principal_id='p', user_message='Wetter?', conversation_history=[], tool_registry=tools, policy_store=None,
        approval_store=None, max_iterations=6)
    assert len(asked) == calls
    assert reply is None and 'weather' in result.final_text or result.final_text == reply


def test_only_an_opened_page_keeps_the_request_after_two_failures(monkeypatch):
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://suche.test/finden?q={searchTerms}')

    def read(address, status='completed'):
        return ToolResult('r', 'browser_read_pages', 'completed', {
            'status': 'completed', 'result_kind': 'browser_page_collection', 'documents': [],
            'pages': [{'status': status, 'requested_url': address, 'page_url': address, 'read_kind': 'text'}]}, None)

    assert _opened_a_page([read('https://bahn.test/plan')])
    assert not _opened_a_page([read('https://suche.test/finden?q=bahn'), read('https://bahn.test/plan', 'failed')])


@pytest.mark.parametrize('places, most', [(['Gipfel', None], 1), (['Gipfel', 'Gipfel', None], 2), ([f'Ort {n}' for n in range(10)], 3)])
def test_a_forecast_that_keeps_failing_beside_an_open_page_ends_in_an_answer(monkeypatch, places, most):
    """No tracking question and no notice stands in place of an answer that the open page allows."""
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://suche.test/finden?q={searchTerms}')
    asked, tools = [], ToolRegistry()

    def forecast(invocation):
        asked.append(invocation.arguments['location_text'])
        return ToolResult(invocation.invocation_id, 'weather_forecast', 'failed', {'reason': 'weather_forecast_failed'}, 'Unbekannt')

    def pages(invocation):
        address = 'https://bahn.test/plan'
        return ToolResult(invocation.invocation_id, 'browser_read_pages', 'completed', {
            'status': 'completed', 'result_kind': 'browser_page_collection', 'documents': [],
            'pages': [{'status': 'completed', 'requested_url': address, 'page_url': address, 'read_kind': 'text',
                       'text': 'Abfahrt 6:14, Ankunft 7:29'}]}, None)

    for name, run in (('weather_forecast', forecast), ('browser_read_pages', pages)):
        tools.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5), run)
    steps = iter([('browser_read_pages', {'pages': [{'url': 'https://bahn.test/plan'}]}),
                  *[('weather_forecast', {'location_text': place}) for place in places if place]])

    class Model:
        def create(self, *, tools=(), **_):
            offered = {tool.get('name') for tool in tools}
            name, values = next(steps, (None, None))
            if name is None or name not in offered:
                return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': 'Abfahrt 6:14.'}]}
            return {'stop_reason': 'tool_use', 'content': [
                {'type': 'tool_use', 'id': f'{name}-{len(asked)}', 'name': name, 'input': values}]}

    result = AgentOrchestrator(model_client=Model()).run_turn(
        conversation_id='c', principal_id='p', user_message='Zug und Wetter?', conversation_history=[], tool_registry=tools,
        policy_store=None, approval_store=None, max_iterations=16)
    assert len(asked) == most
    assert result.final_text == 'Abfahrt 6:14.'
