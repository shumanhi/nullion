"""Primary answer ownership across weather follow-ups and adjacent quote fields."""
import json
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import os
import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


@pytest.mark.parametrize('followup,missing_location', [('And tomorrow?', False), ('明日は？', True), ('¿Y mañana?', True)])
def test_weather_followup_answers_requested_day_instead_of_current_template(tmp_path, monkeypatch, followup, missing_location):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_weather_forecast_tool
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = isolate(tmp_path, monkeypatch)
    from nullion.preferences import save_preferences
    save_preferences({'timezone':'America/Chicago'})
    monkeypatch.setattr('nullion.preferences.load_profile', lambda: {})
    today = datetime.now(ZoneInfo('America/Chicago')).date()
    dates = [(today+timedelta(days=offset)).isoformat() for offset in range(3)]
    registry = ToolRegistry(); fetched = []
    def network(url, timeout):
        fetched.append(url)
        if '/search?' in url:
            return {'results':[{'name':'Harbor City','latitude':41,'longitude':-90,'country':'Example', 'timezone':'America/Chicago'}]}
        return {'timezone':'America/Chicago',
            'current':{'time':dates[0]+'T19:00','temperature_2m':40,'apparent_temperature':35,'weather_code':3},
            'hourly':{'time':[dates[i//24]+f'T{i%24:02}:00' for i in range(48)],
                      'temperature_2m':list(range(48))},
            'daily':{'time':dates,
                'temperature_2m_max':[47,69,71], 'temperature_2m_min':[36,50,52],
                'precipitation_probability_max':[72,10,5], 'weather_code':[73,3,0]}}
    register_weather_forecast_tool(registry, json_get=network)
    class Model:
        phase = 0; answers = 0; missing_location_sent = False
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None: return protocol
            names = {t['name'] for t in kwargs.get('tools',[])}
            if not names: return text('{}')
            self.phase += 1
            stage = (self.phase-1)%3
            if stage == 0:
                return call('request_tool_scope', {'capabilities':['weather'], 'tool_names':['weather_forecast'],
                    'required_tool_names':['weather_forecast'], 'direct_read_complete_request':True})
            if stage == 1:
                if missing_location and not self.missing_location_sent:
                    self.missing_location_sent = True
                    self.phase -= 1
                    invalid = call('weather_forecast', {})
                    invalid['content'][0]['id'] = 'missing-weather-location'
                    return invalid
                if missing_location and self.answers == 0:
                    assert not fetched
                    assert 'correct_arguments' in json.dumps(kwargs['messages'])
                return call('weather_forecast', {'location_text':'Harbor City', 'forecast_days':3, 'include_hourly':True})
            context = json.dumps(kwargs['messages'], ensure_ascii=False)
            assert dates[1]+'T14:00' in context and '69' in context
            self.answers += 1
            if self.answers == 1: return text('Harbor City is currently 40°F, feeling like 35°F.')
            assert followup in context and 'Harbor City' in context
            return text('Tomorrow in Harbor City: high 69°F, low 50°F; 10% chance of precipitation.')
    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        first = client.post('/api/chat', json={'text':'What is the weather in Harbor City?', 'conversation_id':'web:period'})
        second = client.post('/api/chat', json={'text':followup,'conversation_id':'web:period'})
    assert first.status_code == second.status_code == 200
    assert '40°F' in first.json()['text']
    assert '69°F' in second.json()['text'] and '50°F' in second.json()['text']
    assert '40°F' not in second.json()['text'] and 'Today:' not in second.json()['text']
    assert model.answers == 2 and model.phase == 6
    turns = [e for e in runtime.store.list_conversation_events('web:period') if e.get('event_type') == 'conversation.chat_turn']
    assert len(turns) == 2 and all(any(r['tool_name']=='weather_forecast' for r in e['tool_results']) for e in turns)
    if missing_location:
        outcomes = [row['status'] for row in turns[0]['tool_results'] if row['tool_name'] == 'weather_forecast']
        assert outcomes == ['failed', 'completed']


def test_quote_question_keeps_requested_volume_field_in_primary_answer(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_market_quote_tool
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = isolate(tmp_path, monkeypatch); registry = ToolRegistry()
    register_market_quote_tool(registry, quote_fetcher=lambda symbol, timeout: {'symbol':symbol,'price':101,'volume':999})
    class Model:
        phase = 0
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None: return protocol
            if not kwargs.get('tools'): return text('{}')
            self.phase += 1
            if self.phase == 1: return call('request_tool_scope', {'capabilities':['market_data'], 'tool_names':['market_quote'],
                'required_tool_names':['market_quote'], 'direct_read_complete_request':True})
            if self.phase == 2: return call('market_quote', {'symbols':['ZZZ']})
            assert self.phase == 3 and '999' in json.dumps(kwargs['messages'])
            return text('The reported trading volume for ZZZ is 999 shares.')
    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        result = client.post('/api/chat',json={'text':'ZZZの取引出来高は？','conversation_id':'web:volume'})
    assert result.status_code == 200 and '999' in result.json()['text']
    assert model.phase == 3


def test_hourly_forecast_visible_on_first_read(tmp_path, monkeypatch):
    from time import perf_counter
    from urllib.parse import parse_qs, urlsplit

    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_weather_forecast_tool
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    registry = ToolRegistry()
    queries = []
    from datetime import datetime
    from nullion import preferences
    clock = preferences.build_request_time_context
    monkeypatch.setattr(preferences, "build_request_time_context",
                        lambda prefs, **kw: clock(prefs, now=datetime.fromisoformat("2026-12-20T01:15Z")))

    def network(url, timeout):
        queries.append(parse_qs(urlsplit(url).query))
        count = int(queries[-1]["forecast_hours"][0])
        return {"current": {"time": "2026-12-19T20:15", "temperature_2m": 34, "weather_code": 3},
                "daily": {"time": ["2026-12-19"], "precipitation_probability_max": [90]},
                "hourly": {"time": ([f"2026-12-19T{i}:00" for i in range(20, 24)] + ["2026-12-20T00:00"])[:count],
                           "precipitation_probability": [0, 0, 0, 0, 80][:count]}}

    register_weather_forecast_tool(registry, json_get=network)

    class Model:
        phase = 0

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            if not kwargs.get("tools"):
                return text("{}")
            self.phase += 1
            if self.phase % 3 == 1:
                return call("request_tool_scope", {"capabilities": ["weather"], "tool_names": ["weather_forecast"],
                    "required_tool_names": ["weather_forecast"], "direct_read_complete_request": True})
            if self.phase % 3 == 2:
                return call("weather_forecast", {"latitude": 41, "longitude": -74, "forecast_days": 1,
                                                 "timezone": "America/New_York", "duration_minutes": 180})
            context = str(kwargs["messages"])
            assert "2026-12-20T00:00" in context and "80" in context and "hourly_next_24" not in context
            return text("34°F, 80% rain in the last interval.")

    model = Model()
    elapsed = []
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        for i, prompt in enumerate(("Manhattan weather now and rain over the next 3 hours?",
                                    "¿Lloverá en Manhattan en las próximas tres horas?")):
            started = perf_counter()
            response = client.post("/api/chat", json={"text": prompt, "conversation_id": f"web:hourly-{i}"})
            elapsed.append(perf_counter() - started)
            assert response.status_code == 200 and "80% rain in the last interval" in response.json()["text"]
    assert model.phase == 6 and len(queries) == 2
    assert all(q["forecast_hours"] == ["5"] for q in queries)
    assert sum(elapsed) / len(elapsed) < 5, elapsed
