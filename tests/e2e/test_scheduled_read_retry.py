"""A scheduled run has nobody to ask again, so one slow answer must not cost the day's report."""
import os

import pytest
from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


@pytest.mark.parametrize('task', ['Send the forecast for Boston.', 'ボストンの天気予報を送ってください。'])
@pytest.mark.parametrize('case, reads, delivered', [
    ('works', 1, True),
    ('slow_once', 2, True),
    ('always_slow', 2, False),
    ('wrong_arguments', 2, True),
    # Two places asked for at once are one try, so both get another.
    ('two_places', 4, True),
])
@pytest.mark.parametrize('repeats', [False, True])
def test_a_failed_read_is_tried_once_more(tmp_path, monkeypatch, task, case, reads, delivered, repeats):
    from nullion import crons, tools

    runtime = setup_runtime(tmp_path, monkeypatch)
    deliveries, send = telegram_boundary(monkeypatch)
    calls = []

    def json_get(url, timeout):
        if 'geocoding' in url:
            return {'results': [{'name': 'Boston', 'country': 'US', 'latitude': 42.4, 'longitude': -71.1,
                                 'timezone': 'America/New_York'}]}
        calls.append(url)
        if case == 'always_slow' or case == 'slow_once' and len(calls) == 1 or case == 'two_places' and len(calls) < 3:
            raise TimeoutError('The weather source did not respond in time.')
        return {'timezone': 'America/New_York', 'current': {'time': '2028-04-09T08:00', 'temperature_2m': 51.0, 'weather_code': 0},
                'daily': {'time': ['2028-04-09'], 'weather_code': [0], 'temperature_2m_max': [58.0], 'temperature_2m_min': [44.0]}}

    registry = tools.ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    tools.register_weather_forecast_tool(registry, json_get=json_get)
    job = crons.add_cron('Weather', '* * * * *', task, enabled=False, delivery_channel='telegram', delivery_target='2222')
    asked = []

    class Model:
        rounds = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            assert self.rounds < 10, 'The job never ended'
            retry = not asked and 'Try once more' in str(kwargs['messages'])
            if retry:
                asked.append(self.rounds)
            # A model that repeats the read by itself needs no reminder.
            if self.rounds == 1 or retry or repeats and self.rounds == 2 and case != 'works':
                arguments = {'location_text': 'Boston'}
                if case == 'wrong_arguments' and self.rounds == 1:
                    arguments.update(duration_minutes=20000)
                response = tool_response('weather_forecast', arguments)
                response['content'][0]['id'] += str(self.rounds)
                if case == 'two_places':
                    other = response['content'][0]
                    response['content'].append({**other, 'id': other['id'] + 'b', 'input': {**arguments, 'forecast_days': 2}})
                return response
            return text_response('Boston: 51°F now, 44 to 58°F today.' if calls and delivered and len(calls) >= {'slow_once': 2, 'two_places': 4}.get(case, 1)
                                 else 'The forecast could not be checked.')

    result = run_scheduled(job, Model(), runtime, registry, send)
    attempts = [row for row in result['tool_results'] if row.tool_name == 'weather_forecast']
    assert len(attempts) == reads and len(asked) == int(not repeats and reads > 1)
    assert any('58' in str(item) for item in deliveries) is delivered, (deliveries, result)
    assert bool(result.get('cron_run_failed')) is not delivered
