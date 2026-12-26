from types import SimpleNamespace
import json

import httpx
import pytest

from nullion import model_clients


def stream_client(monkeypatch, response_factory, calls):
    class Client:
        def __init__(self, timeout, **kwargs):
            calls.append(timeout)
        def __enter__(self): return self
        def __exit__(self, *args): return False
        def stream(self, *args, **kwargs): return response_factory()
    monkeypatch.setattr(model_clients, '_httpx', SimpleNamespace(
        Client=Client, TimeoutException=httpx.TimeoutException, ReadTimeout=httpx.ReadTimeout,
        TransportError=httpx.TransportError))


def adapter():
    return model_clients.CodexResponsesModelClient(api_key='synthetic', account_id='synthetic', model='test')


class Response:
    status_code = 200
    def __enter__(self): return self
    def __exit__(self, *args): return False
    def raise_for_status(self): pass
    def iter_lines(self):
        pending = ''.join(self.iter_text())
        yield from pending.splitlines()


@pytest.mark.parametrize('timeout', [None, 1.0])
def test_default_and_explicit_budgets_expire_before_unterminated_line(monkeypatch, timeout):
    clock = [0.0]
    monkeypatch.setattr(model_clients, '_time', SimpleNamespace(monotonic=lambda: clock[0]))
    calls = []
    class Slow(Response):
        def iter_text(self):
            clock[0] = 121.0 if timeout is None else 1.1
            yield 'data: {"type":"response.output_text.delta","delta":"'
            raise AssertionError('Provider stream must be closed before reading more chunks')
    stream_client(monkeypatch, Slow, calls)
    with pytest.raises(model_clients.ModelClientTimeoutError, match='timeout budget'):
        adapter().create(messages=[{'role':'user','content':'続けて'}], tools=[], timeout=timeout)
    assert len(calls) == 1


def test_expired_transport_attempt_does_not_restart_budget(monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(model_clients, '_time', SimpleNamespace(monotonic=lambda: clock[0]))
    calls = []
    class Failed(Response):
        def iter_text(self):
            clock[0] = 1.1
            raise httpx.ReadTimeout('synthetic stalled provider')
            yield ''
    stream_client(monkeypatch, Failed, calls)
    with pytest.raises(model_clients.ModelClientTimeoutError, match='timeout budget'):
        adapter().create(messages=[{'role':'user','content':'مرحبا'}], tools=[], timeout=1)
    assert len(calls) == 1


@pytest.mark.parametrize('reply', ['受信しました', 'تم الاستلام', 'Recibido'])
def test_chunked_unicode_and_crlf_preserve_provider_reply(monkeypatch, reply):
    calls = []
    class Completed(Response):
        def iter_text(self):
            text = 'data: '+json.dumps({'type':'response.output_text.delta','delta':reply}, ensure_ascii=False)+'\r\n\r\n'
            text += 'data: '+json.dumps({'type':'response.completed','response':{'status':'completed'}})+'\r\n'
            for character in text:
                yield character
    stream_client(monkeypatch, Completed, calls)
    result = adapter().create(messages=[{'role':'user','content':reply}], tools=[], timeout=1)
    assert result['content'] == [{'type':'text','text':reply}]
    assert result['completion']['status'] == 'completed'


@pytest.mark.parametrize('separator', ['\u2028', '\u2029', '\x85'])
@pytest.mark.parametrize('whole', [False, True])
def test_a_text_separator_inside_an_event_does_not_split_it(monkeypatch, separator, whole):
    """Only CR and LF end a stream line. Page text in an event can hold other line separators."""
    said = 'Primera' + separator + '第二'
    events = [
        {'type': 'response.output_text.delta', 'delta': said},
        {'type': 'response.output_item.done', 'item': {'type': 'function_call', 'call_id': 'c', 'name': 'save',
                                                       'arguments': json.dumps({'text': said}, ensure_ascii=False)}},
        {'type': 'response.completed', 'response': {'status': 'completed', 'instructions': said,
                                                    'usage': {'input_tokens': 7, 'output_tokens': 3}}},
    ]
    text = ''.join('data: ' + json.dumps(event, ensure_ascii=False) + '\r\n\r\n' for event in events)

    class Completed(Response):
        def iter_text(self):
            yield from ([text] if whole else text)

    stream_client(monkeypatch, Completed, [])
    result = adapter().create(messages=[{'role': 'user', 'content': '続けて'}], tools=[], timeout=5)

    assert [block.get('text') or block['input'] for block in result['content']] == [said, {'text': said}]
    assert result['completion'] == {'status': 'completed', 'usage': {'input_tokens': 7, 'output_tokens': 3}}


@pytest.mark.parametrize('structured', [False, True])
def test_first_output_timing_ignores_empty_and_lifecycle_events(monkeypatch, structured):
    clock = [0.0]
    monkeypatch.setattr(model_clients, '_time', SimpleNamespace(monotonic=lambda: clock[0]))

    class Completed(Response):
        def iter_text(self):
            events = [
                (0.1, {'type': 'response.created'}),
                (0.2, {'type': 'response.output_text.delta', 'delta': ''}),
            ]
            if structured:
                events.extend([
                    (0.3, {'type': 'response.output_item.added', 'output_index': 0,
                           'item': {'type': 'function_call', 'name': 'present_research_answer', 'call_id': 'call-test'}}),
                    (0.4, {'type': 'response.function_call_arguments.delta', 'output_index': 0,
                           'delta': '{"reply":"確認しました"}'}),
                ])
            else:
                events.extend([
                    (0.4, {'type': 'response.output_text.delta', 'delta': '確認'}),
                    (0.7, {'type': 'response.output_text.delta', 'delta': 'しました'}),
                ])
            for at, event in [
                *events,
                (0.9, {'type': 'response.completed', 'response': {'status': 'completed'}}),
            ]:
                clock[0] = at
                yield 'data: ' + json.dumps(event) + '\n'

    stream_client(monkeypatch, Completed, [])
    result = adapter().create(messages=[{'role': 'user', 'content': '続けて'}], tools=[], timeout=1)
    assert result['time_to_first_output_ms'] == 400.0
    if structured:
        assert result['content'][0]['input'] == {'reply': '確認しました'}
    else:
        assert result['content'] == [{'type': 'text', 'text': '確認しました'}]


def test_codex_stable_tool_prefix_preserves_schema_changes():
    tools = [{'name': name, 'description': '説明'} for name in ('z', 'a')]
    prepare = model_clients.CodexResponsesModelClient._to_tools
    first = prepare(tools)
    assert first == prepare(tools[::-1])
    assert [tool['name'] for tool in tools] == ['z', 'a']
    tools[0]['description'] = '変更'
    assert first != prepare(tools)
