import json
from types import SimpleNamespace
from pathlib import Path

import pytest
from tests.replay_publication import _restore_evidence
from hypothesis import given, settings, strategies as st

from nullion.research_recording import record, recording_home, read_recording, snapshot_exchange
from nullion.tools import ToolResult


@given(st.sampled_from(['.nullion', '.nullion-stage', '.nullion-test', 'other']),
       st.sampled_from([None, '0', '1', 'yes', '', 'false']))
def test_recording_installation_defaults(lane, switch):
    from tempfile import TemporaryDirectory

    with TemporaryDirectory() as path, pytest.MonkeyPatch.context() as patch:
        patch.setenv('HOME', path)
        patch.setenv('NULLION_HOME', str(Path(path) / lane))
        for key in ('NULLION_ENV_FILE', 'NULLION_RESEARCH_RECORDING', 'XPC_SERVICE_NAME'):
            patch.delenv(key, raising=False)
        if switch is not None:
            patch.setenv('NULLION_RESEARCH_RECORDING', switch)
        expected = switch == '1' or switch is None and lane == '.nullion-stage'
        assert bool(recording_home()) == expected
        if not expected:
            record({'cleanup_scope': 'x'}, 'terminal', results=scope())
            assert not list(Path(path).iterdir())


def scope():
    return [ToolResult('r', 'request_tool_scope', 'completed', {'capabilities': ['web'], 'evidence_policy': 'fresh'})]


@given(st.sampled_from(['email_read', 'calendar_read', 'code_mode', 'terminal_exec', 'browser_run_task', 'browser_navigate', None]),
       st.sampled_from(['a', '資料', '🏠']))
def test_capture_boundary_and_integrity(private, label):
    from tempfile import TemporaryDirectory
    from cryptography.fernet import InvalidToken

    with TemporaryDirectory() as path, pytest.MonkeyPatch.context() as patch:
        patch.setenv('NULLION_HOME', path)
        patch.setenv('NULLION_RESEARCH_RECORDING', '1')
        patch.delenv('NULLION_ENV_FILE', raising=False)
        patch.delenv('XPC_SERVICE_NAME', raising=False)
        results = scope()
        if private:
            results.insert(0, ToolResult('p', private, 'completed', {}))
        state = dict(cleanup_scope='../../x')
        turn = SimpleNamespace(state=state, results=results)
        response = {'content': [{'text': label * 20000}]}
        snapshot = snapshot_exchange(turn, {'messages': [label], 'headers': 'secret'}, response)
        record(state, 'terminal', results=results, answer=label)
        root = recording_home()
        if private:
            assert snapshot is None and not root.exists()
            return
        record(state, 'exchange', snapshot=snapshot, results=results)
        terminal, exchange = read_recording(root, state['cleanup_scope'])
        assert exchange['response'] == response and exchange['payload'] == {'messages': [label]}
        assert terminal['answer'] == label
        artifact = next(root.glob('*/*.enc'))
        assert artifact.stat().st_mode & 0o077 == 0
        artifact.write_bytes(b'invalid')
        with pytest.raises(InvalidToken):
            list(read_recording(root, state['cleanup_scope']))


def test_capture_failure_does_not_expose_payload_or_create_record(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    monkeypatch.setenv('NULLION_RESEARCH_RECORDING', '1')
    monkeypatch.delenv('NULLION_ENV_FILE', raising=False)
    monkeypatch.delenv('XPC_SERVICE_NAME', raising=False)
    recording_home().symlink_to(tmp_path)
    record({'cleanup_scope': 'x'}, 'terminal', results=scope(), answer='private-123')
    assert 'private-123' not in caplog.text and not list(tmp_path.glob('*.key'))


@given(st.sampled_from(['web_search', 'browser_read_pages', 'browser_discover_urls', 'email_read']),
       st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_code_mode_recovery_requires_matching_public_children(tool, ran, matched, write, host):
    from nullion.research_recording import _public_results

    rejected = ToolResult('bad', 'code_mode', 'failed', dict(
        reason='invalid_tool_arguments', executed=ran, executed_calls=0, operations=[], value=None))
    child = ToolResult('native', tool, 'completed', {})
    program = ToolResult('program', 'code_mode', 'completed', dict(
        host_calls={'other': 1} if host else {},
        operations=[dict(invocation_id='native' if matched else 'unrelated', tool_name=tool,
                         operation_kind='write' if write else 'read', status='completed')]))
    expected = tool != 'email_read' and not ran and matched and not write and not host
    assert _public_results([*scope(), rejected, child, program]) == expected


@given(st.sets(st.sampled_from(['captures', 'admitted', 'opened'])))
def test_replay_preserves_absent_publication_and_rejects_partial_graph(keys):
    entry = {'results': [], **{key: [] for key in keys}}
    if 0 < len(keys) < 3:
        import pytest
        with pytest.raises(KeyError):
            _restore_evidence(entry)
    else:
        results, graph = _restore_evidence(entry)
        assert results == []
        assert isinstance(graph, PublicationEvidence) if keys else graph is None


@given(st.lists(st.sampled_from(['page', 'foreign']), max_size=4), st.booleans())
def test_public_inspection_requires_only_this_runs_read_receipts(ids, failed):
    from nullion.research_recording import _public_results
    child = ToolResult('page', 'browser_read_pages', 'completed', {})
    inspection = ToolResult('i', 'inspect_retained_evidence', 'failed' if failed else 'completed', {
        'result_kind': 'retained_evidence_inspection', 'windows': [{'invocation_id': key} for key in ids]})
    assert _public_results([*scope(), child, inspection]) == (not failed and set(ids) == {'page'})


@settings(max_examples=10, deadline=None)
@given(st.sampled_from(["北の庭", "Árbol azul", "ضوء النهار"]), st.booleans(), st.booleans())
def test_phrase_index_keeps_native_ids_across_replay_views(title, reverse, admitted):
    pytest.importorskip("tantivy")
    from tests.replay_publication import CaptureIndex

    rows = [("tool", key, f"/documents/{i}/text", title, "receipt", i) for i, key in enumerate(["a", "b"])]
    index = CaptureIndex([{"event": "submit", "iteration": 1, "admitted": ["a"] if admitted else [],
                           "captures": rows[::-1] if reverse else rows},
                          {"event": "submit", "iteration": 2, "admitted": ["b"], "captures": rows[1:]}])
    matches = index.search(f'"{title}"')
    assert {(m["iteration"], m["evidence_id"], m["offset"], m["displayed"]) for m in matches} == {
        (1, "a", 0, admitted), (1, "b", 1, False), (2, "b", 1, True)}
    assert not index.search("absent")
    with pytest.raises(ValueError):
        index.search('"')


@pytest.mark.parametrize('policy', [{}, {'evidence_policy': 'fresh'}])
def test_the_raw_plan_is_kept_without_words_from_saved_memory(tmp_path, monkeypatch, policy):
    monkeypatch.setenv('NULLION_HOME', str(tmp_path.resolve()))
    monkeypatch.setenv('NULLION_RESEARCH_RECORDING', '1')
    monkeypatch.delenv('NULLION_ENV_FILE', raising=False)
    monkeypatch.delenv('XPC_SERVICE_NAME', raising=False)
    saved = 'Ich mag Vidara Clips, wohne in Musterstadt.'
    plan = {'capabilities': ['web'], 'tool_names': ['browser_read_pages'], **policy, 'required_outcomes': [{
        'description': 'Neue Filme. Ich mag Vidara Clips', 'itemized': {
            'saved_links': [{'label': 'Vidara clip', 'quote': 'Ich mag Vidara Clips', 'link_authority': 'publisher'}],
            'fields': [{'request_excerpt': 'neue Filme', 'label': 'Titel', 'day': '1980-02-03', 'date_window': {'start': '2026-12-01'}},
                       {'request_excerpt': ['ICH MAG VIDARA'], 'label': 'in Musterstadt'}, {'label': 'in Musterstadt'}]}}]}

    def kept(plan):
        turn = SimpleNamespace(results=[], state={'cleanup_scope': 'x', 'user_message': 'Zeig mir neue Filme',
                                                  'tool_flow_context': {'known_user_context': saved}})
        content = [{'type': 'tool_use', 'name': 'request_tool_scope', 'input': plan}]
        tools = [{'name': 'request_tool_scope', 'input_schema': {'properties': {
            **dict.fromkeys(plan if isinstance(plan, dict) else (), {}), 'description': {}, 'itemized': {}, 'saved_links': {}, 'fields': {},
            'label': {}, 'quote': {}, 'link_authority': {'enum': ['publisher']}, 'request_excerpt': {}, 'day': {}, 'date_window': {}, 'start': {},
            'tool_names': {'items': {'enum': ['browser_read_pages']}}, 'capabilities': {'items': {'enum': ['web']}},
            'evidence_policy': {'enum': ['fresh']}, 'minimum': {'type': 'integer'}}}}]
        return (snapshot_exchange(turn, {'tools': tools}, {'content': content}) or b'').decode()

    text = kept(plan)
    assert not any(word in text.casefold() for word in ('mag', 'musterstadt', 'vidara', 'titel'))
    fields = json.loads(text)['plan'][0]['required_outcomes'][0]['itemized']['fields']
    assert fields[1]['label'] == fields[2]['label'] != fields[0]['label']
    assert 'neue Filme' in text and 'publisher' in text and '2026-12-01' in text and '1980' not in text
    # A plan without capabilities that only reads public pages is recorded in the same way.
    assert 'neue Filme' in kept({key: value for key, value in plan.items() if key != 'capabilities'})
    # Anything that uses an account keeps its shape, but not even the words of the request.
    for private in ({'capabilities': ['web', 'email']}, {'capabilities': [{}]}, {'tool_names': ['email_search']}, {'evidence_policy': 'saved'}):
        text = kept({**plan, **private})
        assert 'publisher' in text and 'required_outcomes' in text
        assert not any(word in text for word in ('neue Filme', 'Neue Filme', '2026-12-01', 'email'))
    assert kept('kaputt') == '{"plan":["[text 1, not recorded]"]}'
    assert '4155550100' not in kept({**plan, 'minimum': 4155550100}) and '"minimum":3' in kept({**plan, 'minimum': 3})
    odd = kept({**plan, 'minimum': 4.5, 'day': 43, 'start': [40.7128, -73.98, b'geheim', {1.5}]})
    assert 'required_outcomes' in odd and not any(part in odd for part in ('4.5', '43', '40.7', '73.9', 'geheim', '1.5'))
