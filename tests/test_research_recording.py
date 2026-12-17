from types import SimpleNamespace
from pathlib import Path

import pytest
from nullion.research_evidence_nodes import PublicationEvidence
from tests.replay_publication import _restore_evidence
from hypothesis import given, strategies as st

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
