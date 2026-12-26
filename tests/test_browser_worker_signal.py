import json
import os
import signal
import subprocess
import sys
import textwrap
from types import SimpleNamespace

import pytest

from nullion.plugins.browser_plugin import browser_use_adapter as adapter, browser_use_worker as worker
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_use_adapter import BrowserReport, BrowserTask, PageEvidence
from nullion.tools import ToolInvocation


@pytest.mark.parametrize('returncode', [0, 7])
def test_exited_worker_signal_denial_cannot_replace_native_report(monkeypatch, caplog, returncode):
    monkeypatch.setattr(worker.platform, 'system', lambda: 'Darwin')
    def denied(*args): raise PermissionError(1, 'Operation not permitted')
    monkeypatch.setattr(worker.os, 'killpg', denied)
    worker._signal_worker(SimpleNamespace(pid=37, poll=lambda:returncode), force=True)
    assert 'Exited browser worker group cleanup denied' in caplog.text


def test_live_worker_signal_denial_is_not_treated_as_verified_shutdown(monkeypatch):
    monkeypatch.setattr(worker.platform, 'system', lambda: 'Darwin')
    def denied(*args): raise PermissionError(1, 'Operation not permitted')
    monkeypatch.setattr(worker.os, 'killpg', denied)
    with pytest.raises(PermissionError):
        worker._signal_worker(SimpleNamespace(pid=37, poll=lambda:None))


REPORT = {'report_status': 'completed', 'observations': [{'label': 'Fare', 'value': '$37'}]}
SAVED = {'report_status': 'partial', 'observations': [{'label': 'Fare', 'value': '$37'}], 'blocker': 'Stopped early.'}


def _run_worker(tmp_path, monkeypatch, body):
    """Run a real child process in place of the worker, with the real parent around it."""
    monkeypatch.setenv('NULLION_HOME', str(tmp_path / 'home'))
    child = tmp_path / 'child'
    child.write_text('#!' + sys.executable + '\n' + textwrap.dedent('''
        import json, os, sys, time
        from pathlib import Path
        job = json.loads(Path(sys.argv[-2]).read_text())
        def publish(path, value):
            temporary = Path(str(path) + '.new'); temporary.write_text(json.dumps(value)); os.replace(temporary, path)
        REPORT, SAVED = {report!r}, {saved!r}
    ''').format(report=REPORT, saved=SAVED) + textwrap.dedent(body))
    child.chmod(0o700)
    task = BrowserTask(url='https://example.com/', task='表示価格', user_objective='表示価格')
    return worker.run_isolated_browser_task(task, client=SimpleNamespace(model='fixture'), principal_id='test',
        policy=BrowserPolicy(), timeout=5, python=str(child))


def test_signal_refused_while_the_worker_is_exiting_keeps_the_finished_report(tmp_path, monkeypatch, caplog):
    pids = []
    def refused(pid, _signal):
        pids.append(pid)
        raise PermissionError(1, 'Operation not permitted')
    monkeypatch.setattr(worker.os, 'killpg', refused)
    result = _run_worker(tmp_path, monkeypatch, '''
        publish(sys.argv[-1], REPORT)
        time.sleep(1)
    ''')
    assert result['report_status'] == 'completed' and result['observations'] == REPORT['observations']
    # Refused once while it was still running, then the group is signalled again after it left.
    assert len(pids) == 2 and 'Browser worker signal failed' in caplog.text
    with pytest.raises(ProcessLookupError):
        os.kill(pids[0], 0)


def test_worker_that_ignores_the_first_signal_is_still_killed():
    child = subprocess.Popen([sys.executable, '-c', 'import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN);'
        'print("ready", flush=True); time.sleep(60)'], stdout=subprocess.PIPE, start_new_session=True)
    child.stdout.readline()
    worker._stop_worker(child)
    child.stdout.close()
    assert child.returncode == -signal.SIGKILL


@pytest.mark.parametrize('ending', [
    'os._exit(7)',
    "publish(sys.argv[-1], {'worker_error': {'type': 'ValueError', 'message': 'late failure'}})",
    "Path(sys.argv[-1]).write_text('[]')",
])
def test_findings_saved_before_a_late_failure_are_returned(tmp_path, monkeypatch, ending):
    result = _run_worker(tmp_path, monkeypatch, "publish(job['findings_path'], SAVED)\n" + ending)
    assert result['report_status'] == 'partial' and result['observations'] == SAVED['observations']
    assert result['failure_reason'] == 'browser_interaction_interrupted'


@pytest.mark.parametrize('saved', ['', "publish(job['findings_path'], {**SAVED, 'observations': []})\n",
    "publish(job['findings_path'], {**SAVED, 'observations': [{'value': 'x', 'evidence_kind': 'source_blocker'}]})\n"])
def test_failure_without_findings_is_still_a_failure(tmp_path, monkeypatch, saved):
    with pytest.raises(RuntimeError):
        _run_worker(tmp_path, monkeypatch, saved + 'os._exit(7)')


def test_cancelled_task_stays_cancelled_even_with_saved_findings(tmp_path, monkeypatch):
    monkeypatch.setattr('nullion.tools.tool_execution_cancelled', lambda: True)
    with pytest.raises(InterruptedError):
        _run_worker(tmp_path, monkeypatch, "publish(job['findings_path'], SAVED)\ntime.sleep(30)")


def test_cancel_that_arrives_while_the_failure_is_handled_still_cancels(tmp_path, monkeypatch):
    read, late = worker._saved_findings, []
    def reading(path):
        late.append(True)
        return read(path)
    monkeypatch.setattr(worker, '_saved_findings', reading)
    monkeypatch.setattr('nullion.tools.tool_execution_cancelled', lambda: bool(late))
    with pytest.raises(InterruptedError):
        _run_worker(tmp_path, monkeypatch, "publish(job['findings_path'], SAVED)\nos._exit(7)")


def _tool_result(tmp_path, monkeypatch, ending, saved=SAVED, flow_context=None):
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    monkeypatch.setattr(adapter, 'browser_use_python', lambda: 'child')
    run = worker.run_isolated_browser_task
    child = tmp_path / 'child'
    child.write_text('#!' + sys.executable + '\nimport json, os, sys\nfrom pathlib import Path\n'
        'job = json.loads(Path(sys.argv[-2]).read_text())\n'
        f"Path(job['findings_path']).write_text({json.dumps(json.dumps(saved))})\n" + ending)
    child.chmod(0o700)
    monkeypatch.setenv('NULLION_HOME', str(tmp_path / 'home'))
    monkeypatch.setattr(worker, 'run_isolated_browser_task',
        lambda task, **kwargs: run(task, **{**kwargs, 'python': str(child)}))
    handle = adapter.browser_task_handler(lambda: SimpleNamespace(model='fixture'), BrowserPolicy())
    return handle(ToolInvocation('call', 'browser_run_task', 'test',
        {'url': 'https://example.com/', 'task': '表示価格'}, flow_context=flow_context or {}))


def test_full_disk_is_reported_together_with_the_saved_findings(tmp_path, monkeypatch):
    result = _tool_result(tmp_path, monkeypatch, "Path(sys.argv[-1]).write_text(json.dumps("
        "{'worker_error': {'type': 'OSError', 'message': 'full', 'reason': 'storage_exhausted'}}))")
    assert result.output['observations'] == SAVED['observations'] and result.output['report_status'] == 'partial'
    assert result.output['reason'] == result.output['failure_reason'] == 'storage_exhausted'
    assert result.output['requires_operator_action'] is True and 'storage is full' in result.output['blocker']


def test_a_removed_screenshot_does_not_lose_the_saved_findings(tmp_path, monkeypatch):
    saved = {**SAVED, 'artifact_paths': [str(tmp_path / 'removed.png')]}
    result = _tool_result(tmp_path, monkeypatch, 'os._exit(7)', saved, {
        'requested_artifact_extensions': ['.png'], 'source_artifact_delivery_requested': True})
    assert result.status == 'completed' and result.output['observations'] == SAVED['observations']
    assert result.output['artifact_paths'] == result.output['artifact_descriptors'] == []


def test_saving_findings_changes_nothing_in_the_running_task(tmp_path):
    evidence = PageEvidence('test', BrowserPolicy())
    unused = tmp_path / 'unused.png'
    unused.write_bytes(b'image')
    for number, path in enumerate([str(unused), None]):
        evidence.pages.append({'source_id': number, 'url': 'https://example.com/', 'title': '', 'path': path,
            'captured_at': 'now', 'visible_text': '合計 $37', 'text': '', 'text_lines': ['合計 $37'],
            'controls': [], 'frames': []})
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', unknowns=[],
        observations=[{'label': '合計', 'value': '$37', 'quote': '合計 $37', 'source_id': 1}]))
    before = (evidence.goal_status, list(evidence.unknowns), list(evidence.last_rejections), len(evidence.observations))
    saved = evidence.findings_so_far(elapsed=1, steps=2)
    assert 'may have gone through' in saved['blocker']
    assert saved['report_status'] == 'partial' and saved['continuation'] is None
    assert [row['value'] for row in saved['observations']] == ['$37']
    assert before == (evidence.goal_status, evidence.unknowns, evidence.last_rejections, len(evidence.observations))
    assert unused.exists()
    assert evidence.result(error=None, elapsed=1, steps=2, done=True)['report_status'] == 'completed'
