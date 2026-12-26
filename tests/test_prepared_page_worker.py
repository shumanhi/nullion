"""The worker for the next batch of pages loads while the current one is read."""
import asyncio
import json
import os
import sys
import time
from pathlib import Path

import pytest

from nullion.plugins.browser_plugin import browser_use_adapter, browser_use_worker, public_page_reads
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_reads import PageReadBatch

pytestmark = pytest.mark.asyncio
URL = 'https://example.com/notice'


@pytest.fixture(autouse=True)
def separate_home(monkeypatch, tmp_path):
    monkeypatch.setenv('NULLION_HOME', str(tmp_path / 'home'))
    monkeypatch.setattr(public_page_reads, '_PREPARED_WORKERS', [])


def read(**changes):
    batch = PageReadBatch.model_validate({'pages': [{'url': URL, 'read_kind': 'text'}]})
    return public_page_reads.run_page_read_worker('http://127.0.0.1:9', BrowserPolicy(), batch, **{
        'principal_id': 'fixture', 'on_progress': lambda **_: None, 'parent_session': 'fixture',
        'reused_pages': {}, 'budget': 20, **changes})


def fake_worker(tmp_path, prepared):
    """A worker that answers any job. `prepared` is what it does when it is started ahead of one."""
    path, log = tmp_path / 'worker', tmp_path / 'started'
    path.write_text(f'''#!{sys.executable}
import json, os, pathlib, sys
def answer(result):
    result = pathlib.Path(result)
    page = {{"status": "completed", "requested_url": {URL!r}, "answered_by": os.getpid()}}
    result.with_suffix(".part").write_text(json.dumps({{"batch_result": [[page], [], []]}}))
    os.replace(result.with_suffix(".part"), result)
ahead = "--prepared" in sys.argv
with open({str(log)!r}, "a") as log: log.write(f"{{os.getpid()}} {{'prepared' if ahead else 'new'}}\\n")
if ahead:
    {prepared}
else:
    answer(sys.argv[-1])
''')
    path.chmod(0o700)
    return path, log


async def settled():
    if closing := set(public_page_reads._CLOSING_WORKERS):
        await asyncio.wait(closing, timeout=10)


async def close_prepared():
    for worker in list(public_page_reads._PREPARED_WORKERS):
        worker.process.stdin.close()
        await asyncio.wait_for(worker.released, 20)
    assert not public_page_reads._PREPARED_WORKERS


TAKES_THE_JOB = 'line = sys.stdin.readline(); line and answer(json.loads(line)["result"])'


async def test_the_next_batch_uses_the_worker_that_was_loaded_during_this_one(monkeypatch, tmp_path):
    worker, log = fake_worker(tmp_path, TAKES_THE_JOB)
    monkeypatch.setattr(browser_use_adapter, 'browser_use_python', lambda: str(worker))
    (first,), _, _ = await read()
    await settled()
    (second,), _, _ = await read()
    await settled()
    rows = [line.split() for line in log.read_text().splitlines()]
    # One new worker in all. The second batch went to the one that was ready, and a third is ready now.
    assert rows[0] == [str(first['answered_by']), 'new']
    assert rows[1] == [str(second['answered_by']), 'prepared']
    assert [kind for _, kind in rows].count('new') == 1 and len(public_page_reads._PREPARED_WORKERS) == 1
    await close_prepared()
    # Neither leaves a folder of its own behind.
    assert not [*(tmp_path / 'home').rglob('run-*')]


@pytest.mark.parametrize('case', ['ended', 'ended after the job', 'other settings', 'too old'])
async def test_a_prepared_worker_that_does_not_fit_costs_no_page(monkeypatch, tmp_path, case):
    prepared = {'ended': 'sys.exit(3)', 'ended after the job': 'sys.stdin.readline(); sys.exit(3)'}.get(case, TAKES_THE_JOB)
    worker, log = fake_worker(tmp_path, prepared)
    monkeypatch.setattr(browser_use_adapter, 'browser_use_python', lambda: str(worker))
    await read()
    await settled()
    if case == 'other settings':
        monkeypatch.setenv('NULLION_BROWSER_FIXTURE', 'changed')
    if case == 'too old':
        public_page_reads._PREPARED_WORKERS[0].usable_until = time.monotonic() - 1
    if case == 'ended':
        while public_page_reads._PREPARED_WORKERS:
            await asyncio.sleep(.02)
    (page,), _, _ = await read()
    assert page['status'] == 'completed'
    kinds = dict(line.split() for line in log.read_text().splitlines())
    assert kinds[str(page['answered_by'])] == 'new'
    await settled()
    await close_prepared()


async def test_two_questions_at_once_load_one_worker(monkeypatch, tmp_path):
    worker, log = fake_worker(tmp_path, TAKES_THE_JOB)
    started = []
    create = asyncio.create_subprocess_exec

    async def counted(*args, **kwargs):
        started.append(args)
        return await create(*args, **kwargs)

    monkeypatch.setattr(asyncio, 'create_subprocess_exec', counted)
    settings = (str(worker), browser_use_worker.__file__, dict(os.environ))
    await asyncio.gather(*(public_page_reads._prepare_worker(*settings) for _ in range(3)))
    assert len(started) == 1 and len(public_page_reads._PREPARED_WORKERS) == 1
    await close_prepared()
    # A failed start does not block the next one.
    monkeypatch.setattr(asyncio, 'create_subprocess_exec', create)
    await public_page_reads._prepare_worker(str(tmp_path / 'missing'), *settings[1:])
    assert not public_page_reads._PREPARED_WORKERS
    await public_page_reads._prepare_worker(*settings)
    assert len(public_page_reads._PREPARED_WORKERS) == 1
    await close_prepared()


async def test_a_job_that_began_is_never_started_again(monkeypatch, tmp_path):
    begins = ('result = pathlib.Path(json.loads(sys.stdin.readline() or "{\\"result\\": \\"/dev/null/x\\"}")["result"]); '
              'result.parent.is_dir() and result.with_name("phase.json").write_text(\'{"phase": "page_capture"}\'); sys.exit(3)')
    worker, log = fake_worker(tmp_path, begins)
    monkeypatch.setattr(browser_use_adapter, 'browser_use_python', lambda: str(worker))
    await read()
    await settled()
    (page,), _, _ = await read()
    assert (page['failure_reason'], page['browser_read_phase']) == ('browser_read_worker_failed', 'page_capture')
    assert log.read_text().count('new') == 1
    await settled()
    await close_prepared()


async def test_the_real_worker_waits_for_one_job_and_ends_without_one(monkeypatch, tmp_path):
    """The real program takes a job over its pipe. No browser is there, so it reports the connection."""
    python, script = sys.executable, browser_use_worker.__file__
    env = {**os.environ, 'PYTHONPATH': str(Path(script).parents[3])}
    await public_page_reads._prepare_worker(python, script, env)
    worker, = public_page_reads._PREPARED_WORKERS
    # A second one is never loaded beside it.
    await public_page_reads._prepare_worker(python, script, env)
    assert public_page_reads._PREPARED_WORKERS == [worker]
    scratch = tmp_path / 'scratch'
    scratch.mkdir()
    (scratch / '.lease').touch()
    now = time.monotonic()
    (scratch / 'job.json').write_text(json.dumps({
        'engine': 'public_page_reads', 'endpoint': 'http://127.0.0.1:9', 'principal_id': 'fixture',
        'batch': {'pages': [{'url': URL, 'read_kind': 'text'}]}, 'batch_execution': {'reused_pages': {}, 'budget': 5},
        'listing_model': None, 'policy': {'allowed_domains': [], 'blocked_domains': [], 'block_private': True},
        'requested_at': now, 'capture_deadline': now + 20, 'tab_lease_path': str(scratch / 'tabs.json'),
        'resource_lease': str(scratch / '.lease'), 'fallback_site_packages': []}))
    process = await public_page_reads._take_prepared_worker(
        (python, script, env), scratch / 'job.json', scratch / 'result.json')
    assert process is worker.process and not public_page_reads._PREPARED_WORKERS
    await asyncio.wait_for(process.wait(), 40)
    (page,), _, _ = json.loads((scratch / 'result.json').read_text())['batch_result']
    assert (page['failure_reason'], page['browser_read_phase']) == ('browser_read_connection_unavailable', 'cdp_attach')
    # Unused, it ends when its time is over.
    monkeypatch.setattr(public_page_reads, 'PREPARED_WORKER_SECONDS', .1)
    await public_page_reads._prepare_worker(python, script, env)
    unused, = public_page_reads._PREPARED_WORKERS
    await asyncio.wait_for(unused.released, 40)
    assert unused.process.returncode == 0 and not public_page_reads._PREPARED_WORKERS
