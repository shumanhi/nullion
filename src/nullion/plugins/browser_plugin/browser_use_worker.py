"""Run Crawl4AI page reads or navigation in a cancellable child process.

The authenticated loopback bridge forwards model requests to the parent's
configured client.
"""
from __future__ import annotations

import asyncio
from contextlib import contextmanager
from contextvars import copy_context
import json
import logging
import os
import platform
import secrets
import site
import signal
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.request import Request, urlopen

logger = logging.getLogger(__name__)


def _signal_worker(process, *, force=False):
    if platform.system() == 'Windows':
        subprocess.run(['taskkill', '/PID', str(process.pid), '/T', '/F'],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, timeout=5)
    else:
        try:
            os.killpg(process.pid, signal.SIGKILL if force else signal.SIGTERM)
        except PermissionError:
            if process.poll() is None:
                raise
            # A denied group signal after the child exits is a cleanup issue,
            # not a failed browser task. Preserve its report and continue the
            # independent owned-tab ledger cleanup in the caller's finally.
            logger.warning('Exited browser worker group cleanup denied pid=%s', process.pid)


def _stop_worker(process):
    """Signal the worker's process group until the worker exits. The report is already decided, so a failure is only logged."""
    force = process.poll() is not None
    for _ in range(2):
        exited = process.poll() is not None
        # An exited Windows PID can be reused; taskkill cannot
        # identify its old descendants after the parent exits.
        if exited and platform.system() == 'Windows':
            return
        signalled = True
        try:
            _signal_worker(process, force=force)
        except ProcessLookupError:
            pass
        except Exception as failure:
            # macOS refuses the signal while a worker is still exiting.
            signalled = False
            logger.warning('Browser worker signal failed pid=%s error=%s', process.pid, type(failure).__name__)
        force = True
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            continue
        if signalled or exited:
            return
    if process.poll() is None:
        logger.error('Browser worker is still running pid=%s', process.pid)


def _saved_findings(path):
    """The findings the worker saved before it failed, or None when it had none."""
    try:
        saved = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    # What a blocked page says about itself is not a finding.
    if not isinstance(saved, dict) or not any(
            row.get('evidence_kind') != 'source_blocker' for row in saved.get('observations') or ()):
        return None
    # The worker may have removed screenshots after it saved this.
    saved['artifact_paths'] = [kept for kept in saved.get('artifact_paths') or () if Path(kept).is_file()]
    return saved


@contextmanager
def browser_model_bridge(client, *, progress_callback=None, max_tokens=8192, request_timeout=120,
                         max_requests=None):
    token = secrets.token_urlsafe(32)
    calls = 0
    lock = threading.Lock()
    caller_context = copy_context()

    def paid_call(**request):
        """The child process has no request to count in, so its calls are counted here."""
        from nullion.research_budget import count_browser_model_call

        started, response = time.monotonic(), None
        try:
            response = client.create(**request)
            return response
        finally:
            count_browser_model_call(started, response)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_POST(self):
            nonlocal calls
            if self.path not in {'/model', '/progress'} or self.headers.get('Authorization') != 'Bearer ' + token:
                self.send_error(403)
                return
            length = int(self.headers.get('Content-Length', 0))
            if not 0 < length < 16_000_000:
                self.send_error(413)
                return
            try:
                data = json.loads(self.rfile.read(length))
                if self.path == '/progress':
                    counts = {key: data.get(key) for key in ('pages_checked', 'findings_found')}
                    if not all(type(value) is int and 0 <= value <= 1_000_000 for value in counts.values()):
                        self.send_error(400)
                        return
                    from nullion.request_progress import SOURCE_ACTIVITY_PHASES
                    if isinstance(data.get('activity_phase'), str) and data['activity_phase'] in SOURCE_ACTIVITY_PHASES:
                        counts['activity_phase'] = data['activity_phase']
                    step = data.get('browser_step')
                    if (counts.get('activity_phase') == 'planning_browser_step'
                            and type(step) is int and 1 <= step <= 1000):
                        counts['browser_step'] = step
                        waiting = data.get('waiting_seconds')
                        if type(waiting) is int and 12 <= waiting <= 1000:
                            counts['waiting_seconds'] = waiting
                    if progress_callback is not None:
                        try:
                            progress_callback(counts)
                        except Exception:
                            logger.debug('Browser progress callback unavailable', exc_info=True)
                    self.send_response(204)
                    self.end_headers()
                    return
                if max_requests is not None:
                    with lock:
                        if calls >= max_requests:
                            self.send_error(429)
                            return
                        calls += 1
                result = caller_context.copy().run(paid_call, messages=data['messages'], tools=data.get('tools') or [],
                    system=data.get('system'), max_tokens=max_tokens, timeout=request_timeout)
                encoded = json.dumps(result, default=str).encode()
                self.send_response(200)
            except Exception:
                encoded = b'{"error":"Configured model request failed"}'
                self.send_response(502)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(encoded)))
            self.end_headers()
            try:
                self.wfile.write(encoded)
            except (BrokenPipeError, ConnectionResetError):
                pass

    bridge = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    # A cancelled worker can leave an external model request in flight.
    # Closing its bridge must not wait beyond the tool's own deadline.
    bridge.daemon_threads = True
    thread = threading.Thread(target=bridge.serve_forever, kwargs={'poll_interval': .05}, daemon=True)
    thread.start()
    try:
        yield {'model': str(getattr(client, 'model', 'configured-model')),
               'bridge_url': f'http://127.0.0.1:{bridge.server_port}/model', 'token': token}
    finally:
        bridge.shutdown()
        bridge.server_close()
        thread.join(timeout=2)


def run_isolated_browser_task(task, *, client, principal_id, policy, timeout, python=None, progress_callback=None, browser_mode="configured", browser_connection=None):
    from nullion.plugins.browser_plugin.browser_resources import browser_resource_directory, browser_temporary_root
    from nullion.plugins.browser_plugin.browser_config import nullion_runtime_home
    process = None
    result = None
    with browser_model_bridge(client, progress_callback=progress_callback) as bridge:
        with browser_resource_directory(nullion_runtime_home() / "browser-task-scratch") as scratch, browser_resource_directory(browser_temporary_root()) as sdk_temp:
            job = Path(scratch) / 'job.json'
            result_file = Path(scratch) / 'result.json'
            findings_file = Path(scratch) / 'findings.json'
            from uuid import uuid4
            tab_lease_path = nullion_runtime_home() / 'browser-tab-leases' / (uuid4().hex + '.json')
            from nullion.tools import tool_execution_owner
            job.write_text(json.dumps({'task': task.model_dump(), 'principal_id': principal_id, 'timeout': timeout, 'browser_mode': browser_mode, 'browser_connection': browser_connection, 'engine': 'crawl4ai',
                'owner': tool_execution_owner(),
                'fallback_site_packages': site.getsitepackages(), **bridge,
                'resource_lease': str(Path(scratch) / '.lease'),
                'tab_lease_path': str(tab_lease_path), 'findings_path': str(findings_file),
                'policy': {'allowed_domains': list(policy.allowed_domains), 'blocked_domains': list(policy.blocked_domains), 'block_private': policy.block_private}}, ensure_ascii=False))
            job.chmod(0o600)
            env = {key: value for key, value in os.environ.items() if key in {'PATH', 'HOME', 'TMPDIR', 'DISPLAY', 'XAUTHORITY', 'PLAYWRIGHT_BROWSERS_PATH', 'NULLION_HOME', 'NULLION_DATA_DIR', 'NULLION_CHECKPOINT_PATH'} or key.startswith(('NULLION_BROWSER_', 'NULLION_WORKSPACE_'))}
            env.update(TMPDIR=str(sdk_temp), TEMP=str(sdk_temp), TMP=str(sdk_temp), PYTHONPATH=str(Path(__file__).resolve().parents[3]), ANONYMIZED_TELEMETRY='false', PYTHONUNBUFFERED='1')
            env.pop('NULLION_BROWSER_WORKER_PYTHON', None)
            try:
                with (Path(scratch) / 'worker.log').open('wb') as log:
                    process = subprocess.Popen([python or sys.executable, str(Path(__file__).resolve()), str(job), str(result_file)], env=env, stdout=log, stderr=log, start_new_session=True)
                    from nullion.tools import tool_execution_cancelled
                    deadline = time.monotonic() + timeout + 25
                    published=None
                    while process.poll() is None:
                        if tool_execution_cancelled():
                            raise InterruptedError('Browser task was cancelled by its owning request')
                        if result_file.is_file():
                            try:published=json.loads(result_file.read_text())
                            except (OSError,ValueError):published=None
                            if isinstance(published,dict):break
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise subprocess.TimeoutExpired(process.args, timeout + 25)
                        try:
                            process.wait(timeout=min(.25, remaining))
                        except subprocess.TimeoutExpired:
                            pass
                # A worker can publish and exit between polls. Native report
                # publication and SDK shutdown are separate outcomes. Owner
                # cancellation wins even when the child has already exited.
                if tool_execution_cancelled():
                    raise InterruptedError('Browser task was cancelled by its owning request')
                if published is None and not result_file.is_file():
                    raise RuntimeError('Isolated browser worker failed before producing a report')
                result=published if published is not None else json.loads(result_file.read_text())
                if not isinstance(result,dict):raise RuntimeError('Invalid isolated browser report')
                if process.returncode not in (None,0):
                    logger.warning('Browser worker exited with code=%s after publishing its native report',process.returncode)
                if 'worker_error' in result:
                    if result['worker_error'].get('reason') == 'storage_exhausted':
                        import errno
                        raise OSError(errno.ENOSPC, 'Browser storage is full')
                    raise RuntimeError('Isolated browser worker: ' + result['worker_error']['type'] + ': ' + result['worker_error']['message'])
                logger.info('Adaptive browser worker report status=%s observations=%s rejected=%s elapsed_seconds=%s', result.get('report_status'), len(result.get('observations', [])), result.get('rejected_observations'), result.get('elapsed_seconds'))
                return result
            except InterruptedError:
                raise
            except Exception as failure:
                from nullion.tools import filesystem_error_metadata, tool_execution_cancelled
                result = _saved_findings(findings_file)
                if tool_execution_cancelled():
                    raise InterruptedError('Browser task was cancelled by its owning request') from failure
                if result is None:
                    raise
                cause = filesystem_error_metadata(failure, reason='browser_interaction_interrupted')
                result.update(cause, failure_reason=cause['reason'])
                if cause.get('requires_operator_action'):
                    result['blocker'] = f"{failure.strerror}. {result.get('blocker') or ''}".strip()
                logger.warning('Browser worker failed after saving findings error=%s observations=%s',
                               type(failure).__name__, len(result['observations']))
                return result
            finally:
                if process is not None:
                    _stop_worker(process)
                # The child may be killed before its finally block or SDK
                # shutdown completes. Its private target ledger survives it.
                from nullion.plugins.browser_plugin.browser_tab_lease import cleanup_worker_tab_lease
                from nullion.plugins.browser_plugin.browser_tools import _run
                try:
                    cleanup = _run(cleanup_worker_tab_lease(tab_lease_path), timeout_seconds=10)
                    if cleanup is not None and isinstance(result, dict):
                        result['browser_tab_cleanup'] = cleanup
                except Exception:
                    logger.warning('Worker tab cleanup remains pending', exc_info=True)
class BridgeModelClient:
    def __init__(self, job):
        self.model = job['model']
        self.url = job['bridge_url']
        self.token = job['token']

    def create(self, *, messages, tools, system, max_tokens, timeout):
        request = Request(self.url, data=json.dumps({'messages': messages, 'tools': tools, 'system': system}).encode(), headers={'Authorization': 'Bearer ' + self.token, 'Content-Type': 'application/json'})
        with urlopen(request, timeout=timeout + 5) as response:
            return json.load(response)

    def progress(self, counts):
        request = Request(self.url.rsplit('/', 1)[0] + '/progress', data=json.dumps(counts).encode(),
            headers={'Authorization': 'Bearer ' + self.token, 'Content-Type': 'application/json'})
        try:
            with urlopen(request, timeout=1):
                pass
        except Exception:
            # Optional progress can never fail the source lookup.
            pass


def _publish_worker_result(path,result):
    temporary=path.with_name(path.name+'.tmp')
    temporary.write_text(json.dumps(result,ensure_ascii=False))
    temporary.chmod(0o600)
    os.replace(temporary,path)


async def _next_line(timeout):
    """One line from standard input, or nothing once the parent has gone or the time is over."""
    loop = asyncio.get_running_loop()
    arrived = loop.create_future()

    def read():
        data = b''
        while not data.endswith(b'\n') and (part := os.read(0, 65536)):
            data += part
        try:
            loop.call_soon_threadsafe(lambda: arrived.done() or arrived.set_result(data))
        except RuntimeError:
            pass  # The wait is over and the loop is closed.

    threading.Thread(target=read, daemon=True).start()
    try:
        return await asyncio.wait_for(arrived, timeout)
    except TimeoutError:
        return b''


async def _prepared_page_reader(timeout):
    """Load what one page read needs, then wait for that read. It serves a single job, like any other worker."""
    import crawl4ai  # noqa: F401  Longer pages and listings use it.
    from playwright.async_api import async_playwright
    from portalocker import Lock, LOCK_SH

    from nullion.plugins.browser_plugin import browser_tools, crawl4ai_records  # noqa: F401
    from nullion.plugins.browser_plugin.public_page_reads import execute_public_page_reads

    async with async_playwright() as playwright:
        line = await _next_line(timeout)
        if not line.endswith(b'\n'):
            return
        paths = json.loads(line)
        job = json.loads(Path(paths['job']).read_text())
        with Lock(job['resource_lease'], mode='r+', flags=LOCK_SH, timeout=0):
            result_path = Path(paths['result'])
            result = await execute_public_page_reads(job, result_path, playwright=playwright)
            # A batch that opened its pages has published them already.
            if not result_path.is_file():
                _publish_worker_result(result_path, result)


async def _worker(job,result_path=None):
    if job.get('engine') == 'public_page_reads':
        from nullion.plugins.browser_plugin.public_page_reads import execute_public_page_reads
        return await execute_public_page_reads(job, result_path)
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask
    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    policy = BrowserPolicy()
    policy.allowed_domains = frozenset(job['policy']['allowed_domains'])
    policy.blocked_domains = frozenset(job['policy']['blocked_domains'])
    policy.block_private = job['policy']['block_private']
    try:
        client = BridgeModelClient(job)
        connection_args = {'browser_connection': job['browser_connection']} if job.get('browser_connection') is not None else {}
        result=await run_adaptive_browser_task(BrowserTask.model_validate(job['task']), client=client, principal_id=job['principal_id'], policy=policy, timeout=job['timeout'], progress_callback=client.progress, browser_mode=job.get("browser_mode", "configured"), tab_lease_path=job.get('tab_lease_path'),
            save_findings=lambda findings: _publish_worker_result(Path(job['findings_path']), findings), **connection_args)
    except Exception as exc:
        from nullion.tools import filesystem_error_metadata
        result={'worker_error':{'type':type(exc).__name__,'message':str(exc)[:300],
            **filesystem_error_metadata(exc,reason='browser_task_unavailable')}}
    # Publish before asyncio.run drains third-party background tasks. A
    # cancellation-resistant SDK cleanup cannot erase this native report.
    if result_path is not None:_publish_worker_result(result_path,result)
    return result


if __name__ == '__main__':
    if sys.argv[1] == '--prepared':
        sys.path.extend(path for path in json.loads(sys.argv[3]) if path not in sys.path)
        asyncio.run(_prepared_page_reader(float(sys.argv[2])))
        sys.exit()
    job = json.loads(Path(sys.argv[1]).read_text())
    # Prefer this worker's isolated dependencies; reuse app-only packages
    # from the parent environment only when they are absent here.
    sys.path.extend(path for path in job['fallback_site_packages'] if path not in sys.path)
    try:
        from portalocker import Lock, LOCK_SH
        with Lock(job["resource_lease"], mode="r+", flags=LOCK_SH, timeout=0):
            result = asyncio.run(_worker(job,Path(sys.argv[2])))
    except Exception as exc:
        from nullion.tools import filesystem_error_metadata
        result = {'worker_error': {'type': type(exc).__name__, 'message': str(exc)[:300], **filesystem_error_metadata(exc, reason='browser_task_unavailable')}}
    if not Path(sys.argv[2]).is_file():_publish_worker_result(Path(sys.argv[2]),result)
