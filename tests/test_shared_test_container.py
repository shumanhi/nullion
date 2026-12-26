"""Test runs share one container without leaving files or processes behind."""
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tarfile
import time
from uuid import uuid4

import pytest

ROOT = Path(__file__).resolve().parents[1]
linux_only = pytest.mark.skipif(not Path('/proc/self/environ').exists(), reason='needs /proc, as in the container')

FAKE_DOCKER = '''#!/usr/bin/env python3
import io, json, os, sys, tarfile
from pathlib import Path
state = json.loads(Path(os.environ['FAKE_DOCKER_STATE']).read_text())
with open(os.environ['FAKE_DOCKER_STATE'] + '.log', 'a') as log:
    log.write(json.dumps(sys.argv[1:]) + '\\n')
command = sys.argv[1]
if command == 'ps':
    print('\\n'.join(state))
elif command == 'inspect':
    print(state[sys.argv[-1]]['outputs'])
elif command == 'cp':
    name, path = sys.argv[2].split(':')
    text = state[name].get(path.removeprefix('/tmp/warm-install/'))
    if text is None: sys.exit(1)
    member = tarfile.TarInfo('file'); member.size = len(text.encode())
    with tarfile.open(fileobj=sys.stdout.buffer, mode='w|') as archive:
        archive.addfile(member, io.BytesIO(text.encode()))
elif command == 'exec':
    sent = tarfile.open(fileobj=sys.stdin.buffer, mode='r|')
    Path(os.environ['FAKE_DOCKER_STATE'] + '.sent').write_text(json.dumps(sent.getnames()))
    sys.exit(7)
'''


@pytest.fixture
def checkout(tmp_path):
    repo = tmp_path / 'repo'
    for folder in ('scripts', 'docker', '.e2e-artifacts'):
        (repo / folder).mkdir(parents=True)
    for name in ('e2e-docker.sh', 'run-in-shared-container.sh'):
        shutil.copy(ROOT / 'scripts' / name, repo / 'scripts' / name)
    (repo / 'pyproject.toml').write_text('packages = 1\n')
    (repo / 'docker/e2e.Dockerfile').write_text('FROM base\n')
    (repo / '.gitignore').write_text('.e2e-artifacts/\nprivate.env\n')
    git = ['git', '-c', 'user.name=t', '-c', 'user.email=t@example.test', '-C', str(repo)]
    subprocess.run([*git, 'init', '-q'], check=True)
    subprocess.run([*git, 'add', '-A'], check=True)
    subprocess.run([*git, 'commit', '-qm', 'x'], check=True)
    # Work that is not committed is what a developer wants to test.
    (repo / 'new_work.py').write_text('x = 1\n')
    (repo / 'private.env').write_text('SECRET=1\n')
    return repo


def launch(repo, tmp_path, containers, **settings):
    binary = tmp_path / 'bin'
    binary.mkdir(exist_ok=True)
    (binary / 'docker').write_text(FAKE_DOCKER)
    (binary / 'docker').chmod(0o755)
    state = tmp_path / 'state.json'
    state.write_text(json.dumps(containers))
    env = {k: v for k, v in os.environ.items() if not k.startswith(('NULLION_', 'GIT_'))}
    env |= {'PATH': f'{binary}{os.pathsep}{env["PATH"]}', 'FAKE_DOCKER_STATE': str(state), **settings}
    result = subprocess.run(['bash', str(repo / 'scripts/e2e-docker.sh'), 'tests/a.py'], env=env,
                            capture_output=True, text=True, timeout=60)
    calls = [json.loads(line) for line in Path(f'{state}.log').read_text().splitlines()]
    return result, calls, Path(f'{state}.sent')


def prepared(repo, **changes):
    return {'outputs': str((repo / '.e2e-artifacts').resolve()), 'pyproject.toml': 'packages = 1\n',
            'docker/e2e.Dockerfile': 'FROM base\n', **changes}


def test_a_matching_container_is_reused_with_the_current_files(checkout, tmp_path):
    result, calls, sent = launch(checkout, tmp_path, {
        'other-packages': prepared(checkout, **{'pyproject.toml': 'packages = 2\n'}),
        'other-checkout': prepared(checkout, outputs='/elsewhere'),
        'ready': prepared(checkout)})
    assert result.returncode == 7, result.stderr  # The run's own result.
    assert ['start', 'ready'] in calls
    run = next(call for call in calls if call[0] == 'exec')
    assert 'ready' in run and run[-1].startswith('/tmp/nr.')
    assert not any(call[0] == 'compose' and call[1] != 'version' for call in calls)
    names = json.loads(sent.read_text())
    assert 'new_work.py' in names and 'private.env' not in names


@pytest.mark.parametrize('change', [
    {'pyproject.toml': 'packages = 2\n'}, {'docker/e2e.Dockerfile': 'FROM newer\n'},
    {'pyproject.toml': None}, {'outputs': '/elsewhere'}])
def test_a_container_that_does_not_match_is_never_used(checkout, tmp_path, change):
    result, calls, _ = launch(checkout, tmp_path, {'stale': prepared(checkout, **change)})
    assert result.returncode == 0, result.stderr
    assert not any(call[0] in ('exec', 'start', 'rm') for call in calls)
    assert [call[3] for call in calls if call[0] == 'compose' and call[1] == '-f'] == ['build', 'run']
    assert any('--rm' in call for call in calls)


def test_a_fresh_container_can_be_requested(checkout, tmp_path):
    result, calls, _ = launch(checkout, tmp_path, {'ready': prepared(checkout)}, NULLION_E2E_FRESH_CONTAINER='1')
    assert result.returncode == 0, result.stderr
    assert not any(call[0] == 'exec' for call in calls)


def source(script):
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode='w') as archive:
        for name, text in {'pyproject.toml': 'packages = 1\n', 'scripts/run-container-tests.sh': script,
                           'scripts/container_run_folder.py':
                               (ROOT / 'scripts/container_run_folder.py').read_text()}.items():
            member = tarfile.TarInfo(name)
            member.size = len(text.encode())
            archive.addfile(member, io.BytesIO(text.encode()))
    return data.getvalue()


@pytest.fixture
def place(tmp_path):
    base = Path('/tmp') / f'share-{uuid4().hex[:8]}'
    for folder in ('installed', 'outputs'):
        (base / folder).mkdir(parents=True)
    (base / 'installed/pyproject.toml').write_text('packages = 1\n')
    yield base
    shutil.rmtree(base, ignore_errors=True)


def start(base, script, run='nr.one'):
    process = subprocess.Popen(
        ['bash', str(ROOT / 'scripts/run-in-shared-container.sh'), str(base / run)], stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True,
        env={**os.environ, 'NULLION_WARM_INSTALL': str(base / 'installed'),
             'NULLION_TEST_OUTPUTS': str(base / 'outputs')})
    process.stdin.write(source(script))
    process.stdin.close()
    return process


def wait_for(check, seconds=30):
    deadline = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < deadline, 'timed out'
        time.sleep(.05)


def alive(pid):
    try:
        return Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()[0] != 'Z'
    except OSError:
        return False


LEAVES_THINGS = '''
echo "$HOME $TMPDIR $NULLION_HOME" > "$NULLION_TEST_OUTPUTS/$1where"
mktemp > "$NULLION_TEST_OUTPUTS/file"
setsid sleep 300 > /dev/null 2>&1 < /dev/null &
echo $! > "$NULLION_TEST_OUTPUTS/pid"
'''


@linux_only
@pytest.mark.parametrize('code', [0, 3])
def test_a_finished_or_failed_run_leaves_no_file_or_process(place, code):
    process = start(place, LEAVES_THINGS + f'exit {code}\n')
    output = process.stdout.read().decode()
    assert process.wait(60) == code, output
    run = str(place / 'nr.one')
    assert all(p.startswith(run + '/') for p in (place / 'outputs/where').read_text().split())
    assert (place / 'outputs/file').read_text().startswith(run + '/')
    assert not alive(int((place / 'outputs/pid').read_text()))
    assert sorted(p.name for p in place.iterdir()) == ['installed', 'outputs']


@linux_only
def test_a_stopped_run_cleans_up_at_once(place):
    process = start(place, LEAVES_THINGS + 'sleep 300\n')
    wait_for(lambda: (place / 'outputs/pid').exists() and (place / 'outputs/pid').read_text().strip())
    # The same request the launcher sends when someone stops it.
    os.kill(int((place / 'nr.one.lock').read_text()), signal.SIGTERM)
    assert process.wait(30) == 130
    assert not alive(int((place / 'outputs/pid').read_text()))
    assert sorted(p.name for p in place.iterdir()) == ['installed', 'outputs']


@linux_only
def test_the_next_run_clears_a_killed_run_but_not_a_working_one(place):
    waits = 'touch "$NULLION_TEST_OUTPUTS/$(basename "$(dirname "$HOME")")"; sleep 300\n'
    killed, working = start(place, waits, 'nr.killed'), start(place, waits, 'nr.working')
    wait_for(lambda: {'nr.killed', 'nr.working'} <= {p.name for p in (place / 'outputs').iterdir()})
    killed.kill()
    killed.wait()
    assert (place / 'nr.killed').is_dir()
    third = start(place, 'exit 0\n', 'nr.third')
    output = third.stdout.read().decode()
    assert third.wait(60) == 0, output
    assert not (place / 'nr.killed').exists() and not (place / 'nr.killed.lock').exists()
    assert working.poll() is None and (place / 'nr.working/home').is_dir()
    os.kill(int((place / 'nr.working.lock').read_text()), signal.SIGTERM)
    assert working.wait(30) == 130


@pytest.fixture
def folders(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    from scripts import container_run_folder

    if not Path('/proc/self/environ').exists():
        monkeypatch.setattr(container_run_folder, 'members', lambda folder: [])
    return container_run_folder


def test_only_old_leftovers_are_cleared(folders, tmp_path):
    old, new, other = (tmp_path / n for n in ('nullion-browser-a', 'nullion-browser-b', 'someone-elses-work'))
    for folder in (old, new, other):
        folder.mkdir()
    old_lock, new_lock = tmp_path / 'nr.old.lock', tmp_path / 'nr.new.lock'
    old_lock.touch(), new_lock.touch()
    for path in (old, other, old_lock):
        os.utime(path, (1, 1))
    folders.sweep(tmp_path)
    assert not old.exists() and not old_lock.exists()
    assert new.is_dir() and other.is_dir() and new_lock.exists()


def test_a_leftover_that_cannot_be_removed_never_stops_a_new_run(folders, tmp_path, monkeypatch, capsys):
    for name in ('nr.stuck', 'nr.zfine'):
        (tmp_path / name).mkdir()
    remove = shutil.rmtree
    monkeypatch.setattr(folders.shutil, 'rmtree', lambda path, **options:
                        None if Path(path).name == 'nr.stuck' else remove(path, **options))
    folders.sweep(tmp_path)
    assert (tmp_path / 'nr.stuck').is_dir() and not (tmp_path / 'nr.zfine').exists()
    assert 'nr.stuck' in capsys.readouterr().err
    # A run that cannot delete its own folder still says so.
    with pytest.raises(OSError):
        folders.close(tmp_path / 'nr.stuck')


@linux_only
def test_a_run_is_not_mistaken_for_one_with_a_longer_name(folders, tmp_path):
    names = ('nr.a', 'nr.ab')
    jobs = []
    for name in names:
        (tmp_path / name).mkdir()
        jobs.append(subprocess.Popen(['sleep', '60'], env={**os.environ, 'TMPDIR': str(tmp_path / name)}))
    try:
        assert folders.members(tmp_path / 'nr.a') == [jobs[0].pid]
    finally:
        for job in jobs:
            job.kill()
            job.wait()


def test_an_early_stop_is_repeated_until_the_run_hears_it(checkout, tmp_path):
    """The run starts a moment after the stop, as when the source is still being sent."""
    binary = tmp_path / 'bin'
    binary.mkdir()
    (binary / 'docker').write_text(f"""#!/bin/bash
case "$*" in
  *"kill -TERM"*) [ -f {tmp_path}/ready ] || exit 1; touch {tmp_path}/stopped ;;
  *" -i "*) cat > /dev/null; touch {tmp_path}/started; sleep 1; touch {tmp_path}/ready
     for n in $(seq 200); do [ -f {tmp_path}/stopped ] && exit 130; sleep .1; done ;;
esac
""")
    (binary / 'docker').chmod(0o755)
    env = {k: v for k, v in os.environ.items() if not k.startswith(('NULLION_', 'GIT_'))}
    env |= {'PATH': f'{binary}{os.pathsep}{env["PATH"]}', 'NULLION_E2E_WARM_CONTAINER': 'ready', 'NULLION_TEST_LANES': '1'}
    process = subprocess.Popen(['bash', str(checkout / 'scripts/e2e-docker.sh')], env=env, stdout=subprocess.DEVNULL)
    wait_for((tmp_path / 'started').exists)
    started = time.monotonic()
    process.terminate()
    assert process.wait(30) == 130
    assert time.monotonic() - started < 10


def test_two_runs_that_save_at_once_keep_both_results(tmp_path):
    names = [f'tests/test_{n}.py::case' for n in range(12)]
    code = ('import json,sys;from pathlib import Path;from scripts.run_test_lanes import save_seconds;'
            'save_seconds(Path(sys.argv[1]),Path(sys.argv[2]))')
    jobs = []
    for number, name in enumerate(names):
        evidence = tmp_path / str(number)
        evidence.mkdir()
        (evidence / 'a-seconds.json').write_text(json.dumps({name: number}))
        jobs.append(subprocess.Popen([sys.executable, '-c', code, str(tmp_path / 's.json.gz'), str(evidence)], cwd=ROOT))
    assert [job.wait(60) for job in jobs] == [0] * len(jobs)
    from scripts.run_test_lanes import read_seconds
    assert read_seconds(tmp_path / 's.json.gz') == {name: number for number, name in enumerate(names)}
