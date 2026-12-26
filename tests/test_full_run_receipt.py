"""A push repeats the full run unless it passed on exactly the pushed files."""
import os
from pathlib import Path
import shutil
import subprocess
import time

import pytest

from scripts.full_run_receipt import RECEIPT, commit_files, runs_everything, working_files

ROOT = Path(__file__).resolve().parents[1]


def git(folder, *args):
    return subprocess.run(['git', '-C', str(folder), *args], check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def repo(tmp_path, monkeypatch):
    """A repository with the real hook. Its test run only notes that it ran."""
    for name in [n for n in os.environ if n.startswith(('GIT_', 'NULLION_'))]:
        monkeypatch.delenv(name)
    folder = tmp_path / 'repo'
    for name in ('.githooks/pre-push', 'scripts/test-affected.sh', 'scripts/full_run_receipt.py'):
        (folder / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / name, folder / name)
    (folder / 'scripts/e2e-docker.sh').write_text(
        '#!/bin/bash\necho "$NULLION_E2E_PYTEST_ARGS" >> "$RUNS"\neval "${DURING:-}"\nexit "${RESULT:-0}"\n')
    for name in ('.githooks/pre-push', 'scripts/test-affected.sh', 'scripts/e2e-docker.sh'):
        (folder / name).chmod(0o755)
    (folder / '.gitignore').write_text('.e2e-artifacts/\n__pycache__/\n')
    (folder / 'app.py').write_text('one\n')
    git(folder, 'init', '-q')
    git(folder, 'config', 'user.email', 'test@example.test')
    git(folder, 'config', 'user.name', 'Test')
    commit(folder)
    monkeypatch.setenv('RUNS', str(tmp_path / 'runs'))
    return folder


def commit(folder):
    git(folder, 'add', '-A')
    git(folder, 'commit', '-qm', 'change')


def full_run(folder, *args, **env):
    return subprocess.run(['bash', 'scripts/test-affected.sh', *(args or ('--all',))], cwd=folder,
                          env={**os.environ, **env}, capture_output=True, text=True).returncode


def push(folder, *commits, **env):
    """(exit code, whether the tests ran) of the pre-push hook."""
    runs = Path(os.environ['RUNS'])
    before = runs.read_text() if runs.exists() else ''
    lines = ''.join(f'refs/heads/x {c} refs/heads/x {"0" * 40}\n' for c in commits or [git(folder, 'rev-parse', 'HEAD')])
    done = subprocess.run(['bash', '.githooks/pre-push'], cwd=folder, input=lines, env={**os.environ, **env},
                          capture_output=True, text=True)
    return done.returncode, (runs.read_text() if runs.exists() else '') != before


def test_a_push_without_a_full_run_runs_everything_gently(repo):
    assert push(repo) == (0, True)
    assert Path(os.environ['RUNS']).read_text() == '--all --unit-lanes 2 --e2e-lanes 1\n'
    assert push(repo) == (0, False)
    (repo / 'app.py').write_text('two\n')
    commit(repo)
    assert push(repo, RESULT='1') == (1, True)


def test_a_run_before_the_commit_counts_for_the_same_files(repo):
    (repo / 'app.py').write_text('two\n')
    (repo / 'new.py').write_text('new\n')
    index = (repo / '.git/index').read_bytes()
    objects = sorted((repo / '.git/objects').rglob('*'))
    assert full_run(repo) == 0
    assert (repo / '.git/index').read_bytes() == index and sorted((repo / '.git/objects').rglob('*')) == objects
    assert push(repo)[1]  # The commit does not hold the tested files yet.
    commit(repo)
    git(repo, 'commit', '-q', '--amend', '-m', 'other words')
    assert push(repo) == (0, False)


@pytest.mark.parametrize('change', [
    lambda r: (r / 'app.py').write_text('two\n'), lambda r: (r / 'new.py').write_text(''),
    lambda r: (r / 'app.py').unlink(), lambda r: (r / 'app.py').rename(r / 'b.py'), lambda r: (r / 'app.py').chmod(0o755)])
def test_any_later_change_runs_everything_again(repo, change):
    assert full_run(repo) == 0
    change(repo)
    commit(repo)
    assert push(repo) == (0, True)


def test_a_file_that_was_tested_but_not_committed_runs_everything_again(repo):
    (repo / 'helper.py').write_text('needed\n')
    assert full_run(repo) == 0
    assert push(repo) == (0, True)


def test_every_pushed_commit_must_hold_the_tested_files(repo):
    old = git(repo, 'rev-parse', 'HEAD')
    (repo / 'app.py').write_text('two\n')
    commit(repo)
    assert full_run(repo) == 0
    new = git(repo, 'rev-parse', 'HEAD')
    assert push(repo, new) == (0, False)
    assert push(repo, new, old) == (0, True)
    assert push(repo, '0' * 40)[1]


@pytest.mark.parametrize('args, env', [
    (('--all',), {'RESULT': '1'}), (('--all',), {'RESULT': '130'}), ((), {}), (('--all', 'tests/test_a.py'), {}),
    (('--all', '--list'), {}), (('--all', '--lis'), {}), (('--quick', 'app.py'), {}), (('--all',), {'NULLION_RUN_E2E': '0'}),
    (('--all',), {'NULLION_E2E_SKIP_BUILD': '1'}),
    (('--all',), {'DURING': 'echo changed > app.py'})])
def test_only_a_complete_pass_on_unchanged_files_is_saved(repo, args, env):
    full_run(repo, *(args or ('--no-record',)), **env)
    assert not (repo / RECEIPT).exists()


def test_a_failed_test_takes_back_the_pass_and_a_stopped_run_does_not(repo):
    assert full_run(repo) == 0
    assert full_run(repo, RESULT='130') == 130 and (repo / RECEIPT).exists()
    assert full_run(repo, RESULT='1') == 1 and not (repo / RECEIPT).exists()


@pytest.mark.parametrize('text', ['', '{}', '[]', '{"schema": 1, "files": {}}', '{"schema": 0, "files": {"a": "b"}}'])
def test_an_unreadable_receipt_runs_everything(repo, text):
    (repo / RECEIPT).parent.mkdir()
    (repo / RECEIPT).write_text(text)
    assert push(repo) == (0, True)


def test_both_listings_agree_for_unusual_names(repo):
    (repo / 'a b\t"ü".txt').write_text('x\n')
    (repo / 'link').symlink_to('app.py')
    commit(repo)
    assert working_files(repo) == commit_files(repo, 'HEAD') and len(working_files(repo)) == 8


def test_a_change_in_the_same_moment_as_the_commit_is_seen(repo):
    index = repo / '.git/index'
    os.utime(repo / 'app.py', (1_700_000_000, 1_700_000_000))
    git(repo, 'config', 'core.trustctime', 'false')
    git(repo, 'update-index', '--refresh')
    # Same size and time as the committed file, and the index is no newer than the file.
    (repo / 'app.py').write_text('two\n')
    os.utime(repo / 'app.py', (1_700_000_000, 1_700_000_000))
    os.utime(index, (1_700_000_000, 1_700_000_000))
    assert working_files(repo)['app.py'] != commit_files(repo, 'HEAD')['app.py']


def test_options_that_keep_every_test_are_allowed():
    assert runs_everything(['--all', '--e2e-lanes=1', '--unit-lanes', '2'], {})
    assert not runs_everything(['--all', '--e2e-lanes'], {})


def test_a_stop_reaches_the_run(repo, tmp_path):
    env = {**os.environ, 'DURING': f'trap "touch {tmp_path}/stopped; exit 130" TERM; touch {tmp_path}/ready; '
                                   'for n in $(seq 100); do sleep .1; done'}
    process = subprocess.Popen(['bash', 'scripts/test-affected.sh', '--all'], cwd=repo, env=env)
    deadline = time.monotonic() + 20
    while not (tmp_path / 'ready').exists() and time.monotonic() < deadline:
        time.sleep(.05)
    process.terminate()
    assert process.wait(20) == 130 and (tmp_path / 'stopped').exists()
