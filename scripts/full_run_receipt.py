#!/usr/bin/env python3
"""Remember which files passed a full test run, so a push doesn't repeat the run.

`run` starts the tests. If every test ran and passed, it saves the name, mode and
content hash of each file. `accepts` reads the lines that Git gives a pre-push hook
and succeeds only if every pushed commit holds exactly those files. Anything that is
missing, unreadable or different means that the tests must run.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
RECEIPT = '.e2e-artifacts/full-run.json'
SCHEMA = 1


def git(root, *args, env=None):
    return subprocess.run(['git', '-C', str(root), *args], env=env, check=True, capture_output=True).stdout


def _entries(output):
    """{path: 'mode hash'} from `ls-files --stage` or `ls-tree`."""
    rows = (row.partition(b'\t') for row in output.split(b'\0') if row)
    return {os.fsdecode(name): f"{fields[0].decode()} {next(f for f in fields[1:] if len(f) >= 40).decode()}"
            for fields, name in ((left.split(), name) for left, _, name in rows)}


def working_files(root):
    """The files as they are now, with the hashes that a commit of all of them would have.

    Works on a copy of Git's index and keeps the new objects out of the repository.
    """
    index, objects = (Path(root, git(root, 'rev-parse', '--git-path', name).decode().strip()).resolve()
                      for name in ('index', 'objects'))
    with tempfile.TemporaryDirectory(prefix='nullion-receipt-') as folder:
        copy = Path(folder, 'index')
        if index.is_file():
            # Git needs the original time to notice a file that changed right after the index.
            shutil.copy2(index, copy)
        env = {**os.environ, 'GIT_INDEX_FILE': str(copy), 'GIT_OBJECT_DIRECTORY': folder,
               'GIT_ALTERNATE_OBJECT_DIRECTORIES': str(objects)}
        git(root, 'add', '--all', env=env)
        return _entries(git(root, 'ls-files', '--stage', '-z', env=env))


def commit_files(root, commit):
    return _entries(git(root, 'ls-tree', '-r', '-z', '--full-tree', commit))


def runs_everything(args, env):
    """Whether these options run every test. An unknown option counts as no."""
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False, exit_on_error=False)
    for flag in ('--all', '--no-record'):
        parser.add_argument(flag, action='store_true')
    for option in ('--unit-lanes', '--e2e-lanes', '--e2e-batch-seconds', '--maxfail'):
        parser.add_argument(option)
    try:
        known, unknown = parser.parse_known_args(args)
    except argparse.ArgumentError:
        return False
    return (known.all and not unknown and env.get('NULLION_RUN_E2E', '1') == '1'
            and not env.get('NULLION_APP_REPO') and not env.get('NULLION_E2E_IMAGE')
            and env.get('NULLION_E2E_SKIP_BUILD', '0') == '0')


def run(root, args, command):
    """Run the tests and return their exit code."""
    before = working_files(root) if runs_everything(args, os.environ) else None
    if before is None and '--all' in args:
        print('This run does not count as a full run for a push, because of its options or settings.', flush=True)
    child = subprocess.Popen(command)
    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(number, lambda received, _: child.send_signal(received))
    code = child.wait()
    if before is None:
        return code
    receipt = Path(root, RECEIPT)
    if code:
        # A failed test on the same files takes back an earlier pass. A stopped run doesn't.
        if code == 1 and saved_files(root) == before:
            receipt.unlink()
    elif working_files(root) != before:
        print('Files changed during the full run, so a push will run every test again.', flush=True)
    else:
        receipt.parent.mkdir(exist_ok=True)
        part = receipt.with_suffix(f'.{os.getpid()}.part')
        part.write_text(json.dumps({'schema': SCHEMA, 'files': before}))
        part.replace(receipt)
        print('Full run saved. A push of exactly these files will not repeat it.', flush=True)
    return code if code >= 0 else 128 - code


def saved_files(root):
    try:
        saved = json.loads(Path(root, RECEIPT).read_text())
        return saved['files'] if saved['schema'] == SCHEMA and isinstance(saved['files'], dict) else None
    except (OSError, ValueError, KeyError, TypeError):
        return None


def accepts(root, lines):
    """Whether every commit in these pre-push lines holds the files that passed."""
    commits = {fields[1] for line in lines.splitlines() if len(fields := line.split()) == 4 and fields[1].strip('0')}
    if not commits:
        return False
    if not (saved := saved_files(root)):
        print('No full run has passed yet for these files.', flush=True)
        return False
    for commit in commits:
        pushed = commit_files(root, commit)
        if changed := sorted(name for name in saved.keys() | pushed.keys() if saved.get(name) != pushed.get(name)):
            more = f' and {len(changed) - 5} more' if len(changed) > 5 else ''
            print(f"Changed since the last full run: {', '.join(changed[:5])}{more}.", flush=True)
            return False
    return True


def main(argv):
    if argv[:1] == ['run']:
        return run(ROOT, argv[1:], [str(ROOT / 'scripts/e2e-docker.sh')])
    if argv == ['accepts']:
        return 0 if accepts(ROOT, sys.stdin.read()) else 1
    print('usage: full_run_receipt.py run [test options] | accepts', file=sys.stderr)
    return 2


if __name__ == '__main__':
    raise SystemExit(main(sys.argv[1:]))
