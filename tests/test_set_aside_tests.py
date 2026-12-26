"""The list of old tests that are skipped stays true, and every run says how many there are."""
import ast
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from scripts import set_aside_tests

ROOT = Path(__file__).resolve().parents[1]


def test_every_listed_test_exists_and_has_a_reason():
    listed = set_aside_tests.load(ROOT)
    for name, tests in listed['tests'].items():
        tree = ast.parse((ROOT / name).read_text(encoding='utf-8'))
        written = {node.name for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
        # A class of cases can be made by a call, so it has no definition of its own.
        written |= {target.id for node in ast.walk(tree) if isinstance(node, ast.Assign) for target in node.targets
                    if isinstance(target, ast.Name)} | {node.name for node in ast.walk(tree) if isinstance(node, ast.ClassDef)}
        assert not {test.split('[')[0] for test in tests} - written, name
        assert all(set_aside_tests.reason(listed, mark) for mark in tests.values())


def listed(root, **tests):
    (root / 'tests').mkdir(exist_ok=True)
    (root / set_aside_tests.LIST).write_text(json.dumps({
        'groups': {'store': 'the store is gone.', 'not-sorted': 'it fails on a check.'}, 'faults': {'date': 'a wrong date is confirmed.'},
        'tests': {f'tests/{name}.py': marks for name, marks in tests.items()}}))


def test_the_total_names_the_unsorted_ones_and_is_silent_when_they_run(tmp_path, monkeypatch):
    monkeypatch.delenv('NULLION_RUN_SET_ASIDE', raising=False)
    listed(tmp_path, test_a={'test_x': 'store', 'test_y': 'not-sorted+date'}, test_b={'test_z': 'store'})
    line = set_aside_tests.total(tmp_path, ['tests/test_a.py', 'tests/test_c.py'])
    assert '2 old tests. 1 call code that is gone, 1 fail on a check' in line
    assert not set_aside_tests.total(tmp_path, ['tests/test_c.py'])
    monkeypatch.setenv('NULLION_RUN_SET_ASIDE', '1')
    assert not set_aside_tests.total(tmp_path, ['tests/test_a.py'])


def test_a_change_of_the_list_selects_only_the_files_on_it(tmp_path):
    from scripts.test_selection import Checkout

    listed(tmp_path, test_a={'test_x': 'store'})
    for name in ('test_a', 'test_b'):
        (tmp_path / f'tests/{name}.py').write_text('def test_x(): pass\n')
    checkout = Checkout(tmp_path)
    assert set_aside_tests.LIST in checkout.inputs('tests/test_a.py')
    assert set_aside_tests.LIST not in checkout.inputs('tests/test_b.py')


@pytest.mark.parametrize('run_them', [False, True])
def test_only_listed_tests_are_skipped_and_the_run_says_how_many(tmp_path, run_them):
    (tmp_path / 'tests').mkdir()
    (tmp_path / 'tests/test_old.py').write_text(
        'import pytest, unittest\n'
        '@pytest.mark.parametrize("n", [1, 2])\ndef test_gone(n): assert False\n'
        '@pytest.mark.parametrize("n", [1, 2])\ndef test_half(n): assert n == 1\n'
        'def test_faulty(): assert False\n'
        'def test_gone_not_listed(): pass\n'
        'class Old:\n    class Cases(unittest.TestCase):\n        def runTest(self): assert False\n'
        'TestOld = Old.Cases\n')
    (tmp_path / set_aside_tests.LIST).write_text(json.dumps({
        'groups': {'store': 'the store is gone.'}, 'faults': {'date': 'a wrong date is confirmed.'},
        'tests': {'tests/test_old.py': {'test_gone': 'store', 'test_half[2]': 'store', 'test_faulty': 'store+date', 'TestOld': 'store'}}}))
    env = {**os.environ, 'PYTHONPATH': str(ROOT), 'NULLION_RUN_SET_ASIDE': '1' if run_them else ''}
    run = subprocess.run([sys.executable, '-m', 'pytest', '-q', '-rs', '-p', 'scripts.set_aside_tests', '-p', 'no:cacheprovider',
                          f'--rootdir={tmp_path}', f'--basetemp={tmp_path}/t', 'tests'],
                         cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60)
    if run_them:
        assert '5 failed, 2 passed' in run.stdout and 'Set aside' not in run.stdout
        return
    assert run.returncode == 0 and '2 passed, 5 skipped' in run.stdout, run.stdout
    assert 'Set aside: 4 old tests (5 cases). store 4. Behind a known fault: date 1' in run.stdout
    assert 'the store is gone. Known fault, date: a wrong date is confirmed.' in run.stdout
