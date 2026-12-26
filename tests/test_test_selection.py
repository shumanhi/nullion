"""The affected-test selection must never skip a test whose code changed."""
from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from scripts.run_test_lanes import balance, plan, processes, quick_plan
from scripts.test_selection import (Checkout, TestMap, dependencies_from_coverage, read_functions,
                                    speed_limit_tests, split_cases)

ROOT = Path(__file__).resolve().parents[1]
APP = '''LIMIT = 3

def used():
    return LIMIT

def unused():
    return 1

class Base:
    def run(self):
        return 1

def factory():
    def first():
        return 1
    def second():
        return 2
    return first, second
'''


@pytest.fixture
def repo(tmp_path):
    (tmp_path / 'src/app').mkdir(parents=True)
    (tmp_path / 'tests').mkdir()
    (tmp_path / 'scripts').mkdir()
    (tmp_path / 'src/app/core.py').write_text(APP)
    (tmp_path / 'scripts/deploy_tool.py').write_text('VALUE = 1\n')
    (tmp_path / 'tests/helper.py').write_text('VALUE = 1\n')
    (tmp_path / 'tests/test_a.py').write_text('from helper import VALUE\n')
    (tmp_path / 'tests/test_b.py').write_text('# reads deploy_tool\n')
    return tmp_path


def recorded(repo, executed):
    """Build a map as if each test ran the named function's lines."""
    checkout, test_map = Checkout(repo), TestMap(repo / 'map.json.gz')
    _, owner = checkout.functions('src/app/core.py')
    for test, names in executed.items():
        lines = {'src/app/core.py': {line for line, name in owner.items() if name in names}}
        test_map.record(test, dependencies_from_coverage(checkout, lines, test), 1)
    test_map.save()
    return TestMap(repo / 'map.json.gz')


def affected(repo, test_map):
    checkout = Checkout(repo)
    return set(test_map.affected(checkout, checkout.test_files()))


@pytest.mark.parametrize('before,after,expected', [
    ('return LIMIT', 'return LIMIT + 1', {'tests/test_a.py'}),
    ('def unused():\n    return 1', 'def unused():\n    return 9', set()),
    ('LIMIT = 3', 'LIMIT = 4', {'tests/test_a.py', 'tests/test_b.py'}),
    ('LIMIT = 3', 'import json\nLIMIT = 3\nOTHER = 1', set()),
    ('LIMIT = 3', 'LIMIT = 3\nLIMIT += 1', {'tests/test_a.py', 'tests/test_b.py'}),
    ('LIMIT = 3', 'LIMIT = 3\nprint(LIMIT)', {'tests/test_a.py', 'tests/test_b.py'}),
    ('class Base:\n', 'used = None\n\nclass Base:\n', {'tests/test_a.py', 'tests/test_b.py'}),
    ('        return 2', '        return 5', set()),
    ('def first():\n        return 1', 'def first():\n        return 7', {'tests/test_b.py'}),
    ('class Base:\n', 'class Base:\n    def added(self):\n        return 1\n', {'tests/test_a.py', 'tests/test_b.py'}),
    ('def used():', '# a comment\n\ndef used():', set()),
    ('def used():\n    return LIMIT\n', '', {'tests/test_a.py'}),
])
def test_only_tests_that_run_the_changed_code_are_selected(repo, before, after, expected):
    test_map = recorded(repo, {'tests/test_a.py': {'used'}, 'tests/test_b.py': {'factory', 'factory.first'}})
    assert affected(repo, test_map) == set()
    source = repo / 'src/app/core.py'
    assert APP.count(before) == 1
    source.write_text(APP.replace(before, after))
    assert affected(repo, test_map) == expected


def test_changed_helpers_named_scripts_new_tests_and_shared_inputs_are_selected(repo):
    executed = {'tests/test_a.py': {'used'}, 'tests/test_b.py': {'used'}}
    test_map = recorded(repo, executed)
    (repo / 'tests/helper.py').write_text('VALUE = 2\n')
    assert affected(repo, test_map) == {'tests/test_a.py'}
    test_map = recorded(repo, executed)
    (repo / 'scripts/deploy_tool.py').write_text('VALUE = 2\n')
    assert affected(repo, test_map) == {'tests/test_b.py'}
    test_map = recorded(repo, executed)
    (repo / 'tests/test_new.py').write_text('')
    assert affected(repo, test_map) == {'tests/test_new.py'}
    (repo / 'pyproject.toml').write_text('')
    assert affected(repo, test_map) == {'tests/test_a.py', 'tests/test_b.py', 'tests/test_new.py'}


def test_two_runs_that_finish_together_keep_each_others_results(repo):
    recorded(repo, {'tests/test_a.py': {'used'}})
    first, second = TestMap(repo / 'map.json.gz'), TestMap(repo / 'map.json.gz')
    rows = dependencies_from_coverage(Checkout(repo), {}, 'tests/test_b.py')
    first.record('tests/test_b.py', rows, 1)
    first.save()
    second.forget('tests/test_a.py')
    second.save()
    assert set(TestMap(repo / 'map.json.gz').tests) == {'tests/test_b.py'}


def test_every_app_function_has_a_hash_and_an_owner():
    for path in ('src/nullion/agent_turn/dispatch.py', 'src/nullion/research_item_review.py'):
        source = (ROOT / path).read_text()
        hashes, owner = read_functions(source)
        count = sum(isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) for n in ast.walk(ast.parse(source)))
        assert count and set(owner.values()) <= set(hashes)
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                assert owner[node.body[-1].end_lineno].split('.')[-1]


def test_lanes_run_each_file_once_and_keep_e2e_apart():
    files = [f'tests/test_{n}.py' for n in range(20)] + [f'tests/e2e/test_{n}.py' for n in range(9)]
    weight = lambda name: 40 if name.endswith('_1.py') else 5
    jobs = plan(files, weight, unit_lanes=4, e2e_batch_seconds=30)
    assert sorted(f for _, group in jobs for f in group) == sorted(files)
    assert sum(kind == 'unit' for kind, _ in jobs) == 4
    assert all(f.startswith('tests/e2e/') == (kind == 'e2e') for kind, group in jobs for f in group)
    totals = [sum(map(weight, group)) for group in balance(files[:20], weight, 4)]
    assert max(totals) <= 40


def test_every_listed_speed_limit_test_exists():
    names = {}
    for node in speed_limit_tests(ROOT):
        path, name = node.split('::')
        if path not in names:
            names[path] = set(re.findall(r'^(?:async )?def (test_\w+)', (ROOT / path).read_text(), re.M))
        assert name in names[path], f'{node} was renamed or removed: update tests/speed_limit_tests.txt'


def test_a_file_that_did_not_pass_stays_selected_but_keeps_its_relevance(repo):
    test_map = recorded(repo, {'tests/test_a.py': {'used'}, 'tests/test_b.py': {'used', 'unused'}})
    checkout = Checkout(repo)
    rows = {test_map.rows[n] for n in test_map.tests['tests/test_a.py']['rows']}
    test_map.record('tests/test_a.py', rows, 1, passed=False)
    test_map.save()
    test_map = TestMap(repo / 'map.json.gz')
    assert list(affected(repo, test_map)) == ['tests/test_a.py']
    source = repo / 'src/app/core.py'
    source.write_text(source.read_text().replace('return LIMIT', 'return LIMIT + 1').replace('    return 1\n\nclass', '    return 5\n\nclass'))
    scores = test_map.relevance(Checkout(repo), checkout.test_files(), {'src/app/core.py'})
    assert scores['tests/test_b.py'] > scores['tests/test_a.py'] > 0
    assert not test_map.relevance(Checkout(repo), checkout.test_files(), {'src/app/other.py'})


def test_quick_plan_splits_big_files_and_names_what_it_leaves_out():
    seconds = {f'tests/e2e/test_big.py::test_x[{n}]': 1 for n in range(120)}
    seconds |= {'tests/e2e/test_big.py::test_waits': 80, 'tests/test_far.py::test_y': 9,
                **{f'tests/test_huge.py::test_z[{n}]': 9 for n in range(90)}}
    scores = {'tests/e2e/test_big.py': 3, 'tests/test_huge.py': 2, 'tests/test_far.py': 1}
    seconds |= {f'tests/test_wide.py::test_{n}': 9 for n in range(90)}
    jobs, short, left, slow = quick_plan([], scores | {'tests/test_wide.py': 2}, seconds, lanes=6, budget=60,
                                         slowest=10)
    assert short == ['tests/test_huge.py'] and left == ['tests/test_wide.py'] and slow == ['tests/e2e/test_big.py::test_waits']
    parts = sorted(tuple(f['tests/e2e/test_big.py'][:2]) for _, f in jobs if 'tests/e2e/test_big.py' in f)
    assert len(parts) > 2 and parts == [(n, len(parts)) for n in range(len(parts))]
    assert all(name.startswith('tests/e2e/') == (kind == 'e2e') for kind, files in jobs for name in files)
    assert len(jobs) <= 6
    # A file named by the person always runs.
    assert 'tests/test_huge.py' in {f for _, g in quick_plan(['tests/test_huge.py'], {}, seconds, lanes=6,
                                                            budget=1, slowest=10)[0] for f in g}


def test_split_cases_runs_every_case_once():
    names = [f'case-{n}' for n in range(50)] + ['new']
    groups = split_cases(names, {n: 3 if n.endswith('0') else .1 for n in names[:-1]}, 4)
    assert sorted(n for g in groups for n in g) == sorted(names) and len(groups) == 4


@pytest.mark.parametrize('asked, used', [('1', 1), ('4', 4), ('6', 4), ('100', 4)])
def test_a_run_never_starts_more_than_four_processes_at_once(asked, used):
    assert processes(asked) == used


@pytest.mark.parametrize('asked', ['0', '-2', 'many'])
def test_a_number_of_processes_must_be_positive(asked):
    with pytest.raises(ValueError):
        processes(asked)
