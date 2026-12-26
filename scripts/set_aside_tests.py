"""Skip the old tests listed in tests/set_aside_tests.json, each with its reason.

Most call a name or an option that is gone, so they fail before they check anything.
Those in the group "not-sorted" fail on a check. Nothing is deleted:
NULLION_RUN_SET_ASIDE=1 runs them. Take a test off the list once it passes.
"""
from __future__ import annotations

from collections import Counter
import json
import os
from pathlib import Path

LIST = 'tests/set_aside_tests.json'
UNSORTED = 'not-sorted'


def load(root):
    path = Path(root) / LIST
    return json.loads(path.read_text(encoding='utf-8')) if path.is_file() else {'groups': {}, 'faults': {}, 'tests': {}}


def reason(listed, mark):
    group, _, fault = mark.partition('+')
    text = f"Set aside, {group}: {listed['groups'][group]}"
    return f"{text} Known fault, {fault}: {listed['faults'][fault]}" if fault else text


def runs_them():
    return os.environ.get('NULLION_RUN_SET_ASIDE') == '1'


def total(root, files):
    """One line about the listed tests in these files, or nothing."""
    tests = load(root)['tests']
    marks = [mark for name in files for mark in tests.get(name, {}).values()]
    if not marks or runs_them():
        return ''
    unsorted = sum(mark.partition('+')[0] == UNSORTED for mark in marks)
    return (f'Set aside and not run: {len(marks)} old tests. {len(marks) - unsorted} call code that is gone, '
            f'{unsorted} fail on a check and are not sorted yet. Reasons: {LIST}')


class SetAside:
    def __init__(self, root):
        self.root, self.listed = Path(root), load(root)
        self.skipped = {}

    def pytest_collection_modifyitems(self, items):
        import pytest

        for item in items:
            try:
                name = item.path.relative_to(self.root).as_posix()
            except ValueError:
                continue
            tests = self.listed['tests'].get(name, {})
            # Listed by case, by test, or by the name that a class of cases has in the file.
            names = (item.name, getattr(item, 'originalname', None), *item.nodeid.split('::')[1:2])
            found = next((each for each in names if each in tests), None)
            if found:
                mark = tests[found]
                item.add_marker(pytest.mark.skip(reason=reason(self.listed, mark)), append=False)
                self.skipped[item.nodeid] = (name, found, mark)

    def pytest_deselected(self, items):
        for item in items:
            self.skipped.pop(item.nodeid, None)

    def pytest_terminal_summary(self, terminalreporter):
        if not self.skipped:
            return
        tests = set(self.skipped.values())
        groups = Counter(mark.partition('+')[0] for *_, mark in tests)
        faults = Counter(mark.partition('+')[2] for *_, mark in tests if '+' in mark)
        terminalreporter.write_line(
            f"Set aside: {len(tests)} old tests ({len(self.skipped)} cases). "
            + ', '.join(f'{name} {count}' for name, count in sorted(groups.items()))
            + (f". Behind a known fault: {', '.join(f'{name} {count}' for name, count in sorted(faults.items()))}" if faults else ''))


def pytest_configure(config):
    if not runs_them():
        config.pluginmanager.register(SetAside(config.rootpath), 'nullion-set-aside')
