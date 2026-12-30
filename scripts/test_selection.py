"""Record which code each test file runs, then select the files a change can affect.

Almost every test imports the whole app, so imports cannot narrow a run. This
module records the functions each test file actually executes and stores their
source hashes. A test file is affected when any recorded hash no longer exists
in the checkout. Hashes, not Git revisions, are compared, so uncommitted work is
handled the same way as committed work.
"""
from __future__ import annotations

import ast
import contextlib
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3

from scripts import set_aside_tests

# Raise this when recorded rows change meaning, so old maps are not reused.
SCHEMA = 2
MODULE = '<module>'
WHOLE_FILE = '<file>'
# These can change any result, so every test file depends on them.
SHARED_INPUTS = ('pyproject.toml', 'requirements.in', 'conftest.py', 'tests/conftest.py',
                 'docker/e2e.Dockerfile')
FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)


@contextlib.contextmanager
def only_writer(path):
    """Two runs at once share these files, so one saves after the other."""
    import fcntl
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path.with_name(path.name + '.lock'), 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def digest(value):
    if isinstance(value, str):
        value = value.encode()
    return hashlib.sha256(value).hexdigest()[:16]


def read_functions(source):
    """Return {qualified name: hash} and {line: qualified name} for one module.

    Each function is hashed without its nested functions, so editing one route
    inside a large factory does not mark the factory's other routes as changed.
    Module code is one entry holding a hash for each name it binds, so a new
    import or constant alone does not count as a change to existing code.
    """
    tree = ast.parse(source)
    pieces, owner = {}, {}

    def describe(node, scope):
        """Render a node, replacing nested functions with their names."""
        if isinstance(node, FUNCTIONS):
            inner = f'{scope}.{node.name}' if scope else node.name
            body = [item for child in ast.iter_child_nodes(node)
                    if (item := describe(child, inner)) != 'def']
            # Repeated names (properties, overloads, redefinitions) share an entry.
            pieces.setdefault(inner, []).append(f'{type(node).__name__}:' + '|'.join(body))
            for statement in node.body:
                for line in range(statement.lineno, statement.end_lineno + 1):
                    # Children were visited first and keep their own lines.
                    owner.setdefault(line, inner)
            # A new function only matters to code that starts using it.
            return 'def'
        fields = []
        if isinstance(node, ast.ClassDef):
            scope = f'{scope}.{node.name}' if scope else node.name
            # A new method can override an inherited one without any caller changing.
            fields.append('members=' + ','.join(sorted({n.name for n in node.body if isinstance(n, FUNCTIONS)})))
        for field, value in ast.iter_fields(node):
            if isinstance(value, ast.AST):
                fields.append(f'{field}={describe(value, scope)}')
            elif isinstance(value, list):
                items = [describe(v, scope) if isinstance(v, ast.AST) else repr(v) for v in value]
                items = [item for item in items if item != 'def']
                fields.append(f'{field}=[' + ','.join(items) + ']')
            else:
                fields.append(f'{field}={value!r}')
        return f'{type(node).__name__}(' + ','.join(fields) + ')'

    bound = {}
    for statement in tree.body:
        text = describe(statement, '')
        if text == 'def':
            continue
        if isinstance(statement, (ast.Import, ast.ImportFrom)):
            origin = f'{getattr(statement, "level", 0)}:{getattr(statement, "module", "")}'
            for alias in statement.names:
                name = alias.asname or alias.name
                bound.setdefault(name, []).append(f'import {origin} {alias.name} {alias.asname}')
        elif isinstance(statement, ast.ClassDef):
            bound.setdefault(statement.name, []).append(text)
        elif isinstance(statement, ast.Assign) and all(isinstance(t, ast.Name) for t in statement.targets):
            for target in statement.targets:
                bound.setdefault(target.id, []).append(text)
        elif isinstance(statement, ast.AnnAssign) and isinstance(statement.target, ast.Name):
            bound.setdefault(statement.target.id, []).append(text)
        else:
            # Anything else can have side effects, so every such line counts.
            bound.setdefault(MODULE, []).append(text)
    hashes = {name: digest('\n'.join(parts)) for name, parts in pieces.items()}
    hashes[MODULE] = json.dumps({name: digest('\n'.join(parts)) for name, parts in bound.items()}, sort_keys=True)
    return hashes, owner


def module_changed(before, after, functions):
    """True when existing module code changed, or a new name replaces a function."""
    if before == after:
        return False
    if not after:
        return True
    before, after = json.loads(before), json.loads(after)
    if any(after.get(name) != value for name, value in before.items()):
        return True
    return any(name == MODULE or name in functions for name in after.keys() - before.keys())


class Checkout:
    """Current hashes for one source tree, computed once per file."""

    def __init__(self, root):
        self.root = Path(root).resolve()
        self._functions = {}
        self._files = {}
        self._inputs = {}
        self._reference_cache = {}
        self._test_modules = None

    def functions(self, path):
        if path not in self._functions:
            target = self.root / path
            try:
                self._functions[path] = read_functions(target.read_text(encoding='utf-8'))
            except (OSError, SyntaxError, ValueError):
                self._functions[path] = ({}, {})
        return self._functions[path]

    def file_hash(self, path):
        if path not in self._files:
            target = self.root / path
            self._files[path] = digest(target.read_bytes()) if target.is_file() else None
        return self._files[path]

    def current(self, path, name):
        return self.file_hash(path) if name == WHOLE_FILE else self.functions(path)[0].get(name)

    def test_files(self):
        tests = self.root / 'tests'
        return sorted(p.relative_to(self.root).as_posix() for p in tests.rglob('test_*.py'))

    def _modules(self):
        if self._test_modules is None:
            self._test_modules = {}
            for path in (self.root / 'tests').rglob('*.py'):
                relative = path.relative_to(self.root).as_posix()
                self._test_modules.setdefault(path.stem, set()).add(relative)
        return self._test_modules

    def inputs(self, test):
        """Files a test reads without running them as app code.

        Covers its own source, imported test helpers, and repository files it
        names, such as scripts, documentation and workflow definitions.
        """
        if test in self._inputs:
            return self._inputs[test]
        found, pending = set(), [test]
        while pending:
            path = pending.pop()
            if path in found:
                continue
            found.add(path)
            if not path.endswith('.py') or not (self.root / path).is_file():
                continue
            pending += self._references(path)
        for path in SHARED_INPUTS:
            if (self.root / path).is_file():
                found.add(path)
        if test.startswith('tests/e2e/') and (self.root / 'tests/e2e/conftest.py').is_file():
            found.add('tests/e2e/conftest.py')
        if test in self._set_aside():
            found.add(set_aside_tests.LIST)
        found |= set(self._assets())
        self._inputs[test] = found
        return found

    def _set_aside(self):
        """Files with skipped old tests run again when the list changes."""
        if not hasattr(self, '_set_aside_files'):
            self._set_aside_files = set(set_aside_tests.load(self.root)['tests'])
        return self._set_aside_files

    def _references(self, path):
        """Test helpers this file imports and repository files it names."""
        if path not in self._reference_cache:
            text = (self.root / path).read_text(encoding='utf-8')
            found = [item for stem, items in self._named_files().items() if stem in text for item in items]
            if path.startswith('tests/'):
                imports = '\n'.join(re.findall(r'^.*\bimport\b.*$', text, re.M))
                found += [item for stem in set(re.findall(r'\w+', imports)) - {'__init__', 'conftest'}
                          for item in self._modules().get(stem, ())]
            self._reference_cache[path] = found
        return self._reference_cache[path]

    def _assets(self):
        if not hasattr(self, '_asset_files'):
            self._asset_files = [p.relative_to(self.root).as_posix() for p in (self.root / 'src').rglob('*')
                                 if p.is_file() and p.suffix not in ('.py', '.pyc') and '.egg-info' not in str(p)
                                 and not any(part.startswith('.') for part in p.relative_to(self.root).parts)]
        return self._asset_files

    def _named_files(self):
        if not hasattr(self, '_repository_files'):
            names = {}
            for folder in ('scripts', 'docs', 'docker', '.githooks', '.github/workflows'):
                for path in (self.root / folder).rglob('*') if (self.root / folder).is_dir() else ():
                    if path.is_file() and path.suffix != '.pyc':
                        key = path.stem if path.suffix == '.py' else path.name
                        names.setdefault(key, []).append(path.relative_to(self.root).as_posix())
            for path in self.root.iterdir():
                if path.is_file() and path.name not in SHARED_INPUTS and path.name not in ('.git', '.DS_Store'):
                    names.setdefault(path.name, []).append(path.name)
            self._repository_files = names
        return self._repository_files


class TestMap:
    """Rows are (path, name, hash). Each test file keeps the rows it depends on."""
    __test__ = False

    def __init__(self, path):
        self.path = Path(path)
        self.rows, self.tests, self.updates = [], {}, {}
        if self.path.is_file():
            data = json.loads(gzip.decompress(self.path.read_bytes()))
            if data.get('schema') == SCHEMA:
                self.rows = [tuple(row) for row in data['rows']]
                self.tests = data['tests']

    def record(self, test, dependencies, seconds, passed=True):
        """Keep what a test runs. One that did not fully pass stays selected."""
        index = self.__dict__.setdefault('_index', {row: i for i, row in enumerate(self.rows)})
        numbers = []
        for row in sorted(dependencies):
            if row not in index:
                index[row] = len(self.rows)
                self.rows.append(row)
            numbers.append(index[row])
        self.tests[test] = {'seconds': round(seconds, 2), 'rows': numbers, **({} if passed else {'unproven': True})}
        self.updates[test] = (seconds, sorted(dependencies), passed)

    def forget(self, test):
        self.tests.pop(test, None)
        self.updates[test] = None

    def save(self):
        """Apply this run's updates to the saved map, which another run may have changed."""
        with only_writer(self.path):
            latest = TestMap(self.path)
            for test, update in self.updates.items():
                latest.forget(test) if update is None else latest.record(test, update[1], update[0], update[2])
            latest._write()

    def _write(self):
        used = sorted({n for entry in self.tests.values() for n in entry['rows']})
        moved = {old: new for new, old in enumerate(used)}
        data = {'schema': SCHEMA, 'rows': [self.rows[n] for n in used],
                'tests': {name: {**entry, 'rows': [moved[n] for n in entry['rows']]}
                          for name, entry in sorted(self.tests.items())}}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix('.tmp')
        temporary.write_bytes(gzip.compress(json.dumps(data).encode()))
        os.replace(temporary, self.path)

    def _stale(self, checkout):
        return {n: (path, name) for n, (path, name, value) in enumerate(self.rows)
                 if (module_changed(value, checkout.current(path, name), checkout.functions(path)[0])
                     if name == MODULE else checkout.current(path, name) != value)}

    def relevance(self, checkout, tests, sources=()):
        """Return {test file: score}, highest for code that few other tests run.

        With sources, only changes in those files count.
        """
        stale = {n for n, (path, _) in self._stale(checkout).items() if not sources or path in sources}
        users = {}
        for entry in self.tests.values():
            for n in stale.intersection(entry['rows']):
                users[n] = users.get(n, 0) + 1
        scores = {test: sum(1 / users[n] for n in stale.intersection(self.tests[test]['rows']))
                  for test in tests if test in self.tests}
        return {test: score for test, score in scores.items() if score}

    def affected(self, checkout, tests):
        """Return {test file: reason} for files that must run."""
        stale = self._stale(checkout)
        result = {}
        for test in tests:
            entry = self.tests.get(test)
            if entry is None or entry.get('unproven'):
                result[test] = 'not recorded, or failed last time'
                continue
            changed = [stale[n] for n in entry['rows'] if n in stale]
            known = {self.rows[n][0] for n in entry['rows'] if self.rows[n][1] == WHOLE_FILE}
            added = checkout.inputs(test) - known
            if changed:
                path, name = changed[0]
                result[test] = f'{path} {name}' if name not in (MODULE, WHOLE_FILE) else path
            elif added:
                result[test] = sorted(added)[0]
        return result


def dependencies_from_coverage(checkout, lines_by_file, test):
    rows = {(path, WHOLE_FILE, checkout.file_hash(path)) for path in checkout.inputs(test)}
    for path, lines in lines_by_file.items():
        hashes, owner = checkout.functions(path)
        touched = {owner[line] for line in lines if line in owner}
        # Import-time lines alone are not use: every test imports every module.
        if touched:
            rows |= {(path, name, hashes[name]) for name in touched}
            rows.add((path, MODULE, hashes[MODULE]))
    return rows


class Recorder:
    """Pytest plugin that separates coverage by test file, across all threads."""

    def __init__(self, output):
        self.output = Path(output)
        # Set here, not at launch, so only subprocesses of this process use it.
        os.environ['COVERAGE_PROCESS_START'] = str(self.output / 'child.rc')
        self.current = None
        self.children = {}
        self.seconds = {}
        self.failed = set()
        self.seen = set()

    def _new_children(self):
        files = {p.name for p in self.output.glob('child*')}
        new = files - self.seen
        self.seen |= files
        return new

    def _switch(self, test):
        import coverage
        if self.current is not None:
            self.children.setdefault(self.current, []).extend(self._new_children())
        active = coverage.Coverage.current()
        if active is not None and test:
            active.switch_context(test)
        self.current = test

    def pytest_runtest_logstart(self, nodeid, location):
        test = nodeid.split('::', 1)[0]
        if test != self.current:
            self._switch(test)

    def pytest_runtest_logreport(self, report):
        test = report.nodeid.split('::', 1)[0]
        self.seconds[test] = self.seconds.get(test, 0) + report.duration
        if report.failed:
            self.failed.add(test)

    def pytest_sessionfinish(self, session, exitstatus):
        self._switch(None)
        (self.output / 'recorded.json').write_text(json.dumps({
            'children': self.children, 'seconds': self.seconds, 'failed': sorted(self.failed),
            'exit': int(exitstatus)}))


def recorded_lines(path, source):
    """Return {context: {repository path: lines}} in one pass over a data file."""
    from coverage.numbits import numbits_to_nums
    result = {}
    with contextlib.closing(sqlite3.connect(f'file:{path}?mode=ro', uri=True)) as database:
        rows = database.execute('select context.context, file.path, line_bits.numbits from line_bits '
                                'join context on context.id = line_bits.context_id '
                                'join file on file.id = line_bits.file_id where file.path like ?', (source + '%',))
        for context, name, bits in rows:
            result.setdefault(context, {}).setdefault(name[len(source):], set()).update(numbits_to_nums(bits))
    return result


def merge_recording(test_map, checkout, output, *, exclude=()):
    """Add one pytest process's coverage to the map. Failed files stay affected."""
    output = Path(output)
    if not (output / 'recorded.json').is_file():
        return
    details = json.loads((output / 'recorded.json').read_text())
    if details['exit'] not in (0, 1):
        return
    source = str(checkout.root) + '/'
    main = recorded_lines(output / 'main', source)
    for test, seconds in details['seconds'].items():
        lines = main.get(test, {})
        for child in details['children'].get(test, ()):
            try:
                parts = recorded_lines(output / child, source).values()
            except sqlite3.DatabaseError:  # A worker killed by its test leaves a partial file.
                continue
            for part in parts:
                for name, found in part.items():
                    lines.setdefault(name, set()).update(found)
        test_map.record(test, dependencies_from_coverage(checkout, lines, test), seconds,
                        passed=test not in details['failed'] and test not in exclude)


def speed_limit_tests(root):
    path = Path(root) / 'tests/speed_limit_tests.txt'
    if not path.is_file():
        return set()
    return {line.strip() for line in path.read_text().splitlines() if line.strip() and line[0] != '#'}


def split_cases(names, seconds, count):
    """Share cases between processes, slowest first into the least busy one."""
    groups = [[0.0, set()] for _ in range(count)]
    for name in sorted(names, key=lambda n: (-seconds.get(n, .5), n)):
        lightest = min(groups, key=lambda g: g[0])
        lightest[0] += seconds.get(name, .5) + .05
        lightest[1].add(name)
    return [names for _, names in groups]


class CaseTimes:
    """Save how long each passing case took, so later runs can be balanced."""

    def __init__(self, output):
        self.output, self.seconds, self.bad = Path(output), {}, set()

    def pytest_runtest_logreport(self, report):
        self.seconds[report.nodeid] = self.seconds.get(report.nodeid, 0) + report.duration
        if report.failed or report.skipped:
            self.bad.add(report.nodeid)

    def pytest_sessionfinish(self, session, exitstatus):
        self.output.write_text(json.dumps({n: round(s, 2) for n, s in self.seconds.items() if n not in self.bad}))


class FailedFiles:
    """Name the files with failures, so passing files in the same process count."""

    def __init__(self, output):
        self.output = Path(output)
        self.failed, self.cases = set(), set()

    def pytest_runtest_logreport(self, report):
        if report.failed:
            self.failed.add(report.nodeid.split('::', 1)[0])
            self.cases.add(report.nodeid)

    def pytest_sessionfinish(self, session, exitstatus):
        self.output.write_text(json.dumps({'exit': int(exitstatus), 'failed': sorted(self.failed),
                                           'cases': sorted(self.cases)}))


def pytest_configure(config):
    if output := os.environ.get('NULLION_TEST_FAILED_FILES'):
        config.pluginmanager.register(FailedFiles(output), 'nullion-failed-files')
    if output := os.environ.get('NULLION_TEST_CASE_TIMES'):
        config.pluginmanager.register(CaseTimes(output), 'nullion-case-times')
    if output := os.environ.get('NULLION_TEST_RECORD_DIR'):
        config.pluginmanager.register(Recorder(output), 'nullion-test-recorder')


def pytest_collection_modifyitems(config, items):
    """Speed limits are checked alone, because a busy machine breaks them."""
    if part := os.environ.get('NULLION_TEST_PART'):
        # A quick check runs some cases of each file here and leaves slow ones out.
        part = json.loads(Path(part).read_text())
        by_file = {}
        for item in items:
            by_file.setdefault(item.nodeid.split('::', 1)[0], []).append(item.nodeid)
        keep = set()
        for name, nodes in by_file.items():
            number, count, shortened = part['files'][name]
            quick = [n for n in nodes if part['seconds'].get(n, 0) <= part['slowest']]
            if shortened:
                quick = list({n.split('[', 1)[0]: n for n in reversed(quick)}.values())
            keep |= split_cases(quick, part['seconds'], count)[number]
        config.hook.pytest_deselected(items=[i for i in items if i.nodeid not in keep])
        items[:] = [i for i in items if i.nodeid in keep]
    phase = os.environ.get('NULLION_TEST_SPEED_PHASE')
    if not phase:
        return
    limits = speed_limit_tests(config.rootpath)
    timed = [item for item in items if item.nodeid.split('[', 1)[0] in limits]
    if phase == 'only':
        chosen = set(map(id, timed))
        config.hook.pytest_deselected(items=[i for i in items if id(i) not in chosen])
        items[:] = timed
    elif os.environ.get('NULLION_TEST_RECORD_DIR'):
        # Recording needs the code they run. Their result comes from the solo run.
        import pytest
        for item in timed:
            item.add_marker(pytest.mark.xfail(strict=False, reason='speed limit is checked alone'))
    else:
        chosen = set(map(id, timed))
        config.hook.pytest_deselected(items=timed)
        items[:] = [i for i in items if id(i) not in chosen]
