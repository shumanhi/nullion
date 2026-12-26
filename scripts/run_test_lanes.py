#!/usr/bin/env python3
"""Run affected or all tests in a few balanced processes, then speed limits alone.

Run inside the test container. Unit files share a small number of long-lived
processes, because starting the app for every file costs more than most files.
"""
from __future__ import annotations

import argparse
import gzip
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from scripts import set_aside_tests
from scripts.test_selection import Checkout, TestMap, merge_recording, only_writer, speed_limit_tests

ROOT = Path(__file__).resolve().parents[1]
RUNNING = set()


def stop_running(*_):
    """Jobs have their own process groups, so stopping the runner must stop them."""
    for pid in list(RUNNING):
        try:
            os.killpg(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    os._exit(130)


# The machine that runs the tests also runs the app, so a test run must leave it room.
MAX_PROCESSES = 4


def processes(text):
    """An option's number of processes. A higher number means the limit."""
    if (count := int(text)) < 1:
        raise ValueError(text)
    return min(count, MAX_PROCESSES)


def balance(files, weight, count):
    """Longest first into the lightest group, keeping path order inside a group."""
    groups = [[0.0, []] for _ in range(max(1, min(count, len(files))))]
    for name in sorted(files, key=lambda f: (-weight(f), f)):
        lightest = min(groups, key=lambda g: g[0])
        lightest[0] += weight(name)
        lightest[1].append(name)
    return [sorted(names) for _, names in sorted(groups, key=lambda g: -g[0]) if names]


def plan(files, weight, *, unit_lanes, e2e_batch_seconds):
    unit = [f for f in files if not f.startswith('tests/e2e/')]
    e2e = [f for f in files if f.startswith('tests/e2e/')]
    jobs = [('unit', group) for group in balance(unit, weight, unit_lanes)] if unit else []
    if e2e:
        count = max(1, round(sum(map(weight, e2e)) / e2e_batch_seconds))
        jobs += [('e2e', group) for group in balance(e2e, weight, count)]
    return jobs


def read_seconds(path):
    try:
        return json.loads(gzip.decompress(path.read_bytes()))
    except (OSError, ValueError):
        return {}


def save_seconds(path, evidence):
    """Add this run's case times to the latest saved ones."""
    with only_writer(path):
        known = read_seconds(path)
        for found in evidence.glob('*-seconds.json'):
            known.update(json.loads(found.read_text()))
        temporary = path.with_suffix(f'.{uuid4().hex}.tmp')
        temporary.write_bytes(gzip.compress(json.dumps(known, sort_keys=True).encode()))
        os.replace(temporary, path)


def quick_plan(named, scores, seconds, *, lanes, budget, slowest):
    """Choose the most relevant files that fit, then split big files between processes.

    A file too big for the time left runs one case of each test. Returns the
    jobs, the files shortened that way, the files left out and the slow cases.
    """
    cost, first, slow = {}, {}, {}
    for node, value in seconds.items():
        name = node.split('::', 1)[0]
        if value > slowest:
            slow.setdefault(name, []).append(node)
        else:
            cost[name] = cost.get(name, 0) + value + .05
            tests = first.setdefault(name, {})
            test = node.split('[', 1)[0]
            tests[test] = max(tests.get(test, 0), value + .05)

    def price(name):
        return cost.get(name, 0 if name in slow else 5)

    whole, short, left, spent = [], [], [], 0
    limit = budget * lanes
    for name in [*named, *sorted(scores.keys() - set(named), key=lambda n: (-scores[n], price(n), n))]:
        brief = sum(first.get(name, {}).values()) or price(name)
        if name in named or spent + price(name) <= limit * .8:
            whole.append(name)
            spent += price(name)
        elif spent + brief <= limit:
            short.append(name)
            spent += brief
        else:
            left.append(name)
    value = {name: price(name) for name in whole} | {name: sum(first.get(name, {}).values()) for name in short}
    kinds = {'unit': [], 'e2e': []}
    for name in value:
        kinds['e2e' if name.startswith('tests/e2e/') else 'unit'].append(name)
    jobs = []
    for kind, names in kinds.items():
        if not names:
            continue
        # One process holds one kind, because the two kinds need different settings.
        cost_here, other = sum(value[n] for n in names), kinds['e2e' if kind == 'unit' else 'unit']
        count = max(1, min(lanes - bool(other), round(lanes * cost_here / (sum(value.values()) or 1))))
        share = max(5, cost_here / count)
        pieces = []
        for name in names:
            parts = min(count, max(1, round(value[name] / share * 2)))
            pieces += [(value[name] / parts, name, number, parts) for number in range(parts)]
        groups = [[0.0, {}] for _ in range(count)]
        for each, name, number, parts in sorted(pieces, key=lambda p: (-p[0], p[1], p[2])):
            # Two parts of one file cannot share a process.
            lightest = min((g for g in groups if name not in g[1]), key=lambda g: g[0])
            lightest[0] += each
            lightest[1][name] = [number, parts, name in short]
        jobs += [(kind, files) for _, files in groups if files]
    return jobs, short, left, sorted(n for name in whole + short for n in slow.get(name, ()))


def run_quick(args, checkout, test_map, files):
    sources = {p for p in args.paths if p.startswith('src/')}
    # Live tests are skipped here, so they would only add startup time.
    files = [f for f in files if not Path(f).name.startswith('test_live_stage_')]
    wanted = [p.rstrip('/') for p in args.paths if p.startswith('tests')]
    named = [f for f in files if any(f == w or f.startswith(w + '/') for w in wanted)]
    if set(args.paths) - sources - set(wanted) or (wanted and not named) or any(
            not (ROOT / p).is_file() for p in sources):
        print('Pass app files under src/ or test files under tests/.', flush=True)
        return 2
    scores = test_map.relevance(checkout, files, sources) if sources or not wanted else {}
    unknown = [] if wanted and not sources else [f for f in files if f not in test_map.tests and f not in named]
    # A test that names the edited module is close to it, even with no record.
    modules = [re.compile(rf'\b{re.escape(Path(p).stem)}\b') for p in sources]
    for name in files if modules else ():
        text = (ROOT / name).read_text(encoding='utf-8')
        if close := sum(bool(m.search(text)) for m in modules):
            # One named after the module is the closest of all.
            own = any(Path(p).stem in Path(name).stem for p in sources)
            scores[name] = scores.get(name, 0) + 100 * close + 1000 * own
    unknown = [f for f in unknown if f not in scores]
    times = args.map.with_name('case-seconds.json.gz')
    seconds = read_seconds(times)
    timed = speed_limit_tests(ROOT)
    jobs, short, left, slow = quick_plan(named, scores, seconds, lanes=args.quick_lanes, budget=args.quick_seconds,
                                  slowest=args.slowest)
    chosen = {f for _, group in jobs for f in group}
    print(f'Quick check: {len(chosen)} test files in {len(jobs)} processes.', flush=True)
    evidence = args.evidence / (time.strftime('%Y%m%d-%H%M%S-') + uuid4().hex[:6])
    evidence.mkdir(parents=True)
    started = time.monotonic()

    def lane(job):
        number, (kind, group) = job
        name = f'quick-{number}'
        part = evidence / f'{name}-part.json'
        part.write_text(json.dumps({'files': group, 'slowest': args.slowest,
                                    'seconds': {n: s for n, s in seconds.items() if n.split('::', 1)[0] in group}}))
        result = run_job(kind, sorted(group), name, evidence, record=False, speed='',
                         options=[f'--maxfail={args.maxfail}'] if args.maxfail else [], part=part)
        report(result, evidence)
        return result

    failed = []
    if not args.list and jobs:
        with ThreadPoolExecutor(len(jobs)) as pool:
            results = list(pool.map(lane, enumerate(jobs, 1)))
        for result in results:
            if not result['exit']:
                continue
            try:
                outcome = json.loads((evidence / f"{result['name']}-failed.json").read_text())
            except (OSError, ValueError):
                outcome = {'exit': None}
            again = outcome.get('cases', ())
            # A busy machine breaks speed limits, so only a failure alone counts.
            if outcome['exit'] == 1 and again and all(n.split('[', 1)[0] in timed for n in again):
                print(f'Running {len(again)} speed-limit cases alone.', flush=True)
                result = run_job(result['kind'], again, f"{result['name']}-alone", evidence, record=False, speed='',
                                 options=[])
                report(result, evidence)
            if result['exit']:
                failed.append(result['name'])
        save_seconds(times, evidence)
    elif args.list:
        print(*sorted(chosen), sep='\n')
    if slow or short or left or unknown:
        (evidence / 'left-out.json').write_text(json.dumps(
            {'slow_cases': slow, 'one_case_per_test': short, 'affected_files': left, 'not_recorded': unknown}, indent=2))
        print(f'Left for the check before prod: {len(slow)} slow cases, the other cases '
              f'of {len(short)} big files, {len(left)} less related files, '
              f'{len(unknown)} files with no record yet. Names: {evidence}/left-out.json', flush=True)
    if aside := set_aside_tests.total(ROOT, () if args.list else chosen):
        print(aside, flush=True)
    print(f"Finished in {time.monotonic() - started:.0f}s. "
          + (f"Failed: {', '.join(failed)}." if failed else 'No failures.') + f' Logs: {evidence}', flush=True)
    return 1 if failed else 0


def run_job(kind, files, name, evidence, *, record, speed, options, part=None):
    log = evidence / f'{name}.log'
    # Short path: Unix sockets created under it have a small length limit.
    home = Path(tempfile.mkdtemp(prefix='nl-', dir=os.environ.get('TMPDIR') or '/tmp'))
    try:
        env = {**os.environ, 'HOME': str(home), 'NULLION_HOME': str(home / '.nullion'),
               'NULLION_ENV_FILE': str(home / '.nullion/.env'), 'TMPDIR': str(home),
               'XDG_CACHE_HOME': str(home / 'cache'), 'XDG_CONFIG_HOME': str(home / 'config'),
               'XDG_DATA_HOME': str(home / 'data'), 'NULLION_APP_REPO': str(ROOT),
               'PYTHONPATH': os.pathsep.join([str(ROOT / 'src'), str(ROOT)]),
               'NULLION_RUN_E2E': '1' if kind == 'e2e' else '0', 'NULLION_TEST_SPEED_PHASE': speed,
               'NULLION_TEST_CASE_TIMES': str(evidence / f'{name}-seconds.json'),
               'NULLION_TEST_FAILED_FILES': str(evidence / f'{name}-failed.json')}
        # Tests of the runner scripts must not inherit this run's own settings.
        for name_ in ('NULLION_TEST_RECORD_DIR', 'COVERAGE_PROCESS_START', 'NULLION_TEST_LANES', 'NULLION_TEST_MAP',
                      'NULLION_TEST_LANE_EVIDENCE', 'NULLION_E2E_PYTEST_ARGS', 'NULLION_E2E_PYTEST_ARGS_JSON'):
            env.pop(name_, None)
        env.pop('NULLION_TEST_PART', None)
        if part:
            env['NULLION_TEST_PART'] = str(part)
        command = [sys.executable, '-m']
        recording = evidence / f'{name}-recording'
        if record:
            recording.mkdir()
            config = recording / 'coveragerc'
            # The main process writes one file with a context per test file.
            # App subprocesses write their own files, attributed when they appear.
            config.write_text(f'[run]\nsource = {ROOT}/src/nullion\ndata_file = {recording}/main\n')
            child = recording / 'child.rc'
            child.write_text(f'[run]\nsource = {ROOT}/src/nullion\ndata_file = {recording}/child\n'
                             'parallel = true\nsigterm = true\n')
            env['NULLION_TEST_RECORD_DIR'] = str(recording)
            command += ['coverage', 'run', f'--rcfile={config}', '-m']
        command += ['pytest', '-q', '--tb=short', '-p', 'scripts.test_selection', '-p', 'no:cacheprovider',
                    f'--basetemp={home}/t', '-o', 'tmp_path_retention_policy=none', *files, *options]
        started = time.monotonic()
        with log.open('w') as output:
            process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=output,
                                       stderr=subprocess.STDOUT, start_new_session=True)
            RUNNING.add(process.pid)
            try:
                status = process.wait()
            finally:
                # Owned by this job only: stop browsers its tests left behind.
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
                RUNNING.discard(process.pid)
        # 5 means every selected test was deselected, which is not a failure.
        return {'name': name, 'kind': kind, 'files': files, 'exit': 0 if status == 5 else status,
                'seconds': round(time.monotonic() - started, 1), 'recording': str(recording) if record else None}
    finally:
        shutil.rmtree(home, ignore_errors=True)


def report(result, evidence):
    text = (evidence / f"{result['name']}.log").read_text(errors='replace').strip().splitlines()
    print(f"{'ok  ' if not result['exit'] else 'FAIL'} {result['name']:<10} {result['seconds']:>7}s  "
          f"{len(result['files'])} files  {text[-1].strip('= ') if text else ''}", flush=True)
    if result['exit']:
        for line in text:
            if line.startswith(('FAILED ', 'ERROR ')):
                print('     ' + line[:300], flush=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('paths', nargs='*', help='Limit the run to these test files or folders')
    parser.add_argument('--all', action='store_true', help='Run every file instead of only affected ones')
    parser.add_argument('--no-record', action='store_true', help='Do not update the test map')
    parser.add_argument('--list', action='store_true', help='Print the selection and reasons, then stop')
    parser.add_argument('--unit-lanes', type=processes, default=MAX_PROCESSES)
    parser.add_argument('--e2e-lanes', type=processes, default=3)
    parser.add_argument('--e2e-batch-seconds', type=float, default=90)
    parser.add_argument('--map', type=Path,
                        default=Path(os.environ.get('NULLION_TEST_MAP') or ROOT / '.e2e-artifacts/test-map.json.gz'))
    parser.add_argument('--evidence', type=Path,
                        default=Path(os.environ.get('NULLION_TEST_LANE_EVIDENCE') or ROOT / '.e2e-artifacts/lanes'))
    parser.add_argument('--maxfail', type=int)
    parser.add_argument('--quick', action='store_true',
                        help='Run the closest tests for the given src/ or tests/ files within a time budget')
    parser.add_argument('--quick-lanes', type=processes, default=MAX_PROCESSES)
    parser.add_argument('--quick-seconds', type=float, default=60, help='Test time to plan for in each process')
    parser.add_argument('--slowest', type=float, default=10, help='Leave out cases slower than this in a quick check')
    args = parser.parse_args(argv)
    if args.e2e_batch_seconds <= 0:
        parser.error('batch seconds must be positive')

    for name in (signal.SIGTERM, signal.SIGINT):
        signal.signal(name, stop_running)
    checkout, test_map = Checkout(ROOT), TestMap(args.map)
    files = checkout.test_files()
    if args.quick:
        return run_quick(args, checkout, test_map, files)
    if args.paths:
        wanted = [Path(p).as_posix().rstrip('/') for p in args.paths]
        files = [f for f in files if any(f == w or f.startswith(w + '/') for w in wanted)]
        if not files:
            parser.error('no test files match these paths')
    if args.all:
        reasons = dict.fromkeys(files, 'full run')
    else:
        if not test_map.tests:
            print('No test map yet, so every test runs once and is recorded.', flush=True)
        reasons = test_map.affected(checkout, files)
    selected = [f for f in files if f in reasons]
    print(f'{len(selected)} of {len(files)} test files selected.', flush=True)
    if args.list:
        for name in selected:
            print(f'{name}  ({reasons[name]})')
        return 0
    if not selected:
        return 0

    def weight(name):
        known = test_map.tests.get(name)
        return known['seconds'] + .1 if known else max(.3, (ROOT / name).stat().st_size / 8000)

    evidence = args.evidence / (time.strftime('%Y%m%d-%H%M%S-') + uuid4().hex[:6])
    evidence.mkdir(parents=True)
    options = [f'--maxfail={args.maxfail}'] if args.maxfail else []
    record = not args.no_record
    started, results = time.monotonic(), []

    def lane(job):
        number, (kind, names) = job
        result = run_job(kind, names, f'{kind}-{number}', evidence, record=record, speed='without', options=options)
        report(result, evidence)
        return result

    jobs = plan(selected, weight, unit_lanes=args.unit_lanes, e2e_batch_seconds=args.e2e_batch_seconds)
    for kind, lanes in (('unit', args.unit_lanes), ('e2e', args.e2e_lanes)):
        numbered = [(n, job) for n, job in enumerate((j for j in jobs if j[0] == kind), 1)]
        with ThreadPoolExecutor(lanes) as pool:
            results += pool.map(lane, numbered)
    limits = {node.split('::', 1)[0] for node in speed_limit_tests(ROOT)}
    timed_failures = set()
    for kind in ('unit', 'e2e'):
        names = [f for f in selected if f in limits and f.startswith('tests/e2e/') == (kind == 'e2e')]
        if names:
            result = run_job(kind, names, f'{kind}-speed', evidence, record=False, speed='only', options=options)
            report(result, evidence)
            results.append(result)
            if result['exit']:
                try:
                    outcome = json.loads((evidence / f'{kind}-speed-failed.json').read_text())
                except (OSError, ValueError):
                    outcome = {'exit': None}
                # Without a normal finish, no file in the group is known to pass.
                timed_failures.update(outcome['failed'] if outcome['exit'] in (0, 1) else names)
    merging = time.monotonic()
    if record:
        for result in results:
            if result['recording']:
                merge_recording(test_map, checkout, result['recording'], exclude=timed_failures)
                shutil.rmtree(result['recording'], ignore_errors=True)
        test_map.save()
        print(f'Test map updated in {time.monotonic() - merging:.1f}s.', flush=True)
    save_seconds(args.map.with_name('case-seconds.json.gz'), evidence)
    elapsed = round(time.monotonic() - started, 1)
    (evidence / 'results.json').write_text(json.dumps({'seconds': elapsed, 'selected': reasons, 'jobs': results}, indent=2))
    failed = [r['name'] for r in results if r['exit']]
    if aside := set_aside_tests.total(ROOT, selected):
        print(aside, flush=True)
    print(f"Finished in {elapsed}s. " + (f"Failed: {', '.join(failed)}." if failed else 'All passed.')
          + f' Logs: {evidence}', flush=True)
    return 1 if failed else 0


if __name__ == '__main__':
    raise SystemExit(main())
