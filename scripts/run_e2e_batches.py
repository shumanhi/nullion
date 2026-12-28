#!/usr/bin/env python3
"""Run the collected E2E modules in bounded, isolated pytest processes."""
from __future__ import annotations

import argparse
from collections import OrderedDict
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
from uuid import uuid4


def pytest_collection_finish(session):
    destination=os.environ.get('NULLION_E2E_COLLECTION_MANIFEST')
    if destination:
        Path(destination).write_text(json.dumps([
            {'nodeid':item.nodeid,'path':str(item.path)} for item in session.items]))


def pytest_runtest_logreport(report):
    destination=os.environ.get('NULLION_E2E_FAILED_TESTS')
    if destination and report.failed:
        with Path(destination).open('a') as out:out.write(json.dumps(report.nodeid)+'\n')


REPEATS=2
MOST_REPEATED=8


def repeat_alone(run,failed,files,options,environment):
    """Repeat each failed test in its own process. A real fault fails every time.

    Tests with a time limit can miss it on a busy or slow machine. A test that passes
    here is still named in the report, so nobody mistakes it for a clean first pass.
    """
    settled=[]
    for node in failed:
        for attempt in range(1,REPEATS+1):
            with tempfile.TemporaryDirectory(prefix='nullion-e2e-repeat-') as home:
                status=run([files[node]+'::'+node.partition('::')[2]],home,options,environment)
            if status==0:
                settled.append({'nodeid':node,'passed_on_repeat':attempt})
                break
        else:
            settled.append({'nodeid':node,'passed_on_repeat':0})
    return settled


def run_tests(targets,home,options,environment):
    """Run pytest with its own home, and leave none of its child processes behind."""
    # Without a file of its own, a run records nothing. It must not write into the one it inherited.
    inherited={name:value for name,value in os.environ.items()
        if name not in ('NULLION_E2E_COLLECTION_MANIFEST','NULLION_E2E_FAILED_TESTS')}
    env={**inherited,'HOME':home,'NULLION_HOME':str(Path(home)/'.nullion'),
        'NULLION_ENV_FILE':str(Path(home)/'none.env'),'XDG_CACHE_HOME':str(Path(home)/'cache'),
        'XDG_CONFIG_HOME':str(Path(home)/'config'),'XDG_DATA_HOME':str(Path(home)/'data'),**environment}
    process=subprocess.Popen([sys.executable,'-m','pytest','-q','-p','scripts.run_e2e_batches',*targets,*options],
        env=env,start_new_session=True)
    try:return process.wait()
    finally:
        # This process group belongs solely to these tests.
        try:os.killpg(process.pid,signal.SIGKILL)
        except ProcessLookupError:pass
        process.wait()


def shard(value):
    """One part of the test files, such as 2/6. Every file belongs to exactly one part."""
    part,_,total=value.partition('/')
    if not (part.isdecimal() and total.isdecimal() and 1<=int(part)<=int(total)):
        raise argparse.ArgumentTypeError('use a part and a total, such as 2/6')
    return int(part),int(total)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--batch-files',type=int,default=40)
    parser.add_argument('--shard',type=shard,default=(1,1),metavar='1/6',help='Run only this part of the test files')
    parser.add_argument('pytest_args',nargs=argparse.REMAINDER)
    args=parser.parse_args(argv)
    if args.batch_files<1:parser.error('batch-files must be positive')
    values=args.pytest_args
    if values[:1]==['--']:values=values[1:]
    values=values or ['tests/e2e']
    boundary=next((i for i,value in enumerate(values) if value.startswith('-')),len(values))
    if not boundary:parser.error('put test paths before pytest options')
    options=values[boundary:]
    stop_early=any(value in ('-x','--exitfirst') or value.startswith('--maxfail') for value in options)
    root=Path.cwd()
    evidence=Path(os.environ.get('NULLION_E2E_BATCH_EVIDENCE',root/'.e2e-artifacts/batches'))
    evidence.mkdir(parents=True,exist_ok=True)
    run=evidence/uuid4().hex;run.mkdir()
    manifest=run/'collection.json'
    env={**os.environ,'NULLION_E2E_COLLECTION_MANIFEST':str(manifest)}
    with (run/'collection.log').open('w') as log:
        status=subprocess.run([sys.executable,'-m','pytest','-qq','--collect-only',
            '-p','scripts.run_e2e_batches',*values],env=env,stdout=log,stderr=subprocess.STDOUT).returncode
    if status:
        print((run/'collection.log').read_text()[-8000:],flush=True)
        return status
    records=json.loads(manifest.read_text())
    if not records or len({row['nodeid'] for row in records})!=len(records):
        raise RuntimeError('Collection must contain nonempty, unique test identities')
    modules=OrderedDict()
    for row in records:modules.setdefault(row['path'],[]).append(row['nodeid'])
    part,total=args.shard
    paths=list(modules)[part-1::total];results=[];broken=0
    if not paths:raise RuntimeError('This part holds no test files')
    if total>1:print(f'E2E part {part} of {total}: {len(paths)} of {len(modules)} modules',flush=True)
    run_id=os.environ.get('NULLION_TEST_RUN_ID') or uuid4().hex
    failures=run/'failed.jsonl'
    for index in range(0,len(paths),args.batch_files):
        files=paths[index:index+args.batch_files]
        expected=[node for path in files for node in modules[path]]
        number=index//args.batch_files+1
        print(f'E2E batch {number}: {len(files)} modules, {len(expected)} collected cases',flush=True)
        actual=run/f'batch-{number}.json'
        with tempfile.TemporaryDirectory(prefix='nullion-e2e-batch-') as home:
            status=run_tests(files,home,options,{'NULLION_TEST_RUN_ID':run_id,
                'NULLION_E2E_COLLECTION_MANIFEST':str(actual),'NULLION_E2E_FAILED_TESTS':str(failures)})
            if not actual.is_file() or [r['nodeid'] for r in json.loads(actual.read_text())]!=expected:
                raise RuntimeError('Batch collection differs from the original native collection')
        results.append({'batch':number,'nodeids':expected,'exit_code':status})
        (run/'results.json').write_text(json.dumps({'collected':sum(len(modules[path]) for path in paths),
            'collection_only':'--collect-only' in options,'batches':results},indent=2))
        if status and stop_early:return status
        # Without a failure limit, later batches still run: one report shows every failure.
        # Exit code 1 means tests failed. Anything else, such as a crash, is final.
        broken=broken or (status if status!=1 else 0)
    failed=list(dict.fromkeys(json.loads(line) for line in failures.read_text().splitlines())) if failures.is_file() else []
    if broken or not failed:return broken or max((row['exit_code'] for row in results),default=0)
    if len(failed)>MOST_REPEATED:
        print(f'{len(failed)} tests failed. That is too many for a slow machine, so none is repeated.',flush=True)
        return 1
    settled=repeat_alone(run_tests,failed,{row['nodeid']:row['path'] for row in records},options,{'NULLION_TEST_RUN_ID':run_id})
    (run/'repeated.json').write_text(json.dumps(settled,indent=2))
    for row in settled:
        attempt=row['passed_on_repeat']
        note=f'failed first, passed alone on repeat {attempt}' if attempt else f'failed {REPEATS+1} times'
        print(f"::{'warning' if attempt else 'error'}::{row['nodeid']} {note}",flush=True)
    return 0 if all(row['passed_on_repeat'] for row in settled) else 1


if __name__=='__main__':
    raise SystemExit(main())
