from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_fork_workflow_uses_one_checkout_and_no_repository_secrets():
    workflow = yaml.load((ROOT/'.github/workflows/pr-suite.yml').read_text(), Loader=yaml.BaseLoader)
    assert 'pull_request' in workflow['on']
    assert workflow['permissions'] == {'contents': 'read'}
    for job in workflow['jobs'].values():
        checkouts = [step for step in job['steps'] if step.get('uses', '').startswith('actions/checkout@')]
        assert len(checkouts) == 1
        assert not checkouts[0].get('with', {}).get('repository')
        assert 'secrets.' not in str(job)
    for job_name in ['docker-e2e','linux-installer','windows-installer','macos-installer']:
        assert any('scripts/' in step.get('run','').replace('\\','/') for step in workflow['jobs'][job_name]['steps'])


def test_the_e2e_parts_of_the_workflow_cover_every_file_once():
    workflow = yaml.load((ROOT/'.github/workflows/pr-suite.yml').read_text(), Loader=yaml.BaseLoader)
    job = workflow['jobs']['docker-e2e']
    parts = job['strategy']['matrix']['shard']
    assert parts == [str(number) for number in range(1, len(parts) + 1)]
    run = next(step for step in job['steps'] if 'e2e-docker.sh' in step.get('run', ''))
    assert run['env']['NULLION_E2E_SHARD'] == '${{ matrix.shard }}/' + parts[-1]
    # The setting has to reach the runner inside the container.
    compose = yaml.safe_load((ROOT/'docker-compose.e2e.yml').read_text())
    assert compose['services']['nullion-e2e']['environment']['NULLION_E2E_SHARD'] == '${NULLION_E2E_SHARD:-1/1}'
    assert '--shard "${NULLION_E2E_SHARD:-1/1}"' in (ROOT/'scripts/run-container-tests.sh').read_text()
    # Uploads of one run need different names.
    upload = next(step for step in job['steps'] if step.get('uses', '').startswith('actions/upload-artifact@'))
    assert '${{ matrix.shard }}' in upload['with']['name']
