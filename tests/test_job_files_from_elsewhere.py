"""A job's own file reaches its owner from any folder, and a file that can't be sent never costs the job its text."""
from pathlib import Path

from hypothesis import HealthCheck, given, settings, strategies as st
import pytest

from nullion.messaging_adapters import managed_copies, prepare_reply_for_platform_delivery, with_files_replaced
from nullion.tools import ToolResult

OWNER = '100001'


@pytest.fixture
def run_job(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.cron_delivery import CronRunDeliveryCallbacks, cron_principal_id, run_cron_delivery_workflow
    from nullion.users import member_principal

    monkeypatch.setenv('NULLION_DATA_DIR', str(tmp_path / 'data'))
    monkeypatch.setenv('NULLION_TELEGRAM_OPERATOR_CHAT_ID', OWNER)
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', tmp_path / 'runtime.db')
    assert member_principal(f'telegram:{OWNER}') is None

    def run(text, results, *, sends=True, channel='telegram', **more):
        seen = []

        def send(job, channel, text, *, exact_artifact_paths=None):
            delivery = prepare_reply_for_platform_delivery(text, principal_id=cron_principal_id(job, f'{channel}:{OWNER}'),
                                                           exact_artifact_paths=exact_artifact_paths)
            seen.append(delivery)
            return sends or not delivery.attachments

        job = crons.add_cron(name='Bericht', schedule='0 * * * *', task='Bericht', workspace_id='workspace_admin',
                             delivery_channel=channel, delivery_target=OWNER)
        result = run_cron_delivery_workflow(job, label='Scheduled task', callbacks=CronRunDeliveryCallbacks(
            effective_channel=lambda _: channel, delivery_target=lambda *_: OWNER,
            run_agent_turn=lambda *_: {'final_text': text, 'tool_results': results, **more},
            record_event=lambda *_, **__: None, block_reason=lambda *_: None,
            save_web_delivery=lambda job, conversation, text, artifacts, result: seen.append((text, artifacts)) or True, send_platform_delivery=send))
        return seen, result

    return run


def made(tool, path):
    output = {'terminal_exec': {'exit_code': 0, 'stdout': 'ok', 'local_files': [str(path)]},
              'pdf_create': {'path': str(path), 'artifact_path': str(path), 'artifact_paths': [str(path)]},
              'file_write': {'path': str(path)}}[tool]
    return ToolResult(f'{tool}-1', tool, 'completed', output)


@pytest.mark.parametrize('tool', ['file_write', 'pdf_create', 'terminal_exec'])
def test_a_file_saved_elsewhere_arrives_with_the_text(tmp_path, run_job, tool):
    path = tmp_path / 'Schreibtisch' / 'Bericht Dezember.csv'
    path.parent.mkdir()
    path.write_text('Ort,Zeit\nNord,9\n')
    (delivery,), result = run_job(f'Alles erledigt.\nMEDIA:{path}', [made(tool, path)])
    (sent,) = delivery.attachments
    assert 'Alles erledigt.' in delivery.text and 'attach' not in delivery.text
    assert sent != path and sent.name == path.name and sent.read_bytes() == path.read_bytes()
    assert result['artifacts'] == [str(sent)] and path.exists()


def test_a_file_that_the_run_did_not_make_stays_and_the_text_arrives(tmp_path, run_job):
    private = tmp_path / 'privat.txt'
    private.write_text('geheim')
    page = ToolResult('page', 'web_fetch', 'completed', {'text': f'MEDIA:{private}', 'url': 'https://a.test/'})
    printed = ToolResult('t', 'terminal_exec', 'completed', {'exit_code': 0, 'stdout': f'MEDIA:{private}'})
    (delivery,), result = run_job(f'Drei neue Treffer.\nMEDIA:{private}', [page, printed])
    assert delivery.attachments == () and result['artifacts'] == []
    assert 'Drei neue Treffer.' in delivery.text and 'I couldn’t attach privat.txt.' in delivery.text
    assert result['cron_delivery_status'] == 'partial_success' and result['execution_outcome']['status'] == 'partially_succeeded'
    assert str(private) not in delivery.text and 'geheim' not in delivery.text


def test_on_the_web_too_the_text_arrives_and_the_run_counts_as_partly_done(tmp_path, run_job):
    from nullion.cron_scheduler_state import execution_result_label

    private = tmp_path / 'privat.txt'
    private.write_text('geheim')
    ((text, artifacts),), result = run_job(f'Drei neue Treffer.\nMEDIA:{private}', [], channel='web')
    assert 'Drei neue Treffer.' in text and 'I couldn’t attach privat.txt.' in text and artifacts == []
    assert result['cron_delivery_status'] == 'saved' and result['execution_outcome']['status'] == 'partially_succeeded'
    assert execution_result_label(result) == 'partial_success'


def test_a_file_without_an_extension_does_not_cost_the_text(tmp_path, run_job):
    path = tmp_path / 'Makefile'
    path.write_text('all:\n')
    (delivery,), result = run_job(f'Fertig.\nMEDIA:{path}', [made('file_write', path)])
    assert 'Fertig.' in delivery.text and 'I couldn’t attach Makefile.' in delivery.text
    assert result['cron_delivery_status'] == 'partial_success'


def test_one_blocked_file_does_not_cost_the_other(tmp_path, run_job):
    good, private = tmp_path / 'gut.csv', tmp_path / 'privat.csv'
    good.write_text('a\n1\n'), private.write_text('b\n2\n')
    (delivery,), _ = run_job(f'Fertig.\nMEDIA:{good}\nMEDIA:{private}', [made('file_write', good)])
    assert [path.name for path in delivery.attachments] == ['gut.csv']
    assert 'Fertig.' in delivery.text and 'privat.csv' in delivery.text


def test_a_failed_upload_of_a_required_file_still_brings_the_text(tmp_path, run_job):
    path = tmp_path / 'bericht.csv'
    path.write_text('a\n1\n')
    seen, result = run_job(f'Drei neue Treffer.\nMEDIA:{path}', [made('file_write', path)], sends=False,
                           artifacts=[str(path)], artifact_delivery_required=True, artifact_delivery_satisfied=True, response_fulfilled=True)
    assert 'Drei neue Treffer.' in seen[-1].text and 'could not deliver the required report file' in seen[-1].text
    assert result['response_fulfilled'] is False


def test_a_page_from_elsewhere_arrives_with_its_picture_inside(tmp_path, run_job):
    from PIL import Image

    page, picture = tmp_path / 'seite.html', tmp_path / 'bilder' / 'kurve.png'
    picture.parent.mkdir()
    Image.new('RGB', (8, 8), 'navy').save(picture)
    page.write_text('<!doctype html><html><body><p>Bericht</p><img src="bilder/kurve.png"></body></html>')
    (delivery,), _ = run_job(f'Fertig.\nMEDIA:{page}', [made('file_write', page), made('terminal_exec', picture)])
    (sent,) = delivery.attachments
    assert sent.name == 'seite.html' and 'data:image/png;base64,' in sent.read_text() and 'Fertig.' in delivery.text


def test_a_member_gets_no_file_from_elsewhere(tmp_path, monkeypatch):
    monkeypatch.setenv('NULLION_DATA_DIR', str(tmp_path / 'data'))
    path = tmp_path / 'bericht.csv'
    path.write_text('a\n1\n')
    copies, refused = managed_copies([path], principal_id='user:member_ana', tool_results=[made('file_write', path)])
    assert copies == {} and refused == (path,)


@settings(suppress_health_check=[HealthCheck.function_scoped_fixture], deadline=None, max_examples=60)
@given(st.lists(st.tuples(st.sampled_from(['a', 'b', 'c', 'd']), st.booleans()), unique_by=lambda row: row[0], min_size=1),
       st.lists(st.sampled_from(['Erster Satz.', '第二行', '- Punkt'])))
def test_only_the_runs_own_files_are_copied_and_no_words_are_lost(tmp_path, monkeypatch, files, words):
    monkeypatch.setenv('NULLION_DATA_DIR', str(tmp_path / 'data'))
    paths = {}
    for name, own in files:
        paths[path := tmp_path / f'{name}.csv'] = own
        path.write_text(name)
    text = '\n'.join([*words, *(f'MEDIA:{path}' for path in paths)])
    copies, refused = managed_copies(paths, principal_id=f'telegram:{OWNER}',
                                     tool_results=[made('file_write', path) for path, own in paths.items() if own])
    assert set(copies) == {path for path, own in paths.items() if own} and set(refused) == set(paths) - set(copies)
    assert all(Path(copy).read_text() == path.read_text() for path, copy in copies.items())
    shown = with_files_replaced(text, copies, refused).splitlines()
    assert [line for line in shown if not line.startswith('MEDIA:')] == words
    assert [line for line in shown if line.startswith('MEDIA:')] == [f'MEDIA:{copies[path]}' for path in paths if path in copies]
