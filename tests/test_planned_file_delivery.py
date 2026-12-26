"""A finished plan decides which files are final; an unfinished one never does."""
import zipfile
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from nullion.agent_turn.selection import _planned_delivery_paths, _select_turn_delivery_paths
from nullion.artifact_evidence import verified_html_delivery_variant
from nullion.artifact_lifecycle import record_delivery_manifest
from nullion.tools import ToolRegistry, ToolResult

PAGE = ('<!doctype html><html><head><link rel="stylesheet" href="styles.css"><link rel="canonical" href="/facts">'
        '</head><body><h1>Venus</h1><p>Venus turns more slowly than it travels around the Sun.</p></body></html>')
ALONE = ('<!doctype html><html><head><style>body{color:black}</style></head><body><h1>Venus</h1>'
         '<p>Venus turns more slowly than it travels around the Sun.</p></body></html>')


def outcome(status='verified', *files, required=True):
    return {'kind': 'artifact', 'required': required, 'status': status, 'description': 'file',
            'evidence': [{'invocation_id': made, 'json_pointer': '/artifact_path', 'value': str(path)}
                         for made, path in files]}


def package(root):
    """The files of one request: a table, a standalone page, and a page packed with its stylesheet."""
    web = root / 'web'
    web.mkdir(parents=True)
    table, alone, page, bundle = root / 'facts.csv', root / 'alone.html', web / 'index.html', root / 'web.zip'
    table.write_text('fact,source\nVenus,NASA\n')
    alone.write_text(ALONE)
    page.write_text(PAGE)
    (web / 'styles.css').write_text('body{background:url(sky.png)}')
    with zipfile.ZipFile(bundle, 'w') as archive:
        archive.write(page, 'index.html')
        archive.write(web / 'styles.css', 'styles.css')
    made = [('csv', table), ('alone', alone), ('page', page), ('zip', bundle)]
    results = [ToolResult(key, 'file_write', 'completed', {'artifact_path': str(path)}) for key, path in made]
    outcomes = {key: outcome('verified', (key, path)) for key, path in made if key != 'page'}
    state = {'workflow_checkpoint': SimpleNamespace(outcomes=outcomes), 'tool_results': results,
             'tool_registry': ToolRegistry(filesystem_allowed_roots=[root]),
             'tool_flow_context': {'required_artifact_extensions': ['.csv', '.html', '.zip']}}
    return state, [str(path) for _, path in made], results


def test_each_planned_file_is_final_and_the_packed_page_stays_home(tmp_path):
    state, paths, results = package(tmp_path)
    wanted = [paths[0], paths[1], paths[3]]
    assert _planned_delivery_paths(state, paths, results) == wanted
    # A caption that names every file does not bring the loose page back.
    reply = 'Listo.\n' + '\n'.join('MEDIA:' + path for path in paths)
    selected, ambiguous, caption = _select_turn_delivery_paths(state, paths, results, reply)
    assert (selected, ambiguous) == (wanted, False)
    assert caption.count('MEDIA:') == 3 and paths[2] not in caption
    assert _select_turn_delivery_paths(state, paths, results, 'Listo.') == (wanted, False, None)


@pytest.mark.parametrize('assets', ['present', 'missing'])
def test_a_page_with_a_stylesheet_is_linked_only_with_that_stylesheet(tmp_path, assets):
    state, paths, _ = package(tmp_path)
    if assets == 'missing':
        (tmp_path / 'web' / 'styles.css').unlink()
        with zipfile.ZipFile(paths[3], 'w') as archive:
            archive.writestr('index.html', PAGE)
    expected = 'linked' if assets == 'present' else None
    assert verified_html_delivery_variant(paths[2]) == expected
    assert verified_html_delivery_variant(paths[3]) == expected
    assert verified_html_delivery_variant(paths[1]) == 'self_contained'


def test_requested_page_variants_are_checked_against_the_planned_files(tmp_path):
    state, paths, results = package(tmp_path)
    state['artifact_required_html_variants'] = ['linked', 'self_contained']
    assert _planned_delivery_paths(state, paths, results) == [paths[0], paths[1], paths[3]]
    state['artifact_packaging_request'] = {'linked_paths': [paths[2]]}
    assert _planned_delivery_paths(state, paths, results) == [paths[0], paths[1], paths[3]]
    state['artifact_required_html_variants'] = ['embedded']
    assert _planned_delivery_paths(state, paths, results) is None


@pytest.mark.parametrize('case', ['pending', 'no_plan', 'optional_only', 'revised', 'newer_file', 'missing_file',
                                  'empty_file', 'missing_format', 'shared_file', 'typed_choice', 'broken_table',
                                  'changed_page', 'one_of_two_broken'])
def test_an_open_question_keeps_the_existing_choice(tmp_path, case):
    state, paths, results = package(tmp_path)
    outcomes = state['workflow_checkpoint'].outcomes
    if case == 'pending':
        outcomes['csv']['status'] = 'pending'
    elif case == 'no_plan':
        state['workflow_checkpoint'] = None
    elif case == 'optional_only':
        for row in outcomes.values():
            row['required'] = False
    elif case == 'revised':
        results.append(ToolResult('again', 'file_write', 'completed', {'artifact_path': paths[1]}))
    elif case == 'newer_file':
        newer = tmp_path / 'alone-2.html'
        newer.write_text(ALONE + '<!-- revision -->')
        paths.append(str(newer))
        results.append(ToolResult('newer', 'file_write', 'completed', {'artifact_path': str(newer)}))
    elif case == 'missing_file':
        (tmp_path / 'alone.html').unlink()
    elif case == 'empty_file':
        (tmp_path / 'alone.html').write_text('')
    elif case == 'missing_format':
        state['tool_flow_context']['required_artifact_extensions'].append('.pdf')
    elif case == 'shared_file':
        outcomes['csv'] = outcome('verified', ('alone', paths[1]))
    elif case == 'typed_choice':
        record_delivery_manifest(results, paths[:2], candidate_paths=paths)
    elif case == 'broken_table':
        (tmp_path / 'facts.csv').write_text('fact,source\nVenus,NASA,extra\n')
    elif case == 'one_of_two_broken':
        outcomes['csv'] = outcome('verified', ('csv', paths[0]), ('alone', paths[1]))
        del outcomes['alone']
        (tmp_path / 'alone.html').write_text('')
    elif case == 'changed_page':
        (tmp_path / 'web' / 'index.html').write_text(PAGE + '<!-- changed after packing -->')
    assert _planned_delivery_paths(state, paths, results) is None


@settings(max_examples=60, deadline=None)
@given(data=st.data(), drafts=st.integers(0, 3), finals=st.integers(1, 4))
def test_only_current_planned_versions_are_ever_sent(tmp_path_factory, data, drafts, finals):
    root = tmp_path_factory.mktemp('plan')
    rows = [('draft', i) for i in range(drafts)] + [('final', i) for i in range(finals)]
    rows = data.draw(st.permutations(rows))
    paths, results, outcomes, order = [], [], {}, []
    for kind, index in rows:
        path = root / f'{kind}-{index}.html'
        path.write_text(ALONE)
        key = f'{kind}-{index}'
        paths.append(str(path))
        order.append(kind)
        results.append(ToolResult(key, 'file_write', 'completed', {'artifact_path': str(path)}))
        if kind == 'final':
            outcomes[key] = outcome('verified', (key, path))
    state = {'workflow_checkpoint': SimpleNamespace(outcomes=outcomes), 'tool_results': results,
             'tool_registry': ToolRegistry(filesystem_allowed_roots=[root])}
    planned = _planned_delivery_paths(state, paths, results)
    draft_after_a_final = 'draft' in order[order.index('final'):]
    if len(paths) < 2 or draft_after_a_final:
        assert planned is None
    else:
        assert sorted(planned) == sorted(path for path in paths if '/final-' in path)
        assert len(planned) == len(set(planned))


def saved_turn(results, reply, asked='Send the ZIP'):
    """The turn as delivery reads it back from storage."""
    from nullion.chat_operator import _compact_tool_results_for_context

    event = {'event_type': 'conversation.chat_turn', 'turn_id': 'turn', 'user_message': asked,
             'assistant_reply': reply, 'artifact_paths': [], 'tool_results': _compact_tool_results_for_context(results)}
    return SimpleNamespace(store=SimpleNamespace(list_recent_conversation_events=lambda *a, **k: [event]))


@pytest.mark.parametrize('chosen', [[0, 1, 3], [0], []])
@pytest.mark.parametrize('padding', [0, 40_000])
def test_a_saved_choice_is_delivered_exactly_even_when_its_row_is_shortened(tmp_path, chosen, padding):
    from nullion.chat_operator import _last_mile_artifact_fulfillment_reply
    from nullion.messaging_turn_graph import _latest_stored_turn_delivery_evidence, _media_paths_from_reply_text

    _, paths, results = package(tmp_path)
    results.append(ToolResult('scope', 'request_tool_scope', 'completed',
                              {'artifact_extensions': ['.csv', '.html', '.zip'], 'guidance': 'x' * padding}))
    wanted = [paths[index] for index in chosen]
    record_delivery_manifest(results, wanted, candidate_paths=paths, failure_message=None if wanted else 'Not ready.')
    runtime = saved_turn(results, 'Listo.')
    _, stored, _, _ = _latest_stored_turn_delivery_evidence(runtime, 'web:choice', turn_id='turn')
    assert stored == wanted
    reply = _last_mile_artifact_fulfillment_reply(runtime, prompt='Send the ZIP', reply='Listo.', conversation_id='web:choice')
    assert [str(path) for path in _media_paths_from_reply_text(reply)] == wanted and reply.startswith('Listo.')
    # A reply that already names its files is left alone.
    assert _last_mile_artifact_fulfillment_reply(runtime, prompt='Send the ZIP', reply=reply,
                                                 conversation_id='web:choice') == reply


@settings(max_examples=60, deadline=None)
@given(tool=st.sampled_from(['request_tool_scope', 'code_mode', 'terminal_exec', 'archive_extract', 'list_crons',
                             'connector_request', 'browser_extract_text', 'file_read', 'chat_history_search']),
       padding=st.sampled_from([0, 100, 30_000]), chosen=st.lists(st.sampled_from(['/w/a.pdf', '/w/b.csv']), unique=True))
def test_shortening_any_saved_row_keeps_its_file_choice(tool, padding, chosen):
    from nullion.chat_operator import _compact_tool_output_for_context

    choice = {'version': 1, 'selected_paths': chosen, 'candidate_paths': ['/w/a.pdf', '/w/b.csv']}
    output = {'text': 'x' * padding, 'artifact_delivery_manifest': choice, 'artifact_producer_receipt_id': 'made'}
    saved = _compact_tool_output_for_context(tool, output)
    assert saved['artifact_delivery_manifest'] == choice and saved['artifact_producer_receipt_id'] == 'made'
    assert 'artifact_delivery_manifest' not in _compact_tool_output_for_context(tool, {'text': 'x' * padding})


def test_a_page_with_only_a_stylesheet_can_be_repacked(tmp_path):
    from nullion.recovery_contract import RequestRecoveryContract
    from nullion.turn_context_policy import TurnToolScopeDecision

    _, paths, _ = package(tmp_path)
    contract = RequestRecoveryContract(TurnToolScopeDecision(requested_artifact_extensions=('.html',)), frozenset(), frozenset())
    request = {'linked_paths': [paths[2]], 'retained_paths': [paths[1]]}
    repaired = contract.for_artifact_packaging(request)
    assert 'archive_create' in repaired.action_tools
    assert repaired.packaging_sources == {str((tmp_path / 'web' / name).resolve()) for name in ('index.html', 'styles.css')}
    (tmp_path / 'web' / 'styles.css').unlink()
    assert contract.for_artifact_packaging(request) is contract


@settings(max_examples=80, deadline=None)
@given(tool=st.sampled_from(['file_write', 'terminal_exec', 'code_mode', 'archive_extract', 'connector_request',
                             'browser_extract_text', 'web_fetch', 'file_read', 'chat_history_search', 'list_crons']),
       form=st.sampled_from(['one', 'many', 'described']), padding=st.sampled_from([0, 30_000]),
       observed=st.booleans())
def test_the_producer_of_a_chosen_file_still_names_it_after_shortening(tmp_path_factory, tool, form, padding, observed):
    from nullion.messaging_turn_graph import _latest_stored_turn_delivery_evidence

    root = tmp_path_factory.mktemp('producer')
    chosen, internal = root / 'facts.csv', root / 'internal.csv'
    for path in (chosen, internal):
        path.write_text('fact,source\nVenus,NASA\n')
    both = [str(chosen), str(internal)]
    files = {'one': {'artifact_path': both[0]}, 'many': {'artifact_paths': both},
             'described': {'artifact_descriptors': [{'path': path, 'role': 'deliverable'} for path in both]}}[form]
    output = {'text': 'x' * padding, **files}
    if observed:
        output.update(result_kind='source_observations', observations=[])
    results = [ToolResult('made', tool, 'completed', output),
               ToolResult('last', 'request_tool_scope', 'completed', {'guidance': 'x' * padding})]
    record_delivery_manifest(results, both[:1], candidate_paths=both[:1])
    _, stored, saved, _ = _latest_stored_turn_delivery_evidence(saved_turn(results, 'Listo.'), 'web:made', turn_id='turn')
    assert stored == both[:1]
