"""Exact newly requested evidence must reach the consumer before archiving."""
import json

import pytest
from hypothesis import example, given, settings, strategies as st

from nullion.retained_work_context import (
    ARCHIVED_RESULT_CHARS, HISTORY_CHARS, INSPECT_TOOL, inspect_retained,
    producer_context, inspection_progress,
)
from nullion.tools import ToolResult
from nullion.workflow_reasoning import remember_review_inspections
from tests.test_retained_work_context import history


def add_batch(messages, results, metadata, additions):
    messages.append({'role': 'assistant', 'content': [
        {'type': 'tool_use', 'id': 'use-'+r.invocation_id, 'name': r.tool_name, 'input': {}}
        for r in additions]})
    messages.append({'role': 'user', 'content': [
        {'type': 'tool_result', 'tool_use_id': 'use-'+r.invocation_id, 'content': [
            {'type': 'text', 'text': json.dumps({'output': r.output, 'security': {'untrusted': True}}, ensure_ascii=False)}]}
        for r in additions]})
    for r in additions:
        results.append(r); metadata[r.invocation_id] = {'tool_use_id': 'use-'+r.invocation_id}


def test_every_new_source_result_is_readable_before_it_is_archived():
    messages, results, metadata = history(30)
    batch = [ToolResult('new-'+str(i), 'opaque_read', 'completed',
        {'body': 'a'*5000+f'NEW_FACT_{i}'+'z'*5000}) for i in range(8)]
    add_batch(messages, results, metadata, batch)
    before = json.dumps(messages)
    view, enabled = producer_context(messages, results, metadata)
    assert enabled
    visible = json.dumps(view)
    assert all(f'NEW_FACT_{i}' in visible for i in range(8))
    assert 'EXACT=0' not in visible, 'Old history should still be compacted'
    assert json.dumps(messages) == before


def test_ordinary_archived_result_keeps_its_per_result_cap_even_when_history_has_room():
    messages, results, metadata = history(1)
    add_batch(messages, results, metadata, [ToolResult('fresh', 'opaque_check', 'completed', {'checked': True})])
    view, _ = producer_context(messages, results, metadata)
    archived = json.loads(view[1]['content'][0]['content'][0]['text'])
    assert len(json.dumps(archived['output'], ensure_ascii=False)) <= ARCHIVED_RESULT_CHARS
    assert archived['retained_evidence']['preview_only'] is True


def test_research_archives_consumed_browser_copies_and_preserves_fresh_and_mixed_operations():
    messages, results, metadata = [], [], {}
    text = 'Site navigation. ' * 350 + 'Original listing €37'
    document = ToolResult('page', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [{'text': text}],
    })
    read = {'invocation_id': 'page', 'tool_name': 'browser_read_pages', 'operation_kind': 'read'}
    wrapper = ToolResult('read', 'code_mode', 'completed', {'operations': [read], 'value': text})
    mixed = ToolResult('mixed', 'code_mode', 'completed', {'operations': [read, {
        'invocation_id': 'send', 'tool_name': 'email_send', 'operation_kind': 'external_write',
    }], 'value': text})
    fresh = ToolResult('new', 'browser_read_pages', 'completed', document.output)
    add_batch(messages, results, metadata, [document, wrapper, mixed])
    add_batch(messages, results, metadata, [fresh])

    original = json.dumps(messages)
    baseline, _ = producer_context(messages, results, metadata)
    view, enabled = producer_context(messages, results, metadata,
        research_source_completed=lambda result: result.tool_name == 'browser_read_pages')

    assert enabled and len(json.dumps(view)) < len(json.dumps(baseline)) * .8
    assert view[1]['content'][2] == messages[1]['content'][2]
    assert view[3]['content'] == messages[3]['content']
    assert json.dumps(messages) == original
    window, = inspect_retained({'requests': [{'invocation_id': 'page',
        'json_pointer': '/documents/0/text', 'offset': text.index('Original')}]}, results)['windows']
    assert window['content'] == 'Original listing €37'


def test_archived_mail_projection_charges_escaping_against_live_inspection_budget():
    messages, results, metadata = [], [], {}
    operations = [{'tool_name': 'email_read', 'invocation_id': f'owned-mail-{i}', 'status': 'completed'}
                  for i in range(10)]
    observations = [{**operation, 'output': {'id': f'mail-{i}', 'message': {
        'id': f'mail-{i}', 'body': f'Dated obligation {i}. ' + '"a' * 800},
        'evidence_scope': {'kind': 'email_message'}}, 'omitted_paths': []}
        for i, operation in enumerate(operations)]
    add_batch(messages, results, metadata, [ToolResult('mail-program', 'code_mode', 'completed', {
        'value': None, 'operations': operations, 'native_observations': observations,
    })])
    add_batch(messages, results, metadata, [ToolResult(f'window-{i}', INSPECT_TOOL, 'completed', {
        'windows': [{'content': 'z\n'*5500, 'offset': 1500, 'shown_chars': 11000}]
    }) for i in range(2)])

    view, _ = producer_context(messages, results, metadata)
    wire = json.dumps(view, ensure_ascii=False)
    assert 'Dated obligation 9.' in wire
    assert len(wire) <= HISTORY_CHARS


def test_account_citations_bind_displayed_mail_fields_to_original_batch():
    from nullion.request_outcomes import _resolve_excerpt_reference
    from nullion.retained_work_context import research_document_context

    source = ToolResult('mail-batch', 'email_read', 'completed', {'result_kind': 'email_message_batch',
        'messages': [{'status': 'completed', 'output': {'evidence_scope': {'kind': 'email_message'},
            'message': {'subject': 'Revisión de Lumbre', 'date': '2027-02-04',
                'body': 'token: fixture-sensitive-value\nThis text remains inspectable'}}},
            {'status': 'completed', 'output': {'evidence_scope': {'kind': 'email_message'},
                'message': {'body': 'Aviso seguro. 2027-02-07'}}}]})

    context = research_document_context([source], lambda result: result is source, max_chars=4000)
    text = context['content'][0]['text']
    assert 'fixture-sensitive-value' not in text and 'account_fields' in text
    start, end = text.index('[{"native_account_fields"'), text.rindex('}]')
    displayed = json.loads(text[start:end + 2])[0]['native_account_fields']
    assert [field['value'] for field in displayed] == [
        'Revisión de Lumbre', 'Aviso seguro. 2027-02-07', 'This text remains inspectable', '2027-02-04']
    assert [_resolve_excerpt_reference({'evidence_ref': field['evidence_ref']}, [source])['value']
            for field in displayed] == [field['value'] for field in displayed]

    source.response_requirements['_retained_observation'] = True
    assert research_document_context([source], lambda result: result is source, max_chars=4000) is None
    invalid = ToolResult('invalid', 'email_read', 'completed', {'result_kind': 'email_message_batch', 'messages': 17})
    assert research_document_context([invalid], lambda result: result is invalid, max_chars=4000) is None


def test_oversized_retained_window_preserves_valid_siblings_and_returns_next_page():
    result = ToolResult('native', 'browser_read_pages', 'completed', {'large': '日' * 17000, 'small': '確認です'})
    output = inspect_retained({'requests': [
        {'invocation_id': 'native', 'json_pointer': '/small'},
        {'invocation_id': 'native', 'json_pointer': '/large', 'length': 20000},
        {'invocation_id': 'foreign', 'json_pointer': '/private'},
    ]}, [result])
    small, large = output['windows']
    assert small['content'] == '確認です'
    assert large['content'] == '日' * 12000 and large['shown_chars'] == 12000
    assert output['request_errors'][0]['request_index'] == 2
    tail, = inspect_retained({'requests': [large['next_inspection_request']]}, [result])['windows']
    assert tail['offset'] == 12000 and tail['content'] == '日' * 5000


def test_every_inspection_in_one_batch_keeps_its_exact_window():
    messages, results, metadata = history(30)
    batch = []
    for i in range(8):
        output = inspect_retained({'requests': [{'invocation_id': f'owned-{i}',
            'json_pointer': '/body', 'offset': 4500, 'length': 1200}]}, results)
        batch.append(ToolResult('inspection-'+str(i), INSPECT_TOOL, 'completed', output))
    add_batch(messages, results, metadata, batch)
    view, enabled = producer_context(messages, results, metadata)
    assert enabled
    actual = {b['tool_use_id']: json.loads(b['content'][0]['text'])['output']
        for m in view if isinstance(m.get('content'), list) for b in m['content']
        if b.get('type') == 'tool_result'}
    for result in batch:
        assert actual['use-'+result.invocation_id] == result.output
        assert result.output['windows'][0]['shown_chars'] == len(result.output['windows'][0]['content'])


def test_inspected_facts_survive_a_later_tool_batch_with_owned_source_validation():
    messages, results, metadata = history(30)
    cache = {}
    windows = []
    for i in range(8):
        windows += inspect_retained({'requests': [{'invocation_id': f'owned-{i}',
            'json_pointer': '/body', 'offset': 5000, 'length': len(f'EXACT={i}')}]}, results)['windows']
    remember_review_inspections(cache, windows, results=results, references={})
    add_batch(messages, results, metadata, [ToolResult('later', 'opaque_check', 'completed', {'checked': True})])
    view, _ = producer_context(messages, results, metadata, inspection_cache=cache)
    packet = json.loads(view[-1]['content'][0]['text'].split('\n', 1)[1])
    assert {w['content'] for w in packet['previously_inspected_evidence']} == {f'EXACT={i}' for i in range(8)}
    assert packet['inspection_security']['untrusted_tool_output'] is True
    # A descriptor from another request or a changed source cannot inject facts.
    changed = [ToolResult(r.invocation_id, r.tool_name, r.status, {'body': 'changed'}) for r in results]
    other_view, _ = producer_context(messages, changed, metadata, inspection_cache=cache)
    other_packet = json.loads(other_view[-1]['content'][0]['text'].split('\n', 1)[1])
    assert not other_packet.get('previously_inspected_evidence')


def _step_after_looking(source, requests, *, completed=lambda result: True, **options):
    messages, results, metadata = history(30)
    add_batch(messages, results, metadata, [source])
    looked = inspect_retained({'requests': [{'invocation_id': source.invocation_id, **row} for row in requests]},
                              results, source_completed=completed)
    cache = {}
    remember_review_inspections(cache, looked['windows'], results=results, references={})
    add_batch(messages, results, metadata, [ToolResult('look', INSPECT_TOOL, 'completed', looked)])
    add_batch(messages, results, metadata, [ToolResult('later', 'opaque_check', 'completed', {'checked': True})])
    view, _ = producer_context(messages, results, metadata, inspection_cache=cache,
                               research_source_completed=completed, **options)
    packet = json.loads(view[-1]['content'][0]['text'].split('\n', 1)[1])
    return looked['windows'], packet.get('previously_inspected_evidence') or []


@pytest.mark.parametrize('text', ['The north gate opens at 9 AM.', 'Der Eingang ist ab neun offen. ' * 90, '展览明天开始。' * 40], ids=['short', 'long', 'chinese'])
def test_a_text_that_stays_in_view_can_still_be_cited(text):
    source = ToolResult('page', 'browser_read_pages', 'completed', {
        'documents': [{'url': 'https://example.test/a', 'text': text}],
        'items': [{'title': 'Gate', 'compact_text': 'North gate, 9 AM', 'count': 3}]})
    looked, kept = _step_after_looking(source, [{'json_pointer': '/documents/0/text', 'length': len(text)},
                                                {'json_pointer': '/items/0'}])

    def marks(windows):
        return {row['evidence_ref'] for window in windows
                for key in ('evidence_blocks', 'evidence_fields') for row in window.get(key, ())}

    assert marks(looked) and marks(kept) == marks(looked)
    # A value stands in its window once, not again beside its mark.
    assert all(set(row) == {'field', 'evidence_ref'} for window in kept for row in window.get('evidence_fields', ()))


def test_marks_never_shorten_a_text_and_only_stand_at_citable_sources():
    text = 'One line about the gate. ' * 200
    source = ToolResult('page', 'browser_read_pages', 'completed', {'documents': [{'url': 'https://example.test/a', 'text': text}]})
    request = [{'json_pointer': '/documents/0/text', 'length': len(text)}]
    for room in (3000, 6000, 9000, 12000):
        _, plain = _step_after_looking(source, request, completed=lambda result: False, history_chars=room)
        _, marked = _step_after_looking(source, request, history_chars=room)
        assert [window['content'] for window in marked] == [window['content'] for window in plain]
        assert not any('evidence_blocks' in window for window in plain)


def test_marks_of_a_long_list_stay_small_beside_it():
    rows = [{'title': f'Kurs {n}', 'price': f'{n} €', 'place': f'Halle {n % 7}', 'day': f'2027-03-{n % 28 + 1:02}'}
            for n in range(400)]
    source = ToolResult('page', 'browser_read_pages', 'completed', {'items': rows})
    _, kept = _step_after_looking(source, [
        {'json_pointer': '/items', 'offset': 2400 * n, 'length': 2400} for n in range(5)])
    text = sum(len(window['content']) for window in kept)
    marks = [window['evidence_fields'] for window in kept if window.get('evidence_fields')]
    assert text and marks and len(json.dumps(marks, ensure_ascii=False)) < text * .3


def test_a_mark_that_stands_beside_its_text_is_not_listed_again():
    source = ToolResult('page', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'page_url': 'https://example.test/a'}],
        'documents': [{'url': 'https://example.test/a', 'text': 'The north gate opens at 9 AM.'}]})
    looked = inspect_retained({'requests': [{'invocation_id': 'page', 'json_pointer': '/documents/0/text'}]}, [source],
                              source_completed=lambda result: True)
    results = [source, ToolResult('look', INSPECT_TOOL, 'completed', looked)]
    mark = looked['windows'][0]['evidence_blocks'][0]['evidence_ref']

    def listed(shown):
        from nullion.retained_work_context import research_document_context

        packet = research_document_context(results, lambda result: result is source, max_chars=6000, shown_text=shown)
        return 'inspected_evidence_blocks' in json.dumps(packet)

    assert listed('') and not listed(json.dumps({'evidence_ref': mark}))


def test_adjacent_carryover_charges_serialized_escape_cost():
    from nullion.retained_work_context import model_evidence_chars

    messages, results, metadata = [], [], {}
    source = ToolResult('page', 'browser_read_pages', 'completed', {'body': '\x01' * 9000 + 'a' * 6000})
    results.append(source)
    inspected = inspect_retained({'requests': [{'invocation_id': 'page', 'json_pointer': '/body',
        'length': 9000}]}, results)
    cache = {}
    remember_review_inspections(cache, inspected['windows'], results=results, references={})
    fresh = inspect_retained({'requests': [{'invocation_id': 'page', 'json_pointer': '/body',
        'offset': 9000, 'length': 6000}]}, results)
    add_batch(messages, results, metadata, [ToolResult('fresh', INSPECT_TOOL, 'completed', fresh)])

    view, enabled = producer_context(messages, results, metadata, history_chars=24000,
        include_unmapped=True, protected_result=lambda _: False, inspection_cache=cache)

    assert enabled and model_evidence_chars(view, context_start=len(messages)) <= 24000
    assert fresh['windows'][0]['content'] == 'a' * 6000


def test_fresh_inspection_windows_are_not_repeated_in_the_retained_packet():
    messages, results, metadata = history(20)
    output = inspect_retained({'requests': [{'invocation_id': 'owned-0', 'json_pointer': '/body',
        'offset': 5000, 'length': 7}]}, results)
    cache = {}
    remember_review_inspections(cache, output['windows'], results=results, references={})
    add_batch(messages, results, metadata, [ToolResult('fresh-inspection', INSPECT_TOOL, 'completed', output)])
    before = json.dumps(cache)
    view, _ = producer_context(messages, results, metadata, inspection_cache=cache)
    packet = json.loads(view[-1]['content'][0]['text'].split('\n', 1)[1])
    assert not packet.get('previously_inspected_evidence')
    assert 'EXACT=0' in json.dumps(view) and json.dumps(cache) == before


def test_browser_research_preserves_connector_inspection_carryover():
    messages, results, metadata = [], [], {}
    fact = 'Afspraak om half vier'
    body = 'a' * 10_000 + fact
    mail = ToolResult('mail', 'email_read', 'completed', {'body': body})
    browser = ToolResult('site', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [{'text': 'b' * 4500}],
    })
    add_batch(messages, results, metadata, [mail, browser])
    add_batch(messages, results, metadata, [ToolResult('fresh', 'opaque_check', 'completed', {'checked': True})])
    inspected = inspect_retained({'requests': [{'invocation_id': 'mail',
        'json_pointer': '/body', 'length': len(body)}]}, results)['windows']
    cache = {}
    remember_review_inspections(cache, inspected, results=results, references={})

    view, _ = producer_context(messages, results, metadata, inspection_cache=cache,
        research_source_completed=lambda result: result is browser)
    packet = json.loads(view[-1]['content'][0]['text'].split('\n', 1)[1])
    window, = packet['previously_inspected_evidence']
    assert window['content'] == body


def test_shared_budget_archives_large_consumed_views_without_mutating_receipts():
    from nullion.retained_work_context import RESEARCH_EVIDENCE_CHARS, model_evidence_chars

    messages, results, metadata = [], [], {}
    messages.append({'role': 'user', 'content': '料金と時刻を確認してください。'})
    for index in range(6):
        read = ToolResult(f'page-{index}', 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection', 'documents': [{
                'url': f'https://rail.example.test/{index}', 'text': 'x' * 9500 + f'時刻 {index}:42',
            }],
        })
        wrapper = ToolResult(f'program-{index}', 'code_mode', 'completed', {
            'operations': [{'invocation_id': read.invocation_id, 'operation_kind': 'read'}],
            'value': 'a' * 10000 + str(index) + 'z' * 9000,
        })
        results.append(read)
        add_batch(messages, results, metadata, [wrapper])
    add_batch(messages, results, metadata, [
        ToolResult('pending', 'email_send', 'approval_required', {'approval_id': 'exact-consent'}),
    ])
    add_batch(messages, results, metadata, [
        ToolResult('last', 'browser_extract_text', 'completed', {'text': '最後の結果 17:42'}),
    ])
    before = json.dumps(messages)
    view, enabled = producer_context(messages, results, metadata,
        history_chars=RESEARCH_EVIDENCE_CHARS, research_source_completed=lambda row: row.tool_name == 'browser_read_pages')
    assert enabled and model_evidence_chars(view, context_start=len(messages)) < RESEARCH_EVIDENCE_CHARS
    assert view[0] == messages[0] and view[-2] == messages[-1]
    assert view[-4] == messages[-3]
    assert model_evidence_chars(messages) > 3 * RESEARCH_EVIDENCE_CHARS and json.dumps(messages) == before
    window, = inspect_retained({'requests': [{'invocation_id': 'page-0', 'json_pointer': '/documents/0/text',
        'offset': 9500}]}, results)['windows']
    assert window['content'] == '時刻 0:42'


def test_fresh_program_shows_exact_inspection_once_inside_shared_budget():
    from nullion.retained_work_context import model_evidence_chars

    messages, results, metadata = [], [], {}
    source = ToolResult('native-page', 'browser_extract_text', 'completed',
        {'text': '情報 ' * 3600 + '17:42' + '続き' * 2000})
    results.append(source)
    inspection = ToolResult('native-inspection', INSPECT_TOOL, 'completed', inspect_retained({
        'requests': [{'invocation_id': source.invocation_id, 'json_pointer': '/text', 'length': 12000}],
    }, results))
    results.append(inspection)
    child = {'invocation_id': inspection.invocation_id, 'tool_name': INSPECT_TOOL,
             'status': 'completed', 'operation_kind': 'read'}
    program = ToolResult('program', 'code_mode', 'completed', {
        'value': inspection.output, 'operations': [child],
        'native_observations': [{**child, 'output': inspection.output}],
    })
    cache = {}
    remember_review_inspections(cache, inspection.output['windows'], results=results, references={})
    add_batch(messages, results, metadata, [program])
    view, enabled = producer_context(messages, results, metadata, history_chars=20_000,
                                     protected_result=lambda _: False, inspection_cache=cache)
    assert enabled and model_evidence_chars(view, context_start=len(messages)) < 20_000
    payload = json.loads(view[1]['content'][0]['content'][0]['text'])
    visible = payload['output']
    assert payload['security']['untrusted_tool_output'] is True
    assert payload['untrusted_output_boundary']['start']
    assert visible['operations'] == [child]
    assert visible['native_observations'][0]['output'] == inspection.output
    assert visible['value']['inspection_invocation_ids'] == [program.invocation_id]
    assert program.output['value'] == inspection.output
    assert 'previously_inspected_evidence' not in view[-1]['content'][0]['text']


@pytest.mark.parametrize('expose_window', [True, False])
def test_small_code_mode_inspection_carryover_depends_on_what_the_model_received(expose_window):
    messages, results, metadata = history(3)
    inspection = ToolResult('nested-inspection', INSPECT_TOOL, 'completed', inspect_retained({
        'requests': [{'invocation_id': 'owned-0', 'json_pointer': '/body', 'offset': 5000, 'length': 7}],
    }, results))
    results.append(inspection)
    cache = {}
    remember_review_inspections(cache, inspection.output['windows'], results=results, references={})
    add_batch(messages, results, metadata, [ToolResult('program', 'code_mode', 'completed', {
        'operations': [{'invocation_id': inspection.invocation_id, 'tool_name': INSPECT_TOOL,
                        'status': 'completed', 'operation_kind': 'read'}],
        'value': inspection.output if expose_window else {'done': True},
    })])

    view, _ = producer_context(messages, results, metadata, history_chars=20_000,
                               protected_result=lambda _: False, inspection_cache=cache)

    packet = json.loads(view[-1]['content'][0]['text'].split('\n', 1)[1])
    carryover = packet.get('previously_inspected_evidence', [])
    assert [entry['content'] for entry in carryover] == ([] if expose_window else ['EXACT=0'])
    assert json.dumps(view).count('EXACT=0') == 1


def test_fresh_structured_inspection_keeps_exact_fields_when_raw_json_is_redundant():
    from nullion.retained_work_context import model_evidence_chars

    messages, results, metadata = [], [], {}
    source = ToolResult('source', 'browser_snapshot', 'completed', {'elements': [
        {'arrival': '17:42', 'platform': 'B7', 'description': 'a' * 9500},
        {'arrival': '18:42', 'platform': 'A3', 'description': 'b' * 9500},
    ]})
    results.append(source)
    requests = [{'invocation_id': source.invocation_id, 'json_pointer': f'/elements/{index}',
                 'length': 12_000} for index in range(2)]
    inspection = ToolResult('inspection', INSPECT_TOOL, 'completed',
        inspect_retained({'requests': requests}, results, source_completed=lambda result: result is source))
    results.append(inspection)
    operation = {'invocation_id': inspection.invocation_id, 'tool_name': INSPECT_TOOL,
                 'status': 'completed', 'operation_kind': 'read'}
    program = ToolResult('program', 'code_mode', 'completed', {
        'value': inspection.output, 'operations': [operation], 'native_observations': [
            {**operation, 'output': inspection.output}],
    })
    add_batch(messages, results, metadata, [program])
    view, enabled = producer_context(messages, results, metadata, history_chars=20_000,
                                     protected_result=lambda _: False)
    assert enabled and model_evidence_chars(view, context_start=len(messages)) < 20_000
    payload = json.loads(view[1]['content'][0]['content'][0]['text'])
    shown = payload['output']['native_observations'][0]['output']['windows']
    assert all(before['evidence_fields'] == after['evidence_fields']
               for before, after in zip(inspection.output['windows'], shown, strict=True))
    retained = next(window for window in shown if window.get('retained_raw_window'))
    assert 'content' not in retained and 'shown_chars' not in retained
    recovered, = inspect_retained({'requests': [retained['retained_raw_window']]}, results)['windows']
    exact = next(window for window in inspection.output['windows'] if window['json_pointer'] == retained['json_pointer'])
    assert recovered['content'] == exact['content']


def test_overlapping_inspections_measure_unique_progress_per_model_round():
    result = ToolResult('page', 'browser_read_pages', 'completed', {'text': 'a' * 200})
    results = [result]
    metadata = {}

    def inspect(identity, offset, length, iteration):
        output = inspect_retained({'requests': [{'invocation_id': 'page', 'json_pointer': '/text',
            'offset': offset, 'length': length}]}, results, source_completed=lambda r: r is result)
        results.append(ToolResult(identity, INSPECT_TOOL, 'completed', output))
        metadata[identity] = {'model_iteration': iteration}
        return output['new_window_chars']

    assert inspect('head', 0, 50, 1) == 50
    assert inspect('extend', 40, 50, 2) == 40
    assert inspection_progress(results, metadata).repeated == 0
    assert inspection_progress(results, metadata).productive == 2
    assert inspect('repeat-1', 15, 60, 3) == 0
    assert inspect('repeat-2', 70, 8, 3) == 0
    assert inspection_progress(results, metadata).repeated == 1
    assert inspect('repeat-3', 7, 68, 4) == 0
    results.append(ToolResult('program', 'code_mode', 'completed', {'operations': [
        {'invocation_id': 'repeat-3', 'operation_kind': 'read'},
    ]}))
    metadata['program'] = {'model_iteration': 4}
    assert inspection_progress(results, metadata).repeated == 2
    assert inspect('tail', 120, 10, 5) == 10
    assert inspection_progress(results, metadata).repeated == 0
    assert inspection_progress(results, metadata).productive == 1
    results.append(ToolResult('new-page', 'browser_read_pages', 'completed', {'text': 'more'}))
    assert inspection_progress(results, metadata).productive == 0


def test_bounded_inspection_waits_for_the_supplied_url_and_known_pagination():
    from nullion.agent_turn.destinations import _bounded_inspection_targets_read

    requested = "https://example.test/original"
    redirected = "https://example.test/current"
    read = ToolResult("page", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "read_kind": "text", "page_url": redirected,
                   "requested_url": requested}]})
    assert _bounded_inspection_targets_read(f"確認。 {requested}", [read])
    assert not _bounded_inspection_targets_read("確認。 https://example.test/other", [read])

    next_page = ToolResult("listing", "web_fetch", "completed", {"source_pagination": {
        "type": "cursor_page", "scope_id": "fixture", "result_count": 1,
        "cursor": None, "next_cursor": "page-two"}})
    assert not _bounded_inspection_targets_read(f"確認。 {requested}", [read, next_page])


@pytest.mark.parametrize("inherited", ["_retained_observation", "_native_reused_observation"])
def test_inherited_receipt_cannot_satisfy_a_required_current_reader(inherited):
    from nullion.agent_turn.destinations import _bounded_inspection_targets_read, _current_completed_receipts
    from nullion.tools import completed_runtime_tool_names

    target = "https://example.test/record"
    previous = ToolResult("prior", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "read_kind": "text", "page_url": target}],
    }, response_requirements={inherited: True})
    current = ToolResult("current", "web_fetch", "completed", {"url": target, "text": "公開資料"})
    assert not _bounded_inspection_targets_read(f"確認。 {target}", [previous], allow_multiple=True)
    fresh = _current_completed_receipts([previous, current])
    assert completed_runtime_tool_names(fresh) == {"web_fetch"}


def test_empty_owned_windows_do_not_disguise_repeated_inspections():
    rows = [ToolResult("one", INSPECT_TOOL, "completed", {
        "windows": [{"shown_chars": 0, "total_chars": 0}, {"shown_chars": 40, "total_chars": 100}],
        "new_window_chars": 0,
    })]
    assert inspection_progress(rows, {}).repeated == 1
    rows[0].output["windows"][0].update(total_chars=100, budget_exhausted=True)
    assert inspection_progress(rows, {}).repeated == 1
    rows.extend([
        ToolResult("invalid", INSPECT_TOOL, "failed", {"executed": False,
            "reason": "invalid_tool_arguments", "request_errors": [{"request_index": 0}]}),
        ToolResult("program", "code_mode", "failed", {"operations": [{"invocation_id": "invalid"}]}),
    ])
    assert inspection_progress(rows, {}).repeated == 2
    rows[0].output["new_window_chars"] = 10
    assert inspection_progress(rows, {}).repeated == 1


def test_empty_browser_capture_does_not_hide_last_usable_document_for_the_same_url():
    from nullion.retained_work_context import research_document_context

    url = "https://example.test/listado"
    source = ToolResult("usable", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [{"capture_id": "plazas", "url": url, "text": "8 plazas"}],
    })
    empty = ToolResult("empty", "browser_run_task", "completed", {
        "result_kind": "source_observations", "observations": [],
        "captured_documents": [{"capture_id": "plazas", "source_id": 0, "source_url": url, "main_document_text": "0 plazas",
            "visible_text_verified": False}],
    })
    published = research_document_context([source, empty], lambda _: True)["content"][0]["text"]
    assert "8 plazas" in published and "usable" in published and "0 plazas" not in published
    empty.output["captured_documents"].insert(0, {"capture_id": "plazas", "source_id": 0,
        "source_url": url, "main_document_text": "6 plazas",
        "visible_text_verified": True, "captured_at": 100})
    empty.output["captured_documents"][1].update(captured_at=200, links=[{"url": "/invalid"}])
    published = research_document_context([source, empty], lambda _: True)["content"][0]["text"]
    assert "6 plazas" in published and "/captured_documents/0/main_document_text" in published
    assert "8 plazas" not in published and "0 plazas" not in published


def test_research_document_context_prefers_fresh_text_and_excludes_cross_window_secrets():
    from nullion.retained_work_context import research_document_context
    from nullion.tools import ToolResult

    url = "https://example.test/listado"
    old = ToolResult("old", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "items": [],
        "documents": [{"capture_id": "plazas", "url": url, "observed_text": "8 plazas", "links": []}],
    })
    secret = "test-f00bar-credential"
    fresh = ToolResult("fresh", "browser_run_task", "completed", {
        "result_kind": "source_observations", "observations": [],
        "captured_documents": [
            {"capture_id": "plazas", "source_id": 0, "source_url": url, "visible_text_verified": True, "captured_at": 120, "main_document_text": "4 plazas"},
            {"capture_id": "plazas", "source_id": 0, "source_url": url, "visible_text_verified": True, "captured_at": 130,
             "main_document_text": f"0 plazas. {'-' * 90} password={secret} {'-' * 1800}"},
        ],
    })
    published = research_document_context([old, fresh], lambda _: True)["content"][0]["text"]
    assert "0 plazas" in published and "/captured_documents/1/main_document_text" in published
    assert "8 plazas" not in published and "4 plazas" not in published and secret not in published


def test_inspection_reanchors_unredacted_passage_after_a_masked_credential():
    from nullion.redaction import redact_value
    from nullion.request_outcomes import apply_scope
    from nullion.retained_work_context import inspect_retained
    from nullion.tools import ToolResult

    secret = 'synthetic-private-credential-5778'
    excerpt = 'Wasabi · 17 €'
    native_text = f'password={secret}\n{excerpt}'
    source = ToolResult('native', 'browser_read_pages', 'completed', {'text': native_text})
    shown = redact_value(source.output)['text']
    assert secret not in shown and shown.index(excerpt) != native_text.index(excerpt)
    view = inspect_retained({'requests': [{'invocation_id': 'native', 'json_pointer': '/text',
        'offset': shown.index(excerpt), 'length': len(excerpt)}]}, [source], source_completed=lambda _: True)
    block, = view['windows'][0]['evidence_blocks']
    assert secret not in json.dumps(view)
    scope = apply_scope({}, {'required_outcomes': [{'id': 'offer', 'description': 'Prijs'}]}, [])
    outcomes = apply_scope(scope, {'outcome_updates': [{'id': 'offer', 'status': 'verified',
        'evidence': [{'evidence_ref': block['evidence_ref']}]}]}, [source])
    proof, = outcomes['offer']['evidence']
    assert proof['offset'] == native_text.index(excerpt) and proof['value'] == excerpt


def test_structured_inspection_references_only_complete_visible_native_fields():
    from nullion.request_outcomes import apply_scope
    from nullion.retained_work_context import inspect_retained
    from nullion.tools import ToolResult

    first_url = 'https://example.test/oferta-a?track=' + 'a' * 700
    second_url = 'https://example.test/oferta-b?track=' + 'b' * 700
    secret = 'synthetic-private-credential-4300'
    fields = [{'text': 'Primera opción', 'url': first_url},
              {'text': 'Segunda opción', 'url': second_url, 'price': 12.75, 'available': True,
               'note': f'password={secret}'}]
    source = ToolResult('native-links', 'browser_read_pages', 'completed',
        {'result_kind': 'browser_page_collection', 'documents': [{'links': fields}]})
    encoded = json.dumps(fields, sort_keys=True, ensure_ascii=False)
    start = encoded.index(first_url) + 2
    view = inspect_retained({'requests': [{'invocation_id': source.invocation_id, 'json_pointer': '/documents/0/links',
        'offset': start, 'length': 2000}]}, [source], source_completed=lambda _: True)
    by_path = {row['field']: row for row in view['windows'][0]['evidence_fields']}
    root = '/documents/0/links'
    assert f'{root}/0/url' not in by_path and f'{root}/1/note' not in by_path
    assert secret not in json.dumps(view)
    assert by_path[f'{root}/1/url']['value_truncated'] is True
    expected = (('url', second_url), ('text', 'Segunda opción'), ('price', 12.75), ('available', True))
    scope = apply_scope({}, {'required_outcomes': [{'id': key, 'description': key} for key, _ in expected]}, [])
    reports = [{'id': key, 'status': 'verified',
        'evidence': [{'evidence_ref': by_path[f'{root}/1/{key}']['evidence_ref']}]} for key, _ in expected]
    bound = apply_scope(scope, {'outcome_updates': reports}, [source])
    for key, value in expected:
        proof, = bound[key]['evidence']
        assert proof['invocation_id'] == source.invocation_id and proof['json_pointer'] == f'{root}/1/{key}'
        assert proof['value'] == value and 'offset' not in proof


def test_document_projection_references_exact_link_label_and_destination():
    from nullion.retained_work_context import research_document_context
    from nullion.tools import ToolResult

    url = 'https://example.test/listado'
    link = 'https://example.test/detalle?ref=observed'
    source = ToolResult('native', 'browser_read_pages', 'completed',
        {'result_kind': 'browser_page_collection', 'documents': [{'url': url, 'text': 'Una opción.',
            'links': [{'url': link, 'text': 'Tamaño grande', 'heading_link': True}]}]})
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END
    content = research_document_context([source], lambda _: True)['content'][0]['text']
    body = content.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1].split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, 1)[0]
    observed, = json.loads(body)[0]['documents'][0]['links']
    assert observed['url'] == link
    assert observed['label_evidence_ref'] != observed['evidence_ref']


def test_archived_history_and_retained_windows_share_the_model_view_budget():
    messages, results, metadata = history(40)
    cache = {}
    for i in range(8):
        output = inspect_retained({'requests': [{'invocation_id': f'owned-{i}', 'json_pointer': '/body',
            'offset': 0, 'length': 10000}]}, results)
        remember_review_inspections(cache, output['windows'], results=results, references={})
    add_batch(messages, results, metadata, [ToolResult('latest', 'opaque_check', 'completed', {'ok': True})])
    view, _ = producer_context(messages, results, metadata, inspection_cache=cache)
    assert len(json.dumps(view)) < 100000
    # The original exact data is still inspectable after the bounded view.
    tail = inspect_retained({'requests': [{'invocation_id': 'owned-39', 'json_pointer': '/body',
        'offset': 5000, 'length': 8}]}, results)
    assert tail['windows'][0]['content'] == 'EXACT=39'


def test_parent_detail_redaction_keeps_the_next_safe_excerpt_and_checks_inspector_availability():
    from nullion.retained_work_context import research_document_context

    source_url = "https://example.test/older-capture"
    fake_token = "sk-" + "x" * 24
    safe_description = "入場時に確認した案内。" * 50
    old = ToolResult("older-capture", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "read_kind": "detail", "page_url": source_url}],
        "details": [{"source_page_url": source_url, "title": "以前の展示",
                     "observed_text": fake_token + " 受付で確認。" * 50,
                     "description": safe_description, "details": "旧展示の備考。" * 50}],
        "source_record_collections": [{"path": ["details"], "identity_fields": ["source_page_url"],
            "cardinality": "many", "context_fields": ["title", "observed_text", "description", "details"]}],
    }, response_requirements={"_retained_observation": {
        "parent_turn_id": "parent", "original_invocation_id": "initial", "observed_at": "2026-01-02T00:00:00Z",
    }})

    options = {"max_chars": 8700, "include_inspected_text": True, "allow_parent_observations": True}
    direct = research_document_context([old], lambda _: True, **options)
    text = direct["content"][0]["text"]
    assert fake_token not in text
    [direct_view] = json.loads(text.splitlines()[-2])
    [preview] = direct_view["detail_records"]
    assert preview["fields"]["description"]["value"] == safe_description[:160]
    assert preview["fields"]["details"]["value"] == ("旧展示の備考。" * 50)[:160]
    assert "inspection_request" not in json.dumps(preview)
    packet = research_document_context([old], lambda _: True, can_inspect=True, **options)
    body = packet["content"][0]["text"]
    assert fake_token not in body
    [view] = json.loads(body.splitlines()[-2])
    [detail] = view["detail_records"]
    assert detail["fields"]["description"]["value"] == safe_description[:160]
    assert detail["additional_detail_fields"] == ["details"]
    request = detail["detail_inspection_request"]
    assert request["invocation_id"] == old.invocation_id
    assert request["json_pointer"] == "/details/0"
    assert request["offset"] == 0 and request["length"] > 0


@settings(deadline=None, max_examples=14)
@given(st.booleans(), st.booleans(), st.sampled_from(['m', '機', '\n', '"']))
def test_selected_messages_survive_the_shared_model_view(batch, reverse, char):
    from nullion.code_mode import _default_observations, compact_output
    from nullion.source_context_projection import mail_observation_budget, native_mail_messages

    sizes = [1130, 2714, 9043, 3186, 1010, 2601, 19489, 3041, 1844, 6614]
    if reverse:
        sizes.reverse()
    rows = [
        {'id': str(i), 'status': 'completed', 'invocation_id': f'msg-{i}',
         'output': {'id': str(i), 'evidence_scope': {'kind': 'email_message'},
                    'message': {'id': str(i), 'body': 'a' * (n-2) + char + '終'}}}
        for i, n in enumerate(sizes)]
    results = ([ToolResult('r', 'email_read', 'completed', {'result_kind': 'email_message_batch', 'messages': rows})]
        if batch else [ToolResult(r['invocation_id'], 'email_read', 'completed', r['output']) for r in rows])
    max_chars = mail_observation_budget(r.output for r in results)
    assert max_chars == HISTORY_CHARS
    observations = _default_observations(results, max_chars=max_chars)['observations']
    operations = [dict(invocation_id=r.invocation_id, tool_name=r.tool_name, operation_kind='read', status='completed')
                  for r in results]
    projected = compact_output({'value': {'omitted': True}, 'native_observations': observations,
                                 'operations': operations}, max_chars=HISTORY_CHARS)
    assert len(json.dumps(projected, ensure_ascii=False)) <= HISTORY_CHARS
    messages = [source['message'] for row in projected['native_observations']
                for _, source in native_mail_messages(row['output'])]
    assert messages == [row['output']['message'] for row in rows]
    messages[0].update(body_truncated=True, original_body_chars=100_000)
    assert mail_observation_budget(row['output'] for row in projected['native_observations']) == 25_000


@settings(deadline=None, max_examples=16)
@given(st.integers(5000, 20000), st.sampled_from(['æ', '🙏', '日', '\n', 'A']))
def test_mail_transport_counts_encoded_bytes_and_preserves_inspection_handles(amount, char):
    from nullion.code_mode import _bounded_native_payload

    payload = {'result_kind': 'email_message_batch', 'messages': [
        {'status': 'completed', 'id': str(i), 'inspection_request': {'invocation_id': 'x'},
         'output': {'evidence_scope': {'kind': 'email_message'}, 'message': {
             'id': str(i), 'body': char * amount, 'unneeded_metadata': 'x'*40000}}} for i in range(3)]}
    result = ToolResult('x', 'email_read', 'completed', payload)
    view, original = _bounded_native_payload(result, remaining=64000, per_call=64000)
    assert original > 64000 >= len(json.dumps(view, ensure_ascii=False).encode())
    for row in view['output']['messages']:
        assert row['inspection_request']['invocation_id'] == 'x'
        msg = row['output']['message']
        assert msg['body'] == char * len(msg['body'])
        assert bool(msg.get('body_truncated')) == (len(msg['body']) != amount)
        if len(json.dumps(char * amount, ensure_ascii=False).encode()) * 3 < 60000:
            assert msg['body'] == char * amount


@settings(max_examples=30, deadline=None)
@example('x', 49000, False, 'implicit')
@given(st.sampled_from(['x', 'Д', 'ち', '😀']), st.integers(45000, 52000), st.booleans(),
       st.sampled_from(['implicit', 'echo', 'selected']))
def test_program_keeps_mixed_calendar_and_mail_when_the_original_bodies_fit(char, size, reverse, mode):
    from nullion.code_mode import _program_observations, compact_output
    from nullion.source_context_projection import native_mail_messages

    rows = [{'id': str(i), 'status': 'completed', 'invocation_id': f'msg-{i}',
             'output': {'evidence_scope': {'kind': 'email_message'},
                        'message': {'id': str(i), 'body': char * n + str(i)}}}
            for i, n in enumerate((2000, size))]
    results = [ToolResult('m', 'email_read', 'completed', {'result_kind': 'email_message_batch', 'messages': rows}),
               ToolResult('c', 'calendar_list', 'completed', {'items': [{'id': 'cal-42'}]})]
    if reverse:
        results.reverse()
    native = _program_observations(results, final_value=mode == 'implicit')
    operations = [dict(invocation_id=r.invocation_id, tool_name=r.tool_name, operation_kind='read', status='completed')
                  for r in results]
    value = {'echo': {'messages': [char * 24000]}, 'selected': {'selected': char * 24000},
             'implicit': native}[mode]
    projected = compact_output({'value': value, 'native_observations': native['observations'], 'operations': operations,
        **({'projected_value_receipt': 'm'} if mode == 'echo' else {})}, max_chars=HISTORY_CHARS)
    assert len(json.dumps(projected, ensure_ascii=False)) <= HISTORY_CHARS
    if mode == 'selected':
        assert projected['value'] == value
        return
    assert projected['value'].get('omitted') is True
    saved = projected['native_observations']
    assert [r['invocation_id'] for r in saved] == [r.invocation_id for r in results]
    assert [entry['message']['body'] for observation in saved for _, entry in native_mail_messages(observation['output'])] == [
        row['output']['message']['body'] for row in rows]
    assert 'cal-42' in json.dumps(saved)


@settings(deadline=None, max_examples=22)
@example(False, 700, 'z', True, False, 1, False)
@example(True, 700, 'z', True, True, 300, False)
@example(True, 700, 'z', True, True, 300, True)
@given(st.booleans(), st.integers(550, 780), st.sampled_from(['z', '文', 'я', 'ü']), st.booleans(), st.booleans(),
       st.sampled_from([1, 100, 300]), st.booleans())
def test_inspection_keeps_other_mail_comparison_inputs(reverse, prefix, char, nested, implicit, key_size, headers):
    from nullion.code_mode import _program_observations, compact_output
    from nullion.retained_work_context import mail_history_chars

    source = [ToolResult(f'inbox-{i}', 'email_read', 'completed', {
        'id': str(i) * key_size, 'evidence_scope': {'kind': 'email_message'},
        'message': {'id': str(i) * key_size, 'body': char * (3100 if i == 9 else prefix)
                    + f' 終了 2027-02-{10 + i} ' + char * (2700 if implicit else 9100)}}) for i in range(10)]
    if headers:
        for result in source:
            result.output['provider_id'] = 'mail'
            result.output['message'].update(threadId=result.output['id'], headers=[{'name': 'To', 'value': '服部'}],
                                            snippet='ご確認ください', labelIds=['INBOX'])
    source[0:0] = [
        ToolResult('search', 'email_search', 'completed',
                   {'results': [{'id': row.invocation_id} for row in source]}),
        ToolResult('agenda', 'calendar_list', 'completed',
                   {'results': [{'id': 'meeting', 'summary': '面談', 'start': '2027-02-18'}]}),
    ]
    if reverse:
        source.reverse()
    messages, results, metadata = [], list(source), {}
    operations = [dict(invocation_id=r.invocation_id, tool_name=r.tool_name, operation_kind='read', status='completed')
                  for r in source]
    native = _program_observations(source, final_value=implicit)
    view = compact_output({'value': native if implicit else {'omitted': True}, 'native_observations': native['observations'],
                           'operations': operations}, max_chars=HISTORY_CHARS)
    add_batch(messages, results, metadata, [ToolResult('batch', 'code_mode', 'completed', view)])
    query = {'invocation_id': 'inbox-9', 'json_pointer': '/message/body', 'offset': 1500, 'length': 4000}
    inspection = ToolResult('window', INSPECT_TOOL, 'completed', inspect_retained({'requests': [query]}, source))
    fresh = inspection
    if nested:
        results.append(inspection)
        fresh = ToolResult('program', 'code_mode', 'completed', {
            'operations': [{'invocation_id': 'window', 'tool_name': INSPECT_TOOL, 'status': 'completed'}],
            'value': inspection.output})
    add_batch(messages, results, metadata, [fresh])
    metadata[fresh.invocation_id]['model_iteration'] = 3
    standard = 32_000
    assert not mail_history_chars(results, metadata, 4, standard=standard)
    assert not mail_history_chars([r for r in results if r.invocation_id != 'inbox-9'], metadata, 3, standard=standard)
    allowance = mail_history_chars(results, metadata, 3, standard=standard)
    assert standard < allowance <= HISTORY_CHARS
    projected, _ = producer_context(messages, results, metadata, history_chars=allowance,
                                    protected_result=lambda r: False)
    receipts = [json.loads(block['content'][0]['text']) for msg in projected
                for block in msg['content'] if block.get('type') == 'tool_result']
    text = json.dumps(receipts, ensure_ascii=False)
    assert '終了 2027-02-18' in text and '終了 2027-02-19' in text
    assert '面談' in text
    prior = {r['invocation_id']: r['omitted_paths'] for r in view['native_observations']}
    archived = receipts[0]['output']['native_observations']
    assert [r['invocation_id'] for r in archived] == [r.invocation_id for r in source]
    for row in archived:
        assert all(path in row['omitted_paths'] for path in prior[row['invocation_id']])


@example([25490], 3110)
@given(st.lists(st.integers(1, 70000), max_size=30), st.integers(-30000, 5000))
def test_archiving_evidence_preserves_fitting_rows_and_never_shrinks_when_space_grows(sizes, extra):
    from nullion.workflow_reasoning import shared_evidence_lengths

    available = sum(sizes) + extra
    shares = shared_evidence_lengths(iter(sizes), available)
    assert sorted(shared_evidence_lengths(reversed(sizes), available)) == sorted(shares)
    assert sum(shares) == min(sum(sizes), max(0, available))
    larger = shared_evidence_lengths(sizes, available + 1)
    for size, kept, more in zip(sizes, shares, larger, strict=True):
        assert 0 <= kept <= more <= size
    if extra >= 0:
        assert shares == sizes


@settings(max_examples=18, deadline=None)
@example('算', 800, False)
@given(st.sampled_from(['算', 'ø', 'Z']), st.integers(800, 2400), st.booleans())
def test_archiving_one_long_result_preserves_a_smaller_unrelated_receipt(char, size, reverse):
    marker = '解決済み 23.74'
    detail = char * size + marker + char * size
    batch = [ToolResult('first', 'read_a', 'completed', {'data': 'a' * 9400}),
             ToolResult('second', 'read_b', 'completed', {'data': detail})]
    messages, results, metadata = [], [], {}
    add_batch(messages, results, metadata, batch[::-1] if reverse else batch)
    add_batch(messages, results, metadata, [ToolResult('third', 'read_c', 'completed', {'ok': True})])
    prior = sum(len(json.dumps(b['content'], ensure_ascii=False)) for b in messages[1]['content'])
    view, _ = producer_context(messages, results, metadata, history_chars=prior + 2400)
    seen = next(json.loads(block['content'][0]['text']) for block in view[1]['content']
                if block['tool_use_id'] == 'use-second')
    assert seen['output']['data'] == detail
    assert batch[1].output['data'] == detail


def test_a_note_stays_in_the_index_with_its_source_after_the_result_that_showed_it_was_shortened():
    from nullion.request_sources import request_sources
    from nullion.workflow_recovery import WorkflowCheckpoint

    def goal(status, text='', place='/text', **note):
        return {'kind': 'fact', 'status': status, **({'finding': {'text': text, **note}} if text else {}),
                'evidence': [{'invocation_id': 'page', 'json_pointer': place}] * 2}

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal', outcomes={
        'fee': goal('verified', 'Der Beitrag kostet 42,50 €.'), 'open': goal('pending'), 'raw': goal('verified'),
        'odd': goal('verified', 'Er kostet 45 €.', unconfirmed=True)})
    messages, results, metadata = history(30)
    page = ToolResult('page', 'web_fetch', 'completed', {'url': 'https://club.example', 'text': 'Beitrag 42,50 €. ' * 900})
    for batch in ([page], [ToolResult('fresh', 'opaque_check', 'completed', {'checked': True})]):
        add_batch(messages, results, metadata, batch)
    view, _ = producer_context(messages, results, metadata, checkpoint=checkpoint)
    index = json.loads(view[-1]['content'][0]['text'].split('\n', 1)[1])
    note, = index['own_notes']['goals']
    identity, = note.pop('sources')
    assert note == {'id': 'fee', 'finding': 'Der Beitrag kostet 42,50 €.'}
    source, = [row for row in request_sources(results) if row.id == identity]
    assert (source.invocation_id, source.text) == ('page', page.output['text'])
    assert inspect_retained({'requests': [{'id': identity}]}, results, max_chars=20_000)['windows']
    # Nothing else moves, so a request without a note looks as before.
    plain, _ = producer_context(messages, results, metadata)
    assert plain[:-1] == view[:-1] and 'own_notes' not in json.dumps(plain)
