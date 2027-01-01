"""A native step and an end-to-end requested outcome have separate identities."""
from tests.research_review_fixtures import prior_review
from nullion.research_presentation import _site_name as site_of
import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from nullion.request_outcomes import _review_retained_items
from nullion.request_outcomes import (
    apply_scope, incomplete_research_reply, pending, refresh, research_findings,
    satisfied, snapshot,
)
from nullion.tools import ToolResult, ToolInvocation, ToolSideEffectClass
from nullion.workflow_recovery import WorkflowCheckpoint


def result(ident='read-1', status='completed', output=None):
    return ToolResult(ident, 'read', status, output or {'price': 37, 'state': 'ready'})


def evidence(ident='read-1', pointer='/price', value=37):
    return {'invocation_id': ident, 'json_pointer': pointer, 'value': value}


def update(ident, status='verified', refs=None):
    return {'outcome_updates': [{'id': ident, 'status': status, 'evidence': refs or [evidence()]}]}


def captured(receipt, pointer, value):
    from nullion.request_outcomes import register_field_reference
    key = register_field_reference(receipt, pointer, value)
    assert key
    return {'evidence_ref': key}


def passage(receipt, pointer, quote):
    from nullion.request_outcomes import _pointer, register_excerpt_reference
    key = register_excerpt_reference(receipt, pointer, 0, _pointer(receipt.output, pointer))
    assert key
    return {'evidence_ref': key, 'quote': quote}


UNKNOWN_REF = {'evidence_ref': 'E0000000000000000'}


def test_research_fallback_uses_preferences_and_removes_browser_capture_annotations(tmp_path, monkeypatch):
    from nullion import preferences
    from nullion.request_outcomes import research_findings

    prefs = tmp_path / 'preferences.json'
    prefs.write_text(json.dumps({'emoji_level': 'expressive', 'response_structure': 'numbered',
                                 'markdown_style': 'plain'}))
    monkeypatch.setattr(preferences, '_PREFS_PATH', prefs)
    captured = '公開日 [Highlight start] 12月4日 [Highlight end]'
    source = ToolResult('page', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [
            {'url': 'https://catalog.example/releases', 'text': captured}]})
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'date', 'description': '公開日'}]}, [])
    checkpoint.outcomes = apply_scope(checkpoint.outcomes, update('date', refs=[
        evidence('page', '/documents/0/text', captured)]), [source])
    text = incomplete_research_reply(checkpoint, research_findings(checkpoint, [source], lambda _: True))
    assert text.startswith('🔎\n\n1. ')
    assert '公開日 12月4日' in text and 'Highlight' not in text
    assert source.output['documents'][0]['text'] == captured
    prefs.write_text(json.dumps({'emoji_level': 'none'}))
    assert '🔎' not in incomplete_research_reply(checkpoint, ['公開日 12月4日'])


@pytest.mark.parametrize('descriptions', [('料金', '在庫'), ('precio', 'disponibilidad')])
def test_individual_outcomes_remain_required_after_successful_tool_call(descriptions):
    rows = apply_scope({}, {'required_outcomes': [
        {'id': str(index), 'description': description} for index, description in enumerate(descriptions)]}, [])
    first, second = list(rows)
    rows = apply_scope(rows, update(first), [result()])
    assert set(pending(rows)) == {second} and not satisfied(rows)
    rows = apply_scope(rows, update(second, refs=[evidence(pointer='/state', value='ready')]), [result()])
    assert satisfied(rows)


@pytest.mark.parametrize('mode', ['complete', 'content_search', 'limit'])
def test_filename_search_zero_count_can_cite_its_native_scope(tmp_path, mode):
    from nullion.agent_turn.context import _compact_tool_output_for_model_context
    from nullion.request_outcomes import apply_research_answer
    from nullion.tools import _build_file_search_handler

    filename = '計画.pdf'
    handler = _build_file_search_handler(workspace_root=tmp_path, include_principal_workspace=False)
    arguments = {'pattern': filename, 'search_contents': mode == 'content_search'}
    if mode == 'limit':
        (tmp_path / filename).touch()
        (tmp_path / ('別の' + filename)).touch()
        arguments['limit'] = 1
    native = handler(ToolInvocation('search', 'file_search', 'operator', arguments))
    compact = _compact_tool_output_for_model_context(native.tool_name, native.output)
    assert compact['pattern'] == filename
    point = WorkflowCheckpoint('run', 'chat', 'goal')
    point.outcomes = apply_scope({}, {'required_outcomes': [{'id': 'exists', 'description': filename}]}, [])
    if mode != 'complete':
        assert native.output['search_coverage']['complete'] is False
        assert 'match_count' not in compact and 'match_count' not in native.output
        return

    assert compact['match_count'] == native.output['match_count'] == 0
    legacy = _compact_tool_output_for_model_context(
        native.tool_name, {key: value for key, value in native.output.items() if key != 'match_count'})
    assert '/matches' not in legacy['completion_guidance']
    assert 'match_count' not in legacy
    answer = '指定された場所では計画.pdfは見つかりませんでした。'
    errors = []
    from nullion.agent_turn.context import _tool_result_message_payload
    ref = json.loads(_tool_result_message_payload(native))['native_evidence_refs'][0]
    assert ref['field'] == 'match_count'
    assert apply_research_answer({'answer': answer, **update(
        'exists', refs=[{'evidence_ref': ref['evidence_ref']}])},
        point, [native], None, lambda row: row.tool_name == 'file_search', citation_errors=errors) == answer
    assert satisfied(point.outcomes) and not errors


def test_research_source_groups_publish_exact_values_for_each_subject():
    from nullion.request_outcomes import apply_research_answer

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'values', 'description': 'それぞれの合計'}]}, [])
    docs = [{'url': 'https://results.test/a', 'text': '北\n合計 ¥1180'},
            {'url': 'https://results.test/b', 'text': '南\n合計 ¥1370'}]
    read = ToolResult('read', 'browser_read_pages', 'completed',
                      {'result_kind': 'browser_page_collection', 'documents': docs})
    fields = [passage(read, f'/documents/{i}/text', value)
              for i, value in enumerate(('¥1180', '¥1370'))]
    groups = [{'subject': subject, 'fields': [{'label': '合計', 'evidence': field}]}
              for subject, field in zip(('北', '南'), fields, strict=True)]
    groups[1]['fields'].append({'label': '未確認', 'evidence': {**fields[1], 'quote': '¥9000'}})
    reply = apply_research_answer({
        'answer': '差額は ¥190 です。', 'outcome_updates': update('values', refs=fields)['outcome_updates'],
        'source_groups': groups}, checkpoint, [read], None, lambda row: row.status == 'completed')
    north, south, summary = reply.split('\n\n')
    assert all(value in north for value in ('北', '¥1180', 'https://results.test/a'))
    assert all(value in south for value in ('南', '¥1370', 'https://results.test/b'))
    assert '¥1370' not in north and '¥1180' not in south and '¥9000' not in reply
    assert '¥190' in summary and satisfied(checkpoint.outcomes)


@pytest.mark.parametrize('scoped', [False, True])
def test_account_evidence_stays_out_of_visible_source_groups(scoped):
    from nullion.agent_turn.context import _tool_result_message_payload
    from nullion.agent_turn.recovery import _FocusedRecoveryToolRegistry
    from nullion.request_outcomes import apply_research_answer, research_answer_definition, research_has_account_reads
    from nullion.tools import ToolRegistry, register_email_plugin

    registry = ToolRegistry()
    register_email_plugin(registry, email_searcher=lambda *_: [])
    record = {'subject': 'Aviso de privacidad', 'from': 'Persona <sender@example.test>',
              'date': 'Mon, 7 Dec 2026 13:23:45 +0000'}
    read = ToolResult('mail', 'email_search', 'completed', {'results': [record]})
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'digest', 'description': 'Resume mi correo reciente'}]}, [])
    if scoped:
        registry = _FocusedRecoveryToolRegistry(registry, set())
    assert research_has_account_reads([read], lambda _: True, registry)
    assert 'source_groups' not in research_answer_definition(checkpoint, account_reads=True)['input_schema']['properties']
    display = json.loads(_tool_result_message_payload(read))['output']['results'][0]
    reference = {'evidence_ref': display['evidence_refs']['date']}
    assert display['date'] == record['date']
    answer = f'El aviso de privacidad llegó el {record["date"]}.'
    errors = []
    reply = apply_research_answer({
        'answer': answer, **update('digest', refs=[reference]),
        'source_groups': [{'subject': record['from'], 'fields': [
            {'label': field, 'evidence': captured(read, f'/results/0/{key}', record[key])}
            for field, key in [('Remitente', 'from'), ('Fecha', 'date')]
        ]}],
    }, checkpoint, [read], registry, lambda _: True, citation_errors=errors)
    assert reply == answer
    assert not errors and satisfied(checkpoint.outcomes)

    page = ToolResult('page', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [{'url': 'https://notice.example.test', 'text': 'Public notice'}]})
    mixed = {'subject': record['from'], 'fields': [
        {'label': 'Avis public', 'evidence': captured(page, '/documents/0/text', 'Public notice')},
        {'label': 'Autor', 'evidence': captured(read, '/results/0/from', record['from'])},
    ]}
    assert research_has_account_reads([page, read], lambda _: True, registry)
    assert apply_research_answer({'answer': answer, 'outcome_updates': [], 'source_groups': [mixed]},
        checkpoint, [page, read], registry, lambda _: True) == answer


def test_shared_native_evidence_counts_once_and_distinct_evidence_keeps_its_budget():
    from nullion.request_outcomes import (MAX_OUTCOME_BYTES, apply_research_answer, outcome_bytes,
                                          register_excerpt_reference)

    chunks = [f'Mätvärde {row:02d} ' + 'observerat ' * 126 for row in range(21)]
    source = ToolResult('native', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': 'https://source.test/records', 'text': ''.join(chunks)}],
    })
    refs, offset = [], 0
    for chunk in chunks:
        refs.append(register_excerpt_reference(source, '/documents/0/text', offset, chunk))
        offset += len(chunk)
    ids = ['dates', 'locations', 'comparison']
    declared = {'required_outcomes': [{'id': name, 'description': name} for name in ids]}
    shared = WorkflowCheckpoint('run', 'chat', 'goal', outcomes=apply_scope({}, declared, []))
    apply_research_answer({'answer': 'Mätresultatet är verifierat.',
        'proofs': [{'outcomes': ids, 'refs': refs[:7]}]}, shared, [source], None, lambda _: True)
    assert satisfied(shared.outcomes)
    assert all(len(row['evidence']) == 7 for row in shared.outcomes.values())
    assert outcome_bytes(shared.outcomes) < 24_000 < len(json.dumps(shared.outcomes, ensure_ascii=False).encode())

    def prove(chunks, count):
        source = ToolResult('other', 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection',
            'documents': [{'url': 'https://source.test/other', 'text': ''.join(chunks)}],
        })
        refs = [register_excerpt_reference(source, '/documents/0/text', sum(map(len, chunks[:index])), chunk)
                for index, chunk in enumerate(chunks)]
        distinct, errors = WorkflowCheckpoint('other', 'chat', 'goal', outcomes=apply_scope({}, declared, [])), []
        apply_research_answer({'answer': 'Mätresultat.', 'proofs': [
            {'outcomes': [name], 'refs': refs[index * count:(index + 1) * count]} for index, name in enumerate(ids)
        ]}, distinct, [source], None, lambda _: True, citation_errors=errors)
        assert set(pending(distinct.outcomes)) == {row['id'] for row in errors}
        return distinct

    # Sixteen whole passages in a script with three bytes per character fit. The total still has a limit.
    wide = [f'{row:02d}' + '測' * 1400 for row in range(48)]
    assert not pending(prove(chunks, 7).outcomes)
    full = prove(wide, 16)
    assert set(pending(full.outcomes)) == {'locations', 'comparison'}
    assert 60_000 < outcome_bytes(full.outcomes) <= MAX_OUTCOME_BYTES


def test_shared_research_proof_is_smaller_and_uses_the_same_native_verifier():
    from nullion.request_outcomes import apply_research_answer, register_excerpt_reference, research_publication_sizes

    url = 'https://results.test/registro'
    fact = 'Observación válida, total 37 y costo 50.'
    read = ToolResult('read', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [{'url': url, 'text': fact}]})
    reference = register_excerpt_reference(read, '/documents/0/text', 0, fact)
    declarations = {'required_outcomes': [{'id': identity, 'description': description}
        for identity, description in (('total', 'Total observado'), ('cost', 'Costo observado'))]}

    def publish(*, compact):
        checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
        checkpoint.outcomes = apply_scope({}, declarations, [])
        arguments = {'answer': fact}
        if compact:
            arguments['proofs'] = [{'outcomes': ['total', 'cost'], 'refs': [reference]}]
        else:
            arguments['outcome_updates'] = [{'id': identity, 'status': 'verified',
                'evidence': [{'evidence_ref': reference}]} for identity in ('total', 'cost')]
        reply = apply_research_answer(arguments, checkpoint, [read], None, lambda _: True)
        sizes = research_publication_sizes([{'type': 'tool_use', 'name': 'present_research_answer', 'input': arguments}])
        return reply, checkpoint.outcomes, sizes

    compact_reply, compact_outcomes, compact_sizes = publish(compact=True)
    legacy_reply, legacy_outcomes, legacy_sizes = publish(compact=False)
    assert compact_reply == legacy_reply == fact
    assert compact_outcomes == legacy_outcomes and satisfied(compact_outcomes)
    assert sum(compact_sizes.values()) < sum(legacy_sizes.values()) * .75

    checkpoint = WorkflowCheckpoint('invalid', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, declarations, [])
    errors = []
    arguments = {'answer': fact, 'proofs': [{'outcomes': ['total', 'cost'], 'refs': ['E0000000000000000']}]}
    apply_research_answer(arguments, checkpoint, [read], None, lambda _: True, citation_errors=errors)
    assert set(pending(checkpoint.outcomes)) == {row['id'] for row in errors} == {'total', 'cost'}


@pytest.mark.parametrize('mode', ['one', 'emphasized', 'ambiguous', 'explicit', 'discovery', 'not_rendered'])
def test_research_source_link_uses_the_visible_observed_url(mode):
    from nullion.request_outcomes import apply_research_answer, research_outcomes_supported

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'citation', 'kind': 'source_link', 'description': 'Fuente de la recomendación'}]}, [])
    urls = ['https://results.test/uno?v=37', 'https://results.test/dos?v=44']
    read = ToolResult('pages', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'detail', 'page_url': url} for url in urls],
        'details': [{'source_page_url': url, 'observed_text': 'Datos observados'} for url in urls],
    })
    discovery = ToolResult('search', 'web_search', 'completed', {
        'result_kind': 'public_search_results', 'results': [{'url': 'https://results.test/solo-listado'}],
    })
    rendered = urls if mode in {'ambiguous', 'explicit'} else urls[:1] if mode == 'one' else []
    if mode == 'emphasized':
        rendered = [f'**{urls[0]}**']
    updates = (update('citation', refs=[captured(read, '/details/0/source_page_url', urls[0])])
               if mode in {'explicit', 'not_rendered'} else {'outcome_updates': []})
    reply = apply_research_answer({'answer': '資料 ' + ' '.join([*rendered,
        *(['https://results.test/solo-listado'] if mode == 'discovery' else [])]), **updates},
        checkpoint, [read, discovery], None, lambda _: True)
    verified = mode in {'one', 'emphasized', 'explicit', 'not_rendered'}
    assert research_outcomes_supported(checkpoint, [read, discovery], lambda _: True) is verified
    if verified:
        assert urls[0] in reply and checkpoint.outcomes['citation']['evidence'][0]['value'] == urls[0]



def test_source_link_correction_offers_exact_opened_urls_without_promoting_discovery_links():
    from nullion.request_outcomes import apply_research_answer

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'links', 'kind': 'source_link', 'description': 'Enlaces directos confirmados'}]}, [])
    first, second, listing = (f'https://results.test/{page}' for page in ('uno', 'dos', 'solo-listado'))
    read = ToolResult('pages', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in (first, second)],
        'documents': [{'url': url, 'text': 'Article publié', 'links': [{'url': listing}]}
                      for url in (first, second)],
    })
    answer = f'Articles : {first} {second} {listing}'
    invalid = captured(read, '/documents/0/links/0/url', listing)
    errors, diagnostics = [], []
    apply_research_answer({'answer': answer, **update('links', refs=[invalid])},
        checkpoint, [read], None, lambda _: True, citation_errors=errors, citation_diagnostics=diagnostics)
    assert checkpoint.outcomes['links']['status'] == 'pending'
    assert diagnostics == ['Cite the exact URL of the page actually read']
    correction, = errors
    assert 'opened_link_evidence' not in correction
    refs = [captured(read, f'/documents/{i}/url', url) for i, url in enumerate((first, second))]
    apply_research_answer({'answer': answer, **update('links', refs=refs)},
        checkpoint, [read], None, lambda _: True)
    assert satisfied(checkpoint.outcomes)


def test_rendered_opened_links_use_captured_ids_on_the_same_receipt_without_model_retry():
    from nullion.request_outcomes import apply_research_answer

    urls = ['https://results.test/uno', 'https://results.test/dos']
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'links', 'kind': 'source_link', 'description': '公開記事のリンク'}]}, [])
    native = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': url, 'text': '確認済みの記事'} for url in urls],
    })
    refs = [captured(native, f'/documents/{i}/url', url) for i, url in enumerate(urls)]
    errors = []
    repeated_read = ToolResult('later-read', native.tool_name, 'completed', native.output)
    answer = apply_research_answer({'answer': '\n'.join(urls), **update('links', refs=refs)},
        checkpoint, [native, repeated_read], None, lambda _: True, citation_errors=errors)
    assert not errors and satisfied(checkpoint.outcomes)
    assert [ref['json_pointer'] for ref in checkpoint.outcomes['links']['evidence']] == [
        '/documents/0/url', '/documents/1/url']
    assert {ref['invocation_id'] for ref in checkpoint.outcomes['links']['evidence']} == {'read'}
    assert all(url in answer for url in urls)


def test_citation_marker_cannot_rewrite_a_native_link_or_render_a_stale_receipt():
    from nullion.request_outcomes import apply_research_answer, research_citation_catalog

    url = 'https://results.test/source?items=a%2Fb&number=3'
    bracket_url = 'https://results.test/docs/[[E0123456789abcdef]]'
    signed = 'https://results.test/private?X-Amz-Signature=private'
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'links', 'kind': 'source_link', 'description': '一次資料'},
    ]}, [])
    checkpoint.discovered_sources = {'observed_sources': [{'url': bracket_url}]}
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': value, 'text': '公開資料'} for value in (url, bracket_url, signed)],
    })
    catalog = research_citation_catalog(checkpoint, [read], lambda _: True)
    key, = catalog
    assert catalog[key] == {'kind': 'source_link', 'url': url}
    wrapped = f'出典は[公開資料]([[{key}]])です。'
    assert apply_research_answer({'answer': wrapped, 'outcome_updates': []},
        checkpoint, [read], None, lambda _: True, citation_catalog=catalog
    ) == f'出典は[公開資料]({url})です。'
    assert apply_research_answer({'answer': f'出典は [[{key}]]({url})です。', 'outcome_updates': []},
        checkpoint, [read], None, lambda _: True, citation_catalog=catalog
    ) == f'出典は [results.test]({url})です。'
    repeated = f'参照 [[{key}]] [[{key}]]\n\n詳細 [[{key}]]'
    assert apply_research_answer({'answer': repeated, 'outcome_updates': []},
        checkpoint, [read], None, lambda _: True, citation_catalog=catalog
    ) == f'参照 [results.test]({url})\n\n詳細 [results.test]({url})'
    read.output['documents'][0]['url'] = 'https://results.test/changed'
    assert apply_research_answer({'answer': wrapped, 'outcome_updates': []},
        checkpoint, [read], None, lambda _: True, citation_catalog=catalog
    ) == '出典は公開資料です。'
    answer = apply_research_answer({'answer': f'[資料]({bracket_url}) [[{key}]]', 'outcome_updates': []},
        checkpoint, [read], None, lambda _: True, citation_catalog=catalog)
    assert answer == f'[results.test]({bracket_url})'


@pytest.mark.parametrize('other_proof', [
    'none', 'same_url', 'selector', 'different_page', 'different_receipt', 'multiple_pages',
    'failed_page', 'ambiguous_page',
])
def test_browser_operation_metadata_requires_independent_content_from_its_own_page(other_proof):
    from nullion.request_outcomes import apply_research_answer, register_field_reference

    first, second = 'https://example.test/first', 'https://example.test/second'
    output = {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in (first, second)],
        'documents': [{'url': url, 'text': '受付は終了しました。', 'selector': 'main'} for url in (first, second)],
    }
    if other_proof == 'failed_page':
        output['pages'][0]['status'] = 'failed'
    if other_proof == 'ambiguous_page':
        output['pages'][1].update(page_url=first, selector='#other', status='failed')
    read = ToolResult('native', 'browser_read_pages', 'completed', output)
    alternate = ToolResult('different', 'browser_read_pages', 'completed', output)
    register_field_reference(read, '/documents/0/selector', 'main')
    same_page_id = register_field_reference(read, '/documents/0/text', output['documents'][0]['text'])
    second_page_id = register_field_reference(read, '/documents/1/text', output['documents'][1]['text'])
    register_field_reference(alternate, '/documents/0/text', output['documents'][0]['text'])
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'fact', 'description': '受付状況'},
    ]}, [])
    references = [captured(read, '/pages/0/page_url', first)]
    if other_proof == 'same_url':
        references.append(captured(read, '/documents/0/url', first))
    elif other_proof == 'selector':
        references.append(captured(read, '/documents/0/selector', 'main'))
    elif other_proof == 'different_page':
        references.append(captured(read, '/documents/1/text', output['documents'][1]['text']))
    elif other_proof == 'different_receipt':
        references.append(captured(alternate, '/documents/0/text', output['documents'][0]['text']))
    elif other_proof == 'multiple_pages':
        references.append(captured(read, '/pages/1/page_url', second))
    errors = []
    apply_research_answer({'answer': '受付状況', **update('fact', refs=references)}, checkpoint,
                          [read, alternate], None, lambda _: True, citation_errors=errors)
    assert checkpoint.outcomes['fact']['status'] == 'pending'
    assert [row['id'] for row in errors] == ['fact']
    assert 'same_page_evidence' not in errors[0]


@pytest.mark.parametrize('binding_fails', [False, True])
def test_opened_page_only_receipt_keeps_answer_even_if_optional_binding_fails(monkeypatch, binding_fails):
    from nullion import request_outcomes

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'link', 'kind': 'source_link', 'description': 'Lien direct'}]}, [])
    url = 'https://results.test/article'
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}],
    })
    if binding_fails:
        def refuse_binding(*args, **kwargs):
            raise ValueError('Keep outcome descriptions and evidence fields compact')
        monkeypatch.setattr(request_outcomes, 'apply_scope', refuse_binding)
    reply = request_outcomes.apply_research_answer({'answer': url, 'outcome_updates': []},
        checkpoint, [read], None, lambda _: True)
    assert url in reply
    assert satisfied(checkpoint.outcomes) is not binding_fails

def test_browser_batch_keeps_verified_multiline_facts_when_another_outcome_is_pending():
    from nullion.request_outcomes import append_verified_source_links

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    quote = '照明\n\n¥37\n在庫 20'
    url = 'https://results.test/照明?variant=1'
    native = ToolResult('pages', 'browser_run_task', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': url, 'text': quote}],
    })
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'confirmed', 'description': '確認された価格'},
        {'id': 'link', 'description': '出典', 'kind': 'source_link'},
        {'id': 'missing', 'description': '未確認の配送日'},
    ], 'outcome_updates': [
        {'id': 'confirmed', 'status': 'verified', 'evidence': [evidence('pages', '/documents/0/text', quote)]},
        {'id': 'link', 'status': 'verified', 'evidence': [evidence('pages', '/documents/0/url', url)]},
    ]}, [native])
    facts = research_findings(checkpoint, [native], lambda _: True)
    reply = append_verified_source_links(incomplete_research_reply(checkpoint, facts), checkpoint, [native])
    assert all(value in reply for value in ('照明', '¥37', '在庫 20', url))
    assert set(pending(checkpoint.outcomes)) == {'missing'}
    native.output['documents'][0]['url'] = 'https://results.test/other'
    assert url not in append_verified_source_links('確認', checkpoint, [native])



def test_partial_research_distinguishes_page_text_from_selected_findings_and_typed_values():
    from nullion.request_outcomes import apply_research_answer, partial_research_findings

    url = 'https://results.test/programme'
    menu, quote = 'Accueil • Plan du site', 'Ouverture à 20 h'
    browser = ToolResult('page', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': url, 'text': menu}, {'url': url, 'text': f'Programme\n{quote}\nTarifs'}],
        'details': [{'source_page_url': url, 'price': '37 €'}],
    })
    navigation = captured(browser, '/documents/0/text', menu)
    hours = passage(browser, '/documents/1/text', quote)
    price = captured(browser, '/details/0/price', '37 €')
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'time', 'description': 'Heure d’ouverture'},
        {'id': 'availability', 'description': 'Disponibilité des billets'},
        {'id': 'price', 'description': 'Tarif'},
    ]}, [])
    finding_groups = []
    apply_research_answer({
        'answer': quote,
        'findings': [{'text': quote, 'evidence': [hours]}],
        'outcome_updates': [
            *update('time', refs=[hours])['outcome_updates'],
            *update('availability', refs=[navigation])['outcome_updates'],
            *update('price', refs=[navigation, price])['outcome_updates'],
        ],
    }, checkpoint, [browser], None, lambda _: True,
        fallback_finding_groups=finding_groups)

    partial, projected = partial_research_findings(checkpoint, [browser], lambda _: True,
        finding_groups=finding_groups)
    assert set(pending(partial.outcomes)) == {'availability'}
    assert partial.outcomes['availability']['evidence'] == []
    assert checkpoint.outcomes['availability']['status'] == 'verified'
    assert quote in projected[0] and 'Tarif — 37 €' in projected
    assert all(menu not in finding for finding in projected)

    partial, projected = partial_research_findings(checkpoint, [browser], lambda _: True)
    assert set(pending(partial.outcomes)) == {'time', 'availability'}
    assert projected == ['Tarif — 37 €']


@pytest.mark.parametrize('bad', [evidence('foreign'), evidence(pointer='/missing'),
    evidence(value=99), evidence(value=True), evidence(pointer=''), evidence(pointer='/price', value='37')])
def test_unrelated_or_unbound_values_cannot_verify_an_outcome(bad):
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '固定の値'}]}, [])
    before = deepcopy(rows)
    with pytest.raises((ValueError, KeyError, TypeError)):
        apply_scope(rows, update('a', refs=[bad]), [result()])
    assert rows == before and not satisfied(rows)


def test_tracker_preparation_requires_current_native_acceptance():
    rows = apply_scope({}, {'required_outcomes': [
        {'id': 'setup', 'kind': 'setup_preparation', 'description': '観測準備'},
        {'id': 'current', 'kind': 'fact', 'description': '現在の値'},
    ]}, [])
    accepted = ToolResult('tracker', 'create_live_tracker', 'completed', {
        'state': 'active', 'source_preparation': {'status': 'verified', 'admitted_probe_count': 2},
        'action_receipt': {'type': 'action_receipt', 'action': 'created', 'object_id': 'owned'},
        'deferred_execution': {'version': 1, 'owner': 'live_tracking', 'phase': 'accepted',
                               'handle': 'owned', 'configuration': {}},
    })
    ref = evidence('tracker', '/source_preparation/admitted_probe_count', 2)
    with pytest.raises(ValueError, match='completed by the runtime'):
        apply_scope(rows, update('setup', refs=[ref]), [accepted])
    refresh(rows, [accepted])
    assert set(pending(rows)) == {'current'}
    assert {key: rows['setup']['evidence'][0][key] for key in ref} == ref
    accepted.response_requirements = {'_retained_observation': True}
    refresh(rows, [accepted])
    assert set(pending(rows)) == {'setup', 'current'}


def test_partial_reply_keeps_verified_read_and_omits_bare_browser_navigation_link():
    registry = SimpleNamespace(get_spec=lambda name: SimpleNamespace(side_effect_class=ToolSideEffectClass.READ))
    saved = ToolResult('scheduler', 'list_crons', 'completed', {'crons': [{
        'display_name': '週次の確認', 'schedule_state': 'invalid_schedule',
        'tracker_status': {'state': 'incomplete'},
    }]})
    url = 'https://example.test/navigation'
    page = ToolResult('page', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [{'links': [{'url': url}]}]})
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'schedule', 'description': 'ジョブの状態'}, {'id': 'availability', 'description': '火曜の在庫'},
        {'id': 'station', 'description': '近くの駅'},
    ], 'outcome_updates': [
        {'id': 'schedule', 'status': 'verified', 'evidence': [
            evidence('scheduler', '/crons/0/tracker_status/state', 'incomplete')]},
        {'id': 'station', 'status': 'verified', 'evidence': [
            evidence('page', '/documents/0/links/0/url', url)]},
    ]}, [saved, page], registry=registry)

    facts = research_findings(checkpoint, [saved, page], lambda row: row is page, registry=registry)
    reply = incomplete_research_reply(checkpoint, facts)
    assert '週次の確認 has no future run' in reply and 'incomplete' in reply and '火曜の在庫' in reply
    assert url not in reply
    saved.output['crons'][0]['tracker_status']['state'] = 'ready'
    assert not research_findings(checkpoint, [saved, page], lambda row: row is page, registry=registry)


def test_partial_reply_shows_both_scoped_regions():
    reads = []
    for subject, details in [('北', '合計 ¥1180\n在庫あり'), ('南', '合計 ¥1180\n要予約')]:
        text = f'{subject}\n{details}'
        reads.append(ToolResult(subject, 'browser_extract_text', 'completed', {
            'result_kind': 'browser_rendered_text', 'selector': '#results', 'text': text,
            'page_url': 'https://results.test/options', 'link_coverage': {'scope_found': True},
            'length': len(text),
        }))
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [{'id': 'facts', 'description': '観測'}],
        **update('facts', refs=[evidence(row.invocation_id, '/text', row.output['text']) for row in reads])}, reads)
    findings = research_findings(checkpoint, reads, lambda row: row.status == 'completed', preserve_scoped_context=True)
    assert findings == ['観測 — 北 · 合計 ¥1180 · 在庫あり · 南 · 合計 ¥1180 · 要予約']


def test_citation_failure_keeps_short_current_scoped_read_without_verifying_pending_fact():
    from nullion.retained_work_context import browser_text_references

    text = '北\n合計 ¥1180\n在庫あり'
    native = ToolResult('scoped', 'browser_extract_text', 'completed', {
        'result_kind': 'browser_rendered_text', 'selector': '#results', 'text': text,
        'page_url': 'https://results.test/options', 'link_coverage': {'scope_found': True},
        'length': len(text),
    })
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'price', 'description': '合計'}, {'id': 'comparison', 'description': '比較'}]}, [])
    reference, = browser_text_references(native)
    assert reference['observed_text'] == text and reference['selector'] == '#results'
    facts = research_findings(checkpoint, [native], lambda _: True, preserve_scoped_context=True)
    assert facts == ['北 · 合計 ¥1180 · 在庫あり']
    assert all(row['status'] == 'pending' for row in checkpoint.outcomes.values())
    native.response_requirements['_retained_observation'] = True
    assert not list(browser_text_references(native))
    assert research_findings(checkpoint, [native], lambda _: True, preserve_scoped_context=True) == []


@pytest.mark.parametrize('bucket', ['items', 'details'])
def test_document_receipt_does_not_treat_an_unpopulated_bucket_as_a_negative_result(bucket):
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '資料を確認する'}]}, [])
    document = ToolResult('page', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', bucket: [], 'documents': [{'text': '資料 A'}],
    })
    with pytest.raises(ValueError, match='empty extraction bucket'):
        apply_scope(rows, update('a', refs=[evidence('page', f'/{bucket}', [])]), [document])
    empty_query = result(output={'matches': []})
    assert satisfied(apply_scope(rows, update('a', refs=[evidence(pointer='/matches', value=[])]), [empty_query]))


def test_browser_page_count_cannot_verify_source_availability():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': 'Plazas disponibles'}]}, [])
    document = ToolResult('page', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'completed_pages': 1,
        'documents': [{'text': 'Cargando…'}],
    })
    with pytest.raises(ValueError, match='operation metadata'):
        apply_scope(rows, update('a', refs=[evidence('page', '/completed_pages', 1)]), [document])


def test_public_research_recovers_unique_quote_from_another_displayed_window_of_the_same_browser_field():
    from nullion.request_outcomes import register_excerpt_reference

    pointer = "/documents/0/text"
    starting = "今月の展覧会"
    quote = "入場料は900円"
    other = "開館は11時"
    field = f"{starting}\n{quote}\n{other}\n{other}"
    result = ToolResult("browser", "browser_read_pages", "completed", {"documents": [{
        "url": "https://gallery.test/exhibit", "text": field}, {
        "url": "https://gallery.test/other", "text": other},
    ]})
    first = register_excerpt_reference(result, pointer, 0, starting)
    second = register_excerpt_reference(result, pointer, len(starting) + 1, quote)
    duplicate = register_excerpt_reference(result, pointer, field.index(other), other)
    foreign = register_excerpt_reference(result, "/documents/1/text", 0, other)
    shown = {first: starting, second: quote, duplicate: other, foreign: other}
    rows = apply_scope({}, {"required_outcomes": [{"id": "price", "description": "入場料"}]}, [])
    submitted = update("price", refs=[{"evidence_ref": first, "quote": quote}])
    with pytest.raises(ValueError, match="displayed evidence block"):
        apply_scope(rows, submitted, [result], research_answer=True, displayed_excerpts={first: starting})
    with pytest.raises(ValueError, match="displayed evidence block"):
        apply_scope(rows, submitted, [result], research_answer=True,
                    displayed_excerpts={first: starting, second: "表示された本文と異なる"})
    with pytest.raises(ValueError, match="displayed evidence block"):
        apply_scope(rows, update("price", refs=[{"evidence_ref": first, "quote": other}]), [result],
                    research_answer=True, displayed_excerpts=shown)
    verified = apply_scope(rows, submitted, [result], research_answer=True, displayed_excerpts=shown)
    proof, = verified["price"]["evidence"]
    assert satisfied(verified) and proof["invocation_id"] == "browser"
    assert proof["json_pointer"] == pointer and proof["offset"] == field.index(quote) and proof["value"] == quote


@pytest.mark.parametrize('quote, copies, valid', [
    ('Entrée libre le dimanche.', 1, True),
    ('Entrée libre le samedi.', 1, False),
    ('Entrée libre le dimanche.', 2, False),
])
def test_browser_evidence_quotes_preserve_the_original_whitespace(quote, copies, valid):
    from nullion.request_outcomes import register_excerpt_reference

    captured = 'Entrée\u00a0libre\nle dimanche.'
    field = '\n'.join([captured] * copies)
    pointer = '/documents/0/text'
    receipt = ToolResult('browser', 'browser_read_pages', 'completed', {'documents': [{'text': field}]})
    reference = register_excerpt_reference(receipt, pointer, 0, field)
    rows = apply_scope({}, {'required_outcomes': [{'id': 'hours', 'description': 'Conditions d’entrée'}]}, [])
    submitted = update('hours', refs=[{'evidence_ref': reference, 'quote': quote}])
    if valid:
        verified = apply_scope(rows, submitted, [receipt], research_answer=True)
        [proof] = verified['hours']['evidence']
        assert proof['value'] == captured and proof['offset'] == 0
    else:
        with pytest.raises(ValueError, match='displayed evidence block') as refused:
            apply_scope(rows, submitted, [receipt], research_answer=True)
        # A quote found nowhere comes back with the passage, so one more try is enough.
        assert ('Entrée\\u00a0libre' in str(refused.value) or captured.split('\n')[1] in str(refused.value))
        assert len(str(refused.value)) < 600


def test_browser_heading_reference_accepts_only_text_from_its_own_field():
    from nullion.request_outcomes import register_field_reference

    snapshot = {'headings': [{'text': 'Archives — Bibliothèque'}], 'url': 'https://library.test/archives'}
    receipt = ToolResult('read', 'browser_snapshot', 'completed', {'snapshot': snapshot})
    heading = register_field_reference(receipt, '/snapshot/headings/0/text', snapshot['headings'][0]['text'])
    url = register_field_reference(receipt, '/snapshot/url', snapshot['url'])
    rows = apply_scope({}, {'required_outcomes': [{'id': 'heading', 'description': 'Titre de la page'}]}, [])
    result = apply_scope(rows, update('heading', refs=[{'evidence_ref': heading, 'quote': 'Bibliothèque'}]),
                         [receipt], research_answer=True)
    assert result['heading']['evidence'][0]['value'] == 'Bibliothèque'
    for identity, quote in ((heading, 'Expositions'), (url, 'library.test')):
        with pytest.raises(ValueError, match='Cite this exact field'):
            apply_scope(rows, update('heading', refs=[{'evidence_ref': identity, 'quote': quote}]),
                        [receipt], research_answer=True)


def test_copyable_evidence_reference_resolves_a_repeated_quote_to_the_displayed_native_block():
    from nullion.request_outcomes import register_excerpt_reference

    quote = '4,7 estrellas'
    first = f'Verbena A · {quote}'
    second = f'Verbena B · {quote}'
    whole = f'{first}\n{second}'
    native = result(output={'text': whole, 'url': 'https://example.test/original'})
    start = len(first) + 1
    reference = register_excerpt_reference(native, '/text', start, second)
    assert reference
    assert register_excerpt_reference(native, '/text', start, 'unseen') is None
    rows = apply_scope({}, {'required_outcomes': [{'id': 'rating', 'description': 'Valoración de B'}]}, [])
    report = update('rating', refs=[{'evidence_ref': reference, 'quote': quote}])
    with pytest.raises(ValueError, match='does not match'):
        apply_scope(rows, update('rating', refs=[{**evidence(pointer='/text', value=quote), 'offset': start}]), [native])
    with pytest.raises(ValueError, match='must occur once'):
        apply_scope(rows, update('rating', refs=[{
            **evidence(pointer='/text', value=quote), 'text_match': 'unique_substring'}]), [native])
    with pytest.raises(ValueError, match='original same-request receipt'):
        wrapper = ToolResult('inspection', 'inspect_retained_evidence', 'completed', {'text': quote})
        apply_scope(rows, update('rating', refs=[evidence('inspection', '/text', quote)]), [native, wrapper])
    bound = apply_scope(rows, report, [native])
    assert satisfied(bound)
    proof, = bound['rating']['evidence']
    assert proof['invocation_id'] == native.invocation_id and proof['json_pointer'] == '/text'
    assert proof['offset'] == start + second.index(quote) and proof['value'] == quote
    entire = apply_scope(rows, update('rating', refs=[{'evidence_ref': reference}]), [native])
    assert entire['rating']['evidence'][0]['value'] == second

    with pytest.raises(ValueError, match='displayed for this request'):
        apply_scope(rows, report, [result('other-request', output={'text': whole})])
    with pytest.raises(ValueError):
        apply_scope(rows, update('rating', refs=[{'evidence_ref': reference, 'invocation_id': 'inspection'}]), [native])
    native.output['url'] = 'https://example.test/replacement'
    with pytest.raises(ValueError, match='displayed for this request'):
        apply_scope(rows, report, [native])
    refresh(bound, [native])
    assert set(pending(bound)) == {'rating'}


def test_repeated_quote_within_a_cited_block_keeps_native_context():
    from nullion.request_outcomes import register_excerpt_reference

    text = 'Opciones del mismo producto: 17 € en oferta; 17 € con el cupón.'
    native = result(output={'text': text})
    reference = register_excerpt_reference(native, '/text', 0, text)
    rows = apply_scope({}, {'required_outcomes': [{'id': 'price', 'description': 'Precio'}]}, [])
    applied = apply_scope(rows, update('price', refs=[{'evidence_ref': reference, 'quote': '17 €'}]), [native])
    assert applied['price']['evidence'][0]['value'] == text
    with pytest.raises(ValueError, match='does not occur'):
        apply_scope(rows, update('price', refs=[{'evidence_ref': reference, 'quote': '5 €'}]), [native])


def test_scope_widening_cannot_discard_redefine_or_weaken_required_work():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '必須'}]}, [])
    assert apply_scope(rows, {'required_outcomes': []}, []) == rows
    assert apply_scope(rows, {'required_outcomes': [{'id': 'a', 'description': '他'}]}, []) == rows
    for change in ({'required': False}, {'kind': 'action'}):
        with pytest.raises(ValueError):
            apply_scope(rows, {'required_outcomes': [{'id': 'a', 'description': '必須', **change}]}, [])


def test_scope_can_add_structured_fields_to_an_unverified_fact():
    goal = {'id': 'a', 'description': '会場の候補'}
    rows = apply_scope({}, {'required_outcomes': [goal]}, [])
    itemized = {**goal, 'itemized': {'minimum': 5, 'minimum_request_excerpt': '5',
                                    'allow_alternative_items': True, 'fields': [
                                        {'id': 'where', 'label': '会場'}]}}
    updated = apply_scope(rows, {'required_outcomes': [itemized]}, [], user_message='会場の候補を 5 件')
    assert updated['a']['itemized']['minimum'] == 5
    assert updated['a']['description'] == goal['description'] and updated['a']['required']
    with pytest.raises(ValueError, match='Changed fields'):
        apply_scope(updated, {'required_outcomes': [{**itemized, 'description': '他'}]}, [])
    with pytest.raises(ValueError, match='Changed fields'):
        apply_scope({ 'a': {**rows['a'], 'status': 'verified'}},
                    {'required_outcomes': [itemized]}, [])


@pytest.mark.parametrize('expand', [True, False])
def test_repeated_excerpts_do_not_remove_a_new_filter(expand):
    goal = {'id': 'shows', 'description': '展示'}
    rows = apply_scope({}, {'required_outcomes': [goal]}, []) if expand else {}
    plan = {'allow_alternative_items': True, 'research_context_excerpts': ['無料'],
            'fields': [{'id': 'admission', 'label': '料金', 'request_excerpt': '無料のみ', 'qualifies_item': True}]}
    result = apply_scope(rows, {'required_outcomes': [{**goal, 'itemized': plan}]}, [],
                         user_message='無料のサイトを確認。展示は無料のみ。')
    field, = result['shows']['itemized']['fields']
    assert field['required'] and field['qualifies_item']


@pytest.mark.parametrize('target', ['西館', '未登録', None])
def test_compared_items_only_require_their_own_scoped_details(target):
    from nullion.research_presentation import ResearchItemField
    from nullion.request_outcomes import _itemized_field_status

    names = ['西館', '東館']
    plan = {'requested_subjects': [{'name': name, 'evidence_name': name} for name in names],
            'fields': [{'id': 'location', 'label': '所在地'}, {'id': 'year', 'label': '建築年'}]}
    if target:
        plan['fields'][1]['applies_to'] = [target]
    scope = {'required_outcomes': [{'id': 'works', 'description': '比較', 'itemized': plan}]}
    outcome = apply_scope({}, scope, [], user_message='西館と東館の所在地、西館だけ建築年も。')['works']
    values = (ResearchItemField('所在地', 'fact', '中央区'), ResearchItemField('建築年', 'fact', None))
    for name in names:
        status = _itemized_field_status(outcome['itemized'], values, subject=name)
        assert status.complete is (target is not None and name != target)
        assert bool(status.unanswered_fields) is not status.complete


def test_item_source_assignments_require_urls_supplied_by_the_user():
    title = '月の機種'
    source = 'https://example.test/manual'
    plan = {'fields': [{'id': 'time', 'label': '撮影時間'}],
            'item_sources': [{'title': title, 'urls': [source]}]}
    scope = {'required_outcomes': [{'id': 'camera', 'description': f'{title}を比較', 'itemized': plan}]}
    no_urls = apply_scope({}, scope, [], user_message=f'{title}の撮影時間を比較してください。')
    assert 'item_sources' not in no_urls['camera']['itemized']
    assigned = apply_scope({}, scope, [], user_message=f'{title} {source} の撮影時間を比較してください。')
    assert assigned['camera']['itemized']['item_sources'] == plan['item_sources']
    with pytest.raises(ValueError, match='exact URLs'):
        apply_scope({}, scope, [], user_message=f'{title} https://example.test/other を使って比較してください。')


def test_unrelated_changes_preserve_receipts_and_changed_evidence_invalidates_only_its_outcome():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': 'A'}, {'id': 'b', 'description': 'B'}]}, [])
    reads = [result(), result('read-2')]
    rows = apply_scope(rows, update('a'), reads)
    rows = apply_scope(rows, update('b', refs=[evidence('read-2')]), reads)
    refresh(rows, [*reads, result('unrelated')])
    assert satisfied(rows)
    reads[0].output['price'] = 99
    refresh(rows, reads)
    assert set(pending(rows)) == {'a'} and rows['b']['status'] == 'verified'


def test_loading_read_is_not_a_blocker_and_failed_receipt_does_not_verify():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '情報'}]}, [])
    with pytest.raises(ValueError):
        apply_scope(rows, update('a', 'blocked'), [result()])
    denied = result(status='denied')
    with pytest.raises(ValueError):
        apply_scope(rows, update('a'), [denied])
    rows = apply_scope(rows, update('a', 'blocked'), [denied])
    assert not satisfied(rows) and not pending(rows)


def test_native_closed_source_detail_survives_fallback_without_verifying_inventory():
    from dataclasses import replace
    from hypothesis import given, strategies as st
    from nullion.request_outcomes import research_findings

    point = WorkflowCheckpoint('w', 'c', 'g')
    point.outcomes = apply_scope({}, {'required_outcomes': [{'id': 'inventory', 'description': '在庫'}]}, [])
    captured = ToolResult('capture', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations', 'report_status': 'blocked', 'goal_status': 'blocked',
        'blocker': 'Invented status should stay out of the response.',
        'observations': [
            {'label': '窓口', 'value': '検索結果\n受付終了', 'quote': '検索結果\n受付終了',
             'source_url': 'https://agency.invalid/service', 'captured_at': 1.0, 'evidence_kind': 'source_blocker'},
            {'label': '参考料金', 'value': '参考料金\n5 €', 'quote': '参考料金\n5 €', 'attribute_name': 'title',
             'source_url': 'https://agency.invalid/service', 'captured_at': 1.0, 'evidence_kind': 'source_blocker'},
            {'label': '別の結果', 'value': '情報なし', 'quote': '違う内容',
             'source_url': 'https://agency.invalid/service', 'captured_at': 1.0, 'evidence_kind': 'source_blocker'},
        ],
    })
    @given(st.sampled_from(['窓口', 'Carrito', 'معلومات']), st.booleans(),
           st.sampled_from([None, '_retained_observation', '_native_reused_observation']), st.booleans())
    def check(label, executed, reuse, action):
        output = deepcopy(captured.output)
        output.update(executed=executed, terminal_user_action_required=action)
        output['observations'][0]['label'] = label
        row = replace(captured, output=output, response_requirements={reuse: True} if reuse else {})
        expected = [f'{label} — 検索結果 · 受付終了'] if executed and not action and not reuse else []
        assert research_findings(point, [row], lambda result: True) == expected
        assert set(pending(point.outcomes)) == {'inventory'}

    assert research_findings(point, [captured], lambda result: True) == ['窓口 — 検索結果 · 受付終了']
    check()


def test_outcome_checkpoint_keeps_a_recoverable_prerequisite_pending():
    from tests.test_workflow_recovery import registry

    point = WorkflowCheckpoint('w', 'c', 'g')
    declared = ToolResult('scope', 'request_tool_scope', 'completed', {})
    recoverable = ToolResult('preflight', 'browser_run_task', 'failed', {
        'executed': False, 'reason': 'browser_interaction_source_not_observed',
        'recovery': {'kind': 'discover_source', 'tool_names': ['browser_read_pages']},
    })
    terminal = ToolResult('terminal', 'browser_run_task', 'failed', {
        'executed': False, 'reason': 'user_action_required', 'terminal_user_action_required': True,
    })
    closure = ToolResult('closure', 'request_tool_scope', 'completed', {})
    args = {
        declared.invocation_id: {'arguments': {'required_outcomes': [
            {'id': 'inventory', 'description': '在庫'}, {'id': 'price', 'description': '料金'},
        ]}},
        closure.invocation_id: {'arguments': {'outcome_updates': [
            {'id': 'inventory', 'status': 'blocked', 'evidence': [evidence('preflight', '/executed', False)]},
            {'id': 'price', 'status': 'blocked', 'evidence': [evidence('terminal', '/reason', 'user_action_required')]},
        ]}},
    }
    point.observe([declared, recoverable, terminal, closure], args, registry())

    assert point.outcomes['price']['status'] == 'blocked'
    assert set(pending(point.outcomes)) == {'inventory'}
    assert closure.output['outcome_validation_errors'][0]['id'] == 'inventory'
    assert point.issues['preflight']['repairable'] and not point.issues['terminal']['repairable']
    assert point.issues['preflight']['recovery_tools'] == ['browser_read_pages']
    assert point.recovery_context(registry(), include_outcomes=True)

    native_read = ToolResult('current', 'browser_read_pages', 'completed', {'availability': 4})
    verified = ToolResult('verified', 'request_tool_scope', 'completed', {})
    args[verified.invocation_id] = {'arguments': update('inventory', refs=[evidence('current', '/availability', 4)])}
    point.observe([declared, recoverable, terminal, closure, native_read, verified], args, registry())
    assert not pending(point.outcomes)
    assert point.outcomes['inventory']['status'] == 'verified'


def test_completed_transport_needing_user_action_cannot_verify_requested_work():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '確認を完了'}]}, [])
    waiting = result(output={'price': 37, 'terminal_user_action_required': True})
    with pytest.raises(ValueError):
        apply_scope(rows, update('a'), [waiting])


def test_exact_pending_action_receipt_closes_after_approval_without_replaying():
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass
    registry = ToolRegistry()
    registry.register(ToolSpec('send', 'Action', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5), lambda inv: None)
    rows = apply_scope({}, {'required_outcomes': [{'id': 'send', 'description': '送信', 'kind': 'action'}]}, [])
    denied = ToolResult('owned-action', 'send', 'denied', {'reason': 'approval_required'})
    refs = [evidence('owned-action', '/action_receipt/type', 'action_receipt')]
    rows = apply_scope(rows, update('send', 'pending', refs), [denied])
    refresh(rows, [denied], registry=registry)
    assert not satisfied(rows)
    completed = ToolResult('owned-action', 'send', 'completed', {'action_receipt': {'type': 'action_receipt'}})
    refresh(rows, [completed], registry=registry)
    assert satisfied(rows)


def test_optional_missing_outcomes_do_not_block_and_empty_legacy_contract_is_cheap():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '補足', 'required': False}]}, [])
    assert satisfied(rows) and not pending(rows) and satisfied({})
    assert apply_scope({}, {'research_questions': ['Research guidance']}, []) == {}


@pytest.mark.parametrize('excerpt', [None, '先行上映の案内', '直リンクのない展示は除いてください。'])
@pytest.mark.parametrize('eligibility', [False, True])
@pytest.mark.parametrize('required', [False, True])
def test_itemized_link_preserves_planned_role_independent_of_excerpt(excerpt, eligibility, required):
    link = {'id': 'link', 'kind': 'source_link', 'required': required}
    if excerpt:
        link['request_excerpt'] = excerpt
    field = {**link, 'label': '公式ページ'}
    if eligibility:
        field['link_required_for_inclusion'] = True
    declarations = {'required_outcomes': [
        {'id': 'shows', 'description': '今月の展示を紹介', 'itemized': {'fields': [
            {'id': 'date', 'label': '開催期間'}, field]}},
        {**link, 'description': '公式ページ'},
    ]}
    request = '今月の展示を紹介してください。直リンクのない展示は除いてください。日本国内であれば会場は問いません。'
    rows = apply_scope({}, declarations, [], user_message=request)
    assert rows['link']['required'] is required
    assert rows['shows']['itemized']['fields'][1]['required'] is required
    assert apply_scope(rows, declarations, [], user_message=request) == rows


def test_checkpoint_persists_identity_evidence_and_one_recovery_budget():
    from tests.test_workflow_recovery import registry
    reg = registry()
    point = WorkflowCheckpoint('w', 'c', 'g')
    declared = ToolResult('scope', 'request_tool_scope', 'completed', {})
    args = {'required_outcomes': [{'id': 'a', 'description': '必要な結果'}]}
    point.observe([declared, result()], {'scope': {'arguments': args}}, reg)
    assert point.recovery_context(reg) is None
    assert point.recovery_context(reg, include_outcomes=True)
    assert point.recovery_context(reg, include_outcomes=True) is None
    point.finish([declared, result()], verified=True)
    assert point.phase == 'blocked'
    # A paused request keeps this as JSON in its own record.
    restored = WorkflowCheckpoint.restore(json.loads(json.dumps(point.to_dict())), workflow_id='w',conversation_id='c',goal_digest='g')
    assert restored.outcomes == point.outcomes and restored.recovery_rounds == 1
    foreign = WorkflowCheckpoint.restore(point.to_dict(), workflow_id='w',conversation_id='other',goal_digest='g')
    assert not foreign.outcomes
    report = ToolResult('report', 'request_tool_scope', 'completed', {})
    restored.observe([declared, result(), report], {'report': {'arguments': update('a')}}, reg)
    assert satisfied(restored.outcomes)
    restored.finish([declared, result(), report], verified=True)
    assert restored.phase == 'verified'


def test_scope_only_updates_do_not_change_permission_or_research_scope():
    from nullion.research_budget import _FixedResearchScope
    from tests.test_workflow_recovery import registry
    reg = _FixedResearchScope(registry())
    invocation = ToolInvocation('u', 'request_tool_scope', 'principal', {'capabilities': [], **update('a')})
    receipt, returned = reg.apply_scope_request(invocation)
    assert returned is reg and receipt.status == 'completed' and receipt.output['scope_changed'] is False


def test_failed_scope_keeps_valid_declared_requirements_but_cannot_close_them():
    from tests.test_workflow_recovery import registry
    point = WorkflowCheckpoint('w', 'c', 'g')
    denied = ToolResult('scope', 'request_tool_scope', 'failed', {'reason': 'scope_unavailable'})
    point.observe([denied], {'scope': {'arguments': {'required_outcomes': [
        {'id': 'a', 'description': '必要な結果'}], **update('a')}}}, registry())
    assert set(pending(point.outcomes)) == {'a'}


def test_invalid_closure_cannot_discard_valid_new_obligations():
    from tests.test_workflow_recovery import registry
    point = WorkflowCheckpoint('w', 'c', 'g')
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {})
    point.observe([scope], {'scope': {'arguments': {'required_outcomes': [
        {'id': 'a', 'description': '必要な結果'}], **update('a')}}}, registry())
    assert set(pending(point.outcomes)) == {'a'}
    assert scope.output.get('outcome_validation_error')


def test_selected_followup_preserves_only_its_unfinished_parent_obligations():
    from nullion.request_lineage import selected_request_context
    from tests.test_request_lineage import fixture
    store, turn, events = fixture()
    events[1].update(response_fulfilled=False, tool_results=[{'tool_name': 'request_tool_scope', 'output': {
        'request_outcomes': {'version': 1, 'outcomes': [
            {'id': 'a', 'description': '済み', 'required': True, 'status': 'verified'},
            {'id': 'b', 'description': '未完了', 'required': True, 'status': 'pending'}]}}}])
    selected = selected_request_context(store, turn, 'workspace-a')
    assert selected['required_outcomes'] == [{'id': 'b', 'description': '未完了', 'required': True}]
    events[1]['workspace_id'] = 'foreign'
    assert 'required_outcomes' not in (selected_request_context(store, turn, 'workspace-a') or {})


def test_linked_obligations_survive_a_premature_no_tool_followup():
    from nullion.workflow_recovery import checkpoint_for_state
    from tests.test_workflow_recovery import registry
    state = {'cleanup_scope': 'w', 'conversation_id': 'c', 'principal_id': 'p', 'user_message': '続けて',
        'tool_results': [], 'tool_registry': registry()}
    assert checkpoint_for_state(state) is None
    state['tool_flow_context'] = {'selected_request_context': {'required_outcomes': [{'id': 'b', 'description': '未完了'}]}}
    point = checkpoint_for_state(state)
    assert set(pending(point.outcomes)) == {'b'}
    point.finish([], verified=True)
    assert point.phase == 'blocked'


def test_retained_read_requires_the_existing_explicit_retained_evidence_policy():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '結果'}]}, [])
    old = result()
    old.response_requirements = {'_retained_observation': {'parent_turn_id': 'old'}}
    with pytest.raises(ValueError):
        apply_scope(rows, update('a'), [old])
    rows = apply_scope(rows, update('a'), [old], allow_retained=True)
    assert satisfied(rows)
    refresh(rows, [old], allow_retained=False)
    assert not satisfied(rows)


def test_text_window_is_exact_and_wrapper_values_are_not_source_evidence():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '出典'}]}, [])
    read = result(output={'text': '前文。確認済み。後文。'})
    ref = {**evidence(pointer='/text', value='確認済み'), 'offset': 3}
    assert satisfied(apply_scope(rows, update('a', refs=[ref]), [read]))
    with pytest.raises(ValueError):
        apply_scope(rows, update('a', refs=[{**ref, 'offset': 2}]), [read])
    wrapper = ToolResult('read-1', 'code_mode', 'completed', {'price': 37})
    with pytest.raises(ValueError):
        apply_scope(rows, update('a'), [wrapper])


@pytest.mark.parametrize('effect', ['account_write', 'write', 'dangerous_exec'])
def test_native_observations_are_not_rejected_by_conservative_effect_metadata(effect):
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass
    reg = ToolRegistry()
    reg.register(ToolSpec('native_observation', 'Native adapter', ToolRiskLevel.LOW,
        ToolSideEffectClass(effect), False, 5), lambda inv: None)
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '確認した値'}]}, [])
    native = ToolResult('read-1', 'native_observation', 'completed', {'price': 37})
    assert satisfied(apply_scope(rows, update('a'), [native], registry=reg))


@pytest.mark.parametrize('value', [None, [], {}, '', False, 0, {'items': []}, [True, 1, 1.0]])
def test_bounded_native_json_including_negative_query_results_is_valid_evidence(value):
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '検索結果を確認'}]}, [])
    native = result(output={'data': value})
    rows = apply_scope(rows, update('a', refs=[evidence(pointer='/data', value=deepcopy(value))]), [native])
    assert satisfied(rows)
    refresh(rows, [native])
    assert satisfied(rows)


def test_container_evidence_preserves_nested_scalar_types_and_owns_its_values():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '検索結果を確認'}]}, [])
    native = result(output={'data': {'found': True}})
    with pytest.raises(ValueError):
        apply_scope(rows, update('a', refs=[evidence(pointer='/data', value={'found': 1})]), [native])
    ref = evidence(pointer='/data', value={'found': True})
    rows = apply_scope(rows, update('a', refs=[ref]), [native])
    ref['value']['found'] = False
    assert rows['a']['evidence'][0]['value']['found'] is True


@pytest.mark.parametrize('actual,cited', [(10.0, 10), (10, 10.0),
    ({'values': [37.0, 47.0]}, {'values': [37, 47]})])
def test_json_numeric_evidence_survives_integer_float_serialization(actual, cited):
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '計算結果'}]}, [])
    assert satisfied(apply_scope(rows, update('a', refs=[evidence(pointer='/data', value=cited)]),
        [result(output={'data': actual})]))


def test_comparison_can_use_verified_inputs_without_a_separate_calculator():
    rows = apply_scope({}, {'required_outcomes': [
        {'id': 'comparison', 'description': '料金の比較', 'kind': 'computation'}]}, [])
    rows = apply_scope(rows, update('comparison', refs=[evidence(value=37), evidence('read-2', value=47)]),
        [result(), result('read-2', output={'price': 47})])
    assert satisfied(rows)
    calculated = ToolResult('native-calculation', 'terminal_exec', 'completed', {'stdout': '10.0\n', 'exit_code': 0})
    assert satisfied(apply_scope(rows, update('comparison', refs=[
        evidence('native-calculation', '/stdout', '10.0\n')]), [calculated]))
    metadata = ToolResult('vm', 'code_mode', 'completed', {'executed_calls': 0, 'value': 10})
    with pytest.raises(ValueError):
        apply_scope(rows, update('comparison', refs=[evidence('vm', '/executed_calls', 0)]), [metadata])


def test_ambiguous_scope_needs_an_explicit_capture_id():
    from nullion.request_outcomes import _resolve_excerpt_reference

    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'fact', 'description': '開催日時'},
    ]}, [])
    phrase = '11月21日'
    source = ToolResult('browser', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [{'text': f'概要 {phrase}、詳細 {phrase}。'}],
    })
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {})
    ref = {'invocation_id': 'browser', 'json_pointer': '/documents/0/text',
           'value': phrase, 'text_match': 'unique_substring'}
    checkpoint.observe([source, scope], {'scope': {'arguments': update('fact', refs=[ref])}},
                       SimpleNamespace(list_specs=lambda: []))
    detail = scope.output['outcome_validation_errors'][0]
    assert detail['id'] == 'fact'
    assert 'native_text_matches' not in detail
    from nullion.request_outcomes import register_excerpt_reference
    refs = [{'evidence_ref': register_excerpt_reference(source, '/documents/0/text', i, phrase)}
            for i in (3, 13)]
    assert [_resolve_excerpt_reference(ref, [source])['offset'] for ref in refs] == [3, 13]
    corrected_scope = ToolResult('corrected-scope', 'request_tool_scope', 'completed', {})
    checkpoint.observe([source, corrected_scope],
                       {'corrected-scope': {'arguments': update('fact', refs=[refs[-1]])}},
                       SimpleNamespace(list_specs=lambda: []))
    assert checkpoint.outcomes['fact']['status'] == 'verified'


def test_invalid_sibling_update_preserves_other_verified_outcomes_and_explains_exact_field():
    checkpoint = WorkflowCheckpoint('w', 'c', 'g')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'a', 'description': '料金'}, {'id': 'b', 'description': '在庫'}]}, [])
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {})
    arguments = {'outcome_updates': [update('a')['outcome_updates'][0],
        update('b', refs=[evidence(pointer='/state', value='wrong')])['outcome_updates'][0]]}
    checkpoint.observe([result(), scope], {'scope': {'arguments': arguments}}, SimpleNamespace(list_specs=lambda: []))
    assert checkpoint.outcomes['a']['status'] == 'verified'
    assert set(pending(checkpoint.outcomes)) == {'b'}
    assert scope.output['outcome_validation_errors'][0]['id'] == 'b'
    assert 'read-1/state' in scope.output['outcome_validation_error']
    assert 'ready' in scope.output['outcome_validation_error']


def test_mixed_delivery_requires_native_research_provenance(tmp_path):
    from nullion.request_outcomes import research_outcomes_supported
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    output = tmp_path / 'report.html'
    output.write_text('<p>情報</p>')
    producer = ToolResult('producer', 'file_write', 'completed', {'artifact_path': str(output)})
    source = ToolResult('source', 'web_fetch', 'completed', {'text': '調査結果'})
    registry = ToolRegistry()
    registry.register(ToolSpec('file_write', 'Save', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5), lambda inv: None)
    registry.register(ToolSpec('web_fetch', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5), lambda inv: None)
    point = WorkflowCheckpoint('w', 'c', 'g')
    receipts = [source, producer]
    point.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'fact', 'description': '調査結果'},
        {'id': 'file', 'kind': 'artifact', 'description': '報告書'},
    ]}, receipts)
    point.outcomes = apply_scope(point.outcomes, {'outcome_updates': [
        *update('fact', refs=[evidence('producer', '/artifact_path', str(output))])['outcome_updates'],
        *update('file', refs=[evidence('producer', '/artifact_path', str(output))])['outcome_updates'],
    ]}, receipts, registry=registry)
    assert satisfied(point.outcomes)
    assert not research_outcomes_supported(point, receipts, lambda row: row is source,
                                           registry=registry, mixed_delivery=True)
    point.outcomes = apply_scope(point.outcomes, update('fact', refs=[evidence('source', '/text', '調査結果')]),
                                 receipts, registry=registry)
    assert research_outcomes_supported(point, receipts, lambda row: row is source,
                                       registry=registry, mixed_delivery=True)
    assert not research_outcomes_supported(point, receipts, lambda row: row is source, registry=registry)


def test_empty_window_cannot_turn_nonempty_source_text_into_absence_evidence():
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '検索結果を確認'}]}, [])
    with pytest.raises(ValueError):
        apply_scope(rows, update('a', refs=[{**evidence(pointer='/text', value=''), 'offset': 100}]),
            [result(output={'text': '値は不明'})])


def test_artifact_and_computation_need_their_native_receipts_without_path_reads(monkeypatch):
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass
    from pathlib import Path
    registry = ToolRegistry()
    registry.register(ToolSpec('producer', 'Save', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5), lambda inv: None)
    registry.register(ToolSpec('read', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5), lambda inv: None)
    rows = apply_scope({}, {'required_outcomes': [
        {'id': 'a', 'description': '成果物', 'kind': 'artifact'},
        {'id': 'b', 'description': '計算', 'kind': 'computation'}]}, [])
    produced = ToolResult('p', 'producer', 'completed', {'artifact_path': '/owned/report.pdf'})
    monkeypatch.setattr(Path, 'read_bytes', lambda self: pytest.fail('Receipt validation must not read arbitrary paths'))
    refs = [evidence('p', '/artifact_path', '/owned/report.pdf')]
    rows = apply_scope(rows, update('a', refs=refs), [produced], registry=registry)
    assert rows['a']['status'] == 'verified'
    spoof = ToolResult('p', 'read', 'completed', produced.output)
    with pytest.raises(ValueError):
        apply_scope(rows, update('a', refs=refs), [spoof], registry=registry)
    invalid = ToolResult('invalid', 'producer', 'failed', {}, response_requirements={
        '_native_artifact_validation': {'version': 1, 'invocation_id': 'invalid', 'invalid_paths': ['/owned/report.pdf']}})
    refresh(rows, [produced, invalid], registry=registry)
    assert rows['a']['status'] == 'pending'
    computed = ToolResult('calc', 'code_mode', 'completed', {'value': {'total': 74}})
    rows = apply_scope(rows, update('b', refs=[evidence('calc', '/value/total', 74)]), [computed], registry=registry)
    assert rows['b']['status'] == 'verified'


def test_existing_saved_artifact_requires_original_bytes_in_owned_history(tmp_path):
    import hashlib

    item = tmp_path / "保存済み.pdf"
    item.write_bytes(b"original bytes")
    digest = hashlib.sha256(item.read_bytes()).hexdigest()
    history = ToolResult("history", "chat_history_search", "completed", {
        "workspace_id": "w", "matches": [{"workspace_id": "w", "turn_id": "parent", "conversation_id": "c",
            "artifact_refs": [{
            "path": str(item), "availability": "available",
            "version": {"producer_invocation_id": "original", "sha256": digest},
        }]}],
    })
    rows = apply_scope({}, {"required_outcomes": [
        {"id": "attachment", "kind": "artifact", "description": "同じ書類を送る"},
    ]}, [])
    assertion = update("attachment", refs=[evidence("history", "/matches/0/artifact_refs/0/path", str(item))])
    with pytest.raises(ValueError):
        apply_scope(rows, assertion, [history])
    history.response_requirements = {"_linked_artifact_reuse": {
        "pointer": "/matches/0/artifact_refs/0/path", "parent_turn_id": "parent", "conversation_id": "c",
        "workspace_id": "w", "path": str(item),
    }}
    bound = apply_scope(rows, assertion, [history])
    assert bound["attachment"]["status"] == "verified"
    history.output["artifact_descriptors"] = [{
        "path": str(item), "role": "deliverable", "origin": "existing_workspace_artifact",
    }]
    refresh(bound, [history])
    assert bound["attachment"]["status"] == "verified"
    wrong = deepcopy(history)
    wrong.output["matches"][0]["workspace_id"] = "another"
    with pytest.raises(ValueError):
        apply_scope(rows, assertion, [wrong])
    item.write_bytes(b"changed bytes")
    with pytest.raises(ValueError):
        apply_scope(rows, assertion, [history])


@pytest.mark.parametrize('bad', [[None], [{'invocation_id': 'x'}], []])
@pytest.mark.parametrize('kind', ['fact', 'action', 'artifact', 'computation'])
def test_restore_preserves_required_work_but_discards_corrupt_evidence(bad, kind):
    point = WorkflowCheckpoint('w', 'c', 'g')
    point.outcomes = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '必須', 'kind': kind}]}, [])
    point.outcomes['a'].update(status='verified', evidence=bad)
    restored = WorkflowCheckpoint.restore(point.to_dict(), workflow_id='w', conversation_id='c', goal_digest='g')
    assert set(pending(restored.outcomes)) == {'a'}
    assert restored.outcomes['a']['kind'] == kind


def test_browser_outcome_recovery_uses_only_the_latest_permitted_control_capture():
    from nullion.request_outcomes import _live_browser_continuations

    tools = {
        "browser_snapshot": SimpleNamespace(name="browser_snapshot"),
        "browser_click_id": SimpleNamespace(name="browser_click_id", code_mode_ui_interaction=True),
    }
    registry = SimpleNamespace(get_spec=tools.__getitem__, list_specs=tools.values)

    def capture(invocation_id, controls, *, handoff_session="tab"):
        return ToolResult(invocation_id, "browser_snapshot", "completed", {
            "session_id": "tab",
            "native_interaction": {"session_id": handoff_session,
                "action_tools": {"click": "browser_click_id", "type": "browser_type_id"}},
            "snapshot": {"elements": [
                {"element_id": control, "visible": visible, "disabled": disabled, "label": "確認"}
                for control, visible, disabled in controls]},
        })

    before = capture("before", [("previous", True, False)])
    current = capture("latest", [("current", True, False), ("hidden", False, False), ("disabled", True, True)])
    failed = ToolResult("stale-id", "browser_click_id", "failed", {"session_id": "tab", "executed": False})
    rows = _live_browser_continuations([before, current, failed], registry)
    assert len(rows) == 1 and rows[0]["invocation_id"] == "latest"
    assert rows[0]["action_tools"] == {"click": "browser_click_id"}
    assert [row["element_id"] for row in rows[0]["controls"]] == ["current"]

    no_observation = ToolResult("new-step", "browser_click_id", "completed", {"session_id": "tab"})
    assert not _live_browser_continuations([current, no_observation], registry)
    wrong_tab = capture("wrong-session", [("other", True, False)], handoff_session="different-tab")
    assert not _live_browser_continuations([current, wrong_tab], registry)


def test_same_tab_navigation_cannot_reuse_an_old_control_label_and_id():
    from nullion.request_outcomes import _live_browser_continuations

    tools = {name: SimpleNamespace(name=name) for name in (
        'browser_run_task', 'browser_snapshot', 'browser_click_id', 'browser_extract_text', 'browser_close')}
    registry = SimpleNamespace(get_spec=tools.__getitem__, list_specs=tools.values)
    first, second = 'https://example.test/check', 'https://example.test/options'
    check = {'element_id': 'n-1', 'role': 'button', 'visible': True, 'label': '在庫を確認'}
    new = {**check, 'label': '実行'}
    original = ToolResult('old', 'browser_run_task', 'completed', {
        'session_id': 'tab', 'page_url': first, 'snapshot': {'elements': [check]},
        'native_interaction': {'session_id': 'tab', 'action_tools': {'click': 'browser_click_id'}},
    })
    updated = ToolResult('updated', 'browser_snapshot', 'completed', {
        'session_id': 'tab', 'page_url': second, 'snapshot': {'elements': [new]},
    })
    assert _live_browser_continuations([original, updated], registry) == [{
        'invocation_id': 'updated', 'session_id': 'tab', 'page_url': second,
        'action_tools': {'click': 'browser_click_id'},
        'controls': [{'element_id': 'n-1', 'role': 'button', 'label': '実行'}],
    }]
    updated.output['snapshot']['elements'] = []
    assert not _live_browser_continuations([original, updated], registry)

    read = ToolResult('read', 'browser_extract_text', 'completed', {
        'session_id': 'tab', 'result_kind': 'browser_rendered_text', 'page_url': first,
    })
    assert _live_browser_continuations([original, read], registry)[0]['invocation_id'] == 'old'
    read.output['page_url'] = second
    assert not _live_browser_continuations([original, read], registry)

    closed = ToolResult('close', 'browser_close', 'completed', {'closed': 'tab', 'closed_count': 1, 'scope': 'session'})
    assert not _live_browser_continuations([original, closed], registry)


@pytest.mark.parametrize(("contents", "quote", "offset"), [
    ("開始\n現在の在庫：37\n終了", "現在の在庫：37", 3),
    ("Hay 37. Quedan 37.", "37", None),
    ("Hay 37.", "Hay 47.", None),
])
def test_unique_text_quotes_bind_to_native_offsets_without_guessing(contents, quote, offset):
    native = result(output={"text": contents})
    rows = apply_scope({}, {"required_outcomes": [{"id": "fact", "description": "在庫"}]}, [])
    ref = {**evidence(pointer="/text", value=quote), "text_match": "unique_substring"}
    if offset is None:
        with pytest.raises(ValueError, match="must occur once"):
            apply_scope(rows, update("fact", refs=[ref]), [native])
        return
    rows = apply_scope(rows, update("fact", refs=[ref]), [native])
    retained, = rows["fact"]["evidence"]
    assert retained["offset"] == offset and "text_match" not in retained
    refresh(rows, [native])
    assert rows["fact"]["status"] == "verified"


def test_expired_browser_receipt_keeps_fact_evidence_without_live_controls():
    from nullion.request_outcomes import continuation_update

    specs = {name: SimpleNamespace(name=name, side_effect_class="read")
             for name in ("browser_snapshot", "browser_click_id")}
    registry = SimpleNamespace(get_spec=specs.__getitem__, list_specs=specs.values)
    capture = ToolResult("expired", "browser_snapshot", "completed", {
        "session_id": "tab", "page_url": "https://example.test/entry",
        "snapshot": {"page_text_excerpt": "料金 37", "elements": [
            {"role": "button", "element_id": "n-1", "visible": True, "label": "続ける"}]},
    })
    point = WorkflowCheckpoint("w", "c", "g")
    point.outcomes = apply_scope({}, {"required_outcomes": [
        {"id": "price", "description": "料金"}, {"id": "availability", "description": "在庫"},
    ]}, [])
    point.outcomes = apply_scope(point.outcomes, update("price", refs=[
        evidence("expired", "/snapshot/page_text_excerpt", "料金 37")]), [capture], registry=registry)
    update_state = continuation_update({"workflow_checkpoint": point, "tool_registry": registry,
        "tool_results": [capture], "expired_browser_receipts": {"expired"}}, "料金は37です。", [])
    prompt = update_state["messages"][-1]["content"][0]["text"]
    assert "live_browser_continuations" not in prompt
    assert "expired" in prompt and point.outcomes["price"]["status"] == "verified"


def test_timeout_preserves_only_opened_sources_without_verifying_citation_outcome():
    from nullion.request_outcomes import append_verified_source_links, ground_research_links, retained_research_source_links
    from nullion.search_coverage import discovery_ledger

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'citation', 'kind': 'source_link', 'description': 'Fuentes primarias'},
        {'id': 'verification', 'kind': 'source_link', 'description': 'Verificación primaria'},
    ]}, [])
    opened = 'https://example.test/opened'
    verified = 'https://example.test/verified'
    listed = 'https://example.test/listed'
    failed = 'https://example.test/failed'
    signed = 'https://example.test/private?X-Amz-Signature=fixture'
    read = ToolResult('pages', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': status, 'read_kind': 'text', 'page_url': url}
                  for status, url in [('completed', opened), ('failed', failed),
                                      ('completed', verified), ('completed', signed)]],
        'documents': [{'url': opened, 'text': 'Observed text', 'links': [{'url': listed}]},
                      {'url': failed, 'text': 'Unverified text'},
                      {'url': verified, 'text': 'Verified source'},
                      {'url': signed, 'text': 'Private source'}],
    })
    with pytest.raises(ValueError, match='Cite the exact URL of the page actually read'):
        apply_scope(checkpoint.outcomes, update('verification', refs=[
            evidence('pages', '/documents/3/url', signed),
        ]), [read])
    checkpoint.outcomes = apply_scope(checkpoint.outcomes, update('verification', refs=[
        evidence('pages', '/documents/2/url', verified),
    ]), [read])

    reply = retained_research_source_links(checkpoint, [read, read], lambda r: r.status == 'completed')
    assert reply == f'Sources\n• {verified}\n\nPages I opened before the answer stopped\n• {opened}'
    assert all(value not in reply for value in (listed, failed, signed))
    assert checkpoint.outcomes['citation']['status'] == 'pending'
    assert checkpoint.outcomes['verification']['status'] == 'verified'
    assert append_verified_source_links('Public', checkpoint, [read]) == f'Public\n\n[example.test]({verified})'
    assert ground_research_links(f'{verified} {signed}', [read], lambda _: True,
                                 discovery_ledger([read])) == verified


def test_research_link_projection_preserves_native_fetch_and_distinguishes_listed_urls():
    from nullion.request_outcomes import ground_research_links
    from nullion.search_coverage import discovery_ledger

    opened = "https://example.test/wiki/Film_(2005)"
    listed = "https://example.test/listing_(2005)"
    missing = "https://example.test/guess"
    source = ToolResult("observed", "web_fetch", "completed",
                        {"url": listed, "page_url": opened, "text": "Opening day"})
    reply = ground_research_links(f"[映画]({opened})\n- [予約]({listed})\n- [未確認]({missing})",
                                  [source], lambda _: True, discovery_ledger([source]))
    assert f"[example.test](<{opened}>)" in reply
    assert f"[{site_of(listed)}](<{listed}>) (not opened)" in reply
    assert missing not in reply

    source.output = {"url": opened, "text": "Opening day"}
    assert ground_research_links(f"[Working checkout]({opened})", [source], lambda _: True,
                                 discovery_ledger([source])) == f"[example.test](<{opened}>)"

    # Interrupted model output can omit a closing paren after a long address.
    assert opened not in ground_research_links(f"[映画]({opened}/{'x' * 1600}", [], lambda _: True)


def test_grounded_browser_link_labels_remain_bound_to_the_exact_opened_page():
    from nullion.request_outcomes import ground_research_links
    from nullion.search_coverage import discovery_ledger

    first, second = 'https://example.test/first', 'https://example.test/second'
    source = ToolResult('browser', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'status': 'completed', 'read_kind': 'text'} for url in (first, second)],
        'documents': [
            {'url': first, 'headings': [{'level': 1, 'text': '青い家'}]},
            {'url': second, 'primary_heading': 'Casa Azul'},
        ],
    })
    reply = ground_research_links(
        f'[青い家]({first}) $37\n[Casa Azul]({second}) $47\n[Casa Azul]({first})\n[Working checkout]({second})',
        [source], lambda row: row.status == 'completed', discovery_ledger([source]))
    assert reply.splitlines() == [
        f'[青い家]({first}) $37', f'[Casa Azul]({second}) $47',
        f'[example.test]({first})', f'[example.test]({second})',
    ]


def test_verified_group_destinations_use_selected_receipts_and_observed_navigation():
    from nullion.request_outcomes import verified_research_group_destinations

    first, sequel, companion, ambiguous = (f'https://example.test/{key}' for key in
                                          ('first', 'sequel', 'companion', 'ambiguous'))
    titles = {f'https://example.test/background-{i}': f'Unrelated title {i}' for i in range(5)}
    titles.update({first: 'El río', sequel: 'El río II', companion: 'El río — video', ambiguous: 'El río II — video'})
    source = ToolResult('page', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'status': 'completed', 'read_kind': 'text'} for url in titles],
        'documents': [{'url': url, 'primary_heading': title, 'text': title} for url, title in titles.items()],
    })
    landing = source.output['pages'][list(titles).index(companion)]
    landing['followed_link'] = {'source_url': first, 'destination_url': 'https://example.test/redirect'}
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'links', 'kind': 'source_link', 'description': 'Enlaces confirmados'}]}, [])
    checkpoint.outcomes = apply_scope(checkpoint.outcomes, update('links', refs=[
        evidence('page', f'/pages/{i}/page_url', url) for i, url in enumerate(titles)]), [source])
    groups = [
        {'subject': titles[url], 'fields': [{'label': 'Enlace', 'evidence': evidence(
            'page', f'/pages/{list(titles).index(url)}/page_url', url)}]}
        for url in (first, sequel)
    ]
    groups.append({'subject': titles[ambiguous], 'fields': groups[1]['fields']})
    findings = verified_research_group_destinations(checkpoint, [source], lambda _: True, groups)

    assert findings == [('el río', f'**El río** — {first} · {companion}'), ('el río ii', f'**El río II** — {sequel}')]
    assert verified_research_group_destinations(checkpoint, [source], lambda _: True, groups,
        exclude_subjects={'el río'}) == [('el río ii', f'**El río II** — {sequel}')]

    from nullion.request_outcomes import register_field_reference

    first_ref = register_field_reference(source, f"/pages/{list(titles).index(first)}/page_url", first)
    sequel_ref = register_field_reference(source, f"/pages/{list(titles).index(sequel)}/page_url", sequel)
    typed = [
        {**group, 'subject': '翻訳された同じタイトル', 'primary_source': {'evidence_ref': reference}}
        for group, reference in zip(groups[:2], (first_ref, sequel_ref), strict=True)
    ]
    assert verified_research_group_destinations(checkpoint, [source], lambda _: True, typed) == findings
    forged = {**groups[0], 'primary_source': {'evidence_ref': 'E0123456789abcdef'}}
    assert verified_research_group_destinations(checkpoint, [source], lambda _: True, [forged]) == []


def test_research_link_projection_removes_only_accidental_emphasis_around_bare_urls():
    from nullion.request_outcomes import ground_research_links
    from nullion.search_coverage import discovery_ledger

    title = '予約状況'
    url = 'https://example.test/'
    actual_stars = 'https://example.test/a**b'
    guessed_url = 'https://example.test/guess'
    read = ToolResult('pages', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': link, 'text': title} for link in (url, actual_stars)],
    })
    reply = ground_research_links(
        f'- **{url}** — {title}\nActual path {actual_stars}\n'
        f'**[予約]({guessed_url})**\n- **{guessed_url}** — **確認中**',
        [read], lambda _: True, discovery_ledger([read]))
    assert reply.splitlines() == [f'- {url} — {title}', f'Actual path {actual_stars}', '', '-  — **確認中**']


@pytest.mark.parametrize("answer", ["   ", "[確認](https://example.test/guess)", "- [確認](https://example.test/guess)"])
def test_research_answer_without_displayable_content_cannot_mark_outcomes_verified(answer):
    from nullion.request_outcomes import apply_research_answer

    checkpoint = WorkflowCheckpoint("w", "c", "g")
    checkpoint.outcomes = apply_scope({}, {"required_outcomes": [{"id": "price", "description": "料金"}]}, [])
    source = result()
    arguments = {"answer": answer, **update("price", refs=[captured(source, '/price', 37)])}
    with pytest.raises(ValueError, match="displayable text"):
        apply_research_answer(arguments, checkpoint, [source], None, lambda _: True)
    assert checkpoint.outcomes["price"]["status"] == "pending"


def test_research_public_reply_hides_registered_markers_and_preserves_urls_and_other_identifiers():
    from nullion.request_outcomes import ground_research_links, register_field_reference

    native = result()
    price = register_field_reference(native, "/price", 37)
    state = register_field_reference(native, "/state", "ready")
    page = f"https://example.test/lookup?ref={price}"
    opened = ToolResult("opened", "web_fetch", "completed", {"url": page})
    published = ground_research_links(
        f"37 € cite{price}{state}\n在庫あり【{state}】\nSKU E0123456789abcdef\n[Ver]({page})",
        [native, opened], lambda _: True, {"observed_sources": [{"url": page}]})
    assert published == f"37 €\n在庫あり\nSKU E0123456789abcdef\n[example.test]({page})"


def test_research_answer_ignores_unselected_tool_evidence_and_credentials_in_links():
    from nullion.request_outcomes import apply_research_answer

    checkpoint = WorkflowCheckpoint("w", "c", "g")
    checkpoint.outcomes = apply_scope({}, {"required_outcomes": [{"id": "price", "description": "料金"}]}, [])
    unrelated = result(output={"price": 37})
    url = "https://example.test/catalog?token=fixture-secret-value"
    native = ToolResult("web", "web_fetch", "completed", {"text": f"Read {url}"})
    findings = {}
    answer = apply_research_answer(
        {"answer": f"Read the catalog [here]({url}).", **update("price", refs=[captured(unrelated, "/price", 37)]),
         "findings": [{"text": "37", "evidence": [captured(unrelated, "/price", 37)]}]},
        checkpoint, [unrelated, native], None, lambda row: row is native, findings=findings,
    )
    assert findings == {} and checkpoint.outcomes["price"]["status"] == "pending"
    assert "fixture-secret-value" not in answer


def test_research_answer_keeps_whole_batch_passage_for_repeated_excerpt():
    from nullion.request_outcomes import apply_research_answer, research_outcomes_supported

    quote = 'Revisión de Lumbre'
    batch = ToolResult('owned-batch', 'email_read', 'completed', {'result_kind': 'email_message_batch',
        'messages': [{'invocation_id': 'owned-child', 'status': 'completed', 'output': {
            'evidence_scope': {'kind': 'email_message'},
            'message': {'subject': quote, 'body': quote + ' — ' + quote},
        }}]})
    checkpoint = WorkflowCheckpoint('work', 'conversation', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'subject', 'description': 'Asunto'}, {'id': 'body', 'description': 'Texto'},
    ]}, [])
    errors = []
    answer = {'answer': quote, 'outcome_updates': [
        {'id': 'subject', 'status': 'verified', 'evidence': [captured(batch, '/messages/0/output/message/subject', quote)]},
        {'id': 'body', 'status': 'verified', 'evidence': [
            passage(batch, '/messages/0/output/message/body', quote)]},
    ]}
    assert apply_research_answer(answer, checkpoint, [batch], None, lambda _: True, citation_errors=errors) == quote
    assert checkpoint.outcomes['subject']['status'] == 'verified'
    assert not errors
    proof, = checkpoint.outcomes['body']['evidence']
    assert proof['value'] == quote + ' — ' + quote
    assert proof['json_pointer'] == '/messages/0/output/message/body'
    assert research_outcomes_supported(checkpoint, [batch], lambda _: True)


def test_research_unresolved_id_does_not_disclose_redacted_fields():
    from nullion.request_outcomes import apply_research_answer

    value = 'fixture-occurrence'
    native = ToolResult('owned-mail', 'email_read', 'completed', {
        'body': value + '\npassword: ' + value + '\n',
    })
    checkpoint = WorkflowCheckpoint('work', 'conversation', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [{'id': 'fact', 'description': '確認'}]}, [])
    errors = []
    reference = UNKNOWN_REF

    apply_research_answer({'answer': '確認', **update('fact', refs=[reference])}, checkpoint, [native],
                          None, lambda _: True, citation_errors=errors)

    assert checkpoint.outcomes['fact']['status'] == 'pending'
    assert [row['id'] for row in errors] == ['fact'] and errors[0]['unresolvable_reference']
    assert value not in str(errors)


def test_research_answer_checks_comparisons_against_source_inputs_or_calculation_values():
    from nullion.request_outcomes import apply_research_answer, research_outcomes_supported

    checkpoint = WorkflowCheckpoint("w", "c", "g")
    checkpoint.outcomes = apply_scope({}, {"required_outcomes": [
        {"id": "total", "kind": "computation", "description": "合計"},
    ]}, [])
    native = ToolResult("source", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "completed_pages": 1,
        "documents": [{"price": 37}], "items": [],
    })
    computed = ToolResult("calc", "code_mode", "completed", {"value": {"total": 74}})
    receipts = [native, computed]
    is_source = lambda row: row is native
    for refs in ([captured(native, "/completed_pages", 1)], [UNKNOWN_REF]):
        errors = []
        apply_research_answer({"answer": "合計約74。", **update("total", refs=refs)},
                              checkpoint, receipts, None, is_source, citation_errors=errors)
        assert [row['id'] for row in errors] == ['total']
        assert not research_outcomes_supported(checkpoint, receipts, is_source)
    apply_research_answer({"answer": "合計74。", **update("total", refs=[captured(computed, "/value/total", 74)])},
                          checkpoint, receipts, None, is_source)
    assert research_outcomes_supported(checkpoint, receipts, is_source)


def test_research_answer_uses_successful_terminal_stdout_without_admitting_metadata_or_urls():
    from nullion.request_outcomes import (
        apply_research_answer, register_excerpt_reference, research_outcomes_supported, terminal_stdout_observed,
    )

    local_url = 'https://local.example.test/diagnostics'
    stdout = f'メモリ: 24 GiB\n{local_url}'
    shell = ToolResult('shell', 'terminal_exec', 'completed', {'stdout': stdout, 'stderr': 'notice', 'exit_code': 0})
    assert terminal_stdout_observed(shell)
    for fields in ({'exit_code': 1}, {'exit_code': False}, {'stdout': ' '}, {'output_complete': False},
                   {'command_executed': False}):
        assert not terminal_stdout_observed(ToolResult('shell', 'terminal_exec', 'completed',
                                                       {**shell.output, **fields}))
    assert not terminal_stdout_observed(ToolResult('shell', 'terminal_exec', 'failed', shell.output))
    assert not terminal_stdout_observed(ToolResult('vm', 'code_mode', 'completed', shell.output))

    checkpoint = WorkflowCheckpoint('work', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'spec', 'description': '搭載されているメモリ'}, {'id': 'fit', 'kind': 'computation', 'description': '互換性'},
    ]}, [])
    public = ToolResult('web', 'web_fetch', 'completed', {'minimum': 16})
    receipts = [shell, public]
    source_completed = lambda row: row is public
    for field in ('exit_code', 'stderr'):
        errors = []
        apply_research_answer({'answer': '24 GiB', **update('spec', refs=[captured(shell, f'/{field}', shell.output[field])])},
                              checkpoint, receipts, None, source_completed, citation_errors=errors)
        assert [row['id'] for row in errors] == ['spec']
        assert checkpoint.outcomes['spec']['status'] == 'pending'

    reference = {'evidence_ref': register_excerpt_reference(shell, '/stdout', 0, 'メモリ: 24 GiB')}
    answer = apply_research_answer({'answer': f'24 GiB、必要条件の16 GiBを満たします。 [診断]({local_url})', 'outcome_updates': [
        *update('spec', refs=[reference])['outcome_updates'],
        *update('fit', refs=[reference, captured(public, '/minimum', 16)])['outcome_updates'],
    ]}, checkpoint, receipts, None, source_completed)
    assert '24 GiB' in answer and local_url not in answer
    assert research_outcomes_supported(checkpoint, receipts, source_completed)


def test_marker_cleanup_preserves_parsed_links_with_nested_labels():
    from nullion.request_outcomes import _research_public_text, register_field_reference

    native = result()
    reference = register_field_reference(native, "/price", 37)
    heading_link = f"[説明 [[{reference}]]](https://example.test/a_(page))"
    assert _research_public_text(f"{heading_link}\n37 € [[{reference}]]", [native]) == f"{heading_link}\n37 €"


@pytest.mark.parametrize(('stdout', 'quote', 'accepted'), [
    ('認証済み\n来訪者 24\n', '来訪者 24', True),
    ('来訪者 24\n来訪者 24\n', '来訪者 24', False),
    ('認証済み\n来訪者 42\n', '来訪者 24', False),
])
def test_implicit_terminal_excerpt_requires_an_exact_unique_native_match(stdout, quote, accepted):
    result = ToolResult('shell', 'terminal_exec', 'completed', {'stdout': stdout, 'exit_code': 0})
    outcomes = apply_scope({}, {'required_outcomes': [{'id': 'traffic', 'description': '来訪者数'}]}, [])
    arguments = update('traffic', refs=[evidence('shell', '/stdout', quote)])
    if not accepted:
        with pytest.raises(ValueError):
            apply_scope(outcomes, arguments, [result])
        return
    proof, = apply_scope(outcomes, arguments, [result])['traffic']['evidence']
    assert proof['offset'] == stdout.index(quote)
    assert proof['value'] == quote


def test_research_fallback_shows_compact_fact_values_without_raw_passages_or_terminal_output():
    from nullion.request_outcomes import apply_research_answer

    terminal = ToolResult('shell', 'terminal_exec', 'completed', {'stdout': 'Fixture internal marker', 'exit_code': 0})
    page = ToolResult('web', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection', 'documents': [{
        'requirements': 16, 'text': 'Page navigation\nLong source material', 'title': 'Raw ' * 60,
    }]})
    checkpoint = WorkflowCheckpoint('work', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'remote', 'description': '必要なメモリ'}, {'id': 'local', 'description': '端末の内容'},
    ]}, [])
    public = [captured(page, f'/documents/0/{field}', value) for field, value in page.output['documents'][0].items()]
    private = captured(terminal, '/stdout', terminal.output['stdout'])
    groups = []
    apply_research_answer({'answer': '最低16 GiB', 'findings': [
        {'text': 'Unsupported conclusion', 'evidence': [*public, private]},
    ], 'outcome_updates': [*update('remote', refs=public)['outcome_updates'], *update('local', refs=[private])['outcome_updates']]},
        checkpoint, [terminal, page], None, lambda row: row is page, fallback_finding_groups=groups)
    from nullion.request_outcomes import partial_research_findings
    _, findings = partial_research_findings(checkpoint, [terminal, page], lambda row: row is page,
                                           finding_groups=groups)
    assert findings == ['16']
    assert research_findings(checkpoint, [terminal, page], lambda row: row is page) == ['必要なメモリ — 16']


def test_delivery_manifest_keeps_unchanged_native_source_references_valid():
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.request_outcomes import register_field_reference

    native = result()
    reference = register_field_reference(native, '/price', 37)
    declaration = {'required_outcomes': [{'id': 'fact', 'description': '料金'}]}
    report = update('fact', refs=[{'evidence_ref': reference}])
    rows = apply_scope(apply_scope({}, declaration, []), report, [native])
    record_delivery_manifest([native], ['/artifact/report.html'])
    refresh(rows, [native])
    assert satisfied(rows)
    assert satisfied(apply_scope(apply_scope({}, declaration, []), report, [native]))
    native.output['price'] = 38
    refresh(rows, [native])
    assert set(pending(rows)) == {'fact'}


@pytest.mark.parametrize('variant', ['archive', 'file', 'wrong_path', 'reference', 'missing', 'superseded',
    'python_value', 'python_forged', 'python_ambiguous', 'native_observation', 'failed_wrapper', 'failed_python_value'])
def test_code_mode_artifact_outcome_requires_the_exact_current_producer(tmp_path, variant):
    from nullion.code_mode import _native_artifact_receipts

    path = str(tmp_path / 'result.zip')
    producer = 'file_write' if variant == 'file' else 'archive_create'
    requirements = {'_native_artifact_media': {'version': 1, 'extension': '.zip'}} if variant == 'file' else {}
    output = {'artifact_path': path, 'action_receipt': {
        'type': 'action_receipt', 'action': producer, 'object_id': path}}
    if variant != 'file':
        output['artifact_descriptors'] = [{'path': path, 'role': 'deliverable'}]
    native = ToolResult('producer', producer, 'completed', output, response_requirements=requirements)
    rows, _ = _native_artifact_receipts([native])
    if variant == 'python_forged':
        rows.clear()
    elif variant == 'python_ambiguous':
        rows.append({**rows[0], 'invocation_id': 'duplicate'})
    wrapper_status = 'failed' if variant.startswith('failed_') else 'completed'
    wrapper = ToolResult('program', 'code_mode', wrapper_status, {'native_artifact_receipts': rows, 'value': {'path': path},
        'native_observations': [{'invocation_id': native.invocation_id, 'output': {'artifact_path': path}}]})
    candidates = [wrapper] if variant == 'missing' else [native, wrapper]
    if variant == 'superseded':
        candidates.append(ToolResult('replacement', producer, 'completed', output))
    if variant == 'reference':
        rows[0]['artifact']['role'] = 'reference'
    value = str(tmp_path / 'other.zip') if variant == 'wrong_path' else path
    pointer = ('/value/path' if variant.startswith('python_') or variant == 'failed_python_value'
               else '/native_artifact_receipts/0/artifact/path')
    if variant == 'native_observation':
        pointer = '/native_observations/0/output/artifact_path'
    registry = SimpleNamespace(get_spec=lambda name: SimpleNamespace(
        side_effect_class=ToolSideEffectClass.READ if name == 'code_mode' else ToolSideEffectClass.WRITE))
    outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'file', 'description': '完成ファイル', 'kind': 'artifact'},
    ]}, [])

    submission = update('file', refs=[evidence('program', pointer, value)])
    if variant not in {'archive', 'file', 'python_value', 'native_observation', 'failed_wrapper'}:
        with pytest.raises(ValueError, match='native producer path|failed or blocked'):
            apply_scope(outcomes, submission, candidates, registry=registry)
        return
    checked = apply_scope(outcomes, submission, candidates, registry=registry)
    native_pointer = '/artifact_path' if variant == 'file' else '/artifact_descriptors/0/path'
    reference, = checked['file']['evidence']
    assert {key: reference[key] for key in ('invocation_id', 'json_pointer', 'value')} == evidence(
        'producer', native_pointer, path)
    assert satisfied(checked)


def test_selected_report_outcome_expires_when_the_same_path_changes(tmp_path):
    from nullion.artifact_evidence import artifact_review_records
    from nullion.artifact_lifecycle import record_delivery_manifest
    from nullion.request_outcomes import bind_selected_artifact
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    path = tmp_path / 'report.html'
    path.write_text('<p>37</p>')
    native = ToolResult('write-result', 'file_write', 'completed', {'artifact_path': str(path)})
    registry = ToolRegistry()
    registry.register(ToolSpec('file_write', 'write', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
                               False, 10), lambda _: None)
    registry.register(ToolSpec('file_read', 'read', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                               False, 10), lambda _: None)
    readback = ToolResult('read-result', 'file_read', 'completed', {'artifact_descriptors': [
        {'path': str(path), 'role': 'deliverable', 'origin': 'existing_workspace_artifact'}]})
    checkpoint = WorkflowCheckpoint('workflow', 'channel', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'deliverable', 'description': '資料ファイル', 'kind': 'artifact'}]}, [])
    record, = artifact_review_records([str(path)], [native, readback], registry=registry, allowed_roots=[tmp_path])[0]
    assert bind_selected_artifact(checkpoint, record, [native, readback], registry)
    redundant = update('deliverable', refs=[evidence('wrong-receipt', '/artifact_path', str(path))])
    assert apply_scope(checkpoint.outcomes, redundant, [native, readback], registry=registry) == checkpoint.outcomes
    record_delivery_manifest([native], [str(path)])
    restored = WorkflowCheckpoint.restore(deepcopy(checkpoint.to_dict()), workflow_id='workflow',
                                          conversation_id='channel', goal_digest='goal')
    refresh(restored.outcomes, [native, readback], registry=registry)
    assert satisfied(restored.outcomes)
    assert 'selected_artifact' not in str(snapshot(restored.outcomes))
    submission = update('deliverable', refs=[evidence('write-result', '/artifact_path', str(path))])
    restored.outcomes = apply_scope(restored.outcomes, submission, [native, readback], registry=registry)
    path.write_text('<p>52</p>')
    refresh(restored.outcomes, [native, readback], registry=registry)
    assert set(pending(restored.outcomes)) == {'deliverable'}
    modified, = artifact_review_records([str(path)], [native, readback], registry=registry, allowed_roots=[tmp_path])[0]
    assert not bind_selected_artifact(restored, modified, [native, readback], registry)
    with pytest.raises(ValueError, match='selected artifact changed'):
        apply_scope(restored.outcomes, submission, [native, readback], registry=registry)
    replacement = ToolResult('new-write', 'file_write', 'completed', {'artifact_path': str(path)})
    newer, = artifact_review_records([str(path)], [replacement], registry=registry, allowed_roots=[tmp_path])[0]
    assert bind_selected_artifact(restored, newer, [native, replacement, readback], registry)
    assert satisfied(restored.outcomes)


def test_stalled_worker_releases_handoff_once_a_source_read_is_ready():
    from nullion.source_observation_contract import pending_source_continuation

    stalled = ToolResult('worker', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations',
        'continuation': {'kind': 'alternative_source', 'reason': 'browser_interaction_stalled',
                         'source_url': 'https://example.test/initial', 'tool_names': ['browser_read_pages', 'web_fetch']},
    })
    url = 'https://example.test/results'
    alternative = ToolResult('native', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'status': 'completed', 'readiness': {'condition_verified': False}}],
        'documents': [{'url': url, 'text': '確認結果 37'}],
    })
    assert pending_source_continuation([stalled, alternative])
    alternative.output['pages'][0]['readiness']['condition_verified'] = True
    assert pending_source_continuation([stalled, alternative]) is None
    direct = ToolResult('fallback', 'web_fetch', 'completed', {'url': url, 'status_code': 403, 'text': 'Access denied'})
    assert pending_source_continuation([stalled, direct])
    direct.output.update(status_code=200, text='確認結果 37')
    assert pending_source_continuation([stalled, direct]) is None


def test_timeout_sections_are_owned_by_the_requested_document():
    from nullion.request_outcomes import captured_research_sections, captured_research_sections_reply

    def page(invocation_id, url):
        return ToolResult(invocation_id, 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'requested_url': url, 'page_url': url}],
            'documents': [{'url': url, 'section_records': [
                {'title': title, 'detail': 'MEDIA:/tmp/private.txt'} for title in ('森', '湖', '丘')]}],
        })

    owned = page('owned', 'https://example.test/article')
    unrelated = ToolResult('other', 'browser_read_pages', 'completed', {
        **owned.output, 'documents': [{'url': 'https://other.test/article',
            'section_records': [{'title': '外部'}] * 3}],
    })
    capture = captured_research_sections('https://example.test/article 一覧にして', [owned, unrelated], lambda _: True)
    assert capture['source_url'] == 'https://example.test/article'
    reply = captured_research_sections_reply(capture)
    assert all(label in reply for label in ('森', '湖', '丘'))
    assert '外部' not in reply and 'MEDIA:' not in reply
    assert captured_research_sections('https://unrelated.test/ 一覧にして', [owned], lambda _: True) is None
    linked = ('https://example.test/article?utm_source=Newsletter&utm_campaign=run'
              '&goal=0_account-run-383&mc_cid=run')
    assert captured_research_sections(linked, [owned], lambda _: True) == capture
    assert captured_research_sections(linked + '&edition=2', [owned], lambda _: True) is None
    exact = page('exact', linked)
    exact.output['documents'][0]['section_records'][0]['title'] = '正確'
    assert captured_research_sections(linked, [exact, owned], lambda _: True)['sections'][0]['title'] == '正確'
    functional = page('functional', 'https://example.test/article?filter=a+b')
    assert captured_research_sections('https://example.test/article?filter=a%20b', [functional], lambda _: True) is None
    assert captured_research_sections('https://example.test/article?goal=download', [owned], lambda _: True) is None
    fragment = page('fragment', 'https://example.test/article#photos')
    assert captured_research_sections('https://example.test/article#schedule', [fragment], lambda _: True) is None
    assert captured_research_sections('https://example.test/article#photos', [fragment], lambda _: True)


def test_research_timeout_projection_rejects_retained_or_followed_sections_and_redacts_before_clipping():
    from nullion.request_outcomes import captured_research_sections, research_recovery_documents

    url = 'https://source.test/article'
    destination = 'https://outside.test/results'
    document = {'url': destination, 'text': 'a' * 487 + ' token=private_expression_' + 'x' * 60,
        'section_records': [{'title': name} for name in ('森', '湖', '丘')]}
    source = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [document], 'pages': [{
            'status': 'completed', 'read_kind': 'text', 'requested_url': url, 'page_url': destination,
            'followed_link': {'destination_url': destination},
        }],
    })
    complete = lambda _: True
    assert captured_research_sections(url, [source], complete) is None
    del source.output['pages'][0]['followed_link']
    source.response_requirements = {'_retained_observation': True}
    assert captured_research_sections(url, [source], complete) is None
    assert research_recovery_documents([source], complete) == []
    source.response_requirements = {}
    [excerpt] = research_recovery_documents([source], complete)
    assert 'priv' not in excerpt['excerpt']
    assert 'evidence_ref' not in excerpt


@pytest.mark.parametrize('read_kind', [
    'direct', 'redirect', 'signed_redirect', 'long_redirect', 'followed', 'failed', 'reused', 'mixed_destination',
])
def test_focused_writer_excerpt_uses_only_the_direct_current_source(read_kind):
    from nullion.request_outcomes import research_recovery_documents

    target = 'https://vendor.test/product'
    observed = {
        'redirect': 'https://vendor.test/canonical',
        'signed_redirect': 'https://vendor.test/canonical?X-Amz-Signature=test-only',
        'long_redirect': 'https://vendor.test/canonical?variant=' + 'a' * 420,
    }.get(read_kind, target)
    requested = target + '?utm_source=listing'
    source = ToolResult('native', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'requested_url': requested, 'page_url': observed, 'read_kind': 'text',
                   'status': 'failed' if read_kind == 'failed' else 'completed',
                   **({'followed_link': {'destination_url': observed}} if read_kind == 'followed' else {}),
                   **({'reused_from': 'old'} if read_kind == 'reused' else {})},
                  {'page_url': 'https://background.test/', 'status': 'completed', 'read_kind': 'text'}],
        'documents': [{'url': 'https://background.test/', 'text': 'Résumé général'},
                      {'url': observed, 'text': 'Reserva reembolsable de 20 euros.'}],
        **({'reused_pages': 1} if read_kind == 'reused' else {}),
    })
    if read_kind == 'mixed_destination':
        source.output['pages'].insert(0, {'requested_url': 'https://alternate.test/', 'page_url': observed,
                                         'status': 'completed', 'read_kind': 'text',
                                         'followed_link': {'destination_url': observed}})
        source.output['documents'].insert(0, {'url': observed, 'text': 'Una oferta de otra página.'})

    documents = research_recovery_documents([source], lambda row: True, requested_url=target)

    if read_kind in {'direct', 'redirect'}:
        [document] = documents
        assert document['url'] == observed
        assert document['excerpt'] == 'Reserva reembolsable de 20 euros.'
        assert document['evidence_ref']
    else:
        assert documents == []


def test_article_fallback_keeps_authored_rows_and_checks_scope_without_a_file():
    from nullion.request_outcomes import mismatched_source_file_outcome_ids, missing_captured_research_sections

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'data', 'description': '資料の内容'},
        {'id': 'layout', 'kind': 'artifact', 'description': '一覧'},
    ]}, [])
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {'requested_outcome': 'unspecified',
        'artifact_extensions': []})
    assert mismatched_source_file_outcome_ids(checkpoint, [scope]) == {'layout'}
    scope.output['artifact_extensions'] = ['.pdf']
    assert not mismatched_source_file_outcome_ids(checkpoint, [scope])
    scope.output['artifact_extensions'] = []
    scope.output['required_tool_names'] = ['file_write']
    registry = SimpleNamespace(get_spec=lambda _: SimpleNamespace(
        produced_artifact_extensions=('.txt',), side_effect_class=ToolSideEffectClass.WRITE))
    assert not mismatched_source_file_outcome_ids(checkpoint, [scope], registry=registry)
    scope.output['unavailable_required_tool_names'] = scope.output.pop('required_tool_names')
    assert not mismatched_source_file_outcome_ids(checkpoint, [scope], registry=registry)
    del scope.output['unavailable_required_tool_names']
    scope.output['explicit_tool_names'] = ['browser_click_id']
    registry = SimpleNamespace(get_spec=lambda name: SimpleNamespace(
        code_mode_ui_interaction=name == 'browser_click_id', side_effect_class=ToolSideEffectClass.WRITE))
    assert mismatched_source_file_outcome_ids(checkpoint, [scope], registry=registry) == {'layout'}
    scope.output['explicit_tool_names'].append('file_patch')
    assert not mismatched_source_file_outcome_ids(checkpoint, [scope], registry=registry)

    capture = {'sections': [{'title': name, 'detail': ''} for name in ('森', '湖', '丘')]}
    missing, has_rows = missing_captured_research_sections('森、湖、丘。', capture)
    assert missing == capture['sections'] and not has_rows
    for commentary in ('• Unable to show 森、湖、丘。', '| 森 | 湖 | 丘 |'):
        missing, has_rows = missing_captured_research_sections(commentary, capture)
        assert missing == capture['sections'] and not has_rows
    missing, has_rows = missing_captured_research_sections('| 見出し | 最寄り駅 |\n|---|---|\n| 森 | 森駅 |', capture)
    assert missing == capture['sections'][1:] and has_rows


@pytest.mark.parametrize("selection", ["legacy", "independent", "background", "replaced", "approval_receipt", "missing_lineage"])
def test_file_selection_reuses_only_the_unique_original_for_the_declared_format(tmp_path, monkeypatch, selection):
    import hashlib

    import nullion.agent_turn.tool_step as turn_tool_step

    file = tmp_path / "既存.pdf"
    file.write_bytes(b"%PDF-1.4\noriginal test bytes")
    digest = hashlib.sha256(file.read_bytes()).hexdigest()
    monkeypatch.setattr(turn_tool_step, "_artifact_verification_roots", lambda state, results: (tmp_path,))
    record = {"turn_id": "parent", "conversation_id": "c", "workspace_id": "w", "artifact_refs": [{
        "path": str(file), "availability": "available",
        "version": {"producer_invocation_id": "original", "sha256": digest},
    }]}
    history = ToolResult("history", "chat_history_search", "completed", {
        "workspace_id": "w", "matches": [record], "structured_matches": [deepcopy(record)],
    })
    scope = ToolResult("scope", "request_tool_scope", "completed", {
        "required_tool_names": ["chat_history_search"], "artifact_extensions": [".pdf"],
        "source_artifact_delivery_requested": True, "read_only_source_delivery": True,
    })
    linked = selection != "independent"
    flow = {"request_context": {"parent_turn_id": "parent"}} if linked else {}
    if selection not in {"legacy", "independent"}:
        scope.output["linked_artifact_source"] = "parent_turn"
        if selection != "missing_lineage":
            flow["selected_request_context"] = {"parent_turn_id": "parent", "goal_replaced": selection == "replaced",
                "turns": [{"turn_id": "parent", "context_only": True,
                           "context_kind": "scheduled_approval_receipt" if selection == "approval_receipt" else None}]}
    state = {"conversation_id": "c" if linked else "different-current-chat", "user_message": "同じPDFと日付を確認",
        "tool_flow_context": flow, "tool_results": [scope, history], "tool_registry": SimpleNamespace()}
    point = WorkflowCheckpoint("workflow", "c", "goal")
    point.outcomes = apply_scope({}, {"required_outcomes": [
        {"id": "attachment", "kind": "artifact", "description": "同じ書類"},
        {"id": "dates", "kind": "fact", "description": "日付を確認"},
    ]}, [])
    if selection in {"replaced", "approval_receipt", "missing_lineage"}:
        assert turn_tool_step._bind_linked_history_artifact(state, point) == []
        assert point.outcomes["attachment"]["status"] == "pending"
        return
    if not linked:
        assert turn_tool_step._bind_linked_history_artifact(state, point) == []
    assert turn_tool_step._bind_linked_history_artifact(state, point, None if linked else f"MEDIA:{file}") == [str(file)]
    assert point.outcomes["attachment"]["status"] == "verified"
    assert point.outcomes["dates"]["status"] == "pending"
    refresh(point.outcomes, state["tool_results"])
    assert point.outcomes["attachment"]["status"] == "verified"


def test_browser_coverage_uses_only_distinct_completed_current_pages():
    from nullion.request_outcomes import read_coverage_footer

    outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'scope', 'kind': 'read_coverage', 'description': '調べた範囲'}]}, [])
    url = 'https://catalog.test/items/37'
    batch = {'result_kind': 'browser_page_collection', 'pages': [
        {'status': 'completed', 'page_url': url}, {'status': 'completed', 'page_url': url},
        {'status': 'failed', 'page_url': 'https://catalog.test/items/73'}]}
    native = ToolResult('now', 'browser_read_pages', 'completed', batch)
    retained = ToolResult('old', 'browser_read_pages', 'completed',
        {'result_kind': 'browser_page_collection', 'pages': [
            {'status': 'completed', 'page_url': 'https://catalog.test/items/92'}]},
        response_requirements={'_retained_observation': True})
    with pytest.raises(ValueError, match='completed by the runtime'):
        apply_scope(outcomes, update('scope'), [native])
    refresh(outcomes, [native, retained])
    assert satisfied(outcomes)
    assert read_coverage_footer(outcomes, [native, retained]) == 'Pages checked for this request: 1.'
    saved = WorkflowCheckpoint('coverage', 'web:test', 'goal', outcomes=outcomes)
    restored = WorkflowCheckpoint.restore(deepcopy(saved.to_dict()), workflow_id='coverage',
                                          conversation_id='web:test', goal_digest='goal')
    assert restored.outcomes['scope']['kind'] == 'read_coverage'
    refresh(restored.outcomes, [retained])
    assert pending(restored.outcomes) and not read_coverage_footer(restored.outcomes, [retained])


def test_inline_draft_cannot_be_verified_against_an_unrelated_native_result():
    from nullion.request_outcomes import inline_draft_submission

    checkpoint = SimpleNamespace(outcomes=apply_scope({}, {'required_outcomes': [
        {'id': 'draft', 'kind': 'inline_draft', 'description': 'Borrador'}]}, []))
    with pytest.raises(ValueError, match='completed by the runtime'):
        apply_scope(checkpoint.outcomes, update('draft'), [result()])
    with pytest.raises(ValueError, match='visible body'):
        inline_draft_submission(checkpoint, {'drafts': [{'id': 'draft', 'body': ' '}]})
    assert inline_draft_submission(checkpoint, {'drafts': [{'id': 'draft', 'body': 'Pedido 05B33'}]}) == {
        'draft': 'Pedido 05B33'}
    assert not satisfied(checkpoint.outcomes)


def test_post_production_shell_scope_preserves_the_declared_file_set():
    from nullion.workflow_recovery import _retain_file_contract_during_shell_check

    contract = {"report": {"kind": "artifact", "required": True, "status": "verified"}}
    scope = ToolResult("validation", "request_tool_scope", "completed", {
        "selected_tool_names": ["terminal_exec"],
    })
    pdf = ToolResult("pdf", "pdf_create", "completed", {"artifact_path": "/tmp/candidate.pdf"})
    extra = {"id": "verification", "description": "PDFの検査", "kind": "artifact"}
    arguments = {"required_outcomes": [extra], "artifact_extensions": [".pdf"]}
    assert _retain_file_contract_during_shell_check(contract, arguments, scope, [pdf])["required_outcomes"] == []
    new_output = {**arguments, "artifact_extensions": [".pdf", ".zip"]}
    assert _retain_file_contract_during_shell_check(contract, new_output, scope, [pdf]) is new_output

@pytest.mark.parametrize("flags,enabled,delivery,disabled", [
    ({}, False, "verified", "verified"),
    ({}, True, "verified", "pending"),
    ({"_retained_observation": True}, False, "pending", "pending"),
])
def test_manual_handoff_verifies_only_its_owned_outcomes(flags, enabled, delivery, disabled):
    from nullion.request_outcomes import apply_scope, refresh
    from nullion.tools import ToolResult

    outcomes = apply_scope({}, {"required_outcomes": [
        {"id": "delivery", "description": "配信", "kind": "scheduled_delivery"},
        {"id": "disabled", "description": "Permanece desactivada", "kind": "schedule_disabled"},
        {"id": "independent", "description": "別の情報", "kind": "fact"},
        {"id": "independent_action", "description": "Autre action", "kind": "action"},
    ]}, [])
    row = ToolResult("run", "run_cron", "completed", {
        "id": "test-cron",
        "delivery_status": "deferred",
        "deferred_execution": {"version": 1, "phase": "accepted", "owner": "cron_delivery",
            "handle": "test-cron", "configuration": {"run_stamp": "2026-01-01T00:00:00Z", "enabled": enabled}},
        "action_receipt": {"type": "action_receipt", "action": "started", "object_type": "cron",
                           "object_id": "test-cron"},
    }, response_requirements=flags)
    refresh(outcomes, [row])
    assert {key: value['status'] for key, value in outcomes.items()} == {
        "delivery": delivery, "disabled": disabled, "independent": "pending", "independent_action": "pending",
    }


@pytest.mark.parametrize(('case', 'allowed'), [
    ('captured-listing', True), ('unopened-source', False), ('failed-containing-page', False),
    ('quoted-url', False), ('retained-listing', False), ('guessed-url', False),
])
def test_listed_link_proof_cannot_verify_an_opened_source(case, allowed):
    from nullion.request_outcomes import append_verified_source_links, research_outcomes_supported

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    containing = 'https://summary.test/'
    link = 'https://summary.test/story'
    capture = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': containing, 'read_kind': 'text',
                   'status': 'failed' if case == 'failed-containing-page' else 'completed'}],
        'documents': [{'url': containing, 'text': 'Últimas noticias',
                       'links': [{'url': link, 'text': 'Titular del día'}]}],
    }, response_requirements={'_retained_observation': True} if case == 'retained-listing' else None)
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'link', 'kind': 'source_link' if case == 'unopened-source' else 'listed_link',
         'description': 'Enlace directo'}]}, [])
    ref = evidence('read', '/documents/0/links/0/url', link if case != 'guessed-url' else link + '/guessed')
    if case == 'quoted-url':
        ref['offset'] = 0
    updates = update('link', refs=[ref])
    if not allowed:
        with pytest.raises(ValueError):
            apply_scope(checkpoint.outcomes, updates, [capture], allow_retained=True)
        return
    checkpoint.outcomes = apply_scope(checkpoint.outcomes, updates, [capture])
    assert research_outcomes_supported(checkpoint, [capture], lambda _: True)
    reply = append_verified_source_links('Titular del día', checkpoint, [capture])
    assert reply == f'Titular del día\n\n[{site_of(link)}]({link}) (not opened)'
    assert reply == append_verified_source_links(reply, checkpoint, [capture])
    capture.output['documents'][0]['links'][0]['url'] += '/changed'
    assert not research_outcomes_supported(checkpoint, [capture], lambda _: True)
    assert append_verified_source_links('Titular del día', checkpoint, [capture]) == 'Titular del día'


@pytest.mark.parametrize("listing_status,extra_listing,destination_status,detail_index,verified", [
    ("completed", False, "completed", 0, True),
    ("completed", False, "completed", None, True),
    ("failed", False, "completed", 0, False),
    ("completed", True, "completed", 0, False),
    ("completed", False, "failed", 0, False),
    ("completed", False, "completed", 1, False),
])
def test_detail_url_binds_to_one_fresh_listing(listing_status, extra_listing, destination_status, detail_index, verified):
    from nullion.request_outcomes import apply_research_answer

    home = 'https://catalog.test/'
    link = home + 'record'
    index = ToolResult('index', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': home, 'status': listing_status, 'read_kind': 'text'}],
        'documents': [{'url': home, 'text': 'Artikelübersicht', 'links': [{'url': link}]}],
    })
    destination = ToolResult('destination', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': link, 'status': destination_status, 'read_kind': 'detail'}],
        'details': [{'source_page_url': link, 'record': {'url': link, 'text': 'Angebot 7 €'}},
                    {'source_page_url': home + 'other', 'record': {'url': home + 'other'}}],
    })
    pointer = f'/details/{detail_index}/source_page_url'
    if detail_index is None:
        destination = ToolResult('destination', 'browser_extract_detail', 'completed', {
            'kind': 'browser_dom_detail', 'origin': 'runtime_owned_dom_extractor', 'page_url': link,
            'record': {'url': link, 'title': 'Angebot', 'details': '7 €'},
            'source_record_collections': [{'path': ['record'], 'cardinality': 'one',
                                           'identity_fields': ['title', 'url']}],
        })
        pointer = '/record/url'
    results = [index, destination]
    if extra_listing:
        results.append(ToolResult('another-index', 'browser_read_pages', 'completed', deepcopy(index.output)))
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'link', 'description': 'Direktlink', 'kind': 'listed_link'}]}, [])
    answer = apply_research_answer({'answer': 'Das Angebot kostet 7 €.',
        **update('link', refs=[captured(destination, pointer, link) if detail_index in (None, 0) else UNKNOWN_REF])},
        checkpoint, results, None, lambda _: True)
    assert satisfied(checkpoint.outcomes) is verified
    assert (link in answer) is verified
    if verified:
        assert checkpoint.outcomes['link']['evidence'][0]['invocation_id'] == 'index'
        assert 'not opened' not in answer


@pytest.mark.parametrize('submit', [False, True])
@pytest.mark.parametrize('kind', ['listed', 'unknown', 'signed'])
def test_opened_home_page_cannot_substitute_for_an_unopened_destination(submit, kind):
    from nullion.request_outcomes import apply_research_answer

    home, link = 'https://records.test/', 'https://records.test/destination'
    if kind == 'signed':
        link += '?signature=fixture'
    capture = ToolResult('read', 'browser_extract_text', 'completed', {
        'result_kind': 'browser_rendered_text', 'page_url': home, 'text': '案内',
        'links': [] if kind == 'unknown' else [{'url': link}], 'link_coverage': {'scope_found': True},
    })
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'destination', 'kind': 'source_link', 'description': '確認した行き先'}]}, [])
    checkpoint.discovered_sources = {'observed_sources': [{'url': home}]}
    answer = {'answer': f'掲載先 {link}\n出典 {home}', 'outcome_updates': []}
    if submit:
        answer.update(update('destination', refs=[captured(capture, '/links/0/url', link) if kind != 'unknown' else UNKNOWN_REF]))
    errors = []
    reply = apply_research_answer(answer, checkpoint, [capture], None, lambda _: True, citation_errors=errors)
    assert checkpoint.outcomes['destination']['status'] == 'pending'
    assert ('not opened' in reply) is (kind == 'listed')
    assert [error['id'] for error in errors] == (['destination'] if submit else [])


@pytest.mark.parametrize('copies', [0, 1, 2])
def test_browser_passage_binds_exact_or_whole_repeated_quote(copies):
    from nullion.request_outcomes import apply_research_answer

    url = 'https://source.test/guide'
    quote = '受付は午後七時に終了します。'
    capture = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'status': 'completed'}],
        'documents': [{'url': url, 'text': '案内\n' + ('\n'.join([quote] * copies))}],
    })
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'hours', 'kind': 'fact', 'description': '受付時間'}]}, [])
    errors = []
    apply_research_answer({'answer': quote, **update('hours', refs=[passage(capture, '/documents/0/text', quote)])},
                          checkpoint, [capture], None, lambda _: True, citation_errors=errors)
    assert satisfied(checkpoint.outcomes) is bool(copies)
    if copies:
        proof, = checkpoint.outcomes['hours']['evidence']
        assert proof['json_pointer'] == '/documents/0/text'
        assert proof['offset'] == (len('案内\n') if copies == 1 else 0)
        assert proof['value'] == (quote if copies == 1 else capture.output['documents'][0]['text'])
        assert not errors
    else:
        assert [error['id'] for error in errors] == ['hours']


@pytest.mark.parametrize('status', ['pending', 'blocked'])
def test_implicit_source_citation_respects_a_submitted_status(status):
    from nullion.request_outcomes import apply_research_answer

    url = 'https://records.test/'
    capture = ToolResult('read', 'browser_extract_text', 'completed', {'page_url': url, 'text': '案内'})
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'source', 'kind': 'source_link', 'description': '出典'}]}, [])
    apply_research_answer({'answer': f'出典 {url}', 'outcome_updates': [{'id': 'source', 'status': status}]},
                          checkpoint, [capture], None, lambda _: True)
    assert checkpoint.outcomes['source']['status'] == 'pending'


@pytest.mark.parametrize('scopes, matches', [
    ([['conversation_history']], True), ([['conversation_history', 'web']], False),
    ([['web']], False), ([['web'], ['conversation_history']], False)])
def test_saved_link_can_verify_a_history_only_fact_without_claiming_a_live_read(scopes, matches):
    from nullion.request_outcomes import apply_research_answer

    url = 'https://archive.test/ref'
    scopes = [ToolResult(f'scope{i}', 'request_tool_scope', 'completed', {'capabilities': capabilities})
              for i, capabilities in enumerate(scopes)]
    read = ToolResult('saved', 'chat_history_search', 'completed', {
        'matches': [{'structured_refs': [{'type': 'url', 'url': url}]}],
    })
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'link', 'description': '保存されたリンク', 'kind': 'source_link'}]}, [])
    reply = apply_research_answer({'answer': '保存されたリンク',
        **update('link', refs=[captured(read, '/matches/0/structured_refs/0/url', url)])},
        checkpoint, [*scopes, read], None, lambda r: r is read)
    assert satisfied(checkpoint.outcomes) is matches
    assert checkpoint.outcomes['link']['kind'] == ('fact' if matches else 'source_link')
    assert (f'[Saved link]({url})' in reply) is matches


def test_text_link_inventory_respects_scoped_kind_and_its_character_budget():
    from nullion.request_outcomes import research_citation_catalog

    home, direct = 'https://records.test/', 'https://records.test/destination'
    capture = ToolResult('read', 'browser_extract_text', 'completed', {
        'result_kind': 'browser_rendered_text', 'page_url': home, 'text': '案内',
        'links': [{'url': direct}] + [{'url': f'{home}{i}/' + 'x' * 900} for i in range(25)],
        'link_coverage': {'scope_found': True},
    })
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'home', 'kind': 'source_link', 'description': '出典'}]}, [])
    assert list(research_citation_catalog(checkpoint, [capture], lambda _: True).values()) == [
        {'kind': 'source_link', 'url': home}]
    checkpoint.outcomes = apply_scope(checkpoint.outcomes, {'required_outcomes': [
        {'id': 'destination', 'kind': 'listed_link', 'description': '掲載先'}]}, [])
    options = research_citation_catalog(checkpoint, [capture], lambda _: True)
    listed = {key: row for key, row in options.items() if row['kind'] == 'listed_link'}
    assert len(json.dumps(listed, ensure_ascii=False, separators=(',', ':'))) <= 2800
    assert {'kind': 'listed_link', 'url': direct} in listed.values()


@pytest.mark.parametrize('mode', ['fresh', 'retained', 'missing_scope', 'signed'])
def test_text_link_proof_requires_fresh_rendered_coverage_and_a_public_url(mode):
    home = 'https://records.test/'
    destination = home + ('download?signature=fixture' if mode == 'signed' else 'detail')
    capture = ToolResult('read', 'browser_extract_text', 'completed', {
        'result_kind': 'browser_rendered_text', 'page_url': home, 'text': '案内',
        'links': [{'url': destination}], 'link_coverage': {'scope_found': mode != 'missing_scope'},
    }, response_requirements={'_retained_observation': True} if mode == 'retained' else None)
    outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'destination', 'kind': 'listed_link', 'description': '掲載先'}]}, [])
    updates = update('destination', refs=[evidence('read', '/links/0/url', destination)])
    if mode == 'fresh':
        assert satisfied(apply_scope(outcomes, updates, [capture]))
    else:
        with pytest.raises(ValueError, match='exact URL field'):
            apply_scope(outcomes, updates, [capture], allow_retained=True)


@pytest.mark.parametrize(('case', 'binds'), [
    ('single-listing', True), ('mixed-unknown-url', False), ('multiple-outcomes', False),
    ('ambiguously-listed', False), ('retained-only', False), ('submitted-invalid-reference', False),
])
def test_implicit_listed_link_binding_requires_a_unique_current_receipt(case, binds):
    from nullion.request_outcomes import apply_research_answer

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    source, link = 'https://bulletin.test/', 'https://bulletin.test/story'
    capture = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': source, 'read_kind': 'text', 'status': 'completed'}],
        'documents': [{'url': source, 'text': 'Titulares', 'links': [{'url': link}]}],
    }, response_requirements={'_retained_observation': True} if case == 'retained-only' else None)
    outcomes = [{'id': 'links', 'kind': 'listed_link', 'description': 'Enlaces de los titulares'}]
    if case == 'multiple-outcomes':
        outcomes.append({'id': 'other', 'kind': 'listed_link', 'description': 'Otros enlaces'})
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': outcomes}, [])
    results = [capture]
    if case == 'ambiguously-listed':
        results.append(ToolResult('another-read', 'browser_read_pages', 'completed', deepcopy(capture.output)))
    authored = f'Titular: [Abrir]({link}) (not opened)'
    if case == 'mixed-unknown-url':
        authored += ' [Desconocido](https://bulletin.test/guessed)'
    updates = (update('links', refs=[UNKNOWN_REF])['outcome_updates']
               if case == 'submitted-invalid-reference' else [])
    reply = apply_research_answer({'answer': authored, 'outcome_updates': updates},
                                  checkpoint, results, None, lambda _: True)
    assert satisfied(checkpoint.outcomes) is binds
    if case == 'retained-only':
        # No link of this request, so it goes with its mark. Only its words stay.
        assert reply == 'Titular: Abrir'
    else:
        assert reply.count('(not opened)') == 1
    if binds:
        ref, = checkpoint.outcomes['links']['evidence']
        assert (ref['invocation_id'], ref['json_pointer'], ref['value']) == ('read', '/documents/0/links/0/url', link)


@pytest.mark.parametrize("matches_capture", [True, False])
def test_mislabeled_opened_source_preserves_exact_destination_without_claiming_it_was_read(matches_capture):
    from nullion.request_outcomes import apply_research_answer, append_verified_source_links

    source = 'https://example.com/'
    destination = 'https://iana.org/help/example-domains'
    submitted = destination if matches_capture else destination + '/guess'
    capture = ToolResult('read', 'browser_extract_text', 'completed', {
        'result_kind': 'browser_rendered_text', 'page_url': source, 'text': 'Ejemplo',
        'links': [{'url': destination, 'text': 'Más información'}],
        'link_coverage': {'scope_found': True},
    })
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'source', 'kind': 'source_link', 'description': 'Fuente abierta'},
    ]}, [])
    for _ in range(2):
        citation_errors = []
        apply_research_answer({'answer': f'Ejemplo. [Más información]({submitted})',
            **update('source', refs=[captured(capture, '/links/0/url', submitted) if matches_capture else UNKNOWN_REF])},
            checkpoint, [capture], None, lambda _: True, citation_errors=citation_errors)
        assert citation_errors[0].get('retained_listed_destination', False) is matches_capture

    assert checkpoint.outcomes['source']['status'] == 'pending'
    partial = append_verified_source_links('Ejemplo', checkpoint, [capture])
    if matches_capture:
        assert partial == f'Ejemplo\n\n[{site_of(destination)}]({destination}) (not opened)'
    else:
        assert partial == 'Ejemplo'


def test_empty_region_exposes_only_a_capture_id_for_the_verified_scope():
    from nullion.request_outcomes import _evidence, verified_empty_rendered_regions

    def capture(identity, scope_found):
        return ToolResult(identity, 'browser_extract_text', 'completed', {
            'result_kind': 'browser_rendered_text', 'page_url': 'https://example.com/booking',
            'selector': '#slots', 'text': '', 'length': 0, 'link_coverage': {'scope_found': scope_found},
        })

    missing, empty = capture('missing', False), capture('empty', True)
    region, = verified_empty_rendered_regions([missing, empty])
    assert region['selector'] == '#slots'
    assert set(region['evidence']) == {'evidence_ref'}
    proof, = _evidence([region['evidence']], 'verified', [missing, empty], research_answer=True)
    assert proof['invocation_id'] == 'empty' and proof['value'] == ''


def test_verified_listed_links_in_normal_reply_are_qualified_without_changing_opened_sources():
    from nullion.request_outcomes import append_verified_source_links

    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    source = 'https://summary.test/'
    first, second, opened = (source + path for path in ('first', 'second', 'opened'))
    listing = ToolResult('list', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': source, 'read_kind': 'text', 'status': 'completed'}],
        'documents': [{'url': source, 'text': 'Latest titles',
                       'links': [{'url': url} for url in (first, second, opened)]}],
    })
    observed = ToolResult('opened', 'web_fetch', 'completed', {'url': opened, 'text': 'Verified body'})
    results = [listing, observed]
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'list', 'kind': 'listed_link', 'description': 'Enlaces del listado'},
        {'id': 'citation', 'kind': 'source_link', 'description': 'Fuente abierta'},
    ], 'outcome_updates': [
        {'id': 'list', 'status': 'verified', 'evidence': [
            evidence('list', f'/documents/0/links/{i}/url', url) for i, url in enumerate((first, second, opened))]},
        {'id': 'citation', 'status': 'verified', 'evidence': [evidence('opened', '/url', opened)]},
    ]}, results)
    authored = f'Uno {first}. Dos [Abrir]({second}). Tres [Opened source]({opened}).'
    reply = append_verified_source_links(authored, checkpoint, results)
    assert reply == (f'Uno [{site_of(first)}]({first}) (not opened). '
                     f'Dos [{site_of(second)}]({second}) (not opened). '
                     f'Tres [Opened source]({opened}).')
    assert reply == append_verified_source_links(reply, checkpoint, results)


@pytest.mark.parametrize(('method', 'case', 'allowed'), [
    ('batch', 'fresh', True), ('batch', 'retained', False),
    ('batch', 'foreign-containing-url', False), ('batch', 'text-only-page', False),
    ('batch', 'failed-page', False),
    ('extract', 'fresh', True), ('extract', 'retained', False),
    ('extract', 'foreign-containing-url', False), ('extract', 'missing-rendered-scope', False),
    ('other-adapter', 'fresh', False),
])
def test_item_listing_url_requires_a_fresh_native_rendered_container(method, case, allowed):
    from nullion.request_outcomes import append_verified_source_links

    source, link = 'https://records.test/liste', 'https://records.test/article'
    item = {'url': link, 'title': 'Titre vérifiable'}
    requirements = {'_retained_observation': True} if case == 'retained' else None
    if method == 'batch':
        item['source_page_url'] = 'https://records.test/ailleurs' if case == 'foreign-containing-url' else source
        output = {'result_kind': 'browser_page_collection', 'items': [item], 'pages': [
            {'page_url': source, 'read_kind': 'text' if case == 'text-only-page' else 'items',
             'status': 'failed' if case == 'failed-page' else 'completed'}]}
        tool = 'browser_read_pages'
    else:
        if case == 'foreign-containing-url':
            item['source_page_url'] = 'https://records.test/ailleurs'
        output = {'result_kind': 'browser_item_collection', 'page': {'url': source}, 'items': [item],
                  'coverage': {'scope_found': case != 'missing-rendered-scope'}}
        tool = 'browser_extract_items' if method == 'extract' else 'catalogue_search'
    capture = ToolResult('read', tool, 'completed', output, response_requirements=requirements)
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'story', 'kind': 'listed_link', 'description': 'Lien direct'}]}, [])
    updates = update('story', refs=[evidence('read', '/items/0/url', link)])
    if not allowed:
        with pytest.raises(ValueError):
            apply_scope(checkpoint.outcomes, updates, [capture], allow_retained=True)
        return
    checkpoint.outcomes = apply_scope(checkpoint.outcomes, updates, [capture])
    assert append_verified_source_links(f'Titre: {link}', checkpoint, [capture]) == (
        f'Titre: [{site_of(link)}]({link}) (not opened)')
    opened = apply_scope({}, {'required_outcomes': [
        {'id': 'story', 'kind': 'source_link', 'description': 'Source ouverte'}]}, [])
    with pytest.raises(ValueError):
        apply_scope(opened, updates, [capture])


@pytest.mark.parametrize('mode', ['native', 'wrong_value', 'invented_token', 'failed_wrapper', 'missing_native', 'arbitrary_value'])
def test_exact_code_mode_projection_reuses_only_registered_native_evidence(mode):
    from nullion.retained_work_context import terminal_stdout_reference

    quote = '確認数は 47'
    shell = ToolResult('native', 'terminal_exec', 'completed', {'stdout': quote, 'exit_code': 0})
    ref = terminal_stdout_reference(shell)
    assert ref is not None
    if mode == 'invented_token':
        ref['evidence_ref'] = 'E0000000000000000'
    vm = ToolResult('vm', 'code_mode', 'failed' if mode == 'failed_wrapper' else 'completed',
        {'native_evidence_refs': [ref], 'value': quote})
    proof = evidence('vm', '/value' if mode == 'arbitrary_value' else '/native_evidence_refs/0/local_command_output',
        '確認数は 48' if mode == 'wrong_value' else quote)
    receipts = [vm] if mode == 'missing_native' else [shell, vm]
    expected = apply_scope({}, {'required_outcomes': [{'id': 'fact', 'description': '確認数'}]}, [])
    if mode != 'native':
        with pytest.raises((ValueError, KeyError, IndexError)):
            apply_scope(expected, update('fact', refs=[proof]), receipts)
        return
    checked, = apply_scope(expected, update('fact', refs=[proof]), receipts)['fact']['evidence']
    assert checked['invocation_id'] == 'native'
    assert checked['json_pointer'] == '/stdout' and checked['value'] == quote


def test_adaptive_browser_alias_cannot_supply_a_new_outcome_receipt():
    url = 'https://results.test/'
    quote = 'Disponibilidad confirmada'
    capture = ToolResult('source', 'browser_run_task', 'completed', {
        'result_kind':'browser_page_collection', 'documents':[{'url':url, 'text':quote}]})
    reused = ToolResult('cached', 'browser_run_task', 'completed', capture.output,
        response_requirements={'_native_reused_observation':{
            'same_request':True, 'external_read_executed':False, 'source_invocation_id':'source'}})
    declared = apply_scope({}, {'required_outcomes':[{'id':'fact','description':'Disponibilidad'}]}, [])
    pointer = '/documents/0/text'
    with pytest.raises(ValueError, match='original same-request receipt'):
        apply_scope(declared, update('fact', refs=[evidence('cached', pointer, quote)]), [capture, reused])
    assert satisfied(apply_scope(declared, update('fact', refs=[evidence('source', pointer, quote)]),
                                 [capture, reused]))


@pytest.mark.parametrize('name, payload, metadata_pointer, finding_pointer, finding', [
    ('terminal_exec', {'exit_code': 0, 'stdout': '確認した件数 47'}, '/exit_code', '/stdout', '確認した件数 47'),
    ('web_search', {'query': '確認', 'results': [{'snippet': '確認した件数 47'}]},
     '/query', '/results/0/snippet', '確認した件数 47'),
    ('file_write', {'path': '/reports/example.json', 'bytes_written': 47}, '/bytes_written', None, None),
    ('file_patch', {'path': '/reports/example.json'}, '/path', None, None),
    ('file_read', {'path': '/reports/example.json', 'content': '確認した件数 47'},
     '/path', '/content', '確認した件数 47'),
])
def test_sourced_report_outcomes_use_observed_fields(name, payload, metadata_pointer, finding_pointer, finding):
    from nullion.cron_delivery import _bind_recovered_cron_facts

    row = ToolResult('native', name, 'completed', payload)
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'fact', 'description': '確認した件数'}]}, [])
    pointer_value = payload[metadata_pointer[1:]]
    invalid = update('fact', refs=[evidence('native', metadata_pointer, pointer_value)])
    result = ToolResult('scope', 'request_tool_scope', 'completed', {})
    registry = SimpleNamespace(list_specs=lambda: [])
    checkpoint.observe([row, result], {'scope': {'arguments': invalid}}, registry,
                       scheduled_producer=True, sourced_report=True)
    assert checkpoint.outcomes['fact']['status'] == 'pending'
    assert result.output['outcome_validation_errors'][0]['id'] == 'fact'
    assert not _bind_recovered_cron_facts(checkpoint, [row], registry, {'fact': '確認した件数'},
                                         invalid['outcome_updates'], sourced_report=True)
    assert satisfied(apply_scope(checkpoint.outcomes, invalid, [row]))
    if finding_pointer is not None:
        valid = update('fact', refs=[evidence('native', finding_pointer, finding)])
        assert satisfied(apply_scope(checkpoint.outcomes, valid, [row], sourced_report=True))


def test_verified_json_file_evidence_binds_exact_document_fields():
    from dataclasses import replace

    from nullion.request_outcomes import current_run_verified_evidence

    pointer = '/content/記録/a~1b~0c/0'
    payload = {'content': '{"記録":{"a/b~c":[47]}}', 'source_document_format': 'json'}
    row = ToolResult('native', 'file_read', 'completed', payload)
    declared = apply_scope({}, {'required_outcomes': [{'id': 'fact', 'description': '確認した件数'}]}, [])
    bind = update('fact', refs=[evidence('native', pointer, 47)])
    outcomes = apply_scope(declared, bind, [row], sourced_report=True)
    assert satisfied(outcomes)
    verified, = current_run_verified_evidence(outcomes, [row])
    assert verified[2]['json_pointer'] == pointer and verified[3] == 47

    for changed in (
        {**payload, 'content': '{"記録":{"a/b~c":[48]}}'},
        {**payload, 'content': '{"記録":{"a/b~c":[47.0000000000000001]}}'},
        {**payload, 'content': '{"記録":{"a/b~c":[47]},"詳細":NaN}'},
        {**payload, 'content': '{"記録":{}, "記録":{"a/b~c":[47]}}'},
        {**payload, 'content': '{"記録":{"a/b~c":[47]}'},
        {**payload, 'truncated': True},
        {'content': payload['content']},
    ):
        other = replace(row, output=changed)
        with pytest.raises((ValueError, TypeError)):
            apply_scope(declared, bind, [other], sourced_report=True)
        assert not list(current_run_verified_evidence(outcomes, [other]))


def test_deep_json_file_evidence_fails_as_an_evidence_error():
    import json

    content = '{"記録":' + '[' * 550 + '47' + ']' * 550 + '}'
    row = ToolResult('native', 'file_read', 'completed', {
        'content': content, 'source_document_format': 'json',
    })
    declared = apply_scope({}, {'required_outcomes': [{'id': 'fact', 'description': '確認した件数'}]}, [])
    bind = update('fact', refs=[evidence('native', '/content/記録', json.loads(content)['記録'])])
    with pytest.raises(ValueError, match='nested too deeply'):
        apply_scope(declared, bind, [row], sourced_report=True)


def test_scheduled_source_checks_are_bound_by_the_runtime_and_reject_stale_reports():
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec('web_search', 'Test source', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, capability_tags=('web',)),
        lambda inv: ToolResult(inv.invocation_id, inv.tool_name,
            'completed' if inv.invocation_id == 'fresh' else 'failed',
            {'result_kind': 'public_search_results',
             'query': 'sensitive test query', 'results': [
                 {'url': 'https://example.test/observed', 'title': '確認', 'snippet': '47'},
                 {'url': 'http://192.168.1.1/private', 'title': 'private LAN'}]}
            if inv.invocation_id == 'fresh' else {'status_code': 403}))
    registry.register(ToolSpec('terminal_exec', 'Local command', ToolRiskLevel.LOW,
        ToolSideEffectClass.DANGEROUS_EXEC, False, 5),
        lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'exit_code': 0, 'stdout': 'ok'}))
    declared = {'required_outcomes': [{'id': 'audit', 'kind': 'source_checks', 'description': '参照先と確認時刻'}]}
    with pytest.raises(ValueError, match='sourced scheduled report'):
        apply_scope({}, declared, [])
    outcomes = apply_scope({}, declared, [], sourced_report=True)
    context = {'scheduled_task_run': True, 'artifact_focus_min_source_results': 2}
    local = registry.invoke(ToolInvocation('local', 'terminal_exec', 'member', {}, flow_context=context))
    refresh(outcomes, [local], registry=registry, sourced_report=True)
    assert outcomes['audit']['status'] == 'pending'
    fresh, denied = [registry.invoke(ToolInvocation(ident, 'web_search', 'member', {}, flow_context=context))
                     for ident in ('fresh', 'failed')]
    refresh(outcomes, [fresh, denied], registry=registry, sourced_report=True)
    summary, = outcomes['audit']['evidence']
    check, = summary['value']['checks_by_tool']
    assert check['counts'] == {'completed': 1, 'failed': 1}
    assert check['limitations'] == ['access_denied']
    assert check['result_hosts'] == ['example.test']
    assert check['checked_at'].endswith('+00:00')
    assert 'sensitive test query' not in str(summary)
    assert outcomes['audit']['status'] == 'verified'
    with pytest.raises(ValueError, match='completed by the runtime'):
        apply_scope(outcomes, update('audit', refs=[evidence('fresh', '/query', 'sensitive test query')]),
                    [fresh], sourced_report=True)
    for receipt in (fresh, denied):
        receipt.response_requirements['_retained_observation'] = True
    refresh(outcomes, [fresh, denied], registry=registry, sourced_report=True)
    assert outcomes['audit']['status'] == 'pending'


def test_pending_source_audit_does_not_drop_other_inherited_outcomes():
    from nullion.request_outcomes import unfinished_event_outcomes

    event = {'response_fulfilled': False, 'tool_results': [{'tool_name': 'request_tool_scope', 'output': {
        'request_outcomes': {'version': 1, 'outcomes': [
            {'id': 'audit', 'description': '参照先', 'required': True, 'kind': 'source_checks', 'status': 'pending'},
            {'id': 'file', 'description': '添付', 'required': True, 'kind': 'artifact', 'status': 'pending'},
        ]}}}]}
    assert [row['id'] for row in unfinished_event_outcomes(event)] == ['file']


def test_scope_validation_returns_the_same_page_evidence_for_correction():
    from nullion.request_outcomes import register_field_reference

    url = 'https://example.test/status'
    text = '受付は終了しました。'
    source = ToolResult('page', 'browser_read_pages', 'completed',
        {'result_kind': 'browser_page_collection', 'pages': [
            {'status': 'completed', 'read_kind': 'text', 'page_url': url}],
         'documents': [{'url': url, 'text': text}]})
    native = register_field_reference(source, '/documents/0/text', text)
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'state', 'description': '受付状況'}]}, [])
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {})
    checkpoint.observe([source, scope], {'scope': {'arguments': update('state',
        refs=[evidence('page', '/pages/0/page_url', url)])}}, SimpleNamespace(list_specs=lambda: []))
    error, = scope.output['outcome_validation_errors']
    assert 'same_page_evidence' not in error
    assert checkpoint.outcomes['state']['status'] == 'pending'


@pytest.mark.parametrize("source,context_flags,expected", [
    ("parent_turn", {}, True),
    (None, {}, False),
    ("parent_turn", {"goal_replaced": True}, False),
    ("parent_turn", {"context_only": True}, True),
    (None, {"context_only": True}, False),
    ("parent_turn", {"context_only": True, "context_kind": "scheduled_approval_receipt"}, False),
])
def test_exact_history_lookup_requires_parent_artifact_selection(source, context_flags, expected):
    from types import SimpleNamespace
    from nullion.agent_turn.tool_step import _planned_linked_history_read
    from nullion.tools import ToolResult

    parent = "saved-turn-42"
    receipt = ToolResult("declared-scope", "request_tool_scope", "completed", {
        "selected_tool_names": ["chat_history_search"], "artifact_extensions": [".pdf"],
        "read_only_source_delivery": True, "linked_artifact_source": source,
    })
    workflow = SimpleNamespace(outcomes={"document": {"required": True, "status": "pending", "kind": "artifact"}})
    state = {"user_message": "前と同じ資料を添付してください", "tool_results": [receipt],
        "tool_flow_context": {"selected_request_context": {"parent_turn_id": parent,
            "goal_replaced": context_flags.get("goal_replaced"),
            "turns": [{"turn_id": parent, "context_only": context_flags.get("context_only"),
                       "context_kind": context_flags.get("context_kind")}]}}}
    call = _planned_linked_history_read(state, [receipt], workflow)
    assert (call is not None) is expected
    if call is not None:
        assert call["name"] == "chat_history_search"
        assert call["input"] == {"read_turn_id": parent, "search_scope": "recent_conversation",
                                 "artifact_extensions": [".pdf"]}

@pytest.mark.parametrize("tool,status,kind,pointer,expected", [
    ("code_mode", "failed", "fact", "/execution_error/import_name", True),
    ("code_mode", "failed", "fact", "/execution_error/message", True),
    ("code_mode", "failed", "fact", "/execution_error/recovery", False),
    ("code_mode", "failed", "artifact", "/execution_error/import_name", False),
    ("code_mode", "denied", "fact", "/execution_error/import_name", False),
    ("terminal_exec", "failed", "fact", "/execution_error/import_name", False),
])
def test_failed_code_mode_receipt_can_verify_only_the_native_import_diagnostic(tool, status, kind, pointer, expected):
    error = {"kind": "module_unavailable", "import_name": "example_module",
             "message": "ModuleNotFoundError: example_module", "recovery": "Other operations were not run"}
    receipt = ToolResult("native-diagnostic", tool, status, {"reason": "code_mode_python_error", "execution_error": error})
    outcomes = apply_scope({}, {"required_outcomes": [{"id": "obligation", "kind": kind, "description": "実行の診断"}]}, [])
    submission = update("obligation", refs=[evidence(receipt.invocation_id, pointer, error[pointer.rsplit("/", 1)[1]])])
    if expected:
        updated = apply_scope(outcomes, submission, [receipt])
        refresh(updated, [receipt])
        assert updated["obligation"]["status"] == "verified"
    else:
        with pytest.raises(ValueError, match="failed or blocked"):
            apply_scope(outcomes, submission, [receipt])

@pytest.mark.parametrize("status,receipt_id,changed,expected", [
    ("verified", "history", False, True),
    ("pending", "history", False, False),
    ("verified", "other", False, False),
    ("verified", "history", True, False),
])
def test_interruption_keeps_only_current_bound_history_artifacts(tmp_path, status, receipt_id, changed, expected):
    import hashlib
    from nullion.agent_turn.selection import _verify_interrupted_delivery_paths

    pdf = tmp_path / "会議.pdf"
    pdf.write_bytes(b"%PDF-1.4 original test bytes")
    binding = {"path": str(pdf), "invocation_id": "history", "sha256": hashlib.sha256(pdf.read_bytes()).hexdigest()}
    if changed:
        pdf.write_bytes(b"%PDF-1.4 replaced test bytes")
    row = {"status": status, "_selected_artifact": binding,
           "evidence": [{"invocation_id": receipt_id, "value": str(pdf)}]}
    history = ToolResult("history", "chat_history_search", "completed", {})
    state = {"tool_results": [history], "workflow_checkpoint": SimpleNamespace(outcomes={"attachment": row})}
    paths, digests = _verify_interrupted_delivery_paths(state, [str(pdf)], require_seal=True)
    assert paths == ([str(pdf)] if expected else [])
    assert digests == ({str(pdf): binding["sha256"]} if expected else {})

@pytest.mark.parametrize("kind,pointer,native,sourced,expected", [
    ("fact", "/stdout", True, False, True),
    ("fact", "/stdout", False, False, False),
    ("fact", "/stderr", True, False, False),
    ("action", "/stdout", True, False, False),
    ("computation", "/stdout", True, False, False),
    ("fact", "/stdout", True, True, False),
])
def test_partial_terminal_stdout_cites_observation_without_certifying_execution(kind, pointer, native, sourced, expected):
    from nullion.tool_partial_capture import partial_capture_requirements

    output = {"output_complete": False, "command_executed": True, "execution_outcome": "timeout",
              "timeout_seconds": 1, "stdout": "観測値 37\n", "stderr": "diagnostic"}
    receipt = ToolResult("timed-out", "terminal_exec", "failed", output,
        response_requirements=partial_capture_requirements("timed-out", output) if native else None)
    declared = apply_scope({}, {"required_outcomes": [{"id": "fact", "kind": kind, "description": "取得された観察"}]}, [])
    value = "観測値 37" if pointer == "/stdout" else output["stderr"]
    submission = update("fact", refs=[evidence(receipt.invocation_id, pointer, value)])
    if expected:
        updated = apply_scope(declared, submission, [receipt])
        refresh(updated, [receipt])
        assert updated["fact"]["status"] == "verified" and receipt.status == "failed"
    else:
        with pytest.raises(ValueError, match="failed or blocked"):
            apply_scope(declared, submission, [receipt], sourced_report=sourced)


def test_action_continuation_preserves_verified_receipt_under_context_limit():
    import json
    from nullion.agent_turn.context import _continuation_model_evidence_message
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END
    from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    registry.register(ToolSpec('record_update', 'Update authorized state', ToolRiskLevel.LOW,
        ToolSideEffectClass.ACCOUNT_WRITE, False, 2), lambda _: None)
    receipt = {'type': 'action_receipt', 'action': 'started', 'object_type': 'report',
               'object_id': 'run-47', 'summary': 'La comprobación empezó.', 'details': ['Ejecución pendiente.']}
    completed = ToolResult('accepted', 'record_update', 'completed', {
        'action_receipt': receipt, 'message': receipt['summary'], 'provider_details': 'context ' * 6000,
    })
    failed = ToolResult('rejected', 'record_update', 'failed', {'reason': 'provider_error'}, error='Rejected.')
    message = _continuation_model_evidence_message([completed, failed], registry=registry)['content'][0]['text']
    bounded = message.split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1].split(
        UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, 1)[0]
    started, rejected = json.loads(bounded)['records']
    assert started['result']['output']['action_receipt'] == receipt
    assert started['result']['retained_evidence']['invocation_id'] == 'accepted'
    assert rejected['status'] == 'failed' and 'action_receipt' not in rejected['result']['output']
    assert completed.output['message'] == receipt['summary']


def test_passage_projection_never_uses_failed_or_sensitive_native_reads():
    from nullion.llama_research import model_read_evidence

    private = 'sk-' + 'x' * 64
    output = {'path': '/workspace/owned.txt', 'content': private + ' filler' * 2000}
    for status in ('completed', 'failed', 'approval_required'):
        result = ToolResult('read', 'file_read', status, output)
        assert model_read_evidence(result, output, max_chars=1000) is None


@pytest.mark.parametrize('body', [
    'Te recomiendo:\n\n- **La orilla** · [Ficha]({film})',
    '**Recomendación: La orilla — selección destacada.**\n\n'
    '- **Fuentes:** [Ficha]({film})\n\n**Resumen:** Una opción.',
])
def test_research_source_group_supplements_the_existing_subject_and_keeps_exact_url(body):
    from nullion.request_outcomes import apply_research_answer

    film = 'https://source.test/pelicula_2026'
    review = 'https://notes.test/articulo'
    invalid = 'https://unopened.test/otra_pelicula'
    documents = [
        {'url': film, 'text': 'La orilla', 'other': invalid},
        {'url': review, 'text': 'La orilla\nSelección de la semana'},
    ]
    receipt = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': documents,
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in (film, review)],
    })
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal', outcomes=apply_scope({}, {'required_outcomes': [
        {'id': 'film', 'kind': 'source_link', 'description': 'Enlace de la película'}]}, []))
    link = captured(receipt, '/documents/0/url', film)
    text_ref = passage(receipt, '/documents/1/text', 'Selección de la semana')
    reply = apply_research_answer({
        'answer': body.format(film=film),
        'source_groups': [{'subject': 'La orilla', 'fields': [
            {'label': 'Ficha duplicada', 'evidence': link},
            {'label': 'Crítica', 'evidence': text_ref},
            {'label': 'Ficha sin verificar', 'evidence': UNKNOWN_REF},
        ]}],
        **update('film', refs=[link]),
    }, checkpoint, [receipt], None, lambda row: row.status == 'completed')
    assert reply.count('La orilla') == 1, reply
    assert reply.count(film) == 1 and 'pelicula\\_2026' not in reply, reply
    assert '**Crítica:** Selección de la semana' in reply and 'Ficha sin verificar' not in reply, reply


@pytest.mark.parametrize('request_text,quote', [
    ('展示を５件紹介してください。', '５件'), ('展示を15件紹介してください。', '5件'),
    ('Show me five exhibits.', 'five'), ('Donne-moi cinq expositions.', 'cinq'),
    ('Show me ٥ exhibits.', '٥'), ('展示', None),
])
def test_compiled_shortlist_count_is_not_reclassified_from_text(request_text, quote):
    plan = {'minimum': 5, 'fields': [{'id': 'time', 'label': '開催時刻'}]}
    plan['allow_alternative_items'] = True
    if quote is not None:
        plan['minimum_request_excerpt'] = quote
    outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'shows', 'kind': 'fact', 'description': '明日の展示', 'itemized': plan},
    ]}, [], user_message=request_text)
    assert outcomes['shows']['itemized']['minimum'] == 5
    assert 'minimum_request_excerpt' not in outcomes['shows']['itemized']


@pytest.mark.parametrize(('request_text', 'count_excerpt', 'alternatives', 'expected'), [
    ('Mejores impresoras para manualidades', None, True, 3),
    ('お勧めの展示を教えてください。', None, True, 3),
    ('展覧会を 1 件紹介してください。', '1', True, 1),
    ('Recommande-moi une seule imprimante.', 'une', True, 1),
    ('Elige la mejor impresora.', None, False, 1),
])
def test_one_item_is_not_the_default_for_an_open_shortlist(request_text, count_excerpt, alternatives, expected):
    plan = {'allow_alternative_items': alternatives,
            'fields': [{'id': 'detail', 'label': '詳細'}]}
    if count_excerpt is not None:
        plan['minimum'] = 1
        plan['minimum_request_excerpt'] = count_excerpt
    outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'picks', 'description': 'おすすめ', 'itemized': plan},
    ]}, [], user_message=request_text)
    assert outcomes['picks']['itemized'].get('minimum', 1) == expected


def test_open_shortlist_default_keeps_companion_links_optional_and_existing_scope_stable():
    fact = {'id': 'pick', 'description': '展示を推薦する', 'itemized': {
        'allow_alternative_items': True, 'fields': [{'id': 'date', 'label': '開催日'}],
    }}
    link = {'id': 'tickets', 'description': '入場券', 'required': False, 'itemized': {
        'minimum': 2, 'fields': [{'id': 'ticket', 'label': '入場券', 'kind': 'source_link', 'required': False}],
    }}
    arguments = {'required_outcomes': [fact, link]}
    outcomes = apply_scope({}, arguments, [])
    assert outcomes['pick']['itemized']['minimum'] == 3
    assert not outcomes['tickets']['required']
    assert apply_scope(outcomes, arguments, []) == outcomes

    legacy = {'pick': {**outcomes['pick'], 'itemized': {**outcomes['pick']['itemized'], 'minimum': 2}}}
    assert apply_scope(legacy, {'required_outcomes': [fact]}, []) == legacy
    legacy['pick']['itemized'].pop('minimum')
    assert apply_scope(legacy, {'required_outcomes': [fact]}, []) == legacy


@pytest.mark.parametrize('request_text,label,expected', [
    ('Give the street address and a link.', 'Street address', True),
    ('Donnez-moi les horaires et la salle.', 'Horaires', True),
    ('住所', '住所', True),
    ('Show places nearby.', 'Street address', False),
    ('Show the marketplace.', 'Place', False),
])
def test_requested_details_without_separate_excerpt_keep_their_role(request_text, label, expected):
    from nullion.request_outcomes import _normalize_itemized_fields

    field = {'id': 'detail', 'label': label, 'required': expected}
    for flags, required in (({}, expected), ({'required': False}, False), ({'ranking_preference': True}, expected)):
        detail, = _normalize_itemized_fields([{**field, **flags}], request_text, open_shortlist=True)
        assert detail['required'] is required
        assert not detail.get('qualifies_item')


@pytest.mark.parametrize('context', [[], ['お店の住所を教えて']])
def test_translated_requested_detail_stays_required_without_becoming_an_item_filter(context):
    scope = {'required_outcomes': [{'id': 'shops', 'description': 'お店',
             'itemized': {'allow_alternative_items': True, 'fields': [
                 {'id': 'address', 'label': 'Adresse complète', 'required': True, 'request_excerpt': '住所'},
                 {'id': 'extra', 'label': 'Téléphone', 'role': 'optional_if_available'}]}}]}
    if context:
        scope['required_outcomes'][0]['itemized']['research_context_excerpts'] = context
    plan = apply_scope({}, scope, [], user_message='お店の住所を教えて')['shops']['itemized']
    address, extra = plan['fields']
    assert address['required'] and not address.get('qualifies_item') and not extra['required']


def test_open_shortlist_only_requires_requested_facts_and_eligibility():
    fields = [
        {'id': 'time', 'label': '開催時刻', 'qualifies_item': True, 'request_excerpt': '明日'},
        {'id': 'price', 'label': '料金', 'request_excerpt': '料金も教えて'},
        {'id': 'dress', 'label': '服装', 'role': 'optional_if_available', 'request_excerpt': '服装も教えて'},
        {'id': 'reason', 'label': 'おすすめの理由', 'presentation': 'synthesis', 'required': False},
        {'id': 'admission', 'label': '予約', 'role': 'optional_if_available'},
        {'id': 'popular', 'label': '注目度', 'presentation': 'synthesis', 'required': True,
         'qualifies_item': True, 'request_excerpt': '話題の'},
        {'id': 'cost', 'label': '無料', 'required': False, 'qualifies_item': True, 'request_excerpt': '無料の'},
        {'id': 'new', 'label': '新しい展示', 'ranking_preference': True, 'required': False,
         'qualifies_item': True, 'request_excerpt': '新しいものを優先'},
        {'id': 'trailer', 'label': '動画', 'kind': 'source_link', 'required': False,
         'qualifies_item': True, 'request_excerpt': '話題の', 'link_authority': 'publisher'},
    ]
    outcome = {'id': 'shows', 'kind': 'fact', 'description': '明日の展示',
               'itemized': {'allow_alternative_items': True, 'fields': fields}}
    outcomes = apply_scope({}, {'required_outcomes': [outcome]}, [],
                           user_message='明日の話題の展示を勧めて、料金も教えて。新しいものを優先。')
    assert {field['id']: field['required'] for field in outcomes['shows']['itemized']['fields']} == {
        'time': True, 'price': True, 'dress': False, 'reason': False, 'admission': False,
        'popular': True, 'cost': False, 'trailer': False, 'new': False,
    }

    admitted = outcomes['shows']['itemized']['fields']
    assert {field['id'] for field in admitted if field.get('qualifies_item')} == {'time', 'popular'}
    assert apply_scope(outcomes, {'required_outcomes': [outcome]}, [],
                       user_message='明日の話題の展示を勧めて、料金も教えて。新しいものを優先。') == outcomes
    canonical = {'required_outcomes': [{'id': 'shows', 'description': outcome['description'],
                                        'itemized': outcomes['shows']['itemized']}]}
    assert apply_scope(outcomes, canonical, [],
                       user_message='明日の話題の展示を勧めて、料金も教えて。新しいものを優先。') == outcomes


@pytest.mark.parametrize('coverage_excerpt, required_coverage', [
    ('公式ページを確認してください。', False),
    ('確認した出典の範囲も報告してください。', True),
])
def test_shortlist_research_context_does_not_impose_item_filters_or_a_report(coverage_excerpt, required_coverage):
    subject = '展示を教えてください。'
    source_check = '公式ページを確認してください。'
    request = subject + source_check + '無料のみ。確認した出典の範囲も報告してください。'
    fields = [
        {'id': 'category', 'label': '展示として確認', 'role': 'optional_if_available', 'request_excerpt': '展示'},
        {'id': 'page', 'label': '公式ページで確認', 'role': 'optional_if_available', 'request_excerpt': '公式ページ'},
        {'id': 'admission', 'label': '入場料', 'qualifies_item': True, 'request_excerpt': '無料のみ'},
    ]
    scope = {'required_outcomes': [
        {'id': 'shows', 'description': '展示の候補', 'itemized': {
            'allow_alternative_items': True, 'research_context_excerpts': [subject, source_check], 'fields': fields}},
        {'id': 'coverage', 'description': '調査範囲', 'kind': 'read_coverage', 'required': required_coverage, 'request_excerpt': coverage_excerpt},
    ]}
    outcomes = apply_scope({}, scope, [], user_message=request)
    plan = outcomes['shows']['itemized']
    assert 'research_context_excerpts' not in plan
    assert [field['id'] for field in plan['fields'] if field.get('qualifies_item')] == ['admission']
    assert outcomes['coverage']['required'] is required_coverage
    assert apply_scope(outcomes, scope, [], user_message=request) == outcomes


@pytest.mark.parametrize(('alternatives', 'eligibility', 'date_window', 'supported', 'eligible'), [
    (True, False, False, True, True),
    (True, True, False, True, False),
    (True, False, True, True, True),
    (True, False, False, False, False),
    (False, False, False, True, False),
])
def test_itemized_eligibility_is_independent_of_unanswered_details(
        alternatives, eligibility, date_window, supported, eligible):
    from nullion.request_outcomes import _itemized_field_status
    from nullion.research_presentation import ResearchItemField

    details = {'id': 'details', 'required': True, 'qualifies_item': eligibility}
    if date_window:
        details['date_window'] = {'start': '2026-12-11', 'end': '2026-12-11'}
    plan = {'allow_alternative_items': alternatives, 'fields': [
        {'id': 'observed', 'required': False}, details,
    ]}
    fields = (ResearchItemField('見どころ', 'fact', '南館' if supported else None),
              ResearchItemField('詳細', 'fact', None))
    status = _itemized_field_status(plan, fields)
    assert status.eligible is eligible
    assert tuple(field['id'] for field in status.unanswered_fields) == ('details',)
    assert status.missing_eligibility == (('詳細',) if eligibility else ())


@pytest.mark.parametrize(('authority', 'strict', 'complete'), [
    ('item_page', False, True),
    ('item_page', True, False),
    ('supporting_source', False, False),
])
def test_open_shortlist_uses_opened_item_page_as_support(authority, strict, complete):
    from nullion.request_outcomes import _itemized_field_status
    from nullion.research_presentation import ResearchItemField

    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'page', 'kind': 'source_link', 'link_authority': authority, 'required': False},
        {'id': 'hours', 'kind': 'fact', 'required': True, 'qualifies_item': strict},
    ]}
    fields = (ResearchItemField('店舗ページ', 'source_link', 'https://shop.test/corner'),
              ResearchItemField('営業時間', 'fact', None))
    assert _itemized_field_status(plan, fields).eligible is complete


def test_optional_reason_never_holds_back_a_supported_item_page():
    from nullion.request_outcomes import _itemized_field_status
    from nullion.research_presentation import ResearchItemField

    link = {'id': 'site', 'kind': 'source_link', 'link_authority': 'item_page', 'required': False}
    detail = {'id': 'reason', 'kind': 'fact', 'required': False, 'presentation': 'synthesis'}
    page = ResearchItemField('店舗', 'source_link', 'https://shop.test/one')
    plan = {'allow_alternative_items': True, 'fields': [link, detail]}
    partial = _itemized_field_status(plan, [page, ResearchItemField('特徴', 'fact', None)])
    assert partial.eligible and partial.complete and not partial.unanswered_fields
    mandatory = {**detail, 'required': True}
    missing = _itemized_field_status({**plan, 'fields': [link, mandatory]}, [page, ResearchItemField('特徴', 'fact', None)])
    assert missing.eligible and not missing.complete and missing.unanswered_fields == (mandatory,)
    assert _itemized_field_status(plan, [page, ResearchItemField('特徴', 'fact', '天然酵母')]).complete
    assert _itemized_field_status({**plan, 'fields': [link]}, [page]).complete
    requested = {**plan, 'fields': [{**link, 'required': True}, detail]}
    assert _itemized_field_status(requested, [page, ResearchItemField('特徴', 'fact', None)]).complete


def test_eligibility_requires_evidence_beyond_the_title_and_retains_date_windows():
    scope = {'required_outcomes': [{'id': 'shows', 'description': '無料の展示',
        'itemized': {'allow_alternative_items': True, 'fields': [
            {'id': 'free', 'label': '無料', 'presentation': 'item_identity',
             'qualifies_item': True, 'request_excerpt': '無料の'},
            {'id': 'date', 'label': '開催日', 'presentation': 'synthesis',
             'qualifies_item': True, 'request_excerpt': '明日',
             'date_window': {'start': '2026-12-11', 'end': '2026-12-11'}},
        ]}}]}
    outcome = apply_scope({}, scope, [], user_message='明日の無料の展示を勧めて。')['shows']
    free, date = outcome['itemized']['fields']
    assert free['qualifies_item'] and free['required'] and 'presentation' not in free
    assert date['qualifies_item'] and date['date_window']['start'] == '2026-12-11'
    assert 'presentation' not in date


def test_pending_fact_keeps_its_original_description_when_scope_adds_item_fields():
    original = {'id': 'nearby', 'description': '近くで昼食を食べられる店'}
    outcomes = apply_scope({}, {'required_outcomes': [original]}, [])
    reworded = {**original, 'description': '周辺の昼食の選択肢'}
    assert apply_scope(outcomes, {'required_outcomes': [reworded]}, []) == outcomes

    refinement = {**reworded, 'itemized': {
        'allow_alternative_items': True,
        'fields': [{'id': 'address', 'label': '住所'}],
    }}
    updated = apply_scope(outcomes, {'required_outcomes': [refinement]}, [])
    assert updated['nearby']['description'] == original['description']
    assert updated['nearby']['itemized']['fields'][0]['id'] == 'address'
    assert updated['nearby']['status'] == 'pending'
    with pytest.raises(ValueError, match='Existing outcome IDs'):
        apply_scope(outcomes, {'required_outcomes': [{**refinement, 'required': False}]}, [])


def test_explicit_shortlist_count_survives_canonical_scope_replay():
    request = '展示を5件勧めて。'
    goal = {'id': 'shows', 'description': '展示', 'itemized': {
        'allow_alternative_items': True, 'minimum': 5, 'minimum_request_excerpt': '5',
        'fields': [{'id': 'date', 'label': '開催日'}],
    }}
    outcomes = apply_scope({}, {'required_outcomes': [goal]}, [], user_message=request)
    canonical = {**goal, 'itemized': outcomes['shows']['itemized']}
    assert canonical['itemized']['minimum'] == 5
    assert apply_scope(outcomes, {'required_outcomes': [canonical]}, [], user_message=request) == outcomes
    changed = {**canonical, 'itemized': {**canonical['itemized'], 'minimum': 6}}
    with pytest.raises(ValueError, match='Existing outcome IDs'):
        apply_scope(outcomes, {'required_outcomes': [changed]}, [], user_message=request)


def test_non_decimal_count_uses_the_planner_value():
    plan = dict(allow_alternative_items=True, requested_count=dict(count=12, quote='十二'),
                fields=[dict(id='x', label='展示')])
    state = apply_scope({}, dict(required_outcomes=[dict(id='a', description='展示', itemized=plan)]),
                        [], user_message='明日の展示を十二件紹介してください。')
    assert state['a']['itemized']['minimum'] == 12


def test_research_link_inventory_uses_markdown_links_and_ignores_code():
    from nullion.request_outcomes import _answer_research_urls

    text = ('[東京 [案内]](https://example.test/(venue))\n\n'
            'https://example.test/plain.\n\n'
            '`https://example.test/inline-code`\n\n'
            '```\nhttps://example.test/fenced-code\n```')
    assert _answer_research_urls(text) == {'https://example.test/(venue)', 'https://example.test/plain'}


@pytest.mark.parametrize(('text', 'iso'), [
    ('Aug 14, 2026', '2026-08-14'),
    ('NOVEMBER 24, 2026 — 9/8c', '2026-11-24'),
    ('NOVEMBER 24, 2026 – 9:30/8:30C', '2026-11-24'),
    ('NOVEMBER 24, 2026 — moved to December 26', None),
    ('NOVEMBER 24, 2026 — 13/12c', None),
    ('2026-12-04', '2026-12-04'),
    ('Dec 4', None),
    ('December 2026', None),
    ('04/12/2026', None),
    ('2026年11月24日', '2026-11-24'),
    ('١٨ مايو ٢٠٢٦', '2026-05-18'),
    ('3 days ago', None),
    ('2026-02-30', None),
    ('Available Dec 4, 2026', None),
])
def test_research_source_day_requires_a_complete_unambiguous_date(text, iso):
    from nullion.research_dates import research_source_day

    day = research_source_day(text)
    assert (day.isoformat() if day else None) == iso


@pytest.mark.parametrize('clock', [
    {'start_time': '18:00'},
    {'start_time': '18:00', 'end_time': '23:59', 'timezone': 'Not/A_Zone'},
    {'start_time': '18:00', 'end_time': '01:00', 'timezone': 'Asia/Tokyo'},
    {'start_time': '18:00', 'end_time': '01:00', 'timezone': 'Asia/Tokyo', 'match': 'overlap'},
])
def test_invalid_clock_bound_scope_does_not_drop_the_constraint(clock):
    window = {'start': '2026-12-11', 'end': '2026-12-11', **clock}
    outcome = {'id': 'shows', 'description': '展示', 'itemized': {
        'fields': [{'id': 'start', 'label': '開始時刻', 'date_window': window}],
    }}
    with pytest.raises(ValueError, match='[Ww]indow'):
        apply_scope({}, {'required_outcomes': [outcome]}, [])


@pytest.mark.parametrize(('zone', 'planned', 'expected'), [
    ('America/New_York', '06:29', '18:29'),
    ('America/New_York', '21:00', '21:00'),
    ('America/Los_Angeles', None, '15:29'),
])
def test_request_relative_window_uses_runtime_clock(zone, planned, expected):
    window = {'start': '2026-12-11', 'end': '2026-12-11', 'end_time': '23:59',
              'timezone': zone, 'start_at_request_time': True}
    if planned:
        window['start_time'] = planned
    outcome = {'id': 'shows', 'description': '今晩の公演', 'itemized': {
        'fields': [{'id': 'start', 'label': '開演', 'date_window': window}]}}
    scope = {'required_outcomes': [outcome]}
    applied = apply_scope({}, scope, [], request_time_context={'accepted_at_utc': '2026-12-11T23:29:00+00:00'})
    stored = applied['shows']['itemized']['fields'][0]['date_window']
    assert stored['start_time'] == expected and 'start_at_request_time' not in stored
    with pytest.raises(ValueError, match='request clock'):
        apply_scope({}, scope, [])


@pytest.mark.parametrize('navigation', ['direct', 'followed', 'unrelated_origin', 'conflicting_landings'])
def test_follow_up_source_index_prefers_each_retained_items_exact_capture(navigation):
    from nullion.request_outcomes import research_item_source_bindings
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    listing = 'https://example.test/listing'
    first = 'https://example.test/first'
    second = 'https://example.test/second'
    review = 'https://example.test/review'
    redirected = 'https://press.example.test/renamed'
    verified = 'https://press.example.test/coverage'
    unread = 'https://example.test/unread'
    fields = (ResearchItemField('批評', 'fact', 'レビュー33件', source_url=verified),
              ResearchItemField('発表', 'fact', '日曜日', source_url=unread))
    items = [_VerifiedResearchItem(ResearchItem('同名の展示', listing, item_fields, '', listed_url=url),
                                   'shows', {}, prior_review(False), ('shows', listing, ('row', url)), candidate_destination=url)
             for url, item_fields in ((first, fields), (second, ()), (unread, ()))]
    receipt = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'requested_url': request, 'page_url': url, 'status': 'completed', 'read_kind': 'text'}
                  for request, url in ((first, redirected), (second, second), (review, review), (verified, verified))],
        'documents': [
            {'url': redirected, 'document_title': '改題した公式ページ'},
            {'url': second, 'document_title': '同名の展示'},
            {'url': review, 'document_title': '同名の展示 のレビュー'},
            {'url': verified, 'document_title': '今週の批評まとめ'},
        ],
    })

    if navigation != 'direct':
        link = {'source_url': review if navigation == 'unrelated_origin' else listing, 'destination_url': first}
        if navigation == 'conflicting_landings':
            receipt.output['pages'][2]['followed_link'] = link
        else:
            receipt.output['pages'][0]['followed_link'] = link
    expected = (redirected, verified) if navigation in {'direct', 'followed'} else (verified,)
    bindings, supporting = research_item_source_bindings(items, [receipt], lambda _: True)
    assert supporting == {1: expected, 2: (second,)}
    assert bindings == ({1: redirected, 2: second} if navigation in {'direct', 'followed'} else {2: second})


def test_explicit_false_itemized_flags_match_omission_without_changes_to_checkpoints():
    row = {
        'id': 'venues', 'description': '二つの会場を比較',
        'itemized': {'minimum': 2, 'fields': [
            {'id': 'hours', 'label': '時間'},
            {'id': 'source', 'label': '案内ページ', 'kind': 'source_link', 'required': True},
        ]},
    }
    with_disabled = {**row, 'itemized': {**row['itemized'],
        'allow_alternative_items': False, 'one_item_per_explicit_url': False,
        'fields': [{**row['itemized']['fields'][0], 'qualifies_item': False},
                   {**row['itemized']['fields'][1], 'link_required_for_inclusion': False}],
    }}
    request = '二つの会場の時間と案内ページを比較して。'
    expected = apply_scope({}, {'required_outcomes': [row]}, [], user_message=request)
    assert apply_scope({}, {'required_outcomes': [with_disabled]}, [], user_message=request) == expected
    assert apply_scope(expected, {'required_outcomes': [with_disabled]}, [], user_message=request) == expected
    assert expected['venues']['itemized']['fields'][1]['required'] is True

    invalid = {**with_disabled, 'itemized': {**with_disabled['itemized'], 'one_item_per_explicit_url': 'false'}}
    with pytest.raises(ValueError, match=r'\$\.required_outcomes\[0\]\.itemized\.one_item_per_explicit_url'):
        apply_scope({}, {'required_outcomes': [invalid]}, [])


def test_research_publication_groups_missing_eligibility_and_duplicate_links():
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    link = 'https://gallery.test/info'
    fields = (ResearchItemField('開催日', 'fact', '12月4日'),
              ResearchItemField('注目度', 'fact', None))
    lead = ResearchItem('海', 'https://gallery.test/sea', (*fields,
        ResearchItemField('展示ページ', 'source_link', link),
        ResearchItemField('案内ページ', 'source_link', link)), '',
        unconfirmed_eligibility=('注目度',))
    other = ResearchItem('街', 'https://gallery.test/town', fields, '',
                         unconfirmed_eligibility=('注目度', '入場料'))
    visible = render_research_items((lead, other))
    assert visible.count('注目度') == 1
    assert visible.count(link) == 1 and '展示ページ / 案内ページ' in visible
    assert visible.count('12月4日') == 2 and 'Possible matches' not in visible
    assert visible.count('街') == 1 and visible.index('入場料') > visible.index('街')


def test_comparison_keeps_each_item_and_omits_missing_field_inventory():
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    items = (
        ResearchItem('光', 'https://a.test/item', (ResearchItemField('開催日', 'fact', '12月4日'),), ''),
        ResearchItem('海', 'https://b.test/item', (ResearchItemField('開催日', 'fact', None),), ''),
    )
    rendered = render_research_items(items)
    assert '**開催日:** 12月4日' in rendered
    assert '海' in rendered and rendered.count('開催日') == 1
    assert 'Still to confirm' not in rendered


@pytest.mark.parametrize("open_shortlist", [False, True])
def test_shortlist_uses_source_link_without_unrelated_page_sections(open_shortlist):
    from nullion.request_outcomes import apply_research_answer

    url = 'https://museum.test/exhibition'
    receipt = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url}],
        'documents': [{'url': url, 'document_title': '北の展示', 'atomic_text_capture': True,
            'section_records': [
                {'title': '環境について', 'detail': '施設全体で省エネルギー活動を行っています。'},
                {'title': 'お問い合わせ', 'detail': 'お問い合わせは事務局にご連絡ください。'},
            ]}],
    })
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal', outcomes=apply_scope({}, {
        'required_outcomes': [{'id': 'exhibits', 'description': '展覧会を紹介', 'itemized': {
            'allow_alternative_items': open_shortlist, 'fields': [{'id': 'hours', 'label': '開館時間'}]}}],
    }, []))
    result = apply_research_answer({'items': [], 'search_queries': [{'query': '展覧会の開催時間'}]},
        checkpoint, [receipt], None, lambda row: row.status == 'completed')
    assert url in result
    assert '環境について' not in result and 'お問い合わせ' not in result
    assert 'From the captured listing' not in result


def test_itemized_display_label_does_not_reject_the_outcome_declaration():
    label = "Estado de apertura y evidencia de que es una opción nueva, con el alcance explícito de la fuente consultada"
    outcomes = apply_scope({}, {"required_outcomes": [{
        "id": "options", "description": "Opciones disponibles",
        "itemized": {"minimum": 1, "fields": [{"id": "opening", "label": label}]},
    }]}, [])
    assert outcomes["options"]["itemized"]["fields"][0]["label"] == label


def test_publication_only_links_typed_discovery_and_closed_http_anchors():
    from nullion.request_outcomes import ground_research_links

    opened = 'https://source.test/events/today'
    actual_link = 'https://source.test/tickets/north'
    searched = 'https://archive.test/programme'
    prose = 'https://unrelated.test/prose'
    asset = 'https://unrelated.test/asset'
    hidden = 'https://unrelated.test/hidden'
    unavailable = 'https://unrelated.test/not-completed'
    sources = [
        ToolResult('read', 'web_fetch', 'completed', {
            'url': opened, 'page_url': opened, 'text': f'Programme {prose}',
            'content_type': 'text/html',
            'body': f'<head><base href="/tickets/"></head><body><a href="north">Billet</a><p>{prose}</p>'
                    f'<script src="{asset}"></script><a hidden href="{hidden}">Masqué</a></body>',
        }),
        ToolResult('damaged', 'web_fetch', 'completed', {
            'page_url': 'https://archive.test/malformed', 'text': 'Ancienne fiche',
            'content_type': 'text/html', 'body': '\ud800',
        }),
        ToolResult('search', 'web_search', 'completed', {
            'result_kind': 'public_search_results',
            'results': [{'url': searched, 'title': 'Programme', 'snippet': f'Renseignements {prose}'}],
        }),
        ToolResult('failed', 'web_search', 'failed', {
            'result_kind': 'public_search_results', 'results': [{'url': unavailable}],
        }),
    ]

    answer = ' '.join(f'[Lien]({url})' for url in (opened, actual_link, searched, prose, asset, hidden, unavailable))
    rendered = ground_research_links(answer, sources, lambda _: True)
    assert rendered == (f'[source.test]({opened}) [{site_of(actual_link)}]({actual_link}) (not opened) '
                        f'[{site_of(searched)}]({searched}) (not opened)')



def test_partial_research_excerpt_is_neutral_and_shown_once():
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    url = 'https://example.test/product'
    excerpt = '最大A3まで印刷できます。'
    fields = tuple(ResearchItemField(label, 'fact', None, source_url=url, statement=excerpt)
                   for label in ('シール用紙への対応', '普通紙への対応'))
    reply = render_research_items((ResearchItem('製品', url, fields, ''),))
    assert reply.count(excerpt) == 1
    assert f'**{fields[0].label} / {fields[1].label}:** 最大A3まで印刷できます。 (I couldn’t confirm this on the page)' in reply


def test_retired_manifest_bound_identity_does_not_replace_the_native_receipt():
    from nullion.request_outcomes import (_digest, _resolve_excerpt_reference, register_field_reference)

    read = result()
    original = register_field_reference(read, '/price', 37)
    rows = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '料金'}]}, [])
    rows = apply_scope(rows, update('a'), [read])
    read.output['artifact_delivery_manifest'] = {'paths': []}
    refresh(rows, [read])
    assert satisfied(rows)
    assert _resolve_excerpt_reference({'evidence_ref': original}, [read])['value'] == 37
    old = _digest([read.invocation_id, read.tool_name, read.status, read.output, read.error])
    stale = register_field_reference(read, '/price', 37, receipt=old)
    assert original != stale
    rows['a']['evidence'][0]['receipt'] = old
    refresh(rows, [read])
    assert set(pending(rows)) == {'a'}
    with pytest.raises(ValueError):
        _resolve_excerpt_reference({'evidence_ref': stale}, [read])


def test_item_title_decodes_once_before_markdown_escaping():
    from nullion.research_presentation import ResearchItem, render_research_items

    item = ResearchItem('Pain &amp; Café &#42;Paris&#42;', 'https://example.test/?a=1&b=2', (), '')
    visible = render_research_items((item,))
    assert r'Pain & Café \*Paris\*' in visible
    assert item.source_url in visible


def test_link_labels_follow_source_role_even_if_the_plan_calls_a_guide_direct():
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    guide, shop = 'https://guide.test/1', 'https://shop.test/p'
    item = ResearchItem('製品', guide, (
        ResearchItemField('直接リンク', 'source_link', guide, link_authority='supporting_source'),
        ResearchItemField('製品ページ', 'source_link', shop, link_authority='item_page'),
    ), '')
    visible = render_research_items((item,))
    assert f'[guide.test]({guide})' in visible and visible.count(guide) == 1
    assert '直接リンク' not in visible and f'[製品ページ]({shop})' in visible


def test_partial_evidence_does_not_replace_or_repeat_a_confirmed_value():
    from dataclasses import replace
    from nullion.request_outcomes import _merge_itemized_item
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    url = 'https://example.test/place'
    literal = ResearchItemField('住所', 'fact', '中央区一丁目', source_url=url)
    partial = replace(literal, value=None, statement=literal.value)
    item = ResearchItem('カフェ', url, (literal,), '')
    saved = _VerifiedResearchItem(item, 'shops', {}, prior_review(True), ('shops', url, ()))
    incoming = replace(saved, presentation=replace(item, fields=(partial,)))
    merged = _merge_itemized_item(saved, incoming, {'itemized': {'fields': [{'id': 'where', 'kind': 'fact'}]}})
    assert merged.presentation.fields[0].value == literal.value
    visible = render_research_items((replace(item, fields=(replace(partial, label='近さ'), literal)),))
    assert visible.count(literal.value) == 1 and 'Source detail' not in visible


def test_research_links_use_markdown_delimiters_without_removing_url_characters():
    from nullion.request_outcomes import _research_links

    url = "https://example.test/a_b"
    text = f"予約 ***{url}***, __[資料]({url})__。"
    assert [(text[a:b], dest) for a, b, dest, _ in _research_links(text)] == [
        (f"***{url}***", url), (f"__[資料]({url})__", url)]


def test_equal_headings_do_not_group_distinct_links_or_facts():
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    rows = [ResearchItem('海', f'https://example.test/{i}', (), '') for i in range(2)]
    rows.extend(ResearchItem('光', f'https://example.test/{i}', (ResearchItemField('場所', 'fact', area),), '')
                for i, area in enumerate(('東京', '京都'), 2))
    visible = render_research_items(tuple(rows))
    assert visible.count('**海**') == 2 and visible.count('**光**') == 2
    assert visible.index('**海**') < visible.index('**光**')
    assert all(row.source_url in visible for row in rows)


@pytest.mark.parametrize('quote, expected', [
    ("l'atelier x220", "L’Atelier  Ｘ220"), ('X22', None), ('X220B', None),
    ('STRASSE', 'Straße'), ('ÉCOLE', 'École'), ('x220', 'Ｘ220'), ('演奏会', '演奏会'),
])
def test_scalar_title_alignment_preserves_original_capture_offsets(quote, expected):
    from nullion.evidence_alignment import title_span

    text = '📌  École — Straße | L’Atelier  Ｘ220 | 演奏会では'
    span = title_span(quote, text)
    assert (text[slice(*span)] if span else None) == expected


@pytest.mark.parametrize('same_read', [True, False])
def test_verified_page_does_not_authorize_another_capture_of_same_url(same_read):
    from nullion.request_outcomes import partial_research_findings

    url = 'https://events.test/programme'
    def capture(identity, text):
        return ToolResult(identity, 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'page_url': url, 'status': 'completed', 'read_kind': 'text'}],
            'documents': [{'url': url, 'text': text}],
        })
    first = capture('a', 'Ancien horaire')
    second = capture('b', 'Nouvel horaire')
    if same_read:
        second.output['documents'].extend(first.output['documents'])
    checkpoint = WorkflowCheckpoint('run', 'chat', 'goal')
    checkpoint.outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'site', 'kind': 'source_link', 'description': 'Programme'},
    ]}, [])
    checkpoint.outcomes = apply_scope(checkpoint.outcomes, update('site', refs=[
        captured(second, '/pages/0/page_url', url)]), [second])
    _, facts = partial_research_findings(checkpoint, [second] if same_read else [first, second],
                                         lambda _: True, retain_short_source_excerpt=True)
    assert 'Ancien horaire' not in str(facts)
    assert ('Nouvel horaire' in str(facts)) is not same_read


def test_displayable_fact_precedes_proof_only_passages():
    from types import SimpleNamespace
    from nullion.request_outcomes import _receipt, verified_research_passages

    url = 'https://musée.test/programme'
    quotes = ['文' * 400 + str(i) for i in range(3)] + ['入場は午前10時からです。']
    content = '\n'.join(quotes)
    result = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'status': 'completed', 'read_kind': 'text'}],
        'documents': [{'url': url, 'text': content}]})
    refs = [{'receipt': _receipt(result), 'invocation_id': 'read', 'json_pointer': '/documents/0/text',
             'offset': content.index(value), 'value': value} for value in quotes]
    checkpoint = SimpleNamespace(outcomes={'programme': {'required': True, 'status': 'verified',
                                                         'kind': 'fact', 'evidence': refs}})
    rows = verified_research_passages(checkpoint, [result])
    assert len(rows) == 3
    assert rows[0]['excerpt'] == quotes[-1]


def test_briefing_plans_keep_the_story_primary_and_flexible_recency_optional():
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC

    schema = _SCOPE_REQUEST_TOOL_SPEC.input_schema['properties']['required_outcomes']['items']['properties']
    plan = schema['itemized']['properties']
    assert 'what happened' in plan['answer']['description']
    timing = plan['timing']['description']
    assert 'order_by_date=newest_first' in timing and 'without a cutoff' in timing
    assert 'date_window' in timing
    scope = {'required_outcomes': [{'id': 'brief', 'description': '近況', 'itemized': {
        'allow_alternative_items': True,
        'answer': {'id': 'detail', 'label': '出来事', 'presentation': 'synthesis'},
        'fields': [{'id': 'date', 'label': '日付', 'role': 'optional_if_available'}]}}]}
    state = apply_scope({}, scope, [], user_message='最近の出来事をまとめて')
    detail, date = state['brief']['itemized']['fields']
    assert detail['required'] and detail['presentation'] == 'synthesis'
    assert not date['required'] and not date.get('qualifies_item')


def test_planner_exposes_one_role_per_field_and_normalizes_before_replay():
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC

    schema = _SCOPE_REQUEST_TOOL_SPEC.input_schema['properties']['required_outcomes']['items']['properties']
    spec = schema['itemized']['properties']['fields']['items']
    assert 'role' in spec['required']
    assert 'lookup_request_excerpt' not in spec['properties']
    assert 'answer' in schema['itemized']['required']
    assert set(spec['properties']['role']['enum']) == {
        'requested_fact', 'explicitly_requested_link', 'required_for_inclusion', 'optional_if_available'}
    assert 'timing' in schema['itemized']['required']
    for slot in (spec, schema['itemized']['properties']['answer']):
        assert not {'order_by_date', 'date_window'} & slot['properties'].keys()
    assert not {'required', 'qualifies_item', 'ranking_preference', 'link_required_for_inclusion'} & spec['properties'].keys()
    question = '写真と文書の印刷におすすめの機種。両面対応のみ。'
    plan = {'allow_alternative_items': True, 'research_context_excerpts': ['写真と文書の印刷におすすめの機種。'],
            'answer': {'id': 'fit', 'label': '用途', 'presentation': 'synthesis'},
            'fields': [
                {'id': 'arg', 'label': '価格', 'role': 'requested_fact', 'request_excerpt': 'おすすめの機種'},
                {'id': 'duplex', 'label': '両面', 'role': 'required_for_inclusion', 'request_excerpt': '両面対応のみ'},
                {'id': 'cost', 'label': 'インク代', 'role': 'optional_if_available', 'request_excerpt': 'おすすめの機種'},
                {'id': 'link', 'label': '公式', 'role': 'optional_if_available', 'kind': 'source_link'}]}
    scope = {'required_outcomes': [{'id': 'p', 'description': '候補', 'itemized': plan}]}
    state = apply_scope({}, scope, [], user_message=question)
    fields = state['p']['itemized']['fields']
    assert [f['id'] for f in fields if f['required']] == ['fit', 'arg', 'duplex']
    assert [f['id'] for f in fields if f.get('qualifies_item')] == ['duplex']
    assert all('role' not in f for f in fields)
    assert apply_scope(state, scope, [], user_message=question) == state
    stored = {'required_outcomes': [{**scope['required_outcomes'][0], 'itemized': state['p']['itemized']}]}
    assert apply_scope(state, stored, [], user_message=question) == state
    assert apply_scope({}, stored, []) == state
    revision = deepcopy(scope)
    revision['required_outcomes'][0]['itemized']['fields'][1].pop('request_excerpt')
    assert apply_scope(state, revision, [], user_message=question) == state


@pytest.mark.parametrize('role', ['optional_if_available', 'required_detail', 'required_for_inclusion'])
def test_publisher_link_uses_one_decision_for_lookup_and_completion(role):
    excerpt = '可能なら公式ページも' if role == 'optional_if_available' else '公式ページ必須'
    plan = {'allow_alternative_items': True, 'answer': {'id': 'a', 'label': '住所'},
            'fields': [{'id': 'url', 'kind': 'source_link', 'label': '公式', 'role': role,
                        'link_authority': 'publisher', 'request_excerpt': excerpt}]}
    scope = {'required_outcomes': [{'id': 'a', 'description': '書店', 'itemized': plan}]}
    state = apply_scope({}, scope, [], user_message='書店の住所。' + excerpt)
    link = state['a']['itemized']['fields'][1]
    assert link['required'] is (role != 'optional_if_available')
    assert link.get('qualifies_item', False) is (role == 'required_for_inclusion')
    assert link.get('lookup_request_excerpt') == (excerpt if role == 'optional_if_available' else None)
    assert apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '書店',
                       'itemized': state['a']['itemized']}]}, []) == state


@pytest.mark.parametrize('ending', ['\n', '\r\n'])
def test_displayed_table_preserves_final_complete_row_and_its_repeated_price(ending):
    from nullion.research_evidence_nodes import displayed_table_rows
    from nullion.source_context_projection import _table_row_window

    lines = ['型番\t価格\t用途', '甲\t¥400\t写真', '乙\t¥400\t製図', '丙\t¥800\t' + '文書' * 300]
    table = ending.join(lines)
    document = {'table_headers': [{'columns': lines[0].split('\t'), 'offset': 0}], 'table_text': table}
    window, = _table_row_window(document, '/documents/0/table_text', 300)
    assert window['value'] == ending.join(lines[:3])
    rows = dict(displayed_table_rows(document, window['value']))
    assert rows[table.index('乙')] == {'型番': '乙', '価格': '¥400', '用途': '製図'}
    assert len(rows) == 2
    assert len(dict(displayed_table_rows(document, window['value'][:-1]))) == 1


def _check_item_page(case, count, selected=False, heading=False):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import _project_itemized_research, register_field_reference, register_excerpt_reference

    url = 'https://example.test/shop'
    title = '桜堂 | 公式'
    doc = {'url': url, 'atomic_text_capture': True, 'text': '北区二丁目', 'document_title': title,
           'publisher_article': case == 'article', 'publisher_collection': case == 'collection'}
    if case in ('listings', 'parent', 'wrong_parent'):
        doc.update(text='北区二丁目\n東店\n西店', links=[
            {'url': f'{url}/{i}', 'text': name, 'listing_heading_link': True}
            for i, name in enumerate(('東店', '西店'))])
    elif count:
        doc['links'] = [{'url': f'{url}/{i}', 'text': f'分類 {i}', 'listing_candidate': True,
                         'listing_content_link': True, 'listing_heading_link': heading}
                        for i in range(count)]
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [doc, {**doc, 'url': url + '/other'}]})
    pub = PublicationEvidence()
    name = register_field_reference(read, '/documents/0/document_title', title, publication=pub)
    index = int(case == 'other')
    page = register_field_reference(read, f'/documents/{index}/url', url + '/other' if index else url, publication=pub)
    detail = register_excerpt_reference(read, '/documents/0/text', 0, doc['text'], publication=pub)
    plan = {'shops': {'itemized': {'fields': [
        {'id': 'page', 'kind': 'source_link', 'label': '店舗', 'link_authority': 'item_page'},
        {'id': 'address', 'kind': 'fact', 'label': '住所'},
    ]}}}
    fields = [{'id': 'page', 'publication_status': 'partial' if case == 'partial' else 'supported',
               'evidence': {'evidence_ref': page}}]
    if selected:
        fields[0]['source_title_ref'] = (register_field_reference(
            read, '/documents/1/document_title', title, publication=pub) if case == 'wrong_parent' else name)
    if case != 'bare':
        fields.append({'id': 'address', 'evidence': {'evidence_ref': detail}})
    selection = {'evidence_ref': name}
    if not selected:
        selection['quote'] = '桜堂'
    item, = _project_itemized_research([{'outcome': 'shops', 'title': selection,
                                        'fields': fields}], plan, {'read': read}, publication=pub)
    assert item.presentation.fields[0].value == (url if case in ('direct', 'parent') else None)
    assert item.presentation.fields[1].value == (None if case == 'bare' else ' '.join(doc['text'].split()))

    if case not in {'partial', 'other'}:
        # A subsequent answer can supply only the link after the address was accepted.
        saved = _project_itemized_research([{'outcome': 'shops', 'title': {'evidence_ref': name},
            'fields': fields[1:]}], plan, {'read': read}, publication=pub)
        update, = _project_itemized_research([{'outcome': 'shops', 'retained_item': 1,
            'fields': fields[:1]}], plan, {'read': read}, publication=pub, reviewed_slots=_review_retained_items(saved, {'read': read}, plan))
        assert update.presentation.fields[0].value == (url if case in ('direct', 'parent') else None)

    if case == 'direct':
        full = {'outcome': 'shops', 'title': {'evidence_ref': name}, 'fields': fields}
        short = {**full, 'title': {'evidence_ref': name, 'quote': '桜堂'}}
        merged = _project_itemized_research([full, short], plan, {'read': read}, publication=pub)
        assert len(merged) == 1 and merged[0].presentation.fields[1].value == doc['text']


@pytest.mark.parametrize('name,label', [('Guide.Test', 'guide.test'), ('店舗情報', '店舗情報 · guide.test')])
def test_directory_source_label_keeps_host_once(name, label):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    url = 'https://www.guide.test/directory'
    item = ResearchItem('駅前', url, (ResearchItemField('所在地', 'fact', '中央区'),),
                        '', publisher_site_name=name, source_is_supporting=True)
    assert f'[{label}]({url})' in render_research_items((item,))


def test_only_planner_roles_determine_inclusion_across_excerpt_variants():
    from collections import Counter

    counts = Counter()
    plan = {'allow_alternative_items': True, 'answer': {'id': 'name', 'label': 'Modèle'},
            'research_context_excerpts': ['Consulte les sites'],
            'fields': [{'id': key, 'label': key, 'role': role, **({'request_excerpt': quote} if quote else {})}
                       for key, role, quote in [
                           ('a', 'required_for_inclusion', 'ÉCRAN MAT'),
                           ('b', 'required_for_inclusion', 'écran tactile'),
                           ('c', 'required_for_inclusion', 'consulte les sites'),
                           ('d', 'required_for_inclusion', ''),
                           ('e', 'optional_if_available', 'écran mat')]]}
    scope = {'required_outcomes': [{'id': 'p', 'description': 'Choix', 'itemized': plan}]}
    state = apply_scope({}, scope, [], user_message='Consulte les sites. Trois modèles avec écran mat.',
                        field_decisions=counts)
    fields = state['p']['itemized']['fields']
    assert [field['id'] for field in fields if field.get('qualifies_item')] == ['a', 'b', 'c', 'd']
    assert [field['id'] for field in fields if field.get('exclude_if_contradicted')] == []
    assert next(field for field in fields if field['id'] == 'd')['required']
    assert apply_scope(state, scope, [], user_message='Consulte les sites. Trois modèles avec écran mat.') == state
    assert counts == {'primary': 1, 'eligibility': 4, 'optional': 1, 'count_default': 1}


@pytest.mark.parametrize('request_text,excerpt,label,required', [
    ('Where can i get bagels?', 'Where can i get bagels?', 'Direct link', False),
    ('Where can i get bagels?', 'bagels', 'Direct link', False),
    ('ベーグルはどこで買えますか？', 'どこで', '掲載リンク', False),
    ('ベーグル店の掲載リンクもください', '掲載リンクもください', '掲載リンク', True),
    ('Show galleries with direct links', 'with direct links', 'Direct links', True),
])
def test_open_shortlist_link_role_is_preserved(request_text, excerpt, label, required):
    declaration = {'required_outcomes': [{'id': 'options', 'description': '候補', 'itemized': {
        'allow_alternative_items': True,
        'answer': {'id': 'name', 'label': '名称', 'presentation': 'item_identity'},
        'fields': [{'id': 'url', 'kind': 'source_link', 'role': 'explicitly_requested_link' if required else 'optional_if_available',
                    'link_authority': 'item_page', 'label': label, 'request_excerpt': excerpt}]}}]}
    state = apply_scope({}, declaration, [], user_message=request_text)
    assert state['options']['itemized']['fields'][1]['required'] is required
    assert apply_scope(state, declaration, [], user_message=request_text) == state


@pytest.mark.parametrize('question,quoted,labels', [
    ('Find me the best printers for crafts, stickers and normal printing', 'best printers',
     ('Current price or price range', 'Ink system and running-cost trade-off', 'Color/photo print quality')),
    ('旅行や風景用のカメラを教えて', '旅行や風景用', ('料金', '重さ', '発売日')),
])
def test_synthesis_shortlist_does_not_turn_inferred_details_into_requirements(question, quoted, labels):
    plan = {'allow_alternative_items': True, 'answer': {'id': 'fit', 'label': '用途', 'presentation': 'synthesis'},
            'fields': [{'id': f'field{i}', 'label': label, 'role': 'optional_if_available', 'request_excerpt': quoted}
                       for i, label in enumerate(labels)]}
    declaration = {'required_outcomes': [{'id': 'options', 'description': '候補', 'itemized': plan}]}
    for explicit in (False, True):
        request = question
        if explicit:
            request += ' — ' + labels[0]
            plan['fields'][0]['role'] = 'requested_fact'
            plan['fields'][0]['request_excerpt'] = labels[0]
        state = apply_scope({}, declaration, [], user_message=request)
        fields = state['options']['itemized']['fields']
        assert [f['required'] for f in fields] == [True, explicit, False, False]
        assert apply_scope(state, declaration, [], user_message=request) == state


def test_group_source_pages_by_subject_without_changing_original_urls():
    title = '東 AX-50'
    first, manual, other = 'https://a.test/p%2C1', 'https://a.test/spec?lang=ja', 'https://b.test/p'
    assignments = [{'title': title, 'urls': [first]}, {'title': '北 ZX-80', 'urls': [other]},
                   {'title': title, 'urls': [manual, first]}]
    declaration = {'required_outcomes': [{'id': 'compare', 'description': '機種',
        'itemized': {'fields': [{'id': 'paper', 'label': '紙'}], 'item_sources': assignments}}]}
    request = f'{title} {first} {manual} ／ 北 ZX-80 {other}'
    state = apply_scope({}, declaration, [], user_message=request)
    assert state['compare']['itemized']['item_sources'] == [
        {'title': title, 'urls': [first, manual]}, assignments[1]]
    assert apply_scope(state, declaration, [], user_message=request) == state
    assert len(assignments) == 3
    with pytest.raises(ValueError, match='exact URLs'):
        apply_scope({}, declaration, [], user_message=request.replace('%2C', ','))


def test_unquoted_source_label_keeps_objectives_without_trusting_a_partial_assignment():
    first, second = 'https://a.test/spec', 'https://b.test/model'
    request = f'東 AX-50 {first} ／ 北 ZX-80 {second}'
    items = [{'title': '東 AX-50', 'urls': [first]}, {'title': '北 ZX-80', 'urls': [second]}]
    plan = {'fields': [{'id': 'paper', 'label': '紙'}], 'minimum': 2, 'item_sources': items}
    declaration = {'required_outcomes': [{'id': 'compare', 'description': '機種', 'itemized': plan},
                                          {'id': 'links', 'description': '資料', 'kind': 'source_link'}]}
    existing = apply_scope({}, declaration, [], user_message=request)
    items[0] = {'title': '東 シリーズ AX-50', 'urls': [first]}
    state = apply_scope({}, declaration, [], user_message=request)
    assert set(state) == {'compare', 'links'}
    assert state['compare']['status'] == 'pending'
    assert state['compare']['itemized']['minimum'] == 2
    assert 'item_sources' not in state['compare']['itemized']
    assert apply_scope(existing, declaration, [], user_message=request) == existing
    items[1] = {'title': '北 ZX-80', 'urls': ['https://other.test/']}
    with pytest.raises(ValueError, match='exact URLs'):
        apply_scope({}, declaration, [], user_message=request)


def test_unbound_assignments_preserve_implicit_count_and_do_not_expand_scoped_details():
    urls = ['https://a.test/1', 'https://b.test/2']
    plan = {'item_sources': [{'title': name, 'urls': [url]}
                             for name, url in zip(['甲', '別名'], urls, strict=True)],
            'fields': [{'id': 'location', 'label': '所在地'}, {'id': 'year', 'label': '建築年', 'applies_to': ['甲']}]}
    declaration = {'required_outcomes': [{'id': 'compare', 'description': '比較', 'itemized': plan}]}
    result = apply_scope({}, declaration, [], user_message=f'甲 {urls[0]} ／ 乙 {urls[1]}')
    compiled = result['compare']['itemized']
    assert compiled['minimum'] == 2 and 'item_sources' not in compiled
    assert compiled['fields'][0]['required'] and compiled['fields'][1]['required']
    assert compiled['fields'][1]['applies_to'] == ['甲']
    assert 'role' not in plan['fields'][1]


def test_oversize_group_is_not_truncated_and_keeps_its_goal():
    urls = [f'https://a.test/{i}' for i in range(13)]
    plan = {'item_sources': [{'title': '甲', 'urls': urls[:7]}, {'title': '甲', 'urls': urls[7:]}],
            'fields': [{'id': 'location', 'label': '所在地'}]}
    declaration = {'required_outcomes': [{'id': 'compare', 'description': '比較', 'itemized': plan}]}
    result = apply_scope({}, declaration, [], user_message='甲 ' + ' '.join(urls))
    assert 'item_sources' not in result['compare']['itemized']
    assert result['compare']['status'] == 'pending'


@pytest.mark.parametrize('count', [13, 32])
def test_unmatched_source_count_survives_plan_readmission(count):
    urls = [f'https://a.test/{i}' for i in range(count)]
    plan = {'item_sources': [{'title': f'別名{i}', 'urls': [url]} for i, url in enumerate(urls)],
            'fields': [{'id': 'location', 'label': '所在地'}]}
    request = ' ／ '.join(urls)
    def scope(itemized):
        return {'required_outcomes': [{'id': 'compare', 'description': '比較', 'itemized': itemized}]}

    compiled = apply_scope({}, scope(plan), [], user_message=request)['compare']['itemized']
    assert compiled['minimum'] == count
    assert apply_scope({}, scope(compiled), [], user_message=request)['compare']['itemized']['minimum'] == count


@pytest.mark.parametrize('case', ['captured', 'foreign', 'failed', 'retained'])
def test_discovered_destination_cannot_reassign_an_existing_plan(case):
    guide, page = 'https://example.test/案内', 'https://example.test/東館'
    request = f'東館 {guide} の開館時間'
    plan = {'fields': [{'id': 'hours', 'label': '時刻'}], 'item_sources': [{'title': '東館', 'urls': [guide]}]}
    scope = {'required_outcomes': [{'id': 'visit', 'description': '開館時間', 'itemized': plan}]}
    original = apply_scope({}, scope, [], user_message=request)
    source = 'https://example.test/別' if case == 'foreign' else guide
    read = ToolResult('r', 'browser_read_pages', 'failed' if case == 'failed' else 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'items', 'page_url': source}],
        'items': [{'source_page_url': source, 'url': page, 'title': '東館'}]},
        response_requirements={'_retained_observation': True} if case == 'retained' else {})
    proposal = deepcopy(scope)
    proposal['required_outcomes'][0]['itemized']['item_sources'][0]['urls'] = [page]
    if case == 'captured':
        assert apply_scope(original, proposal, [read], user_message=request) == original
    else:
        with pytest.raises(ValueError, match='exact URLs'):
            apply_scope(original, proposal, [read], user_message=request)


def test_missing_references_leave_only_the_unproved_account_facts_pending():
    from nullion.request_outcomes import apply_research_answer
    from nullion.tools import ToolRegistry, register_email_plugin

    registry = ToolRegistry()
    register_email_plugin(registry, email_searcher=lambda *_: [])
    record = {"subject": "予約の受付", "date": "Mon, 7 Dec 2026 13:23:45 +0000"}
    read = ToolResult("mail", "email_search", "completed", {"results": [record]})
    checkpoint = WorkflowCheckpoint("run", "chat", "goal")
    checkpoint.outcomes = apply_scope({}, {"required_outcomes": [
        {"id": key, "description": key} for key in ("date", "meeting", "amount")]}, [])
    proof = captured(read, "/results/0/date", record["date"])
    errors = []
    apply_research_answer({"answer": "予約を受け付けました。", "outcome_updates": [
        {"id": "date", "status": "verified", "evidence": [proof]},
        {"id": "meeting", "status": "verified"}, {"id": "amount", "status": "verified"}]},
        checkpoint, [read], registry, lambda _: True, citation_errors=errors)
    assert set(pending(checkpoint.outcomes)) == {"meeting", "amount"}


def test_unique_native_text_evidence_uses_one_receipt_for_both_input_shapes():
    from hypothesis import given, settings, strategies as st

    @settings(max_examples=30, deadline=None)
    @given(st.sampled_from(['開催日時 18時', 'مرحبا', 'São Paulo', '"timestamp":"2026-12-15T00:00:00Z"']),
           st.integers(0, 2), st.sampled_from(['quote', 'value', 'both']))
    def check(phrase, occurrences, field):
        source = ToolResult('page', 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection',
            'documents': [{'text': '出典 ' + ' | '.join([phrase] * occurrences) + ' …'}]})
        base = apply_scope({}, {'required_outcomes': [{'id': 'fact', 'description': '確認結果'}]}, [])
        ref = {'invocation_id': 'page', 'json_pointer': '/documents/0/text', 'text_match': 'unique_substring'}
        ref.update({k: phrase for k in ('quote', 'value') if field in (k, 'both')})
        submitted = update('fact', refs=[ref])
        original = deepcopy(submitted)
        if occurrences == 1 and field != 'both':
            verified = apply_scope(base, submitted, [source])
            [evidence] = verified['fact']['evidence']
            assert evidence['value'] == phrase and evidence['offset'] == len('出典 ')
            assert 'quote' not in evidence and 'text_match' not in evidence
        else:
            with pytest.raises(ValueError):
                apply_scope(base, submitted, [source])
        assert submitted == original

    check()


def test_choice_citations_follow_current_capture_without_losing_answer():
    from hypothesis import given, strategies as st
    from nullion.request_outcomes import render_answer_citations, research_citation_catalog

    @given(st.sampled_from(['出典', 'Referencia', 'مرجع']), st.booleans(), st.booleans())
    def check(label, known, complete):
        url = 'https://results.test/vote'
        read = ToolResult('read', 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection', 'documents': [{'url': url, 'text': '419–4'}],
        })
        catalog = research_citation_catalog(WorkflowCheckpoint('run', 'chat', 'goal'), [read], lambda _: True)
        key, = catalog
        _, answer = render_answer_citations(f'419–4 [{label}]([[{key}]])', catalog if known else None,
                                         [read] if complete else [], None, source_completed=lambda _: True)
        assert answer.startswith('419–4') and key not in answer
        assert (url in answer) == (known and complete)

    check()

    # A markdown link label may itself be a marker. Adjacent ordinary links
    # must also collapse, even if the model supplied no evidence IDs.
    url = 'https://results.test/vote'
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [{'url': url, 'text': '419–4'}],
    })
    catalog = research_citation_catalog(WorkflowCheckpoint('run', 'chat', 'goal'), [read], lambda _: True)
    key, = catalog
    for raw in (f'[[{key}]]({url})', f'[票]({url}) [票]({url})'):
        _, answer = render_answer_citations(raw, catalog, [read], None, lambda _: True)
        assert key not in answer and answer.count(url) == 1


def test_report_completion_preserves_captured_blocker_without_claiming_success():
    from hypothesis import given, strategies as st

    @given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
    def check(grounded, reused, terminal, executed, blocked, current):
        point = WorkflowCheckpoint('w', 'c', 'g')
        point.outcomes = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '状況'}]}, [])
        notice = '選択してください'
        report = ToolResult('b', 'browser_run_task', 'completed', {
            'result_kind': 'source_observations', 'report_status': 'blocked' if blocked else 'completed',
            'goal_status': 'blocked' if blocked else 'answered', 'executed': executed,
            'next_action': 'report' if terminal else 'continue', 'current_source_id': 4 if current else 5,
            'blocker': 'private reasoning', 'page_url': 'https://example.test',
            'observations': [{'source_id': 4, 'source_url': 'https://example.test', 'captured_at': 1.,
                              'value': notice, 'quote': notice if grounded else '別', 'semantic_role': 'context',
                              'evidence_kind': 'source_blocker'}]},
            response_requirements={'_retained_observation': reused})
        change = update('a', 'blocked', [evidence('b', '/report_status', report.output['report_status'])])
        if not current:
            assert notice not in ' '.join(research_findings(point, [report], lambda _: True))
        if grounded and terminal and executed and blocked and not reused and current:
            rows = apply_scope(point.outcomes, change, [report])
            assert rows['a']['status'] == 'blocked' and not satisfied(rows)
            reply = ' '.join(research_findings(point, [report], lambda _: True))
            assert notice in reply and 'private reasoning' not in reply
        else:
            with pytest.raises(ValueError):
                apply_scope(point.outcomes, change, [report])
    check()


@pytest.mark.parametrize(('body', 'told', 'note'), [
    ('Hier: [Perle](https://tee.test/a) (not opened)', 'Hier: [Perle](https://tee.test/a)', 'I haven’t opened the linked page.'),
    ('[Perle](https://tee.test/a) (not opened), [Kugel](https://tee.test/b)', '[Perle](https://tee.test/a), [Kugel](https://tee.test/b)',
     'I haven’t opened this page: Perle.'),
    ('**[Perle](https://tee.test/a)** (not opened), [Kugel](https://tee.test/b)', '**[Perle](https://tee.test/a)**, [Kugel](https://tee.test/b)',
     'I haven’t opened this page: Perle.'),
    ('[yelp.test](https://yelp.test/a) (not opened), [Kugel](https://tee.test/b)', '[yelp.test](https://yelp.test/a), [Kugel](https://tee.test/b)',
     'I haven’t opened every linked page.'),
    ('[tee.test](https://tee.test/a) (not opened), [tee.test](https://tee.test/b)', '[tee.test](https://tee.test/a), [tee.test](https://tee.test/b)',
     'I haven’t opened every linked page.'),
    ('- [新店](https://tee.test/a)\n\nLinked pages unchecked.', '- [新店](https://tee.test/a)', 'I haven’t opened every linked page.')])
@pytest.mark.parametrize('menu', [(), ('Mit Garten', 'Zum Mitnehmen')])
def test_unopened_pages_are_named_once_below_the_answer(body, told, note, menu):
    from nullion.request_outcomes import name_unopened_pages_once
    tail = '\n\nWas passt?\n\n1. Mit Garten\n2. Zum Mitnehmen' if menu else ''
    shown = name_unopened_pages_once(body + tail, menu)
    assert shown == f'{told}\n\n{note}{tail}' and name_unopened_pages_once(shown, menu) == shown
    assert name_unopened_pages_once('Nichts verlinkt.' + tail, menu) == 'Nichts verlinkt.' + tail


@pytest.mark.parametrize(('body', 'noted'), [
    ('Schau vorher auf die [Meldungen](https://bahn.test/a) (not opened), dann los. [bahn.test](https://bahn.test/b)', False),
    ('出発前に[運行情報](https://bahn.test/a) (not opened)を必ず確認してください。[bahn.test](https://bahn.test/b)', False),
    # The source of a sentence stands behind it, opens it, or has only the name of its site.
    ('Das Bad ist bis zehn offen. [Bad](https://bad.test/a) (not opened) [bahn.test](https://bahn.test/b)', True),
    ('[Bad Nord](https://bad.test/a) (not opened) ist bis zehn offen. [bahn.test](https://bahn.test/b)', True),
    ('Laut [bad.test](https://bad.test/a) (not opened) ist es offen. [bahn.test](https://bahn.test/b)', True),
    # Nothing was opened, or the link stands for an entry of a list.
    ('Schau vorher auf die [Meldungen](https://bahn.test/a) (not opened), dann los.', True),
    ('- Die beste Wahl ist [Perle](https://tee.test/a) (not opened)\n- Danach kommt [Kugel](https://tee.test/b)', True)])
def test_a_page_that_a_sentence_only_offers_is_not_named_as_unopened(body, noted):
    from nullion.request_outcomes import name_unopened_pages_once
    shown = name_unopened_pages_once(body)
    assert '(not opened)' not in shown and ('I haven’t opened' in shown) is noted


def test_many_unopened_pages_are_not_listed_by_name():
    from nullion.request_outcomes import name_unopened_pages_once
    links = ' '.join(f'[N{n}](https://tee.test/{n}) (not opened)' for n in range(5))
    assert name_unopened_pages_once(links + ' [Auf](https://tee.test/x)').endswith('\n\nI haven’t opened every linked page.')


def test_a_later_page_can_still_be_cited_after_a_read_with_many_controls():
    from nullion.request_outcomes import register_field_reference
    from nullion.retained_work_context import inspect_retained
    from nullion.tools import ToolResult

    controls = [{'label': f'Fare {index}', 'disabled': False, 'checked': None} for index in range(100)]
    read = ToolResult('worker', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations', 'observations': [],
        'captured_documents': [{'controls': controls, 'main_document_text': 'First page'},
                               {'controls': [], 'main_document_text': 'Results 11 to 18: 174 departs 2:29 p, $116'}]})
    for index, control in enumerate(controls):
        for name, value in control.items():
            assert register_field_reference(read, f'/captured_documents/0/controls/{index}/{name}', value)
    output = inspect_retained({'requests': [{'invocation_id': 'worker',
        'json_pointer': '/captured_documents/1/main_document_text'}]}, [read], source_completed=lambda row: True)
    assert output['windows'][0]['evidence_blocks'][0]['evidence_ref'].startswith('E')


def test_a_prompt_gets_the_sources_without_the_references_of_earlier_reads():
    from nullion.chat_operator import _compact_tool_results_for_context, _tool_results_for_prompt
    from nullion.request_outcomes import excerpt_references, register_field_reference
    from nullion.tools import ToolResult

    first = ToolResult('one', 'weather_forecast', 'completed', {f'field_{index}': index for index in range(300)})
    for index in range(300):
        assert register_field_reference(first, f'/field_{index}', index)
    first.response_requirements['kept'] = True
    second = ToolResult('two', 'weather_forecast', 'completed', {'summary': 'the second source'})
    first_row, second_row = _tool_results_for_prompt([first, second])
    assert first_row['response_requirements'] == {'kept': True}
    assert second_row['output'] and 'response_requirements' not in second_row
    assert len(excerpt_references(first)) == 300
    # The stored copy of the turn keeps them.
    assert '_citable_source_excerpts' in _compact_tool_results_for_context([first])[0]['response_requirements']


def test_a_wide_document_shows_a_bounded_number_of_field_references():
    from nullion.request_outcomes import MAX_DISPLAYED_DOCUMENT_FIELDS, displayed_document_fields
    from nullion.tools import ToolResult

    content = json.dumps({f'field_{index}': f'value {index}' for index in range(600)})
    output = {'content': content, 'source_document_format': 'json'}
    view = displayed_document_fields(ToolResult('file', 'file_read', 'completed', output), dict(output))
    assert len(view['document_fields']) == MAX_DISPLAYED_DOCUMENT_FIELDS


def test_items_in_a_table_or_list_keep_their_names_when_the_page_title_is_longer_or_unknown():
    from nullion.request_outcomes import ground_research_links
    from nullion.search_coverage import discovery_ledger

    titled, other, listed = (f'https://shop.test/{name}' for name in ('one', 'two', 'three'))
    read = ToolResult('browser', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'status': 'completed', 'read_kind': 'text'} for url in (titled, other)],
        'documents': [{'url': titled, 'document_title': "Casa Azul Wander Boots - Women's | Shop", 'text': 'x',
                       'links': [{'text': 'Three', 'url': listed}]},
                      {'url': other, 'document_title': 'Shop', 'text': 'y'}]})
    reply = ground_research_links(
        f'| Boot | Price |\n|---|---|\n| [Casa Azul Wander]({titled}) | $110 |\n| **[Moab 3]({other})** | $175 |\n'
        f'| [Shop.test]({other}) | $180 |\n1. [Targhee]({listed})\nIt costs $175 [now]({other}).',
        [read], lambda _: True, discovery_ledger([read])).splitlines()
    assert reply[2] == f'| [Casa Azul Wander]({titled}) | $110 |'
    assert reply[3] == f'| Moab 3 ([shop.test]({other})) | $175 |'
    assert reply[4] == f'| [shop.test]({other}) | $180 |'
    assert reply[5] == f'1. Targhee ([shop.test]({listed}) (not opened))'
    # Inside a sentence the word stays too, or the sentence would break.
    assert reply[6] == f'It costs $175 now ([shop.test]({other})).'


@pytest.mark.parametrize('name,linked', [
    ('Moab Speed 2', True), ('Keen Targhee 3', True), ('Moab 3', False), ('Keen Merrell', False), ('Keen Speed Boots', False)])
@pytest.mark.parametrize('opening', ['- ', '2. ', '### ', '| ', '| 1 | '])
def test_a_link_name_is_one_run_of_words_of_its_page_title(name, linked, opening):
    from nullion.request_outcomes import ground_research_links

    url = 'https://shop.test/two'
    read = ToolResult('browser', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'status': 'completed', 'read_kind': 'text'}],
        'documents': [{'url': url, 'document_title': 'Merrell Moab Speed 2 vs Keen Targhee 3 Boots | Shop', 'text': 'y'}]})
    named = f'[{name}]({url})' if linked else f'{name} ([shop.test]({url}))'
    assert ground_research_links(f'{opening}[{name}]({url})', [read], lambda _: True) == opening + named
    assert ground_research_links(f'I like [{name}]({url}) most.', [read], lambda _: True) == f'I like {named} most.'
    assert ground_research_links(f'Good: [{name}]({url})', [read], lambda _: True) == f'Good: {named}'
    # A number inside a sentence can be its fact.
    for before, fact in (('Es kostet', '12,90 €'), ('創業', '2019'), ('Es gibt', '42')):
        assert ground_research_links(f'{before} [{fact}]({url})', [read], lambda _: True) == f'{before} {fact} ([shop.test]({url}))'
    # After a sentence, or as the name of the site, it only says where that comes from.
    assert ground_research_links(f'It is good. [Shop]({url})', [read], lambda _: True) == f'It is good. [shop.test]({url})'
    assert ground_research_links(f'I asked [shop]({url})', [read], lambda _: True) == f'I asked [shop.test]({url})'
    for address in ('https://evil.test/login', 'www.evil.test/login', 'shop.test/two', 'www.shop.test', 'Shop.test',
                    'пример.рф', '例え.テスト'):
        assert ground_research_links(f'{opening}[{address}]({url})', [read], lambda _: True) == f'{opening}[shop.test]({url})'
