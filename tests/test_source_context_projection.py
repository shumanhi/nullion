from copy import deepcopy
import json
import pytest


def source(count=50):
    return {'result_kind':'browser_page_collection','completed_pages':1,'requested_pages':1,
        'pages':[{'status':'completed','page_url':'https://example.test/list'}],
        'items':[{'title':f'選択肢 {i} '+('詳細 ' * 200),'url':f'https://example.test/item/{i}?opaque='+('xyz'*180),
            'price_text':f'USD {i+1}.00','quantity':20 if i==0 else 4,
            'numeric_snippets':[str(i+1),'20 g' if i==0 else '4 g'], 'image_alt':'image '*100}
            for i in range(count)],'source_record_collections':[{'path':['items'],'cardinality':'many',
                'identity_fields':['title','url'],'context_fields':['price_text','numeric_snippets','quantity']}],
        'strategy': {'kind': 'native_read_preflight', 'adaptive_browser_started': False,
            'continuation': {'tool_name': 'browser_run_task', 'execution_kind': 'adaptive_interaction'}},
        'coverage':{'returned_count':count,'truncated':False,'sections':[{'heading':'text'*100}]*count}}


@pytest.mark.parametrize('tool',['browser_read_pages','browser_run_task','browser_extract_items'])
def test_large_source_view_keeps_all_rows_and_exact_original_evidence(tool):
    from nullion.agent_orchestrator import _tool_result_message_payload
    from nullion.tools import ToolResult
    from nullion.retained_work_context import inspect_retained
    original=source();before=deepcopy(original);result=ToolResult('owned-source',tool,'completed',original)
    payload=json.loads(_tool_result_message_payload(result));view=payload['output']
    assert original==before and len(json.dumps(payload,ensure_ascii=False))<18000
    table=view['collection_views'][0]
    assert table['record_count']==50 and len(table['rows'])==50
    assert view['retained_evidence']['invocation_id']=='owned-source'
    assert table['has_clipped_fields'] and view['page_outcomes'][0]['status']=='completed'
    assert view['coverage']['truncated'] is False
    assert view['strategy'] == original['strategy']
    inspection=inspect_retained({'requests':[{'invocation_id':'owned-source','json_pointer':'/items/49',
        'offset':0,'length':6000}]},[result],max_chars=12000)
    assert original['items'][49]['url'] in json.dumps(inspection,ensure_ascii=False)


def test_small_view_and_false_values_are_unchanged():
    from nullion.source_context_projection import compact_collections
    original={'source_record_collections':[{'path':['record'],'cardinality':'one','identity_fields':['id']}],
        'record':{'id':'α','available':False,'price':0}}
    assert compact_collections(original) is original


def test_wide_record_projection_has_explicit_omissions_instead_of_cut_json():
    from nullion.source_context_projection import compact_collections
    original=source(200)
    view=compact_collections(original)
    assert len(json.dumps(view,ensure_ascii=False))<14000
    assert view['retained_evidence']['complete'] is True
    assert view['collection_views'][0]['record_count']==200
    assert len(original['items'])==200


def test_nested_single_record_keeps_exact_pointer_and_ignores_invalid_columns():
    from nullion.source_context_projection import compact_collections
    from nullion.retained_work_context import inspect_retained
    from nullion.tools import ToolResult

    original = {
        'a/b': {'~detail': {'id': '項目', 'body': '詳細' * 12000, 'available': False, 'price': 0}},
        'source_record_collections': [{
            'path': ['a/b', '~detail'], 'cardinality': 'one',
            'identity_fields': ['id', {'invalid': 'column'}],
            'context_fields': ['body', 'available', 'price'],
        }],
    }
    view = compact_collections(original)
    table = view['collection_views'][0]
    assert table['json_pointer'] == '/a~1b/~0detail'
    assert table['cardinality'] == 'one' and table['record_count'] == 1
    assert table['rows'][0][-2:] == [False, 0]
    exact = inspect_retained({'requests': [{
        'invocation_id': 'owned', 'json_pointer': '/a~1b/~0detail/id', 'offset': 0, 'length': 100,
    }]}, [ToolResult('owned', 'browser_run_task', 'completed', original)])
    assert exact['windows'][0]['content'] == '項目'


def test_ambiguous_provider_ids_still_allow_exact_owned_source_inspection():
    from nullion.agent_orchestrator import _tool_result_message_payload
    from nullion.retained_work_context import producer_context, inspect_retained
    from nullion.tools import ToolResult

    results = [ToolResult(f'owned-{i}', 'browser_read_pages', 'completed', source()) for i in range(2)]
    messages = [{'role': 'user', 'content': [{
        'type': 'tool_result', 'tool_use_id': 'reused',
        'content': [{'type': 'text', 'text': _tool_result_message_payload(result)}],
    }]} for result in results]
    view, enabled = producer_context(messages, results, {
        result.invocation_id: {'tool_use_id': 'reused'} for result in results
    })
    assert enabled and view == messages
    exact = inspect_retained({'requests': [{
        'invocation_id': 'owned-1', 'json_pointer': '/items/49/url', 'offset': 0, 'length': 1000,
    }]}, results)
    assert exact['windows'][0]['content'] == results[1].output['items'][49]['url']


def test_large_captured_document_index_cannot_displace_accepted_source_findings(monkeypatch):
    monkeypatch.setenv('NULLION_MODEL_TOOL_RESULT_MAX_CHARS','12000')
    from nullion.agent_orchestrator import _tool_result_message_payload
    from nullion.tools import ToolResult
    original = {'result_kind':'source_observations', 'goal_status':'partial', 'next_action':'report',
        'report_status':'partial', 'page_url':'https://example.com/offers',
        'observations':[{'label':'Alpha total','value':'$80','quote':'$80 Total', 'source_url':'https://example.com/offers'},
                        {'label':'Beta total','value':'$88','quote':'$88 Total', 'source_url':'https://example.com/offers'}],
        'unknowns':['After-hours return'], 'captured_documents':[{'source_id':0,'main_document_text':'unrelated row\n'*3000}],
        'source_record_collections':[{'path':['captured_documents'],'identity_fields':['source_id']}], 'artifact_paths':[]}
    before=deepcopy(original)
    view=json.loads(_tool_result_message_payload(ToolResult('owned-prices','browser_run_task','completed',original)))['output']
    assert original==before
    assert view['report_status']=='partial' and [r['value'] for r in view['observations']]==['$80','$88']
    assert view['unknowns']==['After-hours return'] and view['captured_document_inspection']['tool_name']=='inspect_retained_evidence'
    assert len(json.dumps(view))<14000


def test_native_document_view_keeps_exact_text_and_links_under_a_shared_budget():
    from nullion.retained_work_context import inspect_retained
    from nullion.source_context_projection import compact_native_document_evidence
    from nullion.tools import ToolResult

    exact_entry = 'https://example.test/窓口?choice=2&currency=EUR#offre'
    original = {'result_kind': 'browser_page_collection', 'completed_pages': 2, 'requested_pages': 2,
                'items': [], 'details': [], 'documents': [
        {'url': 'https://example.test/catalog', 'document_title': 'Catálogo', 'text': '入口 7,25 €\n' * 1200,
         'links': [{'url': 'https://example.test/' + 'x' * 6000}, {'url': exact_entry, 'text': '窓口 / Offre'}]},
        {'url': exact_entry, 'observed_title': 'Produit', 'observed_text': '17,15 €\n4,8 avis',
         'text': 'Navigation bar\n' * 1000, 'links': []},
    ]}
    before = deepcopy(original)
    view = compact_native_document_evidence(original, max_chars=2300)
    first, second = view['document_evidence']
    assert len(json.dumps(view, ensure_ascii=False)) <= 2300 and original == before
    assert first['source_url_pointer'] == '/documents/0/url'
    assert first['text_pointer'] == '/documents/0/text'
    assert second['text_pointer'] == '/documents/1/observed_text'
    assert first['retained_link_count'] == 2 and first['links'][0] == {
        'url': exact_entry, 'json_pointer': '/documents/0/links/1/url',
        'label': '窓口 / Offre', 'label_pointer': '/documents/0/links/1/text',
    }
    assert second['title_pointer'] == '/documents/1/observed_title'
    windows = [row['text_windows'][0] for row in (first, second)]
    assert windows[1]['json_pointer'] == '/documents/1/observed_text'
    assert windows[0]['length'] < windows[0]['available_chars']
    assert view['document_evidence_coverage']['omissions_are_not_absence'] is True
    inspected = inspect_retained({'requests': [{'invocation_id': 'native', **{key: window[key] for key in (
        'json_pointer', 'offset', 'length')}} for window in windows] + [
        {'invocation_id': 'native', 'json_pointer': first['links'][0]['json_pointer']},
    ]}, [ToolResult('native', 'browser_read_pages', 'completed', original)])
    assert [window['content'] for window in inspected['windows']] == [*(w['value'] for w in windows), exact_entry]
    assert compact_native_document_evidence({**original, 'items': [{'title': 'Existing structured row'}]}) is None


def test_rendered_text_locator_distinguishes_full_capture_from_record_excerpt():
    from nullion.source_context_projection import (
        compact_native_document_evidence, compact_native_page_history, native_single_page_snapshot,
    )

    body = '公式記録。' * 750
    for selector, total in ((None, len(body)), ('#results', len(body) + 400)):
        document = {'url': 'https://example.test/record', 'text': body, 'observed_text': '概要', 'links': [],
                    'selector': selector, 'atomic_text_capture': True, 'text_length': total,
                    'truncated': total > len(body), 'captured_at': 100.0}
        output = {'result_kind': 'browser_page_collection', 'documents': [document],
                  'pages': [{'page_url': document['url'], 'status': 'completed', 'read_kind': 'text'}],
                  'source_record_collections': [{'path': ['documents']}]}
        view = compact_native_document_evidence(output, max_chars=2300)
        row, = view['document_evidence']
        assert row['text_pointer'] == '/documents/0/observed_text'
        assert row['rendered_text'] == {'json_pointer': '/documents/0/text', 'selector': selector or 'body',
                                        'captured_chars': len(body), 'total_chars': total}
        history = compact_native_page_history(output, max_chars=1600)
        record, = history['documents']
        assert record['truncated'] is (total > len(body))
        assert record['history_projection']['text_truncated'] is True
        assert (native_single_page_snapshot(output) is not None) is (total == len(body))
        # Supply the native timestamp too so only content completeness gates the saved preview.
        record['captured_at'] = document['captured_at']
        assert native_single_page_snapshot(history) is None
        assert native_single_page_snapshot({**output, 'documents': [
            {**document, 'reused_from': {'invocation_id': 'original', 'document_index': 0}},
        ]}) is None


def test_native_document_projection_reaches_past_navigation_into_middle_and_tail():
    from nullion.source_context_projection import compact_native_document_evidence

    middle = '\n受付可能 14:20 / 27,50 €\n'
    tail = '\nDimanche / 18,25 €'
    text = ('メニュー項目 ' * 600) + middle + ('選択肢情報 ' * 700) + tail
    links = [{'url': f'https://example.test/portal/{index}', 'text': f'区分 {index}'} for index in range(150)]
    exact = 'https://example.test/inscription?day=2&zone=est#entrée'
    links[147] = {'url': exact, 'text': '受付可能', 'heading_link': True}
    output = {'result_kind': 'browser_page_collection', 'documents': [
        {'url': 'https://example.test/portal', 'text': text, 'links': links},
    ]}
    view = compact_native_document_evidence(output, max_chars=4500)
    document = view['document_evidence'][0]
    assert len(json.dumps(view, ensure_ascii=False)) <= 4500
    starts = [window['offset'] for window in document['text_windows']]
    assert len(starts) == 3 and starts[0] == 0 and starts[1] > 3000 and starts[2] > 7000
    for window in document['text_windows']:
        assert window['value'] == text[window['offset']:window['offset'] + window['length']]
    assert middle in document['text_windows'][1]['value'] and tail in document['text_windows'][-1]['value']
    assert document['links'][0]['json_pointer'] != '/documents/0/links/0/url'
    assert any(link['url'] == exact and link['json_pointer'] == '/documents/0/links/147/url'
               for link in document['links'])


def test_adaptive_capture_view_keeps_raw_visible_text_separate_from_accepted_observations():
    from nullion.source_observation_contract import compact_source_observations

    original = {'result_kind': 'source_observations', 'report_status': 'blocked', 'goal_status': 'blocked',
                'observations': [], 'captured_documents': [
        {'source_url': 'https://example.test/verified', 'visible_text_verified': True,
         'main_document_text': '週末 19:30', 'controls': [{'value': 'internal control state'}]},
        {'source_url': 'https://example.test/preview', 'visible_text_verified': False,
         'main_document_text': 'Unverified capture fallback'},
    ]}
    model = compact_source_observations(original, max_chars=2400)
    assert model['goal_status'] == 'blocked' and model['observations'] == []
    assert model['document_evidence'][0]['text_windows'] == [{
        'json_pointer': '/captured_documents/0/main_document_text', 'offset': 0,
        'length': 8, 'value': '週末 19:30', 'available_chars': 8,
    }]
    assert model['document_evidence_coverage']['shown_documents'] == 1
    assert 'internal control state' not in json.dumps(model) and 'Unverified capture fallback' not in json.dumps(model)
    assert compact_source_observations(model, max_chars=2000)['document_evidence'] == model['document_evidence']
    history = compact_source_observations(original, max_chars=2400, retain_result_page=True)
    assert 'document_evidence' not in history and history['captured_document_count'] == 2


@pytest.mark.parametrize('timestamps, expected_index', [((90, 110), 1), ((110, 90), 0), ((None, None), 1)])
def test_adaptive_document_projection_keeps_latest_capture_at_its_original_pointer(timestamps, expected_index):
    from nullion.source_context_projection import compact_native_document_evidence

    documents = [{'source_url': 'https://example.test/calendar', 'visible_text_verified': True,
                  'main_document_text': label, 'captured_at': captured_at}
                 for label, captured_at in zip(('朝 9:30', '昼 14:20'), timestamps)]
    view = compact_native_document_evidence({
        'result_kind': 'source_observations', 'observations': [], 'captured_documents': documents,
    })

    assert view['document_evidence_coverage']['captured_documents'] == 2
    assert view['document_evidence_coverage']['shown_documents'] == 1
    window = view['document_evidence'][0]['text_windows'][0]
    assert window['json_pointer'] == f'/captured_documents/{expected_index}/main_document_text'
    assert window['value'] == documents[expected_index]['main_document_text']


def test_mail_projection_preserves_exact_body_evidence_and_retained_identity():
    from nullion.source_context_projection import compact_email_message

    body = 'Póliza: 2027-02-07, 73 USD. ' + '追加項目 ' * 2500
    output = {'id': 'mail-73', 'evidence_scope': {'kind': 'email_message'}, 'message': {
        'id': 'mail-73', 'date': '2026-11-23T08:00:00Z', 'subject': 'Renewal',
        'body': 'Short provider preview', 'body_payload': body, 'body_is_preview': True,
        'links': [{'href': 'https://example.test/' + 'c' * 2000}],
    }}
    view, omitted = compact_email_message(output, max_chars=1500)
    message = view['message']
    assert view['id'] == message['id'] == 'mail-73'
    assert message['date'] == output['message']['date']
    assert message['body_is_preview'] and message['body_truncated']
    assert message['body_payload'].startswith('Póliza: 2027-02-07, 73 USD.')
    assert body.startswith(message['body_payload']) and message['original_body_chars'] == len(body)
    assert ['message', 'body_payload'] in omitted and ['message', 'links'] in omitted
    assert len(json.dumps(view, ensure_ascii=False)) <= 1500
    assert output['message']['body_payload'] == body


@pytest.mark.parametrize('filler', ['日', '\n', '\x01', '"'])
def test_mail_prefix_uses_available_serialized_space(filler):
    from nullion.source_context_projection import compact_email_message

    body = filler * 2000
    output = {'id': 'mail-73', 'evidence_scope': {'kind': 'email_message'}, 'message': {'body': body}}
    max_chars = 800
    view, omitted = compact_email_message(output, max_chars=max_chars)
    prefix = view['message']['body']

    assert body.startswith(prefix) and prefix
    assert len(json.dumps(view, ensure_ascii=False)) <= max_chars
    view['message']['body'] = body[:len(prefix) + 1]
    assert len(json.dumps(view, ensure_ascii=False)) > max_chars
    assert ['message', 'body'] in omitted
    assert output['message']['body'] == body


@pytest.mark.parametrize('original_chars', [None, 4000])
def test_mail_projection_keeps_prior_incompleteness_when_a_retained_prefix_fits(original_chars):
    from nullion.source_context_projection import compact_email_message

    output = {'id': 'mail-73', 'evidence_scope': {'kind': 'email_message'}, 'message': {
        'id': 'mail-73', 'body': 'Only this prefix is available.', 'body_truncated': True,
        'body_payload': {'not': 'a text body'}, 'links': ['https://example.test/' + 'c' * 2000],
        **({'original_body_chars': original_chars} if original_chars is not None else {}),
    }}
    view, omitted = compact_email_message(output, max_chars=1500)
    assert view['message']['body'] == output['message']['body']
    assert view['message']['body_truncated'] is True
    assert view['message'].get('original_body_chars') == original_chars
    assert ['message', 'body'] in omitted and ['message', 'body_payload'] in omitted


def test_small_mail_views_exclude_unsanitized_provider_metadata_and_keep_exact_payload_pointer():
    from nullion.code_mode import _default_observations
    from nullion.tools import ToolResult

    source = ToolResult('owned-mail', 'email_read', 'completed', {
        'id': 'mail-73', 'evidence_scope': {'kind': 'email_message'}, 'message': {
            'id': 'mail-73', 'body': 'Secondary preview', 'body_payload': '', 'body_truncated': True,
            'original_body_chars': 4000, 'attachments': [{'blob': b'fixture payload'}],
            'headers': {'internal': 'optional header'},
        },
    })
    observation = _default_observations([source], max_chars=16000)['observations'][0]
    assert observation['output']['message'] == {'id': 'mail-73', 'body_payload': '',
        'body_truncated': True, 'original_body_chars': 4000}
    assert ['message', 'headers'] in observation['omitted_paths']
    assert ['message', 'attachments'] in observation['omitted_paths']
    assert observation['inspection_request']['json_pointer'] == '/message/body_payload'
