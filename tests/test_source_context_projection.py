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
    from nullion.agent_turn.context import _tool_result_message_payload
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
    from nullion.agent_turn.context import _tool_result_message_payload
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
    from nullion.agent_turn.context import _tool_result_message_payload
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

    documents = [{'source_id': 0, 'source_url': 'https://example.test/calendar', 'visible_text_verified': True,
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


def test_bounded_itemized_projection_preserves_a_data_row_across_multiple_wide_tables():
    from nullion.source_context_projection import compact_native_document_evidence

    columns = ['題名', '公開日', '内容']
    documents = []
    for index in range(5):
        table = '\t'.join(columns) + f'\n作品{index}\t12月1日\t' + '作品についての解説。' * 30
        documents.append({'url': f'https://example.test/catalog/{index}', 'document_title': '上映案内' * 34,
                          'text': '案内欄' * 260, 'table_text': table,
                          'table_headers': [{'offset': 0, 'columns': columns}]})
    output = {'result_kind': 'browser_page_collection', 'documents': documents}
    budget = 2800
    view = compact_native_document_evidence(output, max_chars=budget, prefer_table_records=True)
    table_windows = [window for document in view['document_evidence'] for window in document['text_windows']
                     if window['json_pointer'].endswith('/table_text')]
    assert table_windows and all('12月1日' in window['value'] for window in table_windows)
    assert table_windows[0]['value'] == documents[0]['table_text']
    assert len(json.dumps(view, ensure_ascii=False)) <= budget


@pytest.mark.parametrize(('properties', 'is_article'), [
    ([('og:type', 'article')], True),
    ([('og:type', 'website'), ('og:title', '記事')], False),
    ([('og:type', 'article'), ('og:type', 'product')], False),
])
def test_publisher_article_type_requires_unambiguous_open_graph_metadata(properties, is_article):
    from nullion.html_source_reads import publisher_open_graph

    markup = ''.join(f'<meta property="{key}" content="{content}">' for key, content in properties)
    assert publisher_open_graph(markup) == (is_article, None)
    label = '<meta property="og:site_name" content="文化新聞">'
    assert publisher_open_graph(markup + label) == (is_article, '文化新聞')
    assert publisher_open_graph(markup + label + label.replace('文化新聞', '別紙')) == (is_article, None)


@pytest.mark.parametrize("owner", ["#webpage", "https://other.test/"])
def test_blog_post_role_follows_publisher_page_identity(owner):
    import json
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    url = "https://example.test/guide"
    post = {"@context": "https://schema.org", "@type": "BlogPosting", "@id": "#post",
            "name": "工房の比較", "mainEntityOfPage": {"@id": owner}}
    markup = f'<script type="application/ld+json">{json.dumps(post)}</script>'
    _, _, subject, role, _ = captured_page_evidence([markup], url)
    assert subject is None
    assert role == ("publisher_article" if owner == "#webpage" else None)


def test_structured_metadata_binds_title_and_address_to_the_page_subject():
    import json

    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    url = 'https://example.test/store/1'
    entities = {'@context': 'https://schema.org', '@graph': [
        {'@id': url, '@type': 'WebPage', 'mainEntity': {'@id': '#store'}},
        {'@id': '#store', '@type': 'LocalBusiness', 'name': '朝の店',
         'address': {'@type': 'PostalAddress', 'streetAddress': '桜通り24番地', 'addressLocality': '東京'}},
        {'@id': '#different-store', '@type': 'LocalBusiness', 'name': '別のお店',
         'address': {'@type': 'PostalAddress', 'streetAddress': '松通り87番地'}},
    ]}
    markup = f'<script type="application/ld+json">{json.dumps(entities, ensure_ascii=False)}</script>'
    fields, _, subject, role, _ = captured_page_evidence([markup], url)
    assert role is None
    assert subject == url + '#store'
    assert {field['label']: field['value'] for field in fields} == {
        'Name': '朝の店', 'Address': '桜通り24番地, 東京',
    }


def test_itemized_projection_keeps_observed_details_alongside_tables():
    from nullion.source_context_projection import compact_native_document_evidence

    documents = [{
        'url': f'https://example.test/item/{index}',
        'observed_title': f'機種 {index}',
        'observed_text': f'機種 {index}\n評価 4.2、価格 {200 + index} USD、印刷とスキャン対応。\n',
        'text': 'ページ案内',
        'table_text': '色\t用紙\n黒\tA4',
        'table_headers': [{'offset': 0, 'columns': ['色', '用紙']}],
    } for index in range(5)]
    budget = 5200
    view = compact_native_document_evidence(
        {'result_kind': 'browser_page_collection', 'documents': documents},
        max_chars=budget, prefer_table_records=True,
    )
    assert len(json.dumps(view, ensure_ascii=False)) <= budget
    assert len(view['document_evidence']) == len(documents)
    for index, (source, projected) in enumerate(zip(documents, view['document_evidence'], strict=True)):
        windows = projected['text_windows']
        assert any(window['json_pointer'] == f'/documents/{index}/table_text' for window in windows)
        detail, = [window for window in windows if window['json_pointer'] == f'/documents/{index}/observed_text']
        start, length = detail['offset'], detail['length']
        assert detail['value'] == source['observed_text'][start:start + length]
        assert f'{200 + index} USD' in detail['value']


def test_observed_detail_does_not_displace_a_wide_table_row():
    from nullion.source_context_projection import compact_native_document_evidence

    body = '列 A\t列 B\n項目\t' + '資料' * 1360
    document = {
        'url': 'https://example.test/report',
        'observed_title': '比較一覧',
        'observed_text': '比較一覧\n四半期の比較です。',
        'text': '比較一覧',
        'table_text': body,
        'table_headers': [{'offset': 0, 'columns': ['列 A', '列 B']}],
    }
    view = compact_native_document_evidence(
        {'result_kind': 'browser_page_collection', 'documents': [document]},
        max_chars=5200, prefer_table_records=True,
    )
    row, = view['document_evidence']
    assert {window['json_pointer']: window['value'] for window in row['text_windows']} == {
        '/documents/0/table_text': body,
        '/documents/0/observed_text': document['observed_text'].rstrip(),
    }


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


def test_item_page_projection_keeps_synopsis_after_parenthesized_title_metadata():
    from nullion.source_context_projection import compact_native_document_evidence

    title = '遠い街の記録'
    synopsis = '地方紙の記者たちが、住民から預かった記録をもとに町の歴史をたどる。'
    controls = '出演者一覧 作品情報 配信先 視聴者レビュー\n' * 8
    text = ('サイトの案内とメニュー。\n' * 52) + f'{title}\n{controls}{synopsis}\n' + ('関連項目のお知らせ。\n' * 390)
    url = 'https://example.test/title'
    output = {'result_kind': 'browser_page_collection', 'documents': [{
        'url': url, 'document_title': f'{title} (2026) | 作品案内', 'text': text,
        'atomic_text_capture': True, 'truncated': False, 'text_length': len(text),
    }]}
    view = compact_native_document_evidence(output, max_chars=1400, prefer_complete_text=True)
    windows = view['document_evidence'][0]['text_windows']
    passage = next(window for window in windows if synopsis in window['value'])
    assert passage['offset'] == text.index(title)
    assert text[passage['offset']:passage['offset'] + passage['length']] == passage['value']


def test_rendered_read_projects_original_receipt_pointers():
    from nullion.source_context_projection import compact_native_document_evidence

    url = 'https://museum.test/billets'
    text = 'Les billets sont gratuits après 18 heures.'
    output = {'result_kind': 'browser_rendered_text', 'page_url': url, 'text': text, 'length': len(text),
              'document_title': 'La galerie', 'link_coverage': {'scope_found': True},
              'record': {'url': url, 'text': text}}
    (document,) = compact_native_document_evidence(output)['document_evidence']
    assert document['source_url_pointer'] == '/page_url'
    assert document['title_pointer'] == '/document_title'
    (window,) = document['text_windows']
    assert window['json_pointer'] == '/text'
    assert window['value'] == text
    assert compact_native_document_evidence({**output, 'record': {'url': 'https://other.test', 'text': text}}) is None
    assert compact_native_document_evidence({**output, 'length': len(text) - 1}) is None
    assert compact_native_document_evidence({**output, 'rows': [{'text': text}]}) is None


def test_document_projection_keeps_complete_lead_when_heading_starts_capture():
    from nullion.source_context_projection import compact_native_document_evidence

    title = 'La chronique des archives'
    lead = (f'{title}, un film restauré par les membres de la cinémathèque et présenté avec de nouveaux entretiens, '
            'sera diffusé le 22 janvier (8:00 p.m. ET) sur le service Rivage.')
    synopsis = ('Le film suit des archivistes qui recueillent les témoignages des habitants et qui restaurent '
                'des images oubliées pour raconter une histoire longtemps absente de la mémoire publique.')
    text = f'{title}\nCommuniqué\n\n{lead}\n\n{synopsis}\n\n' + 'Les archives donnent accès aux collections. ' * 80
    output = {'result_kind': 'browser_page_collection', 'documents': [{
        'url': 'https://press.test/archives', 'primary_heading': title, 'observed_text': text,
        'text': text, 'text_length': len(text), 'atomic_text_capture': True, 'truncated': False,
    }]}
    view = compact_native_document_evidence(output, max_chars=1700, prefer_complete_text=True,
                                            focus_terms={'diffusé', 'service'})
    (document,) = view['document_evidence']
    evidence = next(window for window in document['text_windows'] if lead in window['value'])
    assert evidence['json_pointer'] == '/documents/0/observed_text'
    assert text[evidence['offset']:evidence['offset'] + evidence['length']] == evidence['value']
    assert any(synopsis in window['value'] for window in document['text_windows'])
    assert len(json.dumps(view, ensure_ascii=False)) <= 1700



def test_assigned_source_prose_keeps_its_lead_and_a_ranked_passage():
    from nullion.source_context_projection import compact_native_document_evidence

    url = 'https://archive.test/elise'
    title = 'Élise Marchand'
    lead = "Élise Marchand a conçu le premier observatoire municipal de la région."
    ranked = "Les inventaires historiques analysent la contribution des comités locaux lors de la rénovation."
    text = ('Accès à la bibliothèque et au catalogue.\n' * 15
            + f'{title}\n\n{lead} ' + 'Les collections sont disponibles à la bibliothèque. ' * 70
            + f'\n\n{ranked}\n\n' + 'La salle de consultation a déménagé en 2019. ' * 40)
    output = {'result_kind': 'browser_page_collection', 'documents': [{
        'url': url, 'document_title': f'{title} - Archives municipales', 'text': text,
        'text_length': len(text), 'atomic_text_capture': True, 'truncated': False
    }]}
    limit = 2400
    view = compact_native_document_evidence(output, max_chars=limit, prefer_complete_text=True,
                                            prose_pointers={'/documents/0'}, lead_prose_urls={url}, focus_terms={'contribution'})
    windows = view['document_evidence'][0]['text_windows']
    assert any(lead in window['value'] for window in windows)
    assert any(ranked in window['value'] for window in windows)
    assert all(text[window['offset']:window['offset'] + window['length']] == window['value'] for window in windows)
    assert len(json.dumps(view, ensure_ascii=False)) <= limit


def test_observed_item_keeps_identity_nearby_details_when_later_text_matches_focus():
    from nullion.source_context_projection import compact_native_document_evidence

    title = "Impresora de tinta X7"
    rating = "4.1 out of 5 stars (1,299)"
    observed = f"Store navigation\n{title}\n{rating}\n" + (
        "Funciones. Imprime etiquetas, fotografías y documentos para todo tipo de usos.\n" * 16)
    url = "https://seller.test/items/x7"
    view = compact_native_document_evidence({
        "result_kind": "browser_page_collection",
        "documents": [{"url": url, "observed_text": observed, "observed_title": title}],
    }, max_chars=950, focus_terms={"fotografías", "documentos"}, prefer_table_records=True,
        prefer_complete_text=True,
        prioritize_same_page_labels=True)
    page, = view["document_evidence"]
    assert page["title"] == title
    assert any(rating in window["value"] for window in page["text_windows"]), page["text_windows"]
    assert any("fotografías" in window["value"] for window in page["text_windows"])
    assert len(json.dumps(view, ensure_ascii=False)) <= 950


def test_shortlist_projection_keeps_locality_from_the_start_of_a_focused_page():
    from nullion.source_context_projection import compact_native_document_evidence

    url = 'https://directory.test/cafe'
    address = '42 avenue du Quai, Montréal, Québec'
    text = ('Navigation\nMaison du Quai\n' + address + '\nCommander\n'
            + ('Café et pâtisseries. Horaire du service disponible en ligne. ' * 120))
    output = {'result_kind': 'browser_page_collection', 'documents': [{
        'url': url, 'document_title': 'Réserver | Maison du Quai', 'text': text,
        'text_length': len(text), 'atomic_text_capture': True, 'truncated': False,
    }]}
    limit = 850
    view = compact_native_document_evidence(output, max_chars=limit, prefer_complete_text=True, include_guidance=False,
        prose_pointers={'/documents/0'}, lead_prose_urls={url}, focus_terms={'horaire'}, prefer_table_records=True)
    windows = view['document_evidence'][0]['text_windows']
    assert any(address in window['value'] for window in windows)
    assert all(text[window['offset']:window['offset'] + window['length']] == window['value'] for window in windows)
    assert len(json.dumps(view, ensure_ascii=False)) <= limit


def test_single_native_heading_locates_body_without_promoting_a_page_identity():
    from nullion.source_context_projection import compact_native_document_evidence, native_unique_primary_heading

    url = 'https://example.test/lieu'
    heading = 'Maison des arts'
    details = '9 rue du Centre'
    text = 'Accueil\nBoutique\nContact\n' + heading + '\n' + details + '\n' + 'Programme annuel.\n' * 240
    doc = {'url': url, 'document_title': 'Programme culturel', 'text': text, 'text_length': len(text),
           'atomic_text_capture': True, 'truncated': False, 'headings': [{'level': 1, 'text': heading}],
           'heading_coverage': {'scope_found': True, 'truncated': False}}
    assert native_unique_primary_heading(doc) is None
    view = compact_native_document_evidence({'result_kind': 'browser_page_collection', 'documents': [doc]},
        max_chars=2000, prefer_complete_text=True, lead_prose_urls=(url,), prefer_table_records=True)
    first = view['document_evidence'][0]['text_windows'][0]
    assert first['value'].startswith(heading) and details in first['value']
    assert first['offset'] == text.index(heading)


@pytest.mark.parametrize('same_page', [True, False])
def test_captured_collection_requires_its_own_page_identity(same_page):
    import asyncio
    from nullion.plugins.browser_plugin.browser_reads import _structured_page_evidence

    url = 'https://example.test/商品'
    record = {'@context': 'https://schema.org', '@type': 'CollectionPage',
              '@id': url if same_page else url + '/other'}
    markup = f'<script type="application/ld+json">{json.dumps(record)}</script>'
    metadata = asyncio.run(_structured_page_evidence({'url': url, 'metadata_markup': [markup]}, url))
    assert bool(metadata.get('publisher_collection')) is same_page


@pytest.mark.parametrize('variant', ['plain', 'mixed', 'truncated', 'collection', 'observed', 'no-body', 'unlabelled-pair'])
def test_row_header_table_keeps_independent_records_and_incomplete_captures(variant):
    from nullion.source_context_projection import compact_native_document_evidence

    doc = {'url': 'https://example.test/detail', 'document_title': '書店',
           'table_text': '住所\t中央区三丁目\n電話\t010',
           'text': '書店\n住所 中央区三丁目\n電話 010\n月曜日休業',
           'table_headers': [{'offset': 0, 'columns': [], 'row_headers': True}]}
    if variant == 'unlabelled-pair':
        doc['table_headers'] = [{'offset': 0, 'columns': []}, {'offset': len(doc['table_text']) + 1, 'columns': []}]
        doc['table_text'] += '\n住所\t港区二丁目\n電話\t011'
        doc['text'] = '東店\n住所\t中央区三丁目\n電話\t010\n西店\n住所\t港区二丁目\n電話\t011'
    if variant == 'mixed':
        doc['table_headers'].append({'offset': len(doc['table_text']) + 1, 'columns': ['名', '番号']})
        doc['table_text'] += '\n名\t番号\n東\t24'
    if variant == 'truncated':
        doc.update(truncated=True, text='書店')
    if variant == 'collection':
        doc.update(publisher_collection=True)
    if variant == 'observed':
        doc.update(observed_text='書店 今月の予定')
    if variant == 'no-body':
        del doc['text']
    view = compact_native_document_evidence({'result_kind': 'browser_page_collection', 'documents': [doc]},
                                            prefer_table_records=True)
    windows = view['document_evidence'][0]['text_windows']
    expected = '/documents/0/text' if variant in {'plain', 'unlabelled-pair'} else '/documents/0/table_text'
    assert any(window['json_pointer'] == expected and '中央区三丁目' in window['value'] for window in windows)


@pytest.mark.parametrize('nested', [False, True])
def test_anonymous_product_owns_its_name_even_inside_a_page(nested):
    import json
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    url = 'https://example.test/item/5'
    product = {'@type': 'Product', 'name': '作品５', 'url': url, 'aggregateRating': {'ratingValue': 4}}
    record = ({'@type': 'WebPage', '@id': url, 'url': url, 'name': '店舗', 'mainEntity': product}
              if nested else {**product, 'mainEntityOfPage': url})
    record['@context'] = 'https://schema.org'
    markup = f'<script type="application/ld+json">{json.dumps(record)}</script>'
    fields, _, subject, role, _ = captured_page_evidence([markup], url)
    assert role is None and subject == url
    assert {field['label']: field['value'] for field in fields} == {'Name': '作品５', 'Aggregate rating': '4'}


@pytest.mark.parametrize('case', ['different_variant', 'multiple', 'aggregate'])
def test_product_offer_is_specific_to_the_selected_record(case):
    import json
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    url = 'https://example.test/item?id=5'
    offer = {'@type': 'Offer', 'url': url, 'price': '20', 'priceCurrency': 'USD',
             'availability': 'https://schema.org/InStock'}
    offers = {'different_variant': {**offer, 'url': '?id=6'},
              'multiple': [offer, {**offer, 'price': '30'}],
              'aggregate': {**offer, '@type': 'AggregateOffer'}}[case]
    product = {'@context': 'https://schema.org', '@type': 'Product',
               'name': '作品５', 'url': url, 'offers': offers}
    markup = f'<script type="application/ld+json">{json.dumps(product)}</script>'
    fields, _, subject, _, _ = captured_page_evidence([markup], url)
    assert subject == url
    assert fields == [{'label': 'Name', 'value': '作品５'}]


@pytest.mark.parametrize('selection, expected', [('a', '青'), ('b', '白'), ('c', None)])
@pytest.mark.parametrize('named', [False, True])
def test_product_variant_retains_the_exact_offer_url(selection, expected, named):
    import json
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    url = 'https://example.test/item'
    record = {'@context': 'https://schema.org', '@type': 'ProductGroup', 'url': url, '@id': url,
              'name': '絵の具', 'hasVariant': [
                  {'@type': 'Product', 'name': name, **({'@id': url + '#' + key} if named else {}), 'offers': {'@type': 'offer' if named else 'Offer', 'url': url + '?id=' + key,
                             'availability': {'@id': 'https://schema.org/' + ('InStock' if key == 'a' else 'OutOfStock')}}}
                  for key, name in [('a', '青'), ('b', '白')]]}
    markup = f'<script type="application/ld+json">{json.dumps(record)}</script>'
    destination = url + '?id=' + selection
    fields, _, subject, _, _ = captured_page_evidence([markup], destination)
    expected_id = url + '#' + selection if named else destination
    assert subject == (expected_id if expected else None)
    assert {field['label']: field['value'] for field in fields}.get('Name') == expected
    assert {field['label']: field['value'] for field in fields}.get('Availability') == {
        'a': 'InStock', 'b': 'OutOfStock'}.get(selection)


def test_listing_candidates_keep_original_link_ids_before_navigation():
    from nullion.source_context_projection import compact_native_document_evidence

    links = [{'url': f'https://example.test/nav/{i}', 'text': str(i)} for i in range(200)]
    links[18].update(text='劇場のお知らせ', listing_candidate=True)
    links[95].update(text='نشرة الأخبار', listing_candidate=True)
    output = {'result_kind': 'browser_page_collection', 'documents': [{
        'url': 'https://example.test/', 'listing_candidate_capture': True,
        'text': '案内' * 2000, 'links': links}]}
    view = compact_native_document_evidence(output, max_chars=3200, include_guidance=False)
    chosen = view['document_evidence'][0]['links']
    assert [row['label_pointer'] for row in chosen[:2]] == [
        '/documents/0/links/18/text', '/documents/0/links/95/text']
    assert [row['label'] for row in chosen[:2]] == ['劇場のお知らせ', 'نشرة الأخبار']


@pytest.mark.parametrize('case', ['exact', 'relative', 'fragment', 'other', 'conflict', 'article', 'collection'])
def test_product_subject_uses_expanded_page_id_without_duplicate_url(case):
    import json
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    url = 'https://example.test/items/5'
    identity = {'relative': '/items/5', 'fragment': '#variation', 'other': '/items/6'}.get(case, url)
    product = {'@type': 'Product', '@id': identity, 'name': '鉛筆セット', 'sku': 'X-5'}
    if case == 'conflict':
        product['url'] = '/items/6'
    graph = [product]
    if case in ('article', 'collection'):
        graph.append({'@type': 'Article' if case == 'article' else 'CollectionPage', '@id': url})
    record = {'@context': 'https://schema.org', '@graph': graph}
    markup = f'<script type="application/ld+json">{json.dumps(record)}</script>'
    fields, _, subject, _, _ = captured_page_evidence([markup], url)
    if case in ('exact', 'relative'):
        assert subject == url
        assert {f['label']: f['value'] for f in fields} == {'Name': '鉛筆セット', 'SKU': 'X-5'}
    else:
        assert subject is None


@pytest.mark.parametrize('case', ['business', 'organization', 'website', 'other', 'listing', 'ambiguous', 'subpage', 'query'])
def test_homepage_structured_owner_requires_unique_matching_root(case):
    import json
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    root = 'https://example.test'
    url = root + {'subpage': '/shops', 'query': '/?q=a'}.get(case, '/')
    business = {'@type': 'LocalBusiness', 'name': '喫茶店', 'url': root}
    records = [business]
    if case == 'organization':
        business.update({'@id': root + '/#org', '@type': 'Organization'})
        records.append({'@type': 'WebSite', 'name': '公式サイト', 'url': root})
    if case == 'website':
        business['@type'] = 'WebSite'
    if case == 'other':
        business['url'] = 'https://other.test/'
    if case == 'listing':
        records.append({'@type': 'CollectionPage', 'url': url})
    if case == 'ambiguous':
        records.append({**business, 'name': '別の店'})
    markup = json.dumps({'@context': 'https://schema.org', '@graph': records})
    fields, _, subject, _, _ = captured_page_evidence([f'<script type="application/ld+json">{markup}</script>'], url)
    if case in ('business', 'organization', 'website'):
        assert subject == business.get('@id', url)
        assert fields == [{'label': 'Name', 'value': '喫茶店'}]
    else:
        assert subject is None


def test_complete_page_that_fits_keeps_late_detail_without_growing_packet():
    from nullion.source_context_projection import compact_native_document_evidence

    text = "書店の情報。\n" * 290 + "所在地　東京都千代田区丸の内一丁目\n" + "関連情報。\n" * 30
    assert 2000 < len(text) < 2500
    output = {'result_kind': 'browser_page_collection', 'documents': [{
        'url': 'https://example.test/bookstore', 'text': text,
        'text_length': len(text), 'atomic_text_capture': True, 'truncated': False,
    }]}
    for limit in (4000, 1400):
        view = compact_native_document_evidence(output, max_chars=limit, prefer_complete_text=True,
                                                include_guidance=False)
        assert len(json.dumps(view, ensure_ascii=False)) <= limit
        windows = view['document_evidence'][0]['text_windows']
        assert windows
        if limit > len(text):
            assert [w['value'] for w in windows] == [text]
        assert all(text[w['offset']:w['offset'] + w['length']] == w['value'] for w in windows)


@pytest.mark.parametrize('kind', ['Restaurant', 'BookStore', 'LocalBusiness'])
@pytest.mark.parametrize('binding', ['url', 'main', 'anonymous', 'other', 'ambiguous', 'collection', 'article'])
def test_branch_details_stay_with_one_publisher_subject(kind, binding):
    import json
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    url = 'https://example.test/shops/2'
    shop = {'@type': kind, '@id': '#shop', 'name': '東店', 'telephone': '+81 3 1234 5678',
            'address': {'@id': '#place'}, 'url': url}
    graph = [shop, {'@id': '#place', '@type': 'PostalAddress', 'streetAddress': '東通り２', 'addressLocality': '東京'},
             {'@type': kind, '@id': '#west', 'name': '西店', 'address': '西通り', 'url': '/shops/3'}]
    if binding == 'main':
        shop.pop('url')
        graph.append({'@type': 'WebPage', '@id': url, 'mainEntity': {'@id': '#shop'}})
    if binding == 'anonymous':
        shop.pop('@id')
    if binding == 'other':
        shop['url'] = '/shops/1'
    if binding == 'ambiguous':
        graph[-1]['url'] = url
    if binding in ('article', 'collection'):
        graph.append({'@type': 'Article' if binding == 'article' else 'CollectionPage', '@id': url})
    data = json.dumps({'@context': 'https://schema.org', '@graph': graph})
    fields, _, subject, _, _ = captured_page_evidence([f'<script type="application/ld+json">{data}</script>'], url)
    if binding in ('other', 'ambiguous', 'article', 'collection'):
        assert subject is None and not fields
    else:
        assert subject == (url if binding == 'anonymous' else url + '#shop')
        assert {f['label']: f['value'] for f in fields} == {
            'Name': '東店', 'Address': '東通り２, 東京', 'Phone': '+81 3 1234 5678'}


def test_named_product_retains_model_and_part_number_without_sibling_details():
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    markup = """<script type="application/ld+json">{"@context":"https://schema.org","@graph":[
        {"@type":"Product","@id":"#sku","url":"/p","name":"印刷機","model":"A-101","mpn":"CZ-1"},
        {"@type":"Product","@id":"#other","url":"/q","model":"A-102","mpn":"CZ-2"}]}</script>"""
    fields, _, subject, _, _ = captured_page_evidence([markup], 'https://example.test/p')
    assert subject == 'https://example.test/p#sku'
    assert {f['label']: f['value'] for f in fields} == {'Name': '印刷機', 'Model': 'A-101', 'MPN': 'CZ-1'}


@pytest.mark.parametrize('query, facts', [
    ('住所', ['住所 甲町一番地', '住所 乙町二番地', '住所 丙町三番地', '住所 丁町四番地']),
    ('tarif', ['Tarif adulte 10 €', 'Tarif enfant 3 €', 'Tarif famille 25 €', 'Tarif groupe 30 €']),
])
@pytest.mark.parametrize('explicit', [True, False])
def test_ranked_passages_keep_each_match_with_exact_offsets(query, facts, explicit):
    from nullion.plugins.browser_plugin.browser_research import rank_captured_document
    from nullion.source_context_projection import compact_native_document_evidence

    noise = 'その他。' * 750
    text = ('\n\n' + noise + '\n\n').join([noise, *facts, noise])
    doc = {'url': 'https://example.test/1', 'atomic_text_capture': True, 'text': text}
    if explicit:
        rank_captured_document(doc, query)
        assert len(doc['research_passage_offsets']) == len(facts)
    output = {'result_kind': 'browser_page_collection', 'documents': [doc]}
    view = compact_native_document_evidence(output, max_chars=2600, focus_terms={query}, include_guidance=False)
    windows = view['document_evidence'][0]['text_windows']
    for fact in facts:
        assert any(fact in row['value'] for row in windows)
    for row in windows:
        assert text[row['offset']:row['offset'] + row['length']] == row['value']
    assert len(json.dumps(view, ensure_ascii=False)) <= 2600


@pytest.mark.parametrize('container, bound', [('FAQPage', True), ('FAQPage', False), ('SearchResultsPage', True)])
@pytest.mark.parametrize('kind', ['Product', 'BookStore', 'Restaurant'])
def test_product_with_additional_structured_records(container, bound, kind):
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    url = 'https://shop.test/42'
    graph = [{'@type': kind, 'name': '製品 42', 'url': url if bound else url + '/other',
              **({'address': '桜町 42'} if kind != 'Product' else {})},
             {'@type': container, '@id': url + '#more', 'mainEntity': [
                 {'@type': 'Question', 'name': '重さは？'}, {'@type': 'Question', 'name': '寸法は？'}]}]
    markup = json.dumps({'@context': 'https://schema.org', '@graph': graph})
    _, _, subject, role, _ = captured_page_evidence([f'<script type="application/ld+json">{markup}</script>'], url)
    if bound and container == 'FAQPage':
        assert subject == url and role is None
    else:
        assert role == 'publisher_collection' and subject is None


@pytest.mark.parametrize('before,expected', [
    ('<h3 data-nullion-rendered="8時"></h3>', '8時 北区'),
    ('<h3 data-nullion-rendered="別"><a href="/other"></a></h3>', '北区'),
    ('<h3 data-nullion-rendered="前"></h3><p data-nullion-rendered="南区"></p>', '北区'),
    ('<h2 data-nullion-rendered="別"></h2>', '北区'),
])
def test_crawl4ai_keeps_local_subheading_without_borrowing_other_rows(before, expected):
    from nullion.plugins.browser_plugin.crawl4ai_records import listing_sections

    markup = f'<div>{before}<h2 data-nullion-rendered="北"></h2><p data-nullion-rendered="北区"></p></div>'
    rows = list(listing_sections(markup, 'https://example.test/'))
    assert rows[-1] == ('北', None, expected, False, None)


@pytest.mark.parametrize('outside', [('案内', ''), ('', '終了'), ('案内', '終了'), ('', '')])
def test_detail_panel_keeps_surrounding_page_evidence_once_with_original_offsets(outside):
    from nullion.source_context_projection import compact_native_document_evidence

    before, after = outside
    panel = '北口店\n開店 10時'
    doc = {'url': 'https://example.test/shop', 'observed_title': '北口店', 'observed_text': panel,
           'text': before + panel + after, 'atomic_text_capture': True}
    view = compact_native_document_evidence({'result_kind': 'browser_page_collection', 'documents': [doc]},
                                            max_chars=2000, prefer_complete_text=True, prefer_table_records=True)
    assert len(json.dumps(view, ensure_ascii=False)) <= 2000
    windows = view['document_evidence'][0]['text_windows']
    assert sorted(w['value'] for w in windows) == sorted(filter(None, [before, panel, after]))
    for w in windows:
        text = doc[w['json_pointer'].split('/')[-1]]
        assert text[w['offset']:w['offset'] + w['length']] == w['value']
        assert w['available_chars'] == len(text)


@pytest.mark.parametrize("variant", ["detail", "labelled", "collection", "unknown"])
def test_single_subject_panel_precedes_anonymous_comparison_columns(variant):
    from nullion.source_context_projection import compact_native_document_evidence

    url = "https://store.test/p/12"
    panel = "販売終了\n東山12\n自動両面対応"
    table = "在庫\tあり\tなし\n料金\t1200\t900"
    columns = ["機種", "東山12", "東山18"] if variant == "labelled" else []
    doc = dict(url=url, observed_title="東山12", observed_text=panel, atomic_text_capture=True,
               text=panel + "\n" + table, table_text="\t".join(columns) + "\n" + table if columns else table,
               table_headers=[dict(offset=0, columns=columns)], publisher_collection=variant == "collection")
    if variant != "unknown":
        doc["captured_subject_id"] = url + "#item"
    view = compact_native_document_evidence({"result_kind": "browser_page_collection", "documents": [doc]},
                                            prefer_table_records=True, max_chars=3000)
    windows = view["document_evidence"][0]["text_windows"]
    assert any(w["value"] == panel for w in windows)
    assert any(w["json_pointer"].endswith("/table_text") for w in windows) == (variant != "detail")


@pytest.mark.parametrize('key', ['gtin', 'gtin13', 'gtin14'])
def test_gtin_from_selected_product_is_scoped_and_normalized(key):
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    code = '00012345600012' if key == 'gtin14' else '0012345600012'
    markup = """<script type="application/ld+json">{"@context":"https://schema.org","@graph":[
        {"@type":"Product","@id":"#one","url":"/p","%s":"%s"},
        {"@type":"Product","@id":"#two","url":"/v","gtin14":"00012345600029"}]}</script>""" % (key, code)
    fields, *_ = captured_page_evidence([markup], 'https://example.test/p')
    assert fields == [{'label': 'GTIN', 'value': '00012345600012'}]


def test_compact_history_keeps_page_ownership_with_structured_fields():
    import json
    from nullion.source_context_projection import compact_native_page_history

    bundle = {'captured_subject_id': 'https://example.com/#shop', 'publisher_site_name': '朝の店',
              'structured_metadata': [{'label': 'Name', 'value': '朝の店'}]}
    output = {'result_kind': 'browser_page_collection', 'source_record_collections': [{'path': ['documents']}],
              'documents': [{'url': 'https://example.com/', 'links': [], 'text': '朝' * 8000, **bundle}]}
    for limit in (900, 2000):
        history = compact_native_page_history(output, max_chars=limit)
        assert len(json.dumps(history, ensure_ascii=False)) <= limit
        page, = history['documents']
        if limit == 2000 or 'structured_metadata' in page:
            assert all(page[key] == value for key, value in bundle.items())
            assert not set(bundle).intersection(page['history_projection']['omitted_fields'])
