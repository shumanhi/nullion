from copy import deepcopy
import json
import pytest


@pytest.mark.parametrize('surface',['chat','web','startup'])
@pytest.mark.parametrize('label',['照明 37','Lámpara 37'])
def test_native_page_history_keeps_facts_and_whole_links_with_explicit_omissions(surface,label):
    from nullion.chat_operator import _compact_tool_output_for_context
    from nullion.web_app import _compact_web_tool_output_for_context
    from nullion.startup_maintenance import _compact_tool_output
    url='https://source.example/item?opaque='+('A37'*60)+'&variant=blue'
    metadata = [{'label': '批評家による評価', 'value': '91 out of 100 from 24 reviews'}]
    output={'result_kind':'browser_page_collection','completed_pages':1,'requested_pages':1,
        'strategy':{'kind':'native_compound_browser_read','adaptive_browser_started':False},
        'browser_read_driver': 'stagehand',
        'documents':[{'url':'https://source.example/list','text':label+' 988\n'+'extra '*9000,
            'document_title': label, 'primary_heading': label + ' 988',
            'structured_metadata': metadata,
            'links':[{'url':url,'text':label},*[{'url':'https://source.example/item/'+str(i)+'?opaque='+'Q'*120,'text':'Item '+str(i)} for i in range(200)]]}],
        'source_record_collections':[{'path':['documents'],'identity_fields':['url'],'context_fields':['text','links']}]}
    before=deepcopy(output)
    compactors={'chat':_compact_tool_output_for_context,'web':_compact_web_tool_output_for_context,'startup':_compact_tool_output}
    compact=compactors[surface]('browser_read_pages',output)
    assert compact['strategy']==output['strategy']
    assert compact['browser_read_driver'] == 'stagehand'
    doc=compact['documents'][0]
    assert doc['structured_metadata'] == metadata
    assert 'structured_metadata' not in doc['history_projection']['omitted_fields']
    assert doc['document_title'] == label and doc['primary_heading'] == label + ' 988'
    assert label+' 988' in doc['text'] and doc['links'][0]=={'url':url,'text':label}
    assert doc['history_projection']['text_truncated'] is True
    assert doc['history_projection']['omitted_link_count']==201-len(doc['links'])>0
    assert compact['history_projection']['omissions_are_not_absence'] is True
    assert len(json.dumps(compact,ensure_ascii=False))<=12000
    assert compactors[surface]('browser_read_pages',compact)==compact
    assert output==before


def test_native_history_projection_does_not_drop_mixed_structured_rows():
    from nullion.source_context_projection import compact_native_page_history
    assert compact_native_page_history({'result_kind':'browser_page_collection','items':[{'id':'opaque'}]},max_chars=100) is None


def test_projected_browser_listing_preserves_exact_links_when_text_is_sampled():
    from nullion.source_context_projection import browser_listing_records, compact_native_page_history

    url = 'https://source.example/rooms'
    link = {'url': url + '/east', 'text': '部屋 東', 'listing_model_item': True, 'listing_content_link': True}
    author = {'url': url + '/author', 'text': '著者', 'listing_content_link': True, 'listing_heading_link': True}
    extraction = {'status': 'completed', 'matched_links': 1, 'elapsed_ms': 21}
    document = {'url': url, 'text': '案内 ' * 4000 + '部屋 東\n著者', 'atomic_text_capture': True,
                'links': [link, author], 'listing_extraction': extraction}
    data = {'result_kind': 'browser_page_collection', 'documents': [document],
            'browser_listing_extractions': [extraction],
            'source_record_collections': [{'path': ['documents'], 'identity_fields': ['url']}]}
    compact = compact_native_page_history(data, max_chars=3000)
    assert compact['browser_listing_extractions'] == [extraction]
    assert compact['documents'][0]['links'][0] == link
    assert browser_listing_records(compact['documents'][0]) == ((0, link['url'], '部屋 東', ('部屋 東',)),)


def test_partial_native_page_history_preserves_failure_and_exact_url():
    from nullion.source_context_projection import compact_native_page_history
    output={'result_kind':'browser_page_collection','completed_pages':1,'requested_pages':2,
        'documents':[{'url':'https://source.example/ok?opaque=A37','text':'観測 '*9000,'links':[]}],
        'pages':[{'status':'completed','page_url':'https://source.example/ok?opaque=A37'},
            {'status':'failed','requested_url':'https://source.example/missing?opaque=Q73',
                'failure_reason':'source_unavailable','requires_user_choice':True}],
        'source_record_collections':[{'path':['documents'],'identity_fields':['url']}]}
    compact=compact_native_page_history(output,max_chars=4000)
    assert compact['completed_pages']==1 and compact['requested_pages']==2
    assert compact['pages']==output['pages']
    assert compact['documents'][0]['url']==output['documents'][0]['url']


def test_code_mode_page_projection_prioritizes_later_observed_text_over_extra_links():
    from nullion.code_mode import _compact_source_values

    document = {'url': 'https://source.example/program', 'text': '案内 ' * 1400 + '11/29/26 2:00 PM',
                'truncated': False, 'selector': 'main', 'atomic_text_capture': True,
                'links': [{'url': f'https://source.example/program/{i}?ref=' + 'a' * 200, 'text': str(i)}
                          for i in range(60)]}
    output = {'result_kind': 'browser_page_collection', 'documents': [document],
              'source_record_collections': [{'path': ['documents'], 'identity_fields': ['url']}]}
    budget = 12000
    compact = _compact_source_values({'output': output}, max_chars=budget)
    projected = compact['output']['documents'][0]
    assert projected['text'] == document['text']
    assert projected['truncated'] is False and projected['selector'] == 'main'
    assert projected['atomic_text_capture'] is True
    assert not {'truncated', 'selector', 'atomic_text_capture'}.intersection(
        projected['history_projection']['omitted_fields'])
    assert projected['history_projection']['text_truncated'] is False
    assert 0 < projected['history_projection']['omitted_link_count'] < len(document['links'])
    assert len(json.dumps(compact, ensure_ascii=False)) <= budget


def test_compacted_link_positions_still_address_the_native_receipt():
    from nullion.source_context_projection import compact_native_page_history

    first = {'url': 'https://source.example/first', 'text': '一番目'}
    over_budget = {'url': 'https://source.example/large?ref=' + 'x' * 5000, 'text': '大きいリンク'}
    last = {'url': 'https://source.example/last', 'text': '最後'}
    output = {'result_kind': 'browser_page_collection',
              'documents': [{'url': 'https://source.example', 'text': '案内', 'links': [first, over_budget, last]},
                            {'url': 'https://other.example', 'text': '案内', 'links': [last]}],
              'source_record_collections': [{'path': ['documents'], 'identity_fields': ['url']}]}
    projected = compact_native_page_history(output, max_chars=2400, prefer_document_text=True)
    assert projected['documents'][0]['links'] == [first]
    assert projected['documents'][0]['history_projection']['omitted_link_count'] == 2
    assert projected['documents'][1]['links'] == [last]


@pytest.mark.parametrize('surface',['chat','web','startup'])
def test_native_detail_history_keeps_typed_receipts_and_exact_urls(surface):
    from nullion.chat_operator import _compact_tool_output_for_context
    from nullion.search_coverage import observed_source_urls
    from nullion.startup_maintenance import _compact_tool_output
    from nullion.web_app import _compact_web_tool_output_for_context
    from tests.e2e.live_public_followup_assertions import assert_public_followup_outcome

    urls=['https://host.test/展示?slot='+('a37'*70),'https://host.test/artículo?slot='+('b91'*70)]
    details=[{'source_page_url':urls[0],'observed_text':'展示 37: 988\n'+'原文 '*10000,'title':'展示 37'},
             {'source_page_url':urls[1],'details':'Artículo 91: 123\n'+'contenido '*9000,'price':'123'}]
    doc={'url':'https://host.test/programa','text':'Programa observado\n'+'texto '*4000,'links':[]}
    output={'result_kind':'browser_page_collection','requested_pages':4,'completed_pages':3,
        'details':details,'documents':[doc], 'pages':[
            {'requested_url':urls[0],'page_url':urls[0],'status':'completed','read_kind':'detail','captured_at':123.5},
            {'requested_url':urls[1],'page_url':urls[1],'status':'completed','read_kind':'detail'},
            {'page_url':doc['url'],'status':'completed','read_kind':'text'},
            {'requested_url':'https://host.test/unavailable','status':'failed','failure_reason':'source_unavailable'}],
        'source_record_collections':[{'path':['details'],'identity_fields':['source_page_url']},
            {'path':['documents'],'identity_fields':['url']}]}
    before=deepcopy(output)
    compactors={'chat':_compact_tool_output_for_context,'web':_compact_web_tool_output_for_context,
                'startup':_compact_tool_output}
    compact=compactors[surface]('browser_read_pages',output)
    assert [d['source_page_url'] for d in compact['details']]==urls
    for actual,original,key in zip(compact['details'],details,('observed_text','details'),strict=True):
        assert actual[key] and original[key].startswith(actual[key])
        assert actual['history_projection']['text_truncated'] is True
    assert compact['pages']==output['pages']
    assert compact['source_record_collections']==output['source_record_collections']
    assert compact['history_projection']['omissions_are_not_absence'] is True
    assert set(observed_source_urls(compact))=={*urls,doc['url']}
    proof=assert_public_followup_outcome(response={'text':'\n'.join(urls)},turns=[{
        'response_fulfilled':True,'tool_results':[{'invocation_id':'native-id',
            'tool_name':'browser_read_pages','status':'completed','output':compact}]}],reviews=[])
    assert {source['url'] for source in proof['observed_sources']}==set(urls)
    assert len(json.dumps(compact,ensure_ascii=False))<=12000
    assert compactors[surface]('browser_read_pages',compact)==compact
    assert output==before


def test_browser_continuation_preserves_exact_action_url_across_bounded_context():
    from nullion.code_mode import _default_observations
    from nullion.source_context_projection import compact_native_page_history
    from nullion.tools import ToolResult

    url = "https://source.example/上映?opaque=" + "abcdef" * 30
    action = {"tool_name": "browser_snapshot", "arguments": {"url": url}}
    output = {
        "result_kind": "browser_page_collection", "completion_scope": "tool_step",
        "strategy": {"kind": "native_read_preflight", "adaptive_browser_started": False,
            "continuation": {"condition": "requested_evidence_requires_interaction", "native_step": action}},
        "pages": [{"page_url": url, "status": "completed"}],
        "documents": [{"url": url, "text": "読込中 " * 3000, "links": []}],
        "source_record_collections": [{"path": ["documents"], "cardinality": "many",
            "identity_fields": ["url"], "context_fields": ["text"]}],
    }
    history = compact_native_page_history(output, max_chars=2800)
    code_mode = _default_observations(
        [ToolResult("read", "browser_run_task", "completed", output)], max_chars=2800)
    for view in (history, code_mode["observations"][0]["output"]):
        assert view["completion_scope"] == "tool_step"
        assert view["strategy"]["continuation"]["native_step"] == action



def test_large_single_listing_item_history_keeps_exact_live_page_and_record_indexes():
    from nullion.source_context_projection import compact_native_page_history

    home = 'https://example.test/'
    items = [{'title': f'Update {i}', 'url': f'{home}story/{i}', 'source_page_url': home, 'source_index': i,
              'compact_text': 'Additional content ' * 800} for i in range(20)]
    output = {'result_kind': 'browser_page_collection', 'pages': [{'page_url': home, 'requested_url': home,
        'read_kind': 'items', 'status': 'completed', 'atomic_item_capture': True, 'listing_candidate_capture': True}],
        'items': items, 'documents': [], 'details': [], 'source_record_collections': [
            {'path': ['items'], 'identity_fields': ['source_page_url', 'source_index']}]}
    compact = compact_native_page_history(output, max_chars=1100)
    assert compact['pages'] == [{**output['pages'][0], 'item_count': len(compact['items'])}]
    assert 3 <= len(compact['items']) < len(items)
    for row, original in zip(compact['items'], items):
        assert row == {key: original[key] for key in ('title', 'url', 'source_page_url', 'source_index')}
    assert compact['history_projection']['complete'] is False
    output['verified_pages'] = [{'source_url': home, 'observed_records': []}]
    assert compact_native_page_history(output, max_chars=1100) is None
    del output['verified_pages']
    output['pages'][0]['listing_candidate_capture'] = False
    assert compact_native_page_history(output, max_chars=1100) is None


def test_projected_native_listing_preserves_heading_links_when_stagehand_returns_no_items():
    from nullion.source_context_projection import browser_listing_records, compact_native_page_history

    url = 'https://source.example/programa'
    link = {'url': url + '/sala', 'text': 'Sala del este',
            'listing_content_link': True, 'listing_heading_link': True}
    document = {'url': url, 'text': link['text'] + '\n' + 'Información ' * 4000,
                'atomic_text_capture': True, 'links': [link],
                'listing_extraction': {'status': 'completed', 'matched_links': 0, 'captured_details': 0}}
    data = {'result_kind': 'browser_page_collection', 'documents': [document],
            'source_record_collections': [{'path': ['documents'], 'identity_fields': ['url']}]}

    compact = compact_native_page_history(data, max_chars=3000)
    [projected] = compact['documents']
    assert projected['links'] == [link]
    assert browser_listing_records(projected) == ((0, link['url'], link['text'], (link['text'],)),)
