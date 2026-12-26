"""Rejected final claims cannot erase the browser's actual earlier reads."""
import asyncio
import json
from types import SimpleNamespace

from hypothesis import given, strategies as st

from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, BrowserReport
from nullion.source_observation_contract import compact_source_observations
from nullion.retained_work_context import inspect_retained
from nullion.tools import ToolResult


def test_prior_page_text_survives_rejected_report_and_current_page_change():
    page={'url':'https://example.com/first','text':'Flight A\n$497 total\nNovember 18–22'}
    async def read():return dict(page)
    evidence=PageEvidence('operator',BrowserPolicy(),text_capture=read)
    def capture():
        state=SimpleNamespace(url=page['url'],title='Flight listings',screenshot=None,
            dom_state=SimpleNamespace(llm_representation=lambda:page['text']))
        asyncio.run(evidence.capture(state))
    capture();page.update(url='https://example.com/second',text='Flight B\n$956 total\nNovember 25–29');capture()
    evidence.retain(BrowserReport(goal_status='answered',next_action='report',observations=[
        {'label':'First fare','value':'$497','source_id':0}]))
    output=evidence.result(error='Step limit reached',elapsed=30,steps=10,done=False)
    assert not output['observations'] and output['report_status']=='blocked'
    assert output['rejected_observations']==1
    assert output['captured_documents'][0]['source_url']=='https://example.com/first'
    assert output['captured_documents'][0]['main_document_text']=='Flight A\n$497 total\nNovember 18–22'
    result=ToolResult('original-browser-read','browser_run_task','completed',output)
    inspected=inspect_retained({'requests':[{'invocation_id':result.invocation_id,
        'json_pointer':'/captured_documents/0/main_document_text','offset':0,'length':12000}]},[result])
    assert '$497' in json.dumps(inspected) and '$956' not in json.dumps(inspected)
    compact=compact_source_observations(output,max_chars=2048)
    assert compact['captured_document_count']==2
    assert compact['captured_document_index'][0]['json_pointer']=='/captured_documents/0'
    assert 'captured_documents' not in compact
    assert not compact['observations'], 'Raw reads never become accepted observations'
    assert '$497' not in json.dumps(compact['captured_document_index'])
    assert len(json.dumps(compact,ensure_ascii=False))<=2048
    assert not output['artifact_paths'] and not output['artifact_descriptors']


@given(ids=st.lists(st.one_of(st.none(), st.integers(0, 1000)), min_size=1, max_size=6),
       reverse=st.booleans(), budget=st.integers(1800, 3900), missing=st.booleans())
def test_bounded_index_keeps_original_capture_bindings(ids, reverse, budget, missing):
    from copy import deepcopy

    documents = [
        {'source_url': 'https://example.test/shared', 'title': 'قدیم' * 1400,
         **({'source_id': key} if key is not None else {})}
        for key in ids
    ]
    if missing:
        documents.insert(1, None)
    if reverse:
        documents.reverse()
    original = {'result_kind': 'source_observations', 'report_status': 'partial',
                'observations': [{'label': '確認', 'value': '73', 'quote': '確認 73',
                                  'source_url': 'https://example.test/shared'}],
                'unknowns': ['未確認'], 'captured_documents': documents}
    before = deepcopy(original)
    expected = [{**({'source_id': doc['source_id']} if 'source_id' in doc else {}),
                 'json_pointer': f'/captured_documents/{index}'}
                for index, doc in enumerate(documents) if doc is not None]
    view = original
    for _ in range(3):
        view = compact_source_observations(view, max_chars=budget)
        assert view['captured_document_index'] == expected
        assert view['omitted_captured_document_index_count'] == int(missing)
        assert view['observations'][0]['quote'] == '確認 73'
        assert view['observations'][0]['value'] == '73' and view['unknowns'] == ['未確認']
        assert len(json.dumps(view, ensure_ascii=False)) <= budget
    assert original == before


@given(limit=st.integers(1100, 1800))
def test_index_overflow_keeps_exact_partial_lookup_and_omission_count(limit):
    captures = [{'source_id': 700 - n, 'source_url': 'https://example.test/same'} for n in range(60)]
    output = {'result_kind': 'source_observations', 'report_status': 'blocked',
              'observations': [], 'captured_documents': captures}
    for _ in range(2):
        output = compact_source_observations(output, max_chars=limit)
        index = output['captured_document_index']
        assert 0 < len(index) < len(captures)
        assert output['omitted_captured_document_index_count'] == len(captures) - len(index)
        for row in index:
            number = int(row['json_pointer'].rsplit('/', 1)[-1])
            assert row['source_id'] == captures[number]['source_id']
        assert not output['observations']
        assert len(json.dumps(output, ensure_ascii=False)) <= limit


@given(budget=st.integers(1300, 3200), title_length=st.integers(0, 4000))
def test_capture_labels_cannot_displace_source_receipts(budget, title_length):
    receipts = [{'role': 'source', 'source_id': 31, 'path': '文' * 420}]
    view = {'result_kind': 'source_observations', 'report_status': 'partial',
            'observations': [], 'artifact_descriptors': receipts,
            'artifact_paths': ['文' * 420], 'rejected_observations': 3,
            'rejection_counts': {'source_not_captured': 3},
            'captured_documents': [{'source_id': 31, 'title': '頁' * title_length}]}
    for _ in range(2):
        view = compact_source_observations(view, max_chars=budget)
        assert view['rejected_observations'] == 3
        assert view['rejection_counts'] == {'source_not_captured': 3}
        assert view['artifact_descriptors'] == receipts
        assert view['captured_document_index'][0]['source_id'] == 31
        assert len(json.dumps(view, ensure_ascii=False)) <= budget
