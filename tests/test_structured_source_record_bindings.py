import copy
import pytest
from nullion.tools import ToolResult
from nullion.source_observation_contract import source_capture_review_records

@pytest.mark.parametrize('rows',[
    [{'key':'uno','value':31},{'key':'二','value':22}],
    [{'key':'ثلاثة','value':0},{'key':'vier','value':None}],
])
def test_declared_batch_rows_remain_distinct_exact_and_do_not_change_parent(rows):
    output={'rows':rows,'source_record_collections':[{'path':['rows'],'identity_fields':['key']}]};before=copy.deepcopy(output)
    bound,fingerprints=source_capture_review_records([ToolResult('real-source','fixture_read','completed',output)])
    assert len(bound)==2 and len(fingerprints)==2
    assert [r.output['record'] for r in bound]==rows and output==before
    assert all(r.output['source_record_binding']['parent_invocation_id']=='real-source' for r in bound)
    assert len(source_capture_review_records([ToolResult('real-source','fixture_read','completed',output)],max_records=1)[0])==1
    assert not source_capture_review_records([ToolResult('real-source','fixture_read','completed',output)],max_chars=1)[0]

@pytest.mark.parametrize('output,status,error',[
    ({'rows':[{'key':'x'}]},'completed',None),
    ({'rows':[{'key':True}],'source_record_collections':[{'path':['rows'],'identity_fields':['key']}]},'completed',None),
    ({'rows':[{'key':'x'}],'source_record_collections':[{'path':'rows','identity_fields':['key']}]},'completed',None),
    ({'rows':[{'key':'x'}],'source_record_collections':[{'path':['rows'],'identity_fields':['key']}]},'failed',None),
    ({'rows':[{'key':'x'}],'source_record_collections':[{'path':['rows'],'identity_fields':['key']}]},'completed','source unavailable'),
])
def test_undeclared_invalid_or_failed_rows_cannot_become_independent_proof(output,status,error):
    assert source_capture_review_records([ToolResult('source','fixture_read',status,output,error)])==( [],{} )


def test_same_page_records_keep_their_capture_and_collection_ids():
    from hypothesis import given, strategies as st

    @given(st.text(min_size=1, max_size=20), st.text(min_size=1, max_size=20))
    def check(first, second):
        url = "https://museum.test/guide"
        results = [ToolResult(key, "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection",
            "items": [{"source_page_url": url, "source_index": 1, "title": value, "url": url}],
            "documents": [{"url": url, "text": value}],
            "source_record_collections": [
                {"path": ["items"], "identity_fields": ["source_page_url", "source_index"]},
                {"path": ["documents"], "identity_fields": ["url"]}],
        }) for key, value in (("read-1", first), ("read-2", second))]
        records, _ = source_capture_review_records(results)
        rows = [r for r in records if r.output.get("result_kind") == "structured_source_record"]
        assert len({r.invocation_id for r in rows}) == 4
        for row in rows:
            binding = row.output["source_record_binding"]
            parent = next(r for r in results if r.invocation_id == binding["parent_invocation_id"])
            assert row.output["record"] == parent.output[binding["collection_path"][0]][binding["row_index"]]

    check()
