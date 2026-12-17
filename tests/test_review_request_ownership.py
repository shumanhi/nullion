import json
import pytest
from nullion.tools import ToolResult
from nullion.source_observation_contract import source_capture_review_records




def test_only_bound_factual_source_records_can_supply_new_adapter_proof():
    source=ToolResult('native','new_reader','completed',{'record':{'key':'記録','value':37},'source_record_collections':[{'path':['record'],'identity_fields':['key'],'cardinality':'one'}]})
    records,fingerprints=source_capture_review_records([source]);assert len(records)==1
    record, = records
    assert record.invocation_id in fingerprints
    assert record.output['record'] == source.output['record']


@pytest.mark.parametrize('cardinality',['one','many','invalid'])
def test_singleton_source_records_need_explicit_object_cardinality(cardinality):
    data={'record':{'title':'展示','url':'https://example.org','details':'Admission 37'},'source_record_collections':[{'path':['record'],'identity_fields':['title','url'],'cardinality':cardinality}]}
    original=json.dumps(data,sort_keys=True)
    records,fingerprints=source_capture_review_records([ToolResult('native','detail','completed',data)])
    assert bool(records)==(cardinality=='one') and bool(fingerprints)==bool(records)
    assert json.dumps(data,sort_keys=True)==original


def test_reviewed_manifest_formats_survive_final_recording_but_not_new_versions(tmp_path):
    from nullion.artifact_lifecycle import record_delivery_manifest,reviewed_delivery_extensions
    path=str(tmp_path/'report.html');rows=[ToolResult('write','file_write','completed',{'artifact_path':path})]
    record_delivery_manifest(rows,[path],review_status='completed',required_extensions=['.html'])
    assert reviewed_delivery_extensions(iter(rows))==('.html',)
    record_delivery_manifest(rows,[path])
    assert reviewed_delivery_extensions(rows)==('.html',)
    rows.append(ToolResult('rewrite','file_write','completed',{'artifact_path':path}))
    assert reviewed_delivery_extensions(rows) is None
    record_delivery_manifest(rows,[],review_status='blocked')
    assert reviewed_delivery_extensions(rows) is None


def test_reviewed_parallel_manifest_formats_merge_but_parent_selection_supersedes_them(tmp_path):
    from nullion.artifact_lifecycle import record_delivery_manifest,reviewed_delivery_extensions
    a,b=str(tmp_path/'a.html'),str(tmp_path/'b.csv')
    left=[ToolResult('left','file_write','completed',{'artifact_path':a})];right=[ToolResult('right','file_write','completed',{'artifact_path':b})]
    record_delivery_manifest(left,[a],review_status='completed',required_extensions=['.html'])
    record_delivery_manifest(right,[b],review_status='completed',required_extensions=['.csv'])
    assert set(reviewed_delivery_extensions(left+right))=={'.html','.csv'}
    record_delivery_manifest(left+right,[a],review_status='completed',required_extensions=['.html'])
    assert reviewed_delivery_extensions(left+right)==('.html',)


@pytest.mark.parametrize('change',[{}, {'completion_review_owner':'producer'}, {'required_artifact_extensions':['.pdf']}, {'scheduled_task_run':False}])
def test_old_scheduler_owner_hint_cannot_bypass_file_delivery(change):
    context={'scheduled_task_run':True,'requires_artifact_delivery':True,'completion_review_owner':'cron_delivery','required_artifact_extensions':['.html'],**change}
    from nullion.agent_turn.artifacts import _turn_has_artifact_delivery_contract
    assert _turn_has_artifact_delivery_contract({'tool_flow_context':context})
