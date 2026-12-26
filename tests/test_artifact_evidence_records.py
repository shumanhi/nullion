import hashlib

from nullion.artifact_evidence import artifact_review_records
from nullion.tools import ToolResult,ToolSpec,ToolRegistry,ToolRiskLevel,ToolSideEffectClass


def setup_outputs(tmp_path):
    paths=[tmp_path/'α.csv',tmp_path/'β.html']
    paths[0].write_text('Name,Value\nNorth,12\n');paths[1].write_text('<html><body>South 19</body></html>')
    registry=ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec('generate','Generate',ToolRiskLevel.LOW,ToolSideEffectClass.WRITE,False,10),lambda inv:None)
    registry.register(ToolSpec('read','Read',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,10),lambda inv:None)
    result=ToolResult('one-generator','generate','completed',{'artifact_paths':[str(path) for path in paths]})
    return paths,registry,result


def test_artifact_records_bind_distinct_files_to_one_real_producer(tmp_path):
    paths,registry,result=setup_outputs(tmp_path)
    # A focused repair view must not erase metadata of completed producers.
    from nullion.agent_turn.recovery import _FocusedRecoveryToolRegistry
    records,fingerprints=artifact_review_records(paths,[result],registry=_FocusedRecoveryToolRegistry(registry,set()),allowed_roots=[tmp_path])
    assert len(records)==2 and len({record.invocation_id for record in records})==2
    for path,record in zip(paths,records,strict=True):
        binding=record.output['artifact_record_binding']
        assert binding['sha256']==hashlib.sha256(path.read_bytes()).hexdigest()
        assert binding['parent_invocation_id']==result.invocation_id and binding['filename']==path.name
        assert record.invocation_id in fingerprints
    assert len(set(fingerprints.values()))==2


def test_read_unreceipted_or_outside_files_cannot_become_delivery_proof(tmp_path):
    paths,registry,result=setup_outputs(tmp_path)
    read=ToolResult('read','read','completed',result.output)
    assert artifact_review_records(paths,[read],registry=registry,allowed_roots=[tmp_path])==([],{})
    assert artifact_review_records(paths,[],registry=registry,allowed_roots=[tmp_path])==([],{})
    assert artifact_review_records(paths,[result],registry=registry,allowed_roots=[tmp_path/'different'])==([],{})
