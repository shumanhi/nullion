import pytest
from nullion.tools import ToolRegistry,ToolSpec,ToolRiskLevel,ToolSideEffectClass,ToolResult

@pytest.mark.parametrize('language',['Información','情報','Information'])
def test_distinct_scope_transitions_continue_but_identical_contracts_stop(language):
    from nullion.agent_turn.policy import _scope_request_stalled_after_completed_tool as stalled
    done=ToolResult('done','file_write','completed',{'path':'report.txt'})
    local=ToolResult('scope1','request_tool_scope','completed',{'available_tools':['file_write'],'capabilities':['local_files'],'message':language})
    web=ToolResult('scope2','request_tool_scope','completed',{'available_tools':['web_search','file_write'],'capabilities':['web','local_files']})
    assert not stalled([done,local,web])
    equivalent=ToolResult('scope3','request_tool_scope','completed',{'available_tools':['file_write','web_search'],'capabilities':['local_files','web'],'message':'different display wording'})
    assert stalled([done,web,equivalent])

def test_recording_required_outcomes_does_not_trigger_scope_stall():
    from nullion.agent_turn.policy import _scope_request_stalled_after_completed_tool as stalled

    read = ToolResult("read", "source_read", "completed", {"observed": 37})
    updates = [ToolResult(f"outcome-{n}", "request_tool_scope", "completed", {
        "scope_changed": False, "request_outcomes": {"outcomes": [{"id": str(n), "status": "verified"}]}
    }) for n in range(3)]
    assert not stalled([read, *updates])


@pytest.mark.parametrize('status,available,expected',[
    ('completed',['lectura_exacta'],True),('failed',['lectura_exacta'],False),('completed',['unrelated'],False)])
def test_focus_extends_only_validated_exact_scope(status,available,expected):
    from nullion.agent_turn.recovery import _FocusedRecoveryToolRegistry as Focus
    from nullion.tools import ToolInvocation
    class Delegate:
        def apply_scope_request(self,invocation):
            return ToolResult(invocation.invocation_id,'request_tool_scope',status,{'available_tools':available+['denied']}),self
        def get_spec(self,name):
            return ToolSpec(name,'read',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,2)
        def can_invoke_tool(self,name):return name!='denied'
    invocation=ToolInvocation(invocation_id='scope',tool_name='request_tool_scope',principal_id='user',arguments={'tool_names':['lectura_exacta','denied']},capsule_id='chat')
    result,focused=Focus(Delegate(),{'request_tool_scope'}).apply_scope_request(invocation)
    assert focused.can_invoke_tool('lectura_exacta') is expected
    assert not focused.can_invoke_tool('unrelated') and not focused.can_invoke_tool('denied')


@pytest.mark.parametrize('reader,setup',[('lecture','ouvrir'),('取得','移動')])
def test_completion_focus_keeps_declared_callable_read_prerequisites(reader,setup):
    from nullion.agent_turn.recovery import _focus_tools_for_completion_recovery
    registry=ToolRegistry()
    registry.register(ToolSpec(reader,'Read current source',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,2,
        observation_setup_tools=(setup,'account_change','missing')),lambda inv:None)
    registry.register(ToolSpec(setup,'Open selected source',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,2),lambda inv:None)
    registry.register(ToolSpec('account_change','Change account',ToolRiskLevel.LOW,ToolSideEffectClass.WRITE,False,2),lambda inv:None)
    focused=_focus_tools_for_completion_recovery(registry,[reader])
    assert {r['name'] for r in focused.list_tool_definitions()}=={reader,setup}
    assert _focus_tools_for_completion_recovery(focused,[reader]).can_invoke_tool(setup)
    assert not focused.can_invoke_tool('account_change')
