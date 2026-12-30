"""Completed read evidence is reusable only through typed selected lineage."""
from datetime import datetime, timezone
from types import SimpleNamespace
import json

import pytest

from nullion.conversation_runtime import ConversationTurn, ConversationTurnDisposition as Disposition
from nullion.connections import workspace_id_for_principal
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass
from nullion.turn_context_policy import (TurnToolScopeDecision, TurnToolEvidence, ScopedTurnToolRegistry,
    _parse_turn_tool_scope_decision, _tool_scope_decision_to_payload, _tool_scope_decision_from_payload)


@pytest.mark.parametrize('policy',['fresh','retained'])
def test_observation_policy_round_trips_without_text_classification(policy):
    decision=_parse_turn_tool_scope_decision('{"evidence_policy":"'+policy+'","confidence":1}')
    assert decision.valid and decision.evidence_policy==policy
    assert _tool_scope_decision_from_payload(_tool_scope_decision_to_payload(decision))==decision
    assert _parse_turn_tool_scope_decision('{}').evidence_policy=='fresh'
    assert not _parse_turn_tool_scope_decision('{"evidence_policy":"guess"}').valid


@pytest.mark.parametrize('value', [None, True, 1, [], {}])
def test_malformed_observation_policy_is_invalid_instead_of_crashing(value):
    assert not _parse_turn_tool_scope_decision(json.dumps({'evidence_policy': value})).valid
    cached = _tool_scope_decision_to_payload(TurnToolScopeDecision(valid=True))
    cached['evidence_policy'] = value
    assert _tool_scope_decision_from_payload(cached) is None


@pytest.mark.parametrize('reason,parents,expected_empty',[
    ('no_active_turn',(),True),('model_structured_separate',(),False),
    ('model_structured_revision',('selected',),False)])
def test_web_and_common_dispatch_use_the_same_typed_kernel_contract(reason,parents,expected_empty):
    from nullion.web_app import _web_dispatch_kwargs
    from nullion.chat_operator import _conversation_dispatch_kwargs
    decision=SimpleNamespace(reason=reason,dependency_turn_ids=parents,
        disposition=Disposition.REVISE if parents else Disposition.INDEPENDENT)
    actual=_web_dispatch_kwargs(decision)
    assert actual==_conversation_dispatch_kwargs(decision)
    assert (actual=={}) is expected_empty


def test_retained_followup_does_not_get_a_new_live_read_instruction():
    from nullion.chat_operator import _apply_structured_tool_context_scope
    registry=SimpleNamespace(turn_tool_scope_decision=TurnToolScopeDecision(valid=True,evidence_policy='retained'))
    assert _apply_structured_tool_context_scope(registry,base_registry=None,evidence=None,
        context='opaque source metadata')==(registry,(),None)


def test_parent_receipts_wake_no_separate_scope_model():
    from nullion.turn_context_policy import turn_tool_evidence_needs_model_scope_decision
    assert not turn_tool_evidence_needs_model_scope_decision(TurnToolEvidence(
        context_linked=True,prior_tool_scopes=('web',)))
    assert not turn_tool_evidence_needs_model_scope_decision(TurnToolEvidence(
        context_linked=True,prior_tool_scopes=('web',),retained_read_available=True))


@pytest.mark.parametrize('read_only', [False, True])
def test_native_composite_observation_survives_action_receipt_enrichment(read_only):
    from nullion.tools import (ToolInvocation, ToolResult, _with_default_action_receipt,
        is_completed_read_observation)
    registry=ToolRegistry()
    registry.register(ToolSpec('read_child','Read',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,1),lambda inv:None)
    spec=ToolSpec('composite','Composite',ToolRiskLevel.LOW,ToolSideEffectClass.WRITE,False,1,
        delegated_tools=('read_child',))
    registry.register(spec,lambda inv:ToolResult(inv.invocation_id,inv.tool_name,'completed',{'text':'記録 53'},
        recovered_by=('prior',),response_requirements={'_native_completed_reads':{
            'tool_names':['read_child'],'read_only':read_only}}))
    invocation=ToolInvocation('native','composite','operator',{})
    result=registry.invoke(invocation)
    enriched=_with_default_action_receipt(spec=spec,invocation=invocation,result=result)
    assert enriched.response_requirements==result.response_requirements
    assert enriched.recovered_by==('prior',)
    assert ('action_receipt' not in enriched.output) is read_only
    assert is_completed_read_observation(enriched,registry) is read_only
    from nullion.tools import retained_observation_result
    retained=retained_observation_result(enriched,invocation_id='linked')
    assert is_completed_read_observation(retained,registry) is read_only
    assert is_completed_read_observation(retained_observation_result(retained),registry) is read_only
    enriched.invocation_id='different'
    assert not is_completed_read_observation(enriched,registry)


@pytest.mark.parametrize('answer', ['No, that source was not opened.',
    'その情報源は確認していません。', 'No consulté esa fuente.'])
def test_search_evidence_does_not_replace_a_source_audit_answer(answer):
    from nullion.response_sanitizer import sanitize_user_visible_reply
    from nullion.tools import ToolResult
    result=ToolResult('search','web_search','completed',{'result_kind':'public_search_results',
        'query':'neutral venue','results':[{'title':'Primary source','url':'https://example.test/primary',
            'snippet':'The primary source has information about this venue.'}]})
    assert sanitize_user_visible_reply(user_message='¿Y esta otra fuente?',reply=answer,tool_results=[result])==answer


def test_scope_cache_changes_when_verified_parent_evidence_becomes_available():
    from nullion.turn_context_policy import _tool_scope_cache_key
    keys = [_tool_scope_cache_key(user_message='資料を保持。',
        evidence=TurnToolEvidence(context_linked=True, prior_tool_scopes=('web',),
            retained_read_available=available), registry=ToolRegistry(), model_client=None)
        for available in (False, True)]
    assert keys[0] != keys[1]
    assert keys[1]['evidence']['retained_read_available'] is True


def test_scope_output_budget_can_complete_the_structured_decision(monkeypatch):
    from nullion.turn_context_policy import build_turn_tool_scope_decision
    monkeypatch.delenv('NULLION_TOOL_SCOPE_CLASSIFIER_MAX_TOKENS', raising=False)
    base=ToolRegistry()
    base.register(ToolSpec('browser_extract_text','Read',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,2),lambda _:None)
    class Provider:
        def create(self, **kwargs):
            # Model boundary: the full decision must fit, including reasoning.
            if kwargs['max_tokens'] < 300:
                return {'content':[{'type':'text','text':'{"requested_outcome":"unspecified",'}],
                    'stop_reason':'max_tokens'}
            return {'content':[{'type':'text','text':json.dumps({'evidence_policy':'retained',
                'web_action':'none','requested_tool_names':[],'required_tool_names':[],
                'requested_artifact_extensions':[],'required_embedded_media_extensions':[],
                'confidence':1})}],'stop_reason':'end_turn'}
    decision=build_turn_tool_scope_decision(model_client=Provider(),user_message='資料を保持。',
        evidence=TurnToolEvidence(context_linked=True,retained_read_available=True,prior_tool_scopes=('web',)),
        registry=base,force_model_decision=True,cache_decision=False)
    assert decision.valid and decision.evidence_policy=='retained'


@pytest.mark.parametrize('valid', [False, True])
@pytest.mark.parametrize('prompt', ['保持した情報だけを説明して。', 'Explica solo los datos retenidos.'])
def test_common_schema_recovery_does_not_reopen_an_external_read(prompt,valid):
    from nullion.chat_operator import _run_chat_turn_common_retries
    base=ToolRegistry()
    base.register(ToolSpec('browser_navigate','Source',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,3),
        lambda inv: (_ for _ in ()).throw(AssertionError('Source reopened')))
    evidence=TurnToolEvidence(context_linked=True,prior_tool_scopes=('web',),retained_read_available=True)
    registry=ScopedTurnToolRegistry(base,evidence=evidence,tool_scope_decision=TurnToolScopeDecision(
        valid=valid,evidence_policy='retained' if valid else 'fresh',requested_tool_names=('browser_navigate',)))
    result=SimpleNamespace(final_text='Recorded observation: 53.',tool_results=[],artifacts=[],suspended_for_approval=False)
    recovered=_run_chat_turn_common_retries(initial_result=result,base_history=[],active_tool_registry=registry,
        base_tool_registry=base,evidence=evidence,user_message=prompt,fallback_tool_names=('browser_navigate',),
        run_turn=lambda *_: (_ for _ in ()).throw(AssertionError('Unrequested source retry')))
    assert recovered.result is result and not recovered.retried_schema_followup


@pytest.mark.parametrize('identity_matches', [True, False])
def test_retry_preserves_only_request_owned_observation_timestamps(identity_matches):
    from nullion.agent_orchestrator import TurnContinuationEvidence
    from nullion.chat_operator import _RevisionContinuationRegistry, _registry_with_request_retry_evidence
    from nullion.tools import ToolResult
    receipt = ToolResult('continuation:parent:0', 'browser_extract_text', 'completed', {'text': '53'})
    records = {receipt.invocation_id: {'observed_at': '2028-01-02T10:00:00Z'},
               'absent': {'observed_at': '2028-01-01T10:00:00Z'}}
    context = TurnContinuationEvidence('web:current' if identity_matches else 'web:other',
        'web:current', ('parent',), (receipt,),
        retained_read_context={'evidence_policy': 'retained', 'records': records})
    registry = _RevisionContinuationRegistry(SimpleNamespace(), context)
    result = SimpleNamespace(turn_id='current', tool_results=(receipt,))
    wrapped = _registry_with_request_retry_evidence(registry, result=result,
        conversation_id='web:current', principal_id='web:current', user_message='資料を保持。')
    actual = wrapped.turn_continuation_evidence.retained_read_context
    assert actual == ({'evidence_policy': 'retained', 'records': {
        receipt.invocation_id: records[receipt.invocation_id]}} if identity_matches else {})
    if identity_matches:
        actual['records'][receipt.invocation_id]['observed_at'] = 'changed'
        assert records[receipt.invocation_id]['observed_at'] == '2028-01-02T10:00:00Z'


@pytest.mark.parametrize('name,tags',[('browser_navigate',()),('browser_extract_text',()),
    ('weather_forecast',()),('market_quote',()),('email_read',()),('calendar_list',()),
    ('opaque',('connector',)),('opaque',('forecast',))])
def test_retained_policy_hides_external_reads_even_if_requested(name,tags):
    base=ToolRegistry()
    base.register(ToolSpec(name,'External read',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,3,
        capability_tags=tags),lambda invocation:(_ for _ in ()).throw(AssertionError('Unexpected external read')))
    view=ScopedTurnToolRegistry(base,evidence=TurnToolEvidence(context_linked=True,has_url_target=True,
        prior_tool_scopes=('web','connector')),tool_scope_decision=TurnToolScopeDecision(evidence_policy='retained',
        valid=True,web_action='open_url',requested_tool_names=(name,),required_tool_names=(name,)))
    assert not view.can_invoke_tool(name)
    assert name not in {r['name'] for r in view.list_tool_definitions()}


@pytest.mark.parametrize('disposition',[Disposition.CONTINUE,Disposition.REVISE,Disposition.BACKGROUND_FOLLOW_UP])
@pytest.mark.parametrize('scope_valid', [True, False])
def test_completed_selected_parent_supplies_exact_reads_without_a_permission_grant(tmp_path,disposition,scope_valid):
    from nullion.chat_operator import _registry_with_inflight_revision_evidence
    from nullion.agent_turn.context import _continuation_model_evidence_message
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db');cid='web:retained';base=ToolRegistry()
    for name,effect in [('read',ToolSideEffectClass.READ),('write',ToolSideEffectClass.WRITE),('request_tool_scope',ToolSideEffectClass.READ)]:
        base.register(ToolSpec(name,'Fixture',ToolRiskLevel.LOW,effect,False,3),lambda inv:None)
    parent=ConversationTurn('parent',cid,'branch',None,Disposition.INDEPENDENT,'α','completed',datetime.now(timezone.utc))
    runtime.store.add_conversation_turn(parent)
    runtime.store.add_conversation_event({'event_type':'conversation.chat_turn','conversation_id':cid,
        'turn_id':'parent','workspace_id':workspace_id_for_principal(cid),'created_at':'2028-01-02T10:00:00Z',
        'tool_results':[{'invocation_id':'r','tool_name':'read','status':'completed','output':{'text':'資料 53'}},
            {'tool_name':'write','status':'completed','output':{'sent':True}},
            {'tool_name':'request_tool_scope','status':'completed','output':{'tools':['write']}},
            {'tool_name':'read','status':'failed','output':{}},
            {'tool_name':'read','status':'completed','error':'not reliable','output':{'text':'wrong'}}]})
    registry=SimpleNamespace(turn_tool_scope_decision=TurnToolScopeDecision(valid=scope_valid,evidence_policy='retained' if scope_valid else 'fresh'))
    linked=SimpleNamespace(turn=SimpleNamespace(conversation_id=cid,parent_turn_id='parent',disposition=disposition))
    wrapped=_registry_with_inflight_revision_evidence(registry,runtime=runtime,conversation_id=cid,principal_id=cid,
        decision=None,base_registry=base,conversation_result=linked,retained_reference_available=True)
    evidence=wrapped.turn_continuation_evidence
    assert len(evidence.tool_results)==1 and evidence.tool_results[0].output=={'text':'資料 53'}
    assert not evidence.same_request_retry and not evidence.completed_action_results
    receipt = evidence.tool_results[0].response_requirements['_retained_observation']
    assert receipt['observed_at'] == '2028-01-02T10:00:00Z'
    assert evidence.retained_read_context['evidence_policy'] == ('retained' if scope_valid else 'undecided')
    text=str(_continuation_model_evidence_message(evidence.tool_results,provenance=evidence.retained_read_context))
    assert '資料 53' in text and '2028-01-02T10:00:00Z' in text


@pytest.mark.parametrize('case',['fresh','independent','other_conversation','missing_parent','reset','workspace'])
def test_completed_history_never_crosses_its_selected_scope(tmp_path,case):
    from nullion.chat_operator import _registry_with_inflight_revision_evidence
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db');cid='web:retained';base=ToolRegistry()
    base.register(ToolSpec('read','Read',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,3),lambda inv:None)
    runtime.store.add_conversation_turn(ConversationTurn('parent',cid,'branch',None,
        Disposition.INDEPENDENT,'α','completed',datetime.now(timezone.utc)))
    runtime.store.add_conversation_event({'event_type':'conversation.chat_turn','conversation_id':cid,'turn_id':'parent',
        'workspace_id':'other' if case=='workspace' else workspace_id_for_principal(cid),
        'tool_results':[{'tool_name':'read','status':'completed','output':{'text':'53'}}]})
    if case=='reset':runtime.store.add_conversation_event({'event_type':'conversation.session_reset','conversation_id':cid})
    registry=SimpleNamespace(turn_tool_scope_decision=TurnToolScopeDecision(valid=True,
        evidence_policy='fresh' if case=='fresh' else 'retained'))
    linked=SimpleNamespace(turn=ConversationTurn('current','other' if case=='other_conversation' else cid,'branch',
        None if case=='missing_parent' else 'parent',
        Disposition.INDEPENDENT if case=='independent' else Disposition.CONTINUE,'β','running',datetime.now(timezone.utc)))
    assert _registry_with_inflight_revision_evidence(registry,runtime=runtime,conversation_id=cid,principal_id=cid,
        decision=None,base_registry=base,conversation_result=linked) is registry


@pytest.mark.parametrize('same_workspace',[True,False])
def test_pages_behind_the_direct_parent_stay_in_their_workspace(tmp_path,same_workspace):
    from nullion.chat_operator import _registry_with_inflight_revision_evidence
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db');cid='web:retained';base=ToolRegistry()
    base.register(ToolSpec('browser_read_pages','Read public pages',ToolRiskLevel.LOW,ToolSideEffectClass.READ,False,3,
        capability_tags=('web',)),lambda inv:None)
    own=workspace_id_for_principal(cid)
    for turn_id,parent,workspace,reads in (
            ('first',None,own if same_workspace else 'other',
             [{'tool_name':'browser_read_pages','status':'completed','output':{'text':'53'}}]),
            ('parent','first',own,[])):
        runtime.store.add_conversation_turn(ConversationTurn(turn_id,cid,'branch',parent,
            Disposition.CONTINUE if parent else Disposition.INDEPENDENT,'α','completed',datetime.now(timezone.utc)))
        runtime.store.add_conversation_event({'event_type':'conversation.chat_turn','conversation_id':cid,'turn_id':turn_id,
            'workspace_id':workspace,'tool_results':reads})
    registry=SimpleNamespace(turn_tool_scope_decision=TurnToolScopeDecision(valid=True,evidence_policy='retained'))
    linked=SimpleNamespace(turn=ConversationTurn('current',cid,'branch','parent',Disposition.CONTINUE,'β','running',
        datetime.now(timezone.utc)))
    result=_registry_with_inflight_revision_evidence(registry,runtime=runtime,conversation_id=cid,principal_id=cid,
        decision=None,base_registry=base,conversation_result=linked)
    if same_workspace:
        assert result.turn_continuation_evidence.parent_turn_ids==('first',)
    else:
        assert result is registry



@pytest.mark.parametrize('requested', [None, [{}], ['unoffered']])
def test_retain_only_scope_cannot_enable_fresh_reads_without_an_offered_receipt(requested):
    from nullion.tools import ToolInvocation

    base = ToolRegistry()
    base.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',)), lambda _: None)
    registry = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(
        context_linked=True, retained_read_available=True))
    result, scope = registry.apply_scope_request(ToolInvocation(
        invocation_id='scope', tool_name='request_tool_scope', principal_id='web:fixture',
        flow_context={'retained_read_context': {'evidence_policy': 'undecided', 'records': {'offered': {}}}},
        arguments={'capabilities': ['web'], 'required_tool_names': ['browser_read_pages'],
                   'evidence_policy': 'retained', 'retained_receipt_ids': requested}))
    assert result.status == 'failed' and result.output['reason'] == 'retained_receipt_selection_required'
    assert scope is registry


@pytest.mark.parametrize('whole', [True, False])
def test_a_page_saved_only_in_part_can_be_read_again(whole):
    from nullion.source_context_projection import compact_native_page_history, saved_in_part
    from nullion.tools import ToolInvocation

    page = {'url': 'https://museum.example/preise', 'text': 'Erwachsene 22 ' * (5 if whole else 900) + 'Kinder frei', 'links': []}
    read = {'result_kind': 'browser_page_collection', 'documents': [page],
            'source_record_collections': [{'path': ['documents'], 'identity_fields': ['url']}]}
    saved = compact_native_page_history(read, max_chars=4000) or read
    assert saved_in_part(saved) is not whole and ('Kinder' in saved['documents'][0]['text']) is whole

    base = ToolRegistry()
    base.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',)), lambda _: None)
    registry = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(context_linked=True, retained_read_available=True))
    result, scope = registry.apply_scope_request(ToolInvocation(
        invocation_id='scope', tool_name='request_tool_scope', principal_id='web:fixture',
        flow_context={'retained_read_context': {'evidence_policy': 'undecided', 'records': {
            'page': {'saved_in_part': True} if saved_in_part(saved) else {}}}},
        arguments={'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                   'evidence_policy': 'retained', 'retained_receipt_ids': ['page']}))
    assert result.status == 'completed'
    assert scope.turn_tool_scope_decision.evidence_policy == ('retained' if whole else 'mixed')
    assert scope.can_invoke_tool('browser_read_pages') is not whole


@pytest.mark.parametrize('case', ['file', 'file and search', 'mail', 'mails', 'calendar', 'no pick', 'old', 'file changed', 'file changed meanwhile',
    'file gone', 'file shortened', 'mail shortened', 'one mail failed', 'calendar goes on', 'only a search', 'only mail rows', 'web page', 'file and web page'])
@pytest.mark.parametrize('note', ['Hafenrundfahrt ab Nordsteg, 14:15', '北桟橋から14時15分発'])
def test_a_picked_row_gets_the_recent_whole_reads_without_a_plan(tmp_path, case, note):
    import os
    from datetime import timedelta
    from nullion.chat_operator import _registry_with_inflight_revision_evidence

    runtime, cid, base = bootstrap_persistent_runtime(tmp_path/'runtime.db'), 'web:retained', ToolRegistry()
    for name in ('file_read', 'file_search', 'email_read', 'email_search', 'calendar_list', 'page_read'):
        base.register(ToolSpec(name, 'Fixture', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3), lambda inv: None)
    began, path = datetime.now(timezone.utc) - timedelta(minutes=11 if case == 'old' else 2), tmp_path/'boot.txt'
    answered = began + timedelta(minutes=1)
    path.write_text(note)
    changed = began.timestamp() + {'file changed': 90, 'file changed meanwhile': 30}.get(case, -60)
    os.utime(path, (changed, changed))
    if case == 'file gone':
        path.unlink()

    def mail(identity, **more):
        return {'evidence_scope': {'kind': 'email_message'}, 'message': {'id': identity, 'subject': 'Boot', 'body': note, **more}}

    file = ('file_read', {'path': str(path), 'content': note, **({'truncated': True} if case == 'file shortened' else {})})
    search = ('file_search', {'matches': [str(path)], 'text': note})
    batch = [{'id': 'a', 'status': 'completed', 'output': mail('a')},
             {'id': 'b', 'status': 'failed' if case == 'one mail failed' else 'completed', 'output': mail('b')}]
    page = ('page_read', {'text': note})
    reads = {'file and search': [search, file], 'mail': [('email_read', mail('a'))], 'mail shortened': [('email_read', mail('a', body_truncated=True))],
             'mails': (batches := [('email_read', {'result_kind': 'email_message_batch', 'messages': batch})]), 'one mail failed': batches,
             **{name: [('calendar_list', {'results': [{'title': note}], 'window_complete': name == 'calendar'})] for name in ('calendar', 'calendar goes on')},
             'only a search': [search], 'only mail rows': [('email_search', {'results': [{'snippet': note}]})],
             'web page': [page], 'file and web page': [file, page]}.get(case, [file])
    runtime.store.add_conversation_turn(ConversationTurn('parent', cid, 'branch', None, Disposition.INDEPENDENT, 'α', 'completed', began))
    runtime.store.add_conversation_event({'event_type': 'conversation.chat_turn', 'conversation_id': cid, 'turn_id': 'parent',
        'workspace_id': workspace_id_for_principal(cid), 'created_at': answered.isoformat(), 'tool_results': [
            {'invocation_id': name, 'tool_name': name, 'status': 'completed', 'output': output} for name, output in reads]})
    linked = SimpleNamespace(turn=SimpleNamespace(conversation_id=cid, parent_turn_id='parent', disposition=Disposition.CONTINUE))
    evidence = _registry_with_inflight_revision_evidence(SimpleNamespace(turn_tool_scope_decision=TurnToolScopeDecision(valid=False)),
        runtime=runtime, conversation_id=cid, principal_id=cid, decision=None, base_registry=base, conversation_result=linked,
        retained_reference_available=True, picked_result=case != 'no pick').turn_continuation_evidence
    at_once = case in {'file', 'file and search', 'mail', 'mails', 'calendar'}
    assert evidence.retained_read_context['evidence_policy'] == ('retained' if at_once else 'undecided')
    assert note in str(evidence.tool_results) and not evidence.completed_action_results


@pytest.mark.parametrize('state', ['undecided', 'retained'])
def test_reads_that_came_with_the_number_can_still_be_planned(state):
    from nullion.tools import ToolInvocation

    base = ToolRegistry()
    base.register(ToolSpec('file_read', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3), lambda _: None)
    registry = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(context_linked=True, retained_read_available=True))
    result, scope = registry.apply_scope_request(ToolInvocation(
        invocation_id='scope', tool_name='request_tool_scope', principal_id='web:fixture',
        flow_context={'retained_read_context': {'evidence_policy': state, 'records': {'note': {}}}},
        arguments={'capabilities': ['local_files'], 'tool_names': ['file_read'],
                   'evidence_policy': 'retained', 'retained_receipt_ids': ['note']}))
    assert result.status == 'completed' and result.output['selected_retained_receipt_ids'] == ['note']
    assert scope.turn_tool_scope_decision.evidence_policy == 'retained'
