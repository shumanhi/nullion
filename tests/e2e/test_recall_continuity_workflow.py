"""Recall through real routes, SQLite, browser tools and platform delivery."""
from tests.workflow_provider_protocol import scope_request_if_hidden, workflow_provider_reply
import json
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')


def setup(tmp_path, monkeypatch):
    from nullion import chat_store, turn_context_policy
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, register_email_plugin
    for key, value in {'NULLION_HOME':tmp_path/'home', 'NULLION_ENV_FILE':tmp_path/'home'/'.env',
        'NULLION_WORKSPACE_STORAGE_ROOT':tmp_path/'storage','NULLION_TASK_PLANNER_FEED_MODE':'off',
        'NULLION_ACTIVITY_TRACE_ENABLED':'0','NULLION_MEMORY_ENABLED':'0','NULLION_CHAT_STARTUP_WARMUP':'0'}.items():
        monkeypatch.setenv(key,str(value))
    monkeypatch.setattr(chat_store,'_store',None)
    monkeypatch.setattr(turn_context_policy,'_active_connector_provider_context',lambda:[{
        'provider_id':'fixture','display_name':'Example account','active_app_ids':['google-mail'],
        'permission_mode':'read','structured_tools':['email_search','email_read']}])
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    reads=[]
    registry=register_email_plugin(ToolRegistry(),email_searcher=lambda query,limit: reads.append(query) or [],
        email_reader=lambda identity: pytest.fail('no unselected mailbox reads'))
    from datetime import UTC, datetime
    from nullion.approvals import create_permission_grant
    from nullion.policy import OPERATOR_PERMISSION_PRINCIPAL, BoundaryPolicyRule, BoundaryKind, PolicyMode
    runtime.store.add_permission_grant(create_permission_grant(approval_id='fixture-prior-permission',
        principal_id=OPERATOR_PERMISSION_PRINCIPAL, permission='tool:email_search',
        granted_by='fixture', granted_at=datetime.now(UTC)))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('fixture-account', OPERATOR_PERMISSION_PRINCIPAL,
        BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    runtime.active_tool_registry=registry
    return runtime,registry,reads


@pytest.mark.parametrize('action',['archive','clear','hard','date'])
def test_history_actions_preserve_archive_and_never_backfill_deleted_turns(tmp_path,monkeypatch,action):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion import web_app
    from nullion.web_app import create_app, _remember_web_chat_turn
    from test_memory_and_document_recall_contract import ScriptedProvider,response,tool
    runtime,registry,reads=setup(tmp_path,monkeypatch)
    old='web:history-action-old'
    _remember_web_chat_turn(runtime,conversation_id=old,user_message='CedarParcel source reference',
        assistant_reply='CedarParcel reference REF-618; earlier observation only.')
    runtime.checkpoint(force=True)
    class Model(ScriptedProvider):
        calls=0
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            if not kw.get("tools"):return response("{}")
            aux=self.auxiliary(kw)
            if aux is not None:return aux
            self.calls+=1
            if self.calls==1:return tool('chat_history_search',{'query':'CedarParcel','limit':5})
            evidence=[m for m in kw['messages'] if m.get('role')=='user' and isinstance(m.get('content'),list)
                for b in m['content'] if b.get('type')=='tool_result']
            encoded=json.dumps(evidence)
            if action=='archive':assert 'REF-618' in encoded,encoded
            else:assert 'REF-618' not in encoded,encoded
            return response('Saved reference REF-618.' if action=='archive' else 'No saved reference remains.')
    model=Model();runtime.model_client=model
    with TestClient(create_app(runtime,AgentOrchestrator(model_client=model),registry)) as client:
        if action=='archive':changed=client.post(f'/api/chat/history/{old}/archive')
        elif action=='date':
            from nullion import chat_store
            from datetime import datetime, UTC
            monkeypatch.setattr(chat_store,'_local_history_timezone',lambda:UTC)
            changed=client.delete('/api/history/conversations/web/'+datetime.now(UTC).date().isoformat())
        else:changed=client.delete(f'/api/chat/history/{old}'+('/hard' if action=='hard' else ''))
        assert changed.status_code==200,changed.text
        from nullion.runtime import bootstrap_persistent_runtime
        persisted=bootstrap_persistent_runtime(runtime.checkpoint_path)
        boundaries=[e for e in persisted.store.list_conversation_events(old)
            if e.get('event_type')=='conversation.session_reset']
        assert boundaries and (boundaries[-1].get('history_retained') is True)==(action=='archive')
        web_app._RUNTIME_HISTORY_SYNC_MTIMES.clear();web_app._RUNTIME_HISTORY_SYNC_CHECKED_AT.clear()
        restored=client.get(f'/api/chat/history/{old}',params={'sync_runtime':'true'})
        assert restored.status_code==200,restored.text
        assert bool(restored.json()['messages']) is (action=='archive'),restored.json()
        result=client.post('/api/chat',json={'text':'Recover our CedarParcel reference from saved history.',
            'conversation_id':'web:history-action-new'})
        assert result.status_code==200,result.text
        assert result.json()['text']==('Saved reference REF-618.' if action=='archive' else 'No saved reference remains.')
        assert model.calls==2 and not reads
