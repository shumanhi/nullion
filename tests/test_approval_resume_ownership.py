from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC,datetime
from types import SimpleNamespace
import sqlite3
import threading
import pytest
from nullion.approval_resume import claim_approval_resume,approval_resume_claimed
from nullion.approvals import create_approval_request
from nullion.runtime import bootstrap_persistent_runtime
from nullion.suspended_turns import SuspendedTurn
from nullion.chat_operator import resume_approved_telegram_request


def test_claim_survives_other_runtime_and_checkpoint(tmp_path):
    path=tmp_path/'runtime.db';first=bootstrap_persistent_runtime(path);first.checkpoint(force=True);second=bootstrap_persistent_runtime(path)
    with ThreadPoolExecutor(2) as pool:
        results=list(pool.map(lambda r:claim_approval_resume(r,'same-approved-action'),[first,second]))
    assert sorted(results)==[False,True]
    first.checkpoint(force=True);second.checkpoint(force=True)
    restored=bootstrap_persistent_runtime(path)
    assert approval_resume_claimed(restored,'same-approved-action')
    assert not claim_approval_resume(restored,'same-approved-action')
    assert claim_approval_resume(restored,'new-approved-action')


def test_locked_native_claim_does_not_consume_authority(tmp_path, monkeypatch):
    from nullion import approval_resume
    from nullion.sqlite_connections import sqlite_connection

    path = tmp_path / "runtime.db"
    first = bootstrap_persistent_runtime(path)
    first.checkpoint(force=True)
    approval_id = "locked-native-action"
    assert claim_approval_resume(first, approval_id)
    monkeypatch.setattr(approval_resume, "_NATIVE_CLAIM_INITIAL_WAIT_SECONDS", 0)
    monkeypatch.setattr(approval_resume, "_CLAIM_WAIT_SECONDS", 0)

    with sqlite_connection(path, timeout=0) as writer:
        writer.execute("BEGIN IMMEDIATE")
        with pytest.raises(approval_resume.NativeApprovalClaimBusy) as raised:
            approval_resume.claim_approved_tool_use(first.store, approval_id)
        assert raised.value.__cause__.sqlite_errorcode & 0xFF == sqlite3.SQLITE_BUSY
        assert "tool-use:" + approval_id not in first.store.approval_resume_claims

    restored = bootstrap_persistent_runtime(path)
    assert not approval_resume_claimed(restored, "tool-use:" + approval_id)
    assert approval_resume.claim_approved_tool_use(restored.store, approval_id)
    assert not approval_resume.claim_approved_tool_use(first.store, approval_id)


def test_native_claim_propagates_unrelated_sqlite_error_without_retry(tmp_path, monkeypatch):
    from nullion import approval_resume

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    attempts = []
    error = sqlite3.OperationalError("test schema failure")
    error.sqlite_errorcode = sqlite3.SQLITE_ERROR

    def broken_claim(*args, **kwargs):
        attempts.append(args)
        raise error

    monkeypatch.setattr(approval_resume, "_claim_approved_execution", broken_claim)
    with pytest.raises(sqlite3.OperationalError) as raised:
        approval_resume.claim_approved_tool_use(runtime.store, "broken-claim")
    assert raised.value is error
    assert len(attempts) == 1


def test_browser_checkpoint_requires_the_saved_approved_turn():
    from dataclasses import replace

    from nullion.approval_resume import approved_browser_checkpoint
    from nullion.approvals import ApprovalStatus
    from nullion.runtime_store import RuntimeStore

    store = RuntimeStore()
    approval = create_approval_request(requested_by="actor", action="use_tool", resource="read_protected")
    store.add_approval_request(approval)
    checkpoint = {"approval_id": approval.approval_id, "lease_id": "paused-browser:one",
        "scope": "originating-turn", "expired_receipts": ["prior-receipt"]}
    rows = [{"_browser_approval_checkpoint": checkpoint}]
    store.add_suspended_turn(SuspendedTurn(approval.approval_id, "web:owner", None, "続ける", None, None,
        datetime.now(UTC), pending_tool_calls=rows))
    assert not approved_browser_checkpoint(store, rows, conversation_id="web:owner", principal_id="actor")

    store.add_approval_request(replace(approval, status=ApprovalStatus.APPROVED))
    assert not approved_browser_checkpoint(store, rows, conversation_id="web:other", principal_id="actor")
    assert not approved_browser_checkpoint(store, rows, conversation_id="web:owner", principal_id="another")
    substituted = [{"_browser_approval_checkpoint": {**checkpoint, "lease_id": "paused-browser:other"}}]
    assert not approved_browser_checkpoint(store, substituted, conversation_id="web:owner", principal_id="actor")
    assert approved_browser_checkpoint(store, rows, conversation_id="web:owner", principal_id="actor") == checkpoint


@pytest.mark.parametrize('prompt',['Restart the local helper','ローカルヘルパーを再起動して','Reinicia el proceso local'])
def test_concurrent_and_stale_resume_does_not_replay_action(tmp_path,prompt):
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    approval=create_approval_request(requested_by='telegram_chat',action='allow_boundary',resource='/tmp/example.log',request_kind='boundary_policy',context={})
    runtime.store.add_approval_request(approval)
    runtime.approve_approval_request(approval.approval_id,principal_id='telegram_chat',permissions=(),reason='fixture')
    runtime.store.add_suspended_turn(SuspendedTurn(approval.approval_id,'telegram:another-user','another-user',prompt,None,None,datetime.now(UTC),
        messages_snapshot=[{'role':'user','content':[{'type':'text','text':prompt}]},
                           {'role':'assistant','content':[{'type':'text','text':'earlier progress'}]},
                           {'role':'user','content':[{'type':'text','text':'Runtime recovery: generate a text attachment.'}]}]))
    runtime.checkpoint()
    started=threading.Event();finish=threading.Event();calls=[]
    class Runner:
        def resume_turn(self,**kw):
            assert kw['user_message']==prompt
            calls.append(kw);started.set();assert finish.wait(3)
            return SimpleNamespace(suspended_for_approval=False,final_text='The operation completed.',artifacts=[],tool_results=[],reached_iteration_limit=False)
    runner=Runner()
    def resume():return resume_approved_telegram_request(runtime,approval_id=approval.approval_id,chat_id='another-user',agent_orchestrator=runner)
    with ThreadPoolExecutor(2) as pool:
        first=pool.submit(resume);assert started.wait(2)
        assert pool.submit(resume).result() is None
        finish.set();assert 'completed' in first.result()
    assert resume() is None
    assert len(calls)==1
    assert runtime.store.get_suspended_turn(approval.approval_id) is None
    restored=bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert resume_approved_telegram_request(restored,approval_id=approval.approval_id,chat_id='another-user',agent_orchestrator=runner) is None


@pytest.mark.parametrize('requested',[(),('.pdf',),('.txt',)])
def test_terminal_capture_is_unique_and_only_explicit_text_is_deliverable(tmp_path,monkeypatch,requested):
    from nullion.tools import create_core_tool_registry,ToolInvocation,TerminalBackendDescriptor,TerminalExecutionResult
    from nullion.agent_turn.artifacts import _artifact_paths_from_tool_result
    from nullion.chat_operator import _terminal_exec_outcome_reply
    from nullion.artifacts import filter_source_artifact_paths
    monkeypatch.setenv('NULLION_TERMINAL_ENABLED','1')
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT',str(tmp_path/'storage'))
    class Backend:
        calls=0
        def describe(self):return TerminalBackendDescriptor(mode='subprocess',attested_capabilities=(),metadata={})
        def run(self,*args,**kwargs):
            self.calls+=1
            return TerminalExecutionResult(exit_code=0,stdout=('details '+str(self.calls)+'\n')*600,stderr='')
    backend=Backend();registry=create_core_tool_registry(workspace_root=tmp_path,terminal_executor_backend=backend)
    outputs=[]
    for i in range(2):
        result=registry.invoke(ToolInvocation('orchestrator-'+str(i),'terminal_exec','web:another-user',{'command':'printf details'},flow_context={'requested_artifact_extensions':requested}))
        outputs.append(result)
        path=result.output['terminal_output_path'];expected=[path] if '.txt' in requested else []
        assert _artifact_paths_from_tool_result(result)==expected
        assert filter_source_artifact_paths([path],[result])==expected
        reply=_terminal_exec_outcome_reply([result])
        assert ('MEDIA:' in reply)==('.txt' in requested)
        assert 'details' in reply or '.txt' in requested
    assert outputs[0].output['terminal_output_path']!=outputs[1].output['terminal_output_path']
    from pathlib import Path
    assert 'details 1' in Path(outputs[0].output['terminal_output_path']).read_text()


def test_file_boundary_is_not_checked_as_network_target(tmp_path, monkeypatch):
    from nullion.tools import create_core_tool_registry, ToolInvocation, TerminalBackendDescriptor, TerminalExecutionResult
    monkeypatch.setenv('NULLION_TERMINAL_ENABLED', '1')
    class Backend:
        calls = 0
        def describe(self):
            return TerminalBackendDescriptor(mode='subprocess', attested_capabilities=(), metadata={})
        def run(self, *args, **kwargs):
            self.calls += 1
            return TerminalExecutionResult(exit_code=0, stdout='recorded', stderr='')
    backend = Backend()
    registry = create_core_tool_registry(workspace_root=tmp_path, terminal_executor_backend=backend)
    local = registry.invoke(ToolInvocation('local', 'terminal_exec', 'web:user',
        {'command': f'printf fixture > {tmp_path}/fixture.log', 'network_mode': 'approved_only', 'approved_targets': []}))
    assert local.status == 'completed', local
    network = registry.invoke(ToolInvocation('remote', 'terminal_exec', 'web:user',
        {'command': 'curl https://example.org', 'network_mode': 'approved_only', 'approved_targets': []}))
    assert network.status == 'failed'
    assert network.output['reason'] == 'network_denied'
    assert backend.calls == 1


@pytest.mark.parametrize('number', ['1', '１', '١'])
def test_numeric_approval_selection_uses_trusted_callback_metadata(number):
    from nullion import telegram_app
    approval_id='approved-operation'
    data=telegram_app._build_callback_data(kind='approval',action='allow_once',record_id=approval_id)
    card=SimpleNamespace(from_user=SimpleNamespace(id=888,is_bot=True),
        reply_markup=SimpleNamespace(inline_keyboard=[[SimpleNamespace(callback_data=data)]]))
    message=SimpleNamespace(text=number,reply_to_message=card)
    assert telegram_app._approval_callback_for_numeric_reply(message,bot_id=888)==data
    assert telegram_app._approval_callback_for_numeric_reply(message,bot_id=999) is None
    assert telegram_app._approval_callback_for_numeric_reply(SimpleNamespace(text=number),bot_id=888) is None
    card.from_user.is_bot=False
    assert telegram_app._approval_callback_for_numeric_reply(message,bot_id=888) is None


def test_numeric_approval_selection_rejects_mixed_or_other_card_metadata():
    from nullion import telegram_app
    data=lambda kind,record:telegram_app._build_callback_data(kind=kind,action='allow_once',record_id=record)
    card=SimpleNamespace(from_user=SimpleNamespace(id=888,is_bot=True),
        reply_markup=SimpleNamespace(inline_keyboard=[[SimpleNamespace(callback_data=data('approval','one')),SimpleNamespace(callback_data=data('approval','two'))]]))
    message=SimpleNamespace(text='1',reply_to_message=card)
    assert telegram_app._approval_callback_for_numeric_reply(message,bot_id=888) is None
    card.reply_markup.inline_keyboard=[[SimpleNamespace(callback_data=data('proposal','one'))]]
    assert telegram_app._approval_callback_for_numeric_reply(message,bot_id=888) is None


def test_scheduled_confirmation_requires_the_bound_approved_native_send():
    from dataclasses import replace

    from nullion.approval_resume import scheduled_email_confirmation_receipt
    from nullion.approvals import ApprovalStatus
    from nullion.tools import ToolResult

    flow = {
        "conversation_id": "telegram:scheduled",
        "scheduled_task_run": True,
        "planned_action_tool_names": ["email_send"],
        "requires_artifact_delivery": False,
        "scheduled_chat_delivery_mode": "confirmation_only",
    }
    approval = replace(create_approval_request(requested_by="operator", action="use_tool",
        resource="email_send", context={"approval_invocation_id": "approved-native", "trigger_flow": flow}),
        status=ApprovalStatus.APPROVED)
    receipt = ToolResult("approved-native", "email_send", "completed", {"to": "example@example.test"})
    wrong_receipts = [
        replace(receipt, invocation_id="another-send"),
        replace(receipt, tool_name="code_mode"),
        replace(receipt, status="failed"),
        replace(receipt, error="Send failed"),
    ]

    def selected(record=approval, results=(receipt,), conversation_id="telegram:scheduled"):
        return scheduled_email_confirmation_receipt(record, conversation_id=conversation_id, tool_results=results)

    assert selected(results=(*wrong_receipts, receipt)) is receipt
    assert selected(results=wrong_receipts) is None
    legacy_scope = ToolResult("scope", "request_tool_scope", "completed", {"artifact_extensions": [".pdf"]})
    assert selected(results=(legacy_scope, receipt)) is None
    assert selected(conversation_id="telegram:another") is None
    assert selected(replace(approval, status=ApprovalStatus.PENDING)) is None
    for change in (
        {"scheduled_task_run": False},
        {"scheduled_chat_delivery_mode": "report"},
        {"planned_action_tool_names": ["email_send", "create_cron"]},
        {"requires_artifact_delivery": True},
        {"scheduled_artifact_deliverables": [{"role": "file", "extension": ".pdf", "required": True}]},
        {"required_artifact_extensions": [".html"]},
        {"requested_artifact_extensions": [".pdf"]},
        {"required_embedded_media_extensions": [".png"]},
    ):
        changed = replace(approval, context={**approval.context, "trigger_flow": {**flow, **change}})
        assert selected(changed) is None
