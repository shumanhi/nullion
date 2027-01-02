"""Exact approvals through the real Web action endpoint and SQLite runtime."""
import json
import os
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
import sqlite3
import threading

import pytest
from fastapi.testclient import TestClient

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


def email_fixture(tmp_path, monkeypatch, sender, channel="web"):
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolExecutor, ToolInvocation, ToolRegistry, ToolRiskLevel,
        ToolSideEffectClass, ToolSpec, _build_email_send_handler)
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate

    runtime = isolate(tmp_path, monkeypatch)
    principal = "web:exact-email" if channel == "web" else f"{channel}:123"
    owned = artifact_root_for_principal(principal)
    owned.mkdir(parents=True, exist_ok=True)
    html = owned / "report.html"
    html.write_text('<p>承認された本文</p><a href="https://example.test/">資料</a>', encoding="utf-8")
    registry = ToolRegistry(filesystem_allowed_roots=[owned])
    registry.register(ToolSpec("email_send", "Send reviewed email", ToolRiskLevel.HIGH,
        ToolSideEffectClass.ACCOUNT_WRITE, True, 10, permission_scope="exact_invocation"),
        _build_email_send_handler(sender))
    runtime.active_tool_registry = registry
    invocation = ToolInvocation("native-email-action", "email_send", principal,
        {"to": "reader@example.test", "subject": "レポート", "html_path": str(html)})
    return runtime, registry, ToolExecutor(store=runtime.store, registry=registry), invocation, html


@pytest.mark.parametrize("changed", [None, "html", "attachment", "legacy"])
def test_approve_email_sends_exact_bytes_or_refuses_mutation(tmp_path, monkeypatch, changed):
    from nullion.web_app import create_app
    sent = []

    def sender(message, attachments):
        sent.append(message.get_body(preferencelist=("html",)).get_content())
        return {"message": "Sent approved email", "message_id": "native-fixture-message"}

    runtime, registry, executor, invocation, html = email_fixture(tmp_path, monkeypatch, sender)
    attachment = html.with_name("figures.txt")
    attachment.write_bytes(b"reviewed attachment")
    invocation = replace(invocation, arguments={**invocation.arguments, "attachment_paths": [str(attachment)]})
    report = executor.invoke(invocation)
    assert report.output["reason"] == "approval_required"
    preview = Path(report.output["html_preview_path"]).read_text(encoding="utf-8")
    assert "承認された本文" in preview
    approval_id = report.output["approval_id"]
    if changed == "html":
        html.write_text("<p>Changed after approval preview.</p>", encoding="utf-8")
    elif changed == "attachment":
        attachment.write_bytes(b"changed attachment")
    elif changed == "legacy":
        approval = runtime.store.get_approval_request(approval_id)
        context = {key: value for key, value in approval.context.items() if key != "reviewed_email_files"}
        runtime.store.add_approval_request(replace(approval, context=context))

    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client:
        approved = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
        assert approved.status_code == 200, approved.text
        assert approved.json()["ok"]
        duplicate = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
        assert duplicate.json()["already_handled"] is True
    if changed:
        assert sent == []
        expected_error = "Request a fresh draft" if changed == "legacy" else "changed after review"
        assert expected_error in approved.json()["resumed_text"]
    else:
        assert len(sent) == 1 and "承認された本文" in sent[0]
        assert "email sent" in approved.json()["resumed_text"].lower()
    expected_reason = "email_source_not_reviewed" if changed == "legacy" else "approval_already_used"
    assert executor.invoke(invocation).output["reason"] == expected_reason


@pytest.mark.parametrize("lock_clears", [True, False])
def test_web_approved_email_retries_contended_native_claim_once(tmp_path, monkeypatch, lock_clears):
    from nullion import approval_resume
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.sqlite_connections import sqlite_connection
    from nullion.web_app import create_app

    sent = []
    contention = []

    def sender(message, _attachments):
        assert contention == [sqlite3.SQLITE_BUSY]
        sent.append(message["Subject"])
        return {"message_id": "after-native-claim-retry"}

    runtime, registry, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender)
    approval_id = executor.invoke(invocation).output["approval_id"]
    monkeypatch.setattr(approval_resume, "_NATIVE_CLAIM_INITIAL_WAIT_SECONDS", 0)

    @contextmanager
    def claim_connection(*args, **kwargs):
        block_retry = not lock_clears and len(contention) == 1 and kwargs.get("timeout") == approval_resume._CLAIM_WAIT_SECONDS
        if kwargs.get("timeout") != 0 and not block_retry:
            with sqlite_connection(*args, **kwargs) as connection:
                yield connection
            return
        # The outer Web continuation claim has already committed. Hold an
        # independent writer through the first exact action claim transaction.
        assert approval_resume.approval_resume_claimed(runtime, approval_id)
        with sqlite_connection(runtime.checkpoint_path, timeout=0) as writer:
            writer.execute("BEGIN IMMEDIATE")
            try:
                with sqlite_connection(*args, **{**kwargs, "timeout": 0}) as connection:
                    yield connection
            except sqlite3.OperationalError as error:
                contention.append(error.sqlite_errorcode & 0xFF)
                assert sent == []
                raise

    monkeypatch.setattr(approval_resume, "sqlite_connection", claim_connection)
    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client:
        approved = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
        assert approved.status_code == 200, approved.text

    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    if not lock_clears:
        assert "action did not start" in approved.json()["resumed_text"]
        assert contention == [sqlite3.SQLITE_BUSY, sqlite3.SQLITE_BUSY]
        assert sent == []
        assert not approval_resume.approval_resume_claimed(restarted, "tool-use:" + approval_id)
        assert any(event.payload.get("reason") == "approval_execution_claim_busy"
                   for event in runtime.store.list_events())
        return

    assert "email sent" in approved.json()["resumed_text"].lower()
    assert approval_resume.approval_resume_claimed(restarted, "tool-use:" + approval_id)
    with TestClient(create_app(restarted, orchestrator=None, registry=registry)) as client:
        duplicate = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
        assert duplicate.json()["already_handled"] is True
    assert sent == ["レポート"]


@pytest.mark.parametrize("brief_lock", [True, False])
def test_web_approval_waits_for_durable_decision_before_sending(tmp_path, monkeypatch, brief_lock):
    from nullion import runtime_persistence
    from nullion.approvals import ApprovalStatus
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.sqlite_connections import sqlite_connection
    from nullion.web_app import create_app

    sent = []

    def sender(message, _attachments):
        durable = bootstrap_persistent_runtime(runtime.checkpoint_path).store
        assert durable.get_approval_request(approval_id).status is ApprovalStatus.APPROVED
        assert any(grant.approval_id == approval_id for grant in durable.list_permission_grants())
        sent.append(message["Subject"])
        return {"message_id": "durable-approved-email"}

    runtime, registry, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender)
    approval_id = executor.invoke(invocation).output["approval_id"]
    runtime.checkpoint(force=True)
    other = bootstrap_persistent_runtime(runtime.checkpoint_path)
    url = f"/api/approve/{approval_id}"
    monkeypatch.setattr(runtime_persistence, "_APPROVAL_DECISION_FIRST_WAIT", 0)
    if brief_lock:
        commit = runtime_persistence._commit_ordinary_approval_decision
        errors = []

        def compete_on_first_attempt(*args, timeout, **kwargs):
            if timeout > 0:
                return commit(*args, timeout=timeout, **kwargs)
            with sqlite_connection(runtime.checkpoint_path, timeout=0) as writer:
                writer.execute("BEGIN IMMEDIATE")
                try:
                    return commit(*args, timeout=timeout, **kwargs)
                except sqlite3.OperationalError as error:
                    errors.append(error.sqlite_errorcode & 0xFF)
                    assert runtime.store.get_approval_request(approval_id).status is ApprovalStatus.PENDING
                    assert runtime.store.list_permission_grants() == [] and sent == []
                    raise

        monkeypatch.setattr(runtime_persistence, "_commit_ordinary_approval_decision", compete_on_first_attempt)
        with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client:
            approved = client.post(url, json={"mode": "once"})
        assert errors == [sqlite3.SQLITE_BUSY]
    else:
        monkeypatch.setattr(runtime_persistence, "_APPROVAL_DECISION_RETRY_WAIT", 0)
        with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client:
            with sqlite_connection(runtime.checkpoint_path, timeout=0) as writer:
                writer.execute("BEGIN IMMEDIATE")
                busy = client.post(url, json={"mode": "once"})
                assert busy.status_code == 503, busy.text
                assert busy.json()["retryable"] is True
                assert busy.json()["code"] == "approval_decision_not_committed"
                assert "try the same decision" in busy.json()["error"].lower()
            assert runtime.store.get_approval_request(approval_id).status is ApprovalStatus.PENDING
            assert runtime.store.list_permission_grants() == [] and sent == []
            durable = bootstrap_persistent_runtime(runtime.checkpoint_path).store
            assert durable.get_approval_request(approval_id).status is ApprovalStatus.PENDING
            assert durable.list_permission_grants() == []
        # A different runtime can now safely commit and resume the same review.
        monkeypatch.setattr(runtime_persistence, "_APPROVAL_DECISION_RETRY_WAIT", 1)
        with TestClient(create_app(other, orchestrator=None, registry=registry)) as client:
            approved = client.post(url, json={"mode": "once"})

    assert approved.status_code == 200, approved.text
    assert "email sent" in approved.json()["resumed_text"].lower()
    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client:
        assert client.post(url, json={"mode": "once"}).json()["already_handled"] is True
    assert sent == ["レポート"]


def test_web_approval_button_retries_a_proven_uncommitted_decision(tmp_path, monkeypatch):
    from nullion import runtime_persistence
    from nullion.approvals import ApprovalStatus
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.sqlite_connections import sqlite_connection
    from nullion.web_app import create_app
    from playwright.sync_api import expect
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    sent = []
    def sender(message, _attachments):
        sent.append(message['Subject'])
        return {'message_id': 'sent-after-retry'}

    runtime, registry, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender)
    approval_id = executor.invoke(invocation).output['approval_id']
    runtime.checkpoint(force=True)
    monkeypatch.setattr(runtime_persistence, '_APPROVAL_DECISION_FIRST_WAIT', 0)
    monkeypatch.setattr(runtime_persistence, '_APPROVAL_DECISION_RETRY_WAIT', 0)
    commit = runtime_persistence._commit_ordinary_approval_decision
    attempts = []

    def contend_first_decision(*args, **kwargs):
        attempts.append(args[2].approval_id)
        if len(attempts) <= 2:
            with sqlite_connection(runtime.checkpoint_path, timeout=0) as writer:
                writer.execute('BEGIN IMMEDIATE')
                return commit(*args, **kwargs)
        return commit(*args, **kwargs)

    monkeypatch.setattr(runtime_persistence, '_commit_ordinary_approval_decision', contend_first_decision)
    with _UvicornThread(create_app(runtime, orchestrator=None, registry=registry), _free_port()) as server:
        pw, browser, page, errors = _open_page(server.base_url)
        try:
            page.locator('#attention-chip').click()
            card = page.locator(f'#attention-body .approval-panel-card[data-approval-id="{approval_id}"]')
            expect(card).to_be_visible(timeout=10000)
            statuses = []
            page.on('response', lambda response: statuses.append(response.status)
                    if response.url.endswith('/api/approve/' + approval_id) else None)
            with page.expect_response(lambda response: response.url.endswith('/api/approve/' + approval_id)
                                      and response.status == 200):
                card.get_by_role('button', name='Send email', exact=True).click()
            expect(card).to_have_count(0, timeout=10000)
            assert statuses == [503, 200] and attempts == [approval_id] * 3
            other_errors = [error for error in errors
                            if '(Service Unavailable)' not in error or '/api/approve/' + approval_id not in error]
            assert not other_errors
        finally:
            browser.close()
            pw.stop()
    durable = bootstrap_persistent_runtime(runtime.checkpoint_path).store
    assert durable.get_approval_request(approval_id).status is ApprovalStatus.APPROVED
    assert sent == ['レポート']


def test_orphaned_approval_snapshot_cannot_send_email(tmp_path, monkeypatch):
    from datetime import UTC, datetime
    from nullion.approval_resume import approval_resume_claimed
    from nullion.suspended_turns import SuspendedTurn
    from nullion.web_app import create_app

    writes = []
    runtime, registry, _, invocation, _ = email_fixture(tmp_path, monkeypatch,
        lambda *args: writes.append(args))
    approval_id = 'absent-review'
    runtime.store.add_suspended_turn(SuspendedTurn(approval_id=approval_id,
        conversation_id=invocation.principal_id, chat_id=invocation.principal_id, message='資料を送信。',
        request_id=None, message_id=None, created_at=datetime.now(UTC),
        messages_snapshot=[{'role':'user','content':'資料を送信。'}]))

    class ModelMustRemainUnused:
        model_client = None
        def run_turn(self, **kwargs):
            pytest.fail('A stale approval must not reopen execution')

    with TestClient(create_app(runtime, orchestrator=ModelMustRemainUnused(), registry=registry)) as api:
        result = api.post('/api/approve/'+approval_id, json={'mode':'once'})
    assert result.status_code == 410 and result.json()['stale'] is True
    assert not writes and not approval_resume_claimed(runtime, approval_id)
    assert runtime.store.get_suspended_turn(approval_id) is not None


def test_fresh_draft_reviews_changed_file_while_previous_card_is_pending(tmp_path, monkeypatch):
    from nullion.web_app import create_app

    sent = []
    def sender(message, attachments):
        sent.append(message.get_body(preferencelist=("html",)).get_content())
        return {"message_id": "fixture-new-draft"}

    runtime, registry, executor, invocation, html = email_fixture(tmp_path, monkeypatch, sender)
    original = executor.invoke(invocation).output
    html.write_text("<p>改訂版</p>", encoding="utf-8")
    revised = executor.invoke(replace(invocation, invocation_id="revised-email-action")).output
    assert original["approval_id"] != revised["approval_id"]
    assert "改訂版" in Path(revised["html_preview_path"]).read_text(encoding="utf-8")
    assert runtime.store.get_approval_request(original["approval_id"]).status.value == "pending"
    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client:
        response = client.post(f"/api/approve/{revised['approval_id']}", json={"mode": "once"})
        assert response.json()["ok"], response.text
    assert len(sent) == 1 and "改訂版" in sent[0]


def test_web_to_telegram_approval_keeps_health_responsive_and_resumes_without_model(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from datetime import UTC, datetime
    from nullion.runtime_store import SuspendedTurn
    from nullion.web_app import create_app
    import nullion.telegram_entrypoint as entrypoint

    entered, release = threading.Event(), threading.Event()
    sent, delivered = [], []

    def sender(message, attachments):
        entered.set()
        assert release.wait(8)
        sent.append(message.get_body(preferencelist=("html",)).get_content())
        return {"message": "Sent approved email", "message_id": "native-fixture-message"}

    async def deliver(token, chat_id, text, **kwargs):
        delivered.append(text)
        return True

    runtime, registry, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender, "telegram")
    requested = executor.invoke(invocation)
    approval_id = requested.output["approval_id"]
    # Existing approvals can have a missing model snapshot or incomplete
    # pending receipts. The persisted native approval still owns the exact send.
    runtime.store.add_suspended_turn(SuspendedTurn(approval_id=approval_id,
        conversation_id=invocation.principal_id, chat_id="123", message="資料を送信してください。",
        request_id=None, message_id=None, created_at=datetime.now(UTC)))
    runtime.checkpoint()
    monkeypatch.setenv("NULLION_TELEGRAM_BOT_TOKEN", "fixture-only")
    monkeypatch.setattr(entrypoint, "_send_operator_telegram_delivery", deliver)
    assert runtime.store.get_approval_request(approval_id).status.value == "pending"
    conversation_id = "web:approval-desk"
    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client, ThreadPoolExecutor() as pool:
        call = pool.submit(client.post, f"/api/approve/{approval_id}", json={"mode": "once", "progress_conversation_id": conversation_id})
        try:
            assert entered.wait(5)
            assert pool.submit(client.get, "/api/health").result(timeout=2).status_code == 200
            progress = client.get("/api/chat/progress", params={
                "conversation_id": conversation_id, "turn_id": f"approval:{approval_id}",
            })
            assert progress.json()["active"] and "approved action" in progress.json()["text"]
        finally:
            release.set()
        response = call.result(timeout=8)
    assert response.json()["ok"] and len(delivered) == 1
    assert len(sent) == 1 and "承認された本文" in sent[0]


@pytest.mark.parametrize("suspended", [False, True])
def test_web_approval_publishes_owned_progress_during_delivery(tmp_path, monkeypatch, suspended):
    from concurrent.futures import ThreadPoolExecutor
    from datetime import UTC, datetime
    from nullion.runtime_store import SuspendedTurn
    from nullion.web_app import create_app

    entered, release = threading.Event(), threading.Event()

    def sender(message, attachments):
        entered.set()
        assert release.wait(8)
        return {"message": "Sent approved email", "message_id": "native-fixture-message"}

    runtime, registry, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender)
    approval_id = executor.invoke(invocation).output["approval_id"]
    if suspended:
        runtime.store.add_suspended_turn(SuspendedTurn(
            approval_id=approval_id, conversation_id=invocation.principal_id, chat_id=None,
            message="資料を送信してください。", request_id=None, message_id=None, created_at=datetime.now(UTC),
        ))
    params = {"conversation_id": invocation.principal_id, "turn_id": f"approval:{approval_id}"}
    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client, ThreadPoolExecutor() as pool:
        call = pool.submit(client.post, f"/api/approve/{approval_id}", json={"mode": "once"})
        try:
            assert entered.wait(5)
            progress = pool.submit(client.get, "/api/chat/progress", params=params).result(timeout=2)
            assert progress.status_code == 200
            assert progress.json()["active"] and "approved action" in progress.json()["text"]
            other = client.get("/api/chat/progress", params={**params, "conversation_id": "web:other"})
            assert other.json()["active"] is False
        finally:
            release.set()
        response = call.result(timeout=8)
        assert "email sent" in response.json()["resumed_text"].lower()
        assert client.get("/api/chat/progress", params=params).json()["active"] is False


def test_web_rejection_keeps_health_responsive_and_denies_review(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from nullion import runtime as decision_runtime
    from nullion.web_app import create_app

    def unexpected_send(*args):
        pytest.fail("Declining a review must not send the draft")

    runtime, registry, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, unexpected_send)
    approval_id = executor.invoke(invocation).output["approval_id"]
    entered, release = threading.Event(), threading.Event()
    deny = decision_runtime.deny

    def slow_deny(*args, **kwargs):
        entered.set()
        assert release.wait(8)
        return deny(*args, **kwargs)

    monkeypatch.setattr(decision_runtime, "deny", slow_deny)
    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client, ThreadPoolExecutor() as pool:
        call = pool.submit(client.post, f"/api/reject/{approval_id}")
        try:
            assert entered.wait(5)
            assert runtime.store.get_approval_request(approval_id).status.value == "pending"
            assert pool.submit(client.get, "/api/health").result(timeout=2).status_code == 200
        finally:
            release.set()
        assert call.result(timeout=8).json()["ok"]
    assert runtime.store.get_approval_request(approval_id).status.value == "denied"


@pytest.mark.parametrize("first_action", ["approve", "reject"])
def test_web_approval_and_rejection_have_one_winner(tmp_path, monkeypatch, first_action):
    from concurrent.futures import ThreadPoolExecutor
    import nullion.runtime as decision_runtime
    from nullion.web_app import create_app

    sent = []
    def sender(message, attachments):
        sent.append(message["Subject"])
        return {"message_id": "fixture-decision-race"}

    runtime, registry, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender)
    approval_id = executor.invoke(invocation).output["approval_id"]
    entered, release, competing = threading.Event(), threading.Event(), threading.Event()
    other_action = "reject" if first_action == "approve" else "approve"
    first_transition = "approve" if first_action == "approve" else "deny"
    other_transition = "approve_approval_request" if other_action == "approve" else "deny_approval_request"
    transition = getattr(decision_runtime, first_transition)
    other_transition_func = getattr(type(runtime), other_transition)

    def pause_transition(*args, **kwargs):
        entered.set()
        assert release.wait(8)
        return transition(*args, **kwargs)

    def observe_competing_request(*args, **kwargs):
        competing.set()
        return other_transition_func(*args, **kwargs)

    monkeypatch.setattr(decision_runtime, first_transition, pause_transition)
    monkeypatch.setattr(type(runtime), other_transition, observe_competing_request)
    with TestClient(create_app(runtime, orchestrator=None, registry=registry)) as client, ThreadPoolExecutor() as pool:
        first = pool.submit(client.post, f"/api/{first_action}/{approval_id}", json={"mode": "once"})
        try:
            assert entered.wait(5)
            second = pool.submit(client.post, f"/api/{other_action}/{approval_id}", json={"mode": "once"})
            assert competing.wait(5)
            assert not second.done()
        finally:
            release.set()
        assert first.result(timeout=8).status_code == 200
        assert second.result(timeout=8).status_code == 409

    expected = "approved" if first_action == "approve" else "denied"
    assert runtime.store.get_approval_request(approval_id).status.value == expected
    assert len(sent) == (1 if expected == "approved" else 0)


@pytest.mark.parametrize("checkpoint_suffix", [".db", ".json"])
def test_allow_once_does_not_cover_second_action_and_two_drafts_do_not_reconcile(tmp_path, monkeypatch, checkpoint_suffix):
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.tools import ToolExecutor, ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate

    runtime = isolate(tmp_path, monkeypatch)
    from nullion.runtime import bootstrap_persistent_runtime
    if checkpoint_suffix == ".json":
        runtime = bootstrap_persistent_runtime(tmp_path / "runtime.json")
    registry = ToolRegistry()
    writes = []

    def provider(invocation):
        writes.append(invocation.arguments["summary"])
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"ok": True})

    registry.register(ToolSpec("write_reviewed_event", "Create calendar event", ToolRiskLevel.HIGH,
        ToolSideEffectClass.ACCOUNT_WRITE, True, 5), provider)
    executor = ToolExecutor(store=runtime.store, registry=registry)
    a = ToolInvocation("event-a", "write_reviewed_event", "web:exact-calendar", {"summary": "会議 A"})
    b = replace(a, invocation_id="event-b", arguments={"summary": "会議 B"})
    a_review, b_review = executor.invoke(a), executor.invoke(b)
    assert a_review.output["approval_id"] != b_review.output["approval_id"]
    approve_request_with_mode(runtime, a_review.output["approval_id"], source="web", mode="once")
    assert runtime.reconcile_effectively_approved_pending_approvals() == []
    assert runtime.store.get_approval_request(b_review.output["approval_id"]).status.value == "pending"
    assert executor.invoke(b).status == "denied"
    completed = executor.invoke(a)
    assert completed.status == "completed", completed.error
    assert executor.invoke(a).output["reason"] == "approval_already_used"
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert ToolExecutor(store=restarted.store, registry=registry).invoke(a).output["reason"] == "approval_already_used"
    assert writes == ["会議 A"]


@pytest.mark.parametrize("line_fails", [False, True])
def test_telegram_approval_shows_progress_before_exact_email_delivery(tmp_path, monkeypatch, line_fails):
    """The line shows before the mail goes. If it cannot be shown, the approved mail goes all the same."""
    import asyncio
    from datetime import UTC, datetime
    from types import SimpleNamespace
    from nullion.runtime_store import SuspendedTurn
    from nullion.config import NullionSettings, TelegramSettings
    from nullion import telegram_app
    from tests.telegram_status_line import edited_words, status_line_bot

    progress_published = threading.Event()
    views, card_edits, sent = [], [], []

    def sender(message, attachments):
        assert line_fails or progress_published.wait(8), "Approval did not publish progress while the provider was working"
        sent.append(message.get_body(preferencelist=("html",)).get_content())
        return {"message": "Sent approved email", "message_id": "native-fixture-message"}

    runtime, _, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender, "telegram")
    approval_id = executor.invoke(invocation).output["approval_id"]
    runtime.store.add_suspended_turn(SuspendedTurn(approval_id=approval_id,
        conversation_id=invocation.principal_id, chat_id="123", message="資料を送ってください。",
        request_id=None, message_id=None, created_at=datetime.now(UTC)))
    runtime.checkpoint()

    class Notice:
        async def edit_text(self, text, **kwargs):
            views.append(edited_words(text, kwargs))

        async def delete(self):
            pass

    class Message:
        chat = SimpleNamespace(id=123, send_action=lambda **_: asyncio.sleep(0))
        message_id = 7
        is_topic_message = False

        def get_bot(self):
            if line_fails:
                raise RuntimeError("The line cannot be shown")
            return status_line_bot(self.reply_text)

        async def edit_text(self, text, **kwargs):
            card_edits.append(text)

        async def reply_text(self, text, **kwargs):
            views.append(text)
            if "Continuing the approved action" in text:
                progress_published.set()
            return Notice()

    class Query:
        message = Message()
        from_user = SimpleNamespace(id=123)
        data = telegram_app._build_callback_data(kind="approval", action="allow_once", record_id=approval_id)

        async def answer(self, *args, **kwargs):
            pass

    settings = NullionSettings(telegram=TelegramSettings(
        bot_token="123456:synthetic", operator_chat_id="123", chat_enabled=True))
    service = telegram_app.ChatOperatorService(runtime, "123456:synthetic", "123", settings)
    asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=Query()), None))
    assert len(sent) == 1 and "承認された本文" in sent[0]
    assert any("Continuing the approved action" in text for text in views) is not line_fails
    assert any("email sent" in text.lower() for text in views)
    assert any("email" in text.lower() for text in card_edits)
    assert not any("Approved web access" in text for text in card_edits)


@pytest.mark.parametrize("mode", ["native", "compacted", "missing_and_timeout", "web_missing",
    "missing_journal", "web_missing_journal", "foreign_journal", "used_journal",
    "telegram_report", "web_report", "telegram_mixed", "web_mixed", "edited", "web_edited",
    "telegram_mixed_rejected", "telegram_mixed_native", "web_mixed_native",
    "web_mixed_files", "telegram_mixed_files", "web_producer", "web_producer_changed", "web_producer_batch",
    "telegram_files_missing", "web_files_missing", "telegram_files_foreign", "web_files_foreign",
    "web_native_missing_snapshot", "web_native_changed", "telegram_native_missing_snapshot",
    "cross_confirmed", "cross_missing", "cross_rejected", "cross_unknown", "foreign_target",
    "failed_send", "no_suspension", "web_no_suspension"])
def test_scheduled_email_approval_sends_the_original_draft_once(tmp_path, monkeypatch, mode):
    import json

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_operator import resume_approved_telegram_request
    from nullion import cron_execution_tools
    from nullion.crons import CronJob
    from nullion.runtime import bootstrap_persistent_runtime
    from test_scheduled_report_completion import run_scheduled, telegram_boundary, text_response, tool_response
    from tests.workflow_provider_protocol import workflow_provider_reply

    sent = []

    def sender(message, attachments):
        sent.append((message["Subject"], message.get_body(preferencelist=("html",)).get_content()))
        if mode == "failed_send":
            raise TimeoutError("No acknowledgement")
        return {"message_id": "scheduled-email-receipt"}

    channel = "web" if mode.startswith("web_") else "telegram"
    no_suspension = mode in {"no_suspension", "web_no_suspension"}
    edited = mode in {"edited", "web_edited"}
    missing_transcript = mode in {"web_native_missing_snapshot", "web_native_changed", "telegram_native_missing_snapshot"}
    producer = missing_transcript or mode in {"web_producer", "web_producer_changed", "web_producer_batch"}
    restore_error = mode in {"telegram_files_missing", "web_files_missing", "telegram_files_foreign", "web_files_foreign"}
    replaced = mode in {"web_producer_changed", "web_native_changed"}
    with_files = mode in {"web_mixed_files", "telegram_mixed_files"} or producer or restore_error
    native_mixed = mode in {"web_mixed_native", "telegram_mixed_native"} or producer
    cross = mode.startswith("cross_")
    rejected_report = mode in {"telegram_mixed_rejected", "cross_rejected", "cross_unknown", "cross_missing"}
    use_code_mode = mode not in {"native", "failed_send"} and not (no_suspension or native_mixed)
    receipt_only = mode in {"telegram_report", "web_report", "failed_send"} or edited or no_suspension
    mixed_delivery = mode in {"telegram_mixed", "web_mixed", "foreign_target"} or cross or native_mixed or rejected_report or with_files
    report_reply = receipt_only or mixed_delivery
    telegram_callback = channel == "telegram" and (mixed_delivery or mode == "telegram_report")
    runtime, registry, _, invocation, _ = email_fixture(tmp_path, monkeypatch, sender, channel)
    alter_journal = restore_error or mode in {"missing_journal", "web_missing_journal", "foreign_journal", "used_journal"}
    if alter_journal or report_reply:
        registry.get_spec("email_send").capability_tags = ("connector", "email", "account_write")
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if use_code_mode else "off")
    monkeypatch.setenv("NULLION_MODEL_TOOL_INPUT_HISTORY_MAX_CHARS", "2000")
    monkeypatch.setattr(cron_execution_tools, "_connected_connector_provider_summaries", lambda _: ({
        "provider_id": "fixture-mail",
        "display_name": "Fixture Mail",
        "permission_mode": "write",
    },))
    body = ('<!doctype html><html><head><meta charset="utf-8"><title>日次レポート</title></head>'
        '<body><p>承認された日次レポート</p><p>確認済みの記録 ' + 'x' * 3000 + '</p></body></html>')
    draft = {"to": "reader@example.test", "subject": "日次レポート", "html_body": body}
    chat_files, uploaded = {}, {}
    if with_files:
        from nullion.artifacts import artifact_root_for_principal

        directory = artifact_root_for_principal(invocation.principal_id)
        chat_files = {directory / "summary.csv": b"summary,1", directory / "detail.csv": b"detail,2"}
        if producer:
            from datetime import UTC, datetime
            from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
            from nullion.tools import ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler

            runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
                "report-file-write", GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.FILESYSTEM_ACCESS,
                PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
            registry.register(ToolSpec("file_write", "Write the report", ToolRiskLevel.LOW,
                ToolSideEffectClass.WRITE, False, 10, capability_tags=("local_files",),
                produced_artifact_extensions=(".csv",),
                input_schema={"type": "object", "properties": {"path": {"type": "string"},
                    "content": {"type": "string"}}, "required": ["path", "content"]}),
                _build_file_write_handler(allowed_roots=(directory,)))
            chat_files = {directory / "detail.csv": b"name,price\nrecord,2\n"}
            if mode == "web_producer_batch":
                chat_files[directory / "detail.csv"] += b"row,3\n" * 500
        else:
            for path, data in chat_files.items():
                path.write_bytes(data)
            draft["attachment_paths"] = [str(directory / "summary.csv")]
    job = CronJob(id="daily-email", name="日次レポート", schedule="0 * * * *",
        task="確認済みの日次レポートをメールで送信してください。"
        + ("このチャットにも要点を表示してください。" if mixed_delivery else "")
        + ("このチャットに明細の CSV を添付してください。" if producer else ""),
        artifact_delivery_options={"artifact_deliverables": [{"role": "file", "extension": ".csv"}]} if producer else {},
        delivery_channel=channel, delivery_target=invocation.principal_id if channel == "web" else "123")

    class StartModel:
        def create(self, **kwargs):
            system = str(kwargs.get("system") or "")
            if "available_connector_providers" in system and "response_schema" in system:
                return text_response(json.dumps({"requires_account_connector": True,
                    "provider_ids": ["fixture-mail"], "confidence": 1,
                    "write_tool_names": ["email_send"], "delivery_mode": "report_each_run",
                    **({"chat_delivery_mode": "confirmation_only" if receipt_only else "report"}
                       if report_reply else {})}))
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            if producer and not (directory / "detail.csv").exists():
                path, data = next(iter(chat_files.items()))
                calls = tool_response("file_write", {"path": str(path), "content": data.decode()})
                if mode == "web_producer_batch":
                    calls["content"].extend(tool_response("email_send", draft)["content"])
                return calls
            if use_code_mode:
                return tool_response("code_mode", {"tool_names": ["email_send"],
                    "code": f"call_tool('email_send', {draft!r})"})
            return tool_response("email_send", draft)

    from nullion import crons
    from nullion.cron_scheduler_state import load_jobs
    monkeypatch.setattr(crons, "_runtime_db_path", lambda: runtime.checkpoint_path)
    job.last_run = "2026-12-15T18:00:00+00:00"
    job.last_result = "running"
    assert crons._save_crons_db([job])
    deliveries, send = telegram_boundary(monkeypatch)
    observations = []

    def notified(*_):
        from nullion.tracker_status import tracker_statuses
        current, = load_jobs(runtime.checkpoint_path)
        state = tracker_statuses(runtime.checkpoint_path, (current,), reconcile=False)[job.id]
        observations.append((current.last_result, state["last_outcome"]))

    pending = run_scheduled(job, StartModel(), runtime, registry, send,
        agent_conversation_id=invocation.principal_id, notify_approval_required=notified)
    assert pending.get("suspended_for_approval"), pending
    assert observations == [("waiting_for_approval", "waiting_for_approval")]
    approval_id = pending["approval_id"]
    approval = runtime.store.get_approval_request(approval_id)
    assert approval.requested_by == invocation.principal_id
    assert approval.context["tool_arguments"] == draft
    if producer:
        saved = runtime.store.get_suspended_turn(approval_id)
        captured, = [row for row in saved.pending_tool_calls if row.get("tool_name") == "file_write"]
        assert captured["status"] == "completed" and captured["response_requirements"]["_scheduled_producer_bytes"]
        path, = chat_files
        assert path.read_bytes() == chat_files[path]
        if replaced:
            path.write_bytes(b"name,price\nsubstitution,999\n")
    elif with_files:
        # Restore pre-approval producer receipts as they were at the pause.
        # Only one CSV belongs to the reviewed email. Both belong in chat.
        from nullion.artifacts import file_digest
        from nullion.artifact_lifecycle import record_delivery_manifest
        from nullion.agent_turn.state import _serialize_pending_tool_calls
        from nullion.tools import ToolResult

        producers = []
        for path in chat_files:
            receipt = ToolResult(path.stem, "spreadsheet_create", "completed", {"artifact_path": str(path)})
            record_delivery_manifest([receipt], [str(path)], review_status="approved",
                verified_digests={str(path.resolve()): file_digest(path)})
            producers.append(receipt)
        saved = runtime.store.get_suspended_turn(approval_id)
        runtime.store.add_suspended_turn(replace(saved, pending_tool_calls=[
            *_serialize_pending_tool_calls(producers), *saved.pending_tool_calls]))
        flow = {**approval.context["trigger_flow"], "requires_artifact_delivery": True,
                "required_artifact_extensions": [".csv"]}
        runtime.store.add_approval_request(replace(approval, context={**approval.context, "trigger_flow": flow}))
    if report_reply:
        assert approval.context["trigger_flow"]["scheduled_chat_delivery_mode"] == (
            "confirmation_only" if receipt_only else "report"
        )
    preview = Path(approval.context["html_preview_path"]).read_text(encoding="utf-8")
    assert body in preview
    assert not sent and not deliveries
    if use_code_mode:
        suspended = runtime.store.get_suspended_turn(approval_id)
        block = suspended.messages_snapshot[-1]["content"][-1]
        assert block["input"]["history_compaction"]["original_json_chars"] > 2000
        if mode in {"missing_and_timeout", "web_missing"}:
            runtime.store.add_suspended_turn(replace(suspended, messages_snapshot=None))
    if missing_transcript:
        original = runtime.store.get_suspended_turn(approval_id)
        runtime.store.add_suspended_turn(replace(original, messages_snapshot=None))
    if no_suspension:
        runtime.store.remove_suspended_turn(approval_id)
    runtime.checkpoint(force=True)
    if edited:
        crons.update_cron(job.id, name="改訂後の予定")
    if alter_journal:
        import sqlite3
        from nullion.code_mode_sessions import checkpoint_reference

        flow = runtime.store.get_approval_request(approval_id).context["trigger_flow"]
        assert flow["scheduled_task_run"] is True
        assert flow["conversation_id"] == suspended.conversation_id
        assert flow["planned_action_tool_names"] == ["email_send"], flow["planned_action_tool_names"]
        assert flow["requires_artifact_delivery"] is with_files
        assert any(row.get("invocation_id") == approval.context["approval_invocation_id"]
                   and row.get("status") == "denied" for row in suspended.pending_tool_calls), [
            (row.get("tool_name"), row.get("status"), row.get("invocation_id")) for row in suspended.pending_tool_calls]
        identity = checkpoint_reference(suspended.pending_tool_calls)
        assert identity
        with sqlite3.connect(runtime.checkpoint_path) as db:
            if mode in {"foreign_journal", "web_files_foreign", "telegram_files_foreign"}:
                cursor = db.execute("UPDATE code_mode_sessions SET payload=json_set(payload,'$.owner[0]',?) WHERE id=?",
                    ("another-owner", identity))
            else:
                cursor = db.execute("DELETE FROM code_mode_sessions WHERE id=?", (identity,))
            assert cursor.rowcount == 1
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    restarted.active_tool_registry = registry
    if channel == "telegram" and not telegram_callback:
        restarted.approve_approval_request(approval_id, principal_id=invocation.principal_id,
            permissions=["tool:email_send"])
    if mode == "used_journal":
        from nullion.approval_resume import claim_approved_tool_use
        assert claim_approved_tool_use(restarted.store, approval_id)

    emitted_reports = []
    resume_model_calls = []
    transcript = []

    class ResumeModel:
        def create(self, **kwargs):
            resume_model_calls.append(True)
            if mode == "web_producer_batch":
                from nullion.model_clients import OpenAIChatCompletionsModelClient

                transcript.append(OpenAIChatCompletionsModelClient._serialize_messages(kwargs["messages"]))
            assert not alter_journal
            assert sent, "The exact reviewed send must run before any model call"
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            if mode == "missing_and_timeout":
                raise TimeoutError("Synthetic timeout after acknowledged send")
            if report_reply:
                emitted_reports.append(True)
                return text_response(json.dumps({"format": "nullion.report.v1",
                    "text": "確認済みの航空券レポート",
                    "message": {"summary": "確認済みの航空券レポート", "detail_level": "compact",
                        "sections": [], "sources": [], "shared_details": [],
                        "footer": "比較結果と運賃の内訳。 Message ID: scheduled-email-receipt"}}, ensure_ascii=False))
            return text_response("Email sent.")

    runner = AgentOrchestrator(model_client=ResumeModel())
    if cross:
        from nullion import telegram_entrypoint
        from nullion.web_app import create_app
        from nullion.delivery_acknowledgement import UnconfirmedDelivery

        attempts = []
        async def deliver(token, chat_id, text, **kwargs):
            attempts.append((chat_id, text))
            current, = load_jobs(restarted.checkpoint_path)
            assert current.last_result == "waiting_for_approval"
            if mode == "cross_unknown":
                raise UnconfirmedDelivery(status="unconfirmed")
            if rejected_report:
                return False
            deliveries.append(text)
            return True

        monkeypatch.setattr(telegram_entrypoint, "_send_operator_telegram_delivery", deliver)
        monkeypatch.setenv("NULLION_TELEGRAM_BOT_TOKEN", "" if mode == "cross_missing" else "123456:synthetic")
        with TestClient(create_app(restarted, runner, registry)) as client:
            response = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
            assert response.status_code == 200 and response.json()["ok"], response.text
            reply = response.json()["resumed_text"]
            assert "比較結果と運賃の内訳" in reply, reply
            assert ("couldn't confirm" in reply) is rejected_report
            assert client.post(f"/api/approve/{approval_id}", json={"mode": "once"}).json()["already_handled"]
        assert len(attempts) == (0 if mode == "cross_missing" else 1)
        assert all(chat == "123" and "比較結果と運賃の内訳" in text for chat, text in attempts)
    elif channel == "web":
        from nullion.web_app import _remember_web_chat_turn, create_app

        if report_reply and not no_suspension:
            from nullion.chat_operator import _approval_resume_source

            restarted.process_conversation_message(conversation_id=invocation.principal_id,
                user_message="別の会話", turn_id="unrelated-web-turn")
            _remember_web_chat_turn(restarted, conversation_id=invocation.principal_id,
                conversation_turn_id="unrelated-web-turn",
                user_message="別の会話", assistant_reply="別の応答")
            receipt_source = _approval_resume_source(restarted, restarted.store.get_approval_request(approval_id),
                restarted.store.get_suspended_turn(approval_id))
            assert receipt_source is not None and receipt_source.turn_id != "unrelated-web-turn"

        with TestClient(create_app(restarted, runner, registry)) as client:
            result = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
            assert result.json()["ok"], result.text
            reply = result.json()["resumed_text"]
            if with_files:
                descriptors = result.json()["resume"]["artifacts"]
                assert len(descriptors) == (0 if replaced or restore_error else len(chat_files)), result.text
                for descriptor in descriptors:
                    response = client.get(descriptor["url"])
                    assert response.status_code == 200
                    uploaded[descriptor["name"]] = response.content
            if receipt_only and not (no_suspension or edited):
                assert result.json()["resume"]["artifacts"] == []
                assert result.json()["resume"]["turn_id"] == receipt_source.turn_id
            if report_reply and not (no_suspension or edited):
                events = restarted.store.list_recent_conversation_events(
                    invocation.principal_id, event_type="conversation.chat_turn", limit=6)
                receipt_event = next(row for row in events
                                     if (row.get("approval_resume") or {}).get("approval_id") == approval_id)
                assert receipt_event["turn_id"] == receipt_source.turn_id
                assert any(row.get("turn_id") == "unrelated-web-turn" and row.get("assistant_reply") == "別の応答"
                           for row in events)
                assert any(row["user"] == "Scheduled task approval — 日次レポート"
                           for row in restarted.list_conversation_chat_turns(invocation.principal_id))
            duplicate = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
            assert duplicate.json()["already_handled"] is True
    elif telegram_callback:
        import asyncio
        from types import SimpleNamespace
        from nullion import telegram_app
        from nullion.config import NullionSettings, TelegramSettings

        class Message:
            chat = SimpleNamespace(id=123, send_action=lambda **_: asyncio.sleep(0))
            message_id = 7

            async def edit_text(self, text, **kwargs):
                pass

            async def reply_text(self, text, **kwargs):
                if "比較結果と運賃の内訳" in text:
                    current, = load_jobs(restarted.checkpoint_path)
                    assert current.last_result == "waiting_for_approval"
                    if rejected_report:
                        raise PermissionError("The recipient could not be reached")
                deliveries.append(text)
                return self

            async def reply_document(self, document, **kwargs):
                assert with_files
                filename = kwargs.get("filename") or getattr(document, "filename", None) or Path(document.name).name
                raw = getattr(document, "input_file_content", document)
                assert filename not in uploaded
                uploaded[filename] = raw if isinstance(raw, bytes) else raw.read()
                if kwargs.get("caption"):
                    deliveries.append(kwargs["caption"])
                return self

            async def delete(self):
                pass

        async def answer(*args, **kwargs):
            pass

        query = SimpleNamespace(message=Message(), from_user=SimpleNamespace(id=123), answer=answer,
            data=telegram_app._build_callback_data(kind="approval", action="allow_once", record_id=approval_id))
        settings = NullionSettings(telegram=TelegramSettings(
            bot_token="123456:synthetic", operator_chat_id="123", chat_enabled=True))
        service = telegram_app.ChatOperatorService(restarted, "123456:synthetic", "123", settings,
            agent_orchestrator=runner)
        if mode == "foreign_target":
            outcome, _ = telegram_app._execute_decision_action(service, kind="approval",
                action="allow_once", record_id=approval_id, chat_id="456")
            assert outcome == "Already handled"
            assert restarted.store.get_approval_request(approval_id).status.value == "pending"
            assert not sent
        asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=query), None))
        asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=query), None))
        reply = "\n".join(deliveries) if with_files else deliveries[-1] if deliveries else ""
        if receipt_only:
            assert sum("EMAIL SENT" in text for text in deliveries) == 1, deliveries
    else:
        reply = resume_approved_telegram_request(restarted, approval_id=approval_id, chat_id="123",
            agent_orchestrator=runner)
    if edited:
        assert not sent
        assert "sent to" not in (reply or "").lower()
        current, = load_jobs(restarted.checkpoint_path)
        assert current.name == "改訂後の予定" and current.last_result != "ok"
        return
    if mode == "failed_send":
        assert len(sent) == 1 and "sent to" not in (reply or "").lower()
        current, = load_jobs(restarted.checkpoint_path)
        assert current.last_result == "error: approved send unconfirmed"
        from nullion.tracker_status import tracker_statuses
        health = tracker_statuses(restarted.checkpoint_path, (current,), reconcile=False)[job.id]
        assert not health["last_delivery_succeeded"] and health["last_outcome"] != "waiting_for_approval"
        return
    if restore_error or mode == "foreign_journal":
        from nullion.tracker_status import tracker_statuses

        if mode == "foreign_journal":
            assert "couldn’t resume the saved program" in reply

        assert not sent and not uploaded and not resume_model_calls
        assert reply and "sent to" not in reply.casefold()
        assert restarted.store.get_suspended_turn(approval_id) is None
        current, = load_jobs(restarted.checkpoint_path)
        assert current.last_result == "error: approved send unconfirmed" and current.last_run == job.last_run
        health = tracker_statuses(restarted.checkpoint_path, (current,), reconcile=False)[job.id]
        assert not health["last_delivery_succeeded"] and health["last_outcome"] != "waiting_for_approval"
        return
    if mode == "web_producer_batch":
        batch = next(messages for messages in transcript if any(
            r.get("tool_call_id") == "email_send-call" for r in messages))
        from collections import Counter

        calls = Counter(c["id"] for row in batch for c in row.get("tool_calls", []))
        results = Counter(r["tool_call_id"] for r in batch if r["role"] == "tool")
        assert calls == results and calls["file_write-call"] == calls["email_send-call"] == 1
        receipt, = (r["content"] for r in batch if r.get("tool_call_id") == "file_write-call")
        assert "skipped" not in receipt and "completed" in receipt, receipt
    if mode == "used_journal":
        assert "already used" in reply
        assert not sent
        return
    if mode == "missing_and_timeout":
        assert "The follow-up response timed out." in reply
    if mixed_delivery:
        assert emitted_reports
    if with_files:
        assert uploaded == ({} if replaced else {path.name: data for path, data in chat_files.items()}), (reply, uploaded)
        assert reply.count("比較結果と運賃の内訳") == 1 and reply.upper().count("EMAIL SENT") == 1, reply
    if receipt_only:
        assert resume_model_calls == []
        from html import unescape

        said = unescape(reply)
        assert "EMAIL SENT: 日次レポート" in said and "To reader@example.test." in said, said
    if rejected_report:
        assert not any("比較結果と運賃の内訳" in part for part in deliveries)
    elif mixed_delivery:
        assert "比較結果と運賃の内訳" in reply and "nullion.report.v1" not in reply
    else:
        assert "email sent" in reply.lower()
    assert [(subject, html.strip()) for subject, html in sent] == [(draft["subject"], preview.strip())]
    assert any(event.payload.get("tool_name") == "email_send" and event.payload.get("status") == "completed"
        and event.payload.get("invocation_id") == approval.context["approval_invocation_id"]
        for event in restarted.store.list_events())
    assert len(restarted.store.list_approval_requests()) == 1
    if channel == "telegram":
        assert resume_approved_telegram_request(restarted, approval_id=approval_id, chat_id="123",
            agent_orchestrator=runner) is None
    assert len(sent) == 1
    if mode in {"missing_journal", "web_missing_journal"}:
        current = next(row for row in load_jobs(restarted.checkpoint_path) if row.id == job.id)
        assert current.last_result == "error: email sent, chat report unconfirmed"
    if receipt_only or mixed_delivery:
        import time
        from nullion.cron_scheduler_state import checkpoint_run_outcome
        # While the database is busy, the result is saved a moment later.
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and next(row for row in load_jobs(restarted.checkpoint_path)
                                                   if row.id == job.id).last_result == "waiting_for_approval":
            time.sleep(0.05)
        checkpoint_run_outcome(restarted.checkpoint_path, job, "waiting_for_approval")
        current = next(row for row in load_jobs(restarted.checkpoint_path) if row.id == job.id)
        missing = rejected_report or replaced
        assert current.last_result == ("error: email sent, chat report unconfirmed" if missing else "ok")
        assert current.last_run == job.last_run
        from nullion.tracker_status import tracker_statuses
        health = tracker_statuses(restarted.checkpoint_path, (current,), reconcile=False)[job.id]
        assert health["last_outcome"] == ("incomplete" if missing else "succeeded")
        assert health["last_delivery_succeeded"] is not missing


def test_email_approval_is_claimed_before_provider_call_across_runtime_instances(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from nullion.approval_decisions import approve_request_with_mode
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolExecutor

    entered, release = threading.Event(), threading.Event()
    sent = []

    def sender(message, attachments):
        sent.append(message["Subject"])
        entered.set()
        assert release.wait(8)
        return {"message_id": "single-delivery"}

    runtime, registry, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender)
    approval_id = executor.invoke(invocation).output["approval_id"]
    approve_request_with_mode(runtime, approval_id, source="web", mode="once")
    runtime.checkpoint(force=True)
    second = bootstrap_persistent_runtime(runtime.checkpoint_path)
    second_executor = ToolExecutor(store=second.store, registry=registry)

    with ThreadPoolExecutor() as pool:
        winner = pool.submit(executor.invoke, invocation)
        try:
            assert entered.wait(5)
            duplicate = second_executor.invoke(invocation)
            assert duplicate.output.get("reason") == "approval_already_used"
            assert sent == ["レポート"]
        finally:
            release.set()
        assert winner.result(timeout=8).status == "completed"

    unrelated = second_executor.invoke(replace(invocation, invocation_id="unrelated-email-action"))
    assert unrelated.output["reason"] == "approval_required"
    assert unrelated.output["approval_id"] != approval_id
    assert sent == ["レポート"]


@pytest.mark.asyncio
async def test_deep_agent_exact_email_resumes_once_after_restart(tmp_path, monkeypatch):
    from nullion.deep_agent_runner import _pending_approval_from_tool_results
    from nullion.langchain_adapters import nullion_tools_as_langchain_tools
    from nullion.runtime import bootstrap_persistent_runtime

    sent = []

    def sender(message, _attachments):
        sent.append(message.get_body(preferencelist=("html",)).get_content())
        return {"message_id": "fixture-deep-agent-email"}

    runtime, registry, _, invocation, _ = email_fixture(tmp_path, monkeypatch, sender)
    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    flow = {"conversation_id": invocation.principal_id, "original_user_message": "確認してメールを送信"}
    observed = []

    def harness(store, session=None):
        return nullion_tools_as_langchain_tools(registry, allowed_tools=["email_send"],
            principal_id=invocation.principal_id, cleanup_scope="exact-email-fixture",
            policy_store=store, tool_result_callback=observed.append,
            tool_flow_context={**flow, "code_mode_session_id": session})[0]

    program = harness(runtime.store)
    with pytest.raises(ValueError, match="Unexpected Code Mode arguments"):
        await program.ainvoke({"tool_names": ["email_send"], "code": "1",
            "_approved_call": {"tool_name": "email_send", "invocation_id": invocation.invocation_id}})
    assert not runtime.store.list_approval_requests() and not sent
    arguments = {**invocation.arguments, "to": ("reader@example.test",)}
    response = await program.ainvoke({"tool_names": ["email_send"],
        "code": f"call_tool('email_send', {arguments!r})"})
    assert json.loads(response)["output"]["reason"] == "code_mode_awaiting_approval"
    pending = _pending_approval_from_tool_results(observed)
    assert pending and not sent
    approval_id = pending["approval_id"]
    approval = runtime.store.get_approval_request(approval_id)
    session = json.loads(response)["output"]["session_id"]
    runtime.checkpoint(force=True)
    restarted = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    restarted.approve_approval_request(approval_id, principal_id=invocation.principal_id,
        decision_mode="once", permissions=["tool:email_send"])
    observed.clear()
    resumed = harness(restarted.store, session)
    await resumed.coroutine._nullion_code_mode_resume()
    assert len(sent) == 1 and "承認された本文" in sent[0]
    assert [a.approval_id for a in restarted.store.list_approval_requests()] == [approval_id]
    assert _pending_approval_from_tool_results(observed) is None
    assert any(r.status == "completed" and r.invocation_id == approval.context["approval_invocation_id"] for r in observed)
    with pytest.raises(RuntimeError, match="not resumable"):
        await resumed.coroutine._nullion_code_mode_resume()
    assert len(sent) == 1


@pytest.mark.parametrize("channel", ["slack", "discord"])
def test_numeric_approval_resumes_the_exact_displayed_request(tmp_path, monkeypatch, channel):
    from nullion import messaging_turn_graph as graph
    from nullion.approval_resume import ScheduledReportPublication
    from nullion.config import load_settings
    from nullion.messaging_adapters import MessagingIngress, execute_platform_reply_delivery
    from nullion.telegram_app import ChatOperatorService
    import asyncio

    sent = []
    def sender(message, attachments):
        sent.append(str(message["Subject"]))
        return {"message_id": "approved-id"}

    runtime, _, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender, channel)
    principal = f"{channel}:123"
    invocation = replace(invocation, principal_id=principal, arguments={
        "to": "inbox@example.test", "subject": "確認済み", "html_body": "<p>一</p>"})
    pending_id = executor.invoke(invocation).output["approval_id"]
    runtime.checkpoint()
    monkeypatch.setenv(f"NULLION_{channel.upper()}_OPERATOR_USER_ID", "123")
    service = ChatOperatorService(runtime, "", None, load_settings(), chat_channels=(channel,))
    delivered = []
    async def respond(text):
        delivered.append(text)
        return True

    async def run(command, target="ABC", *, quote=None):
        turn = MessagingIngress(channel=channel, user_id="123", delivery_target_id=target, is_private=True,
            text=command, request_id=f"{channel}-{len(delivered)}",
            reply_context={"reply_to_message_id":quote} if quote is not None else None)
        reports = ScheduledReportPublication(channel, target)
        result = await asyncio.to_thread(reports.run, graph.run_messaging_turn_graph, service, turn)
        shown = await execute_platform_reply_delivery(result.reply, channel=channel, target_id=target,
            principal_id=principal, send_text=respond, delivered_message_id=lambda: str(len(delivered)))
        assert shown.ok
        graph.publish_approval_review(service, turn, result, shown.receipt)
        await reports.finish(shown.receipt)
        return result

    review = asyncio.run(run("/approvals"))
    assert review.access_review.records[0].approval_id == pending_id
    # Moving the inbox while the user reads it must not authorize the new row.
    second = executor.invoke(replace(invocation, invocation_id="newer-action",
        arguments={**invocation.arguments, "subject":"二"})).output["approval_id"]
    runtime.checkpoint()
    asyncio.run(run("/approve 1", "other-channel"))
    asyncio.run(run("/approve 1", quote="unrelated-list"))
    assert not sent
    asyncio.run(run("/approve 1"))
    assert sent == ["確認済み"], delivered
    assert runtime.store.get_approval_request(second).status.value == "pending"
    assert "確認済み" in delivered[-1]
    asyncio.run(run("/approve 1"))
    assert len(sent) == 1


@pytest.mark.parametrize("channel", ["telegram", "slack", "discord", "web"])
@pytest.mark.parametrize("case", ["delivered", "missing", "changed", "partial"])
def test_scheduled_approval_requires_its_report_bytes(tmp_path, monkeypatch, channel, case):
    import asyncio
    from nullion import approval_resume, crons
    from nullion.approvals import ApprovalStatus
    from nullion.artifacts import artifact_root_for_principal
    from nullion.cron_scheduler_state import load_jobs
    from nullion.messaging_adapters import execute_platform_reply_delivery, VerifiedUploadChanged
    from nullion.scheduled_budget import job_binding
    from nullion.tools import ToolResult
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from types import SimpleNamespace

    runtime = isolate(tmp_path, monkeypatch)
    principal = channel + ":123"
    job = crons.CronJob(id="audit", name="日次報告", task="送信とこのチャットの資料",
        schedule="0 * * * *", delivery_channel=channel, delivery_target="123")
    job.last_run = "2026-12-15T18:00:00+00:00"
    job.last_result = "waiting_for_approval"
    assert crons._save_crons_db([job])
    flow = {"conversation_id": principal, "cron_id": job.id, "scheduled_job_binding": job_binding(job),
        "scheduled_task_run": True, "planned_action_tool_names":["email_send"],
        "requires_artifact_delivery": True, "required_artifact_extensions": [".csv"],
        "scheduled_chat_delivery_mode":"report"}
    approval = SimpleNamespace(status=ApprovalStatus.APPROVED, action="use_tool", resource="email_send",
        context={"trigger_flow":flow, "approval_invocation_id":"send"})
    receipt = ToolResult("send","email_send","completed",{"message_id":"mail-ack"})
    directory = artifact_root_for_principal(principal)
    directory.mkdir(exist_ok=True, parents=True)
    path = directory/"summary.csv"
    data = "id,name\n1,曜日\n".encode()
    path.write_bytes(data)
    # Seal the selected content at the producer before crossing the adapter.
    from nullion.artifacts import file_digest
    from nullion.artifact_lifecycle import record_delivery_manifest
    produced = ToolResult("export", "spreadsheet_create", "completed", {"artifact_path":str(path)})
    record_delivery_manifest([produced], [str(path)], review_status="approved",
        verified_digests={str(path.resolve()):file_digest(path)})
    approval_resume.settle_scheduled_action(runtime.store, approval, receipt)
    assert load_jobs(runtime.checkpoint_path)[0].last_result == "waiting_for_approval"
    if case == "missing":
        path.unlink()
    reports = approval_resume.ScheduledReportPublication(channel, "123")
    selected = [str(path)]
    results = [produced]
    if case == "partial":
        survivor = directory/"detail.csv"
        survivor.write_bytes(b"detail,2")
        detail = ToolResult("detail", "spreadsheet_create", "completed", {"artifact_path": str(survivor)})
        record_delivery_manifest([detail], [str(survivor)], review_status="approved",
            verified_digests={str(survivor.resolve()): file_digest(survivor)})
        results.append(detail)
        selected.append(str(survivor))
        path.write_bytes(b"replacement")
    args = dict(conversation_id=principal, fulfilled=True)
    report = approval_resume.scheduled_approval_report(approval, conversation_id=principal,
                                                       tool_results=(*results, receipt))
    assert report is not None
    uploads = []
    if channel == "web":
        from nullion import web_app
        from nullion.tools import ToolRegistry
        if case == "changed":
            path.write_bytes(b"other")
        from nullion.artifact_lifecycle import publication_file_digests
        verified = publication_file_digests(selected, report.results)
        descriptors = web_app._web_artifact_descriptors(runtime, selected, principal_id=principal,
                                                        verified_digests=verified)
        assert len(descriptors) == int(case in {"delivered", "partial"})
        paths = web_app._web_result_artifact_paths(descriptors)
        approval_resume.settle_prepared_report(runtime.store, approval, report, artifact_paths=paths,
            web_published=True, **args)
        if case in {"delivered", "partial"}:
            with TestClient(web_app.create_app(runtime, None, ToolRegistry())) as client:
                response = client.get(descriptors[0]["url"])
                assert response.status_code == 200
                uploads.append(response.content)
                Path(paths[0]).write_bytes(b"new,unrelated")
                assert client.get(descriptors[0]["url"]).status_code == 404
    else:
        reports.run(approval_resume.settle_prepared_report, runtime.store, approval, report,
                    artifact_paths=tuple(selected), **args)
        if case == "missing":
            from nullion.messaging_adapters import prepare_reply_for_platform_delivery
            path.write_bytes(data)
            masked = prepare_reply_for_platform_delivery("報告\nMEDIA:"+str(path), principal_id=principal,
                exact_artifact_paths=reports.upload_options["exact_artifact_paths"])
            assert masked.attachments == ()
            asyncio.run(reports.finish())
        if case != "missing":
            assert load_jobs(runtime.checkpoint_path)[0].last_result == "waiting_for_approval"
            if case == "changed":
                path.write_bytes(b"other")

            async def upload(text, files):
                uploads.extend(p.read_bytes() for p in files)
                return True

            async def send_text(text):
                return True

            async def publish():
                from nullion.messaging_adapters import DeliveryContract
                result = None
                try:
                    result = await execute_platform_reply_delivery(
                        "報告", channel=channel, target_id="123", principal_id=principal,
                        delivery_contract=reports.delivery_contract(DeliveryContract.message_only()),
                        send_text=send_text, send_attachments=upload, **reports.upload_options)
                except VerifiedUploadChanged:
                    assert case == "changed"
                finally:
                    await reports.finish(result.publication_receipt if result else None)
            asyncio.run(publish())
    current, = load_jobs(runtime.checkpoint_path)
    assert uploads == {"delivered": [data], "partial": [b"detail,2"]}.get(case, [])
    assert current.last_result == ("ok" if case == "delivered" else "error: email sent, chat report unconfirmed")


@pytest.mark.parametrize("case", [
    "native", "program", "error", "twice", "native_twice", "reject_batch", "external", "reject", "queued_restart",
    "stale", "first_error", "second_error", "program_second_error", "deny_second", "program_deny_second",
    "slack", "discord", "repeat",
])
def test_delegated_approval_survives_admission_delay_and_restart_without_new_execution(tmp_path, monkeypatch, case):
    """Real dispatch, approval HTTP route, SQLite and transport bytes, with only the provider and mail sink local."""
    import asyncio
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.task_decomposer import DagPlan, DecomposedTask
    from nullion.task_queue import TaskPriority, TaskStatus
    from nullion.web_app import create_app

    sent, attempted_subjects = [], []
    done = threading.Event()

    def sender(message, _attachments):
        attempted_subjects.append(str(message["Subject"]))
        sent.append(message.get_body(preferencelist=("html",)).get_content())
        done.set()
        if len(sent) == {"first_error":1, "second_error":2, "program_second_error":2}.get(case):
            raise RuntimeError("mail transport failed")
        return {"message_id": "delivered-fixture"}

    native_pair = case in {"native_twice", "reject_batch", "stale", "first_error", "second_error", "deny_second"}
    deny_second = case in {"deny_second", "program_deny_second"}
    reject = case in {"reject", "reject_batch"}
    external = case in {"external", "queued_restart", "slack", "discord"} or reject
    program = case in {"program", "error", "twice", "program_second_error", "program_deny_second"}
    channel = case if case in {"slack", "discord"} else ("telegram" if external else "web")
    runtime, registry, _, invocation, _ = email_fixture(tmp_path, monkeypatch, sender, channel)
    owner = invocation.principal_id
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if program else "off")
    monkeypatch.delenv("NULLION_DEEP_AGENTS_MODEL", raising=False)

    class Provider:
        calls = 0

        def create(self, **kw):
            self.calls += 1
            if self.calls == 1:
                code = f"call_tool('email_send', {invocation.arguments!r})"
                if case in {"twice", "program_second_error", "program_deny_second"}:
                    second = dict(invocation.arguments, subject="二番目")
                    code += f"\ncall_tool('email_send', {second!r})"
                if case == "error":
                    code += "\nprint(1/0)"
                op = {"tool_names": ["email_send"], "code": code}
                actions = [{"type": "tool_use", "id": "send",
                    "name": "code_mode" if program else "email_send", "input": op if program else invocation.arguments}]
                if native_pair:
                    actions.append({"type": "tool_use", "id": "second", "name": "email_send",
                                    "input": dict(invocation.arguments, subject="二番目")})
                return {"stop_reason": "tool_use", "content": actions}
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "承認待ち"}]}

    async def joined(agent):
        for members in list((agent._runner_tasks_by_group or {}).values()):
            await asyncio.gather(*list(members.values()))

    def drain(agent):
        asyncio.run_coroutine_threadsafe(joined(agent), agent._dispatcher_loop).result(timeout=40)

    from nullion.context_bus import ContextBus

    publications = []
    publish = ContextBus.publish

    def observe_publication(self, name, value, **ownership):
        publications.append((name, ownership["task_id"]))
        return publish(self, name, value, **ownership)

    monkeypatch.setattr(ContextBus, "publish", observe_publication)
    request = "このメールを送る"
    model = Provider()
    agent = AgentOrchestrator(model_client=model)
    agent.set_deliver_fn(lambda *a, **kw: True)
    agent.set_checkpoint_fn(runtime.checkpoint)
    try:
        task = DecomposedTask("送信", request, ["email_send"], TaskPriority.NORMAL, [], None, "receipt")
        agent.dispatch_request_sync(conversation_id=owner, principal_id=owner, user_message=request,
            tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store,
            single_task_fast_path=False, dag_plan=DagPlan("sequential_mission", [task]))
        drain(agent)
        pending, = agent.get_status(conversation_id=owner)
        assert pending.status == TaskStatus.WAITING_INPUT, pending.result
        key = pending.result.resume_token["approval_id"]
        assert key and not sent and not publications
        held = runtime.store.get_suspended_turn(key)
        assert held.delegated_group and held.pending_tool_calls
        if native_pair:
            # Native calls can pause in either order. Only the saved approval
            # identifies which exact action can execute first.
            approved_subjects = {r["output"]["approval_id"]:r["arguments"]["subject"]
                                 for r in held.pending_tool_calls if r["status"] == "denied"}
            pending_ids = set(approved_subjects)
            assert key in pending_ids and len(pending_ids) == 2
        assert "pending_tool_calls" not in pending.metadata
        runtime.checkpoint(force=True)
    finally:
        agent.shutdown_dispatcher_sync()

    restarted = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    restarted.active_tool_registry = registry
    previous_calls = model.calls
    stale = bootstrap_persistent_runtime(tmp_path / "runtime.db") if case == "stale" else None
    published = []
    def delivery(_owner, text, **options):
        if not (options.get("is_status") or options.get("is_question")):
            published.append(text)
        return True

    resumed = AgentOrchestrator(model_client=model)
    resumed._runner_semaphore = asyncio.Semaphore(0)
    resumed.set_deliver_fn(delivery)
    resumed.set_checkpoint_fn(restarted.checkpoint)
    resumed._delivery_surface = channel
    web = AgentOrchestrator(model_client=model) if external else resumed
    web._delivery_surface = "web"
    reviewer = bootstrap_persistent_runtime(tmp_path / "runtime.db") if external else restarted
    reviewer.active_tool_registry = registry
    try:
        with TestClient(create_app(reviewer, orchestrator=web, registry=registry)) as client:
            from nullion.chat_store import get_chat_store

            store = get_chat_store()
            if not external:
                # Observe the real Web sink before the history store can coalesce duplicates.
                sink = web._deliver_fn

                def observed(conv, text, **options):
                    ok = sink(conv, text, **options)
                    delivery(conv, text, **options)
                    return ok

                web.set_deliver_fn(observed)
            route = f"/api/{'reject' if reject else 'approve'}/{key}"
            approved = client.post(route, json={"mode": "once"})
            assert approved.status_code == 200 and approved.json()["ok"], approved.text
            if external:
                assert not sent and not web.get_status(conversation_id=owner)
                if not reject:
                    assert "saved for the original chat" in str(approved.json().get("resume")), approved.text
                asyncio.run(resumed._apply_delegated_decisions(restarted))
                if reject:
                    cancelled, = resumed.get_status(conversation_id=owner)
                    assert cancelled.status == TaskStatus.CANCELLED
                    assert restarted.store.get_suspended_turn(key) is None
                    assert not sent and model.calls == previous_calls
                    if native_pair:
                        from nullion.approvals import ApprovalStatus
                        for decision in pending_ids:
                            assert restarted.store.get_suspended_turn(decision) is None
                            assert restarted.store.get_approval_request(decision).status is ApprovalStatus.DENIED
                    return
            else:
                assert "Continuing" in str(approved.json().get("resume")), approved.text
            assert not sent and restarted.store.get_suspended_turn(key).pending_tool_calls
            if case == "repeat":
                repeated = client.post(route, json={"mode": "once"})
                assert "already continuing" in str(repeated.json().get("resume")), repeated.text
                assert not sent
            if case == "queued_restart":
                # The old worker never obtained a permit. The new one must be
                # able to import the approval and execute it exactly once.
                resumed.shutdown_dispatcher_sync()
                restarted = bootstrap_persistent_runtime(tmp_path / "runtime.db")
                restarted.active_tool_registry = registry
                resumed = AgentOrchestrator(model_client=model)
                resumed._delivery_surface = channel
                resumed.set_checkpoint_fn(restarted.checkpoint)
                resumed.set_deliver_fn(delivery)
                asyncio.run(resumed._apply_delegated_decisions(restarted))
                assert resumed._dispatcher_loop is not None
            else:
                resumed._dispatcher_loop.call_soon_threadsafe(resumed._runner_semaphore.release)
            drain(resumed)
            result, = resumed.get_status(conversation_id=owner)
            assert done.is_set() and "承認された本文" in sent[0], result.result
            more = deny_second or case in {"twice", "native_twice", "stale", "second_error", "program_second_error"}
            if more:
                assert result.status == TaskStatus.WAITING_INPUT, result.result
                new_key = result.result.resume_token["approval_id"]
                assert key != new_key and len(sent) == 1
                assert not published
                if stale:
                    stale.checkpoint(force=True)
                    disk = bootstrap_persistent_runtime(tmp_path / "runtime.db")
                    saved = disk.store.get_suspended_turn(new_key)
                    assert saved.resume_token["approval_id"] == new_key and saved.delegated_group
                decision = "reject" if deny_second else "approve"
                approved = client.post(f"/api/{decision}/{new_key}", json={"mode": "once"})
                assert approved.json()["ok"], approved.text
                if deny_second:
                    asyncio.run(resumed._apply_delegated_decisions(restarted))
                drain(resumed)
                result, = resumed.get_status(conversation_id=owner)
            if case == "first_error":
                assert result.status == TaskStatus.FAILED and result.result.status == "failure", result.result
                assert not any(restarted.store.get_suspended_turn(k) for k in pending_ids)
            elif deny_second:
                assert result.status == TaskStatus.CANCELLED and result.result.status == "partial", result.result
            elif case in {"error", "second_error", "program_second_error"}:
                assert result.status == TaskStatus.FAILED and result.result.status == "partial", result.result
                assert result.result.output and result.result.error
            else:
                assert result.status == TaskStatus.COMPLETE, result.result
            assert restarted.store.get_suspended_turn(key) is None
            client.post(route, json={"mode": "once"})
            drain(resumed)
            assert len(sent) == (2 if more and not deny_second else 1) and model.calls == previous_calls
            assert len(published) == 1 and published[0], published
            if not external:
                rows = store.load_messages(owner)
                assert sum(row["text"] == published[0] for row in rows) == 1, rows
            task_id = result.task_id
            expected = [(f"task_result:{task_id}", task_id), ("receipt", task_id)]
            assert publications == (expected if result.status == TaskStatus.COMPLETE else []), publications
            if native_pair:
                assert attempted_subjects[0] == approved_subjects[key]
            if more:
                first, second = ((approved_subjects[key], approved_subjects[new_key])
                                 if native_pair else ("レポート", "二番目"))
                assert {first, second} == {"レポート", "二番目"}
                assert attempted_subjects == ([first] if deny_second else [first, second])
                assert published[0].count(first) == 1, published
                successful = case in {"twice", "native_twice", "stale"}
                assert published[0].count(second) == int(successful), published
    finally:
        if external:
            web.shutdown_dispatcher_sync()
        resumed.shutdown_dispatcher_sync()
