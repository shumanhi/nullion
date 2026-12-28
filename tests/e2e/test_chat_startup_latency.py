"""Real chat ingress/SQLite with a slow external key-storage boundary.

Telegram cases cover its handler and transport contract, not a live user app.
"""
import asyncio
from dataclasses import replace
from datetime import UTC, datetime
import json
import os
import time
from types import SimpleNamespace

import pytest

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker E2E')


@pytest.mark.parametrize('surface',['web','telegram'])
def test_changed_memory_snapshot_has_bounded_pre_model_latency_and_owner_isolation(tmp_path,monkeypatch,surface,record_property):
    from fastapi.testclient import TestClient
    from nullion import runtime_persistence as persistence
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.memory import UserMemoryEntry, UserMemoryKind
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate,text
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime=isolate(tmp_path,monkeypatch)
    monkeypatch.setenv('NULLION_CHAT_STARTUP_WARMUP','0')
    monkeypatch.setenv('NULLION_MEMORY_ENABLED','true')
    monkeypatch.setenv('NULLION_KEY_STORAGE','local')
    for index in range(49):
        runtime.store.add_user_memory_entry(UserMemoryEntry(str(index),'workspace:workspace_admin',
            UserMemoryKind.FACT,'記録'+str(index),'観測'+str(index)))
    consent=UserMemoryEntry('consent','workspace:workspace_admin',UserMemoryKind.PREFERENCE,
        'consent','Confirm before sending. Revision 0')
    runtime.store.add_user_memory_entry(consent)
    runtime.store.add_user_memory_entry(UserMemoryEntry('other','workspace:other',UserMemoryKind.PREFERENCE,
        'private','OTHER_OWNER_PRIVATE_VALUE'))
    runtime.checkpoint(force=True)
    load=persistence._runtime_memory_cipher_for;loads=[]
    def slow_key_storage(path):
        loads.append(path)
        time.sleep(.05)
        return load(path)
    monkeypatch.setattr(persistence,'_runtime_memory_cipher_for',slow_key_storage)
    class Model:
        revision=0
        calls=0
        def create(self,**kwargs):
            protocol=workflow_provider_reply(kwargs,completion=True)
            if protocol is not None:return protocol
            self.calls+=1
            packet=json.dumps(kwargs.get('messages'),ensure_ascii=False)
            assert 'Confirm before sending. Revision '+str(self.revision) in packet
            assert 'OTHER_OWNER_PRIVATE_VALUE' not in packet
            return text('Acknowledged revision '+str(self.revision)+'.')
    model=Model();samples=[];registry=ToolRegistry()
    with TestClient(create_app(runtime,AgentOrchestrator(model_client=model),registry)) as api:
        if surface=='telegram':
            from nullion.config import load_settings
            from nullion.telegram_app import ChatOperatorService
            settings=load_settings(env={'NULLION_TELEGRAM_BOT_TOKEN':'123456:abcdefghijklmnopqrstuvwxyz',
                'NULLION_TELEGRAM_OPERATOR_CHAT_ID':'77','NULLION_TELEGRAM_CHAT_ENABLED':'true'})
            service=ChatOperatorService(runtime=runtime,settings=settings,bot_token=settings.telegram.bot_token,
                operator_chat_id='77',model_client=model,agent_orchestrator=AgentOrchestrator(model_client=model))
        for index,prompt in enumerate(['こんにちは。','Buenos días.','مرحبا.'],1):
            model.revision=index
            current=replace(consent,value='Confirm before sending. Revision '+str(index),updated_at=datetime.now(UTC))
            persistence.save_user_memory_entry(current,runtime.checkpoint_path)
            before=len(loads);calls=model.calls;delivered=[]
            started=time.monotonic()
            if surface=='web':
                response=api.post('/api/chat',json={'text':prompt,'conversation_id':'web:startup-'+str(index)})
                assert response.status_code==200,response.text
                reply=response.json()['text'];cid='web:startup-'+str(index)
            else:
                class Message:
                    text=prompt;message_id=1000+index;reply_to_message=None
                    chat=SimpleNamespace(id=77,send_action=lambda **kwargs:asyncio.sleep(0))
                    async def reply_text(self,value,**kwargs):
                        delivered.append(value);return SimpleNamespace(message_id=2000+len(delivered))
                asyncio.run(service.on_message(SimpleNamespace(update_id=1000+index,message=Message()),SimpleNamespace(bot=None)))
                assert delivered
                reply=delivered[-1];cid='telegram:77'
            samples.append(time.monotonic()-started)
            assert 'Acknowledged revision '+str(index) in reply,reply
            assert len(loads)-before<=7, 'Resolve keys per verified snapshot/checkpoint batch, not once per row'
            assert model.calls-calls==1, 'Plain chat must not add a routing or scope model call'
            turns=runtime.store.list_recent_conversation_events(cid,event_type='conversation.chat_turn')
            assert turns and not turns[-1].get('tool_results')
    assert sum(samples)/len(samples)<.8 and max(samples)<1.4,samples
    # The last turn must stand on its own without a future Builder checkpoint.
    from nullion.runtime_receipts import wait_runtime_receipts
    assert wait_runtime_receipts(runtime, timeout=5)
    saved = persistence.load_runtime_store(runtime.checkpoint_path)
    assert saved.list_recent_conversation_events(cid, event_type="conversation.chat_turn")
    from nullion.saved_history import recent_timings
    assert any(row["conversation_id"] == cid for row in recent_timings(saved, "conversation.latency_timing", 50))
    record_property(surface+'_startup_mean_seconds',sum(samples)/len(samples))
    record_property(surface+'_startup_max_seconds',max(samples))


def test_background_learning_never_serializes_chat_history(tmp_path, monkeypatch, record_property):
    from nullion import runtime as user_runtime
    from nullion.builder_memory import capture_turn_memory_claims
    from nullion.runtime_persistence import load_runtime_store
    from nullion.builder import BuilderDecisionType, BuilderProposal

    runtime = user_runtime.bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.checkpoint()
    def slow_history(*args, **kwargs):
        time.sleep(1.5)
        pytest.fail("Learning must never read full conversation or tool history")
    monkeypatch.setattr(user_runtime, "build_runtime_store_payload", slow_history)

    samples = []
    class Provider:
        def create(self, **kwargs):
            entry = dict(kind="preference", key="tone", value="Utiliser un ton formel.",
                         confidence=.99, content_type="durable_memory", applies_to="later_requests",
                         source_quote="Utiliser un ton formel.")
            return {"content": [{"type": "text", "text": json.dumps({"entries": [entry]})}]}

    for step in ("記事を読む", "確認する", "確認する"):
        before = time.perf_counter()
        runtime.learn_builder_skill(BuilderProposal(
            BuilderDecisionType.SKILL_PROPOSAL, "資料整理", "手順", .91,
            "skill", "資料整理", "手順", (step,), ("skill",),
        ))
        result = capture_turn_memory_claims(runtime, Provider(), owner="workspace:fixture",
            user_message="Utiliser un ton formel.", assistant_reply="Entendu.")
        samples.append(time.perf_counter() - before)
        assert result.written == 1
    restored = load_runtime_store(runtime.checkpoint_path)
    assert restored.get_user_memory_entry("workspace:fixture:tone").value == "Utiliser un ton formel."
    assert len(restored.skills) == len(restored.builder_proposals) == 1
    skill, = restored.skills.values()
    assert {"記事を読む", "確認する"} <= set(skill.steps)
    assert sum(samples) / len(samples) < .8 and max(samples) < 1.4, samples
    record_property("background_learning_mean_seconds", sum(samples) / len(samples))
    record_property("background_learning_max_seconds", max(samples))
