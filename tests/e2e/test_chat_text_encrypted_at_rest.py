"""A chat whose saved text is encrypted goes on through the real API after a restart."""
from fastapi.testclient import TestClient

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry
from nullion.web_app import create_app
from tests.encrypted_chat_rows import encrypt_saved_chat_rows
from tests.workflow_provider_protocol import workflow_provider_reply


def test_an_encrypted_chat_continues_after_a_restart(tmp_path, monkeypatch):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "false")
    question, answer, conversation = "Où est la clé bleue ?", "Clé bleue: tiroir 7.", "web:encrypted-at-rest"

    class Model:
        def create(self, **kwargs):
            if (protocol := workflow_provider_reply(kwargs, completion=True)) is not None:
                return protocol
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": answer}]}

    database = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(database)
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), ToolRegistry())) as client:
        reply = client.post("/api/chat", json={"text": question, "conversation_id": conversation})
        assert reply.status_code == 200 and reply.json()["text"] == answer
        runtime.checkpoint()
    encrypt_saved_chat_rows(database)
    assert question.encode() not in database.read_bytes()

    restarted = bootstrap_persistent_runtime(database)
    assert restarted.store.list_conversation_chat_turns(conversation) == [{"user": question, "assistant": answer}]
    with TestClient(create_app(restarted, AgentOrchestrator(model_client=Model()), ToolRegistry())) as client:
        reply = client.post("/api/chat", json={"text": "Et la rouge ?", "conversation_id": conversation})
        assert reply.status_code == 200
        restarted.checkpoint()
    turns = bootstrap_persistent_runtime(database).store.list_conversation_chat_turns(conversation)
    assert [turn["user"] for turn in turns] == [question, "Et la rouge ?"]
