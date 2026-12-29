"""The first model request of a chat message carries the tracker it names, and only in that person's own chat."""
from datetime import UTC, datetime, timedelta

import pytest

from nullion import crons
from nullion.live_tracking import LiveTrackerStore
from tests.e2e.test_memory_and_document_recall_contract import pytestmark  # noqa: F401
from tests.e2e.test_owner_details_boundary import world  # noqa: F401

QUESTION = "¿dónde está el enlace del Cometa Terciopelo?"
PAGE = "https://example.org/events/731"


@pytest.fixture
def tracked(world, monkeypatch):  # noqa: F811
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", world.runtime.checkpoint_path)
    world.registry.live_tracker_store_path = world.runtime.checkpoint_path
    LiveTrackerStore(world.runtime.checkpoint_path).create(
        name="Cometa Terciopelo entradas", principal_id="operator", conversation_id="telegram:2222",
        workspace_id="workspace_admin", probe=[{"tool_name": "browser_navigate", "arguments": {"url": PAGE}}],
        matcher={"instruction": f"A ticket can be bought on {PAGE}"}, interval_seconds=900,
        expires_at=datetime.now(UTC) + timedelta(days=2), request_key="comet")
    return world


def test_the_owner_gets_the_named_tracker_with_its_page(tracked):
    seen = tracked.ask("telegram", "2222", prompt=QUESTION)
    assert "Cometa Terciopelo entradas" in seen and PAGE in seen


@pytest.mark.parametrize("question", ["¿qué tiempo hace hoy?", "hi"])
def test_another_question_gets_no_line(tracked, question):
    assert "Cometa Terciopelo entradas" not in tracked.ask("telegram", "2222", prompt=question)


@pytest.mark.parametrize("channel,person,is_private,target", [
    ("telegram", "3333", None, None), ("telegram", "-1002222", None, None), ("slack", "UOWNER", False, "C1")])
def test_nobody_else_gets_it(tracked, channel, person, is_private, target):
    try:
        seen = tracked.ask(channel, person, is_private, target, prompt=QUESTION)
    except AssertionError as refused:  # Turned away before the model.
        assert "must reach the model" in str(refused)
        return
    assert "Cometa Terciopelo entradas" not in seen and PAGE not in seen


def test_a_switched_off_memory_shows_nothing(tracked, monkeypatch):
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "0")
    assert "Cometa Terciopelo entradas" not in tracked.ask("telegram", "2222", prompt=QUESTION)
