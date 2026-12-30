from __future__ import annotations

import asyncio
import sys
import threading
import time
from types import ModuleType
from types import SimpleNamespace


def test_chat_startup_warmup_primes_context_without_chat_turns(tmp_path, monkeypatch) -> None:
    from nullion import crons
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.startup_warmup import run_chat_startup_warmup
    from nullion.tools import ToolRegistry

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(crons, "list_crons", lambda *args, **kwargs: [])
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])

    finished = []
    run_in_thread = threading.Thread

    def beside_startup(*, target, args, **options):
        name, work = args

        def recorded():
            work()
            finished.append(name)

        return run_in_thread(target=target, args=(name, recorded), **options)

    monkeypatch.setattr("nullion.startup_warmup.threading", SimpleNamespace(Thread=beside_startup))
    result = run_chat_startup_warmup(
        runtime,
        registry=registry,
        settings=SimpleNamespace(enabled_skill_packs=()),
        surface="test",
    )

    assert result.ok
    assert "chat_history_store" in result.warmed
    assert "connector_context" in result.warmed
    assert "chat_context" in result.warmed
    assert "tool_scope" in result.warmed
    assert "cron_metadata" in result.warmed
    # Slow research loads run beside startup and never hold it up.
    assert "research_modules" in result.warmed
    assert "research_language_data" not in result.warmed
    # The step beside startup reports into the same lists, so a removed function shows up here.
    for thread in threading.enumerate():
        if thread.name == "nullion-research-warmup":
            thread.join(60)
    # An app that another test started can report here too, while it still warms up.
    assert set(finished) == {"research_language_data"}
    events = runtime.store.list_conversation_events()
    assert any(event.get("event_type") == "system.startup_warmup" for event in events)
    assert not any(event.get("event_type") == "conversation.chat_turn" for event in events)


def test_chat_startup_warmup_primes_surface_principals_and_context_warmers(tmp_path, monkeypatch) -> None:
    from nullion import chat_operator, crons
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.startup_warmup import run_chat_startup_warmup
    from nullion.tools import ToolRegistry

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(crons, "list_crons", lambda *args, **kwargs: [])
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    delivery_principals: list[str | None] = []
    context_calls: list[str] = []

    monkeypatch.setattr(
        chat_operator,
        "_chat_capability_inventory_prompt",
        lambda *args, **kwargs: "",
    )
    monkeypatch.setattr(
        chat_operator,
        "_enabled_skill_pack_index_prompt",
        lambda *args, **kwargs: "",
    )

    def fake_delivery_contract(runtime, *, principal_id=None, compact_message_only=False, owner_details_allowed=False):  # noqa: ANN001
        del compact_message_only
        assert owner_details_allowed is True
        delivery_principals.append(principal_id)
        return ""

    monkeypatch.setattr(chat_operator, "_chat_delivery_contract_prompt", fake_delivery_contract)

    result = run_chat_startup_warmup(
        runtime,
        registry=registry,
        settings=SimpleNamespace(enabled_skill_packs=()),
        surface="telegram",
        principal_ids=("telegram_chat", "telegram_chat", "", None),
        context_warmers=(("first_turn_context", lambda: context_calls.append("first_turn_context")),),
    )

    assert result.ok
    assert delivery_principals == [None, "telegram_chat"]
    assert context_calls == ["first_turn_context"]
    assert "context:first_turn_context" in result.warmed


def test_chat_startup_warmup_scheduler_is_nonblocking_and_once_per_surface(tmp_path, monkeypatch) -> None:
    from nullion.runtime import bootstrap_persistent_runtime
    import nullion.startup_warmup as startup_warmup

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    calls: list[str] = []

    def fake_run_chat_startup_warmup(runtime, **kwargs):  # noqa: ANN001
        calls.append(kwargs["surface"])
        assert kwargs["principal_ids"] == ("telegram_chat",)
        assert kwargs["context_warmers"] == ()
        return startup_warmup.StartupWarmupResult(
            surface=kwargs["surface"],
            ok=True,
            elapsed_ms=0.1,
            warmed=("fake",),
        )

    monkeypatch.setattr(startup_warmup, "run_chat_startup_warmup", fake_run_chat_startup_warmup)

    first = startup_warmup.schedule_chat_startup_warmup(runtime, surface="telegram", principal_ids=("telegram_chat",))
    second = startup_warmup.schedule_chat_startup_warmup(runtime, surface="telegram")

    assert first is not None
    assert second is None
    first.join(timeout=2)
    assert not first.is_alive()
    assert calls == ["telegram"]


def test_startup_warms_revision_checked_memory_without_reinforcement_or_writes(tmp_path,monkeypatch):
    import sqlite3
    from nullion import crons, runtime_persistence
    from nullion.memory import remember_text_fact, memory_entries_for_owner
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.startup_warmup import run_chat_startup_warmup
    from nullion.tools import ToolRegistry
    monkeypatch.setenv('NULLION_HOME',str(tmp_path/'home'))
    monkeypatch.setenv('NULLION_MEMORY_ENABLED','true')
    monkeypatch.setenv('NULLION_KEY_STORAGE','local')
    monkeypatch.setattr(crons,'list_crons',lambda *a,**k:[])
    path=tmp_path/'runtime.db';runtime=bootstrap_persistent_runtime(path)
    entry=remember_text_fact(runtime.store,owner='workspace:alpha',key='連絡',value='確認する',source='structured')
    runtime.checkpoint(force=True)
    def memory_rows():
        with sqlite3.connect(path) as connection:
            return connection.execute('select collection,item_key,payload,updated_at from memory order by item_key').fetchall()
    before=memory_rows()
    runtime_persistence._MEMORY_READ_CACHE.pop(str(path.resolve()),None)
    result=run_chat_startup_warmup(runtime,registry=ToolRegistry(),settings=SimpleNamespace(enabled_skill_packs=()))
    assert 'memory_snapshot' in result.warmed
    assert memory_rows()==before and runtime.store.get_user_memory_entry(entry.entry_id).use_score==0
    monkeypatch.setattr(runtime_persistence,'_runtime_memory_cipher_for',lambda path:(_ for _ in ()).throw(AssertionError('Warm snapshot should be reused')))
    assert memory_entries_for_owner(runtime.store,entry.owner,checkpoint_path=path)[0].value=='確認する'


def test_slack_and_discord_adapters_schedule_startup_warmup(monkeypatch) -> None:
    from nullion import discord_app, slack_app, startup_warmup

    scheduled: list[tuple[str, tuple[str, ...]]] = []
    service = SimpleNamespace(runtime=object(), tool_registry=object(), agent_orchestrator=None)

    monkeypatch.setattr(
        startup_warmup,
        "schedule_chat_startup_warmup",
        lambda runtime, **kwargs: scheduled.append((str(kwargs["surface"]), tuple(kwargs.get("principal_ids") or ()))),
    )
    monkeypatch.setattr(
        slack_app,
        "load_settings",
        lambda env_path=None: SimpleNamespace(
            slack=SimpleNamespace(enabled=True, bot_token="xoxb-test", app_token="xapp-test", signing_secret="secret"),
        ),
    )
    monkeypatch.setattr(
        discord_app,
        "load_settings",
        lambda env_path=None: SimpleNamespace(
            discord=SimpleNamespace(enabled=True, bot_token="discord-test", operator_user_id="2001"),
        ),
    )

    slack_bolt = ModuleType("slack_bolt")
    slack_adapter = ModuleType("slack_bolt.adapter")
    slack_socket_mode = ModuleType("slack_bolt.adapter.socket_mode")
    slack_async_handler = ModuleType("slack_bolt.adapter.socket_mode.async_handler")
    slack_async_app_module = ModuleType("slack_bolt.async_app")

    class FakeAsyncSocketModeHandler:
        def __init__(self, app, token):  # noqa: ANN001
            self.app = app
            self.token = token

        async def start_async(self) -> None:
            return None

    class FakeAsyncApp:
        client = object()

        def __init__(self, **kwargs):  # noqa: ANN001
            self.kwargs = kwargs

        def event(self, name):  # noqa: ANN001
            return lambda fn: fn

        def command(self, name):  # noqa: ANN001
            return lambda fn: fn

    slack_async_handler.AsyncSocketModeHandler = FakeAsyncSocketModeHandler
    slack_async_app_module.AsyncApp = FakeAsyncApp
    monkeypatch.setitem(sys.modules, "slack_bolt", slack_bolt)
    monkeypatch.setitem(sys.modules, "slack_bolt.adapter", slack_adapter)
    monkeypatch.setitem(sys.modules, "slack_bolt.adapter.socket_mode", slack_socket_mode)
    monkeypatch.setitem(sys.modules, "slack_bolt.adapter.socket_mode.async_handler", slack_async_handler)
    monkeypatch.setitem(sys.modules, "slack_bolt.async_app", slack_async_app_module)

    discord_module = ModuleType("discord")

    class FakeIntents:
        message_content = False

        @classmethod
        def default(cls):
            return cls()

    class FakeDiscordClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            self.closed = True
            return False

        def __init__(self, *, intents):  # noqa: ANN001
            self.intents = intents

        async def start(self, token: str) -> None:
            self.token = token

    discord_module.Intents = FakeIntents
    discord_module.Client = FakeDiscordClient
    monkeypatch.setitem(sys.modules, "discord", discord_module)

    asyncio.run(slack_app.run_slack_app(service_builder=lambda **kwargs: service))
    asyncio.run(discord_app.run_discord_app(service_builder=lambda **kwargs: service))

    assert scheduled == [("slack", ("telegram_chat",)), ("discord", ("telegram_chat",))]


def test_language_data_loads_in_small_parts_and_rests_after_each(tmp_path, monkeypatch) -> None:
    from nullion import research_dates, startup_warmup
    from nullion.runtime import bootstrap_persistent_runtime

    def finish_warmup():
        for thread in threading.enumerate():
            if thread.name == "nullion-research-warmup":
                thread.join(60)
                assert not thread.is_alive()

    # An earlier test's warm-up may still be running, and would rest in here too.
    finish_warmup()
    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    steps, rests = [], []

    def three_languages():
        for number in range(3):
            steps.append(number)
            yield

    monkeypatch.setattr(research_dates, "load_date_languages", three_languages)
    monkeypatch.setattr(startup_warmup, "time", SimpleNamespace(
        perf_counter=time.perf_counter, time=time.time, sleep=lambda seconds: rests.append((len(steps), seconds))))
    startup_warmup.run_chat_startup_warmup(runtime, surface="test")
    finish_warmup()

    # One rest after every language, before the next one starts.
    assert [done for done, _ in rests[:3]] == [1, 2, 3]
    assert all(0 <= seconds <= startup_warmup._WARMUP_REST_SECONDS for _, seconds in rests)


def test_loading_languages_one_by_one_prepares_the_whole_date_parser() -> None:
    from dateparser.data.languages_info import language_order

    from nullion.research_dates import load_date_languages, parse_research_date

    assert sum(1 for _ in load_date_languages()) == 2 * len(language_order)
    assert parse_research_date("2026-12-25").isoformat() == "2026-12-25"
