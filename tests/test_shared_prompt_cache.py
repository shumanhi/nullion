from datetime import UTC, datetime, timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from cachetools import TLRUCache
from hypothesis import example, given, settings, strategies as st

from nullion import chat_operator, preferences, runtime_cache as cache, tools


@settings(deadline=None, max_examples=16)
@given(st.booleans(), st.integers(1, 240), st.booleans())
def test_runtime_isolation_expiry_and_ownership(persistent, lifetime, reload):
    tick = [0.]
    start = datetime.now(UTC)
    hot = TLRUCache(4, ttu=cache._HOT_CACHE.ttu, timer=lambda: tick[0])
    with TemporaryDirectory() as directory, patch.object(cache, '_HOT_CACHE', hot), \
            patch.object(cache, '_now', lambda: start + timedelta(seconds=tick[0])):
        a, b = (Path(directory)/name for name in ('a.db', 'b.db'))
        params = {'db_path': a, 'persistent': persistent}
        cache.set_json('stable_context.web', '東京', [{'item': 1}], ttl_seconds=lifetime, **params)
        assert not cache.get_json('stable_context.web', '東京', persistent=persistent, db_path=b).hit
        tick[0] = lifetime / 2
        if persistent and reload:
            cache.clear_hot_cache()
        first = cache.get_json('stable_context.web', '東京', **params)
        assert first.hit
        first.value[0]['item'] = 2
        assert cache.get_json('stable_context.web', '東京', **params).value == [{'item': 1}]
        tick[0] = lifetime + 0.1
        assert not cache.get_json('stable_context.web', '東京', **params).hit


@settings(deadline=None, max_examples=10)
@given(st.sampled_from(['codex', 'anthropic', 'compatible']), st.booleans(), st.booleans())
def test_settings_skills_and_messaging_cache(provider, permission, persist):
    with TemporaryDirectory() as directory, patch.dict('os.environ', {'NULLION_HOME': directory}):
        path = str(Path(directory)/'runtime.db') if persist else None
        cfg = SimpleNamespace(model=SimpleNamespace(provider=provider, anthropic_model='a'),
                              enabled_skill_packs=('🧰',), web_search_enabled=permission)
        key = cache.prompt_settings_signature(cfg)
        chat_operator._chat_stable_context_cache_set(key, None, db_path=path)
        assert chat_operator._chat_stable_context_cache_get(key, db_path=path).hit
        for target, attr, value in [(cfg, 'web_search_enabled', not permission),
                                    (cfg, 'enabled_skill_packs', ()), (cfg.model, 'anthropic_model', 'b'),
                                    (cfg.model, 'provider', 'other')]:
            with patch.object(target, attr, value):
                assert not chat_operator._chat_stable_context_cache_get(
                    cache.prompt_settings_signature(cfg), db_path=path).hit
        cache.invalidate_prefix('stable_context')
        assert not chat_operator._chat_stable_context_cache_get(key, db_path=path).hit


@given(st.sampled_from(['create_cron', 'calendar_list', '未登録']), st.booleans())
def test_static_definition_and_presentation_reuse(name, expressive):
    original = tools._default_input_schema_for_tool(name)
    first = tools._default_input_schema_for_tool(name)
    first['properties']['new'] = {}
    assert tools._default_input_schema_for_tool(name) == original
    prefs = preferences.Preferences(emoji_level='expressive' if expressive else 'none')
    expected = preferences.build_presentation_prompt(prefs)
    assert expected == preferences.build_presentation_prompt(prefs)
    prefs.emoji_level = 'none' if expressive else 'expressive'
    assert preferences.build_presentation_prompt(prefs) != expected


@settings(deadline=None, max_examples=10)
@given(st.text(alphabet='Ωč123あβ', min_size=1, max_size=18), st.booleans())
def test_tool_projection_rebuilt_on_registration(name, approval):
    registry = tools.ToolRegistry()
    empty = cache.tool_registry_signature(registry)
    assert cache.tool_registry_signature(registry) == empty
    registry.register(tools.ToolSpec(name, '例', tools.ToolRiskLevel.LOW, tools.ToolSideEffectClass.READ,
                                     approval, 1), lambda invocation: None)
    assert cache.tool_registry_signature(registry) != empty
    assert name in json.loads(chat_operator._compact_tool_scope_awareness_prompt(
        registry).splitlines()[1])['registered_tool_names']
    registry.unregister(name)
    assert cache.tool_registry_signature(registry) == empty


@settings(deadline=None, max_examples=6)
@given(st.sampled_from(['stable_context', 'a%b', 'é_1']), st.booleans())
def test_invalidation_scoped_to_database_and_literal_namespace(prefix, disk):
    with TemporaryDirectory() as directory:
        a, b = (Path(directory)/name for name in ('a.db', 'b.db'))
        exact = prefix + '.web'
        other = prefix.replace('%', 'Z').replace('_', 'X') + '.web'
        for path in a, b:
            for ns in exact, other:
                cache.set_json(ns, 'key', '値', db_path=path)
        cache.invalidate_prefix(prefix, db_path=a)
        if disk:
            cache.clear_hot_cache()
        assert not cache.get_json(exact, 'key', db_path=a).hit
        assert cache.get_json(other, 'key', db_path=a).hit
        assert cache.get_json(exact, 'key', db_path=b).hit


def test_failed_storage_and_unversioned_registry_do_not_freeze_context(tmp_path):
    broken = tmp_path/'dir.db'
    broken.mkdir()
    assert not cache.get_json('stable_context.web', 'x', db_path=broken).hit
    cache.set_json('stable_context.web', 'x', '一', db_path=broken)
    assert cache.get_json('stable_context.web', 'x', db_path=broken).value == '一'
    definitions = []
    registry = SimpleNamespace(list_tool_definitions=lambda: definitions)
    before = cache.tool_registry_signature(registry)
    definitions.append({'name': '調査', 'requires_approval': True})
    assert cache.tool_registry_signature(registry) != before


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(["工具", "hola", "مواد"]), st.integers(0, 500), st.booleans())
def test_prompt_routing_is_owner_bound_and_diagnostics_are_content_free(secret, suffix, changed_account):
    import httpx
    from nullion.model_clients import CodexResponsesModelClient, model_prompt_context

    requests = []

    def answer(request):
        requests.append((request.headers, json.loads(request.content)))
        return httpx.Response(200, text='data: {"type":"response.output_text.delta","delta":"OK"}\n\n'
            'data: {"type":"response.completed","response":{"status":"completed"}}\n\n')

    model = CodexResponsesModelClient("test", "fixture-account", "test-model")
    with httpx.Client(transport=httpx.MockTransport(answer)) as transport, \
            patch.object(type(model._http), "get", return_value=transport):
        def ask(owner, tail, tools=()):
            profile = {}
            with model_prompt_context(owner, workspace="tenant-a", profile=profile):
                model.create(messages=[{"role": "user", "content": secret}], tools=tools,
                             system=secret * 5000 + tail)
            assert secret not in json.dumps(profile, ensure_ascii=False)
            headers, body = requests[-1]
            assert profile["payload_bytes"] == int(headers["content-length"])
            assert "estimated_payload_bytes" not in profile
            assert headers["session-id"] == body["prompt_cache_key"]
            assert body["store"] is False and body["instructions"].endswith(tail)
            return headers["session-id"], profile

        key, first = ask("principal-a", "A")
        repeat, second = ask("principal-a", str(suffix), [{"name": "read", "input_schema": {"type": "object"}}])
        assert key == repeat and first["system_head"] == second["system_head"]
        assert first["system_digest"] != second["system_digest"] and first["tool_digest"] != second["tool_digest"]
        if changed_account:
            model.account_id = "fixture-b"
        other, _ = ask("principal-a" if changed_account else "principal-b", "A")
        assert other != key and "principal-a" not in key and "fixture-account" not in key
        model.create(messages=[{"role": "user", "content": "unbound"}], tools=[])
        assert "prompt_cache_key" not in requests[-1][1]
        assert "session-id" not in requests[-1][0]


@settings(deadline=None, max_examples=12)
@given(st.sampled_from(["api.openai.com", "proxy.test", "api.openai.com.example.test"]), st.booleans())
def test_cache_hint_not_sent_to_unrelated_endpoints(host, thinking):
    from unittest.mock import Mock
    from nullion.model_clients import AnthropicMessagesModelClient, OpenAIChatCompletionsModelClient, model_prompt_context

    wire = Mock()
    wire.organization = wire.project = None
    wire.base_url.host = host
    wire.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="完了", tool_calls=[]), finish_reason="stop")])
    provider = OpenAIChatCompletionsModelClient(client=wire, model="model")
    messages = [{"role": "system", "content": "校验"}, {"role": "user", "content": "調査"}]
    with model_prompt_context("owner"):
        provider.create(messages=messages, tools=[], system="instruction")
        params = wire.chat.completions.create.call_args.kwargs
        assert ("prompt_cache_key" in params) == (host == "api.openai.com")
        anthropic = AnthropicMessagesModelClient(client=wire, model="test")
        wire.messages.create.return_value = SimpleNamespace(content=[], stop_reason="end_turn")
        anthropic.create(messages=messages, tools=[], system="instruction" if thinking else "校验")
        params = wire.messages.create.call_args.kwargs
        assert params["system"].count("校验") == 1
        assert "prompt_cache_key" not in params


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(["検索", "résumé", "بحث"]), st.integers(1, 30), st.booleans())
def test_large_typed_turns_trim_history_without_orphaning_active_receipts(text, count, with_image):
    from nullion.model_clients import _model_history

    block = {"type": "text", "text": text}
    instructions = {"role": "system", "content": text}
    history = [{"role": "user", "content": [block]}, {"role": "assistant", "content": [block]}] * count
    current = [{"role": "user", "content": [block] + ([{"type": "image"}] if with_image else [])},
        {"role": "assistant", "content": [block, {"type": "tool_use", "id": "active"}]},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "active"}]},
        {"role": "user", "content": [block]}]
    assert _model_history([instructions, *history, *current], max_chars=1) == [instructions, *current]


@settings(deadline=None, max_examples=15)
@given(st.lists(st.sampled_from(["calendar_list", "file_read", "weather_forecast", "email_search"]),
                unique=True, max_size=4), st.text(min_size=1, max_size=12))
def test_scoped_count_and_contract_use_only_registered_tools(names, label):
    from jsonschema import Draft202012Validator
    from nullion.turn_context_policy import ScopedTurnToolRegistry, build_turn_tool_evidence
    from tests.test_turn_context_policy_tool_scope import _spec

    registry = tools.ToolRegistry()
    for name in names:
        registry.register(_spec(name), lambda _: None)
    scoped = ScopedTurnToolRegistry(registry, evidence=build_turn_tool_evidence(user_message=label,
                                                                               conversation_result=None))
    with patch.object(tools.ToolRegistry, "list_tool_definitions", side_effect=AssertionError("hot path")):
        observed = chat_operator._registry_tool_names(scoped)
    actual = scoped.list_tool_definitions()
    assert {row["name"] for row in actual} == observed
    schema = scoped._scope_request_spec().input_schema
    validator = Draft202012Validator(schema)
    for field in ("tool_names", "required_tool_names"):
        allowed = schema["properties"][field]
        assert not list(validator.descend(names, allowed))
        assert list(validator.descend(["private_tool"], allowed))



@settings(deadline=None, max_examples=15)
@given(st.sampled_from(["⚙️", "révision", "رحلة", "旅行"]), st.integers(1, 4), st.booleans())
def test_completed_history_not_an_internal_correction_sets_the_boundary(label, count, rebuilt):
    from nullion.model_clients import OpenAIChatCompletionsModelClient, _model_history, model_prompt_context

    past = ({"role": "user", "content": "以前"}, {"role": "assistant", "content": "履歴"}) * count
    active = [
        {"role": "user", "content": [{"type": "text", "text": label}]},
        {"role": "assistant", "content": [{"type": "tool_use", "name": "read", "id": "call", "input": {}}]},
        {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "call", "content": "票"}]},
        {"role": "assistant", "content": [{"type": "text", "text": "初稿"}]},
        {"role": "user", "content": [{"type": "text", "text": "修正"}]},
    ]
    for serialize in (list, OpenAIChatCompletionsModelClient._serialize_messages):
        with model_prompt_context("operator", completed_history=past):
            selected = _model_history([*(() if rebuilt else past), *active], max_chars=1, serialize=serialize)
            assert selected == serialize(active)
        with model_prompt_context("operator", completed_history=()):
            assert _model_history(active, max_chars=1, serialize=serialize) == serialize(active)


@settings(deadline=None, max_examples=8)
@given(st.integers(1, 999), st.sampled_from(["メモ", "بريد", "projet"]))
def test_web_prompt_cache_owner_revision_workspace_and_clock(num, label):
    from nullion import users
    from nullion.agent_turn.telemetry import _add_model_clock
    from nullion.model_clients import _prompt_profile, model_prompt_context

    with TemporaryDirectory() as directory, patch.dict("os.environ", {"NULLION_HOME": directory,
            "NULLION_WORKSPACE_STORAGE_ROOT": directory}), patch.object(users, "_USERS_PATH", Path(directory)/"users.json"), \
            patch.object(chat_operator, "_load_settings_if_available", return_value=None), \
            patch.object(users, "format_workspace_registry_for_prompt", side_effect=["旧", "新", "次"]) as build:
        web = SimpleNamespace()
        prompt = chat_operator._chat_delivery_contract_prompt
        warmed = prompt(web, principal_id="web:admin")
        assert prompt(web, principal_id=f"web:{label}{num}") == warmed and build.call_count == 1
        users._USERS_PATH.write_text("{}")
        changed = prompt(web, principal_id=f"web:{num}")
        assert "新" in changed and "旧" not in changed and build.call_count == 2
        new_root = Path(directory) / "workspace2"
        with patch.dict("os.environ", {"NULLION_WORKSPACE_STORAGE_ROOT": str(new_root)}):
            assert str(new_root) in prompt(web, principal_id="web:admin")
            assert build.call_count == 3

        def key(principal, workspace):
            with model_prompt_context(principal, workspace=workspace):
                return _prompt_profile("codex", "m", "prompt", [], account="acct")

        assert key("web:admin", "a") == key(f"web:{num}", "a")
        assert key("web:admin", "a") != key(f"web:{num}", "b")
        assert key("web:admin", "a") != key(f"user:{num}", "a")
        stable = [{"role": "system", "content": [{"type": "text", "text": label}]}]
        rows = [*stable, {"role": "user", "content": "質問"}]
        for clock in (f"{num}", f"{num + 1}"):
            opts = {"system": label, "messages": rows}
            _add_model_clock(opts, clock)
            assert opts["messages"] == [*stable, {"role": "system", "content": [{"type": "text", "text": clock}]}, rows[-1]]
            assert opts["system"] == label and len(rows) == 2


@settings(deadline=None, max_examples=15)
@given(st.lists(st.sampled_from(["file_read", "memory_save", "personal_task_save",
                                  "chat_history_search", "memory_search"]), unique=True))
def test_tool_wrappers_only_build_selected_schemas(names):
    from nullion.conversation_history_tools import ConversationHistoryToolRegistry
    from nullion.langchain_adapters import _scoped_tool_definitions
    from tests.test_turn_context_policy_tool_scope import _spec

    native = tools.ToolRegistry()
    for name in ("file_read", "file_write"):
        native.register(_spec(name), lambda _: None)
    wrapped = ConversationHistoryToolRegistry(native, runtime=SimpleNamespace(), conversation_id="x",
                                                workspace_id="z", user_message="候補")
    with patch.object(tools, "tool_definition", wraps=tools.tool_definition) as render:
        available = chat_operator._registry_tool_names(wrapped)
        assert "file_write" in available and not render.called
        selected = _scoped_tool_definitions(wrapped, allowed_tools=names)
        assert {row["name"] for row in selected} == set(names).intersection(available)
        assert all(c.args[0].name in names for c in render.call_args_list)

    class Restricted:
        def __getattr__(self, name):
            return getattr(native, name)

        def list_tool_definitions(self):
            return native.list_tool_definitions(include={"file_read"})

    assert chat_operator._registry_tool_names(Restricted()) == {"file_read"}
    assert not _scoped_tool_definitions(Restricted(), allowed_tools=["file_write"])



@settings(deadline=None)
@given(st.sampled_from(["旅行", "قراءة", "équipement"]), st.integers(1, 7),
       st.sampled_from(["capture", "reply", "both"]))
def test_trimming_old_turns_preserves_current_evidence_and_reply(label, turns, kind):
    from nullion.agent_turn.state import _completed_history
    from nullion.model_clients import _model_history, model_prompt_context

    system = {"role": "system", "content": "scope"}
    old = [{"role": "user", "content": str(i)} if i % 2 == 0 else {"role": "assistant", "content": str(i)}
           for i in range(2 * turns)]
    history = [system, *old]
    scope = {"completed_history_end": len(history)}
    selected = []
    if kind != "reply":
        selected.append({"role": "user", "content": label * 32})
    if kind != "capture":
        selected.append({"role": "assistant", "content": label})
    history.extend(selected)
    last = {"role": "user", "content": "2"}
    with model_prompt_context("web:reader", completed_history=_completed_history(history, scope)):
        assert _model_history([*history, last], max_chars=1) == [system, *selected, last]


@settings(deadline=None)
@given(st.sets(st.sampled_from(["file_read", "file_write", "request_tool_scope", "unregistered"])),
       st.sets(st.sampled_from(["file_read", "file_write"])))
def test_recovery_and_cron_registry_intersections_are_monotonic(requested, allowed):
    from nullion.agent_turn.recovery import _BlockedToolRegistry, _FocusedRecoveryToolRegistry
    from nullion.cron_execution_tools import CronExecutionToolRegistry
    from tests.test_turn_context_policy_tool_scope import _spec

    original = tools.ToolRegistry()
    for name in ("file_read", "file_write"):
        original.register(_spec(name), lambda _: None)
    for view in [
        _BlockedToolRegistry(original, {"file_read", "file_write"} - allowed),
        _FocusedRecoveryToolRegistry(original, allowed),
        CronExecutionToolRegistry(original, allowed_tool_names=allowed),
        chat_operator._ToolRegistryAllowedNames(original, allowed_tool_names=allowed),
    ]:
        with patch.object(tools, "tool_definition", wraps=tools.tool_definition) as render:
            exposed = tools.registry_tool_names(view)
            assert exposed <= allowed and not render.called
            assert {d["name"] for d in tools.project_tool_definitions(view, requested)} == exposed & requested
            assert all(c.args[0].name in requested & allowed for c in render.call_args_list)


@settings(deadline=None, max_examples=12)
@given(st.sampled_from(["候補", "échange", "مناقشة"]), st.booleans())
def test_linked_context_cannot_restore_write_authorization(label, restricted):
    from nullion.conversation_history_tools import ConversationHistoryToolRegistry
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolScopeDecision, TurnToolEvidence

    base = ConversationHistoryToolRegistry(tools.ToolRegistry(), runtime=SimpleNamespace(),
        conversation_id="x", workspace_id="z", user_message=label)
    selected = ScopedTurnToolRegistry(base, evidence=TurnToolEvidence(context_linked=True, current_user_message=label),
        tool_scope_decision=TurnToolScopeDecision(valid=restricted, requested_tool_names=("chat_history_search",)))
    for name in ("personal_task_save", "memory_save"):
        assert not selected.can_invoke_tool(name)
        assert name not in tools.registry_tool_names(selected)


@settings(deadline=None)
@given(st.sets(st.sampled_from(["market_quote", "calendar_list", "file_read"])),
       st.sets(st.sampled_from(["market_quote", "calendar_list", "file_read", "unknown"])))
def test_inherited_registry_projection_never_advertises_blocked_tools(allowed, requested):
    from tests.test_turn_context_policy_tool_scope import _spec

    class Restricted(tools.ToolRegistry):
        def can_invoke_tool(self, name):
            return name in allowed and super().can_invoke_tool(name)

    registry = Restricted()
    for name in ("market_quote", "calendar_list", "file_read"):
        registry.register(_spec(name), lambda _: None)
    assert tools.registry_tool_names(registry) == allowed
    assert {d["name"] for d in tools.project_tool_definitions(registry, requested)} == requested & allowed
    assert {d["name"] for d in registry.list_tool_definitions()} == allowed


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(["資料", "خطة", "دليل", "续行"]), st.booleans(), st.integers(1, 5))
def test_mission_step_and_resumption_never_trim_current_receipts(label, resumed, count):
    from unittest.mock import Mock
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.agent_turn.state import _completed_history
    from nullion.missions import MissionRecord, MissionStep, MissionStatus, MissionContinuationPolicy
    from nullion.model_clients import model_prompt_context, _model_history

    history = [{"role": "user" if i % 2 == 0 else "assistant", "content": label + str(i)}
               for i in range(count * 2)]
    mission = MissionRecord("m", "web:reader", label, label, MissionStatus.PENDING,
        MissionContinuationPolicy.AUTO_FINISH, steps=(MissionStep("s", label, "pending", "execute"),))
    store = Mock()
    store.get_mission.return_value = mission
    store.is_mission_cancelled.return_value = False
    runner = AgentOrchestrator(model_client=Mock())
    # A dependency failure must still receive all the active material on the first attempt.
    with patch.object(runner, "resume_turn" if resumed else "run_turn", side_effect=TimeoutError()) as invoke:
        runner.run_mission(mission=mission, principal_id="web:reader", conversation_id="web:reader",
            tool_registry=tools.ToolRegistry(), policy_store=store, approval_store=store, runtime_store=store,
            conversation_history=history, resume_messages=history if resumed else None,
            resume_step_snapshot=history if resumed else None)
        invoke.assert_called_once()
        args = invoke.call_args.kwargs
        sent = args["messages_snapshot" if resumed else "conversation_history"]
        assert sent[:len(history)] == history
        completed = _completed_history(sent, args["tool_flow_context"])
        assert not completed
        with model_prompt_context("web:reader", completed_history=completed):
            assert _model_history(sent, max_chars=1) == sent


@settings(deadline=None, max_examples=16)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_access_refresh_rebinds_only_owned_tools(web, files, terminal, messaging):
    import os
    from nullion.runtime_config import refresh_access_tool_registry

    with TemporaryDirectory() as tmp, patch.dict(os.environ, {
        'NULLION_DIRECT_WEB_FETCH_ENABLED': '1', 'NULLION_CONNECTOR_ACCESS_ENABLED': '0',
    }):
        runtime = SimpleNamespace(checkpoint_path=Path(tmp) / 'runtime.db')
        config = SimpleNamespace(workspace_root=tmp, allowed_roots=(),
                                 enabled_plugins=('workspace_plugin',), provider_bindings=())
        registry = tools.create_plugin_tool_registry(allowed_roots=(Path(tmp),))
        restricted = tools.ToolRegistry()
        unrelated = set(registry._specs) - registry._access_members
        original = {key: registry._handlers[key] for key in unrelated}
        for values in ((web, files, terminal), (not web, not files, not terminal), (web, files, terminal)):
            internet, disk, shell = values
            for key, value in zip(('WEB_ACCESS', 'FILE_ACCESS', 'TERMINAL'), values):
                os.environ['NULLION_' + key + '_ENABLED'] = str(int(value))
            refresh_access_tool_registry(registry, config, runtime=runtime, messaging=messaging)
            registry.replace_tool_group(tools.ToolRegistry(), cleanup_group='browser_plugin', tool_prefix='browser_')
            names = {spec.name for spec in registry.list_specs()}
            for name, expected in {
                'web_fetch': internet, 'weather_forecast': internet, 'market_quote': internet,
                'browser_image_collect': internet and disk, 'file_read': disk, 'file_write': disk,
                'file_search': disk, 'spreadsheet_create': disk, 'terminal_exec': shell,
            }.items():
                assert (name in names) == expected, name
                assert (name in registry._handlers) == expected, name
            assert all(registry._handlers[name] is handler for name, handler in original.items())
            refresh_access_tool_registry(restricted, config, runtime=runtime, messaging=messaging)
            assert set(restricted._specs) <= {'web_fetch'}


@settings(deadline=None, max_examples=12)
@given(st.lists(st.booleans(), min_size=1, max_size=6), st.booleans())
@example(writes=[False], corrupt=False)
def test_credential_cache_distinguishes_history_from_rotation_and_deletion(writes, corrupt):
    from contextlib import closing
    import os
    import sqlite3
    from nullion import auth, credential_store as store, runtime_config as config

    with TemporaryDirectory() as tmp, patch.dict(os.environ, {
        'NULLION_KEY_STORAGE': 'local', 'NULLION_CREDENTIALS_KEY_PATH': str(Path(tmp)/'test.key'),
    }), patch.object(config, '_CREDENTIALS_CACHE_KEY', None), patch.object(config, '_CREDENTIALS_CACHE_VALUE', None):
        db = Path(tmp)/'runtime.db'
        path = db.with_name('credentials.json')
        with closing(sqlite3.connect(db, isolation_level=None)) as conn, patch.object(
            auth, '_credentials_path', return_value=path
        ):
            conn.execute('PRAGMA journal_mode=WAL')
            conn.execute('CREATE TABLE events(n INTEGER)')
            expected = {'model': {'name': 'α'}}
            store.save_encrypted_credentials(expected, db_path=db)
            assert config._load_credentials(path) == expected
            for index, rotate in enumerate(writes):
                if rotate:
                    expected = {'model': {'name': str(index)}}
                    store.save_encrypted_credentials(expected, db_path=db)
                else:
                    conn.execute('INSERT INTO events VALUES (?)', (index,))
                with patch.object(store, '_cipher_for', wraps=store._cipher_for) as cipher:
                    loaded = auth.load_stored_credentials()
                    assert loaded == expected
                    loaded['model']['name'] = 'changed'
                    assert config._load_credentials(path) == expected
                    assert cipher.call_count == int(rotate)
            conn.execute("UPDATE encrypted_credentials SET payload = 'corrupt'" if corrupt
                         else "DELETE FROM encrypted_credentials")
            assert config._load_credentials(path) == {}
            assert auth.load_stored_credentials() is None
            store.save_encrypted_credentials(expected, db_path=db)
            assert auth.load_stored_credentials() == expected



@settings(deadline=None, max_examples=12)
@given(st.integers(0, 0o777))
def test_local_key_permissions_tighten_once_and_leave_the_next_read_stable(mode):
    import os
    import stat
    from nullion.secure_storage import _load_or_create_local_key

    with TemporaryDirectory() as tmp:
        key_path = Path(tmp)/"secret.key"
        key = _load_or_create_local_key(key_path)
        key_path.chmod(mode)
        with patch.object(os, "chmod", wraps=os.chmod) as chmod:
            assert _load_or_create_local_key(key_path) == key
            assert _load_or_create_local_key(key_path) == key
            assert stat.S_IMODE(key_path.stat().st_mode) == 0o600
            assert chmod.call_count == int(mode != 0o600)



@settings(max_examples=16, deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_search_access_tracks_its_plugin_even_with_a_retained_binding(messaging, enabled, web, credentials):
    import os
    from nullion.runtime_config import refresh_access_tool_registry

    with TemporaryDirectory() as tmp, patch.dict(os.environ, {
        "NULLION_WEB_ACCESS_ENABLED": "1", "NULLION_BRAVE_SEARCH_API_KEY": "example", "BRAVE_SEARCH_API_KEY": "",
    }):
        registry = tools.create_plugin_tool_registry(allowed_roots=(Path(tmp),))
        runtime = SimpleNamespace(checkpoint_path=Path(tmp) / "runtime.db")
        config = SimpleNamespace(workspace_root=tmp, allowed_roots=(),
            provider_bindings=(SimpleNamespace(capability="search_plugin", provider="brave_search_provider"),))
        for plugin, internet, key in ((True, True, True), (enabled, web, credentials), (False, True, True)):
            config.enabled_plugins = ("search_plugin",) if plugin else ()
            os.environ["NULLION_WEB_ACCESS_ENABLED"] = str(int(internet))
            os.environ["NULLION_BRAVE_SEARCH_API_KEY"] = "example" if key else ""
            refresh_access_tool_registry(registry, config, runtime=runtime, messaging=messaging)
            assert ("web_search" in {spec.name for spec in registry.list_specs()}) == (plugin and internet and key)
