import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

from cryptography.fernet import InvalidToken
from hypothesis import given, settings, strategies as st
import pytest

from nullion import agent_orchestrator as agent, credential_store, cron_delivery, cron_scheduler_state as scheduler
import nullion.agent_turn.context as turn_context
import nullion.agent_turn.model_step as turn_model_step
import nullion.agent_turn.native as turn_native
import nullion.agent_turn.planning as turn_planning
import nullion.agent_turn.request as turn_request
import nullion.agent_turn.selection as turn_selection
import nullion.agent_turn.telemetry as turn_telemetry
from nullion.model_clients import _model_history, select_history_rows
from nullion.secure_storage import database_key_storage
from nullion.tools import ToolResult


@settings(deadline=None, max_examples=40)
@given(st.lists(st.integers(1, 4), min_size=1, max_size=8), st.integers(1, 3000))
def test_history_never_splits_an_exchange(sizes, budget):
    system = {"role": "system", "content": "保留"}
    groups = []
    for i, size in enumerate(sizes):
        calls = [{"id": f"{i}.{j}", "type": "tool_use"} for j in range(size)]
        groups.append([{"role": "user", "content": f"確認{i}"},
                       {"role": "assistant", "content": calls},
                       {"role": "user", "content": [{"type": "tool_result", "tool_use_id": c["id"]} for c in calls]}])
    rows = [system, *sum(groups, [])]
    selected = _model_history(rows, max_chars=budget)
    assert selected[0] == system
    assert selected[-3:] == groups[-1]
    assert any(selected[1:] == sum(groups[i:], []) for i in range(len(groups)))


@given(st.lists(st.text(max_size=24), max_size=20), st.integers(0, 500), st.sampled_from(["first", "last"]))
def test_selection_retains_original_rows(values, budget, order):
    selected = select_history_rows(values, max_chars=budget, strategy=order)
    assert not selected or len(json.dumps(selected, ensure_ascii=False)) <= budget
    assert not selected or selected == (values[:len(selected)] if order == "first" else values[-len(selected):])


@settings(deadline=None, max_examples=12)
@given(st.integers(0, 6), st.text(max_size=15))
def test_recovery_graph_merges_deltas_and_executes_once(count, text):
    def prepare(state):
        i = state.get("iterations", 0)
        if i < count:
            return turn_request._ResumeModel({"iterations": i + 1, f"receipt{i}": text})
        return turn_request._ModelRequest(state, None, None, None, set(), i, 8)

    with patch.object(turn_model_step, "_model_preflight", prepare), patch.object(
            turn_model_step, "_execute_model_request", return_value={"result": text}) as execute:
        result = turn_model_step._agent_turn_model_node({"max_iterations": 8})
    assert result["result"] == text and execute.call_count == 1
    assert all(result[f"receipt{i}"] == text for i in range(count))


@settings(deadline=None, max_examples=12)
@given(st.integers(0, 2), st.booleans())
def test_heartbeat_retries_contention_only(errors, busy):
    err = sqlite3.OperationalError()
    err.sqlite_errorcode = sqlite3.SQLITE_BUSY if busy else sqlite3.SQLITE_CORRUPT
    done = SimpleNamespace(wait=lambda _: False, is_set=lambda: False)
    with patch.object(scheduler, "renew", side_effect=[err] * errors + [False]) as renew:
        scheduler._lease_heartbeat(done, None, "試験", "token")
        assert renew.call_count == (errors + 1 if busy else 1)


@settings(deadline=None, max_examples=10)
@given(st.sampled_from(["local", "system", "keychain"]), st.booleans())
def test_storage_selection_has_one_owner(storage, explicit):
    with TemporaryDirectory() as d, patch.dict("os.environ", {"NULLION_KEY_STORAGE": "local" if explicit else ""}):
        home = Path(d)
        (home / ".env").write_text(f'NULLION_KEY_STORAGE="{storage}" # 注釈\nNULLION_KEY_STORAGE=other\n')
        assert database_key_storage(home / "runtime.db", home) == ("local" if explicit else storage)
        assert database_key_storage(home / "alt" / "runtime.db", home) == ("local" if explicit else None)


@settings(deadline=None, max_examples=10)
@given(st.text(min_size=1, max_size=24), st.booleans())
def test_credential_updates_preserve_unrelated_fields_and_corrupt_rows(model, corrupt):
    with TemporaryDirectory() as d, patch.dict("os.environ", {"NULLION_KEY_STORAGE": "local"}):
        path = Path(d) / "credentials.json"
        db = path.with_name("runtime.db")
        credential_store.save_encrypted_credentials({"keys": {"test": "original"}}, db_path=db)
        def change(data):
            data["model"] = model
        if corrupt:
            from contextlib import closing
            with closing(sqlite3.connect(db)) as conn:
                conn.execute("UPDATE encrypted_credentials SET payload='broken'")
                conn.commit()
                with pytest.raises(InvalidToken):
                    credential_store.update_credentials(path, change)
                assert conn.execute("SELECT payload FROM encrypted_credentials").fetchone() == ("broken",)
        else:
            credential_store.update_credentials(path, change)
            assert credential_store.load_encrypted_credentials(db_path=db) == {"keys": {"test": "original"}, "model": model}


@settings(deadline=None, max_examples=14)
@given(st.integers(9, 22), st.sampled_from(["確認", "Été", "اقرأ"]))
def test_report_keeps_middle_records_and_limits_scope(count, label):
    rows = [{"id": str(i), "subject": label + str(i)} for i in range(count)]
    tool = ToolResult("a", "email_search", "completed", {"messages": rows, "query": label, "secret": "ignore"})
    record = cron_delivery._cron_final_repair_tool_record(tool)
    assert record["source_scope"] == {"query": label}
    assert {item["source_record_id"] for item in record["items"]} >= {str(i) for i in range(count)}


@settings(deadline=None, max_examples=8)
@given(st.sampled_from(["確認", "Été", "اقرأ"]), st.integers(150, 250))
def test_long_source_keeps_final_passage(label, count):
    text = "長い冒頭 " + ("abcdefghijklmno " * count) + "終点" + label
    tool = ToolResult("a", "browser_extract_text", "completed", {"text": text})
    excerpt = cron_delivery._cron_final_repair_tool_record(tool)["source_excerpt"]
    assert "長い冒頭" in excerpt and "終点" + label in excerpt


@given(st.text(alphabet='漢字"\n\t\\英語', min_size=80, max_size=400), st.integers(100, 260))
def test_text_transport_allowance_includes_json_escapes(text, limit):
    rows = [{"role": role, "content": text} for role in ("system", "user")]
    selected = _model_history(rows, max_chars=limit, hard_text_limit=True)
    assert len(json.dumps(selected, ensure_ascii=False)) <= limit


@given(st.sampled_from(["確認", "أخبار", "Preço", "```"]), st.sampled_from([None, "", "JSON", "json"]))
def test_report_decoding_accepts_only_complete_objects(title, fenced):
    payload = {"report": title}
    encoded = json.dumps(payload, ensure_ascii=False)
    text = f"```{fenced}\n{encoded}\n```" if fenced is not None else encoded
    assert cron_delivery._cron_report_decision(text) == payload
    assert cron_delivery._cron_report_decision(text + " []") is None


@given(st.integers(7, 40), st.integers(1, 10))
def test_nested_evidence_never_exposes_bodies_or_drops_late_keys(size, depth):
    leaf = {str(i): i for i in range(size)}
    leaf.update({"正文": "公開", " Body ": "hidden"})
    raw = leaf
    for _ in range(depth):
        raw = [raw]
    projected = cron_delivery._cron_final_repair_compact_value(raw)
    for _ in range(depth):
        projected = projected[0]
    assert projected == {k: v for k, v in leaf.items() if k != " Body "}


@pytest.mark.parametrize("source", ["json", "env"])
def test_migration_cannot_replace_a_corrupt_record(tmp_path, source, monkeypatch):
    from contextlib import closing
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    db = tmp_path / "runtime.db"
    credential_store.save_encrypted_credentials({"model": "旧"}, db_path=db)
    with closing(sqlite3.connect(db)) as connection:
        connection.execute("UPDATE encrypted_credentials SET payload='corrupt'")
        connection.commit()
        with pytest.raises(InvalidToken):
            if source == "json":
                path = tmp_path / "credentials.json"
                path.write_text('{"model":"新"}')
                credential_store.migrate_credentials_json_to_db(path, db_path=db)
            else:
                credential_store.migrate_env_credentials_to_db(db_path=db, env={"NULLION_MODEL": "新", "OPENAI_API_KEY": "test"})
        assert connection.execute("SELECT payload FROM encrypted_credentials").fetchone() == ("corrupt",)


@given(st.booleans())
@settings(deadline=None)
def test_status_does_not_wait_for_credential_transactions(busy):
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import nullcontext
    from nullion import runtime_config as config

    with ThreadPoolExecutor(max_workers=1) as worker, patch.object(
        config, "_load_credentials", side_effect=AssertionError("credential refresh")
    ):
        with config._credential_lock if busy else nullcontext():
            future = worker.submit(config.current_runtime_config, status_read=True)
            assert future.result(timeout=2) is not None


@settings(deadline=None, max_examples=25)
@given(st.sampled_from(['a/b~c', '項目', 'é', '']), st.integers(1, 40), st.booleans())
def test_complete_document_citations_survive_checkpoint_and_do_not_echo_values(key, size, scalar):
    from nullion.request_outcomes import apply_scope, current_run_verified_evidence, snapshot
    from nullion.workflow_recovery import WorkflowCheckpoint
    from jsonpointer import JsonPointer
    records = '通知 📦' * size if scalar else [{'ref': i, 'note': '準備済み 📦' * 3} for i in range(size)]
    row = ToolResult('r', 'file_read', 'completed', {'source_document_format': 'json',
        'content': json.dumps({key: records}, ensure_ascii=False), 'truncated': False})
    view = json.loads(turn_context._tool_result_message_payload(row))['output']
    field, = view['document_fields']
    pointer = JsonPointer.from_parts(['content', key]).path
    assert field['json_pointer'] == pointer
    update = {'outcome_updates': [{'id': 'x', 'status': 'verified',
               'evidence': [{'evidence_ref': field['evidence_ref']}]}]}
    initial = apply_scope({}, {'required_outcomes': [{'id': 'x', 'description': '表示'}]}, [])
    check = WorkflowCheckpoint('w', 'c', 'd')
    check.outcomes = apply_scope(initial, update, [row], sourced_report=True)
    restored = WorkflowCheckpoint.restore(check.to_dict(), workflow_id='w', conversation_id='c', goal_digest='d')
    verified, = current_run_verified_evidence(restored.outcomes, [row])
    assert verified[3] == records
    ack = ToolResult('s', 'request_tool_scope', 'completed', {'request_outcomes': snapshot(check.outcomes)})
    compact = json.loads(turn_context._tool_result_message_payload(ack))['output']['request_outcomes']
    ref, = compact['outcomes'][0]['evidence']
    assert compact['satisfied'] and 'value' not in ref and ref['json_pointer'] == pointer
    assert ack.output['request_outcomes']['outcomes'][0]['evidence'][0]['value'] == records
    row.output['content'] = json.dumps({key: []})
    with pytest.raises(ValueError):
        apply_scope(initial, update, [row], sourced_report=True)


@given(st.sampled_from(['{"a":[],"a":[1]}', '{"a":[NaN]}', '{"a": [', '{"a": [1]}']),
       st.booleans(), st.booleans())
def test_document_reference_requires_unambiguous_visible_content(raw, truncated, changed):
    from nullion.retained_work_context import displayed_read_ids
    row = ToolResult('r', 'file_read', 'completed', {'source_document_format': 'json',
        'content': raw, 'truncated': truncated})
    view = displayed_read_ids(row, {**row.output, 'content': raw+' ' if changed else raw})
    assert ('document_fields' in view) == (raw == '{"a": [1]}' and not truncated and not changed)


@given(st.sampled_from(['_NativeFieldMismatch', '_PassageQuoteMismatch', '_PageIdentityMismatch', '_BrowserOperationEvidence',
                        'KeyError', 'private text', None]))
def test_rejection_telemetry_never_contains_values(kind):
    from nullion.tools import ToolInvocation
    events = []
    row = ToolResult('s', 'request_tool_scope', 'completed', {'outcome_validation_errors': [
        {'error_type': kind, 'error': 'private text'}]})
    turn_telemetry._record_agent_tool_timing(SimpleNamespace(add_conversation_event=events.append),
        conversation_id='c', iteration=1, invocation=ToolInvocation('s', 'request_tool_scope', 'c', {}),
        result=row, duration_ms=3, artifact_count=0)
    assert events[0]['outcome_rejection_count'] == 1
    assert events[0]['outcome_rejection_types'] == ([] if kind in ('private text', None) else [kind])
    assert 'private text' not in json.dumps(events)


@given(st.lists(st.sampled_from(['file_read', 'run_cron', 'calendar_create', 'list_crons', 'settings_read', 'settings_update']),
                unique=True, min_size=1), st.sampled_from(['関係', 'échéance', 'تقرير']))
def test_scheduler_keeps_dispatch_ownership_and_preserves_action_scope(names, label):
    from copy import deepcopy
    from jsonschema import Draft202012Validator
    from nullion.cron_execution_tools import scheduled_model_tool, CRON_EXECUTION_BLOCKED_TOOLS
    from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC
    schema = deepcopy(_SCOPE_REQUEST_TOOL_SPEC.input_schema)
    schema['properties']['tool_names']['items']['enum'] = names
    tool = {'name': 'request_tool_scope', 'description': label, 'input_schema': schema}
    before = deepcopy(tool)
    producer = scheduled_model_tool(tool)
    assert before == tool
    assert scheduled_model_tool(producer) == producer
    props = producer['input_schema']['properties']
    assert 'scheduler_action' not in props
    assert 'settings' not in props['capabilities']['items']['enum']
    assert 'scheduler_run' not in props['capabilities']['items']['enum']
    assert set(props['tool_names']['items'].get('enum', [])) == set(names) - CRON_EXECUTION_BLOCKED_TOOLS
    check = Draft202012Validator(props['required_outcomes'])
    for kind in ['action', 'artifact', 'fact', 'scheduled_delivery', 'schedule_disabled']:
        outcome = {'id': 'a', 'description': label, 'kind': kind}
        allowed = kind in ('action', 'artifact', 'fact')
        assert check.is_valid([outcome]) == allowed
        for required in (True, False):
            assert check.is_valid([{**outcome, 'required': required}]) == allowed
        if allowed:
            from nullion.request_outcomes import apply_scope
            declaration = {'required_outcomes': [outcome]}
            assert apply_scope({}, declaration, [])['a']['required'] is True
            prior = apply_scope({}, {'required_outcomes': [{**outcome, 'required': False}]}, [])
            assert apply_scope(prior, declaration, [])['a']['required'] is False
    assert scheduled_model_tool({'name':'file_read'}) == {'name':'file_read'}


@settings(deadline=None, max_examples=36)
@given(st.sampled_from(['email_search', 'calendar_list']),
       st.sampled_from(['complete', 'next', 'unknown', 'failed', 'cursor', 'pending_request']),
       st.integers(16, 28))
def test_consumed_listings_keep_inspectable_records_and_current_page(name, state, count):
    from nullion.retained_work_context import producer_context, inspect_retained
    from copy import deepcopy
    rows = [{'id': str(n), 'summary': '例' * 120 + str(n)} for n in range(count)]
    output = {'results': rows}
    if state != 'unknown':
        output['has_more'] = state == 'next'
    if state in {'next', 'cursor'}:
        output['next_page_token'] = '次'
    if state == 'pending_request':
        output['next_page_request'] = {'page_token': '次'}
    results = [ToolResult(str(i), name, 'failed' if state == 'failed' else 'completed',
                          output, error='失敗' if state == 'failed' else None) for i in range(2)]
    messages = []
    for r in results:
        messages.extend([{'role': 'assistant', 'content': [{'type': 'tool_use', 'id': r.invocation_id,
            'name': name, 'input': {}}]}, {'role': 'user', 'content': [{'type': 'tool_result',
            'tool_use_id': r.invocation_id, 'content': [{'type': 'text', 'text': json.dumps(
                {'output': r.output, 'security': {'untrusted': True}}, ensure_ascii=False)}]}]}])
    before = deepcopy(messages)
    view, enabled = producer_context(messages, results, {r.invocation_id: {'tool_use_id': r.invocation_id}
                                                       for r in results})
    assert messages == before and view[3] == before[3]
    if state != 'complete':
        assert view[1] == before[1]
    else:
        assert enabled
        assert len(view[1]['content'][0]['content'][0]['text']) < len(before[1]['content'][0]['content'][0]['text'])
        window, = inspect_retained({'requests': [{'invocation_id': '0', 'json_pointer': f'/results/{count-1}/summary',
            'offset': 0, 'length': 150}]}, results)['windows']
        assert window['content'] == rows[-1]['summary']


@given(st.sampled_from(['通知 12月', 'طرد اليوم', 'Avis reçu']), st.sampled_from(['summary', 'required_details', 'inline']),
       st.booleans())
def test_source_label_is_shown_once_without_losing_the_destination(label, location, linked):
    from nullion.chat_text import render_report_message
    from tests.report_presentation_fixture import report_fixture
    from nullion.preferences import Preferences
    report, _, _ = report_fixture()
    item = report['sections'][0]['items'][0]
    source = next(x for x in report['sources'] if x['id'] == item['source_ids'][0])
    source['label'] = label
    if linked:
        source['url'] = 'https://example.org/doc'
    if location == 'required_details':
        item[location].append(label)
    else:
        item['summary'] = label if location == 'summary' else f"詳細 ({label})"
    text = render_report_message(report, preferences=Preferences(markdown_style='plain'))
    if linked:
        assert text.count('https://example.org/doc') == 1
    assert text.count(label) == 1


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_scheduled_fact_recovery_uses_actual_reads_and_honors_required_scope(
        read, explicit, missing, paginated, action):
    from nullion.cron_delivery import _recoverable_cron_facts
    workflow = SimpleNamespace(outcomes={'事実': {'kind': 'action' if action else 'fact',
        'required': True, 'description': '記録', 'status': 'pending'}})
    scope = dict.fromkeys(('missing_callable_required_tool_names', 'unavailable_required_tool_names',
        'source_selection_required', 'source_resolution_required', 'connector_source_unavailable',
        'missing_connector_app_scope'), False)
    scope['requested_required_tool_names'] = (['file_read'] if explicit else []) + (['other'] if missing else [])
    reads = [ToolResult('id', 'file_read', 'completed', {'content': '記録'})] if read else []
    facts = _recoverable_cron_facts(workflow, reads, scope, [{'complete': not paginated}])
    assert facts == ({'事実': '記録'} if read and not (missing or paginated or action) else None)


@settings(deadline=None, max_examples=16)
@given(st.booleans(), st.booleans(), st.sampled_from(['項目', 'référence', 'مفتاح']))
def test_scheduled_program_loads_unselected_argument_details_locally(scheduled, selected, key):
    from nullion import code_mode
    from nullion.admin_settings import register_admin_settings_tools, SETTINGS_TOOLS
    from nullion.cron_execution_tools import CronExecutionToolRegistry
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass
    registry = ToolRegistry()
    register_admin_settings_tools(registry)
    schema = {'type': 'object', 'properties': {key: {'type': 'integer', 'minimum': 1}}, 'required': [key]}
    registry.register(ToolSpec('lookup', key, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 2, code_mode_allowed=True, input_schema=schema), lambda _: None)
    if scheduled:
        registry = CronExecutionToolRegistry(registry)
    definitions = registry.list_tool_definitions()
    names = {t['name'] for t in definitions}
    assert names & SETTINGS_TOOLS == (set() if scheduled else SETTINGS_TOOLS)
    state = {'tool_flow_context': {'scheduled_task_run': scheduled}, 'tool_results': [
        ToolResult('s', 'request_tool_scope', 'completed', {'selected_tool_names': ['lookup'] if selected else []})]}
    with patch.dict('os.environ', NULLION_CODE_MODE='on'):
        offered = code_mode.offer_code_mode(definitions, registry, state=state)
    desc = next(t['description'] for t in offered if t['name'] == 'code_mode')
    signature = json.loads(desc.split('Compact scoped signatures: ')[1])['lookup']
    if scheduled and not selected:
        assert signature['arguments'] == signature['required'] == [key]
        assert 'input_schema' not in signature
    else:
        assert signature['input_schema'] == schema
    assert state['completion_requirement_contract_cache']['_code_mode_schemas']['lookup']['input_schema'] == schema


@given(st.sampled_from(['Swagat NYC Indian Cuisine', '東京 食堂', '1917', 'Model Pro 2']),
       st.integers(1, 999), st.sampled_from(['.', ')']))
def test_captured_display_headings_preserve_identity(name, rank, marker):
    from nullion.evidence_alignment import matches_display_title, matches_page_title
    from nullion.research_presentation import render_research_items, ResearchItem, ResearchItemField
    title = f'詳細 | {name} | 位置'
    assert matches_display_title(name, title)
    assert not matches_page_title(name, title)
    assert not matches_display_title(name, f'詳細 | {name} II | 位置')
    field = ResearchItemField('場所', 'fact', '地点', statement='場所は東京です')
    item = ResearchItem(f'{rank}{marker} {name}', 'https://example.org', (field, field), '',
                        listed_url='https://example.org/place', source_is_supporting=True)
    reply = render_research_items((item,))
    assert name in reply and item.title not in reply
    assert reply.count(field.statement) == 1
    assert 'not opened' in reply and item.listed_url in reply


@given(st.booleans(), st.booleans(), st.integers(1, 6), st.booleans())
def test_only_independent_public_text_batches_can_take_more_slots(public, independent, n, shared):
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, _page_parallelism
    batch = PageReadBatch(pages=[{'url': f'https://s{0 if shared else i}.example.org/', 'read_kind': 'text'}
                                 for i in range(n)], independent_pages=independent)
    expected = min(n, 5) if public and not shared and n >= 3 else 2
    assert _page_parallelism(batch, public) == (expected if independent else 1)
    if independent and n >= 3:
        for url in ('https://[', '/relative'):
            batch.pages[-1].url = url
            assert _page_parallelism(batch, public) == 2


@settings(deadline=None, max_examples=6)
@given(st.permutations(['E0123456789abcdef', 'E0000000000000001', 'E1111111111111111']))
def test_research_schema_is_stable_across_capture_order(order):
    from tests.writer_rounds import write_research
    from nullion.request_outcomes import research_answer_definition
    outcomes = {'x': {'kind': 'fact', 'itemized': {'allow_alternative_items': True, 'fields': [{'id': '場所'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    def offer(keys):
        recorded = []
        def create(**options):
            recorded.append(json.dumps(options['tools'], ensure_ascii=False))
            return {'stop_reason': 'end_turn', 'content': []}
        write_research(create, {'tools': [definition]}, definition, outcomes=outcomes,
            candidates={k: {'evidence_ref': k, 'page_title': '店' + k} for k in keys})
        return recorded
    assert offer(order) == offer(sorted(order))


@settings(deadline=None, max_examples=35)
@given(st.lists(st.sampled_from(['Öffnungszeiten', '距離', '徒歩', '方向', '日付', '⭐']), min_size=2, max_size=6, unique=True),
       st.booleans())
def test_shared_choice_reply_has_one_label_per_number(labels, invalid):
    from nullion.chat_text import render_choice_reply
    from nullion.intent_router import selected_numbered_option_context

    payload = {'question': '次は？', 'options': labels}
    if invalid:
        with pytest.raises(ValueError):
            render_choice_reply('回答', {**payload, 'options': [labels[0]] * 2})
        with pytest.raises(ValueError):
            render_choice_reply('回答', {'options': labels})
        return
    text, choices = render_choice_reply('回答', payload)
    for heading in ('選択は？', '¿Cuál?', 'أي؟', '次は？'):
        same = dict(payload, question=heading)
        assert render_choice_reply('回答\n\n' + heading, same) == render_choice_reply('回答', same)
    for body in ('Who Killed Sara?', '[原文](https://example.org)？', 'La suite', '答え\n次は？'):
        assert body in render_choice_reply('回答\n\n' + body, payload)[0]
    for before in (True, False):
        rendered, options = render_choice_reply(
            '原文' if before else '', {**payload, 'question': '次は？' if before else '原文\n\n次は？'},
            render_paragraphs=lambda value: value.replace('原文', '回答'))
        assert (rendered, options) == (text, choices)
    assert choices == tuple(labels)
    for number, label in enumerate(choices, 1):
        assert label in selected_numbered_option_context(str(number), text)


@given(st.sampled_from(['Direct link', '公式', 'Tienda', 'الموقع']), st.booleans(), st.booleans())
def test_primary_item_link_uses_destination_not_requested_role(label, branded, secondary):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    url = 'https://www.directory.test/path?a=1'
    fields = [ResearchItemField(label, 'source_link', url, link_authority='item_page')]
    if secondary:
        fields.append(ResearchItemField('公式サイト', 'source_link', 'https://publisher.test/',
                                        link_authority='publisher'))
    item = ResearchItem('例', url, tuple(fields), '', publisher_site_name='案内' if branded else None)
    text = render_research_items((item,))
    assert text.count(url) == 1 and 'directory.test](' in text and f'[{label}]' not in text
    assert ('[公式サイト](https://publisher.test/)' in text) == secondary


@given(st.lists(st.sampled_from(['cached_tokens', 'cache_write_tokens']), unique=True),
       st.one_of(st.none(), st.booleans(), st.integers(-1, 4096), st.text(max_size=8)))
def test_cache_reads_and_writes_are_optional_separate_counts(keys, count):
    from nullion.model_clients import CodexResponsesModelClient
    details = dict.fromkeys(keys, count)
    usage = CodexResponsesModelClient._completion_metadata({'usage': {
        'input_tokens_details': details, 'total_tokens': 5000}})['usage']
    expected = {'total_tokens': 5000}
    if type(count) is int and count >= 0:
        for key in keys:
            expected['cached_input_tokens' if key == 'cached_tokens' else key] = count
    assert usage == expected


@settings(deadline=None, max_examples=14)
@given(st.sampled_from(["id", "message_id", "event_id", "record_id", "messageId"]), st.booleans(), st.integers(2, 6))
def test_report_deduplication_uses_full_records_and_keeps_invocation_identity(field, same_key, count):
    title = "Renovación de la cuenta"
    records = [{field: "a" if same_key else str(i), "subject": title,
                "body": "支払い期限 " + ("x" * 2000) + str(i)} for i in range(count)]
    projected = cron_delivery._cron_final_repair_account_items({"results": [*records, records[0]]})
    assert len(projected) == count
    assert [row["source_record_id"] for row in projected] == [r[field] for r in records]
    sources = [ToolResult(f"read-{i}", "email_read", "completed", row)
               for i, row in enumerate([*records, records[0]])]
    wire = json.loads(cron_delivery._cron_final_repair_tool_evidence(sources))
    assert len(wire) == count
    assert wire[0]["also_observed_in"] == [f"read-{count}"]


@settings(deadline=None, max_examples=15)
@given(st.sampled_from(["I checked your calendar.", "関連イベント", "Reuniones", "اجتماعات"]), st.integers(1, 9))
def test_account_summary_uses_copied_preview_instead_of_english_intro(header, count):
    titles = [f"予約番号 {i}" for i in range(count)]
    state = {"tool_results": [ToolResult("read", "calendar_list", "completed",
        {"results": [{"summary": value, "start": {"date": "2026-12-01"}} for value in titles]})]}
    assert cron_delivery._cron_account_tool_summary_dumped(state, header + "\n" +
        "\n".join(f"• {value} — 2026-12-01" for value in titles))
    for text in (header, header + "\n• Pagado", header + "\n• " + titles[0] + " — 確認済み"):
        assert not cron_delivery._cron_account_tool_summary_dumped(state, text)


@settings(deadline=None, max_examples=8)
@given(st.sampled_from(["重複なし", "Sin coincidencias", ""]), st.booleans())
def test_report_each_run_cannot_be_suppressed_by_a_silent_repair(text, explicit):
    options = {"alert_delivery_mode": "report_each_run"} if explicit else {}
    job = SimpleNamespace(name="資料", task="毎朝の資料", artifact_delivery_options=options)
    state = {"text": "", "cron_delivery_mode": "report_each_run",
             "tool_results": [ToolResult("read", "web_fetch", "completed", {"text": "資料の一覧"})]}

    class Writer:
        def create(self, **kwargs):
            decision = {"requirements_satisfied": True, "source_state": "available", "evidence_refs": ["e0"],
                        "delivery_decision": "silent", "delivery_reason": "no_verified_match", "report": text}
            return {"content": [{"type": "text", "text": json.dumps(decision)}]}
    cron_delivery._repair_cron_agent_final_text_if_needed(job, state, model_client=Writer())
    assert state.get("cron_alert_delivery_decision") != "silent"
    if text:
        assert state.get("cron_agent_final_repaired") and text in state["text"]
    else:
        assert state.get("response_fulfilled") is False


@settings(deadline=None, max_examples=9)
@given(st.sampled_from(["stolen", "expired", "same"]), st.booleans())
def test_only_current_live_lease_can_publish_or_renew(change, stopped):
    with TemporaryDirectory() as directory:
        path = Path(directory) / "runtime.db"
        with scheduler.execution_lease(path, "資料") as acquired:
            assert acquired and scheduler.owns_current_execution()
            checker = scheduler.execution_cancellation_checker(lambda: stopped)
            assert checker() == stopped
            token = scheduler.current_execution_token()
            with scheduler.connection(path) as conn:
                if change == "stolen":
                    conn.execute("UPDATE cron_execution_leases SET token='other'")
                if change == "expired":
                    conn.execute("UPDATE cron_execution_leases SET expires_at='2000-01-01'")
            assert scheduler.owns_current_execution() == (change == "same")
            assert scheduler.renew(path, "資料", token) == (change == "same")
            assert checker() == (stopped or change != "same")
            if checker():
                stopped_result = dict(tool_results=[{"verified": True}])
                stopped_result.update(cron_delivery._cron_run_cancelled_result())
                assert stopped_result["tool_results"] == [{"verified": True}]
                assert stopped_result["reason"] == ("stopped_by_user" if change == "same"
                                                    else "cron_execution_lease_lost")
                assert bool(stopped_result.get("cron_run_cancelled")) == (change == "same")
        assert scheduler.owns_current_execution()


@settings(deadline=None, max_examples=10)
@given(st.sampled_from(["same", "other_run", "changed_owner", "finished", "edited", "missing"]))
def test_approval_finalization_never_touches_a_newer_or_edited_run(change):
    from nullion import crons
    from nullion.scheduled_budget import job_binding

    with TemporaryDirectory() as directory:
        path = Path(directory) / "runtime.db"
        job = crons.CronJob(id="A", name="資料", schedule="0 1 * * *", task="資料を送る",
                            last_run="2026-12-01T18:00:00+00:00", last_result="waiting_for_approval")
        binding = job_binding(job)
        if change == "other_run":
            job.last_run = "2026-12-02T18:00:00+00:00"
        if change == "edited":
            job.task = "datos"
        if change == "changed_owner":
            job.creator_user_id = "b"
        if change == "finished":
            job.last_result = "error"
        with patch.object(crons, "_runtime_db_path", return_value=path):
            assert crons._save_crons_db([job])
            for _ in range(2):
                scheduler.checkpoint_approved_run(path, "A" if change != "missing" else "B", binding)
            current, = scheduler.load_jobs(path)
            assert current.last_result == ("ok" if change == "same" else job.last_result)
            assert current.task == job.task and current.last_run == job.last_run



@settings(deadline=None, max_examples=20)
@given(st.integers(2, 18), st.integers(1, 17), st.sampled_from(["partial", "unknown"]))
def test_telegram_chunk_projection_never_credits_an_unconfirmed_suffix(total, count, failure):
    from nullion.telegram_app import _TelegramTextAcknowledgements
    from nullion.messaging_adapters import PlatformDeliveryReceipt

    confirmed = min(total - 1, count)
    acks = _TelegramTextAcknowledgements(planned=total)
    for index in range(confirmed):
        acks.add(SimpleNamespace(message_id=20 + index), f"資料{index}")
    pending = PlatformDeliveryReceipt("r", "telegram", "77", failure, False, 0, False,
                                      delivery_progress={"partial_text": True}, error="interrupted")
    receipt = acks.project(pending)
    progress = receipt.delivery_progress
    assert receipt.delivered_text == "\n".join(f"資料{i}" for i in range(confirmed))
    assert receipt.message_id == "20"
    assert progress["message_ids"] == [str(20 + i) for i in range(confirmed)]
    assert progress["confirmed_text_chunks"] + progress["uncertain_text_chunks"] + progress["unsent_text_chunks"] == total
    assert progress["partial_text"] and not progress["confirmed_text"]


@settings(deadline=None, max_examples=8)
@given(st.integers(1, 4), st.booleans())
def test_upload_proof_describes_only_verified_snapshot_bytes(count, tampered):
    import asyncio
    from hashlib import sha256
    from nullion.messaging_adapters import verified_platform_upload_paths, VerifiedUploadChanged

    async def send():
        with TemporaryDirectory() as directory:
            paths = tuple(Path(directory) / f"{i}.txt" for i in range(count))
            for path in paths:
                path.write_text("資料 " + path.name)
            hashes = {str(path.resolve()): sha256(path.read_bytes()).hexdigest() for path in paths}
            if tampered:
                paths[-1].write_text("changed")
            proofs = []
            async with verified_platform_upload_paths(paths, hashes, snapshot_digests=proofs) as uploaded:
                assert not tampered
                for path in paths:
                    path.write_text("after snapshot")
                assert proofs == list(hashes.values()) == [sha256(path.read_bytes()).hexdigest() for path in uploaded]

    if tampered:
        with pytest.raises(VerifiedUploadChanged):
            asyncio.run(send())
    else:
        asyncio.run(send())



@settings(deadline=None, max_examples=12)
@given(st.integers(1, 5), st.booleans(), st.booleans())
def test_schedule_revision_and_health_lookup_isolation(count, edit, settle):
    from nullion import crons, tracker_status
    from nullion.scheduled_budget import job_binding

    with TemporaryDirectory() as root, patch.object(crons, "_RUNTIME_DB_PATH", Path(root) / "runtime.db"):
        path = crons._runtime_db_path()
        jobs = [crons.CronJob(id=f"定期{i}", name="復習", schedule="0 1 * * *", task=f"consulta{i}",
                              last_run="2026-12-01T18:00:00+00:00", last_result="waiting_for_approval")
                for i in range(count)]
        assert all(x["last_outcome"] is None for x in tracker_status.tracker_statuses(
            path, jobs, reconcile=False).values()) and not path.exists()
        assert crons._save_crons_db(jobs)
        for job in jobs:
            tracker_status.start_check(path, job, job.id)
            tracker_status.finish_check(path, job, job.id, {"suspended_for_approval": True})
        first = jobs[0]
        binding = job_binding(first)
        cached = crons.get_cron(first.id, refresh_next_runs=False)
        cached.task += "+++"
        assert crons.get_cron(first.id, refresh_next_runs=False).task == first.task
        cached.task = first.task
        if edit:
            crons.update_cron(first.id, name="Autre")
            with pytest.raises(RuntimeError):
                crons.update_cron(first.id, _current=cached, name="No")
        if settle:
            scheduler.checkpoint_approved_run(path, first.id, binding, run_id=first.id)
        # A plain list must never take a competing write lock.
        with sqlite3.connect(path) as writer:
            writer.execute("BEGIN IMMEDIATE")
            statuses = tracker_status.tracker_statuses(path, jobs, reconcile=False)
        assert set(statuses) == {j.id for j in jobs}
        for job in jobs:
            resolved = job is first and settle and not edit
            assert statuses[job.id]["last_outcome"] == ("succeeded" if resolved else "waiting_for_approval")
            assert statuses[job.id]["successful_checks_24h"] == int(resolved)
            assert statuses[job.id]["last_delivery_succeeded"] == resolved


@given(st.text(min_size=1, max_size=100), st.booleans(), st.booleans())
def test_saved_task_confirmation_uses_the_exact_content_digest(task, existing_receipt, changed):
    from nullion.request_outcomes import cron_receipt_fields
    from nullion.workflow_recovery import fingerprint
    from nullion.tools import _cron_update_changes, _cron_change_details

    original = task + ("Δ" if changed else "")
    old, new = SimpleNamespace(task=original), SimpleNamespace(task=task)
    changes = _cron_update_changes(old, new, {"task": task})
    assert changes == [{"field": "task", "label": "Task instructions", "changed": changed}]
    expected = {"fields": {"task": original, "enabled": False}}
    output = {"enabled": False, **({"task": task} if existing_receipt else {"task_digest": fingerprint(task)})}
    assert (cron_receipt_fields(expected, output) == output) is (not changed)
    assert expected["fields"]["task"] == original
    assert _cron_change_details(changes, existing=old, updated=new) == [
        "Task instructions updated." if changed else "Task instructions unchanged."]


@given(st.sampled_from(["東京", "Égypte", "New Town", "Αθήνα"]), st.booleans(), st.booleans(),
       st.sampled_from(["forecast", "geocode", "none"]))
@settings(deadline=None, max_examples=16)
def test_only_location_is_reused_and_weather_failures_are_not_cached(place, enabled, hourly, failure):
    from nullion.tools import ToolInvocation, _build_weather_forecast_handler

    calls = []
    def api(url, timeout):
        kind = "geocode" if "/search?" in url else "forecast"
        calls.append(kind)
        if kind == failure and calls.count(kind) == 1:
            raise TimeoutError("測定不能")
        if kind == "geocode":
            return {"results": [{"latitude": 40, "longitude": -77, "name": place}]}
        return {"current": {"temperature_2m": calls.count(kind), "weather_code": 0}}

    with patch.dict("os.environ", {"NULLION_WEATHER_LOCATION_CACHE_TTL_SECONDS": "100" if enabled else "0"}):
        invoke = _build_weather_forecast_handler(api)
        for index in range(3):
            result = invoke(ToolInvocation(str(index), "weather_forecast", "web:a", {
                "location_text": place.upper() if index else place,
                "show_current_summary": True, "include_hourly": hourly}))
            if index == 0 and failure != "none":
                assert result.status == "failed"
                phase = "location" if failure == "geocode" else "forecast"
                timings = turn_telemetry._tool_component_timings(result)
                assert timings["failed_component"] == phase and timings["component_ms"][phase] >= 0
            else:
                assert result.status == "completed", result
                assert result.output["current"]["temperature_2m"] == calls.count("forecast")
                assert result.output["show_current_summary"] == (not hourly)
                assert set(result.response_requirements["_timings_ms"]) == {"location", "forecast"}
        assert calls.count("geocode") == (1 + int(failure == "geocode") if enabled else 3)
        assert calls.count("forecast") == 3 - int(failure == "geocode")



@settings(deadline=None, max_examples=24)
@given(st.lists(st.tuples(st.sampled_from(["body_payload", "body"]), st.booleans(),
                          st.text(alphabet="aA\\\n東京🎉é", min_size=1, max_size=45)), min_size=1, max_size=9),
       st.integers(1, 60), st.integers(0, 6000))
def test_account_views_preserve_successful_ownership_and_exact_body_ranges(samples, multiplier, extra):
    from nullion.source_context_projection import compact_email_batch, account_records, native_mail_messages
    from nullion.retained_work_context import inspection_request, native_account_research_references
    from jsonpointer import resolve_pointer

    rows = []
    expected = []
    for index, (key, success, content) in enumerate(samples):
        identity = str(index)
        body = content * multiplier + f"支払 {index}"
        native = {"id": identity, "message": {"id": identity, "subject": "更新", key: body},
                  "evidence_scope": {"kind": "email_message"}}
        pointer = f"/messages/{index}/output/message/{key}"
        rows.append({"id": identity, "invocation_id": f"child-{index}",
                     "status": "completed" if success else "failed", "output": native,
                     "inspection_request": inspection_request("batch", pointer)})
        if success:
            expected.append(identity)
    batch = {"result_kind": "email_message_batch", "messages": rows}
    before = json.dumps(batch)
    assert [row.source_record_id for row in account_records(batch)] == expected
    assert [native["id"] for _, native in native_mail_messages(batch)] == expected
    base = compact_email_batch(batch, max_chars=0)
    size = lambda value: len(json.dumps(value, ensure_ascii=False))
    limit = size(base) + extra
    shown = compact_email_batch(batch, max_chars=limit)
    assert size(shown) <= limit
    assert [row["id"] for row in shown["messages"]] == [row["id"] for row in rows]
    for row, projected in zip(rows, shown["messages"], strict=True):
        assert row["inspection_request"] == projected["inspection_request"]
        if row["status"] != "completed":
            assert "message" not in (projected.get("output") or {})
        elif "output" not in projected:
            assert projected["output_partial"]
        else:
            for key in ("body", "body_payload"):
                if key in (message := projected["output"]["message"]):
                    assert row["output"]["message"][key].startswith(message[key])
                    if message[key] != row["output"]["message"][key]:
                        assert projected["output_partial"] and message["body_truncated"]
    from nullion.request_outcomes import _resolve_excerpt_reference

    result = ToolResult("batch", "email_read", "completed", batch)
    fields = native_account_research_references([result], lambda _: True, budget=32000)
    assert bool(fields) == bool(expected)
    for field in fields:
        ref = _resolve_excerpt_reference({"evidence_ref": field["evidence_ref"]}, [result])
        pointer = field["json_pointer"]
        assert ref["json_pointer"] == pointer and ref["value"] == field["value"]
        assert pointer.split("/")[2] in expected
        actual = resolve_pointer(batch, pointer)
        start = ref.get("offset", 0)
        assert actual[start:start+len(ref["value"])] == ref["value"]
    assert before == json.dumps(batch)


@settings(deadline=None, max_examples=8)
@given(st.integers(0, 50), st.booleans())
def test_writer_deadline_includes_inspection_and_recovery(delay, large):
    from nullion import cron_delivery as delivery
    clock = [0.]
    calls = []
    text = "Nombre" * (320 if large else 1)
    state = {"text": "資料", "response_presentation": {"kind": "source_preview"},
             "tool_results": [ToolResult(str(i), "email_read", "completed", {"message": {
                 "id": str(i), "subject": f"更新{i}", "body_payload": text + str(i)}})
                 for i in range(7 if large else 1)]}

    class Writer:
        def create(self, **kwargs):
            seconds = kwargs["timeout"]
            assert 0 < seconds <= 105 - clock[0]
            calls.append(seconds)
            if len(calls) == 1:
                clock[0] += min(delay, seconds)
                return {"content": [{"type": "text", "text": "{}"}]}
            clock[0] += seconds
            raise TimeoutError("予算")

    with patch.object(delivery, "time", SimpleNamespace(monotonic=lambda: clock[0])):
        delivery._repair_cron_agent_final_text_if_needed(
            SimpleNamespace(name="定期", task="まとめ"), state, model_client=Writer())
    assert state["cron_agent_final_repair_failed"] and len(calls) == 2
    assert calls[0] == (105 if large else 45)
    assert clock[0] <= 105



@settings(deadline=None, max_examples=12)
@given(st.sampled_from(["same", "edit", "replace", "no_check", "already_sent", "changed_owner"]),
       st.booleans())
def test_scheduled_approval_only_claims_the_saved_waiting_run(mutation, succeeded):
    from nullion import approval_resume, crons, tracker_status
    from nullion.scheduled_budget import job_binding

    with TemporaryDirectory() as directory, patch.object(crons, "_RUNTIME_DB_PATH", Path(directory) / "t.db"):
        path = crons._runtime_db_path()
        job = crons.CronJob(id="A", name="定期", schedule="0 1 * * *", task="予定を送る",
                            last_run="2026-12-01T18:00:00+00:00", last_result="running")
        binding = job_binding(job)
        assert crons._save_crons_db([job])
        tracker_status.start_check(path, job, "run")
        assert scheduler.pause_scheduled_run(path, job, "run")
        flow = {"scheduled_task_run": True, "cron_id": job.id, "scheduled_job_binding": binding,
                "scheduled_check_id": "missing" if mutation == "no_check" else "run"}
        store = SimpleNamespace(_memory_checkpoint_path=path,
            get_approval_request=lambda _: SimpleNamespace(context={"trigger_flow": flow}))
        if mutation == "edit":
            crons.update_cron(job.id, task="新しい予定")
        elif mutation == "changed_owner":
            crons.update_cron(job.id, workspace_id="elsewhere")
        elif mutation == "replace":
            current = crons.get_cron(job.id, refresh_next_runs=False)
            current.last_run = "2026-12-02T18:00:00+00:00"
            crons.save_crons([current])
        elif mutation == "already_sent":
            scheduler.checkpoint_approved_run(path, job.id, binding, run_id="run")
        if mutation != "same":
            with pytest.raises(approval_resume.StaleScheduledApproval):
                approval_resume.claim_approved_tool_use(store, "approval")
            return
        assert approval_resume.claim_approved_tool_use(store, "approval")
        assert not approval_resume.claim_approved_tool_use(store, "approval")
        scheduler.checkpoint_approved_run(path, job.id, binding, run_id="run", succeeded=succeeded)
        scheduler.checkpoint_run_outcome(path, job, "waiting_for_approval")
        tracker_status.finish_check(path, job, "run", {"suspended_for_approval": True})
        saved, = scheduler.load_jobs(path)
        assert saved.last_result == ("ok" if succeeded else "error: approved send unconfirmed")
        status = tracker_status.tracker_statuses(path, [job], reconcile=False)[job.id]
        assert status["last_delivery_succeeded"] is succeeded


@settings(deadline=None)
@given(st.sampled_from(["wrong_id", "list", "empty", "changed", "stale_bulk", "same"]))
def test_toggles_bind_to_the_authorized_row_and_do_not_report_false_success(mutation):
    from nullion import crons
    from nullion.tools import ToolInvocation, _build_toggle_cron_handler

    with TemporaryDirectory() as directory, patch.object(crons, "_RUNTIME_DB_PATH", Path(directory) / "t.db"), \
            patch("nullion.connections.workspace_id_for_principal", return_value="home"):
        path = crons._runtime_db_path()
        rows = [crons.CronJob(id=f"job-{n}", name=f"予定{n}", schedule="0 1 * * *",
                               workspace_id="home", task="確認", enabled=True) for n in range(2)]
        assert crons._save_crons_db(rows)
        current = crons.get_cron(rows[1].id, refresh_next_runs=False)
        if mutation in {"wrong_id", "list", "empty"}:
            payload = {"wrong_id": rows[0].to_dict(), "list": [], "empty": None}[mutation]
            with sqlite3.connect(path) as conn:
                conn.execute("UPDATE reminders_crons SET payload=? WHERE item_key=?",
                             (json.dumps(payload), current.id))
            with pytest.raises(ValueError):
                crons.get_cron(current.id, refresh_next_runs=False)
        if mutation == "changed":
            crons.update_cron(current.id, workspace_id="elsewhere")
            with pytest.raises(RuntimeError):
                crons.toggle_cron(current.id, False, _current=current)
            assert crons.get_cron(current.id, refresh_next_runs=False).enabled
            return
        toggle = crons.toggle_cron

        def concurrent_edit(job_id, enabled, *, _current):
            if mutation == "stale_bulk" and job_id == current.id:
                crons.update_cron(job_id, workspace_id="elsewhere")
            return toggle(job_id, enabled, _current=_current)

        with patch.object(crons, "toggle_cron", concurrent_edit):
            result = _build_toggle_cron_handler()(ToolInvocation("変更", "toggle_cron", "web:a",
                {"enabled": False, "all_current_workspace": True}))
        assert (result.status == "completed") == (mutation in {"same", "stale_bulk"})
        if mutation == "stale_bulk":
            # What worked is kept, and the receipt names what was left out.
            assert result.output["unconfirmed_ids"] == [row["id"] for row in result.output["not_done"]] == [current.id]
            assert any(current.name in line for line in result.output["action_receipt"]["not_done"])
            assert result.output["updated_count"] == 1
            assert [r["id"] for r in result.output["results"]] == [rows[0].id]
            assert crons.get_cron(current.id, refresh_next_runs=False).enabled
        elif mutation != "same":
            assert result.output["reason"] == "scheduler_unreadable"


@given(st.booleans(), st.booleans(), st.sampled_from(["duplicate_cron_create_resolved_as_update", "別", None]))
def test_only_matching_repeat_create_can_use_an_update_receipt(matched, flag, reason):
    from nullion.request_outcomes import _expected_cron_action

    data = {"id": "a", "existing_cron_id": "a" if matched else "b", "created_new": flag, "reason": reason}
    assert (_expected_cron_action(data, None) == "updated") == (
        matched and not flag and reason == "duplicate_cron_create_resolved_as_update")


@settings(deadline=None)
@given(st.sampled_from(["cancel", "deadline", "after_geocode", "explicit_days", "normal"]),
       st.integers(min_value=1, max_value=7))
def test_weather_respects_deadlines_and_explicit_forecast_requirement(mode, days):
    from nullion import tools

    calls = []
    def api(url, timeout):
        assert 0 < timeout <= .8
        calls.append(url)
        return ({"results": [{"latitude": 45, "longitude": 31, "name": "港"}]}
                if "/search?" in url else {"current": {"temperature_2m": 40}})

    with patch.object(tools, "tool_execution_remaining_seconds", return_value=0 if mode == "deadline" else .8), \
         tools.tool_execution_cancellation_scope(lambda: mode == "cancel" or (mode == "after_geocode" and bool(calls))):
        result = tools._build_weather_forecast_handler(api)(tools.ToolInvocation("a", "weather_forecast", "web:b",
            {"location_text": "港", "show_current_summary": True,
             **({"forecast_days": days} if mode == "explicit_days" else {})}))
    if mode in {"normal", "explicit_days"}:
        assert result.status == "completed"
        assert result.output["show_current_summary"] is (mode == "normal")
    else:
        assert result.status == "failed"
        assert len(calls) == int(mode == "after_geocode")


@given(st.one_of(st.none(), st.booleans(), st.floats(), st.text(max_size=10)))
def test_component_timing_never_publishes_a_connector_payload(value):
    import math
    result = ToolResult("i", "weather_forecast", "failed", {}, response_requirements={
        "_timings_ms": {"location": value, "token": "secret"}, "_failed_phase": "hidden"})
    safe = turn_telemetry._tool_component_timings(result)
    assert safe == ({"component_ms": {"location": value}} if type(value) is float and
                    math.isfinite(value) and value >= 0 else {})



@given(st.sampled_from(["succeeded", "partial", "unknown", "failed"]),
       st.sampled_from(["partial", "unknown"]), st.integers(0, 6), st.integers(0, 5))
def test_split_caption_failure_combines_only_real_receipts(text_status, file_status, acknowledged, documents):
    from nullion.delivery_acknowledgement import UnconfirmedDelivery
    from nullion.messaging_adapters import _combine_caption_failure

    ids = [f"text-{i}" for i in range(acknowledged)]
    file_ids = [f"file-{i}" for i in range(documents)]
    complete = text_status == "succeeded" and acknowledged > 0
    text = SimpleNamespace(ok=complete, receipt=SimpleNamespace(text_delivered=bool(acknowledged),
        message_id=next(iter(ids), None), delivery_progress={"message_ids": ids, "confirmed_text": complete}),
        unconfirmed=None if complete else UnconfirmedDelivery(status=text_status, partial_text=bool(acknowledged)))
    result = _combine_caption_failure(text, UnconfirmedDelivery(
        status=file_status, confirmed=file_ids, message_ids=file_ids))
    assert result.confirmed_text is complete
    assert result.partial_text == bool(acknowledged and not complete)
    assert result.message_ids == tuple(ids + file_ids)
    assert result.any_output_confirmed == bool(acknowledged or documents)
    assert result.status == ("unknown" if "unknown" in (text_status, file_status) else "partial")



@settings(deadline=None, max_examples=24)
@given(st.sampled_from(["threadId", "thread_id", "id", "messageId"]), st.integers(1, 800),
       st.integers(0, 1800), st.booleans())
def test_account_record_handles_are_atomic_and_headers_are_never_new_records(key, length, budget, body):
    from nullion.workflow_reasoning import compact_evidence_value
    from nullion.source_context_projection import native_mail_messages

    identity = "先" + "x" * length + "尾"
    record = {key: identity, "payload": {"headers": [{"name": "From", "value": "a@hidden.example"}]}}
    items = cron_delivery._cron_final_repair_account_items({"results": [record]})
    field = "source_thread_id" if key.startswith("thread") else "source_record_id"
    assert items == [{field: identity}]
    evidence, _ = compact_evidence_value({"items": items, "also_observed_in": [identity]}, max_chars=budget)
    if evidence:
        assert all(r[field] == identity for r in evidence.get("items", []))
        assert all(v == identity for v in evidence.get("also_observed_in", []))
    native = {"evidence_scope": {"kind": "email_message"},
              "message": {"id": identity, "subject": "期限", **({"body": "3月1日"} if body else {})}}
    batch = {"result_kind": "email_message_batch", "complete": False, "completed_messages": 1,
             "messages": [{"status": "failed", "output": {"message": {"body": "forbidden"}}},
                          {"id": identity, "status": "completed", "output": native}]}
    assert len(list(native_mail_messages(batch))) == int(body)
    result = ToolResult("b", "email_read", "failed", batch, "partial")
    assert not cron_delivery._current_cron_receipts([result])
    assert cron_delivery._current_cron_receipts([result], include_partial_reads=True) == [result]
    evidence = json.loads(cron_delivery._cron_final_repair_tool_evidence([result]))
    message, = evidence[0]["items"]
    assert message["source_pointer"] == "/messages/1/output/message"
    assert message["source_record_id"] == identity
    assert message.get("evidence_excerpt") == ("3月1日" if body else None)
    assert cron_delivery._source_has_records(evidence[0])
    assert cron_delivery._source_has_records({"source_scope": {"result_count": length}})
    assert cron_delivery._source_has_records({"source_data": [record]})
    assert not cron_delivery._source_has_records({"source_scope": {"result_count": 0}})
    result.response_requirements = {"_retained_observation": True}
    assert not cron_delivery._current_cron_receipts([result], include_partial_reads=True)



@settings(deadline=None, max_examples=24)
@given(st.sampled_from(["café", "劇場", "متجر"]), st.integers(1, 49),
       st.sampled_from(["json", "csv", "tsv", "txt", "missing", "broken"]), st.booleans())
def test_report_records_roundtrip_complete_urls_optional_fields_and_tables(name, count, ext, canonical):
    import csv
    from nullion.structured_handoff import context_records, tool_records

    urls = [f"https://example.test/{prefix}/a?q={n}"
            for prefix, n in (("current", count), ("archive", count), ("current", count + 1))]
    cols = ["title", "url", "text", "canonical_url"]
    rows = [dict(zip(cols, (name, url, "原文" if i == 0 else "", urls[0] if canonical and i == 1 else "")))
            for i, url in enumerate(urls)]
    rows.append({**rows[0], "title": "同じ", "text": "二度目"})
    expected = [urls[0], urls[2]] if canonical else urls
    receipts = [ToolResult("f", "browser_extract_items", "failed", {"items": [{"url": "https://wrong.test", "title": "no"}]}),
                ToolResult("r", "browser_extract_items", "completed", {"items": rows})]
    passed = tool_records(receipts, limit=15, provenance=True)
    assert [item["url"] for item in passed] == expected
    assert [item["index"] for item in passed] == list(range(1, len(expected) + 1))
    assert all(item["source_tool"] == "browser_extract_items" for item in passed)
    assert context_records({"records": passed}, [], limit=15)[0]["source_text"] == "原文"
    with TemporaryDirectory() as tmp:
        path = Path(tmp)/("items." + ("json" if ext == "broken" else ext))
        if ext == "json":
            path.write_text(json.dumps({"records": rows}))
        elif ext in ("csv", "tsv"):
            with path.open("w", encoding="utf-8-sig", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=cols, delimiter="," if ext == "csv" else "\t")
                writer.writeheader()
                writer.writerows(rows)
        elif ext == "txt":
            path.write_text("| " + " | ".join(cols) + " |\n|---|---|---|---|\n" +
                "\n".join("| " + " | ".join(row.values()) + " |" for row in rows))
        elif ext == "broken":
            path.write_bytes(b"\xff")
        with patch.object(Path, "open", autospec=True, side_effect=Path.open) as read:
            records = context_records({}, [path, path], limit=15)
            assert read.call_count <= 1
        if ext in ("missing", "broken"):
            assert records == []
        else:
            assert [r["url"] for r in records] == expected
            assert records[0]["source_text"] == "原文" and records[-1]["title"] == name


@settings(deadline=None, max_examples=12)
@given(st.sampled_from(["店", "أصل", "Exposé"]), st.integers(0, 19), st.booleans())
def test_report_markdown_honors_code_escaped_pipes_and_link_destinations(label, number, coded):
    from nullion.structured_handoff import context_records, table_records

    url = f"https://example.test/place_({number})"
    text = (f"| title | link | 注記 |\n| :--- | --- | --- |\n"
            f"| {label} \\| {number} | [頁]({url}) | 一<br>二 |\n")
    if coded:
        text = "\x60\x60\x60\n" + text + "\x60\x60\x60\n"
        assert list(table_records(text)) == []
        return
    row, = context_records({"output": text}, [], limit=5)
    assert row["title"] == f"{label} | {number}"
    assert row["url"] == url and row["extra_fields"]["注記"] == "一 二"


@given(st.sampled_from(["完成", "taxé", "فاتورة"]), st.booleans(), st.booleans(),
       st.sampled_from(["ok", "completed", "failed", "partial", "running", "blocked"]))
def test_file_ownership_and_path_listings_match_across_surfaces(label, persisted, read_first, status):
    from dataclasses import asdict
    from nullion import chat_operator, response_fulfillment_contract as contract, web_app
    from nullion.execution_outcome import normalized_tool_result_status

    location = Path("/tmp") / f"{label} ü.docx"
    write = ToolResult("w", "file_write", status, {"path": str(location)})
    view = ToolResult("v", "browser_open", "completed", {"record": {"url": location.as_uri()}})
    results = [view, write] if read_first else [write, view]
    if persisted:
        results = list(map(asdict, results))
    expected = not read_first and status in ("ok", "completed")
    for surface in (chat_operator, contract):
        assert bool(surface._consumed_file_write_artifact_paths(results)) == expected
    assert normalized_tool_result_status(write) == normalized_tool_result_status(asdict(write))
    for listing in (web_app._web_terminal_stdout_is_path_listing,
                    contract._terminal_exec_stdout_is_path_listing, chat_operator._terminal_stdout_is_path_listing):
        assert listing({"stdout": f"{location}\n{label}.pdf\n"})
        assert not listing({"stdout": str(location), "stderr": "失敗"})
        assert not listing({"stdout": "https://test.invalid/a.pdf"})



@settings(deadline=None, max_examples=12)
@given(st.sampled_from([1, 3, 51, 500, 501, 600]), st.sampled_from(["output", "context"]), st.booleans())
def test_structured_report_keeps_original_dependency_and_complete_count(size, key, link):
    from nullion.deep_agent_runner import _browser_item_records_from_context
    from nullion.structured_handoff import context_records

    data = [{"title": "既存", "url": f"https://example.test/{i}"} for i in range(size)]
    from nullion.structured_handoff import expected_rows, prompt_preview

    payload = {"records": data, "expected_rows": size}
    entry = turn_planning._dependency_context_entry_from_result(
        SimpleNamespace(task_id="収集", title="外部"),
        SimpleNamespace(**{"context_out" if key == "context" else key: payload}),
    )
    context = {"schema": "nullion.dependency_context.v1", "dependencies": [
        {"context": {"expected_rows": size + 100}}, entry]}
    preview = prompt_preview(context)
    assert len(preview) <= 16_100 and entry[key] == payload
    if size >= 500:
        assert preview.startswith("Partial view")
    assert expected_rows(context) == size
    observed = context_records({"items": [{**data[0], "source_text": "=2+3"}]}, [])
    rows = _browser_item_records_from_context(context, observed=observed)
    assert len(rows) == size and [x["url"] for x in rows] == [x["url"] for x in data]
    assert rows[0]["source_text"] == "=2+3"
    with TemporaryDirectory() as tmp:
        root = Path(tmp) / "files"
        root.mkdir()
        outside = Path(tmp) / "other.json"
        outside.write_text(json.dumps(data))
        actual = outside
        if link:
            actual = root / "alias.json"
            actual.symlink_to(outside)
        supplied = {"workspace_files": [{"path": str(actual)}], "workspace_file_paths": [str(actual)]}
        assert _browser_item_records_from_context(supplied, roots=(root,)) == []
        assert len(_browser_item_records_from_context(supplied, roots=(outside.parent,))) == size


@settings(deadline=None, max_examples=16)
@given(st.sampled_from(["browser_read_pages", "browser_run_task"]), st.booleans(),
       st.sampled_from(["[1]\n", "{}\n", "réf [23]\n"]), st.booleans())
def test_native_page_collection_and_cited_table_survive_report_handoff(tool, complete, prefix, as_json):
    from nullion.structured_handoff import context_records, tool_records
    from dataclasses import asdict

    origin, other = "https://site.test/a", "https://site.test/b"
    receipt = ToolResult("p", tool, "completed", {
        "result_kind": "browser_page_collection", "documents": [],
        "pages": [{"page_url": origin, "status": "completed" if complete else "failed"},
                  {"page_url": other, "status": "failed"}],
        "items": [{"title": "甲", "url": origin + "/1", "source_page_url": origin}],
        "details": [{"record": {"title": "乙", "price": "30"}, "source_page_url": origin},
                    {"record": {"title": "丙", "price": "40"}, "source_page_url": other}]})
    records = tool_records([asdict(receipt) if as_json else receipt], provenance=True)
    assert [r["url"] for r in records] == ([origin + "/1", origin] if complete else [])
    assert all(r["source_fields"]["source_page_url"] == origin for r in records)
    result, = context_records({"output": prefix + "| title | link |\n|---|---|\n| 甲 | [1](" + origin + ") |\n"}, [])
    assert result["url"] == origin



@settings(deadline=None, max_examples=12)
@given(st.sampled_from(["one", "batch", "wrong", "other", "none", "mismatch"]), st.booleans())
def test_missing_account_reads_require_matching_current_success(recovery, persist):
    from dataclasses import asdict
    from nullion import cron_delivery as reports

    private = "予定を確認する " * 65
    identifier = "passwordless0194cd4"
    def message(i):
        return {"message": {"body": private, "id": i, "subject": "期限"},
                "provider_id": "主", "evidence_scope": {"kind": "email_message"}}
    def row(i):
        return {"id": i, "status": "completed", "output": message(i)}

    results = [ToolResult("read", "email_read", "failed", {
        "provider_id": "主", "result_kind": "email_message_batch", "requested_messages": 2,
        "messages": [row(identifier), {"id": "欠", "status": "failed", "output": {}}]}),
        ToolResult("calendar", "calendar_list", "completed", {"result_count": 3})]
    payload = {"tool_results": list(map(asdict, results)) if persist else results}
    assert reports._cron_sensitive_account_identifier_copied(payload, identifier)
    assert reports._cron_sensitive_account_body_leaked(payload, private)
    assert not reports._cron_sensitive_account_body_leaked(payload, "予定を確認する")
    assert reports._unresolved_mail_batch(payload["tool_results"])
    if recovery != "none":
        output = message("代" if recovery == "wrong" else "欠")
        if recovery == "other":
            output["provider_id"] = "別"
        if recovery in {"batch", "mismatch"}:
            child = row("欠")
            if recovery == "mismatch":
                child["id"] = "代"
            output = {"provider_id": "主", "result_kind": "email_message_batch", "messages": [child]}
        retry = ToolResult("retry", "email_read", "completed", output)
        payload["tool_results"].append(asdict(retry) if persist else retry)
    assert reports._unresolved_mail_batch(payload["tool_results"]) == (recovery not in {"one", "batch"})


@settings(deadline=None, max_examples=8)
@given(st.booleans(), st.sampled_from(["港", "Palermo", "مدريد"]))
def test_second_location_waiter_obeys_its_deadline_or_cancellation(cancelled, city):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from nullion import tools

    entered, release, waiting, cancel = Event(), Event(), Event(), Event()
    requests = []

    def provider(url, timeout):
        requests.append(url)
        entered.set()
        assert release.wait(5)
        return {"results": [{"name": city, "latitude": 37.7, "longitude": -10.0}]}

    def follower():
        with tools.tool_execution_cancellation_scope(lambda: cancelled and cancel.is_set()):
            with pytest.raises(TimeoutError):
                tools._geocode_weather_location(city, provider, 20)

    lock = tools._WEATHER_LOCATION_CACHE_LOCK
    original = lock.wait
    def observe(timeout=None):
        waiting.set()
        return original(timeout)
    with ThreadPoolExecutor(max_workers=2) as pool:
        leader = pool.submit(tools._geocode_weather_location, city, provider, 20)
        try:
            assert entered.wait(2)
            with patch.object(lock, "wait", side_effect=observe), \
                 patch.object(tools, "tool_execution_remaining_seconds",
                              side_effect=lambda: 0.5 if cancelled or not cancel.is_set() else 0.0):
                child = pool.submit(follower)
                assert waiting.wait(2)
                cancel.set()
                child.result(1.5)
        finally:
            release.set()
        assert leader.result(1.5)["name"] == city and len(requests) == 1


@given(st.sampled_from(["scheduled", "artifact", "tracking", "other", "web", "unavailable"]))
def test_weather_first_call_never_short_circuits_other_requested_work(kind):
    from nullion.turn_context_policy import TurnToolScopeDecision
    decision = TurnToolScopeDecision(**{
        "scheduled": {"scheduler_action": "create"}, "artifact": {"requested_artifact_extensions": (".csv",)},
        "tracking": {"tracking_mode": "recurring"}, "other": {"requested_tool_names": ("calendar_list",)},
        "web": {"web_action": "live_research"}, "unavailable": {"required_tool_names": ("custom",)},
    }[kind])
    result = ToolResult("w", "weather_forecast", "completed", {"show_current_summary": True})
    state = {"tool_registry": SimpleNamespace(turn_tool_scope_decision=decision), "tool_results": [result],
             "user_message": "天気", "tool_flow_context": {}}
    assert turn_native._complete_native_read_presentation(state, None) is None


@settings(deadline=None, max_examples=48)
@given(st.booleans(), st.sampled_from(["completed", "failed", "wrong_id", "other_tool"]),
       st.sampled_from(["missing", "failed", "unknown", "partial", "no_text", "succeeded"]),
       st.booleans(), st.booleans())
def test_scheduled_email_and_report_need_distinct_receipts(reverse, outcome, publication, as_dict, fulfilled):
    import asyncio
    from dataclasses import asdict
    from nullion import approval_resume
    from nullion.approvals import ApprovalStatus

    flow = {"scheduled_task_run": True, "conversation_id": "telegram:1", "cron_id": "a",
            "planned_action_tool_names": ["email_send"], "requires_artifact_delivery": False,
            "scheduled_chat_delivery_mode": "report", "scheduled_job_binding": "a", "scheduled_check_id": "check"}
    approval = SimpleNamespace(action="use_tool", status=ApprovalStatus.APPROVED, resource="email_send",
                               context={"approval_invocation_id": "i", "trigger_flow": flow})
    store = SimpleNamespace(_memory_checkpoint_path="store")
    results = [ToolResult("i", "email_send", "denied", {}),
               ToolResult("other" if outcome == "wrong_id" else "i",
                          "post" if outcome == "other_tool" else "email_send",
                          "failed" if outcome == "failed" else "completed", {})]
    if reverse:
        results.reverse()
    if as_dict:
        results = list(map(asdict, results))
    reports = approval_resume.ScheduledReportPublication("telegram", "1")
    receipt = None if publication == "missing" else SimpleNamespace(
        channel="telegram", target_id="1", status="succeeded" if publication == "no_text" else publication,
        text_delivered=publication != "no_text")
    with patch.object(scheduler, "checkpoint_approved_run") as checkpoint:
        if as_dict:
            settled = reports.run(approval_resume.settle_scheduled_report, store, approval,
                conversation_id="telegram:1", tool_results=results, fulfilled=fulfilled)
        else:
            report = approval_resume.scheduled_approval_report(approval, conversation_id="telegram:1",
                                                               tool_results=results)
            with patch.object(approval_resume, 'scheduled_approval_report', side_effect=AssertionError):
                settled = reports.run(approval_resume.settle_prepared_report, store, approval, report,
                    conversation_id="telegram:1", fulfilled=fulfilled)
        assert settled is (outcome == "completed")
        if fulfilled:
            checkpoint.assert_not_called()
        asyncio.run(reports.finish(receipt))
        asyncio.run(reports.finish(receipt))
        if settled:
            confirmed = fulfilled and publication == "succeeded"
            checkpoint.assert_called_once_with("store", "a", "a", run_id="check", succeeded=confirmed,
                                               report_missing=not confirmed)
        else:
            checkpoint.assert_not_called()


@settings(deadline=None, max_examples=15)
@given(st.integers(2, 24), st.sampled_from(["資料", "地方", "e", "ا"]))
def test_listing_siblings_keep_distinct_positions_without_inventing_destinations(count, label):
    from nullion.structured_handoff import context_records

    origin = "https://example.test/items"
    rows = [{"title": label, "source_page_url": origin, "source_index": i} for i in range(count)]
    from nullion.structured_handoff import tool_records
    receipt = ToolResult("read", "browser_extract_items", "completed", {"items": rows})
    exported = tool_records([receipt], provenance=True)
    nested = [{k: v for k, v in r.items() if k not in ("source_index", "source_page_url")} for r in exported]
    result = context_records({"items": nested + rows[::-1]}, [])
    assert len(result) == count
    assert all(item["title"] == label and not item["url"] for item in result)


@settings(max_examples=18, deadline=None)
@given(st.integers(2, 16), st.sampled_from(["json", "markdown", "plain"]), st.booleans())
def test_native_text_receipt_carries_the_captured_rows_not_the_document(count, fmt, wrapped):
    from nullion.structured_handoff import tool_records
    rows = [{"title": "資料", "url": f"https://site.test/item#{i}"} for i in range(count)]
    content = {"json": json.dumps(rows), "plain": "検索中", "markdown":
        "|title|url|\n|---|---|\n" + "".join(f"|資料|{row['url']}|\n" for row in rows)}[fmt]
    receipt = {"result_kind": "browser_rendered_text",
               "record": {"url": "https://site.test/start", "text": content, "selector": "main"}}
    if not wrapped:
        receipt["text"] = content
    records = tool_records([ToolResult("r", "browser_extract_text", "completed", receipt)])
    assert [row["url"] for row in records] == ([] if fmt == "plain" else [row["url"] for row in rows])


@settings(max_examples=16, deadline=None)
@given(st.sampled_from([2, 51, 600]), st.booleans(), st.booleans(), st.booleans())
def test_report_reads_full_same_group_data_despite_small_previews_and_other_files(size, persisted, alias, directory):
    import asyncio
    from nullion import deep_agent_runner as runner
    from nullion.context_bus import ContextBus
    from nullion.structured_handoff import expected_rows

    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        source = root / "rows.json"
        unrelated = root / "elsewhere.json"
        items = [{"title": "資料", "url": f"https://site.test/{i}", "source_text": "詳細" * 12} for i in range(size)]
        unrelated.write_text(json.dumps([{"title": str(i), "url": f"https://other.test/{i}"} for i in range(size + 1)]))
        source.write_text(json.dumps(items[:1]))
        results = [
            ToolResult("r", "browser_extract_items", "completed", {"items": items}),
            ToolResult("d", "file_read", "completed", {"entries": [{"path": str(unrelated)}],
                **({"type": "directory"} if directory else {"is_directory": True})}),
        ]
        if persisted:
            results.append(ToolResult("w", "file_write", "completed", {"path": str(source)}))
        task = SimpleNamespace(task_id="reader", group_id="g", title="資料", context_key_out="selected",
                               allowed_tools=["file_write"] if persisted else [])
        config = SimpleNamespace(task=task)
        registry = SimpleNamespace(filesystem_allowed_roots=lambda: (root,))
        records = asyncio.run(runner._prepare_context_handoff(config, tool_registry=registry,
                             tool_results=results, progress_queue=asyncio.Queue()))
        output = runner._context_out_for_task(config, output_text="収集", deliverable_artifacts=[],
                                              tool_results=results, records=records)
        output["expected_rows"] = size
        assert str(unrelated) not in output["workspace_file_paths"]
        bus = ContextBus()
        bus.publish("task_result:reader", turn_planning._dependency_context_entry_from_result(task,
                    SimpleNamespace(output="収集", context_out=output)), group_id="g", task_id="reader", agent_id="a")
        bus.publish("selected", output if alias else {"records": items[:1]},
                    group_id="g", task_id="reader", agent_id="a")
        consumer = SimpleNamespace(context_key_in="selected", group_id="g", task_id="export", dependencies=["reader"])
        context = turn_planning._context_input_for_task(consumer, None, bus)
        assert ("explicit_context" in context) is not alias
        rows = runner._browser_item_records_from_context(context, roots=(root,))
        assert expected_rows(context) == len(rows) == size
        assert [row["url"] for row in rows] == [row["url"] for row in items]


@settings(deadline=None, max_examples=45)
@given(st.sampled_from(["slack", "telegram", "discord"]), st.sampled_from(["report", "confirmation_only"]),
       st.sampled_from(["valid", "missing", "other_target", "other_channel", "lost", "other_file",
                        "changed", "missing_file", "text_only", "wrong_request", "no_paths"]))
def test_approved_chat_reports_require_the_original_destination_and_uploaded_bytes(channel, mode, outcome):
    import asyncio
    from nullion import approval_resume
    from nullion.approvals import ApprovalStatus
    from nullion.artifacts import file_digest

    with TemporaryDirectory() as tmp, patch.object(scheduler, "checkpoint_approved_run") as checkpoint:
        path = Path(tmp) / '報告.csv'
        path.write_text("item,price\nα,2\n")
        digest = file_digest(path)
        if outcome == "missing_file":
            path.unlink()
        flow = {"scheduled_task_run": True, "conversation_id": "cron:worker", "cron_id": "a",
                "scheduled_delivery_conversation_id": channel + ":42",
                "planned_action_tool_names": ["email_send"], "requires_artifact_delivery": True,
                "scheduled_chat_delivery_mode": mode, "scheduled_job_binding": "a"}
        approval = SimpleNamespace(action="use_tool", status=ApprovalStatus.APPROVED, resource="email_send",
            context={"approval_invocation_id": "sent", "trigger_flow": flow})
        send = ToolResult("different" if outcome == "wrong_request" else "sent", "email_send", "completed", {})
        store = SimpleNamespace(_memory_checkpoint_path="sandbox")
        reports = approval_resume.ScheduledReportPublication(channel, "42")
        assert not approval_resume.scheduled_email_confirmation_receipt(
            approval, conversation_id="cron:worker", tool_results=[send])
        approval_resume.settle_scheduled_action(store, approval, send)
        checkpoint.assert_not_called()
        settled = reports.run(approval_resume.settle_scheduled_report, store, approval,
            conversation_id="cron:worker", tool_results=[send], fulfilled=True,
            artifact_paths=[] if outcome == "no_paths" else [str(path)])
        assert settled is (outcome != "wrong_request")
        receipt = SimpleNamespace(channel="unknown" if outcome == "other_channel" else channel,
            target_id="43" if outcome == "other_target" else "42",
            status="failed" if outcome == "lost" else "succeeded", text_delivered=True,
            attachment_count=int(outcome != "text_only"),
            attachment_names=("another.csv" if outcome == "other_file" else path.name,),
            delivery_progress={"attachment_sha256": ["other" if outcome == "changed" else digest]})
        asyncio.run(reports.finish(None if outcome == "missing" else receipt))
        asyncio.run(reports.finish(receipt))
        if settled:
            checkpoint.assert_called_once_with("sandbox", "a", "a", run_id=None,
                succeeded=outcome == "valid", report_missing=outcome != "valid")
        else:
            checkpoint.assert_not_called()


@settings(deadline=None, max_examples=30)
@given(st.sampled_from(["discord","slack"]), st.integers(min_value=0, max_value=6),
       st.sampled_from(["same", "actor", "thread", "different", "quote", "unacknowledged"]))
def test_numbered_access_choices_belong_to_a_delivered_inbox(channel, index, variation):
    from dataclasses import replace
    from nullion import messaging_turn_graph as graph
    from nullion.messaging_adapters import MessagingIngress
    from nullion.operator_commands import OperatorAccessList

    seen = []
    service = SimpleNamespace(_access_lists={}, handle_text_request=lambda **kw: seen.append(kw['text']) or 'ok')
    view = OperatorAccessList("確認", "approval",
        [SimpleNamespace(approval_id=f"ap-{i}") for i in [3, 2, 1]])
    ingress = MessagingIngress(channel=channel, user_id="A", delivery_target_id="D", text="/approvals",
                               delivery_topic_id="T", is_private=True)
    graph.publish_approval_review(service, ingress, SimpleNamespace(access_review=view),
                                  accepted=variation != "unacknowledged")
    msg = replace(ingress, user_id="B" if variation=="actor" else "A",
        delivery_topic_id="U" if variation=="thread" else "T",
        reply_context={"reply_to_message_id":"old-id"} if variation=="quote" else None,
        delivery_target_id="Y" if variation=="different" else "D", text=f"/approve {index}")
    graph._run_service_node({"service": service, "ingress": msg})
    assert seen == ([f"/approve ap-{4-index}"] if variation == "same" and 1 <= index <= 3 else [])



@settings(deadline=None, max_examples=25)
@given(st.integers(0, 55), st.sampled_from(["a", "表", "ب", "➜"]),
       st.sampled_from(["success", "unavailable", "stale"]))
def test_shared_browser_page_reads_report_limits_and_bound_click_never_replays(total, label, case):
    import asyncio
    from unittest.mock import AsyncMock
    from nullion.plugins.browser_plugin.backends.cdp_backend import CDPBackend
    from nullion.plugins.browser_plugin.backends.playwright_backend import PlaywrightBackend

    class Item:
        async def inner_text(self, **kwargs):
            return label * 201
        async def evaluate(self, script):
            return "a"
        async def get_attribute(self, name):
            return "https://example.test/#" + label

    async def check(backend_type):
        item = Item()
        click = AsyncMock(side_effect=None if case == "success" else TimeoutError(case))
        page = SimpleNamespace(click=click, query_selector_all=AsyncMock(return_value=[item]*total),
            locator=lambda selector: SimpleNamespace(first=item), inner_text=AsyncMock(return_value=label))
        backend = object.__new__(backend_type)
        backend._get_page = AsyncMock(return_value=page)
        hits = await backend.find("session", label)
        assert len(hits) == min(total, 50)
        for hit in hits:
            assert hit["matches_truncated"] == (total > 50) and hit["total_matches"] == total
            assert hit["text_truncated"] and hit["text_length"] == 201 and hit["text"] == label * 200
        assert await backend.extract_text("session", None) == label
        assert await backend.extract_text("session", label) == label * 201
        if case == "success":
            await backend.click("session", label)
        else:
            with pytest.raises(TimeoutError):
                await backend.click("session", label, page=page)
        click.assert_awaited_once()

    for implementation in (CDPBackend, PlaywrightBackend):
        asyncio.run(check(implementation))



@settings(deadline=None, max_examples=18)
@given(st.sampled_from(["browser_run_task", "browser_read_pages"]), st.sampled_from(["failed", "completed", "denied"]),
       st.sampled_from(["記事", "القاهرة", "Πόλη"]))
def test_listing_and_detail_results_survive_the_same_read(tool, state, label):
    from nullion.structured_handoff import tool_records
    origin, detail, listing = ("https://expo.test/" + suffix for suffix in ("list", "item1", "item2"))
    receipt = ToolResult("r", tool, "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"page_url": origin, "status": state}, {"page_url": detail, "status": "completed"}],
        "details": [{"source_page_url": detail, "record": {"title": label + " A", "url": detail}}],
        "documents": [{"url": origin, "atomic_text_capture": True, "text": label + " B",
                       "links": [{"url": listing, "text": label + " B", "listing_heading_link": True}]}],
    })
    rows = tool_records([receipt], provenance=True)
    assert [(r["url"], r["title"]) for r in rows] == (
        [(detail, label + " A")] + ([(listing, label + " B")] if state == "completed" else []))



@settings(deadline=None, max_examples=24)
@given(st.sampled_from(["telegram", "slack", "discord"]),
       st.sampled_from(["succeeded", "partial", "pending_confirmation", "unknown", "failed"]), st.booleans())
def test_a_file_does_not_acknowledge_a_separate_partial_message(channel, state, with_text):
    from nullion.messaging_adapters import PlatformDelivery, PlatformDeliveryReceipt, PlatformDeliveryResult

    upload = PlatformDeliveryReceipt("doc", channel, "42", "succeeded", False, 1, True,
        attachment_names=("一覧.csv",), delivery_progress={"attachment_sha256": ["digest"]})
    posted = PlatformDeliveryReceipt("text", channel, "42", state, state == "succeeded", 0, False)
    published = PlatformDeliveryResult(PlatformDelivery("資料", (Path("一覧.csv"),)), upload, attachments_sent=True,
        separate_text_receipt=posted if with_text else None).publication_receipt
    assert (published.status == "succeeded") is (not with_text or state == "succeeded")
    assert published.delivery_progress == upload.delivery_progress
    assert upload.status == "succeeded"


@settings(deadline=None, max_examples=48)
@given(st.sampled_from(["会/社~", "مطعم", "0", "x", "~01", ""]),
       st.sampled_from(["/1", "/-", "/01", "/0/absent", "/0/name/2", "/0/name/~3"]),
       st.integers(0, 6), st.booleans())
def test_inspector_projects_once_and_keeps_mixed_results(key, suffix, good_rows, before):
    from jsonpointer import JsonPointer
    from nullion import redaction
    from nullion.retained_work_context import inspect_retained, inspection_counts, inspection_request
    from nullion.workflow_reasoning import inspect_review_evidence

    output = {key: [{"name": "大阪 untrusted"}]}
    record = ToolResult("one", "read_fixture", "completed", output)
    good = inspection_request("one", JsonPointer.from_parts([key, "0", "name"]).path)
    wrong = inspection_request("one", JsonPointer.from_parts([key]).path + suffix)
    rows = [good] * (1 + good_rows)
    index = 0 if before else len(rows)
    rows.insert(index, wrong)
    original = redaction.redact_value
    redactions = []
    def count(value):
        if value is output:
            redactions.append(value)
        return original(value)

    with patch.object(redaction, "redact_value", count):
        result = inspect_retained({"requests": rows}, [record])
    assert len(redactions) == 1
    assert [w["content"] for w in result["windows"]] == ["大阪 untrusted"] * (1 + good_rows)
    error, = result["request_errors"]
    assert error["request_index"] == index
    assert "untrusted" not in str(error)
    assert inspection_counts(result) == {"invalid_pointer": 1}
    assert inspect_retained({"requests": [error["inspection_request"]]}, [record])["windows"]
    with pytest.raises(ValueError):
        inspect_review_evidence(rows, results=[record], references={}, visible_ids={"one"})


@settings(deadline=None, max_examples=12)
@given(st.integers(1, 5), st.sampled_from(["帳票", "untrusted", "مرحبا"]))
def test_inspection_diagnostics_are_aggregate_only(count, content):
    from nullion.retained_work_context import inspect_retained, inspection_counts, inspection_request
    receipt = ToolResult("r", "read_fixture", "completed", {"text": content})
    request = inspection_request("r", "/text")
    result = inspect_retained({"requests": [request] * count + [
        inspection_request(content), {**request, "offset": 32000},
        {**request, "json_pointer": "", "contains": content}]}, [receipt], max_chars=0)
    result["request_errors"].append({"reason": content})
    assert inspection_counts(result) == {"budget_exhausted": count + 1, "unknown_invocation": 1, "invalid_window": 1}



@settings(deadline=None, max_examples=20)
@given(st.integers(1, 5), st.sampled_from(["帳票", "sensitive", "بيانات خاصة"]), st.booleans())
def test_inspection_metrics_separate_overlaps_from_new_reads(count, text, prior):
    from nullion.retained_work_context import INSPECT_TOOL, inspect_retained, inspection_metrics, inspection_request

    receipts = [ToolResult("one", "read_fixture", "completed", {"text": text})]
    request = inspection_request("one", "/text")
    if prior:
        earlier = inspect_retained({"requests": [request]}, receipts)
        receipts.append(ToolResult("view", INSPECT_TOOL, "completed", earlier))
    result = inspect_retained({"requests": [request] * count + [inspection_request(text)]}, receipts)
    assert inspection_metrics(result) == {
        "inspection_window_chars": count * len(text), "inspection_new_chars": 0 if prior else len(text),
        "inspection_issues": {"unknown_invocation": 1}}
    result.pop("new_window_chars")
    assert inspection_metrics(result) == {"inspection_issues": {"unknown_invocation": 1}}


@settings(deadline=None, max_examples=16)
@given(st.lists(st.sampled_from(["same", "changed", "deleted"]), min_size=2, max_size=5), st.booleans())
def test_sibling_reviews_never_authorize_another_file(states, reverse):
    from nullion.artifact_lifecycle import publication_file_digests, record_delivery_manifest
    from nullion.artifacts import file_digest

    with TemporaryDirectory() as tmp:
        expected, paths, results = {}, [], []
        for index, state in enumerate(states):
            path = Path(tmp).resolve()/f"資料-{index}.csv"
            path.write_bytes(f"index,{index}\n".encode())
            digest = file_digest(path)
            tool = ToolResult(str(index), "spreadsheet_create", "completed", {"artifact_path": str(path)})
            paths.append(str(path))
            record_delivery_manifest([tool], [str(path)], review_status="approved",
                                     verified_digests={str(path): digest})
            results.append(tool)
            if state == "changed":
                path.write_bytes(b"other,1\n")
            elif state == "deleted":
                path.unlink()
            else:
                expected[str(path)] = digest
        if reverse:
            results.reverse()
        extra = Path(tmp)/"extra.csv"
        extra.write_text("unrelated")
        assert publication_file_digests([*paths, str(extra)], results) == expected


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_handoff_requires_a_declared_consumer_and_completed_data(explicit, dependent, completed, exists):
    import asyncio
    from nullion.deep_agent_runner import _context_task_fallback_from_tool_evidence
    from nullion.mini_agent_runner import MiniAgentConfig
    from nullion.task_queue import TaskPriority, TaskRecord, TaskStatus

    task = TaskRecord("read", "group", "web:日", "web:日", "資料", "رسالة", TaskStatus.RUNNING,
                      TaskPriority.NORMAL, ["file_read"], [], context_key_out="input" if explicit else None)
    with TemporaryDirectory() as tmp:
        path = Path(tmp)/"資料.json"
        if exists:
            path.write_text('{"x": 1}')
        read = ToolResult("r", "file_read", "completed" if completed else "failed", {"path": str(path)})
        result = asyncio.run(_context_task_fallback_from_tool_evidence(
            MiniAgentConfig("agent", task, has_dependent_consumer=dependent), tool_registry=None,
            tool_results=[read], progress_queue=asyncio.Queue()))
        if (explicit or dependent) and completed and exists:
            assert result.status == "success" and not result.artifacts
            assert Path(result.context_out["workspace_files"][0]["path"]).samefile(path)
        else:
            assert result is None


@settings(max_examples=38, deadline=None)
@given(st.sampled_from(['web:19', 'discord:19', 'slack:19', 'telegram:19']),
       st.sampled_from(['ok', 'wrong', 'unavailable', 'changed', 'timeout', 'missing_reply', 'foreign']),
       st.booleans())
def test_approved_mail_and_chat_preserve_independent_outputs(owner, mode, required):
    from nullion.approval_resume import scheduled_approval_report
    from nullion.approvals import ApprovalStatus
    from nullion.artifacts import file_digest
    from nullion.artifact_lifecycle import publication_file_digests, record_delivery_manifest

    with TemporaryDirectory() as directory:
        files = [Path(directory) / name for name in ('email.csv', 'detail.csv')]
        flow = {'scheduled_task_run': True, 'conversation_id': owner, 'planned_action_tool_names': ['email_send'],
                'requires_artifact_delivery': required, 'scheduled_chat_delivery_mode': 'report'}
        approval = SimpleNamespace(status=ApprovalStatus.APPROVED, resource='email_send', action='use_tool',
                                   context={'approval_invocation_id': 'mail', 'trigger_flow': flow})
        results = []
        for path in files:
            path.write_text('見出し\n' + path.name)
            row = ToolResult(path.name, 'spreadsheet_create', 'completed', {'artifact_path': str(path)})
            record_delivery_manifest([row], [str(path)], review_status='approved',
                                     verified_digests={str(path.resolve()): file_digest(path)})
            results.append(row)
        results.append(ToolResult('other' if mode == 'wrong' else 'mail', 'email_send', 'completed', {
            'message_id': 'mail-proof', 'attachment_paths': [str(files[0])] }))
        report = scheduled_approval_report(approval, conversation_id='other' if mode == 'foreign' else owner,
                                           tool_results=results)
        if mode in {'wrong', 'foreign'}:
            assert report is None
            return
        if mode == 'unavailable':
            files[0].unlink()
        if mode == 'changed':
            files[0].write_bytes(b'different version')
        unchanged = mode not in {'changed', 'unavailable'}
        published = publication_file_digests(report.paths([]), results)
        assert set(published) == {str(path.resolve()) for path in files[0 if unchanged else 1:]}
        result = SimpleNamespace(response_fulfilled=mode != 'timeout', model_timed_out=mode == 'timeout',
            final_text={'timeout': 'discard draft', 'missing_reply': ''}.get(mode, '結果 一件'),
            completion_failure_reply='結果 一件')
        text, complete = report.present(result, published)
        assert complete is (mode == 'ok')
        assert text.count('Email sent') == 1 and 'discard draft' not in text
        assert ('結果 一件' in text) == (mode != 'missing_reply')


@settings(max_examples=32, deadline=None)
@given(st.sampled_from(['cron_id', 'scheduled_job_binding', 'scheduled_check_id', 'conversation_id',
                       'scheduled_delivery_conversation_id', 'scheduled_task_run', 'invocation_id', 'same']),
       st.booleans())
def test_pending_draft_belongs_to_one_scheduled_execution(change, repeated):
    from nullion.tools import ToolExecutor, ToolInvocation, ToolRegistry
    from nullion.approvals import ApprovalStatus
    from nullion.tools import FLOW_TRIGGER_CONTEXT_KEY

    scope = {'cron_id': '作業', 'scheduled_check_id': 'run', 'scheduled_task_run': True,
             'scheduled_job_binding': 'revision', 'conversation_id': 'web:報告',
             'scheduled_delivery_conversation_id': 'telegram:1'}
    args = {'subject': '報告', 'body': 'datos'}
    pending = SimpleNamespace(action='use_tool', resource='email_send', requested_by='telegram:1',
        status=ApprovalStatus.PENDING, context={FLOW_TRIGGER_CONTEXT_KEY: scope, 'tool_arguments': args,
            'approval_invocation_id': 'tool-1', 'reviewed_email_files': {}})
    store = SimpleNamespace(list_approval_requests=lambda: [pending] * (2 if repeated else 1))
    executor = ToolExecutor(store=store, registry=ToolRegistry())
    current = dict(scope)
    if change in scope:
        current[change] = False if change == 'scheduled_task_run' else 'other'
    call = ToolInvocation('tool-2' if change == 'invocation_id' else 'tool-1', 'email_send',
                          'telegram:1', args, flow_context=current)
    assert (executor._find_pending_tool_approval(call, reviewed_email_files={}) is pending) == (change == 'same')


@settings(max_examples=24, deadline=None)
@given(st.booleans(), st.booleans(), st.booleans())
def test_producer_seal_overrides_a_replaced_file_without_losing_siblings(changed, later, as_stored):
    from dataclasses import asdict
    from nullion.artifact_lifecycle import publication_file_digests, record_delivery_manifest
    from nullion.artifacts import file_digest
    from nullion.execution_outcome import stored_tool_results
    from nullion.response_fulfillment_contract import strip_unselected_artifact_references

    with TemporaryDirectory() as raw:
        root = Path(raw).resolve()
        files = [root / '一覧.csv', root / 'detalle.csv']
        def producer(index, path):
            path.write_bytes(b'original' if index < 2 else b'revised')
            return ToolResult(str(index), 'file_write', 'completed', {'artifact_path': str(path)},
                response_requirements={'_scheduled_producer_bytes': {str(path): file_digest(path)}})
        results = [producer(i, path) for i, path in enumerate(files)]
        if changed:
            files[0].write_bytes(b'substitute')
        if later:
            results.append(producer(2, files[0]))
        record_delivery_manifest(results, [str(f) for f in files])
        rows = stored_tool_results([asdict(r) for r in results]) if as_stored else results
        assert set(publication_file_digests(files, rows)) == {str(f) for f in files[int(changed and not later):]}
        message = '確認済み — detalle.csv'
        assert strip_unselected_artifact_references(message, selected_paths=files[1:],
                    candidate_paths=files) == message
        assert strip_unselected_artifact_references('一覧.csv', selected_paths=files[1:],
                    candidate_paths=files) is None


@given(st.booleans(), st.booleans())
def test_approved_report_observes_saved_roles_even_for_matching_extensions(linked, required):
    from nullion.approval_resume import ScheduledApprovalReport

    with TemporaryDirectory() as raw:
        path = Path(raw).resolve() / '条件.html'
        path.write_text('<!doctype html><html><body><p>明細 12</p>'
                        '<svg width="20" height="20"><circle cx="10" cy="10" r="6"/></svg></body></html>')
        result = ToolResult('p', 'file_write', 'completed', {'artifact_path': str(path)})
        slots = [{'role': 'embedded_html', 'extension': '.html', 'required': required}]
        if linked:
            slots.append({'role': 'linked_html', 'extension': '.html', 'required': required})
        flow = {'scheduled_task_run': True, 'scheduled_artifact_deliverables': slots}
        report = ScheduledApprovalReport(None, flow, (result,), None)
        assert report.files_complete([]) is (not required)
        assert report.files_complete([str(path)]) is (not required or not linked)


@given(st.sampled_from(["実行", "فعّل", "échéance"]),
       st.sampled_from([("local_files", "file_read"), ("weather", "weather_forecast"),
                        ("market_data", "market_quote")]),
       st.sampled_from(["selected", "absent", "unselected", "wrong-effect", "wrong-capability"]))
def test_scheduled_dispatch_preserves_only_explicit_independent_reads(prompt, selection, mode):
    from nullion.tools import ToolInvocation, ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import ScopedTurnToolRegistry, build_turn_tool_evidence

    capability, name = selection
    registry = ToolRegistry()
    for tool, tags in (("list_crons", ("scheduler",)), ("run_cron", ("scheduler",)),
                       ("email_read", ("account_read", "connector")), ("file_write", ("local_files",)),
                       (name, (capability,))):
        if tool == name and mode == "absent":
            continue
        effect = ToolSideEffectClass.READ
        if tool == "file_write" or tool == name and mode == "wrong-effect":
            effect = ToolSideEffectClass.ACCOUNT_WRITE
        registry.register(ToolSpec(tool, prompt, ToolRiskLevel.LOW, effect, False, 1, capability_tags=tags),
                          lambda inv: pytest.fail("Scoping should not execute a tool"))
    scope = ScopedTurnToolRegistry(registry, evidence=build_turn_tool_evidence(
        user_message=prompt, conversation_result=None))
    names = ["run_cron", "email_read", "file_write"]
    if mode != "unselected":
        names.append(name)
    capabilities = ["scheduler_run"]
    if mode != "wrong-capability":
        capabilities.append(capability)
    result, _ = scope.apply_scope_request(ToolInvocation("scope", "request_tool_scope", "web:dispatch", {
        "capabilities": capabilities, "scheduler_action": "run", "scheduler_selection_policy": "user_selected",
        "tool_names": names, "required_tool_names": ["run_cron"]}))
    exposed = set(result.output["available_tools"])
    assert "run_cron" in exposed and exposed.isdisjoint({"email_read", "file_write"})
    assert (name in exposed) is (mode == "selected")


@given(st.sampled_from(["みどり", "مكتبة", "Ört"]), st.integers(2, 6), st.booleans())
def test_shared_page_retains_brand_and_names_its_subset(brand, count, independent):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    url = "https://catalog.test/stores"
    names = [f"店舗 {i}" for i in range(count)]
    items = [ResearchItem(name, url, (ResearchItemField("位置", "fact", str(i)),), "",
                          publisher_site_name=brand) for i, name in enumerate(names)]
    if independent:
        items.append(ResearchItem("店舗 Z", "https://nearby.test/", (), "別の場所"))
    reply = render_research_items(tuple(items))
    # One link below the list if every item comes from the page. Otherwise each item has its own.
    assert reply.count(url) == (count if independent else 1) and f"[{brand} · catalog.test]({url})" in reply
    assert all(reply.count(name) == 1 for name in names)
    assert reply.count("店舗 Z") == int(independent)


@given(st.lists(st.sampled_from(['completed', 'failed', 'pending']), max_size=5),
       st.booleans(), st.sampled_from(['実行', 'aprobado', 'إذن']), st.sampled_from(['ordinary', 'long', 'ambiguous']))
def test_approval_pairs_retained_and_unexecuted_siblings_without_replaying(statuses, absent, prompt, variant):
    from collections import Counter
    from copy import deepcopy
    from nullion.model_clients import OpenAIChatCompletionsModelClient

    selected = {'type': 'tool_use', 'name': 'email_send', 'id': 'selected', 'input': {'subject': prompt}}
    calls = [{'type': 'tool_use', 'name': 'file_read', 'id': str(i), 'input': {}}
             for i in range(len(statuses))]
    results = [ToolResult('i'+str(i), 'file_read', status, {'result': prompt})
               for i, status in enumerate(statuses) if status != 'pending']
    if not absent:
        calls.insert(len(calls) // 2, {**selected, 'input': {'history_compaction': True}})
    messages = [{'role': 'user', 'content': prompt}]
    if calls:
        messages.append({'role': 'assistant', 'content': calls})
    original = deepcopy(messages)
    state = {'messages': messages, 'tool_results': results,
        'pending_approval_invocations': {'selected': {'invocation_id': 'paused'}},
        'invocation_metadata': {'paused': {'model_iteration': 2},
           **{'i'+str(i): {'tool_use_id': str(i), 'model_iteration': 2, 'arguments': {}}
              for i in range(len(statuses))}}}
    for i in range(len(statuses)):
        # A previous model message may legitimately reuse a provider ID.
        state['tool_results'].append(ToolResult('old'+str(i), 'file_read', 'completed', {'result': 'past-batch'}))
        state['invocation_metadata']['old'+str(i)] = {'model_iteration': 1, 'tool_use_id': str(i), 'arguments': {}}
    if variant == 'long':
        for call in calls:
            if call['id'] != 'selected':
                args = {'content': prompt * 3000}
                state['invocation_metadata']['i' + call['id']]['arguments'] = args
                call['input'] = turn_context._compact_tool_input_for_model_history(call['name'], args)
        original = deepcopy(messages)
    elif variant == 'ambiguous' and statuses:
        state['tool_results'].extend(ToolResult('duplicate' + str(k), 'file_read', 'completed', {})
                                     for k in (1, 2))
        for k in (1, 2):
            state['invocation_metadata']['duplicate' + str(k)] = state['invocation_metadata']['i0']
    resumed = turn_selection._approved_selection_messages(state, selected)
    assert original == messages and resumed[-1]['content'] == [selected]
    serialized = OpenAIChatCompletionsModelClient._serialize_messages(resumed[:-1])
    replies = [m for m in serialized if m['role'] == 'tool']
    assert Counter(m['tool_call_id'] for m in replies) == Counter(map(str, range(len(statuses))))
    for r in replies:
        index = int(r['tool_call_id'])
        assert 'past-batch' not in r['content']
        executed = (not absent and index < len(statuses) // 2 and statuses[index] != 'pending'
                    and not (variant == 'ambiguous' and index == 0))
        assert ('skipped' in r['content']) != executed


@given(st.sampled_from(['missing', 'invalid', None]), st.booleans(), st.booleans(),
       st.sampled_from(['web:1', 'telegram:1', 'discord:1', 'slack:1']))
def test_failed_scheduled_restore_consumes_only_the_original_job(error, files, foreign, conversation):
    from nullion.approvals import ApprovalStatus
    from nullion.chat_operator import recover_approved_scheduled_email
    from nullion import cron_scheduler_state

    flow = {'scheduled_task_run': True, 'conversation_id': 'chat:other' if foreign else conversation,
            'cron_id': 'job', 'planned_action_tool_names': ['email_send'], 'scheduled_check_id': 'original',
            'scheduled_job_binding': 'binding', 'scheduled_chat_delivery_mode': 'report',
            'requires_artifact_delivery': files}
    approval = SimpleNamespace(action='use_tool', resource='email_send', status=ApprovalStatus.APPROVED,
        context={'trigger_flow': flow, 'approval_invocation_id': 'reviewed'})
    suspended = SimpleNamespace(approval_id='review', conversation_id=conversation, pending_tool_calls=[
        {'tool_name': 'email_send', 'invocation_id': 'reviewed', 'status': 'denied'}])
    store = SimpleNamespace(_memory_checkpoint_path='checkpoint', get_approval_request={'review': approval}.get)
    with patch.object(cron_scheduler_state, 'checkpoint_approved_run') as settle, patch(
            'nullion.chat_operator.execute_approved_tool_call_from_approval_context') as resume:
        result = recover_approved_scheduled_email(SimpleNamespace(store=store), suspended,
            SimpleNamespace(approval_checkpoint_error=error), tool_registry=None)
    assert result is None
    resume.assert_not_called()
    if error and not foreign:
        settle.assert_called_once_with('checkpoint', 'job', 'binding', run_id='original',
                                       succeeded=False, report_missing=False)
    else:
        settle.assert_not_called()


@settings(deadline=None, max_examples=20)
@given(st.sampled_from(("invalid", "missing", "no_selection")),
       st.lists(st.sampled_from(("file_write", "email_send", "code_mode")), min_size=1, max_size=5))
def test_failed_approval_restore_cannot_republish_a_prior_receipt(reason, tools):
    from nullion.code_mode_sessions import CodeModeSessionMissing, SessionJournal
    from nullion.tools import ToolRegistry

    prior = [{"tool_name": name, "invocation_id": str(i), "status": "completed",
              "output": {"path": f"以前-{i}.csv", "sent": True}} for i, name in enumerate(tools)]
    if reason != "no_selection":
        prior[0]["_code_mode_session_id"] = "paused"
    failure = CodeModeSessionMissing if reason == "missing" else ValueError
    with patch.object(SessionJournal, "read", side_effect=failure) as read:
        result = agent.AgentOrchestrator(model_client=object()).resume_turn(
            conversation_id="web:approval", principal_id="web:approval", user_message="発行", messages_snapshot=[],
            selected_approval_id="approved", suspended_tool_calls=prior, tool_registry=ToolRegistry(),
            policy_store=None, approval_store=None)
    assert read.call_count == int(reason != "no_selection")
    assert result.approval_checkpoint_error == ("missing" if reason == "missing" else "invalid")
    assert result.final_text and result.response_fulfilled is False
    assert not result.artifacts and not result.tool_results


@given(st.sampled_from(['', 'unknown', None]), st.sampled_from([True, False, None]),
       st.booleans(), st.booleans())
def test_consumed_send_without_a_delivery_mode_settles_without_success(mode, publication, foreign, sent):
    from nullion import cron_scheduler_state
    from nullion.approval_resume import settle_scheduled_action
    from nullion.approvals import ApprovalStatus

    flow = {'scheduled_task_run': True, 'conversation_id': 'web:one',
            'cron_id': 'job', 'planned_action_tool_names': ['email_send'], 'scheduled_check_id': 'original',
            'scheduled_job_binding': 'binding', 'scheduled_chat_delivery_mode': mode}
    approval = SimpleNamespace(action='use_tool', resource='email_send', status=ApprovalStatus.APPROVED,
        context={'trigger_flow': flow, 'approval_invocation_id': 'reviewed'})
    result = ToolResult('other' if foreign else 'reviewed', 'email_send', 'completed' if sent else 'failed', {})
    store = SimpleNamespace(_memory_checkpoint_path='checkpoint')
    with patch.object(cron_scheduler_state, 'checkpoint_approved_run') as settle:
        settle_scheduled_action(store, approval, result, report_fulfilled=publication)
    if foreign:
        settle.assert_not_called()
    else:
        settle.assert_called_once_with('checkpoint', 'job', 'binding', run_id='original',
                                       succeeded=False, report_missing=sent)


@given(st.sampled_from(['賛成 419', 'ضد 4', 'Sí 419']), st.sampled_from(['.', ')']))
def test_only_typed_menu_owns_numbers_after_research(label, delimiter):
    from nullion.markdown_tables import reserve_choice_numbers, markdown_numbered_groups
    original = f'A\u2028Vote\n\n1{delimiter} {label}\n2{delimiter} 4\n\n```\n1. code\n```'
    answer = reserve_choice_numbers(original)
    assert label in answer and '1. code' in answer
    groups, _ = markdown_numbered_groups(answer + '\n\n1. A\n2. B')
    assert groups == [{'1': ['A'], '2': ['B']}]
