"""The first model call may declare work, but has no fresh evidence to update."""
from tests.research_review_fixtures import prior_review
from copy import deepcopy

from hypothesis import example, given, settings, strategies as st
from jsonschema import Draft202012Validator

from nullion.agent_turn.prepare import _foreground_scope_definition
from nullion.request_outcomes import _review_retained_items
from nullion.request_outcomes import register_field_reference, register_excerpt_reference
from nullion.research_presentation import render_research_items
from nullion.tools import ToolResult
from nullion.turn_context_policy import _SCOPE_REQUEST_TOOL_SPEC


@given(st.booleans(), st.text(min_size=1, max_size=30), st.booleans())
def test_scope_projection_keeps_registered_permissions_and_plan(initial, name, custom):
    schema = deepcopy(_SCOPE_REQUEST_TOOL_SPEC.input_schema)
    props = schema["properties"]
    props["tool_names"]["items"]["enum"] = [name]
    if custom:
        props.pop("required_outcomes")
    original = deepcopy(schema)
    tool = {"name": "request_tool_scope", "input_schema": schema}
    projected = _foreground_scope_definition(tool, initial=initial)["input_schema"]
    visible = projected["properties"]
    assert schema == original
    if custom:
        assert projected == original
        return
    assert set(props) - set(visible) == ({"outcome_updates", "reason", "research_questions"} if initial else set())
    for key in visible.keys() - {"required_outcomes"}:
        assert visible[key] == props[key]
    kinds = visible["required_outcomes"]["items"]["properties"]["kind"]["enum"]
    assert "source_checks" not in kinds and "action" in kinds
    assert _foreground_scope_definition(tool, initial=False)["input_schema"]["properties"]["outcome_updates"] == props["outcome_updates"]


@given(st.sampled_from([0, 1, 499, 500, 501]), st.integers(0, 13),
       st.sampled_from(["valid", "duplicate", "missing", "extra"]))
def test_search_plan_handles_boundaries_and_incomplete_queries(size, count, shape):
    schema = _SCOPE_REQUEST_TOOL_SPEC.input_schema["properties"]["initial_public_search"]
    validator = Draft202012Validator(schema)
    query = "調" * size
    assert validator.is_valid([query]) == (0 < size <= 500)
    plan = {"query": query, "outcome": "حدائق", "fields": [str(i) for i in range(count)]}
    if shape == "duplicate":
        plan["fields"] = ["場所", "場所"]
    elif shape == "missing":
        del plan["outcome"]
    elif shape == "extra":
        plan["extra"] = True
    assert validator.is_valid([plan]) == (shape == "valid" and 0 < size <= 500 and count <= 12)


@given(st.sampled_from(['newest_first', 'earliest_first', '不明', None]),
       st.sampled_from([None, 'schedule', 'opening_hours', 'overlap']), st.booleans(),
       st.sampled_from(['١٢', '明日', 'demain']),
       st.sampled_from([None, 'requested_fact', 'optional_if_available', 'required_for_inclusion']))
@settings(deadline=None)
def test_timing_is_compiled_once_and_replayed_without_changing_eligibility(order, match, initial, phrase, role):
    import json
    from nullion.request_outcomes import _PlannerPlan, apply_scope
    from langchain_core.utils.function_calling import convert_to_openai_function
    from pydantic import RootModel

    schema = _foreground_scope_definition({'input_schema': _SCOPE_REQUEST_TOOL_SPEC.input_schema},
                                          initial=initial)['input_schema']
    original = convert_to_openai_function(RootModel[_PlannerPlan])['parameters']
    plan = schema['properties']['required_outcomes']['items']['properties']['itemized']
    assert len(json.dumps(plan)) < len(json.dumps(original))
    slot = {'id': 'day', 'label': '公開', 'request_excerpt': phrase,
            'mode': 'window' if match else 'rank', 'event': 'schedule' if match else 'catalog_addition'}
    if order is not None:
        slot['order_by_date'] = order
    if role and not match:
        slot.update(role=role)
    if match:
        slot.update(role='required_for_inclusion', precision='day')
        slot['date_window'] = {'start': '2026-12-15', 'end': '2026-12-15', 'match': match}
    itemized = {'answer': {'id': 'fit', 'label': '内容', 'presentation': 'synthesis'},
                'allow_alternative_items': True, 'timing': [slot], 'fields': [
                    {'id': 'url', 'label': '動画', 'kind': 'source_link', 'role': 'optional_if_available'}]}
    valid = order != '不明' and bool(order or match)
    assert Draft202012Validator(original).is_valid(itemized) == valid
    args = {'capabilities': ['web'], 'required_outcomes': [
        {'id': 'choices', 'description': '作品', 'required': True, 'kind': 'fact', 'itemized': itemized}]}
    # The planner also says for every period whether it is a holiday.
    asked = deepcopy(args)
    if match:
        asked['required_outcomes'][0]['itemized']['timing'][0]['date_window']['special_day'] = None
        assert not Draft202012Validator(schema).is_valid(args)
    assert Draft202012Validator(schema).is_valid(asked) == valid
    if valid:
        untagged = deepcopy(asked)
        untagged['required_outcomes'][0]['itemized']['fields'][0]['timing_ref'] = 'day'
        assert not Draft202012Validator(schema).is_valid(untagged)
    if not valid:
        import pytest
        with pytest.raises(ValueError):
            apply_scope({}, args, [], user_message=phrase)
        return
    snapshot = deepcopy(args)
    result = apply_scope({}, args, [], user_message=phrase)
    assert args == snapshot
    assert apply_scope({}, asked, [], user_message=phrase) == result
    if match:
        # Only the hours of a place depend on a holiday.
        asked['required_outcomes'][0]['itemized']['timing'][0]['date_window']['special_day'] = '元日'
        _, named, _ = apply_scope({}, asked, [], user_message=phrase)['choices']['itemized']['fields']
        assert named['date_window'].get('special_day') == ('元日' if match == 'opening_hours' else None)
    saved = result['choices']['itemized']
    assert 'timing' not in saved
    fit, day, link = saved['fields']
    assert fit['presentation'] == 'synthesis' and not link['required']
    assert day['event'] == slot['event'] and 'mode' not in day
    assert day['required'] == (bool(match) or role in ('requested_fact', 'required_for_inclusion'))
    assert bool(day.get('qualifies_item')) == (bool(match) or role == 'required_for_inclusion')
    assert day.get('order_by_date') == order and day.get('date_window') == slot.get('date_window')
    for retry in (args, {'required_outcomes': [{**args['required_outcomes'][0], 'itemized': saved}]}):
        assert apply_scope(result, retry, [], user_message=phrase)['choices']['itemized'] == saved


@given(st.sampled_from(['夜の音楽', '連続上映', 'תצוגה']), st.booleans())
def test_citations_stay_inline_for_same_titles_on_different_calendars(name, repeated):
    from nullion.research_presentation import ResearchItem, ResearchItemField
    rows = tuple(ResearchItem(f'{i+1}. {name}' if i in (0, 2) and repeated else f'{name} {i}',
        f'https://example.test/{i // 2}', (ResearchItemField('開演', 'fact', f'2026-11-{10+i}'),),
        '', listed_url=f'https://tickets.test/{i}', source_is_supporting=True) for i in range(4))
    rendered = render_research_items(rows)
    for index in (0, 2):
        assert rendered.count(rows[index].source_url) == 2


@given(st.integers(1, 32), st.sampled_from(['quoted', 'misquoted', 'absent', 'supplied']), st.booleans())
def test_structured_count_stays_with_its_request(n, mode, first):
    from nullion.request_outcomes import apply_scope
    from collections import Counter

    plan = {'answer': {'id': 'name', 'label': '名前', 'kind': 'fact'},
            'allow_alternative_items': True, 'timing': [], 'fields': []}
    request = f'選択肢を {n} 件'
    if mode == 'supplied':
        request = '見出し https://doc.test/1 https://doc.test/2 https://doc.test/1'
        plan['one_item_per_explicit_url'] = True
        plan['requested_count'] = {'count': n, 'quote': str(n)}
        if first:
            plan['item_sources'] = [dict(title='別名', urls=['https://doc.test/1'])]
    elif mode != 'absent':
        plan['requested_count'] = {'count': n, 'quote': str(n if mode == 'quoted' else n + 1)}
    args = {'capabilities': ['web'], 'required_outcomes': [
        {'id': 'cards', 'description': '提案', 'required': True, 'kind': 'fact', 'itemized': plan}]}
    schema = _foreground_scope_definition({'input_schema': _SCOPE_REQUEST_TOOL_SPEC.input_schema},
                                          initial=first)['input_schema']
    Draft202012Validator(schema).validate(args)
    counts = Counter()
    got = apply_scope({}, args, [], user_message=request, field_decisions=counts)['cards']['itemized']
    assert got['minimum'] == (2 if mode == 'supplied' else 3 if mode == 'absent' else n)
    assert 'requested_count' not in got and 'minimum_request_excerpt' not in got
    if mode != 'supplied':
        assert counts[{'absent': 'count_default', 'misquoted': 'count_mismatch', 'quoted': 'count_quoted'}[mode]] == 1


@settings(deadline=None)
@example(2, False, False, False)
@given(st.integers(2, 6), st.booleans(), st.booleans(), st.booleans())
def test_shared_descriptions_require_the_same_receipt_and_all_items(count, mixed, partial, different_urls):
    from nullion.research_presentation import ResearchItem, ResearchItemField

    statement = '出典の一覧に掲載されています。'
    rows = []
    for i in range(count):
        url = f'https://example.test/{i if different_urls else 0}'
        title = f'室内楽 {i}'
        rows.append(ResearchItem(title, url, (
            ResearchItemField('公演名', 'fact', title, source_url=url),
            ResearchItemField('掲載', 'fact', '記録', source_url=url, statement=statement,
                              statement_ref=f'E{i if mixed else 0}'),
            ResearchItemField('会場', 'fact', f'大ホール {i}')), '',
            unconfirmed_eligibility=('時刻',) if partial and i == 0 else ()))
    text = render_research_items(tuple(rows))
    # Said once only when it holds for every item in the same way.
    assert text.count(statement) == (count if mixed or partial else 1)
    assert all(text.count(f'**{row.title}**') == 1 and f'大ホール {i}' in text for i, row in enumerate(rows))


@given(st.integers(0, 4), st.sampled_from(['none', 'table', 'section', 'discovery']),
       st.booleans(), st.booleans(), st.sampled_from(['per_page', 'identity', 'search', 'detail', 'mixed', 'empty']))
def test_writer_handoff_preserves_single_page_tables_and_keeps_discovery_open(
        pages, records, supplied, continuing, request):
    from nullion.agent_turn.discovery import _item_details_ready

    projection = {'projected_document_count': pages, 'projected_table_records': records == 'table',
                  'projected_section_records': int(records == 'section'),
                  'projected_discovery_links': int(records == 'discovery')}
    title = {'fields': [{'id': '概要', 'presentation': 'item_identity'}]}
    detail = {'fields': [{'id': '営業時間', 'kind': 'fact'}]}
    plans = {'identity': [title], 'per_page': [dict(detail, one_item_per_explicit_url=True)],
             'search': [dict(title, allow_alternative_items=True)], 'mixed': [title, detail],
             'detail': [detail], 'empty': [{}]}[request]
    ready = _item_details_ready(projection, plans, requested_pages_read=supplied, continuing=continuing)
    if request == 'per_page' and not supplied and not continuing:
        assert not ready
    elif continuing or records in {'table', 'section'} or pages > 1:
        assert ready
    elif supplied and pages and request in {'per_page', 'identity'}:
        assert ready
    else:
        assert not ready


@given(st.booleans(), st.sampled_from(['page', 'other', 'origin', 'default']),
       st.booleans(), st.sampled_from(['甲', '巴塞罗那', 'Πόλη']))
def test_discovery_link_is_not_presented_as_a_second_items_source(opened, origin, listing, title):
    from nullion.research_presentation import ResearchItem, ResearchItemField

    first, second = 'https://venue.test/1', 'https://venue.test/2'
    support = 'https://calendar.test/list'
    fact_source = {'page': second, 'origin': first, 'other': support, 'default': None}[origin]
    facts = (ResearchItemField('会場', 'fact', '公園', source_url=fact_source),
             ResearchItemField('詳細', 'source_link', second if opened else None, link_authority='item_page',
                               source_url=second if opened else None))
    rows = (ResearchItem('第一', first, (), ''), ResearchItem(title, first, facts, '週末' if listing else '',
            listed_url=second, source_is_supporting=True))
    text = render_research_items(rows)
    assert first in text and second in text and title in text and '公園' in text
    if origin == 'other':
        assert support in text
    if opened and not listing and origin in {'page', 'other'}:
        assert first not in text.split(f'**{title}**', 1)[1]
    else:
        assert rows[1].cite_origin


@given(st.sets(st.integers(1, 5), min_size=1), st.sets(st.integers(1, 5)),
       st.sampled_from(['確認', 'Comparar', 'أظهر النتائج']), st.booleans())
def test_a_supplied_page_is_ready_only_after_its_target_is_read(requested, observed, text, redirect):
    from nullion.agent_turn.destinations import _bounded_inspection_targets_read
    from nullion.agent_turn.discovery import _item_details_ready

    def url(index):
        return f'https://example.test/{index}'

    prompt = ' '.join([text, *map(url, requested)])
    pages = [{'requested_url': url(i), 'page_url': url(i + 20 if redirect else i),
              'read_kind': 'text', 'status': 'completed'} for i in observed]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': pages})
    ready = _bounded_inspection_targets_read(prompt, [read], allow_multiple=True)
    for record in ('projected_section_records', 'projected_table_records', 'projected_native_item_records', None):
        projection = {'projected_document_count': len(observed)}
        if record:
            projection[record] = int(bool(observed))
        assert _item_details_ready(projection, [{'one_item_per_explicit_url': True}],
                                   requested_pages_read=ready, continuing=False,
                                   listing_available=bool(observed) and record == 'projected_native_item_records'
                                   ) == (requested <= observed)


@given(st.sampled_from(["newest_first", "earliest_first"]), st.sampled_from(["上映日", "Fecha", "موعد"]))
def test_planner_sorts_with_uncertain_dates_without_turning_order_into_a_filter(order, label):
    from nullion.request_outcomes import apply_scope

    plan = {"answer": {"id": "fit", "label": "内容"}, "fields": [
        {"id": "day", "label": label, "role": "optional_if_available", "order_by_date": order}], "allow_alternative_items": True}
    args = {"capabilities": ["web"], "required_outcomes": [
        {"id": "cards", "description": "提案", "kind": "fact", "itemized": plan}]}
    saved = apply_scope({}, args, [], user_message="作品を紹介")["cards"]["itemized"]
    field = next(row for row in saved["fields"] if row["id"] == "day")
    assert field["order_by_date"] == order and not field["required"]
    assert not field.get("qualifies_item")


@given(st.sampled_from(["fresh", "mixed", "retained"]), st.sampled_from(["web", "email"]),
       st.booleans(), st.booleans())
def test_publication_policy_never_crosses_private_or_action_boundaries(policy, capability, needs_action, blocked):
    from nullion.agent_turn.destinations import _public_research_scope

    scope = {"evidence_policy": policy, "capabilities": [capability], "source_selection_required": blocked}
    outcomes = {"suggestions": {"required": True, "kind": "fact", "itemized": {"minimum": 4}}}
    if needs_action:
        outcomes["change"] = {"required": True, "kind": "action"}
    assert bool(_public_research_scope(scope, outcomes)) == (
        capability == "web" and not needs_action and not blocked)


@given(st.sampled_from(["", "action", "media", "file", "private", "mixed", "write"]),
       st.sampled_from(["記事名", "Titre", "عنوان"]))
def test_supplied_page_reader_preserves_actions_and_media(needs, label):
    from types import SimpleNamespace
    from nullion.turn_context_policy import _batch_item_read

    existing = SimpleNamespace(evidence_policy="fresh", required_tool_names=(),
                               required_embedded_media_extensions=(), requested_artifact_extensions=())
    fields = [{"kind": "fact", "presentation": "item_identity", "label": label},
              {"kind": "source_link", "link_authority": "item_page"}]
    args = {"capabilities": ["web"] if needs != "private" else ["web", "email"],
            "evidence_policy": "mixed" if needs == "mixed" else "fresh",
            "required_outcomes": [{"kind": "fact", "itemized": {"fields": fields}}]}
    tools = {"browser_navigate", "browser_assert_page_state"}
    if needs == "action":
        args["required_outcomes"].append({"kind": "action"})
    if needs == "media":
        args["browser_capture_request_evidence"] = {"screenshot": True}
    if needs == "file":
        args["artifact_extensions"] = [".pdf"]
    if needs == "write":
        tools.add("browser_click")
    for discovery in (set(), {"web_search"}, {"browser_discover_urls", "web_search"}):
        mixed = {**args, "required_outcomes": [*args["required_outcomes"], {"description": label, "kind": "fact"}]}
        assert not _batch_item_read(mixed, existing, {"browser_read_pages", "browser_extract_text"})
        assert _batch_item_read(args, existing, tools | discovery) == (not needs)
        existing.required_tool_names = tuple(discovery)
        assert _batch_item_read(args, existing, tools) == (not needs)
        existing.required_tool_names = ("browser_click",)
        assert not _batch_item_read(args, existing, tools | discovery)
        existing.required_tool_names = ()


@given(st.sampled_from(['earliest_first', 'newest_first']), st.booleans(),
       st.sampled_from(['今週', 'esta semana', 'هذا الأسبوع']))
def test_flexible_order_does_not_override_an_explicit_window(order, bounded, condition):
    from nullion.request_outcomes import apply_scope

    window = {'start': '2026-12-15', 'end': '2026-12-18', 'match': 'schedule'}
    plan = {'allow_alternative_items': True, 'answer': {'id': 'why', 'label': '特徴'},
            'fields': [{'id': 'day', 'label': '開催日', 'role': 'required_for_inclusion' if bounded else 'optional_if_available',
                        'order_by_date': order, 'request_excerpt': condition,
                        **({'date_window': window} if bounded else {})}]}
    compiled = apply_scope({}, {'required_outcomes': [{'id': 'art', 'description': '個展', 'itemized': plan}]}, [],
                           user_message=f"展示 {condition}")['art']['itemized']
    field = next(row for row in compiled['fields'] if row['id'] == 'day')
    assert field['order_by_date'] == order
    assert bool(field.get('qualifies_item')) == bounded
    assert field.get('date_window') == (window if bounded else None)


@given(st.sampled_from(['listed_items', 'supplied_only']), st.sampled_from([True, False, None]),
       st.sampled_from(['目次', 'Índice', 'دليل']))
def test_single_listing_does_not_become_the_requested_item(scope, flag, title):
    from nullion.request_outcomes import apply_scope
    from nullion.agent_turn.discovery import _item_details_ready

    plan = {'answer': {'id': 'name', 'label': title, 'presentation': 'item_identity'},
            'fields': [{'id': 'page', 'label': 'URL', 'kind': 'source_link', 'link_authority': 'item_page'}]}
    if flag is not None:
        plan['one_item_per_explicit_url'] = flag
    compiled = apply_scope({}, {'public_source_scope': scope, 'required_outcomes': [
        {'id': 'work', 'description': title, 'itemized': plan}]}, [],
        user_message=f"{title} https://example.com/works")['work']['itemized']
    inferred = flag is True
    assert bool(compiled.get('one_item_per_explicit_url')) == inferred
    assert _item_details_ready({'projected_document_count': 1}, [compiled], requested_pages_read=True,
                               continuing=False) == inferred


@given(st.sampled_from(['Video', '紹介', 'مقطع']), st.booleans(), st.booleans(),
       st.sampled_from(['literal', 'reworded', 'unrelated']))
def test_optional_publisher_links_respect_assigned_subject(label, shown, in_memory, mode):
    from types import SimpleNamespace as Object
    from nullion.agent_turn.discovery import (_itemized_preference_node, _ItemizedPublicationDecision)
    from nullion.tools import ToolSideEffectClass

    def spec(name):
        return Object(name=name, side_effect_class=ToolSideEffectClass.READ, requires_approval=False,
                      independent_batch=('queries', 'independent_queries') if name == 'web_search'
                      else ('pages', 'independent_pages'),
                      input_schema={'properties': {'queries': {'maxItems': 3}}})
    registry = Object(get_spec=spec, list_tool_definitions=lambda: [
        {'name': 'web_search'}, {'name': 'browser_read_pages'}])
    budget = Object(second_round_step=0, required_sources=set(), attempted_sources=set(), native_calls=0, source_reservation=lambda name: (), limits=lambda: {'native_calls': 18})
    field = {'id': 'media', 'label': label, 'kind': 'source_link', 'link_authority': 'publisher',
             'required': False, 'lookup_request_excerpt': label if mode == 'literal' else f'{label} ⌁',
             'applies_to': ['甲']}
    from nullion.request_outcomes import apply_scope
    source = '遠方' if mode == 'unrelated' else label.upper()
    plan = {'answer': {'id': 'subject', 'label': '選択'}, 'fields': [
        {**{k: v for k, v in field.items() if k not in ('lookup_request_excerpt', 'required', 'applies_to')},
         'role': 'optional_if_available', 'request_excerpt': field['lookup_request_excerpt']}]}
    normalized = apply_scope({}, {'required_outcomes': [
        {'id': 'results', 'description': '選択', 'itemized': plan}]}, [],
        user_message='選択' if in_memory else source, preference_sources=(source,) if in_memory else ())
    field = {**normalized['results']['itemized']['fields'][-1], 'applies_to': ['甲']}
    outcomes = {'results': {'required': True, 'status': 'verified', 'itemized': {'fields': [field]}}}
    from nullion.research_item_review import _VerifiedResearchItem, _FieldReview
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from datetime import date as calendar_date

    def records(spec, plan):
        plan['fields'].append({'id': 'detail', 'label': '説明', 'kind': 'fact', 'required': True})
        rows = []
        for name in ['乙', '甲']:
            present = name == '甲' and shown
            url = 'https://example.com'
            fields = (ResearchItemField(spec['label'], spec['kind'], url + '/1' if present else None,
                      source_day=calendar_date(2026, 11, 30) if present and spec['kind'] == 'fact' else None),
                      ResearchItemField('説明', 'fact', name))
            review = _FieldReview.assess(plan, fields, name)
            rows.append(_VerifiedResearchItem(ResearchItem(name, url, fields, ''), 'results', {}, review,
                                              ('results', url, ()), requested_subject=name))
        return rows

    items = records(field, outcomes['results']['itemized'])
    decision = _ItemizedPublicationDecision((), (), True, False, True, {})
    state = {'selected': None, 'continuation': Object(has_iteration=True, lookup_route='search',
        turn={}, ranking_reviews=(), links_looked_up=()),
        'publication': decision, 'verified_items': items, 'outcomes': outcomes, 'registry': registry,
        'budget': budget, 'results': [], 'scope': {'selected_tool_names': ['web_search', 'browser_read_pages']},
        'search_options': {'request': '' if in_memory else source}}
    date = {'id': 'day', 'kind': 'fact', 'label': '公開日', 'required': False, 'order_by_date': 'newest_first'}
    date_outcomes = {'results': {'required': True, 'status': 'verified',
        'itemized': {'fields': [date], 'allow_alternative_items': True}}}
    dated_items = records(date, date_outcomes['results']['itemized'])
    from nullion.research_item_review import ranking_coverage
    date_context = Object(has_iteration=True, turn={}, links_looked_up=(), ranking_reviews=tuple(ranking_coverage(dated_items, date_outcomes)))
    dated = dict(state, outcomes=date_outcomes, verified_items=dated_items, continuation=date_context)
    listing = ToolResult('list', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [{'url': 'https://example.com', 'text': '乙 甲', 'links': [
            {'text': f'{name} {end}'.strip(), 'url': f'https://example.com/{name}{end}'} for end in ('+', '') for name in '乙甲']}],
        'pages': [{'page_url': 'https://example.com', 'requested_url': 'https://example.com', 'status': 'completed'}]})
    dated.update(results=[listing], unopened_links={f'https://example.com/{name}{end}' for name in '乙甲' for end in ('+', '')})
    for route in ('browser', 'search'):
        date_context.lookup_route = route
        if route == 'browser':
            # Without a page of its own to open, a known item starts no second round.
            assert not _itemized_preference_node(dict(dated, unopened_links=set()))
        chosen = _itemized_preference_node(dated)
        if chosen and route == 'browser':
            # The link that is exactly the item's name comes before one that adds to it.
            assert not chosen.get('replan')
            assert [page['url'] for page in chosen['selected'][0]['input']['pages']] == [
                'https://example.com/' + gap['subject'] for gap in chosen['publication'].gaps]
        assert bool(chosen) is not shown
        if chosen:
            # One batch reads every undated item's page. A search looks for one.
            assert len(chosen['publication'].gaps) == (2 if route == 'browser' else 1)
            assert all(gap['kind'] == 'fact' and gap['field'] == 'day' for gap in chosen['publication'].gaps)
            assert not _itemized_preference_node(dict(dated, preferred_attempted=True))
    date_outcomes['results']['status'] = 'pending'
    date_context.ranking_reviews = ()
    assert not _itemized_preference_node(dated)
    step = _itemized_preference_node(state)
    plan = step.get("selected")
    if shown or mode == 'unrelated' or (not in_memory and mode == 'reworded'):
        assert plan is None
    else:
        assert list(plan[1].values()) == [items[1].search_gap_id('media')]
        assert step['publication'].gaps == step['dispatched']
        # A link has no page to choose: the writer saw every captured link already.
        state['continuation'].lookup_route = 'browser'
        assert not _itemized_preference_node({**state, 'results': [listing], 'unopened_links': {'https://example.com/甲'}})


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_link_instructions_only_follow_pending_required_fields(required, link, pending, outer):
    from nullion.agent_turn.prepare import _pending_source_links

    field = {"kind": "source_link" if link else "fact", "required": required}
    outcome = {"required": outer, "kind": "fact", "status": "pending" if pending else "verified",
               "itemized": {"fields": [field]}}
    assert _pending_source_links({"候補": outcome}) == (outer and link and required and pending)
    assert _pending_source_links({"題": {**outcome, "kind": "source_link"}}) == (outer and pending)


@settings(deadline=None)
@given(st.sampled_from(["failed", "completed"]), st.booleans(), st.sampled_from(["書店", "نادي", "Sábado"]))
def test_public_writer_and_browser_share_current_permitted_destinations(status, reverse, title):
    from types import SimpleNamespace
    from nullion.agent_turn.destinations import _public_destination_candidates, _unattempted_public_listing_links
    from nullion.tools import ToolResult

    checked = "https://shop.test/detail"
    next_page = "https://museum.test/list"
    rows = [{"url": url, "title": title} for url in (checked, next_page, "http://127.0.0.1/private")]
    search = ToolResult("search", "web_search", "completed",
                        {"result_kind": "public_search_results", "results": rows[::-1] if reverse else rows})
    read = ToolResult("read", "browser_read_pages", status,
                      {"result_kind": "browser_page_collection", "pages": [{"url": checked, "status": status}]})
    results = [search, read]
    metadata = {"read": {"arguments": {"pages": [{"url": checked, "read_kind": "text"}]}}}
    links = _unattempted_public_listing_links(results, metadata)
    source = SimpleNamespace(unopened_links=links, listing_candidates=[], ledger={"candidates": [*rows, {"url": "https://old.test/x"}]})
    assert _public_destination_candidates(results, source) == {next_page: title}


@given(st.sampled_from(["展覧会", "معارض", "Δοκιμή"]), st.booleans(), st.booleans())
def test_followup_search_grant_is_consumed_once(query, approved_only, missing):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _research_transition
    from nullion.tools import ToolSideEffectClass

    spec = SimpleNamespace(side_effect_class=ToolSideEffectClass.READ, requires_approval=approved_only)
    scope = ToolResult("s", "request_tool_scope", "completed", {
        "capabilities": ["web"], "selected_tool_names": ["web_search"],
        "initial_public_search": [] if missing else [query],
    })
    previous = ToolResult("p", "request_tool_scope", "completed", {})
    state = {"retained_public_scope_repair": "requested", "tool_results": [previous, scope],
             "tool_registry": SimpleNamespace(get_spec=lambda name: spec)}
    update = _research_transition(state, None, [scope])
    assert state["retained_public_scope_repair"] == "requested"
    assert update["retained_public_scope_repair"] == "attempted"
    assert [step["input"] for step in update.get("pending_tool_batch", [])] == (
        [] if approved_only or missing else [{"query": query}])
    assert "pending_tool_batch" not in _research_transition({**state, **update}, None, [scope])


@settings(deadline=None)
@given(st.sampled_from(['上映時刻', 'Fecha', 'موعد']), st.booleans(), st.booleans())
def test_nested_schedule_uses_the_same_scope_and_preserves_all_constraints(label, sibling, malformed):
    from copy import deepcopy
    import pytest
    from nullion.request_outcomes import apply_scope

    date = {'id': 'day', 'label': label, 'role': 'required_for_inclusion',
            'date_window': {'start': '2026-12-16', 'end': '2026-12-16', 'match': 'schedule'}}
    if malformed:
        date['date_window']['match'] = 'invalid'
    detail = {'id': 'place', 'label': '場所', 'role': 'optional_if_available'}
    answer = {'id': 'fit', 'label': '内容', 'presentation': 'synthesis'}
    fields = [detail] if sibling else []

    def apply(plan):
        original = deepcopy(plan)
        result = apply_scope({}, {'capabilities': ['web'], 'required_outcomes': [
            {'id': 'cards', 'description': '一覧', 'kind': 'fact',
             'itemized': {'allow_alternative_items': True, **plan}}]}, [], user_message=label)
        assert plan == original
        return result['cards']['itemized']

    nested = {'answer': {**answer, 'fields': [date]}, **({'fields': fields} if sibling else {})}
    flat = {'answer': answer, 'fields': [*fields, date]}
    if malformed:
        for shape in (nested, flat):
            with pytest.raises(ValueError):
                apply(shape)
    else:
        saved = apply(nested)
        assert saved == apply(flat)
        assert saved['fields'][-1]['date_window']['match'] == 'schedule'


@given(st.booleans(), st.booleans(), st.permutations([0, 1, 2, 3]))
def test_date_precedence_survives_two_orderings(primary, secondary, permutation):
    from types import SimpleNamespace
    from nullion.request_outcomes import _chronological_items, apply_scope
    from nullion.research_presentation import ResearchItem, ResearchItemField

    dates = [(2024, 2022), (2024, 2021), (2023, 2020), (None, 2025)]
    rows = [SimpleNamespace(presentation=ResearchItem(str(i), 'https://a.test', tuple(
        ResearchItemField('時', 'fact', None, ordering_year=y) for y in dates[i]), '')) for i in permutation]
    plan = {'allow_alternative_items': True, 'fields': [], 'timing': [
        {'id': str(i), 'mode': 'rank', 'event': 'other', 'label': '時', 'order_by_date': 'newest_first' if direction else 'earliest_first'}
        for i, direction in enumerate((primary, secondary))]}
    result = apply_scope({}, {'required_outcomes': [{'id': 'a', 'description': '光', 'itemized': plan}]}, [])
    ordered = _chronological_items(rows, result)
    pair = ['0', '1'] if secondary else ['1', '0']
    assert [row.presentation.title for row in ordered] == (pair + ['2'] if primary else ['2'] + pair) + ['3']


@given(st.integers(1, 11))
def test_mixed_checkpoint_cannot_outgrow_writer(extra):
    import pytest
    from nullion.request_outcomes import apply_scope
    from nullion.research_item_review import MAX_RESEARCH_FIELDS
    fields = [{'id': str(i), 'label': str(i)} for i in range(MAX_RESEARCH_FIELDS)]
    plan = {'fields': fields, 'timing': [{'id': f't{i}', 'mode': 'rank', 'event': 'other', 'label': '時', 'order_by_date': 'newest_first'}
                                       for i in range(extra)]}
    with pytest.raises(ValueError):
        apply_scope({}, {'required_outcomes': [{'id': 'x', 'description': '光', 'itemized': plan}]}, [])


@given(st.sampled_from(['newest_first', 'earliest_first']), st.booleans())
def test_stored_primary_date_survives_scope_replay(direction, bounded):
    from nullion.request_outcomes import apply_scope
    date = {'id': 'd', 'label': '月', 'order_by_date': direction}
    if bounded:
        date['date_window'] = {'start': '2026-01-01', 'end': '2026-01-02', 'match': 'schedule'}
    row = {'id': 'x', 'description': '日', 'itemized': {'answer': date, 'fields': []}}
    result = apply_scope({}, {'required_outcomes': [row]}, [])
    saved = result['x']['itemized']
    assert saved['fields'][0].items() >= date.items()
    assert apply_scope(result, {'required_outcomes': [{**row, 'itemized': saved}]}, []) == result


@settings(deadline=None, max_examples=14)
@given(st.lists(st.sampled_from(["user_opt_out", "menu", "empty"]), min_size=1, max_size=6))
@example(["empty", "menu", "empty"])
@example(["user_opt_out", "empty", "menu"])
def test_graph_menu_revisions_keep_explicit_preference(history):
    from langgraph.graph import END, START, StateGraph
    from nullion.agent_turn.state import _AgentTurnGraphState
    graph = StateGraph(_AgentTurnGraphState)
    previous = START
    menu = {"question": "¿Más?", "options": ["甲", "乙"]}
    expected = None
    for i, value in enumerate(history):
        update = {} if value == "empty" else {"next_steps": menu if value == "menu" else value}
        if expected != "user_opt_out" and update:
            expected = update["next_steps"]
        update["captions"] = {"pending": f"Opciones {i}"} if value == "menu" else {}
        name = f"revision{i}"
        graph.add_node(name, lambda state, patch=update: {"itemized_layout": patch})
        graph.add_edge(previous, name)
        previous = name
    graph.add_edge(previous, END)
    layout = graph.compile().invoke({"itemized_layout": {"captions": {"links": "Enlaces"}}})["itemized_layout"]
    assert layout["captions"]["links"] == "Enlaces"
    if "menu" in history:
        assert layout["captions"]["pending"] == f"Opciones {max(i for i, v in enumerate(history) if v == 'menu')}"
    assert layout.get("next_steps") == expected


@settings(deadline=None)
@given(st.sampled_from(["表のみ", "Solo JSON", "الجدول فقط"]), st.booleans())
def test_explicit_format_is_grounded_and_survives_replanning(excerpt, explicit):
    from nullion.request_outcomes import apply_scope
    plan = {"fields": [], "answer": {"id": "a", "label": "情報"}, "timing": [],
            "allow_alternative_items": True, "exact_format_excerpt": excerpt}
    args = {"required_outcomes": [{"id": "a", "description": "情報", "itemized": plan}]}
    first = apply_scope({}, args, [], user_message=excerpt if explicit else "情報")
    assert first["a"]["itemized"].get("exact_format_excerpt") == (excerpt if explicit else None)
    del plan["exact_format_excerpt"]
    assert apply_scope(first, args, [], user_message="情報") == first


@settings(deadline=None, max_examples=36)
@given(st.sampled_from(['今晩の無料展示', 'conciertos gratis mañana', 'حفلات الغد']),
       st.sampled_from(['same', 'distinct', 'stale', 'ambiguous', 'missing', 'scoped', 'link', 'rank', 'context']),
       st.booleans())
@example('今晩の無料展示', 'same', True)
@example('conciertos gratis mañana', 'distinct', False)
def test_schedule_owner_survives_retry_without_merging_independent_filters(phrase, mode, reverse):
    from collections import Counter
    from nullion.request_outcomes import apply_scope

    timing = {'id': 'a', 'label': '日時', 'event': 'schedule', 'mode': 'window', 'request_excerpt': phrase,
              'date_window': {'start': '2026-12-16', 'end': '2026-12-16', 'match': 'schedule'}}
    if mode == 'rank':
        timing.pop('date_window')
        timing.update(mode='rank', order_by_date='earliest_first')
    extra = {'id': 'a' if mode == 'same' else 'b', 'label': '時刻', 'role': 'required_for_inclusion',
             'request_excerpt': phrase, 'timing_ref': 'unknown' if mode == 'stale' else 'a'}
    if mode == 'missing':
        extra.pop('timing_ref')
    elif mode == 'link':
        extra.update(kind='source_link', link_authority='item_page')
    elif mode == 'scoped':
        extra.update(source_labels=['Start'])
    independent = {'id': 'c', 'label': '入場料', 'role': 'required_for_inclusion',
                   'request_excerpt': phrase, 'timing_ref': None}
    plan = {'answer': {'id': 'main', 'label': '作品', 'presentation': 'item_identity'},
            'allow_alternative_items': True, 'timing': [timing] * (2 if mode == 'ambiguous' else 1),
            'fields': [independent, extra] if reverse else [extra, independent]}
    args = {'capabilities': ['web'], 'required_outcomes': [{'id': 'x', 'description': '情報', 'itemized': plan}]}
    if mode == 'context':
        timing['request_excerpt'] = '候補'
        plan['research_context_excerpts'] = ['候補']
    snapshot = deepcopy(args)
    counts = Counter()
    text = f'候補 {phrase}'
    state = apply_scope({}, args, [], user_message=text, field_decisions=counts)
    fields = state['x']['itemized']['fields']
    assert args == snapshot and all('timing_ref' not in f for f in fields)
    assert 'shared_schedule' not in counts
    assert any(f['id'] == 'c' and f.get('qualifies_item') for f in fields)
    assert any(f['label'] == '時刻' for f in fields)
    assert apply_scope(state, args, [], user_message=text) == state
    saved = {'required_outcomes': [{'id': 'x', 'description': '情報', 'itemized': state['x']['itemized']}]}
    assert apply_scope(state, saved, [], user_message=text) == state
    assert apply_scope({}, saved, []) == state


@given(st.booleans(), st.sampled_from(['公演情報', 'روابط', 'entradas']))
def test_shared_time_cannot_change_requested_publisher_link(first, quote):
    from nullion.request_outcomes import apply_scope

    link = {'id': 'l', 'label': quote, 'role': 'explicitly_requested_link', 'kind': 'source_link',
            'link_authority': 'publisher', 'request_excerpt': quote, 'timing_ref': None}
    alias = {'id': 'clock', 'label': '時間', 'role': 'required_for_inclusion',
             'request_excerpt': quote, 'timing_ref': 'day'}
    plan = {'answer': {'id': 'main', 'label': '作品', 'presentation': 'item_identity'},
            'allow_alternative_items': True, 'fields': [link],
            'timing': [{'id': 'day', 'label': '日時', 'event': 'schedule', 'mode': 'window',
                        'request_excerpt': quote, 'date_window': {'start': '2026-12-16', 'end': '2026-12-16', 'match': 'schedule'}}]}
    args = {'capabilities': ['web'], 'required_outcomes': [{'id': 'x', 'description': '情報', 'itemized': plan}]}
    expected = apply_scope({}, args, [], user_message=quote)
    assert expected['x']['itemized']['fields'][-1]['required']
    plan['fields'].insert(0 if first else 1, alias)
    linked = apply_scope({}, args, [], user_message=quote)
    assert expected['x']['itemized']['fields'][-1] in linked['x']['itemized']['fields']
    alias.pop('timing_ref')
    assert apply_scope({}, args, [], user_message=quote) == linked
    checkpoint = apply_scope({}, args, [], user_message=quote)
    alias['timing_ref'] = 'day'
    assert apply_scope(checkpoint, args, [], user_message=quote) == checkpoint


@given(st.sampled_from(['資料', 'رابط', 'Enlace']), st.booleans())
def test_ambiguous_or_untrusted_quotes_do_not_authorize_publisher_lookups(quote, stored):
    from nullion.request_outcomes import apply_scope

    fields = [{'id': key, 'kind': 'source_link', 'label': label, 'link_authority': 'publisher',
               **({'required': False, 'lookup_request_excerpt': quote} if stored else
                  {'role': 'optional_if_available', 'request_excerpt': quote})}
              for key, label in [('a', '予告編'), ('b', '写真')]]
    plan = {'answer': {'id': 'subject', 'label': '選択'}, 'fields': fields}
    result = apply_scope({}, {'required_outcomes': [{'id': 'results', 'description': '選択', 'itemized': plan}]},
                         [], user_message=quote)
    assert not any(f.get('lookup_preference') for f in result['results']['itemized']['fields'])


@settings(deadline=None)
@given(st.sampled_from(['item_page', 'publisher', 'supporting_source']),
       st.sampled_from([('sur la plateforme', 'avec les liens'), ('配信中', '公式リンク付き')]),
       st.booleans(), st.booleans(), st.booleans())
def test_service_filter_never_doubles_as_a_link_request(authority, phrases, explicit, reverse, nested):
    from nullion.request_outcomes import apply_scope

    service, links = phrases
    details = [
        {'id': 'available', 'label': '提供', 'role': 'required_for_inclusion', 'request_excerpt': service + (' ' + links if explicit and nested else '')},
        {'id': 'url', 'kind': 'source_link', 'label': '公式', 'link_authority': authority,
         'role': 'explicitly_requested_link' if explicit else 'optional_if_available', 'request_excerpt': links if explicit else service}]
    plan = {'answer': {'id': 'name', 'label': '作品'}, 'allow_alternative_items': True,
            'fields': details[::-1] if reverse else details}
    args = {'required_outcomes': [{'id': 'x', 'description': '作品', 'itemized': plan}]}
    state = apply_scope({}, args, [], user_message=service + (' ' + links if explicit else ''))
    fields = {f['id']: f for f in state['x']['itemized']['fields']}
    assert fields['available']['required'] and fields['available']['qualifies_item']
    assert fields['url']['required'] is explicit


@settings(deadline=None)
@given(st.sampled_from(['required_for_inclusion', 'optional_if_available', 'requested_fact', 'explicitly_requested_link']),
       st.sampled_from(['時刻', 'étiquette', 'الوقت']), st.sampled_from(['時刻', '◯', '']))
def test_field_role_is_independent_of_display_language_and_excerpt(role, label, quote):
    from nullion.request_outcomes import apply_scope
    kind = 'source_link' if role == 'explicitly_requested_link' else 'fact'
    detail = dict(id='b', label=label, kind=kind, role=role, timing_ref=None)
    if quote:
        detail['request_excerpt'] = quote
    plan = dict(answer=dict(id='a', label='◎', presentation='item_identity'), timing=[],
                fields=[detail], allow_alternative_items=True)
    args = dict(required_outcomes=[dict(id='x', description='◎', itemized=plan)])
    result = apply_scope({}, args, [], user_message='◎ 時刻')
    compiled = result['x']['itemized']['fields'][1]
    assert compiled['required'] == (role != 'optional_if_available')
    assert bool(compiled.get('qualifies_item')) == (role == 'required_for_inclusion')
    assert apply_scope(result, args, [], user_message='1') == result


@given(st.sampled_from(['候補', 'Όνομα', 'وقت']), st.booleans())
def test_saved_requirement_flags_survive_rehydration(label, required):
    from nullion.request_outcomes import apply_scope
    from nullion.research_item_review import _itemized_field_qualifies
    detail = dict(id='x', label=label, required=False, role='required_for_inclusion')
    date = dict(id='d', label=label, required=required,
                date_window=dict(start='2026-12-17', end='2026-12-17', match='schedule'))
    args = dict(required_outcomes=[dict(id='r', description=label, itemized=dict(fields=[detail, date]))])
    out = apply_scope({}, args, [])
    first, saved = out['r']['itemized']['fields']
    assert not first['required'] and not _itemized_field_qualifies(first)
    assert saved['required'] == required and not _itemized_field_qualifies(saved)
    assert apply_scope(out, args, []) == out


@given(st.booleans(), st.sampled_from(['source_link','listed_link','read_coverage']))
def test_outcome_requirement_ignores_excerpt_presence(required, kind):
    from nullion.request_outcomes import apply_scope
    args = dict(required_outcomes=[dict(id='a', description='候補', itemized=dict(
        fields=[dict(id='f',label='日',required=False)], allow_alternative_items=True)),
        dict(id='b', description='参照', kind=kind, required=required)])
    out=apply_scope({}, args, [], user_message='候補')
    assert out['b']['required'] is required
    assert apply_scope(out, args, [], user_message='1') == out


@given(st.booleans(), st.booleans(), st.booleans())
def test_partial_follow_up_requires_a_publishable_fact_or_eligible_match(inclusion, hidden, supported):
    from nullion.research_item_review import _VerifiedResearchItem, _FieldReview
    from nullion.research_presentation import ResearchItem, ResearchItemField

    plan = {'fields': [dict(id='a', label='資料', kind='fact', required=True),
                       dict(id='b', label='日時', kind='fact', required=True, qualifies_item=inclusion)]}
    fields = (ResearchItemField('資料', 'fact', '例' if supported else None), ResearchItemField('日時', 'fact', None))
    item = _VerifiedResearchItem(ResearchItem('展覧会', 'https://venue.test/', fields, ''), 'x', {},
                                 _FieldReview.assess(plan, fields, None), ('x', 'y', ()), disqualified=hidden)
    assert item.supports_follow_up == (supported and not hidden and not inclusion)
    assert not item.complete


@given(st.booleans(), st.booleans(), st.sampled_from(['required_for_inclusion', 'optional_if_available', 'requested_fact']))
def test_compiled_decisions_survive_stale_role_and_ranking(required, include, role):
    from nullion.request_outcomes import _normalize_itemized_fields
    field = dict(id='a', label='場所', required=required, qualifies_item=include, role=role, ranking_preference=True)
    result, = _normalize_itemized_fields([field])
    assert result['required'] is required
    assert bool(result.get('qualifies_item')) == (required and include)


@given(st.booleans(), st.sampled_from(['甲', '🌎', '北']))
def test_unresolved_subject_does_not_broaden_or_demote_requirement(required, name):
    from nullion.request_outcomes import apply_scope
    from nullion.research_item_review import field_applies_to
    plan = dict(item_sources=[dict(title=name, urls=['https://example.test/a'])],
                fields=[dict(id='d', label='時間', required=required, applies_to=[name])])
    state = apply_scope({}, dict(required_outcomes=[dict(id='a', description='比較', itemized=plan)]),
                        [], user_message='乙 https://example.test/a')
    field, = state['a']['itemized']['fields']
    assert field['required'] is required
    assert field_applies_to(field, name)
    assert not field_applies_to(field, None) and not field_applies_to(field, '乙')


@given(st.sampled_from(['会場', 'مكان', 'sala']), st.sampled_from([
    'optional_if_available', 'requested_fact', 'required_for_inclusion']), st.sampled_from(['day', 'time']),
       st.booleans(), st.sampled_from([None, '今日', '◯']))
@example('会場', 'requested_fact', 'day', False, None)
def test_separate_detail_survives_shared_timing_reference(label, role, precision, quoted, excerpt):
    from nullion.request_outcomes import apply_scope

    text = f'今日 — {label}'
    detail = dict(id='b', label=label, role=role, timing_ref='d')
    if excerpt:
        detail['request_excerpt'] = excerpt
    plan = dict(allow_alternative_items=True, answer=dict(id='a', label='◯', presentation='item_identity'),
                timing=[dict(id='d', label='開催日', event='schedule', mode='window',
                             date_window=dict(start='2026-12-17', end='2026-12-17', match='schedule'),
                             request_excerpt='今日', role='required_for_inclusion', precision=precision)],
                fields=[detail])
    if not quoted:
        plan['timing'][0].pop('request_excerpt')
    args = dict(capabilities=['web'], required_outcomes=[dict(id='x', description='◯', itemized=plan)])
    state = apply_scope({}, args, [], user_message=text)
    field, = [f for f in state['x']['itemized']['fields'] if f['id'] == 'b']
    assert field['required'] == (role != 'optional_if_available')
    assert bool(field.get('qualifies_item')) == (role == 'required_for_inclusion')
    assert apply_scope(state, args, [], user_message=text) == state


@given(st.integers(1, 6))
@example(2)
def test_unconfirmed_items_distinguish_shared_and_individual_gaps(count):
    from nullion.research_presentation import ResearchItem, render_research_items

    items = tuple(ResearchItem(f'旅 {i}', f'https://example.test/{i}', (), '',
                               unconfirmed_eligibility=('時刻',)) for i in range(count))
    reply = render_research_items(items, captions={'leads': 'Opciones'})
    assert 'Opciones' not in reply and reply.count('時刻') == 1
    if count == 1:
        assert reply.startswith('**旅 0**')
        assert reply.index('時刻') > reply.index(items[0].title)
    else:
        assert reply.startswith('**Not confirmed:** 時刻\n\n**旅 0**')
    for item in items:
        assert f'**{item.title}**\n- ' in reply or f'**{item.title}**\n[example.test]({item.source_url})' in reply


@given(st.sampled_from(['東京: 東館', 'Azul', 'مساء']), st.sampled_from(['Shop.Test', 'www.shop.test', 'Other.Test', '']),
       st.sampled_from(['light', 'plain', 'full']), st.sampled_from(['free', 'bullets', 'numbered', 'prose']))
@settings(deadline=None)
def test_presentation_keeps_names_and_links_bound_to_the_source(name, host, markdown, structure):
    from unittest.mock import patch
    from nullion.preferences import PresentationPolicy, build_presentation_prompt
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    prefs = PresentationPolicy(markdown_style=markdown, response_structure=structure)
    instruction = build_presentation_prompt(prefs)
    assert 'Lead with the answer.' in instruction and 'Group each subject' in instruction
    url = 'https://www.shop.test/id?size=50'
    title = f'{host}: {name}' if host else name
    fields = tuple(ResearchItemField(str(i), 'fact', fact, statement=fact)
                   for i, fact in enumerate(('香り', '50 ml', '24 €')))
    item = ResearchItem(title, url, fields, '')
    with patch('nullion.preferences.load_preferences', return_value=prefs):
        from nullion.chat_text import render_choice_reply
        reply = render_research_items((item,))
        menu, _ = render_choice_reply(reply, {'question': '次は？', 'options': ['続ける', '終了']})
    assert menu.count('1. ') == menu.count('2. ') == 1
    assert item.title == title and reply.count(url) == 1
    assert ('Other.Test: ' in reply) == (host == 'Other.Test')
    assert name in reply and 'shop.test: ' not in reply.casefold()
    assert all(reply.count(field.value) == 1 for field in fields)
    assert reply.index(name) < reply.index('香り') < reply.index('50 ml') < reply.index('24 €') < reply.index(url)


@given(st.sampled_from(['状況', 'Novedades', 'مستجدات']), st.sampled_from(['none', 'expressive']),
       st.sampled_from([None, False, True]))
def test_single_subject_and_suggestions_keep_distinct_plans(subject, emoji, alternatives):
    from unittest.mock import patch
    from nullion.preferences import PresentationPolicy
    from nullion.request_outcomes import apply_scope
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    plan = {'fields': [{'id': 'status', 'label': subject}]}
    if alternatives is not None:
        plan['allow_alternative_items'] = alternatives
    outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'topic', 'description': subject, 'required': True, 'itemized': plan}]}, [], user_message=subject)
    assert outcomes['topic']['itemized'].get('minimum', 1) == (3 if alternatives else 1)
    item = ResearchItem(subject, 'https://example.test/a', (
        ResearchItemField('a', 'fact', 'A', statement='A'),
        ResearchItemField('b', 'fact', 'A', statement='A'),
        ResearchItemField('c', 'fact', 'B', statement='B')), '')
    with patch('nullion.preferences.load_preferences', return_value=PresentationPolicy(emoji_level=emoji)):
        reply = render_research_items((item,), unavailable_details=('Date',), unavailable_links=('URL',))
    assert reply.startswith('🔎 ') == (emoji != 'none')
    assert '📊' not in reply and 'every pick' not in reply
    assert reply.count('Not confirmed') == 1 and 'URL · Date' in reply
    assert reply.count('A') == reply.count('B') == 1


@given(st.sampled_from(['最新の進捗', 'Dernières nouvelles', 'ما الجديد؟']), st.booleans())
def test_one_subject_with_multiple_updates_needs_no_shortlist(subject, initial):
    from nullion.request_outcomes import apply_scope

    declaration = _foreground_scope_definition({'input_schema': _SCOPE_REQUEST_TOOL_SPEC.input_schema},
                                               initial=initial)['input_schema']['properties']['required_outcomes']
    instructions = declaration['items']['properties']['itemized']['description']
    assert 'one subject' in instructions and 'one reason per pick' in instructions
    facts = [{'kind': 'fact', 'description': subject, 'id': key, 'required': True}
             for key in ('current', 'development', 'next')]
    Draft202012Validator(declaration).validate(facts)
    outcomes = apply_scope({}, {'required_outcomes': facts}, [], user_message=subject)
    assert len(outcomes) == len(facts)
    assert all(not row.get('itemized') for row in outcomes.values())


@settings(deadline=None)  # The first example also loads the code.
@given(st.permutations(['Eaaaaaaaaaaaaaaaa', 'Ebbbbbbbbbbbbbbbb', 'Ecccccccccccccccc']), st.booleans(), st.sampled_from(['source_link', 'listed_link']))
def test_shared_facts_never_invalidate_typed_links(refs, include_link, kind):
    from nullion.request_outcomes import _research_answer_updates
    evidence = [{'evidence_ref': 'Eaaaaaaaaaaaaaaaa'}]
    updates = _research_answer_updates({
        'outcome_updates': [{'id': 'a', 'status': 'verified', 'evidence': evidence},
                            {'id': 'b', 'status': 'verified', 'evidence': [{'evidence_ref': 'Ecccccccccccccccc'}]}],
        'proofs': [{'outcomes': ['a', 'b'], 'refs': [r for r in refs if include_link or r != 'Ecccccccccccccccc']}],
    }, outcomes={'a': {'kind': 'fact'}, 'b': {'kind': kind}}, citation_catalog={'Ecccccccccccccccc': {'kind': kind}})
    assert updates[0]['evidence'] == evidence + [{'evidence_ref': 'Ebbbbbbbbbbbbbbbb'}]
    assert updates[1]['evidence'] == [{'evidence_ref': 'Ecccccccccccccccc'}]


@given(st.sampled_from(['指定枠の状態', 'Disponibilidad', 'توافر']),
       st.sampled_from([False, True, None]), st.booleans())
@example('指定枠の状態', False, False)
def test_scope_omission_keeps_the_planners_requirement(label, required, initial):
    from nullion.request_outcomes import apply_scope

    definition = _foreground_scope_definition(
        {'input_schema': _SCOPE_REQUEST_TOOL_SPEC.input_schema}, initial=initial)
    validator = Draft202012Validator(definition['input_schema']['properties']['required_outcomes'])
    declaration = {'id': 'a', 'description': label}
    if required is not None:
        declaration['required'] = required
    assert validator.is_valid([declaration])
    state = apply_scope({}, {'required_outcomes': [declaration]}, [])
    expected = True if required is None else required
    assert state['a']['required'] is expected
    replay = {'id': 'a', 'description': label}
    assert validator.is_valid([replay])
    assert apply_scope(state, {'required_outcomes': [replay]}, []) == state
    assert 'required' not in replay
    assert apply_scope({}, {'required_outcomes': [declaration, replay]}, []) == state
    import pytest
    with pytest.raises(ValueError, match='redefined'):
        apply_scope({}, {'required_outcomes': [declaration, {**replay, 'required': not expected}]}, [])
    for malformed in ({'description': label}, {'id': 'a'}, {**replay, 'required': 1}, {**replay, 'required': None}):
        assert not validator.is_valid([malformed])


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_shared_destination_keeps_independent_native_pointers(reversed_order, missing, changed, immutable):
    from nullion.source_context_projection import compact_native_document_evidence

    source = 'https://museum.test/'
    target = source + 'exhibition'
    links = [{'url': target, 'text': '北'}, {'url': target + ('2' if changed else ''), 'text': '南'}]
    if missing:
        links[0].pop('url')
    if reversed_order:
        links.reverse()
    output = {'result_kind': 'browser_page_collection', 'documents': [{'url': source, 'links': tuple(links) if immutable else links,
        'research_link_order': [1, 0], 'text': '北\n南', 'atomic_text_capture': True}], 'pages': [
            {'page_url': source, 'status': 'completed', 'read_kind': 'text'}]}
    view = compact_native_document_evidence(output)
    doc, = view['document_evidence']
    assert [link["json_pointer"] for link in doc["links"]] == [
        f"/documents/0/links/{i}/url" for i in (1, 0) if links[i].get("url")]
    assert {link['json_pointer']: link.get('label') for link in doc['links']} == {
        f'/documents/0/links/{i}/url': row['text'] for i, row in enumerate(links) if row.get('url')}


@given(st.sampled_from(["案内", "رابط", "Bande-annonce"]), st.booleans(), st.booleans())
def test_compiled_lookup_survives_same_field_replan_without_requoting(label, renamed, unrelated):
    from nullion.request_outcomes import apply_scope

    field = dict(id="link", kind="source_link", label=label, link_authority="publisher",
                 role="optional_if_available", request_excerpt=label)
    plan = {"answer": {"id": "subject", "label": "名"}, "fields": [field]}
    scope = {"required_outcomes": [{"id": "result", "description": "名", "itemized": plan}]}
    saved = apply_scope({}, scope, [], user_message="選択", preference_sources=(label,))
    assert saved["result"]["itemized"]["fields"][-1].get("lookup_preference")
    from nullion.request_outcomes import _normalize_itemized_fields
    previous = {f["id"]: f for f in saved["result"]["itemized"]["fields"]}
    fresh = f"{label} 追記"
    newer, = _normalize_itemized_fields([{**field, "request_excerpt": fresh}],
                                        previous=previous, preference_sources=(fresh,))
    assert newer["lookup_request_excerpt"] == fresh
    del field["request_excerpt"]
    if renamed:
        field["label"] = "変更"
    if unrelated:
        field["id"] = "other"
    if renamed or unrelated:
        link, = _normalize_itemized_fields([field], previous=previous)
    else:
        updated = apply_scope(saved, scope, [], user_message="選択")
        link = updated["result"]["itemized"]["fields"][-1]
    assert bool(link.get("lookup_preference")) == (not renamed and not unrelated)
    assert not link["required"]


def _selected(*capabilities, status="completed", **fields):
    return ToolResult("scope", "request_tool_scope", status, {"capabilities": list(capabilities), **fields})


def test_a_turn_without_the_web_is_offered_no_list_plan():
    from nullion.agent_turn.prepare import _plans_without_lists

    assert _plans_without_lists([_selected("scheduler_read")], {})
    assert _plans_without_lists([_selected("connector"), _selected("local_files")], {"a": {"kind": "fact"}})
    # Nothing selected yet, the web at any time, or a list that is already open keeps the whole form.
    assert not _plans_without_lists([], {}) and not _plans_without_lists([_selected("connector", status="failed")], {})
    assert not _plans_without_lists([_selected()], {})
    assert not _plans_without_lists([_selected("connector"), _selected("web")], {})
    assert not _plans_without_lists([_selected("browser")], {})
    assert not _plans_without_lists([_selected("connector")], {"a": {"itemized": {"fields": []}}})
    # The web counts when it is in use, whatever the selection was called.
    assert not _plans_without_lists([_selected("connector", selected_tool_names=["email_search", "web_search"])], {})
    assert not _plans_without_lists([_selected("connector", required_tool_names=["browser_read_pages"])], {})
    assert not _plans_without_lists(
        [_selected("weather"), ToolResult("page", "browser_read_pages", "completed", {})], {})
    assert _plans_without_lists([_selected("connector", selected_tool_names=["email_search"], required_tool_names=None)], {})


def test_the_form_without_lists_is_half_as_long_and_otherwise_the_same():
    import json

    tool = {"name": "request_tool_scope", "input_schema": deepcopy(_SCOPE_REQUEST_TOOL_SPEC.input_schema)}
    whole = _foreground_scope_definition(tool, initial=False)["input_schema"]
    short = _foreground_scope_definition(tool, initial=False, lists=False)["input_schema"]
    assert tool["input_schema"] == _SCOPE_REQUEST_TOOL_SPEC.input_schema
    Draft202012Validator.check_schema(short)
    goal, full = (schema["properties"]["required_outcomes"]["items"]["properties"] for schema in (short, whole))
    assert "itemized" not in goal and goal == {name: value for name, value in full.items() if name != "itemized"}
    assert {name: value for name, value in short["properties"].items() if name != "required_outcomes"} == {
        name: value for name, value in whole["properties"].items() if name != "required_outcomes"}
    # Nothing that is left may point into the part that is gone.
    assert "/itemized" not in json.dumps(short) and len(json.dumps(short)) < .65 * len(json.dumps(whole))
    assert Draft202012Validator(short).is_valid({"capabilities": ["connector"], "required_outcomes": [{"id": "a", "description": "b"}]})
