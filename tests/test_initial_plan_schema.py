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


@given(st.booleans(), st.booleans(), st.booleans(), st.booleans())
def test_optional_label_uses_cited_statement_only_when_unconstrained(required, dated, assigned, labeled):

    field = {"kind": "fact", "required": required}
    if dated:
        field["date_window"] = {"start": "2026-01-01", "end": "2026-01-02"}
    if labeled:
        field["source_labels"] = ["会場"]
    plan = {"one_item_per_explicit_url": assigned}
    assert bool(cited_statement_field(plan, field)) == (not dated and not assigned and not (labeled and required))


@settings(deadline=None, max_examples=36)
@given(st.integers(1, 160), st.booleans())
def test_labeled_details_do_not_publish_directory_as_the_value(count, required):

    url = "https://example.test/calendar"
    body = "前の催し 18:00\n" * count + "灯の展覧会 20:00 東館\n連絡先・登録"
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [
            {"url": url, "document_title": "灯の展覧会", "text": body, "atomic_text_capture": True}]})
    pub = PublicationEvidence()
    title = register_field_reference(read, "/documents/0/document_title", "灯の展覧会", publication=pub)
    fact = register_excerpt_reference(read, "/documents/0/text", 0, body, publication=pub)
    fields = [{"id": k, "kind": "fact", "label": k, "source_labels": [k], "required": required}
              for k in ("場所", "時間")]
    pick = {"outcome": "a", "title": {"evidence_ref": title}, "fields": [
        {"id": k, "statement": v, "publication_status": "supported", "evidence": {"evidence_ref": fact}}
        for k, v in (("場所", "東館"), ("時間", "20:00"))]}
    row, = _project_itemized_research([pick], {"a": {"itemized": {"fields": fields}}},
                                      {"r": read}, publication=pub)
    result = render_research_items((row.presentation,))
    assert "東館" in result and "20:00" in result
    assert "連絡先" not in result and "前の催し" not in result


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


@example(11, 11)
@given(st.integers(0, 11), st.integers(0, 11))
@settings(deadline=None, max_examples=20)
def test_planner_fields_fit_the_writer_and_checkpoint(details, dates):
    from nullion.request_outcomes import apply_scope
    from nullion.llama_research_writer import _PublicationFields
    from pydantic import TypeAdapter
    plan = {'answer': {'id': 'a', 'label': '概要'},
            'fields': [{'id': f'f{i}', 'label': str(i), 'role': 'optional_if_available'} for i in range(details)],
            'timing': [{'id': f't{i}', 'mode': 'window', 'event': 'schedule', 'label': str(i), 'date_window': {
                'start': '2026-12-15', 'end': '2026-12-16'}} for i in range(dates)]}
    def apply(itemized):
        return apply_scope({}, {'required_outcomes': [
            {'id': 'a', 'description': '情報', 'itemized': itemized}]}, [])['a']['itemized']
    saved = apply(plan)
    assert apply(saved) == saved
    limit = TypeAdapter(_PublicationFields).json_schema()['properties']['fields']['maxItems']
    assert len(saved['fields']) == 1 + details + dates <= limit


@settings(deadline=None)
@given(st.integers(0, 1), st.sampled_from(['field', 'neither', 'conflicting', 'unseen']),
       st.sampled_from(['灯の展覧会', 'Nuit des arts', 'سوق المساء']))
def test_identical_event_titles_bind_only_to_the_cited_record(index, proof, name):
    from datetime import date
    from nullion.research_dates import listing_schedule

    listing = 'https://guide.test/calendar'
    rows = [f'2026-12-{day}\n20:00\n{name}\n場所 {day}' for day in (15, 16)]
    body = '\n'.join(rows)
    links = [{'url': f'{listing}/{i}', 'text': name, 'listing_model_item': True, 'listing_content_link': True,
              'listing_spans': {'text': [body.index(row), body.index(row) + len(row)]}} for i, row in enumerate(rows)]
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': [{'page_url': listing, 'read_kind': 'text', 'status': 'completed'}],
        'documents': [{'url': listing, 'links': links, 'text': body, 'atomic_text_capture': True}]})
    native = {'read': read}
    pub = PublicationEvidence()
    passage = register_excerpt_reference(read, '/documents/0/text', 0, body, publication=pub)
    labels = [register_excerpt_reference(read, f'/documents/0/links/{i}/text', 0, name, publication=pub)
              for i in range(2)]
    urls = [register_field_reference(read, f'/documents/0/links/{i}/url', link['url'], publication=pub)
            for i, link in enumerate(links)]
    assert all([passage, *labels, *urls])
    pub.admit([passage, *urls, *(labels if proof != 'unseen' else [])])
    selected = [] if proof == 'neither' else urls if proof == 'conflicting' else [urls[index]]
    result, issue = pub.resolve({'evidence_ref': passage, 'quote': name}, native, item_title=True,
                               fields=[{'evidence': {'evidence_ref': u}} for u in selected])
    assert listing_schedule(body, name) is None
    if proof == 'field':
        assert result and not issue
        anchor, metadata = result
        assert metadata['listed_url'] == links[index]['url']
        (start,), _ = pub.item_schedules(anchor, listing, native)
        assert start.date() == date(2026, 12, 15 + index)
    else:
        assert not issue and result[0]['value'] == name
        assert result[1]['scope'][0] == 'shared_title'
        assert result[1]['listed_url'] is None


@given(st.permutations(('2026-05-15', '2026-02-04', '2026-09-30', '2025-10-30', None, '不明')),
       st.sampled_from(['newest_first', 'earliest_first', None]), st.booleans())
def test_chronology_uses_one_requested_event_and_keeps_undated_picks(days, order, assigned):
    from types import SimpleNamespace
    from nullion.research_presentation import ResearchItemField, ResearchItem
    from nullion.request_outcomes import _chronological_items, _project_captured_fact

    definition = {'id': 'date', 'kind': 'fact', 'label': '追加日', 'required': False}
    if order:
        definition['order_by_date'] = order
    plan = {'allow_alternative_items': not assigned, 'fields': [definition]}
    def dated_field(value):
        field = ResearchItemField('追加日', 'fact', None)
        if not value:
            return field
        return _project_captured_fact(field, definition, {'statement': '2024-04-01'}, value,
                                      'https://example.test/catalog', supports_explanation=True)
    items = tuple(SimpleNamespace(presentation=ResearchItem(str(i), 'https://example.test/catalog',
                   (dated_field(d),), '', listed_url=f'https://example.test/{i}'))
                  for i, d in enumerate(days))
    if order:
        assert all(not row.presentation.fields[0].statement for row in items)
    ranked = _chronological_items(items, {'choices': {'itemized': plan}})
    if order and not assigned:
        dated = sorted([d for d in days if d and d.isascii()], reverse=order == 'newest_first')
        assert [r.presentation.fields[0].value for r in ranked] == dated + [None for d in days if d not in dated]
        assert [r.presentation.title for r in ranked[len(dated):]] == [
            str(i) for i, day in enumerate(days) if day not in dated]
    else:
        assert ranked == items
    text = render_research_items(tuple(r.presentation for r in ranked))
    for i in range(len(items)):
        assert f'https://example.test/{i}' in text
    assert text.count('https://example.test/catalog') == 1


@settings(deadline=None, max_examples=32)
@given(st.integers(0, 1), st.booleans(), st.sampled_from(['夜の音楽', 'Cine al aire libre', 'ندوة']),
       st.booleans())
def test_captured_section_uses_its_link_span_and_shared_target_is_ambiguous(i, shared, title, both_indices):
    import datetime
    url = 'https://calendar.test/'
    targets = [url + 'first', url + ('first' if shared else 'second')]
    sections = [f'2026-12-{day}\n18:00\n{title}\n場所 {day}' for day in (15, 16)]
    text = '\n'.join(sections)
    links = [{'text': title, 'url': targets[index], 'listing_content_link': True, 'listing_model_item': True,
              'listing_spans': {'text': [text.index(row), text.index(row) + len(row)]}}
             for index, row in enumerate(sections)]
    section = {'title': title, 'detail': f'場所 {15 + i}', 'url': targets[i],
               'listing_link_indices': [0, 1] if both_indices else [i]}
    doc = {'url': url, 'text': text, 'links': links, 'section_records': [section], 'atomic_text_capture': True}
    pub = PublicationEvidence()
    scheduled = pub.listing_times(doc, title, section=section)
    if both_indices:
        assert not scheduled
    else:
        assert scheduled == ((datetime.date(2026, 12, 15+i), '18:00'),)
    inherited = pub.listing_times(doc, title, destination=targets[i])
    assert inherited == (() if shared else ((datetime.date(2026, 12, 15+i), '18:00'),))


@settings(max_examples=16, deadline=None)
@given(st.integers(12, 21), st.integers(9600, 12800), st.booleans())
def test_supplemental_listing_records_cannot_exclude_another_receipt(count, budget, reverse):
    import json
    from nullion.retained_work_context import research_document_context

    listing, detail = 'https://catalog.test/schedule', 'https://catalog.test/item/0'
    names = [f'展示 {i}' for i in range(count)]
    captures = [
        {'url': listing, 'text': '\n'.join(f'{name}\n' + '記録' * 76 for name in names),
         'document_title': '日程', 'listing_extraction': {'status': 'completed', 'matched_links': count},
         'links': [{'text': name, 'url': f'https://catalog.test/item/{i}', 'listing_content_link': True,
                    'listing_model_item': True} for i, name in enumerate(names)]},
        {'url': detail, 'document_title': names[0], 'text': '特別上映は20:15です。'}]
    reads = [ToolResult(str(i), 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [dict(doc, atomic_text_capture=True)],
        'pages': [{'page_url': doc['url'], 'read_kind': 'text', 'status': 'completed'}]})
        for i, doc in enumerate(captures)]
    message = research_document_context(reads[::-1] if reverse else reads, lambda _: True, max_chars=budget,
        include_inspected_text=True, prefer_table_records=True, publication=PublicationEvidence(), prose_urls=(listing,))
    body = message['content'][0]['text']
    assert len(body) <= budget
    documents = {doc['source_url']: doc for row in json.loads(body.splitlines()[-2]) for doc in row['documents']}
    assert set(documents) == {listing, detail}
    assert '20:15' in body and documents[listing]['text_windows']
    records = documents[listing]['linked_listing_records']
    assert records and all(card['record_evidence_ref'] and card['listed_url_evidence_ref'] for card in records)


@given(st.sampled_from(['夜の音楽', '連続上映', 'תצוגה']), st.booleans())
def test_citations_stay_inline_for_same_titles_on_different_calendars(name, repeated):
    from nullion.research_presentation import ResearchItem, ResearchItemField
    rows = tuple(ResearchItem(f'{i+1}. {name}' if i in (0, 2) and repeated else f'{name} {i}',
        f'https://example.test/{i // 2}', (ResearchItemField('開演', 'fact', f'2026-11-{10+i}'),),
        '', listed_url=f'https://tickets.test/{i}', source_is_supporting=True) for i in range(4))
    rendered = render_research_items(rows)
    for index in (0, 2):
        assert rendered.count(rows[index].source_url) == 2


@settings(deadline=None)
@given(st.sampled_from(['不明', 'inconnu', 'مجهول']), st.booleans(), st.booleans())
def test_a_later_supported_date_beats_an_undated_excerpt(unknown, reverse, required):
    from nullion.request_outcomes import _merge_itemized_item, _project_captured_fact
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    spec = {'id': 'd', 'label': '追加日', 'kind': 'fact', 'required': required, 'order_by_date': 'newest_first'}
    plan = {'fields': [spec]}
    url = 'https://library.test/item'

    def candidate(value):
        field = _project_captured_fact(ResearchItemField(spec['label'], 'fact', None), spec, {}, value, url)
        return _VerifiedResearchItem(ResearchItem('作品', url, (field,), ''), 'items', {}, prior_review(True), ('items', url, ()))

    first, second = candidate(unknown), candidate('2026-12-16')
    assert not first.presentation.fields[0].confirmed and second.presentation.fields[0].confirmed
    assert not required or not first.field_status(plan).complete
    if reverse:
        first, second = second, first
    merged = _merge_itemized_item(first, second, {'itemized': plan})
    assert merged.field_status(plan).complete
    assert merged.presentation.fields[0].value == '2026-12-16'


@settings(deadline=None)
@given(st.booleans(), st.sampled_from(['same', 'another-day', 'another-time', 'same-offset', 'distinct-offset']),
       st.sampled_from(['上映会', 'موسيقى', 'Visita']))
def test_shared_event_destinations_only_merge_the_same_occurrence(reverse, change, name):
    from nullion.request_outcomes import (
        _project_captured_fact,
        _research_presentations_by_subject,
        _merge_reviewed_items,
    )
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    url = 'https://show.test/event'
    spec = {'id': 'day', 'label': '時刻', 'kind': 'fact', 'required': True,
            'date_window': {'start': '2026-12-15', 'end': '2026-12-17', 'match': 'schedule'}}
    venue = {'id': 'hall', 'label': '劇場', 'kind': 'fact', 'required': False}
    outcome = {'items': {'itemized': {'fields': [spec, venue]}}}
    dates = ['2026-12-15 20:00', {'same': '2026-12-15 20:00', 'another-day': '2026-12-16 20:00',
                                  'another-time': '2026-12-15 21:00',
                                  'same-offset': '2026-12-15 20:00-05:00',
                                  'distinct-offset': '2026-12-15 20:00-05:00'}[change]]
    if change == "distinct-offset":
        dates[0] += "-04:00"
    rows = []
    for i, value in enumerate(dates):
        source = f'https://show.test/calendar/{i}'
        # A structured ISO timestamp with offset is distinct from the
        # human-readable interval 20:00-05:00 on a listing.
        captured = value.replace(" ", "T") if len(value) > 16 else value
        start = _project_captured_fact(ResearchItemField('時刻', 'fact', None), spec, {}, captured, source)
        hall = ResearchItemField('劇場', 'fact', '東館' if i else None)
        rows.append(_VerifiedResearchItem(
            ResearchItem(name, source, (start, hall), '', listed_url=url), 'items', {}, prior_review(True),
            ('items', f'capture{i}', ('publisher_subject', 'event-id')), candidate_destination=url))
    kept = _merge_reviewed_items((), rows[::-1] if reverse else rows, outcome)
    displayed = _research_presentations_by_subject(kept)
    expected = set(dates[1:] if change == "same-offset" else dates)
    assert len(kept) == len(displayed) == len(expected)
    for item in displayed.values():
        start, hall = item.fields
        assert (hall.value == '東館') == (start.value == dates[1])
        assert start.value in expected
    text = render_research_items(tuple(displayed.values()))
    for value in expected:
        clock = '9:00 PM' if value[11:16] == '21:00' else '8:00 PM'
        offset = ' UTC' + value[16:] if value[16:] else ''
        assert text.count(f'{value[:10]}, {clock}{offset}') == 1
    assert text.count('東館') == 1


@given(st.sampled_from([None, [], {}, {'text': '12'}, {'text': [[1], 2]}, {'text': [1, True]},
                         {'text': [0, 100]}, {'text': [0, 100, 150]}]), st.booleans())
def test_native_offset_pairs_locate_text_without_collapsing_distinct_anchors(spans, extracted):
    from nullion.source_context_projection import browser_listing_records, native_listing_span

    card = {'url': 'https://publisher.test/show', 'listing_model_item': True, 'text': '同じ',
            'listing_content_link': True, 'listing_spans': spans, 'listing_heading_link': True}
    doc = {'url': 'https://publisher.test/', 'text': '同じ' * 100, 'atomic_text_capture': True,
           'links': [card, dict(card), {**card, 'listing_spans': {'text': [120, 160]}}]}
    if extracted:
        doc['listing_extraction'] = {'status': 'completed', 'matched_links': 1}
    assert native_listing_span(card) == ((0, 100) if spans == {'text': [0, 100]} else None)
    # Offsets belong to the enclosing card. The three native links
    # remain independently selectable even if they point at the same page.
    assert [index for index, *_ in browser_listing_records(doc)] == [0, 1, 2]
    doc['links'][1]['url'] = 'https://publisher.test/updated'
    assert [(index, url) for index, url, *_ in browser_listing_records(doc)] == [
        (i, link['url']) for i, link in enumerate(doc['links'])]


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


@settings(deadline=None, max_examples=90)
@given(st.sampled_from([('Monday–Friday 09:00–17:00', {1, 2, 3, 4, 5}),
                        ('Sat-Sun 10:00-15:00', {6, 7}),
                        ('Friday-Monday 10:00-15:00', {5, 6, 7, 1}),
                        ('Open daily, 10 am–5:30 pm', set(range(1, 8))),
                        ('09:00-17:00', set()), ('Monday-Friday 10:00-15:00 except Fridays', set()),
                        ('休館', set()), ('Sunday closed', set())]),
       st.integers(0, 12), st.sampled_from(['opening_hours', 'schedule', 'clock', 'partial', 'no_quote']))
def test_regular_hours_only_answer_a_compatible_visiting_day(record, span, mode):
    from datetime import date, timedelta
    from nullion.research_presentation import ResearchItemField
    from nullion.request_outcomes import _project_captured_fact

    schedule, weekdays = record
    start = date(2026, 12, 20)
    window = {'start': str(start), 'end': str(start + timedelta(days=span)),
              'match': 'schedule' if mode == 'schedule' else 'opening_hours'}
    if mode == 'clock':
        window.update(start_time='19:00', end_time='21:00', timezone='America/New_York')
    claim = {'publication_status': 'partial' if mode == 'partial' else 'supported',
             'open_weekdays': [7], 'statement': 'Open Sunday',
             'evidence': {'evidence_ref': 'E0123456789abcdef'} if mode == 'no_quote' else {'quote': schedule}}
    field = _project_captured_fact(ResearchItemField('開館', 'fact', None), {'date_window': window},
                                    claim, schedule, 'https://hours.test/visit')
    intersects = any((start + timedelta(days=i)).isoweekday() in weekdays for i in range(span+1))
    # The value is an already resolved passage. Repeating it as a quote
    # is unnecessary for a complete, explicit weekly schedule.
    assert field.confirmed == (mode in ('opening_hours', 'no_quote') and intersects)
    assert field.occurrence is None and field.statement != 'Open Sunday'
    if field.confirmed:
        assert field.value == schedule and not field.statement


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


@settings(deadline=None)
@given(st.integers(0, 1), st.integers(0, 1), st.booleans(), st.booleans())
def test_listing_link_alignment_requires_an_unambiguous_card(left, right, separate_page, duplicate):
    url = 'https://tickets.test/shared'
    documents = [{'url': f'https://listing.test/{i}', 'links': [{'url': url}] * (2 if duplicate else 1),
                  'section_records': [{'title': '連続上映', 'url': url, 'listing_link_indices': [k]}
                                      for k in (0, 1)]} for i in range(2)]
    native = {'r': ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': documents})}
    section = ('section', 'r', f'/documents/{int(separate_page)}/section_records/{right}')
    link = ('linked_listing', 'r', f'/documents/0/links/{left}')
    expected = left == right and (duplicate and not separate_page or not duplicate and not left)
    pub = PublicationEvidence()
    assert pub.shared_listing_record(section, link, url, native) == expected
    assert pub.shared_listing_record(link, section, url, native) == expected


@settings(deadline=None)
@given(st.sampled_from(['heading_coverage', 'link_coverage']), st.sampled_from(['ok', 'scope', 'length', 'origin']),
       st.sampled_from(['望遠鏡', 'Musée des arts', 'حديقة']))
def test_one_rendered_capture_owns_its_title_without_navigation_or_link_dependency(coverage, failure, name):
    from nullion.retained_work_context import research_document_context
    from nullion.source_context_projection import rendered_document

    url = 'https://example.test/one'
    body = name + '\nCalle 5'
    output = {'result_kind': 'browser_rendered_text', 'page_url': url, 'text': body,
              'document_title': name, 'length': len(body) + int(failure == 'length'),
              'selector': 'main', coverage: {'scope_found': failure != 'scope'},
              'record': {'selector': 'main', 'url': url if failure != 'origin' else url + '2', 'text': body}}
    if failure != 'ok':
        assert rendered_document(output) is None
        return
    pub = PublicationEvidence()
    read = ToolResult('r', 'browser_extract_text', 'completed', output)
    nav = ToolResult('n', 'browser_navigate', 'completed', {'result_kind': 'browser_navigation', 'page_url': url})
    block = research_document_context([nav, read], lambda _: True, publication=pub, max_chars=9000)
    assert block and name in block['content'][0]['text']
    title = register_field_reference(read, '/document_title', name, publication=pub)
    page = register_field_reference(read, '/page_url', url, publication=pub)
    pub.admit([title, page])
    native = {'r': read}
    title_metadata = pub.read({'evidence_ref': title}, native)[1]
    page_metadata = pub.read({'evidence_ref': page}, native)[1]
    assert title_metadata['capture_parent'] and title_metadata['capture_parent'] == page_metadata['capture_parent']
    assert page_metadata['opened_document_url']
    assert title_metadata['document_title']


@settings(deadline=None)
@given(st.integers(0, 1), st.booleans(), st.booleans(), st.sampled_from(['相撲', 'Velada']))
def test_enrich_exact_retained_showing_by_index(position, date_first, stale, title):
    from nullion.request_outcomes import _merge_reviewed_items

    listing = 'https://shows.test/list'
    rows = [{'title': title, 'url': 'https://shows.test/tickets',
             'fields': [{'label': 'Event date', 'value': f'2026-12-{15+i} 20:00'},
                        {'label': 'Location', 'value': f'Sala {i}'}]} for i in range(2)]
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [{'url': listing, 'atomic_event_capture': True,
            'structured_event_records': rows, 'text': title}], 'pages': [
                {'page_url': listing, 'read_kind': 'text', 'status': 'completed'}]})
    native = {'r': read}
    plan = {'events': {'itemized': {'minimum': 2, 'fields': [
        {'id': 'date', 'kind': 'fact', 'required': True, 'label': '時刻',
         'date_window': {'start': '2026-12-15', 'end': '2026-12-16', 'match': 'schedule'}},
        {'id': 'location', 'kind': 'fact', 'required': True, 'label': '会場'}]}}}
    pub = PublicationEvidence()

    def ref(i, field=None):
        path = f'/documents/0/structured_event_records/{i}/'
        child = f'fields/{field}/value' if field is not None else 'title'
        value = rows[i]['fields'][field]['value'] if field is not None else title
        return {'evidence_ref': register_field_reference(read, path + child, value, publication=pub)}

    def proof(i, date):
        return {'id': 'date' if date else 'location', 'evidence': ref(i, 0 if date else 1),
                'publication_status': 'supported'}

    # A date distinguishes two identical ticket links. Without dates yet
    # retain the one selected card, then add its schedule in a later round.
    indices = [0, 1] if date_first else [position]
    previous = _project_itemized_research([
        {'outcome': 'events', 'title': ref(i), 'fields': [proof(i, date_first)]}
        for i in indices], plan, native, publication=pub)
    assert len(previous) == len(indices)
    if stale:
        native = {'r': ToolResult('r', 'browser_read_pages', 'completed', {'documents': []})}
    slots = _review_retained_items(previous, native, plan)
    change = _project_itemized_research([
        {'outcome': 'events', 'retained_item': indices.index(position)+1, 'fields': [proof(position, not date_first)]}],
        plan, native, publication=pub, reviewed_slots=slots)
    kept = _merge_reviewed_items(slots, change, plan)
    if stale:
        assert not kept
    else:
        assert len(kept) == len(indices)
        selected = kept[indices.index(position)]
        assert [field.value for field in selected.presentation.fields] == [
            field['value'] for field in rows[position]['fields']]
        assert not any(item.update_of for item in kept)
        if date_first:
            assert kept[1-position].presentation.fields[1].value is None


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


@settings(deadline=None)
@given(st.sampled_from(['昼公演', 'Velada especial', 'عرض المساء']),
       st.sampled_from([15, 16, None]), st.sampled_from(['19:30', '20:00']), st.booleans())
def test_calendar_link_identity_includes_the_scheduled_occurrence(name, other_day, clock, requested_schedule):
    url = 'https://shows.test/ticket'

    def card(i, day, time):
        body = f'2026-12-{day}\n{time}\n{name}\nSala {i}' if day else f'{name}\nSala {i}'
        return {'url': f'https://listings.test/{i}', 'atomic_text_capture': True, 'text': body,
                'links': [{'text': name, 'url': url, 'listing_spans': {'text': [0, len(body)]}}],
                'section_records': [{'url': url, 'title': name, 'detail': f'Sala {i}', 'listing_link_indices': [0]}]}

    docs = [card(0, 16, '20:00'), card(1, other_day, clock)]
    native = {'r': ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})}
    first = ('section', 'r', '/documents/0/section_records/0')
    second = ('linked_listing', 'r', '/documents/1/links/0/text')
    pub = PublicationEvidence()
    for left, right in [(first, second), (second, first)]:
        assert pub.shared_listing_record(left, right, url, native, scheduled=requested_schedule) == (
            other_day == 16 and clock == '20:00')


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


@given(st.sampled_from(["\n", "\n\n", "\u00a0", "  "]), st.sampled_from(["–", "-"]), st.booleans())
def test_calendar_cells_keep_their_own_weekday_and_hours(space, dash, exception):
    from nullion.research_dates import regular_open_days

    hours = space.join(["Saturday", f"10:30{space}a.m.{dash}5:30{space}p.m.", "Sunday", f"10:00{dash}16:00"])
    assert regular_open_days(hours + (" except holidays" if exception else "")) == (
        set() if exception else {5, 6})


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


@given(st.sampled_from(["Open daily, 10 am–5:30 pm", "Open daily, 10 am-5:30 pm"]),
       st.sampled_from(["", ".", ". Closed on Wednesday.", " except holidays"]))
def test_daily_hours_accept_a_sentence_boundary_but_not_unresolved_exceptions(hours, suffix):
    from nullion.research_dates import regular_open_days

    assert regular_open_days(hours + suffix) == (set(range(7)) if suffix in ("", ".") else set())


@settings(deadline=None)
@given(st.sampled_from(["earliest_first", "newest_first"]), st.booleans(),
       st.sampled_from(["no_date", "one_schedule", "several", "ordered"]),
       st.sampled_from(["夜の展示", "Recomendación", "ندوة"]))
def test_summary_never_becomes_a_date_or_publishes_a_page(order, separate, schedule, label):
    from nullion.request_outcomes import apply_scope

    summary = {"id": "why", "label": label, "presentation": "synthesis", "order_by_date": order}
    dates = [{"id": f"day{i}", "label": f"時期{i}", "role": "required_for_inclusion",
              "request_excerpt": "週末", "date_window": {"match": "schedule",
                  "start": "2026-12-19", "end": "2026-12-20"}}
             for i in range({"no_date": 0, "one_schedule": 1, "several": 2, "ordered": 1}[schedule])]
    if schedule == "ordered":
        dates[0]["order_by_date"] = "newest_first"
    plan = {"fields": dates, "allow_alternative_items": True}
    if separate:
        plan["answer"] = summary
    else:
        plan["fields"] = [summary, *dates]
    args = {"capabilities": ["web"], "required_outcomes": [
        {"id": "entries", "kind": "fact", "description": label, "itemized": plan}]}
    request = f"{label} 週末"
    original = deepcopy(args)
    saved = apply_scope({}, args, [], user_message=request)["entries"]
    assert args == original
    goal = saved["itemized"]
    explanation, *slots = goal["fields"]
    assert not explanation.get("order_by_date") and cited_statement_field(goal, explanation)
    assert all(f.get("qualifies_item") and f["required"] for f in slots)
    assert [s["order_by_date"] for s in slots if s.get("order_by_date")] == (
        ["newest_first"] if schedule == "ordered" else [order] if schedule == "one_schedule" else [])
    url = "https://catalog.test/series"
    page = {"url": url, "document_title": "光集", "atomic_text_capture": True,
            "text": "全件表示\n" + ("営業時間を確認する\n" * 40) + "上映: 光集\n"}
    read = ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [page],
        "pages": [{"status": "completed", "read_kind": "text", "page_url": url}]})
    pub = PublicationEvidence()
    title = register_field_reference(read, "/documents/0/document_title", "光集", publication=pub)
    proof = register_field_reference(read, "/documents/0/text", page["text"], publication=pub)
    message = f"{label} · 光集の上映。"
    row = {"outcome": "entries", "title": {"evidence_ref": title}, "fields": [
        {"id": "why", "publication_status": "supported", "statement": message, "evidence": {"evidence_ref": proof}}]}
    item, = _project_itemized_research([row], {"entries": saved}, {"read": read}, publication=pub)
    visible = render_research_items((item.presentation,))
    assert message in visible and "全件表示" not in visible and "営業時間を確認する" not in visible



@settings(deadline=None)
@given(st.sampled_from(["Présentation", "上映会", "عرض"]), st.integers(0, 1),
       st.sampled_from(["newest_first", "earliest_first"]), st.booleans())
def test_body_and_link_titles_keep_exact_card_time_and_order(title, chosen, direction, conflict):
    from datetime import date, datetime
    from types import SimpleNamespace
    from nullion.research_presentation import ResearchItemField
    from nullion.request_outcomes import _chronological_items

    url = "https://example.test/day"
    rows = [f"{title}\n2026-12-16 {hour}:00" for hour in (18, 21)]
    if conflict:
        rows[chosen] += "\n2026-12-16 23:00"
    body = "\n".join(rows)
    links = [{"url": url + "/detail", "text": title, "listing_content_link": True, "listing_model_item": True,
              "listing_spans": {"text": [body.index(row), body.index(row) + len(row)]}} for row in rows]
    page = {"atomic_text_capture": True, "url": url, "text": body, "links": links}
    native = {"r": ToolResult("r", "browser_read_pages", "completed", {"documents": [page]})}
    pub = PublicationEvidence()
    fields = []
    for i in (1, 0):
        ptr = f"/documents/0/links/{i}/text"
        scope = ("linked_listing", "r", ptr)
        anchor = {"invocation_id": "r", "value": title, "json_pointer": ptr}
        schedule = pub.item_schedules(anchor, url, native)
        body_anchor = dict(anchor, json_pointer="/documents/0/text", offset=body.index(rows[i]))
        assert pub.item_schedules(body_anchor, url, native, scope=scope) == schedule
        wrong = ("linked_listing", "r", f"/documents/0/links/{1-i}/text")
        assert pub.item_schedules(body_anchor, url, native, scope=wrong) is None
        expected = [18 + 3 * i, 23] if conflict and chosen == i else [18 + 3 * i]
        assert schedule[0] == tuple(datetime(2026, 12, 16, h) for h in expected)
        fields.append(ResearchItemField(title, "fact", schedule[1][1], occurrence=schedule[0][0].isoformat(),
                                        source_day=date(2026, 12, 16)))
    rows = [SimpleNamespace(presentation=SimpleNamespace(fields=(f,))) for f in fields]
    plan = {"allow_alternative_items": True, "fields": [{"kind": "fact", "order_by_date": direction}]}
    ordered = _chronological_items(rows, {"options": {"itemized": plan}})
    assert list(ordered) == (rows[::-1] if direction == "earliest_first" else rows)


@given(st.sampled_from(["newest_first", "earliest_first"]), st.booleans(), st.integers(1, 50), st.booleans())
def test_missing_sort_value_never_publishes_the_source_node(direction, partial, repeats, quoted):
    from nullion.research_presentation import ResearchItemField
    from nullion.request_outcomes import _project_captured_fact

    slot = ResearchItemField("時間", "fact", None)
    claim = {"evidence": {"evidence_ref": "node-id"}, "publication_status": "partial" if partial else "supported"}
    raw = "メニュー\n案内\n" * repeats
    if quoted:
        claim["evidence"]["quote"] = raw
    assert _project_captured_fact(slot, {"order_by_date": direction}, claim, raw, "https://guide.test") == slot
    window = {"match": "schedule", "start": "2026-12-15", "end": "2026-12-18"}
    assert _project_captured_fact(slot, {"date_window": window}, claim, raw, "https://guide.test") == slot



@settings(deadline=None)
@given(st.sampled_from(("上映", "Exposición", "معرض")), st.booleans(), st.booleans(), st.booleans())
def test_card_owns_its_time_under_a_common_date(name, reversed_order, observed, conflict):
    from datetime import datetime

    url = "https://test.example/day"
    rows = [f"{name}\n18:00", f"{name}\n21:00"]
    if conflict:
        rows[1] += "\n22:00"
    if reversed_order:
        rows.reverse()
    body = "2026-12-16\n" + "\n".join(rows)
    observed_text = "予定\n" + body
    links = [{"url": url + "/book", "text": name, "listing_content_link": True, "listing_model_item": True,
              "listing_spans": {key: [text.index(row), text.index(row) + len(row)]
                                for key, text in [("text", body), ("observed_text", observed_text)]}} for row in rows]
    page = {"atomic_text_capture": True, "url": url, "text": body, "observed_text": observed_text, "links": links}
    native = {"r": ToolResult("r", "browser_read_pages", "completed", {"documents": [page]})}
    publication = PublicationEvidence()
    for i, row in enumerate(rows):
        ptr = f"/documents/0/links/{i}/text"
        link = {"json_pointer": ptr, "invocation_id": "r", "value": name}
        key = "observed_text" if observed else "text"
        quote = dict(link, offset=page[key].index(row), json_pointer=f"/documents/0/{key}")
        schedule = publication.item_schedules(link, url, native)
        assert publication.item_schedules(quote, url, native, scope=("linked_listing", "r", ptr)) == schedule
        assert schedule[0] == tuple(datetime(2026, 12, 16, int(t[:2])) for t in row.splitlines()[1:])


@settings(deadline=None)
@given(st.sampled_from(("上映", "Exposición", "معرض")), st.booleans())
def test_quote_of_day_does_not_erase_the_same_cards_start(name, reverse):
    from nullion.request_outcomes import _merge_reviewed_items
    url = "https://example.test/calendar"
    day = "2026-12-16"
    rows = [f"{name}\n{day} {t}:00" for t in (18, 21)]
    body = "\n".join(rows)
    links = [{"url": url + "/detail", "text": name, "listing_content_link": True, "listing_model_item": True,
              "listing_spans": {"text": [body.index(row), body.index(row) + len(row)]}} for row in rows]
    page = {"url": url, "atomic_text_capture": True, "text": body, "links": links}
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "pages": [{"page_url": url, "read_kind": "text", "status": "completed"}],
        "documents": [page]})
    pub = PublicationEvidence()
    plan = {"s": {"itemized": {"minimum": 2, "fields": [{"id": "d", "kind": "fact", "required": True,
        "label": "時", "date_window": {"start": day, "end": day, "match": "schedule"}}]}}}
    claims = []
    for i, row in enumerate(rows):
        label = register_excerpt_reference(read, f"/documents/0/links/{i}/text", 0, name, publication=pub)
        date_ref = register_excerpt_reference(read, "/documents/0/text", body.index(row), row, publication=pub)
        claims.append({"outcome": "s", "title": {"evidence_ref": label}, "fields": [
            {"id": "d", "publication_status": "supported", "evidence": {"evidence_ref": date_ref, "quote": day}}]})
    items = _project_itemized_research(claims[::-1] if reverse else claims, plan, {"r": read}, publication=pub)
    kept = _merge_reviewed_items((), items, plan)
    assert {x.presentation.fields[0].occurrence for x in kept} == {f"{day}T18:00", f"{day}T21:00"}


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(["上映甲", "Espectáculo", "عرض"]))
def test_schedule_respects_heading_clock_ownership_and_complete_card(previous, clock_first, title):
    from datetime import date
    from nullion.research_dates import listing_start

    old = "2026-12-16\n第1回\n18:00\n"
    heading = "2026-12-17\n" if not previous else ""
    own = "" if previous else "21:00\n"
    body = old + heading + (own if clock_first else "") + title + "\n詳細\n" + ("" if clock_first else own)
    link = {"text":title, "url":"https://example.test/2",
            "listing_spans":{"text":[body.index(title), len(body)]}}
    prior = {"text":"第1回", "url":"https://example.test/1",
             "listing_spans":{"text":[old.index("第1回"), len(old)]}}
    page = {"text":body,"links":[prior,link],"atomic_text_capture":True}
    times = PublicationEvidence().listing_times(page, title, link=link)
    if previous:
        assert not times
    else:
        when, = times
        assert when[0] == date(2026, 12, 17) and listing_start(when[1]).hour == 21


@settings(deadline=None)
@given(st.sampled_from(["sí", "一", "ए"]), st.sampled_from(["supported", "partial"]), st.booleans(),
       st.sampled_from(["body", "specific", "statement", "wrapped", "other_item", "adjacent", "section"]))
def test_typed_publication_retains_narrow_evidence_without_leaking_document(title, status, synthesis, mode):
    url = "https://a.test/1"
    fact = "11 Cedar Avenue"
    body = fact + "\n" + ("ページ一覧\n" * 90 if mode not in {"wrapped","other_item","adjacent","section"} else "2階")
    page = {"url":url,"document_title":title,"text":body,"atomic_text_capture":True}
    if mode in {"section", "adjacent"}:
        page["section_records"] = [{"title":"商品", "detail":"2階" if mode=="section" else "別売",
                                    "url": "https://a.test/products"}]
    if mode=="other_item":
        page["links"]=[{"text":"2階","url":"https://a.test/2","listing_content_link":True}]
    read = ToolResult("r","browser_read_pages","completed",{
        "result_kind":"browser_page_collection","documents":[page],
        "pages":[{"status":"completed","read_kind":"text","page_url":url}]})
    pub=PublicationEvidence()
    heading=register_field_reference(read,"/documents/0/document_title",title,publication=pub)
    proof=register_field_reference(read,"/documents/0/text",body,publication=pub)
    plan={"items":{"required":True,"status":"pending","itemized":{"minimum":1,"allow_alternative_items":True,
        "fields":[{"id":"f","kind":"fact","label":"詳細","required":True,
             **({"presentation":"synthesis"} if synthesis else {})}]}}}
    claim={"id":"f","publication_status":status,"evidence":{"evidence_ref":proof}}
    if mode=="specific":
        claim["evidence"]["quote"]=fact
    if mode=="statement":
        claim["statement"]="説明付きの要約"
    items=_project_itemized_research([{"outcome":"items","title":{"evidence_ref":heading},"fields":[claim]}],
                                     plan,{"r":read},publication=pub)
    text=render_research_items(tuple(row.presentation for row in items))
    assert "ページ一覧" not in text
    if mode=="statement":
        assert "説明付きの要約" in text
    elif mode=="specific" or (mode in {"wrapped", "adjacent"} and not synthesis):
        assert fact in text
    if mode in {"other_item", "section"}:
        assert "2階" not in text


@settings(deadline=None)
@given(st.sampled_from(["URL", "صفحة", "案内"]), st.sampled_from(["web", "mobile"]))
def test_supplied_document_identity_uses_known_heading_not_page_body(label, prefix):
    url=f"https://{prefix}.test/path"
    page={"url":url,"document_title":label,"text":"A single-line page with unrelated content."}
    read=ToolResult("r","browser_read_pages","completed",{"result_kind":"browser_page_collection",
          "documents":[page],"pages":[{"page_url":url,"status":"completed","read_kind":"text"}]})
    pub=PublicationEvidence()
    heading=register_field_reference(read,"/documents/0/document_title",label,publication=pub)
    text=register_field_reference(read,"/documents/0/text",page["text"],publication=pub)
    target, issue=pub.resolve({"evidence_ref":text},{"r":read},item_title=True,page_identity=True)
    chosen, _=pub.resolve({"evidence_ref":heading},{"r":read},item_title=True,page_identity=True)
    assert not issue and chosen and target==chosen


@settings(deadline=None)
@given(st.sampled_from(["publisher", "structured", "rendered", "collection"]), st.booleans(),
       st.sampled_from(["heading", "en cours", "شاشة"]), st.sampled_from(["body", "quote", "statement"]))
def test_page_and_partial_window_never_replace_the_value(kind, truncated, title, selection):
    url = "https://calendar.test/now"
    excerpt = "9 West Street"
    window = f"{title}\n{excerpt}\n" + ("全日程の一覧 · " * 130)
    body = ("頁 1\n" + window + "次の頁\n") if truncated else window
    page = {"url": url, "document_title": title, "text": body, "atomic_text_capture": True}
    base = "/documents/0"
    if kind == "publisher":
        page["captured_subject_id"] = "id-91"
    elif kind == "structured":
        page["structured_metadata"] = [{"label": "Event date", "value": "2026-12-16"}]
    if kind == "rendered":
        base = ""
        read = ToolResult("r", "browser_extract_text", "completed", {
            "result_kind": "browser_rendered_text", "page_url": url, "text": body,
            "document_title": title, "length": len(body), "selector": "main",
            "heading_coverage": {"scope_found": True}, "record": {"selector": "main", "url": url, "text": body}})
    else:
        read = ToolResult("r", "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection", "documents": [page],
            "pages": [{"page_url": url, "status": "completed", "read_kind": "text"}]})
    pub = PublicationEvidence()
    proof = register_excerpt_reference(read, base + "/text", body.index(window), window, publication=pub)
    heading = register_field_reference(read, base + "/document_title", title, publication=pub)
    assert heading and proof
    evidence = {"evidence_ref": proof}
    if selection == "quote":
        evidence["quote"] = excerpt
    claim = {"id": "f", "publication_status": "supported", "evidence": evidence}
    if selection == "statement":
        claim["statement"] = "短い案内"
    plan = {"it": {"itemized": {"fields": [{"id": "f", "kind": "fact", "label": "表示", "required": True,
                                              "presentation": "synthesis"}]}}}
    row, = _project_itemized_research(
        [{"outcome": "it", "title": {"evidence_ref": heading}, "fields": [claim]}], plan,
        {"r": read}, publication=pub)
    shown = render_research_items((row.presentation,))
    assert title in shown and "全日程" not in shown
    if selection == "quote":
        assert excerpt in shown
    if selection == "statement":
        assert "短い案内" in shown


@settings(deadline=None)
@given(st.sampled_from(["水曜日", "At the club", "La Soirée"]), st.sampled_from([" ", "\u202f"]))
def test_clock_from_the_selected_showing_does_not_inherit_a_sibling_time(title, separator):
    from nullion.research_dates import schedule_start

    start = f"Wednesday, December 16, 2026\n7:00{separator}PM"
    body = f"{title}\n{start}  8:30{separator}PM\n{title}"
    read = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection",
        "documents": [{"url":"https://event.test/s", "document_title":title, "text":body,
                       "atomic_text_capture":True}]})
    pub = PublicationEvidence()
    proof = register_excerpt_reference(read, "/documents/0/text", 0, body, publication=pub)
    anchor, _ = pub.read({"evidence_ref": proof, "quote": start}, {"r": read})
    assert schedule_start(anchor["value"]).strftime("%Y-%m-%d %H:%M") == "2026-12-16 19:00"


@settings(deadline=None)
@given(st.sampled_from([("sábado", 5), ("domingo", 6), ("الأحد", 6), ("日曜日", 6), ("Montag", 0)]),
       st.sampled_from(["10–17 h", "10:00–17:00", "10–21 h"]), st.booleans())
def test_opening_hours_use_complete_localized_rows_and_exact_day(day, hours, match):
    from datetime import date, timedelta
    from nullion.research_dates import regular_open_days
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    name, weekday = day
    quote = f"{name} {hours}"
    assert regular_open_days(quote) == {weekday}
    assert not regular_open_days(quote + " miércoles Cerrado")
    assert not regular_open_days(f"miércoles Cerrado {quote}")
    assert not regular_open_days(quote + " (excepté jours fériés)")
    target = (date(2026, 12, 14) + timedelta(days=weekday + int(not match))).isoformat()
    definition = {"kind": "fact", "date_window": {"start": target, "end": target, "match": "opening_hours"}}
    field = _project_captured_fact(ResearchItemField("営業", "fact", None), definition,
                                   {"publication_status": "supported"}, quote, "https://show.test/hours")
    assert field.value == (quote if match else None)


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


@settings(deadline=None, max_examples=18)
@given(st.booleans(), st.sampled_from(["桜", "橙", "Café"]), st.booleans())
def test_record_refs_remain_scoped_through_writer_schema(reverse, name, hidden):
    from types import SimpleNamespace
    from nullion.retained_work_context import _compact_browser_listings, _displayed_listing_candidate
    from nullion.llama_research_writer import _publication_tool_with_slots, _slot_adapter
    from nullion.request_outcomes import research_answer_definition
    guide = "https://guide.test/list"
    rows = [{"title": name, "source_page_url": guide, "date_time": f"2026-05-0{i}",
             "url": f"https://guide.test/{i}"} for i in (1, 2)]
    result = ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "items": rows[::-1] if reverse else rows,
        "pages": [{"status": "completed", "page_url": guide, "read_kind": "items", "atomic_item_capture": True}]})
    pub = PublicationEvidence()
    packet = _compact_browser_listings(result, 6000, publication=pub)
    a, b = packet["listing_headlines"]
    title, own, sibling = a["title_evidence_ref"], a["date_time_evidence_ref"], b["date_time_evidence_ref"]
    pub.admit([title, sibling] if hidden else packet)
    refs = pub.record_fields(title, [own, sibling, own])
    assert refs == (() if hidden else (own,))
    candidate = _displayed_listing_candidate(a, guide, pub)
    assert candidate.get("record_refs", ()) == refs
    outcome = {"a": {"kind": "fact", "itemized": {"allow_alternative_items": True,
        "fields": [{"id": "day", "kind": "fact", "event": "opening", "order_by_date": "newest_first"}]}}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcome))
    offered = _publication_tool_with_slots(tool, {"a": _slot_adapter(("day",))}, {title: candidate}, {}, outcome)
    validator = Draft202012Validator(offered["input_schema"]["properties"]["items"]["items"])
    for ref in (own, sibling, None):
        field = {"status": "supported", "evidence": {"evidence_ref": ref}} if ref else {"status": "missing"}
        for identity in ({"candidate_id": title}, {"title": {"evidence_ref": title}}):
            item = {**identity, "fields": {"day": field}}
            assert validator.is_valid(item) == (ref is None or ref in refs), list(validator.iter_errors(item))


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
        update = {} if value == "empty" else {"follow_up": menu if value == "menu" else value}
        if expected != "user_opt_out" and update:
            expected = update["follow_up"]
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
    assert layout.get("follow_up") == expected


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


@settings(deadline=None, max_examples=24)
@given(st.sampled_from(['夜の展示', 'Sesión de música', 'سهرة']), st.booleans(), st.booleans(),
       st.integers(7200, 9000), st.booleans(), st.booleans())
def test_schedule_cards_survive_partial_extraction_and_prose(name, sections, schedule, limit, shared, heading):
    import json
    from nullion.retained_work_context import research_document_context

    url = 'https://calendar.test/'
    first = '第一部'
    doc = {'url': url, 'document_title': 'Agenda', 'atomic_text_capture': True,
           'text': f'2026-12-16\n19:30\n{first}\nGalería\n22:00\n{name}\nSala',
           'links': [{'url': url + 'one', 'text': first, 'listing_content_link': True, 'listing_model_item': True},
                     {'url': url + ('one' if shared else 'two'), 'text': name,
                      'listing_content_link': True, 'listing_heading_link': heading},
                     {'url': url + 'hall', 'text': 'Sala', 'listing_content_link': True, 'listing_heading_link': True}],
           'listing_extraction': {'status': 'completed', 'matched_links': 1}}
    if sections:
        doc['section_records'] = [{'title': first, 'url': url + 'one', 'detail': 'Galería',
                                   'listing_link_indices': [0]}]
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [doc], 'pages': [{'page_url': url, 'read_kind': 'text', 'status': 'completed'}]})
    metrics, candidates = {}, {}
    result = research_document_context([read], lambda _: True, include_inspected_text=True,
        prefer_table_records=True, include_schedule=schedule, publication=PublicationEvidence(),
        max_chars=limit, prose_urls=() if sections else (url,), diagnostics=metrics,
        displayed_candidate_titles=candidates)
    body = result['content'][0]['text']
    assert len(body) <= limit
    view = json.loads(body.splitlines()[-2])[0]['documents'][0]
    cards = {c['text']: c for c in view.get('linked_listing_records', [])}
    assert 'Sala' not in cards
    assert (name in cards) == schedule
    if schedule:
        assert cards[name]['listed_schedule'] == '2026-12-16 · 22:00'
        assert candidates[cards[name]['record_evidence_ref']]['quote'] == name
        assert metrics['projected_scheduled_records'] == 2


@given(st.sampled_from(['乙', 'Dos', 'ثاني']), st.booleans())
def test_parallel_events_sharing_a_ticket_link_and_time_are_distinct(second, reverse):
    from nullion.source_context_projection import browser_listing_candidates
    names = ['甲', second]
    if reverse:
        names.reverse()
    doc = {'url': 'https://events.test/', 'atomic_text_capture': True,
           'text': '2026-12-16\n' + '\n'.join(f'22:00\n{name}' for name in names),
           'links': [{'url': 'https://events.test/ticket', 'text': name, 'listing_content_link': True}
                     for name in names]}
    cards = browser_listing_candidates(doc, include_link_leads=True, publication=PublicationEvidence(),
                                       include_schedule=True)
    assert [card.label for card in cards] == names
    assert all(card.schedule == '2026-12-16 · 22:00' for card in cards)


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
@given(st.sampled_from([
    ('este fin de semana', 'con enlaces oficiales', 'sábado 10–17 h'),
    ('今週末', '公式リンク付き', '日曜日 10:00–17:00'),
    ('نهاية الأسبوع', 'مع روابط رسمية', 'الأحد 10:00–17:00'),
]), st.booleans(), st.booleans(), st.booleans())
def test_visit_hours_and_showings_keep_separate_link_requirements(words, event, preferred, initial):
    from nullion.request_outcomes import apply_scope, _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    weekend, links, hours = words
    request = f'{weekend} {links} 子ども向け優先'
    match = 'schedule' if event else 'opening_hours'
    window = {'start': '2026-12-19', 'end': '2026-12-20', 'match': match}
    timing = {'id': 'when', 'label': '時間', 'event': 'schedule', 'mode': 'window',
              'request_excerpt': weekend, 'date_window': window, 'role': 'required_for_inclusion', 'precision': 'day'}
    link = {'id': 'url', 'label': '案内', 'kind': 'source_link', 'request_excerpt': links,
            'link_authority': 'publisher' if preferred else 'item_page',
            'role': 'optional_if_available' if preferred else 'explicitly_requested_link'}
    preference = {'id': 'audience', 'label': '対象', 'role': 'optional_if_available',
                  'request_excerpt': '子ども向け優先'}
    plan = {'allow_alternative_items': True, 'answer': {'id': 'name', 'label': '施設'},
            'timing': [timing], 'fields': [preference, link]}
    args = {'capabilities': ['web'], 'required_outcomes': [{'id': 'x', 'description': '一覧', 'required': True, 'itemized': plan}]}
    schema = _foreground_scope_definition({'input_schema': _SCOPE_REQUEST_TOOL_SPEC.input_schema},
                                          initial=initial)['input_schema']
    validator = Draft202012Validator(schema)
    assert validator.is_valid(args)
    assert 'match=opening_hours' in schema['properties']['required_outcomes']['items']['properties'][
        'itemized']['properties']['timing']['description']
    missing = deepcopy(args)
    del missing['required_outcomes'][0]['itemized']['fields'][-1]['request_excerpt']
    assert validator.is_valid(missing) is preferred
    saved = apply_scope({}, args, [], user_message=request)
    _, when, audience, destination = saved['x']['itemized']['fields']
    assert audience['id'] == 'audience' and not audience['required'] and not audience.get('qualifies_item')
    assert when['date_window'] == window and when['required'] and when['qualifies_item']
    assert destination['required'] is not preferred and not destination.get('qualifies_item')
    assert destination.get('lookup_request_excerpt') == (links if preferred else None)
    assert apply_scope(saved, args, [], user_message=request) == saved
    stored = {'required_outcomes': [{**args['required_outcomes'][0], 'itemized': saved['x']['itemized']}]}
    assert apply_scope(saved, stored, [], user_message=request) == saved
    invalid = apply_scope({}, args, [], user_message=weekend)['x']['itemized']['fields'][-1]
    assert invalid['required'] is not preferred and not invalid.get('lookup_preference')
    projected = _project_captured_fact(ResearchItemField('時間', 'fact', None), when,
        {'publication_status': 'supported', 'evidence': {'quote': hours}}, hours, 'https://venue.test/')
    assert projected.confirmed is not event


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
@given(st.sampled_from([('今日', '開始時刻'), ('hoy', 'horarios'), ('اليوم', 'الساعة')]),
       st.sampled_from(['absent', 'implicit', 'invented', 'duplicate', 'requested', 'bounded']),
       st.sampled_from(['optional_if_available', 'requested_fact', 'required_for_inclusion']))
def test_calendar_precision_survives_replanning(words, mode, role):
    from nullion.request_outcomes import apply_scope, _project_captured_fact
    from nullion.research_presentation import ResearchItemField, ResearchItem, render_research_items

    day, clock = words
    text = f'◯ {day}' + (f' {clock}' if mode == 'requested' else '')
    window = dict(start='2026-12-17', end='2026-12-17', match='schedule')
    if mode == 'bounded':
        window.update(start_time='18:00', timezone='America/New_York')
    detail = dict(id='c', label=clock, role='requested_fact', timing_ref='d')
    if mode != 'implicit':
        detail['request_excerpt'] = day if mode == 'duplicate' else clock
    plan = dict(allow_alternative_items=True, answer=dict(id='a', label='◯', presentation='item_identity'),
                timing=[dict(id='d', label='開催日', event='schedule', mode='window', date_window=window,
                             request_excerpt=day, role=role, precision='time' if mode in ('requested', 'bounded') else 'day')],
                fields=[] if mode in ('absent', 'bounded') else [detail])
    args = dict(capabilities=['web'], required_outcomes=[dict(id='x', description='◯', itemized=plan)])
    state = apply_scope({}, args, [], user_message=text)
    spec, = [f for f in state['x']['itemized']['fields'] if f.get('date_window')]
    from nullion.research_item_review import _FieldReview
    status = _FieldReview.assess(dict(fields=[spec]), [ResearchItemField(day, 'fact', None)], None).status
    assert bool(status.missing_eligibility) == (role == 'required_for_inclusion')
    assert spec['required'] == (role != 'optional_if_available')
    assert bool(spec.get('qualifies_item')) == (role == 'required_for_inclusion')
    only_day = mode not in ('requested', 'bounded')
    assert bool(spec.get('day_only')) == only_day
    assert apply_scope(state, args, [], user_message=text) == state
    assert apply_scope({}, dict(required_outcomes=[dict(id='x', description='◯', itemized=state['x']['itemized'])]), []) == state
    url = 'https://example.org/day'
    slot = ResearchItemField(day, 'fact', None)
    def project(value):
        return _project_captured_fact(slot, spec, dict(publication_status='supported', evidence={'quote': value}), value, url)
    assert not project('2026-12-18').confirmed
    assert not project('Dec 17').confirmed
    assert project('Dec 17').year_missing == only_day
    field = project('2026-12-17')
    assert field.confirmed == (mode != 'bounded')
    if only_day:
        reply = render_research_items((ResearchItem('◯', url, (field,), ''),))
        assert '2026-12-17' in reply and 'Start time not listed' not in reply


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


@settings(deadline=None, max_examples=40)
@given(st.sampled_from(['展示会', 'Le jardin', 'معرض']), st.sampled_from(['\n', '\r\n']),
       st.sampled_from(['', '2026-12-18\n', 'Friday\n', 'Tomorrow\n', 'In 2 days\n', '2日後\n', 'Dec 18\n', '\n']),
       st.booleans())
def test_day_only_body_rows_respect_calendar_boundaries(title, newline, boundary, credit):
    from datetime import date
    url = 'https://venue.test/dates'
    row = title + (' 2026\n作者' if credit else '') + '\n12:00 PM'
    body = ('Thursday, December 17, 2026\n先行 2026\n人名\n10:00 AM\n3D\n+19 more\n'
            + boundary + '作品 2026\n人名\n10:00 AM\n' + row + '\n2026-12-19\n作品 2026\n人名\n10:00 AM\n' + row).replace('\n', newline)
    doc = dict(url=url, atomic_text_capture=True, text=body, links=[])
    native = {'r': ToolResult('r', 'browser_read_pages', 'completed', {'documents': [doc]})}
    pub = PublicationEvidence()
    anchor = dict(invocation_id='r', json_pointer='/documents/0/text', offset=body.index(title), value=title)
    expected = {'': date(2026, 12, 17), '2026-12-18\n': date(2026, 12, 18)}.get(boundary)
    assert pub.listing_day(anchor, url, native) == expected
    assert pub.listing_day(dict(anchor, offset=body.rindex(title)), url, native) == date(2026, 12, 19)
    assert pub.listing_day(anchor, url + '/other', native) is None
    assert pub.listing_day(dict(anchor, offset=anchor['offset'] + 1), url, native) is None


@given(st.sampled_from(['Tomorrow', 'Friday', '明日', '']), st.sampled_from(['展示会', 'Film B']))
@settings(deadline=None)
def test_calendar_does_not_cross_sections_for_row_support(boundary, title):
    from nullion.research_dates import listing_line_index, listing_calendar_day
    body = f'2026-12-17\nA 2026\n{title}\n12:00 PM\n{boundary}\n2026-12-17\nB 2026\n人名\n11:00 AM'
    assert listing_calendar_day(listing_line_index(body), body.index('A'), 'A') is None


@given(st.sampled_from(['T', ' ', '+']), st.integers(0, 23), st.integers(0, 59), st.booleans())
def test_listing_ticket_clock_precision(separator, hour, minute, padded):
    from datetime import datetime
    from nullion.research_dates import _linked_timestamp
    clock = f'{hour:02}:{minute:02}' if padded else f'{hour}:{minute}'
    assert _linked_timestamp(f'2026-12-17{separator}{clock}') == datetime(2026, 12, 17, hour, minute)


@settings(deadline=None, max_examples=30)
@given(st.sampled_from(['Today','Hoy','Heute']), st.booleans(), st.booleans(), st.booleans())
def test_page_date_uses_explicit_shared_scope_only(label, shared, foreign, active):
    day = label + ('\n17' if active else '\n18')
    docs = [dict(url='https://venue.test/'+k, text=day+'\n展示会', atomic_text_capture=True,
                 links=[dict(text='展示会', url='https://venue.test/event',listing_content_link=True,
                             **({'selected_tab':day} if shared and k == ('y' if foreign else 'x') else {}),
                             listing_spans={'text':[len(day)+1,len(day)+4]})]) for k in ('x','y')]
    read=ToolResult('r','browser_read_pages','completed',{'result_kind':'browser_page_collection','documents':docs})
    pub=PublicationEvidence()
    name=register_excerpt_reference(read,'/documents/0/links/0/text',0,'展示会',publication=pub)
    block=register_excerpt_reference(read,f'/documents/{int(foreign)}/text',0,docs[0]['text'],publication=pub)
    claim=dict(id='d', publication_status='supported', evidence=dict(evidence_ref=block, quote=day))
    spec=dict(id='d', label='日', kind='fact', required=True, qualifies_item=True, day_only=True,
              date_window=dict(start='2026-12-17',end='2026-12-17',match='schedule'))
    row=dict(outcome='x', title=dict(evidence_ref=name),fields=[claim])
    item,=_project_itemized_research([row],{'x':{'itemized':dict(fields=[spec])}},{'r':read},
                                      publication=pub, request_day='2026-12-17')
    assert item.presentation.fields[0].confirmed == (shared and not foreign and active)


@given(st.booleans(), st.sampled_from(['source_link','listed_link','read_coverage']))
def test_outcome_requirement_ignores_excerpt_presence(required, kind):
    from nullion.request_outcomes import apply_scope
    args = dict(required_outcomes=[dict(id='a', description='候補', itemized=dict(
        fields=[dict(id='f',label='日',required=False)], allow_alternative_items=True)),
        dict(id='b', description='参照', kind=kind, required=required)])
    out=apply_scope({}, args, [], user_message='候補')
    assert out['b']['required'] is required
    assert apply_scope(out, args, [], user_message='1') == out


@given(st.binary(min_size=8, max_size=8), st.sampled_from(['{}', '[{}]', '[[{}]]']))
def test_field_statements_leave_citations_to_renderer(token, wrapper):
    from nullion.request_outcomes import _project_captured_fact
    from nullion.research_presentation import ResearchItemField

    statement = "劇場 " + wrapper.format("E" + token.hex())
    field = _project_captured_fact(ResearchItemField('展示', 'fact', None), dict(presentation='synthesis'),
                                   dict(statement=statement), '劇場', 'https://venue.test/')
    assert field.statement == '劇場'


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


@settings(deadline=None)
@given(st.sampled_from(['上映会', 'Film B', '展示']), st.booleans())
def test_calendar_ownership_is_independent_of_optional_writer_citation(title, duplicate):
    from nullion.request_outcomes import _project_itemized_research, register_excerpt_reference
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.tools import ToolResult

    body = f'2026-12-17\n先行 2026\n人名\n11:00 AM\n{title} 2026\n人名\n12:00 PM'
    if duplicate:
        body += f'\n2026-12-18\n{title} 2026\n人名\n10:00 AM'
    doc = dict(url='https://example.test/calendar', atomic_text_capture=True, text=body, links=[], document_title='会場')
    read = ToolResult('r', 'browser_read_pages', 'completed', dict(result_kind='browser_page_collection', documents=[doc]))
    pub = PublicationEvidence()
    name = register_excerpt_reference(read, '/documents/0/text', body.index(title), title, publication=pub)
    block = register_excerpt_reference(read, '/documents/0/text', 0, body, publication=pub)
    spec = dict(id='d', label='日', kind='fact', required=True, qualifies_item=True, day_only=True,
                date_window=dict(start='2026-12-17', end='2026-12-17', match='schedule'))
    claim = dict(id='d', publication_status='supported', evidence=dict(evidence_ref=block, quote='2026-12-17'))
    heading = register_excerpt_reference(read, '/documents/0/document_title', 0, '会場', publication=pub)
    venue = dict(id='v', label='場所', required=True, kind='fact', source_scope='schedule_venue')
    venue_claim = dict(id='v', publication_status='supported', evidence=dict(evidence_ref=heading, quote='会場'))
    for fields in ([venue_claim], [claim, venue_claim]):
        row = dict(outcome='x', title=dict(evidence_ref=name), fields=fields)
        item, = _project_itemized_research([row], {'x': dict(itemized=dict(allow_alternative_items=True, fields=[spec, venue]))},
                                            {'r': read}, publication=pub)
        assert item.presentation.fields[0].value == '2026-12-17'
        assert item.presentation.fields[1].value == '会場'


@given(st.booleans(), st.booleans(), st.booleans())
def test_schedule_heading_alone_cannot_prove_an_arbitrary_fact(same, scheduled, heading):
    from nullion.research_evidence_nodes import PublicationEvidence, RecordOwner

    owner = RecordOwner('https://example.test', ('sentence', 'r', '/documents/0/text', 10, 20),
                        dict(json_pointer='/documents/0/text'), 'p', None, scheduled)
    metadata = dict(scope=(), source=owner.source, capture_parent='p' if same else 'q')
    ref = dict(invocation_id='r', json_pointer='/documents/0/document_title' if heading else '/documents/0/text',
               offset=0, value='会場')
    got = PublicationEvidence().owns_record(owner, ref, metadata, {}, dict(kind='fact'), listed_url=None,
                                            assigned=False, authored=True, cited=False, requested=None, name='上映会')
    assert not got

    if not same:
        assert not PublicationEvidence().owns_record(
            owner, ref, metadata, {}, dict(kind='fact', source_scope='schedule_venue'),
            listed_url=None, assigned=False, authored=False, cited=True, requested=None, name='上映会')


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


@given(st.sampled_from(['舞台', 'Étoile', 'مسرح']), st.integers(2, 5), st.booleans(),
       st.sampled_from(['complete', 'footer', 'wrong_day', 'split']))
def test_repeated_table_title_shares_identity_without_borrowing_row_facts(name, count, different, mode):
    from nullion.research_evidence_nodes import RecordOwner

    url = 'https://arts.test/lineup'
    target = 'https://arts.test/event?day=2026-12-17'
    day = '2026-12-18' if mode == 'wrong_day' else '2026-12-17'
    body = day + '\n' + '\n'.join(f'{name}\n{i} €' for i in range(count)) + f'\n{name} II'
    links = [dict(url=target, text=name, table_row=str(i), table_cell='0') for i in range(count)]
    if different:
        links[-1]['url'] = 'https://arts.test/other'
    if mode != 'footer':
        for i in range(count):
            when = '2026-12-18' if i and mode == 'split' else '2026-12-17'
            links.append(dict(text='6:15 PM', url=f'https://arts.test/buy?at={when}+18:15', table_row=str(i)))
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': [dict(page_url=url, status='completed', read_kind='text')],
        'documents': [dict(url=url, links=links, text=body, atomic_text_capture=True)]})
    pub = PublicationEvidence()
    ref = register_excerpt_reference(read, '/documents/0/text', 0, body, publication=pub)
    pub.admit([ref])
    native = {'r': read}
    result, issue = pub.resolve(dict(evidence_ref=ref, quote=name, context='…'), native, item_title=True)
    assert result and not issue
    anchor, meta = result
    owner = RecordOwner(url, meta['scope'], anchor, meta['capture_parent'], None, True)
    for value in (day, '1 €'):
        reference, metadata = pub.read(dict(evidence_ref=ref, quote=value), native)
        definition = dict(day_only=True, date_window=dict(match='schedule')) if value == day else {}
        assert pub.owns_record(owner, reference, metadata, native, definition, listed_url=None,
                               assigned=False, authored=False, cited=True, requested=None, name=name) == (value == day and mode == 'complete' and not different)


@settings(deadline=None, max_examples=42)
@given(st.sampled_from(['舞台', 'Étoile', 'مسرح']), st.sampled_from([
    'ok', 'hidden', 'empty', 'other', 'conflict', 'malformed', 'weekday', 'year', 'neighbor', 'shared', 'shifted', 'other_title', 'variant', 'metadata']), st.booleans())
@example('Étoile', 'variant', False)
@example('舞台', 'metadata', True)
def test_displayed_calendar_connects_only_the_matching_item_and_day(title, case, reverse):
    from datetime import date

    pub = PublicationEvidence()
    url, target = 'https://arts.test/calendar', 'https://arts.test/event'
    cols = ['December 2026', 'Fri 17' if case == 'weekday' else 'Thu 17', 'Fri 18']
    row = [title, '' if case == 'empty' else '6:15 PM →', '']
    if reverse:
        cols[1:], row[1:] = reversed(cols[1:]), reversed(row[1:])
    first = '\t'.join(cols) + '\n' + ('bad\n' if case == 'malformed' else '')
    if case in ('variant', 'metadata'):
        row[0] += ' II' if case == 'variant' else ' 90′'
    body = first + '\t'.join(row)
    slot = 2 if reverse else 1
    links = [dict(text=title, url=target, table_row='1', table_cell='0'),
             dict(text='6:15 PM\n→', url=url+'/buy', table_row='1',
                  table_cell=str(3-slot if case == 'neighbor' else slot))]
    if case == 'conflict':
        links.append(dict(links[0], url=target+'/2'))
    if case == 'shifted':
        for link in links:
            link['table_row'] = '0'
    if case == 'other_title':
        links[0]['text'] = '別'
    if case == 'shared':
        links.append(dict(links[0], text='別', table_row='2'))
        body += '\n別\t\t'
    rendered = title + '\n90′' if case == 'metadata' else body
    doc = dict(url=url, text=rendered, atomic_text_capture=True, table_text=body,
               table_headers=[dict(offset=0, columns=cols)], links=links)
    read = ToolResult('r', 'browser_read_pages', 'completed', dict(result_kind='browser_page_collection',
        documents=[doc], pages=[dict(page_url=url, status='completed', read_kind='text')]))
    ref = register_excerpt_reference(read, '/documents/0/table_text', len(first), body[len(first):], publication=pub)
    pub.admit([] if case == 'hidden' else [ref])
    day = date(2025 if case == 'year' else 2026, 12, 17)
    result = pub.calendar_source(target + ('/2' if case == 'other' else ''), day, {'r': read})
    if case in ('ok', 'malformed', 'shifted', 'metadata'):
        assert result and result[0] == url and result[1]['invocation_id'] == 'r'
    else:
        assert result is None


@given(st.sampled_from(['舞台', 'Étoile', 'مسرح']), st.sampled_from(['text', 'observed_text']),
       st.integers(2, 5), st.booleans())
def test_repeated_title_without_links_keeps_identity_only(title, key, count, context):
    url = 'https://guide.test/choices'
    body = '\n'.join(f'{title} — {i} €' for i in range(count))
    doc = {'url': url, key: body, 'atomic_text_capture': True, 'text': body}
    read = ToolResult('r', 'browser_read_pages', 'completed', dict(result_kind='browser_page_collection',
        documents=[doc], pages=[dict(page_url=url, status='completed', read_kind='text')]))
    pub = PublicationEvidence()
    ref = register_excerpt_reference(read, '/documents/0/' + key, 0, body, publication=pub)
    pub.admit([ref])
    citation = dict(evidence_ref=ref, quote=title)
    if context:
        citation['context'] = '…'
    result, issue = pub.resolve(citation, {'r': read}, item_title=True)
    assert not issue and result[0]['value'] == title
    assert result[1]['scope'][0] == 'shared_title' and result[1]['scope'][-1] is None
    assert not result[1]['listed_url']
    assert not pub.read(citation, {'r': read})


@given(st.sampled_from(['舞台', 'Étoile', 'مسرح']), st.booleans(), st.booleans())
def test_shared_name_keeps_variants_separate_without_transferring_prices(name, reverse, linked):
    url = 'https://guide.test/events'
    labels = [name + ' II', name]
    sep = '\n' if linked else ' — '
    body = '京都劇場\n' + '\n'.join(f'{n}{sep}{i} €' for i, n in enumerate(labels * 3))
    links = [dict(text=n, url=f'{url}/{i % 2}', table_row=str(i)) for i, n in enumerate(labels * 3)]
    doc = dict(url=url, text=body, atomic_text_capture=True, links=links if linked else [],
               document_title='京都劇場 | 公演')
    read = ToolResult('r', 'browser_read_pages', 'completed', dict(result_kind='browser_page_collection',
        documents=[doc], pages=[dict(page_url=url, status='completed', read_kind='text')]))
    pub = PublicationEvidence()
    pointer = '/documents/0/text'
    offset = body.index(name, body.index('1 €'))
    refs = [register_excerpt_reference(read, pointer, start, body[start:], publication=pub)
            for start in (0, offset)]
    pub.admit(refs)
    plan = dict(minimum=2, allow_alternative_items=True, fields=[
        dict(id='id', kind='fact', label='作品', required=True, presentation='item_identity'),
        dict(id='venue', kind='fact', label='場所', required=False),
        dict(id='price', kind='fact', label='価格', required=False)])
    claims = [dict(outcome='x', title=dict(evidence_ref=ref, quote=label),
                   fields=[dict(id='venue', statement='京都劇場', publication_status='supported',
                                evidence=dict(evidence_ref=refs[0])),
                           dict(id='price', statement='0 €', publication_status='supported',
                                evidence=dict(evidence_ref=ref))]) for label in labels for ref in refs]
    items = _project_itemized_research(claims[::-1] if reverse else claims,
        {'x': dict(itemized=plan)}, {'r': read}, publication=pub)
    assert len(items) == 2 and {item.presentation.title for item in items} == set(labels)
    for item in items:
        assert item.presentation.fields[-2].statement == '京都劇場'
        price = item.presentation.fields[-1]
        assert not price.value and not price.statement


@settings(deadline=None)
@given(st.sampled_from(['東京', 'Αθήνα', 'القدس']), st.booleans(), st.booleans(), st.booleans())
def test_typed_column_cannot_inherit_sibling_cell(place, filled, reverse, whole):
    url = 'https://arts.test/catalog'
    columns = {'作品': '山水', '場所': place, '価格': '15 €' if filled else ''}
    if reverse:
        columns = dict(reversed(columns.items()))
    first = '\t'.join(columns) + '\n'
    row = '\t'.join(columns.values())
    doc = dict(url=url, text=first + row, table_text=first + row, atomic_text_capture=True,
               table_headers=[dict(offset=0, columns=list(columns))])
    read = ToolResult('r', 'browser_read_pages', 'completed', dict(result_kind='browser_page_collection',
        documents=[doc], pages=[dict(page_url=url, status='completed', read_kind='text')]))
    pub = PublicationEvidence()
    ref = register_excerpt_reference(read, '/documents/0/table_text', len(first), row, publication=pub)
    pub.admit([ref])
    plan = dict(minimum=1, fields=[dict(id=key, kind='fact', label=key, source_labels=[key], required=True)
                                  for key in ('場所', '価格')])
    proof = dict(evidence_ref=ref)
    if not whole:
        proof['quote'] = place
    claim = dict(outcome='x', title=dict(evidence_ref=ref, quote='山水'),
                 fields=[dict(id='価格', evidence=proof, publication_status='supported')])
    item, = _project_itemized_research([claim], {'x': dict(itemized=plan)}, {'r': read}, publication=pub)
    location, price = item.presentation.fields
    assert location.value == place
    assert price.value == ('15 €' if filled else None)


@given(st.sampled_from(['別館', 'Β', 'مسرح']), st.sampled_from(['contradicted', 'missing', 'absent']))
def test_link_rejection_cannot_inherit_opened_page(name, mode):
    from nullion.plugins.browser_plugin.page_metadata import EVENT_DATE_LABEL

    url = 'https://arts.test/item'
    doc = dict(url=url, primary_heading=name, document_title=name, text=name, atomic_text_capture=True,
               structured_metadata=[dict(label=EVENT_DATE_LABEL, value='2026-12-17')],
               headings=[dict(level=1, text=name)])
    read = ToolResult('r', 'browser_read_pages', 'completed', dict(result_kind='browser_page_collection',
        documents=[doc], pages=[dict(page_url=url, status='completed', read_kind='text')]))
    pub = PublicationEvidence()
    heading, link = [register_field_reference(read, '/documents/0/' + key, doc[key], publication=pub)
                     for key in ('primary_heading', 'url')]
    pub.admit([heading, link])
    plan = dict(minimum=1, fields=[dict(id='p', kind='source_link', label='案内', link_authority='item_page',
                                       required=False)])
    fields = [] if mode == 'absent' else [dict(id='p', evidence=dict(evidence_ref=link if mode == 'contradicted'
        else 'E0000000000000000'), publication_status='contradicted' if mode == 'contradicted' else 'supported')]
    item, = _project_itemized_research([dict(outcome='x', title=dict(evidence_ref=heading), fields=fields)],
        {'x': dict(itemized=plan)}, {'r': read}, publication=pub)
    assert item.presentation.fields[0].value == (url if mode == 'absent' else None)
    assert not item.field_evidence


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


@settings(deadline=None, max_examples=50)
@example('人物', '2026-12-21', '', '撮影2026147M', '12:15PM4:00PM7:45PM')
@example('Gallery', '2026-12-21', '', 'Orchids', '14:05')
@given(st.sampled_from(['展示会', 'Αθήνα', 'عرض']), st.sampled_from(['2026-12-21', '2026-12-20', '', '2026']),
       st.sampled_from(['', '2026-12-20\n', 'Tomorrow\n', '次の日\n2026-12-19\n']),
       st.sampled_from(['撮影2026147M', '別の作品', 'Orchids', 'Friday', '']),
       st.sampled_from(['12:15PM4:00PM7:45PM', '14:05', '2017', '']))
def test_calendar_heading_owns_annotated_row_day_without_borrowing_clocks(title, header, boundary, note, clocks):
    from datetime import date

    body = f'2026-12-21\n{title}\n作者2026182M\n6:00PM*\n\n{boundary}{title}\n{note}\n{clocks}\n'
    url = 'https://example.test/date'
    links = [{'text': name, 'url': url} for name in [title, '別の作品', title]]
    doc = dict(url=url, document_title=header, atomic_text_capture=True, text=body, links=links)
    native = {'r': ToolResult('r', 'browser_read_pages', 'completed', {'documents': [doc]})}
    reference = dict(invocation_id='r', json_pointer='/documents/0/text', offset=body.rindex(title), value=title)
    pub = PublicationEvidence()
    expected = (header == '2026-12-21' and not boundary and note == '撮影2026147M' and ':' in clocks)
    assert pub.listing_day(reference, url, native) == (date(2026, 12, 21) if expected else None)
    assert not pub.listing_day(dict(reference, offset=reference["offset"]+1), url, native)
    assert not pub.listing_day(reference, url, {'r': ToolResult('r', 'browser_read_pages', 'completed',
                                 {'documents': [dict(doc, atomic_text_capture=False)]})})


@given(st.sampled_from(['Orchids', 'Αθήνα', '作者2026147M', '撮影3']))
def test_isolated_link_does_not_borrow_unlinked_neighbours_schedule(note):
    from nullion.research_dates import listing_calendar_day, listing_line_index

    body = f'2026-12-21\nGallery\n{note}\n14:05'
    assert listing_calendar_day(listing_line_index(body), body.index('Gallery'), 'Gallery',
                                document_title='2026-12-21', links=[{'text': 'Gallery'}]) is None


@settings(max_examples=30, deadline=None)
@given(st.sampled_from(['سما', '山海', 'Χορός', 'Título']), st.integers(12, 55), st.booleans(),
       st.booleans(), st.booleans())
def test_source_link_order_keeps_late_native_occurrences_without_promoting_leads(
        name, count, reverse, upstream, changed):
    from nullion.source_context_projection import browser_listing_candidates

    target = 'https://catalog.test/renamed' if changed else 'https://catalog.test/shared'
    links = [{'url': 'https://catalog.test/shared', 'text': f'お知らせ {i}', 'listing_heading_link': True}
             for i in range(count)]
    links.extend([{'url': target, 'text': name, 'listing_content_link': True},
                  {'url': target, 'text': name + '\n4\n資料', 'listing_content_link': True}])
    if reverse:
        links.reverse()
    doc = {'url': 'https://catalog.test/', 'text': '\n'.join(link['text'] for link in links),
           'atomic_text_capture': True, 'links': links}
    original = browser_listing_candidates(doc, include_link_leads=True)
    assert len(original) == len(links) and not original[0].discovery_only
    if upstream:
        doc['research_link_order'] = [original[1].index]
    ranked = browser_listing_candidates(doc, include_link_leads=True, link_focus=(name,))
    assert set(original) == set(ranked)
    if upstream:
        assert ranked[0] == original[1]
    else:
        assert {row.index for row in ranked[:2]} == {i for i, link in enumerate(links)
                                                       if link.get('listing_content_link')}
        assert all(row.discovery_only and row.url == target for row in ranked[:2])
        assert len(ranked[0].lines) > 1 and len(ranked[1].lines) == 1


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


@settings(max_examples=18, deadline=None)
@given(st.sampled_from(['図鑑', 'هلال', 'Ciné']), st.integers(16, 76), st.booleans())
def test_navigation_survives_compaction_with_native_id_and_unchanged_source_text(label, count, reverse):
    import json
    from nullion.agent_turn.writer import _record_projection_options
    from nullion.retained_work_context import research_document_context

    source = 'https://sample.test/collection'
    links = [{'url': f'{source}/{i}', 'text': f'案内 {i}',
              'listing_content_link': True, 'listing_heading_link': True} for i in range(count)]
    links.append({'url': source + '/detail', 'text': label, 'listing_content_link': True})
    if reverse:
        links.reverse()
    body = '\n'.join([label, *(row['text'] for row in links)])
    read = ToolResult('capture', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': source, 'status': 'completed', 'read_kind': 'text'}],
        'documents': [{'url': source, 'atomic_text_capture': True, 'text': body,
                       'document_title': label, 'links': links}]})
    projection = _record_projection_options([{'kind': 'fact', 'required': True, 'itemized': {'fields': [
        {'kind': 'source_link', 'link_authority': 'item_page'}, {'presentation': 'synthesis'}]}}], ())
    pub = PublicationEvidence()
    displayed = {}
    message = research_document_context([read], lambda row: True, max_chars=7200, publication=pub,
        include_inspected_text=True, allow_partial_documents=True, displayed_source_links=displayed, **projection)
    packet = message['content'][0]['text']
    assert len(packet) <= 7200
    doc, = json.loads(packet.splitlines()[-2])[0]['documents']
    assert doc['text_windows']
    record, = [item for item in doc['linked_listing_records'] if item['text'] == label]
    assert record['discovery_only'] and record['url'] == source + '/detail'
    assert record['listed_url_evidence_ref'] in {link.evidence_ref for link in displayed[source]}
    assert all(item['text'] != label or item['discovery_only'] for item in doc['linked_listing_records'])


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
