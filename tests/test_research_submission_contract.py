"""Exercise the shared publication boundary without invoking a provider."""

from types import SimpleNamespace

from hypothesis import given, settings, strategies as st
from jsonschema import Draft202012Validator

from nullion.agent_turn.discovery import _itemized_gap_tool
from tests.writer_rounds import write_research
from nullion.request_outcomes import research_answer_definition
from nullion.research_item_review import _FieldReview, _VerifiedResearchItem, reviewed_selection, select_source_items
from nullion.research_presentation import ResearchItem, ResearchItemField


def contract(name):
    outcomes = {name: {'kind': 'fact', 'itemized': {'fields': [{'id': 'f', 'label': name}]}}}
    return outcomes, research_answer_definition(SimpleNamespace(outcomes=outcomes))


@settings(deadline=None)
@given(st.sampled_from(['甲', 'Été', 'باب']), st.booleans(), st.booleans())
def test_round_specific_search_and_destination_contract(name, browser, review):
    outcomes, tool = contract(name)
    gap = 'G' + '1' * 24
    lookup = _itemized_gap_tool(tool, [{'gap_id': gap}], browser_only=browser,
                                review_captured_alternatives=review)
    receiver = Draft202012Validator(tool['input_schema'])
    planner = Draft202012Validator(lookup['input_schema'])
    query = {'query': name, 'gap_id': gap}
    payload = {'items': [], 'search_queries': [query]}
    assert receiver.is_valid(payload)
    assert planner.is_valid(payload) == (not browser)
    for invalid in ({'outcome': name}, {'gap_id': 'G' + '2' * 24}, {}):
        assert not planner.is_valid({'items': [], 'search_queries': [{'query': name, **invalid}]})
    assert not planner.is_valid({'items': [], 'search_queries': [query, query]})
    item = {'outcome': name, 'retained_item': 1}
    assert planner.is_valid({'items': [item]}) == review
    assert receiver.is_valid({'items': [item]})
    assert planner.is_valid({'items': [], 'destination_checks': [{'outcome': name, 'url': 'https://a.test'}]})


@settings(deadline=None)
@given(st.permutations([1, 2, 3]), st.booleans(), st.sampled_from(['資料', 'Niño', 'موعد']))
def test_candidate_positions_precede_rejection_and_duplicate_suppression(order, mixed, name):
    outcomes, tool = contract(name)
    candidates = {f'E{i:016x}': {'evidence_ref': f'E{i:016x}', 'page_title': name,
                  'record_refs': (f'E{i:016x}', f'E{i+10:016x}')} for i in order}
    diagnostics = {}

    def create(**options):
        schema = options['tools'][0]['input_schema']['properties']
        offered = schema['items']['items']['properties']['candidate_id']['enum']
        assert offered == sorted(candidates)
        import json
        description = schema['items']['items']['properties']['candidate_id']['description']
        for key in offered:
            pair = json.dumps({key: candidates[key]['record_refs']}, separators=(',', ':'))[1:-1]
            assert pair in description
        assert {"search_queries", "destination_checks"}.isdisjoint(schema)
        good = {'candidate_id': offered[2], 'fields': {}}
        bad = {'candidate_id': offered[0], 'fields': {}, 'subject_link': {}}
        return {'content': [{'type': 'tool_use', 'id': 'w', 'name': tool['name'],
                             'input': {'items': [bad, good, dict(reversed(good.items())), None,
                                                {'candidate_id': 'unknown'}, {'candidate_id': offered[1]}]}}]}

    tools = [tool] + ([{'name': 'browser_read_pages'}] if mixed else [])
    response = write_research(create, {'tools': tools}, tool, outcomes=outcomes,
                              candidates=candidates, diagnostics=diagnostics)
    payload = response['content'][0]['input']
    Draft202012Validator(tool['input_schema']).validate(payload)
    assert diagnostics['captured_candidate_titles'] == diagnostics['offered_candidate_titles'] == 3
    assert diagnostics['proposed_candidate_positions'] == [1, 3, 3, 2]
    assert diagnostics['proposed_items'] == 6 and diagnostics['writer_duplicate_items'] == 1
    assert diagnostics['shaped_items'] == len(payload['items']) == 2
    assert [row['title']['evidence_ref'] for row in payload['items']] == sorted(candidates)[::-1][:2]


@given(st.booleans(), st.booleans(), st.booleans(), st.integers(1, 2))
def test_review_counts_keep_eligibility_distinct_from_completion(required, qualifies, reverse, minimum):
    plan = {'minimum': minimum, 'allow_alternative_items': True, 'fields': [
        {'id': 'a', 'kind': 'fact', 'label': '場所', 'required': True},
        {'id': 'b', 'kind': 'fact', 'label': '時間', 'required': required, 'qualifies_item': qualifies}]}
    items = []
    for i in range(2):
        url = f'https://a.test/{i}'
        fields = (ResearchItemField('場所', 'fact', '京都'), ResearchItemField('時間', 'fact', None if i else '午後'))
        items.append(_VerifiedResearchItem(ResearchItem('展覧会', url, fields, ''), 'x',
            {'invocation_id': str(i)}, _FieldReview.assess(plan, fields, None), ('x', url, ())))
    urls = tuple(item.presentation.source_url for item in items)
    metrics = {}
    selected = select_source_items(items[::-1] if reverse else items, urls, diagnostics=metrics)
    assert selected == tuple(items)
    evidence, visible = reviewed_selection(selected, {'x': {'itemized': plan}}, diagnostics=metrics)
    assert metrics['reviewed_items'] == metrics['visible_items'] == len(visible) == 2
    assert metrics['eligible_items'] == 2 - int(required and qualifies)
    assert metrics['complete_items'] == 2 - int(required)
    assert bool(evidence['x']) == (minimum == 1 or not required)


@given(st.permutations(['complete', 'eligible', 'other', 'tie']))
def test_exact_source_selection_prefers_complete_then_eligible_and_preserves_ties(order):
    source = 'https://a.test/場所'
    rows = [SimpleNamespace(presentation=SimpleNamespace(source_url=source), name=name,
                            complete=name in ('complete', 'tie'), eligible=name != 'other') for name in order]
    first = next(row for row in rows if row.complete)
    assert select_source_items(rows, [source]) == (first,)
    partial = [row for row in rows if not row.complete]
    assert select_source_items(partial, [source])[0].name == 'eligible'


@settings(deadline=None)
@given(st.integers(0, 31), st.booleans())
def test_writer_batch_full_counts_unconsumed_rows_only(index, overflow):
    outcomes, tool = contract('催し')
    limit = tool['input_schema']['properties']['items']['maxItems']
    rows = [{'title': {'evidence_ref': f'E{i:016x}'}, 'fields': {}} for i in range(limit + int(overflow))]
    rows.insert(index, None)
    diagnostics = {}
    response = write_research(lambda **_: {'content': [{'type': 'tool_use', 'name': tool['name'],
        'input': {'items': rows}}]}, {'tools': [tool]}, tool, outcomes=outcomes, diagnostics=diagnostics)
    assert len(response['content'][0]['input']['items']) == limit
    assert diagnostics['writer_item_shape_rejections'] == {'item_type': 1}
    assert diagnostics.get('writer_batch_full', False) is overflow


@settings(deadline=None, max_examples=60)
@given(st.lists(st.sampled_from(['day', 'year', 'unknown', 'unsupported']), min_size=4, max_size=4),
       st.sampled_from(['catalog_addition', 'opening', 'publication']), st.booleans(), st.booleans())
def test_ranking_coverage_keeps_complete_picks_and_bounds_lookup(states, event, reverse, exclude):
    from datetime import date
    from nullion.agent_turn.discovery import _preferred_item_details

    plan = {'minimum': 4, 'allow_alternative_items': True, 'fields': [
        {'id': 'city', 'label': '場所', 'kind': 'fact', 'required': True, 'qualifies_item': True},
        {'id': 'when', 'label': '時期', 'kind': 'fact', 'required': False,
         'event': event, 'order_by_date': 'newest_first'}]}
    outcomes = {'x': {'itemized': plan, 'status': 'pending', 'required': True}}
    items = []
    for i, state in enumerate(states):
        url = f'https://a.test/{i}'
        timing = ResearchItemField('時期', 'fact', '2026-12-01' if state == 'day' else None,
                                   source_day=date(2026, 12, 1) if state == 'day' else None,
                                   ordering_year=2026 if state == 'year' else None,
                                   statement='未発表' if state == 'unsupported' else None)
        fields = (ResearchItemField('場所', 'fact', None if exclude and i == 0 else '京都'), timing)
        items.append(_VerifiedResearchItem(ResearchItem('同名', url, fields, ''), 'x',
            {'invocation_id': str(i)}, _FieldReview.assess(plan, fields, None), ('x', url, ())))
    if reverse:
        items.reverse()
    rankings, metrics = [], {}
    evidence, visible = reviewed_selection(items, outcomes, diagnostics=metrics, ranking_reviews=rankings)
    assert [item.identity for item in visible] == [item.identity for item in items]
    assert metrics['complete_items'] == metrics['eligible_items'] == 4 - int(exclude)
    counted = states[1:] if exclude else states
    exact, coarse = counted.count('day'), counted.count('year')
    remaining = max(0, 2 - exact - coarse, int(event == 'catalog_addition' and not exact))
    review, = rankings
    assert (review.dated, review.approximate, review.shortfall) == (exact, coarse, remaining)
    assert metrics['ranking_coverage'] == [review.diagnostics()]
    assert bool(evidence['x']) == (not exclude)  # Optional sorting affects coverage only.
    assert reviewed_selection(items, outcomes) == (evidence, visible)
    targets = list(_preferred_item_details(items, outcomes, rankings))
    assert len(targets) == len({item.identity for item, field in targets}) == (0 if exclude else remaining)
    assert all(field['id'] == 'when' and not item.review.status.dated for item, field in targets)


@given(st.booleans(), st.booleans())
def test_distinct_ranking_evidence_is_not_pooled_across_fields_or_picks(reverse, duplicate):
    from datetime import date

    specs = [{'id': key, 'kind': 'fact', 'label': key, 'required': False,
              'order_by_date': 'earliest_first'} for key in ['開始', '終了']]
    plan = {'allow_alternative_items': True, 'minimum': 2, 'fields': specs}
    outcomes = {'x': {'itemized': plan}}
    items = []
    for i in range(2):
        url = f'https://b.test/{i}'
        fields = tuple(ResearchItemField(spec['label'], 'fact', '2026-11-01' if i == index else None,
                                         source_day=date(2026, 11, 1) if i == index else None)
                       for index, spec in enumerate(specs))
        items.append(_VerifiedResearchItem(ResearchItem('同名', url, fields, ''), 'x',
            {'invocation_id': str(i)}, _FieldReview.assess(plan, fields, None), ('x', url, ())))
    if duplicate:
        items.append(items[0])
    rankings = []
    anchors, _ = reviewed_selection(items[::-1] if reverse else items, outcomes, ranking_reviews=rankings)
    assert len(anchors['x']) == len(items)
    assert [(review.dated, review.shortfall) for review in rankings] == [(1, 1), (1, 1)]


@given(st.permutations(range(3)), st.sampled_from(['completed', 'failed', 'login', 'reused', 'ambiguous', 'followed', 'same']))
def test_explicit_source_identity_uses_only_direct_captured_landings(order, mode):
    from nullion.search_coverage import captured_source_urls

    urls = tuple(f'https://short.test/{i}' for i in range(3))
    targets = [f'https://example.test/{i}' for i in range(3)]
    if mode == 'same':
        targets[0] = targets[1]
    if mode == 'login':
        targets[0] = 'https://example.test/login'
    pages = [dict(requested_url=url, page_url=target, status='completed', read_kind='text')
             for url, target in zip(urls, targets)]
    if mode == 'failed':
        pages[0]['status'] = 'failed'
    if mode == 'reused':
        pages[0]['reused_from'] = 'prior'
    if mode == 'followed':
        pages[0]['followed_link'] = dict(source_url=urls[1], destination_url=urls[0])
    batch = [pages[i] for i in order]
    if mode == 'ambiguous':
        batch.append(dict(pages[0], page_url=targets[2]))
    receipt = SimpleNamespace(tool_name='browser_read_pages', status='completed', error=None, response_requirements={}, output={
        'result_kind': 'browser_page_collection', 'pages': batch,
        'documents': [dict(url=url, text='展覧会の案内', atomic_text_capture=True) for url in targets]})
    expected = targets if mode == 'completed' else targets[1:] if mode == 'same' else [urls[0], *targets[1:]]
    assert captured_source_urls(urls, [receipt]) == tuple(expected)
    assert captured_source_urls(urls, []) == urls
    from nullion.agent_turn.destinations import _publication_receipts
    for marker in ('_native_reused_observation', '_retained_observation'):
        stale = SimpleNamespace(**{**vars(receipt), 'response_requirements': {marker: {'parent_turn_id': 'old'}}})
        assert captured_source_urls(urls, _publication_receipts([stale], {'evidence_policy': 'fresh'})) == urls
    receipt.status = 'failed'
    assert captured_source_urls(urls, [receipt]) == urls


@given(st.booleans(), st.booleans(), st.integers(1, 2))
def test_a_lead_without_a_confirmed_time_stays_in_a_full_list(timed, qualifies, minimum):
    plan = {'minimum': minimum, 'allow_alternative_items': True, 'fields': [
        {'id': 'venue', 'kind': 'fact', 'label': '場所', 'required': True},
        {'id': 'when', 'kind': 'fact', 'label': '時間', 'required': True, 'qualifies_item': qualifies,
         'date_window': {'start_time': '18:00'} if timed else {}}]}
    items = []
    for i in range(2):
        url = f'https://a.test/{i}'
        fields = (ResearchItemField('場所', 'fact', '京都'), ResearchItemField('時間', 'fact', None if i else '19:00'))
        items.append(_VerifiedResearchItem(ResearchItem('展示', url, fields, ''), 'x',
            {'invocation_id': str(i)}, _FieldReview.assess(plan, fields, None), ('x', url, ())))
    anchors, shown = reviewed_selection(items, {'x': {'itemized': plan}})
    assert bool(anchors['x']) == (minimum == 1)
    # It has a confirmed fact, so it is shown and its missing time is named. It never counts as complete.
    assert shown == tuple(items) and items[1] not in anchors['x']


@given(valid=st.booleans(), reasoning=st.sampled_from(["計画", "détail"]))
def test_mixed_inspection_keeps_supported_publication(valid, reasoning):
    from tests.writer_rounds import write_cited_sections
    from nullion.retained_work_context import INSPECT_TOOL
    thought = {"type": "thinking", "provider_field": "reasoning_content", "thinking": reasoning}
    publication = {"type": "tool_use", "id": "publish", "name": "present_research_answer",
        "input": {"sections": [{"text": "Résumé", "outcomes": ["a"], "refs": ["p" if valid else "missing"]}]}}
    inspect = {"type": "tool_use", "name": INSPECT_TOOL, "id": "read", "input": {}}
    result = write_cited_sections(lambda **kw: {"content": [thought, inspect, publication]},
        {"tools": [{"name": publication["name"]}, {"name": INSPECT_TOOL}]}, {"name": publication["name"]},
        passages={"p": "Résumé"}, source_ref=None, outcomes={"a": {}, "b": {}}, diagnostics={"inspectable_pages": 1})
    assert result["content"][0] == thought
    assert result["content"][1] == inspect
    if valid:
        assert "Résumé" == result["content"][2]["input"]["answer"]
    else:
        assert result["content"] == [thought, inspect]


@given(count=st.integers(1, 3), finding=st.sampled_from(["Résumé", "保管庫"]), rejected=st.booleans())
def test_mixed_publication_persists_findings_while_inspecting(count, finding, rejected):
    from nullion.agent_turn.reply import _ResearchReply
    from nullion.retained_work_context import INSPECT_TOOL
    checks = [{"id": str(i), "type": "tool_use", "name": INSPECT_TOOL} for i in range(count)]
    checkpoint = SimpleNamespace(outcomes={"a": {"kind": "fact", "required": True, "status": "verified"},
                                          "b": {"required": True, "status": "pending"}})
    decision = object.__new__(_ResearchReply)
    decision.prepared = SimpleNamespace(turn=SimpleNamespace(checkpoint=checkpoint, results=[], state={},
                                         iterations=2, usage={}), writer=None)
    decision.can_follow_up = True
    decision.destination_draft = ""
    decision.attempt = SimpleNamespace(response={"cited_section_publication": True})
    decision.verified_drafts = [finding]
    decision.findings = [finding, "bad"] if rejected else [finding]
    decision.parsed = SimpleNamespace(errors=[{"id":"a"}] if rejected else [], content=checks + [{"type": "tool_use", "name": "unrelated"}],
                                      findings=["earlier"])
    step = decision._text_reply({})
    assert step["content"] == checks and step["research_findings"] == ["earlier", finding]
    assert step["workflow_checkpoint"] is checkpoint


@settings(deadline=None, max_examples=15)
@given(st.sampled_from(['公告', 'Estrenos', 'أخبار']), st.sampled_from(['browser', 'search', None]),
       st.sampled_from(['pending', 'verified', None]))
def test_writer_offers_only_executable_proposals_without_narrowing_the_receiver(name, route, status):
    outcomes, tool = contract(name)
    if status:
        outcomes[name].update(required=True, status=status)
    receiver = Draft202012Validator(tool['input_schema'])

    def create(**options):
        offered = options['tools'][0]['input_schema']['properties']
        assert {'search_queries', 'destination_checks'}.isdisjoint(offered)
        assert 'destination_checks' not in options['system']
        return {'content': [{'type': 'tool_use', 'id': 'w', 'name': tool['name'], 'input': {'items': []}}]}

    write_research(create, {'tools': [tool]}, tool, outcomes=outcomes, lookup_route=route)
    assert receiver.is_valid({'items': [], 'search_queries': [{'query': name, 'outcome': name}]})


@settings(deadline=None)
@given(st.sampled_from(['記録', 'Edición', 'موعد']), st.booleans(), st.booleans())
def test_lookup_writer_preserves_the_selected_route_with_fresh_captures(name, browser, review):
    outcomes, tool = contract(name)
    lookup = _itemized_gap_tool(tool, [{"gap_id": "G" + "1" * 24}], browser_only=browser,
                                review_captured_alternatives=review)
    options = {"tools": [lookup], "messages": [{"role": "user", "content": name}]}
    if browser:
        options["tools"].append({"name": "browser_read_pages"})

    def create(**request):
        guidance = request["system"]
        assert request["messages"] == options["messages"]
        assert ("Use browser_read_pages for the remaining gaps" in guidance) == browser
        assert ("publish it with that capture ID" in guidance) == review
        assert "follow_up." not in guidance and "caption key" not in guidance
        assert ("items set to an empty array" in guidance) == (not browser and not review)
        assert "Do not open extra pages solely for optional details" not in guidance
        if browser:
            assert "search_queries" not in guidance
            assert "destination_checks" not in guidance
            assert "including requested ranking details" in guidance
            return {"content": [{"type": "tool_use", "id": "r", "name": "browser_read_pages", "input": {}}]}
        return {"content": [{"type": "tool_use", "id": "p", "name": tool["name"], "input": {"items": []}}]}

    response = write_research(create, options, tool, outcomes=outcomes,
                              lookup_route="browser" if browser else "search",
                              search_plan_only=not review, review_captured_alternatives=review)
    assert response["content"][0]["name"] == ("browser_read_pages" if browser else tool["name"])
