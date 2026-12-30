from tests.research_review_fixtures import prior_review
import time
from types import SimpleNamespace

import pytest

from nullion.agent_turn.state import preference_plan_id
from nullion.research_budget import (ResearchBudget, research_context, current_budget,
    prepare_model, prepare_model_request, call_model, ensure_research_scope)
from nullion.tools import ToolRegistry, ToolSpec, ToolResult, ToolInvocation, ToolRiskLevel, ToolSideEffectClass
from nullion.turn_context_policy import TurnToolScopeDecision


@pytest.fixture(autouse=True)
def _one_allowance(monkeypatch):
    """These cases are about what happens at the end. Going on before it has its own file, test_going_on_at_a_limit.py."""
    monkeypatch.setattr("nullion.research_budget.MOST_ALLOWANCE", 1)


def _select_itemized_follow_up(*args, **kwargs):
    from nullion.agent_turn.discovery import _decide_itemized_follow_up

    return _decide_itemized_follow_up(*args, **kwargs)["selected"]


def registry(*, cached=False, batch=False):
    tools = ToolRegistry(); calls = []
    def read(inv):
        calls.append(inv)
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'value':37, 'date':'2031-04-08', 'source':'https://source.test/a'})
    spec = ToolSpec('source_read', 'Read source', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',), same_request_read_cache=cached,
        independent_batch=('records','independent') if batch else ())
    tools.register(spec, read)
    tools.register(ToolSpec('local_write', 'Write requested local result', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5), lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {'written':True}))
    return tools, calls


def invoke(tools, number, arguments=None, principal='member', name='source_read'):
    return tools.invoke(ToolInvocation(str(number), name, principal, arguments or {}))


@pytest.mark.parametrize("query", [
    "site:eventbrite.com New York December 11 2026 9 PM OR 10 PM event",
    "Nueva York conciertos jueves 11 de diciembre de 2026",
])
def test_research_search_uses_the_typed_calendar_day(query):
    from nullion.research_ranking import dated_search_query

    window = {"start": "2026-12-11", "end": "2026-12-11"}
    result = dated_search_query(query, window)
    assert result == f"{query} 2026-12-11"
    assert dated_search_query(result, window) == result


def test_unranked_listing_uses_date_hint_before_generic_heading():
    from nullion.research_ranking import rank_listing_links

    general = {"title": "Live concerts, shows and tickets in December 2026", "url": "https://source.test/concerts"}
    dates = {"title": "11 de diciembre de 2026", "url": "https://source.test/events/2026-12-11"}
    assert rank_listing_links([general, dates], "Live concerts shows tickets",
                                 [{"start": "2026-12-11", "end": "2026-12-11"}]) == [dates, general]


@pytest.mark.parametrize("initial_search,previous_attempt", [(False, False), (True, False), (False, True)])
def test_shortlist_uses_remaining_candidates_after_a_weak_read_without_searching_again(initial_search, previous_attempt):
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _ItemizedPublicationDecision

    query = '歴史映画祭'
    urls = [f'https://source.test/item/{number}' for number in range(4)]
    results = [
        ToolResult('found', 'web_search', 'completed', {
            'result_kind': 'public_search_results', 'query': query,
            'results': [{'url': url, 'title': f'作品{number}'} for number, url in enumerate(urls)],
        }),
        ToolResult('opened', 'browser_read_pages', 'completed', {'documents': []}),
    ]
    outcomes = {'films': {'required': True, 'status': 'pending', 'description': '映画祭',
                          'itemized': {'minimum': 3, 'fields': [], 'allow_alternative_items': True}}}
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    turn = {'tool_results': results, 'tool_registry': tools, 'workflow_checkpoint': SimpleNamespace(outcomes=outcomes),
            'itemized_fact_search_id': 'query', 'itemized_fact_search_targets': {query: None},
            'invocation_metadata': {'found': {'tool_use_id': 'query'}, 'opened': {
                'arguments': {'pages': [{'url': url} for url in urls[:2]]}}}}
    if previous_attempt:
        turn['itemized_alternate_read_attempted'] = True
    if initial_search:
        del turn['itemized_fact_search_id'], turn['itemized_fact_search_targets']
        turn['itemized_reviewed_evidence'] = ('Ereviewed',)
    publication = _ItemizedPublicationDecision((), (), False, False, False, turn)
    with research_context() as budget:
        from nullion.agent_turn.discovery import _missing_itemized_search_plan
        tools.register(ToolSpec('web_search', 'Search', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 5), lambda _: None)
        gaps = _missing_itemized_search_plan([], outcomes)
        submission = {'search_queries': [{'query': '追加の候補', 'gap_id': gaps[0]['gap_id']}]}
        options = dict(allow_search=True, presented_gaps=gaps,
                       scope={'selected_tool_names': ['web_search', 'browser_read_pages']})
        decision = _decide_itemized_follow_up({}, set(), outcomes, tools, budget, results,
                                             publication=publication, **options)
        assert not decision["dispatched"]
        if previous_attempt:
            from nullion.agent_turn.discovery import _remaining_shortlist_read
            for changes in ({'itemized_fact_search_id': None}, {'itemized_fact_search_id': 'other'},
                            {'itemized_fact_search_targets': {query: '映画'}},
                            {'itemized_preference_plan': preference_plan_id(outcomes)}):
                assert _remaining_shortlist_read({**turn, **changes}, results,
                    turn['workflow_checkpoint'], (), outcomes) is None
        retry = _decide_itemized_follow_up(submission, set(), outcomes, tools, budget, results,
                                           publication=publication, **options)
        assert retry['selected'][0]['name'] == 'web_search'
        assert retry["dispatched"] == gaps
    read, queries = decision['selected']
    assert read['name'] == 'browser_read_pages' and not queries
    assert [page['url'] for page in read['input']['pages']] == urls[2:]


@pytest.mark.parametrize(('minimum', 'available', 'expected'), [(2, 1, 1), (5, 7, 4), (5, 3, 3)])
def test_itemized_follow_up_batches_the_requested_shortfall(minimum, available, expected):
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    urls = [f'https://source.test/item/{index}' for index in range(available + 1)]
    items = [_VerifiedResearchItem(ResearchItem(f'作品{index}', 'https://source.test/catalog',
                                   (ResearchItemField('時間', 'fact', '18:00' if index == 0 else None),),
                                   '', listed_url=url),
                                   'films', {}, prior_review(index == 0), ('films', 'https://source.test/catalog', ('row', index)), linked_destinations=(url,))
             for index, url in enumerate(urls)]
    outcomes = {'films': {'kind': 'fact', 'required': True, 'status': 'pending',
                          'itemized': {'minimum': minimum, 'fields': [{'id': 'time', 'label': '時間', 'kind': 'fact', 'required': True}]}}}
    options = {'allow_search': False, 'verified_items': items}
    follow_up, searches = _select_itemized_follow_up({}, set(urls), outcomes, tools, ResearchBudget(),
                                                     [], {}, **options)

    assert follow_up['input']['pages'] == [{'url': url, 'read_kind': 'text'} for url in urls[1:expected + 1]]
    assert not searches
    assert _select_itemized_follow_up({}, set(), outcomes, tools, ResearchBudget(), [], {}, **options) is None


@pytest.mark.parametrize(('required', 'status', 'expected'), [
    (True, 'pending', True),
    (False, 'pending', False),
    (True, 'verified', False),
])
def test_itemized_discovery_continues_for_material_progress(required, status, expected):
    from nullion.agent_turn.discovery import _itemized_research_advanced

    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    def item(value):
        fields = (ResearchItemField('内容', 'fact', value), ResearchItemField('時間', 'fact', None))
        return _VerifiedResearchItem(ResearchItem('作品', 'https://source.test/item', fields, ''),
                                     'shows', {}, prior_review(False), ('shows', 'https://source.test/item', ()))

    outcomes = {'shows': {'required': True, 'status': status, 'itemized': {
        'fields': [{'id': 'detail', 'required': required}, {'id': 'time', 'required': True}],
    }}}
    assert _itemized_research_advanced([item(None)], [item('展示')], outcomes) is expected


def test_itemized_search_uses_new_source_strategy_for_an_unresolved_fact():
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    tools = ToolRegistry()
    tools.register(ToolSpec('web_search', 'Search public sources', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, independent_batch=('queries', 'independent_queries')), lambda _: None)
    subject = "鏡の向こう：L’autre rive"
    item = _VerifiedResearchItem(ResearchItem(subject, 'https://source.test/item',
        (ResearchItemField('注目度', 'fact', None),), ''), 'films', {}, prior_review(False), ('films', 'https://source.test/item', ()))
    outcomes = {'films': {'kind': 'fact', 'required': True, 'status': 'pending', 'itemized': {
        'fields': [{'id': 'attention', 'label': '注目度', 'required': True, 'kind': 'fact', 'presentation': 'synthesis'}],
    }}}
    scope = {'selected_tool_names': ['web_search']}
    item = item.for_plan(outcomes['films']['itemized'])
    query = '鏡の向こう 週間視聴ランキング'
    attempts = [ToolResult('old', 'web_search', 'completed', {'query': '鏡の向こう   上映作品'})]
    searches = [
        {'query': '鏡の向こう 上映作品', 'subject': subject, 'outcome': 'films', 'field': 'attention'},
        {'query': query, 'subject': "鏡の向こう: L'autre rive", 'outcome': 'films', 'field': 'attention'},
    ]
    from nullion.agent_turn.discovery import _decide_itemized_follow_up

    decision = _decide_itemized_follow_up({'search_queries': searches}, set(), outcomes, tools,
        ResearchBudget(), attempts, scope, allow_search=True, verified_items=[item], default_items=[item])
    follow_up, targets = decision["selected"]
    assert follow_up['input'] == {'query': query}
    assert targets == {query: item.search_gap_id('attention')}
    sent, = decision["dispatched"]
    assert sent["gap_id"] == item.search_gap_id('attention')
    assert sent["subject"] == subject and sent["source_url"] == item.presentation.source_url
    assert _select_itemized_follow_up({'search_queries': [searches[1]]}, set(), outcomes, tools,
        ResearchBudget(), [], scope, allow_search=True, verified_items=[item], considered_gaps=[sent["gap_id"]]) is None
    assert _select_itemized_follow_up({}, set(), outcomes, tools, ResearchBudget(), [], scope,
        allow_search=True, verified_items=[item], default_items=[item]) is None


@pytest.mark.parametrize('remaining', [1, 5])
def test_itemized_gap_keeps_calendar_window_and_reserves_destination_capacity(remaining):
    from nullion.agent_turn.discovery import _missing_itemized_search_plan
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    tools = ToolRegistry()
    tools.register(ToolSpec('web_search', 'Search public sources', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, independent_batch=('queries', 'independent_queries')), lambda _: None)
    window = {'start': '2026-11-11', 'end': '2026-12-11'}
    outcomes = {'films': {'kind': 'fact', 'required': True, 'status': 'pending', 'itemized': {
        'allow_alternative_items': True,
        'fields': [{'id': 'release', 'label': '公開日', 'required': True, 'kind': 'fact',
                    'qualifies_item': True, 'date_window': window}],
    }}}
    items = [
        _VerifiedResearchItem(ResearchItem(title, f'https://source.test/item-{index}',
            (ResearchItemField('公開日', 'fact', None),), ''), 'films', {}, prior_review(False), ('films', f'https://source.test/item-{index}', ()))
        for index, title in enumerate(('鏡の向こう', '遠い街の記録'))
    ]
    gaps = _missing_itemized_search_plan(items, outcomes)
    empty_gap, = _missing_itemized_search_plan((), outcomes)
    assert empty_gap['subject'] is None and empty_gap['date_window'] == window
    assert not _missing_itemized_search_plan((), outcomes, [empty_gap['gap_id']])
    assert all(gap['subject'] is not None
               for gap in _missing_itemized_search_plan(items, outcomes, [empty_gap['gap_id']]))
    assert [gap['date_window'] for gap in gaps] == [window, window, window]
    named = [gap for gap in gaps if gap['subject'] is not None]
    discovery, = [gap for gap in gaps if gap['subject'] is None]
    searches = {'search_queries': [{'query': f"{gap['subject']} 公開日", 'gap_id': gap['gap_id']} for gap in named]}
    scope = {'selected_tool_names': ['web_search']}
    budget = ResearchBudget()
    limit = budget.limits()['native_calls']
    from nullion.agent_turn.discovery import _decide_itemized_follow_up

    budget.native_calls = limit - 1
    decision = _decide_itemized_follow_up(searches, set(), outcomes, tools, budget, [], scope,
        allow_search=True, verified_items=items, presented_gaps=gaps)
    assert decision["selected"] is None and not decision["dispatched"]
    budget.native_calls -= 1
    decision = _decide_itemized_follow_up(searches, set(), outcomes, tools, budget, [], scope,
        allow_search=True, verified_items=items, presented_gaps=gaps)
    follow_up, targets = decision["selected"]
    assert follow_up['input'] == {'query': '鏡の向こう 公開日'}
    assert targets == {'鏡の向こう 公開日': gaps[0]['gap_id']}
    assert decision["dispatched"] == (gaps[0],)

    query = '最近の映画 2026年11月 公開日'
    lookup = {'search_queries': [{'query': query, 'gap_id': discovery['gap_id']}]}
    considered = [gaps[0]["gap_id"]]
    decision = _decide_itemized_follow_up(lookup, set(), outcomes, tools, budget, [], scope,
        allow_search=True, verified_items=items, presented_gaps=gaps, considered_gaps=considered)
    follow_up, targets = decision["selected"]
    assert follow_up['input'] == {'query': query}
    assert targets == {query: None}
    assert decision["dispatched"] == (discovery,)
    assert _select_itemized_follow_up(lookup, set(), outcomes, tools, budget, [], scope,
        allow_search=True, verified_items=items, presented_gaps=gaps,
        considered_gaps=[*considered, discovery['gap_id']]) is None

    outcomes['films']['itemized']['minimum'] = remaining
    gaps = _missing_itemized_search_plan(items, outcomes)
    discovery, = [gap for gap in gaps if gap['subject'] is None]
    assert discovery['remaining_items'] == remaining
    festival_query = '日本の映画祭 2026年11月 記録映画'
    lookup = {'search_queries': [{'query': text, 'gap_id': discovery['gap_id']}
                                 for text in (query, festival_query)]}
    budget.native_calls = limit - 4
    decision = _decide_itemized_follow_up(lookup, set(), outcomes, tools, budget, [], scope,
        allow_search=True, verified_items=items, presented_gaps=gaps)
    follow_up, targets = decision["selected"]
    assert follow_up['input'] == {'queries': [query, festival_query], 'independent_queries': True}
    assert targets == {query: None, festival_query: None}
    assert decision["dispatched"] == (discovery, discovery)

    # A fixed listing can fill named gaps without replacing the selected items.
    plan = outcomes['films']['itemized']
    plan.pop('allow_alternative_items')
    assert _missing_itemized_search_plan(items, outcomes, listed_items=True) == tuple(named)
    assert _missing_itemized_search_plan(items, outcomes, [named[0]['gap_id']], listed_items=True) == (named[1],)
    # An exact per-URL assignment must not be broadened into outside discovery.
    plan['one_item_per_explicit_url'] = True
    assert not _missing_itemized_search_plan(items, outcomes, listed_items=True)
    assert not _missing_itemized_search_plan(items, outcomes)


def test_open_shortlist_looks_up_missing_details_before_discovering_more_items():
    from nullion.agent_turn.discovery import _missing_itemized_search_plan
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    outcomes = {'shops': {'kind': 'fact', 'description': '近所の店を3件探す',
                          'required': True, 'status': 'pending', 'itemized': {
        'allow_alternative_items': True, 'minimum': 3, 'fields': [
            {'id': 'address', 'label': '所在地', 'required': True, 'kind': 'fact'},
            {'id': 'website', 'label': '公式ページ', 'required': False, 'kind': 'source_link', 'link_authority': 'item_page'},
        ],
    }}}
    items = [
        _VerifiedResearchItem(ResearchItem(title, f'https://example.test/shop/{index}',
            (ResearchItemField('所在地', 'fact', address), ResearchItemField('公式ページ', 'source_link', f'https://example.test/shop/{index}')),
            ''), 'shops', {}, prior_review(True), ('shops', f'https://example.test/shop/{index}', ()))
        for index, (title, address) in enumerate((('北の店', '北町1'), ('南の店', '南町2'), ('東の店', None)))
    ]
    named, = _missing_itemized_search_plan(items, outcomes)
    assert named['subject'] == '東の店' and named['field'] == 'address'
    assert not items[-1].for_plan(outcomes['shops']['itemized']).complete
    outcomes['shops']['itemized']['minimum'] = 4
    same, discovery = _missing_itemized_search_plan(items, outcomes)
    assert same == named
    assert discovery['subject'] is None and discovery['remaining_items'] == 1


def test_initial_discovery_prioritizes_coverage_of_required_shortlist_fields():
    from nullion.agent_turn.destinations import _initial_public_discovery_queries

    outcomes = {'events': {'required': True, 'status': 'pending', 'itemized': {
        'allow_alternative_items': True, 'fields': [
            {'id': 'time', 'required': True, 'qualifies_item': True}, {'id': 'availability', 'required': True, 'qualifies_item': True},
            {'id': 'photos', 'required': False},
        ],
    }}}
    calendar = {'query': '公演 予定', 'outcome': 'events', 'fields': ['time']}
    booking = {'query': '公演 予定 空席', 'outcome': 'events', 'fields': ['time', 'availability']}
    photos = {'query': '公演 写真', 'outcome': 'events', 'fields': ['photos']}
    mixed = {**booking, 'fields': ['time', 'availability', 'photos']}

    assert _initial_public_discovery_queries([calendar, booking], outcomes) == [booking['query'], calendar['query']]
    assert _initial_public_discovery_queries([photos, booking], outcomes) == [booking['query'], photos['query']]
    assert _initial_public_discovery_queries([photos, mixed], outcomes) == [booking['query'], photos['query']]
    assert _initial_public_discovery_queries([calendar['query']], outcomes) == [calendar['query']]
    assert _initial_public_discovery_queries([calendar['query']], {}) == [calendar['query']]
    for field in outcomes['events']['itemized']['fields']:
        field['qualifies_item'] = False
    broad = {**calendar, 'fields': []}
    assert _initial_public_discovery_queries([broad, photos], outcomes) == [calendar['query'], photos['query']]
    # A wrong name orders nothing. It never costs the only planned search.
    assert _initial_public_discovery_queries([{**broad, 'outcome': 'unknown'}], outcomes) == [calendar['query']]
    assert _initial_public_discovery_queries([{**broad, 'fields': ['unknown']}], outcomes) == [calendar['query']]


def test_initial_discovery_uses_separate_queries_for_named_comparisons():
    from nullion.agent_turn.destinations import _initial_public_discovery_queries

    queries = ['Model A specs', 'Model B specs', 'Model C specs']
    plan = {'minimum': 3, 'fields': [{'id': 'time', 'required': True}]}
    outcomes = {'compare': {'required': True, 'status': 'pending', 'itemized': plan}}
    assert _initial_public_discovery_queries(queries, outcomes) == queries
    assert _initial_public_discovery_queries(queries + ['extra'], outcomes) == queries + ['extra']
    assert _initial_public_discovery_queries(queries, {}) == queries
    plan['allow_alternative_items'] = True
    assert _initial_public_discovery_queries(queries, outcomes) == queries


@pytest.mark.parametrize(('same_site', 'preferred_link_only'), [(False, False), (True, False), (True, True)])
def test_named_search_reads_typographic_match_and_independent_corroboration(same_site, preferred_link_only):
    from nullion.agent_turn.discovery import _itemized_search_batch, _planned_itemized_fact_read

    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    subject = "鏡の向こう: L'autre rive"
    query = f'"{subject}" 批評'
    pages = ['https://publisher.test/title', 'https://publisher.test/duplicate', 'https://reviews.test/film',
             'https://wrong.test/unrelated']
    result = ToolResult('search', 'web_search', 'completed', {
        'result_kind': 'public_search_results', 'query': query, 'results': [
            {'url': pages[3], 'title': "鏡の向こう：L’autre river"},
            {'url': pages[0], 'title': "鏡の向こう：L’autre rive"},
            {'url': pages[1], 'title': subject},
            {'url': pages[2], 'title': '今週の上位作品', 'snippet': f'「{subject}」が第3位。'},
        ],
    })
    if same_site:
        result.output['results'] = result.output['results'][1:3]
    from types import SimpleNamespace
    names = [subject, "鏡の向こう：L’autre river"]
    plan = {"fields": [], "requested_subjects": [{"name": name, "evidence_name": name} for name in names]}
    workflow = SimpleNamespace(outcomes={"film": {"required": True, "status": "pending", "itemized": plan}})
    state = {'itemized_fact_search_id': 'follow-up', 'itemized_fact_search_targets': {query: 'gap'},
             'itemized_dispatched_gaps': ({"gap_id": "gap", "subject": subject, "outcome": "film"},),
             'invocation_metadata': {'search': {'tool_use_id': 'follow-up'}},
             'itemized_preference_plan': preference_plan_id(workflow.outcomes) if preferred_link_only else None,
             'tool_results': [result], 'tool_registry': tools}

    with research_context():
        follow_up = _planned_itemized_fact_read(state, _itemized_search_batch(state, [result]), workflow=workflow)

    expected = pages[:1] if preferred_link_only else pages[:2] if same_site else pages[:3]
    assert follow_up['input']['pages'] == [{'url': url, 'read_kind': 'text'} for url in expected]
    if not same_site:
        result.output["results"][0]["title"] = "公式案内"
        with research_context():
            generic = _planned_itemized_fact_read(state, _itemized_search_batch(state, [result]), workflow)
        assert [page["url"] for page in generic["input"]["pages"]] == [pages[3], pages[0]]


def test_conditional_retained_source_requires_owned_read_only_child_proof():
    from nullion.tools import retained_observation_result

    budget = ResearchBudget()
    budget.register_source(ToolSpec('browser_run_task', 'Read a dynamic public source', ToolRiskLevel.LOW,
        ToolSideEffectClass.WRITE, False, 5, research_observation=lambda arguments, result: True))
    origin = {'parent_turn_id': 'browser-parent', 'observed_at': '2026-12-03T00:00:00Z',
              'original_invocation_id': 'native'}
    source = ToolResult('native', 'browser_run_task', 'completed', {}, response_requirements={
        '_retained_observation': origin,
        '_native_completed_reads': {'version': 1, 'invocation_id': 'native', 'parent_tool': 'browser_run_task',
                                    'tool_names': ['browser_extract_items'], 'read_only': True},
    })
    retained = retained_observation_result(source, invocation_id='history-copy')
    assert budget.source_completed(retained)
    read_proof = retained.response_requirements['_native_completed_reads']
    read_proof['invocation_id'] = 'different-copy'
    assert not budget.source_completed(retained)
    read_proof.update(invocation_id='history-copy', read_only=False)
    assert not budget.source_completed(retained)


@pytest.mark.parametrize("setting,expected", [(None, 60.0), ("invalid", 60.0), ("45", 45.0)])
def test_agent_model_attempt_timeout_default_and_override(monkeypatch, setting, expected):
    from nullion.agent_turn.limits import _agent_model_timeout_seconds

    if setting is None:
        monkeypatch.delenv("NULLION_AGENT_MODEL_TIMEOUT_SECONDS", raising=False)
    else:
        monkeypatch.setenv("NULLION_AGENT_MODEL_TIMEOUT_SECONDS", setting)
    assert _agent_model_timeout_seconds() == expected


def test_native_limits_cannot_be_reset_by_multiple_programs_or_scope_upgrades(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '3')
    tools, calls = registry()
    with research_context() as budget:
        assert invoke(tools, 1).status == 'completed'
        with research_context() as nested:
            assert nested is budget
            assert invoke(tools, 2).status == 'completed'
        budget.configure(tools, TurnToolScopeDecision(valid=True, requested_tool_names=('source_read',), research_effort='exhaustive'))
        assert invoke(tools, 3).status == 'completed'
        denied = invoke(tools, 4)
        assert denied.output['executed'] is False and denied.output['next_phase'] == 'writing'
        assert denied.output['reason'] == 'research_budget_exhausted'
        assert budget.effort == 'standard' and len(calls) == 3
        assert invoke(tools, 5, name='local_write').status == 'completed'


def test_mixed_write_meters_only_source_invocations_and_keeps_ordinary_actions(monkeypatch):
    from nullion.research_budget import research_pause
    from nullion.tools import tool_execution_remaining_seconds

    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '2')
    monkeypatch.setenv('NULLION_RESEARCH_SECONDS', '15')
    tools, _ = registry()
    deadlines = []
    name = 'native_control'

    def handle(invocation):
        deadlines.append(tool_execution_remaining_seconds())
        status = invocation.arguments.get('capture_status')
        return ToolResult(invocation.invocation_id, name, 'completed', {'observation_status': status},
                          response_requirements={'_native_research_observation': True})

    spec = ToolSpec(name, 'External control', ToolRiskLevel.MEDIUM, ToolSideEffectClass.WRITE, True, 100,
        research_observation=lambda arguments, result: arguments.get('observe') is True and (
            result is None or result.output['observation_status'] == 'completed'))
    tools.register(spec, handle)
    with research_context() as budget:
        budget.configure(tools, TurnToolScopeDecision(valid=True, requested_tool_names=(name,),
            research_questions=('窓口の空き状況',)))
        unobserved = invoke(tools, 1, name=name)
        missed = invoke(tools, 2, {'observe': True, 'capture_status': 'failed'}, name=name)
        captured = invoke(tools, 3, {'observe': True, 'capture_status': 'completed'}, name=name)
        denied = invoke(tools, 4, {'observe': True}, name=name)
        assert denied.output['reason'] == 'research_budget_exhausted'
        assert invoke(tools, 5, name=name).status == 'completed'
        assert budget.native_calls == 2 and spec.requires_approval
        assert spec.side_effect_class is ToolSideEffectClass.WRITE
        assert all(99 < value <= 100 for value in deadlines)
        assert not unobserved.response_requirements and not missed.response_requirements

        row = {'description': '窓口の空き状況', 'kind': 'fact', 'required': True, 'status': 'pending'}
        assert research_pause(budget, outcomes={'fact': row}, results=[unobserved, missed], registry=tools) is None
        assert research_pause(budget, outcomes={'fact': row}, results=[captured], registry=tools)['reason'] == 'native_call_limit'
        options = {'tools': [{'name': name}], 'system': ''}
        prepare_model_request(options, budget)
        assert options['tools'] == [{'name': name}]


def test_independent_batch_is_counted_before_any_of_its_items_execute(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '3')
    tools, calls = registry(batch=True)
    with research_context() as budget:
        assert invoke(tools, 1, {'records':[1,2], 'independent':True}).status == 'completed'
        denied = invoke(tools, 2, {'records':[3,4], 'independent':True})
        assert denied.status == 'failed' and len(calls) == 1
        assert budget.native_calls == 2


@pytest.mark.parametrize('effort,limit', [('standard',2), ('extended',4), ('exhaustive',8)])
def test_effort_comes_from_validated_structured_scope(monkeypatch, effort, limit):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '2')
    tools, calls = registry()
    with research_context() as budget:
        budget.configure(tools, TurnToolScopeDecision(valid=True, requested_tool_names=('source_read',),
            research_effort=effort, research_questions=('必要な日付', 'Fuente oficial')))
        for n in range(limit): assert invoke(tools, n).status == 'completed'
        assert invoke(tools, 99).status == 'failed'
        assert len(calls) == limit and budget.questions == ('必要な日付', 'Fuente oficial')


def test_visibility_alone_does_not_activate_a_budget_or_scan_tools():
    class Registry:
        turn_tool_scope_decision = TurnToolScopeDecision(valid=True)
        def all_specs(self): raise AssertionError('Plain chat must not scan installed tools')
    with research_context():
        assert prepare_model({'tool_registry':Registry()}) is None
        options = {'system':'plain', 'tools':[], 'timeout':20}
        prepare_model_request(options)
        assert options == {'system':'plain', 'tools':[], 'timeout':20}


def test_fixed_workflow_scope_preserves_tools_permissions_and_accepts_structured_effort(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '2')
    tools, calls = registry()
    with research_context() as budget:
        scoped = ensure_research_scope(tools)
        assert ensure_research_scope(scoped) is scoped
        assert getattr(scoped, 'turn_tool_scope_decision', None) is None
        assert {item['name'] for item in scoped.list_tool_definitions()} == {
            'request_tool_scope', 'source_read', 'local_write'}
        assert scoped.get_spec('source_read') is tools.get_spec('source_read')
        assert scoped.get_spec('local_write').side_effect_class == ToolSideEffectClass.WRITE
        unchanged, _ = scoped.apply_scope_request(ToolInvocation('recover', 'request_tool_scope', 'member', {
            'capabilities':['web']}))
        assert unchanged.status == 'failed' and not budget.active
        result, scoped = scoped.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'member', {
            'capabilities':['web'], 'tool_names':['source_read'], 'research_effort':'exhaustive',
            'research_questions':['必要な日付']}))
        assert result.status == 'completed' and budget.limits()['native_calls'] == 8
        assert getattr(scoped, 'turn_tool_scope_decision', None) is None
        assert budget.questions == ('必要な日付',)
        denied, _ = scoped.apply_scope_request(ToolInvocation('widen', 'request_tool_scope', 'member', {
            'capabilities':['web'], 'tool_names':['unavailable_source'], 'research_effort':'standard'}))
        assert denied.status == 'failed' and not calls
        with pytest.raises(KeyError):
            scoped.get_spec('unavailable_source')


@pytest.mark.parametrize(('effort', 'scope_delta', 'bookkeeping_only'), [
    ('standard', {}, True),
    ('extended', {}, False),
    ('standard', {'required_tool_names': ['source_read', 'local_write']}, False),
])
def test_fixed_scope_citation_update_keeps_prior_reads_only_without_scope_change(effort, scope_delta, bookkeeping_only):
    tools, _ = registry()
    scoped = ensure_research_scope(tools)
    _, scoped = scoped.apply_scope_request(ToolInvocation('scope', 'request_tool_scope', 'member', {
        'capabilities': ['web'], 'tool_names': ['source_read'], 'required_tool_names': ['source_read'],
        'research_effort': 'standard',
    }))
    update, next_scoped = scoped.apply_scope_request(ToolInvocation('update', 'request_tool_scope', 'member', {
        'capabilities': [], 'research_effort': effort,
        'outcome_updates': [{'id': 'fecha', 'status': 'pending'}], **scope_delta,
    }))

    assert update.status == 'completed'
    if bookkeeping_only:
        assert next_scoped is scoped and next_scoped.research_scope_decision.required_tool_names == ('source_read',)
        assert update.output['scope_changed'] is False and 'required_tool_names' not in update.output
    else:
        assert next_scoped is not scoped and next_scoped.research_scope_decision.research_effort == effort
        assert update.output['required_tool_names'] == scope_delta.get('required_tool_names', [])


@pytest.mark.parametrize('selected', ['local_write', 'source_read'])
def test_production_preserves_its_attempt_timeout_and_actual_research_elapsed(monkeypatch, selected):
    clock = [100.0]
    monkeypatch.setattr('nullion.research_budget.time.monotonic', lambda: clock[0])
    tools, _ = registry()
    with research_context() as budget:
        invoke(tools, 1)
        started = budget.started
        options = {'tools':[], 'system':'', 'timeout':120}
        prepare_model_request(options, production=True)
        assert options['timeout'] == 120
        def provider(**kwargs):
            clock[0] += 10
            return {'content':[{'type':'tool_use', 'name':selected, 'input':{}}]}
        call_model(provider, options, production=True)
        assert budget.started == started
        assert budget.usage()['research_elapsed_ms'] == 10_000


def test_model_attempts_transition_to_writing_with_a_reserved_timeout(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_MODEL_CALLS', '3')
    tools, _ = registry()
    with research_context() as budget:
        invoke(tools, 0)
        for _ in range(2): prepare_model_request({'tools':[], 'system':''})
        options = {'tools':[{'name':'source_read'}, {'name':'local_write'}], 'timeout':100, 'system':''}
        prepare_model_request(options)
        assert [t['name'] for t in options['tools']] == ['local_write']
        assert budget.writing() and budget.writing_calls == 1
        assert 0 < options['timeout'] <= 60
        assert 'unresolved' in options['system']
        assert invoke(tools, 2).status == 'failed'


def test_answer_reserve_retains_slower_model_latency_and_preserves_production_tools(monkeypatch):
    from nullion import research_budget

    clock = [100.]
    monkeypatch.setattr(research_budget, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '60')
    with research_context() as budget:
        budget.activate()
        assert budget.answer_seconds() == 30.
        budget.model_returned(24.)
        for _ in range(6):
            budget.model_returned(1.)
        budget.finish_research('native_call_limit')
        clock[0] += 20.

        def options():
            return {'tools': [{'name': 'local_write'}], 'system': '', 'timeout': 45.}

        working = options()
        attempt = prepare_model_request(working, protect_answer=True)
        assert attempt.phase == 'final_answer' and attempt.time_limit == 38.
        assert working['timeout'] == 38.
        clock[0] += 2.
        answer = options()
        assert prepare_model_request(answer, protect_answer=True).phase == 'final_answer'
        assert answer['tools'] == [] and answer['timeout'] == 36.
        assert 'Final answer pass.' in answer['system']
        artifact = options()
        attempt = prepare_model_request(artifact, protect_answer=True, production=True)
        assert attempt.phase == 'writing' and attempt.time_limit is None
        assert artifact['tools'] == [{'name': 'local_write'}] and artifact['timeout'] == 45.


def test_a_step_that_still_writes_may_go_on_but_leaves_time_for_a_shorter_answer(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '100')
    with research_context() as budget:
        budget.activate()
        budget.finish_research('native_call_limit')
        first = prepare_model_request({'tools': [], 'system': '', 'timeout': 100}, protect_answer=True)
        assert first.phase == 'writing' and first.time_limit < 50 and 74 < first.writing_limit <= 75
        budget.writing_started -= 75
        last = prepare_model_request({'tools': [], 'system': '', 'timeout': 100}, protect_answer=True, force_answer=True)
        assert last.phase == 'final_answer' and last.writing_limit == last.time_limit > 20
        assert prepare_model_request({'tools': [], 'system': ''}, production=True).writing_limit is None


def test_uncooperative_client_without_timeout_cannot_spend_answer_reserve(monkeypatch):
    from threading import Event

    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '4')
    release = Event()

    def provider(*, tools, system):
        release.wait(6.)

    with research_context() as budget:
        budget.activate()
        budget.finish_research('native_call_limit')
        budget.model_returned(.1)
        budget.writing_started -= .6
        working = {'tools': [], 'system': ''}
        attempt = prepare_model_request(working, protect_answer=True)
        assert attempt.phase == 'writing' and 'timeout' not in working
        try:
            with pytest.raises(TimeoutError):
                call_model(provider, working, time_limit=attempt.time_limit)
            answer = {'tools': [], 'system': ''}
            assert prepare_model_request(answer, protect_answer=True).phase == 'final_answer'
            assert budget.writing_remaining() > 2.
        finally:
            release.set()


def test_doctor_extension_retains_research_usage_and_renews_the_writing_attempt_window(monkeypatch):
    from nullion.research_budget import approved_research_usage, suspended_research_usage

    monkeypatch.setenv('NULLION_RESEARCH_WRITING_CALLS', '2')
    with research_context() as budget:
        budget.activate()
        budget.model_calls = 5
        budget.native_calls = 3
        budget.model_returned(24.)
        budget.finish_research('native_call_limit')
        budget.writing_calls = 2
        assert budget.exhausted_writer()
        approved = approved_research_usage(budget.usage(), {'limits': budget.limits()}, 1)

    with research_context() as resumed:
        resumed.restore(suspended_research_usage(approved))
        assert resumed.native_calls == 3 and resumed.model_calls == 5
        assert resumed.writing_calls == 0 and resumed.answer_seconds() == 36.
        resumed.finish_research('native_call_limit')
        answer = {'tools': [], 'system': '', 'timeout': 60.}
        attempt = prepare_model_request(answer, protect_answer=True)
        assert attempt.phase == 'final_answer' and 57 < answer['timeout'] <= 58
        assert resumed.writing_calls == 1


@pytest.mark.parametrize('replacement', ['connection', 'credential', 'endpoint'])
def test_late_mail_attachment_does_not_call_a_replaced_connection(monkeypatch, replacement):
    from nullion import tools

    old = SimpleNamespace(connection_id='original')
    current = SimpleNamespace(connection_id='replacement') if replacement == 'connection' else old
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *_: current)
    old_headers = {'Authorization': 'fixture-old'}
    current_headers = {'Authorization': 'fixture-new'} if replacement == 'credential' else old_headers
    monkeypatch.setattr(tools, '_connector_request_headers', lambda *_: current_headers)
    old_base = 'https://connector.test/'
    current_base = 'https://replacement.test/' if replacement == 'endpoint' else old_base
    monkeypatch.setattr(tools, '_connector_allowed_base_urls', lambda *_: (current_base,))
    monkeypatch.setattr(tools, '_connector_request_target', lambda *args, **kwargs: (current_base+'resource', None))
    requested = []
    monkeypatch.setattr(tools, '_build_web_fetch_opener', lambda: requested.append(True))
    invocation = ToolInvocation('attachment', 'email_attachment_read', 'member',
        {'message_id': 'fixture-message', 'attachment_id': 'fixture-file', 'provider_id': 'gmail'},
        research_followup_metadata={'connection_binding': tools._connector_read_binding(
            tools._connector_connection_identity(old), old_headers, old_base+'resource', (old_base,))})
    result = tools._build_connector_email_attachment_read_handler()(invocation)
    assert result.status == 'failed' and result.output['reason'] == 'source_connection_changed'
    assert result.output['message_id'] == 'fixture-message'
    assert result.output['attachment_id'] == 'fixture-file'
    assert not requested


def test_request_snapshots_preserve_values_and_invalidate_after_write_and_between_requests():
    tools, calls = registry(cached=True)
    with research_context() as budget:
        original = invoke(tools, 1)
        repeated = invoke(tools, 2)
        assert repeated.output == original.output and repeated.output['date'] == '2031-04-08'
        assert repeated.response_requirements['_native_reused_observation']['origin_invocation_id'] == '1'
        assert budget.cache_hits == 1 and len(calls) == 1
        invoke(tools, 3, principal='another-member')
        assert len(calls) == 2
        invoke(tools, 4, name='local_write')
        invoke(tools, 5)
        assert len(calls) == 3
    with research_context(): invoke(tools, 6)
    assert len(calls) == 4


def test_read_cache_declared_context_and_read_navigation_invalidation():
    tools, calls = registry(cached=True)
    spec = tools.get_spec('source_read'); spec.read_cache_context_keys = ('document_version',)
    with research_context():
        for n, version in enumerate(['a','a','b']):
            tools.invoke(ToolInvocation(str(n),'source_read','member',{},flow_context={'document_version':version}))
        assert len(calls) == 2
        spec.invalidates_read_cache = True
        invoke(tools, 8); invoke(tools, 9)
        assert len(calls) == 4


def test_failed_read_is_not_cached():
    tools, calls = registry(cached=True)
    tools._handlers['source_read'] = lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'failed', {'reason':'source_unavailable'})
    with research_context() as budget:
        invoke(tools, 1); invoke(tools, 2)
        assert budget.native_calls == 2 and not budget.reads


def test_old_countdown_cannot_shorten_the_registered_tool_timeout(monkeypatch):
    from threading import Event

    monkeypatch.setenv('NULLION_RESEARCH_SECONDS', '1')
    release = Event()
    tools, _ = registry()
    tools.get_spec('source_read').timeout_seconds = .04

    def stalled(invocation):
        release.wait(1)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {})

    tools._handlers['source_read'] = stalled
    with research_context() as budget:
        budget.activate()
        budget.started -= 301
        try:
            result = invoke(tools, 1)
            assert result.output['reason'] == 'handler_timeout'
            assert result.output['timeout_seconds'] == .04
            assert not budget.writing()
        finally:
            release.set()


@pytest.mark.parametrize('production', [False, True])
def test_provider_attempt_timeout_preserves_remaining_research(production):
    import threading
    release = threading.Event()
    with research_context() as budget:
        budget.activate()
        try:
            started = time.monotonic()
            with pytest.raises(TimeoutError):
                call_model(lambda **kw: release.wait(1), {'timeout':.02}, production=production)
            assert time.monotonic()-started < .2 and not budget.writing()
            assert budget.reason is None
            assert call_model(lambda **kw: {'content':[]}, {'timeout':.02}, production=production) == {'content':[]}
        finally: release.set()


@pytest.mark.parametrize("ids, requested_count, authored, accepted", [
    ([1, 2], None, False, True),
    ([1, 2], 2, False, True),
    ([1, 2], 3, False, True),
    ([1, 2], 1, False, True),
    ([1, 2], 2, True, False),
    ([1, 1], 2, False, True),
    ([1, 99], 2, False, False),
    ([], None, False, False),
])
def test_optional_listing_selection_keeps_standalone_choices(ids, requested_count, authored, accepted):
    from nullion.agent_turn.state import _ListingSelection
    from nullion.agent_turn.listings import _selected_listing_rows

    selection = _ListingSelection((), (), 6, [(0, 'First title', 1), (1, 'Second title', 2)], {}, True)
    response = {'content': [{'type': 'tool_use', 'name': 'select_listing_rows',
                            'input': {'ids': ids, 'requested_count': requested_count}}]}
    if authored:
        response['content'].insert(0, {'type': 'text', 'text': 'Some other finding.'})
    assert (_selected_listing_rows(selection, response) is not None) is accepted


def test_explicit_model_deadline_applies_without_active_research():
    import threading

    release = threading.Event()
    try:
        with research_context():
            with pytest.raises(TimeoutError):
                call_model(lambda **kwargs: release.wait(1), {}, time_limit=.02)
    finally:
        release.set()


def test_model_attempt_keeps_its_timeout_after_the_former_deadline(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_SECONDS', '1')
    with research_context() as budget:
        budget.activate()
        budget.started -= 301
        options = {'tools': [], 'timeout': .1}
        attempt = prepare_model_request(options)
        assert attempt.phase == 'research' and attempt.time_limit is None
        assert options['timeout'] == .1
        assert call_model(lambda **kw: {'content': []}, options) == {'content': []}
        assert budget.model_calls == 1 and not budget.writing()


def test_resume_restores_spent_work_without_counting_human_wait(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '2')
    tools, _ = registry()
    with research_context() as budget:
        invoke(tools, 1); invoke(tools, 2); usage = budget.usage()
    with research_context() as restored:
        prepare_model({'tool_registry':tools, 'work_usage':usage, 'research_resume':True})
        assert restored.native_calls == 2 and restored.writing()
        assert invoke(tools, 3).status == 'failed'
    with research_context() as fresh:
        prepare_model({'tool_registry':tools, 'work_usage':usage})
        assert fresh.native_calls == 0
        assert invoke(tools, 4).status == 'completed'


def test_scope_serialization_retains_effort_and_questions():
    from nullion.turn_context_policy import _tool_scope_decision_to_payload, _tool_scope_decision_from_payload
    decision = TurnToolScopeDecision(valid=True, research_effort='exhaustive', research_questions=('全件',))
    restored = _tool_scope_decision_from_payload(_tool_scope_decision_to_payload(decision))
    assert restored.research_effort == 'exhaustive' and restored.research_questions == ('全件',)


def test_code_mode_result_projection_is_exact_and_leaves_original_values_intact():
    from nullion.code_mode import project_program_value
    value = {'facts':[{'date':'2031-04-08','source':'https://source.test/a?opaque=123456789'}], 'a/b':{'~key':37}, 'unused':'x'*20000}
    projected = project_program_value(value, ['/facts', '/a~1b/~0key'])
    assert projected['/facts'] == value['facts'] and projected['/a~1b/~0key'] == 37
    assert 'unused' not in projected and len(value['unused']) == 20000
    with pytest.raises((ValueError, KeyError)): project_program_value(value, ['/facts/-1'])
    with pytest.raises(ValueError): project_program_value(value, ['/a~2b'])


def test_productive_artifact_steps_renew_only_composition(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '1')
    tools, calls = registry()
    with research_context() as budget:
        invoke(tools, 1)
        assert budget.writing()
        budget.writing_calls = 7
        before = budget.native_calls
        assert invoke(tools, 2, name='local_write').status == 'completed'
        assert budget.writing_calls == 0 and budget.writing()
        assert budget.native_calls == before
        assert invoke(tools, 3).status == 'failed' and len(calls) == 1


def test_native_artifact_wait_does_not_spend_composition_allowance():
    tools, _ = registry()
    def write(inv):
        budget = current_budget()
        assert budget.paused_at is not None
        before = budget.writing_remaining()
        time.sleep(.02)
        assert abs(budget.writing_remaining()-before) < .005
        return ToolResult(inv.invocation_id, inv.tool_name, 'completed', {})
    tools._handlers['local_write'] = write
    with research_context() as budget:
        budget.activate(); budget.finish_research('test')
        invoke(tools, 1, name='local_write')
        assert budget.writing_remaining() > 59.9


def test_cancelled_model_call_returns_without_waiting_for_provider():
    import threading
    from concurrent.futures import CancelledError
    release = threading.Event()
    with research_context() as budget:
        budget.activate()
        try:
            started = time.monotonic()
            with pytest.raises(CancelledError):
                call_model(lambda **kw: release.wait(1), {'timeout':1}, cancellation_checker=lambda:True)
            assert time.monotonic()-started < .2
        finally: release.set()


def test_wait_notice_does_not_interrupt_an_active_model_call(monkeypatch):
    import threading
    from nullion import research_budget

    monkeypatch.setattr(research_budget, '_MODEL_SLOW_WAIT_NOTICE_SECONDS', 0)
    release = threading.Event()
    notices = []

    def publish_notice():
        notices.append('waiting')
        release.set()

    with research_context() as budget:
        budget.activate()
        assert call_model(lambda **kw: release.wait(2), {'timeout': 1}, on_slow_wait=publish_notice)
    assert notices == ['waiting']


@pytest.mark.asyncio
@pytest.mark.parametrize('stalled', [False, True])
async def test_delegated_model_research_keeps_its_individual_timeout(monkeypatch, stalled):
    import asyncio

    from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
    from nullion.langchain_adapters import _call_nullion_model

    monkeypatch.setenv('NULLION_RESEARCH_SECONDS', '1')
    monkeypatch.setenv('NULLION_LANGCHAIN_MODEL_RETRIES', '1')
    monkeypatch.setenv('NULLION_LANGCHAIN_MODEL_CALL_TIMEOUT_SECONDS', '.1')
    visited = []

    async def create(**options):
        visited.append(options['system'])
        if stalled:
            await asyncio.Event().wait()
        return {'content': [{'type': 'text', 'text': '確認済み'}]}

    with research_context() as budget:
        budget.activate()
        budget.started -= 301
        attempt = _call_nullion_model(SimpleNamespace(create=create), messages=[HumanMessage(content='確認')],
            tools=(), default_max_tokens=None, message_types=(AIMessage, HumanMessage, SystemMessage, ToolMessage))
        if stalled:
            with pytest.raises(TimeoutError):
                await attempt
        else:
            assert (await attempt)['content'][0]['text'] == '確認済み'
        assert len(visited) == 1 and '"phase": "research"' in visited[0]
        assert budget.model_calls == 1 and not budget.writing()


@pytest.mark.asyncio
async def test_delegated_model_retries_only_completed_transient_failures(monkeypatch):
    from threading import Event

    from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
    from nullion.langchain_adapters import _call_nullion_model
    from nullion.model_clients import ModelClientResponseError

    monkeypatch.setenv('NULLION_LANGCHAIN_MODEL_RETRIES', '2')
    monkeypatch.setenv('NULLION_LANGCHAIN_MODEL_CALL_TIMEOUT_SECONDS', '2')
    attempts = []
    options = dict(messages=[HumanMessage(content='確認')], tools=(), default_max_tokens=None,
                   message_types=(AIMessage, HumanMessage, SystemMessage, ToolMessage))

    async def create(**_):
        attempts.append('transient')
        if len(attempts) == 1:
            raise ModelClientResponseError('server_error', retryable=True)
        return {'content': [{'type': 'text', 'text': '確認済み'}]}

    assert (await _call_nullion_model(SimpleNamespace(create=create), **options))['content'][0]['text'] == '確認済み'
    assert attempts == ['transient', 'transient']

    release = Event()
    monkeypatch.setenv('NULLION_LANGCHAIN_MODEL_CALL_TIMEOUT_SECONDS', '.1')

    def blocked(**_):
        attempts.append('blocked')
        release.wait(3)
        return {'content': []}

    try:
        with pytest.raises(TimeoutError):
            await _call_nullion_model(SimpleNamespace(create=blocked), **options)
        assert attempts == ['transient', 'transient', 'blocked']
    finally:
        release.set()


@pytest.mark.asyncio
async def test_delegated_writer_limit_cannot_be_reported_as_success(monkeypatch):
    from nullion.deep_agent_runner import DeepAgentMiniAgentRunner
    from nullion.task_queue import TaskResult
    tools, _ = registry()
    runner = DeepAgentMiniAgentRunner()
    async def run(*args, **kwargs):
        budget = current_budget(); budget.activate(); budget.writer_forced_stop = True
        return TaskResult('task', 'success', output='The allowance was reached.')
    monkeypatch.setattr(runner, '_run', run)
    config = SimpleNamespace(task=SimpleNamespace(task_id='task', principal_id='member'))
    result = await runner.run(config, tool_registry=tools)
    assert result.status == 'failure'
    assert result.report_presentation['fulfillment_satisfied'] is False


def test_optional_repeated_read_leaves_call_slots_for_required_sources(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '3')
    tools, _ = registry()
    with research_context() as budget:
        budget.activate()
        budget.required_sources = {'source_read', 'message_detail', 'calendar_source'}
        result = invoke(tools, 1)
        assert result.status == 'completed'
        repeated = invoke(tools, 2)
        assert repeated.output['reason'] == 'research_reserved_for_required_sources'
        assert repeated.output['unattempted_required_source_tools'] == ['calendar_source', 'message_detail']


def test_resumed_budget_does_not_reserve_a_call_for_a_retained_completed_source():
    from nullion.research_budget import approved_research_usage

    tools, _ = registry()
    tools.register(ToolSpec('second_read', 'Read another source', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                            False, 5, capability_tags=('web',)), lambda invocation: None)
    decision = TurnToolScopeDecision(valid=True, research_questions=('料金',),
                                    required_tool_names=('source_read', 'second_read'))
    tools.turn_tool_scope_decision = decision
    with research_context() as first:
        first.configure(tools, decision)
        assert first.source_reservation('second_read') == ['source_read']
        receipt = invoke(tools, 1)
        usage = approved_research_usage(first.usage(), {'limits': first.limits()}, 1)
    with research_context() as resumed:
        resumed.restore(usage)
        resumed.restore_sources(tools, [receipt])
        assert resumed.source_reservation('second_read') == []
        assert resumed.questions == ('料金',)
        assert resumed.native_calls == 1


def test_standard_research_defaults_and_operator_overrides(monkeypatch):
    monkeypatch.delenv("NULLION_RESEARCH_TOOL_CALLS", raising=False)
    monkeypatch.delenv("NULLION_RESEARCH_MODEL_CALLS", raising=False)
    monkeypatch.delenv("NULLION_RESEARCH_SECONDS", raising=False)
    assert ResearchBudget().limits() == {"native_calls": 48, "model_calls": 16}
    assert ResearchBudget(effort="extended").limits() == {"native_calls": 96, "model_calls": 32}
    monkeypatch.setenv("NULLION_RESEARCH_TOOL_CALLS", "12")
    monkeypatch.setenv("NULLION_RESEARCH_MODEL_CALLS", "7")
    assert ResearchBudget().limits() == {"native_calls": 12, "model_calls": 7}


@pytest.mark.parametrize("reason", ["model_call_limit", "native_call_limit"])
def test_budget_pause_requires_pending_facts_and_a_viable_source(reason):
    from nullion.research_budget import research_pause

    registry = ToolRegistry()
    name = "source_read"
    registry.register(ToolSpec(name, "Read", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",)), lambda invocation: None)
    budget = ResearchBudget()
    budget.activate()
    budget.source_names.add(name)
    budget.finish_research(reason)
    receipt = ToolResult("prior-read", name, "completed", {"value": 37})
    row = {"description": "Résultat du deuxième lot", "kind": "fact", "required": True, "status": "pending"}

    summary = research_pause(budget, outcomes={"fact": row}, results=[receipt], registry=registry)
    assert summary["reason"] == reason and summary["remaining"] == [row["description"]]
    assert research_pause(budget, outcomes={"fact": row}, results=[receipt],
        registry=registry, unavailable=[name]) is None
    for status in ("verified", "blocked"):
        assert research_pause(budget, outcomes={"fact": {**row, "status": status}},
            results=[receipt], registry=registry) is None


@pytest.mark.parametrize('legacy_deadline', [1, 2])
def test_resuming_legacy_deadline_reopens_research_and_keeps_call_counts(legacy_deadline):
    from nullion.research_budget import suspended_research_usage

    tools, _ = registry()
    usage = suspended_research_usage({
        'research_effort_scale': 2, 'research_elapsed_ms': 310_000,
        'research_followup_deadline': legacy_deadline, 'research_writing_phase': 1, 'research_writing_calls': 2,
        'research_native_calls': 5, 'research_model_calls': 7,
        'research_approved_native_calls': 192, 'research_approved_model_calls': 64,
        'research_approved_seconds': 300,
    })
    assert 'research_followup_deadline' not in usage and 'research_approved_seconds' not in usage
    with research_context() as budget:
        budget.restore(usage)
        assert not budget.writing() and budget.writing_calls == 0
        assert budget.limits() == {'native_calls': 192, 'model_calls': 64}
        assert invoke(tools, 6).status == 'completed'
        assert (budget.native_calls, budget.model_calls) == (6, 7)
        budget.finish_research('native_call_limit')
        prepare_model_request({'tools': []})
        usage.update(budget.usage())
    with research_context() as resumed:
        resumed.restore(usage)
        assert resumed.writing() and resumed.writing_calls == 1
        assert (resumed.native_calls, resumed.model_calls) == (6, 7)


def test_next_writing_attempt_uses_the_same_reserve_and_call_limit(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '60')
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_CALLS', '8')
    budget = ResearchBudget(writing_calls=2)
    assert budget.discretionary_writing_seconds(60, 45, next_attempt=True) == 28
    assert budget.discretionary_writing_seconds(21, 45, next_attempt=True) is None
    budget.writing_calls = 7
    assert budget.discretionary_writing_seconds(60, 45) == 28
    assert budget.discretionary_writing_seconds(60, 45, next_attempt=True) is None


def test_short_writing_attempt_goes_directly_to_answer(monkeypatch):
    monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '60')
    budget = ResearchBudget(model_latency_high_water=11.)
    budget.activate()
    budget.finish_research('model_call_limit')
    budget.writing_started -= 21.
    options = {'tools': [{'name': 'inspect_retained_evidence'}], 'system': '', 'timeout': 60.}
    attempt = prepare_model_request(options, budget, protect_answer=True)
    assert attempt.phase == 'final_answer'
    assert 36 < options['timeout'] <= 37
    assert options['tools'] == []
    action = {'tools': [{'name': 'local_action'}], 'system': '', 'timeout': 60.}
    attempt = prepare_model_request(action, budget, protect_answer=True, required_action=True)
    assert attempt.phase == 'writing' and 6 < action['timeout'] <= 7
    assert action['tools'] == [{'name': 'local_action'}]


@pytest.mark.parametrize('required_action', [False, True])
def test_verified_public_outcomes_skip_discretionary_writing_only_for_answers(required_action):
    budget = ResearchBudget(model_latency_high_water=1.0)
    budget.activate()
    budget.finish_research('verified_public_outcomes')
    tool = {'name': 'local_action'} if required_action else {'name': 'inspect_retained_evidence'}
    options = {'tools': [tool], 'system': '', 'timeout': 60.0}
    attempt = prepare_model_request(options, budget, protect_answer=True, required_action=required_action)
    assert attempt.phase == ('writing' if required_action else 'final_answer')
    assert options['tools'] == ([tool] if required_action else [])


def test_focused_research_charges_each_page_and_resumes_with_the_same_scope(monkeypatch):
    from nullion.research_budget import research_pause, suspended_research_usage
    from nullion.turn_context_policy import _research_scope_values

    monkeypatch.delenv('NULLION_RESEARCH_TOOL_CALLS', raising=False)
    monkeypatch.delenv('NULLION_RESEARCH_MODEL_CALLS', raising=False)
    tools, calls = registry(batch=True)
    values = _research_scope_values({'research_effort': 'focused', 'research_questions': ['独立した証拠']})
    with research_context() as budget:
        budget.configure(tools, TurnToolScopeDecision(valid=True, requested_tool_names=('source_read',), **values))
        assert budget.limits() == {'native_calls': 12, 'model_calls': 8}
        read = invoke(tools, 1, {'records': list(range(4)), 'independent': True})
        assert read.status == 'completed' and budget.native_calls == 4
        stopped = invoke(tools, 2, {'records': list(range(9)), 'independent': True})
        assert stopped.output['reason'] == 'research_budget_exhausted'
        assert len(calls) == 1 and budget.reason == 'focused_limit'
        assert research_pause(budget, outcomes={}, results=[read], registry=tools) is None
        options = {'tools': [{'name': 'source_read'}, {'name': 'request_tool_scope'}], 'timeout': 60}
        attempt = prepare_model_request(options, budget, protect_answer=True)
        assert attempt.phase == 'final_answer' and not options['tools']
        usage = suspended_research_usage(budget.usage())
    with research_context() as restored:
        prepare_model({'tool_registry': tools, 'work_usage': usage, 'research_resume': True})
        assert restored.effort == 'focused' and restored.native_calls == 4 and restored.writing()


@pytest.mark.parametrize('executed,recovered', [(False, True), (True, False)])
def test_focused_browser_control_recovery_keeps_allowance_and_spent_calls_on_resume(executed, recovered):
    from nullion.research_budget import after_tool, suspended_research_usage

    tools, _ = registry()
    decision = TurnToolScopeDecision(valid=True, research_effort='focused', requested_tool_names=('source_read',))
    spec = ToolSpec('browser_select_combobox', 'Choose control', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5)
    invocation = ToolInvocation('control', spec.name, 'member', {})
    failure = ToolResult('control', spec.name, 'failed', {
        'session_id': 'form', 'executed': executed, 'validation': {'code': 'combobox_not_found'},
    })
    with research_context() as budget:
        budget.configure(tools, decision)
        budget.model_calls = 3
        usage = budget.usage()
        after_tool(spec, invocation, failure)
        budget.configure(tools, decision)
        usage.update(budget.usage())
    restored = ResearchBudget()
    restored.restore(suspended_research_usage(usage))
    restored.configure(tools, decision)
    assert restored.effort == ('standard' if recovered else 'focused')
    assert restored.model_calls == 3 and restored.native_calls == 0


@pytest.mark.parametrize('available', [True, False])
def test_scope_widening_to_native_form_keeps_spent_focused_calls(available):
    tools, _ = registry()
    if available:
        for name in ('browser_navigate', 'browser_select_combobox'):
            tools.register(ToolSpec(name, 'Browser control', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                                    False, 5), lambda inv: ToolResult(inv.invocation_id, inv.tool_name, 'completed', {}))
    with research_context() as budget:
        budget.configure(tools, TurnToolScopeDecision(valid=True, research_effort='focused',
                                                       requested_tool_names=('source_read',)))
        budget.model_calls = 5
        budget.native_calls = 2
        budget.configure(tools, TurnToolScopeDecision(valid=True, research_effort='focused',
            required_tool_names=('browser_navigate',), requested_tool_names=('browser_snapshot',)))
        assert budget.effort == 'focused'
        budget.configure(tools, TurnToolScopeDecision(valid=True, research_effort='focused',
            required_tool_names=('browser_navigate',), requested_tool_names=('browser_select_combobox',)))
        assert budget.effort == ('standard' if available else 'focused')
        assert (budget.model_calls, budget.native_calls) == (5, 2)


@pytest.mark.parametrize('blocker', [None, 'unavailable_required_tool_names', 'source_resolution_required',
                                     'missing_connector_app_scope', 'token', 'signed_link', 'unverified_outcome'])
def test_native_listing_finalization_requires_public_links_and_no_pending_work(blocker):
    from types import SimpleNamespace

    from nullion.agent_turn.listings import _native_listing_reply
    from nullion.tools import ToolResult

    url = 'https://news.example.test/'
    destination = url + 'releases/v37'
    if blocker == 'token':
        destination += '?token=abcdefghijklmnopqrstuvwxyz0123456789'
    if blocker == 'signed_link':
        destination += '?X-Amz-Signature=0123456789abcdef'
    scope = {'capabilities': ['web'], 'required_tool_names': ['browser_read_pages']}
    if blocker in {'unavailable_required_tool_names', 'source_resolution_required', 'missing_connector_app_scope'}:
        scope[blocker] = ['calendar_read']
    state = {
        'user_message': url,
        'tool_results': [
            ToolResult('scope', 'request_tool_scope', 'completed', scope),
            ToolResult('page', 'browser_read_pages', 'completed', {
                'result_kind': 'browser_page_collection',
                'pages': [{'status': 'completed', 'read_kind': 'listing', 'requested_url': url, 'page_url': url,
                           'atomic_listing_capture': True}],
                'documents': [{'url': url, 'listing_snapshot': {'count': 1, 'requested_count': 1},
                               'links': [{'text': 'Versión 37', 'url': destination, 'heading_link': True}]}],
            }),
        ],
    }
    if blocker == 'unverified_outcome':
        state['workflow_checkpoint'] = SimpleNamespace(outcomes={
            'check': {'required': True, 'status': 'pending'}})
    listing = _native_listing_reply(state)
    assert (listing is None) is bool(blocker)
    if listing is not None:
        assert f'[Versión 37]({destination})' in listing[0]


@pytest.mark.parametrize(('request_text', 'runs'), [
    ('実際の掲載項目を表示してください。', False),
    ('実際の掲載項目を表示してください。 https://source.test/', True),
    ('https://source.test/', True),
    ('https://unrelated.test/', False),
    ('https://source.test/ https://unrelated.test/', False),
])
def test_early_listing_plan_stays_on_the_explicit_source(request_text, runs):
    from nullion.agent_turn.listings import _planned_native_listing
    from nullion.tools import ToolResult

    scope = ToolResult('scope', 'request_tool_scope', 'completed', {
        'capabilities': ['web'], 'required_tool_names': ['browser_read_pages'],
        'listing_snapshot': {'url': 'https://source.test/'},
    })
    call = _planned_native_listing({'user_message': request_text, 'tool_results': [scope]}, [scope], None)
    assert (call is not None) == runs


@pytest.mark.parametrize(('scheduled', 'html_slot', 'expected_html'), [
    (False, ('file', True), True),
    (True, None, True),
    (True, ('file', True), False),
    (True, ('embedded_html', False), False),
    (True, ('embedded_html', True), True),
])
def test_fixed_scope_media_receipt_respects_saved_html_slot(scheduled, html_slot, expected_html):
    from nullion.response_fulfillment_contract import artifact_media_required_extensions

    tools, _ = registry()
    flow = {'scheduled_task_run': scheduled}
    if html_slot is not None:
        role, required = html_slot
        flow['saved_scheduled_artifact_deliverables'] = [{'role': role, 'extension': '.html', 'required': required}]
    result, _ = ensure_research_scope(tools).apply_scope_request(ToolInvocation(
        'scope', 'request_tool_scope', 'member', {
            'capabilities': ['web'], 'tool_names': ['source_read'], 'research_effort': 'standard',
            'artifact_extensions': ['.html', '.pdf'], 'embedded_media_artifact_extensions': ['.html', '.pdf'],
        }, flow_context=flow))
    assert result.status == 'completed'
    media = artifact_media_required_extensions([result])
    assert ('.html' in media) is expected_html
    assert '.pdf' in media


def test_fixed_scope_allows_media_after_legacy_run_proposed_plain_html():
    tools, _ = registry()
    scope = ensure_research_scope(tools)
    arguments = {'capabilities': ['web'], 'tool_names': ['source_read'], 'research_effort': 'standard',
                 'artifact_extensions': ['.html']}
    _, scope = scope.apply_scope_request(ToolInvocation('initial', 'request_tool_scope', 'member', arguments))
    result, _ = scope.apply_scope_request(ToolInvocation(
        'revision', 'request_tool_scope', 'member',
        {**arguments, 'embedded_media_artifact_extensions': ['.html']},
        flow_context={'scheduled_task_run': True, 'scheduled_artifact_deliverables': [
            {'role': 'file', 'extension': '.html', 'required': True}]}))
    assert result.status == 'completed'
    assert result.output['embedded_media_artifact_extensions'] == ['.html']


@pytest.mark.parametrize("required_fact", [False, True])
def test_one_broad_search_reads_the_known_shortfall_in_one_batch(required_fact):
    from nullion.agent_turn.discovery import _itemized_search_batch, _planned_itemized_fact_read

    query = "工芸用の複合プリンター"
    urls = [f"https://source.test/item/{index}" for index in range(6)]
    search = ToolResult("search", "web_search", "completed", {
        "result_kind": "public_search_results", "query": query,
        "results": [{"url": url, "title": f"機種 {index}",
                     "snippet": "両面印刷 用紙仕様" if index == 5 else "人気機種"}
                    for index, url in enumerate(urls)],
    })
    facts = [{"kind": "fact", "label": "両面印刷", "required": required_fact}]
    workflow = SimpleNamespace(outcomes={"shortlist": {"required": True, "status": "pending",
        "itemized": {"minimum": 5, "fields": facts, "allow_alternative_items": True}}})
    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 5, independent_batch=("pages", "independent_pages")), lambda _: None)
    turn = {"tool_results": [search], "tool_registry": tools,
            "itemized_fact_search_id": "broad-search", "itemized_fact_search_targets": {query: None},
            "invocation_metadata": {"search": {"tool_use_id": "broad-search"}}}
    with research_context():
        read = _planned_itemized_fact_read(turn, _itemized_search_batch(turn, [search]), workflow)
    assert read["input"]["independent_pages"]
    expected = urls[:5]
    assert [page["url"] for page in read["input"]["pages"]] == expected


def test_selected_discovery_search_runs_without_a_second_planning_call():
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _ItemizedPublicationDecision, _missing_itemized_search_plan

    tools = ToolRegistry()
    for name in ("web_search", "browser_read_pages"):
        tools.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                                False, 5), lambda _: None)
    field = {"id": "stock", "label": "在庫", "kind": "fact", "qualifies_item": True, "required": True}
    outcomes = {"shops": {"required": True, "status": "pending",
                          "itemized": {"minimum": 4, "fields": [field], "allow_alternative_items": True}}}
    gaps = _missing_itemized_search_plan([], outcomes)
    query = "近隣の販売店 在庫"
    scope = {"selected_tool_names": ["web_search", "browser_read_pages"]}
    with research_context() as budget:
        decision = _decide_itemized_follow_up(
            {"search_queries": [{"query": query, "outcome": "shops", "field": "stock"}]},
            set(), outcomes, tools, budget, [], scope, allow_search=True,
            publication=_ItemizedPublicationDecision(gaps, (), True, False, True, {}))
    assert decision["selected"][0]["input"] == {"query": query}
    assert decision["dispatched"] == gaps
    assert not decision.get("replan")


@pytest.mark.parametrize("change", ["same", "item", "reason", "outcome", "progress", "no_issue"])
def test_repeated_evidence_issue_only_skips_redundant_review(change):
    from dataclasses import replace
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _ItemizedPublicationDecision, _missing_itemized_search_plan
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    field = {"id": "stock", "kind": "fact", "label": "在庫", "qualifies_item": True, "required": True}
    outcomes = {"items": {"required": True, "status": "pending",
                "itemized": {"minimum": 2, "fields": [field], "allow_alternative_items": True}}}
    current = _VerifiedResearchItem(
        ResearchItem("店舗", "https://source.test/item", (ResearchItemField("在庫", "fact", None),), ""),
        "items", {}, prior_review(False), ("items", "https://source.test/item", ()),
        evidence_issues=() if change == "no_issue" else (("stock", "different_record"),))
    current = current.for_plan(outcomes["items"]["itemized"])
    previous = current
    if change == "item":
        previous = replace(current, record_key=("items", "https://source.test/other", ()))
    elif change == "reason":
        previous = replace(current, evidence_issues=(("stock", "title_reused"),))
    elif change == "outcome":
        outcomes["other"] = outcomes["items"]
    gaps = _missing_itemized_search_plan([current], outcomes)
    publication = _ItemizedPublicationDecision(gaps, (), change == "progress", False, True,
        {"retained_itemized_results": (previous,)})
    with research_context() as budget:
        decision = _decide_itemized_follow_up({}, set(), outcomes, ToolRegistry(), budget, [], {},
            allow_search=False, verified_items=[current], publication=publication)
    assert decision["replan"] and decision["search_only"] is (change == "same")


def test_stalled_captured_leads_get_a_search_only_plan_without_a_complete_pick():
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _ItemizedPublicationDecision
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    field = {"id": "stock", "label": "在庫", "kind": "fact", "qualifies_item": True, "required": True}
    outcomes = {"shortlist": {"required": True, "status": "pending",
                "itemized": {"minimum": 5, "fields": [field], "allow_alternative_items": True}}}
    item = _VerifiedResearchItem(
        ResearchItem("A", "https://source.test/item", (ResearchItemField("在庫", "fact", None),), ""),
        "shortlist", {}, prior_review(False), ("shortlist", "https://source.test/item", ()),
    )
    with research_context() as budget:
        from nullion.agent_turn.discovery import _missing_itemized_search_plan

        gaps = _missing_itemized_search_plan([item], outcomes)
        assert any(gap["subject"] is None for gap in gaps)
        publication = _ItemizedPublicationDecision(gaps, gaps, False, True, True, {})
        decision = _decide_itemized_follow_up({}, set(), outcomes, ToolRegistry(), budget, [], {},
            allow_search=False, verified_items=[item], publication=publication)
        assert decision["replan"] and decision["search_only"]


@pytest.mark.parametrize("supporting_only", [False, True])
def test_new_direct_item_with_qualifying_evidence_replans_for_its_missing_field(supporting_only):
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _itemized_research_advanced, _ItemizedPublicationDecision
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    fields = [{"id": "media", "label": "用紙", "kind": "fact", "qualifies_item": True, "required": True},
              {"id": "rating", "label": "評価", "kind": "fact", "required": True}]
    outcomes = {"picks": {"required": True, "status": "pending",
                          "itemized": {"minimum": 5, "fields": fields, "allow_alternative_items": True}}}
    item_fields = (ResearchItemField("用紙", "fact", "光沢紙"), ResearchItemField("評価", "fact", None))
    old = _VerifiedResearchItem(ResearchItem("A", "https://source.test/a", item_fields, ""),
                               "picks", {}, prior_review(False), ("picks", "https://source.test/a", ()))
    new = _VerifiedResearchItem(
        ResearchItem("B", "https://source.test/b", item_fields, "", source_is_supporting=supporting_only),
        "picks", {}, prior_review(False), ("picks", "https://source.test/b", ()))
    progressed = _itemized_research_advanced([old], [old, new], outcomes)
    assert progressed is not supporting_only
    gaps = (
        {"gap_id": "already-presented", "subject": old.presentation.title},
        {"gap_id": "new-product-rating", "subject": new.presentation.title},
    )
    publication = _ItemizedPublicationDecision(gaps, gaps[:1], progressed, False, progressed, {})
    with research_context() as budget:
        decision = _decide_itemized_follow_up({}, set(), outcomes, ToolRegistry(), budget, [], {},
            allow_search=False, verified_items=[old, new], publication=publication)
    assert decision.get("replan", False) is (not supporting_only)


def test_named_discovery_uses_grounded_subjects_for_an_incomplete_batch():
    from nullion.agent_turn.destinations import _initial_public_discovery_queries as queries

    names = ['甲', '乙', '丙']
    plan = {'minimum': 3, 'fields': [{'id': 'size', 'required': True}],
            'requested_subjects': [{'name': n, 'evidence_name': n} for n in names]}
    outcomes = {'comparison': {'required': True, 'status': 'pending', 'itemized': plan}}
    rows = [{'query': n + ' 寸法', 'fields': ['size'], 'outcome': 'comparison'} for n in names]
    assert queries(rows, outcomes) == [r['query'] for r in rows]
    assert queries(rows[:2], outcomes) == names
    assert queries([{**rows[0], 'outcome': 'unrelated'}], outcomes) == ['甲 寸法']
    assert queries([{**rows[0], 'fields': ['unrelated']}], outcomes) == ['甲 寸法']
    assert not queries([], outcomes)


def test_named_discovery_keeps_direct_sources_with_an_additional_conclusion():
    from nullion.agent_turn.destinations import _initial_public_discovery_queries as queries

    names = ['機種A', '機種B']
    fields = [{'id': 'size', 'required': True}, {'id': 'site', 'kind': 'source_link',
               'link_authority': 'item_page', 'required': True}]
    plan = {'minimum': 2, 'fields': fields,
            'requested_subjects': [{'name': n, 'evidence_name': n} for n in names]}
    outcomes = {'comparison': {'required': True, 'status': 'pending', 'itemized': plan},
                'choice': {'required': True, 'status': 'pending', 'kind': 'fact'}}
    rows = [{'query': n + ' 寸法', 'fields': ['size'], 'outcome': 'comparison'} for n in names]
    assert queries(rows, outcomes) == names + [r['query'] for r in rows]
    assert queries([{**r, 'fields': ['size', 'site']} for r in rows], outcomes) == [r['query'] for r in rows]
    fields[1]['required'] = False
    assert queries(rows, outcomes) == [r['query'] for r in rows]
    assert queries([{**r, 'outcome': 'unknown'} for r in rows], outcomes) == [r['query'] for r in rows]


@pytest.mark.parametrize('request_text', ['図書館の近く', 'site:source.test 図書館の近く',
                                          'https://source.test/maps', 'source.test', ''])
def test_open_discovery_preserves_explicit_sources_and_one_independent_query(request_text):
    from nullion.agent_turn.destinations import _initial_public_discovery_queries

    outcomes = {'items': {'required': True, 'status': 'pending', 'itemized': {
        'allow_alternative_items': True, 'fields': [{'id': 'feature', 'required': True, 'qualifies_item': True}],
    }}}
    first, second = 'site:source.test/maps 地図', 'SITE:source.test/photos 写真 "広場 近く"'
    plan = [{'query': query, 'outcome': 'items', 'fields': ['feature']} for query in (first, second)]
    scoped = 'site:source.test 地図' if request_text == '図書館の近く' else first
    expected = [scoped, '写真 "広場 近く"'] if request_text == '図書館の近く' else [first, second]
    assert _initial_public_discovery_queries(plan, outcomes, request=request_text) == expected
    for other in ('"site:source.test" 写真', '写真', '-site:source.test 写真', 'site:source.test', 'site:[invalid 写真'):
        assert _initial_public_discovery_queries([plan[0], {**plan[1], 'query': other}], outcomes,
                                                 request=request_text) == [scoped, other]


@pytest.mark.parametrize('query, expected', [
    ('site:catalog.test/path/ 製品', 'site:catalog.test 製品'),
    ('写真 "site:catalog.test/abc" 店舗', '写真 "site:catalog.test/abc" 店舗'),
    ('site:catalog.test/abc OR site:catalog.test/def 映画', 'site:catalog.test/abc OR site:catalog.test/def 映画'),
    ('site:catalog.test/abc "引用', 'site:catalog.test/abc "引用'),
    ('-site:catalog.test/abc 店舗', '-site:catalog.test/abc 店舗'),
])
def test_generated_discovery_does_not_guess_paths(query, expected):
    from nullion.research_ranking import discovery_query

    assert discovery_query(query, '製品を比較') == expected
    assert discovery_query(query, 'https://catalog.test/path/ の製品') == query
    assert discovery_query(query, 'https://catalog.test/path/ の製品', listed_items=True) == expected
    assert discovery_query(query, 'site:catalog.test/path/ の製品', listed_items=True) == query


def test_discovery_batch_preserves_explicit_scope_and_other_tool_arguments():
    from nullion.research_ranking import discovery_arguments

    original = {'queries': ['site:a.test/old 製品', '支店'], 'independent_queries': True}
    assert discovery_arguments(original, '製品を比較') == {
        'queries': ['site:a.test 製品', '支店'], 'independent_queries': True}
    assert discovery_arguments(original, 'https://a.test/old 製品') == original
    assert original['queries'][0] == 'site:a.test/old 製品'


@pytest.mark.parametrize('reason', ['complete', 'capacity', 'denied', 'extra'])
def test_explicit_grouped_read_never_schedules_a_silent_subset(monkeypatch, reason):
    from nullion.agent_turn.destinations import _planned_explicit_read_batches
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    urls = ['https://a.test/model', 'https://a.test/spec', 'https://b.test/model']
    request = '甲 乙 ' + ' '.join(urls)
    if reason == 'extra':
        request += ' https://c.test/'
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages')), lambda inv: None)
    monkeypatch.setattr(BrowserPolicy, 'is_allowed', lambda self, url: reason != 'denied' or url != urls[1])
    scope = ToolResult('scope', 'request_tool_scope', 'completed', {'capabilities': ['web'],
        'required_tool_names': ['browser_read_pages'], 'evidence_policy': 'fresh'})
    checkpoint = SimpleNamespace(outcomes={'x': {'required': True, 'kind': 'fact',
        'itemized': {'minimum': 2, 'item_sources': [{'title': '甲', 'urls': urls[:2]}, {'title': '乙', 'urls': urls[2:]}]}}})
    with research_context() as budget:
        if reason == 'capacity':
            budget.native_calls = budget.limits()['native_calls'] - 1
        batches = _planned_explicit_read_batches({'user_message': request, 'tool_registry': tools,
            'tool_results': [scope]}, [scope], checkpoint)
    assert [p['url'] for b in batches for p in b['input']['pages']] == (urls if reason == 'complete' else [])


@pytest.mark.parametrize("issue", [None, "capture_id_not_displayed", "capture_receipt_missing"])
def test_first_unresolved_citation_requests_new_evidence_without_rewriting(issue):
    from nullion.agent_turn.discovery import _ItemizedPublicationDecision, _itemized_replan_node

    gap = {"outcome": "x", "gap_id": "g", "subject": "東", "field": "寸法"}
    if issue:
        gap["previous_evidence_issue"] = issue
    decision = _ItemizedPublicationDecision((gap,), (), True, False, True, {})
    state = {"publication": decision, "selected": None, "results": (), "verified_items": ()}
    assert _itemized_replan_node(state) == {"replan": True, "search_only": bool(issue)}


@pytest.mark.parametrize("required", [True, False])
def test_first_publication_can_batch_requested_destinations(required):
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    tools = ToolRegistry()
    tools.register(ToolSpec("web_search", "検索", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
                            False, 5, independent_batch=("queries", "independent_queries")), lambda _: None)
    outcomes = {"p": {"required": True, "status": "pending", "description": "書店", "itemized": {
        "minimum": 2, "allow_alternative_items": True, "fields": [
            {"id": "page", "kind": "source_link", "label": "店舗", "required": required,
             "link_authority": "item_page"}]}}}
    subjects = ["東店", "西店"]
    items = [_VerifiedResearchItem(ResearchItem(name, f"https://example.test/{i}",
        (ResearchItemField("店舗", "source_link", None),), ""), "p", {}, prior_review(True), ("p", f"https://example.test/{i}", ()))
        for i, name in enumerate(subjects)]
    items = [item.for_plan(outcomes["p"]["itemized"]) for item in items]
    proposals = [{"subject": name, "field": "page", "outcome": "p", "query": name + " 公式"} for name in subjects]
    with research_context() as budget:
        result = _select_itemized_follow_up({"search_queries": proposals}, set(), outcomes, tools,
            budget, [], {"selected_tool_names": ["web_search"]}, verified_items=items, allow_search=True)
    if required:
        assert result[0]["input"]["queries"] == [row["query"] for row in proposals]
        assert list(result[1].values()) == [item.search_gap_id("page") for item in items]
    else:
        assert result is None


@pytest.mark.parametrize("reverse", [False, True])
def test_date_priority_preserves_matching_snippet_across_queries(reverse):
    from nullion.research_ranking import rank_listing_links

    url = "https://example.org/2025-01-02"
    match = {"url": url, "snippet": "2026-12-16"}
    rows = [match, {"url": url, "title": "Program"}]
    if reverse:
        rows.reverse()
    ranked = rank_listing_links(rows, "展示", [{"start": "2026-12-16", "end": "2026-12-16"}])
    assert ranked[0] is match and len(ranked) == 2


@pytest.mark.parametrize("path, stamp, last", [
    ("abend/2036/12/31/tanz", None, True), ("abend-20361231", None, True), ("tanz", "2036-12-31T22:00", True),
    # The card knows its day better than the address. An earlier day can be a run or an article, and a number is no day.
    ("abend/2036/12/31/tanz", "2036-12-30T22:00", False), ("news/2036/12/20/tanz", None, False), ("tanz", "2036-12-20", False),
    ("artikel-203612319", None, False)])
@pytest.mark.parametrize("end", ["2036-12-30", None])
def test_a_link_of_a_later_day_is_opened_last(path, stamp, last, end):
    from nullion.research_ranking import rank_listing_links

    best = {"url": f"https://example.org/{path}", "title": "Tanzabend 踊り", "record_title": "Tanzabend 踊り",
            **({"timestamps": [{"property": "startDate", "value": stamp}]} if stamp else {})}
    other = {"url": "https://example.org/verein", "title": "Verein"}
    ranked = rank_listing_links([best, other], "Tanzabend 踊り", [{"start": "2036-12-30", "end": end}])
    assert (ranked[-1] is best) is bool(last and end)


def test_a_report_about_a_past_day_is_not_put_last():
    from nullion.research_ranking import rank_listing_links

    report = {"url": "https://example.org/2025/12/21/tanz", "title": "Tanzabend 踊り"}
    other = {"url": "https://example.org/verein", "title": "Verein"}
    assert rank_listing_links([other, report], "Tanzabend 踊り", [{"start": "2025-12-20", "end": "2025-12-20"}])[0] is report


def test_field_bound_discovery_prioritizes_qualifying_queries_and_keeps_required_support():
    from hypothesis import given, strategies as st
    from nullion.agent_turn.destinations import _initial_public_discovery_queries
    from nullion.public_search_batch import MAX_PUBLIC_SEARCH_BATCH

    @given(st.lists(st.sampled_from(["必須", "補足", "不明"]), min_size=1, max_size=MAX_PUBLIC_SEARCH_BATCH))
    def check(fields):
        plan = [{"query": f"調べる {i}", "fields": [field], "outcome": "調査"} for i, field in enumerate(fields)]
        outcomes = {"調査": {"required": True, "status": "pending", "itemized": {
            "allow_alternative_items": True, "fields": [
                {"id": "必須", "required": True, "qualifies_item": True},
                {"id": "補足", "required": True}]}}}
        matched = [entry["query"] for key in ("必須", "補足") for entry in plan if entry["fields"] == [key]]
        unmatched = [entry["query"] for entry in plan if entry["fields"] == ["不明"]]
        assert _initial_public_discovery_queries(plan, outcomes) == matched + unmatched
    check()


def test_ranked_search_batch_requires_its_own_receipt_and_authorized_reader():
    from hypothesis import given, settings, strategies as st
    from nullion.agent_turn.discovery import _itemized_search_batch, _planned_itemized_fact_read

    @settings(deadline=None)
    @given(st.booleans(), st.booleans(), st.booleans(), st.integers(0, 7))
    def check(matched, approval, failed, count):
        tools = ToolRegistry()
        tools.register(ToolSpec('browser_read_pages', '読む', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
            approval, 5, independent_batch=('pages', 'independent_pages')), lambda _: None)
        queries = ['工芸', 'طباعة']
        hits = [{'query_index': i % 2, 'url': f'https://source.test/{i}', 'title': queries[i % 2]}
                for i in range(count)]
        result = ToolResult('s', 'web_search', 'failed' if failed else 'completed', {
            'queries': queries, 'result_kind': 'public_search_results',
            'results': [*hits, *hits, {'url': 'https://wrong.test/', 'query_index': 2}]})
        state = {'tool_results': [result], 'tool_registry': tools, 'itemized_fact_search_id': 'dispatch',
                 'itemized_fact_search_targets': dict.fromkeys(queries),
                 'invocation_metadata': {'s': {'tool_use_id': 'dispatch' if matched else 'other'}}}
        workflow = SimpleNamespace(outcomes={'a': {'description': '工芸 طباعة', 'required': True, 'status': 'pending',
            'itemized': {'minimum': 2, 'allow_alternative_items': True,
                         'fields': [{'kind': 'fact', 'required': True, 'label': '工芸'}]}}})
        with research_context():
            read = _planned_itemized_fact_read(state, _itemized_search_batch(state, [result]), workflow)
        if matched and count and not (approval or failed):
            urls = [page['url'] for page in read['input']['pages']]
            assert len(set(urls)) == len(urls) == min(count, 4)
            assert set(urls) <= {hit['url'] for hit in hits}
            if count >= 2:
                assert {hit['query_index'] for hit in hits if hit['url'] in urls[:2]} == {0, 1}
        else:
            assert read is None
    check()


def test_first_read_assignment_depends_on_granted_reader_and_source_scope():
    from hypothesis import given, strategies as st
    from nullion.agent_turn.discovery import _research_transition
    from nullion.tools import register_search_plugin

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages")), lambda _: None)
    register_search_plugin(registry, web_searcher=lambda *_: [])
    workflow = SimpleNamespace(outcomes={'作品': {'kind': 'fact', 'required': True, 'status': 'pending', 'itemized': {
        'allow_alternative_items': True, 'fields': [{'id': '料金', 'required': True}]}}})

    @given(st.booleans(), st.booleans(), st.booleans(), st.booleans(), st.sampled_from(["fresh","mixed","duplicate"]))
    def check(bound, reader, restricted, plain, mode):
        query = '展示 入場'
        entry = query if plain else {'query': query, 'outcome': '作品', 'fields': ['料金'] if bound else []}
        scope = ToolResult('scope', 'request_tool_scope', 'completed', {
            'capabilities': ['web'], 'evidence_policy': 'fresh', 'selected_tool_names': ['web_search'] + (['browser_read_pages'] if reader else []),
            'public_source_scope': 'supplied_only' if restricted else None, 'initial_public_search': [entry]})
        retained = ToolResult('old', 'web_search', 'completed', {}, response_requirements={'_retained_observation': True})
        receipts = {'fresh': [scope], 'mixed': [retained, scope], 'duplicate': [scope, scope]}[mode]
        turn = {'tool_registry': registry, 'tool_results': receipts}
        update = _research_transition(turn, workflow, receipts)
        if mode == 'duplicate':
            assert not update.get('pending_tool_batch')
            return
        search, = update['pending_tool_batch']
        assert search['input'] == {'query': query}
        if reader and not restricted:
            assert update['itemized_fact_search_id'] == search['id']
            assert update['itemized_fact_search_targets'] == {query: None}
        else:
            assert not update.get('itemized_fact_search_id')
    check()


def test_planned_browser_discovery_reuses_only_scoped_fresh_reads():
    from hypothesis import given, strategies as st
    from nullion.agent_turn.destinations import _planned_explicit_read_batches

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), delegated_tools=("browser_extract_items",), independent_batch=("pages", "independent_pages")), lambda inv: None)
    for name, effect in (("browser_extract_items", ToolSideEffectClass.READ), ("browser_extract_text", ToolSideEffectClass.READ), ("change", ToolSideEffectClass.WRITE)):
        tools.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 3), lambda inv: None)
    checkpoint = SimpleNamespace(outcomes={"結果": {"required": True, "kind": "fact", "status": "pending"}})

    @given(st.sampled_from(["عرض", "展示", "époque"]), st.booleans(), st.booleans(), st.booleans(),
           st.sampled_from([None, "https://127.0.0.1/private", "https://[bad#x"]), st.sampled_from([None, "browser_extract_items", "change", "unknown", "browser_extract_text"]))
    def check(prompt, restricted, selected, fresh, denied, sibling):
        urls = ["https://a.test/one", denied or "https://b.test/two"]
        names = ["browser_read_pages"] + ([sibling] if sibling else [])
        scope = ToolResult("scope", "request_tool_scope", "completed", {"capabilities": ["web"],
            "required_tool_names": names, "selected_tool_names": names if selected else [],
            "public_source_scope": "supplied_only" if restricted else None,
            "evidence_policy": "fresh" if fresh else "retained", "initial_public_pages": urls})
        with research_context():
            batches = _planned_explicit_read_batches({"user_message": prompt, "tool_registry": tools,
                "tool_results": [scope]}, [scope], checkpoint)
        assert [page["url"] for batch in batches for page in batch["input"]["pages"]] == (
            # An address that must not be opened is left out. The public one beside it is still read.
            [url for url in urls if url != denied] if sibling in (None, "browser_extract_items")
            and selected and fresh and not restricted else [])
        for batch in batches:
            assert all(page["read_kind"] == ("items" if sibling else "text") for page in batch["input"]["pages"])
    check()


@pytest.mark.parametrize('effort, seconds', [('low', 60), ('medium', 150), ('high', 240), (None, 60)])
def test_time_limits_follow_the_reasoning_effort_of_the_writer(monkeypatch, effort, seconds):
    from nullion.agent_turn.limits import _agent_model_timeout_seconds
    from nullion.research_budget import prepare_model

    monkeypatch.delenv('NULLION_RESEARCH_WRITING_SECONDS', raising=False)
    monkeypatch.delenv('NULLION_AGENT_MODEL_TIMEOUT_SECONDS', raising=False)
    orchestrator = SimpleNamespace(model_client=SimpleNamespace(reasoning_effort='low'),
                                   workflow_model_client=SimpleNamespace(reasoning_effort=effort))
    with research_context() as budget:
        prepare_model({'orchestrator': orchestrator})
        assert budget.writing_window() == _agent_model_timeout_seconds(effort) == seconds
        monkeypatch.setenv('NULLION_RESEARCH_WRITING_SECONDS', '45')
        monkeypatch.setenv('NULLION_AGENT_MODEL_TIMEOUT_SECONDS', '45')
        assert budget.writing_window() == _agent_model_timeout_seconds(effort) == 45


def test_a_refused_group_counts_as_one_read():
    from nullion.research_budget import after_tool, before_tool, research_context
    from nullion.tools import ToolInvocation, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    spec = ToolSpec("mail_read", "Read", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
                    capability_tags=("account_read",), independent_batch=("ids", "independent_messages"))
    with research_context() as budget:
        budget.effort = "extended"
        for at, (executed, status, used) in enumerate(((False, "failed", 1), (True, "failed", 17), (None, "completed", 33))):
            call = ToolInvocation(f"call-{at}", "mail_read", "operator", {"ids": [f"{at}-{n}" for n in range(16)]})
            assert before_tool(spec, call) is None
            output = {} if executed is None else {"executed": executed}
            after_tool(spec, call, ToolResult(call.invocation_id, "mail_read", status, output))
            assert budget.native_calls == used
