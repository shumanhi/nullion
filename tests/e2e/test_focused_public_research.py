"""Bounded public research keeps the material sources when further reads would exceed its scope."""
import asyncio
import json
import os
import statistics
import sys
import time
from datetime import UTC, datetime

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import capture_proof, is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


def _destination_candidates(options):
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    packet, = [block["text"] for message in options["messages"] for block in message["content"]
               if block.get("text", "").startswith("Current destination candidates ")]
    _, start, data = packet.partition(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
    body, end, _ = data.partition(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END)
    assert start and end
    candidates = json.loads(body)
    assert isinstance(candidates, dict)
    return candidates


def lookup_context(options):
    return next(json.loads(line) for message in options['messages']
                for block in message['content'] for line in block.get('text', '').splitlines()
                if line.startswith('{"request":') and '"missing_evidence"' in line)

def missing_evidence(options):
    return lookup_context(options)['missing_evidence']

def _native_packet(options):
    packet = next(block['text'] for message in options['messages'] for block in message['content']
                  if block.get('text', '').startswith('Retained native document evidence'))
    return json.loads(packet.splitlines()[-2])


def _captured_document(options, url):
    return next(doc for view in _native_packet(options)
                for doc in view.get('documents', ()) if doc['source_url'] == url)


@pytest.mark.parametrize('mode', ['found', 'mixed-identities', 'renamed-search-result', 'saved-preference', 'wrong-subject', 'unlinked-page', 'empty', 'writer-incomplete',
                                  'writer-failure', 'partial-shortlist', 'shortlist-found', 'shortlist-alias', 'shortlist-id', 'shortlist-stalled',
                                  'shortlist-zero', 'shortlist-zero-empty', 'shortlist-unspecified-count', 'shortlist-no-new-facts',
                                  'ambiguous-lookup', 'shortlist-default-count', 'shortlist-default-partial',
                                  'rank-complete', 'rank-single', 'rank-unsupported', 'rank-years', 'rank-browser', 'rank-requested', 'rank-listing'])
def test_verified_shortlist_checks_preferred_publisher_link_once(tmp_path, monkeypatch, mode):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.model_clients import ModelClientResponseError
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               register_search_plugin)
    from nullion.web_app import create_app

    if mode == 'found':
        monkeypatch.setenv('NULLION_ENV_FILE', str(tmp_path/'NULLION_HOME'/'.env'))
        monkeypatch.setenv('NULLION_RESEARCH_RECORDING', '1')
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
    monkeypatch.setenv('NULLION_PROVIDER_BINDINGS', 'search_plugin=brave_search_provider')
    monkeypatch.setenv('NULLION_BRAVE_SEARCH_API_KEY', 'fixture-key')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        'preferred-link-fixture', GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    registry = ToolRegistry()
    listing = 'https://museum.test/exhibitions'
    destination = 'https://museum.test/tickets/1'
    second_url = 'https://museum.test/exhibitions/2'
    second_title, second_date = '海と記憶', '11月29日'
    browser_rank = mode == 'rank-browser'
    ranked = browser_rank or mode in {'rank-listing', 'rank-requested', 'rank-complete', 'rank-single', 'rank-unsupported', 'rank-years'}
    no_requested_count = mode == 'shortlist-unspecified-count' or ranked
    default_count = mode in {'shortlist-default-count', 'shortlist-default-partial'}
    zero_verified = mode in {'shortlist-zero', 'shortlist-zero-empty'}
    filled_shortlist = mode in {'shortlist-default-count', 'shortlist-found', 'shortlist-alias', 'shortlist-id', 'shortlist-stalled', 'shortlist-zero'}
    partial_after_read = mode == 'shortlist-no-new-facts'
    stalled = mode == 'shortlist-stalled' or zero_verified or partial_after_read
    shortlist = (filled_shortlist or zero_verified or no_requested_count or default_count
                 or mode == 'partial-shortlist' or partial_after_read)
    stalled_title, stalled_query = '風の庭', '風の庭 開催日'
    stalled_url = 'https://museum.test/exhibitions/unscheduled'
    scope_description = '展示の開催日'
    alternative_query = '美術館 11月 展覧会 会期 月間カレンダー'
    alternate = {'query': alternative_query, 'outcome': 'show', 'field': 'date'}
    title, date, label = '遠い街の記録', '11月27日', '公式入場券'
    table = f'作品\t開催日\n{title}\t{date}'
    if stalled:
        table += f'\n{stalled_title}\t未定'
    if no_requested_count:
        table += f'\n{second_title}\t{second_date}'
    extra = [('砂の庭', '12月1日'), ('青の時代', '12月3日')] if no_requested_count else [('砂の庭', '12月1日')] if mode == 'shortlist-default-count' else []
    for name, day in extra:
        table += f'\n{name}\t{day}'
    if ranked:
        addition = {
            'rank-listing': ['NOVEMBER 21', 'NOVEMBER 25', 'NOVEMBER 19', 'NOVEMBER 18'],
            'rank-complete': ['2026-11-21', '2026-11-25'],
            'rank-requested': ['2026-11-21', '2026-11-25', '2026-11-19', '2026-11-18'],
            'rank-single': ['2026-11-21'],
            'rank-browser': ['2026-11-21'],
            'rank-unsupported': ['未発表', '午後'],
            'rank-years': ['2024', '2025'],
        }[mode]
        rows = [(title, date), (second_title, second_date), *extra]
        added = dict(zip((name for name, _ in rows), addition))
        if mode == 'rank-listing':
            table = '作品\t開催日\n' + '\n'.join(f'{name}\t{day}' for name, day in rows)
        else:
            table = '作品\t開催日\t追加日\n' + '\n'.join(
                f"{name}\t{day}\t{added.get(name, '不明')}" for name, day in rows)
    reads, queries = [], []
    destination_available = mode in {'found', 'mixed-identities', 'renamed-search-result', 'saved-preference', 'wrong-subject', 'unlinked-page',
                                     'writer-failure', 'writer-incomplete'}
    ambiguous_lookup = mode == 'ambiguous-lookup'
    lookup_excerpt = '展示を一つ推薦してください。' if ambiguous_lookup else '見つかれば公式入場券'

    def read(invocation):
        if mode == 'rank-listing':
            docs = [{'url': listing, 'document_title': 'Agenda November 2026', 'atomic_text_capture': True,
                     'publisher_collection': True,
                     'text': '\n'.join(f'{added[name]}\n{name}\n{day}' for name, day in rows)},
                    {'url': second_url, 'document_title': 'Agenda November 2026', 'atomic_text_capture': True,
                     'publisher_collection': True, 'text': '\n'.join(f'{day}\n{name}' for name, day in added.items())}]
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection', 'documents': docs, 'pages': [
                    {'page_url': d['url'], 'requested_url': d['url'], 'status': 'completed', 'read_kind': 'text'}
                    for d in docs]})
        if mode == 'renamed-search-result' and reads:
            pages = [row['url'] for row in invocation.arguments['pages']]
            assert pages == ['https://other.test/exhibition', destination]
            reads.extend((invocation.invocation_id, url) for url in pages)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection',
                'documents': [{'url': pages[0], 'document_title': '施設案内', 'text': '一般案内'},
                              {'url': destination, 'document_title': f'{title} | {label}', 'text': '入場券を申し込む。'}],
                'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'}
                          for url in pages]})
        url, = [row['url'] for row in invocation.arguments['pages']]
        reads.append((invocation.invocation_id, url))
        doc = ({'url': listing, 'document_title': '開催中の展示', 'text': table, 'table_text': table,
                'links': [{'url': destination, 'text': label}]} if url == listing else
               {'url': destination, 'document_title': f'{title} | {label}', 'text': '入場券を申し込む。'})
        if mode == 'unlinked-page' and url == listing:
            doc['links'] = []
        if mode == 'wrong-subject' and url == destination:
            doc['document_title'] = f'{second_title} | {label}'
        if url == stalled_url:
            doc = {'url': url, 'document_title': stalled_title, 'text': '開催日は未発表。'}
        if url == second_url:
            doc = {'url': url, 'document_title': second_title, 'text': second_date}
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': [doc],
            'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'}],
        })

    def search(query, _limit):
        queries.append(query)
        if stalled and query == stalled_query:
            return [{'url': stalled_url, 'title': '今週の展示一覧',
                     'snippet': f'「{stalled_title}」の開催日は未発表。'}]
        if query == alternative_query and filled_shortlist:
            return [{'url': listing, 'title': title, 'snippet': date},
                    {'url': second_url, 'title': second_title, 'snippet': second_date}]
        if mode == 'renamed-search-result':
            return [{'url': 'https://other.test/exhibition', 'title': '施設案内', 'snippet': '一般案内'},
                    {'url': destination, 'title': '北館のお申し込み', 'snippet': f'北館 | {label}'}]
        return [{'url': destination, 'title': f'{title} | {label}', 'snippet': '公式販売ページ'}] if destination_available else []

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)
    monkeypatch.setattr('nullion.providers.resolve_plugin_provider_kwargs', lambda **_: {'web_searcher': search})
    register_search_plugin(registry, web_searcher=search)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                date_field = {'id': 'date', 'label': '開催日', 'request_excerpt': '開催日'}
                if ranked:
                    return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                        'tool_names': ['browser_read_pages'] if browser_rank else ['browser_read_pages', 'web_search'],
                        **({'browser_only': True} if browser_rank else {}),
                        'required_tool_names': ['browser_read_pages'],
                        'required_outcomes': [{'id': 'show', 'kind': 'fact', 'description': scope_description,
                            'itemized': {'allow_alternative_items': True, 'answer': date_field, 'fields': [],
                                'timing': [{'id': 'added', 'label': '追加日', 'mode': 'rank', 'event': 'catalog_addition',
                                            **({'role': 'requested_fact'} if mode in {'rank-listing', 'rank-requested'} else {}),
                                            'order_by_date': 'newest_first', 'request_excerpt': '追加日の新しい順'}]}}]})
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages', 'web_search'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'show', 'kind': 'fact', 'description': scope_description,
                        'itemized': {
                            **({} if default_count else {'minimum': 4 if no_requested_count else
                                                        2 if shortlist and not zero_verified else 1}),
                            **({'allow_alternative_items': True} if shortlist else {}),
                            **({'minimum_request_excerpt': '展示を推薦してください。'} if no_requested_count else
                               {'minimum_request_excerpt': '一' if zero_verified else '二つ'} if shortlist and not default_count else {}),
                            **({} if partial_after_read else {'answer': date_field}),
                            'fields': [
                            *([{**date_field, 'role': 'required_for_inclusion'}] if partial_after_read else []),
                            {'id': 'ticket', 'label': label, 'kind': 'source_link', 'role': 'optional_if_available',
                             'link_authority': 'publisher', 'request_excerpt': lookup_excerpt},
                            *([{'id': 'trailer', 'label': '動画', 'kind': 'source_link', 'role': 'optional_if_available',
                                'link_authority': 'publisher', 'request_excerpt': lookup_excerpt}]
                              if ambiguous_lookup else [])]}}]})
            if self.calls == 2:
                return call('browser_read_pages', {'pages': [{'url': u, 'read_kind': 'text'} for u in (
                    [listing, second_url] if mode == 'rank-listing' else [listing])]})

            if self.calls == 3:
                doc = _captured_document(options, listing)

                def exhibit(name, day=None):
                    fields = {'date': {'status': 'supported', 'evidence': capture_proof(doc, day)}} if day else {}
                    if ranked and name in added:
                        fields['added'] = {'status': 'supported', 'evidence': capture_proof(
                            _captured_document(options, second_url) if mode == 'rank-listing' else doc, added[name])}
                    return {'outcome': 'show', 'title': capture_proof(doc, name), 'fields': fields}

                items = [exhibit(title, None if zero_verified else date)]
                items.extend(exhibit(name, day) for name, day in extra)
                submission = {'items': items}
                if mode == 'shortlist-zero-empty':
                    submission['follow_up'] = {'question': '確認済みの3件です', 'options': ['料金', '交通']}
                if ranked:
                    submission['follow_up'] = {'question': '次は？', 'options': ['料金', '交通']}
                if mode == 'empty':
                    submission['captions'] = {'links': 'リンクが見つかりませんでした'}
                if no_requested_count:
                    items.append(exhibit(second_title, second_date))
                if stalled:
                    items.append(exhibit(stalled_title))
                    submission['search_queries'] = [{'query': stalled_query, 'subject': stalled_title,
                                                     'outcome': 'show', 'field': 'date'}]
                elif filled_shortlist:
                    submission['search_queries'] = [alternate]
                if mode == 'partial-shortlist':
                    submission['search_queries'] = [{**alternate, 'field': 'ticket'}, {'query': scope_description}]
                return call('present_research_answer', submission)
            # A missing sort date alone never buys another model call.
            assert not browser_rank
            if shortlist and second_url not in {url for _, url in reads}:
                gaps = next(json.loads(line)['missing_evidence'] for message in options['messages']
                            for block in message['content'] for line in block.get('text', '').splitlines()
                            if line.startswith('{"request":') and '"missing_evidence"' in line)
                discovery = next((gap for gap in gaps if gap['subject'] is None), None)
                searches = ([{'query': alternative_query, 'gap_id': discovery['gap_id']}]
                            if filled_shortlist and discovery else [])
                return call('present_research_answer', {'items': [], 'search_queries': searches,
                    **({'opening': 'さらに確認中です。'} if partial_after_read else {})})
            if filled_shortlist:
                doc = _captured_document(options, second_url)
                identity = ({'candidate_id': doc['title_evidence_ref'], 'candidate_name': '名称の誤記'}
                            if mode == 'shortlist-alias' else {'title': {'evidence_ref': doc['title_evidence_ref']}})
                if mode == 'shortlist-id':
                    identity.update(candidate_id=doc['title_evidence_ref'], title={
                        'evidence_ref': doc['title_evidence_ref'], 'quote': '記録されていない作品'})
                return call('present_research_answer', {'items': [{'outcome': 'show', **identity,
                    'fields': {'date': {'status': 'supported', 'evidence': capture_proof(doc, second_date)}},
                }]})
            if mode == 'writer-failure':
                raise ModelClientResponseError('server_error')
            if mode == 'writer-incomplete':
                return {**text(''), 'completion': {'status': 'incomplete'}}
            fields = {'ticket': {'status': 'supported', 'evidence': {
                'evidence_ref': _captured_document(options, destination)['opened_source_evidence_ref']
            }}} if destination_available else {}
            retained = {'outcome': 'show', 'retained_item': 1, 'fields': fields}
            items = [retained]
            if mode == 'mixed-identities':
                # An invalid sibling must not erase the saved item's newly discovered link.
                items.insert(0, {**retained, 'title': {'evidence_ref': 'E0123456789abcdef'}})
            return call('present_research_answer', {'items': items})

    class Orchestrator(AgentOrchestrator):
        def run_turn(self, **kwargs):
            if mode == 'saved-preference':
                kwargs['tool_flow_context'] = {**(kwargs.get('tool_flow_context') or {}),
                    'known_user_context': '希望するリンクは「公式入場券」です。'}
            return super().run_turn(**kwargs)

    from tests.writer_rounds import record_writer_rounds

    replay = mode in {'shortlist-default-count', 'shortlist-default-partial', 'saved-preference'}
    rounds = record_writer_rounds(monkeypatch) if replay else ()
    conversation = 'web:itemized-preferred-publisher'
    model = Model()
    with TestClient(create_app(runtime, Orchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation,
            'text': '追加日の新しい順に展示を推薦してください。開催日もお願いします。' if ranked else (
                     '展示を推薦してください。' if no_requested_count or default_count else
                     '展示を二つ推薦してください。' if shortlist and not zero_verified else '展示を一つ推薦してください。')
            + ('開催日もお願いします。' if mode == 'saved-preference'
               else '開催日と、見つかれば公式入場券もお願いします。')})
    turn = next(row for row in runtime.store.list_conversation_events(conversation)
                if row['event_type'] == 'conversation.chat_turn')
    if replay:
        assert rounds
        calls = model.calls
        for recorded in rounds:
            recorded.replay()
        assert model.calls == calls
    visible = response.json()['text']
    if mode == 'found':
        from nullion.research_recording import recording_home, read_recording
        from tests.replay_publication import check, _RETAINED_ITEMS

        event = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.research_items_verified')[0]
        entries = list(read_recording(recording_home(), event['execution_id']))
        retained = [r for entry in entries if entry['event'] == 'submit'
                    for r in _RETAINED_ITEMS.validate_python(entry['retained'])]
        assert retained and all(row.for_plan(row.review.plan) is row for row in retained)
        assert check(entries) >= 2 and entries[-1]['answer'].replace('  \n', '\n') == visible
    if ranked:
        complete = mode == 'rank-complete'
        review = [event for event in runtime.store.list_conversation_events(conversation)
                  if event['event_type'] == 'conversation.research_items_verified'][-1]
        assert review['rendered_items'] == review['complete_items'] == review['eligible_items'] == 4
        if mode in {'rank-listing', 'rank-requested'}:
            assert turn['response_fulfilled'] and not review.get('ranking_coverage')
            assert all(name in visible for name in added) and visible.index(second_title) < visible.index(title)
            assert not queries and model.calls == 3
            return
        assert review['dated_items'] == {'rank-complete': 2, 'rank-single': 1, 'rank-browser': 1}.get(mode, 0)
        assert review['approximate_date_items'] == (2 if mode == 'rank-years' else 0)
        coverage, = review['ranking_coverage']
        assert coverage['remaining'] == (0 if complete else 2 if mode == 'rank-unsupported' else 1)
        assert review['itemized_completion'] == 'complete'  # Sorting is optional.
        assert turn['response_fulfilled']
        assert all(name in visible and day in visible for name, day in rows), visible
        if browser_rank:
            assert '追加日 (' in visible, visible
            assert not queries and model.calls == 3 and [url for _, url in reads] == [listing]
            return
        assert turn['numbered_choices'] == ['料金', '交通']
        assert '1. 料金' in visible and '2. 交通' in visible
        assert len(queries) == len(set(queries)) == coverage['remaining']
        assert all(query.endswith(' 追加日') for query in queries)
        assert model.calls == 3 and [url for _, url in reads] == [listing]
        if complete:
            assert visible.index(second_title) < visible.index(title)
        return
    incomplete = {'partial-shortlist', 'shortlist-zero-empty', 'shortlist-no-new-facts', 'shortlist-default-partial'}
    assert turn['response_fulfilled'] is (mode not in incomplete), (visible, queries, model.calls)
    if mode == 'shortlist-zero':
        # One dated replacement satisfies this one-pick request.
        assert title not in visible and stalled_title not in visible, visible
    else:
        assert title in visible and (date in visible) is not zero_verified
        if mode == 'shortlist-zero-empty':
            assert stalled_title in visible, visible
            assert '確認済みの3件です' not in visible and len(turn['numbered_choices']) >= 2
    assert all(name in visible and day in visible for name, day in extra)
    expected_queries = [] if ambiguous_lookup else [f'{title} {label}']
    if mode in incomplete:
        expected_queries = []
    if filled_shortlist:
        optional_links = [] if zero_verified else expected_queries + [f'{name} {label}' for name, _ in extra]
        expected_queries = [alternative_query, *optional_links, f'{second_title} {label}']
        assert second_title in visible and second_date in visible
        assert '名称の誤記' not in visible
        if default_count:
            verified = [row['complete_items'] for row in runtime.store.list_conversation_events(conversation)
                        if row['event_type'] == 'conversation.research_items_verified']
            assert verified[0] == 2 and verified[-1] == 3
    if stalled:
        expected_queries.insert(0, stalled_query)
        if mode == 'shortlist-stalled':
            assert stalled_title not in visible, visible
    if no_requested_count:
        expected_queries.extend(f'{name} {label}' for name, _ in extra)
        expected_queries.append(f'{second_title} {label}')
        assert second_title in visible and second_date in visible
        assert 'Still missing' not in visible
    assert queries == expected_queries
    if partial_after_read:
        verification = [row for row in runtime.store.list_conversation_events(conversation)
                        if row['event_type'] == 'conversation.research_items_verified']
        assert verification[-1]['previously_verified_items'] == verification[-1]['retained_items'] == 2
        assert verification[-1]['retained_item_omissions'] == {}
        assert verification[-1]['rendered_items'] == 2
        assert verification[-1]['itemized_completion'] == 'partial'
        assert "さらに確認中です。" not in visible
        # No fifth planning call after reviewing a page with no new facts.
        assert model.calls == 4
    else:
        # A valid initial alternative query fills the count gap immediately.
        # There is no extra planning call unless the first lookup stalled.
        assert model.calls == 3 + int(destination_available) + int(shortlist and not no_requested_count) + int(stalled)
    assert [url for _, url in reads] == [listing, *(['https://other.test/exhibition'] if mode == 'renamed-search-result' else []),
                                       *([stalled_url] if stalled else []), *(
        [destination] if destination_available else [second_url] if filled_shortlist else [])]
    publisher_verified = mode in {'found', 'mixed-identities', 'renamed-search-result', 'saved-preference'}
    assert (f'[{label}]({destination})' in visible) is publisher_verified
    if mode == 'empty':
        assert 'リンクが見つかりませんでした' in visible, visible
    assert 'Still to confirm' not in visible



@pytest.mark.parametrize('scenario', ['browser-heading', 'browser-inspected', 'browser-parent-id', 'browser-companion', 'browser-open', 'browser-list', 'browser-fixed', 'browser-results', 'browser-restricted', 'browser-empty', 'starting-url', 'restricted-url', 'unspecified-url', 'supporting-source', 'captured-detail', 'captured-link', 'captured-link-replan', 'preferred-link', 'no-plan', 'no-destination-capacity', 'wrong-item', 'unknown-gap', 'duplicate-gap',
                                     'second-candidate', 'captured-alternative', 'captured-alternative-needs-search', 'same-title', 'duplicate-contextual', 'plain-fact', 'quoted-explanation', 'requested-detail', 'retained-page-fact',
                                     'empty-results', 'irrelevant-results', 'already-read-result',
                                     'fresh-publisher-sentence', 'fresh-publisher-other-sentence',
                                     'publisher-sentence', 'publisher-observed-sentence', 'publisher-stale-identity', 'publisher-other-sentence',
                                     'publisher-competing-headings', 'publisher-inline-label', 'publisher-inline-label-separated', 'publisher-wrong-label',
                                     'publisher-prose-value', 'publisher-prose-long-line', 'publisher-prose-wrong-value',
                                     'publisher-prose-two-sentences', 'publisher-prose-inline-time', 'publisher-prose-heading-first',
                                     'publisher-prose-generic-heading', 'publisher-prose-generic-sibling'])
def test_open_shortlist_replans_missing_required_evidence_without_losing_partial(
        tmp_path, monkeypatch, scenario, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_search_plugin
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    browser = scenario.startswith('browser-')
    from_parent = scenario == 'browser-parent-id'
    inspect_listing = scenario == 'browser-inspected' or from_parent
    decorated = scenario == 'browser-heading'
    if inspect_listing or decorated:
        scenario = 'browser-open'
    companion = scenario == 'browser-companion'
    fixed = scenario == 'browser-fixed'
    contradictory_snapshot = scenario == 'browser-list'
    via_results = scenario == 'browser-results'
    no_lead = scenario == 'browser-empty'
    unspecified = scenario == 'unspecified-url'
    supplied = (browser and scenario != 'browser-open' and not companion) or scenario in {'starting-url', 'restricted-url'} or unspecified
    restricted = scenario in {'restricted-url', 'browser-restricted'} or unspecified
    if supplied or browser:
        scenario = 'no-plan' if restricted else 'supporting-source'
    captured_detail = scenario == 'captured-detail'
    if captured_detail:
        scenario = 'captured-link'
    fresh_title = scenario.startswith('fresh-')
    scenario = scenario.removeprefix('fresh-')
    if scenario == 'no-destination-capacity':
        monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '2')
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
    monkeypatch.setenv('NULLION_PROVIDER_BINDINGS', 'search_plugin=builtin_search_provider' if browser else 'search_plugin=brave_search_provider')
    monkeypatch.setenv('NULLION_BRAVE_SEARCH_API_KEY', 'fixture-key')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        'replan-fixture', GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    registry = ToolRegistry()
    listing, chart = 'https://museum.test/list', 'https://reviews.test/weekly'
    second_chart = 'https://charts.test/monthly'
    title, date = '遠い街の記録', '11月27日'
    second_title, second_date = '鏡の向こう', '11月29日'
    captured_alternative = scenario in {'captured-alternative', 'captured-alternative-needs-search'}
    complete_alternative = scenario == 'captured-alternative'
    alternative = 'https://museum.test/second-exhibition'
    needs_second = scenario in {'second-candidate', 'same-title'}
    retained_page_fact = scenario == 'retained-page-fact'
    context_url = 'https://museum.test/visitor-information'
    requested_detail = scenario in {'requested-detail', 'retained-page-fact'}
    if scenario == 'same-title':
        second_title = title
    table = f'作品\t開催日\n{title}\t{date}'
    if needs_second:
        table += f'\n{second_title}\t{second_date}'
    second_quote = f'「{second_title}」が月間ランキングで5位になりました。'
    alternative_text = f'{second_title}\n開催日：{second_date}\n{second_quote}'
    second_query = f'"{second_title}" 月間ランキング'
    quote = f'「{title}」が週刊ランキングで3位になりました。'
    article = ('「別の展示」が週間ランキングで3位になりました。'
               if scenario in {'wrong-item', 'irrelevant-results'} else quote)
    generic_heading = scenario in {'publisher-prose-generic-heading', 'publisher-prose-generic-sibling'}
    publisher_prose = generic_heading or scenario in {'publisher-prose-value', 'publisher-prose-long-line', 'publisher-prose-wrong-value',
                                   'publisher-prose-two-sentences', 'publisher-prose-inline-time', 'publisher-prose-heading-first'}
    publisher_sentence = publisher_prose or scenario in {'publisher-sentence', 'publisher-observed-sentence', 'publisher-stale-identity',
                                      'publisher-other-sentence', 'publisher-competing-headings',
                                      'publisher-inline-label', 'publisher-inline-label-separated', 'publisher-wrong-label'}
    publication_heading = '今週の展覧会案内' if generic_heading else f'地元誌が『{title}』を紹介する特集記事'
    selected_fact = '週間ランキングで3位' if publisher_sentence else article
    if scenario in {'publisher-prose-inline-time', 'publisher-prose-heading-first'}:
        selected_fact = 'Global Stage'
    if publisher_sentence:
        sentence = f'地元誌が「{title}」を{selected_fact}に選びました。'
        if scenario in {'publisher-other-sentence', 'publisher-prose-two-sentences'}:
            sentence = f'「{title}」を紹介します。別の展示は{selected_fact}になりました。'
        if scenario in {'publisher-inline-label', 'publisher-inline-label-separated', 'publisher-wrong-label'}:
            label = '前回順位' if scenario == 'publisher-wrong-label' else '掲載順位'
            qualifier = ' 今週発表された結果として' if scenario == 'publisher-inline-label-separated' else ''
            sentence = f'地元誌は「{title}」の {label}{qualifier} {selected_fact} を発表しました。'
        if scenario in {'publisher-prose-inline-time', 'publisher-prose-heading-first'}:
            sentence = (f'{title}, the newly restored feature with a score performed by the original orchestra '
                        'and a new interview with its production team, debuts Tuesday (9:00-10:34 p.m. ET/PT) '
                        f'on television and on {selected_fact}.')
        suffix = ' The festival premiere was elsewhere.' if scenario == 'publisher-prose-inline-time' else ''
        if scenario == 'publisher-prose-generic-sibling':
            sentence = f'地元誌が「別の展示」を{selected_fact}に選びました。'
            suffix = f' 「{title}」は来週紹介します。'
        article = f'{publication_heading}\n案内文。\n\n{sentence}{suffix}'
        if scenario == 'publisher-prose-long-line':
            article += '次の展示のご案内。' * 210
        if scenario == 'publisher-prose-heading-first':
            article += '\n\n' + '会場の利用案内や運営の情報をご覧ください。' * 200
    query = f'"{title}" 週間ランキング'
    captured_link = scenario in {'captured-link', 'captured-link-replan'}
    replan_after_link = scenario == 'captured-link-replan'
    direct_link = 'https://museum.test/exhibition-info' if replan_after_link else chart
    planner_finds_source = scenario not in {'no-plan', 'no-destination-capacity', 'captured-link', 'captured-alternative'}
    dispatches_search = planner_finds_source and scenario not in {'unknown-gap', 'retained-page-fact'}
    no_new_source = requested_detail or scenario in {'empty-results', 'already-read-result'}
    fulfilled = scenario in {'supporting-source', 'captured-link', 'captured-link-replan', 'duplicate-gap',
                             'preferred-link', 'duplicate-contextual',
                             'plain-fact', 'quoted-explanation', 'publisher-sentence', 'publisher-observed-sentence', 'publisher-stale-identity',
                             'publisher-inline-label', 'publisher-inline-label-separated', 'publisher-prose-value', 'publisher-prose-long-line', 'publisher-prose-inline-time',
                             'publisher-prose-heading-first', 'publisher-prose-generic-heading',
                             'retained-page-fact'} or needs_second or captured_alternative
    reads, queries = {}, []
    issued_gaps = []
    retained_source_priorities = []
    retained_prose_priorities = []
    if requested_detail:
        from nullion import retained_work_context

        build_packet = retained_work_context.research_document_context

        def observe_packet(*args, **options):
            retained_source_priorities.append(options.get('preferred_document_urls', ()))
            retained_prose_priorities.append(set(options.get('prose_urls', ())))
            return build_packet(*args, **options)

        monkeypatch.setattr(retained_work_context, 'research_document_context', observe_packet)

    def read(invocation):
        urls = [page['url'] for page in invocation.arguments['pages']]
        url = urls[0]
        if supplied and url == listing:
            assert invocation.arguments['pages'][0]['read_kind'] == ('text' if restricted else 'items')
            if not restricted:
                assert invocation.arguments['pages'][0]['layout_goal'] == '最近話題になった展示'
        reads[url] = invocation.invocation_id
        document = ({'url': listing, 'document_title': '今月の展示', 'text': table, 'table_text': table}
                    if url == listing else {'url': url, 'document_title': '週間ランキング', 'text': article})
        if via_results and url == context_url:
            document.update(document_title='検索結果', text='掲載紙一覧',
                            links=[{'url': chart, 'text': f'{title} の週間ランキング'}])
        if browser and restricted and url == listing:
            document.update(atomic_text_capture=True, links=[{'url': chart, 'listing_content_link': True, 'text': title}])
        if retained_page_fact and url == listing:
            document = {'url': listing, 'document_title': title, 'text': f'{date}\n{quote}',
                        'atomic_text_capture': True, 'links': [
                            {'url': listing + '#notes', 'text': '注釈'},
                            *[{'url': f'https://museum.test/{n}', 'text': f'案内 {n}'} for n in range(9)],
                            {'url': listing + '/access', 'text': '会場と連絡先'}]}
        if decorated and url == listing:
            document = {'url': listing, 'document_title': f'▶ {title} | 公式', 'primary_heading': title,
                        'headings': [{'level': 1, 'text': title}], 'text': f'{title} — {date}',
                        'atomic_text_capture': True}
        if decorated and url == chart:
            document.update(primary_heading='展覧会', heading_coverage={'scope_found': True, 'truncated': True},
                            atomic_text_capture=True, publisher_article=True)
        if inspect_listing and url == chart:
            document.update(document_title=f'{title} | 公式' if from_parent else f'展示を見る {title} | 公式', primary_heading=title,
                            atomic_text_capture=True, headings=[{'text': title, 'level': 1}])
        if inspect_listing and url == listing:
            document['text'] += '\n' + '\n'.join(f'資料 {i} の説明。' for i in range(3500))
            document.update(atomic_text_capture=True, text_length=len(document["text"]), truncated=False)
            document.pop("table_text", None)
            document["research_passage_offsets"] = [{"start": 0, "end": len(table)}]
        if captured_link and url == listing:
            document['links'] = [{'url': direct_link, 'text': f'{title} の掲載順位'}]
        if replan_after_link and url == direct_link:
            document.update(document_title=title, text='展示紹介。順位についての情報はありません。')
        if scenario in {'plain-fact', 'quoted-explanation'} and url == chart:
            document['document_title'] = f'{title} | 週間ランキング'
        if publisher_sentence and url == chart:
            headings = [{'level': 1, 'text': publication_heading}]
            if scenario == 'publisher-competing-headings':
                headings.append({'level': 1, 'text': '別の展示'})
            document.update(document_title=publication_heading, primary_heading=publication_heading,
                            atomic_text_capture=True, headings=headings, text_length=len(article), truncated=False)
            if scenario == 'publisher-observed-sentence':
                document['observed_text'] = article
        if url == second_chart:
            document.update(document_title='月間ランキング', text=second_quote)
        documents = [document]
        if retained_page_fact and context_url in urls:
            reads[context_url] = invocation.invocation_id
            documents.append({'url': context_url, 'text': '周辺の交通案内。'})
        if alternative in urls:
            reads[alternative] = invocation.invocation_id
            documents.append({'url': alternative, 'document_title': second_title, 'text': alternative_text,
                              'atomic_text_capture': True, 'truncated': False, 'text_length': len(alternative_text)})
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': documents,
            'pages': [{'page_url': page, 'status': 'completed', 'read_kind': 'text'} for page in urls],
        })

    def search(term, _limit):
        queries.append(term)
        if term == second_query:
            return [{'url': second_chart, 'title': '月間ランキング', 'snippet': second_quote}]
        if requested_detail or scenario == 'empty-results':
            return []
        if scenario == 'irrelevant-results':
            return [{'url': chart, 'title': '別の展示', 'snippet': '別の展示が週間ランキングで3位でした。'}]
        return [{'url': listing if scenario == 'already-read-result' else chart,
                 'title': '週間ランキング', 'snippet': quote}]

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)
    monkeypatch.setattr('nullion.providers.resolve_plugin_provider_kwargs', lambda **_: {'web_searcher': search})
    if not browser:
        register_search_plugin(registry, web_searcher=search)

    if companion:
        from nullion.tools import register_weather_forecast_tool

        def forecast(url, timeout):
            return {"current": {"time": "2026-11-27T10:00", "temperature_2m": 52, "weather_code": 0},
                    "daily": {"time": ["2026-11-27"], "temperature_2m_max": [62]}}

        register_weather_forecast_tool(registry, json_get=forecast)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if scenario == 'no-destination-capacity':
                assert self.calls <= 3
            if self.calls == 1:
                if browser and supplied:
                    spec = next(t for t in options['tools'] if t['name'] == 'request_tool_scope')
                    assert 'public_source_scope' in spec['input_schema']['properties']
                return call('request_tool_scope', {'capabilities': ['web', 'weather'] if companion else ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages', 'weather_forecast'] if companion else ['browser_read_pages'] if browser or supplied and not restricted else ['browser_read_pages', 'web_search'],
                    **({'public_source_scope': 'supplied_only' if restricted else 'listed_items'} if supplied and not unspecified else {}),
                    **({'listing_snapshot': {'url': listing, 'max_items': 2}} if contradictory_snapshot else {}),
                    'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'show', 'kind': 'fact', 'description': '最近話題になった展示',
                        'itemized': {'allow_alternative_items': not fixed, 'minimum': 2 if needs_second else 1,
                                     'minimum_request_excerpt': '二' if needs_second else '一', 'fields': [
                            {'id': 'date', 'label': '開催日', 'request_excerpt': '開催日'},
                            {'id': 'attention', 'label': '注目度',
                             **({'presentation': 'synthesis'} if scenario not in {'plain-fact', 'quoted-explanation'} and not publisher_sentence
                                else {}),
                             **({'source_labels': ['掲載順位']} if publisher_prose or scenario in {
                                'publisher-inline-label', 'publisher-inline-label-separated', 'publisher-wrong-label'} else {}),
                             'qualifies_item': not (requested_detail or captured_detail),
                             'request_excerpt': '注目度' if requested_detail or captured_detail else '話題の'},
                            *([{'id': 'ranking_link', 'label': '掲載ページ', 'kind': 'source_link', 'required': False}]
                              if captured_link else []),
                            *([{'id': 'destination', 'label': '公式ページ', 'kind': 'source_link',
                                'link_authority': 'item_page', 'required': False}] if inspect_listing else []),
                        ]}}, *([{'id': 'companion', 'required': False, 'kind': 'fact',
                                 'description': '公式動画', 'itemized': {'fields': [
                                     {'id': 'video', 'label': '公式動画', 'kind': 'source_link', 'required': False},
                                 ]}}] if scenario == 'preferred-link' else [])]})
            # The native listing read replaces the model's second step.
            step = self.calls + int(supplied and not restricted)
            if step == 2:
                if companion:
                    return {'stop_reason': 'tool_use', 'content': [
                        call('weather_forecast', {'latitude': 41, 'longitude': -74})['content'][0],
                        call('browser_read_pages', {'pages': [{'url': listing, 'read_kind': 'text'}]})['content'][0]]}
                if retained_page_fact:
                    return call('browser_read_pages', {'pages': [{'url': url, 'read_kind': 'text'}
                        for url in (listing, context_url)], 'independent_pages': True})
                return call('browser_read_pages', {'pages': [{'url': url, 'read_kind': 'text'}
                    for url in ((listing, alternative) if captured_alternative else (listing,))],
                    **({'independent_pages': True} if captured_alternative else {})})
            if inspect_listing and step == 3:
                assert 'inspect_retained_evidence' in {tool['name'] for tool in options['tools']}
                return call('inspect_retained_evidence', {'requests': [{
                    'invocation_id': reads[listing], 'json_pointer': '/documents/0/text', 'length': 3000,
                }]})
            if inspect_listing and step > 3:
                step -= 1
                if step == 3:
                    self.review_tools = [tool["name"] for tool in options["tools"]]
            if step == 3:
                if browser and restricted:
                    assert 'browser_read_pages' not in {t['name'] for t in options['tools']}
                doc = _captured_document(options, listing)
                title_ref = ({'evidence_ref': doc['title_evidence_ref']} if retained_page_fact or decorated else
                             capture_proof(doc, title, row=date))
                if decorated:
                    title_ref["quote"] = f'▶ {title} | 公式'
                fields = {'date': {'status': 'supported', 'evidence': capture_proof(doc, date)}}
                answer = {'items': [{'outcome': 'show', 'title': title_ref, 'fields': fields}]}
                if browser and restricted:
                    answer['destination_checks'] = [{'outcome': 'show', 'url': chart}]
                if captured_link:
                    fields['ranking_link'] = {'status': 'supported',
                        'evidence': {'evidence_ref': doc['link_sections'][0].split('URL evidence ')[1][:17]}}
                    answer['destination_checks'] = [{'outcome': 'show', 'url': direct_link}]
                    answer['search_queries'] = [{'query': query, 'subject': title, 'outcome': 'show', 'field': 'attention'}]
                if scenario == 'duplicate-contextual':
                    answer['search_queries'] = [
                        {'query': phrase, 'subject': title, 'outcome': 'show', 'field': 'attention'}
                        for phrase in (query, f'"{title}" 人気順位')
                    ]
                return call('present_research_answer', answer)
            if step == 4 and requested_detail:
                gap, = [gap for gap in missing_evidence(options) if gap['subject'] == title]
                assert gap['field'] == 'attention'
                issued_gaps.append(gap['gap_id'])
                if retained_page_fact:
                    context = next(json.loads(line) for message in options['messages']
                                   for block in message['content'] for line in block.get('text', '').splitlines()
                                   if line.startswith('{"request":') and '"unopened_item_links"' in line)
                    assert 'attention' in {field['id'] for field in context['selection_criteria']['show']}
                    assert all(link['url'] != listing + '#notes' for link in context['unopened_item_links'])
                    assert any(link['url'] == listing + '/access' and link['label'] == '会場と連絡先'
                               for link in context['unopened_item_links'])
                    packet = next(block['text'] for message in options['messages'] for block in message['content']
                                  if block.get('text', '').startswith('Retained native document evidence'))
                    window = next(window for view in json.loads(packet.splitlines()[-2])
                                  for doc in view.get('documents', ()) for window in doc['text_windows']
                                  if quote in window['value'])
                    return call('present_research_answer', {'items': [{'outcome': 'show', 'retained_item': 1,
                        'fields': {'attention': {'status': 'supported', 'statement': quote,
                            'evidence': {'evidence_ref': window['evidence_ref'], 'quote': quote}}}}]})
                return call('present_research_answer', {'items': [],
                    'search_queries': [{'query': query, 'gap_id': gap['gap_id']}]})
            if replan_after_link and step == 4:
                return call('present_research_answer', {'items': [{'outcome': 'show', 'retained_item': 1, 'fields': {}}]})
            if (step == (5 if replan_after_link else 4)
                    and scenario not in {'duplicate-contextual', 'captured-link'}):
                if captured_alternative:
                    assert 'captured passages' in options['system']
                    assert second_title in str(options['messages'])
                    gap, = [g for g in missing_evidence(options) if g['subject'] == title]
                    doc = _captured_document(options, alternative)
                    fields = {'date': {'status': 'supported', 'evidence': capture_proof(doc, second_date)}}
                    if complete_alternative:
                        fields['attention'] = {'status': 'supported', 'evidence': capture_proof(doc, second_quote),
                                               'statement': '月間ランキングで5位になった展示です。'}
                    return call('present_research_answer', {'items': [{
                        'outcome': 'show', 'candidate_id': doc['title_evidence_ref'], 'fields': fields,
                    }], 'search_queries': [{'query': query, 'gap_id': gap['gap_id']}]})
                # A previously reviewed capture can't fill this gap a second time.
                assert ('browser_read_pages' if browser else 'Plan a source lookup') in options['system']
                assert table not in str(options['messages'])
                assert 'missing_evidence' in str(options['messages'])
                plan = {'items': []}
                if supplied:
                    assert all(g['subject'] for g in missing_evidence(options))
                gap, = [g for g in missing_evidence(options) if g['subject'] == title]
                assert gap['subject'] == title and gap['source_url'] == listing
                if browser:
                    assert gap['evidence_needed'] in lookup_context(options)['suggested_queries_by_gap_id'][gap['gap_id']]
                    tools = {t['name']: t for t in options['tools']}
                    assert 'browser_read_pages' in tools
                    assert 'search_queries' not in tools['present_research_answer']['input_schema']['properties']
                    if no_lead:
                        return call('present_research_answer', {'items': []})
                    return call('browser_read_pages', {'pages': [{'url': context_url if via_results else chart,
                                                                  'read_kind': 'text'}]})
                planning_schema = options['tools'][0]['input_schema']['properties']
                assert set(planning_schema) == {'items', 'search_queries', 'destination_checks'}
                assert planning_schema['destination_checks']['items']['properties']['outcome']['enum'] == ['show']
                assert planning_schema['search_queries']['items']['properties']['gap_id']['enum'] == [g['gap_id'] for g in missing_evidence(options)]
                issued_gaps.append(gap['gap_id'])
                if planner_finds_source:
                    if no_new_source:
                        # Exercise a count lookup that returns no new sources.
                        gap, = [g for g in missing_evidence(options) if g['subject'] is None]
                    gap_id = 'G' + '0' * 24 if scenario == 'unknown-gap' else gap['gap_id']
                    planned_query = f'site:museum.test/list {query}' if supplied else query
                    plan['search_queries'] = [{'query': planned_query, 'gap_id': gap_id}]
                    if scenario == 'duplicate-gap':
                        plan['search_queries'].append({'query': f'{query} 展示', 'gap_id': gap_id})
                self.plan_for_repeat = plan
                return call('present_research_answer', plan)
            if no_new_source:
                if not requested_detail:
                    # One compact planning opportunity, never repeat the search or rewrite the answer.
                    if table in str(options['messages']):
                        time.sleep(2)
                    assert any(g['subject'] is None for g in missing_evidence(options))
                    return call('present_research_answer', self.plan_for_repeat)
                return call('present_research_answer', {'items': []})
            if via_results and step == 5:
                assert chart in str(options['messages'])
                assert 'destination_selection' in str(options['messages'])
                return call('present_research_answer', {'items': [], 'destination_checks': [
                    {'outcome': 'show', 'url': chart}]})
            if step == (6 if replan_after_link or via_results else 4 if scenario in {'duplicate-contextual', 'captured-link'} else 5):
                assert dispatches_search or captured_link or browser
                if browser:
                    # Review the returned page. A pending detail alone must
                    # not reoffer the same raw lookup indefinitely.
                    assert "browser_read_pages" not in {t["name"] for t in options["tools"]}
                    assert "present_research_answer" in {t["name"] for t in options["tools"]}
                doc = _captured_document(options, chart)
                attention = {'status': 'supported',
                             'evidence': capture_proof(doc, sentence if publisher_prose else selected_fact)}
                if scenario != 'plain-fact':
                    attention['statement'] = '週間ランキングで3位になった展示です。'
                items = [{'outcome': 'show', 'retained_item': 1, 'fields': {'attention': attention}}]
                if inspect_listing:
                    items[0]['fields']['destination'] = {
                        'status': 'supported', **({} if from_parent else {'source_title_ref': doc['title_evidence_ref']}),
                        'evidence': {'evidence_ref': doc['opened_source_evidence_ref']}}
                if fresh_title:
                    listing_doc = _captured_document(options, listing)
                    items = [{'outcome': 'show', 'title': capture_proof(listing_doc, title, row=date),
                              'fields': {'date': {'status': 'supported', 'evidence': capture_proof(listing_doc, date)},
                                         'attention': attention}}]
                if scenario == 'publisher-prose-heading-first':
                    self.publisher_windows = [(row['offset'], row['value']) for row in doc['text_windows']]
                if scenario == 'publisher-prose-inline-time':
                    evidence = next(passage['evidence_ref'] for window in doc['text_windows']
                                    for passage in window.get('passages', ()) if passage['value'].strip() == sentence)
                    attention['evidence'] = {'evidence_ref': evidence}
                if publisher_prose:
                    attention['source_form'] = 'prose'
                    attention['evidence']['quote'] = (
                        '月間ランキングで1位' if scenario == 'publisher-prose-wrong-value' else selected_fact)
                if needs_second:
                    listing_doc = _captured_document(options, listing)
                    items.append({'outcome': 'show', 'title': capture_proof(listing_doc, second_title, row=second_date),
                                  'fields': {'date': {'status': 'supported', 'evidence': capture_proof(listing_doc, second_date)}}})
                return call('present_research_answer', {'items': items})
            if step == 6:
                assert needs_second and 'Plan a source lookup' in options['system']
                gap, = [g for g in missing_evidence(options) if g['subject'] == second_title]
                assert gap['subject'] == second_title and gap['gap_id'] not in issued_gaps
                assert {'label': '開催日', 'value': second_date} in gap['captured_details']
                return call('present_research_answer', {'items': [], 'search_queries': [
                    {'query': second_query, 'gap_id': gap['gap_id']}]})
            assert step == 7 and needs_second
            return call('present_research_answer', {'items': [{'outcome': 'show', 'retained_item': 2,
                'fields': {'attention': {'status': 'supported', 'statement': '月間ランキングで5位になった展示です。',
                    'evidence': capture_proof(_captured_document(options, second_chart), second_quote)}}}]})

    conversation = 'web:open-shortlist-missing-required-evidence'
    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation,
            'text': ('最近話題の展示を二つ勧めてください。開催日も教えてください。' if needs_second else
                     '展示を一つ勧めてください。開催日と注目度も教えてください。' if requested_detail or captured_detail else
                     '最近話題の展示を一つ勧めてください。開催日も教えてください。')
                    + (f' {listing}' if supplied else '') + (' この資料のみ。' if restricted else '')
                    + ('見つかれば公式動画もお願いします。' if scenario == 'preferred-link' else '')})
    assert response.status_code == 200
    visible = response.json()['text']
    if complete_alternative:
        assert second_title in visible and second_date in visible and alternative in visible, visible
        assert '月間ランキングで5位' in visible and model.calls == 4
    else:
        assert title in visible and date in visible, visible
    if supplied and not restricted:
        query = f'site:museum.test {query}'
    if browser:
        assert not queries
        dispatches_search = False
        captured_link = not restricted and not no_lead
        fulfilled = captured_link
    assert queries == ([query, second_query] if needs_second else [query] if dispatches_search else []), (visible, issued_gaps, model.calls)
    assert list(reads) == ([listing, context_url, chart] if via_results else [listing, chart, second_chart] if needs_second else
                           [listing, context_url] if retained_page_fact else
                           [listing, direct_link, chart] if replan_after_link else
                           [listing, alternative] if complete_alternative else
                           [listing, alternative, chart] if captured_alternative else
                           [listing, chart] if captured_link or dispatches_search and not no_new_source else [listing])
    if decorated:
        assert title in visible and '▶' not in visible and date in visible and chart in visible
        assert model.calls == 5
    if inspect_listing:
        assert model.review_tools == ['present_research_answer']
        assert model.calls == 6
        assert not [f for row in runtime.store.list_conversation_events(conversation)
                    for f in row.get('unpublished_fields', []) if f['field'] == 'destination']
        assert [row["complete_items"] for row in runtime.store.list_conversation_events(conversation)
                if row["event_type"] == "conversation.research_items_verified"] == [0, 1]
    if scenario == 'no-destination-capacity':
        assert model.calls == 3
    events = runtime.store.list_conversation_events(conversation)
    turn = next(row for row in events if row['event_type'] == 'conversation.chat_turn')
    if supplied:
        scope = next(row['output'] for row in turn['tool_results'] if row['tool_name'] == 'request_tool_scope')
        if restricted:
            assert model.calls == 3
        if not unspecified:
            assert scope['public_source_scope'] == ('supplied_only' if restricted else 'listed_items')
            assert ('web_search' in scope['selected_tool_names']) is (not restricted and not browser)
        if not restricted:
            assert model.calls == (3 if no_lead else 5 if via_results else 4)
    if no_new_source and not retained_page_fact:
        assert len([row for row in turn['tool_results'] if row['tool_name'] == 'web_search']) == 1
        # Open counts allow one compact query decision. Named details need no rewrite.
        assert model.calls == (4 if requested_detail else 5)
        writer_ms = sum(row['duration_ms'] for row in events
                        if row['event_type'] == 'conversation.model_timing' and row['iteration'] >= 3)
        record_property('research_publication_model_ms', writer_ms)
        assert writer_ms < 1800
    assert turn['response_fulfilled'] is fulfilled, (
        visible, getattr(model, 'publisher_windows', None),
        [event.get('rejected_fields') for event in events if event['event_type'] == 'conversation.research_items_verified'],
    )
    if requested_detail:
        assert issued_gaps
        assert any(urls and urls[0] == listing for urls in retained_source_priorities)
        assert 'Unconfirmed leads' not in visible
        if retained_page_fact:
            assert any(listing in urls and context_url not in urls for urls in retained_prose_priorities)
            assert quote in visible and model.calls == 4, visible
            assert [event['complete_items'] for event in events
                    if event['event_type'] == 'conversation.research_items_verified'] == [0, 1]
        else:
            assert '3位' not in visible and '注目度' in visible
        return
    if publisher_prose:
        reviews = [row for row in events if row['event_type'] == 'conversation.research_items_verified']
        assert reviews[-1]['complete_items'] == int(fulfilled)
        assert bool([field for review in reviews for field in review.get('unpublished_fields', ())
                     if field['field'] == 'attention']) is not fulfilled
    if captured_alternative:
        # A supported date survives a missing ranking. The partial
        # alternative cannot inherit the complete candidate's ranking.
        incomplete_title, incomplete_date = (title, date) if complete_alternative else (second_title, second_date)
        complete_title = second_title if complete_alternative else title
        assert visible.count(incomplete_title) == 1 and visible.index(complete_title) < visible.index(incomplete_title)
        partial = visible.split(incomplete_title, 1)[1]
        assert incomplete_date in partial and '**Not confirmed:** 注目度' in partial
        assert 'ランキング' not in partial
    if fulfilled:
        assert 'Unconfirmed leads' not in visible and 'Eligibility unconfirmed' not in visible
    else:
        assert 'Possible matches' not in visible and '**Not confirmed:** 注目度' in visible, visible
        # Use the actual persisted chat event to check the next turn's obligations.
        from nullion.request_outcomes import unfinished_event_outcomes
        obligations = unfinished_event_outcomes(turn)
        assert any(field['label'] == '注目度' for row in obligations
                   for field in row.get('itemized', {}).get('fields', [])), obligations
        assert visible.count('注目度') == 1, visible
    if fulfilled and not complete_alternative:
        expected_fact = (selected_fact if scenario in {'publisher-prose-inline-time', 'publisher-prose-heading-first'}
                         else '週刊ランキングで3位' if scenario == 'plain-fact' else '週間ランキングで3位')
        assert expected_fact in visible and chart in visible, visible
        if scenario == 'plain-fact':
            assert quote in visible
        elif scenario == 'quoted-explanation':
            assert '週間ランキングで3位になった展示です。' in visible and quote not in visible
        if scenario == 'preferred-link':
            assert 'Links I couldn’t find — 公式動画' in visible, visible
        if needs_second:
            assert second_title in visible and '月間ランキングで5位' in visible and second_chart in visible, visible
    elif not fulfilled:
        assert '注目度' in visible and '3位' not in visible, visible


@pytest.mark.parametrize(('label', 'value', 'expected', 'diagnostic', 'monthly_heading', 'declares_release',
                          'calendar_title'), [
    *[(*case, None) for case in [
    ('劇場公開日', '2026-12-04', '2026-12-04', None, None, False),
    ('PREMIERE', 'NOVEMBER 24, 2026 — 9/8c', '2026-11-24', None, None, False),
    ('Streaming', 'NOVEMBER 24, 2026 — 9/8c', None, 'calendar_date_label_mismatch', None, False),
    ('配信開始日', '2026-12-04', None, 'calendar_date_label_mismatch', None, False),
    ('劇場公開日', 'Aug 14, 2026', None, 'calendar_date_outside_window', None, False),
    ('劇場公開日', '12月4日', None, 'unverified_calendar_date', None, False),
    ('Date', 'Tue 1 Dec ✓', '2026-12-01', None, 'Calendario (Dec 2026)', True),
    ('Date', 'Tue 1 Dec', None, 'calendar_date_label_mismatch', 'Calendario (Dec 2026)', False),
    ('Date', 'Tue 1 Dec', None, 'unverified_calendar_date', 'Calendario (Dec)', True),
    ('Date', 'Tue 24 Nov', None, 'unverified_calendar_date', 'Calendario (Dec 2026)', True),
    ('US date', 'Tue 24 Nov', '2026-11-24', None, 'Calendario (Dec 2026)',
     'Listed by release date. Each title has a US date.\n'
     'US date covers 24 November to 28 December 2026. The order follows the release date.'),
    ('CA date', 'Fri 4 Dec', '2026-12-04', None, 'Calendrier (Dec 2026)',
     'CA date covers 24 November – 28 December 2026, in premiere date order.'),
    ('US date', 'Tue 24 Nov', None, 'calendar_date_label_mismatch', 'Calendario (Dec 2026)',
     'US date covers 24 November to 28 December 2026. The order follows the review date.'),
    ('US date', 'Tue 24 Nov', None, 'unverified_calendar_date', 'Calendario (Dec 2026)',
     'US date covers 1 December to 28 December 2026. The order follows the release date.'),
    ]],
    ('Date', 'Fri 4 Dec', '2026-12-04', None, 'Calendario (Dec 2026)', True, 'link'),
    ('Date', 'Fri 4 Dec', None, None, 'Calendario (Dec 2026)', True, 'unbound'),
    ('Release date', 'December 4, 2026', '2026-12-04', None, None, False, 'prose-without-label'),
    ('Release date', 'August 14, 2026', None, 'calendar_date_outside_window', None, False, 'prose-without-label'),
    ('Release date', 'December 4, 2026', None, 'unverified_calendar_date', None, False, 'bare-date-without-label'),
    ('Release date', 'December 4, 2026', None, 'unverified_calendar_date', None, False, 'prose-other-item'),
    ('Release date', 'December 4, 2026', '2026-12-04', None, None, False, 'prose-section'),
    ('Release date', 'December 4, 2026', None, 'unverified_calendar_date', None, False, 'prose-sibling-section'),
    ('Release date', 'December 4, 2026', '2026-12-04', None, None, False, 'article-candidate'),
    ('Release date', 'December 4, 2026', None, None, None, False, 'article-bad-title-ref'),
    ('Release date', 'December 4, 2026', None, None, None, False, 'article-unlinked'),
    ('Release date', 'December 4, 2026', None, None, None, False, 'article-ambiguous-recovery'),
    ('Release date', 'December 4, 2026', '2026-12-04', None, None, False, 'watch-candidate'),
    ('Release date', 'December 4, 2026', '2026-12-04', None, None, False, 'watch-native-link'),
    ('Release date', 'December 4, 2026', '2026-12-04', None, None, False, 'watch-native-wrong-hint'),
    ('Release date', 'December 4, 2026', None, 'unbound_subject', None, False, 'watch-native-sibling'),
    ('Release date', 'December 4, 2026', None, 'unbound_subject', None, False, 'watch-native-ambiguous-heading'),
    ('Release date', 'December 4, 2026', None, 'unbound_subject', None, False, 'watch-wrong-href'),
    ('Release date', 'December 4, 2026', None, 'unbound_subject', None, False, 'watch-sibling-section'),
    ('Release date', 'December 4, 2026', None, 'unbound_subject', None, False, 'watch-truncated-label'),
    ('Event date range', 'November 10, 2026–February 13, 2027', '2026-11-10 – 2027-02-13',
     None, None, False, 'period'),
    ('開催期間', '2026-11-15 12:30 – 2026-12-04 12:30', '2026-11-15 12:30 – 2026-12-04 12:30',
     None, None, False, 'period-clock'),
    ('最終日', '2027-02-13', '2027-02-13', None, None, False, 'period-single'),
    ('最終日', '開催中 2027-02-13', '2027-02-13', None, None, False, 'period-current'),
    ('Event date range', '2026-11-10 – 2027-02-13', '2027-02-13', None, None, False, 'period-endpoint'),
    ('Event date range', '2026-11-10 – 2027-02-13', '2026-11-10 – 2027-02-13',
     None, None, False, 'period-no-hours'),
    ('Event date range', 'November 10, 2026–February 13, 2027', '2026-11-10 – 2027-02-13',
     None, None, False, 'period-auto'),
    ('Event date range', 'December 7, 2026–February 13, 2027', None,
     'calendar_date_outside_window', None, False, 'period'),
    ('開演', 'Tonight · 9:00 PM\n\nTuesday, November 24, 2026', '2026-11-24, 9:00 PM', None, None, False, 'schedule-evening'),
    ('開演', '2026-11-24\n3:00 PM\n6:30 PM\n9:00 PM', '2026-11-24, 6:30 PM, 9:00 PM', None, None, False, 'schedule-evening'),
    ('開演', '24\n7:00pm', '2026-11-24, 7:00 PM', None, None, False, 'schedule-evening'),
    ('開演', '5 – 7 pm', None, 'calendar_date_outside_window', None, False, 'schedule-evening'),
    ('開演', '6:30 – 10 pm', '2026-11-24 · 6:30 – 10 pm', None, None, False, 'schedule-evening'),
    ('開演', '6:30 – 8 pm', '2026-11-24 · 6:30 – 8 pm', None, None, False, 'schedule'),
    ('開演', '6:30 – 10 pm', '2026-11-24 · 6:30 – 10 pm', None, None, False, 'schedule-linked'),
    ('開演', '6:30 – 10 pm', '2026-11-24 · 6:30 – 10 pm', None, None, False, 'schedule-linked-repeated'),
    ('Event date range', 'November 10, 2026–February 13, 2027', None,
     'calendar_date_label_mismatch', None, False, 'period-unbound'),
])
def test_public_shortlist_uses_the_requested_event_and_date_window(tmp_path, monkeypatch, label, value,
                                                 expected, diagnostic, monthly_heading, declares_release, calendar_title):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    registry = ToolRegistry()
    url = 'https://museum.test/film'
    related = 'https://museum.test/program'
    title, synopsis = '海と記憶', '海辺の生活を記録した映画。'
    linked_schedule = calendar_title in {'schedule-linked', 'schedule-linked-repeated'}
    period = bool(calendar_title and calendar_title.startswith('period'))
    needs_hours = calendar_title == 'period-no-hours'
    clock_period = calendar_title == 'period-clock'
    prose = calendar_title in {'prose-without-label', 'prose-other-item'}
    section = calendar_title in {'prose-section', 'prose-sibling-section'}
    bad_title_ref = calendar_title in {'article-bad-title-ref', 'article-ambiguous-recovery'}
    article_candidate = calendar_title in {'article-candidate', 'article-unlinked'} or bad_title_ref
    watch_candidate = (calendar_title or '').startswith('watch-')
    no_labels = prose or section or article_candidate or watch_candidate or calendar_title == 'bare-date-without-label'
    subject = '別の映画' if calendar_title == 'prose-other-item' else title
    line = f'{subject} was first released on {value} in theaters.' if prose else value if period or no_labels else f'{label}：{value}'
    date_field_label = '開催期間' if period else 'Release date' if label.isascii() else '初公開日'
    if calendar_title == 'period-current':
        monkeypatch.setattr('nullion.preferences.build_request_time_context',
                            lambda *args, **kwargs: {'accepted_local_date': '2026-11-20'})
    if calendar_title == 'period-single':
        date_field_label = label
    if calendar_title == 'period-unbound':
        captured = f'{title}\n{synopsis}\n{line}\n'
    else:
        venue = ', 北会館' if calendar_title in {'period', 'period-auto'} else ''
        captured = f'{title}\n{line}{venue}\n{synopsis}'
    document = {'url': url, 'document_title': title, 'text': captured}
    if (linked_schedule or calendar_title in {'schedule', 'schedule-evening'}):
        date_field_label = label
        no_labels = True
        document.update(text=f'Nov. 24, 2026\n5 – 6 pm\n劇場\n北会館\n{value}\n{title}\n{synopsis}',
                        atomic_text_capture=True)
    if value == '24\n7:00pm':
        document['text'] = f'{synopsis}\nNovember 2026\nSun\nMon\nTue\nWed\nThu\nFri\nSat\n22\n23\n{value}\n25\n8:00pm'
    if calendar_title == 'period-auto' or prose or section:
        document.update(primary_heading=title, atomic_text_capture=True)
    if section:
        section_subject = '別の映画' if calendar_title == 'prose-sibling-section' else title
        document['section_records'] = [{'title': f'{section_subject}の初公開日はいつですか',
                                        'detail': f'The film premiered on {value}.'}]
    related_doc = {'url': related, 'document_title': '上映作品一覧', 'text': '上映案内'}
    if linked_schedule:
        related_doc.update(atomic_text_capture=True, text=document['text'], links=[
            {'text': '劇場', 'url': url + '/other', 'listing_content_link': True, 'listing_heading_link': True},
            {'text': title, 'url': url, 'listing_content_link': True, 'listing_heading_link': True}])
        if calendar_title == 'schedule-linked-repeated':
            # The earlier showing has a distinct page but the same name.
            earlier = f'Nov. 23, 2026\n7 pm\n{title}\n東会館\n'
            related_doc['text'] = earlier + related_doc['text']
            offset = related_doc['text'].rindex(title)
            related_doc['links'][-1].update(
                listing_model_item=True, listing_spans={'text': [offset, len(related_doc['text'])]})
            related_doc['links'].insert(0, {
                'text': title, 'url': url + '/earlier', 'listing_content_link': True,
                'listing_model_item': True, 'listing_spans': {'text': [earlier.index(title), len(earlier)]}})
        document.update(text=f'{title}\n{synopsis}', primary_heading=title)
    if article_candidate:
        document.update(document_title=f'{title} — 公開作品の詳しいニュース', atomic_text_capture=True)
        if calendar_title == 'article-bad-title-ref':
            document['section_records'] = [{'title': f'{title} — 初公開日', 'detail': f'The film premiered on {value}.'}]
        related_doc.update(document_title=f'{title} | 上映情報', atomic_text_capture=True, section_records=[
            {'title': f'{title} — 初公開日', 'detail': f'The film premiered on {value}.'},
        ])
        if calendar_title == 'article-candidate':
            related_doc['section_records'][0]['url'] = url
            related_doc['links'] = [{'url': url, 'text': title, 'listing_content_link': True}]
    if watch_candidate:
        related_doc.update(document_title=f'Watch {title} | Programme', text=f'{title} — {synopsis}')
        subject = '別の映画' if calendar_title == 'watch-sibling-section' else title
        href = f'{related}/other' if calendar_title == 'watch-wrong-href' else related
        document.update(atomic_text_capture=True, document_title='映画の詳しいニュース',
                        section_records=[{'title': f'{subject} — 初公開日', 'detail': f'The film premiered on {value}.'}],
                        links=[{'url': href, 'text': (f'{title} and other films'
                                                     if calendar_title == 'watch-truncated-label' else title),
                                'listing_content_link': True}])
    if watch_candidate and calendar_title not in {
            'watch-native-sibling', 'watch-native-ambiguous-heading', 'watch-sibling-section', 'watch-truncated-label'}:
        document['section_records'][0]['url'] = href
    if (calendar_title or '').startswith('watch-native-'):
        related_doc.update(atomic_text_capture=True, primary_heading=title, headings=[{'level': 1, 'text': title}])
        if calendar_title == 'watch-native-ambiguous-heading':
            related_doc['headings'].append({'level': 1, 'text': '別の映画'})
        if calendar_title == 'watch-native-wrong-hint':
            document['links'].append({'url': href, 'text': '上映情報を見る', 'listing_content_link': True})
        named = '別の映画' if calendar_title == 'watch-native-sibling' else title
        document['section_records'] = [{'title': '初公開日はいつですか',
                                        'detail': f'{named} premiered on {value}.'}]
        if calendar_title in {'watch-native-link', 'watch-native-wrong-hint'}:
            document['section_records'][0]['url'] = href
    regional = bool(monthly_heading and label == 'US date')
    if section:
        document['section_records'][0]['detail'] += ' ' + synopsis
    if monthly_heading:
        columns = [label, 'Title', 'Description']
        cells = [value, title, synopsis]
        if regional:
            columns.append('配信先 (US)')
            cells.append('配信サービスA')
        table = '\t'.join(columns) + '\n' + '\t'.join(cells)
        lead = declares_release if isinstance(declares_release, str) else (
            'This calendar lists each US release date.' if declares_release else 'This calendar lists availability.')
        document.update(document_title=monthly_heading, table_text=table, text=lead,
            table_headers=[{'offset': 0, 'columns': columns}])
        if calendar_title == 'link':
            document['links'] = [{'url': 'https://museum.test/film/item', 'text': title}]
    receipts = []

    def read(invocation):
        receipts.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'documents': [document, related_doc],
            'pages': [{'page_url': page, 'requested_url': page, 'status': 'completed', 'read_kind': 'text'}
                      for page in (url, related)],
        })

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                plan = {'answer': {'id': 'synopsis', 'label': '概要'}, 'timing': [
                    {'id': 'release', 'label': date_field_label, 'mode': 'window', 'role': 'required_for_inclusion',
                     'event': 'schedule' if linked_schedule or calendar_title == 'schedule-evening' else 'release',
                     **({} if calendar_title == 'period-unbound' or no_labels else {'source_labels': [label] if period
                        else ['劇場公開日', 'Premiere date', 'Release date']}),
                     'date_window': {'start': '2026-11-15', 'end': '2026-12-04',
                                     **({'start': '2026-11-24', 'end': '2026-11-24',
                                         'start_time': '17:54', 'end_time': '23:59', 'timezone': 'America/New_York'}
                                        if linked_schedule or calendar_title == 'schedule-evening' else {}),
                                     **({'match': 'overlap'} if period else {'match': 'schedule'} if (linked_schedule or calendar_title in {'schedule', 'schedule-evening'}) else {})}},
                ], 'fields': [
                    *([{'id': 'reason', 'label': '見どころ', 'presentation': 'synthesis', 'role': 'optional_if_available'}]
                      if watch_candidate else []),
                    *([{'id': 'hours', 'label': '開館時間', 'role': 'requested_fact'}] if needs_hours else []),
                    *([{'id': 'platform', 'label': '配信先', 'role': 'requested_fact', 'source_labels': ['配信先']}] if regional else []),
                ]}
                if clock_period:
                    timing = plan['timing'][0]
                    timing.update(precision='time', event='schedule')
                    timing['date_window'].update(start_time='12:30', end_time='12:30', timezone='America/New_York')
                layout = plan if clock_period else {'itemized': plan}
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'films', 'kind': 'fact', 'description': '指定期間に初公開された作品', **layout}]})
            if self.calls == 2:
                return call('browser_read_pages', {'pages': [{'url': page, 'read_kind': 'text'} for page in (url, related)],
                    'independent_pages': True})
            assert self.calls == 3
            packet = next(block['text'] for message in options['messages'] for block in message['content']
                          if block.get('text', '').startswith('Retained native document evidence'))
            docs = {doc['source_url']: doc for view in json.loads(packet.splitlines()[-2])
                    for doc in view.get('documents', ())}

            def proof(doc, quote):
                for window in doc['text_windows']:
                    for ref in (*window.get('passages', ()), window):
                        if ref.get('evidence_ref') and quote in ref['value']:
                            return {'evidence_ref': ref['evidence_ref'], 'quote': quote}
                return capture_proof(doc, quote)

            fields = {}
            current = docs[url]
            item = {'outcome': 'films', 'fields': fields}
            release_ref = None
            date_context = None
            if monthly_heading:
                item['title'] = proof(current, value if calendar_title == 'unbound' else title)
                fields['synopsis'] = {'status': 'supported', 'evidence': proof(current, synopsis)}
                if regional:
                    fields['platform'] = {'status': 'supported', 'evidence': proof(current, '配信サービスA')}
                if diagnostic != 'calendar_date_label_mismatch':
                    release_ref = proof(current, value)
                    if isinstance(declares_release, str):
                        fragments = declares_release.split('covers ', 1)[1]
                        period_text = fragments.split('. The order', 1)[0].split(', in premiere', 1)[0]
                        date_context = proof(current, period_text)
                    elif declares_release:
                        date_context = {'evidence_ref': current['title_evidence_ref'],
                                        'quote': monthly_heading.split('(', 1)[1].removesuffix(')')}
            elif watch_candidate:
                target = docs[related]
                heading = target.get('primary_heading_evidence_ref') or target['title_evidence_ref']
                item.update(candidate_id=heading, candidate_name=title)
                fields['synopsis'] = {'status': 'supported', 'evidence': proof(target, synopsis)}
                linked = next((anchor for anchor in current.get('links', ()) if anchor['url'] == href
                               and anchor.get('evidence_ref')), None)
                if linked:
                    item['subject_link'] = {'evidence_ref': linked['evidence_ref']}
                release_ref = {'evidence_ref': current['section_records'][0]['detail_evidence_ref'], 'quote': value}
                fields['reason'] = {'status': 'supported', 'statement': '公開時期を確かめてから選べます。',
                                    'evidence': release_ref}
            elif article_candidate:
                if bad_title_ref:
                    item['title'] = {'evidence_ref': 'E0000000000000000', 'quote': title}
                else:
                    item.update(candidate_id=current['title_evidence_ref'], candidate_name=title)
                fields['synopsis'] = {'status': 'supported', 'evidence': proof(current, synopsis)}
                date_source = current if calendar_title == 'article-bad-title-ref' else docs[related]
                release_ref = {'evidence_ref': date_source['section_records'][0]['detail_evidence_ref'], 'quote': value}
                if calendar_title == 'article-candidate':
                    linked, = [anchor for anchor in date_source['links'] if anchor['url'] == url]
                    item['subject_link'] = {'evidence_ref': linked['evidence_ref']}
            elif section and calendar_title == 'prose-section':
                record = current['section_records'][0]
                item['title'] = {'evidence_ref': record['title_evidence_ref'], 'quote': title}
                fields['synopsis'] = {'status': 'supported', 'evidence': {
                    'evidence_ref': record['detail_evidence_ref'], 'quote': synopsis}}
                release_ref = {'evidence_ref': record['detail_evidence_ref'], 'quote': value}
            else:
                item['title'] = {'evidence_ref': current['title_evidence_ref']}
                if section:
                    record = current['section_records'][0]
                    fields['synopsis'] = {'status': 'supported', 'evidence': proof(current, synopsis)}
                    release_ref = {'evidence_ref': record['detail_evidence_ref'], 'quote': value}
                else:
                    fields['synopsis'] = {'status': 'supported', 'evidence': proof(current, synopsis)}
                    if not linked_schedule and diagnostic != 'calendar_date_label_mismatch' and calendar_title not in {
                            'bare-date-without-label', 'prose-other-item'}:
                        release_ref = proof(current, value)
            if calendar_title == 'period-current':
                release_ref.update(quote='2027-02-13', context=value)
            if calendar_title == 'period-endpoint':
                release_ref.update(quote='2027-02-13', context=value)
            if release_ref:
                fields['release'] = {'status': 'supported', 'evidence': release_ref,
                                     **({'source_form': 'current_until'} if calendar_title == 'period-current' else {}),
                                     **({'date_context': date_context} if date_context else {})}
            return call('present_research_answer', {'items': [item]})

    conversation = 'web:public-shortlist-date-window'
    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation,
            'text': ('11月24日17時54分以降の上映会を推薦してください。' if calendar_title == 'schedule-evening' else
                     '11月15日から12月4日までの上映会を推薦してください。' if calendar_title == 'schedule' else
                     '11月15日12時半から12月4日12時半までに開催中の展示を推薦してください。' if clock_period else
                     '11月15日から12月4日までに開催中の展示を推薦し、開館時間も教えてください。' if period else
                     '11月15日から12月4日までに初めて劇場公開された映画を推薦してください。')})
    assert response.status_code == 200
    visible = response.json()['text']
    events = runtime.store.list_conversation_events(conversation)
    turn = next(row for row in events if row['event_type'] == 'conversation.chat_turn')
    if article_candidate and expected:
        assert f'**{title}**' in visible and document['document_title'] not in visible, visible
        assert model.calls == 3 and len(receipts) == 1, visible
        if not bad_title_ref:
            assert related in visible, visible
    if linked_schedule:
        assert related in visible and url in visible and len(receipts) == 1
        assert '2026-11-23' not in visible and url + '/earlier' not in visible
    if calendar_title == 'schedule-evening' and expected is None:
        assert title not in visible and synopsis not in visible, visible
    elif calendar_title not in {'unbound', 'article-ambiguous-recovery', 'article-bad-title-ref'}:
        assert title in visible and synopsis in visible, visible
    assert f'**{value}**' not in visible, visible
    assert turn['response_fulfilled'] is (expected is not None and not needs_hours and calendar_title != 'period-single'), visible
    if calendar_title == 'period-single':
        assert 'Possible matches' not in visible and date_field_label in visible
    if expected is None:
        assert f'{date_field_label} — {value}' not in visible, visible
        if diagnostic not in {'calendar_date_outside_window', 'unverified_calendar_date'} and not monthly_heading:
            assert value not in visible, visible
    else:
        assert f'{date_field_label} — {expected}' in visible, visible
    if needs_hours:
        assert '開館時間' not in visible and 'Still to confirm' not in visible, visible
    if regional:
        assert '配信先 — 配信サービスA' in visible, visible
    verification = next(row for row in events if row['event_type'] == 'conversation.research_items_verified')
    if clock_period:
        assert model.calls == 3 and len(receipts) == 1 and turn['assistant_reply'] == visible
        assert [verification[k] for k in ('eligible_items', 'complete_items', 'rendered_items')] == [1, 1, 1]
    if calendar_title == 'prose-sibling-section':
        assert verification['unpublished_fields'] == [{'outcome': 'films', 'field': 'release',
                                                        'reason': 'different_record', 'count': 1}]
    if bad_title_ref:
        assert verification['complete_items'] == int(expected is not None)
    if watch_candidate:
        assert model.calls == 3 and len(receipts) == 1 and related in visible, visible
        assert (url in visible) is (expected is not None), visible
        assert ('公開時期を確かめてから選べます。' in visible) is (expected is not None), visible
        if calendar_title in {'watch-native-link', 'watch-native-wrong-hint'}:
            assert f'**{title}**' in visible and related_doc['document_title'] not in visible, visible
    if diagnostic:
        assert verification['complete_items'] == 0
        if verification['verified_items']:
            assert any(field['outcome'] == 'films' and field['field'] == 'release'
                       for field in verification['missing_required_fields'])
    if calendar_title == 'unbound':
        assert verification['rendered_items'] == 0


@pytest.mark.parametrize('navigation', ['redirect', 'followed-link', 'shared-id', 'independent', 'failed', 'wrong-heading', 'unidentified-redirect', 'same-title-different-id',
                                         'publisher-receipt', 'publisher-cross-origin', 'publisher-short-date',
                                         'publisher-capture', 'publisher-missing-capture', 'publisher-partial-slot',
                                         'publisher-raw-slot', 'publisher-raw-array', 'publisher-exact-link',
                                         'publisher-subject-link', 'publisher-subject-link-short-date',
                                         'publisher-subject-link-ranked', 'publisher-subject-link-ranked-unbound',
                                         'publisher-subject-link-cross-origin', 'publisher-subject-link-navigation',
                                         'publisher-subject-link-conflict', 'publisher-subject-link-unfollowed',
                                         'publisher-subject-link-unrelated-record', 'publisher-subject-link-page-wide',
                                         'publisher-listing-detail', 'publisher-listing-unrelated-detail', 'linked-typed-detail'])
def test_public_shortlist_keeps_an_articles_linked_item_evidence(tmp_path, monkeypatch, navigation):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    registry = ToolRegistry()
    article = 'https://museum.test/news'
    publisher_receipt = navigation.startswith('publisher-')
    subject_link = navigation.startswith('publisher-subject-link')
    ranked = navigation in {'publisher-subject-link-ranked', 'publisher-subject-link-ranked-unbound'}
    listing_title = navigation.startswith('publisher-listing-')
    landing = ('https://third-party.test/catalog/17' if navigation in {
        'publisher-cross-origin', 'publisher-subject-link-cross-origin'}
               else 'https://museum.test/catalog/17')
    captured_link = landing if navigation == 'publisher-exact-link' else landing + '?ref=program'
    title = '海と記憶'
    headline = f'{title} — 新しい映画のご案内'
    synopsis = f'{title}は海辺の生活を記録した映画。'
    format_text = 'ドキュメンタリー'
    short_date = navigation in {'publisher-short-date', 'publisher-partial-slot', 'publisher-subject-link-short-date'}
    released = 'November 23' if short_date else 'November 23, 2026'
    description = f'{title} premiered on {released}.'
    heading = '別の映画' if navigation == 'wrong-heading' else title
    article_document = {'url': article, 'atomic_text_capture': True, 'document_title': headline,
                        'primary_heading': headline, 'headings': [{'level': 1, 'text': headline}],
                        'text': synopsis, 'links': [{'url': captured_link, 'text': title}]}
    destination = {'url': landing, 'atomic_text_capture': True, 'document_title': heading,
                   'primary_heading': heading, 'headings': [{'level': 1, 'text': heading}], 'text': format_text}
    subject_id = 'https://museum.test/identities/film-17'
    article_document['captured_subject_id'] = subject_id
    if navigation in {'wrong-heading', 'same-title-different-id'}:
        destination['captured_subject_id'] = 'https://museum.test/identities/film-18'
    elif navigation not in {'independent', 'unidentified-redirect'}:
        destination['captured_subject_id'] = subject_id
    if navigation == 'linked-typed-detail':
        article_document.pop('captured_subject_id')
        destination['captured_subject_id'] = landing + '#work'
    if subject_link:
        article_document.pop('captured_subject_id')
        destination.pop('captured_subject_id')
        if navigation == 'publisher-subject-link-conflict':
            article_document['captured_subject_id'] = subject_id
            destination['captured_subject_id'] = subject_id + '-other'
        article_document['links'][0]['listing_content_link'] = navigation != 'publisher-subject-link-navigation'
        if navigation == 'publisher-subject-link':
            article_document['text'] += ' 補足説明。' * 650
            article_document['links'] = [
                *({'url': f'{article}/section/{index}', 'text': f'関連情報 {index}'} for index in range(24)),
                *article_document['links'],
                *({'url': f'{article}/more/{index}', 'text': f'別の記事 {index}', 'heading_link': True}
                  for index in range(24, 48)),
            ]
        if ranked:
            # Keep the article passage and the reached item, even when a
            # long menu of headings ranks ahead of its ordinary content link.
            menu = [{'url': f'{article}/section/{i}', 'text': f'関連情報 {i}',
                     'listing_heading_link': True, 'listing_content_link': True} for i in range(80)]
            more = {'url': article + '/extra', 'text': title + '\n案内', 'listing_content_link': True}
            article_document['text'] = '\n'.join([synopsis, title, *(item['text'] for item in menu), more['text']])
            article_document['links'] = [*menu, *article_document['links'], more]
        if navigation == 'publisher-subject-link-unfollowed':
            article_document['links'].append({'url': article + '/other', 'text': '別の案内',
                                              'listing_content_link': True})
    record_bound = navigation in {'publisher-subject-link', 'publisher-subject-link-short-date',
                                  'publisher-subject-link-unrelated-record', 'publisher-subject-link-ranked'}
    if record_bound:
        article_document['section_records'] = [{
            'title': title, 'detail': f'{synopsis} {description}',
            'url': article + '/other' if navigation == 'publisher-subject-link-unrelated-record' else captured_link,
        }]
    if listing_title:
        article_document.pop('captured_subject_id')
        destination.pop('captured_subject_id')
        article_document['section_records'] = [{
            'title': title, 'detail': synopsis,
            'url': captured_link if navigation == 'publisher-listing-detail' else article + '/other',
        }]
        destination['structured_metadata'] = [{'label': '上映時刻', 'value': '2026-12-07T19:30:00-05:00'}]
    if publisher_receipt:
        article_document['structured_metadata'] = [{'label': 'Description', 'value': description},
                                                    {'label': 'Publication date', 'value': '2026-11-24'}]
        destination['text'] = f'{title} is a {format_text}.'
    receipts = []

    def read(invocation):
        receipts.append(invocation.invocation_id)
        if len(receipts) == 1:
            documents, pages = [article_document], [{'requested_url': article, 'page_url': article,
                                                      'status': 'completed', 'read_kind': 'text'}]
        else:
            requested = landing if navigation == 'independent' else captured_link
            page = {'requested_url': requested, 'page_url': landing, 'status': 'completed', 'read_kind': 'text'}
            if navigation == 'followed-link':
                page.update(requested_url=article, followed_link={'source_url': article, 'destination_url': captured_link})
            if navigation == 'failed':
                page.update(status='failed', error='navigation failed')
            documents, pages = ([] if navigation == 'failed' else [destination]), [page]
        status = 'failed' if not documents else 'completed'
        return ToolResult(invocation.invocation_id, invocation.tool_name, status,
                          {'result_kind': 'browser_page_collection', 'documents': documents, 'pages': pages})

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={'type': 'object'}), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'films', 'kind': 'fact', 'description': '映画を推薦',
                        'itemized': {'minimum': 1, 'fields': [{'id': 'synopsis', 'label': '概要'},
                            {'id': 'format', 'label': '形式'}, {'id': 'catalog', 'label': '公式ページ',
                                'kind': 'source_link', 'link_authority': 'publisher'},
                            *([{'id': 'release', 'label': '公開日',
                                'date_window': ({'start': '2026-12-07', 'end': '2026-12-07',
                                                 'start_time': '18:00', 'end_time': '23:59',
                                                 'timezone': 'America/New_York'} if listing_title else
                                                {'start': '2026-11-11', 'end': '2026-12-11'})}]
                              if publisher_receipt else [])]}}]})
            if self.calls == 2:
                return call('browser_read_pages', {'pages': [{'url': article, 'read_kind': 'text'}]})
            if self.calls == 3:
                request = {'url': landing if navigation == 'independent' else captured_link, 'read_kind': 'text'}
                if navigation == 'followed-link':
                    request.update(url=article, follow_link_text=title)
                return call('browser_read_pages', {'pages': [request]})

            def proof(index, field, value):
                return {'invocation_id': receipts[index], 'json_pointer': f'/documents/0/{field}', 'value': value}

            packet = next(block['text'] for message in options['messages'] for block in message['content']
                          if block.get('text', '').startswith('Retained native document evidence'))
            documents = {document['source_url']: document for view in json.loads(packet.splitlines()[-2])
                         for document in view.get('documents', ())}
            captured_article = documents[article]
            if listing_title:
                listing = captured_article['section_records'][0]
                opened = documents[landing]
                return call('present_research_answer', {'items': [{'outcome': 'films',
                    'title': {'evidence_ref': listing['title_evidence_ref']}, 'fields': {
                        key: {'status': 'supported', 'evidence': {'evidence_ref': ref}}
                        for key, ref in (
                            ('synopsis', listing['detail_evidence_ref']),
                            ('format', opened['text_windows'][0]['evidence_ref']),
                            ('catalog', opened['opened_source_evidence_ref']),
                            ('release', opened['structured_metadata'][0]['evidence_ref']),
                        )
                    }}]})
            capture_title = captured_article['title_evidence_ref']
            item_title = {'evidence_ref': capture_title, 'quote': title}
            if record_bound:
                assert captured_article['section_records'][0]['listed_url'] == article_document['section_records'][0]['url']
            synopsis_ref = ({'evidence_ref': captured_article['section_records'][0]['detail_evidence_ref'],
                             'quote': synopsis} if record_bound
                            else {'evidence_ref': captured_article['text_windows'][0]['evidence_ref']})
            if navigation == 'publisher-subject-link-ranked-unbound':
                synopsis_ref['quote'] = synopsis
                lead, = [row for row in captured_article['linked_listing_records'] if row['url'] == article + '/extra']
                assert lead['discovery_only'] and lead['listed_url_evidence_ref']
            claims = [{'id': 'synopsis', 'evidence': synopsis_ref}]
            watch = next((link for link in captured_article.get('links', ()) if link['url'] == captured_link), {})
            if ranked or navigation == 'publisher-exact-link':
                assert watch['followed_to'] == landing and watch['evidence_ref']
            if watch.get('followed_to') == landing and (captured_landing := documents.get(landing)):
                claims += [
                    {'id': 'format', 'evidence': {'evidence_ref': captured_landing['text_windows'][0]['evidence_ref']}},
                    {'id': 'catalog', 'evidence': {'evidence_ref': captured_landing['opened_source_evidence_ref']}},
                ]
            if publisher_receipt:
                item_title = {'evidence_ref': captured_landing['title_evidence_ref']}
                if subject_link:
                    captured_landing = documents[landing]
                    claims = [claims[0],
                        {'id': 'format', 'evidence': {'evidence_ref': captured_landing['text_windows'][0]['evidence_ref']}},
                        {'id': 'catalog', 'evidence': {'evidence_ref': captured_landing['opened_source_evidence_ref']}}]
                release_ref = captured_article['structured_metadata'][0]['evidence_ref']
                if record_bound:
                    release_ref = captured_article['section_records'][0]['detail_evidence_ref']
                claims = [*(claims if subject_link else claims[1:]), {'id': 'release',
                    'evidence': {'evidence_ref': release_ref, 'quote': released}}]
                if navigation in {'publisher-capture', 'publisher-exact-link', 'publisher-partial-slot'}:
                    claims[0]['evidence']['quote'] = 'An invented excerpt'
                if navigation == 'publisher-missing-capture':
                    claims[0]['evidence']['evidence_ref'] = 'E0000000000000000'
                if navigation in {'publisher-raw-slot', 'publisher-raw-array'}:
                    claims[0]['evidence'] = proof(1, 'text', destination['text'])
            claims = {claim['id']: {'status': 'partial' if claim['id'] == 'release' and short_date else 'supported',
                                    **{key: value for key, value in claim.items() if key != 'id'}}
                      for claim in claims}
            items = [{'outcome': 'films', 'title': item_title, 'fields': claims}]
            if subject_link:
                subject = (next(link for link in captured_article['links'] if link['url'] == article + '/other')
                           if navigation == 'publisher-subject-link-unfollowed' else watch)
                items[0]['subject_link'] = {'evidence_ref': subject['evidence_ref']}
            if navigation == 'shared-id':
                # Two addresses, one publisher-owned ID. Each page
                # supplies only its own fields.
                items = [
                    {'outcome': 'films', 'title': item_title, 'fields': {'synopsis': claims.pop('synopsis')}},
                    {'outcome': 'films', 'title': {'evidence_ref': captured_landing['title_evidence_ref']},
                     'fields': claims},
                ]
            if navigation == 'publisher-raw-array':
                items.append({'outcome': 'films', 'title': proof(0, 'document_title', headline), 'fields': []})
            return call('present_research_answer', {'items': items})

    conversation = 'web:public-article-linked-item'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation, 'text': '映画の概要、形式、公式ページは？'})
    assert response.status_code == 200
    visible = response.json()['text']
    events = runtime.store.list_conversation_events(conversation)
    verification = [row for row in events if row['event_type'] == 'conversation.research_items_verified']
    if listing_title:
        matches = navigation == 'publisher-listing-detail'
        assert ('2026-12-07, 7:30 PM UTC-05:00' in visible) is matches, visible
        assert verification[-1]['complete_items'] == int(matches), visible
        return
    if publisher_receipt:
        assert verification and verification[-1]['verified_items'] == 1, visible
        assert landing in visible, visible
        blocked_subject_link = subject_link and navigation not in {
            'publisher-subject-link', 'publisher-subject-link-short-date', 'publisher-subject-link-ranked'}
        assert ('2026-11-23' in visible) is (not short_date and not blocked_subject_link), visible
        if subject_link:
            assert visible.count(f'**{title}**') == 1 and headline not in visible, visible
            turn = next(row for row in events if row['event_type'] == 'conversation.chat_turn')
            assert turn['response_fulfilled'] is (not short_date and not blocked_subject_link), visible
        assert '2026-11-24' not in visible, visible
        assert ('November 23' in visible) is short_date, visible
        missing_format = {'publisher-capture', 'publisher-exact-link', 'publisher-partial-slot',
                          'publisher-missing-capture', 'publisher-raw-slot', 'publisher-raw-array'}
        assert (format_text in visible) is (navigation not in missing_format), visible
        assert 'An invented excerpt' not in visible, visible
        if navigation == 'publisher-raw-array':
            assert headline not in visible, visible
        if navigation == 'publisher-partial-slot':
            assert 'November 23 (I couldn’t confirm this on the page)' in visible, visible
        return
    assert synopsis in visible, visible
    if navigation == 'shared-id':
        assert verification[-1]['complete_items'] == verification[-1]['rendered_items'] == 1
        assert len(receipts) == 2 and visible.count(synopsis) == 1
    matched = navigation in {'redirect', 'followed-link', 'linked-typed-detail', 'shared-id'}
    assert (format_text in visible) is matched, visible
    assert (landing in visible) is matched, visible
    turn = next(row for row in events if row['event_type'] == 'conversation.chat_turn')
    assert turn['response_fulfilled'] is matched, visible


@pytest.mark.parametrize('submission', ['late-code-search', 'complete', 'primary-title-link', 'standalone-native-heading', 'linked-listing-fallback', 'linked-listing-items', 'linked-listing-anchors-only', 'linked-listing-named-passage', 'linked-listing-competing-subject', 'crossed-field', 'aggregate-only', 'unstructured', 'invalid-items', 'identity-only', 'title-as-field', 'listing-to-item', 'listing-outcome-update', 'listing-records', 'listing-split-optional-links', 'listing-extra-column', 'listing-cell-synthesis', 'listing-table-synthesis', 'listing-labeled-venue', 'listing-crossed-field', 'listing-row-quote', 'listing-row-and-cell', 'listing-empty-items', 'text-listing', 'text-listing-crossed-field', 'text-listing-companion', 'text-listing-publisher-related', 'text-listing-publisher-proven', 'text-listing-publisher-wrong-label', 'text-listing-sections', 'text-listing-sections-body', 'text-listing-repeated-detail', 'text-listing-sections-empty', 'text-listing-extended', 'text-listing-extended-code', 'text-listing-coquote', 'text-listing-complete-line', 'listing-retained-items', 'listing-unstructured-follow-up', 'listing-invalid-publication-follow-up', 'listing-search-checkpoint', 'listing-stalled-follow-up', 'listing-typed-follow-up', 'text-listing-typed-follow-up', 'listing-inferred-link', 'listing-independent-link', 'listing-companion-fact', 'listing-unrelated-fact', 'listing-with-native-sections', 'listing-automatic-fact-read', 'listing-failed-fact-read', 'listing-title-only-fact-read', 'listing-date-column', 'listing-retained-date-dedup', 'listing-search-review-heading', 'listing-review-synthesis', 'listing-review-mixed-facts', 'listing-synthesis-fact-before-video', 'listing-contextual-fact-before-video', 'listing-synthesis-wrong-cell', 'listing-synthesis-later-paragraph', 'listing-search-without-item', 'listing-unknown-retained-item', 'listing-quoted-review-fact', 'listing-heading-review-fact', 'listing-unrelated-review-fact', 'listing-native-fact-without-title-proof'])
def test_itemized_research_checks_each_native_record_before_publication(tmp_path, monkeypatch, record_property, submission):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    late_code_search = submission == 'late-code-search'
    code_mode = submission == 'text-listing-extended-code' or late_code_search
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if code_mode else 'off')
    registry = ToolRegistry()
    urls = ['https://museum.test/exhibition1', 'https://museum.test/exhibition2', 'https://museum.test/admission']
    dates = ['2026年12月5日–2027年1月23日', '2026年12月5日–2027年6月13日']
    titles = ['鏡の向こう', '空を描く']
    receipts = []
    listing = 'https://museum.test/exhibitions'
    scope_update = submission == 'listing-outcome-update'
    stalled_follow_up = submission == 'listing-stalled-follow-up'
    retained_prose = submission == 'text-listing-typed-follow-up'
    review_fact = submission in {'listing-quoted-review-fact', 'listing-heading-review-fact', 'listing-unrelated-review-fact'}
    follow_up_fact = review_fact or submission in {'listing-companion-fact', 'listing-unrelated-fact'}
    retained_date_dedup = submission == 'listing-retained-date-dedup'
    date_column = submission == 'listing-date-column'
    two_fields = submission == 'listing-title-only-fact-read' or retained_date_dedup
    title_only = two_fields or date_column
    search_without_item = submission == 'listing-search-without-item'
    later_paragraph = submission == 'listing-synthesis-later-paragraph'
    contextual_query = submission == 'listing-contextual-fact-before-video'
    fact_before_video = submission == 'listing-synthesis-fact-before-video' or contextual_query
    mixed_review_facts = submission == 'listing-review-mixed-facts'
    synthesis_review = (submission in {'listing-review-synthesis', 'listing-synthesis-wrong-cell'}
                        or mixed_review_facts or later_paragraph or fact_before_video)
    release_line = '初公開日：2026-12-05'
    wrong_synthesis_cell = submission == 'listing-synthesis-wrong-cell'
    search_review_heading = submission == 'listing-search-review-heading' or synthesis_review
    review_has_incidental_table = synthesis_review or submission == 'listing-automatic-fact-read'
    recommendation = '初日は午前10時から展示を楽しめます。'
    unknown_retained_item = submission == 'listing-unknown-retained-item'
    native_identity = submission == 'listing-native-fact-without-title-proof'
    failed_fact_read = submission == 'listing-failed-fact-read'
    automatic_fact_read = (failed_fact_read or title_only or search_without_item or search_review_heading or unknown_retained_item or native_identity
                           or submission == 'listing-automatic-fact-read')
    typed_follow_up = retained_prose or follow_up_fact or automatic_fact_read or submission == 'listing-typed-follow-up'
    selected_follow_up = typed_follow_up and not automatic_fact_read
    selected_destinations = [{'outcome': 'shows', 'url': url} for url in urls]
    extra_fact = (f'『{titles[0]}』は初日午前10時に開館します。' if submission == 'listing-quoted-review-fact'
                  else '初日は午前10時に開館します。')
    repeated_copy = '展示では生活の道具と当時の写真を紹介し、来場者は制作の背景をたどります。'
    captured_review = extra_fact + repeated_copy * 6 if native_identity else extra_fact
    if submission == 'listing-quoted-review-fact':
        unrelated = (repeated_copy + '\n\n') * 210
        captured_review = unrelated + extra_fact + '\n\n' + unrelated * 3
    review_lead = (f'概要。\n\n{extra_fact}' if later_paragraph else extra_fact)
    review_title = (f'地元誌が『{titles[0]}』を特集しました' if review_fact
                    else titles[1] if submission == 'listing-unrelated-fact' else titles[0])
    checkpoint_search = stalled_follow_up or automatic_fact_read or submission == 'listing-search-checkpoint'
    unstructured_follow_up = submission == 'listing-unstructured-follow-up'
    invalid_publication = submission == 'listing-invalid-publication-follow-up'
    retain_items = (checkpoint_search or selected_follow_up or unstructured_follow_up or invalid_publication
                    or submission == 'listing-retained-items')
    discover_items = scope_update or retain_items or submission == 'listing-to-item'
    independent_link = submission == 'listing-independent-link'
    separate_link = independent_link or submission == 'listing-inferred-link'
    requested_link = '会場の公式サイトも別に提示してください。'
    listing_with_sections = submission == 'listing-with-native-sections'
    split_optional_links = submission == 'listing-split-optional-links' or fact_before_video
    labeled_venue = submission == 'listing-labeled-venue'
    cell_synthesis = submission in {'listing-cell-synthesis', 'listing-table-synthesis'}
    extra_column = submission == 'listing-extra-column' or labeled_venue or cell_synthesis
    listing_records = retain_items or separate_link or listing_with_sections or submission in {'listing-records', 'listing-split-optional-links', 'listing-extra-column', 'listing-cell-synthesis', 'listing-table-synthesis', 'listing-labeled-venue', 'listing-crossed-field', 'listing-row-quote', 'listing-row-and-cell', 'listing-empty-items'}
    listing_text = f'展示\t掲載期間\n{titles[0]}\t{dates[0]}\n{titles[1]}\t{dates[1]}'
    columns = ['展示', '掲載期間']
    venues = ['市立美術館', '' if labeled_venue else '現代美術センター']
    if extra_column:
        columns.append('会場')
        listing_text = '\n'.join(['\t'.join(columns), *(
            '\t'.join(row) for row in zip(titles, dates, venues, strict=True))])
    publisher_check = submission.startswith('text-listing-publisher-')
    publisher_proven = submission == 'text-listing-publisher-proven'
    wrong_label = submission == 'text-listing-publisher-wrong-label'
    companion_listing = publisher_check or submission == 'text-listing-companion'
    if publisher_check:
        urls[2] = 'https://museum.test/admission?show=(2026)&lang=ja'
    extended_listing = code_mode or submission == 'text-listing-extended'
    complete_line = submission == 'text-listing-complete-line'
    coquoted_listing = complete_line or submission == 'text-listing-coquote'
    section_listing = submission in {'text-listing-sections', 'text-listing-sections-body', 'text-listing-repeated-detail', 'text-listing-sections-empty'}
    section_body = submission in {'text-listing-sections-body', 'text-listing-repeated-detail'}
    section_empty = submission == 'text-listing-sections-empty'
    linked_listing = submission in {'linked-listing-fallback', 'linked-listing-items', 'linked-listing-anchors-only', 'linked-listing-named-passage', 'linked-listing-competing-subject'}
    competing_subject = submission == 'linked-listing-competing-subject'
    named_passage = submission == 'linked-listing-named-passage' or competing_subject
    anchors_only = submission == 'linked-listing-anchors-only' or named_passage
    prose_listing = linked_listing or section_listing or companion_listing or extended_listing or coquoted_listing or submission in {'text-listing', 'text-listing-crossed-field'}
    companion_title = f'{titles[0]} | 入場券' if companion_listing else '入場券'
    prose_records = [f'{title}\n{date}' for title, date in zip(titles, dates, strict=True)]
    if submission == 'linked-listing-items':
        prose_records[0] = '市立美術館主催\n\n' + prose_records[0]
    named_fact = (f'{titles[0]}、ただし {titles[1]} は {dates[0]} まで。' if competing_subject
                  else f'{titles[0]} — {dates[0]}まで。')
    prose_source = '\n'.join(prose_records) + ('\n次の展示' if complete_line else '')
    captured_sections = [{'title': title, 'detail': date} for title, date in zip(titles, dates, strict=True)]
    if submission == 'text-listing-repeated-detail':
        captured_sections[0]['detail'] = '開催期間 ' + dates[0]
        captured_sections[1]['detail'] = '参考 ' + dates[0] + ' 開催期間 ' + dates[1]
    if section_listing and not section_empty and not section_body:
        for section in captured_sections:
            section['detail'] = f"開催情報。{section['detail']}を予定しています。"
    summaries = ['作家が幼少期の町に戻り記憶をたどります。', '二人の画家が移住先で共同制作に挑みます。']

    def read(invocation):
        pages = [page['url'] for page in invocation.arguments['pages']]
        if named_passage and receipts:
            assert pages == (urls[:2] if competing_subject else [urls[1]])
            receipts.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection',
                'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'} for url in pages],
                'documents': [{'url': url, 'document_title': titles[urls.index(url)],
                               'text': dates[1] if url == urls[1] else '会場は東館です。'} for url in pages],
            })
        if prose_listing:
            assert pages == [listing, urls[2]]
            receipts.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection',
                'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'} for url in pages],
                'documents': [
                    {'url': listing, 'document_title': '開催中の展示', 'text': prose_source,
                     **({'table_text': listing_text, 'table_headers': [{'offset': 0, 'columns': columns}]}
                        if late_code_search else {}),
                     **({'atomic_text_capture': True, 'section_records': captured_sections,
                         'text': ('\n'.join(row['title'] + '\n' + row['detail'] for row in captured_sections)
                                  if section_body else ('お知らせとサイトの案内。' * 24) + '\n' + prose_source)}
                        if section_listing else
                        {'atomic_text_capture': True, 'section_records': captured_sections} if not linked_listing else {}),
                     **({'atomic_text_capture': True, 'text': named_fact if named_passage else '\n\n'.join(prose_records),
                         'listing_extraction': {'status': 'completed', 'matched_links': 2},
                         'links': [{'url': url, 'text': record, 'listing_content_link': True,
                                    'listing_model_item': True}
                                   for url, record in zip(urls[:2], titles if anchors_only else prose_records, strict=True)]}
                        if linked_listing else {}),
                     **({'links': [{'url': urls[2], 'text': companion_title}]} if submission == 'text-listing-companion' else {}),
                     **({'links': [{'url': urls[2], 'text': '展覧会の紹介' if wrong_label else '公式販売先' if publisher_proven else '入場券'},
                                   {'url': urls[0], 'text': '展覧会の紹介'}]} if publisher_check else {})},
                    {'url': urls[2], 'document_title': companion_title, 'text': '入場券を申し込む。'},
                ],
            })
        if pages == [listing]:
            assert discover_items or listing_records
            if listing_records:
                receipts.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection',
                'pages': [{'page_url': listing, 'requested_url': listing, 'status': 'completed', 'read_kind': 'text'}],
                'documents': [{'url': listing, 'document_title': '開催中の展示', 'text': prose_source if retained_prose else listing_text.replace('\t', '\n') if listing_records else '開催中の展示を探す。',
                    **({'atomic_text_capture': True, 'section_records': captured_sections} if retained_prose else {}),
                    **({'atomic_text_capture': True, 'section_records': [
                        {'title': title, 'detail': summary} for title, summary in zip(titles, summaries, strict=True)]}
                       if listing_with_sections else {}),
                    **({'table_text': listing_text, 'table_headers': [
                        {'offset': 0, 'columns': columns}]} if listing_records else {}),
                    'links': [{'url': url, 'text': title} for url, title in zip(urls, [*titles, '入場券'])]}],
            })
        receipts.append(invocation.invocation_id)
        if automatic_fact_read:
            assert pages == [urls[1], urls[0]]
            if failed_fact_read:
                return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
                    'result_kind': 'browser_page_collection',
                    'completed_pages': 0,
                    'pages': [{'requested_url': url, 'status': 'failed', 'read_kind': 'text',
                               'error': '', 'failure_scope': 'invocation', 'failure_reason': 'source_timeout'} for url in pages],
                    'documents': [],
                }, error='The requested pages could not be read')
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection',
                'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'}
                          for url in pages],
                'documents': [{'url': urls[1], 'document_title': titles[1], 'text': dates[1]},
                              {'url': urls[0], 'document_title': titles[0], 'text': captured_review,
                    **({'document_title': f'{titles[0]} 展覧会レビュー', 'atomic_text_capture': True,
                        'text': f'サイト案内\n{titles[0]}\n{extra_fact}\n' + '展示室の案内。' * 12}
                       if search_review_heading else {}),
                    **({'table_text': '氏名\t役割\n無関係な人物\t制作者',
                        'table_headers': [{'offset': 0, 'columns': ['氏名', '役割']}]}
                       if review_has_incidental_table else {}),
                    **({'document_title': titles[0], 'primary_heading': titles[0],
                        'text': f'{titles[0]}\n{release_line}\n{extra_fact}\n'}
                       if mixed_review_facts else {}),
                    **({'primary_heading': f'{titles[0]} を紹介する特集記事',
                        'headings': [{'level': 1, 'text': f'{titles[0]} を紹介する特集記事'}],
                        'text': f'サイト案内\n{titles[0]} を紹介する特集記事\n{review_lead}\n\n関連展示の案内。'}
                       if submission == 'listing-review-synthesis' or later_paragraph else {})}],
            })
        assert pages == urls
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'} for url in urls],
            'documents': [
                {'url': urls[0], 'document_title': review_title,
                 'text': captured_review if follow_up_fact else dates[0],
                 **({'document_title': f'{titles[0]} (展覧会)', 'atomic_text_capture': True,
                     'text': f'概要\n{titles[0]}\n\n詳細情報\n{dates[0]}'}
                    if submission == 'standalone-native-heading' else {}),
                 'links': [{'url': urls[2], 'text': '入場券'}],
                 **({'atomic_text_capture': True, 'headings': [{'level': 1, 'text': title} for title in
                     (titles if submission == 'listing-unrelated-review-fact' else titles[:1])]}
                    if submission in {'listing-heading-review-fact', 'listing-unrelated-review-fact'} else {})},
                {'url': urls[1], 'document_title': titles[1], 'text': dates[1],
                 **({'links': [{'url': urls[2], 'text': '入場券'}]} if typed_follow_up else {})},
                {'url': urls[2], 'document_title': f'{titles[0]} | 入場券' if typed_follow_up else '入場券',
                 'text': '入場券を申し込む。'},
            ],
        })

    registry.register(ToolSpec('browser_read_pages', 'Public page fixture', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)

    searches = []
    if checkpoint_search or late_code_search:
        from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
        from nullion.tools import register_search_plugin

        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            'itemized-search-fixture', GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
            PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
        monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
        monkeypatch.setenv('NULLION_PROVIDER_BINDINGS', 'search_plugin=brave_search_provider')
        monkeypatch.setenv('NULLION_BRAVE_SEARCH_API_KEY', 'fixture-key')

        def discover(query, _limit):
            searches.append(query)
            rows = [{'url': urls[1], 'title': titles[1], 'snippet': dates[1]}]
            if late_code_search:
                rows.append({'url': urls[0], 'title': titles[0], 'snippet': dates[0]})
            if fact_before_video and 'YouTube' in query:
                return [{'url': 'https://video.test/trailer', 'title': f'{titles[0]} | 予告動画'}]
            if automatic_fact_read:
                rows.append({'url': urls[0], 'title': f'{titles[0]} | 公開情報', 'snippet': extra_fact})
            return rows

        monkeypatch.setattr('nullion.providers.resolve_plugin_provider_kwargs', lambda **_: {'web_searcher': discover})
        register_search_plugin(registry, web_searcher=discover)

    class Model:
        calls = 0

        def create(self, **options):
            try:
                return self.respond(**options)
            except Exception as exc:
                if not hasattr(self, "error"):
                    self.error = exc
                raise

        def respond(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                if listing_records:
                    scope = next(tool for tool in options['tools'] if tool['name'] == 'request_tool_scope')
                    discovery = scope['input_schema']['properties']['initial_public_search']['description']
                    assert 'qualifying facts' in discovery
                return call('request_tool_scope', {'capabilities': ['web'],
                    **({'research_effort': 'extended'} if extended_listing else {}),
                    'tool_names': ['browser_read_pages', 'web_search'] if checkpoint_search or late_code_search else ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'evidence_policy': 'fresh', 'required_outcomes': [
                        {'id': 'shows', 'description': '二展の開催期間',
                         'kind': 'source_link' if discover_items else 'fact',
                         'itemized': {'minimum': 2, 'minimum_request_excerpt': '二つ',
                                      'allow_alternative_items': submission == 'identity-only', 'fields': [
                            {'id': 'date', 'label': '開催期間', 'request_excerpt': '開催期間',
                             **({'source_labels': ['掲載期間']} if date_column else {'presentation': 'synthesis'} if section_body else {})},
                            *([{'id': 'venue-detail', 'label': '会場', 'source_labels': ['会場']}] if labeled_venue
                              else [{'id': 'venue-detail', 'label': 'おすすめ', 'presentation': 'synthesis'}] if cell_synthesis
                              else [{'id': 'venue-detail', 'label': '最寄り駅'}] if extra_column else []),
                            *([{'id': 'opening', 'label': '公開情報', 'required': True,
                               **({'presentation': 'synthesis'} if synthesis_review else {})}] if typed_follow_up else []),
                            *([{'id': 'release', 'label': '初公開日', 'source_labels': ['初公開日'],
                               'date_window': {'start': '2026-12-01', 'end': '2026-12-31'}}] if mixed_review_facts else []),
                            *([{'id': 'summary', 'label': '展示の内容'},
                               {'id': 'mismatched', 'label': '関連項目', 'required': False}] if listing_with_sections else []),
                            {'id': 'ticket',
                             'label': '公式展示ページ' if submission == 'primary-title-link' else '入場券',
                             'kind': 'source_link', 'required': False,
                             **({'link_authority': 'publisher'} if publisher_check else {})},
                        ]}},
                        *([{'id': 'venue', 'description': requested_link, 'kind': 'source_link', 'required': independent_link,
                            **({'request_excerpt': requested_link} if independent_link else {})}]
                          if separate_link else []),
                        *([{'id': 'optional_booking', 'description': '入場券の案内', 'kind': 'fact', 'required': False,
                            'itemized': {'minimum': 2, 'minimum_request_excerpt': '二つ', 'fields': [
                                {'id': 'video', 'label': '公式動画', 'kind': 'source_link', 'required': False}]}}]
                          if split_optional_links else []),
                        *([{'id': 'coverage', 'description': '調査範囲', 'kind': 'read_coverage'}]
                          if extended_listing else []),
                    ]})
            if self.calls == 2:
                pages = [listing, urls[2]] if prose_listing else [listing] if discover_items or listing_records else urls
                arguments = {'independent_pages': True, 'pages': [{'url': url, 'read_kind': 'text'} for url in pages]}
                if late_code_search:
                    assert 'code_mode' in {tool['name'] for tool in options['tools']}
                    return call('code_mode', {'tool_names': ['browser_read_pages', 'web_search'],
                        'code': f"call_tool('browser_read_pages', {arguments!r})\n"
                                "call_tool('web_search', {'query': '展覧会の資料'})"})
                if code_mode:
                    assert [tool["name"] for tool in options["tools"]] == ["browser_read_pages"]
                return call('browser_read_pages', arguments)
            if named_passage and self.calls == 4:
                assert len(receipts) == 2
                proof = capture_proof(_captured_document(options, urls[1]), dates[1])
                return call('present_research_answer', {'items': [
                    {'outcome': 'shows', 'retained_item': 2,
                     'fields': {'date': {'status': 'supported', 'evidence': proof}}}
                ]})
            if automatic_fact_read and self.calls > 4:
                # A new subject can introduce an unresolved required field.
                # No other leads are available from this provider.
                assert self.calls == 5
                if two_fields:
                    assert len(receipts) == 2
                    assert _captured_document(options, urls[1])["text_windows"]
                    return call('present_research_answer', {'items': []})
                gaps = missing_evidence(options)
                assert gaps and all(gap['outcome'] == 'shows' and gap['subject'] in titles for gap in gaps)
                schema = options['tools'][0]['input_schema']['properties']
                assert schema['search_queries']['items']['properties']['gap_id']['enum'] == [
                    gap['gap_id'] for gap in gaps]
                return call('present_research_answer', {'items': []})
            if automatic_fact_read and self.calls == 4:
                self.follow_up_tools = [tool['name'] for tool in options['tools']]
                assert len(receipts) == 2
                assert self.follow_up_tools == ['present_research_answer']
                if not search_without_item:
                    metadata = next(json.loads(line) for message in options['messages']
                                    for block in message['content'] for line in block.get('text', '').splitlines()
                                    if line.startswith('{"request_context":') and '"retained_items"' in line)
                    retained = metadata['retained_items'][0]
                    assert retained['title'] == titles[0] and retained['retained_item'] == 1
                    assert isinstance(retained['complete'], bool) and isinstance(retained['discovery_only'], bool)
                    if submission == 'listing-automatic-fact-read':
                        assert retained['prior_conclusions'] == {'date': dates[0]}
                    if failed_fact_read:
                        assert 'opened_sources' not in retained and 'opened_search_sources' not in metadata
                        assert {row['requested_url'] for row in metadata['failed_pages']} == set(urls[:2])
                    else:
                        assert metadata['opened_search_sources'] == sorted(urls[:2])
                        assert 'opened_sources' not in retained
                    if review_has_incidental_table:
                        packet, = [block['text'] for message in options['messages'] for block in message['content']
                                   if block.get('text', '').startswith('Retained native document evidence')]
                        documents = {document['source_url']: document
                                     for entry in json.loads(packet.splitlines()[-2])
                                     for document in entry.get('documents', ())}
                        windows = documents[urls[0]]['text_windows']
                        assert any(extra_fact in window['value'] and window.get('evidence_ref') for window in windows)
                        if mixed_review_facts:
                            assert any(release_line in window['value'] and window.get('evidence_ref') for window in windows)
                        assert '無関係な人物' not in packet
                        assert any(window.get('passage_kind') == 'table_rows'
                                   for window in documents[listing]['text_windows'])

                listing_doc = _captured_document(options, listing)
                def listing_cell(value):
                    return capture_proof(listing_doc, value)

                items = [{'outcome': 'shows', 'title': listing_cell(titles[1]),
                          'fields': {'date': {'status': 'supported', 'evidence': listing_cell(dates[1])}}}]
                if not failed_fact_read:
                    opened = _captured_document(options, urls[0])
                    fields = {'opening': {'status': 'supported', 'evidence': listing_cell(dates[0])
                                          if wrong_synthesis_cell else capture_proof(opened, extra_fact)}}
                    if synthesis_review:
                        fields['opening']['statement'] = recommendation
                    if search_without_item or retained_date_dedup:
                        fields['date'] = {'status': 'supported', 'evidence': listing_cell(dates[0])}
                    if mixed_review_facts:
                        fields['release'] = {'status': 'supported', 'evidence': capture_proof(opened, release_line)}
                    items.insert(0, {'outcome': 'shows', 'fields': fields,
                                     **({'title': listing_cell(titles[0])} if search_without_item else {
                                         'retained_item': 6 if unknown_retained_item else 1})})
                if contextual_query:
                    first, second = [call('present_research_answer', {'items': [item]}) for item in items]
                    return {**first, 'content': [*first['content'], {**second['content'][0], 'id': 'second-publication'}]}
                return call('present_research_answer', {'items': items})
            if checkpoint_search and self.calls == 4:
                assert [tool['name'] for tool in options['tools']] == ['present_research_answer']
                destinations = urls + [f'https://unseen.test/{index}' for index in range(4)] if typed_follow_up else urls
                return call('present_research_answer', {'items': [], 'destination_checks': [
                    {'outcome': 'shows', 'url': url} for url in destinations]})
            if scope_update and self.calls == 3:
                names = {tool['name'] for tool in options['tools']}
                assert 'request_tool_scope' not in names and 'browser_read_pages' in names
                # An older producer's in-flight update must still preserve authorization.
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': [],
                    'outcome_updates': [{'id': 'shows', 'status': 'pending'}]})
            if discover_items and not listing_records and self.calls == (4 if scope_update else 3):
                names = {tool['name'] for tool in options['tools']}
                assert 'browser_read_pages' in names and 'present_research_answer' not in names
                return call('browser_read_pages', {'independent_pages': True,
                    'pages': [{'url': url, 'read_kind': 'text'} for url in urls]})
            tool = next(tool for tool in options['tools'] if tool['name'] == 'present_research_answer')
            if submission == 'identity-only' and self.calls == 4:
                assert {t['name'] for t in options['tools']} == {'browser_read_pages', 'present_research_answer'}
                assert set(tool['input_schema']['properties']) == {'items', 'destination_checks'}
                assert 'missing_evidence' in str(options['messages'])
                return call('present_research_answer', {'items': []})
            assert 'items' in tool['input_schema']['required']
            from nullion.chat_text import present_user_choices_definition
            properties = tool['input_schema']['properties']
            expected = {'items', 'outcome_updates', 'follow_up', 'captions'}
            assert set(properties) == expected
            assert properties['captions']['additionalProperties'] is False
            assert 'links' in properties['captions']['properties']
            required = set(tool['input_schema']['required'])
            assert required in ({'items'}, {'items', 'follow_up'})
            follow, reason = properties['follow_up']['anyOf']
            assert reason == {'enum': ['user_opt_out']}
            assert follow == present_user_choices_definition()['input_schema']
            assert 'source_groups' not in options['system']
            slots = tool['input_schema']['properties']['items']['items']['properties']['fields']
            assert slots['type'] == 'object' and 'additionalProperties' in slots
            if prose_listing:
                assert [tool['name'] for tool in options['tools']] == ['present_research_answer']
                assert slots['propertyNames']['enum'] == ['date', 'ticket']

                if linked_listing:
                    packet = next(block['text'] for message in options['messages'] for block in message['content']
                                  if block.get('text', '').startswith('Retained native document evidence'))
                    document = next(doc for view in json.loads(packet.splitlines()[-2])
                                    for doc in view.get('documents', ()) if doc['source_url'] == listing)
                    cards = document['linked_listing_records']
                    assert [card['text'] for card in cards] == (titles if anchors_only else prose_records)
                    if anchors_only:
                        assert any(dates[0] in window['value'] for window in document['text_windows'])
                    assert all(card['record_evidence_ref'] and card['listed_url_evidence_ref'] for card in cards)
                    if named_passage:
                        window = next(window for window in document['text_windows'] if named_fact in window['value'])
                        return call('present_research_answer', {'items': [
                            {'outcome': 'shows', 'candidate_id': card['record_evidence_ref'],
                             'fields': {'date': {'status': 'supported', 'evidence': {
                                 'evidence_ref': window['evidence_ref'], 'quote': named_fact}}}}
                            for card in cards
                        ]})
                    if submission == 'linked-listing-items':
                        return call('present_research_answer', {'items': [
                            {'outcome': 'shows',
                             'candidate_id': card['record_evidence_ref'], 'candidate_name': title,
                             'fields': {'date': {'status': 'supported', 'evidence': {
                                 'evidence_ref': card['record_evidence_ref'], 'quote': date}}}}
                            for card, title, date in zip(cards, titles, dates, strict=True)
                        ]})

                    return call('present_research_answer', {'items': []})
                if section_listing:
                    packet = next(block['text'] for message in options['messages'] for block in message['content']
                                  if block.get('text', '').startswith('Retained native document evidence'))
                    document = next(doc for view in json.loads(packet.splitlines()[-2])
                                    for doc in view.get('documents', ()) if doc['source_url'] == listing)
                    if section_empty:
                        return call('present_research_answer', {'items': []})
                    assert [row['title'] for row in document.get('section_records', ())] == titles
                    assert bool(document['text_windows']) is section_body
                rows = _captured_document(options, listing)['section_records']
                first_date_index = int(submission == 'text-listing-crossed-field')
                items = []
                for index, row in enumerate(rows):
                    selected = first_date_index if index == 0 else index
                    date = prose_records[1][:-2] if index == 1 and coquoted_listing and not complete_line else dates[selected]
                    items.append({'outcome': 'shows', 'title': {'evidence_ref': row['title_evidence_ref']},
                                  'fields': {'date': {'status': 'supported', 'evidence': (
                                      capture_proof(document, date) if section_body else
                                      {'evidence_ref': rows[selected]['detail_evidence_ref'], 'quote': date})}}})
                if companion_listing:
                    destination = _captured_document(options, urls[2])
                    heading = {'evidence_ref': destination['title_evidence_ref']}
                    field = {'status': 'supported', 'evidence': {'evidence_ref': destination['opened_source_evidence_ref']}}
                    if publisher_check:
                        source = _captured_document(options, listing)
                        assert any(link.get('url') == urls[2] for link in source.get('links', ())), source.keys()
                    for item in items:
                        item['fields']['ticket'] = field
                    items.append({'outcome': 'shows', 'title': heading, 'fields': {'ticket': field}})
                    items.append(None)  # A malformed item must leave independently verified rows intact.
                return text(json.dumps({'items': items}, ensure_ascii=False))
            if retained_prose and self.calls == 3:
                row = _captured_document(options, listing)['section_records'][0]
                return call('present_research_answer', {'items': [{
                    'outcome': 'shows', 'title': {'evidence_ref': row['title_evidence_ref']},
                    'fields': {'date': {'status': 'supported', 'evidence': {
                        'evidence_ref': row['detail_evidence_ref'], 'quote': dates[0]}}},
                }], 'destination_checks': selected_destinations})
            if listing_records and self.calls == 3:
                packet = next(block['text'] for message in options['messages'] for block in message['content']
                              if block.get('text', '').startswith('Retained native document evidence'))
                document = _captured_document(options, listing)
                table = next(w for w in document['text_windows'] if w.get('passage_kind') == 'table_rows')
                refs = table['row_refs_by_line']
                assert len(set(refs.values())) >= len(titles)
                for title, date in zip(titles, dates, strict=True):
                    assert capture_proof(document, title)['evidence_ref'] == capture_proof(document, date)['evidence_ref']
                if listing_with_sections:
                    packet = json.loads(packet.splitlines()[-2])
                    document = next(doc for view in packet for doc in view.get('documents', ()) if doc['source_url'] == listing)
                    sections = {row['title']: row for row in document['section_records']}
                    assert set(sections) == set(titles)
                    return call('present_research_answer', {'items': [
                        {'outcome': 'shows', 'title': capture_proof(document, title), 'fields': {
                            key: {'status': 'supported', 'evidence': proof} for key, proof in (
                                ('date', capture_proof(document, dates[index])),
                                ('summary', {'evidence_ref': sections[title]['detail_evidence_ref']}),
                                ('mismatched', {'evidence_ref': sections[titles[1-index]]['detail_evidence_ref']}))}}
                        for index, title in enumerate(titles)]})
                if submission == 'listing-empty-items':
                    return call('present_research_answer', {'items': []})
                first_date = dates[1] if submission == 'listing-crossed-field' else dates[0]
                if submission in {'listing-row-quote', 'listing-row-and-cell'}:
                    first_date = listing_text.splitlines()[1]

                def quote(value):
                    return capture_proof(_captured_document(options, listing), value)

                first = {'outcome': 'shows', 'title': quote(titles[0]), 'fields': {} if title_only else {
                    'date': {'status': 'supported', 'evidence': quote(first_date)}}}
                if search_review_heading:
                    if synthesis_review:
                        first['fields']['date']['statement'] = '根拠のない開催期間。'
                    query = f'"{titles[0]}" 展覧会レビュー' + (' YouTube 予告動画' if fact_before_video else '')
                    searches = [{'query': query, 'subject': titles[0]}]
                    if contextual_query:
                        searches[0].update(outcome='optional_booking', field='video')
                        searches.append({'query': f'"{titles[0]}" 展覧会レビュー', 'subject': titles[0],
                                         'outcome': 'shows', 'field': 'opening'})
                    return call('present_research_answer', {'items': [first], 'search_queries': searches})
                if search_without_item:
                    return call('present_research_answer', {'items': [], 'search_queries': [
                        {'query': f'"{titles[0]}" 公開情報', 'subject': titles[0]}]})
                if submission == 'listing-row-and-cell':
                    first['fields']['date']['evidence'] = quote(dates[0])
                if selected_follow_up:
                    layout = ({'opening': '展示の候補です。', 'follow_up': {
                        'question': '次は？', 'options': ['料金比較', '経路確認']}}
                        if submission == 'listing-typed-follow-up' else {})
                    return call('present_research_answer', {**layout, 'items': [first],
                        'destination_checks': selected_destinations})
                if checkpoint_search:
                    assert [tool['name'] for tool in options['tools']] == ['present_research_answer']
                    return call('present_research_answer', {'items': [first], 'search_queries': [{'query': '空を描く 展覧会 開催期間'}]})
                if retain_items:
                    return call('present_research_answer', {'items': [first], 'destination_checks': [
                        {'outcome': 'shows', 'url': url} for url in urls]})
                if cell_synthesis:
                    evidence = quote(venues[0])
                    if submission == 'listing-table-synthesis':
                        evidence = {'evidence_ref': evidence['evidence_ref']}
                    first['fields']['venue-detail'] = {'status': 'supported', 'evidence': evidence,
                                                       'statement': '市立美術館を訪れたい方におすすめです。'}
                if labeled_venue:
                    first['fields']['venue-detail'] = {'status': 'supported', 'evidence': quote(dates[0])}
                return call('present_research_answer', {'items': [first,
                    {'outcome': 'shows', 'title': quote(titles[1]), 'fields': {
                        key: {'status': 'supported', 'evidence': quote(dates[1])}
                        for key in (('date', 'venue-detail') if labeled_venue else ('date',))}},
                ]})
            assert self.calls == (5 if scope_update or checkpoint_search else 4 if discover_items else 3)

            def proof(index, pointer, value):
                doc = _captured_document(options, urls[index])
                if pointer == 'url':
                    return {'evidence_ref': doc['opened_source_evidence_ref']}
                if pointer == 'document_title':
                    return {'evidence_ref': doc['title_evidence_ref']}
                return capture_proof(doc, value)

            if invalid_publication:
                reply = call('present_research_answer', {})
                reply['content'][0]['input_error'] = 'Truncated tool arguments'
                return reply
            if unstructured_follow_up:
                return text('二つ目の展示を確認しています。')
            if stalled_follow_up:
                return call('present_research_answer', {'items': [], 'search_queries': [{'query': '別の美術館の開催期間'}]})
            if retain_items:
                items = [{'outcome': 'shows', 'title': proof(1, 'document_title', titles[1]),
                          'fields': {'date': {'status': 'supported', 'evidence': proof(1, 'text', dates[1])}}}]
                if typed_follow_up:
                    metadata = ''.join(block.get('text', '') for message in options['messages']
                                       for block in message['content'])
                    assert '"retained_items"' in metadata and '"retained_item":1' in metadata
                    item = {'outcome': 'shows', 'retained_item': 1, 'fields': {
                        'ticket': {'status': 'supported', 'evidence': proof(2, 'url', urls[2])}}}
                    if follow_up_fact:
                        item['fields']['opening'] = {'status': 'supported', 'evidence': proof(0, 'text', extra_fact)}
                    items.append(item)
                return call('present_research_answer', {'items': items})

            if submission == 'unstructured':
                return text('二つ目の展示を確認しています。')
            if submission == 'invalid-items':
                return call('present_research_answer', {'items': [{'outcome': 'shows'}]})
            if submission == 'identity-only':
                return call('present_research_answer', {'items': [
                    {'outcome': 'shows', 'title': proof(0, 'document_title', titles[0]), 'fields': {}}]})
            if submission == 'aggregate-only':
                return call('present_research_answer', {'outcome_updates': [{'id': 'shows', 'status': 'verified',
                    'evidence': [proof(1, 'text', dates[1])]}]})
            items = []
            for index, title in enumerate(titles):
                field_source = 1 if submission == 'crossed-field' else index
                title_proof = proof(index, 'text' if index == 0 and submission == 'standalone-native-heading'
                                    else 'document_title', title)
                date_proof = (title_proof if not index and submission == 'title-as-field'
                              else proof(field_source, 'text', dates[field_source]))
                target = 0 if not index and submission == 'primary-title-link' else 2
                items.append({'outcome': 'shows', 'title': title_proof, 'fields': {
                    'date': {'status': 'supported', 'evidence': date_proof},
                    'ticket': {'status': 'supported', 'evidence': proof(target, 'url', urls[target])},
                }})
            return call('present_research_answer', {'items': items})

    conversation = 'web:itemized-evidence'
    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post('/api/chat', json={'conversation_id': conversation,
            'text': '開催中の展示を二つ推薦してください。開催期間と、分かれば入場券もお願いします。'
            + (requested_link if independent_link else '')})
        elapsed = time.monotonic() - started
    if hasattr(model, 'error'):
        raise model.error
    assert response.status_code == 200
    visible = response.json()['text']
    assert '2027年7月10日' not in visible
    assert 'Still to confirm' not in visible
    if submission in {'aggregate-only', 'unstructured', 'invalid-items', 'identity-only'}:
        assert all(date not in visible for date in dates), visible
        assert 'Sources checked' in visible and all(url in visible for url in urls), visible
        assert all(title not in visible for title in titles), visible
    elif unstructured_follow_up or stalled_follow_up or invalid_publication:
        assert titles[0] in visible and dates[0] in visible and listing in visible, visible
        # A partial publication must not silently append unselected neighboring rows.
        assert 'From the captured listing' not in visible and titles[1] not in visible, visible
        assert visible.count(listing) == 1 and '二つ目の展示を確認しています。' not in visible, visible
    elif submission == 'primary-title-link':
        assert all(title in visible and date in visible for title, date in zip(titles, dates, strict=True)), visible
        item_blocks = visible.strip().split('\n\n')
        assert all(any(title in block and date in block for block in item_blocks)
                   for title, date in zip(titles, dates, strict=True)), visible
        assert f'[公式展示ページ]({urls[0]})' in visible and visible.count(urls[0]) == 1, visible
        assert visible.count('[公式展示ページ](') == 1 and urls[2] not in visible
        assert '公式展示ページ (1/2)' in visible
    elif submission == 'linked-listing-items':
        for title, date, url in zip(titles, dates, urls[:2], strict=True):
            assert title in visible and date in visible and f']({url})' in visible, visible
        assert 'From the captured listing' not in visible
    elif competing_subject:
        assert dates[0] not in visible, visible
    elif named_passage:
        first, second = visible.split(f'**{titles[1]}**', 1)
        assert titles[0] in first and dates[0] in first and dates[0] not in second, visible
        assert 'From the captured listing' not in visible, visible
    elif anchors_only:
        assert listing in visible and 'I couldn’t find enough information' in visible, visible
        assert 'From the captured listing' not in visible and all(url not in visible for url in urls[:2]), visible
    elif linked_listing:
        assert 'From the captured listing' in visible
        for title, date, url in zip(titles, dates, urls[:2], strict=True):
            assert f'[{title}]({url}) — {date}' in visible, visible
        assert 'I couldn’t find enough information' in visible
    elif section_empty:
        assert 'From the captured listing' in visible and all(name in visible for name in [*titles, *dates]), visible
    elif prose_listing:
        assert (titles[0] in visible and dates[0] in visible) is (submission != 'text-listing-crossed-field'), visible
        assert listing in visible, visible
        if coquoted_listing and not complete_line:
            assert titles[1] not in visible and dates[1] not in visible, visible
        else:
            assert dates[1] in visible, visible
        if companion_listing:
            assert visible.count(urls[2]) == 1 and visible.count(titles[0]) == 1, visible
            label = '入場券'
            from html import escape
            from nullion.telegram_formatting import format_telegram_text

            telegram_html, _ = format_telegram_text(visible)
            assert f'<a href="{escape(urls[2], quote=True)}">{label}</a>' in telegram_html, visible
            assert companion_title not in visible, visible
    elif failed_fact_read:
        assert titles[0] in visible and dates[0] in visible and listing in visible, visible
        assert '公開情報 —' not in visible, visible
    elif submission == 'listing-empty-items':
        assert 'From the captured listing' in visible and listing in visible, visible
        for title, date in zip(titles, dates, strict=True):
            assert f'展示: {title} · 掲載期間: {date}' in visible, visible
    elif listing_records:
        if labeled_venue:
            assert f'会場 — {venues[0]}' in visible, visible
            assert visible.count(venues[0]) == 1 and all(visible.count(date) == 1 for date in dates), visible
        elif cell_synthesis:
            assert '市立美術館を訪れたい方におすすめです。' in visible, visible
            assert visible.count(venues[0]) == 1 and venues[1] not in visible, visible
        elif extra_column:
            assert all(venue not in visible for venue in venues), visible
            assert all(visible.count(date) == 1 for date in dates), visible
            assert '最寄り駅' not in visible, visible
        assert titles[0] in visible or submission == 'listing-crossed-field', visible
        assert (dates[0] in visible) is (submission not in {'listing-crossed-field', 'listing-title-only-fact-read'}), visible
        if submission in {'listing-row-quote', 'listing-row-and-cell'}:
            assert visible.count(dates[0]) == 1 and dates[0] in visible.split(titles[1], 1)[0], visible
        assert titles[1] in visible and dates[1] in visible and listing in visible, visible
    else:
        assert all(visible.count(title) == 1 for title in titles) and dates[1] in visible, visible
        assert visible.count(urls[2]) == 1, visible
        assert (dates[0] in visible) is (submission in {'complete', 'standalone-native-heading', 'listing-to-item', 'listing-outcome-update'}), visible
    events = runtime.store.list_conversation_events(conversation)
    turn = next(row for row in events if row['event_type'] == 'conversation.chat_turn')
    if extra_column or submission == 'listing-crossed-field':
        verification, = [row for row in events if row['event_type'] == 'conversation.research_items_verified']
        if extra_column:
            assert verification['newly_verified_items'] == 2 and not verification['rejected_items']
        else:
            assert verification['unpublished_fields'] == [
                {'outcome': 'shows', 'field': 'date', 'reason': 'different_record', 'count': 1}]
    if publisher_check:
        verification = next(row for row in events if row['event_type'] == 'conversation.research_items_verified')
        assert verification['unpublished_fields'] == [
            {'outcome': 'shows', 'field': 'ticket', 'reason': 'different_source', 'count': 1}]
        execution_id = verification['execution_id']
        assert execution_id
        assert any(row['event_type'] == 'conversation.model_timing' and row.get('execution_id') == execution_id
                   and row.get('compact_research_projection', {}).get('writer_submission_state') == 'normalized'
                   for row in events)
        assert any(row['event_type'] == 'conversation.tool_timing' and row.get('execution_id') == execution_id
                   and row.get('tool_name') == 'browser_read_pages' for row in events)
    if prose_listing:
        model_events = [row for row in events if row['event_type'] == 'conversation.model_timing']
        assert sum(row.get('compact_research_projection', {}).get('writer') == 'llamaindex'
                   for row in model_events) == (2 if named_passage else 1)
        if named_passage:
            assert dates[1] in visible, visible
    if extended_listing:
        assert next(row['output']['research_effort'] for row in turn['tool_results']
                    if row['tool_name'] == 'request_tool_scope') == 'extended'
    if split_optional_links:
        scope = next(row['output'] for row in turn['tool_results'] if row['tool_name'] == 'request_tool_scope')
        optional = next(row for row in scope['request_outcomes']['outcomes'] if row['id'] == 'optional_booking')
        assert optional['required'] is False and '入場券の案内' not in visible, visible
        assert 'Links I couldn’t find — 公式動画' in visible, visible
    if scope_update:
        scopes = [row['output'] for row in turn['tool_results'] if row['tool_name'] == 'request_tool_scope']
        assert len(scopes) == 2 and scopes[1]['scope_changed'] is False
    assert turn['response_fulfilled'] is ((named_passage and not competing_subject) or late_code_search or listing_with_sections or (separate_link and not independent_link) or publisher_check or (split_optional_links and not fact_before_video) or submission in {'linked-listing-items', 'complete', 'primary-title-link', 'standalone-native-heading', 'listing-to-item', 'listing-outcome-update', 'listing-records', 'listing-row-quote', 'listing-row-and-cell', 'listing-retained-items', 'listing-search-checkpoint', 'text-listing', 'text-listing-companion', 'text-listing-extended', 'text-listing-extended-code', 'text-listing-complete-line', 'text-listing-sections', 'text-listing-sections-body', 'text-listing-repeated-detail'}), visible
    assert len(receipts) == (2 if retain_items or named_passage else 1)
    if automatic_fact_read:
        # A supported detail for the first item leaves the second item's
        # required field outstanding. An unsuccessful first read adds no lead.
        expected_calls = 4 if failed_fact_read or unknown_retained_item or wrong_synthesis_cell or later_paragraph else 5
    elif named_passage or submission == "identity-only":
        expected_calls = 4
    else:
        expected_calls = 5 if scope_update or checkpoint_search else 4 if discover_items else 3
    assert model.calls == expected_calls and elapsed < 5, (model.calls, elapsed, visible)
    if late_code_search:
        assert searches == ['展覧会の資料']
        assert any(row.get('tool_names') == ['present_research_answer'] and row.get('research_writer') == 'llamaindex'
                   for row in events if row['event_type'] == 'conversation.model_timing')
    if listing_with_sections:
        projection = next(row['compact_research_projection'] for row in events
                          if row.get('compact_research_projection', {}).get('writer') == 'llamaindex')
        assert 0 < projection['evidence_packet_chars'] <= projection['evidence_packet_limit']
        assert projection['evidence_packet_limit'] > 12_000
        assert all(visible.count(summary) == 1 for summary in summaries), visible
        assert '関連項目 —' not in visible, visible
    if separate_link:
        scope = next(row['output'] for row in turn['tool_results'] if row['tool_name'] == 'request_tool_scope')
        outcomes = {row['id']: row for row in scope['request_outcomes']['outcomes']}
        assert outcomes['venue']['required'] is independent_link
        assert not outcomes['shows']['itemized']['fields'][-1]['required']
        timing = next(row for row in events if row['event_type'] == 'conversation.tool_timing'
                      and row.get('tool_name') == 'request_tool_scope')
        assert 'outcome_link_decisions' not in timing
        assert requested_link not in json.dumps(timing, ensure_ascii=False)
        assert all(title in visible for title in titles), visible
        assert (requested_link in visible) is independent_link, visible
    if checkpoint_search:
        expected_query = '"鏡の向こう" 開催期間' if title_only and not date_column else (
            '"鏡の向こう" 公開情報' if typed_follow_up else '空を描く 展覧会 開催期間')
        if two_fields:
            assert sorted(searches) == sorted([expected_query, f'"{titles[0]}" 公開情報'])
            batches = [t for t in turn["tool_results"] if t["tool_name"] == "web_search"]
            assert len(batches) == 1 and batches[0]["status"] == "completed"
        else:
            assert searches == ([f'"{titles[0]}" 展覧会レビュー']
                            if search_review_heading and (not fact_before_video or contextual_query) else [expected_query])
    if automatic_fact_read:
        if synthesis_review:
            assert (f'{recommendation} [museum.test]({urls[0]})' in visible) is (not (wrong_synthesis_cell or later_paragraph)), visible
            assert '公開情報 —' not in visible, visible
            verification = [row for row in events if row['event_type'] == 'conversation.research_items_verified']
            assert {'outcome': 'shows', 'field': 'opening',
                    'count': 2 if wrong_synthesis_cell or later_paragraph else 1} in verification[-1]['missing_required_fields']
            assert extra_fact not in visible and dates[0] in visible and '根拠のない開催期間。' not in visible, visible
            if mixed_review_facts:
                assert '初公開日 — 2026-12-05' in visible, visible
        else:
            assert (f'{extra_fact} [museum.test]({urls[0]})' in visible) is (not (unknown_retained_item or failed_fact_read)), visible
            if native_identity:
                assert repeated_copy not in visible
        assert urls[1] not in visible, visible
        timings = [row for row in events if row['event_type'] == 'conversation.tool_timing']
        assert [row['iteration'] for row in timings if row.get('tool_name') == 'browser_read_pages'] == [2, 3]
        if search_without_item or unknown_retained_item:
            verification = [row for row in events if row['event_type'] == 'conversation.research_items_verified']
            if search_without_item:
                assert [row['verified_items'] for row in verification] == [0, 2, 2]
            else:
                assert verification[-1]['rejected_items'] == {'unbound_title': 1}
                assert titles[0] in visible and dates[0] in visible, visible
        if title_only:
            if retained_date_dedup or date_column:
                assert visible.count(dates[0]) == 1 and f'開催期間 — {dates[0]}' in visible, visible
            else:
                assert extra_fact in visible and dates[0] not in visible, visible
            model_timing = next(row for row in events if row['event_type'] == 'conversation.model_timing'
                                and row['iteration'] == 3)
            projection = model_timing['compact_research_projection']
            assert projection['proposed_items'] == projection['shaped_items'] == 1
            verified = next(row for row in events if row['event_type'] == 'conversation.research_items_verified'
                            and row['iteration'] == 3)
            assert verified['verified_items'] == 1 and verified['complete_items'] == 0
    elif typed_follow_up:
        if submission == 'listing-typed-follow-up':
            # The second ticket is missing. Preserve the choices, not
            # an opening from an earlier, unfinished writer turn.
            assert '展示の候補です。' not in visible, visible
            assert visible.count('料金比較') == visible.count('経路確認') == 1, visible
        assert not searches
        assert len([row for row in events if row['event_type'] == 'conversation.tool_timing'
                    and row.get('tool_name') == 'browser_read_pages']) == 2
        first_item = visible.split(titles[1], 1)[0]
        assert visible.count(urls[2]) == 1 and f'[入場券]({urls[2]})' in first_item, visible
        assert dates[0] in first_item, visible
        if follow_up_fact:
            relevant = submission not in {'listing-unrelated-fact', 'listing-unrelated-review-fact'}
            # The item already shows a link named after the site, so this page is named after its detail.
            assert (f'{extra_fact} [公開情報]({urls[0]})' in first_item) is relevant, visible
            assert (extra_fact in visible) is relevant, visible
    record_property('itemized_publication_seconds', elapsed)


@pytest.mark.parametrize("final_pass,link_outcome,invalid_link,evidence_mode", [
    (False, True, None, None), (False, False, None, None), (True, True, None, None),
    pytest.param(False, True, None, "focused-single-source", id="focused-answer-from-one-source"),
    pytest.param(True, True, "iteration", None, id="iteration-limit-keeps-verified-page"),
    pytest.param(True, True, "writing", None, id="writing-limit-keeps-verified-page"),
    pytest.param(True, True, "writing-groups", None, id="unverified-companion-link-keeps-both-items"),
    pytest.param(True, True, None, "pending-shortlist", id="budget-keeps-one-supported-item-with-verified-links"),
    pytest.param(True, True, None, "pending-shortlist-telegram", id="telegram-budget-keeps-one-supported-item"),
    pytest.param(True, False, None, "pending-fact-only-shortlist", id="fact-only-budget-keeps-verified-outcomes"),
    pytest.param(True, True, None, "pending-companion", id="budget-keeps-item-and-discloses-missing-preferred-link"),
    pytest.param(True, True, None, "destination-only", id="budget-groups-verified-destinations-for-one-item"),
    pytest.param(False, True, None, "early-destination-only", id="early-publication-keeps-named-verified-destinations"),
    pytest.param(True, True, None, "cached-loop", id="cached-read-loop-publishes-the-supported-item-early"),
    pytest.param(True, True, None, "cached-loop-open-ended", id="open-ended-cached-loop-publishes-early"),
    pytest.param(True, True, None, "mixed-cache-loop", id="repeated-browser-batch-publishes-after-mixed-reuse"),
    pytest.param(True, True, None, "partial-cache-loop", id="incidental-failure-keeps-repeat-protection"),
    pytest.param(True, True, None, "empty-writer-timeout", id="writer-timeout-returns-captured-sources-without-card"),
    pytest.param(True, True, None, "empty-writer-timeout-telegram", id="telegram-writer-timeout-keeps-captured-sources"),
    pytest.param(True, True, None, "inspect", id="inspected-passage-reaches-shared-writer"),
    pytest.param(True, True, None, "native-inspection", id="open-ended-research-keeps-inspection-native"),
    pytest.param(True, True, None, "terminal-inspection", id="terminal-writer-compacts-large-inspection"),
    pytest.param(True, True, None, "partial-inspection", id="incidental-failure-keeps-compact-inspection"),
    pytest.param(False, True, None, "discovery-inspection", id="research-keeps-narrow-literal-evidence"),
    pytest.param(False, True, None, "literal-misses", id="research-remembers-all-missed-lookups"),
    pytest.param(False, True, None, "historical-literal-misses", id="research-remembers-missed-lookups-after-new-read"),
    pytest.param(False, True, None, "pending-read-coverage", id="pending-coverage-keeps-compact-evidence-without-closing-coverage"),
    pytest.param(False, True, None, "offset-inspection", id="open-ended-research-compacts-large-offset-read"),
    pytest.param(True, True, None, "mixed-inspection", id="mixed-text-and-json-inspections-stay-compact"),
    pytest.param(False, True, None, "link-correction", id="open-ended-link-correction-keeps-compact-evidence"),
    pytest.param(False, True, None, "fact-correction", id="open-ended-fact-correction-keeps-compact-evidence"),
    pytest.param(False, True, None, "unsupported-fact", id="unrepairable-fact-keeps-verified-item-without-rewrite"),
    pytest.param(False, True, None, "scope-stall", id="repeated-public-scope-publishes-from-captures"),
    pytest.param(False, True, None, "discovery-scope-stall", id="repeated-public-scope-reads-discovered-destinations"),
    pytest.param(False, True, None, "rejected-scope-telegram", id="telegram-rejected-scope-continues-to-source"),
    pytest.param(False, True, None, "payment-empty", id="empty-after-payment-keeps-browser-evidence"),
    pytest.param(False, True, None, "empty-search", id="empty-public-search-keeps-compact-browser-evidence"),
    pytest.param(False, True, None, "empty-search-batch", id="empty-public-search-batch-keeps-compact-browser-evidence"),
    pytest.param(False, True, None, "early-preferred-link", id="early-shortlist-keeps-two-picks-without-preferred-trailer"),
    pytest.param(False, True, None, "memory-preferred-link", id="optional-companion-preference-does-not-block-shortlist"),
    pytest.param(True, True, None, "splitter-error", id="short-source-skips-unavailable-splitter"),
    pytest.param(True, True, None, "grouped-prose", id="multi-source-fields-merge-into-one-visible-item"),
    pytest.param(True, True, None, "nested-source-prose", id="nested-source-links-appear-once-with-evidence-backed-labels"),
    pytest.param(True, True, None, "misbound-source-prose", id="structured-link-cannot-attach-another-item-source"),
])
def test_web_writer_uses_llamaindex_browser_passages(tmp_path, monkeypatch, record_property, final_pass,
                                                   link_outcome, invalid_link, evidence_mode):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    native_inspection = evidence_mode == "native-inspection"
    large_offset_inspection = evidence_mode == "offset-inspection"
    mixed_inspection = evidence_mode == "mixed-inspection"
    large_literal_inspection = mixed_inspection or evidence_mode in {
        "terminal-inspection", "discovery-inspection", "partial-inspection"}
    large_inspection = large_offset_inspection or large_literal_inspection
    fact_correction = evidence_mode == "fact-correction"
    unsupported_fact = evidence_mode == "unsupported-fact"
    citation_correction = fact_correction or evidence_mode == "link-correction"
    discovery_scope_stall = evidence_mode == "discovery-scope-stall"
    scope_stall = evidence_mode in {"scope-stall", "discovery-scope-stall"}
    rejected_scope = evidence_mode == "rejected-scope-telegram"
    historical_misses = evidence_mode == "historical-literal-misses"
    pending_coverage = evidence_mode == "pending-read-coverage"
    literal_misses = evidence_mode == "literal-misses" or historical_misses
    missing_phrases = ("夜間の入場", "Réservation obligatoire")
    empty_search_batch = evidence_mode == "empty-search-batch"
    empty_search = evidence_mode in {"empty-search", "payment-empty"} or empty_search_batch
    memory_preferred_link = evidence_mode == "memory-preferred-link"
    early_preferred_link = memory_preferred_link or evidence_mode == "early-preferred-link"
    focused_single_source = evidence_mode == "focused-single-source"
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if native_inspection else "off")
    inspect_first = large_inspection or evidence_mode in {"inspect", "native-inspection"}
    splitter_error = evidence_mode == "splitter-error"
    nested_source_prose = evidence_mode == "nested-source-prose"
    misbound_source_prose = evidence_mode == "misbound-source-prose"
    grouped_prose = nested_source_prose or misbound_source_prose or evidence_mode == "grouped-prose"
    telegram = rejected_scope or evidence_mode in {"pending-shortlist-telegram", "empty-writer-timeout-telegram"}
    fact_only_shortlist = evidence_mode == "pending-fact-only-shortlist"
    missing_companion = evidence_mode == "pending-companion"
    mixed_cache_loop = evidence_mode in {"mixed-cache-loop", "partial-cache-loop"}
    incidental_failure = evidence_mode in {"partial-cache-loop", "partial-inspection"}
    cached_loop = mixed_cache_loop or evidence_mode in {"cached-loop", "cached-loop-open-ended"}
    writer_timeout = evidence_mode in {"empty-writer-timeout", "empty-writer-timeout-telegram"}
    early_destination_only = evidence_mode == "early-destination-only"
    destination_only = evidence_mode == "destination-only" or early_destination_only or cached_loop
    pending_shortlist = evidence_mode in {"pending-shortlist", "pending-shortlist-telegram"} or (
        fact_only_shortlist or missing_companion or destination_only or early_preferred_link
    )
    grouped = invalid_link == "writing-groups" or pending_shortlist or unsupported_fact
    if splitter_error:
        from nullion import llama_research

        def unavailable(_chunk_size):
            raise ImportError("Fixture passage splitter unavailable")

        monkeypatch.setattr(llama_research, "_passage_splitter", unavailable)
    final_call = (6 if rejected_scope or discovery_scope_stall else 5 if mixed_cache_loop or scope_stall or historical_misses else
                  4 if cached_loop or inspect_first or citation_correction or empty_search or literal_misses else 3)
    if writer_timeout:
        monkeypatch.setenv("NULLION_DOCTOR_ENABLED", "true")
    if final_pass and not cached_loop:
        if invalid_link in {"writing", "writing-groups"} or pending_shortlist:
            # Scope selection precedes activation. The last research attempt must exercise the writer.
            monkeypatch.setenv("NULLION_RESEARCH_MODEL_CALLS", str(final_call - 1))
            monkeypatch.setenv("NULLION_RESEARCH_WRITING_CALLS", "1")
        else:
            monkeypatch.setenv("NULLION_RESEARCH_MODEL_CALLS", str(16 if invalid_link == "iteration" else final_call))
            monkeypatch.setenv("NULLION_AGENT_TURN_MAX_ITERATIONS", str(final_call))
            monkeypatch.setenv("NULLION_BROWSER_AGENT_TURN_MAX_ITERATIONS", str(final_call))
    registry = ToolRegistry()
    urls = ["https://gallery.test/heures_2026" if grouped_prose else "https://gallery.test/heures",
            "https://gallery.test/billet"]
    available_urls = urls[:1] if missing_companion or focused_single_source else urls
    heading = "Parcours des arts"
    second_heading = "Programme du jardin"
    companion_title = "Billetterie"
    unverified_url = "https://gallery.test/video"
    fact = "入場は午前10時からです。"
    filler = "Informations générales. " * (340 if large_inspection else 190) if inspect_first else ""
    release_date = "4 décembre"
    page_text = f"{filler}\n{fact}\n{filler}" if inspect_first else fact
    if evidence_mode == "terminal-inspection":
        page_text = f"{filler}\n\n{fact}\n光の庭\n\n{filler}"
    second_text = "À l’accueil, billet gratuit."
    later_url = "https://gallery.test/info"
    if historical_misses:
        second_text += " Programme détaillé de la galerie et des artistes." * 35
    if pending_coverage:
        second_text += " Inventaire complet des espaces de la galerie." * 50
    other_date = "11 décembre" if pending_shortlist else release_date
    if grouped:
        page_text = f"{heading}\n{release_date}\n{second_heading}\n{other_date}"
    links = ([{"url": f"https://gallery.test/archive/{i}/" + "detail" * 15, "text": f"告知 {i}"}
              for i in range(40)] if final_pass and not cached_loop else [])
    if invalid_link:
        links.insert(0, {"url": unverified_url, "text": "公式動画"})

    reads = []

    def read(invocation):
        mixed_batch = mixed_cache_loop and invocation.arguments.get("max_chars") == 1500
        reused = cached_loop and "max_chars" in invocation.arguments and not mixed_batch
        if not reused:
            reads.append(invocation.invocation_id)
        if discovery_scope_stall and len(reads) == 1:
            assert invocation.arguments["pages"][0]["read_kind"] == "items"
            listing_url = "https://listing.test/culture"
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection", "completed_pages": 1,
                "pages": [{"page_url": listing_url, "status": "completed", "read_kind": "items"}],
                "items": [{"title": heading, "url": urls[0], "source_url": listing_url}],
                "documents": [],
            })
        metadata = {"_native_reused_observation": {
            "origin_invocation_id": reads[0], "same_request": True, "external_read_executed": False,
        }} if reused else {}
        collected_urls = [later_url] if historical_misses and len(reads) > 1 else available_urls
        if rejected_scope:
            [read_page] = invocation.arguments["pages"]
            collected_urls = [read_page["url"]]
        pages = [] if pending_coverage else [
            {"page_url": url, "status": "completed", "read_kind": "text"} for url in collected_urls]
        if destination_only and len(pages) == 2:
            pages[1]["followed_link"] = {"source_url": urls[0], "destination_url": urls[1]}
        if incidental_failure and len(reads) == 1:
            pages.append({"requested_url": "https://gallery.test/unavailable", "status": "failed",
                          "read_kind": "text", "failure_reason": "source_timeout"})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            **({"reused_pages": 1} if mixed_batch else {}),
            "pages": pages,
            "documents": [{"url": url, "primary_heading": heading if index == 0 else companion_title,
                           **({"document_title": "Programme d’un autre musée"} if misbound_source_prose and index else {}),
                           "text": page_text if url == urls[0] or (not rejected_scope and index == 0) else second_text,
                           "links": [{"url": urls[0], "text": "開館時間"}] if rejected_scope and url == urls[1] else links}
                          for index, url in enumerate(collected_urls)],
        }, response_requirements=metadata)

    registry.register(ToolSpec("browser_read_pages", "Public page fixture", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",),
        independent_batch=("pages", "independent_pages"), input_schema={"type": "object"}), read)

    empty_queries = ["Parcours des arts vidéo officielle"]
    if empty_search_batch:
        empty_queries.append("庭園展覧会 公式動画")
    if empty_search:
        from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
        from nullion.tools import register_search_plugin

        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            "empty-public-search-fixture", GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
            PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
        monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
        monkeypatch.setenv("NULLION_PROVIDER_BINDINGS", "search_plugin=brave_search_provider")
        monkeypatch.setenv("NULLION_BRAVE_SEARCH_API_KEY", "fixture-key")

        def search(query, _limit):
            assert query in empty_queries
            return []

        if evidence_mode == "payment-empty":
            from urllib.error import HTTPError
            from nullion import providers

            def paid(*args):
                raise HTTPError("https://search.test/", 402, "Payment Required", {}, None)

            monkeypatch.setattr(providers, "_brave_web_search", paid)
            monkeypatch.setattr("nullion.chat_backend._ddg_html_search", search)
            monkeypatch.setattr("nullion.chat_backend._bing_feed_search", search)
            search = providers.resolve_plugin_provider_kwargs(
                plugin_name="search_plugin", provider_name="brave_search_provider")["web_searcher"]
        else:
            monkeypatch.setattr("nullion.providers.resolve_plugin_provider_kwargs", lambda **_: {"web_searcher": search})
        register_search_plugin(registry, web_searcher=search)

    class Model:
        calls = 0
        request_times = set()

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if focused_single_source:
                instructions = [options["system"]]
                for row in options["messages"]:
                    if row["role"] == "system":
                        value = row["content"]
                        instructions.extend([value] if isinstance(value, str)
                                            else [block.get("text", "") for block in value])
                self.request_times.update(line for section in instructions for line in section.splitlines()
                                          if line.startswith("Request started UTC: "))
            if self.calls == 1:
                outcomes = [{"id": "hours", "kind": "fact", "description": "入場時間"}]
                if link_outcome:
                    outcomes.append({"id": "source", "kind": "source_link", "description": "公式ページ"})
                if fact_only_shortlist:
                    outcomes.append({"id": "ticket", "kind": "fact", "description": "入場券の情報"})
                if unsupported_fact:
                    outcomes.append({"id": "capacity", "kind": "fact", "description": "定員"})
                if pending_coverage:
                    outcomes.append({"id": "coverage", "kind": "read_coverage", "description": "Scope des sources consultées"})
                if invalid_link or pending_shortlist and link_outcome:
                    outcomes.append({"id": "video", "kind": "source_link", "description": "公式動画",
                                     "required": not memory_preferred_link})
                tool_names = ["browser_read_pages", "web_search"] if empty_search else ["browser_read_pages"]
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": tool_names,
                    "required_tool_names": ["browser_read_pages"],
                    "research_effort": "focused" if focused_single_source else "standard",
                    "required_outcomes": outcomes})
            if discovery_scope_stall and self.calls == 2:
                return call("browser_read_pages", {"pages": [{"url": "https://listing.test/culture", "read_kind": "items"}]})
            if discovery_scope_stall and self.calls == 5:
                names = {tool["name"] for tool in options["tools"]}
                assert "browser_read_pages" in names and "request_tool_scope" not in names
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"} for url in urls]})
            if self.calls == 2 or cached_loop and 3 <= self.calls < final_call or rejected_scope and self.calls == 5:
                if rejected_scope:
                    assert "browser_read_pages" in {tool["name"] for tool in options["tools"]}
                targets = [urls[1 if self.calls == 2 else 0]] if rejected_scope else available_urls
                args = {"pages": [{"url": url, "read_kind": "text"} for url in targets]}
                if destination_only and len(args["pages"]) == 2:
                    args["pages"][1] = {"url": urls[0], "follow_link_text": "Billetterie", "read_kind": "text"}
                if cached_loop and self.calls > 2:
                    args["max_chars"] = 500 * self.calls
                read_reply = call("browser_read_pages", args)
                read_reply["content"][0]["id"] = f"browser-read-{self.calls}"
                return read_reply
            if (scope_stall or rejected_scope) and self.calls in {3, 4}:
                amendment = ({"required_outcomes": [{"id": "hours", "kind": "fact", "description": "変更した説明", "required": False}]}
                             if rejected_scope and self.calls == 3 else {})
                selection = call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "evidence_policy": "fresh", **amendment})
                selection["content"][0]["id"] = f"scope-{self.calls}"
                return selection
            if empty_search and self.calls == 3:
                return call("web_search", {"queries": empty_queries, "independent_queries": True}
                            if empty_search_batch else {"query": empty_queries[0]})
            if literal_misses and self.calls == 3:
                return call("inspect_retained_evidence", {"requests": [
                    {"invocation_id": reads[0], "json_pointer": f"/documents/{index}/text", "contains": phrase}
                    for index, phrase in enumerate(missing_phrases)
                ]})
            if historical_misses and self.calls == 4:
                next_read = call("browser_read_pages", {"pages": [{"url": later_url, "read_kind": "text"}]})
                next_read["content"][0]["id"] = "later-read"
                return next_read
            if pending_coverage and self.calls > final_call:
                return text(f"{fact}\n{urls[0]}")
            if inspect_first and self.calls == 3:
                if native_inspection:
                    names = {tool["name"] for tool in options["tools"]}
                    assert {"inspect_retained_evidence", "browser_read_pages"} <= names and "code_mode" not in names
                inspection = {"invocation_id": reads[0], "json_pointer": "/documents/0/text",
                              "length": 9_000 if large_inspection else len(fact),
                              **({"offset": len(filler) + 1}
                                 if native_inspection or large_offset_inspection else {"contains": "光の庭" if evidence_mode == "terminal-inspection" else fact})}
                requests = [inspection]
                if large_literal_inspection:
                    requests.append({**inspection, "contains": "検索した語は資料にありません。"})
                if mixed_inspection:
                    requests.append({"invocation_id": reads[0], "json_pointer": "/documents/1/links/0"})
                return call("inspect_retained_evidence", {"requests": requests})
            self.write_options = options
            if writer_timeout:
                raise TimeoutError("The final writer did not respond")
            assert self.calls == final_call or (citation_correction and self.calls == 3)
            names = {tool["name"] for tool in options["tools"]}
            assert "present_research_answer" in names
            in_correction = citation_correction and self.calls == final_call
            assert ("browser_read_pages" in names) is not (final_pass or in_correction or (scope_stall and not discovery_scope_stall))
            if scope_stall and not discovery_scope_stall:
                assert names == {"present_research_answer"}
            blocks = [block["text"] for row in options["messages"] for block in row["content"] if "text" in block]
            if empty_search:
                context, = [block for block in blocks if "Current outcomes and selected conversation context:" in block]
                metadata = json.loads(context.splitlines()[-2])
                assert metadata["searches_without_results"] == empty_queries
                assert metadata["failed_operations"] == []
            if pending_coverage:
                context, = [block for block in blocks if "Current outcomes and selected conversation context:" in block]
                coverage, = [outcome for outcome in json.loads(context.splitlines()[-2])["outcomes"]
                             if outcome["id"] == "coverage"]
                assert coverage["status"] == "pending" and coverage["required"]
            if in_correction:
                self.correction_packet = [block.splitlines()[-2] for block in blocks
                                          if block.startswith("Citation correction data")]
            packet, = [block for block in blocks if block.startswith("Retained native document evidence.")]
            sources = json.loads(packet.splitlines()[-2])
            if historical_misses:
                history, = [block for block in blocks if block.startswith("Earlier exact lookups missed")]
                misses = json.loads(history.splitlines()[-2])
                assert {window["missed_literal"] for window in misses} == set(missing_phrases)
                assert {window["invocation_id"] for window in misses} == {reads[0]}
            elif literal_misses:
                misses = [window for group in sources for window in group.get("current_inspected_windows", ())]
                assert [window["missed_literal"] for window in misses] == list(missing_phrases)
                assert all(window["inspection_status"] == "no_literal_match" and not window["content"]
                           for window in misses)
                assert {"inspect_retained_evidence", "browser_read_pages"} <= names
            entry = next(source for group in sources for source in group.get("documents", ())
                         if source["source_url"] == urls[0])
            if large_inspection:
                assert len(packet) < 8_700
                misses = [window for group in sources for window in group.get("current_inspected_windows", ())]
                if large_literal_inspection:
                    missed, = misses
                    assert missed["inspection_status"] == "no_literal_match" and not missed["content"]
                else:
                    assert not misses
                inspected_ranges = [item for group in sources for item in group.get("inspection_ranges", ())]
                assert len(inspected_ranges) == (2 if mixed_inspection else 1)
                inspected_range = inspected_ranges[0]
                assert inspected_range["invocation_id"] == reads[0]
                assert inspected_range["json_pointer"] == "/documents/0/text"
                if mixed_inspection:
                    fields = [item for group in sources for item in group.get("inspected_evidence_fields", ())]
                    assert any(item["value_preview"] == "告知 0" and item["evidence_ref"] for item in fields)
                if large_offset_inspection:
                    assert inspected_range["offset"] == len(filler) + 1
                passage = next(window for group in sources for window in group.get("inspected_evidence_blocks", ())
                               if fact in window["text"])
            elif inspect_first:
                inspected, = [window for group in sources for window in group.get("current_inspected_windows", ())]
                assert inspected["content"] == fact
                passage, = inspected["evidence_blocks"]
            else:
                passage = next(window for window in entry["text_windows"] if window["value"] == page_text)
            link = entry["opened_source_evidence_ref"]
            if unsupported_fact:
                date = {"evidence_ref": passage["passages"][0]["evidence_ref"]}
                return call("present_research_answer", {
                    "answer": f"**{heading}** — 80 places.",
                    "source_groups": [{"subject": heading, "fields": [
                        {"label": "Date confirmée", "evidence": date}]}],
                    "proofs": [{"outcomes": ["source"], "refs": [link]}],
                    "outcome_updates": [
                        {"id": "hours", "status": "verified", "evidence": [date]},
                        {"id": "capacity", "status": "verified", "evidence": [
                            {**date, "quote": "80 places"}]},
                    ],
                })
            if citation_correction:
                outcome = "hours" if fact_correction else "source"
                assert not in_correction
                return call("present_research_answer", {"answer": f"{fact}\n{urls[0]}",
                    "proofs": [{"outcomes": ["source" if fact_correction else "hours"],
                                "refs": [link if fact_correction else passage["evidence_ref"]]}],
                    "outcome_updates": [{"id": outcome, "status": "verified", "evidence": [
                        {"evidence_ref": "E0000000000000000"}]}]})
            if pending_shortlist:
                answer = f"{heading} [[{link}]]"
                proofs = [{"outcomes": ["source"], "refs": [link]}]
                if early_preferred_link:
                    fields = [capture_proof(entry, date) for date in (release_date, other_date)]
                    return call("present_research_answer", {
                        "answer": answer + ("\n\n公式動画は確認できませんでした。" if memory_preferred_link else ""),
                        "source_groups": [
                            {"subject": subject, "fields": [{"label": "Date confirmée", "evidence": field}]}
                            for subject, field in zip((heading, second_heading), fields, strict=True)],
                        "proofs": proofs,
                        "outcome_updates": [{"id": "hours", "status": "verified", "evidence": fields}],
                    })
                if not missing_companion:
                    companion = next(source for group in sources for source in group.get("documents", ())
                                     if source["source_url"] == urls[1])
                    trailer = companion["opened_source_evidence_ref"]
                    answer += f" [[{trailer}]]"
                    if fact_only_shortlist:
                        proofs = [{"outcomes": ["ticket"], "refs": [companion["text_windows"][0]["evidence_ref"]]}]
                    else:
                        proofs.append({"outcomes": ["video"], "refs": [trailer]})
                if destination_only:
                    return call("present_research_answer", {
                        "answer": answer,
                        "source_groups": [
                            {"subject": heading, "fields": [{"label": "Page officielle", "evidence": {"evidence_ref": link}}]},
                            {"subject": "Programme inventé", "fields": [
                                {"label": "Page officielle", "evidence": {"evidence_ref": trailer}}]},
                        ],
                        "proofs": proofs,
                    })
                return call("present_research_answer", {
                    "answer": answer,
                    "source_groups": [
                        {"subject": heading, "fields": [{"label": "Date confirmée", "evidence": capture_proof(entry, release_date)}]},
                        {"subject": second_heading, "fields": [{"label": "Date confirmée", "evidence": {**capture_proof(entry, other_date), "quote": "7 décembre"}}]},
                        {"subject": "Programme inventé", "fields": [{"label": "Date confirmée", "evidence": capture_proof(entry, release_date)}]},
                        {"subject": heading, "fields": [{"label": "Date du deuxième projet", "evidence": capture_proof(entry, other_date)}]},
                    ],
                    "proofs": proofs,
                })
            if invalid_link:
                return call("present_research_answer", {"answer": f"{heading} [[{link}]] {unverified_url}",
                    **({"source_groups": [
                        {"subject": title, "fields": [{"label": "Date confirmée",
                            "evidence": {"evidence_ref": cell["evidence_ref"]}}]}
                        for title, cell in zip((heading, second_heading),
                            (cell for cell in passage["passages"] if cell["value"] == release_date), strict=True)
                    ]} if grouped else {}),
                    "outcome_updates": [
                        {"id": "source", "status": "verified", "evidence": [{"evidence_ref": link}]},
                        {"id": "video", "status": "verified", "evidence": [{
                            "evidence_ref": "E0000000000000000",
                        }]},
                    ]})
            proofs = [{"outcomes": ["hours"], "refs": [passage["evidence_ref"]]}]
            if link_outcome:
                proofs.append({"outcomes": ["source"], "refs": [link]})
            if grouped_prose:
                companion = next(source for group in sources for source in group.get("documents", ())
                                 if source["source_url"] == urls[1])
                answer = (f"**Conseil : {heading} — sélection.**\n\n"
                          f"- **Détail** — {fact}\n- **Sources** — [Page]({urls[0]})")
                fields = [
                    {"label": "Page officielle", "evidence": {"evidence_ref": link}},
                ]
                if not misbound_source_prose:
                    fields.append({"label": "Billet", "evidence": {"evidence_ref": companion["text_windows"][0]["evidence_ref"]}})
                if nested_source_prose:
                    answer = (f"Voici le résultat.\n\n- **{heading}** — {fact}\n"
                              f"  Fiche — {urls[0]}\n  - [Page]({urls[0]})")
                    fields.append({"label": "Regarder en streaming",
                                   "evidence": {"evidence_ref": companion["opened_source_evidence_ref"]}})
                if misbound_source_prose:
                    answer = f"**{heading}**\n\n{fact}\n\n- [Page officielle]({urls[0]})"
                    fields.append({"label": "Deuxième page",
                                   "evidence": {"evidence_ref": companion["opened_source_evidence_ref"]}})
                return call("present_research_answer", {
                    "answer": answer, "source_groups": [{"subject": heading, "fields": fields}], "proofs": proofs})
            return call("present_research_answer", {"answer": f"{fact} [[{link}]]({urls[0]})", "proofs": proofs})

    conversation = "web:llama-final-writer"
    model = Model()
    request = "入場時間と公式ページを教えてください。"
    if not (final_pass or large_inspection or citation_correction or early_destination_only
            or scope_stall or rejected_scope or empty_search or early_preferred_link or literal_misses or unsupported_fact
            or pending_coverage) or evidence_mode == "cached-loop":
        request += " " + " ".join(urls)
    orchestrator = AgentOrchestrator(model_client=model)
    if telegram:
        from types import SimpleNamespace

        from nullion.config import load_settings
        from nullion.telegram_app import ChatOperatorService

        conversation = "telegram:123"
        runtime.active_tool_registry = registry
        settings = load_settings(env={
            "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123",
            "NULLION_TELEGRAM_CHAT_ENABLED": "true",
            "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
        })
        service = ChatOperatorService(runtime=runtime, settings=settings, bot_token=settings.telegram.bot_token,
                                      operator_chat_id="123", model_client=model, agent_orchestrator=orchestrator)
        delivered = []

        class Message:
            text = request
            message_id = 321
            reply_to_message = None
            chat = SimpleNamespace(id=123, send_action=lambda **kwargs: asyncio.sleep(0))

            async def reply_text(self, value, **kwargs):
                delivered.append(value)
                return SimpleNamespace(message_id=322 + len(delivered))

        started = time.monotonic()
        asyncio.run(service.on_message(SimpleNamespace(update_id=321, message=Message()), SimpleNamespace(bot=None)))
        elapsed = time.monotonic() - started
        visible = "\n".join(delivered)
    else:
        with TestClient(create_app(runtime, orchestrator, registry)) as client:
            started = time.monotonic()
            response = client.post("/api/chat", json={"conversation_id": conversation, "text": request})
        elapsed = time.monotonic() - started
        assert response.status_code == 200, response.text
        visible = response.json()["text"]
    events = runtime.store.list_conversation_events(conversation)
    models = [row for row in events if row["event_type"] == "conversation.model_timing"]
    for model_timing in models:
        definitions = model_timing.get("tool_definition_chars", {})
        assert set(model_timing.get("tool_names", ())) == set(definitions)
        assert model_timing["tool_count"] == len(definitions)
    if pending_coverage:
        turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
        assert fact in visible and urls[0] in visible, visible
        assert models[final_call - 1]["compact_research_handoff"] and not turn["response_fulfilled"]
        assert len(reads) == 1 and elapsed < 5, elapsed
        record_property("pending_coverage_compact_seconds", elapsed)
        return
    if unsupported_fact:
        assert heading in visible and "Date confirmée — 4 décembre" in visible, visible
        assert "80 places" not in visible and "定員" in visible, visible
        assert model.calls == final_call and len(reads) == 1 and elapsed < 5, elapsed
        turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
        assert not turn["response_fulfilled"]
        citation = next(row for row in events if row["event_type"] == "conversation.research_citation_rejected")
        assert citation["resolution"] == "published_grounded_partial"
        record_property("unrepairable_citation_partial_seconds", elapsed)
        return
    if empty_search and fact not in visible:
        turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
        pytest.fail(json.dumps({
            "tools": [(tool["tool_name"], tool["status"], tool["output"].get("reason"),
                       tool.get("error")) for tool in turn["tool_results"]],
            "model": [(row.get("iteration"), row.get("compact_research_handoff_skip"))
                      for row in events if row["event_type"] == "conversation.model_timing"],
        }))
    if writer_timeout:
        if not telegram:
            assert response.json()["type"] == "message" and not response.json().get("approval_id"), visible
        assert "Doctor paused research" not in visible and "Continue at" not in visible, visible
        assert urls[0] in visible and "Still missing" in visible, visible
        turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
        assert turn["response_fulfilled"] is False
        assert len(reads) == 1
        return
    if early_preferred_link:
        assert all(value in visible for value in (heading, second_heading, release_date, other_date, "公式動画")), visible
        assert ("Still missing" in visible) is not memory_preferred_link, visible
        turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
        assert turn["response_fulfilled"] is memory_preferred_link and model.calls == final_call, visible
        return
    if pending_shortlist:
        assert heading in visible, visible
        if destination_only:
            assert visible.index(urls[0]) < visible.index(urls[1]) < visible.index("Still missing"), visible
            assert visible.count(heading) == 1, visible
        else:
            assert "Date confirmée — 4 décembre" in visible, visible
        assert second_heading not in visible and "7 décembre" not in visible, visible
        assert "Programme inventé" not in visible and other_date not in visible, visible
        if fact_only_shortlist:
            import sqlite3

            runtime.checkpoint(force=True)
            with sqlite3.connect(runtime.checkpoint_path) as db:
                saved, = db.execute("SELECT payload FROM workflow_checkpoints WHERE conversation_id = ?",
                                    (conversation,)).fetchone()
            assert json.loads(saved)["outcomes"]["ticket"]["status"] == "verified"
            assert second_text in visible, visible
        elif missing_companion:
            assert visible.count(urls[0]) == 1 and urls[1] not in visible, visible
        else:
            destinations = [f'href="{url}"' if telegram else url for url in urls]
            assert all(visible.count(destination) == 1 for destination in destinations), visible
        assert "入場時間" in visible and ("公式動画" in visible) == missing_companion, visible
        turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
        assert turn["response_fulfilled"] is False
        assert not any(row["event_type"] == "conversation.research_citation_rejected" for row in events)
        if cached_loop:
            assert sum(row["tool_name"] == "browser_read_pages" for row in turn["tool_results"]) == (3 if mixed_cache_loop else 2)
            assert [tool["name"] for tool in model.write_options["tools"]] == ["present_research_answer"]
            assert "with a native read" not in model.write_options["system"]
            assert "in one browser_read_pages text batch" not in model.write_options["system"]
        assert model.calls == final_call and len(reads) == (2 if mixed_cache_loop else 1) and elapsed < 5, elapsed
        return
    if invalid_link:
        assert heading in visible and visible.count(urls[0]) == 1, visible
        assert unverified_url not in visible and "公式動画" in visible and "入場時間" in visible, visible
        if grouped:
            assert second_heading in visible and visible.count("Date confirmée — 4 décembre") == 2, visible
        turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
        assert turn["response_fulfilled"] is False
        assert model.calls == 3 and len(reads) == 1 and elapsed < 5, elapsed
        record_property("link_rejection_partial_seconds", elapsed)
        return
    if citation_correction:
        assert fact in visible and visible.count(urls[0]) == 1, visible
        assert 'Still missing' in visible
        assert len(reads) == 1 and model.calls == 3, visible
        turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
        assert turn["response_fulfilled"] is False
        return
    visible_source = f'href="{urls[0]}"' if rejected_scope else urls[0]
    assert fact in visible and visible.count(visible_source) == 1, (
        visible, [b.get("text", "")[:130] for row in getattr(model, "write_options", {}).get("messages", ())
                  for b in row["content"]],
        getattr(model, "correction_packet", ()),
        [(row.get("research_phase"), row.get("compact_research_handoff_skip"))
         for row in events if row["event_type"] == "conversation.model_timing"],
        [tool["name"] for tool in getattr(model, "write_options", {}).get("tools", ())],
    )
    if grouped_prose and not misbound_source_prose:
        assert visible.count(heading) == 1 and second_text in visible, visible
        assert not any(line.strip().endswith('Page officielle —') for line in visible.splitlines()), visible
        assert 'heures\\_2026' not in visible, visible
    assert "not opened" not in visible
    if nested_source_prose:
        assert visible.count(urls[1]) == 1 and "Regarder en streaming" not in visible, visible
    if misbound_source_prose:
        assert urls[1] not in visible and visible.count(heading) == 1, visible
    assert any(row["event_type"] == "conversation.chat_turn" and row["response_fulfilled"] is True for row in events)
    model_events = [row for row in events if row["event_type"] == "conversation.model_timing"]
    projection = model_events[-1]["compact_research_projection"]
    assert projection["evidence_path"] == "shared"
    assert projection.get("writer") == "llama_index"
    assert sum(row["event_type"] == "conversation.research_citation_rejected" for row in events) == int(citation_correction)
    assert len(reads) == (2 if historical_misses or rejected_scope or discovery_scope_stall else 1) and model.calls == final_call and elapsed < 5, elapsed
    if discovery_scope_stall:
        assert not any(row.get("reason") == "scope_selection_stalled" for row in events)
    if rejected_scope:
        turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
        rejected, = [row for row in turn["tool_results"] if row["output"].get("outcome_validation_error")]
        assert rejected["tool_name"] == "request_tool_scope"
        assert not any(row.get("reason") == "scope_selection_stalled" for row in events)
    if focused_single_source:
        assert len(model.request_times) == 1
        assert [row["iteration"] for row in model_events] == [1, 2, 3]
    record_property("llama_final_writer_seconds", elapsed)


@pytest.mark.parametrize("link_kind,explicit_first,discovery_overflow", [
    pytest.param("indexed-title", False, False, id="omitted-title-candidate"),
    ("source_link", False, False), ("listed_link", False, False),
    pytest.param("source_link", True, False, id="bounded-writer-prioritizes-explicit-source"),
    pytest.param("source_link", "redirect", False, id="bounded-writer-keeps-requested-source-after-redirect"),
    pytest.param("source_link", False, True, id="oversize-discovery-keeps-direct-source-packet"),
])
def test_public_research_keeps_fact_proofs_when_source_projection_is_incomplete(tmp_path, monkeypatch,
                                                                                record_property, link_kind,
                                                                                explicit_first, discovery_overflow):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    if explicit_first:
        monkeypatch.setenv("NULLION_AGENT_TURN_MAX_ITERATIONS", "6")
        monkeypatch.setenv("NULLION_BROWSER_AGENT_TURN_MAX_ITERATIONS", "6")
    indexed = link_kind == "indexed-title"
    # Force real omissions even when the compact writer fits all 16
    # documents in its normal window. Keep the production minimum intact.
    if indexed or explicit_first:
        monkeypatch.setattr("nullion.retained_work_context.RESEARCH_EVIDENCE_CHARS", 8200)
    if indexed:
        link_kind = "source_link"
    registry = ToolRegistry()
    urls = [f"https://gallery.test/exhibition-{index}" for index in range(4)]
    fact_url = ("https://gallery.test/programme/expo-zero" if explicit_first == "redirect"
                else urls[0] if explicit_first else urls[-1])
    answer_url = fact_url if link_kind == "source_link" else "https://gallery.test/tickets"
    check_omitted_index = link_kind == "source_link" and not explicit_first and not discovery_overflow
    archived_title = "Exposition de la collection"
    fact = "入場料は大人900円です。"
    secret = "sk-" + "z" * 60
    discoveries = [f"https://gallery.test/catalogue/{i}" for i in range(3)] if discovery_overflow else []
    # Four documents now fit the writer packet. Keep the same call count
    # and exercise actual overflow using independent multi-page batches.
    batches = [[url] for url in (*discoveries, *urls)]
    if not discovery_overflow:
        for batch in batches:
            if batch[0] != (urls[0] if explicit_first else fact_url):
                # Long addresses keep the packet over its limit, so that some pages have to be left out.
                batch.extend(f'{batch[0]}/part/{part}' + '/programme' * (12 if explicit_first else 0) for part in range(4))
    native_paths = {url: f'/documents/{i}/text' for batch in batches for i, url in enumerate(batch)}
    final_step = len(batches) + 2
    original_paths = {}

    def read(invocation):
        requested_url = invocation.arguments["pages"][0]["url"]
        if requested_url in discoveries:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection",
                "pages": [{"status": "completed", "requested_url": requested_url, "page_url": requested_url,
                           "read_kind": "items", "atomic_item_capture": True}],
                "items": [{"source_page_url": requested_url, "title": f"Exposition {index}",
                           "url": f"{requested_url}/choice/{index}/" + "programme/" * 65,
                           "compact_text": "Ouverture du programme. " * 20} for index in range(26)],
            })
        pages, documents = [], []
        for page in invocation.arguments["pages"]:
            requested_url = page["url"]
            url = fact_url if explicit_first == "redirect" and requested_url == urls[0] else requested_url
            page_text = fact if url == fact_url else "展覧会の詳細。"
            if not discovery_overflow and url != fact_url:
                page_text += " Programme complet et informations sur les artistes." * 70
            if url == urls[1]:
                page_text += secret
            pages.append({"status": "completed", "requested_url": requested_url, "page_url": url, "read_kind": "text"})
            documents.append({"url": url, "text": page_text,
                **({"document_title": archived_title} if check_omitted_index and url != fact_url else {}),
                "links": [{"url": answer_url, "text": "購入ページ"}]
                if url == fact_url and link_kind == "listed_link" else []})
        for index, doc in enumerate(documents):
            original_paths[invocation.invocation_id, f"/documents/{index}/text"] = doc["url"]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "pages": pages, "documents": documents})

    registry.register(ToolSpec("browser_read_pages", "Public page fixture", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",),
        independent_batch=("pages", "independent_pages"), input_schema={"type": "object"}), read)

    class Model:
        steps = 0

        def create(self, **options):
            try:
                return self.respond(**options)
            except Exception as exc:
                if not hasattr(self, "error"):
                    self.error = exc
                raise

        def respond(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                outcomes = [{"id": "price", "kind": "fact", "description": "入場料"},
                            {"id": "source", "kind": link_kind, "description": "公式ページ"}]
                if check_omitted_index:
                    outcomes.append({"id": "title", "kind": "fact", "description": "展覧会の題名"})
                if indexed:
                    outcomes = [{"id": "title", "kind": "fact", "description": "展覧会の題名",
                                 "itemized": {"fields": [{"id": "name", "label": "題名", "presentation": "item_identity"}]}}]
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "research_effort": "standard",
                    "required_outcomes": outcomes})
            if 2 <= self.steps < final_step:
                response = call("browser_read_pages", {"independent_pages": True, "pages": [
                    {"url": url, "read_kind": "items" if url in discoveries else "text"}
                    for url in batches[self.steps - 2]]})
                response["content"][0]["id"] += str(self.steps)
                return response
            blocks = [part["text"] for message in options["messages"] for part in message["content"]
                      if part.get("type") == "text"]
            assert self.steps == final_step
            packet, = [part for part in blocks if part.startswith("Retained native document evidence.")]
            assert secret not in packet
            omission_notice = ("Some discovery listings" if discovery_overflow else "Some captured documents")
            assert any(part.startswith(omission_notice) for part in blocks), (len(packet), [p[:38] for p in blocks])
            views = json.loads(packet.splitlines()[-2])
            if indexed:
                visible_urls = {d["source_url"] for group in views for d in group.get("documents", ())}
                handles = {(key, path) for group in views for key, fields in
                           group.get("omitted_document_pointers", {}).items() for path in fields}
                assert handles and handles == {key for key, url in original_paths.items() if url not in visible_urls}
            title_proofs = []
            if check_omitted_index:
                index, = [part for part in blocks if part.startswith("Opened pages outside the compact evidence view.")]
                omitted = json.loads(index.splitlines()[-2])
                shown = {row["source_url"] for group in views for row in group.get("documents", ())}
                omitted_urls = {row["url"] for row in omitted}
                if indexed:
                    assert omitted_urls and omitted_urls <= set(native_paths) - shown
                else:
                    assert omitted_urls == set(native_paths) - shown
                assert all(row["text_pointer"] == native_paths[row["url"]] and row["invocation_id"] for row in omitted)
                assert all(row["title"] == archived_title and row["opened_source_evidence_ref"] for row in omitted)
                if indexed:
                    tool = next(t for t in options["tools"] if t["name"] == "present_research_answer")
                    ids = tool["input_schema"]["properties"]["items"]["items"]["properties"]["candidate_id"]["enum"]
                    ref = omitted[0]["title_evidence_ref"]
                    assert ref in ids
                    return call("present_research_answer", {"items": [{"candidate_id": ref, "fields": {}}]})
                title_proofs = [{"outcomes": ["title"], "refs": [omitted[0]["title_evidence_ref"]]}]
            source = next(row for group in views for row in group.get("documents", ()) if row["source_url"] == fact_url)
            passage = next(window for window in source["text_windows"] if window["value"] == fact)
            inventory, = [part for part in blocks if part.startswith("Citation inventory (")]
            link_ref = next(key for key, row in json.loads(inventory.splitlines()[-2]).items()
                            if row["kind"] == link_kind and row["url"] == answer_url)
            answer = f"{fact} [[{link_ref}]]" + (f"\n\n{archived_title}" if check_omitted_index else "")
            proofs = [{"outcomes": ["price"], "refs": [passage["evidence_ref"]]},
                      {"outcomes": ["source"], "refs": [link_ref]}]
            if check_omitted_index:
                proofs = [{"outcomes": ["price", "source"], "refs": [passage["evidence_ref"], link_ref]},
                          *title_proofs]
            return call("present_research_answer", {"answer": answer, "proofs": proofs})

    model = Model()
    conversation = "web:native-fact-reference-after-projection"
    request = "展覧会の題名を一つ教えてください。" if indexed else "展覧会の入場料と公式ページを教えてください。"
    if explicit_first:
        request += f" {urls[0]}"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"conversation_id": conversation,
            "text": request})
        elapsed = time.monotonic() - started
    if hasattr(model, "error"):
        raise model.error
    assert response.status_code == 200, response.text
    events = runtime.store.list_conversation_events(conversation)
    timings = [row for row in events if row["event_type"] == "conversation.model_timing"]
    if indexed:
        assert archived_title in response.json()["text"], response.json()["text"]
        assert timings[-1]["compact_research_projection"]["selected_candidate_titles"] == 1
        return
    assert fact in response.json()["text"] and answer_url in response.json()["text"], (
        f"steps={model.steps}, "
        f"projection={timings[-1].get('compact_research_projection')}, reply={response.json()['text']}")
    turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
    assert turn["response_fulfilled"] is True
    if check_omitted_index:
        assert archived_title in response.json()["text"]
    last_call = [row for row in events if row["event_type"] == "conversation.model_timing"][-1]
    assert last_call["compact_research_projection"]["packet_status"] == "bounded"
    assert last_call["compact_research_projection"]["writer"] == "llama_index"
    assert not any(row["event_type"] == "conversation.research_citation_rejected" for row in events)
    assert model.steps == final_step and elapsed < (6 if discovery_overflow else 3)
    if discovery_overflow:
        assert last_call["text_chars"] < 18_000
        assert last_call["compact_research_projection"]["omitted_discovery_listings"] > 0
        record_property("final_model_message_chars", last_call["text_chars"])
    record_property("citation_first_pass_seconds", elapsed)


def test_scoped_public_search_avoids_a_round_trip_for_fresh_and_related_research(tmp_path, monkeypatch, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.connections import workspace_id_for_principal
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.preferences import save_preferences
    from nullion.tools import (
        ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_search_plugin,
    )
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    save_preferences({"outbound_request_mode": "allow_all"})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        "planned-public-read", GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC),
    ))
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
    monkeypatch.setenv("NULLION_PROVIDER_BINDINGS", "search_plugin=brave_search_provider")
    monkeypatch.setenv("NULLION_BRAVE_SEARCH_API_KEY", "local-fixture-key")
    sources = {"展覧会の候補": "https://gallery.test/east", "الغرف الفنية": "https://gallery.test/west"}
    old_url = "https://gallery.test/previous"
    historical_body = "前の展覧会は終了しました。" + "詳しい記録があります。" * 500
    unverified_url = "https://gallery.test/unverified"
    previous_action = "RECORDED-PARENT-ACTION-37"
    fact = "次の展示は4月に開催されます。"
    searches, reads = [], []
    scope_recovery_cases = {"retained-miss", "retained-refused", "retained-direct", "retained-unrelated",
                            "retained-malformed", "retained-limited"}
    registry = ToolRegistry()

    def search(query, limit):
        searches.append(query)
        return [{"url": sources[query], "title": query, "snippet": fact}]

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.append((invocation.invocation_id, urls))
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "page_url": url, "read_kind": "text"} for url in urls],
            "documents": [{"url": url, "text": fact} for url in urls],
        })

    monkeypatch.setattr("nullion.providers.resolve_plugin_provider_kwargs", lambda **kwargs: {"web_searcher": search})
    register_search_plugin(registry, web_searcher=search)
    registry.register(ToolSpec("browser_read_pages", "Public page fixture", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}), read)

    class Model:
        def __init__(self, queries, planned, related, early_replies, scope_only, policy):
            self.queries, self.planned, self.related = queries, planned, related
            self.early_replies = early_replies
            self.scope_only = scope_only
            self.policy = policy
            self.steps = 0
            self.scope_preflights = 0

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if is_tool_scope_request(kwargs):
                self.scope_preflights += 1
                # Historical bug: the classifier settled on retained evidence with
                # no fresh tools before seeing whether the parent covered this ask.
                return text('{"evidence_policy":"retained","web_action":"none","confidence":1}')
            if self.steps == 0 and not self.related:
                scope = next(t for t in kwargs["tools"] if t["name"] == "request_tool_scope")
                assert "outcome_updates" not in scope["input_schema"]["properties"]
                assert "initial_public_search" in scope["input_schema"]["properties"]
                assert len(json.dumps(scope, ensure_ascii=False, separators=(",", ":"))) < 36000
            self.steps += 1
            if self.scope_only:
                if self.steps == 1:
                    return call("request_tool_scope", {
                        "capabilities": ["web"], "tool_names": ["web_search", "browser_read_pages"],
                    })
                if self.scope_only == 2 and self.steps == 3:
                    return call("browser_read_pages", {"pages": [{"url": old_url, "read_kind": "text"}]})
            step = self.steps - bool(self.scope_only) - int(self.scope_only == 2 and self.steps > 3)
            if step <= self.early_replies:
                assert not kwargs.get("text_delta_callback")
                if self.scope_only and step == 2:
                    return text("展覧会の候補があります。")
                return text(f"展覧会の候補 {unverified_url}")
            step -= self.early_replies
            if step == 1:
                retained_selection = {}
                if self.related:
                    assert old_url in str(kwargs["messages"])
                    assert "observation policy is undecided" in str(kwargs["messages"])
                    choices = next(json.loads(block["text"].splitlines()[-2])
                        for message in kwargs["messages"] for block in message["content"]
                        if block.get("text", "").startswith("The linked observation policy is undecided."))
                    retained_selection = {"retained_receipt_ids": [row["invocation_id"] for row in choices
                        if old_url in row["source_urls"]]}
                    if self.policy == "retained":
                        assert previous_action in str(kwargs["messages"])
                    assert historical_body[:64] not in str(kwargs["messages"]), [
                        (message["role"], block.get("text", "")[:170])
                        for message in kwargs["messages"] for block in message["content"]
                        if historical_body[:64] in block.get("text", "")
                    ]
                if self.policy in scope_recovery_cases:
                    return call("request_tool_scope", {"capabilities": [], "evidence_policy": "retained",
                        **retained_selection,
                        "required_outcomes": [{"id": "open_sources", "kind": "source_link",
                                               "description": "新しい候補の出典"},
                            {"id": "old_status", "kind": "fact", "description": "前の展示の状況"}]})
                if self.policy == "retained":
                    capabilities = ["web"] if self.queries else []
                    return call("request_tool_scope", {
                        "capabilities": capabilities, "evidence_policy": "retained",
                        **retained_selection,
                        **({"required_outcomes": [{"id": "old-exhibition", "kind": "fact",
                            "description": "前に観測した展覧会の結果"}]} if not capabilities else {}),
                    })
                return call("request_tool_scope", {
                    "capabilities": ["web"], "tool_names": ["web_search", "browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "research_effort": "standard",
                    **({"initial_public_search": self.queries} if self.planned else {}),
                    **({"evidence_policy": "mixed", **retained_selection} if self.policy == "mixed" else {}),
                    "required_outcomes": [{"id": "open_sources", "kind": "source_link",
                                           "description": "Opened source for each current option"}],
                })
            if self.policy == 'retained-direct' and step == 2:
                assert 'request_tool_scope' in {tool['name'] for tool in kwargs['tools']}
                self.parent_proof = capture_proof(_captured_document(kwargs, old_url), '前の展覧会は終了しました。')
                return call('request_tool_scope', {'initial_public_search': self.queries})
            if self.policy in scope_recovery_cases - {'retained-direct'} and step <= 3:
                if step == 3:
                    tools = {tool['name'] for tool in kwargs['tools']}
                    self.scope_tools = tools
                    assert tools == {'request_tool_scope'}, tools
                    if self.policy == 'retained-miss':
                        return call('request_tool_scope', {'initial_public_search': self.queries})
                    if self.policy == 'retained-malformed':
                        return call('request_tool_scope', {'initial_public_search': [self.queries[0], self.queries[0] + ' ']})
                    return text('確認できませんでした。')
                doc = _captured_document(kwargs, old_url)
                proof = capture_proof(doc, '前の展覧会は終了しました。')
                failed_ref = 'E0000000000000000' if self.policy == 'retained-unrelated' else proof['evidence_ref']
                return call('present_research_answer', {'answer': f'新しい候補 {unverified_url}',
                    'outcome_updates': [{'id': 'open_sources', 'status': 'verified', 'evidence': [{
                        'evidence_ref': failed_ref, 'quote': unverified_url}]},
                        {'id': 'old_status', 'status': 'verified', 'evidence': [proof]}]})
            if self.policy == "retained":
                assert historical_body[:64] in str(kwargs["messages"])
                if not self.queries:
                    assert 'present_research_answer' in {tool['name'] for tool in kwargs['tools']}
                    proof = capture_proof(_captured_document(kwargs, old_url), '前の展覧会は終了しました。')
                    return call('present_research_answer', {'answer': f'前の展覧会は終了しました。 {old_url}',
                        'outcome_updates': [{'id': 'old-exhibition', 'status': 'verified', 'evidence': [proof]}]})
                return text(f"前の展覧会は終了しました。 {old_url}")
            if step == 2 and not self.planned:
                time.sleep(.25)
                return call("web_search", {"queries": self.queries, "independent_queries": True})
            urls = [sources[query] for query in self.queries]
            if not reads:
                assert set(searches) == set(self.queries)
                if self.related:
                    assert (historical_body[:64] in str(kwargs["messages"])) == (
                        self.policy in {"mixed", "retained-miss", "retained-direct"})
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"} for url in urls]})
            identity, _ = reads[-1]
            retained = [{'id': 'old_status', 'status': 'verified', 'evidence': [self.parent_proof]}] if self.policy == 'retained-direct' else []
            return call("present_research_answer", {
                "answer": ('前の展覧会は終了しました。\n' if retained else '') + fact + "\n" + "\n".join(urls),
                "outcome_updates": [{"id": "open_sources", "status": "verified", "evidence": [
                    {"evidence_ref": _captured_document(kwargs, url)["opened_source_evidence_ref"]}
                    for url in urls
                ]}, *retained],
            })

    from statistics import median
    elapsed = {}
    paired = (("ほかにどんな展示がありますか？", list(sources), False, False, 0, False, "fresh"),
              ("現在の展示の候補を探してください。", list(sources), True, False, 0, False, "fresh")) * 3
    for index, (prompt, queries, planned, related, early_replies, scope_only, policy) in enumerate((
        *paired,
        ("ابحث عن معرض آخر مشابه", [next(iter(sources))], True, True, 0, False, "mixed"),
        ("ماذا تقترح أيضًا؟", [next(iter(sources))], True, True, 1, False, "mixed"),
        ("ほかにはどこがおすすめですか？", [next(iter(sources))], True, True, 2, False, "mixed"),
        ("هل هناك معارض أخرى؟", [next(iter(sources))], True, True, 2, 1, "mixed"),
        ("اعثر على اقتراح آخر", [next(iter(sources))], True, True, 2, 2, "mixed"),
        ("今の展示を新しく調べてください。", [next(iter(sources))], True, True, 0, False, "fresh"),
        ("その前の確認結果をもう一度教えて。", [], False, True, 0, False, "retained"),
        ("ذكّرني بنتيجة المعرض السابق.", [old_url], False, True, 0, False, "retained"),
        ("別の候補の出典も教えてください。", [next(iter(sources))], True, True, 0, False, "retained-miss"),
        ("この記録の範囲で候補の出典はありますか？", [next(iter(sources))], True, True, 0, False, "retained-refused"),
        ("¿Cuáles son las fuentes de las demás opciones?", [next(iter(sources))], True, True, 0, False, "retained-direct"),
        ("前に示した出典を教えてください。", [next(iter(sources))], True, True, 0, False, "retained-unrelated"),
        ("¿Puedes buscar otra fuente?", [next(iter(sources))], True, True, 0, False, "retained-malformed"),
        ("¿Qué fuentes respaldan las otras opciones?", [next(iter(sources))], True, True, 0, False, "retained-limited"),
    )):
        searches.clear()
        reads.clear()
        conversation = f"web:planned-public-search:{index}"
        model = Model(queries, planned, related, early_replies, scope_only, policy)
        runtime.model_client = model
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            body = {"text": prompt, "conversation_id": conversation}
            if related:
                parent = runtime.process_conversation_message(conversation_id=conversation, chat_id=conversation,
                    user_message="この展示はいつまで？", turn_id="research-parent").turn
                runtime.store.add_conversation_event({
                    "event_type": "conversation.chat_turn", "conversation_id": conversation,
                    "workspace_id": workspace_id_for_principal(conversation), "turn_id": parent.turn_id,
                    "created_at": datetime.now(UTC).isoformat(), "user_message": parent.user_message,
                    "assistant_reply": "前の展覧会は終了しました。", "response_fulfilled": True,
                    "tool_results": [{"invocation_id": "parent-read", "tool_name": "browser_read_pages",
                        "status": "completed", "output": {"result_kind": "browser_page_collection",
                            "pages": [{"status": "completed", "read_kind": "text", "page_url": old_url}],
                            "documents": [{"url": old_url, "text": historical_body}]}},
                    *([{"invocation_id": "parent-action", "tool_name": "browser_click_element",
                        "status": "completed", "output": {"action_receipt": {"id": previous_action}}}]
                      if policy == "retained" else [])],
                })
                # The shared ingress already validated the identity of this linked goal.
                from nullion.conversation_runtime import ConversationTurnDisposition
                from nullion.turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy
                from nullion import chat_operator
                decision = TurnDispatchDecision(TurnDispatchPolicy.WAIT_FOR_ACTIVE, (parent.turn_id,),
                    ConversationTurnDisposition.BACKGROUND_FOLLOW_UP, "model_structured_background_follow_up")
                original = chat_operator._render_chat_turn
                with monkeypatch.context() as patch:
                    if policy == 'retained-limited':
                        patch.setenv('NULLION_RESEARCH_TOOL_CALLS', '1')
                    def dispatch(*args, **kwargs):
                        return original(*args, **{**kwargs, "turn_dispatch_decision": decision})
                    patch.setattr(chat_operator, "_render_chat_turn", dispatch)
                    started = time.monotonic()
                    response = client.post("/api/chat", json=body)
            else:
                started = time.monotonic()
                response = client.post("/api/chat", json=body)
            elapsed[index] = time.monotonic() - started
        assert response.status_code == 200, response.text
        turn = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
        assert unverified_url not in response.json()["text"]
        if policy in {'retained-refused', 'retained-unrelated', 'retained-malformed', 'retained-limited'}:
            expected_steps = 2 if policy in {'retained-limited', 'retained-unrelated'} else 3
            assert turn['response_fulfilled'] is False and model.steps == expected_steps and not searches and not reads, policy
            assert [row['output'].get('evidence_policy') for row in turn['tool_results']
                    if row['tool_name'] == 'request_tool_scope'] == ['retained']
            assert '前の展覧会は終了しました。' in response.json()['text']
            continue
        if early_replies == 2:
            assert turn["response_fulfilled"] is False
            assert not searches and model.steps == 2 + scope_only
            expected_tools = [("request_tool_scope", "completed")] if scope_only else []
            if scope_only == 2:
                assert [urls for _, urls in reads] == [[old_url]]
                expected_tools.append(("browser_read_pages", "completed"))
            else:
                assert not reads
            assert [(row["tool_name"], row["status"]) for row in turn["tool_results"]] == expected_tools
            continue
        if turn["response_fulfilled"] is not True:
            pytest.fail(json.dumps({
                "case": index, "steps": model.steps, "scope_tools": sorted(getattr(model, "scope_tools", ())),
                "scope_preflights": model.scope_preflights,
                "searches": searches, "reads": reads, "reply": response.json()["text"],
                "tools": [(row["tool_name"], row["status"], row.get("error"), (row.get("output") or {}).get("reason"))
                          for row in turn["tool_results"]],
            }, ensure_ascii=False))
        if policy == "retained":
            assert model.scope_preflights == 0 and model.steps == 2
            assert not searches and not reads and old_url in response.json()["text"]
            continue
        assert len(reads) == 1 and set(searches) == set(queries), (reads, searches)
        assert all(sources[query] in response.json()["text"] for query in queries)
        assert model.steps == (5 if policy == 'retained-miss' else 4 if policy == 'retained-direct' or not planned else 3) + early_replies
        if policy in {'retained-miss', 'retained-direct'}:
            assert [row['output'].get('evidence_policy') for row in turn['tool_results']
                    if row['tool_name'] == 'request_tool_scope'] == ['retained', 'mixed']
        if policy == 'retained-direct':
            assert '前の展覧会は終了しました。' in response.json()['text']
        if related:
            assert model.scope_preflights == 0
            assert [row["invocation_id"] for row in turn["tool_results"]
                    if row["tool_name"] == "browser_read_pages"
                    and not (row.get("response_requirements") or {}).get("_retained_observation")] == [reads[0][0]]
        record_property(f"scoped_search_latency_seconds_{index}", elapsed[index])
    # Exact call counts above are checked on every request. Use paired
    # timings to separate a scheduler pause from a repeated extra round trip.
    savings = [elapsed[i] - elapsed[i+1] for i in range(0, len(paired), 2)]
    record_property("scoped_search_seconds_saved", median(savings))
    assert median(savings) > .15, (savings, elapsed)


@pytest.mark.parametrize("structured_publication", [True, False])
def test_focused_assessment_preserves_material_evidence_and_plain_turns(
        tmp_path, monkeypatch, record_property, structured_publication):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    for key in ('NULLION_RESEARCH_TOOL_CALLS', 'NULLION_RESEARCH_MODEL_CALLS'):
        monkeypatch.delenv(key, raising=False)
    product = 'https://vendor.test/unit'
    terms = 'https://vendor.test/terms'
    corroboration = 'https://independent.test/unboxing'
    evidence = {product: 'A preorder requires a refundable ¥200 deposit.', terms: 'The reservation deposit is refundable.',
        corroboration: 'An independent reviewer received a unit. Reliability testing has not started.'}
    extra = [f'https://optional.test/background/{n}' for n in range(10)]
    reads = []
    registry = ToolRegistry()

    def read(invocation):
        urls = [row['url'] for row in invocation.arguments['pages']]
        reads.append((invocation.invocation_id, urls))
        if any(url in extra for url in urls):
            time.sleep(.6)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': len(urls), 'requested_pages': len(urls),
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in urls],
            'documents': [{'url': url, 'text': evidence.get(url, 'Generic background.')} for url in urls],
        })

    registry.register(ToolSpec('browser_read_pages', 'Fixture public reader', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)

    class Model:
        steps = 0

        def __init__(self, *, plain):
            self.plain = plain

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            if self.plain:
                self.steps += 1
                return text('READY37')
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'research_effort': 'focused',
                    'research_questions': ['予約条件', '独立した裏付け'],
                    **({'required_outcomes': [{'id': 'terms', 'description': '予約条件'},
                                              {'id': 'review', 'description': '独立した裏付け'}]}
                       if structured_publication else {})})
            if self.steps in (2, 3):
                urls = list(evidence) if self.steps == 2 else extra
                return call('browser_read_pages', {'pages': [{'url': u} for u in urls], 'independent_pages': True})
            assert self.steps == 4
            assert 'browser_read_pages' not in {tool['name'] for tool in kwargs.get('tools', ())}
            if not structured_publication:
                final_prompt = kwargs['messages'][-1]['content'][-1]['text']
                assert 'Already captured from the requested source' in final_prompt
                assert evidence[product] in final_prompt and product in final_prompt
                assert terms not in final_prompt and corroboration not in final_prompt
                return text(f'Deposit: refundable ¥200. Reliability remains unverified. {product} {terms} {corroboration}')
            return call('present_research_answer', {
                'answer': f'The product has an independently observed unit. The deposit is refundable. '
                          f'Reliability remains unverified. {terms} {corroboration}',
                'outcome_updates': [
                    {'id': outcome, 'status': 'verified',
                     'evidence': [capture_proof(_captured_document(kwargs, url), evidence[url])]}
                    for outcome, url in (('terms', terms), ('review', corroboration))],
            })

    timings = {'research': [], 'plain': []}
    for index, (prompt, plain) in enumerate((
            (f'¿Es de fiar este producto? {product}', False),
            ('READY37を返して。', True),
            (f'この製品は信頼できる？ {product}', False),
            ('Responde READY37.', True))):
        model = Model(plain=plain)
        runtime.model_client = model
        conversation = f'web:focused-public:{index}'
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
            started = time.monotonic()
            result = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
            timings['plain' if plain else 'research'].append(time.monotonic() - started)
            assert result.status_code == 200
            body = result.json()
        turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
        assert turn['response_fulfilled'] is True and not body.get('approval_id'), body
        if plain:
            assert body['text'] == 'READY37' and not turn['tool_results'] and model.steps == 1
            continue
        assert 'refundable' in body['text'] and 'Reliability remains unverified' in body['text']
        assert terms in body['text'] and corroboration in body['text']
        if not structured_publication:
            assert '¥200' in body['text'] and product in body['text']
        actual = [r for r in turn['tool_results'] if r['tool_name'] == 'browser_read_pages']
        assert len(actual) == 2 and actual[0]['output']['completed_pages'] == 3
        assert actual[1]['output']['executed'] is False
        assert actual[1]['output']['reason'] == 'research_budget_exhausted'
    assert [urls for _, urls in reads] == [list(evidence)] * 2
    record_property('elapsed_seconds', timings)
    assert statistics.mean(timings['plain']) < 1 and max(timings['research']) < 2, timings


def test_focused_cutoff_keeps_native_producer_for_pending_artifact(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass,
                               ToolSpec, _build_file_write_handler)
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    for key in ('NULLION_RESEARCH_TOOL_CALLS', 'NULLION_RESEARCH_MODEL_CALLS'):
        monkeypatch.delenv(key, raising=False)
    conversation = 'web:focused-report'
    path = artifact_root_for_principal(conversation) / 'report.html'
    path.parent.mkdir(parents=True, exist_ok=True)
    source = 'https://vendor.test/safety'
    fact = 'The product was inspected on 2028-04-09.'
    markup = (f'<!doctype html><html><head><title>Informe</title></head><body>'
              f'<p>{fact}</p><a href="{source}">Fuente</a></body></html>')
    reads, writes = [], []

    def read(invocation):
        reads.append(invocation.arguments['pages'])
        assert reads[-1] == [{'url': source}]
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': 1, 'requested_pages': 1,
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': source}],
            'documents': [{'url': source, 'text': fact, 'document_title': 'Inspection record'}],
        })

    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    registry.register(ToolSpec('browser_read_pages', 'Fixture public reader', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)
    write_file = _build_file_write_handler(tmp_path, allowed_roots=(tmp_path,))

    def write(invocation):
        result = write_file(invocation)
        writes.append(result)
        return result

    registry.register(ToolSpec('file_write', 'Save verified report', ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
        False, 5, capability_tags=('local_files',)), write)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            tools = {tool['name'] for tool in kwargs.get('tools', ())}
            if 'select_attachment_format' in tools:
                return call('select_attachment_format', {'extension': None, 'confidence': 1})
            if 'select_artifact_delivery' in tools:
                return call('select_artifact_delivery', {'status': 'selected', 'selected_ids': ['a0']})
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web', 'local_files'],
                    'tool_names': ['browser_read_pages', 'file_write'],
                    'required_tool_names': ['browser_read_pages'],
                    'research_effort': 'focused', 'research_questions': ['Fecha verificada'],
                    'required_outcomes': [{'id': 'report', 'kind': 'artifact', 'description': 'Informe adjunto'}]})
            if self.steps == 2:
                return call('browser_read_pages', {'pages': [{'url': source}]})
            if self.steps == 3:
                return call('browser_read_pages', {'pages': [
                    {'url': f'https://optional.test/{i}'} for i in range(12)], 'independent_pages': True})
            if self.steps == 4:
                assert 'file_write' in tools and 'browser_read_pages' not in tools
                return call('file_write', {'path': str(path), 'content': markup})
            if self.steps == 5:
                saved, = writes
                reply = call('request_tool_scope', {'capabilities': [], 'outcome_updates': [{
                    'id': 'report', 'status': 'verified', 'evidence': [{
                        'invocation_id': saved.invocation_id, 'json_pointer': '/artifact_path',
                        'value': saved.output['artifact_path']}]}]})
                reply['content'][0]['id'] = 'report-outcome-binding'
                return reply
            return text(f'Informe adjunto.\nMEDIA:{path}')

    model = Model()
    runtime.model_client = model
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={
            'text': f'Comprueba el registro {source} y adjunta el informe.', 'conversation_id': conversation})
        assert response.status_code == 200, response.text
        body = response.json()
        artifact, = body['artifacts']
        downloaded = client.get(artifact['url'])
        assert downloaded.status_code == 200 and downloaded.content == path.read_bytes()
        assert fact in downloaded.text and f'href="{source}"' in downloaded.text
    assert len(reads) == 1 and not body.get('approval_id')
    turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
    assert turn['response_fulfilled'] is True, turn
    assert any(row['tool_name'] == 'browser_read_pages'
               and row['output'].get('reason') == 'research_budget_exhausted' for row in turn['tool_results'])
    assert [row['status'] for row in turn['tool_results'] if row['tool_name'] == 'file_write'] == ['completed']


@pytest.mark.parametrize(('redirected', 'direct_title', 'followed', 'other_event'), [
    (False, False, False, False), (True, False, False, False), (False, True, False, False),
    (False, False, False, 'body'), (False, True, False, 'card-proof'), (False, False, False, 'adjacent'),
    (True, False, True, False), (True, False, False, 'dated'), (True, False, False, 'plain'),
    (True, False, False, 'unattributed'), (True, False, False, 'no-link'),
    (False, True, False, 'timestamp'),
])
def test_opened_event_page_satisfies_direct_link_without_another_search(
        tmp_path, monkeypatch, redirected, direct_title, followed, other_event):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    attribute = other_event == 'timestamp'
    listing = 'https://venue.test/program'
    selected = 'https://venue.test/program/dec-7'
    direct = 'https://venue.test/events/dec-7' if redirected else selected
    wrong = 'https://venue.test/events/dec-10'
    related = 'https://venue.test/events/access'
    landed_related = 'https://tickets.test/venue/accessible'
    access_label = '会場への行き方'
    access_fact = '階段を使わずに入場できます。'
    title = '吹奏楽団の冬の演奏会'
    card = f'12月7日 19:30\n{title}\n北会館・入場可'
    other_card = '12月7日 20:00\n街の写真展についての講演会\n南会館・事前登録制'
    price = '入場料は2500円です。'
    card_price = not redirected and (not direct_title or other_event == 'card-proof')
    if card_price:
        card += '\n' + price
        other_card += '\n入場料は900円です。'
    detail = '開場は19時です。'
    sibling_detail = '参加には招待状が必要です。'
    reads = []

    def read(invocation):
        pages = invocation.arguments['pages']
        urls = [row['url'] for row in pages]
        assert urls == [listing, listing if followed else selected, wrong] + ([direct] if redirected else [])
        if followed:
            assert pages[1]['follow_link_text'] == title
        if redirected:
            assert pages[-1]['follow_link_text'] == access_label
        reads.append(invocation.invocation_id)
        program_doc = {'url': listing, 'text': f'{card}\n{other_card}', 'links': [
            {'url': selected, 'text': card, 'listing_content_link': True, 'listing_model_item': True},
            {'url': 'https://venue.test/program/talk', 'text': other_card,
             'listing_content_link': True, 'listing_model_item': True}]}
        if other_event == 'adjacent':
            from nullion.plugins.browser_plugin.public_page_reads import ListingEntries, bind_listing_entries
            program_doc['links'][0].update(text=title, listing_candidate=True)
            bind_listing_entries(program_doc, ListingEntries(items=[{'source_index': 0, 'detail': None}]), {0: card})
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'requested_url': requested, 'page_url': opened, 'read_kind': 'text',
                       **({'followed_link': {'source_url': listing, 'destination_url': selected}}
                          if followed and opened == direct else {})}
                      for requested, opened in zip(urls[:3], [listing, direct, wrong], strict=True)]
                      + ([{'status': 'completed', 'requested_url': direct, 'page_url': landed_related,
                           'read_kind': 'text', 'followed_link': {'source_url': direct, 'destination_url': related}}]
                         if redirected else []),
            'documents': [
                {**program_doc, 'document_title': '演奏会の予定', 'atomic_text_capture': True,
                 'listing_extraction': {'status': 'completed', 'matched_links': 2},
                 'section_records': [
                     {'title': title, 'url': selected, 'detail': detail, 'listing_link_indices': [0]},
                     {'title': title, 'url': 'https://venue.test/program/talk', 'detail': sibling_detail,
                      'listing_link_indices': [1]},
                 ]},
                {'url': direct, 'atomic_text_capture': True, 'document_title': '北会館の公演チケット' if redirected else title,
                 'text': detail if card_price else price, 'links': [{'url': related, 'text': access_label}],
                 **({'timestamps': [{'property': 'startDate', 'value': '2026-12-07T19:30:00-05:00'}]} if attribute else {}),
                 'structured_metadata': [
                    *([] if attribute else [{'label': 'Event date', 'value': '2026-12-07T19:30:00-05:00'}]),
                    {'label': 'Location', 'value': '北会館'},
                ]},
                {'url': wrong, 'document_title': title, 'text': '', 'atomic_text_capture': True, 'text_length': 0, 'truncated': False,
                 'structured_metadata': [{'label': 'Event date', 'value': '2026-12-10T19:30:00-05:00'}]},
            ] + ([{'url': landed_related, 'document_title': title if other_event in ('dated', 'plain', 'no-link') else 'ご来場案内',
                   'text': access_fact if other_event else f'{title}では{access_fact}', 'atomic_text_capture': True,
                   'structured_metadata': [{'label': 'Event date', 'value': '2026-12-10'}] if other_event == 'dated' else []}] if redirected else []),
        })

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema={'type': 'object'}), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'events', 'kind': 'fact', 'description': '選んだ公演',
                        'itemized': {'fields': [{'id': 'price', 'label': '入場料'},
                            {'id': 'when', 'label': '日時', **({} if attribute else {'source_labels': ['Event date']}),
                             'date_window': {'start': '2026-12-07', 'end': '2026-12-07',
                                **({'match': 'schedule', 'timezone': 'America/New_York',
                                    'start_time': '18:00', 'end_time': '22:00'} if attribute else {})}},
                            {'id': 'where', 'label': '会場', 'source_labels': ['Location']}, {
                            'id': 'direct', 'kind': 'source_link', 'label': '公演ページ',
                            'required': False, 'link_authority': 'item_page',
                        }, *([{'id': 'doors', 'label': '開場時間'},
                              {'id': 'access', 'label': 'バリアフリー入場', 'required': not other_event},
                              {'id': 'admission', 'label': '入場条件', 'required': False}] if redirected else [])]}}]})
            if self.calls == 2:
                return call('browser_read_pages', {'independent_pages': True,
                    'pages': [{'url': listing, 'read_kind': 'text'},
                              {'url': listing if followed else selected, 'read_kind': 'text',
                               **({'follow_link_text': title} if followed else {})},
                              {'url': wrong, 'read_kind': 'text'}]
                    + ([{'url': direct, 'read_kind': 'text', 'follow_link_text': access_label}] if redirected else [])})
            assert self.calls == 3

            program = _captured_document(options, listing)
            event = _captured_document(options, direct)
            link = program['links'][0]
            date, location = [*event.get('timestamps', ()), *event['structured_metadata']]

            def supported(proof):
                return {'status': 'supported', 'evidence': proof}

            fields = {
                'price': supported(capture_proof(program if card_price else event, price)),
                **({} if attribute else {'when': supported({'evidence_ref': date['evidence_ref']})}),
                'where': supported({'evidence_ref': location['evidence_ref']}),
                'direct': supported({'evidence_ref': (event if direct_title else
                    _captured_document(options, wrong))['opened_source_evidence_ref']}),
            }
            if other_event == 'card-proof':
                fields['price'] = supported({'evidence_ref': link['label_evidence_ref'], 'quote': price})
            if redirected:
                first, sibling = program['section_records']
                fields.update(doors=supported({'evidence_ref': first['detail_evidence_ref']}),
                              admission=supported({'evidence_ref': sibling['detail_evidence_ref']}),
                              access=supported(capture_proof(_captured_document(options, landed_related), access_fact)))
            subject = ({'title': {'evidence_ref': event['title_evidence_ref']}} if direct_title else
                       {'title': {'evidence_ref': link['label_evidence_ref'], 'quote': title},
                        'subject_link': {'evidence_ref': link['evidence_ref']}})
            if other_event == 'body':
                subject = {'title': capture_proof(program, title)}
            elif other_event == 'no-link':
                subject.pop('subject_link')
            elif redirected:
                subject['subject_link'] = {'evidence_ref': event['links'][0]['evidence_ref']}
            return call('present_research_answer', {'items': [{'outcome': 'events', **subject, 'fields': fields}]})

    conversation = 'web:opened-item-detail-link'
    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation,
            'text': '12月7日の演奏会を勧めて、入場料と公演ページを教えて。'})
    assert response.status_code == 200
    visible = response.json()['text']
    assert price in visible and direct in visible, visible
    assert '2026-12-07, 7:30 PM UTC-05:00' in visible and '北会館' in visible, visible
    assert '2026-12-10' not in visible
    assert visible.count(direct) == 1 and wrong not in visible, visible
    assert len(reads) == 1 and model.calls == 3, visible
    events = runtime.store.list_conversation_events(conversation)
    turn = next(row for row in events if row['event_type'] == 'conversation.chat_turn')
    assert turn['response_fulfilled'] is True
    verified = next(row for row in events if row['event_type'] == 'conversation.research_items_verified')
    expected_rejections = [] if direct_title else [
        {'outcome': 'events', 'field': 'direct', 'reason': 'different_source', 'count': 1}]
    if redirected:
        assert detail in visible and sibling_detail not in visible
        assert (access_fact in visible) == (landed_related in visible) == (not other_event)
        assert visible.count(title) == 1
        expected_rejections.insert(0, {'outcome': 'events', 'field': 'admission', 'reason': 'different_record', 'count': 1})
    if redirected and other_event:
        expected_rejections.insert(0, {'outcome': 'events', 'field': 'access', 'reason': 'different_source', 'count': 1})
    assert verified['unpublished_fields'] == expected_rejections, str(verified['unpublished_fields']) + visible


def test_linked_listing_roundup_finishes_without_citation_repair(tmp_path, monkeypatch, record_property):
    import json
    import sqlite3
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    source = 'https://bulletin.test/'
    destinations = [source + 'bridge', source + 'library']
    titles = ['El puente reabre el viernes', '図書館が開館時間を延長']
    listing = '\n'.join(titles)
    reads = []

    def read(invocation):
        if invocation.tool_name == 'browser_extract_text':
            reads.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_rendered_text', 'page_url': source, 'text': listing,
                'document_title': 'Bulletin', 'selector': '.headline-list', 'length': len(listing),
                'rendered_text_verified': True,
                'link_coverage': {'scope_found': True},
                'links': [{'url': url, 'text': label} for url, label in zip(destinations, titles)],
            })
        page, = invocation.arguments['pages']
        assert page['url'] == source and page['read_kind'] in {'text', 'items'}
        reads.append(invocation.invocation_id)
        records = ([{'url': url, 'title': title, 'source_page_url': source}
                    for url, title in zip(destinations, titles)] if page['read_kind'] == 'items' else [])
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': 1, 'requested_pages': 1,
            'pages': [{'status': 'completed', 'read_kind': page['read_kind'], 'page_url': source,
                       **({'atomic_item_capture': True} if records else {})}],
            **({'items': records} if records else {'documents': [{'url': source, 'text': listing,
                            'links': [{'url': url, 'text': label} for url, label in zip(destinations, titles)]}]}),
        })

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read bulletin fixture', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema={'type': 'object'}), read)
    text_registry = ToolRegistry()
    text_registry.register(ToolSpec('browser_extract_text', 'Read text and link index', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={'type': 'object'}), read)

    class Model:
        steps = 0

        def __init__(self, *, mode):
            self.mode = mode

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            reader = 'browser_extract_text' if self.mode == 'mislabeled' else 'browser_read_pages'
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'],
                    'tool_names': [reader], 'required_tool_names': [reader],
                    'research_effort': 'focused', 'required_outcomes': [
                        {'id': 'titles', 'kind': 'fact', 'description': '掲載項目'},
                        {'id': 'destinations', 'kind': 'source_link' if self.mode == 'mislabeled' else 'listed_link',
                         'description': 'Enlaces de las noticias'},
                    ]})
            if self.steps == 2:
                if self.mode == 'mislabeled':
                    return call(reader, {'url': source})
                return call(reader, {'pages': [{'url': source,
                    'read_kind': 'items' if self.mode == 'items-implicit' else 'text'}]})
            answer = f'{titles[0]} — {destinations[0]}\n{titles[1]}'
            if self.mode in {'implicit', 'scope-update', 'items-implicit', 'mislabeled'}:
                answer += f' — [Texto original]({destinations[1]})'
            if self.steps == 3:
                if self.mode == 'items-implicit':
                    facts = [{'evidence_ref': row['title_evidence_ref']} for view in _native_packet(kwargs)
                             for row in view.get('listing_headlines', ())]
                else:
                    doc = _captured_document(kwargs, source)
                    facts = [capture_proof(doc, title) for title in titles]
                updates = [{'id': 'titles', 'status': 'verified', 'evidence': facts}]
                if self.mode not in {'implicit', 'items-implicit'}:
                    links = {row['url']: row['evidence_ref'] for row in doc['links']}
                    updates.append({'id': 'destinations', 'status': 'verified', 'evidence': [
                        {'evidence_ref': links[destinations[1-i] if self.mode == 'stale' else url]}
                        for i, url in enumerate(destinations)]})
                if self.mode == 'scope-update':
                    update = call('request_tool_scope', {'capabilities': [], 'outcome_updates': updates})
                    update['content'][0]['id'] = 'bind-listing-evidence'
                    return update
                return call('present_research_answer', {'answer': answer, 'outcome_updates': updates})
            if self.steps == 4 and self.mode == 'scope-update':
                return text(answer)
            # Represent a slow model repair round if the runtime asks for one.
            time.sleep(1.6)
            return text('UNNECESSARY_CITATION_REPAIR')

    elapsed = []
    examples = (
        ('exact', f'Dame los titulares con sus enlaces de {source}'),
        ('stale', f'{source} の最新の見出しをリンク付きで教えて'),
        ('implicit', f'Donne les titres et les liens de {source}'),
        ('scope-update', f'{source}의 최신 제목과 링크를 알려 줘.'),
        ('mislabeled', f'Indiquez les titres et les liens affichés sur {source}.'),
        ('items-implicit', f'Berätta vilka rubriker som visas på {source} och länka till dem.'),
    )
    for index, (mode, prompt) in enumerate(examples):
        model = Model(mode=mode)
        runtime.model_client = model
        conversation = f'web:listed-link:{index}'
        tools = text_registry if mode == 'mislabeled' else registry
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), tools)) as client:
            started = time.monotonic()
            response = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
            elapsed.append(time.monotonic() - started)
            assert response.status_code == 200
            body = response.json()
        turns = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
        assert model.steps == (4 if mode == 'scope-update' else 3), (mode, body)
        assert 'UNNECESSARY_CITATION_REPAIR' not in body['text'], body
        assert turns[-1]['response_fulfilled'] is (mode != 'mislabeled')
        assert not body.get('approval_id') and not body.get('artifacts')
        assert all(title in body['text'] for title in titles), (mode, body['text'])
        assert 'Opened source' not in body['text']
        assert all(f']({url})' in body['text'] for url in destinations)
        assert body['text'].count('I haven’t opened') == 1 and '(not opened)' not in body['text']
        expected_tools = ['request_tool_scope',
                          'browser_extract_text' if mode == 'mislabeled' else 'browser_read_pages']
        if mode == 'scope-update':
            expected_tools.append('request_tool_scope')
        assert [row['tool_name'] for row in turns[-1]['tool_results']] == expected_tools
        runtime.checkpoint(force=True)
        with sqlite3.connect(runtime.checkpoint_path) as db:
            payload, = db.execute('SELECT payload FROM workflow_checkpoints WHERE conversation_id = ?',
                                  (conversation,)).fetchone()
        outcomes = json.loads(payload)['outcomes']
        if mode == 'mislabeled':
            assert outcomes['destinations']['status'] == 'pending'
            links, = (row for row in outcomes.values() if row['kind'] == 'listed_link')
            assert links['required'] is False
        else:
            links = outcomes['destinations']
        assert links['kind'] == 'listed_link' and links['status'] == 'verified'
        field = {'items-implicit': '/items', 'mislabeled': '/links'}.get(mode, '/documents/0/links')
        assert sorted((ref['invocation_id'], ref['json_pointer'], ref['value']) for ref in links['evidence']) == [
            (reads[-1], f'{field}/{i}/url', url) for i, url in enumerate(destinations)]
    assert len(reads) == len(examples)
    record_property('listed_roundup_elapsed_seconds', elapsed)
    assert statistics.mean(elapsed) < 1.0 and max(elapsed) < 1.6, elapsed


@pytest.mark.parametrize(('execution_layer', 'effort', 'question', 'second_read'), [
    ('off', 'standard', '¿Qué está confirmado sobre este producto?', None),
    ('off', 'standard', '調査の結果は？', 'siblings'),
    ('on', 'standard', 'この製品について確認できたことは？', None),
    ('off', 'focused', 'Wat is er bevestigd over dit product?', None),
    ('on', 'extended', 'Que sait-on de ce produit après une enquête approfondie ?', None),
    ('on', 'standard', 'Vilka uppgifter kan styrkas om den här produkten?', 'discovered'),
    ('on', 'standard', 'Vergelijk de twee geraadpleegde pagina’s.', 'complete-batch'),
    ('on', 'standard', '請查閱這兩份紀錄，說明各自證實了什麼。', 'explicit'),
    ('on', 'standard', 'Geef de officiële bron voor dit keuringsrapport.', 'official-destination'),
    ('on', 'standard', 'Comienza en la ficha y busca el certificado oficial.', 'seeded-destination'),
    ('on', 'standard', 'Läs sammanfattningen och verifiera det officiella certifikatet.', 'partial-destination'),
    ('off', 'standard', '以前の記録と、新しく確認した記録を使って結果を教えて。', 'retained'),
    ('off', 'standard', 'この調査記録で確認できた内容は？', 'scope-between-inspections'),
    ('off', 'standard', 'هل تثبت السجلات نتيجة الاختبار؟', 'pending-fact-after-inspections'),
    ('off', 'standard', 'Vad visar mätprotokollet?', 'alternating-inspections'),
    ('on', 'standard', '¿El registro confirma el certificado independiente?', 'alternating-inspections-with-destination'),
    ('off', 'standard', 'この資料が確認した内容を教えてください。', 'productive-inspections-across-scope'),
    ('off', 'standard', 'هل توجد شهادة مستقلة؟', 'new-reader-after-inspections'),
    ('off', 'standard', '公式資料のリンクは？', 'new-reader-for-source-link'),
    ('on', 'standard', 'Qu’est-ce que le rapport de mesure établit ?', 'fresh-inspection-consumed'),
    ('on', 'standard', 'Vad fastställer mätprotokollet?', 'fresh-inspection-expanded'),
    ('on', 'standard', '¿Qué establecen los dos tramos del informe?', 'fresh-inspection-with-linked-context'),
    ('off', 'standard', '追加の検査証明書は確認できますか？', 'outcome-update-keeps-reader'),
], ids=['standard-direct', 'siblings', 'standard-code-mode', 'focused-direct', 'extended-code-mode',
        'fresh-read-reset', 'compact-after-complete-batch', 'explicit-second-target', 'official-destination-still-open',
        'explicit-seed-is-not-destination', 'failed-batch-child-keeps-recovery', 'quoted-mixed-retained',
        'scope-between-inspections', 'pending-fact-after-inspections', 'alternating-inspections',
        'alternating-inspections-with-destination', 'productive-inspections-across-scope',
        'new-reader-after-inspections', 'new-reader-for-source-link', 'fresh-inspection-consumed',
        'fresh-inspection-expanded', 'fresh-inspection-with-linked-context', 'outcome-update-keeps-reader'])
def test_retained_inspection_yields_to_protected_public_answer(
        tmp_path, monkeypatch, record_property, execution_layer, effort, question, second_read):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator, TurnContinuationEvidence
    from nullion.chat_operator import _RevisionContinuationRegistry
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', execution_layer)
    for setting in ('NULLION_RESEARCH_TOOL_CALLS', 'NULLION_RESEARCH_MODEL_CALLS'):
        monkeypatch.delenv(setting, raising=False)
    source = 'https://vendor.test/inspection'
    additional = 'https://laboratory.test/certification'
    claim = 'The product passed the independent electrical inspection.'
    certificate = 'Independent certificate on file.'
    linked_inspections = second_read == 'fresh-inspection-with-linked-context'
    document = claim + '\n' + '\n'.join(
        f'Inspection record {row:03d} describes historical testing and measurement conditions.'
        for row in range(440 if linked_inspections else 400)
    )
    expanded_packet = second_read == 'fresh-inspection-expanded' or linked_inspections
    consumes_fresh_inspection = second_read == 'fresh-inspection-consumed' or expanded_packet
    requested_offset = 7200
    requested_length = 12_000 if linked_inspections else (9000 if expanded_packet else 1500)
    requested_offsets = (requested_offset, 20_000) if linked_inspections else (requested_offset,)
    observed_line = document[requested_offset:requested_offset + requested_length].splitlines()[1]
    last_line = document[requested_offsets[-1]:requested_offsets[-1] + requested_length].splitlines()[1]
    reads = []
    alternating = second_read in {'alternating-inspections', 'alternating-inspections-with-destination'}
    outcome_bookkeeping = second_read == 'outcome-update-keeps-reader'
    pending_fact_read = outcome_bookkeeping or second_read in {
        'pending-fact-after-inspections', 'alternating-inspections-with-destination'}

    def page_capture(urls):
        return {
            'result_kind': 'browser_page_collection',
            'completed_pages': len(urls), 'requested_pages': len(urls),
            'items': [],
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in urls],
            'documents': [{'url': url, 'text': document, 'document_title': claim,
                           **({'atomic_text_capture': True, 'text_length': len(document), 'truncated': False,
                               'observed_text': document[:1200]} if consumes_fresh_inspection else {}),
                           'links': [{'url': additional, 'text': 'Independent certificate', 'heading_link': True}]
                                    if second_read in {'seeded-destination', 'alternating-inspections-with-destination'}
                                    else [{'url': additional, 'text': 'Independent certificate'}]
                                    if second_read == 'official-destination' else [],
                           'link_coverage': {'scope_found': True}} if url == source
                          else {'url': url, 'text': certificate} for url in urls],
        }

    def read(invocation):
        urls = [page['url'] for page in invocation.arguments['pages']]
        reads.append((invocation.invocation_id, urls))
        if second_read == 'partial-destination' and source in urls:
            output = page_capture([source])
            output['requested_pages'] = 2
            output['pages'].append({'status': 'failed', 'read_kind': 'text', 'requested_url': additional,
                                    'error': 'Fixture connection interrupted'})
        else:
            output = page_capture(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', output)

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Fixture public reader', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema={'type': 'object'}), read)
    source_only = second_read == 'new-reader-for-source-link'
    extra_reader = source_only or second_read == 'new-reader-after-inspections'
    fetches = []
    navigations = []
    if extra_reader:
        def navigate(invocation):
            navigations.append(invocation.arguments['url'])
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                              {'result_kind': 'browser_navigation', 'page_url': navigations[-1]})

        def fetch(invocation):
            assert navigations == [additional]
            assert invocation.arguments == {'selector': 'main'}
            fetches.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                              {'result_kind': 'browser_rendered_text', 'page_url': navigations[-1], 'text': certificate,
                               'length': len(certificate), 'selector': invocation.arguments['selector'],
                               'rendered_text_verified': True, 'link_coverage': {'scope_found': True}})

        registry.register(ToolSpec('browser_navigate', 'Fixture navigation', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={
                'type': 'object', 'properties': {'url': {'type': 'string'}}, 'required': ['url'],
                'additionalProperties': False,
            }), navigate)
        registry.register(ToolSpec('browser_extract_text', 'Fixture alternate reader', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={
                'type': 'object', 'properties': {'selector': {'type': 'string'}}, 'additionalProperties': False,
            }), fetch)
    inspection_tool = 'inspect_retained_evidence'
    final_tool = 'present_research_answer'
    prior_url = 'https://vendor.test/archived-inspection'
    earlier = page_capture([source])
    earlier['pages'][0]['page_url'] = earlier['documents'][0]['url'] = prior_url
    retained = ToolResult('parent-native-read', 'browser_read_pages', 'completed', earlier, response_requirements={
        '_retained_observation': {'parent_turn_id': 'quoted-parent-turn', 'observed_at': '2026-01-01T00:00:00Z',
                                  'original_invocation_id': 'parent-native-read'}})
    expected_inspections = 0 if second_read == 'complete-batch' else (3 if second_read == 'discovered' or effort == 'extended' else 2)
    repeated_fixture = second_read == 'scope-between-inspections' or pending_fact_read or alternating
    protected_expected = effort != 'extended' and not extra_reader and not repeated_fixture and second_read not in {
        'explicit', 'retained', 'official-destination', 'seeded-destination', 'partial-destination',
        'complete-batch',
    }
    plan = [('read', source), ('inspect', 0)] if expected_inspections else [('read', source)]
    if second_read == 'discovered':
        plan.append(('read', additional))
    plan.extend(('inspect', 240 * index) for index in range(1, expected_inspections))
    if second_read in {'explicit', 'official-destination', 'seeded-destination', 'partial-destination'}:
        plan.append(('read', additional))
    prompt = f'{question} {source}'
    if second_read == 'explicit':
        prompt += f' {additional}'
    if second_read == 'official-destination':
        prompt = question
    if extra_reader or second_read == 'productive-inspections-across-scope':
        plan = [('read', source), ('inspect', 0), ('scope', None), ('inspect', 240)]
        if extra_reader:
            plan.extend([('navigate', additional), ('fetch', None)])
    if second_read == 'retained':
        prompt = question
        plan = [('inspect', 0), ('inspect', 240), ('read', source)]
    if repeated_fixture:
        next_offset = 240 if alternating else 0
        plan = [('read', source), ('inspect', 0), ('inspect', 0), ('scope', None), ('inspect', next_offset)]
        if alternating:
            plan.append(('inspect', next_offset))
        if pending_fact_read:
            plan.append(('read', additional))
    if consumes_fresh_inspection:
        plan[-1] = ('inspect', requested_offset)
    if outcome_bookkeeping:
        plan = [('read', source), ('update_outcome', None), ('read', additional)]

    class Orchestrator(AgentOrchestrator):
        def run_turn(self, **kwargs):
            if linked_inspections:
                kwargs['tool_flow_context'] = {**(kwargs.get('tool_flow_context') or {}),
                    'known_user_context': 'Contexto conservado del estudio. ' * 100,
                    'user_profile_context': 'Preferencias de presentación del informe. ' * 100}
            if second_read == 'retained':
                continuation = TurnContinuationEvidence(kwargs['conversation_id'], kwargs['principal_id'],
                    ('quoted-parent-turn',), (retained,), retained_read_context={
                        'evidence_policy': 'undecided', 'records': {
                            retained.invocation_id: retained.response_requirements['_retained_observation']}})
                scope = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(
                    current_user_message=prompt, context_linked=True, retained_read_available=True))
                kwargs['tool_registry'] = _RevisionContinuationRegistry(scope, continuation)
            return super().run_turn(**kwargs)

    class Model:
        steps = 0
        final_tools = None
        handoff_error = None
        alternate_tools = None

        def _tool(self, name, arguments):
            reply = (call('code_mode', {'tool_names': [name], 'code': f'call_tool({name!r}, {arguments!r})'})
                     if execution_layer == 'on' else call(name, arguments))
            reply['content'][0]['id'] = f'research-step-{self.steps}'
            return reply

        def _inspection(self, offset, pointer='/documents/0/text'):
            if second_read == 'siblings' and offset == 0:
                reply = self._tool(inspection_tool, {'requests': []})
                block = reply['content'][0]
                reply['content'] = [dict(block, id=f"{block['id']}-{i}", input={'requests': [{
                    'invocation_id': reads[0][0], 'json_pointer': pointer,
                    'offset': 1000 + i * 8000, 'length': 12000}]}) for i in range(3)]
                return reply
            offsets = requested_offsets if offset == requested_offset else (offset,)
            return self._tool(inspection_tool, {'requests': [{
                'invocation_id': retained.invocation_id if second_read == 'retained' else reads[0][0],
                'json_pointer': pointer,
                'offset': start, 'length': requested_length if offset == requested_offset else 150,
            } for start in offsets]})

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {
                    'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'research_effort': effort,
                    **({'evidence_policy': 'mixed', 'retained_receipt_ids': [retained.invocation_id]}
                       if second_read == 'retained' else {}),
                    'required_outcomes': [
                        *([] if source_only else [
                            {'id': 'inspection', 'kind': 'fact', 'description': 'Independent inspection result'}]),
                        *([] if extra_reader and not source_only or pending_fact_read else [
                            {'id': 'report', 'kind': 'source_link', 'description': 'Opened inspection record'}]),
                        *([{'id': 'record', 'kind': 'fact', 'description': 'Measurement record detail'}]
                          if consumes_fresh_inspection else []),
                        *([{'id': 'comparison', 'kind': 'fact', 'description': 'Comparación de observaciones'}]
                          if linked_inspections else []),
                    ],
                })
            tools = {tool['name'] for tool in kwargs.get('tools', ())}
            plan_index = self.steps - 2
            if plan_index < len(plan):
                operation, value = plan[plan_index]
                if operation == 'update_outcome':
                    return call('request_tool_scope', {'capabilities': [], 'tool_names': [],
                        'required_outcomes': [{'id': 'inspection', 'kind': 'fact',
                                               'description': 'Independent inspection result'}],
                        'outcome_updates': [{'id': 'inspection', 'status': 'pending'}]})
                if operation == 'scope':
                    return call('request_tool_scope', {'capabilities': ['web'],
                        'tool_names': ['browser_read_pages', 'browser_navigate', 'browser_extract_text']
                        if extra_reader else ['browser_read_pages'],
                        'required_tool_names': ['browser_read_pages']})
                if operation == 'navigate':
                    self.alternate_tools = tools
                    if 'browser_navigate' not in tools or inspection_tool in tools:
                        return text('Alternate reader unavailable')
                    return self._tool('browser_navigate', {'url': value})
                if operation == 'fetch':
                    assert 'browser_extract_text' in tools
                    return self._tool('browser_extract_text', {'selector': 'main'})
                assert ('code_mode' if execution_layer == 'on' else
                        ('browser_read_pages' if operation == 'read' else inspection_tool)) in tools, tools
                if operation == 'read':
                    if pending_fact_read and not outcome_bookkeeping and value == additional:
                        assert inspection_tool not in tools and 'browser_read_pages' in tools
                    if second_read in {'official-destination', 'seeded-destination'} and value == additional:
                        assert final_tool in tools
                        assert 'code_mode' in tools and inspection_tool not in tools
                        assert 'Required source links remain open.' in str(kwargs['messages'])
                        assert 'Current outcomes and selected conversation context' in str(kwargs['messages'])
                        assert not any(block.get('type') == 'tool_result'
                                       for message in kwargs['messages'] for block in message['content'])
                    if second_read in {'partial-destination', 'complete-batch'}:
                        if value == source:
                            return self._tool('browser_read_pages', {'independent_pages': True,
                                'pages': [{'url': url, 'read_kind': 'text'} for url in (source, additional)]})
                        assert 'Fixture connection interrupted' in str(kwargs['messages'])
                        assert 'A source read failed' in str(kwargs['messages'])
                        assert 'Current outcomes and selected conversation context' not in str(kwargs['messages'])
                    return self._tool('browser_read_pages', {'pages': [{'url': value, 'read_kind': 'text'}]})
                if consumes_fresh_inspection and value == requested_offset:
                    packet = next(block['text'] for message in kwargs['messages'] for block in message['content']
                                  if block.get('text', '').startswith('Retained native document evidence'))
                    views = json.loads(packet.splitlines()[-2])
                    current = next(row for view in views for row in view.get('documents', ())
                                   if row['source_url'] == source)
                    captured = current['rendered_text']
                    assert captured['captured_chars'] == captured['total_chars'] == len(document)
                    assert captured['selector'] == 'body' and current['text_pointer'] != captured['json_pointer']
                    return self._inspection(value, captured['json_pointer'])
                return self._inspection(value)
            if second_read == 'complete-batch':
                assert 'Current outcomes and selected conversation context' in str(kwargs['messages'])
                assert not any(block.get('type') == 'tool_result'
                               for message in kwargs['messages'] for block in message['content'])
                assert 'code_mode' in tools and final_tool in tools
            if self.final_tools is None:
                self.final_tools = tools
                expect_fast_answer = protected_expected or second_read in {
                    'scope-between-inspections', 'alternating-inspections'}
                if expect_fast_answer and (inspection_tool in tools or 'code_mode' in tools):
                    time.sleep(1.6)
                    return self._inspection(240 * expected_inspections)
            answer = f'{claim}\n{source}'
            if second_read == 'retained':
                current = next(json.loads(part['text'])['output'] for message in kwargs['messages']
                               for block in message['content'] if block['type'] == 'tool_result'
                               for part in block['content'] if reads[0][0] in part['text'])
                native, = current['documents']
                assert native['url'] == source and native['text'].startswith(claim)
                facts = [{'evidence_ref': native['evidence_blocks'][0]['evidence_ref'], 'quote': claim}]
            else:
                native = _captured_document(kwargs, source)
                facts = [{'evidence_ref': native['title_evidence_ref']}]
            links = [{'evidence_ref': native['opened_source_evidence_ref']}]
            if pending_fact_read or second_read in {'explicit', 'official-destination', 'seeded-destination',
                                                    'partial-destination', 'complete-batch'}:
                answer += f'\n{certificate}\n{additional}'
                other = _captured_document(kwargs, additional)
                facts.append(capture_proof(other, certificate))
                links.append({'evidence_ref': other['opened_source_evidence_ref']})
            if extra_reader:
                fresh = _captured_document(kwargs, additional)
                facts.append(capture_proof(fresh, certificate))
                answer += f'\n{certificate} {additional}'
                if source_only:
                    links = [{'evidence_ref': fresh['opened_source_evidence_ref']}]
            result = {'answer': answer, 'outcome_updates': [
                *([] if source_only else [{'id': 'inspection', 'status': 'verified', 'evidence': facts}]),
                *([] if extra_reader and not source_only or pending_fact_read else [
                    {'id': 'report', 'status': 'verified', 'evidence': links}]),
            ]}
            if protected_expected:
                try:
                    messages = kwargs['messages']
                    if not linked_inspections:
                        assert len(json.dumps(messages, ensure_ascii=False)) < (23_000 if expanded_packet else 12_000)
                    assert not any(block.get('type') == 'tool_result' for message in messages for block in message['content'])
                    evidence = next(block['text'] for message in messages for block in message['content']
                                    if block.get('text', '').startswith('Retained native document evidence'))
                    views = json.loads(evidence.splitlines()[-2])
                    if consumes_fresh_inspection:
                        windows = [item for entry in views for item in entry.get('current_inspected_windows', [])]
                        assert [window['offset'] for window in windows] == list(requested_offsets)
                        assert all(window['content'] == document[start:start + requested_length]
                                   for window, start in zip(windows, requested_offsets, strict=True))
                        if linked_inspections:
                            context = next(block['text'] for message in messages for block in message['content']
                                           if 'Current outcomes and selected conversation context' in block.get('text', ''))
                            assert 32_000 < len(context) + len(evidence) < 44_000
                    spans = [span for entry in views for span in entry.get('inspected_evidence_blocks', [])]
                    assert any('Inspection record' in span.get('text', '') for span in spans), spans
                    native_document = next(row for entry in views for row in entry.get('documents', [])
                                           if row['source_url'] == source)
                    title_id = native_document['title_evidence_ref']
                    result['outcome_updates'][1]['evidence'] = [{'evidence_ref': native_document['opened_source_evidence_ref']}]
                    result['answer'] = 'Conclusión basada en el informe.'
                    result['source_groups'] = [{'subject': 'Inspección', 'fields': [
                        {'label': 'Resultado', 'evidence': {'evidence_ref': title_id}}]}]
                    if consumes_fresh_inspection:
                        proofs = [{'evidence_ref': window['evidence_blocks'][0]['evidence_ref'], 'quote': line}
                                  for window, line in zip(windows,
                                      (observed_line, last_line) if linked_inspections else (observed_line,), strict=True)]
                        del result['outcome_updates']
                        outcome_ids = ['inspection', 'record']
                        refs = [proof['evidence_ref'] for proof in proofs]
                        if linked_inspections:
                            outcome_ids.append('comparison')
                            refs = [block['evidence_ref'] for window, count in zip(windows, (5, 2), strict=True)
                                    for block in window['evidence_blocks'][:count]]
                        result['proofs'] = [
                            {'outcomes': outcome_ids, 'refs': refs},
                            {'outcomes': ['report'], 'refs': [native_document['opened_source_evidence_ref']]},
                        ]
                        result['source_groups'][0]['fields'].extend({'label': 'Registro', 'evidence': proof} for proof in proofs)
                except Exception as error:
                    self.handoff_error = error
            return call(final_tool, result)

    model = Model()
    runtime.model_client = model
    conversation = 'web:retained-public-research'
    with TestClient(create_app(runtime, Orchestrator(model_client=model), registry)) as client:
        start = time.monotonic()
        response = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
        elapsed = time.monotonic() - start
    assert response.status_code == 200, response.text
    if model.handoff_error is not None:
        raise model.handoff_error
    body = response.json()
    turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
    inspections = [row for row in turn['tool_results'] if row['tool_name'] == inspection_tool]
    expected_windows = [150] * expected_inspections
    if second_read == 'siblings':
        expected_windows = [8000, 8000, 8000, 150]
    if repeated_fixture:
        # After the second useful window, a repeat is rejected before it
        # reaches the native reader. An available destination can still run.
        expected_windows = [150, 0, 150] if alternating else [150, 0, 0]
    if outcome_bookkeeping:
        expected_windows = []
        assert any(row['tool_name'] == 'request_tool_scope' and row['output'].get('scope_changed') is False
                   for row in turn['tool_results'])
    if consumes_fresh_inspection:
        expected_windows[-1] = requested_length * len(requested_offsets)
        assert observed_line in body['text'] and last_line in body['text'], body
        publication_event, = [event for event in runtime.store.list_conversation_events(conversation)
                              if event['event_type'] == 'conversation.model_timing' and 'research_publication_chars' in event]
        publication = publication_event['research_publication_chars']
        assert publication_event['research_writer'] == 'llamaindex'
        assert publication['proofs'] > 0 and 'outcome_updates' not in publication
        assert bool(publication_event['compact_research_projection'].get('fresh_window_extra_chars')) == expanded_packet
        if linked_inspections:
            import sqlite3

            # The model boundary above checks the full windows. The durable
            # chat audit stores a preview for a receipt of this size.
            audit = inspections[-1]['output']
            assert audit['truncated'] is True and audit['original_chars'] >= expected_windows[-1]
            expected_windows[-1] = None
            runtime.checkpoint(force=True)
            with sqlite3.connect(runtime.checkpoint_path) as db:
                saved, = db.execute('SELECT payload FROM workflow_checkpoints WHERE conversation_id = ?',
                                   (conversation,)).fetchone()
            checkpoint = json.loads(saved)
            references = checkpoint['outcomes']['comparison']['evidence']
            assert len(references) == 7 and references == checkpoint['outcomes']['record']['evidence']
            assert all(checkpoint['outcome_evidence_pool'][index]['invocation_id'] == reads[0][0] for index in references)
    assert [(row['status'], row['output'].get('new_window_chars')) for row in inspections] == [
        ('completed', size) for size in expected_windows], (
            body, [(row['tool_name'], row['status'], row['output'].get('reason'),
                    row['output'].get('evidence_policy')) for row in turn['tool_results']])
    budget = next(event for event in runtime.store.list_conversation_events(conversation)
                  if event['event_type'] == 'conversation.research_budget')
    assert {'planning', 'reading', 'writing', 'between_stages'} <= budget['stages'].keys(), budget['stages']
    assert all(row['ms'] >= 0 and 'over' in row for row in budget['stages'].values())
    if extra_reader:
        assert fetches, (model.alternate_tools, [
            {key: row['output'].get(key) for key in ('selected_tool_names', 'available_tools', 'capabilities')}
            for row in turn['tool_results'] if row['tool_name'] == 'request_tool_scope'])
    assert model.steps == len(plan) + 2, (body, model.final_tools)
    assert claim in body['text'] and source in body['text'] and turn['response_fulfilled'] is True, (
        body, model.final_tools, reads, [(row['tool_name'], row['status'], row['output'].get('reason'))
                                      for row in turn['tool_results']])
    if second_read == 'complete-batch':
        assert [urls for _, urls in reads] == [[source, additional]]
    elif second_read == 'partial-destination':
        assert [urls for _, urls in reads] == [[source, additional], [additional]]
    elif pending_fact_read or second_read in {'discovered', 'explicit', 'official-destination', 'seeded-destination'}:
        assert [urls for _, urls in reads] == [[source], [additional]]
    else:
        assert [urls for _, urls in reads] == [[source]]
    if second_read in {'explicit', 'official-destination', 'seeded-destination', 'partial-destination'}:
        assert certificate in body['text'] and additional in body['text'], body
    if protected_expected:
        assert final_tool in model.final_tools
        assert not {inspection_tool, 'code_mode', 'browser_read_pages'} & model.final_tools
        assert budget['reason'] == 'retained_inspection_limit', budget
    elif second_read in {'scope-between-inspections', 'alternating-inspections'}:
        assert inspection_tool not in model.final_tools
    elif pending_fact_read:
        assert certificate in body['text'] and additional in body['text']
    elif second_read == 'official-destination':
        assert 'browser_read_pages' in model.final_tools and 'code_mode' not in model.final_tools
    elif extra_reader:
        assert len(fetches) == 1 and certificate in body['text']
    elif second_read == 'retained':
        assert 'browser_read_pages' in model.final_tools and budget['reason'] != 'retained_inspection_limit'
        assert all(row['output']['windows'][0]['invocation_id'] == retained.invocation_id for row in inspections)
    else:
        assert 'code_mode' in model.final_tools
    record_property('retained_public_research_elapsed_seconds', elapsed)
    assert elapsed < 1.6, elapsed


@pytest.mark.parametrize(("mixed", "retry", "wide", "partial", "parent_policy"), [
    (False, False, False, False, None), (True, False, False, False, None),
    (True, "provider", False, False, None), (True, False, True, False, None), (True, False, True, True, None),
    (False, False, False, False, "mixed"), (False, False, False, False, "fresh"),
    (False, "citation", False, False, None), (True, "coverage", True, True, None),
    (False, "isolated-citation", False, True, "fresh"),
    (True, "long-context", False, False, None),
    (True, "duplicate-context", False, False, None),
    (False, "same-page-labels", True, False, None),
    (False, "missing-label", True, False, None),
    (False, "mixed-inspections", True, False, None),
    (False, "same-page-labels", True, True, None),
    (False, "document-labels", True, False, None),
    (False, "mixed-labels", False, False, None),
    (False, "listing-labels", False, False, None),
    (False, "missing-listed-links", False, False, None),
], ids=["structured", "mixed", "mixed-provider-retry", "five-current-sources", "partial-mixed-batch",
        "mixed-with-partial-parent-detail", "fresh-scope-drops-parent-detail", "same-page-citation-keeps-supported-facts",
        "verified-read-coverage-keeps-compact-packet", "isolated-citation-keeps-fact-sources",
        "large-linked-request-context-stays-with-native-sources", "duplicate-lineage-text-sent-once",
        "five-native-page-labels",
        "missing-page-label-keeps-targeted-inspection", "mixed-json-and-text-inspections", "available-page-labels-survive-failed-source",
        "text-capture-publishes-same-page-labels", "mixed-capture-publishes-detail-and-document-labels",
        "mixed-capture-publishes-detail-and-listing-evidence", "link-rejection-preserves-verified-page-labels"])
def test_public_research_publishes_current_detail_fields_from_one_batch(tmp_path, monkeypatch, record_property,
                                                                      mixed, retry, wide, partial, parent_policy):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator, TurnContinuationEvidence
    from nullion.chat_operator import _RevisionContinuationRegistry
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END as context_boundary
    from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    urls = ("https://vendor.test/exhibition", "https://gallery.test/exhibition")
    values = ("€19.50", "€23.50")
    titles = ("北の展示", "南の展示")
    if wide:
        urls += tuple(f"https://venue.test/exhibition/{index}" for index in range(3))
        values += ("€24.00", "€36.90", "€42.00")
        titles += ("東の展示", "西の展示", "中央の展示")
    detail_count = 1 if mixed and not wide else 2
    labels_only = retry in {"mixed-inspections", "same-page-labels", "missing-label", "mixed-labels", "listing-labels"}
    needs_inspection = retry in {"missing-label", "mixed-inspections"}
    missing_listed_links = retry == "missing-listed-links"
    document_labels = retry in {"document-labels", "mixed-labels", "missing-listed-links"}
    label_prefix = "公開展示の資料と会場についての補足情報。 " * 90
    if labels_only and not document_labels:
        detail_count = len(urls)
    if retry == "document-labels" or missing_listed_links:
        detail_count = 0
    if retry == "mixed-labels":
        urls += ("https://venue.test/exhibition/east",)
        values += ("€24.00",)
        titles += ("東の展示",)
    isolated_citation = retry == "isolated-citation"
    large_context = retry == "long-context"
    duplicate_context = retry == "duplicate-context"
    older_request = "美術の展示はどこですか？"
    owned_response = "確認した展示" + "以前確認した会場の案内と当日の留意事項。" * 146
    linked_answer = "確認した展示" + ("記録" * 5900 if large_context else "")
    known_context = "ユーザーから共有された過去の背景。" * 280 + context_boundary * 12 + "背景の末尾"
    profile_context = "保存された関心と希望に関する情報。" * 310 + "希望の末尾"
    metadata_only = ("https://venue.test/selector-only", "https://venue.test/navigation-only")
    listed_only = "https://venue.test/linked-without-reading"
    failed_url = "https://venue.test/unavailable"
    redirected = "https://venue.test/unavailable-redirect"
    listing_url = "https://venue.test/agenda"
    listing_title = "展示カレンダーの掲載"
    reads = []
    previous, previous_price = "https://archive.test/previous", "€13.00"
    previous_other = "https://archive.test/previous-second"
    provenance = {"parent_turn_id": "quoted-parent", "observed_at": "2026-01-02T00:00:00Z",
                  "original_invocation_id": "parent-detail"}
    parent = ToolResult("quoted-parent-detail", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "read_kind": "detail", "page_url": url}
                  for url in (previous, previous_other)]
                 + [{"status": "failed", "read_kind": "detail", "requested_url": failed_url}],
        "details": [{"source_page_url": url, "title": "過去の展示", "price": previous_price,
                     "observed_text": "古い展示情報。" * 1000, "description": "旧展覧会の説明。" * 1000}
                    for url in (previous, previous_other)],
        "source_record_collections": [{"path": ["details"], "identity_fields": ["source_page_url"],
            "cardinality": "many", "context_fields": ["title", "price", "observed_text", "description"]}],
    }, response_requirements={"_retained_observation": provenance})

    def read(invocation):
        reads.append(invocation)
        output = {
            "result_kind": "browser_page_collection",
            "requested_pages": len(urls), "completed_pages": len(urls), "items": [],
            "pages": [{"status": "completed", "read_kind": "detail" if i < detail_count else "text",
                       "page_url": url} for i, url in enumerate(urls)],
            "details": [{"source_page_url": urls[i], "title": titles[i], "price": values[i],
                         "details": "開館時間の記録。" * 1000} for i in range(detail_count)],
            "documents": [{"url": urls[i], "text": values[i]} for i in range(detail_count, len(urls))],
            "source_record_collections": [{"path": ["details"], "identity_fields": ["source_page_url"],
                "cardinality": "many", "context_fields": ["title", "price", "details"]}],
        }
        if labels_only:
            output["source_record_collections"][0]["context_fields"] += ["observed_text", "description"]
            for i, detail in enumerate(output["details"]):
                label = f"入場料 {values[i]}"
                detail.pop("price")
                detail.update(observed_text=label_prefix, description=label_prefix, details=label_prefix,
                    record={"url": urls[i], "links": [{"url": listed_only, "text": "未確認 €99.99"}]})
                if needs_inspection and i == detail_count - 1:
                    detail["details"] += label
                else:
                    detail["record"]["links"].append({"url": urls[i], "text": label})
        if document_labels:
            if not detail_count:
                output["source_record_collections"].clear()
            output["source_record_collections"].append({"path": ["documents"], "identity_fields": ["url"],
                "cardinality": "many", "context_fields": ["text", "links"]})
            for i, document in enumerate(output["documents"], start=detail_count):
                label = f"入場料 {values[i]}"
                if missing_listed_links:
                    label = f"{titles[i]}\n{label}"
                document.update(text=label_prefix, links=[
                    *({"url": f"https://other.test/{index}?id=" + "x" * 150, "text": "関連情報"} for index in range(20)),
                    {"url": urls[i], "text": label},
                ])
        if retry == "listing-labels":
            output["pages"].insert(0, {"status": "completed", "read_kind": "items", "page_url": listing_url,
                                      "atomic_item_capture": True})
            output["items"] = [{"source_page_url": listing_url, "source_index": i,
                                "title": listing_title, "url": url} for i, url in enumerate(urls)]
            output["source_record_collections"].append({"path": ["items"],
                "identity_fields": ["source_page_url", "source_index"], "cardinality": "many",
                "context_fields": ["title", "url"]})
            output["requested_pages"] += 1
            output["completed_pages"] += 1
        if partial:
            output["requested_pages"] += 1
            output["pages"].append({"status": "failed", "read_kind": "detail",
                "requested_url": failed_url, "page_url": redirected, "failure_reason": "source_timeout",
                "read_constraints": {"expected_heading": "公開予定"},
                "read_timing": {"navigation_ms": 50}})
        if isolated_citation:
            output["requested_pages"] += len(metadata_only)
            output["completed_pages"] += len(metadata_only)
            output["pages"].extend({"status": "completed", "read_kind": "text", "page_url": url}
                                   for url in metadata_only)
            output["documents"].extend([
                {"url": metadata_only[0], "text": "選択領域", "selector": "main"},
                {"url": metadata_only[1], "text": "一覧", "links": [{"url": listed_only, "text": "外部"}]},
            ])
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Fixture public reader", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}), read)

    class Model:
        steps = 0
        packet = None
        corrected_submission = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "research_effort": "standard",
                    **({"evidence_policy": "mixed", "retained_receipt_ids": [parent.invocation_id]}
                       if parent_policy == "mixed" else {}),
                    "required_outcomes": [
                        {"id": "prices", "kind": "fact", "description": "The ticket prices captured for the requested exhibitions"},
                        ({"id": "exhibitions", "kind": "fact", "description": "確認できた展示"}
                         if isolated_citation else
                         {"id": "sources", "kind": "listed_link" if missing_listed_links else "source_link",
                          "description": "The ticket pages opened"}),
                        *([{"id": "archived", "kind": "fact", "description": "Recorded historical ticket price"}]
                          if parent_policy == "mixed" else []),
                        *([{"id": "coverage", "kind": "read_coverage", "description": "調べたページ数"}]
                          if retry == "coverage" else []),
                    ]})
            if self.steps == 2:
                pages = [{"url": url, "read_kind": "detail" if i < detail_count else "text"}
                         for i, url in enumerate(urls)]
                if retry == "listing-labels":
                    pages.insert(0, {"url": listing_url, "read_kind": "items"})
                if isolated_citation:
                    pages.extend({"url": url, "read_kind": "text"} for url in metadata_only)
                if partial:
                    pages.append({"url": failed_url, "read_kind": "detail", "expected_heading": "公開予定"})
                return call("browser_read_pages", {"pages": pages})
            blocks = [block for message in kwargs["messages"] for block in message["content"]]
            if missing_listed_links and self.steps == 4:
                return call("present_research_answer", self.corrected_submission)
            packet = next((block["text"] for block in blocks
                           if block.get("text", "").startswith("Retained native document evidence")), None)
            if packet is None or any(block["type"] == "tool_result" for block in blocks):
                time.sleep(1.75)
                return text("Fixture full-history synthesis")
            assert [tool["name"] for tool in kwargs["tools"]].count("inspect_retained_evidence") == 1
            if retry == "provider" and self.steps == 3:
                raise OSError("Fixture transient provider error")
            self.packet = packet
            if isolated_citation:
                writer = next(tool for tool in kwargs["tools"] if tool["name"] == "present_research_answer")
                assert "Cite actual text or record fields for facts" in writer["description"]
                details = [record for view in json.loads(packet.splitlines()[-2])
                           for record in view.get("detail_records", ())]
                submission = {
                    "answer": "確認できた展示です。",
                    "outcome_updates": [
                        {"id": "exhibitions", "status": "verified", "evidence": [
                            *({"evidence_ref": entry["fields"]["title"]["evidence_ref"]} for entry in details),
                            {"evidence_ref": "E0000000000000000", "quote": "main"},
                            {"evidence_ref": next(link["evidence_ref"] for view in json.loads(packet.splitlines()[-2])
                                for doc in view.get("documents", ()) for link in doc["links"] if link["url"] == listed_only)},
                        ]},
                        {"id": "prices", "status": "verified", "evidence": [
                            {"evidence_ref": "E0000000000000001"}]},
                    ],
                }
                return call("present_research_answer", submission)
            if mixed:
                assert "確認した展示" in str(kwargs["messages"])
            if large_context:
                context_block = next(block["text"] for block in blocks
                                     if "Current outcomes and selected conversation context" in block.get("text", ""))
                context = json.loads(context_block.splitlines()[-2])["request_context"]
                assert context_block.count(context_boundary) == 1
                assert context["known_user_context"] == known_context
                assert context["user_profile_context"] == profile_context
                assert "関連する過去の記録。" not in str(kwargs["messages"])
            if duplicate_context:
                packet_text = '\n'.join(block.get('text', '') for block in blocks)
                assert packet_text.count(owned_response) == 1
                assert "別の確認済みの情報" in packet_text
                assert "別途引用した情報" in packet_text
                context_block = next(block["text"] for block in blocks
                                     if "Current outcomes and selected conversation context" in block.get("text", ""))
                context = json.loads(context_block.splitlines()[-2])["request_context"]
                assert context["selected_request_context"]["original_request"] == older_request
                assert context["pending_request"] == {
                    "parent_turn_id": "quoted-parent", "tool_names": ["browser_read_pages"]}
                assert context["request_context"]["linked_turns"] == [
                    {"user": "追加の確認", "assistant": "別の確認済みの情報"}]
            if partial:
                context = next(block["text"] for block in blocks
                               if "Current outcomes and selected conversation context" in block.get("text", ""))
                failure, = json.loads(context.splitlines()[-2])["failed_pages"]
                assert failure == {"status": "failed", "requested_url": failed_url, "page_url": redirected,
                                   "read_kind": "detail", "failure_reason": "source_timeout",
                                   "read_constraints": {"expected_heading": "公開予定"}}
            views = json.loads(packet.splitlines()[-2])
            if retry == "listing-labels":
                assert any(row["title"] == listing_title
                           for view in views for row in view.get("listing_headlines", ()))
            parent_views = [view for view in views if "provenance" in view]
            historical_updates = []
            if parent_policy == "mixed":
                [parent_view] = parent_views
                assert parent_view["provenance"] == {"kind": "parent_observation",
                    "observed_at": provenance["observed_at"], "incomplete_capture": True}
                historical, second_historical = parent_view["detail_records"]
                assert [historical["source_url"], second_historical["source_url"]] == [previous, previous_other]
                for record in (historical, second_historical):
                    assert "opened_source_evidence_ref" not in record
                    assert record["fields"]["price"]["value"] == previous_price
                    assert record["additional_detail_fields"] == ["description"]
                    assert record["detail_inspection_request"]["invocation_id"] == parent.invocation_id
                assert failed_url not in packet
                historical_updates.append({"id": "archived", "status": "verified",
                    "evidence": [{"evidence_ref": historical["fields"]["price"]["evidence_ref"]}]})
            else:
                assert not parent_views and previous not in packet
            details = [record for view in views if "provenance" not in view
                       for record in view.get("detail_records", ())]
            facts = {row["source_url"]: {"evidence_ref": row["fields"]["price"]["evidence_ref"]}
                     for row in details if "price" in row["fields"]}
            if labels_only:
                assert len(details) == detail_count and "€99.99" not in packet
                for row in details:
                    if "same_page_labels" in row:
                        [label] = row["same_page_labels"]
                        facts[row["source_url"]] = {"evidence_ref": label["evidence_ref"]}
                if needs_inspection:
                    assert urls[-1] not in facts
                    if self.steps == 3:
                        requests = [{"invocation_id": reads[0].invocation_id,
                            "json_pointer": f"/details/{detail_count - 1}/details", "offset": len(label_prefix), "length": 80}]
                        if retry == "mixed-inspections":
                            requests.append({"invocation_id": reads[0].invocation_id,
                                "json_pointer": "/details/0/record/links/1", "length": 2000})
                        return call("inspect_retained_evidence", {"requests": requests})
                    assert values[-1] in packet
                    window, *extra = [w for view in views for w in view.get("current_inspected_windows", ())]
                    if retry == "mixed-inspections":
                        record, = extra
                        history, = [b["text"] for b in blocks if b.get("text", "").startswith("Already inspected character ranges")]
                        assert json.loads(history.splitlines()[-2]) == [
                            {"invocation_id": reads[0].invocation_id, "json_pointer": w["json_pointer"],
                             "ranges": [[w["offset"], w["offset"] + w["shown_chars"]]],
                             "uninspected": [[a, b] for a, b in ((0, w["offset"]),
                                 (w["offset"] + w["shown_chars"], w["total_chars"])) if a < b]}
                            for w in (window, record)]
                        assert json.loads(record["content"])["url"] == urls[0]
                        assert record["evidence_fields"] and all(
                            field["evidence_ref"] and "value_preview" not in field for field in record["evidence_fields"])
                    else:
                        assert not extra
                    assert window["content"] == f"入場料 {values[-1]}"
                    facts[urls[-1]] = {"evidence_ref": window["evidence_blocks"][0]["evidence_ref"]}
            links = {row["source_url"]: row["opened_source_evidence_ref"] for row in details}
            for view in views:
                for document in view.get("documents", ()):
                    url = document["source_url"]
                    if document_labels:
                        label = next(link for link in document["links"] if link["url"] == url)
                        facts[url] = {"evidence_ref": label["label_evidence_ref"]}
                    else:
                        facts[url] = {"evidence_ref": document["text_windows"][0]["evidence_ref"]}
                    links[url] = document["opened_source_evidence_ref"]
            submission = {
                "answer": "展示の入場料を確認しました。",
                "source_groups": [
                    *({"subject": title, "fields": [{"label": "入場料", "evidence": facts[url]}]}
                      for url, title in zip(urls, titles, strict=True)),
                    *([{"subject": "過去の展示", "fields": [
                        {"label": "以前の入場料", "evidence": historical_updates[0]["evidence"][0]}]}]
                      if historical_updates else []),
                ],
                "outcome_updates": [
                    *({"id": outcome, "status": "verified",
                       "evidence": [refs[url] for url in urls]}
                      for outcome, refs in (("prices", facts),
                          ("sources", {url: {"evidence_ref": ref} for url, ref in links.items()}))),
                    *historical_updates,
                ],
            }
            if retry == "citation":
                submission["outcome_updates"][0]["evidence"][0] = {
                    "evidence_ref": "E0000000000000001",
                }
            if missing_listed_links:
                submission.pop("source_groups")
                self.corrected_submission = submission
            return call("present_research_answer", submission)

    class Orchestrator(AgentOrchestrator):
        def run_turn(self, **kwargs):
            if mixed:
                kwargs["tool_flow_context"] = {**(kwargs.get("tool_flow_context") or {}),
                    **({"known_user_context": known_context, "user_profile_context": profile_context}
                       if large_context else {}),
                    "selected_request_context": {"parent_turn_id": "quoted-parent",
                        "turns": [{"user": "美術の展示はどこですか？", "assistant": linked_answer}]},
                    "request_context": {"reference_kind": "saved_chat_lookup",
                        "saved_history_context": "関連する過去の記録。" * 1400}}
            if large_context:
                kwargs["tool_flow_context"]["request_context"] = {
                    "parent_turn_id": "quoted-parent", "reference_kind": "linked_turns",
                    "linked_turns": [{"user": "追加の確認", "assistant": "会場" * 5900}]}
            if duplicate_context:
                kwargs["tool_flow_context"].update({
                    "selected_request_context": {"parent_turn_id": "quoted-parent", "original_request": older_request,
                        "turns": [{"turn_id": "quoted-parent", "user": older_request, "assistant": owned_response}]},
                    "pending_request": {"parent_turn_id": "quoted-parent", "original_request": older_request,
                        "question": owned_response, "tool_names": ["browser_read_pages"]},
                    "request_context": {"reference_kind": "linked_turns", "parent_turn_id": "quoted-parent",
                        "quoted_message": {"reply_to_text": "別途引用した情報"},
                        "linked_turns": [{"user": older_request, "assistant": owned_response},
                            {"user": "追加の確認", "assistant": "別の確認済みの情報"}]},
                })
            if parent_policy:
                parent_scope = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(
                    current_user_message=kwargs["user_message"], context_linked=True, retained_read_available=True))
                continuation = TurnContinuationEvidence(kwargs["conversation_id"], kwargs["principal_id"],
                    ("quoted-parent",), (parent,), retained_read_context={
                        "evidence_policy": "undecided" if parent_policy == "mixed" else "mixed",
                        "records": {parent.invocation_id: provenance}})
                kwargs["tool_registry"] = _RevisionContinuationRegistry(parent_scope, continuation)
            return super().run_turn(**kwargs)

    model = Model()
    with TestClient(create_app(runtime, Orchestrator(model_client=model), registry)) as client:
        start = time.monotonic()
        response = client.post("/api/chat", json={"text": "指定した展示の入場料を比較してください。",
                                                  "conversation_id": "web:structured-detail-research"})
        elapsed = time.monotonic() - start
    assert response.status_code == 200, response.text
    turn = runtime.store.list_recent_conversation_events("web:structured-detail-research",
                                                         event_type="conversation.chat_turn")[-1]
    if missing_listed_links:
        assert turn["response_fulfilled"] is False
        reply = response.json()["text"]
        assert all(value in reply for value in (*values, *titles, *urls)), reply
        assert len(reads) == 1
        return
    if retry == "citation":
        reply = response.json()["text"]
        assert turn["response_fulfilled"] is False
        assert all(value in reply for value in (*values, *titles, *urls)), reply
        assert model.steps == 3 and len(reads) == 1
        return
    if isolated_citation:
        reply = response.json()["text"]
        assert turn["response_fulfilled"] is False
        assert "Sources" in reply and all(url in reply for url in urls)
        assert all(url not in reply for url in (failed_url, redirected, previous, previous_other, *metadata_only, listed_only))
        assert model.steps == 3 and len(reads) == 1
        return
    if turn["response_fulfilled"] is not True:
        timings = runtime.store.list_recent_conversation_events(
            "web:structured-detail-research", event_type="conversation.model_timing")
        pytest.fail(json.dumps({
            "reply": response.json()["text"],
            "tools": [(row["tool_name"], row["status"], row.get("error"),
                       (row.get("output") or {}).get("evidence_policy")) for row in turn["tool_results"]],
            "model": [(row.get("iteration"), row.get("tool_names"), row.get("compact_research_handoff_skip"),
                       row.get("compact_research_projection")) for row in timings],
        }, ensure_ascii=False))
    assert model.steps == 3 + (needs_inspection or retry in {"provider", "citation"}) and len(reads) == 1
    if large_context:
        timings = runtime.store.list_recent_conversation_events(
            "web:structured-detail-research", event_type="conversation.model_timing")
        publication, = [event for event in timings if "research_publication_chars" in event]
        assert publication["compact_research_projection"]["request_metadata_chars"] > 32_000
        assert publication["compact_research_projection"]["evidence_packet_limit"] >= 8_700
    if retry == "coverage":
        assert "Pages checked for this request: 5." in response.json()["text"]
    limit = 8700
    if retry == "mixed-inspections":
        event = runtime.store.list_recent_conversation_events("web:structured-detail-research",
            event_type="conversation.model_timing")[-1]
        borrowed = event["compact_research_projection"]["fresh_window_extra_chars"]
        assert 0 < borrowed <= len(json.dumps([window for row in turn["tool_results"]
            if row["tool_name"] == "inspect_retained_evidence" for window in row["output"]["windows"]]))
        limit += borrowed
    assert "開館時間の記録。" * 1000 not in model.packet and len(model.packet) <= limit
    for value in (*values, *urls, *titles):
        assert value in response.json()["text"]
    if partial:
        assert failed_url not in response.json()["text"] and redirected not in response.json()["text"]
    if parent_policy:
        assert (previous_price in response.json()["text"]) == (parent_policy == "mixed")
        assert ("2026-01-02" in response.json()["text"]) == (parent_policy == "mixed")
        assert previous not in response.json()["text"]
    assert sum(row["tool_name"] == "inspect_retained_evidence" for row in turn["tool_results"]) == needs_inspection
    record_property("detail_research_elapsed_seconds", elapsed)
    assert elapsed < 1.6, elapsed


@pytest.mark.parametrize("invalid_citation", [False, True])
def test_mixed_research_packet_preserves_values_through_publication(tmp_path, monkeypatch, invalid_citation):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    catalog = "https://source.test/catalogue"
    article = "https://source.test/review"
    titles = ("Nord", "Sud", "Est")
    urls = tuple(f"https://source.test/exposition/{title.lower()}" for title in titles)
    prices = ("19,50 €", "23,50 €", "27,50 €")
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        if len(reads) == 1:
            prose = "Le catalogue présente les expositions en cours et leur programme.\n" * 150
            output = {
                "pages": [{"status": "completed", "read_kind": "items", "page_url": catalog,
                           "atomic_item_capture": True},
                          {"status": "completed", "read_kind": "text", "page_url": article}],
                "items": [{"source_page_url": catalog, "source_index": index, "title": f"Exposition {index}",
                           "url": f"{catalog}/{index}", "compact_text": "Programme de la semaine. " * 14}
                          for index in range(20)],
                "documents": [{"url": article, "document_title": "Guide des expositions", "text": prose,
                               "text_length": len(prose), "truncated": False, "atomic_text_capture": True,
                               "links": [{"url": f"{article}/{index}?ref=" + "r" * 40,
                                          "text": f"Exposition {index}", "heading_link": True}
                                         for index in range(72)]}],
            }
        else:
            output = {
                "pages": [{"status": "completed", "read_kind": "detail", "page_url": url} for url in urls],
                "details": [{"source_page_url": url, "title": title, "price": price,
                             "observed_text": "Présentation de l’exposition. " * 70}
                            for url, title, price in zip(urls, titles, prices, strict=True)],
                "source_record_collections": [{"path": ["details"], "identity_fields": ["source_page_url"],
                    "cardinality": "many", "context_fields": ["title", "price", "observed_text"]}],
            }
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed",
                          {"result_kind": "browser_page_collection", **output})

    tools = ToolRegistry()
    tools.register(ToolSpec("browser_read_pages", "Read public captures", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}), read)

    class Model:
        steps = 0
        packet = None

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "required_outcomes": [
                        {"id": "prices", "kind": "fact", "description": "Tarifs affichés"},
                        {"id": "sources", "kind": "source_link", "description": "Pages des expositions"},
                        *([{"id": "hours", "kind": "fact", "description": "Horaires confirmés"}]
                          if invalid_citation else []),
                    ]})
            if self.steps == 2:
                return call("browser_read_pages", {"pages": [{"url": catalog, "read_kind": "items"},
                                                              {"url": article, "read_kind": "text"}]})
            if self.steps == 3:
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "detail"} for url in urls]})
            blocks = [block for message in kwargs["messages"] for block in message["content"]]
            packet = next((block.get("text") for block in blocks
                           if block.get("text", "").startswith("Retained native document evidence")), None)
            if packet is None or any(block["type"] == "tool_result" for block in blocks):
                time.sleep(1.75)
                return text("La synthèse a perdu le dossier de preuves.")
            self.packet = packet
            views = json.loads(packet.splitlines()[-2])
            assert any(view.get("listing_headlines") for view in views)
            assert any(doc["source_url"] == article for view in views for doc in view.get("documents", ()))
            records = [row for view in views for row in view.get("detail_records", ())]
            assert [row["source_url"] for row in records] == list(urls)
            return call("present_research_answer", {"answer": "Voici les tarifs affichés.", "source_groups": [
                {"subject": row["fields"]["title"]["value"], "fields": [
                    {"label": "Tarif", "evidence": {"evidence_ref": row["fields"]["price"]["evidence_ref"]}}]}
                for row in records
            ], "outcome_updates": [
                {"id": "prices", "status": "verified", "evidence": [
                    {"evidence_ref": row["fields"]["price"]["evidence_ref"]} for row in records]},
                {"id": "sources", "status": "verified", "evidence": [
                    {"evidence_ref": row["opened_source_evidence_ref"]} for row in records]},
                *([{"id": "hours", "status": "verified", "evidence": [
                    {"evidence_ref": "E0000000000000000", "quote": "99:99"}]}]
                  if invalid_citation else []),
            ]})

    model = Model()
    conversation = "web:mixed-publication"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), tools)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"text": "Compare les tarifs des expositions.",
                                                   "conversation_id": conversation})
        elapsed = time.monotonic() - started
    assert response.status_code == 200, response.text
    reply = response.json()["text"]
    assert model.packet and len(model.packet) <= 8700 and model.steps == 4, reply
    assert len(reads) == 2 and elapsed < 1.6
    assert all(value in reply for value in (*prices, *urls)) and "99:99" not in reply, reply
    [turn] = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
    assert turn["response_fulfilled"] is not invalid_citation


@pytest.mark.parametrize('cross_page', [False, True])
def test_publication_recovers_a_missing_text_field_only_on_the_cited_page(tmp_path, monkeypatch, cross_page):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    pages = ['https://source.test/guide', 'https://source.test/appendix']
    quote = 'La bibliothèque conserve les archives des cartes anciennes.'
    receipts = []

    def read(invocation):
        receipts.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in pages],
            'documents': [
                {'url': pages[0], 'text': 'Présentation\n\n' + quote},
                {'url': pages[1], 'text': 'Annexe des horaires.'},
            ],
        })

    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read public captures', ToolRiskLevel.LOW,
                            ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
                            input_schema={'type': 'object'}), read)

    class Model:
        steps = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'required_outcomes': [
                        {'id': 'archives', 'kind': 'fact', 'description': 'Archives conservées'},
                        {'id': 'source', 'kind': 'source_link', 'description': 'Guide consulté'},
                    ]})
            if self.steps == 2:
                return call('browser_read_pages', {'pages': [{'url': url, 'read_kind': 'text'} for url in pages]})
            assert self.steps == 3
            source = _captured_document(options, pages[0])
            cited = _captured_document(options, pages[int(cross_page)])
            return call('present_research_answer', {'answer': f'{quote} {pages[0]}', 'outcome_updates': [
                {'id': 'archives', 'status': 'verified', 'evidence': [{
                    'evidence_ref': cited['text_windows'][0]['evidence_ref'], 'quote': quote}]},
                {'id': 'source', 'status': 'verified', 'evidence': [{'evidence_ref': source['opened_source_evidence_ref']}]},
                {'id': 'unavailable'},
            ]})

    model = Model()
    conversation = 'web:recover-owned-text-field'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), tools)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation,
            'text': f'Que conserve la bibliothèque ? Consulte {pages[0]} et {pages[1]}.'})
    assert response.status_code == 200, response.text
    assert pages[0] in response.json()['text']
    assert (quote in response.json()['text']) is not cross_page
    assert model.steps == 3 and len(receipts) == 1
    [turn] = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'] is not cross_page


@pytest.mark.parametrize('mode', ['complete', 'partial', 'excerpt', 'facts-only', 'batch'])
def test_single_document_publication_keeps_cited_sections(tmp_path, monkeypatch, mode):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    url = 'https://source.test/archives'
    fact = 'La bibliothèque conserve des cartes anciennes dans ses archives publiques.'
    authored = 'Les archives publiques contiennent des cartes anciennes.'
    urls = [url, 'https://source.test/cartes'] if mode == 'batch' else [url]
    other = 'La collection municipale comprend également des estampes japonaises.'
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        prose = ('Archives centrales' if mode == 'batch' else fact) + '\n\n' + 'La salle principale dispose de grandes fenêtres.\n' * 150
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'pages': [
                {'status': 'completed', 'read_kind': 'text', 'page_url': address} for address in urls],
            'documents': [{'url': address, 'document_title': 'Archives', 'text': prose if address == url else prose.replace('Archives centrales', other),
                           'text_length': len(prose if address == url else prose.replace('Archives centrales', other)),
                           **({'observed_text': fact} if mode == 'batch' and address == url else {}),
                           'atomic_text_capture': True, 'truncated': False} for address in urls],
        })

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read public captures', ToolRiskLevel.LOW,
                               ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
                               input_schema={'type': 'object'}), read)

    class Model:
        steps = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'research_effort': 'focused', 'required_outcomes': [
                        {'id': 'records', 'kind': 'fact', 'description': 'Cartes anciennes dans les archives'},
                        *([{'id': 'prints', 'kind': 'fact', 'description': 'Origine des estampes'}] if mode == 'batch' else []),
                        *([] if mode == 'facts-only' else [{'id': 'source', 'kind': 'source_link', 'description': 'Page consultée'}]),
                        *([{'id': 'count', 'kind': 'fact', 'description': 'Nombre de cartes'}] if mode == 'partial' else []),
                    ]})
            if self.steps == 2:
                return call('browser_read_pages', {'pages': [{'url': address, 'read_kind': 'text'} for address in urls]})
            assert self.steps == 3
            blocks = [block.get('text', '') for message in options['messages'] for block in message['content']]
            self.seen = [tool['name'] for tool in options['tools']]
            [tool] = [t for t in options['tools'] if t['name'] == 'present_research_answer']
            props = tool['input_schema']['properties']
            assert set(props) == ({'sections', 'link_refs'} if mode == 'batch' else {'sections'})
            packet = next(block for block in blocks if block.startswith('Retained native document evidence'))
            documents = [doc for view in json.loads(packet.splitlines()[-2]) for doc in view.get('documents', ())]
            refs = [window['evidence_ref'] for doc in documents for window in doc['text_windows']
                    if fact in window.get('value', '') and window.get('evidence_ref')]
            fields = tool['input_schema']['$defs']['_CitedSection']['properties']
            assert refs and refs[0] in fields['refs']['items']['enum']
            assert 'source' not in fields['outcomes']['items']['enum']
            assert 'records' in fields['outcomes']['items']['enum']
            sections = [{'text': 'Plus de 1000 cartes.', 'outcomes': ['records'], 'refs': ['E0000000000000000']}]
            if mode != 'excerpt':
                sections.append({'text': authored, 'outcomes': ['records'], 'refs': refs[:1]})
            if mode == 'batch':
                ref = next(w['evidence_ref'] for doc in documents for w in doc['text_windows']
                           if other in w.get('value', '') and w.get('evidence_ref'))
                assert ref in fields['refs']['items']['enum'] and ref != refs[0]
                sections.append({'text': other, 'outcomes': ['prints'], 'refs': [ref]})
                return call('present_research_answer', {'sections': sections, 'link_refs': props['link_refs']['items']['enum']})
            return call('present_research_answer', {'sections': sections})

    model = Model()
    conversation = 'web:cited-document-sections'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        reply = client.post('/api/chat', json={'conversation_id': conversation,
            'text': f"Que conserve la bibliothèque selon {', '.join(urls)} ?" + ('' if mode == 'facts-only' else ' Donne la source.')})
    assert reply.status_code == 200, reply.text
    body = reply.json()['text']
    timings = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.model_timing')
    assert (mode == 'facts-only' or all(address in body for address in urls)) and '1000' not in body and model.steps == 3 and len(reads) == 1, (
        model.seen, [row.get('compact_research_handoff_skip') for row in timings], body)
    assert (fact if mode == 'excerpt' else authored) in body
    [turn] = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
    if mode == 'batch':
        assert other in body
    assert turn['response_fulfilled'] is (mode in {'complete', 'facts-only', 'batch'})


def test_native_listing_answers_across_publishers_without_a_writer(tmp_path, monkeypatch, record_property):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import json
    import threading
    from contextlib import ExitStack

    from fastapi.testclient import TestClient
    from playwright.sync_api import sync_playwright
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_config import nullion_runtime_home
    from tests.e2e.test_web_surface_contracts import _free_port
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    titles = ('Versión 37 publicada', '署名付きの更新情報', 'Changes for the next release')
    article_cards = ''.join(f'<article><header><h2><a href="/story/{i}">{title}</a></h2></header></article>'
                            for i, title in enumerate(titles[1:], 1))
    article_rows = (f'<a href="/story/0"><h1>{titles[0]}</h1>'
                    '<time datetime="2026-01-01">1 Jan</time></a>') + article_cards
    index_rows = ''.join(f'<a href="/update/{i}"><h3>{title}</h3></a>' for i, title in enumerate(titles))
    unstructured_rows = ''.join(
        f'<li><a href="/feature/{i}"><span>Subscriber edition</span><div>{title}</div>'
        f'<p>More background on the story.</p></a></li>' for i, title in enumerate(titles))
    nuisance = ('<nav><h2><a href="/menu">Menu</a></h2></nav>'
                '<h2 hidden><a href="/hidden">Hidden row</a></h2>'
                '<h2><a href="https://other.test/ads">Syndication</a></h2>')

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            if self.path == '/publisher':
                rows = article_rows
            elif self.path == '/archive-index':
                rows = ('<a href="/archive"><h1>Release archive</h1>'
                        '<time datetime="unknown">Unknown</time></a>') + article_cards
            elif self.path == '/features':
                links = ''.join(f'<a href="/navigation/{i}">Navigation {i}</a>' for i in range(210))
                rows = f'<nav>{links}</nav><section><ul>{unstructured_rows}</ul></section>'
            elif self.path == '/catalog':
                items = ''.join(f'<li><a title="Heuristic item label" href="/feature/{i}">{title}</a></li>'
                                for i, title in enumerate(titles))
                wrapped_target = f'http://127.0.0.1:{self.server.server_port}/feature/rewritten'
                wrapped = f'<li><a href="/redirect/click?url={wrapped_target}">Redirect item label</a></li>'
                rows = f'<section><h1>Publications</h1><ul>{items}{wrapped}</ul></section>'
            elif self.path == '/short-headings':
                choices = ''.join(f'<a href="/choice/{i}">Other link {i}</a>' for i in range(70))
                rows = choices + ''.join(f'<article><a href="/short/{i}">'
                    f'<h2 style="display:inline">{title}</h2><span> — 1 January</span></a></article>'
                    for i, title in enumerate(('AI', '速報')))
            elif self.path == '/empty':
                rows = '<p>No items yet</p>'
            else:
                rows = (f'<section id="post-list" style="opacity:0">{index_rows}</section>'
                        '<script>setTimeout(() => {document.querySelector("#post-list").style.opacity = 1}, '
                        '650)</script>')
            self.wfile.write(f'<main>{nuisance}{rows}</main>'.encode())

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f'http://127.0.0.1:{server.server_port}'
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    port = _free_port()
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'cdp')
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', f'http://127.0.0.1:{port}')
    monkeypatch.setenv('NULLION_BROWSER_WORKER_PYTHON', sys.executable)
    home = nullion_runtime_home()
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS', 'true')
    policy = BrowserPolicy()
    policy.block_private = False
    registry = ToolRegistry()
    register_browser_tools(registry, policy=policy)

    class Model:
        steps = 0

        def __init__(self, url, count, planned, failure, plain=False):
            self.url = url
            self.count = count
            self.planned = planned
            self.failure = failure
            self.plain = plain
            self.select_calls = 0

        error = None

        def create(self, **kwargs):
            try:
                return self.respond(**kwargs)
            except TimeoutError:
                raise
            except Exception as error:
                if self.error is None:
                    self.error = error
                raise

        def respond(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if not kwargs.get('tools'):
                return text('{}')
            self.steps += 1
            names = [tool['name'] for tool in kwargs['tools']]
            if 'select_listing_rows' in names:
                self.select_calls += 1
                if not self.plain:
                    assert names == ['select_listing_rows'] and len(kwargs['messages']) == 1
                    assert kwargs['max_tokens'] == 384 and kwargs['timeout'] <= 12.0
                else:
                    assert 'present_research_answer' in names and len(kwargs['messages']) > 1
                packet = next(line for line in kwargs['messages'][-1]['content'][0]['text'].splitlines()
                              if line.startswith('[['))
                rows = json.loads(packet)
                assert not any(word in packet for word in (
                    'Hidden row', 'Syndication', '/feature/', 'Heuristic item label', 'Redirect item label'))
                ids = [choice for choice, _, label in rows if label in titles]
                if self.failure in {'duplicate', 'plain_duplicate'}:
                    ids = [ids[0], ids[0]]
                if self.failure == 'plain_short':
                    ids = ids[:2]
                if self.failure == 'plain_bad':
                    ids = [999]
                if self.failure == 'provider':
                    raise TimeoutError('fixture transport timeout')
                if self.failure == 'plain_mixed':
                    doc = _captured_document(kwargs, self.url)
                    label = next(link for link in doc['links'] if titles[0] in link.get('label', ''))
                    answer = call('present_research_answer', {
                        'answer': f'The captured index mentions {titles[0]}. {self.url}',
                        'outcome_updates': [
                            {'id': 'titles', 'status': 'verified', 'evidence': [
                                {'evidence_ref': label['label_evidence_ref'], 'quote': titles[0]}]},
                            {'id': 'source', 'status': 'verified', 'evidence': [
                                {'evidence_ref': doc['opened_source_evidence_ref']}]},
                        ]})
                    answer['content'].extend(call('select_listing_rows', {
                        'ids': [999], 'requested_count': None})['content'])
                    return answer
                requested = 3 if self.failure in {'plain_short', 'plain_duplicate'} else None
                return call('select_listing_rows', {'ids': ids, **({'requested_count': requested} if self.plain else {})})
            if self.steps == 1:
                links = ([{'id': f'link_{i}', 'kind': 'listed_link', 'description': f'Item URL {i}'}
                          for i in range(self.count)] if self.planned else
                         [{'id': 'links', 'kind': 'listed_link', 'description': 'Item links from the listing.'}])
                outcomes = [{'id': 'titles', 'kind': 'fact', 'description': 'Visible linked titles.'}]
                outcomes.extend([{'id': 'source', 'kind': 'source_link', 'description': 'Captured homepage.'}]
                                if self.plain else links)
                scope = call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'research_effort': 'focused',
                    **({'listing_snapshot': {'url': self.url, 'max_items': self.count}} if self.planned or self.plain else {}),
                    'required_outcomes': outcomes})
                if self.plain:
                    page = {'url': self.url}
                    if self.failure != 'plain_items':
                        page['read_kind'] = 'text'
                    read = call('browser_read_pages', {'pages': [page]})
                    scope['content'].extend(read['content'])
                return scope
            if self.steps == 2:
                return call('browser_read_pages', {'pages': [
                    {'url': self.url, 'read_kind': 'listing', 'max_items': self.count, 'listing_outcome_ids': ['titles', 'links']}]})
            # Simulate the previously expensive third call.
            time.sleep(1.75)
            return text('Writer fallback')

    elapsed = []
    browser_resources = ExitStack()
    try:
        playwright = browser_resources.enter_context(sync_playwright())
        context = playwright.chromium.launch_persistent_context(str(tmp_path / 'listing-profile'),
            headless=True, channel='chromium', args=[f'--remote-debugging-port={port}'],
            ignore_default_args=['--disable-extensions'])
        browser_resources.callback(context.close)
        for index, (request, path, target, count, failure, expected) in enumerate((
            ('¿Cuáles son los tres títulos del índice?', '/publisher', '/story/', 3, None, 3),
            ('更新一覧を三つ教えてください。', '/releases', '/update/', 3, None, 3),
            ('更新一覧を五つ教えてください。', '/releases', '/update/', 5, None, 3),
            ('Cinco títulos recientes del índice.', '/releases', '/update/', 5, 'provider', 3),
            ('Tres publicaciones recientes del índice.', '/archive-index', '/story/', 3, None, 2),
            ('أحدث ثلاثة عناوين', '/features', '/feature/', 3, None, 3),
            ('ما أحدث العناوين؟', '/features', '/feature/', 3, 'plain', 3),
            ('最近の見出しを教えてください。', '/catalog', '/feature/', 3, 'plain_items', 3),
            ('¿Menciona el índice la versión 37?', '/features', '/feature/', 3, 'plain_mixed', 3),
            ('更新一覧を三つ教えてください。', '/features', '/feature/', 3, 'duplicate', 1),
            ('三つください。', '/features', '/feature/', 3, 'plain_short', 2),
            ('Trois titres.', '/features', '/feature/', 3, 'plain_duplicate', 1),
            ('أحدث ثلاثة عناوين', '/features', '/feature/', 3, 'plain_bad', 0),
            ('¿Cuáles son los tres últimos títulos?', '/features', '/feature/', 3, 'provider', 0),
            ('更新一覧を三つ教えてください。', '/short-headings', '/short/', 3, 'provider', 2),
            ('ما أحدث ثلاثة عناوين؟', '/empty', '/feature/', 3, None, 0),
        )):
            url = base + path
            plain = (failure or '').startswith('plain')
            planned = not plain and path in {'/publisher', '/features', '/short-headings', '/empty'}
            model = Model(url, count, planned, failure, plain=plain)
            conversation = f'web:listing-snapshot:{index}'
            model.conversation = conversation
            with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
                started = time.monotonic()
                response = client.post('/api/chat', json={'text': f'{request} {url}', 'conversation_id': conversation})
                seconds = time.monotonic() - started
            if model.error:
                raise model.error
            assert response.status_code == 200, response.text
            visible = response.json()['text']
            turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
            reads = [row for row in turn['tool_results'] if row['tool_name'] == 'browser_read_pages']
            assert len(reads) == 1 and reads[0]['status'] == 'completed', reads
            selection = path in {'/archive-index', '/features', '/catalog', '/short-headings'} or count == 5
            assert model.steps == (1 if planned or plain else 2) + selection, (model.steps, visible)
            assert model.select_calls == selection
            assert all(r['tool_name'] != 'select_listing_rows' for r in turn['tool_results'])
            if failure in {'plain_short', 'plain_duplicate'}:
                assert f'{expected} of 3' in visible, visible
            if plain:
                timings = runtime.store.list_recent_conversation_events(
                    conversation, event_type="conversation.model_timing")
                assert any("select_listing_rows" in timing.get("tool_definition_chars", {}) for timing in timings)
                for timing in timings:
                    assert set(timing["tool_names"]) == set(timing["tool_definition_chars"])
                    assert timing["tool_count"] == len(timing["tool_names"])
            if failure == 'plain_items':
                page, = reads[0]['output']['pages']
                assert page['read_kind'] == 'items' and page['atomic_item_capture'] is True
            assert turn['response_fulfilled'] is (expected == count), (turn['response_fulfilled'], visible)
            if failure == 'plain_mixed':
                assert titles[0] in visible and url in visible and 'I haven’t opened' not in visible
                continue
            assert visible.count('I haven’t opened') == 1 and url in visible
            expected_titles = ('AI', '速報') if path == '/short-headings' else titles
            assert sum(f'[{title}]({base}{target}{i})' in visible
                       for i, title in enumerate(expected_titles)) == expected, visible
            assert all(value not in visible for value in ('/menu', '/hidden', 'other.test', 'Subscriber edition'))
            if expected:
                assert seconds < 3, (path, seconds)
                elapsed.append(seconds)
        record_property('elapsed_seconds', elapsed)
        assert statistics.mean(elapsed) < 2.2, elapsed
    finally:
        registry.run_cleanup_hooks()
        browser_resources.close()
        server.shutdown()
        server.server_close()


@pytest.mark.parametrize("mode", [
    "recover", "failed", "fragment", "left-one",
    "complete", "unowned", "listed-proof", "wrong-proof", "rendered", "model-limit", "redirect-first",
])
def test_related_research_reads_only_selected_listing_destinations(tmp_path, monkeypatch, mode, record_property):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    origin = "https://gallery.test/index"
    first, second = "https://gallery.test/first", "https://gallery.test/second"
    if mode == "fragment":
        origin, first, second = (f"https://gallery.test/catalog#/{fragment}" for fragment in ("index", "first", "second"))
    if mode == "left-one":
        monkeypatch.setenv("NULLION_RESEARCH_TOOL_CALLS", "2")
    other, unknown = "https://gallery.test/other", "https://unknown.test/page"
    redirected_candidate = "https://previous.test/exhibition"
    redirected = mode == "redirect-first"
    observed = "木曜日と金曜日の午後4時に開館します。"
    listing_text = "候補はこれらの展示です。" * 500
    calls = []
    destination_batch = {
        "left-one": [second],
        "listed-proof": [first, second],
    }.get(mode, [second, first])
    registry = ToolRegistry()

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        calls.append((invocation.invocation_id, urls))
        if urls == [redirected_candidate] and redirected:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                "result_kind": "browser_page_collection", "completed_pages": 0,
                "pages": [{"status": "failed", "read_kind": "detail", "requested_url": redirected_candidate,
                           "page_url": "https://previous.test/", "failure_reason": "expected_detail_heading_missing"}],
            }, error="The requested pages could not be read")
        if urls == [origin]:
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection",
                "pages": [{"status": "completed", "read_kind": "text", "page_url": origin}],
                "documents": [{"url": origin, "text": listing_text,
                               "links": [{"url": url, "text": url.rsplit("/", 1)[-1]}
                                         for url in (first, second, other)]}],
            })
        assert urls == destination_batch
        assert invocation.arguments["independent_pages"] is True
        if mode == "failed":
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed",
                              {"reason": "source_timeout"}, error="Fixture destination unavailable")
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url} for url in urls],
            "documents": [{"url": url, "text": observed} for url in urls],
        })

    registry.register(ToolSpec("browser_read_pages", "Fixture reader", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",),
        independent_batch=("pages", "independent_pages"), input_schema={"type": "object"}), read)

    class Orchestrator(AgentOrchestrator):
        def run_turn(self, **kwargs):
            kwargs["tool_flow_context"] = {**(kwargs.get("tool_flow_context") or {}),
                                           "related_observation_scope_deferred": True}
            if mode == "model-limit":
                kwargs["tool_flow_context"]["execution_model_call_budget"] = {"limit": 5, "baseline": 0}
            return super().run_turn(**kwargs)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {
                    "capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [
                        {"id": "hours", "kind": "fact", "description": "展示の営業時間"},
                        *([{"id": "source", "kind": "source_link", "description": "展示の出典"}]
                          if mode in {"listed-proof", "wrong-proof"} else []),
                        *([{"id": "index_link", "kind": "listed_link", "description": "一覧の項目"}]
                          if mode == "rendered" else []),
                    ],
                })
            if self.steps == 2:
                if redirected:
                    return call("browser_read_pages", {"pages": [{"url": redirected_candidate, "read_kind": "detail"}]})
                return call("browser_read_pages", {"pages": [{"url": origin, "read_kind": "text"}]})
            if redirected:
                if self.steps == 3:
                    return call("browser_read_pages", {"pages": [{"url": origin, "read_kind": "text"}]})
                if self.steps == 4:
                    messages = str(kwargs["messages"])
                    assert "Current outcomes and selected conversation context" in messages
                    assert "failed_pages" in messages and redirected_candidate in messages and second in messages
                    return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"}
                        for url in (second, first)], "independent_pages": True})
                assert self.steps == 5 and len(calls) == 3
                return call("present_research_answer", {"answer": f"{observed} {second} {first}", "outcome_updates": [
                    {"id": "hours", "status": "verified", "evidence": [
                        capture_proof(_captured_document(kwargs, second), observed)]}]})
            if self.steps in (3, 4):
                return call("inspect_retained_evidence", {"requests": [{
                    "invocation_id": calls[0][0], "json_pointer": "/documents/0/text",
                    "offset": (self.steps - 3) * 500, "length": 150,
                }]})
            if self.steps == 5:
                assert "browser_read_pages" in {tool["name"] for tool in kwargs["tools"]}
                assert "inspect_retained_evidence" not in {tool["name"] for tool in kwargs["tools"]}
            if mode == "complete":
                return call("present_research_answer", {"answer": f"一覧の内容を確認しました。 {origin}",
                    "outcome_updates": [{"id": "hours", "status": "verified", "evidence": [
                        {"evidence_ref": _captured_document(kwargs, origin)["text_windows"][0]["evidence_ref"]}]}]})
            if mode in {"recover", "listed-proof", "fragment", "left-one"} and len(calls) == 2:
                updates = [{"id": "hours", "status": "verified", "evidence": [
                    capture_proof(_captured_document(kwargs, url), observed) for url in destination_batch]}]
                if mode == "listed-proof":
                    updates.append({"id": "source", "status": "verified", "evidence": [
                        {"evidence_ref": _captured_document(kwargs, first)["opened_source_evidence_ref"]}]})
                return call("present_research_answer", {
                    "answer": f"{observed} " + " ".join(destination_batch), "outcome_updates": updates})
            candidates = {"rendered": "", "unowned": unknown}.get(mode, f"{second} {first} {unknown}")
            updates = []
            if mode in {"listed-proof", "wrong-proof", "rendered"}:
                update_id = "index_link" if mode == "rendered" else "source"
                listed = next(link for link in _captured_document(kwargs, origin)["links"] if link["url"] == first)
                updates.append({"id": update_id, "status": "verified", "evidence": [{
                    "evidence_ref": "E0000000000000000" if mode == "wrong-proof" else listed["evidence_ref"]}]})
            return call("present_research_answer", {"answer": f"候補を確認しました。 {candidates}", "outcome_updates": updates})

    model = Model()
    conversation = f"web:listing-destination-{mode}"
    with TestClient(create_app(runtime, Orchestrator(model_client=model), registry)) as client:
        began = time.monotonic()
        response = client.post("/api/chat", json={"text": "ほかの展示の営業時間も調べてください。", "conversation_id": conversation})
        elapsed = time.monotonic() - began
    assert response.status_code == 200, response.text
    # One sentence says that links the model only names were not opened. Nullion does not open them itself.
    named_only = mode in {"recover", "failed", "fragment", "left-one"}
    recovered = mode in {"listed-proof", "redirect-first"}
    expected_reads = [[origin], destination_batch] if recovered else [[origin]]
    if redirected:
        expected_reads.insert(0, [redirected_candidate])
    assert [urls for _, urls in calls] == expected_reads, (
        response.json()["text"], model.steps,
        [(row.get("iteration"), row.get("compact_research_handoff_skip"), row.get("compact_research_projection"))
         for row in runtime.store.list_recent_conversation_events(
             conversation, event_type="conversation.model_timing")],
    )
    turn = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
    assert turn["response_fulfilled"] is (recovered or mode == "complete"), response.json()
    if recovered:
        assert model.steps == (5 if redirected else 6)
        assert observed in response.json()["text"]
        assert all(url in response.json()["text"] for url in destination_batch)
    if named_only:
        assert all(f"]({url})" in response.json()["text"] for url in (first, second)), response.json()
        assert response.json()["text"].count("I haven’t opened the linked pages.") == 1, response.json()
        assert observed not in response.json()["text"]
    assert unknown not in response.json()["text"]
    record_property("related_listing_recovery_seconds", elapsed)
    assert elapsed < 1.6


def test_briefing_reuses_empty_reads_and_keeps_listing_evidence(tmp_path, monkeypatch, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import browser_use_adapter, public_page_reads
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import execute_page_batch, read_pages, reusable_text_pages
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    listings = ("https://public.test/north", "https://public.test/south")
    destinations = tuple(f"{url}/story" for url in listings)
    headlines = ("開館情報が更新されました", "افتتاح المعرض الأسبوع المقبل")
    navigations, results = [], []

    class Backend:
        urls = {}

        async def browser_task_connection(self, session):
            return ('http://127.0.0.1:9222', True)

        async def navigate(self, session, url):
            if url in navigations:
                await asyncio.sleep(.75)
            navigations.append(url)
            self.urls[session] = url

        async def run_js(self, session, script):
            url = self.urls[session]
            if script == '() => location.href':
                return url
            return {"url": url, "text": "", "links": [], "link_coverage": {"scope_found": True}}

        async def close_session(self, session):
            self.urls.pop(session, None)

    owner = BrowserTools(backend=Backend(), pool=BrowserSessionPool(), policy=BrowserPolicy())

    async def run_browser_worker(endpoint, policy, batch, *, principal_id, listing_model=None, **kwargs):
        return await execute_page_batch(owner._backend, policy, batch, **kwargs)

    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: "test-browser-worker")
    monkeypatch.setattr(public_page_reads, "run_page_read_worker", run_browser_worker)

    def read(invocation):
        if invocation.arguments["pages"][0]["read_kind"] == "items":
            listing = ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
                "result_kind": "browser_page_collection",
                "pages": [{"status": "completed", "read_kind": "items", "atomic_item_capture": True,
                           "page_url": url} for url in listings],
                "items": [{"source_page_url": url, "url": child, "title": title,
                           "compact_text": f"{title} · {'a' * 2400}"}
                          for url, child, title in zip(listings, destinations, headlines, strict=True)],
            })
            results.append(listing)
        else:
            results.append(read_pages(owner, invocation))
        return results[-1]

    registry = ToolRegistry()
    registry.register(ToolSpec(
        "browser_read_pages", "Read the selected public pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 30, capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        same_request_read_cache=True, read_batch_reuse=lambda invocation, receipts: reusable_text_pages(owner, invocation, receipts),
        input_schema={"type": "object"}), read)

    class Model:
        steps = 0

        error = None

        def create(self, **kwargs):
            try:
                return self.respond(**kwargs)
            except Exception as error:
                if self.error is None:
                    self.error = error
                raise

        def respond(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=False):
                return reply
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "required_outcomes": [
                        {"id": "headlines", "description": "掲載された見出し"},
                        {"id": "source", "description": "配信元", "kind": "source_link"},
                    ]})
            if self.steps == 2:
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "items"} for url in listings],
                    "independent_pages": True})
            if self.steps in (3, 4):
                reply = call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text",
                    "max_text_chars": 18000 if self.steps == 3 else 20000} for url in destinations],
                    "independent_pages": True})
                reply["content"][0]["id"] += str(self.steps)
                return reply
            assert self.steps == 5
            assert any(t['name'] == 'present_research_answer' for t in kwargs['tools']), (
                [t['name'] for t in kwargs['tools']], [r.output.get('reused_pages') for r in results],
                [b.get('text', '')[:50] for m in kwargs['messages'] for b in m['content']])
            packet = _native_packet(kwargs)
            rows = next(entry["listing_headlines"] for entry in packet if "listing_headlines" in entry)
            assert [row["title"] for row in rows] == list(headlines)
            failures = next(json.loads(part["text"].splitlines()[-2])["failed_pages"]
                            for message in kwargs["messages"] for part in message["content"]
                            if '"failed_pages":' in part.get("text", ""))
            assert sorted(row["requested_url"] for row in failures) == sorted(destinations)
            assert all(row["failure_reason"] == "source_empty" for row in failures)
            inventory_message = next(part["text"] for message in kwargs["messages"] for part in message["content"]
                                     if isinstance(part, dict) and part.get("text", "").startswith("Citation inventory ("))
            inventory = json.loads(inventory_message.splitlines()[2])
            source_refs = [key for key, row in inventory.items() if row["kind"] == "source_link"]
            assert {inventory[key]["url"] for key in source_refs} == set(listings)
            return call("present_research_answer", {"answer": "\n".join(headlines), "proofs": [
                {"outcomes": ["headlines"], "refs": [row["title_evidence_ref"] for row in rows]},
                {"outcomes": ["source"], "refs": source_refs},
            ]})

    model = Model()
    conversation = "web:atomic-listing-briefing"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"text": "最近の動きを教えてください。", "conversation_id": conversation})
        elapsed = time.monotonic() - started
    if model.error:
        raise model.error
    assert response.status_code == 200, response.text
    assert all(title in response.json()["text"] for title in headlines)
    assert all(url in response.json()["text"] for url in listings)
    assert all(url not in response.json()["text"] for url in destinations)
    assert navigations == list(destinations)
    assert model.steps == 5 and elapsed < 1.3
    assert results[-1].output["reused_pages"] == 2
    turn = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
    assert turn["response_fulfilled"] is True
    record_property("briefing_seconds", elapsed)


@pytest.mark.parametrize("mode", ["read", "recover_detail", "interrupted", "late_discovery", "blocked_only",
                                  "first_search_batch", "search_handoff", "handoff_blocked", "exhausted", "exhausted_with_fact",
                                  "iteration_limit", "iteration_with_draft", "mixed_citation", "cached_destination",
                                  "cached_destination_rejected"])
def test_scoped_destination_batch_resolves_multiple_link_outcomes(tmp_path, monkeypatch, mode, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    exhausted_with_fact = mode == "exhausted_with_fact"
    iteration_limit = mode == "iteration_limit"
    iteration_with_draft = mode == "iteration_with_draft"
    mixed_citation = mode == "mixed_citation"
    cached_destination_rejected = mode == "cached_destination_rejected"
    cached_destination = mode == "cached_destination" or cached_destination_rejected
    exhausted = mode in {"exhausted", "exhausted_with_fact"} or iteration_limit
    if iteration_limit or iteration_with_draft:
        limit = "4" if iteration_with_draft else "2"
        monkeypatch.setenv("NULLION_AGENT_TURN_MAX_ITERATIONS", limit)
        monkeypatch.setenv("NULLION_BROWSER_AGENT_TURN_MAX_ITERATIONS", limit)
    elif exhausted:
        # After scope selection allow exactly one source read and the reserved writing attempt.
        monkeypatch.setenv("NULLION_RESEARCH_MODEL_CALLS", "2")
    handoff = mode in {"search_handoff", "handoff_blocked"}
    first_search_batch = mode == "first_search_batch"
    handoff_blocked = mode == "handoff_blocked"
    late = mode == "late_discovery" or first_search_batch or handoff or exhausted
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if late else "off")
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    detail_failed = mode == "recover_detail"
    interrupted = mode == "interrupted"
    blocked_only = mode in {"blocked_only", "handoff_blocked"} or cached_destination_rejected
    index = "https://sources.test/index"
    direct = "https://sources.test/entry"
    media = "https://media.test/entry"
    irrelevant = "https://sources.test/unselected"
    unknown = "https://outside.test/unseen"
    fact = "La exposición abre el 12 de abril."
    draft_detail = "Puedes organizar la visita para esa fecha."
    native_fact = fact + (" Información histórica de los horarios." * 30 if interrupted else "")
    fabricated = "La entrada cuesta 70 euros."
    price = "La entrada cuesta 12 euros."
    if exhausted_with_fact:
        native_fact += "\nMEDIA:/tmp/receipt.pdf"
    elif mixed_citation:
        native_fact += f" {price}"
    local = "http://127.0.0.1/hidden"
    reads = []
    registry = ToolRegistry()
    if late:
        from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
        from nullion.tools import register_search_plugin

        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            "public-destination-fixture", GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
            PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
        monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
        monkeypatch.setenv("NULLION_PROVIDER_BINDINGS", "search_plugin=brave_search_provider")
        monkeypatch.setenv("NULLION_BRAVE_SEARCH_API_KEY", "fixture-key")

        def search(query, _limit):
            if exhausted:
                return [{"url": index, "title": "Programa público", "snippet": fact}]
            if query == "antiguo":
                urls = [index, *(f"https://sources.test/archive-{number}" for number in range(32))]
            else:
                urls = [local] if handoff_blocked else [direct, media]
            return [{"url": url, "title": f"Exposición {number}", "snippet": fact} for number, url in enumerate(urls)]

        monkeypatch.setattr("nullion.providers.resolve_plugin_provider_kwargs", lambda **_: {"web_searcher": search})
        register_search_plugin(registry, web_searcher=search)

    def read(invocation):
        pages = invocation.arguments["pages"]
        reads.append((invocation.invocation_id, pages))
        reused = cached_destination and len(reads) > 1 and all(page["url"] == index for page in pages)
        documents = []
        page_rows = []
        for request in pages:
            url = request["url"]
            if (interrupted or iteration_with_draft) and url not in {index, local}:
                page_rows.append({"status": "failed", "requested_url": url,
                    "read_kind": "text", "failure_reason": "source_timeout"})
                continue
            if request["read_kind"] == "detail":
                page_rows.append({"status": "failed", "requested_url": url, "page_url": url,
                    "read_kind": "detail", "failure_reason": "ambiguous_detail_scope"})
                continue
            page_rows.append({"status": "completed", "page_url": url, "read_kind": "text"})
            documents.append({"url": url, "text": native_fact if url == index else f"Exposición: {url}",
                "links": [{"url": value, "text": f"Fuente {number}"}
                          for number, value in enumerate((direct, media, irrelevant, local), 1)] if url == index and not late else []})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "pages": page_rows, "documents": documents,
            "completed_pages": len(documents),
            **({"reused_pages": len(pages)} if reused else {}),
        }, response_requirements={"_native_reused_observation": {"same_request": True,
            "external_read_executed": False}} if reused else {})

    registry.register(ToolSpec("browser_read_pages", "Read independent pages", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",),
        independent_batch=("pages", "independent_pages"), input_schema={"type": "object"}), read)
    runtime.active_tool_registry = registry

    class Model:
        steps = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=False):
                return reply
            self.steps += 1
            if self.steps == 1:
                scope_tool = next(tool for tool in options["tools"] if tool["name"] == "request_tool_scope")
                kinds = scope_tool["input_schema"]["properties"]["required_outcomes"]["items"]["properties"]["kind"]["enum"]
                assert "source_checks" not in kinds
                return call("request_tool_scope", {"capabilities": ["web"],
                    "tool_names": ["browser_read_pages", "web_search"] if late else ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"],
                    **({"initial_public_search": ["antiguo", *([] if exhausted else ["páginas oficiales"]),
                        *(["vídeo y página oficial"] if handoff else [])], "research_effort": "standard"} if late else {}),
                    "required_outcomes": [
                        {"id": "hours", "description": "Apertura"},
                        {"id": "title", "description": "Página oficial", "kind": "source_link"},
                        {"id": "media", "description": "Vídeo oficial", "kind": "source_link"},
                        *([{"id": "price", "description": "Precio de la entrada"}]
                          if exhausted_with_fact or mixed_citation else []),
                        *([{"id": "coverage", "description": "Cobertura de fuentes", "kind": "source_checks"}]
                          if late else []),
                        *([{"id": "previous", "kind": "source_link", "description": "Fuente previa"}]
                          if interrupted else []),
                    ]})
            if late:
                assert self.steps == 2
                assert {tool['name'] for tool in options['tools']} == {'present_research_answer'}
                page = _captured_document(options, index)
                evidence = [capture_proof(page, fact)] if not exhausted or exhausted_with_fact else []
                updates = [{"id": "hours", "status": "verified", "evidence": evidence}] if evidence else []
                if exhausted:
                    findings = [{"text": fabricated, "evidence": evidence}] if evidence else []
                    return call("present_research_answer", {"answer": "La consulta sigue pendiente.",
                        "outcome_updates": updates, "findings": findings})
                if not handoff_blocked:
                    updates.extend({"id": key, "status": "verified", "evidence": [
                        {"evidence_ref": _captured_document(options, url)["opened_source_evidence_ref"]}]}
                        for key, url in (("title", direct), ("media", media)))
                return call("present_research_answer", {"answer": fact if handoff_blocked else f"{fact} {direct} {media}",
                    "outcome_updates": updates})
            if self.steps == 2 or (detail_failed and self.steps == 3):
                seed = call("browser_read_pages", {"pages": [{
                    "url": index if self.steps == 2 else media,
                    "read_kind": "text" if self.steps == 2 else "detail",
                }, *([{"url": local, "read_kind": "text"}] if interrupted else [])],
                    "independent_pages": interrupted})
                seed["content"][0]["id"] += str(self.steps)
                return seed
            if cached_destination and self.steps in {3, 4}:
                replay = call("browser_read_pages", {"pages": [{"url": index, "read_kind": "text"}]})
                replay["content"][0]["id"] = f"cached-destination-{self.steps}"
                return replay
            if mixed_citation and self.steps == 3:
                page = _captured_document(options, index)
                return call("present_research_answer", {"answer": f"{fact} {direct} {media}",
                    "outcome_updates": [
                        {"id": "price", "status": "verified", "evidence": [
                            {**capture_proof(page, fact), "quote": fabricated}]},
                        *({"id": key, "status": "verified", "evidence": [
                            {"evidence_ref": next(row["evidence_ref"] for row in page["links"] if row["url"] == url)}]}
                          for key, url in (("title", direct), ("media", media))),
                    ]})
            if self.steps == 3 + detail_failed + 2 * cached_destination:
                if cached_destination:
                    assert {tool["name"] for tool in options["tools"]} == {"present_research_answer"}
                if mode == "read":
                    publish = next(t for t in options["tools"] if t["name"] == "present_research_answer")
                    assert "destination_checks" not in publish["input_schema"]["properties"]
                # Replay a legacy draft even though new writers cannot request navigation.
                proposed = ([{"outcome": "media", "url": local}] if blocked_only else
                    [{"outcome": "title", "url": direct}, {"outcome": "media", "url": media},
                     {"outcome": "media", "url": unknown}, {"outcome": "hours", "url": irrelevant},
                     {"outcome": "media", "url": local}])
                if cached_destination_rejected:
                    proposed.append({"outcome": "title", "url": index})
                draft = f"{fact} {draft_detail}" if iteration_with_draft else fact
                page = _captured_document(options, index)
                return call("present_research_answer", {"answer": f"{draft} {local}" if blocked_only else draft,
                    "outcome_updates": [{"id": "hours", "status": "verified", "evidence": [capture_proof(page, fact)]},
                        *([{"id": "previous", "status": "pending"}] if interrupted else [])],
                    "destination_checks": proposed})
            if interrupted or blocked_only:
                raise TimeoutError("Writer interruption after the destination batch")
            if iteration_with_draft:
                return call("browser_read_pages", {"pages": [{"url": irrelevant, "read_kind": "text"}]})
            updates = [{"id": key, "status": "verified", "evidence": [
                {"evidence_ref": _captured_document(options, url)["opened_source_evidence_ref"]}]}
                for key, url in (("title", direct), ("media", media))]
            if mixed_citation:
                assert not any(part.get("text", "").startswith("Citation correction data")
                               for message in options["messages"] for part in message["content"])
                page = _captured_document(options, index)
                updates.extend({"id": key, "status": "verified", "evidence": [capture_proof(page, value)]}
                               for key, value in (("hours", fact), ("price", price)))
                return call("present_research_answer", {"answer": f"{fact} {price} {direct} {media}",
                    "outcome_updates": updates})
            final = call("present_research_answer", {"answer": f"{fact} [Página oficial]({direct}) [Vídeo]({media})",
                "outcome_updates": updates})
            final["content"][0]["id"] = "publish-destinations"
            return final

    conversation = "web:scoped-destination-batch"
    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"conversation_id": conversation,
            "text": "¿Cuándo abre la exposición? Incluye el enlace oficial y el vídeo."})
    elapsed = time.monotonic() - started
    record_property("destination_batch_seconds", elapsed)
    assert response.status_code == 200, response.text
    reply = response.json()["text"]
    if exhausted:
        assert response.json()["type"] == "message" and not response.json().get("approval_id")
        assert index in reply and "Página oficial" in reply
        if exhausted_with_fact:
            assert fact in reply and "Precio de la entrada" in reply
            assert reply.count(fact) == 1
            assert fabricated not in reply and "MEDIA:" not in reply
            assert not response.json().get("artifacts")
        else:
            assert "Sources checked" in reply and "Programa público" in reply and fact not in reply
        assert len(reads) == 1 and model.steps == 2
        turn = next(row for row in runtime.store.list_conversation_events(conversation)
                    if row["event_type"] == "conversation.chat_turn")
        assert turn["response_fulfilled"] is False
        return
    assert fact in reply
    if interrupted or blocked_only or iteration_with_draft:
        assert "Página oficial" in reply and "Vídeo oficial" in reply
        assert direct not in reply and media not in reply and local not in reply
        if iteration_with_draft:
            assert response.json()["type"] == "message" and not response.json().get("approval_id")
            assert draft_detail in reply and model.steps == 4
    else:
        assert direct in reply and media in reply
        assert elapsed < 3, elapsed
        assert model.steps == (2 if late else 4 + detail_failed + 2 * cached_destination)
    if blocked_only:
        assert local not in reply
        assert len(reads) == (3 if cached_destination_rejected else 1)
        if cached_destination_rejected:
            assert model.steps == 5
        assert all(page["url"] != local for _, pages in reads for page in pages)
    elif late:
        assert len(reads) == 1
        assert {index, direct, media} <= {page['url'] for page in reads[0][1]}
    else:
        assert reads[1 if iteration_with_draft else -1][1] == [
            {"url": direct, "read_kind": "text"}, {"url": media, "read_kind": "text"}]
        assert len(reads) == 2 + detail_failed + iteration_with_draft + 2 * cached_destination
    events = runtime.store.list_conversation_events(conversation)
    turn = next(row for row in events if row["event_type"] == "conversation.chat_turn")
    assert turn["response_fulfilled"] is (not interrupted and not blocked_only and not iteration_with_draft)
    if late:
        scope = next(row["output"] for row in turn["tool_results"] if row["tool_name"] == "request_tool_scope")
        assert {row["id"] for row in scope["request_outcomes"]["outcomes"]} == {"hours", "title", "media"}
        assert scope["outcome_validation_errors"][0]["id"] == "coverage"
    rejections = [row for row in events if row["event_type"] == "conversation.research_citation_rejected"]
    if mixed_citation:
        assert len(rejections) == 1 and rejections[0]["resolution"] == "scheduled_destination_verification"
        assert price in reply and fabricated not in reply
    else:
        assert not rejections



@pytest.mark.parametrize("heading_based,article", [
    (False, False), (True, False), (False, True)], ids=["fact-terms", "native-page-heading", "article-body"])
def test_destination_batch_hands_the_writer_relevant_passages_with_verified_links(
        tmp_path, monkeypatch, record_property, heading_based, article):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    listings = [f"https://public.test/archive/{number}" for number in range(5)]
    destinations = [f"https://public.test/destination/{number}" for number in range(4)]
    facts = {url: f"La duración confirmada es de {number + 20} minutos."
             for number, url in enumerate(destinations)}
    if heading_based:
        facts = {url: f"2026年11月{number + 20}日–2027年3月25日" for number, url in enumerate(destinations)}
    filler = ("Información general de la institución y enlaces de navegación. " * 140).strip()
    reads = []

    def capture(url, index):
        if article and url in facts:
            navigation = "Duración confirmada en minutos\n" * 45
            return {"url": url, "document_title": f"Fiche {index}", "capture_id": f"p{index}",
                    "atomic_text_capture": True, "publisher_article": True,
                    "text": f"{navigation}\n{filler}\n\n{facts[url]}\n\n{filler}",
                    "section_records": [{"title": "Duración", "detail": facts[url], "page_section": True}]}
        if heading_based and url in facts:
            heading = f"Galerie du Rivage {index}"
            return {"url": url, "document_title": f"{heading} | Musée du Port",
                    **({"primary_heading": heading} if index % 2 else {}),
                    "text": f"{filler[:260]}\n{heading}\n{facts[url]}\n{filler}"}
        return {"url": url, "document_title": f"Fiche {index}",
                "text": f"{filler[:1900]}\n{facts[url]}\n{filler}" if url in facts else filler,
                "links": [{"url": destination, "text": f"Fiche {number}"}
                          for number, destination in enumerate(destinations)] if url in listings else []}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        reads.append(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "completed_pages": len(urls),
            "pages": [{"page_url": url, "status": "completed", "read_kind": "text"} for url in urls],
            "documents": [capture(url, index) for index, url in enumerate(urls)],
        })

    registry = ToolRegistry()
    registry.register(ToolSpec(
        "browser_read_pages", "Read public sources", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema={"type": "object"}), read)

    class Model:
        steps = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=False):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                    "required_tool_names": ["browser_read_pages"], "evidence_policy": "fresh",
                    "required_outcomes": [
                        {"id": "duration", "kind": "fact", "description": "開催期間" if heading_based else
                         "Duración confirmada en minutos"},
                        {"id": "links", "kind": "source_link", "description": "Enlaces oficiales comprobados"},
                    ]})
            if self.steps in (2, 3):
                urls = listings if self.steps == 2 else destinations
                capture = call("browser_read_pages", {"independent_pages": True,
                    "pages": [{"url": url, "read_kind": "text"} for url in urls]})
                capture["content"][0]["id"] += str(self.steps)
                return capture
            assert self.steps == 4
            packet, = [part["text"] for message in options["messages"] for part in message["content"]
                       if part.get("text", "").startswith("Retained native document evidence.")]
            assert len(packet) <= 8700
            rows = {row["source_url"]: row for entry in json.loads(packet.splitlines()[-2])
                    for row in entry.get("documents", [])}
            self.windows = {url: [(window["value"], bool(window.get("evidence_ref")))
                                  for window in row["text_windows"]] for url, row in rows.items()}
            assert set(destinations) <= rows.keys()
            link_refs = [rows[url]["opened_source_evidence_ref"] for url in destinations]
            fact_refs = [next(window["evidence_ref"] for window in rows[url]["text_windows"]
                              if facts[url] in window["value"]) for url in destinations]
            return call("present_research_answer", {
                "answer": "\n".join(f"{facts[url]} [[{link}]]" for url, link in zip(destinations, link_refs, strict=True)),
                "proofs": [{"outcomes": ["duration"], "refs": fact_refs},
                           {"outcomes": ["links"], "refs": link_refs}],
            })

    conversation = "web:destination-passage-handoff"
    model = Model()
    request = "展示会の開催期間と公式ページを比較してください。" if heading_based else (
        "Compara la duración de las cuatro fichas e incluye un enlace oficial para cada una.")
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"conversation_id": conversation, "text": request})
    elapsed = time.monotonic() - started
    record_property("destination_passage_handoff_seconds", elapsed)
    assert elapsed < 5
    assert response.status_code == 200, response.text
    answer = response.json()["text"]
    assert all(fact in answer and url in answer for url, fact in facts.items()), (answer, getattr(model, "windows", None))
    assert reads == [listings, destinations]
    assert model.steps == 4
    events = runtime.store.list_conversation_events(conversation)
    turn = next(event for event in events if event["event_type"] == "conversation.chat_turn")
    assert turn["response_fulfilled"] is True
    assert not any(row["tool_name"] == "inspect_retained_evidence" for row in turn["tool_results"])


@pytest.mark.parametrize('itemized,page_count,explicit,partial,shortlist', [
    (True, 9, False, False, False), (False, 9, False, False, False), (True, 10, False, False, False), (False, 10, False, False, False),
    (True, 11, True, False, False), (True, 11, True, True, False),
    (True, 3, True, False, False),
    (True, 2, 'sequential', False, False),
    (True, 2, 'redirect', False, False),
    (True, 2, 'ranked', False, False),
    (True, 9, False, False, "plain"),
    (True, 3, False, False, "independent"),
    (True, 2, False, False, "unplanned"),
    (True, 2, False, False, "mixed-planned"),
    (True, 2, False, False, "partial-planned"),
    (True, 9, False, False, "directory"),
    (True, 9, False, False, "record-fields"),
    (True, 9, False, False, "browser-plan"),
    (True, 9, False, False, "delegated"),
    (True, 9, False, False, "expand"),
    (True, 9, False, False, "listing"),
    (True, 9, False, False, "interactive"),
    (True, 9, False, False, "prioritize"),
])
def test_fresh_search_hands_candidates_to_native_browser_before_code_mode(
        tmp_path, monkeypatch, itemized, page_count, explicit, partial, shortlist, record_property):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH, PageReadBatch, page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_search_plugin
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    cards = shortlist == "record-fields"
    if cards:
        shortlist = "directory"
    independent = shortlist == "independent"
    if independent:
        shortlist = "plain"
    incomplete = shortlist == "partial-planned"
    mixed_plan = incomplete or shortlist == "mixed-planned"
    if mixed_plan:
        shortlist = "unplanned"
        from nullion.agent_orchestrator import TurnContinuationEvidence
        from nullion.chat_operator import _RevisionContinuationRegistry
        from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence

        provenance = {"parent_turn_id": "earlier", "observed_at": "2026-01-02T00:00:00Z",
                      "original_invocation_id": "old"}
        old_url = "https://reference.test/old"
        parent = ToolResult("prior", "browser_read_pages", "completed", {
            "result_kind": "browser_page_collection",
            "pages": [{"status": "completed", "read_kind": "text", "page_url": old_url}],
            "documents": [{"url": old_url, "text": "過去の展示"}],
        }, response_requirements={"_retained_observation": provenance})
    sequential = explicit == 'sequential'
    monkeypatch.setenv('NULLION_CODE_MODE', 'off' if sequential else 'on')
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "" if shortlist == "unplanned" else "search_plugin")
    monkeypatch.setenv('NULLION_PROVIDER_BINDINGS', 'search_plugin=brave_search_provider')
    monkeypatch.setenv('NULLION_BRAVE_SEARCH_API_KEY', 'local-fixture-key')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        'native-discovery-fixture', GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    titles = ('鏡の向こう', '空を描く')
    dates = ('2026年12月6日 14時', '2026年12月6日 16時')
    urls = ('https://example.test/first', 'https://example.test/second')
    extras = tuple(f'https://example.test/other/{i}' for i in range(page_count - len(urls)))
    if independent:
        urls = ("https://first.org/detail", "https://second.org/detail")
    requested = (*urls, *extras)
    landings = {url: f'https://museum.test/detail/{i}' if explicit == 'redirect' else url
                for i, url in enumerate(requested)}
    extra_titles = tuple(f'展覧会追加 {i}' for i in range(len(extras)))
    extra_dates = tuple(f'開催時刻は{i + 8}時。' for i in range(len(extras)))
    evidence_by_url = dict(zip(requested, zip((*titles, *extra_titles), (*dates, *extra_dates), strict=True), strict=True))
    reads = []
    searches = []
    interactive = shortlist == "interactive"
    prioritize = interactive or shortlist == "prioritize"
    delegated = ("browser_extract_items",) if shortlist == "delegated" else ()
    automatic = not explicit and (not itemized or shortlist in ("plain", "browser-plan", "delegated", "directory", "unplanned"))
    expected_pages = requested[:2] if prioritize or automatic else requested[:3] if shortlist else requested
    if independent:
        expected_pages = requested
    use_listing = shortlist == "listing"
    needs_more = shortlist in {"expand", "listing"}
    follow_up = requested[3:5] if use_listing else requested[3:4]
    links = [{'url': url, 'text': f'{evidence_by_url[url][0]}\n公共の展覧会の会場と入場情報はこちらです。'}
             for url in follow_up]
    directory = shortlist in ("directory", "unplanned")
    if shortlist == "unplanned":
        profile = tmp_path / "browser"
        (profile / "Default").mkdir(parents=True)
        (profile / "Default" / "Preferences").write_text(json.dumps({
            "default_search_provider_data": {"mirrored_template_url_data": {
                "url": "https://engine.test/explore?topic={searchTerms}"}}}))
        monkeypatch.setenv("NULLION_BROWSER_PREFERRED", "brave")
        monkeypatch.setenv("NULLION_BROWSER_USER_DATA_DIR", str(profile))
    origin = "https://museum.test/list"
    expected_batches = int(directory) + (len(expected_pages) + MAX_PAGE_READ_BATCH - 1) // MAX_PAGE_READ_BATCH + needs_more
    expected_model_calls = 2 + interactive + (explicit == "ranked") if explicit or prioritize or automatic else 3 + needs_more
    fallback = shortlist == "unplanned"
    if fallback:
        monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://empty.test/?q={searchTerms} default")
        expected_batches += 1
    if sequential:
        expected_batches = len(requested)
        expected_model_calls += expected_batches - 1
    registry = ToolRegistry()
    outcome = {'id': 'shows', 'description': '二つの展覧会と開催時刻', 'kind': 'fact'}
    if itemized:
        outcome['itemized'] = {'minimum': page_count if explicit else 2, 'fields': [{'id': 'time', 'label': '開催時刻'}]}
        if shortlist:
            outcome['itemized'].update(allow_alternative_items=True, minimum_request_excerpt='二')
            outcome['itemized']['fields'][0].update(qualifies_item=True, request_excerpt='12月6日')
        if incomplete:
            outcome["itemized"]["fields"].append({"id": "place", "label": "会場", "required": True})
        if prioritize:
            outcome['itemized']['fields'].append(
                {'id': 'video', 'label': '公式動画', 'kind': 'source_link', 'required': False})
        if use_listing:
            outcome['itemized']['fields'].extend([
                {'id': 'price', 'label': '入場料', 'role': 'optional_if_available'},
                {'id': 'name', 'label': '公演名', 'presentation': 'item_identity'},
                {'id': 'link', 'label': '案内ページ', 'kind': 'source_link', 'link_authority': 'item_page'},
                {'id': 'official', 'label': '公式ページ', 'kind': 'source_link', 'link_authority': 'publisher'},
            ])
        if explicit:
            outcome['itemized']['one_item_per_explicit_url'] = True
            if page_count == 3:
                outcome['itemized']['item_sources'] = [
                    {'title': '未指定の見出し', 'urls': [requested[0]]}]
            outcome['itemized']['fields'].append({
                'id': 'name', 'label': '出典の題名', 'presentation': 'item_identity',
            })

    def search(query, _limit):
        searches.append(query)
        return [{'url': url, 'title': title, 'snippet': date}
                for title, date, url in zip(titles, dates, urls, strict=True)] + [
                    {'url': url, 'title': f'他の展覧会 {index}', 'snippet': '関連イベント'}
                    for index, url in enumerate(extras)]

    def ranked_body(url):
        prefix = 'Archive record. ' * 60 + 'Record 5521. ' + 'Archive record. ' * 100
        passage = '開催時刻 ' + evidence_by_url[url][1]
        body = prefix + passage + '\n' + 'Ancillary footer. ' * 90
        return dict(text=body, atomic_text_capture=True, truncated=False, text_length=len(body),
                    links=[{'url': 'https://museum.test/auxiliary', 'text': '保存資料'}],
                    research_passage_offsets=[dict(start=len(prefix), end=len(prefix) + len(passage))])

    def read(invocation):
        parsed = PageReadBatch.model_validate(invocation.arguments)
        if fallback and prior_batches and not reads:
            origin_url = parsed.pages[0].url
            assert origin_url.startswith("https://empty.test/?q=")
            reads.append(invocation.invocation_id)
            if incomplete:
                return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
                    "result_kind": "browser_page_collection", "pages": [{"requested_url": origin_url,
                    "read_kind": "text", "status": "failed", "failure_reason": "source_error",
                    "status_code": 429}]}, error="429")
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection',
                'pages': [{'page_url': origin_url, 'requested_url': origin_url, 'status': 'completed', 'read_kind': 'text'}],
                'documents': [{'url': origin_url, 'document_title': subject, 'text': subject,
                    'publisher_collection': True, 'atomic_text_capture': True, 'links': [
                        {'url': 'https://empty.test/ask', 'text': subject, 'listing_content_link': True},
                        *[{'url': u, 'text': f'{subject} https://site{i}.test', 'listing_content_link': True}
                          for i, u in enumerate(redirects)]]}]})
        if fallback and redirects and len(reads) == 1:
            assert {page.url for page in parsed.pages} == set(redirects)
            reads.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
                'result_kind': 'browser_page_collection', 'pages': [
                    {'requested_url': u, 'page_url': u, 'status': 'failed', 'read_kind': 'text',
                     'failure_reason': 'source_scope_missing'} for u in redirects]}, error='Unavailable')
        if directory and len(reads) == prior_batches:
            nonlocal origin
            if shortlist == "unplanned":
                from urllib.parse import unquote_plus
                origin = parsed.pages[0].url
                assert unquote_plus(origin) == "https://engine.test/explore?topic=" + subject
            assert [page.url for page in parsed.pages] == [origin]
            reads.append(invocation.invocation_id)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection',
                'pages': [{'page_url': origin, 'requested_url': origin, 'status': 'completed', 'read_kind': 'text'}],
                'documents': [{'url': origin, 'document_title': subject if fallback else '展覧会',
                    'section_records': ([{'title': titles[0], 'listing_link_indices': [1, 2]},
                                         {'title': titles[1], 'listing_link_indices': [3]}] if cards else []),
                    'publisher_collection': fallback, 'text': '\n'.join(titles),
                    'atomic_text_capture': True, 'links': [
                        {'url': 'https://engine.test/ask' if fallback else 'https://museum.test/archive',
                         'text': '展示記録', 'listing_content_link': True},
                        *[{'url': url, 'text': title, 'listing_content_link': True, 'listing_heading_link': True}
                          for url, title in zip((*urls[:1], 'https://museum.test/extra', *urls[1:]) if cards else urls,
                                                (*titles[:1], titles[0], *titles[1:]) if cards else titles, strict=True)] ]}]})
        start = (len(reads) - int(directory) - prior_batches) * MAX_PAGE_READ_BATCH
        batch_urls = (follow_up if reads and needs_more else expected_pages[start:start + MAX_PAGE_READ_BATCH])
        if sequential:
            batch_urls = requested if not reads else requested[1:]
        assert [page.url for page in parsed.pages] == list(batch_urls)
        if cards:
            assert all(title in (page.research_query or "") for title, page in zip(titles, parsed.pages))
        if directory:
            assert all("開催時刻" in (page.research_query or "") for page in parsed.pages)
        if delegated:
            assert all(page.read_kind == "items" for page in parsed.pages)
        reads.append(invocation.invocation_id)
        # The native batch requested both URLs, but only the first page
        # yielded a capture. The next read should recover just the second.
        page_urls = [page.url for page in parsed.pages]
        failures = []
        if independent:
            failures.append({"requested_url": page_urls.pop(), "status": "failed", "status_code": 403,
                             "failure_reason": "source_error", "read_kind": "text"})
        if sequential and len(reads) == 1:
            page_urls = page_urls[:1]
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'page_url': landings[url], 'requested_url': url, 'status': 'completed', 'read_kind': parsed.pages[0].read_kind} for url in page_urls] + failures,
            'documents': [
                {'url': landings[url], 'document_title': evidence_by_url[url][0], 'text': evidence_by_url[url][1],
                 **({'atomic_text_capture': True, 'links': links,
                     'text': '\n'.join(link['text'] for link in links)} if use_listing and len(reads) == 1
                    and url == requested[0] else {}),
                 **({'atomic_text_capture': True,
                     'text': ('別の展示 開催時刻 未定\n\n' * 180
                              + f'{evidence_by_url[url][0]} 開催時刻 {evidence_by_url[url][1]}'
                              + '\n\n別の展示 開催時刻 未定' * 180)} if cards else {}),
                 **({'document_title': '今月のおすすめ', 'text': '★\n' * 6 + '案内ページへ戻る\n' * 2
                     + f'展覧会 {evidence_by_url[url][0]} 開催時刻 {evidence_by_url[url][1]}'}
                    if independent else {}),
                 **(ranked_body(url) if explicit == 'ranked' else {}),
                 **({'table_text': '名前\t役割\n関係のない人\t制作者',
                     'table_headers': [{'offset': 0, 'columns': ['名前', '役割']}]} if explicit else {})}
                for url in page_urls
            ],
        }, response_requirements={"_native_completed_reads": {"tool_names": list(delegated)}} if delegated else {})

    for name in delegated:
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
                                   capability_tags=("web",)), lambda inv: pytest.fail("Repeated extraction"))

    monkeypatch.setattr('nullion.providers.resolve_plugin_provider_kwargs', lambda **_: {'web_searcher': search})
    if shortlist != "unplanned":
        register_search_plugin(registry, web_searcher=search)
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema=page_read_batch_schema(), delegated_tools=delegated), read)

    if fallback:
        registry.register(ToolSpec("weather_forecast", "Forecast", ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=("weather",), input_schema={"type": "object"}),
            lambda inv: pytest.fail("Companion is outside the granted web scope"))

    if interactive:
        registry.register(ToolSpec("browser_run_task", "Interact with page", ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}),
            lambda inv: ToolResult(inv.invocation_id, inv.tool_name, "completed", {}))

    class Model:
        calls = 0
        attempts = 0

        def create(self, **options):
            self.attempts += 1
            if directory and self.attempts > 2:
                time.sleep(2)  # Reproduce a slow extra provider round.
            if response := workflow_provider_reply(options, completion=True):
                return response
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if shortlist == "unplanned":
                if self.calls == 1:
                    return call("request_tool_scope", {
                        "capabilities": ["web"], "evidence_policy": "mixed" if mixed_plan else "fresh",
                        **({"retained_receipt_ids": [parent.invocation_id]} if mixed_plan else {}),
                        "tool_names": ["browser_read_pages"],
                        "required_tool_names": ["browser_read_pages", "weather_forecast"] if redirects else ["browser_read_pages"],
                        **({"initial_public_search": [{"outcome": "shows", "query": subject, "fields": ["time"]}]}
                           if incomplete else {"initial_public_search": [subject]} if redirects or mixed_plan else {}),
                        "required_outcomes": [outcome]})
                publication = next(t for t in options["tools"] if t["name"] == "present_research_answer")
                assert {"destination_checks", "search_queries"}.isdisjoint(publication["input_schema"]["properties"])
            if self.calls == 1 and shortlist in ("browser-plan", "delegated", "directory"):
                return call('request_tool_scope', {
                    'capabilities': ['web'], 'evidence_policy': 'fresh', 'browser_only': not delegated,
                    'tool_names': ['browser_read_pages', *delegated], 'required_tool_names': ['browser_read_pages', *delegated],
                    'initial_public_pages': [origin] if directory else list(expected_pages), 'required_outcomes': [outcome]})
            if sequential and self.calls == 1:
                return call('request_tool_scope', {
                    'capabilities': ['web'], 'evidence_policy': 'fresh', 'research_effort': 'standard',
                    'public_source_scope': 'supplied_only', 'tool_names': ['browser_read_pages'],
                    'required_outcomes': [outcome]})
            if sequential and len(reads) < len(requested):
                self.offered = {tool['name'] for tool in options['tools']}
                assert 'browser_read_pages' in self.offered, self.offered
                selected = call('browser_read_pages', {
                    'pages': [{'url': requested[len(reads)], 'read_kind': 'text'}]})
                selected['content'][0]['id'] = f'read-requested-{len(reads)}'
                return selected
            if self.calls == 1:
                return call('request_tool_scope', {
                    'capabilities': ['web'], 'evidence_policy': 'fresh', 'research_effort': 'standard',
                    'tool_names': ['browser_read_pages', 'web_search', *(['browser_run_task'] if interactive else [])],
                    'required_tool_names': ['browser_run_task' if interactive else 'browser_read_pages'],
                    'initial_public_search': [
                        {'query': '公式動画 美術館', 'outcome': 'shows', 'fields': ['video']},
                        {'query': '予告', 'outcome': 'shows', 'fields': ['video']},
                        {'query': '12月6日 美術館 公開イベント', 'outcome': 'shows', 'fields': ['time', 'video']},
                    ] if prioritize else ['12月6日 美術館 公開イベント'],
                    'required_outcomes': [outcome, *([{
                        'id': 'coverage', 'kind': 'read_coverage', 'description': '確認した出典',
                    }] if needs_more else [])],
                })
            if directory:
                assert self.calls == 2 and len(reads) == 2 + prior_batches
                assert [tool["name"] for tool in options["tools"]] == ["present_research_answer"]
            if self.calls == 2 and interactive:
                assert "browser_run_task" in {tool["name"] for tool in options["tools"]}
                return call("browser_run_task", {"url": requested[0], "execution_kind": "adaptive_interaction",
                                                  "interaction_reason": "確認", "task": "展示日時を確認"})
            if self.calls == 2 and not explicit and not prioritize and not automatic:
                self.offered = {tool['name'] for tool in options['tools']}
                assert {'browser_read_pages', 'web_search'} <= self.offered <= {
                    'browser_read_pages', 'web_search', 'present_research_answer'}
                candidates = _destination_candidates(options)
                assert all(url in candidates for url in requested[:MAX_PAGE_READ_BATCH])
                has_discovery_ledger = any(
                    part.get('text', '').startswith('Retained discovered sources:')
                    for msg in options['messages'] for part in msg['content']
                )
                assert has_discovery_ledger is (len(requested) > 10 or needs_more)
                return call('browser_read_pages', {'independent_pages': True,
                    'pages': [{'url': url, 'read_kind': 'text'}
                              for url in expected_pages]})
            if needs_more and self.calls == 3:
                doc = _captured_document(options, requested[0])
                field = 'link' if use_listing else 'time'
                proof = ({'evidence_ref': doc['opened_source_evidence_ref']} if use_listing
                         else capture_proof(doc, dates[0]))
                return call('present_research_answer', {
                    'items': [{'outcome': 'shows', 'title': {'evidence_ref': doc['title_evidence_ref']},
                               'fields': {field: {'status': 'supported', 'evidence': proof}}}],
                    'destination_checks': [{'outcome': 'shows', 'url': url} for url in follow_up],
                })
            if explicit == 'ranked' and self.calls == 2:
                doc = _captured_document(options, requested[0])
                assert 'Record 5521.' not in str(doc['text_windows'])
                assert doc['links_pointer'] == '/documents/0/links' and 'auxiliary' not in str(doc)
                assert 'inspect_retained_evidence' in {t['name'] for t in options['tools']}
                return call('inspect_retained_evidence', {'requests': [dict(
                    invocation_id=reads[0], json_pointer=doc['text_pointer'], offset=960, length=150),
                    dict(invocation_id=reads[0], json_pointer=doc['links_pointer'], offset=0, length=300)]})
            assert self.calls == expected_model_calls and len(reads) == expected_batches + int(bool(redirects))
            if explicit:
                packet, = [block['text'] for message in options['messages'] for block in message['content']
                           if block.get('text', '').startswith('Retained native document evidence')]
                assert all(date in packet for _, date in evidence_by_url.values()), packet
                assert '関係のない人' not in packet
                if explicit == 'ranked':
                    assert 'Record 5521.' in packet and 'https://museum.test/auxiliary' in packet
                    assert 'Archive record. ' * 80 not in packet
                    assert all(_captured_document(options, url)['text_pointer'] for url in requested)

            if not itemized:
                return call('present_research_answer', {
                    'answer': '\n'.join(f'{title} — {date} {url}'
                                        for title, date, url in zip(titles, dates, urls, strict=True)),
                    'outcome_updates': [{'id': 'shows', 'status': 'verified',
                                         'evidence': [capture_proof(_captured_document(options, landings[url]), date)
                                                      for url, date in zip(urls, dates, strict=True)]}],
                })
            selected = (0, 3) if needs_more else (0, 1)
            if use_listing:
                selected = (3, 4)
            if explicit:
                selected = range(1 if partial else len(evidence_by_url))
            if cards:
                import json
                definition = next(t for t in options["tools"] if t["name"] == "present_research_answer")
                schema = json.dumps(definition)
                assert "Discovery candidate IDs" in schema
                for u in requested[:2]:
                    captured = _captured_document(options, landings[u])
                    assert any(evidence_by_url[u][1] in window["value"] for window in captured["text_windows"])
                    native = captured["title_evidence_ref"]
                    assert native in schema.split("Discovery candidate IDs", 1)[1].split(".", 1)[0]
            if independent:
                items = []
                for url in urls:
                    doc = _captured_document(options, landings[url])
                    title, instant = evidence_by_url[url]
                    proof = next(line for w in doc['text_windows'] for line in w.get('passages', ())
                                 if title in line['value'] and instant in line['value'])
                    ref = proof['evidence_ref']
                    items.append({'outcome': 'shows', 'title': {'evidence_ref': ref, 'quote': title},
                                  'fields': {'time': {'status': 'supported',
                                                      'evidence': {'evidence_ref': ref, 'quote': instant}}}})
                return call('present_research_answer', {'items': items})
            return call('present_research_answer', {'items': [
                {'outcome': 'shows', 'title': {'evidence_ref': doc['title_evidence_ref']},
                 'fields': {'time': {'status': 'supported', 'evidence': capture_proof(doc, evidence_by_url[url][1])}}}
                for url in (requested[i] for i in selected) for doc in [_captured_document(options, landings[url])]
            ]})

    class LinkedResearch(AgentOrchestrator):
        def run_turn(self, **kwargs):
            if fallback:
                kwargs["tool_flow_context"]["selected_request_context"] = {
                    "parent_turn_id": "earlier", "original_request": "展示",
                    "turns": [{"user": "展示", "assistant": "出典 https://reference.test/old"}]}
            if mixed_plan:
                scoped = ScopedTurnToolRegistry(registry, evidence=TurnToolEvidence(
                    current_user_message=kwargs["user_message"], context_linked=True, retained_read_available=True))
                continuation = TurnContinuationEvidence(kwargs["conversation_id"], kwargs["principal_id"],
                    ("earlier",), (parent,), retained_read_context={
                        "evidence_policy": "undecided", "records": {parent.invocation_id: provenance}})
                kwargs["tool_registry"] = _RevisionContinuationRegistry(scoped, continuation)
            return super().run_turn(**kwargs)

    model = Model()
    conversation = 'web:native-itemized-discovery'
    with TestClient(create_app(runtime, LinkedResearch(model_client=model), registry)) as client:
        prompt = ('次のページすべてから展覧会と開催時刻を教えてください。\n' + '\n'.join(requested)
                  if explicit else '12月6日の展覧会を二つ教えてください。')
        durations = []
        for index, request in enumerate([prompt, 'عرض معرضين في 6 ديسمبر'] if directory else [prompt]):
            redirects = ["https://empty.test/go#1", "https://empty.test/go#2"] if fallback and index and not incomplete else []
            prior_batches = int(fallback) + int(bool(redirects))
            if incomplete and index:
                # The first request was refused, so this one goes straight to the next engine.
                prior_batches -= 1
                expected_batches -= 1
            if shortlist == "unplanned":
                subject = ("展覧会", "معرضين")[index]
                request = "غدا" if redirects else subject + " 12月6日"
                outcome["description"] = subject
            conversation = f'web:native-itemized-discovery-{index}'
            reads.clear()
            model.calls = model.attempts = 0
            start = time.monotonic()
            response = client.post('/api/chat', json={'conversation_id': conversation, 'text': request})
            durations.append(time.monotonic() - start)
            if directory:
                assert response.status_code == 200 and all(title in response.json()["text"] for title in titles), (reads, model.attempts, response.json()["text"])
                from nullion.builder_background import wait_builder_tasks
                assert wait_builder_tasks(runtime, timeout=5)
                assert model.attempts == 2
                if cards:
                    events = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.model_timing")
                    projection = events[-1]["compact_research_projection"]
                    assert len(projection["selected_candidate_ids"]) == 2
                    assert set(projection["selected_candidate_ids"]) <= set(projection["offered_discovery_ids"])
                    assert set(projection["offered_discovery_ids"]) <= set(projection["discovery_candidate_ids"])
        if directory:
            record_property("planned_directory_avg_seconds", statistics.mean(durations))
            assert statistics.mean(durations) < 2
    assert response.status_code == 200, response.text
    published = response.json()['text']
    turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
    if mixed_plan:
        assert turn["tool_results"][0]["invocation_id"] == parent.invocation_id
        assert turn["tool_results"][1]["output"]["evidence_policy"] == "mixed"
    if incomplete:
        assert turn["response_fulfilled"] is False and "会場" in published
        assert len(reads) == expected_batches and all(date in published for date in dates)
        return
    expected = (*titles, dates[0]) if partial else (*titles, *dates)
    if needs_more:
        expected = (titles[0], dates[0], *evidence_by_url[requested[3]])
    if use_listing:
        expected = tuple(value for url in follow_up for value in evidence_by_url[url])
        assert sum(row['tool_name'] == 'web_search' for row in turn['tool_results']) == 1, published
        assert titles[0] not in published
    assert all(detail in published for detail in expected), (
        published, model.calls, getattr(model, 'offered', None),
        [(row['tool_name'], row['status'], row.get('output', {}).get('result_kind'))
         for row in turn['tool_results']],
    )
    assert turn['response_fulfilled'] is (not partial) and len(reads) == expected_batches + int(bool(redirects))
    if explicit == 'redirect':
        first, second = published.split(titles[1], 1)
        for section, date, destination in zip((first, second), dates, landings.values(), strict=True):
            assert date in section and destination in section, published
    if sequential:
        attempts = [r for r in turn['tool_results'] if r['tool_name'] == 'browser_read_pages']
        assert [r['status'] for r in attempts] == ['completed', 'completed']
        assert [r['output']['pages'][0]['page_url'] for r in attempts] == list(requested)
    assert model.calls == expected_model_calls
    if prioritize:
        assert searches == ['12月6日 美術館 公開イベント']
        assert 'Links I couldn’t find — 公式動画' in published
    if explicit:
        assert all(detail in published for detail in extra_titles), published
        assert all(url in published for url in landings.values()), published
        assert all((detail in published) is (not partial) for detail in extra_dates), published
        assert '出典の題名' not in published, published
    if expected_batches > 1 and not explicit and not shortlist:
        timing = next(row for row in runtime.store.list_conversation_events(conversation)
                      if row.get('event_type') == 'conversation.model_timing' and row.get('iteration') == 2)
        assert timing['compact_research_projection']['browser_read_batch_split'] == {
            'requested': MAX_PAGE_READ_BATCH if explicit else page_count, 'planned': page_count,
            'selected': page_count, 'batches': expected_batches,
        }


@pytest.mark.parametrize('capture_kind', ['mixed-prose', 'mixed-structured', 'item-listing', 'detail-panel', 'sibling-cards'])
def test_wide_browser_batch_keeps_citable_detail_text_alongside_large_catalog(tmp_path, monkeypatch, capture_kind):
    structured_listing = capture_kind in {"mixed-structured", "item-listing"}
    item_listing = capture_kind == "item-listing"
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    catalog_url = 'https://example.test/catalogo'
    dates = ('2026-12-11 19:00', '2026-12-11 20:00')
    titles = [f'Esposizione nella Sala {i}' for i in range(9)]
    catalog = 'Nome\tOra\n' + '\n'.join(
        f'Mostra {i}\t19:00\t' + 'Informazioni generali sul catalogo. ' * 7 for i in range(100))
    documents = [{'url': catalog_url, 'document_title': 'Catalogo', 'text': catalog, 'table_text': catalog,
                  'table_headers': [{'offset': 0, 'columns': ['Nome', 'Ora']}]}]
    for i, title in enumerate(titles):
        documents.append({
            'url': f'https://example.test/sala/{i}', 'document_title': title, 'primary_heading': title,
            'text': 'Informazioni sulla sede. ' * 23 + '\n' + title + '\n'
                    + f'Data: {dates[i % len(dates)]}\nLuogo: Sala {i}\n'
                    + 'Ulteriori informazioni sulla sede e sulle attività. ' * 60,
        })
    if capture_kind == 'detail-panel':
        for i, doc in enumerate(documents[1:3]):
            panel = f"{titles[i]}\nData: {dates[i]}"
            doc.update(atomic_text_capture=True, observed_text=panel, observed_title=titles[i],
                       text=f"Luogo: Sala {i}\n{panel}")
    if structured_listing:
        documents[0]['atomic_event_capture'] = True
        documents[0]['structured_event_records'] = [
            {'title': title, 'url': document['url'] + '/biglietti',
             'fields': [{'label': 'Event date', 'value': dates[i % len(dates)]},
                        {'label': 'Location', 'value': f'Sala {i}'},
                        {'label': 'Description', 'value': 'Informazioni sulla mostra e sulle attività. ' * 4}]}
            for i, (title, document) in enumerate(zip(titles[:3], documents[1:4], strict=True))]
    if item_listing:
        del documents[1:]
        listing = documents[0]
        for key in ('text', 'table_text', 'table_headers'):
            del listing[key]
        listing['links'] = [{'url': row['url'], 'text': row['title']}
                            for row in listing['structured_event_records']]
    details = []
    if capture_kind == 'sibling-cards':
        del documents[3:]
        details = [{'capture_id': f'c{i}', 'source_page_url': f'https://example.test/info/{i}',
                    'title': 'Mostra', 'description': 'Sala ' * 90, 'observed_text': 'Ingresso ' * 120,
                    'details': 'Programma ' * 120, 'record': {}} for i in range(7)]
    urls = [document['url'] for document in documents] + [d['source_page_url'] for d in details]
    pages = [{'url': url, 'read_kind': 'items' if item_listing else 'text' if i < len(documents) else 'detail'}
             for i, url in enumerate(urls)]
    reads = []

    def read(invocation):
        assert [page['url'] for page in invocation.arguments['pages']] == urls
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': documents,
            'pages': [{'status': 'completed', 'read_kind': p['read_kind'],
                       'page_url': p['url'], 'atomic_item_capture': item_listing} for p in pages],
            'details': details,
            'source_record_collections': [{'path': ['details'], 'identity_fields': ['capture_id'],
                'cardinality': 'many', 'context_fields': ['title', 'description', 'observed_text', 'details']}]
                if details else [],
            'items': [{'source_page_url': catalog_url, 'title': row['title'], 'url': row['url'],
                       'source_index': index} for index, row in
                      enumerate(documents[0].get('structured_event_records', ()), 1)] if item_listing else [],
        })

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema=page_read_batch_schema()), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'shows', 'kind': 'fact', 'description': 'Mostre di domani',
                        'itemized': {'allow_alternative_items': True, 'minimum': 2, 'minimum_request_excerpt': 'due', 'fields': [
                            {'id': 'date', 'label': 'Data', 'source_labels': ['Data', 'Event date'],
                             'date_window': {'start': '2026-12-11', 'end': '2026-12-11'}},
                            {'id': 'location', 'label': 'Luogo', 'source_labels': ['Luogo', 'Location'],
                             'role': 'required_for_inclusion', 'request_excerpt': 'IN CITTÀ' if structured_listing else 'in città'},
                        ]}}]})
            if self.calls == 2:
                return call('browser_read_pages', {'independent_pages': True,
                    'pages': pages})
            assert self.calls == 3
            packet, = [part['text'] for msg in options['messages'] for part in msg['content']
                       if part.get('text', '').startswith('Retained native document evidence.')]
            sources = {row['source_url']: row for view in json.loads(packet.splitlines()[-2])
                       for row in view.get('documents', ())}
            if not item_listing:
                assert sources[catalog_url]['text_windows'][0]['passage_kind'] == 'table_rows'
            if structured_listing:
                # The detail pages are shown as ranked excerpts, so their unread text stays inspectable.
                assert {tool['name'] for tool in options['tools']} == {'present_research_answer'} | (
                    set() if item_listing else {'inspect_retained_evidence'})
                event_records = sources[catalog_url]['structured_event_records']
                assert len(event_records) == 3
                return call('present_research_answer', {'items': [
                    {'outcome': 'shows', 'candidate_id': row['title_evidence_ref'],
                     'fields': {key: {'status': 'supported', 'evidence': {'evidence_ref': cell['evidence_ref']}}
                                for key, cell in zip(('date', 'location'), row['fields'][:2], strict=True)}}
                    for row in event_records[:2]
                ]})
            items = []
            for i, url in enumerate(urls[1:3]):
                source = sources[url]
                fields = {}
                for key, value in (('date', f'Data: {dates[i]}'), ('location', f'Luogo: Sala {i}')):
                    passage = next(window for window in source['text_windows'] if value in window['value'])
                    fields[key] = {'status': 'supported',
                                   'evidence': {'evidence_ref': passage['evidence_ref'], 'quote': value}}
                if capture_kind == 'detail-panel':
                    assert fields['date']['evidence']['evidence_ref'] != fields['location']['evidence']['evidence_ref']
                else:
                    assert fields['date']['evidence']['evidence_ref'] == fields['location']['evidence']['evidence_ref']
                items.append({'outcome': 'shows', 'candidate_id': source['title_evidence_ref'], 'fields': fields})
            return call('present_research_answer', {'items': items})

    model = Model()
    conversation = 'web:wide-mixed-capture'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation,
            'text': 'Consigliami due mostre in città per domani.'})
    assert response.status_code == 200
    visible = response.json()['text']
    # The source uses 24-hour timestamps. Check each rendered time against
    # its own venue, including the date and destination.
    from datetime import datetime
    for index, timestamp in enumerate(dates):
        block = visible.split(f"**{titles[index]}**", 1)[1].split("**", 1)[0]
        expected = datetime.fromisoformat(timestamp).strftime("%Y-%m-%d, %-I:%M %p")
        assert expected in block and f"Sala {index}" in block and f"https://example.test/sala/{index}" in block, visible
    turn = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')[-1]
    timing = next(e for e in runtime.store.list_recent_conversation_events(
        conversation, event_type='conversation.tool_timing') if e.get('tool_name') == 'request_tool_scope')
    assert timing['outcome_field_decisions']['eligibility'] == 1
    assert turn['response_fulfilled'] is True and len(reads) == 1 and model.calls == 3


@pytest.mark.parametrize(('heading_links', 'empty_details', 'redirected', 'count', 'explicit_count', 'page_title'), [
    (True, False, False, 2, True, None), (False, False, False, 2, True, None),
    (False, True, False, 2, True, None), (True, False, True, 2, True, None),
    (False, True, False, 2, True, 'source-empty'),
    (True, False, False, 5, True, None), (True, False, False, 3, False, None),
    pytest.param(True, False, False, 2, True, 'summary', id='qualifying-prose-summary'),
    pytest.param(True, False, False, 2, False, 'follow', id='shortlist-default-three-follows-item-links'),
    pytest.param(True, False, False, 2, False, 'terminal', id='title-only-search-page-is-not-a-pick'),
    pytest.param(False, False, False, 2, True, 'external', id='external-listing-facts'),
    pytest.param(False, False, False, 2, True, 'short-heading', id='destination-with-subtitle'),
    pytest.param(False, False, False, 2, True, 'article-brief', id='article-brief-skips-listing-model'),
    pytest.param(False, False, False, 2, True, 'cached-after-failure', id='cached-discovery-after-failed-page'),
    pytest.param(False, False, False, 2, True, 'cached-discover', id='cached-discovery-selects-unopened-links'),
    pytest.param(False, False, False, 2, True, 'sitemap', id='sitemap-before-document-publication'),
    pytest.param(False, False, False, 2, True, 'discover', id='browser-only-with-url-discovery'),
    pytest.param(False, False, False, 2, True, 'mixed-browser', id='browser-only-mixed-listing-and-discovery'),
    pytest.param(True, False, False, 2, False, 'continue', id='browser-only-shortlist-can-read-after-empty-discovery'),
    pytest.param(False, False, False, 2, True, 'mixed-leads', id='mixed-discovery-keeps-browser-available'),
    pytest.param(False, False, False, 2, True, 'blocked-lookup', id='search-402-browser-answers-once'),
    pytest.param(False, False, False, 2, False, 'leads', id='discovery-links-keep-browser-available'),
    pytest.param(True, False, False, 2, False, 'continue-text', id='browser-only-shortlist-can-read-after-generic-text'),
    pytest.param(False, False, False, 2, True, 'delegated-search', id='browser-only-delegated-search-destinations'),
    pytest.param(True, False, False, 2, False, 'delegated-text', id='browser-only-shortlist-can-read-after-code-mode'),
    pytest.param(True, False, False, 2, False, 'failed-source', id='shortlist-keeps-captures-after-an-unresolved-page-failure'),
    pytest.param(True, False, False, 2, False, 'table-repeated', id='same-title-distinct-venues'),
    pytest.param(True, False, False, 2, False, 'table-heading', id='comparison-table-cannot-verify-its-source-heading'),
    pytest.param(True, False, False, 2, False, 'publisher-heading', id='publisher-heading-is-not-a-listing'),
])
def test_shortlist_opens_selected_heading_links_instead_of_unrelated_visitor_links(
        tmp_path, monkeypatch, heading_links, empty_details, redirected, count, explicit_count, page_title):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    import time

    runtime = isolate(tmp_path, monkeypatch)
    denied_lookup = page_title == 'blocked-lookup'
    if denied_lookup:
        page_title = 'mixed-leads'
    earlier_failure = page_title == 'cached-after-failure'
    cached = earlier_failure or page_title == 'cached-discover'
    sitemap = page_title == 'sitemap'
    if cached or sitemap:
        page_title = 'discover'
    briefing = page_title == "article-brief"
    delegated = page_title in {'delegated-text', 'delegated-search'}
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if delegated else 'off')
    short_heading = page_title == 'short-heading'
    external = page_title == 'external'
    listing = 'https://directory.test/list' if external else 'https://museum.test/exhibits'
    listing_title = '展覧会の検索結果' if page_title else '展覧会一覧'
    if page_title == 'delegated-search':
        listing = 'https://www.google.com/search?q=%E5%B1%95%E8%A6%A7%E4%BC%9A'
    discovery = 'https://listing.test/recherche'
    fresh_discovery = page_title in {'continue', 'continue-text', 'delegated-text'}
    destinations = ('https://museum.test/north', 'https://museum.test/south')
    opened_urls = ('https://press.museum.test/programme', destinations[1]) if redirected else destinations
    visitor = 'https://museum.test/visitor-guidelines'
    titles = ('北の展示', '南の展示')
    venues = ('北会館', '南会館')
    if short_heading:
        titles = tuple(t + ': 光の記録' for t in titles)
    if page_title == 'table-repeated':
        titles = (titles[0], titles[0])
    extended = count > 2
    if extended:
        destinations += ('https://museum.test/east', 'https://museum.test/west', 'https://museum.test/central')[:count - 2]
        opened_urls = destinations
        titles += ('東の展示', '西の展示', '中央の展示')[:count - 2]
        venues += ('東会館', '西会館', '中央会館')[:count - 2]
    typed_event_pages = extended and not explicit_count
    calls = []
    opening_detail = '開幕は金曜日です。'
    alternate = 'https://museum-news.test/north'
    alternate_query = '北の展示 会場 主催者'
    searches = []
    discoveries = []

    def read(invocation):
        if invocation.tool_name == 'browser_discover_urls':
            discoveries.append(invocation.arguments['url'])
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'sitemap_candidates', 'candidates': [{'url': listing}]})
        urls = tuple(page['url'] for page in invocation.arguments['pages'])
        if delegated and not calls:
            assert invocation.flow_context['_public_research_page_read'] is True
        if not calls and page_title in {'article-brief', 'mixed-browser'}:
            assert not invocation.flow_context.get('_browser_listing_extraction')
        calls.append((invocation.invocation_id, urls))
        if cached and len(calls) == 2:
            assert urls == (listing,)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection', 'reused_pages': 1, 'documents': [],
                'pages': [{'page_url': listing, 'requested_url': listing, 'status': 'completed',
                           'read_kind': 'text', 'reused_from': {'invocation_id': calls[0][0], 'page_index': 0}}]},
                response_requirements={'_native_reused_observation': {
                    'same_request': True, 'external_read_executed': False}})
        if fresh_discovery and urls == (listing, discovery):
            documents = [{'url': listing, 'document_title': listing_title, 'text': '検索をやり直してください。'},
                         {'url': discovery, 'document_title': 'Recherche', 'text': 'Rubriques et paramètres.'}]
        elif urls == (listing,):
            role = 'listing_heading_link' if heading_links else 'listing_content_link'
            links = [{'url': url, 'text': title, role: True}
                     for url, title in zip(destinations, titles, strict=True)]
            if page_title in {'mixed-browser', 'discover'}:
                links[0]['listing_heading_link'] = True
            links.append({'url': visitor, 'text': '館内案内'})
            documents = [{'url': listing, 'document_title': listing_title,
                          'text': '\n'.join([opening_detail, *(row['text'] for row in links)]),
                          'atomic_text_capture': True, 'links': links}]
            if page_title == 'delegated-search':
                documents[0].update(publisher_collection=True, primary_heading=listing_title, headings=[dict(level=1, text=listing_title)])
            if short_heading:
                documents[0].update(
                    links=[{'url': u, 'text': v, role: True} for u, v in zip(destinations, venues, strict=True)],
                    text='\n'.join(f'{title} — {venue}。' for title, venue in zip(titles, venues, strict=True)))
            if page_title in {'table-heading', 'table-repeated', 'publisher-heading'}:
                if page_title == 'publisher-heading':
                    documents[0].update(captured_subject_id=listing + '#article', publisher_article=True)
                documents[0]['table_text'] = '展示\t会場\n' + '\n'.join(
                    f'{title}\t{venue}' for title, venue in zip(titles, venues, strict=True))
        elif urls == (alternate,):
            documents = [{'url': alternate, 'document_title': titles[0], 'text': venues[0]}]
        else:
            assert urls == destinations
            documents = [{'url': url, 'document_title': title, 'text': venue}
                         for url, title, venue in zip(opened_urls, titles, venues, strict=True)]
            if short_heading:
                for doc in documents:
                    full = doc['document_title']
                    doc.update(document_title=full.partition(':')[0], atomic_text_capture=True, text=full + '。')
            if briefing:
                for document in documents:
                    document.update(atomic_text_capture=True, publisher_article=True,
                                    section_records=[{'title': '別の記事', 'detail': '別の会場'}])
            if typed_event_pages:
                for document in documents:
                    document.update(atomic_text_capture=True, structured_metadata=[
                        {'label': 'Event date', 'value': '2026-12-11T19:30:00-05:00'}])
            if redirected:
                documents[0].update(document_title='主催者の公式案内', primary_heading=titles[0],
                                    atomic_text_capture=True, headings=[{'level': 1, 'text': titles[0]}],
                                    text=f'{titles[0]}\n{venues[0]}')
            if empty_details:
                for document in documents:
                    document.update(text='', text_length=0, atomic_text_capture=True, truncated=False)
        pages = [{'page_url': document['url'], 'requested_url': page['url'], 'status': 'completed',
                  'read_kind': page['read_kind']}
                 for document, page in zip(documents, invocation.arguments['pages'], strict=True)]
        if page_title == 'source-empty' and urls == destinations:
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
                'result_kind': 'browser_page_collection', 'documents': [],
                'pages': [dict(page, status='failed', failure_reason='source_empty') for page in pages],
            })
        if (page_title == 'failed-source' and urls == destinations) or (earlier_failure and len(calls) == 1):
            pages.append({'requested_url': 'https://museum.test/unavailable', 'status': 'failed',
                          'read_kind': 'text', 'failure_reason': 'scope_unavailable',
                          'coverage': {'scope_found': False}})
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'pages': pages,
            'documents': documents,
        })

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Capture exhibits', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema={'type': 'object'}), read)
    if page_title == 'discover':
        registry.register(ToolSpec('browser_discover_urls', 'Discover addresses', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={'type': 'object'}), read)
    if delegated:
        registry.register(ToolSpec('browser_run_task', 'Run browser read', ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={'type': 'object'}), read)

    with_search = empty_details or page_title == 'mixed-leads'
    if with_search or sitemap:
        from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
        from nullion.tools import register_search_plugin

        def search(query, _limit):
            searches.append(query)
            assert query == alternate_query
            if denied_lookup:
                from urllib.error import HTTPError
                raise HTTPError("https://search.test/", 402, "Payment Required", {}, None)
            return [{'url': alternate, 'title': titles[0], 'snippet': venues[0]}]

        monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
        monkeypatch.setenv('NULLION_PROVIDER_BINDINGS', 'search_plugin=brave_search_provider')
        monkeypatch.setenv('NULLION_BRAVE_SEARCH_API_KEY', 'fixture-key')
        monkeypatch.setattr('nullion.providers.resolve_plugin_provider_kwargs', lambda **_: {'web_searcher': search})
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            'alternate-fixture', GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
            PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
        register_search_plugin(registry, web_searcher=search)

    class Model:
        steps = 0
        selections = []

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=False):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            self.selections.append([tool['name'] for tool in options['tools']])
            if extended and self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'],
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'evidence_policy': 'fresh',
                    'required_outcomes': [{'id': 'picks', 'description': '会場付きの展覧会'}]})
            step = self.steps - int(extended)
            if sitemap and step == 2:
                return call('browser_discover_urls', {'url': 'https://museum.test/'})
            if sitemap and step > 2:
                step -= 1
            if step == 1:
                if page_title in {'mixed-browser', 'discover'}:
                    spec = next(t for t in options['tools'] if t['name'] == 'request_tool_scope')
                    assert 'listing_snapshot' not in spec['input_schema']['properties']
                return call('request_tool_scope', {'capabilities': ['web'],
                    'tool_names': [*(['browser_run_task'] if delegated else ['browser_read_pages']),
                                   *(['web_search'] if with_search else []),
                                   *(['browser_discover_urls'] if page_title == 'discover' else [])],
                    'required_tool_names': ['browser_run_task' if delegated else 'browser_read_pages'],
                    'evidence_policy': 'fresh',
                    'required_outcomes': [{'id': 'picks', 'description': '会場付きの展覧会', 'itemized': {
                        **({'articles_as_items': True} if page_title == 'article-brief' else {}),
                        **({'requested_count': {'count': count, 'quote': str(count)}} if explicit_count else {}),
                        'allow_alternative_items': True, 'fields': [
                            {'id': 'venue', 'label': '会場',
                             **({'presentation': 'synthesis'} if page_title == 'publisher-heading' else {}),
                             **({'qualifies_item': True} if page_title == 'summary' else {}),
                             **({'required': False} if page_title == 'terminal' else {'request_excerpt': '会場'})},
                            {'id': 'page', 'label': '展示ページ', 'kind': 'source_link', 'link_authority': 'publisher' if briefing and index == 0 else 'supporting_source' if external else 'item_page'},
                        ],
                    }}]})
            if denied_lookup:
                if step == 2:
                    return call("web_search", {"query": alternate_query})
                step -= 1
            if step == 2:
                if page_title == 'delegated-search':
                    arguments = {'pages': [{'url': listing, 'read_kind': 'text'}]}
                    return call('code_mode', {'tool_names': ['browser_run_task'],
                        'code': f'call_tool("browser_run_task", {arguments!r})'})
                if fresh_discovery:
                    arguments = {'pages': [{'url': listing,
                                            'read_kind': 'items' if page_title == 'continue' else 'text'},
                                           {'url': discovery, 'read_kind': 'text'}]}
                    if delegated:
                        return call('code_mode', {'tool_names': ['browser_run_task'],
                            'code': f'call_tool("browser_run_task", {arguments!r})'})
                    return call('browser_read_pages', arguments)
                return call('browser_read_pages', {'pages': [{'url': listing, 'read_kind': 'text'}]})
            def captured_documents():
                packet = next(block['text'] for message in options['messages'] for block in message['content']
                              if block.get('text', '').startswith('Retained native document evidence'))
                return {doc['source_url']: doc for view in json.loads(packet.splitlines()[-2])
                        for doc in view.get('documents', ())}

            def venue_field(document, venue):
                proof = next(window for window in document['text_windows'] if venue in window['value'])
                if page_title == 'summary':
                    evidence = {'evidence_ref': proof['evidence_ref']}
                    if venue == venues[0]:
                        evidence['quote'] = venue
                    return {'status': 'supported', 'evidence': evidence, 'statement': f'{venue}で開催されます。'}
                return {'status': 'supported', 'evidence': {'evidence_ref': proof['evidence_ref'], 'quote': venue}}

            if cached and step == 3:
                return call('browser_read_pages', {'pages': [{'url': listing, 'read_kind': 'text', 'max_text_chars': 20000}]})
            if cached and step == 4:
                assert self.selections[-1] == ['present_research_answer']
                self.cached_prompt = options['system']
                return call('present_research_answer', {'items': []})
            if cached:
                step -= 1
            if step == 3:
                if page_title in {'mixed-browser', 'discover'}:
                    expected = {'present_research_answer'}
                    if sitemap:
                        expected.update({'web_search', 'browser_read_pages'})
                    assert set(self.selections[-1]) == expected
                    return call('present_research_answer', {'items': []})
                if short_heading or external or fresh_discovery or page_title in {'leads', 'mixed-leads', 'article-brief'}:
                    assert {'browser_read_pages', 'present_research_answer'} <= set(self.selections[-1])
                    return call('browser_read_pages', {'pages': [{'url': url, 'read_kind': 'text'} for url in destinations]})
                document = captured_documents()[listing]
                if page_title in {'table-heading', 'table-repeated', 'publisher-heading'}:
                    table = next(window for window in document['text_windows'] if window.get('passage_kind') == 'table_rows')
                    assert 'evidence_ref' not in table
                    venue = venues[1] if page_title == 'table-repeated' else venues[0]
                    ref = {'evidence_ref': capture_proof(document, venue)['evidence_ref']}
                    return call('present_research_answer', {'items': [
                        {'outcome': 'picks', 'candidate_id': document['title_evidence_ref'],
                         'fields': {'venue': {'status': 'supported', 'evidence': ref}}},
                        {'outcome': 'picks', 'title': {**ref, 'quote': titles[0],
                            **({'context': titles[0] + '\t' + venue} if page_title == 'table-repeated' else {})},
                         'fields': {'venue': {'status': 'supported', 'evidence': {**ref, 'quote': venue},
                                              'statement': f'{venue}で開催されます。'}}},
                    ]})
                if page_title == 'delegated-search':
                    assert 'title_evidence_ref' not in document and 'primary_heading_evidence_ref' not in document
                records = document['linked_listing_records']
                if not heading_links:
                    assert all(record['discovery_only'] for record in records)
                    publication = next(tool for tool in options['tools'] if tool['name'] == 'present_research_answer')
                    offered = publication['input_schema']['properties']['items']['items']['properties'].get(
                        'candidate_id', {}).get('enum', ())
                    assert all(record['record_evidence_ref'] not in offered for record in records)
                    assert any(opening_detail in window['value'] and window['evidence_ref']
                               for window in document['text_windows'])
                proposals = [{'outcome': 'picks', 'fields': {},
                              'title': {'evidence_ref': record['record_evidence_ref'], 'quote': record['text']}}
                             for record in records if record['url'] in destinations]
                if page_title == 'terminal':
                    return call('present_research_answer', {'items': [
                        {'outcome': 'picks', 'candidate_id': document['title_evidence_ref'],
                         'fields': {'page': {'status': 'supported',
                                     'evidence': {'evidence_ref': document['opened_source_evidence_ref']}}}},
                    ]})
                if page_title == 'follow':
                    proposals.append({'outcome': 'picks', 'candidate_id': document['title_evidence_ref'], 'fields': {}})
                if extended:
                    return call('present_research_answer', {'items': proposals})
                return call('present_research_answer', {'items': proposals,
                    'destination_checks': [{'outcome': 'picks', 'url': url} for url in destinations]})
            if empty_details:
                if step == 4:
                    return call('present_research_answer', {'items': []})
                if step == 5:
                    schema = options['tools'][0]['input_schema']['properties']
                    gap_id = schema['search_queries']['items']['properties']['gap_id']['enum'][0]
                    return call('present_research_answer', {'items': [],
                        'search_queries': [{'query': alternate_query, 'gap_id': gap_id}]})
                assert step == 6 and calls[-1][1] == (alternate,), calls
                document = captured_documents()[alternate]
                return call('present_research_answer', {'items': [{'outcome': 'picks',
                    'candidate_id': document['title_evidence_ref'],
                    'fields': {'venue': venue_field(document, venues[0])}}]})
            if not explicit_count and not extended and 'missing_evidence' in str(options['messages']):
                assert set(self.selections[-1]) == {'browser_read_pages', 'present_research_answer'}
                assert 'remaining_items' in str(options['messages'])
                return call('present_research_answer', {'items': []})
            assert step == 4
            documents = captured_documents()
            if short_heading:
                guide = documents[listing]
                return call('present_research_answer', {'items': [{
                    'outcome': 'picks', 'title': venue_field(guide, title)['evidence'],
                    'fields': {'venue': venue_field(guide, venue),
                               'page': {'status': 'supported', 'evidence': {
                                   'evidence_ref': documents[url]['opened_source_evidence_ref']}}},
                } for url, title, venue in zip(opened_urls, titles, venues, strict=True)]})
            if external:
                records = {row['followed_to']: row for row in documents[listing]['links'] if row.get('followed_to')}
                assert set(records) == set(opened_urls)
                assert len({row['label_evidence_ref'] for row in records.values()}) == len(titles)
                return call('present_research_answer', {'items': [{
                    'outcome': 'picks', 'title': {'evidence_ref': records[url]['label_evidence_ref'],
                                                 'quote': records[url]['label']},
                    'fields': {'venue': venue_field(documents[url], venue),
                               'page': {'status': 'supported', 'evidence': {
                                   'evidence_ref': documents[url]['opened_source_evidence_ref']}}},
                } for url, venue in zip(opened_urls, venues, strict=True)]})
            definition = next(t for t in options['tools'] if t['name'] == 'present_research_answer')
            selection = definition['input_schema']['properties']['items']['items']['properties']['candidate_id']
            for url in opened_urls:
                doc = documents[url]
                key = doc.get('primary_heading_evidence_ref') or doc['title_evidence_ref']
                assert key in selection['enum']
                assert f"{key} -> {doc['opened_source_evidence_ref']}" in selection['description']
            return call('present_research_answer', {'items': [{
                'outcome': 'picks', 'candidate_id': (documents[url].get('primary_heading_evidence_ref')
                                                    or documents[url]['title_evidence_ref']),
                'fields': {'venue': venue_field(documents[url], venue),
                           'page': {'status': 'partial' if typed_event_pages else 'supported',
                                    'evidence': {'evidence_ref': ('unknown' if briefing and index else documents[url]['opened_source_evidence_ref'])}}},
            } for url, venue in zip(opened_urls, venues, strict=True)]})

    model = Model()
    conversation = 'web:heading-links-shortlist'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        request = f'展覧会を {count} 件、会場と一緒に教えて。' if explicit_count else '展覧会のおすすめと会場を教えて。'
        if briefing:
            elapsed = []
            for index, prompt in enumerate(('最新の展覧会報道を 2 件、会場も教えて。', 'Résumé de 2 articles sur les expositions et leurs lieux.')):
                calls.clear()
                model.steps = 0
                started = time.monotonic()
                conversation = f'web:article-brief-{index}'
                response = client.post('/api/chat', json={'conversation_id': conversation, 'text': prompt})
                elapsed.append(time.monotonic() - started)
                assert response.status_code == 200, response.text
                assert all(value in response.json()['text'] for value in (*titles, *venues, *opened_urls)), (index, response.json()['text'], calls)
                body = response.json()['text']
                review = runtime.store.list_recent_conversation_events(
                    conversation, event_type="conversation.research_items_verified")[-1]
                assert review["complete_items"] == 2, review
                assert '別の会場' not in body
                first, second = body.split(titles[1], 1)
                assert opened_urls[0] in first and opened_urls[1] not in first
                assert opened_urls[1] in second and opened_urls[0] not in second
            assert sum(elapsed) / len(elapsed) < 2, elapsed
        else:
            response = client.post('/api/chat', json={'conversation_id': conversation, 'text': request})
    assert response.status_code == 200, response.text
    reply = response.json()['text']
    if page_title == 'summary':
        assert all(f'{venue}で開催されます。' in reply for venue in venues), reply
        publication = runtime.store.list_recent_conversation_events(
            conversation, event_type='conversation.research_items_verified')[-1]
        assert publication['fact_projections'] == [
            {'outcome': 'picks', 'field': 'venue', 'statement_submitted': True,
             'statement_kept': True, 'count': len(venues)}]
    if page_title == 'terminal':
        [turn] = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
        assert listing_title not in reply and turn['response_fulfilled'] is False, reply
        assert model.steps == 4, model.selections
        [initial, publication] = runtime.store.list_recent_conversation_events(conversation,
            event_type='conversation.research_items_verified')
        assert initial['rendered_items'] == publication['rendered_items']
        assert publication['rendered_items'] == 0 and len(calls) == 1
        return
    if page_title in {'table-heading', 'table-repeated', 'publisher-heading'}:
        [turn] = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
        expected, other = reversed(venues) if page_title == 'table-repeated' else venues
        assert listing_title not in reply and titles[0] in reply and expected in reply, reply
        assert other not in reply
        assert (f'{expected}で開催されます。' in reply) is (page_title == 'publisher-heading')
        assert turn['response_fulfilled'] is False
        assert model.steps == 4, model.selections
        [initial, publication] = runtime.store.list_recent_conversation_events(conversation,
            event_type='conversation.research_items_verified')
        assert initial['rendered_items'] == publication['rendered_items']
        assert publication['complete_items'] == 1 and len(calls) == 1
        if page_title == 'publisher-heading':
            assert publication['rendered_items'] == 1
        return
    if empty_details:
        assert titles[0] in reply and venues[0] in reply, (reply, calls)
        assert searches == [alternate_query]
        assert [urls for _, urls in calls] == [(listing,), destinations, (alternate,)]
        return
    assert all(value in reply for value in (*titles, *venues, *opened_urls)), (
        reply, calls, model.selections, [r.get('compact_research_projection')
            for r in runtime.store.list_recent_conversation_events(conversation, event_type='conversation.model_timing')],
        runtime.store.list_recent_conversation_events(conversation, event_type='conversation.research_items_verified'))
    assert visitor not in reply
    if page_title:
        assert listing_title not in reply
    initial_urls = (listing, discovery) if fresh_discovery else (listing,)
    assert [urls for _, urls in calls] == [initial_urls] * (1 + cached) + [destinations]
    # A destination read still leaves the default count short. One planning
    # turn can ask for more, without executing those page reads again.
    count_lookup = not explicit_count and not extended
    if count_lookup:
        assert set(model.selections[-1]) == {'browser_read_pages', 'present_research_answer'}
    assert discoveries == (['https://museum.test/'] if sitemap else [])
    assert model.steps == 4 + int(extended) + cached + count_lookup + int(denied_lookup) + len(discoveries), model.selections
    if denied_lookup:
        assert searches == [alternate_query]
        assert "browser_read_pages" in model.selections[2]
    if cached:
        assert 'destination_checks' not in model.cached_prompt
        assert 'with a native read' not in model.cached_prompt
        assert 'in one browser_read_pages text batch' not in model.cached_prompt
        assert 'Destination verification is ready' not in model.cached_prompt
    [turn] = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'] is (explicit_count or extended)
    if not extended and not explicit_count:
        [scope, *_] = [row['output'] for row in turn['tool_results'] if row['tool_name'] == 'request_tool_scope']
        assert scope['request_outcomes']['outcomes'][0]['itemized']['minimum'] == 3
        publications = runtime.store.list_recent_conversation_events(conversation,
            event_type='conversation.research_items_verified')
        assert publications[-1]['complete_items'] == 2
        assert 'Keep looking' in reply
    if typed_event_pages:
        assert 'Still to confirm' not in reply


@pytest.mark.parametrize('retry_result', ['complete', 'scoped', 'split-pages', 'missing-field', 'negative', 'negative-explanation', 'empty', 'provider-error', 'timeout'])
def test_named_research_retries_only_missing_captured_item(tmp_path, monkeypatch, retry_result):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.model_clients import ModelClientResponseError, ModelClientTimeoutError
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    source_rows = {
        'https://museum.test/aki': ('秋子', '北館を設計しました。'),
        'https://museum.test/yuki': ('雪子', '南館を設計しました。'),
    }
    if retry_result == 'scoped':
        source_rows['https://museum.test/aki'] = ('秋子', '北館を設計しました。1987年。')
    if retry_result == 'negative-explanation':
        source_rows['https://museum.test/yuki'] = ('雪子', '公開終了')
    if retry_result == 'negative':
        source_rows['https://museum.test/yuki'] = ('雪子', '作品は現在公開されていません。')
    split = retry_result == 'split-pages'
    if split:
        source_rows['https://museum.test/archive'] = ('秋子', '設計時期は1987年。')
    urls = tuple(source_rows)
    reads, writer_calls = [], []

    def read(invocation):
        selected = tuple(page['url'] for page in invocation.arguments['pages'])
        reads.append(selected)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'}
                      for url in selected],
            'documents': [{'url': url, 'document_title': ('作品一覧' if retry_result == 'complete' else source_rows[url][0]), 'text': source_rows[url][1],
                           'captured_subject_id': url + '#subject',
                           'atomic_text_capture': True} for url in selected],
        })

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Capture pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema={'type': 'object'}), read)

    class Model:
        steps = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'works', 'kind': 'fact', 'description': '二人の作品',
                        'itemized': {'minimum': 2, 'one_item_per_explicit_url': not split,
                            'item_sources': [{'title': title, 'urls': [url]} for url, (title, _) in source_rows.items()],
                            'fields': [{'id': 'work', 'label': '作品', 'kind': 'fact'},
                                       *([{'id': 'year', 'label': '建築年', 'applies_to': ['秋子']}]
                                         if retry_result == 'scoped' else []),
                                       {'id': 'citation', 'label': '出典', 'kind': 'source_link',
                                        'link_authority': 'supporting_source', 'required': False}]}}]})
            assert len(reads) == 1
            assert [tool['name'] for tool in options['tools']] == ['present_research_answer']
            exhibit = urls[len(writer_calls)]
            writer_calls.append(exhibit)
            packet = next(block['text'] for message in options['messages'] for block in message['content']
                          if block.get('text', '').startswith('Retained native document evidence'))
            documents = {doc['source_url']: doc for view in json.loads(packet.splitlines()[-2])
                         for doc in view.get('documents', ())}
            target = documents[exhibit]
            assert 'Coverage checklist from captured titles' not in options['system']
            checklist = next(block['text'] for message in options['messages'] for block in message['content']
                             if block.get('text', '').startswith('Coverage checklist from captured titles'))
            checklist = checklist[checklist.index('[{"outcome":'):]
            rows = json.JSONDecoder().raw_decode(checklist)[0]
            assert [row['subject'] for row in rows] == [source_rows[url][0] for url in (urls[:2] if len(writer_calls) == 1 else urls[1:2])]
            if len(writer_calls) == 2 and retry_result == 'empty':
                return call('present_research_answer', {'items': []})
            if len(writer_calls) == 2 and retry_result == 'timeout':
                raise ModelClientTimeoutError('fixture recovery timeout')
            if len(writer_calls) == 2 and retry_result == 'provider-error':
                raise ModelClientResponseError('server_error')
            if split and exhibit == urls[0]:
                target = documents[urls[2]]
            status = 'contradicted' if retry_result in {'negative', 'negative-explanation'} and exhibit == urls[1] else 'supported'
            return call('present_research_answer', {'items': [{
                'outcome': 'works', 'candidate_id': rows[0]['sources'][0]['candidate_id'],
                'fields': {'work': {'status': status,
                    **({'statement': '雪子の作品は現在見られません。'}
                       if status == 'contradicted' and retry_result == 'negative-explanation' else {}),
                    'evidence': {'evidence_ref': target['text_windows'][0]['evidence_ref']}},
                    **({'year': {'status': 'supported', 'evidence': {
                        'evidence_ref': target['text_windows'][0]['evidence_ref'], 'quote': '1987年'}}}
                       if retry_result == 'scoped' and exhibit == urls[0] else {})},
            }, *([{'outcome': 'works', 'candidate_id': rows[1]['sources'][0]['candidate_id'],
                   'fields': {'work': {'status': 'missing'}}}]
                 if retry_result == 'missing-field' and len(writer_calls) == 1 else [])]})

    cid = 'web:named-captured-coverage'
    extra = '秋子だけ建築年も。' if retry_result == 'scoped' else ''
    if split:
        extra = ' ' + urls[2]
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': cid, 'text':
            f'秋子 {urls[0]} ／ 雪子 {urls[1]} 。それぞれの作品を教えて。{extra}'})
    assert response.status_code == 200
    message = response.json()['text']
    assert source_rows[urls[2 if split else 0]][1] in message, message
    assert '[出典](' not in message and urls[0] in message
    assert (source_rows[urls[1]][1] in message) is (retry_result in {'complete', 'scoped', 'split-pages', 'missing-field', 'negative'}), message
    if retry_result == 'negative-explanation':
        assert '雪子の作品は現在見られません。' in message, message
    if retry_result == 'complete':
        assert all(name in message for name, _ in source_rows.values()) and '作品一覧' not in message
        assert 'Still to confirm' not in message and all(url in message for url in urls), message
    if retry_result == 'scoped':
        assert 'Keep looking' not in message and '1987年' in message
    assert reads == [urls]
    assert writer_calls == list(urls[:2])
    turn, = runtime.store.list_recent_conversation_events(cid, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'] is (retry_result in {'complete', 'scoped', 'split-pages', 'missing-field', 'negative', 'negative-explanation'})


@pytest.mark.parametrize('mode', ['page-lead', 'schedule'])
def test_captured_conflicts_never_reach_the_reply(tmp_path, monkeypatch, mode):
    """A page's own kind and a listing's own time decide a pick within one final call."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    registry = ToolRegistry()
    rejected, kept = '海辺の記録', '街の記録'
    leads = {rejected: '2026 劇映画', kept: '2026 記録映画'}
    sources = {name: f'https://museum.test/{index}' for index, name in enumerate(leads)}
    listing = 'https://museum.test/calendar'

    def documents():
        if mode == 'page-lead':
            return [{'url': sources[name], 'document_title': name, 'primary_heading': name, 'atomic_text_capture': True,
                     'headings': [{'level': 1, 'text': name}], 'text': f'{name}\n案内\n\n{name}\n{lead}\n作品の紹介です。'}
                    for name, lead in leads.items()]
        body, links, sections = '', [], []
        for index, (name, day) in enumerate(((rejected, '2026-12-20 19:00'), (kept, '2026-12-16 19:00'))):
            start = len(body)
            body += f'{name}\n{day}\n'
            links.append({'text': name, 'url': sources[name], 'listing_content_link': True,
                          'listing_spans': {'text': [start, len(body) - 1]}})
            sections.append({'title': name, 'detail': day, 'url': sources[name], 'listing_link_indices': [index]})
            body += '\n'
        return [{'url': listing, 'document_title': '上映日程', 'atomic_text_capture': True, 'text': body,
                 'links': links, 'section_records': sections}]

    def read(invocation):
        rows = documents()
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': rows,
            'pages': [{'page_url': row['url'], 'requested_url': row['url'], 'status': 'completed', 'read_kind': 'text'}
                      for row in rows]})

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema={'type': 'object'}), read)
    field = ({'id': 'condition', 'kind': 'fact', 'label': '種別', 'qualifies_item': True} if mode == 'page-lead' else
             {'id': 'condition', 'kind': 'fact', 'label': '上映日時', 'qualifies_item': True,
              'date_window': {'start': '2026-12-15', 'end': '2026-12-17', 'match': 'schedule'}})

    class Model:
        calls = finals = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'films', 'kind': 'fact', 'description': '記録映画の上映',
                        'itemized': {'minimum': 1, 'minimum_request_excerpt': '1',
                                     'allow_alternative_items': True, 'fields': [field]}}]})
            if self.calls == 2:
                return call('browser_read_pages', {'pages': [
                    {'url': row['url'], 'read_kind': 'text'} for row in documents()]})
            self.finals += 1
            publication, = [tool for tool in options['tools'] if tool['name'] == 'present_research_answer']
            blocks = [part.get('text', '') for message in options['messages'] for part in message['content']]
            packet, = [block for block in blocks if block.startswith('Retained native document evidence')]
            shown = [doc for view in json.loads(packet.splitlines()[-2]) for doc in view.get('documents', ())]
            item = publication['input_schema']['properties']['items']['items']
            offered = item['properties']['candidate_id']['enum']
            if mode == 'page-lead':
                assert any(rule.get('then') == {'properties': {'fields': {'required': ['condition']}}}
                           for rule in item['allOf'])
                items = []
                for doc in shown:
                    lead = doc['page_lead']
                    assert leads[doc['title']] in lead['value'].splitlines()
                    items.append({'candidate_id': doc['title_evidence_ref'], 'fields': {'condition': {
                        'status': 'contradicted' if doc['title'] == rejected else 'supported',
                        'statement': leads[doc['title']], 'evidence': {'evidence_ref': lead['evidence_ref']}}}})
                return call('present_research_answer', {'items': items})
            rows = {row['title']: row for doc in shown for row in doc['section_records']}
            # The conflicting record stays readable but cannot be selected.
            assert rows[rejected]['title_evidence_ref'] not in offered
            assert rows[kept]['title_evidence_ref'] in offered
            return call('present_research_answer', {'items': [
                {'candidate_id': rows[kept]['title_evidence_ref'], 'fields': {}}]})

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': 'web:captured-conflicts',
            'text': '今週の記録映画を 1 本教えて。 ' + ' '.join(row['url'] for row in documents())})
    assert response.status_code == 200
    visible = response.json()['text']
    assert kept in visible and rejected not in visible, visible
    assert model.finals == 1


@pytest.mark.parametrize('mode', ['contradicted', 'contradicted-no-excerpt', 'empty-named-search', 'generated-site-filter', 'wrong-page-proof', 'metadata-explanation', 'outside-window', 'no-alternative', 'captured-destination',
                                  'captured-destination-next', 'captured-destination-empty', 'captured-destination-review', 'captured-destination-listing',
                                  'localized-replacement', 'section-replacement', 'shortlist-count', 'shortlist-count-parallel', 'shortlist-count-stalled-pages', 'shortlist-count-retry-read', 'shortlist-count-retry-query', 'shortlist-count-empty', 'shortlist-count-weak-source',
                                  'shortlist-count-captured',
                                  'shortlist-count-refresh', 'shortlist-count-stalled-review', 'shortlist-count-next-gap',
                                  'shortlist-count-initial-cache', 'shortlist-count-second-batch', 'shortlist-count-overlap', 'shortlist-count-overlap-404', 'time-window',
                                  'time-window-date-only', 'time-window-request-clock', 'no-initial-picks'])
def test_shortlist_discovery_moves_past_a_title_that_cannot_qualify(tmp_path, monkeypatch, mode):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_search_plugin
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
    monkeypatch.setenv('NULLION_PROVIDER_BINDINGS', 'search_plugin=brave_search_provider')
    monkeypatch.setenv('NULLION_BRAVE_SEARCH_API_KEY', 'fixture-key')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        'qualification-discovery-fixture', GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    registry = ToolRegistry()
    first, guide, recent = 'https://museum.test/first', 'https://museum.test/guide', 'https://museum.test/recent'
    replacement = 'https://museum.test/replacement'
    count_mode = mode.startswith('shortlist-count')
    stalled_pages = mode == 'shortlist-count-stalled-pages'
    weak_source = mode == 'shortlist-count-weak-source'
    next_gap = mode == 'shortlist-count-next-gap'
    stalled_review = mode == 'shortlist-count-stalled-review' or next_gap
    partial_batch = mode == 'shortlist-count-overlap-404'
    overlap = mode == 'shortlist-count-overlap' or partial_batch
    second_batch = mode == 'shortlist-count-second-batch'
    initial_cache = mode == 'shortlist-count-initial-cache' or second_batch
    misses = ['https://museum.test/closed', 'https://museum.test/archived']
    refresh_count = mode == 'shortlist-count-refresh' or stalled_review
    other = 'https://museum.test/other'
    minimum = 3 if refresh_count or second_batch else 2 if count_mode else 1
    time_window = mode.startswith('time-window')
    request_clock = mode == 'time-window-request-clock'
    destination_mode = mode.startswith('captured-destination')
    title, recent_title = '海辺の記録', '今月の記録'
    replacement_title = '山の記録' if refresh_count or second_batch else recent_title
    summary = '公開が中止されました。' if mode in {'contradicted', 'contradicted-no-excerpt'} else '海辺の歴史を調べる作品です。'
    named_query = '海辺の記録 公開日'
    discovery_query = '新しい記録映画 2026年11月 公開'
    alternative_query = '記録映画祭 2026年11月 上映'
    initial_query = 'site:museum.test 記録映画 11月24日 2026 9 PM OR 10 PM'
    dated_initial_query = initial_query + ' 2026-11-24'
    date_window = ({'start': '2026-11-24', 'end': '2026-11-24'} if initial_cache
                   else {'start': '2026-11-01', 'end': '2026-12-01'})
    if time_window:
        date_window.update(start_time='18:00', end_time='23:59', timezone='Asia/Tokyo', time_match='daily')
    planned_window = date_window
    if request_clock:
        date_window = {'start': '2026-11-24', 'end': '2026-11-24', 'start_time': '18:29',
                       'end_time': '23:59', 'timezone': 'Asia/Tokyo'}
        planned_window = {key: date_window[key] for key in ('start', 'end')}
        planned_window.update(start_time='06:29', start_at_request_time=True)
        monkeypatch.setattr('nullion.preferences.build_request_time_context',
                            lambda *args, **kwargs: {'accepted_at_utc': '2026-11-24T09:29:00+00:00', 'timezone': 'Asia/Tokyo'})
    pages, queries, planning_packets = [], [], []
    sent_discovery_query = discovery_query + ' 2026-11-24' if request_clock else discovery_query

    def search(query, _limit):
        queries.append(query)
        if mode == 'shortlist-count-retry-read':
            return [{'url': other if query == discovery_query else recent, 'title': recent_title,
                     'snippet': '公開日 2026-11-24'}]
        if mode == 'shortlist-count-retry-query':
            return [] if query == discovery_query else [{'url': recent, 'title': recent_title, 'snippet': '公開日 2026-11-24'}]
        if mode == 'shortlist-count-parallel' and query.startswith('site:'):
            return []
        if overlap and query != discovery_query:
            return [{'url': url, 'title': name, 'snippet': summary}
                    for url, name in [(first, title), (guide, '案内'), *([(other, '森の記録')] if partial_batch else [])]]
        if overlap and query == discovery_query:
            return [{'url': first, 'title': title, 'snippet': summary},
                    {'url': recent, 'title': recent_title, 'snippet': '公開日 2026-11-24'}]
        if initial_cache and query == dated_initial_query:
            return [{'url': url, 'title': name, 'snippet': '公開日 2026-11-24'} for url, name in
                    ((first, title), (guide, '案内'), (other, '森の記録'), (recent, recent_title))]
        if second_batch and query == discovery_query + ' 2026-11-24':
            return [{'url': url, 'title': '記録映画', 'snippet': '公開日 2026-11-24'}
                    for url in [*misses, replacement]]
        if stalled_review and query == discovery_query:
            return [{'url': recent, 'title': recent_title, 'snippet': '公開日 2026-11-24'}]
        if stalled_review and query == alternative_query:
            return [{'url': replacement, 'title': replacement_title, 'snippet': '公開日 2026-11-24'}]
        if query == sent_discovery_query and mode not in {'no-alternative', 'shortlist-count-empty'}:
            uses_replacement = destination_mode or refresh_count
            return [{'url': replacement if uses_replacement else recent,
                     'title': replacement_title if uses_replacement else recent_title, 'snippet': '公開日 2026-11-24'}]
        return []

    def read(invocation):
        urls = [page['url'] for page in invocation.arguments['pages']]
        pages.extend(urls)
        if mode == 'captured-destination-empty' and urls == [recent]:
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
                'result_kind': 'browser_page_collection', 'documents': [],
                'pages': [{'requested_url': recent, 'status': 'failed', 'read_kind': 'text',
                           'failure_reason': 'navigation_failed'}],
            })
        documents = []
        for url in urls:
            if (second_batch or stalled_pages) and url in misses:
                documents.append({'url': url, 'atomic_text_capture': True, 'document_title': '資料', 'text': '未定。'})
                continue
            if partial_batch and url == other:
                continue
            if url == other:
                documents.append({'url': url, 'atomic_text_capture': True, 'document_title': '森の記録',
                                  'text': '森に生息する野生動物を調べる記録映画です。'})
                continue
            document = {'url': url, 'atomic_text_capture': True,
                        'document_title': {first: title, guide: '案内', recent: recent_title, replacement: replacement_title}[url],
                        'text': {first: summary, guide: '会場の案内です。', recent: '新しい街の記録を辿ります。',
                                 replacement: '新しい街の記録を辿ります。'}[url]}
            if url == first and stalled_pages:
                document['links'] = [{'url': url, 'text': '資料', 'listing_content_link': True} for url in misses]
            if url == first and mode == 'shortlist-count-parallel':
                document['links'] = [{'url': first + '#一覧', 'text': '一覧', 'listing_content_link': True}]
                document['text'] += '\n一覧'
            if url == first and mode == 'outside-window':
                document['structured_metadata'] = [{'label': '公開日', 'value': '2026-04-08'}]
            elif url == first and time_window:
                value = '2026年11月24日' if mode == 'time-window-date-only' else '2026年11月24日 15:00'
                document['structured_metadata'] = [{'label': '公開日', 'value': value}]
            elif url == first and count_mode:
                document['structured_metadata'] = [{'label': '公開日', 'value': '2026-11-24'}]
            elif url == first:
                document['structured_metadata'] = [{'label': '記事の掲載日', 'value': '2026-11-25'}]
            elif url in {recent, replacement} and not weak_source:
                release = '2026年11月24日' if mode == 'localized-replacement' else '2026-11-24'
                if time_window:
                    release = '2026-11-24T22:30:00+09:00'
                document['structured_metadata'] = [{'label': '公開日', 'value': release}]
            if url == first and mode == 'contradicted-no-excerpt':
                document.update(captured_subject_id=url + '#item', observed_title=title, observed_text=summary,
                                table_text='料金\t500\t900\n予約\t可\t可', table_headers=[{'offset': 0, 'columns': []}])
                document['structured_metadata'] = [{'label': '公開日', 'value': '2026-11-24'}]
            if url == recent and mode == 'section-replacement':
                document.pop('structured_metadata')
                document['section_records'] = [{'title': '公開日', 'detail': '2026-11-24', 'page_section': True}]
            if url == recent and mode == 'metadata-explanation':
                document['structured_metadata'].append({'label': 'Description', 'value': '都市の変遷を追う。'})
            if url == guide and overlap:
                document['links'] = [{'url': first, 'text': title, 'listing_content_link': True}]
                document['text'] += f'\n{title}'
            if url == guide and (mode == 'shortlist-count-captured' or refresh_count or initial_cache):
                document['links'] = [{'url': recent, 'text': recent_title, 'listing_content_link': True}]
                document['text'] += f'\n{recent_title}'
            if url == guide and initial_cache:
                document['atomic_event_capture'] = True
                document['structured_event_records'] = [{
                    'title': recent_title, 'url': recent,
                    'fields': [{'label': 'Event date', 'value': '2026-11-25'}],
                }]
            if url == guide and destination_mode and mode != 'captured-destination-review':
                document.pop('document_title')
            if url == recent and mode == 'shortlist-count':
                document['text'] += f'\n{title}\n案内'
                document['links'] = [{'url': first, 'text': title, 'listing_content_link': True},
                                     {'url': guide, 'text': '案内', 'listing_content_link': True}]
            if url == recent and mode == 'captured-destination-next':
                document.pop('structured_metadata')
                document['links'] = [{'url': first, 'text': title, 'listing_content_link': True},
                                     {'url': replacement, 'text': '公演の詳細', 'listing_content_link': True}]
            if url == first and destination_mode:
                document['links'] = [{'url': recent, 'text': recent_title, 'listing_content_link': True}]
                if mode == 'captured-destination-listing':
                    document['links'][0]['listing_heading_link'] = True
                    document['text'] += f'\n{recent_title}'
            documents.append(document)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': documents,
            'pages': [{'requested_url': url, 'status': 'failed', 'read_kind': 'text',
                       'failure_reason': 'source_error', 'status_code': 404} if partial_batch and url == other else
                      {'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'} for url in urls],
        })

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema={'type': 'object'}), read)
    monkeypatch.setattr('nullion.providers.resolve_plugin_provider_kwargs', lambda **_: {'web_searcher': search})
    register_search_plugin(registry, web_searcher=search)

    class Model:
        calls = 0
        choosing_stop = False
        before_open = None
        repeated_review = False

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            if self.choosing_stop:
                raise AssertionError('Stopping research should not start the model')
            self.calls += 1
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages', 'web_search'], 'required_tool_names': ['browser_read_pages'],
                    **({'initial_public_search': [{'query': q, 'outcome': 'films', 'fields': ['release']}
                        for q in ([initial_query, discovery_query] if overlap or second_batch else [initial_query])]}
                        if initial_cache or overlap else {}),
                    'required_outcomes': [{'id': 'films', 'kind': 'fact', 'description': '新しい記録映画',
                        'itemized': {'minimum': minimum,
                                    'minimum_request_excerpt': str(minimum),
                                    'allow_alternative_items': True, 'fields': [
                            {'id': 'release', 'kind': 'fact', 'label': '公開日', 'qualifies_item': True,
                             'date_window': planned_window},
                            {'id': 'summary', 'kind': 'fact', 'label': '概要',
                             **({'qualifies_item': True, 'request_excerpt': '概要'} if weak_source else {})},
                            *([{'id': 'available', 'label': '公開中', 'role': 'required_for_inclusion'}]
                              if mode == 'contradicted-no-excerpt' else []),
                            {'id': 'trailer', 'kind': 'source_link', 'label': '予告編', 'required': False},
                        ]}}]})
            if initial_cache or overlap:
                assert self.calls == 2
                assert {tool['name'] for tool in options['tools']} == {'present_research_answer'}
            elif self.calls == 2:
                targets = (first, guide, other) if stalled_review else (first, guide)
                return call('browser_read_pages', {'pages': [{'url': url, 'read_kind': 'text'} for url in targets]})
            if self.calls == 3 and mode == 'no-initial-picks':
                return call('present_research_answer', {'items': []})
            blocks = [part.get('text', '') for message in options['messages'] for part in message['content']]
            plan = next((json.loads(line) for block in blocks for line in block.splitlines()
                         if line.startswith('{"request":') and '"missing_evidence"' in line), {})
            gaps = plan.get('missing_evidence', ())
            planning_packets.append((self.calls, plan, [tool['name'] for tool in options['tools']]))
            if mode == 'shortlist-count-retry-read' and other in pages and recent not in pages:
                assert not gaps
                return call('present_research_answer', {'items': [], 'search_queries': [
                    {'outcome': 'films', 'query': q} for q in [discovery_query, alternative_query]]})
            if mode == 'shortlist-count-retry-query' and gaps and recent not in pages:
                gap, = [gap for gap in gaps if gap['subject'] is None]
                assert gap['remaining_items'] == 1
                return call('present_research_answer', {'items': [], 'search_queries': [
                    {'gap_id': gap['gap_id'], 'query': q} for q in
                    ([discovery_query, alternative_query] if queries else [discovery_query])]})
            if stalled_pages and gaps and recent not in pages:
                for url in misses:
                    if url not in pages:
                        return call('present_research_answer', {'items': [],
                            'destination_checks': [{'outcome': 'films', 'url': url}]})
                gap, = [gap for gap in gaps if gap['subject'] is None]
                return call('present_research_answer', {'items': [],
                    'search_queries': [{'gap_id': gap['gap_id'], 'query': discovery_query}]})
            if weak_source and recent in pages and any(gap['subject'] is None for gap in gaps):
                return call('present_research_answer', {'items': [],
                    'search_queries': [{'gap_id': gap['gap_id'], 'query': alternative_query}
                                       for gap in gaps if gap['subject'] is None]})
            if second_batch and recent in pages and replacement not in pages:
                if any(url in pages for url in misses):
                    return call('present_research_answer', {'items': []})
                if gaps:
                    gap, = [gap for gap in gaps if gap['subject'] is None]
                    assert gap['remaining_items'] == 1
                    return call('present_research_answer', {'items': [],
                        'search_queries': [{'gap_id': gap['gap_id'], 'query': discovery_query}]})
            if initial_cache and gaps and recent not in pages:
                return call('present_research_answer', {'items': []})
            if mode == 'shortlist-count' and recent in pages:
                assert [tool['name'] for tool in options['tools']] == ['present_research_answer']
            if mode == 'captured-destination-next' and recent in pages and replacement not in pages:
                assert [tool['name'] for tool in options['tools']] == ['present_research_answer']
                return call('present_research_answer', {'items': [],
                    'destination_checks': [{'outcome': 'films', 'url': dest} for dest in (first, replacement)]})
            if gaps and destination_mode and recent not in pages:
                publication, = [tool for tool in options['tools'] if tool['name'] == 'present_research_answer']
                assert 'destination_checks' in publication['input_schema']['properties']
                # A retained page with a missing field remains available to the writer.
                assert publication['input_schema']['properties']['items']['maxItems'] == 32
                assert any(block.startswith('Retained native document evidence') for block in blocks)
                link, = plan['unopened_item_links']
                named, = [gap for gap in gaps if gap['subject'] == title]
                assert link == {'url': recent, 'label': recent_title, 'gap_ids': [named['gap_id']]}
                return call('present_research_answer', {'items': [],
                    'destination_checks': [{'outcome': named['outcome'], 'url': link['url']}],
                    'search_queries': [{'gap_id': named['gap_id'], 'query': named_query}]})
            if gaps and mode == 'captured-destination-empty' and not queries:
                alternative, = [gap for gap in gaps if gap['subject'] is None]
                return call('present_research_answer', {'items': [],
                    'search_queries': [{'gap_id': alternative['gap_id'], 'query': discovery_query}]})
            if gaps and (mode == 'shortlist-count-captured' or refresh_count) and recent not in pages:
                if stalled_review:
                    publication, = options['tools']
                    max_items = publication['input_schema']['properties']['items']['maxItems']
                    if not self.repeated_review:
                        assert max_items > 0
                        self.repeated_review = True
                        return call('present_research_answer', {'items': []})
                    assert max_items == 0
                    gap, = [gap for gap in gaps if gap['subject'] is None]
                    assert gap['remaining_items'] == 2
                    return call('present_research_answer', {'items': [],
                        'search_queries': [{'gap_id': gap['gap_id'], 'query': query}
                                           for query in ((discovery_query,) if next_gap else (discovery_query, alternative_query))]})
                link, = plan['unopened_alternative_links']
                assert link.pop('evidence_ref')
                assert link == {'url': recent, 'label': recent_title, 'outcome': 'films'}
                self.before_open, = [gap['gap_id'] for gap in gaps if gap['subject'] is None]
                return call('present_research_answer', {'items': [],
                    'destination_checks': [{'outcome': link['outcome'], 'url': link['url']}]})
            if next_gap and gaps and recent in pages and replacement not in pages:
                gap, = [gap for gap in gaps if gap['subject'] is None]
                assert gap['remaining_items'] == 1
                publication, = options['tools']
                if publication['input_schema']['properties']['items']['maxItems']:
                    return call('present_research_answer', {'items': []})
                return call('present_research_answer', {'items': [],
                    'search_queries': [{'gap_id': gap['gap_id'], 'query': alternative_query}]})
            if gaps and refresh_count and recent in pages and not queries:
                updated = [gap for gap in gaps if gap['subject'] is None and gap['gap_id'] != self.before_open]
                if updated:
                    gap, = updated
                    return call('present_research_answer', {'items': [],
                        'search_queries': [{'gap_id': gap['gap_id'], 'query': discovery_query}]})
            if gaps and not destination_mode and recent not in pages:
                alternative, = [gap for gap in gaps if gap['subject'] is None]
                assert alternative['date_window'] == date_window
                if mode == 'shortlist-count-parallel':
                    assert alternative['remaining_items'] == 1
                    return call('present_research_answer', {'items': [],
                        'destination_checks': [{'outcome': 'films', 'url': first + '#一覧'}],
                        'search_queries': [
                        {'gap_id': alternative['gap_id'], 'query': q} for q in ('site:a.test/obsolete ' + alternative_query, 'site:b.test ' + discovery_query)]})
                if mode not in {'contradicted', 'contradicted-no-excerpt', 'outside-window', 'time-window', 'time-window-request-clock', 'no-initial-picks'} and not count_mode and not queries:
                    named, = [gap for gap in gaps if gap['subject'] == title]
                    return call('present_research_answer', {'items': [],
                        'search_queries': [{'gap_id': named['gap_id'], 'query': 'site:a.test 海辺の記録 2025' if mode == 'generated-site-filter' else named_query}]})
                assert all(gap['subject'] is None for gap in gaps)
                return call('present_research_answer', {'items': [],
                    'search_queries': [{'gap_id': alternative['gap_id'], 'query': discovery_query}]})
            if queries and not (initial_cache or overlap or next_gap) and (replacement if destination_mode or refresh_count else recent) not in pages:
                return call('present_research_answer', {'items': []})
            packet, = [block for block in blocks if block.startswith('Retained native document evidence')]
            documents = {doc['source_url']: doc for view in json.loads(packet.splitlines()[-2])
                         for doc in view.get('documents', ())}
            sources = ((recent, replacement) if stalled_review and replacement in pages else
                       (replacement if replacement in pages else recent if recent in documents else first,))
            if initial_cache or overlap:
                sources = [url for url in (first, recent, replacement) if url in documents]
            items = []
            for source in sources:
                doc = documents[source]
                quote = next(window for window in doc['text_windows'] if '。' in window['value'])
                fields = {'summary': {'status': 'supported', 'evidence': {'evidence_ref': quote['evidence_ref']}}}
                # A source window containing other listings needs an exact excerpt.
                if mode == 'captured-destination-listing' or '\n' in quote['value']:
                    fields['summary']['evidence']['quote'] = quote['value'].splitlines()[0]
                release = next((entry for entry in doc.get('structured_metadata', ()) if entry['label'] == '公開日'), None)
                if mode == 'section-replacement' and source == recent:
                    fields['release'] = {'status': 'supported', 'evidence': {
                        'evidence_ref': doc['section_records'][0]['detail_evidence_ref']}}
                if mode == 'metadata-explanation' and source == recent:
                    detail = next(row for row in doc['structured_metadata'] if row['label'] == 'Description')
                    fields['summary'] = {'status': 'supported', 'statement': '街の移り変わりを描いた作品です。',
                                         'evidence': {'evidence_ref': detail['evidence_ref']}}
                if mode in {'contradicted', 'contradicted-no-excerpt'} and source == first:
                    if mode == 'contradicted-no-excerpt':
                        assert not any(w.get('passage_kind') == 'table_rows' for w in doc['text_windows'])
                        assert summary in quote['value']
                    key = 'available' if mode == 'contradicted-no-excerpt' else 'release'
                    fields[key] = {'status': 'contradicted', 'evidence': fields.pop('summary')['evidence']}
                if mode == 'wrong-page-proof' and source == first:
                    fields['release'] = {'status': 'supported', 'evidence': {
                        'evidence_ref': documents[guide]['text_windows'][0]['evidence_ref']}}
                if release:
                    fields['release'] = {'status': 'supported', 'evidence': {'evidence_ref': release['evidence_ref']}}
                items.append({'outcome': 'films', 'title': {'evidence_ref': doc['title_evidence_ref']}, 'fields': fields})
            if mode == 'shortlist-count-parallel' and not queries:
                return call('present_research_answer', {'items': items,
                    'destination_checks': [{'outcome': 'films', 'url': first + '#一覧'}]})
            return call('present_research_answer', {'items': items})

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        request = ('18時以降に公開された記録映画を 1 本、概要と一緒に教えて。' if time_window else
                   f'11月に公開された記録映画を {minimum} 本、概要と、見つかれば予告編も教えて。')
        if mode == 'contradicted-no-excerpt':
            request += '今も上映しているものだけ。'
        response = client.post('/api/chat', json={'conversation_id': 'web:qualification-discovery',
            'text': request})
        if mode == 'shortlist-count-empty':
            assert '2. Stop here' in response.json()['text']
            model.choosing_stop = True
            stopped = client.post('/api/chat', json={'conversation_id': 'web:qualification-discovery', 'text': '2'})
            assert stopped.status_code == 200 and stopped.json()['text'] == 'Okay, I’ll stop here.', stopped.text

    assert response.status_code == 200
    visible = response.json()['text']
    expected_queries = {
        'contradicted': [discovery_query],
        'contradicted-no-excerpt': [discovery_query],
        'outside-window': [discovery_query],
        'shortlist-count': [discovery_query],
        'shortlist-count-parallel': ['site:a.test ' + alternative_query, discovery_query],
        'shortlist-count-stalled-pages': [discovery_query],
        'shortlist-count-retry-query': [discovery_query, alternative_query],
        'shortlist-count-retry-read': [discovery_query, alternative_query],
        'shortlist-count-empty': [discovery_query],
        'shortlist-count-weak-source': [discovery_query],
        'shortlist-count-captured': [],
        'shortlist-count-refresh': [discovery_query],
        'shortlist-count-stalled-review': [discovery_query, alternative_query],
        'shortlist-count-next-gap': [discovery_query, alternative_query],
        'shortlist-count-initial-cache': [dated_initial_query],
        'shortlist-count-second-batch': [dated_initial_query, discovery_query + ' 2026-11-24'],
        'shortlist-count-overlap': [initial_query, discovery_query],
        'shortlist-count-overlap-404': [initial_query, discovery_query],
        'no-initial-picks': [discovery_query],
        'time-window': [discovery_query],
        'time-window-request-clock': [sent_discovery_query],
        'time-window-date-only': [named_query, discovery_query],
        'captured-destination': [],
        'captured-destination-next': [],
        'captured-destination-empty': [discovery_query],
        'captured-destination-review': [],
        'captured-destination-listing': [],
    }.get(mode, [named_query, discovery_query])
    if mode in {'contradicted', 'contradicted-no-excerpt'}:
        assert title not in visible and summary not in visible, visible
    if mode == 'section-replacement':
        assert '新しい街の記録を辿ります。' in visible, visible
    if mode == 'metadata-explanation':
        assert '街の移り変わりを描いた作品です。' in visible and '都市の変遷を追う。' not in visible, visible
    if mode == 'wrong-page-proof':
        plan = next(plan for _, plan, _ in planning_packets if plan.get('missing_evidence'))
        named, = [gap for gap in plan['missing_evidence'] if gap['subject'] == title]
        assert named['previous_evidence_issue'] == 'different_source'
        assert all('previous_evidence_issue' not in gap for gap in plan['missing_evidence'] if not gap['subject'])
    if mode == 'shortlist-count-parallel' or initial_cache or overlap:
        assert sorted(queries) == sorted(expected_queries)
    else:
        assert queries == expected_queries, (visible, planning_packets)
    if weak_source:
        assert pages == [first, guide, recent]
        assert title in visible and summary in visible and '2026-11-24' in visible
        assert sum(bool(plan.get('missing_evidence')) for _, plan, _ in planning_packets) == 1
    elif mode in {'no-alternative', 'shortlist-count-empty'}:
        assert pages == [first, guide] and summary in visible
        assert recent_title not in visible
    else:
        expected_pages = [first, guide, other, recent] if stalled_review or initial_cache or partial_batch or mode == 'shortlist-count-retry-read' else [first, guide, recent]
        if stalled_pages:
            expected_pages = [first, guide, *misses, recent]
        if second_batch:
            assert replacement_title in visible, (pages, visible)
            expected_pages.extend([*misses, replacement])
        if mode in {'captured-destination-empty', 'captured-destination-next'} or refresh_count:
            expected_pages.append(replacement)
        if initial_cache or overlap:
            assert model.calls == 2 and len(pages) == len(set(pages))
            assert sorted(pages) == sorted(expected_pages)
            if initial_cache and not second_batch:
                assert pages == expected_pages
        else:
            assert pages == expected_pages
        assert recent_title in visible and '2026-11-24' in visible, (
            visible, planning_packets, [(row.get('compact_research_handoff_skip'), row.get('compact_research_projection'))
                for row in runtime.store.list_recent_conversation_events('web:qualification-discovery',
                                                                         event_type='conversation.model_timing')])
        if refresh_count:
            assert replacement_title in visible
    assert '予告編' in visible and '2026-11-25' not in visible
    if destination_mode:
        turn, = runtime.store.list_recent_conversation_events('web:qualification-discovery',
                                                              event_type='conversation.chat_turn')
        assert turn['response_fulfilled'] is True
    if mode in {'shortlist-count-retry-query', 'shortlist-count-retry-read'}:
        reviews = runtime.store.list_recent_conversation_events('web:qualification-discovery',
            event_type='conversation.research_items_verified')
        assert reviews[-1]['complete_items'] == reviews[-1]['rendered_items'] == minimum
    if count_mode:
        assert title in visible
        turn = next(row for row in runtime.store.list_recent_conversation_events('web:qualification-discovery',
                     event_type='conversation.chat_turn') if row['user_message'] != '2')
        assert turn['response_fulfilled'] is (mode not in {'shortlist-count-empty', 'shortlist-count-weak-source'})

    if time_window:
        assert '2026-11-24, 10:30 PM UTC+09:00' in visible
        assert '15:00' not in visible and '3:00 PM' not in visible
        assert title not in visible, visible
        turn, = runtime.store.list_recent_conversation_events('web:qualification-discovery',
                                                              event_type='conversation.chat_turn')
        assert turn['response_fulfilled'] is True


@pytest.mark.parametrize(('language', 'include_guide', 'detail_sections', 'use_retained_search'), [
    ('ja', False, False, False), ('en', False, False, False), ('ja', True, False, False),
    ('ja', False, 'site-title', False),
    ('ja', False, True, False), ('en', False, False, True), ('en', False, False, 'split-ranking'), ('ja', False, 'related', False), ('en', 'collection', False, False),
    ('en', False, 'second-source', False), ('en', False, 'heading-source', False), ('en', False, 'publisher-lines', False), ('en', False, 'blocked-search', False),
    ('ja', False, 'where', False), ('en', False, 'where', False), ('ja', False, 'open-search', False),
    ('ja', False, 'direct-search', False), ('ja', False, 'inferred-page', False),
    ('ja', False, 'covered', False), ('ja', False, 'nested-passage', False), ('ja', False, 'repeated-h1', False), ('ja', False, 'repeated-title', False), ('ja', False, 'direct-title', False), ('ja', False, 'title-as-page', False), ('ja', False, 'body-as-page', False),
    ('ja', False, 'repeated-address', False), ('ja', False, 'repeated', False), ('ja', False, 'row-headers', False), ('ja', False, 'branches', False), ('ja', False, 'optional', False),
])
def test_shop_shortlist_source_instructions_do_not_gate_supported_picks(tmp_path, monkeypatch, language,
                                                                       include_guide, detail_sections, use_retained_search):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_search_plugin
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
    monkeypatch.setenv('NULLION_PROVIDER_BINDINGS', 'search_plugin=brave_search_provider')
    monkeypatch.setenv('NULLION_BRAVE_SEARCH_API_KEY', 'fixture-key')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        'shop-discovery-fixture', GLOBAL_PERMISSION_PRINCIPAL, BoundaryKind.OUTBOUND_NETWORK,
        PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    subject, location_quote, method, source_quote = (
        ('ベーグルはどこで買えますか？', 'どこで', '各店舗のページを確認してください。', '店舗のページ')
        if language == 'ja' else
        ('Where can I get bagels?', 'Where', 'Check the actual shop pages.', 'actual shop pages')
    )
    independent = detail_sections == 'open-search'
    direct = detail_sections == 'direct-search'
    inferred = detail_sections == 'inferred-page'
    where = inferred or detail_sections == 'where' or independent or direct
    if where:
        detail_sections = False
    covered = detail_sections == 'covered'
    if covered:
        subject += ' 3 件'
        detail_sections = False
    optional = detail_sections == 'optional'
    if optional:
        detail_sections = False
    hours_request = '営業時間も教えて。' if language == 'ja' else 'Include opening hours.'
    # Retained discovery must start one short of the default. Other scenarios
    # keep a fourth candidate to cover surplus and incomplete rows.
    names = ('Harbor Bakery', 'North Mill', 'Little Hearth', 'Juniper Bakehouse')
    shops = {
        f'https://bakery-{index}.test/shop': (name, f'{index * 11} Cedar Avenue')
        for index, name in enumerate(names[:3] if use_retained_search else names, 1)
    }
    foreign = 'https://catalog.test/shop'
    foreign_address = '42 avenue du Quai, Montréal, Québec'
    sources = {url: (name, f'{address}\nSesame bagel · Poppy bagel')
               for url, (name, address) in shops.items()}
    site_title = detail_sections == 'site-title'
    if site_title:
        from urllib.parse import urlsplit
        detail_sections = False
        sources = {url: (f'{urlsplit(url).hostname.upper()}: {name}', text)
                   for url, (name, text) in sources.items()}
    guide = 'https://catalog.test/guide'
    guide_title = '近所のベーグル店おすすめ一覧'
    if include_guide:
        sources[guide] = (guide_title, '近所で人気の店をまとめました。')
    if language == 'en':
        sources[foreign] = ('Shop online | Cedar Bakehouse',
                            'Navigation\nCedar Bakehouse\n' + foreign_address + '\n'
                            + 'Sesame bagels and opening hours are available from the shop page. ' * 140)
    if use_retained_search == 'split-ranking':
        # The lexical winner repeats the query but is outside the requested area.
        sources[foreign] = (subject + ' Opening hours', sources[foreign][1])
    repeated_address = detail_sections == 'repeated-address'
    if repeated_address:
        detail_sections = False
        for url, (name, address) in shops.items():
            sources[url] = (name, f'{address}\n店舗所在地：{address}')
    nested = detail_sections == 'nested-passage'
    repeated_h1 = detail_sections == 'repeated-h1'
    direct_title = detail_sections in ('direct-title', 'title-as-page', 'body-as-page')
    repeated_title = direct_title or detail_sections == 'repeated-title'
    repeated = nested or repeated_h1 or repeated_title or detail_sections == 'repeated'
    if repeated:
        detail_sections = False
        for url, (name, address) in shops.items():
            sources[url] = ('ご案内', f'{name}\n{name} — {address}')
            if repeated_h1 or repeated_title:
                sources[url] = (name + ' - 施設紹介', f'{name}\n{name} のご案内\n当日焼き上げ\n{address}')
    branches = detail_sections == 'branches'
    if branches:
        detail_sections = False
        subject += ' Cedar Avenue'
        for url, (name, address) in shops.items():
            sources[url] = (name, ('店舗案内\n商品とサービス\n' + 'お知らせとメニューの詳細。' * 110
                                  + f'\n住所：{address}\n' + '別店舗のご案内。' * 240))
    attributes = detail_sections == 'row-headers'
    if attributes:
        detail_sections = False
    heading_source = detail_sections == 'heading-source'
    publisher_lines = detail_sections == 'publisher-lines'
    if heading_source or publisher_lines:
        detail_sections = 'second-source'
    blocked = detail_sections == 'blocked-search'
    lookup = 'Harbor Bakery 営業時間'
    if blocked:
        detail_sections = 'second-source'
    if detail_sections == 'second-source':
        sources[foreign] = ('Harbor Bakery | 日程', '案内\n地図とアクセス\n月曜日 09:00–18:00')
    if publisher_lines:
        sources[foreign] = ('日程 — Harbor Bakery', '案内\n\nHarbor Bakery の営業時間は\n月曜日 09:00–18:00')
    reads, queries = [], []
    if optional:
        hours_request = ''
    identity_only = set(tuple(shops)[:2]) if language == 'ja' and not include_guide and not attributes and not branches and not repeated and not repeated_address else set()

    if where:
        identity_only = set()
        hours_request = ''
    if covered:
        identity_only = {next(iter(shops))}
        hours_request = ''

    expected_queries = (['site:a.test 店舗', subject] if independent else
                        [subject, 'site:c.test 支店'] if direct else [subject])

    if blocked:
        expected_queries.append(lookup)

    def search(query, _limit):
        queries.append(query)
        if independent and query != subject:
            return []
        if blocked and query == lookup:
            from urllib.error import HTTPError
            raise HTTPError('https://search.test/', 402, 'Payment Required', {}, None)
        return [{'url': url, 'title': name, 'snippet': 'Bagels and counter service'}
                for url, (name, _) in sources.items()]

    def read(invocation):
        urls = tuple(page['url'] for page in invocation.arguments['pages'])
        reads.append(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'page_url': url, 'requested_url': url, 'read_kind': 'text', 'status': 'completed'}
                      for url in urls],
            'documents': [{'url': url, 'document_title': sources[url][0], 'text': sources[url][1],
                           **({'primary_heading': shops[url][0], 'publisher_article': True,
                               'headings': [{'level': 1, 'text': shops[url][0]}]}
                              if repeated_h1 else {}),
                           **({'publisher_site_name': 'Harbor Bakery'}
                              if publisher_lines and url == foreign else {}),
                           **({'document_title': '日程', 'primary_heading': 'Harbor Bakery',
                               'headings': [{'level': 1, 'text': 'Harbor Bakery'}]}
                              if heading_source and url == foreign else {}),
                           **({'table_text': '住所\t' + shops[url][1] + '\n商品\tSesame bagel',
                               'table_headers': [{'offset': 0, 'columns': [], 'row_headers': True}]}
                              if attributes else {}),
                           **({'observed_title': sources[url][0], 'observed_text': sources[url][1]}
                              if url in identity_only else {}),
                           **({('publisher_collection' if include_guide == 'collection' else 'publisher_article'): True, 'section_records': [
                               {'title': name, 'detail': address, 'url': item_url}
                               for item_url, (name, address) in list(shops.items())[:2]] + [
                                   {'title': '案内', 'detail': '近所で人気の店をまとめました。', 'page_section': True}],
                               } if url == guide else {}),
                           **({'section_records': [
                               {'title': '設備', 'detail': '持ち帰りカウンター', 'url': url + ('/counter' if detail_sections == 'related' else '#counter')},
                               {'title': '商品', 'detail': '当日焼き上げ', 'url': url + ('/products' if detail_sections == 'related' else '#products')},
                           ]} if detail_sections and not (publisher_lines and url == foreign) else {}),
                           'atomic_text_capture': True} for url in urls],
        })

    registry = ToolRegistry()
    monkeypatch.setattr('nullion.providers.resolve_plugin_provider_kwargs', lambda **_: {'web_searcher': search})
    if blocked:
        from nullion import chat_backend
        from io import BytesIO
        monkeypatch.setattr(chat_backend.urllib.request, 'urlopen', lambda *args, **kw: BytesIO(b'<html/>'))
        monkeypatch.setattr(chat_backend.socket, 'getaddrinfo',
                            lambda *args, **kw: [(2, 0, 0, '', ('8.8.8.8', 443))])
    register_search_plugin(registry, web_searcher=search)
    registry.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema=page_read_batch_schema()), read)

    class Model:
        calls = 0

        def create(self, **options):
            try:
                return self.respond(**options)
            except Exception as exc:
                if not hasattr(self, "error"):
                    self.error = exc
                raise

        def respond(self, **options):
            if reply := workflow_provider_reply(options, completion=False):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages', 'web_search'], 'required_tool_names': ['browser_read_pages'],
                    'initial_public_search': [{'query': q, 'outcome': 'shops', 'fields': []}
                                              for q in (['site:a.test/unknown 店舗', 'site:b.test ' + subject] if independent else expected_queries)],
                    'required_outcomes': [
                        {'id': 'shops', 'description': subject if branches else 'Shops for the requested category', 'itemized': {
                            **({'minimum': 3, 'minimum_request_excerpt': '3'} if covered else {}),
                            'allow_alternative_items': True,
                            **({} if inferred else {'research_context_excerpts': [subject] if where else [subject, method]}),
                            **({'answer': {'id': 'address', 'label': 'Address', 'request_excerpt': location_quote}}
                               if where else {}),
                            'fields': [
                                {'id': 'reason', 'label': '特徴', 'role': 'optional_if_available', 'presentation': 'synthesis'},
                                {'id': 'page', 'kind': 'source_link', 'role': 'optional_if_available',
                                 **({'request_excerpt': location_quote} if inferred else {}), 'label': 'Shop page',
                                 'link_authority': 'item_page'},
                            ] if where else [
                                {'id': 'area', 'label': 'In the saved neighborhood',
                                 'role': 'optional_if_available', 'request_excerpt': location_quote},
                                {'id': 'confirmation', 'label': 'Category confirmed on the shop page',
                                 'role': 'optional_if_available', 'request_excerpt': source_quote},
                                {'id': 'address', 'label': 'Address', 'required': covered,
                                 'request_excerpt': location_quote},
                                *([] if covered else [{'id': 'reason', 'label': '特徴', 'presentation': 'synthesis', 'required': False}]
                                  if optional else [{'id': 'hours', 'label': 'Opening hours', 'request_excerpt': hours_request}]),
                                {'id': 'page', 'kind': 'source_link', 'label': 'Shop page',
                                 'link_authority': 'supporting_source' if include_guide else 'item_page'},
                            ],
                        }},
                        *([] if where else [{'id': 'coverage', 'kind': 'read_coverage', 'required': False, 'description': 'Report source coverage'}]),
                    ]})
            assert self.calls == 2 and reads
            assert {tool['name'] for tool in options['tools']} == {'present_research_answer'}
            packet, = [part['text'] for message in options['messages'] for part in message['content']
                       if part.get('text', '').startswith('Retained native document evidence')]
            documents = [doc for view in json.loads(packet.splitlines()[-2]) for doc in view.get('documents', ())]
            if foreign in sources and not include_guide:
                decoy = next(doc for doc in documents if doc['source_url'] == foreign)
                if detail_sections != 'second-source':
                    assert any(foreign_address in window['value'] for window in decoy['text_windows'])
            if include_guide:
                guide_document = next(doc for doc in documents if doc['source_url'] == guide)
                items_schema = next(tool for tool in options['tools'] if tool['name'] == 'present_research_answer')
                candidates = items_schema['input_schema']['properties']['items']['items']['properties']['candidate_id']['enum']
                assert guide_document['publisher_collection' if include_guide == 'collection' else 'publisher_article'] is True
                assert guide_document['title_evidence_ref'] not in candidates
                if include_guide != 'collection':
                    assert all(row['title'] != '案内' for row in guide_document.get('section_records', ()))
                    assert any('近所で人気' in row['value'] for row in guide_document['text_windows'])
            def address_reference(doc):
                if repeated_address:
                    address = shops[doc['source_url']][1]
                    return {**capture_proof(doc, address), 'context': f'店舗所在地：{address}'}
                address = shops[doc['source_url']][1]
                if not branches and not repeated:
                    return capture_proof(doc, address)
                window = next(w for w in doc['text_windows'] if address in w['value'])
                if nested:
                    passage = next(p for p in window['passages'] if address in p['value'])
                    return {'evidence_ref': passage['evidence_ref']}
                return {'evidence_ref': window['evidence_ref'], 'quote': address}

            submission = {'items': [
                {'outcome': 'shops',
                 **({'title': capture_proof(doc, shops[doc['source_url']][0])} if repeated else
                    {'candidate_id': doc['title_evidence_ref']} if include_guide
                    else {'title': {'evidence_ref': doc['title_evidence_ref'],
                                    **({'quote': '誤った名称'} if doc['source_url'] in identity_only else {})}}),
                 'fields': ({'page': {'status': 'supported', 'evidence': {
                     'evidence_ref': doc['opened_source_evidence_ref']}}}
                    if doc['source_url'] in identity_only else {'address': {'status': 'supported', 'evidence': address_reference(doc)}})}
                for doc in documents if doc['source_url'] in shops
            ]}
            if direct_title:
                for item, doc in zip(submission['items'], documents, strict=True):
                    page = doc['opened_source_evidence_ref']
                    if detail_sections == 'title-as-page':
                        page = doc['title_evidence_ref']
                    elif detail_sections == 'body-as-page':
                        page = doc['text_windows'][0]['evidence_ref']
                    item['fields']['page'] = {'status': 'supported', 'evidence': {'evidence_ref': page}}
            if detail_sections == 'second-source':
                item = next(item for item in submission['items'] if item['title']['evidence_ref'] ==
                            next(doc['title_evidence_ref'] for doc in documents if doc['source_url'] == next(iter(shops))))
                item['fields']['hours'] = {'status': 'supported',
                    'source_title_ref': decoy['primary_heading_evidence_ref' if heading_source else 'title_evidence_ref'],
                    'evidence': capture_proof(decoy, '月曜日 09:00–18:00')}
            return call('present_research_answer', submission)

    model = Model()
    conversation = f'web:shortlist-source-directions-{language}'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation, 'text': subject if where else f'{subject} {method} {hours_request}'})
    if hasattr(model, "error"):
        raise model.error
    assert response.status_code == 200, response.text
    visible = response.json()['text']
    if site_title:
        for url, (name, _) in shops.items():
            assert name in visible and url in visible
            assert f'{urlsplit(url).hostname.upper()}: ' not in visible
    assert model.calls == 2
    assert sorted(queries) == sorted(expected_queries)
    assert len(reads) == 1
    assert sorted(reads[0]) == sorted((*shops, guide) if include_guide else sources)
    if covered or where:
        timing = next(event for event in runtime.store.list_recent_conversation_events(
            conversation, event_type='conversation.tool_timing') if event.get('tool_name') == 'request_tool_scope')
        assert timing['outcome_field_decisions'] == ({'optional': 1, 'primary': 1} if where else {'optional': 2, 'detail_excerpt': 1})
        assert timing['outcome_count_decisions'] == {'count_quoted' if covered else 'count_default': 1}
        if inferred:
            assert 'outcome_link_decisions' not in timing
            assert 'Keep looking' not in visible
        assert location_quote not in json.dumps(timing, ensure_ascii=False)
        assert runtime.store.list_recent_conversation_events(
            conversation, event_type='conversation.chat_turn')[0]['response_fulfilled'], visible
        for url, (name, address) in shops.items():
            assert (name in visible) == (url not in identity_only), visible
            if url not in identity_only:
                assert address in visible and url in visible
        return
    assert all(name in visible and url in visible for url, (name, _) in shops.items()), visible
    assert all(address in visible for url, (_, address) in shops.items() if url not in identity_only), visible
    if direct_title:
        from urllib.parse import urlsplit
        assert all(f'[{urlsplit(url).hostname}]({url})' in visible for url in shops), visible
    assert '誤った名称' not in visible
    assert 'Unconfirmed leads' not in visible, visible
    if optional:
        assert 'Keep looking' not in visible
    else:
        assert '1. Keep looking with the same requirements' in visible and '2. Stop here' in visible
    hours_gap = ('Opening hours (3/4)' if detail_sections == 'second-source'
                 else '**Details not confirmed:** Opening hours')
    assert visible.count(hours_gap) == (0 if optional else 1), visible
    turn, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'] is optional
    if detail_sections == 'second-source':
        assert foreign in visible and visible.count('月曜日 09:00–18:00') == 1
        assert visible.index('Harbor Bakery') < visible.index('月曜日 09:00–18:00') < visible.index('North Mill')
    else:
        assert foreign not in visible
    assert guide_title not in visible
    if include_guide:
        assert '[Shop page](' not in visible
    scope = next(row['output'] for row in turn['tool_results'] if row['tool_name'] == 'request_tool_scope')
    outcomes = {row['id']: row for row in scope['request_outcomes']['outcomes']}
    assert outcomes['shops']['itemized']['minimum'] == 3
    fields = outcomes['shops']['itemized']['fields']
    assert [field['id'] for field in fields if field['required']] == ([] if optional else ['hours'])
    assert not any(field.get('qualifies_item') for field in fields)
    assert not outcomes['coverage']['required']

@pytest.mark.parametrize(('alternate_is_empty', 'search_payment_required', 'builtin_fallback', 'shell_page', 'second_alternate', 'named_subjects'), [
    (False, False, False, False, False, False), (True, False, False, False, False, False),
    (True, True, False, False, False, False), (False, True, True, False, False, False),
    pytest.param(False, False, False, False, False, 'failed-page', id='failed-page'),
    pytest.param(False, True, 'empty-first', False, False, False, id='empty-first'),
    pytest.param(False, True, 'empty-code', False, False, False, id='empty-code'),
    (False, False, False, True, False, False), (True, False, False, False, True, False),
    (True, False, False, False, True, True), (True, False, False, False, False, True),
    (True, False, False, False, True, 'shared'), (True, False, False, False, True, 'combined'),
    (True, False, False, False, True, 'publisher-section'),
    (True, False, False, False, True, 'generic-title'),
    (True, False, False, False, True, 'parent-hint'),
    (True, False, False, False, True, 'linked-label'),
    (True, False, False, False, True, 'unlinked-spec'),
    (True, False, False, False, True, 'linked-detail'),
    (True, False, False, False, True, 'named-review'),
    (True, False, False, False, True, 'publisher-id'), (True, False, False, False, True, 'publisher-name'),
    (True, False, False, False, True, 'detail'), (True, False, False, False, True, 'tab-title'),
    (True, False, False, False, True, 'explanation'), (True, False, False, False, True, 'specifications'),
    (True, False, False, False, True, 'publisher-specifications'), (True, False, False, False, True, 'manual'),
])
def test_named_comparison_reuses_ranked_results_after_empty_source(
    tmp_path, monkeypatch, alternate_is_empty, search_payment_required, builtin_fallback, shell_page, second_alternate,
    named_subjects,
):
    from urllib.error import HTTPError

    from fastapi.testclient import TestClient
    from nullion import providers
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               register_search_plugin)
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    failed_page = named_subjects == 'failed-page'
    if failed_page:
        named_subjects = False
    code_mode = builtin_fallback == 'empty-code'
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if code_mode else 'off')
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
    monkeypatch.setenv('NULLION_PROVIDER_BINDINGS', 'search_plugin=brave_search_provider')
    monkeypatch.setenv('NULLION_BRAVE_SEARCH_API_KEY', 'local-fixture-key')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('comparison-fixture', GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    engine, camera, third_model = '風の機種', '月の機種', '星の機種'
    if named_subjects == 'manual':
        engine += ' AX-710'
    subjects = [{'name': f'北側 {name}', 'evidence_name': name} for name in (engine, camera, third_model)]
    display_names = [subject['name'] for subject in subjects] if named_subjects else (engine, camera, third_model)

    first, empty, alternate, irrelevant, third = [f'https://example.test/{path}'
        for path in ('first', 'empty', 'alternate', 'irrelevant', 'third')]
    if named_subjects == 'manual':
        first, irrelevant = 'https://example.com/1', 'https://docs.example.com/ax710_b800/guide.html'
    names = {first: engine, empty: camera, alternate: camera, irrelevant: engine, third: third_model}
    if named_subjects == 'manual':
        names[irrelevant] = '仕様'
    facts = {first: '約90分', alternate: '約120分', third: '約75分'}
    empty_sources = set() if shell_page else {empty}
    if alternate_is_empty:
        empty_sources.add(alternate)
        del facts[alternate]
    second = 'https://example.test/specifications'
    camera_results = [empty, alternate]
    if second_alternate:
        camera_results.append(second)
        if named_subjects == 'generic-title':
            names[alternate] = '仕様'
        names[second] = camera
        facts[second] = '約120分'
    feature = '省エネ設計'
    page_detail = named_subjects in ('linked-label', 'unlinked-spec', 'linked-detail', 'detail', 'tab-title', 'explanation', 'publisher-id', 'publisher-name')
    explanation = '電池を別途用意する必要があります。'
    promotion = 'カートに入れる・会員登録・送料無料'
    supplementary_fact = '電池は別売り' + (promotion if named_subjects == 'explanation' else '')
    sibling_fact = '別機種用の充電池'
    initial_urls = [first, empty, third, *([irrelevant] if named_subjects else [])]
    if named_subjects:
        facts[irrelevant] = '約91分'
        if named_subjects == 'named-review':
            names[irrelevant] = '比較記事'

        if named_subjects in ('specifications', 'publisher-specifications'):
            names[irrelevant] = f'仕様 | {engine} | 日本'
    reads, searches, fallback_searches = [], [], []

    queries = [f'site:example.test {model}' if builtin_fallback else model for model in (engine, camera, third_model)]

    retry = code_mode or builtin_fallback == 'empty-first'
    discovery = [f'site:example.test/old {model}' for model in (engine, camera, third_model)] if retry else queries
    if named_subjects == 'manual':
        discovery = [{'query': name + ' 仕様', 'outcome': 'comparison', 'fields': ['tradeoff']}
                     for name in queries]
        queries = [*display_names, *(row['query'] for row in discovery)]
    if named_subjects == 'combined':
        queries = display_names
        discovery = [{'query': q, 'outcome': 'comparison', 'fields': ['time']}
                     for q in (engine, f'{camera} {third_model}')]

    def search(query, _limit):
        searches.append(query)
        if named_subjects in ('combined', 'manual'):
            query = subjects[queries.index(query) % len(subjects)]['evidence_name']
        if search_payment_required:
            raise HTTPError('https://search.test/', 402, 'Payment Required', {}, None)
        return search_records(query)

    def search_records(query):
        urls = {engine: [first, irrelevant], camera: camera_results, third_model: [third]}[query]
        return [{'url': url, 'title': names[url], 'snippet': facts.get(url, '製品仕様')} for url in urls]

    def read(invocation):
        urls = [page['url'] for page in invocation.arguments['pages']]
        reads.append(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'requested_url': url, 'page_url': url, 'read_kind': 'text',
                       **({'status': 'failed', 'failure_reason': 'source_error' if failed_page else 'source_empty'} if url in empty_sources
                          else {'status': 'completed'})} for url in urls],
            'documents': [{'url': url, 'document_title': names[url] if url in facts else '製品サポート',
                           'text': facts.get(url, '言語と地域を選択してください。')
                           + (f'\n{feature}' if named_subjects and url == first else '')
                           + (f'\n{engine} — {supplementary_fact}。{third_model} — {sibling_fact}。'
                              if named_subjects == 'named-review' and url == irrelevant else
                              f'\n{supplementary_fact}' if named_subjects and url == irrelevant else ''),
                           **({'publisher_article': True} if named_subjects == 'named-review' and url == irrelevant else {}),
                           **({'captured_subject_id': first + '#item',
                               'structured_metadata': [{'label': 'Name', 'value': engine}]}
                              if named_subjects == 'publisher-name' and url == first else {}),
                           **({'captured_subject_id': first + '#item'} if (named_subjects in ('publisher-id', 'publisher-specifications', 'manual') and url == first
                               or named_subjects == 'publisher-section' and url in (first, irrelevant)) else {}),
                           **({'observed_title': engine,
                               'observed_text': facts[first]}
                              if named_subjects == 'detail' and url == first else {}),
                           **({'section_records': [
                               {'title': '仕様', 'url': first + '/details', 'detail': f'{engine} — {supplementary_fact}'}
                               if named_subjects == 'linked-detail' else
                               {'title': supplementary_fact, 'url': first + '/info', 'detail': supplementary_fact}
                               if named_subjects == 'linked-label' else
                               {'title': '仕様', 'detail': supplementary_fact} if named_subjects == 'unlinked-spec' else
                               {'title': '仕様', 'page_section': True, 'detail': supplementary_fact if page_detail or named_subjects == 'publisher-section' else f'{engine} — {supplementary_fact}'},
                               {'title': '関連機種', 'page_section': True, 'detail': f'{third_model} — {sibling_fact}'},
                           ]} if named_subjects and url == (first if page_detail else irrelevant) else {}),
                           'atomic_text_capture': True} for url in urls if url not in empty_sources],
        })

    registry = ToolRegistry()
    if builtin_fallback:
        from io import BytesIO
        from urllib.parse import parse_qs, urlsplit
        from xml.etree import ElementTree as ET
        from nullion import chat_backend

        class Feed(BytesIO):
            headers = {}

        def fetch(request, **kwargs):
            parsed = urlsplit(request.full_url)
            if parsed.hostname == 'html.duckduckgo.com':
                return Feed(b'<html></html>')
            assert parsed.hostname == 'www.bing.com'
            params = parse_qs(parsed.query)
            assert params['format'] == ['rss']
            query, = params['q']
            fallback_searches.append(query)
            feed = ET.Element('rss', version='2.0')
            channel = ET.SubElement(feed, 'channel')
            offsite = {'url': 'https://unrelated.test/auto', 'title': '車', 'snippet': '車の仕様'}
            hits = [] if retry and query in discovery else search_records(query.removeprefix('site:example.test '))
            for row in [offsite, *hits]:
                item = ET.SubElement(channel, 'item')
                for name, key in [('title', 'title'), ('link', 'url'), ('description', 'snippet')]:
                    ET.SubElement(item, name).text = row[key]
            return Feed(ET.tostring(feed, encoding='utf-8'))

        monkeypatch.setattr(providers, '_brave_web_search', search)
        monkeypatch.setattr(chat_backend.urllib.request, 'urlopen', fetch)
        monkeypatch.setattr(chat_backend.socket, 'getaddrinfo',
                            lambda *args, **kwargs: [(2, 0, 0, '', ('8.8.8.8', 443))])
    else:
        monkeypatch.setattr(providers, 'resolve_plugin_provider_kwargs', lambda **_: {'web_searcher': search})
    searcher = providers.resolve_plugin_provider_kwargs(plugin_name='search_plugin',
        provider_name='brave_search_provider')['web_searcher']
    register_search_plugin(registry, web_searcher=searcher)
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema=page_read_batch_schema()), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=False):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                scope = next(tool for tool in options['tools'] if tool['name'] == 'request_tool_scope')
                assert 'exact subject name and key requested facts' in scope['input_schema']['properties']['initial_public_search']['description']
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages', 'web_search'], 'required_tool_names': ['browser_read_pages'],
                    'initial_public_search': discovery,
                    'required_outcomes': [{'id': 'comparison', 'description': '撮影可能時間を比較', 'itemized': {
                        'minimum': 3, 'item_sources': [{'title': camera, 'urls': [empty]}],
                        **({'requested_subjects': subjects} if named_subjects else {}),
                        'fields': [{'id': 'time', 'label': '撮影可能時間'}, *(
                            [{'id': 'tradeoff', 'label': '付属品', 'required': False},
                             {'id': 'battery', 'label': '電池', 'required': False},
                             *([{'id': 'direct', 'label': '製品情報', 'kind': 'source_link',
                                 'link_authority': 'item_page', 'required': True,
                                 'role': 'required_detail', 'request_excerpt': '製品情報のリンク',
                                 'applies_to': [display_names[0]]}] if named_subjects == 'manual' else []),
                             {'id': 'maker', 'label': '製品ページ', 'kind': 'source_link',
                              'link_authority': 'publisher', 'required': False}] if named_subjects else [])],
                    }}]})
            if retry and self.calls == 2:
                arguments = {'queries': queries, 'independent_queries': True}
                if code_mode:
                    return call('code_mode', {'tool_names': ['web_search'],
                        'code': f"call_tool('web_search', {arguments!r})"})
                assert 'web_search' in {tool['name'] for tool in options['tools']}
                return call('web_search', arguments)
            if not named_subjects and self.calls == 2 + int(retry):
                arguments = {'independent_pages': True, 'pages': [{'url': url, 'read_kind': 'text'} for url in initial_urls]}
                if code_mode and 'code_mode' in {tool['name'] for tool in options['tools']}:
                    return call('code_mode', {'tool_names': ['browser_read_pages'],
                        'code': f"call_tool('browser_read_pages', {arguments!r})"})
                return call('browser_read_pages', arguments)
            before_alternate = shell_page and self.calls == 3
            if named_subjects:
                assert self.calls == 2
                assert {tool['name'] for tool in options['tools']} == {'present_research_answer'}
                opened = [url for batch in reads for url in batch]
                assert len(opened) == len(set(opened))
                assert set(initial_urls) <= set(opened)
                assert (second if second_alternate else alternate) in opened
            else:
                assert reads == ([initial_urls] if before_alternate or
                                 (search_payment_required and not builtin_fallback)
                                 else [initial_urls, camera_results[1:]])
            packet, = [part['text'] for message in options['messages'] for part in message['content']
                       if part.get('text', '').startswith('Retained native document evidence')]
            documents = {document['source_url']: document for view in json.loads(packet.splitlines()[-2])
                         for document in view.get('documents', ())}
            items = [{
                'outcome': 'comparison', 'title': {'evidence_ref': documents[url]['title_evidence_ref']},
                'fields': {'time': {'status': 'supported', 'evidence': {
                    'evidence_ref': documents[url]['text_windows'][0]['evidence_ref'], 'quote': facts[url]}}},
            } for url in facts if url in documents]
            if named_subjects:
                from jsonschema import Draft202012Validator

                assert 'Passages carry their own page identity' in options['system']
                assert any('Use one item per subject' in block.get('text', '')
                           for message in options['messages'] for block in message['content'])
                definition = next(tool for tool in options['tools'] if tool['name'] == 'present_research_answer')
                validate = Draft202012Validator(definition['input_schema']).is_valid
                opened_source = documents[first]['opened_source_evidence_ref']
                candidate = items[0]['title']['evidence_ref']
                if named_subjects == 'publisher-name':
                    candidate = documents[first]['structured_metadata'][0]['evidence_ref']
                maker = {'status': 'supported', 'evidence': {'evidence_ref': opened_source}}
                item = {'outcome': 'comparison', 'candidate_id': candidate, 'fields': {'maker': maker}}
                assert validate({'items': [item]})
                bad_link = {**item, 'fields': {'maker': {**maker, 'evidence': {'evidence_ref': candidate}}}}
                assert not validate({'items': [bad_link]})
                items[0]['fields']['maker'] = maker
                supplementary = next(row for row in items
                    if row['title']['evidence_ref'] == documents[irrelevant]['title_evidence_ref'])
                if page_detail:
                    supplementary = items[0]
                if named_subjects in ('specifications', 'publisher-specifications', 'manual', 'named-review', 'parent-hint'):
                    proof = documents[irrelevant]['text_windows'][0]['evidence_ref']
                    items[0]['fields']['tradeoff'] = {'status': 'supported', 'evidence': {
                        'evidence_ref': proof, 'quote': supplementary_fact}}
                    if named_subjects == 'parent-hint':
                        items[0]['fields']['tradeoff'].update(statement=supplementary_fact,
                            source_title_ref=documents[first]['title_evidence_ref'], evidence={'evidence_ref': proof})
                    items.remove(supplementary)
                    if named_subjects == 'named-review':
                        items[0]['fields']['battery'] = {'status': 'supported', 'evidence': {
                            'evidence_ref': proof, 'quote': sibling_fact}}
                else:
                    sections = documents[first if page_detail else irrelevant]['section_records']
                    valid = next(row for row in sections if supplementary_fact in row['detail'])
                    sibling = next(row for row in sections if sibling_fact in row['detail'])
                    if named_subjects in ('shared', 'publisher-section'):
                        items.remove(supplementary)
                        supplementary = items[0]
                    supplementary['fields']['tradeoff'] = {'status': 'supported', 'evidence': {
                        'evidence_ref': valid['detail_evidence_ref'],
                        'quote': supplementary_fact}}
                    if named_subjects in ('linked-detail', 'linked-label'):
                        supplementary['fields']['tradeoff']['evidence'].pop('quote')
                        supplementary['fields']['tradeoff']['statement'] = supplementary_fact
                    if named_subjects == 'explanation':
                        supplementary['fields']['tradeoff']['evidence'].pop('quote')
                        supplementary['fields']['tradeoff']['statement'] = explanation
                    supplementary['fields']['battery'] = {'status': 'supported', 'evidence': {
                        'evidence_ref': sibling['detail_evidence_ref'], 'quote': sibling_fact}}
                items.append({**items[0], 'title': {
                    'evidence_ref': documents[first]['text_windows'][0]['evidence_ref'], 'quote': feature}})
                # Display names may include a brand absent from the native heading.
                items[0].pop('title')
                items[0].update(candidate_id=candidate, candidate_name=display_names[0])
            return call('present_research_answer', {'items': items,
                **({'search_queries': [{'query': camera + ' product specifications', 'subject': camera}]}
                   if search_payment_required and not builtin_fallback else {})})

    model = Model()
    conversation = 'web:comparison-empty-source'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation,
            'text': '、'.join(display_names) + 'の撮影可能時間を比較してください。'
                    + ('最初の機種には製品情報のリンクも。' if named_subjects == 'manual' else '')})
    assert response.status_code == 200, response.text
    visible = response.json()['text']
    expected_facts = [value for url, value in facts.items() if url != irrelevant]
    assert all(value in visible for value in (*expected_facts, engine, third_model)), response.text
    if named_subjects:
        assert visible.count(f'**{display_names[0]}**') == 1
        assert feature not in visible and facts[irrelevant] not in visible
        if named_subjects == 'explanation':
            assert explanation in visible and promotion not in visible
        else:
            assert supplementary_fact in visible
        assert sibling_fact not in visible
        label = '製品ページ'
        assert f'[{label}]({first})' in visible, visible

    expect_complete = not alternate_is_empty or second_alternate
    assert (camera in response.json()['text']) is expect_complete
    assert model.calls == (2 if named_subjects else 4 if shell_page or retry else 3)
    assert not runtime.store.list_recent_conversation_events(conversation, event_type='conversation.model_failure')
    if builtin_fallback:
        # A 402 suppresses only future calls to the denied provider in this turn.
        # Already running workers may complete, every query must still be answered.
        assert searches and set(searches) <= set(discovery)
        assert len(searches) <= len(discovery)
        assert sorted(fallback_searches) == sorted(discovery + queries if retry else queries)
    else:
        assert sorted(searches) == sorted(queries)
        assert not fallback_searches
    turn, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'] is expect_complete
    scope = next(row['output'] for row in turn['tool_results'] if row['tool_name'] == 'request_tool_scope')
    if retry:
        assert sum(row['tool_name'] == 'request_tool_scope' for row in turn['tool_results']) == 1
    if search_payment_required:
        assert sum(row['tool_name'] == 'web_search' for row in turn['tool_results']) == 1 + int(retry)
    assert not scope.get('outcome_validation_error')
    persisted = scope['request_outcomes']['outcomes'][0]['itemized']
    assert 'item_sources' not in persisted
    if named_subjects:
        assert persisted['requested_subjects'] == subjects
    if named_subjects == 'detail':
        events = runtime.store.list_recent_conversation_events(conversation,
            event_type='conversation.research_items_verified')
        assert any({'field': 'battery', 'reason': 'different_record', 'item_scope': 'page',
                    'proof_scope': 'section', 'count': 1} in event.get('unpublished_evidence_scopes', ())
                   for event in events)


@pytest.mark.parametrize('multi_use, price_role', [
    (False, None), (True, 'optional_if_available'), (True, 'requested_fact'), (True, 'required_detail'),
])
@pytest.mark.parametrize('duplicate_options', [False, True])
def test_multi_page_shortlist_survives_packet_overhead(tmp_path, monkeypatch, multi_use, duplicate_options, price_role):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.mixed_catalog import mixed_catalog_documents

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    docs = mixed_catalog_documents()
    urls = [d['url'] for d in docs]
    pages = [{'url': url, 'read_kind': 'text'} for url in urls]
    reads = []
    question = '写真と文書の印刷に適した機種を2つ比較してください。' if multi_use else '印刷用の機種を2つ比較してください。'
    requested_price = price_role in ('requested_fact', 'required_detail')
    if requested_price:
        question += '価格も示してください。'
    # Live plans can attach sorting to a synthesis, even without a date field.
    # A bad sort hint must not replace the explanation with a raw catalog page.
    fit = {'id': 'fit', 'label': '用途', 'presentation': 'synthesis', 'order_by_date': 'earliest_first'}
    details = {'answer': fit, 'fields': [{'id': 'cost', 'label': '価格', 'role': price_role,
                                          **({'request_excerpt': '価格'} if requested_price else {})}]} if multi_use else {'fields': [fit]}
    if multi_use:
        details['fields'].append({'id': 'extra', 'kind': 'source_link', 'label': '付録',
                                  'role': 'optional_if_available', 'link_authority': 'publisher'})
    if multi_use and not duplicate_options:
        details['answer'] = {**fit, 'fields': details.pop('fields')}
    verdict = '用紙0に対応。写真の仕上がりは不明。' if multi_use else '用紙0の印刷に対応。'

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': docs,
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema=page_read_batch_schema()), read)

    recovery_gaps = []

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                assert 'research and answer first' in options['system']
                assert 'PresentUserChoices' in {t['name'] for t in options['tools']}
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'models', 'kind': 'fact', 'description': '機種の比較',
                        'itemized': {'allow_alternative_items': True, 'minimum': 2, 'minimum_request_excerpt': '2',
                                     **details}}]})
            if requested_price and self.calls == 4:
                # The recovery turn has no additional evidence to offer.
                recovery_gaps.extend(json.loads(options['messages'][-1]['content'][0]['text'].splitlines()[-2])['missing_evidence'])
                return text('価格は確認できません。')
            assert options['system'].count('Shared presentation policy') == 1
            assert options['system'].count('Request started UTC:') + str(options['messages']).count('Request started UTC:') == 1
            if self.calls == 2:
                return call('browser_read_pages', {'independent_pages': True, 'pages': pages})
            assert self.calls == 3
            captured = {d['source_url']: d for entry in _native_packet(options) for d in entry.get('documents', ())}
            assert set(captured) == set(urls)
            items = []
            for index, url in enumerate(urls[:2]):
                doc = captured[url]
                name = f'機種{index}-0'
                proof = capture_proof(doc, name)
                identity = ({'candidate_id': proof['evidence_ref'], 'candidate_name': name}
                            if multi_use and index else {'title': proof})
                items.append({'outcome': 'models', **identity, 'fields': {'fit': {
                    'status': 'supported', 'statement': f'{name} は{verdict}',
                    'evidence': {'evidence_ref': proof['evidence_ref']}}}})
            return call('present_research_answer', {'items': items, 'opening': 'おすすめはこちらです。',
                'follow_up': {'question': '次は？', 'options': ['価格比較', '価格比較' if duplicate_options else '仕様比較']}})

    model = Model()
    cid = 'web:mixed-catalog-overhead'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': cid, 'text': question})
    assert response.status_code == 200
    visible = response.json()['text']
    assert all(f'機種{i}-0 は{verdict}' in visible for i in range(2)), visible
    assert '付録' not in visible, visible
    assert 'おすすめはこちらです。' not in visible, visible
    turn = runtime.store.list_recent_conversation_events(cid, event_type='conversation.chat_turn')[-1]
    assert len(reads) == 1 and model.calls == (4 if requested_price else 3)
    assert turn['response_fulfilled'] is (not requested_price)
    if requested_price:
        # Keep both supported judgments, but flag missing requested prices,
        # including those specified with the legacy plan role.
        assert len(recovery_gaps) == 2
        assert {(gap['subject'], gap['field'], gap['source_url']) for gap in recovery_gaps} == {
            (f'機種{i}-0', 'cost', urls[i]) for i in range(2)
        }
        assert 'Details not confirmed — 価格' in visible, visible
    if requested_price and duplicate_options:
        assert '次は？' not in visible and '価格比較' not in visible
        assert turn['numbered_choices'] == ['Keep looking with the same requirements', 'Stop here']
        assert '1. Keep looking with the same requirements' in visible and '2. Stop here' in visible
    elif duplicate_options:
        assert '次は？' not in visible and not turn.get('numbered_choices')
    else:
        from nullion.intent_router import selected_numbered_option_context
        assert '2. 仕様比較' in visible and '価格比較' in selected_numbered_option_context('1', visible)
        assert turn['numbered_choices'] == ['価格比較', '仕様比較']


@pytest.mark.parametrize('assigned', [False, True, 'passage', 'publisher', 'body-title', 'branch', 'review', 'conflict', 'other-publisher'])
def test_directory_keeps_late_locations_in_one_browser_read(tmp_path, monkeypatch, assigned):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    url = 'https://shops.test/stores'
    publisher = assigned in ('publisher', 'body-title', 'review', 'conflict', 'other-publisher')
    home = 'https://shops.test/'
    reference = 'https://journal.test/'
    branch = assigned == 'branch'
    urls = [url, home, reference] if publisher or branch else [url]
    sentence = 'みどり は個人経営です。'
    profile = {'url': reference, 'document_title': 'みどり', 'atomic_text_capture': True,
               'captured_subject_id': reference + '#org', 'text': sentence}
    if publisher and assigned not in ('publisher', 'body-title'):
        heading = '別の店' if assigned == 'other-publisher' else 'みどり'
        profile.update(document_title=heading + ' - 口コミ', text='個人経営のお店です。')
        if assigned != 'conflict':
            profile.pop('captured_subject_id')
    if branch:
        profile = {'url': reference, 'document_title': 'みどり 店舗 8 | 週刊誌', 'atomic_text_capture': True,
                   'text': '個人経営のお店です。'}
    rows = [{'title': f'店舗 {i}', 'detail': f'中央区 {i}番地 ' + '交通案内 ' * 20, 'page_section': True}
            for i in range(1, 9)]
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        body = '\n'.join(row['title'] + '\n' + row['detail'] for row in rows)
        owner = {'url': home, 'document_title': 'みどり', 'publisher_site_name': '地域連合', 'atomic_text_capture': True,
                 'links': [{'url': url, 'text': '店舗一覧'}], 'captured_subject_id': home + '#main', 'text': 'みどり'}
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': u, 'requested_url': u}
                      for u in urls],
            'documents': [{'url': url, 'document_title': '店舗一覧 | みどり', 'publisher_site_name': 'みどり', 'text': body, 'section_records': rows,
                           **({'observed_title': '店舗一覧 | みどり', 'observed_text': '店舗 1 と店舗 8 の案内'}
                              if assigned == 'passage' else {}),
                           'text_length': len(body), 'atomic_text_capture': True, 'truncated': False}] + ([owner, profile] if publisher or branch else [])})

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={'type': 'object'}), read)

    class Model:
        steps = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.steps += 1
            if self.steps == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'evidence_policy': 'fresh', 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'shops', 'kind': 'fact', 'description': '店舗と住所',
                        'itemized': {'minimum': 2,
                            **({'item_sources': [{'title': f'店舗 {i}', 'urls': [url]} for i in (1, 8)]}
                               if assigned is True else {'allow_alternative_items': True}), 'fields': [
                            *([{'id': 'owner', 'kind': 'fact', 'label': '経営', 'required': False}] if publisher or branch else []),
                            {'id': 'address', 'kind': 'fact', 'label': '住所', 'required': True}]}}]})
            if self.steps == 2:
                return call('browser_read_pages', {'pages': [{'url': u, 'read_kind': 'text'}
                                                             for u in urls]})
            assert self.steps == 3
            packet = next(b['text'] for message in options['messages'] for b in message['content']
                          if b.get('text', '').startswith('Retained native document evidence'))
            documents = {d['source_url']: d for v in json.loads(packet.splitlines()[-2]) for d in v.get('documents', [])}
            doc = documents[url]
            sections = {s['title']: s for s in doc['section_records']}
            items = [
                {'outcome': 'shops', 'title': {'evidence_ref': sections[f'店舗 {i}']['title_evidence_ref']},
                 'fields': {'address': {'status': 'supported', 'evidence': {
                     'evidence_ref': sections[f'店舗 {i}']['detail_evidence_ref'], 'quote': f'中央区 {i}番地'}}}}
                for i in (1, 8)]
            if assigned == 'passage':
                for item, i in zip(items, (1, 8), strict=True):
                    item['title'] = capture_proof(doc, f'店舗 {i}')
            if branch:
                assert doc['publisher_site_name'] == 'みどり'
                for item in items:
                    item['fields']['owner'] = {'status': 'supported', 'evidence':
                        capture_proof(documents[reference], '個人経営')}
            if publisher:
                proof = documents[reference]['text_windows'][0]['evidence_ref']
                title = (capture_proof(documents[home], 'みどり') if assigned == 'body-title'
                         else {'evidence_ref': documents[home]['title_evidence_ref']})
                items.append({**items[0], 'title': title,
                              'fields': {**items[0]['fields'], 'owner': {'status': 'supported',
                                  'evidence': {'evidence_ref': proof, 'quote': '個人経営'}}}})
            return call('present_research_answer', {'items': items})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post('/api/chat', json={'conversation_id': 'web:directory-sections',
            'text': f'{url} の店舗 1 と店舗 8 の住所を教えてください。' if assigned else
                    f'{url} の最初と最後の店舗の住所を教えてください。'})
    assert reply.status_code == 200 and len(reads) == 1
    visible = reply.json()['text']
    assert 'みどり · shops.test' in visible
    if branch:
        assert visible.count('個人経営') == 1 and reference in visible, visible
        assert visible.index('店舗 8') < visible.index('個人経営'), visible
    if publisher:
        accepted = assigned in ('publisher', 'body-title', 'review')
        assert ('個人経営' in visible) == (reference in visible) == accepted, visible
        assert f'[地域連合 · shops.test]({home})' in visible, visible
        assert '**みどり**' in visible and visible.count('中央区 1番地') == 1, visible
    for i in (1, 8):
        assert f'店舗 {i}' in visible and f'中央区 {i}番地' in visible, visible


@pytest.mark.parametrize('named,sections', [(False, False), (True, False), (False, True),
                                             (False, 'alternate'), (True, 'alternate'), (False, 'passage'), (False, 'body-heading'),
                                             (True, 'cited'), (False, 'cited'), (False, 'inclusion'), (True, 'variants'), (True, 'merchant'),
                                             (False, 'row-citation'), (True, 'publisher-code')])
def test_model_details_across_reordered_comparison_tables(tmp_path, monkeypatch, named, sections):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    names = ['東 GX2020', '東 GX2021'] if sections == 'merchant' else ['東 AX-710', '東 AX-720']
    urls = ['https://catalog.test/products', 'https://review.test/specifications']
    documents = []
    for url, heading, items in zip(urls, ['色', '用紙'], [
        [(names[0], '白色'), (names[1], '青色')], [(names[1], '光沢紙'), (names[0], '普通紙')]
    ], strict=True):
        columns = ['機種', heading]
        table = '\n'.join('\t'.join(row) for row in [columns, *items])
        documents.append({'url': url, 'document_title': heading, 'text': table, 'table_text': table,
                          'table_headers': [{'offset': 0, 'columns': columns}]})

    if sections == 'body-heading':
        documents = [{'url': f'https://manufacturer.test/{i}', 'document_title': name,
                      'text': f'{name}。{color}。{paper}', 'atomic_text_capture': True,
                      'section_records': [{'title': '対応媒体', 'detail': paper, 'page_section': True}]}
                     for i, (name, color, paper) in enumerate(zip(names, ['白色', '青色'], ['普通紙', '光沢紙'], strict=True))]
        urls = [doc['url'] for doc in documents]
    elif sections in ('cited', 'inclusion'):
        documents[1] = {'url': urls[1], 'document_title': '対応一覧', 'publisher_article': True,
                        'text': 'Higashi 720: glossy. Higashi 710: plain. Plain and glossy sold separately.',
                        'atomic_text_capture': True}
    elif sections == 'passage':
        documents[1] = {'url': urls[1], 'document_title': '用紙情報', 'publisher_article': True,
                        'text': 'Higashi AX 720 — 光沢紙。Higashi AX 710 — 普通紙。', 'atomic_text_capture': True}
    elif sections == 'alternate':
        # A second publisher formats model names differently. Its captured
        # rows still have their own IDs and the writer cites each exact cell.
        documents[1]['table_text'] = documents[1]['text'] = table.replace('東 AX-', 'Higashi AX ')
    elif sections and sections != 'row-citation':
        documents[1] = {'url': urls[1], 'document_title': '用紙', 'text': '東 AX-720 光沢紙 東 AX-710 普通紙',
                        'atomic_text_capture': True,
                        'section_records': [{'title': name, 'detail': paper} for name, paper in items]}

    if named:
        documents = [{'url': f'https://manufacturer.test/{i}', 'document_title': name, 'text': color}
                     for i, (name, color) in enumerate(zip(names, ['白色', '青色'], strict=True))] + documents[1:]
        urls = [doc['url'] for doc in documents]

    if sections == 'publisher-code':
        documents.pop()
        for i, doc in enumerate(documents):
            doc.update(atomic_text_capture=True, text=doc['text'] + f' B{i}X#A')
        for i, paper in enumerate(['普通紙', '光沢紙']):
            url = f'https://manufacturer.test/specs/{i}'
            documents.append({'url': url, 'document_title': names[i] + ' | 仕様', 'text': paper,
                              'captured_subject_id': url, 'atomic_text_capture': True,
                              'structured_metadata': [{'label': 'SKU', 'value': f'B{i}X'}]})
        urls = [doc['url'] for doc in documents]

    if sections in ('variants', 'merchant'):
        # The third model is captured but never proposed. Its evidence must stay separate.
        for doc, code in zip(documents, ('710', '720', '709'), strict=True):
            doc['structured_metadata'] = [{'label': 'SKU', 'value': code}]
        documents[-1].update(document_title='東 AX-709', text='厚紙のみ。')
        documents[1]['text'] += '。光沢紙。'
        urls.append('https://manufacturer.test/specs/710')
        documents.append({'url': urls[-1], 'document_title': '仕様', 'text': '普通紙。',
                          'structured_metadata': [{'label': 'SKU', 'value': '710'}]})

        if sections == 'merchant':
            urls[-1] = 'https://seller.test/1'
            documents[-1].update(url=urls[-1], document_title='販売 GX2020',
                                 structured_metadata=[{'label': 'Model', 'value': '710'}, {'label': 'SKU', 'value': '123'}])

    pages = [{'url': url, 'read_kind': 'text'} for url in urls]
    cards = []
    if sections == 'publisher-code':
        listing = 'https://manufacturer.test/list'
        pages.append({'url': listing, 'read_kind': 'items'})
        cards = [{'source_page_url': listing, 'title': name, 'url': urls[i], 'compact_text': f'{name} B{i}X#A'}
                 for i, name in enumerate(names)]

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': documents, 'items': cards,
            'pages': [{'status': 'completed', 'read_kind': page['read_kind'], 'page_url': page['url'],
                       'requested_url': page['url'], 'atomic_item_capture': page['read_kind'] == 'items'}
                      for page in pages]})

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema=page_read_batch_schema()), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'models', 'kind': 'fact', 'description': '機種',
                        'itemized': {'minimum': 2, **(
                            {'requested_subjects': [{'name': name, 'evidence_name': name} for name in names]}
                            if named else {'allow_alternative_items': True, 'minimum_request_excerpt': '2'}),
                            'fields': [{'id': key, 'label': label, 'role': (
                                'required_for_inclusion' if sections == 'inclusion' and key == 'paper' else 'required_detail'),
                                'request_excerpt': label}
                                       for key, label in [('color', '色'), ('paper', '用紙')]]}}]})
            if self.calls == 2:
                return call('browser_read_pages', {'independent_pages': True,
                    'pages': pages})
            *sources, second = [_captured_document(options, url) for url in urls]
            if sections == 'publisher-code':
                first, other, spec = sources
                return call('present_research_answer', {'items': [
                    {'outcome': 'models', 'title': {'evidence_ref': doc['title_evidence_ref']},
                     'fields': {'color': {'status': 'supported', 'evidence': capture_proof(doc, color)},
                                'paper': {'status': 'supported', 'evidence': capture_proof(detail, paper)}}}
                    for doc, detail, color, paper in [(first, spec, '白色', '普通紙'), (other, second, '青色', '光沢紙')]]})
            if sections in ('variants', 'merchant'):
                first, other, unrelated = sources
                assert all('evidence_group' not in doc for doc in (*sources, second))
                def fact(doc, statement):
                    return {'status': 'supported', 'statement': statement,
                            'evidence': {'evidence_ref': doc['text_windows'][0]['evidence_ref']}}
                return call('present_research_answer', {'items': [
                    {'outcome': 'models', 'title': {'evidence_ref': first['title_evidence_ref']},
                     'fields': {'color': fact(first, '白色'), 'paper': fact(second, '普通紙')}},
                    {'outcome': 'models', 'title': {'evidence_ref': other['title_evidence_ref']},
                     'fields': {'color': fact(other, '青色'), 'paper': fact(unrelated, '厚紙のみ')}}]})
            if sections in ('cited', 'inclusion'):
                from jsonschema import Draft202012Validator

                from nullion.research_presentation import RESEARCH_LABELS

                payload = {'items': [], 'captions': dict(RESEARCH_LABELS)}
                if not named:
                    payload['follow_up'] = 'user_opt_out'
                for first, name, color, paper in zip(sources if named else sources * 2, names,
                                                      ['白色', '青色'], ['普通紙', '光沢紙'], strict=True):
                    title = {'evidence_ref': first['title_evidence_ref']} if named else capture_proof(first, name)
                    payload['items'].append({'outcome': 'models', 'title': title, 'fields': {
                        'color': {'status': 'supported', 'statement': f'色は{color}です。',
                                  'evidence': {'evidence_ref': capture_proof(first, color)['evidence_ref']}},
                        'paper': {'status': 'supported', 'statement': f'{paper}に対応。',
                                  'evidence': {'evidence_ref': second['text_windows'][0]['evidence_ref']}}}})
                schema = next(t['input_schema'] for t in options['tools'] if t['name'] == 'present_research_answer')
                Draft202012Validator(schema).validate(payload)
                return call('present_research_answer', payload)
            if sections == 'body-heading':
                return call('present_research_answer', {'items': [
                    {'outcome': 'models', 'title': capture_proof(doc, name), 'fields': {
                        'color': {'status': 'supported', 'evidence': capture_proof(doc, color)},
                        'paper': {'status': 'supported', 'evidence': {
                            'evidence_ref': doc['section_records'][0]['detail_evidence_ref']}}}}
                    for doc, name, color in zip([*sources, second], names, ['白色', '青色'], strict=True)]})
            return call('present_research_answer', {'items': [
                {'outcome': 'models', 'title': ({'evidence_ref': first['title_evidence_ref']}
                                                 if named else capture_proof(first, name)), 'fields': {
                    'color': {'status': 'supported', 'evidence': capture_proof(first, color)},
                    'paper': {'status': 'supported', 'statement': f'{paper}に対応。',
                              'evidence': {'evidence_ref': capture_proof(second, paper)['evidence_ref']}}
                    if sections == 'row-citation' else {'status': 'supported', 'evidence': (
                        {'evidence_ref': next(row['detail_evidence_ref'] for row in second['section_records']
                                              if row['title'] == name)} if sections is True else capture_proof(second, paper))}}}
                for first, name, color, paper in zip(sources if named else sources * 2, names, ['白色', '青色'], ['普通紙', '光沢紙'], strict=True)]})

    model = Model()
    cid = 'web:comparison-tables'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': cid, 'text': ('、'.join(names) if named else '2機種') + 'の色と用紙を比較して'})
    assert response.status_code == 200
    visible = response.json()['text']
    if sections in ('variants', 'merchant'):
        assert all(value in visible for value in [*names, '白色', '青色', '普通紙']), visible
        assert '厚紙のみ' not in visible and urls[2] not in visible
        events = runtime.store.list_recent_conversation_events(cid, event_type='conversation.research_items_verified')
        assert any(event.get('complete_items') == 1 for event in events)
        return
    assert all(value in visible for value in [*names, '白色', '青色', '普通紙', '光沢紙']), visible
    assert visible.index('普通紙') < visible.index(names[1]) < visible.index('光沢紙')
    if sections in ('cited', 'inclusion'):
        assert urls[-1] in visible and 'sold separately' not in visible
        event, = runtime.store.list_recent_conversation_events(cid, event_type='conversation.research_items_verified')
        assert event['complete_items'] == 2 and not event['unpublished_fields']
    turn, = runtime.store.list_recent_conversation_events(cid, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'] and model.calls == 3


@pytest.mark.parametrize('linked', [False, True, 'faq', 'assigned_detail', 'rendered', 'opened_rows', 'attributes', 'long_rows', 'assigned_rows', 'named_rows'])
def test_assigned_directory_keeps_its_captured_addresses_and_links(tmp_path, monkeypatch, linked):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    guide = 'https://guide.test/shops'
    rows = [{'title': '東店', 'detail': '東通り 12', 'url': 'https://guide.test/east'},
            {'title': '西店', 'detail': '西通り 34', 'url': 'https://guide.test/west'}]
    reads = []

    def page_with_faq(row):
        if linked not in ('faq', 'assigned_detail'):
            return {}
        import json
        from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

        graph = [{'@type': 'BookStore', '@id': row['url'], 'name': row['title'],
                  'address': row['detail'], 'url': row['url']},
                 {'@type': 'FAQPage', 'mainEntity': [{'@type': 'Question', 'name': '何時？'},
                                                       {'@type': 'Question', 'name': '休業日？'}]}]
        markup = json.dumps({'@context': 'https://schema.org', '@graph': graph})
        fields, _, subject, role, _ = captured_page_evidence([f'<script type="application/ld+json">{markup}</script>'], row['url'])
        return {'structured_metadata': fields, 'captured_subject_id': subject, **({role: True} if role else {})}

    def read(invocation):
        reads.extend(p['url'] for p in invocation.arguments['pages'])
        if linked:
            output = {'result_kind': 'browser_page_collection', 'pages': [
                {'status': 'completed', 'read_kind': p['read_kind'], 'page_url': p['url'],
                 'requested_url': p['url'], 'atomic_item_capture': p['read_kind'] == 'items'}
                for p in invocation.arguments['pages']]}
            if reads == [guide]:
                if linked == 'opened_rows':
                    assert invocation.arguments['pages'][0]['read_kind'] == 'items'
                    assert invocation.arguments['pages'][0]['layout_goal'] == '店舗情報'
                output['items'] = [{'source_page_url': guide, 'title': row['title'], 'url': row['url'],
                                    'compact_text': ('展示品のご案内。' * 45 if linked == 'long_rows' else '') + ('' if linked == 'attributes' else row['detail']),
                                    **({'venue': row['detail']} if linked == 'attributes' else {}), 'source_index': n}
                                   for n, row in enumerate(rows, 1)]
            elif linked == 'rendered' and reads[-1] == guide:
                output['documents'] = [{'url': guide, 'document_title': '店舗一覧', 'atomic_text_capture': True,
                    'text': '\n'.join(row['title'] + '\n' + row['detail'] for row in rows)}]
            else:
                output['documents'] = [{**page_with_faq(row), 'url': row['url'], 'document_title': row['title'], 'text': '店舗情報',
                    'section_records': [{'title': row['title'] + ' のご案内', 'detail': row['detail']}], 'atomic_text_capture': True}
                    for row in rows]
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', output)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'documents': [{'url': guide, 'document_title': '案内', 'text': '店舗情報',
                           'section_records': rows, 'publisher_collection': True, 'atomic_text_capture': True}],
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': guide}]})

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',),
        independent_batch=('pages', 'independent_pages'), input_schema=page_read_batch_schema()), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'shops', 'description': '店舗情報', 'itemized': {
                        'minimum': 2, **({} if linked == 'opened_rows' else {'requested_subjects': [
                            {'name': row['title'], 'evidence_name': row['title']} for row in rows]}
                            if linked in (True, 'faq', 'named_rows', 'rendered') else {
                                'item_sources': [{'title': row['title'], 'urls': [guide]} for row in rows]}),
                        'fields': [{'id': 'where', 'label': '住所'},
                                   {'id': 'link', 'label': '掲載リンク', 'kind': 'source_link',
                                    'link_authority': 'item_page', 'request_excerpt': '掲載リンク',
                                    'role': 'required_detail'}]}}]})
            if linked:
                if self.calls == 2 and linked != 'opened_rows':
                    return call('browser_read_pages', {'pages': [{'url': guide, 'read_kind': 'items'}]})
                if self.calls == 3 and linked == 'rendered':
                    assert 'request_tool_scope' not in {tool['name'] for tool in options['tools']}
                if (self.calls == 2 and linked == 'opened_rows') or (
                        self.calls == 3 and linked in (True, 'faq', 'assigned_detail', 'rendered')):
                    return call('browser_read_pages', {'independent_pages': True,
                        'pages': [{'url': row['url'], 'read_kind': 'text'} for row in rows]})
                if linked == 'rendered':
                    if self.calls == 4:
                        return call('browser_read_pages', {'pages': [{'url': guide, 'read_kind': 'text'}]})
                    proof = _captured_document(options, guide)['text_windows'][0]['evidence_ref']
                    return call('present_research_answer', {'items': [
                        {'outcome': 'shops', 'title': {'evidence_ref': doc['title_evidence_ref']},
                         'fields': {'where': {'status': 'supported', 'statement': row['detail'],
                                              'evidence': {'evidence_ref': proof}},
                                    'link': {'status': 'supported', 'evidence': {'evidence_ref': doc['opened_source_evidence_ref']}}}}
                        for row in rows for doc in [_captured_document(options, row['url'])]]})
                cards = next(view['listing_headlines'] for view in _native_packet(options) if 'listing_headlines' in view)
                if linked == 'opened_rows':
                    return call('present_research_answer', {'items': [
                        {'outcome': 'shops', 'candidate_id': card['title_evidence_ref'],
                         'fields': {'where': {'status': 'supported', 'statement': row['detail'],
                                              'evidence': {'evidence_ref': card['excerpt_evidence_ref']}},
                                    'link': {'status': 'supported', 'evidence': {'evidence_ref': 'E0000000000000000'}}}}
                        for row, card in zip(rows, cards, strict=True)]})
                if linked == 'attributes':
                    return call('present_research_answer', {'items': [
                        {'outcome': 'shops', 'candidate_id': card['title_evidence_ref'],
                         'fields': {'where': {'status': 'supported', 'evidence': {
                             'evidence_ref': card['venue_evidence_ref']}}}} for card in cards]})
                if linked in ('assigned_rows', 'named_rows', 'long_rows'):
                    schema = next(t for t in options['tools'] if t['name'] == 'present_research_answer')['input_schema']
                    ids = schema['properties']['items']['items']['properties']['candidate_id']['enum']
                    assert all(card['title_evidence_ref'] in ids for card in cards)
                    return call('present_research_answer', {'items': [
                        {'outcome': 'shops', 'candidate_id': card['title_evidence_ref'],
                         'fields': {'where': {'status': 'supported', 'evidence': {
                             'evidence_ref': card['excerpt_evidence_ref'],
                             **({'quote': rows[i]['detail']} if linked == 'long_rows' else {})}}}}
                        for i, card in enumerate(cards)]})
                items = []
                for n, card in enumerate(cards):
                    doc = _captured_document(options, card['destination_url'])
                    title = doc if n or linked == 'assigned_detail' else card
                    proof = card['excerpt_evidence_ref'] if n else doc['section_records'][0]['detail_evidence_ref']
                    if linked == 'assigned_detail':
                        proof = next(f['evidence_ref'] for f in doc['structured_metadata'] if f['label'] == 'Address')
                    items.append({'outcome': 'shops', 'title': {'evidence_ref': title['title_evidence_ref']},
                        'fields': {'where': {'status': 'supported', 'evidence': {'evidence_ref': proof}},
                                   'link': {'status': 'supported', 'evidence': {'evidence_ref': doc['opened_source_evidence_ref']}}}})
                return call('present_research_answer', {'items': items})
            if self.calls == 2:
                return call('browser_read_pages', {'pages': [{'url': guide, 'read_kind': 'text'}]})
            records = _captured_document(options, guide)['section_records']
            return call('present_research_answer', {'items': [
                {'outcome': 'shops', 'title': {'evidence_ref': row['title_evidence_ref']},
                 'fields': {'where': {'status': 'supported', 'evidence': {'evidence_ref': row['detail_evidence_ref']}}}}
                for row in records]})

    cid = 'web:assigned-guide'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': cid, 'text': guide + ' から東店と西店の住所と掲載リンクを教えて'})
    assert response.status_code == 200
    visible = response.json()['text']
    assert reads == ([guide, *(row['url'] for row in rows), *([guide] if linked == 'rendered' else [])] if linked in (True, 'faq', 'assigned_detail', 'rendered', 'opened_rows') else [guide])
    for row in rows:
        assert row['title'] in visible and row['detail'] in visible and row['url'] in visible, visible
    assert visible.index(rows[0]['url']) < visible.index(rows[1]['title'])
    verified = runtime.store.list_recent_conversation_events(cid, event_type='conversation.research_items_verified')
    assert any(event['itemized_completion'] == 'complete' for event in verified), visible
    turn, = runtime.store.list_recent_conversation_events(cid, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'], (visible, [event.get('unpublished_fields') for event in
        runtime.store.list_recent_conversation_events(cid, event_type='conversation.research_items_verified')])


@pytest.mark.parametrize('publisher', [None, '', '青空菓子店', '別の店', '青空', 'section', 'sibling', 'same-site'])
def test_independent_directory_address_reaches_chat_without_research_loop(tmp_path, monkeypatch, publisher):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    site, directory = 'https://bakery.test/', 'https://directory.test/places/78'
    if publisher == 'same-site':
        directory = site + 'access'
        publisher = None
    address = '京都市中京区東町78番地'
    documents = [
        {'url': site, 'document_title': '青空菓子店', 'captured_subject_id': site + '#shop',
         'text': '青空菓子店は植物性の材料で季節の菓子を作っています。'},
        {'url': directory, 'document_title': '京都の青空菓子店 本店', 'captured_subject_id': directory + '#place',
         'structured_metadata': [{'label': 'Address', 'value': address}], 'text': '青空菓子店 本店 ' + address}]
    if publisher == '':
        documents[0].pop('captured_subject_id')
        documents[0].update(document_title='青空菓子店 大阪支店 | 商品', atomic_text_capture=True,
                            structured_metadata=[{'label': 'Name', 'value': '青空菓子店'}])
    independent = publisher in {'section', 'sibling'}
    if independent:
        heading = '青空菓子店' if publisher == 'section' else '青空菓子店 京都支店'
        documents[1].pop('captured_subject_id')
        documents[1].update(atomic_text_capture=True, section_records=[{'title': heading, 'detail': address}], text=heading + '\n' + address)
    elif publisher:
        documents[0].pop('captured_subject_id')
        documents[0].update(document_title='公式案内', publisher_site_name=publisher, atomic_text_capture=True)
        documents[1].pop('captured_subject_id')
        documents[1].update(atomic_text_capture=True, section_records=[{'title': '青空菓子店', 'detail': address}], text='青空菓子店\n' + address)
        if publisher == '青空':
            documents[0].update(captured_subject_id=site + '#shop', publisher_site_name='青空菓子店')
    reads = []

    def read(invocation):
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': documents,
            'pages': [{'page_url': d['url'], 'read_kind': 'text', 'status': 'completed'} for d in documents]})

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), input_schema={'type': 'object'}), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'shops', 'kind': 'fact', 'description': '菓子店',
                        'itemized': {'minimum': 1, 'minimum_request_excerpt': '一', 'allow_alternative_items': True,
                            'fields': [{'id': 'address', 'label': '住所', 'role': 'required_for_inclusion',
                                        'request_excerpt': '住所'},
                                       *([{'id': 'site', 'kind': 'source_link', 'label': '公式サイト',
                                           'required': False, 'link_authority': 'publisher'}] if publisher and not independent else [])]}}]})
            if self.calls == 2:
                return call('browser_read_pages', {'pages': [{'url': url, 'read_kind': 'text'}
                                                              for url in (site, directory)]})
            shop = _captured_document(options, site)
            entry = _captured_document(options, directory)
            if publisher and not independent:
                section, = entry['section_records']
                return call('present_research_answer', {'items': [{
                    'outcome': 'shops', 'title': {'evidence_ref': section['title_evidence_ref']},
                    'fields': {'address': {'status': 'supported', 'statement': address,
                                          'evidence': {'evidence_ref': section['detail_evidence_ref']}},
                               'site': {'status': 'supported', 'evidence': {
                                   'evidence_ref': shop['opened_source_evidence_ref']}}}}]})
            return call('present_research_answer', {'items': [{
                'outcome': 'shops', 'title': {'evidence_ref': shop['title_evidence_ref']},
                'fields': {'address': {'status': 'supported', 'statement': '本店の住所は' + address + 'です。',
                    'evidence': {'evidence_ref': (entry['section_records'][0]['detail_evidence_ref'] if independent else entry['structured_metadata'][0]['evidence_ref'])}}}}]})

    model = Model()
    cid = 'web:directory-address'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': cid, 'text': '京都の菓子店を一つ、住所とともに教えて'})
    assert response.status_code == 200
    answer = response.json()['text']
    if publisher == 'sibling':
        assert address not in answer, answer
        return
    assert all(item in answer for item in ('青空菓子店', address, directory)), answer
    assert '大阪支店' not in answer, answer
    if publisher and not independent:
        assert (site in answer) == (publisher in {'青空菓子店', '青空'}), answer
    assert model.calls == 3 and len(reads) == 1
    turn, = runtime.store.list_recent_conversation_events(cid, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'], answer


@pytest.mark.parametrize('shared_calendar', [False, True, 'active_calendar', 'annotated_calendar', 'body_calendar', 'day_only', 'partial', 'dated_links', 'calendar_link', 'decorated_day', 'ticket_headings', 'ticket_calendar', 'card_anchors'])
def test_calendar_showings_keep_their_dates_across_shared_ticket_links(tmp_path, monkeypatch, shared_calendar):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    monkeypatch.setenv('NULLION_ENV_FILE', str(tmp_path/'NULLION_HOME'/'.env'))
    monkeypatch.setenv('NULLION_RESEARCH_RECORDING', '1')
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    registry = ToolRegistry()
    title, destination = '夜の展覧会', 'https://museum.test/event'
    rows = [f'2026-12-{day}\n20:00\n{title}\n展示室 {day}' for day in (15, 16)]
    if shared_calendar == 'decorated_day':
        rows = [f'{prefix}, December {day}, 2026\n20:00\n{title}\n展示室 {day}'
                for prefix, day in [('Today', 15), ('Tomorrow', 16)]]
    documents = []
    for i, group in enumerate([rows] if shared_calendar in (True, 'partial') else [[row] for row in rows]):
        body = '\n'.join(group)
        documents.append({'url': f'https://museum.test/days/{i}', 'document_title': '開催予定',
            'atomic_text_capture': True, 'text': body,
            'listing_extraction': {'status': 'completed', 'matched_links': len(group)},
            'links': [{'url': destination, 'text': title, 'listing_content_link': True, 'listing_model_item': True,
                       'listing_spans': {'text': [body.index(row), body.index(row) + len(row)]}} for row in group]})


    if shared_calendar == 'card_anchors':
        cards = [f'{title}\n展示室\n2026-12-{day}\n20:00\n€{day}' for day in (15, 16)]
        documents = [dict(url='https://museum.test/week', document_title='展示日', atomic_text_capture=True,
            text='\n'.join(cards), links=[dict(text=card, url=destination) for card in reversed(cards)])]
    if shared_calendar == 'active_calendar':
        for i, doc in enumerate(documents):
            doc['text'] = f'2026-12-{15+i}\n一覧\n' + title
            doc['links'][0]['selected_tab'] = f'2026-12-{15+i}'
            doc['links'][0]['listing_spans']['text'] = [doc['text'].index(title),len(doc['text'])]
    body_calendar = shared_calendar in ('body_calendar', 'annotated_calendar')
    if shared_calendar == 'annotated_calendar':
        documents = [dict(url='https://museum.test/week', document_title='展示日 | 2026-12-15',
            atomic_text_capture=True, links=[dict(text=name, url=destination) for name in (title, '朝の展覧会')],
            text='2026-12-15\n展示室\n' + title + '\n作者202630M\n11:30AM2:00PM\n\n'
                 + '朝の展覧会\n作家202650M\n10:00AM11:00AM')]
    elif shared_calendar == 'body_calendar':
        documents = [dict(url='https://museum.test/week', document_title='開催予定',
                          atomic_text_capture=True, links=[], text='\n'.join(
                              f'2026-12-{day}\n別の催し 2026\n案内\n11:30 AM\n{name} 2026\n展示室\n8:00 PM'
                              for day, name in enumerate((title, '朝の展覧会'), 15)))]

    if shared_calendar == 'calendar_link':
        for day, doc in enumerate(documents, 15):
            doc['url'] += f'?day=2026-12-{day}'
            doc['text'] = title + '\n20:00'
            doc['links'][0]['listing_spans']['text'] = [0, len(doc['text'])]
            doc['links'].append({'text': f'Dec {day}', 'url': doc['url']})
    if shared_calendar == 'dated_links':
        for day, doc in enumerate(documents, 15):
            doc['url'] += f'?day=2026-12-{day}'
            doc['text'] = title + '\n8:00p\n1:00a'
            doc['links'][0].pop('listing_spans')
            doc['links'][0]['listing_heading_link'] = True
            doc['links'].extend([
                dict(text='8:00p', url=f'https://venue.test/t?at=2026-12-{day}%2B20%3A00', listing_content_link=True),
                dict(text='1:00a', url=f'https://venue.test/t?at=2026-12-{day+1}%2B01%3A00', listing_content_link=True),
            ])

    if shared_calendar == 'partial':
        doc = documents[0]
        doc['links'][1] = {'text': '第二会場', 'url': destination + '/second',
                           'listing_content_link': True, 'listing_heading_link': True}
        doc['text'] = rows[0] + '\n' + rows[1].replace(title, '第二会場')
        doc['listing_extraction']['matched_links'] = 1
        doc['section_records'] = [{'title': '会場情報', 'detail': '展示室 15'}]

    if shared_calendar in ('ticket_headings', 'ticket_calendar'):
        documents = [{'url': destination, 'document_title': title, 'atomic_text_capture': True, 'text': title}]
        for day in (15, 16):
            documents.append({'url': f'https://museum.test/ticket/{day}', 'document_title': '案内',
                'atomic_text_capture': True, 'text': f'案内\n{title}\n展示室\n2026-12-{day}\n20:00\n地図',
                'headings': [{'level': 1, 'text': '案内'}, {'level': 2, 'text': title}, {'level': 2, 'text': '地図'}],
                'heading_coverage': {'observed_count': 3, 'returned_count': 3, 'truncated': False, 'scope_found': True}})

            if shared_calendar == 'ticket_calendar':
                doc = documents[-1]
                doc['url'] += f'?day=2026-12-{day}'
                doc['links'] = [dict(url=doc['url'], text=f'Dec {day}')]
                doc['text'] = doc['text'].replace(f'2026-12-{day}\n', '')

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': documents,
            'pages': [{'page_url': d['url'], 'requested_url': d['url'], 'status': 'completed', 'read_kind': 'text'}
                      for d in documents]})

    registry.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)

    class Model:
        calls = 0
        records = []

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                period = {'id': 'when', 'label': '開始時刻', 'date_window': {
                    'start': '2026-12-15', 'end': '2026-12-16', 'match': 'schedule'}}
                plan = {'minimum': 2, 'fields': [period]}
                if shared_calendar in ('partial', 'day_only', 'body_calendar', 'annotated_calendar', 'active_calendar'):
                    plan = {'allow_alternative_items': True, 'requested_count': {'count': 2, 'quote': '2'},
                            'answer': {'id': 'title', 'label': '展覧会', 'presentation': 'item_identity'},
                            'timing': [{**period, 'mode': 'window', 'event': 'schedule',
                                        'request_excerpt': '12月15日と16日'}],
                            'fields': []}
                    plan['timing'][0]['precision'] = 'time'
                    if shared_calendar in ('day_only', 'body_calendar', 'annotated_calendar', 'active_calendar'):
                        plan['timing'][0].update(label='開催日', precision='day', role='required_for_inclusion')
                        if body_calendar:
                            plan['fields'] = [dict(id='room', label='会場', role='requested_fact')]
                return call('request_tool_scope', {'capabilities': ['web'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'required_outcomes': [{'id': 'schedule', 'kind': 'fact', 'description': '開催時刻',
                                           'itemized': plan}]})
            if self.calls == 2:
                return call('browser_read_pages', {'pages': [{'url': d['url'], 'read_kind': 'text'}
                                                            for d in documents], 'independent_pages': True})
            assert self.calls == 3
            assert "present_research_answer" in {tool["name"] for tool in options["tools"]}
            if shared_calendar in ('ticket_headings', 'ticket_calendar'):
                name = _captured_document(options, destination)['title_evidence_ref']
                self.records = [{'record_evidence_ref': _captured_document(options, d['url'])['text_windows'][0]['evidence_ref']}
                                for d in documents[1:]]
                return call('present_research_answer', {'items': [{
                    'outcome': 'schedule', 'title': {'evidence_ref': name},
                    'fields': {'when': {'status': 'supported', 'evidence': {
                        'evidence_ref': c['record_evidence_ref'], 'quote': '20:00' if shared_calendar == 'ticket_calendar' else f'2026-12-{day}\n20:00'}}}}
                    for day, c in enumerate(self.records, 15)]})
            if body_calendar:
                block = _captured_document(options, documents[0]['url'])['text_windows'][0]['evidence_ref']
                return call('present_research_answer', {'items': [
                    {'outcome': 'schedule', 'title': {'evidence_ref': block, 'quote': name},
                     'fields': {'room': {'status': 'supported', 'statement': '展示室',
                                         'evidence': {'evidence_ref': block}},
                         **({'when': {'status': 'supported', 'evidence': {
                         'evidence_ref': block, 'quote': '2026-12-15'}}} if name == title else {})}}
                    for name in (title, '朝の展覧会')]})
            self.records = [card for entry in _native_packet(options) for d in entry['documents']
                            for card in d.get('linked_listing_records', ())]
            if shared_calendar == 'card_anchors':
                offered = next(t for t in options['tools'] if t['name'] == 'present_research_answer')
                choices = offered['input_schema']['properties']['items']['items']['properties']['candidate_id']['enum']
                assert {c['record_evidence_ref'] for c in self.records} <= set(choices)
                assert all(':' not in key for key in choices)
                return call('present_research_answer', {'items': [
                    {'outcome': 'schedule', 'candidate_id': c['record_evidence_ref'], 'candidate_name': title, 'fields': {}}
                    for c in self.records]})
            return call('present_research_answer', {'items': [{
                'outcome': 'schedule', 'title': {'evidence_ref': c['record_evidence_ref']}, 'fields': {}}
                for c in self.records]})

    model = Model()
    conversation = 'web:calendar-repeat'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json={'conversation_id': conversation,
            'text': '12月15日と16日に行われる展覧会を2件教えて。' if shared_calendar in ('day_only', 'body_calendar', 'annotated_calendar', 'active_calendar')
                    else '12月15日と16日に行われる展覧会の開始時刻を2件教えて。'})
    assert response.status_code == 200
    if shared_calendar == 'body_calendar':
        from nullion.research_recording import recording_home, read_recording
        from tests.replay_publication import check, replay_writer
        event = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.research_items_verified')[0]
        entries = list(read_recording(recording_home(), event['execution_id']))
        assert sum(e['event'] == 'exchange' for e in entries) == model.calls
        submit, = [e for e in entries if e['event'] == 'submit']
        assert next(r['output']['documents'] for r in submit['results'] if r['tool_name'] == 'browser_read_pages') == documents
        # Web strips Markdown hard-break spaces after recording the terminal text.
        assert entries[-1]['answer'].replace('  \n', '\n') == response.json()['text']
        assert all('room' in {f['id'] for f in row['fields']} for row in submit['proposal']['items'])
        assert '展示室' in entries[-1]['answer']
        exchange = next(e for e in entries if e['event'] == 'exchange' and e['iteration'] == submit['iteration'])
        assert replay_writer(exchange, submit, submit['checkpoint']['outcomes'],
                             _native_packet(exchange['payload'])) == submit['proposal']
        assert check(entries) == 1
    visible = response.json()['text']
    if shared_calendar == 'active_calendar':
        assert title in visible and '2026-12-15' in visible and '2026-12-16' in visible, visible
        turn, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
        assert turn['response_fulfilled']
        return
    if shared_calendar == 'annotated_calendar':
        assert model.calls == 3 and title in visible and '朝の展覧会' in visible, visible
        assert '2026-12-15' in visible and '2026-12-16' not in visible and '11:30AM' not in visible, visible
        event, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.research_items_verified')
        turn, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
        assert event['complete_items'] == 2 and turn['response_fulfilled'], visible
        return
    if shared_calendar == 'body_calendar':
        assert model.calls == 3 and '8:00 PM' not in visible, visible
        for day, name in enumerate((title, '朝の展覧会'), 15):
            assert name in visible and f'2026-12-{day}' in visible, visible
        turn, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
        assert turn['response_fulfilled']
        return
    assert len(model.records) == 2 and len({c['record_evidence_ref'] for c in model.records}) == 2, (model.records, visible)
    if shared_calendar == 'partial':
        assert title in visible and '第二会場' in visible, visible
    else:
        assert visible.count(title) == 2, visible
    if shared_calendar in ('day_only', 'body_calendar'):
        assert model.calls == 3 and '8:00 PM' not in visible and 'Start time not listed' not in visible
        assert all(f'2026-12-{d}' in visible for d in (15, 16)), visible
    else:
        assert visible.count('8:00 PM') == 2, visible
        assert all(visible.count(f'2026-12-{d}, 8:00 PM') == 1 for d in (15, 16)), visible
    assert '1:00 AM' not in visible
    if shared_calendar == 'card_anchors':
        turn, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
        assert turn['response_fulfilled'] and model.calls == 3, visible
    events = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.research_items_verified')
    assert any(e['complete_items'] == e['rendered_items'] == 2 for e in events), events


@pytest.mark.parametrize("mode", ["forecast", "forecast-page-unavailable", "together", "account-first", "calendar-unavailable", "page-unavailable",
                                  "account-first-page-unavailable", "mail-partial", "mail-partial-page-unavailable"])
def test_calendar_and_itemized_page_deliver_each_supported_fact_once(tmp_path, monkeypatch, mode):
    """One real Web turn, with deterministic providers only at account, browser and model boundaries."""
    from fastapi.testclient import TestClient
    from nullion import connections, connector_prompt_context
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_calendar_plugin
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setattr(connections, '_CONNECTIONS_PATH', tmp_path / 'connections.json')
    connections.save_connection_registry({'connections': [{'connection_id': 'local-account',
        'workspace_id': 'workspace_admin', 'provider_id': 'fixture_connector_provider',
        'display_name': 'Fixture account', 'active': True, 'permission_mode': 'read'}]})
    for name in ('_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE', '_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE'):
        monkeypatch.setattr(connector_prompt_context, name, None)
        monkeypatch.setattr(connector_prompt_context, name + '_EXPIRES_AT', 0.0)
    save_preferences({'outbound_request_mode': 'allow_all'})
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            'case-' + kind.value, GLOBAL_PERMISSION_PRINCIPAL, kind, PolicyMode.ALLOW, '*', 'local', datetime.now(UTC)))
    registry = ToolRegistry()
    seen = []
    url = 'https://museum.test/winter'
    prompt = f'12月のカレンダーの予定名と、冬の展示 {url} の会場を教えて。'
    event_name = '写真教室'
    gallery_name = '中央ギャラリー'

    def calendar(start, end, maximum):
        seen.append('calendar')
        if mode == "calendar-unavailable":
            raise ValueError("Calendar unavailable")
        return [{'summary': event_name, 'start': {'date': '2026-12-22'}, 'status': 'confirmed'}]

    def page(invocation):
        seen.append('browser')
        assert event_name not in str(invocation.arguments)
        if mode.endswith("page-unavailable"):
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
                'result_kind': 'browser_page_collection', 'documents': [], 'completed_pages': 0,
                'pages': [{'requested_url': url, 'status': 'failed', 'read_kind': 'text',
                           'failure_scope': 'source', 'failure_reason': 'source_error'}]},
                'Page unavailable')
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'}],
            'documents': [{'url': url, 'document_title': '冬の展示', 'text': gallery_name,
                           'captured_subject_id': url + '#subject', 'atomic_text_capture': True}]})

    partial_mail = mode.startswith("mail-partial")
    forecast = mode.startswith("forecast")
    if forecast:
        from nullion.tools import register_weather_forecast_tool
        prompt = f'12月22日の天気と、冬の展示 {url} の会場を教えて。'
        event_name = '69°F'

        def network(url, timeout):
            if '/search?' in url:
                return {'results': [{'name': 'Lake City', 'latitude': 41, 'longitude': -90, 'country': 'Example',
                                     'timezone': 'America/Chicago'}]}
            seen.append('forecast')
            return {'timezone': 'America/Chicago',
                    'current': {'time': '2026-12-21T19:00', 'temperature_2m': 40, 'weather_code': 3},
                    'daily': {'time': ['2026-12-21', '2026-12-22'], 'temperature_2m_max': [47, 69],
                              'temperature_2m_min': [36, 50], 'precipitation_probability_max': [72, 10],
                              'weather_code': [73, 3]}}

        register_weather_forecast_tool(registry, json_get=network)
    elif partial_mail:
        import base64
        from types import SimpleNamespace
        from nullion import tools

        prompt = f'メールの予定名と、冬の展示 {url} の会場を教えて。'

        def mail(invocation, *, provider_id, url, params):
            identifier = url.rsplit('/', 1)[-1]
            seen.append(identifier)
            if identifier == "other":
                raise ValueError("One item unavailable")
            return {"id": identifier, "payload": {"mimeType": "text/plain", "headers": [
                {"name": "Subject", "value": event_name}, {"name": "From", "value": "事務局"}],
                "body": {"data": base64.urlsafe_b64encode(b"2026-12-22").decode()}}}

        monkeypatch.setattr(tools, '_default_email_connector_provider_id', lambda principal: 'fixture')
        monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *args: SimpleNamespace())
        monkeypatch.setattr(tools, '_connector_request_headers', lambda *args: {'Authorization': 'Bearer fixture'})
        monkeypatch.setattr(tools, '_email_messages_endpoint_for_provider', lambda *args: 'https://provider.invalid/messages')
        monkeypatch.setattr(tools, '_connector_json_request', mail)
        tools.register_connector_plugin(registry)
    else:
        register_calendar_plugin(registry, calendar_lister=calendar)
    registry.register(ToolSpec('browser_read_pages', 'Pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), page)
    account = 'weather_forecast' if forecast else 'email_read' if partial_mail else 'calendar_list'
    names = [account, 'browser_read_pages']

    class Model:
        phase = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.phase += 1
            split = mode.startswith("account-first")
            plan = [{'id': 'cal', 'kind': 'fact', 'description': '12月22日の天気' if forecast else '予定名'},
                    {'id': 'arts', 'kind': 'fact', 'description': '会場',
                     'itemized': {'minimum': 1, 'item_sources': [{'title': '冬の展示', 'urls': [url]}],
                                  'fields': [{'id': 'venue', 'kind': 'fact', 'label': '会場'}]}}]
            if self.phase == 1 or (split and self.phase == 3):
                scoped = names if not split else [names[0 if self.phase == 1 else 1]]
                return call('request_tool_scope', {
                    'capabilities': [('weather' if forecast else 'connector') if name == account else 'web' for name in scoped],
                    'evidence_policy': 'fresh', 'tool_names': scoped, 'required_tool_names': scoped,
                    'source_user_requested': True, 'source_evidence': prompt,
                    **({'connector_app_ids': ['google-mail' if partial_mail else 'google-calendar']} if not forecast and account in scoped else {}),
                    'required_outcomes': plan[:1] if split and self.phase == 1 else plan})
            if self.phase == 2 or (split and self.phase == 4):
                args = ({'ids': ['first', 'other'], 'independent_messages': True} if partial_mail else
                        {'start': '2026-12-01T00:00:00Z', 'end': '2026-12-31T23:59:00Z'})
                if forecast:
                    args = {'location_text': 'Lake City', 'forecast_days': 2}
                inspections = [
                    call(account, args)['content'][0],
                    call('browser_read_pages', {'pages': [{'url': url, 'read_kind': 'text'}]})['content'][0]]
                return {'stop_reason': 'tool_use', 'content':
                        [inspections[0 if self.phase == 2 else 1]] if split else inspections}
            assert self.phase == (5 if split else 3), 'Unexpected extra provider call after both reads'
            assert [tool["name"] for tool in options["tools"]] == ["present_research_answer"]
            updates = []
            if forecast:
                packet = next(block['text'] for msg in options['messages'] for block in msg['content']
                              if '"daily_forecasts"' in block.get('text', ''))
                fields = json.loads(packet.splitlines()[-2])['daily_forecasts']
                ref = next(row['evidence_ref'] for row in fields if row['date'] == '2026-12-22')
                updates = [{'id': 'cal', 'status': 'verified', 'evidence': [{'evidence_ref': ref}]}]
            elif mode != "calendar-unavailable":
                packet = next(block['text'] for msg in options['messages'] for block in msg['content']
                              if '"native_account_fields"' in block.get('text', ''))
                fields = json.loads(packet.splitlines()[-2])['native_account_fields']
                ref = next(row['evidence_ref'] for row in fields if row['value'] == event_name)
                updates = [{'id': 'cal', 'status': 'verified', 'evidence': [{'evidence_ref': ref}]}]
            if mode.endswith("page-unavailable"):
                return call('present_research_answer', {'items': [], 'outcome_updates': updates})
            document = _captured_document(options, url)
            return call('present_research_answer', {
                'items': [{'outcome': 'arts', 'title': {'evidence_ref': document['title_evidence_ref']},
                           'fields': {'venue': {'status': 'supported', 'evidence': {
                               'evidence_ref': document['text_windows'][0]['evidence_ref']}}}}],
                'outcome_updates': updates})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as web:
        result = web.post('/api/chat', json={'text': prompt, 'conversation_id': 'web:shared-account-page'})
    assert result.status_code == 200, result.text
    answer = result.json()['text']
    if forecast:
        assert 'Lake City' in answer and '47°F' not in answer and '10%' in answer and 'Dec 22' in answer, answer
    assert sorted(seen) == (['browser', 'forecast'] if forecast else ['browser', 'first', 'other'] if partial_mail else ['browser', 'calendar'])
    assert answer.count(gallery_name) == int(not mode.endswith("page-unavailable")), answer
    assert answer.count(event_name) == int(mode != "calendar-unavailable"), answer
    if mode == "calendar-unavailable":
        assert "予定名" in answer, answer
    assert 'native_account_fields' not in answer
    [turn] = [row for row in runtime.store.list_conversation_events()
              if row.get('event_type') == 'conversation.chat_turn' and row.get('conversation_id') == 'web:shared-account-page']
    assert turn['response_fulfilled'] is (not partial_mail and not mode.endswith("unavailable"))
    assert turn['assistant_reply'] == answer
    assert not runtime.store.list_recent_conversation_events('web:shared-account-page', event_type='conversation.model_failure')


@pytest.mark.parametrize("denied", [1, 2, None], ids=["1", "2", "fixed-empty-publication"])
def test_mixed_search_batch_delivers_success_then_recovers_only_denied_subject(tmp_path, monkeypatch, denied):
    """A real Web comparison retains a paid hit while the other lookup needs the browser."""
    from urllib.error import HTTPError
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, register_search_plugin
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_ENABLED_PLUGINS", "search_plugin")
    monkeypatch.setenv("NULLION_PROVIDER_BINDINGS", "search_plugin=brave_search_provider")
    monkeypatch.setenv("NULLION_BRAVE_SEARCH_API_KEY", "fixture-key")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("mixed-query", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    registry = ToolRegistry()
    titles = ["Hoshi 100", "Kumo 200", "Yuki 300", "Haru 400"]
    facts = ["4時間", "7時間", "9時間", "8時間"]
    urls = [f"https://cameras.test/models/{i}" for i in range(len(titles))]
    subjects = [{"name": name, "evidence_name": name} for name in titles]
    queries = [f"{name} 撮影時間" for name in titles]
    ok = 3 - denied if denied else None
    opened, looked_up = [], []

    def search(query, _limit):
        i = queries.index(query)
        looked_up.append(i)
        if i == denied:
            raise HTTPError("https://search.test/", 402, "Payment Required", {}, None)
        return [{"url": urls[i], "title": titles[i], "snippet": facts[i]}]

    def read(invocation):
        pages, docs = [], []
        for page in invocation.arguments["pages"]:
            url = page["url"]
            i = urls.index(url)
            opened.append(i)
            pages.append({"page_url": url, "requested_url": url, "read_kind": "text", "status": "completed"})
            docs.append({"url": url, "text": facts[i], "document_title": titles[i],
                         "captured_subject_id": url + "#subject", "atomic_text_capture": True})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "pages": pages, "documents": docs})

    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema={"type": "object"}), read)
    monkeypatch.setattr("nullion.providers.resolve_plugin_provider_kwargs", lambda **_: {"web_searcher": search})
    register_search_plugin(registry, web_searcher=search)

    class Model:
        calls = 0
        recovered = False

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call("request_tool_scope", {
                    "capabilities": ["web"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages", "web_search"], "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "models", "kind": "fact", "description": "撮影時間",
                        "itemized": {"minimum": len(subjects), **({"requested_subjects": subjects} if denied else {}),
                                     "fields": [{"id": "duration", "kind": "fact", "label": "撮影時間"}]}}]})
            if self.calls == 2:
                return call("browser_read_pages", {"pages": [{"url": urls[i], "read_kind": "text"} for i in (0, 3)],
                                                  "independent_pages": True})
            assert self.calls <= 5, "Unexpected additional round"
            assert "present_research_answer" in [tool["name"] for tool in options["tools"]]
            if denied is None and self.calls == 3:
                return call("present_research_answer", {"items": [], "search_queries": [
                    {"outcome": "models", "field": "duration", "query": queries[i], "subject": titles[i]}
                    for i in (1, 2)]})
            if self.calls == 4 and not denied:
                remaining = [i for i in (1, 2) if i not in opened]
                if remaining:
                    return call("browser_read_pages", {"pages": [{"url": urls[i], "read_kind": "text"} for i in remaining],
                                                      "independent_pages": True})
            if self.calls == 4 and denied:
                names = [t["name"] for t in options["tools"]]
                assert "browser_read_pages" in names and "web_search" not in names, names
                plans = [json.loads(block["text"].splitlines()[-2]) for message in options["messages"]
                         for block in message["content"] if '"missing_evidence"' in block.get("text", "")]
                assert [r["subject"] for r in plans[-1]["missing_evidence"]] == [titles[denied]]
                assert _captured_document(options, urls[ok])["title"] == titles[ok]
                self.recovered = True
                return call("browser_read_pages", {"pages": [{"url": urls[denied], "read_kind": "text"}]})
            items = []
            documents = {d["source_url"]: d for view in _native_packet(options) for d in view.get("documents", [])}
            for i, url in enumerate(urls):
                if url not in documents:
                    continue
                doc = documents[url]
                items.append({"outcome": "models", "title": {"evidence_ref": doc["title_evidence_ref"]},
                    "fields": {"duration": {"status": "supported", "evidence": {
                        "evidence_ref": doc["text_windows"][0]["evidence_ref"], "quote": facts[i]}}}})
            proposals = [] if self.calls > 3 else [
                {"outcome": "models", "field": "duration", "query": queries[i], "subject": titles[i]} for i in (1, 2)]
            return call("present_research_answer", {"items": items, "search_queries": proposals})

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as web:
        response = web.post("/api/chat", json={"text": "、".join(titles) + "の撮影時間を比較してください。",
                                               "conversation_id": "web:mixed-provider-comparison"})
    assert response.status_code == 200, response.text
    answer = response.json()["text"]
    assert sorted(looked_up) == [1, 2], (looked_up, opened, answer)
    if denied:
        assert model.recovered and opened == [0, 3, ok, denied], (opened, answer)
    else:
        assert sorted(opened) == [0, 1, 2, 3], (opened, answer)
    assert all(value in answer for value in (*facts, *titles)), answer
    turn, = runtime.store.list_recent_conversation_events("web:mixed-provider-comparison",
                                                          event_type="conversation.chat_turn")
    assert turn["response_fulfilled"] and turn["assistant_reply"] == answer


@pytest.mark.parametrize("listing", [False, True, None, "amend", "scoped"])
def test_browser_only_timeout_keeps_browser_choice_and_allows_scope_correction(tmp_path, monkeypatch, listing):
    """An unavailable source must not trap browser-only discovery in a narrow tool projection."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    registry = ToolRegistry()
    scoped = listing == "scoped"
    if scoped:
        monkeypatch.setenv("NULLION_CODE_MODE", "on")
        registry.register(ToolSpec("browser_run_task", "Interact", ToolRiskLevel.LOW,
            ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}),
            lambda inv: pytest.fail("A batch can read these static pages"))
    failed = 'https://guides.test/outdated'
    directory = 'https://guides.test/list'
    facts = {'https://guides.test/first': ('南館', '入館料 700 円'),
             'https://guides.test/second': ('東館', '入館料 500 円')}
    opened = []

    def read(invocation):
        if listing is None and invocation.arguments['pages'][0].get('retain_link_source') is True:
            from nullion.plugins.browser_plugin.browser_reads import read_pages
            return read_pages(None, invocation)
        pages, documents = [], []
        for page in invocation.arguments["pages"]:
            url = page["url"]
            opened.append(url)
            result = {"page_url": url, "requested_url": url, "read_kind": "text"}
            if url == directory:
                pages.append(dict(result, status="completed"))
                documents.append({"url": url, "text": "展示案内", "document_title": "会場",
                                  "links": [{"title": title, "text": title, "url": target} for target, (title, _) in facts.items()],
                                  "link_coverage": {"scope_found": True}})
            elif url == failed:
                pages.append(dict(result, status="failed", failure_reason="source_timeout"))
            else:
                pages.append(dict(result, status="completed"))
                name, price = facts[url]
                documents.append({"url": url, "text": price, "document_title": name,
                                  "captured_subject_id": url + "#subject", "atomic_text_capture": True})
        return ToolResult(invocation.invocation_id, invocation.tool_name,
                          "completed" if documents else "failed", {
                              "result_kind": "browser_page_collection", "pages": pages, "documents": documents})

    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema={"type": "object"}), read)
    registry.register(ToolSpec("browser_navigate", "Open page", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), input_schema={"type": "object"}),
        lambda inv: ToolResult(inv.invocation_id, inv.tool_name, "completed",
            {"result_kind": "browser_navigation", "page_url": directory, "session_id": "s"})
        if listing == "amend" else pytest.fail("Don't navigate when another batch read works"))
    registry.register(ToolSpec("web_search", "Search", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=("web",), input_schema={"type": "object"}),
        lambda _: pytest.fail("Browser-only search must not use the API"))

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                return call("request_tool_scope", {
                    "capabilities": ["web"], "browser_only": True, "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages", "browser_run_task"] if scoped else ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "fees", "kind": "fact", "description": "入館料",
                        "itemized": {"minimum": 2, "fields": [{"id": "price", "kind": "fact", "label": "料金"}]}}]})
            names = {tool["name"] for tool in options["tools"]}
            assert "web_search" not in names
            if self.calls == 2:
                assert "browser_read_pages" in names and (scoped or "request_tool_scope" not in names)
                if listing is None:
                    return call("browser_read_pages", {"independent_pages": True, "pages": [
                        {"url": url, "read_kind": "text", "follow_link_text": "一覧", "retain_link_source": True} for url in facts]})
                requested = [directory] if scoped else [directory, failed] if listing else [failed]
                return call("browser_read_pages", {"independent_pages": True,
                    "pages": [{"url": url, "read_kind": "text"} for url in requested]})
            if self.calls == 3:
                if scoped:
                    assert {"browser_run_task", "browser_read_pages"} <= names, names
                elif listing is None:
                    assert "browser_read_pages" in names and "request_tool_scope" not in names
                else:
                    assert {"request_tool_scope", "browser_read_pages"} <= names
                    schema = next(t['input_schema'] for t in options['tools'] if t['name'] == 'request_tool_scope')
                    assert schema['properties']['tool_names']['items']['enum'] == ['browser_navigate']
                    assert set(schema['properties']) == {'capabilities', 'tool_names'}
                if listing == "amend":
                    return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_navigate"]})
            if listing == "amend" and self.calls == 4:
                assert "browser_navigate" in names
                return call("browser_navigate", {"url": directory})
            if listing == "amend" and self.calls == 5:
                assert names == {"present_research_answer"}
                return call("present_research_answer", {"items": [], "destination_checks": [
                    {"outcome": "fees", "url": url} for url in facts]})
            if self.calls == 3:
                assert "browser_read_pages" in names
                return call("browser_read_pages", {"pages": [{"url": url, "read_kind": "text"} for url in facts],
                                                    "independent_pages": True})
            assert self.calls == (6 if listing == "amend" else 4) and "present_research_answer" in names
            items = []
            for url, (_, value) in facts.items():
                doc = _captured_document(options, url)
                items.append({"outcome": "fees", "title": {"evidence_ref": doc["title_evidence_ref"]},
                              "fields": {"price": {"status": "supported", "evidence": {
                                  "evidence_ref": doc["text_windows"][0]["evidence_ref"], "quote": value}}}})
            return call("present_research_answer", {"items": items})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as web:
        response = web.post("/api/chat", json={"text": "南館と東館の入館料を比較してください。",
                                               "conversation_id": "web:browser-timeout"})
    assert response.status_code == 200, response.text
    answer = response.json()["text"]
    assert opened == ([directory, *facts] if scoped else list(facts) if listing is None else ([directory] if listing else []) + [failed, *facts])
    assert "page timeout" not in answer
    assert all(value in answer for row in facts.values() for value in row), answer
    turn, = runtime.store.list_recent_conversation_events("web:browser-timeout", event_type="conversation.chat_turn")
    assert turn["response_fulfilled"] and turn["assistant_reply"] == answer
    if listing == "amend":
        first, last = [r["output"] for r in turn["tool_results"] if r["tool_name"] == "request_tool_scope"]
        assert "browser_read_pages" in first["selected_tool_names"]
        assert {"browser_navigate", "browser_read_pages"} <= set(last["selected_tool_names"])
        assert "web_search" not in last["available_tools"]


def test_calendar_showings_repeated_table_title_and_linked_day(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    registry = ToolRegistry()
    url, detail = 'https://arts.test/list', 'https://arts.test/events/2'
    cols = ['December 2026', 'Thu 17', 'Fri 18']
    table = '\t'.join(cols) + '\n夕方の演奏会\t6:15 PM →\t'
    docs = [
        dict(url=url, text='2026-12-17\n朝の演奏会\n10:00\n朝の演奏会\n11:00', atomic_text_capture=True,
             links=[link for i in (1, 2) for link in (
                 dict(url=url+'?date=2026-12-17', text='朝の演奏会', table_row=str(i), table_cell='0'),
                 dict(url=url+f'?at=2026-12-17+{9+i}:00', text=f'{9+i}:00', table_row=str(i), table_cell='1'))]),
        dict(url=detail, text='夕方の演奏会\n案内', document_title='夕方の演奏会', atomic_text_capture=True, links=[]),
        dict(url=url+'/days', text=table, atomic_text_capture=True, table_text=table,
             table_headers=[dict(offset=0, columns=cols)], links=[
                 dict(url=detail, text='夕方の演奏会', table_row='1', table_cell='0'),
                 dict(url=url+'/booking', text='6:15 PM\n→', table_row='1', table_cell='1')])]
    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', dict(
            result_kind='browser_page_collection', documents=docs,
            pages=[dict(page_url=d['url'], requested_url=d['url'], status='completed', read_kind='text') for d in docs]))

    registry.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=('web',), independent_batch=('pages', 'independent_pages'),
        input_schema={'type': 'object'}), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                plan = dict(allow_alternative_items=True, requested_count=dict(count=2, quote='2'),
                    answer=dict(id='title', label='演奏会', presentation='item_identity'), fields=[],
                    timing=[dict(id='day', label='開催日', precision='day', role='required_for_inclusion',
                                 mode='window', event='schedule', date_window=dict(
                                     start='2026-12-17', end='2026-12-17', match='schedule'))])
                return call('request_tool_scope', dict(capabilities=['web'], evidence_policy='fresh',
                    tool_names=['browser_read_pages'], required_tool_names=['browser_read_pages'],
                    required_outcomes=[dict(id='shows', description='演奏会', kind='fact', itemized=plan)]))
            if self.calls == 2:
                return call('browser_read_pages', dict(pages=[dict(url=d['url'], read_kind='text') for d in docs],
                                                       independent_pages=True))
            assert self.calls == 3
            ref = _captured_document(options, url)['text_windows'][0]['evidence_ref']
            title = _captured_document(options, detail)['title_evidence_ref']
            return call('present_research_answer', dict(items=[
                dict(title=dict(evidence_ref=ref, quote='朝の演奏会'), fields=dict(day=dict(
                    status='supported', evidence=dict(evidence_ref=ref, quote='2026-12-17')))),
                dict(title=dict(evidence_ref=title), fields={})]))

    conversation = 'web:shared-table'
    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post('/api/chat', json=dict(conversation_id=conversation, text='2026-12-17 の演奏会を2件'))
    assert response.status_code == 200
    visible = response.json()['text']
    assert '朝の演奏会' in visible and '夕方の演奏会' in visible and '2026-12-17' in visible, visible
    turn, = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
    assert turn['response_fulfilled'] and model.calls == 3


def test_repeated_title_from_rendered_text_reaches_web_reply(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    registry = ToolRegistry()
    url = "https://arts.test/program"
    body = "朝の演奏会\n10:00\n朝の演奏会\n11:00"

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", dict(
            result_kind="browser_rendered_text", page_url=url, text=body, length=len(body),
            document_title="演奏会", rendered_text_verified=True))

    registry.register(ToolSpec("browser_extract_text", "Read text", ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, False, 3, capability_tags=("web",), input_schema={"type": "object"}), read)

    class Model:
        calls = 0

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            self.calls += 1
            if self.calls == 1:
                plan = dict(allow_alternative_items=True, requested_count=dict(count=1, quote="1"),
                            answer=dict(id="title", label="演奏会", presentation="item_identity"), fields=[])
                return call("request_tool_scope", dict(capabilities=["web"], evidence_policy="fresh",
                    tool_names=["browser_extract_text"], required_tool_names=["browser_extract_text"],
                    required_outcomes=[dict(id="shows", description="演奏会", kind="fact", itemized=plan)]))
            if self.calls == 2:
                return call("browser_extract_text", {"selector": "main"})
            assert self.calls == 3
            ref = _captured_document(options, url)["text_windows"][0]["evidence_ref"]
            return call("present_research_answer", dict(items=[
                dict(title=dict(evidence_ref=ref, quote="朝の演奏会"), fields={})]))

    model = Model()
    conversation = "web:rendered-title"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post("/api/chat", json=dict(conversation_id=conversation, text="演奏会の名前を1件"))
    assert response.status_code == 200
    turn, = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
    assert "朝の演奏会" in response.json()["text"], (response.json()["text"], turn["tool_results"][-1])
    assert turn["response_fulfilled"] and model.calls == 3


def test_repeated_shortlist_publishes_fresh_item_from_inherited_scope(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.preferences import save_preferences
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    save_preferences({'outbound_request_mode': 'allow_all'})
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('read', GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    registry = ToolRegistry()
    url = 'https://exhibit.test/show'
    title = '光の庭'
    reads = []
    venues = ['東館', '西館']

    def read(invocation):
        assert invocation.flow_context["_public_research_page_read"] is True
        venue = venues[len(reads)]
        reads.append(invocation.invocation_id)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection',
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url, 'requested_url': url}],
            'documents': [{'url': url, 'document_title': title, 'text': f'{title} — {venue}。' + ('20:00' if len(reads) > 1 else ''),
                           'atomic_text_capture': True}]})

    registry.register(ToolSpec('browser_read_pages', 'Pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 3, capability_tags=('web',), input_schema={'type': 'object'}), read)

    class Provider:
        repeat = False
        steps = 0

        def create(self, **options):
            system = options.get('system', '')
            if 'keys relationship, effect' in system:
                return call('SelectTurnRelationship', {'relationship': 'follow_up', 'effect': 'continue',
                    'target_index': 0, 'target_is_explicit': True, 'confidence': 1})
            if '"evidence_policy"' in system or is_tool_scope_request(options):
                return text(json.dumps({'evidence_policy': 'fresh', 'web_action': 'live_research',
                    'requested_tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'confidence': 1}))
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.steps += 1
            names = [t['name'] for t in options['tools']]
            if self.steps == 1 and not self.repeat:
                return call('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'evidence_policy': 'fresh',
                    'required_outcomes': [{'id': 'show', 'kind': 'fact', 'description': '展示の会場',
                        'itemized': {'minimum': 1, 'allow_alternative_items': True,
                                     'fields': [{'id': 'time', 'label': '時刻', 'request_excerpt': '時刻'}, {'id': 'venue', 'label': '会場', 'request_excerpt': '会場'}]}}]})
            if self.steps == (1 if self.repeat else 2):
                assert 'browser_read_pages' in names, names
                return call('browser_read_pages', {'pages': [{'url': url, 'read_kind': 'text'}]})
            if self.steps > 3 and not self.repeat:
                return call('present_research_answer', {'items': []})
            assert 'present_research_answer' in names, names
            doc = _captured_document(options, url)
            return call('present_research_answer', {'follow_up': {'question': 'どちらにしますか？', 'options': ['入場料', '行き方']}, 'items': [{'outcome': 'show',
                'title': {'evidence_ref': doc['title_evidence_ref']},
                'fields': {**({'time': {'status': 'supported', 'evidence': capture_proof(doc, '20:00')}} if self.repeat else {}),
                           'venue': {'status': 'supported', 'evidence': capture_proof(doc, venues[int(self.repeat)])}}}]})

    provider = Provider()
    cid = 'web:repeat-exhibit'
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=provider), registry)) as api:
        for i, venue in enumerate(venues):
            provider.repeat = bool(i)
            provider.steps = 0
            question = '展示を一つ勧めてください。会場と時刻も教えてください。'
            reply = api.post('/api/chat', json={'conversation_id': cid, 'text': question}).json()
            if not i:
                for role, message in [('user', question), ('bot', reply['text'])]:
                    assert api.post('/api/chat/history/'+cid+'/message', json={'role':role,'text':message}).status_code == 200
            assert venue in reply['text'] and venues[1-i] not in reply['text'], (reply['text'], reads)
    assert '20:00' in reply['text']
    assert len(set(reads)) == 2
    assert provider.steps == 2
    turns = [row for row in runtime.store.list_conversation_events(cid)
             if row.get('event_type') == 'conversation.chat_turn']
    assert turns[-1]['parent_turn_id'] == turns[-2]['turn_id']
    assert turns[-1]['response_fulfilled'] is True


@pytest.mark.parametrize("capabilities", [["web"], ["browser"], ["web", "browser"]])
def test_dated_listing_is_read_in_full_instead_of_its_sidebar(tmp_path, monkeypatch, capabilities):
    """The listing already dates enough picks. Old titles in its sidebar are not leads."""
    from dataclasses import dataclass
    from datetime import timedelta
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.search_coverage import public_search_term
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://search.brave.com/search?q={searchTerms}")
    monkeypatch.setenv("NULLION_WEB_INTERACTIVE_FAST_MODEL", "leftover")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    listing, today = "https://guide.test/new", datetime.now(UTC).date()
    films = ["光の庭", "海の声", "Éclats", "山の道"]
    days = [(today - timedelta(days=n)).isoformat() for n in (3, 6, 9, 90)]
    table = "作品\t公開日\t視聴\n" + "".join(f"{n}\t{d}\t配信館\n" for n, d in zip(films, days))
    sections = [{"title": f"{n}: 配信館", "detail": f"{n}の記録映画。{d}公開。" + "証言と映像で追う。" * 12}
                for n, d in zip(films, days)]
    prose = "\n".join(s["title"] + "\n" + s["detail"] for s in sections)
    documents = {listing: {"url": listing, "document_title": "新作案内", "text": table + prose, "table_text": table,
        "table_headers": [{"offset": 0, "columns": ["作品", "公開日", "視聴"]}], "atomic_text_capture": True,
        "section_records": sections, "links": [
            *({"url": f"{listing}#{i}", "text": n, "table_row": str(i), "table_cell": "0", "listing_content_link": True}
              for i, n in enumerate(films)),
            *({"url": f"https://guide.test/old-{i}", "text": f"旧作{i}: 視聴できる場所", "listing_content_link": True}
              for i in range(3))]}}
    for i in range(6):
        url = f"https://other{i}.test/list"
        documents[url] = {"url": url, "document_title": f"別の案内{i}", "text": "記録映画の紹介。" * 400,
                          "atomic_text_capture": True, "links": []}
    reads, requests, models = [], [], []

    def read(invocation):
        docs, pages = [], []
        for page in invocation.arguments["pages"]:
            url = page["url"]
            reads.append(url)
            doc = documents.get(url)
            if url.startswith("https://search.brave.com/"):
                doc = {"url": url, "text": "結果", "document_title": f"{public_search_term(url)} - Search", "publisher_collection": True, "listing_candidate_capture": True, "atomic_text_capture": True, "links": [
                    {"url": u, "text": d["document_title"], "listing_content_link": True, "listing_candidate": True}
                    for u, d in documents.items()]}
            pages.append({"status": "completed" if doc else "failed", "read_kind": "text",
                          "page_url": url, "requested_url": url})
            docs += [doc] if doc else []
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": docs, "pages": pages})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    window = {"start": (today - timedelta(days=21)).isoformat(), "end": today.isoformat()}
    itemized = {"allow_alternative_items": True, "minimum": 3, "fields": [
        {"id": "why", "label": "見どころ", "presentation": "synthesis"},
        {"id": "day", "label": "公開日", "event": "release", "date_window": window, "qualifies_item": True},
        {"id": "watch", "label": "視聴できる場所", "kind": "source_link", "link_authority": "publisher"}]}

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            requests.append(options)
            models.append((self.model, self.reasoning_effort))
            if len(requests) == 1:
                return call("request_tool_scope", {"capabilities": capabilities, "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": [{"outcome": "films", "query": "新作 記録映画", "fields": ["day", "watch"]}],
                    "required_outcomes": [{"id": "films", "kind": "fact", "description": "新作の記録映画",
                                           "itemized": itemized}]})
            return text("確認できませんでした。")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        assert client.post("/api/chat", json={"conversation_id": "web:dated-listing",
                                              "text": "最近三週間の記録映画を勧めてください。"}).status_code == 200
    # Both offered names for web access keep the planned search.
    assert public_search_term(reads[0]) == "新作 記録映画"
    assert listing in reads and not [url for url in reads if "/old-" in url], reads
    shown = {row["title"] for row in _captured_document(requests[1], listing)["section_records"]}
    assert shown == {f"{name}: 配信館" for name in films[:3]}
    # Every step uses the saved model. The closed evidence form thinks less.
    assert {name for name, _ in models} == {"saved"} and models[1][1] == "low"


def test_an_unlinked_yearless_listing_answers_without_a_second_search(tmp_path, monkeypatch):
    """Its rows reach the writer and are confirmed. Newer unrelated tables and a dead link change nothing."""
    from dataclasses import dataclass
    from datetime import timedelta
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.search_coverage import public_search_term
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES",
                       "https://search.brave.com/search?q={searchTerms} https://www.google.com/search?q={searchTerms}")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    today = datetime.now(UTC).date()
    # Keep every dated row in the one month that names the page.
    last = today if today.day >= 4 else today.replace(day=1) - timedelta(days=1)
    films = ["光の庭", "海の声", "Éclats", "山の道"]
    table = "作品\t公開日\n" + "".join(f"旧作{n}\t{(last - timedelta(days=60 + n)):%B} {5 + n}\n" for n in range(30))
    table += "".join(f"{name}\t{last - timedelta(days=n):%B} {(last - timedelta(days=n)).day}\n"
                     for n, name in enumerate(films))
    listing, dead = "https://guide.test/new", "https://search.brave.com/go/v1#dead"
    documents = {listing: {"url": listing, "document_title": f"新作案内 {last:%B} {last.year}", "text": "案内。" * 800,
        "table_text": table, "table_headers": [{"offset": 0, "columns": ["作品", "公開日"]}],
        "atomic_text_capture": True, "links": []}}
    for i in range(6):
        url = f"https://other{i}.test/list"
        rows = "名前\t点\n" + "".join(f"順位{n}\t{n}.5\n" for n in range(40))
        documents[url] = {"url": url, "document_title": f"別の一覧{i}", "text": "一覧。" * 800, "table_text": rows,
                          "table_headers": [{"offset": 0, "columns": ["名前", "点"]}],
                          "atomic_text_capture": True, "links": []}
    reads, requests = [], []

    def read(invocation):
        docs, pages = [], []
        for page in invocation.arguments["pages"]:
            url = page["url"]
            reads.append(url)
            doc = documents.get(url)
            if "/search?" in url:
                doc = {"url": url, "text": "結果", "document_title": f"{public_search_term(url)} - Search",
                       "publisher_collection": True, "listing_candidate_capture": True, "atomic_text_capture": True,
                       "links": [{"url": u, "text": t, "listing_content_link": True, "listing_candidate": True}
                                 for u, t in [(dead, "閉じた案内\nhttps://gone.test › new\n新作 記録映画"),
                                              *((u, d["document_title"]) for u, d in documents.items())]]}
            pages.append({"status": "completed" if doc else "failed", "read_kind": "text", "page_url": url,
                          "requested_url": url, **({} if doc else {"failure_reason": "source_empty"})})
            docs += [doc] if doc else []
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": docs, "pages": pages})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    window = {"start": (today - timedelta(days=21)).isoformat(), "end": today.isoformat()}
    itemized = {"allow_alternative_items": True, "minimum": 3, "fields": [
        {"id": "why", "label": "見どころ", "presentation": "synthesis"},
        {"id": "day", "label": "公開日", "event": "release", "date_window": window, "qualifies_item": True}]}
    shown = {}

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            requests.append(options)
            if len(requests) == 1:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_search": [{"outcome": "films", "query": "新作 記録映画", "fields": ["day"]}],
                    "required_outcomes": [{"id": "films", "kind": "fact", "description": "新作の記録映画",
                                           "itemized": itemized}]})
            document = _captured_document(options, listing)
            for part in document["text_windows"]:
                lines = part["value"].splitlines()
                for number, ref in (part.get("row_refs_by_line") or {}).items():
                    name, day = lines[int(number) - 1].split("\t")
                    shown[name] = ref, day
            return call("present_research_answer", {"items": [{"outcome": "films",
                "title": {"evidence_ref": shown[name][0], "quote": name},
                "subject_link": {"evidence_ref": document["opened_source_evidence_ref"]},
                "fields": {"why": {"status": "supported", "statement": "証言で追う記録。",
                                   "evidence": {"evidence_ref": shown[name][0]}},
                           "day": {"status": "supported", "statement": shown[name][1], "source_form": "prose",
                                   "evidence": {"evidence_ref": shown[name][0], "quote": shown[name][1]}}}}
                for name in films[:3]]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": "web:unlinked-listing",
                                                  "text": "最近三週間の記録映画を勧めてください。"})
    assert response.status_code == 200
    answer = response.json()["text"]
    assert dead in reads and not [url for url in reads if "google" in url], reads
    assert set(films) <= set(shown)
    for n, name in enumerate(films[:3]):
        assert name in answer and (last - timedelta(days=n)).isoformat() in answer, answer
