"""Complete saved replies remain readable without broadening workspace access."""
from datetime import UTC,datetime
import json
from types import SimpleNamespace
import pytest
from nullion.conversation_history_tools import _chat_history_search_result,compact_history_search_output
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolInvocation

@pytest.fixture
def history(tmp_path,monkeypatch):
    from nullion import chat_store
    monkeypatch.setenv('HOME',str(tmp_path));monkeypatch.setenv('NULLION_HOME',str(tmp_path/'home'));chat_store._store=None
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db')
    body='First subject: '+'詳細 '*900+'\nSecond subject: house music.\nThird subject: music and makeup.\nSources: https://example.org/second https://example.org/third'
    runtime.store.add_conversation_event({'conversation_id':'web:source','workspace_id':'workspace_admin','turn_id':'source-id',
        'event_type':'conversation.chat_turn','created_at':datetime.now(UTC).isoformat(),'user_message':'比較','assistant_reply':body})
    def invoke(args):
        return _chat_history_search_result(runtime=runtime,conversation_id='web:source',workspace_id='workspace_admin',
            invocation=ToolInvocation(invocation_id='read',principal_id='web:source',tool_name='chat_history_search',arguments=args))
    return runtime,body,invoke


def test_search_marks_excerpt_and_exact_read_retains_missing_subjects_and_links(history):
    _,body,invoke=history
    search=invoke({'query':'比較','limit':1});row=search.output['matches'][0]
    assert row['assistant_reply_truncated'] and 'https://example.org/third' not in row['assistant_reply']
    result=invoke({'read_turn_id':row['turn_id']})
    assert result.status=='completed' and result.output['reference_only']
    record=result.output['matches'][0]
    assert record['assistant_reply']==body and record['reply_window']['next_start_char'] is None
    compact=compact_history_search_output(result.output)
    assert compact['matches'][0]['assistant_reply']==body
    assert 'Second subject: house music.' in compact['matches'][0]['assistant_reply']


def test_read_pages_use_exact_unicode_character_offsets_and_compaction_cursor(history):
    _,body,invoke=history;offset=0;parts=[]
    while True:
        result=invoke({'read_turn_id':'source-id','start_char':offset,'max_chars':200})
        row=compact_history_search_output(result.output,max_chars=1600)['matches'][0]
        assert row['reply_window']['start_char']==offset and row['assistant_reply']==body[offset:row['reply_window']['end_char']]
        parts.append(row['assistant_reply']);next_offset=row['reply_window']['next_start_char']
        if next_offset is None:break
        assert next_offset>offset;offset=next_offset
    assert ''.join(parts)==body


@pytest.mark.parametrize('args',[{'read_turn_id':'missing'},{'read_turn_id':True},{'read_turn_id':'source-id','start_char':True},
    {'read_turn_id':'source-id','start_char':-1},{'read_turn_id':'source-id','max_chars':1000000},
    {'read_turn_id':'source-id','start_char':1000000}])
def test_invalid_or_stale_read_never_falls_back_to_another_reply(history,args):
    _,_,invoke=history;result=invoke(args)
    assert result.status=='failed' and not result.output.get('matches')


def test_read_cannot_cross_workspace_or_choose_ambiguous_identifier(history):
    runtime,body,invoke=history
    runtime.store.add_conversation_event({'conversation_id':'web:private','workspace_id':'workspace_private','turn_id':'private',
        'event_type':'conversation.chat_turn','created_at':datetime.now(UTC).isoformat(),'user_message':'比較','assistant_reply':'secret'})
    assert invoke({'read_turn_id':'private'}).status=='failed'
    runtime.store.add_conversation_event({'conversation_id':'web:other','workspace_id':'workspace_admin','turn_id':'source-id',
        'event_type':'conversation.chat_turn','created_at':datetime.now(UTC).isoformat(),'user_message':'Other','assistant_reply':'different'})
    assert invoke({'read_turn_id':'source-id'}).status=='failed'


@pytest.mark.parametrize('fulfilled',[None,False])
def test_exact_read_skips_discovery_restart_without_suppressing_material_failure(history,fulfilled):
    from nullion.chat_operator import _turn_result_should_retry_with_saved_history
    _,_,invoke=history;result=invoke({'read_turn_id':'source-id'})
    outcome=SimpleNamespace(tool_results=[result],response_fulfilled=fulfilled,reached_iteration_limit=False,
        artifacts=[],suspended_for_approval=False)
    assert _turn_result_should_retry_with_saved_history(outcome) is (fulfilled is False)


def test_tiny_context_budget_never_returns_a_nonadvancing_reply_page(history):
    _,_,invoke=history;result=invoke({'read_turn_id':'source-id'})
    compact=compact_history_search_output(result.output,max_chars=700)
    assert not compact['matches'] and compact['reason']=='history_context_budget_exhausted'


def _add_turns(runtime, turns):
    for number, (asked, answered) in enumerate(turns):
        runtime.store.add_conversation_event({'conversation_id': 'web:source', 'workspace_id': 'workspace_admin',
            'turn_id': f't{number}', 'event_type': 'conversation.chat_turn', 'user_message': asked, 'assistant_reply': answered,
            'created_at': datetime(2026, 12, 1, 12, number, 0, 269623, tzinfo=UTC).isoformat()})


def test_a_match_that_ranks_last_still_shows_its_link(history):
    runtime, _, invoke = history
    # The words of the search stand in the questions of the failed tries. The turn with the link was asked in other words.
    failed = [(f'馬鈴薯 Kartoffel {n}', f'Kartoffel: nichts gefunden. https://example.org/other-{n} ' + '詳細 ' * 280) for n in range(7)]
    _add_turns(runtime, [('schau dort nach', 'Kartoffel: [Karten](https://example.org/tickets/7)'), *failed])
    result = invoke({'query': 'Kartoffel', 'limit': 8})
    turns = [row['turn_id'] for key in ('matches', 'structured_matches') for row in result.output[key]]
    assert len(turns) == len(set(turns)) == 8
    shown = compact_history_search_output(result.output)
    assert len(json.dumps(shown, ensure_ascii=False)) <= 10_000
    assert [row['turn_id'] for row in shown['matches']] == [row['turn_id'] for row in result.output['matches']]
    [wanted] = [row for row in shown['matches'] if row['turn_id'] == 't0']
    assert wanted['structured_refs'][0]['url'] == 'https://example.org/tickets/7'
    assert shown['matches'][-1]['assistant_reply_truncated'] is (shown['matches'][-1]['turn_id'] != 't0')


def test_a_link_from_the_saved_chat_can_be_given_again_and_an_invented_one_cannot(history):
    from nullion.request_outcomes import ground_research_links

    runtime, _, invoke = history
    _add_turns(runtime, [('schau dort nach', 'Kartoffel: [Karten](https://example.org/tickets/7)')])
    found = invoke({'query': 'Kartoffel'})
    answer = 'Der Link ist [Karten](https://example.org/tickets/7), nicht [andere](https://example.org/tickets/8).'
    shown = ground_research_links(answer, [found], lambda _: False)
    assert 'https://example.org/tickets/7' in shown and '(not opened)' in shown
    assert 'https://example.org/tickets/8' not in shown
    assert 'https://example.org/tickets/7' not in ground_research_links(answer, [], lambda _: False)


def test_the_sent_copy_of_a_turn_is_not_a_second_match():
    from nullion.conversation_history_tools import _dedupe_history_events
    from nullion.turn_performance import with_performance

    turn = {'conversation_id': 'telegram:1', 'turn_id': 'telegram-update:1', 'user_message': 'Kartoffel',
            'assistant_reply': 'Gefunden.\n\nMehr dazu.', 'created_at': '2026-12-01T12:00:03.596071+00:00'}
    sent = {**turn, 'turn_id': 'chat-store:1:2', 'source': 'chat_history', 'created_at': '2026-12-01T12:00:03+00:00',
            'assistant_reply': with_performance(turn['assistant_reply'], '_Performance · 3.0s · Total tokens 10 · Cached prompts 1_')}
    asked_again = {**sent, 'turn_id': 'chat-store:3:4', 'created_at': '2026-12-01T12:05:00+00:00'}
    assert _dedupe_history_events([turn, sent, asked_again], scan_limit=None) == [turn, asked_again]


def _listed(result, *links):
    """Which of these links an answer may give after this search."""
    from nullion.request_outcomes import ground_research_links

    return [link for link in links if link in ground_research_links(f'Hier: {link} bitte', [result], lambda _: False)]


def test_every_whole_link_that_a_read_page_shows_can_be_given_again(history):
    runtime, _, invoke = history
    link = 'https://example.org/items/{}'.format
    body = '\n'.join(f'{n}. [Stück {n}]({link(n)}) aus Holz' for n in range(1, 13)) + '\nhttps://example.org/Berlin_(Film)'
    _add_turns(runtime, [('Liste', body)])
    whole = invoke({'read_turn_id': 't0'})
    assert _listed(whole, link(10), link(12), 'https://example.org/Berlin_(Film)', link(13)) == [
        link(10), link(12), 'https://example.org/Berlin_(Film)']
    # The page ends inside link 12. What is left of it reads like link 1.
    end = body.index(link(12)) + len(link(1))
    cut = invoke({'read_turn_id': 't0', 'max_chars': end})
    assert cut.output['matches'][0]['assistant_reply'].endswith(link(1))
    assert _listed(cut, link(10), link(12)) == [link(10)]
    later = invoke({'read_turn_id': 't0', 'start_char': body.index(link(11)), 'max_chars': 100})
    assert link(11) in later.output['matches'][0]['shown_links'] and link(10) not in later.output['matches'][0]['shown_links']
    assert 'shown_links' not in compact_history_search_output(whole.output)['matches'][0]


def test_a_whole_link_in_the_found_passage_can_be_given_again_and_a_cut_one_cannot(history):
    from nullion.conversation_history_tools import _event_record

    link = 'https://example.org/items/{}'.format
    body = '詳細 ' * 500 + '\n'.join(f'{n}. [Stück {n}]({link(n)}) aus Holz' for n in range(1, 13))
    event = {'conversation_id': 'web:source', 'turn_id': 't', 'assistant_reply': body,
             '_history_search_excerpt': f' … 9. [Stück 9]({link(9)}) aus Holz 10. [Stück 10]({link(10)}) aus Holz 11. [Stück 11]({link(1)} … '}
    assert _event_record(event, index=1)['shown_links'] == [link(9), link(10)]
