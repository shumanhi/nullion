from types import SimpleNamespace
import json
import pytest
from hypothesis import given, strategies as st
from datetime import datetime,UTC,timedelta

from nullion.request_lineage import selected_request_context
from nullion.request_lineage import recent_context_only_turns
from nullion.conversation_runtime import ConversationTurnDisposition as D


@pytest.mark.parametrize('reply',['1','２','٣'])
def test_execution_goal_keeps_selected_request_amendments_and_current_choice(reply):
    from nullion.request_lineage import execution_request
    selected={'parent_turn_id':'owned-parent','original_request':'EWR → LAX, 2031-04-08, 18:00',
        'turns':[{'user':'unrelated fact','context_only':True},
                 {'user':'EWR → LAX, 2031-04-08, 18:00'},
                 {'user':'DTLA, 1 room','assistant':'1. LAX + DTLA\n2. 別の空港'}]}
    goal=execution_request({'selected_request_context':selected},reply)
    assert selected['original_request'] in goal and 'DTLA, 1 room' in goal and reply in goal
    assert 'unrelated fact' not in goal
    assert 'LAX + DTLA' in goal
    assert execution_request({},reply)==reply
    assert execution_request({'selected_request_context':{**selected,'original_request':None}},reply)==reply


def test_execution_goal_does_not_resurrect_replaced_request():
    from nullion.request_lineage import execution_request
    selected={'parent_turn_id':'owned','original_request':'Use the revised dates only.', 'goal_replaced':True,
        'turns':[{'user':'Use old dates.','context_only':True}]}
    assert 'old dates' not in execution_request({'selected_request_context':selected},'1')


def fixture():
    rows=[{'conversation_id':'web:a','workspace_id':'workspace-a','turn_id':'root',
        'parent_turn_id':None,'user_message':'出演者とプロの身長を調べて。','assistant_reply':'対象は？\n1. 出演者\n2. 両方'},
        {'conversation_id':'web:a','workspace_id':'workspace-a','turn_id':'units',
        'parent_turn_id':'root','user_message':'2','assistant_reply':'単位は？\n1. ft\n2. cm'}]
    stored={r['turn_id']:SimpleNamespace(turn_id=r['turn_id'],conversation_id='web:a',branch_id='selected',
        parent_turn_id=r['parent_turn_id'],status='completed',user_message=r['user_message'],
        created_at=datetime.now(UTC)-timedelta(seconds=5),
        disposition=D.INDEPENDENT if r['turn_id']=='root' else D.CONTINUE) for r in rows}
    store=SimpleNamespace(list_recent_conversation_events_after_reset=lambda *a,**kw:rows,
        get_conversation_turn=stored.get,get_conversation_branch=lambda identity:None)
    turn=SimpleNamespace(turn_id='current',branch_id='selected',parent_turn_id='units',
        disposition=D.CONTINUE,conversation_id='web:a')
    return store,turn,rows


@pytest.mark.parametrize('status',['completed','failed'])
def test_a_follow_up_knows_which_links_of_earlier_messages_were_opened(status):
    store,turn,rows=fixture()
    link,other='https://haus.test/a','https://haus.test/b'
    store.get_conversation_turn('root').user_message=f'{link} と {other} を比べて'
    rows[1]['tool_results']=[{'tool_name':'browser_read_pages','status':'completed','output':{'pages':[
        {'requested_url':link,'page_url':'https://haus.test/final','status':status},
        {'requested_url':'https://haus.test/found','status':'completed'}]}}]
    opened=selected_request_context(store,turn,'workspace-a').get('opened_links')
    assert opened==([link] if status=='completed' else None)


def test_a_link_of_an_option_picked_earlier_is_known_as_opened_too():
    from nullion.request_lineage import links_read_before
    store,turn,rows=fixture()
    link='https://haus.test/a'
    rows[0]['numbered_choices']=['別の家',f'{link} を見る']
    rows[1]['tool_results']=[{'tool_name':'browser_read_pages','status':'completed',
        'output':{'pages':[{'requested_url':link,'status':'completed'}]}}]
    opened=selected_request_context(store,turn,'workspace-a')['opened_links']
    assert opened==[link] and links_read_before(opened,'Und jetzt?')==[link] and links_read_before(opened,f'もう一度 {link}')==[]


def test_original_goal_survives_multiple_identity_selected_clarifications():
    store,turn,rows=fixture()
    result=selected_request_context(store,turn,'workspace-a')
    assert result['original_request']==rows[0]['user_message']
    assert [r['turn_id'] for r in result['turns']]==['root','units']
    assert not result['truncated']


@pytest.mark.parametrize('protection',['workspace','conversation','reset','cycle','cancelled','independent'])
def test_history_does_not_cross_boundaries_or_select_an_unrelated_goal(protection):
    store,turn,rows=fixture()
    if protection=='workspace':rows[1]['workspace_id']='workspace-b'
    elif protection=='conversation':store.get_conversation_turn('units').conversation_id='web:b'
    elif protection=='reset':
        store.list_recent_conversation_events=lambda *a,**kw:[{'created_at':datetime.now(UTC).isoformat()}]
    elif protection=='cycle':store.get_conversation_turn('units').parent_turn_id='units'
    elif protection=='cancelled':store.get_conversation_branch=lambda identity:SimpleNamespace(status='cancelled')
    else:
        turn.disposition=D.INDEPENDENT
        store.list_recent_conversation_events_after_reset=lambda *a,**kw:pytest.fail('Plain turns must not load ancestry')
    result=selected_request_context(store,turn,'workspace-a')
    if protection=='cycle':assert result['truncated'] and result['original_request'] is None
    else:assert result is None


def test_selected_context_is_bounded_and_exposes_truncation():
    store,turn,rows=fixture()
    store.get_conversation_turn('root').user_message='あ'*10000
    rows[0].update(user_message='あ'*10000,assistant_reply='語'*10000)
    result=selected_request_context(store,turn,'workspace-a')
    assert result['original_request']=='あ'*10000
    assert result['truncated'] and len(json.dumps(result,ensure_ascii=False))<26000


def test_inflight_parent_goal_survives_before_any_assistant_reply_is_saved():
    store,turn,rows=fixture();rows.clear()
    result=selected_request_context(store,turn,'workspace-a')
    assert result['original_request']=='出演者とプロの身長を調べて。'
    assert all(row['assistant']=='' for row in result['turns'])


def test_review_keeps_ancestry_even_when_a_formatted_quote_has_no_text_match():
    from nullion.agent_turn.reports import _completion_review_request_context
    store,turn,rows=fixture();lineage=selected_request_context(store,turn,'workspace-a')
    context=_completion_review_request_context({'tool_flow_context':{
        'selected_request_context':lineage,
        'request_context':{'quoted_message':{'reply_to_text':'単位は？','reply_to_from_bot':True}}}})
    assert context['selected_request_context']['original_request']==rows[0]['user_message']
    assert context['request_context']['quoted_message']['reply_to_text']=='単位は？'


@pytest.mark.parametrize('current',['interrupt','continue'])
def test_replacement_goal_keeps_linked_receipt_facts_without_restoring_the_old_goal(current):
    store,turn,rows=fixture()
    root=store.get_conversation_turn('root');root.user_message='Analyze this receipt.'
    rows[0]['assistant_reply']='Food details. '*55+'Receipt 05B33: eleven sauces were requested.'
    replacement=store.get_conversation_turn('units');replacement.user_message='Notify management only.';replacement.disposition=D.INTERRUPT
    rows[1]['assistant_reply']='The page action failed.'
    if current=='interrupt':
        turn.parent_turn_id='root';turn.disposition=D.INTERRUPT;turn.user_message='Notify management only.'
    context=selected_request_context(store,turn,'workspace-a')
    assert context['original_request']=='Notify management only.'
    receipt=next(r for r in context['turns'] if r['turn_id']=='root')
    assert receipt['context_only'] is True
    assert 'eleven sauces' in receipt['assistant']
    assert not context.get('original_request','').startswith('Analyze')


@pytest.mark.parametrize("current", ["background_follow_up", "continue"])
def test_new_related_research_keeps_prior_results_without_inheriting_their_goal(current):
    from nullion.request_lineage import execution_request

    store, turn, rows = fixture()
    first = store.get_conversation_turn("root")
    first.user_message = "この展示はまだ開催されていますか？"
    rows[0]["assistant_reply"] = "対象の展示は終了しました。"
    next_request = "同じような別の展示も探して。"
    if current == "background_follow_up":
        turn.parent_turn_id = "root"
        turn.disposition = D.BACKGROUND_FOLLOW_UP
        turn.user_message = next_request
    else:
        related = store.get_conversation_turn("units")
        related.disposition = D.BACKGROUND_FOLLOW_UP
        related.user_message = next_request
        turn.user_message = "入場料も教えてください。"
    selected = selected_request_context(store, turn, "workspace-a")
    assert selected["original_request"] == next_request
    assert selected["turns"][0]["context_only"] is True
    assert selected["turns"][0]["assistant"] == "対象の展示は終了しました。"
    assert "required_outcomes" not in selected and not selected.get("goal_replaced")
    goal = execution_request({"selected_request_context": selected}, turn.user_message)
    assert goal.startswith(next_request) and first.user_message not in goal


def test_recovery_references_are_post_reset_owned_bounded_and_never_goals():
    store, turn, rows = fixture()
    rows.extend([
        {'conversation_id': 'web:foreign', 'workspace_id': 'workspace-a', 'turn_id': 'foreign'},
        {'conversation_id': 'web:a', 'workspace_id': 'workspace-b', 'turn_id': 'other-workspace'},
        {'conversation_id': 'web:a', 'workspace_id': 'workspace-a', 'turn_id': 'large',
         'user_message': '語' * 5000, 'assistant_reply': '事実' * 5000},
    ])
    context = recent_context_only_turns(store, turn, 'workspace-a', exclude_ids={'units'})
    assert [row['turn_id'] for row in context] == ['root', 'large']
    assert all(row['context_only'] is True for row in context)
    assert sum(len(row['user']) + len(row['assistant']) for row in context) <= 12000
    assert len(context[-1]['user']) == 1000
    assert len(context[-1]['assistant']) == 4000
    store.list_recent_conversation_events_after_reset = lambda *a, **kw: []
    assert recent_context_only_turns(store, turn, 'workspace-a') == []


@pytest.mark.parametrize('original',['出演者の音楽を調べて','Investiga la música de estos artistas','Research these artists and their music'])
def test_completion_review_uses_same_verified_goal_as_native_execution(original):
    from nullion.agent_turn.policy import _completion_review_original_request
    from nullion.request_lineage import execution_request
    context={'selected_request_context':{'parent_turn_id':'owned','original_request':original,
        'turns':[{'user':original,'assistant':'1. Provide the source URL.'}]}}
    state={'user_message':'https://source.example/event','tool_flow_context':context}
    assert _completion_review_original_request(state)==execution_request(context,state['user_message'])
    assert original in _completion_review_original_request(state)
    assert _completion_review_original_request({'user_message':'new','tool_flow_context':{'user_request':original}})=='new'


def test_recent_browser_capture_only_follows_selected_ancestry():
    from time import time
    from tests.test_browser_capture_reuse_contract import capture
    from nullion.source_observation_contract import compact_source_observations

    store, turn, rows = fixture()
    url = "https://example.com/results"

    def result(identity, price):
        return {"tool_name": "browser_run_task", "status": "completed", "invocation_id": identity,
                "output": compact_source_observations(capture(url, time(), price), retain_result_page=True)}

    rows[0]["tool_results"] = [result("selected", "$20")]
    rows.append({**rows[-1], "turn_id": "unrelated", "tool_results": [result("unrelated", "$70")]})
    snapshot = selected_request_context(store, turn, "workspace-a")["browser_snapshot"]
    assert snapshot["source_invocation_id"] == "selected"
    assert snapshot["page"]["text"] == "$20\nOtra opción $35"

    turn.disposition = D.REVISE
    assert selected_request_context(store, turn, "workspace-a")["browser_snapshot"]["source_invocation_id"] == "selected"
    turn.disposition = D.INTERRUPT
    assert "browser_snapshot" not in (selected_request_context(store, turn, "workspace-a") or {})


def test_durable_reply_reference_survives_revision_and_rejoins_the_same_active_chain():
    from nullion.request_lineage import active_turn_for_repeated_reply_reference, execution_request

    store, turn, rows = fixture()
    quote = {'platform':'telegram', 'reply_to_message_id':43, 'reply_to_from_bot':True,
        'reply_to_text':'販売通知・光祭。1. 延長　2. 停止'}
    reference = {'event_type':'conversation.turn_recorded', 'conversation_id':'web:a',
        'turn_id':'root', 'reply_context':quote}
    store.list_recent_conversation_events_after_reset = lambda *a, event_type, **kw: (
        [reference] if event_type == 'conversation.turn_recorded' else rows)
    store.get_conversation_head = lambda cid: {'active_turn_id':'units', 'active_branch_id':'selected'}
    selected = selected_request_context(store, turn, 'workspace-a')
    assert selected['reply_references'] == [{'platform':'telegram', 'message_id':'43', 'text':quote['reply_to_text']}]
    assert quote['reply_to_text'] in execution_request({'selected_request_context':selected}, '３か月。')
    assert active_turn_for_repeated_reply_reference(store, 'web:a', quote) == 'units'
    assert active_turn_for_repeated_reply_reference(store, 'web:a', {**quote, 'reply_to_message_id':44}) is None
    assert active_turn_for_repeated_reply_reference(store, 'web:a', {**quote, 'reply_to_from_bot':False}) is None
    assert active_turn_for_repeated_reply_reference(store, 'web:b', quote) is None
    store.list_recent_conversation_events_after_reset = lambda *a, **kw: []
    assert active_turn_for_repeated_reply_reference(store, 'web:a', quote) is None


def test_receiptless_repeat_requires_the_same_bot_chat_and_topic():
    from nullion.request_lineage import active_turn_for_repeated_reply_reference

    store, _, _ = fixture()
    for identity in ('root', 'units'):
        store.get_conversation_turn(identity).conversation_id = 'telegram:123'
    quote = {'platform': 'telegram', 'reply_to_message_id': 43, 'message_thread_id': 9,
             'reply_to_from_bot': True, 'reply_to_own_bot': True, 'reply_to_text': '案内'}
    reference = {'event_type': 'conversation.turn_recorded', 'conversation_id': 'telegram:123',
                 'turn_id': 'root', 'reply_context': quote}
    store.list_recent_conversation_events_after_reset = lambda *a, **kw: [reference]
    store.get_conversation_head = lambda cid: {'active_turn_id': 'units', 'active_branch_id': 'selected'}

    def matched(current, conversation='telegram:123'):
        return active_turn_for_repeated_reply_reference(store, conversation, current, require_own_bot=True)

    assert matched({**quote, 'reply_to_text': 'Translated notice'}) == 'units'
    assert matched({**quote, 'message_thread_id': 10}) is None
    assert matched({**quote, 'reply_to_own_bot': False}) is None
    assert matched(quote, 'telegram:456') is None
    reference['reply_context'] = {**quote, 'reply_to_own_bot': False}
    assert matched(quote) is None


@given(st.integers(1, 10), st.sampled_from(['日付', 'Fecha', 'موعد']), st.booleans(), st.booleans())
def test_pending_list_continuation_preserves_the_plan_without_parent_evidence(count, label, terminal, malformed):
    from nullion.request_outcomes import apply_scope, snapshot
    from nullion.workflow_recovery import checkpoint_for_state
    from nullion.tools import ToolRegistry

    store, turn, rows = fixture()
    outcomes = apply_scope({}, {'required_outcomes': [
        {'id': 'x', 'description': label, 'itemized': {
            'minimum': count, 'allow_alternative_items': True, 'fields': [
                {'id': 'a', 'label': label, 'kind': 'fact', 'presentation': 'item_identity'},
                {'id': 'b', 'label': '時間', 'kind': 'fact', 'required': True, 'qualifies_item': True,
                 'date_window': {'start': '2026-12-17', 'end': '2026-12-17', 'match': 'schedule'}},
                {'id': 'c', 'label': '予告', 'kind': 'source_link', 'required': False}]}},
        {'id': 'y', 'description': '添付', 'kind': 'artifact'}]}, [])
    recorded = snapshot(outcomes)
    recorded['outcomes'][0]['evidence'] = [{'value': 'old observation'}]
    if malformed:
        recorded['outcomes'][0]['itemized'] = {'fields': 'bad'}
    key = 'terminal_request_outcomes' if terminal else 'request_outcomes'
    rows[-1].update(response_fulfilled=False, tool_results=[
        {'tool_name': 'request_tool_scope', 'output': {key: recorded}}])
    selected = selected_request_context(store, turn, 'workspace-a')
    checkpoint = checkpoint_for_state(dict(tool_flow_context={'selected_request_context': selected},
        principal_id='u', conversation_id=turn.conversation_id, cleanup_scope='fresh',
        user_message='1', tool_registry=ToolRegistry()))
    assert checkpoint.outcomes['y']['status'] == 'pending'
    row = checkpoint.outcomes['x']
    assert row['status'] == 'pending' and not row['evidence']
    if malformed:
        assert 'itemized' not in row
    else:
        assert row['itemized'] == outcomes['x']['itemized']


@given(st.sampled_from(['cursor', 'file_read', 'browser']), st.booleans(), st.booleans())
def test_linked_coverage_preserves_scope_without_parent_evidence(source, fulfilled, required):
    from nullion.workflow_recovery import checkpoint_for_state

    store, turn, rows = fixture()
    scope = {'coverage_source': source} if source != 'browser' else {}
    if source == 'cursor':
        scope['coverage_tools'] = {'alpha': True, 'beta': False}
    outcome = {'id': 'open', 'kind': 'read_coverage', 'required': required, 'description': '全件',
               'status': 'pending', 'evidence': [{'invocation_id': 'old'}], **scope}
    rows[-1].update(response_fulfilled=fulfilled, tool_results=[
        {'tool_name': 'request_tool_scope', 'output': {'terminal_request_outcomes': {
            'version': 1, 'outcomes': [outcome]}}}])
    context = selected_request_context(store, turn, 'workspace-a')
    if fulfilled or not required:
        assert 'coverage_scopes' not in context and 'required_outcomes' not in context
        return
    state = {'tool_flow_context': {'selected_request_context': context}, 'cleanup_scope': 'new',
             'principal_id': 'a', 'conversation_id': 'web:a', 'user_message': '2',
             'tool_registry': SimpleNamespace(get_spec={}.get)}
    restored = checkpoint_for_state(state).outcomes['open']
    assert restored == {k: v for k, v in {**outcome, 'evidence': []}.items() if k != 'id'}


@given(st.sampled_from(["عرض", "歌舞伎", "palco"]), st.booleans(), st.booleans(), st.booleans())
def test_linked_search_subject_survives_only_an_unchanged_public_goal(topic, changed, private, fulfilled):
    store, turn, rows = fixture()
    for index, row in enumerate(rows):
        goal = {"kind": "fact", "required": True, "id": "other" if changed and index else "goal",
                "description": topic}
        output = {"capabilities": ["account"] if private and index else ["web"],
                  "selected_tool_names": ["browser_read_pages"], "evidence_policy": "fresh",
                  "request_outcomes": {"outcomes": [goal]}}
        if not index:
            output["initial_public_search"] = [topic + " unrelated"]
        row.update(response_fulfilled=fulfilled, tool_results=[
            {"tool_name": "request_tool_scope", "status": "completed", "output": output}])
    result = selected_request_context(store, turn, "workspace-a")
    assert result.get("public_search_subject", ()) == (() if changed or private or fulfilled else (topic,))


@pytest.mark.parametrize("reference_only", [True, False])
def test_linked_search_cannot_skip_a_missing_or_reference_only_turn(reference_only, monkeypatch):
    from copy import copy

    store, turn, rows = fixture()
    middle = copy(store.get_conversation_turn("units"))
    middle.turn_id = "middle"
    store.get_conversation_turn.__self__["middle"] = middle
    store.get_conversation_turn("units").parent_turn_id = "middle"
    rows[1]["parent_turn_id"] = "middle"
    for index, event in enumerate(rows):
        scope = {"capabilities": ["web"], "evidence_policy": "fresh", "selected_tool_names": ["browser_read_pages"],
                 "request_outcomes": {"outcomes": [{"id": "goal", "description": "東京", "kind": "fact", "required": True}]}}
        if not index:
            scope["initial_public_search"] = ["東京"]
        event.update(response_fulfilled=False, tool_results=[
            {"tool_name": "request_tool_scope", "status": "completed", "output": scope}])
    if reference_only:
        rows.insert(1, dict(rows[1], turn_id="middle", parent_turn_id="root", approval_resume=True))
        monkeypatch.setattr("nullion.chat_history_projection.model_history_user_message", lambda *a, **kw: "receipt")
    result = selected_request_context(store, turn, "workspace-a")
    assert len(result["turns"]) == 3
    assert "public_search_subject" not in result
