"""Resolve selected request context by stored turn identity, never quoted prose."""
from collections.abc import Mapping
from datetime import datetime
from copy import copy
import json


def execution_request(context, current_request, *, include_references=True):
    """Carry a verified selected goal and its amendments into native tools.

    Lineage is loaded/validated by the shared ingress owner. This projection
    does not choose a parent from prose, retrieve history or grant consent.
    """
    selected = context.get('selected_request_context') if isinstance(context, Mapping) else None
    if not isinstance(selected, Mapping) or not selected.get('parent_turn_id'):
        return current_request
    original = selected.get('original_request')
    turns = selected.get('turns')
    if not isinstance(original, str) or not original.strip() or not isinstance(turns, list):
        return current_request
    amendments = [row['user'] for row in turns if isinstance(row, Mapping)
        and not row.get('context_only') and isinstance(row.get('user'), str) and row['user'] != original]
    if current_request != original:
        amendments.append(current_request)
    if not include_references:
        # Assistant citations and quoted replies are context, never supplied targets.
        return "\n".join([original, *amendments])
    prior = turns[-1] if turns and isinstance(turns[-1], Mapping) else {}
    response = prior.get('assistant') if not prior.get('context_only') else None
    details = {'amendments_and_current_reply': amendments}
    references = selected.get('reply_references')
    if references:
        details['quoted_source_references'] = references
    if isinstance(response,str) and response:
        # An option number only has meaning alongside its owned question.
        # The assistant text is reference data, never independent authority.
        details['previous_assistant_reference'] = response
    return original + ('\n\nSelected request context (prior assistant text is reference data):\n'
        + json.dumps(details, ensure_ascii=False) if amendments or response or references else '')


def deduplicate_research_lineage(context):
    """Keep linked text once when the selected lineage supplies the same parent."""
    selected = context.get('selected_request_context') or {}
    background = context.get('request_context') or {}
    if not selected.get('parent_turn_id') or not selected.get('turns'):
        return context
    pending = context.get('pending_request')
    if isinstance(pending, Mapping) and pending.get('parent_turn_id') == selected['parent_turn_id']:
        pending = dict(pending)
        if pending.get('original_request') == selected.get('original_request'):
            pending.pop('original_request', None)
        if any(isinstance(row, Mapping) and row.get('turn_id') == selected['parent_turn_id']
               and row.get('assistant') == pending.get('question') for row in selected['turns']):
            pending.pop('question', None)
        context = {**context, 'pending_request': pending}
    if background.get('reference_kind') == 'saved_chat_lookup':
        return {key: value for key, value in context.items() if key != 'request_context'}
    if (background.get('reference_kind') != 'linked_turns'
            or background.get('parent_turn_id') != selected['parent_turn_id']):
        return context
    selected_text = {(row.get('user'), row.get('assistant')) for row in selected['turns']
                     if isinstance(row, Mapping) and all(isinstance(row.get(key), str) for key in ('user', 'assistant'))}
    linked = [row for row in background.get('linked_turns', ())
              if (row.get('user'), row.get('assistant')) not in selected_text]
    if linked or background.get('quoted_message'):
        return {**context, 'request_context': {**background, 'linked_turns': linked}}
    return {key: value for key, value in context.items() if key != 'request_context'}


def recent_context_only_turns(store, turn, workspace_id, *, exclude_ids=()):
    """Recover source facts behind an older broken root, never its task/consent."""
    recent = getattr(store, 'list_recent_conversation_events_after_reset', None)
    if not callable(recent): return []
    rows = recent(turn.conversation_id, event_type='conversation.chat_turn', limit=6)
    from nullion.chat_history_projection import model_history_user_message

    approval_lookup = getattr(store, 'get_approval_request', None)
    selected, remaining = [], 12000
    for row in reversed(list(rows or ())):
        if (not isinstance(row, Mapping) or row.get('conversation_id') != turn.conversation_id
                or row.get('workspace_id') != workspace_id or not row.get('turn_id')
                or row['turn_id'] in exclude_ids):
            continue
        user = str(model_history_user_message(row, approval_lookup=approval_lookup) or '')[:min(1000,remaining)]
        assistant = str(row.get('assistant_reply') or '')[:min(4000,max(0,remaining-len(user)))]
        selected.append({'turn_id':row['turn_id'],'created_at':row.get('created_at'),
            'user':user,'assistant':assistant,'context_only':True})
        remaining -= len(user)+len(assistant)
        if remaining <= 0: break
    return list(reversed(selected))


def selected_ancestor_turns(store, turn):
    """Traverse only the selected typed request lineage, including revised inputs."""
    if turn is None:
        return []
    disposition = str(getattr(turn.disposition, "value", turn.disposition))
    if not turn.parent_turn_id or disposition not in {"continue", "revise", "background_follow_up"}:
        return []
    reset_at = None
    recent = getattr(store, "list_recent_conversation_events", None)
    if callable(recent):
        resets = recent(turn.conversation_id, event_type="conversation.session_reset", limit=1)
        if resets:
            try:
                reset_at = datetime.fromisoformat(str(resets[-1].get("created_at") or "").replace("Z", "+00:00")).timestamp()
            except (ValueError, TypeError):
                return []
    parents, seen = [], {turn.turn_id}
    selected_branches = {turn.branch_id}
    parent_id = turn.parent_turn_id
    for _ in range(12):
        if not parent_id or parent_id in seen:
            break
        seen.add(parent_id)
        parent = store.get_conversation_turn(parent_id)
        if parent is None or parent.conversation_id != turn.conversation_id:
            break
        if reset_at is not None:
            try:
                if parent.created_at.timestamp() <= reset_at:
                    break
            except (ValueError, TypeError, AttributeError):
                break
        branch = store.get_conversation_branch(parent.branch_id)
        branch_status = str(getattr(getattr(branch, "status", None), "value", getattr(branch, "status", "")))
        if branch_status == "cancelled":
            break
        if str(getattr(parent.status, "value", parent.status)) == "cancelled" and not (
                branch_status == "superseded" and getattr(branch, "superseded_by_branch_id", None) in selected_branches):
            break
        parents.append(parent)
        selected_branches.add(parent.branch_id)
        parent_id = parent.parent_turn_id
    return parents


def _reply_message_key(context):
    if not isinstance(context, Mapping) or context.get('reply_to_from_bot') is not True:
        return None
    platform = str(context.get('platform') or '').strip().lower()
    message_id = str(context.get('reply_to_message_id') or '').strip()
    thread_id = str(context.get('message_thread_id') or '').strip() if platform == 'telegram' else ''
    return (platform, message_id, thread_id) if platform and message_id else None


def _recent_reply_references(store, conversation_id, *, require_own_bot=False):
    recent = getattr(store, 'list_recent_conversation_events_after_reset', None)
    if not callable(recent):
        return {}
    references = {}
    for event in recent(conversation_id, event_type='conversation.turn_recorded', limit=32):
        if event.get('event_type') != 'conversation.turn_recorded' or event.get('conversation_id') != conversation_id:
            continue
        context = event.get('reply_context')
        key = _reply_message_key(context)
        if (key and event.get('turn_id') and
                (not require_own_bot or context.get('reply_to_own_bot') is True)):
            references[event['turn_id']] = {'platform': key[0], 'message_id': key[1],
                'text': str(context.get('reply_to_text') or '')[:2000],
                **({'message_thread_id': key[2]} if key[2] else {})}
    return references


def active_turn_for_repeated_reply_reference(store, conversation_id, reply_context, *, require_own_bot=False):
    """Use a repeated exact reference to finish the selected amendment chain."""
    key = _reply_message_key(reply_context)
    get_head = getattr(store, 'get_conversation_head', None)
    if key is None or not callable(get_head):
        return None
    if require_own_bot and (key[0] != 'telegram' or reply_context.get('reply_to_own_bot') is not True):
        return None
    head = get_head(conversation_id) or {}
    turn = store.get_conversation_turn(head['active_turn_id']) if head.get('active_turn_id') else None
    if (turn is None or turn.conversation_id != conversation_id or turn.branch_id != head.get('active_branch_id')
            or turn.disposition not in {'continue', 'revise'}
            or str(getattr(turn.status, 'value', turn.status)) == 'cancelled'):
        return None
    references = _recent_reply_references(store, conversation_id, require_own_bot=require_own_bot)
    chain = [turn, *selected_ancestor_turns(store, turn)]
    for ancestor in chain:
        if ancestor.disposition == 'interrupt':
            break
        reference = references.get(ancestor.turn_id, {})
        if (reference.get('platform'), reference.get('message_id'), reference.get('message_thread_id', '')) == key:
            return turn.turn_id
    return None


def _public_plan(event):
    from nullion.request_outcomes import _reused_observation

    results = event.get('tool_results') or ()
    if (not isinstance(results, (list, tuple)) or not results or not isinstance(results[0], Mapping)
            or results[0].get('tool_name') != 'request_tool_scope' or results[0].get('status') != 'completed'
            or _reused_observation(results[0])):
        return None
    scope = results[0].get('output')
    if (not isinstance(scope, Mapping) or scope.get('capabilities') != ['web']
            or scope.get('selected_tool_names') != ['browser_read_pages'] or scope.get('evidence_policy') != 'fresh'):
        return None
    if any(not isinstance(row, Mapping) or (
            row.get("tool_name") == "request_tool_scope"
            and (not isinstance(row.get("output"), Mapping) or row["output"].get("scope_changed") is not False))
            for row in results[1:]):
        return None
    return scope


def _public_search_subject(event):
    scope = _public_plan(event)
    return _search_vocabulary(event, scope) if scope else ()


def _search_vocabulary(event, scope, *, linked_queries=()):
    """Use observed searches or queries from a directly linked public plan."""
    from nullion.request_outcomes import _reused_observation
    from nullion.search_coverage import observed_source_urls, public_search_term
    from nullion.research_ranking import passage_analyzer

    results = event["tool_results"]
    try:
        analyzer = passage_analyzer()
    except ImportError:
        return ()
    words = set()
    for row in results[1:]:
        if (row.get('tool_name') != 'browser_read_pages' or _reused_observation(row)
                or row.get('status') != 'completed' or not isinstance(row.get('output'), Mapping)):
            continue
        observed = observed_source_urls(row['output'])
        for page in row['output'].get('pages') or ():
            if not isinstance(page, Mapping) or page.get('reused_from') or page.get('status') != 'completed':
                continue
            url = page.get('requested_url')
            if (url and url == page.get('page_url') and url in observed and (query := public_search_term(url))):
                words.update(analyzer.analyze(query))
    if not words:
        # A linked plan may have opened item pages directly. Admit only its
        # explicit public query terms that also occur in the scoped outcome.
        for entry in linked_queries:
            query = entry.get("query") if isinstance(entry, Mapping) else entry
            if isinstance(query, str):
                words.update(analyzer.analyze(query))
    if not words:
        return ()
    # A turn can issue multiple searches. Only reuse words also present
    # in its input or required public outcomes, never page text.
    descriptions = [goal.get('description') for goal in
                    (scope.get('request_outcomes') or {}).get('outcomes', ())
                    if isinstance(goal, Mapping) and goal.get('required')]
    subject = ' '.join(text for text in [event.get('user_message'), *descriptions] if isinstance(text, str))
    return tuple(dict.fromkeys(word for part in subject.split()
                               if '@' not in part and not any(c.isdigit() for c in part)
                               for word in analyzer.analyze(part) if word.isalpha() and word in words))


def _linked_public_terms(events):
    """Follow an unfinished public goal only through its selected ancestry."""
    from nullion.agent_turn.destinations import _browser_discovery_plan

    pending = None
    for event in reversed(events):
        if event is None:
            break
        scope = _public_plan(event)
        if not scope:
            break
        rows = (scope.get("request_outcomes") or {}).get("outcomes") or ()
        goals = {row["id"]: row for row in rows if isinstance(row, Mapping) and row.get("id")}
        identities = {key for key, row in goals.items() if row.get("required")}
        if pending is not None and identities != pending:
            break
        discovery = identities and _browser_discovery_plan(scope, goals)
        queries = (scope.get("initial_public_search") or ()) if discovery else ()
        if subject := _search_vocabulary(event, scope, linked_queries=queries):
            return subject
        if not discovery or event.get("response_fulfilled") is not False:
            break
        pending = identities
    return ()


def recent_public_terms(state):
    """Vocabulary already searched in this conversation, never a continuation or authority."""
    recent = getattr(state.get("runtime_store"), "list_recent_conversation_events_after_reset", None)
    conversation, workspace = state.get("conversation_id"), state.get("workspace_id")
    if not callable(recent) or not conversation or not workspace:
        return ()
    # A failed date-only search can itself be the most recent turn.
    # Include its predecessor only across a continuous public read boundary.
    events = recent(conversation, event_type="conversation.chat_turn", limit=2)
    terms = set()
    for event in reversed(events or ()):
        if event.get("conversation_id") != conversation or event.get("workspace_id") != workspace:
            break
        public = _public_search_subject(event)
        if not public:
            break
        terms.update(public)
        if event.get("response_fulfilled") is not False:
            break
    return terms


def _earlier_open_parts(events, *, known):
    """What earlier questions of this chain left open, oldest first, until a later answer proves it.

    A follow-up that asks something else can finish without them. They are reference only and require nothing.
    """
    from nullion.request_outcomes import unfinished_event_outcomes

    still_open = {}
    for event in events:
        if event is None:
            continue
        for receipt in event.get('tool_results') or ():
            output = receipt.get('output') if isinstance(receipt, Mapping) else None
            record = (output.get('terminal_request_outcomes') or output.get('request_outcomes')
                      if isinstance(output, Mapping) else None)
            for row in (record.get('outcomes') or ()) if isinstance(record, Mapping) else ():
                # A finished answer covers all that its plan required.
                if isinstance(row, Mapping) and (row.get('status') == 'verified' or (
                        event.get('response_fulfilled') is True and row.get('required') is True)):
                    still_open.pop(row.get('id'), None)
        for row in unfinished_event_outcomes(event):
            still_open[row['id']] = {'id': row['id'], 'description': row['description'][:400]}
    return [row for identity, row in still_open.items() if identity not in known][-8:]


def _addresses(text):
    """The links in a text, all written the same way."""
    from nullion.task_frames import extract_url_target

    return {target.normalized_value for word in text.split() if (target := extract_url_target(word))}


def links_read_before(opened, current_words):
    """Links of earlier messages that were opened then. One that the current message names again is not among them."""
    return sorted(set(opened) - _addresses(current_words))


def _opened_pages(events, turn_ids):
    """What the reads of these turns asked for and got, as in `_addresses`."""
    return {address for turn_id in turn_ids for row in (events.get(turn_id) or {}).get('tool_results') or ()
            if isinstance(row, Mapping) and isinstance(row.get('output'), Mapping)
            for page in row['output'].get('pages') or ()
            if isinstance(page, Mapping) and page.get('status') == 'completed' and isinstance(page.get('requested_url'), str)
            for address in _addresses(page['requested_url'])}


def selected_request_context(store, turn, workspace_id):
    """A bounded, reset-aware ancestry read only for an explicit continuation.

    History explains the current request; it cannot authorize an action or
    override a cancellation, revision or replacement in the current message.
    """
    parent = getattr(turn, 'parent_turn_id', None)
    disposition = getattr(turn, 'disposition', None)
    if not parent or disposition not in {'continue', 'revise', 'background_follow_up', 'interrupt'}:
        return None
    recent = getattr(store, 'list_recent_conversation_events_after_reset', None)
    if not callable(recent):
        return None
    ancestry = turn
    if disposition == 'interrupt':
        # Replacement cancels the old goal, not the observed source details
        # explicitly linked to it. This reference-only view cannot grant action
        # continuation or revive the old task's requirements.
        ancestry = copy(turn)
        ancestry.disposition = 'continue'
    from nullion.turn_dispatch_choices import accepted_words

    allowed = {ancestor.turn_id:ancestor for ancestor in selected_ancestor_turns(store, ancestry)}
    events = recent(turn.conversation_id, event_type='conversation.chat_turn', limit=50)
    indexed = {row.get('turn_id'):row for row in events or () if isinstance(row, Mapping)
        and row.get('conversation_id') == turn.conversation_id}
    from nullion.chat_history_projection import model_history_user_message

    approval_lookup = getattr(store, 'get_approval_request', None)
    selected, seen, identity, truncated = [], set(), parent, False
    reference_only = disposition in {'interrupt', 'background_follow_up'}
    original = getattr(turn, 'user_message', None) if reference_only else None
    text_truncated, remaining = False, 12000
    accepted, given = [], set()
    for _ in range(8):
        row = indexed.get(identity)
        ancestor = allowed.get(identity)
        if (identity in seen or ancestor is None
                or row is not None and row.get('workspace_id') != workspace_id):
            truncated = True
            break
        seen.add(identity)
        user = ancestor.user_message
        approval_receipt = False
        if row is not None and row.get('approval_resume'):
            projected = model_history_user_message(row, approval_lookup=approval_lookup)
            if isinstance(projected, str) and projected != row.get('user_message'):
                user, approval_receipt = projected, True
        assistant = row.get('assistant_reply','') if row is not None else ''
        if not isinstance(user,str) or not user.strip() or not isinstance(assistant,str):
            truncated = True
            break
        if not reference_only and not approval_receipt:
            original = user if len(user) <= 12000 else None
        given.update(_addresses(user))
        user_cap = min(1000, remaining)
        assistant_cap = min(4000, max(0, remaining-min(len(user),user_cap)))
        text_truncated |= len(user) > user_cap or len(assistant) > assistant_cap
        selected.append({'turn_id':identity, 'user':user[:user_cap], 'assistant':assistant[:assistant_cap],
            **({'context_only':True} if reference_only or approval_receipt else {}),
            **({'context_kind':'scheduled_approval_receipt'} if approval_receipt else {})})
        remaining -= len(selected[-1]['user']) + len(selected[-1]['assistant'])
        before = indexed.get(ancestor.parent_turn_id) or {}
        if not reference_only and not approval_receipt and before.get('workspace_id') == workspace_id:
            accepted.append(accepted_words(user, before.get('assistant_reply'), before.get('numbered_choices') or ()))
            given.update(_addresses(accepted[-1]))
        relationship = getattr(ancestor,'disposition',None)
        if relationship not in {'continue','revise','background_follow_up','interrupt'}:
            break
        if relationship in {'interrupt', 'background_follow_up'}:
            reference_only = True
        identity = ancestor.parent_turn_id
        if not identity:
            break
        if remaining <= 0:
            text_truncated = True
            break
    else:
        truncated = True
    if not selected:
        return None
    selected.reverse()
    result = {'parent_turn_id':parent, 'original_request':original if not truncated else None,
        'turns':selected, 'truncated':truncated or text_truncated,
        # What the earlier messages took from the answer before them. The caller keeps it apart from the history.
        **({'accepted_words':words} if (words := "\n".join(filter(None, accepted))) else {}),
        # Pages from earlier messages that opened then. The caller keeps them apart from the history too.
        **({'opened_links':sorted(opened)} if (opened := given & _opened_pages(indexed, seen)) else {}),
        **({'goal_replaced':True} if disposition == 'interrupt' else {})}
    if not result.get('goal_replaced'):
        references = _recent_reply_references(store, turn.conversation_id)
        seen_references = set()
        for row in reversed(selected):
            reference = references.get(row['turn_id'])
            if not reference or row.get('context_only'):
                continue
            key = (reference['platform'], reference['message_id'])
            if key not in seen_references and len(seen_references) < 3:
                result.setdefault('reply_references', []).append(reference)
                seen_references.add(key)
    parent_is_receipt = any(row['turn_id'] == parent and row.get('context_kind') == 'scheduled_approval_receipt'
                            for row in selected)
    if disposition == 'continue' and parent in indexed and not parent_is_receipt:
        from nullion.request_outcomes import unfinished_event_outcomes
        coverage_scopes = {}
        obligations = unfinished_event_outcomes(indexed[parent], original_request=result['original_request'],
                                                coverage_scopes=coverage_scopes)
        if obligations:
            result['required_outcomes'] = obligations
        chain = [row['turn_id'] for row in selected if not row.get('context_only')]
        if earlier := _earlier_open_parts([indexed.get(identity) for identity in chain],
                                          known={row['id'] for row in obligations}):
            result['earlier_open_parts'] = earlier
        if coverage_scopes:
            result['coverage_scopes'] = coverage_scopes
    if disposition in {'continue', 'revise'}:
        # A linked revision may select a different detail from the same capture.
        # Retained data is reference-only and cannot replace a required fresh read.
        from datetime import UTC, datetime
        from nullion.conversation_history_tools import browser_snapshot_from_events, compact_history_search_output

        # Preserve gaps for ancestry. A missing event or reference-only
        # receipt is a boundary even when older outcomes share the same ID.
        chain = [indexed.get(row["turn_id"]) if not row.get("context_only") else None for row in selected]
        if not result["truncated"] and (subject := _linked_public_terms(chain)):
            result["public_search_subject"] = subject
        selected_events = [event for event in chain if event is not None]
        snapshot = browser_snapshot_from_events(selected_events, turn.conversation_id, workspace_id,
                                                600, now=datetime.now(UTC).timestamp())
        if snapshot.get('source_invocation_id'):
            result['browser_snapshot'] = compact_history_search_output(
                {'result_kind': 'retained_browser_snapshot', **snapshot}, max_chars=8000)
    return result
