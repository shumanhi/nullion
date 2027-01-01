"""Scoped workspace memory operations with verified persistence receipts."""
from __future__ import annotations

from datetime import UTC, date, datetime, time
import hashlib
import json
import os
import threading

from nullion.memory import UserMemoryKind, _SECRET_OR_TOKEN_RE, memory_entries_for_owner, memory_owner_for_workspace, place_fact, text_replaced_by, user_time_zone, UserMemoryEntry, _slug_key
from nullion.tools import ToolInvocation, ToolRegistryOverlay, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _action_receipt, begin_tool_action

_SPECS = {
    "memory_search": ToolSpec(
        "memory_search", "Read this workspace's saved preferences and temporary context using a focused topic query. "
        "Use chat_history_search for earlier conversations and document references; memory is not a file inventory.",
        ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        input_schema={"type": "object", "properties": {"query": {"type": "string"}, "limit": {"type": "integer", "minimum": 1, "maximum": 20}}, "additionalProperties": False},
        capability_tags=("conversation_history",), code_mode_allowed=True, code_mode_keep_native=True, reads_saved_data=True),
    "memory_save": ToolSpec(
        "memory_save", "Persist an explicitly requested workspace memory. Use preference for how the user wants things done, fact for things about the user, and environment_fact for their setup. "
        "It is kept until the user deletes it. Set keep_until only when the user gave an end date themselves, and tell them that date. "
        "Quote the current human request as source_quote. Never claim it is saved until persisted is true. "
        "Do not save tool inventories, temporary failures, file contents or credentials as personal memory. "
        "To forget something use memory_forget. Never write a placeholder over it: that keeps the old text.",
        ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        input_schema={"type": "object", "properties": {
            "key": {"type": "string", "minLength": 1, "maxLength": 60}, "value": {"type": "string", "minLength": 1, "maxLength": 2000},
            "kind": {"type": "string", "enum": [kind.value for kind in UserMemoryKind]},
            "source_quote": {"type": "string", "minLength": 1},
            "keep_until": {"type": "string", "format": "date", "description": "Last day to keep it, YYYY-MM-DD. Only if the user gave one."},
            "search_words": {"type": "string", "maxLength": 120, "description": "A few related single words that help find this later."}},
            "required": ["key", "value", "kind", "source_quote"], "additionalProperties": False},
        # Offered directly like the search once selected, so a request to remember needs no program.
        capability_tags=("conversation_history",), code_mode_keep_native=True),
    "memory_forget": ToolSpec(
        "memory_forget", "Delete saved memories when the user asks to forget them. Take the memory_ids from memory_search "
        "and pass only those the user means. If it is unclear which ones, ask with numbered options first. "
        "Nullion itself asks the user before it deletes several, or after other sources were read. "
        "Quote the current human request as source_quote. Never claim something is forgotten until deleted is true. "
        "It does not change earlier chats, and it is not for reminders, jobs or trackers.",
        ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
        input_schema={"type": "object", "properties": {
            "memory_ids": {"type": "array", "items": {"type": "string", "minLength": 1}, "minItems": 1, "maxItems": 20},
            "source_quote": {"type": "string", "minLength": 1}},
            "required": ["memory_ids", "source_quote"], "additionalProperties": False},
        capability_tags=("conversation_history",), code_mode_keep_native=True, code_mode_allowed=False,
        handler_managed_approval=True),
}


def _end_of_day(value: object) -> datetime | None:
    """The end of that day where the user is."""
    try:
        day = date.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return datetime.combine(day, time(23, 59, 59), user_time_zone()).astimezone(UTC)


def _name(entry) -> str:
    return entry.key.replace('_', ' ')


class MemoryToolRegistry(ToolRegistryOverlay):
    def __init__(self, delegate, *, runtime, workspace_id, conversation_id, user_message=None, resumed=False):
        self._delegate = delegate
        self._runtime = runtime
        self._owner = memory_owner_for_workspace(workspace_id)
        self._conversation_id = conversation_id
        if user_message is None:
            head_reader = getattr(runtime.store, 'get_conversation_head', None)
            turn_reader = getattr(runtime.store, 'get_conversation_turn', None)
            head = (head_reader(conversation_id) or {}) if callable(head_reader) else {}
            turn = turn_reader(head.get('active_turn_id', '')) if callable(turn_reader) else None
            user_message = getattr(turn, 'user_message', '')
        self._source_user_message = str(user_message or '')
        # What a continued request read before its pause isn't known here.
        self._confirm_forgetting = bool(resumed)
        self._forget_lock = threading.Lock()

    _extra_specs = _SPECS

    def _said_by_the_user(self, quote: object) -> bool:
        said = ' '.join(self._source_user_message.split())
        return isinstance(quote, str) and bool(quote.strip()) and ' '.join(quote.split()) in said

    def note_other_tool(self, name: str) -> None:
        """A page, mail, file or old chat may have suggested a delete, so from now on the user confirms it."""
        if name in _SPECS or self._confirm_forgetting:
            return
        try:
            tags = self.get_spec(name).capability_tags or ()
        except KeyError:
            tags = ()
        if "scope_request" not in tags:
            self._confirm_forgetting = True

    def _review_of(self, invocation: ToolInvocation, gone):
        """The card for exactly these memories as they are now: a refusal to return, or None after a yes."""
        from nullion.approval_resume import claim_approved_tool_use
        from nullion.approvals import ApprovalStatus, create_approval_request
        from nullion.reviewed_arguments import reviewed_arguments_context, same_reviewed_arguments

        def refusal(reason, message, **output):
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'denied',
                              {'deleted': False, 'reason': reason, 'message': message, **output}, message)

        def waiting(approval):
            return refusal('approval_required', 'The user has to confirm which memories are deleted.',
                           requires_approval=True, approval_id=approval.approval_id)

        store = self._runtime.store
        shown = json.dumps([invocation.invocation_id, sorted((entry.entry_id, entry.key, entry.value) for entry in gone)])
        state = hashlib.sha256(shown.encode()).hexdigest()
        for approval in store.list_approval_requests():
            context = approval.context or {}
            if ((approval.action, approval.resource, approval.requested_by)
                    != ('use_tool', invocation.tool_name, invocation.principal_id)
                    or context.get('approval_invocation_id') != invocation.invocation_id
                    or not same_reviewed_arguments(context, invocation.tool_name, invocation.arguments)):
                continue
            if approval.status is ApprovalStatus.PENDING:
                return waiting(approval)
            if (approval.status is not ApprovalStatus.APPROVED or context.get('decision_mode') != 'once'
                    or not claim_approved_tool_use(store, approval.approval_id)):
                return refusal('memory_delete_not_approved', 'This was not approved. Nothing was deleted.')
            if context.get('memory_state') != state:
                return refusal('memory_changed', 'A memory changed after the question. Nothing was deleted.')
            return None
        approval = create_approval_request(
            requested_by=invocation.principal_id, action='use_tool', resource=invocation.tool_name,
            context={'tool_name': invocation.tool_name, 'approval_invocation_id': invocation.invocation_id,
                     'tool_permission_scope': 'exact_invocation', 'asks_each_time': True,
                     'memory_names': [_name(entry) for entry in gone], 'memory_state': state,
                     **reviewed_arguments_context(invocation.tool_name, invocation.arguments, salt=invocation.invocation_id)})
        store.add_approval_request(approval)
        return waiting(approval)

    def _names_of_answered_card(self, invocation: ToolInvocation) -> list[str]:
        """What the card of this call named, if the user said yes to it."""
        from nullion.approvals import ApprovalStatus

        for approval in self._runtime.store.list_approval_requests():
            context = approval.context or {}
            if (approval.resource == invocation.tool_name and approval.requested_by == invocation.principal_id
                    and approval.status is ApprovalStatus.APPROVED
                    and context.get('approval_invocation_id') == invocation.invocation_id):
                return [str(name) for name in context.get('memory_names') or ()]
        return []

    def _forget(self, invocation: ToolInvocation, entries, failure):
        """Delete all the named memories, or none of them. An earlier text kept with one goes with it."""
        ids = invocation.arguments.get('memory_ids')
        if not isinstance(ids, list) or not 1 <= len(ids) <= 20 or not all(isinstance(item, str) for item in ids):
            return failure('invalid_memory_ids')
        if not self._said_by_the_user(invocation.arguments.get('source_quote')):
            return failure('unverified_memory_source')
        saved = {entry.entry_id: entry for entry in entries}
        if not saved.keys() & set(ids) and (names := self._names_of_answered_card(invocation)):
            message = f"Already deleted from memory: {', '.join(names)}."
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                {'deleted': False, 'already_deleted': True, 'message': message, 'name': ', '.join(names), 'suppress_activity': True})
        if any(identity not in saved for identity in ids):
            return failure('memory_not_found')
        gone, store = tuple(saved[identity] for identity in dict.fromkeys(ids)), self._runtime.store
        with self._forget_lock:
            # One at a time would otherwise be a way around the question for several.
            confirm, self._confirm_forgetting = self._confirm_forgetting or len(gone) > 1, True
        if confirm and (refusal := self._review_of(invocation, gone)) is not None:
            return refusal
        if not begin_tool_action():
            return failure('request_cancelled')
        from nullion.runtime_persistence import save_user_memory_entries

        try:
            # The database first: a failure leaves everything as it was.
            store._memory_checkpoint_path = save_user_memory_entries([], self._runtime.checkpoint_path, obsolete=gone)
        except Exception:
            return failure('memory_persistence_failed')
        for entry in gone:
            # Stays marked as changed, so no save that was already under way brings it back.
            store.remove_user_memory_entry(entry.entry_id)
        # The names only, never the text: tool results are stored with the chat.
        names = [_name(entry) for entry in gone]
        message = f"Deleted from memory: {', '.join(names)}. It can't be brought back there. Earlier chats still contain what was said there."
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
            {'deleted': True, 'deleted_count': len(gone), 'message': message, 'suppress_activity': True,
             'action_receipt': _action_receipt(action='deleted', object_type='memory', object_id=gone[0].entry_id,
                                               summary=message, objects=names)})

    def invoke(self, invocation: ToolInvocation):
        if invocation.tool_name not in _SPECS:
            return self._delegate.invoke(invocation)

        def failure(reason):
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
                              {'deleted' if invocation.tool_name == 'memory_forget' else 'persisted': False,
                               'reason': reason, 'suppress_activity': True}, error=reason)

        if os.environ.get('NULLION_MEMORY_ENABLED', '1').strip().lower() in {'0', 'false', 'off', 'no'}:
            return failure('memory_disabled')
        args = invocation.arguments
        try:
            entries = memory_entries_for_owner(
                self._runtime.store, self._owner, checkpoint_path=getattr(self._runtime, 'checkpoint_path', None),
            )
        except Exception:
            return failure('memory_recall_unavailable')
        if invocation.tool_name == 'memory_search':
            from nullion.builder_memory import select_memory_entries_for_prompt
            from nullion.memory_recall import matching_facts, past_words
            try:
                limit = max(1, min(20, int(args.get('limit', 10))))
            except (TypeError, ValueError):
                return failure('invalid_limit')
            query = str(args.get('query') or '')
            selected = select_memory_entries_for_prompt(entries, limit_multiplier=20)
            if query:
                selected = matching_facts(selected, query, limit=limit,
                                          past=past_words(self._runtime.store, self._conversation_id))
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                {'matches': [{'memory_id': entry.entry_id, 'key': entry.key, 'value': entry.value, 'kind': entry.kind.value}
                             for entry in selected[:limit] if not _SECRET_OR_TOKEN_RE.search(entry.value)], 'suppress_activity': True})
        if invocation.tool_name == 'memory_forget':
            return self._forget(invocation, entries, failure)
        key = args.get('key')
        value = args.get('value')
        quote = args.get('source_quote')
        if not all(isinstance(item, str) and item.strip() for item in (key, value, quote)) or len(key) > 60 or len(value) > 2000:
            return failure('invalid_memory_fields')
        try:
            kind = UserMemoryKind(args.get('kind'))
        except (TypeError, ValueError):
            return failure('invalid_memory_kind')
        keep_until = None
        if args.get('keep_until') is not None:
            keep_until = _end_of_day(args['keep_until'])
            if keep_until is None or keep_until <= datetime.now(UTC):
                return failure('invalid_keep_until')
        if _SECRET_OR_TOKEN_RE.search(key + ' ' + value):
            return failure('secret_memory_prohibited')
        if not self._said_by_the_user(quote):
            return failure('unverified_memory_source')
        for existing in entries:
            if existing.entry_id not in getattr(self._runtime.store, '_dirty_memory_entry_ids', ()):
                self._runtime.store._user_memory_collection_for_kind(existing.kind)[existing.entry_id] = existing
        if not begin_tool_action():
            return failure('request_cancelled')
        store = self._runtime.store
        pending_before = set(store._dirty_memory_entry_ids)
        from nullion.builder_memory import _clean_search_words
        place = place_fact(entries, owner=self._owner, key=key, kind=kind, requested=True, keep_until=keep_until)
        previous, value, now = place.previous, value.strip(), datetime.now(UTC)
        older = [item for item in (previous, *place.obsolete) if item is not None]
        # The question that found the old fact must find the new one.
        words = ' '.join([str(args.get('search_words') or ''), *(f'{item.search_words} {item.value}' for item in older)])
        entry = UserMemoryEntry(
            entry_id=place.entry_id, owner=self._owner, kind=kind, key=_slug_key(key), value=value,
            source='explicit_memory_tool', created_at=previous.created_at if previous and previous.created_at else now,
            updated_at=now, expires_at=keep_until, search_words=_clean_search_words(words, value),
            replaced_value=text_replaced_by(value, *older))
        for item in place.obsolete:
            store.remove_user_memory_entry(item.entry_id)
        store.add_user_memory_entry(entry)
        touched = {entry.entry_id, *(item.entry_id for item in place.obsolete)}
        try:
            from nullion.runtime_persistence import save_user_memory_entry
            path = save_user_memory_entry(entry, self._runtime.checkpoint_path, place.obsolete)
            for identity in touched:
                if store.get_user_memory_entry(identity) is (entry if identity == entry.entry_id else None):
                    store._dirty_memory_entry_ids.discard(identity)
                    store._memory_reinforcement_only_ids.discard(identity)
            store._memory_checkpoint_path = path
        except Exception:
            # Put back what was there, unless someone changed it meanwhile.
            restore = {item.entry_id: item for item in older}
            for identity in touched:
                if store.get_user_memory_entry(identity) is not (entry if identity == entry.entry_id else None):
                    continue
                store.remove_user_memory_entry(identity)
                if identity in restore:
                    store.add_user_memory_entry(restore[identity])
                if identity not in pending_before:
                    store._dirty_memory_entry_ids.discard(identity)
            return failure('memory_persistence_failed')
        # Never the saved or the old text: tool results are stored with the chat.
        message = 'Saved the requested memory.' + (
            ' It replaced an earlier text, which can be brought back in the app under Memory.'
            if any(item.value != value for item in older) else '')
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
            {'persisted': True, 'memory_id': entry.entry_id, 'key': entry.key, 'kind': entry.kind.value,
             'expires_at': entry.expires_at.isoformat() if entry.expires_at else None,
             # Proof that the save happened, so a plan step for it can be closed.
             'action_receipt': _action_receipt(action='saved', object_type='memory', object_id=entry.entry_id,
                                               summary=message),
             'message': message, 'suppress_activity': True})
