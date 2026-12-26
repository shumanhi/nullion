"""Scoped workspace memory operations with verified persistence receipts."""
from __future__ import annotations

from datetime import UTC, date, datetime, time
import os

from nullion.memory import UserMemoryKind, effective_memory_kind, _SECRET_OR_TOKEN_RE, memory_entries_for_owner, memory_owner_for_workspace, place_fact, text_replaced_by, user_time_zone, UserMemoryEntry, _slug_key
from nullion.tools import ToolInvocation, ToolRegistryOverlay, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec, _action_receipt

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
        "Do not save tool inventories, temporary failures, file contents or credentials as personal memory.",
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
}


def _end_of_day(value: object) -> datetime | None:
    """The end of that day where the user is."""
    try:
        day = date.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return datetime.combine(day, time(23, 59, 59), user_time_zone()).astimezone(UTC)


class MemoryToolRegistry(ToolRegistryOverlay):
    def __init__(self, delegate, *, runtime, workspace_id, conversation_id, user_message=None):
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

    _extra_specs = _SPECS

    def invoke(self, invocation: ToolInvocation):
        if invocation.tool_name not in _SPECS:
            return self._delegate.invoke(invocation)

        def failure(reason):
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed',
                              {'persisted': False, 'reason': reason, 'suppress_activity': True}, error=reason)

        if os.environ.get('NULLION_MEMORY_ENABLED', '1').strip().lower() in {'0', 'false', 'off', 'no'}:
            return failure('memory_disabled')
        args = invocation.arguments
        try:
            entries = memory_entries_for_owner(
                self._runtime.store, self._owner, checkpoint_path=getattr(self._runtime, 'checkpoint_path', None),
                principal_id=invocation.principal_id,
                calendar_query=str(args.get("query") or "") if invocation.tool_name == "memory_search" else None,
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
            now = datetime.now(UTC)
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                {'matches': [{'memory_id': entry.entry_id, 'key': entry.key, 'value': entry.value, 'kind': effective_memory_kind(entry, now).value}
                             for entry in selected[:limit] if not _SECRET_OR_TOKEN_RE.search(entry.value)], 'suppress_activity': True})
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
        user_text = self._source_user_message
        if not user_text or ' '.join(quote.split()) not in ' '.join(user_text.split()):
            return failure('unverified_memory_source')
        for existing in entries:
            if existing.entry_id not in getattr(self._runtime.store, '_dirty_memory_entry_ids', ()):
                self._runtime.store._user_memory_collection_for_kind(existing.kind)[existing.entry_id] = existing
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
