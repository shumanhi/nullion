"""Shared reasoning instruction, independent of workflow, language and provider.

This is part of the existing producer call, not a separate reviewer, intent
classifier or permission grant.
"""
from dataclasses import dataclass
from collections.abc import Mapping
from typing import Annotated, Literal
from typing_extensions import TypedDict
from pydantic import StringConstraints, TypeAdapter, ValidationError
from pathlib import Path
from contextlib import contextmanager
from contextvars import ContextVar
from itertools import islice
import json
import re

_ACTION_REVIEWER = ContextVar("nullion_action_reviewer", default=None)
REVIEW_INSPECTION_MAX_WINDOWS = 128
REVIEW_INSPECTION_CHAR_BUDGET = 24_000
REVIEW_INSPECTION_MAX_WINDOW_CHARS = 12_000
RETAINED_INSPECTION_CHAR_BUDGET = 48_000
# A menu word can stand hundreds of times on one page.
_LITERAL_MATCHES = 200
_OTHER_MATCHES = 8
_OTHER_MATCH_CHARS = 300
# Enough to cite a name again when its passage is already in the same answer.
_REPEATED_MATCH_CHARS = 240


def mark_review_unavailable(presentation, review):
    """A failed quality reviewer is not an execution or permission verdict."""
    presentation.update(outcome_review_status="unavailable",
        outcome_review_role="helper",
        outcome_review_error=getattr(review, "review_error", None) or "review_unavailable",
        outcome_review_timeout=bool(getattr(review, "review_timed_out", False)))


def review_warning_reply(text, presentation):
    """Legacy handoff: reviewer availability is internal, not answer content."""
    presentation['outcome_review_role'] = 'helper'
    return text


def structured_check_model_client(client):
    """Use the same model with a bounded profile for closed structured steps.

    These are tool-free JSON checks and the final evidence form of a shortlist.
    Research and other response generation retain the configured agent profile. A
    dataclass copy leaves credentials, model selection and the original client
    intact. Adapters without this capability retain their existing behavior.
    """
    import os
    from dataclasses import is_dataclass, replace
    effort = os.environ.get("NULLION_WORKFLOW_CHECK_REASONING_EFFORT", "low").strip().lower()
    if effort not in {"low", "medium", "high"} or not is_dataclass(client):
        return client
    if not hasattr(client, "reasoning_effort") or getattr(client, "reasoning_effort") == effort:
        return client
    try:
        return replace(client, reasoning_effort=effort)
    except (TypeError, ValueError):
        return client


def answer_writing_client(client, *, last_chance):
    """Use the lighter check profile to fill in a list of picks when the model can do nothing else.

    Medium is what Settings saves for everyone, so it isn't a choice to protect. High is.
    Only the last call of a turn lowers it, because long thinking can use up all the time left.
    """
    if last_chance or getattr(client, "reasoning_effort", None) == "medium":
        return structured_check_model_client(client)
    return client


@contextmanager
def action_reasoning_scope(reviewer):
    token = _ACTION_REVIEWER.set(reviewer)
    try:
        yield
    finally:
        _ACTION_REVIEWER.reset(token)


def active_action_review(spec, invocation):
    reviewer = _ACTION_REVIEWER.get()
    if reviewer is None or spec.side_effect_class.value == "read":
        return None
    return reviewer(spec, invocation)



def option_label(value):
    """Number structured choices once, regardless of provider punctuation."""
    import re
    text = str(value).strip()
    while True:
        normalized = re.sub(r"^\d+[.)]\s+", "", text).strip()
        if normalized == text:
            return text
        text = normalized

def selected_file_versions(artifacts):
    """Selected file identity includes bytes, even after a same-size rewrite."""
    import hashlib
    files = []
    for name in artifacts:
        try:
            source = Path(name)
            stat = source.stat()
            # Same-size rewrites can share a filesystem timestamp (or preserve
            # one deliberately). A completion receipt binds bytes, not merely
            # the path's metadata. Stream only selected files; plain turns do
            # no additional work.
            digest = None
            if source.is_file():
                with source.open('rb') as stream:
                    digest = hashlib.file_digest(stream, 'sha256').hexdigest()
            files.append((str(name), stat.st_size, stat.st_mtime_ns, digest))
        except (OSError, ValueError, TypeError):
            files.append((str(name), None, None))
    return files


def outcome_binding(request, context, draft, results, artifacts):
    """Bind review to request-owned facts and current selected file versions."""
    from nullion.request_outcomes import DELIVERY_NOTES
    from nullion.workflow_recovery import fingerprint, result_value
    files = selected_file_versions(artifacts)
    def evidence_row(result):
        output=result_value(result,'output')
        return (result_value(result,'invocation_id'), result_value(result,'tool_name'),
            result_value(result,'status'),
            {key:value for key,value in output.items()
                if key not in DELIVERY_NOTES | {'artifact_producer_receipt_id','terminal_request_outcomes'}}
                if isinstance(output,dict) else output,
            result_value(result,'error'), tuple(result_value(result,'recovered_by',()) or ()))
    return fingerprint({"request": request, "context": context, "draft": draft,
        # These runtime delivery annotations do not change source facts. File
        # selection/version is bound separately above; changing any real tool
        # evidence still invalidates the receipt.
        "files": files, "results": [evidence_row(row) for row in results]})


@dataclass(frozen=True)
class OutcomeReviewReceipt:
    binding: str
    disposition: str
    components: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class ActionReview:
    decision: str
    issues: tuple[str, ...] = ()
    question: str | None = None
    options: tuple[str, ...] = ()
    error: str | None = None
    protocol_errors: tuple[str, ...] = ()
    issue_kind: str | None = None
    step_effect: str | None = None
    concern_scopes: tuple[str, ...] = ()
    advisory: bool = False


def action_review_evidence(results, *, max_results=16, max_chars=24000):
    """Bound source examples without flattening away their contract envelope."""
    selected = list(results)[-max_results:]
    per_result = max(1000, max_chars // max(1, len(selected)))
    evidence = []
    for result in selected:
        remaining = per_result
        omitted = []
        def bounded(value, path=(), depth=0):
            nonlocal remaining
            if depth > 8 or remaining <= 0:
                omitted.append(list(path))
                return None
            if isinstance(value, dict):
                # Scalars and small contract objects survive large collections.
                keys = sorted(value, key=lambda key: (
                    3 if isinstance(value[key], (list, tuple)) else 2 if isinstance(value[key], dict)
                    else 1 if isinstance(value[key], str) else 0,
                    len(value[key]) if isinstance(value[key], (list, tuple, str)) else 0))
                output = {}
                for key in keys[:64]:
                    remaining -= len(str(key)) + 4
                    output[str(key)] = bounded(value[key], (*path, str(key)), depth + 1)
                if len(keys) > 64: omitted.append(list(path))
                return output
            if isinstance(value, (list, tuple)):
                rows = [bounded(item, (*path, index), depth + 1) for index, item in enumerate(value[:3])]
                if len(value) > 3: omitted.append(list(path))
                return rows
            if isinstance(value, str):
                cap = max(0, min(1200, remaining))
                if len(value) > cap: omitted.append(list(path))
                remaining -= min(len(value), cap)
                return value[:cap]
            if value is None or isinstance(value, (bool, int, float)):
                remaining -= 16
                return value
            return bounded(str(value), path, depth)
        output = bounded(result.output)
        evidence.append({'invocation_id': result.invocation_id, 'tool_name': result.tool_name,
            'status': result.status, 'error': result.error, 'output': output,
            'omitted_paths': omitted})
    return evidence


def compact_evidence_value(value, *, max_chars):
    """Bound a JSON evidence object without replacing its schema with prose.

    Omission paths describe the bounded view, never an absent source field.
    Prefer shortening long leaves before sampling collections. The caller keeps
    each invocation's identity/status separately even when its view cannot fit.
    """
    import json
    original = json.dumps(value, ensure_ascii=False, sort_keys=True)
    if len(original) <= max_chars:
        return value, []
    for collection_cap in (64, 16, 8, 3, 1, 0):
        for text_cap in (500, 160, 64, 16, 0):
            omitted = []
            def bounded(item, path=(), depth=0):
                if depth > 12:
                    omitted.append(list(path))
                    return None
                if isinstance(item, str):
                    # These are opaque handles or typed source scopes. A
                    # shortened query can look malformed; a shortened date or
                    # cursor can select the wrong evidence. Omit the containing
                    # view if it cannot fit, never silently alter these values.
                    field = path[-2] if len(path) > 1 and type(path[-1]) is int else path[-1] if path else None
                    if field in {'id', 'query', 'start', 'end', 'url', 'source_url',
                            'provider_id', 'date', 'dateTime', 'next_page_token', 'inventory_version',
                            'invocation_id', 'task_id', 'frame_id', 'approval_id', 'request_id', 'artifact_id',
                            'cursor', 'next_cursor', 'path', 'artifact_path', 'output_path', 'sha256', 'timezone',
                            'artifact_paths', 'source_urls', 'urls', 'task_ids', 'approval_ids', 'request_ids',
                            'source_record_id', 'source_thread_id', 'source_pointer', 'also_observed_in'}:
                        return item
                    if len(item) <= text_cap:
                        return item
                    omitted.append(list(path))
                    # Preserve both ends; leave exact values untouched when
                    # they fit. Omission metadata prevents absence inference.
                    head = text_cap // 2
                    tail = text_cap - head
                    # Joined without a mark, two halves read like one sentence.
                    return f'{item[:head]} … {item[-tail:]}' if tail else ''
                if isinstance(item, dict):
                    return {str(key): bounded(child, (*path, str(key)), depth + 1)
                            for key, child in item.items()}
                if isinstance(item, (list, tuple)):
                    if len(item) > collection_cap:
                        omitted.append(list(path))
                    return [bounded(child, (*path, index), depth + 1)
                            for index, child in enumerate(item[:collection_cap])]
                return item
            result = bounded(value)
            if len(json.dumps(result, ensure_ascii=False, sort_keys=True)) <= max_chars:
                return result, omitted
    return None, [[]]


# A shorter value cut in the middle reads like another value, for example a price that seems to belong to the title.
SHORT_VALUE_CHARS = 160


def keeps_every_field(view, value):
    """Tell a view that only shortened its long texts from one that dropped rows, blanked values or cut short ones."""
    if isinstance(value, dict):
        return isinstance(view, dict) and all(
            str(key) in view and keeps_every_field(view[str(key)], item) for key, item in value.items())
    if isinstance(value, (list, tuple)):
        return (isinstance(view, (list, tuple)) and len(view) == len(value)
                and all(map(keeps_every_field, view, value)))
    return bool(view) if isinstance(value, str) and len(value) > SHORT_VALUE_CHARS else view == value


def evidence_outline(value, *, max_chars):
    """Name what a result holds when there is no room to show it.

    Maps exact JSON pointers to whole short values, so the reader can tell what
    was already found and open the rest. Fields that name, locate or date a
    record come first, then IDs, then other values. A result's own short text is
    what it was opened for, so it goes before its address. A repeated address or
    detail is shown once. A repeated name or date stays with its own record.
    """
    import json

    names = {'title', 'name', 'label', 'heading', 'subject', 'url', 'path'}
    dates = {'start', 'date', 'datetime'}

    def kind_of(field):
        return (field or '').lower().rpartition('_')[2]

    leaves, level, depth = [], [('', None, value, False)], 0
    while level and depth <= 8 and len(leaves) < 2000:
        below = []
        for pointer, field, item, dated in level:
            if isinstance(item, dict):
                kinds = {kind_of(str(key)) for key in item}
                # A dated row without a name needs its other values to say what it holds.
                dated = bool(kinds & dates) and not kinds & names
                below.extend((f"{pointer}/{str(key).replace('~', '~0').replace('/', '~1')}", str(key), child, dated)
                             for key, child in item.items())
            elif isinstance(item, (list, tuple)):
                below.extend((f"{pointer}/{index}", field, child, False) for index, child in enumerate(item[:40]))
            elif isinstance(item, str) and item.strip() and len(item) <= 200 or type(item) in (bool, int, float):
                kind, text = kind_of(field), isinstance(item, str)
                own = pointer == '/text'
                rank = 1 if text and kind == 'id' else 0 if own or dated or text and kind in names | dates else 2
                once = text and (rank or kind in {'url', 'path'})
                leaves.append((rank, depth, len(leaves), pointer, once, item))
        level, depth = below, depth + 1
    shown, seen, used = {}, set(), 2
    for _, _, _, pointer, once, item in sorted(leaves, key=lambda leaf: leaf[:3]):
        cost = len(json.dumps({pointer: item}, ensure_ascii=False))
        if not (once and item in seen) and used + cost <= max_chars:
            shown[pointer] = item
            if once:
                seen.add(item)
            used += cost
    return shown or None


def review_response_schema(schema, *, inspection_invocation_ids=()):
    """Describe both valid protocol responses while retained inspection is open."""
    identities = sorted(set(inspection_invocation_ids))
    if not identities:
        return schema
    inspection = {"type": "object", "additionalProperties": False,
        "required": ["disposition", "evidence_requests"],
        "properties": {"disposition": {"const": "inspect_evidence"},
            "evidence_requests": {**INSPECTION_BATCH_SCHEMA,
                "items": {**INSPECTION_REQUEST_SCHEMA,
                    "required": ["invocation_id", "json_pointer", "offset", "length"],
                    "properties": {"invocation_id": {"enum": identities},
                        **{key: {name: value for name, value in field.items() if name != "default"}
                           for key, field in INSPECTION_REQUEST_SCHEMA["properties"].items()
                           if key in {"json_pointer", "offset", "length"}}}}}}}
    return {"oneOf": [schema, inspection]}


def supports_cursor_pagination(spec):
    schema = getattr(spec, 'input_schema', None) or {}
    return 'page_token' in schema.get('properties', {})


def cursor_page_evidence(*, scope, cursor, next_cursor, result_count, page_complete=True):
    """Adapter-owned receipt for one exact page, not a completeness claim."""
    from nullion.workflow_recovery import fingerprint
    def token(value):
        if value is None or value == "":
            return None
        if not isinstance(value, str):
            raise ValueError("Invalid source continuation token")
        return value
    if not isinstance(result_count, int) or isinstance(result_count, bool) or result_count < 0:
        raise ValueError("Invalid source page count")
    return {"type": "cursor_page", "scope_id": fingerprint(scope), "cursor": token(cursor),
            "next_cursor": token(next_cursor), "result_count": result_count,
            **({} if page_complete else {"page_complete": False})}


def current_read_receipt(result):
    """Successful, executed observations of this run, including stored mapping projections."""
    from nullion.request_outcomes import _reused_observation
    from nullion.source_observation_contract import source_execution_blocked
    from nullion.workflow_recovery import result_value

    return (result_value(result, 'status') == 'completed' and not result_value(result, 'error')
            and not _reused_observation(result) and not source_execution_blocked(result_value(result, 'output')))


@dataclass(frozen=True)
class _CursorRead:
    tool: str
    page: Mapping
    request: object


def _cursor_read(result):
    from nullion.workflow_recovery import result_value

    output = result_value(result, 'output')
    page = output.get('source_pagination') if isinstance(output, Mapping) else None
    if not isinstance(page, Mapping):
        return None
    scope = page.get('scope_id'); count = page.get('result_count')
    tool = result_value(result, 'tool_name', '')
    if (not isinstance(tool, str) or not tool or page.get('type') != 'cursor_page'
            or not isinstance(scope, str) or not scope
            or not isinstance(count, int) or isinstance(count, bool) or count < 0
            or any(value is not None and (not isinstance(value, str) or not value)
                   for value in (page.get('cursor'), page.get('next_cursor')))
            or 'cursor' not in page or 'next_cursor' not in page):
        return None
    return _CursorRead(tool, page, output.get('next_page_request'))


def _cursor_index(results):
    """Only a fresh, unambiguous invocation can own a page or its continuation."""
    from nullion.workflow_recovery import result_id

    index = {}
    for result in results:
        identity = result_id(result)
        if not isinstance(identity, str) or not identity or not current_read_receipt(result):
            continue
        entry = _cursor_read(result)
        # A missing or malformed page with the same invocation cannot borrow
        # the other receipt's cursor, even if it appeared first.
        if index.setdefault(identity, entry) != entry:
            index[identity] = None
    return {key: entry for key, entry in index.items() if entry is not None}


def pending_read_page_requests(results, *, observed_ids=None):
    """Project the adapter's next arguments at an open cursor, including retries across programs."""
    index = _cursor_index(results)
    pending = {identity for chain in _page_chains(index)
               if observed_ids is None or not observed_ids.isdisjoint(chain['page_invocation_ids'])
               or not observed_ids.isdisjoint(chain.get('incomplete_page_invocation_ids', ()))
               for identity in chain['pending_after_invocation_ids']}
    steps = {}
    for identity, entry in index.items():
        step = entry.request
        if (identity not in pending or not isinstance(step, Mapping)
                or step.get('tool_name', entry.tool) != entry.tool):
            continue
        arguments = step.get('arguments', step)
        if isinstance(arguments, Mapping) and arguments.get('page_token') == entry.page['next_cursor']:
            steps[identity] = (entry.tool, dict(arguments), entry.page['scope_id'])
    return steps


def source_pagination_summary(results, *, references=None):
    """Verify declared cursor chains from same-request completed receipts only.

    This proves listing coverage for that opaque adapter scope, never that its
    records are relevant, fully read, current forever, or acted on.
    """
    return _page_chains(_cursor_index(results), references=references)


def _page_chains(index, *, references=None):
    from collections import defaultdict

    groups = defaultdict(list)
    aliases = {identity: reference for reference, identity in (references or {}).items()}
    for identity, entry in index.items():
        groups[(entry.tool, entry.page['scope_id'])].append((entry.page, aliases.get(identity, identity)))
    summaries = []
    for (tool, scope), pages in groups.items():
        by_cursor = defaultdict(list)
        supporting = []
        incomplete = []
        for page, identity in pages:
            # A truncated observation can be repaired at that cursor. It never
            # overrides a complete retry or supplies an end-of-list receipt.
            entries = by_cursor[page['cursor']]
            if page.get('page_complete', True):
                entries.append((page, identity))
                supporting.append(identity)
            else:
                incomplete.append(identity)
        cursor = None; visited = set(); count = 0; reason = None; pending = []
        while True:
            if cursor in visited:
                reason = 'cursor_cycle'; break
            if cursor not in by_cursor:
                reason = 'missing_initial_page' if not visited else 'missing_next_page'; break
            entries = by_cursor[cursor]
            if not entries:
                reason = 'incomplete_page'; break
            if len({(page['next_cursor'], page['result_count']) for page, _ in entries}) != 1:
                reason = 'conflicting_page_receipts'; break
            page = entries[0][0]
            visited.add(cursor); count += page['result_count']
            if page['next_cursor'] is None:
                break
            if not by_cursor.get(page['next_cursor']):
                pending = [identity for _, identity in entries]
            cursor = page['next_cursor']
        if reason is None and set(by_cursor) != visited:
            reason = 'unlinked_page_receipts'
        summaries.append({'tool_name': tool, 'scope_id': scope, 'complete': reason is None,
            'observed_pages': len(by_cursor), 'linked_pages': len(visited), 'linked_result_count': count,
            'page_invocation_ids': supporting,
            **({'incomplete_page_invocation_ids': incomplete} if incomplete else {}),
            'pending_after_invocation_ids': pending, 'reason': reason})
    return summaries


INSPECTION_REQUEST_SCHEMA = {
    "type": "object", "additionalProperties": False, "required": ["invocation_id", "json_pointer"],
    "properties": {
        "invocation_id": {"type": "string", "minLength": 1, "maxLength": 256},
        "json_pointer": {"type": "string", "maxLength": 1024, "pattern": "^(/|$)"},
        "contains": {"type": "string", "minLength": 1, "maxLength": 160},
        "offset": {"type": "integer", "minimum": 0, "default": 0},
        "length": {"type": "integer", "minimum": 1, "maximum": REVIEW_INSPECTION_MAX_WINDOW_CHARS,
                   "default": 2000},
    },
}
INSPECTION_BATCH_SCHEMA = {"type": "array", "minItems": 1, "maxItems": REVIEW_INSPECTION_MAX_WINDOWS}


def _one_span_holds(spans, start, end):
    # Two windows that touch can split a line, and neither half can be cited.
    return any(left <= start and end <= right for left, right in spans)


def _literal_match(literal, encoded, offset, length, encoding, shown):
    """The most useful place that names the literal, its window, where its entry starts, and the other places.

    An introduction or a menu can name an item before its own entry does. A place whose
    following text is already shown comes last, then a mention inside a sentence, then the
    later place.
    """
    needle = literal if encoding == 'text' else json.dumps(literal, ensure_ascii=False)[1:-1]
    edges = '\n' if encoding == 'text' else '"'
    ranked = []
    for match in islice(re.compile(re.escape(needle), re.IGNORECASE).finditer(encoded, offset), _LITERAL_MATCHES):
        start, end = match.span()
        size = max(length, end - start)
        left = max(offset, min(start - min(size // 3, size - (end - start)), len(encoded) - size))
        right = min(len(encoded), left + size)
        before, after = encoded[max(0, start - 8):start].rstrip(' \t\xa0\r'), encoded[end:end + 8].lstrip(' \t\xa0\r')
        alone = (not before and start <= 8 or before.endswith(edges)) and (not after or after[0] in edges)
        # A row can hold its other values before the name.
        entry = start if encoding == 'text' else max(left, encoded.rfind('{"', left, start))
        ranked.append((_one_span_holds(shown, entry, right), not alone, start, match, left, right, entry))
    if not ranked:
        return None, 0, 0, 0, ()
    ranked.sort(key=lambda row: row[:3])
    return *ranked[0][3:], [row[2] for row in ranked[1:]]


def _other_matches(encoded, places):
    """The line of each other place, so a long document shows at once which one is meant."""
    found = {}
    for place in places:
        start = max(encoded.rfind('\n', 0, place) + 1, place - _OTHER_MATCH_CHARS // 3)
        end = encoded.find('\n', place)
        found.setdefault(start, {'offset': start, 'line': encoded[start:end if end >= 0 else None][:_OTHER_MATCH_CHARS]})
        if len(found) == _OTHER_MATCHES:
            break
    return list(found.values())


def inspect_review_evidence(requests, *, results, references, visible_ids,
                            _char_budget=REVIEW_INSPECTION_CHAR_BUDGET, invalid_indexes=None, _redacted=None,
                            _pending_chars=0, _shown=()):
    """Read visible receipts once. Callers accepting partial batches collect invalid positions."""
    from jsonschema import Draft202012Validator, ValidationError
    from nullion.redaction import redact_value
    from nullion.source_json_pointer import resolve_source_pointer

    Draft202012Validator(INSPECTION_BATCH_SCHEMA).validate(requests)
    validate = Draft202012Validator(INSPECTION_REQUEST_SCHEMA).validate
    by_id = {result.invocation_id: result for result in results}
    redacted = {} if _redacted is None else _redacted
    remaining = min(RETAINED_INSPECTION_CHAR_BUDGET, _char_budget)
    inspections = []
    # Earlier windows only rank matches. Text of this same answer is not sent twice.
    shown, answered = {}, {}

    def show(windows, *views):
        for window in windows:
            if size := window.get('shown_chars'):
                for view in views:
                    view.setdefault((window['invocation_id'], window['json_pointer']), []).append(
                        (window['offset'], window['offset'] + size))

    show(_shown, shown)

    def read_window(request):
        validate(request)
        reference = request["invocation_id"]
        if reference not in visible_ids:
            raise ValueError("Inspection must reference visible current-turn evidence")
        identity = references.get(reference, reference)
        if identity not in by_id:
            raise ValueError("Inspection evidence is not retained by this request")
        if identity not in redacted:
            redacted[identity] = redact_value(by_id[identity].output)
        pointer = request["json_pointer"]
        try:
            value = resolve_source_pointer(redacted[identity], pointer)
        except (IndexError, KeyError, ValueError):
            raise ValueError("Inspection pointer does not identify retained evidence") from None
        encoded = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, sort_keys=True)
        offset = int(request.get("offset", 0))
        length = int(request.get("length", REVIEW_INSPECTION_MAX_WINDOW_CHARS))
        # Share an oversubscribed response across all known requests. Charge only
        # what was displayed so short reads release space to later siblings.
        if _pending_chars > remaining:
            length = max(1, remaining * length // _pending_chars)
        length = min(length, remaining)
        if offset > len(encoded):
            raise ValueError("Inspection window exceeds retained evidence budget")
        if length<=0:
            return {'invocation_id':reference,'json_pointer':pointer,'offset':offset,
                'total_chars':len(encoded),'shown_chars':0,'complete':False,
                'inspection_status':'budget_exhausted'}
        # Match inside the same redacted representation used for offsets,
        # paging and field receipts. JSON escapes belong to that window.
        literal = request.get('contains')
        encoding = 'text' if isinstance(value, str) else 'json'
        if literal:
            match, start, end, entry, others = _literal_match(
                literal, encoded, offset, length, encoding, shown.get((reference, pointer), ()))
            if match is None:
                return {'invocation_id':reference,'json_pointer':pointer,'offset':offset,
                    'total_chars':len(encoded),'shown_chars':0,'complete':False,'encoding':encoding,
                    'content':'','inspection_status':'no_literal_match'}
            if len(match[0]) > remaining:
                return {'invocation_id':reference,'json_pointer':pointer,'offset':offset,
                        'total_chars':len(encoded),'shown_chars':0,'complete':False,
                        'inspection_status':'budget_exhausted'}
            if _one_span_holds(answered.get((reference, pointer), ()), entry, end):
                # This answer already holds the whole entry. Point at it without sending it again.
                start = max(start, match.start())
                end = min(end, max(match.end(), start + _REPEATED_MATCH_CHARS))
            offset, length = start, end - start
        excerpt=encoded[offset:offset+length]
        return {'invocation_id':reference,'json_pointer':pointer,'offset':offset,
            'total_chars':len(encoded),'shown_chars':len(excerpt),
            'complete':offset==0 and len(excerpt)==len(encoded),'encoding':encoding,
            'content':excerpt, **({'matched_literal': literal} if literal else {}),
            **({'other_matches': places} if literal and (places := _other_matches(
                encoded, [place for place in others if not offset <= place < offset + len(excerpt)])) else {})}

    for index, request in enumerate(requests):
        try:
            window = read_window(request)
        except (ValueError, TypeError, KeyError, ValidationError):
            if invalid_indexes is None:
                raise
            invalid_indexes.add(index)
            continue
        finally:
            if _pending_chars and isinstance(request, dict) and type(size := request.get("length")) is int:
                _pending_chars -= max(0, size)
        remaining -= window["shown_chars"]
        show((window,), shown, answered)
        inspections.append(window)
    return inspections


def _inspection_result_fingerprint(result):
    import hashlib
    import json
    return hashlib.sha256(json.dumps({'tool_name': result.tool_name, 'status': result.status,
        'error': result.error, 'output': result.output}, ensure_ascii=False, sort_keys=True,
        default=str).encode('utf-8')).hexdigest()


def _valid_inspection_window(entry):
    """Validate internal descriptors too; a corrupt cache must not stop a run."""
    return (isinstance(entry, dict)
        and isinstance(entry.get('invocation_id'), str) and 0 < len(entry['invocation_id']) <= 256
        and isinstance(entry.get('json_pointer'), str) and len(entry['json_pointer']) <= 1024
        and (not entry['json_pointer'] or entry['json_pointer'].startswith('/'))
        and type(entry.get('offset')) is int and entry['offset'] >= 0
        and type(entry.get('length')) is int and 0 < entry['length'] <= REVIEW_INSPECTION_MAX_WINDOW_CHARS
        and isinstance(entry.get('source_fingerprint'), str))


def remember_review_inspections(cache, inspections, *, results, references):
    """Remember owned window descriptors, never model verdicts or copied facts."""
    by_id = {result.invocation_id: result for result in results}
    fingerprints = {}
    entries = []
    for window in inspections:
        identity = references.get(window.get('invocation_id'), window.get('invocation_id'))
        result = by_id.get(identity)
        if result is None or not window.get('shown_chars'):
            continue
        if identity not in fingerprints:
            fingerprints[identity] = _inspection_result_fingerprint(result)
        entries.append({'invocation_id': identity, 'json_pointer': window['json_pointer'],
            'offset': window['offset'], 'length': window['shown_chars'],
            'source_fingerprint': fingerprints[identity]})
    previous = cache.get('retained_inspection_windows') or ()
    if not isinstance(previous, (list, tuple)):
        previous = ()
    cache['retained_inspection_windows'] = _coalesce_inspection_windows([*entries, *previous])[:REVIEW_INSPECTION_MAX_WINDOWS]


def inspection_windows(result, pointer, spans):
    """Descriptors of these (offset, length) places of a receipt, like those of an inspection."""
    fingerprint = _inspection_result_fingerprint(result)
    return [{'invocation_id': result.invocation_id, 'json_pointer': pointer, 'offset': offset, 'length': length,
             'source_fingerprint': fingerprint} for offset, length in spans]


def merge_inspection_spans(spans, *, adjacent=False):
    """Union half-open spans from ONE field, preserving the earliest input rank."""
    merged = []
    for start, end, rank in sorted(spans):
        if merged and (start < merged[-1][1] or adjacent and start == merged[-1][1]):
            left, right, prior = merged[-1]
            merged[-1] = (left, max(right, end), min(prior, rank))
        else:
            merged.append((start, end, rank))
    return merged


def _coalesce_inspection_windows(entries):
    """Union overlapping exact ranges; never fill gaps or shrink prior coverage."""
    groups = {}
    for rank, entry in enumerate(entries):
        if not _valid_inspection_window(entry):
            continue
        key = (entry['invocation_id'], entry['json_pointer'], entry['source_fingerprint'])
        groups.setdefault(key, []).append((entry['offset'], entry['offset'] + entry['length'], rank))
    selected = []
    for (identity, pointer, fingerprint), spans in groups.items():
        merged = merge_inspection_spans(spans)
        for start, end, rank in sorted(merged, key=lambda row:row[2]):
            while start < end:
                length = min(end - start, REVIEW_INSPECTION_MAX_WINDOW_CHARS)
                selected.append({'invocation_id': identity, 'json_pointer': pointer,
                    'source_fingerprint': fingerprint, 'offset': start, 'length': length})
                start += length
    return selected


def shared_evidence_lengths(lengths, max_chars):
    """Charge smaller inputs at their actual size and share the rest in input order."""
    sizes = list(lengths)
    remaining = max(0, max_chars)
    if sum(sizes) <= remaining:
        return sizes
    for position, index in enumerate(sorted(range(len(sizes)), key=sizes.__getitem__)):
        share = remaining // (len(sizes) - position)
        sizes[index] = min(sizes[index], share)
        remaining -= sizes[index]
    return sizes


def retained_review_inspections(cache, *, results, references=None, max_chars=RETAINED_INSPECTION_CHAR_BUDGET,
                                adjacent_starts=()):
    """Re-read same-request windows only while their complete source is unchanged.

    Callers scope this cache to their existing request/contract identity. Stored
    content cannot forge proof: views are rebuilt from the current owned result.
    New drafts still need independent review; no earlier verdict is inherited.
    """
    by_id = {result.invocation_id: result for result in results}
    aliases = {}
    for alias, identity in (references or {}).items():
        # Prefer short references when both canonical and report ids are visible.
        if identity not in aliases or alias != identity:
            aliases[identity] = alias
    fingerprints = {}
    requests = []
    entries = cache.get('retained_inspection_windows') or ()
    if not isinstance(entries, (list, tuple)):
        return []
    for entry in _coalesce_inspection_windows(entries)[:REVIEW_INSPECTION_MAX_WINDOWS]:
        if not _valid_inspection_window(entry):
            continue
        identity = entry.get('invocation_id')
        result = by_id.get(identity)
        if result is None or (references is not None and identity not in aliases):
            continue
        if identity not in fingerprints:
            fingerprints[identity] = _inspection_result_fingerprint(result)
        if entry['source_fingerprint'] != fingerprints[identity]:
            continue
        requests.append({key: entry[key] for key in ('invocation_id', 'json_pointer', 'offset', 'length')})
    if not requests:
        return []
    budget = max(0, min(max_chars, RETAINED_INSPECTION_CHAR_BUDGET))
    if budget <= 0:
        return []
    if sum(row['length'] for row in requests) > budget:
        # Carryover is a preview, not another full source dump. Share its
        # allowance across every retained window so late sources remain visible.
        # The exact offsets and incomplete flags still expose the omitted scope.
        lengths = shared_evidence_lengths((row['length'] for row in requests), budget)
        bounded = []
        adjacent_starts = set(adjacent_starts)
        for index, row in enumerate(requests):
            length = lengths[index]
            if not length:
                continue
            offset, end = row['offset'], row['offset'] + row['length']
            if (row['invocation_id'], row['json_pointer'], end) in adjacent_starts:
                # Keep the prior data alongside the fresh continuation when
                # there is only room for a slice of the previous window.
                offset = end - length
            bounded.append({**row, 'offset': offset, 'length': length})
        requests = bounded
    try:
        windows = inspect_review_evidence(requests, results=results, references={}, visible_ids=set(by_id),
            _char_budget=budget)
    except ValueError:
        # Invalid pointers/offsets in persisted internal state are not source facts.
        return []
    return [{**window, 'invocation_id': aliases.get(window['invocation_id'], window['invocation_id'])}
        for window in windows if window.get('shown_chars')]


def assess_action(*, model_client, request, context, invocation, spec, evidence, now, retained_results=(), inspection_cache=None):
    """Retired compatibility hook; native tool admission remains authoritative."""
    return ActionReview("proceed", ())



WORKFLOW_REASONING_INSTRUCTION = (
    "Shared request reasoning contract: Before acting, establish the user's actual requested outcome "
    "using the current request, its selected references, amendments, known preferences and available evidence. "
    "For a practical recommendation, verify a useful shortlist and resolve contenders with actual evidence "
    "of a material advantage; do not inspect every incidental listing merely because its unknown fields "
    "could hypothetically change the ranking. Disclose the checked scope. Preserve explicitly requested "
    "exhaustive coverage, named subjects, and global-optimum claims as separate requirements. "
    "Check the premise, target, dates, timezone, scope and constraints for contradictions or stale assumptions. "
    "Do not blindly execute an instruction whose premise is contradicted by evidence. Explain the specific "
    "conflict respectfully and ask a numbered clarification when the intended correction is ambiguous; "
    "When a correction offers alternatives, present a concise question with numbered choices and allow "
    "a numeric reply; include a choice to supply a different value. Never silently replace a fixed "
    "target/date, expand account consent or blame the user without proof. "
    "While working, compare each result with the requested outcome. A successful tool call, navigation, "
    "discovery result or created file alone does not prove the request is fulfilled. Notice irrelevant "
    "results, missing constraints, superseded evidence and mistakes in your own plan; correct the approach "
    "using permitted capabilities and preserve completed actions rather than repeating them. "
    "A clarification answer supplies a parameter for the whole selected request; it does not replace "
    "that request with only the latest parameter or only one deliverable. Finish all requested components. "
    "For scoped tool work, declare required_outcomes with stable IDs using request_tool_scope. "
    "For a requested prose summary or explanation, declare the source facts needed for it and write the "
    "summary or explanation in the public answer. Presentation and wording belong in the answer. "
    "Keep research-budget questions separate. Use the scope's request_outcomes state and "
    "record outcome_updates from exact native output fields before finishing. Preserve all named subjects "
    "through follow-ups. A pending exact action can cite its expected receipt so approval continuation "
    "can resolve it without repeating the action. Do not add scope or bookkeeping calls to plain chat. "
    "When generating files with terminal_exec, declare output_paths for every intended deliverable and "
    "use its returned artifact receipts. A filename in stdout or a successful file read is not delivery. "
    "For an action needing confirmation, prepare its complete arguments through the native approval "
    "flow so the user can review the actual message and selected attachments. Do not substitute a claim "
    "that something was drafted for the draft itself. If only a draft is requested, show the draft without "
    "executing the action. Creating an attachment alone does not prepare an associated message or action. "
    "Before answering, review the entire request against what the answer actually says and what will be "
    "delivered. Correct omissions, contradictions and unsupported claims. Reuse details already supplied "
    "instead of asking again. If necessary evidence or authority is missing, give the useful confirmed "
    "outcome and a specific limitation or numbered question. Keep this assessment internal; provide the "
    "answer, relevant correction and actionable next step, not your private reasoning."
)


def deferred_execution_receipts(results):
    """Accepted background work proves setup, never its pending future outcome."""
    receipts = []
    indexes = {}
    for result in results:
        output = result.output if isinstance(result.output, dict) else {}
        row = output.get('deferred_execution')
        action = output.get('action_receipt')
        if (result.status != 'completed' or result.error or not isinstance(row, dict)
                or not isinstance(action, dict) or action.get('type') != 'action_receipt'
                or row.get('version') != 1 or row.get('phase') != 'accepted'
                or not isinstance(row.get('handle'), str) or not row['handle']
                or row['handle'] != action.get('object_id')
                or not isinstance(row.get('owner'), str) or not row['owner']
                or not isinstance(row.get('configuration'), dict)):
            continue
        from nullion.redaction import redact_value
        current = redact_value({**row, 'invocation_id': result.invocation_id,
            'tool_name': result.tool_name})
        identity = (row['owner'], row['handle'])
        if identity in indexes:
            receipts[indexes[identity]] = current
        else:
            indexes[identity] = len(receipts)
            receipts.append(current)
    return receipts


def accepted_setup_only_contract(requirements, results, *, read_tool_names=()):
    """Separate accepted setup from an independently requested source lookup.

    The existing model-produced material contract decides the requested
    outcomes. Only real accepted receipts can establish this narrower phase;
    source facts, comparisons and files always retain search coverage.
    """
    rows = tuple(requirements)
    accepted_tools = {row['tool_name'] for row in deferred_execution_receipts(results)}
    execution_tools = accepted_tools | set(read_tool_names)
    if not rows or not accepted_tools:
        return False
    setup_action = False
    for row in rows:
        eligible = set(row.eligible_evidence_tool_names)
        if row.requirement_kind == 'action':
            if not eligible or not eligible <= execution_tools:
                return False
            setup_action = setup_action or bool(eligible & accepted_tools)
        elif row.requirement_kind == 'constraint':
            if row.delivery_required and (not eligible or not eligible <= execution_tools):
                return False
        elif row.requirement_kind != 'reasoned_answer' or eligible:
            return False
    return setup_action



_ReceiptText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class _ActionReceipt(TypedDict):
    type: Literal["action_receipt"]
    action: _ReceiptText
    object_type: _ReceiptText
    summary: _ReceiptText


_receipt = TypeAdapter(_ActionReceipt)


def structured_action_receipt(receipt):
    """Require the complete native receipt before summarizing or reusing an uncertain action."""
    try:
        _receipt.validate_python(receipt, strict=True)
    except ValidationError:
        return False
    return True


def durable_action_receipt(spec, result):
    if spec is None or (spec.side_effect_class.value != 'account_write'
                        and not getattr(spec, 'replay_safe_after_completion', False)):
        return False
    receipt = result.output.get('action_receipt') if isinstance(result.output, dict) else None
    if not isinstance(receipt, dict) or not receipt:
        return False
    if result.status == 'completed':
        return True
    return structured_action_receipt(receipt)


def completed_changes(results, registry):
    """The steps of this request that really changed something, wholly or in part."""
    from nullion.response_fulfillment_contract import SCHEDULER_MUTATION_TOOLS
    from nullion.tools import native_tool_metadata

    return [row for row in results or () if row.status == 'completed'
            and (durable_action_receipt(native_tool_metadata(registry, row.tool_name), row)
                 or row.tool_name in SCHEDULER_MUTATION_TOOLS)]
