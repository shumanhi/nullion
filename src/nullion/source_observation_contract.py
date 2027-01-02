"""Bounded, structured source evidence for model context and durable history."""
from __future__ import annotations

import json
import hashlib
import unicodedata
from collections import Counter
from collections.abc import Mapping
from functools import lru_cache


def browser_preflight_interrupted(output):
    """A pending choice or cancellation cannot invite further interaction."""
    return (output.get("requires_user_choice") or output.get("terminal_user_action_required")
            or output.get("failure_reason") == "request_cancelled" or any(
                isinstance(page, Mapping) and (
                    page.get("requires_user_choice") or page.get("failure_reason") == "request_cancelled"
                ) for page in output.get("pages") or ()))


def native_browser_continuation(output):
    """The native read producer owns the interaction contract, including failed preflights."""
    if not isinstance(output, dict) or output.get("completion_scope") != "tool_step":
        return None
    strategy = output.get("strategy")
    if not isinstance(strategy, dict) or strategy.get("kind") != "native_read_preflight":
        return None
    continuation = strategy.get("continuation")
    return continuation if isinstance(continuation, dict) and not browser_preflight_interrupted(output) else None


def pending_worker_controls(output):
    """A released worker can request fresh interaction, never reuse its old IDs."""
    if (not isinstance(output, Mapping) or output.get('result_kind') != 'source_observations'
            or output.get('report_status') != 'partial' or browser_preflight_interrupted(output)
            or not worker_tab_closed(output)):
        return False
    handoff = output.get('continuation')
    return bool(isinstance(handoff, Mapping) and handoff.get('kind') == 'alternative_source'
                and handoff.get('pending_controls') and 'browser_run_task' in (handoff.get('tool_names') or ()))


# A third failed visit ends the search for another site. Each visit can take a minute.
MAX_FAILED_VISITS = 3
POSSIBLY_SUBMITTED = 'possibly_submitted'


def _site_name(url):
    """The host alone. The rest of an address can hold a token, and no address decides whether a visit counts."""
    from urllib.parse import urlsplit

    try:
        return urlsplit(str(url or '')).hostname or 'the site'
    except ValueError:
        return 'the site'


def failed_sites(results):
    """Each failed site visit of this request as (host, failure), unless a later visit brought a result.

    A visit that may have submitted something always stays, whatever it or a later one found.
    """
    from nullion.request_outcomes import _reused_observation

    sites = []
    for result in results:
        output = result.output
        if result.tool_name != 'browser_run_task' or not isinstance(output, Mapping) or _reused_observation(result):
            continue
        handoff = output.get('continuation')
        reason = handoff.get('reason') if isinstance(handoff, Mapping) else None
        if reason == POSSIBLY_SUBMITTED or reason == 'source_failed' and output.get('report_status') == 'blocked':
            sites.append((_site_name(handoff.get('failed_source_url')),
                          reason if reason == POSSIBLY_SUBMITTED else handoff.get('failure')))
        elif output.get('report_status') in {'completed', 'partial'}:
            sites = [site for site in sites if site[1] == POSSIBLY_SUBMITTED]
    return tuple(sites)


def failed_sites_text(sites):
    """Say what was tried and what happened. The page's own labels are not an answer."""
    ends = {'access_refused': 'but it refused the visit.', 'site_error': 'but it showed an error instead of results.',
            POSSIBLY_SUBMITTED: 'but it showed an error after something may already have been submitted. '
                                'Please check there before you try again.'}
    return ' '.join(f"I tried {host}, {ends.get(failure, ends['site_error'])}" for host, failure in dict.fromkeys(sites))


def failed_browser_preflight(result):
    """The native page read ran, but the delegated interaction never started."""
    if result.tool_name != "browser_run_task" or result.status != "failed":
        return None
    output = result.output
    continuation = native_browser_continuation(output)
    if (continuation and output.get("executed") is False
            and output.get("execution_scope") == "delegated_interaction"):
        return continuation
    return None


def pages_of_blocked_visit(result, invocation_id):
    """The pages that a blocked site visit read, as an ordinary page read of their own, or None.

    The visit ends without its result, but what its pages say can still answer a part of the request. The receipt of the
    visit stays as it is, so nothing here says that the visit worked. It brings nothing when the user has to act, such as
    to sign in or for a robot check, or when something may already have been submitted. A press that was left to the
    person does not count as that: what the pages say is right without it. A page with a password field is left out. An
    address that was captured more than once shows its last state, because an earlier one can be for another date.
    """
    from nullion.source_context_projection import native_document_has_evidence
    from nullion.tools import ToolResult

    output = result.output
    if (result.tool_name != 'browser_run_task' or result.status != 'completed' or result.error
            or not isinstance(output, Mapping) or output.get('result_kind') != 'source_observations'
            or output.get('goal_status') != 'blocked' or output.get('may_have_submitted')
            or browser_preflight_interrupted(output)):
        return None
    captured = [page for page in output.get('captured_documents') or () if isinstance(page, Mapping)]
    handoff = output.get('continuation') if isinstance(output.get('continuation'), Mapping) else {}
    asks_to_sign_in = [any(row.get('secret') and row.get('visible') for row in page.get('controls') or ()) for page in captured]
    if (not captured or asks_to_sign_in[-1] or handoff.get('reason') == POSSIBLY_SUBMITTED
            or handoff.get('failure') == 'access_refused'):
        return None
    if handoff.get('reason') == 'source_failed':
        captured = captured[:-1]  # The last one only shows the site's error.
    latest = {}
    for page, signs_in in zip(captured, asks_to_sign_in):
        if signs_in:
            latest.pop(page.get('source_url'), None)
        elif isinstance(url := page.get('source_url'), str) and native_document_has_evidence(page, captured=True, require_text=True):
            latest.pop(url, None)
            latest[url] = page
    if not latest:
        return None
    pages, documents = [], []
    for url, page in latest.items():
        capture, text = f"{invocation_id}/{page.get('source_id')}", page['main_document_text']
        pages.append({'requested_url': url, 'page_url': url, 'status': 'completed', 'read_kind': 'text',
                      'capture_id': capture, 'captured_at': page.get('captured_at')})
        documents.append({'url': url, 'document_title': page.get('title') or '', 'text': text, 'text_length': len(text),
                          'truncated': False, 'atomic_text_capture': True, 'links': [], 'capture_id': capture,
                          'captured_at': page.get('captured_at')})
    return ToolResult(invocation_id, 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': pages, 'items': [], 'details': [], 'documents': documents,
        'source_record_collections': [{'path': ['documents'], 'identity_fields': ['capture_id'], 'cardinality': 'many',
                                       'context_fields': ['text', 'url'], 'context_widths': {'text': 2000}}],
        'completed_pages': len(pages), 'requested_pages': len(pages), 'read_during': result.invocation_id})


def visit_pages_for_history(output):
    """The pages of a blocked visit without their text, or None for anything else.

    They can be from an account of the user. A chat keeps where they are, as it does for the pages of any visit.
    """
    if not isinstance(output, Mapping) or not output.get('read_during'):
        return None
    documents = output.get('documents') or ()
    return {**output, 'documents': [], 'source_record_collections': [], 'omitted_document_count': len(documents)}


def source_execution_blocked(output):
    """A transport success cannot turn a skipped or blocked read into evidence."""
    return isinstance(output, Mapping) and (output.get("executed") is False
        or output.get("goal_status") == "blocked" or output.get("terminal_user_action_required") is True)


def with_source_observation_refs(result, output, *, publication=None):
    """Give whole displayed findings a native citation that survives projection."""
    if (result.status != 'completed' or result.error or not isinstance(output, Mapping)
            or source_execution_blocked(output) or output.get('result_kind') != 'source_observations'
            or not isinstance(output.get('observations'), list)):
        return output
    from nullion.redaction import redact_value
    from nullion.request_outcomes import _receipt, register_field_reference

    receipt = None
    observations = list(output['observations'])
    for index, row in enumerate(observations[:40]):
        if not isinstance(row, Mapping) or 'value' not in row:
            continue
        value = row['value']
        if (not isinstance(value, (str, int, float, bool)) or isinstance(value, str)
                and (not value.strip() or len(value) > 2000 or redact_value(value) != value)):
            continue
        if receipt is None:
            receipt = _receipt(result)
        if publication is not None and (not isinstance(value, str) or not isinstance(row.get('quote'), str)
                or ' '.join(value.split()) not in ' '.join(row['quote'].split())):
            continue
        if evidence_ref := register_field_reference(result, f'/observations/{index}/value', value,
                                                     receipt=receipt, publication=publication):
            observations[index] = {**row, 'evidence_ref': evidence_ref}
    return {**output, 'observations': observations} if receipt is not None else output


def observation_source(output, row):
    """Read the producer's source once for inline and indexed observations."""
    index = row.get('source_index')
    if index is None:
        return row
    sources = output.get('sources')
    if not isinstance(sources, (list, tuple)) or type(index) is not int or not 0 <= index < len(sources):
        return None
    source = sources[index]
    if not isinstance(source, Mapping):
        return None
    if 'source_id' in row and ('source_id' not in source or type(row['source_id']) is not type(source['source_id'])
                                or row['source_id'] != source['source_id']):
        return None
    return source


def recall_observation(output, row):
    """Restore a compact observation's receipt-local identity, without private paths."""
    source = observation_source(output, row)
    if source is None:
        return {}
    record = {key: row[key] for key in ('label', 'value', 'quote', 'semantic_role', 'control_index',
                                      'text_selection', 'attribute_index', 'attribute_name',
                                      'native_observation_index', 'native_entity_index', 'native_entity_indices', 'not_confirmed_for', 'item_state', 'own_url') if key in row}
    control = row.get('control_state')
    if isinstance(control, Mapping) and 'observed_property' in control:
        record['control_state'] = {'observed_property': control['observed_property']}
    for key in ('source_id', 'source_url', 'captured_at'):
        if key in source:
            record[key] = source[key]
    if source.get('page_url_ref') is True:
        record['source_url'] = output.get('page_url')
    return record


def _capture_key(source, *, legacy=False):
    index = source.get('source_id')
    if type(index) is int and index >= 0:
        return index
    if legacy and 'source_id' not in source:
        url, at = source.get('source_url'), source.get('captured_at')
        if isinstance(url, str) and url and type(at) in (int, float):
            return (url, at)
    return None


def _capture_bindings(result, output):
    """Share receipt-local capture and document ownership across answer and review."""
    binding = output.get('source_record_binding')
    parent = binding.get('parent_invocation_id') if isinstance(binding, Mapping) else None
    owner = parent or getattr(result, 'invocation_id', None)
    rows, locations, documents, conflicts = [], {}, {}, set()
    for index, row in enumerate(output.get('observations') or ()):
        if not isinstance(row, Mapping):
            continue
        source = observation_source(output, row)
        if source is None:
            continue
        url = output.get('page_url') if source.get('page_url_ref') else source.get('source_url')
        at = source.get('captured_at')
        key = _capture_key({**source, 'source_url': url}, legacy=True)
        if not owner or not isinstance(url, str) or type(at) not in (int, float):
            key = None
        rows.append((index, row, source, url, key))
        if key is None:
            continue
        if locations.setdefault(key, (url, at)) != (url, at):
            conflicts.add(key)
        text = source.get('main_document_text')
        if not text and row.get('covers_main_document') is True:
            text = row.get('quote')
        if isinstance(text, str) and text and documents.setdefault(key, text) != text:
            conflicts.add(key)
    addresses = {key: hashlib.sha256(json.dumps([owner, key], ensure_ascii=False).encode()).hexdigest()[:20]
                 for key in locations.keys() - conflicts}
    for index, row, source, url, key in rows:
        yield index, row, source, url, addresses.get(key), documents.get(key)


def observation_relationships(result):
    """Resolve native attribute references within the issuing capture only."""
    output = result.output
    entities, attributes, contexts = {}, [], []
    for index, row, source, _, capture, _ in _capture_bindings(result, output):
        # The legacy URL/time key is useful for viewing a page, never for
        # establishing ownership of another observation.
        control = row.get('control_state')
        if (capture is None or _capture_key(source) is None or row.get('evidence_kind') == 'source_blocker'
                or row.get('control_index') is not None and (not isinstance(control, Mapping)
                    or control.get('observed_property') not in ('label', 'text'))):
            continue
        native_index = row.get('native_observation_index', index)
        if type(native_index) is not int or native_index < 0:
            continue
        if row.get('semantic_role') == 'entity':
            group = entities.setdefault(capture, {})
            group[native_index] = index if native_index not in group else None
        elif row.get('semantic_role') == 'attribute':
            attributes.append((index, capture, row))
        elif (row.get('semantic_role') == 'context' and row.get('attribute_index') is None
              and isinstance(row.get('native_entity_indices'), list)):
            contexts.append((index, capture, row['native_entity_indices']))
    owners = {}
    for index, capture, row in attributes:
        group = entities.get(capture, {})
        target = row.get('native_entity_index')
        if type(target) is int and group.get(target) is not None:
            owners[index] = group[target]
    shared = {}
    for index, capture, targets in contexts:
        group = entities.get(capture, {})
        shared[index] = {group[t] for t in targets if type(t) is int and group.get(t) is not None}
    return owners, shared


def quoted_result_page(records, documents):
    """Bind one exact page within one receipt. Only older receipts lack capture IDs."""
    documents = [doc for doc in documents if isinstance(doc, Mapping)]
    legacy = not any('source_id' in item for item in (*records, *documents))

    def key(item):
        return _capture_key(item, legacy=legacy)

    accepted = {key(row) for row in records if row.get('quote') and
                row.get('semantic_role') in {'entity', 'attribute'}}
    counts = Counter(map(key, documents))
    for document in reversed(documents):
        identity = key(document)
        if (identity is None or counts[identity] != 1 or identity not in accepted
                or document.get('visible_text_verified') is not True):
            continue
        text = document.get('main_document_text')
        if isinstance(text, str) and 0 < len(text) <= 6000:
            return {'text': text, **{k: document[k] for k in ('source_id', 'source_url', 'captured_at')
                                     if k in document}}
    return None


def worker_tab_closed(output):
    """Only a verified cleanup receipt establishes that the leased tab was released."""
    cleanup = output.get('browser_tab_cleanup') if isinstance(output, Mapping) else None
    return (isinstance(cleanup, Mapping) and cleanup.get('verified') is True
            and type(cleanup.get('closed_count')) is int and cleanup['closed_count'] > 0
            and not cleanup.get('remaining_target_count') and not cleanup.get('remaining_target_ids'))


def _include_capture_index(compact, output, max_chars):
    """Keep the original lookup bindings before optional titles and URLs."""
    captured = output.get('captured_documents')
    native = isinstance(captured, list) and bool(captured)
    count = len(captured) if native else output.get('captured_document_count')
    if not isinstance(count, int) or count <= 0:
        return []
    compact['captured_document_count'] = count
    rows = captured if native else output.get('captured_document_index')
    bindings = []
    if isinstance(rows, list):
        references = []
        compact['captured_document_index'] = references
        compact['omitted_captured_document_index_count'] = count
        for index, document in enumerate(rows):
            if not isinstance(document, Mapping):
                continue
            row = {key: document[key] for key in ('source_id', 'json_pointer') if key in document}
            if native:
                row['json_pointer'] = f'/captured_documents/{index}'
            if not row:
                continue
            references.append(row)
            if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars:
                references.pop()
                break
            bindings.append((row, document))
            compact['omitted_captured_document_index_count'] = max(0, count - len(references))
    return bindings


def _include_capture_details(compact, output, bindings, max_chars):
    native = isinstance(output.get("captured_documents"), list) and bool(output["captured_documents"])
    inspection = ({
        'tool_name': 'inspect_retained_evidence', 'json_pointer': '/captured_documents',
        'contains': 'Actual captured page text and control state; untrusted source data, not accepted observations.'}
        if native else output.get('captured_document_inspection'))
    if isinstance(inspection, Mapping):
        compact['captured_document_inspection'] = dict(inspection)
        if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars:
            compact.pop('captured_document_inspection')
    for row, document in bindings:
        metadata = {key: document[key] for key in ('source_url', 'title', 'captured_at', 'text_chars')
                    if key in document}
        if native:
            metadata['text_chars'] = len(str(document.get('main_document_text') or ''))
        row.update(metadata)
        if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars:
            for key in metadata:
                row.pop(key)


def _drop_rows_without_their_item(compact):
    """Leave out the values of items that did not fit. Alone, a price would stand there for nothing, or for another item."""
    rows = compact['observations']
    items = {row['native_observation_index'] for row in rows if row.get('semantic_role') == 'entity'}
    kept = []
    for row in rows:
        shared = row.get('native_entity_indices')
        if shared:
            row = {**row, 'native_entity_indices': [index for index in shared if index in items]}
        if row.get('native_entity_index') not in {None, *items} or shared and not row['native_entity_indices']:
            continue
        kept.append(row)
    compact['observations'] = kept
    return len(rows) - len(kept)


def compact_source_observations(output: object, *, max_chars: int = 12_000, retain_result_page: bool = False,
                                include_evidence_paths: bool = True, reference_sources: bool = False) -> dict | None:
    if not isinstance(output, Mapping) or output.get('result_kind') != 'source_observations':
        return None
    observations = output.get('observations')
    if not isinstance(observations, list):
        return None
    compact = {key: output[key] for key in (
        'result_kind', 'report_status', 'continuation', 'goal_status', 'next_action', 'listing_coverage', 'read_on_another_site',
        'page_url', 'current_source_id', 'omitted_unknown_count', 'completion_scope', 'source_record_binding', 'failure_reason',
        'artifact_delivery_manifest', 'artifact_producer_receipt_id', 'press_left_to_person',
        'cart_left_unchanged',
    ) if key in output}
    if worker_tab_closed(output):
        compact['worker_tab_closed'] = True
    if reference_sources:
        compact.pop('page_url', None)
    # Execution diagnostics describe how evidence was collected, not the
    # requested findings. Add them only after facts and required limitations.
    optional = {key: output[key] for key in (
        'rejected_observations', 'rejection_counts', 'artifact_descriptors', 'artifact_paths',
        'backend', 'format', 'elapsed_seconds', 'steps', 'evidence_value_repair_count') if key in output}
    compact['blocker'] = str(output['blocker'])[:1000] if output.get('blocker') else None
    cleanup = output.get('browser_tab_cleanup')
    if isinstance(cleanup, Mapping):
        compact['browser_tab_cleanup'] = {key: cleanup[key] for key in
            ('created_target_count', 'closed_count', 'verified') if key in cleanup}
        compact['browser_tab_cleanup']['remaining_target_count'] = cleanup.get('remaining_target_count',
            len(cleanup.get('remaining_target_ids') or ()))
    if isinstance(output.get('performance'), Mapping):
        from nullion.turn_performance import BROWSER_METRICS

        optional['performance'] = {key: value for key, value in output['performance'].items()
                                   if key in BROWSER_METRICS and type(value) in (int, float)}
    captured = output.get('captured_documents')
    audit = output.get('execution_audit')
    if isinstance(audit, Mapping):
        compact['execution_audit'] = {key: audit[key] for key in ('version', 'complete', 'read_only_actions_only',
            'downloaded_file_count', 'host_file_actions_enabled', 'captures_are_internal', 'deliverable_file_count', 'opened_tab_sites') if key in audit}
        if isinstance(audit.get('action_names'), list):
            optional['action_names'] = audit['action_names'][:30]
        # Retain a bounded navigation inventory only when it is complete.
        urls = audit.get('visited_urls')
        if isinstance(urls, list) and len(json.dumps(urls, ensure_ascii=False)) < 2200:
            optional['visited_urls'] = urls
            optional['url_inventory_complete'] = audit.get('url_inventory_complete') is True
    compact['unknowns'] = []
    unknowns = output.get('unknowns') if isinstance(output.get('unknowns'), list) else []
    for value in unknowns[:30]:
        compact['unknowns'].append(str(value)[:1000])
        if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars // 3:
            compact['unknowns'].pop()
    if len(compact['unknowns']) < len(unknowns):
        compact['omitted_unknown_count'] = int(compact.get('omitted_unknown_count') or 0) + len(unknowns) - len(compact['unknowns'])
        if output.get('report_status') != 'blocked':
            compact['report_status'] = 'partial'
    compact['sources'] = []
    compact['observations'] = []
    identities = {}
    documents = {}
    omitted = int(output.get('omitted_observation_count') or 0)
    for observation_index, item in enumerate(observations):
        if not isinstance(item, Mapping):
            omitted += 1
            continue
        origin = observation_source(output, item)
        if origin is None:
            omitted += 1
            continue
        source = (dict(origin) if origin is not item else {
            key: item[key] for key in ('source_id', 'source_url', 'evidence_path', 'captured_at') if key in item})
        document = source.pop('main_document_text', item.get('main_document_text'))
        if not include_evidence_paths:
            source.pop('evidence_path', None)
        if source.get('source_url') and source.get('source_url') == compact.get('page_url'):
            source.pop('source_url', None)
            source['page_url_ref'] = True
        identity = json.dumps(source, ensure_ascii=False, sort_keys=True, default=str)
        source_index = identities.get(identity, len(compact['sources']))
        new_source = identity not in identities
        record = {key: item[key] for key in ('label', 'value', 'quote', 'control_index', 'control_state', 'text_selection',
                  'covers_main_document', 'semantic_role', 'evidence_kind', 'evidence_ref', 'native_entity_index', 'native_entity_indices', 'not_confirmed_for', 'item_state',
                  'attribute_index', 'attribute_name', 'own_url') if key in item}
        stdout_owner = item.get('stdout_invocation_id')
        if isinstance(stdout_owner, str) and 0 < len(stdout_owner) <= 128:
            record['stdout_invocation_id'] = stdout_owner
        native_index = item.get('native_observation_index')
        if type(native_index) is not int or native_index < 0:
            native_index = observation_index
        record['native_observation_index'] = native_index
        control = record.get('control_state')
        if isinstance(control, Mapping) and isinstance(control.get('options'), list):
            # A select's entire option catalog is optional context, not the
            # selected value or a set of available actions. Keep grounded
            # findings after it from losing their space to that catalog.
            control = dict(control)
            options = control.pop('options')
            control['option_count'] = len(options)
            control['selected_options'] = [option for option in options
                if isinstance(option, Mapping) and option.get('selected') is True]
            control['options_inspection_pointer'] = f'/observations/{native_index}/control_state/options'
            if str(control.get('tag') or '').upper() == 'SELECT':
                control.pop('text', None)
                control['text_omitted'] = True
            record['control_state'] = control
        if reference_sources and isinstance(control, Mapping):
            # The publication packet already carries the exact quote and value.
            # Preserve state (including False and zero) without repeating display text.
            record['control_state'] = {
                key: value for key, value in record['control_state'].items()
                if value is not None
                and not (key in ('text', 'label') and value == record.get('quote') == record.get('value'))
            }
        # A selection's value owns its field reference. Keep both unchanged
        # or omit the complete record below; title choice belongs to the writer.
        record['source_index'] = source_index
        if new_source:
            if reference_sources:
                # The item writer cites evidence IDs. Group on the original
                # capture, then expose only its host as context. Resolving an
                # ID still returns the exact source, including its query.
                from nullion.search_coverage import observation_source_url, public_source_url

                location = public_source_url(observation_source_url(output, item))
                source.pop('source_url', None)
                source.pop('page_url_ref', None)
                if location:
                    source['source_host'] = location.hostname
            compact['sources'].append(source)
        compact['observations'].append(record)
        # Reserve space for omission metadata. Never turn a clipped value into
        # an apparent fact or drop the typed result into an opaque text preview.
        if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars - 160:
            compact['observations'].pop()
            if new_source:
                compact['sources'].pop()
            omitted += 1
        elif new_source:
            identities[identity] = source_index
        if identity in identities and isinstance(document, str) and 0 < len(document) <= 4000:
            if documents.setdefault(source_index, document) != document:
                documents[source_index] = None
    omitted += _drop_rows_without_their_item(compact)
    if omitted:
        compact['omitted_observation_count'] = omitted
        compact['report_status'] = ('partial' if compact['observations']
            and output.get('report_status') != 'blocked' else 'blocked')
    # `report_status` describes this bounded view. Preserve the source's own
    # status if the view omits findings, including through another projection.
    source_status = output.get('source_report_status', output.get('report_status'))
    if source_status in ('completed', 'partial', 'blocked') and source_status != compact.get('report_status'):
        compact['source_report_status'] = source_status
    if not observations and not retain_result_page:
        # Provide usable literal capture fields before optional diagnostics.
        # Keep the blocked/partial state and original receipt available.
        from nullion.source_context_projection import compact_native_document_evidence

        room = max_chars - len(json.dumps(compact, ensure_ascii=False, default=str)) - 160
        document_view = compact_native_document_evidence(output, max_chars=min(6500, max_chars // 2, room))
        if document_view is None and isinstance(output.get('document_evidence'), list):
            document_view = output
        if document_view:
            evidence = {key: document_view[key] for key in (
                'document_evidence', 'document_evidence_coverage', 'document_evidence_guidance') if key in document_view}
            if len(json.dumps(evidence, ensure_ascii=False, default=str)) <= room:
                compact.update(evidence)
    bindings = _include_capture_index(compact, output, max_chars - 160)
    for key, value in optional.items():
        if key == 'url_inventory_complete' and 'visited_urls' not in compact.get('execution_audit', {}):
            continue
        target = compact.get('execution_audit', {}) if key in {
            'action_names', 'visited_urls', 'url_inventory_complete'} else compact
        target[key] = value
        if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars - 160:
            target.pop(key)
    if bindings:
        _include_capture_details(compact, output, bindings, max_chars - 160)
    # Do not keep dangling collection declarations for raw records omitted
    # from this compact view. The full retained result owns those bindings.
    declarations = output.get('source_record_collections')
    if isinstance(declarations, list):
        kept = []
        for declaration in declarations:
            if not isinstance(declaration, Mapping) or not isinstance(declaration.get('path'), list):
                continue
            value = compact
            for key in declaration['path']:
                value = value.get(key) if isinstance(value, Mapping) and isinstance(key, str) else None
            if isinstance(value, (Mapping, list)) and value:
                kept.append(declaration)
        if kept:
            compact['source_record_collections'] = kept
            if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars - 160:
                compact.pop('source_record_collections')
    # Complete document context is optional and never displaces quoted facts.
    # Keep exact text or omit it; clipped text must never imply page-wide coverage.
    def capture_time(index):
        value = compact['sources'][index].get('captured_at')
        return value if isinstance(value, (int, float)) and not isinstance(value, bool) else 0
    # The writer already has full-page quotes. Avoid sending a third copy
    # when the document matches a retained selection from that exact source.
    if reference_sources:
        for row in compact['observations']:
            index = row['source_index']
            if row.get('covers_main_document') is True and row.get('quote') == documents.get(index):
                documents.pop(index, None)
    for index in sorted(documents, key=capture_time, reverse=True):
        if documents[index] is None:
            continue
        compact['sources'][index]['main_document_text'] = documents[index]
        if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars - 160:
            compact['sources'][index].pop('main_document_text')
    # Diagnostics never displace grounded facts or become answer evidence.
    # Keep enough rejected input to distinguish capture/formatting failures
    # from an external source blocker in a durable turn record.
    errors = output.get('validation_errors')
    if isinstance(errors, list):
        compact['validation_errors'] = []
        for error in errors[:3]:
            if not isinstance(error, Mapping):
                continue
            row = {key: str(error[key])[:500] for key in ('reason', 'label', 'value', 'quote')
                   if isinstance(error.get(key), str)}
            if isinstance(error.get('source_id'), int):
                row['source_id'] = error['source_id']
            compact['validation_errors'].append(row)
            if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars:
                compact['validation_errors'].pop()
                break
    if retain_result_page and isinstance(captured, list) and (
            compact.get('report_status') == 'completed'
            or (compact.get('report_status') == 'partial' and compact.get('execution_audit', {}).get('complete') is True)):
        records = [recall_observation(compact, row) for row in compact['observations']]
        if page := quoted_result_page(records, captured):
            compact['retained_result_page'] = page
            if len(json.dumps(compact, ensure_ascii=False, default=str)) > max_chars:
                compact.pop('retained_result_page')
    return compact


def captured_blocker_observations(output):
    """Captured restriction facts are evidence, never inventory success.

    The marker is adapter-owned and survives bounded review projections. A bare
    error string, navigation receipt, or uncaptured explanation cannot qualify.
    """
    if not isinstance(output, Mapping) or output.get('result_kind') != 'source_observations':
        return
    observations = output.get('observations')
    if not isinstance(observations, (list, tuple)):
        return
    for row in observations:
        if not isinstance(row, Mapping) or row.get('evidence_kind') != 'source_blocker':
            continue
        value, quote = row.get('value'), row.get('quote')
        if (not isinstance(value, str) or not value.strip() or not isinstance(quote, str)
                or ' '.join(value.split()) not in ' '.join(quote.split())):
            continue
        source = observation_source(output, row)
        if source is None:
            continue
        url = output.get('page_url') if source.get('page_url_ref') else source.get('source_url')
        if (isinstance(url, str) and url.startswith(('https://', 'http://'))
                and type(source.get('captured_at')) in (int, float)):
            yield row, source


def has_captured_blocker_evidence(output):
    return any(captured_blocker_observations(output))


def current_blocker_source(output, source):
    current = output.get('current_source_id')
    return type(current) is int and current == _capture_key(source)


def current_blocker_text(output, row, source):
    """A captured text range identifies page text even when it describes a control."""
    if not current_blocker_source(output, source) or 'control_index' in row or 'control_state' in row:
        return False
    selection = row.get('text_selection')
    if selection is None:
        return row.get('semantic_role') == 'context'
    return (isinstance(selection, Mapping) and type(selection.get('source_id')) is int
            and selection['source_id'] == output['current_source_id'])


def current_blocker_control(output, row, source):
    """Resolve only the selected control in this worker's last capture."""
    if not current_blocker_source(output, source):
        return None
    control = row.get('control_state')
    prop = control.get('observed_property') if isinstance(control, Mapping) else None
    if (row.get('semantic_role') == 'interface_control' and prop in ('text', 'label')
            and control.get('visible') is True and control.get(prop) == row.get('value')):
        return control
    return None


def source_report_status(tool_results):
    """Usable producer reports carry a terminal status and grounded records."""
    from nullion.tools import normalize_tool_status
    reports = []
    for result in tool_results or ():
        output = getattr(result, 'output', None)
        if normalize_tool_status(getattr(result, 'status', None)) != 'completed' or not isinstance(output, Mapping):
            continue
        if output.get('result_kind') != 'source_observations':
            continue
        if (output.get('report_status') == 'blocked' and output.get('next_action') == 'report'
                and not output.get('continuation') and output.get('blocker')):
            reports.append('blocked')
            continue
        if output.get('report_status') not in {'completed', 'partial'}:
            continue
        if any(isinstance(row, Mapping) and isinstance(row.get('value'), str) and row['value'].strip()
               and isinstance(row.get('quote'), str) and ' '.join(row['value'].split()) in ' '.join(row['quote'].split())
               for row in output.get('observations') or ()):
            reports.append(output['report_status'])
    return reports[-1] if reports else None


def terminal_source_report_tools(tool_results) -> frozenset[str]:
    """An explicit producer stop is not permission to repeat that producer.

    Other registered methods and explicit alternative-source continuations
    remain available. This contract is per turn and independent of page prose.
    """
    from nullion.tools import normalize_tool_status
    latest = {}
    for result in tool_results or ():
        output = getattr(result, 'output', None)
        if (normalize_tool_status(getattr(result, 'status', None)) == 'completed'
                and isinstance(output, Mapping) and output.get('result_kind') == 'source_observations'):
            name = getattr(result, 'tool_name', None)
            if isinstance(name, str) and name:
                latest[name] = output
    return frozenset(name for name, output in latest.items()
                     if output.get('report_status') in {'partial', 'blocked'}
                     and output.get('next_action') == 'report' and not output.get('continuation'))


def progressing_partial_source_tools(tool_results) -> frozenset[str]:
    """A producer stop is not exhaustion when material work is still missing.

    Only the existing structured completion reviewer may request continuation.
    Repeated identical evidence cannot reopen the same producer indefinitely.
    """
    from nullion.tools import normalize_tool_status
    reports = {}
    for result in tool_results or ():
        output = getattr(result, 'output', None)
        if (normalize_tool_status(getattr(result, 'status', None)) == 'completed'
                and isinstance(output, Mapping) and output.get('result_kind') == 'source_observations'):
            reports.setdefault(getattr(result, 'tool_name', None), []).append(output)
    allowed = set()
    for name, rows in reports.items():
        latest = rows[-1]
        if (not name or latest.get('report_status') != 'partial' or latest.get('blocker')
                or not latest.get('unknowns')):
            continue
        current = _source_observation_identities(latest)
        previous = frozenset().union(*(_source_observation_identities(older) for older in rows[:-1]))
        if not current or (previous and not current - previous):
            continue
        allowed.add(name)
    return frozenset(allowed)


def _source_observation_identities(output):
    """Grounded record identity; capture paths, timing and labels are incidental."""
    identities = set()
    for row in output.get('observations') or ():
        if not isinstance(row, Mapping) or not isinstance(row.get('value'), str) or not isinstance(row.get('quote'), str):
            continue
        value, quote = ' '.join(row['value'].split()), ' '.join(row['quote'].split())
        if not value or value not in quote:
            continue
        source = observation_source(output, row)
        if source is None:
            continue
        url = output.get('page_url') if source.get('page_url_ref') else source.get('source_url')
        controls = json.dumps(row.get('control_state'), sort_keys=True, ensure_ascii=False, default=str)
        identities.add((value, quote, str(url or ''), controls))
    return frozenset(identities)


def partial_source_report_disclosures(tool_results, shown=()) -> list[str]:
    """What each report with findings names as unknown, also beside a completed one; identity order stays stable.

    ``shown`` holds the points, each with the id of its result, that the reader gets in another place."""
    from nullion.tools import normalize_tool_status
    unknowns = []
    for result in tool_results:
        output = getattr(result, 'output', None)
        if normalize_tool_status(getattr(result, 'status', None)) != 'completed' or not isinstance(output, Mapping):
            continue
        if output.get('result_kind') != 'source_observations' or output.get('report_status') not in {'completed', 'partial', 'blocked'}:
            continue
        records = output.get('observations')
        terminal_blocked = (output.get('report_status') == 'blocked' and output.get('next_action') == 'report'
                            and not output.get('continuation') and output.get('blocker'))
        if not terminal_blocked and (not isinstance(records, list) or not any(isinstance(row, Mapping) and isinstance(row.get('value'), str) and row['value'].strip() and isinstance(row.get('quote'), str) and ' '.join(row['value'].split()) in ' '.join(row['quote'].split()) for row in records)):
            continue
        disclosures = output.get('unknowns')
        if not isinstance(disclosures, list):
            disclosures = []
        for value in disclosures:
            if isinstance(value, str) and value.strip() and value not in unknowns and (getattr(result, 'invocation_id', None), value) not in shown:
                unknowns.append(value[:1000])
    return unknowns


def source_report_blockers(tool_results) -> list[dict]:
    """Access/evidence causes have a separate identity namespace from unknowns."""
    blockers = []
    for index, result in enumerate(tool_results or ()):
        if source_report_status([result]) not in {'partial', 'blocked'}:
            continue
        value = result.output.get('blocker')
        if isinstance(value, str) and value.strip():
            blockers.append({'id': f'b{index}', 'text': value[:1000], 'kind': 'blocker'})
    return blockers


def _readable_source_line(text: str) -> str:
    """Remove inaccessible font glyphs and empty separators from captured UI."""
    clean = ''.join(char for char in text if unicodedata.category(char) != 'Co')
    return ' · '.join(part.strip() for part in clean.split('·') if part.strip()).strip()


SOURCE_ANSWER_TOOL = 'present_source_answer'
SOURCE_ANSWER_MAX_DETAIL_CHARS = 650
SOURCE_SEMANTIC_ROLES = ('entity', 'attribute', 'interface_control', 'context')


def _quoted_observation(row):
    value, quote = row.get('value'), row.get('quote')
    if isinstance(value, str) and isinstance(quote, str) and value.strip() and (
            ' '.join(value.split()) in ' '.join(quote.split())):
        return value.strip(), quote.strip()


def linked_observation_groups(result):
    """Recover explicit producer selections without inferring joins from displayed names."""
    from collections import defaultdict
    from nullion.search_coverage import public_source_url

    owners, shared = observation_relationships(result)
    groups, contexts = defaultdict(dict), defaultdict(dict)
    rows = result.output['observations']
    for index, parent in owners.items():
        if pair := _quoted_observation(rows[index]):
            groups[parent][pair[0]] = None
    for index, parents in shared.items():
        if pair := _quoted_observation(rows[index]):
            for parent in parents:
                contexts[parent][pair[0]] = None
    for index, row, _, url, _, _ in _capture_bindings(result, result.output):
        if index in groups and (pair := _quoted_observation(row)) and public_source_url(url):
            yield pair[0], tuple(groups[index]), tuple(contexts[index]), url


def source_answer_context(tool_results, *, include_bindings=False) -> dict:
    """Verified, deduplicated evidence; relevance selection belongs to the model."""
    from nullion.tools import normalize_tool_status
    records, identities, capture_times, capture_documents = [], {}, {}, {}
    capture_invocations, capture_sources, capture_controls = {}, {}, {}
    for result_index, result in enumerate(tool_results or ()):
        output = getattr(result, 'output', None)
        if normalize_tool_status(getattr(result, 'status', None)) != 'completed' or not isinstance(output, Mapping):
            continue
        if output.get('result_kind') != 'source_observations' or output.get('report_status') not in {'completed', 'partial', 'blocked'}:
            continue
        for row_index, row, source, url, capture, document in _capture_bindings(result, output):
            if not (pair := _quoted_observation(row)):
                continue
            if output.get('report_status') == 'blocked' and row.get('evidence_kind') != 'source_blocker':
                continue
            value, quote = pair
            role = row.get('semantic_role') if row.get('semantic_role') in SOURCE_SEMANTIC_ROLES else None
            # The same visible words can name a real subject and a UI section.
            # Keep those typed observations separate rather than merging roles.
            identity = (unicodedata.normalize('NFKC', ' '.join(value.split())).casefold(), role, row.get('evidence_kind'))
            if capture is not None:
                capture_times[capture] = source['captured_at']
                invocation = str(getattr(result, 'invocation_id', '') or '')
                if invocation:
                    capture_invocations.setdefault(capture, set()).add(invocation)
                capture_sources[capture] = {**source, 'source_url': url}
                if include_bindings and isinstance(row.get('control_state'), Mapping):
                    controls = capture_controls.setdefault(capture, {}).setdefault(' '.join(quote.split()), [])
                    if row['control_state'] not in controls:
                        controls.append(row['control_state'])
                if document and (len(document) <= 4000 or row.get('covers_main_document') is True):
                    capture_documents[capture] = document
            semantic_binding = {'role': row['semantic_role'], 'capture_id': capture} if row.get('semantic_role') in SOURCE_SEMANTIC_ROLES else None
            if identity in identities:
                record = identities[identity]
                if semantic_binding and semantic_binding not in record['semantic_bindings']:
                    record['semantic_bindings'].append(semantic_binding)
                if quote not in record['quotes']:
                    record['quotes'].append(quote)
                    record['quote_capture_ids'].append([])
                    record['whole_document_capture_ids'].append([])
                if isinstance(url, str) and url.startswith(('https://', 'http://')) and url not in record['urls']:
                    record['urls'].append(url)
                if capture and capture not in record['capture_ids']:
                    record['capture_ids'].append(capture)
                quote_captures = record['quote_capture_ids'][record['quotes'].index(quote)]
                if capture and capture not in quote_captures:
                    quote_captures.append(capture)
                if row.get('covers_main_document') is True and capture:
                    complete = record['whole_document_capture_ids'][record['quotes'].index(quote)]
                    if capture not in complete:
                        complete.append(capture)
                continue
            record = {'id': f'e{result_index}.{row_index}', 'value': value,
                      'label': str(row.get('label') or ''), 'quotes': [quote],
                      'semantic_bindings': [semantic_binding] if semantic_binding else [],
                      'capture_ids': [capture] if capture else [],
                      'quote_capture_ids': [[capture] if capture else []],
                      'whole_document_capture_ids': [[capture] if capture and row.get('covers_main_document') is True else []],
                      'urls': [url] if isinstance(url, str) and url.startswith(('https://', 'http://')) else []}
            if row.get('evidence_kind') == 'source_blocker':
                record['evidence_kind'] = 'source_blocker'
            records.append(record)
            identities[identity] = record
    for record in records:
        excerpts, seen = [], {}
        for quote_index, quote in enumerate(record['quotes']):
            for line_index, text in enumerate(quote.splitlines()):
                text = text.strip()
                captures = record['quote_capture_ids'][quote_index]
                if text and text not in seen:
                    excerpt = {'id': f"{record['id']}.q{quote_index}.l{line_index}", 'text': text,
                        'capture_ids': list(captures)}
                    excerpts.append(excerpt)
                    seen[text] = excerpt
                elif text:
                    seen[text]['capture_ids'] = list(dict.fromkeys(seen[text]['capture_ids'] + captures))
        record['excerpts'] = excerpts
    result = {'rendering_limits': {'max_detail_chars_per_point': SOURCE_ANSWER_MAX_DETAIL_CHARS},
            'report_status': source_report_status(tool_results or ()),
            'evidence': records, 'capture_times': capture_times, 'capture_documents': capture_documents, 'limitations': [
        {'id': f'u{index}', 'text': text, 'kind': 'unknown'}
        for index, text in enumerate(partial_source_report_disclosures(tool_results or ()))
    ] + source_report_blockers(tool_results)}
    if include_bindings:
        result['_capture_invocations'] = capture_invocations
        result['_capture_sources'] = capture_sources
        result['_capture_controls'] = capture_controls
    return result


def source_answer_review_records(tool_results, presentation):
    """Runtime-owned record references for independently reviewed answer items.

    These are evidence references within real invocations, never extra tool calls.
    Only literal, capture-bound selections accepted by the renderer can create one.
    """
    from nullion.tools import ToolResult
    results = list(tool_results)
    presentation = normalize_source_answer_selection(presentation)
    try:
        render_source_answer(results, presentation)
    except (ValueError, TypeError):
        return [], {}, set()
    context = source_answer_context(results, include_bindings=True)
    records = {row['id']: row for row in context['evidence']}
    parents = {str(getattr(row, 'invocation_id', '')): row for row in results if getattr(row, 'invocation_id', None)}
    bound, fingerprints = [], {}
    for point in presentation['points']:
        if point.get('request_relation') == 'supporting_context':
            continue
        selected = [records[i] for i in point['evidence_ids']]
        captures = set.intersection(*(set(row['capture_ids']) for row in selected))
        excerpts = {e['id']: e for row in selected for e in row['excerpts']}
        chosen = list(point.get('title_ids') or []) + list(point.get('detail_ids') or [])
        for identity in chosen:
            captures.intersection_update(excerpts[identity]['capture_ids'])
        detail = point.get('detail')
        if isinstance(detail, str) and detail.strip():
            supported = {cid for row in selected for index, quote in enumerate(row['quotes'])
                if ' '.join(detail.split()) in ' '.join(quote.split()) for cid in row['quote_capture_ids'][index]}
            captures.intersection_update(supported)
        captures = {cid for cid in captures if len(context['_capture_invocations'].get(cid, ())) == 1}
        if not captures:
            continue
        capture = max(captures, key=lambda cid: context['capture_times'][cid])
        parent_id = next(iter(context['_capture_invocations'][capture]))
        parent = parents.get(parent_id)
        if parent is None or not isinstance(parent.output, Mapping):
            continue
        title = ' '.join(excerpts[i]['text'] for i in point['title_ids']) if point.get('title_ids') else selected[0]['value'].splitlines()[0]
        groups = point.get('detail_groups')
        fields = ([' '.join(excerpts[i]['text'] for i in group) for group in groups] if groups is not None
            else [excerpts[i]['text'] for i in point.get('detail_ids') or ()])
        if isinstance(detail, str) and detail.strip():
            fields.append(detail)
        source = context['_capture_sources'][capture]
        canonical = json.dumps({'title': ' '.join(title.split()),
            'fields': [' '.join(value.split()) for value in fields], 'source_url': source['source_url']},
            ensure_ascii=False, sort_keys=True)
        identity = parent_id + '/source-record/' + hashlib.sha256((capture + canonical).encode()).hexdigest()[:20]
        observations = []
        for row in selected:
            index = next(i for i, caps in enumerate(row['quote_capture_ids']) if capture in caps)
            observation = {'value': row['value'], 'quote': row['quotes'][index], 'source_index': 0}
            if row.get('evidence_kind') == 'source_blocker':
                observation['evidence_kind'] = 'source_blocker'
            if capture in row['whole_document_capture_ids'][index]:
                observation['covers_main_document'] = True
            controls = context['_capture_controls'].get(capture, {}).get(' '.join(observation['quote'].split()), ())
            if controls:
                observations.extend({**observation, 'control_state': control} for control in controls)
            else:
                observations.append(observation)
        proof_source = {k: source[k] for k in ('source_id', 'source_url', 'captured_at') if k in source}
        if capture in context['capture_documents']:
            proof_source['main_document_text'] = context['capture_documents'][capture]
        output = {key: parent.output[key] for key in ('result_kind', 'report_status', 'goal_status',
            'completion_scope', 'unknowns', 'blocker', 'execution_audit') if key in parent.output}
        output.update(observations=observations, sources=[proof_source], source_record_binding={
            'parent_invocation_id': parent_id, 'capture_id': capture, 'title': title, 'fields': fields})
        bound.append(ToolResult(identity, parent.tool_name, parent.status, output, parent.error))
        fingerprints[identity] = canonical
    expected, covered = {}, {}
    for capture, invocation_ids in context['_capture_invocations'].items():
        for invocation in invocation_ids:
            expected.setdefault(invocation, set()).add(capture)
    for record in bound:
        binding = record.output['source_record_binding']
        covered.setdefault(binding['parent_invocation_id'], set()).add(binding['capture_id'])
    fully_bound = {invocation for invocation, captures in expected.items()
                   if captures and captures <= covered.get(invocation, set())}
    return bound, fingerprints, fully_bound


def declared_source_rows(output, *, max_records=50, allow_change_identities=False):
    """Yield exact rows named by the tool adapter's source collection contract."""
    from jsonpointer import JsonPointer
    from nullion.source_json_pointer import resolve_source_pointer

    if not isinstance(output, Mapping) or not isinstance(declarations := output.get('source_record_collections'), list):
        return
    for declaration in declarations[:10]:
        if not isinstance(declaration, Mapping):
            continue
        path, identities = declaration.get('path'), declaration.get('identity_fields')
        if identities is None and allow_change_identities:
            identities = declaration.get('change_identity_fields')
        cardinality = declaration.get('cardinality', 'many')
        if (not isinstance(path, list) or not 1 <= len(path) <= 4
                or not isinstance(identities, list) or not identities
                or not all(isinstance(key, str) and key for key in (*path, *identities))
                or cardinality not in {'one', 'many'}):
            continue
        try:
            rows = resolve_source_pointer(output, JsonPointer.from_parts(path).path)
        except (ValueError, KeyError, IndexError, TypeError):
            continue
        if cardinality == 'one':
            rows = [rows] if isinstance(rows, Mapping) else []
        if not isinstance(rows, list):
            continue
        for index, record in enumerate(rows[:max_records]):
            if isinstance(record, Mapping) and all(
                    type(record.get(key)) in (str, int, float) and str(record[key]).strip() for key in identities):
                parts = path if cardinality == 'one' else [*path, str(index)]
                yield path, index, tuple(identities), JsonPointer.from_parts(parts), record


def source_capture_review_records(tool_results, *, max_chars=30_000, max_records=50, diagnostics=None):
    """Expose literal capture records independently of a chat presentation.

    Generated reports need the same distinct-subject proof as narrative answers.
    These references bind exact facts to real captures; only the semantic reviewer
    may decide which requested subject a fact proves. No text intent is inferred.
    """
    from nullion.tools import ToolResult
    results = list(tool_results)
    context = source_answer_context(results, include_bindings=True)
    parents = {str(result.invocation_id): result for result in results if result.invocation_id}
    candidates = []
    for row in context['evidence']:
        captures = [capture for capture in row['capture_ids']
            if len(context['_capture_invocations'].get(capture, ())) == 1]
        if not captures:
            continue
        capture = max(captures, key=lambda key: context['capture_times'][key])
        parent_id = next(iter(context['_capture_invocations'][capture]))
        parent = parents.get(parent_id)
        source = context['_capture_sources'][capture]
        if parent is None or not isinstance(parent.output, Mapping):
            continue
        quote_index = next(index for index, captures in enumerate(row['quote_capture_ids']) if capture in captures)
        quote = row['quotes'][quote_index]
        canonical = json.dumps({'value': row['value'], 'quote': quote, 'source_url': source['source_url'],
            'controls': context['_capture_controls'].get(capture, {}).get(' '.join(quote.split()), ())},
            ensure_ascii=False, sort_keys=True)
        identity = parent_id + '/captured-record/' + hashlib.sha256((capture + canonical).encode()).hexdigest()[:20]
        observation = {'label': row['label'], 'value': row['value'], 'quote': quote, 'source_index': 0}
        if row.get('evidence_kind') == 'source_blocker':
            observation['evidence_kind'] = 'source_blocker'
        roles = {binding['role'] for binding in row['semantic_bindings'] if binding['capture_id'] == capture}
        if len(roles) == 1:
            observation['semantic_role'] = next(iter(roles))
        output = {key: parent.output[key] for key in ('result_kind', 'report_status', 'goal_status', 'completion_scope') if key in parent.output}
        controls = context['_capture_controls'].get(capture, {}).get(' '.join(quote.split()), ())
        observations = [{**observation, 'control_state': control} for control in controls] if controls else [observation]
        if capture in row['whole_document_capture_ids'][quote_index]:
            for item in observations:
                item['covers_main_document'] = True
        proof_source = {k: source[k] for k in ('source_id', 'source_url', 'captured_at') if k in source}
        output.update(observations=observations, sources=[proof_source], source_record_binding={
            'record_kind': 'source_observation', 'parent_invocation_id': parent_id,
            'capture_id': capture, 'title': row['value'].splitlines()[0], 'fields': [row['value']]})
        audit = parent.output.get('execution_audit')
        if isinstance(audit, Mapping):
            output['execution_audit'] = {key: audit[key] for key in ('version', 'complete', 'read_only_actions_only',
                'downloaded_file_count', 'host_file_actions_enabled', 'captures_are_internal', 'deliverable_file_count', 'opened_tab_sites') if key in audit}
        record_size = len(json.dumps(output, ensure_ascii=False))
        candidates.append((ToolResult(identity, parent.tool_name, parent.status, output, parent.error),
            canonical, record_size, ("capture", source['source_url'])))
    # Adapters may declare typed row collections from their own output schema.
    # Bind exact rows, without interpreting field names or parsing result prose.
    for parent in results:
        if parent.status != 'completed' or parent.error or not isinstance(parent.output, Mapping):
            continue
        occurrences = {}
        for path, index, _, _, record in declared_source_rows(parent.output, max_records=max_records):
            try:
                canonical = json.dumps(dict(record), ensure_ascii=False, sort_keys=True, allow_nan=False)
            except (TypeError, ValueError):
                continue
            # Preserve the original content address for legacy captures. Repeated
            # copies in a single collection need separate receipt addresses.
            address = json.dumps(path) + canonical
            occurrence = occurrences.get(address, 0)
            occurrences[address] = occurrence + 1
            if occurrence:
                address += f'/{occurrence}'
            identity = str(parent.invocation_id) + '/structured-record/' + hashlib.sha256(
                address.encode()).hexdigest()[:20]
            output = {'result_kind': 'structured_source_record', 'record': dict(record),
                'source_record_binding': {'record_kind': 'structured_source_record',
                    'parent_invocation_id': str(parent.invocation_id), 'collection_path': path, 'row_index': index}}
            record_size = len(json.dumps(output, ensure_ascii=False))
            candidates.append((ToolResult(identity, parent.tool_name, parent.status, output, parent.error),
                canonical, record_size, ("collection", str(parent.invocation_id), tuple(path))))
    # The file adapter declares machine-readable JSON, so bind literal document
    # records without another file read or inferring subjects from prose/keys.
    # Source data cannot declare its own proof metadata: wrappers are built here.
    for parent in results:
        output = parent.output
        if (parent.status != 'completed' or parent.error or not isinstance(output, Mapping)
                or output.get('source_document_format') != 'json' or output.get('truncated')
                or not isinstance(output.get('content'), str) or len(output['content']) > 1_000_000):
            continue
        try:
            document = json.loads(output['content'])
        except (ValueError, RecursionError):
            continue
        pending = [(document, '', 0)]
        visited = 0
        while pending and visited < max_records * 8:
            value, pointer, depth = pending.pop(0)
            visited += 1
            if isinstance(value, dict):
                try:
                    canonical = json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)
                except (TypeError, ValueError):
                    continue
                identity = str(parent.invocation_id) + '/document-record/' + hashlib.sha256(
                    (pointer + canonical).encode()).hexdigest()[:20]
                record_output = {'result_kind': 'structured_source_record', 'record': value,
                    'source_record_binding': {'record_kind': 'structured_source_record',
                        'parent_invocation_id': str(parent.invocation_id),
                        'collection_path': ['content'], 'json_pointer': pointer, 'document_format': 'json'}}
                candidates.append((ToolResult(identity, parent.tool_name, parent.status, record_output),
                    canonical, len(json.dumps(record_output, ensure_ascii=False)),
                    ('document', str(parent.invocation_id), pointer.rsplit('/', 1)[0])))
            if depth >= 4:
                continue
            children = value.items() if isinstance(value, dict) else enumerate(value) if isinstance(value, list) else ()
            from itertools import islice
            for key, child in islice(children, max_records):
                if isinstance(child, (dict, list)):
                    escaped = str(key).replace('~', '~0').replace('/', '~1')
                    pending.append((child, pointer + '/' + escaped, depth + 1))
    # Reserve a share for each independently captured source/typed collection.
    # First-invocation order must not erase every record of a later subject.
    # Keep quotations whole; unused capacity is then shared without enlarging
    # either the byte budget or the maximum record count.
    groups = {}
    for candidate in candidates:
        groups.setdefault(candidate[3], []).append(candidate)
    queues = {key:list(rows) for key,rows in groups.items()}
    used = dict.fromkeys(groups, 0)
    bound, fingerprints, size = [], {}, 0
    quota = max(0, max_chars) // max(1, len(groups))
    for reserved in (True, False):
        while len(bound) < max_records:
            progressed = False
            for key, queue in queues.items():
                allowance = min(max_chars - size, quota - used[key]) if reserved else max_chars - size
                index = next((i for i,row in enumerate(queue) if row[2] <= allowance), None)
                if index is None:
                    continue
                record, canonical, record_size, _ = queue.pop(index)
                bound.append(record);fingerprints[record.invocation_id] = canonical
                size += record_size;used[key] += record_size;progressed = True
                if len(bound) >= max_records:
                    break
            if not progressed:
                break
    if isinstance(diagnostics, dict):
        diagnostics.update(max_chars=max_chars, max_records=max_records, selected_chars=size,
            candidate_records=len(candidates), selected_records=len(bound), source_groups=len(groups),
            represented_source_groups=sum(value > 0 for value in used.values()),
            omitted_records=len(candidates)-len(bound), budget_limited=len(bound)<len(candidates))
    return bound, fingerprints


def source_review_documents(tool_results, *, max_chars=5000):
    """Share complete captured documents within the review's bounded payload.

    Stored tool results remain unchanged. A document is moved only in full,
    with its exact source and snapshot; omitted documents keep their original
    quoted evidence and never become misleading page-wide coverage.
    """
    from copy import deepcopy
    from nullion.tools import ToolResult
    documents, projected = {}, []
    for result in tool_results:
        output = getattr(result, 'output', None)
        if not isinstance(output, Mapping) or output.get('result_kind') != 'source_observations':
            projected.append(result)
            continue
        output = compact_source_observations(deepcopy(output), max_chars=max(12_000,
            2 * len(json.dumps(output, ensure_ascii=False, default=str)) + 1000))
        for _, row, source, url, identity, text in _capture_bindings(result, output):
            if not identity or not text or not url:
                continue
            document = {'source_url': url, 'captured_at': source['captured_at'], 'scope': 'main_document', 'text': text}
            if identity in documents and documents[identity] != document:
                continue
            if identity not in documents:
                if len(json.dumps({**documents, identity: document}, ensure_ascii=False)) > max_chars:
                    continue
                documents[identity] = document
            source.pop('main_document_text', None)
            source['source_document_id'] = identity
        projected.append(ToolResult(result.invocation_id, result.tool_name, result.status, output, result.error))
    return projected, documents


def source_answer_tool_definition(context: dict, *, require_semantics: bool = False,
                                  accept_literal_detail: bool = False) -> dict:
    ids = [record['id'] for record in context['evidence']]
    unknowns = [record['id'] for record in context['limitations']]
    excerpts = [excerpt['id'] for record in context['evidence'] for excerpt in record['excerpts']]
    definition = {'name': SOURCE_ANSWER_TOOL, 'description':
        'Compose a focused answer to the original request from the verified evidence. '
        'Select only relevant findings; combine supporting details into the same point. '
        'Declare answer_status from the original request, not whether any page loaded. '
        'Use no_verified_results when only background film/product titles, nearby venues or page controls were captured '
        'and no requested option was established. Classify those points as supporting_context; they are not results. '
        'Write each result summary in concise natural language using only its selected evidence. '
        'The final answer is a useful explanation, not a concatenation of page fragments or selector labels. '
        'Determine focus_roles from the original request: entity means a requested real-world subject, '
        'attribute means a requested property, interface_control means a requested page action/control, and context is background. '
        'Assign each point a semantic_role. A page section, input, or purchase action is not a separate real-world subject. '
        'Attach properties and controls as details of their subject when useful; list them separately only when the request asks about that role. '
        'Check semantic_bindings and complete captured documents before selecting a title. '
        'A name captured as an attribute can identify its entity when you also select the entity record '
        'containing that name at the same capture. Preserve that relationship instead of omitting an answered subject. '
        'When the intro fully answers a point, put its index in summary_point_indices to avoid repeating that point as a bullet. '
        'Do not enumerate the evidence inventory or repeat the same item under different labels. '
        'Prioritize the specific emphasis or constraint over broad category matches; do not add unrelated items as padding. '
        'Choose enough points to answer the requested scope and comparison sides. Each point names one requested subject. '
        'Combine its separate title, price or other fields by selecting evidence_ids with a common capture_id. '
        'Use explicit title_ids and detail_groups for such a group; every selected excerpt must share that capture. '
        'A shared page alone does not prove that different entities are the same: retain the actual subject/field relationship. '
        'Prefer the relevant latest capture for changing facts; never assemble fields from different snapshots. '
        'Explain useful distinctions with '
        'supporting excerpts selected by their detail_ids; never invent claims, rankings, or applicability. '
        'For multiline records, use title_ids to select a meaningful name and identifier instead of a bare number. '
        'Each detail_group must be contiguous quoted source text: split nonadjacent fields into separate groups. '
        'Every detail_id must appear in detail_groups when groups are provided. Groups select exact excerpt identities; '
        'the runtime derives their complete flat detail_ids index. Omit unrelated source fields from both. '
        'Use detail_groups to keep each displayed label, value, unit, currency and time suffix together. '
        'Include the relevant complete fields rather than selecting three disconnected values. '
        f'Aim for {SOURCE_ANSWER_MAX_DETAIL_CHARS} characters per point; this is presentation guidance, not an evidence-validity limit. Select concise complete fields instead of full source paragraphs. '
        'The intro may repeat user-supplied dates, routes or constraints. For an evidence-derived conclusion, select '
        'intro_evidence_ids naming every supporting record; that conclusion requires independent outcome review. '
        'A field not shown in a complete main-document quote can be reported as not shown in that captured page. '
        'capture_documents contains complete captured main-document text keyed by capture_id; '
        'whole_document_capture_ids also identifies complete quotes. Use only documents bound to the selected evidence capture_ids. '
        'A short excerpt or blocked page cannot establish absence. '
        'Do not extend a page-scoped absence to an entire website, hidden frames, availability, or future outcomes. '
        'Do not put these conclusions in limitations as if the check failed. Without intro_evidence_ids, the intro '
        'must not add factual claims. Select only limitations that '
        'materially affect the answer, including the concrete access or evidence blocker; do not append every unavailable field. '
        'Earlier unknowns may be resolved by later verified observations; omit resolved limitations rather than repeating stale warnings. '
        'When no finding answers the request, select zero points and at least one limitation. Metadata alone '
        'does not establish substantive claims. Do not pad an incomplete answer with irrelevant metadata. This composes a draft; '
        'it does not certify that required source checks or requested actions completed.',
        'input_schema': {'type': 'object', 'additionalProperties': False,
            'properties': {'intro': {'type': 'string', 'maxLength': 350},
                'intro_evidence_ids': {'type': 'array', 'minItems': 0, 'maxItems': 8, 'uniqueItems': True,
                                      'items': {'type': 'string', **({'enum': ids} if ids else {})}},
                'points': {'type': 'array', 'minItems': 0, 'maxItems': 20, 'items': {
                    'type': 'object', 'additionalProperties': False,
                    'properties': {'evidence_ids': {'type': 'array', 'minItems': 1, 'maxItems': 8,
                                                  'uniqueItems': True, 'items': {'type': 'string', **({'enum': ids} if ids else {})}},
                        'title_ids': {'type': 'array', 'minItems': 1, 'maxItems': 3, 'uniqueItems': True,
                                       'items': {'type': 'string'}},
                        'detail_ids': {'type': 'array', 'maxItems': 24, 'uniqueItems': True,
                                       'items': {'type': 'string', **({'enum': excerpts} if excerpts else {})}},
                        'detail_groups': {'type': 'array', 'maxItems': 8, 'items': {
                            'type': 'array', 'minItems': 1, 'maxItems': 8, 'uniqueItems': True,
                            'items': {'type': 'string', **({'enum': excerpts} if excerpts else {})}}},
                        'relevance': {'type': 'string', 'minLength': 1, 'maxLength': 250}},
                    'required': ['evidence_ids', 'detail_ids', 'relevance']}},
                'limitation_ids': {'type': 'array', 'maxItems': 3, 'uniqueItems': True,
                                   'items': {'type': 'string', **({'enum': unknowns} if unknowns else {})}}},
            'required': ['intro', 'points', 'limitation_ids']}}

    properties = definition['input_schema']['properties']
    properties['answer_status'] = {'type': 'string', 'enum': ['verified_results', 'partial_results', 'no_verified_results']}
    properties['limitation_summaries'] = {'type': 'object',
        'description': 'Concise user-facing explanations keyed by selected limitation id. Explain the actual gap; '
            'do not paste browser investigation notes or repeat the whole request.',
        'properties': {identity: {'type': 'string', 'minLength': 1, 'maxLength': 350} for identity in unknowns},
        'additionalProperties': False}
    properties['focus_roles'] = {'type': 'array', 'minItems': 1, 'maxItems': 4, 'uniqueItems': True,
        'items': {'type': 'string', 'enum': list(SOURCE_SEMANTIC_ROLES)}}
    properties['summary_point_indices'] = {'type': 'array', 'maxItems': 20, 'uniqueItems': True,
        'items': {'type': 'integer', 'minimum': 0, 'maximum': 19}}
    point_schema = properties['points']['items']
    point_schema['anyOf'] = [
        {'properties': {'evidence_ids': {'maxItems': 1}}},
        {'properties': {'evidence_ids': {'minItems': 2}}, 'required': ['title_ids', 'detail_ids']},
    ]
    if accept_literal_detail:
        # Previously authored selections can still cite an exact literal
        # excerpt. Grouped selections continue to require excerpt identities.
        point_schema['properties']['detail'] = {'type': 'string'}
        point_schema['required'].remove('detail_ids')
        point_schema['oneOf'] = [
            {'required': ['detail_ids'], 'not': {'required': ['detail']}},
            {'required': ['detail'], 'not': {'anyOf': [
                {'required': [key]} for key in ('title_ids', 'detail_groups')
            ]}},
        ]
    point_schema['properties']['semantic_role'] = {'type': 'string', 'enum': list(SOURCE_SEMANTIC_ROLES)}
    point_schema['properties']['request_relation'] = {'type': 'string', 'enum': ['result', 'supporting_context']}
    point_schema['properties']['summary'] = {'type': 'string', 'maxLength': 600}
    if require_semantics:
        definition['input_schema']['required'].append('focus_roles')
        definition['input_schema']['required'].append('answer_status')
        point_schema['required'].append('semantic_role')
        point_schema['required'].append('request_relation')
        point_schema['required'].append('summary')
    return definition


def normalize_source_answer_selection(presentation, *, previous_selection=None):
    """Canonicalize the redundant flat index from explicitly selected groups.

    Groups already select exact excerpt identities. Expanding their index adds
    no source claims; literal text, capture, role and review checks still run.
    Missing declared selections remain a conflict requiring model repair.
    """
    if not isinstance(presentation, Mapping) or not isinstance(presentation.get('points'), list):
        return presentation
    points = []
    for point in presentation['points']:
        if not isinstance(point, Mapping):
            points.append(point)
            continue
        copied = dict(point)
        # Preserve an explicit earlier title when a cosmetic revision drops
        # just that field for the exact same evidence set. Ambiguous prior
        # subjects and explicit replacements are never inferred or overwritten.
        ids = point.get('evidence_ids')
        prior_points = previous_selection.get('points') if isinstance(previous_selection, Mapping) else None
        if ('title_ids' not in point and isinstance(ids, list) and len(ids) > 1
                and all(isinstance(identity, str) for identity in ids) and isinstance(prior_points, list)):
            matches = [old for old in prior_points if isinstance(old, Mapping)
                and isinstance(old.get('evidence_ids'), list)
                and all(isinstance(identity, str) for identity in old['evidence_ids'])
                and set(old['evidence_ids']) == set(ids)]
            if len(matches) == 1:
                titles = matches[0].get('title_ids')
                if (isinstance(titles, list) and 1 <= len(titles) <= 3
                        and all(isinstance(identity, str) for identity in titles)
                        and len(set(titles)) == len(titles)):
                    copied['title_ids'] = list(titles)
        groups, selected = point.get('detail_groups'), point.get('detail_ids')
        if (isinstance(groups, list) and len(groups) <= 8
                and all(isinstance(group, list) and 1 <= len(group) <= 8
                    and all(isinstance(identity, str) for identity in group) for group in groups)
                and isinstance(selected, list) and len(selected) <= 24
                and all(isinstance(identity, str) for identity in selected) and len(set(selected)) == len(selected)):
            grouped = list(dict.fromkeys(identity for group in groups for identity in group))
            if len(grouped) <= 24 and set(selected) <= set(grouped):
                copied['detail_ids'] = grouped
        points.append(copied)
    return {**presentation, 'points': points}


def render_source_answer(tool_results, presentation: object, *, require_semantics: bool = False) -> str:
    """Validate selected identities and literal supporting excerpts before delivery."""
    return _render_source_answer(tool_results, presentation, source_answer_context(tool_results, include_bindings=True),
        require_semantics=require_semantics, message_kind='report')


def _selected_source_urls(context, records, ids, captures):
    sources = context.get('_capture_sources') or {}
    if captures and all(capture in sources for capture in captures):
        # Match the actual record binding used by outcome review, rather than
        # every URL of a deduplicated value such as a shared price or policy.
        capture = max(captures, key=lambda value: context['capture_times'][value])
        return [sources[capture]['source_url']]
    return list(dict.fromkeys(url for identity in ids for url in records[identity]['urls']))


def _render_source_answer(tool_results, presentation, context, *, require_semantics=False, item_identities=None,
                          citation_numbers=None, message_kind=None):
    from jsonschema import Draft202012Validator

    from nullion.artifacts import literal_attachment_text
    from nullion.chat_text import ReplyFinding, ReplySection, UserMessage, render_user_message

    presentation = normalize_source_answer_selection(presentation)
    schema = source_answer_tool_definition(context, accept_literal_detail=True)['input_schema']
    if error := next(Draft202012Validator(schema).iter_errors(presentation), None):
        raise ValueError(f'Invalid structured source answer at {error.json_path} ({error.validator})')

    records = {row['id']: row for row in context['evidence']}
    if citation_numbers is None:
        citation_numbers = {}
    unknowns = {row['id']: row['text'] for row in context['limitations']}
    intro, points, limitations = (presentation[key] for key in ('intro', 'points', 'limitation_ids'))
    answer_status = presentation.get('answer_status')
    intro_ids = presentation.get('intro_evidence_ids', [])
    if any(identity not in records for identity in intro_ids) or (intro_ids and not intro.strip()):
        raise ValueError('Unknown introductory evidence identity')
    if any(identity not in unknowns for identity in limitations):
        raise ValueError('Unknown limitation identity')
    summaries = presentation.get('limitation_summaries', {})
    if set(summaries) - set(limitations) or any(not value.strip() for value in summaries.values()):
        raise ValueError('Invalid authored limitation summary')
    if not points and not limitations and not intro_ids:
        raise ValueError('A source answer needs a finding or a specific limitation')
    if context['report_status'] != 'completed' and terminal_source_report_tools(tool_results) and unknowns and not limitations and not intro_ids and not presentation.get('focus_roles'):
        raise ValueError('A terminal incomplete report must explain its limitation')
    focus = presentation.get('focus_roles')
    if require_semantics and not focus:
        raise ValueError('Declare the requested semantic roles before selecting answer items')
    summarized = presentation.get('summary_point_indices', [])
    if any(index >= len(points) for index in summarized):
        raise ValueError('Unknown summarized answer point')
    blocks, rendered_records, selected_record_urls = [], {}, {}
    for point_index, point in enumerate(points):
        ids = point['evidence_ids']
        if any(identity not in records for identity in ids):
            raise ValueError('Unknown evidence identity')
        if not point['relevance'].strip():
            raise ValueError('Missing relevance decision')
        role = point.get('semantic_role')
        relation = point.get('request_relation')
        summary = point.get('summary')
        if answer_status is not None and relation is None:
            raise ValueError('Declare whether each point answers the request or supplies background')
        if answer_status == 'no_verified_results' and relation == 'result':
            raise ValueError('A no-result answer cannot claim a verified candidate')
        if require_semantics or focus is not None or role is not None:
            if role not in SOURCE_SEMANTIC_ROLES or not focus or role not in focus:
                raise ValueError('Standalone answer item must match a requested semantic role; merge supporting fields into their subject')
        if point_index in summarized and (not intro.strip() or not set(ids) <= set(intro_ids)):
            raise ValueError('The intro must cite every record of a summarized answer point: ' + json.dumps(
                {'point_index': point_index, 'missing_intro_evidence_ids': sorted(set(ids) - set(intro_ids))},
                separators=(',', ':')))
        common_capture = set.intersection(*(set(records[i]['capture_ids']) for i in ids))
        if len(ids) > 1 and (not common_capture or 'title_ids' not in point or 'detail_ids' not in point):
            raise ValueError('Grouped fields require one captured source and explicit title/field identities: '
                + json.dumps({'point_index': point_index, 'captures_by_record': {i: records[i]['capture_ids'] for i in ids},
                    'has_title_ids': 'title_ids' in point, 'has_detail_ids': 'detail_ids' in point}, separators=(',', ':'))
                + '. Use separate points for records without a common capture_id; do not combine different subjects.')
        if 'detail_ids' in point:
            selected = point['detail_ids']
            available = {excerpt['id']: excerpt['text'] for identity in ids for excerpt in records[identity]['excerpts']}
            if any(identity not in available for identity in selected):
                raise ValueError('Unknown supporting excerpt identity')
            if len(ids) > 1 or common_capture:
                title_ids = point.get('title_ids', [])
                if any(identity not in available for identity in title_ids):
                    raise ValueError('Unknown title excerpt identity')
                excerpts = {excerpt['id']: excerpt for identity in ids for excerpt in records[identity]['excerpts']}
                for identity in selected + title_ids:
                    common_capture.intersection_update(excerpts[identity]['capture_ids'])
                if not common_capture:
                    raise ValueError('Grouped excerpts must come from the same capture')
            groups = point.get('detail_groups')
            if groups is not None:
                if any(identity not in available for group in groups for identity in group):
                    raise ValueError('Invalid supporting excerpt groups')
                grouped = [i for group in groups for i in group]
                if len({tuple(group) for group in groups}) != len(groups) or set(grouped) != set(selected):
                    raise ValueError('Supporting groups must retain every selected field without duplicate groups: '
                        + json.dumps({'point_index': point_index, 'missing_detail_ids': sorted(set(selected)-set(grouped)),
                            'extra_detail_ids': sorted(set(grouped)-set(selected)), 'selected_detail_ids': selected,
                            'detail_groups': groups}, separators=(',', ':')))
                rendered_groups = [' '.join(available[i] for i in group) for group in groups]
                invalid_groups = [groups[index] for index, group in enumerate(rendered_groups)
                    if not any(' '.join(group.split()) in ' '.join(quote.split())
                        and (len(ids) == 1 or common_capture.intersection(records[identity]['quote_capture_ids'][qindex]))
                        for identity in ids for qindex, quote in enumerate(records[identity]['quotes']))]
                if invalid_groups:
                    raise ValueError('Supporting field group is not a quoted relationship: '
                        + json.dumps({'point_index': point_index, 'noncontiguous_groups': invalid_groups},
                                     separators=(',', ':'))
                        + '. Split nonadjacent fields into separate groups; keep every selected detail_id. '
                        'Do not combine different subjects merely because they share a page.')
                detail = ' · '.join(rendered_groups)
            else:
                detail = ' '.join(available[i] for i in selected)
        else:
            detail = point['detail']
        if 'detail_ids' not in point and detail.strip() and not any(' '.join(detail.split()) in ' '.join(quote.split()) for i in ids for quote in records[i]['quotes']):
            raise ValueError('Supporting excerpt is not verified')
        primary = records[ids[0]]
        title = _readable_source_line(primary['value'].splitlines()[0])
        if 'title_ids' in point:
            title_ids = point['title_ids']
            if any(identity not in available for identity in title_ids):
                raise ValueError('Unknown title excerpt identity')
            title = _readable_source_line(' '.join(available[i] for i in title_ids))
        title_selection = point.get('title_ids')
        title_records = [records[identity] for identity in ids
            if (title_selection is None and identity == ids[0]) or (title_selection is not None
                and any(excerpt['id'] in title_selection for excerpt in records[identity]['excerpts']))]
        title_roles = {binding['role'] for record in title_records for binding in record['semantic_bindings']
            if not common_capture or binding['capture_id'] in common_capture}
        if title_roles and role is None:
            raise ValueError('Typed source observations require an explicit answer item role')
        # A name may be captured as a field of a listing. It can identify
        # that subject when the selected entity quote contains the same title
        # at the same capture; an unrelated property cannot stand in for it.
        named_subject = (role == 'entity' and title_roles == {'attribute'} and any(
            any(binding['role'] == 'entity' and binding['capture_id'] in common_capture
                for binding in records[identity]['semantic_bindings'])
            and any(' '.join(title.split()) in ' '.join(quote.split())
                and common_capture.intersection(records[identity]['quote_capture_ids'][index])
                for index, quote in enumerate(records[identity]['quotes'])) for identity in ids))
        # An observed property may be used as background context without
        # promoting it to an entity. Controls remain controls; independent
        # relevance/source review still checks the interpretation.
        background_attribute = role == 'context' and title_roles == {'attribute'}
        if title_roles and ((role not in title_roles and not named_subject and not background_attribute)
                or (role == 'entity' and 'interface_control' in title_roles)):
            raise ValueError('Answer title role contradicts its captured source role: ' + json.dumps(
                {'point_index': point_index, 'title': title, 'proposed_role': role,
                 'captured_title_roles': sorted(title_roles), 'evidence_ids': ids}, separators=(',', ':')))
        body = summary.strip() if summary is not None else _readable_source_line(detail.strip())
        if body == title:
            body = ''
        # A shared name and page do not identify the same record: separate
        # departures, showtimes or product variants can share both. Compare
        # the verified content actually presented, keeping exact duplicate
        # cards blocked even when their evidence comes from different captures.
        identity = (role, *(unicodedata.normalize('NFKC', ' '.join(value.split()))
                            for value in (title, body)))
        if identity in rendered_records:
            raise ValueError('Repeated answer item: ' + json.dumps({
                'point_index': point_index, 'previous_point_index': rendered_records[identity],
                'evidence_ids': ids}, separators=(',', ':')))
        rendered_records[identity] = point_index
        urls = _selected_source_urls(context, records, ids, common_capture)
        for identity in ids:
            selected_record_urls.setdefault(identity, set()).update(urls)
        for url in urls:
            citation_numbers.setdefault(url, len(citation_numbers) + 1)
        citation = ' ' + ' · '.join(f'[Source {citation_numbers[url]}]({url})' for url in urls[:2]) if urls else ''
        if point_index not in summarized and relation != 'supporting_context':
            blocks.append(ReplyFinding(literal_attachment_text(title), literal_attachment_text(body), citation))
    selected_limits = [{**row, 'text': summaries.get(identity, row['text'])}
        for identity in limitations for row in context['limitations'] if row['id'] == identity]
    blocker_notes = list(dict.fromkeys(row['text'] for row in selected_limits if row['kind'] == 'blocker'))
    unknown_notes = list(dict.fromkeys(row['text'] for row in selected_limits
        if row['kind'] != 'blocker' and row['text'] not in blocker_notes))
    intro_urls = list(dict.fromkeys(url for identity in intro_ids
        for url in sorted(selected_record_urls.get(identity, records[identity]['urls']))))
    for url in intro_urls:
        citation_numbers.setdefault(url, len(citation_numbers) + 1)
    intro_citations = ' ' + ' · '.join(f'[Source {citation_numbers[url]}]({url})' for url in intro_urls[:2]) if intro_urls else ''
    if item_identities is not None:
        item_identities.update(rendered_records)
    notes = tuple(ReplySection(heading, items=tuple(map(literal_attachment_text, items))) for heading,items in (
        ('Source access', blocker_notes), ('Not verified from this check', unknown_notes)) if items)
    return render_user_message(UserMessage(summary=literal_attachment_text(intro.strip()) + intro_citations if intro.strip() else '',
        findings=tuple(blocks), sections=notes, kind=message_kind))



def source_answer_repair_context(tool_results, presentation, error):
    """Report independent draft defects together within the one repair budget.

    Rechecking each bounded point without summary suppression exposes title/role
    errors that an earlier intro-coverage error would otherwise hide. Nothing is
    selected, reclassified or published by this diagnostic pass.
    """
    issues = [{'scope': 'presentation', 'reason': str(error)[:1500]}]
    guidance = []
    context = source_answer_context(tool_results)
    records = {row['id']: row for row in context['evidence']}
    excerpts = {excerpt['id']:excerpt['text'] for row in context['evidence'] for excerpt in row['excerpts']}
    if isinstance(presentation, Mapping) and isinstance(presentation.get('points'), list):
        for index, point in enumerate(presentation['points'][:20]):
            # Report size independently of quote/capture failures, so repairing
            # one constraint does not merely reveal a previously hidden limit.
            if isinstance(point, Mapping):
                ids = point.get('evidence_ids')
                if (isinstance(ids, list) and ids
                        and all(isinstance(identity, str) and identity in records for identity in ids)):
                    captures = set.intersection(*(set(records[identity]['capture_ids']) for identity in ids))
                    title_ids = point.get('title_ids')
                    title_records = [records[identity] for identity in ids if (
                        title_ids is None and identity == ids[0]) or (
                        isinstance(title_ids, list) and any(excerpt['id'] in title_ids
                            for excerpt in records[identity]['excerpts']))]
                    roles = {binding['role'] for row in title_records for binding in row['semantic_bindings']
                             if binding['capture_id'] in captures}
                    compatible = set(roles)
                    if roles == {'attribute'}:
                        compatible.add('context')
                    title = ' '.join(excerpts[identity] for identity in title_ids
                        if identity in excerpts) if isinstance(title_ids, list) else ''
                    anchors = [row['id'] for row in records.values()
                        if title and any(binding['role'] == 'entity' and binding['capture_id'] in captures
                            for binding in row['semantic_bindings'])
                        and any(' '.join(title.split()) in ' '.join(quote.split())
                            and captures.intersection(row['quote_capture_ids'][q])
                            for q, quote in enumerate(row['quotes']))]
                    guidance.append({'scope': 'point', 'point_index': index, 'code': 'selection_contract',
                        'required_fields': ['title_ids', 'detail_ids'] if len(ids) > 1 else ['detail_ids'],
                        'captured_title_roles': sorted(roles), 'compatible_title_roles': sorted(compatible),
                        'same_capture_entity_evidence_ids': anchors[:8],
                        'instruction': 'Keep an explicit meaningful title. Use a requested compatible role, '
                            'or explicitly include a matching entity anchor to identify that subject. '
                            'Supporting context is not another independent entity. Never join different captures.'})
                groups = point.get('detail_groups')
                selected = point.get('detail_ids')
                detail = point.get('detail')
                if (isinstance(groups, list) and all(isinstance(group,list)
                        and all(isinstance(identity,str) and identity in excerpts for identity in group) for group in groups)):
                    detail = ' · '.join(' '.join(excerpts[identity] for identity in group) for group in groups)
                elif isinstance(selected, list) and all(isinstance(identity,str) and identity in excerpts for identity in selected):
                    detail = ' '.join(excerpts[identity] for identity in selected)
                if isinstance(detail,str) and len(detail) > SOURCE_ANSWER_MAX_DETAIL_CHARS:
                    issues.append({'scope':'point','point_index':index,'code':'supporting_excerpt_limit',
                        'max_detail_chars':SOURCE_ANSWER_MAX_DETAIL_CHARS,'detail_chars':len(detail)})
            probe = {key: value for key, value in presentation.items()
                     if key not in {'intro', 'intro_evidence_ids', 'summary_point_indices', 'points'}}
            probe.update(intro='', points=[point], limitation_ids=[])
            try:
                render_source_answer(tool_results, probe)
            except ValueError as exc:
                issues.append({'scope': 'point', 'point_index': index, 'reason': str(exc)[:1500]})
    return {'previous_selection': presentation, 'validation_issues': issues + guidance}


def recover_selected_source_excerpts(tool_results, presentation, *, authored_only=False):
    """Recover model-selected literal facts, never an arbitrary source inventory.

    Broken cross-capture groups may be separated, but not interpreted as a join.
    Every resulting point still passes the normal quote/capture/role validator.
    This is partial publication only; it cannot certify relevance or completion.
    """
    presentation = normalize_source_answer_selection(presentation)
    if not isinstance(presentation, Mapping) or not isinstance(presentation.get('points'), list):
        return None
    focus = presentation.get('focus_roles')
    if (not isinstance(focus, list) or not focus or len(focus) > 4
            or any(role not in SOURCE_SEMANTIC_ROLES for role in focus)):
        return None
    context = source_answer_context(tool_results, include_bindings=True)
    records = {row['id']: row for row in context['evidence']}
    blocks, supporting_blocks, seen, accepted = [], [], set(), []
    citation_numbers = {}

    def keep(point, *, supporting=False):
        probe = {'intro':'', 'focus_roles':focus, 'points':[point], 'limitation_ids':[]}
        identities = set()
        try:
            rendered = _render_source_answer(tool_results, probe, context, require_semantics=True,
                item_identities=identities, citation_numbers=citation_numbers)
        except (ValueError, TypeError):
            return False
        if not identities.intersection(seen):
            seen.update(identities)
            (supporting_blocks if supporting else blocks).append(rendered)
            accepted.append(probe)
        return True

    for point in presentation['points'][:20]:
        if not isinstance(point, Mapping):
            continue
        if authored_only and (point.get('request_relation') != 'result' or not point.get('summary')):
            continue
        if keep(point):
            continue
        if authored_only:
            # A failed authored point needs composition, not a reconstructed
            # list of fields or independent fragments with changed meaning.
            continue
        # Preserve a complete, quoted same-capture field group before splitting
        # it. The normal validator still checks roles, titles and relationships.
        # This is partial publication, never entity promotion or completion.
        ids = point.get('evidence_ids')
        selected_records = [records[identity] for identity in ids
            if isinstance(identity, str) and identity in records] if isinstance(ids, list) else []
        field_ids = [identity for key in ('title_ids', 'detail_ids')
            for identity in (point[key] if isinstance(point.get(key), list) else [])
            if isinstance(identity, str)]
        fields = [excerpt['text'] for row in selected_records for excerpt in row['excerpts']
            if excerpt['id'] in field_ids]
        # A common page is insufficient to join two subjects after review has
        # failed. Retain a group only when one non-document quote contains its
        # explicit title and all fields. Otherwise show independent fragments
        # as supporting details, never additional candidate entities.
        quoted_record = bool(fields and point.get('title_ids') and any(
            all(' '.join(field.split()) in ' '.join(quote.split()) for field in fields)
            and not row['whole_document_capture_ids'][q]
            for row in selected_records for q, quote in enumerate(row['quotes'])))
        if quoted_record and point.get('semantic_role') == 'entity' and 'attribute' in focus:
            if keep({**point, 'semantic_role': 'attribute'}):
                continue
        if not isinstance(ids, list) or len(ids) > 8:
            continue
        for identity in ids:
            if not isinstance(identity, str) or identity not in records:
                continue
            record = records[identity]
            excerpts = {row['id'] for row in record['excerpts']}
            candidate = {**point, 'evidence_ids':[identity]}
            if 'detail_ids' in candidate:
                if not isinstance(candidate['detail_ids'], list):
                    continue
                candidate['detail_ids'] = [ref for ref in candidate['detail_ids'] if isinstance(ref,str) and ref in excerpts]
                if 'title_ids' in candidate:
                    titles = candidate['title_ids']
                    if not isinstance(titles, list):
                        continue
                    candidate['title_ids'] = [ref for ref in titles if isinstance(ref,str) and ref in excerpts]
                    if not candidate['title_ids']:
                        candidate.pop('title_ids')
                if 'detail_groups' in candidate:
                    groups = candidate['detail_groups']
                    if not isinstance(groups, list):
                        continue
                    # Keep only whole quoted groups; stripping half of a label,
                    # unit or relationship would change what the source says.
                    groups = [group for group in groups if isinstance(group,list) and group
                        and all(isinstance(ref,str) and ref in excerpts for ref in group)]
                    candidate['detail_groups'] = groups
                    candidate['detail_ids'] = list(dict.fromkeys(ref for group in groups for ref in group))
            if keep(candidate):
                continue
            roles = {binding['role'] for binding in record['semantic_bindings']}
            allowed = roles.intersection(focus)
            if len(allowed) == 1:
                role = next(iter(allowed))
                # A rejected entity/control interpretation is never promoted.
                # An explicitly requested captured attribute may stand alone.
                if role == 'attribute' and point.get('semantic_role') in {'entity','attribute'}:
                    keep({**candidate, 'semantic_role':role}, supporting=True)
    if not blocks and not supporting_blocks:
        return None
    if supporting_blocks:
        from nullion.chat_text import ReplySection, UserMessage, render_user_message
        blocks.append(render_user_message(UserMessage(sections=(ReplySection(
            'Other captured details', paragraphs=tuple(supporting_blocks)),))))
    limitation_ids = presentation.get('limitation_ids')
    known_limitations = {row['id'] for row in context['limitations']}
    selected_limits = []
    if isinstance(limitation_ids, list):
        selected_limits = list(dict.fromkeys(ref for ref in limitation_ids[:3]
            if isinstance(ref, str) and ref in known_limitations))
        if authored_only:
            summaries = presentation.get('limitation_summaries') or {}
            selected_limits = [ref for ref in selected_limits if isinstance(summaries, dict)
                and isinstance(summaries.get(ref), str) and summaries[ref].strip()]
        if selected_limits:
            blocks.append(_render_source_answer(tool_results,
                {'intro':'', 'focus_roles':focus, 'points':[], 'limitation_ids':selected_limits,
                 'limitation_summaries': presentation.get('limitation_summaries') or {}},
                context, require_semantics=True))
    from nullion.chat_text import apply_presentation_preferences
    return {'text':apply_presentation_preferences('\n\n'.join(blocks), message_kind='report'),
            'selections':accepted, 'point_count':len(accepted),
            'limitation_count': len(selected_limits)}


def partial_source_report_reply(tool_results, *, draft=None) -> str:
    """A source inventory is never a relevance-aware fallback answer."""
    try:
        return render_source_answer(tool_results, draft)
    except ValueError:
        context = source_answer_context(tool_results)
        if terminal_source_report_tools(tool_results) and any(row['kind'] == 'blocker' for row in context['limitations']):
            # This fallback selects no factual inventory. A broken synthesis
            # can still explain the producer's bounded access/evidence failure.
            limitations = sorted(context['limitations'], key=lambda row: row['kind'] != 'blocker')
            return render_source_answer(tool_results, {'intro': "I couldn't complete the requested checks.",
                'points': [], 'limitation_ids': [row['id'] for row in limitations[:2]]})
        return 'I found source information, but could not turn it into a focused answer. Please retry.'


def pending_source_continuation(tool_results):
    """Return the unresolved handoff or source continuation."""
    continuation, _ = source_continuation_state(tool_results)
    return continuation


def source_continuation_state(tool_results, *, require_source_read=False, session_id=None, original_source_only=False):
    """A different source can advance the task without confirming the original provider."""
    from nullion.tools import normalize_tool_status

    pending = None
    producer_index = None
    for index, result in enumerate(tool_results or ()):
        if normalize_tool_status(getattr(result, 'status', None)) != 'completed':
            continue
        output = getattr(result, 'output', None)
        if not isinstance(output, Mapping):
            continue
        if pending and result.tool_name in (pending.get('tool_names') or ()):
            needs_ready_read = pending.get('source_readiness_required') is True
            if needs_ready_read or require_source_read:
                if _continuation_has_source_read(output, session_id, pending):
                    pending = None
            elif pending.get('reason') == 'browser_interaction_stalled':
                if (_continuation_has_source_read(output, session_id, {**pending, 'source_readiness_required': True})
                        or (not session_id and result.tool_name == 'web_fetch' and _completed_http_fallback_read(output))):
                    pending = None
            elif pending.get('kind') == 'alternate_tool':
                pending = None
        if output.get('result_kind') != 'source_observations':
            continue
        continuation = output.get('continuation')
        if isinstance(continuation, Mapping) and continuation.get('kind') in {'alternative_source', 'alternate_tool'}:
            pending = dict(continuation)
            if original_source_only:
                pending["same_origin_required"] = True
            producer_index = index
        elif (pending and output.get('report_status') == 'completed' and not output.get('blocker')
              and (not require_source_read or result.tool_name in (pending.get('tool_names') or ()))
              and _source_observation_identities(output)):
            pending = None
        elif (pending and not require_source_read and pending.get('source_readiness_required') is not True
              and output.get('page_url') and output.get('page_url') != pending.get('source_url')):
            pending = None
    return (pending, producer_index) if pending else (None, None)


def _completed_http_fallback_read(output):
    from urllib.parse import urlsplit

    status = output.get('status_code')
    text = output.get('text')
    if type(status) is not int or not 200 <= status < 300 or not isinstance(text, str) or not text.strip():
        return False
    try:
        url = urlsplit(str(output.get('url') or ''))
    except ValueError:
        return False
    return url.scheme in {'http', 'https'} and bool(url.hostname)


def retained_browser_handoff_documents(tool_results, producer_index, *, request_invocation_ids=()):
    """Keep complete, short text from completed reads in this handoff only."""
    from urllib.parse import urlsplit
    from nullion.request_outcomes import short_document_excerpt
    from nullion.tools import normalize_tool_status

    documents = {}
    for index, result in enumerate(tool_results or ()):
        if index == producer_index or result.tool_name not in {"browser_read_pages", "browser_run_task"}:
            continue
        if (index < producer_index or request_invocation_ids) and result.invocation_id not in request_invocation_ids:
            continue
        output = result.output
        if (normalize_tool_status(result.status) != "completed" or result.error or not isinstance(output, Mapping)
                or output.get("result_kind") != "browser_page_collection"):
            continue
        completed = {page.get("page_url") for page in output.get("pages") or ()
                     if isinstance(page, Mapping) and page.get("status") == "completed"
                     and isinstance(page.get("page_url"), str)}
        for doc_index, doc in enumerate(output.get("documents") or ()):
            if not isinstance(doc, Mapping):
                continue
            url = doc.get("url")
            if not isinstance(url, str) or url not in completed or not (body := short_document_excerpt(doc, doc.get("text"))):
                continue
            try:
                parsed = urlsplit(url)
            except ValueError:
                continue
            if parsed.scheme not in {"http", "https"} or not parsed.hostname or parsed.username is not None:
                continue
            documents[f"{index}.{doc_index}"] = {"url": url, "host": parsed.hostname, "text": body}
    return documents


@lru_cache(maxsize=2)
def _ready_browser_capture_validator(kind: str):
    from jsonschema import Draft202012Validator

    if kind == "browser_rendered_text":
        fields = {"rendered_text_verified": {"const": True},
                  "page_url": {"type": "string"}, "text": {"type": "string", "pattern": r"\S"}}
    elif kind == "browser_item_collection":
        fields = {
            "coverage": {"type": "object", "required": ["scope_found"], "properties": {"scope_found": {"const": True}}},
            "observation_readiness": {"type": "object", "required": ["verified"], "properties": {"verified": {"const": True}}},
            "page": {"type": "object", "required": ["url"], "properties": {"url": {"type": "string"}}},
            "items": {"type": "array", "minItems": 1, "items": {"type": "object", "minProperties": 1}},
        }
    else:
        raise ValueError("Unsupported ready browser capture kind")
    fields["result_kind"] = {"const": kind}
    return Draft202012Validator({"type": "object", "required": list(fields), "properties": fields})


def browser_capture_proves_ready_read(output, kind: str) -> bool:
    """Recognize adapter-owned evidence of a ready text or collection read."""
    from nullion.search_coverage import public_source_url

    if not _ready_browser_capture_validator(kind).is_valid(output):
        return False
    url = output["page_url"] if kind == "browser_rendered_text" else output["page"]["url"]
    return public_source_url(url) is not None


def _continuation_has_source_read(output, session_id, continuation):
    if session_id and output.get('session_id') != session_id:
        return False
    kind = output.get('result_kind')
    if kind == 'browser_page_collection':
        for capture in output.get("verified_pages") or ():
            if (isinstance(capture, Mapping) and capture.get("format") == "verified_browser_page.v1"
                    and _continuation_has_source_read({"result_kind": "browser_item_collection",
                        "page": {"url": capture.get("page_url")}, "items": capture.get("records"),
                        "coverage": {"scope_found": True}, "observation_readiness": {"verified": True},
                        "session_id": output.get("session_id")}, session_id, continuation)):
                return True
        for page in output.get("pages") or ():
            if not isinstance(page, Mapping) or page.get("status") != "completed":
                continue
            readiness = page.get("readiness")
            if not isinstance(readiness, Mapping) or readiness.get("condition_verified") is not True:
                continue
            url = page.get("page_url")
            for doc in output.get("documents") or ():
                if not isinstance(doc, Mapping) or doc.get("url") != url:
                    continue
                if _continuation_has_source_read({"result_kind": "browser_rendered_text", "page_url": url,
                        "text": doc.get("text"), "observation_readiness": {"verified": True},
                        "session_id": output.get("session_id")}, session_id, continuation):
                    return True
            items = [item for item in output.get("items") or ()
                     if isinstance(item, Mapping) and item.get("source_page_url") == url]
            if _continuation_has_source_read({"result_kind": "browser_item_collection", "page": {"url": url},
                    "items": items, "coverage": page.get("coverage"), "observation_readiness": {"verified": True},
                    "session_id": output.get("session_id")}, session_id, continuation):
                return True
        return False
    if continuation.get('source_readiness_required') is True:
        readiness = output.get('observation_readiness')
        if (kind not in {'browser_rendered_text', 'browser_item_collection'}
                or not isinstance(readiness, Mapping) or readiness.get('verified') is not True):
            return False
    if kind == 'browser_rendered_text':
        url, text = output.get('page_url'), output.get('text')
        if not isinstance(text, str) or not text.strip():
            return False
    elif kind == 'browser_item_collection':
        items, coverage, page = output.get('items'), output.get('coverage'), output.get('page')
        if not isinstance(items, list) or not items or not isinstance(coverage, Mapping) or coverage.get('scope_found') is not True:
            return False
        url = page.get('url') if isinstance(page, Mapping) else None
    else:
        assertion = output.get('page_state_assertion')
        if not isinstance(assertion, Mapping) or assertion.get('verified') is not True:
            return False
        result = assertion.get('result')
        url = result.get('url') if isinstance(result, Mapping) else None
    if not isinstance(url, str):
        return False

    from urllib.parse import urlsplit
    try:
        observed = urlsplit(url)
        source = urlsplit(str(continuation.get('source_url') or ''))
    except ValueError:
        return False
    if observed.scheme not in {'http', 'https'} or not observed.hostname:
        return False
    return ((continuation.get('kind') != 'alternate_tool' and not continuation.get('same_origin_required'))
        or not source.hostname
        or (observed.scheme, observed.netloc) == (source.scheme, source.netloc))
