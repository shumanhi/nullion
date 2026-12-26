"""Auxiliary provider replies for execution-focused controller fixtures.

These tests script the external model, not Nullion's review or executor. Their
single-outcome fixture claims are still checked by the real runtime grounding
checks. Tests of review decisions supply their own explicit provider responses.
"""
import json
import re


def is_tool_scope_request(kwargs):
    """Identify the scope packet without depending on an output-token budget."""
    if kwargs.get('tools'):
        return False
    try:
        packet = json.loads(kwargs['messages'][0]['content'][0]['text'])
    except (KeyError, IndexError, TypeError, ValueError):
        return False
    return (isinstance(packet, dict) and packet.get('surface') == 'ordinary_chat'
            and isinstance(packet.get('user_turn'), str)
            and isinstance(packet.get('registered_special_tool_names'), list)
            and isinstance(packet.get('available_special_tool_scopes'), list))


def scope_request_if_hidden(kwargs, capability, *names):
    """Select tools the first chat menu lists by name only, as a real model must."""
    offered = {tool['name']: tool for tool in kwargs.get('tools') or ()}
    if set(names) <= offered.keys():
        return None
    scope = offered['request_tool_scope']['input_schema']['properties']
    assert set(names) <= set(scope['tool_names']['items']['enum'])
    return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'select-' + names[0],
        'name': 'request_tool_scope', 'input': {'capabilities': [capability], 'tool_names': list(names),
            'required_tool_names': list(names), 'artifact_extensions': []}}]}


def turn_relationship_reply(kwargs, relationship, **choice):
    """Answer the app's question about whether a message belongs to an earlier request."""
    if not any(tool['name'] == 'SelectTurnRelationship' for tool in kwargs.get('tools') or ()):
        return None
    if relationship == 'follow_up':
        choice = {'effect': 'continue', 'target_index': 0, 'target_is_explicit': True, **choice}
    return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'turn-relationship',
        'name': 'SelectTurnRelationship', 'input': {'relationship': relationship, 'confidence': 1.0, **choice}}]}


def fixture_action_acknowledgement(kwargs):
    """Script the fixture producer's confirmation from accepted tool receipts."""
    summaries = []
    for message in reversed(kwargs.get('messages', [])):
        content = message.get('content', [])
        if not isinstance(content, list):
            continue
        for block in content:
            if not isinstance(block, dict) or block.get('type') != 'tool_result':
                continue
            for row in block.get('content', []):
                if row.get('type') != 'text':
                    continue
                try:
                    result, _ = json.JSONDecoder().raw_decode(row['text'])
                except (ValueError, KeyError, TypeError):
                    continue
                output = result.get('output') or {}
                receipt = output.get('action_receipt') or {}
                if result.get('status') == 'completed' and receipt.get('type') == 'action_receipt':
                    summary = receipt.get('summary')
                    if isinstance(summary, str) and summary not in summaries:
                        summaries.append(summary)
    return '\n\n'.join(reversed(summaries))


def workflow_provider_reply(kwargs, *, completion=True, reasoned=False, action=False):
    system = str(kwargs.get('system') or '')
    def reply(value):
        return {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': json.dumps(value)}]}
    from nullion.builder_reflector import _REFLECTION_SYSTEM_PROMPT
    messages = kwargs.get('messages') or []
    blocks = messages[0].get('content') if messages and messages[0].get('role') == 'system' else None
    if (isinstance(blocks, list) and len(blocks) == 1 and isinstance(blocks[0], dict)
            and blocks[0].get('type') == 'text' and str(blocks[0].get('text')).startswith(_REFLECTION_SYSTEM_PROMPT)):
        # Background skill induction shares the provider, but is not a turn of
        # the scripted foreground producer. Keep it on its own exact protocol.
        return reply({'should_propose':False})
    if 'Workflow action preflight.' in system:
        return reply({'decision': 'proceed', 'issues': []})
    if not completion:
        return None
    if 'material-requirements planner' in system:
        packet = json.loads(kwargs['messages'][0]['content'][0]['text'])
        tools = [row['name'] for row in packet['completed_current_turn_tools']]
        extensions = list(dict.fromkeys(re.findall(r'\.(?:pdf|docx|pptx|xlsx|csv|tsv|html|zip)\b', packet['original_request'], re.I)))
        coverage = {'search_coverage': {'scope': 'find_any', 'constraints': [], 'restricted_source_ids': []}} if packet.get('discovered_sources') else {}
        return reply({**coverage, 'all_material_requirements_enumerated': True,
            'requested_artifact_extensions': extensions,
            'material_requirements': [{'requirement': packet['original_request'] + (' (' + ext + ')' if ext else ''),
                'requirement_kind': 'deliverable' if ext else 'reasoned_answer' if reasoned else 'action' if action else 'other',
                'evidence_subject_id': ext or 'fixture-outcome', 'eligible_evidence_tool_names': [] if reasoned and not ext else tools}
                for ext in extensions or ['']]})
    if 'semantic completion reviewer' in system:
        packet = json.loads(kwargs['messages'][0]['content'][0]['text'])
        evidence = packet['tool_evidence']
        def record_output(record):
            value = record.get('output')
            return value if isinstance(value, dict) else {}
        coverage = []
        for row in packet['material_requirement_contract']:
            eligible = [record for record in evidence if record['status'] == 'completed'
                        and record['tool_name'] in row['eligible_evidence_tool_names']]
            if row['requirement_kind'] == 'deliverable':
                bound = [record for record in evidence if record['status'] == 'completed'
                    and record_output(record).get('artifact_record_binding')
                    and str(record_output(record).get('artifact_path') or '').lower().endswith(row['evidence_subject_id'])]
                if bound:
                    eligible = bound
            if row['requirement_kind'] != 'deliverable':
                parents = [record for record in eligible if not record_output(record).get('source_record_binding')
                    and not record_output(record).get('artifact_record_binding')]
                if parents: eligible = parents
            if row['requirement_kind'] == 'reasoned_answer': eligible = []
            coverage.append({'requirement_id': row['requirement_id'], 'satisfied': bool(eligible) or row['requirement_kind'] == 'reasoned_answer',
                'draft_covered': True, 'evidence_invocation_ids': [record['invocation_id'] for record in eligible[-1:]]})
        search = {}
        context = packet.get('search_coverage_context')
        if context:
            # Execution fixtures return a positive finding. Dedicated coverage
            # contracts below independently script incomplete/negative searches.
            positive = [r['invocation_id'] for r in packet['citable_evidence']]
            search = {'search_coverage': {'conclusion': 'positive', 'coverage_sufficient': True, 'scope_matches_request': True,
                'discovery_evidence_invocation_ids': context.get('discovery_invocation_ids', []), 'match_evidence_invocation_ids': positive[-1:], 'constraints': [],
                'candidates': [{'candidate_id': r['candidate_id'], 'disposition': 'pending',
                    'reason': 'The fixture already found its requested positive result.',
                    'evidence_invocation_ids': []} for r in context['candidates']]}}
        return reply({**search, 'disposition': 'complete', 'unresolved_requirements': [], 'retry_tool_names': [],
            'all_material_requirements_enumerated': True, 'material_requirements': coverage})
    return None


def group_provider_reply(kwargs, raw_response):
    """Adapt an execution fixture's answer to the combined-review protocol."""
    if 'You are summarizing the results' not in str(kwargs.get('system') or ''):
        return None
    packet = json.loads(kwargs['messages'][0]['content'][0]['text'])
    answer = ''.join(row.get('text', '') for row in raw_response.get('content', ()) if row.get('type') == 'text')
    return {'content': [{'type': 'text', 'text': json.dumps({'status': 'complete', 'answer': answer,
        'evaluated_task_ids': [row['task_id'] for row in packet['task_results']], 'missing_outcomes': []})}]}


def fixture_source_plan(packet, *, scope='find_any'):
    """Explicit source scope for a scripted external provider fixture."""
    ledger = packet.get('discovered_sources')
    if not ledger:
        return {}
    return {'search_coverage': {'scope': scope, 'constraints': [],
        'restricted_source_ids': [r['candidate_id'] for r in ledger['candidates']]
            if scope == 'restricted' else []}}


def fixture_source_assessment(packet, *, conclusion='positive', sufficient=True):
    context = packet.get('search_coverage_context')
    if not context:
        return {}
    refs = [r['invocation_id'] for r in packet['citable_evidence']]
    return {'search_coverage': {'conclusion': conclusion, 'coverage_sufficient': sufficient,
        'scope_matches_request': True, 'match_evidence_invocation_ids': refs[-1:]
            if conclusion == 'positive' or context['plan']['scope'] == 'evidence_summary' else [],
        'discovery_evidence_invocation_ids': context.get('discovery_invocation_ids', []),
        'constraints': [{'constraint_id': row['constraint_id'], 'verified': sufficient, 'evidence_invocation_ids': refs[-1:]}
            for row in context['constraint_definitions']],
        'candidates': [{'candidate_id': r['candidate_id'],
            'disposition': 'checked' if r['observation_invocation_ids'] else 'pending',
            'reason': 'The scripted fixture observed this source.' if r['observation_invocation_ids'] else 'Not observed.',
            'evidence_invocation_ids': r['observation_invocation_ids'] or r['discovery_invocation_ids']}
            for r in context['candidates']]}}


def displayed_receipt(options, invocation_id, *, documents=False):
    """Read IDs from the actual provider request, including compact research turns."""
    for message in reversed(options['messages']):
        for block in message['content']:
            if not isinstance(block, dict):
                continue
            text = block.get('text', '')
            if documents and text.startswith('Retained native document evidence'):
                for view in json.loads(text.splitlines()[-2]):
                    if view.get('invocation_id') == invocation_id and view.get('documents'):
                        return view
            if block.get('type') == 'tool_result' and isinstance(block.get('content'), list):
                raw = block['content'][0].get('text', '')
                if raw.startswith('{'):
                    payload, _ = json.JSONDecoder().raw_decode(raw)
                    if payload.get('invocation_id') == invocation_id:
                        return payload['output'] if documents else payload
    raise AssertionError('Expected a displayed receipt')


def displayed_documents(options, invocation_id):
    return displayed_receipt(options, invocation_id, documents=True)['documents']


def capture_proof(doc, value, *, row=None):
    window = next(w for w in doc['text_windows'] if (row or value) in w['value'])
    if refs := window.get('row_refs_by_line'):
        line = next((n for n in refs if (row or value) in window['value'].splitlines()[int(n) - 1]), None)
        if line:
            return {'evidence_ref': refs[line], 'quote': value}
    if row and window['value'].count(value) > 1:
        raise AssertionError('Repeated values need the selected row reference')
    return {'evidence_ref': window['evidence_ref'], 'quote': value}


def shown_pages(options):
    """The numbered pages that the writer of a list received: page id to its text."""
    import re

    text = '\n'.join(block['text'] for message in options['messages'] for block in message['content']
                     if isinstance(block, dict) and block.get('text', '').startswith('Pages already read.'))
    parts = re.split(r'^=== PAGE (P\d+)$', text, flags=re.M)
    return dict(zip(parts[1::2], parts[2::2]))


def quoted_item(options, outcome, name, **facts):
    """One submitted item. A fact is its quote, or a quote with more keys of the form."""
    # Only the last look at each address counts.
    pages = {text.split('\n', 2)[1]: (key, text) for key, text in shown_pages(options).items()}
    pages, rows = dict(pages.values()), []
    for field, fact in facts.items():
        fact = {'quote': fact} if isinstance(fact, str) else fact
        page = next(key for key, text in reversed(pages.items()) if fact['quote'] in text)
        rows.append({'field': field, 'text': fact['quote'], 'page': page, **fact})
    return {'outcome': outcome, 'name': name, 'facts': rows,
            'links': [{'link': row} for row in dict.fromkeys(row['page'] for row in rows)][:1]}
