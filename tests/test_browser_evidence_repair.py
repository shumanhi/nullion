"""Captured text must survive model formatting without accepting inventions."""
import asyncio
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_use_adapter import BrowserReport, PageEvidence


def captured(text, url='https://results.example/compare', title='結果'):
    async def read():
        return {'url': url, 'text': text}
    evidence = PageEvidence('different-workspace', BrowserPolicy(), text_capture=read)
    asyncio.run(evidence.capture(SimpleNamespace(url=url, title=title, dom_state=None, screenshot=None)))
    return evidence


def mark(evidence, rows, kind=2, page=0):
    """Mark rows of the page, as the capture does. Each one is given by its text or its place."""
    text, found, at = evidence.pages[page]['visible_text'], [], 0
    for row in rows:
        start = text.index(row, at) if isinstance(row, str) else row[0]
        at = start + len(row) if isinstance(row, str) else row[1]
        found.append((start, at, 1, kind))
    evidence.pages[page]['marks'] = found
    return evidence


def report(observation, **kwargs):
    return BrowserReport(goal_status=kwargs.pop('goal_status', 'answered'), next_action='report',
        observations=[observation], **kwargs)


@pytest.mark.parametrize('label', ['詳細', 'Detalles', 'التفاصيل'])
def test_multiline_record_can_be_selected_without_regenerating_a_quote(label):
    text = 'Results\nA42\nRegional\nDEPARTS\n10:45\np\nARRIVES\n1:02\np\n2h 17m\nCoach\nfrom\n$\n73'
    evidence = captured(text)
    old = {'label': label, 'value': '$73', 'quote': 'Regional A42 departs 10:45 PM, Coach $73'}
    assert evidence.retain(report(old)) == 0
    assert evidence.last_rejections[0]['reason'] == 'quote_not_captured'
    selection = {'label': label, 'text_selection': {'source_id': 0, 'start_line': 1, 'end_line': 13}}
    assert evidence.retain(report(selection)) == 1
    assert evidence.observations[0]['value'] == '\n'.join(text.splitlines()[1:])
    result = evidence.result(error=None, elapsed=1, steps=2, done=True)
    assert result['report_status'] == 'completed'
    assert result['rejection_counts'] == {'quote_not_captured': 1}
    assert result['validation_errors'] == []


@pytest.mark.parametrize('change,reason', [
    ({'value': '$9'}, 'value_not_in_cited_text'),
    ({'control_index': 0}, 'conflicting_evidence_references'),
    ({'source_url': 'https://other.example/'}, 'source_not_captured'),
    ({'text_selection': {'source_id': 0, 'start_line': 2, 'end_line': 1}}, 'invalid_text_selection'),
    ({'text_selection': {'source_id': 0, 'start_line': 0, 'end_line': 100}}, 'invalid_text_selection'),
    ({'text_selection': {'source_id': 100, 'start_line': 0, 'end_line': 1}}, 'source_not_captured'),
])
def test_references_do_not_weaken_evidence_validation(change, reason):
    evidence = captured('Item\n$73\nIn stock')
    observation = {'label': '候補', 'text_selection': {'source_id': 0, 'start_line': 0, 'end_line': 2}, **change}
    assert evidence.retain(report(observation)) == 0
    assert evidence.last_rejections[0]['reason'] == reason
    assert not evidence.observations


@pytest.mark.parametrize('extra', [{'quote': 'invented'}, {'source_id': 1}])
def test_page_lines_supply_the_evidence_whatever_else_the_report_repeats(extra):
    evidence = captured('Item\n$73\nIn stock')
    assert evidence.retain(report({'label': '候補', 'value': '$73', 'text_selection': {
        'source_id': 0, 'start_line': 0, 'end_line': 1}, **extra})) == 1
    assert evidence.observations[0]['quote'] == 'Item\n$73' and not evidence.last_rejections


def test_page_read_paginates_immutable_capture_without_losing_late_results():
    evidence = captured('\n'.join(str(i) for i in range(900)))
    first = evidence.page_state()
    cut = first['next_start_line']
    assert 300 < cut < 700
    second = evidence.page_state(source_id=0, start_line=cut)
    assert second['text_lines'][0] == {'index': cut, 'text': str(cut)}
    assert evidence.retain(report({'label': '比較', 'text_selection': {
        'source_id': 0, 'start_line': 898, 'end_line': 899}})) == 1
    assert evidence.observations[0]['value'] == '898\n899'
    assert evidence.page_state(source_id=900)['status'] == 'source_not_captured'


def test_later_blocker_does_not_discard_accepted_findings():
    evidence = captured('候補 A\n€84')
    assert evidence.retain(report({'label': '候補', 'value': '€84', 'quote': '候補 A\n€84'})) == 1
    evidence.retain(BrowserReport(goal_status='blocked', next_action='report',
        unknowns=['復路'], blocker='Source rejected the next lookup'))
    result = evidence.result(error=None, elapsed=1, steps=3, done=True)
    assert result['report_status'] == 'partial'
    assert result['observations'][0]['value'] == '€84'
    assert result['unknowns'] == ['復路']


@pytest.mark.parametrize('text', ['', 'x' * 2001])
def test_empty_and_oversized_selection_is_rejected(text):
    evidence = captured(text)
    assert evidence.retain(report({'label': '候補', 'text_selection': {
        'source_id': 0, 'start_line': 0, 'end_line': 0}})) == 0


def test_large_line_does_not_make_page_read_pagination_loop():
    evidence = captured('x' * 15000 + '\nResult\n€73')
    first = evidence.page_state()
    assert first['text_lines'][0]['truncated'] is True
    assert first['next_start_line'] == 1
    assert evidence.page_state(source_id=0, start_line=1)['text_lines'][0]['text'] == 'Result'


def test_compaction_preserves_diagnostics_without_dropping_facts_or_publishing_errors():
    from nullion.source_observation_contract import compact_source_observations, source_answer_context
    from nullion.tools import ToolResult
    evidence = captured('Option A\n€73')
    assert evidence.retain(report({'label': '料金', 'value': '€73', 'quote': '€73'})) == 1
    evidence.retain(report({'label': '料金', 'value': '€9', 'quote': 'unsupported'}))
    result = evidence.result(error=None, elapsed=1, steps=2, done=True)
    compact = compact_source_observations(result)
    assert compact['observations'][0]['value'] == '€73'
    assert compact['validation_errors'][0]['reason'] == 'quote_not_captured'
    context = source_answer_context([ToolResult('one', 'browser_run_task', 'completed', compact)])
    assert 'quote_not_captured' not in str(context)


@pytest.mark.parametrize('rewrite', ['22 copies', '22 ejemplares', '22冊'])
def test_only_the_name_of_an_item_can_be_replaced_by_the_page_text(rewrite):
    quote = '在庫あり (22 available)'
    evidence = captured(quote)
    assert evidence.retain(report({'label': '在庫', 'value': rewrite, 'quote': quote})) == 0
    assert evidence.rejection_counts == {'value_not_in_cited_text': 1}
    assert evidence.retain(report({'label': '在庫', 'value': rewrite, 'quote': quote, 'semantic_role': 'entity'})) == 1
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert result['observations'][0]['value'] == result['observations'][0]['quote'] == quote
    assert result['evidence_value_repair_count'] == 1
    assert result['validation_errors'] == []
    from nullion.source_observation_contract import compact_source_observations
    assert compact_source_observations(result)['evidence_value_repair_count'] == 1






def field_records():
    from nullion.tools import ToolResult
    return [ToolResult('capture', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations', 'report_status': 'completed', 'observations': [
            {'label': str(i), 'value': value, 'quote': value, 'source_url': 'https://results.example/',
             'captured_at': 1.0} for i, value in enumerate(['候補 A', '€73', '在庫 22'])], 'unknowns': []})]


def grouped_presentation(results):
    from nullion.source_observation_contract import source_answer_context
    rows = source_answer_context(results)['evidence']
    fields = [row['excerpts'][0]['id'] for row in rows[1:]]
    return {'intro': '', 'points': [{'evidence_ids': [row['id'] for row in rows],
        'title_ids': [rows[0]['excerpts'][0]['id']], 'detail_ids': fields,
        'detail_groups': [[identity] for identity in fields], 'relevance': 'Same captured candidate'}], 'limitation_ids': []}


def test_separate_fields_from_one_capture_form_one_readable_candidate():
    from nullion.source_observation_contract import render_source_answer
    results = field_records()
    text = render_source_answer(results, grouped_presentation(results))
    assert text.count('- **') == 1
    assert '**候補 A** — €73 · 在庫 22' in text


@pytest.mark.parametrize('change', ['time', 'source', 'absent_capture'])
def test_distinct_or_missing_captures_cannot_be_combined(change):
    from nullion.source_observation_contract import render_source_answer
    results = field_records(); row = results[0].output['observations'][2]
    if change == 'time': row['captured_at'] = 2.0
    elif change == 'source': row['source_url'] = 'https://different.example/'
    else: row.pop('captured_at')
    with pytest.raises(ValueError, match='captured source'):
        render_source_answer(results, grouped_presentation(results))


def test_deduplication_cannot_move_an_excerpt_between_capture_contexts():
    from nullion.source_observation_contract import render_source_answer, source_answer_context
    results = field_records(); rows = results[0].output['observations']
    rows[1].update(value='73', quote='Price\n73')
    rows[2].update(value='73', quote='Stock\n73', captured_at=2.0)
    context = source_answer_context(results); item = context['evidence'][1]
    available = {row['text']: row['id'] for row in item['excerpts']}
    point = {'evidence_ids': [row['id'] for row in context['evidence']],
        'title_ids': [context['evidence'][0]['excerpts'][0]['id']],
        'detail_ids': [available['Stock'], available['73']],
        'detail_groups': [[available['Stock'], available['73']]], 'relevance': 'A selected field'}
    with pytest.raises(ValueError, match='same capture'):
        render_source_answer(results, {'intro': '', 'points': [point], 'limitation_ids': []})




@pytest.mark.parametrize('groups', [True, False])
def test_grouping_is_order_independent_when_candidates_share_a_price(groups):
    from nullion.source_observation_contract import render_source_answer, source_answer_context
    results = field_records(); rows = results[0].output['observations']
    rows.extend([{**rows[0], 'value': '候補 B', 'quote': '候補 B', 'captured_at': 2.0},
                 {**rows[1], 'captured_at': 2.0}])
    context = source_answer_context(results)
    title_a, price, _, title_b = context['evidence']
    price_id = price['excerpts'][0]['id']
    points = [{'evidence_ids': [price['id'], title['id']],
        'title_ids': [title['excerpts'][0]['id']], 'detail_ids': [price_id],
        'detail_groups': [[price_id]], 'relevance': 'A candidate from its own capture'} for title in [title_a, title_b]]
    if not groups:
        for point in points: point.pop('detail_groups')
    text = render_source_answer(results, {'intro': '', 'points': points, 'limitation_ids': []})
    assert '**候補 A**' in text and '**候補 B**' in text
    assert text.count('€73') == 2




def test_browser_step_keeps_parent_constraints_without_restarting_other_steps():
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask, _browser_task_objective
    task = BrowserTask(task='Read only candidate B', user_objective='Compare A and B under the same constraints', url='https://results.example/b')
    objective = _browser_task_objective(task)
    assert task.task in objective and task.user_objective in objective
    assert 'Execute only the current structured browser step' in objective
    assert 'parent owns and reviews the combined full request' in objective




def test_completion_review_receives_quoted_facts_instead_of_capture_paths():
    import json
    import nullion.agent_turn.context as turn_context
    results = field_records()
    output = results[0].output
    output.update(artifact_paths=['/internal/source-capture.png'], artifact_descriptors=[{
        'path': '/internal/source-capture.png', 'role': 'source'}], execution_audit={
            'version': 1, 'complete': True, 'read_only_actions_only': True,
            'downloaded_file_count': 0, 'deliverable_file_count': 0, 'captures_are_internal': True})
    projected = json.loads(turn_context._compact_tool_evidence_for_repair(results, limit=2200))[0]['output']
    assert isinstance(projected, dict)
    assert [row['value'] for row in projected['observations']] == ['候補 A', '€73', '在庫 22']
    assert projected['execution_audit']['read_only_actions_only'] is True
    assert projected['execution_audit']['deliverable_file_count'] == 0
    assert '/internal/' not in str(projected)


@pytest.mark.parametrize('action,complete,read_only', [('read_page_state', True, True), ('click', True, False), ('read_page_state', False, False)])
def test_runtime_execution_audit_does_not_claim_unobserved_safety(action, complete, read_only):
    from tests.browser_sdk_comparison import _browser_execution_audit
    class Action:
        def model_dump(self, **kwargs): return {action: {}}
    agent = SimpleNamespace(history=SimpleNamespace(history=[SimpleNamespace(model_output=SimpleNamespace(action=[Action()]))]))
    evidence = captured('候補 A\n€73')
    audit = _browser_execution_audit(agent, evidence, complete=complete, download_count=1)
    assert audit['read_only_actions_only'] is read_only
    assert audit['downloaded_file_count'] == 1
    assert audit['captures_are_internal'] is True
    from pydantic import ValidationError
    with pytest.raises(ValidationError):
        BrowserReport(goal_status='answered', next_action='report', execution_audit=audit)


def test_main_document_coverage_is_runtime_owned_and_survives_compaction():
    from pydantic import ValidationError
    from nullion.source_observation_contract import compact_source_observations, source_answer_context
    from nullion.tools import ToolResult
    evidence = captured('候補 A\n€73\nIn stock')
    evidence.retain(report({'label': 'Complete page', 'value': '候補 A', 'quote': '候補 A\n€73\nIn stock'}))
    evidence.retain(report({'label': 'Price', 'value': '€73', 'quote': '€73'}))
    assert [row.get('covers_main_document', False) for row in evidence.observations] == [True, False]
    with pytest.raises(ValidationError):
        report({'label': 'Forged', 'value': '€73', 'quote': '€73', 'covers_main_document': True})
    output = evidence.result(error=None, elapsed=1, steps=1, done=True)
    compact = compact_source_observations({'result_kind': 'source_observations', **output})
    rows = source_answer_context([ToolResult('capture', 'browser_run_task', 'completed', compact)])['evidence']
    assert rows[0]['whole_document_capture_ids'][0]
    assert rows[1]['whole_document_capture_ids'] == [[]]




@pytest.mark.parametrize(('ids', 'constraint'), [(['missing'], 'enum'), (['e0.0', 'e0.0'], 'uniqueItems')])
def test_interpreted_intro_rejects_invalid_binding(ids, constraint):
    from test_source_failure_preservation import source_state
    from nullion.source_observation_contract import render_source_answer
    state = source_state(); presentation = {**state['fixture_presentation'], 'intro_evidence_ids': ids}
    with pytest.raises(ValueError, match=rf"intro_evidence_ids.*\({constraint}\)"):
        render_source_answer(state['tool_results'], presentation)


def test_repeated_title_keeps_capture_owners_without_losing_complete_quote():
    from nullion.source_observation_contract import compact_source_observations, source_answer_context
    from nullion.tools import ToolResult
    evidence = captured('候補 A\n€73')
    evidence.retain(report({'label': 'Title', 'value': '候補 A', 'quote': '候補 A', 'source_id': 0}))
    async def later(): return {'url': 'https://results.example/compare', 'text': '候補 A\n€84'}
    evidence.text_capture = later
    asyncio.run(evidence.capture(SimpleNamespace(url='https://results.example/compare', title='結果', dom_state=None, screenshot=None)))
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': 'Title', 'value': '候補 A', 'quote': '候補 A', 'source_id': 1},
        {'label': 'Title', 'value': '候補 A', 'quote': '候補 A\n€84', 'source_id': 1}]))
    assert [item['source_id'] for item in evidence.observations] == [0, 1, 1]
    compact = compact_source_observations({'result_kind': 'source_observations', **evidence.result(error=None, elapsed=1, steps=2, done=True)})
    row = source_answer_context([ToolResult('capture', 'browser_run_task', 'completed', compact)])['evidence'][0]
    first, second = row['capture_ids']
    assert first != second and row['quotes'] == ['候補 A', '候補 A\n€84']
    assert row['quote_capture_ids'] == [[first, second], [second]]
    assert row['whole_document_capture_ids'] == [[], [second]]


def test_short_fact_keeps_complete_document_context_without_claiming_its_quote_is_complete():
    from nullion.source_observation_contract import compact_source_observations, source_answer_context
    from nullion.tools import ToolResult
    evidence = captured('候補 A\n€73\nIn stock\nFooter')
    evidence.retain(report({'label': 'Price', 'value': '€73', 'quote': '€73'}))
    output = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert not output['observations'][0].get('covers_main_document')
    compact = compact_source_observations(output)
    again = compact_source_observations(compact)
    context = source_answer_context([ToolResult('capture', 'browser_run_task', 'completed', again)])
    cid = context['evidence'][0]['capture_ids'][0]
    assert context['capture_documents'][cid] == '候補 A\n€73\nIn stock\nFooter'
    assert context['evidence'][0]['whole_document_capture_ids'] == [[]]


@pytest.mark.parametrize('budget', [900, 1800])
def test_optional_document_never_displaces_facts_or_becomes_clipped_proof(budget):
    from nullion.source_observation_contract import compact_source_observations
    evidence = captured('候補 A\n€73\n' + 'x' * 3000)
    evidence.retain(report({'label': 'Price', 'value': '€73', 'quote': '€73'}))
    output = compact_source_observations(evidence.result(error=None, elapsed=1, steps=1, done=True), max_chars=budget)
    assert output['observations'], output
    assert output['observations'][0]['value'] == '€73'
    assert output['report_status'] == 'completed'
    assert 'main_document_text' not in output['sources'][0]
    import json
    assert len(json.dumps(output,ensure_ascii=False)) <= budget


def test_superseded_fact_capture_stays_available_for_explicit_image_delivery(tmp_path, monkeypatch):
    import base64, io
    from pathlib import Path
    from PIL import Image
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    evidence = captured('Item\n€73')
    for color in ['red', 'blue']:
        buffer = io.BytesIO(); Image.new('RGB', (10, 10), color).save(buffer, format='PNG')
        state = SimpleNamespace(url='https://results.example/compare', title='結果', dom_state=None,
            screenshot=base64.b64encode(buffer.getvalue()).decode())
        asyncio.run(evidence.capture(state))
        evidence.retain(report({'label': 'Price', 'value': '€73', 'quote': '€73'}))
    assert [item['source_id'] for item in evidence.observations] == [1, 2]
    result = evidence.result(error=None, elapsed=1, steps=2, done=True)
    assert len(result['artifact_paths']) == 2
    assert [item['evidence_path'] for item in result['observations']] == result['artifact_paths']
    assert all(Path(path).read_bytes().startswith(b'\x89PNG') for path in result['artifact_paths'])
    assert all(row['role'] == 'source' for row in result['artifact_descriptors'])


def test_labels_and_value_selections_do_not_duplicate_the_same_captured_quote():
    evidence = captured('Item\nIn stock (22 available)')
    evidence.retain(report({'label': '在庫', 'value': 'In stock (22 available)', 'quote': 'In stock (22 available)'}))
    evidence.retain(report({'label': 'Exact count', 'value': '22', 'quote': 'In stock (22 available)'}))
    assert len(evidence.observations) == 1
    assert evidence.observations[0]['value'] == 'In stock (22 available)'


def bound_comparison(shared_price=False):
    from nullion.tools import ToolResult
    from nullion.source_observation_contract import source_answer_context, source_answer_review_records
    price_b = '€73' if shared_price else '€84'
    evidence = captured('候補 A\n€73\n候補 B\n'+price_b)
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '一', 'value': '候補 A', 'quote': '候補 A\n€73'},
        {'label': '二', 'value': '候補 B', 'quote': '候補 B\n'+price_b}]))
    output = evidence.result(error=None, elapsed=1, steps=1, done=True)
    result = ToolResult('one-real-browser-call', 'browser_run_task', 'completed', output)
    context = source_answer_context([result])
    presentation = {'intro': '', 'points': [{'evidence_ids': [r['id']],
        'detail_ids': [r['excerpts'][1]['id']], 'relevance': 'A captured comparison item'} for r in context['evidence']], 'limitation_ids': []}
    bound, fingerprints, fully_bound = source_answer_review_records([result], presentation)
    assert fully_bound == {result.invocation_id}
    return result, presentation, bound, fingerprints


def test_record_binding_rejects_unvalidated_or_unprovenanced_selections():
    from nullion.source_observation_contract import source_answer_review_records
    parent, presentation, _, _ = bound_comparison()
    presentation['points'][0]['detail_ids'] = ['invented']
    assert source_answer_review_records([parent], presentation) == ([], {}, set())
    _, presentation, _, _ = bound_comparison()
    for row in parent.output['observations']: row.pop('captured_at', None)
    assert source_answer_review_records([parent], presentation) == ([], {}, set())


def test_one_complete_page_quote_can_supply_multiple_literal_entity_records():
    from nullion.tools import ToolResult
    from nullion.source_observation_contract import source_answer_context, source_answer_review_records, render_source_answer
    page = '候補 A\n€73\n候補 B\n€84'
    evidence = captured(page);evidence.retain(report({'label': 'Page', 'value': '候補 A', 'quote': page}))
    parent = ToolResult('one-page-one-call', 'browser_run_task', 'completed', evidence.result(error=None, elapsed=1, steps=1, done=True))
    row = source_answer_context([parent])['evidence'][0];ids={e['text']:e['id'] for e in row['excerpts']}
    presentation={'intro':'','points':[{'evidence_ids':[row['id']], 'title_ids':[ids[name]], 'detail_ids':[ids[price]],
        'detail_groups':[[ids[price]]], 'relevance':'A requested item'} for name,price in [('候補 A','€73'),('候補 B','€84')]],'limitation_ids':[]}
    text=render_source_answer([parent],presentation)
    assert '**候補 A**' in text and '**候補 B**' in text
    records,fingerprints,covered=source_answer_review_records([parent],presentation)
    assert len(records)==2 and len(set(fingerprints.values()))==2 and covered=={parent.invocation_id}


def test_review_shares_complete_documents_without_losing_unselected_evidence_or_mutating_history():
    import copy,json
    from nullion.source_observation_contract import source_review_documents
    import nullion.agent_turn.context as turn_context
    parent, _, records, _ = bound_comparison()
    before = copy.deepcopy(parent.output)
    projected, documents = source_review_documents([*records, parent])
    assert parent.output == before
    assert len(documents) == 1
    document = next(iter(documents.values()))
    assert document['text'] == '候補 A\n€73\n候補 B\n€84'
    assert len(projected) == 3 and projected[-1].invocation_id == parent.invocation_id
    evidence = json.loads(turn_context._compact_tool_evidence_for_repair(projected, limit=5000))
    assert all(row['output']['sources'][0]['source_document_id'] in documents for row in evidence)
    assert all('main_document_text' not in row['output']['sources'][0] for row in evidence)
    omitted, none = source_review_documents([*records, parent], max_chars=1)
    assert none == {} and omitted[0].output['sources'][0]['main_document_text'] == document['text']
    assert parent.output == before


def test_empty_intro_does_not_require_introductory_claim_evidence():
    from test_source_failure_preservation import source_state
    from nullion.source_observation_contract import render_source_answer
    state=source_state();presentation={**state['fixture_presentation'],
        'intro':'','intro_evidence_ids':[]}
    assert render_source_answer(state['tool_results'],presentation).strip()


@pytest.mark.parametrize('offset', [0, 17, 99, 104, 210])
def test_control_indexes_are_explicit_immutable_capture_references(offset):
    evidence=captured('対象の設定')
    controls=[{'tag':'BUTTON','text':f'選択 {i}','label':f'選択 {i}','value':None} for i in range(211)]
    evidence.pages[0]['controls']=controls
    shown = []
    while len(shown) < len(controls):
        page = evidence.page_state(source_id=0, start_control=len(shown))
        assert page['controls']
        shown.extend(page['controls'])
        next_index = len(shown) if len(shown) < len(controls) else None
        assert page.get('next_control_index') == next_index
    assert [c['control_index'] for c in shown] == list(range(len(controls)))
    control = shown[offset]
    assert control['control_index']==offset
    assert all('control_index' not in row for row in controls), 'Display metadata must not mutate stored control proof'
    assert evidence.retain(report({'label':'設定','source_id':0,'control_index':control['control_index'],
        'quote':control['label'],'value':control['label']}))==1
    assert evidence.observations[-1]['control_state']==controls[offset]


@pytest.mark.parametrize('role,prop,position,kept', [
    ('interface_control', 'label', 1, True), ('interface_control', 'text', 1, True),
    # An applied setting, a result and a report with no other fact still need a correction.
    ('interface_control', 'value', 1, False), ('attribute', 'label', 1, False), ('interface_control', 'label', 0, False),
])
def test_unmatched_button_name_does_not_send_back_a_finished_report(role, prop, position, kept):
    evidence = captured('Sala\n18:00\n二名')
    fact = {'label': '空席', 'semantic_role': 'entity', 'text_selection': {'source_id': 0, 'start_line': 0, 'end_line': 2}}
    button = {'label': '予約', 'semantic_role': role, 'source_id': 0, 'control_index': 40, 'control_property': prop}
    out = evidence.retain(BrowserReport(goal_status='answered', next_action='report',
                                        observations=[fact, button] if position else [button]))
    assert out == position and all(row['label'] == '空席' for row in evidence.observations)
    assert bool(evidence.last_rejections) != kept
    assert evidence.rejection_counts == {'control_property_not_captured': 1}


@pytest.mark.parametrize('stalled,moved,offered', [(False, False, True), (True, True, True), (True, False, False)])
def test_control_without_effect_is_not_offered_again_on_the_same_page(stalled, moved, offered):
    from nullion.plugins.browser_plugin.adaptive_browser import _remaining_interaction

    evidence = captured('エラー')
    evidence.pending_controls = [{'source_id': 0, 'control_index': 25}]
    before = {'text': 'エラー', 'actions': []}
    after = {'text': '便' if moved else 'エラー', 'actions': []}
    remaining = _remaining_interaction(evidence, after, before, stalled=stalled)
    assert bool(remaining) == offered
    assert _remaining_interaction(evidence, before, None, stalled=stalled)


def flights(first, *, shared):
    """Rows as a live report ordered them: search scope, summary, then each result and its price."""
    def lines(start, end=None):
        return {'source_id': 0, 'start_line': start, 'end_line': start if end is None else end}
    rows = [{'label': '検索条件', 'semantic_role': 'context', 'text_selection': lines(0)},
            {'label': '概要', 'semantic_role': 'context', 'entity_indices': shared, 'text_selection': lines(1)}]
    for number in range(3):
        start = 2 + number * 2
        rows += [{'label': '便', 'semantic_role': 'entity', 'text_selection': lines(start, start + 1)},
                 {'label': '運賃', 'semantic_role': 'attribute', 'entity_index': first(number),
                  'text_selection': lines(start + 1)}]
    return BrowserReport(goal_status='answered', next_action='report', observations=rows)


@pytest.mark.parametrize('first,shared', [
    (lambda n: 2 + n * 2, [2, 4, 6]),  # Counted as documented.
    (lambda n: n + 1, [1, 2, 3]),      # Counted only the results. Position 2 is a result and 1 and 3 are not.
    (lambda n: n, [0, 1, 2]),
])
def test_prices_stay_with_the_result_that_displays_them(first, shared):
    evidence = captured('東京 二名\n三件\n便A 08:29\n$218\n便B 16:55\n$228\n便C 10:45\n$356')
    mark(evidence, ['便A 08:29\n$218', '便B 16:55\n$228', '便C 10:45\n$356'])
    assert evidence.retain(flights(first, shared=shared)) == 8 and not evidence.last_rejections
    rows = evidence.observations
    prices = [row for row in rows if row.get('semantic_role') == 'attribute']
    assert [rows[row['native_entity_index']]['value'].splitlines()[-1] for row in prices] == ['$218', '$228', '$356']
    # A list that miscounts its rows is left out. How many it names proves nothing.
    assert rows[1].get('native_entity_indices') == ([2, 4, 6] if shared == [2, 4, 6] else None)


def test_unreliable_positions_do_not_guess_an_owner_or_a_partial_list():
    evidence = captured('東京 二名\n三件\n便A 08:29\n$218\n便B 16:55\n$228\n便C 10:45\n$356')
    report_ = flights(lambda n: n + 1, shared=[1, 2])
    report_.observations[3].text_selection = report_.observations[0].text_selection
    evidence.retain(report_)
    assert 'native_entity_indices' not in evidence.observations[1]
    assert 'native_entity_index' not in evidence.observations[3]


def booking(start, end):
    def lines(first, last=None):
        return {'source_id': 0, 'start_line': first, 'end_line': first if last is None else last}
    return BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '予約', 'semantic_role': 'entity', 'text_selection': lines(start, end)},
        {'label': '人数', 'semantic_role': 'attribute', 'entity_index': 0, 'text_selection': lines(2)},
        {'label': '日付', 'semantic_role': 'attribute', 'entity_index': 0, 'text_selection': lines(3)}])


@pytest.mark.parametrize('first,second,kept', [
    ((1, 4), (1, 5), True), ((1, 4), (2, 3), True), ((1, 4), (2, 5), False),
    ((1, 1), (1, 2), True),   # Only the name, then the name and one more line.
    ((1, 1), (4, 4), True),   # Two parts of one marked row.
])
def test_repeated_report_of_one_booking_keeps_its_party_size_and_date(first, second, kept):
    evidence = captured('見出し\n山の店\n2名\n12月26日\n18:00\n連絡先')
    # The page marks this booking as one of its rows.
    mark(evidence, ['山の店\n2名\n12月26日\n18:00'])
    evidence.retain(booking(*first))
    evidence.retain(booking(*second))
    facts = [row for row in evidence.observations if row.get('semantic_role') == 'attribute']
    assert len(facts) == 2
    # A citation that reaches out of the row does not take the facts away from the item.
    assert all(row['native_entity_index'] == 0 for row in facts)
    assert ('Not confirmed on the page: 人数' in str(evidence.result(error=None, elapsed=1, steps=1, done=True)['unknowns'])) is False


@pytest.mark.parametrize('stated,linked', [(None, None), ([], None), ([1], [1])])
def test_page_context_belongs_to_a_result_only_when_the_report_says_so(stated, linked):
    evidence = captured('2名 12月26日\n山の店')
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '条件', 'semantic_role': 'context', 'entity_indices': stated,
         'text_selection': {'source_id': 0, 'start_line': 0, 'end_line': 0}},
        {'label': '店', 'semantic_role': 'entity',
         'text_selection': {'source_id': 0, 'start_line': 1, 'end_line': 1}}]))
    assert evidence.observations[0].get('native_entity_indices') == linked


@settings(max_examples=300, deadline=None, derandomize=True)
@given(sizes=st.lists(st.integers(1, 3), min_size=1, max_size=5), lead=st.integers(0, 2),
       entities_first=st.booleans(), counting=st.sampled_from(['rows', 'from_zero', 'from_one']),
       name_only=st.booleans(), repeat=st.booleans())
def test_no_layout_moves_a_fact_to_another_result(sizes, lead, entities_first, counting, name_only, repeat):
    """Any site: a fact stays with its own displayed result or stays unlinked."""
    lines, results = ['見出し', '条件'], []
    for number, size in enumerate(sizes):
        start = len(lines)
        lines += [f'品{number}', *(f'値{number}-{n}' for n in range(size))]
        results.append((start, start if name_only else len(lines) - 1, range(start + 1, len(lines))))
    lines.append('連絡先')
    entity = [('entity', number, None) for number in range(len(results))]
    facts = [('attribute', number, line) for number, row in enumerate(results) for line in row[2]]
    order = entity + facts if entities_first else sorted(entity + facts, key=lambda row: (row[1], row[2] or 0))
    position = {number: lead + at for at, (role, number, _) in enumerate(order) if role == 'entity'}
    counted = {'rows': position.get, 'from_zero': lambda n: n, 'from_one': lambda n: n + 1}[counting]

    def report_(extra):
        rows = [{'label': '条件', 'semantic_role': 'context',
                 'text_selection': {'source_id': 0, 'start_line': n, 'end_line': n}} for n in range(lead)]
        for role, number, line in order:
            first, last = (line, line) if role == 'attribute' else (results[number][0], results[number][1] + extra)
            rows.append({'label': role, 'semantic_role': role,
                         'text_selection': {'source_id': 0, 'start_line': first, 'end_line': last},
                         **({'entity_index': counted(number)} if role == 'attribute' else {})})
        return BrowserReport(goal_status='answered', next_action='report', observations=rows)

    evidence = captured('\n'.join(lines))
    ends = [len('\n'.join(lines[:n + 1])) for n in range(len(lines))]
    mark(evidence, [(ends[row[0] - 1] + 1, ends[row[2][-1]]) for row in results])
    evidence.retain(report_(0))
    if repeat:
        evidence.retain(report_(1))
    found = [row for row in evidence.observations if row.get('semantic_role') == 'attribute']
    assert len(found) == len(facts)
    for row in found:
        owner = row.get('native_entity_index')
        if owner is None:
            assert repeat or counting != 'rows', (row, evidence.observations)
        else:
            assert evidence.observations[owner]['value'].splitlines()[0] == '品' + row['value'][1:].split('-')[0]


def trains():
    """Three rows of one list, and the page's own marks for them."""
    rows = [('Zug 51', '7:12', '$155', '$98'), ('Zug 183', '7:25', '$45', '$132'), ('Zug 89', '7:38', '$82', '$349')]
    text = 'Fahrplan\n' + '\n'.join('\n'.join(row) for row in rows) + '\nHilfe und Kontakt'
    places = [(text.index('\n'.join(row)), len('\n'.join(row))) for row in rows]
    return captured(text), [(start, start + size) for start, size in places]


def lines(first, last=None):
    return {'source_id': 0, 'start_line': first, 'end_line': first if last is None else last}


@pytest.mark.parametrize('marked', [True, False])
@pytest.mark.parametrize('cited,reason', [
    (3, None), (4, None), (7, 'cited_text_is_in_another_row'), (11, 'cited_text_is_in_another_row')])
def test_a_real_price_from_another_row_does_not_count(marked, cited, reason):
    evidence, rows = trains()
    if marked:
        mark(evidence, rows)
    price = evidence.pages[0]['text_lines'][cited]
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '列車', 'semantic_role': 'entity', 'value': 'Zug 51', 'text_selection': lines(1)},
        {'label': '料金', 'semantic_role': 'attribute', 'entity_index': 0, 'value': price, 'text_selection': lines(cited)},
        *({'label': '列車', 'semantic_role': 'entity', 'value': name, 'text_selection': lines(line)}
          for name, line in (('Zug 183', 5), ('Zug 89', 9)))]))
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    prices = [row for row in result['observations'] if row['label'] == '料金']
    assert result['observations'][0]['value'] == 'Zug 51' and price not in str(result['unknowns'])
    # Without marks, the page does not show where a row ends. The value stays and is not linked to the item.
    assert ('Not confirmed on the page: 料金 (Zug 51)' in result['unknowns']) == (bool(reason) or not marked)
    assert result['rejection_counts'] == ({reason: 1} if marked and reason else {})
    assert [row.get('native_entity_index') for row in prices] == ([] if marked and reason else [0] if marked else [None])
    assert [row.get('not_confirmed_for') for row in prices] == ([] if marked and reason else [None] if marked else ['Zug 51'])


def test_the_list_price_never_stands_in_for_a_price_the_page_does_not_show():
    evidence = mark(captured('Mantel\n$120\n$79 Ausverkauf'), ['Mantel\n$120\n$79 Ausverkauf'])
    item = {'label': 'Artikel', 'semantic_role': 'entity', 'value': 'Mantel', 'text_selection': lines(0)}
    price = {'label': 'Preis', 'semantic_role': 'attribute', 'entity_index': 0, 'value': '$99', 'text_selection': lines(1, 2)}
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[item, price]))
    assert [row['value'] for row in evidence.observations] == ['Mantel']
    # The corrected report settles the same field, so nothing stays open.
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[item, {**price, 'value': '$79'}]))
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert [row['value'] for row in result['observations']] == ['Mantel', '$79']
    assert result['report_status'] == 'completed' and not result['unknowns']


@pytest.mark.parametrize('text,value,shown', [
    ('ab\n$\n73', '$73', True), ('10:45\np', '10:45p', True), ('7:12\u202fPM', '7:12 PM', True), ('$73.00', '$73', True),
    ('予約 可能', '予約可能', True), ('19:30', '9:30', False), ('$1,299', '$1', False), ('$1,299', '299', False),
    ('1\n2 Gäste', '12', False), ('Unavailable', 'available', False), ('$73.50', '$73', False), ('', 'x', False),
])
def test_only_spaces_and_line_breaks_can_differ(text, value, shown):
    from nullion.plugins.browser_plugin.browser_citations import shows_value

    assert shows_value(text, value) == shown


def table():
    """The page marks its columns only for a real table with one header row."""
    evidence = captured('\tModell A\tModell B\nPreis\t$10\t$12')
    text = evidence.pages[0]['visible_text']
    places = {words: (text.index(words), text.index(words) + len(words)) for words in ('Modell A', 'Modell B', '$10', '$12')}
    evidence.pages[0]['columns'] = [(places['Modell A'], [places['$10']]), (places['Modell B'], [places['$12']])]
    return evidence


def test_items_in_table_columns_keep_the_cells_below_them():
    evidence = table()
    evidence.pages[0]['text_lines'] = evidence.pages[0]['visible_text'].splitlines()
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '候補', 'semantic_role': 'entity', 'value': 'Modell A', 'quote': 'Modell A', 'source_id': 0},
        {'label': '候補', 'semantic_role': 'entity', 'value': 'Modell B', 'quote': 'Modell B', 'source_id': 0},
        {'label': 'Preis', 'semantic_role': 'attribute', 'entity_index': 0, 'value': '$10', 'quote': '$10', 'source_id': 0}]))
    assert not evidence.rejected and evidence.observations[2]['native_entity_index'] == 0


def test_a_button_in_another_row_does_not_give_its_time_to_this_item():
    text = 'Sala Uno\nCentro\n19:00\nSala Dos\nNorte\n20:30\nSala Tres\nSur\n21:15'
    evidence = captured(text)
    times = ('19:00', '20:30', '21:15')
    evidence.pages[0]['controls'] = [{'tag': 'BUTTON', 'text': time, 'label': '', 'visible': True, 'disabled': False} for time in times]
    evidence.pages[0]['control_places'] = [(text.index(time), text.index(time) + 5) for time in times]
    evidence.pages[0]['control_around'] = evidence.pages[0]['control_places']
    mark(evidence, ['Sala Uno\nCentro\n19:00', 'Sala Dos\nNorte\n20:30', 'Sala Tres\nSur\n21:15'])
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': 'Local', 'semantic_role': 'entity', 'value': 'Sala Uno', 'text_selection': lines(0)},
        *({'label': f'Hora {index}', 'semantic_role': 'attribute', 'entity_index': 0, 'source_id': 0,
           'control_index': index, 'control_property': 'text'} for index in (0, 1)),
        {'label': 'Local', 'semantic_role': 'entity', 'value': 'Sala Dos', 'text_selection': lines(3)}]))
    assert [row['value'] for row in evidence.observations] == ['Sala Uno', '19:00', 'Sala Dos']
    assert evidence.rejection_counts == {'cited_text_is_in_another_row': 1}


@pytest.mark.parametrize('broken', [
    {'pending_controls': [{'source_id': 0, 'control_index': None}, {'source_id': 0, 'control_index': 2}]},
    {'pending_controls': [{'control_index': 1}, {'source_id': 0, 'control_index': 2}]},
    {'user_input': {'reason': 'missing_parameter'}, 'pending_controls': [{'source_id': 0, 'control_index': 2}]},
    {'note': 'extra', 'pending_controls': [{'source_id': 0, 'control_index': 2}]},
])
def test_one_broken_optional_part_does_not_cost_the_facts(broken):
    facts = [{'label': f'列車 {n}', 'value': str(n), 'semantic_role': 'entity', 'text_selection': lines(n)} for n in range(3)]
    facts[1]['control_index'] = ''
    value = {'goal_status': 'answered', 'next_action': 'report', 'observations': facts, **broken}
    report = BrowserReport.read(value)
    assert [row.label for row in report.observations] == ['列車 0', '列車 1', '列車 2']
    assert report.observations[1].control_index is None and report.observations[1].text_selection.start_line == 1
    assert [row.control_index for row in report.pending_controls] == [2] and report.user_input is None
    assert facts[1]['control_index'] == '', 'The reply that the model sent stays as it was'


def test_more_facts_than_one_report_holds_keep_the_first_ones():
    facts = [{'label': str(n), 'text_selection': lines(n)} for n in range(60)]
    assert len(BrowserReport.read({'goal_status': 'answered', 'next_action': 'report', 'observations': facts}).observations) == 50


@pytest.mark.parametrize('value', [
    {'next_action': 'report', 'observations': []},
    {'goal_status': 'answered', 'next_action': 'report', 'observations': [{'value': 'x'}]},
    {'goal_status': 'answered', 'next_action': 'report', 'observations': 'none'} | {'goal_status': 'unsure'}, [], None])
def test_a_report_without_its_required_parts_still_goes_back(value):
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        BrowserReport.read(value)


def test_a_report_without_new_facts_does_not_close_an_open_question():
    evidence = mark(captured('Zug 51\n$155\n10:48'), ['Zug 51\n$155\n10:48'])
    train = {'label': '列車', 'semantic_role': 'entity', 'value': 'Zug 51', 'text_selection': lines(0)}
    arrival = {'label': '到着', 'semantic_role': 'attribute', 'entity_index': 0, 'value': '10:48', 'text_selection': lines(2)}
    evidence.retain(report(train, goal_status='partial', unknowns=['到着']))
    evidence.retain(report(train))
    assert evidence.unknowns == ['到着']
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[train, arrival]))
    assert evidence.unknowns == []


def test_a_look_counts_as_empty_only_when_every_line_was_shown_before():
    evidence = captured('\n'.join(f'Zeile {n}' for n in range(600)))
    first = evidence.page_state()
    cut = first['next_start_line']
    second = evidence.page_state(start_line=cut)
    evidence.note_shown(first)
    assert evidence.adds_nothing(evidence.page_state(queries=['Zeile 7'])) and not evidence.adds_nothing(second)
    evidence.note_shown(second)
    assert second['next_start_line'] is None and evidence.adds_nothing(second)


def dates(*, marked):
    """A row of days above a result. The page can mark the open day, and it can also leave that out."""
    days = ('Do 24', 'Fr 25', 'So 27')
    evidence = captured('\n'.join(days) + '\nKino Eins\n19:00')
    text = evidence.pages[0]['visible_text']
    evidence.pages[0]['controls'] = [{'tag': 'BUTTON', 'text': day, 'label': '', 'visible': True, 'disabled': False,
        'selected': None if marked is None else str(day == marked).lower()} for day in days]
    evidence.pages[0]['control_places'] = [(text.index(day), text.index(day) + len(day)) for day in days]
    evidence.pages[0]['alternatives'] = [1, 1, 1]
    return evidence


@pytest.mark.parametrize('cited', [{'text_selection': lines(1, 2)}, {'source_id': 0, 'control_index': 2, 'control_property': 'text'}])
@pytest.mark.parametrize('marked,pressed,counts', [
    ('So 27', None, True), ('Do 24', None, False), ('Do 24', 'So 27', False), (None, None, False), (None, 'So 27', True)])
def test_a_date_that_can_be_chosen_is_no_proof_that_it_is_the_chosen_one(cited, marked, pressed, counts):
    evidence = dates(marked=marked)
    if pressed:
        evidence.note_pressed(pressed, evidence.pages[0]['url'])
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '日付', 'semantic_role': 'context', 'value': 'So 27', **cited}]))
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert result['rejection_counts'] == ({} if counts else {'choice_is_offered_but_not_selected': 1})
    assert ('Not confirmed on the page: 日付' in result['unknowns']) != counts
    assert result['report_status'] != 'completed' or counts


def test_times_offered_for_an_item_are_results_and_need_no_mark():
    evidence = dates(marked=None)
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '空席', 'semantic_role': 'attribute', 'source_id': 0, 'control_index': 1, 'control_property': 'text'}]))
    assert [row['value'] for row in evidence.observations] == ['Fr 25']


def chosen(evidence, **cited):
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '日付', 'semantic_role': 'context', 'value': 'Fr 25', 'source_id': 0, **cited}]))
    return not evidence.rejection_counts


@pytest.mark.parametrize('presses,counts', [
    ([('Fr 25', 'https://results.example/'), ('So 27', 'https://results.example/')], False),
    ([('So 27', 'https://results.example/'), ('Fr 25', 'https://results.example/form'), ('検索', 'https://results.example/')], True),
    ([('Fr 25', 'https://other.example/compare')], False),  # The same words on another site.
])
def test_the_date_pressed_last_on_this_site_is_the_one_that_counts(presses, counts):
    evidence = dates(marked=None)
    for press in presses:
        evidence.note_pressed(*press)
    assert chosen(evidence, control_index=1, control_property='text') == counts


@pytest.mark.parametrize('marked,counts', [('Do 24', False), (None, False), ('Fr 25', True)])
def test_a_strip_of_dates_shown_twice_is_judged_in_both_places(marked, counts):
    evidence = dates(marked=marked)
    page, text = evidence.pages[0], evidence.pages[0]['visible_text']
    page['control_places'] += [(a + len(text) + 1, b + len(text) + 1) for a, b in page['control_places']]
    page['controls'], page['alternatives'] = page['controls'] * 2, [1, 1, 1, 2, 2, 2]
    page['visible_text'] = text + '\n' + text
    assert chosen(evidence, quote='Fr 25') == counts


def test_a_date_also_shown_outside_the_choices_is_the_date_of_the_page():
    evidence = dates(marked=None)
    evidence.pages[0]['visible_text'] += '\nProgramm am Fr 25'
    assert chosen(evidence, quote='Fr 25')


@pytest.mark.parametrize('pager,note', [
    ({'current': 1, 'more': True, 'next': 'n2'}, True), ({'current': 3, 'more': False, 'next': None}, False), (None, False)])
def test_a_list_with_later_pages_is_never_complete(pager, note):
    evidence = mark(captured('Zug 51\n$155\nZug 53\n$90'), ['Zug 51\n$155', 'Zug 53\n$90'])
    evidence.pages[0]['pager'] = [pager] if pager else []
    evidence.retain(report({'label': '列車', 'semantic_role': 'entity', 'value': 'Zug 51', 'text_selection': lines(0)}))
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert result['report_status'] == ('partial' if note else 'completed')
    assert any('more pages of this list' in row for row in result['unknowns']) == note


LISTS = {
    # The first item has no price of its own.
    'sold out': [('Dune', 'Sold out'), ('Emma', '$9.99', 'Buy'), ('Coral', '$9.99', 'Buy')],
    '品切れ': [('光の庭', '品切れ'), ('夜の海（上）', '¥990', '買う')],
    'name only': [('Dune',), ('2. Emma', '$9.99'), ('Coral', '$8.99')],
    'short value': [('Dune', '$25.99'), ('Emma', '5')],
    'rating between': [('Dune', '4.1', '(70)', '$5'), ('Emma (Paperback)', '$9.99', '(70)'), ('Coral', '$9.99', '(8)')],
    'cards': [('Dune', '$8.99'), ('Emma', '$9.99'), ('Coral', '$7.99')],
    'two cards': [('Dune', '$8.99'), ('Emma', '$9.99')],
}


def the_wrong_price(rows, marked, named):
    """A report that gives the first item the price of the second one."""
    texts = ['\n'.join(row) for row in rows]
    evidence = captured('\n'.join(texts))
    if marked:
        mark(evidence, texts, kind=marked)
    price = next(n for n, cell in enumerate(rows[1]) if any(c.isdigit() for c in cell) and not cell.startswith(('(', '2.')))
    line = len(rows[0]) + price
    facts = [{'label': '品', 'semantic_role': 'entity', 'value': rows[0][0], 'text_selection': lines(0)},
             {'label': '価格', 'semantic_role': 'attribute', 'value': rows[1][price], 'text_selection': lines(line),
              **({} if named == 'no item index' else {'entity_index': 0})}]
    if named in {'wide field', 'wide item'}:
        facts[named == 'wide field']['text_selection'] = lines(0, line)
    if named == 'other items too':
        at = len(rows[0]) + len(rows[1])
        facts += [{'label': '品', 'semantic_role': 'entity', 'value': row[0], 'text_selection': lines(at)} for row in rows[2:3]]
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=facts))
    return evidence.result(error=None, elapsed=1, steps=1, done=True)


@pytest.mark.parametrize('named', ['field', 'wide field', 'wide item', 'no item index', 'other items too'])
@pytest.mark.parametrize('marked', [None, 1, 2, 3], ids=['plain text', 'cards', 'list', 'table'])
@pytest.mark.parametrize('rows', LISTS.values(), ids=LISTS)
def test_the_next_items_price_never_counts_for_this_item(rows, marked, named):
    result = the_wrong_price(rows, marked, named)
    assert not [row for row in result['observations'] if row['label'] == '価格' and row.get('native_entity_index') is not None]
    assert result['report_status'] == 'partial' and f'Not confirmed on the page: 価格 ({rows[0][0]})' in result['unknowns']


def test_a_value_without_a_marked_row_stays_and_names_its_item_as_not_confirmed():
    from nullion.source_observation_contract import compact_source_observations

    result = the_wrong_price(LISTS['two cards'], None, 'field')
    shown = compact_source_observations(result)['observations'][1]
    assert shown['value'] == '$9.99' and shown['not_confirmed_for'] == 'Dune' and 'native_entity_index' not in shown


@pytest.mark.parametrize('price,linked', [('$10', True), ('$12', False)])
def test_a_table_column_belongs_to_the_item_above_it(price, linked):
    evidence = table()
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '候補', 'semantic_role': 'entity', 'value': 'Modell A', 'quote': 'Modell A', 'source_id': 0},
        {'label': 'Preis', 'semantic_role': 'attribute', 'entity_index': 0, 'value': price, 'text_selection': lines(1)}]))
    assert (evidence.observations[1].get('native_entity_index') == 0) == linked


@pytest.mark.parametrize('heading,line,linked', [
    ('Dune', 2, True), ('Emma', 2, False), ('Dune Messiah', 2, False),
    ('Dune', 5, False),  # Under the next heading, such as other offers.
])
def test_a_price_from_a_detail_page_needs_the_item_as_its_main_heading(heading, line, linked):
    evidence = captured('Bücher\nDune\nEmma')
    text = f'{heading}\nTaschenbuch\n$8.99\nWeitere\nCoral\n$7.99'
    page = captured(text, url='https://results.example/item').pages[0]
    end = len(heading)
    page.update(source_id=1, subject=((0, end), (end, text.index('Weitere'))))
    evidence.pages.append(page)
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '品', 'semantic_role': 'entity', 'value': 'Dune', 'text_selection': lines(1)},
        {'label': '価格', 'semantic_role': 'attribute', 'entity_index': 0, 'value': text.splitlines()[line],
         'text_selection': {'source_id': 1, 'start_line': line, 'end_line': line}}]))
    assert (evidence.observations[1].get('native_entity_index') == 0) == linked


@pytest.mark.parametrize('around,linked', [('Mug\n🛒', True), ('Bowl\n🛒', False), (None, False)])
def test_the_hidden_label_of_a_button_counts_only_in_the_items_own_row(around, linked):
    evidence = mark(captured('Mug\n🛒\nBowl\n🛒'), ['Mug\n🛒', 'Bowl\n🛒'])
    page, text = evidence.pages[0], evidence.pages[0]['visible_text']
    page['controls'] = [{'tag': 'BUTTON', 'text': '', 'label': '$9', 'visible': True, 'disabled': False}]
    page['control_places'] = [None]
    page['control_around'] = [around and (text.index(around), text.index(around) + len(around))]
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '品', 'semantic_role': 'entity', 'value': 'Mug', 'text_selection': lines(0)},
        {'label': '価格', 'semantic_role': 'attribute', 'entity_index': 0, 'source_id': 0, 'control_index': 0, 'control_property': 'label'}]))
    assert bool([row for row in evidence.observations if row.get('native_entity_index') == 0]) == linked


def test_a_name_that_several_rows_show_has_no_row_of_its_own():
    rows = ['Mug\nblue\n$5', 'Mug\nred\n$9', 'Mug\ngreen\n$12']
    evidence = mark(captured('\n'.join(rows)), rows)
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '品', 'semantic_role': 'entity', 'value': 'Mug', 'quote': 'Mug', 'source_id': 0},
        {'label': '価格', 'semantic_role': 'attribute', 'entity_index': 0, 'value': '$12', 'quote': '$12', 'source_id': 0}]))
    assert evidence.observations[1]['not_confirmed_for'] == 'Mug'


@pytest.mark.parametrize('listed', [True, False])
def test_page_numbers_matter_only_when_the_result_is_in_a_list(listed):
    evidence = captured('Bericht\n$155\nWeiter')
    evidence.pages[0]['pager'] = [{'current': None, 'more': True, 'next': 'n2'}]
    if listed:
        mark(evidence, ['Bericht\n$155', 'Weiter'])
    evidence.pages[0].pop('source_id')  # Older saved pages have none.
    evidence.retain(report({'label': '記事', 'semantic_role': 'entity', 'value': 'Bericht', 'text_selection': lines(0)}))
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert any('more pages of this list' in row for row in result['unknowns']) == listed


SHARED = '26. Dezember\nDune\n$8\nEmma\n$9'


@pytest.mark.parametrize('kind', [1, 2], ids=['cards', 'list'])
@pytest.mark.parametrize('value,line,linked', [('26. Dezember', 0, True), ('$8', 2, True), ('$9', 4, False)])
@pytest.mark.parametrize('others', [False, True])
def test_a_shared_detail_never_comes_from_the_row_of_another_item(kind, value, line, linked, others):
    evidence = mark(captured(SHARED), ['Dune\n$8', 'Emma\n$9'], kind=kind)
    rows = [{'label': '品', 'semantic_role': 'entity', 'value': 'Dune', 'text_selection': lines(1)},
            {'label': '条件', 'semantic_role': 'context', 'entity_indices': [0], 'value': value, 'text_selection': lines(line)}]
    if others:
        rows.append({'label': '品', 'semantic_role': 'entity', 'value': 'Emma', 'text_selection': lines(3)})
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=rows))
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    detail = next(row for row in result['observations'] if row['label'] == '条件')
    assert (detail.get('native_entity_indices') == [0]) == linked and (detail.get('not_confirmed_for') == 'Dune') != linked
    assert ('Not confirmed on the page: 条件 (Dune)' in result['unknowns']) != linked


@pytest.mark.parametrize('first', ['27', '$9'], ids=['not on the page', 'from the other row'])
def test_a_corrected_shared_detail_is_no_longer_open(first):
    evidence = mark(captured(SHARED), ['Dune\n$8', 'Emma\n$9'])
    for value, line in ((first, 4), ('26. Dezember', 0)):
        evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
            {'label': '品', 'semantic_role': 'entity', 'value': 'Dune', 'text_selection': lines(1)},
            {'label': '日付', 'semantic_role': 'context', 'entity_indices': [0], 'value': value, 'text_selection': lines(line)}]))
        result = evidence.result(error=None, elapsed=1, steps=1, done=True)
        assert any('日付' in row for row in result['unknowns']) == (value == first), result['unknowns']


@pytest.mark.parametrize('rows,note', [(1, True), (2, True), (0, False)])
def test_a_value_that_names_no_item_is_open_when_items_are_reported(rows, note):
    evidence = captured('Dune\n$8\nEmma\n$9')
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        *({'label': '品', 'semantic_role': 'entity', 'value': name, 'text_selection': lines(line)}
          for name, line in (('Dune', 0), ('Emma', 2))[:rows]),
        {'label': 'Dune の価格', 'semantic_role': 'attribute', 'value': '$9', 'text_selection': lines(3)}]))
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert any(row.startswith('Not confirmed on the page: Dune の価格') for row in result['unknowns']) == note
    assert result['report_status'] == ('partial' if note else 'completed')


@pytest.mark.parametrize('name,note', [
    ('Dune', 'Read on the page whose main heading is "Dune", where no row ties them to it: 時間, 評価. '
             'If you give them, say that they stand on that page'),
    ('Emma', 'Not confirmed on the page: 時間 (Emma)')])
def test_the_warning_says_when_a_value_is_on_the_page_of_the_item(name, note):
    evidence = captured('Dune\nLesung\nAbends\n19:00\nEmma\n4.7')
    evidence.pages[0]['subject'] = ((0, 4), (4, 11))
    evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label': '品', 'semantic_role': 'entity', 'value': name, 'text_selection': lines(0 if name == 'Dune' else 4)},
        {'label': '時間', 'semantic_role': 'attribute', 'entity_index': 0, 'value': '19:00', 'text_selection': lines(3)},
        {'label': '評価', 'semantic_role': 'attribute', 'entity_index': 0, 'value': '4.7', 'text_selection': lines(5)}]))
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert any(row.startswith(note) for row in result['unknowns']) and result['report_status'] == 'partial'
    assert all(row.get('native_entity_index') is None for row in result['observations'])


def test_the_report_view_cuts_one_endless_line_and_says_what_is_missing():
    from nullion.plugins.browser_plugin.adaptive_browser import _grounding

    evidence = captured('x' * 100000)
    evidence.note_shown(evidence.page_state())
    view = evidence.read_again(0)
    assert view['text_lines'][0]['truncated'] and len(view['text_lines'][0]['text']) == 40000
    assert '[line cut here]' in _grounding(evidence, {'inspected_capture': view}, final=True)
    long = captured('\n'.join('y' * 1000 for _ in range(60)))
    assert 'part_of_what_you_read_is_missing' not in long.read_again(0)
    for start in range(0, 60, 10):
        long.note_shown(long.page_state(start_line=start))
    view = long.read_again(0)
    assert view['part_of_what_you_read_is_missing'] and view['next_start_line'] == len(view['text_lines'])


def test_the_report_view_holds_every_line_of_the_earlier_looks():
    evidence = captured('\n'.join(f'ホテル {n} ' + 'x' * 90 for n in range(900)))
    for start in (500, 700):
        evidence.note_shown(evidence.page_state(start_line=start))
    seen = {index for kind, index in evidence._seen[0] if kind == 'text_lines'}
    shown = [row['index'] for row in evidence.read_again(0)['text_lines']]
    assert seen <= set(shown) and shown == sorted(shown)
    assert 0 in shown and len(shown) < 900  # The rest of the page follows as far as it fits.


def test_the_report_view_is_numbered_and_keeps_the_controls():
    from nullion.plugins.browser_plugin.adaptive_browser import _grounding

    evidence = captured('ROOST\n$251\nMorris House\n$239')
    text = _grounding(evidence, {'inspected_capture': evidence.read_again(0)}, final=True)
    assert '0 ROOST\\n1 $251\\n2 Morris House\\n3 $239' in text and '"controls"' in text and 'read_again' not in text
