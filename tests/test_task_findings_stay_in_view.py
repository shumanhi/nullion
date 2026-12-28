"""What a task found on a site is still there while the model goes on."""
import json

import pytest
from hypothesis import given, settings, strategies as st

from nullion.agent_turn.context import _tool_result_message_payload
from nullion.retained_work_context import RESEARCH_EVIDENCE_CHARS, TASK_FINDINGS_CHARS, producer_context, task_findings
from nullion.tools import ToolResult

SITE = 'https://inn.example/list'


def task(name, words='Zimmer', items=4, facts=4, status='completed', address=600):
    rows = []
    for item in range(items):
        base = {'source_id': 0, 'source_url': SITE, 'captured_at': 1.0, 'item_state': 'item'}
        value = f'{words} {name} {item}'
        rows.append({**base, 'label': 'Name', 'value': value, 'quote': value, 'semantic_role': 'entity',
                     'own_url': f'{SITE}/{item}?t=' + 'q' * address})
        rows += [{**base, 'label': f'Feld {fact}', 'value': f'{words} {name} {item}-{fact}', 'quote': f'{words} {name} {item}-{fact}',
                  'semantic_role': 'attribute', 'native_entity_index': item * (facts + 1), 'item_state': 'confirmed'}
                 for fact in range(facts)]
    return ToolResult(name, 'browser_run_task', status, {
        'result_kind': 'source_observations', 'report_status': 'completed', 'goal_status': 'completed', 'page_url': SITE,
        'observations': rows, 'unknowns': [], 'blocker': None,
        'captured_documents': [{'source_id': n, 'source_url': SITE, 'main_document_text': f'Seite {n} ' * 1_200} for n in range(14)]})


def page(name):
    return ToolResult(name, 'browser_extract_text', 'completed', {'url': f'{SITE}/{name}', 'text': f'{name} Text ' * 900})


def view_after(results, *, own_room=True, shortened=None):
    messages, metadata = [{'role': 'user', 'content': [{'type': 'text', 'text': 'q'}]}], {}
    for step, result in enumerate(results):
        use = f'use-{result.invocation_id}'
        metadata[result.invocation_id] = {'tool_use_id': use, 'model_iteration': step}
        messages += [
            {'role': 'assistant', 'content': [{'type': 'tool_use', 'id': use, 'name': result.tool_name, 'input': {}}]},
            {'role': 'user', 'content': [{'type': 'tool_result', 'tool_use_id': use, 'content': [
                {'type': 'text', 'text': _tool_result_message_payload(result)}]}]}]
    room = RESEARCH_EVIDENCE_CHARS + (sum(task_findings(results).values()) if own_room else 0)
    view, _ = producer_context(messages, results, metadata, history_chars=room, shortened=shortened,
                               research_source_completed=lambda row: row.tool_name.startswith('browser_'))
    return view


def payload_of(view, name):
    return next(json.loads(block['content'][0]['text']) for message in view if isinstance(message['content'], list)
                for block in message['content'] if block.get('tool_use_id') == f'use-{name}')


def output_of(view, name):
    return payload_of(view, name)['output']


def values(output):
    return [row['value'] for row in (output or {}).get('observations') or ()]


@pytest.mark.parametrize('words', ['Zimmer', '客室'])
def test_every_finding_stays_with_its_proof_mark_and_address(words):
    found, shortened = task('t', words), {}
    results = [found]
    for step in range(6):
        results.append(page(f'p{step}'))
        output = output_of(view_after(results, shortened=shortened), 't')
        assert values(output) == values(found.output), step
        assert all(row.get('evidence_ref') for row in output['observations'])
        assert [row['own_url'] for row in output['observations'] if 'own_url' in row] == [
            row['own_url'] for row in found.output['observations'] if 'own_url' in row]
        assert not any('main_document_text' in source for source in output['sources'])


def test_only_what_is_missing_is_named_as_left_out():
    whole = payload_of(view_after([task('t'), page('p')]), 't')['retained_evidence']
    assert whole['omitted_paths'] == [['captured_documents']] and 'source_json_pointers' not in whole
    clipped = payload_of(view_after([task('t', items=30), page('p')]), 't')['retained_evidence']
    assert clipped['preview_only'] and clipped['source_json_pointers'] == ['/observations']


def test_a_task_of_an_earlier_question_gets_no_room():
    found = task('t')
    earlier = ToolResult('t', found.tool_name, found.status, found.output, response_requirements={'_retained_observation': {'x': 1}})
    assert task_findings([found]) and not task_findings([earlier])


def test_a_page_is_still_shortened():
    view = view_after([task('t'), page('old'), page('new')])
    assert len(json.dumps(output_of(view, 'old'))) < 2_500


def test_the_newest_task_comes_first_and_the_room_is_shared():
    results = [task('a', items=8), task('b', items=8), task('c', items=8)]
    room = task_findings(results)
    assert list(room)[0] == 'c' and sum(room.values()) <= TASK_FINDINGS_CHARS
    view = view_after([*results, page('p')])
    assert values(output_of(view, 'c')) == values(results[2].output)


def test_a_long_report_keeps_whole_findings_and_says_how_many_are_missing():
    found = task('t', items=30, facts=1)
    output = output_of(view_after([found, page('p')]), 't')
    kept = values(output)
    assert len(kept) > 20 and set(kept) <= set(values(found.output)) and output['omitted_observation_count'] == 60 - len(kept)


def test_without_room_of_their_own_they_leave_some_for_the_rest():
    view = view_after([page('old'), task('t', items=30), page('p')], own_room=False)
    assert values(output_of(view, 't')) and output_of(view, 'old')
    assert len(json.dumps(view, ensure_ascii=False)) < RESEARCH_EVIDENCE_CHARS + 12_000


def test_a_task_that_found_nothing_gets_no_room():
    empty = task('e', items=0)
    assert task_findings([empty, page('p'), ToolResult('n', 'browser_run_task', 'failed', None)]) == {}


@settings(max_examples=40, deadline=None)
@given(st.lists(st.tuples(st.integers(0, 25), st.integers(0, 5), st.integers(0, 3_000)), min_size=1, max_size=5))
def test_the_room_never_grows_past_its_limit(shapes):
    results = [task(f't{n}', items=items, facts=facts, address=address) for n, (items, facts, address) in enumerate(shapes)]
    room = task_findings(results)
    assert sum(room.values()) <= TASK_FINDINGS_CHARS
    view = view_after([*results, page('p')])
    for result in results:
        kept = values(output_of(view, result.invocation_id))
        assert kept == [value for value in values(result.output) if value in kept]
