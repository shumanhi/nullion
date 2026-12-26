"""The table a program returned is still there while the model goes on."""
import json

import pytest

from nullion.agent_turn.context import _tool_result_message_payload
from nullion.retained_work_context import producer_context
from nullion.tools import ToolResult

LIMIT = 29_000


def view_after(results, shortened=None):
    messages = [{'role': 'user', 'content': [{'type': 'text', 'text': 'q'}]}]
    metadata = {}
    for step, result in enumerate(results):
        use = result.invocation_id
        metadata[use] = {'tool_use_id': use, 'model_iteration': step}
        messages += [
            {'role': 'assistant', 'content': [{'type': 'tool_use', 'id': use, 'name': result.tool_name, 'input': {}}]},
            {'role': 'user', 'content': [{'type': 'tool_result', 'tool_use_id': use, 'content': [
                {'type': 'text', 'text': _tool_result_message_payload(result)}]}]}]
    view, _ = producer_context(messages, results, metadata, history_chars=LIMIT, shortened=shortened)
    return json.dumps(view, ensure_ascii=False)


def program(name, value, status='completed'):
    return ToolResult(name, 'code_mode', status, {'reason': 'code_mode_completed', 'value': value, 'operations': [],
                                                  'session_id': 's' * 36, 'recovery': 'r' * 200})


def table(name, words):
    return program(name, [[f'{words} {number}', f'{number},{number:02d}'] for number in range(10, 60)])


def earlier(count):
    return [ToolResult(f'old{n}', 'memory_search', 'completed', {'note': f'{n} ' + 'x y ' * 700}) for n in range(count)]


@pytest.mark.parametrize('words', ['Reçu du magasin', '店の領収書'])
def test_a_returned_table_stays_whole_for_the_next_steps(words):
    results, shortened = [*earlier(3)], {}
    for count in range(4, 25):
        results.append(earlier(count)[-1])
        view_after(results, shortened)
    results.append(table('table', words))
    for step in range(6):
        results.append(program(f'next{step}', {'note': step}))
        shown = view_after(results, shortened)
        assert all(f'{words} {number}' in shown for number in range(10, 60)), step
    assert len(shown) < len(view_after(earlier(24))) + 6_000


def test_newer_tables_take_the_place_of_older_ones():
    results = [*earlier(24), *(table(f't{n}', f'liste{n}') for n in range(8)), program('last', {'note': 1})]
    shown = view_after(results)
    kept = [n for n in range(8) if all(f'liste{n} {number}' in shown for number in range(10, 60))]
    assert kept and kept == list(range(kept[0], 8)) and kept[0] > 0


def test_failed_empty_and_large_programs_get_no_special_room():
    from nullion.retained_work_context import _archived_lengths, _whole_program_results

    rows = {'failed': program('failed', ['x'], 'failed'), 'empty': program('empty', None), 'big': program('big', ['y']),
            'good': program('good', ['z'])}
    sizes = {'failed': 5_000, 'empty': 5_000, 'big': 9_000, 'good': 5_000}
    whole = _whole_program_results(list(rows), rows, sizes, 5_000)
    assert whole == {'good'}
    assert sum(_archived_lengths(list(rows), whole, sizes, 10_000).values()) <= 10_000


@pytest.mark.parametrize('left', [6_300, 6_999, 7_000, 8_000, 10_000, 10_500])
def test_beside_kept_results_a_new_table_is_whole_or_everything_is_shared_again(left):
    from nullion.retained_work_context import _lengths_beside_kept

    lengths = _lengths_beside_kept(['table'], {'table'}, {'table': 7_000}, {'table': 7_000}, left)
    assert lengths == ({'table': 7_000} if left >= 7_000 else None)


def test_other_new_results_only_share_what_the_table_leaves():
    from nullion.retained_work_context import _lengths_beside_kept

    sizes = {'note': 4_000, 'table': 3_000}
    lengths = _lengths_beside_kept(['note', 'table'], {'table'}, sizes, {'note': 1_000, 'table': 3_000}, 3_900)
    assert lengths == {'table': 3_000, 'note': 900}
    assert _lengths_beside_kept(['note', 'table'], {'table'}, sizes, {'note': 1_000, 'table': 3_000}, 3_899) is None
