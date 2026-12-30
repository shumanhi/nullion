"""When the writer misses something, the website worker follows on the one site that can still hold it."""
import pytest

from nullion.agent_turn.discovery import SITE_WORKER, _operate_named_site
from nullion.tools import ToolRegistry, ToolResult

LIBRARY, OTHER, THIRD = 'https://www.example.org/', 'https://example.com/', 'https://example.net/'
SEARCH, HIT = 'https://www.google.com/search?q=1', 'https://entdecken.example.org/titel?b=1'
OPEN = {'o': {'kind': 'fact', 'required': True, 'status': 'pending', 'description': '本'}}


def _turn(planned, pages, request='本はありますか', call='call'):
    rows = [{'status': 'completed' if shown else 'failed', 'requested_url': asked, **({'page_url': shown} if shown else {}), 'read_kind': 'text'}
            for asked, shown in pages]
    tools = ToolRegistry()
    tools._delegate_tool_names = lambda: {'browser_read_pages', 'browser_run_task'}
    return {'tool_registry': tools, 'user_message': request, 'tool_results': [
        ToolResult('plan', 'request_tool_scope', 'completed', {'evidence_policy': 'fresh', 'capabilities': ['web'],
                                                              'backup_public_pages': planned}, None),
        ToolResult('read', 'browser_read_pages', 'completed', {'status': 'completed', 'result_kind': 'browser_page_collection',
                                                               'documents': [], 'pages': rows}, None)],
        'invocation_metadata': {'plan': {'arguments': {'goal': '本'}, 'tool_use_id': call}}}


@pytest.mark.parametrize(('planned', 'pages', 'reason'), [
    ([LIBRARY], [(LIBRARY, LIBRARY)], 'opened'),
    ([LIBRARY], [(THIRD, THIRD)], 'untried'),
    ([LIBRARY], [(LIBRARY, None)], None),
    # A part of the same website can be hosted elsewhere under its name.
    ([LIBRARY, 'https://example.catalogues.net/suche'], [(HIT, HIT)], 'opened'),
    ([LIBRARY, 'https://other.catalogues.net/suche'], [(HIT, HIT), (THIRD, THIRD)], None),
    # The others were tried and failed, or led elsewhere.
    ([LIBRARY, OTHER], [(HIT, HIT), (OTHER, None)], 'others_failed'),
    ([LIBRARY, OTHER], [(LIBRARY, LIBRARY), (OTHER, THIRD)], 'others_failed'),
    # A hit on a site that nobody planned can hold the rest just as well.
    ([LIBRARY, OTHER], [(SEARCH, SEARCH), (THIRD, THIRD), (LIBRARY, LIBRARY), (OTHER, None)], None),
    # One of them was not tried yet.
    ([LIBRARY, OTHER, THIRD], [(HIT, HIT), (OTHER, None)], None),
    # Every hit that was opened is on one planned site, whatever the other guesses showed.
    ([LIBRARY, OTHER], [(SEARCH, SEARCH), (HIT, HIT), ('https://www.google.com/goto?u=x', 'https://www.google.com/goto?u=x'),
                        (LIBRARY, LIBRARY), (OTHER, OTHER)], 'search_led'),
    ([LIBRARY, OTHER], [(SEARCH, SEARCH), (HIT, HIT), (THIRD, THIRD), (LIBRARY, LIBRARY), (OTHER, OTHER)], None),
    ([LIBRARY, OTHER], [(SEARCH, SEARCH), (LIBRARY, LIBRARY), (OTHER, OTHER)], None),
])
def test_only_the_writer_brings_the_worker_to_the_site_that_is_left(monkeypatch, planned, pages, reason):
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://www.google.com/search?q={searchTerms}')
    step = _operate_named_site(_turn(planned, pages), OPEN, wanted=True)
    assert (step and step['pending_tool_batch'][0]['id'].startswith(f'{SITE_WORKER}{reason}-')) == (reason and True)
    # Without its wish, an opened page never starts the worker.
    assert _operate_named_site(_turn(planned, pages), OPEN) is None


@pytest.mark.parametrize(('planned', 'pages', 'links', 'reason', 'start'), [
    ([LIBRARY], [(LIBRARY, LIBRARY)], [], 'opened', LIBRARY),
    ([LIBRARY, 'https://example.catalogues.net/suche'], [(HIT, HIT)], [], 'opened', HIT),
    # Nobody opened the planned site. The worker starts where another page links to it, or the model chooses.
    ([LIBRARY], [(THIRD, THIRD)], [LIBRARY + 'suche'], 'untried', LIBRARY + 'suche'),
    ([LIBRARY], [(THIRD, THIRD)], [], 'untried', None),
    # It never starts on the site that failed or on one that isn't planned.
    ([OTHER, LIBRARY], [(HIT, HIT), (OTHER, None)], [OTHER + 'a'], 'others_failed', HIT),
    ([OTHER, LIBRARY], [(SEARCH, SEARCH), (HIT, HIT), (LIBRARY, LIBRARY), (OTHER, OTHER)], [], 'search_led', HIT),
])
def test_the_worker_starts_on_the_site_that_is_left(monkeypatch, planned, pages, links, reason, start):
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://www.google.com/search?q={searchTerms}')
    turn = _turn(planned, pages)
    turn['tool_results'][1].output['documents'] = [
        {'url': shown, 'text': '本', 'links': [{'text': 'x', 'url': url} for url in links]} for _, shown in pages if shown]
    scope, *task = _operate_named_site(turn, OPEN, wanted=True)['pending_tool_batch']
    assert scope['id'].startswith(f'{SITE_WORKER}{reason}-')
    assert [call['input']['url'] for call in task] == ([start] if start else [])


def test_a_visit_that_a_later_plan_asked_for_starts_without_the_writers_wish():
    turn = _turn([LIBRARY], [(LIBRARY, LIBRARY)])
    turn['tool_results'].append(ToolResult('later', 'request_tool_scope', 'completed', dict(turn['tool_results'][0].output), None))
    turn['invocation_metadata']['later'] = {'arguments': {'goal': '本', 'required_tool_names': ['browser_run_task']}, 'tool_use_id': 'later'}
    scope, task = _operate_named_site(turn, OPEN)['pending_tool_batch']
    assert scope['id'].startswith(f'{SITE_WORKER}planned-') and (task['name'], task['input']['url']) == ('browser_run_task', LIBRARY)


def test_two_named_sites_that_both_failed_are_the_choice_of_the_model():
    turn = _turn([], [(LIBRARY, None), (OTHER, None)])
    turn['tool_results'][0].output['named_site_search_pages'] = [LIBRARY, OTHER]
    step = _operate_named_site(turn, OPEN)
    assert [call['name'] for call in step['pending_tool_batch']] == ['request_tool_scope']
    assert step['pending_tool_batch'][0]['id'].startswith(SITE_WORKER + 'failed-') and step['public_read_batch'] is None


def test_the_worker_is_planned_only_once():
    # The receipt has an id of its own, so the id of its call counts.
    assert _operate_named_site(_turn([LIBRARY], [(LIBRARY, LIBRARY)], call=SITE_WORKER + 'opened-1'), OPEN, wanted=True) is None


def test_a_worker_that_already_ran_never_starts_again():
    turn = _turn([LIBRARY], [(LIBRARY, LIBRARY)])
    turn['tool_results'].append(ToolResult('orchestrator-1', 'browser_run_task', 'completed', {'goal_status': 'blocked'}, None))
    assert _operate_named_site(turn, OPEN, wanted=True) is None and _operate_named_site(turn, OPEN) is None


def test_an_action_never_comes_through_here():
    assert _operate_named_site(_turn([LIBRARY], [(LIBRARY, LIBRARY)]), {'o': {**OPEN['o'], 'kind': 'action'}}, wanted=True) is None


@pytest.mark.parametrize(('request_text', 'chosen', 'start'), [
    # Two sites opened and a third was never tried, so no code can know which one is meant. The writer says it.
    ('本はありますか', LIBRARY + 'haus', LIBRARY + 'haus'), ('本はありますか', OTHER + 'a', OTHER + 'a'), ('本はありますか', '', None),
    # A page that nobody opened, or one of search results, is never a start.
    ('本はありますか', 'https://fremd.example/', None), ('本はありますか', SEARCH, None),
    # Only a website that the person named counts then.
    ('example.org 本はありますか', LIBRARY + 'haus', LIBRARY + 'haus'), ('example.edu 本はありますか', LIBRARY + 'haus', None),
])
def test_the_writer_says_which_opened_site_it_means(monkeypatch, request_text, chosen, start):
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://www.google.com/search?q={searchTerms}')
    turn = _turn([LIBRARY, THIRD], [(SEARCH, SEARCH), (LIBRARY + 'haus', LIBRARY + 'haus'), (OTHER + 'a', OTHER + 'a')], request=request_text)
    turn['tool_results'][1].output['documents'] = [{'url': url, 'text': '本', 'links': []} for url in (SEARCH, OTHER + 'a', LIBRARY + 'haus')]
    step = _operate_named_site(turn, OPEN, wanted=True, part='本', page=chosen)
    assert (step and [call['input']['url'] for call in step['pending_tool_batch'][1:]]) == (start and [start])
    # Without its wish no page starts the worker.
    assert _operate_named_site(turn, OPEN, page=chosen) is None
