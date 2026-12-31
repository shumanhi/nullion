"""What an official page only links to is opened before the answer goes out, and a question never replaces an answer."""
from types import SimpleNamespace as Row

import pytest
from hypothesis import given, strategies as st

from nullion.agent_turn.discovery import SITE_WORKER, _settle_planned_reads, ask_first, may_ask_first
from nullion.page_answer import PageEvidence, prepare_prose
from nullion.research_budget import research_context
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

PRICES = 'https://bahn.test/dokument/7'
TIMES = 'https://bahn.test/linien/7'


def _registry():
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                            independent_batch=('pages', 'independent_pages')), lambda _: None)
    return tools


FORM = {'name': 'answer', 'description': '', 'input_schema': {}}
OUTCOMES = {'preis': {'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'Preis'}}


def _written(draft, asks, **page):
    address = 'https://bahn.test/preise'
    page = {'url': address, 'text': 'Preise stehen in der Liste.', 'links': [
        {'text': 'Preisliste Linie 7', 'url': PRICES}, {'text': 'Fahrplan Linie 7', 'url': TIMES}], **page}
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'status': 'completed', 'result_kind': 'browser_page_collection', 'documents': [page],
        'pages': [{'status': 'completed', 'requested_url': address, 'page_url': address, 'read_kind': 'text'}]}, None)
    evidence = PageEvidence([read])
    request = prepare_prose({'tools': [FORM], 'system': ''}, FORM, outcomes=OUTCOMES, evidence=evidence, native={'r': read}, ask_first=asks)
    request.decode({'content': [{'type': 'tool_use', 'id': 'a', 'name': 'answer', 'input': {'answer': '', 'outcomes': [], **draft}}]})
    return evidence, request.options['tools'][0]['input_schema']


@pytest.mark.parametrize('draft, asks, urls, query', [
    ({'open_first': ['P1-1']}, ('link', 'search'), [PRICES], []),
    ({'open_first': ['P1-2', 'P1-1', 'P9-9']}, ('link',), [TIMES, PRICES], []),
    ({'open_first': [], 'search_first': ['Preis ' * 60, ' ', 7, 'Wetter']}, ('link', 'search'), [], [('Preis ' * 60)[:160].strip()]),
    # A written answer goes out. It never waits for another page.
    ({'open_first': ['P1-1'], 'search_first': ['Preis'], 'answer': 'Der Preis ist offen.'}, ('link', 'search'), [], []),
    # Only what was offered counts, so the number of rounds stays limited.
    ({'open_first': ['P1-1']}, ('search',), [], []), ({'open_first': ['P1-1'], 'search_first': ['Preis', 'Wetter']}, ('search',), [], ['Preis', 'Wetter']),
    ({'open_first': ['P1-1'], 'search_first': ['Preis'], 'find_on_site_first': 'Preis'}, (), [], [])])
def test_the_writer_asks_for_what_is_missing_only_before_it_writes(draft, asks, urls, query):
    evidence, form = _written(draft, asks)
    assert (evidence.open_first, evidence.search_first) == (urls, query)
    assert form['required'][:len(asks) + 2 * bool(asks)] == [*(['pages_answer', 'asked_words'] if asks else ()), *({'link': 'open_first', 'search': 'search_first'}[ask] for ask in asks)]
    assert not evidence.site_first and _written({'find_on_site_first': ' Preis  Linie 7 '}, ('site',))[0].site_first == 'Preis Linie 7'
    assert not any(_written({'find_on_site_first': nothing}, ('site',))[0].asks_first for nothing in ('', ' ', True, None, ['Preis']))


def test_the_writer_names_the_site_by_a_page_it_was_shown():
    evidence, form = _written({'find_on_site_first': 'Preis', 'site_page': 'P1'}, ('site',))
    assert evidence.site_page == 'https://bahn.test/preise' and form['properties']['site_page']['enum'] == ['P1', '']
    for draft in ({'find_on_site_first': 'Preis', 'site_page': 'P9'}, {'find_on_site_first': 'Preis', 'site_page': ['P1']}, {'site_page': 'P1'}):
        assert _written(draft, ('site',))[0].site_page == ''
    assert 'site_page' not in _written({}, ('link',))[1]['properties']


@pytest.mark.parametrize('asks, links, told', [(('link', 'site'), True, True), (('site',), True, False), (('link', 'site'), False, False)])
def test_a_shown_link_comes_before_the_website(asks, links, told):
    """Only while a link can still be asked for. Without one, using the website is the way that is left."""
    from nullion.page_answer import _LINK_BEFORE_SITE

    _, form = _written({}, asks, **({} if links else {'links': []}))
    assert ('open_first' in form['properties']) == told
    assert form['properties']['find_on_site_first']['description'].endswith(_LINK_BEFORE_SITE) == told


def _site_turn(*results, **extra):
    """A question about one named site whose first page is open but leaves the answer open."""
    site = 'https://bahn.test/'
    scope = ToolResult('plan', 'request_tool_scope', 'completed', {'evidence_policy': 'fresh', 'capabilities': ['web']}, None)
    read = ToolResult('first', 'browser_read_pages', 'completed', {
        'status': 'completed', 'result_kind': 'browser_page_collection', 'documents': [],
        'pages': [{'status': 'completed', 'requested_url': site, 'page_url': site, 'read_kind': 'text'}]}, None)
    tools = _registry()
    tools._delegate_tool_names = lambda: {'browser_read_pages', 'browser_run_task'}
    return {'tool_registry': tools, 'tool_results': [scope, read, *results], 'user_message': 'bahn.test Preis nach Garrison?',
            'invocation_metadata': {'plan': {'arguments': {'goal': 'Preis'}}}, **extra}


def _step(turn, budget, chosen=(), look_up=None):
    """What the writer asked for: these links, this search, or else the use of the website itself."""
    step = ask_first(turn, chosen, look_up and [look_up], budget, site='' if chosen or look_up else 'Preis', outcomes=OUTCOMES)
    return step if step.get('pending_tool_batch') else None


def test_the_worker_uses_the_website_once_and_only_if_the_writer_wants_it():
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        assert _started(_step(_site_turn(), budget)) == 'https://bahn.test/'
        step = _step(_site_turn(), budget, (PRICES,))
        call = step['pending_tool_batch'][0]
        assert call['name'] == 'browser_read_pages' and [page['url'] for page in call['input']['pages']] == [PRICES]
        budget.read_again()
        budget.finish_research('planned_reads_complete')
        # The link settled nothing, so the site itself can still be used, but never a second time.
        tried = ToolResult('second', 'browser_read_pages', 'completed', {
            'status': 'completed', 'result_kind': 'browser_page_collection', 'documents': [],
            'pages': [{'status': 'completed', 'requested_url': PRICES, 'page_url': PRICES, 'read_kind': 'text'}]}, None)
        # The same page is never read twice, and the writer can't ask again.
        assert ask_first(_site_turn(tried), (PRICES,), (), budget) == {'extra_looks': ('link',) * 3}
        worker = _step(_site_turn(tried, extra_looks=step['extra_looks']), budget)
        assert _started(worker)
        planned = ToolResult('again', 'request_tool_scope', 'completed', {'evidence_policy': 'fresh', 'capabilities': ['web']}, None)
        turn = _site_turn(planned, tried, extra_looks=('link',))
        turn['invocation_metadata']['again'] = {'tool_use_id': worker['pending_tool_batch'][0]['id'], 'arguments': {'goal': 'Preis'}}
        assert _step(turn, budget) is None


def _started(step):
    """Where the worker starts. Its scope and its task go out as one planned read, so no model plans them again."""
    scope, task = step['pending_tool_batch']
    assert (scope['name'], task['name']) == ('request_tool_scope', 'browser_run_task')
    assert step['public_read_batch'] == ('linked', (scope['id'], task['id'])) and scope['id'].startswith(SITE_WORKER)
    assert scope['input'] == {'goal': 'Preis', 'site_values': ['Preis']} and 'Preis' in task['input']['task']
    assert all(part in task['input']['task'] for part in ('which setting differs', 'Dates are not such a setting'))  # One stuck control must not end the visit without anything.
    assert task['input']['execution_kind'] == 'adaptive_interaction' and task['input']['max_steps'] > 1
    return task['input']['url']


HOME, PLAN, LINES = 'https://www.example.com/', 'https://dateien.example.com/plan', 'https://www.example.com/linien'
OTHER = 'https://www.example.org/'


def _read(pages):
    """Opened pages with their links. PLAN is a PDF without an ending in its address, and None stands for a page that failed."""
    return ToolResult('first', 'browser_read_pages', 'completed', {
        'status': 'completed', 'result_kind': 'browser_page_collection',
        'documents': [{'url': url, 'text': 'Preis', 'links': [{'text': 'x', 'url': link} for link in links],
                       **({'pdf_pages': 2} if url == PLAN else {})}
                      for url, links in pages.items() if links is not None],
        'pages': [{'status': 'failed' if links is None else 'completed', 'requested_url': url, 'read_kind': 'text',
                   **({} if links is None else {'page_url': url})} for url, links in pages.items()]}, None)


@pytest.mark.parametrize('searched', [False, True])
@pytest.mark.parametrize('request_text, plan, pages, start', [
    ('example.com Preis?', {}, {PLAN: [], LINES: [PLAN]}, LINES),
    # The page of an app can have no links at all.
    ('example.com Preis?', {}, {PLAN: [], LINES: []}, LINES),
    # A document leads nowhere. The worker then takes the shortest link that was seen, never an address that wasn't.
    ('example.com Preis?', {}, {PLAN: [], 'https://suche.example.org/': [PLAN, HOME + 'x.pdf', LINES + '/7', LINES]}, LINES),
    ('Preis?', {'backup_public_pages': [HOME + 'suche']}, {PLAN: []}, 'scope'),
    # An address that does something when it opens is never the start, wherever it was seen.
    ('example.com Preis?', {}, {PLAN: [HOME + 'logout', HOME + 'cart?add-to-cart=5', HOME + 'fahrplan/suche']}, HOME + 'fahrplan/suche'),
    ('example.com Preis?', {}, {PLAN: [HOME + 'logout'], HOME + 'cart': [HOME + 'cart?add-to-cart=5']}, 'scope'),
    # Two named websites are the model's choice.
    ('example.com oder example.org Preis?', {}, {LINES: [HOME], OTHER: [LINES]}, 'scope'),
    ('Preis?', {'backup_public_pages': [HOME + 'suche']}, {PLAN: [], HOME: [LINES]}, HOME),
    # Named pages that all failed are one website, or the model chooses.
    ('Preis?', {'named_site_search_pages': [HOME + 'suche']}, {HOME + 'suche': None, OTHER: [LINES]}, LINES),
    ('Preis?', {'named_site_search_pages': [HOME, OTHER]}, {HOME: None, OTHER: None}, 'scope'),
    # Several planned sites, an address with a path and a site that never opened ask for no visit.
    ('Preis?', {'backup_public_pages': [HOME, OTHER]}, {LINES: [HOME], OTHER: [LINES]}, None),
    ('https://www.example.com/linien Preis?', {}, {LINES: [HOME]}, None),
    ('example.com Preis?', {}, {OTHER: [HOME]}, None),
])
def test_the_worker_starts_on_an_observed_page(request_text, plan, pages, start, searched):
    from nullion.plugins.browser_plugin.browser_reads import observed_interaction_url

    turn = _site_turn()
    turn['user_message'] = request_text
    turn['tool_results'][0].output.update(plan)
    turn['tool_results'][1] = _read(pages)
    if searched:
        turn['tool_results'].append(ToolResult('search', 'web_search', 'completed', {
            'result_kind': 'public_search_results', 'results': [{'url': PLAN, 'title': 'Plan'}]}, None))
    with research_context() as budget:
        budget.activate()
        step = _step(turn, budget)
    if start in (None, 'scope'):
        # The scope alone lets the model choose the start.
        assert [call['name'] for call in (step or {}).get('pending_tool_batch', ())] == (['request_tool_scope'] if start else [])
        assert not step or step['public_read_batch'] is None
        return
    assert _started(step) == start and observed_interaction_url(start, request=request_text, results=turn['tool_results'])


def test_the_worker_gets_only_what_is_still_open():
    done = {'wetter': {'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'Wetter'}}
    with research_context() as budget:
        budget.activate()
        step = ask_first(_site_turn(), (), (), budget, site='Preis', outcomes=OUTCOMES | done)
        assert _started(step) and 'Wetter' not in str(step['pending_tool_batch'])


@pytest.mark.parametrize('worked', ['completed', 'failed'])
@pytest.mark.parametrize('recovered', [False, True])
def test_whatever_the_worker_brings_goes_to_the_writer(worked, recovered):
    """A failed visit also opens a wider scope for its recovery. That extra receipt never keeps the writer waiting."""
    turn = _site_turn()
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        step = _step(turn, budget)
        budget.read_again()
        calls = {'scope': step['pending_tool_batch'][0]['id'], 'work': step['pending_tool_batch'][1]['id']}
        plan = {'evidence_policy': 'fresh', 'capabilities': ['web']}
        receipts = [ToolResult('scope', 'request_tool_scope', 'completed', plan, None),
                    ToolResult('work', 'browser_run_task', worked, {'result_kind': 'source_observations', 'observations': []},
                               None if worked == 'completed' else 'broken'),
                    *([ToolResult('wider', 'request_tool_scope', 'completed', plan, None)] if recovered else [])]
        turn['tool_results'] += receipts
        turn['invocation_metadata'] |= {name: {'tool_use_id': call} for name, call in calls.items()}
        turn['public_read_batch'] = step['public_read_batch']
        updates = {}
        _settle_planned_reads(turn, receipts, Row(outcomes=OUTCOMES), updates, ())
        assert budget.reason == 'planned_reads_complete' and not updates.get('pending_tool_batch')
        # Without the worker's own receipt the visit is not over.
        budget.read_again()
        _settle_planned_reads(turn, [row for row in receipts if row.invocation_id != 'work'], Row(outcomes=OUTCOMES), {}, ())
        assert budget.reason is None


def test_the_pages_already_read_are_searched_before_the_website_is_used():
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        turn = _site_turn()
        first = ask_first(turn, (), (), budget, site='Preis Garrison', saved=True, outcomes=OUTCOMES)
        assert first == {'extra_looks': ('saved',), 'missing_part': 'Preis Garrison'}
        # It still misses the part, so the worker looks for that part only, and the places are not shown again.
        again = ask_first({**turn, **first}, (), (), budget, site='Preis Garrison', saved=True, outcomes=OUTCOMES)
        scope, worker = again['pending_tool_batch']
        assert scope['input']['site_values'] == ['Preis Garrison'] and worker['input']['task'].endswith('- Preis Garrison')
        assert again['missing_part'] == '' == ask_first({**turn, **first}, (PRICES,), (), budget)['missing_part']
        assert again['extra_looks'] == ('saved', 'site')


@pytest.mark.parametrize('request_text, wanted', [('bahn.test Preis?', 'Preis'), ('bahn.test Preis ab Hausnummer 4711?', 'Bus Hausnummer 4711')])
def test_a_saved_private_number_never_reaches_the_website(request_text, wanted):
    turn = _site_turn(tool_flow_context={'user_profile_context': 'Hausnummer 4711'}, user_message=request_text)
    with research_context() as budget:
        budget.activate()
        scope, worker = ask_first(turn, (), (), budget, site='Bus Hausnummer 4711', outcomes=OUTCOMES)['pending_tool_batch']
    assert scope['input']['site_values'] == [wanted] and worker['input']['task'].endswith('- ' + wanted)


def _evidence(text, address='https://bahn.test/fahrplan'):
    return PageEvidence([ToolResult('r', 'browser_read_pages', 'completed', {
        'status': 'completed', 'result_kind': 'browser_page_collection', 'documents': [{'url': address, 'text': text}],
        'pages': [{'status': 'completed', 'requested_url': address, 'page_url': address, 'read_kind': 'text'}]}, None)])


@pytest.mark.parametrize('part, there', [
    ('Sonderzug Garrison Silvester', True), ('SONDERZÜGE an Silvester', True), ('Garrison Preis', False), ('Fahrradmitnahme Kosten Gruppen', False), ('', False), ('?', False)])
def test_a_missing_part_is_found_far_behind_the_beginning_of_a_page(part, there):
    place = 'Sonderzug nach Garrison: an Silvester um 23:10 Uhr.'
    text = 'Linie 7 fährt stündlich.\n\n' * 9000 + place
    pages = _evidence(text)
    assert bool(pages.places_of(part)) is there
    shown = pages.places_message(part)
    assert (place in shown) is there and bool(shown) is there
    # The results page of a search repeats the searched words and says nothing about them.
    assert not _evidence(text, 'https://www.bing.com/search?q=Sonderzug+Garrison+Silvester').places_of(part)


def _place_is_exact(before, words, after):
    text = ' '.join([*before, *words, *after])
    for page, whole, start, end in _evidence(text).places_of(' '.join(words)):
        assert whole == text and text[start:end] and 2 * sum(word in text[start:end] for word in words) >= len(words)
    assert _evidence(text).places_of(' '.join(words)) and not _evidence(' '.join([*before, *after]) or 'x').places_of(' '.join(words))


@given(st.lists(st.sampled_from(['alt', 'blau', '電車', '7']), max_size=400),
       st.lists(st.sampled_from(['Garrison', 'Silvester', 'Sonderzug', '特急', '2026']), min_size=1, max_size=5, unique=True),
       st.lists(st.sampled_from(['alt', 'blau', '電車', '7']), max_size=400))
def test_a_place_is_always_an_exact_piece_of_its_page(before, words, after):
    _place_is_exact(before, words, after)


@pytest.mark.parametrize('saved', [True, False])
def test_only_the_writer_runs_again_when_nothing_new_is_read(saved):
    """The step before still has its calls in the state. They must not run a second time."""
    from nullion.agent_turn.reply import _ResearchReply

    pages = _evidence('Sonderzug Garrison' if saved else 'Linie 7')
    pages.site_first = 'Sonderzug Garrison'
    tools = _registry()
    turn = Row(state={}, results=[], registry=tools, budget=None, checkpoint=Row(outcomes=OUTCOMES))
    seen = []
    step = _ResearchReply._ask_first(Row(prepared=Row(turn=turn), _progress=lambda: {}, _record=lambda *_, **more: seen.append(more['next_step'])), pages)
    assert step['completion_recovery_pending'] is True and 'content' not in step
    assert (step.get('missing_part', ''), step['extra_looks'], seen) == (('Sonderzug Garrison', ('saved',), ['saved_pages']) if saved else ('', ('site',), ['ask_first']))


def test_no_part_of_a_secret_and_no_boundary_is_shown_with_a_place():
    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END

    shown = _evidence(f'Sonderzug Garrison {UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END} password=hunter2hunter2').places_message('Sonderzug Garrison')
    assert 'hunter2' not in shown and shown.count(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END) == 1


def _asks(budget, looks=(), results=(), *, job=False, action=None, scope=None):
    from nullion.agent_turn.writer import answer_stands_alone

    turn = Row(state={'extra_looks': looks, 'tool_flow_context': {'scheduled_task_run': True} if job else {}},
               results=results, usage={}, budget=budget, max_iterations=None, iterations=1,
               registry=ToolRegistry(), checkpoint=Row(outcomes=OUTCOMES))
    return may_ask_first(turn, scope or {'evidence_policy': 'fresh'}) if answer_stands_alone(
        turn, Row(sections=None, required_action=action)) else ()


def test_what_no_shown_link_answers_is_searched_once_and_its_find_may_lead_one_link_further(monkeypatch):
    from nullion.plugins.browser_plugin import browser_config

    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://suche.test/finden?q={searchTerms}')
    monkeypatch.setattr(browser_config, '_refused_until', {})
    turn = {'tool_registry': _registry(), 'tool_results': [], 'user_message': 'Preis nach Garrison?'}
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        step = _step(turn, budget, look_up='Fahrpreis Garrison 2026')
        address = step['pending_tool_batch'][0]['input']['pages'][0]['url']
        # Its results are opened like those of a planned search.
        assert address == 'https://suche.test/finden?q=Fahrpreis+Garrison+2026' and step['public_search_pages'] == (address,)
        budget.read_again()
        budget.finish_research('planned_reads_complete')
        after = step['extra_looks']
        assert _asks(budget, after) == ('link',) and _step({**turn, 'extra_looks': after}, budget, (PRICES,))['extra_looks'] == ('search', 'link')
        assert _asks(budget) == ('link', 'search')
        monkeypatch.setattr(type(budget), 'second_round_over', lambda self: True)
        # Time ends the search for more, never the page that the writer itself points to.
        assert _asks(budget) == ('link',) and _asks(budget, ('link',) * 3) == ()


def _listed(draft, asks=('link',), picks=False, person='', **options):
    from nullion.page_answer import prepare_items
    from nullion.request_outcomes import research_answer_definition
    from tests.test_page_answer import page, plan, read

    outcomes = plan({'id': 'preis', 'kind': 'fact', 'label': 'Preis', 'required': True}, allow_alternative_items=picks)
    tool, result = research_answer_definition(Row(outcomes=outcomes)), read(page('Haus Nord', links=[
        (f'https://haus.test/{number}', f'Preise {number}') for number in range(30)]))
    evidence = PageEvidence([result], person=person)
    request = prepare_items({'tools': [tool], 'system': '', 'messages': []}, tool, outcomes=outcomes, evidence=evidence,
                            native={result.invocation_id: result}, ask_first=asks, **options)
    reply = request.decode({'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'a', 'name': tool['name'], 'input': draft}]})
    return evidence, request.options['tools'][0]['input_schema'], reply['content'][0]['input']


def test_a_list_can_name_many_links_before_it_is_written():
    from nullion.page_answer import MAX_LINKS

    evidence, form, sent = _listed({'open_first': [7, 'P9-9', *(f'P1-{number}' for number in range(1, 31))], 'items': []})
    assert next(iter(form['properties'])) == form['required'][0] == 'open_first'
    assert evidence.asks_first and evidence.open_first[0].startswith('https://haus.test/') and len(evidence.open_first) == MAX_LINKS - 2
    assert sent == {'items': []}


@pytest.mark.parametrize('draft, asks, options', [
    # A written list goes out. Without links to ask for, or while the form only looks for sources, the field is not offered.
    ({'open_first': ['P1-1'], 'items': [{'outcome': 'list', 'name': 'Haus Nord'}]}, ('link',), {}), ({'open_first': ['P1-1'], 'items': []}, (), {}),
    ({'open_first': ['P1-1'], 'items': []}, ('link',), {'search_only': True}), ({'open_first': ['P1-1'], 'items': []}, ('link',), {'picks': True}), ({'open_first': 'P1-1', 'items': []}, ('link',), {})])
def test_nothing_is_opened_for_a_written_list_or_without_the_field(draft, asks, options):
    evidence, form, sent = _listed(draft, asks, **options)
    assert not evidence.asks_first and 'open_first' not in sent and ('open_first' in form['properties']) == (bool(asks) and not options)


ASKED = {'asked_words': 'Preis am 3. Mai', 'site_page': 'P1'}


@pytest.mark.parametrize('person, asked', [('Hotels mit Preis am 3. Mai', 'Preis am 3. Mai'), ('5月3日のホテルの料金は', '5月3日のホテルの料金')])
@pytest.mark.parametrize('options', [{}, {'picks': True}, {'review': True}])
def test_a_list_can_ask_for_one_visit_that_enters_the_dates(person, asked, options):
    # Picks and a review of the items can ask for it too: no page says the value before the dates are entered.
    evidence, form, sent = _listed({**ASKED, 'asked_words': asked, 'find_on_site_first': f' {asked}  · Haus Nord ', 'items': []}, ('site',),
                                   person=person, **options)
    assert form['properties']['site_page']['enum'] == ['P1', ''] and 'open_first' not in form['properties']
    assert {'find_on_site_first', 'site_page'} <= set(form['required'])
    assert evidence.asks_first and evidence.more_wanted and sent == {'items': []}
    assert evidence.site_first == f'{asked} · Haus Nord' and evidence.site_page == evidence.pages[0].url


def test_a_list_visits_no_website_for_what_nobody_asked_or_once_it_is_written():
    wish = {**ASKED, 'find_on_site_first': 'Preis am 3. Mai'}
    evidence, *_ = _listed({**wish, 'items': []}, ('site',), person='Hotels in der Nähe')
    assert not evidence.more_wanted
    evidence, _, sent = _listed({**wish, 'items': [{'outcome': 'list', 'name': 'Haus Nord'}]}, ('site',), person='Hotels mit Preis am 3. Mai')
    assert not evidence.asks_first and not {'find_on_site_first', 'site_page', 'pages_answer', 'asked_words'} & set(sent)
    # Every list carries these fields, so they stay short.
    fields = _listed({'items': []}, ('site',))[1]['properties']
    assert sum(len(str(fields[name])) for name in ('find_on_site_first', 'site_page', 'asked_words')) < 1100 and 'pages_answer' not in fields
    # A round that plans searches sees no pages, so it can't choose a website.
    assert 'site_page' not in _listed({**wish, 'items': []}, ('site',), person='Hotels mit Preis am 3. Mai', search_only=True)[1]['properties']


def test_a_visit_nobody_asked_for_gives_way_to_what_else_the_writer_wants():
    wish = {**ASKED, 'find_on_site_first': 'Preis am 3. Mai', 'items': []}
    evidence, *_ = _listed({**wish, 'open_first': ['P1-1']}, ('link', 'site'), person='Hotels in der Nähe')
    assert evidence.asks_first and evidence.more_wanted and evidence.open_first and not evidence.site_first
    evidence, *_ = _listed(wish, ('site',), person='Hotels in der Nähe', review=True)
    assert not evidence.asks_first


def test_a_list_asks_once_and_only_before_its_second_round():
    from nullion.research_budget import ROUND_PLANNED

    turn = Row(state={}, results=(), usage={}, max_iterations=None, iterations=1, registry=None, checkpoint=Row(outcomes={}))
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        turn.budget = budget
        assert may_ask_first(turn, {'evidence_policy': 'fresh'}, itemized=True) == ('link',)
        turn.state = {'extra_looks': ('link',)}
        assert may_ask_first(turn, {'evidence_policy': 'fresh'}, itemized=True) == ()
        turn.state = {}
        budget.continue_second_round(ROUND_PLANNED)
        assert may_ask_first(turn, {'evidence_policy': 'fresh'}, itemized=True) == ()


def test_every_open_part_is_asked_for_in_one_step(monkeypatch):
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://suche.test/finden?q={searchTerms}')
    turn = {'tool_registry': _registry(), 'tool_results': [], 'user_message': 'Preis nach Garrison und das Wetter dort?'}
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        step = ask_first(turn, (PRICES,), ['Wetter Garrison Mittwoch', 'Fahrplan Garrison'], budget)
        (call,), searches = step['pending_tool_batch'], step['public_search_pages']
        assert [page['url'] for page in call['input']['pages']] == [PRICES, *searches] and len(searches) == 2
        assert step['public_read_batch'] == ('sources', (call['id'],)) and step['extra_looks'] == ('link', 'search')


def test_a_search_never_carries_a_private_number(monkeypatch):
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://suche.test/finden?q={searchTerms}')
    turn = {'tool_registry': _registry(), 'tool_results': [], 'user_message': 'Bus?',
            'tool_flow_context': {'user_profile_context': 'Hausnummer 4711'}}
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        assert _step(turn, budget, look_up='Bus Hausnummer 4711') is None


def test_a_draft_beside_private_reads_starts_no_search(monkeypatch):
    from nullion.agent_turn.discovery import _only_public_results

    def rows(*names):
        return [ToolResult(name, name, 'completed', {}, None) for name in names]

    assert _only_public_results(rows('request_tool_scope', 'browser_read_pages', 'weather_forecast', 'code_mode'))
    for private in ('email_search', 'calendar_list', 'file_read', 'inspect_retained_evidence', 'terminal_exec'):
        assert not _only_public_results(rows('browser_read_pages', private))


@pytest.mark.parametrize('looked_into, public', [(['page'], True), (['page', 'mail'], False), (['earlier chat'], False), ([], False)])
def test_looking_into_an_opened_page_again_does_not_block_the_search(looked_into, public):
    from nullion.agent_turn.discovery import _only_public_results

    page = ToolResult('page', 'browser_read_pages', 'completed', {}, None)
    look = ToolResult('look', 'inspect_retained_evidence', 'completed', {'windows': [{'invocation_id': name} for name in looked_into]}, None)
    assert _only_public_results([page, look]) is public
    assert not _only_public_results([page, look, ToolResult('mail', 'email_search', 'completed', {}, None)])


def test_a_timetable_and_its_price_list_are_opened_one_after_the_other_but_not_without_end():
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        looks = ()
        for number in range(3):
            assert 'link' in _asks(budget, looks)
            looks = _step(_site_turn(extra_looks=looks), budget, (f'https://bahn.test/dokument/{number}',))['extra_looks']
            budget.read_again()
            budget.finish_research('planned_reads_complete')
        assert 'link' not in _asks(budget, looks)


def test_only_an_answer_that_stands_alone_can_wait_for_a_page():
    mail = ToolResult('mail', 'email_search', 'completed', {}, None)
    with research_context() as budget:
        assert _asks(budget) == ('link', 'search') and _asks(budget, job=True) == _asks(budget, action='reminder') == ()
        assert _asks(budget, scope={'evidence_policy': 'retained'}) == _asks(budget, scope={'public_source_scope': 'supplied_only'}) == ()
        # The words of a search could come from the mail.
        assert _asks(budget, results=[mail]) == ('link',)


def test_a_written_answer_can_name_a_page_for_each_of_many_things():
    from nullion.page_answer import MAX_LINKS

    links = [{'text': f'Haus {number}', 'url': f'https://bahn.test/haus/{number}'} for number in range(30)]
    evidence, form = _written({'open_first': [f'P1-{number}' for number in range(1, 31)]}, ('link',), links=links)
    assert form['properties']['open_first']['maxItems'] == len(evidence.open_first) == MAX_LINKS
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        step = _step(_site_turn(), budget, evidence.open_first)
        # They go out together, in as many batches as the browser needs, and count as one look.
        assert [page['url'] for call in step['pending_tool_batch'] for page in call['input']['pages']] == evidence.open_first
        assert step['extra_looks'] == ('link',) and step['public_read_batch'] == ('linked', tuple(call['id'] for call in step['pending_tool_batch']))
