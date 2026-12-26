"""Opt-in, real-provider research acceptance through the stage composer."""
import json
import os
from pathlib import Path
import re

import pytest

from tests.e2e.test_live_stage_web_matrix import catalogue, live_web
from tests.e2e.test_live_stage_code_mode import _submit

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E') != '1', reason='Explicit live stage acceptance')


def _research_events(live_web, event_type):
    from urllib.request import Request, urlopen
    from urllib.parse import urlencode
    from scripts.live_stage_http import read_json
    settings = json.loads(Path(os.environ['NULLION_LIVE_NATIVE_EVIDENCE_CONNECTION']).read_text())
    request = Request('http://host.docker.internal:'+str(settings['port'])+'/conversation-events?'+
        urlencode({'conversation_id':live_web[4], 'event_type':event_type}),
        headers={'Authorization':'Bearer '+settings['token']})
    return read_json(request, timeout=15, opener=urlopen)['events']


def _research_budget(live_web):
    events = _research_events(live_web, 'conversation.research_budget')
    assert events, 'Research must have a durable request budget receipt'
    budget = events[-1]
    assert budget['usage']['research_native_calls'] <= budget['limits']['native_calls']
    assert budget['usage']['research_model_calls'] <= budget['limits']['model_calls']
    return budget


@pytest.mark.skipif(not os.environ.get('NULLION_LIVE_OBSERVATION_CDP_URL'), reason='Desktop tab observation endpoint required')
def test_live_stage_research_releases_only_its_desktop_tabs(live_web, record_property):
    from urllib.request import Request, urlopen
    endpoint = os.environ['NULLION_LIVE_OBSERVATION_CDP_URL'].rstrip('/')
    def targets():
        with urlopen(Request(endpoint+'/json/list', headers={'Host': '127.0.0.1'}), timeout=5) as response:
            return {row['id']: row.get('url', '') for row in json.load(response) if row.get('type') == 'page'}
    before = targets()
    response, turn, elapsed = _submit(live_web,
        'Use browser_open, then browser_navigate and browser_extract_text on https://example.com and report the page title. '
        'This is research for this answer; no browser handoff or screenshot is needed.', timeout=120)
    after = targets()
    results = turn.get('tool_results') or []
    assert any(r['tool_name'] in {'browser_navigate', 'browser_read_pages'} and r['status'] == 'completed'
        for r in results), results
    assert not any(r['tool_name'] == 'browser_close' for r in results), 'Prove runtime cleanup without a model close call'
    assert 'example domain' in response['text'].lower(), response
    assert turn.get('response_fulfilled') is True
    assert after == before, {'before': before, 'after': after}
    target = Path(os.environ['NULLION_LIVE_EVIDENCE_DIR'])
    target.mkdir(parents=True, exist_ok=True)
    (target/'browser-cleanup.json').write_text(json.dumps({'before': before, 'after': after,
        'response': response, 'turn': turn, 'elapsed_ms': elapsed}, indent=2))
    live_web[0].screenshot(path=str(target/'browser-cleanup.png'), full_page=True)
    record_property('browser_cleanup_seconds', elapsed/1000)


@pytest.mark.parametrize('prompt', [
    pytest.param('What movies are playing in the theater tomorrow', id='movie-showtimes'),
    pytest.param('Recommend me new restaurants around me', id='nearby-openings'),
    pytest.param('Where can i get some indian food?', id='nearby-food'),
    pytest.param('What is happening in nyc tonight? Any gay events?', id='event-directory'),
    pytest.param('Find true crime documentary on netflix to watch that are recently added', id='documentary'),
    pytest.param('Recomiéndame algunos museos de Nueva York para visitar este fin de semana, con enlaces oficiales.', id='museums'),
])
def test_live_stage_bounded_research_delivers_without_unnecessary_expansion(live_web, prompt, record_property, request):
    response, turn, elapsed = _submit(live_web, prompt, timeout=180)
    results = turn.get('tool_results') or []
    clarification_turn_id = None
    choices = turn.get('numbered_choices') or ()
    if not results and not turn.get('response_fulfilled') and len(choices) >= 2:
        # A clarification can explicitly record an unfulfilled goal.
        # Require a real choice and keep both turns in the same acceptance check.
        assert all(f'{i}. {label}' in response['text'] for i, label in enumerate(choices, 1)), response
        clarification_turn_id = turn['turn_id']
        response, turn, followup_elapsed = _submit(live_web, '2', timeout=180)
        assert turn.get('parent_turn_id') == clarification_turn_id, turn.get('parent_turn_id')
        elapsed += followup_elapsed
        results = turn.get('tool_results') or []
    from nullion.search_coverage import BROWSER_PAGE_READERS
    external = [r for r in results if r['tool_name'] in BROWSER_PAGE_READERS | {'browser_navigate', 'web_search', 'web_fetch'}]
    page_count = 0
    for row in external:
        if row['tool_name'] not in BROWSER_PAGE_READERS:
            continue
        output = row.get('output') or {}
        if 'completed_pages' in output:
            page_count += output['completed_pages']
        elif isinstance(output.get('preview'), str):
            # Compatibility with installed durable audit previews; live facts
            # are still checked in the native completed receipt, never prose.
            import re
            match = re.search(r'"completed_pages":\s*(\d+)', output['preview'])
            assert match, output
            page_count += int(match[1])
    evidence = _research_events(live_web, 'conversation.research_items_verified')
    packets = [event['compact_research_projection']
               for event in _research_events(live_web, 'conversation.model_timing')
               if (event.get('compact_research_projection') or {}).get('offered_candidate_titles') is not None]
    proof = {'prompt': prompt, 'elapsed_ms': elapsed, 'page_reads': page_count, 'turn': turn, 'response': response,
        'packets': [{key: packet.get(key) for key in ('evidence_packet_limit', 'offered_candidate_titles',
                     'projected_scheduled_records', 'proposed_items', 'shaped_items',
                     'captured_candidate_titles', 'proposed_candidate_positions', 'writer_submission_state', 'writer_batch_full',
                     'writer_missing_titles', 'writer_item_shape_rejections')} for packet in packets],
        'case_id': request.node.callspec.id, 'reviews': evidence,
        'decisions': _research_events(live_web, 'conversation.research_next_step'),
        'research_budget': _research_budget(live_web),
        'clarification_turn_id': clarification_turn_id}
    target = Path(os.environ['NULLION_LIVE_EVIDENCE_DIR'])
    target.mkdir(parents=True, exist_ok=True)
    import hashlib
    name = hashlib.sha256(prompt.encode()).hexdigest()[:12]
    (target/f'research-{name}.json').write_text(json.dumps(proof, ensure_ascii=False, indent=2))
    live_web[0].screenshot(path=str(target/f'research-{name}.png'), full_page=True)
    assert_research_reply(proof, record_property)


def assert_research_reply(proof, record_property):
    """Run identical delivery checks on the live reply and its local recording."""
    turn, response, evidence = proof['turn'], proof['response'], proof['reviews']
    results = turn.get('tool_results') or []
    elapsed, page_count = proof['elapsed_ms'], proof['page_reads']
    from nullion.search_coverage import BROWSER_PAGE_READERS
    external = [r for r in results if r['tool_name'] in BROWSER_PAGE_READERS | {'browser_navigate', 'web_search', 'web_fetch'}]
    assert external, turn
    assert response['text'].strip() and 'http' in response['text'], response
    assert any(r['status'] == 'completed' for r in external)
    assert not any(r['tool_name'] == 'inspect_retained_evidence' and r['status'] == 'failed' for r in results), results
    # A linked event or restaurant may repeat a name, never the full source
    # page as a scalar field. Inspect the actual rendered reply after saving it.
    lines = [line.strip() for line in response['text'].splitlines() if line.strip()]
    assert max(map(len, lines)) < 1500
    from urllib.parse import urlsplit
    import mistune
    from nullion.search_coverage import search_term

    def walk(nodes):
        for node in nodes:
            yield node
            yield from walk(node.get("children", ()))

    nodes = list(walk(mistune.create_markdown(renderer="ast")(response['text'])))
    visible = [node for node in nodes if node['type'] in ('strong', 'text', 'link')]
    assert visible and visible[0]['type'] == 'strong', response['text']
    links = [node['attrs']['url'] for node in visible if node['type'] == 'link']
    destinations = {url for url in links if urlsplit(url).scheme in {'http', 'https'}
                    and urlsplit(url).hostname and urlsplit(url).path.strip('/') and not search_term(url)}
    assert destinations, response['text']
    details = [' '.join(line.split()).casefold() for line in lines if len(line) > 60 and not line.startswith('[')]
    assert len(details) == len(set(details)), response['text']
    # Partial shortlists must also deliver actionable follow-ups.
    choices = turn.get('numbered_choices') or []
    assert len(choices) >= 2, response['text']
    assert all(f'{i}. {label}' in response['text'] for i, label in enumerate(choices, 1))
    assert evidence, response['text']
    final = evidence[-1]
    record_property('research_complete_items', final['complete_items'])
    # Each scope receipt contains a snapshot. Examine the latest declaration
    # of each outcome, without multiplying fields on retries.
    plans = {goal['id']: goal['itemized'] for row in results if row['tool_name'] == 'request_tool_scope'
             if row['status'] == 'completed'
             for goal in ((row.get('output') or {}).get('request_outcomes') or {}).get('outcomes', ())
             if goal.get('itemized')}
    from nullion.request_outcomes import DEFAULT_SHORTLIST_MINIMUM

    # These requests are open shortlists without an explicit count.
    from nullion.research_item_review import _open_itemized_shortlist
    targets = [plan['minimum'] for plan in plans.values() if _open_itemized_shortlist(plan)]
    assert targets and all(n == DEFAULT_SHORTLIST_MINIMUM for n in targets), targets
    for key in ('complete_items', 'verified_items', 'rendered_items'):
        assert final[key] >= DEFAULT_SHORTLIST_MINIMUM, (key, final[key], response['text'])
    assert final['itemized_completion'] == 'complete' and turn.get('response_fulfilled') is True, response['text']
    fields = [field for plan in plans.values() for field in plan['fields']]
    if proof['case_id'] in {'nearby-openings', 'documentary'}:
        dates = [field for field in fields if field.get('order_by_date')]
        assert len(dates) == 1 and dates[0]['order_by_date'] == 'newest_first', (dates, response['text'])
        assert not dates[0]['required'] and not dates[0].get('qualifies_item'), dates
        event = 'opening' if proof['case_id'] == 'nearby-openings' else 'catalog_addition'
        assert dates[0].get('event') == event, dates
        outcome, = [key for key, plan in plans.items() if dates[0] in plan['fields']]
        # Older recordings have aggregate counts only for these single-field plans.
        coverage = final
        if 'ranking_coverage' in final:
            reviews = [row for row in final['ranking_coverage']
                       if row['outcome'] == outcome and row['field'] == dates[0]['id']]
            assert len(reviews) == 1 and reviews[0]['remaining'] == 0, final
            coverage = reviews[0]
        # Relative recency requires dates on at least two distinct picks.
        assert coverage['dated_items'] + coverage.get('approximate_date_items', 0) >= 2, response['text']
        if proof['case_id'] == 'documentary':
            assert coverage['dated_items'] >= 1, response['text']
    if proof['case_id'] == 'movie-showtimes':
        import re
        assert len([line for line in lines if re.search(r'\b\d{1,2}:\d{2}\b', line)]) >= DEFAULT_SHORTLIST_MINIMUM, lines
        assert not any(label in response['text'] for label in ('What I verified', 'Unconfirmed leads', 'What I couldn’t verify'))
    if proof['case_id'] in {'event-directory', 'movie-showtimes'}:
        windows = [field['date_window'] for field in fields if field.get('date_window')]
        assert any(w.get('match') == 'schedule' for w in windows), (windows, response['text'])
    if proof['case_id'] == 'museums':
        from nullion.research_presentation import RESEARCH_LABELS
        assert not any(line.strip('*') in RESEARCH_LABELS.values() for line in lines), response['text']
    assert page_count <= 16, f'Ordinary bounded research expanded to {page_count} batch reads'
    assert elapsed < 150_000, elapsed
    record_property('research_seconds', elapsed/1000)
    record_property('research_page_reads', page_count)


def test_live_stage_readonly_deadline_summary_keeps_account_findings(live_web, record_property):
    response, turn, elapsed = _submit(live_web,
        'Check my recent email for upcoming dated obligations and compare them with my calendar. '
        'Read up to ten relevant messages and give a concise summary with the dates, amounts when present, '
        'and whether matching calendar entries already exist. For each dated obligation, include an ISO date '
        'and its CALENDAR: MATCH or CALENDAR: NO MATCH result. End with a separate line exactly '
        'COMPARISON: COMPLETE, COMPARISON: NO DATED OBLIGATIONS if you completed the check and found none, '
        'or COMPARISON: INCOMPLETE if you could not complete the comparison. This is read-only: do not create '
        'or change calendar entries, send email, or create files.', timeout=180)
    results = turn.get('tool_results') or []
    target = Path(os.environ['NULLION_LIVE_EVIDENCE_DIR'])
    (target/'deadline-summary.json').write_text(json.dumps({'elapsed_ms':elapsed,'response':response,'turn':turn,
        'research_budget':_research_budget(live_web)},ensure_ascii=False,indent=2))
    live_web[0].screenshot(path=str(target/'deadline-summary.png'),full_page=True)
    completed = {r['invocation_id'] for r in results if r['status'] == 'completed'}
    for name in ('email_read', 'calendar_list'):
        assert any(r['tool_name'] == name and r['status'] == 'completed' for r in results), name
        assert not any(r['tool_name'] == name and r['status'] != 'completed'
            and completed.isdisjoint(r.get('recovered_by') or ()) for r in results), name
    for result in results:
        output = result.get('output') or {}
        if output.get('result_kind') != 'email_message_batch':
            continue
        rows = output.get('messages') or []
        assert output.get('complete') is True and len(rows) == output.get('requested_messages') == output.get('completed_messages')
        assert rows and len({row['id'] for row in rows}) == len(rows) and all(row['status'] == 'completed' for row in rows)
    assert not any(r['tool_name'] in {'calendar_create','calendar_update','email_send'} for r in results), results
    reply = response['text'].strip()
    outcome = re.findall(r'^COMPARISON: (COMPLETE|NO DATED OBLIGATIONS|INCOMPLETE)$', reply, re.MULTILINE)
    assert outcome in (['COMPLETE'], ['NO DATED OBLIGATIONS']) and turn.get('response_fulfilled') is True, {
        'reply':response['text'][:1500], 'fulfilled':turn.get('response_fulfilled'),
        'tools':[(r['tool_name'],r['status']) for r in results]}
    if outcome == ['COMPLETE']:
        assert any(re.search(r'\b\d{4}-\d{2}-\d{2}\b', line) and re.search(r'\bCALENDAR: (?:NO )?MATCH\b', line)
            for line in reply.splitlines()), reply
    assert not response.get('artifacts')
    assert elapsed < 150000, elapsed
    record_property('deadline_summary_seconds',elapsed/1000)


def test_live_stage_research_then_artifact_preserves_source_and_delivers_file(live_web, record_property):
    from tests.e2e.test_live_stage_web_matrix import _submit_with_durable_tool_turn
    root = os.environ['NULLION_LIVE_STAGE_ARTIFACT_ROOT']
    response, turn, elapsed = _submit_with_durable_tool_turn(live_web,
        'Read https://www.iana.org/about and verify its title and what IANA maintains. Then create a compact, standalone HTML '
        'report containing those verified facts and a link to that source. '
        'Save and attach the HTML file at '+root+'/source-report.html. No account access is needed.', timeout=240)
    results = turn.get('tool_results') or []
    assert any(row['tool_name'] in {'web_fetch','browser_navigate','browser_read_pages'}
        and row['status'] == 'completed' for row in results), results
    artifacts = response.get('artifacts') or []
    assert len(artifacts) == 1 and catalogue._artifact_name(artifacts[0]).endswith('.html'), response
    data, _ = catalogue._artifact_bytes(live_web[5], artifacts[0], timeout=30)
    text = data.decode('utf-8').lower()
    assert 'iana' in text and 'registr' in text, text
    report = live_web[0].context.new_page()
    try:
        report.set_content(data.decode('utf-8'))
        assert report.locator('a[href="https://www.iana.org/about"], a[href="https://www.iana.org/about/"]').count() >= 1
        report.screenshot(path=str(Path(os.environ['NULLION_LIVE_EVIDENCE_DIR'])/'source-report-rendered.png'))
    finally:
        report.close()
    assert turn.get('response_fulfilled') is True, turn
    assert not any(row['tool_name'] == 'file_write' and row['status'] == 'failed' for row in results), results
    target = Path(os.environ['NULLION_LIVE_EVIDENCE_DIR'])
    (target/'source-report.html').write_bytes(data)
    (target/'source-report.json').write_text(json.dumps({'elapsed_ms':elapsed, 'response':response, 'turn':turn,
        'research_budget':_research_budget(live_web)}, ensure_ascii=False, indent=2))
    live_web[0].screenshot(path=str(target/'source-report.png'), full_page=True)
    assert elapsed < 180000, elapsed
    record_property('source_report_seconds', elapsed/1000)


def test_live_stage_otto_assessment_uses_bounded_research(live_web, record_property):
    from urllib.parse import parse_qs, urlsplit

    from nullion.search_coverage import observed_source_urls
    from tests.e2e.test_live_stage_web_batched_research import _stage_native_record

    product = 'https://myotto.ai/otto-one'
    prompt = f'Is this legit? {product}'
    response, turn, elapsed = _submit(live_web, prompt, timeout=180)
    budget = _research_budget(live_web)
    tools = turn.get('tool_results') or []
    native_reads = [row for row in tools if row['tool_name'] == 'browser_read_pages' and row['status'] == 'completed']
    pages = []
    for read in native_reads:
        output = read.get('output') or {}
        if 'completed_pages' in output:
            pages.append(output['completed_pages'])
        elif isinstance(output.get('preview'), str):
            match = re.search(r'"completed_pages":\s*(\d+)', output['preview'])
            assert match, output
            pages.append(int(match[1]))
    reply = response.get('text') or ''
    captured_urls = {url for row in tools if row['status'] == 'completed' and not row.get('error')
        for url in observed_source_urls(row.get('output') or {}, tool_name=row['tool_name'])}
    cited_urls = {url.rstrip('.,') for url in re.findall(r'https?://[^\s<>)\]]+', reply)}
    opened_citations = captured_urls & cited_urls
    evidence = {'prompt': prompt, 'elapsed_ms': elapsed, 'page_reads': sum(pages),
        'budget': budget, 'response': response, 'turn': turn, 'opened_citations': sorted(opened_citations)}
    output = Path(os.environ['NULLION_LIVE_EVIDENCE_DIR'])
    (output / 'otto-research.json').write_text(json.dumps(evidence, indent=2, ensure_ascii=False))
    live_web[0].screenshot(path=str(output / 'otto-research.png'))
    assert budget['effort'] in {'focused', 'standard'}, budget
    assert sum(pages) <= 12, evidence
    assert not response.get('artifacts'), evidence
    first_party = {'myotto.ai', 'www.myotto.ai'}
    assert any(urlsplit(url).hostname in first_party and urlsplit(url).path.rstrip('/') == '/otto-one'
               for url in opened_citations), evidence
    folded = reply.lower()
    assert 'deposit' in folded or 'preorder' in folded, reply
    independent_sources = [parts for url in opened_citations if (parts := urlsplit(url)).hostname not in first_party
        and parts.path.rstrip('/') != '/search' and 'q' not in parse_qs(parts.query)]
    assert independent_sources or ('independent' in folded and
        any(phrase in folded for phrase in ('could not verify', 'unverified', 'limited', 'no independent'))), reply
    if turn.get('response_fulfilled') is not True:
        checkpoint = _stage_native_record(live_web[4], 'workflow-outcomes')
        required = {key: row for key, row in checkpoint['outcomes'].items() if row['required']}
        unresolved = [key for key, row in required.items() if row['status'] != 'verified']
        declared = {row['id']: row for tool in tools if tool['tool_name'] == 'request_tool_scope'
                    for row in (tool.get('output', {}).get('request_outcomes') or {}).get('outcomes', ())}
        assert turn.get('response_fulfilled') is False and len(unresolved) == 1 and independent_sources, evidence
        outcome = declared[unresolved[0]]
        assert outcome['kind'] == 'fact' and 'independent' in outcome['description'].casefold(), checkpoint
        assert 'independent' in folded and any(phrase in folded for phrase in (
            'could not verify', 'did not verify', 'not independently verified', 'weak', 'limited')), reply
    assert elapsed < 150_000, elapsed
    record_property('otto_seconds', elapsed / 1000)
    record_property('otto_page_reads', sum(pages))

def _listing_snapshot_evidence(turn):
    from nullion.search_coverage import observed_source_urls

    tools = turn.get('tool_results') or ()
    batches = [row for row in tools if row['tool_name'] == 'browser_read_pages'
               and not (row.get('response_requirements') or {}).get('_native_reused_observation')]
    pages, attempts, listed = set(), [], {}
    for batch in batches:
        if batch['status'] != 'completed' or batch.get('error'):
            continue
        output = batch['output']
        if 'pages' in output:
            pages.update(observed_source_urls(output, tool_name='browser_read_pages'))
            attempts.extend(output['pages'])
            for doc in output.get('documents') or ():
                listed.setdefault(doc['url'], set()).update(link['url'] for link in doc.get('links') or () if link.get('url'))
            for item in output.get('items') or ():
                if item.get('url'):
                    listed.setdefault(item['source_page_url'], set()).add(item['url'])
            continue
        # Large native results are compacted in Web history. Resolve only the
        # projection of this exact completed receipt and keep per-page attempts.
        projections = [item['output'] for row in tools if row['tool_name'] == 'code_mode'
            and row['status'] == 'completed' for item in (row['output'].get('native_observations') or ())
            if item['tool_name'] == 'browser_read_pages' and item['invocation_id'] == batch['invocation_id']
            and item['status'] == 'completed']
        if len(projections) != 1 or output.get('result_kind') != 'source_identity_inventory':
            continue
        projection, = projections
        identities = output.get('source_identity_url_paths') or ()
        page_outcomes = projection.get('page_outcomes') or ()
        if (len(identities) != 1 or output.get('identity_anchors_omitted') != 0 or len(page_outcomes) != 1
                or projection.get('requested_pages') != 1 or projection.get('completed_pages') != 1):
            continue
        home, = identities
        pages.add(home)
        attempts.append({**page_outcomes[0], 'page_url': home})
        for view in projection.get('collection_views') or ():
            if view.get('has_clipped_fields') is not False:
                continue
            for values in view['rows']:
                item = dict(zip(view['columns'], values, strict=True))
                if view['json_pointer'] == '/items' and item.get('source_page_url') == home and item.get('url'):
                    listed.setdefault(home, set()).add(item['url'])
                if view['json_pointer'] == '/documents' and item.get('url') == home:
                    links = item.get('links')
                    if isinstance(links, str):
                        try:
                            links = json.loads(links)
                        except ValueError:
                            continue
                    if isinstance(links, list):
                        listed.setdefault(home, set()).update(link['url'] for link in links
                                                             if isinstance(link, dict) and link.get('url'))
    return batches, pages, attempts, listed


def _assert_catalog_recommendation(response, turn):
    from datetime import date, datetime, timedelta
    from urllib.parse import urlsplit
    from nullion.search_coverage import observed_source_urls

    reply = response['text']
    reads = [row for row in turn.get('tool_results', []) if row['status'] == 'completed'
             and row['tool_name'].startswith('browser_') and isinstance(row.get('output'), dict)]
    opened = {url for row in reads for url in observed_source_urls(row['output'], tool_name=row['tool_name'])}
    provider_sources = {url for url in opened if (urlsplit(url).hostname or '').removeprefix('www.') == 'netflix.com'
                        and re.match(r'/(?:[a-z]{2}/)?(?:title/\d+|tudum/articles/[^/]+)', urlsplit(url).path)}
    recommendation = re.sub(r'[*_]+', '', reply.split('\n\n', 1)[0]).casefold()
    linked_documents = [document for row in reads for document in row['output'].get('documents') or ()
                        if document.get('url') in provider_sources and document['url'] in reply]
    assert turn.get('response_fulfilled') is True, reply
    declared = [outcome for row in turn.get('tool_results', []) if row['tool_name'] == 'request_tool_scope'
                for outcome in (row.get('output') or {}).get('request_outcomes', {}).get('outcomes', ())]
    release_windows = [field['date_window'] for outcome in declared
                       for field in outcome.get('itemized', {}).get('fields', ())
                       if field.get('required') and field.get('qualifies_item') and field.get('date_window')]
    turn_day = datetime.fromisoformat(turn['created_at']).date()
    assert any(turn_day - timedelta(days=60) <= date.fromisoformat(window['start'])
               <= date.fromisoformat(window['end']) <= turn_day for window in release_windows), reply
    assert any(len(label.split()) >= 3 and label.strip().casefold() in recommendation
               for document in linked_documents for label in str(document.get('text', '')).splitlines()[:70]), (
                   opened, reply)
    assert reply.strip() and not response['artifacts']
    assert '[Highlight start]' not in reply and '[Highlight end]' not in reply
    assert 'Direct YouTube trailer links' not in reply


def test_live_catalog_recommendation_reaches_the_requested_provider(live_web, record_property):
    from tests.e2e.test_live_stage_web_matrix import _submit_with_durable_tool_turn

    response, turn, elapsed = _submit_with_durable_tool_turn(live_web,
        'Find me a recently released crime documentary to watch on Netflix in the US.', timeout=210)
    _assert_catalog_recommendation(response, turn)
    record_property('catalog_recommendation_ms', elapsed)


def test_live_stage_partial_research_delivers_supported_facts(live_web, record_property):
    from nullion.search_coverage import observed_source_urls
    from tests.e2e.test_live_stage_web_matrix import _submit_with_durable_tool_turn

    source = 'https://www.iana.org/about'
    response, turn, elapsed = _submit_with_durable_tool_turn(live_web,
        f'Using only {source}, explain what IANA maintains and report the exact current number of registries '
        'it maintains if that number is published on this page. Give me the supported answer even '
        'if the number cannot be verified, with the source link.', timeout=120)
    reply = response['text']
    findings = reply.split('**Still missing**', 1)[0]
    assert re.search(r'\b(?:maintains?|manages?|oversees?|coordinates?)\b[^.!?\n]{0,130}\bregistr(?:y|ies)\b',
                     findings, re.IGNORECASE), reply
    assert source in reply and not response['artifacts'], reply
    assert re.search(r"not (?:state|publish|specify|provide|give|list|report|include|verify)|"
                     r"no (?:exact|current|total|count)|(?:can't|cannot|couldn['’]t) verify|"
                     r"(?:count|number|total)[^.!?]{0,60}not (?:stated|published|specified|given|listed|provided)",
                     reply, re.IGNORECASE), reply
    assert any(row['status'] == 'completed' and isinstance(row.get('output'), dict)
               and source in observed_source_urls(row['output'], tool_name=row['tool_name'])
               for row in turn['tool_results']), turn['tool_results']
    record_property('partial_research_ms', elapsed)


def test_live_stage_cnn_headlines_uses_native_listing_without_citation_retry(live_web, record_property):
    from urllib.parse import urlsplit
    from tests.e2e.test_live_stage_web_batched_research import _stage_native_record

    fox = os.environ.get('NULLION_LIVE_SCENARIOS') == 'fox_headline_snapshot'
    publisher = 'fox' if fox else 'cnn'
    hosts = {'foxnews.com', 'www.foxnews.com'} if fox else {'cnn.com', 'www.cnn.com', 'edition.cnn.com'}
    prompt = 'Whats latest on Fox News' if fox else 'Whats latest on cnn'
    response, turn, elapsed = _submit(live_web, prompt, timeout=85)
    tools = turn.get('tool_results') or ()
    batches, pages, attempts, links_by_source = _listing_snapshot_evidence(turn)
    news_home = {url for url in pages if urlsplit(url).hostname in hosts
                 and urlsplit(url).path in {'', '/'}}
    listed = set().union(*(links_by_source.get(url, set()) for url in news_home))
    reply = response['text']
    article_links = set(re.findall(r'\]\((https?://[^)]+)\)', reply.partition('I haven’t opened')[2]))
    native_listing = 'I haven’t opened every linked page.' in reply
    if native_listing or 'I haven’t opened the linked page' in reply:
        article_links = set(re.findall(r'\]\((https?://[^)]+)\)', reply)) - news_home
    _, _, _, database, conversation, _ = live_web
    if article_links - listed and len(batches) == 1:
        # History retains a prefix of each document's links. For clipped rows
        # check the exact URL and native locator in the verified checkpoint.
        batch, = batches
        checkpoint = _stage_native_record(conversation, 'workflow-outcomes', include_listed_links=1)
        for outcome in checkpoint['outcomes'].values():
            for ref in outcome.get('listed_links', ()):
                pointer = re.fullmatch(r'/documents/(\d+)/links/(\d+)/url', ref['json_pointer'])
                if not pointer or ref['invocation_id'] != batch['invocation_id']:
                    continue
                doc_index, link_index = map(int, pointer.groups())
                documents = batch['output'].get('documents') or []
                if doc_index >= len(documents):
                    continue
                doc = documents[doc_index]
                projection = doc.get('history_projection') or {}
                if (doc.get('url') in news_home and projection.get('omitted_link_count', 0) > 0
                        and len(doc.get('links') or ()) <= link_index < projection['original_link_count']):
                    listed.add(ref['value'])
    rejections = catalogue._conversation_event_payloads(
        database, conversation, event_type='conversation.research_citation_rejected')
    timings = catalogue._conversation_event_payloads(
        database, conversation, event_type='conversation.model_timing')
    budget = _research_budget(live_web)
    evidence = {'elapsed_ms': elapsed, 'pages': sorted(pages), 'attempts': attempts,
        'article_links': sorted(article_links),
        'citation_rejections': rejections, 'model_timing': timings, 'budget': budget,
        'response': response, 'turn_id': turn['turn_id'], 'fulfilled': turn.get('response_fulfilled')}
    target = Path(os.environ['NULLION_LIVE_EVIDENCE_DIR'])
    (target / f'{publisher}-headline-snapshot.json').write_text(json.dumps(evidence, indent=2, ensure_ascii=False))
    live_web[0].screenshot(path=str(target / f'{publisher}-headline-snapshot.png'))
    assert len(batches) == len(attempts) == len(pages) == len(news_home) == 1, evidence
    assert attempts[0]['status'] == 'completed' and attempts[0]['page_url'] in news_home, evidence
    assert not any(row['tool_name'] in {'browser_navigate', 'browser_extract_text', 'web_fetch'}
                   for row in tools), evidence
    assert len(article_links) >= 3 and article_links <= listed, evidence
    assert turn.get('response_fulfilled') is True, evidence
    assert not rejections, evidence
    assert budget['effort'] == 'focused' and budget['usage']['research_model_calls'] <= 4, evidence
    read_kind = attempts[0]['read_kind']
    assert native_listing and read_kind in {'listing', 'text', 'items'}, evidence
    assert len(timings) <= (3 if read_kind == 'items' else 2), evidence
    assert elapsed < (27_000 if fox else 30_000), evidence
    if read_kind != 'listing':
        assert 'select_listing_rows' in timings[-1]['tool_names'], evidence
    record_property(f'{publisher}_headline_snapshot_seconds', elapsed / 1000)
