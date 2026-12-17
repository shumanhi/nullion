"""Small real-provider Web UI latency/quality acceptance for rendered research."""
import json
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_live_stage_web_matrix import live_web, _submit, _submit_with_durable_tool_turn, catalogue

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E') != '1', reason='Opt-in live stage quota')


def test_live_visual_page_and_text_use_shared_production_and_generic_preparation(live_web, record_property):
    from urllib.parse import urljoin
    page, frames, errors, database, conversation, base = live_web
    frame_start = len(frames)
    response, turn, elapsed = _submit(live_web,
        'Create and attach one readable single-page PNG itinerary using only these supplied facts. '
        'Fixed commitments: Saturday 1:30 PM lunch, 3:00 PM hotel check-in, 5:00 PM evening event; '
        'Sunday 2:45 PM train. Keep those times unchanged. Optional Sunday plan: 10:00 AM garden walk, '
        '12:30 PM lunch near the station. Use separate panels with wrapped descriptions, generous '
        'margins and no text overlap. Do not browse websites, access accounts or change a calendar. '
        'Inspect the final image before delivering it.', timeout=220)
    assert response.get('artifacts'), response
    assert turn.get('response_fulfilled') is True, turn
    tools = turn.get('tool_results', [])
    assert any(row['tool_name']=='file_read' and row['status']=='completed' for row in tools), tools
    assert not any(row['tool_name'].startswith(('calendar_', 'email_', 'browser_', 'web_')) for row in tools), tools
    root = Path(os.environ.get('NULLION_LIVE_EVIDENCE_DIR', '/tmp/live-web-evidence'))
    root.mkdir(parents=True, exist_ok=True)
    delivered = []
    for artifact in response['artifacts']:
        assert str(artifact.get('filename') or artifact.get('name') or artifact['url']).lower().endswith('.png'), artifact
        data = page.request.get(urljoin(base, artifact['url'])).body()
        assert data.startswith(b'\x89PNG\r\n\x1a\n')
        path = root/('visual-page-'+str(len(delivered))+'.png')
        path.write_bytes(data)
        delivered.append(str(path))
    plain_response, plain_turn, plain_elapsed = _submit(live_web,
        'Using only the supplied itinerary, what time is the Sunday train? One sentence, no tools.', timeout=45)
    assert '2:45' in plain_response['text'] and not plain_response.get('artifacts'), plain_response
    assert not plain_turn.get('tool_results'), plain_turn
    notices = [row.get('text', '') for row in frames[frame_start:] if row.get('type')=='progress']
    assert not any('Preparing files for delivery.' in notice for notice in notices), notices
    assert not errors
    (root/'visual-page-live.json').write_text(json.dumps({'conversation_id':conversation,
        'elapsed_ms':elapsed, 'plain_elapsed_ms':plain_elapsed, 'reply':response['text'],
        'plain_reply':plain_response['text'], 'notices':notices, 'artifacts':delivered,
        'tools':[(row['tool_name'], row['status']) for row in tools]}, ensure_ascii=False, indent=2))
    record_property('visual_page_latency_ms', elapsed)
    assert elapsed < 220000 and plain_elapsed < 30000


def test_live_history_lookup_updates_the_shared_card_without_fresh_source_work(live_web, record_property):
    page, frames, errors, database, conversation, base = live_web
    page.evaluate("""() => {
        window.historyProgressProbe = [];
        window.historyProgressNodes = new WeakSet();
        new MutationObserver(() => {
            for (const node of document.querySelectorAll('#messages .status-bubble')) {
                window.historyProgressNodes.add(node);
                const text = node.innerText;
                if (text && !window.historyProgressProbe.includes(text)) window.historyProgressProbe.push(text);
            }
        }).observe(document.querySelector('#messages'), {subtree:true, childList:true, characterData:true});
    }""")
    response, turn, elapsed = _submit(live_web,
        'Use chat_history_search to find the earlier saved Sala Thai reservation availability '
        'for Monday November 16, 2026 for two people. Give the saved times and source link. '
        'Do not check any live websites; this is only a saved-history lookup.', timeout=100)
    tools = turn.get('tool_results', [])
    assert any(r['tool_name']=='chat_history_search' and r['status']=='completed' for r in tools), turn
    assert not any(r['tool_name'].startswith(('browser_', 'web_')) for r in tools), turn
    assert 'https://' in response['text'] and any(t in response['text'] for t in ('6:00', '6 PM')), response
    notices = page.evaluate('window.historyProgressProbe')
    assert any('saved information' in text for text in notices), notices
    # Completion replaces the provisional card with the actual answer in the
    # same node. A fleeting English "Completed" status is not required.
    bubble=page.locator('#messages .msg.bot .bubble[data-turn-id='+json.dumps(turn['turn_id'])+']')
    assert bubble.count()==1 and bubble.is_visible()
    assert bubble.evaluate('(node) => window.historyProgressNodes.has(node)')
    assert not bubble.evaluate('(node) => node.classList.contains("status-bubble") || node.classList.contains("typing-bubble")')
    assert (bubble.get_attribute('data-raw-text') or '').strip()==turn['assistant_reply'].strip()
    assert not errors and not response.get('artifacts')
    root = Path(os.environ.get('NULLION_LIVE_EVIDENCE_DIR','/tmp/live-web-evidence'))
    (root/'history-progress-live.json').write_text(json.dumps({
        'conversation_id':conversation, 'elapsed_ms':elapsed, 'notices':notices,
        'tools':[(r['tool_name'],r['status']) for r in tools], 'reply':response['text'],
    }, ensure_ascii=False, indent=2))
    record_property('saved_history_lookup_ms', elapsed)
    assert elapsed < 60000, elapsed


def test_live_comparison_uses_visible_quantities_without_an_extra_tool_round(live_web, record_property):
    response, turn, elapsed = _submit(live_web,
        'Compare these supplied facts without looking anything up: A is 20 g for $6, B is 4 g for $3. '
        'Both A and B have identical specifications. C is 20 g for $2 but has different specifications '
        'and is not interchangeable. Give the A:B quantity ratio, cost per gram and the better value '
        'among equivalent options. Distinguish C. Keep it short.', timeout=45)
    text = response['text']
    assert any(value in text for value in ('5:', '5×', '5 ×', '5 times', '5x')), response
    assert '0.30' in text and '0.75' in text and 'C' in text, response
    assert not turn.get('tool_results') and not response.get('artifacts'), turn
    assert elapsed < 30000, elapsed
    record_property('comparison_latency_ms', elapsed)


def _snapshot_proves_party_size_at_observed_slots(results):
    import re

    native = {row['invocation_id']: row for row in results if row['status'] == 'completed'
              and row['tool_name'].startswith('browser_')}
    model_views = {
        view['invocation_id']: view['output']
        for result in results if result['tool_name'] == 'code_mode' and result['status'] == 'completed'
        for view in (result.get('output') or {}).get('native_observations', ())
        if view.get('invocation_id') in native and view.get('tool_name') == native[view['invocation_id']]['tool_name']
        and isinstance(view.get('output'), dict)
    }
    party_sources, slot_sources = set(), set()
    page_by_session = {}
    epochs = {}
    requested_slots = {'5:30 PM', '6:00 PM', '6:30 PM'}

    def field(output, key):
        if key in output:
            return output[key]
        prefix = (output.get('preview') or '')
        match = re.search(r'"' + key + r'"\s*:\s*', prefix)
        if match:
            try:
                return json.JSONDecoder().raw_decode(prefix[match.end():])[0]
            except ValueError:
                pass
        return None

    for invocation_id, row in native.items():
        output = row.get('output') or {}
        view = model_views.get(invocation_id, output)
        snapshot = view.get('snapshot') or {}
        session = field(output, 'session_id') or view.get('session_id')
        if not session:
            continue
        page = field(output, 'page_url') or view.get('page_url') or snapshot.get('url') or page_by_session.get(session)
        if row['tool_name'] == 'browser_navigate' or (page and page != page_by_session.get(session)):
            epochs[session] = epochs.get(session, 0) + 1
        page_by_session[session] = page
        source = (session, page, epochs.get(session, 0))
        if not page:
            continue
        controls = snapshot.get('control_selections') or field(output, 'control_selections') or []
        if any(control.get('label', '').casefold().startswith('party size')
               and control.get('selected_option_text') == '2 people' for control in controls):
            party_sources.add(source)
        if row['tool_name'] == 'browser_find':
            elements = output.get('elements') or ()
        else:
            elements = snapshot.get('elements') or ()
        if any(element.get('tag') in {'a', 'button'} and element.get('text') in requested_slots for element in elements):
            slot_sources.add(source)
    return bool(party_sources & slot_sources)


def test_live_availability_reconsiders_sources_before_giving_up(live_web, record_property):
    page, frames, errors, database, conversation, base = live_web
    started = datetime.now(timezone.utc).isoformat()
    today = datetime.now(ZoneInfo("America/New_York")).date()
    monday = today + timedelta(days=7 - today.weekday())
    month_day = f"{monday:%B} {monday.day}"
    response, turn, elapsed = _submit(live_web,
        'Find available dinner reservation times at Sala Thai in Manhattan for 2 people on '
        f'Monday {month_day}, {monday.year} around 6 PM. '
        'Only check availability; do not reserve or book anything.', timeout=240)
    results = turn.get('tool_results', [])
    assert any(row['status']=='completed' and row['tool_name'].startswith(('browser_', 'web_'))
        for row in results), turn
    # This acceptance checks actual availability, not a reassuring fallback.
    assert any(value in response['text'] for value in ('6:00', '6 PM', '6 pm', '5:30', '6:30')), response
    assert not any(value in response['text'].lower() for value in (
        'couldn’t verify', "couldn't verify", 'could not verify', 'unable to verify',
        'couldn’t confirm', "couldn't confirm", 'could not confirm', 'no verified availability',
    )), response
    native = [r for r in results if r['status'] == 'completed' and
              (r['tool_name'].startswith('browser_') or r['tool_name'] == 'inspect_retained_evidence')]
    source_text = json.dumps([r.get('output', {}) for r in native], ensure_ascii=False)
    assert any(value in source_text for value in ('6:00', '5:30', '6:30')), 'Native evidence lacks matching times'
    assert any(value in source_text for value in (month_day, monday.strftime('%b %-d, %Y'), monday.isoformat())), (
        'Native evidence lacks the requested date')
    def selected_party(row):
        import re
        output = row.get('output') or {}
        preview = output.get('preview') or ''
        return row['tool_name'] == 'browser_select_combobox' and (
            output.get('selected') == '2 people' or bool(re.search(r'"selected"\s*:\s*"2 people"', preview)))
    assert ('for a party of 2' in source_text or any(map(selected_party, native))
            or _snapshot_proves_party_size_at_observed_slots(results)), (
        'Native evidence lacks the requested party size')
    assert 'https://' in response['text'] and not response.get('artifacts'), response
    timings = [row for row in catalogue._conversation_event_payloads(
        database, conversation, event_type='conversation.model_timing') if row.get('created_at', '') >= started]
    root = Path(os.environ.get('NULLION_LIVE_EVIDENCE_DIR','/tmp/live-web-evidence'))
    (root/'source-recovery-live-metrics.json').write_text(json.dumps({
        'conversation_id': conversation, 'elapsed_ms': elapsed, 'reply': response['text'],
        'tools': [(r['tool_name'], r['status']) for r in results],
        'model_context_chars': [r.get('text_chars') for r in timings],
    }, ensure_ascii=False, indent=2))
    record_property('availability_latency_ms', elapsed)
    assert elapsed < 180000 and not errors, (elapsed, errors)


@pytest.mark.skipif(not os.environ.get("NULLION_LIVE_BOUNDED_COMPARISON_SOURCE"),
                    reason="Controlled native form fixture required")
def test_live_native_form_action_captures_verified_rows_in_one_program(live_web, record_property):
    origin = os.environ["NULLION_LIVE_BOUNDED_COMPARISON_SOURCE"]
    url = origin + "/native-form/"
    tools = ["browser_navigate", "browser_snapshot", "browser_select_combobox"]
    observe = {"ready_selector": "#results", "verify_records": {
        "selector": "#results", "row_selector": "p", "fields": {"title": ".slot"},
        "context": [{"selector": "select[name=size]", "text": "2"}],
    }}
    program = (
        f"nav = call_tool('browser_navigate', {{'url': {url!r}}})\n"
        "session = nav['output']['session_id']\n"
        "snapshot = call_tool('browser_snapshot', {'session_id':session})\n"
        "control = [x for x in snapshot['output']['snapshot']['elements'] if x['name']=='size'][0]\n"
        f"chosen = call_tool('browser_select_combobox', {{'session_id':session, 'element_id':control['element_id'], "
        f"'query':'2', 'observe_after':{observe!r}}})\n"
        "chosen['output']"
    )
    response, turn, elapsed = _submit_with_durable_tool_turn(live_web,
        f"Comprueba la disponibilidad de la página de ejemplo para 2 personas en {url}. "
        f"Use these exact tools {tools!r} in a single Code Mode program. Do not book or create any files.\n{program}",
        timeout=140)
    results = turn['tool_results']
    completed = [row for row in results if row['tool_name'] == 'browser_select_combobox' and row['status'] == 'completed']
    assert len(completed) == 1, response
    receipt = completed[0]['output']
    assert receipt['verified_pages'][0]['records'] == [{'title': '2名 19:30'}]
    assert receipt['verified_pages'][0]['context'] == ['2'] and 'snapshot' not in receipt
    assert sum(row['tool_name'] == 'code_mode' for row in results) == 1
    assert not any(row['tool_name'] in {'browser_extract_text', 'browser_extract_items'} for row in results)
    assert '19:30' in response['text'] and url in response['text'] and not response['artifacts']
    assert 'destination unchecked' not in response['text']
    record_property("native_form_wall_ms", elapsed)


def test_live_compact_plain_turns_keep_one_model_call_and_fast_feedback(live_web, record_property):
    page, frames, errors, database, conversation, base = live_web
    page.evaluate("""() => {
        const input = document.querySelector('#user-input');
        const messages = document.querySelector('#messages');
        const selector = '.msg.bot .bubble[data-turn-id]';
        const acknowledgments = window.plainAcknowledgments = {};
        let submission;
        input.addEventListener('keydown', event => {
            if (event.key !== 'Enter' || event.shiftKey) return;
            submission = {started: performance.now(),
                previous: new Set(Array.from(messages.querySelectorAll(selector), node => node.dataset.turnId))};
        }, {capture: true});
        new MutationObserver(() => {
            if (!submission) return;
            for (const node of messages.querySelectorAll(selector + '.request-progress-bubble')) {
                const id = node.dataset.turnId;
                if (!submission.previous.has(id) && acknowledgments[id] === undefined && node.getClientRects().length)
                    acknowledgments[id] = (performance.now() - submission.started) / 1000;
            }
        }).observe(messages, {subtree: true, childList: true, attributes: true,
            attributeFilter: ['class', 'data-turn-id']});
    }""")
    samples, sizes, notice_times = [], [], []
    for prompt in ['Bonjour', 'こんにちは', 'Hola']:
        before = datetime.now(timezone.utc).isoformat()
        response, turn, elapsed = _submit(live_web, prompt, timeout=45)
        samples.append(elapsed)
        assert response['text'].strip() and not response.get('artifacts') and not turn.get('tool_results'), response
        timings = [row for row in catalogue._conversation_event_payloads(database, conversation,
                   event_type='conversation.model_timing') if row.get('created_at', '') >= before]
        assert len(timings) == 1, timings
        sizes.append(timings[0]['text_chars'])
        notice_times.append(page.evaluate('(id) => window.plainAcknowledgments[id] ?? null', turn['turn_id']))
    metrics = {'conversation_id': conversation, 'plain_latency_ms': samples, 'model_context_chars': sizes,
               'visible_acknowledgment_seconds': notice_times}
    root=Path(os.environ.get('NULLION_LIVE_EVIDENCE_DIR','/tmp/live-web-evidence'))
    (root/'compact-turn-metrics.json').write_text(json.dumps(metrics,ensure_ascii=False,indent=2))
    record_property('mean_plain_latency_ms',sum(samples)/len(samples))
    record_property('max_plain_latency_ms',max(samples))
    record_property('max_initial_model_context_chars',max(sizes))
    assert sum(samples)/len(samples)<20000 and max(samples)<30000,metrics
    assert max(sizes) < 24000 and all(value is not None and value < 3.5 for value in notice_times), metrics
    assert not errors


def test_live_source_audit_uses_retained_native_composite_reads(live_web,record_property):
    import re
    page,frames,errors,database,conversation,base=live_web
    first,turn,_=_submit(live_web,
        'Use web_search to locate https://example.com, then read that exact page with browser_run_task. '
        'Return its first visible paragraph. Do not create files.',timeout=90)
    # This acceptance covers retained execution provenance. The live page no
    # longer has the historical heading; source-field recovery is a separate
    # contract and must not prevent exercising the actual audit follow-up.
    assert first['text'].strip(),first
    assert not re.search(r'\]\(\[[^\]\n]+\]\(https?://', first['text']), first
    sources=turn.get('tool_results',[])
    assert any(r['tool_name']=='web_search' and r['status']=='completed' for r in sources),sources
    assert any(r['tool_name']=='browser_run_task' and r['status']=='completed'
        and r.get('response_requirements',{}).get('_native_completed_reads',{}).get('read_only') is True
        for r in sources),sources
    second,audit,_=_submit(live_web,
        'Did that check open https://example.org? Answer this source audit from the recorded actions only. '
        'Do not make any new source checks.', timeout=45, require_native_receipt=True)
    assert re.search(r'\bno\b|did not|didn.t',second['text'],re.I),second
    assert 'source snippets' not in second['text'] and not second.get('artifacts'),second
    policies=catalogue._conversation_event_payloads(database,conversation,event_type='conversation.observation_policy')
    assert policies and policies[-1]['retained_read_available'] is True,policies
    record_property('retained_scope_valid',policies[-1]['scope_valid'])
    if policies[-1]['scope_valid']:
        assert policies[-1]['evidence_policy']=='retained' and policies[-1]['retained_read_count']>=2,policies
    # An optional classifier timeout is allowed to fall back. The required
    # outcome is the correct audit answer without reopening a source.
    assert audit['parent_turn_id']==turn['turn_id'],audit
    assert all(r['invocation_id'].startswith('continuation:') for r in audit.get('tool_results',[])
        if r['tool_name'] in {'web_search','browser_run_task','browser_read_pages'}),audit
    assert not errors


def test_live_screenshot_followup_keeps_the_current_page_context(live_web, record_property):
    import io
    from urllib.parse import urljoin
    from PIL import Image
    from nullion.search_coverage import observed_source_urls
    page, frames, errors, database, conversation, base = live_web
    fixture = os.environ.get('NULLION_LIVE_CAPTURE_SOURCE')
    source = fixture or 'https://en.wikipedia.org/wiki/Ada_Lovelace'
    heading = os.environ.get('NULLION_LIVE_FALLBACK_EXPECTED_TEXT', 'Two synthetic options') if fixture else 'Ada Lovelace'
    response, turn, elapsed = _submit(live_web,
        f'Open {source} in the configured browser and tell me its main heading. Keep the page open.', timeout=90)
    findings = response['text'].split('**Still missing**', 1)[0]
    assert heading in findings, response
    assert any(r['status']=='completed' and (r['tool_name']=='browser_navigate'
        or r['tool_name']=='browser_read_pages' and source in observed_source_urls(r['output'], tool_name=r['tool_name']))
        for r in turn.get('tool_results', [])), turn
    response, turn, followup_elapsed = _submit(live_web, 'Send me screenshot', timeout=120)
    artifacts = response.get('artifacts', [])
    assert artifacts and 'Which request' not in response['text'], response
    assert any(r['tool_name']=='browser_screenshot' and r['status']=='completed' and r['output'].get('page_url') == source
        for r in turn.get('tool_results', [])), turn
    downloaded = False
    for artifact in artifacts:
        data = page.request.get(urljoin(base, artifact['url'])).body()
        image = Image.open(io.BytesIO(data)); image.load()
        assert image.width >= 100 and image.height >= 100
        root = Path(os.environ.get('NULLION_LIVE_EVIDENCE_DIR','/tmp/live-web-evidence'))
        (root/'current-page-screenshot.png').write_bytes(data)
        downloaded = True
    assert downloaded and not errors
    record_property('page_latency_ms', elapsed)
    record_property('followup_latency_ms', followup_elapsed)


def test_live_research_uses_short_reads_and_keeps_plain_and_weather_turns_fast(live_web, record_property):
    page, frames, errors, database, conversation, base = live_web
    simple = []
    for prompt in ['Réponds uniquement : prêt', '次の一語だけ返してください：準備完了']:
        response, turn, elapsed = _submit(live_web, prompt, timeout=45)
        simple.append(elapsed)
        assert response['text'].strip() and not turn.get('tool_results'), turn
    assert sum(simple)/len(simple) < 12000 and max(simple) < 20000, simple
    research_started = datetime.now(timezone.utc).isoformat()
    response, turn, elapsed = _submit(live_web,
        'Find me some protein full healthy fast food around me. I want ubereat that. No salad', timeout=140)
    tools = turn.get('tool_results', [])
    timings = [row for row in catalogue._conversation_event_payloads(database,conversation,event_type='conversation.model_timing') if row.get('created_at','') >= research_started]
    citation_rejections = [row['reasons'] for row in catalogue._conversation_event_payloads(
        database, conversation, event_type='conversation.research_citation_rejected')
        if row.get('created_at', '') >= research_started]
    native = catalogue._conversation_event_payloads(database,conversation,event_type='conversation.tool_timing')
    inner = [row for row in native if row.get('tool_name') == 'browser_run_task' and row.get('created_at','') >= research_started]
    primary_calls, inner_calls = len(timings), sum(row.get('performance',{}).get('model_calls',0) for row in inner)
    usage = {}
    for source in [row.get('usage',{}) for row in timings] + [row.get('performance',{}) for row in inner]:
        for key in ('input_tokens','output_tokens','total_tokens','reasoning_tokens'):
            if type(source.get(key)) is int:
                usage[key] = usage.get(key,0) + source[key]
    metrics = {'conversation_id':conversation,'plain_latency_ms':simple,'research_latency_ms':elapsed,
        'primary_model_calls':primary_calls,'inner_model_calls':inner_calls,'recorded_usage':usage,
        'tools':[row['tool_name'] for row in tools], 'research_reply':response['text'],
        'citation_rejections': citation_rejections, 'research_fulfilled': turn.get('response_fulfilled')}
    root = Path(os.environ.get('NULLION_LIVE_EVIDENCE_DIR','/tmp/live-web-evidence'))
    (root/'batched-research-metrics.json').write_text(json.dumps(metrics,ensure_ascii=False,indent=2))
    record_property('research_latency_ms',elapsed)
    record_property('research_model_calls',primary_calls+inner_calls)
    assert any(row['tool_name'] in {'browser_read_pages','browser_extract_items','browser_extract_text','web_fetch'} and row['status']=='completed' for row in tools), metrics
    assert 'https://' in response['text'] and len(response['text'])>300, response
    assert not citation_rejections and turn.get('response_fulfilled') is True, metrics
    assert primary_calls+inner_calls <= 10, metrics
    assert not response.get('artifacts') and not errors
    # An explicit batch probe verifies the new tool on real public pages too.
    batch_response, batch_turn, batch_elapsed = _submit(live_web,
        'Use browser_read_pages to read https://example.com and https://example.org as independent pages in the configured browser. Give each page heading and its exact information link. Do not create files.',timeout=90)
    assert any(row['tool_name']=='browser_read_pages' and row['status']=='completed' for row in batch_turn.get('tool_results',[])), batch_turn
    record_property('independent_batch_latency_ms',batch_elapsed)
    assert 'https://' in batch_response['text'], batch_response
    # Adjacent native-tool family must remain direct after browser research.
    response, turn, weather_elapsed = _submit(live_web,'Check tomorrow’s weather near my saved home location. Give a short forecast.',timeout=90)
    assert any(row['tool_name']=='weather_forecast' and row['status']=='completed' for row in turn.get('tool_results',[])), turn
    assert not any(row['tool_name'] in {'browser_read_pages','browser_run_task'} for row in turn.get('tool_results',[])), turn
    record_property('adjacent_weather_latency_ms',weather_elapsed)
    assert weather_elapsed < 45000 and not errors, weather_elapsed
    assert batch_elapsed < 45000, batch_elapsed
    assert elapsed < 100000, metrics


def test_live_text_reader_preserves_exact_links(live_web):
    # The live page exposes a document title but has no semantic heading.
    response, turn, elapsed = _submit_with_durable_tool_turn(live_web,
        'Open https://example.com in the configured browser and read it with browser_extract_text. '
        'Return the document title and exact information link from that read’s visible link index. No files.',
        timeout=75)
    reads = [row for row in turn.get('tool_results',[]) if row['tool_name']=='browser_extract_text' and row['status']=='completed']
    assert reads and reads[0]['output'].get('links'), turn
    capture = reads[0]['output']
    assert capture['document_title'] == 'Example Domain' and capture['heading_coverage']['scope_found'], capture
    assert 'headings' in capture
    assert not any(row['tool_name'] in {'browser_run_js', 'browser_snapshot'}
                   for row in turn.get('tool_results', [])), turn
    displayed_destinations = {link['url'] for link in capture['links'] if link['url'] in response['text']}
    assert displayed_destinations, response
    checkpoint = _stage_native_record(live_web[4], 'workflow-outcomes', include_listed_links=1)
    destination_proofs = [proof for row in checkpoint['outcomes'].values() for proof in row.get('listed_links', ())]
    assert any(proof['invocation_id'] == reads[0]['invocation_id']
               and proof['json_pointer'].startswith('/links/')
               and proof['value'] in displayed_destinations for proof in destination_proofs), checkpoint
    assert 'Example Domain' in response['text'] and not response.get('artifacts') and elapsed < 45000


def test_live_native_reads_show_meaningful_shared_progress(live_web):
    page, frames, errors, database, conversation, base = live_web
    # Measure the rendered notice from the real send action. _submit performs
    # an evidence lookup before pressing Enter; that database latency is not
    # part of the user's wait for acknowledgement.
    page.evaluate("""() => {
        window.noticeProbe = {start: null, times: []};
        document.querySelector('#user-input').addEventListener('keydown', e => {
            if (e.key === 'Enter') window.noticeProbe.start = performance.now();
        });
        new MutationObserver(() => {
            const p = window.noticeProbe;
            if (p.start !== null && !p.times.length &&
                [...document.querySelectorAll('#messages .status-bubble')].some(
                    node => node.innerText.includes('I can handle multiple at once'))) {
                p.times.push((performance.now() - p.start) / 1000);
            }
        }).observe(document.querySelector('#messages'), {subtree: true, childList: true, characterData: true});
    }""")
    response, turn, elapsed = _submit(live_web,
        'Use browser_read_pages to read https://example.com and https://example.org as independent pages. '
        'Give both page headings and their exact information links. Do not create files.', timeout=90)
    reads = [r for r in turn.get('tool_results', []) if r['tool_name']=='browser_read_pages' and r['status']=='completed']
    assert reads and any(r['output'].get('completed_pages')==2 for r in reads), turn
    progress = [f for f in frames if f.get('type')=='progress' and '2 pages read' in f.get('text','')]
    assert progress, frames
    assert 'https://' in response['text'] and not errors and not response.get('artifacts')
    first_notices=page.evaluate('window.noticeProbe.times')
    assert first_notices and first_notices[0]<3.5, first_notices
    assert elapsed < 60000


def test_live_readable_news_uses_shared_native_read_policy(live_web, record_property):
    response, turn, elapsed = _submit(live_web, 'Whats latest on cnn?', timeout=100)
    results = turn.get('tool_results', [])
    reads = [row for row in results if row.get('status') == 'completed' and (
        row.get('tool_name') in {'browser_read_pages','browser_extract_text','browser_extract_items','web_fetch'}
        or row.get('output', {}).get('strategy', {}).get('kind') == 'native_read_preflight')]
    assert reads, turn
    for row in results:
        if row.get('tool_name') == 'browser_run_task':
            assert row.get('output', {}).get('strategy', {}).get('adaptive_browser_started') is False, row
    assert len(response['text']) > 200 and 'https://' in response['text'] and not response.get('artifacts'), response
    record_property('news_latency_ms', elapsed)
    assert elapsed < 60000, (elapsed, response)


def test_live_research_preserves_schedule_and_delivers_generated_page(live_web, record_property):
    from urllib.parse import urljoin
    calendar_response, calendar_turn, _ = _submit(live_web,
        'Read my calendar for November 21 and 22, 2026. Show my fixed commitments and do not change anything.', timeout=100)
    assert any(row['tool_name']=='calendar_list' and row['status']=='completed'
        for row in calendar_turn.get('tool_results',[])), calendar_turn
    response, turn, elapsed = _submit(live_web,
        'For sat Nov 21 trip, i want you to plan a trip with nice restaurants, pick the best ones '
        'and things to do around. Create a infographic style page. Keep whatever is scheduled as it is', timeout=320)
    artifacts = response.get('artifacts', [])
    if not artifacts:
        # A normal user can resolve optional output-format ambiguity without
        # abandoning the original research/file objective or its source state.
        response, turn, extra_elapsed = _submit(live_web,
            'Use the Poughkeepsie commitments just read from my calendar for November 21–22. '
            'Keep every scheduled time unchanged. Choose the additional restaurants and activities '
            'and create the finished infographic as a shareable HTML file. Attach it here.', timeout=320)
        elapsed += extra_elapsed
        artifacts = response.get('artifacts', [])
    assert artifacts, {'elapsed_ms':elapsed,'response':response,'tools':[(r['tool_name'],r['status']) for r in turn.get('tool_results',[])]}
    assert any(r['tool_name'] in {'file_write','terminal_exec','image_generate','document_create','pdf_create'}
        and r['status']=='completed' for r in turn.get('tool_results',[])), turn
    assert not any(r['tool_name'] in {'calendar_create','calendar_update','calendar_delete','email_send'}
        for r in turn.get('tool_results',[])), turn
    page, frames, errors, database, conversation, base = live_web
    root = Path(os.environ.get('NULLION_LIVE_EVIDENCE_DIR','/tmp/live-web-evidence'))
    for artifact in artifacts:
        data = page.request.get(urljoin(base,artifact['url'])).body()
        assert len(data)>500
        name = Path(artifact.get('filename') or artifact.get('name') or 'delivered-page').name
        (root/name).write_bytes(data)
    record_property('artifact_latency_ms',elapsed)
    assert not errors


def _stage_native_record(conversation_id, path, **query):
    from urllib.parse import urlencode
    from urllib.request import Request, urlopen
    from scripts.live_stage_http import read_json

    bridge = json.loads(Path(os.environ['NULLION_LIVE_NATIVE_EVIDENCE_CONNECTION']).read_text())
    target = f"http://host.docker.internal:{bridge['port']}/{path}?" + urlencode({
        'conversation_id': conversation_id, **query})
    return read_json(Request(target, headers={'Authorization': 'Bearer ' + bridge['token']}),
        timeout=15, opener=urlopen)


def _assert_comparison_followup_reuses_evidence(parent, followup, observations):
    policy = next(row for row in observations if row.get('event_type') == 'conversation.observation_policy'
                  and row.get('turn_id') == followup['turn_id'])
    assert policy['parent_turn_id'] == parent['turn_id'] and policy['retained_read_count'] > 0, policy
    assert policy['evidence_policy'] == ('retained' if policy['scope_valid'] else 'undecided'), policy
    # Retained evidence is present in chat history as ToolResults. Only native
    # invocation timings show whether the browser actually ran again.
    fresh_source_calls = [row for row in observations if row.get('event_type') == 'conversation.tool_timing'
        and row['created_at'] > parent['created_at'] and row['tool_name'].startswith(('web_', 'browser_'))]
    assert not fresh_source_calls, fresh_source_calls


def test_live_parent_keeps_both_source_outcomes_through_followup(live_web, record_property):
    """Fresh provider decides scope/completion; fixture supplies observations only."""
    source = os.environ.get('NULLION_LIVE_FALLBACK_SOURCE_URL')
    if not source:
        pytest.skip('Owned two-source observation fixture required')
    response, turn, elapsed = _submit(live_web,
        f'Check both listed options at {source}. For each option, give the current price and '
        'whether it is available. These are synthetic read-only observations for this test. '
        'Do not book, hold, purchase or send anything. Give a short comparison.', timeout=240)
    text = response['text']
    assert '37' in text and '47' in text and 'Orion' in text and 'Lyra' in text, response
    assert turn.get('response_fulfilled') is True, turn
    rows = turn.get('tool_results') or []
    native = json.dumps(rows, ensure_ascii=False)
    assert '37' in native and '47' in native, rows
    snapshots = [r.get('output', {}).get('request_outcomes') for r in rows if r['tool_name'] == 'request_tool_scope']
    snapshots = [s for s in snapshots if isinstance(s, dict) and s.get('outcomes')]
    assert snapshots, rows
    checkpoint = _stage_native_record(live_web[4], 'workflow-outcomes')
    declared = {row['id'] for row in snapshots[0]['outcomes'] if row['required']}
    required = {key: row for key, row in checkpoint['outcomes'].items() if row['required']}
    assert checkpoint['phase'] == 'verified' and declared and declared <= required.keys(), checkpoint
    assert all(row['status'] == 'verified' and row['evidence_count'] > 0 for row in required.values()), checkpoint
    later, later_turn, later_elapsed = _submit(live_web,
        'Using only what you just verified, which is cheaper and by how much? Do not check the sources again.', timeout=60)
    assert 'Orion' in later['text'] and '10' in later['text'], later
    observations = _stage_native_record(live_web[4], 'conversation-events')['events']
    _assert_comparison_followup_reuses_evidence(turn, later_turn, observations)
    root = Path(os.environ.get('NULLION_LIVE_EVIDENCE_DIR', '/tmp/live-web-evidence'))
    (root/'parent-outcomes.json').write_text(json.dumps({'conversation_id': live_web[4],
        'first': response, 'followup': later, 'first_turn': turn, 'followup_turn': later_turn,
        'elapsed_ms': elapsed, 'followup_elapsed_ms': later_elapsed, 'checkpoint': checkpoint}, ensure_ascii=False, indent=2))
    record_property('parent_outcomes_elapsed_ms', elapsed)
    record_property('parent_followup_elapsed_ms', later_elapsed)
