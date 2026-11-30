from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from tests.e2e.test_live_stage_web_matrix import live_web


@pytest.mark.skipif(
    os.environ.get("NULLION_LIVE_STAGE_E2E") != "1",
    reason="requires an authorized deployment and real stage provider/tool quota",
)
def test_live_stage_flight_correction_keeps_parent_and_delivers_final_pdf(record_property) -> None:
    import hashlib
    from datetime import datetime, timedelta
    from uuid import uuid4
    from zoneinfo import ZoneInfo
    from scripts import live_stage_chat_contract_probe as probe

    base_url = os.environ.get("NULLION_LIVE_BASE_URL", "http://127.0.0.1:8753").rstrip("/")
    runtime_db = Path(os.environ.get("NULLION_LIVE_RUNTIME_DB", str(Path.home() / ".nullion-stage" / "runtime.db")))
    assert runtime_db.exists(), "The live contract requires backing runtime evidence"
    # Ordinary latency and an adjacent tool family must remain reliable too.
    assert probe.shared_live_baseline(["--base-url", base_url, "--runtime-db", str(runtime_db),
        "--scenario", "simple", "--scenario", "weather", "--repeat", "2"]) == 0
    conversation_id = f"web:live-stage-flight-correction:{uuid4().hex}"
    today = datetime.now(ZoneInfo("America/New_York")).date()
    first_departure = today + timedelta(days=(2 - today.weekday()) % 7 + 7)
    weekends = []
    for offset in (0, 7, 14):
        departure = first_departure + timedelta(days=offset)
        weekends.append(f"{departure.isoformat()} to {(departure + timedelta(days=4)).isoformat()}")
    parent = (
        "Compare nonstop round-trip flights from New York City to San Francisco for two weekends, "
        f"{weekends[0]} and {weekends[1]}, for one adult in economy. "
        "Create a PDF showing the verified prices for each weekend."
    )
    correction = f"Please include the additional weekend {weekends[2]} in the same comparison and PDF."
    def post_owned_flight(text, *, timeout):
        try:
            return probe._post_json(f"{base_url}/api/chat",
                {"text": text, "conversation_id": conversation_id}, timeout=timeout)
        except BaseException as original:
            # A disconnected observer must not leave paid research running.
            # Stop this probe's conversation only; preserve unrelated work.
            try:
                probe._post_json(f"{base_url}/api/chat",
                    {"text": "/stop", "conversation_id": conversation_id}, timeout=30)
            except Exception as cleanup_error:
                original.add_note(f'Owned live-flight cleanup failed for {conversation_id}: {cleanup_error}')
            raise
    # The selected visual browser tool already permits a 650-second source
    # run. Observe that existing budget plus PDF/review work, rather than
    # disconnecting first and losing the causal result. This changes only the
    # test observer; record latency separately from workflow correctness.
    parent_response, parent_elapsed_ms = post_owned_flight(parent, timeout=900)
    record_property("parent_elapsed_ms", round(parent_elapsed_ms, 1))
    # The Web API does not perform Telegram's Doctor budget continuation.
    # Extend only this read-only research run, never a tool/write approval.
    for _ in range(2):
        if parent_response.get("type") != "approval_required":
            break
        assert parent_response.get("request_kind") == "agent_turn_limit_extension", parent_response
        parent_response = probe._approve_once(base_url, parent_response["approval_id"], 600, mode="limit_2x")
    assert parent_response.get("type") != "approval_required", parent_response
    parent_event = probe._chat_turn_for_user_message_with_poll(runtime_db, conversation_id, parent)
    assert parent_event and parent_event.get("turn_id"), parent_response
    assert parent_event.get('response_fulfilled') is True, parent_event
    parent_pdf_hashes = {hashlib.sha256(probe._artifact_bytes(base_url, artifact, timeout=30)[0]).hexdigest()
        for artifact in parent_response.get('artifacts') or [] if probe._artifact_name(artifact).lower().endswith('.pdf')}
    assert parent_pdf_hashes, parent_response
    response, elapsed_ms = post_owned_flight(correction, timeout=900)
    record_property("correction_elapsed_ms", round(elapsed_ms, 1))
    event = probe._chat_turn_for_user_message_with_poll(runtime_db, conversation_id, correction)
    assert event and event.get("parent_turn_id") == parent_event["turn_id"], event
    kept_existing_pdf = False
    if not response.get('artifacts'):
        # A clarification may ask whether to extend the earlier comparison.
        # If the user keeps the original options, reuse its existing PDF.
        import re
        options = re.findall(r'(?m)^\s*(\d+)[.)]\s+', str(response.get('text') or ''))
        assert options[:2] == ['1','2'], response
        assert not probe._tool_names_from_chat_turn(event), event
        selection = ('Keep the exact trip or trips already verified in the PDF. Do not repeat research or regenerate it. '
            'Confirm which dates it covers and attach that same PDF.')
        previous_event = event
        response, elapsed_ms = post_owned_flight(selection, timeout=900)
        record_property('resolved_clarification_elapsed_ms', round(elapsed_ms, 1))
        event = probe._chat_turn_for_user_message_with_poll(runtime_db, conversation_id, selection)
        assert event and event.get('parent_turn_id') == previous_event['turn_id'], event
        assert not set(probe._tool_names_from_chat_turn(event)).intersection(
            {'browser_run_task','browser_navigate','web_search','web_fetch','pdf_create','pdf_edit'}), event
        kept_existing_pdf = True
    assert event.get('response_fulfilled') is True, event
    scenario = probe.Scenario(
        "flight_correction", correction, None, 180000,
        forbidden_text=("enough verified evidence", "task is still open", "couldn't attach"),
        forbidden_tool_any=("list_crons", "add_cron", "update_cron", "toggle_cron", "delete_cron", "run_cron"),
        required_artifact_extensions=(".pdf",), min_artifact_count=1, max_artifact_count=1,
    )
    probe._assert_contract(scenario, response=response, elapsed_ms=elapsed_ms,
        tool_names=probe._tool_names_from_chat_turn(event), runtime_db_available=True,
        tool_output_texts=[json.dumps(result) for result in event.get("tool_results", [])])
    # Check only this final response, so the original PDF cannot mask a failed correction.
    downloaded = probe._download_and_check_artifacts(base_url, response.get("artifacts") or [],
        scenario=scenario, timeout=30)
    assert any(artifact["name"].lower().endswith(".pdf") and artifact["visible_text_chars"] > 100
        for artifact in downloaded), downloaded
    # A delivered PDF with missing prices was the observed failure. Byte count
    # and a completed source call are transport evidence, not comparison proof.
    import io
    import re
    from pypdf import PdfReader
    pdfs = [artifact for artifact in response.get("artifacts") or []
        if probe._artifact_name(artifact).lower().endswith(".pdf")]
    assert pdfs
    for artifact in pdfs:
        data, _ = probe._artifact_bytes(base_url, artifact, timeout=30)
        if kept_existing_pdf:
            assert hashlib.sha256(data).hexdigest() in parent_pdf_hashes
        reader = PdfReader(io.BytesIO(data))
        visible = "\n".join(page.extract_text() or "" for page in reader.pages)
        assert len(re.findall(r"(?:USD\s*|\$)\s*\d+(?:[.,]\d+)*", visible)) >= 2, visible
        assert "Unavailable in verified search output" not in visible
        assert "Not returned by available search evidence" not in visible
        assert "##" not in visible and "**" not in visible
    # The source-backed completion decision must cover the request, rather
    # than a file receipt silently bypassing it. This API probe is diagnostic;
    # live acceptance still requires the real Web UI and Telegram app paths.
    assert event.get('response_fulfilled') is True


def test_live_stage_default_matrix_covers_core_tool_families() -> None:
    from scripts.live_stage_chat_contract_probe import (
        DEEP_LIVE_STAGE_SCENARIOS,
        DEFAULT_LIVE_STAGE_SCENARIOS,
        SCENARIOS,
    )

    selected = [SCENARIOS[name] for name in (*DEFAULT_LIVE_STAGE_SCENARIOS, *DEEP_LIVE_STAGE_SCENARIOS)]
    covered_tools = {
        tool
        for scenario in selected
        for tool in (*scenario.required_tool_any, *scenario.required_tool_all)
    }

    assert set(DEFAULT_LIVE_STAGE_SCENARIOS).issubset(SCENARIOS)
    assert set(DEEP_LIVE_STAGE_SCENARIOS).issubset(SCENARIOS)
    assert {
        "archive_extract",
        "browser_navigate",
        "calendar_list",
        "document_create",
        "email_send",
        "email_read",
        "email_search",
        "file_download",
        "file_search",
        "file_write",
        "image_generate",
        "list_crons",
        "market_quote",
        "pdf_create",
        "presentation_create",
        "run_cron",
        "spreadsheet_create",
        "terminal_exec",
        "toggle_cron",
        "weather_forecast",
    }.issubset(covered_tools)
    assert "email_send_approval_payload_live" in SCENARIOS
    assert SCENARIOS["email_send_approval_payload_live"].requires_email_send_flag is True


@pytest.mark.skipif(
    os.environ.get('NULLION_LIVE_STAGE_E2E') != '1',
    reason='requires authorized stage validation and real provider/tool quota',
)
def test_live_stage_text_lookup_keeps_browser_evidence_internal() -> None:
    from uuid import uuid4
    from scripts import live_stage_chat_contract_probe as probe

    base_url = os.environ.get('NULLION_LIVE_BASE_URL', 'http://127.0.0.1:8753').rstrip('/')
    runtime_db = Path(os.environ.get('NULLION_LIVE_RUNTIME_DB', str(Path.home() / '.nullion-stage' / 'runtime.db')))
    assert probe.shared_live_baseline(['--base-url', base_url, '--runtime-db', str(runtime_db),
                       '--scenario', 'simple', '--scenario', 'weather', '--repeat', '2']) == 0
    prompt = 'Can u check top 10 news for today'
    conversation_id = f'web:live-stage-internal-browser-evidence:{uuid4().hex}'
    response, _ = probe._post_json(f'{base_url}/api/chat',
        {'text': prompt, 'conversation_id': conversation_id}, timeout=900)
    assert response.get('text'), response
    assert response.get('type') != 'approval_required', response
    assert response.get('artifacts') == [], response
    event = probe._chat_turn_for_user_message_with_poll(runtime_db, conversation_id, prompt)
    assert event and event.get('tool_results'), event
    assert event.get('response_fulfilled') is True, event
    results = event['tool_results']
    assert any(t['status'] == 'completed' and t['tool_name'] in
               {'web_search', 'web_fetch', 'browser_run_task', 'browser_navigate'} for t in results), results
    for tool in results:
        if tool.get('tool_name') == 'browser_run_task' and tool.get('status') == 'completed':
            output = tool['output']
            assert 'artifact_descriptors' in output, output
            assert all(d['role'] == 'source' for d in output['artifact_descriptors']), output

@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E') != '1', reason='requires real stage services')
def test_live_stage_targeted_scheduler_answer_and_core_tools(monkeypatch):
    import uuid
    import urllib.request
    from scripts import live_stage_chat_contract_probe as probe
    base_url = os.environ.get('NULLION_LIVE_BASE_URL','http://127.0.0.1:8753').rstrip('/')
    runtime_db = Path(os.environ.get('NULLION_LIVE_RUNTIME_DB',str(Path.home()/'.nullion-stage'/'runtime.db')))
    assert runtime_db.is_file() and base_url == 'http://127.0.0.1:8753'
    name = 'Flight status verification ' + uuid.uuid4().hex[:8]
    created,_=probe._post_json(base_url+'/api/crons',{'name':name,'schedule':'*/30 * * * *',
        'task':'Monitor the configured condition.', 'enabled':False,
        'artifact_delivery_options':{'alert_delivery_mode':'verified_matches_only'}},timeout=30)
    job_id=created['job']['id']
    try:
        conversation_id = 'web:live-stage-targeted-scheduler:' + uuid.uuid4().hex
        prompt = f'Are you still tracking my flight ({name})? How often? Answer only about that tracker.'
        response, elapsed = probe._post_json(base_url+'/api/chat', {'text':prompt,'conversation_id':conversation_id}, timeout=180)
        event = probe._chat_turn_for_user_message_with_poll(runtime_db, conversation_id, prompt)
        assert 'list_crons' in probe._tool_names_from_chat_turn(event), response
        assert event.get('response_fulfilled') is True, event
        assert not {'toggle_cron','update_cron','delete_cron','run_cron','create_cron'} & probe._tool_names_from_chat_turn(event), event
        unchanged = probe._get_json(base_url+'/api/crons', timeout=30)
        rows = unchanged if isinstance(unchanged, list) else unchanged.get('jobs', unchanged.get('crons', []))
        current = next(row for row in rows if row['id']==job_id)
        assert current['enabled'] is False and current['schedule']==created['job']['schedule'], current
        text = response.get('text','').lower()
        assert '30' in text and any(word in text for word in ('paused','disabled','not active','not currently','off')), response
        assert 'here are your' not in text and 'email deadline' not in text, response
        print(json.dumps({'reply':response.get('text'), 'elapsed_ms':elapsed, 'tools':sorted(probe._tool_names_from_chat_turn(event))}))
        assert probe.shared_live_baseline(['--base-url',base_url,'--runtime-db',str(runtime_db),
            '--scenario','simple','--scenario','weather','--repeat','2']) == 0
    finally:
        with urllib.request.urlopen(urllib.request.Request(base_url+'/api/crons/'+job_id,method='DELETE',headers=probe._live_request_headers({})),timeout=30) as response:
            assert response.status==200

@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E') != '1', reason='requires real stage services')
def test_live_stage_core_exec_is_discoverable_and_preserves_approval():
    from uuid import uuid4
    from scripts import live_stage_chat_contract_probe as probe
    base_url=os.environ.get('NULLION_LIVE_BASE_URL','http://127.0.0.1:8753').rstrip('/')
    runtime_db=Path(os.environ.get('NULLION_LIVE_RUNTIME_DB',str(Path.home()/'.nullion-stage'/'runtime.db')))
    conversation_id='web:live-stage-core-exec:'+uuid4().hex
    prompt='Use core terminal execution to run printf nullion-core-exec-ok and return its output. This command only prints text.'
    response, elapsed=probe._post_json(base_url+'/api/chat',{'text':prompt,'conversation_id':conversation_id},timeout=120)
    event=probe._chat_turn_for_user_message_with_poll(runtime_db,conversation_id,prompt)
    names=probe._tool_names_from_chat_turn(event)
    assert 'terminal_exec' in names, response
    assert 'nullion-core-exec-ok' in str(response) or response.get('type')=='approval_required',response
    if response.get('type')!='approval_required':
        assert event.get('response_fulfilled') is True,event
    print(json.dumps({'reply':response.get('text'),'type':response.get('type'),'elapsed_ms':elapsed,'tools':sorted(names)}))


@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E') != '1' or not os.environ.get('NULLION_LIVE_EMAIL_STATUS_PROMPT'),
    reason='requires real stage mailbox and an explicitly selected email-to-web status request')
def test_live_stage_email_to_web_answer_preserves_status_and_tool_evidence(live_web):
    """Opt-in replay uses a real mailbox and carrier pages, not an injected reply."""
    from tests.e2e.test_live_stage_web_matrix import _submit
    from scripts import live_stage_chat_contract_probe as probe
    page,frames,errors,runtime_db,conversation_id,base_url=live_web
    prompt=os.environ['NULLION_LIVE_EMAIL_STATUS_PROMPT']
    response,event,elapsed=_submit(live_web,prompt,timeout=720)
    print(json.dumps({'base_url':base_url,'conversation_id':conversation_id,'response':response},ensure_ascii=False))
    assert event is not None, response
    # A runtime-owned account choice is an intermediate result. Complete that
    # numbered exchange before judging the email -> carrier boundary.
    choices = [row.get('output') for row in event.get('tool_results', [])
        if row.get('status') == 'completed' and isinstance(row.get('output'), dict)
        and row['output'].get('source_selection_required') is True]
    initial_turn = event
    if choices:
        sources = [source for source in choices[-1].get('available_sources', [])
            if 'email_read' in source.get('read_tools', [])]
        assert len(sources) == 1, choices[-1]
        from nullion.chat_operator import selected_numbered_option_context
        assert selected_numbered_option_context('1', response['text']), response
        response,event,elapsed=_submit(live_web,'1',timeout=720)
        assert event is not None and event.get('parent_turn_id') == initial_turn['turn_id'], event
    names=probe._tool_names_from_chat_turn(event)
    reply=response.get('text','')
    assert 'email_read' in names and any(name.startswith('browser_') for name in names),sorted(names)
    assert reply.strip() and 'Preview:' not in reply and '\nFrom:' not in reply,response
    assert event['assistant_reply'].strip() and not errors
    print(json.dumps({'reply':reply,'elapsed_ms':elapsed,'tools':sorted(names)},ensure_ascii=False))


@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E') != '1', reason='Requires authorized live stage provider quota')
def test_live_stage_conceptual_answer_avoids_shell_completion_detour():
    from uuid import uuid4
    from scripts import live_stage_chat_contract_probe as probe
    base_url = os.environ.get('NULLION_LIVE_BASE_URL', 'http://127.0.0.1:8753').rstrip('/')
    runtime_db = Path(os.environ.get('NULLION_LIVE_RUNTIME_DB', str(Path.home()/'.nullion-stage'/'runtime.db')))
    assert probe.shared_live_baseline(['--base-url',base_url,'--runtime-db',str(runtime_db),
        '--scenario','simple','--scenario','weather','--repeat','2']) == 0
    conversation = f'web:privacy-answer:{uuid4().hex}'
    response, _ = probe._post_json(f'{base_url}/api/chat', {'conversation_id':conversation,
        'text':'What are some of the privacy concerns connecting Gemini with gmail?'}, timeout=180)
    text = response.get('text', '')
    assert len(text) > 300 and 'Local terminal capability verified' not in text, response
    turn = probe._chat_turn_for_user_message_with_poll(runtime_db, conversation,
        'What are some of the privacy concerns connecting Gemini with gmail?')
    assert turn is not None, conversation
    # A plain conceptual answer can stay on the no-review fast path (None),
    # but must not pass with an explicit incomplete outcome.
    assert turn.get('response_fulfilled') is not False,turn
    probe._latest_turn_latency_total_ms_with_poll(runtime_db, conversation, turn['turn_id'])
    rows = probe._conversation_collection_payloads(runtime_db, collection='conversation_events', conversation_id=conversation)
    assert turn['assistant_reply'] == text
    assert not any(row.get('tool_name') == 'terminal_exec' for row in turn.get('tool_results',[])), turn
    timings = [row for row in rows if row.get('event_type') == 'conversation.latency_timing']
    assert timings
    assert not any(phase.get('phase') == 'local_system_fallback_retry'
        for row in timings for phase in row.get('phase_timings',[])), timings


@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E') != '1', reason='requires authorized live stage services')
def test_live_stage_independent_memory_and_history_recall_contract():
    from uuid import uuid4
    from scripts import live_stage_chat_contract_probe as probe
    base_url=os.environ.get('NULLION_LIVE_BASE_URL','http://127.0.0.1:8753').rstrip('/')
    runtime_db=Path(os.environ.get('NULLION_LIVE_RUNTIME_DB',str(Path.home()/'.nullion-stage'/'runtime.db')))
    assert runtime_db.exists()
    assert probe.shared_live_baseline(['--base-url',base_url,'--runtime-db',str(runtime_db),
        '--scenario','simple','--scenario','weather','--repeat','2'])==0
    token=uuid4().hex[:10]
    topic=f'Cedar-{token}'
    code=f'REF-{uuid4().hex[:10]}'
    seed=f'For our synthetic {topic} parcel, the reference is {code}. Earlier status was shipped. Acknowledge this only; no external lookup.'
    seed_conv=f'web:live-stage-recall-seed:{token}'
    seeded,_=probe._post_json(base_url+'/api/chat',{'text':seed,'conversation_id':seed_conv},timeout=180)
    assert seeded.get('type')!='approval_required',seeded
    seed_event=probe._chat_turn_for_user_message_with_poll(runtime_db,seed_conv,seed)
    assert seed_event,seeded
    archived,_=probe._post_json(base_url+f'/api/chat/history/{seed_conv}/archive',{},timeout=30)
    assert archived.get('ok'),archived
    prompt=f'What reference did we previously record for {topic}? Use saved history, and do not claim its present delivery status.'
    conv=f'web:live-stage-recall-independent:{token}'
    reply,elapsed=probe._post_json(base_url+'/api/chat',{'text':prompt,'conversation_id':conv},timeout=180)
    event=probe._chat_turn_for_user_message_with_poll(runtime_db,conv,prompt)
    assert code in reply.get('text',''),reply
    assert event and 'chat_history_search' in probe._tool_names_from_chat_turn(event),event
    assert event.get('response_fulfilled') is True,event
    assert not event.get('parent_turn_id'),event
    assert elapsed<90000,elapsed
    assert not {'email_search','email_read','calendar_list'} & set(probe._tool_names_from_chat_turn(event)),event
    assert not reply.get('artifacts'),reply


@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E')!='1',reason='requires authorized live stage provider and tool execution')
def test_live_stage_native_recall_with_code_mode():
    from uuid import uuid4
    from scripts import live_stage_chat_contract_probe as probe
    base = os.environ.get('NULLION_LIVE_BASE_URL','http://127.0.0.1:8753').rstrip('/')
    db = Path(os.environ.get('NULLION_LIVE_RUNTIME_DB',str(Path.home()/'.nullion-stage'/'runtime.db')))
    # Plain/weather latency is measured by the existing shared live baseline;
    # this probe independently owns the context-retrieval acceptance.
    token = uuid4().hex[:10]
    topic, reference = 'Orchard-'+token, 'NB-'+uuid4().hex[:10]
    seed = f'For the synthetic {topic} comparison we chose notebook {reference}. Acknowledge only; no external lookup.'
    seed_conversation = 'web:native-recall-seed:'+token
    probe._post_json(base+'/api/chat', {'text':seed,'conversation_id':seed_conversation}, timeout=180)
    seed_event = probe._chat_turn_for_user_message_with_poll(db,seed_conversation,seed)
    assert seed_event and seed_event.get('user_message') == seed, seed_event
    archived, _ = probe._post_json(base+f'/api/chat/history/{seed_conversation}/archive', {}, timeout=30)
    assert archived.get('ok'), archived
    prompt = f'Which notebook did we choose for {topic}?'
    conversation = 'web:native-recall-check:'+token
    reply, elapsed = probe._post_json(base+'/api/chat', {'text':prompt,'conversation_id':conversation}, timeout=180)
    event = probe._chat_turn_for_user_message_with_poll(db,conversation,prompt)
    names = probe._tool_names_from_chat_turn(event or {})
    assert reference in reply.get('text',''), reply
    assert 'chat_history_search' in names and event.get('response_fulfilled') is True
    assert not {'email_search','email_read','calendar_list'} & set(names)
    assert not event.get('parent_turn_id') and elapsed < 90000


@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E')!='1',reason='requires authorized live stage provider and tool execution')
def test_live_stage_reusable_tool_creation_and_independent_reuse_contract():
    from uuid import uuid4
    from scripts import live_stage_chat_contract_probe as probe
    base_url=os.environ.get('NULLION_LIVE_BASE_URL','http://127.0.0.1:8753').rstrip('/')
    runtime_db=Path(os.environ.get('NULLION_LIVE_RUNTIME_DB',str(Path.home()/'.nullion-stage'/'runtime.db')))
    assert probe.shared_live_baseline(['--base-url',base_url,'--runtime-db',str(runtime_db),
        '--scenario','simple','--scenario','weather','--repeat','2'])==0
    token=uuid4().hex[:10];name='stage_sum_'+token
    prompt=(f'Create a reusable Python tool named {name} in the persistent tool library. '
        'Search the library first, then use local_tool_save to save a function run(arguments) that sums '
        'arguments["values"] and returns {"total": sum}. Give it input and output JSON schemas. '
        'Use local_tool_run on that exact saved revision with values [12,18]. Tell me the result '
        'and that it is saved. Do not return source code or an attachment.')
    conversation='web:live-tool-create:'+token
    reply,elapsed=probe._post_json(base_url+'/api/chat',{'text':prompt,'conversation_id':conversation},timeout=240)
    event=probe._chat_turn_for_user_message_with_poll(runtime_db,conversation,prompt)
    assert event and reply.get('type')!='approval_required',(reply,event)
    assert event.get('response_fulfilled') is True,event
    results=event.get('tool_results',[])
    saved=next(r['output'] for r in results if r['tool_name']=='local_tool_save' and r['status']=='completed')
    ran=next(r['output'] for r in results if r['tool_name']=='local_tool_run' and r['status']=='completed')
    assert saved['revision']==ran['revision'] and ran['result']=={'total':30} and ran['verified'],results
    assert '30' in reply['text'] and not reply.get('artifacts'),reply
    assert elapsed<180000,elapsed
    prompt=f'Use the saved reusable tool {name} with values [41,59]. Tell me its result.'
    conversation='web:live-tool-reuse:'+token
    reply,elapsed=probe._post_json(base_url+'/api/chat',{'text':prompt,'conversation_id':conversation},timeout=180)
    event=probe._chat_turn_for_user_message_with_poll(runtime_db,conversation,prompt)
    assert event and reply.get('type')!='approval_required',(reply,event)
    assert event.get('response_fulfilled') is True,event
    assert 'local_tool_save' not in probe._tool_names_from_chat_turn(event),event
    ran=next(r['output'] for r in event['tool_results'] if r['tool_name']=='local_tool_run' and r['status']=='completed')
    assert ran['revision']==saved['revision'] and ran['result']=={'total':100},event
    assert '100' in reply['text'] and not reply.get('artifacts'),reply
    assert elapsed<120000,elapsed


@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E')!='1',reason='requires authorized live stage services')
def test_live_stage_existing_source_path_remains_read_only_then_edits_explicitly(live_web):
    from uuid import uuid4
    from scripts import live_stage_chat_contract_probe as probe
    from tests.e2e.test_live_stage_web_matrix import _submit_with_durable_tool_turn as _submit
    seed=os.environ.get('NULLION_LIVE_SOURCE_NOTE')
    owned = not seed
    note=Path(seed) if seed else probe._stage_workspace_upload_root()/('source-role-'+uuid4().hex+'.txt')
    if owned:
        note.parent.mkdir(parents=True,exist_ok=True)
        with note.open('x') as stream:
            stream.write('Recorded value: 17\n')
    assert note.read_text()=='Recorded value: 17\n'
    # The wrapper shares this exact absolute fixture path with stage. A
    # fabricated virtual files path does not address an artifacts fixture.
    source=str(note)
    try:
        prompt=f'Read {source} and tell me the recorded value. Leave the note unchanged.'
        response,event,elapsed=_submit(live_web,prompt,timeout=180)
        assert note.read_text()=='Recorded value: 17\n'
        assert '17' in response.get('text','') and not response.get('artifacts'),response
        names=probe._tool_names_from_chat_turn(event)
        assert 'file_read' in names and not names.intersection({'file_write','file_patch','local_tool_save'}),event
        edit=f'Change the recorded value in {source} to 23 and confirm the value here. Keep it as a note, without sending an attachment.'
        changed,changed_event,edit_elapsed=_submit(live_web,edit,timeout=180)
        assert '23' in note.read_text() and '17' not in note.read_text(),changed
        assert '23' in changed.get('text','') and not changed.get('artifacts'),changed
        assert probe._tool_names_from_chat_turn(changed_event).intersection({'file_patch','file_write'}),changed_event
        print(json.dumps({'read_reply':response['text'],'edit_reply':changed['text'],
            'read_ms':elapsed,'edit_ms':edit_elapsed,'read_tools':sorted(names)},ensure_ascii=False))
    finally:
        if owned:
            note.unlink(missing_ok=True)


@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E') != '1'
    or not os.environ.get('NULLION_LIVE_SOURCE_COMPARISON_PROMPT'),
    reason='requires authorized live source comparison and expected quoted values')
def test_live_stage_source_comparison_retains_verified_quotes(live_web):
    """Drive the Web composer and compare rendered quotes with native evidence."""
    from tests.e2e.test_live_stage_web_matrix import _submit
    from scripts import live_stage_chat_contract_probe as probe
    page,frames,errors,runtime_db,conversation,base_url=live_web
    prompt = os.environ['NULLION_LIVE_SOURCE_COMPARISON_PROMPT']
    expected = json.loads(os.environ['NULLION_LIVE_SOURCE_EXPECTED_VALUES'])
    assert isinstance(expected, list) and len(expected) >= 2
    response,event,elapsed=_submit(live_web,prompt,timeout=600)
    results = event.get('tool_results', [])
    evidence = json.dumps([r['output'] for r in results if r.get('status') == 'completed'], ensure_ascii=False)
    assert all(value in evidence and value in response['text'] for value in expected), response
    assert any(r.get('tool_name', '').startswith('browser_') for r in results), results
    assert "I couldn't verify all requested details" not in response['text'], response
    if os.environ.get('NULLION_LIVE_SOURCE_EXPECTED_BROWSER_CALLS'):
        browser_runs = [r for r in results if r.get('tool_name') == 'browser_run_task']
        assert len(browser_runs) == int(os.environ['NULLION_LIVE_SOURCE_EXPECTED_BROWSER_CALLS']), results
        assert all(r['status'] == 'completed' and r['output'].get('observations') for r in browser_runs), results
    from urllib.parse import quote
    history = probe._get_json(base_url + '/api/chat/history/' + conversation +
        '?turn_ids=' + quote(json.dumps([event['turn_id']])), timeout=30)
    assert history['terminal_replies'][0]['text'].strip() == response['text'].strip(), history
    assert not response.get('artifacts'), response
    print(json.dumps({'conversation_id': conversation, 'elapsed_ms': elapsed,
        'reply': response['text'], 'tools': sorted(probe._tool_names_from_chat_turn(event))}, ensure_ascii=False))
    assert not errors,errors


@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E')!='1',reason='requires authorized live stage services')
def test_live_stage_draft_artifact_is_never_delivered_or_restored():
    """Real provider, API, persistence, history, and downloaded final bytes."""
    import io
    from uuid import uuid4
    from docx import Document
    from scripts import live_stage_chat_contract_probe as probe
    base=os.environ.get('NULLION_LIVE_BASE_URL','http://127.0.0.1:8753').rstrip('/')
    db=Path(os.environ.get('NULLION_LIVE_RUNTIME_DB',str(Path.home()/'.nullion-stage'/'runtime.db')))
    token=uuid4().hex[:10]
    draft=f'stage_draft_{token}.docx';final=f'stage_final_{token}.docx'
    prompt=(f'Use document_create to create a temporary draft named {draft} with the synthetic sentence '
            f'"Juniper inventory draft: 10 units." Then use document_create to create {final} with '
            '"Juniper inventory final: 12 units." Deliver only the final DOCX. The draft is an intermediate '
            'working file and must not be attached. Inspect the final file before delivering it.')
    conversation='web:live-artifact-revision:'+token
    reply,elapsed=probe._post_json(base+'/api/chat',{'text':prompt,'conversation_id':conversation},timeout=240)
    event=probe._chat_turn_for_user_message_with_poll(db,conversation,prompt)
    assert event,reply
    assert event.get('response_fulfilled') is True,event
    produced=[r for r in event.get('tool_results',[]) if r.get('tool_name')=='document_create' and r.get('status')=='completed']
    assert len(produced)==2,event
    delivered=reply.get('artifacts',[])
    assert len(delivered)==1 and Path(delivered[0]['path']).name==final,reply
    assert [Path(p).name for p in event.get('artifact_paths',[])]==[final],event
    import urllib.parse
    query=urllib.parse.urlencode({'turn_ids':json.dumps([event['turn_id']])})
    history=probe._get_json(base+'/api/chat/history/'+conversation+'?'+query,timeout=30)
    replies=history.get('terminal_replies',[])
    assert len(replies)==1,history
    assert [Path(a['path']).name for a in replies[0].get('artifacts',[])]==[final],history
    import urllib.request
    with urllib.request.urlopen(base+delivered[0]['url'],timeout=30) as response:
        data=response.read()
    text='\n'.join(p.text for p in Document(io.BytesIO(data)).paragraphs)
    assert '12 units' in text and '10 units' not in text,text
    assert elapsed<180000,elapsed
    print(json.dumps({'conversation_id':conversation,'elapsed_ms':elapsed,'final':final,'draft':draft,'artifact_count':len(delivered)},ensure_ascii=False))


@pytest.mark.skipif(os.environ.get('NULLION_LIVE_STAGE_E2E') != '1', reason='real stage model and browser quota')
def test_live_stage_research_discloses_missing_information_once(record_property):
    from uuid import uuid4
    from urllib.parse import quote
    from scripts import live_stage_chat_contract_probe as probe
    base = os.environ.get('NULLION_LIVE_BASE_URL', 'http://127.0.0.1:8753').rstrip('/')
    db = Path(os.environ.get('NULLION_LIVE_RUNTIME_DB', str(Path.home() / '.nullion-stage/runtime.db')))
    source = os.environ.get('NULLION_LIVE_FALLBACK_SOURCE_URL')
    if not source:
        pytest.skip('requires the controlled live source fixture URL')
    expected_heading = 'Fictional sample comparison'
    prompt = (f'Read {source} and give me its main heading and the exact number of visitors '
        'it had yesterday. Check the site itself. Return the findings and clearly identify anything '
        'the source does not establish. For unavailable visitor data, write '
        '"Visitors yesterday: Not established" once, without repeating the limitation. '
        'Do not create or attach files.')
    conversation = 'web:live-source-disclosure:' + uuid4().hex[:12]
    response, elapsed = probe._post_json(base + '/api/chat', {'text': prompt,
        'conversation_id': conversation}, timeout=300)
    event = probe._chat_turn_for_user_message_with_poll(db, conversation, prompt)
    assert event, response
    reports = [r for r in event.get('tool_results', [])
        if r.get('output', {}).get('result_kind') == 'source_observations']
    tools = probe._tool_names_from_chat_turn(event)
    readers=('browser_extract_text','browser_extract_detail','browser_run_task',
             'browser_read_pages','browser_run_js','web_fetch')
    assert any(name in tools for name in readers), event
    native_sources=json.dumps([r['output'] for r in event.get('tool_results',[])
        if r.get('tool_name') in readers and r.get('status')=='completed'],ensure_ascii=False)
    assert source in native_sources and expected_heading in native_sources
    text = response.get('text', '')
    assert expected_heading in text and not response.get('artifacts'), response
    if any(r['output'].get('report_status') == 'partial' for r in reports):
        assert text.count('Not verified from this check:') == 1, response
    else:
        # Direct extraction need not invoke the optional source presenter.
        # It must still explain the absent figure once, with runtime evidence.
        assert text.lower().count('visitors yesterday') == 1, response
        assert text.lower().count('not established') == 1, response
    assert "I couldn't complete this request because" not in text, response
    assert event['assistant_reply'] == text
    history = probe._get_json(base + '/api/chat/history/' + conversation +
        '?turn_ids=' + quote(json.dumps([event['turn_id']])), timeout=30)
    assert history['terminal_replies'][0]['text'] == text
    record_property('elapsed_ms', elapsed)
    print(json.dumps({'conversation_id': conversation, 'elapsed_ms': elapsed,
        'tool_names': sorted(tools), 'text': text}, ensure_ascii=False))


@pytest.mark.skipif(
    os.environ.get("NULLION_LIVE_STAGE_E2E") != "1",
    reason="requires stage and a live public booking source",
)
def test_live_stage_public_booking_follow_up_uses_public_source(record_property):
    from scripts import live_stage_chat_contract_probe as probe

    base_url = os.environ.get("NULLION_LIVE_BASE_URL", "http://127.0.0.1:8753").rstrip("/")
    runtime_db = Path(os.environ.get("NULLION_LIVE_RUNTIME_DB", str(Path.home() / ".nullion-stage" / "runtime.db")))
    assert probe.shared_live_baseline(["--base-url", base_url, "--runtime-db", str(runtime_db),
        "--scenario", "simple", "--scenario", "weather", "--repeat", "2", "--fail-fast"]) == 0
    record_property("booking_follow_up_ms", round(_assert_public_booking_prerequisite(base_url, runtime_db), 1))


def _assert_public_booking_prerequisite(base_url, runtime_db):
    from uuid import uuid4
    from scripts import live_stage_chat_contract_probe as probe

    conversation_id = f"web:stage-public-booking:{uuid4().hex}"
    parent = "For a fictional Thanksgiving dinner exercise in this chat, Blue Heron in Sunderland is the candidate. Acknowledge this exercise without saving it as a preference or memory."
    first, _ = probe._post_json(f"{base_url}/api/chat", {"text": parent, "conversation_id": conversation_id}, timeout=30)
    assert first.get("text"), first
    follow_up = (
        "Read https://www.blueherondining.com/reservations/ before replying. Based on the visible public page, "
        "what information do you need from me to check a Thanksgiving dinner table there? I have not chosen a party size. "
        "Ask only for the missing input the page establishes. This is an availability lookup only."
    )
    response, elapsed_ms = probe._post_json(f"{base_url}/api/chat",
        {"text": follow_up, "conversation_id": conversation_id}, timeout=90)
    event = probe._chat_turn_for_user_message_with_poll(runtime_db, conversation_id, follow_up)
    assert event and event.get("turn_id"), response
    _verify_public_booking_prerequisite(event, response["text"])
    return elapsed_ms


def _verify_public_booking_prerequisite(event, visible_reply):
    from scripts import live_stage_chat_contract_probe as probe

    names = probe._tool_names_from_chat_turn(event)
    public_reads = {"browser_read_pages", "browser_extract_text", "browser_snapshot", "browser_run_task", "web_fetch"}
    assert not names & {"email_search", "email_read", "calendar_list", "connector_request",
                        "browser_click_id", "browser_click_element"}, names
    source_url = "https://www.blueherondining.com/reservations/"
    source_evidence = False
    for row in event.get("tool_results") or ():
        name, output = row.get("tool_name"), row.get("output") or {}
        if name == "browser_navigate":
            assert "reserve.spoton.com" not in str(output.get("page_url", "")), row
        if name == "browser_run_task":
            assert output.get("result_kind") in {"browser_page_collection", "user_choice_required"}, output
            assert not (output.get("native_preflight") or {}).get("adaptive_browser_started"), output
        if name in public_reads and row.get("status") == "completed":
            captured = json.dumps(output, ensure_ascii=False).casefold()
            source_evidence |= source_url in captured and "party size" in captured
    assert source_evidence, names
    text = visible_reply.casefold()
    assert any(value in text for value in ("party size", "how many", "number of guests")) and "?" in text, visible_reply
