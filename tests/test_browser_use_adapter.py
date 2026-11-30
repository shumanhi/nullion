from __future__ import annotations

import asyncio
import base64
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy, BrowserPolicyViolation
from nullion.plugins.browser_plugin.browser_use_adapter import BrowserReport, BrowserTask, PageEvidence, browser_task_handler
from nullion.tools import ToolInvocation, ToolRegistry


@pytest.mark.parametrize('goal,next_action,valid,nonempty,finished',[
    ('answered','report',True,True,True),('partial','report',True,True,True),
    ('answered','alternative_source',True,True,False),('answered','report',False,True,False),
    ('answered','report',True,False,False)])
def test_validated_answered_record_is_terminal_without_another_model_decision(tmp_path,monkeypatch,
        goal,next_action,valid,nonempty,finished):
    from nullion.plugins.browser_plugin.browser_use_adapter import _record_observations_result
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT',str(tmp_path/'workspaces'))
    evidence=PageEvidence('operator',BrowserPolicy())
    state=SimpleNamespace(url='https://example.com/',title='記録',
        dom_state=SimpleNamespace(llm_representation=lambda:'Cedar 37'),screenshot=None)
    asyncio.run(evidence.capture(state,step=1))
    observation={'label':'記録','value':'37','quote':'Cedar 37' if valid else 'Invented 37',
        'source_url':state.url}
    report=BrowserReport(goal_status=goal,next_action=next_action,
        observations=[observation] if nonempty else [],unknowns=[])
    result=_record_observations_result(evidence,report,lambda **kw:SimpleNamespace(**kw))
    assert bool(getattr(result,'is_done',False)) is finished
    assert evidence.finished_report is finished
    if finished:assert result.success is (goal=='answered')
    if valid and nonempty:assert evidence.observations[0]['value']=='37'
    if not valid:
        assert evidence.last_rejections
        repaired=report.model_copy(update={'observations':[
            report.observations[0].model_copy(update={'quote':'Cedar 37'})]})
        result=_record_observations_result(evidence,repaired,lambda **kw:SimpleNamespace(**kw))
        assert result.is_done and evidence.finished_report
        assert len(evidence.pages)==1, 'Repair must reuse the captured source'


@pytest.mark.parametrize('invalid', [None, 'incomplete', 'effects', 'public_capture',
    'host_files', 'download', 'delivery', 'no_document', 'empty_document', 'no_source'])
def test_completed_browser_reads_need_native_audit_and_actual_captured_text(invalid):
    from nullion.plugins.browser_plugin.browser_use_adapter import _completed_browser_read_metadata
    output={'execution_audit':{'version':1,'complete':True,'read_only_actions_only':True,
        'captures_are_internal':True,'url_inventory_complete':True,'host_file_actions_enabled':False,
        'downloaded_file_count':0,'deliverable_file_count':0,'action_names':['navigate','read_page_state','done']},
        'captured_documents':[{'source_url':'https://example.test/','main_document_text':'測定値 37'}]}
    flags={'incomplete':'complete','effects':'read_only_actions_only','public_capture':'captures_are_internal'}
    if invalid in flags:output['execution_audit'][flags[invalid]]=False
    elif invalid=='host_files':output['execution_audit']['host_file_actions_enabled']=True
    elif invalid=='download':output['execution_audit']['downloaded_file_count']=1
    elif invalid=='delivery':output['execution_audit']['deliverable_file_count']=1
    elif invalid=='no_document':output['captured_documents']=[]
    elif invalid=='empty_document':output['captured_documents'][0]['main_document_text']=''
    elif invalid=='no_source':output['captured_documents'][0]['source_url']='about:blank'
    receipt=_completed_browser_read_metadata(output)
    if invalid is None:
        assert receipt=={'_native_completed_reads':{'tool_names':['browser_extract_text','browser_navigate'],'read_only':True}}
    else:assert receipt is None


def test_structured_task_accepts_non_english_objectives_without_routing():
    for objective in ('比較して', 'Compara estos resultados', 'قارن النتائج'):
        assert BrowserTask(task=objective, url='https://example.com').task == objective
    with pytest.raises(ValidationError):
        BrowserTask(task='compare', url='https://example.com', max_steps=999)
    with pytest.raises(ValidationError):
        BrowserTask(task='compare', url='https://example.com', purchase=True)


def test_ungrounded_claims_are_rejected_and_partial_evidence_survives_timeout(tmp_path, monkeypatch):
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    evidence = PageEvidence('operator', BrowserPolicy())
    state = SimpleNamespace(url='https://example.com/', title='Listings',
        dom_state=SimpleNamespace(llm_representation=lambda: 'Sedan A\n$80\nTotal'),
        screenshot=base64.b64encode(b'\x89PNG\r\n\x1a\nfixture').decode())
    asyncio.run(evidence.capture(state, step=1))
    observation = {'label': 'Sedan A price', 'value': '$80', 'quote': 'Sedan A\n$80\nTotal', 'source_url': state.url}
    assert evidence.retain(BrowserReport(goal_status="partial", next_action="report", observations=[observation], unknowns=['Fuel type'])) == 1
    assert evidence.retain(BrowserReport(goal_status="partial", next_action="report", observations=[{**observation, 'value': '$20'}], unknowns=['Fuel type'])) == 0
    assert evidence.retain(BrowserReport(goal_status="partial", next_action="report", observations=[{**observation, 'source_url': 'https://other.com'}], unknowns=['Fuel type'])) == 0
    output = evidence.result(error='Browser task reached its time limit', elapsed=6, steps=2, done=False)
    assert output['report_status'] == 'partial'
    assert output['observations'][0]['value'] == '$80'
    assert output['unknowns'] == ['Fuel type']
    assert output['rejected_observations'] == 2
    assert Path(output['artifact_paths'][0]).read_bytes().startswith(b'\x89PNG')
    assert 'task is still open' not in str(output)


def test_empty_success_is_blocked_and_unused_captures_are_removed(tmp_path, monkeypatch):
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    evidence = PageEvidence('operator', BrowserPolicy())
    for step in range(3):
        state = SimpleNamespace(url='https://example.com/', title='Loading', dom_state=None,
            screenshot=base64.b64encode(b'\x89PNG\r\n\x1a\nfixture' + bytes([step])).decode())
        asyncio.run(evidence.capture(state, step=step))
    captures = [Path(p['path']) for p in evidence.pages]
    result = evidence.result(error=None, elapsed=5, steps=3, done=True)
    assert result['report_status'] == 'blocked'
    assert result['blocker'] == 'No source-backed observations were captured'
    assert [p.exists() for p in captures] == [False, False, True]


def test_private_url_fails_before_model_or_browser_access(monkeypatch):
    monkeypatch.setattr('nullion.plugins.browser_plugin.browser_tools._principal_allows_private_host_navigation',lambda _:False)
    def unexpected():
        pytest.fail('Blocked target must not load the model/browser')
    invocation = ToolInvocation('call', 'browser_run_task', 'operator', {'task': '比較', 'url': 'http://127.0.0.1/'})
    result = browser_task_handler(unexpected, BrowserPolicy())(invocation)
    assert result.status == 'failed'
    assert result.output['report_status'] == 'blocked'


@pytest.mark.parametrize('isolated',[False,True])
def test_admin_private_host_permission_is_scoped_to_worker_without_mutating_policy(monkeypatch,isolated):
    from nullion.plugins.browser_plugin import browser_use_adapter as adapter
    from nullion.plugins.browser_plugin import browser_use_worker as worker
    monkeypatch.setattr('nullion.plugins.browser_plugin.browser_tools._principal_allows_private_host_navigation',lambda p:p=='admin-fixture')
    monkeypatch.setattr(adapter,'browser_use_python',lambda:'/test/python' if isolated else None)
    policy=BrowserPolicy();policy.block_private=True;policy.blocked_domains=frozenset({'denied.example.test'})
    seen=[]
    def received(task,**kwargs):
        active=kwargs['policy'];seen.append(active)
        assert active is not policy and active.block_private is False
        active.check_url('http://127.0.0.1/local')
        with pytest.raises(BrowserPolicyViolation):active.check_url('https://denied.example.test/')
        return {'artifact_paths':[],'report_status':'partial'}
    async def inline(task,**kwargs):return received(task,**kwargs)
    monkeypatch.setattr('nullion.plugins.browser_plugin.stagehand_adapter.run_stagehand_task',inline)
    monkeypatch.setattr(worker,'run_isolated_browser_task',received)
    handle=browser_task_handler(lambda:object(),policy)
    result=handle(ToolInvocation('admin','browser_run_task','admin-fixture',{'task':'比較','url':'http://127.0.0.1/local'}))
    assert result.status=='completed' and len(seen)==1
    assert policy.block_private is True
    denied=handle(ToolInvocation('viewer','browser_run_task','viewer-fixture',{'task':'Comparar','url':'http://127.0.0.1/local'}))
    assert denied.status=='failed' and len(seen)==1
    assert policy.block_private is True


def test_missing_dependency_keeps_existing_browser_tools(monkeypatch):
    from nullion.plugins.browser_plugin import register_browser_tools
    monkeypatch.setattr('nullion.plugins.browser_plugin.browser_use_adapter.browser_use_available', lambda: False)
    registry = ToolRegistry()
    register_browser_tools(registry, model_client_getter=lambda: None)
    assert registry.can_invoke_tool('browser_navigate')
    assert not registry.can_invoke_tool('browser_run_task')


def test_worker_receives_runtime_clock_instead_of_model_provided_date(monkeypatch):
    from nullion.plugins.browser_plugin import browser_use_adapter as adapter
    from nullion.plugins.browser_plugin import browser_use_worker as worker
    monkeypatch.setattr(adapter,'browser_use_python',lambda:'/test/python')
    clock={'accepted_local_date':'2031-04-06','timezone':'America/New_York'}
    seen=[]
    def external(task,**kwargs):
        seen.append(task)
        return {'artifact_paths':[],'report_status':'partial'}
    monkeypatch.setattr(worker,'run_isolated_browser_task',external)
    result=browser_task_handler(lambda:object(),BrowserPolicy())(ToolInvocation('clock','browser_run_task','operator',
        {'task':'比較','url':'https://example.com/','request_time_context':{'accepted_local_date':'2099-01-01'}},
        flow_context={'user_request':'EWR to LAX, 2031-04-08 at 18:00','request_time_context':clock}))
    assert result.status=='completed' and len(seen)==1
    assert seen[0].request_time_context==clock
    objective=adapter._browser_task_objective(seen[0])
    assert '2031-04-06' in objective and '2031-04-08' in objective and '2099' not in objective


def test_rendered_text_grounds_values_split_by_dom_metadata(tmp_path, monkeypatch):
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    state = SimpleNamespace(url='https://example.com/', title='Listings',
        dom_state=SimpleNamespace(llm_representation=lambda: '[8]<span /> $80 [9]<div /> Total'), screenshot=None)
    async def visible_text():
        return {'url': state.url, 'text': 'Sedan A\n$80\nTotal'}
    evidence = PageEvidence('operator', BrowserPolicy(), text_capture=visible_text)
    asyncio.run(evidence.capture(state))
    claim = {'label': '価格', 'value': '$80', 'quote': '$80 Total', 'source_url': state.url}
    assert evidence.retain(BrowserReport(goal_status="partial", next_action="report", observations=[claim])) == 1
    claim['value'] = '$20'
    assert evidence.retain(BrowserReport(goal_status="partial", next_action="report", observations=[claim])) == 0
    async def different_page():
        return {'url': 'https://other.com/', 'text': '$80 Total'}
    other = PageEvidence('operator', BrowserPolicy(), text_capture=different_page)
    asyncio.run(other.capture(state))
    claim['value'] = '$80'
    assert other.retain(BrowserReport(goal_status="partial", next_action="report", observations=[claim])) == 0
    assert evidence.result(error=None, elapsed=1, steps=1, done=False)["captured_documents"][0]["visible_text_verified"] is True
    assert other.result(error=None, elapsed=1, steps=1, done=False)["captured_documents"][0]["visible_text_verified"] is False


@pytest.mark.parametrize('label,value', [('予約時間', '19:30'), ('Precio', '$84'), ('المخزون', '12')])
def test_source_ids_and_control_values_survive_long_urls_and_rejection_feedback(label, value):
    url = 'https://example.com/options?state=' + 'x' * 6000
    state = SimpleNamespace(url=url, title='Options', dom_state=SimpleNamespace(llm_representation=lambda: value), screenshot=None)
    async def current_page():
        return {'url': url, 'text': value, 'controls': [{'label': label, 'value': value, 'text': '', 'disabled': False}]}
    evidence = PageEvidence('operator', BrowserPolicy(), text_capture=current_page)
    asyncio.run(evidence.capture(state))
    report = dict(goal_status='answered', next_action='report', observations=[{'label': label, 'value': value, 'quote': value, 'source_url': url[:300]}])
    assert evidence.retain(BrowserReport(**report)) == 0
    assert evidence.last_rejections[0]['reason'] == 'source_not_captured'
    report['observations'][0].pop('source_url')
    report['observations'][0].update(source_id=evidence.page_state()['source_id'], control_index=0)
    assert evidence.retain(BrowserReport(**report)) == 1
    assert evidence.observations[0]['source_url'] == url
    assert evidence.observations[0]['control_state']['value'] == value
    recovered = evidence.result(error=None, elapsed=1, steps=2, done=True)
    assert recovered['report_status'] == 'completed'
    assert recovered['rejected_observations'] == 1, 'Rejected attempts stay diagnostic after correction'
    partial = {**report, 'goal_status': 'partial'}
    evidence.retain(BrowserReport(**partial))
    assert evidence.result(error=None, elapsed=1, steps=3, done=True)['report_status'] == 'partial'
    report['observations'][0]['quote'] = 'unsupported'
    assert evidence.retain(BrowserReport(**report)) == 0
    assert evidence.last_rejections[0]['reason'] == 'quote_not_captured'
    assert evidence.rejection_counts == {'source_not_captured': 1, 'quote_not_captured': 1}


def test_control_quotes_cannot_move_to_another_page_or_invalid_source_id():
    evidence = PageEvidence('operator', BrowserPolicy())
    state = SimpleNamespace(url='https://example.com/', title='Options', dom_state=None, screenshot=None)
    asyncio.run(evidence.capture(state))
    for source_id in (999, 0):
        report = BrowserReport(goal_status='answered', next_action='report', observations=[{'label': '選択', 'value': '19:30', 'quote': '19:30', 'source_id': source_id, 'control_index': 0}])
        assert evidence.retain(report) == 0


def test_batched_literal_search_preserves_exact_lines_and_control_indexes():
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserPageRead

    url = "https://example.com/results"
    lines = ["最初の値 19:30", *(f"説明 {index}" for index in range(130)), "最後の値 20:30"]
    controls = [
        {"label": "Nombre", "text": "Nombre", "visible": True},
        {"label": "Personas", "value": "2", "visible": True},
        {"label": "20:30 para 2 personas", "text": "20:30", "visible": True},
        {"tag": "SELECT", "visible": True, "text": "ausente reservado", "value": "2",
         "options": [{"text": "ausente", "value": "3", "selected": False},
                     {"text": "reservado", "value": "2", "selected": True}]},
        {"label": "ausente", "visible": False},
    ]

    async def captured():
        return {"url": url, "text": "\n".join(lines), "controls": controls}

    evidence = PageEvidence("operator", BrowserPolicy(), text_capture=captured)
    asyncio.run(evidence.capture(SimpleNamespace(url=url, title="Resultados", dom_state=None, screenshot=None)))
    params = BrowserPageRead(source_id=0, queries=["19:30", "20:30", "Personas", "ausente", "reservado"])
    result = evidence.page_state(**params.model_dump())
    matches = {row["query"]: row for row in result["query_matches"]}
    assert result["source_id"] == 0 and result["source_url"] == url
    assert matches["19:30"]["matched_line_indices"] == [0]
    assert matches["20:30"]["matched_line_indices"] == [131]
    assert matches["Personas"]["matched_control_indices"] == [1, 2]
    assert matches["ausente"]["matched_line_indices"] == matches["ausente"]["matched_control_indices"] == []
    assert matches["reservado"]["matched_control_indices"] == [3]
    assert [row["control_index"] for row in result["controls"]] == [2, 1, 3]
    assert result["controls"][-1]["selected_options"] == [{"text": "reservado", "value": "2", "selected": True}]
    assert "options" not in result["controls"][-1]
    assert result["text_lines"][-1] == {"index": 131, "text": "最後の値 20:30"}
    assert len(evidence.pages) == 1

    with pytest.raises(ValidationError):
        BrowserPageRead(query="20:30", queries=["19:30", "20:30"])


@pytest.mark.parametrize("property_name", ["label", "text"])
def test_control_display_evidence_uses_exact_visible_text(property_name):
    url = "https://example.com/results"
    display = "20:30 para 2 personas"

    async def captured():
        return {"url": url, "text": "Resultados",
                "controls": [{property_name: display, "visible": visible, "disabled": disabled}
                             for visible, disabled in ((True, False), (False, False), (True, True))]}

    evidence = PageEvidence("operator", BrowserPolicy(), text_capture=captured)
    asyncio.run(evidence.capture(SimpleNamespace(url=url, title="Resultados", dom_state=None, screenshot=None)))
    observation = {"label": "Hora", "semantic_role": "attribute", "source_id": 0,
                   "control_index": 0, "control_property": property_name}
    assert evidence.retain(BrowserReport(goal_status="answered", next_action="report",
                                         observations=[observation])) == 1
    retained, = evidence.observations
    assert retained["value"] == retained["quote"] == display
    assert retained["control_state"]["observed_property"] == property_name
    assert retained["source_url"] == url

    hidden = {**observation, "control_index": 1}
    disabled = {**observation, "control_index": 2}
    conflicting = {**observation, "value": "21:30"}
    manually_indexed = {k: v for k, v in disabled.items() if k != "control_property"}
    manually_indexed.update(value=display, quote=display)
    assert evidence.retain(BrowserReport(goal_status="answered", next_action="report",
                                         observations=[hidden, disabled, conflicting, manually_indexed])) == 0
    assert [x["reason"] for x in evidence.last_rejections] == [
        "control_property_not_captured", "control_property_not_captured",
        "control_property_value_mismatch", "quote_not_captured"]

    blocker = BrowserReport(goal_status="blocked", next_action="report", blocker="Control unavailable",
                            observations=[{**disabled, "control_property": "disabled"}])
    assert evidence.retain(blocker) == 1
    assert evidence.observations[-1]["evidence_kind"] == "source_blocker"


def test_terminal_report_can_restore_redundant_fields_from_an_exact_capture():
    from nullion.plugins.browser_plugin.browser_use_adapter import _record_observations_result

    url = "https://example.com/results"
    text = "選択肢 19:30\n第二候補  20:30\n重複\n重複"
    control = {"label": "Personas", "value": "2", "visible": True, "disabled": False}

    async def captured():
        return {"url": url, "text": text, "controls": [control]}

    evidence = PageEvidence("operator", BrowserPolicy(), text_capture=captured)
    asyncio.run(evidence.capture(SimpleNamespace(url=url, title="Resultados", dom_state=None, screenshot=None)))
    observations = [
        {"label": "一番目", "source_id": 0, "quote": "選択肢 19:30"},
        {"label": "二番目", "source_id": 0, "value": "第二候補 20:30"},
        {"label": "Personas", "source_id": 0, "control_index": 0, "control_property": "value",
         "value": "2", "quote": "Personas\nvalue: 2"},
    ]
    report = BrowserReport(goal_status="answered", next_action="report", observations=observations)
    result = _record_observations_result(evidence, report, SimpleNamespace)
    assert result.is_done and result.success and evidence.finished_report
    assert [row["value"] for row in evidence.observations] == ["選択肢 19:30", "第二候補  20:30", "2"]
    assert [row["quote"] for row in evidence.observations] == [
        "選択肢 19:30", "第二候補  20:30", "Personas\nvalue: 2"]
    assert evidence.evidence_value_repairs == 2 and not evidence.rejected

    for unsupported in (
        {"label": "partial", "source_id": 0, "value": "19:30"},
        {"label": "duplicated", "source_id": 0, "value": "重複"},
        {"label": "unbound", "value": "第二候補 20:30"},
        {"label": "invented", "source_id": 0, "quote": "第三候補 21:30"},
        {"label": "partial quote", "source_id": 0, "quote": "9:30"},
        {**observations[2], "quote": "Personas\nvalue: 3"},
    ):
        invalid = BrowserReport(goal_status="answered", next_action="report", observations=[unsupported])
        assert evidence.retain(invalid) == 0 and evidence.last_rejections


@pytest.mark.parametrize("view", ["disabled", "hidden", "sdk_only"])
def test_quote_only_report_does_not_repair_from_unavailable_controls_or_sdk_text(view):
    from nullion.plugins.browser_plugin.browser_use_adapter import _record_observations_result

    url = "https://example.com/results"
    display = "時間 19:30"

    async def captured():
        return {"url": url, "text": display, "controls": [
            {"text": display, "visible": view != "hidden", "disabled": view == "disabled"}]}

    state = SimpleNamespace(url=url, title="候補", screenshot=None,
                            dom_state=SimpleNamespace(llm_representation=lambda: display))
    evidence = PageEvidence("operator", BrowserPolicy(), text_capture=None if view == "sdk_only" else captured)
    asyncio.run(evidence.capture(state))
    report = BrowserReport(goal_status="answered", next_action="report",
                           observations=[{"label": "時間", "source_id": 0, "quote": display}])
    result = _record_observations_result(evidence, report, SimpleNamespace)
    assert not getattr(result, "is_done", False)
    assert not evidence.observations and not evidence.evidence_value_repairs
    assert evidence.last_rejections[0]["reason"] == "missing_value_or_quote"


def test_isolated_worker_cleanup_does_not_wait_for_abandoned_model_request(tmp_path, monkeypatch):
    import json
    import subprocess
    import sys
    import threading
    import time
    from nullion.plugins.browser_plugin import browser_use_worker as worker
    marker = tmp_path / 'model-started'
    release = threading.Event()
    request_started = threading.Event()
    class Client:
        model = 'external-boundary-fixture'
        def create(self, **kwargs):
            request_started.set()
            marker.touch()
            release.wait(5)
            return {'content': []}
    program = tmp_path / 'external_worker.py'
    program.write_text('''import json,os,sys,threading,time
from pathlib import Path
from urllib.request import Request,urlopen
job=json.loads(Path(sys.argv[1]).read_text())
def request():
    req=Request(job['bridge_url'], data=json.dumps({'messages': [], 'system': ''}).encode(), headers={'Authorization': 'Bearer '+job['token'], 'Content-Type': 'application/json'})
    try: urlopen(req, timeout=10).read()
    except Exception: pass
threading.Thread(target=request).start()
while not Path(sys.argv[3]).exists(): time.sleep(.01)
Path(sys.argv[2]).write_text(json.dumps({'report_status': 'partial', 'observations': [], 'blocker': 'External request cancelled'}))
os._exit(0)
''')
    original = subprocess.Popen
    def launch(args, **kwargs):
        return original([sys.executable, str(program), *args[-2:], str(marker)], **kwargs)
    monkeypatch.setattr(worker.subprocess, 'Popen', launch)
    monkeypatch.setenv('NULLION_STAGEHAND_PYTHON', sys.executable)
    results = []
    failures = []
    def run():
        try:
            results.append(worker.run_isolated_browser_task(BrowserTask(task='比較', url='https://example.com'), client=Client(), principal_id='operator', policy=BrowserPolicy(), timeout=3))
        except Exception as error:
            failures.append(error)
    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        assert request_started.wait(timeout=3), "External fixture request did not start"
        started = time.monotonic()
        thread.join(timeout=1.5)
        assert not thread.is_alive(), 'Bridge cleanup waited for the abandoned external request'
        assert not failures and results[0]['report_status'] == 'partial', failures
        assert time.monotonic() - started < 1.5
    finally:
        release.set()
        thread.join(timeout=5)


def test_large_source_report_preserves_typed_facts_and_shared_sources():
    import json
    from nullion.source_observation_contract import compact_source_observations
    report = {'result_kind': 'source_observations', 'report_status': 'partial', 'unknowns': ['燃料'],
        'observations': [{'label': f'項目 {index}', 'value': '$80', 'quote': '$80 Total', 'source_url': 'https://example.com/' + 'x' * 700, 'evidence_path': '/evidence.png', 'captured_at': 123.0} for index in range(50)]}
    assert len(json.dumps(report)) > 12_000
    compact = compact_source_observations(report)
    assert len(compact['observations']) == 50 and len(compact['sources']) == 1
    assert compact['sources'][0]['source_url'] == report['observations'][0]['source_url']
    assert compact['observations'][-1]['value'] == '$80' and compact['unknowns'] == ['燃料']
    assert len(json.dumps(compact, ensure_ascii=False)) < 12_000
    assert compact_source_observations(compact) == compact
    huge = {**report, 'observations': [{**report['observations'][0], 'quote': 'x' * 20_000}]}
    omitted = compact_source_observations(huge)
    assert omitted['omitted_observation_count'] == 1 and omitted['report_status'] == 'blocked'
    assert not omitted['observations']


def test_worker_cancellation_targets_only_its_owned_process_tree(monkeypatch):
    import signal
    from nullion.plugins.browser_plugin import browser_use_worker as worker
    calls = []
    process = SimpleNamespace(pid=4242)
    monkeypatch.setattr(worker.platform, 'system', lambda: 'Linux')
    monkeypatch.setattr(worker.os, 'killpg', lambda pid, value: calls.append((pid, value)))
    worker._signal_worker(process)
    worker._signal_worker(process, force=True)
    assert calls == [(4242, signal.SIGTERM), (4242, signal.SIGKILL)]
    monkeypatch.setattr(worker.platform, 'system', lambda: 'Windows')
    monkeypatch.setattr(worker.subprocess, 'run', lambda args, **kwargs: calls.append((args, kwargs)))
    worker._signal_worker(process, force=True)
    assert calls[-1][0] == ['taskkill', '/PID', '4242', '/T', '/F']
    assert calls[-1][1]['timeout'] == 5 and calls[-1][1]['check'] is False


def test_installer_environment_is_discovered_per_lane_without_model_calls(tmp_path, monkeypatch):
    from nullion.plugins.browser_plugin.browser_use_adapter import browser_use_available, browser_use_python
    from nullion.plugins.browser_plugin.stagehand_setup import worker_python
    monkeypatch.delenv('NULLION_STAGEHAND_PYTHON', raising=False)
    monkeypatch.setenv('NULLION_HOME', str(tmp_path))
    installed = worker_python(tmp_path)
    installed.parent.mkdir(parents=True)
    installed.write_text('installed interpreter')
    installed.chmod(0o700)
    assert browser_use_python() == str(installed)
    assert browser_use_available()
    monkeypatch.setenv('NULLION_STAGEHAND_PYTHON', str(tmp_path / 'missing'))
    assert not browser_use_available(), 'An explicit broken override must not silently change environments'


def test_setup_installs_only_worker_dependencies_and_validates_browser(tmp_path, monkeypatch):
    from nullion.plugins.browser_plugin import stagehand_setup as setup
    calls = []
    monkeypatch.setattr(setup.subprocess, 'run', lambda args, **kw: calls.append((args, kw)))
    result = setup.install_worker(tmp_path)
    assert result == setup.worker_python(tmp_path)
    assert calls[0][0] == [setup.sys.executable, '-m', 'venv', str(result.parent.parent)]
    assert all(call[0][0] == str(result) for call in calls[1:])
    assert any(call[0][2:4] == ['pip', 'check'] for call in calls)
    assert any(call[0][2:5] == ['playwright', 'install', 'chromium'] for call in calls)
    assert all(call[1]['check'] and call[1]['timeout'] <= 1200 for call in calls)
    result.parent.mkdir(parents=True, exist_ok=True)
    result.write_text('existing')
    calls.clear()
    assert setup.install_worker(tmp_path) == result
    assert all(call[0][0] == str(result) for call in calls), 'Existing worker must be reused'


def test_partial_source_delivery_requires_facts_unknowns_and_completed_scope(monkeypatch):
    from nullion import agent_orchestrator as agent
    from nullion.source_observation_contract import partial_source_report_disclosures, partial_source_report_reply
    from nullion.tools import ToolResult
    result = ToolResult('observed', 'source_reader', 'completed', {
        'result_kind': 'source_observations', 'report_status': 'partial',
        'observations': [{'value': '$80', 'quote': '$80 Total'}],
        'unknowns': ['表示されていない項目', 'Dato no mostrado']})
    scope = {'missing_callable_required_tool_names': [], 'unavailable_required_tool_names': [], 'connector_source_unavailable': False}
    monkeypatch.setattr(agent, '_completion_review_scope_contract', lambda *a, **kw: scope)
    monkeypatch.setattr(agent, '_scheduler_action_contract_missing', lambda **kw: None)
    monkeypatch.setattr(agent, '_turn_has_artifact_delivery_contract', lambda state: False)
    assert not agent._partial_source_report_delivery_ready({}, [result])
    assert partial_source_report_disclosures([result]) == ['表示されていない項目', 'Dato no mostrado']
    assert '$80 Total' in partial_source_report_reply([result],draft={'intro':'','points':[{'evidence_ids':['e0.0'],'detail':'$80 Total','relevance':'Requested price'}],'limitation_ids':['u0']})
    scope['missing_callable_required_tool_names'] = ['send_receipt']
    assert not agent._partial_source_report_delivery_ready({}, [result])
    scope['missing_callable_required_tool_names'] = []
    monkeypatch.setattr(agent, '_turn_has_artifact_delivery_contract', lambda state: True)
    monkeypatch.setattr(agent, '_completed_required_artifact_paths_for_turn', lambda *args: [])
    assert not agent._partial_source_report_delivery_ready({}, [result]), 'Missing required attachment must still be repaired'
    result.output['observations'] = []
    assert not partial_source_report_disclosures([result]), 'Unknowns alone are not a usable result'


@pytest.mark.parametrize('label,detail', [('予約日','2027-01-04 休業'),('Fecha','2027-01-04 Cerrado')])
def test_blocked_report_retains_exact_disabled_control_evidence_without_inventory_success(label,detail):
    from nullion.source_observation_contract import compact_source_observations,source_report_status
    evidence=PageEvidence('operator',BrowserPolicy())
    state=SimpleNamespace(url='https://example.com/calendar',title='Calendar',dom_state=None,screenshot=None)
    async def capture():
        return {'url':state.url,'text':detail,'controls':[{'label':detail,'text':detail,'value':'2027-01-04','disabled':True}]}
    evidence.text_capture=capture
    asyncio.run(evidence.capture(state))
    claim={'label':label,'semantic_role':'interface_control','value':detail,'quote':detail,'source_id':0,'control_index':0}
    assert evidence.retain(BrowserReport(goal_status='blocked',next_action='report',blocker=detail,observations=[claim]))==1
    output=evidence.result(error=None,elapsed=1,steps=1,done=True)
    assert output['report_status']=='blocked'
    record=output['observations'][0]
    assert record['evidence_kind']=='source_blocker' and record['control_state']['disabled'] is True
    assert record['control_state']['value']=='2027-01-04'
    compact=compact_source_observations(output)
    assert compact['observations'][0]['evidence_kind']=='source_blocker'
    assert compact['observations'][0]['quote']==detail and compact['report_status']=='blocked'
    clipped=compact_source_observations({**output,'unknowns':['x'*1500]*5},max_chars=1800)
    assert clipped['omitted_unknown_count']>0 and clipped['report_status']=='blocked'
    result=__import__('nullion.tools',fromlist=['ToolResult']).ToolResult('read','browser_run_task','completed',compact)
    assert source_report_status([result])=='blocked'
    from nullion.source_observation_contract import source_answer_context
    context=source_answer_context([result])
    assert context['evidence'][0]['value']==detail
    assert context['evidence'][0]['evidence_kind']=='source_blocker'
    from nullion.agent_orchestrator import _completion_review_evidence_result_is_positive
    assert _completion_review_evidence_result_is_positive(result), 'Captured closure is a fact, never an inventory result'
    from nullion.agent_orchestrator import _project_tool_output_for_repair
    assert _project_tool_output_for_repair('browser_run_task',compact)['observations'][0]['evidence_kind']=='source_blocker'
    assert not _completion_review_evidence_result_is_positive(type(result)('unquoted','browser_run_task','completed',
        {**compact,'observations':[]}))


def test_blocked_report_still_rejects_invented_quote_and_keeps_prior_facts():
    evidence=PageEvidence('operator',BrowserPolicy())
    state=SimpleNamespace(url='https://example.com/',title='Page',dom_state=SimpleNamespace(llm_representation=lambda:'A $80'),screenshot=None)
    asyncio.run(evidence.capture(state))
    evidence.retain(BrowserReport(goal_status='partial',next_action='alternative_source',observations=[{'label':'A','value':'$80','quote':'A $80'}]))
    assert evidence.retain(BrowserReport(goal_status='blocked',next_action='report',blocker='Unknown',observations=[{'label':'B','value':'$90','quote':'B $90'}]))==0
    assert evidence.last_rejections[0]['reason']=='quote_not_captured'
    output=evidence.result(error=None,elapsed=2,steps=2,done=True)
    assert output['report_status']=='partial' and output['observations'][0]['value']=='$80'


@pytest.mark.parametrize('mutation',['marker','quote','source','timestamp','index','url'])
def test_blocker_proof_requires_native_capture_provenance(mutation):
    from copy import deepcopy
    from nullion.source_observation_contract import has_captured_blocker_evidence
    output={'result_kind':'source_observations','report_status':'blocked','page_url':'https://example.com/',
        'sources':[{'source_url':'https://example.com/','captured_at':10.0}],
        'observations':[{'evidence_kind':'source_blocker','value':'休業','quote':'2027-01-04 休業','source_index':0}]}
    assert has_captured_blocker_evidence(output)
    changed=deepcopy(output)
    if mutation=='marker':changed['observations'][0].pop('evidence_kind')
    elif mutation=='quote':changed['observations'][0]['value']='Disponible'
    elif mutation=='source':changed['sources']=[]
    elif mutation=='timestamp':changed['sources'][0]['captured_at']=True
    elif mutation=='index':changed['observations'][0]['source_index']=99
    elif mutation=='url':changed['sources'][0]['source_url']='file:///private/source'
    assert not has_captured_blocker_evidence(changed)


def test_on_demand_visual_inspection_cannot_write_or_attach_an_extra_file():
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserVisualInspection, _register_visual_inspection
    with pytest.raises(ValidationError):
        BrowserVisualInspection(file_name='unrequested.png')
    actions = {}
    def action(description, param_model):
        def register(function):
            actions[function.__name__] = function
            return function
        return register
    controller = SimpleNamespace(registry=SimpleNamespace(action=action))
    _register_visual_inspection(controller, lambda **kwargs: kwargs)
    result = asyncio.run(actions['screenshot'](BrowserVisualInspection()))
    assert result['metadata'] == {'include_screenshot':True}
    assert 'attachments' not in result


@pytest.mark.parametrize('state',['completed','failed','choice','read'])
def test_first_adaptive_call_returns_preflight_without_starting_worker(monkeypatch,state):
    from nullion.plugins.browser_plugin import browser_use_adapter as adapter
    from nullion.plugins.browser_plugin import browser_use_worker as worker
    from nullion.tools import ToolResult
    monkeypatch.setattr(adapter,'browser_use_python',lambda:'/test/python')
    calls=[]
    def external(task,**kwargs):
        calls.append(task)
        assert task.prior_source_steps[-1]['output']['documents'][0]['text']=='Observed search controls'
        return {'artifact_paths':[],'report_status':'completed','goal_status':'answered','observations':[]}
    monkeypatch.setattr(worker,'run_isolated_browser_task',external)
    def read(inv):
        return ToolResult(inv.invocation_id,inv.tool_name,'failed' if state=='failed' else 'completed',{
            'result_kind':'browser_page_collection','completed_pages':0 if state=='failed' else 1,
            'documents':[{'url':'https://source.test/','text':'Observed search controls'}],
            'strategy':{'kind':'native_read_preflight','adaptive_browser_started':False},
            **({'requires_user_choice':True} if state=='choice' else {})})
    inv=ToolInvocation('preflight','browser_run_task','operator',{
        'task':'確認','url':'https://source.test/',
        'execution_kind':'read' if state=='read' else 'adaptive_interaction',
        'interaction_reason':'Use the observed form controls'})
    result=browser_task_handler(lambda:object(),BrowserPolicy(),read_preflight=read)(inv)
    assert not calls
    assert result.status == ('failed' if state == 'failed' else 'completed')
    assert result.output['strategy']['adaptive_browser_started'] is False



@pytest.mark.parametrize("change", [None, "excerpt", "quote", "request", "principal", "page", "mutation"])
def test_native_browser_input_requires_current_page_evidence(change):
    from dataclasses import replace
    from nullion.plugins.browser_plugin.browser_reads import BrowserReadFirstPolicy
    from nullion.tools import ToolResult

    url = "https://example.test/"
    evidence = "人数を選択してください"
    invoke = ToolInvocation("choice", "browser_run_task", "operator", {
        "task": "空き状況", "url": url, "execution_kind": "clarify",
        "user_input": {"reason": "missing_parameter", "evidence_quote": evidence,
                       "question": "何名ですか？", "options": ["2名", "3名"]},
    }, flow_context={"request_id": "this-request"})
    policy = BrowserReadFirstPolicy()
    if change == "excerpt":
        policy.remember_input_excerpt(replace(invoke, invocation_id="source", tool_name="browser_snapshot"), url, evidence)
        assert not policy.read_result(invoke, url), "An excerpt cannot replace a complete native page read"
    else:
        policy.remember_result(invoke, ToolResult("source", "browser_read_pages", "completed", {
            "pages": [{"page_url": url}],
            "documents": [{"url": url, "text": evidence}],
        }))
    if change == "quote":
        invoke.arguments["user_input"]["evidence_quote"] = "確認済み"
    elif change == "request":
        invoke = replace(invoke, flow_context={"request_id": "other-request"})
    elif change == "principal":
        invoke = replace(invoke, principal_id="other-principal")
    elif change == "page":
        invoke.arguments["url"] = url + "other"
    elif change == "mutation":
        policy.invalidate_reads(invoke)
    handler = browser_task_handler(lambda: pytest.fail("Clarification must never load a browser model"),
                                   BrowserPolicy(), read_policy=policy)
    result = handler(invoke)
    if change in (None, "excerpt"):
        assert result.output["source_invocation_id"] == "source"
        assert [option["number"] for option in result.output["recovery_options"]] == [1, 2]
    else:
        assert result.status == "failed"
        assert result.output["reason"] == "browser_input_evidence_unverified"


def test_same_request_does_not_reopen_worker_after_page_capture_stalls(monkeypatch):
    from dataclasses import replace
    from nullion.plugins.browser_plugin import browser_use_adapter as adapter, browser_use_worker
    from nullion.plugins.browser_plugin.browser_reads import BrowserReadFirstPolicy

    policy = BrowserReadFirstPolicy()
    calls = []
    def worker(task, **kwargs):
        calls.append(task.url)
        return {"report_status": "partial", "failure_reason": "browser_page_capture_stalled",
                "observations": [{"value": "verified finding"}], "artifact_paths": []}
    monkeypatch.setattr(adapter, "browser_use_python", lambda: "/worker")
    monkeypatch.setattr(browser_use_worker, "run_isolated_browser_task", worker)
    request = ToolInvocation("start", "browser_run_task", "operator", {
        "task": "空き状況", "url": "https://example.test/a", "execution_kind": "adaptive_interaction",
        "interaction_reason": "The captured control requires interaction.",
    }, flow_context={"request_id": "req"})
    handler = browser_task_handler(object, BrowserPolicy(), read_policy=policy)
    assert handler(request).output["observations"] == [{"value": "verified finding"}]
    duplicate = handler(replace(request, invocation_id="duplicate"))
    assert duplicate.status == "failed" and duplicate.output["executed"] is False
    assert calls == ["https://example.test/a"]
    handler(replace(request, invocation_id="different-url", arguments={**request.arguments, "url": "https://example.test/b"}))
    handler(replace(request, invocation_id="different-request", flow_context={"request_id": "other"}))
    assert calls == ["https://example.test/a", "https://example.test/b", "https://example.test/a"]


def test_browser_snapshot_model_view_keeps_bounded_instructions():
    from nullion.agent_orchestrator import _compact_browser_snapshot_for_model_context

    prerequisites = "空き時間を見るには人数を選択してください。"
    snapshot = {"page_text_excerpt": prerequisites + "A" * 2500, "elements": []}
    view = _compact_browser_snapshot_for_model_context({"snapshot": snapshot})
    assert view["page_text_excerpt"].startswith(prerequisites)
    assert len(view["page_text_excerpt"]) == 1800


def test_partial_report_does_not_finish_with_a_pending_required_control(tmp_path,monkeypatch):
    from nullion.plugins.browser_plugin.browser_use_adapter import _record_observations_result
    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT',str(tmp_path/'workspaces'))
    async def read():
        return {'url':'https://example.com/','text':'Cedar 37','controls':[
            {'tag':'INPUT','value':'2031-04-09','label':'Date','visible':True,'disabled':False}]}
    evidence=PageEvidence('operator',BrowserPolicy(),text_capture=read)
    state=SimpleNamespace(url='https://example.com/',title='記録',screenshot=None,
        dom_state=SimpleNamespace(llm_representation=lambda:'Cedar 37'))
    asyncio.run(evidence.capture(state,step=1))
    report=BrowserReport(goal_status='partial',next_action='report',
        observations=[{'label':'記録','value':'37','quote':'Cedar 37','source_id':0}],
        pending_controls=[{'source_id':0,'control_index':0}])
    result=_record_observations_result(evidence,report,lambda **kw:SimpleNamespace(**kw))
    assert not getattr(result,'is_done',False) and not evidence.finished_report
    assert evidence.pending_controls and evidence.next_action=='alternative_source'


@pytest.mark.parametrize('label', ['選択状態', 'Estado seleccionado', 'الحالة المحددة'])
@pytest.mark.parametrize('checked', [False, True])
def test_captured_url_and_control_property_finish_without_page_text_repair(label, checked):
    from nullion.plugins.browser_plugin.browser_use_adapter import _record_observations_result
    from nullion.source_observation_contract import compact_source_observations
    url = 'https://example.com/results?date=2031-04-09&stops=0'
    evidence = PageEvidence('operator', BrowserPolicy())
    async def captured():
        return {'url':url, 'text':'Cedar 37', 'controls':[{'label':label, 'text':label,
            'value':'on', 'checked':checked, 'disabled':False, 'type':'checkbox'}]}
    evidence.text_capture = captured
    state = SimpleNamespace(url=url, title='Cedar', dom_state=None, screenshot=None)
    asyncio.run(evidence.capture(state))
    report = BrowserReport(goal_status='answered', next_action='report', observations=[
        {'label':'Cedar', 'semantic_role':'entity', 'value':'37', 'quote':'Cedar 37', 'source_id':0},
        {'label':'URL', 'semantic_role':'context', 'value':url, 'quote':url, 'source_id':0},
        {'label':label, 'semantic_role':'interface_control', 'control_index':0, 'source_id':0,
         'control_property':'checked'}])
    result = _record_observations_result(evidence, report, lambda **kw:SimpleNamespace(**kw))
    assert result.is_done is True and evidence.rejected == 0
    assert evidence.observations[1]['quote'] == url
    assert evidence.observations[1]['evidence_kind'] == 'captured_source_url'
    property_record = evidence.observations[2]
    assert property_record['value'] == ('true' if checked else 'false')
    assert property_record['control_state']['observed_property'] == 'checked'
    assert property_record['control_state']['checked'] is checked
    output = compact_source_observations(evidence.result(error=None, elapsed=1, steps=1, done=True))
    assert output['observations'][2]['control_state']['observed_property'] == 'checked'
    assert output['observations'][2]['value'] == property_record['value']


@pytest.mark.parametrize('mutation', ['wrong_value', 'wrong_quote', 'missing_property', 'missing_control',
    'wrong_url', 'entity_url', 'conflicting_selection', 'oversized'])
def test_native_property_evidence_rejects_mismatches_and_keeps_text_claims_strict(mutation):
    url = 'https://example.com/results'
    evidence = PageEvidence('operator', BrowserPolicy())
    async def captured():
        return {'url':url, 'text':'Cedar 37', 'controls':[{'label':'Filter', 'text':'Filter', 'checked':False,
            'value':'x'*2001 if mutation == 'oversized' else 'on'}]}
    evidence.text_capture = captured
    asyncio.run(evidence.capture(SimpleNamespace(url=url, title='Cedar', dom_state=None, screenshot=None)))
    observation = {'label':'Filter', 'semantic_role':'interface_control', 'source_id':0,
        'control_index':0, 'control_property':'checked'}
    if mutation == 'wrong_value': observation['value'] = 'true'
    if mutation == 'wrong_quote': observation['quote'] = 'Invented control'
    if mutation == 'missing_property': observation['control_property'] = 'expanded'
    if mutation == 'missing_control': observation.pop('control_index')
    if mutation == 'conflicting_selection': observation['text_selection'] = {'source_id':0, 'start_line':0, 'end_line':0}
    if mutation == 'oversized': observation['control_property'] = 'value'
    if mutation in {'wrong_url', 'entity_url'}:
        observation = {'label':'URL', 'semantic_role':'entity' if mutation == 'entity_url' else 'context',
            'source_id':0, 'value':url + ('?invented=1' if mutation == 'wrong_url' else '')}
    assert evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[observation])) == 0
    assert evidence.last_rejections and not evidence.observations


def test_page_read_keeps_exact_data_for_one_step_and_only_capture_id_in_history():
    from nullion.plugins.browser_plugin.browser_use_adapter import _page_state_action_result

    state = {'source_id': 0, 'text_lines': [{'index': 10, 'text': 'Verified 37'}]}
    result = _page_state_action_result(state, lambda **fields: SimpleNamespace(**fields))
    import json
    assert json.loads(result.extracted_content) == state
    assert result.include_extracted_content_only_once is True
    assert 'source_id=0' in result.long_term_memory
    assert 'Verified 37' not in result.long_term_memory


def test_implicit_repair_feedback_does_not_repeat_a_select_catalog():
    from nullion.plugins.browser_plugin.browser_use_adapter import _page_state_action_result
    import json

    control = {"control_index": 0, "tag": "SELECT", "text": "A B C",
               "options": [{"text": label, "selected": label == "B"} for label in "ABC"]}
    state = {"source_id": 1, "controls": [control]}
    result = _page_state_action_result({"current_page": state, "rejected": ["example"]},
                                       lambda **fields: SimpleNamespace(**fields))
    content = json.loads(result.extracted_content)
    assert content["rejected"] == ["example"]
    preview, = content["current_page"]["controls"]
    assert preview["selected_options"] == [{"text": "B", "selected": True}] and "options" not in preview
    assert result.include_extracted_content_only_once is True and "source_id=1" in result.long_term_memory


def test_interaction_stall_resets_for_same_url_state_and_new_findings():
    from nullion.plugins.browser_plugin.browser_use_adapter import _BrowserStepProgress

    guard = _BrowserStepProgress()
    page = {'url': 'https://example.test/details', 'text': '確認',
            'controls': [{'role': 'option', 'selected': False}], 'viewport': [0, 0, 800, 600]}
    action = [{'wait': {'seconds': 1}}]
    assert not guard.stalled(page, action, 0)
    assert not guard.stalled(page, action, 0)
    page['controls'][0]['selected'] = True
    assert not guard.stalled(page, action, 0)
    assert not guard.stalled(page, action, 0)
    page['viewport'] = [0, 100, 800, 600]
    assert not guard.stalled(page, action, 0)
    assert not guard.stalled(page, action, 0)
    assert not guard.stalled(page, action, 1)
    assert not guard.stalled(page, action, 1)
    assert guard.stalled(page, action, 1)
    nested_scroll = [{'scroll': {'down': True, 'index': 2}}]
    assert all(not guard.stalled(page, nested_scroll, 1) for _ in range(4))
