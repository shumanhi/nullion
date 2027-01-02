from __future__ import annotations

import asyncio
import base64
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st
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
    from tests.browser_sdk_comparison import _record_observations_result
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
    monkeypatch.setattr('nullion.plugins.browser_plugin.adaptive_browser.run_adaptive_browser_task',inline)
    monkeypatch.setattr(worker,'run_isolated_browser_task',received)
    handle=browser_task_handler(lambda:object(),policy)
    result=handle(ToolInvocation('admin','browser_run_task','admin-fixture',{'task':'比較','url':'http://127.0.0.1/local'}))
    assert result.status=='completed' and len(seen)==1
    assert policy.block_private is True
    denied=handle(ToolInvocation('viewer','browser_run_task','viewer-fixture',{'task':'Comparar','url':'http://127.0.0.1/local'}))
    assert denied.status=='failed' and len(seen)==1
    assert policy.block_private is True


@pytest.mark.parametrize("isolated", [False, True])
def test_every_step_of_a_browser_task_names_its_owner_to_the_provider(monkeypatch, isolated):
    """Without it a provider reuses nothing of the steps before, however alike they are."""
    from uuid import UUID

    from nullion import model_clients
    from nullion.connections import workspace_id_for_principal
    from nullion.plugins.browser_plugin import browser_use_adapter as adapter, browser_use_worker as worker

    monkeypatch.setattr(adapter, "browser_use_python", lambda: "/test/python" if isolated else None)
    keys = []

    class Client:
        def create(self, **request):
            keys.append(model_clients._prompt_profile("codex", "m", "", [], account=["account-a"]))
            return {"content": []}

    def external(task, *, client, **_):
        with worker.browser_model_bridge(client) as job:
            for _ in range(2):
                worker.BridgeModelClient(job).create(messages=[], tools=[], system="", max_tokens=9, timeout=20)
        return {"artifact_paths": [], "report_status": "partial"}

    async def inline(task, *, client, **_):
        for _ in range(2):
            await asyncio.to_thread(client.create)
        return {"artifact_paths": [], "report_status": "partial"}

    monkeypatch.setattr("nullion.plugins.browser_plugin.adaptive_browser.run_adaptive_browser_task", inline)
    monkeypatch.setattr(worker, "run_isolated_browser_task", external)
    handle = browser_task_handler(Client, BrowserPolicy())
    for person in ("person-a", "person-b"):
        handle(ToolInvocation(person, "browser_run_task", person, {"task": "比較", "url": "https://example.com/"}))
    assert all(keys) and keys[0] == keys[1] != keys[2] == keys[3], keys
    # The chat sends the same value for this person. It is a hash and holds no name.
    with model_clients.model_prompt_context("person-a", workspace=workspace_id_for_principal("person-a")):
        assert keys[0] == model_clients._prompt_profile("codex", "m", "", [], account=["account-a"])
    assert UUID(keys[0]) and not any(word in keys[0] for word in ("person", "account"))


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
    # The hidden control of that name stays out. The visible list offers it as a choice.
    assert matches["ausente"]["matched_line_indices"] == [] and matches["ausente"]["matched_control_indices"] == [3]
    assert matches["ausente"]["only_among_choices"] is True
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
        "value_not_in_cited_text", "quote_not_captured"]

    blocker = BrowserReport(goal_status="blocked", next_action="report", blocker="Control unavailable",
                            observations=[{**disabled, "control_property": "disabled"}])
    assert evidence.retain(blocker) == 1
    assert evidence.observations[-1]["evidence_kind"] == "source_blocker"


def test_terminal_report_can_restore_redundant_fields_from_an_exact_capture():
    from tests.browser_sdk_comparison import _record_observations_result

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
        {**observations[2], "value": "3"},
    ):
        invalid = BrowserReport(goal_status="answered", next_action="report", observations=[unsupported])
        assert evidence.retain(invalid) == 0 and evidence.last_rejections


@pytest.mark.parametrize("view", ["disabled", "hidden", "sdk_only"])
def test_quote_only_report_does_not_repair_from_unavailable_controls_or_sdk_text(view):
    from tests.browser_sdk_comparison import _record_observations_result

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
    monkeypatch.setenv('NULLION_BROWSER_WORKER_PYTHON', sys.executable)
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


def test_browser_worker_reuses_app_environment_without_model_calls(monkeypatch):
    import sys

    from nullion.plugins.browser_plugin.browser_use_adapter import browser_use_available, browser_use_python

    monkeypatch.delenv('NULLION_BROWSER_WORKER_PYTHON', raising=False)
    assert browser_use_python() == sys.executable
    assert browser_use_available()
    monkeypatch.setenv('NULLION_BROWSER_WORKER_PYTHON', '/missing/nullion-test-python')
    assert not browser_use_available()


def test_partial_source_delivery_requires_observations_and_preserves_disclosures():
    from nullion.source_observation_contract import partial_source_report_disclosures, partial_source_report_reply
    from nullion.tools import ToolResult
    result = ToolResult('observed', 'source_reader', 'completed', {
        'result_kind': 'source_observations', 'report_status': 'partial',
        'observations': [{'value': '$80', 'quote': '$80 Total'}],
        'unknowns': ['表示されていない項目', 'Dato no mostrado']})
    assert partial_source_report_disclosures([result]) == ['表示されていない項目', 'Dato no mostrado']
    assert '$80 Total' in partial_source_report_reply([result],draft={'intro':'','points':[{'evidence_ids':['e0.0'],'detail':'$80 Total','relevance':'Requested price'}],'limitation_ids':['u0']})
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
    from nullion.agent_turn.context import _project_tool_output_for_repair
    assert _project_tool_output_for_repair('browser_run_task',compact)['observations'][0]['evidence_kind']=='source_blocker'
    unquoted = type(result)('unquoted','browser_run_task','completed',{**compact,'observations':[]})
    assert not (source_answer_context([unquoted]) or {}).get('evidence')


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
    from tests.browser_sdk_comparison import BrowserVisualInspection, _register_visual_inspection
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
    from nullion.agent_turn.context import _compact_browser_snapshot_for_model_context

    prerequisites = "空き時間を見るには人数を選択してください。"
    snapshot = {"page_text_excerpt": prerequisites + "A" * 2500, "elements": []}
    view = _compact_browser_snapshot_for_model_context({"snapshot": snapshot})
    assert view["page_text_excerpt"].startswith(prerequisites)
    assert len(view["page_text_excerpt"]) == 1800


def test_partial_report_does_not_finish_with_a_pending_required_control(tmp_path,monkeypatch):
    from tests.browser_sdk_comparison import _record_observations_result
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
    from tests.browser_sdk_comparison import _record_observations_result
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


@pytest.mark.parametrize('mutation', ['wrong_value', 'missing_property', 'missing_control',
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
    if mutation == 'missing_property': observation['control_property'] = 'expanded'
    if mutation == 'missing_control': observation.pop('control_index')
    if mutation == 'conflicting_selection': observation['text_selection'] = {'source_id':0, 'start_line':0, 'end_line':0}
    if mutation == 'oversized': observation['control_property'] = 'value'
    if mutation in {'wrong_url', 'entity_url'}:
        observation = {'label':'URL', 'semantic_role':'entity' if mutation == 'entity_url' else 'context',
            'source_id':0, 'value':url + ('?invented=1' if mutation == 'wrong_url' else '')}
    assert evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[observation])) == 0
    assert evidence.last_rejections and not evidence.observations
    for name in ("control_index", "control_property"):
        assert evidence.last_rejections[-1].get(name) == observation.get(name)


def test_page_read_keeps_exact_data_for_one_step_and_only_capture_id_in_history():
    from tests.browser_sdk_comparison import _page_state_action_result

    state = {'source_id': 0, 'text_lines': [{'index': 10, 'text': 'Verified 37'}]}
    result = _page_state_action_result(state, lambda **fields: SimpleNamespace(**fields))
    import json
    assert json.loads(result.extracted_content) == state
    assert result.include_extracted_content_only_once is True
    assert 'source_id=0' in result.long_term_memory
    assert 'Verified 37' not in result.long_term_memory


def test_implicit_repair_feedback_does_not_repeat_a_select_catalog():
    from tests.browser_sdk_comparison import _page_state_action_result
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
    from tests.browser_sdk_comparison import _BrowserStepProgress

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


@settings(deadline=None, max_examples=66)
@given(st.sampled_from(["prose", "empty", "schema", "wrong", "cancel", "provider", "action", "fill", "press", "valid", "target"]),
       st.booleans(), st.sampled_from(["前へ", "رسوم", "Στάση"]))
def test_invalid_decision_correction_never_replays_an_action(case, persistent, label):
    from nullion.plugins.browser_plugin.adaptive_browser import BrowserDecisionModel, _DecisionError
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserPageRead, BrowserControlSelection
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationControls, TargetUnavailable
    from nullion.tools import tool_execution_cancellation_scope

    calls = []
    def provider(**options):
        calls.append(options)
        good = {"type": "tool_use", "name": "browser_control_action", "input": {"target": "a1", "method": "click"}}
        if case == "provider":
            raise ValueError("upstream error")
        failures = {
            "prose": [{"type": "text", "text": "a1 " + json.dumps(good)}], "empty": [], "wrong": [{**good, "name": "unavailable"}],
            "schema": [{**good, "name": "inspect_browser_evidence", "input": {"start_line": -1}}],
            "action": [{**good, "input": {"target": "a1", "method": "unsupported"}}],
            "fill": [{**good, "input": {"target": "a1", "method": "fill"}}],
            "press": [{**good, "input": {"target": "a1", "method": "press", "arguments": []}}],
            "target": [{**good, "input": {"target": "a2", "method": "click"}}],
        }
        content = failures.get(case, [good]) if persistent or len(calls) == 1 else [good]
        return {"content": content, "usage": {"input_tokens": 7, "output_tokens": 2}}

    model = BrowserDecisionModel(SimpleNamespace(create=provider), BrowserReport, BrowserPageRead,
                                 BrowserControlSelection, lambda *a, **kw: None)
    controls = NavigationControls({"a1": "n-1"})
    correction = case not in {"valid", "target", "cancel", "provider"}
    with tool_execution_cancellation_scope(lambda: case == "cancel" and bool(calls)):
        step = model.choose([{"role": "user", "content": label}], label, actions=controls)
        if case in {"target", "provider", "cancel"}:
            with pytest.raises({"target": TargetUnavailable, "provider": ValueError, "cancel": InterruptedError}[case]):
                asyncio.run(step)
        elif persistent and correction:
            with pytest.raises(_DecisionError):
                asyncio.run(step)
        else:
            _, action = asyncio.run(step)
            assert action.target == "n-1" and action.method == "click"
    assert len(calls) == model.performance["model_calls"] == 1 + int(correction)
    if case != "provider":
        assert model.performance["input_tokens"] == 7 * len(calls)
    if correction:
        assert calls[1]["tools"] == calls[0]["tools"] and calls[1]["messages"] == calls[0]["messages"]
        assert model.performance["decision_repairs"] == 1
        assert model.performance["decision_errors"] == 1 + int(persistent)


@given(st.lists(st.text("時刻空席abc", min_size=1, max_size=6), min_size=1, max_size=12))
def test_a_page_search_of_any_length_runs_and_names_the_terms_it_left_out(terms):
    from nullion.plugins.browser_plugin.browser_use_adapter import MAX_PAGE_QUERIES, BrowserPageRead
    from nullion.plugins.browser_plugin.page_search import search_visit

    page = {"url": "https://example.com", "title": "", "text_lines": ["空席 19:30"], "controls": []}
    request = BrowserPageRead(queries=terms)
    found = search_visit([page], 0, 0, 0, request.queries)
    unique = list(dict.fromkeys(terms))
    assert [row["query"] for row in found["query_matches"]] == unique[:MAX_PAGE_QUERIES]
    assert found.get("queries_not_searched", []) == unique[MAX_PAGE_QUERIES:]


@pytest.mark.parametrize("kind,wide,whole", [(1, 0, True), (4, 0, True), (0, 0, False), (3, 1500, False)])
def test_a_page_search_shows_the_whole_row_of_each_hit(kind, wide, whole):
    from nullion.plugins.browser_plugin.page_search import search_visit

    names = [f"Hôtel {number}" for number in range(12)]
    rows = ["\n".join([name, *(f"détail {line} " + "x" * (wide // 10) for line in range(10)), f"{100 + number} €", "Voir", "Photos", "Plan"])
            for number, name in enumerate(names)]
    text = "Hôtels à Lyon\n" + "\n".join(rows)
    marks, start = [], len("Hôtels à Lyon\n")
    for row in rows:
        marks.append((start, start + len(row), 1, kind))
        start += len(row) + 1
    page = {"url": "https://example.com", "title": "", "text_lines": text.splitlines(), "visible_text": text,
            "marks": marks, "controls": []}
    found = search_visit([page], 0, 0, 0, ("€",))
    shown = [line["text"] for line in found["text_lines"]]
    assert [name in shown for name in names] == [whole] * 12
    # A search that goes on below a line does not bring back what stands above it.
    later = search_visit([page], 0, 30, 0, ("€",))
    assert min(line["index"] for line in later["text_lines"]) >= 30


@pytest.mark.parametrize("role,value,explained", [("combobox", "東京", True), ("combobox", "", False), (None, "東京", False)])
def test_text_in_a_choice_field_is_reported_as_not_chosen(role, value, explained):
    from nullion.plugins.browser_plugin.adaptive_browser import _remaining_interaction

    control = {"tag": "INPUT", "label": "到着", "value": value, "role": role}
    evidence = SimpleNamespace(user_choice=None, pending_controls=[{"source_id": 0, "control_index": 0}],
                               pages=[{"controls": [control]}])
    row, = _remaining_interaction(evidence, {"actions": []}, None)["pending_controls"]
    assert row["control_index"] == 0 and (row.get("typed") == value) == explained and ("next" in row) == explained


def _decide(contents, *, image=None, fail_images=False, task="予約"):
    from nullion.plugins.browser_plugin.adaptive_browser import BrowserDecisionModel
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserControlSelection, BrowserPageRead
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationControls

    calls = []

    def provider(**options):
        calls.append({**options, "messages": list(options["messages"])})
        if fail_images and '"image"' in json.dumps(options["messages"]):
            raise RuntimeError("image input is not supported")
        return {"content": contents[min(len(calls), len(contents)) - 1]}

    model = BrowserDecisionModel(SimpleNamespace(create=provider), BrowserReport, BrowserPageRead,
                                 BrowserControlSelection, lambda *a, **kw: None)
    model.image = image
    name, value = asyncio.run(model.choose([{"role": "user", "content": task}], "予約",
                                           actions=NavigationControls({"a1": "n1", "a2": "n2"})))
    return model, calls, name, value


def test_what_a_step_offers_starts_the_same_on_every_page():
    from nullion.plugins.browser_plugin.adaptive_browser import BrowserDecisionModel
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserControlSelection, BrowserPageRead
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationControls

    calls = []

    def provider(**options):
        calls.append(json.dumps(options["tools"]))
        return {"content": [_call(next(iter(offered)))]}

    model = BrowserDecisionModel(SimpleNamespace(create=provider), BrowserReport, BrowserPageRead,
                                 BrowserControlSelection, lambda *a, **kw: None)
    for offered, model.earlier_pages, model.scoped in [({"a1": "n1"}, [], False), ({"a7": "n7", "a8": "n8"}, [], False),
                                                       ({"a9": "n9"}, [0], False), ({"a9": "n9"}, [0, 3], True)]:
        asyncio.run(model.choose([{"role": "user", "content": "予約"}], "予約", actions=NavigationControls(offered)))
    assert calls[0] == calls[1] and all(call.startswith(calls[0][:-1]) for call in calls), calls
    assert calls[3].startswith(calls[2][:calls[2].index('"enum": [0')])


def _call(target, method="click", **fields):
    return {"type": "tool_use", "name": "browser_control_action", "input": {"target": target, "method": method, **fields}}


def test_steps_are_written_only_into_a_folder_that_exists(monkeypatch, tmp_path):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    _decide([[_call("a1")]])
    assert not list(tmp_path.iterdir())
    folder = tmp_path / "browser-step-log"
    folder.mkdir()
    _decide([[_call("a1")]], image="secretpixels")
    file, = folder.iterdir()
    step = json.loads(file.read_text(encoding="utf-8"))
    assert file.stat().st_mode & 0o077 == 0 and "secretpixels" not in file.read_text(encoding="utf-8")
    assert step["shown"][0] == "予約" and step["response"]["content"] == [_call("a1")]


def test_steps_are_written_only_into_a_folder_that_exists(monkeypatch, tmp_path):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    _decide([[_call("a1")]])
    assert not list(tmp_path.iterdir())
    folder = tmp_path / "browser-step-log"
    folder.mkdir()
    key = "sk-proj-" + "Ab3dEf6hIj" * 5
    _, _, _, action = _decide([[_call("a1", "fill", arguments=[key])]], image="secretpixels", task=f"予約 {key}")
    file, = folder.iterdir()
    text = file.read_text(encoding="utf-8")
    assert action.arguments == [key]
    assert file.stat().st_mode & 0o077 == 0 and "secretpixels" not in text and key not in text
    step = json.loads(text)
    assert step["shown"][0].startswith("予約") and step["response"]["content"][0]["input"]["target"] == "a1"


def test_an_unavailable_step_log_costs_no_step(monkeypatch):
    def broken():
        raise RuntimeError("no home")

    monkeypatch.setattr("nullion.runtime_home.nullion_runtime_home", broken)
    _, _, _, action = _decide([[_call("a1")]])
    assert action.target == "n1"


@pytest.mark.parametrize("reply,expected", [
    ([_call("a1", "fill", arguments=["東京"]), _call("a2")], ["n1", "n2"]),
    ([_call("a1"), _call("a1")], ["n1"]),
    ([_call("a1"), {**_call("a2"), "name": "record_browser_evidence"}], ["n1"]),
    ([_call("a1"), _call("a9"), _call("a2")], ["n1"]),
    ([_call("a1", then=[{"target": "a2", "method": "hover"}]), _call("a2")], ["n1", "n2", "n2"]),
])
def test_separate_action_calls_become_ordered_steps(reply, expected):
    _, calls, _, action = _decide([reply])
    assert [action.target, *(step.target for step in action.then)] == expected and len(calls) == 1


@pytest.mark.parametrize("key", ["input", "arguments", "parameters"])
@pytest.mark.parametrize("wrap", ["{}", "```json\n{}\n```"])
@pytest.mark.parametrize("encoded", [False, True])
def test_one_decision_written_as_json_text_is_accepted(key, wrap, encoded):
    value = _call("a2")["input"]
    text = wrap.replace("{}", json.dumps({"name": "browser_control_action", key: json.dumps(value) if encoded else value}))
    _, calls, name, action = _decide([[{"type": "text", "text": text}]])
    assert name == "browser_control_action" and action.target == "n2" and len(calls) == 1


@pytest.mark.parametrize("text", [
    "a2", "次は a2 を押します", '{"name":"browser_control_action","input":{"target":"a2","method":"click"}} a1',
    '{"name":"browser_control_action","input":{"target":"a1","method":"click"}}{"name":"browser_control_action","input":{"target":"a2","method":"click"}}',
    '{"name":"browser_control_action","input":{"target":"a1","method":"click","then":[{"target":"a2","method":"click"}]}}',
    '{"name":"unoffered_tool","input":{}}', '{"target":"a1","method":"click"}', '{"name":"browser_control_action","input":{"target":"a1"',
])
def test_an_unclear_written_decision_is_asked_again_and_never_guessed(text):
    model, calls, _, action = _decide([[{"type": "text", "text": text}], [_call("a2")]])
    assert action.target == "n2" and len(calls) == 2 and model.performance["decision_repairs"] == 1


def test_a_model_that_rejects_images_continues_from_the_page_text():
    model, calls, _, action = _decide([[_call("a1")]], image="aW1n", fail_images=True)
    assert action.target == "n1" and len(calls) == model.performance["model_calls"] == 2
    assert '"image"' not in json.dumps(calls[1]["messages"]) and not model.images_accepted
    assert "inspect_current_screenshot" not in {tool["name"] for tool in calls[1]["tools"]}
    accepted, calls, _, _ = _decide([[_call("a1")]], image="aW1n")
    assert accepted.images_accepted and len(calls) == 1


@given(st.sampled_from(["click", "hover", "press", "fill"]), st.text(max_size=80))
def test_navigation_action_keeps_only_arguments_used_for_dispatch(method, value):
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationControls

    offered = NavigationControls({"a1": "n1"})
    raw = {"target": "a1", "method": method}
    action = offered.resolve({**raw, "arguments": [value]})
    if method in {"press", "fill"}:
        assert action.arguments == [value]
        with pytest.raises(ValidationError):
            offered.resolve(raw)
    else:
        assert action.arguments == [] and action == offered.resolve(raw)


@given(st.lists(st.sampled_from(["a1", "a2", "a9"]), max_size=5))
def test_follow_up_steps_stop_at_the_first_unlisted_control(targets):
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationControls

    controls = NavigationControls({"a1": "n1", "a2": "n2"})
    action = controls.resolve({"target": "a1", "method": "click",
                               "then": [{"target": target, "method": "click"} for target in targets]})
    known = targets[:targets.index("a9")] if "a9" in targets else targets
    assert [step.target for step in action.then] == [{"a1": "n1", "a2": "n2"}[target] for target in known]


@given(st.sampled_from(["same", "scrolled", "url", "popup", "dialog", "gone", "name", "checked", "record"]),
       st.sampled_from(["日付", "Datum"]))
def test_follow_up_requires_the_control_that_was_listed(change, label):
    from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationStep, follow_up_blocker

    row = {"target": "n1", "kind": "checkbox", "name": label, "checked": "false", "record": ["r1", label], "foreground": True}
    before = {"url": "https://example.test/", "popupIds": ["p1"], "scope": False, "actions": [row]}
    updates = {"url": {"url": "https://example.test/next"}, "popup": {"popupIds": ["p1", "p2"]}, "dialog": {"scope": True},
               "gone": {"actions": []}}.get(change, {})
    fields = {"scrolled": {"foreground": False, "focused": True}, "name": {"name": label + "2"},
              "checked": {"checked": "true"}, "record": {"record": ["r2", label]}}.get(change, {})
    after = {**before, "actions": [{**row, **fields}], **updates}
    expected = {"same": None, "scrolled": None, "url": "page_changed", "popup": "choices_opened",
                "dialog": "choices_opened"}.get(change, "control_changed")
    assert follow_up_blocker(before, after, NavigationStep(target="n1", method="click")) == expected


@given(st.lists(st.tuples(st.booleans(), st.booleans()), max_size=41), st.booleans())
@example([(False, True)]*220+[(True, False), (True, True)], True)
@example([(True, False)]*221, False)
def test_current_control_windows_retain_ids_and_prioritize_active_view(layout, scoped):
    from nullion.plugins.browser_plugin.crawl4ai_navigation import navigation_windows

    rows = [dict(target=str(i), local=x, foreground=y, name="選択") for i, (x, y) in enumerate(layout)]
    batches = list(navigation_windows({"scope": scoped, "actions": rows}))
    assert batches and all(len(block) <= 220 for block in batches)
    ordered = sorted(rows, key=lambda row: (scoped and not row["local"], not row["foreground"]))
    assert [item for block in batches for item in block] == ordered
    assert [item["target"] for item in rows] == list(map(str, range(len(rows))))


def run_browser_step(monkeypatch, arguments, *, supplied='user', read=None, context=None, searched=None):
    """Settle the route in the shared runtime, then run the tool with that decision."""
    from types import SimpleNamespace
    from nullion.agent_turn.execution import _browser_invocation
    from nullion.plugins.browser_plugin import browser_use_adapter as adapter, browser_use_worker as worker
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolResult

    url, routes, tasks = 'https://source.test/予約', [], []
    prior = ToolResult('read', 'browser_read_pages', 'failed' if supplied == 'failed read' else 'completed', {
        'result_kind': 'browser_page_collection', 'pages': [],
        'documents': [{'links': [{'url': url}]}] if supplied.endswith('read') else []})
    results = [prior]
    registry = None
    if searched is not None:
        # A search found the page. The request requires this tool, and may have opened the page since.
        registry = SimpleNamespace(turn_tool_scope_decision=None)
        monkeypatch.setattr('nullion.agent_turn.execution._scope_required_tool_names', lambda *_: ('browser_run_task',))
        results = [ToolResult('search', 'web_search', 'completed', {
            'result_kind': 'public_search_results', 'results': [{'url': url, 'title': '山の店'}]})]
        if searched != 'unopened':
            results.append(ToolResult('open', 'browser_read_pages', 'failed' if searched == 'failed' else 'completed', {
                'result_kind': 'browser_page_collection', 'pages': [{'requested_url': url, 'page_url': url,
                    'status': 'failed' if searched == 'failed' else 'completed'}],
                **({'requires_user_choice': True} if searched == 'choice' else {})}))
    request = f'空席 {url}' if supplied == 'user' else '空席'
    context = {'current_user_request': request, 'requested_artifact_extensions': [], **(context or {})}
    arguments = {'task': '1月5日 二名', 'url': url, **arguments}
    arguments = _browser_invocation(
        SimpleNamespace(state={'user_message': request}, results=results, registry=registry, user_message=request),
        SimpleNamespace(call_id='run', name='browser_run_task', arguments=arguments), None, context, dict(arguments))

    def step(kind, status='completed', output=None):
        def run(invocation):
            routes.append(kind)
            return ToolResult(invocation.invocation_id, invocation.tool_name, status, dict(output or {}))
        return run

    def external(task, **_):
        routes.append('worker')
        tasks.append(task)
        return {'artifact_paths': [], 'report_status': 'completed', 'goal_status': 'answered', 'observations': []}

    monkeypatch.setattr(adapter, 'browser_use_python', lambda: '/test/python')
    monkeypatch.setattr(worker, 'run_isolated_browser_task', external)
    result = adapter.browser_task_handler(lambda: object(), BrowserPolicy(), native_controls=step('controls'),
        read_preflight=step('read', *(read or ())))(
        ToolInvocation('step', 'browser_run_task', 'operator', arguments, flow_context=context))
    return routes, tasks, result


INTERACT = {'execution_kind': 'adaptive_interaction', 'interaction_reason': '日付'}
CONTROLS = {'execution_kind': 'native_controls'}


@pytest.mark.parametrize('arguments,routes', [
    # A plan for several actions reads the page and goes on to the worker.
    ({**CONTROLS, 'max_steps': 20}, ['read', 'worker']),
    ({**CONTROLS, 'max_steps': 2, 'ready_text': '日付'}, ['read', 'worker']),
    ({**INTERACT, 'max_steps': 20}, ['read', 'worker']),
    # One click and a quick read do not.
    (CONTROLS, ['controls']),
    ({**CONTROLS, 'max_steps': 1}, ['controls']),
    ({}, ['read']),
    ({'max_steps': 20}, ['read']),
    ({'execution_kind': 'read', 'max_steps': 20}, ['read']),
])
def test_only_a_plan_for_several_actions_starts_the_worker(monkeypatch, arguments, routes):
    ran, tasks, _ = run_browser_step(monkeypatch, arguments)
    assert ran == routes
    for task in tasks:
        assert task.task == '1月5日 二名' and task.max_steps == arguments['max_steps'] and task.interaction_reason


@pytest.mark.parametrize('mode', [CONTROLS, INTERACT])
@pytest.mark.parametrize('supplied', ['user', 'completed read', 'failed read', 'nobody'])
def test_the_worker_opens_only_an_address_the_user_or_a_read_supplied(monkeypatch, mode, supplied):
    # Here the step's own read does not report opening the address.
    ran, _, _ = run_browser_step(monkeypatch, {**mode, 'max_steps': 12}, supplied=supplied)
    assert ran == (['read', 'worker'] if supplied in ('user', 'completed read') else ['read'])


@pytest.mark.parametrize('mode', [CONTROLS, INTERACT])
@pytest.mark.parametrize('asked,opened,starts', [
    ('https://www.lartusi.com/', 'https://www.lartusi.com/', True),
    # Ordinary moves within one site.
    ('https://lartusi.com/', 'https://www.lartusi.com/', True),
    ('https://www.lartusi.com/', 'https://lartusi.com/home', True),
    ('http://lartusi.com/', 'https://www.lartusi.com/', True),
    # Another site, another part of the domain, a weaker connection or another port.
    ('https://lartusi.com/', 'https://parked.example/', False),
    ('https://lartusi.com/', 'https://lartusi.com.example/', False),
    ('https://lartusi.com/', 'https://login.lartusi.com/', False),
    ('https://lartusi.com/', 'http://lartusi.com/', False),
    ('https://lartusi.com/', 'https://lartusi.com:8443/', False),
    ('https://lartusi.com/', None, False),
])
def test_an_address_the_model_picked_counts_once_its_own_read_opened_it(monkeypatch, mode, asked, opened, starts):
    page = {'requested_url': asked, 'page_url': opened, 'status': 'completed'}
    for status in ('completed', 'failed'):
        ran, _, _ = run_browser_step(monkeypatch, {**mode, 'url': asked, 'max_steps': 20}, supplied='nobody',
                                     read=('completed', {'pages': [{**page, 'status': status}]}))
        assert ran == (['read', 'worker'] if starts and status == 'completed' else ['read'])
    # A search was run and did not find this address, so nothing opens.
    ran, _, result = run_browser_step(monkeypatch, {**mode, 'url': asked, 'max_steps': 20}, supplied='nobody',
                                      searched='unopened', read=('completed', {'pages': [page]}))
    assert ran == (['controls'] if mode is CONTROLS else []) and (ran or result.status != 'completed')


def test_a_picked_address_without_a_plan_for_several_actions_only_reads(monkeypatch):
    url = 'https://www.lartusi.com/'
    page = {'requested_url': url, 'page_url': url, 'status': 'completed'}
    for steps in ({}, {'max_steps': 1}):
        ran, _, _ = run_browser_step(monkeypatch, {**INTERACT, 'url': url, **steps}, supplied='nobody',
                                     read=('completed', {'pages': [page]}))
        assert ran == ['read']


@pytest.mark.parametrize('status,output', [
    ('failed', {'reason': 'source_timeout'}), ('completed', {'requires_user_choice': True}),
    ('failed', {'failure_reason': 'request_cancelled'}),
    ('completed', {'pages': [{'requires_user_choice': True}]})])
def test_a_failed_waiting_or_cancelled_read_returns_before_the_worker(monkeypatch, status, output):
    ran, _, result = run_browser_step(monkeypatch, {**CONTROLS, 'max_steps': 9}, read=(status, output))
    assert ran == ['read'] and result.status == status and result.output == output


def test_a_resumed_page_keeps_its_own_controls(monkeypatch):
    ran, _, _ = run_browser_step(monkeypatch, {**INTERACT, 'max_steps': 9},
                                 context={'resumed_browser_page': 'https://source.test/予約'})
    assert ran == ['controls']


def test_a_plan_for_several_actions_cannot_leave_the_supplied_pages(monkeypatch):
    ran, _, result = run_browser_step(monkeypatch, {**CONTROLS, 'max_steps': 9}, context={'_runtime_supplied_only': True})
    assert not ran and result.output['reason'] == 'outside_supplied_sources'


@pytest.mark.parametrize('arguments,opened,routes', [
    # After a search, a page nobody opened shows its controls first.
    ({}, 'unopened', ['controls']),
    ({}, 'opened', ['controls']),
    (INTERACT, 'unopened', ['controls']),
    (INTERACT, 'choice', ['controls']),
    ({'execution_kind': 'adaptive_interaction'}, 'opened', ['controls']),
    # Once it was opened, or could not be, a named interaction reaches the tool's own page read.
    (INTERACT, 'opened', ['read']),
    (INTERACT, 'failed', ['read']),
    ({'execution_kind': 'read'}, 'unopened', ['read']),
    (CONTROLS, 'unopened', ['controls']),
    # A plan for several actions does not stop at the controls.
    ({**CONTROLS, 'max_steps': 9}, 'unopened', ['read', 'worker']),
    ({**INTERACT, 'max_steps': 9}, 'unopened', ['read', 'worker']),
])
def test_the_runtime_settles_the_route_for_a_page_found_by_search(monkeypatch, arguments, opened, routes):
    ran, _, _ = run_browser_step(monkeypatch, arguments, supplied='nobody', searched=opened)
    assert ran == routes

EMPTY = {'status': 'failed', 'failure_reason': 'source_empty', 'requested_url': 'https://source.test/予約'}


def empty_read(**page):
    return 'failed', {'pages': [{**EMPTY, **page}], 'strategy': {'continuation': {'guidance': 'repeat'}}}


def test_an_empty_page_still_opens_in_the_hands_on_browser(monkeypatch):
    ran, _, result = run_browser_step(monkeypatch, {**INTERACT, 'max_steps': 9}, read=empty_read())
    assert ran == ['read', 'worker'] and result.status == 'completed'


def test_an_empty_page_nobody_supplied_points_to_the_official_site_instead(monkeypatch):
    ran, _, result = run_browser_step(monkeypatch, {**INTERACT, 'max_steps': 9}, supplied='nobody', read=empty_read())
    assert ran == ['read']
    assert 'official site' in result.output['strategy']['continuation']['guidance']


@pytest.mark.parametrize('page', [{'failure_reason': 'source_authentication_required'}, {'failure_reason': 'source_error'},
                                  {'requires_user_choice': True}, {'failure_reason': 'source_scope_missing'}])
def test_a_block_or_a_question_is_not_an_empty_page(monkeypatch, page):
    ran, _, _ = run_browser_step(monkeypatch, {**INTERACT, 'max_steps': 9}, read=empty_read(**page))
    assert ran == ['read']
