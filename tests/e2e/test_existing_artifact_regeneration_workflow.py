"""Existing output context cannot erase a typed new-content decision."""
from tests.workflow_provider_protocol import workflow_provider_reply
import json
import os
import io

import pytest
pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker E2E only')


@pytest.mark.parametrize('prompt',['Regenerate output.xlsx with exactly 20 new product rows.',
    'Regenera output.xlsx con exactamente 20 filas nuevas.', 'output.xlsx を新しい20行のデータで作り直してください。'])
def test_named_existing_workbook_can_be_regenerated_through_real_chat_route(tmp_path,monkeypatch,prompt):
    from fastapi.testclient import TestClient
    from openpyxl import Workbook,load_workbook
    from nullion import web_app,chat_store
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import ToolRegistry,ToolSpec,ToolRiskLevel,ToolSideEffectClass,_build_spreadsheet_create_handler
    monkeypatch.setenv('HOME',str(tmp_path));monkeypatch.setenv('NULLION_HOME',str(tmp_path/'home'))
    monkeypatch.setenv('NULLION_ENV_FILE',str(tmp_path/'missing.env'));monkeypatch.setenv('NULLION_MEMORY_ENABLED','0')
    monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE','off');chat_store._store=None
    conversation='web:regenerate';root=artifact_root_for_principal(conversation);root.mkdir(parents=True,exist_ok=True)
    path=root/'output.xlsx';old=Workbook();old.active.append(['stale',999]);old.save(path)
    generated=[];handler=_build_spreadsheet_create_handler(None,allowed_roots=[root])
    def produce(invocation):
        generated.append(invocation.tool_name)
        return handler(invocation)
    registry=ToolRegistry(filesystem_allowed_roots=[root])
    registry.register(ToolSpec(name='spreadsheet_create',description='Create structured workbook',
        risk_level=ToolRiskLevel.LOW,side_effect_class=ToolSideEffectClass.WRITE,requires_approval=False,
        timeout_seconds=20),produce)
    class Provider:
        scoped=False
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=False)
            if protocol_reply is not None: return protocol_reply
            names={item['name'] for item in kw.get('tools',[])};system=str(kw.get('system') or '')
            def text(value):return {'stop_reason':'end_turn','content':[{'type':'text','text':value}]}
            def tool(name,data):return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':name,'name':name,'input':data}]}
            if system.startswith("Classify the user's requested outcome for exact existing workspace"):
                return text(json.dumps({'action':'use_tools','requires_new_or_modified_content':True}))
            if 'select_attachment_format' in names:return tool('select_attachment_format',{'extension':'.xlsx','confidence':1})
            if system.startswith('You are a material-requirements planner'):
                return text(json.dumps({'all_material_requirements_enumerated':True,'material_requirements':[]}))
            if system.startswith('You are a semantic completion reviewer'):
                return text(json.dumps({'disposition':'complete','all_material_requirements_enumerated':True,
                    'material_requirements':[],'unresolved_requirements':[]}))
            if not names:return text('{}')
            if not self.scoped:
                self.scoped=True
                return tool('request_tool_scope',{'capabilities':['local_files'], 'tool_names':['spreadsheet_create'],
                    'required_tool_names':['spreadsheet_create'],'artifact_extensions':['.xlsx']})
            if not generated:
                return tool('spreadsheet_create',{'output_path':str(path),'columns':['Product','Value'],
                    'rows':[[f'Product {i}',i] for i in range(20)],'expected_rows':20})
            return text('Created the workbook with 20 new rows.\nMEDIA:'+str(path))
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db');model=Provider();runtime.model_client=model
    with TestClient(web_app.create_app(runtime,orchestrator=AgentOrchestrator(model_client=model),registry=registry)) as client:
        result=client.post('/api/chat',json={'text':prompt,'conversation_id':conversation})
        assert result.status_code==200,result.text
        data=result.json();assert len(data['artifacts'])==1 and generated==['spreadsheet_create'],data
        download=client.get(data['artifacts'][0]['url']);assert download.status_code==200
        rows=list(load_workbook(io.BytesIO(download.content),data_only=True).active.values)
        assert len(rows)==21 and rows[1]==('Product 0',0) and rows[-1]==('Product 19',19)
        turns=[item for item in runtime.store.list_conversation_events(conversation) if item.get('event_type')=='conversation.chat_turn']
        scope=next(item['output'] for item in turns[-1]['tool_results'] if item['tool_name']=='request_tool_scope')
        assert scope['required_tool_names']==['spreadsheet_create'] and not scope['unavailable_required_tool_names']


@pytest.mark.asyncio
@pytest.mark.parametrize("handoff", ("inline", "disk", "dependency", "incomplete"))
async def test_delegated_report_preserves_sparse_rows_and_exact_destinations(tmp_path, monkeypatch, handoff):
    import asyncio
    import json
    from openpyxl import load_workbook
    from nullion.context_bus import ContextBus
    from nullion.deep_agent_runner import DeepAgentMiniAgentRunner
    from nullion.mini_agent_runner import MiniAgentConfig
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.task_queue import TaskPriority, TaskRecord, TaskStatus
    from nullion.tools import (ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass,
                               _build_spreadsheet_create_handler)
    from tests.workflow_provider_protocol import workflow_provider_reply

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path/"workspaces"))
    runtime = bootstrap_persistent_runtime(tmp_path/"runtime.db")
    task = TaskRecord(task_id="export", group_id="export-set", conversation_id="web:export",
        principal_id="web:operator", title="製品", description="比較表", status=TaskStatus.RUNNING,
        priority=TaskPriority.NORMAL, allowed_tools=["spreadsheet_create"], dependencies=["read"],
        metadata={"requires_artifact_delivery": True, "required_artifact_kind": "xlsx"})
    urls = ["https://shop.test/p?q=1&return=/home", "https://shop.test/#/shop/2",
            "https://shop.test/#/shop/3"]
    text = "| Title | URL | Text |\n|---|---|---|\n" + "\n".join(
        f"| A \\| B | [製品]({url}) | {'詳細' if i == 0 else ''} |" for i, url in enumerate(urls))
    context = {"output": "[1]\n" + text}
    if handoff in {"dependency", "incomplete"}:
        context = {"schema": "nullion.dependency_context.v1",
            "dependencies": [{"context": {"expected_rows": 99}},
                             {"title": "外部", "url": "https://shop.test", "context": {
                "expected_rows": 4 if handoff == "incomplete" else 3, "items": [
                {"title": "=1+1", "url": url, "source_text": "詳細" if i == 0 else "", "note": "=2+2"}
                for i, url in enumerate(urls)]}}]}
    if handoff == "disk":
        input_file = tmp_path / "records.json"
        input_file.write_text(json.dumps({"records": [{"title": "A | B", "url": url,
            "source_text": "詳細" if i == 0 else ""} for i, url in enumerate(urls)]}))
        context = {"workspace_files": [{"path": str(input_file)}]}
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    creations = []
    create = _build_spreadsheet_create_handler(tmp_path, allowed_roots=[tmp_path])

    def produce(invocation):
        result = create(invocation)
        creations.append(result)
        return result

    registry.register(ToolSpec("spreadsheet_create", "表", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE,
                               False, 20), produce)

    class Completion:
        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs):
                return response
            doc = json.loads(kwargs["messages"][0]["content"][0]["text"])
            return {"content": [{"type": "text", "text": json.dumps({
                "status": "success", "answer": doc["final_answer"]})}]}

    result = await DeepAgentMiniAgentRunner().run(
        MiniAgentConfig(agent_id="export", task=task, context_in=context, can_request_user_input=False),
        anthropic_client=Completion(), tool_registry=registry, policy_store=runtime.store,
        approval_store=runtime.store, context_bus=ContextBus(), progress_queue=asyncio.Queue())
    assert result.status == ("partial" if handoff == "incomplete" else "success") and len(creations) == 1, (result, creations)
    if handoff == "incomplete":
        assert "3 of 4" in result.output and result.report_presentation["fulfillment_satisfied"] is False
    artifact, = result.artifacts
    assert creations[0].output["artifact_path"] == artifact and not creations[0].output.get("aggregate_row_links")
    sheet = load_workbook(artifact).active
    assert sheet.max_row == 4 and sheet["D2"].value == "詳細"
    if handoff in {"dependency", "incomplete"}:
        for i in range(2, 5):
            assert [sheet.cell(i, j).value for j in (2, 3, 5)] == ["=1+1", "=1+1", "=2+2"]
            assert all(sheet.cell(i, j).data_type == "s" for j in (2, 3, 5))
    else:
        assert [sheet.cell(i, 2).value for i in range(2, 5)] == ["A | B"] * 3
    assert [sheet.cell(i, 3).hyperlink.target for i in range(2, 5)] == urls

    # Cross the same dispatch, receipt and SQLite outbox boundary a real report uses.
    from dataclasses import replace
    from pathlib import Path
    from nullion.agent_turn.planning import _bind_task_files
    from nullion.result_aggregator import ResultAggregator
    from nullion.task_queue import TaskGroup, TaskRegistry, TaskResult, task_result_status

    source=replace(task,task_id="read",dependencies=[],allowed_tools=["file_read"],metadata={},
        result=TaskResult("read","success",text),status=TaskStatus.COMPLETE)
    finished=replace(task,result=_bind_task_files(task,result),status=task_result_status(result))
    blocked = handoff == "incomplete"
    verifier=replace(task,task_id="check",dependencies=["export"],allowed_tools=["file_read"],
        metadata={**task.metadata,"artifact_role":"verify"},
        status=TaskStatus.FAILED if blocked else TaskStatus.COMPLETE,
        result=TaskResult("check","failure") if blocked else TaskResult("check","success",artifacts=[artifact]))
    group=TaskGroup(task.group_id,task.conversation_id,"表",tasks=[source,finished,verifier])
    tasks=TaskRegistry()
    await tasks.add_group(group)
    accepted=[]
    delivered=[]
    def transport(conversation,value,**kwargs):
        assert conversation==task.conversation_id
        if kwargs.get("is_artifact"):
            accepted.append(Path(value).read_bytes())
        elif not kwargs.get("is_status"):
            delivered.append(value)
    service=ResultAggregator(deliver_fn=transport,task_registry=tasks,outbox_path=tmp_path/"out.db")
    await service.finalize_group(group)
    await service.finalize_group(group)
    assert len(accepted)==len(delivered)==1
    assert load_workbook(io.BytesIO(accepted[0])).active.max_row==4
    assert group.planner_metadata["outcome_verified"] is not blocked
    if blocked:
        assert "3 of 4" in delivered[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["replace","remove","same"])
async def test_delegated_delivery_restart_preserves_only_pending_unchanged_bytes(tmp_path,change):
    from pathlib import Path
    from nullion.result_aggregator import ResultAggregator
    from nullion.task_queue import TaskPriority, TaskRecord, TaskGroup, TaskRegistry, TaskResult, TaskStatus

    wire=[]
    sent=[]
    files=[tmp_path/f"proof-{i}.txt" for i in range(3)]
    for i, path in enumerate(files):
        path.write_text(f"record-{i}")
    result=TaskResult("one","success",output="結果",artifacts=list(map(str,files)))
    producer=TaskRecord("one","group","web:一","web:一","出力","表",TaskStatus.COMPLETE,TaskPriority.NORMAL,
        ["file_write"],[],result=result,metadata={"required_artifact_kind":"txt"})
    group=TaskGroup("group","web:一","表",tasks=[producer])
    registry=TaskRegistry()
    await registry.add_group(group)
    path=tmp_path/"outbox.db"

    def deliver(_, value, **kwargs):
        if kwargs.get("is_artifact"):
            wire.append(Path(value).read_bytes())
            return len(wire)!=2
        if not kwargs.get("is_status"):
            sent.append(value)
        return True

    first=ResultAggregator(deliver_fn=deliver,task_registry=registry,outbox_path=path)
    await first.finalize_group(group)
    assert wire==[b"record-0",b"record-1",b"record-2"]
    if change=="replace":
        files[1].write_text("wrong bytes")
    elif change=="remove":
        files[1].unlink()
    next_worker=ResultAggregator(deliver_fn=deliver,task_registry=registry,outbox_path=path)
    previous=next_worker._outbox.get("group")
    assert previous["status"]=="failed"
    next_worker._outbox.put("group",dict(previous,retry_at=0))
    await next_worker.retry_pending_deliveries()
    await next_worker.retry_pending_deliveries()
    assert wire[3:]==([b"record-1"] if change=="same" else [])
    assert "結果" in sent[-1] and ("changed or disappeared" in sent[-1]) is (change!="same")
    record=next_worker._outbox.get("group")
    assert record["text_delivered"] and record["work_complete"] is (change=="same")


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["none", "replace", "remove", "empty_sibling", "input"])
async def test_automatic_review_has_no_model_call_and_preserves_independent_files(tmp_path, monkeypatch, change):
    import asyncio
    from pathlib import Path
    from nullion.agent_turn.planning import _bind_task_files, _context_input_for_task, _publish_task_result_context
    from nullion.context_bus import ContextBus
    from nullion.mini_agent_runner import MiniAgentConfig, MiniAgentRunner
    from nullion.result_aggregator import ResultAggregator
    from nullion.task_decomposer import DagPlan, DecomposedTask, TaskDecomposer
    from nullion.task_queue import TaskPriority, TaskRegistry, TaskResult, TaskStatus
    from nullion.tools import ToolRegistry

    monkeypatch.setattr("nullion.deep_agent_runner.artifact_root_for_principal", lambda principal: tmp_path)
    group = TaskDecomposer(None).decompose(
        "資料", group_id="group", conversation_id="web:一", principal_id="web:一",
        available_tools=["file_write", "file_read", "file_search"],
        dag_plan=DagPlan("sequential_mission", [
            DecomposedTask(f"資料{i}", "準備", ["file_write"], TaskPriority.NORMAL, [], None, f"file_{i}",
                           metadata={"required_artifact_kind": "txt"}) for i in range(2)], routing_evidence=["model_structured_plan"]),
        requires_artifact_delivery=True, required_artifact_kind="txt")
    bus = ContextBus()
    assert len(group.tasks) == 6
    for i, task in enumerate(group.tasks[:2]):
        path = tmp_path / f"{i}.txt"
        path.write_text(f"資料{i}")
        task.status = TaskStatus.COMPLETE
        paths = [str(path)]
        if i and change == "empty_sibling":
            sibling = tmp_path / "empty.txt"
            sibling.touch()
            paths.append(str(sibling))
        task.result = _bind_task_files(task, TaskResult(task.task_id, "success", output="資料", artifacts=paths))
        _publish_task_result_context(bus, task, task.result, agent_id="creator")

    if change == "remove":
        path.unlink()
    for task in group.tasks[2:]:
        context = _context_input_for_task(task, group, bus)
        if change == "input" and task.metadata["artifact_role"] == "verify":
            old = tmp_path / "input.txt"
            old.write_text("input")
            context["artifact_paths"].append(str(old))
        result = await MiniAgentRunner().run(
            MiniAgentConfig("auditor", task, context_in=context), anthropic_client=object(), tool_registry=ToolRegistry(),
            context_bus=bus, policy_store=None, approval_store=None, progress_queue=asyncio.Queue())
        task.result = _bind_task_files(task, result)
        assert str(tmp_path / "input.txt") not in (task.result.artifact_digests or {})
        task.status = TaskStatus.COMPLETE if result.status == "success" else TaskStatus.FAILED
        should_fail = change == "remove" and task in group.tasks[-2:]
        assert result.status == ("failure" if should_fail else "success"), result.error
        _publish_task_result_context(bus, task, task.result, agent_id="auditor")
    if change == "replace":
        path.write_text("unreviewed")

    registry = TaskRegistry()
    await registry.add_group(group)
    received = []

    def deliver(_, value, **kwargs):
        if kwargs.get("is_artifact"):
            received.append(Path(value).read_text())
        return True

    agg = ResultAggregator(deliver_fn=deliver, task_registry=registry, outbox_path=tmp_path / "outbox.db")
    await agg.finalize_group(group)
    assert received == (["資料0"] if change in {"replace", "remove"} else ["資料0", "資料1"])
    assert agg._outbox.get("group")["work_complete"] is (change in {"none", "input"})


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["complete", "timeout", "exception", "missing_sibling"])
async def test_report_written_before_interruption_publishes_once_with_original_bytes(tmp_path, monkeypatch, mode):
    import asyncio
    from dataclasses import replace
    from datetime import datetime, UTC
    from pathlib import Path
    from nullion.artifacts import artifact_output_descriptor, artifact_root_for_principal
    from nullion.context_bus import ContextBus
    from nullion.deep_agent_runner import DeepAgentMiniAgentRunner
    from nullion.mini_agent_runner import MiniAgentConfig
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.result_aggregator import ResultAggregator
    from nullion.task_queue import TaskGroup, TaskRecord, TaskStatus, TaskPriority, TaskRegistry, task_result_status
    from nullion.tools import ToolRegistry, ToolSpec, ToolSideEffectClass, ToolRiskLevel, _build_file_write_handler
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate

    runtime = isolate(tmp_path, monkeypatch)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id="export", principal_id=GLOBAL_PERMISSION_PRINCIPAL, kind=BoundaryKind.FILESYSTEM_ACCESS,
        mode=PolicyMode.ALLOW, selector="*", created_by="fixture", created_at=datetime.now(UTC)))
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.delenv("NULLION_DEEP_AGENTS_MODEL", raising=False)
    owner, content = "web:export", '{"結果":37}'
    task = TaskRecord("one", "export", owner, owner, "比較", "資料の生成", TaskStatus.RUNNING,
                      TaskPriority.NORMAL, ["file_write"], [],
                      metadata={"requires_artifact_delivery": True, "required_artifact_kind": "json"})
    output = artifact_root_for_principal(owner) / "資料.json"
    other = output.with_name("追加.json")
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    save = _build_file_write_handler(allowed_roots=[tmp_path])
    writes, attachments, messages = [], [], []

    def write(invocation):
        writes.append(invocation.invocation_id)
        written = save(invocation)
        if mode == "missing_sibling":
            other.write_text(content)
            descriptors = [artifact_output_descriptor(p) for p in (output, other)]
            written = replace(written, output={**written.output, "artifact_descriptors": descriptors})
            other.unlink()
        return written

    registry.register(ToolSpec("file_write", "保存", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 5,
                               produced_artifact_extensions=(".json",)), write)

    class Provider:
        def create(self, **kwargs):
            if not writes:
                return {"stop_reason": "tool_use", "content": [{
                    "type": "tool_use", "id": "save", "name": "file_write",
                    "input": {"path": str(output), "content": content}}]}
            if mode == "complete":
                return {"stop_reason":"end_turn", "content":[{"type":"text", "text":"保存しました"}]}
            if mode == "timeout":
                raise TimeoutError("late writer")
            raise RuntimeError("late writer")

    result = await DeepAgentMiniAgentRunner().run(
        MiniAgentConfig("writer", task), anthropic_client=Provider(), tool_registry=registry,
        policy_store=runtime.store, approval_store=runtime.store, progress_queue=asyncio.Queue(),
        context_bus=ContextBus())
    assert len(writes) == 1 and result.artifacts == [str(output)], (writes, result)
    assert result.status == ("success" if mode == "complete" else "partial"), result
    assert result.rejected_artifacts == ([str(other)] if mode == "missing_sibling" else [])
    task.status, task.result = task_result_status(result), result
    group = TaskGroup(task.group_id, owner, task.description, tasks=[task])
    tasks = TaskRegistry()
    await tasks.add_group(group)

    def deliver(conversation, value, **kw):
        assert conversation == owner
        if kw.get("is_artifact"):
            attachments.append(Path(value).read_bytes())
        elif not kw.get("is_status"):
            messages.append(value)
        return True

    service = ResultAggregator(deliver_fn=deliver, task_registry=tasks, outbox_path=tmp_path / "delivery.db")
    await service.finalize_group(group)
    await service.finalize_group(group)
    await service.retry_pending_deliveries()
    assert attachments == [content.encode()] and len(messages) == 1, (attachments, messages)
    assert "late writer" not in messages[0]
    assert group.planner_metadata["outcome_verified"] is (mode == "complete")
