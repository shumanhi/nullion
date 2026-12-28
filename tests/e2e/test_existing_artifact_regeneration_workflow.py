"""Existing output context cannot erase a typed new-content decision."""
import json
import os

import pytest
pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Docker E2E only')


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
