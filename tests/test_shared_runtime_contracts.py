"""Shared runtime rules must be independent of the caller and input language."""
import asyncio
import contextvars
from datetime import datetime, timezone
import os
import threading
from unittest.mock import patch

import pytest
from hypothesis import example, given, settings, strategies as st

from nullion.attachment_format_graph import extension_for_artifact_kind
from nullion.doctor_playbooks import doctor_reason_fields
from nullion.langchain_adapters import call_model_create
from nullion.mini_agent_runs import MiniAgentRun, MiniAgentRunStatus, mini_agent_run_summary
from nullion.response_fulfillment_contract import (
    SCHEDULER_MUTATION_TOOLS, merge_required_embedded_media_extensions, scheduler_only_delivery,
)
from nullion.runtime_home import integer_setting
from nullion.tools import ToolResult
from nullion.workspace_storage import unique_workspace_files


@given(st.lists(st.sampled_from(["", "a", " a", "A", "文件", "  ", None]), max_size=40),
       st.integers(-2, 12))
def test_workspace_projection_preserves_first_descriptor_and_stops_at_limit(paths, limit):
    files = [dict(path=path, seq=idx) for idx, path in enumerate(paths)]
    unique = {}
    for entry in files:
        key = (entry["path"] or "").strip()
        if key:
            unique.setdefault(key, entry)
    expected = list(unique.values())[:max(0, limit)]

    def limited():
        for row in files:
            if len(expected) == max(0, limit):
                assert expected and row["seq"] <= expected[-1]["seq"]
            yield row

    assert unique_workspace_files(limited(), limit=limit) == expected


@given(st.one_of(st.integers(-1000, 1000), st.sampled_from(["", "x", " ", "2.0"])),
       st.integers(0, 5))
def test_settings_invalid_values_use_default_and_integers_obey_caller_minimum(value, minimum):
    with patch.dict(os.environ, {"NULLION_CONTRACT_CHECK": str(value)}):
        actual = integer_setting("NULLION_CONTRACT_CHECK", 10, minimum=minimum)
        assert actual == (max(minimum, value) if isinstance(value, int) else 10)


@given(st.sampled_from(["sync", "async", "wrapped"]), st.booleans(), st.integers())
@settings(max_examples=15, deadline=None)
def test_model_invocation_keeps_context_and_propagates_failure_once(mode, fail, value):
    context = contextvars.ContextVar("caller")
    context.set(value)
    owner = threading.get_ident()
    calls = []

    async def invoke_async(*, request):
        calls.append((context.get(), request))
        assert threading.get_ident() == owner
        if fail:
            raise LookupError()
        return request

    def invoke_sync(*, request):
        assert threading.get_ident() != owner
        assert context.get() == value
        if mode == "wrapped":
            return invoke_async(request=request)
        calls.append((context.get(), request))
        if fail:
            raise LookupError()
        return request

    call = call_model_create(invoke_async if mode == "async" else invoke_sync, {"request": value})
    if fail:
        with pytest.raises(LookupError):
            asyncio.run(call)
    else:
        assert asyncio.run(call) == value
    assert calls == [(value, value)]


@given(st.sampled_from(tuple(MiniAgentRunStatus)), st.one_of(st.none(), st.text(max_size=60)))
def test_status_uses_only_public_fields(status, summary):
    run = MiniAgentRun("r", "c", "x", status, datetime.now(timezone.utc), summary, {"private": "内部"})
    assert mini_agent_run_summary(run) == dict(run_id="r", capsule_id="c", mini_agent_type="x",
                                              status=status.value, result_summary=summary)


@given(st.sampled_from(["reason", "source_reason"]), st.text(alphabet="ABCα= +%20", max_size=60))
def test_doctor_fields_do_not_url_decode_or_split_embedded_equals(column, value):
    assert doctor_reason_fields({column: f"flag; =bad; id=1; id= {value} ;"}) == {"id": value.strip()}


@given(st.sampled_from([".xlsx", ".pptx", ".docx"]), st.booleans(), st.booleans())
def test_media_requirements_merge_once_for_completed_scope_only(ext, completed, already_required):
    scope = ToolResult("x", "request_tool_scope", "completed" if completed else "failed",
                       {"embedded_media_artifact_extensions": [ext, ext]})
    assert extension_for_artifact_kind(ext.upper()) == ext
    required = [ext] if already_required else []
    assert merge_required_embedded_media_extensions(required, [scope]) == (
        (ext,) if already_required or completed else ())


@given(st.sampled_from(sorted(SCHEDULER_MUTATION_TOOLS)), st.booleans(),
       st.sampled_from(["file", "preflight", "failed", "separate"]), st.sampled_from(["é", "日本語", "□"]))
def test_future_job_never_suppresses_independent_current_outputs(name, completed, mode, message):
    mutation = ToolResult("m", name, "completed" if completed else "failed", {})
    other = {
        "file": ToolResult("x", "file_write", "completed", {"action_receipt": {"object_type": "file"}}),
        "preflight": ToolResult("x", "shell", "completed", {}),
        "failed": ToolResult("x", "html_create", "failed", {}),
        "separate": ToolResult("x", "pdf_create", "completed", {"path": "doc.pdf"}),
    }[mode]
    assert scheduler_only_delivery(iter([mutation, other]), user_message=message) == (
        completed and mode in {"file", "preflight"})



@given(st.sampled_from(["資料保存", "Préparation", "البحث"]), st.lists(
    st.sampled_from(["①", "②", "③"]), min_size=1, max_size=4))
@settings(deadline=None, max_examples=9)
def test_automatic_learning_once_and_merges_against_current_store(title, steps):
    from pathlib import Path
    from tempfile import TemporaryDirectory

    from nullion.builder import BuilderDecisionType, BuilderProposal
    from nullion.runtime import PersistentRuntime, bootstrap_persistent_runtime
    from nullion.runtime_persistence import load_runtime_store

    with TemporaryDirectory() as temp:
        path = Path(temp) / "runtime.db"
        runtimes = (bootstrap_persistent_runtime(path), bootstrap_persistent_runtime(path))
        with patch.object(PersistentRuntime, "checkpoint", side_effect=AssertionError("full checkpoint")):
            for index, step in enumerate(steps):
                proposal = BuilderProposal(BuilderDecisionType.SKILL_PROPOSAL, title, "Reusable workflow",
                                           0.91, "skill", title, title, (step,), ("skill",))
                result = runtimes[index % 2].learn_builder_skill(proposal)
                assert (result is not None and result.created) == (index == 0)
        saved = load_runtime_store(path)
        assert len(saved.skills) == len(saved.builder_proposals) == 1
        assert set(steps) <= set(next(iter(saved.skills.values())).steps)
        assert next(iter(saved.builder_proposals.values())).status == "accepted"
        assert sorted(e.event_type for e in saved.events if e.event_type.startswith(("builder.", "skill."))) == sorted(
            a.action for a in saved.audit_records if a.action.startswith(("builder.", "skill.")))


@given(st.sampled_from(["delete", "replace", "remove-original", "new"]), st.booleans())
@settings(deadline=None)
def test_background_memory_does_not_undo_concurrent_explicit_edits(action, use_other_owner):
    from pathlib import Path
    from tempfile import TemporaryDirectory

    from nullion import runtime_persistence as db
    from nullion.memory import UserMemoryEntry, UserMemoryKind
    from nullion.runtime_store import RuntimeStore

    with TemporaryDirectory() as temp, patch.dict(os.environ, {"NULLION_KEY_STORAGE": "local"}):
        path = Path(temp) / "runtime.db"
        staged, current = RuntimeStore(), RuntimeStore()
        original = UserMemoryEntry("id", "one", UserMemoryKind.FACT, "key", "Old")
        existing = [] if action == "new" else [original]
        if action == "delete":
            staged.add_user_memory_entry(original)
            staged.remove_user_memory_entry("id")
        else:
            staged.add_user_memory_entry(UserMemoryEntry("id", "one", UserMemoryKind.FACT, "key", "stale"))
        protected = UserMemoryEntry("id", "two" if use_other_owner else "one", UserMemoryKind.PREFERENCE,
                                    "key", "確認する", source="explicit_memory_tool")
        if action != "remove-original":
            db.save_user_memory_entry(protected, path)
        if action != "remove-original" and use_other_owner:
            with pytest.raises(ValueError):
                db.commit_builder_memory(current, path, existing, staged)
        else:
            db.commit_builder_memory(current, path, existing, staged)
        entries = db.read_persisted_memory_entries(path)
        assert entries == ([] if action == "remove-original" else [protected])



@given(st.sampled_from(["normal", "reverse", "pending_delete", "pending_change", "weaker"]))
@settings(deadline=None)
def test_turn_memory_follows_admission_order_within_an_owner_and_never_loses_pending_edits(mode):
    from datetime import timedelta
    from pathlib import Path
    from tempfile import TemporaryDirectory

    from nullion import runtime_persistence as db
    from nullion.memory import UserMemoryEntry, UserMemoryKind
    from nullion.runtime_store import RuntimeStore

    with TemporaryDirectory() as temp, patch.dict(os.environ, {"NULLION_KEY_STORAGE": "local"}):
        path = Path(temp) / "runtime.db"
        store = RuntimeStore()
        start = datetime.now(timezone.utc)
        old, new = [UserMemoryEntry("id", "one",
            UserMemoryKind.FACT if mode == "weaker" and index else UserMemoryKind.PREFERENCE,
            "key", str(index), source="builder_memory:durable", updated_at=start + timedelta(seconds=index))
                    for index in range(2)]
        if mode in {"pending_delete", "pending_change"}:
            db.save_user_memory_entry(old, path)
            store.add_user_memory_entry(old)
            if mode == "pending_delete":
                store.remove_user_memory_entry("id")
        for entry in ([new, old] if mode == "reverse" else [old, new]):
            staged = RuntimeStore()
            staged.add_user_memory_entry(entry)
            db.commit_builder_memory(store, path, [], staged, ordered=True)
        if mode.startswith("pending"):
            assert "id" in store._dirty_memory_entry_ids
            assert store.get_user_memory_entry("id") == (None if mode == "pending_delete" else old)
        assert db.read_persisted_memory_entries(path) == ([new] if mode in {"normal", "reverse"} else [old])


@given(st.sampled_from(["件名", "Aviso", "موعد"]), st.sampled_from(["direct", "batch", "program"]),
       st.booleans(), st.sampled_from([1, 20, 100]))
@settings(max_examples=22, deadline=None)
def test_mail_read_and_history_have_resolvable_native_references(subject, mode, archived, repeat):
    from copy import deepcopy
    import json
    from nullion.retained_work_context import bounded_mail_view
    from nullion.request_outcomes import _resolve_excerpt_reference

    native = {"evidence_scope": {"kind": "email_message"},
              "message": {"id": "A", "subject": subject, "body": ("同意 — 12月19日. " * repeat) + "Fin."}}
    output = ({"result_kind": "email_message_batch", "completed_messages": 1, "complete": True,
               "messages": [{"status": "completed", "id": "A", "output": native}]}
              if mode == "batch" else native)
    receipt = ToolResult("mail", "email_read", "completed", deepcopy(output))
    source = ({"native_observations": [{"invocation_id": "mail", "tool_name": "email_read",
              "status": "completed", "output": output}]} if mode == "program" else output)
    parent = ToolResult("parent", "code_mode", "completed", source) if mode == "program" else receipt
    view = bounded_mail_view(parent, source, {"mail": receipt}, max_chars=5600, archived=archived)
    assert view and receipt.output == output
    encoded = json.dumps(view, ensure_ascii=False)
    assert len(json.dumps(encoded, ensure_ascii=False)) - 2 <= 5600
    if mode == "program":
        view = view["native_observations"][0]["output"]
    if mode == "batch":
        view = view["messages"][0]["output"]
    message = view["message"]
    assert message["evidence_blocks"]
    header = _resolve_excerpt_reference({"evidence_ref": message["evidence_refs"]["subject"]}, [receipt])
    assert header["value"] == subject
    for block in message["evidence_blocks"]:
        resolved = _resolve_excerpt_reference({"evidence_ref": block["evidence_ref"]}, [receipt])
        assert resolved["invocation_id"] == "mail"
        start = block["offset"]
        assert resolved["value"] == native["message"]["body"][start:start + block["length"]]
    assert not bounded_mail_view(parent, source, {"mail": receipt}, max_chars=1, archived=archived)


@given(st.sampled_from(["subject", "title", "Subject"]), st.integers(80, 410),
       st.sampled_from(["body", "body_payload"]), st.booleans())
@settings(max_examples=14, deadline=None)
def test_scheduled_repair_keeps_two_real_mail_spans_and_never_combines_siblings(title, count, body, failed):
    import json
    from nullion.cron_delivery import _cron_final_repair_tool_evidence
    from nullion.request_outcomes import _resolve_excerpt_reference

    content = "初日 14 Jun. " + "案内の文章です。 " * count + "最終日 20 Jun."
    rows = [{"id": str(i), "status": "failed" if i == 0 and failed else "completed",
             "output": {"evidence_scope": {"kind": "email_message"},
                        "message": {"id": str(i), title: f"催し {i}", body: content + str(i)}}}
            for i in range(2)]
    receipt = ToolResult("batch", "email_read", "failed" if failed else "completed",
                         {"result_kind": "email_message_batch", "messages": rows, "complete": not failed,
                          "completed_messages": len(rows) - int(failed), "requested_messages": len(rows)},
                         "Incomplete" if failed else None)
    record, = json.loads(_cron_final_repair_tool_evidence([receipt], include_document_fields=True))
    assert len(record["items"]) == 2 - int(failed)
    for item in record["items"]:
        index = int(item["source_record_id"])
        assert not (failed and index == 0)
        assert {"title", "evidence_excerpt"} <= item["evidence_refs"].keys()
        if item.get("excerpt_truncated"):
            assert item["excerpt_end"].endswith(str(index))
        for key, identity in item["evidence_refs"].items():
            resolved = _resolve_excerpt_reference({"evidence_ref": identity}, [receipt])
            assert resolved["json_pointer"].startswith(f"/messages/{index}/output/message/")
            assert resolved["value"] == item[key]


@given(st.sampled_from(["connector", "files", "calendar"]), st.booleans(), st.booleans())
def test_each_scope_owns_only_its_new_requirements(capability, restored, web_also):
    from nullion.tools import ToolRegistry
    from nullion.workflow_recovery import WorkflowCheckpoint

    checkpoint = WorkflowCheckpoint("work", "chat", "owner")
    def declare(identity, caps):
        outcome = {"id": identity, "description": "作品", "kind": "fact",
                   "itemized": {"minimum": 3, "fields": [{"id": "address", "label": "住所"}]}}
        return (ToolResult(identity, "request_tool_scope", "completed", {"capabilities": caps}),
                {"arguments": {"capabilities": caps, "required_outcomes": [outcome]}})

    web, first = declare("public", ["web"])
    private, second = declare("account", [capability] + (["web"] if web_also else []))
    registry = ToolRegistry()
    checkpoint.observe([web], {"public": first}, registry)
    if restored:
        import copy
        checkpoint = copy.deepcopy(checkpoint)
    checkpoint.observe([web, private], {"public": first, "account": second}, registry)
    assert checkpoint.outcomes["public"]["itemized"]["minimum"] == 3
    assert checkpoint.outcomes["public"]["status"] == "pending"
    assert ("itemized" in checkpoint.outcomes["account"]) == web_also


@given(st.sampled_from(["こんにちは", "Prêt", "إشعار"]), st.integers(0, 2), st.booleans())
@settings(deadline=None)
def test_partial_mail_batch_binds_only_completed_messages(subject, failed, archived):
    from nullion.retained_work_context import bounded_mail_view
    from nullion.request_outcomes import _evidence, _resolve_excerpt_reference, register_field_reference
    from nullion.cron_delivery import _unresolved_mail_batch

    rows = [{"id": str(i), "invocation_id": f"child{i}", "status": "failed" if failed == i else "completed",
             "output": {"evidence_scope": {"kind": "email_message"},
                        "message": {"id": str(i), "subject": subject, **({"body": "短信"} if i == 1 else {})}}}
            for i in range(3)]
    bad = {"result_kind": "email_message_batch", "reason": "email_batch_incomplete",
           "complete": False, "requested_messages": 3, "completed_messages": 2, "messages": rows}
    mail = ToolResult("mail", "email_read", "failed", bad, "Read incomplete")
    view = bounded_mail_view(mail, mail.output, {}, max_chars=5000, archived=archived)
    assert not view["complete"] and _unresolved_mail_batch([mail])
    for i, row in enumerate(view["messages"]):
        pointer = f"/messages/{i}/output/message/subject"
        if i == failed:
            assert "message" not in row["output"]
            assert not register_field_reference(mail, pointer, subject)
            continue
        assert row["invocation_id"] == f"child{i}"
        ref = {"evidence_ref": row["output"]["message"]["evidence_refs"]["subject"]}
        assert _resolve_excerpt_reference(ref, [mail]) == {
            "invocation_id": "mail", "json_pointer": pointer, "value": subject}
        with pytest.raises(ValueError):
            _evidence([ref], "verified", [mail])


@given(st.sampled_from(["最終日", "Plazo", "موعد"]), st.integers(8, 10), st.integers(600, 1000))
@settings(max_examples=6, deadline=None)
def test_long_mail_repair_keeps_middle_quote_and_separate_ends_under_pressure(term, count, repeats):
    import json
    from nullion.cron_delivery import _cron_final_repair_tool_evidence, MAX_CRON_ACCOUNT_FINAL_REPAIR_EVIDENCE_CHARS
    from nullion.request_outcomes import _evidence, _resolve_excerpt_reference, register_excerpt_reference
    from nullion.source_context_projection import keep_selected_mail_excerpts

    middle = f"{term} 17/12"
    body = "文書 " * repeats + middle + " 完了" * repeats
    batches = []
    for batch in range(2):
        messages = [{"id": f"{batch}-{i}", "status": "completed", "invocation_id": f"{batch}.{i}",
                     "output": {"evidence_scope": {"kind": "email_message"},
                                "message": {"id": f"{batch}-{i}", "subject": f"件名 {i}", "body": body}}}
                    for i in range(count)]
        batches.append(ToolResult(f"batch{batch}", "email_read", "completed", {
            "result_kind": "email_message_batch", "messages": messages}))
    selected = register_excerpt_reference(batches[1], "/messages/3/output/message/body", body.index(middle), middle)
    refs = _evidence([{"evidence_ref": selected}], "verified", batches)
    keep_selected_mail_excerpts({}, batches, [refs])
    evidence = _cron_final_repair_tool_evidence(batches, include_document_fields=True)
    assert len(evidence) <= MAX_CRON_ACCOUNT_FINAL_REPAIR_EVIDENCE_CHARS
    records = json.loads(evidence)
    assert sum(len(r["items"]) for r in records) == 2 * count
    highlights = []
    for record in records:
        for item in record["items"]:
            highlights.extend(item.get("selected_excerpts", []))
            assert item["excerpt_truncated"]
            for key in ("title", "evidence_excerpt", "excerpt_end"):
                ref = {"evidence_ref": item["evidence_refs"][key]}
                selected_field = _resolve_excerpt_reference(ref, batches)
                assert selected_field["value"] == item[key]
                assert selected_field["invocation_id"] == record["invocation_id"]
    assert highlights == [{"evidence_ref": selected, "text": middle}]


@given(st.sampled_from(["reject", "archive", "accept", "error"]), st.booleans())
@settings(deadline=None)
def test_dependency_approval_rechecks_shared_state_before_install(action, direct):
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from nullion import builder_capabilities as capabilities
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_persistence import load_runtime_store

    with TemporaryDirectory() as temp, patch.dict(os.environ, {"NULLION_KEY_STORAGE": "local"}):
        path = Path(temp) / "runtime.db"
        first = bootstrap_persistent_runtime(path)
        record = first.store_builder_proposal(capabilities.build_dependency_proposal("soundfile"))
        key = record.proposal_id
        other = bootstrap_persistent_runtime(path)
        if action in ("reject", "archive"):
            getattr(other, action + "_stored_builder_proposal")(key)

        def install(*args):
            with pytest.raises(ValueError):
                other.reject_stored_builder_proposal(key)
            # Installing must not own a database lock, even for unrelated writes.
            other.store_builder_proposal(capabilities.build_dependency_proposal("pandas"))
            return {"installed": action != "error", "installed_version": "1"}

        accept = (first.accept_stored_builder_dependency_proposal if direct
                  else lambda proposal: capabilities.accept_dependency_builder_proposal(first, proposal))
        with patch.object(capabilities, "install_capability_dependency", side_effect=install) as called:
            if action == "accept":
                assert accept(key)["installed"]
            else:
                with pytest.raises(RuntimeError if action == "error" else ValueError):
                    accept(key)
            assert called.call_count == int(action in ("accept", "error"))
        restored = load_runtime_store(path)
        assert restored.builder_proposals[key].status == {
            "accept": "accepted", "reject": "rejected", "archive": "archived", "error": "pending"}[action]


@given(st.booleans(), st.booleans())
@settings(deadline=None)
def test_builder_drain_waits_for_current_owner_only_and_releases_failed_captures(fail, capture):
    from nullion.builder_background import schedule_builder_background_task, TURN_MEMORY_CAPTURE
    from nullion.runtime_checkpoints import wait_runtime_checkpoints

    first, other = object(), object()
    started, release = threading.Event(), threading.Event()

    def job():
        started.set()
        assert release.wait(5)
        if fail:
            raise ValueError("fixture")

    try:
        assert schedule_builder_background_task(TURN_MEMORY_CAPTURE if capture else 'learn', job, runtime=first)
        assert started.wait(3)
        assert wait_runtime_checkpoints(other, timeout=.1)
        assert not wait_runtime_checkpoints(first, timeout=.01)
    finally:
        release.set()
    assert wait_runtime_checkpoints(first, timeout=2)


@given(st.sampled_from(["before", "during", "exception"]), st.booleans())
@settings(deadline=None)
def test_telegram_checkpoint_cannot_replace_store_during_request(when, nested):
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from nullion import telegram_app
    from nullion.events import make_event
    from nullion.runtime import PersistentRuntime
    from nullion.runtime_store import RuntimeStore, request_runtime_records
    from nullion.request_resources import request_resource_scope

    with TemporaryDirectory() as temp:
        path = Path(temp) / "runtime.db"
        path.touch()
        active, replacement = RuntimeStore(), RuntimeStore()
        runtime = PersistentRuntime(active, path, datetime.now(timezone.utc))

        @request_resource_scope
        def read(runtime):
            event = make_event("tool.completed", "tool", {})
            runtime.store.add_event(event)
            if nested:
                request_resource_scope(lambda r: r.store.add_event(event))(runtime)
            if when == "before":
                assert not telegram_app._refresh_runtime_from_checkpoint(runtime, force=True)
            assert runtime.store is active
            assert request_runtime_records(active)[0] == [event] * (1 + nested)
            if when == "exception":
                raise ValueError("fixture")

        with patch.object(telegram_app, 'load_runtime_store', return_value=replacement) as load:
            if when == "during":
                load.side_effect = lambda path: read(runtime) or replacement
                assert not telegram_app._refresh_runtime_from_checkpoint(runtime, force=True)
                load.side_effect = None
            elif when == "exception":
                with pytest.raises(ValueError):
                    read(runtime)
            else:
                read(runtime)
                load.assert_not_called()
            assert runtime.store is active
            assert telegram_app._refresh_runtime_from_checkpoint(runtime, force=True)
            assert runtime.store is replacement


@given(count=st.integers(8, 10), calendar=st.sampled_from(['alone', 'together', 'earlier']),
       padding=st.integers(690, 735),
       detail=st.sampled_from(["限期 2027-02-07 · 73", "Plazo 2027-02-07 · 73", "موعد · 2027-02-07"]))
@example(count=10, calendar="earlier", padding=719, detail="Plazo 2027-02-07 · 73")
@example(count=10, calendar="together", padding=719, detail="限期 2027-02-07 · 73")
@settings(max_examples=10, deadline=None)
def test_first_consumer_can_cite_each_native_body_after_program_projection(count, calendar, padding, detail):
    import json
    from nullion.agent_turn.context import _tool_result_message_payload
    from nullion.request_outcomes import _resolve_excerpt_reference
    from nullion.retained_work_context import mail_history_chars, producer_context

    native = [
        ToolResult(str(i), "email_read", "completed", {
            "evidence_scope": {"kind": "email_message"}, "id": str(i),
            "message": {"id": str(i), "subject": str(i), "body": "a" * padding + f" {i} {detail}" + " z" * 4600},
        }) for i in range(count)
    ]
    day = ToolResult("day", "calendar_list", "completed",
                     {"results": [{"id": "event-day", "start": "2027-02-04", "summary": "提出期限"}]})
    if calendar == "together":
        native.append(day)
    reads = [{"invocation_id": row.invocation_id, "tool_name": row.tool_name, "status": row.status}
             for row in native]
    parent = ToolResult("batch", "code_mode", "completed", {
        "operations": [{**row, "operation_kind": "read"} for row in reads],
        "value": {"omitted": True},
        "native_observations": [{**row, "output": source.output} for row, source in zip(reads, native, strict=True)],
    })
    metadata = {row.invocation_id: {"model_iteration": 2} for row in native}
    metadata["batch"] = {"tool_use_id": "use", "model_iteration": 2}
    results = [parent, *native]
    budget = mail_history_chars(results, metadata, 2, standard=12000)
    text = _tool_result_message_payload(parent, native_results=native)
    messages = [{"role": "assistant", "content": []}, {"role": "user", "content": [
        {"type": "tool_result", "tool_use_id": "use", "content": [{"type": "text", "text": text}]}
    ]}]
    if calendar == "earlier":
        prior = ToolResult("prior", "code_mode", "completed", {
            "operations": [{"invocation_id": "day", "operation_kind": "read",
                            "tool_name": "calendar_list", "status": "completed"}],
            "value": {"calendar": day.output},
            "execution_timing": [{"id": str(i), "ms": i} for i in range(450)],
        })
        results[:0] = [day, prior]
        metadata["prior"] = {"tool_use_id": "previous", "model_iteration": 1}
        messages[:0] = [{"role": "assistant", "content": []}, {"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "previous", "content": [
                {"type": "text", "text": _tool_result_message_payload(prior, native_results=[day])}]}
        ]}]
        budget = max(budget, 32_000)
    view, _ = producer_context(messages, results, metadata, history_chars=budget, protected_result=lambda r: False)
    replies = {block["tool_use_id"]: block["content"][0]["text"] for msg in view for block in msg["content"]
               if block["type"] == "tool_result"}
    if calendar == "earlier":
        assert "event-day" in replies["previous"]
    shown = replies["use"]
    assert len(shown) <= budget
    observations = json.loads(shown)["output"]["native_observations"]
    assert len(observations) == len(native)
    for row in observations:
        if row["tool_name"] == "calendar_list":
            assert row["output"]["results"][0]["start"] == "2027-02-04"
            continue
        identity = row["invocation_id"]
        message = row["output"]["message"]
        quote = f" {identity} {detail}"
        assert quote in message["body"]
        excerpts = [_resolve_excerpt_reference({"evidence_ref": block["evidence_ref"]}, results)
                    for block in message["evidence_blocks"]]
        assert any(item["invocation_id"] == identity and quote in item["value"] for item in excerpts)


@given(kind=st.sampled_from(["read", "external_write", "account_write", None]),
       status=st.sampled_from(["completed", "denied", "failed", "approval_required"]),
       receipt=st.sampled_from(["native_evidence_refs", "native_artifact_receipts", "observation_preparations", None]))
def test_archived_value_only_removes_inventory_from_plain_completed_reads(kind, status, receipt):
    from copy import deepcopy
    from nullion.code_mode import archived_read_output

    raw = {"operations": [{"tool_name": "provider", "operation_kind": kind, "status": status}],
           "value": {"records": [{"id": "受付"}]}, "reads": ["receipt"], "execution_timing": {"ms": 8}}
    if receipt:
        raw[receipt] = [{"invocation_id": "receipt"}]
    original = deepcopy(raw)
    view = archived_read_output(raw)
    assert raw == original
    if status == "completed" and kind == "read" and not receipt:
        assert view == {"value": raw["value"]}
    else:
        assert view == original
