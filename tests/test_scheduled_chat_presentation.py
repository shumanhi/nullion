"""Report metadata stays present without requiring a paragraph per field."""
from types import SimpleNamespace

import pytest

from nullion.cron_delivery import (
    _scheduled_chat_presentation_instructions,
    _cron_final_repair_system_prompt,
    cron_agent_prompt,
)


@pytest.mark.parametrize('task', [
    '送信者、件名、受信日、期限、金額、予定表の結果を簡潔に報告。',
    'Resume remitente, asunto, fecha, vencimiento, importe y resultado del calendario.',
    '逐一の詳細な監査と完全な件名を残してください。',
])
def test_original_and_recovery_share_compact_presentation_without_erasing_task(task):
    from nullion.chat_text import report_presentation_instructions
    guidance = _scheduled_chat_presentation_instructions()
    prompt = cron_agent_prompt(SimpleNamespace(name='記録', task=task), label='Scheduled task')
    assert task in prompt
    assert guidance in prompt and guidance in _cron_final_repair_system_prompt()
    # The scheduler supplies execution context, while the common contract owns
    # style. Do not require a duplicate scheduler-specific copy of that policy.
    shared = report_presentation_instructions()
    assert guidance.count(shared) == prompt.count(shared) == 1


@pytest.mark.parametrize('required', [False, True])
def test_typed_delivery_context_distinguishes_attached_summary_from_standalone_report(required):
    import json
    from nullion.chat_text import report_delivery_context
    from nullion.agent_turn.reports import _completion_review_request_context
    job = SimpleNamespace(name='資料', task='Contenido acordado.', artifact_delivery_options={
        'requires_attachment_delivery': required, 'required_artifact_extensions': ['.html'] if required else []})
    expected = report_delivery_context(artifact_delivery_required=required)
    assert json.dumps(expected) in cron_agent_prompt(job, label='Scheduled task')
    context = _completion_review_request_context({'tool_flow_context': {
        'scheduled_task_run': True, 'requires_artifact_delivery': required}})
    assert context['report_presentation_contract']['report_delivery_context'] == expected


def test_attachment_cron_keeps_shared_caption_guidance_without_standalone_schema():
    from nullion.chat_text import REPORT_MESSAGE_FORMAT, report_presentation_instructions

    task = '添付ファイルに完全な記録を入れ、チャットで金額と未確認事項を伝えてください。'
    job = SimpleNamespace(name='資料', task=task, artifact_delivery_options={
        'requires_attachment_delivery': True, 'required_artifact_extensions': ['.html']})
    caption = report_presentation_instructions(artifact_summary=True)
    prompt = cron_agent_prompt(job, label='Scheduled task')
    standalone = cron_agent_prompt(SimpleNamespace(name='資料', task=task), label='Scheduled task')
    assert task in prompt and caption in prompt
    assert 'explicitly requested chat details' in prompt
    assert REPORT_MESSAGE_FORMAT not in prompt and REPORT_MESSAGE_FORMAT in standalone
    assert report_presentation_instructions() not in prompt
    assert len(prompt) < len(standalone) < 12_000


def test_source_capture_alone_does_not_turn_an_ordinary_answer_into_an_attachment_summary():
    from nullion.agent_turn.reports import _completion_review_request_context
    from nullion.tools import ToolResult
    context = _completion_review_request_context({'artifacts': ['/retained/source.png'],
        'tool_results': [ToolResult('owned', 'record_read', 'completed', {'value': 7})]})
    assert context['report_presentation_contract']['report_delivery_context']['delivery_role'] == 'standalone_report'


def test_generation_never_repeats_review_instructions():
    from hypothesis import given, strategies as st
    from nullion.chat_text import REPORT_REVIEW_GUIDANCE, REPORT_MESSAGE_SCHEMA, report_presentation_instructions
    import json

    @given(st.text(min_size=1, max_size=80).filter(str.strip), st.booleans())
    def check(task, attachment):
        standalone = cron_agent_prompt(SimpleNamespace(name='通知', task=task), label='保存')
        schema = json.dumps(REPORT_MESSAGE_SCHEMA, separators=(',', ':'))
        assert task.strip() in standalone
        for prompt in (standalone, _cron_final_repair_system_prompt(), report_presentation_instructions()):
            assert REPORT_REVIEW_GUIDANCE not in prompt
            assert prompt.count(schema) == 1
        assert (schema in report_presentation_instructions(artifact_summary=attachment)) is not attachment
    check()
