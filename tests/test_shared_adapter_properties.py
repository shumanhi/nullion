import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from hypothesis import example, given, settings, strategies as st

from nullion import slack_app, telegram_app
from nullion.messaging_adapters import formatted_reply_chunks
from nullion.runtime import _merge_legacy_runtime_list



@given(st.text(max_size=250), st.integers(min_value=32, max_value=100))
def test_slack_uses_shared_splitter(text, limit):
    assert slack_app._slack_reply_chunks(text, limit=limit) == formatted_reply_chunks(
        text, limit=limit, formatter=slack_app._format_slack_reply)


@given(st.dictionaries(st.sampled_from(["id", "timestamp", "name", "text", "内容"]), st.text(max_size=40)))
def test_history_and_storage_share_record_identity(record):
    current = []
    assert _merge_legacy_runtime_list(current, [record, record.copy()]) == 1
    assert _merge_legacy_runtime_list(current, [record]) == 0
    assert current == [record]


@settings(deadline=None, max_examples=12)
@given(st.text(min_size=1, max_size=50), st.booleans())
def test_caption_edit_preserves_original_telegram_failure(text, available):
    from telegram.error import BadRequest

    error = BadRequest("no text in the message to edit")
    message = SimpleNamespace(edit_text=AsyncMock(side_effect=error))
    if available:
        message.edit_caption = AsyncMock()
    edit = telegram_app._edit_message_text_or_caption_with_plain_fallback(message, text, text)
    if available:
        asyncio.run(edit)
        message.edit_caption.assert_awaited_once()
    else:
        with pytest.raises(BadRequest) as raised:
            asyncio.run(edit)
        assert raised.value is error


@settings(deadline=None, max_examples=25)
@given(st.text(max_size=70), st.booleans())
def test_attached_and_local_pages_share_control_values(text, asynchronous):
    from nullion.plugins.browser_plugin.backends import cdp_backend, playwright_backend

    def value(**kwargs):
        return text

    for backend in (cdp_backend, playwright_backend):
        locator = SimpleNamespace(input_value=AsyncMock(return_value=text) if asynchronous else value)
        assert asyncio.run(backend._locator_value_matches(locator, text)) is True


@settings(deadline=None, max_examples=35)
@given(st.sampled_from(["docx", "pptx", "xlsx"]), st.sampled_from(["word", "ppt", "xl"]),
       st.booleans(), st.booleans())
def test_office_receipts_only_count_files_for_the_correct_package(extension, folder, file, valid):
    import tempfile
    import zipfile
    from pathlib import Path
    from nullion import chat_operator, web_app
    from nullion.agent_turn import artifacts

    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / f"資料.{extension}"
        if valid:
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr(f"{folder}/media/" + ("図.png" if file else ""), b"content" if file else b"")
        else:
            path.write_bytes(b"PK")
        expected = valid and file and folder == {"docx": "word", "pptx": "ppt", "xlsx": "xl"}[extension]
        for caller in (artifacts, chat_operator, web_app):
            assert caller._office_artifact_embedded_media_count(path) == int(expected)


@given(st.sampled_from(["slack", "telegram", "discord"]), st.integers(1, 4), st.booleans(), st.booleans())
def test_failure_notice_never_acknowledges_an_upload(channel, count, sent, unknown):
    from pathlib import Path
    from nullion.delivery_acknowledgement import UnconfirmedDelivery
    from nullion.messaging_adapters import (PlatformDelivery, PlatformDeliveryResult,
        build_platform_delivery_receipt, platform_delivery_failure_reply)

    files = tuple(Path(f"資料-{i}.csv") for i in range(count))
    delivery = PlatformDelivery("記録", files, media_directive_count=count)
    receipt = build_platform_delivery_receipt(channel=channel, target_id="1", delivery=delivery, transport_ok=False)
    issue = UnconfirmedDelivery(uncertain=files) if unknown else None
    result = PlatformDeliveryResult(delivery, receipt, fallback_text_sent=sent, unconfirmed=issue)
    assert not result.ok
    if not sent and not unknown:
        assert not result.require_delivery_acknowledgement()
        return
    with pytest.raises(UnconfirmedDelivery) as failure:
        result.require_delivery_acknowledgement()
    reason = failure.value
    assert not reason.confirmed and not reason.confirmed_text
    if unknown:
        assert reason is issue and reason.status == "unknown" and not reason.unsent
    else:
        assert reason.status == "failed" and reason.notice_sent and len(reason.unsent) == count
        assert reason.notice() == platform_delivery_failure_reply(delivery)


@settings(max_examples=30, deadline=None)
@given(st.integers(1, 6), st.integers(0, 8), st.sampled_from(['reject', 'timeout', 'no_ack', 'revoked']))
def test_parts_never_replay_an_accepted_prefix(count, failure, mode):
    from nullion.delivery_acknowledgement import DeliveryRevoked, deliver_text_parts, UnconfirmedDelivery

    calls = []
    async def send(index):
        calls.append(index)
        if index == failure:
            if mode == 'no_ack':
                return False
            if mode == 'revoked':
                raise DeliveryRevoked('cancelled')
            raise TimeoutError() if mode == 'timeout' else PermissionError()
        return f'ack-{index}'

    if 0 < failure < count:
        with pytest.raises(UnconfirmedDelivery) as caught:
            asyncio.run(deliver_text_parts(range(count), send))
        assert caught.value.message_ids == tuple(f'ack-{n}' for n in range(failure))
        assert caught.value.status == ('unknown' if mode == 'timeout' else 'partial')
        assert caught.value.partial_text and caught.value.any_output_confirmed
        assert isinstance(caught.value, DeliveryRevoked) is (mode == 'revoked')
    elif failure == 0 and mode != 'no_ack':
        with pytest.raises(DeliveryRevoked if mode == 'revoked' else (PermissionError, TimeoutError)):
            asyncio.run(deliver_text_parts(range(count), send))
    else:
        assert asyncio.run(deliver_text_parts(range(count), send)) is (failure >= count)
    assert calls == list(range(min(count, failure + 1)))


@settings(max_examples=28, deadline=None)
@example(count=2, limit=76, fenced=True)
@given(st.integers(2, 45), st.integers(75, 250), st.booleans())
def test_rendered_slack_chunks_preserve_whole_sources(count, limit, fenced):
    link = '[A&B 位置](https://example.org/place)'
    code = '\n' + chr(96)*3 + '\n' + '確認中\n' * 44 + chr(96)*3 + '\n' if fenced else ''
    original = (' '.join([link] * count)) + code + ' ' + link
    chunks = slack_app._slack_reply_chunks(original, limit=limit)
    assert all(0 < len(rendered) <= limit and len(raw) <= limit for rendered, raw in chunks)
    assert sum(rendered.count('<https://example.org/place|A&amp;B 位置>') for rendered, _ in chunks) == count + 1
    assert sum(raw.count(link) for _, raw in chunks) == count + 1


@settings(max_examples=16, deadline=None)
@given(st.integers(0, 3), st.sampled_from(['retry-after', 'Retry-After']), st.integers(1, 25))
def test_typed_rate_limit_retries_only_that_piece(index, header, seconds):
    import httpx
    from unittest.mock import patch
    from nullion.delivery_acknowledgement import deliver_text_parts
    from nullion.messaging_adapters import send_with_plain_text_fallback

    calls = []
    async def post(value):
        calls.append(value)
        if value == str(index) and calls.count(value) == 1:
            httpx.Response(429, request=httpx.Request('POST', 'https://publisher.test/report'),
                           headers={header: str(seconds)}).raise_for_status()
        return f'ack-{value}'

    async def deliver(n):
        return await send_with_plain_text_fallback(platform='fixture', formatted_text=str(n), plain_text='other',
                                                   send_formatted=post)

    with patch('nullion.messaging_adapters.asyncio.sleep', new_callable=AsyncMock) as sleep:
        assert asyncio.run(deliver_text_parts(range(4), deliver))
        sleep.assert_awaited_once_with(seconds)
    assert calls == [str(i) for i in range(4) for _ in range(1 + (i == index))]


@given(st.booleans(), st.sampled_from(["تعليمات", "請生成", "∑"]), st.sampled_from([".pdf", ".xlsx", ".pptx"]))
def test_scheduled_files_and_independent_current_deliverables_do_not_cancel_each_other(current, label, extension):
    from nullion.response_fulfillment_contract import scheduler_only_delivery
    from nullion.tools import ToolResult

    scope = ToolResult("selection", "request_tool_scope", "completed",
                       {"artifact_extensions": [extension] if current else [],
                        "embedded_media_artifact_extensions": []})
    job = ToolResult("job", "create_cron", "completed", {
        "artifact_delivery_options": {"artifact_deliverables": [{"extension": extension}]}})
    assert scheduler_only_delivery([scope, job], user_message=label) is (not current)


@given(st.sampled_from([".png", ".txt", ".pdf"]), st.booleans(), st.integers(1, 5), st.booleans())
def test_delivery_from_overlapping_roots_retains_unique_owned_files(suffix, exists, duplicates, earlier):
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from nullion.artifacts import artifact_descriptors_for_roots, artifact_descriptors_for_paths
    from nullion.artifact_lifecycle import filter_delivery_paths

    with TemporaryDirectory() as temp:
        root = Path(temp)
        folder = root / "成果"
        folder.mkdir()
        output = folder / ("結果" + suffix)
        if exists:
            output.write_bytes(b"result")
        paths = [str(output), str(root.parent / "other")] * duplicates
        roots = [root, folder] if earlier else [folder, root]
        selected = filter_delivery_paths(paths, None)
        delivered = artifact_descriptors_for_roots(selected, roots * duplicates)
        assert delivered == artifact_descriptors_for_paths([str(output)], artifact_root=roots[0])
        assert len({item.artifact_id for item in delivered}) == len(delivered)


@settings(deadline=None)
@given(st.sampled_from([".json", ".log", ".txt"]), st.booleans(), st.booleans(), st.integers(1,3))
def test_declared_sidecars_share_the_same_delivery_contract_on_web_and_chat(suffix, requested, changed, repeats):
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from types import SimpleNamespace
    from unittest.mock import patch
    from nullion.artifact_lifecycle import publication_file_digests
    from nullion.artifacts import artifact_descriptors_for_roots
    from nullion.web_app import _web_artifact_descriptors

    with TemporaryDirectory() as target:
        folder=Path(target)
        item=folder / ("東京"+suffix)
        item.write_text('{"ok":1}')
        paths=[str(item)]*repeats
        approved=publication_file_digests(paths, ())
        if changed:
            item.unlink()
        formats=(suffix,) if requested else ()
        with patch('nullion.web_app.artifact_root_for_runtime',return_value=folder), \
             patch('nullion.web_app.workspace_storage_roots_for_principal',return_value=SimpleNamespace(files=folder,media=folder)), \
             patch('nullion.web_app.artifact_root_for_principal',return_value=folder), \
             patch('nullion.web_app.messaging_upload_root',return_value=folder), \
             patch('nullion.web_app._WEB_ARTIFACTS',{}):
            web=_web_artifact_descriptors(None,paths,principal_id="web:会",verified_digests=approved,
                                          requested_extensions=formats)
            chat=artifact_descriptors_for_roots(list(approved),[folder],requested_extensions=formats)
            expected=[item.name] if not changed and (requested or suffix==".txt") else []
            if web:
                from nullion.web_cron_publication import WebCronPublication
                describe = lambda p, **kw: _web_artifact_descriptors(None, p, **kw)
                publication = WebCronPublication(None, None, None, describe)
                payload = {"file_digests": approved, "conversation_id": "web:会",
                           "artifacts": describe(list(approved), principal_id="web:会", requested_extensions=formats)}
                replay = publication._verified_artifacts(payload)
                assert [d["name"] for d in replay] == expected
                item.write_text('{"ok":2}')
                assert publication._verified_artifacts(payload) is None
        assert [d["name"] for d in web]==[d.name for d in chat]==expected
