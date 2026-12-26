"""Telegram publication receipts retain every acknowledged text part."""

import os
from types import SimpleNamespace

import pytest

from nullion.chat_operator import _reply_context_dependency_turn_ids
from nullion.messaging_adapters import list_platform_delivery_receipts
from nullion.telegram_app import _deliver_reply
from nullion.turn_dispatch_graph import TurnPublicationGate

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


@pytest.mark.asyncio
@pytest.mark.parametrize("result", ["succeeded", "partial", "unknown", "revoked"])
async def test_telegram_long_reply_receipts_track_accepted_parts(tmp_path, monkeypatch, result):
    from telegram.error import BadRequest, TimedOut

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_DATA_DIR", str(tmp_path))
    gate = TurnPublicationGate()
    sent, withdrew, attempted = [], [], []

    class Message:
        chat = SimpleNamespace(id=42)
        message_id = 7
        text = "調査結果を一覧にして"

        async def reply_text(self, text, **kwargs):
            if "platform has not confirmed" in text:
                return SimpleNamespace(message_id=999, text=text)
            attempted.append(text)
            if len(attempted) == 2:
                if result == "partial":
                    raise BadRequest("fixture delivery rejected")
                if result == "unknown":
                    raise TimedOut("fixture delivery acknowledgement lost")
                if result == "revoked":
                    gate.revoke()
            identity = 100 + len(attempted)
            sent.append(identity)

            async def delete():
                withdrew.append(identity)

            return SimpleNamespace(message_id=identity, delete=delete)

    reply = "結果\n\n" + "\n".join(f"• 記録 {index:02} " + "確認した資料 " * 35 for index in range(40))
    request_id = "telegram-update:21"
    await _deliver_reply(Message(), reply, request_id=request_id, publication_gate=gate)
    receipts = list_platform_delivery_receipts()
    if result == "revoked":
        assert sent == withdrew == [101, 102]
        assert receipts == []
        return

    receipt, = receipts
    progress = receipt["delivery_progress"]
    assert receipt["status"] == result and receipt["text_delivered"] is True
    assert receipt["request_id"] == request_id and receipt["message_id"] == "101"
    assert progress["message_ids"] == [str(identity) for identity in sent]
    assert progress["confirmed_text_chunks"] == len(sent)
    assert progress["total_text_chunks"] >= 3
    assert progress["uncertain_text_chunks"] == int(result == "unknown")
    assert progress["unsent_text_chunks"] == progress["total_text_chunks"] - len(attempted) + int(result == "partial")
    if result == "succeeded":
        assert len(attempted) == progress["total_text_chunks"]
        assert "記録 39" in receipt["delivered_text"]
    else:
        assert len(attempted) == 2 and sent == [101]
        assert "記録 00" in receipt["delivered_text"] and "記録 39" not in receipt["delivered_text"]

    def quote(identity, chat_id="42"):
        return _reply_context_dependency_turn_ids(chat_id=chat_id, reply_context={
            "platform": "telegram", "reply_to_from_bot": True, "reply_to_message_id": str(identity),
        })

    assert quote(sent[-1]) == (request_id,)
    assert not quote(sent[-1], "43")
    assert not quote(sent[-1] + 1)


@pytest.mark.asyncio
async def test_telegram_delivers_research_rows_without_paragraph_gaps(tmp_path, monkeypatch):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items
    from nullion.telegram_formatting import telegram_html_to_plain

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_DATA_DIR", str(tmp_path))
    sent = []

    class Message:
        chat = SimpleNamespace(id=42)
        message_id = 8

        async def reply_text(self, text, **kwargs):
            sent.append((text, kwargs))
            return SimpleNamespace(message_id=108, text=text)

    north = "https://museum.test/north"
    south = "https://museum.test/south"
    shared_fields = (
        ResearchItemField("開館時間", "fact", "12:00–18:00"),
        ResearchItemField("入場料", "fact", None),
    )
    reply = render_research_items((
        ResearchItem("北の展示", north, shared_fields, ""),
        ResearchItem("南の展示", south, shared_fields, ""),
    ))
    await _deliver_reply(Message(), reply, request_id="telegram-update:22")
    (html, options), = sent
    assert options["parse_mode"] == "HTML"
    visible = telegram_html_to_plain(html)
    sections = visible.split("\n\n")
    assert len(sections) == 2, visible
    for section, title, url in zip(sections, ("北の展示", "南の展示"), (north, south), strict=True):
        heading, hours, source = section.splitlines()
        assert title in heading
        assert hours == "• 開館時間: 12:00–18:00"
        assert source == "museum.test" and f'href="{url}"' in html
    assert "Still to confirm" not in visible and "入場料" not in visible


@pytest.mark.asyncio
async def test_telegram_research_distinguishes_shared_sources_and_search_results(tmp_path, monkeypatch):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items
    from nullion.telegram_formatting import telegram_html_to_plain

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://www.google.com/search?q={searchTerms}")
    sent = []

    class Message:
        chat = SimpleNamespace(id=42)
        message_id = 17

        async def reply_text(self, text, **kwargs):
            sent.append(text)
            return SimpleNamespace(message_id=117, text=text)

    search = "https://www.google.com/search?q=gallery"
    shared = "https://gallery.test/guide"
    items = tuple(ResearchItem(title, url, (
        ResearchItemField("展示", "fact", title, statement=f"{title}の展示。"),
        ResearchItemField("会場", "fact", title, statement=f"会場は{title}。")),
        "", unconfirmed_eligibility=("開館時間",))
        for title, url in (("北", search), ("西", shared), ("東", shared)))
    await _deliver_reply(Message(), render_research_items(items), request_id="telegram-update:45")
    [html] = sent
    visible = telegram_html_to_plain(html)
    assert visible.index("開館時間") < visible.index("北")
    assert visible.count("開館時間") == 1
    # A results page led to the item, and is not shown as its source.
    assert search not in html and "Search results" not in html
    # Each item closes with its own link, also where two of them come from one page.
    assert html.count(f'href="{shared}"') == 2
    assert "•" not in visible
