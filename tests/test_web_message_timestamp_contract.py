from __future__ import annotations

import os
from pathlib import Path


APP_ROOT = Path(os.environ.get("NULLION_APP_REPO", Path(__file__).resolve().parents[1])).resolve()


def _web_source() -> str:
    return (APP_ROOT / "src" / "nullion" / "web_app.py").read_text(encoding="utf-8")


def test_web_chat_messages_render_lightweight_timestamps() -> None:
    source = _web_source()

    assert ".message-time" in source
    assert "function ensureBubbleTimestamp" in source
    assert "messageTimestampFromMetadata" in source
    assert "created_at: m.created_at || ''" in source
    assert "ensureBubbleTimestamp(bubble);" in source


def test_the_web_chat_and_the_phone_app_have_the_same_spacing() -> None:
    phone = (APP_ROOT / "src/nullion/phone_server/public/app.css").read_text(encoding="utf-8")
    for web_rule, phone_rule in (
        ("--message-line: 1.3;", "line-height: 1.3; }"),
        ("--message-gap: 11px;", ".msg > * + * { margin-top: 11px; }"),
        ("--message-entry: 19px;", ".msg > .entry, .msg li.entry { margin-top: 19px; }"),
        ("--message-row: 2px;", ".msg li + li { margin-top: 2px; }"),
        ("--message-pad: 12px 18px;", "padding: 12px 18px;"),
        ("--answer-pad: 14px 18px;", "min-width: 0; padding: 14px 18px;"),
        ("float: right; margin: 5px -6px -7px 12px;", "float: right; margin: 5px -6px -7px 12px;"),
        ("flex-direction: column; gap: 11px;", "flex-direction: column; gap: 11px;"),
    ):
        assert web_rule in _web_source() and phone_rule in phone, web_rule
