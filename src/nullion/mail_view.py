"""Mails and long documents that were read in portions leave the model's view. What they say stands in the index (`notebook.portion_notes`)."""

from __future__ import annotations

import json

from nullion.notebook import read_in_portions

# A shorter piece of a mail says who wrote and what about, or is a program's own selection.
_LONG = 200
MARKER = "[This text was read whole. What it says stands under read_emails or read_documents in the evidence index.]"


def read_places(checkpoint, results):
    """(invocation ID, pointer) of each mail and long document that was read in portions."""
    from nullion.request_sources import request_sources

    if checkpoint is None or not checkpoint.portions:
        return frozenset()
    sources = request_sources(results)
    read = read_in_portions(checkpoint, sources)
    return frozenset((source.invocation_id, source.pointer) for source in sources if source.id in read)


class ReadMails:
    """The texts that leave. Only where a result brought them: a text that was opened again by its ID stays."""

    def __init__(self, checkpoint, results):
        from nullion.request_sources import request_sources

        self.texts, self.open_texts = {}, {}
        if checkpoint is not None and checkpoint.portions:
            sources = request_sources(results)
            read = read_in_portions(checkpoint, sources)
            for source in sources:
                if source.kind in {"mail", "page", "file"} and len(source.text) >= _LONG and (source.kind == "mail" or source.id in read):
                    # A program can print a mail as JSON.
                    (self.texts if source.id in read else self.open_texts).setdefault(source.invocation_id, []).extend(
                        dict.fromkeys((source.text, json.dumps(source.text, ensure_ascii=False)[1:-1])))

    def __bool__(self):
        return bool(self.texts)

    def leave(self, messages, by_use):
        """The same messages without these texts."""
        return [self._message(message, by_use) for message in messages]

    def _message(self, message, by_use):
        content = message.get("content")
        if not isinstance(content, list):
            return message
        blocks = []
        for block in content:
            result = by_use.get(str(block.get("tool_use_id"))) if isinstance(block, dict) and block.get("type") == "tool_result" else None
            parts = block.get("content") if result is not None else None
            if isinstance(parts, list) and len(parts) == 1 and isinstance(parts[0], dict) and isinstance(parts[0].get("text"), str):
                try:
                    payload = json.loads(parts[0]["text"])
                except ValueError:
                    payload = None
                if payload is not None and (shorter := self.without_text(payload, result)) != payload:
                    block = {**block, "content": [{**parts[0], "text": json.dumps(shorter, ensure_ascii=False, separators=(",", ":"))}]}
            blocks.append(block)
        return {**message, "content": blocks} if blocks != content else message

    def without_text(self, payload, result):
        """A shown result without the mails that it read itself, or that its program read."""
        operations = result.output.get("operations") if result.tool_name == "code_mode" and isinstance(result.output, dict) else ()
        own = {result.invocation_id, *(row.get("invocation_id") for row in operations or () if isinstance(row, dict))}
        texts, still_open = ([text for identity in own for text in group.get(identity, ())] for group in (self.texts, self.open_texts))
        return _without(payload, texts, still_open) if texts else payload


def _without(value, texts, still_open):
    """One mail often quotes another. So a piece that also stands in a mail nobody has read yet stays as it is."""
    if isinstance(value, str):
        piece = value.rstrip("…")
        if len(value) < _LONG or any(piece in text or text in value for text in still_open):
            return value
        if any(piece in text for text in texts):
            return MARKER
        for text in texts:
            value = value.replace(text, MARKER)
        return value
    if isinstance(value, list):
        return [_without(item, texts, still_open) for item in value]
    if isinstance(value, dict):
        shown = {key: _without(item, texts, still_open) for key, item in value.items()}
        if MARKER in shown.values() and isinstance(shown.get("links"), list):
            # They belong to the text, and their own ID in the source list opens them.
            shown["links"] = []
        return shown
    return value
