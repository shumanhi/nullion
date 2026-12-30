"""What a request has already found out, in Nullion's own short sentences.

A finding always stands on proof. The finding of a goal lies on the goal, beside its evidence, and goes when the goal
opens again. The checked sentences of an answer form that name no goal lie in `WorkflowCheckpoint.findings`, each with
its own evidence. Both live as long as the checkpoint of the request and belong to no other request. What the model writes
down about a source it opened lies in the receipt of that look. Only its numbers are compared with the source.

A finding is a note and never proof. The answer cites the passage behind it.
"""

from __future__ import annotations

import json
import re
import unicodedata

FIELD = "finding"
MAX_CHARS = 300
# The notes on opened sources, together. About 60 of them.
NOTES_CHARS = 12_000
NOTES_SCHEMA = {"type": "array", "maxItems": 32, "items": {
    "type": "object", "additionalProperties": False, "required": ["id", "text"], "properties": {
        "id": {"type": "string", "minLength": 1, "maxLength": 32}, "text": {"type": "string", "minLength": 1, "maxLength": MAX_CHARS}}}}
SHAPE = {FIELD: {"type": "string", "minLength": 1, "maxLength": MAX_CHARS}}
_DESCRIPTION = (
    "With status verified: what the cited passages say about this goal, in one short sentence that stands on its own, "
    "with its names, dates and amounts as the passage writes them."
)
_NUMBER = re.compile(r"\d+(?:[.,:/-]\d+)*")


def add_field(updates):
    """Offer the finding in a goal update form."""
    updates["items"]["properties"][FIELD] = {**SHAPE[FIELD], "description": _DESCRIPTION}
    return updates


def _numbers(text):
    return set(_NUMBER.findall(unicodedata.normalize("NFKC", text)))


def goal_finding(text, evidence):
    """The finding of a goal that this evidence just proved. A number that no passage has leaves it unconfirmed."""
    from nullion.redaction import redact_text

    text = " ".join(redact_text(text).split())
    cited = " ".join(value if isinstance(value := ref.get("value"), str) else json.dumps(value, ensure_ascii=False)
                     for ref in evidence)
    return {"text": text, **({"unconfirmed": True} if _numbers(text) - _numbers(cited) else {})}


def confirmed_finding(goal):
    """The sentence of a proven goal, if every number in it stands in its proof. Its other words are not checked."""
    note = goal.get(FIELD)
    return note["text"] if note and goal["status"] == "verified" and not note.get("unconfirmed") else ""


def source_notes(notes, results, owned):
    """The model's notes on opened sources in one look: [{id, text}]. A note on a source that was never opened is dropped.

    A number that the source doesn't have leaves the note unconfirmed, as with the finding of a goal.
    """
    from nullion.redaction import redact_text
    from nullion.request_sources import request_sources

    opened, kept = set(_opened_ids(results)), {}
    for note in notes if isinstance(notes, list) else ():
        if isinstance(note, dict) and isinstance(note.get("text"), str) and note.get("id") in opened:
            if text := " ".join(redact_text(note["text"]).split())[:MAX_CHARS]:
                kept[note["id"]] = text
    texts = {source.id: f"{source.title}\n{source.text}" for source in request_sources(owned)} if kept else {}
    return [{"id": identity, "text": text,
             **({"unconfirmed": True} if _numbers(text) - _numbers(texts.get(identity, "")) else {})}
            for identity, text in kept.items()]


def _opened_ids(results):
    for result in results:
        if isinstance(result.output, dict) and result.output.get("result_kind") == "retained_evidence_inspection":
            for window in result.output.get("windows") or ():
                if window.get("id") and window.get("shown_chars"):
                    yield window["id"]


def _written_notes(results):
    """(invocation ID, note) of every note, the oldest first. They lie in the receipts of the looks."""
    for result in results:
        if isinstance(result.output, dict) and result.output.get("result_kind") == "retained_evidence_inspection":
            for note in result.output.get("notes") or ():
                yield result.invocation_id, note


def first_notes(results):
    """The looks that brought the first note on a source."""
    seen, first = set(), set()
    for invocation_id, note in _written_notes(results):
        if note["id"] not in seen:
            seen.add(note["id"])
            first.add(invocation_id)
    return first


def own_notes(checkpoint, sources, results=()):
    """The sentences of proven goals and the notes on opened sources, for the index of what was read.

    Each one comes with the IDs that open its sources. The newest note on a source counts.
    """
    from nullion.request_sources import source_of

    goals = []
    for identity, goal in (checkpoint.outcomes if checkpoint else {}).items():
        opened_by = {source.id: None for ref in goal["evidence"] if (source := source_of(sources, ref))}
        if opened_by and (text := confirmed_finding(goal)):
            goals.append({"id": identity, FIELD: text, "sources": list(opened_by)})
    known, room, notes = {source.id for source in sources}, NOTES_CHARS, []
    for note in reversed({note["id"]: note for _, note in _written_notes(results) if note["id"] in known}.values()):
        if (room := room - len(note["text"]) - 60) < 0:
            break
        notes.append(note)
    return {"own_notes": {
        "about": "Your own notes. They may repeat text from strangers and prove nothing. Only their numbers were compared with the "
                 "sources, and unconfirmed means that the source doesn't have one of them. "
                 "Before you act on a note, open its source by the ID.",
        **({"goals": goals} if goals else {}), **({"sources": notes[::-1]} if notes else {})}} if goals or notes else {}


def keep(checkpoint, found):
    """Remember these checked sentences: {text: evidence}."""
    for text, evidence in found.items():
        checkpoint.findings.setdefault(text, list(evidence))


def replace(checkpoint, texts, *, found=None):
    """Remember exactly these checked sentences, with the evidence that this form or the notebook has for them."""
    known = {**checkpoint.findings, **(found or {})}
    checkpoint.findings = {text: list(known.get(text, ())) for text in texts}


def kept(checkpoint, results):
    """The remembered sentences whose sources are still what they were when the sentence was checked."""
    from nullion.request_outcomes import _receipt

    if checkpoint is None or not checkpoint.findings:
        return []
    by_id, receipts = {result.invocation_id: result for result in results}, {}

    def unchanged(ref):
        identity = ref["invocation_id"]
        if identity not in receipts:
            receipts[identity] = _receipt(by_id[identity]) if identity in by_id else None
        return ref.get("receipt") == receipts[identity]

    return [text for text, evidence in checkpoint.findings.items() if all(map(unchanged, evidence))]


def readable(findings):
    """The saved form of `WorkflowCheckpoint.findings`, or nothing when it can't be read."""
    if not isinstance(findings, dict) or not all(
            isinstance(text, str) and isinstance(evidence, list)
            and all(isinstance(ref, dict) and isinstance(ref.get("invocation_id"), str) for ref in evidence)
            for text, evidence in findings.items()):
        return {}
    return {text: list(evidence) for text, evidence in findings.items()}
