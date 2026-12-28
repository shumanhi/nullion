"""What a request has already found out, in Nullion's own short sentences.

A finding always stands on proof. The finding of a goal lies on the goal, beside its evidence, and goes when the goal
opens again. The checked sentences of an answer form that name no goal lie in `WorkflowCheckpoint.findings`, each with
its own evidence. Both live as long as the checkpoint of the request and belong to no other request.

A finding is a note and never proof. The answer cites the passage behind it.
"""

from __future__ import annotations

import json
import re
import unicodedata

FIELD = "finding"
MAX_CHARS = 300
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


def own_notes(checkpoint, sources):
    """The sentences of proven goals for the index of what was read, each with the IDs that open its sources."""
    from nullion.request_sources import source_of

    goals = []
    for identity, goal in (checkpoint.outcomes if checkpoint else {}).items():
        opened_by = {source.id: None for ref in goal["evidence"] if (source := source_of(sources, ref))}
        if opened_by and (text := confirmed_finding(goal)):
            goals.append({"id": identity, FIELD: text, "sources": list(opened_by)})
    return {"own_notes": {"about": "Your own notes. Only their numbers were checked against the sources, so open the source "
                                   "by its ID before you act on a note.", "goals": goals}} if goals else {}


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
