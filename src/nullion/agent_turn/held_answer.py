"""An answer that was handed in is never lost, whatever the request does after it.

A check can send an answer back for more reading, or refuse the proof of one goal. What the request ends with then can be
one closing sentence, a notice about a limit or an error, or single passages of a page. `hold` keeps the last answer that was
handed in, `sent_back` finds one that was only written as text, and `at_the_end` says what the request ends with. The model is not
asked again.
"""

from __future__ import annotations

from collections.abc import Mapping

from nullion import not_there, notebook, nothing_new

FIELD = "held_answer"


def hold(state, text, outcomes, refused):
    """Keep this answer, with the goals that were open and those whose proof was refused. A newer one replaces it."""
    state[FIELD] = {"text": text.strip(), "refused": sorted(refused), "open": sorted(
        key for key, row in outcomes.items() if row["required"] and row["status"] != "verified" and key not in refused),
        # A composed text that was there before is older than this answer.
        "after": getattr(state.get("completion_prepared_answer"), "binding", None),
    } if text and text.strip() else None


def is_only_a_search(text, results):
    """Whether nothing is left of the text without the searches of this request. An answer that only names one of them stays."""
    left = " ".join(text.split()).casefold()
    searches = {" ".join(query.split()).casefold() for result in results
                if isinstance(output := getattr(result, "output", None), Mapping) and isinstance(query := output.get("query"), str)}
    for query in sorted(searches - {""}, key=len, reverse=True):
        left = left.replace(query, "")
    return not any(character.isalnum() for character in left)


def _same_answer(last, text):
    """Whether the last text is a newer version of the kept answer, compared in any language.

    It has most of the same links, or most of the same numbers, and isn't much shorter. A closing sentence can name one of them.
    """
    from nullion.request_outcomes import _answer_research_urls

    def parts(value):
        links = _answer_research_urls(value)
        for link in sorted(links, key=len, reverse=True):
            value = value.replace(link, "")
        return links, notebook._numbers(value), len("".join(value.split()))

    (links, numbers, length), (last_links, last_numbers, last_length) = parts(text), parts(last)
    return 2 * last_length >= length and any(
        kept and 2 * len(kept & shown) > len(kept) for kept, shown in ((links, last_links), (numbers, last_numbers)))


def at_the_end(held, last, outcomes, *, stopped, alert):
    """(the text that the request ends with, the last text if it stays below it), or None if the last text stands alone.

    `stopped` means that the last text is Nullion's own, such as a notice about a limit. Otherwise the model wrote it without
    handing it in. A newer version of the answer stands alone. Any other text stays, because it can hold a correction or a
    question. An alert job only sends what was checked, so there it is left out.
    """
    from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS

    text, last = held["text"], (last or "").strip()
    if " ".join(text.split()) in " ".join(last.split()):
        return None
    if held["refused"] and not any(row["status"] == "verified" and row["kind"] in RESEARCH_ANSWER_OUTCOME_KINDS
                                   for row in outcomes.values()):
        return None  # Nothing was proven, so the refused answer rests on nothing.
    if alert and any(outcomes[key]["status"] != "verified" for key in held["refused"] if key in outcomes):
        return None  # What is not proven is never sent as news. The alert then goes out with its proven goals.
    if not stopped and _same_answer(last, text):
        return None
    # What was proven only after the answer was written. A link has its own place.
    closed = {*nothing_new.marked(outcomes), *not_there.marked(outcomes)}
    later = [notebook.confirmed_finding(row) or " ".join(row["description"].split())[:240]
             for key in held["open"] if (row := outcomes.get(key)) and row["status"] == "verified"
             and row["kind"] not in {"source_link", "listed_link"} and key not in closed]
    later = "\n".join(f"- {line}" for line in later if line not in " ".join(text.split()))
    return "\n\n".join(filter(None, (text, later))), "" if stopped or alert else last


def sent_back(state):
    """The last answer that the model wrote as text and a check sent back, with what is still open below it.

    A check can add to an answer or ask for a correction. When no step is left for that, the person still gets
    the answer. Jobs and files keep their own rules for what may be delivered.
    """
    from nullion.agent_turn.artifacts import _turn_has_artifact_delivery_contract
    from nullion.agent_turn.policy import _state_is_scheduled_task_run
    from nullion.redaction import redact_text
    from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS, pending

    if _state_is_scheduled_task_run(state) or _turn_has_artifact_delivery_contract(state):
        return None
    request = str(state.get("user_message") or "").strip()

    def text_of(message):
        content = message.get("content")
        if isinstance(content, str):
            return content
        return "\n".join(str(block.get("text") or "") for block in content or ()
                         if isinstance(block, Mapping) and block.get("type") == "text")

    messages = state.get("messages") or ()
    asked = next((position for position in range(len(messages) - 1, -1, -1) if messages[position].get("role") == "user"
                  and request and request in text_of(messages[position])), None)
    if asked is None:
        return None  # Without its place, an answer to an earlier question could pass for this one.
    for message in reversed(messages[asked + 1:]):
        text = text_of(message).strip()
        if message.get("role") != "assistant" or not text or any(
                isinstance(block, Mapping) and block.get("type") == "tool_use"
                for block in message["content"] if not isinstance(message["content"], str)):
            continue
        workflow = state.get("workflow_checkpoint")
        # The answer names missing facts itself. An open change must never pass as done.
        left = [" ".join(redact_text(row["description"]).split())[:240]
                for row in (pending(workflow.outcomes) if workflow is not None else {}).values()
                if row["kind"] not in RESEARCH_ANSWER_OUTCOME_KINDS]
        return "\n".join((text, "", "**Not done yet**", *(f"- {item}" for item in left))) if left else text
    return None
