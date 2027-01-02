"""LangGraph routing for concurrent chat turns across platforms."""

from __future__ import annotations

import asyncio
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from enum import Enum
from functools import lru_cache
import json
import logging
import os
import re
import threading
import time
from typing import Literal, TypedDict
from uuid import uuid4
from weakref import WeakSet, WeakValueDictionary

from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel, ConfigDict, Field, model_validator

from nullion.model_json import parse_model_json, structured_tool_payload
from .conversation_runtime import ConversationTurnDisposition
from .turn_relationship_evidence import has_structured_turn_relationship_evidence


logger = logging.getLogger(__name__)
REQUEST_ALREADY_ACTS = "running_request_already_acts"
JOINS_RUNNING_REQUEST = "joins_running_request"
# The check says that a message goes on with a running request. A picked number or a quoted reply says something else.
_GOES_ON_WITH_RUNNING = frozenset({"model_structured_follow_up", "newest_running_request"})


def _dispatch_slow_log_threshold_ms() -> float:
    try:
        return float(os.environ.get("NULLION_TURN_DISPATCH_SLOW_LOG_MS", "500"))
    except ValueError:
        return 500.0


class TurnDispatchPolicy(str, Enum):
    PARALLEL = "parallel"
    WAIT_FOR_ACTIVE = "wait_for_active"


@dataclass(frozen=True, slots=True)
class TurnDispatchDecision:
    policy: TurnDispatchPolicy
    dependency_turn_ids: tuple[str, ...] = ()
    disposition: ConversationTurnDisposition = ConversationTurnDisposition.INDEPENDENT
    reason: str = "default_independent"
    target_active_turn_index: int | None = None
    work_ack_recommended: bool = False
    clarification_targets: tuple[tuple[str, str], ...] = ()
    clarification_effect: ConversationTurnDisposition = ConversationTurnDisposition.CONTINUE
    resolved_message: str | None = None
    # The model chose "continue" without naming the request. Only a caller
    # that has checked the finished request may use this instead of asking.
    unnamed_continuation: bool = False
    # What the model itself answered when the target stayed open. No effect means it named none.
    model_effect: str | None = None
    model_confidence: float | None = None
    # What this decision itself cost. The request it admits counts it as its own.
    performance: object | None = field(default=None, compare=False, repr=False)
    # When the person sent the message. It can wait behind another one, so its turn may begin much later.
    came_at: datetime | None = field(default=None, compare=False)
    # A forwarded message holds the words of someone else, so its number answers no question.
    forwarded: bool = field(default=False, compare=False)

    @property
    def should_wait(self) -> bool:
        return self.policy is TurnDispatchPolicy.WAIT_FOR_ACTIVE and bool(self.dependency_turn_ids)

    @property
    def written_before_the_answer(self) -> bool:
        """Whether this message goes on with a request whose answer the person had not seen when they wrote it."""
        return (self.should_wait and self.disposition is ConversationTurnDisposition.CONTINUE
                and self.reason in _GOES_ON_WITH_RUNNING | {REQUEST_ALREADY_ACTS})


@dataclass(frozen=True, slots=True)
class _StructuredTurnDisposition:
    disposition: ConversationTurnDisposition
    reason: str
    target_active_turn_index: int | None = None
    target_is_explicit: bool = False
    needs_clarification: bool = False
    unnamed_continuation: bool = False
    clarification_effect: ConversationTurnDisposition = ConversationTurnDisposition.CONTINUE
    plausible_target_indexes: tuple[int, ...] | None = None
    model_effect: str | None = None
    model_confidence: float | None = None


class SelectTurnRelationship(BaseModel):
    """Record the relationship between the current request and earlier work."""

    model_config = ConfigDict(extra="forbid", strict=True)
    relationship: Literal["follow_up", "separate", "ambiguous"]
    effect: Literal["continue", "revise", "interrupt", "background_follow_up"] | None = None
    confidence: float = Field(ge=0, le=1)
    target_index: int | None = None
    target_is_explicit: bool = False
    background_reference: str | None = None
    plausible_target_indexes: list[int] | None = None

    @model_validator(mode="before")
    @classmethod
    def _omit_repeated_separate_effect(cls, data: object) -> object:
        """A separate request has no action on an earlier turn."""
        if (
            isinstance(data, dict)
            and data.get("relationship") == data.get("effect") == "separate"
            and data.get("target_index") is None
            and data.get("target_is_explicit", False) is False
            and data.get("background_reference") is None
            and data.get("plausible_target_indexes") in (None, [])
        ):
            return {**data, "effect": None}
        return data


def _quotes(reference, text, *, exact):
    """Whether these words stand in the message. A copy may have a typo corrected, if the message names its target."""
    reference, text = reference.strip().casefold(), text.casefold()
    if not reference or reference in text:
        return bool(reference)
    if exact or not set(re.findall(r"\d+", reference)) <= set(re.findall(r"\d+", text)):
        return False
    from difflib import SequenceMatcher

    match = SequenceMatcher(None, reference, text, autojunk=False).find_longest_match()
    start = max(0, match.b - match.a)
    return SequenceMatcher(None, reference, text[start:start + len(reference)], autojunk=False).ratio() >= 0.8


@lru_cache(maxsize=1)
def _turn_relationship_tool():
    from langchain_core.utils.function_calling import convert_to_openai_tool

    definition = convert_to_openai_tool(SelectTurnRelationship)["function"]
    return {"name": definition["name"], "description": definition["description"],
            "input_schema": definition["parameters"]}


class _TurnDispatchState(TypedDict, total=False):
    text: str
    active_turn_ids: tuple[str, ...]
    active_turn_texts: tuple[str, ...]
    active_turn_followup_evidence: bool
    incoming_followup_evidence: bool
    model_client: object | None
    disposition: ConversationTurnDisposition
    disposition_reason: str
    target_active_turn_index: int | None
    needs_clarification: bool
    unnamed_continuation: bool
    clarification_effect: ConversationTurnDisposition
    target_context_selected: bool
    decision: TurnDispatchDecision
    candidate_contexts: tuple[dict, ...]
    open_question: dict[str, str] | None
    elsewhere: dict[str, object] | None
    plausible_target_indexes: tuple[int, ...] | None
    model_effect: str | None
    model_confidence: float | None


def _normalize_node(state: _TurnDispatchState) -> dict[str, object]:
    active_turn_ids = tuple(str(turn_id) for turn_id in state.get("active_turn_ids", ()) if str(turn_id).strip())
    raw_active_turn_texts = tuple(str(text) for text in state.get("active_turn_texts", ()))
    if len(raw_active_turn_texts) < len(active_turn_ids):
        raw_active_turn_texts = raw_active_turn_texts + ("",) * (len(active_turn_ids) - len(raw_active_turn_texts))
    active_turn_texts = raw_active_turn_texts[: len(active_turn_ids)]
    active_turn_structured_evidence = any(
        has_structured_turn_relationship_evidence(text) for text in active_turn_texts
    )
    return {
        "active_turn_ids": active_turn_ids,
        "active_turn_texts": active_turn_texts,
        "incoming_followup_evidence": bool(state.get("active_turn_followup_evidence", True)),
        "active_turn_followup_evidence": bool(state.get("active_turn_followup_evidence", True))
        or active_turn_structured_evidence,
    }


def _text_from_model_response(response: object) -> str:
    if not isinstance(response, dict):
        return ""
    parts: list[str] = []
    for block in response.get("content") or []:
        if isinstance(block, dict) and block.get("type") == "text":
            parts.append(str(block.get("text") or ""))
    return "".join(parts).strip()


def _trim_active_request_text(text: str, *, limit: int = 700) -> str:
    compact = " ".join(str(text or "").split())
    if len(compact) <= limit:
        return compact
    return compact[: limit - 1].rstrip() + "..."


def _model_turn_disposition(
    *,
    model_client: object | None,
    current_text: str,
    active_turn_texts: tuple[str, ...],
    active_turn_followup_evidence: bool,
    incoming_followup_evidence: bool = True,
    target_context_selected: bool = False,
    candidate_contexts: tuple[dict, ...] = (),
    open_question: dict[str, str] | None = None,
    elsewhere: dict[str, object] | None = None,
) -> _StructuredTurnDisposition | None:
    if model_client is None or not active_turn_texts:
        return None
    create = getattr(model_client, "create", None)
    if not callable(create):
        return None
    active_payload = [
        {**(candidate_contexts[index] if index < len(candidate_contexts) else {}),
         "index": index, "user_request": _trim_active_request_text(text)}
        for index, text in enumerate(active_turn_texts)
    ]
    system = (
        "Classify whether the current user message should link to one active or recent request "
        "or run as a separate request. Call SelectTurnRelationship with keys relationship, effect, confidence, "
        "target_index, target_is_explicit, background_reference, and plausible_target_indexes. "
        "relationship must be one of: follow_up, separate, ambiguous. "
        "For an independent request send only relationship=separate and confidence, and omit every other field. "
        "Use different values for relationship and effect. For linked work set relationship=follow_up with the index of exactly "
        "one active_requests item in target_index. Put the action only in effect: continue, revise, interrupt, "
        "or background_follow_up. For example, changing a specific request uses relationship=follow_up and effect=revise. "
        "target_is_explicit must be true only when the current_message itself semantically identifies, "
        "modifies, or requests work on a specific active_requests item. Set target_is_explicit false for "
        "generic agreement, acknowledgement, permission, or continuation messages that could refer to "
        "an earlier completed turn instead of the active request. "
        "Use ambiguous when the message refers to prior work but does not identify which request it means. "
        "For ambiguous, plausible_target_indexes must list only candidates the requested work can meaningfully "
        "apply to, based on their last reply and tool evidence. Do not list every recent conversation. "
        "For ambiguous, name the effect as well if the message shows it, because the user only picks the request: interrupt "
        "for a wish to stop, revise for a value that takes the place of an earlier one, background_follow_up for one "
        "wanted in addition. "
        "A request can identify its target semantically through a result or page from that conversation, "
        "without repeating the original request title. A greeting with no page is not a page-work candidate. "
        "The presence of a URL, file, or running task in the candidates does not identify the user's target. "
        "Even one running candidate is not enough to resolve an unanchored, vague reference: it may refer "
        "to a recently completed request. Never guess a target for a revision or cancellation. "
        "An active request lists the files sent with it. One marked sent_without_words has no wish of its own yet, so a "
        "message that asks about those files or says what to do with them is its wish: follow_up with effect=revise and "
        "target_is_explicit=true. "
        "Use continue when the active request should still produce its own result, revise when the current "
        "message changes the active request's requested output or parameters, and interrupt when the active "
        "request should be replaced. Use background_follow_up for a new result that uses the earlier request or "
        "answer as reference. The new result has its own goal and should not carry over unfinished requirements. "
        "An additional result about it that leaves the active request's own output as it was is background_follow_up too. "
        "Use revise only when that output itself must come out differently, because revise stops the running work. "
        "For background_follow_up, copy the exact words in current_message "
        "that depend on the earlier result into background_reference. Shared topic, location or tool use alone "
        "does not establish dependence. When the current request makes sense on its own and does not use the "
        "earlier work, choose separate and omit background_reference. "
        "For example, asking for alternatives after checking one option is a new result; answering what the last reply "
        "asked is continuation. "
        "A question about earlier work, its progress or a pending approval asks for a new answer: use "
        "background_follow_up. Use continue only when the message asks to go on with the work itself or answers what "
        "its last reply asked. A request with is_running and no last_reply has asked nothing: it already works with its "
        "own assumption for every detail the user left open. A message that settles such a detail, or limits or corrects "
        "the request, makes its output come out differently, so that is revise, not continue. "
        "A running request with latest_message goes on from an earlier one: user_request, reply_before_it and latest_message "
        "together say what it is doing now. "
        "A message that says by itself what it wants is a request of its own (relationship=separate), also when it "
        "resembles the running one, because both run side by side, unless it takes back, corrects or limits something in "
        "the running request. "
        "People mostly write about what is still running. If a message fits a running request at least as well as a "
        "finished one, choose the running one with relationship=follow_up. If it fits a finished request better, such as "
        "a change of a text that is already there, choose that one. Use ambiguous only if neither is more likely. "
        "Use semantic understanding across languages. Do not split the current user message into multiple tasks."
    )
    earlier = any(context.get("earlier_in_chat") for context in candidate_contexts)
    if earlier:
        system += (" Items with earlier_in_chat are requests from before in this chat, newest first. They are finished "
            "unless is_running or waits_for_approval says otherwise, and minutes_ago is their age. People "
            "move between subjects, so the message can belong to any of them, not only to the first item. Compare it with "
            "every item: the request, its files and its last reply. Choose the item where what the message says or asks "
            "for makes sense, with target_is_explicit=true if it fits only there. The first item wins only if the message "
            "fits it at least as well. If it fits several equally, prefer a clearly newer one, otherwise use ambiguous. "
            "If it fits none, use separate.")
    if target_context_selected and earlier:
        system += (" The last reply asked the user something about the item with index 0. The message is follow_up of "
            "that item without an explicit name only if it is an answer to that. A message that fits another item better, "
            "or is a request of its own, does not answer it.")
    elif target_context_selected:
        system += (" This is sequential recovery within an already selected request context, not concurrent task "
            "admission. A semantic reference to that selected context can be follow_up without an explicit name.")
    if open_question:
        system += (" The assistant has just asked which request open_question.original_message belongs to. "
            "If current_message answers that, choose the request it names with target_is_explicit=true. "
            "If it is a new request instead, choose separate.")
    if elsewhere:
        system += (" newer_in_another_chat is what the same person asked last in another chat, after everything in "
            "active_requests. An answer to a last reply here, a yes, a no, a permission or a number never belongs to it. "
            "But if the message points to something without naming it and fits that better than every item, choose "
            "separate: it is no item of this chat, and the request itself finds it there.")
    user = json.dumps(
        {
            **({"open_question": open_question} if open_question else {}),
            **({"newer_in_another_chat": elsewhere} if elsewhere else {}),
            "active_requests": active_payload,
            "current_message": current_text,
            "allowed_relationships": ["follow_up", "separate", "ambiguous"],
            "allowed_effects": ["continue", "revise", "interrupt", "background_follow_up"],
            "allowed_target_indexes": [item["index"] for item in active_payload],
            "target_context_selected": target_context_selected,
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    tool = _turn_relationship_tool()
    response = create(
        messages=[{"role": "user", "content": [{"type": "text", "text": user}]}],
        tools=[tool],
        # The budget includes reasoning as well as the typed JSON decision.
        # 120 tokens can truncate an otherwise valid semantic relationship.
        max_tokens=512,
        system=system,
    )
    try:
        payload = structured_tool_payload(response, tool["name"])
        if payload is None:
            raw = _text_from_model_response(response)
            payload = parse_model_json(raw, container=dict)
            if payload is None and raw and response.get("stop_reason") == "end_turn":
                # A provider may emit a tool call as undecodable text. Retry
                # the original decision once as JSON, never execute that text.
                retry = create(
                    messages=[{"role": "user", "content": [{"type": "text", "text": user}]}],
                    tools=[],
                    max_tokens=512,
                    system=system + "\nReturn only a JSON object for the decision. No tool calls. Schema: "
                    + json.dumps(tool["input_schema"], separators=(",", ":")),
                )
                payload = json.loads(_text_from_model_response(retry))
            if isinstance(payload, dict):
                # Older text responses include a display hint, never a routing decision.
                payload.pop("work_ack_recommended", None)
        decision = SelectTurnRelationship.model_validate(payload)
        payload = decision.model_dump()
    except ValueError:
        return None
    relationship = payload["relationship"]
    clarification_effect = ConversationTurnDisposition(payload["effect"] or "continue")
    confidence = payload["confidence"]
    plausible = payload.get("plausible_target_indexes")
    if (isinstance(plausible, list) and all(type(i) is int and 0 <= i < len(active_payload) for i in plausible)):
        plausible = tuple(dict.fromkeys(plausible))
    else:
        plausible = None
    if relationship == "ambiguous" or (relationship == "follow_up" and confidence < 0.55):
        return _StructuredTurnDisposition(ConversationTurnDisposition.INDEPENDENT,
            "ambiguous_dispatch_target", needs_clarification=True, clarification_effect=clarification_effect,
            unnamed_continuation=confidence >= 0.55 and payload["effect"] == "continue",
            plausible_target_indexes=plausible, model_effect=payload["effect"], model_confidence=confidence)
    if confidence < 0.55:
        return None
    explicit_field = payload.get("target_is_explicit")
    target_is_explicit = explicit_field is True
    if relationship == "follow_up":
        # Echoing the entire new request supplies no independent background anchor.
        # Never reinterpret an edit, cancellation or an explicitly selected context.
        if (
            payload.get("effect") == "background_follow_up"
            and not target_is_explicit
            and not target_context_selected
            and "target_is_explicit" in decision.model_fields_set
            and decision.target_index in range(len(active_payload))
            and decision.plausible_target_indexes in (None, [])
            and not incoming_followup_evidence
            and not has_structured_turn_relationship_evidence(current_text)
            and payload.get("background_reference") == current_text
        ):
            return _StructuredTurnDisposition(
                ConversationTurnDisposition.INDEPENDENT, "model_structured_unanchored_background_request"
            )
        # An active request is itself typed runtime evidence. A validated
        # semantic target can link ordinary follow-ups without requiring a
        # URL, filename, or attachment in either message. Ambiguous assent
        # still needs a stronger runtime anchor.
        # A selected context is the first item. An older request must be named, or it could be changed by mistake.
        if not target_is_explicit and not (target_context_selected and active_turn_followup_evidence
                                           and payload.get("target_index") in {None, 0}):
            # The target is a guess, so whatever else the check found plausible still counts.
            named = payload.get("target_index")
            named = (named,) if named in range(len(active_payload)) else ()
            return _StructuredTurnDisposition(ConversationTurnDisposition.INDEPENDENT,
                "ambiguous_dispatch_target", needs_clarification=True, clarification_effect=clarification_effect,
                unnamed_continuation=payload["effect"] == "continue",
                plausible_target_indexes=tuple(dict.fromkeys(named + (plausible or ()))) or None,
                model_effect=payload["effect"], model_confidence=confidence)
        target_index = payload.get("target_index")
        if target_index is None and len(active_turn_texts) == 1 and active_turn_followup_evidence:
            target_index = 0
        if not isinstance(target_index, int) or isinstance(target_index, bool):
            return None
        allowed_target_indexes = {int(item["index"]) for item in active_payload}
        if target_index not in allowed_target_indexes:
            return None
        effect = str(payload.get("effect") or "continue").strip().lower()
        if effect not in {"continue", "revise", "interrupt", "background_follow_up"}:
            return None
        if effect == "revise":
            return _StructuredTurnDisposition(
                ConversationTurnDisposition.REVISE,
                "model_structured_revision",
                target_index,
                target_is_explicit,
            )
        if effect == "interrupt":
            return _StructuredTurnDisposition(
                ConversationTurnDisposition.INTERRUPT,
                "model_structured_interrupt",
                target_index,
                target_is_explicit,
            )
        if effect == "background_follow_up":
            reference = payload.get("background_reference")
            if not isinstance(reference, str) or not _quotes(reference, current_text, exact=not target_is_explicit):
                return _StructuredTurnDisposition(ConversationTurnDisposition.INDEPENDENT,
                                                   "model_structured_unanchored_background_request")
            return _StructuredTurnDisposition(
                ConversationTurnDisposition.BACKGROUND_FOLLOW_UP,
                "model_structured_background_follow_up",
                target_index,
                target_is_explicit,
            )
        return _StructuredTurnDisposition(
            ConversationTurnDisposition.CONTINUE,
            "model_structured_follow_up",
            target_index,
            target_is_explicit,
        )
    if relationship == "separate":
        return _StructuredTurnDisposition(
            ConversationTurnDisposition.INDEPENDENT,
            "model_structured_separate",
        )
    return None


def _classify_node(state: _TurnDispatchState) -> dict[str, object]:
    active_turn_ids = tuple(state.get("active_turn_ids", ()))
    model_decision = None
    if not active_turn_ids:
        disposition = ConversationTurnDisposition.INDEPENDENT
        reason = "no_active_turn"
        target_active_turn_index = None
    else:
        try:
            model_decision = _model_turn_disposition(
                model_client=state.get("model_client"),
                current_text=str(state.get("text") or ""),
                active_turn_texts=tuple(state.get("active_turn_texts", ())),
                incoming_followup_evidence=bool(state.get("incoming_followup_evidence", True)),
                active_turn_followup_evidence=bool(state.get("active_turn_followup_evidence", True)),
                target_context_selected=bool(state.get("target_context_selected", False)),
                candidate_contexts=tuple(state.get("candidate_contexts", ())),
                open_question=state.get("open_question"),
                elsewhere=state.get("elsewhere"),
            )
        except Exception:
            # The user can choose a typed target even when the optional
            # relationship provider is unavailable. Existing work stays live.
            logger.warning("Concurrent request target classification unavailable")
        if model_decision is None:
            disposition = ConversationTurnDisposition.INDEPENDENT
            reason = "no_structured_dispatch_decision"
            target_active_turn_index = None
        else:
            disposition = model_decision.disposition
            reason = model_decision.reason
            target_active_turn_index = model_decision.target_active_turn_index
    return {
        "disposition": disposition,
        "disposition_reason": reason,
        "target_active_turn_index": target_active_turn_index,
        "needs_clarification": bool(active_turn_ids and state.get("model_client") is not None
            and (model_decision is None or model_decision.needs_clarification)),
        "unnamed_continuation": bool(model_decision and model_decision.unnamed_continuation),
        "clarification_effect": model_decision.clarification_effect if model_decision else ConversationTurnDisposition.CONTINUE,
        "plausible_target_indexes": model_decision.plausible_target_indexes if model_decision else None,
        "model_effect": model_decision.model_effect if model_decision else None,
        "model_confidence": model_decision.model_confidence if model_decision else None,
    }


def _dispatch_node(state: _TurnDispatchState) -> dict[str, object]:
    active_turn_ids = tuple(state.get("active_turn_ids", ()))
    disposition = state.get("disposition") or ConversationTurnDisposition.INDEPENDENT
    reason = str(state.get("disposition_reason") or "default_independent")
    target_active_turn_index = state.get("target_active_turn_index")
    if state.get("needs_clarification"):
        plausible = state.get("plausible_target_indexes")
        targets = tuple(zip(active_turn_ids, state.get("active_turn_texts", ())))
        if plausible is not None:
            targets = tuple(targets[index] for index in plausible)
            if not targets:
                return {"decision": TurnDispatchDecision(policy=TurnDispatchPolicy.PARALLEL,
                    reason="no_plausible_dispatch_target")}
        return {"decision": TurnDispatchDecision(
            policy=TurnDispatchPolicy.PARALLEL, reason="ambiguous_dispatch_target",
            clarification_targets=targets,
            unnamed_continuation=bool(state.get("unnamed_continuation")),
            clarification_effect=state.get("clarification_effect", ConversationTurnDisposition.CONTINUE),
            model_effect=state.get("model_effect"), model_confidence=state.get("model_confidence"))}
    if active_turn_ids and disposition in {
        ConversationTurnDisposition.CONTINUE,
        ConversationTurnDisposition.REVISE,
        ConversationTurnDisposition.INTERRUPT,
        ConversationTurnDisposition.BACKGROUND_FOLLOW_UP,
    }:
        try:
            dependency_turn_id = active_turn_ids[int(target_active_turn_index)]
        except Exception:
            return {
                "decision": TurnDispatchDecision(
                    policy=TurnDispatchPolicy.PARALLEL,
                    dependency_turn_ids=(),
                    disposition=ConversationTurnDisposition.INDEPENDENT,
                    reason="invalid_structured_dispatch_target",
                )
            }
        return {
            "decision": TurnDispatchDecision(
                policy=TurnDispatchPolicy.WAIT_FOR_ACTIVE,
                dependency_turn_ids=(dependency_turn_id,),
                disposition=disposition,
                reason=reason,
                target_active_turn_index=int(target_active_turn_index),
            )
        }
    return {
        "decision": TurnDispatchDecision(
            policy=TurnDispatchPolicy.PARALLEL,
            dependency_turn_ids=(),
            disposition=disposition,
            reason=reason,
        )
    }


@lru_cache(maxsize=1)
def _compiled_turn_dispatch_graph():
    graph = StateGraph(_TurnDispatchState)
    graph.add_node("normalize", _normalize_node)
    graph.add_node("classify", _classify_node)
    graph.add_node("dispatch", _dispatch_node)
    graph.add_edge(START, "normalize")
    graph.add_edge("normalize", "classify")
    graph.add_edge("classify", "dispatch")
    graph.add_edge("dispatch", END)
    return graph.compile()


def route_turn_dispatch(text: str, *, active_turn_ids: tuple[str, ...] = ()) -> TurnDispatchDecision:
    return route_turn_dispatch_with_context(text, active_turn_ids=active_turn_ids)


def _operator_control_decision(text: object) -> TurnDispatchDecision | None:
    from nullion.operator_commands import is_operator_control_text

    if is_operator_control_text(text):
        return TurnDispatchDecision(policy=TurnDispatchPolicy.PARALLEL, reason="explicit_operator_control")
    return None


def route_turn_dispatch_with_context(
    text: str,
    *,
    active_turn_ids: tuple[str, ...] = (),
    active_turn_texts: tuple[str, ...] = (),
    active_turn_followup_evidence: bool = True,
    model_client: object | None = None,
    target_context_selected: bool = False,
    candidate_contexts: tuple[dict, ...] = (),
    open_question: dict[str, str] | None = None,
    elsewhere: dict[str, object] | None = None,
) -> TurnDispatchDecision:
    if decision := _operator_control_decision(text):
        return decision
    final_state = _compiled_turn_dispatch_graph().invoke(
        {
            "text": text,
            "active_turn_ids": tuple(active_turn_ids),
            "active_turn_texts": tuple(active_turn_texts),
            "active_turn_followup_evidence": bool(active_turn_followup_evidence),
            "model_client": model_client,
            "target_context_selected": target_context_selected,
            "candidate_contexts": candidate_contexts,
            "open_question": open_question,
            "elsewhere": elsewhere,
        },
        config={"configurable": {"thread_id": "turn-dispatch"}},
    )
    decision = final_state.get("decision")
    if isinstance(decision, TurnDispatchDecision):
        return decision
    return TurnDispatchDecision(policy=TurnDispatchPolicy.PARALLEL)


class TurnPublicationRevoked(BaseException):
    """A superseded publication is control flow, never a transport retry."""


class TurnPublicationGate:
    """Revoke obsolete generations and pause publication during overlap decisions."""

    def __init__(self, *, on_revoke=None, operator_control: bool = False) -> None:
        self._on_revoke = on_revoke
        self.operator_control = operator_control
        self._ready = asyncio.Event()
        self._ready.set()
        self._revoked = threading.Event()
        self._pending = 0
        # What the person reads where this request showed its progress, if another request took over.
        self.stopped_status = ""
        self._when_stopped = []

    def when_stopped(self, tell) -> None:
        """Call ``tell`` with the final status as soon as another request takes over."""
        self._when_stopped.append(tell)

    def hold(self) -> None:
        self._pending += 1
        self._ready.clear()

    def release(self) -> None:
        self._pending = max(0, self._pending - 1)
        if not self._pending:
            self._ready.set()

    def revoke(self, status: str = "") -> None:
        if self.revoked:
            return
        self.stopped_status = status
        self._revoked.set()
        self._ready.set()
        for tell in self._when_stopped if status else ():
            tell(status)
        if self._on_revoke is not None:
            try:
                self._on_revoke()
            except Exception:
                logger.warning("Could not persist turn publication revocation", exc_info=True)

    @property
    def revoked(self) -> bool:
        return self._revoked.is_set()

    def can_publish(self) -> bool:
        return not self.revoked and self._ready.is_set()

    def guard(self, operation, *, withdraw=None):
        async def guarded(*args, **kwargs):
            if not await self.wait():
                raise TurnPublicationRevoked()
            result = await operation(*args, **kwargs)
            if not await self.wait():
                if withdraw is not None:
                    try:
                        await withdraw(result)
                    except Exception:
                        logger.warning("Could not withdraw superseded delivery", exc_info=True)
                raise TurnPublicationRevoked()
            return result
        return guarded

    async def wait(self) -> bool:
        if self.revoked:
            return False
        await self._ready.wait()
        return not self.revoked


class RunningWork:
    """Whether a running request was stopped, has used a tool or begun its answer, and has begun to send, book or change something.

    Stopping and beginning exclude each other, so a correction never cuts an action off halfway.
    Tools ask it like a function whether the request was stopped.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._stopped = self._working = self._acting = False

    def __call__(self) -> bool:
        return self._stopped

    def begin_work(self) -> bool:
        with self._lock:
            self._working = self._working or not self._stopped
            return not self._stopped

    def begin_action(self) -> bool:
        with self._lock:
            self._acting = self._acting or not self._stopped
            return not self._stopped

    def stop(self, *, unless_acting: bool = False, unless_working: bool = False) -> bool:
        with self._lock:
            kept = unless_acting and self._acting or unless_working and (self._working or self._acting)
            self._stopped = self._stopped or not kept
            return self._stopped


@dataclass(slots=True)
class ActiveTurnRegistration:
    conversation_id: str
    turn_id: str
    decision: TurnDispatchDecision
    dependency_tasks: tuple[asyncio.Future, ...]
    is_cancelled: RunningWork
    publication_gate: TurnPublicationGate
    _tracker: "AsyncTurnDispatchTracker"
    _finished: bool = False
    finish_after_processing: bool = True

    async def __aenter__(self) -> "ActiveTurnRegistration":
        await self.wait_for_dependencies()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:  # noqa: ANN001
        if self.finish_after_processing:
            await self.finish()

    async def wait_for_dependencies(self) -> None:
        for dependency_task in self.dependency_tasks:
            try:
                # Cancelling one successor must not cancel the shared signal
                # or a predecessor which is still serving other successors.
                await asyncio.shield(dependency_task)
            except asyncio.CancelledError:
                raise
            except Exception:
                # The follow-up should still get a chance to respond with the
                # current state even if the referenced turn failed.
                pass

    async def finish(self) -> None:
        if self._finished:
            return
        self._finished = True
        await self._tracker.finish(self.conversation_id, self.turn_id)

    async def is_superseded(self) -> bool:
        await self.publication_gate.wait()
        return self.publication_gate.revoked


_TRACKERS: WeakSet[AsyncTurnDispatchTracker] = WeakSet()


def running_requests() -> int:
    """How many requests this process is answering, on every surface."""
    return sum(tracker.running() for tracker in list(_TRACKERS))


# The request that the current work belongs to. It reaches the tools, but no thread that outlives the request.
_ANSWERED_NOW: ContextVar[tuple[AsyncTurnDispatchTracker, str, str] | None] = ContextVar("answered_now", default=None)


def wait_for_this_answer(*, longest: float = 120.0):
    """Return a wait for the answer that is being written here. Work that it announces calls it in its own thread before
    it reports, so that the announcement comes first. Other requests in the same chat hold nothing up, and the wait ends
    as soon as the work was stopped."""
    answer = _ANSWERED_NOW.get()

    def wait(stopped=lambda: False) -> None:
        end = time.monotonic() + longest
        while answer is not None and time.monotonic() < end and not stopped():
            tracker, conversation, turn = answer
            if not tracker.is_answering(conversation, turn):
                return
            time.sleep(0.05)

    return wait


class AsyncTurnDispatchTracker:
    """Tracks active turns per conversation and applies dispatch dependencies."""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._admission_locks: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._publication_by_conversation: dict[str, dict[str, TurnPublicationGate]] = {}
        self._tasks_by_conversation: dict[str, dict[str, asyncio.Task]] = {}
        self._completion_by_conversation: dict[str, dict[str, asyncio.Future]] = {}
        self._done_callbacks: dict[tuple[str, str], object] = {}
        self._order_by_conversation: dict[str, list[str]] = {}
        self._text_by_conversation: dict[str, dict[str, str]] = {}
        self._files_by_conversation: dict[str, dict[str, dict[str, object]]] = {}
        self._superseded_by_conversation: dict[str, set[str]] = {}
        # Which running request took over from a stopped one.
        self._successor_by_conversation: dict[str, dict[str, str]] = {}
        self._work_by_conversation: dict[str, dict[str, RunningWork]] = {}
        _TRACKERS.add(self)

    def running(self) -> int:
        """How many requests are being answered. A command such as /update itself doesn't count, and neither does a
        request whose event loop has closed: nothing works on it any more."""
        def answered(conversation, turn):
            completion = self._completion_by_conversation.get(conversation, {}).get(turn)
            return completion is not None and not completion.get_loop().is_closed()

        return sum(not gate.operator_control and not gate.revoked and answered(conversation, turn)
                   for conversation, gates in list(self._publication_by_conversation.items())
                   for turn, gate in list(gates.items()))

    async def register(
        self,
        conversation_id: object,
        text: object,
        *,
        turn_id: object | None = None,
        task: asyncio.Task | None = None,
        model_client: object | None = None,
        reply_context: dict[str, object] | None = None,
        active_turn_followup_evidence: bool = False,
        finish_after_processing: bool = True,
        runtime_store=None,
        attachments: object = (),
        sent_without_words: bool = False,
        edited_turn_id: str | None = None,
        sent_at: datetime | None = None,
        forwarded: bool = False,
    ) -> ActiveTurnRegistration:
        came_at = sent_at if isinstance(sent_at, datetime) and sent_at.tzinfo else datetime.now(timezone.utc)
        if decision := _operator_control_decision(text):
            return await self._register(conversation_id, text, turn_id=turn_id, task=task,
                finish_after_processing=finish_after_processing, runtime_store=runtime_store,
                control_decision=decision)
        conversation_key = _normalize_key(conversation_id, fallback="conversation:default")
        # Serialise only overlapping admission decisions for this conversation.
        # Waiting successors then observe the revision that preceded them.
        admission = self._admission_locks.setdefault(conversation_key, asyncio.Lock())
        async with admission:
            async with self._lock:
                held = tuple(gate for gate in self._publication_by_conversation.get(conversation_key, {}).values()
                             if not gate.operator_control)
                for gate in held:
                    gate.hold()
            from nullion.turn_performance import measure_turn_performance

            try:
                with measure_turn_performance() as measurement:
                    registration = await self._register(conversation_id, text, turn_id=turn_id, task=task,
                        model_client=model_client, reply_context=reply_context,
                        active_turn_followup_evidence=active_turn_followup_evidence,
                        finish_after_processing=finish_after_processing, runtime_store=runtime_store,
                        attachments=attachments, sent_without_words=sent_without_words,
                        edited_turn_id=edited_turn_id)
                registration.decision = replace(registration.decision, came_at=came_at, forwarded=forwarded,
                                                **({"performance": measurement} if measurement.calls else {}))
                return registration
            finally:
                for gate in held:
                    gate.release()

    async def _register(
        self,
        conversation_id: object,
        text: object,
        *,
        turn_id: object | None = None,
        task: asyncio.Task | None = None,
        model_client: object | None = None,
        reply_context: dict[str, object] | None = None,
        active_turn_followup_evidence: bool = False,
        finish_after_processing: bool = True,
        runtime_store=None,
        attachments: object = (),
        sent_without_words: bool = False,
        edited_turn_id: str | None = None,
        control_decision: TurnDispatchDecision | None = None,
    ) -> ActiveTurnRegistration:
        conversation_key = _normalize_key(conversation_id, fallback="conversation:default")
        turn_key = _normalize_key(turn_id, fallback=f"turn-{uuid4().hex[:12]}")
        current_task = task or asyncio.current_task()
        if current_task is None:
            raise RuntimeError("register must be called from within an asyncio task")
        async with self._lock:
            gates = self._publication_by_conversation.get(conversation_key, {})
            active_order = [turn for turn in self._order_by_conversation.get(conversation_key, ())
                            if (gate := gates.get(turn)) is not None and not gate.operator_control]
            active_texts_by_id = dict(self._text_by_conversation.get(conversation_key, {}))
            files_by_id = dict(self._files_by_conversation.get(conversation_key, {}))
            # A stopped request takes a moment to end. The one that took over counts in its place, so both are one request.
            replaced = dict(self._successor_by_conversation.get(conversation_key, {})) if edited_turn_id is None else {}
            stopped_turns = set(self._superseded_by_conversation.get(conversation_key, ()))
        active_turn_ids = tuple(active_order)
        active_turn_texts = tuple(active_texts_by_id.get(active_turn_id, "") for active_turn_id in active_order)
        dispatch_started_at = time.perf_counter()
        from .request_progress import joined_request_status, replaced_request_status
        from .turn_dispatch_choices import (dispatch_candidates, dispatch_candidate_contexts, edited_request_decision,
            open_dispatch_question, record_dispatch_choice, selected_conversation_option, selected_dispatch_choice,
            settled_without_asking, sent_files)
        files = sent_files(attachments, without_words=sent_without_words)
        question = None
        from .table_delivery import is_table_choice

        choice = control_decision
        if choice is None and not reply_context and is_table_choice(runtime_store, conversation_key, text):
            choice = TurnDispatchDecision(policy=TurnDispatchPolicy.PARALLEL, reason="table_format_choice")
        choice = choice or selected_dispatch_choice(runtime_store, conversation_key, text, reply_context)
        if choice is not None:
            decision = choice
        elif (edited := edited_request_decision(runtime_store, conversation_key, edited_turn_id)) is not None:
            decision = edited
        elif reply_context:
            decision = TurnDispatchDecision(
                policy=TurnDispatchPolicy.PARALLEL,
                dependency_turn_ids=(),
                disposition=ConversationTurnDisposition.INDEPENDENT,
                reason="explicit_reply_context",
            )
        elif (option := selected_conversation_option(runtime_store, conversation_key, text)) is not None:
            decision = option
        elif (question := open_dispatch_question(runtime_store, conversation_key)) is not None or active_turn_ids:
            candidate_ids, candidate_texts = dispatch_candidates(
                runtime_store, conversation_key, active_turn_ids, active_turn_texts, question=question)
            contexts = dispatch_candidate_contexts(runtime_store, conversation_key, candidate_ids, active_turn_ids)
            decision = await asyncio.to_thread(
                route_turn_dispatch_with_context,
                str(text or ""),
                active_turn_ids=candidate_ids,
                active_turn_texts=candidate_texts,
                active_turn_followup_evidence=active_turn_followup_evidence,
                model_client=model_client,
                candidate_contexts=tuple({**context, **files_by_id.get(identity, {})}
                                         for identity, context in zip(candidate_ids, contexts)),
                # An edit replaces the message the question was about, so it answers nothing.
                open_question=question.for_model() if question and question.turn_id != edited_turn_id else None,
            )
            if decision.clarification_targets and replaced:
                labels = dict(decision.clarification_targets)
                decision = replace(decision, clarification_targets=tuple(
                    (identity, labels.get(identity) or next((labels[old] for old in labels if replaced.get(old) == identity), ""))
                    for identity in dict.fromkeys(replaced.get(old, old) for old in labels)))
            decision = settled_without_asking(runtime_store, conversation_key, decision, str(text or ""),
                active_ids=tuple(turn for turn in active_turn_ids if turn not in stopped_turns), files_by_id=files_by_id, files=files, question=question,
                edited=bool(edited_turn_id), labels=zip(candidate_ids, candidate_texts))
        else:
            # Keep the no-active-turn path synchronous. It is cheap and avoids
            # yielding before the first turn is registered, which would make a
            # concurrent follow-up miss the active turn it should observe.
            decision = route_turn_dispatch_with_context(
                str(text or ""),
                active_turn_ids=active_turn_ids,
                active_turn_texts=active_turn_texts,
                model_client=model_client,
            )
        if decision.reason in {"ambiguous_dispatch_target", "dispatch_target_unavailable"}:
            record_dispatch_choice(runtime_store, conversation_key, turn_key,
                decision.resolved_message or str(text or ""), decision, beside=active_turn_ids)
        if edited_turn_id is None and (successors := self._successor_by_conversation.get(conversation_key)):
            # A message for a stopped request belongs to the one that took over.
            decision = replace(decision, dependency_turn_ids=tuple(dict.fromkeys(
                successors.get(identity, identity) for identity in decision.dependency_turn_ids)))
        if decision.dependency_turn_ids and not set(decision.dependency_turn_ids).intersection(active_turn_ids):
            decision = replace(decision, policy=TurnDispatchPolicy.PARALLEL)
        dispatch_ms = (time.perf_counter() - dispatch_started_at) * 1000
        # This is intentionally keyed by ids/counts rather than message text so
        # production latency triage can find wasted relationship preflights
        # without leaking prompts into infrastructure logs.
        if active_order or dispatch_ms >= _dispatch_slow_log_threshold_ms():
            logger.info(
                "turn dispatch timing conversation_id=%s turn_id=%s active_turns=%s dependencies=%s policy=%s disposition=%s reason=%s total_ms=%.1f",
                conversation_key,
                turn_key,
                len(active_order),
                len(decision.dependency_turn_ids),
                decision.policy.value,
                decision.disposition.value,
                decision.reason,
                dispatch_ms,
            )
        async with self._lock:
            active_order = list(self._order_by_conversation.get(conversation_key, []))
            active_tasks = self._tasks_by_conversation.setdefault(conversation_key, {})
            dependency_tasks = tuple(
                self._completion_by_conversation[conversation_key][dependency_turn_id]
                for dependency_turn_id in decision.dependency_turn_ids
                if dependency_turn_id in active_tasks and active_tasks[dependency_turn_id] is not current_task
            )
            joins = self._joins(conversation_key, decision, active_tasks, current_task, runtime_store)
            if joins:
                decision = replace(decision, disposition=ConversationTurnDisposition.REVISE, reason=JOINS_RUNNING_REQUEST)
            replaces = decision.disposition in {
                ConversationTurnDisposition.REVISE,
                ConversationTurnDisposition.INTERRUPT,
            }
            if replaces:
                running_work = self._work_by_conversation.get(conversation_key, {})
                stopped = [running_work[identity].stop(
                    unless_acting=decision.disposition is ConversationTurnDisposition.REVISE)
                    for identity in decision.dependency_turn_ids
                    if identity in running_work and active_tasks.get(identity) is not current_task]
                if not all(stopped):
                    # It already sends, books or changes something. It ends and says so, and the change comes after it.
                    replaces = False
                    decision = replace(decision, disposition=ConversationTurnDisposition.CONTINUE,
                                       reason=REQUEST_ALREADY_ACTS)
            if replaces:
                superseded_turns = self._superseded_by_conversation.setdefault(conversation_key, set())
                superseded_turns.update(
                    dependency_turn_id
                    for dependency_turn_id in decision.dependency_turn_ids
                    if dependency_turn_id in active_tasks and active_tasks[dependency_turn_id] is not current_task
                )
                for dependency_turn_id in decision.dependency_turn_ids:
                    if dependency_turn_id not in active_tasks or active_tasks[dependency_turn_id] is current_task:
                        continue
                    gate = self._publication_by_conversation.get(conversation_key, {}).get(dependency_turn_id)
                    successors = self._successor_by_conversation.setdefault(conversation_key, {})
                    for earlier in [key for key, value in successors.items() if value == dependency_turn_id]:
                        successors[earlier] = turn_key
                    successors[dependency_turn_id] = turn_key
                    if gate is not None:
                        status = joined_request_status if joins else replaced_request_status
                        gate.revoke(status(decision.resolved_message or str(text or "")))
            work = RunningWork()
            def record_revocation():
                if runtime_store is not None:
                    runtime_store.add_conversation_event({
                        "event_type": "conversation.reply_superseded", "conversation_id": conversation_key,
                        "turn_id": turn_key, "created_at": datetime.now(timezone.utc).isoformat(),
                    })
            publication_gate = TurnPublicationGate(on_revoke=record_revocation, operator_control=control_decision is not None)
            self._publication_by_conversation.setdefault(conversation_key, {})[turn_key] = publication_gate
            active_tasks[turn_key] = current_task
            self._completion_by_conversation.setdefault(conversation_key, {})[turn_key] = asyncio.get_running_loop().create_future()
            # Retire orphan registrations even if an adapter exits before its
            # normal finally block. Identity is unique for this registration.
            def completed(_task):
                if not _task.get_loop().is_closed():
                    _task.get_loop().create_task(self.finish(conversation_key, turn_key))
            current_task.add_done_callback(completed)
            self._done_callbacks[(conversation_key, turn_key)] = completed
            self._order_by_conversation.setdefault(conversation_key, []).append(turn_key)
            self._text_by_conversation.setdefault(conversation_key, {})[turn_key] = str(text or "")
            # A message linked to a running file message works on the same files.
            inherited = next((files_by_id[identity].get("attachments") for identity in decision.dependency_turn_ids
                              if identity in files_by_id), None)
            if files or inherited:
                self._files_by_conversation.setdefault(conversation_key, {})[turn_key] = files or {"attachments": inherited}
            self._work_by_conversation.setdefault(conversation_key, {})[turn_key] = work
        _ANSWERED_NOW.set((self, conversation_key, turn_key))
        return ActiveTurnRegistration(
            conversation_id=conversation_key,
            turn_id=turn_key,
            decision=decision,
            dependency_tasks=dependency_tasks,
            is_cancelled=work,
            publication_gate=publication_gate,
            _tracker=self,
            finish_after_processing=finish_after_processing,
        )

    def _joins(self, conversation_key, decision, active_tasks, current_task, runtime_store) -> bool:
        """Stop a request that has only just begun, so that one request answers its message and this one together.

        Nothing is lost by that: it has used no tool and begun no answer, and its words are saved. A request that
        still waits for another one is not saved yet, so this message waits for it like any other.
        """
        if (decision.disposition is not ConversationTurnDisposition.CONTINUE or not decision.should_wait
                or decision.reason not in _GOES_ON_WITH_RUNNING or len(decision.dependency_turn_ids) != 1):
            return False
        target, = decision.dependency_turn_ids
        work = self._work_by_conversation.get(conversation_key, {}).get(target)
        saved = getattr(runtime_store, "get_conversation_turn", None)
        return (work is not None and not work()
                and active_tasks.get(target) not in (None, current_task)
                and callable(saved) and saved(target) is not None and work.stop(unless_working=True))

    async def finish(self, conversation_id: object, turn_id: object) -> None:
        conversation_key = _normalize_key(conversation_id, fallback="conversation:default")
        turn_key = _normalize_key(turn_id, fallback="")
        async with self._lock:
            self._forget_files(conversation_key, turn_key)
            self._forget_successor(conversation_key, turn_key)
            completions = self._completion_by_conversation.get(conversation_key)
            if completions is not None:
                completed = completions.pop(turn_key, None)
                if completed is not None and not completed.done():
                    completed.set_result(None)
                if not completions:
                    self._completion_by_conversation.pop(conversation_key, None)
            publications = self._publication_by_conversation.get(conversation_key)
            if publications is not None:
                publications.pop(turn_key, None)
                if not publications:
                    self._publication_by_conversation.pop(conversation_key, None)
            active_tasks = self._tasks_by_conversation.get(conversation_key)
            if active_tasks is not None:
                task = active_tasks.pop(turn_key, None)
                callback = self._done_callbacks.pop((conversation_key, turn_key), None)
                if task is not None and callback is not None:
                    task.remove_done_callback(callback)
                if not active_tasks:
                    self._tasks_by_conversation.pop(conversation_key, None)
                    self._text_by_conversation.pop(conversation_key, None)
            active_texts = self._text_by_conversation.get(conversation_key)
            if active_texts is not None:
                active_texts.pop(turn_key, None)
                if not active_texts:
                    self._text_by_conversation.pop(conversation_key, None)
            active_order = self._order_by_conversation.get(conversation_key)
            if active_order is not None:
                try:
                    active_order.remove(turn_key)
                except ValueError:
                    pass
                if not active_order:
                    self._order_by_conversation.pop(conversation_key, None)
            running_work = self._work_by_conversation.get(conversation_key)
            if running_work is not None:
                running_work.pop(turn_key, None)
                if not running_work:
                    self._work_by_conversation.pop(conversation_key, None)
            superseded_turns = self._superseded_by_conversation.get(conversation_key)
            if superseded_turns is not None:
                superseded_turns.discard(turn_key)
                if not superseded_turns:
                    self._superseded_by_conversation.pop(conversation_key, None)

    def _forget_successor(self, conversation_key: str, turn_key: str) -> None:
        successors = self._successor_by_conversation.get(conversation_key, {})
        for earlier in [key for key, value in successors.items() if value == turn_key]:
            del successors[earlier]
        if not successors:
            self._successor_by_conversation.pop(conversation_key, None)

    def _forget_files(self, conversation_key: str, turn_key: str) -> None:
        files = self._files_by_conversation.get(conversation_key)
        if files is not None:
            files.pop(turn_key, None)
            if not files:
                self._files_by_conversation.pop(conversation_key, None)

    async def is_superseded(self, conversation_id: object, turn_id: object) -> bool:
        conversation_key = _normalize_key(conversation_id, fallback="conversation:default")
        turn_key = _normalize_key(turn_id, fallback="")
        async with self._lock:
            return turn_key in self._superseded_by_conversation.get(conversation_key, set())

    def active_turns(self, conversation_id: object) -> tuple[str, ...]:
        """The same as `active_turn_ids`, for a reader outside the event loop."""
        return tuple(self._order_by_conversation.get(_normalize_key(conversation_id, fallback="conversation:default"), ()))

    def is_answering(self, conversation_id: object, turn_id: str) -> bool:
        """Whether this request still has to be answered. Once its event loop has closed, nobody does that any more."""
        key = _normalize_key(conversation_id, fallback="conversation:default")
        task = self._tasks_by_conversation.get(key, {}).get(turn_id)
        return turn_id in self._order_by_conversation.get(key, ()) and not (task is not None and task.get_loop().is_closed())

    async def active_turn_ids(self, conversation_id: object) -> tuple[str, ...]:
        conversation_key = _normalize_key(conversation_id, fallback="conversation:default")
        async with self._lock:
            return tuple(self._order_by_conversation.get(conversation_key, ()))

    async def cancel_conversation(self, conversation_id: object) -> tuple[str, ...]:
        conversation_key = _normalize_key(conversation_id, fallback="conversation:default")
        current_task = asyncio.current_task()
        tasks_to_cancel: list[tuple[str, asyncio.Task]] = []
        async with self._lock:
            active_tasks = self._tasks_by_conversation.get(conversation_key)
            if not active_tasks:
                return ()
            for turn_key, task in list(active_tasks.items()):
                if task is current_task or task.done():
                    continue
                tasks_to_cancel.append((turn_key, task))
            if not tasks_to_cancel:
                return ()
            cancelled_turn_ids = tuple(turn_key for turn_key, _task in tasks_to_cancel)
            superseded_turns = self._superseded_by_conversation.setdefault(conversation_key, set())
            superseded_turns.update(cancelled_turn_ids)
            active_texts = self._text_by_conversation.get(conversation_key)
            active_order = self._order_by_conversation.get(conversation_key)
            running_work = self._work_by_conversation.get(conversation_key)
            publications = self._publication_by_conversation.get(conversation_key, {})
            for turn_key, _task in tasks_to_cancel:
                self._forget_files(conversation_key, turn_key)
                self._forget_successor(conversation_key, turn_key)
                completed = self._completion_by_conversation.get(conversation_key, {}).get(turn_key)
                if completed is not None and not completed.done():
                    completed.set_result(None)
                gate = publications.pop(turn_key, None)
                if gate is not None:
                    gate.revoke()
                if running_work is not None:
                    running = running_work.pop(turn_key, None)
                    if running is not None:
                        running.stop()
                active_tasks.pop(turn_key, None)
                callback = self._done_callbacks.pop((conversation_key, turn_key), None)
                if callback is not None:
                    _task.remove_done_callback(callback)
                completions = self._completion_by_conversation.get(conversation_key)
                if completions is not None:
                    completions.pop(turn_key, None)
                    if not completions:
                        self._completion_by_conversation.pop(conversation_key, None)
                if active_texts is not None:
                    active_texts.pop(turn_key, None)
                if active_order is not None:
                    try:
                        active_order.remove(turn_key)
                    except ValueError:
                        pass
            if not active_tasks:
                self._tasks_by_conversation.pop(conversation_key, None)
            if active_texts is not None and not active_texts:
                self._text_by_conversation.pop(conversation_key, None)
            if active_order is not None and not active_order:
                self._order_by_conversation.pop(conversation_key, None)
            if running_work is not None and not running_work:
                self._work_by_conversation.pop(conversation_key, None)
        for _turn_key, task in tasks_to_cancel:
            task.cancel()
        return tuple(turn_key for turn_key, _task in tasks_to_cancel)


def _normalize_key(value: object, *, fallback: str) -> str:
    text = str(value or "").strip()
    return text or fallback


GLOBAL_TURN_DISPATCH_TRACKER = AsyncTurnDispatchTracker()


__all__ = [
    "ActiveTurnRegistration",
    "AsyncTurnDispatchTracker",
    "GLOBAL_TURN_DISPATCH_TRACKER",
    "TurnDispatchDecision",
    "TurnDispatchPolicy",
    "TurnPublicationGate",
    "route_turn_dispatch",
    "route_turn_dispatch_with_context",
]
