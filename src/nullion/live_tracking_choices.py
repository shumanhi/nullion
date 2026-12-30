"""Numeric replies resolve only durable, delivered tracker choices: whether to continue, and what may go in the cart.

No intent classification or model call is needed for an explicit numbered UI
selection. All other turns keep their existing route.
"""

from nullion import tracker_order
from nullion.cron_changes import recorded_from
from nullion.live_tracking import ContinuationWindowEnded, interval_text, local_time, public_tracker
from nullion.sqlite_connections import is_storage_busy
from nullion.tools import ToolResult, _action_receipt


def _choose_tracker_reply(choices, option, *, anchor_turn_id=None):
    def action(row):
        if row.get("choice_kind") == "matched":
            return {1: "continue for new data until its deadline", 2: "keep it stopped"}.get(option, "choose from its match alert")
        return {1: "continue for 1 more hour", 2: "continue for 2 more hours",
                3: "continue for 4 more hours", 4: "keep it stopped"}.get(option, "choose from its expiry alert")
    summary = ("More than one tracker has a pending choice. Which tracker should use your previous choice "
               f"(option {option})? Reply with its number:\n" +
               "\n".join(f"{index}. {row['name']} — {action(row)}; deadline {local_time(row['expires_at'])}."
                         for index, row in enumerate(choices, 1)))
    return summary, ToolResult("expiry-target-choice", "resume_live_tracker", "failed", {
        "reason": "live_tracker_choice_ambiguous", "selected_option": option,
        "tracker_choices": choices,
        **({"anchor_turn_id": anchor_turn_id} if isinstance(anchor_turn_id, str) else {}),
    }, summary)


def _pending_tracker_choices(store, history, principal_id, conversation_id):
    from nullion.connections import workspace_id_for_principal
    from nullion.live_tracking import timestamp, utcnow
    pending = {}
    for message in reversed(history):
        candidate = (message.get("metadata") or {}).get("live_tracker_extension_choice")
        if not isinstance(candidate, str):
            continue
        offer = store.extension_offer(candidate)
        if (not offer or offer["selected"] is not None or offer["workspace_id"] != workspace_id_for_principal(principal_id)
                or offer["conversation_id"] != conversation_id or offer["valid_until"] <= timestamp(utcnow())):
            continue
        job = store.get(offer["tracker_id"])
        if job and job["state"] in {"expired", "matched"} and job.get("extension_offer_id") == candidate:
            pending[candidate] = {"choice_id":candidate, "choice_kind":offer["kind"],
                                  "name":job["name"], "expires_at":job["expires_at"]}
    return list(pending.values())


def _cart_answer_reply(runtime, *, prompt, conversation_id, principal_id, reply_context, came_at=None):
    """The number that answers the question whether something may be put in the cart. It follows that question or quotes it.

    A quote counts by the turn it names, or else by its text, as chat apps send it. If the text was cut, the model reads it.
    """
    from nullion import tracker_cart_step
    from nullion.intent_router import has_unambiguous_numbered_selection
    from nullion.live_tracking_tools import tracker_store_for_registry
    from nullion.users import member_principal

    selected, context = str(prompt or "").strip().rstrip("."), reply_context if isinstance(reply_context, dict) else {}
    registry = getattr(runtime, "active_tool_registry", None)
    if selected not in {"1", "2", "3"} or not conversation_id or registry is None or member_principal(principal_id) is not None:
        return None
    store, asking = tracker_store_for_registry(registry), {}
    if not (questions := store.cart_questions(conversation_id)):
        return None
    quoted_turn, quoted_text = context.get("reply_to_turn_id"), context.get("reply_to_text")
    if quoted_turn or quoted_text or context.get("reply_to_message_id"):
        turns = tracker_cart_step.answers_before(runtime.store, conversation_id, limit=50) if quoted_turn else []
        asking = next((turn for turn in turns if turn.get("turn_id") == quoted_turn), {})
        reply = asking.get("assistant_reply") if quoted_turn else (
            quoted_text if context.get("reply_to_own_bot") is True else None)
    else:
        # The report of a scheduled job can arrive between a question and its answer. It asks nothing if it has no such number.
        asking = next((turn for turn in tracker_cart_step.answers_before(runtime.store, conversation_id)
                       if turn.get("source") != "cron" or has_unambiguous_numbered_selection(selected, turn.get("assistant_reply"))), {})
        reply = asking.get("assistant_reply")
    asked = [step for step in questions if tracker_cart_step.asks(step, reply)]
    if len(asked) == 1 and not (int(selected) <= tracker_cart_step.options(asked[0]) and has_unambiguous_numbered_selection(selected, reply)):
        return None
    if not asked or not (quoted_turn or quoted_text) and tracker_cart_step.something_newer_asks(
            runtime.store, conversation_id, asking, asked, number=selected):
        return None

    def answered(job, step, text):
        return text, ToolResult("cart-answer-" + step["id"], "update_live_tracker", "completed", {
            **public_tracker({**job, "cart_step": tracker_cart_step.public(step)}), "message": text, "action_receipt": _action_receipt(
                action="updated", object_type="live_tracker", object_id=job["id"], object_name=job["name"], summary=text,
                delivery_required=True)})

    step, job = asked[0], store.get(asked[0]["tracker_id"])
    if len(asked) > 1:
        # One number can't answer two questions. The first one is asked again on its own, the other one after it.
        return answered(job, step, f"One question at a time. Live tracker “{job['name']}”:\n\n{tracker_cart_step.explain(step)}")
    if step.get("buy_limits") and (quoted_turn or not quoted_text) and not tracker_order.sent_after(came_at, asking.get("created_at")):
        # This number allows an order. One that was written before the limits could be read meant something else.
        return answered(job, step, f"Live tracker “{job['name']}”:\n\n{tracker_cart_step.explain(step)}")
    try:
        after = recorded_from("chat", store.change_cart_step)(
            job["id"], job["workspace_id"], conversation_id, request_id="number", answers=step, option=int(selected))
    except ValueError:  # It ended or was deleted just now.
        after = None
    if after is None:
        return None
    text = (f"Live tracker “{job['name']}”:\n\n" + (tracker_cart_step.explain(after) if after["state"] == "waiting" else
                                                     "I put nothing in the cart. When the condition is met, I only alert you."))
    if waits := next((other for other in questions if other["id"] != step["id"]), None):
        text += f"\n\nLive tracker “{store.get(waits['tracker_id'])['name']}”:\n\n{tracker_cart_step.explain(waits)}"
    if callable(wake := getattr(registry, "live_tracker_wake", None)):
        wake()
    return answered(store.get(job["id"]), after, text)


def expiry_choice_reply(runtime, *, prompt, conversation_id, principal_id, reply_context=None, came_at=None):
    resolution = {}
    try:
        # First, so that a number never reaches an order through the question which tracker was meant.
        if order := tracker_order.answer_reply(runtime, prompt=prompt, conversation_id=conversation_id, principal_id=principal_id,
                                               reply_context=reply_context, came_at=came_at):
            text, row = order
            return text, ToolResult("order-answer-" + row["id"], "update_live_tracker", "completed", {
                "message": text, "action_receipt": _action_receipt(action="updated", object_type="live_tracker", object_id=row["tracker_id"],
                                                                   object_name=row["item"], summary=text, delivery_required=True)})
        return _expiry_choice_reply(runtime, prompt=prompt, conversation_id=conversation_id,
            principal_id=principal_id, reply_context=reply_context, resolution=resolution) or _cart_answer_reply(
                runtime, prompt=prompt, conversation_id=conversation_id, principal_id=principal_id, reply_context=reply_context,
                came_at=came_at)
    except Exception as exc:
        if not is_storage_busy(exc):
            raise
        if isinstance(resolution.get("tracker_choices"), list):
            prompt, result = _choose_tracker_reply(resolution["tracker_choices"], resolution["selected_option"],
                anchor_turn_id=resolution.get("anchor_turn_id"))
            prompt = "Storage is busy, so that choice was not applied. Please choose the tracker again.\n\n" + prompt
            return prompt, ToolResult(result.invocation_id, result.tool_name, result.status, result.output, prompt)
        summary = (
            "I couldn’t confirm that choice while storage is busy. Please reply with the same number again in a moment; "
            "an extension will only be applied once."
        )
        return summary, ToolResult("expiry-storage-busy", "resume_live_tracker", "failed",
            {"reason":"live_tracker_storage_busy", **resolution}, summary)


def _expiry_choice_reply(runtime, *, prompt, conversation_id, principal_id, reply_context=None, resolution):
    selected = str(prompt or "").strip()
    if not selected.isdecimal() or len(selected) > 2 or not conversation_id:
        return None
    from nullion.chat_store import get_chat_store
    from nullion.connections import workspace_id_for_principal
    from nullion.live_tracking_tools import tracker_store_for_registry

    context = reply_context if isinstance(reply_context, dict) else {}
    explicit = bool(context.get("reply_to_message_id") or context.get("reply_to_text"))
    history = get_chat_store().load_messages(conversation_id, limit=100 if explicit else 32)
    if not explicit:
        last = runtime.store.list_recent_conversation_events(conversation_id, event_type="conversation.chat_turn", limit=1)
        latest_bot = next((m for m in reversed(history) if m.get("role") == "bot"), None)
        if last:
            previous = last[-1]
            menu = next((r.get("output") or {} for r in previous.get("tool_results") or []
                         if r.get("tool_name") == "resume_live_tracker" and r.get("status") == "failed"
                         and (r.get("output") or {}).get("reason") == "live_tracking_needs_details"
                         and isinstance((r.get("output") or {}).get("extension_choice_id"), str)), None)
            # The committed turn is authoritative even when the client's
            # secondary history save has not arrived. Never revive a menu
            # after a newer background notice or unrelated bot response.
            if menu and previous.get("assistant_reply") == menu.get("clarification"):
                from datetime import datetime, timezone
                def sent_at(value):
                    try:
                        return datetime.fromisoformat(value)
                    except (TypeError, ValueError):
                        return datetime.min.replace(tzinfo=timezone.utc)
                metadata = (latest_bot or {}).get("metadata") or {}
                if (not latest_bot or metadata.get("runtime_turn_id") == previous.get("turn_id")
                        or sent_at(latest_bot.get("created_at")) <= sent_at(previous.get("created_at"))):
                    latest_bot = {"role":"bot", "text":previous["assistant_reply"],
                        "created_at":previous["created_at"], "metadata":{
                            "runtime_turn_id":previous.get("turn_id"),
                            "live_tracker_extension_choice":menu["extension_choice_id"],
                            "live_tracker_choice_created_at":previous["created_at"],
                        }}
                    history = [*history, latest_bot]
        if last and latest_bot:
            previous = last[-1]
            linked_turn = ((latest_bot.get("metadata") or {}).get("runtime_turn_id") == previous.get("turn_id")
                           or latest_bot.get("text") == previous.get("assistant_reply"))
            pending = next((r.get("output") or {} for r in previous.get("tool_results") or []
                    if r.get("tool_name") == "resume_live_tracker" and r.get("status") == "failed"
                    and (r.get("output") or {}).get("reason") == "live_tracker_choice_ambiguous"
                    and isinstance((r.get("output") or {}).get("tracker_choices"), list)), None)
            legacy_ambiguity = linked_turn and pending is None and any(
                r.get("tool_name") == "resume_live_tracker" and r.get("status") == "failed"
                and (r.get("output") or {}).get("reason") == "live_tracker_choice_ambiguous"
                for r in previous.get("tool_results") or [])
            previous_option = str(previous.get("user_message") or "").strip()
            if legacy_ambiguity and previous_option in {"1", "2", "3", "4"}:
                from nullion.live_tracking_tools import tracker_store_for_registry
                store = tracker_store_for_registry(getattr(runtime, "active_tool_registry", None))
                choices = _pending_tracker_choices(store, history, principal_id, conversation_id)
                if choices:
                    return _choose_tracker_reply(choices, int(previous_option), anchor_turn_id=previous.get("turn_id"))
            if pending:
                menu_id = (latest_bot.get("metadata") or {}).get("live_tracker_extension_choice")
                linked_turn = linked_turn or (pending.get("anchor_turn_id") is not None and
                    (latest_bot.get("metadata") or {}).get("runtime_turn_id") == pending["anchor_turn_id"])
                linked_turn = linked_turn or (isinstance(menu_id, str) and any(
                    row.get("choice_id") == menu_id for row in pending["tracker_choices"]))
                if linked_turn:
                    choices, option = pending["tracker_choices"], pending.get("selected_option")
                    if type(option) is int and option in {1, 2, 3, 4}:
                        if not 1 <= int(selected) <= len(choices):
                            return _choose_tracker_reply(choices, option, anchor_turn_id=pending.get("anchor_turn_id"))
                        resolution.update(tracker_choices=choices, selected_option=option, anchor_turn_id=pending.get("anchor_turn_id"))
                        from nullion.live_tracking_tools import tracker_store_for_registry
                        store = tracker_store_for_registry(getattr(runtime, "active_tool_registry", None))
                        offer = store.extension_offer(choices[int(selected)-1]["choice_id"])
                        if offer:
                            # The user selected a target for a previously chosen
                            # action. Preserve the durable offer as its explicit
                            # anchor, and revalidate scope/state atomically below.
                            return _expiry_choice_reply(runtime, prompt=str(option), conversation_id=conversation_id,
                                principal_id=principal_id, resolution=resolution, reply_context={
                                    "reply_to_from_bot": True, "reply_to_message_id": offer["notice_id"],
                                    "reply_to_text": offer["text"],
                                    "live_tracker_choice_id": offer["id"],
                                })
            retry_id = next((
                (r.get("output") or {}).get("extension_choice_id")
                for r in previous.get("tool_results") or []
                if r.get("tool_name") == "resume_live_tracker" and r.get("status") == "failed"
                and (r.get("output") or {}).get("reason") in {"live_tracker_storage_busy", "live_tracking_needs_details"}
            ), None)
            metadata = latest_bot.get("metadata") or {}
            linked = (metadata.get("runtime_turn_id") == previous.get("turn_id")
                      or latest_bot.get("text") == previous.get("assistant_reply")
                      or metadata.get("live_tracker_extension_choice") == retry_id)
            if isinstance(retry_id, str) and linked:
                # Keep a failed, unconsumed UI choice selectable after its
                # friendly busy response, without interpreting response prose.
                history = [*history, {**latest_bot, "metadata": {
                    **metadata, "live_tracker_extension_choice": retry_id,
                    "live_tracker_choice_created_at": previous["created_at"],
                }}]
    if explicit:
        if context.get("reply_to_from_bot") is not True:
            return None
        anchor = str(context.get("reply_to_text") or "").strip()
        choice_id = context.get("live_tracker_choice_id")
        messages = [m for m in reversed(history) if m.get("role") == "bot"
                    and ((m.get("metadata") or {}).get("live_tracker_extension_choice") == choice_id
                         if isinstance(choice_id, str) else str(m.get("text") or "").strip() == anchor)]
    else:
        from datetime import datetime, timezone
        turns = runtime.store.list_recent_conversation_events(conversation_id, event_type="conversation.chat_turn", limit=32)
        turn_times = {t.get("turn_id"): t.get("created_at") for t in turns if t.get("turn_id")}

        def authored_at(message):
            metadata = message.get("metadata") or {}
            value = (metadata.get("live_tracker_choice_created_at")
                     or turn_times.get(metadata.get("runtime_turn_id"))
                     or message.get("created_at"))
            try:
                return datetime.fromisoformat(value)
            except (TypeError, ValueError):
                return datetime.min.replace(tzinfo=timezone.utc)

        # Client persistence can arrive after a newer background notice. Use
        # the verified originating turn time rather than the insertion order.
        notices = [m for m in history if (m.get("metadata") or {}).get("live_tracker_extension_choice")]
        latest_notice_time = max((authored_at(m) for m in notices), default=None)
        messages = []
        for candidate in reversed(history):
            if candidate.get("role") != "bot":
                continue
            origin = (candidate.get("metadata") or {}).get("runtime_turn_id")
            if origin in turn_times and latest_notice_time and authored_at(candidate) < latest_notice_time:
                continue  # A verified older turn was persisted late.
            messages = [candidate]
            break
        if messages and turns:
            try:
                if datetime.fromisoformat(turns[-1]["created_at"]) > authored_at(messages[0]):
                    return None
            except (KeyError, TypeError, ValueError):
                return None
    if not messages:
        return None
    offer_id = (messages[0].get("metadata") or {}).get("live_tracker_extension_choice")
    if not isinstance(offer_id, str):
        return None
    resolution["extension_choice_id"] = offer_id
    registry = getattr(runtime, "active_tool_registry", None)
    store = tracker_store_for_registry(registry)
    if not explicit:
        # A current tool-generated renewal menu already selects its exact
        # tracker. Other expired background menus cannot override that target.
        bound_menu = next((r.get("output") or {} for r in (last[-1].get("tool_results") or [])
                          if r.get("tool_name") == "resume_live_tracker" and r.get("status") == "failed"
                          and (r.get("output") or {}).get("reason") == "live_tracking_needs_details"
                          and (r.get("output") or {}).get("extension_choice_id") == offer_id), None) if last else None
        selected_target = bool(bound_menu and last[-1].get("assistant_reply") == bound_menu.get("clarification"))
        pending = _pending_tracker_choices(store, history, principal_id, conversation_id)
        if len(pending) > 1 and not selected_target:
            return _choose_tracker_reply(pending, int(selected))
    try:
        job, changed = recorded_from("chat", store.choose_extension)(
            offer_id, int(selected), workspace_id_for_principal(principal_id), conversation_id,
        )
        if not changed:
            summary = f"That choice was already handled. No additional time was added. Live tracker “{job['name']}” is {job['state']}."
        elif job["state"] == "stopped":
            summary = f"Live tracker “{job['name']}” will stay stopped."
        else:
            summary = (
                f"Live tracker “{job['name']}” is active again until {local_time(job['expires_at'])}. "
                f"Checking every {interval_text(job['interval_seconds'])}. "
                + ('Stopping after the first match. I’ll offer to continue after that match. '
                   if job.get('stop_after_match', True) else
                   'I’ll keep checking and alert on new changes until the end time. ')
                + "I’ll notify you when this window ends."
            )
        wake = getattr(registry, "live_tracker_wake", None)
        if callable(wake) and changed:
            wake()
        output = {**public_tracker(job), "message": summary, "action_receipt": _action_receipt(
            action="extended" if job["state"] == "active" and changed else job["state"],
            object_type="live_tracker", object_id=job["id"], object_name=job["name"],
            summary=summary, delivery_required=True,
        )}
        return summary, ToolResult("expiry-choice-" + offer_id, "resume_live_tracker", "completed", output)
    except ContinuationWindowEnded:
        offer = store.extension_offer(offer_id)
        renewal = store.renewal_offer(offer["tracker_id"], workspace_id_for_principal(principal_id), conversation_id)
        summary = renewal["text"]
        return summary, ToolResult("match-window-ended-" + offer_id, "resume_live_tracker", "failed", {
            "reason": "live_tracking_needs_details", "clarification": summary,
            "tracker_id": offer["tracker_id"], "extension_choice_id": renewal["id"],
        }, "The original tracking window ended. Choose a new duration.")
    except ValueError as exc:
        summary = str(exc)
        return summary, ToolResult("expiry-choice-" + offer_id, "resume_live_tracker", "failed", {"reason":"live_tracker_choice_unavailable"}, summary)
