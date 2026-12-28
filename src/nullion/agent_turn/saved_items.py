"""Which saved scheduled job or reminder a change means, when several could be meant."""
from __future__ import annotations

import re
from collections.abc import Mapping

from nullion.tools import ToolInvocation, ToolResult

# Deleting a job asks on its own card, which names the job.
_ID_FIELD = {"update_cron": "id", "toggle_cron": "id", "update_reminder": "task_id", "delete_reminder": "task_id"}
_REASON = "several_saved_items_fit"


def recent_saved_items(store, conversation_id) -> tuple[tuple[str, ...], str]:
    """The jobs and reminders of the exchange just before (created, changed, found alone or reported), and its words."""
    read = getattr(store, "list_recent_conversation_events_after_reset", None)
    for event in read(conversation_id, event_type="conversation.chat_turn", limit=1) if callable(read) else ():
        if event.get("cron_id"):
            return (str(event["cron_id"]),), ""
        touched, found = [], []
        for row in event.get("tool_results") or ():
            output = row.get("output") if isinstance(row, Mapping) and row.get("status") == "completed" else None
            if not isinstance(output, Mapping):
                continue
            receipt = output.get("action_receipt")
            if isinstance(receipt, Mapping) and receipt.get("object_type") in {"cron", "reminder"} and receipt.get("object_id"):
                touched.append(str(receipt["object_id"]))
            for key, field in (("crons", "id"), ("reminders", "task_id")):
                rows = output.get(key)
                if isinstance(rows, (list, tuple)) and len(rows) == 1 and isinstance(rows[0], Mapping) and rows[0].get(field):
                    found.append(str(rows[0][field]))
        words = f"{event.get('user_message') or ''}\n{event.get('assistant_reply') or ''}"
        return tuple(dict.fromkeys(touched or found)), words[:8000]
    return (), ""


def _parts(text) -> set[str]:
    """Words of a name that can point to it, in any script. Short words and syllables that only join others do not count."""
    parts = set()
    for run in re.findall(r"[^\W\d_]+", str(text or "").casefold()):
        if re.search(r"[\u3040-\u30ff\u3400-\u9fff\u0e00-\u0eff]", run):
            # No spaces between words: pairs of characters, without pairs of only small kana words.
            parts.update(pair for pair in map("".join, zip(run, run[1:])) if re.search(r"[^\u3040-\u309f]", pair))
        elif len(run) > 3:
            parts.add(run)
    return parts


def _named_items(items, text, *, fully: bool = False) -> list[str]:
    """The items whose saved name, or a part of it that no other one has, stands in this text.

    A long answer has many ordinary words, so there an item has to be named fully: by its name, or by all its own parts.
    """
    said, words = " ".join(str(text or "").casefold().split()), _parts(text)
    names = [_parts(item["name"]) for item in items]
    found = []
    for index, item in enumerate(items):
        name = " ".join(item["name"].casefold().split())
        own = names[index].difference(*(other for number, other in enumerate(names) if number != index))
        if (name and re.search(rf"(?<![a-z]){re.escape(name)}(?![a-z])", said)
                or (len(own) > 1 and own <= words if fully else own & words)):
            found.append(item["id"])
    return found


def _at_that_time(items, text) -> list[str]:
    """The items whose clock time is written in this text, such as 9, 9:30 or 21.30."""
    said = {(int(hour), int(minute or 0)) for hour, minute in re.findall(r"(?<![\d:.])(\d{1,2})(?:[:.h時](\d{2}))?(?!\d)", str(text or ""))}
    return [item["id"] for item in items if item.get("clock")
            and said & {item["clock"], (item["clock"][0] % 12 or 12, item["clock"][1])}]


def _saved_items(principal_id, store, *, paused: bool) -> list[dict]:
    """The items a change can apply to: the paused jobs to turn one on, otherwise active jobs and waiting reminders."""
    from nullion.connections import workspace_id_for_principal
    from nullion.crons import cron_display_fields, list_crons
    from nullion.reminders import format_reminder_due_at, reminder_timezone
    from nullion.tools import _reminder_owner_workspace_id

    workspace = workspace_id_for_principal(principal_id)
    items = [{"id": job.id, "name": job.name, "time": cron_display_fields(job)["schedule_description"]}
             for job in list_crons(workspace_id=workspace, refresh_next_runs=False) if bool(job.enabled) is not paused]
    read = getattr(store, "list_reminders", None)
    for row in read() if callable(read) and not paused else ():
        if row.delivered_at is None and _reminder_owner_workspace_id(row.chat_id) == workspace:
            due = row.due_at.astimezone(reminder_timezone(None))
            items.append({"id": row.task_id, "name": row.text, "time": format_reminder_due_at(row.due_at),
                          "clock": (due.hour, due.minute)})
    return items


def _turn_evidence(registry):
    """What is known about the current message. After a change, the registry of a request is wrapped once more."""
    for _ in range(8):
        if registry is None or (evidence := getattr(registry, "_evidence", None)) is not None:
            return None if registry is None else evidence
        registry = getattr(registry, "_delegate", None)
    return None


def unclear_saved_item(invocation: ToolInvocation, registry, results, store) -> ToolResult | None:
    """Refuse a change when several items could be meant and nothing shows which one.

    The model says how the user pointed to the item. The runtime checks everything of that it can see itself.
    """
    arguments = invocation.arguments or {}
    field = _ID_FIELD.get(invocation.tool_name)
    chosen = str(arguments.get(field) or "") if field else ""
    if invocation.tool_name == "toggle_cron" and not chosen and isinstance(ids := arguments.get("ids"), list) and len(ids) == 1:
        chosen = str(ids[0] or "")
    evidence = _turn_evidence(registry)
    if not chosen or evidence is None or (invocation.flow_context or {}).get("scheduled_task_run"):
        return None
    pointed = arguments.get("identified_by")
    relabeled = any(row.status == "failed" and isinstance(row.output, Mapping) and row.output.get("reason") == _REASON
                    and row.output.get("identified_by") for row in results)
    if (pointed == "all" and not relabeled or pointed == "quoted_message" and evidence.quoted_message
            or evidence.numbered_option_selected or evidence.recent_saved_items == (chosen,)):
        return None
    # An item that this request created or already changed is known.
    if any(isinstance(row.output, Mapping) and isinstance(receipt := row.output.get("action_receipt"), Mapping)
           and str(receipt.get("object_id")) == chosen for row in results if row.status == "completed"):
        return None
    # A deleted reminder is gone, so there the message has to show it. Elsewhere the model may know another word for it.
    if pointed == "message" and not relabeled and invocation.tool_name != "delete_reminder":
        return None
    items = _saved_items(invocation.principal_id, store, paused=arguments.get("enabled") is True)
    if not any(item["id"] != chosen for item in items):
        return None
    message = evidence.submitted_user_message or evidence.current_user_message
    if pointed == "message" and [chosen] in (_named_items(items, message), _at_that_time(items, message)):
        return None
    if not evidence.recent_saved_items and _named_items(items, evidence.previous_exchange, fully=True) == [chosen]:
        return None
    again = ("" if pointed or relabeled else
             " If the message itself names or describes the item, call again with identified_by=message.")
    return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
        "reason": _REASON, "executed": False, "identified_by": pointed, "suppress_activity": True,
        "candidates": [{key: item[key] for key in ("id", "name", "time")} for item in items[:20]],
    }, "Nothing was changed. Several saved jobs or reminders fit, and neither the message nor the exchange just before "
       "shows which one is meant. Ask which one in one short line, with the candidates that fit as numbered options, each "
       "with its name and time." + again)
