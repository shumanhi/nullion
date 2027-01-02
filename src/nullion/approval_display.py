"""Provider-neutral approval prompt display helpers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
import re
from pathlib import Path
from typing import Any
import unicodedata

from nullion.agent_turn_limits import (
    CONTINUE_CHOICES,
    AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME,
    is_agent_turn_limit_extension_request,
)
from nullion.approvals import TERMINAL_DESTRUCTIVE_ACTION_REQUEST_KIND, is_mcp_tool_approval, is_strict_approval
from nullion.mcp_input import as_block, plain_line, shorten_middle
from nullion.policy import CONNECTOR_ADDRESS_PREFIX, MCP_SERVICE_PREFIX, MCP_TOOL_PREFIX
from nullion.redaction import REDACTION


@dataclass(frozen=True, slots=True)
class ApprovalDisplay:
    label: str
    detail: str
    title: str
    copy: str
    is_web_request: bool = False
    choices: tuple[str, ...] = ()
    # What it was about in a line or two, for a list of past answers.
    facts: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ApprovalTurnDisplay:
    label: str
    detail: str
    trigger_flow_label: str | None
    is_web_request: bool = False


_TOOL_LABELS = {
    "allow_boundary": "access an external resource",
    "web_fetch": "fetch a web page",
    "web_search": "search the web",
    "run_shell": "run a shell command",
    "terminal_exec": "run a terminal command",
    "file_write": "write a file",
    "file_read": "read a file",
    "file_delete": "delete a file",
    "send_email": "send an email",
    "email_send": "send an email",
    "send_message": "send a message",
    "browser_open": "open a browser page",
    "browser_navigate": "navigate a browser page",
    "browser_click": "click on a webpage",
    "browser_click_element": "click on a webpage",
    "browser_click_id": "click on a webpage",
    "browser_type": "type into a webpage",
    "browser_type_field": "type into a webpage",
    "browser_type_id": "type into a webpage",
    "browser_select_combobox": "select an option on a webpage",
    "browser_fill": "fill in a form",
    "browser_run_js": "run JavaScript in the browser",
    "browser_screenshot": "capture a browser screenshot",
    "browser_snapshot": "inspect browser page elements",
    "browser_extract_items": "extract browser page item rows",
    "browser_extract_text": "read browser page text",
    "doctor_check": "run a health check",
    "create_task": "create a task",
    "use_tool": "use a tool",
    "use_computer": "control the computer",
    "execute_code": "execute code",
    "install_package": "install a package",
    "memory_write": "update memory",
    "calendar_create": "add a calendar event",
    "calendar_update": "update a calendar event",
    "calendar_delete": "delete a calendar event",
    "calendar_respond": "respond to a calendar invite",
    "delete_live_tracker": "delete this live tracker",
    "delete_cron": "delete this scheduled task",
    "memory_forget": "delete saved memories",
}

_WEB_ACCESS_TOOLS = {"web_fetch", "web_search"}
_CALENDAR_APPROVAL_TITLES: dict[str, tuple[str, str]] = {
    "calendar_create": ("📅", "Add this calendar event?"),
    "calendar_update": ("📅", "Update this calendar event?"),
    "calendar_delete": ("📅", "Delete this calendar event?"),
    "calendar_respond": ("📅", "Respond to this calendar invite?"),
}
CALENDAR_APPROVAL_CHOICES = ("Allow once", "Always allow", "Deny")
_CALENDAR_ALWAYS_SCOPE: dict[str, str] = {
    "calendar_create": "adding any event",
    "calendar_update": "changing any event",
    "calendar_delete": "deleting any event",
    "calendar_respond": "answering any invitation",
}
_CALENDAR_APPROVAL_COPY: dict[str, str] = {
    tool: (f"Allow once covers only the action below. Always allow covers {scope}, in every chat and "
           "scheduled job, until you revoke it.")
    for tool, scope in _CALENDAR_ALWAYS_SCOPE.items()
}
_CALENDAR_ACTIONS: dict[str, str] = {
    "calendar_create": "Add this event",
    "calendar_update": "Change this event",
    "calendar_delete": "Delete this event",
}
_CALENDAR_RESPONSES: dict[str, str] = {
    "accepted": "Accept this invitation",
    "declined": "Decline this invitation",
    "tentative": "Reply maybe to this invitation",
}


def approval_inline_code(value: object) -> str:
    text = _string(value).replace("`", "'")
    return f"`{text}`"


def _conversation_source_label(conversation_id: object) -> str:
    raw = _string(conversation_id)
    if not raw:
        return ""
    channel, separator, _identity = raw.partition(":")
    if not separator:
        return ""
    label = {
        "web": "Web",
        "telegram": "Telegram",
        "slack": "Slack",
        "discord": "Discord",
        "phone": "Phone",
    }.get(channel.strip().lower())
    return f"Source: {label}" if label else ""


def _string(value: object) -> str:
    return str(value or "").strip()


# A card has to fit one chat message. The rest of a longer answer comes with Stop.
PROGRESS_CARD_CHARS = 2400


def _with_warnings(text: str, research: dict) -> str:
    """Something may already have been submitted. A shortened text still has to say so."""
    return "\n\n".join(filter(None, (text, *(row for row in research.get("warnings") or () if row not in text))))


def research_progress_text(research: dict) -> str:
    if isinstance(answer := research.get("answer"), str) and answer.strip():
        return _with_warnings(answer.strip(), research)
    findings = research.get("findings")
    if not isinstance(findings, (list, tuple)):
        findings = ()
    return _with_warnings("\n".join(
        f"• {' '.join(fact.split())}" for fact in findings if isinstance(fact, str) and fact.strip())[:1800], research)


def _shortened(text: str, limit: int = 160) -> str:
    """Cut at a word, and show that something was cut."""
    if len(text) <= limit:
        return text
    return (text[:limit].rsplit(" ", 1)[0] if " " in text[limit // 2:limit] else text[:limit]).rstrip() + "…"


def _context(approval: Any) -> dict[str, object]:
    context = getattr(approval, "context", None)
    return context if isinstance(context, dict) else {}


def _tool_name_for(approval: Any, context: dict[str, object]) -> str:
    context_tool = context.get("tool_name")
    if isinstance(context_tool, str) and context_tool.strip():
        return context_tool.strip()
    action = _string(getattr(approval, "action", ""))
    resource = _string(getattr(approval, "resource", ""))
    if action == "use_tool" and resource:
        return resource
    return action or "tool"


def approval_label_for_tool(tool_name: str) -> str:
    normalized = _string(tool_name)
    if normalized == AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME:
        return "continue with a larger tool budget"
    return _TOOL_LABELS.get(normalized, f'use "{normalized}"' if normalized else "perform an action")


def _approval_title_parts(
    tool_name: str,
    *,
    boundary_kind: str = "",
    action: str = "",
    request_kind: str = "",
    side_effect: str = "",
) -> tuple[str, str]:
    normalized_tool = _string(tool_name).lower()
    raw = f"{normalized_tool} {boundary_kind} {action} {request_kind}".lower()
    if request_kind == TERMINAL_DESTRUCTIVE_ACTION_REQUEST_KIND:
        return "⚠️", "Confirm delete?"
    if request_kind == "boundary_policy" or action == "allow_boundary":
        if boundary_kind == "outbound_network":
            return "🛡️", "Allow web access?"
        if boundary_kind == "filesystem_access":
            return "📄", "Allow file access?"
        if boundary_kind == "account_access":
            return "🔐", "Allow account access?"
        return "🛡️", "Allow external access?"
    if normalized_tool in _CALENDAR_APPROVAL_TITLES:
        return _CALENDAR_APPROVAL_TITLES[normalized_tool]
    if action == "use_tool":
        side = side_effect.lower()
        if "write" in side:
            return "⚠️", "Approve write action?"
        if "exec" in side:
            return "💻", "Run this command?"
    if normalized_tool == "browser_run_js":
        return "⚠️", "Approve write action?"
    if "doctor" in raw or "health" in raw:
        return "🩺", "Run health action?"
    if "builder" in raw or "build" in raw or "proposal" in raw or "skill" in raw:
        return "🛠️", "Run builder action?"
    if normalized_tool in _WEB_ACCESS_TOOLS or "web request" in raw or "web access" in raw:
        return "🛡️", "Allow web access?"
    if "security" in raw or "external" in raw or "boundary" in raw or "permission" in raw or "access" in raw:
        return "🛡️", "Allow external access?"
    if "shell" in raw or "terminal" in raw or "command" in raw:
        return "💻", "Run this command?"
    if "write" in raw or "delete" in raw or "file" in raw:
        return "📄", "Allow file access?"
    if "message" in raw or "email" in raw:
        return "✉️", "Send this message?"
    if "memory" in raw:
        return "🧠", "Update memory?"
    if "package" in raw or "install" in raw:
        return "📦", "Install package?"
    return "🧩", "Approve action?"


def approval_title_for(tool_name: str, *, boundary_kind: str = "", action: str = "", request_kind: str = "", side_effect: str = "") -> str:
    emoji, title = _approval_title_parts(
        tool_name,
        boundary_kind=boundary_kind,
        action=action,
        request_kind=request_kind,
        side_effect=side_effect,
    )
    return f"{emoji} {title}"


def format_approval_detail_markdown(detail: str) -> str:
    text = _string(detail)
    if not text:
        return "Request details were not provided."
    if text.startswith(("Email draft:", "Calendar event:", "Destructive terminal action:", "Terminal command:")):
        return text
    for key in ("URL", "Path", "Target", "Command", "Query", "Resource", "Operation"):
        match = re.search(rf"(?P<prefix>.*?)(?: · )?{key}:\s*(?P<value>.+)$", text, flags=re.IGNORECASE)
        if match:
            prefix = match.group("prefix").strip()
            value = match.group("value").strip()
            label = key if key == "URL" else key.capitalize()
            if prefix:
                return f"{prefix} · {label}:\n{approval_inline_code(value)}"
            return f"{label}:\n{approval_inline_code(value)}"
    if text.startswith(("http://", "https://")):
        return f"Requested URL:\n{approval_inline_code(text)}"
    return f"Request:\n{approval_inline_code(text)}"


def _metadata_detail(context: dict[str, object]) -> str:
    description = _string(context.get("tool_description"))
    risk = _string(context.get("tool_risk_level"))
    side_effect = _string(context.get("tool_side_effect_class"))
    meta = []
    if risk:
        meta.append(f"{risk} risk")
    if side_effect:
        meta.append(f"{side_effect} access")
    if description and meta:
        return f"{description} {' · '.join(meta)}."
    return description


def _email_facts(arguments: dict[str, object]) -> tuple[str, ...]:
    recipients = arguments.get("to") or arguments.get("recipients")
    if isinstance(recipients, (list, tuple)):
        recipients = ", ".join(_string(value) for value in recipients if _string(value))
    facts = (("To", _string(recipients)), ("Subject", _string(arguments.get("subject"))))
    return tuple(f"{name}: {value}" for name, value in facts if value)


def _email_send_review_detail(context: dict[str, object]) -> str | None:
    arguments = context.get("tool_arguments")
    if not isinstance(arguments, dict):
        return None
    body = _string(arguments.get("body"))
    html_body = _string(arguments.get("html_body") or arguments.get("html_path"))
    preview_path = _string(context.get("html_preview_path"))
    attachments = arguments.get("attachment_paths") or arguments.get("attachments")
    if isinstance(attachments, (list, tuple)):
        attachment_lines = [_string(value) for value in attachments if _string(value)]
    else:
        attachment_text = _string(attachments)
        attachment_lines = [attachment_text] if attachment_text else []
    lines = ["Email draft:"]
    lines.extend(f"> {fact}" for fact in _email_facts(arguments))
    if html_body:
        preview_name = Path(preview_path).name if preview_path else "HTML preview"
        lines.extend(["", f"> HTML preview: {preview_name}"])
        if body:
            lines.extend(["", "> Plain-text fallback:"])
            lines.extend(f"> {line}" if line else ">" for line in body.splitlines())
    elif body:
        lines.extend(["", "> Body:"])
        lines.extend(f"> {line}" if line else ">" for line in body.splitlines())
    if attachment_lines:
        lines.extend(["", "Attachments:"])
        lines.extend(f"- {path}" for path in attachment_lines)
    return "\n".join(lines)


def _format_calendar_datetime(value: object, *, source_timezone: str = '') -> str:
    text = _string(value)
    if not text:
        return ""
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return text
    date_text = f"{parsed:%b} {parsed.day}, {parsed.year}"
    has_explicit_time = "T" in text or " " in text
    if not has_explicit_time:
        return date_text
    from nullion.preferences import format_user_datetime, resolve_timezone
    if parsed.tzinfo is None and source_timezone:
        parsed = parsed.replace(tzinfo=resolve_timezone(source_timezone))
    return format_user_datetime(parsed, naive_is_local=True)


def _plain_name(value: object) -> str:
    """A name for the card. It comes from outside, so it stays short and on one line."""
    return shorten_middle(plain_line(_string(value)))


def _mcp_names(context: dict[str, object]) -> tuple[str, str]:
    """The exact name of the tool, because two tools can differ in one sign, and the name of its connection."""
    return f"“{_plain_name(context.get('mcp_tool'))}”", _plain_name(context.get("connection_name")) or "this connection"


def _mcp_approval_display(approval: Any, context: dict[str, object]) -> ApprovalDisplay:
    from nullion.approval_decisions import approval_selector
    from nullion.member_approvals import approval_member, member_display_name

    member = approval_member(approval)
    tool, service = _mcp_names(context)
    everything = approval_selector(approval, "service") is not None
    count, lines = context.get("mcp_field_count"), context.get("mcp_fields")
    detail = f"Nullion wants to use {tool} on {service}."
    if count is not None:  # A card from before an update doesn't know it.
        detail += f" It sends {'nothing' if not count else '1 thing' if count == 1 else f'{count} things'}."
    detail = "\n".join((detail, *map(str, lines or ())))
    copy = (f"Allow once covers only this request. Always allow {tool} covers this tool with any input, "
            f"also in {f'{member_display_name(member)}’s' if member else 'your'} scheduled jobs.")
    if everything:
        copy += (f" Everything from {service} also includes its other tools and ones it adds later, even if they can "
                 "change or delete things, as far as its key permits.")
    if member and context.get("connection_shared"):
        copy += " This connection is shared, so it works with your key."
    copy += " You can take a lasting permission back under “Always allowed” in the web app."
    return ApprovalDisplay(
        label=f"{tool} on {service}", title=f"Use {tool} on {service}?", copy=copy, detail=detail, is_web_request=False,
        facts=tuple(map(str, lines or ())) or (("No input",) if count == 0 else ()),
        choices=("Allow once", f"Always allow {tool}", *((f"Always allow everything from {service}",) if everything else ()),
                 "Deny"))


def mcp_decision_text(approval: Any, mode: str) -> str:
    """Say what was decided about a connection's tool, without internal names or its input."""
    tool, service = _mcp_names(getattr(approval, "context", None) or {})
    if mode == "service":
        return f"Always allowed: everything from {service}. You can take this back under “Always allowed” in the web app."
    said = {"once": "Allowed once", "always": "Always allowed", "deny": "Denied"}[mode]
    return f"{said}: {tool} on {service}." + (" You can take this back under “Always allowed” in the web app." if mode == "always" else "")


def account_permission_words(selector: str) -> str:
    """Name a saved permission for a connection's tools. Other selectors have no better name than their own."""
    from nullion.connections import load_connection_registry
    from nullion.connector_mcp import service_key

    if selector.startswith(MCP_SERVICE_PREFIX):
        key, tool = selector.removeprefix(MCP_SERVICE_PREFIX), None
    elif selector.startswith(MCP_TOOL_PREFIX):
        key, _, tool = selector.removeprefix(MCP_TOOL_PREFIX).partition("#")[0].rpartition(":")
    else:
        return ""
    try:
        saved = next((row for row in load_connection_registry().connections if service_key(row) == key), None)
    except Exception:
        saved = None
    service = _plain_name(saved.display_name) if saved is not None else "a connection that no longer exists"
    return f"Everything from {service}" if tool is None else f"“{_plain_name(tool)}” on {service}"


_DONE_AFTER_A_YES = {
    "delete_live_tracker": ("TRACKER DELETED", "It won’t check or alert you anymore.", "update"),
    "delete_cron": ("SCHEDULED TASK DELETED", "It won’t run anymore.", "scheduled"),
    "memory_forget": ("MEMORY DELETED", "Earlier chats still contain what was said there.", "success"),
    "calendar_create": ("EVENT ADDED", "It’s in your calendar now.", "calendar"),
    "calendar_update": ("EVENT CHANGED", "Your calendar has the new version.", "calendar"),
    "calendar_delete": ("EVENT DELETED", "It’s no longer in your calendar.", "calendar"),
    "calendar_respond": ("EVENT ANSWERED", "Your answer is saved in your calendar.", "calendar"),
    "email_send": ("EMAIL SENT", "", "email"),
}


def _task_deleted_elsewhere(result: Any, approval: Any) -> str | None:
    """The name on the card, if its scheduled task was deleted before this yes could do it."""
    from nullion.approval_resume import deletion_target_is_gone

    if result.tool_name != "delete_cron" or not deletion_target_is_gone(approval):
        return None
    return str(approval.context["scheduler_target"].get("name") or "")


def approved_action_message(result: Any, approval: Any = None) -> str | None:
    """The whole message after a yes: what was done to what, and one short line. None if it didn't work."""
    from nullion.chat_text import UserMessage, render_user_message
    from nullion.tools import normalize_tool_status

    known = _DONE_AFTER_A_YES.get(result.tool_name)
    if known is None:
        return None
    title, line, kind = known
    output = result.output if isinstance(result.output, dict) else {}
    if normalize_tool_status(result.status) != "completed" or result.error:
        if (gone := _task_deleted_elsewhere(result, approval)) is None:
            return None
        output = {"name": gone, "already_deleted": True}
    receipt = output.get("action_receipt")
    receipt = receipt if isinstance(receipt, dict) else {}
    if result.tool_name == "email_send":
        to = output.get("to")
        to = [to] if isinstance(to, str) else to if isinstance(to, (list, tuple)) else ()
        name, line = output.get("subject"), f"To {', '.join(filter(None, map(plain_line, to))) or 'the requested recipient'}."
    elif result.tool_name == "memory_forget":
        name = ", ".join(map(str, receipt.get("objects") or ())) or output.get("name")
    elif result.tool_name.startswith("calendar_"):
        name = output.get("summary")
    else:
        name = receipt.get("object_name") or output.get("name")
    if output.get("already_deleted") is True:
        title, line = title.replace("DELETED", "ALREADY DELETED"), "There was nothing left to do."
    name = shorten_middle(plain_line(name), 120).replace("*", "")  # A star would end the bold title.
    return render_user_message(UserMessage(title=f"{title}: {name}" if name else title, summary=line, kind=kind))


def approved_action_failure(result: Any) -> str:
    return f"I couldn’t {approval_label_for_tool(result.tool_name)}: {result.error or 'unknown error'}"


def deletion_card_guidance(store: Any, principal_id: str | None) -> str:
    """Name the deletions that show a card for this person now, so that nobody is asked twice.

    With a standing permission there is no card. Then the assistant's own question stays the only one.
    """
    from nullion.policy import PolicyDecision
    from nullion.tools import deletion_shows_card

    card, no_card = ["a live tracker"], []
    for tool, name in (("delete_cron", "a scheduled task"), ("calendar_delete", "a calendar event")):
        asks = deletion_shows_card(store, principal_id, tool) is PolicyDecision.REQUIRE_APPROVAL
        (card if asks else no_card).append(name)
    listed = " or ".join(card)
    return (f"- When the user asks to delete {listed}, find the exact one and call its delete tool. Nullion then shows "
            "the user a card with the question. That card is the only question: never ask in text whether to delete it. "
            "Ask in text only when it is unclear which one they mean."
            + (f"\n- Deleting {' or '.join(no_card)} shows no card. Ask once in text first, with 1 to delete it and 2 to "
               "keep it, and delete it only after a yes." if no_card else ""))


def numbered_approval_message(approval: Any, *, reply_here: bool) -> str:
    """The full card for chats without buttons. A number is enough to decide."""
    from nullion.member_approvals import requester_line

    display = approval_display_from_request(approval)
    command = f"/approve {approval.approval_id}"
    how = (f"Reply with a number here, or use {command} followed by the number." if reply_here
           else f"To decide, use {command} followed by the number, for example {command} 1")
    if is_mcp_tool_approval(approval):
        how += f"\nShow all it sends: /approval {approval.approval_id}"
    # The admin has to see whose request this is before deciding.
    return "\n".join((*filter(None, (requester_line(approval),)), display.title, display.copy, "",
                      card_detail_for_chat(approval, display), "",
                      *(f"{number}. {choice}" for number, choice in enumerate(display.choices, 1)), "", how))


def card_detail_for_chat(approval: Any, display: ApprovalDisplay) -> str:
    """Chats turn some signs into links or bold words. What a tool gets, a command and a path are shown exactly as written."""
    first, _, lines = display.detail.partition("\n")
    if lines and is_mcp_tool_approval(approval):
        return f"{first}\n{as_block(lines)}"
    return format_approval_detail_markdown(display.detail) if is_strict_approval(approval) else display.detail


def _calendar_event_time(value: object) -> tuple[str, str]:
    if not isinstance(value, dict):
        return "", ""
    return _string(value.get("dateTime") or value.get("date")), _string(value.get("timeZone"))


def _calendar_when(start: str, end: str, zone: str) -> str:
    # An all-day end date is exclusive. Name the last day the event covers.
    if start and end and "T" not in start and "T" not in end:
        try:
            last = date.fromisoformat(end) - timedelta(days=1)
            end = "" if last <= date.fromisoformat(start) else last.isoformat()
        except ValueError:
            pass
    first = _format_calendar_datetime(start, source_timezone=zone)
    final = _format_calendar_datetime(end, source_timezone=zone)
    when = f"{first} to {final}" if first and final else first or final
    return f"{when} (event timezone: {zone})" if when and zone else when


def _calendar_target_review_detail(context: dict[str, object], target: dict[str, object]) -> str:
    """Name the event as it is now, then the exact change being requested."""
    tool_name = _string(context.get("tool_name"))
    arguments = context.get("tool_arguments")
    arguments = arguments if isinstance(arguments, dict) else {}
    start, zone = _calendar_event_time(target.get("start"))
    end, _ = _calendar_event_time(target.get("end"))
    organizer = target.get("organizer")
    organizer = organizer if isinstance(organizer, dict) else {}
    owner = "You" if organizer.get("self") is True else _string(organizer.get("displayName") or organizer.get("email"))
    action = (_CALENDAR_RESPONSES.get(_string(arguments.get("response_status")), "Reply to this invitation")
              if tool_name == "calendar_respond" else _CALENDAR_ACTIONS.get(tool_name, "Change this event"))
    lines = [
        "Calendar event:",
        f"> Action: {action}",
        f"> Title: {_string(target.get('summary')) or 'Untitled event'}",
        f"> When: {_calendar_when(start, end, zone) or 'Not provided by the calendar'}",
        f"> Organizer: {owner or 'Not provided by the calendar'}",
    ]
    if location := _string(target.get("location")):
        lines.append(f"> Where: {location}")
    if (calendar_id := _string(arguments.get("calendar_id"))) and calendar_id != "primary":
        lines.append(f"> Calendar: {calendar_id}")
    if target.get("recurrence") == "series":
        lines.append("> Repeats: Yes. This affects the whole series.")
    elif target.get("recurrence") == "occurrence":
        lines.append("> Repeats: Yes. This affects only this occurrence.")
    if tool_name == "calendar_update":
        new_zone = _string(arguments.get("time_zone"))
        changes = []
        if "summary" in arguments and _string(arguments.get("summary")):
            changes.append(f"Title: {_string(arguments['summary'])}")
        if new_start := _string(arguments.get("start")):
            changes.append(f"Start: {_format_calendar_datetime(new_start, source_timezone=new_zone)}")
        if new_end := _string(arguments.get("end")):
            changes.append(f"End: {_format_calendar_datetime(new_end, source_timezone=new_zone)}")
        for key, label in (("location", "Where"), ("description", "Notes")):
            if key in arguments:
                changes.append(f"{label}: {' '.join(_string(arguments[key]).split()) or '(removed)'}")
        lines.append("> Changes:")
        lines.extend(f"> - {change}" for change in changes or ("None provided",))
    return "\n".join(lines)


def _calendar_event_review_detail(context: dict[str, object]) -> str | None:
    target = context.get("approval_target")
    if isinstance(target, dict) and target.get("type") == "calendar_event":
        return _calendar_target_review_detail(context, target)
    arguments = context.get("tool_arguments")
    if not isinstance(arguments, dict):
        return None

    title = _string(arguments.get("summary") or arguments.get("title") or arguments.get("event_title"))
    time_zone = _string(arguments.get("time_zone") or arguments.get("timezone"))
    start = _format_calendar_datetime(arguments.get("start") or arguments.get("start_time"), source_timezone=time_zone)
    end = _format_calendar_datetime(arguments.get("end") or arguments.get("end_time"), source_timezone=time_zone)
    location = _string(arguments.get("location"))
    calendar_id = _string(arguments.get("calendar_id") or arguments.get("calendar"))
    description = _string(arguments.get("description"))

    creating = _string(context.get("tool_name")) == "calendar_create"
    lines = ["Calendar event:"]
    if creating:
        lines.append(f"> Action: {_CALENDAR_ACTIONS['calendar_create']}")
    if title:
        lines.append(f"> Title: {title}")
    if start and end:
        when = f"{start} to {end}"
        if time_zone:
            when = f"{when} (event timezone: {time_zone})"
        lines.append(f"> When: {when}")
    elif start:
        when = start
        if time_zone:
            when = f"{when} (event timezone: {time_zone})"
        lines.append(f"> When: {when}")
    if creating:
        lines.append("> Organizer: You")
        guests = arguments.get("attendees")
        guests = [guests] if isinstance(guests, str) else guests if isinstance(guests, (list, tuple)) else ()
        if names := ", ".join(filter(None, map(_string, guests))):
            lines.append(f"> Guests: {names}")
    if location:
        lines.append(f"> Where: {location}")
    if calendar_id:
        lines.append(f"> Calendar: {calendar_id}")
    if description:
        lines.append("> Notes:")
        lines.extend(f"> {line}" if line else ">" for line in description.splitlines())

    return "\n".join(lines) if len(lines) > 1 else None


def _destructive_target_path(target: object) -> str:
    if isinstance(target, dict):
        value = target.get("target") or target.get("path")
        return _string(value)
    return _string(target)


_SECRET_NAME = (r"[A-Za-z0-9_-]{0,64}(?:token|secret|password|passwd|_pwd|api[_-]?key|access[_-]?key|private[_-]?key|"
                r"credentials?)[A-Za-z0-9_]{0,64}")
# Hide only one plain word. A path, phrase, substitution or operator can decide what runs, so it stays visible.
_COMMAND_ASSIGNMENT = re.compile(
    rf"""(?<![A-Za-z0-9_-])((?:--?)?({_SECRET_NAME})=)(['"]?)[A-Za-z0-9_+=.~-]+\3""", re.IGNORECASE)
_COMMAND_LOGINS = tuple(re.compile(pattern, re.IGNORECASE) for pattern in (
    r"""(\b[a-z][a-z0-9+.-]{0,20}://[^\s/?#:@'"`$();|&<>\\]*:)[A-Za-z0-9_+=.~%!*-]+(?=@)""",
    r"""(\bcurl\b[^\n;|&]{0,500}?\s(?:-u|--user)[ =]?['"]?[^\s:'"`$]+:)[A-Za-z0-9_+=.~%-]+""",
))


def _visible_command_pieces(line: str, limit: int = 700) -> list[str]:
    """Escape what a reader can't see: control, invisible and direction characters, and unusual spaces.

    Message splitting can break a very long code span, so return shorter pieces.
    """
    pieces, current, size = [], [], 0
    for char in line:
        shown = char if char in " \t" or unicodedata.category(char)[0] not in "CZ" else f"\\u{ord(char):04x}"
        if size + len(shown) > limit:
            pieces.append(current)
            current, size = [], 0
        current.append(shown)
        size += len(shown)
    pieces.append(current)
    # Formatters can drop a space at either end of a span, and it can be part of a path.
    for index, piece in enumerate(pieces):
        if index and piece[0] == " ":
            piece[0] = "\\u0020"
        if piece[-1] == " ":
            piece[-1] = "\\u0020"
    return ["".join(piece) for piece in pieces]


def _masked_command(command: str) -> str:
    """Hide simple secrets. Saved arguments are already masked in part."""
    # A value that the command uses again could itself be what runs.
    reused = set(re.findall(r"\$\{?#?(\w+)", command))
    any_reused = re.search(r"\beval\b|\$\{!", command) is not None

    def assignment(match):
        used = any_reused or match.group(2) in reused
        return match.group(0) if used else match.group(1) + REDACTION

    shown = _COMMAND_ASSIGNMENT.sub(assignment, command)
    for pattern in _COMMAND_LOGINS:
        shown = pattern.sub(lambda match: match.group(1) + REDACTION, shown)
    return shown


def _terminal_command_lines(command: str) -> list[str]:
    """Show the command for review. Hide simple secrets, and say so whenever something is hidden."""
    shown = _masked_command(command)
    lines = []
    if REDACTION in shown:
        # Saved arguments are already masked, and that masking can cover more than a password.
        lines.append("Part of this command is hidden because it looks like a password or key. "
                     "The hidden part can still affect what runs.")
    # A real backtick would end the code span. A quote in its place would
    # make a command substitution look like plain text.
    shown = shown.replace("`", "\u02cb")
    # Chat formatters keep a code span literal only within one line. Without
    # that, they can drop or change part of a command that has several lines.
    # Only a newline separates shell commands, so show other separators as text.
    for line in shown.split("\n"):
        if not line.strip(" \t"):
            lines.append("")
            continue
        lines.extend(f"{'(same line) ' if index else ''}`{piece}`"
                     for index, piece in enumerate(_visible_command_pieces(line)))
    return lines


def _terminal_network_line(context: dict[str, object]) -> str:
    """Name the network setting that the approved command runs with."""
    arguments = context.get("tool_arguments")
    arguments = arguments if isinstance(arguments, dict) else {}
    mode = _string(arguments.get("network_mode"))
    if mode == "approved_only":
        targets = arguments.get("approved_targets")
        sites = [_string(value) for value in targets if _string(value)] if isinstance(targets, (list, tuple)) else []
        if "*" in sites:
            return "Network: all web domains"
        return f"Network: only {', '.join(sites)}" if sites else "Network: off"
    labels = {"none": "off", "localhost_only": "this computer only", "full": "unrestricted"}
    return f"Network: {labels[mode]}" if mode in labels else ""


def _terminal_command_review_detail(context: dict[str, object]) -> str:
    arguments = context.get("tool_arguments")
    command = _string(arguments.get("command")) if isinstance(arguments, dict) else ""
    if not command:
        return ""
    lines = ["Terminal command:", "", *_terminal_command_lines(command)]
    if network := _terminal_network_line(context):
        lines.extend(["", network])
    return "\n".join(lines)


def _terminal_destructive_review_detail(context: dict[str, object]) -> str:
    command = _string(context.get("command"))
    target_count = context.get("destructive_target_count")
    targets = context.get("destructive_targets")
    if not isinstance(targets, (list, tuple)):
        targets = context.get("destructive_preview_targets")
    target_lines = [_destructive_target_path(target) for target in targets] if isinstance(targets, (list, tuple)) else []
    target_lines = [line for line in target_lines if line]
    try:
        total = int(target_count)
    except (TypeError, ValueError):
        total = len(target_lines)
    if total <= 0:
        total = len(target_lines)

    scopes = [target for target in targets if isinstance(target, dict) and (
        target.get("target_kind") == "search_scope"
        or (not target.get("target_kind") and target.get("command_family") == "find")
    )] if isinstance(targets, (list, tuple)) else []
    exact_lines = [_destructive_target_path(target) for target in targets if target not in scopes] if isinstance(targets, (list, tuple)) else []
    exact_lines = [line for line in exact_lines if line]
    lines = ["Destructive terminal action:"]
    if command:
        lines.extend(["", "Command:", *_terminal_command_lines(command)])
        if network := _terminal_network_line(context):
            lines.append(network)
    if scopes:
        if exact_lines:
            lines.extend(["", f"Files to delete ({len(exact_lines)}):"])
            lines.extend(f"- {path}" for path in exact_lines[:40])
        lines.extend(["", "Delete matching entries within:"])
        for scope in scopes[:40]:
            lines.append(f"- {_destructive_target_path(scope)}")
            if selection := _string(scope.get("selection")):
                lines.append(f"  Selection: {selection}")
        if len(scopes) > 40:
            lines.append(f"- ...and {len(scopes) - 40} more search scopes.")
        lines.append("The exact matches have not been enumerated. A search scope is not an exact deletion target.")
    else:
        if total:
            lines.extend(["", f"About to delete {total} path{'s' if total != 1 else ''}:"])
        elif target_lines:
            lines.extend(["", "About to delete:"])
        lines.extend(f"- {path}" for path in target_lines[:40])
        remaining = total - min(total, len(target_lines[:40]))
        if remaining > 0:
            lines.append(f"- ...and {remaining} more.")
    if len(lines) == 1:
        return "Destructive terminal action:\nReview the terminal command before deleting anything."
    return "\n".join(lines)


def _approval_placeholder(value: str) -> bool:
    normalized = " ".join(_string(value).lower().replace("_", " ").replace("-", " ").split())
    return normalized in {
        "",
        "approval required",
        "needs approval",
        "request approval",
        "requires approval",
        "capability not granted",
        "capability denied",
    }


def _tool_result_detail(output: dict[str, object], *, approval_id: str | None, tool_name: str) -> str:
    for key in ("command", "cmd", "url", "target", "resource", "path", "query", "operation"):
        value = _string(output.get(key))
        if value and not _approval_placeholder(value):
            if key in {"command", "cmd"}:
                return f"Command: {value}"
            if key == "url" or (key == "target" and value.startswith(("http://", "https://"))):
                return value
            return f"{key.replace('_', ' ').title()}: {value}"
    arguments = output.get("arguments") or output.get("args")
    if isinstance(arguments, dict):
        for key in ("command", "cmd", "url", "path", "query"):
            value = _string(arguments.get(key))
            if value and not _approval_placeholder(value):
                if key in {"command", "cmd"}:
                    return f"Command: {value}"
                if key == "url":
                    return value
                return f"{key.title()}: {value}"
    reason = _string(output.get("reason"))
    if reason and not _approval_placeholder(reason):
        return reason
    if tool_name in {"terminal_exec", "run_shell", "execute_code"}:
        return "Command details were not provided by the runtime."
    return f"Request {approval_id[:8]}" if approval_id else approval_label_for_tool(tool_name)


def always_allowed_command(approval: Any) -> str | None:
    """The one command that an "Always allow" on Strict covers, with its secrets masked. None for a general permission."""
    context = getattr(approval, "context", None) or {}
    if not is_strict_approval(approval) or context.get("decision_mode") != "always":
        return None
    arguments = context.get("tool_arguments")
    return _masked_command(_string(arguments.get("command")) if isinstance(arguments, dict) else "") or None


def approval_display_from_request(approval: Any) -> ApprovalDisplay:
    if approval is None:
        return ApprovalDisplay(
            label="perform an action",
            detail="Approval request details are unavailable.",
            title="🧩 Approve action?",
            copy="Nullion paused before taking this step. Choose whether to allow this once, remember it, or stop here.",
        )
    context = _context(approval)
    action = _string(getattr(approval, "action", ""))
    resource = _string(getattr(approval, "resource", ""))
    request_kind = _string(getattr(approval, "request_kind", ""))
    boundary_kind = _string(context.get("boundary_kind")).lower()
    side_effect = _string(context.get("tool_side_effect_class"))
    tool_name = _tool_name_for(approval, context)
    from nullion.admin_settings import SETTINGS_REQUEST_KIND, settings_review_detail
    if request_kind == SETTINGS_REQUEST_KIND:
        return ApprovalDisplay(label="Update settings", title="Review settings change",
            detail=settings_review_detail(approval), copy="Review the current and proposed values.",
            is_web_request=False)
    if is_agent_turn_limit_extension_request(approval):
        if isinstance(research := context.get('research_budget'), dict):
            from nullion.chat_text import UserMessage, render_user_message
            from nullion.research_budget import QUESTION_LIMIT
            limits = research['limits']
            remaining = research.get('remaining') or ()
            findings = research_progress_text(research)
            if len(findings) > PROGRESS_CARD_CHARS:
                findings = findings[:PROGRESS_CARD_CHARS].rsplit("\n", 1)[0].rstrip() + "\n…\nStop shows the full text."
                findings = _with_warnings(findings, research)
            progress = f"Done so far\n{findings}" if findings else "There are no verified findings to share yet."
            descriptions = '\n'.join(f"• {_shortened(str(item))}" for item in remaining[:3])
            if len(remaining) > 3:
                descriptions += f"\n• {len(remaining) - 3} more"
            whole_request = research.get('reason') == QUESTION_LIMIT
            allowance = "" if whole_request else (
                f"The current limits are {limits['model_calls']} model calls and "
                f"{limits['native_calls']} research tool calls.")
            return ApprovalDisplay(label=AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME,
                title="Doctor paused this request" if whole_request else "Doctor paused research",
                copy=("This request reached its limit with work left to do. " if whole_request else
                      "Nullion reached a call limit with work left to do. ")
                     + "Continue allows one more portion of the same size, from the saved progress. "
                     "Nothing more runs until you choose.",
                detail=render_user_message(UserMessage(paragraphs=tuple(part for part in (
                    progress, f"Remaining work\n{descriptions}" if descriptions else "", allowance) if part))),
                choices=CONTINUE_CHOICES)
        if context.get('execution_scope') == 'scheduled_run':
            from nullion.chat_text import UserMessage, render_user_message
            name = _string(context.get('scheduled_task_name')) or 'Scheduled task'
            progress = _string(context.get('scheduled_progress_text'))
            if context.get('one_portion'):
                reached = {'native_call_limit': 'lookups', 'focused_limit': 'lookups or steps', 'model_call_limit': 'steps',
                           'job_token_limit': 'tokens'}.get(context.get('reached_limit'), 'steps')
                return ApprovalDisplay(label=AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME,
                    title=f'Doctor: {name} reached its limit',
                    copy=f'This run used up its {reached} with work left to do. '
                        'Continue allows one more portion of the same size, from the saved progress. '
                        'Stop leaves it at what was found. The schedule stays the same either way.',
                    detail={'sent': 'Its message was sent first.',
                            'unconfirmed': 'It is not certain that all of its message arrived.',
                            'nothing_written': 'Its report is not finished, so nothing was sent yet.',
                            'no_alert': 'No alert was sent, because this check is not finished.',
                            }.get(context.get('message_state'), 'Its message could not be delivered.'),
                    is_web_request=_conversation_source_label(context.get('conversation_id')) == 'Source: Web',
                    choices=CONTINUE_CHOICES)
            return ApprovalDisplay(label=AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME,
                title=f'Doctor: {name} needs more execution budget',
                copy='The saved run reached its execution budget with work unfinished. '
                    'Choose how much additional budget to allow. It will resume saved progress; '
                    'this does not change the recurring schedule or grant action permissions.',
                detail=render_user_message(UserMessage(paragraphs=(progress,) if progress else (),
                    footer=f"Saved execution budget: {context.get('current_max_iterations')} model rounds.")),
                is_web_request=_conversation_source_label(context.get('conversation_id')) == 'Source: Web')
        current_limit = _string(context.get("current_max_iterations"))
        approved_limit = _string(context.get("approved_max_iterations"))
        tool_count = _string(context.get("tool_result_count"))
        source_label = _conversation_source_label(context.get("conversation_id") or getattr(approval, "requested_by", ""))
        requested_extensions = context.get("requested_extensions")
        extension_text = ""
        if isinstance(requested_extensions, (list, tuple)):
            extensions = ", ".join(_string(ext) for ext in requested_extensions if _string(ext))
            if extensions:
                extension_text = f"\nRequested artifact type: {extensions}"
        detail_parts = []
        if source_label:
            detail_parts.append(source_label)
        if approved_limit:
            detail_parts.append(f"Approved continuation budget: {approved_limit} model rounds")
            if current_limit:
                detail_parts.append(f"Previous budget: {current_limit} model rounds")
        elif current_limit:
            detail_parts.append(f"Current turn budget: {current_limit} model rounds")
        if tool_count:
            detail_parts.append(f"Tool result records so far (including recovery): {tool_count}")
        detail = "\n".join(detail_parts).strip() or "The current agent turn budget was reached."
        if extension_text:
            detail = f"{detail}{extension_text}"
        copy = "Doctor saw this run hit its current limit before finishing. Continue allows one more portion of the same size. Nothing more runs until you choose."
        if progress := _string(context.get('tool_limit_evidence')):
            copy = f"{progress}\n\n{copy}"
        return ApprovalDisplay(
            label=AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME,
            detail=detail,
            title="🩺 Doctor paused this request",
            copy=copy,
            is_web_request=source_label == "Source: Web",
            choices=CONTINUE_CHOICES,
        )
    label = approval_label_for_tool(tool_name)
    if tool_name == "delete_live_tracker":
        from nullion.live_tracking import local_time

        target = context.get("live_tracker_target")
        arguments = context.get("tool_arguments")
        tracker_id = _string(arguments.get("id")) if isinstance(arguments, dict) else ""
        target = target if isinstance(target, dict) and target.get("id") == tracker_id else {}
        name = _string(target.get("name"))
        deadline = _string(target.get("expires_at"))
        # The ID is for Nullion. A person sees it only when there is no name.
        detail = [f"Live tracker: {name}" if name else f"Live tracker without a name, ID: {tracker_id or 'Unknown'}"]
        if deadline:
            detail.insert(1, f"Scheduled end: {local_time(deadline)}")
        return ApprovalDisplay(
            label="delete this live tracker",
            detail="\n".join(detail),
            title="Delete this live tracker?",
            copy="Approve to permanently remove this tracker and stop future checks and alerts.",
            is_web_request=False,
            choices=("Delete", "Cancel"),
        )
    if tool_name == "memory_forget":
        names = [f"- {_string(name)}" for name in context.get("memory_names") or ()]
        what = "this saved memory" if len(names) == 1 else f"these {len(names)} saved memories"
        return ApprovalDisplay(
            label=f"delete {what}", detail="\n".join(names),
            title=f"Delete {what}?", copy="They can't be brought back in Memory. Earlier chats stay.",
            is_web_request=False, choices=("Delete", "Cancel"))
    if tool_name == "delete_cron":
        target = context.get("scheduler_target")
        target = target if isinstance(target, dict) else {}
        arguments = context.get("tool_arguments")
        arguments = arguments if isinstance(arguments, dict) else {}
        target_id = _string(target.get("id") or arguments.get("id"))
        target_name = _string(target.get("name"))
        return ApprovalDisplay(
            label="delete this scheduled task",
            detail=(f"Scheduled task: {target_name}" if target_name else f"Scheduled task without a name, ID: {target_id or 'Unknown'}")
                   + (f"\nSchedule: {schedule}" if (schedule := _string(target.get("schedule"))) else "")
                   + "\nThis removes the job and stops all future scheduled runs.",
            title="⚠️ Delete this scheduled task?",
            copy="Review the named task. Approve once to delete it, or deny to keep it.",
            is_web_request=False,
        )
    if tool_name == "email_send":
        detail = _email_send_review_detail(context) or _metadata_detail(context) or "Email draft details were not provided."
        return ApprovalDisplay(
            label=label,
            detail=detail,
            title="✉️ Review email before sending",
            copy="Review the email below. Approve once to send it, or deny to stop.",
            is_web_request=False,
            facts=_email_facts(arguments) if isinstance(arguments := context.get("tool_arguments"), dict) else (),
        )
    if request_kind == TERMINAL_DESTRUCTIVE_ACTION_REQUEST_KIND:
        return ApprovalDisplay(
            label="delete files with a command",
            detail=_terminal_destructive_review_detail(context),
            title=approval_title_for(
                tool_name,
                boundary_kind=boundary_kind,
                action=action,
                request_kind=request_kind,
                side_effect=side_effect,
            ),
            copy=(
                "Nullion paused before deleting anything. Review exactly what will be deleted. "
                "Approve once to run this command, or deny to stop."
            ),
            is_web_request=False,
        )
    if tool_name in _CALENDAR_APPROVAL_TITLES:
        detail = _calendar_event_review_detail(context) or _metadata_detail(context) or "Calendar event details were not provided."
        return ApprovalDisplay(
            label=label,
            detail=detail,
            title=approval_title_for(
                tool_name,
                boundary_kind=boundary_kind,
                action=action,
                request_kind=request_kind,
                side_effect=side_effect,
            ),
            copy=_CALENDAR_APPROVAL_COPY[tool_name],
            is_web_request=False,
            choices=CALENDAR_APPROVAL_CHOICES if action == "use_tool" else (),
        )

    is_boundary = request_kind == "boundary_policy" or action == "allow_boundary"
    is_web = is_boundary and boundary_kind == "outbound_network"
    if is_boundary:
        target = _string(context.get("target") or context.get("path") or resource)
        operation = _string(context.get("operation"))
        if boundary_kind == "filesystem_access":
            verb = f"{operation.capitalize()} file" if operation else "File access"
            detail = f"{verb} request" + (f" · Path: {target}" if target else "")
        elif boundary_kind == "outbound_network":
            detail = "Web request" + (f" · URL: {target}" if target else "")
        elif boundary_kind == "account_access":
            detail = "Account request" + (f" · Target: {target}" if target else "")
            if target.startswith(CONNECTOR_ADDRESS_PREFIX):
                provider_id, address = target.removeprefix(CONNECTOR_ADDRESS_PREFIX).split(":", 1)
                detail = f"Send the key of {provider_id} to {address}"
            elif target.startswith(MCP_TOOL_PREFIX):
                return _mcp_approval_display(approval, context)
        else:
            detail = "Boundary request" + (f" · Target: {target}" if target else "")
    else:
        detail = (tool_name == "terminal_exec" and _terminal_command_review_detail(context)) or _metadata_detail(
            context) or _string(context.get("resource") or resource or getattr(approval, "reason", ""))
        is_web = tool_name in _WEB_ACCESS_TOOLS

    title = approval_title_for(
        tool_name,
        boundary_kind=boundary_kind,
        action=action,
        request_kind=request_kind,
        side_effect=side_effect,
    )
    flow = context.get("trigger_flow")
    waits = ("This scheduled job waits for your answer. " if isinstance(flow, dict) and flow.get("scheduled_task_run") is True
             else "")
    if context.get("asks_each_time") is True:
        return ApprovalDisplay(
            label=label, detail=detail or label, title=title, is_web_request=False, choices=("Allow once", "Deny"),
            copy=waits + "This command runs without Nullion's own limits. It could change Nullion's settings, read its keys or "
                 "answer a request like this one for you. Allow only a command you would run yourself.")
    if is_strict_approval(approval):
        command = tool_name == "terminal_exec"
        return ApprovalDisplay(label=label, detail=detail or label, title=title, is_web_request=False, choices=(
            "Allow once", f"Always allow this {'command' if command else 'file'}", "Deny"), copy=waits + (
            "Security is set to Strict, so Nullion asks before it runs a command. \"Always allow\" covers only this exact "
            "command, and only while the websites it may reach stay the same."
            if command else
            "Security is set to Strict, so Nullion asks before it changes a file that already exists. \"Always allow\" covers "
            "only this file."))
    copy = (
        "Nullion may need a few external sites to finish this request. Choose the web access scope to continue."
        if is_web
        else "Nullion paused before taking this step. Choose whether to allow this once, remember it, or stop here."
    )
    return ApprovalDisplay(label=label, detail=detail or label, title=title, copy=copy, is_web_request=is_web)


def approval_display_from_tool_result(tool_result: Any, *, approval_id: str | None = None) -> ApprovalDisplay:
    tool_name = _string(getattr(tool_result, "tool_name", "")) or "tool"
    output = getattr(tool_result, "output", None)
    output_dict = output if isinstance(output, dict) else {}
    detail = _tool_result_detail(output_dict, approval_id=approval_id, tool_name=tool_name)
    title = approval_title_for(tool_name)
    is_web = tool_name in _WEB_ACCESS_TOOLS or detail.startswith(("http://", "https://"))
    copy = (
        "Nullion may need a few external sites to finish this request. Choose the web access scope to continue."
        if is_web
        else "Nullion paused before taking this step. Choose whether to allow this once, remember it, or stop here."
    )
    return ApprovalDisplay(
        label=approval_label_for_tool(tool_name),
        detail=detail,
        title=title,
        copy=copy,
        is_web_request=is_web,
    )


def approval_turn_display_from_result(
    runtime: Any,
    result: Any,
    *,
    trigger_label_for_approval,
) -> ApprovalTurnDisplay:
    approval_id = getattr(result, "approval_id", None)
    store = getattr(runtime, "store", None)
    get_approval = getattr(store, "get_approval_request", None)
    approval = get_approval(approval_id) if callable(get_approval) and approval_id else None
    if approval is not None:
        display = approval_display_from_request(approval)
        return ApprovalTurnDisplay(
            label=display.label,
            detail=display.detail,
            trigger_flow_label=trigger_label_for_approval(approval),
            is_web_request=display.is_web_request,
        )
    tool_results = list(getattr(result, "tool_results", []) or [])
    if tool_results:
        display = approval_display_from_tool_result(tool_results[-1], approval_id=approval_id)
        return ApprovalTurnDisplay(
            label=display.label,
            detail=display.detail,
            trigger_flow_label=None,
            is_web_request=display.is_web_request,
        )
    display = approval_display_from_request(None)
    return ApprovalTurnDisplay(
        label=display.label,
        detail=display.detail,
        trigger_flow_label=None,
        is_web_request=display.is_web_request,
    )
