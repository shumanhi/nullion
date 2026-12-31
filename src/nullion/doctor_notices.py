"""What a Doctor finding means for the person: act, know, or nothing to do.

One rule decides for every surface. It reads typed facts of the finding (code,
source, stage), never the text of anybody's message:

* a finding that somebody has to know about or decide is sent to the admin;
* a finding that was already told elsewhere, or that needs nobody, is only noted.

An unknown finding is always sent, so a new kind of loss can't stay hidden.
"""
from __future__ import annotations

import logging
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Callable

logger = logging.getLogger(__name__)

# What a person wrote never belongs in a finding: the admin and a member may both read it.
PRIVATE_DETAILS = frozenset({"message_text", "message_preview"})
CLOSED_STATUSES = frozenset({"completed", "cancelled", "failed", "dismissed", "resolved"})
CLOSE_COMMAND = "dismiss"
_CLOSE = ("Close this notice", CLOSE_COMMAND, "nothing else changes")
# A short outage ends by itself. Only one that lasts needs a person.
_OUTAGE_DELAY_SECONDS = 10 * 60
_ANNOUNCE_WINDOW = timedelta(days=1)
_REFUSED_ATTEMPTS = 3
_FIRST_PAUSE = timedelta(seconds=30)
_LONGEST_PAUSE = timedelta(minutes=15)


@dataclass(frozen=True, slots=True)
class DoctorNotice:
    title: str
    happened: str
    done: str = ""
    # (button label, command, what it does)
    choices: tuple[tuple[str, str, str], ...] = (_CLOSE,)
    needs_you: bool = True
    push: bool = True
    delay_seconds: int = 0

    def as_payload(self) -> dict[str, object]:
        payload = asdict(self)
        payload["choices"] = [
            {"label": label, "command": command, "effect": effect} for label, command, effect in self.choices
        ]
        return payload


def _noted(title: str, happened: str) -> DoctorNotice:
    return DoctorNotice(title, happened, "Nothing to do. This is only noted here.", needs_you=False, push=False)


def finding_facts(action: dict[str, Any]) -> dict[str, str]:
    """Return the typed facts of a finding, also of records saved before they had their own field."""
    details = action.get("details")
    if isinstance(details, dict) and details:
        return {str(key): str(value) for key, value in details.items() if key not in PRIVATE_DETAILS and value is not None}
    facts: dict[str, str] = {}
    # Keys were saved in order, so a person's text sits before the real source and stage.
    # The last value wins, and nothing between the text and those keys is trusted.
    in_message = False
    for part in str(action.get("source_reason") or action.get("reason") or "").split(";"):
        key, separator, value = part.partition("=")
        key = key.strip()
        if key in PRIVATE_DETAILS:
            in_message = True
        elif separator and key and (not in_message or key in {"source", "stage", "turn_id"}):
            facts[key] = value.strip()
    return facts


def _chat_owner(facts: dict[str, str], settings) -> tuple[str, bool]:
    """Name the person whose Telegram chat this was, and say whether it is the admin."""
    try:
        from nullion.users import resolve_messaging_user

        user = resolve_messaging_user("telegram", facts.get("chat_id"), settings)
        return (user.display_name, user.role == "admin")
    except Exception:
        logger.debug("Could not name the chat of a Doctor finding", exc_info=True)
        return ("someone", False)


def _lost_reply(stage: str, facts: dict[str, str], settings) -> DoctorNotice:
    name, own = _chat_owner(facts, settings)
    title = "An answer to you didn't arrive" if own else f"An answer to {name} didn't arrive"
    chat = "your Telegram chat" if own else f"the Telegram chat with {name}"
    happened = {
        "reply_dropped": f"I had an answer for {chat}, but it was never sent.",
        "ack_delivery": f"Telegram refused a message in {chat}, so I stopped working on that question.",
    }.get(stage, f"Telegram reported an error when I sent an answer to {chat}. It may be missing or incomplete there.")
    again = ("If you still need it, please send your message again." if own
             else f"I haven't told {name}. If it matters, please ask them to send the message again.")
    return DoctorNotice(title, happened, f"I did not send it again, so nothing arrives twice. {again}")


_SWITCH_MODEL = ("Use another model", "doctor:switch_fallback_model", "shows how, nothing changes yet")
_NOTED_SOURCES = {
    "web_app": ("The Web chat had a problem or was slow",
                "An answer took longer than 45 seconds, or the page showed an error. The page itself said so."),
    "telegram_chat": ("A question got an error message instead of an answer",
                      "The person was told in that chat."),
    "manual_cron": ("A job you started takes longer than usual",
                    "It keeps running and sends its result when it is done. The chat was told."),
    "research_budget": ("A request is waiting for Continue or Stop", "The question is in the chat where the request was made."),
}


def _by_code(code: str, action: dict[str, Any], facts: dict[str, str]) -> DoctorNotice | None:
    if code == "model_quota_exhausted":
        return DoctorNotice(
            "The AI model's allowance is used up",
            "The provider refuses new requests, so chats and jobs can't be answered.",
            "I keep checking and close this notice when it works again.", (_SWITCH_MODEL, _CLOSE))
    if code == "model_auth_failed":
        return DoctorNotice(
            "The AI model needs you to sign in again",
            "The provider no longer accepts the saved sign-in, so chats and jobs can't be answered.",
            "I can't sign in for you. Please do it in Settings under Model.", (_SWITCH_MODEL, _CLOSE))
    if code == "model_not_accepted":
        return DoctorNotice(
            "The AI provider doesn't accept the chosen model",
            "The provider answers, but not with this model, so chats and jobs can't be answered.",
            "Please choose another model in Settings under Model.", (_SWITCH_MODEL, _CLOSE))
    if code == "model_api_unreachable":
        return DoctorNotice(
            "The AI model isn't answering",
            "Chats and jobs can't be answered at the moment.",
            "I keep checking and close this notice when it works again.", (_SWITCH_MODEL, _CLOSE),
            delay_seconds=_OUTAGE_DELAY_SECONDS)
    if code == "telegram_bot_unreachable":
        # Telegram can't carry this news. Web shows it.
        return DoctorNotice(
            "The connection to Telegram is unstable", "Messages may arrive late.",
            "I keep reconnecting and close this notice when it works again.",
            (("Restart the connection", "doctor:restart_bot", "chats pause for a moment"), _CLOSE), push=False)
    if code in {"slack_bot_unreachable", "discord_bot_unreachable"}:
        name, command = (("Slack", "doctor:reconnect_slack") if code.startswith("slack")
                         else ("Discord", "doctor:reconnect_discord"))
        return DoctorNotice(
            f"The connection to {name} is down", f"Messages in {name} don't reach me.", "",
            ((f"Reconnect {name}", command, "shows how, nothing changes yet"), _CLOSE),
            delay_seconds=_OUTAGE_DELAY_SECONDS)
    if code == "plugin_unreachable":
        return DoctorNotice(
            "A connected plugin stopped answering", "Requests that need it can't be completed.", "",
            (("Restart the plugin", "doctor:restart_plugin", "shows how, nothing changes yet"), _CLOSE))
    if code == "repair_missing_capsule_reference":
        return DoctorNotice(
            "A scheduled task can't run", "The saved work that it should start no longer exists.",
            "After three failed tries I turn the task off.",
            (("Repair the task", "doctor:open_schedule", "shows how, nothing changes yet"), _CLOSE))
    if code in {"investigate_stall", "investigate_timeout"}:
        return DoctorNotice(
            "A task stopped making progress", "It hasn't reported anything for a while and may never finish.",
            "I haven't stopped it.",
            (("Stop the task", "doctor:cancel_run", "ends it if it is still running"),
             ("Show details", "doctor:inspect_run", "lists what I know about it"), _CLOSE))
    if code == "runtime_storage_issue":
        return DoctorNotice(
            "Nullion has a problem with its saved data", "Something could not be saved or read.", "",
            (("Run a check", "doctor:run_diagnosis", "looks for problems and reports them"), _CLOSE))
    if code == "cron_approval_unseen":
        return DoctorNotice(
            "A scheduled job is waiting for an answer",
            f"\"{facts.get('job_name') or 'A scheduled job'}\" stopped because it needs an OK. "
            "I couldn't confirm that its question reached the chat.",
            "Until it is answered, the job doesn't go on. You find the question in the Web app under Approvals. "
            "I close this notice when it is answered.")
    if code == "cron_verification_failed":
        # The job's own notice goes to its chat. Only if that is not known to have arrived does this one speak up.
        lost = facts.get("notice_lost") == "True"
        happened = str(action.get("summary") or "").replace("**", "")
        return DoctorNotice(
            "A scheduled job couldn't finish its last check",
            f"{happened}\n\nI couldn't confirm that the job's own message about this arrived." if lost else happened,
            "I close this notice when a later check works.", push=lost)
    return None


def doctor_notice(action: dict[str, Any], *, settings=None) -> DoctorNotice:
    """Turn one saved finding into plain words, with only the choices that apply."""
    facts = finding_facts(action)
    source, stage = facts.get("source", ""), facts.get("stage", "")
    code = str(action.get("recommendation_code") or "")
    if source == "telegram_app" and stage == "typing_indicator":
        return _noted("The typing sign in Telegram failed", "Messages were not affected.")
    if source == "telegram_app" and stage in {"reply_dropped", "reply_delivery", "ack_delivery"}:
        return _lost_reply(stage, facts, settings)
    if code == "cleanup_dead_task_frame":
        return _noted("An old unfinished task was cleared", "Its question was already closed.")
    if code == "model_api_unreachable":
        from nullion.health_probes import recorded_model_error_details

        # Older records used one code for every model fault.
        code = {"quota": "model_quota_exhausted", "auth": "model_auth_failed", "model": "model_not_accepted"}.get(
            recorded_model_error_details(action).get("category"), code)
    if source in _NOTED_SOURCES:
        return _noted(*_NOTED_SOURCES[source])
    if (known := _by_code(code, action, facts)) is not None:
        return known
    happened = facts.get("message") or str(action.get("summary") or "") or "Something went wrong in Nullion."
    detail = facts.get("detail") or str(action.get("error") or "")
    if detail and detail != happened:
        happened = f"{happened}\n{detail if len(detail) <= 260 else detail[:257].rstrip() + '...'}"
    return DoctorNotice(
        "Something went wrong in Nullion", happened, "I couldn't repair this by myself.",
        (("Show details", "doctor:inspect_run", "lists what I know about it"), _CLOSE),
        push=str(action.get("severity") or "").lower() != "low")


def needs_you(action: dict[str, Any]) -> bool:
    """Whether an open finding waits for a person. It keeps the attention counts honest."""
    return str(action.get("status") or "").lower() not in CLOSED_STATUSES and doctor_notice(action).needs_you


def notice_message(notice: DoctorNotice, *choices: str) -> str:
    """The words of a notice in the shape that jobs and system alerts have too. An app adds how it takes the choices."""
    from nullion.chat_text import UserMessage, render_user_message

    return render_user_message(UserMessage(
        title=f"DOCTOR: {notice.title}", kind="doctor",
        paragraphs=tuple(part for part in (notice.happened, notice.done, *choices) if part)))


def notice_text(notice: DoctorNotice) -> str:
    if not notice.choices:
        return notice_message(notice)
    return notice_message(notice, "Tap a button or reply to this message with a number.", "\n".join(
        f"{index}. {label}: {effect}" for index, (label, _command, effect) in enumerate(notice.choices, 1)))


def _created_at(action: dict[str, Any]) -> datetime | None:
    try:
        created = datetime.fromisoformat(str(action.get("created_at") or ""))
    except ValueError:
        return None
    return created if created.tzinfo else created.replace(tzinfo=UTC)


class DoctorAnnouncer:
    """Send each open finding that needs a person once, to the admin's private chat.

    It reads the saved findings, because every process adds some. ``send`` returns
    True when the notice arrived or may have arrived, and False when the platform
    refused it. Any other error means that nobody could be reached: it tries again
    later, for as long as the finding is open.
    """

    def __init__(self, path, *, settings, send: Callable[[dict[str, Any], DoctorNotice], bool]) -> None:
        self._path = path
        self._settings = settings
        self._send = send
        self._started = datetime.now(UTC)
        self._since: datetime | None = None
        self._sent: set[str] = set()
        self._refused: dict[str, int] = {}
        self._waiting: dict[str, tuple[timedelta, datetime]] = {}

    def _is_due(self, action: dict[str, Any], action_id: str, now: datetime) -> bool:
        created = _created_at(action)
        if created is not None and created < self._since:
            return False
        if (str(action.get("status") or "") != "pending" or action.get("announced_at") or created is None
                or action_id in self._sent or self._refused.get(action_id, 0) >= _REFUSED_ATTEMPTS):
            return False
        if action_id in self._waiting:
            return now >= self._waiting[action_id][1]
        return timedelta(0) <= now - created <= _ANNOUNCE_WINDOW

    def run(self, *, now: datetime | None = None) -> int:
        from nullion.runtime_persistence import doctor_notices_since, list_saved_doctor_actions

        now = now or datetime.now(UTC)
        if self._since is None:
            self._since = datetime.fromisoformat(doctor_notices_since(self._path, self._started.isoformat()))
        sent = 0
        for action in list_saved_doctor_actions(self._path):
            action_id = str(action.get("action_id") or "")
            if not self._is_due(action, action_id, now):
                continue
            notice = doctor_notice(action, settings=self._settings)
            if not notice.push or now - _created_at(action) < timedelta(seconds=notice.delay_seconds):
                continue
            try:
                accepted = self._send(action, notice)
            except Exception as exc:
                pause = min(self._waiting.get(action_id, (_FIRST_PAUSE / 2, now))[0] * 2, _LONGEST_PAUSE)
                self._waiting[action_id] = (pause, now + pause)
                logger.warning("Doctor notice %s could not be sent yet (%s)", action_id, type(exc).__name__)
                continue
            if not accepted:
                self._refused[action_id] = self._refused.get(action_id, 0) + 1
                logger.warning("Doctor notice %s was refused", action_id)
                continue
            self._sent.add(action_id)
            sent += 1
            self._remember(action_id, now)
        return sent

    def _remember(self, action_id: str, now: datetime) -> None:
        from nullion.runtime_persistence import mark_doctor_action_announced

        try:
            mark_doctor_action_announced(self._path, action_id, now.isoformat())
        except Exception:
            logger.warning("Could not save that Doctor notice %s was sent", action_id, exc_info=True)


__all__ = ["CLOSE_COMMAND", "CLOSED_STATUSES", "PRIVATE_DETAILS", "DoctorAnnouncer", "DoctorNotice", "doctor_notice",
           "finding_facts", "needs_you", "notice_message", "notice_text"]
