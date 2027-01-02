"""Show the finished paragraphs of a written answer while the rest is still being written.

The connection reports the form of the last writing step as it grows. `FormText` reads the answer out of the unfinished
form, and `EarlyAnswer` hands on every finished paragraph that needs no more work: the same check as for the whole answer
passes, and the cleaning of a final reply would change nothing. The first paragraph that needs more ends it.

What is shown is a preview. The finished answer goes through every step as before, replaces it and is the only text saved.
"""

from __future__ import annotations

import json
import logging
import re
import threading

logger = logging.getLogger(__name__)

ANSWER_PREVIEW_KIND = "answer_preview"
# A shorter beginning saves no time, and it can be the lead-in to a tool call.
SHORT_REPLY_CHARS = 200
_BLANK_LINE = re.compile(r"\n[ \t]*\n")
_CODE_FENCE = re.compile(r"^[ \t]*(?:```|~~~)", re.MULTILINE)
_ONLY_A_HEADING = re.compile(r"\s*(?:#{1,6}\s.*|[^\w*]*\*\*[^\n]*\*\*[ :：]*)\s*")


class FormText:
    """The named text fields of one JSON object, as far as they have arrived."""

    def __init__(self, *fields):
        self._parts = {name: [] for name in fields}
        self.closed = set()
        self.broken = False
        self._depth = 0
        self._key = None
        self._string = None
        self._escape = ""
        self._after_colon = False

    def text(self, field):
        return "".join(self._parts[field])

    def feed(self, delta):
        for char in delta:
            if self.broken:
                return
            if self._string is None:
                self._between(char)
            elif self._escape or char == "\\":
                self._escaped(char)
            elif char == '"':
                self._end()
            else:
                self._string.append(char)

    def _between(self, char):
        if char == '"':
            wanted = self._parts.get(self._key) if self._depth == 1 and self._after_colon else None
            if wanted:
                # The last of two equal fields would count, and the first one may be on the screen already.
                self.broken = True
            self._string = [] if wanted is None else wanted
        elif char in "{[":
            self._depth += 1
        elif char in "}]":
            self._depth -= 1
        elif self._depth == 1 and char == ":":
            self._after_colon = True
        elif self._depth == 1 and char == ",":
            self._key, self._after_colon = None, False

    def _end(self):
        if self._depth == 1 and not self._after_colon:
            self._key = "".join(self._string)
        elif self._depth == 1 and self._key in self._parts:
            self.closed.add(self._key)
        self._string = None

    def _escaped(self, char):
        self._escape += char
        size = 2
        if self._escape[1:2] == "u":
            # An emoji comes as two escapes that only count together.
            size = 12 if re.match(r"\\u[dD][89abAB]", self._escape) else 6
        if len(self._escape) < size:
            return
        try:
            self._string.append(json.loads(f'"{self._escape}"'))
        except ValueError:
            self.broken = True
        self._escape = ""


def finished_paragraphs(text, *, whole):
    """The text up to its last finished paragraph. A heading waits for what stands below it, a code block for its end."""
    if not whole:
        ends = [match.start() for match in _BLANK_LINE.finditer(text)]
        text = text[:ends[-1]] if ends else ""
    blocks = _BLANK_LINE.split(text.strip())
    while blocks and _ONLY_A_HEADING.fullmatch(blocks[-1]):
        blocks.pop()
    while blocks and len(_CODE_FENCE.findall("\n\n".join(blocks))) % 2:
        blocks.pop()  # An open code block would turn everything after it into code.
    return "\n\n".join(block for block in blocks if block.strip())


class EarlyAnswer:
    """Follows one writing step.

    ``preview`` gives the words that can be shown or None. The form sets it, and without it nothing is shown.
    ``clean`` says whether those words can go out unchanged, and ``show`` puts them on the screen.
    """

    def __init__(self, form_name, *, clean, show, preview=None):
        self._form_name, self._clean, self._show, self.preview = form_name, clean, show, preview
        self._lock = threading.Lock()
        self._fields = None
        self._read = 0
        self.shown = ""
        self.stopped = ""
        self._closed = False

    def start(self):
        """A connection begins to send an answer. A repeated one shows nothing after the first text."""
        with self._lock:
            self._fields, self._read = FormText("headline", "answer"), 0
            if self.shown and not self.stopped:
                self.stopped = "sent again"

    def feed(self, name, delta):
        with self._lock:
            if self.stopped or name != self._form_name or self._fields is None or self.preview is None:
                return
            fields = self._fields
            fields.feed(delta)
            if fields.broken:
                self.stopped = "unreadable form"
                return
            whole = "answer" in fields.closed
            if not (whole or "n" in delta or "\n" in delta):
                return  # Only a line break can finish a paragraph. It is written as \n in the form.
            self._take(finished_paragraphs(fields.text("answer"), whole=whole),
                       fields.text("headline") if "headline" in fields.closed else "")
            if whole and not self.stopped:
                self.stopped = "complete"

    def _take(self, text, headline=""):
        if len(text) <= self._read:
            return
        self._read = len(text)
        words = self.preview(text, headline)
        if not words or not self._clean(words):
            self.stopped = "needs the whole answer"
        elif words != self.shown and self._show(words):
            self.shown = words

    @property
    def closed(self):
        """Whether nobody waits for this step any longer. Its own request may still be running."""
        return self._closed

    def close(self):
        """Nobody waits for this step any longer, so it must not write into the chat."""
        with self._lock:
            self._closed = True
            self.stopped = self.stopped or "closed"


class EarlyReply(EarlyAnswer):
    """Follows a first step that may answer in plain words. A tool call in the same step ends the display."""

    def __init__(self, *, clean, show):
        super().__init__(None, clean=clean, show=show, preview=lambda text, headline: text)
        self._text = ""

    def start(self):
        super().start()
        with self._lock:
            self._text = ""

    def feed(self, name, delta):
        with self._lock:
            if self.stopped or self._fields is None:
                return
            if name is not None:
                self.stopped = "a tool follows"
                return
            self._text += delta
            if "\n" not in delta:
                return
            text = finished_paragraphs(self._text, whole=False)
            if len(text) >= SHORT_REPLY_CHARS:
                self._take(text)


class ReadTogether:
    """Several readers of one step. Each gets every piece, and none can disturb another."""

    def __init__(self, *readers):
        self._readers = readers

    def start(self):
        self._each("start")

    def feed(self, name, delta):
        self._each("feed", name, delta)

    @property
    def closed(self):
        return all(reader.closed for reader in self._readers)

    def _each(self, event, *values):
        for reader in self._readers:
            try:
                getattr(reader, event)(*values)
            except Exception:
                logger.debug("Could not follow this step", exc_info=True)


def _needs_no_cleaning(text, turn):
    """Whether a reply with these words would be delivered unchanged. A key, a file path or a written tool call would not."""
    from nullion.redaction import redact_text
    from nullion.response_sanitizer import sanitize_user_visible_reply

    clean = sanitize_user_visible_reply(user_message=turn.state.get("user_message"), reply=text, tool_results=turn.results,
                                        source="agent", defer_action_receipts=True)
    return redact_text(text) == text and " ".join((clean or "").split()) == " ".join(text.split())


def early_answer(turn, provider, form_name):
    """The reader for this writing step."""
    return EarlyAnswer(form_name, **_display(turn, provider, turn.budget))


def early_reply(turn, provider, budget):
    """The reader for a first step that may answer in plain words."""
    def show(text):
        budget.reply_shown = display["show"](text)
        return budget.reply_shown

    display = _display(turn, provider, budget)
    return EarlyReply(clean=display["clean"], show=show)


def take_back_reply(provider, budget):
    """Remove the shown beginning of a reply, because it was not the answer. Without one this does nothing."""
    if budget is not None and budget.reply_shown:
        budget.reply_shown = False
        # The person saw words that go away again. This should stay rare, so it is counted.
        logger.warning("A shown beginning of a reply was taken back")
        if provider.progress is not None:
            provider.progress(_preview(""))


def _preview(text):
    """What the chats get. Without any text they take back what they have shown."""
    return {"id": "answer-preview", "label": "Answer", "status_kind": ANSWER_PREVIEW_KIND, "status": "running", "text": text}


def _display(turn, provider, budget):
    from nullion.agent_turn.state import _agent_turn_was_cancelled
    from nullion.tools import begin_request_work

    def show(text):
        if not begin_request_work(turn.state.get("cancellation_checker")) or _agent_turn_was_cancelled(turn.state):
            return False
        # Set before anything is on the screen: a second writing step of this request shows nothing.
        budget.answer_shown = True
        provider.progress(_preview(text))
        return True

    return {"clean": lambda text: _needs_no_cleaning(text, turn), "show": show}
