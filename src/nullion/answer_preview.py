"""The beginning of an answer in one chat message, for apps that can change a sent message.

`agent_turn/early_answer.py` decides what may be shown. An app only brings how it sends, changes and removes a
message and which text still fits into one. The finished answer takes the place of the preview. If that fails, it is
sent as usual and the preview goes. Telegram has its own class, because its messages also carry cards and files.
"""
from __future__ import annotations

import asyncio
import logging

from nullion.agent_turn.early_answer import ANSWER_PREVIEW_KIND
from nullion.chat_streaming import LatestTextUpdateQueue
from nullion.delivery_acknowledgement import UnconfirmedDelivery, send_error_replay_safety
from nullion.turn_dispatch_graph import TurnPublicationRevoked

logger = logging.getLogger(__name__)
_WAIT_SECONDS = 10
_REMOVALS: set[asyncio.Task] = set()


class ChangeRefused(Exception):
    """The app said that it did not change the message."""


class AnswerPreview:
    """``send`` returns a handle or None, ``edit`` and ``remove`` raise if the app refuses them.

    If the app takes the first message but its reply gets lost, that beginning can't be removed and stays above the answer."""

    def __init__(self, *, loop, send, edit, remove, fits, service=None, chat_id=None, publication_gate=None,
                 interval=1.5):
        self._send, self._edit, self._remove_message = send, edit, remove
        self._fits, self._gate = fits, publication_gate
        self._service, self._chat_id, self._on = service, chat_id, None  # The setting of /streaming, read once.
        self._handle = None
        self._shown = ""
        self._words = ""
        self._over = False
        self._draining = None
        self._updates = LatestTextUpdateQueue(loop, self._publish, interval=interval)

    async def stop(self) -> str:
        """Show nothing more, and give the text that is on the screen."""
        await self._settled(_WAIT_SECONDS)
        return self._shown if self._handle is not None else ""

    def activity_callback(self, other):
        """Take the previews out of the activity of a request. Everything else goes to ``other``."""
        def emit(event):
            if event.get("status_kind") == ANSWER_PREVIEW_KIND:
                self.show(event["text"])
            else:
                other(event)
        return emit

    def emit(self, delta: str) -> None:
        """Add words of an answer that needs no check."""
        if delta:
            self._words += delta
            self.show(self._words)

    def show(self, text: str) -> None:
        """Show ``text`` in place of what stood there. Without any text, take it back. A text that is too long waits."""
        if self._over or text and not (self._fits(text) and self._is_on()):
            return
        self._updates.submit(text)

    def _is_on(self) -> bool:
        if self._on is None:
            self._on = True
            if (runtime := getattr(self._service, "runtime", None)) is not None:
                from nullion.chat_operator import chat_streaming_enabled_for_chat

                self._on = chat_streaming_enabled_for_chat(runtime, chat_id=self._chat_id)
        return self._on

    async def _publish(self, text: str) -> None:
        if self._over or text and text == self._shown:
            return
        if not text or self._gate is not None and not await self._gate.wait():
            self._over = True  # It was not the answer, or another request took over.
            await self._remove()
            return
        try:
            if self._handle is None:
                self._handle = await self._send(text)
                self._over = self._over or self._handle is None
            else:
                await self._edit(self._handle, text)
            self._shown = text
        except (Exception, TurnPublicationRevoked):
            # A refused or uncertain preview is not tried again. The finished answer does not depend on it.
            self._over = True
            self._shown = ""
            logger.debug("Answer preview stopped", exc_info=True)

    async def _settled(self, seconds) -> bool:
        """Whether no update is on its way any more. One that is still running could overwrite a finished answer."""
        self._over = True
        if self._draining is None:
            self._draining = asyncio.create_task(self._updates.drain())
        return bool((await asyncio.wait({self._draining}, timeout=seconds))[0])

    async def _remove(self) -> bool:
        if self._handle is None:
            return True
        try:
            await self._remove_message(self._handle)
        except Exception:
            logger.warning("Could not remove an answer preview", exc_info=True)
            return False
        self._handle = None
        return True

    async def finish(self, text: str | None) -> bool:
        """Turn the preview into the finished answer. False means that it must be sent as usual."""
        if not await self._settled(_WAIT_SECONDS) or not text or self._handle is None or not self._fits(text):
            return False
        if self._gate is not None and not await self._gate.wait():
            return False
        if text != self._shown:
            from nullion.messaging_adapters import retry_messaging_delivery_operation

            try:
                # One try: an app that is too busy to change a message can ask for minutes of waiting.
                await retry_messaging_delivery_operation(lambda: self._edit(self._handle, text), attempts=1, replay_safe=False,
                    retry_policy=lambda exc: "rejected" if isinstance(exc, ChangeRefused) else send_error_replay_safety(exc))
            except UnconfirmedDelivery:
                if await self._remove():
                    return False
                self._handle = None  # It may hold the whole answer.
                raise
            except Exception:
                logger.debug("Answer preview could not become the answer", exc_info=True)
                return False
        self._handle = None
        return True

    async def discard(self) -> None:
        """Remove a preview that did not become the answer. Without one, do nothing."""
        if await self._settled(1):
            await self._remove()
            return

        async def later():
            await asyncio.wait({self._draining})
            await self._remove()
        _REMOVALS.add(task := asyncio.create_task(later()))
        task.add_done_callback(_REMOVALS.discard)
