"""The connection to the paired phones: one line to the meeting server, and a direct encrypted channel to each phone.

The meeting server only passes sealed envelopes. Messages and files go through the direct channel, or sealed through the
server where no direct one is possible. Every message goes to ``phone_app``, and nothing here knows about chats.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable
import json
import logging
import secrets

import aiohttp
from aiortc import RTCConfiguration, RTCIceServer, RTCPeerConnection, RTCSessionDescription
from cryptography.hazmat.primitives.asymmetric import ec

from nullion.phone_envelopes import b64, envelope_key, offers_only_data, public_text, read_json, seal, session_key, unb64, unseal
from nullion.phone_store import PhoneStore, room_of

logger = logging.getLogger(__name__)
_PIECE = 12_000
_MAX_MESSAGE = 1_000_000
_CONNECT_SECONDS = 30
_FULL = 500_000
_MAX_SEALED_WAYS = 32
_MAX_PIECES = 200                # A message of the largest size has 84.
_MAX_UNFINISHED = 3              # Connections of one phone that don't work yet.
_MAX_WORK = 20                   # What one phone, or the server, may have started and not finished.
_STUN = "stun:stun.cloudflare.com:3478"      # Fixed here, so that the server can't send this computer elsewhere.


class Channel:
    """Sends messages to one phone. Without a connection they are dropped, and the next history brings them."""

    def __init__(self):
        self.peer = self.channel = None
        self._forget_parts()

    def _forget_parts(self) -> None:
        self.parts: list[str] = []
        self.size = 0

    @property
    def is_open(self) -> bool:
        return self.channel is not None and self.channel.readyState == "open"

    def send(self, message: dict) -> None:
        if not self.is_open:
            return
        whole = json.dumps(message)      # ASCII only, so a piece has as many bytes as characters.
        for at in range(0, len(whole), _PIECE):
            self.channel.send(("+" if at + _PIECE < len(whole) else ".") + whole[at:at + _PIECE])

    async def wait_for_room(self) -> bool:
        """Wait while a long file is still on its way. False if the phone left."""
        while self.is_open and self.channel.bufferedAmount > _FULL:
            await asyncio.sleep(0.05)
        return self.is_open

    def receive(self, piece) -> dict | None:
        if not isinstance(piece, str) or not piece:
            return None
        self.parts.append(piece[1:])
        self.size += len(piece)
        if self.size > _MAX_MESSAGE or len(self.parts) > _MAX_PIECES:
            self._forget_parts()
            return None
        if piece[0] == "+":
            return None
        whole = "".join(self.parts)
        self._forget_parts()
        return read_json(whole)

    def replace(self, peer, channel=None):
        """Return the older connection, which the caller closes."""
        old, self.peer, self.channel = self.peer, peer, channel
        self._forget_parts()
        return old if old is not peer else None


class SealedWay:
    """A connection whose sealed messages go through the meeting server. It looks like a direct one to ``Channel``."""

    def __init__(self, socket, to: str, phone: str, key):
        self.socket, self.to, self.phone, self.key = socket, to, phone, key
        self.readyState = "open"
        self.bufferedAmount = self.sent = self.received = 0
        self.waiting: asyncio.Queue[str] = asyncio.Queue()
        self.writer = asyncio.create_task(self._write())

    def send(self, piece: str) -> None:
        self.bufferedAmount += len(piece)
        self.waiting.put_nowait(piece)

    async def _write(self) -> None:
        try:
            while True:
                piece = await self.waiting.get()
                await self.socket.send_json({"to": self.to, "sealed": seal(
                    self.key, {"p": piece}, f"mac>phone {self.sent}".encode())})
                self.sent += 1
                self.bufferedAmount -= len(piece)
        except (aiohttp.ClientError, OSError):
            self.readyState = "closed"

    def open(self, sealed: str) -> str | None:
        """The next piece from the phone, or None if it isn't exactly that."""
        message = unseal(self.key, sealed, f"phone>mac {self.received}".encode())
        self.received += 1
        return message["p"] if message and isinstance(message.get("p"), str) else None

    async def close(self) -> None:
        self.readyState = "closed"
        self.writer.cancel()


class PhoneLink:
    def __init__(self, store: PhoneStore, server: str, on_message: Callable[[str, dict], Awaitable[None]]):
        self.store, self.server, self.on_message = store, server.rstrip("/"), on_message
        self.key, self.token = store.installation()
        self.channels: dict[str, Channel] = {}
        self.ways: dict[str, SealedWay] = {}
        self.unfinished: dict[str, list[RTCPeerConnection]] = {}
        self.online = False
        self.tasks: set[asyncio.Task] = set()
        self.busy: Counter[str] = Counter()
        self.counted: dict[asyncio.Task, str] = {}

    def start(self, work) -> asyncio.Task:
        task = asyncio.create_task(work)
        self.tasks.add(task)
        task.add_done_callback(self._ended)
        return task

    def _start_for(self, who: str, work) -> None:
        """Work that somebody else caused. Too much at once is left out, and a phone is told to send it again."""
        if self.busy[who] >= _MAX_WORK:
            work.close()
            self.send(who, {"t": "busy"})
            return
        self.busy[who] += 1
        task = self.start(work)
        self.counted[task] = who
        task.add_done_callback(self.let_go)

    def let_go(self, task: asyncio.Task | None = None) -> None:
        """This work no longer counts. A question is let go once it is saved, so "stop" and an OK get through while it runs."""
        if (who := self.counted.pop(task or asyncio.current_task(), None)) is None:
            return
        self.busy[who] -= 1
        if not self.busy[who]:
            del self.busy[who]

    def _ended(self, task: asyncio.Task) -> None:
        self.tasks.discard(task)
        if not task.cancelled() and task.exception():
            logger.error("Phone work failed", exc_info=task.exception())

    def send(self, phone: str, message: dict) -> None:
        if phone in self.channels:
            self.channels[phone].send(message)

    async def drop(self, phone: str) -> None:
        """End every connection of a phone that was removed, and tell it so."""
        channel = self.channels.pop(phone, None)
        for peer in self.unfinished.pop(phone, ()):
            self.start(peer.close())
        if channel is None or channel.peer is None:
            return
        channel.send({"t": "removed"})
        await asyncio.sleep(0.5)         # Closing at once would drop that message.
        if old := channel.replace(None):
            await old.close()
        for sender, way in tuple(self.ways.items()):
            if way.phone == phone:
                self._end_way(sender)
                if not way.socket.closed:            # The server then gives its place to others.
                    await way.socket.send_json({"to": sender, "envelope": {"refused": True}})

    async def close(self) -> None:
        for task in tuple(self.tasks):
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        peers = [channel.peer for channel in self.channels.values() if channel.peer]
        peers += [peer for unfinished in self.unfinished.values() for peer in unfinished]
        await asyncio.gather(*(peer.close() for peer in peers), return_exceptions=True)

    # ── The meeting server ─────────────────────────────────────────────────
    async def stay_online(self) -> None:
        wait = 1.0
        address = f"{self.server.replace('http', 'ws', 1)}/meet/{room_of(self.token)}"
        async with aiohttp.ClientSession() as http:
            while True:
                try:
                    async with http.ws_connect(address, heartbeat=30, max_msg_size=256 * 1024,
                                               headers={"Authorization": f"Bearer {self.token}"}) as socket:
                        self.online, wait = True, 1.0
                        logger.info("Connected to the meeting server for phones")
                        async for frame in socket:
                            if frame.type is aiohttp.WSMsgType.TEXT:
                                try:
                                    self._from_server(socket, frame.data)
                                except Exception:    # One bad message ends nothing for the others.
                                    logger.warning("A message from the meeting server could not be used", exc_info=True)
                except aiohttp.WSServerHandshakeError as error:
                    logger.info("The meeting server for phones refused this computer (%s)", error.status)
                    if error.status == 429:      # It says when it is of use again. Asking all the time would use it up further.
                        later = str((error.headers or {}).get("Retry-After") or "")
                        wait = min(max(float(later) if later.isascii() and later.isdigit() else 60.0, 60.0), 3600.0)
                except (aiohttp.ClientError, OSError) as error:
                    logger.info("The meeting server for phones is not reachable (%s)", type(error).__name__)
                self.online = False
                for way in tuple(self.ways):
                    self._end_way(way)
                # After an outage every computer comes back at a different moment.
                await asyncio.sleep(wait * (0.5 + secrets.randbelow(1000) / 1000))
                wait = min(wait * 2, 60.0)

    def _from_server(self, socket, data: str) -> None:
        if (message := read_json(data)) is None:
            return
        sender = message.get("from")
        if isinstance(ended := message.get("gone") or message.get("full"), str):
            self._end_way(ended)
        elif isinstance(message.get("sealed"), str) and isinstance(sender, str):
            self._from_way(sender, message["sealed"])        # Here and now, so that they stay in order.
        elif isinstance(message.get("envelope"), dict) and isinstance(sender, str):
            self._start_for("server", self._answer(socket, sender, message["envelope"]))

    def _from_way(self, sender: str, sealed: str) -> None:
        way = self.ways.get(sender)
        if way is None:
            return
        piece, channel = way.open(sealed), self.channels.get(way.phone)
        if piece is None or channel is None:
            self._end_way(sender)
            return
        if way.received == 1 and (old := channel.replace(way, way)):     # Only the phone itself could send this.
            self.start(old.close())
        if channel.peer is way and (whole := channel.receive(piece)) is not None:
            self._start_for(way.phone, self.on_message(way.phone, whole))

    def _end_way(self, sender: str) -> None:
        way = self.ways.pop(sender, None)
        if way is None:
            return
        channel = self.channels.get(way.phone)
        if channel is not None and channel.peer is way:
            channel.replace(None)
        self.start(way.close())

    async def _open_way(self, socket, sender: str, phone: str, sealed: str) -> str | None:
        if await asyncio.to_thread(self.store.phone, phone) is None:
            return None
        key = envelope_key(self.key, phone, "signal")
        request = unseal(key, sealed)
        if request is None or not isinstance(request.get("key"), str):
            return None
        own = ec.generate_private_key(ec.SECP256R1())
        self._end_way(sender)
        if len(self.ways) >= _MAX_SEALED_WAYS:
            self._end_way(next(iter(self.ways)))
        self.ways[sender] = SealedWay(socket, sender, phone, session_key(own, request["key"]))
        self.channels.setdefault(phone, Channel())
        return seal(key, {"id": request.get("id"), "key": public_text(own)})

    async def _answer(self, socket, sender: str, envelope: dict) -> None:
        phone, kind, sealed = envelope.get("phone"), envelope.get("kind"), envelope.get("sealed")
        if not isinstance(phone, str) or not isinstance(sealed, str):
            return
        reply = None
        try:
            # One phone has one spelling here, or a removed one could come back under another.
            if len(unb64(phone)) == 65 and b64(unb64(phone)) == phone:
                if kind == "pair":
                    reply = await asyncio.to_thread(self._pair, phone, sealed)
                elif kind == "offer":
                    reply = await self._connect(phone, sealed)
                elif kind == "session":
                    reply = await self._open_way(socket, sender, phone, sealed)
        except (ValueError, KeyError, TypeError):   # A key or an offer that is none.
            logger.info("Refused an unusable request from the meeting server")
        await socket.send_json({"to": sender, "envelope": {"sealed": reply} if reply else {"refused": True}})

    def _pair(self, phone: str, sealed: str) -> str | None:
        for secret, _user in self.store.open_codes():
            key = envelope_key(self.key, phone, "pair", unb64(secret))
            request = unseal(key, sealed)
            if request is None:
                continue
            if self.store.pair(secret, phone, str(request.get("name") or "Phone")) is None:
                return None
            logger.info("Paired a new phone")
            return seal(key, {"id": request.get("id"), "paired": True})
        return None

    async def _connect(self, phone: str, sealed: str) -> str | None:
        if await asyncio.to_thread(self.store.phone, phone) is None:
            return None
        key = envelope_key(self.key, phone, "signal")
        offer = unseal(key, sealed)
        if offer is None:
            return None
        # A refusal means that the phone isn't known here. This one is, so it goes on through the server.
        no_direct_way = seal(key, {"id": offer.get("id"), "sdp": None})
        if not isinstance(offer.get("sdp"), str) or not offers_only_data(offer["sdp"]):
            return no_direct_way
        channel = self.channels.setdefault(phone, Channel())
        peer = RTCPeerConnection(RTCConfiguration([RTCIceServer(urls=_STUN)]))
        unfinished = self.unfinished.setdefault(phone, [])
        unfinished.append(peer)
        while len(unfinished) > _MAX_UNFINISHED:
            self.start(unfinished.pop(0).close())

        @peer.on("datachannel")
        def on_channel(data_channel):
            @data_channel.on("message")
            def on_message(piece):
                if channel.peer is peer and (whole := channel.receive(piece)) is not None:
                    self._start_for(phone, self.on_message(phone, whole))

            self._is_finished(phone, peer)
            if self.channels.get(phone) is not channel:     # Removed while it connected.
                self.start(peer.close())
                return
            # Only now the older connection goes: an offer sent twice cannot end one that works. At once, because the
            # phone's first message can already be here.
            if old := channel.replace(peer, data_channel):
                self.start(old.close())

        @peer.on("connectionstatechange")
        async def on_change():
            if peer.connectionState in ("failed", "closed"):
                self._is_finished(phone, peer)
                if channel.peer is peer:
                    channel.replace(None)
                await peer.close()

        try:
            await peer.setRemoteDescription(RTCSessionDescription(offer["sdp"], "offer"))
            await peer.setLocalDescription(await peer.createAnswer())
        except Exception as error:       # Only its kind: the text can quote addresses of the phone.
            logger.info("The offer of a phone could not be used (%s)", type(error).__name__)
            self._is_finished(phone, peer)
            await peer.close()
            return no_direct_way
        self.start(self._give_up(phone, peer))
        return seal(key, {"id": offer.get("id"), "sdp": peer.localDescription.sdp})

    def _is_finished(self, phone: str, peer) -> bool:
        """Its data channel is open, or it is closed. False if that was known already."""
        waiting = self.unfinished.get(phone, [])
        if peer not in waiting:
            return False
        waiting.remove(peer)
        if not waiting:
            self.unfinished.pop(phone, None)
        return True

    async def _give_up(self, phone: str, peer) -> None:
        await asyncio.sleep(_CONNECT_SECONDS)
        if self._is_finished(phone, peer):           # Without a data channel it is of no use, also if it is connected.
            await peer.close()
