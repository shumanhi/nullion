"""What strangers and a paired phone can make the connection do. Only the network is made up."""
import asyncio
import json
import os
import sys

import pytest

from nullion.phone_libraries import PhoneLibrariesProblem
from tests.test_phone_app import runtime, store  # noqa: F401

NESTED = '{"a":' + "[" * 200_000 + "]" * 200_000 + "}"


@pytest.fixture
def link(store):  # noqa: F811
    try:
        from nullion.phone_libraries import fetch_libraries, load_libraries
        if "aiortc" not in sys.modules:
            if os.environ.get("NULLION_RUN_E2E") == "1":
                fetch_libraries()
            load_libraries()
        from nullion.phone_link import PhoneLink
    except (ImportError, PhoneLibrariesProblem):
        pytest.skip("the packages of the phone connection are not here")

    async def on_message(phone, message):
        await on_message.work(phone, message)
    link = PhoneLink(store, "https://phone.example", on_message)
    link.work = on_message
    return link


class Socket:
    closed = False

    def __init__(self):
        self.sent = []

    async def send_json(self, message):
        self.sent.append(message)


def test_deeply_nested_messages_are_ignored(link):
    from nullion.phone_envelopes import read_json
    from nullion.phone_link import Channel

    for text in (NESTED, "[]", "1", "null", "{", "", '"x"'):
        assert read_json(text) is None
        link._from_server(Socket(), text)
    channel = Channel()
    assert channel.receive("." + NESTED) is None and channel.receive('.{"t":"ping"}') == {"t": "ping"}


def test_endless_pieces_are_thrown_away():
    pytest.importorskip("aiohttp")
    try:
        from nullion.phone_link import _MAX_MESSAGE, _MAX_PIECES, Channel
    except ImportError:
        pytest.skip("the packages of the phone connection are not here")
    channel = Channel()
    for _ in range(_MAX_PIECES * 3):
        assert channel.receive("+x") is None
        assert len(channel.parts) <= _MAX_PIECES
    channel._forget_parts()
    for _ in range(300):
        channel.receive("+" + "x" * 12_000)
        assert channel.size <= _MAX_MESSAGE + 12_001


def test_one_phone_cannot_start_endless_work(link):
    from nullion.phone_link import _MAX_WORK

    async def run():
        go, started = asyncio.Event(), []

        async def work(phone, _message):
            started.append(phone)
            await go.wait()
        link.work.work = work
        for _ in range(_MAX_WORK * 2):
            link._start_for("a", link.on_message("a", {}))
        link._start_for("b", link.on_message("b", {}))
        await asyncio.sleep(0)
        assert started.count("a") == _MAX_WORK and started.count("b") == 1
        go.set()
        await asyncio.sleep(0.01)
        link._start_for("a", link.on_message("a", {}))
        await asyncio.sleep(0)
        assert started.count("a") == _MAX_WORK + 1
    asyncio.run(run())


def test_a_question_that_is_saved_holds_nothing_back(link):
    from nullion.phone_link import _MAX_WORK

    async def run():
        go, passed, told = asyncio.Event(), [], []

        async def work(phone, message):
            if message.get("saved"):
                link.let_go()
                await go.wait()
            elif message:
                passed.append(message)
            else:
                await go.wait()
        link.work.work = work
        link.send = lambda phone, message: told.append((phone, message))
        for _ in range(_MAX_WORK * 2):
            link._start_for("a", link.on_message("a", {"saved": True}))
            await asyncio.sleep(0)       # One after the other, as they come in.
        assert not link.busy and not told
        link._start_for("a", link.on_message("a", {"t": "decide"}))
        await asyncio.sleep(0.01)
        assert passed == [{"t": "decide"}]
        for _ in range(_MAX_WORK + 1):
            link._start_for("a", link.on_message("a", {}))
        assert told == [("a", {"t": "busy"})]            # So the phone sends it again.
        go.set()
        await asyncio.sleep(0.01)
        assert not link.busy and not link.counted
    asyncio.run(run())


def test_a_computer_waits_as_long_as_the_server_says(link, monkeypatch):
    import aiohttp

    from nullion import phone_link

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            pass

        def ws_connect(self, *_args, **_options):
            raise aiohttp.WSServerHandshakeError(None, (), status=429, headers={"Retry-After": self.later})
    waits, real = [], asyncio.sleep

    async def sleep(seconds):
        waits.append(seconds)
        if len(waits) > 1:
            raise asyncio.CancelledError
        await real(0)
    monkeypatch.setattr(phone_link.aiohttp, "ClientSession", Session)
    monkeypatch.setattr(phone_link.asyncio, "sleep", sleep)
    for later, shortest, longest in (("40000", 1800, 5400), ("5", 30, 90), ("nonsense", 30, 90)):
        Session.later = later
        waits.clear()
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(link.stay_online())
        assert all(shortest <= wait <= longest for wait in waits)


def test_connections_that_never_open_are_given_up(link, monkeypatch):
    from nullion import phone_link

    async def run():
        peers = []

        class Peer:
            def __init__(self, *_):
                self.is_closed, self.localDescription = False, type("D", (), {"sdp": "answer"})
                peers.append(self)

            def on(self, _name):
                return lambda function: function

            async def setRemoteDescription(self, _):
                pass
            setLocalDescription = setRemoteDescription

            async def createAnswer(self):
                pass

            async def close(self):
                self.is_closed = True
        monkeypatch.setattr(phone_link, "RTCPeerConnection", Peer)
        monkeypatch.setattr(phone_link, "RTCSessionDescription", lambda *_: None)
        monkeypatch.setattr(phone_link, "_CONNECT_SECONDS", 0.05)
        monkeypatch.setattr(phone_link, "envelope_key", lambda *_: None)
        monkeypatch.setattr(phone_link, "unseal", lambda *_: {"id": "1", "sdp": "x"})
        monkeypatch.setattr(phone_link, "offers_only_data", lambda _: True)
        monkeypatch.setattr(phone_link, "seal", lambda _key, body: json.dumps(body))
        for _ in range(5):
            assert await link._connect("key-admin", "sealed")
        await asyncio.sleep(0)
        assert [peer.is_closed for peer in peers] == [True, True, False, False, False]
        await asyncio.sleep(0.15)
        assert all(peer.is_closed for peer in peers) and not link.unfinished
    asyncio.run(run())


def test_another_spelling_of_a_key_is_refused(link, store):  # noqa: F811
    from nullion.phone_envelopes import load_private_key, new_private_key, public_text

    async def run():
        phone = public_text(load_private_key(new_private_key()))
        for spelling in (phone + "=", phone[:-1] + "+", "x", ""):
            socket = Socket()
            await link._answer(socket, "s1", {"phone": spelling, "kind": "offer", "sealed": "x"})
            assert socket.sent == [{"to": "s1", "envelope": {"refused": True}}]
    asyncio.run(run())
