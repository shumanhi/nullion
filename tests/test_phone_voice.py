"""A voice message from the phone: checked before anything reads it, gone afterwards, and never lost on the way."""
import asyncio
import os
import threading
import time

import pytest

from nullion import phone_voice, providers
from nullion.tools import ToolRegistry, register_media_plugin
from nullion.voice_messages import NotHeard
from tests.test_phone_app import FILE, chat, phone_app, put, runtime, store  # noqa: F401

SOUND = b"\x00\x00\x00\x1cftypiso5" + b"\x00" * 30
SAID = {"t": "say", "id": "phone:1", "text": "", "voice": True, "files": [
    {"file": FILE, "name": "voice.m4a", "type": "audio/mp4", "size": len(SOUND)}]}


@pytest.fixture
def converted(tmp_path, monkeypatch):
    """Stands in for ffmpeg. Returns what it was asked to do."""
    asked, tool = tmp_path / "asked", tmp_path / "ffmpeg"
    tool.write_text(f'#!/bin/sh\necho "$@" >> {asked}\nfor last; do :; done\necho sound > "$last"\n')
    tool.chmod(0o755)
    phone_voice._tool.cache_clear()
    monkeypatch.setattr(phone_voice, "which_local_tool", lambda name: str(tool))
    yield lambda: asked.read_text().splitlines() if asked.exists() else []
    phone_voice._tool.cache_clear()


def hears(runtime, hear):  # noqa: F811
    runtime.active_tool_registry = register_media_plugin(ToolRegistry(), audio_transcriber=hear)


def left(store):  # noqa: F811
    return list(store.sounds.rglob("*")) if store.sounds.exists() else []


@pytest.mark.parametrize("sound", [b"#EXTM3U\n/etc/hosts\n", b"RIFF\x00\x00\x00\x00WAVEfmt ", b"", SOUND + b"\x00" * phone_voice.MAX_SOUND])
def test_other_content_and_too_much_of_it_reach_no_reader(tmp_path, converted, sound):
    (tmp_path / "voice.m4a").write_bytes(sound)
    assert phone_voice.words_of(None, "telegram_chat", tmp_path / "voice.m4a", tmp_path / "sounds") is None and not converted()


def test_the_reader_is_bound_to_the_kind_and_to_five_minutes(tmp_path, converted):
    (tmp_path / "voice.ogg").write_bytes(SOUND)            # The name says something else.
    with pytest.raises(NotHeard):
        phone_voice.words_of(None, "telegram_chat", tmp_path / "voice.ogg", tmp_path / "sounds")
    asked, = converted()
    assert "-protocol_whitelist file -f mov -i" in asked and f"-t {phone_voice.LONGEST} " in asked


def test_the_phone_keeps_its_sound_until_the_words_are_saved(runtime, store, converted):  # noqa: F811
    app, go, begun = phone_app(runtime, store), threading.Event(), threading.Event()

    def hear(path, _language):
        begun.set()
        assert go.wait(20)
        return {"text": "Turn it on"}
    hears(runtime, hear)
    assert put(app, "admin", SOUND, 0, size=len(SOUND)) == {"have": len(SOUND)}

    async def say():
        first = asyncio.create_task(app.from_phone("key-admin", SAID))
        assert await asyncio.to_thread(begun.wait, 20)
        await app.from_phone("key-admin", SAID)            # The phone was away for a moment and sends it again.
        assert not app.link.got("admin", "got") and len(list(store.uploads.glob("*/*"))) == 1 and chat("admin") == []
        go.set()
        await first
    asyncio.run(say())
    assert app.link.got("admin", "got") == [{"t": "got", "id": "phone:1"}] and chat("admin")[0] == ("user", "Turn it on")
    assert len(converted()) == 1 and not left(store) and not list(store.uploads.glob("*/*"))
    asyncio.run(app.from_phone("key-admin", SAID))         # It missed the receipt.
    assert len(app.link.got("admin", "got")) == 2 and len(converted()) == 1


def test_after_a_crash_the_sound_is_gone_and_the_message_starts_anew(runtime, store, converted):  # noqa: F811
    from nullion.phone_chat import close_interrupted_requests

    app = phone_app(runtime, store)
    hears(runtime, lambda path, _language: {"text": "Turn it on"})
    put(app, "admin", SOUND, 0, size=len(SOUND))
    put(app, "member_ana", b"ordinary", 0, size=8)
    store.begin("phone:1", "admin")
    (store.sounds / "tmp1").mkdir(parents=True)
    (store.sounds / "tmp1" / "voice.wav").write_bytes(b"sound")
    close_interrupted_requests(store)
    assert not left(store) and chat("admin") == [] and len(list(store.uploads.glob("*/*"))) == 2
    asyncio.run(app.from_phone("key-admin", SAID))
    assert chat("admin")[0] == ("user", "Turn it on") and app.link.got("admin", "got")
    assert [path.read_bytes() for path in store.uploads.glob("*/*")] == [b"ordinary"]


def test_what_could_not_be_heard_stays_with_the_phone(runtime, store, converted):  # noqa: F811
    app, answers = phone_app(runtime, store), [RuntimeError("The provider is down"), {"text": "Turn it on"}]

    def hear(path, _language):
        if isinstance(answer := answers.pop(0), Exception):
            raise answer
        return answer
    hears(runtime, hear)
    for _ in range(2):
        assert put(app, "admin", SOUND, 0, size=len(SOUND)) == {"have": len(SOUND)}
        asyncio.run(app.from_phone("key-admin", SAID))
        assert not left(store) and not list(store.uploads.glob("*/*"))
        if answers:
            assert app.link.got("admin", "unheard") == [{"t": "unheard", "id": "phone:1"}]
            assert chat("admin") == [] and not app.link.got("admin", "got")
    assert chat("admin")[0] == ("user", "Turn it on") and len(app.link.got("admin", "got")) == 1


@pytest.mark.parametrize("failures", [1, 4])
@pytest.mark.parametrize("files", [0, 1])
def test_a_message_that_could_not_be_saved_runs_once_and_is_named_once(runtime, store, monkeypatch, failures, files):  # noqa: F811
    from nullion import phone_chat

    app, real, tries = phone_app(runtime, store), phone_chat.save_phone_message, []

    def save(store, user_id, role, *args, **options):
        if role == "user":
            tries.append(role)
            if len(tries) <= failures:
                raise OSError("No space left")
        return real(store, user_id, role, *args, **options)
    monkeypatch.setattr(phone_chat, "save_phone_message", save)
    said = {"t": "say", "id": "phone:1", "text": "Turn it on"}
    if files:
        said["files"] = [{"file": FILE, "name": "notes.txt", "type": "text/plain", "size": 3}]
        put(app, "admin", b"abc", 0, size=3)
    for _ in range(failures):                                # Now and with every new connection.
        asyncio.run(app.from_phone("key-admin", said))
        assert chat("admin") == [("bot", phone_chat.NOT_SAVED)] and not app.link.got("admin", "got")
    assert "again by itself" in phone_chat.NOT_SAVED and "try again" not in phone_chat.NOT_SAVED.lower()
    for _ in range(2):
        asyncio.run(app.from_phone("key-admin", said))
    assert [role for role, _ in chat("admin")] == ["bot", "user", "bot"] and len(app.link.got("admin", "got")) == 2


def test_a_recording_thrown_away_halfway_is_gone_from_the_computer(runtime, store):  # noqa: F811
    app = phone_app(runtime, store)
    for user_id in ("admin", "member_ana"):
        put(app, user_id, b"abc", 0, size=6)
    for files in ("no list", [None, 7, "../../phone.db", "*"], [FILE] * 11):
        asyncio.run(app.from_phone("key-admin", {"t": "drop", "files": files}))
    assert len(list(store.uploads.glob("*/*"))) == 2 and store.path.exists()
    asyncio.run(app.from_phone("key-admin", {"t": "drop", "files": [FILE]}))
    assert put(app, "member_ana", b"", 0, size=6) == {"have": 3} and len(list(store.uploads.glob("*/*"))) == 1


def test_old_sounds_go_at_every_start_and_when_the_phone_app_is_switched_off(store, tmp_path):  # noqa: F811
    from nullion.phone_service import PhoneService

    def leave():
        for name, age in (("old", 3700), ("new", 60)):
            (store.sounds / name).mkdir(parents=True, exist_ok=True)
            (store.sounds / name / "voice.wav").write_bytes(b"sound")
            os.utime(store.sounds / name, (time.time() - age,) * 2)
        for name, age in (("old", 90000), ("new", 80000)):
            (store.uploads / "phone").mkdir(parents=True, exist_ok=True)
            (store.uploads / "phone" / name).write_bytes(b"part")
            os.utime(store.uploads / "phone" / name, (time.time() - age,) * 2)

    def kept():
        return [[place.name for place in folder.iterdir()] for folder in (store.sounds, store.uploads / "phone")]
    leave()
    service = PhoneService(checkpoint=tmp_path / "runtime.db", env_file=tmp_path / ".env")
    assert kept() == [["new"], ["new"]]
    leave()
    service.stop()
    assert kept() == [["new"], ["new"]]


def test_one_voice_message_is_read_at_a_time(runtime, store, converted):  # noqa: F811
    app, now, most = phone_app(runtime, store), [], []

    def hear(path, _language):
        now.append(path)
        most.append(len(now))
        time.sleep(0.2)
        now.remove(path)
        return {"text": "[BLANK_AUDIO]"}
    hears(runtime, hear)
    for user_id in ("admin", "member_ana", "member_ben"):
        put(app, user_id, SOUND, 0, size=len(SOUND))

    async def say():
        await asyncio.gather(*(app.from_phone(f"key-{user_id}", {**SAID, "id": f"phone:{user_id}"})
                               for user_id in ("admin", "member_ana", "member_ben")))
    asyncio.run(say())
    assert most == [1, 1, 1] and [role for role, _ in chat("member_ben")] == ["user", "bot"]


def test_the_microphone_is_offered_only_if_something_can_hear(monkeypatch, converted):
    registry, here = register_media_plugin(ToolRegistry(), audio_transcriber=lambda *_: {}), set()
    for name in ("COMMAND", "PROVIDER", "MODEL", "ENABLED"):
        monkeypatch.delenv(f"NULLION_AUDIO_TRANSCRIBE_{name}", raising=False)
    for name in ("NULLION_MEDIA_OPENAI_API_KEY", "NULLION_OPENAI_API_KEY", "OPENAI_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(providers, "_which_local_tool", lambda name: name if name in here else "")
    assert not phone_voice.can_take_voice(registry)
    here.add("whisper-cli")
    assert phone_voice.can_take_voice(registry) and not phone_voice.can_take_voice(ToolRegistry())
    monkeypatch.setenv("NULLION_AUDIO_TRANSCRIBE_PROVIDER", "openai")
    monkeypatch.setenv("NULLION_AUDIO_TRANSCRIBE_MODEL", "a-model")
    assert not phone_voice.can_take_voice(registry)        # It would go to a provider that has no key.
    monkeypatch.setenv("NULLION_MEDIA_OPENAI_API_KEY", "test")
    assert phone_voice.can_take_voice(registry)
    phone_voice._tool.cache_clear()
    monkeypatch.setattr(phone_voice, "which_local_tool", lambda name: "")
    assert not phone_voice.can_take_voice(registry)
