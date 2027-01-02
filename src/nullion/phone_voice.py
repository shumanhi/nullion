"""Turns a voice message from the phone into words. The sound is gone afterwards.

Whatever a phone sends is checked before anything reads it: its first bytes say what it is, not its name. The copy for
the recognizer lies in one folder of its own, which is emptied when the phone service starts, also after a crash.
"""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path
import subprocess
import tempfile
import time

from nullion.providers import audio_transcription_ready
from nullion.runtime_home import which_local_tool
from nullion.voice_messages import NotHeard, can_hear_voice, transcribed

MAX_SOUND = 8_000_000       # Bytes. Five minutes from the app are about 1.2 MB, more if the phone ignores the rate asked for.
LONGEST = 5 * 60 + 5        # Seconds. The app stops after five minutes.
# What browsers record: where its mark is, the mark, and the only reader that ffmpeg may use for it.
_KINDS = ((4, b"ftyp", "mov"), (0, b"\x1aE\xdf\xa3", "matroska"), (0, b"OggS", "ogg"))


@lru_cache(maxsize=1)
def _tool(name: str, _minute: int) -> str:
    return which_local_tool(name)


def can_take_voice(registry: object | None) -> bool:
    """Whether the phone may offer its microphone. Asked with every look at the chat, so the computer isn't searched each time."""
    return can_hear_voice(registry) and bool(_tool("ffmpeg", int(time.time() // 60))) and audio_transcription_ready()


def words_of(registry: object | None, principal: str, sound: Path, folder: Path) -> str | None:
    """What was said, or None if there are no words or this is no voice message. NotHeard if another try can help."""
    with sound.open("rb") as file:
        start = file.read(16)
    kind = next((reader for at, mark, reader in _KINDS if start[at:].startswith(mark)), None)
    if kind is None or sound.stat().st_size > MAX_SOUND:
        return None
    folder.mkdir(mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=folder) as place:
        wav = Path(place) / "voice.wav"
        try:
            subprocess.run(
                [which_local_tool("ffmpeg"), "-nostdin", "-v", "error", "-protocol_whitelist", "file", "-f", kind, "-i", str(sound), "-map", "0:a:0",
                 "-t", str(LONGEST), "-ar", "16000", "-ac", "1", "-c:a", "pcm_s16le", str(wav)],
                capture_output=True, check=True, timeout=60)
        except (OSError, subprocess.SubprocessError) as error:
            raise NotHeard from error
        return transcribed(str(wav), registry=registry, principal_id=principal)
