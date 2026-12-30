"""What the Nullion window keeps between two openings: its place, its size, light or dark, and the size of the text."""
from __future__ import annotations

import json
from pathlib import Path
import threading


class WindowState:
    def __init__(self, path: Path) -> None:
        self._path = path
        self._lock = threading.Lock()
        try:
            saved = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            saved = {}
        self._values: dict[str, object] = saved if isinstance(saved, dict) else {}

    @property
    def theme(self) -> str:
        """light, dark, or nothing for the choice of the computer."""
        theme = self._values.get("theme")
        return theme if theme in ("light", "dark") else ""

    @property
    def zoom(self) -> float:
        zoom = self._values.get("zoom")
        return float(zoom) if isinstance(zoom, (int, float)) and 0.9 <= zoom <= 1.6 else 1.0

    @property
    def mac_frame(self) -> str:
        """Written and read by macOS itself, which also moves a window back whose screen is gone."""
        frame = self._values.get("mac_frame")
        return frame if isinstance(frame, str) else ""

    def bounds(self, screens: list) -> tuple[int, int, int, int] | None:
        """x, y, width and height for Windows and Linux, or None if the title bar could no longer be reached."""
        saved = self._values.get("bounds")
        if not (isinstance(saved, list) and len(saved) == 4 and all(type(value) is int for value in saved)):
            return None
        x, y, width, height = saved
        if width < 200 or height < 100:
            return None
        middle = x + width // 2
        for screen in screens:
            if screen.x <= middle < screen.x + screen.width and screen.y <= y < screen.y + screen.height - 40:
                return x, y, width, height
        return None

    def keep(self, **values: object) -> None:
        with self._lock:
            if all(self._values.get(name) == value for name, value in values.items()):
                return
            self._values.update(values)
            fresh = self._path.with_name(f".{self._path.name}.new")
            try:
                fresh.write_text(json.dumps(self._values), encoding="utf-8")
                fresh.replace(self._path)
            except OSError:
                pass  # The window works, it only opens in its usual place next time.
