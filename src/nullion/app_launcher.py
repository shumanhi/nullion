"""The Nullion icon in Applications, the Start menu or the app menu of Linux.

The installer and every update run ``install``. The icon only opens ``nullion.webview_app`` with the Python of this
installation, so an update never has to change it, and going back to an older version keeps it working.
"""
from __future__ import annotations

import io
import logging
import os
from pathlib import Path
import plistlib
import shlex
import shutil
import subprocess
import sys

log = logging.getLogger(__name__)
_BUNDLE_ID = "ai.nullion.desktop"
_HOME_KEY = "NullionHome"
_SHORTCUT_SCRIPT = """$ErrorActionPreference = 'Stop'
$link = (New-Object -ComObject WScript.Shell).CreateShortcut($env:NULLION_LINK)
$link.TargetPath = $env:NULLION_LINK_TARGET
$link.Arguments = $env:NULLION_LINK_ARGUMENTS
$link.WorkingDirectory = $env:NULLION_LINK_FOLDER
$link.IconLocation = $env:NULLION_LINK_ICON
$link.Description = 'Open Nullion'
$link.Save()"""


def _is_main_installation(home: Path) -> bool:
    """Stage, test and trial installations get no icon, because it would open the wrong Nullion."""
    return home.resolve() == (Path.home() / ".nullion").resolve()


def _application_folders() -> list[Path]:
    """Someone without administrator rights can only write to the folder of their own account."""
    if chosen := os.environ.get("NULLION_APPLICATIONS_DIR"):
        return [Path(chosen).expanduser()]
    return [Path("/Applications"), Path.home() / "Applications"]


def _bundle_home(app: Path) -> Path | None:
    """The installation that an app opens, or None if we didn't make this app."""
    try:
        info = plistlib.loads((app / "Contents" / "Info.plist").read_bytes())
    except (OSError, ValueError, plistlib.InvalidFileException):
        return None
    home = info.get(_HOME_KEY)
    return Path(home) if info.get("CFBundleIdentifier") == _BUNDLE_ID and isinstance(home, str) else None


def mac_app(home: Path) -> Path | None:
    """The app that opens this installation, if there is one."""
    if sys.platform != "darwin" or not _is_main_installation(home):
        return None
    return next((app for folder in _application_folders() if _bundle_home(app := folder / "Nullion.app") == home), None)


def window_data(home: Path) -> list[Path]:
    """What macOS keeps for the window of this installation, outside of its folder."""
    if not mac_app(home):
        return []
    library = home.parent / "Library"
    return [folder for part in ("WebKit", "Caches") if (folder := library / part / _BUNDLE_ID).is_dir()]


def icon_image(size: int, *, margin: bool = False):
    """The picture from assets/nullion-assistant-avatar.svg with round corners. Mac icons also have a margin around it."""
    from PIL import Image, ImageDraw
    from nullion.picture_files import open_picture

    picture = open_picture(Path(__file__).with_name("assets") / "nullion-app-icon.png").convert("RGBA")
    corners = Image.new("L", picture.size, 0)
    edge = picture.width - 1
    ImageDraw.Draw(corners).rounded_rectangle((0, 0, edge, edge), radius=round(picture.width * 0.225), fill=255)
    picture.putalpha(corners)
    body = round(size * 824 / 1024) if margin else size  # Apple's measure
    icon = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    icon.paste(picture.resize((body, body), Image.Resampling.LANCZOS), ((size - body) // 2,) * 2)
    return icon


def _bundle_files(home: Path) -> dict[str, bytes]:
    icon = io.BytesIO()
    icon_image(1024, margin=True).save(icon, format="ICNS")
    scripts = home / "venv" / "bin"
    values = {
        "NULLION_HOME": str(home),
        "NULLION_ENV_FILE": str(home / ".env"),
        "PATH": f"{scripts}:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    }
    script = "\n".join([
        "#!/bin/sh",
        *(f"export {name}={shlex.quote(value)}" for name, value in values.items()),
        # Without this, macOS shows some Pythons as an app of their own, with their own icon in the Dock.
        'export CFProcessPath="$0"',
        f"cd {shlex.quote(str(home))} || exit 1",
        f'exec {shlex.quote(str(scripts / "python"))} -m nullion.webview_app --browser-fallback "$@"',
        "",
    ])
    info = {
        "CFBundleIdentifier": _BUNDLE_ID,
        "CFBundleName": "Nullion",
        "CFBundleDisplayName": "Nullion",
        "CFBundleExecutable": "Nullion",
        "CFBundleIconFile": "Nullion",
        "CFBundlePackageType": "APPL",
        "CFBundleShortVersionString": "1.0",
        "CFBundleVersion": "1",
        "NSHighResolutionCapable": True,
        # The window shows the page of the local web app over plain http.
        "NSAppTransportSecurity": {"NSAllowsLocalNetworking": True},
        _HOME_KEY: str(home),
    }
    return {
        "Contents/Info.plist": plistlib.dumps(info),
        "Contents/MacOS/Nullion": script.encode(),
        "Contents/Resources/Nullion.icns": icon.getvalue(),
    }


def _same(app: Path, files: dict[str, bytes]) -> bool:
    try:
        return all((app / name).read_bytes() == content for name, content in files.items())
    except OSError:
        return False


def _install_mac_app(home: Path) -> Path | None:
    files = _bundle_files(home)
    current = mac_app(home)
    if current and _same(current, files):
        return current  # macOS may ask before one program changes another app, so an equal one stays as it is.
    for folder in [current.parent] if current else _application_folders():
        app = folder / "Nullion.app"
        if app.exists() and app != current:
            continue  # Someone else's app, or the one of another account.
        try:
            for name, content in files.items():
                target = app / name
                target.parent.mkdir(parents=True, exist_ok=True)
                fresh = target.with_name(f".{target.name}.new")
                fresh.write_bytes(content)
                fresh.chmod(0o755 if name.startswith("Contents/MacOS/") else 0o644)
                fresh.replace(target)
            os.utime(app)  # Finder and the Dock look at this date before they load the icon again.
        except OSError as exc:
            log.warning("The Nullion app could not be written to %s: %s", folder, exc)
            if not current:
                shutil.rmtree(app, ignore_errors=True)
            continue
        return app
    return None


def _windows_shortcut() -> Path:
    data = os.environ.get("APPDATA") or str(Path.home() / "AppData" / "Roaming")
    return Path(data) / "Microsoft" / "Windows" / "Start Menu" / "Programs" / "Nullion.lnk"


def _install_windows_shortcut(home: Path, icon: str) -> Path | None:
    link = _windows_shortcut()
    link.parent.mkdir(parents=True, exist_ok=True)
    values = {
        "NULLION_LINK": str(link),
        # pythonw opens no console window.
        "NULLION_LINK_TARGET": str(home / "venv" / "Scripts" / "pythonw.exe"),
        "NULLION_LINK_ARGUMENTS": subprocess.list2cmdline(
            ["-m", "nullion.webview_app", "--browser-fallback", "--env-file", str(home / ".env")]),
        "NULLION_LINK_FOLDER": str(home),
        "NULLION_LINK_ICON": icon,
    }
    made = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", _SHORTCUT_SCRIPT],
                          env={**os.environ, **values}, capture_output=True, text=True, timeout=20,
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    if made.returncode != 0:
        log.warning("The Start menu entry could not be made: %s", (made.stderr or made.stdout).strip())
        return None
    return link


def _linux_entry() -> Path:
    data = os.environ.get("XDG_DATA_HOME") or str(Path.home() / ".local" / "share")
    return Path(data) / "applications" / "nullion.desktop"


def _desktop_entry_argument(value: str) -> str:
    for special in ("\\", '"', "`", "$"):
        value = value.replace(special, "\\" + special)
    return '"' + value.replace("\\", "\\\\").replace("%", "%%") + '"'


def _install_linux_entry(home: Path, icon: str) -> Path:
    command = [str(home / "venv" / "bin" / "python"), "-m", "nullion.webview_app", "--browser-fallback",
               "--env-file", str(home / ".env")]
    entry = _linux_entry()
    entry.parent.mkdir(parents=True, exist_ok=True)
    entry.write_text("\n".join([
        "[Desktop Entry]", "Type=Application", "Name=Nullion", "Comment=Open Nullion",
        "Exec=" + " ".join(map(_desktop_entry_argument, command)),
        "Icon=" + icon.replace("\\", "\\\\"), "Terminal=false", "Categories=Utility;", ""]), encoding="utf-8")
    return entry


def install(home: Path) -> Path | None:
    """Make the icon, or bring it up to date. Returns where it is. A failure never stops an install or an update."""
    if not _is_main_installation(home):
        return None
    try:
        if sys.platform == "darwin":
            return _install_mac_app(home)
        from nullion.webview_app import _webview_icon_path

        icon = _webview_icon_path(home)
        return _install_windows_shortcut(home, icon) if os.name == "nt" else _install_linux_entry(home, icon)
    except Exception:
        log.warning("The Nullion icon could not be made.", exc_info=True)
        return None


def installed(home: Path) -> Path | None:
    """The icon of this installation, if there is one."""
    if sys.platform == "darwin":
        return mac_app(home)
    if not _is_main_installation(home):
        return None
    entry = _windows_shortcut() if os.name == "nt" else _linux_entry()
    return entry if entry.exists() else None
