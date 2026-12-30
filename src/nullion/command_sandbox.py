"""The one macOS sandbox for commands that the model starts. It can't hold a second one, so every limit belongs here."""
from __future__ import annotations

from functools import lru_cache
import os
from pathlib import Path
import re
import socket
import sys
from urllib.parse import urlparse

from nullion.runtime_home import nullion_runtime_home

WEB_PORT_FILE = "web.port"


def closed_port(port: int) -> str:
    """The rule that closes one port. `localhost` would leave the spelling [::ffff:127.0.0.1] open, so it names every host."""
    return f'(deny network-outbound (remote ip "*:{port}"))'


def local_browser_port() -> int | None:
    """The port of the browser's own connection, or None if the browser runs on another computer.

    A port can only be closed for all hosts, and a browser elsewhere is often reached at 443, like every website.
    """
    from nullion.plugins.browser_plugin.backends.cdp_backend import cdp_endpoint_port, normalized_cdp_url

    url = normalized_cdp_url()
    return cdp_endpoint_port(url) if _on_this_computer(urlparse(url).hostname or "") else None


def _on_this_computer(host: str) -> bool:
    try:
        addresses = socket.getaddrinfo(host, 0, type=socket.SOCK_STREAM)
    except (OSError, UnicodeError):  # The second one is a malformed name.
        return True  # Nobody can tell, so its port is closed.
    for family, kind, protocol, _, address in addresses:
        try:
            with socket.socket(family, kind, protocol) as probe:
                probe.bind(address)  # Only an address of this computer can be taken.
            return True
        except OSError:
            continue
    return False


def _own_ports(home: Path) -> list[int]:
    """Where this Nullion answers: its web app, the recovery server and its browser's connection."""
    from nullion.recovery import DEFAULT_RECOVERY_PORT, DEFAULT_WEB_PORT

    ports = {DEFAULT_WEB_PORT, DEFAULT_RECOVERY_PORT}
    try:
        ports.add(int((home / WEB_PORT_FILE).read_text()))
    except (OSError, ValueError):
        pass  # The web app has not started here yet, or it uses the usual port.
    return sorted(port for port in {*ports, local_browser_port()} if port and 0 < port < 65536)


def note_web_port(port: int) -> None:
    """The chats and jobs run in other processes. They learn here where the web app answers."""
    home = nullion_runtime_home()
    home.mkdir(parents=True, exist_ok=True)
    (home / WEB_PORT_FILE).write_text(str(port))


@lru_cache(maxsize=16)
def _places(home: Path, settings: str) -> tuple[Path, Path]:
    return home.expanduser().resolve(), (Path(settings).expanduser() if settings else home / ".env").resolve()


def own_file(path: Path) -> bool:
    """Whether a resolved path is Nullion's own file, which no file tool opens: everything directly in its folder,
    its settings and their copies. Its subfolders, such as the workspaces, are for the work it does.
    """
    home, settings = _places(nullion_runtime_home(), os.environ.get("NULLION_ENV_FILE", ""))
    if path.parent == settings.parent and path.name.lower().startswith(settings.name.lower()):
        return True
    if path == home or not path.is_relative_to(home):
        return False
    first = path.relative_to(home).parts[0].lower()  # A Mac opens it in any spelling.
    return first == "config-backups" or path.parent == home and not path.is_dir()


def _pattern(path: Path) -> str:
    """The path in a sandbox rule. A character with a meaning there counts as any character."""
    return "".join(char if re.fullmatch(r"[\w/-]", char, re.ASCII) else "." if char.isascii() else ".+" for char in str(path))


def _limits(home: Path) -> str:
    """What holds for every command. `own_file` is the rule for Nullion's file tools."""
    home, settings = _places(home, os.environ.get("NULLION_ENV_FILE", ""))
    keys = " ".join(f'(regex #"^{pattern}$")' for pattern in (
        rf"{_pattern(home)}/[.]env[^/]*", rf"{_pattern(home)}/[^/]*[.]key",
        rf"{_pattern(home)}/config-backups(/.*)?", rf"{_pattern(settings)}[^/]*"))
    return ("".join(map(closed_port, _own_ports(home))) +
            f"(deny file-read* file-write* {keys})"
            f'(deny file-write* (regex #"^{_pattern(home)}(/[^/]*)?$"))')


def sandboxed(arguments: tuple[str, ...], *, without_limits: bool = False) -> tuple[str, ...]:
    """A shell command that can't answer for the person: Nullion's own pages, the browser's connection and Nullion's
    own files stay out of its reach.

    `without_limits` needs the person's yes for this one command.
    A tool that starts a sandbox of its own stops, because macOS does not put one into another.
    """
    if sys.platform != "darwin" or without_limits:
        return arguments
    return ("/usr/bin/sandbox-exec", "-p", f"(version 1)(allow default){_limits(nullion_runtime_home())}", *arguments)


def limits_note(command: str, output: str) -> str | None:
    """Said with a failed command that may have met a limit, so that it isn't tried again in other ways."""
    if sys.platform != "darwin":
        return None
    ports = _own_ports(nullion_runtime_home())
    if not re.search(r"operation not permitted|sandbox|authorization denied|readonly database", output, re.IGNORECASE) and not any(
            re.search(rf"\b{port}\b", command) for port in ports):
        return None
    return ("This may be one of Nullion's own limits. Commands can't reach Nullion's pages or the connection of its browser, "
            "read its keys and settings, change files directly in its folder, or start a program with a sandbox of its own, "
            "such as another browser. Trying another way won't help. If the request needs it, set without_limits. "
            "The person is then asked about this one command. Otherwise tell them what could not be done.")
