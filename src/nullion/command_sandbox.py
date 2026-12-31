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
    its settings and their copies, and the packages of the phone app. Its other subfolders, such as the workspaces, are for the work it does.
    """
    home, settings = _places(nullion_runtime_home(), os.environ.get("NULLION_ENV_FILE", ""))
    if path.parent == settings.parent and path.name.lower().startswith(settings.name.lower()):
        return True
    if path == home or not path.is_relative_to(home):
        return False
    first = path.relative_to(home).parts[0].lower()  # A Mac opens it in any spelling.
    return first in ("config-backups", "phone-libraries") or path.parent == home and not path.is_dir()


def _pattern(path: Path) -> str:
    """The path in a sandbox rule. A character with a meaning there counts as any character."""
    return "".join(char if re.fullmatch(r"[\w/-]", char, re.ASCII) else "." if char.isascii() else ".+" for char in str(path))


def _own_patterns(home: Path) -> tuple[list[str], str]:
    """The files that no command reads or writes, and those that none writes. `own_file` is the rule for Nullion's file tools."""
    home, settings = _places(home, os.environ.get("NULLION_ENV_FILE", ""))
    return [f"^{pattern}$" for pattern in (
        rf"{_pattern(home)}/[.]env[^/]*", rf"{_pattern(home)}/[^/]*[.]key",
        rf"{_pattern(home)}/config-backups(/.*)?", rf"{_pattern(settings)}[^/]*")], rf"^{_pattern(home)}(/[^/]*|/phone-libraries/.*)?$"


def _limits(home: Path) -> str:
    """What holds for every command."""
    patterns, own = _own_patterns(home)
    keys = " ".join(f'(regex #"{pattern}")' for pattern in patterns)
    return ("".join(map(closed_port, _own_ports(home))) +
            f"(deny file-read* file-write* {keys})"
            f'(deny file-write* (regex #"{own}"))')


def sandboxed(arguments: tuple[str, ...], *, without_limits: bool = False) -> tuple[str, ...]:
    """A shell command that can't answer for the person: Nullion's own pages, the browser's connection and Nullion's
    own files stay out of its reach.

    `without_limits` needs the person's yes for this one command.
    A tool that starts a sandbox of its own stops, because macOS does not put one into another.
    """
    if sys.platform != "darwin" or without_limits:
        return arguments
    return ("/usr/bin/sandbox-exec", "-p", f"(version 1)(allow default){_limits(nullion_runtime_home())}", *arguments)


# What programs write when the system refuses something. The first kind is a protection, the second the permissions of a file.
_PROTECTED = r"operation not permitted|authorization denied"
_NO_PERMISSION = r"permission denied|access is denied|access to the path .+ is denied|\[winerror 5\]|unauthorizedaccess"
# macOS puts no sandbox into another. The bare word can be the name of any folder.
_SECOND_SANDBOX = r"sandbox_apply|sandbox_init|sandbox initialization failed"
_APP_CONTROL = {"(-1743)": "Automation", "(-25211)": "Accessibility"}  # The numbers of macOS are the same in every language.


def refusal(command: str, output: str, *, cwd: Path | None = None, own_limits: bool = True, remote: bool = False) -> dict[str, object]:
    """Who refused something to a failed command: Nullion, the system or nobody that can be told.

    Nullion's own limits are named only if the refused file or address is one of them. `remote` is a command that also
    reaches other computers: a missing permission may be meant there, and only a file in the person's folder is surely here.
    """
    own_limits = own_limits and sys.platform == "darwin"
    last = output.splitlines()[-50:]
    if own_limits and (_names_own_port(command) or any(
            _names_own_port(line) for line in last if re.search(rf"{_PROTECTED}|\bEPERM\b", line, re.IGNORECASE))):
        return {"nullion_limits": _OWN_LIMIT}
    for code, page in _APP_CONTROL.items():
        if code in output and sys.platform == "darwin":
            return _blocked("macOS doesn't let Nullion control another app here, so the last command wasn't completed. "
                            f"You can allow it on your Mac in System Settings → Privacy & Security → {page}.")
    kinds = _PROTECTED if remote else f"{_PROTECTED}|{_NO_PERMISSION}"
    lines = [(line, found) for line in last if (found := re.search(kinds, line, re.IGNORECASE))]
    named = [(path, found[0]) for line, found in lines if (path := _refused_path(line, found, cwd))]
    if own_limits and (any(_own(path) for path, _ in named) or any(re.search(_SECOND_SANDBOX, line, re.IGNORECASE) for line, _ in lines)
                       or not named and (lines or "readonly database" in output.lower())
                       and any(map(_own, _paths(command, cwd)))):
        return {"nullion_limits": _OWN_LIMIT}
    if remote:
        named = [(path, words) for path, words in named if path.is_relative_to(Path.home())]
    for path, words in named:
        protected = re.fullmatch(_PROTECTED, words, re.IGNORECASE) is not None
        if protected or not os.access(path, os.R_OK | os.W_OK):  # Else it only isn't a program, for example.
            return _blocked(_where_to_allow(path.name or str(path), protected))
    if named or not lines:
        return {}
    if sys.platform == "win32" and not remote:  # Many programs there name no file.
        return _blocked(_where_to_allow("", False))
    if not any(re.fullmatch(_PROTECTED, found[0], re.IGNORECASE) for _, found in lines):
        return {}
    return _blocked("Something that the last command needed was refused, so it wasn't completed. I can't tell whether "
                    + ("this computer or the other one did that." if remote else
                       "the system or one of Nullion's own limits did that." if own_limits else "a permission of the system is missing."),
                    known=False)


_OWN_LIMIT = (
    "This is one of Nullion's own limits. Commands can't reach Nullion's pages or the connection of its browser, "
    "read its keys and settings, change files directly in its folder or the packages of its phone app, or start a program with a sandbox of its own, "
    "such as another browser. Trying another way won't help. If the request needs it, set without_limits. "
    "The person is then asked about this one command. Otherwise tell them what could not be done.")


def _blocked(told: str, *, known: bool = True) -> dict[str, object]:
    return {"system_block": {"told": told, "note": (
        ("Nullion did not refuse this, so without_limits won't help. " if known else "It isn't known who refused this. ") + "Don't look for a way around it, and change no permissions "
        "yourself. Tell the person what you couldn't do, why, and where they can allow it.")}}


def _where_to_allow(name: str, protected: bool) -> str:
    what = f"“{name}”" if name else "something it needed"
    if sys.platform == "win32":
        return (f"Windows didn't let the last command use {what}, so it wasn't completed. An administrator of this PC can allow it "
                "in the properties of the file or folder, under Security. If Controlled folder access is on, it is in Windows "
                "Security → Virus & threat protection → Ransomware protection.")
    if sys.platform == "darwin" and protected:
        return (f"macOS didn't let the last command use {what}, so it wasn't completed. For your own data, you can allow it on your Mac "
                "in System Settings → Privacy & Security, usually under Full Disk Access or Files and Folders. "
                "That then holds for every command Nullion runs.")
    return (f"The permissions of {what} didn't let the last command use it, so it wasn't completed. Its owner or an administrator "
            "of this computer can change them " + (
                "in the Finder, under Get Info → Sharing & Permissions." if sys.platform == "darwin" else
                "in the properties of the file or folder, under Permissions."))


def _names_own_port(command: str) -> bool:
    """Whether the command goes to a closed port. The same number elsewhere, such as a count of lines, is no address."""
    return any(re.search(rf"""(?:localhost|[\d.]{{7,}}|[\]:])["',:\s]*{port}\b""", command, re.IGNORECASE)
               for port in _own_ports(nullion_runtime_home()))


def _own(path: Path) -> bool:
    keys, own = _own_patterns(nullion_runtime_home())
    try:
        text = str(path.resolve())
    except (OSError, RuntimeError):
        text = str(path)
    return any(re.search(pattern, text, re.IGNORECASE) for pattern in (*keys, own))


def _paths(text: str, cwd: Path | None) -> list[Path]:
    """The files that a line of output or a command names, the last ones first. A name without a folder counts only if it is there."""
    found, base = [], Path(cwd) if cwd else Path.cwd()
    # Only an opened quote ends at ’, which is also an apostrophe.
    parts = [part.strip() for part in re.split(rf"""["'`‘“”{'’' if '‘' in text else ''}<>|;&\n]|\$?\((?=\S*[/~$])|:\s|:$""", text)]
    # A part can be one name with spaces, or hold several names.
    for word in [word for part in reversed(parts) for word in (part, *reversed(part.split()))][:400]:
        if not word or len(word) > 1000:
            continue
        word = re.sub(r"^(?:~|\$HOME|\$\{HOME\})(?=[/\\]|$)", lambda _: str(Path.home()), word)
        try:
            path = base / word
            if Path(word).is_absolute() or word.startswith("..") or os.path.lexists(path):
                found.append(path)
        except (OSError, ValueError):
            continue
    return found


def _refused_path(line: str, found: re.Match, cwd: Path | None) -> Path | None:
    """The file of a refusal. It stands right before the words, or else inside or after them. The program's own name comes first."""
    return next(iter([*_paths(line[:found.start()], cwd), *_paths(line[found.start():], cwd)]), None)
