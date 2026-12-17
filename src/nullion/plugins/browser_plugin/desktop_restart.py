"""Restart the lane's own desktop browser without restoring work tabs."""
from __future__ import annotations

import asyncio
import json
import os
import platform
import subprocess
import time
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import urlsplit

from .backends import auto_backend
from .backends.cdp_backend import _RawCDPClient
from .browser_config import nullion_runtime_home, shared_browser_cdp_url


_BLANK_PAGES = {
    "", "about:blank", "brave://newtab/", "chrome://newtab/", "chrome://new-tab-page/", "edge://newtab/",
}


async def _page_targets(client: _RawCDPClient) -> dict[str, str]:
    result = await client.send("Target.getTargets", {
        "filter": [{"type": "page"}, {"type": "tab"}, {"exclude": True}],
    }, timeout=3)
    return {
        target["targetId"]: target.get("url", "")
        for target in result["targetInfos"]
        if target.get("type") == "page" or (target.get("type"), target.get("subtype")) == ("tab", "unloaded")
    }


def _listener_is_owned(pid: int, port: int) -> bool:
    if platform.system() == "Darwin":
        return auto_backend._cdp_listener_pids(port, ipv4_only=True) == {pid}
    if platform.system() != "Linux":
        return False
    try:
        rows = [line.split() for line in Path("/proc/net/tcp").read_text().splitlines()[1:]]
        addresses = {f"0100007F:{port:04X}", f"00000000:{port:04X}"}
        inodes = {row[9] for row in rows if row[1] in addresses and row[3] == "0A"}
        if len(inodes) != 1:
            return False
        socket = f"socket:[{inodes.pop()}]"
        for fd in Path(f"/proc/{pid}/fd").iterdir():
            try:
                if os.readlink(fd) == socket:
                    return True
            except FileNotFoundError:
                continue
    except OSError:
        return False
    return False


def _browser_socket(port: int) -> str:
    connection = HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        connection.request("GET", "/json/version", headers={"Accept": "application/json"})
        with connection.getresponse() as response:
            if response.status != 200:
                raise RuntimeError("The managed browser did not return its local debugger address.")
            socket_url = json.loads(response.read(64 * 1024))["webSocketDebuggerUrl"]
    finally:
        connection.close()
    parsed = urlsplit(socket_url)
    if (parsed.scheme != "ws" or parsed.netloc != f"127.0.0.1:{port}" or parsed.query
            or parsed.fragment or not parsed.path.startswith("/devtools/browser/")):
        raise RuntimeError("The managed browser advertised an unexpected debugger address.")
    return socket_url


async def _clear_tabs(socket_url: str, *, quit_browser: bool) -> None:
    client = _RawCDPClient(socket_url, direct_connection=True)
    try:
        pages = await _page_targets(client)
        if len(pages) == 1 and next(iter(pages.values())) in _BLANK_PAGES:
            blank_id = next(iter(pages))
        else:
            blank = await client.send("Target.createTarget", {"url": "about:blank"}, timeout=3)
            blank_id = blank["targetId"]
            if (await _page_targets(client)).get(blank_id) not in _BLANK_PAGES:
                raise RuntimeError("Could not open a clean tab in the managed browser.")

        closing_targets = pages.keys() - {blank_id}
        await asyncio.gather(*(
            client.send("Target.closeTarget", {"targetId": target_id}, timeout=3)
            for target_id in closing_targets
        ), return_exceptions=True)
        # A close acknowledgement can precede removal from the target list.
        async with asyncio.timeout(3):
            while set(await _page_targets(client)) != {blank_id}:
                await asyncio.sleep(0.1)
        if quit_browser:
            try:
                await client.send("Browser.close", timeout=3)
            except (OSError, TimeoutError):
                # The caller must still see the process exit if the socket closed first.
                pass
    finally:
        await client.close()


def _process_exited(pid: int) -> bool:
    if platform.system() == "Linux":
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
        except FileNotFoundError:
            return True
        return stat.rsplit(")", 1)[1].lstrip().startswith("Z")
    result = subprocess.run(
        ["ps", "-p", str(pid), "-o", "stat="], capture_output=True, text=True, timeout=1,
    )
    return result.returncode == 1 or result.stdout.strip().startswith("Z")


def restart_managed_desktop_browser() -> bool:
    """Reset the configured local managed profile once during a full app restart."""
    endpoint = shared_browser_cdp_url().rstrip("/")
    parsed = urlsplit(endpoint)
    if (parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "localhost", "::1"}
            or parsed.path or parsed.query or parsed.fragment or parsed.username
            or os.environ.get("NULLION_BROWSER_HEADLESS", "").strip().lower() == "true"):
        return False
    executable = auto_backend._find_chrome()
    if not executable:
        return False
    profile = Path(auto_backend._browser_profile_dir(executable)).resolve()
    if not profile.is_relative_to((nullion_runtime_home() / "browser-profiles").resolve()):
        return False
    matches = [(pid, port) for pid, port in auto_backend._managed_profile_processes(executable)
               if _listener_is_owned(pid, port)]
    if len(matches) != 1:
        return False
    pid, port = matches[0]
    endpoint = f"http://127.0.0.1:{port}"

    from .browser_tools import _run
    from .browser_use_adapter import cdp_resource_lease

    with cdp_resource_lease(endpoint, timeout=6):
        if (pid, port) not in auto_backend._managed_profile_processes(executable) or not _listener_is_owned(pid, port):
            raise RuntimeError("The managed browser changed during restart.")
        old_socket = _browser_socket(port)
        _run(_clear_tabs(old_socket, quit_browser=True), timeout_seconds=15)
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            if _process_exited(pid) and not auto_backend._is_cdp_reachable_at("127.0.0.1", port):
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("The managed browser did not exit after its tabs closed.")
        if not auto_backend.reopen_configured_desktop_browser(endpoint):
            raise RuntimeError("Could not reopen the managed browser after its tabs closed.")
        if not any(listener == port and new_pid != pid and _listener_is_owned(new_pid, port)
                   for new_pid, listener in auto_backend._managed_profile_processes(executable)):
            raise RuntimeError("Could not confirm ownership of the restarted browser.")
        new_socket = _browser_socket(port)
        if new_socket == old_socket:
            raise RuntimeError("The managed browser did not acquire a fresh connection.")
        # Browser startup preferences can open pages even after a clean quit.
        _run(_clear_tabs(new_socket, quit_browser=False), timeout_seconds=10)
    return True
