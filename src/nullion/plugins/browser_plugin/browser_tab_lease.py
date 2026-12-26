"""Exact target ownership for a worker attached to a user's CDP browser."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import json
import os
import time
from pathlib import Path
from uuid import uuid4


@asynccontextmanager
async def playwright_worker_context(playwright, endpoint, principal, *, deadline=None, performance=None, extension_args=None):
    if endpoint:
        from playwright.async_api import TimeoutError as PlaywrightTimeout
        from tenacity import AsyncRetrying, retry_if_exception_type, stop_after_attempt
        from nullion.tools import tool_execution_cancelled
        from .backends.auto_backend import prepare_desktop_browser

        await prepare_desktop_browser(endpoint, deadline=deadline)
        # Only the connection handshake is safe to retry. The context, lease,
        # task tab and all interactions begin outside this retry boundary.
        started = time.monotonic()
        try:
            async for attempt in AsyncRetrying(stop=stop_after_attempt(2),
                    retry=retry_if_exception_type(PlaywrightTimeout), reraise=True):
                with attempt:
                    if tool_execution_cancelled():
                        raise InterruptedError("The browser connection was cancelled.")
                    remaining = 7 if deadline is None else min(7, deadline - time.monotonic())
                    if remaining <= 0:
                        raise TimeoutError("The browser connection deadline elapsed.")
                    if performance is not None:
                        performance["attach_attempts"] = attempt.retry_state.attempt_number
                    browser = await playwright.chromium.connect_over_cdp(endpoint, timeout=remaining * 1000)
        finally:
            if performance is not None:
                performance["attach_ms"] = round((time.monotonic() - started) * 1000)
        yield browser.contexts[0], endpoint
        return

    import socket

    from nullion.workspace_storage import workspace_storage_roots_for_principal

    profile = workspace_storage_roots_for_principal(principal).root / "browser-profiles" / "stagehand"
    with socket.socket() as port_holder:
        port_holder.bind(("127.0.0.1", 0))
        port = port_holder.getsockname()[1]
    context = await playwright.chromium.launch_persistent_context(
        # Playwright gives an empty path a temporary profile. Loading the
        # optional extension must never modify a previously used profile.
        "" if extension_args is not None else profile, headless=True, channel="chromium", accept_downloads=False,
        args=[f"--remote-debugging-port={port}", "--remote-debugging-address=127.0.0.1", *(extension_args or ())],
        **({"ignore_default_args": ["--disable-extensions"]} if extension_args else {}),
    )
    try:
        yield context, f"http://127.0.0.1:{port}"
    finally:
        await context.close()


class BrowserTabLease:
    def __init__(self, endpoint: str, path: Path | str | None = None):
        from nullion.plugins.browser_plugin.browser_config import nullion_runtime_home
        self.endpoint = endpoint
        self.path = Path(path) if path else nullion_runtime_home() / "browser-tab-leases" / (uuid4().hex + ".json")
        self.target_ids: set[str] = set()
        self.closed_ids: set[str] = set()

    def record(self, target_id: str):
        if target_id in self.target_ids:
            return
        self.target_ids.add(target_id)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix(".next")
        temporary.write_text(json.dumps({"endpoint": self.endpoint, "target_ids": sorted(self.target_ids)}))
        temporary.chmod(0o600)
        os.replace(temporary, self.path)

    def owns(self, target_id):
        return target_id in self.target_ids

    async def cleanup(self):
        """Detach first; independently close/verify only recorded IDs and popups."""
        from nullion.plugins.browser_plugin.backends.cdp_backend import _RawCDPClient, _read_json_url
        client = None
        remaining = set(self.target_ids)
        try:
            endpoint = self.endpoint
            if endpoint.startswith(("http://", "https://")):
                version = await asyncio.to_thread(_read_json_url, endpoint.rstrip("/") + "/json/version")
                endpoint = version["webSocketDebuggerUrl"]
            client = _RawCDPClient(endpoint)
            targets = (await client.send("Target.getTargets", timeout=3))["targetInfos"]
            # A popup opened by an owned page belongs to the same task. A new
            # user tab has no owned opener and must survive concurrent cleanup.
            changed = True
            while changed:
                changed = False
                for target in targets:
                    if (target.get("type") in {"page", "tab"} and self.owns(target.get("openerId"))
                            and not self.owns(target["targetId"])):
                        self.record(target["targetId"])
                        changed = True
            present = {t["targetId"] for t in targets}
            remaining = self.target_ids & present
            for _ in range(2):
                await asyncio.gather(*(client.send("Target.closeTarget", {"targetId": target}, timeout=2)
                    for target in remaining), return_exceptions=True)
                deadline = asyncio.get_running_loop().time() + 1
                while True:
                    present = {t["targetId"] for t in (await client.send("Target.getTargets", timeout=2))["targetInfos"]}
                    remaining = self.target_ids & present
                    if not remaining or asyncio.get_running_loop().time() >= deadline:
                        break
                    await asyncio.sleep(.05)
                if not remaining:
                    break
            self.closed_ids.update(self.target_ids - remaining)
            if not remaining:
                self.path.unlink(missing_ok=True)
        except Exception:
            # Retain the exact ledger for the parent after worker termination.
            pass
        finally:
            if client is not None:
                await client.close()
        return {"created_target_count": len(self.target_ids), "closed_count": len(self.closed_ids),
            "remaining_target_ids": sorted(remaining), "verified": not remaining}


async def cleanup_worker_tab_lease(path):
    path = Path(path)
    if not path.exists():
        return None
    data = json.loads(path.read_text())
    lease = BrowserTabLease(data["endpoint"], path)
    lease.target_ids = set(data["target_ids"])
    return await asyncio.wait_for(lease.cleanup(), timeout=8)
