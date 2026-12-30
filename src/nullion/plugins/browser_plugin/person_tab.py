"""Open a page in a tab that is the person's from the start.

Nullion closes the tabs it works in. This one it only opens, for example so that the person can finish something. It
is known only so that no later task takes it, so no cleanup closes it.
"""
from __future__ import annotations

import asyncio
import logging
import time

from .backends.auto_backend import prepare_desktop_browser
from .backends.cdp_backend import TABS_FOR_THE_PERSON, _RawCDPClient, _read_json_url
from .browser_config import local_desktop_resource
from .own_pages import find_own_page_refusal

logger = logging.getLogger(__name__)

OPEN_SECONDS = 25
NOT_OPENED = {
    "needs_the_persons_press": "This address belongs to a press that only the person makes, so it was not opened.",
    "no_visible_browser": "Nullion uses no visible browser on this computer, so there is no window to leave a page open in.",
    "own_page": "Nullion's own pages are not opened this way. The person can open them.",
    "browser_unavailable": "The visible browser did not answer, so the page may not have opened. Opening it again can give a second tab.",
}


async def _open(url, endpoint):
    """The reason why nothing opened, or None. A browser that hides being headless cannot be told from a visible one."""
    if await find_own_page_refusal(url):
        return "own_page"
    await prepare_desktop_browser(endpoint, deadline=time.monotonic() + OPEN_SECONDS)
    version = await asyncio.to_thread(_read_json_url, endpoint + "/json/version")
    if "headless" in str(version.get("User-Agent")).lower():
        return "no_visible_browser"
    client = _RawCDPClient(version["webSocketDebuggerUrl"], direct_connection=True)
    try:
        try:
            opened = await client.send("Target.createTarget", {"url": url}, timeout=5)
        except RuntimeError:
            # The browser answered that it opened nothing. It can run without any window.
            opened = await client.send("Target.createTarget", {"url": url, "newWindow": True}, timeout=5)
        TABS_FOR_THE_PERSON.add(opened["targetId"])
    finally:
        await client.close()
    return None


def open_tab_for_person(url, endpoint):
    """Why the page was not opened, as a key of NOT_OPENED, or None once its tab is there.

    `endpoint` is the browser that Nullion's tasks use, so the page has the same sign-ins and carts. The caller has
    checked the address against the browser policy.
    """
    from .browser_tools import _run
    from .browser_use_adapter import cdp_resource_lease

    endpoint = local_desktop_resource(endpoint) if endpoint else None
    reason = "no_visible_browser"
    if endpoint:
        try:
            # A restart of the browser waits for this, and this for a restart.
            with cdp_resource_lease(endpoint, timeout=6, shared_read=True):
                reason = _run(_open(url, endpoint), timeout_seconds=OPEN_SECONDS + 15)
        except Exception:
            logger.warning("Could not open a tab for the person", exc_info=True)
            reason = "browser_unavailable"
    return reason
