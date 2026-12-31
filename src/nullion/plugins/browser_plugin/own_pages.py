"""Keep browser tools away from Nullion's own pages.

That includes the page of the phone app, wherever its server is: in a browser that was paired, it answers for the person.

Settings and approvals there belong to a person. Other pages on this computer stay available.
A page is recognized by asking its server, so the port and the way the address is written don't matter.
"""
from __future__ import annotations

import asyncio
import http.client
import ipaddress
import json
import logging
import os
import ssl
import time
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

# Nullion's servers name themselves with this header on every response.
OWN_PAGE_HEADER = "X-Nullion-Page"
OWN_PAGE_MESSAGE = ("Browser tools can't open Nullion's own pages. The user can open them and make the change there. "
                    "For any other page, open its address again. That uses a different tab if needed.")
NO_ANSWER_MESSAGE = "This local page did not answer in time, so it was not opened. It can be tried again in a few seconds."
_ANSWER_SECONDS = 3
_REMEMBER_SECONDS = 10
_PORTS = {"http": 80, "https": 443}
# A Nullion server answers requests for its data only under these names. Any other name gets a refusal from it.
_LOCAL_NAMES = ("localhost", "127.", "[::")
_answers: dict[tuple[str, str, int], tuple[float, str]] = {}
_phone_hosts: tuple[float, frozenset[str]] = (float("-inf"), frozenset())


def phone_page_hosts() -> frozenset[str]:
    """Where the page of the phone app can be: at the usual server, the one in the settings and the person's own."""
    global _phone_hosts
    if time.monotonic() - _phone_hosts[0] > _REMEMBER_SECONDS:
        from nullion.config import DEFAULT_PHONE_SERVER
        from nullion.phone_store import own_server_address

        addresses = (DEFAULT_PHONE_SERVER, os.environ.get("NULLION_PHONE_SERVER") or "", own_server_address())
        _phone_hosts = time.monotonic(), frozenset(filter(None, (urlsplit(address).hostname for address in addresses)))
    return _phone_hosts[1]


def _is_phone_page(url: str) -> bool:
    try:
        return (urlsplit(url).hostname or "").rstrip(".") in phone_page_hosts()
    except ValueError:
        return False


def _local_address(url: str) -> tuple[str, str, int] | None:
    from nullion.plugins.browser_plugin.browser_policy import _is_private_host

    try:
        parsed = urlsplit(url)
        host = (parsed.hostname or "").rstrip(".")
        port = parsed.port or _PORTS[parsed.scheme]
    except (KeyError, ValueError):
        return None
    # A name without a dot, such as the computer's own, never leaves the local network.
    if not host or not (_is_private_host(host) or not set(".:") & set(host)):
        return None
    return parsed.scheme, host, port


def _server_is_nullion(scheme: str, host: str, port: int) -> bool:
    if scheme == "https":
        connection = http.client.HTTPSConnection(
            host, port, timeout=_ANSWER_SECONDS, context=ssl._create_unverified_context())
    else:
        connection = http.client.HTTPConnection(host, port, timeout=_ANSWER_SECONDS)
    try:
        connection.request("GET", "/api/session", headers={"Host": f"localhost:{port}"})
        response = connection.getresponse()
        if response.getheader(OWN_PAGE_HEADER):
            return True
        # Versions without the header answer with exactly these two fields.
        answer = json.loads(response.read(4096)) if response.status == 200 else None
        return isinstance(answer, dict) and set(answer) == {"ok", "csrf_token"}
    except TimeoutError:
        raise  # This says nothing about whose server it is.
    except (OSError, http.client.HTTPException, ValueError):
        return False
    finally:
        connection.close()


def own_page_refusal(url: str) -> str:
    """Why browser tools must not open this address, or nothing when they may."""
    if _is_phone_page(url):
        return OWN_PAGE_MESSAGE
    if (address := _local_address(url)) is None:
        return ""
    known = _answers.get(address)
    if known is not None and time.monotonic() - known[0] < _REMEMBER_SECONDS:
        return known[1]
    scheme, host, port = address
    try:
        either_address = ipaddress.ip_address(host).is_unspecified
    except ValueError:
        either_address = host.endswith("localhost")
    # These names can mean both addresses, and a different server can listen on each.
    hosts = ("127.0.0.1", "::1") if either_address else (host,)
    try:
        refusal = OWN_PAGE_MESSAGE if any(_server_is_nullion(scheme, name, port) for name in hosts) else ""
    except TimeoutError:
        refusal = NO_ANSWER_MESSAGE  # A busy Nullion must not look like another page.
    _answers[address] = (time.monotonic(), refusal)
    return refusal


async def find_own_page_refusal(url: str) -> str:
    """The same answer without holding up other work while the server is asked."""
    return "" if _local_address(url) is None and not _is_phone_page(url) else await asyncio.to_thread(own_page_refusal, url)


async def _refuse_own_pages(session) -> None:
    """Refuse Nullion's own pages in this tab, also through a link, a redirect, a frame or a script.

    Only documents from this computer and from the phone app's server are held for the check. Everything else loads as before.
    """
    async def check(event):
        request = {"requestId": event["requestId"]}
        try:
            refused = bool(await find_own_page_refusal(event["request"]["url"]))
        except Exception:
            logger.warning("Could not check a local page, so it stays closed", exc_info=True)
            refused = True
        try:
            if refused:
                await session.send("Fetch.failRequest", {**request, "errorReason": "BlockedByClient"})
            else:
                await session.send("Fetch.continueRequest", request)
        except Exception:
            logger.debug("The tab closed before its request was answered", exc_info=True)

    session.on("Fetch.requestPaused", check)
    await session.send("Fetch.enable", {"patterns": [
        {"urlPattern": f"{scheme}://{name}*", "resourceType": "Document"} for scheme in _PORTS for name in (*_LOCAL_NAMES, *phone_page_hosts())]})


async def _open_session(page):
    if callable(own_session := getattr(page, "browser_session", None)):
        return own_session()
    return await page.context.new_cdp_session(page)


async def tab_refusal(page, address) -> str:
    """Ask this before every step in a tab. `address` reads what the tab shows now.

    The first time, the tab also learns to refuse Nullion's own pages. A tab that shows one stays untouched.
    """
    if refusal := await find_own_page_refusal(await address()):
        return refusal
    if (getattr(page, "_refuses_own_pages", False) is True
            or not (callable(getattr(page, "browser_session", None))
                    or callable(getattr(getattr(page, "context", None), "new_cdp_session", None)))):
        return ""
    try:
        async with asyncio.timeout(_ANSWER_SECONDS):
            await _refuse_own_pages(await _open_session(page))
        page._refuses_own_pages = True
    except Exception:
        logger.warning("A tab could not learn to refuse Nullion's own pages", exc_info=True)
    # The tab may have moved before it knew the rule.
    return await find_own_page_refusal(await address())
