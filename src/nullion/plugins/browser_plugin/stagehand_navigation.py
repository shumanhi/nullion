"""Opt-in Stagehand navigation on the adaptive worker's own Chromium target.

Stagehand discovers actions. Only the existing dispatcher may operate on a
live control. In particular an XPath returned by observe is never re-resolved.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import time
from contextlib import AsyncExitStack
from pathlib import Path

from .browser_observation import PRIVATE_CONTROL_SELECTOR
from .crawl4ai_navigation import NavigationPlanner


def extension_args(directory: Path) -> list[str]:
    """Allow just the bundled extension's origin on the loopback debugger.

    Chromium's GenerateIdForPath uses the first 16 bytes of the path digest
    encoded in a-p. The bundled unpacked extension has no manifest key.
    """
    directory = directory.resolve()
    raw = str(directory).encode("utf-16-le") if os.name == "nt" else os.fsencode(directory)
    identifier = hashlib.sha256(raw).hexdigest()[:32].translate(str.maketrans("0123456789abcdef", "abcdefghijklmnop"))
    return [f"--disable-extensions-except={directory}", f"--load-extension={directory}",
            f"--remote-allow-origins=chrome-extension://{identifier}"]


# Only the SDK's bracketed frame/node markers are consumed. Never pass raw
# accessibility content (including values and other frames) to the model.
_AX_ID = re.compile(r"^[ \t]*\[([0-9]+)-([0-9]+)\]", re.MULTILINE)


def _observed_targets(request, snapshot, frame_id, window):
    """Bind this main document's AX IDs to eligible, capture-owned IDs."""
    strings = snapshot["strings"]
    doc = next((d for d in snapshot["documents"] if strings[d["frameId"]] == frame_id), None)
    if not doc or "data-nullion-eid" not in strings:
        return {}
    nodes = doc["nodes"]
    attribute = strings.index("data-nullion-eid")
    offered = {row["target"] for row in window}
    by_backend = {}
    seen, duplicates = set(), set()
    for backend, attrs in zip(nodes["backendNodeId"], nodes["attributes"]):
        for key, value in zip(attrs[::2], attrs[1::2]):
            if key != attribute or (node := strings[value]) not in offered:
                continue
            if node in seen:
                duplicates.add(node)
            seen.add(node)
            by_backend[str(backend)] = node

    # The document node identifies the frame ordinal for this SDK view. The
    # frame can have any ordinal, even when there is only one task tab.
    root = next((str(backend) for backend, kind in zip(nodes["backendNodeId"], nodes["nodeType"])
                 if kind == 9), None)
    markers = []
    for message in request["messages"]:
        parts = message["content"]
        for part in parts if isinstance(parts, list) else [parts]:
            if part["type"] == "text":
                markers.extend(_AX_ID.findall(part["text"]))
    ordinals = {frame for frame, backend in markers if backend == root}
    if len(ordinals) != 1:
        return {}
    return {node: f"{frame}-{backend}" for frame, backend in markers
            if frame in ordinals and (node := by_backend.get(backend)) and node not in duplicates}


class StagehandNavigation:
    """One observe call supplies the shared planner with scoped SDK targets."""

    def __init__(self, performance):
        self.performance = performance
        self._request = None
        self.planner = NavigationPlanner()
        self.page = None
        self.args = []
        try:
            from stagehand.extension_assets import extension_directory
        except ImportError:
            performance["stagehand_unavailable"] = 1
        else:
            self.args = extension_args(extension_directory())

    async def attach(self, stack: AsyncExitStack, endpoint, target_id, session):
        if not self.args:
            return
        from stagehand import Stagehand, local_browser

        started = time.monotonic()
        # Never replay a navigation. Attachment is still before the first URL
        # and retains the original task tab and disposable profile on failure.
        try:
            async with asyncio.timeout(7):
                browser = await local_browser.connect(cdp_url=endpoint)
                stack.push_async_callback(browser.disconnect)
                self.sdk = await Stagehand.create(browser=browser, model=self._generate,
                    cache=False, self_heal=False, logging={"level": "off"})
                stack.push_async_callback(self.sdk.close)
                pages = await self.sdk.browser.context.pages()
                page, = (page for page in pages if page.page_id == target_id)
                frame = (await session.send("Page.getFrameTree"))["frameTree"]["frame"]
        except Exception:
            self.performance["stagehand_unavailable"] = 1
        else:
            self.page, self.session, self.frame_id = page, session, frame["id"]
            self.performance["stagehand_attached"] = 1
        self.performance["stagehand_attach_ms"] = round((time.monotonic() - started) * 1000)

    async def _generate(self, params):
        from stagehand import LLMStructuredGenerateResult

        generate, self._request = self._request, None
        # Do not let a transport retry invoke the configured model a second time.
        elements = await generate(params.model_dump(mode="json", by_alias=True)) if generate else []
        value = {"elements": elements}
        return LLMStructuredGenerateResult.model_validate({
            "role": "assistant", "content": {"type": "text", "text": json.dumps(value)},
            "output_format": "json_schema", "structured_content": value,
        })

    async def plan(self, model, objective, window, *, stalled_actions=()):
        # The callback and the observer can finish independently. Retain one
        # decision task so an SDK failure cannot repeat a provider request.
        decision = None
        observed = {}
        stats = self.performance

        async def choose(request):
            if request:
                try:
                    snapshot = await self.session.send("DOMSnapshot.captureSnapshot", {"computedStyles": []})
                    observed.update(_observed_targets(request, snapshot, self.frame_id, window))
                    del snapshot
                except Exception:
                    stats["stagehand_unavailable"] = 1
                stats["stagehand_targets"] = stats.get("stagehand_targets", 0) + len(observed)
            # Keep accessibility order within this offer. Unmapped native
            # controls (for example, custom widgets) stay reachable.
            order = {node: index for index, node in enumerate(observed)}
            ordered = sorted(window, key=lambda row: (not row["foreground"], order.get(row["target"], len(order))))
            # The same backend node may later belong to a different record.
            # Keep its SDK ID local to this observation and its proposal.
            return await self.planner.plan(model, objective, ordered, stalled_actions=stalled_actions)

        async def generate(request):
            nonlocal decision
            decision = asyncio.create_task(choose(request))
            try:
                action = await asyncio.shield(decision)
            except Exception:
                # Return no proposal to the SDK. Re-raise the original provider
                # exception in the worker when awaiting this same decision.
                return []
            if not action or action.target not in observed:
                return []
            return [{"elementId": observed[action.target], "description": action.method,
                     "method": action.method, "arguments": action.arguments}]

        if self.page and window:
            stats["stagehand_observations"] = stats.get("stagehand_observations", 0) + 1
            self._request = generate
            try:
                response = await self.sdk.observe("Identify one next action.", page=self.page, cache=False,
                    ignore_locators=[self.page.locator("iframe,frame,[hidden],[inert],[aria-hidden=true],"
                                                        + PRIVATE_CONTROL_SELECTOR)])
                if response.data:
                    stats["stagehand_proposals"] = stats.get("stagehand_proposals", 0) + 1
            except asyncio.CancelledError:
                if decision:
                    decision.cancel()
                raise
            except Exception:
                # Observation is read-only. Do not let a late callback enter a
                # future window and never dispatch through an SDK selector.
                self.page = None
                stats["stagehand_unavailable"] = 1
            finally:
                self._request = None
        return await decision if decision else await choose(None)


def worker_navigation(endpoint, performance):
    """A browser owned by the user must never receive the SDK extension."""
    if os.environ.get("NULLION_BROWSER_NAVIGATION_ENGINE", "").strip().lower() != "stagehand":
        return None
    if endpoint:
        performance["stagehand_shared_browser"] = 1
        return None
    return StagehandNavigation(performance)
