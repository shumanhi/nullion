"""The tabs of one browser task: the rules each one follows, what they sent, and the one the task works in."""
from __future__ import annotations

import asyncio
from urllib.parse import urlsplit

from nullion.evidence_alignment import same_publisher

from .browser_policy import _is_private_host
from .own_pages import find_own_page_refusal
from .page_size import give_page_room


async def _guard_request(route, policy):
    request = route.request
    url = urlsplit(request.url)
    if url.scheme in {"http", "https"} and (
            (request.is_navigation_request() and not await asyncio.to_thread(policy.is_allowed, request.url))
            or url.hostname in policy.blocked_domains
            or (policy.block_private and _is_private_host(url.hostname or ""))
            or await find_own_page_refusal(request.url)):
        await route.abort()
    else:
        await route.continue_()


async def _opened_result(before, page, opened, unchanged, policy):
    """The tab that an action opened, if the task goes on there, and the sites of the tabs it leaves alone.

    A page can show its result in a new tab. It can also open an advertisement beside its own result. So a new
    tab of another site counts only if nothing happened here, and one of the same site unless this page itself
    went on to another address of that site.
    """
    from playwright.async_api import Error as PlaywrightError

    result, left = None, []
    for tab in reversed(opened):
        try:
            await tab.wait_for_load_state("domcontentloaded", timeout=10000)
        except PlaywrightError:
            pass  # A slow page is read as it is. One that closed itself is left out.
        if tab.is_closed() or urlsplit(tab.url).scheme not in {"http", "https"}:
            continue
        went_on = page.url != before["url"] and same_publisher(before["url"], page.url)
        if result is None and policy.is_allowed(tab.url) and (not went_on if same_publisher(before["url"], tab.url) else unchanged):
            result = tab
        else:
            left.append(urlsplit(tab.url).hostname)
    return result, list(dict.fromkeys(left))


def _tab_methods(tab, documents, unowned):
    """How this tab asked for its page. Requests without a known tab can come from other chats in the same browser."""
    from playwright.async_api import Error as PlaywrightError

    methods = list(documents.get(tab, ()))
    for request in unowned:
        try:
            owner = request.frame.page
        except PlaywrightError:
            # It has no tab yet. A plain read proves nothing about this one, but a sent form could be its own.
            owner = tab if request.method not in {"GET", "HEAD"} else None
        if owner is tab:
            methods.append(request.method)
    return methods


class TaskTabs:
    def __init__(self, policy, evidence, acted, sent):
        """`acted` says whether the task has done anything on a page yet, and `sent` judges what its presses send."""
        self.policy, self.evidence, self.acted, self.sent = policy, evidence, acted, sent
        self.context = self.lease = None
        # The tab that the task works in.
        self.page = None
        # Set when personal details were typed or a page was submitted. Such a page is never opened again.
        self.may_have_committed = False
        # Set when the page sent data in the background after an action. A booking can look the same as a search.
        self.sent_in_background = False
        self.sites = []
        self.preparing = []
        self._opened, self._code_refused, self._documents, self._unowned = [], {}, {}, []

    async def start(self, context, lease, page):
        self.context, self.lease, self.page = context, lease, page
        context.on("request", self._note_document)
        await self._prepare(page)

    async def _route_request(self, route):
        if not await self.sent.may_leave(route.request):
            await route.abort("aborted")  # The page stays as it is, also when this would have opened another one.
            return
        if route.request.method not in {"GET", "HEAD"}:
            if route.request.is_navigation_request():
                # Advertising scripts also send forms, into hidden frames. That does not submit the
                # page, but it can still be a booking, so the page is not opened again either.
                if route.request.frame == self.page.main_frame:
                    self.may_have_committed = True
                self.sent_in_background = True
            elif self.acted() and route.request.resource_type in {"fetch", "xhr"}:
                self.sent_in_background = True
        await _guard_request(route, self.policy)

    def _note_document(self, request):
        """How each tab asked for its page. The first request goes out before the tab's own rules."""
        from playwright.async_api import Error as PlaywrightError

        try:
            if request.is_navigation_request() and request.frame.parent_frame is None:
                self._documents.setdefault(request.frame.page, []).append(request.method)
        except PlaywrightError:
            # A new tab asks for its page before Playwright can name the tab.
            self._unowned.append(request)

    def _note_page_code(self, page, response):
        """A page whose own scripts the site refuses can show an empty list as if it were the answer."""
        request = response.request
        if request.is_navigation_request():
            if request.frame == page.main_frame:
                self._code_refused[page] = False
        elif (request.resource_type == "script" and (response.status in {401, 403, 429} or response.status >= 500)
                and urlsplit(response.url).netloc == urlsplit(page.url).netloc):
            self._code_refused[page] = True
        if page is self.page:
            self.tell_refused_code()

    def tell_refused_code(self):
        """Say for the tab that the task works in now whether the site refused the page's own scripts."""
        self.evidence.page_code_refused = self._code_refused.get(self.page, False)

    async def _prepare(self, page):
        """Every tab of the task follows the same rules, also one that the page opens itself."""
        page.on("response", lambda response: self._note_page_code(page, response))
        page.on("download", lambda download: asyncio.create_task(download.cancel()))
        page.on("popup", lambda opened: self.preparing.append(asyncio.create_task(self._prepare_opened(opened))))
        page.on("framenavigated", self.sent.opened_document)
        if self.sent.cart_press:
            await self.sent.cart_press.watch(self.context, page)
        await page.route("**/*", self._route_request)
        await give_page_room(self.context, page)

    async def _record(self, page):
        session = await self.context.new_cdp_session(page)
        self.lease.record((await session.send("Target.getTargetInfo"))["targetInfo"]["targetId"])
        await session.detach()

    async def _prepare_opened(self, page):
        from playwright.async_api import Error as PlaywrightError

        # One that closed itself again raises. Recording it for the cleanup does not wait for its rules.
        recorded, ready = await asyncio.gather(self._record(page), self._prepare(page), return_exceptions=True)
        if ready is None:
            self._opened.append(page)
        for failure in (recorded, ready):
            if failure is not None and not isinstance(failure, PlaywrightError):
                raise failure

    async def opened_by_step(self, before, unchanged):
        """The tab that the last step opened, if the task goes on there, and the sites of the tabs it leaves alone."""
        if self.preparing:
            await asyncio.gather(*self.preparing)
            self.preparing.clear()
        if not self._opened:
            return None, []
        self.sites.extend(host for tab in self._opened if not tab.is_closed() and (host := urlsplit(tab.url).hostname))
        result, left = await _opened_result(before, self.page, self._opened, unchanged, self.policy)
        self._opened.clear()
        # Tabs that are left alone send for themselves. In this one the task goes on.
        # If no request was seen, it counts as sent.
        if result is not None and any(
                method not in {"GET", "HEAD"} for method in _tab_methods(result, self._documents, self._unowned) or [None]):
            self.may_have_committed = True
        self._unowned.clear()
        return result, left
