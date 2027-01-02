"""The page size of Nullion's own tabs in a browser window that is too small."""

# Below this width many sites show their phone page: one result at a time, and filters behind a menu.
NARROW = 1000
PAGE = {"width": 1280, "height": 900}


async def give_page_room(context, page, session=None):
    """Lay this tab out at the size of an ordinary window if its window is narrow.

    Only this tab changes, and only as long as its session stays open. The window and the tabs of the person keep
    their size. A browser that doesn't tell the size of its window, or refuses another one, is left as it is.
    """
    from playwright.async_api import Error as PlaywrightError

    try:
        session = session or await context.new_cdp_session(page)
        bounds = (await session.send("Browser.getWindowForTarget")).get("bounds") or {}
        if 0 < bounds.get("width", 0) < NARROW:
            await session.send("Emulation.setDeviceMetricsOverride", {**PAGE, "deviceScaleFactor": 0, "mobile": False})
    except PlaywrightError:
        pass
