"""Nullion asks a local server who it is before its browser opens a page there."""


def answered_page_check(handler) -> bool:
    """Answer that one question, so a test server can leave it out of the visits it counts.

    Every other request still counts, also one to the same path that brings a cookie.
    """
    if (handler.command, handler.path) != ("GET", "/api/session") or handler.headers.get("Cookie") is not None:
        return False
    handler.send_error(404)
    return True
