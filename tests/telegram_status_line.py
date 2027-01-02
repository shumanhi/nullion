"""The Telegram side of the small line about a running request, for stand-ins of a Telegram message."""
import html
import re
from types import SimpleNamespace


def small_words(rich_message):
    """The words of a rich message that is one small gray line."""
    words = re.fullmatch(r"<footer><sub>(.*)</sub></footer>", rich_message["html"]).group(1)
    return html.unescape(words.replace("<br>", "\n"))


def edited_words(text, options):
    """The words of an edit, which is a small line or an ordinary text."""
    return small_words(options["api_kwargs"]["rich_message"]) if text is None else text


def status_line_bot(show):
    """A bot that hands the words of each new small line to ``show`` and returns what that shows."""
    async def do_api_request(endpoint, *, api_kwargs, return_type):
        assert endpoint == "sendRichMessage" and api_kwargs["disable_notification"] is True
        return await show(small_words(api_kwargs["rich_message"]))

    return SimpleNamespace(do_api_request=do_api_request)
