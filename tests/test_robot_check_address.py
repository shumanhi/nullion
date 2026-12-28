"""A visit that ends on the site's own check is no page that was read, and an answer links the site instead."""
import pytest
from hypothesis import given, strategies as st

from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_reads import read_pages
from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
from nullion.plugins.browser_plugin.browser_tools import BrowserTools
from nullion.request_outcomes import ground_research_links
from nullion.search_coverage import site_service_address
from nullion.tools import ToolInvocation, ToolResult

SITE = "https://museum.example.com"
CHECK = f"{SITE}/.well-known/check/?r=%2F&y=192.0.2.7:1"
TEXT = "Einen Moment, die Anfrage wird geprüft."


class Backend:
    """Shows one document, wherever the address led."""
    def __init__(self, landed):
        self.document = {"url": landed, "text": TEXT, "links": [], "link_coverage": {"scope_found": True}}

    async def navigate(self, session, url):
        pass

    async def run_js(self, session, script):
        return self.document["url"] if script == "() => location.href" else dict(self.document)

    async def close_session(self, session):
        pass


def _read(url, landed):
    tools = BrowserTools(backend=Backend(landed), pool=BrowserSessionPool(), policy=BrowserPolicy())
    return read_pages(tools, ToolInvocation("r", "browser_read_pages", "operator", {
        "pages": [{"url": url, "read_kind": "text"}], "independent_pages": True}))


def test_a_visit_that_ends_on_a_check_failed_and_does_not_tell_its_address():
    result = _read(f"{SITE}/", CHECK)
    page = result.output["pages"][0]
    assert (page["status"], page["failure_reason"]) == ("failed", "source_error")
    assert "192.0.2.7" not in str(result.output) and TEXT not in str(result.output)


@pytest.mark.parametrize("url, landed", [(CHECK, CHECK), (f"{SITE}/", f"{SITE}/en/"), (f"{SITE}/", f"{SITE}/a/.well-known/b"),
                                         (f"{SITE}/security.txt", f"{SITE}/.well-known/security.txt")])
def test_every_other_address_stays_a_page(url, landed):
    assert _read(url, landed).output["pages"][0]["status"] == "completed"


def _answer(link, *results):
    return ground_research_links(f"| 美術館 | Not verified; the site ([museum]({link})) showed a check. |", results, lambda _: True)


OPENED = ToolResult("t", "browser_extract_text", "completed", {"page_url": CHECK, "text": TEXT, "result_kind": "browser_text"})


def test_an_answer_links_the_site_instead_of_its_check():
    answer = _answer(CHECK, OPENED)
    assert f"({SITE}/)" in answer and "not opened" in answer and "192.0.2.7" not in answer


def test_a_check_of_a_site_nobody_opened_adds_no_link():
    assert "http" not in _answer(CHECK)


@pytest.mark.parametrize("requested, stays", [
    (f"{SITE}/.well-known/security.txt", True), (f"{SITE}/security.txt", True), (f"{SITE}/", False), (f"{SITE}/about", False)])
def test_an_address_that_was_asked_for_or_kept_its_name_stays(requested, stays):
    url = f"{SITE}/.well-known/security.txt"
    page = ToolResult("p", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "completed_pages": 1, "requested_pages": 1,
        "pages": [{"requested_url": requested, "page_url": url, "read_kind": "text", "status": "completed"}],
        "documents": [{"url": url, "text": "Contact: mailto:desk@museum.example.com"}]})
    assert (url in _answer(url, page)) is stays


@given(st.text(max_size=40))
def test_only_the_reserved_place_counts(path):
    assert site_service_address(f"{SITE}/.well-known/x")
    assert not site_service_address(f"{SITE}/page/{path}")
