"""A saved page runs no script, and odd text can't keep Nullion busy."""
import re
import time

from hypothesis import example, given, strategies as st
import pytest

from nullion.response_sanitizer import _sanitize_email_send_transport_details
from nullion.static_html import NO_SCRIPTS, viewable_static_html, without_scripts
from nullion.turn_relationship_evidence import _names_file_or_domain


@pytest.mark.parametrize("end", ["</script>", "</SCRIPT >", "</script\t\n bar>", "</script/>", "</script x='1'>"])
def test_every_closing_tag_a_browser_accepts_ends_a_script(end):
    assert without_scripts(f"<p>a</p><script src=x>bad(){end}<p>b</p>") == "<p>a</p> <p>b</p>"


@pytest.mark.parametrize("page", ["<scr<script></script>ipt>bad()</script>", "<<script></script>script>bad()</script>"])
def test_taking_a_script_out_builds_no_new_one(page):
    assert not re.search(r"<script", without_scripts(page))


def test_text_around_scripts_stays():
    page = "<scripted>1</scripted><script>x</script>2<script>y</script>3"
    assert without_scripts(page) == "<scripted>1</scripted> 2 3"
    assert without_scripts("<p>a</p><script>never closed") == "<p>a</p><script>never closed"


@pytest.mark.parametrize("page", [
    "<html><body><script>x()</script>Hi</body></html>",
    "<!-- <head> --><html><head></head><body onload=x()>Hi",
    "<html><body>Hi<script>x()",
])
def test_the_script_ban_stands_before_the_whole_page(page):
    saved = viewable_static_html(page, source_url="https://example.com/?a=1&b=\"")
    assert saved.startswith("<!doctype html><html><head><meta charset=\"utf-8\">" + NO_SCRIPTS)
    assert '<base href="https://example.com/?a=1&amp;b=&quot;">' in saved
    assert saved.endswith(without_scripts(page))


def test_plain_text_is_shown_as_text():
    assert "<pre>plain &lt; text</pre>" in viewable_static_html("plain < text")


@given(st.text(alphabet="ab1.-[/ (é_", max_size=14))
@example("[foo.txt")
@example("/a-b.txt")
@example(".com x.com")
def test_names_are_found_as_with_one_pattern(text):
    one_pattern = re.compile(r"(?<![\w\[/])[\w.-]+\.[A-Za-z][A-Za-z0-9]{1,9}\b")
    assert _names_file_or_domain(text) == bool(one_pattern.search(text))


@pytest.mark.parametrize("details", ["(status 200)", "(Status 200, message id ab.c-1)", "(message id a status 200,)",
                                     "( status 200 , status 404 )"])
def test_mail_transport_details_are_removed(details):
    assert _sanitize_email_send_transport_details(f"Sent it {details}.") == "Sent it."


def test_a_very_short_page_may_start_with_comments(tmp_path):
    page = tmp_path / "page.html"
    page.write_text("<!--a--> <!--b--><!DOCTYPE html><html><p>Hi", encoding="utf-8")
    from nullion.artifacts import _deliverable_html_document
    from nullion.artifact_validation import validate_artifact_paths

    assert _deliverable_html_document(page, page.stat().st_size) is validate_artifact_paths([str(page)]).ok
    assert not _deliverable_html_document(page.with_name("missing.html"), 0)


def test_long_odd_text_is_quick():
    began = time.perf_counter()
    _sanitize_email_send_transport_details("(" + "status 200 " * 5_000 + "x")
    _names_file_or_domain("a-." * 50_000)
    for page in ("<script ", "<script>", "<script></script "):
        without_scripts(page * 50_000)
    assert time.perf_counter() - began < 5
