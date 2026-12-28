"""Escaped characters in a reply show as plain characters in the Web app."""
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def test_escaped_characters_show_without_a_backslash(tmp_path):
    from tests.e2e.test_web_surface_contracts import _free_port, _open_page, _UvicornThread, _web_app

    reply = "\n".join((
        r"**PERREOLAND \| NYC**", r"\*not bold\* and a\_b\_c and \<b\>", r"`C:\_kept\|` and \`not code\`",
        r"[Night \[late\] show](https://example.com/a_b)", "", r"| Name | Price |", "| --- | --- |", r"| A \| B | $1 |"))
    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, _errors = _open_page(server.base_url)
        try:
            shown = page.evaluate("""reply => {
                const box = document.createElement('div');
                box.innerHTML = renderMessageText(reply);
                return {text: box.textContent, bold: [...box.querySelectorAll('strong')].map(e => e.textContent),
                    code: [...box.querySelectorAll('code')].map(e => e.textContent), tags: box.querySelectorAll('b, em').length,
                    links: [...box.querySelectorAll('a')].map(e => [e.textContent, e.href]),
                    cells: [...box.querySelectorAll('td')].map(e => e.textContent)};
            }""", reply)
            assert shown["bold"] == ["PERREOLAND | NYC"]
            assert "*not bold* and a_b_c and <b>" in shown["text"] and "`not code`" in shown["text"]
            assert shown["code"] == [r"C:\_kept\|"] and shown["tags"] == 0
            assert shown["links"] == [["Night [late] show", "https://example.com/a_b"]]
            assert shown["cells"] == ["A | B", "$1"]
        finally:
            browser.close()
            playwright.stop()
