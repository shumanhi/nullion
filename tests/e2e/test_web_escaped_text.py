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


def test_italic_bold_and_struck_text_and_names_with_underscores(tmp_path):
    from tests.e2e.test_web_surface_contracts import _free_port, _open_page, _UvicornThread, _web_app

    reply = (r"_whole words_ and *these* and **bold** and __strong__ and ***both*** and ~~gone~~" "\n\n"
             r"my_file_name.txt, __init__.py, `_code_`, _see https://example.com/a_b_c_ and [the _late_ show](https://example.com/_x_)" "\n\n"
             "https://example.com/invite/_q_")
    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, _errors = _open_page(server.base_url)
        try:
            shown = page.evaluate("""reply => {
                const box = document.createElement('div');
                box.innerHTML = renderMessageText(reply);
                const words = tag => [...box.querySelectorAll(tag)].map(e => e.textContent);
                return {text: box.textContent, em: words('em'), strong: words('strong'), del: words('del'), code: words('code'),
                    links: [...box.querySelectorAll('a')].map(e => e.href)};
            }""", reply)
            assert shown["em"] == ["whole words", "these", "both", "see https://example.com/a_b_c", "late"]
            assert shown["strong"] == ["bold", "strong", "both"] and shown["del"] == ["gone"] and shown["code"] == ["_code_"]
            assert shown["links"] == [
        "https://example.com/a_b_c", "https://example.com/_x_", "https://example.com/invite/_q_"]
            assert "my_file_name.txt, __init__.py" in shown["text"]
        finally:
            browser.close()
            playwright.stop()
