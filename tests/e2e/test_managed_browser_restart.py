"""The full restart route clears work tabs and keeps the managed browser profile."""
import json
import os
import subprocess
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


def test_full_web_restart_reopens_managed_browser_with_clean_tabs(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from playwright.sync_api import sync_playwright
    from websockets.exceptions import ConnectionClosed
    from websockets.sync.client import connect

    from nullion import web_app
    from nullion.plugins.browser_plugin.backends import auto_backend
    from nullion.plugins.browser_plugin.backends.cdp_backend import _read_json_url
    from nullion.tools import ToolRegistry
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.e2e.test_web_surface_contracts import _free_port

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "NULLION_HOME" / ".env"))
    port = _free_port()
    endpoint = f"http://127.0.0.1:{port}"
    profile = tmp_path / "NULLION_HOME" / "browser-profiles" / "chromium"
    with sync_playwright() as playwright:
        executable = playwright.chromium.executable_path
        chrome_flags = ["--headless=new", "--no-sandbox"]
        monkeypatch.setenv("NULLION_BROWSER_CDP_URL", endpoint)
        monkeypatch.setenv("NULLION_BROWSER_PATH", executable)
        monkeypatch.setenv("NULLION_BROWSER_PREFERRED", "chromium")
        monkeypatch.delenv("NULLION_BROWSER_HEADLESS", raising=False)
        monkeypatch.delenv("NULLION_BROWSER_USER_DATA_DIR", raising=False)
        monkeypatch.setattr(web_app, "_schedule_process_restart", lambda: None)
        monkeypatch.setattr(web_app, "_restart_non_web_services", lambda: "Restarted chat services.")
        monkeypatch.setattr(auto_backend, "_managed_cdp_launch_flags", lambda host: chrome_flags)
        from nullion import desktop_entrypoint
        monkeypatch.setattr(desktop_entrypoint, "schedule_desktop_reload", lambda **kwargs: None)

        original = subprocess.Popen(
            [executable, *chrome_flags, f"--remote-debugging-port={port}", f"--user-data-dir={profile}", "about:blank"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

        def browser_socket():
            return _read_json_url(endpoint + "/json/version")["webSocketDebuggerUrl"]

        def close_browser():
            with connect(browser_socket(), open_timeout=3) as client:
                client.send(json.dumps({"id": 1, "method": "Browser.close"}))
                try:
                    client.recv(timeout=3)
                except ConnectionClosed:
                    pass

        try:
            for _ in range(40):
                if auto_backend._is_cdp_reachable_at("127.0.0.1", port):
                    break
                if original.poll() is not None:
                    pytest.fail("Fixture browser did not start")
                time.sleep(0.1)
            old_socket = browser_socket()
            assert auto_backend._managed_profile_processes(executable) == [(original.pid, port)]
            attached = playwright.chromium.connect_over_cdp(endpoint)
            context = attached.contexts[0]
            context.add_cookies([{
                "name": "saved-session", "value": "still-signed-in", "url": "https://example.invalid",
                "expires": time.time() + 3600,
            }])
            for index in range(3):
                context.new_page().goto(f"data:text/html,<title>Old work {index}</title>")
            assert len(context.pages) >= 3
            attached.close()

            with TestClient(web_app.create_app(runtime, None, ToolRegistry())) as client:
                response = client.post("/api/restart")
                assert response.status_code == 200, response.text
                assert (response.json()["browser_restart"] or {}).get("ok") is True, response.text

            assert browser_socket() != old_socket
            assert original.wait(timeout=5) == 0
            attached = playwright.chromium.connect_over_cdp(endpoint)
            context = attached.contexts[0]
            assert len(context.pages) == 1
            assert context.pages[0].url in {"about:blank", "chrome://newtab/", "chrome://new-tab-page/"}
            cookies = {cookie["name"]: cookie["value"] for cookie in context.cookies()}
            assert cookies["saved-session"] == "still-signed-in"
            attached.close()
        finally:
            if auto_backend._is_cdp_reachable_at("127.0.0.1", port):
                close_browser()
            if original.poll() is None:
                original.terminate()
                original.wait(timeout=5)
