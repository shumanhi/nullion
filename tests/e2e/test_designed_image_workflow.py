"""Actual PNG rendering and delivery through HTTP/Telegram and Code Mode."""
import json
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def _chromium(monkeypatch):
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        monkeypatch.setenv("NULLION_CHROMIUM_EXECUTABLE", p.chromium.executable_path)
