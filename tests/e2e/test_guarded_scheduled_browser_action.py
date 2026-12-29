"""Run a saved, constrained browser action through the scheduled delivery workflow."""
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import subprocess
from threading import Thread
import time
from urllib.parse import parse_qs

import pytest

from tests.e2e.local_page_check import answered_page_check

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E only")


@pytest.mark.parametrize("case", [
    "only_other_option", "available", "network_denied", "missing_unmarked_control", "closed_marked",
    "submit", "already_in_cart", "submission_no_match", "submission_redirect",
    "submission_not_acknowledged", "duplicate_option_id", "wrong_option_metadata", "label_points_elsewhere",
    "raw_cdp_submit", "raw_cdp_submission_redirect", "saved_purchase", "saved_checkout", "saved_cancel", "raw_cdp_saved_purchase",
])
def test_scheduled_action_checks_and_submits_only_the_exact_saved_option(tmp_path, monkeypatch, case):
    from nullion import crons
    from nullion.cron_delivery import (
        CronRunDeliveryCallbacks, cron_delivery_block_reason, run_cron_delivery_workflow,
        run_single_agent_cron_turn,
    )
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.tracker_status import tracker_statuses

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "missing.env"))
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "playwright")
    monkeypatch.setenv("NULLION_BROWSER_HEADLESS", "true")
    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "false")
    if case.startswith("raw_cdp_"):
        from nullion.plugins.browser_plugin.backends.cdp_backend import CDPBackend
        from playwright.sync_api import sync_playwright

        case = case.removeprefix("raw_cdp_")
        profile = tmp_path / "chrome"
        with sync_playwright() as playwright:
            chrome_binary = playwright.chromium.executable_path
        chrome = subprocess.Popen(
            [chrome_binary, "--headless=new", "--no-sandbox", "--no-first-run",
             "--remote-debugging-port=0", f"--user-data-dir={profile}", "about:blank"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        monkeypatch.setenv("NULLION_BROWSER_BACKEND", "cdp")
        port_file = profile / "DevToolsActivePort"

        async def use_raw_transport(backend):
            return backend._browser or await backend._ensure_raw_browser()

        monkeypatch.setattr(CDPBackend, "_ensure_browser", use_raw_transport)
    else:
        chrome = None
    db = tmp_path / "runtime.db"
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", db)
    approved_label = "Première série"
    posts = []
    visits = []
    form_mode = case in {"submit", "already_in_cart", "submission_no_match", "submission_redirect",
                         "submission_not_acknowledged", "duplicate_option_id",
                         "wrong_option_metadata", "label_points_elsewhere", "saved_purchase", "saved_checkout", "saved_cancel"}
    cart = {"unrelated": 3}
    if case == "already_in_cart":
        cart["approved"] = 1

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            if answered_page_check(self):
                return
            visits.append(self.path)
            if self.path == "/options":
                disabled = " disabled" if case in {"only_other_option", "submission_no_match"} else ""
                event_ref = "wrong" if case == "wrong_option_metadata" else "événement"
                label_for = "general" if case == "label_points_elsewhere" else "early"
                option = ("" if case in {"missing_unmarked_control", "closed_marked"} else
                    f'<input type="radio" name="tier" id="early" value="approved" data-event="{event_ref}"{disabled}>')
                row_class = "row closed" if case == "closed_marked" else "row"
                other_id = "approved" if case == "duplicate_option_id" else "other"
                body = f"""<form method="post" action="/submit">
                    <div id="options">
                      <div class="{row_class}"><label for="{label_for}">{approved_label}</label>{option}</div>
                      <div class="row"><label for="general">一般入場</label>
                        <input type="radio" name="tier" id="general" value="{other_id}" checked></div>
                    </div>
                    <button type="submit">{"Acheter" if case == "saved_purchase" else "Ajouter"}</button>
                </form>"""
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Set-Cookie", "test-basket=context; Path=/; HttpOnly")
            self.end_headers()
            self.wfile.write(body.encode())

        def do_POST(self):
            data = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
            posts.append((self.path, data))
            if self.path != "/submit" or self.headers.get("Cookie") != "test-basket=context":
                self.send_error(403)
                return
            if case == "submission_redirect":
                self.send_response(307)
                self.send_header("Location", "/checkout")
                self.end_headers()
                return
            if data != {"article":["approved"], "nombre":["1"], "événement":["événement"]}:
                self.send_error(400)
                return
            accepted = case != "submission_not_acknowledged"
            if accepted:
                cart["approved"] = cart.get("approved", 0) + 1
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"statut": 0 if accepted else False}).encode())

        def log_message(self, *_):
            pass

    source = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    Thread(target=source.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{source.server_port}"
    plan = {
        "submission_mode": "observe",
        "source_url": base + "/options",
        "results_selector": "#options",
        "row_selector": ".row",
        "label_selector": "label",
        "option_selector": "input",
        "unavailable_selector": ".closed",
        "targets": [{"source_label": approved_label}],
    }
    if form_mode:
        plan.update(submission_mode="form_post", submission={
            "url": base + ({"saved_checkout":"/checkout/submit", "saved_cancel":"/orders/cancelBooking"}.get(case) or "/submit"), "option_field": "article",
            "fields": {"nombre":"1", "événement":"événement"},
            "success_field": "statut", "success_value": 0,
            "option_field_checks": [{"field":"événement", "attribute":"data-event"}],
        })
    runtime = bootstrap_persistent_runtime(db)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id="local-source", principal_id=GLOBAL_PERMISSION_PRINCIPAL, kind=BoundaryKind.OUTBOUND_NETWORK,
        mode=PolicyMode.DENY if case == "network_denied" else PolicyMode.ALLOW,
        selector="*", created_by="operator", created_at=datetime.now(UTC),
    ))
    registry = ToolRegistry()
    if chrome is not None:
        try:
            deadline = time.monotonic() + 8
            while chrome.poll() is None and not port_file.exists() and time.monotonic() < deadline:
                time.sleep(.05)
            port = int(port_file.read_text().splitlines()[0])
            monkeypatch.setenv("NULLION_BROWSER_CDP_URL", f"http://127.0.0.1:{port}")
        except BaseException:
            chrome.terminate()
            chrome.wait(timeout=5)
            source.shutdown()
            source.server_close()
            raise
    register_browser_tools(registry, policy=BrowserPolicy())
    job = crons.add_cron("Contrôle", "0 0 1 1 *", "選択した枠だけ実行する。",
        enabled=form_mode, delivery_channel="web", delivery_target="web:fixture",
        artifact_delivery_options={"alert_delivery_mode":"verified_matches_only", "guarded_browser_action":plan})
    with pytest.raises(ValueError, match="new explicit browser contract"):
        crons.update_cron(job.id, task="別の作業。")
    notices = []

    def agent(job, conversation_id):
        return run_single_agent_cron_turn(job, conversation_id, label="Scheduled task",
            orchestrator=None, runtime=runtime, tool_registry=registry, settings=None)

    try:
        callbacks = CronRunDeliveryCallbacks(
            effective_channel=lambda job: "web", delivery_target=lambda job, channel: "web:fixture",
            run_agent_turn=agent, record_event=lambda *args, **kwargs: None,
            block_reason=cron_delivery_block_reason,
            save_web_delivery=lambda *args: notices.append(args[2]) or True,
            send_platform_delivery=lambda *args: pytest.fail("Unexpected external delivery"),
            health_store_path=db,
        )
        result = run_cron_delivery_workflow(job, label="Scheduled task", callbacks=callbacks)
        expected = {"only_other_option":"no_match", "available":"available",
                    "network_denied":"unverified", "missing_unmarked_control":"unverified",
                    "closed_marked":"no_match", "submit":"submitted", "already_in_cart":"submitted",
                    "submission_no_match":"no_match", "submission_redirect":"unverified",
                    "submission_not_acknowledged":"unverified", "duplicate_option_id":"unverified",
                    "wrong_option_metadata":"unverified", "label_points_elsewhere":"unverified",
                    "saved_purchase":"unverified", "saved_checkout":"unverified", "saved_cancel":"unverified"}[case]
        assert result["guarded_browser_outcome"] == expected, result
        if case == "network_denied":
            assert not visits
        expected_posts = case in {"submit", "already_in_cart", "submission_redirect", "submission_not_acknowledged"}
        expected_payload = {"article":["approved"], "nombre":["1"], "événement":["événement"]}
        assert posts == ([("/submit", expected_payload)] if expected_posts else [])
        assert set(visits) <= {"/options", "/favicon.ico"}
        expected_cart = {"unrelated":3}
        if expected == "submitted":
            expected_cart["approved"] = 2 if case == "already_in_cart" else 1
            assert crons.get_cron(job.id).enabled is False
        assert cart == expected_cart
        if case in {"saved_purchase", "saved_checkout", "saved_cancel"}:
            # A job never buys. The message says what is left, and nothing was sent.
            assert result["reason"] == "press_left_to_person" and len(notices) == 1 and "Not done" in notices[0], (result, notices)
            return
        assert len(notices) == int(expected in {"available", "submitted"})
        if notices:
            assert approved_label in notices[0]
            assert ("Added to the cart" in notices[0]) == (expected == "submitted")
        health = tracker_statuses(db, [job])[job.id]
        assert health["last_outcome"] == ("match" if notices else "incomplete" if expected == "unverified" else "no_match")
        if case == "submission_not_acknowledged":
            runtime = bootstrap_persistent_runtime(db)
            updated = crons.update_cron(job.id, delivery_target="web:another-fixture",
                artifact_delivery_options={**job.artifact_delivery_options, "doctor_monitoring_enabled":False})
            second = run_cron_delivery_workflow(updated, label="Scheduled task", callbacks=callbacks)
            assert second["reason"] == "prior_submission_unconfirmed"
            assert posts == [("/submit", expected_payload)]
    finally:
        registry.run_cleanup_hooks()
        source.shutdown()
        source.server_close()
        if chrome is not None:
            chrome.terminate()
            chrome.wait(timeout=5)
