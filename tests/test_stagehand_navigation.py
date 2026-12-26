"""Offline contracts for action discovery, target binding and shared extraction."""
import asyncio
from html import escape
import json

from hypothesis import example, given, settings, strategies as st
import pytest

from nullion.plugins.browser_plugin import stagehand_navigation as navigation
from nullion.plugins.browser_plugin.crawl4ai_navigation import TargetUnavailable
from nullion.plugins.browser_plugin.crawl4ai_records import navigation_records


def _view(ordinal, nodes, *, wrong_frame=False, duplicate=False):
    strings = ["page", "other", "data-nullion-eid", *nodes]
    main = {"frameId": 0, "nodes": {"backendNodeId": [1] + list(range(2, len(nodes) + 2)),
             "nodeType": [9] + [1] * len(nodes), "attributes": [[]] + [[2, 3 + i] for i in range(len(nodes))]}}
    sibling = {"frameId": 1, "nodes": {"backendNodeId": [98, 99], "attributes": [[], [2, 3]]}}
    markers = [f"[{ordinal}-1]", "[999-99]"]
    for i, node in enumerate(nodes):
        markers.append(f"[{ordinal + int(wrong_frame)}-{i+2}]")
    if duplicate:
        main["nodes"]["backendNodeId"].append(97)
        main["nodes"]["attributes"].append([2, 3])
    payload = {"messages": [{"content": {"type": "text", "text": "\n".join(markers) + " private-sentinel"}}]}
    return payload, {"strings": strings, "documents": [sibling, main]}


@given(st.integers(0, 95), st.lists(st.uuids().map(str), min_size=1, max_size=9, unique=True),
       st.booleans(), st.booleans(), st.booleans())
def test_observe_binds_exact_frame_and_native_offer(ordinal, nodes, wrong_frame, duplicate, missing):
    request, snapshot = _view(ordinal, nodes, wrong_frame=wrong_frame, duplicate=duplicate)
    window = [{"target": node, "name": "同じ", "url": "https://example.test/shared"} for node in nodes]
    if missing:
        window.pop()
    ids = navigation._observed_targets(request, snapshot, "page", list(reversed(window)))
    expected = {row["target"]: f"{ordinal}-{i+2}" for i, row in enumerate(window)
                if not wrong_frame and not (duplicate and i == 0)}
    assert ids == expected
    assert not navigation._observed_targets(request, snapshot, "missing", window)
    assert not navigation._observed_targets({"messages": []}, snapshot, "page", window)
    for row in window:
        row.update(name="renamed", url="https://example.test/changed")
    assert navigation._observed_targets(request, snapshot, "page", window) == expected


@settings(deadline=None, max_examples=32)
@given(st.lists(st.tuples(st.sampled_from(["東京", "شرط", "Å & ' « »", 'A < X " Z']), st.booleans()),
                min_size=1, max_size=8), st.booleans())
def test_crawl4ai_record_bindings_are_local_and_order_independent(items, conflict):
    rows = [f'<article data-record="r{i}" data-text="{escape(text)}">'
            f'<span data-target="n{i}"></span></article>' if has_id else
            '<article data-text="未確認"><span></span></article>' for i, (text, has_id) in enumerate(items)]
    expected = {f"n{i}": (f"r{i}", text) for i, (text, has_id) in enumerate(items) if has_id}
    if conflict and items[0][1]:
        rows.append('<article data-record="other" data-text="別"><span data-target="n0"></span></article>')
        expected.pop("n0")
    for order in (rows, reversed(rows)):
        assert navigation_records("https://example.test/", "".join(order)) == expected


@settings(deadline=None)  # The first case also imports the optional engine.
@given(st.booleans(), st.booleans(), st.booleans())
def test_engine_selection_never_modifies_shared_browser(enabled, shared, missing):
    with pytest.MonkeyPatch.context() as patch:
        import sys

        patch.setenv("NULLION_BROWSER_NAVIGATION_ENGINE", "stagehand" if enabled else "playwright")
        if missing:
            patch.setitem(sys.modules, "stagehand.extension_assets", None)
        metrics = {}
        nav = navigation.worker_navigation("http://127.0.0.1:1" if shared else None, metrics)
        if shared or not enabled:
            assert nav is None
            assert bool(metrics.get("stagehand_shared_browser")) == (shared and enabled)
        elif missing:
            assert nav.args == [] and metrics["stagehand_unavailable"] == 1
        else:
            assert len(nav.args) == 3
            assert not any("*" in arg or "unsafe-extension" in arg for arg in nav.args)


@settings(deadline=None)
@given(st.integers(0, 50), st.booleans(), st.booleans())
@example(0, True, True)
def test_scoped_choices_exclude_siblings_and_keep_native_only_targets(ordinal, reverse, stale):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

    rows = [{"name": "同じ", "target": name, "foreground": True, "local": True,
             "record": (name, text)} for name, text in (("a", "乙"), ("b", "甲"))]
    if reverse:
        rows.reverse()
    captured = []

    class Model:
        action_tool = "browser_control_action"
        performance = {}

        async def choose(self, messages, system, actions):
            body = messages[-1]["content"].split(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, 1)[1].strip()
            controls, _ = json.JSONDecoder().raw_decode(body)
            assert actions.schema["properties"]["target"]["enum"] == [c["target"] for c in controls]
            by_record = {c["record_text"]: c for c in controls}
            assert by_record["乙"]["stalled_methods"] == ["click"]
            assert "stalled_methods" not in by_record["甲"]
            captured.append(by_record["甲"]["target"])
            return self.action_tool, actions.resolve({"method": "click", "target": captured[0]})

    async def choose():
        nav = navigation.StagehandNavigation(Model.performance)
        nav.page = SimpleNamespace(locator=lambda selector: selector)
        nav.frame_id = "page"
        proposals = []
        request, first = _view(ordinal, ["b"])
        _, second = _view(ordinal, ["new" if stale else "b"])
        nav.session = SimpleNamespace(send=AsyncMock(side_effect=[first, second]))

        async def observe(*args, **kwargs):
            result = await nav._generate(SimpleNamespace(model_dump=lambda **_: request))
            elements = result.model_dump(mode="json")["structured_content"]["elements"]
            proposals.extend(e["elementId"] for e in elements)
            return SimpleNamespace(data=elements)

        nav.sdk = SimpleNamespace(observe=observe)
        for turn in range(2):
            if turn:
                rows.reverse()
                if stale:
                    current, = [row for row in rows if row["target"] == "b"]
                    current.update(target="new", record=("new-record", "甲"))
            plan = nav.plan(Model(), "甲", rows, stalled_actions={("a", "click", ())})
            if turn and stale:
                with pytest.raises(TargetUnavailable):
                    await plan
            else:
                assert (await plan).target == "b"
        assert proposals == [f"{ordinal}-2"] * (1 if stale else 2)
        assert len(captured) == 2 and (captured[0] != captured[1]) == stale

    asyncio.run(choose())


@given(st.integers(1, 90), st.booleans(), st.sampled_from(["stagehand_shared_browser", "stagehand_proposals",
         "stagehand_attached", "stagehand_targets", "stagehand_observations", "stagehand_attach_ms", "stagehand_unavailable"]))
def test_metrics_do_not_overwrite_evidence_or_admit_private_fields(number, valid, key):
    from nullion.source_observation_contract import compact_source_observations

    output = {"result_kind": "source_observations", "report_status": "completed",
              "observations": [{"label": "時刻", "value": "15:30", "quote": "15:30", "source_id": 0}],
              "performance": {key: number if valid else "private", "other": number, "tree": "private"}}
    compact = compact_source_observations(output)
    assert compact["observations"][0]["value"] == "15:30"
    assert compact.get("performance", {}) == ({key: number} if valid else {})
    orphan = {**output, "observations": [{"source_index": 0, "value": "別"}]}
    assert not compact_source_observations(orphan)["observations"]


@settings(deadline=None)
@given(st.sampled_from(["before", "after", "repeat", "no_callback", "snapshot", "normal", "missing_action"]),
       st.sampled_from(["select", "report", "provider_failure"]), st.integers(0, 30))
@example(when="before", intent="select", frame=0)
def test_observer_failure_cannot_multiply_or_swallow_a_decision(when, intent, frame):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    request, snapshot = _view(frame, ["original"])
    payload = SimpleNamespace(model_dump=lambda **_: request)
    sent = []

    class Model:
        action_tool = "browser_control_action"
        performance = {}

        async def choose(self, messages, system, actions):
            sent.append(messages)
            if intent == "provider_failure":
                raise RuntimeError("agent failed")
            if intent == "report":
                return "record_browser_evidence", {}
            target, = actions.schema["properties"]["target"]["enum"]
            return self.action_tool, actions.resolve({"target": target, "method": "click"})

    async def check():
        nav = navigation.StagehandNavigation(Model.performance)
        nav.page = SimpleNamespace(locator=lambda selector: selector)
        nav.frame_id = "page"
        nav.session = SimpleNamespace(send=AsyncMock(return_value=snapshot,
            side_effect=RuntimeError() if when == "snapshot" else None))
        async def observe(*_, page, **options):
            assert page is nav.page and options["cache"] is False
            if when == "before":
                raise TimeoutError
            if when == "no_callback":
                return SimpleNamespace(data=[])
            value = await nav._generate(payload)
            if when == "repeat":
                assert not (await nav._generate(payload)).model_dump(mode="json")["structured_content"]["elements"]
            if when == "after":
                raise TimeoutError
            return SimpleNamespace(data=[] if when == "missing_action" else value.model_dump(mode="json")["structured_content"]["elements"])

        nav.sdk = SimpleNamespace(observe=observe)
        rows = [{"name": "起点", "target": "original", "foreground": True}]
        try:
            if intent == "provider_failure":
                with pytest.raises(RuntimeError, match="agent failed"):
                    await nav.plan(Model(), "資料", rows)
            else:
                action = await nav.plan(Model(), "資料", rows)
                assert (action.target if action else None) == ("original" if intent == "select" else None)
        finally:
            assert not (await nav._generate(payload)).model_dump(mode="json")["structured_content"]["elements"]
        assert len(sent) == 1 and "private-sentinel" not in str(sent)

    asyncio.run(check())


@settings(deadline=None)
@given(st.booleans())
@example(after_choice=False)
def test_observer_cancellation_cannot_select_or_run_a_second_model(after_choice):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    async def check():
        request, snapshot = _view(0, ["issued"])
        started = asyncio.Event()
        stop = asyncio.Event()
        nav = navigation.StagehandNavigation({})
        nav.page = SimpleNamespace(locator=lambda selector: selector)
        nav.frame_id = "page"
        nav.session = SimpleNamespace(send=AsyncMock(return_value=snapshot))
        payload = SimpleNamespace(model_dump=lambda **_: request)
        calls = []

        class Model:
            action_tool = "action"
            performance = {}

            async def choose(self, messages, system, actions):
                calls.append(1)
                if not after_choice:
                    started.set()
                    await stop.wait()
                target, = actions.schema["properties"]["target"]["enum"]
                return "action", actions.resolve({"target": target, "method": "click"})

        async def observe(*args, **kwargs):
            await nav._generate(payload)
            started.set()
            await stop.wait()

        nav.sdk = SimpleNamespace(observe=observe)
        plan = asyncio.create_task(nav.plan(Model(), "指定", [{"target": "issued", "foreground": True}]))
        await asyncio.wait_for(started.wait(), 2)
        plan.cancel()
        with pytest.raises(asyncio.CancelledError):
            await plan
        assert calls == [1] and nav._request is None
        assert not (await nav._generate(payload)).model_dump(mode="json")["structured_content"]["elements"]

    asyncio.run(check())


@given(st.booleans(), st.booleans())
def test_optional_extraction_cannot_discard_valid_siblings(present, fails):
    from unittest.mock import AsyncMock, patch
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin import adaptive_browser as browser
    from nullion.plugins.browser_plugin import crawl4ai_records as records

    captured = {"actions": [{"target": "a"}, {"target": "b"}], "url": "https://example.test/",
                "text": "表示", "row_markup": "markup" if present else ""}
    page = SimpleNamespace(evaluate=AsyncMock(return_value=captured))
    with (patch.object(browser, "wait_for_document", new=AsyncMock()),
          patch.object(records, "navigation_records", return_value={"a": ("r", "A")},
                       side_effect=ValueError() if fails else None) as extract):
        result = asyncio.run(browser._capture_ready_page(page, records=True))
    assert result["text"] == "表示" and "row_markup" not in result
    assert extract.call_count == int(present)
    assert result["actions"][0].get("record") == (("r", "A") if present and not fails else None)
    assert "record" not in result["actions"][1]


@settings(deadline=None)
@given(st.sampled_from(["normal", "connect", "create", "missing", "ambiguous"]), st.booleans())
def test_attachment_scopes_the_live_target_and_releases_every_acquired_resource(mode, reverse):
    from contextlib import AsyncExitStack
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, patch
    import stagehand

    async def check():
        nav = navigation.StagehandNavigation({})
        target = SimpleNamespace(page_id="owned", url="about:blank", title="同じ")
        sibling = SimpleNamespace(page_id="other", url=target.url, title=target.title)
        pages = [sibling]
        if mode != "missing":
            pages.append(target)
        if mode == "ambiguous":
            pages.append(target)
        context = SimpleNamespace(pages=AsyncMock(return_value=pages[::-1] if reverse else pages))
        browser = SimpleNamespace(context=context, disconnect=AsyncMock())
        sdk = SimpleNamespace(browser=browser, close=AsyncMock())
        session = SimpleNamespace(send=AsyncMock(return_value={"frameTree": {"frame": {"id": "root"}}}))
        connect = AsyncMock(return_value=browser, side_effect=TimeoutError() if mode == "connect" else None)
        create = AsyncMock(return_value=sdk, side_effect=RuntimeError() if mode == "create" else None)
        with (patch.object(stagehand.local_browser, "connect", connect), patch.object(stagehand.Stagehand, "create", create)):
            async with AsyncExitStack() as stack:
                await nav.attach(stack, "http://127.0.0.1:1", "owned", session)
                assert nav.page is (target if mode == "normal" else None)
                assert nav.performance.get("stagehand_attached", 0) == int(mode == "normal")
                if mode == "normal":
                    assert nav.frame_id == "root"
        assert connect.await_count == 1
        assert browser.disconnect.await_count == int(mode != "connect")
        assert sdk.close.await_count == int(mode not in {"connect", "create"})

    asyncio.run(check())
