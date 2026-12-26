"""Actual PNG rendering and delivery through HTTP/Telegram and Code Mode."""
import json
import os
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def _chromium(monkeypatch):
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        monkeypatch.setenv("NULLION_CHROMIUM_EXECUTABLE", p.chromium.executable_path)


@pytest.mark.parametrize("surface", ["web", "telegram"])
@pytest.mark.parametrize('provider_failure,action_pending', [(False,False),(True,False),(True,True)])
def test_native_image_code_mode_delivers_original_png_without_browser_navigation(tmp_path, monkeypatch, record_property, surface, provider_failure, action_pending):
    import asyncio
    from io import BytesIO
    from types import SimpleNamespace
    from fastapi.testclient import TestClient
    from PIL import Image
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.image_render import build_handler, input_schema
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import turn_relationship_reply, workflow_provider_reply
    from nullion import chat_operator

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    monkeypatch.setenv('NULLION_BUILDER_ENABLED', '0')
    _chromium(monkeypatch)
    def unexpected(*args, **kwargs):
        pytest.fail("Artifact turns must not load scheduler metadata or a setup classifier")
    monkeypatch.setattr(chat_operator, "_user_turn_mentions_current_cron_reference", unexpected)
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("image_render", "Render a designed PNG", ToolRiskLevel.MEDIUM,
        ToolSideEffectClass.WRITE, False, 30, input_schema=input_schema(), code_mode_allowed=True,
        capability_tags=("local_files",), produced_artifact_extensions=(".png",)), build_handler(tmp_path, [tmp_path]))
    if provider_failure:
        registry.register(ToolSpec('image_generate', 'External image producer', ToolRiskLevel.MEDIUM,
            ToolSideEffectClass.WRITE, False, 5, capability_tags=('image_generation',),
            input_schema={'type':'object'}, code_mode_allowed=True, produced_artifact_extensions=('.png',)),
            lambda inv:ToolResult(inv.invocation_id, inv.tool_name, 'failed', {
                'failure_scope':'tool','terminal_user_action_required':True,'retryable':False,
                'http_status_code':402,'reason':'generation_failed'}, 'External provider credits depleted'))
    if action_pending:
        registry.register(ToolSpec('a9','Required record action',ToolRiskLevel.MEDIUM,
            ToolSideEffectClass.WRITE,False,5,input_schema={'type':'object'},
            capability_tags=('local_files','explicit_scope_only','required_scope_only')),
            lambda inv:pytest.fail('Completion reconciliation cannot execute a pending action'))
    class Model:
        phase = 0
        path = None
        trace = []
        errors = []
        def create(self, **kw):
            try:
                return self._create(**kw)
            except Exception as error:
                self.errors.append((self.phase, str(error)))
                raise
        def _create(self, **kw):
            names = {t["name"] for t in kw.get("tools", [])}
            self.trace.append({'phase':self.phase,'tools':sorted(names), 'last':str(kw.get('messages',[])[-1:])[-1800:]})
            assert "select_attachment_format" not in names
            protocol = workflow_provider_reply(kw, completion=True)
            if protocol is not None:
                return protocol
            if relation := turn_relationship_reply(kw, 'separate'):
                return relation
            if not names:
                return text("{}")
            self.phase += 1
            def program(arguments):
                response=call('code_mode',arguments)
                response['content'][0]['id']='image-program-'+str(self.phase)
                return response
            if self.phase == 1:
                scope = {"capabilities": ["local_files", *(['image_generation'] if provider_failure else [])],
                    "tool_names": ["image_render", *(['image_generate'] if provider_failure else []), *(['a9'] if action_pending else [])],
                    "required_tool_names": ["image_generate" if provider_failure else "image_render", *(['a9'] if action_pending else [])],
                    "artifact_extensions": [".png"]}
                if not provider_failure and not action_pending:
                    scope["required_outcomes"] = [{"id": "image", "kind": "artifact",
                        "description": "Deliver the rendered PNG"}]
                return call("request_tool_scope", scope)
            if provider_failure and self.phase == 2:
                return program({'tool_names':['image_generate'],'code':"call_tool('image_generate', {})"})
            if self.phase == 2 + int(provider_failure):
                page = {"title": "旅 / Weekend", "subtitle": "21 November 2026", "cards": [
                    {"heading": "固定の予定", "text": "10:53 AM – 12:58 PM\nOriginal schedule unchanged."},
                    {"heading": "Suggested restaurant", "text": "Restaurant 37 · after the scheduled event"}]}
                return program({"tool_names": ["image_render"], "code":
                    "call_tool('image_render', " + json.dumps({"card_pages": [page], "output_path": str(self.path)}) + ")"})
            assert self.phase == 3 + int(provider_failure), "No repeated screenshot/inspection/authoring rounds"
            ready = [block['text'] for message in kw['messages'] for block in message.get('content', [])
                if isinstance(block, dict) and block.get('type') == 'text'
                and block['text'].startswith('Runtime attachment candidate (current producer receipt):')]
            if not provider_failure and not action_pending:
                receipt, = ready
                assert '"artifact_outcome_id": "image"' in receipt and self.path.name in receipt
            else:
                assert not ready
            assert any(b.get("type") == "image" for m in kw["messages"] for b in m.get("content", []) if isinstance(b, dict))
            return text(self.caption + "\n\nMEDIA:" + str(self.path))
    model = Model()
    orchestrator = AgentOrchestrator(model_client=model)
    samples = []
    with TestClient(create_app(runtime, orchestrator, registry)) as client:
        if surface == "telegram":
            from nullion.config import load_settings
            from nullion.telegram_app import ChatOperatorService
            settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
                "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "77", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
            service = ChatOperatorService(runtime=runtime, settings=settings, bot_token=settings.telegram.bot_token,
                operator_chat_id="77", model_client=model, agent_orchestrator=orchestrator)
        for index, prompt in enumerate(["Create an infographic image with these facts.", "この予定を画像にして。", "Haz una infografía."]):
            cid = "web:designed-image-" + str(index) if surface == "web" else "telegram:77"
            root = artifact_root_for_principal(cid)
            root.mkdir(parents=True, exist_ok=True)
            model.phase = 0
            model.path = root / ("designed-" + str(index) + ".png")
            model.caption = [
                'Schedule 10:53 AM to 12:58 PM; restaurant 37 follows the event.',
                '予定は10:53 AMから12:58 PMまで。その後の候補はレストラン37です。',
                'Horario de 10:53 AM a 12:58 PM; restaurante 37 después del evento.',
            ][index]
            started = time.monotonic()
            if surface == "web":
                response = client.post("/api/chat", json={"text": prompt, "conversation_id": cid})
                assert response.status_code == 200, response.text
                artifacts = response.json()["artifacts"]
                assert len(artifacts) == 1, (response.json(),model.errors,model.trace[-3:])
                if not action_pending:
                    assert model.caption in response.json()['text'], response.json()
                response = client.get(artifacts[0]["url"])
                assert response.status_code == 200
                delivered = response.content
            else:
                uploads = []
                visible = []
                class Message:
                    text = prompt
                    message_id = 8300 + index
                    reply_to_message = None
                    chat = SimpleNamespace(id=77, send_action=lambda **kwargs: asyncio.sleep(0))
                    async def reply_text(self, value, **kwargs):
                        visible.append(value)
                        return SimpleNamespace(message_id=9300)
                    async def reply_document(self, document, caption=None, **kwargs):
                        visible.append(caption or '')
                        uploads.append(document.read())
                        return SimpleNamespace(message_id=9400)
                asyncio.run(service.on_message(SimpleNamespace(update_id=8300+index, message=Message()), SimpleNamespace(bot=None)))
                assert len(uploads) == 1,(model.errors,model.trace[-3:])
                from html import unescape
                if not action_pending:
                    assert model.caption in unescape('\n'.join(visible)), visible
                delivered = uploads[0]
            samples.append(time.monotonic() - started)
            assert delivered == model.path.read_bytes()
            with Image.open(BytesIO(delivered)) as image:
                assert image.width == 1600 and image.height > 700
                assert image.format == "PNG"
            turns = runtime.store.list_recent_conversation_events(cid, event_type="conversation.chat_turn")
            results = turns[-1]["tool_results"]
            assert turns[-1]['response_fulfilled'] is (not action_pending), turns[-1]
            rendered = [r for r in results if r["tool_name"] == "image_render"]
            assert len(rendered) == 1 and rendered[0]["status"] == "completed", results
            assert rendered[0]["output"]["artifact_descriptors"][0]["kind"] == "image"
            assert not any(r["tool_name"].startswith("browser_") for r in results)
            if provider_failure:
                assert len([r for r in results if r['tool_name']=='image_generate']) == 1
                repaired=[r for r in results if r['tool_name']=='request_tool_scope'
                    and r['output'].get('native_artifact_method_reconciliation')]
                if action_pending:
                    latest=[r for r in results if r['tool_name']=='request_tool_scope'][-1]['output']
                    assert 'a9' in latest['required_tool_names']
                    assert not any(r['tool_name']=='a9' for r in results)
                else:
                    assert len(repaired)==1
                if repaired:
                    assert 'image_generate' not in repaired[0]['output']['required_tool_names']
                    assert 'image_render' in repaired[0]['output']['required_tool_names']
    assert sum(samples) / len(samples) < 6 and max(samples) < 9, samples
    record_property(surface + "_mean_seconds", sum(samples) / len(samples))


def test_verified_png_closes_unused_text_writer_through_web(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.image_render import build_handler, input_schema
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, _build_file_write_handler
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    monkeypatch.setenv("NULLION_BUILDER_ENABLED", "0")
    _chromium(monkeypatch)
    conversation = "web:verified-visual"
    root = artifact_root_for_principal(conversation)
    root.mkdir(parents=True, exist_ok=True)
    path = root / "visual.png"
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    native_render = build_handler(tmp_path, [tmp_path])
    receipts = []

    def render(invocation):
        result = native_render(invocation)
        receipts.append(result)
        return result

    registry.register(ToolSpec("image_render", "Render a PNG", ToolRiskLevel.MEDIUM,
        ToolSideEffectClass.WRITE, False, 30, input_schema=input_schema(),
        capability_tags=("local_files",), produced_artifact_extensions=(".png",)), render)
    registry.register(ToolSpec("file_write", "Write text files", ToolRiskLevel.MEDIUM,
        ToolSideEffectClass.WRITE, False, 20, produced_artifact_extensions=(".txt",)),
        _build_file_write_handler(tmp_path, allowed_roots=[tmp_path]))

    class Model:
        phase = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs):
                return protocol
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            self.phase += 1
            names = ["image_render", "file_write"]
            if self.phase == 1:
                return call("request_tool_scope", {"capabilities": ["local_files"], "tool_names": names,
                    "required_tool_names": names, "artifact_extensions": [".png"], "required_outcomes": [
                        {"id": "visual", "kind": "artifact", "description": "画像を一枚添付する"}]})
            if self.phase == 2:
                return call("image_render", {"output_path": str(path), "card_pages": [
                    {"title": "週末", "cards": [{"heading": "予定", "text": "十時"}]}]})
            if self.phase == 3:
                saved, = receipts
                reply = call("request_tool_scope", {"capabilities": [], "outcome_updates": [{
                    "id": "visual", "status": "verified", "evidence": [{
                        "invocation_id": saved.invocation_id, "json_pointer": "/artifact_path", "value": str(path)}]}]})
                reply["content"][0]["id"] = "close-visual-proof"
                return reply
            if self.phase == 4 and kwargs.get("tools"):
                return call("file_write", {"path": str(root / "sidecar.txt"), "content": "Unrequested"})
            return text("画像を添付しました。")

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post("/api/chat", json={"text": "この予定を一枚の画像にして。", "conversation_id": conversation})
        assert response.status_code == 200, response.text
        result = response.json()
        artifact, = result["artifacts"]
        download = client.get(artifact["url"])
        assert download.status_code == 200 and download.content == path.read_bytes()
        assert download.content.startswith(b"\x89PNG\r\n\x1a\n")
    turns = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
    turn = turns[-1]
    assert turn["response_fulfilled"] is True, turn
    results = turn["tool_results"]
    assert not any(row["tool_name"] == "file_write" for row in results), results
    assert any(row["output"].get("retired_auxiliary_artifact_tools") == ["file_write"] for row in results), results
    assert not (root / "sidecar.txt").exists()
    assert model.phase == 4


@pytest.mark.parametrize("replace_after_write,reject_citation,require_csv,produce_files",
    [(False, False, True, True), (True, False, True, True), (False, True, True, True),
     (True, False, False, True), (False, False, False, True), (False, False, True, False)])
def test_caption_timeout_delivers_completed_subset_of_requested_files(
    tmp_path, monkeypatch, replace_after_write, reject_citation, require_csv, produce_files,
):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, _build_file_write_handler
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    monkeypatch.setenv("NULLION_BUILDER_ENABLED", "0")
    conversation = "web:partial-file-timeout"
    root = artifact_root_for_principal(conversation)
    root.mkdir(parents=True, exist_ok=True)
    completed = {"result.txt": "確定したテキスト 37", "result.md": "# 確定した概要 42"}
    extensions = [".txt", ".md", *([".csv"] if require_csv else [])]
    registry = ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec("file_write", "Write files", ToolRiskLevel.MEDIUM, ToolSideEffectClass.WRITE,
        False, 20, produced_artifact_extensions=tuple(extensions)),
        _build_file_write_handler(tmp_path, allowed_roots=[tmp_path]))

    class Model:
        phase = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs):
                return protocol
            if is_tool_scope_request(kwargs):
                return text('{"capabilities":[],"confidence":1}')
            self.phase += 1
            if self.phase == 1:
                return call("request_tool_scope", {"capabilities": ["local_files"], "tool_names": ["file_write"],
                    "required_tool_names": ["file_write"], "artifact_extensions": extensions, "required_outcomes": [
                        {"id": key, "kind": "artifact", "description": key}
                        for key in ["text", "markdown", *(["table"] if require_csv else [])]]})
            if self.phase == 2 and produce_files:
                files = {**completed, "internal.json": '{"working":true}'}
                blocks = []
                for index, (name, content) in enumerate(files.items()):
                    block = call("file_write", {"path": str(root / name), "content": content})["content"][0]
                    blocks.append({**block, "id": f"write-{index}"})
                return {"stop_reason": "tool_use", "content": blocks}
            if reject_citation and self.phase == 3:
                receipt = call("request_tool_scope", {"capabilities": [], "outcome_updates": [{
                    "id": "text", "status": "verified", "evidence": [{"invocation_id": "non-native",
                        "json_pointer": "/artifact_path", "value": str(root / "result.txt")}]}]})
                receipt["content"][0]["id"] = "bad-citation"
                return receipt
            if replace_after_write and self.phase == 3:
                (root / "result.md").write_text("# 置き換えられたバージョン")
            raise TimeoutError("scripted model timeout after native writes")

    model = Model()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        prompt = "結果をTXT、Markdown、CSVの3形式で添付してください。" if require_csv else "結果をTXTとMarkdownで添付してください。"
        reply = client.post("/api/chat", json={"text": prompt, "conversation_id": conversation})
        assert reply.status_code == 200, reply.text
        data = reply.json()
        expected = ({"result.txt"} if replace_after_write else set(completed)) if produce_files else set()
        assert {row["name"] for row in data["artifacts"]} == expected, data
        incomplete = not produce_files or require_csv or replace_after_write
        if incomplete:
            assert "timed out" in data["text"], data
        for row in data["artifacts"]:
            download = client.get(row["url"])
            assert download.status_code == 200 and download.content == completed[row["name"]].encode()
            assert row["url"].startswith("/api/artifacts/verified-")
        if produce_files:
            if incomplete:
                assert "remaining files" in data["text"], data
            text_attachment = next(row for row in data["artifacts"] if row["name"] == "result.txt")
            (root / "result.txt").write_text("レスポンス送信後に変更")
            assert client.get(text_attachment["url"]).status_code == 404
    turn = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")[-1]
    if incomplete:
        assert turn["response_fulfilled"] is False
    writes = [r for r in turn["tool_results"] if r["tool_name"] == "file_write" and r["status"] == "completed"]
    assert len(writes) == (3 if produce_files else 0)
    assert not (root / "result.csv").exists()
    rejected = any(r["output"].get("outcome_validation_errors") for r in turn["tool_results"]
                   if r["tool_name"] == "request_tool_scope")
    assert rejected is reject_citation


def test_image_layout_contrast_bounds_and_scale_match_rendered_pixels(tmp_path, monkeypatch):
    from PIL import Image
    from playwright.sync_api import sync_playwright
    from nullion.pdf_design import render_card_pages
    from nullion.image_render import build_handler
    from nullion.tools import ToolInvocation
    _chromium(monkeypatch)
    content = [{"title": "POUGHKEEPSIE FULL MOON WEEKEND", "subtitle": "Saturday · 21 November 2026", "cards": [
        {"heading": "Fixed schedule · 10:53 AM – 12:58 PM", "text": "Original event unchanged.\n" + "Long required fact. " * 30},
        {"heading": "予定 / اقتراح", "text": "Later suggestions stay separate from fixed events."}]}]
    html = render_card_pages(content, output_kind="image")[0]
    def luminance(color):
        channels = [int(x) / 255 for x in color.removeprefix("rgb(").removesuffix(")").split(",")]
        channels = [c / 12.92 if c <= .04045 else ((c+.055)/1.055)**2.4 for c in channels]
        return sum(c*w for c,w in zip(channels, [.2126, .7152, .0722]))
    with sync_playwright() as p:
        browser = p.chromium.launch()
        try:
            page = browser.new_page(viewport={"width": 800, "height": 900})
            page.set_content('<style>body{margin:0}</style>' + html)
            main = page.locator("main").bounding_box()
            for selector, background in [("h1", "main"), ("header p", "main"), ("article p", "article")]:
                fg = page.locator(selector).first.evaluate("e=>getComputedStyle(e).color")
                bg = page.locator(background).first.evaluate("e=>getComputedStyle(e).backgroundColor")
                a, b = sorted([luminance(fg), luminance(bg)])
                assert (b+.05)/(a+.05) >= 4.5, (selector, fg, bg)
            for locator in [page.locator("h1"), page.locator("article").first, page.locator("article").nth(1)]:
                box = locator.bounding_box()
                assert box["x"] >= 0 and box["x"]+box["width"] <= 800
                assert box["y"]+box["height"] <= main["height"]
            assert page.locator("article p").first.evaluate("e=>getComputedStyle(e).fontSize") == "26px"
            assert page.locator("article").nth(1).bounding_box()["y"] > page.locator("article").first.bounding_box()["y"]
        finally:
            browser.close()
    handler = build_handler(tmp_path, [tmp_path])
    sizes = []
    for ratio in [1, 2]:
        result = handler(ToolInvocation("scale-"+str(ratio), "image_render", "web:scale", {
            "output_path": str(tmp_path / (str(ratio)+".png")), "card_pages": content, "pixel_ratio": ratio}))
        assert result.status == "completed", result
        with Image.open(result.output["path"]) as image:
            sizes.append(image.size)
    assert sizes[1] == (sizes[0][0]*2, sizes[0][1]*2)


def test_oversized_image_rejects_without_partial_artifact(tmp_path, monkeypatch):
    from nullion.image_render import build_handler
    from nullion.tools import ToolInvocation
    _chromium(monkeypatch)
    path = tmp_path / "too-tall.png"
    result = build_handler(tmp_path, [tmp_path])(ToolInvocation("large", "image_render", "web:image", {
        "output_path": str(path), "card_pages": [{"title": "旅", "cards": [
            {"heading": str(i), "text": "Required fact.\n"*300} for i in range(12)]}]}))
    assert result.status == "failed" and result.output["recovery"]["kind"] == "correct_arguments"
    assert not path.exists()


def test_chat_selects_one_image_using_candidate_pixels(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.image_render import build_handler, input_schema
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, call, text
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime=isolate(tmp_path, monkeypatch);_chromium(monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE','on')
    cid='web:candidate-images';root=artifact_root_for_principal(cid);root.mkdir(parents=True,exist_ok=True)
    paths=[root/'draft.png',root/'final.png'];selections=[]
    registry=ToolRegistry(filesystem_allowed_roots=[tmp_path])
    registry.register(ToolSpec('image_render','Render designed image',ToolRiskLevel.MEDIUM,ToolSideEffectClass.WRITE,
        False,30,input_schema=input_schema(),code_mode_allowed=True,capability_tags=('local_files',),
        produced_artifact_extensions=('.png',)),build_handler(tmp_path,[tmp_path]))
    class Model:
        phase=0
        def create(self,**kw):
            names={t['name'] for t in kw.get('tools',[])}
            if 'select_artifact_delivery' in names:
                content=kw['messages'][0]['content']
                assert len([b for b in content if b.get('type')=='image'])==2
                assert all(any(f'candidate a{i}:' in b.get('text','') for b in content) for i in [0,1])
                selections.append(True)
                return call('select_artifact_delivery',{'status':'selected','selected_ids':['a1'],
                    'reason':'The displayed final version preserves the selected fact.'})
            reply=workflow_provider_reply(kw,completion=True)
            if reply is not None:return reply
            if not names:return text('{}')
            self.phase+=1
            if self.phase==1:return call('request_tool_scope',{'capabilities':['local_files'],
                'tool_names':['image_render'],'required_tool_names':['image_render'],'artifact_extensions':['.png']})
            if self.phase==2:
                code=[]
                for i,path in enumerate(paths):
                    args={'output_path':str(path),'card_pages':[{'title':'Version '+str(i),
                        'cards':[{'heading':'Selected fact','text':'37' if i else 'Draft pending'}]}]}
                    code.append("call_tool('image_render', "+repr(args)+")")
                return call('code_mode',{'tool_names':['image_render'],'code':'\n'.join(code)})
            return text('Prepared the image versions.')
    with TestClient(create_app(runtime,AgentOrchestrator(model_client=Model()),registry)) as client:
        result=client.post('/api/chat',json={'text':'画像を作成し、完成版を一つだけ添付してください。','conversation_id':cid})
        assert result.status_code==200 and len(result.json()['artifacts'])==1,result.text
        assert selections
        downloaded=client.get(result.json()['artifacts'][0]['url'])
        assert downloaded.content==paths[1].read_bytes()
