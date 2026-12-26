from __future__ import annotations

from io import BytesIO

import gzip
import socket
import zlib
from types import SimpleNamespace

import pytest

from nullion.tools import ToolRegistry


class ResponseDouble:
    def __init__(self, body: bytes, *, encoding: str | None = None, content_type: str = "text/html", status: int = 200):
        self._body = body
        self._offset = 0
        self.status = status
        self.headers = SimpleNamespace(
            get=lambda name, default=None: encoding if name == "Content-Encoding" else default,
            get_content_type=lambda: content_type,
        )

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            size = len(self._body) - self._offset
        chunk = self._body[self._offset : self._offset + size]
        self._offset += len(chunk)
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


def test_read_response_decodes_gzip_deflate_and_plain_payloads() -> None:
    from nullion.chat_backend import _read_response

    assert _read_response(ResponseDouble(b"plain text"), max_bytes=20) == b"plain text"
    assert _read_response(ResponseDouble(gzip.compress(b"hello gzip"), encoding="gzip"), max_bytes=20) == b"hello gzip"

    compressed = zlib.compress(b"hello deflate")
    assert _read_response(ResponseDouble(compressed, encoding="deflate"), max_bytes=20) == b"hello deflate"

    raw_deflate = zlib.compressobj(wbits=-zlib.MAX_WBITS)
    raw = raw_deflate.compress(b"raw deflate") + raw_deflate.flush()
    assert _read_response(ResponseDouble(raw, encoding="deflate"), max_bytes=20) == b"raw deflate"


def test_validate_fetch_url_rejects_unsafe_hosts_and_rewrites_resolved_host(monkeypatch) -> None:
    from nullion import chat_backend

    assert chat_backend._validate_fetch_url("https://93.184.216.34/path") == "https://93.184.216.34/path"

    with pytest.raises(ValueError, match="Only http://"):
        chat_backend._validate_fetch_url("file:///tmp/x")
    with pytest.raises(ValueError, match="Localhost"):
        chat_backend._validate_fetch_url("https://localhost")
    with pytest.raises(ValueError, match="globally routable"):
        chat_backend._validate_fetch_url("https://127.0.0.1")

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, proto: [(socket.AF_INET, socket.SOCK_STREAM, proto, "", ("93.184.216.34", port or 443))],
    )
    assert chat_backend._validate_fetch_url("https://example.com/a") == "https://93.184.216.34/a"

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, proto: [(socket.AF_INET, socket.SOCK_STREAM, proto, "", ("10.0.0.5", port or 443))],
    )
    with pytest.raises(ValueError, match="globally routable"):
        chat_backend._validate_fetch_url("https://internal.example")

    monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: [])
    with pytest.raises(ValueError, match="routable address"):
        chat_backend._validate_fetch_url("https://empty.example")

    monkeypatch.setattr(socket, "getaddrinfo", lambda *args, **kwargs: (_ for _ in ()).throw(OSError("dns")))
    with pytest.raises(ValueError, match="Unable to resolve"):
        chat_backend._validate_fetch_url("https://bad.example")


def test_fetch_url_snapshot_and_external_context(monkeypatch) -> None:
    from nullion import chat_backend

    opened: list[tuple[str, int]] = []

    def fake_urlopen(request, timeout):
        opened.append((request.full_url, timeout))
        html = b"<html><title>Example</title><body><h1>Hello</h1><p>World</p></body></html>"
        return ResponseDouble(html, status=201)

    monkeypatch.setattr(chat_backend, "_validate_fetch_url", lambda url: url)
    monkeypatch.setattr(chat_backend.urllib.request, "urlopen", fake_urlopen)

    snapshot = chat_backend.fetch_url_snapshot("https://example.com", timeout_seconds=3)

    assert opened == [("https://example.com", 3)]
    assert snapshot["status_code"] == 201
    assert snapshot["title"] == "Example"
    assert "Hello World" in snapshot["text"]
    assert "Title: Example" in chat_backend.fetch_external_context("see https://example.com")

    monkeypatch.setattr(chat_backend, "search_web", lambda message, limit: [{"title": "A", "url": "https://a.example", "snippet": "S"}])
    assert "A" in chat_backend.fetch_external_context("news please", limit=1)


def test_search_web_uses_fallbacks_filters_unsafe_urls_and_raises_when_blocked(monkeypatch) -> None:
    from nullion import chat_backend

    monkeypatch.setattr(chat_backend, "_ddg_html_search", lambda query, limit: [])
    monkeypatch.setattr(
        chat_backend,
        "_bing_feed_search",
        lambda query, limit: [
            {"title": "Unsafe", "url": "http://127.0.0.1", "snippet": ""},
            {"title": "Safe", "url": "https://example.com", "snippet": "ok"},
        ],
    )
    monkeypatch.setattr(
        chat_backend,
        "_validate_fetch_url",
        lambda url: (_ for _ in ()).throw(ValueError("unsafe")) if "127.0.0.1" in url else url,
    )

    assert chat_backend.search_web("query", limit=5) == [{"title": "Safe", "url": "https://example.com", "snippet": "ok"}]

    monkeypatch.setattr(chat_backend, "_bing_feed_search", lambda query, limit: [])
    with pytest.raises(RuntimeError, match="no usable results"):
        chat_backend.search_web("query", limit=5)


@pytest.mark.parametrize("backend,body", [
    ("_ddg_html_search", """
      <aside>Navigation</aside>
      <div class='result'>
        <a href='https://duckduckgo.com/y.js?ad_domain=example.org' class='result__a'>広告</a>
      </div>
      <div class='result'>
        <a href='//duckduckgo.com/l/?uddg=https%3A%2F%2Fexample.com%2Frail%3Fa%3D1%26b%3D2'
           class='result__a'><b>鉄道</b> 運行</a>
        <div class='result__snippet'>今朝から再開</div>
      </div>
    """),
    ("_bing_feed_search", """
      <rss version="2.0"><channel>
        <item><title>Navigation</title><link>https://www.bing.com/search?q=1</link></item>
        <item><title>鉄道 運行</title><link>https://example.com/rail?a=1&amp;b=2</link>
        <description><![CDATA[<b>今朝から再開</b>]]></description></item>
      </channel></rss>
    """),
])
def test_search_projects_only_provider_result_records(monkeypatch, backend, body) -> None:
    from nullion import chat_backend

    class Response(BytesIO):
        headers = {}

    monkeypatch.setattr(chat_backend.urllib.request, "urlopen", lambda *args, **kwargs: Response(body.encode()))
    assert getattr(chat_backend, backend)("鉄道", 1) == [
        {"title": "鉄道 運行", "url": "https://example.com/rail?a=1&b=2", "snippet": "今朝から再開"},
    ]


@pytest.mark.parametrize("first", [
    [{"title": "Unsafe", "url": "http://localhost/a", "snippet": "内容"}],
    [{"title": "Only a title", "url": "https://example.test/results", "snippet": ""}],
])
def test_search_continues_past_unusable_first_results(monkeypatch, first):
    from nullion import chat_backend
    from urllib.parse import parse_qs, urlsplit

    def fetch(request, **kwargs):
        assert parse_qs(urlsplit(request.full_url).query) == {"format": ["rss"], "q": ["機種 & 比較"]}
        return ResponseDouble(b"""<rss version="2.0"><channel>
        <item><title>Navigation</title><link>https://www.bing.com/images/search?q=x</link></item>
        <item><title>Unsafe</title><link>http://localhost/a</link><description>Local</description></item>
        <item><title>Camera</title><link>https://example.test/model</link><description>Specs</description></item>
        </channel></rss>""")

    monkeypatch.setattr(chat_backend, "_ddg_html_search", lambda *args: first)
    monkeypatch.setattr(chat_backend.urllib.request, "urlopen", fetch)
    monkeypatch.setattr(chat_backend.socket, "getaddrinfo", lambda *args, **kwargs: [
        (socket.AF_INET, 0, 0, "", ("8.8.8.8", 443))])
    assert chat_backend.search_web("機種 & 比較", 1) == [
        {"title": "Camera", "url": "https://example.test/model", "snippet": "Specs"}]


def test_search_keeps_safe_candidates_without_snippets_if_other_engine_is_empty(monkeypatch):
    from nullion import chat_backend

    candidates = [{"title": "Article", "url": "https://example.test/item", "snippet": ""}]
    monkeypatch.setattr(chat_backend, "_ddg_html_search", lambda *args: candidates)
    monkeypatch.setattr(chat_backend.urllib.request, "urlopen", lambda *args, **kwargs: ResponseDouble(b"<html>empty</html>"))
    monkeypatch.setattr(chat_backend, "_validate_fetch_url", lambda url: url)
    assert chat_backend.search_web("資料", 1) == candidates


def test_generate_chat_reply_dispatches_orchestrator_and_handles_approval_errors(monkeypatch) -> None:
    from nullion import chat_backend

    class Orchestrator:
        def __init__(self):
            self.calls = []

        def dispatch_request_sync(self, **kwargs):
            return SimpleNamespace(dispatched=False)

        def run_turn(self, **kwargs):
            self.calls.append(kwargs)
            return SimpleNamespace(final_text="  done  ")

    orchestrator = Orchestrator()
    reply = chat_backend.generate_chat_reply(
        message="hello",
        conversation_context="previous",
        memory_context="likes tests",
        active_tool_registry=ToolRegistry(),
        agent_orchestrator=orchestrator,
        conversation_id="conv",
        principal_id="operator",
    )
    assert reply == "done"
    assert orchestrator.calls[0]["conversation_history"][0]["role"] == "system"

    class ApprovalOrchestrator:
        def run_turn(self, **kwargs):
            return SimpleNamespace(final_text="", suspended_for_approval=True, approval_id="ap-1")

    assert (
        chat_backend.generate_chat_reply(message="hello", agent_orchestrator=ApprovalOrchestrator())
        == "Tool approval requested: ap-1"
    )

    class EmptyOrchestrator:
        def run_turn(self, **kwargs):
            return SimpleNamespace(final_text="")

    with pytest.raises(chat_backend.ChatBackendUnavailableError, match="empty reply"):
        chat_backend.generate_chat_reply(message="hello", agent_orchestrator=EmptyOrchestrator())

    class ExplodingOrchestrator:
        def run_turn(self, **kwargs):
            raise RuntimeError("boom")

    with pytest.raises(chat_backend.ChatBackendUnavailableError, match="boom"):
        chat_backend.generate_chat_reply(message="hello", agent_orchestrator=ExplodingOrchestrator())


def test_generate_chat_reply_records_tool_results_and_rejects_orphan_approval_marker() -> None:
    from nullion import chat_backend
    from nullion.approval_markers import ORPHAN_APPROVAL_REQUEST_REPLY

    tool_result = SimpleNamespace(tool_name="email_send", status="requires_approval")

    class Store:
        def get_approval_request(self, approval_id):
            return None

        def get_suspended_turn(self, approval_id):
            return None

    class Orchestrator:
        def run_turn(self, **kwargs):
            return SimpleNamespace(
                final_text="Tool approval requested: orphan-approval-id",
                tool_results=[tool_result],
            )

    recorded = []
    reply = chat_backend.generate_chat_reply(
        message="send it",
        agent_orchestrator=Orchestrator(),
        approval_store=Store(),
        live_tool_result_recorder=recorded.append,
    )

    assert reply == ORPHAN_APPROVAL_REQUEST_REPLY
    assert recorded == [tool_result]


def test_generate_chat_reply_uses_dispatch_fast_path(monkeypatch) -> None:
    from nullion import chat_backend

    class FakeDagPlanner:
        def __init__(self, *, model_client):
            self.model_client = model_client

        def plan_dag(self, message, *, available_tools):
            return SimpleNamespace(can_dispatch=True, tasks=[SimpleNamespace(title="A"), SimpleNamespace(title="B")])

    class DispatchingOrchestrator:
        model_client = object()

        def dispatch_request_sync(self, **kwargs):
            assert kwargs["dag_plan"].can_dispatch is True
            return SimpleNamespace(dispatched=True, task_count=2, acknowledgment="")

        def run_turn(self, **kwargs):
            raise AssertionError("dispatch fast path should return first")

    monkeypatch.setattr(chat_backend, "_feature_enabled", lambda name: True)
    monkeypatch.setattr(chat_backend, "TaskDecomposer", FakeDagPlanner)

    assert (
        chat_backend.generate_chat_reply(
            message="please research",
            agent_orchestrator=DispatchingOrchestrator(),
            allow_mini_agents=True,
        )
        == "Working on 2 task(s)."
    )


@pytest.mark.parametrize('batch', [False, True])
def test_search_failure_records_both_engine_outcomes_after_payment_error(monkeypatch, batch):
    from urllib.error import HTTPError
    from nullion import chat_backend, providers
    from nullion.tools import ToolInvocation, _build_web_search_handler

    def paid(*args):
        raise HTTPError('https://search.test/', 402, 'Payment Required', {}, None)

    def fail(*args):
        raise TimeoutError('private details')

    monkeypatch.setattr(providers, '_brave_web_search', paid)
    monkeypatch.setattr(chat_backend, '_ddg_html_search', fail)
    monkeypatch.setattr(chat_backend, '_bing_feed_search', lambda *args: [])
    bound = providers.resolve_plugin_provider_kwargs(plugin_name='search_plugin', provider_name='brave_search_provider')
    args = {'queries': ['東京', '大阪'], 'independent_queries': True} if batch else {'query': '東京'}
    result = _build_web_search_handler(bound['web_searcher'])(ToolInvocation('id', 'web_search', 'p', args))
    assert result.status == 'failed'
    for row in result.output.get('query_outcomes', [result.output]):
        assert row['status_code'] == 402
        assert row['search_attempts'] == {'duckduckgo': 'timeout', 'bing': 'empty'}
    from nullion.public_search_batch import query_diagnostics
    failures = query_diagnostics(result.output)
    assert len(failures) == (2 if batch else 1)
    assert all(row['search_attempts'] == {'duckduckgo': 'timeout', 'bing': 'empty'} for row in failures)
    assert '東京' not in str(failures) and 'private details' not in str(result)


def test_builtin_search_respects_site_operator_before_reading_candidates(monkeypatch):
    from nullion import chat_backend

    def lead(host, snippet='本文'):
        return {'title': '案内', 'url': f'https://{host}', 'snippet': snippet}

    unrelated = [lead('unrelated.test'), lead('notexample.test'), lead('cdn.example.test.evil.test/catalog', ''),
                 lead('example.test/other')]
    expected = lead('support.example.test/catalog/12')
    checked = []
    monkeypatch.setattr(chat_backend, '_validate_fetch_url', checked.append)
    monkeypatch.setattr(chat_backend, '_ddg_html_search', lambda *_: unrelated)
    monkeypatch.setattr(chat_backend, '_bing_feed_search', lambda *_: [*unrelated, expected])
    assert chat_backend.search_web('site:example.test/catalog 製品', 1) == [expected]
    assert checked == [expected['url']]
    assert chat_backend.search_web('"site:example.test" 製品', 1) == unrelated[:1]


@pytest.mark.parametrize("batch", [True, False])
def test_payment_error_with_completed_public_engines_does_not_disable_changed_query(monkeypatch, batch):
    from urllib.error import HTTPError
    from nullion import chat_backend, providers
    from nullion.public_search_batch import empty_search_queries, search_provider_requires_action
    from nullion.tools import ToolInvocation, _build_web_search_handler

    def paid(*args):
        raise HTTPError("https://search.test/", 402, "Payment Required", {}, None)

    monkeypatch.setattr(providers, "_brave_web_search", paid)
    monkeypatch.setattr(chat_backend, "_ddg_html_search", lambda *_: [])
    monkeypatch.setattr(chat_backend, "_bing_feed_search", lambda *_: [
        {"url": "https://example.org/fiches", "title": "Fiche", "snippet": "Format papier A4"}])
    monkeypatch.setattr("nullion.chat_backend._validate_fetch_url", lambda *_: None)
    handler = _build_web_search_handler(providers.resolve_plugin_provider_kwargs(
        plugin_name="search_plugin", provider_name="brave_search_provider")["web_searcher"])
    queries = ["site:exemple.test 東京", "site:exemple.test 大阪"]
    args = {"queries": queries, "independent_queries": True} if batch else {"query": queries[0]}
    first = handler(ToolInvocation("a", "web_search", "p", args))
    assert first.output["failure_scope"] == "invocation"
    assert empty_search_queries(first) == tuple(queries if batch else queries[:1])
    assert not search_provider_requires_action([first])
    for row in first.output.get("query_outcomes", [first.output]):
        assert row["status_code"] == 402
        assert row["search_attempts"] == {"duckduckgo": "empty", "bing": "no_safe_links"}
    second = handler(ToolInvocation("b", "web_search", "p", {"query": "format papier"}))
    assert second.status == "completed"
    assert second.output["results"][0]["title"] == "Fiche"


def test_payment_mixed_failures_follow_latest_engine_evidence():
    from urllib.error import HTTPError
    from nullion.chat_backend import SearchUnavailable
    from nullion.public_search_batch import empty_search_queries, search_provider_requires_action
    from nullion.tools import ToolInvocation, _build_web_search_handler

    def unavailable(query, limit):
        attempts = {"a": "timeout", "b": "empty" if query == "東京" else "error"}
        raise HTTPError("https://search.test/", 402, "", {}, None) from SearchUnavailable(attempts)

    handler = _build_web_search_handler(unavailable)
    hard = handler(ToolInvocation("a", "web_search", "p", {"query": "大阪"}))
    assert search_provider_requires_action([hard])
    mixed = handler(ToolInvocation("b", "web_search", "p", {
        "queries": ["東京", "大阪"], "independent_queries": True}))
    assert mixed.output["failure_scope"] == "invocation"
    assert not empty_search_queries(mixed)
    assert not search_provider_requires_action([hard, mixed])
    assert search_provider_requires_action([mixed, hard])
