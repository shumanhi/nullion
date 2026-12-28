"""Whole read workflows through the real API/SQLite and native source handlers."""
import json
import os
import time
from datetime import UTC, datetime

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


def _configure_account_fixture(runtime, tmp_path, monkeypatch):
    from nullion import connections, connector_prompt_context
    from nullion.policy import BoundaryPolicyRule, BoundaryKind, PolicyMode, OPERATOR_PERMISSION_PRINCIPAL

    monkeypatch.setattr(connections, '_CONNECTIONS_PATH', tmp_path/'connections.json')
    connections.save_connection_registry({'connections':[{'connection_id':'fixture-mail',
        'workspace_id':'workspace_admin','provider_id':'fixture_connector_provider',
        'display_name':'Fixture account','active':True,'permission_mode':'read'}]})
    for key in ('_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE','_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE'):
        monkeypatch.setattr(connector_prompt_context,key,None)
    for key in ('_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE_EXPIRES_AT','_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE_EXPIRES_AT'):
        monkeypatch.setattr(connector_prompt_context,key,0.0)
    for kind in (BoundaryKind.ACCOUNT_ACCESS, BoundaryKind.OUTBOUND_NETWORK):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('fixture-'+kind.value,
            OPERATOR_PERMISSION_PRINCIPAL, kind, PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))


@pytest.mark.parametrize('tls', [False, True])
def test_pinned_opener_keeps_origin_through_redirects_and_tls(tls, tmp_path, monkeypatch):
    from datetime import timedelta
    from http.server import BaseHTTPRequestHandler
    import socket
    import ssl
    import urllib.error
    import urllib.request
    from urllib.parse import urlsplit
    from nullion import tools
    from tests.e2e.test_provider_tool_matrix_contracts import _MockToolWebServer

    host = 'pinned-redirect.invalid'
    seen, resolved, sni = [], [], []
    expired = False

    class Origin(BaseHTTPRequestHandler):
        def do_GET(self):
            nonlocal expired
            seen.append((self.path, self.headers.get('Host')))
            if self.path != '/base/result':
                self.send_response(302)
                location = f'{scheme}://{host}:1/base/result' if self.path == '/base/wrong-port' else '/base/result'
                self.send_header('Location', location)
                if self.path == '/base/expired':
                    expired = True
                self.end_headers()
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'pinned result')

        def log_message(self, *_args):
            pass

    server = _MockToolWebServer(Origin, 0)
    port = server.server.server_address[1]
    scheme = 'https' if tls else 'http'
    base = f'{scheme}://{host}:{port}/base'
    if tls:
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa

        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, host)])
        now = datetime.now(UTC)
        certificate = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
            .serial_number(x509.random_serial_number()).not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(now + timedelta(minutes=5))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(host)]), critical=False)
            .sign(key, hashes.SHA256()).public_bytes(serialization.Encoding.PEM))
        cert_path, key_path = tmp_path/'certificate.pem', tmp_path/'key.pem'
        cert_path.write_bytes(certificate)
        key_path.write_bytes(key.private_bytes(serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
        server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_context.load_cert_chain(cert_path, key_path)
        server_context.set_servername_callback(lambda _socket, name, _context: sni.append(name))
        server.server.socket = server_context.wrap_socket(server.server.socket, server_side=True)
        monkeypatch.setattr(tools, '_web_fetch_tls_context',
                            lambda: ssl.create_default_context(cadata=certificate.decode()))

    def resolve(raw_url):
        parsed = urlsplit(raw_url)
        resolved.append((parsed.hostname, parsed.port, parsed.path))
        if parsed.hostname == host and parsed.path in ('/base/start', '/base/wrong-port', '/base/expired'):
            return tools._WebFetchResolution(host, (
                (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, '', ('127.0.0.1', port)),
            ))
        return None

    monkeypatch.setattr(tools, '_resolve_web_fetch_resolution', resolve)
    monkeypatch.setattr(tools, 'tool_execution_remaining_seconds', lambda: 0 if expired else 2)
    with server:
        opener = tools._build_web_fetch_opener()
        request = urllib.request.Request(base + '/start')
        request._nullion_allowed_base_urls = (base,)
        with opener.open(request, timeout=2) as response:
            assert response.read() == b'pinned result'
        wrong_port = urllib.request.Request(base + '/wrong-port')
        wrong_port._nullion_allowed_base_urls = (base,)
        with pytest.raises(urllib.error.HTTPError) as redirect:
            opener.open(wrong_port, timeout=2)
        redirect.value.close()
        assert redirect.value.code == 302
        with pytest.raises(urllib.error.URLError, match='private network'):
            opener.open(f'{scheme}://127.0.0.1:{port}/base/result', timeout=2)
        past_deadline = urllib.request.Request(base + '/expired')
        past_deadline._nullion_allowed_base_urls = (base,)
        past_deadline._nullion_connector_read = True
        with pytest.raises(TimeoutError, match='Connector read budget expired'):
            opener.open(past_deadline, timeout=2)

    assert seen == [(path, f'{host}:{port}')
                    for path in ('/base/start', '/base/result', '/base/wrong-port', '/base/expired')]
    assert resolved == [(host, port, '/base/start'), (host, port, '/base/wrong-port'),
                        ('127.0.0.1', port, '/base/result'), (host, port, '/base/expired')]
    assert sni == ([host] * 4 if tls else [])


def test_gate_preserves_real_pending_read_approval_without_running_handler(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass, ToolResult
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, call
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'read_only')
    from nullion.preferences import save_preferences
    save_preferences({'sentinel_mode':'ask_all'})
    called = []
    registry = ToolRegistry()
    registry.register(ToolSpec('protected_read', 'Read a protected source', ToolRiskLevel.LOW,
        ToolSideEffectClass.READ, True, 5, input_schema={'type':'object'}),
        lambda invocation: called.append(invocation) or ToolResult(invocation.invocation_id,
            invocation.tool_name, 'completed', {'text':'protected value'}))
    class Model:
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            return protocol if protocol is not None else call('protected_read', {})
    result = AgentOrchestrator(model_client=Model()).run_turn(
        conversation_id='web:protected-read', principal_id='workspace_admin', user_message='確認',
        conversation_history=[], tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store, max_iterations=2)
    assert result.suspended_for_approval and result.approval_id, [(r.tool_name,r.status,r.output) for r in result.tool_results]
    assert not called
    approval = runtime.store.get_approval_request(result.approval_id)
    assert approval is not None and approval.status.value == 'pending'
