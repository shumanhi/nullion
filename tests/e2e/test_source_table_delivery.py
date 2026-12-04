"""A real chat response must retain the data table its tool evidence supports."""
from tests.workflow_provider_protocol import workflow_provider_reply
import os
import pytest

pytestmark=pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E')!='1',reason='Native API/SQLite boundary')


@pytest.mark.parametrize('heading',['Market quote','Cotizaciones market_quote','相場 market_quote'])
@pytest.mark.parametrize('layout',['table','sentence'])
def test_native_quote_table_survives_status_cleanup(tmp_path,monkeypatch,heading,layout):
    from fastapi.testclient import TestClient
    from nullion import web_app,chat_store,tools
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.runtime import bootstrap_persistent_runtime
    monkeypatch.setenv('HOME',str(tmp_path));monkeypatch.setenv('NULLION_HOME',str(tmp_path/'home'));monkeypatch.setenv('NULLION_ENV_FILE',str(tmp_path/'none.env'));monkeypatch.setenv('NULLION_MEMORY_ENABLED','0');monkeypatch.setenv('NULLION_TASK_PLANNER_FEED_MODE','off');chat_store._store=None
    runtime=bootstrap_persistent_runtime(tmp_path/'runtime.db');registry=tools.ToolRegistry()
    def read(inv):return tools.ToolResult(inv.invocation_id,inv.tool_name,'completed',{'quotes':[{'symbol':'MSFT','price':37,'currency':'USD','regular_market_date':'2026-10-23'}],'source_record_collections':[{'path':['quotes'],'identity_fields':['symbol']}]})
    registry.register(tools.ToolSpec('market_quote','Current market data',tools.ToolRiskLevel.LOW,tools.ToolSideEffectClass.READ,False,5),read)
    draft='| '+heading+' | Value |\n|---|---|\n| MSFT | $37 USD |\n\n2026-10-23.'
    if layout=='sentence':draft=heading+': MSFT $37 USD.\n\n2026-10-23.'
    class Provider:
        phase=0
        def create(self,**kw):
            protocol_reply = workflow_provider_reply(kw, completion=True)
            if protocol_reply is not None: return protocol_reply
            self.phase+=1
            if self.phase==1:return {'stop_reason':'tool_use','content':[{'type':'tool_use','id':'quote','name':'market_quote','input':{'symbols':['MSFT']}}]}
            assert self.phase==2
            return {'stop_reason':'end_turn','content':[{'type':'text','text':draft}]}
    provider=Provider();runtime.model_client=provider
    with TestClient(web_app.create_app(runtime,orchestrator=AgentOrchestrator(model_client=provider),registry=registry)) as client:
        result=client.post('/api/chat',json={'text':'MSFT: '+heading,'conversation_id':'web:quote-table'}).json()
        assert 'MSFT' in result['text'] and '$37' in result['text'] and '2026-10-23' in result['text'],result
        assert not result['artifacts']
        turn=next(e for e in runtime.store.list_conversation_events('web:quote-table') if e.get('event_type')=='conversation.chat_turn')
        assert turn['tool_results'][0]['tool_name']=='market_quote' and 'MSFT' in turn['assistant_reply']


@pytest.mark.parametrize("missing_quote", [False, True])
@pytest.mark.parametrize("direct_read", [False, True])
def test_quote_rows_are_delivered_when_model_citations_fail(tmp_path, monkeypatch, missing_quote, direct_read):
    import json
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, register_market_quote_tool
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    registry = ToolRegistry()

    def quote(symbol, timeout):
        if symbol == "TMC" and missing_quote:
            raise RuntimeError("Quote unavailable at the fixture provider")
        return {"symbol": symbol, "name": "Microsoft Corporation" if symbol == "MSFT" else "TMC the metals company",
                "price": 37.15 if symbol == "MSFT" else 2.64, "currency": "USD", "day_high": 38.52}

    register_market_quote_tool(registry, quote_fetcher=quote)

    class Model:
        steps = 0

        def create(self, **kwargs):
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.steps += 1
            if self.steps == 1:
                return call("request_tool_scope", {
                    "capabilities": ["market_data"], "tool_names": ["market_quote"],
                    "required_tool_names": ["market_quote"], "direct_read_complete_request": direct_read,
                    "required_outcomes": [
                        {"id": "prices", "kind": "fact", "description": "Cotizaciones actuales"},
                        {"id": "companies", "kind": "fact", "description": "Nombres de las empresas"},
                        {"id": "basis", "kind": "fact", "description": "Fuente de las cotizaciones"},
                        {"id": "high", "kind": "fact", "description": "Máximo diario de MSFT"},
                        {"id": "change", "kind": "fact", "description": "Cambio porcentual de MSFT"},
                    ],
                })
            if self.steps == 2:
                return call("market_quote", {"symbols": ["MSFT", "TMC"]})
            assert self.steps == 3
            receipts = [json.loads(block["content"][0]["text"]) for message in kwargs["messages"]
                        for block in message["content"] if block["type"] == "tool_result"]
            [receipt] = [row for row in receipts if "quotes" in row.get("output", {})]
            identity = receipt["invocation_id"]
            return call("present_research_answer", {
                "answer": "Las acciones valen $999.99.",
                "findings": [{"text": "Fuente: Yahoo Finance", "evidence": [
                    {"invocation_id": identity, "json_pointer": "/provider", "value": "yahoo-finance-chart"}]}],
                "outcome_updates": [
                    {"id": outcome, "status": "verified", "evidence": [
                        {"invocation_id": identity, "json_pointer": pointer, "value": value}]}
                    for outcome, pointer, value in (
                        ("prices", "/quotes/0/price", 999.99),
                        ("companies", "/quotes/0/company_name", "Empresa inventada"),
                        ("basis", "/provider", "yahoo-finance-chart"),
                        ("high", "/quotes/0/day_high", 38.52),
                        ("change", "/quotes/0/change_percent", 999.99),
                    )
                ],
            })

    model = Model()
    conversation = "web:quote-citation-fallback"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        response = client.post("/api/chat", json={"text": "Dame los precios, empresas y fuente de MSFT y TMC. "
                                                        "Incluye el máximo diario y el cambio porcentual de MSFT.",
                                                  "conversation_id": conversation})
    assert response.status_code == 200, response.text
    reply = response.json()["text"]
    assert all(value in reply for value in ("MSFT", "Microsoft Corporation", "$37.15", "yahoo-finance-chart")), reply
    expected = "Quote unavailable: TMC" if missing_quote else "$2.64"
    assert expected in reply and "999.99" not in reply, reply
    assert all(value in reply for value in ("38.52", "What I couldn’t verify in the draft",
                                             "Cambio porcentual de MSFT")), reply
    assert model.steps == 3
    [turn] = runtime.store.list_recent_conversation_events(conversation, event_type="conversation.chat_turn")
    assert sum(row["tool_name"] == "market_quote" for row in turn["tool_results"]) == 1
    [diagnostic] = runtime.store.list_recent_conversation_events(
        conversation, event_type="conversation.research_citation_rejected")
    assert diagnostic["resolution"] == "published_native_read"
