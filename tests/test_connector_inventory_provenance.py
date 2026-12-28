"""Supported integrations must not become verified account inventory."""
import pytest

@pytest.mark.parametrize('ids', [('courrier-a','courrier-b'),('予定-a','予定-b')])
def test_catalogue_provenance_survives_cache_and_source_discovery(monkeypatch,ids):
    from nullion import connector_prompt_context as context,turn_context_policy as scope
    from tests.test_account_source_resolution import registry
    from nullion.tools import ToolInvocation
    provider={'provider_id':'example','display_name':'Example gateway','active_app_ids':list(ids),
        'app_inventory_kind':'supported_catalogue','structured_tools':['email_search','calendar_list']}
    monkeypatch.setattr(scope,'_active_connector_provider_context',lambda:[provider])
    monkeypatch.setattr(scope,'_runtime_has_active_connector_provider',lambda:True)
    for name in ['_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE','_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE']:
        monkeypatch.setattr(context,name,None)
    snapshot=context.active_connector_provider_context_snapshot()
    assert snapshot[0]['app_inventory_kind']=='supported_catalogue'
    cached=context.cached_active_connector_app_id_providers(allow_persistent=False)
    assert cached[0]['app_inventory_kind']=='supported_catalogue'
    # An ordinary cached awareness lookup must not reload provider inventory.
    monkeypatch.setattr(scope,'_active_connector_provider_context',lambda:pytest.fail('Unnecessary inventory reload'))
    assert context.active_connector_provider_context_snapshot(allow_runtime_load=False)==snapshot
    monkeypatch.setattr(scope,'_active_connector_provider_context',lambda:[provider])
    evidence=scope.build_turn_tool_evidence(user_message='私の予定表',conversation_result=None)
    scoped=scope.ScopedTurnToolRegistry(registry(),evidence=evidence)
    result,_=scoped.apply_scope_request(ToolInvocation('discover','request_tool_scope','web:catalogue',{
        'capabilities':['connector'],'source_user_requested':True,'source_evidence':'私の予定表'}))
    assert result.output['source_resolution_required'] is True
    assert result.output['available_sources'][0]['app_inventory_kind']=='supported_catalogue'
    assert not result.output['available_tools']
    assert set(result.output['available_sources'][0]['read_tools'])=={'email_search','calendar_list'}


def test_a_full_tool_name_counts_at_the_end_of_a_sentence_and_beside_letters_without_spaces():
    from nullion.turn_context_policy import _structured_connector_tool_family_app_ids_for_message as named

    providers = [{"active_app_ids": ["google-calendar"], "structured_tools": ["calendar_list"]}]
    assert [named(text, providers) for text in (
        "Use calendar_list.", "calendar_listを使って", "use calendar_list.py", "use my_calendar_list",
    )] == [("google-calendar",), ("google-calendar",), (), ()]


@pytest.mark.parametrize("text, names", [
    ("List my open tasks in Asana.", ("asana",)), ("Muestra mis tareas de Asana...", ("asana",)), ("Asana。", ("asana",)),
    ("Asana?", ("asana",)), ("Look it up in cal-com.", ("cal-com",)),
    ("Asanaのタスクを見せて", ("asana",)), ("私のAsana。", ("asana",)), ("打开Asana", ("asana",)), ("Открой Asana.", ("asana",)),
    ("Éasana", ()), ("Asanaß", ()), ("asana_x", ()), ("asana2", ()), ("Asana.中国", ("asana",)),
    ("Open asana.com", ()), ("Open my.asana.com.", ()), ("Open cal-com.org.", ()), ("asana-like", ()),
])
def test_an_app_name_at_the_end_of_a_sentence_counts_but_an_address_does_not(text, names):
    from nullion.connector_prompt_context import mentioned_connector_app_ids

    assert mentioned_connector_app_ids(text, [{"active_app_ids": ["asana", "cal-com"]}], single_words=True) == names
