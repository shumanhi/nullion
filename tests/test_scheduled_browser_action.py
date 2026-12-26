from types import SimpleNamespace

import pytest

from nullion.scheduled_browser_action import GuardedBrowserAction, OPTION
from nullion.tools import ToolInvocation, _build_create_cron_handler, _build_update_cron_handler


def observed_plan():
    return {
        "submission_mode": "observe",
        "source_url": "https://source.example/options",
        "results_selector": "#options",
        "row_selector": ".row",
        "label_selector": ".label",
        "option_selector": "input",
        "targets": [{"source_label": "優先枠"}],
    }


@pytest.mark.parametrize("changes", [
    {"source_url": "https://user:secret@source.example/options"},
    {"confirmation_url": "https://unrelated.example/confirmation"},
    {"submission_mode": "form"},
    {"targets": [{"source_label": "Ａ"}, {"source_label": "A"}]},
])
def test_guard_accepts_only_a_complete_same_origin_authorized_contract(changes):
    with pytest.raises(ValueError):
        GuardedBrowserAction.model_validate({**observed_plan(), **changes})


def form_plan():
    return {**observed_plan(), "submission_mode": "form_post",
            "submission": {"url": "https://source.example/basket", "option_field": "article",
                           "fields": {"nombre": "1"}, "success_field": "statut", "success_value": 0}}


@pytest.mark.parametrize("change", [
    {"url": "https://other.example/basket"},
    {"url": "https://source.example:444/basket"},
    {"url": "https://source.example/basket#checkout"},
    {"fields": {"article": "wrong"}},
])
def test_submission_contract_rejects_unbound_request_details(change):
    plan = form_plan()
    plan["submission"].update(change)
    with pytest.raises(ValueError):
        GuardedBrowserAction.model_validate(plan)


def test_saved_form_is_typed_and_preserves_the_operators_rules():
    plan = form_plan()
    plan["submission"]["stop_after_success"] = False
    contract = GuardedBrowserAction.model_validate(plan).submission
    assert contract.fields == {"nombre": "1"}
    assert contract.success_value == 0 and type(contract.success_value) is int
    assert contract.stop_after_success is False


@pytest.mark.parametrize("options_for", [observed_plan, form_plan])
def test_model_tools_cannot_author_or_replace_guard(monkeypatch, options_for):
    from nullion import crons

    job = SimpleNamespace(id="abcd1234", workspace_id="workspace_admin", artifact_delivery_options={})
    monkeypatch.setattr(crons, "get_cron", lambda _, **kwargs: job)
    options = {"alert_delivery_mode": "verified_matches_only", OPTION: options_for()}
    create = ToolInvocation("create", "create_cron", "web:operator", {
        "name": "監視", "task": "優先枠を確認", "schedule": "0 0 * * *", "artifact_delivery_options": options,
    })
    update = ToolInvocation("update", "update_cron", "web:operator", {
        "id": job.id, "artifact_delivery_options": options,
    })
    for handler, request in ((_build_create_cron_handler(), create), (_build_update_cron_handler(), update)):
        result = handler(request)
        assert result.status == "denied" and "configured by the operator" in result.error
