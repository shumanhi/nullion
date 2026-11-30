import pytest


def test_selected_e2e_cases_can_resolve_their_actual_scoped_fixture(request):
    fixture = 'sourced_report_model_reply'
    targets = [item for item in request.session.items if fixture in item.fixturenames]
    if not targets:
        pytest.skip('Mixed E2E fixture scope is checked only when those cases are selected')
    missing = [item.nodeid for item in targets if not request._fixturemanager.getfixturedefs(fixture, item)]
    assert not missing, missing
