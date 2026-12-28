"""Where the report of a scheduled job states its results."""

from types import SimpleNamespace

import pytest

from nullion import request_outcomes
from nullion.agent_turn import artifacts


@pytest.mark.parametrize('scheduled,mode,file,mail,form', [
    (True, None, True, True, 'file'),
    (True, None, True, False, 'file'),
    (True, None, False, True, 'findings'),
    (True, None, False, False, 'answer'),
    (True, 'verified_matches_only', True, True, None),
    (False, None, True, True, None),
])
def test_the_form_follows_from_the_run(monkeypatch, scheduled, mode, file, mail, form):
    monkeypatch.setattr(artifacts, '_turn_has_artifact_delivery_contract', lambda state: file)
    monkeypatch.setattr(request_outcomes, 'research_has_account_reads', lambda *args: mail)
    turn = SimpleNamespace(results=(), registry=None, budget=SimpleNamespace(source_completed=None), state={
        'tool_flow_context': {'scheduled_task_run': scheduled, 'scheduled_alert_delivery_mode': mode}})
    assert artifacts._job_report_form(turn) == form


def test_only_a_job_with_a_file_is_told_to_keep_its_message_short():
    def text(form):
        return request_outcomes.research_answer_definition(SimpleNamespace(outcomes={'a': {'kind': 'fact'}}), job_report=form)['description']

    guidance = request_outcomes.JOB_REPORT_GUIDANCE['file']
    assert text('file').endswith(guidance)
    assert all(guidance not in text(form) for form in (None, 'answer', 'findings'))


@pytest.mark.parametrize('name,hidden', [
    ('stock-snapshot.html', False), ('real-estate.pdf', False), ('état-state.xlsx', False),
    ('state.json', True), ('cache.db', True), ('page-snapshot.png', True), ('report.png', False),
])
def test_a_report_is_not_taken_for_state_by_its_name(name, hidden):
    from nullion.cron_delivery import _cron_internal_state_path

    assert _cron_internal_state_path(f'/work/artifacts/{name}') is hidden
