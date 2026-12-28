"""The end of a request records how its goals ended, and none of their words."""
import json
from types import SimpleNamespace

from nullion.agent_turn.telemetry import _record_goals
from nullion.workflow_recovery import WorkflowCheckpoint

SECRET = '家賃 830 € はフアナ宛て'


def checkpoint():
    proof = {'invocation_id': 'mail', 'json_pointer': '/message/body', 'value': SECRET, 'receipt': 'r'}
    return WorkflowCheckpoint('w', 'web:a', 'g', phase='blocked', outcomes={
        SECRET: {'kind': 'fact', 'description': SECRET, 'required': True, 'status': 'verified', 'evidence': [proof, proof]},
        'open': {'kind': 'fact', 'description': SECRET, 'required': False, 'status': 'pending', 'evidence': [],
                 'itemized': {'fields': [{'label': SECRET}]}}})


def test_the_record_has_kind_status_and_number_of_proofs_only():
    events = []
    _record_goals({'runtime_store': SimpleNamespace(add_conversation_event=events.append), 'conversation_id': 'web:a',
                   'cleanup_scope': 'run', 'user_message': SECRET}, checkpoint())
    event, = events
    assert (event['event_type'], event['execution_id'], event['phase']) == ('conversation.goals', 'run', 'blocked')
    assert event['goals'] == [{'kind': 'fact', 'status': 'verified', 'required': True, 'list': False, 'proofs': 2},
                              {'kind': 'fact', 'status': 'pending', 'required': False, 'list': True, 'proofs': 0}]
    assert SECRET not in json.dumps(event, ensure_ascii=False)


def test_a_request_without_goals_records_nothing():
    events = []
    _record_goals({'runtime_store': SimpleNamespace(add_conversation_event=events.append)}, WorkflowCheckpoint('w', 'web:a', 'g'))
    assert events == []


def test_a_busy_database_does_not_cost_the_answer():
    def busy(_event):
        raise OSError('busy')

    _record_goals({'runtime_store': SimpleNamespace(add_conversation_event=busy)}, checkpoint())
