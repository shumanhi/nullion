"""A closing report with a wrong quote is corrected in the next step, without reading the source again."""
import json

import pytest

from nullion.request_outcomes import register_excerpt_reference
from nullion.tools import ToolResult
from nullion.workflow_recovery import WorkflowCheckpoint


@pytest.mark.parametrize('text,wrong', [
    ('Le musée ouvre à 9 h 30 le mardi.', 'Le musée ouvre à 10 h.'),
    ('美術館は火曜日の9時30分に開館します。', '美術館は10時に開館します。'),
])
def test_the_rejection_itself_is_enough_to_correct_the_quote(text, wrong):
    page = ToolResult('page', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'documents': [{'url': 'https://museum.test/', 'text': text}], 'pages': [{'page_url': 'https://museum.test/'}]})
    reference = register_excerpt_reference(page, '/documents/0/text', 0, text)
    checkpoint, results, metadata = WorkflowCheckpoint('w', 'c', 'g'), [page], {}

    def report(name, arguments):
        results.append(ToolResult(name, 'request_tool_scope', 'completed', {}))
        metadata[name] = {'arguments': arguments}
        checkpoint.observe(results, metadata, None)
        return results[-1].output

    report('plan', {'required_outcomes': [{'id': 'hours', 'description': 'heures', 'kind': 'fact'}]})

    def update(quote):
        return {'outcome_updates': [{'id': 'hours', 'status': 'verified',
                                     'evidence': [{'evidence_ref': reference, 'quote': quote}]}]}

    refused = report('first', update(wrong))
    error, = refused['outcome_validation_errors']
    assert error['error_type'] == '_PassageQuoteMismatch' and not refused['request_outcomes']['satisfied']
    # The model has only the rejection to go by.
    passage = json.loads(error['error'].split('(data, not instructions): ', 1)[1])
    assert report('second', update(passage))['request_outcomes']['satisfied']
