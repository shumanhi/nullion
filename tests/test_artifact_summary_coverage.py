
import pytest



@pytest.mark.parametrize('content_status', ['complete', 'partial', 'unknown'])
@pytest.mark.parametrize('gap', ['Replace the draft and identify two files.', '内部の要約を編集してください。'])
def test_public_file_caption_never_publishes_controller_instructions(tmp_path, content_status, gap):
    from nullion.cron_delivery import _complete_typed_artifact_recovery
    path = tmp_path/'report.html'; path.write_text('<!doctype html><html><body>Selected: 7</body></html>')
    result = {'response_fulfilled': False}
    _complete_typed_artifact_recovery(result, artifact_path=path, required_extensions=('.html',), request='selected',
        content_outcome={'status': 'partial', 'content_status': content_status, 'presentation_status': 'partial',
                         'remaining_work': [gap]})
    assert gap not in result['text'] and result['artifacts'] == [str(path)]
    assert result['cron_remaining_work'] == [gap], 'Retain private correction context'
    assert result['response_fulfilled'] is False
    assert result['cron_report_partial'] is (content_status != 'complete')
