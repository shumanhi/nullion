"""Errors of a batch stay visible when its output is shortened for the writer."""


def test_completed_batch_errors_survive_repair_for_the_writer():
    from nullion.agent_turn.context import _project_tool_output_for_repair
    output={'items':[{'value':7}], 'errors':[{'record_id':'missing','error':'Source unavailable'}]}
    packet = _project_tool_output_for_repair('opaque_batch',output)
    assert packet['items'] == output['items'] and packet['errors'] == output['errors']
