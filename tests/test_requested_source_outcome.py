"""A found picture proves a requested file only when the plan asks to deliver sources as they are."""
import pytest

from nullion.request_outcomes import _evidence
from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec)


@pytest.mark.parametrize('side_effect', [ToolSideEffectClass.WRITE, ToolSideEffectClass.READ])
@pytest.mark.parametrize('requested,cited,accepted', [(True, 'a', True), (False, 'a', False), (True, 'b', False)])
def test_requested_source_file_proves_its_goal(tmp_path, side_effect, requested, cited, accepted):
    registry = ToolRegistry()
    registry.register(ToolSpec('collect', 'Collect', ToolRiskLevel.LOW, side_effect, False, 5, source_artifact_only=True,
                               source_artifact_extensions=('.jpg',)), lambda call: None)
    paths = {name: str(tmp_path / f'{name}.jpg') for name in 'ab'}
    for path in paths.values():
        open(path, 'wb').write(b'x')
    results = [ToolResult('scope', 'request_tool_scope', 'completed', {'source_artifact_delivery_requested': requested}),
               ToolResult('got', 'collect', 'completed', {'artifact_paths': [paths['a']], 'other': paths['b'],
                   'artifact_descriptors': [{'path': paths['a'], 'role': 'source', 'kind': 'browser_image'}]})]
    pointer = '/artifact_paths/0' if cited == 'a' else '/other'
    refs = [{'invocation_id': 'got', 'json_pointer': pointer, 'value': paths[cited]}]
    if accepted:
        assert _evidence(refs, 'verified', results, kind='artifact', registry=registry)
    else:
        with pytest.raises(ValueError, match='native producer path'):
            _evidence(refs, 'verified', results, kind='artifact', registry=registry)
