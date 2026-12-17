"""Native incomplete process observations never establish action success."""
from collections.abc import Mapping


def partial_capture_requirements(invocation_id, output):
    if (not isinstance(output, Mapping) or output.get('output_complete') is not False
            or output.get('command_executed') is not True
            or output.get('execution_outcome') not in {'timeout', 'nonzero_exit'}
            or not isinstance(output.get('stdout'), str) or not output['stdout'].strip()):
        return None
    code = output.get('timeout_seconds' if output['execution_outcome'] == 'timeout' else 'exit_code')
    if isinstance(code, bool) or not isinstance(code, (int, float)) or code == 0:
        return None
    return {'_native_partial_capture': {'version': 1, 'invocation_id': invocation_id,
        'captured_fields': ['stdout'], 'output_complete': False}}


def has_native_partial_capture(result):
    """Only a bound native receipt can preserve a writer's partial report."""
    if result.status != 'failed':
        return False
    requirements = getattr(result, 'response_requirements', None)
    binding = requirements.get('_native_partial_capture') if isinstance(requirements, Mapping) else None
    expected = partial_capture_requirements(result.invocation_id, result.output)
    return expected is not None and binding == expected['_native_partial_capture']


# Both model-facing paths use the same exact native field and value. The
# normal outcome validator still owns the update and its failure grade.
BLOCKED_CAPTURE_GUIDANCE = (
    'When an unresolved outcome depends on a native partial capture, mark that outcome blocked '
    'with its supplied blocked_evidence. A separate fact about what the command printed can cite '
    'the exact captured stdout. This verifies an incomplete observation. It cannot verify command success '
    'or complete source coverage. Do not rerun the failed command; continue independent permitted work.'
)


def partial_capture_blocker(result):
    if (result.tool_name != 'terminal_exec' or not has_native_partial_capture(result)
            or any((result.response_requirements or {}).get(key)
                   for key in ('_retained_observation', '_native_reused_observation'))):
        return None
    return {'invocation_id': result.invocation_id, 'output_pointer': '/stdout',
        'blocked_evidence': [{'invocation_id': result.invocation_id, 'json_pointer': '/execution_outcome',
            'value': result.output['execution_outcome']}]}
