"""Opt-in, in-process recording for sanitized public research fixtures only.

The writer sees the full structured evidence before conversation history gets
shortened. Never install this on a shared service or persist private requests.
"""
from copy import deepcopy
from dataclasses import dataclass
from unittest.mock import Mock

from nullion.llama_research_writer import write_research as _write


@dataclass(repr=False)
class WriterRound:
    args: tuple
    kwargs: dict
    request: dict
    response: dict
    publication: tuple

    def replay(self):
        """Re-run publication from the captured submission without a provider."""
        args, kwargs = deepcopy((self.args, self.kwargs))
        provider = Mock(return_value=deepcopy(self.response))
        result = _write(provider, *args, **kwargs)
        provider.assert_called_once_with(**self.request)
        # The writer may mint a fresh invocation ID for a text submission.
        assert _publication(result) == self.publication
        return kwargs.get('diagnostics') or {}


def _publication(response):
    return response.get('stop_reason'), tuple(
        {key: value for key, value in block.items() if key != 'id'}
        if isinstance(block, dict) and block.get('type') == 'tool_use' else block
        for block in response.get('content') or ()
    )


def record_writer_rounds(monkeypatch):
    """Scope to the test process. Snapshot before either adapter can mutate data."""
    rounds = []

    def capture(create, *args, **kwargs):
        original = deepcopy((args, kwargs))
        calls = []

        def submit(**request):
            snapshot = deepcopy(request)
            response = create(**request)
            calls.append((snapshot, deepcopy(response)))
            return response

        result = _write(submit, *args, **kwargs)
        if isinstance(result, dict) and calls:
            (request, response), = calls
            rounds.append(WriterRound(*original, request, response, deepcopy(_publication(result))))
        return result

    monkeypatch.setattr('nullion.llama_research_writer.write_research', capture)
    return rounds
