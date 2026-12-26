"""Opt-in, in-process recording for sanitized public research fixtures only.

The writer sees the full structured evidence before conversation history gets
shortened. Never install this on a shared service or persist private requests.
"""
from copy import deepcopy
from dataclasses import dataclass
from nullion.llama_research_writer import prepare_research as _prepare_replay

from nullion import llama_research_writer as writer


def write_research(create, *args, **kwargs):
    request = writer.prepare_research(*args, **kwargs)
    return request.decode(create(**request.options))


def write_cited_sections(create, *args, **kwargs):
    request = writer.prepare_cited_sections(*args, **kwargs)
    return request.decode(create(**request.options))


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
        # Replaying while the recorder is installed must not record the replay.
        projection = _prepare_replay(*args, **kwargs)
        assert projection.options == self.request
        result = projection.decode(deepcopy(self.response))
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

    prepare = writer.prepare_research

    def capture(*args, **kwargs):
        original = deepcopy((args, kwargs))
        projection = prepare(*args, **kwargs)
        request = deepcopy(projection.options)

        def decode(response):
            received = deepcopy(response)
            result = projection.decode(response)
            if isinstance(result, dict):
                rounds.append(WriterRound(*original, request, received, deepcopy(_publication(result))))
            return result

        return projection._replace(decode=decode)

    monkeypatch.setattr(writer, 'prepare_research', capture)
    return rounds
