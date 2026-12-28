from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from tests.writer_rounds import write_research
from nullion.request_outcomes import research_answer_definition


def _shortlist(items):
    from nullion.research_presentation import RESEARCH_LABELS

    return {"items": items, "follow_up": {"question": "次は？", "options": ["比較", "詳細"]}, "captions": dict(RESEARCH_LABELS)}


def test_research_writer_preserves_discovery_tool_submission():
    definition = research_answer_definition(SimpleNamespace(outcomes={
        'shows': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': []}},
    }))
    discovery = {'type': 'tool_use', 'id': 'page', 'name': 'browser_read_pages',
                 'input': {'pages': [{'url': 'https://museum.test/exhibitions'}]}}
    response = {'stop_reason': 'tool_use', 'content': [discovery]}
    assert write_research(lambda **_: response, {'tools': [definition, {'name': discovery['name']}]}, definition) == response


@pytest.mark.parametrize('mode,expected', [
    ('other_tool', 'no_publication_tool'),
    ('argument_error', 'invalid_publication_tool_arguments'),
    ('array', 'invalid_publication_shape'),
    ('plain_text', 'invalid_publication_text'),
    ('incomplete', 'incomplete_provider_response'),
])
def test_research_writer_records_why_a_publication_was_not_normalized(mode, expected):
    definition = research_answer_definition(SimpleNamespace(outcomes={
        'shows': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': []}},
    }))
    detail = 'private evidence'
    call = {'type': 'tool_use', 'name': definition['name'], 'input': {'items': []}}
    content = {
        'other_tool': [{**call, 'name': 'other'}],
        'argument_error': [{**call, 'input_error': {'message': detail}}],
        'array': [{**call, 'input': [detail]}],
        'plain_text': [{'type': 'text', 'text': detail}],
    }.get(mode, [call])
    response = {'content': content}
    if mode == 'incomplete':
        response['completion'] = {'status': 'incomplete'}

    diagnostics = {}
    result = write_research(lambda **_: response, {'tools': [definition]}, definition, diagnostics=diagnostics)

    assert result == response
    assert diagnostics == {'writer_submission_state': expected}


def test_research_writer_keeps_the_native_citation_id_in_prose_and_references():
    definition = research_answer_definition(SimpleNamespace(outcomes={"source": {"kind": "source_link"}}))
    evidence_id = "E0000000000000001"
    draft = {
        "answer": f"詳細は[案内]([[{evidence_id}]])。",
        "outcome_updates": [{"id": "source", "status": "verified", "evidence": [{"evidence_ref": evidence_id}]}],
    }
    response = {"stop_reason": "tool_use", "content": [
        {"type": "tool_use", "id": "publication", "name": definition["name"], "input": draft},
    ]}

    result = write_research(lambda **_: response, {"tools": [definition]}, definition)

    assert result["content"][0]["input"] == draft


def test_research_writer_keeps_valid_prose_proofs_when_a_sibling_has_invalid_shape():
    definition = research_answer_definition(SimpleNamespace(outcomes={
        'finding': {'kind': 'fact'}, 'source': {'kind': 'source_link'},
    }))
    proof = {'outcomes': ['finding'], 'refs': ['E0000000000000001']}
    source = {'id': 'source', 'status': 'verified', 'evidence': [{'evidence_ref': 'E0000000000000002'}]}
    draft = {'answer': '公開資料を参照。', 'proofs': [proof, {'outcomes': ['finding']}],
             'outcome_updates': [source, {'id': 'source', 'status': 'unknown'}]}
    response = {'stop_reason': 'tool_use', 'content': [
        {'type': 'tool_use', 'id': 'publication', 'name': definition['name'], 'input': draft},
    ]}
    result = write_research(lambda **_: response, {'tools': [definition]}, definition)
    assert result['content'][0]['input'] == {
        'answer': draft['answer'], 'proofs': [proof], 'outcome_updates': [source],
    }


def test_section_writer_reports_missing_references_without_exposing_prose():
    from tests.writer_rounds import write_cited_sections

    rows = [
        {'text': '寸法', 'outcomes': ['size'], 'refs': ['A']},
        {'text': '寸法', 'outcomes': ['size'], 'refs': ['B']},
        {'text': '寸法', 'outcomes': ['price'], 'refs': ['A']},
        None,
    ]

    def create(**options):
        return {'content': [{'type': 'tool_use', 'id': 'id', 'name': 'present_research_answer',
                             'input': {'sections': rows}}]}

    counts = {}
    result = write_cited_sections(create, {'tools': [{'name': 'present_research_answer'}]}, {'name': 'present_research_answer'},
                                  passages={'A': '寸法'}, outcomes={'size': {}}, source_ref=None,
                                  diagnostics=counts)
    assert result['content'][0]['input']['answer'] == '寸法'
    assert counts == dict(cited_sections=1, submitted_sections=4, sections_missing=False,
                          malformed_sections=1, unknown_passages=1, unknown_outcomes=1)


def test_section_writer_keeps_inspections_separate_and_only_uses_selected_links():
    from tests.writer_rounds import write_cited_sections
    from nullion.retained_work_context import INSPECT_TOOL

    tool = {'name': 'present_research_answer'}
    inspect = {'name': INSPECT_TOOL}
    options = {'tools': [tool, inspect]}
    publication = {'type': 'tool_use', 'id': 'p', 'name': tool['name'], 'input': {
        'sections': [{'text': '寸法', 'refs': ['A'], 'outcomes': ['size']}],
        'link_refs': ['product', 'unknown']}}
    lookup = {'type': 'tool_use', 'id': 'i', 'name': INSPECT_TOOL, 'input': {}}

    def run(*calls):
        def create(**kwargs):
            assert [t['name'] for t in kwargs['tools']] == [tool['name'], INSPECT_TOOL]
            return {'content': list(calls)}
        return write_cited_sections(create, options, tool, passages={'A': '寸法'}, outcomes={'size': {}},
                                     batch=True, source_ref=(['link'], ['product', 'manual']))['content']

    pending, draft = run(publication, lookup)
    assert pending == lookup and draft["input"]["answer"] == "寸法"
    result, = run(publication)
    assert result['input']['proofs'] == [{'outcomes': ['size'], 'refs': ['A']},
                                         {'outcomes': ['link'], 'refs': ['product']}]


def test_split_caption_blocks_preserve_translated_labels():
    from nullion.page_answer import prepare_items

    outcomes = {'shows': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': [{'id': 'date'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    inputs = [{'pending': 'Opciones'}, {'pending': None, 'missing': 'Por confirmar'}]
    blocks = [{'type': 'tool_use', 'id': str(index), 'name': definition['name'],
               'input': {'items': [], 'captions': captions}} for index, captions in enumerate(inputs)]
    form = prepare_items({'tools': [definition], 'system': 'Research'}, definition, outcomes=outcomes, evidence=None, native={})
    response = form.decode({'content': blocks, 'stop_reason': 'tool_use'})
    assert response['content'][0]['input']['captions'] == {'pending': 'Opciones', 'missing': 'Por confirmar'}


_PAGE, _ROW, _LINKED, _PASSAGE = (f'E{n:016x}' for n in range(1, 5))


def _written_picks(items):
    outcomes = {'lamps': {'kind': 'fact', 'itemized': {'allow_alternative_items': True, 'fields': [{'id': 'price'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    candidates = {
        _PAGE: {'evidence_ref': _PAGE, 'page_title': 'Lampe Aurore - Boutique'},
        _ROW: {'evidence_ref': _ROW, 'listing_row': True, 'linked_card': True},
        _LINKED: {'evidence_ref': _LINKED, 'listing_row': True, 'linked_card': True, 'quote': '灯台'},
    }
    reply = {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write', 'name': definition['name'],
             'input': {'items': [{'outcome': 'lamps', 'fields': {}, **item} for item in items]}}]}
    result = write_research(lambda **_: reply, {'tools': [definition]}, definition, outcomes=outcomes, candidates=candidates)
    return [item.get('title', item.get('retained_item')) for item in result['content'][0]['input']['items']]


def test_sentences_are_split_without_the_librarys_word_lists(monkeypatch):
    """NLTK refuses the word lists when the installation is writable by the group."""
    from llama_index.core.utils import GlobalsHelper
    from nullion import llama_research

    text = 'Dr. Vega spielt um 20 Uhr. Eintritt frei!  入場無料です。次は明日。 ¿Vienes? Sí (a las 9 p.m.). Fin'
    # The library's own split of this text.
    expected = [
        'Dr. ',
        'Vega spielt um 20 Uhr. ',
        'Eintritt frei!  ',
        '入場無料です。次は明日。 ¿Vienes? ',
        'Sí (a las 9 p.m.). ',
        'Fin',
    ]
    cached = (llama_research._split_sentences, llama_research._sentence_splitter, llama_research._passage_splitter)
    for each in cached:
        each.cache_clear()

    def refused(self):
        raise LookupError('Refused, writable by other accounts')

    monkeypatch.setattr(GlobalsHelper, 'punkt_tokenizer', property(refused))
    monkeypatch.setattr(GlobalsHelper, 'stopwords', property(refused))
    try:
        assert llama_research._split_sentences()(text) == expected
        assert ''.join(part for _, part in llama_research.native_sentence_spans(text)) == text
        chunks = llama_research._passage_splitter(40, sentences=True).split_text(text)
        assert len(chunks) > 1 and all(len(chunk) <= 40 for chunk in chunks)
    finally:
        for each in cached:
            each.cache_clear()
