from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from tests.writer_rounds import write_research
from nullion.request_outcomes import research_answer_definition


def _shortlist(items):
    from nullion.research_presentation import RESEARCH_LABELS

    return {"items": items, "follow_up": {"question": "次は？", "options": ["比較", "詳細"]}, "captions": dict(RESEARCH_LABELS)}


@pytest.mark.parametrize('mixed_tools', [True, False])
@pytest.mark.parametrize('status', ['supported', 'contradicted'])
def test_research_writer_reads_itemized_contract_from_tool_schema(mixed_tools, status):
    checkpoint = SimpleNamespace(outcomes={
        'shows': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': [{'id': 'date'}]}},
    })
    definition = research_answer_definition(checkpoint)
    tools = [definition]
    if mixed_tools:
        tools.append({'name': 'browser_read_pages'})
    item = {'outcome': 'shows', 'title': {'evidence_ref': 'E0123456789abcdef'},
            'fields': {'date': {'status': status, 'evidence': {'evidence_ref': 'E0123456789abcdef'}}}}
    calls = []

    def create(**options):
        calls.append(options)
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'publication', 'name': definition['name'],
             'input': {'items': [item, None]}},
        ]}

    response = write_research(create, {'tools': tools, 'system': 'Research instructions'}, definition,
                              outcomes=checkpoint.outcomes)
    assert len(calls) == 1
    assert response['research_writer'] == 'llamaindex'
    assert response['content'][0]['input'] == {'items': [{**item, 'fields': [
        {'id': 'date', 'publication_status': status, 'evidence': item['fields']['date']['evidence']}]}]}


def test_research_writer_preserves_discovery_tool_submission():
    definition = research_answer_definition(SimpleNamespace(outcomes={
        'shows': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': []}},
    }))
    discovery = {'type': 'tool_use', 'id': 'page', 'name': 'browser_read_pages',
                 'input': {'pages': [{'url': 'https://museum.test/exhibitions'}]}}
    response = {'stop_reason': 'tool_use', 'content': [discovery]}
    assert write_research(lambda **_: response, {'tools': [definition, {'name': discovery['name']}]}, definition) == response


def test_research_writer_bounds_distinct_destination_choices_to_tool_contract():
    definition = research_answer_definition(SimpleNamespace(outcomes={
        'shows': {'kind': 'fact', 'itemized': {'minimum': 1}},
    }))
    checks = [{'outcome': 'shows', 'url': f'https://museum.test/exhibitions/{index}'} for index in range(11)]
    payload = {'items': [], 'destination_checks': [None, checks[0], *checks]}
    raw = {'stop_reason': 'tool_use', 'content': [
        {'type': 'tool_use', 'id': 'publication', 'name': definition['name'], 'input': payload},
    ]}
    response = write_research(lambda **_: raw, {'tools': [definition]}, definition)
    assert response['content'][0]['input']['destination_checks'] == checks[:10]


def test_research_writer_keeps_valid_items_and_fields_from_an_overlong_publication():
    outcomes = {'shows': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': [{'id': 'date'}, {'id': 'venue'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    field = {'id': 'date', 'evidence': {'evidence_ref': 'E0123456789abcdef'}, 'publication_status': 'supported'}
    items = [{'outcome': 'shows', 'title': {'evidence_ref': f'E{index:016x}'},
              'fields': {'venue': None, 'date': {'status': 'supported', 'evidence': field['evidence']}}}
             for index in range(33)]
    payload = {'items': items, 'search_queries': [{'query': '展覧会の開催期間', 'subject': '展覧会'}]}
    response = {'stop_reason': 'tool_use', 'content': [
        {'type': 'tool_use', 'id': 'publication', 'name': definition['name'], 'input': payload},
    ]}
    diagnostics = {}
    result = write_research(lambda **_: response, {'tools': [definition]}, definition, outcomes=outcomes, diagnostics=diagnostics)
    assert result['content'][0]['input'] == {
        'items': [{**item, 'fields': [field]} for item in items[:32]],
        'search_queries': payload['search_queries'],
    }
    assert diagnostics.pop('writer_field_states') == [
        {'outcome': 'shows', 'field': 'date', 'state': 'submitted', 'count': 32},
        {'outcome': 'shows', 'field': 'venue', 'state': 'invalid', 'count': 32}]
    assert diagnostics == {'proposed_items': 33, 'shaped_items': 32, 'writer_batch_full': True,
                           'writer_submission_state': 'normalized'}


@pytest.mark.parametrize('malformed', [None, [{'id': 'date', 'evidence': {'evidence_ref': 'E0123456789abcdef'}}]])
def test_research_writer_keeps_native_items_with_malformed_optional_fields(malformed):
    definition = research_answer_definition(SimpleNamespace(outcomes={
        'shows': {'kind': 'fact', 'itemized': {'minimum': 1}},
    }))
    item = {'outcome': 'shows', 'title': {'evidence_ref': 'E0123456789abcdef'}, 'fields': []}
    payload = {'items': [{**item, 'fields': malformed, 'listing_record': False}],
               'search_queries': [None], 'destination_checks': 1}
    response = {'stop_reason': 'tool_use', 'content': [
        {'type': 'tool_use', 'id': 'publication', 'name': definition['name'], 'input': payload},
    ]}
    diagnostics = {}
    result = write_research(lambda **_: response, {'tools': [definition]}, definition, diagnostics=diagnostics)
    assert result['content'][0]['input'] == {'items': [item]}
    assert diagnostics == {'proposed_items': 1, 'shaped_items': 1, 'writer_submission_state': 'normalized'}


def test_research_writer_keeps_text_items_with_malformed_optional_fields():
    definition = research_answer_definition(SimpleNamespace(outcomes={
        'shows': {'kind': 'fact', 'itemized': {'minimum': 1}},
    }))
    text = (
        '```json\n'
        '{"items":[{"outcome":"shows","title":{"evidence_ref":"E0123456789abcdef"},"fields":[]}],'
        '"search_queries":[null],"destination_checks":1}\n'
        '```'
    )
    response = {'stop_reason': 'end_turn', 'content': [{'type': 'text', 'text': text}]}
    calls = []

    def create(**options):
        calls.append(options)
        return response

    result = write_research(create, {'tools': [definition]}, definition)
    assert len(calls) == 1
    assert result['content'][0]['input'] == {
        'items': [{'outcome': 'shows', 'title': {'evidence_ref': 'E0123456789abcdef'}, 'fields': []}],
    }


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


def test_research_writer_combines_split_items_and_ignores_one_malformed_call():
    definition = research_answer_definition(SimpleNamespace(outcomes={
        'shows': {'kind': 'fact', 'itemized': {'minimum': 2}},
    }))
    items = [{'outcome': 'shows', 'retained_item': index, 'fields': []} for index in (1, 2)]
    first, second = [
        {'type': 'tool_use', 'id': f'publication-{index}', 'name': definition['name'], 'input': {'items': [item]}}
        for index, item in enumerate(items)]
    broken = {**first, 'id': 'broken', 'input_error': True}
    response = {'stop_reason': 'tool_use', 'content': [broken, first, second]}

    result = write_research(lambda **_: response, {'tools': [definition]}, definition)

    assert result['content'] == [{**first, 'input': {'items': items}}]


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


def test_research_writer_validates_each_planned_slot_and_preserves_siblings():
    from jsonschema import Draft202012Validator

    outcomes = {'film': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': [
        {'id': 'identity', 'presentation': 'item_identity'},
        {'id': 'premiere'}, {'id': 'platform'}, {'id': 'reason'}, {'id': 'trailer'},
    ]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    evidence = {'evidence_ref': 'E0000000000000001'}
    fields = {'premiere': {'status': 'supported', 'evidence': []},
              'platform': {'status': 'supported', 'statement': '配信中。', 'evidence': evidence},
              'trailer': {'status': 'missing'}}
    item = {'outcome': 'film', 'title': evidence, 'fields': fields}

    def create(**options):
        validator = Draft202012Validator(options['tools'][0]['input_schema'])
        assert not validator.is_valid({'items': [item]})
        patched = {**fields, 'premiere': {'status': 'supported', 'statement': '公開中。', 'evidence': evidence},
                   'reason': {'status': 'missing'}}
        assert validator.is_valid({'items': [{**item, 'fields': patched}]})
        assert validator.is_valid({'items': [
            {'outcome': 'film', 'retained_item': 1, 'fields': {'platform': patched['platform']}}]})
        # An invalid optional supporting-page ID must not destroy valid native proof.
        fields['platform']['source_title_ref'] = '不存在'
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'write', 'name': definition['name'], 'input': {'items': [item]}}]}

    diagnostics = {}
    response = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes,
                              diagnostics=diagnostics)
    assert response['content'][0]['input']['items'] == [
        {**item, 'fields': [{'id': 'platform', 'statement': '配信中。', 'evidence': evidence, 'publication_status': 'supported'}]}]
    assert {row['field']: row['state'] for row in diagnostics['writer_field_states']} == {
        'premiere': 'invalid', 'platform': 'submitted', 'reason': 'omitted', 'trailer': 'missing',
    }



def test_writer_selected_candidate_supplies_the_exact_native_title_evidence():
    from jsonschema import Draft202012Validator

    outcomes = {'shows': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': [{'id': 'date'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    key = 'E0123456789abcdef'
    title = {'evidence_ref': key, 'quote': '北の展示'}
    wrong = 'E0000000000000001'
    fields = {'date': {'status': 'missing'}}
    chosen = {'outcome': 'shows', 'candidate_id': key, 'fields': fields}

    def create(**options):
        is_valid = Draft202012Validator(options['tools'][0]['input_schema']).is_valid
        assert is_valid({'items': [chosen]})
        assert not is_valid({'items': [{'fields': fields}]})
        assert not is_valid({'items': [{**chosen, 'title': title}]})
        assert is_valid({'items': [{'fields': fields, 'retained_item': 1}]})
        assert not is_valid({'items': [{**chosen, 'candidate_id': wrong}]})
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'write', 'name': definition['name'], 'input': {'items': [chosen]}},
        ]}

    response = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes,
                              candidates={key: title})
    assert response['content'][0]['input']['items'] == [{'outcome': 'shows', 'title': title, 'fields': []}]



def test_shortlist_writer_preserves_captured_title_without_a_repeated_name():
    from jsonschema import Draft202012Validator

    outcomes = {'shops': {'kind': 'fact', 'itemized': {
        'allow_alternative_items': True, 'fields': [{'id': 'location'}],
    }}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    first, second = 'E0123456789abcdef', 'E0000000000000001'
    candidates = {first: {'evidence_ref': first, 'page_title': '北の店'},
                  second: {'evidence_ref': second, 'page_title': '朝の店 ｜ 公式案内'}}
    item = {'outcome': 'shops', 'candidate_id': first, 'fields': {}}
    shorter = {'outcome': 'shops', 'candidate_id': second, 'candidate_name': '朝の店', 'fields': {}}

    def create(**options):
        validator = Draft202012Validator(options['tools'][0]['input_schema'])
        assert validator.is_valid(_shortlist([item, shorter]))
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
                'name': definition['name'], 'input': {'items': [item, shorter]}}]}

    reply = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes, candidates=candidates)
    assert reply['content'][0]['input']['items'] == [
        {'outcome': 'shops', 'title': {'evidence_ref': first}, 'fields': []},
        {'outcome': 'shops', 'title': {'evidence_ref': second, 'quote': '朝の店'}, 'fields': []},
    ]


def test_writer_quotes_the_item_name_without_accepting_an_invented_title():
    from jsonschema import Draft202012Validator

    outcomes = {'shows': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': [{'id': 'date'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    key = 'E0123456789abcdef'
    page = {key: {'evidence_ref': key, 'page_title': 'La orilla — dernières nouvelles'}}
    base = {'outcome': 'shows', 'candidate_id': key, 'fields': {'date': {'status': 'missing'}}}

    for quote, expected in [('La orilla', {'evidence_ref': key, 'quote': 'La orilla'}),
                            ('La orilla II', {'evidence_ref': key}), ('La', {'evidence_ref': key})]:
        def create(**options):
            validator = Draft202012Validator(options['tools'][0]['input_schema'])
            item = {**base, 'candidate_name': quote}
            assert validator.is_valid({'items': [item]})
            assert not validator.is_valid({'items': [{'candidate_name': quote, 'fields': {}}]})
            cited = {'title': {'evidence_ref': 'E0000000000000002'}, 'fields': base['fields']}
            assert not validator.is_valid({'items': [cited]})
            assert validator.is_valid({'items': [{**cited, 'title': {**cited['title'], 'quote': 'La orilla'}}]})
            return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
                    'name': definition['name'], 'input': {'items': [item]}}]}

        reply = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes, candidates=page)
        assert reply['content'][0]['input']['items'] == [{'outcome': 'shows', 'title': expected, 'fields': []}]


def test_writer_keeps_an_opened_candidate_as_its_own_record():
    outcomes = {'shows': {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': [{'id': 'date'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    key = 'E0123456789abcdef'
    evidence = {'evidence_ref': 'E0000000000000001'}

    def create(**options):
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'write', 'name': definition['name'], 'input': {'items': [
                {'outcome': 'shows', 'candidate_id': key,
                 'fields': {'date': {'status': 'supported', 'evidence': evidence}}}]}},
        ]}

    response = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes,
        candidates={key: {'evidence_ref': key}})
    assert response['content'][0]['input']['items'] == [
        {'outcome': 'shows', 'title': {'evidence_ref': key},
         'fields': [{'id': 'date', 'evidence': evidence, 'publication_status': 'supported'}]}]



def test_writer_recovers_the_only_declared_outcome_without_guessing_between_outcomes():
    field = {'id': 'format'}
    candidates = {'E0123456789abcdef': {'evidence_ref': 'E0000000000000001'}}
    proof = {'evidence_ref': 'E0000000000000002'}
    outcome = {'kind': 'fact', 'itemized': {'minimum': 1, 'fields': [field]}}

    def create(**options):
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'write', 'name': 'present_research_answer',
             'input': {'items': [{'candidate_id': 'E0123456789abcdef',
                'fields': {'format': {'status': 'supported', 'evidence': proof}}}]}}]}

    for options in ({'one': outcome}, {'one': outcome, 'two': outcome}):
        definition = research_answer_definition(SimpleNamespace(outcomes=options))
        diagnostics = {}
        reply = write_research(create, {'tools': [definition]}, definition, outcomes=options,
                               candidates=candidates, diagnostics=diagnostics)
        items = reply['content'][0]['input']['items']
        if len(options) == 1:
            assert items == [{'outcome': 'one', 'title': candidates['E0123456789abcdef'],
                              'fields': [{'id': 'format', 'evidence': proof, 'publication_status': 'supported'}]}]
        else:
            assert items == []
            assert diagnostics['writer_item_shape_rejections'] == {'enum': 1}


def test_compact_writer_uses_capture_ids_without_a_title_candidate():
    from jsonschema import Draft202012Validator

    outcomes = {'shows': {'kind': 'fact', 'itemized': {'minimum': 1,
                'fields': [{'id': 'date'}, {'id': 'venue'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    captured = {'evidence_ref': 'E0000000000000001'}
    raw = {'invocation_id': 'read', 'json_pointer': '/documents/0/text', 'value': '会場'}
    item = {'title': captured, 'fields': {
        'date': {'status': 'partial', 'statement': '日付は未定です。', 'evidence': captured}, 'venue': {'status': 'supported', 'evidence': raw},
    }}

    def create(**options):
        valid = Draft202012Validator(options['tools'][0]['input_schema']).is_valid
        assert not valid({'items': [item]})
        supported = {**item, 'fields': {'date': item['fields']['date']}}
        assert valid({'items': [supported]})
        assert not valid({'items': [{'fields': supported['fields']}]})
        assert not valid({'items': [{**supported, 'title': raw}]})
        update = {'id': 'detail', 'status': 'verified', 'evidence': [captured]}
        assert valid({'items': [supported], 'outcome_updates': [update]})
        assert not valid({'items': [supported], 'outcome_updates': [{**update, 'evidence': [raw]}]})
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'write', 'name': definition['name'], 'input': {'items': [item]}}]}

    response = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes)
    assert response['content'][0]['input']['items'] == [
        {'outcome': 'shows', 'title': captured, 'fields': [
            {'id': 'date', 'statement': '日付は未定です。', 'evidence': captured, 'publication_status': 'partial'}]}]


def test_group_keeps_captured_fields_when_another_has_no_id():
    from nullion.llama_research_writer import _valid_publication_fields
    from nullion.request_outcomes import research_answer_definition
    from nullion.workflow_recovery import WorkflowCheckpoint

    point = WorkflowCheckpoint('run', 'chat', 'goal')
    point.outcomes = {'a': {'kind': 'fact'}}
    props = research_answer_definition(point)['input_schema']['properties']
    field = {'label': '価格', 'evidence': {'evidence_ref': 'E0123456789abcdef'}}
    group = {'subject': '東京', 'fields': [field, {'label': '住所', 'evidence': {'json_pointer': '/url'}}]}
    assert _valid_publication_fields({'source_groups': [group]}, props) == {
        'source_groups': [{'subject': '東京', 'fields': [field]}]}


def test_writer_keeps_explicit_captured_name_and_late_retained_item():
    outcomes = {'shops': {'kind': 'fact', 'itemized': {'fields': [{'id': 'location'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    key = 'E0123456789abcdef'
    title = {'evidence_ref': key, 'quote': '朝の店'}
    def create(**options):
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
                'name': definition['name'], 'input': {'items': [
                    {'title': title, 'candidate_id': key, 'fields': {}},
                    {'retained_item': 7, 'fields': {}},
                ]}}]}
    reply = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes,
                           candidates={key: {'evidence_ref': key, 'page_title': '朝の店 ｜ 公式案内'}})
    assert reply['content'][0]['input']['items'] == [
        {'outcome': 'shops', 'title': title, 'fields': []},
        {'outcome': 'shops', 'retained_item': 7, 'fields': []},
    ]


def test_product_name_on_page_with_linked_records_is_available_by_id():
    from jsonschema import Draft202012Validator

    outcomes = {'products': {'kind': 'fact', 'itemized': {
        'allow_alternative_items': True, 'fields': [{'id': 'dimension'}],
    }}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    key = 'E0123456789abcdef'
    page = {key: {'evidence_ref': key, 'page_title': '商品 A42 | 製品情報', 'has_linked_records': True}}
    item = {'candidate_id': key, 'fields': {}}

    def create(**options):
        schema = Draft202012Validator(options['tools'][0]['input_schema'])
        assert schema.is_valid(_shortlist([item]))
        assert schema.is_valid(_shortlist([{'candidate_id': key, 'fields': {}}]))
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
                'name': definition['name'], 'input': {'items': [item]}}]}

    reply = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes, candidates=page)
    assert reply['content'][0]['input']['items'] == [
        {'outcome': 'products', 'title': {'evidence_ref': key}, 'fields': []},
    ]


def test_detail_page_uses_bound_id_even_with_sibling_links():
    from jsonschema import Draft202012Validator

    key = 'E0123456789abcdef'
    page = {key: {'evidence_ref': key, 'page_title': '商品 A42', 'has_linked_records': True, 'detail_title': True}}
    outcomes = {'products': {'kind': 'fact', 'itemized': {
        'allow_alternative_items': True, 'fields': [{'id': 'dimension'}],
    }}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    item = {'candidate_id': key, 'fields': {}}

    def create(**options):
        validator = Draft202012Validator(options['tools'][0]['input_schema'])
        assert validator.is_valid(_shortlist([item]))
        assert not validator.is_valid(_shortlist([{**item, 'candidate_name': '別の商品'}]))
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
                'name': definition['name'], 'input': {'items': [{**item, 'candidate_name': '別の商品'}]}}]}

    reply = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes, candidates=page)
    assert reply['content'][0]['input']['items'] == [
        {'outcome': 'products', 'title': {'evidence_ref': key}, 'fields': []}]


def test_writer_reports_missing_title_causes_without_logging_untrusted_values():
    outcomes = {'shops': {'kind': 'fact', 'itemized': {'fields': [{'id': 'location'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    diagnostics = {}
    title = {'evidence_ref': 'E0123456789abcdef', 'quote': '桜堂'}
    opened = 'E0000000000000002'
    proposals = [{'candidate_id': 'private input'}, {'candidate_id': opened}, {}, {'title': title}, {'retained_item': 1}]

    def create(**options):
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
                'name': definition['name'], 'input': {'items': [{**p, 'fields': {}} for p in proposals]}}]}

    reply = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes, diagnostics=diagnostics,
                           opened_refs=(opened,))
    assert diagnostics['writer_missing_titles'] == {'unknown_candidate': 1, 'opened_url': 1, 'absent': 1}
    assert opened not in str(diagnostics)
    assert 'private input' not in str(diagnostics) and '桜堂' not in str(diagnostics)
    assert any(row.get('title') == title for row in reply['content'][0]['input']['items'])


def test_synthesis_uses_a_passage_id_without_transcribing_the_supported_explanation():
    from jsonschema import Draft202012Validator

    outcomes = {'picks': {'kind': 'fact', 'itemized': {'fields': [
        {'id': 'fit', 'presentation': 'synthesis'}, {'id': 'size', 'source_labels': ['重量']}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    ref = {'evidence_ref': 'E0000000000000002'}
    fields = {'fit': {'status': 'supported', 'evidence': ref, 'statement': '軽量ですが、機内持ち込みの可否は未確認です。'},
              'size': {'status': 'supported', 'evidence': {**ref, 'quote': '120g'}}}
    item = {'outcome': 'picks', 'title': {'evidence_ref': 'E0000000000000001'}, 'fields': fields}

    def create(**options):
        schema = options['tools'][0]['input_schema']
        Draft202012Validator(schema).validate({'items': [item]})
        slots = schema['properties']['items']['items']['properties']['fields']['additionalProperties']
        assert 'inferred suitability' in str(slots)
        assert 'explicitly confirms' in str(slots)
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'write', 'name': definition['name'], 'input': {'items': [item]}}]}

    result = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes)
    fit, size = result['content'][0]['input']['items'][0]['fields']
    assert fit['evidence'] == ref and fit['statement'] == fields['fit']['statement']
    assert size['evidence']['quote'] == '120g'


def test_invalid_optional_explanation_keeps_quoted_value_and_other_fields():
    outcomes = {'picks': {'kind': 'fact', 'itemized': {'fields': [{'id': '寸法'}, {'id': '理由'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    ref = {'evidence_ref': 'E0000000000000002'}
    fields = {'寸法': {'status': 'supported', 'evidence': {**ref, 'quote': '120g'}, 'statement': '長' * 421},
              '理由': {'status': 'supported', 'statement': '軽量です。', 'evidence': ref}}
    item = {'outcome': 'picks', 'title': {'evidence_ref': 'E0000000000000001'}, 'fields': fields}

    def create(**options):
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'write', 'name': definition['name'], 'input': {'items': [item]}}]}

    result = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes)
    size, reason = result['content'][0]['input']['items'][0]['fields']
    assert size['evidence']['quote'] == '120g' and 'statement' not in size
    assert reason['statement'] == '軽量です。'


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


def test_link_slots_offer_only_displayed_opened_pages_and_keep_missing_allowed():
    from jsonschema import Draft202012Validator
    from nullion.research_evidence_nodes import EvidenceReference, PublicationEvidence

    first, second, stale, passage = [EvidenceReference(f'E{i:016x}') for i in range(4)]
    pub = PublicationEvidence()
    pub.admit({'opened_source_evidence_ref': stale})
    pub.admit([{'opened_source_evidence_ref': first, 'evidence_ref': passage},
               {'opened_source_evidence_ref': str(stale)}])
    pub.admit({'opened_source_evidence_ref': second}, extend=True)
    assert pub.opened_refs == (first, second)
    outcomes = {'shops': {'kind': 'fact', 'itemized': {'fields': [
        {'id': 'page', 'label': '店舗', 'kind': 'source_link', 'link_authority': 'item_page'}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))

    def create(**options):
        validator = Draft202012Validator(options['tools'][0]['input_schema'])
        link = {'status': 'supported', 'evidence': {'evidence_ref': first}}
        item = {'title': {'evidence_ref': passage}, 'outcome': 'shops', 'fields': {'page': link}}
        payload = {'items': [item]}
        validator.validate(payload)
        link['evidence']['evidence_ref'] = passage
        assert not validator.is_valid(payload)
        item['fields']['page'] = {'status': 'missing'}
        validator.validate(payload)
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'write', 'name': definition['name'], 'input': payload}]}

    write_research(create, {'tools': [definition]}, definition, outcomes=outcomes, opened_refs=pub.opened_refs)
    pub.admit()
    assert pub.opened_refs == ()


@pytest.mark.parametrize("displayed", [True, False])
@pytest.mark.parametrize("field", ["document_title", "text"])
def test_page_node_resolves_only_its_displayed_opened_url(displayed, field):
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.request_outcomes import register_field_reference
    from nullion.tools import ToolResult

    docs = [{"document_title": "本店", "text": "東京都", "url": f"https://book.test/{n}"} for n in range(2)]
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": docs})
    pub = PublicationEvidence()
    ref = register_field_reference(read, f"/documents/0/{field}", docs[0][field], publication=pub)
    pages = [{"opened_source_evidence_ref": register_field_reference(
        read, f"/documents/{n}/url", doc["url"], publication=pub)} for n, doc in enumerate(docs)]
    pub.admit(ref, pages if displayed else pages[1:])
    proof, issue = pub.resolve({"evidence_ref": ref}, {"r": read}, page_url=True)
    assert not issue and proof[0]["value"] == docs[0]["url" if displayed else field]
    assert pub.read({"evidence_ref": ref}, {"r": read})[0]["value"] == docs[0][field]
    pub.admit(pages)
    assert pub.resolve({"evidence_ref": ref}, {"r": read}, page_url=True)[0] is None


@pytest.mark.parametrize('duplicate', [False, True])
def test_shared_directory_assigns_only_unique_row_ids(duplicate):
    from nullion.llama_research_writer import captured_item_assignments

    url = 'https://guide.test/list'
    assignments = [{'title': name, 'urls': [url]} for name in ('東店', '西店')]
    plan = {'shops': {'itemized': {'item_sources': assignments}}}
    candidates = {key: {'page_title': title, 'page_url': url, 'listing_row': True}
                  for key, title in [('west', '西店'), ('east', '東店'), ('other', '南店')]}
    if duplicate:
        candidates['other-east'] = dict(candidates['east'])
    matches = {item['title']: sources[url] for _, item, sources in captured_item_assignments(plan, candidates)}
    assert matches == ({'西店': 'west'} if duplicate else {'東店': 'east', '西店': 'west'})
    candidates['east']['has_fact_evidence'] = True
    assert [(item['title'], sources[url]) for _, item, sources in
            captured_item_assignments(plan, candidates, facts_only=True)] == [('東店', 'east')]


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


def test_only_explicit_inclusion_fields_request_direct_evidence():
    outcomes = {'選択': {'kind': 'fact', 'itemized': {'fields': [
        {'id': '条件', 'kind': 'fact', 'qualifies_item': True},
        {'id': '評価', 'kind': 'fact', 'presentation': 'synthesis'},
        {'id': '希望', 'kind': 'fact', 'qualifies_item': True, 'required': False}]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))

    def create(**options):
        schema = options['tools'][0]['input_schema']
        fields = schema['properties']['items']['items']['properties']['fields']
        assert 'Inclusion conditions (条件)' in fields['description']
        assert '評価' not in fields['description'] and '希望' not in fields['description']
        assert set(fields['properties']) == {'条件'}  # Only this one always needs a status.
        return {'stop_reason': 'tool_use', 'content': [
            {'type': 'tool_use', 'id': 'write', 'name': definition['name'], 'input': {'items': []}}]}

    write_research(create, {'tools': [definition]}, definition, outcomes=outcomes)


def test_reused_publication_schemas_isolate_requests():
    from nullion.llama_research_writer import published_research_item_schema, _slot_adapter

    first = published_research_item_schema(['店'])
    first['properties']['fields']['items'].clear()
    second = published_research_item_schema(['書籍'])
    assert second['properties']['fields']['items']
    assert second['properties']['outcome']['enum'] == ['書籍']
    assert _slot_adapter(('店',)) is _slot_adapter(('店',))
    assert _slot_adapter(('書籍',)).validate_python({'店': {'status': 'missing'}}) == {}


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


@settings(deadline=None)
@given(st.booleans(), st.sampled_from([('第一会場', '第二会場'), ('Sala A', 'Sala B'), ('أ', 'ب')]),
       st.booleans(), st.booleans())
def test_writer_uses_schedule_cards_in_both_tool_modes(mixed, names, multiple_lines, reversed_rows):
    from nullion.retained_work_context import index_displayed_candidates

    plan = {'minimum': 2, 'allow_alternative_items': True, 'fields': [
        {'id': 'start', 'label': '開始', 'kind': 'fact', 'required': True,
         'date_window': {'match': 'schedule', 'start': '2026-12-16', 'end': '2026-12-16'}}]}
    outcomes = {'shows': {'kind': 'fact', 'itemized': plan, 'required': True, 'status': 'pending'}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    tools = [definition] + ([{'name': 'browser_read_pages'}] if mixed else [])
    source = 'https://calendar.test/tickets'
    titles = {f'E{i:016x}': name for i, name in enumerate(names, 1)}
    cards = [{'text': f'場所\n{name}\n2026-12-16\n{hour}:00\n€35' if multiple_lines else name,
              'record_evidence_ref': key, 'listed_schedule': f'2026-12-16 · {hour}:00', 'url': source}
             for hour, (key, name) in enumerate(titles.items(), 19)]
    if reversed_rows:
        cards.reverse()
    candidates = {}
    index_displayed_candidates([{'documents': [{'source_url': source, 'linked_listing_records': cards}]}],
                               candidates, publication=None, detail_titles=set(), articles_as_items=False)
    assert candidates.keys() == titles.keys()

    def create(**options):
        assert {'search_queries', 'destination_checks'}.isdisjoint(options['tools'][0]['input_schema']['properties'])
        assert definition['input_schema']['properties']['search_queries']['items']['required'] == ['query']
        selector = options['tools'][0]['input_schema']['properties']['items']['items']['properties']['candidate_id']
        assert all(key in selector['description'] for key in candidates)
        assert 'listed_schedule' in options['system'] and 'share a URL' in options['system']
        assert 'Anchor each item to its own direct page' not in options['system']
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'draft',
            'name': definition['name'], 'input': {'items': [
                {'candidate_id': card['record_evidence_ref'], 'fields': {},
                 **({'candidate_name': titles[card['record_evidence_ref']]} if multiple_lines else {})}
                for card in options['messages'][0]['content']]}}]}

    options = {'tools': tools, 'system': 'Research', 'messages': [{'role': 'user', 'content': cards}]}
    result = write_research(create, options, definition, candidates=candidates, outcomes=outcomes)
    assert [row['title'] for row in result['content'][0]['input']['items']] == [
        dict(evidence_ref=key, quote=titles[key]) for key in candidates]


@given(st.sampled_from(['催し', 'أحداث', 'événements']), st.booleans(), st.booleans())
def test_writer_round_replays_full_packet_before_history_reduction(label, partial, incomplete):
    from tests.writer_rounds import record_writer_rounds

    outcomes = {'x': {'kind': 'fact', 'itemized': {'minimum': 4, 'fields': [{'id': 'date'}]}}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    candidates = {f'E{i:016x}': {'evidence_ref': f'E{i:016x}', 'page_title': f'{label} {i}'}
                  for i in range(5)}
    messages = [{'role': 'user', 'content': label * 4096}]
    draft = {'items': [{'outcome': 'x', 'candidate_id': key, 'fields': {}}
                       for key in list(candidates)[:2 if partial else 4]]}
    response = {'content': [{'type': 'tool_use', 'id': 't', 'name': tool['name'], 'input': draft}]}
    if incomplete:
        response['completion'] = {'status': 'incomplete'}
    with pytest.MonkeyPatch.context() as patch:
        rounds = record_writer_rounds(patch)
        write_research(lambda **_: response, {'tools': [tool], 'messages': messages},
            tool, outcomes=outcomes, candidates=candidates, diagnostics={})
        rounds[0].replay()
        assert len(rounds) == 1
    recorded, = rounds
    messages.clear()
    candidates.clear()
    draft.clear()
    assert len(recorded.kwargs['candidates']) == 5
    assert recorded.request['messages'][0]['content'] == label * 4096
    diagnostics = recorded.replay()
    assert diagnostics['offered_candidate_titles'] == diagnostics['captured_candidate_titles'] == 5
    if incomplete:
        assert diagnostics['writer_submission_state'] == 'incomplete_provider_response'
    else:
        assert diagnostics['proposed_items'] == (2 if partial else 4)


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(['earliest_first', 'newest_first']),
       st.sampled_from(['催し', 'Velada', 'موعد']))
def test_writer_pairs_starts_only_with_their_showing(mixed, schedule, order, name):
    timing = {'id': 'when', 'kind': 'fact', 'order_by_date': order, 'required': schedule,
              'event': 'schedule' if schedule else 'opening'}
    if schedule:
        timing['date_window'] = {'match': 'schedule', 'start': '2026-12-16', 'end': '2026-12-16'}
    outcomes = {'x': {'kind': 'fact', 'itemized': {'minimum': 2, 'fields': [timing]}}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    tools = [definition] + ([{'name': 'browser_read_pages'}] if mixed else [])
    candidates = {f'E{i:016x}': {'evidence_ref': f'E{i:016x}', 'page_title': name,
                                'event_date_ref': f'E{i+2:016x}', 'record_refs': (f'E{i+2:016x}',)}
                  for i in (1, 2)}

    def create(**options):
        item = options['tools'][0]['input_schema']['properties']['items']['items']['properties']
        selector = item['candidate_id']['description']
        guidance = item['fields']['properties']['when']['description']
        assert order in guidance
        assert ('structured start' in guidance) == schedule
        if schedule:
            assert 'date-only start' in guidance and 'clock and offset only when present' in guidance
        rows = []
        for identity, row in candidates.items():
            start = row['event_date_ref']
            assert (f'{identity} -> {start}' in selector) == schedule
            if schedule:
                rows.append({'candidate_id': identity, 'fields': {'when': {
                    'status': 'supported', 'evidence': {'evidence_ref': start}}}})
        return {'content': [{'type': 'tool_use', 'name': definition['name'], 'input': {'items': rows}}]}

    result = write_research(create, {'tools': tools}, definition, candidates=candidates, outcomes=outcomes)
    items = result['content'][0]['input']['items']
    assert [(row['title']['evidence_ref'], row['fields'][0]['evidence']['evidence_ref']) for row in items] == (
        [(key, row['event_date_ref']) for key, row in candidates.items()] if schedule else [])



@settings(deadline=None)
@given(st.sampled_from(["広告", "لوحة", "Vitrine"]), st.booleans(), st.booleans())
def test_multiline_anchor_is_not_a_page_assignment_or_an_unquoted_heading(name, ordered, title_form):
    from nullion.llama_research_writer import captured_item_assignments
    from nullion.retained_work_context import index_displayed_candidates

    source = 'https://museum.test/'
    first, other = 'Ea000000000000001', 'Ea000000000000002'
    cards = [{'record_evidence_ref': key, 'text': f'会場\n{label}\n20:00\n€25'} for key, label in [
        (first, name), (other, '展示室')]]
    candidates = {}
    index_displayed_candidates([{'documents': [{'source_url': source, 'linked_listing_records': cards}]}],
                               candidates, publication=None, detail_titles=set(), articles_as_items=False)
    assert not list(captured_item_assignments(
        {'news': {'itemized': {'item_sources': [{'title': name, 'urls': [source]}]}}}, candidates))
    plan = {'minimum': 1, 'fields': [{'id': 'reason', 'label': '理由', 'required': True, 'kind': 'fact'}]}
    outcomes = {'news': {'kind': 'fact', 'itemized': plan, 'required': True, 'status': 'pending'}}
    definition = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    selected = {'evidence_ref': first, 'quote': name}
    picks = [{'title': selected} if title_form else {'candidate_id': first, 'candidate_name': name},
             {'candidate_id': other}]
    if ordered:
        picks.reverse()

    def create(**options):
        return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'write',
            'name': definition['name'], 'input': {'items': [{**pick, 'fields': {}} for pick in picks]}}]}

    diagnostics = {}
    answer = write_research(create, {'tools': [definition]}, definition, outcomes=outcomes, candidates=candidates,
                            diagnostics=diagnostics)
    assert [item['title'] for item in answer['content'][0]['input']['items']] == [selected]
    assert diagnostics['writer_missing_titles'] == {'absent': 1}


@settings(deadline=None)
@given(st.booleans(), st.sampled_from(["عرض", "展示", "époque"]), st.sampled_from(["complete", "incomplete", "invalid"]))
def test_publication_is_a_local_projection_and_decoder(cited, label, mode):
    import inspect
    from nullion import llama_research_writer as writer

    outcomes = {"x": {"kind": "fact", "itemized": {"fields": [{"id": "y", "label": label}]}}}
    tool = research_answer_definition(SimpleNamespace(outcomes=outcomes))
    options = {"tools": [tool], "messages": [{"role": "user", "content": label}]}
    prepare = writer.prepare_cited_sections if cited else writer.prepare_research
    assert {"create", "client", "provider", "submit_provider"}.isdisjoint(inspect.signature(prepare).parameters)
    projection = prepare(options, tool, outcomes=outcomes, **({"passages": {"A": label}, "source_ref": None} if cited else {}))
    assert {"destination_checks", "search_queries"}.isdisjoint(projection.options["tools"][0]["input_schema"]["properties"])
    assert list(inspect.signature(projection.decode).parameters) == ["response"]
    draft = {"sections": [{"text": label, "outcomes": ["x"], "refs": ["A"]}]} if cited else {"items": []}
    response = {"content": [{"type": "tool_use", "id": "w", "name": tool["name"], "input": draft}]}
    if mode == "incomplete":
        response["completion"] = {"status": "incomplete"}
    elif mode == "invalid":
        response = None
    result = projection.decode(response)
    if mode == "complete":
        assert result["content"][0]["name"] == tool["name"]
    else:
        assert result is response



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


@pytest.mark.parametrize('identity, name', [
    (_PAGE, None), (_PAGE, 'Lampe Aurore'), (_PAGE, 'Lampe Boréale'), (_ROW, None), (_ROW, '北の灯り'),
    (_LINKED, None), (_LINKED, '灯台'), (_PASSAGE, None), (_PASSAGE, '北の灯り'), ('E9', None),
])
def test_a_pick_means_the_same_wherever_the_reply_writes_it(identity, name):
    named = {'candidate_name': name} if name else {}
    expected = _written_picks([{'candidate_id': identity, **named}])
    places = [
        {'title': {'candidate_id': identity, **named}},
        {'title': {'candidate_id': identity}, **named},
        {'candidate_id': identity, 'title': named},
        {'pick': {'candidate_id': identity, **named}},
        {'fields': {'candidate_id': identity, **named}},
    ]
    if identity in {_PAGE, _ROW, _LINKED}:
        places += [
            {'title': {'id': identity, **({'name': name} if name else {})}},
            {'title': identity, **named},
            {'record_evidence_ref': identity, **named},
            {'title': {'title_evidence_ref': identity, **named}},
        ]
    for place in places:
        assert _written_picks([place]) == expected, place


@pytest.mark.parametrize('pick, expected', [
    # The place the form asks for goes first, and another pick's name does not come along.
    ({'candidate_id': _PAGE, 'title': {'candidate_id': _ROW, 'candidate_name': 'Lampe Aurore'}}, {'evidence_ref': _PAGE}),
    # A quoted passage is a title of its own.
    ({'title': {'evidence_ref': _PASSAGE, 'quote': '北の灯り'}}, {'evidence_ref': _PASSAGE, 'quote': '北の灯り'}),
    ({'retained_item': 1, 'candidate_id': _PAGE}, 1),
    # Two IDs, or an ID that only a fact cites, do not say which item is meant.
    ({'title': {'candidate_id': _PAGE}, 'pick': {'candidate_id': _ROW}}, None),
    ({'title': {'first': _PAGE, 'second': _ROW}}, None),
    # A key the form does not use can mean anything, also the opposite.
    ({'candidate_id': None, 'rejected': _PAGE}, None),
    ({'compared_with': _PAGE}, None),
    # A fact written beside the fields is still a fact.
    ({'price': {'statement': '$5', 'evidence_ref': _PAGE}}, None),
    ({'title': 'Lampe Autre', 'price': {'statement': '$5', 'source_title_ref': _PAGE}}, None),
    ({'price': {'statement': '$5', 'candidate_id': _PAGE}}, None),
    # Other text beside a good ID never replaces the row's own name.
    ({'candidate_id': _LINKED, 'title': '灯台 - lampe de chevet'}, {'evidence_ref': _LINKED, 'quote': '灯台'}),
    ({'candidate_id': _LINKED, 'title': {'quote': '灯台 (noir)'}}, {'evidence_ref': _LINKED, 'quote': '灯台'}),
    ({'candidate_id': _LINKED, 'title': {'evidence_ref': _PASSAGE, 'quote': 'Autre'}}, {'evidence_ref': _LINKED, 'quote': '灯台'}),
    ({'candidate_id': _LINKED, 'seller': {'name': 'Acme'}}, {'evidence_ref': _LINKED, 'quote': '灯台'}),
    ({'candidate_id': _LINKED, 'fields': {'name': 'Acme'}}, {'evidence_ref': _LINKED, 'quote': '灯台'}),
    ({'candidate_id': _PASSAGE, 'seller': {'name': 'Acme'}}, None),
    ({'fields': {'price': {'status': 'supported', 'statement': '$5', 'evidence': {'evidence_ref': _PASSAGE},
                           'source_title_ref': _PAGE}}}, None),
    ({'title': {'candidate_id': [_PAGE]}}, None),
    ({'title': {}}, None),
    ({'title': 'Lampe Aurore'}, None),
])
def test_an_unclear_pick_is_not_guessed(pick, expected):
    assert _written_picks([pick]) == ([expected] if expected else [])


def test_picks_with_one_name_keep_their_own_ids_beside_well_formed_picks():
    name = {'candidate_name': '灯台'}
    nested = [{'title': {'candidate_id': _ROW, **name}}, {'title': {'candidate_id': _LINKED, **name}}, {'candidate_id': _PAGE}]
    for batch in (nested, nested[::-1]):
        expected = [{'evidence_ref': _PAGE} if 'candidate_id' in item else
                    {'evidence_ref': item['title']['candidate_id'], 'quote': '灯台'} for item in batch]
        assert _written_picks(batch) == expected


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
