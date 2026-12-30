"""Evidence ownership must survive changes to unrelated items and reading order."""
from tests.research_review_fixtures import prior_review
from datetime import date

from hypothesis import example, given, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, rule

from nullion.agent_turn.discovery import _ItemizedPublicationDecision, _itemized_replan_node
from nullion.request_outcomes import register_excerpt_reference, register_field_reference
from nullion.tools import ToolResult


def project(documents, title_path, proof_path, quote, *, title_quote=None, shown_links=(), shown_destinations=(), articles=False, navigation=None, show_heading=False, cards=()):
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': documents,
        'pages': [{'status': 'completed', 'page_url': doc['url'], 'requested_url': doc['url'] + ('/redirect' if navigation == 'redirect' else ''),
                   'read_kind': 'text'} for doc in documents if navigation != "missing"]})
    if navigation == 'unattributed':
        read.output['pages'][-1].pop('requested_url')
    if cards:
        read.output['items'] = cards
        read.output['pages'].append({'page_url': cards[0]['source_page_url'], 'status': 'completed',
                                     'read_kind': 'items', 'atomic_item_capture': True})
    store = PublicationEvidence()
    pointer, title = title_path
    name = register_field_reference(read, pointer, title, publication=store)
    pointer, body = proof_path
    proof = register_excerpt_reference(read, pointer, 0, body, publication=store)
    links = [register_field_reference(read, f'/documents/0/links/{i}/text', documents[0]['links'][i]['text'],
                                      publication=store) for i in shown_links]
    destinations = [register_field_reference(read, f'/documents/0/links/{i}/url', documents[0]['links'][i]['url'],
                                             publication=store) for i in range(len(documents[0].get('links', ())))]
    for i, card in enumerate(cards):
        links.append(register_field_reference(read, f'/items/{i}/title', card['title'], publication=store))
    if show_heading:
        links.append(register_field_reference(read, '/documents/1/document_title',
                                              documents[1]['document_title'], publication=store))
    if navigation in ('paired', 'ambiguous_pair'):
        for i, section in enumerate(documents[0]['section_records']):
            links.append(register_field_reference(read, f'/documents/0/section_records/{i}/title',
                                                  section['title'], publication=store))
    if navigation == "shared" and documents[0].get("section_records"):
        links.append(register_field_reference(read, '/documents/0/section_records/1/title', '別', publication=store))
    store.admit([name, proof, *links, *(destinations[i] for i in shown_destinations)])
    item = {'outcome': 'x', 'title': {'evidence_ref': name},
            'fields': [{'id': 'v', 'evidence': {'evidence_ref': proof, 'quote': quote}}]}
    if title_quote:
        item['title']['quote'] = title_quote
    plan = {'x': {'itemized': {'articles_as_items': articles, 'fields': [{'id': 'v', 'kind': 'fact', 'label': '項目'}]}}}
    result, = _project_itemized_research([item], plan, {'r': read}, publication=store)
    return result.presentation.fields[0]


@settings(max_examples=100, deadline=None)
@given(st.permutations(range(5)), st.integers(1, 5), st.booleans())
def test_supported_partial_picks_survive_even_with_enough_complete_alternatives(order, minimum, alternatives):
    from types import SimpleNamespace
    from nullion.request_outcomes import _record_itemized_outcomes
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    plan = {'minimum': minimum, 'allow_alternative_items': alternatives, 'fields': [
        {'id': 'a', 'kind': 'fact', 'required': True, 'label': '甲'},
        {'id': 'b', 'kind': 'fact', 'required': False, 'label': '乙'}]}
    outcomes = {'x': {'itemized': plan}}
    checkpoint = SimpleNamespace(outcomes=outcomes)
    items = []
    for i in order:
        fields = (ResearchItemField('甲', 'fact', str(i) if i < 3 else None),
                  ResearchItemField('乙', 'fact', str(i) if i == 3 else None))
        item = ResearchItem(str(i), f'https://example.test/{i}', fields, '')
        items.append(_VerifiedResearchItem(item, 'x', {'id': i}, prior_review(i != 4), ('x', item.source_url, ())).for_plan(plan))
    visible = _record_itemized_outcomes(checkpoint, outcomes, items)
    assert [item.title_evidence['id'] for item in visible] == [
        i for i in order if i != 4 or not alternatives or minimum > 3]
    assert (checkpoint.outcomes['x']['status'] == 'verified') == (minimum <= 3)


class PublicationViews(RuleBasedStateMachine):
    """An item link cannot outlive the evidence view or migrate between siblings."""

    @initialize(order=st.permutations(range(3)), label=st.sampled_from(['北口', 'الفرع', 'Café', 'Δύση']))
    def capture(self, order, label):
        from nullion.retained_work_context import displayed_page_candidate

        self.store = PublicationEvidence()
        documents = [{'url': f'https://example.test/{i}', 'document_title': label, 'text': label,
                      'atomic_text_capture': True, 'publisher_article': i == 1, 'publisher_collection': i == 2}
                     for i in order]
        read = ToolResult('r', 'browser_read_pages', 'completed', {
            'result_kind': 'browser_page_collection', 'documents': documents})
        self.native = {'r': read}
        self.nodes = {}
        self.visible = set()
        for index, doc in enumerate(documents):
            ids = {key: register_field_reference(read, f'/documents/{index}/{key}', doc[key],
                                                 publication=self.store) for key in ('url', 'document_title', 'text')}
            candidate = displayed_page_candidate({**doc, 'title': label, 'title_evidence_ref': ids['document_title']})
            assert bool(candidate) == (order[index] == 0)
            self.nodes[order[index]] = (doc, ids)
        self.store.admit()

    @rule(views=st.sets(st.tuples(st.integers(0, 2), st.sampled_from(['url', 'text', 'document_title']))),
          extend=st.booleans())
    def show(self, views, extend):
        refs = [self.nodes[i][1][key] for i, key in views if key != 'url']
        pages = [{'opened_source_evidence_ref': self.nodes[i][1][key]} for i, key in views if key == 'url']
        self.store.admit(refs, pages, extend=extend)
        self.visible = self.visible | views if extend else views

    @invariant()
    def page_ownership(self):
        for i, (doc, ids) in self.nodes.items():
            for key in ('text', 'document_title'):
                ref = {'evidence_ref': ids[key]}
                proof, issue = self.store.resolve(ref, self.native, page_url=True)
                if (i, key) not in self.visible:
                    assert proof is None and issue == 'capture_id_not_displayed'
                    continue
                assert issue is None and proof[1]['source'] == doc['url']
                assert proof[0]['value'] == (doc['url'] if i == 0 and (i, 'url') in self.visible else doc[key])
                assert self.store.read(ref, self.native)[0]['value'] == doc[key]




def _publisher_shop_link(docs, name, mode):
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': docs})
    store = PublicationEvidence()
    title = register_field_reference(read, '/documents/0/section_records/0/title', name, publication=store)
    link = register_field_reference(read, '/documents/1/url', docs[1]['url'], publication=store)
    heading = register_field_reference(read, '/documents/1/document_title', docs[1]['document_title'], publication=store)
    store.admit([title, link if mode == 'unopened' else {'opened_source_evidence_ref': link},
                 *([] if mode == 'hidden' else [heading])])
    claim = {'id': 'u', 'publication_status': 'supported', 'evidence': {'evidence_ref': link}}
    item = {'outcome': 'x', 'title': {'evidence_ref': title}, 'fields': [claim]}
    plan = {'allow_alternative_items': True, 'fields': [{'id': 'u', 'kind': 'source_link',
            'label': '案内', 'link_authority': 'item_page' if mode == 'product' else 'publisher'}]}
    row, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    return row.presentation.fields[0].value


def _check_displayed_landing(guide, page, items, shown, collision, collection, redirected, shape):
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'items': items,
        'documents': [{'url': page, 'text': '案内', 'publisher_collection': collection}],
        'pages': [{'status': 'completed', 'read_kind': 'items', 'page_url': guide, 'atomic_item_capture': True},
                  {'status': 'completed', 'read_kind': 'text', 'page_url': page,
                   'requested_url': page + '/other' if redirected else page}]})
    field = 'text' if shape == 'links' else 'title'
    prefix = '/items'
    if shape != 'items':
        read.output.pop('items')
        read.output['pages'][0].update(read_kind='text', requested_url=guide)
        read.output['documents'].append({'url': guide, 'atomic_text_capture': True, shape: [
            {field: row['title'], 'url': page, 'listing_content_link': True} for row in items]})
        prefix = '/documents/1/' + shape
    store = PublicationEvidence()
    titles = [register_field_reference(read, f'{prefix}/{i}/{field}', item['title'], publication=store)
              for i, item in enumerate(items)]
    url = register_field_reference(read, '/documents/0/url', page, publication=store)
    store.admit(titles, {'opened_source_evidence_ref': url} if shown else {})
    plan = {'fields': [{'id': 'link', 'kind': 'source_link', 'label': '案内', 'link_authority': 'item_page'}]}
    item = {'outcome': 'x', 'title': {'evidence_ref': titles[0]}, 'fields': [
        {'id': 'link', 'publication_status': 'supported', 'evidence': {'evidence_ref': 'E0000000000000000'}}]}
    result, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    direct = shown and not (collision or collection or redirected)
    assert result.presentation.fields[0].value == (page if direct else None)
    assert result.field_evidence.get('link') == (store.read({'evidence_ref': url}, {'r': read})[0] if direct else None)
    item['fields'][0]['publication_status'] = 'contradicted'
    changed, = _project_itemized_research([item], {'x': {'itemized': plan}}, {'r': read}, publication=store)
    assert not changed.presentation.fields[0].value and not changed.field_evidence


@settings(deadline=None, max_examples=16)
@given(st.integers(1, 60), st.sampled_from(["004", "NA", "長さ", "1,025"]), st.booleans())
def test_merged_headers_preserve_variant_values_and_late_rows(n, value, unsafe):
    from nullion.plugins.browser_plugin.browser_reads import _captured_table
    from nullion.research_evidence_nodes import displayed_table_rows

    span = 1000000 if unsafe else 2
    markup = ('<table><tr><th></th><th>欄</th><th>AX-1</th><th>AX-2</th></tr>' +
              '<tr><td>行</td><td>幅</td><td colspan="2">NA</td></tr>' * n +
              f'<tr><th rowspan="{span}">仕様</th><th>質量</th><td>20</td><td>{value}</td></tr>'
              '<tr><th>幅</th><td colspan="2">004</td></tr></table>')
    result = _captured_table(markup)
    if unsafe:
        assert not result
        return
    rows = list(displayed_table_rows(result, result["table_text"]))
    assert len(rows) == n + 2
    assert rows[-2][1]["AX-1"] == "20" and rows[-2][1]["AX-2"] == value
    assert list(rows[-1][1].values()) == ["仕様", "幅", "004", "004"]


@settings(deadline=None)
@given(st.sampled_from(["Product", "Article", "CollectionPage"]), st.booleans(),
       st.sampled_from(["機種 E40", "Cámara C20"]))
def test_social_card_does_not_override_a_page_bound_product(kind, same, name):
    import asyncio
    import json
    from nullion.plugins.browser_plugin.browser_reads import _structured_page_evidence

    url = "https://example.org/item"
    entity = {"@context": "https://schema.org", "@type": kind, "name": name,
              "url": url if same else url + "/elsewhere"}
    capture = {"url": url, "open_graph_markup": '<meta property="og:type" content="article">',
               "metadata_markup": ['<script type="application/ld+json">' + json.dumps(entity) + '</script>']}
    data = asyncio.run(_structured_page_evidence(capture, url))
    if same and kind == "Product":
        assert data["captured_subject_id"] == url and not data.get("publisher_article")
    else:
        assert data.get("publisher_article") or data.get("publisher_collection")


@settings(deadline=None)
@given(st.sampled_from(["東館", "جهاز", "Cámara"]), st.booleans(), st.booleans(),
       st.sampled_from(["資料", "site:catalog.test", "https://catalog.test/"]))
def test_named_fact_search_keeps_user_scope_but_not_guessed_domain(subject, planned, link, request_text):
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _missing_itemized_search_plan
    from nullion.research_budget import ResearchBudget
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('web_search', 'Search', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False,
                               5, independent_batch=('queries', 'independent_queries')), lambda _: None)
    kind = 'source_link' if link else 'fact'
    item = _VerifiedResearchItem(ResearchItem(subject, 'https://catalog.test/a',
        (ResearchItemField('幅', kind, None),), ''), 'x', {}, prior_review(False), ('x', 'https://catalog.test/a', ()), requested_subject=subject)
    outcomes = {'x': {'kind': 'fact', 'required': True, 'status': 'pending', 'itemized': {
        'requested_subjects': [{'name': subject, 'evidence_name': subject}],
        'fields': [{'id': 'width', 'label': '幅', 'kind': kind, 'required': True}]}}}
    item = item.for_plan(outcomes["x"]["itemized"])
    gaps = _missing_itemized_search_plan([item], outcomes) if planned else ()
    target = {'gap_id': gaps[0]['gap_id']} if planned else {'outcome': 'x', 'field': 'width', 'subject': subject}
    query = f'site:catalog.test {subject} 333'
    decision = _decide_itemized_follow_up({'search_queries': [{'query': query, **target}]}, set(), outcomes,
        registry, ResearchBudget(), [], {'selected_tool_names': ['web_search']}, allow_search=True,
        verified_items=[item], presented_gaps=gaps, request=request_text)
    expected = f'{subject} 幅' if request_text == '資料' and not link else query
    call, targets = decision['selected']
    assert call['input'] == {'query': expected} and targets == {expected: item.search_gap_id('width')}


@settings(deadline=None)
@given(st.sampled_from(['北館', 'Cámara', 'متحف']), st.booleans(), st.booleans(), st.booleans())
def test_comparison_fact_batch_preserves_both_proposed_fields(name, planned, covered, restricted):
    from nullion.agent_turn.discovery import _decide_itemized_follow_up, _missing_itemized_search_plan
    from nullion.research_budget import ResearchBudget
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('web_search', 'Search', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False,
                               5, independent_batch=('queries', 'independent_queries')), lambda _: None)
    names = [name, '南館']
    items = [_VerifiedResearchItem(ResearchItem(n, f'https://catalog.test/{i}',
        (ResearchItemField('幅', 'fact', '30' if i and covered else None),
         ResearchItemField('高さ', 'fact', None)), ''), 'x', {}, prior_review(False), ('x', f'https://catalog.test/{i}', ()), requested_subject=n) for i, n in enumerate(names)]
    outcomes = {'x': {'kind': 'fact', 'required': True, 'status': 'pending', 'itemized': {
        'requested_subjects': [{'name': n, 'evidence_name': n} for n in names],
        'fields': [{'id': k, 'label': label, 'kind': 'fact', 'required': True}
                   for k, label in [('width', '幅'), ('height', '高さ')]]}}}
    gaps = _missing_itemized_search_plan(items, outcomes)
    searches = [{'query': name + ' ' + g['evidence_needed'], **({'gap_id': g['gap_id']} if planned else
                 {'outcome': 'x', 'subject': name, 'field': g['field']})} for g in gaps if g['subject'] == name]
    decision = _decide_itemized_follow_up({'search_queries': searches}, set(), outcomes,
        registry, ResearchBudget(), [], {'selected_tool_names': ['web_search']}, allow_search=True,
        verified_items=items, presented_gaps=gaps if planned else (), request='site:catalog.test' if restricted else '資料')
    call, targets = decision['selected']
    assert call['input']['queries'] == [name + ' 幅', name + ' 高さ']
    assert [g['subject'] for g in decision['dispatched']] == [name, name]
    assert [g['field'] for g in decision['dispatched']] == ['width', 'height']
    assert list(targets.values()) == [g['gap_id'] for g in decision['dispatched']]


@settings(deadline=None)
@given(st.sampled_from(['東館', 'Museo', 'متحف']), st.sampled_from(['', '#faq', '/visit']), st.booleans())
def test_embedded_questions_do_not_own_the_page(name, identity, search):
    from nullion.plugins.browser_plugin.page_metadata import _captured_page_identity

    url = 'https://museum.test/visit'
    record = {'@context': 'https://schema.org', '@type': 'SearchResultsPage' if search else 'FAQPage',
              'mainEntity': [{'@type': 'Question', 'name': q} for q in (name, '南館')]}
    if identity:
        record['@id'] = identity
    assert _captured_page_identity([record], url)[1] == ('publisher_collection' if search or identity else None)


@settings(deadline=None)
@given(st.sampled_from(['Κάμερα', '北館', 'متحف']), st.booleans(), st.booleans())
@example("Κάμερα", False, True)
def test_comparison_title_rank_preserves_generic_pages(name, reverse, named):
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _itemized_search_batch, _planned_itemized_fact_read
    from nullion.research_budget import research_context
    from nullion.tools import ToolRegistry, ToolSpec, ToolRiskLevel, ToolSideEffectClass

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False,
                               5, independent_batch=('pages', 'independent_pages')), lambda _: None)
    query = f'{name} A57'
    exact, other = 'https://a.test/1', 'https://b.test/2'
    results = [{'url': other, 'title': 'A570', 'snippet': query}, {'url': exact, 'title': 'A57'}]
    result = ToolResult('s', 'web_search', 'completed', {'result_kind': 'public_search_results', 'query': query,
        'results': results[::-1] if reverse else results})
    state = {'itemized_fact_search_id': 'f', 'itemized_fact_search_targets': {query: query},
             'invocation_metadata': {'s': {'tool_use_id': 'f'}}, 'tool_results': [result], 'tool_registry': registry}
    workflow = SimpleNamespace(outcomes={'x': {'required': True, 'status': 'pending',
        'itemized': {'requested_subjects': [{'name': query, 'evidence_name': 'A57'}]}}}) if named else object()
    with research_context():
        pages = _planned_itemized_fact_read(state, _itemized_search_batch(state, [result]), workflow=workflow)['input']['pages']
    assert {p['url'] for p in pages} == {exact, other}
    assert [page['url'] for page in pages] == [row['url'] for row in result.output['results']]


@given(st.sampled_from(['寸法', 'وزن', 'poids']), st.booleans(), st.permutations(['北館', '南館']))
def test_named_discovery_retains_requested_details(label, structured, order):
    from nullion.agent_turn.destinations import _initial_public_discovery_queries

    plan = {'minimum': 2, 'requested_subjects': [{'name': n, 'evidence_name': n} for n in order],
            'fields': [{'id': 'attribute', 'label': label, 'kind': 'fact', 'required': True}]}
    outcomes = {'compare': {'required': True, 'status': 'pending', 'itemized': plan}}
    queries = [n + ' ' + label for n in order]
    searches = [{'query': q, 'fields': ['attribute'], 'outcome': 'compare'} for q in queries] if structured else queries
    assert _initial_public_discovery_queries(searches, outcomes, request=label) == queries


@settings(deadline=None)
@given(st.sampled_from(['org', 'co.uk', 'github.io', 'museum.org']), st.booleans(), st.booleans())
def test_generated_suffix_is_not_a_publisher(site, restricted, listed):
    from nullion.research_ranking import discovery_query, discovery_arguments

    query = f'展覧会 site:{site} "東京 2026"'
    request = f'site:{site}' if restricted else '東京'
    expected = query if restricted or site == 'museum.org' else '展覧会 "東京 2026"'
    assert discovery_query(query, request, listed_items=listed) == (query if listed else expected)
    assert discovery_arguments({'queries': [query]}, request)['queries'] == [expected]


@settings(deadline=None)
@given(st.sampled_from(['資料', 'site:x.test', 'https://x.test/']), st.booleans(), st.booleans())
def test_comparison_discovery_keeps_explicit_scope(request, assigned, batch):
    from nullion.agent_turn.destinations import _unrestricted_comparison
    from nullion.research_ranking import discovery_arguments

    plan = {'requested_subjects': [{'name': '北', 'evidence_name': '北'}]}
    if assigned:
        plan['item_sources'] = [{'title': '北', 'urls': ['https://x.test/']}]
    query = 'site:x.test 北 寸法'
    args = {'queries': [query, '南 寸法']} if batch else {'query': query}
    result = discovery_arguments(args, request, named_comparison=_unrestricted_comparison([plan]))
    assert (result['queries'][0] if batch else result['query']) == (
        '北 寸法' if request == '資料' and not assigned else query)
    if batch:
        assert result['queries'][1] == '南 寸法'


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(['確認', 'Abrir', 'افتح']))
def test_page_reads_distinguish_direct_and_verified_navigation(follow, invalid, label):
    from jsonschema import Draft202012Validator
    from pydantic import ValidationError
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, page_read_batch_schema

    direct = {'url': 'https://example.test/a', 'read_kind': 'text'}
    page = {**direct, 'url': 'https://example.test/b'}
    if follow:
        page.update(follow_link_text=label, retain_link_source={
            'selector': 'main', 'row_selector': 'li', 'context': [{'selector': 'h1', 'text': label}],
            'fields': {'title': 'h2'}})
    if invalid:
        page['retain_link_source'] = True
    batch = {'independent_pages': True, 'pages': [direct, page]}
    assert Draft202012Validator(page_read_batch_schema()).is_valid(batch) == (not (invalid and follow))
    try:
        parsed = PageReadBatch.model_validate(batch)
    except ValidationError as exc:
        assert invalid and follow and exc.errors()[0]['loc'] == ('pages', 1, 'retain_link_source')
    else:
        assert not (invalid and follow)
        assert (parsed.pages[1].retain_link_source is not None) == follow


@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['確認', 'Abrir', 'افتح']))
def test_direct_read_retains_its_own_source_without_selector_flags(flag, follow, query, label):
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch
    from pydantic import ValidationError

    page = {'url': 'https://example.test/a', 'retain_link_source': flag}
    if follow:
        page['follow_link_text'] = label
    if query:
        page['research_query'] = label
        page['read_kind'] = 'items'
    from jsonschema import Draft202012Validator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    assert Draft202012Validator(page_read_batch_schema()).is_valid({'pages': [page]}) == (not (flag and follow))
    try:
        read = PageReadBatch.model_validate({'pages': [page]}).pages[0]
    except ValidationError as exc:
        assert follow and flag and exc.errors()[0]['loc'] == ('pages', 0, 'retain_link_source')
    else:
        assert not (follow and flag)
        assert read.url == page['url'] and read.follow_link_text == page.get('follow_link_text')
        assert read.retain_link_source is None and 'research_query' not in read.model_fields_set
    assert page['retain_link_source'] is flag


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(['最終日', 'Cierre', 'إغلاق']))
def test_period_recovery_keeps_the_best_date_and_optional_facts(reverse, complete, label):
    from nullion.request_outcomes import _merge_itemized_item
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    plan = {'allow_alternative_items': True, 'fields': [
        {'id': 'd', 'kind': 'fact', 'label': label, 'required': True, 'date_window': {'match': 'overlap'}},
        {'id': 'url', 'kind': 'source_link', 'required': False}]}

    def item(day, pending):
        fields = (ResearchItemField(label, 'fact', day, date_unconfirmed=pending),
                  ResearchItemField('動画', 'source_link', None))
        return _VerifiedResearchItem(ResearchItem('北館', 'https://museum.test', fields, ''), 'x', {}, prior_review(False), ('x', 'https://museum.test', ()))

    from nullion.agent_turn.discovery import _itemized_research_advanced
    pending = item('2027-01-18', True)
    outcomes = {'x': {'required': True, 'status': 'pending', 'itemized': plan}}
    assert not _itemized_research_advanced([pending], [pending], outcomes)
    assert _itemized_research_advanced([pending], [item('2027-01-18', False)], outcomes)
    pair = [item('2027-01-18', True), item('2027-01-18' if complete else None, False)]
    merged = _merge_itemized_item(*(pair[::-1] if reverse else pair), {'itemized': plan})
    assert merged.presentation.fields[0].value == '2027-01-18'
    assert merged.field_status(plan).complete == complete
    assert [f['id'] for f in merged.field_status(plan).unanswered_fields] == ([] if complete else ['d'])


@settings(deadline=None)
@given(st.permutations(range(3)), st.booleans(), st.booleans())
def test_product_and_embedded_video_main_entity_order(order, competing, other_page):
    from nullion.plugins.browser_plugin.page_metadata import _captured_page_identity

    page = 'https://example.org/item'
    records = [{'@type': 'ItemPage', '@id': page + '#page', 'url': page},
               {'@type': 'Product', 'name': '機種 Y100', 'url': page + '/other' if other_page else page,
                'mainEntityOfPage': {'@id': page + '#page'}},
               {'@type': 'Product' if competing else 'VideoObject', 'name': '別の映像',
                '@id': page + '#clip', 'url': page, 'mainEntityOfPage': {'@id': page + '#page'}}]
    owner, _, entity, _ = _captured_page_identity([{'@context': 'https://schema.org',
        '@graph': [records[i] for i in order]}], page)
    if not competing and not other_page:
        assert owner == page and entity['name'] == '機種 Y100'
    else:
        assert owner != page


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.booleans(), st.sampled_from(['作品', 'Été', 'الفن']))
def test_gap_link_from_related_directory_is_discovery_only(same_site, heading, attempted, title):
    from nullion.agent_turn.discovery import _captured_item_gap_links
    site = 'https://museum.test' if same_site else 'https://elsewhere.test'
    source = 'https://museum.test/a'
    directory, target = site + '/b', site + '/c'
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection',
        'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': directory}],
        'documents': [{'url': directory, 'atomic_text_capture': True, 'text': title, 'links': [
            {'url': target, 'text': title, 'listing_content_link': True, 'listing_heading_link': heading}]}]})
    gaps = [{'outcome': 'x', 'source_url': source, 'gap_id': name, 'subject': '同名', 'captured_details': [{'value': detail}]}
            for name, detail in [('甲', title + ': 2026'), ('乙', '別館')]]
    sources, links = _captured_item_gap_links([read], {('x', source)}, set() if attempted else {target}, gaps=gaps)
    assert (target in links['甲']) == (same_site and heading and not attempted)
    assert not links['乙'] and source not in sources


@given(retained=st.booleans(), reused=st.booleans(), name=st.sampled_from(['資料', 'Été', 'كتاب']))
def test_observation_freshness_is_runtime_owned(retained, reused, name):
    from nullion.request_outcomes import _opened_current_research_urls, _reused_observation

    url = 'https://example.org/123'
    flags = {'_retained_observation': retained, '_native_reused_observation': reused}
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'documents': [{'url': url, 'text': name}],
        'pages': [{'page_url': url, 'status': 'completed', 'read_kind': 'text'}],
        **{key: not value for key, value in flags.items()},
    }, response_requirements=flags)
    assert _reused_observation(read) == (retained or reused)
    assert _opened_current_research_urls([read]) == (set() if retained or reused else {url})


@given(st.lists(st.text(alphabet='a/東京~é01', max_size=8), max_size=6))
@example(['documents', '0', 'links/0', '~1'])
def test_evidence_pointer_components_round_trip(keys):
    from jsonpointer import JsonPointer
    from nullion.request_outcomes import _source_parts, _browser_listing_link

    path = JsonPointer.from_parts(keys).path
    assert _source_parts(path) == keys
    read = ToolResult('r', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection'})
    assert not _browser_listing_link(read, '/documents/0/links~10/url')
    assert not _browser_listing_link(read, '/documents/0/links/~3/url')
    assert _browser_listing_link(read, '/documents/0/links/0/url')


@settings(max_examples=25, deadline=None)
@example(date(2026, 12, 15), '5 – 7 pm', 'mercredi')
@given(st.dates(), st.sampled_from(['5 – 7 pm', '6:30 – 8 pm', '18:00', '19:30–21:00']),
       st.sampled_from(['', '2026-12-32', 'Dec. 23', '2026-12-26', 'invalid 123', 'duplicate', 'mercredi', 'WEDNESDAY',
                        'Wednesday:', '« mercredi »', 'miércoles:']))
def test_shared_schedule_never_borrows_another_day(day, clock, boundary):
    from nullion.research_dates import listing_schedule

    heading = f'{day}\n5 – 6 pm\n劇場 2\n北会館'
    if boundary:
        heading += '\n' + ('上映会' if boundary == 'duplicate' else boundary)
    schedule = listing_schedule(f'{heading}\n{clock}\n上映会', '上映会')
    expected = day if not boundary else date(2026, 12, 26) if boundary == '2026-12-26' else None
    assert schedule == ((expected, clock) if expected else None)


@given(st.sampled_from(['展示', 'Cinéma', 'منصة']), st.booleans(), st.booleans())
def test_service_filter_does_not_require_an_inferred_publisher_link(service, explicit, reverse):
    from nullion.request_outcomes import apply_scope

    fields = [{'id': 'f', 'label': '配信', 'role': 'required_for_inclusion', 'request_excerpt': service},
              {'id': 'l', 'kind': 'source_link', 'role': 'explicitly_requested_link' if explicit else 'optional_if_available', 'label': '公式',
               'link_authority': 'publisher', 'request_excerpt': '公式ページ' if explicit else service}]
    plan = {'allow_alternative_items': True, 'answer': {'id': 'a', 'label': '概要'},
            'fields': fields[::-1] if reverse else fields}
    scope = {'required_outcomes': [{'id': 'a', 'description': '作品', 'itemized': plan}]}
    saved = apply_scope({}, scope, [], user_message=service + (' 公式ページ' if explicit else ''))
    link = next(f for f in saved['a']['itemized']['fields'] if f['id'] == 'l')
    assert link['required'] == explicit
    assert not link.get('qualifies_item')
    if not explicit:
        assert link['lookup_request_excerpt'] == service


@given(st.booleans(), st.booleans(), st.booleans())
def test_replan_only_skips_an_unproductive_named_read(read, progressed, discovery):
    gaps = ({'subject': '劇場', 'outcome': 'x', 'gap_id': 'a'},)
    if discovery:
        gaps += ({'subject': None, 'outcome': 'x', 'gap_id': 'b'},)
    decision = _ItemizedPublicationDecision(gaps, (), progressed, False, True,
                                            {'itemized_fact_read_ids': ('r',) if read else ()})
    assert _itemized_replan_node({'publication': decision})['search_only'] == (
        read and not progressed and not discovery)


@given(st.integers(1, 10), st.integers(0, 59), st.sampled_from(['am', 'pm']), st.sampled_from([' – ', '—', ' - ']))
def test_schedule_clock_shares_meridiem_only_when_unambiguous(hour, minute, suffix, dash):
    from datetime import time
    from nullion.research_dates import listing_start

    assert listing_start(f'{hour}:{minute:02}{dash}{hour+1} {suffix}') == time(
        hour + 12 * (suffix == 'pm'), minute)
    assert listing_start(f'11{dash}1 {suffix}') is None
    assert listing_start(f'11{dash}25 {suffix}') is None


@given(st.sampled_from(['公開', 'Tienda', 'متجر']), st.booleans(), st.booleans())
def test_one_opened_item_link_supersedes_unchecked_listing_link(title, opened, supporting):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    url, listed = 'https://maker.test/item', 'https://maker.test/offer'
    field = ResearchItemField('頁', 'source_link', url if opened else None,
                              source_url=url, link_authority='supporting_source' if supporting else 'item_page')
    item = ResearchItem(title, url, (field,), '', listed_url=listed)
    text = render_research_items((item,))
    assert text.count(url) == 1
    assert (listed in text) is (supporting or not opened)


@settings(deadline=None, max_examples=30)
@example(date(2026, 12, 16), "09:00-11:00", 9)
@example(date(2026, 12, 16), "7pm-9pm", 19)
@given(st.dates(min_value=date(2024, 1, 1), max_value=date(2029, 12, 31)),
       st.sampled_from(("7pm – 9pm", "19:00–21:00", "7–9 pm")), st.just(19))
def test_date_and_interval_share_one_local_start(day, span, hour):
    from datetime import datetime, timedelta
    from nullion.research_dates import schedule_start

    stamp = datetime.combine(day, datetime.min.time()).replace(hour=hour)
    source = f"{day} {span}"
    assert schedule_start(source) == stamp
    assert schedule_start(source, calendar_day=day + timedelta(days=1)) is None
    assert schedule_start(f"{day}T09:00-11:00").utcoffset() == timedelta(hours=-11)


@settings(deadline=None)
@given(st.sampled_from(('演奏会', 'مهرجان', 'La fête')), st.sampled_from((' ', '\n\n', '\t')), st.booleans())
def test_grounded_quote_offsets_preserve_unique_displayed_tokens(name, gap, repeated):
    from nullion.evidence_alignment import displayed_quote_span

    phrase = name + gap + '2026'
    body = '▶ ' + phrase + (' / ' + phrase if repeated else '')
    span = displayed_quote_span(body, name + ' 2026', prose=True)
    if repeated:
        assert span is None
    else:
        assert span and body[slice(*span)] == phrase


@settings(deadline=None)
@given(st.integers(2, 12), st.integers(0, 11))
def test_retention_checks_one_receipt_without_shifting_a_stale_slot(count, position):
    from unittest.mock import patch
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion import request_outcomes as outcomes
    from nullion.research_presentation import ResearchItem

    bad = position % count
    result = ToolResult('r', 'browser_read_pages', 'completed', {'text': '一覧'})
    stamp = outcomes._receipt(result)
    previous = [_VerifiedResearchItem(
        ResearchItem(str(i), 'https://gallery.test', (), ''), 'x',
        {'invocation_id': 'r', 'receipt': stamp if i != bad else 'stale'}, prior_review(True), ('x', 'r', (i,)))
        for i in range(count)]
    diagnostics = {}
    with patch.object(outcomes, '_receipt', wraps=outcomes._receipt) as receipt:
        slots = outcomes._review_retained_items(previous, {'r': result}, {'x': {'itemized': {}}}, diagnostics=diagnostics)
        receipt.assert_called_once_with(result)
    assert len(slots) == count and slots[bad] is None
    assert all(item is previous[i] for i, item in enumerate(slots) if i != bad)
    assert diagnostics['retained_item_omissions'] == {'source_receipt_changed': 1}


@given(st.sampled_from(('概要', 'Résumé', 'وصف')), st.booleans())
def test_reuse_review_only_for_the_original_requirements_and_fields(label, change_plan):
    from dataclasses import replace
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion import request_outcomes as outcomes
    from nullion.research_presentation import ResearchItem, ResearchItemField

    fields = (ResearchItemField(label, 'fact', None),)
    plan = {'fields': [{'id': 'a', 'label': label, 'kind': 'fact', 'required': True}]}
    review = _FieldReview.assess(plan, fields, None)
    item = _VerifiedResearchItem(ResearchItem(label, 'https://gallery.test', fields, ''),
        'x', {}, review, ('x', 'r', ()))
    assert item.field_status(plan) is review.status
    if change_plan:
        plan['fields'][0]['required'] = False
    else:
        item = replace(item, presentation=replace(item.presentation, fields=(replace(fields[0], value=label),)))
    assert item.field_status(plan).complete
    assert not review.status.complete
    item = item.for_plan(plan)
    assert item.complete
    assert not replace(item, disqualified=True).complete
    assert not replace(item, unverified_discovery_lead=True).complete


@given(st.lists(st.tuples(st.sampled_from(('fact', 'read_coverage', 'source_link')), st.booleans()),
                max_size=12))
@example([('read_coverage', True)])
def test_read_count_alone_cannot_end_research(specs):
    from types import SimpleNamespace
    from nullion.request_outcomes import required_answer_outcomes

    rows = {i: {'kind': kind, 'required': required, 'status': 'verified', 'id': i}
            for i, (kind, required) in enumerate(specs)}
    answers = required_answer_outcomes(SimpleNamespace(outcomes=rows))
    assert [row['id'] for row in answers] == [
        i for i, spec in enumerate(specs) if spec in (('fact', True), ('source_link', True))]


@given(st.permutations(('a', 'b', 'c')), st.booleans(), st.booleans())
def test_review_survives_reordered_fields_and_rechecks_changed_requirements(order, required, changed):
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    specs = {'a': {'id': 'a', 'kind': 'fact', 'label': '住所', 'required': True},
             'b': {'id': 'b', 'kind': 'source_link', 'label': '片段', 'required': False},
             'c': {'id': 'c', 'kind': 'fact', 'label': '日時', 'required': False}}
    fields = (ResearchItemField('住所', 'fact', '京都'), ResearchItemField('片段', 'source_link', None),
              ResearchItemField('日時', 'fact', '2026-12-16'))
    plan = {'fields': list(specs.values()), 'allow_alternative_items': True}
    item = _VerifiedResearchItem(ResearchItem('作品', 'https://example.test', fields, ''), 'x', {},
                                 _FieldReview.assess(plan, fields, None), ('x', 'r', ()))
    amended = {**specs, 'b': dict(specs['b'], required=required, qualifies_item=required)}
    if changed:
        amended['c'] = dict(specs['c'], date_property='dateCreated')
    next_plan = {**plan, 'fields': [amended[k] for k in order]}
    result = item.for_plan(next_plan)
    assert result.for_plan(next_plan) is result
    assert result.eligible == result.complete == (not required)
    assert item.complete
    values = dict(zip(order, (field.value for field in result.presentation.fields), strict=True))
    assert values == {'a': '京都', 'b': None, 'c': None if changed else '2026-12-16'}


@given(st.sampled_from(('requested_subjects', 'item_sources', 'one_item_per_explicit_url')))
def test_changed_targets_cannot_inherit_an_old_item(key):
    from nullion import request_outcomes as r
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem
    native = ToolResult('a', 'browser_read_pages', 'completed', {})
    plan = {'fields': []}
    old = _VerifiedResearchItem(ResearchItem('東', 'https://example.test', (), ''), 'x',
        {'invocation_id': 'a', 'receipt': r._receipt(native)}, _FieldReview.assess(plan, (), None), ('x', 'r', ()))
    changed = {**plan, key: True if key == 'one_item_per_explicit_url' else [{'title': '西'}]}
    assert r._review_retained_items([old], {'a': native}, {'x': {'itemized': changed}}) == (None,)


@given(st.sampled_from(['西', 'أ', 'Δ']), st.booleans(), st.booleans())
def test_surplus_keeps_supported_detail_without_padding_with_bare_links(label, has_detail, shortage):
    from nullion.research_item_review import _VerifiedResearchItem, reviewed_selection
    from nullion.research_presentation import ResearchItem, ResearchItemField

    plan = {'minimum': 2 if shortage else 1, 'allow_alternative_items': True, 'fields': [
        {'id': 'a', 'kind': 'fact', 'required': True, 'label': '甲'},
        {'id': 'b', 'kind': 'fact', 'required': False, 'label': '乙'},
        {'id': 'p', 'kind': 'source_link', 'link_authority': 'item_page', 'required': False, 'label': '丙'}]}
    items = []
    for i in range(2):
        url = f'https://catalog.test/{i}'
        fields = (ResearchItemField('甲', 'fact', label if not i else None),
                  ResearchItemField('乙', 'fact', label if has_detail else None),
                  ResearchItemField('丙', 'source_link', url))
        item = ResearchItem(label, url, fields, '')
        items.append(_VerifiedResearchItem(item, 'x', {'id': i}, prior_review(True), ('x', url, ())).for_plan(plan))
    anchors, visible = reviewed_selection(items, {'x': {'itemized': plan}})
    assert len(visible) == (2 if has_detail or shortage else 1)
    assert bool(anchors['x']) != shortage
    assert items[0].search_gap_id('a') != items[1].search_gap_id('a')


@given(st.sampled_from(['詳細', 'سعر', 'Precio']), st.booleans())
def test_changed_target_or_field_cannot_spend_previous_lookup(label, reorder):
    from copy import deepcopy
    from nullion.agent_turn.discovery import _missing_itemized_search_plan
    plan = {'required': True, 'status': 'pending', 'itemized': {
        'requested_subjects': [{'name': '甲'}, {'name': '乙'}],
        'fields': [{'id': 'a', 'kind': 'fact', 'required': True, 'label': '場所'}]}}
    old = _missing_itemized_search_plan((), {'x': plan})
    changed = deepcopy(plan)
    if reorder:
        changed['itemized']['requested_subjects'].reverse()
    else:
        changed['itemized']['fields'][0]['label'] = label
    seen = {g['gap_id'] for g in old}
    new = _missing_itemized_search_plan((), {'x': changed}, seen)
    assert len(new) == len(old) == 2
    assert seen.isdisjoint(g['gap_id'] for g in new)


@settings(deadline=None)
@given(st.sampled_from(['変更', '없음', 'ok']), st.booleans(), st.sampled_from(['住所', 'Lieu', 'مكان']))
def test_merged_field_depends_on_its_own_receipt(mode, reverse, label):
    from nullion import request_outcomes as r
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    native = {key: ToolResult(key, 'browser_read_pages', 'completed', {'text': key}) for key in ('a', 'b')}
    plan = {'allow_alternative_items': True, 'fields': [
        {'id': key, 'label': label, 'kind': 'fact', 'required': True} for key in native]}
    outcomes = {'x': {'itemized': plan}}
    url = 'https://example.test/shop'
    title = {'invocation_id': 'a', 'receipt': r._receipt(native['a'])}

    def row(key):
        fields = tuple(ResearchItemField(label, 'fact', k if k == key else None) for k in native)
        return _VerifiedResearchItem(ResearchItem('店', url, fields, ''), 'x', title,
            _FieldReview.assess(plan, fields, None), ('x', url, ()),
            field_evidence={key: {'invocation_id': key, 'receipt': r._receipt(native[key])}})

    rows = [row('a'), row('b')]
    if reverse:
        rows.reverse()
    merged = r._merge_itemized_item(*rows, outcomes['x'])
    refs, _ = r.reviewed_selection([merged], outcomes)
    assert [ref['invocation_id'] for ref in refs['x']] == ['a', 'b']
    if mode == '変更':
        native['b'].output['text'] = '新'
    if mode == '없음':
        del native['b']
    kept, = r._review_retained_items([merged], native, outcomes)
    assert [f.value for f in kept.presentation.fields] == ['a', 'b' if mode == 'ok' else None]
    assert kept.complete == (mode == 'ok')
    assert kept.search_gap_id('a') != kept.for_plan(dict(plan, region=label)).search_gap_id('a')


@given(st.booleans(), st.sampled_from(['条件', 'Lieu', 'مكان']))
def test_identical_display_labels_do_not_clear_other_outcome_requirements(reverse, label):
    from nullion import request_outcomes as r
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    url = 'https://example.test/shop'
    rows = []
    for key, value in [('x', '北'), ('y', None)]:
        fields = (ResearchItemField(label, 'fact', value),)
        plan = {'fields': [{'id': key, 'kind': 'fact', 'label': label, 'qualifies_item': True}]}
        review = _FieldReview.assess(plan, fields, None)
        item = ResearchItem('店', url, fields, '', unconfirmed_eligibility=tuple(review.status.missing_eligibility))
        rows.append(_VerifiedResearchItem(item, key, {}, review, (key, url, ())))
    shown, = r._research_presentations_by_subject(rows[::-1] if reverse else rows).values()
    assert shown.unconfirmed_eligibility == (label,)
    assert any(field.value == '北' for field in shown.fields)


@given(st.sampled_from(['動画', 'Vídeo', 'عرض']), st.booleans())
def test_preference_attempt_is_scoped_to_plan_without_status_noise(label, change):
    from nullion.agent_turn.state import preference_attempted, preference_plan_id
    plan = {'fields': [{'id': 'x', 'label': label}]}
    outcomes = {'a': {'itemized': plan, 'status': 'pending'}}
    state = {'itemized_preference_plan': preference_plan_id(outcomes)}
    outcomes['a']['status'] = 'verified'
    if change:
        plan['fields'][0]['id'] = 'y'
    assert preference_attempted(state, outcomes) is not change


@given(st.sampled_from(['required_for_inclusion', 'optional_if_available', 'requested_fact']),
       st.sampled_from(['上映', 'Lieu', 'مكان']))
def test_only_explicit_inclusion_can_be_disproved_without_a_quote(role, label):
    from nullion.request_outcomes import _normalize_itemized_fields
    from nullion.research_item_review import contradiction_excludes, _itemized_field_qualifies

    fields = _normalize_itemized_fields([{'id': 'a', 'kind': 'fact', 'label': label, 'role': role}],
                                        '選択', open_shortlist=True)
    field, = fields
    assert _itemized_field_qualifies(field) == (role == 'required_for_inclusion')
    assert contradiction_excludes({'allow_alternative_items': True}, field) == (role == 'required_for_inclusion')
    assert not contradiction_excludes({'allow_alternative_items': False}, field)


@given(st.permutations(('α', 'β', 'γ')), st.booleans(), st.booleans())
def test_repeated_detail_keeps_exact_source_and_subset(names, different_source, ambiguous):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    detail = '会員限定の作品です。'
    items = []
    for name in names:
        source = 'https://example.test/' + ('other' if different_source and name == 'β' else 'collection')
        field = ResearchItemField('記録', 'fact', '原文', source_url=source,
                                  statement=detail if name != 'γ' else '一般公開',
                                  statement_ref='E2' if different_source and name == 'β' else 'E1')
        items.append(ResearchItem('α' if ambiguous and name == 'β' else name,
                                  f'https://example.test/{name}', (field,), ''))
    visible = render_research_items(tuple(items))
    # Each item keeps its own detail, because the third one does not share it.
    assert visible.count(detail) == 2


@given(st.integers(2, 6), st.integers(1, 4))
def test_gap_summary_uses_applicable_subjects_only(count, extra):
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem, reviewed_gaps
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    names = [str(i) for i in range(count + extra)]
    plan = {'fields': [dict(id='u', kind='source_link', label='場所', required=False, applies_to=names[:count])]}
    rows = []
    for i, name in enumerate(names):
        source = 'https://a.test/' + name
        fields = (ResearchItemField('場所', 'source_link', source if i == 0 else None),)
        rows.append(_VerifiedResearchItem(ResearchItem(name, source, fields, ''), 'x', {},
            _FieldReview.assess(plan, fields, name), ('x', source, ()), requested_subject=name))
    links, details, partial = reviewed_gaps([*rows, rows[-1], rows[1]])
    assert not links and not details and partial == (('場所', count-1, count),)
    answer = render_research_items(tuple(row.presentation for row in rows), partial_gaps=partial,
                                    captions={'links': '全部不明'})
    # The other items lack it too, but it does not apply to them, so none is named.
    lacking = ' · '.join(names[1:count]) if count <= 4 else f'{count-1}/{count}'
    assert answer.count('全部不明') == 1 and (f'(missing for {lacking})' in answer or f'(missing for {count-1}/{count})' in answer)


@given(st.permutations(('甲', '乙', '丙')))
def test_repeated_confirmed_facts_do_not_swallow_a_partial_excerpt(names):
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    rows = tuple(ResearchItem(name, 'https://a.test/' + name, (
        ResearchItemField('情報', 'fact', '内容' if name != '丙' else None,
                          statement='同じ抜粋', statement_ref='E1', source_url='https://a.test/all'),), '') for name in names)
    assert render_research_items(rows).count('同じ抜粋') == 3


@settings(deadline=None, max_examples=10)
@given(st.permutations(["甲", "乙", "丙"]), st.booleans())
def test_crawl4ai_visible_dates_stay_in_their_own_cards(order, incomplete):
    from nullion.plugins.browser_plugin.crawl4ai_records import listing_sections
    markup = ""
    for name in order:
        date = "" if incomplete and name == "乙" else f'<span itemprop="startDate" data-nullion-rendered="{name}の日"></span>'
        markup += (f'<article data-listing-card="1"><div><h2 data-nullion-rendered="{name}"></h2></div>'
                   f'<div>{date}<p data-nullion-rendered="{name}会場"></p></div>'
                   '<li itemprop="location" data-nullion-rendered="別"></li>'
                   '<li data-nullion-rendered="別"><time data-nullion-rendered="別の日"></time></li></article>')
    rows = list(listing_sections(markup, "https://example.test/"))
    assert [title for title, *_ in rows] == list(order)
    for name, _, detail, _, _ in rows:
        assert detail == ("" if incomplete and name == "乙" else f"{name}の日\n") + f"{name}会場"

    empty = ('<article data-listing-card="1"><h2 data-nullion-rendered="甲"></h2>'
             '<div itemprop="location" data-nullion-rendered="乙"><li data-nullion-rendered="乙">'
             '<time data-nullion-rendered="乙"></time></li></div></article>')
    assert list(listing_sections(empty, "https://example.test/")) == [("甲", None, "", True, None)]


@given(st.sampled_from(['L’été', 'The Banker’s Widow', 'L’ora 2']), st.booleans())
@settings(deadline=None)
def test_publication_title_alignment_preserves_source_and_identity(name, repeated):
    from nullion.evidence_alignment import match_displayed_quote

    quote = name.replace('’', "'")
    text = f'案内: {name}.' + (f' 第二: {name}.' if repeated else '')
    result = match_displayed_quote(text, quote, prose=True, item_title=True)
    if repeated:
        assert result.issue == 'quote_ambiguous'
    else:
        assert result.span and text[slice(*result.span)] == name
    assert not match_displayed_quote(text, quote + ' II', prose=True, item_title=True).span
    assert not match_displayed_quote(text, quote, prose=True).span


def test_normalization_cannot_select_part_of_a_single_source_character():
    from nullion.evidence_alignment import match_displayed_quote

    assert not match_displayed_quote('Club ½', 'Club 1', prose=True, item_title=True).span


@given(st.booleans(), st.booleans(), st.sampled_from(['映画', 'Película', 'فيلم']))
def test_merged_identity_stays_with_preferred_title(reverse, supporting, label):
    from nullion.request_outcomes import _merge_research_row
    from nullion.research_item_review import _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items

    plan = {'fields': [{'id': 'name', 'presentation': 'item_identity', 'kind': 'fact', 'label': label},
                       {'id': 'place', 'kind': 'fact', 'label': '場所'}]}

    def row(title, secondary):
        field = ResearchItemField(label, 'fact', title, included_in_listing=True)
        fact = ResearchItemField('場所', 'fact', '北館' if secondary else None)
        presentation = ResearchItem(title, 'https://example.org', (field, fact), '', source_is_supporting=secondary)
        return _VerifiedResearchItem(presentation, 'x', {'offset': len(title)}, prior_review(False),
                                     ('x', 'https://example.org', ()))

    pair = [row('甲', supporting), row('乙丙', False)]
    rows = {}
    for item in pair[::-1] if reverse else pair:
        _merge_research_row(rows, item, {'x': {'itemized': plan}})
    merged, = rows.values()
    field, place = merged.presentation.fields
    rendered = render_research_items((merged.presentation,))
    if supporting:
        assert merged.presentation.title == '乙丙' and place.value == '北館'
        assert '北館' in rendered and '甲' not in rendered
    assert merged.presentation.title in rendered
    assert field.value == merged.presentation.title
    assert field.included_in_listing
    assert merged.field_evidence['name'] == merged.title_evidence


@settings(max_examples=16, deadline=None)
@given(st.lists(st.integers(min_value=1, max_value=8), max_size=24))
def test_crawl4ai_heading_order_survives_capture(levels):
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    markup = ''.join(f'<span data-level="{level}" data-rendered="第{i}"></span>' for i, level in enumerate(levels))
    capture = parse_page_references({'url': 'https://museum.org', 'reference_markup': markup})
    assert capture['headings'] == [{'level': level, 'text': f'第{i}'} for i, level in enumerate(levels)]


@settings(deadline=None)
@given(st.booleans(), st.booleans(), st.integers(0, 1), st.sampled_from(['同じ', 'É', 'ع']), st.booleans())
def test_listing_ids_survive_shared_destination_and_renaming(reverse, changed_url, selected, label, augment):
    from nullion.plugins.browser_plugin.public_page_reads import ListingEntries, bind_listing_entries
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings

    urls = ["https://example.org/a", "https://example.org/b" if changed_url else "https://example.org/a"]
    links = [dict(text=label, url=url, listing_candidate=True) for url in urls]
    cards = {i: f'{label}\n{i}時' for i in range(2)}
    doc = dict(url="https://example.org/", links=links, text='\n'.join(cards.values()))
    entries = ListingEntries(items=[dict(source_index=selected, detail=f'{1-selected}時')])
    assert bind_listing_entries(doc, entries, cards) == (1, 0)
    assert links[selected]["listing_model_item"] and 'listing_model_item' not in links[1-selected]
    indices = [1, 0] if reverse else [0, 1]
    markup = ''.join(f'<h2 data-nullion-rendered="{label}"><a href="{urls[i]}" data-link-index="{i}"></a></h2>'
                     f'<p data-nullion-rendered="{i}時"></p>' for i in indices)
    _parse_captured_listings(doc, doc["url"], snapshot=([markup], doc['url']), augment=augment)
    assert [(row['listing_link_indices'], row['detail']) for row in doc['section_records']] == [
        ([i], f'{i}時') for i in indices]


@given(st.sampled_from(["h1", "h2", "h3", "h4", "h5", "h6", "div"]), st.booleans())
def test_partial_card_never_crosses_heading_boundary(tag, nested):
    from nullion.plugins.browser_plugin.crawl4ai_records import listing_sections

    start = f'<{tag} role="heading">' if tag == 'div' else f'<{tag}>'
    heading = start + '次' + f'</{tag}>'
    if nested:
        heading = f'<div>{heading}</div>'
    markup = ('<article data-listing-card="true"><h2 data-nullion-rendered="最初"></h2>'
              '<p data-nullion-rendered="12:30"></p>' + heading + '<p data-nullion-rendered="18:45"></p></article>')
    assert next(listing_sections(markup, "https://example.org"))[2] == "12:30"


@settings(deadline=None)
@given(st.sampled_from(["L’île", "مسار ٢", "第３館", "Puerta: Norte"]), st.booleans(), st.booleans())
def test_item_title_normalization_keeps_unique_native_offsets(title, repeated, different):
    from nullion.evidence_alignment import match_displayed_quote, title_key

    label = title.replace("’", "'").replace(":", " : ").replace("３", "3")
    body = f"△ {label} | ◇" + (f" {title}" if repeated else "")
    result = match_displayed_quote(body, title + (" II" if different else ""), item_title=True, prose=True)
    if different or repeated:
        assert result.span is None
    else:
        assert result.span and title_key(body[slice(*result.span)]) == title_key(title)
    assert not match_displayed_quote("", title, item_title=True).span


@given(st.sampled_from(["Ångström", "Ελλάδα", "東京", "Straße", "महल"]), st.integers(10, 999999),
       st.sampled_from(["  ", "\n", "\t\u00a0"]), st.booleans())
def test_quote_alignment_maps_native_offsets_and_rejects_duplicate_or_partial_tokens(name, number, gap, title):
    from nullion.evidence_alignment import match_displayed_quote

    original = f"{name}{gap}{number}"
    query = f"{name.casefold() if title else name} {number}"
    body = f"📚  {original} !"
    assert match_displayed_quote(body, query, item_title=title).span == (3, 3 + len(original))
    assert match_displayed_quote(body + body, query, item_title=title).issue == "quote_ambiguous"
    assert match_displayed_quote(body, query[:-1], item_title=title).span is None


@given(st.sampled_from(["+", "_", "★", "؟"]), st.integers(2, 8))
@example("+", 2)
def test_title_alignment_preserves_entire_symbol_run(symbol, count):
    from nullion.evidence_alignment import match_displayed_quote

    title = "Guide C" + symbol * count
    assert match_displayed_quote(title, title[:-1], item_title=True).span is None
    assert match_displayed_quote(title, title, item_title=True).span == (0, len(title))
    assert match_displayed_quote(title + " 月", symbol + " 月", item_title=True).span is None


@settings(max_examples=18, deadline=None)
@given(term=st.sampled_from(['宵', 'Étoile', 'Маяк']), n=st.integers(1, 12), reverse=st.booleans())
def test_document_passages_share_one_budget_across_windows(term, n, reverse):
    from nullion.retained_work_context import _PassageSource, _index_document_passages, _passage_cost

    noise = '\n'.join(['★'] * n + ['Navigation secondaire'] * 2)
    proof = f'{term} • 123 Place Centrale'
    text = noise + '\n' + proof + '\n' + proof
    windows = [{'offset': 0, 'value': noise, 'json_pointer': '/text'},
               {'offset': len(noise) + 1, 'value': text[len(noise) + 1:], 'json_pointer': '/text'}]
    if reverse:
        windows.reverse()
    from unittest.mock import patch
    from nullion.research_ranking import PassageIndex

    sources = []
    for invocation in ('first', 'second'):
        result = ToolResult(invocation, 'browser_read_pages', 'completed', {'text': text})
        sources.append(_PassageSource([('/text', dict(w)) for w in windows], result, None, None,
                                      2 * _passage_cost(proof), False))
    with patch('nullion.research_ranking.PassageIndex', wraps=PassageIndex) as index:
        _index_document_passages(sources, focus_terms={term})
        assert index.call_count == 1
    windows = [w for source in sources for _, w in source.windows]
    selected = [row for w in windows for row in w.get('passages', ())]
    assert [row['value'] for row in selected] == [proof] * 4
    assert len({row['evidence_ref'] for row in selected}) == 4


@settings(max_examples=10, deadline=None)
@given(budget=st.integers(min_value=0, max_value=55))
def test_insufficient_space_skips_passage_ranking(budget):
    from unittest.mock import patch
    from nullion.retained_work_context import _PassageSource, _index_document_passages

    text = 'Table des matières\nPremière activité'
    window = {'offset': 0, 'value': text, 'json_pointer': '/text'}
    result = ToolResult('id', 'browser_read_pages', 'completed', {'text': text})
    with patch('nullion.research_ranking.rank_evidence') as rank:
        source = _PassageSource([('/text', window)], result, None, None, budget, False)
        _index_document_passages([source], focus_terms='activité')
        rank.assert_not_called()
    assert window['value'] == text and 'passages' not in window
