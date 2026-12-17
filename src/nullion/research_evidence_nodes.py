"""Request-local LlamaIndex nodes for itemized publication."""


from bisect import bisect_left
from collections import Counter
from csv import DictReader, QUOTE_NONE, Error as CsvError, reader
from itertools import accumulate
from typing import NamedTuple
from urllib.parse import urlsplit

from jsonpointer import JsonPointer
from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
from llama_index.core.storage.docstore import SimpleDocumentStore
from networkx import DiGraph


class EvidenceReference(str):
    """A reference minted from a capture in this publication, serialized as its ID."""


class CapturedDestination(NamedTuple):
    url: str
    label: str
    evidence_ref: str


def publication_subject_key(destination, source, record_scope=()):
    """Identify a captured record independently of its display title."""
    if destination:
        return 'captured_destination', destination
    if record_scope[:1] == ('section',) and len(record_scope) == 4:
        return 'publisher_record', record_scope[3]
    return source, record_scope


def displayed_destinations(document):
    """Normalize rendered destination views without changing their native evidence IDs."""
    destinations = {}
    for record in document.get('linked_listing_records', ()):
        if identity := record.get('listed_url_evidence_ref'):
            label = record['text'].partition('\n')[0]
            destinations.setdefault(record['url'], CapturedDestination(record['url'], label, identity))
    for link in document.get('links', ()):
        if identity := link.get('evidence_ref'):
            destinations.setdefault(link['url'], CapturedDestination(link['url'], link.get('label', ''), identity))
    return tuple(destinations.values())


def displayed_table_lines(document, text, start=0, end=None):
    """Yield complete native lines even when projection stripped the last newline."""
    stop = len(text) if end is None else min(end, len(text))
    native = document.get('table_text', text)
    lines = text[start:stop].splitlines(keepends=True)
    if (lines and stop < len(native) and native[stop] not in '\r\n'
            and not lines[-1].endswith(('\r', '\n'))):
        lines.pop()
    return lines


def displayed_table_rows(document, text, *, include_attributes=False):
    """Index Crawl4AI's tab-separated records by the original capture offset."""
    headers = document.get('table_headers') or ()
    for index, header in enumerate(headers):
        if not isinstance(header, dict):
            continue
        columns = header.get('columns')
        # Row headers are values, not a first row of column names. Supply
        # internal keys only to the evidence index, never to list rendering.
        attributes = include_attributes and header.get('row_headers') is True and columns == []
        if attributes:
            columns = ['attribute', 'value']
        elif not columns:
            continue
        start = header.get('offset')
        if not isinstance(columns, list) or not all(isinstance(key, str) and key.strip() for key in columns):
            continue
        following = headers[index + 1] if index + 1 < len(headers) else {'offset': len(text)}
        end = following.get('offset') if isinstance(following, dict) else None
        if not isinstance(start, int) or not isinstance(end, int) or not 0 <= start < end:
            continue
        lines = displayed_table_lines(document, text, start, end)
        rows = DictReader(lines, fieldnames=columns if attributes else None, dialect='excel-tab', quoting=QUOTE_NONE)
        try:
            if rows.fieldnames != columns or len(set(columns)) != len(columns):
                continue
            starts = tuple(accumulate(map(len, lines), initial=start))
            for row in rows:
                if None not in row and None not in row.values():
                    yield starts[rows.line_num - 1], row
        except CsvError:
            continue


def table_fact_value(quote, name, *, attribute=False, row=None, label=None):
    """Select a single visible value from an already attributed CSV row."""
    try:
        cells = next(reader([quote], dialect='excel-tab', quoting=QUOTE_NONE), ())
    except CsvError:
        return ''
    if row and label and tuple(row.values()) == tuple(cells):
        # The displayed column or row key identifies the cell independently
        # of the page title. Never broaden a quote to an undisplayed cell.
        if label in row:
            return row[label]
        if len(cells) == 2 and cells[0] == label:
            return cells[1]
    if attribute and len(cells) == 2 and all(cells):
        return cells[1]
    values = [cell for cell in cells if cell and cell != name]
    return values[0] if len(values) == 1 else ''


def _table_record_scope(result, pointer, offset, value):
    if not pointer.endswith('/table_text') or offset is None or '\n' in value:
        return ()
    from nullion.request_outcomes import _pointer

    start = _pointer(result.output, pointer).rfind('\n', 0, offset) + 1
    return result.invocation_id, pointer, start


def pdf_page_ranges(document, start, stop):
    """Map PDF page boundaries to the retained slice, including blank-page gaps."""
    shift = document.get('captured_text_offset', 0)
    for number, left, right in document.get('pdf_page_spans', ()):
        if left >= stop + shift:
            break
        if right > start + shift:
            left, right = left - shift, right - shift
            text = document['text']
            lead = text[left:min(right, left + 221)].partition('\n')[0] if left >= 0 else ''
            if len(lead) > 220 or (right > len(text) and left + len(lead) == len(text)):
                lead = ''
            yield number, left, right, lead


class AssignedSources:
    """Index the plan once per outcome. A shared page never owns a whole item."""

    def __init__(self, entries):
        self.by_title = {entry['title']: entry for entry in entries}
        self.by_url = {}
        for entry in entries:
            for url in entry['urls']:
                self.by_url.setdefault(url, {})[entry['title']] = entry

    def owner(self, source, name, *, page):
        from nullion.evidence_alignment import title_span

        choices = self.by_url.get(source, {})
        if page and len(choices) != 1:
            return None
        if name in self.by_title:
            return choices.get(name)
        if page:
            return next(iter(choices.values()))
        # Only individual rows on a shared source need a name to disambiguate.
        matches = [entry for title, entry in choices.items() if title_span(title, name)]
        return matches[0] if len(matches) == 1 else None

    def owns(self, owner, source, proof, *, same_record, parent, page, reference, native, kind):
        if not owner or proof['source'] not in owner['urls']:
            return False
        if source not in owner['urls']:
            # Discovery can name a subject. Its facts must come from the
            # assigned page and refer to that subject, never the discovery row.
            return not proof['scope'] and (kind == 'source_link' or bool(
                PublicationEvidence.supporting_sentence(reference, native, owner['title'])))
        if source == proof['source']:
            if parent and proof.get('capture_parent') and parent != proof['capture_parent']:
                return False
            return same_record or (page and not proof['scope'])
        # Two explicitly grouped pages can use unrelated publisher IDs. A
        # sibling card, table row or shared directory is never a page fact.
        return (page and proof['scope'][:1] in {(), ('publisher_subject',)}
                and len(self.by_url[proof['source']]) == 1)


class CapturedRecord(NamedTuple):
    parent: str
    scope: tuple


class ListingAddress(NamedTuple):
    source: str
    target: str


class RecordLink(NamedTuple):
    record: CapturedRecord
    address: ListingAddress


class RecordOwner(NamedTuple):
    source: str
    scope: tuple
    title: dict
    parent: str | None
    destination: str | None
    scheduled: bool

    def same_document(self, metadata):
        return self.parent is not None and self.parent == metadata.get('capture_parent')

    def same_capture(self, metadata):
        return self.same_document(metadata) or bool(self.scope and self.scope == tuple(metadata['scope']))


class CapturedPage(NamedTuple):
    verified: bool = False
    declared: bool = False
    heading: bool = False
    event_ref: str | None = None
    creation_ref: str | None = None
    link_title_ref: str | None = None

    def owns_url(self, selected_title):
        """An explicit document selection identifies its URL, never its child rows."""
        return self.declared or (self.link_title_ref is not None and self.link_title_ref == selected_title)

    @property
    def identified(self):
        return self.verified or self.declared


def _listing_instants(group):
    from datetime import datetime
    from nullion.research_dates import listing_start

    return tuple(datetime.combine(day, listing_start(clock)) for day, clock in group)


def _listed_schedule(group):
    return f"{group[0][0]} · " + ", ".join(clock for _, clock in group) if group else None


class PublicationEvidence:
    def __init__(self):
        from functools import lru_cache
        from nullion.evidence_alignment import match_displayed_quote

        # Only immutable text alignments are reusable. Admission and record
        # ownership still belong to this publication, never to a global cache.
        self._align = lru_cache(maxsize=256)(match_displayed_quote)
        self.store = SimpleDocumentStore()
        self._sources = {}
        self._source_by_id = {}
        self._admitted = None
        self.account_references: dict[str, str] = {}
        self.opened_refs = ()
        self._navigation = None
        self._table_rows = {}
        self._native_rows = {}
        self._unique_keys = {}
        self._document_titles = {}
        self._document_urls = {}
        self._relations = DiGraph()
        self._schedules = {}
        self._listing_offsets = {}
        self._listing_lines = {}
        self._linked_times = {}
        self._product_ids = {}
        self._detail_ids = {}
        self._displayed_headings = {}

    def product_match(self, parent, other):
        """Compare product IDs only. A missing identifier supplies no decision."""
        left = self._product_ids.get(parent, {})
        right = self._product_ids.get(other, {})
        if not left or not right:
            return None
        if 'GTIN' in left and 'GTIN' in right:
            return left['GTIN'] == right['GTIN']
        # A seller SKU is local. Across stores require corroborating model
        # evidence before equating a catalog number with a model or MPN.
        if 'SKU' in left and 'SKU' in right and left['SKU'][0] != right['SKU'][0]:
            from nullion.evidence_alignment import model_identifiers

            if any(a['SKU'][1] == b[key][1] for a, b in ((left, right), (right, left))
                   for key in ('Model', 'MPN') if key in b):
                def codes(owner):
                    return set().union(*(model_identifiers(n.text) for n in
                                         self.store.get_nodes(list(self._visible_titles(owner)))))
                return bool(codes(parent) & codes(other))
            return False
        shared = left.keys() & right.keys()
        return all(left[key] == right[key] for key in shared) if shared else None

    def capture(self, result, identity, pointer, value, receipt, offset):
        from nullion.request_outcomes import (
            _browser_evidence_page, _pointer, eligible_public_source_receipt, reused_browser_reference,
        )
        from nullion.plugins.browser_plugin.browser_policy import get_default_policy
        from nullion.search_coverage import observed_source_urls, public_source_url

        if (not eligible_public_source_receipt(result) or reused_browser_reference(result, pointer)
                or not isinstance(value, str)):
            return None
        if result.invocation_id not in self._sources:
            self._sources[result.invocation_id] = frozenset(
                url for url in observed_source_urls(result.output, tool_name=result.tool_name)
                if public_source_url(url) and get_default_policy().is_allowed(url))
        sources = self._sources[result.invocation_id]
        page = _browser_evidence_page(result, pointer)
        if page:
            source = page[1]
        elif len(sources) == 1 and result.output.get('result_kind') != 'browser_page_collection':
            source, = sources
        else:
            return None
        if source not in sources:
            return None
        parts = JsonPointer(pointer).get_parts()
        scope = ()
        listed_url = None
        candidate_destination = None
        publisher_collection = False
        supporting_page = False
        independent_record = False
        link_label = None
        if parts[:1] == ['documents']:
            document = _pointer(result.output, JsonPointer.from_parts(parts[:2]).path)
            from nullion.plugins.browser_plugin.page_metadata import EVENT_DATE_LABEL

            independent_record = bool(document.get('structured_event_records') or any(
                isinstance(field, dict) and field.get('label') == EVENT_DATE_LABEL
                for field in document.get('structured_metadata') or ()))
            publisher_collection = document.get('publisher_collection') is True
            supporting_page = document.get('publisher_article') is True or publisher_collection
            if parts[2:] == ['table_text'] and offset is not None:
                # Index the receipt once, independently of whether the writer
                # saw the full table or only a row. Bind only complete lines
                # contained in this displayed node to its citation ID.
                table = result.invocation_id, pointer
                if table not in self._native_rows:
                    self._native_rows[table] = dict(displayed_table_rows(
                        document, document['table_text'], include_attributes=True))
                rows = self._native_rows[table]
                start = offset
                for line in value.splitlines(keepends=True):
                    row = rows.get(start)
                    if row and line.rstrip('\r\n') == '\t'.join(row.values()):
                        self._table_rows.setdefault((*table, start), []).append((identity, row))
                    start += len(line)
            if subject := document.get('captured_subject_id'):
                scope = ('publisher_subject', subject)
            record_type = {'section_records': 'section', 'structured_event_records': 'event',
                           'links': 'linked_listing'}.get(parts[2] if len(parts) > 3 else None)
            if record_type:
                record_pointer = JsonPointer.from_parts(parts[:4]).path
                record = _pointer(result.output, record_pointer)
                scope = (record_type, result.invocation_id,
                         JsonPointer.from_parts([*parts[:4], 'text']).path
                         if record_type == 'linked_listing' else record_pointer)
                listed_url = record.get('url')
                if (record_type == 'section' and not listed_url and not record.get('detail_truncated') and
                        all(isinstance(record.get(key), str) and record[key] for key in ('title', 'detail'))):
                    # Preserve the receipt pointer for proof resolution. Only an
                    # identical record on the same publisher can share identity.
                    scope += (TextNode(text=record['detail'], metadata={
                        'publisher': urlsplit(source).netloc, 'title': record['title'],
                        'subject': document.get('captured_subject_id'),
                    }).hash,)
                if record_type == 'linked_listing' and not record.get('listing_model_item'):
                    link_label = record.get('text')
                if record.get('listing_content_link') is True or record_type == 'section':
                    candidate_destination = listed_url
            else:
                scope = _table_record_scope(result, pointer, offset, value) or scope
        elif parts[:2] == ['snapshot', 'elements']:
            scope = ('control', result.invocation_id, JsonPointer.from_parts(parts[:3]).path)
        elif parts[:1] == ['items']:
            scope = ('listing_item', result.invocation_id, JsonPointer.from_parts(parts[:2]).path)
            card = _pointer(result.output, scope[2])
            listed_url = card.get('url')
            candidate_destination = listed_url
        listing_title = False
        if not public_source_url(candidate_destination) or not get_default_policy().is_allowed(candidate_destination):
            candidate_destination = None
        elif (offset is None or (offset == 0 and scope[:1] == ('linked_listing',)
                                 and value == record.get('text'))) and (
                parts[:1] == ['items'] and parts[2:] == ['title']
                or parts[:1] == ['documents'] and len(parts) == 5
                and (parts[2], parts[4]) in {('links', 'text'), ('section_records', 'title')}):
            # Index the exact row's own destination across all capture formats.
            listing_title = True
        relationships = {NodeRelationship.SOURCE: RelatedNodeInfo(node_id=result.invocation_id)}
        page_lead = False
        # A selector read owns a single document at the root. Its original
        # JSON pointers stay intact in the same LlamaIndex parent index.
        from nullion.source_context_projection import rendered_document

        root = rendered_document(result.output)
        if root is not None and result.tool_name == 'browser_extract_text':
            document = root
            parent = f'{result.invocation_id}:'
            relationships[NodeRelationship.PARENT] = RelatedNodeInfo(
                node_id=parent, metadata={'document_id': parent})
        detail = parts[:1] == ['details'] and len(parts) >= 3
        if parts[:1] in (['documents'], ['details']) and len(parts) >= 3:
            # A detail selector has its own parent, even when several
            # selectors on the same page arrive in a single batch.
            document_id = parent = f'{result.invocation_id}:{JsonPointer.from_parts(parts[:2]).path}'
            if detail:
                document = JsonPointer.from_parts(parts[:2]).resolve(result.output)
                if document.get('ok') is False or document.get('source_page_url') != source:
                    return None
            if document_id not in self._product_ids:
                # GTIN is global. Seller identifiers are local to the publisher.
                issuer = urlsplit(source).hostname
                self._product_ids[document_id] = {
                    f['label']: (f['value'] if f['label'] == 'GTIN' else (issuer, f['value']))
                    for f in document.get('structured_metadata') or ()
                    if isinstance(f, dict) and f.get('label') in ('GTIN', 'SKU', 'MPN', 'Model')
                    and isinstance(f.get('value'), str) and f['value']
                }
            if parts[2:] == ['text'] and offset is not None and document.get('pdf_page_spans'):
                for number, left, right, lead in pdf_page_ranges(document, offset, offset + len(value)):
                    if left <= offset and offset + len(value) <= right:
                        parent += f'#page={number}'
                        page_lead = offset == left and value == lead
                        break
            relationships[NodeRelationship.PARENT] = RelatedNodeInfo(
                node_id=parent, metadata={'document_id': document_id})
        node = TextNode(id_=identity, text=value, start_char_idx=offset,
            end_char_idx=offset + len(value) if offset is not None else None,
            relationships=relationships,
            metadata={'source': source, 'scope': scope, 'receipt': receipt, 'capture_field': pointer,
                      'candidate_destination': candidate_destination,
                      'supporting_page': supporting_page, 'link_label': link_label,
                      'publisher_collection': publisher_collection,
                      'independent_record': independent_record,
                      'listed_url': listed_url if public_source_url(listed_url)
                      and get_default_policy().is_allowed(listed_url) else None})
        if detail:
            node.metadata['detail_capture'] = True
            node.metadata['detail_root'] = (document.get('record_scope') == 'selected_root'
                                            and not document.get('selector'))
            if not node.metadata['detail_root']:
                # The same captured card may appear in another batch position.
                # Index its exact contents once, keeping the invocation for citations.
                if parent not in self._detail_ids:
                    import json
                    self._detail_ids[parent] = TextNode(
                        text=json.dumps(document, sort_keys=True, ensure_ascii=False)).hash
                scope = ('detail', self._detail_ids[parent])
                node.metadata['scope'] = scope
        if parts[:1] == ['documents'] and document.get('atomic_text_capture'):
            node.metadata['atomic_text_capture'] = True
        if scope[:1] == ('section',) and not independent_record and parts[-1] in ('title', 'detail'):
            from nullion.evidence_alignment import same_publisher

            # A linked label repeated verbatim as its detail is one displayed
            # value on the parent. Never inherit content from its destination.
            label_only = (candidate_destination and record.get('title') == record.get('detail')
                          and same_publisher(source, candidate_destination))
            # An unlinked list row needs an unambiguous named parent. Only
            # explicit page sections may be inherited across captures.
            intact = document.get('atomic_text_capture') is True and not record.get('detail_truncated')
            unlinked = listed_url in (None, source) and parts[-1] == 'detail'
            node.metadata['page_detail'] = bool(intact and not supporting_page and (unlinked or label_only))
            atomic = intact and unlinked and record.get('page_section') is True
            node.metadata['detail_attribute'] = atomic and not supporting_page
            node.metadata['article_section'] = (atomic and document.get('publisher_article') is True
                                                and not document.get('publisher_collection'))
            if node.metadata['detail_attribute'] and subject:
                node.metadata['parent_subject'] = ('publisher_subject', subject)
        if (parts[:1] == ['documents'] and parts[2:] == ['table_text'] and not supporting_page and not independent_record
                and document.get('atomic_text_capture') and len(value.splitlines()) == 1
                and offset is not None and (offset == 0 or document['table_text'][offset - 1] == '\n')
                and document['table_text'][offset + len(value):offset + len(value) + 1] in ('', '\n')
                and (headers := document.get('table_headers')) and len(headers) == 1
                and isinstance(headers[0], dict) and headers[0].get('row_headers') is True and not headers[0].get('columns')):
            # Crawl4AI distinguishes a single subject's key/value attributes
            # (<th scope="row"> + one cell) from comparison records.
            node.metadata.update(page_detail=True, attribute_row=True)
            if subject:
                node.metadata.update(scope=('publisher_subject', subject), subject_attribute=True)
        metadata_value = len(parts) == 5 and parts[2] == 'structured_metadata' and parts[4] == 'value'
        if metadata_value and parts[0] == 'documents':
            from nullion.plugins.browser_plugin.page_metadata import CREATION_DATE_LABEL, PUBLICATION_DATE_LABEL

            label = _pointer(document, JsonPointer.from_parts(parts[2:4]).path).get('label')
            if label in (CREATION_DATE_LABEL, PUBLICATION_DATE_LABEL):
                node.metadata['date_property'] = 'dateCreated' if label == CREATION_DATE_LABEL else 'datePublished'
        node.metadata['supports_explanation'] = metadata_value or pointer.endswith(('/text', '/observed_text', '/detail'))
        relative = parts if root is not None else parts[2:]
        url_field = 'source_page_url' if detail else 'page_url' if root is not None else 'url'
        if node.parent_node and relative == [url_field] and offset is None and value == source:
            self._document_urls[node.parent_node.node_id] = identity
            # Extruct's Open Graph site name identifies a publisher, never
            # a specific product, article or location within the site.
            url = urlsplit(source)
            if document.get('atomic_text_capture') and not url.query and not url.fragment:
                node.metadata['publisher_site_name'] = document.get('publisher_site_name') or ''
        if page_lead:
            self._document_titles.setdefault(node.parent_node.node_id, {})[identity] = 'pdf_page_lead'
        elif (node.parent_node and offset is None and scope[:1] == ('publisher_subject',) and metadata_value
                and _pointer(document, JsonPointer.from_parts(parts[2:4]).path).get('label') == 'Name'):
            # PyLD's name for the page subject shares the heading's LlamaIndex parent.
            self._document_titles.setdefault(node.parent_node.node_id, {})[identity] = 'subject_name'
        elif node.parent_node and offset is None and len(relative) == 1:
            from nullion.source_context_projection import native_document_title_field, native_unique_primary_heading

            if (relative[0] == native_document_title_field(document)
                    or relative[0] == 'primary_heading' and value == native_unique_primary_heading(document)):
                self._document_titles.setdefault(node.parent_node.node_id, {})[identity] = relative[0]
        if node.parent_node and offset is None and (
                scope[:1] == ('section',) and parts[-1] == 'title'
                or identity in self._document_titles.get(node.parent_node.node_id, {}) and not page_lead):
            from nullion.evidence_alignment import title_key

            key = node.parent_node.node_id, title_key(value)
            self._displayed_headings.setdefault(key, set()).add(identity)
        if scope[:1] == ('listing_item',):
            # A native /items entry has no document node. Its receipt and
            # array position identify the record even when titles repeat.
            parent = f'{result.invocation_id}:{scope[2]}'
            node.relationships[NodeRelationship.PARENT] = RelatedNodeInfo(
                node_id=parent, metadata={'document_id': parent})
        # A LlamaIndex document can contain many records. Connect their
        # fields by exact parent and native scope, never by name or URL.
        if node.parent_node and scope:
            owner = CapturedRecord(node.parent_node.node_id, scope)
            self._relations.add_edge(owner, identity)
            if candidate_destination:
                address = ListingAddress(source, candidate_destination)
                if listing_title:
                    compact = card.get('compact_text') if parts[0] == 'items' else None
                    self._relations.add_edge(('titles',), address)
                    self._relations.add_edge(address, identity, compact=compact)
                if scope[:1] == ('linked_listing',) and len(parts) == 5:
                    if parts[-1] == 'text':
                        self._relations.add_edge(('cards', owner.parent), identity)
                    elif parts[-1] == 'url' and offset is None and value == candidate_destination:
                        self._relations[owner][identity]['link'] = RecordLink(owner, address)
        self._source_by_id[identity] = source
        self.store.add_documents([node], store_text=True)
        return EvidenceReference(identity)

    @staticmethod
    def record_span(scope, invocation, pointer, native):
        """Locate the complete selected record once in its own captured body."""
        from nullion.evidence_alignment import displayed_quote_span
        from nullion.request_outcomes import _pointer

        parts = JsonPointer(pointer).get_parts()
        if (scope[1] != invocation or parts[2:] not in (['text'], ['observed_text'])
                or parts[:2] != JsonPointer(scope[2]).get_parts()[:2]):
            return None
        output = native[invocation].output
        body = _pointer(output, pointer)
        if scope[0] == 'linked_listing':
            card = _pointer(output, scope[2].rsplit('/', 1)[0])
            from nullion.source_context_projection import native_listing_span

            if span := native_listing_span(card, parts[-1]):
                return span
            detail = card['text']
        elif scope[0] == 'section':
            row = _pointer(output, scope[2])
            detail = None if row.get('detail_truncated') else row.get('detail')
        else:
            return None
        return displayed_quote_span(body, detail, prose=True) if detail else None

    def shared_listing_record(self, left, right, destination, native, *, scheduled=False):
        """Match a single captured link, never two showings sharing an href."""
        def card(scope):
            path = JsonPointer(scope[2]).get_parts()
            parent = (scope[1], *path[:2])
            document = JsonPointer.from_parts(path[:2]).resolve(native[scope[1]].output)
            choices = {i for i, link in enumerate(document.get('links') or ())
                       if isinstance(link, dict) and link.get('url') == destination}
            if path[2] == 'links':
                indices = {int(path[3])} & choices
            else:
                section = JsonPointer.from_parts(path[2:4]).resolve(document)
                connected = section.get('listing_link_indices')
                indices = {i for i in connected if type(i) is int and i in choices} if connected else choices
            return parent, indices, len(choices), document

        a, b = card(left), card(right)
        if a[0] == b[0]:
            return len(a[1]) == 1 and a[1] == b[1]
        if not all(len(indices) == total == 1 for _, indices, total, _ in (a, b)):
            return False

        # Different calendars can reuse one ticket URL. The captured day
        # and clock, when present, are part of the identity on both pages.
        def occurrence(record):
            _, indices, _, document = record
            link = document['links'][next(iter(indices))]
            return _listing_instants(self.listing_times(document, link.get('text'), link=link))

        first, second = occurrence(a), occurrence(b)
        return first == second and (not scheduled or bool(first))

    def record_contains(self, scope, reference, native):
        span = self.record_span(scope, reference['invocation_id'], reference['json_pointer'], native)
        start = reference.get('offset')
        return bool(span and start is not None and span[0] <= start and start + len(reference['value']) <= span[1])

    def _visible_titles(self, parent):
        """Only titles shown to this writer, grouped by LlamaIndex parent."""
        titles = self._document_titles.get(parent, {})
        if self._admitted is None:
            return titles
        return {key: role for key, role in titles.items() if key in self._admitted}

    def _named_owners(self, titles, subjects):
        from nullion.evidence_alignment import requested_names

        return {name for node in self.store.get_nodes(list(titles))
                for name in requested_names(subjects, node.text)}

    def citation_issue(self, owner, metadata, claim, subjects, subject, *, product_match,
                       selected_parents, reference, native):
        """Resolve a writer citation against the displayed capture, once."""
        from nullion.evidence_alignment import model_identifiers, requested_names, same_publisher, title_span

        parent = metadata['capture_parent']
        titles = self._visible_titles(parent)
        title = claim.get('source_title_ref')
        source, scope, item_parent = owner.source, owner.scope, owner.parent
        same_record = owner.same_capture(metadata)
        if same_record and scope[:1] == ('shared_title',):
            # Shared names do not select a row. A statement about the page
            # itself can cite its displayed header independently of any row.
            page = self._document(reference, native) or {}
            header = page.get('document_title') or ''
            statement = claim.get('statement') or ''
            prefix = reference['value'][:max(0, scope[2] - reference.get('offset', 0))]
            if not (isinstance(header, str) and header and statement and reference['json_pointer'] == scope[1]
                    and any(header.startswith(line) and title_span(line, statement) and title_span(line, header)
                            for line in map(str.strip, prefix.splitlines()) if line)):
                return 'different_record'
        if metadata.get('detail_capture') and parent != item_parent:
            # A selector can identify one card inside a directory. Outside
            # that record use a full-page capture or an exact title owner.
            if not metadata.get('detail_root') and not same_record:
                if not any(title_span(subject, node.text) for node in self.store.get_nodes(list(titles))):
                    return 'different_detail_owner'
            if titles and (codes := model_identifiers(subject)):
                models = set().union(*(model_identifiers(n.text) for n in self.store.get_nodes(list(titles))))
                if models and codes.isdisjoint(models):
                    return 'different_model'
        if subjects:
            # A writer can cite the item's heading alongside a passage from
            # another page. The passage's actual parent owns its attribution.
            owners = self._named_owners(titles, subjects)
            if title and title not in titles and not (
                    title in self._visible_titles(item_parent) and owners == {subject}):
                return 'title_parent_mismatch'
            if metadata.get('page_detail'):
                if owners != {subject} and (owners or not metadata.get('detail_attribute') or not titles
                                           or parent in selected_parents):
                    return 'ambiguous_detail_owner'
                return self._detail_conflict(metadata, subjects, subject, reference, native)
            if same_record or product_match:
                return None
            if owners and subject not in owners:
                return 'different_subject'
            node = self.store.get_node(metadata['capture_id'])
            mentions = requested_names(subjects, node.text)
            if mentions and subject not in mentions:
                return 'different_subject'
            if metadata['capture_field'].endswith('/table_text') and not title and owners != {subject}:
                return 'ambiguous_table_owner'
            if parent in selected_parents and owners != {subject}:
                return 'other_selected_item'
            return None
        if product_match or source == metadata['source'] or same_record:
            return None
        if metadata.get('subject_attribute') or parent in selected_parents:
            return 'other_selected_item'
        if metadata['supporting_page'] or not same_publisher(source, metadata['source']):
            return None
        # Shared manuals must not transfer specifications between variants.
        codes = model_identifiers(subject)
        if codes and scope[:1] in {('section',), ('sentence',)}:
            node, *headings = self.store.get_nodes([metadata['capture_id'], *titles])
            models = set().union(*(model_identifiers(h.text) for h in headings))
            mentioned = models & model_identifiers(node.text)
            if codes <= models and codes == model_identifiers(claim['statement']) and (not mentioned or codes == mentioned):
                return None
            return 'different_model'
        # A bare passage on another record from this publisher needs an
        # attributable parent. Use the displayed headings, never a title hint.
        if not scope and not metadata['scope'] and titles and (self._product_ids.get(parent) or not metadata.get('atomic_text_capture')):
            if not any(title_span(subject, n.text) for n in self.store.get_nodes(list(titles))):
                return 'unattributed_page'
        if not titles and (metadata.get('page_detail') or self._product_ids.get(parent)):
            return 'unattributed_page'
        return None

    def displayed_subject(self, metadata, source, name, *, publisher_link=False, cited_parent=False):
        """Resolve a publisher destination for a listed subject."""
        from nullion.evidence_alignment import publisher_domain_matches, publisher_identifier, title_key, title_span

        if (metadata['supporting_page'] or metadata['independent_record']
                or metadata['scope'][:1] not in {(), ('publisher_subject',)}):
            return False
        parent = metadata.get('capture_parent')
        titles = self._visible_titles(parent)
        for key, role in titles.items():
            if role != 'subject_name':
                continue
            heading = self.store.get_node(key).text
            if title_key(name) == title_key(heading):
                return True
            if self._product_ids.get(parent) and publisher_identifier(name, source, metadata['source'], heading):
                return True
        # Open Graph identifies a publisher, never a product or a specific branch.
        if (not publisher_link or 'publisher_site_name' not in metadata or self._product_ids.get(parent)
                or self._document_urls.get(parent) not in self.opened_refs):
            return False
        site = metadata['publisher_site_name']
        if site:
            if urlsplit(metadata['source']).path in ('', '/'):
                return title_key(name) == title_key(site) or bool(cited_parent and title_span(site, name))
            if title_key(name) != title_key(site):
                return False
        elif not publisher_domain_matches(metadata['source'], name):
            return False
        return any(title_span(name, self.store.get_node(key).text) for key in titles)

    @staticmethod
    def _document(ref, native):
        from nullion.request_outcomes import _pointer

        parts = JsonPointer(ref['json_pointer']).get_parts()
        if parts[:1] == ['documents'] and len(parts) >= 3:
            return _pointer(native[ref['invocation_id']].output, JsonPointer.from_parts(parts[:2]).path)
        from nullion.source_context_projection import rendered_document

        return rendered_document(native[ref['invocation_id']].output)

    def listed_schedule(self, document, title, **selection):
        return _listed_schedule(self.listing_times(document, title, **selection))

    def _indexed_lines(self, body):
        from nullion.research_dates import listing_line_index

        if body not in self._listing_lines:
            self._listing_lines[body] = listing_line_index(body)
        return self._listing_lines[body]

    def _linked_schedule_index(self, document):
        """Keep each link's captured role beside its group for this publication."""
        from nullion.research_dates import linked_listing_times, selected_calendar_day

        links, body = document['links'], document['text']
        identity = id(links), body, document.get('url')
        if identity not in self._linked_times:
            groups, slots = linked_listing_times(links, self._indexed_lines(body), document.get('url', ''))
            self._linked_times[identity] = links, groups, slots, selected_calendar_day(document.get("url"), links)
        return self._linked_times[identity]

    def schedule_link_ids(self, document):
        return self._linked_schedule_index(document)[2] if document.get('links') else ()

    def listing_times(self, document, title, *, link=None, span=None, section=None, destination=None):
        """Bind the clock and its calendar heading to the exact row in one capture."""
        from nullion.research_dates import listing_schedules

        if not document or not document.get('atomic_text_capture') or not isinstance(document.get('text'), str):
            return ()
        # A section owns its selected links. An opened detail owns no
        # particular showing, even if only one survived projection.
        links = document.get('links', ())
        if section is not None and (indices := section.get('listing_link_indices')):
            related = [links[i] for i in indices if type(i) is int and 0 <= i < len(links)
                       and links[i].get('url') == section.get('url') and links[i].get('text') == title]
            if len(related) != len(indices):
                return ()
        elif destination:
            # Even an undisplayed second showing can make the shared
            # destination ambiguous. A renamed label cannot resolve it.
            related = [row for row in links if row.get('url') == destination and
                       (row.get('text') == title or row.get('listing_content_link') is True)]
        else:
            related = ()
        if related:
            schedules = {self.listing_times(document, row['text'], link=row) if row.get('text') else ()
                         for row in related}
            return next(iter(schedules)) if len(schedules) == 1 else ()
        from nullion.source_context_projection import native_listing_span

        if link is not None:
            span = native_listing_span(link)
        previous_end = 0
        if span:
            # Capture lists are immutable for the lifetime of this publication.
            # Hold the list with the index so another capture cannot reuse its id.
            if id(links) not in self._listing_offsets:
                spans = sorted(filter(None, map(native_listing_span, links)))
                starts = tuple(start for start, _ in spans)
                ends = tuple(accumulate((end for _, end in spans), max))
                self._listing_offsets[id(links)] = links, starts, ends
            _, starts, ends = self._listing_offsets[id(links)]
            if prior := bisect_left(starts, span[0]):
                previous_end = ends[prior - 1]
        groups, calendar = {}, None
        if links:
            _, groups, _, calendar = self._linked_schedule_index(document)
        if calendar and section and section.get('detail') and not section.get('detail_truncated'):
            # Crawl4AI has already scoped the section. Its clocks belong to
            # this row even when individual ticket links carry opaque IDs.
            detail = title + '\n' + section['detail']
            return listing_schedules(detail, title, (0, len(detail)), calendar_day=calendar)
        key = (document['text'], title, tuple(span) if span else None, previous_end, calendar)
        body = document['text']
        line_index = self._indexed_lines(body)
        if links and section is None:
            # The cached link list holds the exact captured rows alive. Distinct
            # occurrences may share both a title and a destination.
            key_in_capture = id(link) if link is not None and id(link) in groups else title
            if key_in_capture in groups:
                group = groups[key_in_capture]
                if span and group:
                    from nullion.research_dates import listing_start, research_source_day

                    lines = body[slice(*span)].splitlines()
                    if any(day != group[0][0] for line in lines if (day := research_source_day(line.strip()))):
                        return ()
                    owned = {listing_start(line) for line in lines}
                    if not all(listing_start(clock) in owned for _, clock in group):
                        return ()
                return group
        if key not in self._schedules:
            self._schedules[key] = listing_schedules(*key[:-1], line_index=line_index, calendar_day=calendar)
        return self._schedules[key]

    def structured_date(self, page, source, native, definition, *, cited):
        """Select a displayed node of the requested type on the owning page."""
        from nullion.research_dates import research_source_timestamp, research_source_day

        window = definition.get('date_window') or {}
        schedule = window.get('match') == 'schedule'
        ref = page.event_ref if schedule else page.creation_ref if definition.get('date_property') == 'dateCreated' else None
        if not ref:
            return None
        node = self.read({'evidence_ref': ref}, native)
        if not node or node[1]['source'] != source:
            return None
        raw = node[0]['value']
        if schedule:
            # Without a comparison zone prefer the cited local interval.
            if not window.get('timezone') and cited:
                return None
            stamp = research_source_timestamp(raw)
            if stamp:
                return raw if not stamp.tzinfo or window.get('timezone') else None
            if window.get('start_time'):
                return None
        return raw if research_source_day(raw) else None

    def schedule_month(self, reference, native):
        """Use the nearest captured month heading even outside the quoted excerpt."""
        from nullion.research_dates import parse_research_date

        page = self._document(reference, native)
        if not page:
            return None
        parts = JsonPointer(reference['json_pointer']).get_parts()
        before = ()
        if parts[2:] in (['text'], ['observed_text']) and parts[0] == 'documents' and 'offset' in reference:
            before = (page.get(parts[-1]) or '')[:reference['offset']].splitlines()
        for line in (*reversed(before), page.get('primary_heading'), page.get('document_title')):
            if line and len(line) <= 128 and (month := parse_research_date(line.strip(), period='month')):
                return month
        return None

    def _shared_title(self, page, text, title):
        from nullion.research_dates import shared_row_day

        links = [link for link in ((page or {}).get('links') or ()) if link.get('text') == title]
        targets = {link.get('url') for link in links}
        if len(targets) != 1 or not all(targets) or not page.get('atomic_text_capture'):
            return None, None
        rows = {link.get('table_row') for link in links}
        if len(self._indexed_lines(text)[2].get(title, ())) != len(links) or len(links) < 2:
            return None, None
        day = shared_row_day(page['links'], rows) if len(links) == len(rows) and all(rows) else None
        return next(iter(targets)), day

    def calendar_source(self, destination, day, native):
        """Match a displayed calendar row to the same item URL and a populated date column."""
        from nullion.evidence_alignment import displayed_quote_span
        from nullion.research_dates import calendar_column_day, _clock_time

        if not destination:
            return None
        for invocation, pointer in self._native_rows:
            page = self._document({'invocation_id': invocation, 'json_pointer': pointer}, native)
            if not page or len(page.get('table_headers') or ()) != 1 or not page.get('atomic_text_capture'):
                continue
            header = page['table_headers'][0]
            columns = header.get('columns')
            if not columns or header.get('offset') != 0 or not page.get('url'):
                continue
            links = page.get('links') or ()
            rows = {link.get('table_row') for link in links if link.get('table_cell') == '0'
                    and link.get('url') == destination}
            if len(rows) != 1 or None in rows:
                continue
            # Browser row IDs group anchors, not physical lines. Match the
            # unique first cell before consulting a clock in that same row.
            row = [link for link in links if link.get('table_row') in rows]
            heads = [link for link in row if link.get('table_cell') == '0']
            if {link.get('url') for link in heads} != {destination}:
                continue
            body = page.get('text') or ''
            labels = {link['text'].strip() for link in heads if link.get('text')}

            def identifies(cell):
                if cell in labels:
                    return True
                # A flattened cell may include metadata. Check its original
                # line boundary so a shorter label cannot select a sequel.
                if any(cell.startswith(label + ' ') for label in labels):
                    span = displayed_quote_span(body, cell, prose=True)
                    return span and body[slice(*span)].splitlines()[0].strip() in labels
                return False

            matches = [offset for offset, cells in self._native_rows[invocation, pointer].items()
                       if identifies(cells[columns[0]])]
            if len(matches) != 1:
                continue
            key = invocation, pointer, matches[0]
            cells = self.table_row(key)
            for pos, label in enumerate(columns[1:], 1):
                if not cells.get(label) or calendar_column_day(columns[0], label) != day:
                    continue
                for link in row:
                    if link.get('table_cell') == str(pos) and (text := link.get('text')):
                        if ' '.join(text.split()) in cells[label] and _clock_time(text.partition('\n')[0]):
                            ref = next(ref for ref, _ in self._table_rows[key]
                                       if self._admitted is None or ref in self._admitted)
                            proof = self.read({'evidence_ref': ref}, native)
                            if proof:
                                return page['url'], proof[0]
        return None

    def listing_day(self, reference, source, native, *, request_day=None):
        from nullion.research_dates import listing_calendar_day, relative_calendar_day, research_source_day

        parts = JsonPointer(reference['json_pointer']).get_parts()
        page = self._document(reference, native)
        if not page or page.get('url') != source or not page.get('atomic_text_capture'):
            return None
        if len(parts) == 5 and parts[2::2] == ['links', 'text']:
            link = JsonPointer.from_parts(parts[:4]).resolve(native[reference['invocation_id']].output)
            label = link.get('selected_tab')
            if isinstance(label, str) and label:
                return research_source_day(label) or relative_calendar_day(label, request_day)
            return None
        if parts[2:] not in (['text'], ['observed_text']) or 'offset' not in reference:
            return None
        body = page.get(parts[-1])
        if isinstance(body, str):
            return listing_calendar_day(self._indexed_lines(body), reference['offset'], reference['value'])
        return None

    def item_schedules(self, reference, source, native, *, scope=(), detail=False):
        """A detail can inherit one unambiguous group of occurrences from its displayed incoming cards."""
        def schedule(page, anchor, title):
            parts = JsonPointer(anchor['json_pointer']).get_parts()
            if len(parts) == 5 and (parts[2], parts[4]) in {
                    ('links', 'text'), ('section_records', 'title')}:
                row = JsonPointer.from_parts(parts[:4]).resolve(native[anchor['invocation_id']].output)
                if parts[2] == 'section_records':
                    return self.listing_times(page, title, section=row)
                return self.listing_times(page, title, link=row)
            span = None
            if parts[2:] in (['text'], ['observed_text']) and 'offset' in anchor:
                # Offsets belong only to the representation used by the quote.
                if parts[-1] != 'text':
                    page = {**page, 'text': page.get(parts[-1])}
                # A resolved body quote can own the same card as its link.
                # Never expand to a neighbouring record or to a whole page.
                span = anchor['offset'], anchor['offset'] + len(title)
                if scope[:1] in (('linked_listing',), ('section',)):
                    owned = self.record_span(scope, anchor['invocation_id'], anchor['json_pointer'], native)
                    if owned:
                        if not (owned[0] <= span[0] and span[1] <= owned[1]):
                            return None
                        span = owned
            return self.listing_times(page, title, span=span)

        def occurrences():
            page = self._document(reference, native)
            if page and page.get('url') == source:
                yield source, schedule(page, reference, reference['value'])
            if not detail:
                return
            for node, (origin, label, target, _) in self._landed_titles(native, destination=source):
                row = self._document({'invocation_id': node.ref_doc_id,
                                      'json_pointer': node.metadata['capture_field']}, native)
                if row and row.get('url') == origin:
                    yield origin, self.listing_times(row, label, destination=target)

        # Multiple editions of an event can share a URL. Never choose a date
        # merely because it falls in the requested window.
        groups = {}
        for url, group in occurrences():
            if group:
                groups.setdefault(_listing_instants(group), (url, _listed_schedule(group)))
        if len(groups) == 1:
            return next(iter(groups.items()))
        return None

    def linked_article_title(self, metadata, name, reference, native):
        from nullion.evidence_alignment import matches_page_title, title_key

        if not (metadata.get('supporting_page') and metadata.get('opened_document_url')
                and not metadata.get('publisher_collection')):
            return False
        titles = [self.store.get_node(key).text for key in self._visible_titles(metadata.get('capture_parent'))]
        if any(matches_page_title(name, title) for title in titles):
            return True
        # A linked page can prefix the title with its collection. Require the
        # exact name independently on the same page, never just a substring.
        page = self._document(reference, native)
        key = title_key(name)
        return bool(page and page.get('atomic_text_capture') and not page.get('primary_heading')
                    and any(title_key(title).endswith(':' + key) for title in titles)
                    and any(title_key(line) == key for line in (page.get('text') or '').splitlines()))

    @staticmethod
    def section_owners(section, subjects):
        from nullion.evidence_alignment import requested_names

        return requested_names(subjects, ' '.join(section.get(k) or '' for k in ('title', 'detail')))

    def owns_detail(self, metadata, subjects, subject, title_id, reference, native):
        """Bind displayed facts and destinations to a single captured detail page."""
        from nullion.evidence_alignment import matches_page_title

        if metadata['supporting_page'] or metadata['independent_record']:
            return False
        if metadata['listed_url'] and not (metadata.get('page_detail') and title_id and subjects):
            return False
        parent = metadata.get('capture_parent')
        titles = self._visible_titles(parent)
        if not titles or title_id is not None and title_id not in titles:
            return False
        if subjects:
            if self._named_owners(titles, subjects) != {subject}:
                return False
        elif not title_id:
            return False
        elif not matches_page_title(subject, heading := self.store.get_node(title_id).text):
            # A destination can use a short heading and print its full title in
            # the body. Require both on the same visible page, only for its URL.
            from nullion.evidence_alignment import title_span

            if (not metadata.get('opened_document_url') or self._product_ids.get(parent)
                    or not (span := title_span(heading, subject)) or span[0] != 0
                    or subject[span[1]:].lstrip()[:1] not in {':', '：'}):
                return False
            # The displayed excerpt selects its native page field. A chunk boundary
            # must not cut the full name in half when corroborating that page's URL.
            doc = self.store.get_ref_doc_info(reference['invocation_id'])
            page = self._document(reference, native)
            if not doc or not page or not page.get('atomic_text_capture'):
                return False
            nodes = self.store.get_nodes([key for key in doc.node_ids
                                          if self._admitted is None or key in self._admitted])
            fields = {JsonPointer(node.metadata['capture_field']).get_parts()[-1] for node in nodes
                      if node.parent_node and node.parent_node.node_id == parent and not node.metadata['scope']
                      and node.metadata['capture_field'].endswith(('/text', '/observed_text'))}
            if not any(title_span(subject, page.get(field), identifier=True) for field in fields):
                return False
        if metadata.get('page_detail'):
            return self._detail_conflict(metadata, subjects, subject, reference, native) is None
        return metadata['scope'][:1] in {(), ('publisher_subject',)}

    def _detail_conflict(self, metadata, subjects, subject, reference, native):
        from nullion.evidence_alignment import requested_names

        if metadata['capture_field'].endswith('/table_text'):
            owners = requested_names(subjects, self.store.get_node(metadata['capture_id']).text)
        else:
            section = JsonPointer(metadata['scope'][2]).resolve(native[reference['invocation_id']].output)
            if not all(isinstance(section.get(k), str) for k in ('title', 'detail')):
                return 'incomplete_section'
            owners = self.section_owners(section, subjects)
        return 'different_subject' if owners and owners != [subject] else None

    def item_page(self, title_ref, source, scope, native, *, parent):
        """Recognize a captured item detail page with its own visible identity."""
        from collections.abc import Mapping
        from nullion.request_outcomes import _pointer, _excerpt_id
        from nullion.research_dates import research_source_day
        from nullion.plugins.browser_plugin.page_metadata import EVENT_DATE_LABEL

        parts = JsonPointer(title_ref['json_pointer']).get_parts()
        page_title = len(parts) == 3 and parts[2] in {'title', 'document_title', 'observed_title', 'primary_heading'}
        subject_field = (scope[:1] == ('publisher_subject',) and len(parts) == 5
                         and parts[2] == 'structured_metadata' and parts[4] == 'value')
        if page_title and parts[0] == 'details' and not scope:
            detail = JsonPointer.from_parts(parts[:2]).resolve(native[title_ref['invocation_id']].output)
            return CapturedPage(declared=bool(detail.get('record_scope') == 'selected_root'
                             and not detail.get('selector') and detail.get('source_page_url') == source
                             and detail.get('title') == title_ref['value']))
        if (not (page_title or subject_field) or parts[0] != 'documents'
                or scope[:1] not in {(), ('publisher_subject',)}):
            return CapturedPage()
        result = native[title_ref['invocation_id']]
        document = _pointer(result.output, JsonPointer.from_parts(parts[:2]).path)
        if (not isinstance(document, Mapping) or document.get('url') != source
                or document.get('publisher_article') is True or document.get('publisher_collection') is True
                or document.get('atomic_text_capture') is not True):
            return CapturedPage()
        if subject_field:
            field = _pointer(result.output, JsonPointer.from_parts(parts[:-1]).path)
            if not isinstance(field, Mapping) or field.get('label') != 'Name' or field.get('value') != title_ref['value']:
                return CapturedPage()

        from nullion.evidence_alignment import matches_page_title, title_key
        from nullion.source_context_projection import (
            TITLE_SEPARATORS, browser_listing_occurrences, native_detail_title, native_unique_primary_heading,
        )

        from nullion.plugins.browser_plugin.page_metadata import CREATION_DATE_LABEL

        def properties(label):
            return [(i, row['value']) for i, row in enumerate(document.get('structured_metadata') or ())
                    if isinstance(row, Mapping) and row.get('label') == label and isinstance(row.get('value'), str)]

        def property_ref(rows):
            if len(rows) == 1:
                index, value = rows[0]
                pointer = JsonPointer.from_parts([*parts[:2], 'structured_metadata', str(index), 'value']).path
                return _excerpt_id(title_ref['receipt'], pointer, None, value)

        dates = properties(EVENT_DATE_LABEL)
        event_ref = None if document.get('structured_event_records') else property_ref(dates)
        creation_ref = property_ref(properties(CREATION_DATE_LABEL))
        if scope[:1] == ('publisher_subject',):
            return CapturedPage(verified=document.get('captured_subject_id') == scope[1], event_ref=event_ref, creation_ref=creation_ref)
        verified = (native_detail_title(document) is not None if parts[2] == 'observed_title' else
                    any(research_source_day(value) is not None for _, value in dates))
        heading = native_unique_primary_heading(document)
        # Related activities on a detail page may themselves have heading links.
        # The page's own title remains distinct from the linked records.
        # On a publisher's own information page its name may follow the
        # section title. This identifies the publisher only, never a branch
        # or a product among other linked records.
        site = title_key(document.get('publisher_site_name') or '')
        title = title_key(document[parts[2]])
        publisher_page = bool(site and (title == site or title.endswith(tuple(
            f' {separator} {site}' for separator in TITLE_SEPARATORS)))
            and title_key(title_ref['value']) in (site, title))
        # An extracted child record has its own destination. Keep the
        # document title ID for explicit URL selection without making the
        # parent an implicit owner of every field in a directory.
        primary = bool(heading and matches_page_title(heading, title_ref['value']))
        declared = (len(document.get('structured_event_records') or ()) < 2
                    and (publisher_page or matches_page_title(title_ref['value'], document[parts[2]])))
        link_title_ref = None
        if declared and not (publisher_page or primary) and (children := tuple(browser_listing_occurrences(document))):
            # An unstructured capture may have a page heading without
            # H1 markup. Consult this parent's existing line index only.
            positions = self._indexed_lines(document['text'])[2]
            linked = Counter(line for child in children for line in child.lines)
            declared = any(len(rows) > linked[label] and matches_page_title(label, document[parts[2]])
                           for label, rows in positions.items())
            if not declared and parts[2] == 'document_title' and 'offset' not in title_ref:
                link_title_ref = next((key for key, role in self._visible_titles(parent).items()
                                       if role == 'document_title'), None)
        return CapturedPage(verified, declared, primary, event_ref, creation_ref, link_title_ref)

    def selected_page_title(self, field, parent, name, native):
        """Resolve an explicitly selected detail URL to its displayed LlamaIndex parent."""
        from nullion.evidence_alignment import title_span

        if not parent or field.get('publication_status') != 'supported':
            return None
        link = self.read(field.get('evidence'), native)
        if not link or link[1].get('capture_parent') != parent or link[0]['value'] != link[1]['source']:
            return None
        for key in self._visible_titles(parent):
            title = self.read({'evidence_ref': key}, native)
            if title and title_span(name, title[0]['value']):
                page = self.item_page(title[0], link[1]['source'], (), native, parent=parent)
                if page.declared:
                    return title[0], page
        return None

    def detail_titles(self, evidence_id):
        """Return displayed title IDs belonging to this section's LlamaIndex parent."""
        node = self.store.get_node(evidence_id, raise_error=False)
        if not (node and node.parent_node and node.metadata.get('detail_attribute')):
            return ()
        return tuple(key for key, role in self._visible_titles(node.parent_node.node_id).items() if role != 'title')

    @staticmethod
    def page_field(reference, native, label):
        """A unique, unlinked field heading can describe its parent page."""
        from nullion.evidence_alignment import displayed_quote_span
        from nullion.request_outcomes import _pointer

        parts = JsonPointer(reference['json_pointer']).get_parts()
        if len(parts) != 5 or parts[2] != 'section_records' or parts[-1] != 'detail':
            return False
        output = native[reference['invocation_id']].output
        row = _pointer(output, JsonPointer.from_parts(parts[:4]).path)
        heading = row['title'].casefold() if isinstance(row.get('title'), str) else ''
        span = displayed_quote_span(label.casefold(), heading)
        if row.get('url') or not span or span[0] != 0:
            return False
        rows = _pointer(output, JsonPointer.from_parts(parts[:3]).path)
        return sum(other['title'].casefold() == heading for other in rows
                   if isinstance(other, dict) and isinstance(other.get('title'), str)) == 1

    def detail_page_fact(self, title_id, evidence_id, subject, native, *, page_field=False, subjects=(),
                         source=None, allow_title=True):
        """Bind a detail fact to its displayed title through the LlamaIndex parent."""
        from nullion.evidence_alignment import matches_page_title, requested_names

        if not allow_title and not source:
            return False
        proof = self.store.get_node(evidence_id, raise_error=False)
        if not proof or not proof.parent_node:
            return False
        parts = JsonPointer(proof.metadata['capture_field']).get_parts()
        if parts[:1] != ['documents'] or not (page_field or parts[2:] in (['text'], ['observed_text'], ['table_text'])):
            return False
        titles = self._visible_titles(proof.parent_node.node_id)
        if title_id is None:
            # Prefer the unique on-page heading over the browser tab label.
            title_id = next((key for key, field in titles.items() if field == 'primary_heading'),
                            next(iter(titles), None))
        if title_id not in titles:
            return False
        title, _ = self.resolve({'evidence_ref': title_id}, native, item_title=True)
        if not title:
            return False
        anchor, metadata = title
        if metadata['supporting_page'] or metadata['scope'] or metadata['independent_record']:
            return False
        if source and not proof.metadata['scope']:
            from nullion.evidence_alignment import publisher_identifier

            doc = JsonPointer.from_parts(parts[:2]).resolve(native[proof.ref_doc_id].output)
            if doc.get('atomic_text_capture') and publisher_identifier(subject, source, metadata['source'], anchor['value']):
                return True
        if not allow_title or parts[2:] == ['table_text']:
            return False
        if titles[title_id] == 'pdf_page_lead':
            from nullion.evidence_alignment import title_key

            # A running header may prefix a full model name with a document label.
            # Never bind a model prefix to a variant, or a multi-subject heading.
            if subjects and requested_names(subjects, anchor['value']) != [subject]:
                return False
            return title_key(anchor['value'].rpartition(' | ')[-1]) == title_key(subject)
        if subjects:
            return not metadata['independent_record'] and requested_names(subjects, anchor['value']) == [subject]
        return matches_page_title(subject, anchor['value'])

    def _schedule_heading_span(self, reference, metadata, subject, native):
        """Locate the cited clock inside one displayed heading block, not the browser tab title."""
        from nullion.evidence_alignment import title_key

        document = self._document(reference, native)
        node = self.store.get_node(metadata['capture_id'])
        if (not document or not document.get('atomic_text_capture') or node.start_char_idx is None
                or 'offset' not in reference or JsonPointer(reference['json_pointer']).get_parts()[2:] != ['text']):
            return None
        coverage = document.get('heading_coverage') or {}
        headings = document.get('headings') or []
        if (not isinstance(coverage, dict) or not isinstance(headings, list)
                or not coverage.get('scope_found') or coverage.get('truncated') is not False
                or coverage.get('observed_count') != len(headings)):
            return None
        # Align the browser's heading order once against the original text.
        # A repeated body label cannot stand in for a heading.
        _, _, positions = self._indexed_lines(document['text'])
        offsets = []
        for row in headings:
            label = row.get('text') if isinstance(row, dict) else None
            matches = positions.get(label, ()) if isinstance(label, str) else ()
            if not label or len(matches) != 1 or (offsets and matches[0][1] <= offsets[-1]):
                return None
            offsets.append(matches[0][1])
        start = reference['offset']
        index = bisect_left(offsets, start)
        if not index or offsets[index - 1] < node.start_char_idx:
            return None
        if index < len(offsets) and start + len(reference['value']) > offsets[index]:
            return None
        if title_key(headings[index - 1]['text']) != title_key(subject):
            return None
        return offsets[index - 1], offsets[index] if index < len(offsets) else len(document['text'])

    def selected_schedule_starts(self, reference, metadata, subject, native):
        """Reuse a captured calendar selection only inside the cited item's heading."""
        from nullion.research_dates import listing_start

        document = self._document(reference, native)
        if (not document or not document.get('atomic_text_capture') or not document.get('links')
                or not isinstance(document.get('text'), str) or not self._linked_schedule_index(document)[-1]):
            return ()
        span = self._schedule_heading_span(reference, metadata, subject, native)
        if not span:
            return ()
        clocks = {listing_start(line) for line in reference['value'].splitlines() if line.strip()}
        if not clocks or None in clocks:
            return ()
        heading = document['text'][slice(*span)].splitlines()[0].strip()
        # A table row may carry stronger timestamp evidence keyed by link identity.
        groups = self._linked_schedule_index(document)[1]
        owned = {groups[id(link)] for link in document['links']
                 if id(link) in groups and link.get('text') == heading}
        if len(owned) > 1:
            return ()
        starts = _listing_instants(owned.pop() if owned else self.listing_times(document, heading, span=span))
        return tuple(stamp for stamp in starts if stamp.time() in clocks)

    def cited_passage(self, owner, reference, metadata, subject, native, definition, claim, *,
                      subjects, page_field, publisher_home, cited_model):
        """Bind prose to the selected record once, including a captured context around a date."""
        from nullion.evidence_alignment import displayed_quote_span, same_publisher

        scope = owner.scope[:1]
        local = owner.source == metadata['source']
        publisher = scope == ('publisher_subject',)
        unscoped = not metadata['scope'] or page_field
        if not unscoped and not ((subjects or publisher_home) and metadata['scope'][:1] == ('publisher_subject',)):
            return False
        if local:
            if owner.parent != metadata.get('capture_parent'):
                return False
            if scope != ('linked_listing',) and not (definition.get('order_by_date')
                    and scope in {('section',), ('sentence',)}):
                return False
        if (not local and not subjects and not metadata['scope'] and not metadata['independent_record']
                and not definition.get('source_labels') and (definition.get('date_window') or {}).get('match') == 'schedule'
                and same_publisher(owner.source, metadata['source'])
                and self._schedule_heading_span(reference, metadata, subject, native)):
            return True
        sentence = self.supporting_sentence(
            reference, native, subject, listing=local and scope == ('linked_listing',),
            sentence_only=bool(local or owner.destination or publisher or not unscoped),
            subjects=subjects, cited_model=cited_model)
        labels = definition.get('source_labels')
        return bool(sentence and (not labels or claim.get('source_form') == 'prose'
                                  or any(displayed_quote_span(sentence, label, prose=True) for label in labels)))

    @staticmethod
    def supporting_sentence(reference, native, subject, *, listing=False, sentence_only=False, subjects=(),
                            cited_model=False):
        """Keep a cross-page citation tied to the subject within its own captured sentence."""
        from nullion.llama_research import containing_source_sentence
        from nullion.request_outcomes import _pointer, research_title_occurs
        from nullion.source_context_projection import native_document_title_field, native_unique_primary_heading

        parts = JsonPointer(reference['json_pointer']).get_parts()
        if len(parts) != 3 or parts[0] != 'documents' or parts[2] not in {'text', 'observed_text'}:
            return None
        document = _pointer(native[reference['invocation_id']].output, JsonPointer.from_parts(parts[:2]).path)
        if document.get('primary_heading') and not native_unique_primary_heading(document):
            return None
        from nullion.evidence_alignment import title_key

        publisher = document.get('publisher_site_name')
        soft_breaks = bool(not listing and document.get('atomic_text_capture') and publisher
                           and not document.get('publisher_collection') and not document.get('section_records')
                           and title_key(publisher) == title_key(subject))
        span = containing_source_sentence(document[parts[2]], reference.get('offset', 0), len(reference['value']),
                                          soft_breaks=soft_breaks)
        if span and subjects:
            from nullion.evidence_alignment import requested_names

            # Use the same model identifier as the source assignments. The
            # longer display name need not occur in a supporting sentence.
            if names := requested_names(subjects, span[1]):
                return span[1] if names == [subject] else None
        if span and cited_model:
            from nullion.evidence_alignment import spaced_model_code, title_span

            if (code := spaced_model_code(subject)) and title_span(code, span[1], identifier=True):
                return span[1]
        if not span or not research_title_occurs(subject, span[1]):
            # A detail page can put its heading and value on adjacent lines.
            # Align the complete pair against the capture, at the cited offset.
            from nullion.evidence_alignment import displayed_quote_span

            title = document.get(native_document_title_field(document))
            if sentence_only or listing or not document.get('atomic_text_capture') or not title:
                return None
            text = document[parts[2]]
            heading = document.get('primary_heading') or subject
            value = reference['value']
            if len(value.splitlines()) != 1:
                return None
            if not (research_title_occurs(subject, title) and research_title_occurs(subject, heading)):
                from unicodedata import category

                # Only ignore a standalone punctuation separator. Keep attached
                # punctuation, symbols and model suffixes intact.
                if heading != title or not document.get('primary_heading'):
                    return None
                def terms(text):
                    return [word for word in text.casefold().split()
                            if len(word) != 1 or not category(word).startswith('P')]

                if not terms(subject) or terms(subject) != terms(heading):
                    return None
            pair = f'{heading} {value}'.casefold()
            folded = text.casefold()
            match = displayed_quote_span(folded, pair)
            end = reference.get('offset', 0) + len(value)
            if not match or match[1] != len(text[:end].casefold()) or folded[:match[0]].rpartition('\n')[2].strip():
                return None
            return f'{heading} {value}'
        if listing:
            from nullion.source_context_projection import browser_listing_records
            mentions = [label for _, _, label, _ in browser_listing_records(document)
                        if research_title_occurs(label, span[1])]
            if mentions != [subject]:
                return None
        return span[1]

    def publisher_destination(self, origin, target, subject, native, *, owner_ref=None):
        """Bind a publisher page through the source document and recorded browser navigation."""
        from nullion.request_outcomes import research_title_occurs
        from nullion.source_context_projection import native_document_title_field

        source, page = self._document(origin, native), self._document(target, native)
        if not source or not page or not page.get('url'):
            return False
        title_field = native_document_title_field(page)
        if not title_field:
            return False
        if owner_ref:
            from nullion.evidence_alignment import matches_page_title, model_identifiers, title_span
            from nullion.source_context_projection import _sole_captured_h1

            proof = self.store.get_node(owner_ref, raise_error=False)
            if not proof or not proof.parent_node or not page.get('atomic_text_capture'):
                return False
            shown = title_field in self._visible_titles(proof.parent_node.node_id).values()
            if not shown or not matches_page_title(subject, page[title_field]):
                return False
            # A product page can list sibling variants. Scope the manufacturer's
            # SKU to the individual card that led to this exact product.
            sku = self._product_ids.get(proof.parent_node.node_id, {}).get('SKU')
            if urlsplit(page['url']).hostname == urlsplit(source['url']).hostname:
                cards = {text for _, name, url, text in self._visible_cards(native)
                         if url == source['url'] and name == subject and isinstance(text, str)}
                if len(cards) == 1:
                    identifiers = model_identifiers(cards.pop())
                    if sku:
                        return sku[1].casefold() in identifiers
                    # A manufacturer's attribute table may have only a
                    # visible product heading, without a JSON-LD offer.
                    if proof.metadata.get('attribute_row'):
                        codes = model_identifiers(page[title_field])
                        # Some publishers append the code only to the H1.
                        # A partial or multi-product heading index cannot own it.
                        if page.get('headings'):
                            heading = _sole_captured_h1(page)
                            if not heading or not title_span(subject, heading):
                                return False
                            codes.update(model_identifiers(heading))
                        return len(codes) == 1 and codes <= identifiers
        elif not research_title_occurs(subject, page[title_field]):
            return False
        links = (link for link in source.get('links') or ()
                 if isinstance(link, dict) and isinstance(link.get('url'), str))
        if origin['json_pointer'].endswith('/table_text') and target['json_pointer'].endswith(('/text', '/observed_text')):
            # A link anywhere on a listing is not a link from this record.
            # Use the captured label and the same recorded landing as other links.
            from llama_index.core.node_parser.text.utils import split_by_sep
            from nullion.source_context_projection import _sole_captured_h1

            links = (link for link in links if link.get('text') == subject)
            if page.get('headings') and not _sole_captured_h1(page):
                return False
            text = page[JsonPointer(target['json_pointer']).get_parts()[-1]]
            lead = next(iter(split_by_sep('\n\n')(text)), '')
            if target.get('offset', 0) + len(target['value']) > len(lead):
                return False
        return any(self.item_landing(source['url'], link['url'], page['url'], native) for link in links)

    def linked_page(self, reference, destination, native):
        """Only a displayed, whole content link can select a landing."""
        if not (proof := self.read(reference, native)):
            return None
        anchor, metadata = proof
        if 'offset' in anchor or not metadata.get('capture_parent'):
            return None
        owner = CapturedRecord(metadata['capture_parent'], tuple(metadata['scope']))
        edge = self._relations.get_edge_data(owner, metadata['capture_id'], default={})
        if (link := edge.get('link')) and self.item_landing(*link.address, destination, native):
            return link
        return None

    def linked_fact(self, reference, metadata, destination, native, *, selected, infer, page_heading, item_page):
        """Return (bound fact, opened native row) for an already resolved proof."""
        scope = tuple(metadata['scope'])
        if scope[:1] not in {('linked_listing',), ('listing_item',), ('section',), ('event',)}:
            return False, False
        owner = CapturedRecord(metadata['capture_parent'], scope)
        identity = metadata['capture_id']
        if (not self._relations.has_edge(owner, identity) or reference['invocation_id'] not in native
                or self._admitted is not None and identity not in self._admitted):
            return False, False
        address = ListingAddress(metadata['source'], metadata['listed_url'])
        if selected:
            if selected.address != address or selected.record.parent != owner.parent:
                return False, False
            if scope[0] == 'section':
                # A section may link directly to the destination while several
                # navigation anchors repeat it. Only scoped cards need disambiguation.
                from nullion.source_context_projection import native_listing_span

                document = self._document(reference, native)
                section = JsonPointer(scope[2]).resolve(native[scope[1]].output)
                if section.get('listing_link_indices') or any(
                        native_listing_span(link) for link in document.get('links') or ()
                        if isinstance(link, dict) and link.get('url') == address.target):
                    return self.shared_listing_record(scope, selected.record.scope, address.target, native), False
                return True, False
            return scope[0] == 'event' or selected.record == owner, False
        if not infer or not metadata['candidate_destination']:
            return False, False
        if scope[0] == 'listing_item' and item_page:
            landed = self.item_landing(*address, destination, native)
            return landed, landed
        if page_heading and scope[0] == 'linked_listing':
            for ref, data in self._relations[owner].items():
                if data.get('link') and (self._admitted is None or ref in self._admitted):
                    return self.item_landing(*address, destination, native), False
        return False, False

    def opened_item_landings(self, native, landings):
        """Resolve a displayed row to its own opened detail, including publisher articles."""
        opened = {}
        for identity in self.opened_refs:
            if proof := self.read({'evidence_ref': identity}, native):
                reference, metadata = proof
                if not metadata['independent_record'] and not metadata.get('publisher_collection'):
                    opened.setdefault(reference['value'], []).append(proof)
        return {(source, url): ref for source, name, url in landings
                for ref, metadata in opened.get(url, ())
                if not metadata['supporting_page'] or self.linked_article_title(metadata, name, ref, native)}

    def visible_landings(self, native):
        for source, name, url, _ in self._visible_cards(native):
            yield source, name, url

    def _displayed_cards(self, parent):
        return (self.store.get_node(key) for key in self._relations.adj.get(('cards', parent), ())
                if self._admitted is None or key in self._admitted)

    def _landed_titles(self, native, *, destination=None):
        for address in self._relations.adj.get(('titles',), ()):
            source, target = address
            if not self.item_landing(source, target, destination or target, native):
                continue
            for key, data in self._relations[address].items():
                if ((self._admitted is None or key in self._admitted)
                        and (node := self.store.get_node(key)).ref_doc_id in native):
                    yield node, (source, node.text, target, data['compact'])

    def _visible_cards(self, native):
        for _, card in self._landed_titles(native):
            yield card

    def linked_assignments(self, plan, native):
        """Resolve named rows on an assigned directory through their observed same-origin landings."""
        entries = plan['item_sources']
        index = AssignedSources(entries)
        if ('titles',) not in self._relations or not any(f.get('link_authority') == 'item_page' for f in plan['fields']):
            return index
        destinations = {}
        for source, name, url in self.visible_landings(native):
            owners = index.by_url.get(source, {})
            if len(owners) > 1 and name in owners:
                destinations.setdefault(url, set()).add(name)
        if not destinations:
            return index
        return AssignedSources([{**entry, 'urls': [*entry['urls'], *(
            url for url, names in destinations.items() if names == {entry['title']} and url not in index.by_url
        )]} for entry in entries])

    def item_landing(self, source, target, destination, native, *, destination_scope=None):
        """Check the recorded landing of an exact captured item URL."""
        from nullion.request_outcomes import eligible_public_source_receipt
        from nullion.search_coverage import browser_item_landings, browser_navigation_destinations

        # An external listing can receive facts from the exact page it links to.
        # Never transfer a listing snippet or authority in the opposite direction.
        from nullion.search_coverage import public_source_url, research_origin

        origins = {research_origin(public_source_url(url)) for url in (source, target, destination)}
        if None in origins or destination == source or (len(origins) != 1 and not (destination_scope and target == destination)):
            return False
        if len(origins) != 1:
            # Navigation proves the destination, not which of several
            # directory entries owns an otherwise anonymous detail.
            owners = {tuple(self.store.get_node(key).metadata['scope'])
                      for key in self._relations.adj.get(ListingAddress(source, target), ())
                      if self._admitted is None or key in self._admitted}
            if destination_scope not in owners or len(owners) != len({scope[0] for scope in owners}):
                return False
            for other in owners - {destination_scope}:
                if ({other[0], destination_scope[0]} != {'section', 'linked_listing'}
                        or not self.shared_listing_record(destination_scope, other, target, native)):
                    return False
        if self._navigation is None:
            self._navigation = browser_navigation_destinations(
                result for result in native.values() if eligible_public_source_receipt(result))
        return browser_item_landings(*self._navigation, source, target) == {destination}

    @property
    def displayed_ids(self):
        return self._admitted if self._admitted is not None else frozenset(self._source_by_id)

    def new_sources(self, reviewed):
        """Only newly shown evidence can justify another review of a captured page."""
        return {self._source_by_id[key] for key in self.displayed_ids.difference(reviewed)
                if key in self._source_by_id}

    def admit(self, *views, extend=False):
        """Record typed references from the evidence blocks actually sent."""
        opened = dict.fromkeys(self.opened_refs) if extend else {}

        def references(value):
            if isinstance(value, EvidenceReference):
                yield value
            elif isinstance(value, dict):
                if isinstance(identity := value.get('opened_source_evidence_ref'), EvidenceReference):
                    opened[identity] = None
                for item in value.values():
                    yield from references(item)
            elif isinstance(value, (list, tuple)):
                for item in value:
                    yield from references(item)

        shown = frozenset(references(views))
        self.opened_refs = tuple(opened)
        self._admitted = self._admitted | shown if extend and self._admitted is not None else shown

    def record_fields(self, title_id, fields):
        """Project only admitted sibling nodes from the same captured row."""
        if not fields or self._admitted is None or title_id not in self._admitted:
            return ()
        title = self.store.get_node(title_id)
        parent, scope = title.parent_node, title.metadata['scope']
        if not parent or not scope:
            return ()
        siblings = self._relations.adj.get(CapturedRecord(parent.node_id, tuple(scope)), ())
        return tuple(ref for ref in dict.fromkeys(fields)
                     if ref != title_id and ref in self._admitted and ref in siblings)

    def owns_record(self, owner, reference, metadata, native, definition, *, listed_url,
                    assigned, authored, cited, requested, name):
        """Bind a field to its captured record, preserving exact occurrence identity."""
        from nullion.research_item_review import _itemized_field_qualifies

        scope, other = owner.scope, tuple(metadata['scope'])
        local = metadata['source'] == owner.source
        if metadata.get('detail_capture') and owner.title['json_pointer'].startswith('/details/'):
            return owner.same_capture(metadata)
        if scope[:1] == ('shared_title',):
            from nullion.research_dates import research_source_day

            # The displayed heading must agree with the clocks in every linked row.
            return bool(local and owner.same_document(metadata)
                        and not other and not assigned and definition.get('day_only')
                        and definition.get('date_window', {}).get('match') == 'schedule'
                        and scope[-1] and (day := research_source_day(reference['value'])) and day.isoformat() == scope[-1])
        if scope[:1] == ('sentence',):
            if (owner.scheduled and local and not assigned and definition.get('source_scope') == 'schedule_venue'
                    and definition.get('kind', 'fact') == 'fact' and not definition.get('date_window')
                    and not definition.get('source_labels') and not definition.get('order_by_date')
                    and owner.same_document(metadata)
                    and JsonPointer(reference['json_pointer']).get_parts()[2:] in (['document_title'], ['primary_heading'])):
                return self.listing_day(owner.title, owner.source, native) is not None
            return ('offset' in reference and scope[1:3] == (reference['invocation_id'], reference['json_pointer'])
                    and scope[3] <= reference['offset']
                    and reference['offset'] + len(reference['value']) <= scope[4])
        if scope == other and (local or scope[:1] == ('publisher_subject',)):
            return True
        if assigned or definition.get('kind', 'fact') != 'fact':
            return False
        if scope[:1] == other[:1] == ('section',) and publication_subject_key(
                None, owner.source, scope) == publication_subject_key(None, metadata['source'], other):
            return True
        if not local:
            if (authored and scope[:1] == ('publisher_subject',) and other[:1] == ('section',)
                    and len(other) == 4 and reference['json_pointer'].endswith('/detail')):
                return self.unique_heading(name, (other, reference), native=native)
            if metadata['independent_record']:
                return False
            if not definition.get('date_window') and self.matches_product_record((scope, owner.title), (other, reference),
                                           native=native, requested=requested, cited=cited):
                return True
        cards = {('section',), ('linked_listing',)}
        if scope[:1] not in cards:
            return False
        if not other:
            return local and self.record_contains(scope, reference, native)
        if not local:
            schedule = owner.scheduled and (definition.get('date_window') or {}).get('match') == 'schedule'
            if (not owner.destination or owner.destination != metadata['candidate_destination']
                    or owner.destination in (owner.source, metadata['source']) or definition.get('source_labels')):
                return False
            if not schedule and (definition.get('date_window')
                                 or _itemized_field_qualifies(definition)):
                return False
        return bool(listed_url and other[:1] in cards and metadata['listed_url'] == listed_url
                    and self.shared_listing_record(scope, other, listed_url, native, scheduled=owner.scheduled))

    def matches_product_record(self, owner, proof, *, native, requested, cited):
        """Use the same captured row index for product headings and cited model codes."""
        from nullion.evidence_alignment import model_identifiers, spaced_model_code, title_key, title_span

        left, title = owner
        scope, reference = proof
        row = self.table_row(scope)
        if not row and not (self.table_row(left) and len(scope) == 4 and scope[0] == 'section'
                            and reference['json_pointer'].endswith('/detail')):
            return False
        owners = (owner,) if self.table_row(left) or len(left) == 4 and left[0] == 'section' and (
            title['json_pointer'].endswith('/title')) else ()
        name = title['value'] if owners else requested
        if not name:
            return False
        records = (*owners, proof)
        if self.unique_heading(name, *records, native=native):
            return len(model_identifiers(title_key(name))) == 1
        if not cited or reference['value'] not in row.values() or not (code := spaced_model_code(name)):
            return False
        if owners and not self.unique_heading(name, *owners, native=native):
            return False
        # A different publisher may separate the letters and digits and
        # translate the brand. Only the first column identifies the record.
        def matches(row):
            heading = title_key(next(iter(row.values()), ''))
            return heading.endswith(code) and title_span(code, heading, identifier=True)

        return bool(matches(self.table_row(scope)) and sum(
            bool(matches(row)) for row in self._native_rows[scope[:2]].values()) == 1)

    def unique_heading(self, name, *records, native, named_row=False):
        """Require a displayed, unambiguous heading in each captured record set."""
        from nullion.evidence_alignment import title_key

        key = title_key(name)
        if not key:
            return False
        heading_column = None
        for scope, reference in records:
            if scope[:1] == ('section',):
                from nullion.request_outcomes import _excerpt_id, _pointer

                if len(scope) != 4 or scope[1] not in native:
                    return False
                _, invocation, pointer, _ = scope
                output = native[invocation].output
                record = _pointer(output, pointer)
                heading = record.get('title')
                if not isinstance(heading, str) or title_key(heading) != key:
                    return False
                identity = _excerpt_id(reference['receipt'], pointer + '/title', None, heading)
                if not self.read({'evidence_ref': identity}, native):
                    return False
                table = invocation, pointer.rsplit('/', 1)[0]
                names = (entry['title'] for entry in _pointer(output, table[1])
                         if isinstance(entry, dict) and isinstance(entry.get('title'), str))
            else:
                row = self.table_row(scope)
                # A cited supporting table can put the item's full heading
                # after the date or rank. A heading must identify exactly one
                # cell, including in rows omitted from this writer window.
                def columns(entry):
                    return entry.values() if named_row else (next(iter(entry.values())),)

                if not row or key not in map(title_key, columns(row)):
                    return False
                if named_row:
                    # Across tables, a title must remain in the same column.
                    # A single occurrence in a different attribute is not an identity.
                    column = next(k for k, v in row.items() if title_key(v) == key)
                    if heading_column is not None and column != heading_column:
                        return False
                    heading_column = column
                names = (value for entry in self._native_rows[scope[:2]].values() for value in columns(entry))
                table = (*scope[:2], named_row)
            if table not in self._unique_keys:
                from pandas import Index

                # Include undisplayed siblings when checking for duplicate variants.
                keys = Index([title_key(value) for value in names])
                self._unique_keys[table] = keys.drop_duplicates(keep=False)
            if key not in self._unique_keys[table]:
                return False
        return True

    def table_row(self, scope, *, evidence_id=None):
        return next((row for identity, row in self._table_rows.get(scope, ())
                     if (evidence_id is None or identity == evidence_id)
                     and (self._admitted is None or identity in self._admitted)), {})

    def displayed_row_text(self, anchor, evidence_id, native):
        """Restore only a complete row displayed under the same citation."""
        scope = _table_record_scope(native[anchor['invocation_id']], anchor['json_pointer'],
                                    anchor.get('offset'), anchor['value'])
        return '\t'.join(self.table_row(scope, evidence_id=evidence_id).values())


    def read(self, reference, native):
        return self.resolve(reference, native)[0]

    def resolve(self, reference, native, *, item_title=False, fields=(), item_scope=(), page_url=False, page_identity=False):
        """Resolve a displayed capture ID and classify an invalid citation."""
        from itertools import chain
        from nullion.evidence_alignment import displayed_quote_span, unique_literal_offset

        if not reference or 'evidence_ref' not in reference:
            return None, 'capture_id_missing'
        identity = reference['evidence_ref']
        if self._admitted is not None and identity not in self._admitted:
            return None, 'capture_id_not_displayed'
        node = self.store.get_node(identity, raise_error=False)
        if node is None or node.ref_doc_id not in native:
            return None, 'capture_receipt_missing'
        # The displayed URL belongs to this exact captured document. A row,
        # link, or independent event cannot stand in for its container.
        if (page_url and node.parent_node and not reference.get('quote') and not reference.get('context')
                and not node.metadata['independent_record'] and not node.metadata['supporting_page']
                and node.metadata['scope'][:1] in {(), ('publisher_subject',)}):
            opened = self._document_urls.get(node.parent_node.node_id)
            if opened and opened != identity and opened in self.opened_refs:
                return self.resolve({'evidence_ref': opened}, native)
        value = node.text
        offset = node.start_char_idx
        metadata = node.metadata
        # Resolve the record before aligning prose. Only an unscoped body
        # pointer may select a unique heading in the same displayed parent.
        quote = reference.get('quote')
        if (item_title and node.parent_node and not reference.get('context')
                and not metadata['independent_record'] and metadata['capture_field'].endswith(('/text', '/observed_text'))
                and metadata['scope'][:1] in {(), ('publisher_subject',)}):
            from nullion.evidence_alignment import title_key

            key = node.parent_node.node_id, title_key(quote or value)
            headings = self._displayed_headings.get(key, set())
            if self._admitted is not None:
                headings = headings.intersection(self._admitted)
            if len(headings) == 1 and (not quote or value.count(quote) < 2):
                heading, = headings
                return self.resolve({'evidence_ref': heading}, native, item_title=True)
        if quote and quote != value:
            # Repetitions within one scalar headline name the same page. Body
            # quotes still need a unique offset to select their owning record.
            scalar_title = item_title and node.metadata['capture_field'].endswith(
                ('/document_title', '/observed_title', '/primary_heading'))
            context = reference.get('context') if not scalar_title else None
            # Narrow by context first. A unique quote may still stand alone
            # when the supplied context is unavailable, but cannot prove it.
            outer = displayed_quote_span(value, context, prose=True) if context and context != quote else None
            start, stop = outer or (0, len(value))
            span, issue = self._align(value[start:stop], quote, prose=True, scalar_title=scalar_title, item_title=item_title)
            if span is not None and (outer or context == quote):
                if outer:
                    span = start + span[0], start + span[1]
                metadata = {**metadata, 'aligned_context': value[slice(*(outer or span))]}
            elif issue == 'quote_outside_capture' and outer and (start or stop != len(value)):
                span, issue = self._align(value, quote, prose=True, item_title=item_title)
            if issue == 'quote_ambiguous' and (not context or context == quote) and item_scope[:1] in {('section',), ('linked_listing',)}:
                bounds = self.record_span(item_scope, node.ref_doc_id, metadata['capture_field'], native)
                if bounds:
                    # Align within the intersection of the displayed LlamaIndex
                    # window and the selected section. Never extend the window.
                    start = max(0, bounds[0] - (offset or 0))
                    stop = min(len(value), bounds[1] - (offset or 0))
                    if start < stop and value[start:stop] == quote:
                        span = start, stop
                    elif start < stop and (start or stop < len(value)) and (inner := displayed_quote_span(value[start:stop], quote)):
                        span = start + inner[0], start + inner[1]
            if (span is None and issue == 'quote_ambiguous' and item_title
                    and not metadata['scope'] and metadata['capture_field'].endswith(('/text', '/observed_text'))):
                from nullion.llama_research import containing_source_sentence

                matches = set()
                sentences = set()
                cited_cards = set()
                seen = set()
                for field in fields:
                    # LlamaIndex assigns separate IDs to a window and its
                    # passages. Compare their source offsets, not node IDs.
                    citation = field.get('evidence') or {}
                    selector = citation.get('evidence_ref'), citation.get('quote'), citation.get('context')
                    if selector in seen:
                        continue
                    seen.add(selector)
                    proof = self.read(citation, native)
                    if not proof:
                        continue
                    anchor, proof_metadata = proof
                    if proof_metadata['scope'][:1] == ('linked_listing',):
                        cited_cards.add(tuple(proof_metadata['scope']))
                    if (anchor['invocation_id'] != node.ref_doc_id
                            or anchor['json_pointer'] != metadata['capture_field'] or 'offset' not in anchor):
                        continue
                    start = anchor['offset'] - (offset or 0)
                    length = len(anchor['value'])
                    if start < 0 or start + length > len(value):
                        continue
                    if sentence := containing_source_sentence(value, start, length):
                        sentences.add(sentence)
                for start, sentence in sentences:
                    if inner := displayed_quote_span(sentence, quote, prose=True):
                        matches.add((start + inner[0], start + inner[1]))
                if len(matches) == 1:
                    span, = matches
                if not matches and node.parent_node and not metadata['independent_record'] and quote in value:
                    # A cited link can identify a repeated title. Select its displayed
                    # LlamaIndex node, never the first textual occurrence or another day.
                    if len(cited_cards) == 1:
                        names = [card.node_id for card in self._displayed_cards(node.parent_node.node_id)
                                 if tuple(card.metadata['scope']) in cited_cards and card.text == quote]
                        if len(names) == 1:
                            return self.resolve({'evidence_ref': names[0]}, native, item_title=True)
                    from nullion.evidence_alignment import matches_page_title

                    # Only an unbound name may inherit its displayed page title.
                    document = JsonPointer.from_parts(
                        JsonPointer(metadata['capture_field']).get_parts()[:2]).resolve(native[node.ref_doc_id].output)
                    if (document.get('atomic_text_capture') and not document.get('publisher_collection')
                            and (document.get('primary_heading') or not document.get('publisher_article'))):
                        field = 'primary_heading' if document.get('primary_heading') else 'document_title'
                        titles = self._visible_titles(node.parent_node.node_id)
                        for key, role in titles.items():
                            if role != field or not matches_page_title(quote, document[field]):
                                continue
                            heading, _ = self.resolve({'evidence_ref': key, 'quote': quote}, native, item_title=True)
                            if heading:
                                return heading, None
                # A title can be present without identifying one particular row.
                # Use the token-aligned spelling for display only. Keep its
                # occurrence identity separate from every row's individual facts.
                if span is None:
                    from nullion.evidence_alignment import title_span

                    lines = self._indexed_lines(value)[2].get(quote)
                    span = (lines[0][1], lines[0][1] + len(quote)) if lines else title_span(quote, value)
                    if span:
                        pointer = metadata['capture_field']
                        page = self._document({'invocation_id': node.ref_doc_id, 'json_pointer': pointer}, native)
                        body = JsonPointer(pointer).resolve(native[node.ref_doc_id].output)
                        label = value[slice(*span)]
                        positions = self._indexed_lines(body)[2].get(label)
                        bounds = ((positions[0][1], positions[0][1] + len(label)) if positions
                                  else title_span(label, body) or tuple((offset or 0) + i for i in span))
                        target, day = self._shared_title(page, body, label)
                        metadata = {**metadata, 'scope': ('shared_title', pointer, *bounds, target, day)}
            if span is None:
                return None, issue
            # An explicit quote may identify a publisher's product, but a
            # partial model name cannot rename it or discard its variant.
            publisher_title = (item_title and tuple(node.metadata['scope'][:1]) == ('publisher_subject',)
                               and (scalar_title or node.metadata['capture_field'].endswith('/title')
                                    or '/structured_metadata/' in node.metadata['capture_field']))
            from nullion.evidence_alignment import matches_display_title
            if not publisher_title or (scalar_title and matches_display_title(quote, value)):
                value = value[span[0]:span[1]]
                offset = (offset or 0) + span[0]
        anchor = {'invocation_id': node.ref_doc_id, 'json_pointer': node.metadata['capture_field'],
                  'value': value, 'receipt': node.metadata['receipt']}
        if offset is not None:
            anchor['offset'] = offset
            if (not metadata.get('subject_attribute')
                    and (scope := _table_record_scope(native[node.ref_doc_id], anchor['json_pointer'], offset, value))):
                metadata = {**metadata, 'scope': scope}
            elif item_title and not metadata['scope'] and anchor['json_pointer'].endswith(('/text', '/observed_text')):
                from nullion.llama_research import containing_source_sentence

                # A unique passage may be nested in a page with several records
                # sharing this name. Scope against the original capture.
                original = JsonPointer(anchor['json_pointer']).resolve(native[node.ref_doc_id].output)
                # A body quote and the same displayed link label share the
                # record only when the complete card covers this exact span.
                cards = self._displayed_cards(node.parent_node.node_id) if node.parent_node else ()
                owners = {tuple(card.metadata['scope']): card.metadata for card in cards
                          if value in card.text.splitlines()
                          and self.record_contains(card.metadata['scope'], anchor, native)}
                if len(owners) == 1:
                    owner, = owners.values()
                    metadata = {**metadata, **{key: owner[key] for key in ('scope', 'listed_url', 'candidate_destination')}}
                elif unique_literal_offset(' '.join(original.split()), ' '.join(value.split())) is None:
                    start, text = containing_source_sentence(original, offset, len(value)) or (offset, value)
                    metadata = {**metadata, 'scope': ('sentence', node.ref_doc_id, anchor['json_pointer'],
                                                       start, start + len(text), offset)}
        if node.parent_node:
            # Whole documents can support answers. They are not titles or field values.
            pointer = anchor["json_pointer"]
            parts = JsonPointer(pointer).get_parts()
            body = parts[2:] if parts[:1] == ["documents"] else parts
            if body in (["text"], ["observed_text"]) and value == node.text:
                # A link label or table cell is a scalar. A page or an
                # unselected LlamaIndex text window is evidence for a field,
                # even when the publisher identifies one subject or event.
                if (item_title and page_identity
                        and value == JsonPointer(pointer).resolve(native[node.ref_doc_id].output, default=None)):
                    heading = next(iter(self._visible_titles(node.parent_node.node_id)), None)
                    if heading and heading != identity:
                        return self.resolve({"evidence_ref": heading}, native, item_title=True, fields=fields)
                    return None, "page_title_missing"
                parent = JsonPointer.from_parts(parts[:-1]).resolve(native[node.ref_doc_id].output, default={})
                # Section records can be supplementary captures outside the
                # cited text. Only a record in the passage makes it a list.
                contents = chain(
                    (row.get("detail") for row in parent.get("section_records") or () if isinstance(row, dict)),
                    (link.get("text") for link in parent.get("links") or ()
                     if isinstance(link, dict) and link.get("listing_content_link")),
                )
                metadata = {**metadata, "body_evidence": True, "contains_records": any(
                    isinstance(text, str) and text and text != value and text in value for text in contents)}
            metadata = {**metadata, 'capture_id': identity, 'capture_parent': node.parent_node.metadata['document_id'],
                        'opened_document_url': identity == self._document_urls.get(node.parent_node.node_id),
                        'document_title': identity in self._document_titles.get(node.parent_node.node_id, {})}
        return (anchor, metadata), None
