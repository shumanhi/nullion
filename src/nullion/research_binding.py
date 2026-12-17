"""Bind research fields to captured records before projecting any values."""

from collections.abc import Mapping
from dataclasses import dataclass, replace
from urllib.parse import urldefrag, urlsplit

from jsonpointer import JsonPointer

from nullion.evidence_alignment import requested_names, same_publisher
from nullion.research_evidence_nodes import CapturedPage, PublicationEvidence, RecordOwner
from nullion.research_item_review import _itemized_field_qualifies


@dataclass(frozen=True)
class _FieldBinding:
    reference: Mapping
    rejection: str | None
    same_document: bool
    opened_item_fact: bool
    selected_page_row: Mapping | None
    selected_section: str | None
    named_passage: bool

    @property
    def admitted(self):
        return self.rejection is None


class ItemEvidence:
    """One item-local owner for receipt relationships across fresh and retained fields."""

    def __init__(self, publication: PublicationEvidence, owner: RecordOwner, native, *, item, plan,
                 name, requested_subject, requested_subjects, assignments, selected_parents,
                 document_title, listed_url, page_identity, open_shortlist, trace, stats):
        from nullion.request_outcomes import _pointer, research_title_occurs

        self.publication = publication
        self.owner = owner
        self.native = native
        self.plan = plan
        self.assignments = assignments
        self.selected_parents = selected_parents
        self.requested_subjects = requested_subjects
        self.document_title = document_title
        self.open_shortlist = open_shortlist
        self.trace = trace
        self.stats = stats
        self.has_subject_link = 'subject_link' in item
        source, scope, title_ref = owner.source, owner.scope, owner.title
        # Multiple source URLs can represent one item when the request explicitly
        # assigned them. Receipt-local records otherwise own their own evidence.
        self.page_heading = title_ref['json_pointer'].endswith(
            ('/title', '/document_title', '/observed_title', '/primary_heading'))
        self.page_owner = (document_title or self.page_heading) and scope[:1] in {(), ('publisher_subject',)}
        self.binding = assignments.owner(source, name, page=self.page_owner) if assignments else None
        # A listing can identify the requested subject without being an
        # authorized source for its facts.
        if assignments and not self.binding and source not in assignments.by_url:
            self.binding = assignments.by_title.get(name)
        if self.binding:
            requested_subject = name = self.binding['title']
        self.linked_page = (publication.linked_page(item.get('subject_link'), source, native)
                       if not assignments and scope[:1] in {(), ('publisher_subject',)} else None)
        self.source_allowed = not assignments or bool(self.binding and source in self.binding['urls'])
        if page_identity is None:
            page_identity = (publication.item_page(title_ref, source, scope, native, parent=owner.parent)
                             if self.source_allowed else CapturedPage())
        self.detail_owner = self.page_owner and not assignments and page_identity.identified
        self.opened_item_page = page_identity.verified
        self.cells = publication.table_row(scope)
        self.allowed_destinations = self.binding['urls'] if self.binding else ()
        self.linked_destinations = {}
        if assignments and listed_url not in self.allowed_destinations:
            listed_url = None
        if listed_url:
            self.linked_destinations[listed_url] = None
        self.unscoped_table_claim = False
        self.has_candidate_page_ref = False
        self.site_name = None
        self.evidence_name = name
        if scope[:1] == ('section',) or (open_shortlist and self.page_heading):
            parts = JsonPointer(title_ref['json_pointer']).get_parts()
            if parts[:1] == ['documents'] and (len(parts) == 3 or scope[:1] == ('section',)):
                page = JsonPointer.from_parts(parts[:2]).resolve(native[title_ref['invocation_id']].output)
                publisher = page.get('publisher_site_name')
                if publisher and not research_title_occurs(publisher, name):
                    self.site_name = publisher
        # A directory heading alone can recur across publishers.
        if self.site_name and open_shortlist and not listed_url and scope[:1] == ('section',):
            section = _pointer(native[title_ref['invocation_id']].output, scope[2])
            if section.get('page_section') and section['title'] == name:
                self.evidence_name = f'{self.site_name} {name}'
        address = urlsplit(source)
        self.publisher_home = (open_shortlist and not assignments and self.page_heading
                          and address.path in ('', '/') and not address.query
                          and (not scope or scope[:1] == ('publisher_subject',) and urldefrag(scope[1]).url == source))
        self.cited_parents = set()

        self.name = name
        self.requested_subject = requested_subject
        self.listed_url = listed_url
        self.page_identity = page_identity

    def columns(self, definition):
        """Read the planner's columns from the selected row, preserving empty cells."""
        if not self.source_allowed or not self.cells or definition.get('kind', 'fact') != 'fact':
            return {}
        return {key: self.cells[key] for key in definition.get('source_labels') or () if key in self.cells}

    def bind(self, proof, definition, field, claim, cited_fact, authored, columns, prior):
        """Resolve ownership before exposing any values to presentation."""
        from nullion.request_outcomes import _excerpt_id, _listed_detail_links_to, _pointer, research_title_occurs

        publication, native, owner = self.publication, self.native, self.owner
        source, scope, title_ref, parent, candidate_destination, _ = owner
        name, requested_subject = self.name, self.requested_subject
        assignments, listed_url, cells = self.assignments, self.listed_url, self.cells
        kind, label = field.kind, field.label
        citation = claim['evidence']
        rejection = None
        named_passage = False
        reference, metadata = proof
        proof_source = metadata['source']
        proof_scope = tuple(metadata['scope'])
        aggregate_table = (reference['json_pointer'].endswith('/table_text')
                           and not proof_scope and len(reference['value'].splitlines()) > 1)
        page_proof = (proof_scope[:1] in {(), ('publisher_subject',)}
                      and not metadata['independent_record'])
        selected_section = None
        same_document = owner.same_document(metadata)
        # A whole-row or sibling-cell quote cannot fill an empty named column.
        if same_document and reference['json_pointer'].endswith('/table_text') and proof_scope == scope:
            if columns or (prior and claim.get('statement') and reference['value'] in cells.values()
                           and any(key != definition['id'] and ref == reference
                                   for key, ref in prior.field_evidence.items())):
                return _FieldBinding(reference, 'different_column', True, False, None, None, False)
        captured_row = (kind == 'fact' and not assignments and not metadata['independent_record']
                        and reference['json_pointer'].endswith('/table_text')
                        and publication.table_row(proof_scope, evidence_id=citation['evidence_ref']))
        selected_page_row = captured_row and claim.get('publication_status') == 'supported' and (
            same_document and self.page_identity.identified
            or self.open_shortlist and not definition.get('date_window')
            and (definition.get('order_by_date') and (cells or scope[:1] == ('section',))
                 or metadata['supporting_page'] and scope[:1] == ('section',) and self.page_heading)
            and publication.unique_heading(name, (scope, title_ref), (proof_scope, reference),
                                           native=native, named_row=True))
        # A typed row belongs to its displayed parent. Named comparisons
        # can also bind it by an unambiguous subject on that parent.
        named_detail = (requested_subject and self.page_owner and not assignments and kind == 'fact'
                        and metadata.get('page_detail') and not definition.get('source_labels')
                        and not definition.get('date_window') and (same_document or authored)
                        and (not metadata['listed_url'] or authored))
        attribute = metadata.get('attribute_row') and kind == 'fact' and self.page_owner and not assignments
        page_fact = (page_proof or named_detail or metadata.get('detail_attribute') or attribute or captured_row
                     and not metadata['supporting_page']
                     and (selected_page_row or requested_subject or self.page_owner and (authored or claim.get('source_title_ref'))))
        product_match = (publication.product_match(parent, metadata.get('capture_parent'))
                         if page_fact and not assignments else None)
        row_landing = opened_item_fact = False
        binding_issue = None
        if product_match is False:
            admitted = False
            binding_issue = 'product_conflict'
        elif attribute and proof_source != source and not product_match:
            admitted = not definition.get('date_window') and publication.publisher_destination(
                title_ref, reference, name, native, owner_ref=citation['evidence_ref'])
        elif named_detail or (cited_fact and page_fact and metadata.get('capture_parent') and not self.linked_page
              and not aggregate_table and (authored or product_match or not cells
                  and not _itemized_field_qualifies(definition))):
            binding_issue = publication.citation_issue(
                owner, metadata, claim, self.requested_subjects, name,
                product_match=product_match, selected_parents=self.selected_parents,
                reference=reference, native=native)
            admitted = binding_issue is None
            selected_page_row = captured_row and admitted
        elif (not assignments and not aggregate_table
              and (requested_subject or not same_document and claim.get('source_title_ref'))
              and (kind == 'fact' and metadata.get('detail_attribute')
                   and not definition.get('source_labels') and not definition.get('date_window')
                   or kind == 'source_link' and metadata.get('opened_document_url')
                   and not metadata.get('publisher_collection')
                   and (claim.get('source_title_ref') or proof_scope[:1] == ('publisher_subject',)
                        or same_document and not scope and parent in self.cited_parents)
                   and definition.get('link_authority') in {'publisher', 'item_page'}
                   and claim.get('publication_status') == 'supported')
              and publication.owns_detail(metadata, self.requested_subjects, name,
                                          claim.get('source_title_ref'), reference, native)
              and (not listed_url or kind == 'source_link' and definition.get('link_authority') == 'item_page'
                   and (candidate_destination == listed_url == proof_source
                        and publication.item_landing(source, listed_url, proof_source, native, destination_scope=scope)
                        or _listed_detail_links_to(native, listed_url, proof_source)))):
            admitted = opened_item_fact = True
        elif (not assignments and self.open_shortlist and (scope[:1] in {('sentence',), ('section',)} or cells)
                and kind == 'source_link' and reference['value'] == proof_source
                and publication.displayed_subject(metadata, source, name,
                    publisher_link=definition.get('link_authority') == 'publisher',
                    cited_parent=metadata.get('capture_parent') in self.cited_parents)):
            admitted = opened_item_fact = True
        else:
            cited = (claim.get('publication_status') == 'supported' and citation.get('quote')
                     and not definition.get('date_window') and not definition.get('source_labels')
                     and not _itemized_field_qualifies(definition))
            same_item = selected_page_row or publication.owns_record(
                owner, reference, metadata, native, definition, listed_url=listed_url,
                assigned=bool(assignments), authored=authored and self.open_shortlist, cited=cited,
                requested=requested_subject if self.page_heading else None, name=name)
            if (kind == 'source_link' and proof_source == source
                    and (target := metadata['listed_url']) and target == reference['value']
                    and (not assignments or target in self.allowed_destinations)
                    and (same_item or research_title_occurs(name, metadata.get('link_label')))):
                self.linked_destinations[target] = None
            # A publisher's exact entity ID can span pages. Keep the
            # section's own scope so a named sibling still stays separate.
            shared_subject = scope[:1] == ('publisher_subject',) and scope == metadata.get('parent_subject')
            # The admitted node carries its own destination irrespective of
            # whether the browser displayed it as a link, section or row.
            landing = (not assignments and not same_item and listed_url is not None
                       and scope[:1] in {('section',), ('event',), ('linked_listing',), ('listing_item',)}
                       and publication.item_landing(source, listed_url, proof_source, native,
                           destination_scope=scope if (kind == 'fact' and candidate_destination == listed_url
                                             and not metadata['independent_record']
                                             and not metadata.get('publisher_collection')) else None))
            row_landing = (landing and scope[:1] == ('listing_item',) and bool(candidate_destination)
                           and not metadata['supporting_page'] and not metadata['independent_record'])
            if (not same_item and kind == 'fact' and proof_scope[:1] == ('section',)
                    and (shared_subject or (row_landing and requested_subject) or not scope or cells
                         or (scope[:1] == ('publisher_subject',) and proof_source == source
                             and metadata.get('detail_attribute')))
                    and (metadata['listed_url'] in {None, proof_source}
                         or same_document and self.document_title and requested_subject and not assignments
                         and not metadata['supporting_page'] and not metadata['independent_record']
                         and same_publisher(source, metadata['listed_url'])
                         and requested_names(self.requested_subjects, reference['value']) == [requested_subject])
                    and (shared_subject or requested_subject and not assignments and not cells or
                         same_document)):
                section = _pointer(native[reference['invocation_id']].output, proof_scope[2])
                if cells:
                    same_item = section.get('title') == name and name in cells.values()
                elif self.binding:
                    same_item = research_title_occurs(self.binding['title'], section.get('title'))
                else:
                    named_in_section = publication.section_owners(section, self.requested_subjects)
                    if named_in_section:
                        same_item = named_in_section == [requested_subject]
                    else:
                        same_item = shared_subject or (same_document and self.document_title and (
                            metadata.get('detail_attribute')
                            or self.plan.get('articles_as_items') and metadata.get('article_section')))
                    if (not same_item and not requested_subject and not metadata['listed_url']
                            and title_ref['json_pointer'].endswith(('/document_title', '/primary_heading', '/observed_title'))):
                        same_item = publication.page_field(reference, native, label)
            page_field = (not assignments and not same_item and kind == 'fact' and proof_source != source
                          and proof_scope[:1] == ('section',) and not metadata['independent_record']
                          and not metadata['supporting_page'] and not definition.get('source_labels')
                          and publication.page_field(reference, native, label))
            # Only a listing row can also establish that its detail page opened.
            linked_fact = False
            if not same_item or proof_scope[:1] == ('listing_item',):
                linked_fact, opened_row = publication.linked_fact(
                    reference, metadata, source, native, selected=self.linked_page,
                    infer=not assignments and not self.has_subject_link and kind == 'fact',
                    page_heading=self.page_heading and scope[:1] in {(), ('publisher_subject',)},
                    item_page=self.page_identity.identified)
                self.opened_item_page |= opened_row
            opened_item_fact = (not same_item and (page_field or proof_scope[:1] in {(), ('publisher_subject',)})
                                and (row_landing if scope[:1] == ('listing_item',) else landing))
            # A captured selection can scope a synthesis to its own table row.
            if (aggregate_table and definition.get('presentation') == 'synthesis' and claim.get('statement')
                    and title_ref['value'] in cells.values()
                    and publication.table_row(scope, evidence_id=claim['evidence']['evidence_ref'])):
                reference = {**reference, 'value': '\t'.join(cells.values()), 'offset': scope[2]}
                aggregate_table = False
                same_item = True
            self.unscoped_table_claim |= aggregate_table
            admitted = not aggregate_table and (
                assignments.owns(self.binding, source, metadata, same_record=same_item, parent=parent,
                                 page=self.page_owner, reference=reference, native=native, kind=kind)
                if assignments else same_item or linked_fact or opened_item_fact)
            if (not admitted and not assignments and not aggregate_table and kind == 'fact'
                    and not (listed_url and metadata['independent_record'])):
                named_passage = publication.cited_passage(
                    owner, reference, metadata, name, native, definition, claim,
                    subjects=self.requested_subjects, page_field=page_field, publisher_home=self.publisher_home,
                    cited_model=bool(cited and cells and metadata['supporting_page']))
                admitted = named_passage
            if not admitted and not assignments and not aggregate_table and proof_source != source:
                unscoped = not proof_scope or page_field
                publisher = scope[:1] == ('publisher_subject',)
                if kind == 'fact' and not (listed_url and metadata['independent_record']):
                    labels = definition.get('source_labels')
                    if (not listed_url and (not labels or
                            self.opened_item_page and not proof_scope and claim.get('source_form') == 'prose')):
                        admitted = publication.detail_page_fact(
                            claim.get('source_title_ref'), claim['evidence']['evidence_ref'], self.evidence_name, native,
                            page_field=page_field, subjects=self.requested_subjects,
                            allow_title=not labels and unscoped and (
                                not publisher or self.publisher_home or requested_subject is not None),
                            source=source if self.opened_item_page else None)
                    linked_owner = (not scope and self.page_heading and not labels
                                    and proof_scope[:1] == ('publisher_subject',)
                                    and urldefrag(proof_scope[1]).url == proof_source)
                    if (not admitted and (not proof_scope or linked_owner) and not metadata['supporting_page']
                            and not metadata['independent_record']
                            and (not scope or title_ref['json_pointer'].endswith('/table_text')
                                 or publisher and urldefrag(scope[1]).url == source)):
                        admitted = publication.publisher_destination(
                            title_ref, reference, name, native,
                            owner_ref=claim['evidence']['evidence_ref'] if linked_owner else None)
                elif (kind == 'source_link' and not publisher and unscoped and reference['value'] == proof_source
                      and definition.get('link_authority') in (None, 'publisher')):
                    admitted = publication.publisher_destination(
                        title_ref, reference, name if scope or definition.get('link_authority') else label, native)
            # Preserve the selected record on a publisher's own directory.
            # A home page link alone cannot identify an individual branch.
            if (self.publisher_home and kind == 'fact' and not claim.get('statement')
                    and metadata.get('detail_attribute') and not metadata.get('parent_subject')
                    and len(proof_scope) == 4 and not definition.get('source_labels')
                    and (proof_source == source or publication.publisher_destination(
                        title_ref, reference, name, native))):
                section = _pointer(native[reference['invocation_id']].output, proof_scope[2])
                heading = _excerpt_id(reference['receipt'], proof_scope[2] + '/title', None, section['title'])
                if publication.read({'evidence_ref': heading}, native):
                    selected_section = section['title']
                    admitted = True
        if not admitted:
            rejection = ('whole_table' if aggregate_table else 'different_source'
                         if proof_source != source else 'different_record')
            if self.trace:
                # Scope kinds only. Never persist passages, URLs or receipt identifiers.
                item_kind = 'table' if title_ref['json_pointer'].endswith('/table_text') else next(iter(scope), 'page')
                proof_kind = 'table' if reference['json_pointer'].endswith('/table_text') else next(iter(proof_scope), 'page')
                if item_kind == 'listing_item' and proof_source != source:
                    rejection = ('assigned_source' if assignments else 'no_destination' if not candidate_destination
                                 else 'collection_or_article' if metadata['supporting_page']
                                 else 'independent_record' if metadata['independent_record']
                                 else 'unmatched_landing' if not row_landing else 'unmatched_section')
                self.stats.rejected_scopes[definition['id'], rejection, item_kind, proof_kind] += 1
                self.stats.rejected_bindings[definition['id'], same_document, bool(captured_row),
                                  bool(claim.get('source_title_ref')), bool(metadata.get('opened_document_url')),
                                  bool(metadata['supporting_page']), product_match is False, binding_issue or rejection] += 1
        return _FieldBinding(reference, rejection, same_document, opened_item_fact,
                             captured_row if selected_page_row else None, selected_section, named_passage)

    def opened_link(self, relation, metadata, claim, field, definition, projected, retained_fields, listing_pages):
        """Project the selected destination without reselecting its owner."""
        reference = relation.reference
        proof_source, value = metadata['source'], reference['value']
        source, scope = self.owner.source, self.owner.scope
        rejection = None
        direct = value == proof_source == source
        authority = definition.get('link_authority')
        # An explicitly requested page can cite itself. It cannot
        # confer the separate publisher role on a supporting URL.
        if (direct and relation.same_document and (
                authority == 'item_page' and self.plan.get('one_item_per_explicit_url')
                and metadata.get('opened_document_url')
                or self.plan.get('articles_as_items') and self.page_owner and metadata.get('supporting_page')
                and not metadata.get('publisher_collection'))):
            authority = 'supporting_source'
            field = replace(field, link_authority=authority)
        supported = claim.get('publication_status') == 'supported'
        self.has_candidate_page_ref |= direct and (authority == 'publisher' or
            scope[:1] == ('publisher_subject',) and authority == 'item_page' and supported)
        # A publisher can mark its own linked detail page as an
        # article. The listing, landing and displayed title must agree.
        if (authority == 'item_page' and supported and relation.opened_item_fact and not self.assignments
                and value == proof_source == self.listed_url and same_publisher(source, value)
                and self.publication.linked_article_title(metadata, self.name, reference, self.native)):
            field = replace(field, value=value, source_url=proof_source)
        elif authority in {'publisher', 'item_page'} and metadata.get('supporting_page'):
            rejection = 'supporting_source'
        elif value != proof_source:
            rejection = 'not_opened_source_url'
        elif claim.get('publication_status') != 'partial':
            if (direct and authority == 'item_page' and supported and relation.same_document
                    and self.page_identity.owns_url(claim.get('source_title_ref'))):
                self.opened_item_page |= bool(metadata.get('opened_document_url') and (
                    self.page_identity.heading or any(f.kind == 'fact' and f.value and
                        (f.source_url == source or (f.source_url, source) in listing_pages)
                        for f in (*projected, *retained_fields))))
            if authority != 'item_page' or relation.opened_item_fact or direct and self.opened_item_page:
                field = replace(field, value=value, source_url=proof_source)
            else:
                rejection = 'item_page_unconfirmed'
        return field, rejection

    def captured_link(self, claim, field, definition, projected, opened_destinations):
        """Use the captured destination first. A conflicting or partial submission stays explicit."""
        if definition.get('link_authority') != 'item_page' or claim.get('publication_status') not in (None, 'supported'):
            return None
        source, scope, title, _, target, _ = self.owner
        if self.opened_item_page and not claim:
            return replace(field, value=source, source_url=source), None
        listing = ((replace(field, included_in_listing=True), None)
                   if not claim and self.listed_url and not definition.get('required', True) else None)
        if (not self.source_allowed or not target or target == source or 'offset' in title
                or scope[:1] not in {('section',), ('linked_listing',), ('listing_item',)}
                or _itemized_field_qualifies(definition)):
            return listing
        if self.assignments and target not in self.allowed_destinations and not any(
                f.kind == 'fact' and f.value and f.source_url == source for f in projected):
            return listing
        reference = opened_destinations.get((source, target))
        if not reference and (claim or title['value'] != self.requested_subject):
            return listing
        self.listed_url = target
        return replace(field, value=target, source_url=source, included_in_listing=True), reference
