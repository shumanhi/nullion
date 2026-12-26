"""Extract bounded facts from structured markup in the current browser capture."""
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from urllib.parse import urldefrag, urljoin, urlsplit

from nullion.html_source_reads import json_ld_records
from nullion.redaction import redact_text


def _scalar(value):
    if type(value) not in (str, int, float):
        return ""
    return " ".join(redact_text(str(value)).split())


_EVENT_TYPES = {
    'Event', 'BusinessEvent', 'ComedyEvent', 'DanceEvent', 'EducationEvent',
    'ExhibitionEvent', 'Festival', 'FoodEvent', 'LiteraryEvent', 'MusicEvent',
    'ScreeningEvent', 'SocialEvent', 'SportsEvent', 'TheaterEvent', 'VisualArtsEvent',
}
_ARTICLE_TYPES = {'Article', 'NewsArticle', 'BlogPosting', 'LiveBlogPosting'}
EVENT_DATE_LABEL = 'Event date'
CREATION_DATE_LABEL = 'Creation date'
PUBLICATION_DATE_LABEL = 'Publication date'
EVENT_PERIOD_LABEL = 'Event date range'
EVENT_LOCATION_LABEL = 'Location'


def _event_iso_date(value):
    value = _scalar(value)
    try:
        day = datetime.fromisoformat(value).date() if value[10:11] in {'T', ' '} else date.fromisoformat(value)
    except ValueError:
        return '', None
    return value, day


def _event_venue(location, entities):
    if not isinstance(location, dict):
        return ''
    if not location.get('name') and isinstance(reference := location.get('@id'), str):
        matches = [row for row in entities if isinstance(row, dict)
                   and row is not location and row.get('@id') == reference]
        if len(matches) == 1:
            location = {**location, **matches[0]}
    address = location.get('address', location)
    address = address if isinstance(address, dict) else {}
    name = _scalar(location.get('name'))
    locality = _scalar(address.get('addressLocality')).casefold()
    # Place names sometimes repeat the postal locality and append an alias.
    base_name = name.partition('(')[0].strip().casefold()
    kinds = location.get('@type')
    kinds = kinds if isinstance(kinds, list) else [kinds]
    locality_only = any(
        isinstance(kind, str) and kind.rsplit('/', 1)[-1] in {'City', 'State', 'Country', 'AdministrativeArea'}
        for kind in kinds
    ) or bool(locality and base_name in {locality, f'{locality} city'})
    return (name if name and not locality_only else _scalar(address.get('streetAddress')))[:180]


def _has_type(kinds, names):
    kinds = kinds if isinstance(kinds, list) else [kinds]
    return any(isinstance(kind, str) and kind.removeprefix('https://schema.org/')
               .removeprefix('http://schema.org/') in names for kind in kinds)


def _event_attributes(entity, entities):
    if not _has_type(entity.get('@type'), _EVENT_TYPES):
        return None
    start, first_day = _event_iso_date(entity.get('startDate'))
    _, last_day = _event_iso_date(entity.get('endDate'))
    period = f'{first_day} – {last_day}' if first_day and last_day and first_day <= last_day else ''
    return start, _event_venue(entity.get('location'), entities), period


def _event_fields(attributes):
    start, venue, period = attributes
    return {label: value for label, value in ((EVENT_DATE_LABEL, start), (EVENT_LOCATION_LABEL, venue),
                                             (EVENT_PERIOD_LABEL, period)) if value}


def _markup_entities(records):
    for record in records:
        graph = record.get('@graph')
        entities = graph if isinstance(graph, list) else (record,)
        for entity in entities:
            if isinstance(entity, dict):
                yield entity, entities


def _structured_url(page, value):
    if isinstance(value, str) and value.strip() and redact_text(value) == value:
        try:
            return urldefrag(urljoin(page, value)).url
        except ValueError:
            return None
    return None


def _offer_price(offer):
    amount = _scalar(offer.get('price'))
    currency = _scalar(offer.get('priceCurrency'))
    if not (0 < len(amount) <= 24 and len(currency) == 3
            and currency.isascii() and currency.isalpha() and currency.isupper()):
        return ''
    try:
        price = Decimal(amount)
    except InvalidOperation:
        return ''
    return f'{currency} {amount}' if price.is_finite() and price >= 0 else ''


def _linked_event_record(page, entity, attributes, heading_links):
    from nullion.search_coverage import public_source_url

    title = _scalar(entity.get('name'))
    if not title or len(title) > 180 or not attributes[0]:
        return None
    offer = entity.get('offers')
    offer = offer if isinstance(offer, dict) else {}
    # An offer fallback must point to the exact same visibly titled event
    # anchor. A similarly named item or a checkout-only URL is insufficient.
    destination = _structured_url(page, entity.get('url') or offer.get('url'))
    if (destination == page or not public_source_url(destination)
            or (destination, title.casefold()) not in heading_links):
        return None
    values = {**_event_fields(attributes),
              'Price': _offer_price(offer), 'Description': _scalar(entity.get('description'))[:180]}
    return {'title': title, 'url': destination,
            'fields': [{'label': label, 'value': value} for label, value in values.items() if value]}


_SCHEMA_ORG_CONTEXT = {
    '@context': {
        '@vocab': 'https://schema.org/',
        'mainEntity': {'@type': '@id'},
        'mainEntityOfPage': {'@type': '@id'},
        'url': {'@type': '@id'},
    },
}


def _captured_page_identity(records, page):
    """Expand only captured JSON-LD and its locally known Schema.org context."""
    from pyld import jsonld
    from nullion.search_coverage import public_source_url

    def load_context(url, options=None):
        if url.rstrip('/') not in {'http://schema.org', 'https://schema.org'}:
            raise jsonld.JsonLdError('Remote contexts are unavailable for captured pages', 'jsonld.LoadDocumentError')
        return {'documentUrl': url, 'contextUrl': None, 'document': _SCHEMA_ORG_CONTEXT}

    def linked(entity, key):
        for scheme in ('https', 'http'):
            for reference in entity.get(f'{scheme}://schema.org/{key}', ()):
                if identity := reference.get('@id'):
                    yield identity

    subjects = set()
    embedded_media = set()
    product_types = {f'{scheme}://schema.org/{name}' for scheme in ('http', 'https')
                     for name in ('Product', 'ProductGroup')}
    article_types = {f'{scheme}://schema.org/{name}' for scheme in ('http', 'https')
                     for name in _ARTICLE_TYPES}
    root = urlsplit(page)
    home_urls = {root._replace(path=path).geturl() for path in ('', '/')} if (
        root.path in ('', '/') and not root.query) else set()
    organizations, sites = [], []
    home_types = {f'{scheme}://schema.org/{kind}': owners for scheme in ('http', 'https')
                  for kind, owners in (('Organization', organizations), ('LocalBusiness', organizations), ('WebSite', sites))}
    products, locations = [], []
    product_names = set()
    collection = article = False
    container_members = set()
    search_results = False
    page_container = False
    for block, record in enumerate(records):
        try:
            graph = jsonld.flatten(record, options={'base': page, 'documentLoader': load_context})
        except (jsonld.JsonLdError, RecursionError):
            continue
        def subject_key(identity):
            return (block, identity) if identity.startswith('_:') else identity

        by_id = {entity['@id']: entity for entity in graph}
        variants = {key for group in graph if product_types.intersection(group.get('@type', ()))
                    for key in linked(group, 'hasVariant')}
        for entity in graph:
            identity = entity['@id']
            # FAQ and search pages can identify themselves by a fragment
            # rather than the canonical page URL. Keep their individual
            # records available while excluding the container heading.
            types = entity.get('@type', ())
            search = bool({'https://schema.org/SearchResultsPage', 'http://schema.org/SearchResultsPage'}.intersection(types))
            if search or {'https://schema.org/FAQPage', 'http://schema.org/FAQPage'}.intersection(types):
                # A blank FAQ node with no page reference describes embedded
                # questions. It cannot claim the entire captured document.
                page_container |= (search or not identity.startswith('_:')
                                   or bool(list(linked(entity, 'url'))) or bool(list(linked(entity, 'mainEntityOfPage'))))
                search_results |= search
                container_members.update(subject_key(key) for key in linked(entity, 'mainEntity'))
                continue
            owns_page = any(_structured_url(page, link) == page for link in linked(entity, 'mainEntityOfPage'))
            if owns_page:
                if {'https://schema.org/VideoObject', 'http://schema.org/VideoObject'}.intersection(types):
                    embedded_media.add(subject_key(identity))
                subjects.add(subject_key(identity))
            product = product_types.intersection(types)
            if product:
                for scheme in ('https', 'http'):
                    product_names.update(_scalar(value.get('@value'))
                                         for value in entity.get(f'{scheme}://schema.org/name', ()))
            if identity in variants and product and not tuple(linked(entity, 'url')):
                # A variant may publish its exact destination only on its
                # Offer. Keep the query string that distinguishes variants.
                offers = [by_id[key] for key in linked(entity, 'offers') if key in by_id]
                if any(set(linked(offer, 'url')) == {page} for offer in offers):
                    entity[min(product).rsplit('/', 1)[0] + '/url'] = [{'@id': page}]
            destinations = set(linked(entity, 'url'))
            # A branch can have a more specific Schema.org type than LocalBusiness.
            # Retain it only with a page binding, never by a similar title.
            location_kind = next((kind for kind in types if kind.startswith(('http://schema.org/', 'https://schema.org/'))
                                  and (kind.endswith('/LocalBusiness') or
                                       kind.rsplit('/', 1)[0] + '/address' in entity)), None)
            if location_kind and not product and (not destinations or destinations <= ({page} | home_urls)):
                locations.append((subject_key(identity), graph, location_kind, bool(destinations) or identity == page))
            elif home_urls and destinations and destinations <= home_urls:
                if kind := next((kind for kind in types if kind in home_types), None):
                    home_types[kind].append((subject_key(identity), graph, kind, True))
            # An article can embed its page as an unnamed record that carries the URL.
            # A teaser that names its own address belongs to another page.
            embeds_page = not (owns_page or destinations) and bool(article_types.intersection(types)) and any(
                set(linked(by_id[link], 'url')) == {page}
                for link in linked(entity, 'mainEntityOfPage') if link.startswith('_:') and link in by_id)
            if (owns_page or embeds_page or identity == page or page in destinations
                    or home_urls.intersection(destinations)):
                if article_types.intersection(types):
                    # The subject of an article is not the article's destination.
                    article = True
                    continue
                subjects.update(subject_key(key) for key in linked(entity, 'mainEntity'))
                # PyLD resolves relative @ids against the opened page. A Product
                # can identify that page without repeating its ID as schema:url.
                if product and (destinations == {page} or (not destinations and identity == page)):
                    products.append((subject_key(identity), graph, min(product), True))
                collection |= any(kind in {'https://schema.org/CollectionPage', 'http://schema.org/CollectionPage'}
                                  for kind in entity.get('@type', ()))
    # A standalone product can declare its own URL without a separate
    # WebPage or @id. Only that URL can leave the graph, never a blank ID.
    subjects.difference_update(container_members)
    # A promotional video can also declare mainEntityOfPage. A single
    # page-bound Product still owns its attributes, never the video's.
    if len(products) == 1 and products[0][0] in subjects:
        subjects.difference_update(embedded_media)
    # A page-level group can share its URL with its child variants.
    # Keep explicit mainEntity assignments ahead of page identity.
    if not subjects and any(row[0] == page for row in products):
        products = [row for row in products if row[0] == page]
    # FAQ questions are secondary when PyLD identifies one page-bound
    # product or location. Never override search results or a collection.
    bound_records = products or [row for row in locations if row[3]]
    if len(bound_records) == 1 and not search_results and bound_records[0][0] not in container_members:
        container_members.clear()
    framed_owner = None
    # Prefer an explicit mainEntity over other records on the same page.
    # A site-wide publisher alone cannot identify an interior page.
    candidates = ([row for row in products + locations if row[0] in subjects] if subjects else
                  bound_records or organizations or sites)
    if len(candidates) == 1 and not (collection or article or container_members):
        key, graph, kind, _ = candidates[0]
        if not subjects or subjects == {key}:
            context = {**_SCHEMA_ORG_CONTEXT['@context'], '@vocab': kind.rsplit('/', 1)[0] + '/'}
            frame = {'@context': context, '@type': kind, 'url': {'@embed': '@never'}}
            if isinstance(key, str):
                frame['@id'] = key
            try:
                framed = jsonld.frame(graph, frame, options={'documentLoader': load_context})
            except (jsonld.JsonLdError, RecursionError):
                framed = {}
            owners = [entity for entity, _ in _markup_entities([framed])
                      if entity.get('@type') and (entity.get('@id') == key or
                          (isinstance(key, tuple) and not entity.get('@id') and
                           (_structured_url(page, entity.get('url')) in ({page} | home_urls)
                            or (subjects == {key} and 'url' not in entity))))]
            if len(owners) == 1:
                framed_owner, = owners
                subjects = {page if isinstance(key, tuple) else key}
    subjects = {identity for identity in subjects if isinstance(identity, str)
                and public_source_url(identity) and len(identity) <= 500}
    collection |= page_container and len(container_members) > 1 and not subjects
    role = 'publisher_collection' if collection else 'publisher_article' if article else None
    # A canonical product URL may differ from the opened URL. A matching
    # rendered name can identify the heading, never transfer URL ownership.
    name = next(iter(product_names)) if len(product_names) == 1 and not role else None
    return (next(iter(subjects)) if len(subjects) == 1 and not role else None), role, framed_owner, name


def captured_page_evidence(markup, page_url, links=()):
    """Keep page attributes and distinct, visibly linked event records."""
    fields, ratings_by_name, events, linked = {}, {}, set(), {}
    event_names = set()
    categories = {}
    page = urldefrag(page_url).url
    heading_links = {(_structured_url(page, link.get('url')), _scalar(link.get('text')).casefold())
                     for link in links if isinstance(link, dict) and link.get('heading_link') is True}
    records = tuple(
        record for block in markup if isinstance(block, str)
        for record in json_ld_records(block, page_url=page) if isinstance(record, dict)
    )
    subject_id, role, framed_owner, product_name = _captured_page_identity(records, page)
    subject_fields, offer_fields = {}, {}
    for entity, entities in _markup_entities((*records, framed_owner) if framed_owner else records):
        event = _event_attributes(entity, entities)
        if event is not None and (row := _linked_event_record(page, entity, event, heading_links)):
            if linked.setdefault(row['url'], row) != row:
                linked[row['url']] = None
        if framed_owner is not None and entity is not framed_owner:
            continue
        raw_identity = entity.get('@id')
        identity = subject_id if entity is framed_owner else None
        if subject_id and framed_owner is None and isinstance(raw_identity, str) and raw_identity:
            try:
                identity = urljoin(page, raw_identity)
            except ValueError:
                pass
        if identity is not None and identity == subject_id:
            subject_values = {'Name': _scalar(entity.get('name')), 'Model': _scalar(entity.get('model')),
                              'SKU': _scalar(entity.get('sku'))}
            if isinstance(address := entity.get('address'), dict):
                subject_values['Address'] = ', '.join(filter(None, (_scalar(address.get(key)) for key in (
                    'streetAddress', 'addressLocality', 'addressRegion', 'postalCode'))))
            else:
                subject_values['Address'] = _scalar(address)
            subject_values['Phone'] = _scalar(entity.get('telephone'))
            subject_values['MPN'] = _scalar(entity.get('mpn'))
            for key in ('gtin', 'gtin8', 'gtin12', 'gtin13', 'gtin14'):
                code = _scalar(entity.get(key))
                if code.isascii() and code.isdecimal() and len(code) in (8, 12, 13, 14):
                    subject_fields.setdefault('GTIN', set()).add(code.zfill(14))
            # PyLD embeds the selected product's linked offer. A collection,
            # aggregate or another variant's destination has no single price.
            offer = entity.get('offers')
            if (entity is framed_owner and entity.get('@type') == 'Product'
                    and isinstance(offer, dict) and _scalar(offer.get('@type')).casefold() == 'offer'
                    and ('url' not in offer or _structured_url(page, offer['url']) == page)):
                status = offer.get('availability')
                availability = _scalar(status.get('@id') if isinstance(status, dict) else status)
                offer_fields['Availability'] = availability.removeprefix('https://schema.org/').removeprefix('http://schema.org/')
                offer_fields['Price'] = _offer_price(offer)
            for label, value in subject_values.items():
                if value:
                    subject_fields.setdefault(label, set()).add(value[:180])
        if subject_id and identity != subject_id:
            continue
        if _structured_url(page, entity.get('url')) != page:
            continue
        if event is not None:
            events.add(event)
            event_names.add(_scalar(entity.get('name'))[:180])
        for key, label in (("description", "Description"), ("datePublished", PUBLICATION_DATE_LABEL),
                           ("dateCreated", CREATION_DATE_LABEL)):
            if value := _scalar(entity.get(key)):
                fields.setdefault(label, value[:180])
        for key in ("genre", "category"):
            value = entity.get(key)
            for kind in value if isinstance(value, list) else (value,):
                if kind := _scalar(kind):
                    categories.setdefault(kind)
        rating = entity.get("aggregateRating")
        if not isinstance(rating, dict):
            continue
        score = _scalar(rating.get("ratingValue"))
        if not score:
            continue
        name = _scalar(rating.get("name")) or "Aggregate rating"
        best = _scalar(rating.get("bestRating"))
        count = _scalar(rating.get("reviewCount"))
        ratings = _scalar(rating.get("ratingCount"))
        score = f"{score} out of {best}" if best else score
        if count:
            score = f"{score} from {count} reviews"
        elif ratings:
            score = f"{score} from {ratings} ratings"
        ratings_by_name.setdefault(name[:80], score[:180])
    event_fields = _event_fields(next(iter(events))) if len(events) == 1 else {}
    own_fields = {label: next(iter(values)) for label, values in subject_fields.items() if len(values) == 1}
    # Preserve existing facts when an offer is present. The shared document
    # projection accounts for these fields against the same packet budget.
    attributes = dict(list({**event_fields, **own_fields, **ratings_by_name, **fields}.items())[:6])
    attributes.update({k: v for k, v in offer_fields.items() if v and len(v) <= 180})
    if categories:
        attributes['Category'] = ', '.join(categories)[:180]
    metadata = [{"label": key, "value": value} for key, value in attributes.items()]
    # Say which event the date belongs to, so another item cannot borrow it.
    if len(event_names) == 1 and (event_name := next(iter(event_names))):
        for row in metadata:
            if row["label"] == EVENT_DATE_LABEL:
                row["event_name"] = event_name
    return metadata, [row for row in linked.values() if row is not None][:6], subject_id, role, product_name


def followed_page_event(markup, page_url):
    """The one named event declared at the page's address without its query, or None.

    A followed link often adds a query, such as `?aff=search`, that the event leaves out of its
    own address. The query can also pick another item, so this is no fact of the page. It may
    only confirm a day that the page shows for that event.
    """
    page = urldefrag(page_url).url
    plain, found = page.partition('?')[0], set()
    if plain == page:
        return None
    records = tuple(record for block in markup if isinstance(block, str)
                    for record in json_ld_records(block, page_url=page) if isinstance(record, dict))
    for entity, entities in _markup_entities(records):
        event = _event_attributes(entity, entities)
        address = event and _structured_url(page, entity.get('url'))
        if address == page:
            return None
        if address == plain:
            found.add((event[0], _scalar(entity.get('name'))[:180]))
    (start, name), = found if len(found) == 1 else ((None, None),)
    return {'start': start, 'name': name} if start and name else None


def article_publication_date(page_url, claims):
    """The publication date that an opened article declares for itself, or None when its claims disagree.

    `claims` holds the type, addresses and date of each dated JSON-LD entity, and the
    page's published-time tags.
    """
    page, values = urldefrag(page_url).url, list(claims.get('tags') or ())
    for row in claims.get('entities') or ():
        links = [link for key in ('url', 'page') if (link := row.get(key))]
        # A fragment names a part of the page. Another address names another article.
        if links and _has_type(row.get('type'), _ARTICLE_TYPES) and all(
                '#' not in link and _structured_url(page, link) == page for link in links):
            values.append(row['datePublished'])
    days = set()
    for value in values:
        value, day = _event_iso_date(value)
        # Year 1 and similar placeholders are not dates.
        if day is None or not 1900 <= day.year <= 2200:
            return None
        stamp = datetime.fromisoformat(value) if len(value) > 10 else None
        days.add(stamp.astimezone(timezone.utc).date() if stamp and stamp.tzinfo else day)
    return _scalar(values[0]) if len(days) == 1 else None


def captured_page_metadata(markup, page_url):
    """Return attributes attached to the captured URL, without following links."""
    return captured_page_evidence(markup, page_url)[0]
