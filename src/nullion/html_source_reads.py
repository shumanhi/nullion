"""Extract document text and references with Parsel."""


def linked_asset_references(content: str):
    from parsel import Selector

    for element in Selector(text=content, type="html").css("img, source, video, audio, link, script"):
        for name, value in element.attrib.items():
            if not value:
                continue
            if name in {"src", "href", "poster"}:
                yield value
            elif name == "srcset":
                yield from (option.split()[0] for option in value.split(",") if option.strip())


def image_sources(document):
    """Keep the image element count even if some images have no source."""
    return [element.attrib.get("src", "") for element in document.css("img")]


def page_asset_sources(document):
    """Name the stylesheets and scripts a page loads. Navigation links are not dependencies."""
    sheets = [element.attrib.get("href", "") for element in document.css("link")
              if "stylesheet" in element.attrib.get("rel", "").lower().split()]
    return [source for source in (*sheets, *(element.attrib.get("src", "") for element in document.css("script")))
            if source]


def html_image_sources(content: str) -> list[str]:
    """Return literal img sources from a captured HTML document."""
    from lxml import etree
    from parsel import Selector

    try:
        return [source.strip() for source in image_sources(Selector(text=content, type="html")) if source.strip()]
    except (etree.LxmlError, ValueError):
        return []


_VISIBLE_TEXT = (
    "//text()[not(ancestor::*[local-name()='head' or local-name()='script' or local-name()='style'"
    " or local-name()='template' or local-name()='noscript'])]"
)


def report_document(content: str):
    """Apply HTML5 body construction to generated reports, including omitted body tags."""
    import html5lib
    from parsel import Selector

    tree = html5lib.parse(content, treebuilder="lxml", namespaceHTMLElements=False)
    return Selector(root=tree.getroot(), type="html")


def visible_text_parts(document, *, exclude_svg: bool = False, body_only: bool = False):
    query = (".//body" if body_only else ".") + _VISIBLE_TEXT
    query = query + "[not(ancestor::*[local-name()='svg'])]" if exclude_svg else query
    return [part for part in document.xpath(query).getall() if part.strip()]


def visible_text(content: str, *, exclude_svg: bool = False) -> str:
    from parsel import Selector

    return " ".join(visible_text_parts(Selector(text=content, type="html"), exclude_svg=exclude_svg))


def html_anchor_destinations(content: str, source_url: str):
    """Yield link targets from a captured HTML body without fetching them."""
    from urllib.parse import urljoin

    from lxml import etree
    from parsel import Selector

    try:
        document = Selector(text=content, type="html")
    except (etree.LxmlError, ValueError):
        return
    base_href = document.xpath("string((//head/base[@href])[1]/@href)").get()
    try:
        base_url = urljoin(source_url, base_href) if base_href else source_url
    except ValueError:
        base_url = source_url
    for href in document.xpath(
        "//body//a[@href and not(ancestor::template or ancestor::noscript or ancestor-or-self::*[@hidden])]/@href"
    ).getall():
        href = href.strip()
        if href and not href.startswith("#"):
            try:
                yield urljoin(base_url, href)
            except ValueError:
                continue



def json_ld_records(markup, *, page_url):
    """Extract publisher JSON-LD from bounded captured markup without fetching the page."""
    import extruct
    from lxml import etree

    try:
        parsed = extruct.extract(markup, base_url=page_url, syntaxes=["json-ld"], errors="ignore")
    except (etree.LxmlError, ValueError, RecursionError):
        return ()
    return parsed.get("json-ld", ())


def publisher_open_graph(markup):
    """Read the page type and source label together from captured Open Graph metadata."""
    import extruct
    from lxml import etree

    try:
        records = extruct.extract(markup, syntaxes=['opengraph'], errors='ignore').get('opengraph', ())
    except (etree.LxmlError, ValueError, RecursionError):
        return False, None
    properties = [pair for record in records for pair in record.get('properties', ())]
    types = {value for key, value in properties if key == 'og:type'}
    names = {value.strip() for key, value in properties if key == 'og:site_name' and isinstance(value, str)}
    name = names.pop() if len(names) == 1 else None
    return types == {'article'}, name if name and len(name) <= 100 and name.isprintable() else None
