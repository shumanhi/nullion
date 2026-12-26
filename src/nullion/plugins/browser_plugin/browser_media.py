"""Extract public image candidates without opening pages or downloading media."""

from functools import lru_cache
import re

from nullion.html_source_reads import json_ld_records


_IMG_URL_FIELDS = (
    "src", "data-src", "data-original", "data-lazy-src", "data-image", "data-image-src",
    "data-full-src", "data-large-src", "data-original-src", "data-media-url", "data-thumb", "data-thumbnail",
)
_SRCSET_FIELDS = ("srcset", "data-srcset", "data-lazy-srcset")
_IMAGE_METADATA = {"og:image", "og:image:url", "twitter:image", "twitter:image:src"}
_CSS_URL = re.compile(r"url\(([^)]+)\)", re.IGNORECASE)


@lru_cache(maxsize=1)
def _media_schema():
    from crawl4ai import JsonXPathExtractionStrategy

    attributes = [{"name": field, "type": "attribute", "attribute": field}
                  for field in ("alt", "title", "width", "height", "style")]
    groups = {
        "img": (*_IMG_URL_FIELDS, *_SRCSET_FIELDS),
        "source": _SRCSET_FIELDS,
        "meta": ("property", "name", "content"),
        "link": ("rel", "href"),
        "script": ("type",),
    }
    attributes.extend(
        {"name": f"{tag}_{field}", "type": "attribute", "attribute": field, "selector": f"./self::{tag}"}
        for tag, fields in groups.items() for field in fields
    )
    return JsonXPathExtractionStrategy({
        "name": "Public image candidates in publisher order",
        "baseSelector": "//*[@style] | //img | //source | //meta[@content] | //link[@href][@rel] | //script[@type]",
        "baseFields": [*attributes, {"name": "structured_markup", "type": "html", "selector": "./self::script"}],
        "fields": [],
    })


def _structured_image_urls(value, *, image_context=False):
    if isinstance(value, str):
        if image_context:
            yield value
    elif isinstance(value, list):
        for entry in value:
            yield from _structured_image_urls(entry, image_context=image_context)
    elif isinstance(value, dict):
        kinds = value.get("@type")
        kinds = [kinds] if isinstance(kinds, str) else kinds if isinstance(kinds, list) else ()
        image_object = image_context or any(isinstance(kind, str) and kind.rsplit("/", 1)[-1] == "ImageObject"
                                            for kind in kinds)
        for key, entry in value.items():
            field = key.lower()
            image_field = (field in {"image", "thumbnail", "thumbnailurl"}
                           or image_object and field in {"url", "contenturl"})
            if image_field or isinstance(entry, (dict, list)):
                yield from _structured_image_urls(entry, image_context=image_field)


def image_candidates_from_html(html, *, page_url=None):
    from crawl4ai.content_scraping_strategy import parse_srcset
    from parsel import Selector

    from nullion.tools import _browser_image_url

    rows = _media_schema().extract(page_url or "", html)
    candidates = []

    def append(value, role, attributes):
        if (url := _browser_image_url(value, base_url=page_url)):
            candidates.append({"source_url": url, "page_url": page_url, "role": role,
                               **{key: attributes.get(key) or "" for key in ("alt", "title", "width", "height")}})

    for row in rows:
        for value in _CSS_URL.findall(row.get("style", "")):
            append(value.strip().strip("\"'"), "style_background", row)
        for name in _IMG_URL_FIELDS:
            append(row.get("img_" + name), "img_" + name, row)
        for prefix in ("img_", "source_"):
            for name in _SRCSET_FIELDS:
                for entry in parse_srcset(row.get(prefix + name)):
                    append(entry["url"], prefix + name, row)
        role = (row.get("meta_property") or row.get("meta_name") or "").strip().lower()
        if role in _IMAGE_METADATA:
            append(row.get("meta_content"), role, row)
        if "image_src" in row.get("link_rel", "").lower().replace(",", " ").split():
            append(row.get("link_href"), "link_image_src", row)

        if row.get("script_type", "").strip().lower() in {"application/ld+json", "application/json+ld"}:
            for element in Selector(text=row.get("structured_markup", "")).css("script[type]"):
                element.root.set("type", "application/ld+json")
                for record in json_ld_records(element.root, page_url=page_url):
                    for value in _structured_image_urls(record):
                        append(value, "json_ld_image", {})
    return candidates
