"""The planning form that a model call offers, cut to what can apply at that moment."""


def form_without(tool, *fields):
    """Offer a tool without these fields. The registry's own schema is shared and stays as it is."""
    schema = tool.get("input_schema") or {}
    properties = schema.get("properties") or {}
    if not any(name in properties for name in fields):
        return tool
    return {**tool, "input_schema": {
        **schema, "properties": {name: field for name, field in properties.items() if name not in fields},
        **({"required": [name for name in schema["required"] if name not in fields]} if "required" in schema else {})}}


# How the person worded the request. The first plan reads that once, and what it recorded still holds later. A field that
# goes by the newest plan, such as the capture extent, stays in the form.
_WORDING_FIELDS = (
    "table_delivery", "inline_source_table", "source_choice_requested", "source_choice_evidence",
    "required_embedded_media_extensions", "research_questions", "reason")
# Lookups that start together with the plan. Later the model calls the reading tools itself.
_FIRST_LOOKUP_FIELDS = (
    "initial_public_search", "initial_public_pages", "backup_public_pages", "named_site_search_pages", "listing_snapshot")


def form_after_plan(tool, *, web_planned):
    """The form for adding goals or tools to a plan. A plan that reaches the web only now still starts its lookups."""
    return form_without(tool, *_WORDING_FIELDS, *(_FIRST_LOOKUP_FIELDS if web_planned else ()))
