"""What a reported row says about its item, in one word."""

ITEM = "item"
CONFIRMED = "confirmed"
DOUBTED = "doubted"
NO_ITEM = "no_item"


def item_state(row):
    """One state for every row of a visit's report.

    item: the row is an item itself. confirmed: the page ties the value to its item, or to each of several items.
    doubted: the value stands on the page, but nothing ties it to the items in ``not_confirmed_for``. no_item: the row
    is about none, such as a control, a heading, an address or the notice of a page that failed.

    The state never says which item, and it is set before a long report is shortened. A reader takes the item from
    ``observation_relationships``. Without an item there, or without a state as in older reports, a value is not confirmed.
    """
    role = row.get("semantic_role")
    if row.get("evidence_kind") == "source_blocker" or role == "interface_control":
        return NO_ITEM
    if role == "entity":
        return ITEM
    # An item link without an item: two reports gave the value to two items.
    if row.get("not_confirmed_for") or row.get("native_entity_index", 0) is None:
        return DOUBTED
    return CONFIRMED if row.get("native_entity_index") is not None or row.get("native_entity_indices") else NO_ITEM


def unconfirmed_note(label, item):
    """The open point of a visit for a detail that the page does not tie to its item."""
    return f"Not confirmed on the page: {label}" + (f" ({item})" if item else "")


def with_item_state(rows):
    return [{**row, "item_state": item_state(row)} for row in rows]
