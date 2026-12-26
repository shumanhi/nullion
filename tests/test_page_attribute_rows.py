"""A detail page can split its own facts over several label tables."""
import pytest

from nullion.plugins.browser_plugin.browser_reads import _captured_table
from nullion.request_outcomes import register_excerpt_reference, register_field_reference
from nullion.tools import ToolResult


def rows(*pairs):
    return "<table>" + "".join(f"<tr><th>{label}</th><td>{value}</td></tr>" for label, value in pairs) + "</table>"


def plain(*pairs):
    """Two columns, with nothing that marks the first as a label."""
    return "<table>" + "".join(f"<tr><td>{label}</td><td>{value}</td></tr>" for label, value in pairs) + "</table>"


MAIN = rows(("Material", "Polypropylene"), ("Diameter", "1.75 mm"))
SPEC = rows(("Brand", "North"), ("Color", "Black"), ("Weight", "1.5 kg"), ("Size", "10 x 5 in"))
MORE = rows(("Rating", "4.1 out of 5"), ("Brand", "北店"))
COMPARE = "<table><tr><th></th><th>Other A</th><th>Other B</th></tr><tr><th>Diameter</th><td>2 mm</td><td>3 mm</td></tr></table>"


def publish(tables, line, *, page=0, **document):
    """Bind one displayed row through the real review, cited from the page a person would open."""
    table = _captured_table("".join(tables))
    docs = [{"url": f"https://shop.test/{index}", "document_title": f"Filament {index}", "atomic_text_capture": True,
             "text": table["table_text"], **table, **document} for index in range(2)]
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": docs,
        "pages": [{"status": "completed", "read_kind": "text", "page_url": doc["url"]} for doc in docs]})
    store = PublicationEvidence()
    title = register_field_reference(read, "/documents/0/document_title", docs[0]["document_title"], publication=store)
    offset = table["table_text"].index(line)
    ref = register_excerpt_reference(read, f"/documents/{page}/table_text", offset, line, publication=store)
    store.admit([title, ref])
    label, value = line.split("\t")
    plan = {"allow_alternative_items": True, "fields": [{"id": "v", "kind": "fact", "label": label, "required": True}]}
    item = {"outcome": "x", "title": {"evidence_ref": title}, "fields": [
        {"id": "v", "publication_status": "supported", "statement": f"{label}: {value}",
         "evidence": {"evidence_ref": ref, "quote": value}}]}
    result, = _project_itemized_research([item], {"x": {"itemized": plan}}, {"r": read}, publication=store)
    return bool(result.presentation.fields[0].value or result.presentation.fields[0].statement)


@pytest.mark.parametrize("tables, line", [
    ([MAIN], "Diameter\t1.75 mm"),
    ([MAIN, MORE], "Diameter\t1.75 mm"),
    ([MAIN, MORE], "Rating\t4.1 out of 5"),
    # A comparison with other products beside the page's own details.
    ([MAIN, COMPARE, MORE], "Rating\t4.1 out of 5"),
    # Two tables can repeat one detail.
    ([MAIN, rows(("Material", "Polypropylene"), ("Color", "Black"))], "Color\tBlack"),
    # An unmarked table repeats a marked detail.
    ([plain(("Diameter", "1.75 mm"), ("Color", "Black")), MAIN], "Diameter\t1.75 mm"),
    # A related product's price does not make the page's own price doubtful.
    ([rows(("Brand", "North"), ("Price", "$12")), rows(("Brand", "South"), ("Price", "$15"))], "Price\t$12"),
    # One value written two ways.
    ([rows(("Brand", "North"), ("Weight", "1.5 kg")), rows(("Brand", "North"), ("Weight", "1.5kg"))], "Weight\t1.5 kg"),
    # A related product often shares the brand, which does not make the page's own price doubtful.
    ([rows(("Brand", "North"), ("Price", "$99")), rows(("Brand", "North"), ("Price", "$12"))], "Price\t$99"),
    # Another unit, or a longer description, is not a contradiction.
    ([SPEC, rows(("Brand", "North"), ("Color", "Black"), ("Weight", "3.3 lb"))], "Weight\t1.5 kg"),
    ([SPEC, rows(("Brand", "North"), ("Color", "Black"), ("Size", "10 x 5 x 2 in"))], "Size\t10 x 5 in"),
    # One number written two ways.
    ([rows(("Brand", "North"), ("Color", "Black"), ("Price", "$1,099"), ("Weight", "2.0 lb")),
      rows(("Brand", "North"), ("Color", "Black"), ("Price", "$1099.00"), ("Weight", "2 lb"))], "Price\t$1,099"),
    # Two departments keep their own hours.
    ([rows(("Monday", "9 to 9"), ("Sunday", "10 to 6")), rows(("Monday", "9 to 5"), ("Sunday", "closed"))], "Monday\t9 to 9"),
])
def test_a_page_owns_the_rows_of_all_its_detail_tables(tables, line):
    assert publish(tables, line)


@pytest.mark.parametrize("tables, line, options", [
    # Another product's page.
    ([MAIN, MORE], "Rating\t4.1 out of 5", {"page": 1}),
    # An unmarked table that repeats none of the page's details can list other things by name.
    ([MAIN, plain(("Sample Alpha", "Nylon"), ("Sample Beta", "PLA"))], "Sample Alpha\tNylon", {}),
    ([plain(("Sample Alpha", "Nylon"), ("Sample Beta", "PLA"))], "Sample Alpha\tNylon", {}),
    # Shared details also fit a related product.
    ([MAIN, plain(("Material", "Polypropylene"), ("Diameter", "1.75 mm"), ("Weight", "9 kg"))], "Weight\t9 kg", {}),
    # Nor can one that contradicts them.
    ([MAIN, plain(("Material", "Polypropylene"), ("Diameter", "2.85 mm"))], "Diameter\t2.85 mm", {}),
    # The page's own tables give one detail two values, so neither is a fact.
    ([SPEC, rows(("Brand", "North"), ("Color", "Black"), ("Weight", "9 kg"))], "Weight\t9 kg", {}),
    ([SPEC, rows(("Brand", "North"), ("Color", "Black"), ("Weight", "9 kg"))], "Weight\t1.5 kg", {}),
    ([SPEC, rows(("Brand", "North"), ("Size", "10 x 5 in"), ("Color", "Red"))], "Color\tBlack", {}),
    # A directory lists many products and owns none of their details.
    ([MAIN, MORE], "Rating\t4.1 out of 5", {"publisher_collection": True}),
])
def test_another_products_row_is_never_borrowed(tables, line, options):
    assert not publish(tables, line, **options)
