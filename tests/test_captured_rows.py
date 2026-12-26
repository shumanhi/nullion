"""Only marks from the page decide which item a place belongs to."""
import random

from nullion.captured_rows import ANOTHER, BLOCK, CARD, LIST_ROW, PART, TABLE_ROW, THIS, UNCLEAR, owner, page_marks, same_item


def page(text, marks=(), columns=(), subject=None):
    def place(words):
        return [text.index(words), text.index(words) + len(words)]
    return page_marks(text, {"marks": [[*place(words), group, kind] for words, group, kind in marks],
                             "columns": [[place(head), [place(cell) for cell in cells]] for head, cells in columns],
                             "subject": subject and [*place(subject[0]), *place(subject[1])]})


def ask(text, item, field, marked, others=()):
    def place(words):
        return text.index(words), text.index(words) + len(words)
    return owner(marked, [place(item)], [(place(field), place(field))], [place(other) for other in others])


SHOP = "Mug\n$5\nBowl\n$9\nPlate\n$12"
ROWS = ("Mug\n$5", "Bowl\n$9", "Plate\n$12")


def test_a_marked_row_answers_and_plain_text_never_does():
    rows = page(SHOP, [(row, 1, LIST_ROW) for row in ROWS])
    assert ask(SHOP, "Mug", "$5", rows) == THIS and ask(SHOP, "Mug", "$9", rows, others=["Bowl"]) == ANOTHER
    # Mug can take two rows, so a row that names nothing else is no proof against it.
    assert ask(SHOP, "Mug", "$9", rows) == UNCLEAR
    assert ask(SHOP, "Mug", "$5", page(SHOP)) is None and ask(SHOP, "Mug", "$9", page(SHOP)) is None
    # Cards can be parts of one item, so the next card is no proof against it.
    cards = page(SHOP, [(row, 1, CARD) for row in ROWS])
    assert ask(SHOP, "Mug", "$5", cards) == THIS and ask(SHOP, "Mug", "$9", cards, others=["Bowl"]) == UNCLEAR


def test_a_citation_of_the_whole_row_and_one_that_reaches_out_of_it():
    rows = page(SHOP, [(row, 1, LIST_ROW) for row in ROWS])
    assert ask(SHOP, "Mug\n$5", "$5", rows) == THIS
    assert ask(SHOP, "Mug", "Mug\n$5\nBowl\n$9", rows) is None
    assert ask(SHOP, "Mug\n$5\nBowl\n$9", "$9", rows) is None


def test_a_section_with_several_items_is_no_row():
    names = [("Mug", 2, CARD), ("Bowl", 2, CARD), ("Plate", 2, CARD)]
    for kind in (CARD, LIST_ROW):
        section = page(SHOP, [(SHOP, 1, kind), *names])
        assert ask(SHOP, "Mug", "$9", section) == UNCLEAR and ask(SHOP, "Mug", "$5", section) == UNCLEAR
    # Cells of a table row are equal elements too, and belong together.
    text = "Mug\t$5\nBowl\t$9"
    table = page(text, [("Mug\t$5", 1, TABLE_ROW), ("Bowl\t$9", 1, TABLE_ROW), ("Mug", 2, CARD), ("$5", 2, CARD)])
    assert ask(text, "Mug", "$5", table) == THIS and ask(text, "Mug", "$9", table, others=["Bowl"]) == ANOTHER
    # Another reported item in the same row leaves the owner open.
    assert ask(text, "Mug", "$5", page(text, [(text, 1, LIST_ROW)]), others=["Bowl"]) == UNCLEAR


def test_columns_and_the_main_heading():
    text = "Basic\tPro\n$5\t$9"
    marked = page(text, columns=[("Basic", ["$5"]), ("Pro", ["$9"])])
    assert ask(text, "Basic", "$5", marked) == THIS and ask(text, "Basic", "$9", marked) == UNCLEAR
    text = "Dune\nPaperback\n$8\nMore\nEmma\n$9"
    marked = page(text, subject=("Dune", "\nPaperback\n$8\n"))
    assert ask(text, "Dune", "$8", marked) == THIS and ask(text, "Dune", "$9", marked) is None
    # A list under the heading can be other items.
    listed = page("Dune\nEmma\n$9", [("Emma\n$9", 1, LIST_ROW)], subject=("Dune", "\nEmma\n$9"))
    assert ask("Dune\nEmma\n$9", "Dune", "$9", listed) is None


def test_lines_that_only_a_line_break_separates_are_plain_text():
    text = "Mug\n$5\nBowl\n$9\nin stock"
    captured = {"marks": [[0, len(text), 1, LIST_ROW]], "broken": [[0, text.index("\nin stock")]]}
    assert ask(text, "Mug", "$5", page_marks(text, captured)) == UNCLEAR
    assert ask(text, "Mug", "$9", page_marks(text, captured)) == UNCLEAR
    # Only one of the two is in such lines, so the row still holds both.
    assert ask(text, "Mug", "in stock", page_marks(text, captured)) == THIS
    captured["broken"] = [[0, 20], [0, len(text)]]
    captured["marks"] = [[0, 6, 1, LIST_ROW]]
    assert ask(text, "Mug", "$5", page_marks(text, captured)) == THIS  # The line breaks are outside this row.


def test_two_citations_of_one_row_name_one_item():
    rows = page(SHOP, [(row, 1, LIST_ROW) for row in ROWS])
    assert same_item(rows, [(0, 3)], [(4, 6)]) and same_item(rows, [(0, 6)], [(4, 6)])
    assert not same_item(rows, [(0, 3)], [(7, 11)]) and not same_item(page(SHOP), [(0, 3)], [(4, 6)])


def test_a_browser_counts_an_emoji_as_two_letters():
    text = "🍵 Mug\n$5\nBowl\n$9"
    marked = page_marks(text, {"marks": [[0, 9, 1, LIST_ROW], [10, 17, 1, LIST_ROW]]})
    assert [text[a:b] for a, b, *_ in marked["marks"]] == ["🍵 Mug\n$5", "Bowl\n$9"]
    assert ask(text, "Mug", "$5", marked) == THIS


def test_random_lists_never_give_an_item_the_price_of_another_row():
    rnd = random.Random(7)
    for _ in range(400):
        rows, lines = rnd.randint(2, 6), []
        for n in range(rows):
            row = [f"Ware {n}", *(["Neu"] if rnd.random() < .5 else []), f"{n + 10},00 €"]
            lines.append("\n".join(row if rnd.random() < .5 else row[::-1]))
        text, kind = "\n".join(lines), rnd.choice([None, CARD, LIST_ROW, TABLE_ROW])
        marked = page(text, [(row, 1, kind) for row in lines] if kind else ())
        one, two = rnd.sample(range(rows), 2)
        assert ask(text, f"Ware {one}", f"{two + 10},00 €", marked) != THIS
        assert (ask(text, f"Ware {one}", f"{one + 10},00 €", marked) == THIS) == bool(kind)


def test_a_date_above_the_whole_list_is_not_set_apart_from_its_items():
    text = "Sun 28\nMug\n$5\nBowl\n$9"
    wrapped = [("Sun 28", 1, CARD), (text[7:], 1, CARD)]  # Two alike blocks: the date, and everything below it.
    rows = page(text, [*wrapped, ("Mug\n$5", 2, LIST_ROW), ("Bowl\n$9", 2, LIST_ROW)])
    assert ask(text, "Mug", "Sun 28", rows, others=["Bowl"]) is None
    assert ask(text, "Mug", "$9", rows) == UNCLEAR


def looks(marked, text, *names):
    """Each group of names looks alike on the page."""
    marked["words"] = [(text.index(name), text.index(name) + len(name), look) for look, group in enumerate(names) for name in group]
    return marked


def test_the_parts_of_a_card_are_not_items():
    text = "Zug 1\nab 7:12\n25 €\nZug 2\nab 8:12\n26 €"
    cards = [("Zug 1\nab 7:12\n25 €", 1, CARD), ("Zug 2\nab 8:12\n26 €", 1, CARD)]
    parts = [("Zug 1\nab 7:12", 2, PART), ("25 €", 2, PART), ("Zug 2\nab 8:12", 3, PART), ("26 €", 3, PART)]
    marked = looks(page(text, [*cards, *parts]), text, ["Zug 1", "Zug 2"], ["ab 7:12", "ab 8:12"], ["25 €", "26 €"])
    assert ask(text, "Zug 1", "25 €", marked) == THIS and ask(text, "Zug 1", "26 €", marked) == UNCLEAR
    # Blocks of one class need a row that the page itself marks around them.
    for kind, answer in ((CARD, UNCLEAR), (LIST_ROW, THIS)):
        marked["marks"] = [(*mark[:3], kind if mark[3] == CARD else BLOCK if mark[3] == PART else mark[3]) for mark in marked["marks"]]
        assert ask(text, "Zug 1", "25 €", marked) == answer
        marked = looks(page(text, [*cards, *parts]), text, ["Zug 1", "Zug 2"], ["25 €", "26 €"])


def test_a_neighbour_with_a_text_like_the_name_is_another_item():
    text = "Tag 1\nMug\n$5\nBowl\n$9\nTag 2\nPan\n$7"
    marks = [("Tag 1\nMug\n$5\nBowl\n$9", 1, CARD), ("Tag 2\nPan\n$7", 1, CARD), ("Mug\n$5", 2, CARD), ("Bowl\n$9", 2, PART)]
    marked = looks(page(text, marks), text, ["Mug", "Bowl", "Pan"], ["$5", "$9", "$7"])
    assert ask(text, "Bowl", "$9", marked) == THIS and ask(text, "Bowl", "$5", marked) == UNCLEAR
    # One box with both and no block of their own can be either item's.
    marked["marks"] = marked["marks"][:2]
    assert ask(text, "Bowl", "$5", marked) == ask(text, "Bowl", "$9", marked) == UNCLEAR
