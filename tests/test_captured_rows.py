"""Only marks from the page decide which item a place belongs to."""
import random

import pytest

from nullion.captured_rows import ANOTHER, BLOCK, CARD, LIST_ROW, PART, TABLE_ROW, THIS, UNCLEAR, owner, page_marks, same_item


def page(text, marks=(), columns=(), subject=None, links=()):
    def place(words):
        return [text.index(words), text.index(words) + len(words)]
    return page_marks(text, {"marks": [[*place(words), group, kind] for words, group, kind in marks],
                             "columns": [[place(head), [place(cell) for cell in cells]] for head, cells in columns],
                             "subject": subject and [*place(subject[0]), *place(subject[1])],
                             "links": [[*place(link[0]), link[1], *(link[2:] or [0])] for link in links]})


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


def test_a_page_about_one_thing_owns_what_leads_nowhere_else():
    text = "メニュー\nカップ\n色\n¥500\n4.7\n在庫あり\n19:00\n20:00\n類似\n皿\n¥900\n鉢\n¥700\nお茶\n¥300\n12件\n棚A\n棚B\n棚C"
    marks = [("¥500\n4.7", 1, BLOCK), ("19:00", 2, CARD), ("20:00", 2, CARD), ("皿\n¥900", 3, CARD), ("鉢\n¥700", 3, CARD),
             ("12件\n棚A\n棚B\n棚C", 4, BLOCK), *((row, 5, LIST_ROW) for row in ("棚A", "棚B", "棚C"))]
    # The similar products, one companion whose whole card is a link, and each row of a list have a page of their own.
    links = [("皿", 1), ("鉢", 2), ("お茶\n¥300", 3), ("棚A", 4), ("棚B", 5), ("棚C", 6)]
    marked = page(text, marks, subject=("カップ", "\n色"), links=links)
    for field in ("¥500", "在庫あり", "19:00", "20:00", "12件"):
        assert ask(text, "カップ", field, marked) == THIS, field
    for field in ("¥900", "¥700", "¥300", "棚A", "棚B"):
        assert ask(text, "カップ", field, marked) is None, field
    # Another name on the page, another reported item before the field, and a text above the heading prove nothing.
    assert ask(text, "皿", "¥500", marked) != THIS and ask(text, "カップ", "12件", marked, others=["皿"]) is None
    assert ask(text, "カップ", "メニュー", marked) is None
    # A name that is only a part of the heading, such as one of two compared, has no page of its own.
    both = page("A9 / B7\n色\n¥900\n鉢", subject=("A9 / B7", "\n色\n"), links=[("鉢", 1)])
    assert ask("A9 / B7\n色\n¥900\n鉢", "A9", "¥900", both) is None and ask("A9 / B7\n色\n¥900\n鉢", "A9 / B7", "¥900", both) == THIS
    # Without the links of the page, nothing would show where another item starts.
    assert ask(text, "カップ", "在庫あり", page(text, marks, subject=("カップ", "\n色"))) is None


def details_page(rows, links):
    """A page about カップ with a list of rows. ``links`` has the words of each link and its address."""
    text = "カップ\n説明\n" + "\n".join(rows) + "\n終わり"
    section = text[text.index("説明"):text.index("\n終わり")]

    def place(words):
        return [text.index(words), text.index(words) + len(words)]
    return text, page_marks(text, {
        "marks": [[*place(section), 1, BLOCK], *([*place(row), 2, LIST_ROW] for row in rows)],
        "words": [[*place(row.split("\n")[0]), 1] for row in rows], "subject": [*place("カップ"), *place("\n説明\n")],
        "links": [[*place(words), at, 0] for at, words in enumerate(links)],
        "addresses": [[words, "https://a.example" + path, place(words)] for words, path in links.items()]})


def test_a_detail_with_a_link_is_still_a_detail_of_this_item():
    """An event page links its day to a calendar and its promoter to a profile. The price beside them has no link."""
    rows = ["日付\n12月31日\n23:00", "主催\nゼロ", "料金\n¥4000", "年齢\n21"]
    text, marked = details_page(rows, {"12月31日": "/days/2026/12", "ゼロ": "/hosts/7"})
    for field in ("12月31日", "23:00", "ゼロ", "¥4000", "21", "説明"):
        assert ask(text, "カップ", field, marked) == THIS, field


@pytest.mark.parametrize("links", [
    {"買う甲": "/buy/1", "買う丙": "/buy/3"},  # Two on sale, two sold out.
    {"皿": "/goods/1", "椀": "/goods/3"},  # The same, linked by name.
    {"皿": "/goods/1", "椀": "/sale/goods/3"},  # A linked label is a name, wherever it leads.
    {"買う甲": "/buy/1"},  # Only one is left.
    {"買う甲": "/buy/1", "買う丙": "/sale/buy/3", "¥700": "/x"},  # Most rows lead somewhere.
])
def test_a_list_of_other_items_with_some_sold_out_is_no_list_of_details(links):
    text, marked = details_page(["皿\n¥1200\n買う甲", "鉢\n¥900", "椀\n¥800\n買う丙", "瓶\n¥700"], links)
    for field in ("¥1200", "¥900", "¥800", "¥700"):
        assert ask(text, "カップ", field, marked) is None, field


@pytest.mark.parametrize("kind", [CARD, LIST_ROW])
def test_a_linked_name_or_button_beside_a_price_leads_elsewhere(kind):
    text = "カップ\n色\n皿\n在庫あり\n¥900\n見る"
    for link in ("皿", "見る"):
        marked = page(text, [("皿\n在庫あり\n¥900\n見る", 1, BLOCK), (link, 2, kind)], subject=("カップ", "\n色\n"), links=[(link, 1)])
        assert ask(text, "カップ", "¥900", marked) is None, link


def test_a_card_beside_its_like_with_any_link_is_another_item():
    text = "カップ\n色\n¥9\n皿\n工房\n¥7\n鉢\n工房B\nお茶\n店\n連絡\n通り 5\n地図"
    cards = [("¥9\n皿\n工房", 1, CARD), ("¥7\n鉢\n工房B", 1, CARD)]
    def shown(kind, own, menu=True):
        links = [("皿", 1, own), ("鉢", 2, own), ("工房B", 3, own), *([("お茶", 4, 0)] if menu else [])]
        return page(text, [(*card[:2], kind) for card in cards], subject=("カップ", "\n色"), links=links)
    # The price stands before the links. They lead to pages below this one, to the same page with another query or to
    # another site, or to a page of their own.
    for own in (0, 1):
        assert ask(text, "カップ", "¥9", shown(CARD, own)) is None and ask(text, "カップ", "¥7", shown(LIST_ROW, own)) is None
    assert ask(text, "カップ", "¥9", shown(BLOCK, 0)) is None
    # With other parts, such as a badge, the cards are only blocks. The link stands inside a block or is the whole block.
    for left, right in (("皿", "鉢"), (cards[0][0], cards[1][0])):
        blocks = [(*card[:2], BLOCK) for card in cards]
        def beside(second):
            return page(text, blocks, subject=("カップ", "\n色"), links=[(left, 1, 1), *second, ("お茶", 4, 0)])
        assert ask(text, "カップ", "¥9", beside([(right, 2, 1)])) is None
        # Reviews in one block, or the same address in both, are about this item.
        assert ask(text, "カップ", "¥9", beside([])) == THIS and ask(text, "カップ", "¥9", beside([(right, 1, 1)])) == THIS
    # Links that can be about this item are no sign of where another one starts.
    assert ask(text, "カップ", "店", shown(CARD, 1)) == THIS and ask(text, "カップ", "店", shown(CARD, 1, menu=False)) is None
    # The item's own address is such a card too, with its map and the name once more.
    again = "カップ\n色\n電話\nサイト\n住所\nカップ\n通り 5\n地図\nお茶"
    name = again.index("\nカップ") + 1
    for own, answer in ((1, THIS), (0, None)):
        marked = page_marks(again, {"marks": [[7, 13, 1, CARD], [14, len(again) - 3, 1, CARD]], "words": [[0, 3, 1], [name, name + 3, 2]],
                                    "subject": [0, 3, 3, 5], "links": [[again.index("地図"), again.index("地図") + 2, 1, own], [len(again) - 2, len(again), 2, 0]]})
        assert ask(again, "カップ", "通り 5", marked) == answer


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


def test_a_citation_of_the_whole_card_names_the_same_item_as_its_title():
    # The title stands in a block of its own beside the price, so the smallest marks around the two citations differ.
    text = "Photo\nHome\nMill\n2 beds\n$5 total\nPhoto\nFlat\nLoft\n1 bed\n$9 total"
    first, second = text.split("\nPhoto\nFlat")[0], "Photo\nFlat" + text.split("Photo\nFlat")[1]
    marks = [(first, 1, CARD), (second, 1, CARD), ("Home\nMill\n2 beds", 2, BLOCK), ("$5 total", 2, BLOCK)]

    def at(words):
        return text.index(words), text.index(words) + len(words)

    def look(*names):
        return {**page(text, marks), "words": [(*at(name), 7) for name in names]}

    title, card, both = at("Mill"), at("Home\nMill\n2 beds\n$5 total"), (0, at("Loft")[1])
    assert same_item(look("Mill", "Loft"), [title], [card]) and same_item(look("Mill", "Loft"), [card], [title])
    # Two places of the name: its own title, and a mention inside the card of another item.
    mention = at("1 bed")
    plain = {**look("Mill", "Loft"), "marks": []}
    plain["words"].append((*mention, 8))
    assert not same_item(plain, [title, mention], [at(second)])
    # A longer citation with a second title names two items, and without the look of the title nothing is known.
    assert not same_item(look("Mill", "Loft"), [title], [both]) and not same_item(look(), [title], [card])


def test_the_text_of_a_box_after_the_page_belongs_to_no_row_of_it():
    """The box can hold what looks like the next line of the page's last entry. The marks end with the page itself."""
    from nullion.captured_rows import next_row, row_of

    text = SHOP + '\n\n[Box inside this page "Menu", from https://shop.example/menu]\nSpoon\n$3'
    price = text.index("$3"), text.index("$3") + 2
    for kind in (LIST_ROW, TABLE_ROW, CARD, BLOCK):
        rows = page(text, [(row, 1, kind) for row in ROWS])
        assert row_of(rows, price) is None and next_row(rows, price) is None
        assert ask(text, "Plate", "$12", rows) == THIS and ask(text, "Plate", "$3", rows) != THIS
        assert next_row(rows, (text.index("Plate"), text.index("Plate") + 5)) is None
