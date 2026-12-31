"""Which amounts of an answer are named as not found on the pages that were read."""
from datetime import date
import pytest

from nullion.item_values import _amounts, plain
from nullion.page_answer import _percents, _unproven_amounts

FARES = "Standard Vehicle & Driver (Under 22') $20.25 | Adult $11.35 | Round trip $40.50"


@pytest.mark.parametrize("answer, unknown", [
    # A length is no price, even where feet and the forint share their letters.
    ("Seattle: $20.25 für ein Auto (unter 22 ft).", []),
    ("Az ár 22 Ft.", ["22 ft."]), ("Az ár 22 HUF.", ["22 huf."]),
    # A total can stand in the line before or after its parts.
    ("**$31.60**\n\n大人 $20.25、追加 $11.35。", []), ("$20.25 + $11.35\n\n合計 $31.60", []),
    # Any other amount is still named, and so is a total whose parts are far away or were not on a page.
    ("**$31.70**\n\n大人 $20.25、追加 $11.35。", ["$31.70"]),
    ("**$31.60**\n\n本\n\n大人 $20.25、追加 $11.35。", ["$31.60"]),
    ("**$31.60**\n\n大人 $20.60、追加 $11.00。", ["$31.60", "$20.60", "$11.00"]),
    # A row of a table and an entry of a list state the value of their own item.
    ("- 公園 $11.35\n- 動物園 $31.60\n- 博物館 $20.25", ["$31.60"]),
    ("- 合計 $31.60 = $20.25 + $11.35", []),
    ("| A | $31.60 |\n| B | $20.25 |\n| C | $11.35 |", ["$31.60"]),
])
def test_only_amounts_that_no_page_supports_are_named(answer, unknown):
    assert [text for text, _ in _unproven_amounts(answer, _amounts(plain(FARES)))] == unknown


ROOM = "Zimmer $259\nPreis $299\ninkl. $40 Gebühr\nzzgl. $44.10 Steuer, $4 市税\n" + "Nr. 1\n" * 6 + "Frühstück $21.50\nParken $45"


@pytest.mark.parametrize("answer, unknown", [
    # The parts stand together on the page, so the answer need not repeat them.
    ("Gesamt $347.10, davon $48.10 Steuern.", []), ("合計 $347.10", []),
    # A wrong total, one from amounts far apart, and a round one that can fit by chance are still named.
    ("Gesamt $346.10.", ["$346.10"]), ("Gesamt $65.60.", ["$65.60"]), ("合計 $303", ["$303"]), ("€347.10", ["€347.10"]),
])
def test_a_total_of_amounts_that_stand_together_on_a_page_is_known(answer, unknown):
    assert [text for text, _ in _unproven_amounts(answer, _amounts(plain(ROOM)), texts=[ROOM])] == unknown


@pytest.mark.parametrize("answer, unknown", [
    ("合計 $31.60 = $20.25 + $11.35\n+3% = $32.55", []), ("$20.25 +3% = $20.86", []),
    # The page has to state the percentage, the line has to give it, and the result has to be right.
    ("$20.25 +4% = $21.06", ["$21.06"]), ("$20.25 = $20.86", ["$20.86"]), ("$20.25 +3% = $20.90", ["$20.90"]),
])
def test_an_amount_raised_by_a_stated_percentage_is_known(answer, unknown):
    assert [text for text, _ in _unproven_amounts(answer, _amounts(plain(FARES)), _percents("Card fee 3%"))] == unknown


@pytest.mark.parametrize('captions, shown', [(None, 'Nov 20'), ({'when': '日付'}, '2026-11-20 –')])
def test_a_range_of_days_is_written_like_any_other_day(captions, shown):
    from nullion.research_presentation import ResearchItemField, _reading_policy, _schedule_text

    field = ResearchItemField('Datum', 'fact', '2026-11-20 – 2027-01-03', source_day=date(2027, 1, 3), listed_interval=True)
    text = _schedule_text(field, _reading_policy(captions), {'no_clock': ''})
    assert shown in text and ' – ' in text and ('2026-11-20' in text) == bool(captions)
