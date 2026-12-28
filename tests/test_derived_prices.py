"""An amount worked out from proven amounts of the same answer is not reported as missing from the pages."""
from decimal import Decimal

import pytest


@pytest.mark.parametrize(("answer", "unproven"), [
    ("Adult $38.50. About $40.", []), ("Adult $8, bike $7: two adults and a bike $23.", []),
    ("Adult $38.50.\nPlan about $40.", []), ("Adult $38.50. About $41.", ["$41"]),
    # Parts in other lines, a row of a table and another currency prove nothing.
    ("Adult $8.\nBike $7.\nTogether $23.", ["$23"]), ("| Hotel A | $38.50 |\n| Hotel B | $40 |", ["$40"]),
    ("Adult $38.50. About €40.", ["€40"]),
    # A ticket for 20 is another ticket, not one for 21.75 rounded off.
    ("Peak is $21.75, off-peak $20.", ["$20"]), ("Off-peak $16.00. Some pay $15.", ["$15"]), ("Peak $21.75, so about $22.", [])])
def test_a_rounded_or_added_up_price_is_not_reported_as_unknown(answer, unproven):
    from nullion.page_answer import _unproven_amounts

    shown = {("$", Decimal(price)) for price in ("38.5", "8", "7", "21.75", "16")}
    assert [text for text, _ in _unproven_amounts(answer, shown)] == unproven
