import pytest

from nullion.plugins.browser_plugin.press_guard import acting_address


@pytest.mark.parametrize("url,opened_before,own_page", [
    # Whether a page of a browser task may not be opened again, and whether a signed-in page may not be read.
    ("https://shop.test/logout", True, True), ("https://shop.test/account?signOut=1", True, True),
    ("https://shop.test/x?action=add_to_cart&id=7", True, True), ("https://shop.test/orders/7/cancelOrder", True, True),
    ("https://shop.test/orders/7/%63ancel", True, True), ("https://shop.test/account#/reorder", True, True),
    # A basket or a payment step is not opened again. The person's own bills are what they may ask for.
    ("https://shop.test/cart", True, False), ("https://shop.test/billing", True, False),
    ("https://shop.test/#/checkout", True, False), ("https://shop.test/app#!/cart", True, False), ("https://shop.test/shoes#sizes", False, False),
    # A search uses these words harmlessly. On a signed-in page they can change something.
    ("https://shop.test/flights?return=2027-01-20", False, True), ("https://shop.test/blog/how-to-pay-rent", False, True),
    ("https://shop.test/search?q=buy+shoes", False, False), ("https://shop.test/orders?page=2", False, False)])
def test_one_place_says_whether_opening_an_address_does_something(url, opened_before, own_page):
    assert (acting_address(url), acting_address(url, own_page=True)) == (opened_before, own_page)
