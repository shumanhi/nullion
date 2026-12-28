"""A label for screen readers writes a price out, and it is the same price as the one with a sign."""
import pytest

from nullion.item_values import _amounts, _missing, plain


def read(text):
    return _amounts(plain(text))


@pytest.mark.parametrize('label, sign', [
    ('Weiter mit Fjordline, Basis für 330 US dollars', '$330'), ('Basis, 1,330.50 US dollars', '$1,330.50'), ('330 U.S. dollars', '$330'),
    ('330 Canadian dollars', 'CA$330'), ('45 British pounds', '£45'), ('4500 Japanese yen', '¥4500'), ('120 Swiss francs', 'CHF 120'),
    ('99 Brazilian reals', 'R$ 99'), ('1200 Mexican pesos', 'MX$1200')])
def test_a_price_in_words_proves_the_same_price_with_a_sign(label, sign):
    assert read(sign) and not _missing(read(sign), read(label))
    assert _missing({(unit, value + 1) for unit, value in read(sign)}, read(label))


def test_the_dollars_of_two_countries_are_two_currencies():
    assert _missing(read('US$330'), read('330 Canadian dollars'))
    assert _missing(read('CA$330'), read('330 US dollars'))


@pytest.mark.parametrize('text', ['45 pounds', '330 US airports', '12 Canadian cities', '7 won', 'Bus 330 us', '3 real reviews', '15 Swiss watches'])
def test_a_number_beside_another_word_is_no_price(text):
    assert not read(text)
