"""A page can show the hours of a holiday week without a word about it, so both ways to write an answer ask which dates they are for."""
import pytest

from nullion import page_answer


@pytest.mark.parametrize('rules', [page_answer.PROSE_RULES, page_answer.WRITING_RULES])
def test_every_writer_works_out_the_dates_before_it_calls_a_value_the_usual_one(rules):
    assert rules.count(page_answer._CURRENT_VALUES_RULE) == 1
