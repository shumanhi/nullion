"""A saved job is found by a part of its name or a loose description, in any language."""
from types import SimpleNamespace

import pytest

from nullion.cron_lookup import closest_cron_names, loosely_named_crons, only_named_cron


def jobs(*rows):
    return [SimpleNamespace(id=str(at), name=name, task=task, enabled=on) for at, (name, task, on) in enumerate(rows)]


SAVED = jobs(
    ("Acme social + GitHub traffic monitor   no empty graphs", "Report the numbers.", True),
    ("Fare tracker under $600", "Check the fares.", False),
    ("Daily Pre-Market Stock Research", "Write a report.", True),
    ("Daily Post-Market Stock Report", "Write a report.", True),
    ("Überwachung der Lieferung", "Prüfe das Paket.", False),
    ("Отчёт по продажам", "Собери цифры.", True),
    ("मासिक बिक्री रिपोर्ट", "आंकड़े जमा करो", True),
)


@pytest.mark.parametrize("words,names", [
    ("acme social tracker", [0]), ("acme social tracker cron", [0]), ("fare tracker", [1]),
    ("daily stock cron", [2, 3]), ("stock cron", []), ("daily stock 2", []), ("daily stock b", []), ("uberwachung paket", [4]), ("ОТЧЕТ продажам", [5]), ("बिक्री रिपोर्ट", [6]),
    ("researhc stock", [2]), ("paket", [4]), ("weather", []), ("+", []),
])
def test_the_jobs_that_share_the_most_words(words, names):
    assert loosely_named_crons(words, SAVED) == [SAVED[at] for at in names]


@pytest.mark.parametrize("words,index", [
    ("acme social", 0), ("social acme", 0), ("fare tracker", 1), ("lieferung", 4), ("stock", None),
    ("acme social tracker", None), ("paket", None), ("", None),
])
def test_only_all_words_in_one_name_start_a_job_by_name(words, index):
    assert only_named_cron(words, SAVED) is (None if index is None else SAVED[index])


def test_closest_names_are_ranked_and_short():
    names = closest_cron_names("acne socal trafic", SAVED)
    assert names[0] == SAVED[0].name and len(names) == 5
