"""The evidence behind an alert's decision shows only parts of a long mail, and always its amounts and dates."""
import json
import re

import pytest

from nullion.cron_delivery import MAX_CRON_ACCOUNT_FINAL_REPAIR_EVIDENCE_CHARS, _cron_final_repair_tool_evidence
from nullion.tools import ToolResult

FILLER = {"de": "Vielen Dank für Ihren Besuch bei uns. ", "ja": "ご利用ありがとうございます。またお越しください。"}
DUE = {"de": "Die Rate von {},20 € ist am 14. Januar fällig.", "ja": "お支払い{}円の期限は1月14日です。"}


def read(language, count, size, *, middle=None):
    rows = []
    for n in range(count):
        side = FILLER[language] * (size // len(FILLER[language]) // 2)
        body = f"{side}\n{DUE[language].format(4100 + n) if middle is None else middle}\n{side}"
        rows.append({"id": f"m{n}", "status": "completed", "output": {
            "id": f"m{n}", "evidence_scope": {"kind": "email_message"}, "message": {
                "id": f"m{n}", "subject": f"Info {n}", "from": f"a{n}@example.test", "date": "2026-12-01", "body": body}}})
    return ToolResult("read", "email_read", "completed", {
        "result_kind": "email_message_batch", "requested_messages": count, "completed_messages": count, "complete": True, "messages": rows})


def items(result):
    evidence = _cron_final_repair_tool_evidence([result])
    assert len(evidence) <= MAX_CRON_ACCOUNT_FINAL_REPAIR_EVIDENCE_CHARS
    return next(row["items"] for row in json.loads(evidence) if row.get("items"))


@pytest.mark.parametrize("language", ["de", "ja"])
@pytest.mark.parametrize("count,size", [(1, 3_000), (3, 12_000), (12, 3_000), (40, 12_000)])
def test_an_amount_in_the_middle_of_a_long_mail_is_there_with_its_day(language, count, size):
    shown = items(read(language, count, size))
    assert len(shown) == count
    for n, item in enumerate(shown):
        text = " ".join(line["text"] for line in item["amounts_and_dates"])
        assert str(4100 + n) in text and "14" in text and item["title"] == f"Info {n}"


def test_each_passage_is_exact_and_a_mail_that_fits_has_none():
    result = read("ja", 2, 3_000)
    for n, item in enumerate(items(result)):
        body = result.output["messages"][n]["output"]["message"]["body"]
        assert all(line["text"] in body and line["evidence_ref"].startswith("E") for line in item["amounts_and_dates"])
    assert all("amounts_and_dates" not in item for item in items(read("ja", 2, 300)))
    assert all("amounts_and_dates" not in item for item in items(read("ja", 2, 3_000, middle="お知らせです。")))


def test_a_secret_beside_an_amount_never_gets_in():
    key = "sk-" + "a1B2" * 10
    evidence = json.dumps(items(read("de", 1, 3_000, middle=f"api_key={key} 4100,20 € am 14. Januar")), ensure_ascii=False)
    assert key not in evidence and key[:12] not in evidence


BILLS = {"de": ["Wasser 41,10 €", "Gas 62,20 €", "Strom 93,30 €", "Miete 2100,40 €", "Telefon 55,50 €", "Karte 780,60 €"],
         "ja": ["水道 4110円", "ガス 6220円", "電気 9330円", "家賃 210040円", "電話 5550円", "カード 78060円"]}


@pytest.mark.parametrize("language", ["de", "ja"])
@pytest.mark.parametrize("between", ["\n", ", "])
def test_six_bills_in_one_mail_all_stand_there(language, between):
    item, = items(read(language, 1, 5_000, middle=between.join(BILLS[language])))
    text = " ".join(line["text"] for line in item["amounts_and_dates"])
    assert all(bill.split()[1].rstrip("円") in text for bill in BILLS[language]) and "more_amounts_or_dates" not in item


@pytest.mark.parametrize("language", ["de", "ja"])
def test_amounts_that_had_to_stay_out_are_announced(language):
    many = "\n".join(f"{row} {FILLER[language]}" for _ in range(3) for row in BILLS[language])
    for item in items(read(language, 40, 5_000, middle=many)) + items(read(language, 1, 5_000, middle=many)):
        assert item["amounts_and_dates"] and item["more_amounts_or_dates"] is True


def test_a_mail_with_one_amount_has_no_such_mark():
    assert all("more_amounts_or_dates" not in item for item in items(read("de", 12, 3_000)))


NUMBER = re.compile(r"\d(?:[\d.,'’\u00a0:/-]*\d)?")


def passages(language, middle, *, count=1):
    result = read(language, count, 5_000, middle=middle)
    shown = items(result)
    whole = set(NUMBER.findall(result.output["messages"][0]["output"]["message"]["body"]))
    for item in shown:
        for line in item.get("amounts_and_dates", ()):
            assert set(NUMBER.findall(line["text"])) <= whole, line
    return shown


@pytest.mark.parametrize("language,names", [("de", ["Wasser", "Gas", "Miete"]), ("ja", ["水道", "ガス", "家賃"])])
def test_an_amount_below_its_name_keeps_the_name(language, names):
    item, = passages(language, "\n".join(f"{name}\n${amount}" for name, amount in zip(names, ["41.00", "62.00", "2100.00"])))
    text = "\n".join(line["text"] for line in item["amounts_and_dates"])
    assert all(name in text and amount in text for name, amount in zip(names, ["41.00", "62.00", "2100.00"]))
    assert "more_amounts_or_dates" not in item


@pytest.mark.parametrize("language,middle,days", [
    ("de", "Papers by January 5, the exam itself on January 12, and then results on January 19 for everybody.", ["January 5", "January 12", "January 19"]),
    ("de", "Unterlagen bis 5. Januar, die Prüfung selbst am 12. Januar und dann Ergebnisse am 19. Januar für alle.", ["5. Januar", "12. Januar", "19. Januar"]),
    ("ja", "書類は1月5日まで、試験そのものは1月12日、そして結果は1月19日に全員へ。", ["1月5日", "1月12日", "1月19日"]),
    ("de", "Papers by 2027-01-05, the exam is on 2027-01-12 and the results come on 2027-01-19.", ["2027-01-05", "2027-01-12", "2027-01-19"]),
])
def test_days_close_together_are_all_there_and_whole(language, middle, days):
    item, = passages(language, middle)
    text = "\n".join(line["text"] for line in item["amounts_and_dates"])
    assert all(day in text for day in days) and "more_amounts_or_dates" not in item


@pytest.mark.parametrize("language", ["de", "ja"])
@pytest.mark.parametrize("count", [1, 12, 40])
def test_no_passage_cuts_a_number(language, count):
    close = ", ".join(f"{row} 2027-01-{n + 10}" for n, row in enumerate(BILLS[language] * 3))
    for middle in ("\n".join(BILLS[language]), ", ".join(BILLS[language]), close, DUE[language].format(4100)):
        assert passages(language, middle, count=count)
