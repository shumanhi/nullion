"""Links of an email keep the label and the offer that a reader sees."""
import base64
import json

from hypothesis import given, settings, strategies as st

from nullion.source_context_projection import (
    SHORT_LINKS, account_records, compact_email_batch, compact_email_message, with_short_email_links,
)
from nullion.tools import _EMAIL_LINKS_MAX_CHARS, _compact_gmail_message, _email_message_evidence_scope


def message(html, plain=None):
    def part(mime, value):
        return {"mimeType": mime, "body": {"data": base64.urlsafe_b64encode(value.encode()).decode().rstrip("=")}}
    parts = ([] if plain is None else [part("text/plain", plain)]) + [part("text/html", html)]
    return _compact_gmail_message({"id": "m", "payload": {"mimeType": "multipart/alternative", "parts": parts}},
                                  include_body=True)


def offers(count, button):
    return "".join(f'<table><tr><td>Rabais {n}</td></tr><tr><td><a href="https://shop.test/r/{n}">{button}</a></td></tr></table>'
                   for n in range(count))


def test_image_buttons_with_the_same_label_stay_with_their_offer():
    links = message("<body>" + offers(3, '<img alt="カードに送る" src="b.png">') + "</body>")["links"]
    assert [(row["text"], row["context"], row["url"]) for row in links] == [
        ("カードに送る", f"Rabais {n} カードに送る", f"https://shop.test/r/{n}") for n in range(3)]


def test_plain_text_addresses_do_not_take_the_places_of_labelled_links():
    plain = " ".join(f"Rabais {n} https://track.test/{n}" for n in range(60))
    result = message("<body>" + '<a href="https://shop.test/logo"><img src="l.png"></a>' + offers(3, "Activer") + "</body>", plain)
    assert [row.get("text") for row in result["links"]] == ["Activer"] * 3 + [None] * 61
    assert result["links"][3]["url"] == "https://shop.test/logo" and "links_omitted" not in result


def test_an_address_only_in_the_plain_text_is_kept():
    result = message('<body><a href="https://list.test/off">Se désabonner</a></body>', "Le rapport : https://shop.test/rapport")
    assert [row["url"] for row in result["links"]] == ["https://list.test/off", "https://shop.test/rapport"]


def read(count, *, text="Bonjour", address="https://shop.test/r/{n}"):
    """A read email with so many offers, as the tool returns it."""
    found = message(f"<body><p>{text}</p>" + "".join(
        f'<table><tr><td>Rabais {n}</td></tr><tr><td><a href="{address.format(n=n)}">Activer</a></td></tr></table>'
        for n in range(count)) + "</body>")
    return {"id": "m", "provider_id": "p", "message": {**found, "subject": "Offres"},
            "evidence_scope": _email_message_evidence_scope(found)}


def test_a_link_with_its_own_label_needs_no_context():
    result = message("<body>" + "".join(f'<p><a href="https://shop.test/{n}">Article {n}</a></p>' for n in range(45)) + "</body>")
    assert len(result["links"]) == 45
    assert all("context" not in row for row in result["links"])


def test_the_fortieth_link_is_saved_whole_and_the_short_list_says_how_many_more_there_are():
    address = "https://shop.test/r/{n}?key=" + "k" * 3_000
    output = read(45, address=address)
    assert output["message"]["links"][39] == {"url": address.format(n=39), "text": "Activer", "context": "Rabais 39 Activer"}
    assert "links_omitted" not in output["message"]
    for view in (compact_email_message(output, max_chars=20_000)[0], with_short_email_links(output)):
        shown = view["message"]["links"]
        assert shown == output["message"]["links"][:len(shown)] and 1 <= len(shown) <= SHORT_LINKS
        assert view["message"]["links_omitted"] == 45 - len(shown)
    # The view is a copy. The read message still has them all.
    assert len(output["message"]["links"]) == 45


def test_a_link_without_room_is_counted_and_never_cut():
    long = "https://shop.test/" + "x" * _EMAIL_LINKS_MAX_CHARS
    result = message(f'<body><a href="{long}">Trop long</a><a href="https://shop.test/b">Court</a></body>')
    assert result["links"] == [{"url": "https://shop.test/b", "text": "Court"}] and result["links_omitted"] >= 1


def test_a_long_text_does_not_hide_that_there_are_links():
    view, omitted = compact_email_message(read(40, text="Texte. " * 5_000), max_chars=3_000)
    assert view["message"]["body_truncated"] is True and view["message"]["links"]
    assert view["message"]["links_omitted"] == 40 - len(view["message"]["links"])
    assert ["message", "links"] in omitted


def test_the_links_of_a_message_are_not_records_of_the_account():
    assert [row.title for row in account_records(read(40))] == ["Offres"]


@settings(deadline=None, max_examples=60)
@given(count=st.integers(0, 60), length=st.integers(0, 6_000), room=st.integers(400, 12_000))
def test_every_view_fits_and_counts_each_link_once(count, length, room):
    output = read(count, text="é\" " * (length // 3) or "a")
    view, _ = compact_email_message(output, max_chars=room)
    batch = compact_email_batch({"result_kind": "email_message_batch", "messages": [
        {"id": "m", "status": "completed", "output": output}]}, max_chars=room)
    if view is not None:
        assert len(json.dumps(view, ensure_ascii=False)) <= room
        links, others = view["message"].get("links", []), view["message"].get("links_omitted")
        assert links == output["message"].get("links", [])[:len(links)]
        assert others is None and (len(links) == count or not links) or len(links) + others == count
        # A view of a view keeps the same count.
        again, _ = compact_email_message(view, max_chars=room)
        if again is not None and others:
            assert len(again["message"].get("links", [])) + again["message"].get("links_omitted", 0) in {0, count}
    assert len(json.dumps(batch, ensure_ascii=False)) <= max(room, 200)


def test_the_same_address_twice_is_one_link():
    twice = '<p><a href="https://shop.test/a">Ouvrir</a></p><p>Voir <a href="https://shop.test/a">Ouvrir</a></p>'
    assert message(f"<body>{twice}</body>")["links"] == [{"url": "https://shop.test/a", "text": "Ouvrir"}]


def test_only_plain_text_still_gives_its_addresses():
    encoded = base64.urlsafe_b64encode("Voir https://shop.test/x.".encode()).decode()
    result = _compact_gmail_message({"id": "m", "payload": {"mimeType": "text/plain", "body": {"data": encoded}}}, include_body=True)
    assert result["links"] == [{"url": "https://shop.test/x"}]
