"""Table choices bind to one acknowledged native offer and one delivery."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from nullion.messaging_adapters import PlatformDelivery, build_platform_delivery_receipt
from nullion.runtime_store import RuntimeStore
from nullion.table_delivery import (
    TableChoiceAlreadyHandled,
    TableDeliveryScope,
    claim_table_delivery,
    propose_table_delivery,
    settle_table_delivery,
)


def test_table_option_requires_exact_ack_then_claims_once_and_retries_only_definite_failure():
    store = RuntimeStore()
    runtime = SimpleNamespace(store=store, checkpoint=lambda: None)
    scope = TableDeliveryScope("telegram", "-22", "42", "19")
    conversation = "telegram:-22"
    store.add_conversation_event({
        "conversation_id": conversation, "event_type": "conversation.chat_turn", "turn_id": "source",
        "created_at": datetime.now(UTC).isoformat(),
    })
    state = propose_table_delivery(scope=scope, conversation_id=conversation, source_turn_id="source",
        markdown="| 項目 | 値 |\n|---|---|\n| A | 42 |", request_id="original")
    receipt = build_platform_delivery_receipt(channel="telegram", target_id="-22",
        delivery=PlatformDelivery(text="Pick a format", attachments=()), transport_ok=True,
        request_id="original", message_id="53")

    def claim(request="choice", *, current_scope=scope, reply_context=None):
        return claim_table_delivery(runtime, scope=current_scope, conversation_id=conversation,
            text=".csv", request_id=request, reply_context=reply_context)

    settle_table_delivery(runtime, state, replace(receipt, message_id=None))
    assert claim() is None
    settle_table_delivery(runtime, state, receipt)
    assert claim(current_scope=replace(scope, actor_id="43")) is None
    assert claim(current_scope=replace(scope, topic_id="51")) is None
    assert claim(current_scope=replace(scope, target_id="-23")) is None
    assert claim(reply_context={"reply_to_message_id": "53"}) is None
    assert claim(reply_context={"reply_to_message_id": "52", "reply_to_own_bot": True}) is None

    def attempt(identity):
        try:
            return claim(f"choice-{identity}", reply_context={
                "reply_to_message_id": "53", "reply_to_own_bot": True})
        except TableChoiceAlreadyHandled:
            return None

    with ThreadPoolExecutor(max_workers=2) as executor:
        winner, = [choice for choice in executor.map(attempt, [1, 2]) if choice is not None]
    failed = replace(receipt, request_id=winner.request_id, status="failed",
        text_delivered=False, delivered_text=None, error="attachment_upload_failed")
    settle_table_delivery(runtime, winner, failed)

    retried = claim("retry")
    assert retried is not None and retried.extension == "csv"
    settle_table_delivery(runtime, retried, replace(failed, request_id="retry", status="unknown"))
    assert claim("new") is None
    with pytest.raises(TableChoiceAlreadyHandled):
        claim("retry")


@pytest.mark.parametrize("suffix", [".db", ".json"])
def test_table_selection_uses_one_durable_claim_across_stale_runtimes_and_store_refresh(tmp_path, suffix):
    from nullion.runtime import bootstrap_persistent_runtime

    database = tmp_path / ("runtime" + suffix)
    owner = bootstrap_persistent_runtime(database)
    scope = TableDeliveryScope("telegram", "42", "42")
    conversation = "telegram:42"
    owner.store.add_conversation_event({
        "event_type": "conversation.chat_turn", "conversation_id": conversation,
        "turn_id": "source", "created_at": datetime.now(UTC).isoformat(),
    })
    owner.checkpoint_conversation_events(conversation_id=conversation)
    offer = propose_table_delivery(scope=scope, conversation_id=conversation, source_turn_id="source",
        markdown="| Name | Value |\n|---|---|\n| A | 42 |", request_id="offer")
    sent = build_platform_delivery_receipt(channel="telegram", target_id="42",
        delivery=PlatformDelivery(text="Choose a format", attachments=()), transport_ok=True,
        request_id="offer", message_id="53")
    settle_table_delivery(owner, offer, sent)

    left, right, stale = (bootstrap_persistent_runtime(database) for _ in range(3))

    def select(entry):
        runtime, request = entry
        try:
            return runtime, claim_table_delivery(runtime, scope=scope, conversation_id=conversation,
                text="2", request_id=request,
                reply_context={"reply_to_own_bot": True, "reply_to_message_id": "53"})
        except TableChoiceAlreadyHandled:
            return runtime, None

    with ThreadPoolExecutor(max_workers=2) as pool:
        attempts = list(pool.map(select, [(left, "first"), (right, "second")]))
    (winner, selection), = [(runtime, choice) for runtime, choice in attempts if choice]
    (loser, _), = [(runtime, choice) for runtime, choice in attempts if not choice]

    # Full saves and a stale in-process refresh must preserve the unique
    # claim, then the exact transport acknowledgement closes it after reload.
    loser.checkpoint(force=True)
    winner.store = stale.store
    settle_table_delivery(winner, selection, replace(sent, request_id=selection.request_id, attachment_count=1))
    durable = bootstrap_persistent_runtime(database)
    history = durable.store.list_conversation_events(conversation, event_types=(scope.event_type(),))
    assert [event["status"] for event in history] == ["offered", "sending", "delivered"]
    assert winner.store.latest_conversation_event_after_reset(conversation, scope.event_type())["status"] == "delivered"

    settle_table_delivery(stale, offer, sent)
    reloaded = bootstrap_persistent_runtime(database)
    assert reloaded.store.latest_conversation_event_after_reset(conversation, scope.event_type())["status"] == "delivered"


def test_table_offer_and_unquoted_selection_reject_a_reset_by_another_process(tmp_path):
    from nullion.runtime import bootstrap_persistent_runtime

    database = tmp_path / "runtime.db"
    owner = bootstrap_persistent_runtime(database)
    scope = TableDeliveryScope("telegram", "42", "42")
    conversation = "telegram:42"
    owner.store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": conversation,
        "turn_id": "source", "created_at": datetime.now(UTC).isoformat()})
    owner.checkpoint_conversation_events(conversation_id=conversation)
    offer = propose_table_delivery(scope=scope, conversation_id=conversation, source_turn_id="source",
        markdown="| Name | Value |\n|---|---|\n| A | 42 |", request_id="offer")
    receipt = build_platform_delivery_receipt(channel="telegram", target_id="42",
        delivery=PlatformDelivery(text="Choose a format", attachments=()), transport_ok=True,
        request_id="offer", message_id="53")
    settle_table_delivery(owner, offer, receipt)
    stale = bootstrap_persistent_runtime(database)
    owner.store.add_conversation_event({"event_type": "conversation.session_reset", "conversation_id": conversation,
        "turn_id": "newer", "created_at": datetime.now(UTC).isoformat()})
    owner.checkpoint_conversation_events(conversation_id=conversation)

    late_offer = propose_table_delivery(scope=scope, conversation_id=conversation, source_turn_id="source",
        markdown=offer.markdown, request_id="late-offer")
    settle_table_delivery(stale, late_offer, replace(receipt, request_id="late-offer"))
    with pytest.raises(TableChoiceAlreadyHandled):
        claim_table_delivery(stale, scope=scope, conversation_id=conversation, text="2",
                             request_id="numeric", reply_context=None)
    restored = bootstrap_persistent_runtime(database)
    offers = restored.store.list_conversation_events(conversation, event_types=(scope.event_type(),))
    assert [row["offer_id"] for row in offers] == [offer.offer_id]



@pytest.mark.parametrize("input_text", [".html", ".csv", ".docx", ".xlsx", ".pdf", ".md", ".json", ".tsv", ".txt"])
def test_supported_extension_choices_are_machine_readable(input_text):
    from nullion.table_delivery import table_delivery_selection
    assert table_delivery_selection(input_text) == input_text[1:]
    assert table_delivery_selection(f"/table {input_text}") == input_text[1:]


_ROWS = "| 項目 | 値 |\n|---|---|\n" + "\n".join(f"| A{number} | {number} |" for number in range(30))


@pytest.mark.parametrize(("before", "kept"), [
    ("## Überblick\n\nDas **Haus** ist [offen](https://example.org/a).\n\n", ("Überblick", "Das **Haus** ist", "https://example.org/a")),
    ("Erstens.\n\n1. Eins\n2. Zwei\n\nDanach.\n\n", ("Erstens.",)),
    ("Kurz.\n\n" + "Wort " * 700 + "\n\n", ("Kurz.",)),
    ("", ()),
])
def test_the_format_question_keeps_the_text_above_the_table(before, kept):
    from nullion.table_delivery import table_choice_prompt
    from nullion.table_presentation import inspect_table_answer

    table = inspect_table_answer(before + _ROWS + "\n\nNach der Tabelle.")
    prompt = table_choice_prompt(table)
    head, question = prompt.split("The results table has 30 rows.")
    assert all(words in head for words in kept) and bool(head) is bool(kept)
    assert not any(words in head for words in ("Eins", "Danach", "Wort", "A1", "Nach der"))
    assert "1. Show the rows in chat" in question and len(prompt) < 3500
