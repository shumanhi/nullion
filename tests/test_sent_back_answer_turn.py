"""An answer kept at the end of a turn is one from this turn, in any language and without a readable question."""
import pytest

from nullion.agent_turn.model_step import _answer_sent_back


def _message(role, text):
    return {"role": role, "content": [{"type": "text", "text": text}]}


EARLIER = [_message("user", "What is the capital of Peru?"), _message("assistant", "Lima.")]


@pytest.mark.parametrize("question", ["Trains to Boston?", "¿Qué trenes van a Boston?"])
def test_the_last_answer_of_this_turn_is_kept(question):
    messages = [*EARLIER, _message("user", f"Context\n\n{question}"), _message("assistant", "Draft."), _message("user", "Check it.")]

    assert _answer_sent_back({"user_message": question, "messages": messages}) == "Draft."


@pytest.mark.parametrize("question, sent", [
    ("", {"role": "user", "content": [{"type": "image", "source": {}}]}),
    ("Trains  to\nBoston?", _message("user", "Trains to Boston?")),
    ("Trains to Boston?", _message("user", "Trains to Boston?")),
])
def test_an_answer_to_an_earlier_question_is_never_sent_again(question, sent):
    assert _answer_sent_back({"user_message": question, "messages": [*EARLIER, sent]}) is None
