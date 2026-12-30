"""Answers a test model gives when the browser worker asks what a press sends."""
import json


def asked_requests(messages):
    """The question itself, without the marks around untrusted text."""
    text = messages[0]["content"]
    return json.loads(text[text.index("{"):text.rindex("}") + 1])


def judged(messages, effect, known_from="request"):
    """One answer for every request in the question. `effect` is one for all, or a function of the request."""
    rows = [{"request": row["request"], "effect": effect(row) if callable(effect) else effect, "known_from": known_from}
            for row in asked_requests(messages)["requests"]]
    return {"content": [{"type": "tool_use", "id": "judge", "name": "judge_sent_requests", "input": {"requests": rows}}]}
