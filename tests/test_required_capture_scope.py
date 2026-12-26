"""Delivery filtering cannot silently turn a required multi-step plan into navigation."""
from hypothesis import given, strategies as st

from nullion.turn_context_policy import TurnToolEvidence, TurnToolScopeDecision
from nullion.tools import ToolRegistry, ToolRiskLevel, ToolSideEffectClass, ToolSpec


@given(required=st.booleans(), prompt=st.sampled_from(["画像をください", "Envía la imagen", "أرسل الصورة"]),
       response=st.sampled_from(["approved", "declined", "unrelated", "timeout", "malformed", "no_ingress"]))
def test_only_verified_required_capture_can_recover_delivery(required, prompt, response):
    import json
    from nullion.turn_context_policy import _resolve_required_source_delivery

    registry = ToolRegistry()
    name = "opaque_capture"
    registry.register(ToolSpec(name, "Capture", ToolRiskLevel.LOW, ToolSideEffectClass.READ,
        False, 2, source_artifact_only=True, source_artifact_extensions=(".png",)), lambda _: None)
    calls = []
    class Provider:
        def create(self, **kwargs):
            calls.append(kwargs)
            if response == "timeout":
                raise TimeoutError
            text = json.dumps({"deliver": response != "declined", "quote": "unrelated" if response == "unrelated" else prompt})
            return {"content": [{"type": "text", "text": "{" if response == "malformed" else text}]}

    evidence = TurnToolEvidence(current_user_message=prompt, submitted_user_message=None if response == "no_ingress" else prompt)
    decision = TurnToolScopeDecision(valid=True, requested_tool_names=(name,),
        required_tool_names=(name,) if required else (), requested_artifact_extensions=(".png",))
    result = _resolve_required_source_delivery(decision, evidence=evidence, registry=registry, model_client=Provider())
    assert len(calls) == int(required and response != "no_ingress")
    assert result.source_artifact_delivery_requested is (required and response == "approved")
    assert result.required_tool_names == decision.required_tool_names
