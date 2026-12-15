import json
from hermes_evenhub_bridge import protocol as p


def test_parse_client_hello():
    msg = p.parse_client(json.dumps({"t": "hello", "token": "tok", "device": "g2"}))
    assert msg == {"t": "hello", "token": "tok", "device": "g2"}


def test_build_assistant():
    assert json.loads(p.assistant("hi")) == {"t": "assistant", "text": "hi"}


def test_build_history():
    items = [{"kind": "user", "text": "hi"}, {"kind": "assistant", "text": "hello"}]
    assert json.loads(p.history("s1", items)) == {
        "t": "history", "id": "s1", "items": items, "ok": True}
    assert json.loads(p.history("s1", [], ok=False)) == {
        "t": "history", "id": "s1", "items": [], "ok": False}


def test_reject_unknown_client():
    import pytest
    with pytest.raises(ValueError):
        p.parse_client(json.dumps({"t": "nope"}))


def test_parse_client_queue_now():
    assert p.parse_client(json.dumps({"t": "queue.now"})) == {"t": "queue.now"}


def test_tool_start_omits_empty_optional_fields():
    assert json.loads(p.tool_start("bash")) == {"t": "tool.start", "name": "bash"}
    assert json.loads(p.tool_start("bash", label="echo hi", emoji="⚙")) == {
        "t": "tool.start", "name": "bash", "label": "echo hi", "emoji": "⚙"}


def test_parse_model_frames():
    assert p.parse_client(json.dumps({"t": "models.list"})) == {"t": "models.list"}
    msg = p.parse_client(json.dumps({"t": "model.set", "provider": "anthropic", "model": "m"}))
    assert msg["provider"] == "anthropic" and msg["model"] == "m"


def test_build_models_and_model_result():
    rows = [{"slug": "anthropic", "name": "Anthropic", "current": True, "models": ["m"], "total": 1}]
    assert json.loads(p.models("m", "anthropic", rows)) == {
        "t": "models", "current": {"model": "m", "provider": "anthropic"}, "providers": rows}
    assert json.loads(p.models("", "", [], note="no keys"))["note"] == "no keys"
    assert json.loads(p.model_result(True, "Switched")) == {"t": "model", "ok": True, "text": "Switched"}
