import pytest as _pytest
_pytest.importorskip("gateway")  # gateway-dependent module
pytestmark = _pytest.mark.gateway

import asyncio
import json
import pytest
from gateway.config import PlatformConfig
from hermes_evenhub_bridge.adapter import EvenG2Adapter
from hermes_evenhub_bridge.config import BridgeConfig


class FakeWS:
    def __init__(self): self.sent = []
    async def send(self, d): self.sent.append(json.loads(d))


def _adapter(tmp_path, monkeypatch):
    a = EvenG2Adapter(PlatformConfig(extra={}), bridge_cfg=BridgeConfig(token="t"),
                      status_path=tmp_path / "s.json")
    ws = FakeWS(); a._registry.register("g2", ws)
    commands = []

    async def fake_dispatch(chat_id, command, *, suppress_output=False):
        commands.append((chat_id, command))

    monkeypatch.setattr(a, "_dispatch_command", fake_dispatch)
    return a, ws, commands


PROVIDERS = [{"slug": "anthropic", "name": "Anthropic", "is_current": True,
              "models": ["claude-opus-4-5", "claude-sonnet-4-5"], "total_models": 2},
             {"slug": "gemini", "name": "Google", "models": ["gemini-3-pro"]}]


@pytest.mark.asyncio
async def test_models_list_sends_model_command_and_picker_becomes_frame(tmp_path, monkeypatch):
    a, ws, commands = _adapter(tmp_path, monkeypatch)
    await a.on_models_list("g2")
    assert commands == [("g2", "/model")]

    async def on_selected(*_a): return "unused"
    result = await a.send_model_picker("g2", PROVIDERS, "claude-sonnet-4-5", "anthropic",
                                       "key", on_selected)
    assert result.success
    frame = ws.sent[-1]
    assert frame["t"] == "models"
    assert frame["current"] == {"model": "claude-sonnet-4-5", "provider": "anthropic"}
    assert [p["slug"] for p in frame["providers"]] == ["anthropic", "gemini"]
    # The picker answered the request, so later chat text is chat text again.
    await a.send("g2", "hello")
    assert ws.sent[-1] == {"t": "assistant.delta", "text": "hello"}


@pytest.mark.asyncio
async def test_models_list_text_fallback_becomes_empty_models_frame(tmp_path, monkeypatch):
    a, ws, _ = _adapter(tmp_path, monkeypatch)
    await a.on_models_list("g2")
    await a.send("g2", "Current model: x\nNo providers")
    assert ws.sent[-1] == {"t": "models", "current": {"model": "", "provider": ""},
                           "providers": [], "note": "Current model: x\nNo providers"}


@pytest.mark.asyncio
async def test_model_set_runs_session_scoped_switch_and_routes_reply(tmp_path, monkeypatch):
    a, ws, commands = _adapter(tmp_path, monkeypatch)
    await a.on_model_set("g2", "gemini", "gemini-3-pro")
    assert commands == [("g2", "/model gemini-3-pro --provider gemini --session")]
    await a.send("g2", "Switched to gemini-3-pro")
    assert ws.sent[-1] == {"t": "model", "ok": True, "text": "Switched to gemini-3-pro"}
    await a.send("g2", "next")
    assert ws.sent[-1]["t"] == "assistant.delta"


@pytest.mark.asyncio
@pytest.mark.parametrize("provider,model", [("anthropic", "x --global"), ("--global", "m"),
                                            ("anthropic", ""), ("a", "m\n/new")])
async def test_model_set_rejects_injection(tmp_path, monkeypatch, provider, model):
    a, ws, commands = _adapter(tmp_path, monkeypatch)
    await a.on_model_set("g2", provider, model)
    assert commands == []
    assert ws.sent[-1] == {"t": "model", "ok": False, "text": "invalid model"}


@pytest.mark.asyncio
async def test_expired_wait_does_not_swallow_chat_text(tmp_path, monkeypatch):
    a, ws, _ = _adapter(tmp_path, monkeypatch)
    await a.on_models_list("g2")
    a._awaiting_models["g2"] = 0.0  # long past
    await a.send("g2", "reply")
    assert ws.sent[-1] == {"t": "assistant.delta", "text": "reply"}


def _busy(a):
    key = a._session_key_for(a._source_for("g2"))
    a._active_sessions[key] = object()


@pytest.mark.asyncio
async def test_models_list_while_busy_answers_without_dispatch(tmp_path, monkeypatch):
    a, ws, commands = _adapter(tmp_path, monkeypatch)
    _busy(a)
    await a.on_models_list("g2")
    assert commands == []
    assert ws.sent[-1]["t"] == "models" and ws.sent[-1]["providers"] == []
    assert "still answering" in ws.sent[-1]["note"]
    # The running turn's reply stays chat text.
    await a.send("g2", "turn reply")
    assert ws.sent[-1] == {"t": "assistant.delta", "text": "turn reply"}


@pytest.mark.asyncio
async def test_model_set_while_busy_is_refused(tmp_path, monkeypatch):
    a, ws, commands = _adapter(tmp_path, monkeypatch)
    _busy(a)
    await a.on_model_set("g2", "gemini", "gemini-3-pro")
    assert commands == []
    assert ws.sent[-1]["t"] == "model" and ws.sent[-1]["ok"] is False


@pytest.mark.asyncio
async def test_new_turn_clears_pending_model_waits(tmp_path, monkeypatch):
    a, ws, _ = _adapter(tmp_path, monkeypatch)
    await a.on_model_set("g2", "gemini", "gemini-3-pro")
    await a.on_models_list("g2")

    class Store:
        def get_or_create_session(self, source, force_new=False):
            from datetime import datetime
            from gateway.session import SessionEntry
            now = datetime.now()
            return SessionEntry(session_key="k", session_id="s", created_at=now, updated_at=now,
                                display_name="S", input_tokens=0, output_tokens=0)

    a.set_session_store(Store())

    async def fake_handle(event):
        pass

    monkeypatch.setattr(a, "handle_message", fake_handle)
    monkeypatch.setattr(a, "_emit_done_when_idle", lambda *_a: asyncio.sleep(0))
    await a.on_text("g2", "hello")
    await a.send("g2", "answer")
    assert ws.sent[-1] == {"t": "assistant.delta", "text": "answer"}
