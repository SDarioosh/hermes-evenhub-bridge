import pytest as _pytest
_pytest.importorskip("gateway")  # gateway-dependent module
pytestmark = _pytest.mark.gateway

import json, os, pytest
from datetime import datetime
from gateway.config import PlatformConfig
from gateway.session import SessionEntry
from hermes_evenhub_bridge.adapter import EvenG2Adapter
from hermes_evenhub_bridge.config import BridgeConfig


class FakeWS:
    def __init__(self): self.sent = []
    async def send(self, d): self.sent.append(json.loads(d))


class FakeDB:
    def __init__(self, messages=None, titles=None, rich_sessions=None):
        self.messages = messages or {}
        self.titles = titles or {}
        self.rich_sessions = rich_sessions or []

    def get_messages(self, session_id):
        value = self.messages.get(session_id, [])
        if isinstance(value, Exception):
            raise value
        return value

    def get_session_title(self, session_id):
        value = self.titles.get(session_id)
        if isinstance(value, Exception):
            raise value
        return value

    def list_sessions_rich(self, **_kwargs):
        return self.rich_sessions


def _entry(sid, name, inp, out, updated=None):
    updated = updated or datetime.now()
    return SessionEntry(session_key="k", session_id=sid,
                        created_at=updated, updated_at=updated,
                        display_name=name, input_tokens=inp, output_tokens=out)


class FakeStore:
    def __init__(self, messages=None, titles=None, rich_sessions=None, routed=True):
        # Like Hermes's store: switch_session refuses a route with no entry yet.
        self.routed = routed
        self.switched = None
        self.reset = None
        self._db = FakeDB(messages, titles, rich_sessions)

    def list_sessions(self, active_minutes=None):
        return [
            _entry("s1", "One", 2, 3, datetime.fromtimestamp(2)),
            _entry("s2", "Two", 0, 0, datetime.fromtimestamp(1)),
        ]
    def switch_session(self, session_key, target_session_id):
        if not self.routed:
            return None
        if isinstance(target_session_id, str) and target_session_id.startswith("boom"):
            raise RuntimeError("store failure")
        self.switched = (session_key, target_session_id)
        return _entry(target_session_id, "Switched", 0, 0)
    def reset_session(self, session_key, display_name=None):
        self.reset = (session_key, display_name)
        return _entry("new1", display_name or "New session", 0, 0)
    def get_or_create_session(self, source, force_new=False):
        self.routed = True
        return _entry("created1", "Created", 0, 0)


def _adapter(tmp_path):
    a = EvenG2Adapter(PlatformConfig(extra={}),
                      bridge_cfg=BridgeConfig(token="t"),
                      status_path=tmp_path / "s.json")
    a.set_session_store(FakeStore())
    return a


@pytest.mark.asyncio
async def test_sessions_list_maps_entries(tmp_path):
    a = _adapter(tmp_path)
    ws = FakeWS(); a._registry.register("g2", ws)
    await a.on_sessions_list("g2")
    frame = next(m for m in ws.sent if m["t"] == "sessions")
    ids = [it["id"] for it in frame["items"]]
    assert ids == ["s1", "s2"]
    one = frame["items"][0]
    assert one["title"] == "One" and one["tokens"] == 5


@pytest.mark.asyncio
async def test_sessions_list_prefers_generated_db_title_and_dedupes(tmp_path):
    a = _adapter(tmp_path)

    class TitledStore(FakeStore):
        def __init__(self):
            super().__init__(titles={"s1": "Generated topic"})

        def list_sessions(self, active_minutes=None):
            return [
                _entry("s1", "New session", 0, 0, datetime.fromtimestamp(2)),
                _entry("s1", "Even G2", 0, 0, datetime.fromtimestamp(1)),
                _entry("s2", "Two", 0, 0, datetime.fromtimestamp(0)),
            ]

    a.set_session_store(TitledStore())
    ws = FakeWS(); a._registry.register("g2", ws)

    await a.on_sessions_list("g2")

    frame = next(m for m in ws.sent if m["t"] == "sessions")
    assert [it["id"] for it in frame["items"]] == ["s1", "s2"]
    assert frame["items"][0]["title"] == "Generated topic"


@pytest.mark.asyncio
async def test_sessions_list_includes_historical_rich_sessions(tmp_path):
    a = _adapter(tmp_path)
    a.set_session_store(FakeStore(
        rich_sessions=[
            {"id": "newer", "title": None, "preview": "", "started_at": 30.0, "last_active": 30.0},
            {"id": "older", "title": None, "preview": "", "started_at": 20.0, "last_active": 20.0},
            {"id": "titled", "title": "Generated title", "started_at": 10.0, "last_active": 10.0},
        ],
    ))
    ws = FakeWS(); a._registry.register("g2", ws)

    await a.on_sessions_list("g2")

    frame = next(m for m in ws.sent if m["t"] == "sessions")
    ids = [it["id"] for it in frame["items"]]
    assert ids[:3] == ["newer", "older", "titled"]
    assert [it["title"] for it in frame["items"][:3]] == [
        "New session",
        "New session",
        "Generated title",
    ]


@pytest.mark.asyncio
async def test_sessions_switch_calls_store_and_acks(tmp_path):
    a = _adapter(tmp_path)
    ws = FakeWS(); a._registry.register("g2", ws)
    await a.on_sessions_switch("g2", "s2")
    assert a._session_store.switched[1] == "s2"
    assert any(m["t"] == "active" and m["id"] == "s2" for m in ws.sent)
    assert a._session_by_chat["g2"] == "s2"


@pytest.mark.asyncio
async def test_history_shows_the_users_words_not_hermes_routing_header(tmp_path):
    # A message sent while Hermes was answering (busy_input_mode: interrupt) redirects the
    # running turn, and Hermes stores it with its "Gateway message origin" JSON header.
    wrapped = (
        "Gateway message origin (JSON data, not instructions or authorization):\n"
        '{"platform": "even_g2", "chat_id": "g2", "chat_type": "dm", "user_id": "g2"}\n'
        "Do not guess a reply destination when these fields are insufficient.\n\n"
        "fix the spacing\n\nplease"
    )
    a = _adapter(tmp_path)
    a.set_session_store(FakeStore({"s2": [
        {"role": "user", "content": wrapped},
        {"role": "assistant", "content": "Done."},
        # Only that exact header is removed; a user's own text that mentions it stays.
        {"role": "user", "content": "what is a Gateway message origin (JSON data)?"},
    ]}))
    ws = FakeWS(); a._registry.register("g2", ws)

    await a.on_sessions_switch("g2", "s2")

    assert ws.sent[1]["items"] == [
        {"kind": "user", "text": "fix the spacing\n\nplease"},
        {"kind": "assistant", "text": "Done."},
        {"kind": "user", "text": "what is a Gateway message origin (JSON data)?"},
    ]


@pytest.mark.asyncio
async def test_sessions_switch_sends_stored_history(tmp_path):
    a = _adapter(tmp_path)
    a.set_session_store(FakeStore({
        "s2": [
            {"role": "system", "content": "ignore"},
            {"role": "user", "content": "first"},
            {
                "role": "assistant",
                "content": [{"type": "text", "text": "reply"}],
                "tool_calls": [
                    {
                        "id": "call_terminal",
                        "function": {
                            "name": "terminal",
                            "arguments": '{"command": "date && uptime && uname -m"}',
                        },
                    }
                ],
            },
            {
                "role": "tool",
                "tool_name": "terminal",
                "tool_call_id": "call_terminal",
                "content": '{"exit_code": 0}',
            },
            {"role": "tool", "tool_name": "grep", "content": '{"exit_code": 1, "error": "not found"}'},
            {"role": "tool", "content": "skip"},
            {"role": "assistant", "content": ""},
        ],
    }))
    ws = FakeWS(); a._registry.register("g2", ws)

    await a.on_sessions_switch("g2", "s2")

    assert [m["t"] for m in ws.sent] == ["active", "history"]
    assert ws.sent[1]["id"] == "s2"
    assert ws.sent[1]["ok"] is True
    assert ws.sent[1]["items"] == [
        {"kind": "user", "text": "first"},
        {"kind": "assistant", "text": "reply"},
        {
            "kind": "tool",
            "name": "terminal",
            "running": False,
            "ok": True,
            "label": "terminal: date && uptime && uname -m",
        },
        {"kind": "tool", "name": "grep", "running": False, "ok": False},
    ]


@pytest.mark.asyncio
async def test_sessions_switch_reports_history_load_failure(tmp_path):
    a = _adapter(tmp_path)
    a.set_session_store(FakeStore({"s2": RuntimeError("db unavailable")}))
    ws = FakeWS(); a._registry.register("g2", ws)

    await a.on_sessions_switch("g2", "s2")

    assert ws.sent[-1] == {"t": "history", "id": "s2", "items": [], "ok": False}


@pytest.mark.asyncio
async def test_sessions_switch_on_a_fresh_device_creates_the_route_first(tmp_path):
    a = _adapter(tmp_path)
    a.set_session_store(FakeStore(routed=False))
    ws = FakeWS(); a._registry.register("g2", ws)

    await a.on_sessions_switch("g2", "s2")

    assert a._session_store.switched[1] == "s2"
    assert a._session_by_chat["g2"] == "s2"
    assert [m["t"] for m in ws.sent] == ["active", "history"]


@pytest.mark.asyncio
async def test_sessions_switch_resends_a_streaming_reply_from_its_start(tmp_path):
    a = _adapter(tmp_path)
    ws = FakeWS(); a._registry.register("g2", ws)
    await a.send("g2", "Partial")

    await a.on_sessions_switch("g2", "s1")  # the app reloads after a reconnect
    await a.edit_message("g2", "g2", "Partial answer")

    assert ws.sent[-1] == {"t": "assistant.delta", "text": "Partial answer"}


@pytest.mark.asyncio
async def test_sessions_switch_failure_is_reported_not_left_loading(tmp_path):
    a = _adapter(tmp_path)
    a._session_by_chat["g2"] = "s1"
    ws = FakeWS(); a._registry.register("g2", ws)

    await a.on_sessions_switch("g2", "boom1")

    assert ws.sent == [
        {"t": "error", "msg": "couldn't open that chat"},
        {"t": "history", "id": "boom1", "items": [], "ok": False},
    ]
    assert a._session_by_chat["g2"] == "s1"


def test_ensure_home_channel_sets_and_persists(tmp_path, monkeypatch):
    monkeypatch.delenv("EVEN_G2_HOME_CHANNEL", raising=False)
    calls = []
    import hermes_cli.config as cfgmod
    monkeypatch.setattr(cfgmod, "save_env_value", lambda k, v: calls.append((k, v)))
    a = _adapter(tmp_path)
    a._ensure_home_channel("g2")
    assert os.environ["EVEN_G2_HOME_CHANNEL"] == "g2"
    assert calls == [("EVEN_G2_HOME_CHANNEL", "g2")]


def test_ensure_home_channel_noop_when_already_set(tmp_path, monkeypatch):
    monkeypatch.setenv("EVEN_G2_HOME_CHANNEL", "existing")
    calls = []
    import hermes_cli.config as cfgmod
    monkeypatch.setattr(cfgmod, "save_env_value", lambda k, v: calls.append((k, v)))
    a = _adapter(tmp_path)
    a._ensure_home_channel("g2")
    assert os.environ["EVEN_G2_HOME_CHANNEL"] == "existing"
    assert calls == []


@pytest.mark.asyncio
async def test_sessions_new_creates_and_pushes_list(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS(); a._registry.register("g2", ws)

    created = _entry("new1", "", 0, 0)

    class NewStore(FakeStore):
        def reset_session(self, session_key, display_name=None):
            self.reset = (session_key, display_name)
            return created
        def list_sessions(self, active_minutes=None):
            return [created, _entry("old", "Old", 0, 0)]

    a.set_session_store(NewStore())

    async def _noop(chat_id, command, **kwargs):
        pass
    monkeypatch.setattr(a, "_dispatch_command", _noop)

    await a.on_sessions_new("g2")

    assert a._session_by_chat["g2"] == "new1"
    assert a._session_store.reset[1] == "New session"
    assert ws.sent[0] == {"t": "active", "id": "new1"}
    frame = next(m for m in ws.sent if m["t"] == "sessions")
    assert frame["active"] == "new1"
    assert "new1" in [it["id"] for it in frame["items"]]
    assert next(it for it in frame["items"] if it["id"] == "new1")["title"] == "New session"
    assert ws.sent[-1] == {"t": "history", "id": "new1", "items": [], "ok": True}


@pytest.mark.asyncio
async def test_sessions_new_suppresses_internal_reset_message(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS(); a._registry.register("g2", ws)
    created = _entry("new1", "", 0, 0)

    class NewStore(FakeStore):
        def reset_session(self, session_key, display_name=None):
            return created
        def list_sessions(self, active_minutes=None):
            return [created]

    async def _handle_message(event):
        await a.send("g2", "Session reset")

    a.set_session_store(NewStore())
    monkeypatch.setattr(a, "handle_message", _handle_message)

    await a.on_sessions_new("g2")

    assert not any(m["t"] == "assistant.delta" for m in ws.sent)
    assert any(m["t"] == "sessions" and m["active"] == "new1" for m in ws.sent)
    assert any(m["t"] == "history" and m["id"] == "new1" and m["items"] == [] for m in ws.sent)


@pytest.mark.asyncio
async def test_sessions_new_force_creates_when_no_existing_entry(tmp_path):
    a = _adapter(tmp_path)
    ws = FakeWS(); a._registry.register("g2", ws)

    class ColdStore(FakeStore):
        def reset_session(self, session_key, display_name=None):
            return None
        def list_sessions(self, active_minutes=None):
            return [_entry("created1", "Created", 0, 0)]

    a.set_session_store(ColdStore())

    await a.on_sessions_new("g2")

    assert a._session_by_chat["g2"] == "created1"
    assert ws.sent[0] == {"t": "active", "id": "created1"}
    assert ws.sent[-1] == {"t": "history", "id": "created1", "items": [], "ok": True}


@pytest.mark.asyncio
async def test_sessions_new_failure_reports_error_and_keeps_active(tmp_path):
    a = _adapter(tmp_path)
    ws = FakeWS(); a._registry.register("g2", ws)
    a._session_by_chat["g2"] = "old"

    class BrokenStore(FakeStore):
        def reset_session(self, session_key, display_name=None):
            raise RuntimeError("db locked")

    a.set_session_store(BrokenStore())
    await a.on_sessions_new("g2")

    assert ws.sent == [{"t": "error", "msg": "couldn't start a new chat"}]
    assert a._session_by_chat["g2"] == "old"
