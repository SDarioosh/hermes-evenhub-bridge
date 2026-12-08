"""Session titles, list and history read from Hermes 1.0's real session store.

Hermes 1.0 dropped the SessionDB on `SessionStore._db` for the `persistence` storage
interface. This runs against the installed Hermes's own store, so it is skipped on older
Hermes (no `persistence` package), where the FakeDB tests in test_adapter_sessions cover it.
"""
import pytest

pytest.importorskip("gateway")
pytest.importorskip("persistence.conversation.messages")
pytestmark = pytest.mark.gateway

from gateway.config import GatewayConfig, PlatformConfig  # noqa: E402
from gateway.session import SessionStore  # noqa: E402
from persistence.conversation.messages import NewMessage  # noqa: E402

from hermes_evenhub_bridge.adapter import EvenG2Adapter  # noqa: E402
from hermes_evenhub_bridge.config import BridgeConfig  # noqa: E402


@pytest.fixture
def adapter_and_session(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "home"))
    adapter = EvenG2Adapter(PlatformConfig(extra={}), bridge_cfg=BridgeConfig(token="t"),
                            status_path=tmp_path / "s.json")
    store = SessionStore(tmp_path / "home" / "sessions", GatewayConfig())
    adapter.set_session_store(store)
    entry = store.get_or_create_session(adapter._source_for("dev1"))
    storage = store.persistence
    assert storage is not None
    sid = entry.session_id
    storage.messages.append(sid, NewMessage(role="user", content="weather?"))
    storage.messages.append(sid, NewMessage(role="assistant", content="", tool_calls=(
        {"id": "c1", "type": "function",
         "function": {"name": "web_search", "arguments": '{"query": "rain"}'}},)))
    storage.messages.append(sid, NewMessage(role="tool", content='{"ok": true}',
                                            tool_call_id="c1", tool_name="web_search"))
    storage.messages.append(sid, NewMessage(role="assistant", content="Sunny, 21C."))
    storage.sessions.set_title(sid, "Weather chat")
    yield adapter, sid
    store.close_all_db_handles()


def test_title_and_list_come_from_storage(adapter_and_session):
    adapter, sid = adapter_and_session
    assert adapter._session_title(sid) == "Weather chat"
    items = adapter._session_items()
    assert [(i["id"], i["title"]) for i in items] == [(sid, "Weather chat")]


def test_history_comes_from_storage(adapter_and_session):
    adapter, sid = adapter_and_session
    items, ok = adapter._history_items(sid)
    assert ok
    assert [i["kind"] for i in items] == ["user", "tool", "assistant"]
    assert items[0]["text"] == "weather?"
    assert items[1]["name"] == "web_search" and items[1]["ok"] is True
    assert items[2]["text"] == "Sunny, 21C."
