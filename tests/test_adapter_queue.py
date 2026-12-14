"""Messages sent while a turn runs: `text` with mode "queue" waits for the turn to end,
mode "now" stops it and runs next. The bridge owns the queue so it never depends on the
user's busy_input_mode, and so the app hears exactly when each queued message starts."""
import pytest as _pytest
_pytest.importorskip("gateway")  # gateway-dependent module
pytestmark = _pytest.mark.gateway

import asyncio
import json
from datetime import datetime

import pytest
from gateway.config import PlatformConfig
from gateway.session import SessionEntry

from hermes_evenhub_bridge.adapter import EvenG2Adapter
from hermes_evenhub_bridge.config import BridgeConfig


class FakeWS:
    def __init__(self):
        self.sent = []

    async def send(self, d):
        self.sent.append(json.loads(d))

    def types(self):
        return [m["t"] for m in self.sent]


class FakeStore:
    def __init__(self):
        self.switched = []

    def list_sessions(self, active_minutes=None):
        return [self.get_or_create_session(None)]

    def get_or_create_session(self, source, force_new=False):
        return SessionEntry(session_key="k1", session_id="sess1",
                            created_at=datetime.now(), updated_at=datetime.now(),
                            display_name="One")

    def switch_session(self, key, target):
        self.switched.append(target)
        return self.get_or_create_session(None)

    def reset_session(self, key, display_name=None):
        return self.get_or_create_session(None)


def _adapter(tmp_path):
    a = EvenG2Adapter(PlatformConfig(extra={}),
                      bridge_cfg=BridgeConfig(token="t"),
                      status_path=tmp_path / "s.json")
    a.set_session_store(FakeStore())
    a._idle_poll_seconds = 0.01
    return a


class Turns:
    """Stands in for the gateway: each handled message holds the session guard until
    released (or interrupted through the guard event, as the gateway's monitor does)."""

    def __init__(self, adapter):
        self.a = adapter
        self.key = adapter._session_key_for(adapter._source_for("g2"))
        self.handled = []
        self.interrupted = 0

    async def handle(self, event):
        self.handled.append(event.text)
        guard = asyncio.Event()
        self.a._active_sessions[self.key] = guard

        async def run():
            await guard.wait()          # set by interrupt_session_activity or finish()
            if self.a._active_sessions.get(self.key) is guard:
                self.a._active_sessions.pop(self.key, None)
        asyncio.create_task(run())

    def finish(self):
        guard = self.a._active_sessions.get(self.key)
        if guard is not None:
            guard.set()


async def _until(pred, timeout=2.0):
    for _ in range(int(timeout / 0.01)):
        if pred():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met")


@pytest.mark.asyncio
async def test_queued_message_runs_after_the_turn_then_done(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "first")
    await a.on_text("g2", "second", mode="queue")
    assert turns.handled == ["first"]
    assert {"t": "queue", "items": ["second"]} in ws.sent
    assert a.queued_messages("g2") == ["second"]

    turns.finish()
    await _until(lambda: turns.handled == ["first", "second"])
    i_queue = ws.sent.index({"t": "queue", "items": []})
    i_start = ws.sent.index({"t": "turn.start", "text": "second"})
    assert i_queue < i_start
    assert "turn.done" not in ws.types()       # the queued turn is still running

    turns.finish()
    await _until(lambda: "turn.done" in ws.types())
    assert ws.types().count("turn.done") == 1
    assert a.queued_messages("g2") == []


@pytest.mark.asyncio
async def test_queue_keeps_order(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "first")
    await a.on_text("g2", "two", mode="queue")
    await a.on_text("g2", "three", mode="queue")
    assert a.queued_messages("g2") == ["two", "three"]
    turns.finish()
    await _until(lambda: turns.handled == ["first", "two"])
    turns.finish()
    await _until(lambda: turns.handled == ["first", "two", "three"])
    turns.finish()
    await _until(lambda: "turn.done" in ws.types())


@pytest.mark.asyncio
async def test_send_now_interrupts_and_runs_next(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "first")
    await a.on_text("g2", "later", mode="queue")
    await a.on_text("g2", "urgent", mode="now")
    # Jumps the queue, and the running turn is told to stop (guard event set).
    assert a.queued_messages("g2") == ["urgent", "later"]
    await _until(lambda: turns.handled[:2] == ["first", "urgent"])
    assert {"t": "turn.start", "text": "urgent"} in ws.sent


@pytest.mark.asyncio
async def test_mode_while_idle_starts_at_once_and_says_so(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "hello", mode="queue")
    assert turns.handled == ["hello"]
    assert ws.sent[0] == {"t": "turn.start", "text": "hello"}
    assert a.queued_messages("g2") == []


@pytest.mark.asyncio
async def test_plain_text_while_busy_still_goes_to_hermes(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "first")
    await a.on_text("g2", "plain")
    assert turns.handled == ["first", "plain"]
    assert "queue" not in ws.types()


@pytest.mark.asyncio
async def test_queue_drains_after_a_turn_the_bridge_did_not_start(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    guard = asyncio.Event()
    a._active_sessions[turns.key] = guard      # e.g. a cron wake: no poller exists
    await a.on_text("g2", "queued", mode="queue")
    assert "g2" in a._poller_tasks
    a._active_sessions.pop(turns.key, None)
    await _until(lambda: turns.handled == ["queued"])


@pytest.mark.asyncio
async def test_switching_chats_drops_the_queue_but_reopening_keeps_it(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "first")
    await a.on_text("g2", "queued", mode="queue")
    # A reconnect re-sends the chat that is open: the queue survives.
    await a.on_sessions_switch("g2", "sess1")
    assert a.queued_messages("g2") == ["queued"]
    # Opening another chat: the queued message belonged to the old one.
    await a.on_sessions_switch("g2", "other")
    assert a.queued_messages("g2") == []
    assert ws.sent.count({"t": "queue", "items": []}) == 1
    turns.finish()


# ── ntfy push (adapter mode): a turn that ends with the glasses disconnected ──────────────

class _Pusher:
    enabled = True

    def __init__(self):
        self.replies = []

    async def notify(self, kind="reply", text=""):
        self.replies.append(text if kind == "reply" else kind)
        return True


@pytest.mark.asyncio
async def test_reply_finished_without_glasses_is_pushed(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    a._ntfy = pusher = _Pusher()
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "first")
    await a.send("g2", "All done. Details follow.")
    a._registry.unregister("g2")           # the glasses app closed during the turn
    turns.finish()
    await _until(lambda: pusher.replies)
    assert pusher.replies == ["All done. Details follow."]


@pytest.mark.asyncio
async def test_reply_finished_with_glasses_connected_is_not_pushed(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    a._ntfy = pusher = _Pusher()
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "first")
    await a.send("g2", "All done.")
    turns.finish()
    await _until(lambda: "turn.done" in ws.types())
    assert pusher.replies == []


@pytest.mark.asyncio
async def test_approval_without_glasses_is_pushed_but_not_with_them(tmp_path):
    from types import SimpleNamespace
    a = _adapter(tmp_path)
    a._ntfy = pusher = _Pusher()
    prompt = SimpleNamespace(chat_id="g2", request_id="r1", actions=[], command="ls", description="",
                             session_key="k")
    a._registry.register("g2", FakeWS())
    await a._send_exec_approval_prompt(prompt)
    assert pusher.replies == []              # connected: the glasses get the card
    a._registry.unregister("g2")
    result = await a._send_exec_approval_prompt(prompt)
    assert pusher.replies == ["approval"] and not result.success


@pytest.mark.asyncio
async def test_queue_now_promotes_the_last_queued_message(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "first")
    await a.on_text("g2", "second", mode="queue")
    await a.on_text("g2", "third", mode="queue")
    assert a.queued_messages("g2") == ["second", "third"]
    await a.on_queue_now("g2")
    # The most recently queued message jumps the queue, and the running turn stops.
    assert a.queued_messages("g2") == ["third", "second"]
    assert {"t": "queue", "items": ["third", "second"]} in ws.sent
    await _until(lambda: turns.handled[:2] == ["first", "third"])
    assert {"t": "turn.start", "text": "third"} in ws.sent
    turns.finish()
    await _until(lambda: turns.handled[:3] == ["first", "third", "second"])
    turns.finish()
    await _until(lambda: "turn.done" in ws.types())
    assert a.queued_messages("g2") == []


@pytest.mark.asyncio
async def test_queue_now_with_nothing_queued_is_a_no_op(tmp_path, monkeypatch):
    a = _adapter(tmp_path)
    ws = FakeWS()
    a._registry.register("g2", ws)
    turns = Turns(a)
    monkeypatch.setattr(a, "handle_message", turns.handle)

    await a.on_text("g2", "first")
    await a.on_queue_now("g2")
    assert a.queued_messages("g2") == []
    assert "queue" not in ws.types()
    assert turns.handled == ["first"]
