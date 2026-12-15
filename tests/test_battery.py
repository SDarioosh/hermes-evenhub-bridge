"""Fewer wake-ups for the phone: quiet heartbeats, grouped reply text, push checks that find
a socket that died quietly."""
import asyncio
import json

import pytest
import websockets

from hermes_evenhub_bridge import connections as C
from hermes_evenhub_bridge import server as S
from hermes_evenhub_bridge.config import BridgeConfig
from hermes_evenhub_bridge.connections import ConnectionRegistry
from hermes_evenhub_bridge.server import BridgeServer


class FakeWS:
    """A socket with no ping (like the test doubles elsewhere): always counts as alive."""

    def __init__(self):
        self.sent = []
        self.closed = False

    async def send(self, data):
        self.sent.append(json.loads(data))

    async def close(self, *a, **k):
        self.closed = True


class PingWS(FakeWS):
    def __init__(self, answers: bool):
        super().__init__()
        self.answers = answers
        self.pings = 0

    async def ping(self):
        self.pings += 1
        fut = asyncio.get_running_loop().create_future()
        if self.answers:
            fut.set_result(0.001)
        return fut


class Adapter:
    def refresh_status(self): pass
    async def on_sessions_list(self, chat_id): pass


async def _serve(reg=None):
    reg = reg or ConnectionRegistry()
    srv = BridgeServer(BridgeConfig(ws_host="127.0.0.1", ws_port=0, token="secret"), reg, Adapter())
    port = await srv.start()
    return srv, reg, port


async def _hello(port, caps=None):
    ws = await websockets.connect(f"ws://127.0.0.1:{port}", ping_interval=None)
    hello = {"t": "hello", "token": "secret", "device": "g2"}
    if caps is not None:
        hello["caps"] = caps
    await ws.send(json.dumps(hello))
    return ws, json.loads(await asyncio.wait_for(ws.recv(), 2))


# ── heartbeat ────────────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_older_app_keeps_the_20_second_heartbeat():
    srv, reg, port = await _serve()
    try:
        ws, ok = await _hello(port)
        assert ok["t"] == "hello.ok" and ok["heartbeat"] == int(S.HEARTBEAT_SECONDS) == 20
        await ws.close()
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_app_with_heartbeat_cap_gets_the_quiet_interval():
    srv, reg, port = await _serve()
    try:
        ws, ok = await _hello(port, caps={"heartbeat": True})
        assert ok["heartbeat"] == int(S.QUIET_HEARTBEAT_SECONDS) == 240
        await ws.close()
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_quiet_socket_carries_nothing_between_heartbeats(monkeypatch):
    """No library ping on its own schedule: an idle socket is silent until the heartbeat."""
    monkeypatch.setattr(S, "QUIET_HEARTBEAT_SECONDS", 0.4)
    srv, reg, port = await _serve()
    try:
        ws, _ = await _hello(port, caps={"heartbeat": True})
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ws.recv(), 0.3)
        assert json.loads(await asyncio.wait_for(ws.recv(), 1)) == {"t": "ping"}
        await ws.close()
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_heartbeat_closes_a_socket_that_never_answers_its_ping(monkeypatch):
    monkeypatch.setattr(S, "PONG_TIMEOUT_SECONDS", 0.05)
    ws = PingWS(answers=False)
    await asyncio.wait_for(BridgeServer._heartbeat(ws, 0.01), 1)
    assert ws.sent == [{"t": "ping"}] and ws.pings == 1 and ws.closed


@pytest.mark.asyncio
async def test_heartbeat_keeps_a_socket_that_answers():
    ws = PingWS(answers=True)
    task = asyncio.create_task(BridgeServer._heartbeat(ws, 0.01))
    await asyncio.sleep(0.1)
    task.cancel()
    assert ws.pings >= 3 and not ws.closed
    assert ws.sent.count({"t": "ping"}) in (ws.pings, ws.pings + 1)


# ── grouped reply text ───────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_reply_pieces_go_out_as_one_frame(monkeypatch):
    monkeypatch.setattr(C, "DELTA_GROUP_SECONDS", 0.05)
    reg, ws = ConnectionRegistry(), FakeWS()
    reg.register("g2", ws)
    for piece in ["Hel", "lo", ", ", "world"]:
        await reg.send_delta("g2", piece)
    assert ws.sent == []
    await asyncio.sleep(0.15)
    assert ws.sent == [{"t": "assistant.delta", "text": "Hello, world"}]


@pytest.mark.asyncio
async def test_other_frames_send_waiting_text_first(monkeypatch):
    monkeypatch.setattr(C, "DELTA_GROUP_SECONDS", 10)
    reg, ws = ConnectionRegistry(), FakeWS()
    reg.register("g2", ws)
    await reg.send_delta("g2", "All ")
    await reg.send_delta("g2", "done.")
    await reg.send_frame("g2", json.dumps({"t": "turn.done"}))
    assert ws.sent == [{"t": "assistant.delta", "text": "All done."}, {"t": "turn.done"}]
    await asyncio.sleep(0)
    assert not reg._flushers  # the timer went with the flush


@pytest.mark.asyncio
async def test_grouping_off_sends_each_piece(monkeypatch):
    monkeypatch.setattr(C, "DELTA_GROUP_SECONDS", 0)
    reg, ws = ConnectionRegistry(), FakeWS()
    reg.register("g2", ws)
    await reg.send_delta("g2", "a")
    await reg.send_delta("g2", "b")
    assert ws.sent == [{"t": "assistant.delta", "text": "a"}, {"t": "assistant.delta", "text": "b"}]


@pytest.mark.asyncio
async def test_unregister_drops_waiting_text(monkeypatch):
    monkeypatch.setattr(C, "DELTA_GROUP_SECONDS", 0.05)
    reg, ws = ConnectionRegistry(), FakeWS()
    reg.register("g2", ws)
    await reg.send_delta("g2", "lost")
    reg.unregister("g2")
    await asyncio.sleep(0.15)
    assert ws.sent == [] and not reg._flushers and not reg._pending


@pytest.mark.asyncio
async def test_delta_to_an_unknown_device_is_dropped():
    reg = ConnectionRegistry()
    await reg.send_delta("nobody", "x")
    assert not reg._pending


# ── is the socket still there? ───────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_is_alive():
    reg = ConnectionRegistry()
    assert await reg.is_alive("g2") is False
    reg.register("g2", FakeWS())
    assert await reg.is_alive("g2") is True          # no ping to try: trust the registry
    good = PingWS(answers=True)
    reg.register("g2", good)
    assert await reg.is_alive("g2") is True and good.pings == 1


@pytest.mark.asyncio
async def test_is_alive_forgets_a_socket_that_died_quietly():
    reg, dead = ConnectionRegistry(), PingWS(answers=False)
    reg.register("g2", dead)
    assert await reg.is_alive("g2", timeout=0.05) is False
    assert dead.closed and not reg.is_connected("g2")


@pytest.mark.asyncio
async def test_push_is_sent_when_the_registered_socket_is_dead(monkeypatch):
    """Gateway mode: a reply that ends while the glasses' socket is quietly dead still reaches
    the phone (it used to be skipped because the socket was still registered)."""
    from hermes_evenhub_bridge.gateway_sessions import GatewaySessions
    pushed = []

    async def notify(kind, text=""):
        pushed.append((kind, text))

    reg = ConnectionRegistry()
    s = GatewaySessions.__new__(GatewaySessions)
    s._registry, s._notify, s._notify_tasks = reg, notify, set()
    s._session_by_chat = {"g2": "sid"}
    dead = PingWS(answers=False)
    reg.register("g2", dead)
    monkeypatch.setattr(C, "ALIVE_TIMEOUT_SECONDS", 0.05)
    s._push("sid", "reply", {"text": "done"})
    await asyncio.sleep(0.3)
    assert pushed == [("reply", "done")]


@pytest.mark.asyncio
async def test_push_is_skipped_when_the_glasses_answer():
    from hermes_evenhub_bridge.gateway_sessions import GatewaySessions
    pushed = []

    async def notify(kind, text=""):
        pushed.append((kind, text))

    reg = ConnectionRegistry()
    s = GatewaySessions.__new__(GatewaySessions)
    s._registry, s._notify, s._notify_tasks = reg, notify, set()
    s._session_by_chat = {"g2": "sid"}
    reg.register("g2", PingWS(answers=True))
    s._push("sid", "reply", {"text": "done"})
    await asyncio.sleep(0.05)
    assert pushed == []
