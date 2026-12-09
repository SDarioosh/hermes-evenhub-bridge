"""Gateway-client mode (gateway_sessions + gateway_link) against the fake gateway in
scripts/fake_gateway.py, through the real ticket subprocess and WebSocket. No Hermes needed."""
import asyncio
import importlib.util
import json
import logging
import sys
from pathlib import Path

import pytest
import pytest_asyncio

from hermes_evenhub_bridge.connections import ConnectionRegistry
from hermes_evenhub_bridge.gateway_sessions import GLASSES_NOTE, READ_ONLY, GatewaySessions

_spec = importlib.util.spec_from_file_location(
    "fake_gateway", Path(__file__).resolve().parent.parent / "scripts" / "fake_gateway.py")
fake_gateway = importlib.util.module_from_spec(_spec)
sys.modules["fake_gateway"] = fake_gateway
_spec.loader.exec_module(fake_gateway)

pytestmark = pytest.mark.asyncio


class FakeWS:
    def __init__(self):
        self.frames: list[dict] = []

    async def send(self, raw):
        self.frames.append(json.loads(raw))


class Rig:
    def __init__(self, gw, sessions, registry):
        self.gw, self.s, self.registry = gw, sessions, registry
        self.ws: dict[str, FakeWS] = {}

    def connect(self, device="g2", *, live=True):
        ws = self.ws[device] = FakeWS()
        self.registry.register(device, ws, {"prompts": True, "live": live})
        return ws

    def frames(self, device="g2", t=None):
        out = self.ws[device].frames
        return [f for f in out if t is None or f["t"] == t]

    def clear(self, device="g2"):
        self.ws[device].frames.clear()

    async def until(self, pred, timeout=5.0):
        end = asyncio.get_running_loop().time() + timeout
        while not pred():
            if asyncio.get_running_loop().time() > end:
                raise AssertionError("timed out; frames: " + json.dumps(
                    {d: w.frames for d, w in self.ws.items()})[:3000])
            await asyncio.sleep(0.02)

    def calls(self, method):
        return [p for m, p in self.gw.calls if m == method]


@pytest_asyncio.fixture
async def rig(tmp_path):
    gw = fake_gateway.FakeGateway()
    # The fake reads FAKE_* knobs from the environment (the simulator sets them): pin them here.
    gw.reply_seconds, gw.step, gw.tool_seconds, gw.prompt_kind, gw.reply_lines = 0.3, 0.05, 0, "", 0
    await gw.start()
    registry = ConnectionRegistry()
    sessions = GatewaySessions(
        registry, list_rows=gw.list_rows, read_history=gw.history,
        transcribe=lambda pcm: "hello", load_projects=lambda: [],
        state_path=tmp_path / "state.json", hermes_bin=fake_gateway.tickets_bin(gw, str(tmp_path)),
        version="test")
    sessions.link._backoff = (0.05,)
    sessions.start()
    assert await sessions.link.wait_up(15)
    r = Rig(gw, sessions, registry)
    r.connect()
    yield r
    await sessions.stop()
    for s in gw.sessions.values():
        if s.task:
            s.task.cancel()
    await gw.stop()


async def new_chat(rig, device="g2"):
    await rig.s.on_sessions_new(device)
    return rig.frames(device, "active")[-1]["id"]


async def test_new_chat_is_a_desktop_session(rig):
    sid = await new_chat(rig)
    create = rig.calls("session.create")[-1]
    assert create["source"] == "gui"
    assert create["client"] == {"name": "even-g2", "kind": "mobile", "version": "test"}
    assert [f["t"] for f in rig.frames()][-3:] == ["active", "sessions", "history"]
    assert rig.frames(t="history")[-1] == {"t": "history", "id": sid, "items": [], "ok": True}
    assert json.loads(rig.s._state_path.read_text())["devices"] == {"g2": sid}


async def test_turn_streams_and_ends_once(rig):
    await new_chat(rig)
    rig.clear()
    await rig.s.on_text("g2", "status?", mode="queue")
    await rig.until(lambda: rig.frames(t="turn.done"))
    types = [f["t"] for f in rig.frames()]
    assert types[0] == "turn.start" and rig.frames(t="turn.start")[0]["text"] == "status?"
    text = "".join(f["text"] for f in rig.frames(t="assistant.delta"))
    assert text == "[claude-sonnet-4-5] You said: status?"
    assert types.count("turn.done") == 1
    submit = rig.calls("prompt.submit")[-1]
    assert submit["text"] == "status?" and submit["api_text"] == GLASSES_NOTE + "status?"


async def test_plain_send_while_idle_is_not_announced(rig):
    """The app shows a plain send itself: no turn.start for it (it would show twice)."""
    await new_chat(rig)
    rig.clear()
    await rig.s.on_text("g2", "hi")
    await rig.until(lambda: rig.frames(t="turn.done"))
    assert not rig.frames(t="turn.start")


async def test_queue_runs_after_the_turn(rig):
    await new_chat(rig)
    rig.gw.reply_seconds = 0.6
    await rig.s.on_text("g2", "first", mode="queue")
    await rig.until(lambda: rig.frames(t="assistant.delta"))
    await rig.s.on_text("g2", "second", mode="queue")
    assert rig.frames(t="queue")[-1]["items"] == ["second"]
    assert rig.s.queued_messages("g2") == ["second"] and rig.s._is_busy("g2")
    await rig.until(lambda: rig.frames(t="turn.done"))
    starts = [f["text"] for f in rig.frames(t="turn.start")]
    assert starts == ["first", "second"]
    assert len(rig.frames(t="turn.done")) == 1
    assert rig.frames(t="queue")[-1]["items"] == []


async def test_send_now_supersedes_desktops_queue(rig):
    sid = await new_chat(rig)
    rig.gw.reply_seconds = 1.0
    await rig.s.on_text("g2", "long job", mode="queue")
    await rig.until(lambda: rig.frames(t="assistant.delta"))
    await rig.gw.dispatch(None, "fake.desktop", {"session_id": sid, "text": "from desktop"})
    await rig.s.on_text("g2", "urgent", mode="now")
    assert rig.calls("session.redirect")[-1]["text"] == "urgent"
    assert rig.frames(t="turn.start")[-1]["text"] == "urgent"
    await rig.until(lambda: any(m["content"] == "[claude-sonnet-4-5] You said: urgent"
                                for m in rig.gw.sessions[sid].messages))
    await rig.until(lambda: any(m["content"] == "from desktop" for m in rig.gw.sessions[sid].messages))
    users = [m["content"] for m in rig.gw.sessions[sid].messages if m["role"] == "user"]
    assert users.index("urgent") < users.index("from desktop")


async def test_send_now_with_nothing_running_runs_next(rig):
    """No live turn to take it (the redirect is refused): it runs next, ahead of this
    device's own queue."""
    sid = await new_chat(rig)
    rig.gw.reply_seconds = 0.6
    await rig.s.on_text("g2", "first", mode="queue")
    await rig.until(lambda: rig.frames(t="assistant.delta"))
    await rig.s.on_text("g2", "a", mode="queue")
    await rig.s.on_text("g2", "b", mode="queue")
    rig.gw.sessions[sid].running_aid, running = None, rig.gw.sessions[sid].running_aid
    await rig.s.on_text("g2", "now!", mode="now")  # the fake refuses the redirect now
    rig.gw.sessions[sid].running_aid = running
    await rig.until(lambda: len(rig.frames(t="turn.done")) == 1, timeout=10)
    users = [m["content"] for m in rig.gw.sessions[sid].messages if m["role"] == "user"]
    assert users == ["first", "now!", "a", "b"]
    assert [f["text"] for f in rig.frames(t="turn.start")] == ["first", "now!", "a", "b"]


async def test_stop_interrupts_and_drops_the_queue(rig):
    sid = await new_chat(rig)
    rig.gw.reply_seconds = 2.0
    await rig.s.on_text("g2", "long", mode="queue")
    await rig.until(lambda: rig.frames(t="assistant.delta"))
    await rig.s.on_text("g2", "later", mode="queue")
    await rig.s.on_stop("g2")
    interrupt = rig.calls("session.interrupt")[-1]
    assert interrupt["hold_queue"] is True
    assert rig.calls("prompt.cancel")
    await rig.until(lambda: rig.frames(t="turn.done"))
    assert not [r for r in rig.gw.sessions[sid].pending if r["text"] == "later"]
    assert rig.frames(t="queue")[-1]["items"] == []


async def test_old_glasses_chat_is_read_only(rig):
    await rig.s.on_sessions_list("g2")
    items = {i["id"]: i for i in rig.frames(t="sessions")[-1]["items"]}
    assert items["g2old"].get("readonly") is True and "readonly" not in items["s1"]
    rig.clear()
    await rig.s.on_sessions_switch("g2", "g2old")
    assert [f["t"] for f in rig.frames()] == ["active", "history"]
    assert rig.frames(t="history")[0]["items"][0] == {"kind": "user", "text": "What's the weather?"}
    assert not [p for p in rig.calls("session.resume") if p["session_id"] == "g2old"]
    await rig.s.on_text("g2", "more", mode="queue")
    assert rig.frames(t="error")[-1]["msg"] == READ_ONLY
    assert not rig.calls("prompt.submit")


async def test_switch_attaches_and_replays_history(rig):
    await rig.s.on_sessions_switch("g2", "s1")
    assert rig.calls("session.resume")[-1] == {"session_id": "s1", "omit_messages": True}
    assert rig.frames(t="history")[-1]["items"][-1]["text"].startswith("Yes.")
    await rig.s.on_sessions_switch("g2", "s2")
    assert rig.calls("session.detach")[-1]["session_id"] == "s1"


async def test_approval_card_round_trip(rig):
    rig.gw.prompt_kind = "approval"
    await new_chat(rig)
    await rig.s.on_text("g2", "deploy", mode="queue")
    await rig.until(lambda: rig.frames(t="prompt"))
    card = rig.frames(t="prompt")[0]
    assert card["kind"] == "approval" and [c["id"] for c in card["choices"]] == ["once", "session", "always", "deny"]
    assert rig.s.pending_prompts("g2")[0]["id"] == card["id"]
    await rig.s.on_prompt_reply("g2", card["id"], choice="once")
    assert rig.calls("approval.respond")[-1]["choice"] == "once"
    await rig.until(lambda: rig.frames(t="turn.done"))
    assert any(f["id"] == card["id"] for f in rig.frames(t="prompt.done"))
    text = "".join(f["text"] for f in rig.frames(t="assistant.delta"))
    assert text.startswith("You answered: once.")


async def test_spoken_answer_to_a_question(rig):
    rig.gw.prompt_kind = "clarify"
    await new_chat(rig)
    await rig.s.on_text("g2", "deploy", mode="queue")
    await rig.until(lambda: rig.frames(t="prompt"))
    await rig.s.on_text("g2", "2", mode="queue")  # option 2, spoken
    assert rig.calls("clarify.respond")[-1]["answer"] == "Production"
    await rig.until(lambda: rig.frames(t="turn.done"))
    assert "You answered: Production." in "".join(f["text"] for f in rig.frames(t="assistant.delta"))


async def test_desktop_turn_is_live_on_the_glasses(rig):
    sid = await new_chat(rig)
    plain = rig.connect("old", live=False)
    rig.s._session_by_chat["old"] = sid
    rig.clear()
    await rig.gw.dispatch(None, "fake.desktop", {"session_id": sid, "text": "typed on desktop"})
    await rig.until(lambda: rig.frames(t="turn.done"))
    start = rig.frames(t="turn.start")[0]
    assert start == {"t": "turn.start", "text": "typed on desktop", "from": "desktop"}
    assert "".join(f["text"] for f in rig.frames(t="assistant.delta")).endswith("typed on desktop")
    # An app without caps.live gets no stream, only the chat reloaded once the turn is over.
    assert not [f for f in plain.frames if f["t"] in ("turn.start", "assistant.delta")]
    await rig.until(lambda: [f for f in plain.frames if f["t"] == "history"])


async def test_model_picker(rig):
    sid = await new_chat(rig)
    await rig.s.on_models_list("g2")
    models = rig.frames(t="models")[-1]
    assert models["current"] == {"model": "claude-sonnet-4-5", "provider": "anthropic"}
    assert models["providers"][0]["slug"] == "anthropic"
    rig.gw.sessions[sid].revision = 7  # another viewer edited the chat: the retry adopts it
    await rig.s.on_model_set("g2", "gemini", "gemini-3-pro")
    assert rig.frames(t="model")[-1]["ok"] is True
    assert rig.gw.sessions[sid].model == ("gemini-3-pro", "gemini")
    # The next new chat starts on the glasses' pick.
    await new_chat(rig)
    assert rig.calls("session.create")[-1]["model"] == "gemini-3-pro"


async def test_gateway_restart_reattaches(rig):
    sid = await new_chat(rig)
    rig.clear()
    await rig.gw.drop_all()
    await rig.until(lambda: rig.frames(t="history"), timeout=10)
    assert rig.calls("session.resume")[-1]["session_id"] == sid
    await rig.s.on_text("g2", "still there?", mode="queue")
    await rig.until(lambda: rig.frames(t="turn.done"))


async def test_tickets_never_logged(rig, caplog):
    caplog.set_level(logging.DEBUG)
    await rig.gw.drop_all()
    await rig.until(lambda: rig.s.link.up and len(rig.gw.used_tickets) >= 2, timeout=10)
    for ticket in rig.gw.used_tickets:
        assert ticket not in caplog.text


async def test_hello_caps(rig):
    assert rig.s.caps_extra == {"gateway": True, "live": True}


@pytest.mark.gateway
async def test_requests_match_the_gateway_contracts(rig):
    """Every request the bridge sends is valid under Hermes's own wire contracts
    (tui_gateway/contracts): a renamed or unknown field would be refused as invalid_params."""
    import tui_gateway.contracts  # noqa: F401  (registers every contract)
    from tui_gateway.contracts.registry import CANONICAL_METHODS, METHODS, canonical_param_problems

    rig.gw.prompt_kind = "clarify"
    sid = await new_chat(rig)
    await rig.s.on_text("g2", "deploy", mode="queue")
    await rig.until(lambda: rig.frames(t="prompt"))
    await rig.s.on_prompt_reply("g2", rig.frames(t="prompt")[0]["id"], choice="1")
    await rig.until(lambda: rig.frames(t="turn.done"))
    rig.gw.prompt_kind = "approval"
    await rig.s.on_text("g2", "again", mode="queue")
    await rig.until(lambda: len(rig.frames(t="prompt")) == 2)
    await rig.s.on_prompt_reply("g2", rig.frames(t="prompt")[1]["id"], choice="deny")
    rig.gw.prompt_kind = ""
    rig.gw.reply_seconds = 1.0
    await rig.s.on_text("g2", "q", mode="queue")
    await rig.s.on_text("g2", "now", mode="now")
    await rig.s.on_stop("g2")
    await rig.s.on_models_list("g2")
    await rig.s.on_model_set("g2", "gemini", "gemini-3-pro")
    await rig.s.on_sessions_switch("g2", "s1")
    await rig.s.on_sessions_switch("g2", sid)
    checked = set()
    for method, params in rig.gw.calls:
        if method.startswith("fake.") or method == "gateway.ping":
            continue
        contract = CANONICAL_METHODS.get(method) or METHODS.get(method)
        assert contract is not None, f"{method} is not a gateway method"
        assert canonical_param_problems(contract, params) == [], (method, params)
        checked.add(method)
    assert {"session.create", "prompt.submit", "session.resume", "session.detach",
            "clarify.respond", "approval.respond", "model.options", "session.mutate",
            "runtime.describe", "client.capabilities", "session.redirect",
            "session.interrupt"} <= checked


async def test_model_pick_without_an_open_chat_is_for_new_chats(rig):
    await rig.s.on_sessions_switch("g2", "g2old")  # read-only: not attached
    await rig.s.on_model_set("g2", "gemini", "gemini-3-flash")
    assert rig.frames(t="model")[-1] == {"t": "model", "ok": True, "text": "New chats use gemini-3-flash."}
    await rig.s.on_models_list("g2")
    assert rig.frames(t="models")[-1]["current"] == {"model": "gemini-3-flash", "provider": "gemini"}
    await new_chat(rig)
    assert rig.calls("session.create")[-1]["model"] == "gemini-3-flash"


def test_final_reply_is_shown_once():
    from hermes_evenhub_bridge.gateway_sessions import Chat
    remainder = GatewaySessions._final_remainder
    chat = Chat("s")
    chat.streamed["a"] = "Hel"
    assert remainder(chat, "a", {"text": "Hello"}) == "lo"
    chat.streamed["a"] = "1\n2\n3\n\nDONE"  # a redirect's answer streamed after the old text
    assert remainder(chat, "a", {"text": "DONE"}) == ""
    chat.streamed["a"] = ""
    assert remainder(chat, "a", {"text": "Not streamed"}) == "Not streamed"
    chat.streamed["a"] = "partial"
    assert remainder(chat, "a", {"text": "other", "outcome": "interrupted"}) == ""
