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

from hermes_evenhub_bridge import projects as PR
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

    def connect(self, device="g2", *, live=True, background=True):
        ws = self.ws[device] = FakeWS()
        self.registry.register(device, ws, {"prompts": True, "live": live, "background": background})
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
    gw.bg_seconds = 0
    await gw.start()
    registry = ConnectionRegistry()
    homes: dict = {}  # profile home (None: the gateway's own) -> its projects
    sessions = GatewaySessions(
        registry, list_rows=gw.list_rows, read_history=gw.history,
        transcribe=lambda pcm: "hello", load_projects=lambda home=None: homes.get(home, []),
        state_path=tmp_path / "state.json", hermes_bin=fake_gateway.tickets_bin(gw, str(tmp_path)),
        version="test")
    sessions.link._backoff = (0.05,)
    sessions.start()
    assert await sessions.link.wait_up(15)
    r = Rig(gw, sessions, registry)
    r.homes = homes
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


async def test_model_pick_is_for_new_chats_only(rig):
    sid = await new_chat(rig)
    await rig.s.on_models_list("g2")
    models = rig.frames(t="models")[-1]
    assert models["current"] == {"model": "claude-sonnet-4-5", "provider": "anthropic"}
    assert models["providers"][0]["slug"] == "anthropic"
    await rig.s.on_model_set("g2", "gemini", "gemini-3-pro")
    assert rig.frames(t="model")[-1] == {"t": "model", "ok": True, "text": "New chats use gemini-3-pro."}
    # The open chat keeps its model; nothing was changed on it.
    assert rig.gw.sessions[sid].model == ("claude-sonnet-4-5", "anthropic")
    assert not rig.calls("session.mutate")
    # The picker shows what a new chat will use, even with a chat open.
    await rig.s.on_models_list("g2")
    shown = rig.frames(t="models")[-1]
    assert shown["current"] == {"model": "gemini-3-pro", "provider": "gemini"}
    assert [r["slug"] for r in shown["providers"] if r["current"]] == ["gemini"]
    new = await new_chat(rig)
    assert rig.calls("session.create")[-1]["model"] == "gemini-3-pro"
    assert rig.gw.sessions[new].model == ("gemini-3-pro", "gemini")
    # A second pick moves on without touching either chat.
    await rig.s.on_model_set("g2", "anthropic", "claude-haiku-4-5")
    assert rig.gw.sessions[sid].model == ("claude-sonnet-4-5", "anthropic")
    assert rig.gw.sessions[new].model == ("gemini-3-pro", "gemini")
    await new_chat(rig)
    assert rig.calls("session.create")[-1]["model"] == "claude-haiku-4-5"


async def test_model_pick_is_per_profile(rig):
    await rig.s.on_model_set("g2", "gemini", "gemini-3-pro")
    await rig.s.on_profile_set("g2", "coding", new_chat=False)
    await rig.s.on_model_set("g2", "anthropic", "claude-opus-4-5")
    await new_chat(rig)
    assert rig.calls("session.create")[-1]["model"] == "claude-opus-4-5"
    assert rig.calls("session.create")[-1]["profile"] == "coding"
    await rig.s.on_profile_set("g2", "default", new_chat=False)
    await new_chat(rig)
    assert rig.calls("session.create")[-1]["model"] == "gemini-3-pro"
    assert "profile" not in rig.calls("session.create")[-1]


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
    assert rig.s.caps_extra == {"gateway": True, "live": True, "profiles": True, "background": True}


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
            "clarify.respond", "approval.respond", "model.options",
            "runtime.describe", "client.capabilities", "session.redirect",
            "session.interrupt", "subagent.list", "process.list"} <= checked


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


# ── profiles: the glasses reach any agent Desktop can ──────────────────────────────────────────

def said(rig, device="g2"):
    return "".join(f["text"] for f in rig.frames(device, "assistant.delta"))


async def test_profile_command_lists_the_agents(rig):
    await rig.s.on_text("g2", "/profile")
    assert said(rig) == "Profiles: default (current), coding. Say /profile and a name to switch."
    assert rig.frames(t="turn.done") and not rig.calls("prompt.submit")


async def test_profile_switch_starts_a_chat_in_that_agent(rig):
    await rig.s.on_text("g2", "/profile Coding", mode="queue")
    create = rig.calls("session.create")[-1]
    assert create["profile"] == "coding"
    sid = rig.frames(t="active")[-1]["id"]
    assert rig.gw.sessions[sid].profile == "coding"
    assert said(rig) == "Now on profile coding. New chat started."
    assert rig.frames(t="turn.start")[0]["text"] == "/profile Coding"
    assert json.loads(rig.s._state_path.read_text())["profiles"] == {
        "devices": {"g2": "coding"}, "sessions": {sid: "coding"}}
    # The chat list is that agent's, read through the gateway.
    await rig.s.on_sessions_list("g2")
    ids = {i["id"] for i in rig.frames(t="sessions")[-1]["items"]}
    assert "c1" in ids and "s1" not in ids
    assert rig.calls("session.list")[-1]["profile"] == "coding"


async def test_turns_in_another_profile_carry_the_profile(rig):
    await rig.s.on_text("g2", "/profile coding")
    sid = rig.frames(t="active")[-1]["id"]
    rig.clear()
    await rig.s.on_text("g2", "rename it", mode="queue")
    await rig.until(lambda: rig.frames(t="turn.done"))
    assert rig.calls("prompt.submit")[-1]["profile"] == "coding"
    assert "You said: rename it" in said(rig)
    await rig.s.on_stop("g2")
    assert all(p.get("profile") == "coding" for m, p in rig.gw.calls
               if m in ("prompt.submit",) and p.get("session_id") == sid)


async def test_switching_into_and_reading_another_profiles_chat(rig):
    await rig.s.on_text("g2", "/profile coding")
    rig.clear()
    await rig.s.on_sessions_switch("g2", "c1")
    assert rig.frames(t="active")[-1]["id"] == "c1"
    history = rig.frames(t="history")[-1]
    assert history["ok"] and [i["text"] for i in history["items"]] == [
        "Rename parse() to parse_text().", "Done, 4 call sites updated."]
    assert rig.calls("session.resume")[-1]["profile"] == "coding"
    await rig.s.on_text("g2", "thanks")
    await rig.until(lambda: rig.frames(t="turn.done"))
    assert rig.calls("prompt.submit")[-1]["profile"] == "coding"


async def test_default_chats_never_send_a_profile(rig):
    await rig.s.on_text("g2", "/profile coding")
    await rig.s.on_text("g2", "/profile default")
    sid = rig.frames(t="active")[-1]["id"]
    assert rig.gw.sessions[sid].profile is None
    await rig.s.on_text("g2", "hello")
    await rig.until(lambda: rig.frames(t="turn.done"))
    assert "profile" not in rig.calls("session.create")[-1]
    assert "profile" not in rig.calls("prompt.submit")[-1]
    assert "profiles" not in json.loads(rig.s._state_path.read_text()) or \
        json.loads(rig.s._state_path.read_text())["profiles"]["devices"] == {}


async def test_another_profiles_own_projects_are_listed(rig, tmp_path):
    """Each profile has its own projects.db: a project made in coding is not in the default's."""
    folder = tmp_path / "parser"
    folder.mkdir()
    coding_home = "/fake/profiles/coding"
    rig.homes[None] = [PR.ProjectInfo("p_default", "Default one", None, ())]
    rig.homes[coding_home] = [PR.ProjectInfo("p_parser", "Parser", str(folder), (str(folder),))]
    rig.gw.sessions["c1"].project_id, rig.gw.sessions["c1"].cwd = "p_parser", str(folder)
    await rig.s.on_text("g2", "/profile coding")
    await rig.s.on_sessions_list("g2")
    frame = rig.frames("g2", "sessions")[-1]
    assert frame["projects"] == [{"id": "p_parser", "name": "Parser", "count": 1}]
    assert {i["id"]: i.get("project") for i in frame["items"] if i["id"].startswith("c")} == {
        "c1": "p_parser", "c2": None}
    # a new chat in that project starts in its folder, in the coding profile
    await rig.s.on_sessions_new("g2", project="p_parser")
    create = rig.calls("session.create")[-1]
    assert (create["profile"], create["cwd"], create["project_id"]) == ("coding", str(folder), "p_parser")
    # back on the default profile the default's projects are shown, not coding's
    await rig.s.on_text("g2", "/profile default")
    await rig.s.on_sessions_list("g2")
    assert [p["id"] for p in rig.frames("g2", "sessions")[-1]["projects"]] == ["p_default"]


async def test_unknown_profile_changes_nothing(rig):
    sid = await new_chat(rig)
    rig.clear()
    await rig.s.on_text("g2", "/profile nope")
    assert said(rig).startswith("No profile named nope.")
    assert rig.s._session_by_chat["g2"] == sid and not rig.s._device_profile


async def test_profile_state_survives_a_restart(rig, tmp_path):
    await rig.s.on_text("g2", "/profile coding")
    sid = rig.frames(t="active")[-1]["id"]
    again = GatewaySessions(
        rig.registry, list_rows=rig.gw.list_rows, read_history=rig.gw.history,
        load_projects=lambda home=None: [], state_path=rig.s._state_path,
        hermes_bin=fake_gateway.tickets_bin(rig.gw, str(tmp_path)), version="test")
    assert again._device_profile == {"g2": "coding"} and again._profile_of == {sid: "coding"}


@pytest.mark.gateway
async def test_profile_requests_match_the_gateway_contracts(rig):
    """The ``profile`` key rides on exactly the methods whose contracts take it."""
    import tui_gateway.contracts  # noqa: F401  (registers every contract)
    # gateway/session_controls.py `_PROFILE_IMPLICIT`: verbs whose closed param sets never carried
    # a `profile` key; the gateway routes on it, then strips it before validating.
    PROFILE_IMPLICIT = {"session.create", "session.list", "session.info", "session.resume",
                        "session.detach", "prompt.submit", "prompt.receipt", "prompt.cancel",
                        "session.interrupt", "session.mutate", "approval.respond",
                        "clarify.respond"}
    from tui_gateway.contracts.registry import CANONICAL_METHODS, METHODS, canonical_param_problems

    await rig.s.on_text("g2", "/profile coding")
    await rig.s.on_sessions_list("g2")
    await rig.s.on_sessions_switch("g2", "c1")
    rig.gw.reply_seconds = 1.0
    await rig.s.on_text("g2", "q", mode="queue")
    await rig.s.on_text("g2", "now", mode="now")
    await rig.s.on_stop("g2")
    await rig.s.on_models_list("g2")
    seen = set()
    for method, params in rig.gw.calls:
        if method.startswith("fake.") or method == "gateway.ping" or "profile" not in params:
            continue
        contract = CANONICAL_METHODS.get(method) or METHODS.get(method)
        assert contract is not None, method
        if method in PROFILE_IMPLICIT:
            # The gateway routes on ``profile`` and strips it before these strict verbs validate.
            params = {k: v for k, v in params.items() if k != "profile"}
        assert canonical_param_problems(contract, params) == [], (method, params)
        seen.add(method)
    assert {"session.create", "session.list", "session.resume", "prompt.submit",
            "session.interrupt", "session.transcript"} <= seen


def test_profile_command_phrasings():
    from hermes_evenhub_bridge.gateway_sessions import parse_profile_command as parse
    assert parse("/profile") == "" and parse("Profiles.") == ""
    assert parse("/profile coding") == "coding" and parse("  /Profile  Coding ") == "Coding"
    assert parse("use profile coding") == "coding" and parse("Switch to profile coding.") == "coding"
    assert parse("switch to coding profile") == "coding" and parse("go to default profile") == "default"
    for other in ("what is my profile picture", "profile the parser", "update the profile page",
                  "switch to the profile page", "/model", "", "x" * 200):
        assert parse(other) is None, other


async def test_profile_switch_without_a_chat_lists_that_agents_chats(rig):
    before = await new_chat(rig)
    rig.clear()
    creates = len(rig.calls("session.create"))
    await rig.s.on_profile_set("g2", "coding", new_chat=False)
    # No chat was started or opened, and the device stayed in the chat it had.
    assert len(rig.calls("session.create")) == creates
    assert not rig.frames(t="active") and not rig.frames(t="history")
    assert rig.s._session_by_chat["g2"] == before
    assert rig.frames(t="profile")[-1] == {
        "t": "profile", "ok": True, "text": "Now on profile coding.", "current": "coding"}
    assert [f["t"] for f in rig.frames()][-2:] == ["sessions", "profile"]
    # The list is that agent's: the chat open on Desktop (live feed only) and the closed one.
    ids = {i["id"] for i in rig.frames(t="sessions")[-1]["items"]}
    assert ids == {"c1", "c2"}
    assert json.loads(rig.s._state_path.read_text())["profiles"]["devices"] == {"g2": "coding"}
    # A new chat from that list starts in the profile.
    await rig.s.on_sessions_new("g2")
    assert rig.calls("session.create")[-1]["profile"] == "coding"
    # An unknown profile still changes nothing.
    rig.clear()
    await rig.s.on_profile_set("g2", "nope", new_chat=False)
    assert rig.frames(t="profile")[-1]["ok"] is False and not rig.frames(t="sessions")
    assert rig.s._device_profile == {"g2": "coding"}


async def test_another_profiles_list_includes_chats_that_are_open(rig):
    """The stored feed omits a chat some client has open; the list must still show it."""
    await rig.s.on_profile_set("g2", "coding", new_chat=False)
    scopes = {p["scope"] for p in rig.calls("session.list") if p.get("profile") == "coding"}
    assert scopes == {"live", "stored"}
    items = rig.frames(t="sessions")[-1]["items"]
    assert {i["id"] for i in items} == {"c1", "c2"}
    assert [i["id"] for i in items].count("c1") == 1


async def test_profile_picker_frames(rig):
    await rig.s.on_profiles_list("g2")
    assert rig.frames(t="profiles")[-1] == {"t": "profiles", "current": "default", "items": [
        {"name": "default", "current": True}, {"name": "coding", "current": False}]}
    rig.clear()
    await rig.s.on_profile_set("g2", "coding")
    types = [f["t"] for f in rig.frames()]
    assert types[-1] == "profile" and "active" in types and "history" in types
    assert rig.frames(t="profile")[-1] == {
        "t": "profile", "ok": True, "text": "Now on profile coding. New chat started.",
        "current": "coding"}
    await rig.s.on_profiles_list("g2")
    assert rig.frames(t="profiles")[-1]["current"] == "coding"
    await rig.s.on_profile_set("g2", "nope")
    assert rig.frames(t="profile")[-1]["ok"] is False
    assert rig.frames(t="profile")[-1]["current"] == "coding"


# ── ntfy push: a finished reply with no glasses connected ────────────────────────────────

async def test_reply_while_connected_sends_no_push(rig):
    pushed = []

    async def notify(kind, text=""):
        pushed.append((kind, text))

    rig.s._notify = notify
    await new_chat(rig)
    await rig.s.on_text("g2", "status?", mode="queue")
    await rig.until(lambda: rig.frames(t="turn.done"))
    await asyncio.sleep(0.1)
    assert pushed == []


async def test_reply_finishing_after_disconnect_is_pushed_once(rig):
    pushed = []

    async def notify(kind, text=""):
        pushed.append((kind, text))

    rig.s._notify = notify
    await new_chat(rig)
    rig.gw.reply_seconds = 0.6
    await rig.s.on_text("g2", "status?", mode="queue")
    await rig.until(lambda: rig.frames(t="assistant.delta"))
    rig.registry.unregister("g2")  # the glasses app closed mid-turn
    await rig.until(lambda: pushed)
    await asyncio.sleep(0.2)
    assert pushed == [("reply", "[claude-sonnet-4-5] You said: status?")]


async def test_interrupted_reply_is_not_pushed(rig):
    pushed = []

    async def notify(kind, text=""):
        pushed.append((kind, text))

    rig.s._notify = notify
    rig.s._push("sid", "reply", {"text": "half an answer", "outcome": "interrupted"})
    rig.s._push("sid", "reply", {"text": "   "})
    await asyncio.sleep(0.05)
    assert pushed == []
    rig.s._push("sid", "reply", {"text": "done"})
    await rig.until(lambda: pushed)
    assert pushed == [("reply", "done")]


async def test_prompt_while_disconnected_is_pushed_as_needs_attention(rig):
    pushed = []

    async def notify(kind, text=""):
        pushed.append(kind)

    rig.s._notify = notify
    sid = await new_chat(rig)
    base = {"session_id": sid, "admission_id": "a1"}
    prompt = {"prompt_id": "p1", "kind": "approval", "command": "ls", "choices": []}
    await rig.s._on_event({**base, "type": "approval.request", "payload": prompt})
    await asyncio.sleep(0.05)
    assert pushed == []                      # glasses connected: the card is enough
    rig.registry.unregister("g2")
    await rig.s._on_event({**base, "type": "approval.request", "payload": {**prompt, "prompt_id": "p2"}})
    await rig.s._on_event({**base, "type": "clarify.request",
                           "payload": {"prompt_id": "p3", "kind": "clarify", "question": "Which?"}})
    await rig.until(lambda: len(pushed) == 2)
    assert pushed == ["approval", "question"]


# ── background work: a turn can end right after starting a subagent ──────────────────────────

async def test_background_work_is_reported_before_turn_done(rig, monkeypatch):
    """Hermes ends the turn after starting a subagent and the chat looks idle: the glasses are
    told a child still runs (before turn.done), and again only when Hermes has answered."""
    monkeypatch.setattr("hermes_evenhub_bridge.gateway_sessions.BACKGROUND_WAKE_SECONDS", 0.3)
    rig.gw.bg_seconds = 0.8
    await new_chat(rig)
    rig.clear()
    await rig.s.on_text("g2", "check the deploy", mode="queue")
    await rig.until(lambda: len(rig.frames(t="turn.done")) == 2)
    seq = [(f["t"], f.get("n")) for f in rig.frames() if f["t"] in ("background", "turn.done", "turn.start")]
    assert seq[:3] == [("turn.start", None), ("background", 1), ("turn.done", None)]
    # Hermes woke itself with the child's result: no "idle" report in between, and the zero
    # arrives before the final turn.done.
    assert seq[3:] == [("turn.start", None), ("background", 0), ("turn.done", None)]
    assert rig.frames(t="turn.start")[1].get("from") == "hermes"


async def test_background_is_not_sent_to_an_app_without_the_cap(rig):
    rig.connect(background=False)
    rig.gw.bg_seconds = 0.3
    await new_chat(rig)
    await rig.s.on_text("g2", "check the deploy", mode="queue")
    await rig.until(lambda: rig.frames(t="turn.done"))
    assert not rig.frames(t="background")


async def test_opening_a_chat_with_a_running_child_says_so(rig):
    sid = await new_chat(rig)
    rig.gw.sessions[sid].children["c1"] = "running"
    rig.clear()
    await rig.s.on_sessions_switch("g2", sid)
    types = [f["t"] for f in rig.frames()]
    assert rig.frames(t="background") == [{"t": "background", "n": 1}]
    assert types.index("history") < types.index("background")
    rig.gw.sessions[sid].children.clear()


async def test_background_count_skips_finished_work(rig, monkeypatch):
    sid = await new_chat(rig)
    chat = rig.s._chats[sid]

    async def fake_rpc(method, **params):
        if method == "subagent.list":
            return {"subagents": [{"status": "running"}, {"status": "completed"}, {"status": "failed"}]}
        return {"processes": [{"status": "running"}, {"status": "exited"}]}

    monkeypatch.setattr(rig.s, "_rpc", fake_rpc)
    assert await rig.s._background_count(chat) == 2


async def test_queue_now_promotes_the_last_queued_message(rig):
    """A message queued by accident: the tap sends the most recently queued one now.
    The running turn takes it as a redirect; the message queued before it still runs."""
    await new_chat(rig)
    rig.gw.reply_seconds = 2.0
    await rig.s.on_text("g2", "long job", mode="queue")
    await rig.until(lambda: rig.frames(t="assistant.delta"))
    await rig.s.on_text("g2", "a", mode="queue")
    await rig.s.on_text("g2", "b", mode="queue")
    assert rig.frames(t="queue")[-1]["items"] == ["a", "b"]
    await rig.s.on_queue_now("g2")
    # "b" jumps the queue: the running turn is redirected to answer it at once.
    assert rig.calls("session.redirect")[-1]["text"] == "b"
    assert rig.frames(t="turn.start")[-1]["text"] == "b"
    assert rig.frames(t="queue")[-1]["items"] == ["a"]
    # "b" is answered first, then "a" still runs after it.
    await rig.until(lambda: len(rig.frames(t="turn.start")) == 3, timeout=15)
    assert [f["text"] for f in rig.frames(t="turn.start")] == ["long job", "b", "a"]
    await rig.until(lambda: len(rig.frames(t="turn.done")) == 1, timeout=15)


async def test_queue_now_with_nothing_queued_does_nothing(rig):
    await new_chat(rig)
    rig.clear()
    await rig.s.on_queue_now("g2")
    assert not rig.frames()
