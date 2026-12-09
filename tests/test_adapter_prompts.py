"""Exec approvals and clarify questions as glasses cards (caps.prompts). An app that says so in
its hello gets a `prompt` frame and answers with `prompt.reply`; any other app keeps Hermes's
plain-text prompt. A spoken message while a question waits answers it instead of queuing."""
import pytest as _pytest
_pytest.importorskip("gateway")  # gateway-dependent module
pytestmark = _pytest.mark.gateway

import asyncio
import json
import uuid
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

    def of(self, t):
        return [m for m in self.sent if m["t"] == t]


class FakeStore:
    def list_sessions(self, active_minutes=None):
        return [self.get_or_create_session(None)]

    def get_or_create_session(self, source, force_new=False):
        return SessionEntry(session_key="k1", session_id="sess1", created_at=datetime.now(),
                            updated_at=datetime.now(), display_name="One")


def _adapter(tmp_path, prompts=True):
    a = EvenG2Adapter(PlatformConfig(extra={}), bridge_cfg=BridgeConfig(token="t"),
                      status_path=tmp_path / "s.json")
    a.set_session_store(FakeStore())
    a._idle_poll_seconds = 0.01
    ws = FakeWS()
    a._registry.register("g2", ws, {"prompts": True} if prompts else None)
    return a, ws


def _key(a):
    return a._session_key_for(a._source_for("g2"))


def _pending_approval(key, command="rm -rf build"):
    from approval import gate
    from approval.gateway_wait import _ApprovalEntry
    entry = _ApprovalEntry({"command": command, "description": "recursive delete"})
    with gate._lock:
        gate._gateway_queues.setdefault(key, []).append(entry)
    return entry


def _drop_approval(key, entry):
    from approval import gate
    with gate._lock:
        q = gate._gateway_queues.get(key) or []
        if entry in q:
            q.remove(entry)


def test_adapter_renders_approval_cards():
    assert EvenG2Adapter.supports_exec_approval_buttons()


@pytest.mark.asyncio
async def test_approval_card_and_reply(tmp_path):
    a, ws = _adapter(tmp_path)
    key = _key(a)
    entry = _pending_approval(key)
    try:
        res = await a.send_exec_approval("g2", "rm -rf build", key, description="recursive delete",
                                         request_id=entry.data["request_id"])
        assert res.success
        [card] = ws.of("prompt")
        assert card["kind"] == "approval" and card["id"] == entry.data["request_id"]
        assert card["text"].startswith("rm -rf build") and "recursive delete" in card["text"]
        assert [c["id"] for c in card["choices"]] == ["once", "session", "always", "deny"]
        assert all(len(c["label"].encode()) <= 63 for c in card["choices"])
        assert a.pending_prompts("g2") == [card]   # replayed in hello.ok, without bridge-side data

        await a.on_prompt_reply("g2", card["id"], choice="once")
        assert entry.event.is_set() and entry.result == "once"
        assert ws.of("prompt.done") == [{"t": "prompt.done", "id": card["id"]}]
        assert a.pending_prompts("g2") == []
        assert not ws.of("error")
    finally:
        _drop_approval(key, entry)


@pytest.mark.asyncio
async def test_approval_needs_an_offered_choice(tmp_path):
    a, ws = _adapter(tmp_path)
    key = _key(a)
    entry = _pending_approval(key)
    try:
        await a.send_exec_approval("g2", "rm -rf build", key, request_id=entry.data["request_id"],
                                   allow_permanent=False)
        [card] = ws.of("prompt")
        assert "always" not in [c["id"] for c in card["choices"]]
        await a.on_prompt_reply("g2", card["id"], choice="always")
        await a.on_prompt_reply("g2", card["id"], text="yes")
        assert not entry.event.is_set()
        assert len(ws.of("error")) == 2 and a.pending_prompts("g2")
    finally:
        _drop_approval(key, entry)


@pytest.mark.asyncio
async def test_app_without_cards_gets_the_text_prompt(tmp_path):
    a, ws = _adapter(tmp_path, prompts=False)
    key = _key(a)
    entry = _pending_approval(key)
    try:
        res = await a.send_exec_approval("g2", "rm -rf build", key, request_id=entry.data["request_id"])
        assert not res.success          # the runner then sends Hermes's plain-text prompt
        assert not ws.of("prompt")
    finally:
        _drop_approval(key, entry)


@pytest.mark.asyncio
async def test_reply_to_an_ended_prompt(tmp_path):
    a, ws = _adapter(tmp_path)
    await a.on_prompt_reply("g2", "gone", choice="once")
    assert ws.of("prompt.done") == [{"t": "prompt.done", "id": "gone"}]
    assert ws.of("error")[0]["msg"] == "that question already ended"


def _clarify(key, choices, multi=False):
    from approval import clarify_gateway as clarify
    cid = uuid.uuid4().hex
    clarify.register(cid, key, "Which one?", choices, multi_select=multi, authority={})
    return cid


@pytest.mark.asyncio
@pytest.mark.parametrize("reply, expected", [
    ({"choice": "2"}, "Production"),
    ({"text": " Orion "}, "Orion"),
    ({"choice": "skip"}, "\x00skipped"),
])
async def test_clarify_card_and_reply(tmp_path, reply, expected):
    from approval import clarify_gateway as clarify
    a, ws = _adapter(tmp_path)
    key = _key(a)
    cid = _clarify(key, ["Staging", "Production"])
    res = await a.send_clarify("g2", "Which one?", ["Staging", "Production"], cid, key)
    assert res.success
    [card] = ws.of("prompt")
    assert card["kind"] == "clarify" and card["title"] == "Which one?"
    assert card["choices"] == [{"id": "1", "label": "Staging"}, {"id": "2", "label": "Production"}]
    assert card["other"] and card["skip"]
    await a.on_prompt_reply("g2", cid, **reply)
    assert clarify.wait_for_response(cid, 1) == expected
    assert ws.of("prompt.done") and not ws.of("error")


@pytest.mark.asyncio
async def test_multi_select_pick_is_a_json_list(tmp_path):
    from approval import clarify_gateway as clarify
    a, ws = _adapter(tmp_path)
    key = _key(a)
    cid = _clarify(key, ["a", "b"], multi=True)
    await a.send_clarify("g2", "Which?", ["a", "b"], cid, key)
    await a.on_prompt_reply("g2", cid, choice="1")
    assert json.loads(clarify.wait_for_response(cid, 1) or "") == ["a"]


@pytest.mark.asyncio
async def test_spoken_message_answers_a_waiting_question(tmp_path):
    """Queued behind the turn that asked, the answer would wait for the question's timeout."""
    from approval import clarify_gateway as clarify
    a, ws = _adapter(tmp_path)
    key = _key(a)
    a._active_sessions[key] = asyncio.Event()   # the turn that asked is still running
    try:
        cid = _clarify(key, None)
        await a.send_clarify("g2", "Name it?", None, cid, key)
        await a.on_text("g2", "Orion", mode="queue")
        assert clarify.wait_for_response(cid, 1) == "Orion"
        assert not a.queued_messages("g2")
        assert [m["text"] for m in ws.of("turn.start")] == ["Orion"]
        assert ws.of("prompt.done")
    finally:
        a._active_sessions.pop(key, None)


@pytest.mark.asyncio
async def test_retired_question_leaves_the_glasses(tmp_path):
    a, ws = _adapter(tmp_path)
    key = _key(a)
    cid = _clarify(key, ["x"])
    await a.send_clarify("g2", "?", ["x"], cid, key)
    await a.retire_clarify_card(cid, "timed out")
    assert ws.of("prompt.done") == [{"t": "prompt.done", "id": cid}]
    assert a.pending_prompts("g2") == []
    from approval import clarify_gateway as clarify
    clarify.resolve_gateway_clarify(cid, "")


@pytest.mark.asyncio
async def test_turn_end_clears_prompts(tmp_path):
    a, ws = _adapter(tmp_path)
    key = _key(a)
    a._prompts["g2"] = {"p1": {"t": "prompt", "id": "p1", "_meta": {"session_key": key}}}
    await a._emit_done_when_idle(key, "g2")
    assert ws.of("prompt.done") == [{"t": "prompt.done", "id": "p1"}]
    assert ws.sent[-1]["t"] == "turn.done"
