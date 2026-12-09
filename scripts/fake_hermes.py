"""Run the real bridge (server + adapter) against a fake Hermes, for the Even Hub simulator.

No model, no API keys: replies are canned, and /model answers with a fixed provider list.
It needs the Hermes `gateway` package importable (the same as the gateway-marked tests).

    HERMES_AGENT_ROOT=~/.hermes/hermes-agent uv run python scripts/fake_hermes.py

Then, in the glasses app: put VITE_BRIDGE_URL=ws://127.0.0.1:8765, VITE_BRIDGE_TOKEN=dev and
VITE_BRIDGE_AUTOCONNECT=1 in .env.local, run `npm run dev` and `npm run sim`.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import re
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
_H = os.environ.get("HERMES_AGENT_ROOT", os.path.expanduser("~/.hermes/hermes-agent"))
if os.path.isdir(_H):
    sys.path.insert(0, _H)
spec = importlib.util.spec_from_file_location(
    "hermes_evenhub_bridge", str(ROOT / "__init__.py"), submodule_search_locations=[str(ROOT)])
pkg = importlib.util.module_from_spec(spec)
sys.modules["hermes_evenhub_bridge"] = pkg
spec.loader.exec_module(pkg)

from gateway.config import PlatformConfig  # noqa: E402
from gateway.platform_registry import PlatformEntry, platform_registry  # noqa: E402
from gateway.session import SessionEntry  # noqa: E402

if not platform_registry.is_registered("even_g2"):
    platform_registry.register(PlatformEntry(
        name="even_g2", label="Even Realities G2",
        adapter_factory=lambda cfg: None, check_fn=lambda: True))

from hermes_evenhub_bridge.adapter import EvenG2Adapter  # noqa: E402
from hermes_evenhub_bridge.config import BridgeConfig  # noqa: E402
from hermes_evenhub_bridge import protocol as P  # noqa: E402

PROVIDERS = [
    {"slug": "anthropic", "name": "Anthropic", "is_current": True, "total_models": 3,
     "models": ["claude-opus-4-5", "claude-sonnet-4-5", "claude-haiku-4-5"]},
    {"slug": "gemini", "name": "Google Gemini", "total_models": 2,
     "models": ["gemini-3-pro", "gemini-3-flash"]},
    {"slug": "openrouter", "name": "OpenRouter", "total_models": 300,
     "models": [f"vendor/model-{i}" for i in range(45)]},
]


def _entry(sid: str, title: str, age_s: float) -> SessionEntry:
    t = datetime.fromtimestamp(datetime.now().timestamp() - age_s)
    return SessionEntry(session_key="k", session_id=sid, created_at=t, updated_at=t,
                        display_name=title, input_tokens=0, output_tokens=0)


FAKE_PROJECT_DIRS = {
    "athena": os.path.join(os.environ.get("TMPDIR", "/tmp"), "fake-projects", "athena"),
    "garden": os.path.join(os.environ.get("TMPDIR", "/tmp"), "fake-projects", "garden"),
}


class FakeDB:
    def __init__(self, store: "FakeStore"):
        self.store = store

    def get_messages(self, session_id):
        return self.store.messages.get(session_id, [])

    def get_session_title(self, session_id):
        return self.store.titles.get(session_id)

    def list_sessions_rich(self, limit=None, order_by_last_active=True):
        # Only with FAKE_PROJECTS: the rows carry the folder each chat runs in.
        if not os.environ.get("FAKE_PROJECTS"):
            return []
        return [{"id": e.session_id, "title": self.store.titles.get(e.session_id) or e.display_name,
                 "last_active": e.updated_at.timestamp(), "cwd": self.store.cwd.get(e.session_id, "/root")}
                for e in self.store.sessions]


def _long_chat() -> list[dict]:
    """Six exchanges, some replies several screens long and the last one short."""
    log: list[dict] = []
    for n, (q, lines) in enumerate([
        ("What does the Athena deploy pipeline do?", 9),
        ("Which step failed last night?", 3),
        ("How do I rerun the canary?", 12),
        ("Is the database migration safe?", 6),
        ("What changed in the last release?", 10),
        ("Is the Athena deploy done?", 2),
    ], start=1):
        log.append({"role": "user", "content": q})
        log.append({"role": "assistant", "content": "\n".join(
            f"Q{n} point {i}: the pipeline runs lint, unit tests and a canary before it promotes."
            for i in range(1, lines + 1))})
    return log


class FakeStore:
    def __init__(self):
        self.titles = {"s1": "Deploy status for Athena", "s2": "Grocery list ideas"}
        self.messages = {
            "s1": [{"role": "user", "content": "Is the Athena deploy done?"},
                   {"role": "assistant", "content": "Yes. The last deploy finished at 3:12 PM."}],
            "s2": [{"role": "user", "content": "Ideas for dinner?"},
                   {"role": "assistant", "content": "Tacos, pasta, or a stir fry."}],
        }
        # FAKE_LONG_CHAT=1 gives "Deploy status" a long history, to test opening and scrolling it.
        if os.environ.get("FAKE_LONG_CHAT"):
            self.messages["s1"] = _long_chat()
        self.sessions = [_entry("s1", "Deploy status", 120), _entry("s2", "Groceries", 7200)]
        # FAKE_SESSIONS=40 adds older chats, to page through a long list.
        for i in range(int(os.environ.get("FAKE_SESSIONS", "0"))):
            self.sessions.append(_entry(f"old{i}", f"Older chat {i + 1}", 86_400 * (i + 1)))
        self._db = FakeDB(self)
        self.n = 0
        # FAKE_PROJECTS=1: two projects (see main); "Deploy status" belongs to Athena.
        self.cwd = {"s1": FAKE_PROJECT_DIRS["athena"]} if os.environ.get("FAKE_PROJECTS") else {}
        # Like Hermes: a route has no entry until the device first chats or starts a session,
        # and switch_session refuses (None) until it has one. Once routed, the route remembers
        # the chat it was switched to, so the next turn lands there.
        self.routed = False
        self.current = None

    def list_sessions(self, active_minutes=None):
        return list(self.sessions)

    def switch_session(self, session_key, target_session_id):
        if not self.routed:
            return None
        e = next((e for e in self.sessions if e.session_id == target_session_id), None)
        if e is not None:
            self.current = e
        return e

    def reset_session(self, session_key, display_name=None):
        self.routed = True
        self.n += 1
        e = _entry(f"new{self.n}", display_name or "New session", 0)
        self.sessions.insert(0, e)
        self.current = e
        return e

    def set_session_metadata(self, session_key, key, value):
        if key == "terminal_cwd" and self.current is not None:
            self.cwd[self.current.session_id] = value
        return True

    def get_or_create_session(self, source, force_new=False):
        self.routed = True
        if self.current is None:
            self.current = self.sessions[0]
        return self.current


class FakeHermes:
    """Stands in for the gateway's handle_message: /model and a canned chat reply."""

    def __init__(self, adapter: EvenG2Adapter, store: "FakeStore"):
        self.a = adapter
        self.store = store
        self.current = ("claude-sonnet-4-5", "anthropic")

    async def handle(self, event) -> None:
        chat_id = event.source.chat_id
        text = (event.text or "").strip()
        if text == "/model":
            async def on_selected(*_a):
                return "unused"
            await self.a.send_model_picker(chat_id, PROVIDERS, self.current[0], self.current[1],
                                           "k", on_selected)
            return
        m = re.fullmatch(r"/model (\S+) --provider (\S+) --session", text)
        if m:
            self.current = (m.group(1), m.group(2))
            for p in PROVIDERS:
                p["is_current"] = p["slug"] == m.group(2)
            await self.a.send(chat_id, f"Switched to {m.group(1)} ({m.group(2)}) for this chat.")
            return
        if text == "/stop":
            # Like Hermes: interrupt the running turn (the guard event is what it watches).
            guard = self.a._active_sessions.get(self.a._session_key_for(event.source))
            if guard is not None:
                guard.set()
            return
        if text.startswith("/"):
            return
        asyncio.create_task(self._reply(event, chat_id, text))

    async def _reply(self, event, chat_id: str, text: str) -> None:
        # Hold the turn guard like the gateway does, so busy / turn.done behave as in Hermes.
        # FAKE_REPLY_SECONDS=20 stretches the reply, to drop the connection mid-turn.
        key = self.a._session_key_for(event.source)
        guard = asyncio.Event()  # set = interrupt, as the gateway's monitor reads it
        self.a._active_sessions[key] = guard
        # Store the turn like Hermes does, so a history reload mid-reply shows the question.
        sid = self.a._session_by_chat.get(chat_id) or self.store.sessions[0].session_id
        log = self.store.messages.setdefault(sid, [])
        log.append({"role": "user", "content": text})
        try:
            # FAKE_TOOL_SECONDS=4: narrate, run a "tool" that long (stoppable by an interrupt), then answer.
            tool_s = float(os.environ.get("FAKE_TOOL_SECONDS", "0"))
            if tool_s > 0:
                await asyncio.sleep(0.3)
                await self.a.send(chat_id, "Let me check that for you.")
                await self.a._registry.send_frame(chat_id, P.tool_start(
                    "execute_code", label='execute_code: print(open("status.txt").read())'))
                try:
                    await asyncio.wait_for(guard.wait(), tool_s)
                    log.append({"role": "assistant", "content": "(interrupted)"})
                    return
                except asyncio.TimeoutError:
                    pass
                await self.a._registry.send_frame(chat_id, P.tool_end("execute_code"))
            # FAKE_PROMPT=approval|clarify|open|cycle: ask before answering, as Hermes would
            # (a real approval.gate / clarify_gateway entry, answered from the glasses card).
            answer = await self._ask(chat_id, key)
            if answer is not None:
                await self.a.send(chat_id, f"You answered: {answer}.")
                await asyncio.sleep(0.4)
                self.a._registry.stream_state(chat_id).reset()
            reply = f"[{self.current[0]}] You said: {text}"
            # FAKE_REPLY_LINES=20 makes the answer that many lines long (a multi-screen reply).
            extra = int(os.environ.get("FAKE_REPLY_LINES", "0"))
            if extra:
                reply += "".join(f"\nLine {i}: the canary passed and the deploy is promoted." for i in range(1, extra + 1))
            steps = max(2, int(float(os.environ.get("FAKE_REPLY_SECONDS", "0.8")) / 0.4))
            await asyncio.sleep(0.4)
            await self.a.send(chat_id, reply[: len(reply) // steps])
            for i in range(2, steps + 1):
                await asyncio.sleep(0.4)
                await self.a.edit_message(chat_id, "g2", reply[: len(reply) * i // steps])
            log.append({"role": "assistant", "content": reply})
        finally:
            self.a._active_sessions.pop(key, None)


    PROMPTS = ("approval", "clarify", "open")

    async def _ask(self, chat_id: str, key: str) -> str | None:
        kind = os.environ.get("FAKE_PROMPT", "")
        if kind == "cycle":
            self.asked = getattr(self, "asked", -1) + 1
            kind = self.PROMPTS[self.asked % len(self.PROMPTS)]
        loop = asyncio.get_running_loop()
        timeout = float(os.environ.get("FAKE_PROMPT_TIMEOUT", "120"))
        if kind == "approval":
            from approval import gate
            from approval.gateway_wait import _ApprovalEntry
            command = os.environ.get("FAKE_COMMAND", "rm -rf ~/projects/athena/build && npm run deploy")
            entry = _ApprovalEntry({"command": command, "description": "recursive delete"})
            with gate._lock:
                gate._gateway_queues.setdefault(key, []).append(entry)
            await self.a.send_exec_approval(chat_id, command, key, description="recursive delete",
                                            request_id=entry.data["request_id"])
            done = await loop.run_in_executor(None, entry.event.wait, timeout)
            with gate._lock:
                q = gate._gateway_queues.get(key) or []
                if entry in q:
                    q.remove(entry)
            return entry.result if done else "timed out"
        if kind in ("clarify", "open"):
            import uuid
            from approval import clarify_gateway as clarify
            cid = uuid.uuid4().hex
            choices = ["Staging", "Production", "Both"] if kind == "clarify" else None
            question = "Which environment should I deploy to?" if choices else "What should the release be called?"
            clarify.register(cid, key, question, choices, authority={})
            await self.a.send_clarify(chat_id, question, choices, cid, key)
            reply = await loop.run_in_executor(None, clarify.wait_for_response, cid, timeout)
            if reply is None:
                await self.a.retire_clarify_card(cid, "timed out")
                return "nothing (timed out)"
            return "skip" if reply == clarify.SKIPPED else reply
        return None


class FakeTranscriber:
    def __init__(self):
        self.calls = 0

    def transcribe(self, pcm: bytes) -> str:
        # FAKE_ASR_FAIL_EVERY=2 makes every 2nd transcription raise, as a broken ASR would.
        self.calls += 1
        every = int(os.environ.get("FAKE_ASR_FAIL_EVERY", "0"))
        if every and self.calls % every == 0:
            raise RuntimeError("fake ASR failure")
        # Numbered, so each message is easy to tell apart on screen.
        return f"Question {self.calls}: what is the status of my projects?"


async def main() -> None:
    port = int(os.environ.get("EVENHUB_BRIDGE_PORT", "8765"))
    adapter = EvenG2Adapter(
        PlatformConfig(extra={}),
        bridge_cfg=BridgeConfig(token=os.environ.get("EVENHUB_BRIDGE_TOKEN", "dev"),
                                ws_host="127.0.0.1", ws_port=port),
        status_path=Path(os.environ.get("TMPDIR", "/tmp")) / "fake-hermes-status.json")
    if os.environ.get("FAKE_PROJECTS"):
        from hermes_evenhub_bridge import projects as PR
        for d in FAKE_PROJECT_DIRS.values():
            os.makedirs(d, exist_ok=True)
        fake = [PR.ProjectInfo("p_athena", "Athena", FAKE_PROJECT_DIRS["athena"], (FAKE_PROJECT_DIRS["athena"],)),
                PR.ProjectInfo("p_garden", "Garden planner", FAKE_PROJECT_DIRS["garden"], (FAKE_PROJECT_DIRS["garden"],))]
        PR.load_projects = lambda: list(fake)
    else:
        from hermes_evenhub_bridge import projects as PR
        PR.load_projects = lambda: []   # not this machine's real projects
    store = FakeStore()
    adapter.set_session_store(store)
    hermes = FakeHermes(adapter, store)
    adapter.handle_message = hermes.handle  # bypass the real gateway
    transcriber = FakeTranscriber()
    adapter._get_transcriber = lambda: transcriber
    adapter._ensure_home_channel = lambda chat_id: None
    await adapter._server.start("127.0.0.1")
    print(f"fake Hermes bridge on ws://127.0.0.1:{adapter.bound_port} (token: dev)", flush=True)
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
