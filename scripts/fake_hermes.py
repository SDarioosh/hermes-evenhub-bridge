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

PROVIDERS = [
    {"slug": "anthropic", "name": "Anthropic", "is_current": True, "total_models": 3,
     "models": ["claude-opus-4-5", "claude-sonnet-4-5", "claude-haiku-4-5"]},
    {"slug": "gemini", "name": "Google Gemini", "total_models": 2,
     "models": ["gemini-3-pro", "gemini-3-flash"]},
    {"slug": "openrouter", "name": "OpenRouter", "total_models": 300,
     "models": [f"vendor/model-{i}" for i in range(25)]},
]


def _entry(sid: str, title: str, age_s: float) -> SessionEntry:
    t = datetime.fromtimestamp(datetime.now().timestamp() - age_s)
    return SessionEntry(session_key="k", session_id=sid, created_at=t, updated_at=t,
                        display_name=title, input_tokens=0, output_tokens=0)


class FakeDB:
    def __init__(self, store: "FakeStore"):
        self.store = store

    def get_messages(self, session_id):
        return self.store.messages.get(session_id, [])

    def get_session_title(self, session_id):
        return self.store.titles.get(session_id)


class FakeStore:
    def __init__(self):
        self.titles = {"s1": "Deploy status for Athena", "s2": "Grocery list ideas"}
        self.messages = {
            "s1": [{"role": "user", "content": "Is the Athena deploy done?"},
                   {"role": "assistant", "content": "Yes. The last deploy finished at 3:12 PM."}],
            "s2": [{"role": "user", "content": "Ideas for dinner?"},
                   {"role": "assistant", "content": "Tacos, pasta, or a stir fry."}],
        }
        self.sessions = [_entry("s1", "Deploy status", 120), _entry("s2", "Groceries", 7200)]
        # FAKE_SESSIONS=40 adds older chats, to page through a long list.
        for i in range(int(os.environ.get("FAKE_SESSIONS", "0"))):
            self.sessions.append(_entry(f"old{i}", f"Older chat {i + 1}", 86_400 * (i + 1)))
        self._db = FakeDB(self)
        self.n = 0

    def list_sessions(self, active_minutes=None):
        return list(self.sessions)

    def switch_session(self, session_key, target_session_id):
        return next(e for e in self.sessions if e.session_id == target_session_id)

    def reset_session(self, session_key, display_name=None):
        self.n += 1
        e = _entry(f"new{self.n}", display_name or "New session", 0)
        self.sessions.insert(0, e)
        return e

    def get_or_create_session(self, source, force_new=False):
        return self.sessions[0]


class FakeHermes:
    """Stands in for the gateway's handle_message: /model and a canned chat reply."""

    def __init__(self, adapter: EvenG2Adapter):
        self.a = adapter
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
        if text.startswith("/"):
            return
        reply = f"[{self.current[0]}] You said: {text}"
        await asyncio.sleep(0.4)
        await self.a.send(chat_id, reply[: len(reply) // 2])
        await asyncio.sleep(0.4)
        await self.a.edit_message(chat_id, "g2", reply)


class FakeTranscriber:
    def __init__(self):
        self.calls = 0

    def transcribe(self, pcm: bytes) -> str:
        # FAKE_ASR_FAIL_EVERY=2 makes every 2nd transcription raise, as a broken ASR would.
        self.calls += 1
        every = int(os.environ.get("FAKE_ASR_FAIL_EVERY", "0"))
        if every and self.calls % every == 0:
            raise RuntimeError("fake ASR failure")
        return "What is the status of my projects?"


async def main() -> None:
    port = int(os.environ.get("EVENHUB_BRIDGE_PORT", "8765"))
    adapter = EvenG2Adapter(
        PlatformConfig(extra={}),
        bridge_cfg=BridgeConfig(token=os.environ.get("EVENHUB_BRIDGE_TOKEN", "dev"),
                                ws_host="127.0.0.1", ws_port=port),
        status_path=Path(os.environ.get("TMPDIR", "/tmp")) / "fake-hermes-status.json")
    adapter.set_session_store(FakeStore())
    hermes = FakeHermes(adapter)
    adapter.handle_message = hermes.handle  # bypass the real gateway
    transcriber = FakeTranscriber()
    adapter._get_transcriber = lambda: transcriber
    adapter._ensure_home_channel = lambda chat_id: None
    await adapter._server.start("127.0.0.1")
    print(f"fake Hermes bridge on ws://127.0.0.1:{adapter.bound_port} (token: dev)", flush=True)
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
