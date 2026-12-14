"""WebSocket transport for the G2 bridge. Authenticates the hello handshake,
registers the connection, buffers PCM during audio.start/stop, and routes
client frames to the adapter. Streaming OUT is push-driven by the adapter via
the ConnectionRegistry, not pulled here."""
from __future__ import annotations

import asyncio
import contextlib
import hmac
import logging
import os

import websockets

from . import protocol as P
from .config import BridgeConfig
from .connections import ConnectionRegistry

log = logging.getLogger("hermes-evenhub-bridge")

# Cap buffered PCM per audio.start stream so an authenticated client can't OOM the
# gateway by flooding binary frames. ~8 MiB ≈ 4 min of 16 kHz mono 16-bit PCM.
# Override via EVENHUB_MAX_PCM_BYTES (also lets tests use a tiny cap).
_MAX_PCM_BYTES = int(os.environ.get("EVENHUB_MAX_PCM_BYTES", 8 * 1024 * 1024))

# Optional features the glasses app may use; it hides any UI the bridge lacks.
CAPS = {"models": True, "queue": True, "queueNow": True, "prompts": True, "projects": True}

# `text` frames may carry `mode`: "queue" runs the message after the current turn, "now"
# stops the current turn and runs it next. Anything else is a plain message.
TEXT_MODES = ("queue", "now")

# Older glasses apps drop a socket that has been silent for 45 s, so an idle connection (or a
# long tool call) must still carry an app-level frame. WebSocket pings don't reach the app.
HEARTBEAT_SECONDS = float(os.environ.get("EVENHUB_HEARTBEAT_SECONDS", 20))

# Apps that say `heartbeat` in their hello read the interval from hello.ok and wait about
# twice as long before calling the socket dead, so the bridge can check in rarely. Traffic
# more often than every 45 s keeps the phone's Tailscale sending its own pings every 3 s,
# which is most of what an idle connection costs the battery.
QUIET_HEARTBEAT_SECONDS = float(os.environ.get("EVENHUB_QUIET_HEARTBEAT_SECONDS", 240))

# The WebSocket ping sent with each heartbeat finds a socket that went quietly dead.
PONG_TIMEOUT_SECONDS = 20.0


class BridgeServer:
    def __init__(self, cfg: BridgeConfig, registry: ConnectionRegistry, adapter) -> None:
        self._cfg = cfg
        self._registry = registry
        self._adapter = adapter
        self._server = None
        self.port = 0

    async def start(self, bind_host: str | None = None) -> int:
        if not self._cfg.token:
            log.warning(
                "EVENHUB_BRIDGE_TOKEN is empty; the G2 bridge will reject all "
                "connections until a pairing token is configured")
        # ping_interval=None: the library's own 20 s ping would wake the phone on its own
        # schedule; _heartbeat sends the ping in the same moment as the app's frame instead.
        self._server = await websockets.serve(
            self._handle, bind_host or self._cfg.ws_host, self._cfg.ws_port,
            ping_interval=None)
        self.port = self._server.sockets[0].getsockname()[1]
        return self.port

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    async def _handle(self, ws, *args):
        try:
            hello = P.parse_client(await ws.recv())
        except Exception:
            with contextlib.suppress(Exception):
                await ws.close(code=1008, reason="bad hello")
            return
        # An empty configured token means no pairing secret is set -> refuse all.
        # Constant-time compare so the token isn't probeable via response timing.
        client_tok = hello.get("token")
        authed = (
            bool(self._cfg.token)
            and isinstance(client_tok, str)
            and hmac.compare_digest(client_tok, self._cfg.token)
        )
        if hello.get("t") != "hello" or not authed:
            with contextlib.suppress(Exception):
                await ws.close(code=1008, reason="unauthorized")
            return
        device = hello.get("device")
        # The device name keys the connection and the Hermes chat route: a string, or "g2".
        chat_id = device if isinstance(device, str) and 0 < len(device) <= 64 else "g2"
        client_caps = hello.get("caps")
        self._registry.register(chat_id, ws, client_caps if isinstance(client_caps, dict) else None)
        self._adapter.refresh_status()
        caps_in = client_caps if isinstance(client_caps, dict) else {}
        every = QUIET_HEARTBEAT_SECONDS if caps_in.get("heartbeat") else HEARTBEAT_SECONDS
        heartbeat = asyncio.create_task(self._heartbeat(ws, every))
        try:
            # busy: a turn is still running, so a reconnecting app keeps waiting for turn.done.
            caps = {**CAPS, **getattr(self._adapter, "caps_extra", {})}
            await ws.send(P.hello_ok(active=self._adapter_active(chat_id), caps=caps,
                                     busy=self._adapter_busy(chat_id),
                                     queued=self._adapter_queued(chat_id),
                                     prompts=self._adapter_prompts(chat_id),
                                     heartbeat=every))
            pcm: bytearray | None = None
            async for raw in ws:
                if isinstance(raw, (bytes, bytearray)):
                    if pcm is not None:
                        if len(pcm) + len(raw) > _MAX_PCM_BYTES:
                            # Overflow: drop the stream rather than buffer unbounded.
                            pcm = None
                            await ws.send(P.error("audio stream too large"))
                        else:
                            pcm.extend(raw)
                    continue
                try:
                    msg = P.parse_client(raw)
                except ValueError:
                    await ws.send(P.error("bad message"))
                    continue
                t = msg["t"]
                if t == "audio.start":
                    pcm = bytearray()
                    continue
                # Snapshot + clear the buffer BEFORE dispatch so a failing
                # on_audio can't cause the bytes to be re-delivered on retry.
                snapshot = None
                if t == "audio.stop":
                    snapshot = bytes(pcm) if pcm is not None else b""
                    pcm = None
                try:
                    await self._dispatch(ws, chat_id, msg, snapshot)
                except Exception:
                    log.exception("adapter dispatch failed for %s (%s)", chat_id, t)
                    await ws.send(P.error("internal error"))
        finally:
            heartbeat.cancel()
            self._registry.unregister(chat_id, ws)
            self._adapter.refresh_status()

    @staticmethod
    async def _heartbeat(ws, every: float = HEARTBEAT_SECONDS) -> None:
        """An app-level ping (the app's silence watchdog sees it) and a WebSocket ping (a dead
        phone never answers it) together, so the phone's radio wakes once per interval."""
        with contextlib.suppress(Exception):
            while True:
                await asyncio.sleep(every)
                await ws.send(P.ping())
                ping = getattr(ws, "ping", None)
                if ping is None:
                    continue
                try:
                    await asyncio.wait_for(await ping(), PONG_TIMEOUT_SECONDS)
                except asyncio.TimeoutError:
                    log.info("no pong in %.0f s; closing the glasses socket", PONG_TIMEOUT_SECONDS)
                    await ws.close(code=1011, reason="keepalive ping timeout")
                    return

    async def _dispatch(self, ws, chat_id, msg, snapshot):
        """Route one client frame to the adapter. PCM lifecycle is managed by
        the caller; ``snapshot`` holds the captured audio bytes for audio.stop."""
        t = msg["t"]
        if t == "audio.stop":
            await self._adapter.on_audio(chat_id, snapshot or b"")
            return
        if t == "text":
            text = msg.get("text")
            if text is None:
                await ws.send(P.error("bad message"))
            else:
                mode = msg.get("mode")
                if mode in TEXT_MODES:
                    await self._adapter.on_text(chat_id, text, mode=mode)
                else:
                    await self._adapter.on_text(chat_id, text)
        elif t == "sessions.list":
            await self._adapter.on_sessions_list(chat_id)
        elif t == "sessions.switch":
            sid = msg.get("id")
            if not sid:
                await ws.send(P.error("bad message"))
            else:
                await self._adapter.on_sessions_switch(chat_id, sid)
        elif t == "sessions.new":
            project = msg.get("project")
            if project is not None and (not isinstance(project, str) or not project):
                await ws.send(P.error("bad message"))
            elif project:
                await self._adapter.on_sessions_new(chat_id, project=project)
            else:
                await self._adapter.on_sessions_new(chat_id)
        elif t == "stop":
            await self._adapter.on_stop(chat_id)
        elif t == "queue.now":
            await self._adapter.on_queue_now(chat_id)
        elif t == "models.list":
            await self._adapter.on_models_list(chat_id)
        elif t == "model.set":
            provider, model = msg.get("provider"), msg.get("model")
            if not isinstance(provider, str) or not isinstance(model, str):
                await ws.send(P.error("bad message"))
            else:
                await self._adapter.on_model_set(chat_id, provider, model)
        elif t == "profiles.list":
            handler = getattr(self._adapter, "on_profiles_list", None)
            if handler is None:
                await ws.send(P.error("bad message"))
            else:
                await handler(chat_id)
        elif t == "profile.set":
            handler, name = getattr(self._adapter, "on_profile_set", None), msg.get("name")
            if handler is None or not isinstance(name, str) or not name:
                await ws.send(P.error("bad message"))
            else:
                # `chat: false` (optional, default true): switch profile, don't start a chat.
                await handler(chat_id, name, msg.get("chat") is not False)
        elif t == "prompt.reply":
            pid, choice, text = msg.get("id"), msg.get("choice"), msg.get("text")
            if (not isinstance(pid, str) or not pid
                    or (choice is not None and not isinstance(choice, str))
                    or (text is not None and not isinstance(text, str))
                    or (choice is None) == (text is None)):
                await ws.send(P.error("bad message"))
            else:
                await self._adapter.on_prompt_reply(chat_id, pid, choice=choice, text=text)

    def _adapter_busy(self, chat_id: str) -> bool:
        is_busy = getattr(self._adapter, "_is_busy", None)
        try:
            return bool(is_busy(chat_id)) if callable(is_busy) else False
        except Exception:
            return False

    def _adapter_queued(self, chat_id: str) -> list:
        queued = getattr(self._adapter, "queued_messages", None)
        try:
            return list(queued(chat_id)) if callable(queued) else []
        except Exception:
            return []

    def _adapter_prompts(self, chat_id: str) -> list:
        pending = getattr(self._adapter, "pending_prompts", None)
        try:
            return list(pending(chat_id)) if callable(pending) else []
        except Exception:
            return []

    def _adapter_active(self, chat_id: str) -> str:
        return getattr(self._adapter, "_session_by_chat", {}).get(chat_id, "")
