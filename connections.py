"""Connection registry: maps a glasses chat_id to its live WebSocket and the
per-chat streaming state used to convert accumulated gateway text into the
glasses' delta wire-protocol."""
from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from dataclasses import dataclass
from typing import Any, Dict, List

from . import protocol as P

log = logging.getLogger("hermes-evenhub-bridge")

# Reply text streams from Hermes a token or two at a time. Sent one frame per piece, each cost
# the phone a packet (and its VPN an encryption, and the glasses a redraw). Pieces that arrive
# within this window go out as one assistant.delta. 0 sends every piece at once.
DELTA_GROUP_SECONDS = float(os.environ.get("EVENHUB_DELTA_GROUP_SECONDS", 0.25))

# How long a quick check that a socket is still there waits for its pong.
ALIVE_TIMEOUT_SECONDS = 5.0

# The gateway's GatewayStreamConsumer appends this cursor to in-progress
# streaming frames (gateway/config.py: DEFAULT_STREAMING_CURSOR = " ▉") and
# removes it on the finalize edit. We strip the EXACT cursor string (not
# rstrip) so legitimate trailing spaces in the model's text are preserved.
# Verified empirically by the Task 0 spike against the real consumer.
STREAMING_CURSOR = " ▉"


@dataclass
class StreamState:
    """Tracks how much accumulated assistant text has already been sent to the
    glasses as deltas for the current message segment. Gateway frames carry a
    trailing streaming cursor that must be stripped before diffing."""
    sent_len: int = 0

    def delta_for(self, accumulated: str) -> str:
        """Return the unsent suffix of ``accumulated`` (cursor stripped) and
        advance the marker."""
        clean = accumulated
        if clean.endswith(STREAMING_CURSOR):
            clean = clean[: -len(STREAMING_CURSOR)]
        if len(clean) < self.sent_len:
            # Content shrank (new segment reusing the buffer): treat as fresh.
            self.sent_len = 0
        delta = clean[self.sent_len:]
        self.sent_len = len(clean)
        return delta

    def reset(self) -> None:
        self.sent_len = 0


class ConnectionRegistry:
    def __init__(self) -> None:
        self._ws: Dict[str, Any] = {}
        self._state: Dict[str, StreamState] = {}
        # chat_id -> the `caps` the app sent in its hello (what it can render).
        self._caps: Dict[str, Dict[str, Any]] = {}
        # chat_id -> reply text waiting to go out as one delta, and the timer that sends it.
        self._pending: Dict[str, List[str]] = {}
        self._flushers: Dict[str, asyncio.Task] = {}

    def register(self, chat_id: str, ws: Any, client_caps: Dict[str, Any] | None = None) -> None:
        self._ws[chat_id] = ws
        self._state[chat_id] = StreamState()
        self._caps[chat_id] = dict(client_caps or {})

    def client_cap(self, chat_id: str, name: str) -> bool:
        """Whether the app connected for ``chat_id`` said (in its hello) it supports ``name``."""
        return bool(self._caps.get(chat_id, {}).get(name))

    def unregister(self, chat_id: str, ws: Any = None) -> None:
        # Guard the reconnect race: a stale connection's teardown must not drop
        # a newer connection that reused the same chat_id. Only remove when the
        # stored socket matches (or when no ws is supplied, e.g. explicit teardown).
        if ws is not None and self._ws.get(chat_id) is not ws:
            return
        self._ws.pop(chat_id, None)
        self._state.pop(chat_id, None)
        self._caps.pop(chat_id, None)
        self._pending.pop(chat_id, None)
        flusher = self._flushers.pop(chat_id, None)
        if flusher is not None and flusher is not _current_task():
            flusher.cancel()

    def is_connected(self, chat_id: str) -> bool:
        return chat_id in self._ws

    def count(self) -> int:
        return len(self._ws)

    def chat_ids(self) -> list[str]:
        return list(self._ws)

    def stream_state(self, chat_id: str) -> StreamState:
        return self._state.setdefault(chat_id, StreamState())

    async def send_delta(self, chat_id: str, text: str) -> None:
        """Send streamed reply text, grouped with what arrives in the next DELTA_GROUP_SECONDS.
        Any other frame to the same device sends the waiting text first, so order is kept."""
        if not text or chat_id not in self._ws:
            return
        if DELTA_GROUP_SECONDS <= 0:
            await self.send_frame(chat_id, P.assistant_delta(text))
            return
        self._pending.setdefault(chat_id, []).append(text)
        if chat_id not in self._flushers:
            self._flushers[chat_id] = asyncio.create_task(self._flush_later(chat_id))

    async def _flush_later(self, chat_id: str) -> None:
        try:
            await asyncio.sleep(DELTA_GROUP_SECONDS)
        except asyncio.CancelledError:
            return
        if self._flushers.get(chat_id) is _current_task():
            self._flushers.pop(chat_id, None)
        await self._send_pending(chat_id)

    async def flush(self, chat_id: str) -> None:
        """Send any grouped reply text now."""
        flusher = self._flushers.pop(chat_id, None)
        if flusher is not None and flusher is not _current_task():
            flusher.cancel()
        await self._send_pending(chat_id)

    async def _send_pending(self, chat_id: str) -> None:
        parts = self._pending.pop(chat_id, None)
        if parts:
            await self._send_now(chat_id, P.assistant_delta("".join(parts)))

    async def is_alive(self, chat_id: str, timeout: float | None = None) -> bool:
        """Whether the device's socket answers a WebSocket ping now. A socket that went quietly
        dead (phone asleep, network gone) stays registered until a send fails; this finds it,
        closes and forgets it, so a phone push is not skipped for glasses that are gone."""
        ws = self._ws.get(chat_id)
        if ws is None:
            return False
        ping = getattr(ws, "ping", None)
        if ping is None:
            return True
        try:
            waiter = await ping()
            await asyncio.wait_for(waiter, ALIVE_TIMEOUT_SECONDS if timeout is None else timeout)
            return True
        except Exception as e:
            log.debug("is_alive: %s did not answer a ping: %s", chat_id, e)
            with contextlib.suppress(Exception):
                await ws.close()
            self.unregister(chat_id, ws)
            return False

    async def send_frame(self, chat_id: str, frame: str) -> None:
        if self._pending.get(chat_id):
            await self.flush(chat_id)
        await self._send_now(chat_id, frame)

    async def _send_now(self, chat_id: str, frame: str) -> None:
        ws = self._ws.get(chat_id)
        if ws is None:
            log.debug("send_frame: no socket for %s", chat_id)
            return
        try:
            await ws.send(frame)
        except Exception as e:  # connection dropped mid-send
            log.debug("send_frame failed for %s: %s", chat_id, e)
            self.unregister(chat_id, ws)


def _current_task():
    try:
        return asyncio.current_task()
    except RuntimeError:
        return None
