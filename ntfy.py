"""Phone push through ntfy, for replies that finish while the glasses are not connected.

The G2 has no notification API and the app can't run while closed, so the bridge (which keeps
running) posts one ntfy message when a turn ends with no glasses socket. The phone's ntfy app
shows it, and the G2 mirrors phone notifications once that app is allowed in the Even app.

The text is a fixed line ("Reply ready", "Needs your approval", "Has a question for you"), so
nothing from a reply reaches the lock screen; ``EVENHUB_NTFY_STYLE=preview`` shows a reply's first
line instead.

Opt-in: nothing is sent unless ``EVENHUB_NTFY_URL`` and ``EVENHUB_NTFY_TOPIC`` are both set.
Publishing is one JSON POST (UTF-8 safe), so it works against any ntfy server. The token is a
publish-only access token from the Hermes env file; it is never logged.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import urlsplit

log = logging.getLogger("hermes-evenhub-bridge")

TITLE = "Hermes"
STYLES = ("short", "preview")
# What each kind of push says in the "short" style (and, for the two that need the wearer, always).
SHORT = {"reply": "Reply ready", "approval": "Needs your approval", "question": "Has a question for you"}
ATTENTION = {"approval", "question"}
MAX_BODY = 200
TIMEOUT = 5.0
PRIORITIES = ("min", "low", "default", "high", "max")
_WS = re.compile(r"\s+")
# Markdown the phone would show as noise; the glasses reply is plain text mostly, but not always.
_MD = re.compile(r"(\*\*|__|`+|^#{1,6}\s+|^>\s+|^[-*]\s+)", re.MULTILINE)


@dataclass
class NtfyConfig:
    url: str = ""
    topic: str = ""
    token: str = field(default="", repr=False)
    priority: str = "default"
    style: str = "short"  # "short": a fixed line, nothing from the reply; "preview": its first line

    @property
    def enabled(self) -> bool:
        return bool(self.url and self.topic)


def parse_priority(value: object | None) -> str:
    text = str(value or "").strip().lower()
    return text if text in PRIORITIES else "default"


def parse_style(value: object | None) -> str:
    text = str(value or "").strip().lower()
    return text if text in STYLES else "short"


def parse_url(value: object | None) -> str:
    """The server's base URL without a trailing slash; empty (disabled) unless http(s)."""
    text = str(value or "").strip().rstrip("/")
    parts = urlsplit(text)
    return text if parts.scheme in ("http", "https") and parts.netloc else ""


def parse_topic(value: object | None) -> str:
    text = str(value or "").strip()
    return text if re.fullmatch(r"[A-Za-z0-9_-]{1,64}", text) else ""


def preview(text: str, limit: int = MAX_BODY) -> str:
    """The first line of a reply that has words in it, plain and at most ``limit`` characters."""
    for line in str(text or "").splitlines():
        line = _WS.sub(" ", _MD.sub("", line)).strip()
        if line:
            return line if len(line) <= limit else line[: limit - 3].rstrip() + "..."
    return ""


def build_message(cfg: NtfyConfig, body: str, kind: str = "reply") -> dict:
    """The ntfy JSON for one push. A push that needs the wearer is at least `high` priority."""
    level = PRIORITIES.index(cfg.priority) + 1
    attention = kind in ATTENTION
    return {"topic": cfg.topic, "title": f"{TITLE} needs you" if attention else TITLE, "message": body,
            "priority": max(level, 4) if attention else level,
            "tags": ["raised_hand" if attention else "eyeglasses"]}


def _post(cfg: NtfyConfig, message: dict) -> None:
    request = urllib.request.Request(
        cfg.url, data=json.dumps(message).encode(), method="POST",
        headers={"Content-Type": "application/json"})
    if cfg.token:
        request.add_header("Authorization", f"Bearer {cfg.token}")
    with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
        response.read(1024)


class NtfyPusher:
    """Posts replies to ntfy. ``notify`` never raises: a push is best-effort."""

    def __init__(self, cfg: NtfyConfig, post: Callable[[NtfyConfig, dict], None] = _post):
        self._cfg = cfg
        self._post = post
        self._failed = False

    @property
    def enabled(self) -> bool:
        return self._cfg.enabled

    async def notify(self, kind: str = "reply", text: str = "") -> bool:
        """Push one message: ``kind`` is "reply" (``text`` is the finished reply), "approval" or
        "question". False when disabled, nothing to say, or the post failed."""
        if kind in ATTENTION or self._cfg.style == "short":
            body = SHORT.get(kind, "")
            if kind == "reply" and not text.strip():
                body = ""
        else:
            body = preview(text)
        if not self._cfg.enabled or not body:
            return False
        message = build_message(self._cfg, body, kind)
        try:
            await asyncio.get_running_loop().run_in_executor(None, self._post, self._cfg, message)
        except (urllib.error.URLError, OSError, ValueError) as e:
            # Say it once per outage, with the reason but never the request (it holds the token).
            if not self._failed:
                log.warning("ntfy push failed (%s); further failures are not logged until one works",
                            getattr(e, "reason", None) or type(e).__name__)
            self._failed = True
            return False
        self._failed = False
        log.info("phone push sent (%s)", kind)
        return True
