"""Glasses chats as gateway-client sessions (``EVENHUB_SESSION_MODE=gateway``).

The bridge talks to Hermes the way Desktop does (``gateway_link``): every chat the glasses start
is a canonical LOCAL session (``session.create``, source ``gui``), so the same chat continues on
Desktop with attachments, projects and branching, and both can watch a turn live. This module
maps the app's frames (docs/protocol.md) onto the gateway's methods and its event stream back
onto frames. Chats started on a messaging platform (old ``even_g2`` chats, Telegram, ...) open
read-only here.

No Hermes imports; storage reads (the chat list, history) come in as callables.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Awaitable, Callable

from . import protocol as P
from . import projects as PR
from .gateway_link import GatewayError, GatewayLink
from .model_picker import picker_providers, valid_model_arg
from .session_items import session_items
from .tool_labels import tool_label

log = logging.getLogger("hermes-evenhub-bridge")

# Creation labels of LOCAL (gateway-client) chats; anything else came from a messaging platform.
LOCAL_SOURCES = frozenset({"cli", "tui", "gui", "desktop", "oneshot", "tool", "acp", "local"})
SOURCE = "gui"  # the same policy a chat started on Desktop gets
# What the model is told about the glasses, per turn (`api_text`); the stored message stays the
# wearer's words, and turns typed on Desktop in the same chat don't carry it.
GLASSES_NOTE = ("[Sent from Even G2 smart glasses: a tiny display that shows plain text only. "
                "Keep the reply short; no markdown, tables or emoji.]\n\n")
LINK_WAIT_SECONDS = 15.0

READ_ONLY = "this chat is read-only here, start a new chat"
OFFLINE = "Hermes isn't reachable, try again soon"
SWITCH_FAILED = "couldn't open that chat"
NEW_FAILED = "couldn't start a new chat"
PROJECT_GONE = "that project has no folder here"
PROMPT_GONE = "that question already ended"
SEND_FAILED = "couldn't send that"
CONFIRM_ELSEWHERE = "confirm this model on your computer"
APPROVAL_TITLE = "Hermes wants to run"
APPROVAL_ORDER = ("once", "session", "always", "deny")
APPROVAL_LABELS = {"once": "Allow once", "session": "Allow for this chat",
                   "always": "Always allow", "deny": "Deny"}
SKIP_CHOICE = "skip"
BUSY_STATUSES = frozenset({"queued", "started"})
# A subagent in `subagent.list` that is not over yet; a process in `process.list` is `running`.
BACKGROUND_POLL_SECONDS = 5.0
# When the last child finishes, Hermes usually wakes itself with its result a moment later: wait
# for that turn before telling the glasses the chat is idle (they would flash "ready" and "(stopped)").
BACKGROUND_WAKE_SECONDS = 2.5
SUBAGENT_OVER = frozenset({"completed", "failed", "interrupted", "cancelled", "canceled", "error", "timeout"})
PROFILE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
DEFAULT_NAMES = frozenset({"default", "main"})
PROFILE_LIST_LIMIT = 200
PROFILE_HISTORY_ROWS = 60


# "/profile coding", and the ways a transcribed voice says it: "profile coding", "switch to
# profile coding", "use profile coding", "switch to coding profile", or just "profiles".
_PROFILE_LEAD = r"(?:/|(?:(?:switch|change|go)(?: to)?|use)\s+)?"
_NAME = r"([A-Za-z0-9][A-Za-z0-9_.-]{0,63})"
_PROFILE_WORD = re.compile(rf"{_PROFILE_LEAD}profiles?(?:\s+(?:to\s+)?{_NAME})?[.!?]?", re.I)
_PROFILE_NAME_FIRST = re.compile(rf"(?:switch|change|go) to\s+{_NAME}\s+profile[.!?]?", re.I)


def parse_profile_command(text: str) -> str | None:
    """The profile named by a profile command (``""`` to list them), or None for any other text."""
    line = text.strip()
    if len(line) > 80:
        return None
    match = _PROFILE_WORD.fullmatch(line) or _PROFILE_NAME_FIRST.fullmatch(line)
    return (match.group(1) or "").rstrip(".") if match else None


def default_state_path() -> Path:
    from .config import hermes_home
    return hermes_home() / "even_g2_state.json"


@dataclass
class Chat:
    """A session the bridge is attached to."""
    session_id: str
    subscription_id: str = ""
    generation: int = 0
    revision: int = 0
    running: bool = False
    pending: list[dict] = field(default_factory=list)
    # prompt id -> the card sent to the glasses, and what answering it needs.
    prompts: dict[str, dict] = field(default_factory=dict)
    prompt_meta: dict[str, dict] = field(default_factory=dict)
    # admission id -> the text the glasses sent, for the admissions this bridge submitted, in order.
    own: dict[str, str] = field(default_factory=dict)
    # Admissions whose output the glasses get: their own, and a turn they redirected into.
    mine: set[str] = field(default_factory=set)
    announced: set[str] = field(default_factory=set)
    foreign_seen: set[str] = field(default_factory=set)
    finished: set[str] = field(default_factory=set)
    streamed: dict[str, str] = field(default_factory=dict)
    # Admissions this device was told started (turn.start) whose turn.done is still owed.
    owed_done: bool = False
    # Subagents and background processes still running for this chat (the session itself is idle
    # when its turn ended after starting them), and the task that watches them finish.
    background: int = 0
    bg_task: asyncio.Task | None = None


class GatewaySessions:
    """The ``on_*`` handlers BridgeServer calls, for the gateway-client mode."""

    def __init__(
        self,
        registry,
        *,
        list_rows: Callable[[], list[dict]],
        read_history: Callable[[str], tuple[list[dict], bool]],
        transcribe: Callable[[bytes], str] | None = None,
        load_projects: Callable[..., list] = PR.load_projects,
        status=None,
        state_path: Path | None = None,
        hermes_bin: str | None = None,
        version: str = "",
        link: GatewayLink | None = None,
        notify: Callable[[str, str], Awaitable[bool]] | None = None,
    ):
        self._registry = registry
        # Called as notify(kind, text) when something happens in a chat no glasses are connected to
        # (ntfy push): kind is "reply", "approval" or "question".
        self._notify = notify
        self._notify_tasks: set[asyncio.Task] = set()
        self._list_rows = list_rows
        self._read_history = read_history
        self._transcribe = transcribe
        self._load_projects = load_projects
        self._status = status
        self._state_path = state_path or default_state_path()
        client = {"name": "even-g2", "kind": "mobile"}
        if version:
            client["version"] = version
        self._client = client
        self._link = link or GatewayLink(on_event=self._on_event, on_up=self._on_link_up,
                                         on_down=self._on_link_down, client=client,
                                         hermes_bin=hermes_bin)
        self._chats: dict[str, Chat] = {}
        # device -> the chat it has open
        self._session_by_chat: dict[str, str] = {}
        # The model new chats start on: the default profile's pick, and one per other profile.
        # It never touches a chat that already exists: each chat keeps its own model.
        self._model_pick: dict[str, str] = {}
        self._profile_pick: dict[str, dict[str, str]] = {}
        self._read_only: set[str] = set()
        # Hermes profiles (agents): device -> the profile its new chats start in (absent = the
        # gateway's own/default profile), and session -> the profile it lives in. Every request
        # about a session of another profile carries ``profile`` (a host-scoped ticket routes it,
        # as Desktop's profile switcher does).
        self._device_profile: dict[str, str] = {}
        self._profile_of: dict[str, str] = {}
        self._profile_read_only: set[str] = set()
        # profile name -> its home folder (``profiles.list``), where its own projects.db lives.
        self._profile_home: dict[str, str] = {}
        self._load_state()

    # ── lifecycle ────────────────────────────────────────────────────────────────────────────

    def start(self) -> None:
        self._link.start()

    async def stop(self) -> None:
        await self._link.stop()

    @property
    def link(self) -> GatewayLink:
        return self._link

    def _load_state(self) -> None:
        try:
            data = json.loads(self._state_path.read_text())
        except (OSError, ValueError):
            return
        devices = data.get("devices") if isinstance(data, dict) else None
        if isinstance(devices, dict):
            self._session_by_chat = {k: v for k, v in devices.items()
                                     if isinstance(k, str) and isinstance(v, str)}
        profiles = data.get("profiles") if isinstance(data, dict) else None
        if isinstance(profiles, dict):
            for key, target in (("devices", self._device_profile), ("sessions", self._profile_of)):
                found = profiles.get(key)
                if isinstance(found, dict):
                    target.update({k: v for k, v in found.items() if isinstance(k, str)
                                   and isinstance(v, str) and PROFILE_NAME.fullmatch(v)})
        pick = data.get("model") if isinstance(data, dict) else None
        if isinstance(pick, dict) and all(isinstance(pick.get(k), str) for k in ("model", "provider")):
            self._model_pick = {"model": pick["model"], "provider": pick["provider"]}
        picks = data.get("profile_models") if isinstance(data, dict) else None
        if isinstance(picks, dict):
            for name, one in picks.items():
                if (isinstance(name, str) and PROFILE_NAME.fullmatch(name) and isinstance(one, dict)
                        and all(isinstance(one.get(k), str) for k in ("model", "provider"))):
                    self._profile_pick[name] = {"model": one["model"], "provider": one["provider"]}

    def _save_state(self) -> None:
        data: dict[str, Any] = {"devices": self._session_by_chat}
        if self._device_profile or self._profile_of:
            held = set(self._session_by_chat.values()) | set(self._chats)
            self._profile_of = {k: v for k, v in self._profile_of.items() if k in held}
            data["profiles"] = {"devices": self._device_profile, "sessions": self._profile_of}
        if self._model_pick:
            data["model"] = self._model_pick
        if self._profile_pick:
            data["profile_models"] = self._profile_pick
        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._state_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(data))
            os.chmod(tmp, 0o600)
            os.replace(tmp, self._state_path)
        except OSError as e:
            log.debug("could not save bridge state: %s", e)

    # ── what hello.ok reports (server.py reads these) ────────────────────────────────────────

    caps_extra = {"gateway": True, "live": True, "profiles": True, "background": True}

    def _is_busy(self, chat_id: str) -> bool:
        chat = self._chat_for(chat_id)
        return bool(chat and (chat.running or self._own_waiting(chat)))

    def queued_messages(self, chat_id: str) -> list[str]:
        chat = self._chat_for(chat_id)
        return self._queue_texts(chat) if chat else []

    def pending_prompts(self, chat_id: str) -> list[dict]:
        chat = self._chat_for(chat_id)
        return list(chat.prompts.values()) if chat and self._renders_prompts(chat_id) else []

    def refresh_status(self) -> None:
        if self._status is not None:
            self._status.update(connected=self._registry.count())

    # ── helpers ──────────────────────────────────────────────────────────────────────────────

    def _chat_for(self, chat_id: str) -> Chat | None:
        sid = self._session_by_chat.get(chat_id)
        return self._chats.get(sid) if sid else None

    def _devices(self, sid: str) -> list[str]:
        return [d for d, s in self._session_by_chat.items() if s == sid and self._registry.is_connected(d)]

    def _live(self, device: str) -> bool:
        return self._registry.client_cap(device, "live")

    def _renders_prompts(self, device: str) -> bool:
        return self._registry.client_cap(device, "prompts")

    async def _send(self, device: str, frame: str) -> None:
        await self._registry.send_frame(device, frame)

    async def _to(self, sid: str, frame: str, *, live_only: bool = False) -> None:
        for device in self._devices(sid):
            if not live_only or self._live(device):
                await self._send(device, frame)

    async def _to_delta(self, sid: str, text: str, *, live_only: bool = False) -> None:
        """Streamed reply text: grouped by the registry so a reply is a few frames, not hundreds."""
        for device in self._devices(sid):
            if not live_only or self._live(device):
                await self._registry.send_delta(device, text)

    async def _ready(self, device: str) -> bool:
        if self._link.up or await self._link.wait_up(LINK_WAIT_SECONDS):
            return True
        await self._send(device, P.error(OFFLINE))
        return False

    async def _rpc(self, method: str, *, profile: str | None = None, **params) -> dict:
        """One gateway request. A session of another profile (or an explicit ``profile``) is
        addressed with ``profile`` so the gateway routes it to that agent."""
        profile = profile or self._profile_of.get(str(params.get("session_id") or ""))
        if profile:
            params["profile"] = profile
        return await self._link.rpc(method, **params)

    @staticmethod
    def _int(value: Any, default: int) -> int:
        return value if isinstance(value, int) and not isinstance(value, bool) else default

    def _in_flight(self, chat: Chat) -> bool:
        """A turn of this device (its own message, or one it redirected) has not finished."""
        return bool(self._own_waiting(chat)) or any(a not in chat.finished for a in chat.mine)

    def _own_waiting(self, chat: Chat) -> list[str]:
        """This bridge's admissions that have not finished, in the order they were sent."""
        live = {row.get("admission_id"): row.get("status") for row in chat.pending}
        return [aid for aid in chat.own if aid not in chat.finished
                and live.get(aid, "queued" if aid not in chat.announced else "started") in BUSY_STATUSES]

    def _queue_texts(self, chat: Chat) -> list[str]:
        return [chat.own[aid] for aid in self._own_waiting(chat) if aid not in chat.announced]

    def _adopt(self, chat: Chat, snapshot: dict) -> None:
        chat.subscription_id = str(snapshot.get("subscription_id") or chat.subscription_id)
        chat.generation = self._int(snapshot.get("execution_generation"), chat.generation)
        chat.revision = self._int(snapshot.get("revision"), chat.revision)
        chat.running = bool(snapshot.get("running"))
        pending = snapshot.get("pending")
        chat.pending = [r for r in pending if isinstance(r, dict)] if isinstance(pending, list) else []
        chat.prompts.clear()
        chat.prompt_meta.clear()
        for prompt in snapshot.get("prompts") or []:
            if isinstance(prompt, dict):
                self._remember_prompt(chat, prompt)

    # ── sessions ─────────────────────────────────────────────────────────────────────────────

    def _items(self, projects: list) -> list[dict]:
        rows = self._list_rows()
        self._read_only = {r["id"] for r in rows if isinstance(r.get("id"), str)
                           and r.get("source") not in LOCAL_SOURCES}
        items = session_items((), lambda _sid: None, rows,
                              (lambda row: PR.project_for(row, projects)) if projects else None)
        for item in items:
            if item["id"] in self._read_only:
                item["readonly"] = True
        return items

    async def _projects_of(self, profile: str | None) -> list:
        """The projects of a profile (None: the gateway's own); each profile has its own list."""
        loop = asyncio.get_running_loop()
        if not profile:
            return await loop.run_in_executor(None, self._load_projects)
        if profile not in self._profile_home:
            await self._profile_names()
        home = self._profile_home.get(profile)
        if not home:
            return []
        return await loop.run_in_executor(None, self._load_projects, home)

    async def _profile_rows(self, profile: str, scope: str) -> list[dict]:
        try:
            result = await self._rpc("session.list", profile=profile, scope=scope, picker=True,
                                     limit=PROFILE_LIST_LIMIT)
        except GatewayError as e:
            log.info("session.list (%s) for profile %s refused: %s", scope, profile, e.reason)
            return []
        return [r for r in result.get("sessions") or result.get("rows") or [] if isinstance(r, dict)]

    async def _profile_items(self, profile: str, projects: list | None = None) -> list[dict]:
        """The chat list of another profile, read through the gateway (its store is not ours).

        The stored feed omits every chat some client has open (it is in the live feed instead,
        gateway/session_listing.py), so both are read: a chat open on Desktop, or the one the
        glasses are in, would otherwise be missing from the list."""
        live, stored = await asyncio.gather(self._profile_rows(profile, "live"),
                                            self._profile_rows(profile, "stored"))
        rows, seen = [], set()
        for row in [*live, *stored]:
            sid = row.get("id") or row.get("session_id")
            if not isinstance(sid, str) or not sid or sid in seen:
                continue
            seen.add(sid)
            rows.append({"id": sid, "title": row.get("title"), "preview": row.get("preview"),
                         "last_active": row.get("last_active_at") or row.get("started_at"),
                         "started_at": row.get("started_at"), "source": row.get("source"),
                         "cwd": row.get("cwd"), "project_id": row.get("project_id")})
        items = session_items((), lambda _sid: None, rows,
                              (lambda row: PR.project_for(row, projects)) if projects else None)
        by_id = {r["id"]: r for r in rows}
        for item in items:
            self._profile_of[item["id"]] = profile
            if by_id[item["id"]].get("source") not in LOCAL_SOURCES | {None}:
                self._profile_read_only.add(item["id"])
                item["readonly"] = True
        return items

    async def on_sessions_list(self, chat_id: str) -> None:
        profile = self._device_profile.get(chat_id)
        if profile:
            projects = await self._projects_of(profile)
            items = await self._profile_items(profile, projects)
            await self._send(chat_id, P.sessions(
                items, self._session_by_chat.get(chat_id, ""),
                PR.project_rows(projects, items) if projects else None))
            return
        loop = asyncio.get_running_loop()
        projects = await loop.run_in_executor(None, self._load_projects)
        items = await loop.run_in_executor(None, self._items, projects)
        await self._send(chat_id, P.sessions(
            items, self._session_by_chat.get(chat_id, ""),
            PR.project_rows(projects, items) if projects else None))

    async def _profile_history(self, sid: str) -> tuple[list[dict], bool]:
        try:
            result = await self._rpc("session.transcript", session_id=sid,
                                     limit=PROFILE_HISTORY_ROWS, order="latest")
        except GatewayError as e:
            log.info("transcript of %s refused: %s", sid, e.reason)
            return [], False
        items = []
        for row in result.get("rows") or []:
            if not isinstance(row, dict) or row.get("role") not in ("user", "assistant"):
                continue
            text = row.get("text")
            if isinstance(text, str) and text.strip():
                items.append({"kind": row["role"], "text": text.strip()})
        return items, True

    async def _send_history(self, device: str, sid: str) -> None:
        loop = asyncio.get_running_loop()
        try:
            if sid in self._profile_of:
                items, ok = await self._profile_history(sid)
            else:
                items, ok = await loop.run_in_executor(None, self._read_history, sid)
        except Exception:
            log.exception("could not read history of %s", sid)
            items, ok = [], False
        await self._send(device, P.history(sid, items, ok=ok))

    def _is_read_only(self, sid: str) -> bool:
        if sid in self._profile_of:
            return sid in self._profile_read_only
        if sid in self._read_only:
            return True
        try:
            rows = self._list_rows()
        except Exception:
            return False
        row = next((r for r in rows if r.get("id") == sid), None)
        return bool(row) and row.get("source") not in LOCAL_SOURCES

    async def _attach(self, sid: str) -> Chat:
        chat = self._chats.get(sid)
        snapshot = await self._rpc("session.resume", session_id=sid, omit_messages=True)
        if chat is None:
            chat = self._chats[sid] = Chat(sid)
        self._adopt(chat, snapshot)
        return chat

    async def _leave(self, device: str, sid: str | None) -> None:
        """The device no longer shows ``sid``: drop this device's queue there, and detach when no
        other device holds it."""
        chat = self._chats.get(sid or "")
        if chat is None:
            return
        await self._cancel_own_queued(chat)
        if any(d != device and s == sid for d, s in self._session_by_chat.items()):
            return
        self._chats.pop(chat.session_id, None)
        if chat.subscription_id and self._link.up:
            with contextlib.suppress(GatewayError):
                await self._rpc("session.detach", session_id=chat.session_id,
                                     subscription_id=chat.subscription_id)

    async def on_sessions_switch(self, chat_id: str, target_id: str) -> None:
        previous = self._session_by_chat.get(chat_id)
        if self._device_profile.get(chat_id) and target_id not in self._profile_of:
            self._profile_of[target_id] = self._device_profile[chat_id]
        read_only = await asyncio.get_running_loop().run_in_executor(None, self._is_read_only, target_id)
        if not read_only:
            if not await self._ready(chat_id):
                await self._send(chat_id, P.history(target_id, [], ok=False))
                return
            try:
                chat = await self._attach(target_id)
            except GatewayError as e:
                log.info("switch to %s refused: %s", target_id, e.reason)
                await self._send(chat_id, P.error(SWITCH_FAILED))
                await self._send(chat_id, P.history(target_id, [], ok=False))
                return
        if previous != target_id:
            if previous:
                await self._leave(chat_id, previous)
            if not read_only:
                await self._send(chat_id, P.queue([]))
        self._session_by_chat[chat_id] = target_id
        self._save_state()
        await self._send(chat_id, P.active(target_id))
        await self._send_history(chat_id, target_id)
        if not read_only:
            if previous == target_id:
                await self._send(chat_id, P.queue(self._queue_texts(chat)))
            for prompt in chat.prompts.values():
                await self._show_prompt(chat_id, prompt)
            # A chat opened while its subagents still run is not idle, whatever its history says.
            await self._check_background(chat, force=True)

    async def on_sessions_new(self, chat_id: str, project: str | None = None) -> None:
        params: dict[str, Any] = {"request_id": uuid.uuid4().hex, "source": SOURCE,
                                  "client": self._client}
        profile = self._device_profile.get(chat_id)
        if project:
            projects = await self._projects_of(profile)
            info = next((p for p in projects if p.id == project), None)
            folder = PR.usable_dir(info.path) if info else None
            if folder is None:
                await self._send(chat_id, P.error(PROJECT_GONE))
                return
            params.update(cwd=folder, cwd_explicit=True, project_id=project)
        if not await self._ready(chat_id):
            return
        sid = await self._create(params, profile)
        if sid is None:
            await self._send(chat_id, P.error(NEW_FAILED))
            return
        previous = self._session_by_chat.get(chat_id)
        if previous and previous != sid:
            await self._leave(chat_id, previous)
        self._session_by_chat[chat_id] = sid
        self._save_state()
        await self._send(chat_id, P.queue([]))
        await self._send(chat_id, P.active(sid))
        await self.on_sessions_list(chat_id)
        await self._send(chat_id, P.history(sid, []))

    def _pick_for(self, profile: str | None) -> dict[str, str]:
        """The model a new chat in ``profile`` starts on (empty: that profile's own default)."""
        return self._profile_pick.get(profile, {}) if profile else self._model_pick

    async def _create(self, params: dict, profile: str | None = None) -> str | None:
        pick = self._pick_for(profile)
        attempts = [{**params, **pick}] if pick else []
        attempts.append(params)
        for attempt in attempts:
            try:
                snapshot = await self._rpc("session.create", profile=profile, **attempt)
            except GatewayError as e:
                # The glasses' last model may be gone: a chat on the profile default still helps.
                log.info("session.create refused: %s", e.reason)
                continue
            sid = snapshot.get("session_id")
            if isinstance(sid, str) and sid:
                if profile:
                    self._profile_of[sid] = profile
                    self._profile_read_only.discard(sid)
                chat = self._chats[sid] = Chat(sid)
                self._adopt(chat, snapshot)
                return sid
        return None

    # ── profiles ─────────────────────────────────────────────────────────────────────────────

    async def _profile_names(self) -> list[str] | None:
        try:
            result = await self._rpc("profiles.list", include_sessions=False)
        except GatewayError as e:
            log.info("profiles.list refused: %s", e.reason)
            return None
        rows = [r for r in result.get("profiles") or [] if isinstance(r, dict)]
        for r in rows:
            if isinstance(r.get("name"), str) and isinstance(r.get("path"), str) and r["path"]:
                self._profile_home[r["name"]] = r["path"]
        names = [r["name"] for r in rows if isinstance(r.get("name"), str)
                 and not r.get("is_default")]
        return ["default"] + sorted(names)

    async def _say(self, chat_id: str, text: str, mode: str | None, said: str) -> None:
        """Answer a bridge command as a one-line assistant reply (no model turn)."""
        if mode in ("queue", "now"):
            await self._send(chat_id, P.turn_start(said))
        await self._send(chat_id, P.assistant_delta(text))
        await self._send(chat_id, P.turn_done())

    def _current_profile(self, chat_id: str) -> str:
        return self._device_profile.get(chat_id) or "default"

    async def on_profiles_list(self, chat_id: str) -> None:
        """The profile picker's rows (``profiles``)."""
        names = await self._profile_names() if await self._ready(chat_id) else None
        await self._send(chat_id, P.profiles(self._current_profile(chat_id), names or []))

    async def on_profile_set(self, chat_id: str, name: str, new_chat: bool = True) -> None:
        """The picker's choice. By default a new chat in that profile (answered by ``profile``,
        after the ``active`` / ``sessions`` / ``history`` of the new chat). With ``new_chat``
        False the device only changes profile: ``sessions`` lists that profile's chats, then
        ``profile``; the wearer opens one or starts a new one."""
        if not await self._ready(chat_id):
            await self._send(chat_id, P.profile_result(False, OFFLINE, self._current_profile(chat_id)))
            return
        ok, text = await self._switch_profile(chat_id, name, new_chat)
        await self._send(chat_id, P.profile_result(ok, text, self._current_profile(chat_id)))

    async def _switch_profile(self, chat_id: str, arg: str, new_chat: bool = True) -> tuple[bool, str]:
        """Point the device at a profile, and start a new chat there unless ``new_chat`` is False;
        ``(ok, what to tell the wearer)``."""
        current = self._current_profile(chat_id)
        names = await self._profile_names()
        if names is None:
            return False, "Couldn't read the profile list."
        listing = ", ".join(n + (" (current)" if n == current else "") for n in names)
        wanted = next((n for n in names if n.lower() == arg.lower()), None)
        if wanted is None and arg.lower() in DEFAULT_NAMES:
            wanted = "default"
        if wanted is None or not (wanted == "default" or PROFILE_NAME.fullmatch(wanted)):
            return False, f"No profile named {arg[:40]}. Profiles: {listing}."
        before = self._session_by_chat.get(chat_id)
        if wanted == "default":
            self._device_profile.pop(chat_id, None)
        else:
            self._device_profile[chat_id] = wanted
        if not new_chat:
            self._save_state()
            await self.on_sessions_list(chat_id)
            return True, f"Now on profile {wanted}."
        await self.on_sessions_new(chat_id)
        sid = self._session_by_chat.get(chat_id)
        if sid == before or (wanted != "default" and self._profile_of.get(sid or "") != wanted):
            # No new chat started there: keep the device on the profile it was on.
            if current == "default":
                self._device_profile.pop(chat_id, None)
            else:
                self._device_profile[chat_id] = current
            self._save_state()
            return False, f"Couldn't start a chat in {wanted}."
        self._save_state()
        return True, f"Now on profile {wanted}. New chat started."

    async def _profile_command(self, chat_id: str, arg: str, said: str, mode: str | None) -> None:
        """``/profile`` lists the agents; ``/profile <name>`` starts a new chat in that one."""
        if not await self._ready(chat_id):
            return
        if arg:
            _, text = await self._switch_profile(chat_id, arg)
            await self._say(chat_id, text, mode, said)
            return
        names = await self._profile_names()
        if names is None:
            await self._say(chat_id, "Couldn't read the profile list.", mode, said)
            return
        current = self._current_profile(chat_id)
        listing = ", ".join(n + (" (current)" if n == current else "") for n in names)
        await self._say(chat_id, f"Profiles: {listing}. Say /profile and a name to switch.",
                        mode, said)

    # ── messages, queue and stop ─────────────────────────────────────────────────────────────

    async def _active_chat(self, chat_id: str) -> Chat | None:
        """The device's chat, attached; a device with none gets a new one (as the route did)."""
        sid = self._session_by_chat.get(chat_id)
        if sid and sid in self._chats:
            return self._chats[sid]
        if sid:
            try:
                return await self._attach(sid)
            except GatewayError:
                pass
        sid = await self._create({"request_id": uuid.uuid4().hex, "source": SOURCE,
                                  "client": self._client}, self._device_profile.get(chat_id))
        if sid is None:
            return None
        self._session_by_chat[chat_id] = sid
        self._save_state()
        await self._send(chat_id, P.active(sid))
        return self._chats[sid]

    async def on_text(self, chat_id: str, text: str, mode: str | None = None) -> None:
        argument = parse_profile_command(text)
        if argument is not None:
            await self._profile_command(chat_id, argument, text, mode)
            return
        sid = self._session_by_chat.get(chat_id)
        if sid and await asyncio.get_running_loop().run_in_executor(None, self._is_read_only, sid):
            await self._send(chat_id, P.error(READ_ONLY))
            return
        if not await self._ready(chat_id):
            return
        chat = await self._active_chat(chat_id)
        if chat is None:
            await self._send(chat_id, P.error(NEW_FAILED))
            return
        try:
            if await self._answer_pending_clarify(chat, text):
                if mode in ("queue", "now"):
                    await self._send(chat_id, P.turn_start(text))
                return
            busy = chat.running or bool(self._own_waiting(chat))
            if mode == "now" and busy:
                await self._send_now(chat_id, chat, text)
            elif mode in ("queue", "now"):
                await self._submit(chat_id, chat, text, start="queued" if busy else "announce")
            elif busy:
                await self._send_legacy_busy(chat_id, chat, text)
            else:
                await self._submit(chat_id, chat, text, start="shown")
        except GatewayError as e:
            log.info("send to %s failed: %s", chat.session_id, e.reason)
            await self._send(chat_id, P.error(SEND_FAILED))
            await self._send(chat_id, P.queue(self._queue_texts(chat)))

    async def _submit(self, device: str, chat: Chat, text: str, *, start: str) -> str:
        """``start``: ``announce`` tells the app the message runs now (turn.start); ``shown`` means
        the app already put it in the thread (a plain send); ``queued`` waits in the app's queue
        and is announced when it starts."""
        receipt = await self._rpc(
            "prompt.submit", session_id=chat.session_id, submission_id=uuid.uuid4().hex,
            text=text, api_text=GLASSES_NOTE + text)
        aid = str(receipt.get("admission_id") or "")
        chat.own[aid] = text
        chat.mine.add(aid)
        chat.owed_done = True
        if start != "queued":
            chat.announced.add(aid)
            chat.running = True
            if start == "announce":
                await self._to(chat.session_id, P.turn_start(text))
        await self._to(chat.session_id, P.queue(self._queue_texts(chat)))
        return aid

    def _running_admission(self, chat: Chat) -> str | None:
        return next((r.get("admission_id") for r in chat.pending if r.get("status") == "started"), None)

    async def _send_now(self, device: str, chat: Chat, text: str) -> None:
        """Ahead of everything waiting, Desktop's queue included: the running turn takes the
        message as a redirect (its model call restarts with it; during a tool it is delivered
        after the tool), the same thing Desktop does when you type while Hermes answers."""
        if chat.running:
            try:
                result = await self._rpc("session.redirect", session_id=chat.session_id,
                                              text=text, execution_generation=chat.generation)
            except GatewayError as e:
                result = {"status": "rejected", "reason": e.reason}
            if result.get("status") in ("redirected", "queued"):
                running = self._running_admission(chat)
                if running:
                    chat.mine.add(running)
                    chat.announced.add(running)
                    # What streams next answers the new message: the final is measured from here.
                    chat.streamed.pop(running, None)
                chat.owed_done = True
                await self._to(chat.session_id, P.queue(self._queue_texts(chat)))
                await self._to(chat.session_id, P.turn_start(text))
                return
        # No live turn to take it: run it next, ahead of this device's own queue.
        waiting = [(aid, chat.own[aid]) for aid in self._own_waiting(chat) if aid not in chat.announced]
        for aid, _ in waiting:
            with contextlib.suppress(GatewayError):
                await self._rpc("prompt.cancel", session_id=chat.session_id, admission_id=aid)
            chat.own.pop(aid, None)
            chat.mine.discard(aid)
        await self._submit(device, chat, text, start="queued")
        for _, queued_text in waiting:
            await self._submit(device, chat, queued_text, start="queued")
        if chat.running:
            with contextlib.suppress(GatewayError):
                await self._rpc("session.interrupt", session_id=chat.session_id,
                                     execution_generation=chat.generation)

    async def _send_legacy_busy(self, device: str, chat: Chat, text: str) -> None:
        """An app without the queue: the chat's busy setting decides, as on Desktop."""
        mode = "interrupt"
        with contextlib.suppress(GatewayError):
            mode = str((await self._rpc("config.get", session_id=chat.session_id,
                                              key="busy")).get("value") or mode)
        if mode in ("steer", "interrupt") and chat.running:
            verb = "session.steer" if mode == "steer" else "session.redirect"
            try:
                result = await self._rpc(verb, session_id=chat.session_id, text=text,
                                              execution_generation=chat.generation)
            except GatewayError:
                result = {}
            if result.get("status") in ("redirected", "queued"):
                running = self._running_admission(chat)
                if running:
                    chat.mine.add(running)
                    chat.announced.add(running)
                    # What streams next answers the new message: the final is measured from here.
                    chat.streamed.pop(running, None)
                chat.owed_done = True
                return
        # The app showed it in the thread already (it can't queue).
        await self._submit(device, chat, text, start="shown")

    async def _cancel_own_queued(self, chat: Chat) -> None:
        for aid in [a for a in self._own_waiting(chat) if a not in chat.announced]:
            with contextlib.suppress(GatewayError):
                await self._rpc("prompt.cancel", session_id=chat.session_id, admission_id=aid)
            chat.own.pop(aid, None)
            chat.mine.discard(aid)

    async def on_stop(self, chat_id: str) -> None:
        chat = self._chat_for(chat_id)
        if chat is None or not self._link.up:
            await self._send(chat_id, P.queue([]))
            return
        await self._cancel_own_queued(chat)
        await self._to(chat.session_id, P.queue([]))
        if chat.running:
            with contextlib.suppress(GatewayError):
                # A person's Stop: the turn stops and nothing queued rolls on by itself.
                await self._rpc("session.interrupt", session_id=chat.session_id,
                                     execution_generation=chat.generation, hold_queue=True)

    async def on_queue_now(self, chat_id: str) -> None:
        """A message queued by accident: the most recently queued one runs next instead of
        waiting its turn. Its admission is cancelled and the text goes through the same path a
        `text` with mode "now" takes: the running turn takes it as a redirect, or, with nothing
        running, it is resubmitted ahead of the rest of the queue."""
        chat = self._chat_for(chat_id)
        if chat is None or not self._link.up:
            return
        waiting = [(aid, chat.own[aid]) for aid in self._own_waiting(chat)
                   if aid not in chat.announced]
        if not waiting:
            return
        aid, text = waiting[-1]
        with contextlib.suppress(GatewayError):
            await self._rpc("prompt.cancel", session_id=chat.session_id, admission_id=aid)
        chat.own.pop(aid, None)
        chat.mine.discard(aid)
        await self._send_now(chat_id, chat, text)

    # ── prompts ──────────────────────────────────────────────────────────────────────────────

    def _remember_prompt(self, chat: Chat, data: dict) -> dict | None:
        pid = data.get("prompt_id")
        if not isinstance(pid, str) or not pid:
            return None
        generation = self._int(data.get("execution_generation"), chat.generation)
        if data.get("kind") == "approval":
            offered = [c for c in data.get("choices") or [] if isinstance(c, str)]
            choices = [{"id": c, "label": APPROVAL_LABELS[c]} for c in APPROVAL_ORDER if c in offered]
            text = str(data.get("command") or "")
            if data.get("description"):
                text += f"\n\nWhy: {data['description']}"
            card = P.prompt(pid, "approval", APPROVAL_TITLE, text, choices)
            meta = {"kind": "approval", "generation": generation}
        else:
            rows = [{"id": str(i), "label": str(c)} for i, c in enumerate(data.get("choices") or [], 1)]
            card = P.prompt(pid, "clarify", str(data.get("question") or ""), "", rows,
                            other=True, can_skip=True)
            meta = {"kind": "clarify", "generation": generation,
                    "labels": {r["id"]: r["label"] for r in rows},
                    "multi": bool(data.get("multi_select"))}
        chat.prompts[pid] = card
        chat.prompt_meta[pid] = meta
        return card

    async def _show_prompt(self, device: str, card: dict) -> None:
        if self._renders_prompts(device):
            await self._send(device, P.prompt_frame(card))
        elif card["kind"] == "clarify":
            options = "; ".join(f"{c['id']}. {c['label']}" for c in card["choices"])
            await self._send(device, P.assistant_delta(
                f"\n\n{card['title']}" + (f" ({options})" if options else "")))
        else:
            await self._send(device, P.assistant_delta(
                f"\n\nHermes wants to run: {card['text']}\nApprove it on your computer."))

    async def _end_prompt(self, chat: Chat, pid: str) -> None:
        chat.prompts.pop(pid, None)
        chat.prompt_meta.pop(pid, None)
        await self._to(chat.session_id, P.prompt_done(pid))

    async def _respond(self, chat: Chat, pid: str, answer: str) -> bool:
        meta = chat.prompt_meta.get(pid)
        if meta is None:
            return False
        method, key = (("approval.respond", "choice") if meta["kind"] == "approval"
                       else ("clarify.respond", "answer"))
        try:
            result = await self._rpc(method, session_id=chat.session_id,
                                          execution_generation=meta["generation"],
                                          prompt_id=pid, **{key: answer})
        except GatewayError as e:
            log.info("%s for %s refused: %s", method, pid, e.reason)
            return False
        return result.get("status") != "already_resolved"

    async def on_prompt_reply(self, chat_id: str, pid: str, *, choice: str | None = None,
                              text: str | None = None) -> None:
        chat = self._chat_for(chat_id)
        meta = chat.prompt_meta.get(pid) if chat else None
        if chat is None or meta is None:
            await self._send(chat_id, P.prompt_done(pid))
            await self._send(chat_id, P.error(PROMPT_GONE))
            return
        answer = None
        if meta["kind"] == "approval":
            if choice not in {c["id"] for c in chat.prompts[pid]["choices"]}:
                # Only a row the card offered answers it (a spoken reply can't approve).
                await self._send(chat_id, P.error("bad message"))
                return
            answer = choice
        elif text is not None:
            answer = text.strip() or None
        elif choice == SKIP_CHOICE:
            answer = ""
        elif choice in meta["labels"]:
            label = meta["labels"][choice]
            answer = json.dumps([label], ensure_ascii=False) if meta["multi"] else label
        ok = answer is not None and await self._respond(chat, pid, answer)
        await self._end_prompt(chat, pid)
        if not ok:
            await self._send(chat_id, P.error(PROMPT_GONE))

    async def _answer_pending_clarify(self, chat: Chat, text: str) -> bool:
        """A message spoken while Hermes waits on a question answers it (a number or a label picks
        that option) instead of queuing behind the turn that is waiting for it."""
        pid = next((p for p, m in chat.prompt_meta.items() if m["kind"] == "clarify"), None)
        if pid is None:
            return False
        meta = chat.prompt_meta[pid]
        answer = text.strip()
        by_label = {label.lower(): label for label in meta["labels"].values()}
        answer = meta["labels"].get(answer) or by_label.get(answer.lower()) or answer
        if meta["multi"] and answer in meta["labels"].values():
            answer = json.dumps([answer], ensure_ascii=False)
        if not await self._respond(chat, pid, answer):
            return False
        await self._end_prompt(chat, pid)
        return True

    # ── models ───────────────────────────────────────────────────────────────────────────────

    async def on_models_list(self, chat_id: str) -> None:
        """The picker's rows. The pick is for new chats, so the current model shown is the one a
        new chat starts on, whatever chat is open."""
        if not await self._ready(chat_id):
            await self._send(chat_id, P.models("", "", [], note=OFFLINE))
            return
        profile = self._device_profile.get(chat_id)
        try:
            payload = await self._rpc("model.options", timeout=60, profile=profile)
        except GatewayError as e:
            await self._send(chat_id, P.models("", "", [], note=f"no model list ({e.reason})"))
            return
        current_model = str(payload.get("model") or "")
        current_provider = str(payload.get("provider") or "")
        pick = self._pick_for(profile)
        if pick:
            current_model, current_provider = pick["model"], pick["provider"]
        providers = payload.get("providers")
        if pick:
            # The gateway marks its own default as current; the pick replaces it.
            providers = [{**p, "is_current": False} for p in providers or [] if isinstance(p, dict)]
        rows = picker_providers(providers, current_model, current_provider)
        await self._send(chat_id, P.models(current_model, current_provider, rows))

    async def on_model_set(self, chat_id: str, provider: str, model: str) -> None:
        """Choose the model new chats start on. Chats that already exist keep their own."""
        provider, model = provider.strip(), model.strip()
        if not (valid_model_arg(provider) and valid_model_arg(model)):
            await self._send(chat_id, P.model_result(False, "invalid model"))
            return
        if not await self._ready(chat_id):
            await self._send(chat_id, P.model_result(False, OFFLINE))
            return
        pick = {"model": model, "provider": provider}
        profile = self._device_profile.get(chat_id)
        if profile:
            self._profile_pick[profile] = pick
        else:
            self._model_pick = pick
        self._save_state()
        await self._send(chat_id, P.model_result(True, f"New chats use {model}."))

    # ── voice ────────────────────────────────────────────────────────────────────────────────

    async def on_audio(self, chat_id: str, pcm: bytes) -> None:
        if self._status is not None:
            self._status.update(mic="transcribing")
        try:
            if self._transcribe is None:
                raise RuntimeError("no transcriber")
            text = await asyncio.get_running_loop().run_in_executor(None, self._transcribe, pcm)
        except Exception:
            log.exception("transcription failed for %s", chat_id)
            await self._send(chat_id, P.error("couldn't transcribe that, tap to try again"))
            return
        finally:
            if self._status is not None:
                self._status.update(mic="idle")
        await self._send(chat_id, P.transcript(text))

    # ── the gateway's event stream ───────────────────────────────────────────────────────────

    async def _on_link_up(self) -> None:
        """A (re)connect: attach every chat a device has open again; what streamed while the link
        was down is reloaded as history."""
        held = set(self._chats) | set(self._session_by_chat.values())
        loop = asyncio.get_running_loop()
        for sid in held:
            if await loop.run_in_executor(None, self._is_read_only, sid):
                continue
            old = self._chats.get(sid)
            try:
                chat = await self._attach(sid)
            except GatewayError as e:
                log.info("could not re-attach %s: %s", sid, e.reason)
                self._chats.pop(sid, None)
                continue
            if old is None:
                continue
            chat.streamed.clear()
            for device in self._devices(sid):
                await self._send_history(device, sid)
                for card in chat.prompts.values():
                    await self._show_prompt(device, card)
            await self._settle(chat)

    async def _on_link_down(self) -> None:
        for chat in self._chats.values():
            chat.running = False

    async def _on_event(self, event: dict) -> None:
        sid = event.get("session_id")
        chat = self._chats.get(sid) if isinstance(sid, str) else None
        if chat is None:
            return
        kind = event.get("type")
        payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
        generation = event.get("execution_generation", payload.get("execution_generation"))
        if isinstance(generation, int) and generation >= chat.generation:
            chat.generation = generation
        aid = event.get("admission_id")
        aid = aid if isinstance(aid, str) else None
        if kind in ("session.info", "session.updated"):
            if isinstance(payload.get("revision"), int) and payload["revision"] > chat.revision:
                chat.revision = payload["revision"]
            if kind == "session.info" and isinstance(payload.get("pending"), list):
                chat.pending = [r for r in payload["pending"] if isinstance(r, dict)]
                chat.running = any(r.get("status") == "started" for r in chat.pending)
                await self._settle(chat)
            return
        if kind == "session.replay_gap":
            await self._attach(sid)
            chat.streamed.clear()
            for device in self._devices(sid):
                await self._send_history(device, sid)
            await self._settle(chat)
            return
        if kind in ("subagent.spawn_requested", "subagent.start", "subagent.complete"):
            # No admission: a child finishing is the only sign the session has less to do.
            if self._devices(sid):
                # A task: the check may wait for Hermes's wake-up turn, whose events must not queue
                # behind it.
                task = asyncio.create_task(self._check_background(chat))
                self._notify_tasks.add(task)
                task.add_done_callback(self._notify_tasks.discard)
            return
        if kind in ("approval.request", "clarify.request"):
            card = self._remember_prompt(chat, payload)
            if card is not None:
                for device in self._devices(sid):
                    await self._show_prompt(device, card)
                self._push(sid, "approval" if kind == "approval.request" else "question")
            return
        if kind in ("approval.settled", "clarify.settled"):
            pid = payload.get("prompt_id")
            if isinstance(pid, str) and pid in chat.prompts:
                await self._end_prompt(chat, pid)
            return
        if kind not in ("message.delta", "message.interim", "message.complete", "tool.start",
                        "tool.complete") or aid is None:
            return
        chat.running = kind != "message.complete"
        await self._started(chat, aid)
        live_only = aid not in chat.mine
        if live_only and aid not in chat.foreign_seen:
            return
        if kind == "message.delta":
            text = payload.get("text") if isinstance(payload.get("text"), str) else ""
            if text:
                chat.streamed[aid] = chat.streamed.get(aid, "") + text
                await self._to_delta(sid, text, live_only=live_only)
        elif kind == "message.interim":
            text = payload.get("text") if isinstance(payload.get("text"), str) else ""
            chat.streamed.pop(aid, None)
            if not payload.get("already_streamed") and text.strip():
                await self._to(sid, P.assistant_delta(text + "\n\n"), live_only=live_only)
        elif kind == "tool.start":
            chat.streamed.pop(aid, None)
            name = str(payload.get("tool_name") or payload.get("name") or "tool")
            await self._to(sid, P.tool_start(name, label=tool_label(name, payload.get("args"))),
                           live_only=live_only)
        elif kind == "tool.complete":
            name = str(payload.get("tool_name") or payload.get("name") or "tool")
            await self._to(sid, P.tool_end(name, ok=payload.get("is_error") is not True),
                           live_only=live_only)
        else:
            remainder = self._final_remainder(chat, aid, payload)
            if remainder:
                await self._to(sid, P.assistant_delta(remainder), live_only=live_only)
            chat.finished.add(aid)
            self._push(sid, "reply", payload)
            await self._finished(chat, aid)

    def _push(self, sid: str, kind: str, payload: dict | None = None) -> None:
        """Phone push for something that happened in a chat while no glasses are connected to it."""
        text = ""
        if kind == "reply":
            payload = payload or {}
            text = payload.get("text") if isinstance(payload.get("text"), str) else ""
            if not text.strip() or payload.get("outcome") in ("cancelled", "interrupted"):
                return
        if self._notify is None:
            return
        task = asyncio.create_task(self._notify_unless_watching(self._devices(sid), kind, text))
        self._notify_tasks.add(task)
        task.add_done_callback(self._notify_tasks.discard)

    async def _notify_unless_watching(self, devices: list[str], kind: str, text: str) -> None:
        """Skip the phone push only for glasses whose socket still answers: one that died
        quietly stays registered until a send fails, and would otherwise swallow the push."""
        for device in devices:
            if await self._registry.is_alive(device):
                return
        await self._notify(kind, text)

    @staticmethod
    def _final_remainder(chat: Chat, aid: str, payload: dict) -> str:
        """The part of the settled reply the glasses have not been shown (exactly once)."""
        text = payload.get("text") if isinstance(payload.get("text"), str) else ""
        streamed = chat.streamed.pop(aid, "")
        if not text:
            return ""
        if text.startswith(streamed):
            return text[len(streamed):]
        if streamed.rstrip().endswith(text.strip()):
            # The final is the last segment already streamed (after a tool, or a redirect).
            return ""
        if text.strip() == streamed.strip() or payload.get("response_reused") is True \
                or payload.get("outcome") in ("cancelled", "interrupted"):
            return ""
        return "\n\n" + text

    async def _started(self, chat: Chat, aid: str) -> None:
        """The first sign of an admission running: announce it to the glasses once."""
        if aid in chat.own:
            if aid not in chat.announced:
                chat.announced.add(aid)
                await self._to(chat.session_id, P.queue(self._queue_texts(chat)))
                await self._to(chat.session_id, P.turn_start(chat.own[aid]))
            return
        if aid in chat.mine or aid in chat.foreign_seen:
            return
        chat.foreign_seen.add(aid)
        row = next((r for r in chat.pending if r.get("admission_id") == aid), {})
        text = row.get("text") if isinstance(row.get("text"), str) and row.get("display_kind") != "hidden" else ""
        client = row.get("client") if isinstance(row.get("client"), dict) else {}
        origin = "hermes" if row.get("automation") else str(client.get("kind") or client.get("name") or "desktop")
        for device in self._devices(chat.session_id):
            if self._live(device):
                chat.owed_done = True
                await self._send(device, P.turn_start(text, origin))

    async def _settle(self, chat: Chat) -> None:
        """After the pending rows changed: announce this device's message that started, and end
        the turn the glasses wait on once nothing of theirs is left."""
        for row in chat.pending:
            aid = row.get("admission_id")
            if aid in chat.own and row.get("status") == "started":
                await self._started(chat, aid)
        if not chat.running and not self._in_flight(chat):
            await self._turn_over(chat)

    async def _finished(self, chat: Chat, aid: str) -> None:
        if aid not in chat.mine:
            # Someone else's turn on this chat: live apps got it streamed; the others reload it.
            for device in self._devices(chat.session_id):
                if not self._live(device):
                    await self._send_history(device, chat.session_id)
        if not self._in_flight(chat):
            await self._turn_over(chat)

    async def _turn_over(self, chat: Chat) -> None:
        if not chat.owed_done:
            return
        chat.owed_done = False
        chat.running = False
        for pid in list(chat.prompts):
            await self._end_prompt(chat, pid)
        for aid in list(chat.own):
            if aid in chat.finished or aid in chat.announced:
                chat.own.pop(aid, None)
        chat.mine.clear()
        chat.finished.clear()
        # Before turn.done: a turn that ended after starting a subagent is not "ready" for the glasses.
        await self._check_background(chat, wait=False)
        for device in self._devices(chat.session_id):
            await self.on_sessions_list(device)
            await self._send(device, P.turn_done())

    # ── background work ──────────────────────────────────────────────────────────────────────

    async def _background_count(self, chat: Chat) -> int | None:
        """Running subagents + background processes of the chat, or None when the gateway can't say."""
        sid = chat.session_id
        try:
            agents = await self._rpc("subagent.list", session_id=sid)
            procs = await self._rpc("process.list", session_id=sid)
        except GatewayError as e:
            log.debug("background check of %s failed: %s", sid, e.reason)
            return None
        count = 0
        for row in agents.get("subagents") or []:
            if isinstance(row, dict) and str(row.get("status") or "running") not in SUBAGENT_OVER:
                count += 1
        for row in procs.get("processes") or []:
            if isinstance(row, dict) and str(row.get("status") or "running") == "running":
                count += 1
        return count

    async def _check_background(self, chat: Chat, *, force: bool = False, wait: bool = True) -> None:
        """Tell the glasses when the count of background work changes, and keep watching while
        there is any: Hermes ends a turn right after starting it, and nothing says when it ends."""
        count = await self._background_count(chat)
        if count is None:
            return
        if count == 0 and chat.background and wait and not force:
            await asyncio.sleep(BACKGROUND_WAKE_SECONDS)
            if chat.running or any(r.get("status") in BUSY_STATUSES for r in chat.pending):
                return  # Hermes woke up: that turn's turn.done reports the count again
            count = await self._background_count(chat)
            if count is None:
                return
        if count != chat.background or force:
            chat.background = count
            for device in self._devices(chat.session_id):
                if self._registry.client_cap(device, "background"):
                    await self._send(device, P.background(count))
        if count and (chat.bg_task is None or chat.bg_task.done()):
            chat.bg_task = asyncio.create_task(self._watch_background(chat))

    async def _watch_background(self, chat: Chat) -> None:
        while self._chats.get(chat.session_id) is chat and chat.background:
            await asyncio.sleep(BACKGROUND_POLL_SECONDS)
            if self._chats.get(chat.session_id) is not chat or not self._devices(chat.session_id):
                return
            await self._check_background(chat)

