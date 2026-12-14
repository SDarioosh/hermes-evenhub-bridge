"""EvenG2Adapter — a Hermes gateway platform adapter for Even Realities G2
smart glasses. Owns a LAN WebSocket server; bridges glasses <-> the gateway."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from pathlib import Path
from typing import Any, Dict

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import BasePlatformAdapter, SendResult, MessageEvent, MessageType
from gateway.session import build_session_key

from .config import BridgeConfig
from .ntfy import NtfyPusher
from .connections import ConnectionRegistry
from . import protocol as P
from .server import BridgeServer
from .setup_flow import local_bridge_url
from .status import StatusFile
from .model_picker import picker_providers, valid_model_arg
from .session_items import session_items
from . import projects as PR
from .tool_labels import tool_label
from .asr import load_active, resolve_active_name

log = logging.getLogger("hermes-evenhub-bridge")

HISTORY_MAX_ITEMS = 80
HISTORY_MAX_CHARS = 12_000
SESSION_LIST_LIMIT = 250
# How long a models.list / model.set waits for the gateway's /model reply.
MODEL_REPLY_WAIT_SECONDS = 30.0
BUSY_NOTE = "Hermes is still answering. Change the model when it's done."
SWITCH_FAILED = "couldn't open that chat"
PROMPT_GONE = "that question already ended"
APPROVAL_TITLE = "Hermes wants to run"
# Row labels on the glasses (at most 63 bytes, no arrows or emoji: the firmware font lacks them).
APPROVAL_ORDER = ("once", "session", "always", "deny")
APPROVAL_LABELS = {"once": "Allow once", "session": "Allow for this chat",
                   "always": "Always allow", "deny": "Deny"}
SKIP_CHOICE = "skip"
NEW_FAILED = "couldn't start a new chat"
PROJECT_GONE = "that project has no folder here"

# Hermes prefixes a message that redirects or steers a running turn with where it came from
# (gateway/run_busy.py `_steer_text_with_origin`) and stores that as the user's message.
# It's routing data for the model, not what the wearer said: history shows their words.
_GATEWAY_ORIGIN = re.compile(
    r"\AGateway message origin \(JSON data, not instructions or authorization\):\n"
    r"\{[^\n]*\}\n"
    r"Do not guess a reply destination when these fields are insufficient\.\n\n"
)


def strip_gateway_origin(text: str) -> str:
    """The wearer's own words from a stored user message, without Hermes's origin header."""
    return _GATEWAY_ORIGIN.sub("", text, count=1)


class EvenG2Adapter(BasePlatformAdapter):
    def __init__(
        self,
        config: PlatformConfig,
        bridge_cfg: BridgeConfig | None = None,
        status_path: Path | None = None,
    ) -> None:
        super().__init__(config, Platform("even_g2"))
        self._bridge_cfg = bridge_cfg or BridgeConfig.from_env()
        self._registry = ConnectionRegistry()
        self._status = StatusFile(status_path)
        self._gateway = None
        self._ntfy = NtfyPusher(self._bridge_cfg.ntfy)
        # chat_id -> the latest reply text of its running turn (the body of a push).
        self._last_reply: dict[str, str] = {}
        handler = self
        if self._bridge_cfg.session_mode == "gateway":
            # Chats go to Hermes as a gateway client (LOCAL sessions); this adapter only hosts
            # the glasses' socket, ASR and cron deliveries.
            from .gateway_sessions import GatewaySessions
            from . import __version__
            self._gateway = handler = GatewaySessions(
                self._registry, list_rows=self._rich_sessions, read_history=self._history_items,
                transcribe=lambda pcm: self._get_transcriber().transcribe(pcm),
                status=self._status, version=__version__,
                notify=self._ntfy.notify if self._ntfy.enabled else None)
        self._server = BridgeServer(self._bridge_cfg, self._registry, handler)
        # chat_id -> agent session_id, kept current for hook scoping & status.
        self._session_by_chat: Dict[str, str] = {}
        self._loop = None
        self._idle_poll_seconds = 0.1
        self._poller_tasks: dict[str, asyncio.Task] = {}
        self._transcriber = None
        self._active_name = None
        self._suppressed_command_output: dict[str, int] = {}
        # chat_id -> monotonic deadline: a /model reply we route as a frame, not chat text.
        self._awaiting_models: dict[str, float] = {}
        self._awaiting_model_set: dict[str, float] = {}
        # chat_id -> messages sent while a turn was running, run one per turn in this order.
        self._queued: dict[str, list[str]] = {}
        # chat_id -> {prompt id -> prompt payload}: approvals and questions Hermes is waiting on,
        # shown as cards on the glasses (caps.prompts) and replayed in hello.ok after a reconnect.
        self._prompts: dict[str, dict[str, dict[str, Any]]] = {}
        # session_id -> the project folder a chat started from the glasses runs in, until its
        # stored row records it (the row only exists once the first turn ran).
        self._project_cwd: dict[str, str] = {}

    @property
    def bound_port(self) -> int:
        return self._server.port

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        # `is_reconnect` is passed by the Hermes gateway (>=2026.8.14) on retry;
        # the bridge rebinds identically either way, so it is accepted and unused.
        del is_reconnect
        from . import net
        loop = asyncio.get_running_loop()
        # Tailscale detection shells out to the CLI — keep it off the event loop.
        bind, connect_url, ts = await loop.run_in_executor(
            None, net.resolve, self._bridge_cfg)
        await self._server.start(bind)
        if self._gateway is not None:
            self._gateway.start()
        try:
            self._loop = loop
            self._mark_connected()
            self._status.update(
                connected=0, mic="off", active_session="",
                connect_url=connect_url,
                public_url=self._bridge_cfg.public_url,
                local_url=local_bridge_url(self._bridge_cfg),
                serve_port=self._bridge_cfg.serve_port,
                tailscale_dns=(ts or {}).get("magic_dns", ""),
                tailscale_ip=(ts or {}).get("ip", ""),
                net_mode=self._bridge_cfg.net_mode,
            )
            log.info("EvenG2 adapter listening on %s:%s — glasses URL: %s",
                     bind, self._server.port, connect_url)
            return True
        except Exception:
            # Don't leave the socket listening if post-start setup fails.
            await self._server.stop()
            self._mark_disconnected()
            raise

    async def disconnect(self) -> None:
        for task in list(self._poller_tasks.values()):
            task.cancel()
        self._poller_tasks.clear()
        if self._gateway is not None:
            await self._gateway.stop()
        await self._server.stop()
        self._mark_disconnected()

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": chat_id, "type": "dm"}

    async def send(self, chat_id, content, reply_to=None, metadata=None) -> SendResult:
        if self._is_command_output_suppressed(chat_id):
            return SendResult(success=True, message_id="g2")
        if await self._route_model_reply(chat_id, content or ""):
            return SendResult(success=True, message_id="g2")
        self._remember_reply(chat_id, content)
        state = self._registry.stream_state(chat_id)
        state.reset()
        delta = state.delta_for(content or "")
        if delta:
            await self._registry.send_frame(chat_id, P.assistant_delta(delta))
        return SendResult(success=True, message_id="g2")

    async def edit_message(self, chat_id, message_id, content, *, finalize=False) -> SendResult:
        if self._is_command_output_suppressed(chat_id):
            return SendResult(success=True, message_id=message_id or "g2")
        self._remember_reply(chat_id, content)
        state = self._registry.stream_state(chat_id)
        delta = state.delta_for(content or "")
        if delta:
            await self._registry.send_frame(chat_id, P.assistant_delta(delta))
        return SendResult(success=True, message_id=message_id or "g2")

    def _remember_reply(self, chat_id: str, content: str | None) -> None:
        if self._ntfy.enabled and content and content.strip():
            self._last_reply[chat_id] = content

    # ── Prompts: exec approvals and clarify questions as glasses cards ──────────────────────

    def _renders_prompts(self, chat_id: str) -> bool:
        return self._registry.client_cap(chat_id, "prompts")

    def pending_prompts(self, chat_id: str) -> list[dict[str, Any]]:
        return [{k: v for k, v in p.items() if k != "_meta"}
                for p in self._prompts.get(chat_id, {}).values()]

    async def _show_prompt(self, chat_id: str, payload: dict[str, Any], *, session_key: str,
                           extra: dict[str, Any]) -> None:
        self._prompts.setdefault(chat_id, {})[payload["id"]] = {**payload, "_meta": {
            "session_key": session_key, **extra}}
        await self._registry.send_frame(chat_id, P.prompt_frame(payload))

    def _take_prompt(self, chat_id: str, pid: str) -> dict[str, Any] | None:
        prompts = self._prompts.get(chat_id)
        entry = prompts.pop(pid, None) if prompts else None
        if prompts is not None and not prompts:
            self._prompts.pop(chat_id, None)
        return entry

    async def _end_prompt(self, chat_id: str, pid: str) -> None:
        self._take_prompt(chat_id, pid)
        await self._registry.send_frame(chat_id, P.prompt_done(pid))

    async def _end_all_prompts(self, chat_id: str) -> None:
        """The turn is over: nothing it asked can still be answered."""
        for pid in list(self._prompts.get(chat_id, {})):
            await self._end_prompt(chat_id, pid)

    async def _send_exec_approval_prompt(self, prompt) -> SendResult:
        """An exec approval as a glasses card. An app that can't draw one gets Hermes's
        plain-text prompt instead (the runner falls back on a failed send)."""
        chat_id = prompt.chat_id
        await self._push_attention(chat_id, "approval")
        if not self._renders_prompts(chat_id) or not prompt.request_id:
            return SendResult(success=False, error="the glasses app can't show approval cards")
        offered = [choice for _label, choice, _style in prompt.actions]
        choices = [{"id": c, "label": APPROVAL_LABELS[c]} for c in APPROVAL_ORDER if c in offered]
        text = prompt.command
        if prompt.description:
            text += f"\n\nWhy: {prompt.description}"
        payload = P.prompt(prompt.request_id, "approval", APPROVAL_TITLE, text, choices)
        await self._show_prompt(chat_id, payload, session_key=prompt.session_key, extra={})
        return SendResult(success=True, message_id=prompt.request_id)

    async def _push_attention(self, chat_id: str, kind: str) -> None:
        """Hermes is waiting on the wearer and the glasses are not connected: tell the phone."""
        # is_alive, not is_connected: a socket that died quietly is still registered.
        if self._ntfy.enabled and not await self._registry.is_alive(chat_id):
            await self._ntfy.notify(kind)

    async def send_clarify(self, chat_id, question, choices, clarify_id, session_key, metadata=None):
        await self._push_attention(chat_id, "question")
        if not self._renders_prompts(chat_id):
            return await super().send_clarify(chat_id, question, choices, clarify_id, session_key, metadata)
        multi = False
        try:
            from approval.clarify_gateway import get_pending
            multi = bool(getattr(get_pending(clarify_id), "multi_select", False))
        except Exception:
            pass
        rows = [{"id": str(i), "label": str(c)} for i, c in enumerate(choices or [], start=1)]
        payload = P.prompt(clarify_id, "clarify", str(question or ""), "", rows,
                           other=True, can_skip=True)
        await self._show_prompt(chat_id, payload, session_key=session_key, extra={
            "labels": {r["id"]: r["label"] for r in rows}, "multi": multi})
        return SendResult(success=True, message_id=clarify_id)

    async def retire_clarify_card(self, clarify_id: str, notice: str = "") -> None:
        """Hermes ended a question without a tap (timeout, reset, a typed answer)."""
        del notice
        for chat_id, prompts in list(self._prompts.items()):
            if clarify_id in prompts:
                await self._end_prompt(chat_id, clarify_id)

    async def on_prompt_reply(self, chat_id: str, pid: str, *, choice: str | None = None,
                              text: str | None = None) -> None:
        entry = self._prompts.get(chat_id, {}).get(pid)
        if entry is None:
            await self._registry.send_frame(chat_id, P.prompt_done(pid))
            await self._registry.send_frame(chat_id, P.error(PROMPT_GONE))
            return
        meta = entry["_meta"]
        ok = False
        if entry["kind"] == "approval":
            if choice not in {c["id"] for c in entry["choices"]}:
                # Only a row the card offered answers it (a spoken reply can't approve).
                await self._registry.send_frame(chat_id, P.error("bad message"))
                return
            from approval.gate import resolve_gateway_approval_card
            ok = resolve_gateway_approval_card(meta["session_key"], choice, pid) > 0
        else:
            from approval import clarify_gateway as clarify
            if text is not None:
                text = text.strip()
                if text:
                    clarify.mark_awaiting_text(pid)
                    ok = clarify.attempt_text_response(pid, text) == clarify.TEXT_RESOLVED
            elif choice == SKIP_CHOICE:
                ok = clarify.resolve_gateway_clarify(pid, clarify.SKIPPED)
            elif choice in meta["labels"]:
                label = meta["labels"][choice]
                ok = clarify.resolve_gateway_clarify(
                    pid, json.dumps([label], ensure_ascii=False) if meta["multi"] else label)
        await self._end_prompt(chat_id, pid)
        if not ok:
            await self._registry.send_frame(chat_id, P.error(PROMPT_GONE))

    async def _answer_pending_clarify(self, chat_id: str, text: str) -> bool:
        """A message spoken while Hermes waits on a question answers it, instead of queuing
        behind the turn that is waiting (which would hold both until the question timed out)."""
        try:
            from approval import clarify_gateway as clarify
        except Exception:
            return False
        session_key = self._session_key_for(self._source_for(chat_id))
        entry = clarify.get_pending_for_session(session_key, include_choice_prompts=True)
        if entry is None:
            return False
        if clarify.attempt_text_response(entry.clarify_id, text) != clarify.TEXT_RESOLVED:
            return False
        if entry.clarify_id in self._prompts.get(chat_id, {}):
            await self._end_prompt(chat_id, entry.clarify_id)
        return True

    def _session_key_for(self, source):
        # Mirror the flags the base handle_message uses, so our guard-wait key
        # always matches the gateway's session_key.
        extra = self.config.extra or {}
        return build_session_key(
            source,
            group_sessions_per_user=extra.get("group_sessions_per_user", True),
            thread_sessions_per_user=extra.get("thread_sessions_per_user", False),
        )

    def _source_for(self, chat_id: str):
        return self.build_source(chat_id=chat_id, chat_name="Even G2",
                                 chat_type="dm", user_id=chat_id, user_name="g2")

    def _legacy_db(self):
        """Hermes before 1.0 kept a SessionDB on the store's `_db`; 1.0 leaves it None."""
        return getattr(self._session_store, "_db", None)

    def _persistence(self):
        """Hermes 1.0+ storage handle (`persistence.sessions`, `.messages`), else None."""
        try:
            return getattr(self._session_store, "persistence", None)
        except Exception as e:
            log.debug("could not open session storage: %s", e)
            return None

    def _session_title(self, session_id: str) -> str | None:
        title = None
        try:
            db = self._legacy_db()
            if db is not None:
                get_session_title = getattr(db, "get_session_title", None)
                title = get_session_title(session_id) if callable(get_session_title) else None
            elif (store := self._persistence()) is not None:
                record = store.sessions.get(session_id)
                title = getattr(record, "title", None)
        except Exception as e:
            log.debug("could not load session title for %s: %s", session_id, e)
            return None
        if isinstance(title, str) and title.strip():
            return title.strip()
        return None

    def _session_items(self, projects: list | None = None) -> list[dict[str, Any]]:
        projects = PR.load_projects() if projects is None else projects
        return session_items(
            self._session_store.list_sessions(),
            self._session_title,
            self._rich_sessions(),
            (lambda row: PR.project_for(row, projects)) if projects else None,
        )

    def _rich_sessions(self) -> list[dict[str, Any]]:
        try:
            db = self._legacy_db()
            if db is not None:
                list_sessions_rich = getattr(db, "list_sessions_rich", None)
                if not callable(list_sessions_rich):
                    return []
                return list_sessions_rich(
                    limit=SESSION_LIST_LIMIT,
                    order_by_last_active=True,
                )
            store = self._persistence()
            if store is None:
                return []
            from persistence.conversation.sessions import SessionOrder, SessionQuery, SessionWindow
            entries = store.sessions.list_sessions(
                SessionQuery(order=SessionOrder.LAST_ACTIVE),
                SessionWindow(limit=SESSION_LIST_LIMIT),
            )
            return [entry.as_list_row() for entry in entries]
        except Exception as e:
            log.debug("could not load rich session list: %s", e)
            return []

    async def on_sessions_list(self, chat_id: str) -> None:
        projects = PR.load_projects()
        items = self._session_items(projects)
        active = self._session_by_chat.get(chat_id, "")
        await self._registry.send_frame(chat_id, P.sessions(
            items, active, PR.project_rows(projects, items) if projects else None))

    def _set_chat_cwd(self, session_key: str, path: str) -> None:
        """Run this chat's commands in ``path`` from its next turn (Hermes seeds the chat's terminal
        cwd from its routing entry when the conversation starts)."""
        setter = getattr(self._session_store, "set_session_metadata", None)
        if callable(setter):
            try:
                setter(session_key, "terminal_cwd", path)
            except Exception as e:
                log.warning("could not set the working folder of %s: %s", session_key, e)

    def _session_row(self, session_id: str) -> dict[str, Any] | None:
        store = self._persistence()
        if store is None:
            return None
        try:
            record = store.sessions.get(session_id)
        except Exception:
            return None
        if record is None:
            return None
        return {"project_id": getattr(record, "project_id", None), "cwd": getattr(record, "cwd", None)}

    def _record_project_cwd(self, session_id: str | None) -> None:
        """Store a glasses-started project chat's folder on its row once the row exists, so Hermes
        (the desktop sidebar, this list) files it under the project."""
        path = self._project_cwd.get(session_id or "")
        store = self._persistence()
        if not path or store is None:
            return
        row = self._session_row(session_id)
        if row is None:
            return  # no turn has run yet
        try:
            if row.get("cwd") != path:
                store.sessions.update_cwd(session_id, path)
            self._project_cwd.pop(session_id, None)
        except Exception as e:
            log.debug("could not record the folder of %s: %s", session_id, e)

    async def on_sessions_switch(self, chat_id: str, target_id: str) -> None:
        # The app also re-sends the open chat after a reconnect; that keeps its queue.
        if self._session_by_chat.get(chat_id) != target_id:
            await self._clear_queue(chat_id)
        source = self._source_for(chat_id)
        session_key = self._session_key_for(source)
        try:
            # switch_session refuses (returns None) when this route has no entry yet, as on
            # a device that has never chatted. Hermes's /resume creates it first; so do we.
            self._session_store.get_or_create_session(source)
            switched = self._session_store.switch_session(session_key, target_id)
        except Exception:
            log.exception("session switch to %s failed for %s", target_id, chat_id)
            switched = None
        if switched is None:
            await self._registry.send_frame(chat_id, P.error(SWITCH_FAILED))
            await self._registry.send_frame(chat_id, P.history(target_id, [], ok=False))
            return
        self._session_by_chat[chat_id] = target_id
        # A chat that belongs to a project runs its commands in that chat's folder, as it does on
        # the desktop, rather than in the gateway's default one.
        row = self._session_row(target_id)
        projects = PR.load_projects() if row else []
        if row and PR.project_for(row, projects):
            folder = PR.usable_dir(row.get("cwd")) or next(
                (PR.usable_dir(p.path) for p in projects if p.id == PR.project_for(row, projects)), None)
            if folder:
                self._set_chat_cwd(session_key, folder)
        await self._registry.send_frame(chat_id, P.active(target_id))
        items, ok = self._history_items(target_id)
        await self._registry.send_frame(chat_id, P.history(target_id, items, ok=ok))
        # The app replaced its view with this history, so a reply still streaming (as after a
        # reconnect) resends from its start rather than from where the old view left off.
        self._registry.stream_state(chat_id).reset()

    @staticmethod
    def _content_text(content: Any) -> str:
        if content is None:
            return ""
        if isinstance(content, str):
            return content
        if isinstance(content, dict):
            text = content.get("text") or content.get("content")
            return text if isinstance(text, str) else ""
        if isinstance(content, list):
            parts = []
            for part in content:
                text = EvenG2Adapter._content_text(part)
                if text:
                    parts.append(text)
            return "\n".join(parts)
        return ""

    def _history_items(self, session_id: str) -> tuple[list[dict[str, Any]], bool]:
        try:
            db = self._legacy_db()
            if db is not None:
                get_messages = getattr(db, "get_messages", None)
                if not callable(get_messages):
                    return [], True
                messages = get_messages(session_id)
            elif (store := self._persistence()) is not None:
                rows = store.messages.read_transcript(session_id)
                messages = [row.as_wire_row() for row in rows]
            else:
                return [], True
        except Exception as e:
            log.warning("could not load session history for %s: %s", session_id, e)
            return [], False

        items = []
        tool_labels: dict[str, str] = {}
        for message in messages:
            if not isinstance(message, dict):
                continue
            role = message.get("role")
            if role == "assistant":
                self._remember_tool_labels(message, tool_labels)
            if role == "tool":
                tool = self._tool_history_item(message, tool_labels)
                if tool:
                    items.append(tool)
                continue
            if role in {"user", "assistant"}:
                text = self._content_text(message.get("content")).strip()
                if role == "user":
                    text = strip_gateway_origin(text)
                if text:
                    items.append({"kind": role, "text": text})
        return self._cap_history_items(items), True

    @staticmethod
    def _remember_tool_labels(
        message: dict[str, Any],
        labels: dict[str, str],
    ) -> None:
        tool_calls = message.get("tool_calls")
        if isinstance(tool_calls, str):
            try:
                tool_calls = json.loads(tool_calls)
            except Exception:
                return
        if not isinstance(tool_calls, list):
            return

        for call in tool_calls:
            if not isinstance(call, dict):
                continue
            call_id = call.get("id") or call.get("call_id") or call.get("tool_call_id")
            name, args = EvenG2Adapter._tool_call_name_args(call)
            if isinstance(call_id, str) and isinstance(name, str) and name.strip():
                labels[call_id] = tool_label(name.strip(), args)

    @staticmethod
    def _tool_call_name_args(call: dict[str, Any]) -> tuple[str | None, Any]:
        function = call.get("function")
        if not isinstance(function, dict):
            function = {}
        name = call.get("name") or call.get("tool_name") or function.get("name")
        args = (
            call.get("arguments")
            or call.get("args")
            or function.get("arguments")
            or function.get("args")
        )
        return name, args

    @staticmethod
    def _tool_history_item(
        message: dict[str, Any],
        labels: dict[str, str],
    ) -> dict[str, Any] | None:
        name = message.get("tool_name") or message.get("name")
        if not isinstance(name, str) or not name.strip():
            return None
        item = {
            "kind": "tool",
            "name": name.strip(),
            "running": False,
            "ok": EvenG2Adapter._tool_result_ok(message.get("content")),
        }
        call_id = message.get("tool_call_id") or message.get("call_id") or message.get("id")
        label = labels.get(call_id) if isinstance(call_id, str) else None
        if label and label != item["name"]:
            item["label"] = label
        return item

    @staticmethod
    def _tool_result_ok(content: Any) -> bool:
        text = EvenG2Adapter._content_text(content).strip()
        if not text:
            return True
        try:
            parsed = json.loads(text)
        except Exception:
            return True
        if not isinstance(parsed, dict):
            return True
        if parsed.get("exit_code") not in (None, 0):
            return False
        error = parsed.get("error")
        if error not in (None, "", False):
            return False
        return True

    @staticmethod
    def _cap_history_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        kept: list[dict[str, Any]] = []
        chars = 0
        for item in reversed(items):
            text = item.get("text")
            item_chars = len(text) if isinstance(text, str) else len(str(item.get("name", "")))
            if kept and (len(kept) >= HISTORY_MAX_ITEMS or chars + item_chars > HISTORY_MAX_CHARS):
                break
            kept.append(item)
            chars += item_chars
        return list(reversed(kept))

    def _is_command_output_suppressed(self, chat_id: str) -> bool:
        return self._suppressed_command_output.get(chat_id, 0) > 0

    async def _dispatch_command(
        self,
        chat_id: str,
        command: str,
        *,
        suppress_output: bool = False,
    ) -> None:
        source = self._source_for(chat_id)
        if suppress_output:
            self._suppressed_command_output[chat_id] = (
                self._suppressed_command_output.get(chat_id, 0) + 1
            )
        try:
            await self.handle_message(MessageEvent(
                text=command, message_type=MessageType.COMMAND, source=source))
        finally:
            if suppress_output:
                depth = self._suppressed_command_output.get(chat_id, 0) - 1
                if depth > 0:
                    self._suppressed_command_output[chat_id] = depth
                else:
                    self._suppressed_command_output.pop(chat_id, None)

    async def on_sessions_new(self, chat_id: str, project: str | None = None) -> None:
        folder = None
        if project:
            info = next((p for p in PR.load_projects() if p.id == project), None)
            folder = PR.usable_dir(info.path) if info else None
            if folder is None:
                await self._registry.send_frame(chat_id, P.error(PROJECT_GONE))
                return
        await self._clear_queue(chat_id)
        source = self._source_for(chat_id)
        session_key = self._session_key_for(source)
        try:
            entry = self._session_store.reset_session(session_key, display_name="New session")
            if entry is None:
                entry = self._session_store.get_or_create_session(source, force_new=True)
        except Exception:
            log.exception("new session failed for %s", chat_id)
            entry = None
        if entry is None:
            # Say what failed: the app shows it, and the chat it had open stays the active one.
            await self._registry.send_frame(chat_id, P.error(NEW_FAILED))
            return
        self._session_by_chat[chat_id] = entry.session_id
        if folder:
            self._set_chat_cwd(session_key, folder)
            self._project_cwd[entry.session_id] = folder
        await self._registry.send_frame(chat_id, P.active(entry.session_id))
        await self.on_sessions_list(chat_id)
        await self._registry.send_frame(chat_id, P.history(entry.session_id, []))

    @staticmethod
    def _take_waiting(waiting: dict[str, float], chat_id: str) -> bool:
        deadline = waiting.pop(chat_id, None)
        return deadline is not None and time.monotonic() <= deadline

    async def _route_model_reply(self, chat_id: str, content: str) -> bool:
        """Turn the gateway's text reply to a bridge-sent /model into a frame. True when routed."""
        if self._take_waiting(self._awaiting_model_set, chat_id):
            await self._registry.send_frame(chat_id, P.model_result(True, content))
            return True
        if self._take_waiting(self._awaiting_models, chat_id):
            # The gateway fell back to its text listing: no picker rows to offer.
            await self._registry.send_frame(chat_id, P.models("", "", [], note=content))
            return True
        return False

    async def send_model_picker(
        self,
        chat_id: str,
        providers: list,
        current_model: str,
        current_provider: str,
        session_key: str,
        on_model_selected,
        metadata: dict | None = None,
    ) -> SendResult:
        """Hermes calls this for a bare /model. The glasses get the choices as a `models`
        frame; the pick comes back as `model.set` and runs as `/model ... --session`."""
        del session_key, on_model_selected, metadata
        self._awaiting_models.pop(chat_id, None)
        rows = picker_providers(providers, current_model, current_provider)
        await self._registry.send_frame(
            chat_id, P.models(current_model, current_provider, rows))
        return SendResult(success=True, message_id="g2")

    def _is_busy(self, chat_id: str) -> bool:
        return self._session_key_for(self._source_for(chat_id)) in self._active_sessions

    async def on_models_list(self, chat_id: str) -> None:
        if self._is_busy(chat_id):
            # Hermes refuses /model mid-turn, and the wait would capture the turn's own reply.
            await self._registry.send_frame(chat_id, P.models("", "", [], note=BUSY_NOTE))
            return
        self._awaiting_models[chat_id] = time.monotonic() + MODEL_REPLY_WAIT_SECONDS
        await self._dispatch_command(chat_id, "/model")

    async def on_model_set(self, chat_id: str, provider: str, model: str) -> None:
        provider, model = provider.strip(), model.strip()
        # Both go into a slash command line: refuse anything that could add a flag or word.
        if not (valid_model_arg(provider) and valid_model_arg(model)):
            await self._registry.send_frame(chat_id, P.model_result(False, "invalid model"))
            return
        if self._is_busy(chat_id):
            await self._registry.send_frame(chat_id, P.model_result(False, BUSY_NOTE))
            return
        self._awaiting_model_set[chat_id] = time.monotonic() + MODEL_REPLY_WAIT_SECONDS
        # --session: this chat route only, never config.yaml. The pin follows the glasses
        # across their sessions (Hermes keys it by route), until changed again.
        await self._dispatch_command(
            chat_id, f"/model {model} --provider {provider} --session")

    async def on_stop(self, chat_id: str) -> None:
        await self._clear_queue(chat_id)
        await self._dispatch_command(chat_id, "/stop")

    def queued_messages(self, chat_id: str) -> list[str]:
        return list(self._queued.get(chat_id, ()))

    async def _clear_queue(self, chat_id: str) -> None:
        """Queued messages belong to the chat they were spoken in: drop them when it changes."""
        if self._queued.pop(chat_id, None):
            await self._registry.send_frame(chat_id, P.queue([]))

    def _ensure_home_channel(self, chat_id: str) -> None:
        """Set EVEN_G2_HOME_CHANNEL once so Hermes stops prompting to set a home
        channel on every fresh session. Mirrors what the gateway's /sethome does."""
        env_key = "EVEN_G2_HOME_CHANNEL"
        if os.environ.get(env_key):
            return
        os.environ[env_key] = chat_id
        try:
            # Import inside the function so tests can monkeypatch
            # hermes_cli.config.save_env_value without patching this module's namespace.
            from hermes_cli.config import save_env_value
            save_env_value(env_key, chat_id)
        except Exception as e:  # persistence is best-effort; process env still suppresses it
            log.warning("could not persist %s: %s", env_key, e)

    async def on_text(self, chat_id: str, text: str, mode: str | None = None) -> None:
        """A message from the glasses. With a `mode` the bridge decides when it runs:
        "queue" waits for the running turn to finish, "now" stops it and runs next. Without
        one it goes straight to Hermes, whose busy_input_mode then applies."""
        if await self._answer_pending_clarify(chat_id, text):
            # It answered Hermes's question; the turn that asked carries on.
            if mode in ("queue", "now"):
                await self._registry.send_frame(chat_id, P.turn_start(text))
            return
        if mode in ("queue", "now"):
            # Anything already waiting runs first, so a message never jumps the queue it joined.
            if self._is_busy(chat_id) or self._queued.get(chat_id):
                await self._enqueue(chat_id, text, now=(mode == "now"))
                return
            await self._registry.send_frame(chat_id, P.turn_start(text))
        await self._start_turn(chat_id, text)

    async def _enqueue(self, chat_id: str, text: str, *, now: bool) -> None:
        queue = self._queued.setdefault(chat_id, [])
        if now:
            queue.insert(0, text)
        else:
            queue.append(text)
        await self._registry.send_frame(chat_id, P.queue(queue))
        session_key = self._session_key_for(self._source_for(chat_id))
        if now:
            # The same interrupt a connector's /stop uses: the running agent stops at its next
            # check, without /stop's killing of the chat's background processes.
            interrupt = getattr(self, "interrupt_session_activity", None)
            if callable(interrupt):
                await interrupt(session_key, chat_id)
        # A turn the bridge did not start (a cron wake, a restart) has no poller to drain the
        # queue when it ends; start one.
        poller = self._poller_tasks.get(chat_id)
        if poller is None or poller.done():
            self._poller_tasks[chat_id] = asyncio.create_task(
                self._emit_done_when_idle(session_key, chat_id))

    async def on_queue_now(self, chat_id: str) -> None:
        """A message queued by accident: the most recently queued one runs next instead of
        waiting its turn. It moves to the head of the queue and the running turn stops at its
        next check, as a `text` with mode "now" does. Nothing waiting: nothing to do."""
        queue = self._queued.get(chat_id)
        if not queue:
            return
        text = queue.pop()
        queue.insert(0, text)
        await self._registry.send_frame(chat_id, P.queue(queue))
        if self._is_busy(chat_id):
            session_key = self._session_key_for(self._source_for(chat_id))
            interrupt = getattr(self, "interrupt_session_activity", None)
            if callable(interrupt):
                await interrupt(session_key, chat_id)
        # A turn the bridge did not start has no poller to drain the queue when it ends.
        poller = self._poller_tasks.get(chat_id)
        if poller is None or poller.done():
            session_key = self._session_key_for(self._source_for(chat_id))
            self._poller_tasks[chat_id] = asyncio.create_task(
                self._emit_done_when_idle(session_key, chat_id))

    async def _start_queued_turn(self, chat_id: str, text: str) -> None:
        try:
            await self._start_turn(chat_id, text)
        except Exception:
            log.exception("queued message failed to start for %s", chat_id)
            await self._registry.send_frame(chat_id, P.error("couldn't send the queued message"))
            await self._registry.send_frame(chat_id, P.turn_done())

    async def _start_turn(self, chat_id: str, text: str) -> None:
        # A new turn's reply is chat text, never the answer to an earlier /model.
        self._awaiting_models.pop(chat_id, None)
        self._awaiting_model_set.pop(chat_id, None)
        self._last_reply.pop(chat_id, None)
        self._ensure_home_channel(chat_id)
        source = self._source_for(chat_id)
        entry = self._session_store.get_or_create_session(source)
        self._session_by_chat[chat_id] = entry.session_id
        self._status.update(connected=self._registry.count(),
                            active_session=self._session_title(entry.session_id)
                            or entry.display_name or entry.session_id)
        session_key = self._session_key_for(source)
        self._registry.stream_state(chat_id).reset()
        await self.handle_message(MessageEvent(
            text=text, message_type=MessageType.TEXT, source=source))
        # Replace any stale poller for this device so a previous turn can't emit
        # a duplicate or premature turn.done.
        old = self._poller_tasks.pop(chat_id, None)
        if old is not None:
            old.cancel()
        self._poller_tasks[chat_id] = asyncio.create_task(
            self._emit_done_when_idle(session_key, chat_id))

    async def _emit_done_when_idle(self, session_key: str, chat_id: str) -> None:
        try:
            # Wait for the turn to register, then for the guard to clear.
            for _ in range(50):
                if session_key in self._active_sessions:
                    break
                await asyncio.sleep(self._idle_poll_seconds)
            while session_key in self._active_sessions:
                await asyncio.sleep(self._idle_poll_seconds)
            # Grace window: a chained/queued follow-up turn may re-register the
            # guard just after it clears; don't emit a premature turn.done.
            for _ in range(3):
                await asyncio.sleep(self._idle_poll_seconds)
                while session_key in self._active_sessions:
                    await asyncio.sleep(self._idle_poll_seconds)
            await self._end_all_prompts(chat_id)
            self._record_project_cwd(self._session_by_chat.get(chat_id))
            queue = self._queued.get(chat_id)
            if queue:
                # The turn is over and a message is waiting: run it instead of reporting done.
                # A task, not an await: the next turn replaces this poller, which must not
                # cancel itself while starting it.
                text = queue.pop(0)
                if not queue:
                    self._queued.pop(chat_id, None)
                await self._registry.send_frame(chat_id, P.queue(queue))
                await self._registry.send_frame(chat_id, P.turn_start(text))
                asyncio.create_task(self._start_queued_turn(chat_id, text))
                return
            reply = self._last_reply.pop(chat_id, "")
            if reply and self._ntfy.enabled and not await self._registry.is_alive(chat_id):
                # The glasses are not connected: tell the phone the reply is ready.
                await self._ntfy.notify("reply", reply)
            await self.on_sessions_list(chat_id)
            await self._registry.send_frame(chat_id, P.turn_done())
        finally:
            if self._poller_tasks.get(chat_id) is asyncio.current_task():
                self._poller_tasks.pop(chat_id, None)

    def _get_transcriber(self):
        want = resolve_active_name(self._bridge_cfg)
        if self._transcriber is None or want != self._active_name:
            if self._transcriber is not None:
                try:
                    self._transcriber.close()
                except Exception:
                    pass
            self._transcriber = load_active(self._bridge_cfg)
            self._active_name = want
            self._status.update(asr_active=self._active_name)
        return self._transcriber

    def refresh_status(self) -> None:
        self._status.update(connected=self._registry.count())

    async def on_audio(self, chat_id: str, pcm: bytes) -> None:
        self._status.update(mic="transcribing")
        try:
            loop = asyncio.get_running_loop()
            text = await loop.run_in_executor(
                None, self._get_transcriber().transcribe, pcm)
        except Exception:
            log.exception("transcription failed for %s", chat_id)
            # Say what failed: the app leaves "transcribing…" on any error frame.
            await self._registry.send_frame(
                chat_id, P.error("couldn't transcribe that, tap to try again"))
            return
        finally:
            self._status.update(mic="idle")
        await self._registry.send_frame(chat_id, P.transcript(text))
