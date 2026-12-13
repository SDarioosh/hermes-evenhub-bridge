"""A fake Hermes gateway for the gateway-client mode (`EVENHUB_SESSION_MODE=gateway`).

It speaks the subset of `/api/ws` (`hermes-gateway-v1`) the bridge uses, with canned replies, and
doubles as the fake `hermes gateway tickets --serve --json` (run with those arguments). No model, no
Hermes install needed. Used by the tests and by the simulator:

    EVENHUB_BRIDGE_PORT=8766 python scripts/fake_gateway.py

runs the real bridge server (gateway mode) on that port against the fake. Knobs, as in
fake_hermes.py: FAKE_LONG_CHAT, FAKE_SESSIONS, FAKE_PROJECTS, FAKE_TOOL_SECONDS, FAKE_REPLY_SECONDS,
FAKE_REPLY_LINES, FAKE_PROMPT=approval|clarify|open, FAKE_ASR_FAIL_EVERY.
FAKE_BACKGROUND_SECONDS=N: each turn spawns a subagent and ends WITHOUT an answer while the child runs
for N seconds (as the real gateway does: the session is idle, `subagent.list` shows the child); when
it finishes, Hermes wakes itself with an automation turn that answers.

`python scripts/fake_gateway.py desktop "<text>"` sends a message into the chat the glasses have
open, as Desktop would (a turn the glasses didn't start).
"""
from __future__ import annotations

import asyncio
import importlib.util
import itertools
import json
import logging
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path

import websockets

ROOT = Path(__file__).resolve().parent.parent
PROVIDERS = [
    {"slug": "anthropic", "name": "Anthropic", "is_current": True, "total_models": 3,
     "models": ["claude-opus-4-5", "claude-sonnet-4-5", "claude-haiku-4-5"]},
    {"slug": "gemini", "name": "Google Gemini", "total_models": 2,
     "models": ["gemini-3-pro", "gemini-3-flash"]},
    {"slug": "openrouter", "name": "OpenRouter", "total_models": 300,
     "models": [f"vendor/model-{i}" for i in range(45)]},
]
FAKE_PROJECT_DIRS = {
    "athena": os.path.join(os.environ.get("TMPDIR", "/tmp"), "fake-projects", "athena"),
    "garden": os.path.join(os.environ.get("TMPDIR", "/tmp"), "fake-projects", "garden"),
    "parser": os.path.join(os.environ.get("TMPDIR", "/tmp"), "fake-projects", "parser"),
}
# Each profile has its own projects.db: the coding profile's project is not in the default one.
CODING_HOME = "/fake/profiles/coding"
_quiet = logging.getLogger("fake-gateway")
_quiet.setLevel(logging.INFO)
CONTROL_FILE = Path(os.environ.get("TMPDIR", "/tmp")) / "fake-gateway.json"


def _long_chat() -> list[dict]:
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


class FakeSession:
    def __init__(self, sid, title, source="gui", age=0.0, messages=None, cwd="/root", project_id=None):
        self.sid, self.title, self.source, self.cwd, self.project_id = sid, title, source, cwd, project_id
        self.last_active = time.time() - age
        self.messages = list(messages or [])
        self.generation = 0
        self.revision = 1
        self.pending: list[dict] = []  # {admission_id, text, status, client}
        self.subscribers: dict[str, "Conn"] = {}
        self.prompts: dict[str, dict] = {}
        self.task: asyncio.Task | None = None
        self.running_aid: str | None = None
        self.redirects: list[str] = []
        self.interrupted = False
        self.hold = False
        self.model = ("claude-sonnet-4-5", "anthropic")
        self.seq = 0
        self.profile: str | None = None  # the agent that owns it (None: the gateway's own)
        self.desktop_open = False  # a Desktop window has it open (live, with no glasses subscriber)
        self.children: dict[str, str] = {}  # live subagents: id -> status


class Conn:
    def __init__(self, gw: "FakeGateway", ws):
        self.gw, self.ws = gw, ws
        self.client: dict | None = None

    async def send(self, frame: dict) -> None:
        try:
            await self.ws.send(json.dumps(frame))
        except Exception:
            pass


class FakeGateway:
    def __init__(self):
        self.sessions: dict[str, FakeSession] = {}
        self.used_tickets: set[str] = set()
        self.calls: list[tuple[str, dict]] = []
        self.conns: set[Conn] = set()
        self.port = 0
        self.instance_id = uuid.uuid4().hex
        self._n = itertools.count(1)
        self._server = None
        self.reply_seconds = float(os.environ.get("FAKE_REPLY_SECONDS", "0.8"))
        self.tool_seconds = float(os.environ.get("FAKE_TOOL_SECONDS", "0"))
        self.prompt_kind = os.environ.get("FAKE_PROMPT", "")
        self.reply_lines = int(os.environ.get("FAKE_REPLY_LINES", "0"))
        self.bg_seconds = float(os.environ.get("FAKE_BACKGROUND_SECONDS", "0"))
        self.step = 0.4
        self._seed()

    def _seed(self) -> None:
        athena = FAKE_PROJECT_DIRS["athena"] if os.environ.get("FAKE_PROJECTS") else "/root"
        s1 = [{"role": "user", "content": "Is the Athena deploy done?"},
              {"role": "assistant", "content": "Yes. The last deploy finished at 3:12 PM."}]
        if os.environ.get("FAKE_LONG_CHAT"):
            s1 = _long_chat()
        self.add(FakeSession("s1", "Deploy status for Athena", age=120, messages=s1, cwd=athena))
        self.add(FakeSession("s2", "Grocery list ideas", age=7200, messages=[
            {"role": "user", "content": "Ideas for dinner?"},
            {"role": "assistant", "content": "Tacos, pasta, or a stir fry."}]))
        self.add(FakeSession("g2old", "Old glasses chat", source="even_g2", age=86_000, messages=[
            {"role": "user", "content": "What's the weather?"},
            {"role": "assistant", "content": "Sunny, 21 degrees."}]))
        c1 = self.add(FakeSession("c1", "Refactor the parser", age=300, messages=[
            {"role": "user", "content": "Rename parse() to parse_text()."},
            {"role": "assistant", "content": "Done, 4 call sites updated."}]))
        c1.profile = "coding"
        c1.project_id, c1.cwd = "p_parser", FAKE_PROJECT_DIRS["parser"]
        c1.desktop_open = True  # the coding chat that is "currently active" on Desktop
        c2 = self.add(FakeSession("c2", "Fix flaky tests", age=9000, messages=[
            {"role": "user", "content": "Why is test_sync flaky?"},
            {"role": "assistant", "content": "A race on the temp dir; fixed."}]))
        c2.profile = "coding"
        for i in range(int(os.environ.get("FAKE_SESSIONS", "0"))):
            self.add(FakeSession(f"old{i}", f"Older chat {i + 1}", age=86_400 * (i + 2)))

    def add(self, s: FakeSession) -> FakeSession:
        self.sessions[s.sid] = s
        return s

    # ── storage reads the bridge gets as callables ──
    def list_rows(self) -> list[dict]:
        return [{"id": s.sid, "title": s.title, "source": s.source, "last_active": s.last_active,
                 "started_at": s.last_active, "cwd": s.cwd, "project_id": s.project_id}
                for s in self.sessions.values() if s.profile is None]

    def history(self, sid: str) -> tuple[list[dict], bool]:
        s = self.sessions.get(sid)
        if s is None:
            return [], False
        return [{"kind": m["role"], "text": m["content"]} for m in s.messages], True

    # ── server ──
    async def start(self, port: int = 0) -> int:
        self._server = await websockets.serve(self._handle, "127.0.0.1", port,
                                              subprotocols=["hermes-gateway-v1"],
                                              select_subprotocol=self._select,
                                              logger=_quiet)
        self.port = self._server.sockets[0].getsockname()[1]
        return self.port

    async def stop(self) -> None:
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    async def drop_all(self) -> None:
        """Close every client socket, as a gateway restart would."""
        for conn in list(self.conns):
            await conn.ws.close()

    def _select(self, connection, offered):
        ticket = next((p for p in offered if p.startswith("hermes-gateway-ticket.")), "")
        ticket = ticket[len("hermes-gateway-ticket."):]
        if "hermes-gateway-v1" not in offered or not ticket.startswith("fake-") \
                or ticket in self.used_tickets:
            return None
        self.used_tickets.add(ticket)
        return "hermes-gateway-v1"

    async def _handle(self, ws):
        if ws.subprotocol != "hermes-gateway-v1":
            await ws.close(4401, "ticket")
            return
        conn = Conn(self, ws)
        self.conns.add(conn)
        try:
            async for raw in ws:
                req = json.loads(raw)
                if "method" not in req:
                    continue  # a response to a server request
                method, params, rid = req["method"], req.get("params") or {}, req.get("id")
                self.calls.append((method, params))
                try:
                    result = await self.dispatch(conn, method, params)
                    await conn.send({"jsonrpc": "2.0", "id": rid, "result": result})
                except Refusal as e:
                    await conn.send({"jsonrpc": "2.0", "id": rid, "error": {
                        "code": 4000, "message": e.reason, "data": {"reason": e.reason, **e.data}}})
        finally:
            self.conns.discard(conn)
            for s in self.sessions.values():
                s.subscribers = {k: c for k, c in s.subscribers.items() if c is not conn}

    def _session(self, params) -> FakeSession:
        s = self.sessions.get(params.get("session_id"))
        if s is None:
            raise Refusal("not_found")
        if s.profile != params.get("profile"):
            # A host-scoped socket routes by ``profile``; a session addressed without it (or with
            # another) is not found in that agent.
            raise Refusal("profile_mismatch")
        return s

    def snapshot(self, s: FakeSession, sub: str) -> dict:
        return {"session_id": s.sid, "subscription_id": sub, "running": s.running_aid is not None,
                "revision": s.revision, "execution_generation": s.generation,
                "replay_epoch": "e1", "last_sequence": s.seq,
                "pending": [dict(r) for r in s.pending],
                "prompts": [{k: v for k, v in p.items() if not k.startswith("_")} for p in s.prompts.values()],
                "info": {"cwd": s.cwd}}

    async def dispatch(self, conn: Conn, method: str, p: dict) -> dict:
        if method == "runtime.describe":
            return {"instance_id": self.instance_id, "profile_id": "/fake", "capabilities": [],
                    "session_create": {"sources": ["cli", "gui", "tui"], "parameters": []}}
        if method == "client.capabilities":
            conn.client = p.get("client")
            return {"server_requests": []}
        if method == "gateway.ping":
            return {"ok": True}
        if method == "session.create":
            if p.get("source") != "gui" or p.get("model") == "gone-model":
                raise Refusal("invalid_params")
            n = next(self._n)
            s = self.add(FakeSession(f"new{n}", "", source="gui", cwd=p.get("cwd") or "/root",
                                     project_id=p.get("project_id")))
            s.profile = p.get("profile")
            if p.get("model"):
                s.model = (p["model"], p.get("provider", ""))
            sub = f"sub{next(self._n)}"
            s.subscribers[sub] = conn
            return self.snapshot(s, sub)
        if method == "profiles.list":
            return {"profiles": [{"name": "default", "path": "/fake", "is_default": True},
                                 {"name": "coding", "path": "/fake/profiles/coding"}]}
        if method == "session.list":
            # Like the real gateway: a session some client has open is in the live feed only;
            # the stored feed lists the closed ones (gateway/session_listing.py).
            stored = p.get("scope", "live") == "stored"
            rows = [{"session_id": s.sid, "id": s.sid, "title": s.title, "source": s.source,
                     "started_at": s.last_active, "last_active_at": s.last_active,
                     "message_count": len(s.messages), "running": False,
                     "cwd": s.cwd, "project_id": s.project_id}
                    for s in self.sessions.values()
                    if s.profile == p.get("profile")
                    and bool(s.subscribers or s.desktop_open) != stored]
            return {"sessions": rows, "scope": "stored" if stored else "live",
                    "next_cursor": None}
        if method == "session.transcript":
            s = self._session(p)
            return {"session_id": s.sid, "next_cursor": None, "reset": False,
                    "rows": [{"row_kind": "message", "role": m["role"], "text": m["content"]}
                             for m in s.messages]}
        if method == "session.resume":
            s = self._session(p)
            if s.source not in ("gui", "cli", "tui", "local"):
                return {**self.snapshot(s, "msg"), "info": {"desktop_protocol": "hermes-gateway-v1"}}
            sub = f"sub{next(self._n)}"
            s.subscribers[sub] = conn
            return self.snapshot(s, sub)
        if method == "session.detach":
            s = self._session(p)
            detached = s.subscribers.pop(p.get("subscription_id"), None) is not None
            return {"detached": detached}
        if method == "prompt.submit":
            s = self._session(p)
            if conn not in s.subscribers.values():
                raise Refusal("permission_denied")
            aid = f"a{next(self._n)}"
            row = {"admission_id": aid, "text": p.get("text"), "status": "queued",
                   "client": conn.client, "api_text": p.get("api_text")}
            s.pending.append(row)
            s.hold = False
            self._drain(s)
            status = row["status"]
            await self.publish_info(s)
            return {"admission_id": aid, "status": status, "execution_generation": s.generation}
        if method == "prompt.cancel":
            s = self._session(p)
            s.pending = [r for r in s.pending if not (r["admission_id"] == p.get("admission_id")
                                                         and r["status"] == "queued")]
            await self.publish_info(s)
            return {"admission_id": p.get("admission_id"), "status": "terminal"}
        if method == "session.interrupt":
            s = self._session(p)
            if p.get("execution_generation") != s.generation:
                raise Refusal("stale_generation")
            s.interrupted = True
            s.hold = p.get("hold_queue") is True
            return {"execution_generation": s.generation}
        if method in ("session.redirect", "session.steer"):
            s = self._session(p)
            if s.running_aid is None or p.get("execution_generation") != s.generation:
                return {"status": "rejected", "delivered": False}
            s.redirects.append(p["text"])
            return {"status": "redirected" if method == "session.redirect" else "queued"}
        if method == "config.get":
            return {"key": "busy", "value": "interrupt"}
        if method in ("approval.respond", "clarify.respond"):
            s = self._session(p)
            prompt = s.prompts.get(p.get("prompt_id"))
            if prompt is None:
                return {"status": "already_resolved"}
            prompt["_answer"] = p.get("choice", p.get("answer"))
            prompt["_event"].set()
            return {"status": "resolved"}
        if method == "model.options":
            s = self.sessions.get(p.get("session_id") or "")
            model, provider = s.model if s else ("claude-sonnet-4-5", "anthropic")
            providers = [{**row, "is_current": row["slug"] == provider} for row in PROVIDERS]
            return {"providers": providers, "model": model, "provider": provider}
        if method == "session.mutate":
            s = self._session(p)
            if p.get("expected_revision") != s.revision:
                raise Refusal("revision_conflict", revision=s.revision,
                              execution_generation=s.generation)
            payload = p.get("payload") or {}
            s.model = (payload.get("model"), payload.get("provider"))
            s.revision += 1
            return {"session_id": s.sid, "operation": "model", "revision": s.revision}
        if method == "subagent.list":
            s = self._session(p)
            return {"subagents": [{"subagent_id": k, "status": v} for k, v in s.children.items()],
                    "delegations": []}
        if method == "process.list":
            self._session(p)
            return {"processes": []}
        if method == "fake.desktop":
            sid = p.get("session_id") or next(
                (s.sid for s in self.sessions.values() if s.subscribers), "s1")
            s = self.sessions[sid]
            aid = f"a{next(self._n)}"
            s.pending.append({"admission_id": aid, "text": p.get("text", "hi from desktop"),
                              "status": "queued", "client": {"name": "hermes-desktop", "kind": "desktop"}})
            self._drain(s)
            await self.publish_info(s)
            return {"admission_id": aid}
        raise Refusal("method_not_found")

    # ── turns ──
    def _drain(self, s: FakeSession) -> None:
        if s.running_aid is not None or s.hold:
            return
        row = next((r for r in s.pending if r["status"] == "queued"), None)
        if row is None:
            return
        row["status"] = "started"
        s.generation += 1
        s.running_aid = row["admission_id"]
        s.interrupted = False
        s.redirects = []
        s.task = asyncio.create_task(self._turn(s, row))

    async def publish(self, s: FakeSession, kind: str, payload: dict, aid: str | None = None) -> None:
        s.seq += 1
        params = {"type": kind, "session_id": s.sid, "payload": payload, "seq": s.seq,
                  "replay_epoch": "e1", "execution_generation": s.generation}
        if aid:
            params["admission_id"] = aid
        for conn in list(set(s.subscribers.values())):
            await conn.send({"jsonrpc": "2.0", "method": "event", "params": params})

    async def publish_info(self, s: FakeSession) -> None:
        await self.publish(s, "session.info", {"pending": [dict(r) for r in s.pending],
                                                "revision": s.revision})

    async def _wait(self, s: FakeSession, seconds: float) -> bool:
        """Sleep, or stop early on an interrupt (True) or a redirect."""
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if s.interrupted or s.redirects:
                return True
            await asyncio.sleep(0.05)
        return s.interrupted

    async def _turn(self, s: FakeSession, row: dict) -> None:
        aid, text = row["admission_id"], row["text"]
        s.messages.append({"role": "user", "content": text})
        s.last_active = time.time()
        await self.publish_info(s)
        streamed = ""
        outcome = "completed"
        try:
            if self.bg_seconds > 0 and not row.get("automation"):
                await asyncio.sleep(0.3)
                await self.publish(s, "tool.start", {"tool_name": "delegate_task", "tool_call_id": "d1",
                                                     "args": {"goal": "check the deploy"}}, aid)
                child = f"child{next(self._n)}"
                s.children[child] = "running"
                await self.publish(s, "subagent.start", {"subagent_id": child, "goal": "check the deploy"}, aid)
                await self.publish(s, "tool.complete", {"tool_name": "delegate_task", "tool_call_id": "d1",
                                                        "is_error": False}, aid)
                # The turn ends with no answer; the child keeps working while the session is idle.
                s.messages.append({"role": "assistant", "content": ""})
                await self.publish(s, "message.complete", {"text": "", "outcome": "completed"}, aid)
                asyncio.create_task(self._child_finishes(s, child, text))
                return
            if self.tool_seconds > 0:
                await asyncio.sleep(0.3)
                note = "Let me check that for you."
                await self.publish(s, "message.delta", {"text": note}, aid)
                await self.publish(s, "tool.start", {"tool_name": "execute_code", "tool_call_id": "t1",
                                                     "args": {"code": 'print(open("status.txt").read())'}}, aid)
                stopped = await self._wait(s, self.tool_seconds)
                await self.publish(s, "tool.complete", {"tool_name": "execute_code", "tool_call_id": "t1",
                                                        "is_error": bool(s.interrupted)}, aid)
                if s.interrupted:
                    outcome = "interrupted"
                    return
                del stopped
            answer = await self._ask(s, aid)
            prefix = f"You answered: {answer}. " if answer is not None else ""
            while True:
                reply = (f"{prefix}[{s.model[0]}] You said: {text}" if not row.get("automation")
                         else "The deploy check finished: all green.")
                reply += "".join(f"\nLine {i}: the canary passed and the deploy is promoted."
                                 for i in range(1, self.reply_lines + 1))
                steps = max(2, int(self.reply_seconds / self.step))
                streamed = ""
                cut = False
                for i in range(1, steps + 1):
                    if await self._wait(s, self.step):
                        cut = True
                        break
                    chunk = reply[len(reply) * (i - 1) // steps: len(reply) * i // steps]
                    streamed += chunk
                    await self.publish(s, "message.delta", {"text": chunk}, aid)
                if cut and s.redirects:
                    # Like a redirect: the model call restarts with the correction as a user row.
                    text = s.redirects.pop(0)
                    if streamed:
                        s.messages.append({"role": "assistant", "content": streamed})
                    s.messages.append({"role": "user", "content": text})
                    prefix = ""
                    continue
                if cut:
                    outcome = "interrupted"
                    return
                s.messages.append({"role": "assistant", "content": reply})
                await self.publish(s, "message.complete", {"text": reply, "outcome": "completed"}, aid)
                return
        finally:
            if outcome == "interrupted":
                s.messages.append({"role": "assistant", "content": streamed or "(interrupted)"})
                await self.publish(s, "message.complete", {"text": streamed, "outcome": "interrupted"}, aid)
            s.pending = [r for r in s.pending if r["admission_id"] != aid]
            s.running_aid = None
            s.last_active = time.time()
            if not s.title:
                s.title = row["text"][:40]
            self._drain(s)
            await self.publish_info(s)

    async def _child_finishes(self, s: FakeSession, child: str, text: str) -> None:
        await asyncio.sleep(self.bg_seconds)
        s.children.pop(child, None)
        await self.publish(s, "subagent.complete", {"subagent_id": child, "status": "completed"})
        # Hermes wakes itself with the child's result: an automation turn nobody typed.
        aid = f"a{next(self._n)}"
        s.pending.append({"admission_id": aid, "text": "", "status": "queued", "automation": True,
                          "display_kind": "hidden", "client": {"name": "hermes", "kind": "automation"}})
        self._drain(s)
        await self.publish_info(s)

    async def _ask(self, s: FakeSession, aid: str) -> str | None:
        kind = self.prompt_kind
        if kind not in ("approval", "clarify", "open"):
            return None
        pid = uuid.uuid4().hex
        if kind == "approval":
            prompt = {"kind": "approval", "prompt_id": pid, "execution_generation": s.generation,
                      "command": os.environ.get("FAKE_COMMAND", "rm -rf ~/projects/athena/build && npm run deploy"),
                      "description": "recursive delete", "choices": ["once", "deny", "session", "always"]}
        else:
            prompt = {"kind": "clarify", "prompt_id": pid, "execution_generation": s.generation,
                      "question": "Which environment should I deploy to?" if kind == "clarify"
                      else "What should the release be called?",
                      "choices": ["Staging", "Production", "Both"] if kind == "clarify" else [],
                      "multi_select": False}
        event = asyncio.Event()
        s.prompts[pid] = {**prompt, "_event": event}
        await self.publish(s, f"{prompt['kind']}.request", prompt, aid)
        while not event.is_set():
            if s.interrupted:
                break
            await asyncio.sleep(0.05)
        entry = s.prompts.pop(pid)
        await self.publish(s, f"{prompt['kind']}.settled",
                           {"prompt_id": pid, "execution_generation": s.generation}, aid)
        if s.interrupted:
            return None
        answer = entry.get("_answer")
        return "skip" if answer == "" else answer

    @property
    def running(self) -> bool:
        return any(s.running_aid for s in self.sessions.values())


class Refusal(Exception):
    def __init__(self, reason, **data):
        super().__init__(reason)
        self.reason, self.data = reason, data


# ── the fake `hermes gateway tickets --serve --json` ─────────────────────────────────────────

def tickets_cli() -> int:
    origin = os.environ.get("FAKE_GATEWAY_ORIGIN", "")
    if not origin:
        print(json.dumps({"type": "error", "error": {"code": "absent", "message": "gateway absent"}}),
              flush=True)
        return 5
    print(json.dumps({"type": "hello", "protocol": 1, "endpoint": {
        "api_origin": origin, "profile_id": "/fake",
        "instance_id": os.environ.get("FAKE_GATEWAY_INSTANCE", "")}}), flush=True)
    for line in sys.stdin:
        try:
            req = json.loads(line)
        except ValueError:
            print(json.dumps({"id": None, "ok": False, "error": {"code": "invalid_request"}}), flush=True)
            continue
        print(json.dumps({"id": req.get("id"), "ok": True, "ticket": f"fake-{uuid.uuid4().hex}",
                          "expires_in": 30}), flush=True)
    return 0


def tickets_bin(gw: FakeGateway, directory: str | None = None) -> str:
    """An executable standing in for `hermes`, whose `gateway tickets --serve` reaches ``gw``."""
    directory = directory or tempfile.mkdtemp(prefix="fake-hermes-")
    path = Path(directory) / "hermes"
    path.write_text("#!/bin/sh\n"
                    f"FAKE_GATEWAY_ORIGIN=http://127.0.0.1:{gw.port} "
                    f"FAKE_GATEWAY_INSTANCE={gw.instance_id} "
                    f"exec {sys.executable} {Path(__file__).resolve()} \"$@\"\n")
    path.chmod(0o700)
    return str(path)


def _load_bridge():
    if "hermes_evenhub_bridge" in sys.modules:
        return
    spec = importlib.util.spec_from_file_location(
        "hermes_evenhub_bridge", str(ROOT / "__init__.py"), submodule_search_locations=[str(ROOT)])
    pkg = importlib.util.module_from_spec(spec)
    sys.modules["hermes_evenhub_bridge"] = pkg
    spec.loader.exec_module(pkg)


class FakeTranscriber:
    def __init__(self):
        self.calls = 0

    def transcribe(self, pcm: bytes) -> str:
        self.calls += 1
        every = int(os.environ.get("FAKE_ASR_FAIL_EVERY", "0"))
        if every and self.calls % every == 0:
            raise RuntimeError("fake ASR failure")
        return f"Question {self.calls}: what is the status of my projects?"


async def main() -> None:
    _load_bridge()
    from hermes_evenhub_bridge import projects as PR
    from hermes_evenhub_bridge.config import BridgeConfig
    from hermes_evenhub_bridge.connections import ConnectionRegistry
    from hermes_evenhub_bridge.gateway_sessions import GatewaySessions
    from hermes_evenhub_bridge.server import BridgeServer

    gw = FakeGateway()
    await gw.start(int(os.environ.get("FAKE_GATEWAY_PORT", "0")))
    projects, coding_projects = [], []
    if os.environ.get("FAKE_PROJECTS"):
        for d in FAKE_PROJECT_DIRS.values():
            os.makedirs(d, exist_ok=True)
        coding_projects = [PR.ProjectInfo("p_parser", "Parser", FAKE_PROJECT_DIRS["parser"],
                                          (FAKE_PROJECT_DIRS["parser"],))]
        projects = [PR.ProjectInfo("p_athena", "Athena", FAKE_PROJECT_DIRS["athena"], (FAKE_PROJECT_DIRS["athena"],)),
                    PR.ProjectInfo("p_garden", "Garden planner", FAKE_PROJECT_DIRS["garden"], (FAKE_PROJECT_DIRS["garden"],))]

    def load_projects(home=None):
        return list(coding_projects if home == CODING_HOME else projects)

    registry = ConnectionRegistry()
    transcriber = FakeTranscriber()
    state = Path(tempfile.mkdtemp(prefix="fake-g2-state-")) / "state.json"
    sessions = GatewaySessions(registry, list_rows=gw.list_rows, read_history=gw.history,
                               transcribe=transcriber.transcribe, load_projects=load_projects,
                               state_path=state, hermes_bin=tickets_bin(gw), version="fake")
    port = int(os.environ.get("EVENHUB_BRIDGE_PORT", "8766"))
    server = BridgeServer(BridgeConfig(token=os.environ.get("EVENHUB_BRIDGE_TOKEN", "dev"),
                                       ws_host="127.0.0.1", ws_port=port), registry, sessions)
    await server.start("127.0.0.1")
    sessions.start()
    CONTROL_FILE.write_text(json.dumps({"port": gw.port}))
    print(f"fake gateway on :{gw.port}; bridge (gateway mode) on ws://127.0.0.1:{server.port} (token: dev)",
          flush=True)
    await asyncio.Event().wait()


async def desktop(text: str) -> None:
    """Send a message as Desktop would, into the chat the glasses have open."""
    port = json.loads(CONTROL_FILE.read_text())["port"]
    async with websockets.connect(
            f"ws://127.0.0.1:{port}/api/ws",
            subprotocols=["hermes-gateway-v1", f"hermes-gateway-ticket.fake-{uuid.uuid4().hex}"]) as ws:
        await ws.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "fake.desktop",
                                  "params": {"text": text}}))
        print(await ws.recv())


if __name__ == "__main__":
    if sys.argv[1:3] == ["gateway", "tickets"]:
        sys.exit(tickets_cli())
    if sys.argv[1:2] == ["desktop"]:
        asyncio.run(desktop(" ".join(sys.argv[2:]) or "hi from desktop"))
        sys.exit(0)
    asyncio.run(main())
