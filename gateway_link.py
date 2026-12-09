"""The bridge's connection to the Hermes gateway as a client, the way Desktop and the TUI talk to it.

`hermes gateway tickets --serve --json` stays open on one pipe and mints a single-use
`interactive` ticket for every dial; the ticket opens the gateway's `/api/ws` socket
(`hermes-gateway-v1`, JSON-RPC 2.0). Requests are answered by id; session events arrive as
`{"method": "event", "params": {...}}` and are handed, in order, to ``on_event``.

No Hermes imports: this runs inside the gateway (as a plugin) and in tests against a fake one.
Tickets are credentials: they are never logged or put in an error.
"""
from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import os
import shutil
from pathlib import Path
from typing import Any, Awaitable, Callable

import websockets

log = logging.getLogger("hermes-evenhub-bridge")
# The handshake carries the ticket as a subprotocol, and websockets logs request headers at
# DEBUG: the gateway socket gets its own logger that never goes below INFO.
_ws_log = logging.getLogger("hermes-evenhub-bridge.gateway-ws")
_ws_log.setLevel(logging.INFO)

WS_PROTOCOL = "hermes-gateway-v1"
TICKET_PREFIX = "hermes-gateway-ticket."
RPC_TIMEOUT = 30.0
HELLO_TIMEOUT = 90.0  # a first `hermes` start after an update can take most of a minute
PING_SECONDS = 20.0
BACKOFF = (1, 2, 4, 8, 15, 30)
MAX_FRAME = 16 * 1024 * 1024


class GatewayError(Exception):
    """The gateway answered a request with a refusal; ``str(exc)`` is its reason code."""

    def __init__(self, reason: str, data: dict | None = None):
        super().__init__(reason)
        self.reason = reason
        self.data = data or {}


class GatewayDown(GatewayError):
    """No connection to the gateway (yet, or any more): the request was not answered."""

    def __init__(self, reason: str = "gateway_unavailable"):
        super().__init__(reason)


def default_hermes_bin() -> str:
    found = os.environ.get("EVENHUB_HERMES_BIN") or shutil.which("hermes")
    return found or str(Path.home() / ".local" / "bin" / "hermes")


class TicketChannel:
    """One long-lived `hermes gateway tickets --serve --json` process."""

    def __init__(self, argv: list[str]):
        self._argv = argv
        self._proc: asyncio.subprocess.Process | None = None
        self._ids = itertools.count(1)
        self._lock = asyncio.Lock()
        self.endpoint: dict[str, Any] = {}

    @property
    def open(self) -> bool:
        return self._proc is not None and self._proc.returncode is None

    async def start(self) -> dict[str, Any]:
        await self.close()
        self._proc = await asyncio.create_subprocess_exec(
            *self._argv, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, limit=1024 * 1024)
        line = await asyncio.wait_for(self._proc.stdout.readline(), HELLO_TIMEOUT)
        hello = _json_line(line)
        if hello.get("type") != "hello" or not isinstance(hello.get("endpoint"), dict):
            error = hello.get("error") if isinstance(hello.get("error"), dict) else {}
            await self.close()
            raise GatewayDown(str(error.get("code") or "tickets_unavailable"))
        self.endpoint = hello["endpoint"]
        return self.endpoint

    async def ticket(self) -> str:
        async with self._lock:
            if not self.open:
                raise GatewayDown("tickets_closed")
            rid = next(self._ids)
            self._proc.stdin.write((json.dumps({"id": rid, "purpose": "interactive"}) + "\n").encode())
            await self._proc.stdin.drain()
            reply = _json_line(await asyncio.wait_for(self._proc.stdout.readline(), RPC_TIMEOUT))
        if reply.get("id") != rid or not reply.get("ok") or not isinstance(reply.get("ticket"), str):
            error = reply.get("error") if isinstance(reply.get("error"), dict) else {}
            await self.close()
            raise GatewayDown(str(error.get("code") or "ticket_unavailable"))
        return reply["ticket"]

    async def close(self) -> None:
        proc, self._proc = self._proc, None
        if proc is None or proc.returncode is not None:
            return
        with contextlib.suppress(Exception):
            proc.stdin.close()
        try:
            await asyncio.wait_for(proc.wait(), 5)
        except (asyncio.TimeoutError, ProcessLookupError):
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
            with contextlib.suppress(Exception):
                await proc.wait()


def _json_line(line: bytes) -> dict:
    try:
        value = json.loads(line.decode("utf-8", "replace")) if line else {}
    except ValueError:
        value = {}
    return value if isinstance(value, dict) else {}


def ws_url(endpoint: dict[str, Any]) -> str:
    origin = str(endpoint.get("api_origin") or "")
    return origin.replace("https:", "wss:", 1).replace("http:", "ws:", 1).rstrip("/") + "/api/ws"


class GatewayLink:
    """Keeps one authenticated `/api/ws` connection up, reconnecting with backoff.

    ``on_up`` runs after every (re)connect, before events flow to ``on_event`` (re-attach the held
    sessions there); ``on_down`` when the connection is lost."""

    def __init__(
        self,
        *,
        on_event: Callable[[dict], Awaitable[None]],
        on_up: Callable[[], Awaitable[None]] | None = None,
        on_down: Callable[[], Awaitable[None]] | None = None,
        client: dict | None = None,
        hermes_bin: str | None = None,
        backoff: tuple[float, ...] = BACKOFF,
    ):
        self._on_event = on_event
        self._on_up = on_up
        self._on_down = on_down
        self._client = client
        self._tickets = TicketChannel(
            [hermes_bin or default_hermes_bin(), "gateway", "tickets", "--serve", "--json"])
        self._backoff = backoff
        self._ws = None
        self._ids = itertools.count(1)
        self._pending: dict[int, asyncio.Future] = {}
        self._events: asyncio.Queue | None = None
        self._task: asyncio.Task | None = None
        self._up = asyncio.Event()
        self._went_up = False
        self.describe: dict[str, Any] = {}
        self.last_error = ""

    @property
    def up(self) -> bool:
        return self._up.is_set()

    async def wait_up(self, timeout: float) -> bool:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._up.wait(), timeout)
        return self.up

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        await self._tickets.close()

    async def rpc(self, method: str, *, timeout: float = RPC_TIMEOUT, **params) -> dict:
        ws = self._ws
        if ws is None:
            raise GatewayDown()
        rid = next(self._ids)
        future = asyncio.get_running_loop().create_future()
        self._pending[rid] = future
        try:
            try:
                await ws.send(json.dumps({"jsonrpc": "2.0", "id": rid, "method": method,
                                          "params": params}))
            except Exception as exc:
                raise GatewayDown("send_failed") from exc
            return await asyncio.wait_for(future, timeout)
        except asyncio.TimeoutError as exc:
            raise GatewayDown("timeout") from exc
        finally:
            self._pending.pop(rid, None)

    async def _run(self) -> None:
        attempt = 0
        while True:
            self._went_up = False
            try:
                await self._connect_once()
            except asyncio.CancelledError:
                raise
            except GatewayError as exc:
                self.last_error = exc.reason
                log.info("gateway link down: %s", exc.reason)
            except Exception as exc:  # a dial or protocol failure: retry like any other loss
                self.last_error = type(exc).__name__
                log.info("gateway link failed: %s", type(exc).__name__)
            if self._went_up:
                attempt = 0  # a connection that worked starts the backoff over
            delay = self._backoff[min(attempt, len(self._backoff) - 1)]
            attempt += 1
            await asyncio.sleep(delay)

    async def _connect_once(self) -> None:
        if not self._tickets.open:
            await self._tickets.start()
        endpoint = self._tickets.endpoint
        ticket = await self._tickets.ticket()
        url = ws_url(endpoint)
        async with websockets.connect(
                url, subprotocols=[WS_PROTOCOL, TICKET_PREFIX + ticket], open_timeout=10,
                max_size=MAX_FRAME, ping_interval=None, proxy=None, logger=_ws_log) as ws:
            if ws.subprotocol != WS_PROTOCOL:
                raise GatewayError("protocol_mismatch")
            self._ws = ws
            self._events = asyncio.Queue()
            reader = asyncio.create_task(self._read(ws))
            consumer = None
            pinger = None
            try:
                describe = await self.rpc("runtime.describe")
                if endpoint.get("instance_id") and describe.get("instance_id") != endpoint.get("instance_id"):
                    # The gateway was replaced between the hello and this dial: start over.
                    await self._tickets.close()
                    raise GatewayError("instance_changed")
                self.describe = describe
                if self._client:
                    with contextlib.suppress(GatewayError):
                        await self.rpc("client.capabilities", client=self._client)
                self._up.set()
                self._went_up = True
                self.last_error = ""
                log.info("gateway link up (%s)", url)
                if self._on_up is not None:
                    await self._on_up()
                consumer = asyncio.create_task(self._consume(self._events))
                pinger = asyncio.create_task(self._ping())
                done, _ = await asyncio.wait({reader, consumer, pinger},
                                             return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    if task.exception() is not None and not isinstance(task.exception(), GatewayDown):
                        log.warning("gateway link task failed: %r", task.exception())
            finally:
                self._up.clear()
                self._ws = None
                for task in (reader, consumer, pinger):
                    if task is not None:
                        task.cancel()
                        with contextlib.suppress(asyncio.CancelledError, Exception):
                            await task
                for future in self._pending.values():
                    if not future.done():
                        future.set_exception(GatewayDown("disconnected"))
                self._pending.clear()
                if self._on_down is not None:
                    with contextlib.suppress(Exception):
                        await self._on_down()
        raise GatewayDown("disconnected")

    async def _read(self, ws) -> None:
        async for raw in ws:
            try:
                frame = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(frame, dict):
                continue
            rid = frame.get("id")
            method = frame.get("method")
            if method == "event":
                params = frame.get("params")
                if isinstance(params, dict):
                    self._events.put_nowait(params)
            elif method is not None and rid is not None:
                # A server->client request (sudo, secret, a desktop bridge): not something the
                # glasses can answer. Fail it fast so the agent doesn't wait out its deadline.
                await ws.send(json.dumps({"jsonrpc": "2.0", "id": rid, "error": {
                    "code": -32601, "message": "not supported by the glasses bridge"}}))
            elif rid in self._pending:
                future = self._pending[rid]
                if future.done():
                    continue
                error = frame.get("error")
                if isinstance(error, dict):
                    data = error.get("data") if isinstance(error.get("data"), dict) else {}
                    reason = data.get("reason") or error.get("message") or "error"
                    future.set_exception(GatewayError(str(reason), data))
                else:
                    result = frame.get("result")
                    future.set_result(result if isinstance(result, dict) else {"value": result})

    async def _consume(self, queue: asyncio.Queue) -> None:
        while True:
            event = await queue.get()
            try:
                await self._on_event(event)
            except GatewayDown:
                raise
            except Exception:
                log.exception("gateway event %s failed", event.get("type"))

    async def _ping(self) -> None:
        while True:
            await asyncio.sleep(PING_SECONDS)
            await self.rpc("gateway.ping", timeout=10)
