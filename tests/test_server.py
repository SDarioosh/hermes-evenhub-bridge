import asyncio, json, pytest, websockets
from hermes_evenhub_bridge.server import BridgeServer
from hermes_evenhub_bridge.config import BridgeConfig
from hermes_evenhub_bridge.connections import ConnectionRegistry


class FakeAdapter:
    def __init__(self, fail_text=False):
        self.calls = []
        self._fail_text = fail_text
    async def on_text(self, chat_id, text):
        if self._fail_text:
            raise RuntimeError("boom")
        self.calls.append(("text", chat_id, text))
    async def on_sessions_list(self, chat_id): self.calls.append(("list", chat_id))
    async def on_sessions_switch(self, chat_id, sid): self.calls.append(("switch", chat_id, sid))
    async def on_sessions_new(self, chat_id): self.calls.append(("new", chat_id))
    async def on_stop(self, chat_id): self.calls.append(("stop", chat_id))
    async def on_queue_now(self, chat_id): self.calls.append(("queue.now", chat_id))
    async def on_audio(self, chat_id, pcm): self.calls.append(("audio", chat_id, bytes(pcm)))
    async def on_models_list(self, chat_id): self.calls.append(("models", chat_id))
    async def on_model_set(self, chat_id, provider, model):
        self.calls.append(("model", chat_id, provider, model))
    def refresh_status(self): pass


async def _serve(token="secret", adapter=None):
    reg = ConnectionRegistry()
    ad = adapter or FakeAdapter()
    srv = BridgeServer(BridgeConfig(ws_host="127.0.0.1", ws_port=0, token=token), reg, ad)
    port = await srv.start()
    return srv, reg, ad, port


async def _hello(port, token="secret"):
    ws = await websockets.connect(f"ws://127.0.0.1:{port}")
    await ws.send(json.dumps({"t": "hello", "token": token, "device": "g2"}))
    return ws


@pytest.mark.asyncio
async def test_bad_token_is_rejected():
    srv, reg, ad, port = await _serve()
    try:
        async with await websockets.connect(f"ws://127.0.0.1:{port}") as ws:
            await ws.send(json.dumps({"t": "hello", "token": "wrong", "device": "g2"}))
            with pytest.raises(websockets.ConnectionClosed):
                await asyncio.wait_for(ws.recv(), 2)
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_empty_configured_token_rejects_all():
    srv, reg, ad, port = await _serve(token="")
    try:
        async with await websockets.connect(f"ws://127.0.0.1:{port}") as ws:
            await ws.send(json.dumps({"t": "hello", "token": "", "device": "g2"}))
            with pytest.raises(websockets.ConnectionClosed):
                await asyncio.wait_for(ws.recv(), 2)
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_malformed_hello_closes():
    srv, reg, ad, port = await _serve()
    try:
        async with await websockets.connect(f"ws://127.0.0.1:{port}") as ws:
            await ws.send("not json")
            with pytest.raises(websockets.ConnectionClosed):
                await asyncio.wait_for(ws.recv(), 2)
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_hello_ok_then_text_and_audio_routed():
    srv, reg, ad, port = await _serve()
    try:
        async with await _hello(port) as ws:
            ok = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert ok["t"] == "hello.ok"
            assert reg.is_connected("g2")
            await ws.send(json.dumps({"t": "text", "text": "hi"}))
            await ws.send(json.dumps({"t": "audio.start"}))
            await ws.send(b"\x01\x02\x03\x04")
            await ws.send(json.dumps({"t": "audio.stop"}))
            await asyncio.sleep(0.2)
        assert ("text", "g2", "hi") in ad.calls
        assert ("audio", "g2", b"\x01\x02\x03\x04") in ad.calls
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_pcm_overflow_drops_stream(monkeypatch):
    import hermes_evenhub_bridge.server as srv_mod
    monkeypatch.setattr(srv_mod, "_MAX_PCM_BYTES", 4)  # tiny cap for the test
    srv, reg, ad, port = await _serve()
    try:
        async with await _hello(port) as ws:
            await asyncio.wait_for(ws.recv(), 2)  # hello.ok
            await ws.send(json.dumps({"t": "audio.start"}))
            await ws.send(b"\x01\x02\x03\x04\x05\x06")  # exceeds the 4-byte cap
            err = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert err["t"] == "error"
            await ws.send(json.dumps({"t": "audio.stop"}))
            await asyncio.sleep(0.2)
        # Overflowed stream is discarded: on_audio gets empty bytes, not the flood.
        audio = [c for c in ad.calls if c[0] == "audio"]
        assert audio == [("audio", "g2", b"")]
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_non_string_token_rejected():
    srv, reg, ad, port = await _serve()
    try:
        async with await websockets.connect(f"ws://127.0.0.1:{port}") as ws:
            await ws.send(json.dumps({"t": "hello", "token": 12345, "device": "g2"}))
            with pytest.raises(websockets.ConnectionClosed):
                await asyncio.wait_for(ws.recv(), 2)
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_binary_outside_audio_stream_ignored():
    srv, reg, ad, port = await _serve()
    try:
        async with await _hello(port) as ws:
            await asyncio.wait_for(ws.recv(), 2)  # hello.ok
            await ws.send(b"\xde\xad")            # no audio.start yet -> ignored
            await ws.send(json.dumps({"t": "audio.start"}))
            await ws.send(b"\x01\x02")
            await ws.send(json.dumps({"t": "audio.stop"}))
            await asyncio.sleep(0.2)
        audio = [c for c in ad.calls if c[0] == "audio"]
        assert audio == [("audio", "g2", b"\x01\x02")]
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_bad_field_sends_error_and_keeps_connection():
    srv, reg, ad, port = await _serve()
    try:
        async with await _hello(port) as ws:
            await asyncio.wait_for(ws.recv(), 2)  # hello.ok
            await ws.send(json.dumps({"t": "sessions.switch"}))  # missing id
            err = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert err["t"] == "error"
            await ws.send(json.dumps({"t": "text", "text": "still alive"}))
            await asyncio.sleep(0.2)
        assert ("text", "g2", "still alive") in ad.calls
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_adapter_exception_sends_error_and_keeps_connection():
    srv, reg, ad, port = await _serve(adapter=FakeAdapter(fail_text=True))
    try:
        async with await _hello(port) as ws:
            await asyncio.wait_for(ws.recv(), 2)  # hello.ok
            await ws.send(json.dumps({"t": "text", "text": "boom"}))
            err = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert err["t"] == "error"
            await ws.send(json.dumps({"t": "sessions.new"}))   # connection still alive
            await asyncio.sleep(0.2)
        assert ("new", "g2") in ad.calls
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_audio_buffer_cleared_after_failed_on_audio():
    class FailingOnceAudio(FakeAdapter):
        def __init__(self):
            super().__init__()
            self._failed = False
        async def on_audio(self, chat_id, pcm):
            if not self._failed:
                self._failed = True
                raise RuntimeError("boom")
            self.calls.append(("audio", chat_id, bytes(pcm)))

    srv, reg, ad, port = await _serve(adapter=FailingOnceAudio())
    try:
        async with await _hello(port) as ws:
            await asyncio.wait_for(ws.recv(), 2)  # hello.ok
            await ws.send(json.dumps({"t": "audio.start"}))
            await ws.send(b"\xaa\xbb")
            await ws.send(json.dumps({"t": "audio.stop"}))   # on_audio raises
            err = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert err["t"] == "error"
            await ws.send(json.dumps({"t": "audio.start"}))
            await ws.send(b"\x01")
            await ws.send(json.dumps({"t": "audio.stop"}))
            await asyncio.sleep(0.2)
        audio = [c for c in ad.calls if c[0] == "audio"]
        assert audio == [("audio", "g2", b"\x01")]   # no leftover bytes from the failed stream
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_hello_ok_advertises_models_and_routes_model_frames():
    srv, reg, ad, port = await _serve()
    try:
        async with await _hello(port) as ws:
            ok = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert ok["caps"] == {"models": True, "queue": True, "queueNow": True,
                                  "prompts": True, "projects": True}
            await ws.send(json.dumps({"t": "models.list"}))
            await ws.send(json.dumps({"t": "model.set", "provider": "gemini", "model": "g3"}))
            await ws.send(json.dumps({"t": "model.set", "provider": "gemini"}))  # no model
            err = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert err["t"] == "error"
        assert ("models", "g2") in ad.calls
        assert ("model", "g2", "gemini", "g3") in ad.calls
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_profile_frames_route_to_a_profile_aware_adapter_only():
    class ProfileAdapter(FakeAdapter):
        async def on_profiles_list(self, chat_id): self.calls.append(("profiles", chat_id))
        async def on_profile_set(self, chat_id, name, new_chat=True):
            self.calls.append(("profile", chat_id, name, new_chat))

    srv, reg, ad, port = await _serve(adapter=ProfileAdapter())
    try:
        async with await _hello(port) as ws:
            await asyncio.wait_for(ws.recv(), 2)  # hello.ok
            await ws.send(json.dumps({"t": "profiles.list"}))
            await ws.send(json.dumps({"t": "profile.set", "name": "coding"}))
            await ws.send(json.dumps({"t": "profile.set", "name": "default", "chat": False}))
            await ws.send(json.dumps({"t": "profile.set"}))  # no name
            err = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert err["t"] == "error"
        assert ("profiles", "g2") in ad.calls
        # A new chat unless the app says `chat: false`.
        assert ("profile", "g2", "coding", True) in ad.calls
        assert ("profile", "g2", "default", False) in ad.calls
    finally:
        await srv.stop()
    # An adapter without profiles (the messaging route) refuses them.
    srv, reg, ad, port = await _serve()
    try:
        async with await _hello(port) as ws:
            await asyncio.wait_for(ws.recv(), 2)
            await ws.send(json.dumps({"t": "profiles.list"}))
            assert json.loads(await asyncio.wait_for(ws.recv(), 2))["t"] == "error"
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_heartbeat_ping_keeps_idle_socket_talking(monkeypatch):
    from hermes_evenhub_bridge import server as server_mod
    monkeypatch.setattr(server_mod, "HEARTBEAT_SECONDS", 0.05)
    srv, reg, ad, port = await _serve()
    try:
        async with await _hello(port) as ws:
            await asyncio.wait_for(ws.recv(), 2)  # hello.ok
            ping = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert ping == {"t": "ping"}
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_hello_ok_reports_a_running_turn():
    class BusyAdapter(FakeAdapter):
        def _is_busy(self, chat_id): return chat_id == "g2"
    srv, reg, ad, port = await _serve(adapter=BusyAdapter())
    try:
        async with await _hello(port) as ws:
            ok = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert ok["busy"] is True
    finally:
        await srv.stop()


@pytest.mark.asyncio
@pytest.mark.parametrize("device", [{"a": 1}, ["x"], 7, "", "d" * 65])
async def test_odd_device_names_fall_back_to_g2(device):
    srv, reg, ad, port = await _serve()
    try:
        async with await websockets.connect(f"ws://127.0.0.1:{port}") as ws:
            await ws.send(json.dumps({"t": "hello", "token": "secret", "device": device}))
            ok = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert ok["t"] == "hello.ok" and ok["busy"] is False
            assert reg.chat_ids() == ["g2"]
    finally:
        await srv.stop()


class ModeAdapter(FakeAdapter):
    async def on_text(self, chat_id, text, mode=None):
        self.calls.append(("text", chat_id, text, mode))
    def queued_messages(self, chat_id):
        return ["waiting"]


@pytest.mark.asyncio
async def test_text_mode_is_routed_and_hello_ok_reports_the_queue():
    srv, reg, ad, port = await _serve(adapter=ModeAdapter())
    try:
        async with await _hello(port) as ws:
            ok = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert ok["caps"]["queue"] is True
            assert ok["queued"] == ["waiting"]
            await ws.send(json.dumps({"t": "text", "text": "a", "mode": "queue"}))
            await ws.send(json.dumps({"t": "text", "text": "b", "mode": "now"}))
            await ws.send(json.dumps({"t": "text", "text": "c", "mode": "bogus"}))
            await asyncio.sleep(0.2)
        assert ("text", "g2", "a", "queue") in ad.calls
        assert ("text", "g2", "b", "now") in ad.calls
        assert ("text", "g2", "c", None) in ad.calls   # unknown mode: a plain message
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_queue_now_is_routed_and_advertised():
    srv, reg, ad, port = await _serve(adapter=ModeAdapter())
    try:
        async with await _hello(port) as ws:
            ok = json.loads(await asyncio.wait_for(ws.recv(), 2))
            assert ok["caps"]["queueNow"] is True
            await ws.send(json.dumps({"t": "queue.now"}))
            await asyncio.sleep(0.2)
        assert ("queue.now", "g2") in ad.calls
    finally:
        await srv.stop()


class PromptAdapter(FakeAdapter):
    def pending_prompts(self, chat_id):
        return [{"t": "prompt", "id": "p1", "kind": "approval", "title": "x", "text": "", "choices": []}]

    async def on_prompt_reply(self, chat_id, pid, choice=None, text=None):
        self.calls.append(("reply", chat_id, pid, choice, text))


@pytest.mark.asyncio
async def test_prompts_replayed_in_hello_ok_and_replies_routed():
    srv, reg, ad, port = await _serve(adapter=PromptAdapter())
    try:
        ws = await websockets.connect(f"ws://127.0.0.1:{port}")
        await ws.send(json.dumps({"t": "hello", "token": "secret", "device": "g2",
                                  "caps": {"prompts": True}}))
        ok = json.loads(await asyncio.wait_for(ws.recv(), 2))
        assert ok["caps"]["prompts"] is True and ok["prompts"][0]["id"] == "p1"
        assert reg.client_cap("g2", "prompts")
        for bad in ({"id": "p1"}, {"id": "p1", "choice": "once", "text": "x"}, {"choice": "once"},
                    {"id": "p1", "choice": 3}):
            await ws.send(json.dumps({"t": "prompt.reply", **bad}))
            assert json.loads(await asyncio.wait_for(ws.recv(), 2))["t"] == "error"
        await ws.send(json.dumps({"t": "prompt.reply", "id": "p1", "choice": "once"}))
        await ws.send(json.dumps({"t": "prompt.reply", "id": "p1", "text": "Orion"}))
        for _ in range(50):
            if len(ad.calls) >= 2:
                break
            await asyncio.sleep(0.02)
        assert ad.calls == [("reply", "g2", "p1", "once", None), ("reply", "g2", "p1", None, "Orion")]
        await ws.close()
    finally:
        await srv.stop()


@pytest.mark.asyncio
async def test_app_without_caps_is_not_offered_cards():
    srv, reg, ad, port = await _serve()
    try:
        ws = await _hello(port)
        ok = json.loads(await asyncio.wait_for(ws.recv(), 2))
        assert "prompts" not in ok
        assert not reg.client_cap("g2", "prompts")
        await ws.close()
    finally:
        await srv.stop()


class ProjectAdapter(FakeAdapter):
    async def on_sessions_new(self, chat_id, project=None):
        self.calls.append(("new", chat_id, project))


@pytest.mark.asyncio
async def test_sessions_new_carries_an_optional_project():
    srv, reg, ad, port = await _serve(adapter=ProjectAdapter())
    try:
        ws = await _hello(port)
        await asyncio.wait_for(ws.recv(), 2)
        await ws.send(json.dumps({"t": "sessions.new", "project": 7}))
        assert json.loads(await asyncio.wait_for(ws.recv(), 2))["t"] == "error"
        await ws.send(json.dumps({"t": "sessions.new", "project": "p_a"}))
        await ws.send(json.dumps({"t": "sessions.new"}))
        for _ in range(50):
            if len(ad.calls) >= 2:
                break
            await asyncio.sleep(0.02)
        assert ad.calls == [("new", "g2", "p_a"), ("new", "g2", None)]
        await ws.close()
    finally:
        await srv.stop()
