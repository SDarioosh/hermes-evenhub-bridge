"""ntfy push: config, message building, the real HTTP post, and failure handling."""
import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from hermes_evenhub_bridge.config import BridgeConfig
from hermes_evenhub_bridge.ntfy import (
    NtfyConfig, NtfyPusher, build_message, parse_priority, parse_style, parse_topic, parse_url,
    preview)


def test_disabled_without_url_and_topic(monkeypatch):
    for key in ("EVENHUB_NTFY_URL", "EVENHUB_NTFY_TOPIC", "EVENHUB_NTFY_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    assert not BridgeConfig.from_env().ntfy.enabled
    monkeypatch.setenv("EVENHUB_NTFY_URL", "https://h.example/")
    assert not BridgeConfig.from_env().ntfy.enabled
    monkeypatch.setenv("EVENHUB_NTFY_TOPIC", "evenhub")
    cfg = BridgeConfig.from_env().ntfy
    assert cfg.enabled and cfg.url == "https://h.example" and cfg.topic == "evenhub"


def test_token_never_in_repr():
    assert "secret" not in repr(NtfyConfig(url="http://x", topic="t", token="secret"))
    assert "secret" not in repr(BridgeConfig(ntfy=NtfyConfig(token="secret")))


def test_parsers_reject_bad_values():
    assert parse_url("ftp://x") == "" and parse_url("not a url") == "" and parse_url("") == ""
    assert parse_url("http://127.0.0.1:8091/") == "http://127.0.0.1:8091"
    assert parse_topic("even hub") == "" and parse_topic("a/b") == "" and parse_topic("evenhub") == "evenhub"
    assert parse_priority("HIGH") == "high" and parse_priority("urgent!") == "default"
    assert parse_style("Preview") == "preview" and parse_style("") == "short" and parse_style("x") == "short"


def test_preview_is_the_first_real_line_plain_and_short():
    assert preview("\n\n**Done.** Built it.\nSecond line") == "Done. Built it."
    assert preview("# Title\nbody") == "Title"
    assert preview("   \n  ") == "" and preview("") == ""
    long = preview("word " * 100)
    assert len(long) == 200 and long.endswith("...")


def test_message_maps_priority_and_topic():
    msg = build_message(NtfyConfig(url="http://x", topic="evenhub", priority="high"), "hi")
    assert msg == {"topic": "evenhub", "title": "Hermes", "message": "hi", "priority": 4,
                   "tags": ["eyeglasses"]}


def test_attention_pushes_are_at_least_high_priority():
    low = NtfyConfig(url="http://x", topic="t", priority="low")
    msg = build_message(low, "Needs your approval", "approval")
    assert msg["priority"] == 4 and msg["title"] == "Hermes needs you" and msg["tags"] == ["raised_hand"]
    assert build_message(NtfyConfig(url="http://x", topic="t", priority="max"), "x", "question")["priority"] == 5
    assert build_message(low, "x")["priority"] == 2


async def _sent(cfg, *calls):
    got = []
    pusher = NtfyPusher(cfg, post=lambda c, m: got.append(m))
    for call in calls:
        await pusher.notify(*call)
    return got


@pytest.mark.asyncio
async def test_short_style_says_nothing_from_the_reply():
    cfg = NtfyConfig(url="http://x", topic="t")
    got = await _sent(cfg, ("reply", "Secret plan: do X"), ("approval",), ("question", "ignored"))
    assert [m["message"] for m in got] == ["Reply ready", "Needs your approval", "Has a question for you"]
    assert "Secret" not in json.dumps(got)
    assert await _sent(cfg, ("reply", "   ")) == []


@pytest.mark.asyncio
async def test_preview_style_shows_the_reply_but_attention_stays_fixed():
    cfg = NtfyConfig(url="http://x", topic="t", style="preview")
    got = await _sent(cfg, ("reply", "**Done.** Built it.\nmore"), ("approval", "rm -rf /"))
    assert [m["message"] for m in got] == ["Done. Built it.", "Needs your approval"]


class _Capture(BaseHTTPRequestHandler):
    seen: list = []
    status = 200

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        _Capture.seen.append((self.path, self.headers.get("Authorization"),
                              self.headers.get("Content-Type"), json.loads(body)))
        self.send_response(_Capture.status)
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, *a):
        pass


@pytest.fixture
def server():
    _Capture.seen, _Capture.status = [], 200
    srv = HTTPServer(("127.0.0.1", 0), _Capture)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_port}"
    srv.shutdown()


@pytest.mark.asyncio
async def test_posts_json_with_bearer_token(server):
    pusher = NtfyPusher(NtfyConfig(url=server, topic="evenhub", token="tk_abc", style="preview"))
    assert await pusher.notify("reply", "Café ready \u2713\nmore")
    path, auth, ctype, body = _Capture.seen[0]
    assert path == "/" and auth == "Bearer tk_abc" and ctype == "application/json"
    assert body["topic"] == "evenhub" and body["message"] == "Café ready \u2713"


@pytest.mark.asyncio
async def test_no_token_means_no_auth_header(server):
    assert await NtfyPusher(NtfyConfig(url=server, topic="t")).notify("reply", "hi")
    assert _Capture.seen[0][1] is None


@pytest.mark.asyncio
async def test_disabled_or_empty_sends_nothing(server):
    assert not await NtfyPusher(NtfyConfig()).notify("reply", "hi")
    assert not await NtfyPusher(NtfyConfig(url=server, topic="t")).notify("reply", "   ")
    assert _Capture.seen == []


@pytest.mark.asyncio
async def test_failure_never_raises_logs_once_and_hides_token(server, caplog):
    _Capture.status = 403
    pusher = NtfyPusher(NtfyConfig(url=server, topic="t", token="tk_secret"))
    with caplog.at_level(logging.WARNING, logger="hermes-evenhub-bridge"):
        assert not await pusher.notify("reply", "one")
        assert not await pusher.notify("reply", "two")
    assert len(caplog.records) == 1 and "tk_secret" not in caplog.text
    _Capture.status = 200
    assert await pusher.notify("reply", "three")
    _Capture.status = 500
    with caplog.at_level(logging.WARNING, logger="hermes-evenhub-bridge"):
        await pusher.notify("reply", "four")
    assert len(caplog.records) == 2  # a new outage logs again


@pytest.mark.asyncio
async def test_unreachable_server_is_not_an_error():
    assert not await NtfyPusher(NtfyConfig(url="http://127.0.0.1:1", topic="t")).notify("reply", "hi")
