import json

CLIENT_TYPES = {
    "hello",
    "sessions.list",
    "sessions.switch",
    "sessions.new",
    "text",
    "stop",
    "queue.now",
    "audio.start",
    "audio.stop",
    "models.list",
    "model.set",
    "profiles.list",
    "profile.set",
    "prompt.reply",
}


def parse_client(raw: str) -> dict:
    m = json.loads(raw)
    if not isinstance(m, dict) or m.get("t") not in CLIENT_TYPES:
        raise ValueError(f"bad client msg: {raw!r}")
    return m


def hello_ok(active, caps=None, busy=False, queued=None, prompts=None, heartbeat=None):
    msg = {"t": "hello.ok", "caps": caps or {}, "active": active, "busy": busy,
           "queued": list(queued or [])}
    if prompts:
        msg["prompts"] = list(prompts)
    if heartbeat:
        # Seconds between the bridge's pings on this socket; the app sets its silence limit from it.
        msg["heartbeat"] = int(heartbeat)
    return json.dumps(msg)


def prompt(pid, kind, title, text="", choices=(), other=False, can_skip=False):
    """A question Hermes is waiting on (caps.prompts): an exec approval or a clarify.
    ``choices`` are ``{"id", "label"}`` rows; ``other`` means a spoken answer is accepted."""
    msg = {"t": "prompt", "id": pid, "kind": kind, "title": title, "text": text,
           "choices": [dict(c) for c in choices]}
    if other:
        msg["other"] = True
    if can_skip:
        msg["skip"] = True
    return msg


def prompt_frame(payload):
    return json.dumps(payload)


def prompt_done(pid):
    """The prompt ``pid`` is answered, withdrawn or timed out: take it off the glasses."""
    return json.dumps({"t": "prompt.done", "id": pid})


def queue(items):
    """The messages waiting to run after the current turn, in the order they will run."""
    return json.dumps({"t": "queue", "items": list(items)})


def turn_start(text, origin=None):
    """A message the app sent with a send mode is now running as a turn. ``origin``
    (caps.live): a turn started elsewhere (``desktop``, ``hermes`` for an automation)."""
    msg = {"t": "turn.start", "text": text}
    if origin:
        msg["from"] = origin
    return json.dumps(msg)


def models(current_model, current_provider, providers, note=""):
    msg = {
        "t": "models",
        "current": {"model": current_model or "", "provider": current_provider or ""},
        "providers": providers,
    }
    if note:
        msg["note"] = note
    return json.dumps(msg)


def model_result(ok, text):
    return json.dumps({"t": "model", "ok": ok, "text": text})


def profiles(current, names):
    """The Hermes profiles the glasses can use (caps.profiles); ``current`` is the device's."""
    return json.dumps({"t": "profiles", "current": current,
                       "items": [{"name": n, "current": n == current} for n in names]})


def profile_result(ok, text, current=""):
    return json.dumps({"t": "profile", "ok": ok, "text": text, "current": current})


def sessions(items, active, projects=None):
    msg = {"t": "sessions", "items": items, "active": active}
    if projects is not None:
        msg["projects"] = list(projects)
    return json.dumps(msg)


def active(sid):
    return json.dumps({"t": "active", "id": sid})


def history(sid, items, ok=True):
    return json.dumps({"t": "history", "id": sid, "items": items, "ok": ok})


def transcript(text):
    return json.dumps({"t": "transcript", "text": text})


def assistant(text):
    return json.dumps({"t": "assistant", "text": text})


def assistant_delta(text: str) -> str:
    return json.dumps({"t": "assistant.delta", "text": text})


def tool_start(name, label="", emoji=""):
    msg = {"t": "tool.start", "name": name}
    if label: msg["label"] = label
    if emoji: msg["emoji"] = emoji
    return json.dumps(msg)


def tool_end(name, ok=True):
    return json.dumps({"t": "tool.end", "name": name, "ok": ok})


def turn_done():
    return json.dumps({"t": "turn.done"})


def background(n):
    """How many subagents / background processes Hermes still has running for the chat."""
    return json.dumps({"t": "background", "n": n})


def ping():
    return json.dumps({"t": "ping"})


def error(msg):
    return json.dumps({"t": "error", "msg": msg})
