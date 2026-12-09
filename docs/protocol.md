# Wire protocol

`server.py` ⇄ the glasses app speak one JSON frame protocol (plus raw binary PCM during an
audio stream). Every frame has a `t` (type) field.

> **The protocol is a contract.** `protocol.py` here and `protocol.ts` in the glasses app
> must stay in sync. Either side may change internals freely as long as these frames hold —
> when you change one, update the other in the same change.

## Client → bridge

| Frame | Payload | Meaning |
|---|---|---|
| `hello` | `token`, `device` | Authenticate + identify the device (this is the `chat_id`). |
| `text` | `text`, `mode?` | A typed/confirmed message → starts a turn. `mode` (`caps.queue`): `queue` runs it after the running turn, `now` interrupts that turn and runs it next, ahead of the queue. Either mode runs at once when nothing is running or waiting (answered by `turn.start`). Without `mode`, Hermes's `busy_input_mode` applies. |
| `stop` | — | Interrupt the current turn (`/stop`) and drop the queue. |
| `sessions.list` | — | Request the session list. |
| `sessions.switch` | `id` | Switch the active session. Answered by `active` + `history`, or by `error` + `history` with `ok=false` when Hermes refuses the switch. Switching to the session already open reloads its history (the app does this after a reconnect). |
| `sessions.new` | — | Start a new session (`/new`). Answered by `active` + `sessions` + `history`, or by `error` when Hermes could not start one. |
| `audio.start` / `audio.stop` | — | Bracket a PCM stream; raw binary frames in between are the audio. |
| `models.list` | — | Ask for the model choices (runs Hermes's `/model`; answered by `models`). |
| `model.set` | `provider`, `model` | Switch this device's chat route to a model (`/model <model> --provider <provider> --session`; answered by `model`). |

## Bridge → client

| Frame | Payload | Meaning |
|---|---|---|
| `hello.ok` | `active`, `caps`, `busy`, `queued` | Handshake accepted. `caps.queue: true` means `text` accepts `mode`, and `queued` is what is waiting now (it survives a reconnect). `caps.models: true` means `models.list` / `model.set` are supported. `busy: true` means a turn is still running for this device (a reconnect mid-reply), so its `turn.done` is still to come. |
| `assistant.delta` | `text` | Append-only chunk of the reply. |
| `tool.start` / `tool.end` | `name`, `ok` | A tool began / finished. |
| `turn.done` | — | The turn is complete (the gateway's per-turn guard cleared) and nothing is queued. |
| `queue` | `items` | The queued messages in run order, sent whenever the queue changes (`[]` when it empties or a different chat is opened). |
| `turn.start` | `text` | A message sent with a `mode` started running as a turn (sent instead of `turn.done` when a queued message follows). |
| `sessions` | `items`, `active` | The session list. |
| `active` | `id` | The active session changed. |
| `history` | `id`, `items`, `ok` | Stored user/assistant stream items for a session; `ok=false` means history could not be loaded. |
| `transcript` | `text` | A voice transcription result. |
| `models` | `current {model, provider}`, `providers [{slug, name, current, models, total}]`, `note?` | Model choices from Hermes's `/model` picker, current provider first, at most 19 providers and 100 models each (the current model is always kept; the app pages through long model lists). `providers` is empty and `note` holds Hermes's text when no picker list was available. |
| `model` | `ok`, `text` | Result of `model.set`: Hermes's confirmation or refusal text. `ok=false` only for a request the bridge refused before running it. |
| `ping` | — | Sent every 20 s (`EVENHUB_HEARTBEAT_SECONDS`) so the app's 45 s idle watchdog never drops a healthy socket. Clients ignore it. |
| `error` | `msg` | A recoverable error; the connection stays open. A failed transcription is reported as an `error`, not an empty `transcript`. |

## Model choice

Hermes owns model selection; the bridge only relays it. `models.list` sends a bare `/model`
through the gateway, which calls the adapter's `send_model_picker` with the authenticated
providers and their models. `model.set` sends `/model <model> --provider <provider> --session`:
session-scoped, so `config.yaml` is never changed. Hermes keys that pin by the device's chat
route, so it carries over when the glasses switch or start sessions, until it is changed again.
While a turn is running, `models.list` and `model.set` are answered at once (empty `models`
with a note, or `model` with `ok=false`): Hermes refuses `/model` mid-turn, and waiting for its
reply would capture the turn's own output. A new `text` turn also ends any pending wait.
Provider and model must match `[A-Za-z0-9][A-Za-z0-9._:/@+-]*` (no spaces, never a flag).

## Queued messages

The bridge, not Hermes, holds messages sent with a `mode` while a turn runs, so the result is
the same whatever the user's `busy_input_mode`, and the app learns exactly when each one starts.
When the running turn's guard clears, the bridge pops the next message, sends `queue` and
`turn.start`, and runs it as a normal turn; `turn.done` comes only once the queue is empty.
`now` uses the adapter's `interrupt_session_activity` (the per-session interrupt a connector's
stop uses), so it stops the turn without `/stop`'s killing of the chat's background processes.
The queue belongs to the open chat: `sessions.switch` to another session, `sessions.new` and
`stop` drop it; re-opening the same session (as after a reconnect) keeps it.

## Display defaults

The platform registers `display_overrides` with `tool_progress: off` and
`long_running_notifications: false`: tool activity reaches the app as `tool.*` frames, which it
shows as a short status, so Hermes's progress bubbles and "still working" notes would only
clutter the thread. `display.platforms.even_g2.*` in `config.yaml` still overrides both.
