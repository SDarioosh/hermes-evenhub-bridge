# Wire protocol

`server.py` ⇄ the glasses app speak one JSON frame protocol (plus raw binary PCM during an
audio stream). Every frame has a `t` (type) field.

> **The protocol is a contract.** `protocol.py` here and `protocol.ts` in the glasses app
> must stay in sync. Either side may change internals freely as long as these frames hold —
> when you change one, update the other in the same change.

## Client → bridge

| Frame | Payload | Meaning |
|---|---|---|
| `hello` | `token`, `device`, `caps?` | Authenticate + identify the device (this is the `chat_id`). `caps.prompts: true` says the app draws approval / question cards (`prompt`); without it Hermes's plain-text prompts are sent as chat text. `caps.live: true` says the app shows turns started on another surface (`turn.start` with `from`). `caps.background: true` says the app shows the `background` frame. `caps.heartbeat: true` says the app reads `heartbeat` from `hello.ok`, so the bridge pings it every `EVENHUB_QUIET_HEARTBEAT_SECONDS` (240 s) instead of every 20 s. |
| `text` | `text`, `mode?` | A typed/confirmed message → starts a turn. `mode` (`caps.queue`): `queue` runs it after the running turn, `now` interrupts that turn and runs it next, ahead of the queue. Either mode runs at once when nothing is running or waiting (answered by `turn.start`). Without `mode`, Hermes's `busy_input_mode` applies. With `caps.gateway`, `now` redirects the running turn (it answers this message next, ahead of anything queued, Desktop's queue included), and a `text` to a `readonly` chat is answered by `error`. |
| `stop` | — | Interrupt the current turn (`/stop`) and drop the queue. |
| `queue.now` | — | Send the most recently queued message now instead of waiting its turn (`caps.queueNow`): the running turn stops at its next check and it goes next, ahead of anything still queued. A no-op when nothing is waiting. |
| `sessions.list` | — | Request the session list. |
| `sessions.switch` | `id` | Switch the active session. Answered by `active` + `history`, or by `error` + `history` with `ok=false` when Hermes refuses the switch. Switching to the session already open reloads its history (the app does this after a reconnect). |
| `sessions.new` | `project?` | Start a new session (`/new`). Answered by `active` + `sessions` + `history`, or by `error` when Hermes could not start one. With `project` (`caps.projects`, a project id from `sessions`), the chat runs its commands in that project's folder and is filed under the project once its first turn is stored; `error` when the project has no folder on this machine. |
| `audio.start` / `audio.stop` | — | Bracket a PCM stream; raw binary frames in between are the audio. |
| `models.list` | — | Ask for the model choices (runs Hermes's `/model`; answered by `models`). |
| `model.set` | `provider`, `model` | Switch this device's chat route to a model (`/model <model> --provider <provider> --session`; answered by `model`). |
| `profiles.list` | — | Ask for the Hermes profiles (`caps.profiles`; answered by `profiles`). |
| `profile.set` | `name`, `chat?` | Switch to that profile and keep new chats there (`caps.profiles`). With `chat: false` no chat is started: answered by `sessions` (that profile's chats), then `profile`. Without it (older apps) a new chat starts: `active` + `sessions` + `history`, then `profile`. |
| `prompt.reply` | `id`, `choice` or `text` | Answer a `prompt` (`caps.prompts`): exactly one of `choice` (a row id the card offered, or `skip` for a question) or `text` (a spoken answer to a question; an approval only takes a `choice`). Answered by `prompt.done`, plus `error` when the prompt had already ended. |

## Bridge → client

| Frame | Payload | Meaning |
|---|---|---|
| `hello.ok` | `active`, `caps`, `busy`, `queued`, `prompts?`, `heartbeat` | Handshake accepted. `heartbeat` is the seconds between the bridge's `ping` frames on this socket (20 for older apps, 240 for apps that sent `caps.heartbeat`). `caps.gateway: true` means the bridge is a gateway client (`EVENHUB_SESSION_MODE=gateway`): glasses chats are LOCAL sessions that continue on Desktop, and `sessions` items may be `readonly`. `caps.live: true` means turns started elsewhere on the open chat are streamed to an app that sent `caps.live` (else the chat's `history` is resent when such a turn ends). `caps.queueNow: true` means `queue.now` sends the most recently queued message now. `caps.projects: true` means `sessions` groups chats by Hermes project and `sessions.new` takes a `project`. `caps.prompts: true` means approvals and questions can come as `prompt` cards; `prompts` lists the ones still waiting (they survive a reconnect). `caps.queue: true` means `text` accepts `mode`, and `queued` is what is waiting now (it survives a reconnect). `caps.background: true` (gateway mode) means `background` frames are sent to an app that sent `caps.background`. `caps.models: true` means `models.list` / `model.set` are supported. `busy: true` means a turn is still running for this device (a reconnect mid-reply), so its `turn.done` is still to come. |
| `assistant.delta` | `text` | Append-only chunk of the reply. |
| `tool.start` / `tool.end` | `name`, `ok` | A tool began / finished. |
| `turn.done` | — | The turn is complete (the gateway's per-turn guard cleared) and nothing is queued. |
| `queue` | `items` | The queued messages in run order, sent whenever the queue changes (`[]` when it empties or a different chat is opened). |
| `background` | `n` | Gateway mode, `caps.background`. How many subagents and background processes Hermes still runs for the open chat (`subagent.list` + `process.list`, running ones). Hermes can end a turn right after starting them, so a chat whose turn is over may not be idle: the app shows `working in background…` instead of `ready` while `n > 0`. Sent before the `turn.done` that ends a turn, when the count changes, and after `history` when a chat is opened. A drop to 0 waits a few seconds for the wake-up turn Hermes usually starts with the result (its own `turn.done` then reports the count). |
| `turn.start` | `text`, `from?` | A message sent with a `mode` started running as a turn (sent instead of `turn.done` when a queued message follows). With `from` (`caps.live`), a turn started on another surface: `desktop` (or the client's kind) with the message it sent, or `hermes` for an automation, whose `text` is empty. It ends with `turn.done` like the glasses' own. |
| `sessions` | `items`, `active`, `projects?` | The session list. With `caps.gateway`, an item may carry `readonly: true`: a chat started on a messaging platform (an old glasses chat, Telegram, …) that can be opened and read but not continued. With `caps.projects`, an item may carry `project` (the id of the Hermes project it belongs to: its row's project, else the project folder its working directory is in), and `projects` lists `{id, name, count}` for up to 10 projects, most recently used first. |
| `active` | `id` | The active session changed. |
| `history` | `id`, `items`, `ok` | Stored user/assistant stream items for a session; `ok=false` means history could not be loaded. |
| `transcript` | `text` | A voice transcription result. |
| `models` | `current {model, provider}`, `providers [{slug, name, current, models, total}]`, `note?` | Model choices from Hermes's `/model` picker, current provider first, at most 19 providers and 100 models each (the current model is always kept; the app pages through long model lists). `providers` is empty and `note` holds Hermes's text when no picker list was available. |
| `model` | `ok`, `text` | Result of `model.set`: Hermes's confirmation or refusal text. `ok=false` only for a request the bridge refused before running it. |
| `ping` | — | Sent every `heartbeat` seconds (20 s, `EVENHUB_HEARTBEAT_SECONDS`, for older apps; 240 s, `EVENHUB_QUIET_HEARTBEAT_SECONDS`, for apps with `caps.heartbeat`) so the app's idle watchdog never drops a healthy socket. A WebSocket ping goes with it (the library's own 20 s ping is off); no pong within 20 s closes the socket. Clients ignore it. |
| `profiles` | `current`, `items [{name, current}]` | The profiles the gateway serves (`default` first) and the device's current one (`caps.profiles: true` in `hello.ok`). `items` is empty when the list could not be read. |
| `profile` | `ok`, `text`, `current` | Result of `profile.set`: `ok=false` with the reason when no chat could be started there (the device stays on `current`). |
| `prompt` | `id`, `kind`, `title`, `text`, `choices [{id, label}]`, `other?`, `skip?` | Hermes is waiting on the wearer (`caps.prompts`, sent only to an app whose `hello` had `caps.prompts`). `kind: "approval"`: a command needs an OK; `text` is the whole command (then `Why: …`), `choices` are the tiers Hermes offers among `once` / `session` / `always` / `deny`. `kind: "clarify"`: `title` is the question, `choices` its options (ids `"1"`…), `other` means a spoken answer is taken, `skip` that `skip` is accepted. |
| `prompt.done` | `id` | The prompt was answered, withdrawn or timed out, or its turn ended: take it off the screen. |
| `error` | `msg` | A recoverable error; the connection stays open. A failed transcription is reported as an `error`, not an empty `transcript`. |

## Profiles (gateway mode)

The glasses app offers the same choice from its menu (`profiles.list` / `profile.set` with `chat: false`: it changes profile and shows that profile's chat list; the wearer opens a chat or starts one). With `caps.gateway`, a `text` frame whose text is `/profile` or `/profile <name>` is a bridge
command, not a message to the model. `/profile` lists the Hermes profiles (agents) and marks the
device's current one; `/profile <name>` (any profile the gateway serves, or `default`) starts a new
chat in that profile and keeps new chats there until it is changed. The answer is an ordinary
`assistant.delta` + `turn.done` (and `turn.start` first when `mode` was set), followed by the usual
`active` / `sessions` / `history` for the new chat.

Every request about a chat of another profile carries `profile`, so the gateway routes it to that
agent, as Desktop's profile switcher does. The chat list and a chat's history are that profile's,
read through the gateway (`session.list`, `session.transcript`). The list merges the live feed (chats some client has open, e.g. on Desktop) with the stored one, which omits them. The device's profile and the
profile of each open chat are kept in `even_g2_state.json`. Chats of the default profile never
send `profile`. The glasses' model pick is kept per profile: the default profile's, and one for each
other profile (a profile without a pick starts new chats on its own model).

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
`queue.now` (`caps.queueNow`) promotes the most recently queued message: it moves to the head of
the queue and the running turn stops at its next check, as `now` does for a new message — with
`caps.gateway` the running turn takes it as a redirect. It is the recovery for a message queued
by accident: the app offers it as a tap while messages are waiting.

## Display defaults

The platform registers `display_overrides` with `tool_progress: off` and
`long_running_notifications: false`: tool activity reaches the app as `tool.*` frames, which it
shows as a short status, so Hermes's progress bubbles and "still working" notes would only
clutter the thread. `display.platforms.even_g2.*` in `config.yaml` still overrides both.

## Approvals and questions

The adapter overrides `_send_exec_approval_prompt` and `send_clarify`, so Hermes hands it each
exec approval and `clarify` question. When the connected app sent `caps.prompts` in its `hello`,
the bridge sends a `prompt` card and keeps it until it is answered (`prompt.reply`), retired by
Hermes (`retire_clarify_card`), or the turn ends; otherwise the send fails and Hermes falls back
to its plain-text prompt. An approval is settled with `resolve_gateway_approval_card`, which only
answers the card's own request; a question with `resolve_gateway_clarify`.

A `text` frame that arrives while a question waits for this chat answers that question (Hermes's
own text matching: an option number or label, or any text for an open question) instead of
joining the queue behind the turn that asked; with a `mode` the bridge answers `turn.start` for
it, so the app shows it in the thread.

## Gateway-client mode (`caps.gateway`)

With `EVENHUB_SESSION_MODE=gateway` the bridge talks to Hermes the way Desktop does, over the
gateway's `/api/ws` socket (tickets from `hermes gateway tickets --serve --json`), instead of as
a messaging platform. The frames above keep their meaning; what changes behind them:

- `sessions.new` creates a LOCAL session (`session.create`, source `gui`, client `even-g2`), in the
  project's folder with `project`. Desktop can continue it with attachments, large pastes,
  projects and branching, and watch the glasses' turns live (and the other way round).
- Chats started on a messaging platform (old `even_g2` chats) are `readonly`.
- `text` is `prompt.submit`; the model also gets a per-turn note that it is talking to the
  glasses (`api_text`), the stored message is the wearer's words. `queue` uses Hermes's own queue,
  so Desktop sees the glasses' queued messages. `now` is `session.redirect`.
- `stop` drops this device's queued messages and interrupts the turn (`hold_queue`): background
  processes keep running, unlike `/stop`.
- `models.list` / `model.set` pick the model **new chats** start on (`session.create`), per profile.
  `models` shows that pick; chats that already exist are never changed, each keeps its own model, so
  chats on different models can run side by side. `model.set` answers `New chats use <model>.`
- Tool activity, approvals and questions come from the gateway's event stream. Approvals and
  questions answered on Desktop take the card off the glasses (`prompt.done`).
