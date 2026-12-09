# Design: glasses chats as gateway-client (LOCAL) sessions

Status: **accepted, implemented** (`EVENHUB_SESSION_MODE=gateway`, default `adapter`).

Decisions after review: source `gui`; tickets from `tickets --serve`; old `even_g2` chats open
read-only; Stop only interrupts; the app ships `caps.live`; ntfy is left for later. `now` turned
out to have a clean way ahead of Desktop's queue: `session.redirect` hands the message to the
running turn (the same thing Desktop does when you type while Hermes answers in its default
interrupt mode), so it no longer waits behind anything queued; when no turn can take it, the
cancel-and-resubmit fallback in §5.3 applies.
Branch: `feature/gateway-client-sessions`.

## 1. Problem

A chat started on the G2 glasses can be read in the Hermes desktop app, but not continued
there with Desktop's full features. Attachments, large pastes, projects and branching all fail.
The reverse direction (start on Desktop, switch the glasses onto it) already works.

### Root cause (verified against the code)

All `hermes-agent` citations are against `~/.hermes/hermes-agent` at commit `2e0157dd93`.

- The bridge registers the glasses as a messaging **platform adapter** (`__init__.py`
  `ctx.register_platform(name="even_g2", ...)`; `adapter.py` `EvenG2Adapter(BasePlatformAdapter)`).
  Every chat it starts is created through `SessionStore.reset_session` /
  `get_or_create_session` (`adapter.py:608-636`, `:772-793`), so its source is `even_g2`.
- Only `Platform.LOCAL` sessions get a workspace policy:
  `gateway/session_policy.py:1230-1244` (`policy_for_source` returns `None` for any other platform).
- Desktop's `file.attach` needs that policy: `gateway/session_ancillary.py:139-162`. If the
  socket is not subscribed it raises `permission_denied` at `:154`. If the session has no policy
  it raises `permission_denied` at `:160-162`.
- A paste of more than 3000 characters becomes a `.txt` attachment
  (`apps/desktop/src/app/chat/composer/large-paste.ts:11`), so it fails the same way.
- Switching the glasses into a Desktop chat works because `on_sessions_switch`
  (`adapter.py:404-437`) calls `SessionStore.switch_session`, the same as `/resume`. The stored
  row keeps its LOCAL source.

## 2. Options

- **Option B (preferred): the bridge becomes a gateway client.** It talks to `/api/ws`
  (`hermes-gateway-v1`) the way Desktop, the Ink TUI, the classic CLI and the ACP adapter do.
  Every glasses chat is then created by `session.create` as a canonical LOCAL session.
  Glasses and Desktop can be attached to it at the same time.
- **Option A (fallback): keep the adapter.** The glasses' "new chat" creates a LOCAL session
  and points the `even_g2` route at it with `switch_session`. See §11.

The rest of this document is Option B, then the comparison and the recommendation (§11–§12).

## 3. Hermes-side contract used by the bridge

The bridge only uses public, documented surfaces plus the frame contract Desktop already depends
on. The reference implementation is `acp_adapter/gateway_server.py`, a Python gateway client
that maps another protocol (ACP) onto `/api/ws`. The bridge copies its patterns, not its code.

### 3.1 Transport and auth

| Step | What | Where |
|---|---|---|
| Probe | `hermes gateway tickets --probe --json` must list `interactive`. Checked on this host: `{"protocol":1,"purposes":["native-http","native-profile-create","native-profile-registry","interactive"],"windows_service_session":false}` | `website/docs/developer-guide/gateway-ssh-clients.md:23-50`; `hermes_cli/gateway_runtime_tickets.py:26` |
| Ticket channel | Spawn `hermes gateway tickets --serve --json` once and keep its stdin/stdout open. The first line is `hello` with `endpoint.api_origin`, `instance_id`, `profile_id`. If the first line is `{"type":"error"...}`, back off and retry. It never starts a gateway. | `gateway-ssh-clients.md:52-110` |
| Ticket per dial | Write `{"id": n, "purpose": "interactive"}` (no `profile` key). The reply is `{"id", "ok", "ticket", "expires_in": 30}`. A ticket is single-use: request a new one for every dial and every reconnect. | `gateway-ssh-clients.md:141-160` |
| Dial | `ws://127.0.0.1:<port>/api/ws` with subprotocols `["hermes-gateway-v1", "hermes-gateway-ticket.<ticket>"]` and **no `Origin` header**. Check that the server selected `hermes-gateway-v1`. | `hermes_cli/gateway_client.py:44-50` (`gateway_ws_target`); `gateway-internals.md:647-657`; mounted at `gateway/run_api.py:578` |
| Grant | An interactive ticket carries `session:create/read/submit/control/approve/respond`. | `gateway/runtime_bootstrap.py:9-11` |
| Verify | Call `runtime.describe`. Check `instance_id` against the tickets `hello`, check that `session_create.sources` contains the source we use (§3.3), and check `capabilities` (`durable-admission-v1`, `event-replay-v1`, `session-list-picker-v1`, `session-transcript-v1`, `client-identity-v1`). | `gateway/session_controls.py:629-644` |
| Identify | `client.capabilities {"client": {"name": "even-g2", "version": <bridge version>, "kind": "mobile"}}`. The owner then stamps our turns with that label. See §3.6 for `server_requests`. | `tui_gateway/connection_capabilities.py:22-52`; `gateway/session_client.py:20` |
| Heartbeat | Send `gateway.ping` every 20 s. The socket answers it itself, even while a handler blocks. | `tui_gateway/ws.py:934-938` |

Tickets are credentials. They are never logged, never written to `even_g2_status.json`, and
never put in an exception message. The bridge token stays the glasses' only credential, and
the bridge never sees a gateway password.

### 3.2 Frames

- **Requests and answers** are JSON-RPC 2.0: `{"jsonrpc":"2.0","id":n,"method":...,"params":{...}}`.
  A refusal is `error.data.reason` (for example `permission_denied`, `stale_generation`,
  `revision_conflict`, `session_busy`).
- **Events** are notifications with `method: "event"` and
  `params = {type, session_id, payload, seq, replay_epoch, admission_id?, execution_generation?}`
  (`gateway/session_events.py:159-188`). When the owner can't keep up with a viewer it sends
  `session.replay_gap` (`:181-188`). The client re-attaches that session with `session.resume`,
  as ACP does (`acp_adapter/gateway_server.py:1028-1041`).
- Events go to **every** attached client. Disconnecting one client does not end a session that
  another client is viewing (`website/docs/developer-guide/programmatic-integration.md:113`).
  This is what puts glasses and Desktop on the same chat at the same time.

### 3.3 Methods

Every handler below is in the dispatch table at `gateway/session_controls.py:279-302`, plus the
tables it merges in.

| Method | Bridge use | Code |
|---|---|---|
| `session.create` | New glasses chat. Params: `request_id`, `source`, `client`, `cwd`, `cwd_explicit`, `project_id`, optional `model` / `provider`. Answers with the same snapshot as `session.resume`. | `session_controls.py:556-620`; fields `session_policy.py:15-20`; sources `session_policy.py:87` |
| `session.resume` | Open a chat (glasses `sessions.switch`), re-attach after a reconnect or a replay gap. The snapshot has `messages`, `running`, `revision`, `execution_generation`, `pending`, `queue_held`, `prompts`, `open_requests`, `subscription_id`. `omit_messages: true` skips the transcript. | `session_controls.py:725-835` |
| `session.detach` | Leave the old chat after a switch. No `end_reason`: the bridge is a viewer leaving, not closing the chat. | `session_controls.py:845-872` |
| `session.list` | Glasses chat list: `scope: "stored", picker: true, limit: 200`. Each row has `preview`, `last_reply`, `cwd`, `workspace`, `last_active_at`. The list includes messaging rows such as old `even_g2` chats. | `session_controls.py:653-711`; `gateway/session_listing.py:103-160` |
| `session.transcript` | History for the glasses: `order: "newest"`, a `limit`, cut down to the existing 80-item / 12k-char cap. | `gateway/session_stored_reads.py:61`; contract `tui_gateway/contracts/canonical_stored_reads.py:61` |
| `prompt.submit` | Send a message: `session_id`, `submission_id` (uuid, the retry identity), `text`, `api_text` (§6.1). While a turn runs, the admission is **queued FIFO** by the owner (`Submission(..., 'queue')`). | `session_controls.py:893-1005`; `api_text` `gateway/session_cli_turn.py:15,34-39` |
| `prompt.cancel` | Withdraw a queued glasses message (on `stop`, on switch, and for `now` reordering, §5.3). | `session_controls.py:1051-1073` |
| `prompt.receipt` | Settle an admission whose answer was lost in a reconnect. | `session_controls.py:1030-1049` |
| `session.interrupt` | Stop the running turn. Takes the `execution_generation` from the latest snapshot or event, plus `hold_queue: true` for a person's Stop. | `session_controls.py:1081-1092`; `programmatic-integration.md:135` |
| `session.steer` / `session.redirect` | Only to emulate `busy_input_mode` for an app without `caps.queue` (§5.3). | `gateway/session_busy_controls.py:9-15` |
| `config.get` `{key: "busy"}` | Read the session's busy mode for the same legacy path. | `session_busy_controls.py:30-68` |
| `approval.respond` | `{session_id, execution_generation, prompt_id, choice}` | `session_controls.py:1115-1119`; `gateway/session_pending_controls.py:104-109` |
| `clarify.respond` | `{session_id, execution_generation, prompt_id, answer}`. An empty `answer` means skip. | `session_controls.py:1121-1124`; `session_pending_controls.py:96-103` |
| `model.options` | Glasses `models.list`. | `gateway/session_config.py:224-247` |
| `session.mutate` `operation: "model"` | Glasses `model.set`: `{session_id, request_id, expected_revision, expected_generation, payload: {model, provider}}`. A pick made during a turn is deferred to the turn boundary and reported as `session.updated`. | `gateway/session_mutations.py`; `session_mutation_model.py`; Desktop `canonical-protocol.ts:461-465` |

Desktop's own client is the cross-check for every call above. It sends `source: 'gui'` on create
(`apps/desktop/src/api/canonical-protocol.ts:563`), adds the execution generation to interrupts
(`:425-431`), answers prompts with `{session_id, execution_generation, prompt_id, choice|answer}`
(`:566-579`), and lists the methods that need an attached socket (`apps/desktop/src/api/client.ts:73-91`).

### 3.4 Events the bridge consumes

| Event | Payload used | Bridge frame |
|---|---|---|
| `message.delta` | `text` | `assistant.delta` |
| `message.interim` | `text`, `already_streamed` | `assistant.delta` when `already_streamed` is false |
| `message.complete` | `text` (final), `admission_id` | the unseen remainder as `assistant.delta`, then turn bookkeeping (§5.4) |
| `tool.start` / `tool.complete` | `tool_name` or `name`, `args`, `is_error` | `tool.start {name, label}` / `tool.end {name, ok: !is_error}` |
| `approval.request` | `prompt_id`, `execution_generation`, `command`, `description`, `choices`, `timeout_s?` | `prompt {kind: "approval"}` |
| `clarify.request` | `prompt_id`, `execution_generation`, `question`, `choices`, `multi_select` | `prompt {kind: "clarify"}` |
| `approval.settled` / `clarify.settled` | `prompt_id` | `prompt.done` |
| `session.info` | `pending`, `title`, `revision`, `execution_generation` | `queue`, busy state, and the fences for `session.mutate` |
| `session.updated` | `operation: "model"`, `status` | `model` |
| `session.replay_gap` | (none) | re-attach, then resend `history` |

Payload shapes: `gateway/session_pending_controls.py:22-52` for prompts, and
`acp_adapter/gateway_reply.py:20-44` for tool events (in-process turns publish `tool_name`,
managed workers publish `name`). Tool `ok` comes from `is_error`, which is better than today's
`post_tool_call` hook: that always sends `ok=True` (`hooks.py:61-67`).

### 3.5 Which source the bridge creates with

`session.create` takes these sources: `cli`, `tui`, `gui`, `acp`, `tool`, `oneshot`
(`session_policy.py:87`). Every one of them is a LOCAL session with a workspace policy.
**Recommendation: `source: "gui"`**, the same label Desktop uses, with
`client: {name: "even-g2", kind: "mobile"}`. Reasons:

- A glasses chat then gets the same frozen policy and toolsets as a chat started on Desktop, so
  "continue on Desktop" is exactly Desktop. `desktop_ui` is only allowed on `gui`
  (`session_policy.py:700`).
- `gui` counts as an interactive source for the queued-row controls
  (`gateway/session_queued_controls.py:30`). `tool` and `oneshot` would hide the chat from pickers.
- The `desktop_local` mark stays off. Only the Desktop process itself can claim it
  (`gateway/session_local.py:345`; `tui_gateway/connection_capabilities.py:47-50`).

The alternative is `tui`, the documented default for third-party clients
(`programmatic-integration.md:70-72`). It defaults busy input to `queue`
(`session_busy_controls.py:63`), but its toolsets follow the TUI's, not Desktop's. This is an open question (§13).

### 3.6 Server→client requests

`sudo`, `secret`, batch `clarify` and Desktop's UI requests are JSON-RPC requests **to** the
client (`gateway/session_server_requests.py:1-10`; `programmatic-integration.md:143-156`). The
glasses can't answer a password prompt safely. A batch clarify only happens when the submitter
sets `clarify_batch` (`session_cli_turn.py:52-60`), and the bridge never does.

Plan: don't advertise `server_requests` in `client.capabilities`, so these requests stay with
Desktop or the terminal. If one still reaches the bridge, answer `-32601` and show the glasses a
short "answer this on your computer" error. **To verify in the spike:** when one viewer hasn't
advertised `server_requests` and an advertising Desktop is attached to the same session, Desktop
must still get the `sudo` request.

## 4. Where the bridge runs

**Recommendation: keep it a Hermes plugin running inside the gateway**, and keep
`register_platform("even_g2")` as its host. The glasses' WebSocket server (port, token,
Tailscale Serve) stays exactly as it is. Install, deploy and dashboard don't change, and cron
delivery to `even_g2` keeps working (§7). In gateway mode the adapter just never calls
`handle_message` and never registers the tool hooks.

The new gateway-client code (`gateway_link.py`, §8) **imports nothing from Hermes**. It needs
only `websockets` and a `hermes` binary on `PATH`. That gives three benefits:

- It can be unit-tested against a fake gateway.
- It can run outside the gateway for end-to-end tests on a spare port.
- It can later move into its own process (`hermes even-g2 serve`) so that deploying a bridge
  change no longer needs the gateway restart that only the user can do. That move is not part
  of this change, because the `hermes` account has no login shell and running a user service
  needs the user's sudo.

Consequences of dialing the gateway from inside the gateway process:

- At startup `/api/ws` may not be ready yet, and `tickets --serve` answers `starting` or
  `absent`. The link retries with backoff (1, 2, 4 … 30 s) and the glasses get `busy=false` and
  an error frame only if a message is sent before the link is up.
- The link runs on the gateway's event loop. Every blocking call (the transcriber, projects.db,
  the status file) stays in `run_in_executor` as today.

## 5. Mapping each current feature

### 5.1 Session state the bridge now owns

Today Hermes's `SessionStore` route entry remembers which chat a device has open. In gateway
mode the bridge keeps `device → {session_id, subscription_id, execution_generation, revision,
replay_epoch, last_seq, own admissions}` and saves only `device → session_id` to
`~/.hermes/even_g2_state.json` (atomic write, 0600). After a gateway or bridge restart, the
device's chat is re-attached when the glasses reconnect.

The bridge stays attached to a device's open chat while the glasses are disconnected. That is
what lets it see `message.complete` for ntfy (§5.10). It detaches only when the device switches
to another chat.

### 5.2 Sessions: list, switch, new, history

| App frame | Gateway mode |
|---|---|
| `sessions.list` | `session.list {scope: "stored", picker: true, limit: 200}`, then the existing `session_items` and `projects` grouping (`session_items.py`, `projects.py`). Projects still come from `~/.hermes/projects.db`: a row's `project_id` if the picker row has it, else its `cwd` / `workspace` inside a project folder, as today. |
| `sessions.switch {id}` | Same id: reload (`session.resume` with `omit_messages`, then `session.transcript`), keeping the queue. Different id: `session.detach` the old chat, `session.resume` the new one, then send `active` and `history`. A refusal is answered with `error` + `history ok=false`, as today. |
| `sessions.new {project?}` | `session.create {request_id, source: "gui", client, cwd, cwd_explicit: true, project_id}` for a project, else no `cwd` (the profile's workspace), plus the last glasses model pick (§5.7). Answered with `active` + `sessions` + `history []`, as today. The row is filed under its project when it is created, which removes `_record_project_cwd` / `_set_chat_cwd`. |
| `history` | `session.transcript` rows mapped to `user` / `assistant` / `tool` items, with the same tool labels and the same cap. `strip_gateway_origin` stays only for legacy rows. |

**Old `even_g2` chats** are messaging rows. `session.resume` on one mounts the messaging lane:
`_resume_local_info` returns only `desktop_protocol` for a non-LOCAL mount
(`session_controls.py:713-715`). Submitting into it over `/api/ws` is not a supported path.
Proposal: in gateway mode the glasses open them **read-only** (history shown, `text` answered with
"start a new chat to continue"). Flipping the flag back (§9) makes them writable again. This is
an open question (§13).

### 5.3 Messages, queue and interrupts

The owner's durable FIFO already queues `prompt.submit` during a turn (`session_controls.py:1005`).
So the bridge-held queue becomes the owner's queue, and Desktop shows the glasses' queued
messages too.

| App frame | Gateway mode |
|---|---|
| `text` with `mode: "queue"` | `prompt.submit`. Idle: answer `turn.start`. Busy: the admission is queued, so update `queue` from the bridge's own queued admissions in `pending`. |
| `text` with `mode: "now"` | `prompt.cancel` this device's own queued admissions, then `prompt.submit` the new text, then submit the cancelled texts again in their old order, then `session.interrupt` **without** `hold_queue` (the documented send-now, `programmatic-integration.md:135`). The owner has no reorder verb (`session_queued_controls.py:4`), so messages queued **from Desktop** stay ahead of it. That is a small semantic change. |
| `text` without `mode` (old app) | Emulate `busy_input_mode` on the client side, as Desktop does: `config.get {key: busy}`, then `prompt.submit` (`queue`), `session.steer` (`steer`) or `session.redirect` (`interrupt`). |
| `text` while a clarify is pending | `clarify.respond` with the text. A number or an exact label maps to that choice's label. Answered with `turn.start` when there is a `mode`, as today (`adapter.py:265-280`). |
| `stop` | `prompt.cancel` this device's queued admissions, then `session.interrupt {hold_queue: true}`. Unlike `/stop`, this **does not kill the chat's background processes**. See §7. |
| `queue` frame | Derived from `pending` rows with `status: queued` whose `admission_id` the bridge submitted. Sent whenever that list changes. |

### 5.4 Turn done and busy

- `busy` (`hello.ok`) is true when the snapshot says `running`, or `pending` has a `started` or
  `steering` row.
- `turn.done` is sent after a `message.complete`, once `pending` (from the next `session.info`,
  or a `session.info` RPC if none arrives within 500 ms) has no `queued`, `started` or `steering`
  row that this device submitted. If the device's next queued admission starts instead, the bridge sends
  `queue` + `turn.start {text}`. This replaces the 100 ms `_active_sessions` poller and its grace
  window (`adapter.py:795-828`).
- A turn that started from Desktop or a cron wake on the glasses' open chat is handled in §6.2.

### 5.5 Approvals and questions

| Today | Gateway mode |
|---|---|
| `_send_exec_approval_prompt` override | `approval.request` → `prompt {kind: "approval"}`. Choices come from `choices` (`once`, `deny`, `session`, `always`) in `APPROVAL_ORDER`, and the text is `command` + `Why: description`. |
| `send_clarify` override | `clarify.request` → `prompt {kind: "clarify"}`, rows `"1"…` from `choices`, `other: true`, `skip: true`. |
| `resolve_gateway_approval_card` | `approval.respond {choice}`. |
| `resolve_gateway_clarify` / `attempt_text_response` | `clarify.respond {answer}`: the label (a JSON list of one label when `multi_select`, as today), the spoken text, or `""` for skip. |
| `retire_clarify_card` | `*.settled` → `prompt.done`. Answering on Desktop retires the glasses card too. |
| `hello.ok.prompts` replay | `snapshot.prompts` from `session.resume`. |

An app without `caps.prompts` used to get Hermes's plain-text prompt through `send`. Gateway mode
has no plain-text fallback. Instead the bridge sends the question as an `assistant.delta` line and
accepts a spoken answer through the clarify text path. For approvals it says "approve this on your
computer". Every released app since 0.3.0 sends `caps.prompts`, so this only matters for old builds.

### 5.6 Tool status

`tool.start` / `tool.complete` events replace the global `pre_tool_call` / `post_tool_call` hooks
(`hooks.py`). The hooks are not registered in gateway mode. Labels still come from `tool_labels.py`.

### 5.7 Model picker

| Today | Gateway mode |
|---|---|
| `models.list` sends `/model`, and `send_model_picker` catches the reply | `model.options {session_id}` → the same `models` frame, through `model_picker.picker_providers`. The payload shape (`hermes_cli/inventory.py: build_model_options_payload`) is checked in implementation. |
| `model.set` sends `/model X --provider P --session`, pinned per **route** | `session.mutate` operation `model` on the open chat. During a turn the owner defers it and reports `session.updated`, so `BUSY_NOTE` goes away. On `revision_conflict` / `stale_generation`, retry once with the fences named in the refusal, as Desktop does (`canonical-protocol.ts:303-312`). |
| A `confirmation_required` model | Answer `model {ok: false, text: "confirm this model on your computer"}`. No token handshake on the glasses in v1. |

The pin no longer follows the glasses into **existing** chats: each chat keeps its own model.
New glasses chats get the last glasses pick on `session.create` (`model`, `provider`), so a new chat
still "follows the glasses". The `_awaiting_models` / suppressed command output machinery is deleted.

### 5.8 Projects and working folder

`session.create {cwd, cwd_explicit: true, project_id}` freezes the folder into the policy and the
row (`session_policy.py:445-470`). This deletes the `terminal_cwd` route metadata and the
first-turn `update_cwd` workaround. Switching into a project chat needs nothing: its policy already
has its cwd. Folders the `hermes` user can't read still can't host a chat. `build_policy` refuses
them (`cwd must be an absolute path to an existing directory`), and the bridge answers `PROJECT_GONE`.

### 5.9 Voice

ASR stays in the bridge, unchanged: `audio.start` / PCM / `audio.stop` → `transcript`. The wearer
confirms the text, and it is sent as `text` and then `prompt.submit`.

### 5.10 ntfy push

Built (`ntfy.py`, `docs/configuration.md` → Phone push). Gateway mode makes it simple: the bridge
stays attached to each device's open chat, so it sees `message.complete` for **any** turn there
(glasses, Desktop or cron). When no glasses socket is connected to that chat, it posts one ntfy
message (title + the first line of the reply). Adapter mode pushes at the end of a turn started
from the glasses. Opt-in through `EVENHUB_NTFY_URL` / `EVENHUB_NTFY_TOPIC`, with the token in the
Hermes env file. The app is unchanged.

## 6. What changes for the wearer, and app-side changes

### 6.1 "Keep it short, plain text"

A LOCAL session has no `platform_hint`, because that belongs to messaging platforms. The bridge
sends it per turn in `prompt.submit.api_text`: "[Sent from Even G2 glasses: a tiny plain-text
display. Keep the reply short; no markdown, tables or emoji.]\n\n" + text. `api_text` is what the model
sees, and the stored row stays the wearer's words (`session_cli_turn.py:1-9`, `:34-39`). Desktop shows
the clean text, and turns typed on Desktop in the same chat get normal Desktop replies. The per-turn
`surface` field only takes `hud` / `voice-live` (`gateway/session_surface.py:18`), so it is not usable here.

### 6.2 Turns started on Desktop while the glasses watch

The bridge now receives them live. The app's protocol has no frame for "someone else asked".

- **No app change (default):** the bridge doesn't stream turns it didn't submit. When such a turn
  ends, it sends `history` for the open chat (the app replaces its view, which it already supports),
  then `sessions`. A Desktop-started turn that asks an approval still shows a `prompt` card, because
  Hermes is waiting on someone.
- **Optional app change, gated:** the app sends `hello.caps.live: true`, and the bridge answers
  `caps.live: true` in `hello.ok`. Then a foreign turn is announced with
  `turn.start {text, from: "desktop"}` and streamed like the glasses' own. This is a small app release
  (show the user line, then the stream).

### 6.3 Protocol changes

There are no breaking changes. Everything new is optional and gated:

- `hello.ok.caps.gateway: true`: the bridge runs in gateway mode. It is informational, so the app
  can say "read-only" for legacy chats.
- `sessions` items: optional `readonly: true` for legacy messaging chats in gateway mode.
- `caps.live` (client and bridge) plus `turn.start.from`, as in §6.2.

`PROTOCOL.md` (app) and `docs/protocol.md` (bridge) are updated in the implementation PR, as the
compatibility rule requires. This design doc doesn't change them.

## 7. What is lost or changes

| Area | Change |
|---|---|
| Stop | `stop` no longer kills the chat's background processes (it used `/stop`). It only interrupts and drops this device's queue. If killing is wanted, `slash.exec {command: "/stop"}` can be added. Open question. |
| `now` | Messages queued from Desktop stay ahead of a glasses `now` message (no reorder verb). |
| Model pin | Per chat instead of per glasses route. New glasses chats inherit the last glasses pick. |
| Old `even_g2` chats | Read-only on the glasses in gateway mode (§5.2), still usable after flipping the flag back. |
| Display overrides | `display_overrides` (`tool_progress: off`, ...) is irrelevant for LOCAL sessions: the bridge gets structured events, not progress bubbles. |
| Prompt fallback | No plain-text approval or clarify for apps without `caps.prompts` (§5.5). |
| Home channel / cron | `EVEN_G2_HOME_CHANNEL` and cron `deliver: even_g2` keep working because the platform stays registered (§4). Only `adapter.send` reaches the glasses, as a notification and not as a chat turn. |
| Toolsets | Glasses chats run Desktop's (`gui`) toolsets, not `platform_toolsets.even_g2`. |
| Turn origin header | The "Gateway message origin" header no longer appears in new rows. |
| Security | The bridge holds an interactive grant (`runtime_bootstrap.py:10`): create, submit, control and approve on every session of the profiles it may select. `tickets --serve` tickets are scope `host` (every profile the gateway serves). Today a stolen bridge token can already switch into any chat and approve there, so the blast radius doesn't really grow. Decision (owner): the glasses are an extension of Desktop, so they may use any profile Desktop can: `/profile <name>` (see docs/protocol.md) routes a device's chats to that profile with the `profile` request key. The bridge still acts only on sessions a device opened, and the bridge token stays the trust boundary. |

## 8. Implementation plan

New and changed modules (KISS: one new module for the link, one for mapping frames):

| Module | Responsibility | Gateway imports |
|---|---|---|
| `gateway_link.py` (new) | Ticket channel (`tickets --serve` subprocess), dial, `runtime.describe` check, RPC with a timeout, event pump, `gateway.ping`, reconnect with backoff, re-attach the held sessions on reconnect, `session.replay_gap` handling. About 300 lines, modelled on `acp_adapter/gateway_server.py:155-269, 941-1050`. | none |
| `gateway_sessions.py` (new) | The `on_*` handlers of §5 on top of `gateway_link`, per-device state, the state file, event → frame projection. About 450 lines. | none |
| `adapter.py` | Picks the backend by `EVENHUB_SESSION_MODE`. In `gateway` mode the `on_*` callbacks delegate to `gateway_sessions`, and `send` / `edit_message` only carry cron notifications. | unchanged |
| `__init__.py` | In gateway mode, don't register `pre_tool_call` / `post_tool_call`. | unchanged |
| `server.py` | `CAPS` gains `gateway` and `live`. `hello.ok` fields come from the active backend. | none |
| `config.py` | `EVENHUB_SESSION_MODE` (`adapter` / `gateway`), `EVENHUB_HERMES_BIN` (default: `hermes` on `PATH`, else `~/.local/bin/hermes`). | none |

The order of small PRs is in §10.

## 9. Migration and rollback

- `EVENHUB_SESSION_MODE=adapter` (the default in the first release) keeps today's behaviour
  byte for byte. `gateway` turns on the new path. Changing it needs a gateway restart (the user's
  step).
- Data is not migrated. Chats created in gateway mode are ordinary LOCAL chats: after a rollback
  the adapter path can still switch into them (today's working "switch into a Desktop chat" path).
  Old `even_g2` chats are untouched.
- Rollback: set `EVENHUB_SESSION_MODE=adapter` and restart the gateway. `even_g2_state.json` is
  ignored in adapter mode.
- After a few weeks on `gateway` with no fallbacks, flip the default. The adapter path and the
  hooks can then be removed in a later PR, but keep the platform registration as the host.
- Version: don't bump `__version__` (sidecar URL rule).

## 10. Test plan

1. **Fake gateway (unit, gateway-free CI).** `tests/fake_gateway.py`: a `websockets` server
   that speaks the subset in §3.3 / §3.4. It checks subprotocols and single-use tickets, keeps
   sessions with `pending` / `prompts`, scripts turns (deltas, a tool, an approval, a clarify,
   complete), and can inject `session.replay_gap`, a dropped socket, `stale_generation` and
   `revision_conflict`. A fake `hermes` script on `PATH` implements `gateway tickets --serve --json`
   (hello, per-request tickets, a scripted `absent` first line).
   Tests: create, switch, new in a project, history mapping and cap, queue / now / stop, the
   legacy busy emulation, approvals and clarify (card, spoken answer, skip, settled from
   "Desktop"), model list / set / deferred / confirmation, a reconnect mid-turn (`hello.ok busy`,
   queued, prompts replay), a ticket channel lost, a gateway absent at startup, and that no ticket
   ever appears in logs (`caplog`).
2. **Contract check against real Hermes (gateway-marked).** Import
   `tui_gateway/contracts/canonical*.py` and check that the bridge's request params validate
   against the real models. This catches Hermes renaming a field.
3. **End to end with the real bridge server and the app's client.** As today (§Testing in the
   skill): run the bridge standalone on port **8766** against the fake gateway, and drive it from
   a throwaway vitest file with the app's real `BridgeClient` + `reduce` + `dispatch`.
4. **Simulator.** `sim.sh start` against the bridge in gateway mode + the fake gateway: new chat,
   approval card, queue / now, reconnect.
5. **Live spike against the real gateway, opt-in, before merge.** Standalone bridge on 8766, never
   8765, in a throwaway Hermes profile (`hermes -p g2-test`, frames carry `profile` only in this
   test) so no real chat is touched, and no gateway restart. Check:
   1. Create a chat from the simulator, then open it in Desktop and attach a file and a large paste.
   2. Type on Desktop while the glasses watch (§6.2).
   3. Approve on Desktop and see the glasses card retire.
   4. Check the server→client request question in §3.6.
   5. Confirm `file.attach` succeeds (no `permission_denied`).
6. Lint and suites as in `AGENTS.md`: `uv lock --check`, `ruff`, `pytest -m "not gateway"`, then
   `pytest -m gateway` from the scratch venv.

## 11. Option A: keep the adapter, create LOCAL sessions for "new chat"

Flow: on `sessions.new`, create a LOCAL session, then
`SessionStore.switch_session(even_g2 route key, local_id)` exactly as `on_sessions_switch` does.
Turns keep going through `handle_message` on the `even_g2` lane.

What it depends on:

- **Creating the LOCAL session** has two routes:
  - (a) Private owner internals: `gateway.session_local.stage_local_session` /
    `commit_local_session` / `restore_local_session`, an actor with `session:create`, and the
    runner's `session_authorities`. None of these are public, and this code moves quickly: the
    adapter already carries shims for Hermes dropping `SessionStore._db` in 1.0 (`adapter.py:296-306`).
  - (b) A loopback `/api/ws` `session.create` + `session.detach`, which is most of Option B's
    plumbing (§3.1) used for one call.
- `SessionStore.switch_session` / `get_or_create_session` / `build_session_key`: internal, already
  used.
- **The live mount question:** `file.attach` reads the source of the **live mount**
  (`authority.sessions[id].source`, `session_ancillary.py:160`), not the stored row. While the glasses
  lane has the session mounted, that source is presumably the `even_g2` route, so Desktop attachments
  could fail until the mount changes. This is unverified. The user's testing shows the switch path
  working for a Desktop-born chat, but not with both surfaces active at once.
- **Policy split:** a glasses turn on that chat runs through the messaging lane (platform toolsets,
  `platform_hint`, `busy_input_mode`, cwd from route metadata), while a Desktop turn runs the frozen
  LOCAL policy. The same chat behaves differently depending on where you type.
- **No live co-viewing:** Desktop is a viewer of the LOCAL event stream. Whether glasses-lane turns
  are published there while both are open is unverified. Today they appear on Desktop after a reload.

Fragility: **medium to high.** It is cheap (about 100–150 lines plus tests), but it leans on private
owner functions or half of Option B anyway, and the two lanes on one session are exactly what the
gateway docs say it is not designed for ("does not enable independent ... to write the same session",
`programmatic-integration.md:113`). It doesn't fix Desktop-started turns not being live on the
glasses, and it keeps the `/model` and hook workarounds.

## 12. Recommendation

**Go with Option B**, hosted in the existing plugin behind `EVENHUB_SESSION_MODE` (default
`adapter` for the first release). It uses the same public client path as Desktop, the TUI, the CLI and
ACP, so a glasses chat **is** a Desktop chat: attachments, large pastes, projects, branching and slash
commands all work there. Glasses and Desktop can watch the same turn live. It also deletes most of
today's fragile glue: the `/model` reply capture, suppressed command output, the `_active_sessions`
poller, the tool hooks, the cwd route metadata and the first-turn `update_cwd`.

Use Option A only if B's live spike (§10.5) finds a blocker in the owner contract. Even then, build
A's session creation on the loopback `session.create` from B's `gateway_link`, not on private
functions.

## 13. Open questions for review

1. **Source label:** `gui` (exactly a Desktop chat, recommended) or `tui` (the documented
   third-party default)?
2. **Ticket path:** `tickets --serve` (as requested: host-scoped, reaches every profile) or
   `hermes gateway attach --json` per dial (profile-bound, a narrower grant, one subprocess per
   reconnect)? Both are public.
3. **Old `even_g2` chats** in gateway mode: read-only (recommended), or keep routing them through
   the adapter path (two code paths)?
4. **Stop:** interrupt only (recommended), or also `/stop` semantics (kill background processes)?
5. **`now` vs Desktop-queued messages:** accept that they stay ahead?
6. **Foreign turns (§6.2):** ship `caps.live` in the app now, or start with the `history` refresh?
7. **ntfy push:** in scope as the follow-up PR, and which ntfy server and topic?

## 14. Size estimate

| PR | Content | Size |
|---|---|---|
| 1 | `gateway_link.py` + fake gateway + fake `tickets --serve` + tests | ~300 + ~400 test lines |
| 2 | `gateway_sessions.py`: sessions, history, messages, queue, turn done, tools | ~350 + ~400 test lines |
| 3 | Prompts, model picker, projects; `EVENHUB_SESSION_MODE` wiring in `adapter.py` / `__init__.py` / `server.py`; docs (`protocol.md`, `architecture.md`, `configuration.md`, `PROTOCOL.md`) | ~250 + ~300 test lines |
| 4 (opt.) | App `caps.live` release | ~80 lines + tests |
| 5 (opt.) | ntfy push | ~100 lines + tests |

That is about 900–1000 lines of bridge code and about 1100 lines of tests for PRs 1–3, plus the live
spike. Roughly 3–5 working sessions, most of the risk is in the reconnect and replay-gap handling and
in the live-spike checks of §3.6 and §6.2.
