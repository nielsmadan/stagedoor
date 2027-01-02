# stagedoor

Channel gateway for an agent fleet: chat, intake and alerts over Telegram. Agents send messages out with one command. Messages you type in a Telegram topic reach the agents bound to that topic, and their replies come back.

## Scope and goal

stagedoor holds the chat credentials, polls the chat, and keeps a durable record of what it received and sent. Stagedoor's interfaces never hand the bot token to an agent session; see [Security](#security) for who can still read it.

**Long-term goal:** other channels besides Telegram, and other ways to carry a message to an agent. It is version 0.x and has one channel kind (`telegram`) and two bridge kinds (`callboard`, `command`). Only text is carried.

**In this repo:** the `stagedoor` CLI with its two long-running processes, `serve` and `relay`. [`docs/design.md`](docs/design.md) records why it is built this way and what later changes must keep.

**Not in this repo:**

- **The tools it builds on:** [callboard](https://github.com/nielsmadan/callboard) for messages between agents, and [bellhop](https://github.com/nielsmadan/bellhop) to ring agent sessions. Only the `callboard` bridge needs them.
- **Approvals.** A chat message is not proof that a person approved something. See [Security](#security).
- **Machine setup:** users, service installation and deployment. The plists in [`examples/launchd/`](examples/launchd/) are examples.
- **Anything private.** Examples use made-up names and IDs.

## The model

- A **channel** is one chat account: a Telegram bot token and one group chat, plus the Telegram user IDs allowed to speak.
- A **room** is a place in a channel: one forum topic, or the General topic. A room has a name and optionally a **bridge**.
- A **bridge** says where inbound messages go. `callboard` posts them into a callboard group whose members are agents. `command` runs a program with the message on stdin. A room without a bridge is send-only: stagedoor can post there, and anything typed there is dropped.
- A **discussion** is a temporary callboard group for one matter, in a room that opts in. You pick some of the room's members for it, and they are released when it ends; see [Discussions](#discussions).
- **serve** is the only process that holds tokens. It polls Telegram, stores inbound messages, sends outbound ones, and answers on a Unix socket.
- **relay** carries stored inbound messages to the bridge and bridge replies back to serve. It never sees a token.

```
Telegram topic                         agents
     |  ^                                ^  |
     v  |                                |  v
   serve (token, sqlite)  <--socket-->  relay  --> callboard group / command
     ^
     |  stagedoor send <room> "text"
```

Inbound: you type in a topic, serve stores the message, relay delivers it to the bridge, and only then acknowledges it. Outbound: `stagedoor send` asks serve to post. A message forwarded into the chat, or sent through another bot, is relayed with `(forwarded)` or `(via bot)` after the sender's name. A group post visible in Callboard history is sent to the topic as `<member>: text`. A direct reply to a retained relayed message is threaded to that message; replies from the relay itself are ignored. Callboard 0.4.0 hides other threads from the group history, while 0.3.0 includes them as unthreaded posts.

## Install

Python 3.13 or later. The one dependency is `httpx`.

```sh
uv tool install .          # from a checkout of this repo
stagedoor --version
command -v stagedoor callboard bellhop   # note these directories for the launchd PATH
```

For the `callboard` bridge, `callboard` and `bellhop` must be on the `PATH` of the relay.

**Back up the stores before an upgrade.** Each process migrates its own store when it first starts, and an older version refuses a migrated store. Serve and relay have one store each.

For serve, stop `serve`, then make a secure offline copy of `stagedoor.sqlite` in the configured `state_dir`, with any matching `stagedoor.sqlite-wal` and `stagedoor.sqlite-shm` files beside it. The first start of `serve` under v0.3.0 migrates the store to schema 2, which v0.2.0 refuses to open.

To roll back, stop `serve`, set the upgraded database aside, sidecars included, restore only the matching backup set, and start v0.2.0. Messages stored after the backup was taken are not in the snapshot.

The first start of `relay` after v0.3.0 migrates `relay.sqlite`, in the relay's `state_dir`, to schema 3, whether or not a room uses discussions. There is no way back except a backup: stop `relay` and copy `relay.sqlite` with any `-wal` and `-shm` files before the upgrade. To roll back, close every open discussion and stop `relay`. Then restore the complete config from before the upgrade, or remove every room with `discussion_idle_seconds` and the key `relay.socket`, because an older version refuses keys it does not know. Restore the copy and start the older version.

**Never remove only `discussion_idle_seconds`,** neither for a rollback nor in this version, unless you want a room with a fixed member list. Without that key, everybody in `members` joins the room's group for good and is rung by every message.

A restored copy knows nothing of what the relay did since: replies since then can be sent to the topic again once serve has forgotten their keys, and the members of a discussion that was left open stay in its callboard group until you remove them.

## Set up a Telegram channel

1. In Telegram, message BotFather, send `/newbot`, and keep the token it gives you.
2. Create a group, turn on Topics in its settings (this makes it a forum), and add the bot.
3. Make the bot an **administrator**. With privacy mode on, a bot that is not an admin never sees plain messages in topics. Grant **Manage Topics** (`can_manage_topics`) if you want `stagedoor create-topic` to create topics for you or `stagedoor rename-topic` to rename topics the bot did not create. `stagedoor doctor` checks both.
4. Put the token in an env file that only you can read, for example `~/.config/stagedoor/secrets.env`:

   ```
   STAGEDOOR_TELEGRAM_TOKEN=123456:example-token
   ```

5. Find `chat_id` and your user ID for `allowed_user_ids` on first setup. Write a minimal config with `chat_id = 0` and `allowed_user_ids = []` (no rooms yet), start `stagedoor serve`, and post one message in the group (not as an anonymous admin). Then run:

   ```sh
   stagedoor status --ids
   ```

   The `unknown_chat` drop line shows `last chat <chat_id>, sender <user_id>` (a supergroup's `chat_id` is negative and starts `-100`). Put those into `config.toml` and restart `serve`.

6. Create topics and get their `topic_id` values:

   - **With `can_manage_topics`:** run `stagedoor create-topic ROOM --channel CHANNEL` (or `stagedoor create-topic ROOM` to recreate a lost topic for an already-configured room). It prints the new topic number and the `topic_id = N` line to add under `[rooms.ROOM]`.
   - **By hand in Telegram:** create a topic, post a message in it while `serve` is running, and run `stagedoor status`. The `unknown_room` drop line shows `(last topic N)`. You do not need to stop `serve` or call Telegram's `getUpdates` directly.

## Configuration

The default path is `$XDG_CONFIG_HOME/stagedoor/config.toml`, or `~/.config/stagedoor/config.toml`. Every command takes `--config PATH`. A complete example is in [`examples/config.example.toml`](examples/config.example.toml). Unknown keys are errors. Relative paths are relative to the config file; `~/` is the home directory.

Top level:

| Key | Default | Notes |
|---|---|---|
| `state_dir` | `$XDG_STATE_HOME/stagedoor` or `~/.local/state/stagedoor` | Holds the lock, the database and the socket. |
| `socket` | `<state_dir>/serve.sock` | At most 100 bytes long. |
| `socket_mode` | `"0600"` | Octal string of 3 or 4 digits. |
| `env_file` | none | `KEY=VALUE` lines; `#` comments and quoted values are allowed. The process environment wins over the file. |

`[channels.NAME]`, all keys required:

| Key | Validation |
|---|---|
| `kind` | Must be `"telegram"`. |
| `token_env` | Name of the variable holding the bot token. Two channels may not share one. |
| `chat_id` | Integer. |
| `allowed_user_ids` | List of integers. Messages from anyone else are dropped. An empty list admits nobody. |

`[rooms.NAME]`:

| Key | Default | Validation |
|---|---|---|
| `channel` | required | Must name a configured channel. |
| `topic_id` | none, the General topic | Integer. Two rooms may not share a channel and topic. |
| `bridge` | none, send-only | `"callboard"` or `"command"`. |
| `members` | required for `callboard` | Non-empty list of callboard handles, each matching `^[a-z0-9][a-z0-9_-]{0,63}$`. With `discussion_idle_seconds`, the handles that may be invited; `relay.callboard_handle` is then refused. |
| `group` | `tg-<room name>` | Callboard group name, same pattern. Two rooms may not share a group. Set it when the room name does not fit the pattern. With `discussion_idle_seconds`, the prefix of every group, at most 55 characters. |
| `discussion_idle_seconds` | none | Whole number of seconds from 1 to 31536000. Turns on [discussions](#discussions) for the room and closes one after this long without a message. Removing it makes all `members` permanent listeners. |
| `command` | required for `command` | Non-empty argument list, run without a shell. `{room}` in any argument is replaced by the room name. |

`members`, `group` and `discussion_idle_seconds` are only valid with `bridge = "callboard"`, and `command` only with `bridge = "command"`.

`[relay]`, all optional:

| Key | Default | Validation |
|---|---|---|
| `state_dir` | `<state_dir>/relay` | Holds the relay's lock and database. |
| `socket` | `<relay state_dir>/relay.sock` | The relay's own socket for `discussion`, mode 0600, at most 100 bytes long, different from `socket`. If your `socket` already has the default path, set this key before you turn on discussions. Only used when a room has `discussion_idle_seconds`, or for a discussion left from before you removed it. |
| `callboard_handle` | `"telegram"` | Handle pattern as above. |
| `callboard_bin` | `"callboard"` | Looked up on `PATH`. |
| `poll_seconds` | `5` | A positive number of seconds: how long the relay long-polls serve for new inbound messages, and how long it sleeps when idle. Values above 60 act as 60. |

## Commands

```
stagedoor serve        [--config PATH]
stagedoor relay        [--config PATH]
stagedoor send         ROOM [TEXT] [--silent] [--from LABEL] [--reply-to ID] [--key KEY] [--markdown] [--json] [--config PATH]
stagedoor status       [--ids] [--json] [--config PATH]
stagedoor rooms        [--json] [--config PATH]
stagedoor create-topic ROOM [--title TITLE] [--channel CHANNEL] [--json] [--config PATH]
stagedoor rename-topic ROOM --title TITLE [--json] [--config PATH]
stagedoor discussion   open ROOM --members A,B [--json] [--config PATH]
stagedoor discussion   status ROOM [--json] [--config PATH]
stagedoor discussion   close ROOM --id ID [--json] [--config PATH]
stagedoor doctor       [--config PATH]
stagedoor --version
```

**serve** polls each channel and serves the socket. It takes a lock in `state_dir`; a second serve exits 1. SIGTERM or SIGINT stops it cleanly. It deletes delivered and finished records older than 30 days; undelivered inbound messages stay.

**relay** takes its own lock; a second relay exits 1. SIGTERM or SIGINT stops it. It deletes its records of delivered and parked messages older than 30 days, and it removes every channel's `token_env` variable from the environment it passes to callboard and command bridges.

**send** posts to a room through serve. The text is the argument, or stdin when omitted. It must contain non-whitespace text and be at most 32768 characters; plain text longer than 4096 characters is split into several Telegram messages. `--silent` sends without a notification. `--from LABEL` prefixes the message with `LABEL:` emphasized in bold automatically (as do relayed agent replies), while keeping the label text and ordinary unmarked bodies completely literal. `--markdown` opts into Telegram rich Markdown via `sendRichMessage` (not MarkdownV2), sending up to 32768 characters and 500 blocks in a single message; headings (`# Heading`), bold (`**bold**`), lists (`- item`), tables (`| col | val |`), and collapsible details (`<details><summary>More</summary>`, blank line, content, blank line, `</details>`) are supported. Rich Markdown can contain arbitrary HTML and media, so only pass `--markdown` for trusted formatted content; `--from` remains escaped and literal. If a `--markdown` message with `--from` exceeds 32768 characters, it is sent as plain chunks with a bold sender label and a warning. If Telegram definitively rejects formatting (a well-formed 400 formatting, rich-message, entity, length, or block-limit error on `--markdown`, or an entity error on an unmarked `--from` send), stagedoor sends the original once as plain text and prints a warning. `--reply-to ID` threads the message to an inbound message by the ID stored in stagedoor (the `#N` in the callboard header), not Telegram's own ID. An unknown ID or one from another room sends without a reply and prints a warning. `--key` makes the send safe to repeat; see [Delivery](#delivery). On success it prints `sent ID to ROOM`, or the result with `--json`. When a repeated `--key` returns the earlier result and nothing is sent, it prints `already sent ID to ROOM (repeated --key; nothing sent)`. In both lines `ROOM` is the room the message went to, which for a repeated key can differ from the room you named; that `ID` is the outbound id of your send, a different number from the inbound `#N` that `--reply-to` takes. With no `TEXT` on a terminal, `send` says on stderr that it is reading stdin and waits for end of input (Ctrl-D).

```sh
stagedoor send ops '**Deploy complete** — 3 checks green' --markdown
stagedoor send ops --from digest --markdown <<'EOF'
# Daily digest

- **ok**: 3 checks

| item | state |
| --- | --- |
| api | up |

<details><summary>More</summary>

Optional details here.

</details>
EOF
```

**status** shows each channel's last poll and last error, the count of inbound messages not yet acknowledged, drops today by reason (including the topic number of the last dropped message when one is present), and outbound sends in a problem state. Pass `--ids` to also show the last dropped chat and sender IDs; `serve` omits chat and sender IDs unless `--ids` is requested.

**rooms** lists the configured rooms: name, channel, topic, bridge. It reads the config only and does not need serve.

**create-topic** creates a Telegram forum topic for a room and prints its topic number and the `topic_id = N` config line to add; it never edits the config file. A configured room uses its own channel (passing a different `--channel` is an error); an unconfigured room requires `--channel`. The topic title defaults to `ROOM` and can be overridden with `--title` (1–128 characters). If a configured room already has a `topic_id` whose topic still exists, `create-topic` refuses; if existence cannot be determined, it warns and proceeds. It never retries automatically: if the response is lost, it warns that the topic may have been created and to check the chat before trying again.

**rename-topic** changes only the title of a configured room's Telegram forum topic (`--title`, 1–128 characters, not blank); it never edits the config file, changes topic icons, or creates a missing topic. Unconfigured rooms and rooms on the General topic are refused with exit 2. In a supergroup, the bot must be an administrator with `can_manage_topics` unless it created the topic. It never retries automatically: if the response is lost, it warns that the topic may have been renamed and to check the chat before trying again.

**discussion** opens, shows and closes the temporary discussion of a room with `discussion_idle_seconds`. It asks the running relay, which answers between its rounds, so an answer can take up to `poll_seconds`, and longer while callboard is slow. If no answer arrives within 3 minutes, `open` or `close` may still have been carried out; `status` tells. See [Discussions](#discussions).

**doctor** checks that the config parses, each token is set and answers `getMe`, no webhook is set, the bot is an administrator (and warns if it lacks `can_manage_topics`), each channel with topic rooms is a forum and its configured topics still exist, `callboard` and `bellhop` are on `PATH` when a room uses the callboard bridge, serve answers, and the relay answers when a room has `discussion_idle_seconds`. It prints `ok`, `WARN` or `FAIL` per check (`WARN` does not fail `doctor`). To check whether a topic still exists without posting a visible message, `doctor` calls `copyMessages` with a non-existent source (`from_chat_id = 0`, `message_ids = [1]`), first running a control probe against an impossible topic number; if the control probe does not answer `message thread not found`, `doctor` emits one warning for the channel and reports no room as present or lost. This topic probe rests on undocumented Telegram Bot API validation order and has not been verified against the live Telegram service.

**--version** prints `stagedoor <version>` for checkouts, checkout-built wheels and sdists, and `git archive` builds from an exact `v<version>` release tag. Builds from an untagged `git archive` (or one with only non-matching tags) print `stagedoor <version>+<first 12 commit hex>`. The package version and `status --json` `version` field stay the plain package version.

With `--json`, `send`, `status`, `rooms`, `create-topic` and `rename-topic` print JSON on stdout. `send` prints `ok`, `id`, `room` (the room the message went to), `repeated` (`true` when a repeated `--key` returned the earlier result and nothing was sent), `platform_message_ids` and `warnings`. `status` prints `version`, `channels` (per channel `last_poll_at`, `last_error_at`, `last_error`), `pending_inbound`, `drops_today` (channel, then reason, then count), `last_drops_today` (channel, then reason, then `{"topic_id"}` — plus `chat_id` and `sender_id` only with `--ids`) and `outbound_problems` (state to count). `rooms` prints a list of `name`, `channel`, `topic_id` and `bridge` (`null` when send-only). `create-topic` prints `ok`, `room`, `channel`, `title`, `topic_id`, `config_line` and `warnings` (or `{"ok": false, "error": {"message", "uncertain"}}` on failure). `rename-topic` prints `ok`, `room`, `channel`, `topic_id` and `title` (or `{"ok": false, "error": {"message", "uncertain"}}` on failure). `discussion` prints the object shown under [Discussions](#discussions). A failed `send --json` or `discussion --json` prints `{"ok": false, "error": {"code", "message", "permanent", "retry_after"}}`.

Exit codes:

| Code | Meaning |
|---|---|
| 0 | Success. |
| 1 | The operation failed. For `send`: `send_failed`, `send_uncertain`, `busy` or `internal`. For `status`: serve unreachable or returned an error. For `create-topic`: Telegram refused or failed, or the configured room's topic already exists. For `rename-topic`: Telegram refused or failed. For `discussion`: the relay refused or could not finish it. For `doctor`: any check failed or the config does not parse. For `serve` and `relay`: another instance is running; each also exits 1 when it cannot listen on its socket. |
| 2 | Usage or config error: bad arguments, empty text, an invalid config, missing token or env file for `create-topic` or `rename-topic`, an unconfigured room, General topic, or invalid title for `rename-topic`, a room without discussions or a handle outside `members` for `discussion`, or `bad_request` from serve. |
| 3 | `send` and `discussion`: `unknown_room`. |
| 4 | `send`: serve is not reachable on its socket. `discussion`: the relay is not. |

Error codes from `send` on stderr: `bad_request`, `unknown_room`, `send_failed`, `send_uncertain`, `busy`, `internal`. An error with `retry_after` says how long to wait.

## Discussions

A room with a fixed member list rings everybody on every message. A room with `discussion_idle_seconds` rings nobody until you open a discussion with the members you pick, and releases them when the matter is done. One topic can serve many discussions, one at a time.

```toml
[rooms.desk]
channel = "home"
topic_id = 12
bridge = "callboard"
members = ["builder-1", "reviewer-1", "writer-1"]   # who may be invited; nobody joins by being listed
group = "desk"                                       # each discussion gets its own group, desk-<id>
discussion_idle_seconds = 7200
```

```sh
stagedoor discussion open desk --members builder-1,writer-1
stagedoor discussion status desk
stagedoor discussion close desk --id 3f9a1c2b
```

**Open** creates a new closed callboard group with exactly the handles you name and the relay. It opens nothing when a discussion is already open (`discussion_open`) or still closing (`close_incomplete`), when a handle is not in `members`, or when one has not joined callboard. A member who is [away](https://github.com/nielsmadan/callboard/blob/main/docs/user/chat.md#away) is invited and named in `unavailable`; the topic says once that the member was not rung, or may not have been if callboard's answer to a message was lost. Callboard's `[[away.allow_group_rings]]` names exact groups, so it cannot cover the groups of discussions. After `open` has succeeded, write in the topic: only the members of this discussion see the message and are mentioned in it.

**What is delivered.** A message counts for a discussion if it was sent and stored after the discussion opened, compared in whole seconds. Anything else, such as a message in a topic with no open discussion or one that Telegram delivered late, goes to nobody: the topic answers `Nobody received this message: no discussion is open for it. If one is open now, send it again.` It is not delivered later. The comparison uses Telegram's time and this machine's clock, so keep the clock synchronized.

**Close** needs the ID that `open` printed, so that a late close cannot end somebody else's discussion. The relay stops taking messages, removes the members from the group, sends their last replies to the topic and then reports it closed. Closing the latest discussion again succeeds. If a step fails, `close` exits 1 with `close_incomplete` and `retry_after`; the relay keeps trying, and no other discussion opens in the room until the members are out. Two problems do not keep it open and are named in `error` and in the `warnings` of `close`: replies that did not reach the topic, which the relay tries for 15 minutes unless Telegram refuses them for good, and members it could not remove because it is no longer in the group itself.

A discussion also ends by itself, with a notice in the topic:

- `idle`: nobody wrote for `discussion_idle_seconds`. Messages in either direction count, by the time they were written. The period is the one configured when the discussion opened. The relay checks this before it handles anything else, also after a restart, and counts only messages it had handled by then: after an outage longer than the remaining time, the discussion is over even if somebody wrote during the outage. Replies written before that moment are still sent to the topic; messages in the topic get the notice above.
- `roster_changed`: the group no longer has exactly its members, because somebody left, was added or was removed. The relay checks before each post and every 5 minutes. It removes only the members it invited, and never forwards what others wrote.
- `room_changed`: the config no longer has the room, its `discussion_idle_seconds` or one of the members, or the room leads to another chat or topic. In the last case, and when the room is gone, the last replies and the notice are not sent and `error` says so.

The groups stay in callboard with their history, where only the relay's handle is left in them. Nobody who joins a later discussion can read an earlier one.

With `--json`, all three print:

```json
{
  "ok": true,
  "room": "desk",
  "active": true,
  "discussion": {
    "id": "3f9a1c2b",
    "group": "desk-3f9a1c2b",
    "state": "active",
    "members": ["builder-1", "writer-1"],
    "opened_at": "2027-01-02T10:00:00Z",
    "last_activity_at": "2027-01-02T10:04:12Z",
    "expires_at": "2027-01-02T12:04:12Z",
    "closed_at": null,
    "close_reason": null,
    "error": null
  },
  "unavailable": [{"handle": "writer-1", "reason": "away", "until": "2027-01-02T15:00:00Z"}],
  "warnings": []
}
```

`active` is true only while messages are delivered. `discussion` is the latest one, also after it closed, and `null` when there was none in the last 30 days. `state` is `opening`, `active`, `closing` or `closed`. `close_reason` is `closed`, `open_failed` or one of the three above. `opened_at` and `last_activity_at` are `null` if it never opened, `expires_at` is `null` unless it is active. `reason` is `away` or `not_joined`, and `until` is `null` when callboard knows no end. `warnings` are texts about problems that did not stop the request; without `--json` they go to stderr. Errors, beside those of `send`: `discussion_open`, `stale_discussion`, `member_unavailable`, `callboard_failed`, `close_incomplete` and, with exit code 4, `relay_unreachable`.

If you turn on discussions for a room that had fixed members, its old group stays as it is, and replies in it no longer reach the topic.

**Removing `discussion_idle_seconds` does the opposite of switching discussions off:** an open discussion closes, and then everybody in `members` joins one lasting group and is rung by every message in the topic. To stop discussions without that, remove the room's `bridge`, `members`, `group` and `discussion_idle_seconds`, which makes it send-only, or remove the room.

## Delivery

**Inbound is at-least-once.** Serve stores each accepted message before it moves its Telegram offset, and relay acknowledges a message only after the bridge took it. A crash between the two repeats the message. Serve ignores an update it has already stored, so Telegram redelivery does not duplicate. For the callboard bridge, the relay looks in the group's history for its own post before posting again, so a retry does not double-post. A `command` bridge may run twice for one message; the command receives the message `id` and should treat it as a key.

The `command` bridge gets one JSON object on stdin with `id`, `channel`, `room`, `sender_id`, `sender_name`, `text`, `platform_message_id`, `sent_at` and `received_at`. Exit 0 means delivered. Any other exit, or running longer than 60 seconds, is a failed attempt.

**A failed delivery is retried** with backoff from 5 seconds up to 5 minutes. After 5 attempts, or at once on a permanent error, the message is parked and the relay posts a notice in the room: `Could not deliver #N to callboard`.

**Reply history on upgrade.** The relay resumes its new thread cursor from the existing group cursor. Replies that Callboard 0.4.0 had already hidden before that cursor may have been missed; check the affected Callboard threads manually. A fresh group starts at the latest existing messages. If the first filtered-history lookup fails, it starts from the latest ordinary post instead; an older hidden reply after that post can be forwarded if its parent still maps to a delivered inbound message in the same room. The group and thread streams each keep their own order, but their messages can arrive in a different order relative to one another. An unmapped reply waits while a posted inbound delivery in the room is within 10 minutes of its first post attempt; after that, filtered replies are skipped with a warning. Mapping records are kept for 30 days.

**A callboard room needs a joined member.** This is about rooms with a fixed member list; in a [discussion](#discussions) nobody is added later. The relay posts into callboard as a human handle (`relay.callboard_handle`, joined by the relay itself). `group create` needs at least one member who has joined callboard. A room whose members have not joined stays inactive: its messages are retried, parked after 5 attempts, and a notice is posted in the room. The relay rechecks every few minutes and adds members who join later.

**Dropped messages.** Serve drops, and counts in `status`, messages from other chats, anonymous admins, bots, users not in `allowed_user_ids`, topics with no room, send-only rooms, edited messages, service messages and malformed updates. Photos, voice, documents and other non-text content are dropped too; in a room with a bridge, serve replies once per message (or album) in the topic with `Only text messages are supported for now.`

**Outbound states.** Every send is stored. Its state is one of:

| State | Meaning |
|---|---|
| `pending` | In flight. A repeat with the same `--key` returns `busy`. |
| `sent` | Telegram accepted every chunk. A repeat returns the stored result, marked `repeated`, and sends nothing. |
| `retryable` | A transient failure: network trouble with a known unsent chunk, a 429, or cancellation. Serve retries a few times within 30 seconds first. A repeat with the same `--key` resumes at the first unsent chunk. |
| `failed` | Telegram refused permanently. A repeat returns the stored error as `send_failed`. |
| `uncertain` | Telegram may have received the message but the reply was lost. A repeat returns `send_uncertain`. |
| `interrupted` | Serve stopped mid-send. Treated like `uncertain`. |

`uncertain` and `interrupted` are never re-sent automatically: the message may already be in the chat, and a second copy is worse than a missing one. Look at the chat, then send again with a new key if needed.

Without `--key` every send is a new message. With one, a repeat never sends a chunk twice. A key is global, not per room: reusing a key with a different room or text returns the earlier result and sends nothing, so use a distinct key per message. That result names the room the earlier message went to. A repeat that resumes a `retryable` send does send its remaining chunks, so its result is not marked `repeated`. The relay forwards agent replies with the key `cb:<callboard message id>`.

## Running under launchd

Examples are in [`examples/launchd/`](examples/launchd/): `example.stagedoor.serve.plist` and `example.stagedoor.relay.plist`. Copy them, change the label, the paths and the config location, and load them. Both are placeholders with made-up paths.

```sh
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/LABEL.plist    # a user agent; use `system` and /Library/LaunchDaemons for a dedicated service user
launchctl kickstart -k gui/$(id -u)/LABEL                               # restart after a config change
launchctl bootout gui/$(id -u)/LABEL                                    # stop and unload
```

- `PATH` must include the directories holding `stagedoor` and, for the relay, `callboard` and `bellhop`; run `command -v stagedoor callboard bellhop` to find them, and use the real `stagedoor` path in `ProgramArguments`. launchd's default `PATH` has none of them. Only the relay plist needs `callboard` and `bellhop` on its `PATH`.
- `KeepAlive` with `SuccessfulExit` set to false restarts the process after any non-zero exit and leaves it stopped after a clean one. `ThrottleInterval` 10 spaces out restarts. Serve gives in-flight requests 10 seconds after a stop signal and then cancels them, so a send cut off then ends `retryable` or `uncertain`; `ExitTimeOut` 30 leaves headroom beyond that.
- Give serve the token with `env_file` in the config, and keep that file mode 0600. Do not put the token in the plist: plists are normally world-readable. The relay needs no token.
- Both write to log files. Make the directory first.
- Serve and relay run as different users only if both configs set the same `socket` and each user can reach it; the defaults come from each process's own `state_dir`, so set `socket` explicitly in that case and give the relay its own `[relay] state_dir`.
- A config error exits 2 and launchd restarts it every 10 seconds. Check the log if a service keeps cycling.

## First run

1. Write the config and the env file (see above).
2. For a `callboard` room, make sure every member has joined callboard first.
3. Start serve, then relay. The relay backs off and retries while serve is not up.
4. Run `stagedoor doctor`; every line should say `ok`.
5. Run `stagedoor send ROOM hi`, then type in the topic and watch the bridge receive it.

## Security

- **The socket is all-or-nothing.** Serve has no per-operation authorization. Anyone who can open its socket can send to any room under any label, read pending inbound messages and acknowledge them. The only control is the socket file mode.
- **The relay's socket lets its user open and close discussions** in the rooms that opt in, with the handles listed there, and nothing else. Nothing typed in Telegram can do that.
- **The token belongs to the user running serve.** That user, and in a shared-user setup every process of that user, can read it from the env file or the process environment, as well as the chat and the database. The socket mode is a convenience, not a boundary between agents of one user.
- **Callboard posts from the relay's handle are not authenticated.** Anything that can act as that handle can post text that looks like a Telegram message. A relayed message must never count as an approval.
- **`allowed_user_ids` is the only gate on who can speak.** Everyone listed can reach every room's bridge.
- **Before anything that carries authority flows through it, run serve as its own user,** with the token, the state directory and the socket readable only by that user. Give only trusted processes access to the socket. To let other users' agents send, put a send-only wrapper of your own in front of it; stagedoor does not provide one.

## Development

```sh
just setup     # install dependencies and git hooks
just check     # lint, type check, tests with coverage
just check-dist
just release --dry-run   # cut a release with curtains: patch|minor|major or X.Y.Z, --yes
```
