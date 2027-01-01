# Design notes

Why stagedoor is built the way it is, and what later work must keep. The README describes behaviour; this file records the reasons and the constraints.

## Plumbing only

stagedoor moves messages. It does not compose digests, decide what is urgent, or apply quiet hours. Those are policy, and they belong to the jobs and agents that call `stagedoor send`. A feature that needs to know what a message means belongs in the caller.

## Two processes

`serve` holds the tokens and is the only process that talks to a chat service. `relay` runs as the user whose agents receive messages, because the tools it drives (callboard, bellhop) keep their state in that user's home.

The split exists so that `serve` can later run as its own service user, with the token, its database and its socket out of the agents' reach, without a code change. Keep it that way:

- `serve` must never import or run anything from the relay side.
- Every path `serve` uses (state directory, socket) stays configurable, and the relay's state directory stays a separate key.
- The socket protocol is the only thing the two share.

Exactly one relay runs per serve. `inbound.pending` hands out messages without leases or claims, so a second relay would deliver everything twice. Both processes take a lock file to enforce this.

## Rooms and bridges

A room binds to several agents, and every inbound message rings all of them. There is no mention routing and no mute in stagedoor. A member who wants quiet sets callboard's own attention on the group.

The `callboard` bridge is the default for agent fleets. Messages land in stored group history that other tools can read, agents reply the way they already talk to each other, and long messages arrive as callboard doorbells rather than being pushed into a prompt. The `command` bridge keeps stagedoor usable without callboard. Its argv substitutes only `{room}`, and the message travels on stdin, so no message text ever reaches a command line.

Replies come back from callboard only, and only from group messages. DMs to the relay's handle are logged and ignored. The relay polls ordinary history and `--replies-to` its configured handle with separate durable cursors. The second stream only forwards direct replies whose parent maps to a delivered inbound message in the same room. On Callboard 0.3.0, replies can also appear in ordinary history. The relay checkpoints an ID-only terminal disposition with each parented ordinary send and each mapped filtered send. Both streams consult it before looking up the parent, and each disposition is committed with the cursor in one transaction. The relay retains every terminal ID for the lifetime of the relay store, including after both streams see it; this prevents replay after cursor repair and changes to history visibility. Disk use grows linearly by one small row per parented main or mapped filtered reply; the table holds no message content or sender. Each stream is ordered, but their interleaving is not guaranteed. Initial backward discovery persists its progress across bounded polling rounds.

Migration seeds the filtered cursor from the existing group cursor, so a 0.4.0 reply hidden before that cursor can be missed and needs manual inspection. If the initial filtered lookup fails, the relay saves the latest ordinary-history ID as both readers' boundary and keeps the room ready. A previously hidden reply after that boundary can be forwarded on recovery only if its parent still maps to a delivered inbound message in the same room. An unmapped reply waits while a posted inbound delivery is within 10 minutes of its first post attempt; the window does not restart for later replies. Filtered replies still unmapped after that are skipped with a warning. A missing cursor is independently reinitialized at the latest available message. A crash after serve accepts a send but before the disposition and cursor commit still relies on serve's key retention; if that key expires before restart, a duplicate remains possible. Losing the relay store also loses its disposition record.

## Delivery rules

These hold every change to `serve`, the store, or the relay together:

- **Inbound offset and row commit together.** Serve writes the inbound row (or the drop record) and the new Telegram offset in one transaction. `update_id` is unique per channel, so a replayed update cannot duplicate a row.
- **Deliver, then acknowledge.** The relay records a delivery as `sending` before it posts, marks it delivered after, and acknowledges to serve only after that. After a crash, a row that was actually posted is found again by its `#<id>` marker in the group's history. A row that never reached the post step is posted without searching.
- **Order within a room.** A message waiting for a retry holds back later messages of the same room. Other rooms carry on.
- **No blind re-send after an ambiguous failure.** A send whose outcome is unknown ends `uncertain` and is never retried automatically. Only failures that guarantee nothing was sent (a 429, an error before the request was written, cancellation) end `retryable`, and only those resume at the first unsent chunk when replayed with the same key.
- **Formatting fallback happens once and persists.** Unmarked outbound messages and relayed agent replies stay on `sendMessage` with no `parse_mode` and bold the literal sender label via a UTF-16 `bold` entity; `--markdown` opts into `sendRichMessage` (`rich_message.markdown`) with the sender label escaped and single-line so sender text can never inject markup or HTML. A definitive well-formed 400 formatting, rich-message, entity, length, or block-limit rejection (`sent=False`) switches the outbound row to `fallback_plain = 1` with the plain chunk count before sending the original text once as plain `sendMessage` chunks (no `entities`), preserving room, topic, silent, reply targeting on chunk 0, and the retry budget. Persisting `fallback_plain` ensures partial multi-chunk fallback deliveries resume at the unsent plain chunk across retries and restarts without re-sending rejected formatting or duplicating chunks. Unrelated 4xx, 429, 5xx, malformed responses, and transport errors never trigger fallback.
- **Permanent errors are not retried.** The relay parks the message, posts one notice in the room, and moves on, so one bad message never blocks a room forever.

## Constraints for later work

- **Approvals do not go through the relay or callboard.** A relayed message can be forged by anything that can act as the relay's handle. An approval gate needs `serve` running as its own user and an interface agents cannot open. That is a separate piece of work, built on the service-user split above.
- **Signal handlers stay lock-free.** A handler that takes a lock (for example `threading.Event.set()`) deadlocks when a second signal lands inside it, which is exactly what `uv run` forwarding plus a direct `kill` produces. The relay's handler only sets a flag and wakes its sleep through `signal.set_wakeup_fd`. Serve uses asyncio's signal handlers.
- **Schema versions.** Both SQLite files carry a schema version. After the first release, every schema change bumps the version and ships a migration, and a newer file is refused.
- **A second channel kind brings its own seam.** Telegram is wired by name in config, serve and the store. Factor the channel interface out when the second kind arrives, not before.
- **Known limits, accepted for now.**
  - Serve hands out the oldest 50 undelivered messages, so 50 or more pending messages in one failing room delay other rooms until they are parked.
  - A `send` that waits longer than the client's 90-second timeout reports a transient error although serve finishes it; repeat with `--key` to stay safe.
