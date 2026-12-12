# Overview

stagedoor is a channel gateway for an agent fleet. `stagedoor serve` holds the Telegram bot token,
polls the chat and stores every message in SQLite; `stagedoor relay` carries inbound messages to a
callboard group or a command and sends replies back; `stagedoor send` posts to a room through
serve's Unix socket.

## Where things are documented

- [README](../README.md): install, Telegram setup, configuration, commands, delivery guarantees,
  launchd and security. The user-facing reference.
- [Design notes](design.md): why serve and relay are separate, the delivery rules, and constraints
  for later work.
- [AGENTS.md](../AGENTS.md): commands, layout and conventions for working on the code.
- [examples/](../examples/): an example config and launchd plists.

Open work: cadet project `stagedoor`.
