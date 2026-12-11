# Changelog

User-facing changes to stagedoor. While it is on `0.x`, a minor release may break things.

## Unreleased

- `stagedoor serve` polls a Telegram forum group and stores inbound text messages.
- `stagedoor relay` carries them to a callboard group or a command, and posts replies back into the topic.
- `stagedoor send` posts to a room with `--silent`, `--from`, `--reply-to` and an idempotency `--key`.
- `stagedoor status`, `rooms` and `doctor` show state, rooms and configuration problems.
- TOML config with channels, rooms and relay settings; example launchd plists.
