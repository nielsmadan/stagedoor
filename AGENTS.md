# AGENTS.md

Canonical coding-agent guidance for stagedoor.

## What this is

stagedoor is a Python 3.13 CLI that gateways an agent fleet to Telegram: `serve` holds the bot
token and polls the chat, `relay` carries messages to callboard or command bridges and back.
`README.md` is the authoritative description of the CLI, config, exit codes and delivery contract.

## Commands

```sh
just setup          # uv sync --locked --all-groups, then lefthook install
just check          # check-static + coverage
just check-static   # ruff check, ruff format --check, mypy --strict over src and tests
just coverage       # pytest with branch coverage; fails under 80%
just test           # pytest -q, no coverage
just format         # ruff format (writes)
just build          # sdist, then the wheel built from that sdist
just check-dist     # build, install each archive in a fresh venv and smoke-test the CLI
just release --dry-run   # curtains release preview
```

Release only when asked to, or when releasing is your role.

Run one test with `uv run --locked pytest tests/test_store.py::test_name -q`.

The pre-push hook runs `just check-static` and `just coverage` through `curtains run`, so pushing
needs `curtains` on `PATH` and lets `just release` skip checks the push already passed. CI runs
`just check` on Ubuntu and macOS, and `just check-dist` on macOS (the release job's OS) on every
push to main. The release workflow runs the workflow checkout's recipes against the tagged
`release-source` tree. `scripts/release.json` is the curtains policy; `CHANGELOG.md` is written by
curtains and never edited by hand.

## Layout

- `src/stagedoor/cli.py`: argument parsing and the `send`, `status`, `rooms`, `create-topic`, `rename-topic`, `discussion`, `doctor` commands.
- `src/stagedoor/build_version.py`: CLI `--version` resolution from packaged `git archive` (`export-subst`) metadata.
- `src/stagedoor/serve.py`, `store.py`, `telegram.py`: the token-holding process, its SQLite store
  and the Telegram client.
- `src/stagedoor/relay/`: the relay loop, bridges, callboard history lookup and its own state.
  `discussions.py` opens, checks and closes temporary discussions; `control.py` is the relay's
  socket, through which the `discussion` command reaches it.
- `src/stagedoor/protocol.py`: the Unix-socket protocol, the only thing serve and relay share;
  the relay's own socket speaks it too.
- `src/stagedoor/config.py`: TOML config loading and validation; unknown keys are errors.
- `tests/`: one file per module; `relay_fakes.py` and `serve_fakes.py` hold the fakes,
  `fixtures/telegram/` real-shaped updates.
- `examples/`: the example config (parsed by `tests/test_config.py`) and launchd plists.

## Gotchas

- `serve` must never import from `stagedoor.relay`; the split lets serve later run as its own
  user. See [docs/design.md](docs/design.md) for the delivery rules every change must keep.
- Exactly one relay per serve: pending messages carry no leases.
- Signal handlers stay lock-free (the relay sets a flag and wakes through `signal.set_wakeup_fd`).
- 0.1.0 is released: a schema change bumps `user_version` and ships a migration.
- `tests/test_relay_callboard_live.py` runs against a real `callboard` when one is on `PATH` and
  skips otherwise; it isolates `XDG_*` directories.
- Examples use made-up names, IDs and paths; never commit a real token, chat ID or user ID.

## Docs

[docs/overview.md](docs/overview.md) maps the docs. Update the README when the CLI, config or
delivery contract changes, and `docs/design.md` when a design constraint does.
