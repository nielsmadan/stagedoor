# Changelog

User-facing changes to stagedoor. While it is on `0.x`, a minor release may break things.

`curtains` writes each release's section from its commit messages when the release is cut.
Don't edit this file by hand or add an `Unreleased` section; `curtains` refuses to release while
one is present.

## 0.4.0 - 2027-01-02

### Features

- Add temporary discussions to callboard rooms (migrates the relay store, no downgrade) (#13)

## 0.3.0 - 2027-01-01

### Features

- Manage forum topics and report lost topics and dropped topic IDs (#5)
- Include commit hash in --version for untagged git archives (#7)
- Add rename-topic command (#8)
- Add --markdown option and bold sender labels (#9)

### Fixes

- Document backing up the store before an upgrade (#11)

## 0.2.0 - 2026-12-22

### Features

- Report repeated keys and the actual room in send results (#2)

### Fixes

- Forward replies to relayed posts (#4)

## 0.1.0 - 2026-12-11

### Features

- Add Telegram channel gateway with serve, relay and send
