import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from stagedoor.config import CallboardBridge, CommandBridge, Config, RelaySettings, Room
from stagedoor.model import InboundMessage, inbound_to_json
from stagedoor.relay.runner import CompletedRun, Runner

CALLBOARD_TIMEOUT = 90.0
COMMAND_TIMEOUT = 60.0
HEADER_PREFIX = "Telegram · "
FOOTER = "— reply in this group to answer on Telegram"
MARKER_RE = re.compile(r" \(#(\d+)\):$")
SETUP_CODES = frozenset({"not_a_member", "conversation_not_found", "unknown_handle"})
PERMANENT_CODES = frozenset(
    {"usage", "invalid_config", "screening_rejected", "screening_input_too_large"}
)
STDERR_TAIL = 300


def callboard_body(
    msg: InboundMessage, room: Room, bridge: CallboardBridge, members: Sequence[str]
) -> str:
    mentioned = [member for member in bridge.members if member in members]
    clock = datetime.fromisoformat(msg.sent_at).strftime("%H:%M")
    header = f"{HEADER_PREFIX}{room.name} · {msg.sender_name} · {clock} UTC (#{msg.id}):"
    lines = [" ".join(f"@{member}" for member in mentioned)] if mentioned else []
    return "\n".join([*lines, header, msg.text, FOOTER])


def body_marker(body: str) -> int | None:
    header = next((line for line in body.split("\n") if line.startswith(HEADER_PREFIX)), None)
    match = None if header is None else MARKER_RE.search(header)
    return None if match is None else int(match.group(1))


def child_env(env: Mapping[str, str], config: Config) -> dict[str, str]:
    tokens = {channel.token_env for channel in config.channels.values()}
    return {name: value for name, value in env.items() if name not in tokens}


def command_argv(bridge: CommandBridge, room: Room) -> list[str]:
    return [part.replace("{room}", room.name) for part in bridge.command]


def command_stdin(msg: InboundMessage) -> str:
    return json.dumps(inbound_to_json(msg), ensure_ascii=False)


@dataclass(frozen=True)
class Envelope:
    ok: bool
    data: Mapping[str, Any] = field(default_factory=dict)
    code: str | None = None
    detail: str = ""

    @property
    def message_id(self) -> str | None:
        message = self.data.get("message")
        if not isinstance(message, Mapping):
            return None
        message_id = message.get("id")
        return message_id if isinstance(message_id, str) else None

    @property
    def warnings(self) -> list[str]:
        warnings = self.data.get("warnings")
        return [str(w) for w in warnings] if isinstance(warnings, list) else []

    def items(self, key: str) -> list[Mapping[str, Any]]:
        value = self.data.get(key)
        if not isinstance(value, list):
            return []
        return [item for item in value if isinstance(item, Mapping)]

    def describe(self) -> str:
        return f"{self.code}: {self.detail}" if self.detail else str(self.code)


def _tail(text: str) -> str:
    return text.strip()[-STDERR_TAIL:]


def parse_envelope(run: CompletedRun) -> Envelope:
    try:
        data = json.loads(run.stdout)
    except ValueError:
        data = None
    if not isinstance(data, dict) or data.get("schema_version") != 1:
        if run.timed_out:
            return Envelope(False, code="timeout", detail="callboard timed out")
        return Envelope(
            False,
            code="bad_output",
            detail=f"exit {run.returncode} without a JSON envelope: {_tail(run.stderr)}",
        )
    if data.get("status") == "ok" and run.returncode == 0 and not run.timed_out:
        return Envelope(True, data)
    error = data.get("error")
    error = error if isinstance(error, Mapping) else {}
    code = error.get("code")
    return Envelope(
        False,
        data,
        code=code if isinstance(code, str) else "timeout" if run.timed_out else "error",
        detail=str(error.get("message", f"exit {run.returncode}")),
    )


@dataclass(frozen=True)
class Outcome:
    kind: Literal["delivered", "transient", "permanent", "stopped"]
    message_id: str | None = None
    error: str = ""
    needs_setup: bool = False
    refused: bool = False
    held: tuple[Mapping[str, Any], ...] = ()


def held_recipients(envelope: Envelope) -> tuple[Mapping[str, Any], ...]:
    message = envelope.data.get("message")
    receipts = message.get("receipts") if isinstance(message, Mapping) else None
    rung = {
        receipt.get("recipient")
        for receipt in (receipts if isinstance(receipts, list) else [])
        if isinstance(receipt, Mapping) and receipt.get("ping") in {"idle", "now"}
    }
    return tuple(away for away in envelope.items("away") if away.get("handle") not in rung)


def callboard_outcome(envelope: Envelope) -> Outcome:
    if envelope.message_id is not None:
        return Outcome("delivered", message_id=envelope.message_id)
    if envelope.code in PERMANENT_CODES:
        return Outcome("permanent", error=envelope.describe())
    return Outcome("transient", error=envelope.describe(), needs_setup=envelope.code in SETUP_CODES)


def command_outcome(run: CompletedRun) -> Outcome:
    if run.timed_out:
        return Outcome("transient", error=f"timed out after {COMMAND_TIMEOUT:g} s")
    if run.returncode == 0:
        return Outcome("delivered")
    detail = _tail(run.stderr)
    return Outcome("transient", error=f"exit {run.returncode}" + (f": {detail}" if detail else ""))


class Callboard:
    def __init__(self, settings: RelaySettings, runner: Runner, env: Mapping[str, str]) -> None:
        self._bin = settings.callboard_bin
        self.handle = settings.callboard_handle
        self._runner = runner
        self._env = env

    def run(
        self,
        args: Sequence[str],
        *,
        stdin: str | None = None,
        quiet: bool = False,
        timeout: float = CALLBOARD_TIMEOUT,
    ) -> Envelope:
        return self._call([*args, "--as", self.handle], stdin=stdin, quiet=quiet, timeout=timeout)

    def join(self, timeout: float = CALLBOARD_TIMEOUT) -> Envelope:
        return self._call(
            ["join", self.handle, "--human"], stdin=None, quiet=False, timeout=timeout
        )

    def _call(
        self, args: Sequence[str], *, stdin: str | None, quiet: bool, timeout: float
    ) -> Envelope:
        env = {**self._env, "CALLBOARD_TRACE": "off"} if quiet else self._env
        run = self._runner([self._bin, *args, "--json"], stdin=stdin, env=env, timeout=timeout)
        return parse_envelope(run)
