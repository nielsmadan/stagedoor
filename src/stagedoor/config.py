import math
import re
import tomllib
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar
from unicodedata import normalize

from stagedoor.guards import is_int, is_number
from stagedoor.paths import default_state_dir, home_dir

HANDLE_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
MAX_SOCKET_BYTES = 100
DEFAULT_SOCKET_MODE = 0o600
DISCUSSION_ID_LENGTH = 8
CALLBOARD_KEYS = ("members", "group", "discussion_idle_seconds")
MAX_IDLE_SECONDS = 365 * 24 * 3600


class ConfigError(Exception):
    pass


@dataclass(frozen=True)
class TelegramChannel:
    name: str
    token_env: str
    chat_id: int
    allowed_user_ids: frozenset[int]


Channel = TelegramChannel


@dataclass(frozen=True)
class CallboardBridge:
    members: tuple[str, ...]
    group: str
    discussion_idle_seconds: int | None = None
    kind: ClassVar[str] = "callboard"

    @property
    def has_discussions(self) -> bool:
        return self.discussion_idle_seconds is not None


@dataclass(frozen=True)
class CommandBridge:
    command: tuple[str, ...]
    kind: ClassVar[str] = "command"


Bridge = CallboardBridge | CommandBridge


@dataclass(frozen=True)
class Room:
    name: str
    channel: str
    topic_id: int | None
    bridge: Bridge | None


@dataclass(frozen=True)
class RelaySettings:
    state_dir: Path
    callboard_handle: str
    callboard_bin: str
    poll_seconds: float
    socket: Path


@dataclass(frozen=True)
class Config:
    state_dir: Path
    socket: Path
    socket_mode: int
    env_file: Path | None
    channels: Mapping[str, Channel]
    rooms: Mapping[str, Room]
    relay: RelaySettings


@dataclass(frozen=True)
class _Paths:
    base_dir: Path
    home: Path

    def resolve(self, raw: str) -> Path:
        path = Path(raw)
        if raw == "~" or raw.startswith("~/"):
            path = self.home / raw[2:]
        elif not path.is_absolute():
            path = self.base_dir / path
        return path


def _table(data: Mapping[str, Any], key: str, where: str) -> Mapping[str, Any]:
    value = data.get(key, {})
    if not isinstance(value, Mapping):
        raise ConfigError(f"{where}{key} must be a table")
    return value


def _reject_unknown(table: Mapping[str, Any], allowed: set[str], where: str) -> None:
    for key in table:
        if key not in allowed:
            raise ConfigError(f"unknown key {where}{key}")


def _string(table: Mapping[str, Any], key: str, where: str, default: str | None = None) -> str:
    value = table.get(key, default)
    if value is None:
        raise ConfigError(f"missing key {where}{key}")
    if not isinstance(value, str) or not value:
        raise ConfigError(f"{where}{key} must be a non-empty string")
    return value


def _integer(value: object, name: str) -> int:
    if not is_int(value):
        raise ConfigError(f"{name} must be an integer")
    return value


def _string_list(table: Mapping[str, Any], key: str, where: str) -> tuple[str, ...]:
    value = table.get(key)
    name = f"{where}{key}"
    if not isinstance(value, list) or not all(isinstance(item, str) and item for item in value):
        raise ConfigError(f"{name} must be a list of non-empty strings")
    return tuple(value)


def _handle(value: str, name: str) -> str:
    if not HANDLE_RE.match(value):
        raise ConfigError(f"{name} must match {HANDLE_RE.pattern}")
    return value


def _parse_socket_mode(raw: object) -> int:
    if not isinstance(raw, str) or not re.fullmatch(r"[0-7]{3,4}", raw):
        raise ConfigError('socket_mode must be an octal string such as "0600"')
    return int(raw, 8)


def _parse_channel(name: str, table: Mapping[str, Any]) -> Channel:
    where = f"channels.{name}."
    _reject_unknown(table, {"kind", "token_env", "chat_id", "allowed_user_ids"}, where)
    kind = _string(table, "kind", where)
    if kind != "telegram":
        raise ConfigError(f'{where}kind must be "telegram"')
    ids = table.get("allowed_user_ids")
    if not isinstance(ids, list):
        raise ConfigError(f"{where}allowed_user_ids must be a list of integers")
    return TelegramChannel(
        name=name,
        token_env=_string(table, "token_env", where),
        chat_id=_integer(table.get("chat_id"), f"{where}chat_id"),
        allowed_user_ids=frozenset(_integer(i, f"{where}allowed_user_ids") for i in ids),
    )


def _bridge_group(name: str, table: Mapping[str, Any], where: str) -> str:
    if "group" in table:
        return _handle(_string(table, "group", where), f"{where}group")
    group = f"tg-{name}"
    if not HANDLE_RE.match(group):
        raise ConfigError(
            f"{where}group is not set and the default {group!r} must match "
            f"{HANDLE_RE.pattern}; set group"
        )
    return group


def _discussion_idle(table: Mapping[str, Any], group: str, where: str) -> int | None:
    key = "discussion_idle_seconds"
    if key not in table:
        return None
    idle = _integer(table[key], f"{where}{key}")
    if not 1 <= idle <= MAX_IDLE_SECONDS:
        raise ConfigError(f"{where}{key} must be from 1 to {MAX_IDLE_SECONDS}")
    if not HANDLE_RE.match(f"{group}-{'0' * DISCUSSION_ID_LENGTH}"):
        raise ConfigError(f"{where}group {group!r} is too long to prefix discussion groups")
    return idle


def _parse_bridge(name: str, table: Mapping[str, Any]) -> Bridge | None:
    where = f"rooms.{name}."
    kind = table.get("bridge")
    if kind is None:
        for key in (*CALLBOARD_KEYS, "command"):
            if key in table:
                raise ConfigError(f"{where}{key} needs a bridge")
        return None
    if kind == "callboard":
        if "command" in table:
            raise ConfigError(f'{where}command is only valid for bridge = "command"')
        members = _string_list(table, "members", where)
        if not members:
            raise ConfigError(f"{where}members must not be empty")
        for member in members:
            _handle(member, f"{where}members entry")
        group = _bridge_group(name, table, where)
        return CallboardBridge(members, group, _discussion_idle(table, group, where))
    if kind == "command":
        for key in CALLBOARD_KEYS:
            if key in table:
                raise ConfigError(f'{where}{key} is only valid for bridge = "callboard"')
        command = _string_list(table, "command", where)
        if not command:
            raise ConfigError(f"{where}command must not be empty")
        return CommandBridge(command=command)
    raise ConfigError(f'{where}bridge must be "callboard" or "command"')


def _parse_room(name: str, table: Mapping[str, Any], channels: Mapping[str, Channel]) -> Room:
    where = f"rooms.{name}."
    _reject_unknown(
        table,
        {"channel", "topic_id", "bridge", "command", *CALLBOARD_KEYS},
        where,
    )
    channel = _string(table, "channel", where)
    if channel not in channels:
        raise ConfigError(f"{where}channel names unknown channel {channel!r}")
    topic = table.get("topic_id")
    return Room(
        name=name,
        channel=channel,
        topic_id=None if topic is None else _integer(topic, f"{where}topic_id"),
        bridge=_parse_bridge(name, table),
    )


def _parse_relay(table: Mapping[str, Any], state_dir: Path, paths: _Paths) -> RelaySettings:
    where = "relay."
    _reject_unknown(
        table, {"state_dir", "socket", "callboard_handle", "callboard_bin", "poll_seconds"}, where
    )
    poll = table.get("poll_seconds", 5)
    if not is_number(poll) or not math.isfinite(poll) or poll <= 0:
        raise ConfigError("relay.poll_seconds must be a positive number")
    relay_dir = (
        paths.resolve(_string(table, "state_dir", where))
        if "state_dir" in table
        else state_dir / "relay"
    )
    return RelaySettings(
        state_dir=relay_dir,
        callboard_handle=_handle(
            _string(table, "callboard_handle", where, "telegram"), "relay.callboard_handle"
        ),
        callboard_bin=_string(table, "callboard_bin", where, "callboard"),
        poll_seconds=float(poll),
        socket=paths.resolve(_string(table, "socket", where))
        if "socket" in table
        else relay_dir / "relay.sock",
    )


def _check_unique(channels: Mapping[str, Channel], rooms: Mapping[str, Room]) -> None:
    tokens: dict[str, str] = {}
    for channel in channels.values():
        if channel.token_env in tokens:
            raise ConfigError(
                f"channels.{channel.name}.token_env repeats channels.{tokens[channel.token_env]}"
                ".token_env; one token allows one poller"
            )
        tokens[channel.token_env] = channel.name
    places: dict[tuple[str, int | None], str] = {}
    for room in rooms.values():
        place = (room.channel, room.topic_id)
        if place in places:
            raise ConfigError(
                f"rooms.{room.name}.topic_id repeats the place of rooms.{places[place]}"
            )
        places[place] = room.name
    groups: dict[str, str] = {}
    for room in rooms.values():
        if not isinstance(room.bridge, CallboardBridge):
            continue
        if room.bridge.group in groups:
            raise ConfigError(
                f"rooms.{room.name}.group repeats the group of rooms.{groups[room.bridge.group]}"
            )
        groups[room.bridge.group] = room.name


def discussion_rooms(rooms: Mapping[str, Room]) -> dict[str, CallboardBridge]:
    return {
        name: room.bridge
        for name, room in rooms.items()
        if isinstance(room.bridge, CallboardBridge) and room.bridge.has_discussions
    }


# macOS file systems usually ignore case and how an accent is encoded.
def _path_key(path: Path) -> str:
    return normalize("NFD", normalize("NFD", str(path.resolve())).casefold())


def relay_shares_socket(config: Config) -> bool:
    return _path_key(config.relay.socket) == _path_key(config.socket)


def _check_discussions(
    rooms: Mapping[str, Room], relay: RelaySettings, socket: Path, *, socket_is_set: bool
) -> None:
    discussions = discussion_rooms(rooms)
    if relay.socket == socket and (discussions or socket_is_set):
        raise ConfigError("relay.socket must differ from socket")
    for name, bridge in discussions.items():
        if relay.callboard_handle in bridge.members:
            raise ConfigError(f"rooms.{name}.members must not name relay.callboard_handle")
    if not discussions:
        return
    if len(str(relay.socket).encode()) > MAX_SOCKET_BYTES:
        raise ConfigError(
            f"relay socket path is longer than {MAX_SOCKET_BYTES} bytes; set relay.socket"
        )


def parse_config(data: Mapping[str, Any], *, base_dir: Path, env: Mapping[str, str]) -> Config:
    _reject_unknown(
        data,
        {"state_dir", "socket", "socket_mode", "env_file", "channels", "rooms", "relay"},
        "",
    )
    paths = _Paths(base_dir=base_dir, home=home_dir(env))
    raw_state = data.get("state_dir")
    state_dir = (
        default_state_dir(env)
        if raw_state is None
        else paths.resolve(_string(data, "state_dir", ""))
    )
    socket = (
        state_dir / "serve.sock"
        if "socket" not in data
        else paths.resolve(_string(data, "socket", ""))
    )
    if len(str(socket).encode()) > MAX_SOCKET_BYTES:
        raise ConfigError(f"socket path is longer than {MAX_SOCKET_BYTES} bytes")
    mode = _parse_socket_mode(data["socket_mode"]) if "socket_mode" in data else DEFAULT_SOCKET_MODE
    env_file = paths.resolve(_string(data, "env_file", "")) if "env_file" in data else None
    raw_channels = _table(data, "channels", "")
    channels = {
        name: _parse_channel(name, _table(raw_channels, name, "channels.")) for name in raw_channels
    }
    raw_rooms = _table(data, "rooms", "")
    rooms = {
        name: _parse_room(name, _table(raw_rooms, name, "rooms."), channels) for name in raw_rooms
    }
    _check_unique(channels, rooms)
    raw_relay = _table(data, "relay", "")
    relay = _parse_relay(raw_relay, state_dir, paths)
    _check_discussions(rooms, relay, socket, socket_is_set="socket" in raw_relay)
    return Config(
        state_dir=state_dir,
        socket=socket,
        socket_mode=mode,
        env_file=env_file,
        channels=channels,
        rooms=rooms,
        relay=relay,
    )


def load_config(path: Path, env: Mapping[str, str]) -> Config:
    try:
        with path.open("rb") as handle:
            data = tomllib.load(handle)
    except OSError as exc:
        raise ConfigError(f"cannot read config {path}: {exc.strerror}") from None
    except (tomllib.TOMLDecodeError, UnicodeDecodeError) as exc:
        raise ConfigError(f"invalid TOML in {path}: {exc}") from None
    return parse_config(data, base_dir=path.parent, env=env)


def _strip_quotes(value: str) -> str:
    for quote in ("'", '"'):
        if value.startswith(quote) and value.endswith(quote) and len(value) > len(quote):
            return value[1:-1]
    return value


def parse_env_file(text: str) -> dict[str, str]:
    values: dict[str, str] = {}
    for number, raw in enumerate(text.split("\n"), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, separator, value = line.partition("=")
        key = key.strip()
        if not separator or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            raise ConfigError(f"env file line {number} is not KEY=VALUE")
        values[key] = _strip_quotes(value.strip())
    return values


def merged_env(
    config: Config, env: Mapping[str, str], read_text: Callable[[Path], str]
) -> dict[str, str]:
    if config.env_file is None:
        return dict(env)
    try:
        text = read_text(config.env_file)
    except OSError as exc:
        raise ConfigError(f"cannot read env file {config.env_file}: {exc.strerror}") from None
    except UnicodeDecodeError:
        raise ConfigError(f"env file {config.env_file} is not valid UTF-8") from None
    return {**parse_env_file(text), **env}


def room_for(config: Config, channel: str, chat_id: int, topic_id: int | None) -> Room | None:
    chan = config.channels.get(channel)
    if chan is None or chan.chat_id != chat_id:
        return None
    return next(
        (r for r in config.rooms.values() if r.channel == channel and r.topic_id == topic_id),
        None,
    )
