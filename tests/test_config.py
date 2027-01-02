import copy
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from conftest import config_from, home_channel
from stagedoor.config import (
    CallboardBridge,
    CommandBridge,
    Config,
    ConfigError,
    load_config,
    merged_env,
    parse_config,
    parse_env_file,
    room_for,
)

ENV = {"HOME": "/home/alice"}
BASE = Path("/etc/stagedoor")

FULL: dict[str, Any] = {
    "state_dir": "~/state",
    "socket": "run/serve.sock",
    "socket_mode": "0660",
    "env_file": "~/secrets.env",
    "channels": {
        "home": {
            "kind": "telegram",
            "token_env": "TOKEN_HOME",
            "chat_id": -1001234567890,
            "allowed_user_ids": [111111111, 222222222],
        }
    },
    "rooms": {
        "ops": {
            "channel": "home",
            "topic_id": 3,
            "bridge": "callboard",
            "members": ["builder-1", "reviewer-1"],
            "group": "tg-ops-group",
        },
        "alerts": {"channel": "home", "topic_id": 6},
        "hooks": {
            "channel": "home",
            "topic_id": 9,
            "bridge": "command",
            "command": ["deliver-to", "{room}"],
        },
        "general": {"channel": "home", "bridge": "callboard", "members": ["alice"]},
    },
    "relay": {
        "state_dir": "/var/relay",
        "callboard_handle": "tg-relay",
        "callboard_bin": "/opt/bin/callboard",
        "poll_seconds": 2.5,
    },
}

MINIMAL: dict[str, Any] = {
    "channels": FULL["channels"],
    "rooms": {"ops": {"channel": "home", "topic_id": 3, "bridge": "callboard", "members": ["bob"]}},
}


def parse(data: Mapping[str, Any], env: Mapping[str, str] = ENV) -> Config:
    return parse_config(data, base_dir=BASE, env=env)


def mutated(base: Mapping[str, Any], path: list[str], value: object) -> dict[str, Any]:
    data = copy.deepcopy(dict(base))
    node = data
    for key in path[:-1]:
        node = node[key]
    if value is ...:
        del node[path[-1]]
    else:
        node[path[-1]] = value
    return data


def test_full_config_becomes_dataclasses() -> None:
    config = parse(FULL)
    assert config.state_dir == Path("/home/alice/state")
    assert config.socket == Path("/etc/stagedoor/run/serve.sock")
    assert config.socket_mode == 0o660
    assert config.env_file == Path("/home/alice/secrets.env")
    channel = config.channels["home"]
    assert (channel.name, channel.token_env, channel.chat_id) == (
        "home",
        "TOKEN_HOME",
        -1001234567890,
    )
    assert channel.allowed_user_ids == frozenset({111111111, 222222222})
    assert config.rooms["ops"].bridge == CallboardBridge(
        members=("builder-1", "reviewer-1"), group="tg-ops-group"
    )
    assert config.rooms["alerts"].bridge is None
    assert config.rooms["hooks"].bridge == CommandBridge(command=("deliver-to", "{room}"))
    assert config.rooms["general"].topic_id is None
    assert config.relay.state_dir == Path("/var/relay")
    assert config.relay.callboard_handle == "tg-relay"
    assert config.relay.callboard_bin == "/opt/bin/callboard"
    assert config.relay.poll_seconds == 2.5


def test_defaults() -> None:
    config = parse(MINIMAL, {"HOME": "/home/alice", "XDG_STATE_HOME": "/xdg/state"})
    assert config.state_dir == Path("/xdg/state/stagedoor")
    assert config.socket == Path("/xdg/state/stagedoor/serve.sock")
    assert config.socket_mode == 0o600
    assert config.env_file is None
    assert config.relay.state_dir == Path("/xdg/state/stagedoor/relay")
    assert config.relay.callboard_handle == "telegram"
    assert config.relay.callboard_bin == "callboard"
    assert config.relay.poll_seconds == 5.0
    assert config.rooms["ops"].bridge == CallboardBridge(members=("bob",), group="tg-ops")


def test_relay_state_dir_follows_configured_state_dir() -> None:
    config = parse({**MINIMAL, "state_dir": "/srv/sd"})
    assert config.relay.state_dir == Path("/srv/sd/relay")
    assert config.socket == Path("/srv/sd/serve.sock")


def test_paths_resolve_against_home_and_config_dir() -> None:
    data = {**MINIMAL, "state_dir": "~", "socket": "~/s.sock", "env_file": "rel.env"}
    config = parse(data)
    assert config.state_dir == Path("/home/alice")
    assert config.socket == Path("/home/alice/s.sock")
    assert config.env_file == Path("/etc/stagedoor/rel.env")


def test_empty_config_has_no_channels_or_rooms() -> None:
    config = parse({})
    assert (dict(config.channels), dict(config.rooms)) == ({}, {})


@pytest.mark.parametrize(
    ("path", "value", "key"),
    [
        (["bogus"], 1, "bogus"),
        (["channels", "home", "bogus"], 1, "channels.home.bogus"),
        (["rooms", "ops", "bogus"], 1, "rooms.ops.bogus"),
        (["relay", "bogus"], 1, "relay.bogus"),
        (["channels", "home", "kind"], "signal", "channels.home.kind"),
        (["channels", "home", "kind"], ..., "channels.home.kind"),
        (["channels", "home", "token_env"], ..., "channels.home.token_env"),
        (["channels", "home", "chat_id"], "x", "channels.home.chat_id"),
        (["channels", "home", "allowed_user_ids"], ..., "channels.home.allowed_user_ids"),
        (["channels", "home", "allowed_user_ids"], ["a"], "channels.home.allowed_user_ids"),
        (["rooms", "ops", "channel"], "nope", "rooms.ops.channel"),
        (["rooms", "ops", "topic_id"], "3", "rooms.ops.topic_id"),
        (["rooms", "ops", "bridge"], "pigeon", "rooms.ops.bridge"),
        (["rooms", "ops", "members"], [], "rooms.ops.members"),
        (["rooms", "ops", "members"], ["Bad Name"], "rooms.ops.members"),
        (["rooms", "ops", "group"], "Bad Group", "rooms.ops.group"),
        (["relay", "callboard_handle"], "-bad", "relay.callboard_handle"),
        (["rooms", "ops", "command"], ["x"], "rooms.ops.command"),
        (["relay", "poll_seconds"], 0, "relay.poll_seconds"),
        (["socket_mode"], "0689", "socket_mode"),
        (["socket_mode"], 600, "socket_mode"),
        (["socket"], "/" + "a" * 100, "socket"),
        (["relay", "poll_seconds"], float("nan"), "relay.poll_seconds"),
        (["relay", "poll_seconds"], float("inf"), "relay.poll_seconds"),
    ],
)
def test_validation_error_names_the_key(path: list[str], value: object, key: str) -> None:
    base = {**MINIMAL, "rooms": {"ops": dict(FULL["rooms"]["ops"])}, "relay": {}}
    with pytest.raises(ConfigError, match=rf"(?<![\w.]){re.escape(key)}(?![\w.])"):
        parse(mutated(base, path, value))


def test_two_rooms_with_the_same_place_are_refused() -> None:
    data = mutated(FULL, ["rooms", "alerts", "topic_id"], 3)
    with pytest.raises(ConfigError, match=r"rooms\.(alerts|ops)\.topic_id"):
        parse(data)


def test_two_general_rooms_collide_on_none() -> None:
    data = mutated(FULL, ["rooms", "other"], {"channel": "home"})
    with pytest.raises(ConfigError, match=r"rooms\.(other|general)\.topic_id"):
        parse(data)


def test_two_callboard_rooms_with_the_same_group_are_refused() -> None:
    data = mutated(FULL, ["rooms", "general", "group"], "tg-ops-group")
    with pytest.raises(ConfigError, match=r"rooms\.(general|ops)\.group"):
        parse(data)


def test_two_channels_with_the_same_token_env_are_refused() -> None:
    second = {**FULL["channels"]["home"], "chat_id": -1009999999999}
    data = mutated(FULL, ["channels", "second"], second)
    with pytest.raises(ConfigError, match=r"channels\.second\.token_env"):
        parse(data)


def test_command_bridge_needs_a_command() -> None:
    data = mutated(FULL, ["rooms", "hooks", "command"], ...)
    with pytest.raises(ConfigError, match=r"rooms\.hooks\.command"):
        parse(data)


def test_command_bridge_refuses_empty_command() -> None:
    data = mutated(FULL, ["rooms", "hooks", "command"], [])
    with pytest.raises(ConfigError, match=r"rooms\.hooks\.command"):
        parse(data)


@pytest.mark.parametrize("key", ["members", "group", "discussion_idle_seconds"])
def test_command_room_refuses_callboard_keys(key: str) -> None:
    data = mutated(FULL, ["rooms", "hooks", key], ["alice"] if key == "members" else "tg-x")
    with pytest.raises(ConfigError, match=rf"rooms\.hooks\.{key}"):
        parse(data)


@pytest.mark.parametrize("key", ["members", "group", "discussion_idle_seconds", "command"])
def test_send_only_room_refuses_bridge_keys(key: str) -> None:
    data = mutated(FULL, ["rooms", "alerts", key], ["alice"] if key != "group" else "tg-x")
    with pytest.raises(ConfigError, match=rf"rooms\.alerts\.{key}"):
        parse(data)


def test_error_never_echoes_the_offending_value() -> None:
    data = mutated(FULL, ["channels", "home", "chat_id"], "sekret-value")
    with pytest.raises(ConfigError) as info:
        parse(data)
    assert "sekret-value" not in str(info.value)


def test_socket_path_of_exactly_the_limit_is_accepted() -> None:
    assert parse({**MINIMAL, "socket": "/" + "a" * 99}).socket == Path("/" + "a" * 99)


def test_default_group_from_a_bad_room_name_says_so() -> None:
    data = {
        **MINIMAL,
        "rooms": {"Ops": {"channel": "home", "bridge": "callboard", "members": ["bob"]}},
    }
    with pytest.raises(ConfigError, match=r"rooms\.Ops\.group is not set"):
        parse(data)


def test_relative_state_dir_resolves_against_config_dir() -> None:
    config = parse({**MINIMAL, "relay": {"state_dir": "relay-state"}})
    assert config.relay.state_dir == Path("/etc/stagedoor/relay-state")


def test_load_config_reports_invalid_utf8(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_bytes(b"\xff\xfe")
    with pytest.raises(ConfigError, match="invalid TOML"):
        load_config(path, {"HOME": "/h"})


def test_merged_env_reports_unreadable_env_file() -> None:
    def read(path: Path) -> str:
        raise FileNotFoundError(2, "No such file or directory", str(path))

    with pytest.raises(ConfigError, match=r"cannot read env file /home/alice/secrets\.env"):
        merged_env(parse(FULL), {}, read)


def test_load_config_reads_a_file(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text(
        '[channels.home]\nkind = "telegram"\ntoken_env = "T"\nchat_id = 1\nallowed_user_ids = []\n'
        '[rooms.a]\nchannel = "home"\ntopic_id = 2\n'
    )
    config = load_config(path, {"HOME": "/h", "XDG_STATE_HOME": "/s"})
    assert config.rooms["a"].topic_id == 2


def test_load_config_reports_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="cannot read config"):
        load_config(tmp_path / "absent.toml", ENV)


def test_load_config_reports_bad_toml(tmp_path: Path) -> None:
    path = tmp_path / "config.toml"
    path.write_text("this is = = not toml")
    with pytest.raises(ConfigError, match="invalid TOML"):
        load_config(path, ENV)


def test_example_config_parses() -> None:
    path = Path(__file__).parent.parent / "examples" / "config.example.toml"
    config = load_config(path, {"HOME": "/home/alice"})
    assert set(config.rooms) == {"ops", "desk", "hooks", "alerts"}
    assert isinstance(config.rooms["ops"].bridge, CallboardBridge)
    assert isinstance(config.rooms["hooks"].bridge, CommandBridge)
    assert config.rooms["alerts"].bridge is None


def test_env_file_parsing() -> None:
    text = (
        '# comment\n\nA=1\n  B = two words \nC="quoted value"\nD=\'single\'\nE=""\nF=$HOME\nG=a=b\n'
    )
    assert parse_env_file(text) == {
        "A": "1",
        "B": "two words",
        "C": "quoted value",
        "D": "single",
        "E": "",
        "F": "$HOME",
        "G": "a=b",
    }


def test_env_file_strips_only_one_pair_of_quotes() -> None:
    assert parse_env_file('A="\'x\'"\nB="open\n') == {"A": "'x'", "B": '"open'}


@pytest.mark.parametrize(
    ("text", "line"),
    [("A=1\nnot a pair with sekret\n", 2), ("A=1\n\n=sekret\n", 3), ("1BAD=sekret", 1)],
)
def test_env_file_malformed_line_names_number_not_content(text: str, line: int) -> None:
    with pytest.raises(ConfigError) as info:
        parse_env_file(text)
    assert f"line {line}" in str(info.value)
    assert "sekret" not in str(info.value)


def test_merged_env_existing_wins() -> None:
    config = parse(FULL)
    reads: list[Path] = []

    def read(path: Path) -> str:
        reads.append(path)
        return "TOKEN_HOME=from-file\nOTHER=file\n"

    merged = merged_env(config, {"TOKEN_HOME": "from-env", "PATH": "/bin"}, read)
    assert merged == {"TOKEN_HOME": "from-env", "OTHER": "file", "PATH": "/bin"}
    assert reads == [Path("/home/alice/secrets.env")]


def test_merged_env_without_env_file_reads_nothing() -> None:
    def read(path: Path) -> str:
        raise AssertionError(path)

    assert merged_env(parse(MINIMAL), {"A": "1"}, read) == {"A": "1"}


def test_room_for_matches_topic_and_none() -> None:
    config = parse(FULL)
    chat = -1001234567890
    assert room_for(config, "home", chat, 3) == config.rooms["ops"]
    assert room_for(config, "home", chat, None) == config.rooms["general"]
    assert room_for(config, "home", chat, 4) is None


def test_room_for_unknown_channel_or_chat() -> None:
    config = parse(FULL)
    assert room_for(config, "elsewhere", -1001234567890, 3) is None
    assert room_for(config, "home", 5, 3) is None


def discussion_config(
    relay: dict[str, Any] | None = None, top: dict[str, Any] | None = None, **room: Any
) -> Config:
    data = {
        "state_dir": "/state",
        **(top or {}),
        "channels": {"home": home_channel()},
        "rooms": {
            "desk": {
                "channel": "home",
                "bridge": "callboard",
                "members": ["ann"],
                "discussion_idle_seconds": 7200,
                **room,
            }
        },
        "relay": relay or {},
    }
    return config_from(data, Path("/"))


def test_discussion_mode_keeps_the_members_and_uses_the_group_as_a_prefix() -> None:
    config = discussion_config(group="desk")
    bridge = config.rooms["desk"].bridge
    assert bridge == CallboardBridge(("ann",), "desk", discussion_idle_seconds=7200)
    assert config.relay.socket == Path("/state/relay/relay.sock")


def test_the_relay_socket_can_be_moved() -> None:
    assert discussion_config({"socket": "/run/r.sock"}).relay.socket == Path("/run/r.sock")


@pytest.mark.parametrize(
    ("relay", "room", "message"),
    [
        ({}, {"discussion_idle_seconds": 0}, "discussion_idle_seconds must be from 1"),
        ({}, {"discussion_idle_seconds": 10**12}, "discussion_idle_seconds must be from 1"),
        ({}, {"discussion_idle_seconds": 1.5}, "discussion_idle_seconds must be an integer"),
        ({}, {"group": "g" * 56}, "is too long to prefix"),
        ({}, {"members": ["telegram"]}, "must not name relay.callboard_handle"),
        ({"socket": "/" + "r" * 100}, {}, "relay socket path is longer than 100 bytes"),
        ({"socket": "/state/serve.sock"}, {}, "relay.socket must differ from socket"),
    ],
    ids=["zero", "huge", "fraction", "prefix", "own-handle", "long-socket", "same-socket"],
)
def test_discussion_mode_refuses(relay: dict[str, Any], room: dict[str, Any], message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        discussion_config(relay, **room)


def test_a_long_relay_socket_path_matters_only_with_discussions() -> None:
    data = {"state_dir": "/" + "s" * 80, "socket": "/serve.sock"}
    assert len(str(config_from(data, Path("/")).relay.socket)) == 98
    assert config_from({**data, "state_dir": "/" + "s" * 90}, Path("/")).rooms == {}


def test_the_two_sockets_differ_without_discussions_too() -> None:
    data = {**FULL, "socket": "/state/one.sock", "relay": {"socket": "/state/one.sock"}}
    with pytest.raises(ConfigError, match=r"relay\.socket must differ from socket"):
        parse(data)


LEGACY_SOCKET = {"state_dir": "/state", "socket": "/state/relay/relay.sock"}


def test_a_serve_socket_at_the_relay_default_still_works_without_discussions() -> None:
    config = parse({**FULL, **LEGACY_SOCKET, "relay": {}})
    assert config.socket == Path("/state/relay/relay.sock")


def test_a_serve_socket_at_the_relay_default_is_refused_with_discussions() -> None:
    with pytest.raises(ConfigError, match=r"relay\.socket must differ from socket"):
        discussion_config(top=LEGACY_SOCKET)
